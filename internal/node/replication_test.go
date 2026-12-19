package node

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

func TestReplicationAcknowledgementAndOrder(t *testing.T) {
	for _, syncMode := range []bool{true, false} {
		name := "async"
		if syncMode {
			name = "sync"
		}
		t.Run(name, func(t *testing.T) {
			const key = "k15" // Even-numbered shard: n1 is primary, n2 is backup.
			shard := shardmap.ShardOf(key)
			if shard%2 != 0 {
				t.Fatalf("key shard = %d, want an even shard", shard)
			}
			primary := New(Config{ID: "n1", SyncReplication: syncMode})
			backup := New(Config{ID: "n2"})
			entered := make(chan struct{}, 2)
			applied := make(chan struct{}, 2)
			release := make(chan struct{})
			backupHandler := backup.Handler()
			backupHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/replicate" {
					entered <- struct{}{}
					<-release
				}
				backupHandler.ServeHTTP(w, r)
				if r.URL.Path == "/replicate" {
					applied <- struct{}{}
				}
			}))
			t.Cleanup(backupHTTP.Close)
			primaryHTTP := httptest.NewServer(primary.Handler())
			t.Cleanup(primaryHTTP.Close)
			m := shardmap.RoundRobin([]shardmap.NodeID{"n1", "n2"}, map[shardmap.NodeID]string{
				"n1": primaryHTTP.URL, "n2": backupHTTP.URL,
			}, 1)
			backup.store.Import(api.ShardDump{Shard: shard, Data: map[string][]byte{}})
			primary.store.ApplyMap(m, "n1")
			backup.store.ApplyMap(m, "n2")
			if err := backup.store.Replicate(api.ReplicateRequest{
				Shard: shard, Epoch: m.Shards[shard].Epoch + 1, Key: key, Value: []byte("stale"),
			}, "n2"); !errors.Is(err, ErrNotOwner) {
				t.Fatalf("wrong-epoch write returned %v, want ErrNotOwner", err)
			}

			first := putResult(primaryHTTP.URL, key, "one")
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("backup did not receive first write")
			}
			if syncMode {
				select {
				case code := <-first:
					t.Fatalf("sync write acknowledged before backup: %d", code)
				default:
				}
			} else {
				assertPutOK(t, first)
				assertPutOK(t, putResult(primaryHTTP.URL, key, "two"))
			}
			close(release)
			if syncMode {
				assertPutOK(t, first)
			}
			<-applied
			if !syncMode {
				select {
				case <-applied:
				case <-time.After(time.Second):
					t.Fatal("second async write was not applied")
				}
			}
			m.Shards[shard].Primary = "n2"
			m.Shards[shard].Replicas = nil
			backup.store.ApplyMap(m, "n2")
			resp, err := http.Get(backupHTTP.URL + "/kv/" + key)
			if err != nil {
				t.Fatal(err)
			}
			value, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			want := "one"
			if !syncMode {
				want = "two"
			}
			if err != nil || resp.StatusCode != http.StatusOK || string(value) != want {
				t.Fatalf("backup read: status=%s value=%q want=%q err=%v", resp.Status, value, want, err)
			}
		})
	}
}

func putResult(base, key, value string) <-chan int {
	result := make(chan int, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPut, base+"/kv/"+key, strings.NewReader(value))
		if err != nil {
			result <- 0
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			result <- 0
			return
		}
		resp.Body.Close()
		result <- resp.StatusCode
	}()
	return result
}

func assertPutOK(t *testing.T, result <-chan int) {
	t.Helper()
	select {
	case code := <-result:
		if code != http.StatusOK {
			t.Fatalf("put returned %d, want 200", code)
		}
	case <-time.After(time.Second):
		t.Fatal("put did not finish")
	}
}

func TestOlderMapCannotRestorePrimaryRole(t *testing.T) {
	store := NewStore()
	old := shardmap.RoundRobin([]shardmap.NodeID{"n1", "n2"}, map[shardmap.NodeID]string{
		"n1": "http://n1", "n2": "http://n2",
	}, 1)
	store.ApplyMap(old, "n1")
	newer := old.Clone()
	newer.Version++
	newer.Shards[0].Primary = "n2"
	store.ApplyMap(newer, "n1")
	store.ApplyMap(old, "n1")
	if store.Owns(0) || store.Version() != newer.Version {
		t.Fatal("stale map restored primary ownership")
	}
}
