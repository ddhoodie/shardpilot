package node

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

func testServer(t *testing.T, inflight int, service time.Duration) *httptest.Server {
	t.Helper()
	srv := New(Config{ID: "n1", MaxInFlight: inflight, ServiceTime: service})
	srv.store.ApplyMap(shardmap.RoundRobin(
		[]shardmap.NodeID{"n1"},
		map[shardmap.NodeID]string{"n1": "http://n1"},
		0,
	), "n1")
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return hs
}

func TestCapacitySerializesRequests(t *testing.T) {
	hs := testServer(t, 1, 40*time.Millisecond)
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := putKey(hs.URL, "alpha", "v")
			if err != nil {
				t.Errorf("put: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status %s", resp.Status)
			}
		}()
	}
	wg.Wait()
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("two requests with one slot took %s, want at least 80ms", elapsed)
	}
}

func TestStatsResetEachCall(t *testing.T) {
	hs := testServer(t, 0, 0)
	resp, err := putKey(hs.URL, "alpha", "v")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	first := getStats(t, hs.URL)
	var writes int64
	for _, sh := range first.Shards {
		writes += sh.Writes
	}
	if writes != 1 {
		t.Fatalf("writes = %d, want 1", writes)
	}
	second := getStats(t, hs.URL)
	for _, sh := range second.Shards {
		if sh.Writes != 0 || sh.Reads != 0 {
			t.Fatalf("counters were not reset: %+v", sh)
		}
	}
}

func TestFreezeExportDelete(t *testing.T) {
	hs := testServer(t, 0, 0)
	resp, err := putKey(hs.URL, "alpha", "v")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	shard := int(shardmap.ShardOf("alpha"))

	resp, err = http.Post(hs.URL+"/shards/"+itoa(shard)+"/freeze", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	resp, err = putKey(hs.URL, "alpha", "nope")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != api.StatusFrozen {
		t.Fatalf("frozen put status = %d", resp.StatusCode)
	}
	resp, err = http.Get(hs.URL + "/kv/alpha")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "v" {
		t.Fatalf("frozen get status=%d body=%q", resp.StatusCode, body)
	}

	resp, err = http.Get(hs.URL + "/shards/" + itoa(shard) + "/export")
	if err != nil {
		t.Fatal(err)
	}
	var dump api.ShardDump
	if err := json.NewDecoder(resp.Body).Decode(&dump); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if string(dump.Data["alpha"]) != "v" {
		t.Fatalf("export = %q", dump.Data["alpha"])
	}

	req, err := http.NewRequest(http.MethodDelete, hs.URL+"/shards/"+itoa(shard), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	resp, err = http.Get(hs.URL + "/kv/alpha")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != api.StatusMoved {
		t.Fatalf("after delete status = %d, want 421", resp.StatusCode)
	}
}

func putKey(base, key, value string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPut, base+"/kv/"+key, strings.NewReader(value))
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}

func getStats(t *testing.T, base string) api.NodeStats {
	t.Helper()
	resp, err := http.Get(base + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st api.NodeStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	return st
}

func itoa(n int) string {
	return jsonNumber(n)
}

func jsonNumber(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
