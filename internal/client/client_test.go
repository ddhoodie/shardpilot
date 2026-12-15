package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

func TestRefreshCoalesces(t *testing.T) {
	var hits atomic.Int32
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(80 * time.Millisecond)
		json.NewEncoder(w).Encode(testMap(r.Host))
	}))
	defer coord.Close()

	c := New(coord.URL)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.Refresh(context.Background()); err != nil {
				t.Errorf("refresh: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := hits.Load(); got != 1 {
		t.Fatalf("coordinator hits = %d, want 1", got)
	}
}

func TestPutFollowsMovedShard(t *testing.T) {
	var hits atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set(api.HeaderMapVersion, "1")
			http.Error(w, "moved", api.StatusMoved)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer node.Close()
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(testMap(node.URL))
	}))
	defer coord.Close()

	c := New(coord.URL)
	status, err := c.Put(context.Background(), "alpha", []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	if status != "moved_retry" {
		t.Fatalf("status = %s, want moved_retry", status)
	}
}

func TestPutRetriesFrozenShard(t *testing.T) {
	var hits atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			http.Error(w, "frozen", api.StatusFrozen)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != "v" {
			t.Errorf("body = %q", body)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer node.Close()
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(testMap(node.URL))
	}))
	defer coord.Close()

	c := New(coord.URL)
	if err := c.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	status, err := c.Put(context.Background(), "alpha", []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	if status != "frozen" {
		t.Fatalf("status = %s, want frozen", status)
	}
	if time.Since(start) < freezePause {
		t.Fatalf("retry did not wait for the frozen shard")
	}
}

func TestGetNotFound(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer node.Close()
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(testMap(node.URL))
	}))
	defer coord.Close()

	c := New(coord.URL)
	if err := c.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	_, status, err := c.Get(context.Background(), "missing")
	if err != ErrNotFound || status != "not_found" {
		t.Fatalf("status=%s err=%v", status, err)
	}
}

func testMap(addr string) shardmap.Map {
	if len(addr) > 0 && addr[0] != 'h' {
		addr = "http://" + addr
	}
	return shardmap.RoundRobin(
		[]shardmap.NodeID{"n1"},
		map[shardmap.NodeID]string{"n1": addr},
		0,
	)
}
