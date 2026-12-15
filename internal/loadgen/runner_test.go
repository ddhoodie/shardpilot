package loadgen

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/shardmap"
)

func TestOpenLoopKeepsRateWhenSlow(t *testing.T) {
	var got atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Add(1)
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer node.Close()
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(shardmap.RoundRobin(
			[]shardmap.NodeID{"n1"},
			map[shardmap.NodeID]string{"n1": node.URL},
			0,
		))
	}))
	defer coord.Close()

	c := client.New(coord.URL)
	if err := c.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	sc, err := NewScenario("uniform", 100)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/run.csv"
	const rate = 100
	const window = 300 * time.Millisecond
	start := time.Now()
	err = Run(context.Background(), c, Config{
		Rate:       rate,
		Duration:   window,
		WriteRatio: 1,
		Scenario:   sc,
		OutPath:    path,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	// A closed loop would finish about one request per 200ms.
	if got.Load() < 20 {
		t.Fatalf("sent %d requests, want at least 20 while the node sleeps 200ms", got.Load())
	}
	if elapsed > time.Second {
		t.Fatalf("run took %s, sender waited on responses", elapsed)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) < 2 || rows[0][0] != "sent_at_us" || rows[1][5] != "ok" {
		t.Fatalf("csv = %v", rows[:min(3, len(rows))])
	}
}
