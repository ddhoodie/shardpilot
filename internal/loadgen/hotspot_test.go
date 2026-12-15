package loadgen

import (
	"context"
	"encoding/csv"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/coordinator"
	"shardpilot/internal/node"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"

	"net/http/httptest"
)

func TestHotStaticRaisesP99(t *testing.T) {
	uniform := runP99(t, "uniform")
	hot := runP99(t, "hot-static")
	t.Logf("uniform p99=%s hot-static p99=%s", uniform, hot)
	if hot <= uniform {
		t.Fatalf("hot-static p99 %s is not above uniform p99 %s", hot, uniform)
	}
}

func runP99(t *testing.T, scenario string) time.Duration {
	t.Helper()
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	addrs := map[shardmap.NodeID]string{}
	for _, id := range ids {
		srv := node.New(node.Config{ID: id, MaxInFlight: 1, ServiceTime: 15 * time.Millisecond})
		hs := httptest.NewServer(srv.Handler())
		t.Cleanup(hs.Close)
		addrs[id] = hs.URL
	}
	pol, err := policy.New("static", policy.Options{})
	if err != nil {
		t.Fatal(err)
	}
	coord := coordinator.New(coordinator.Config{
		Nodes:    ids,
		Addrs:    addrs,
		Interval: time.Hour,
		Policy:   pol,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go coord.Run(ctx)
	api := httptest.NewServer(coord.Handler())
	t.Cleanup(api.Close)
	c := client.New(api.URL)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := c.Refresh(ctx); err == nil {
			if _, err := c.Put(ctx, "alpha", []byte("v")); err == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("nodes did not accept the shard map")
		}
		time.Sleep(20 * time.Millisecond)
	}
	sc, err := NewScenario(scenario, 1000)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/run.csv"
	err = Run(ctx, c, Config{
		Rate:       120,
		Duration:   time.Second,
		WriteRatio: 1,
		Scenario:   sc,
		OutPath:    path,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p99File(t, path)
}

func p99File(t *testing.T, path string) time.Duration {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var lats []int
	for _, row := range rows[1:] {
		n, err := strconv.Atoi(row[4])
		if err != nil {
			t.Fatal(err)
		}
		lats = append(lats, n)
	}
	if len(lats) < 50 {
		t.Fatalf("only %d samples", len(lats))
	}
	sort.Ints(lats)
	idx := int(float64(len(lats))*0.99) - 1
	if idx < 0 {
		idx = 0
	}
	return time.Duration(lats[idx]) * time.Microsecond
}
