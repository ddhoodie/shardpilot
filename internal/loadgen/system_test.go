package loadgen

import (
	"context"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/coordinator"
	"shardpilot/internal/node"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"

	"net/http/httptest"
)

func TestClientReachesRealNodes(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	addrs := make(map[shardmap.NodeID]string, len(ids))
	var closeServers []func()
	for _, id := range ids {
		srv := node.New(node.Config{ID: id, MaxInFlight: 8})
		hs := httptest.NewServer(srv.Handler())
		addrs[id] = hs.URL
		closeServers = append(closeServers, hs.Close)
	}
	t.Cleanup(func() {
		for _, closeFn := range closeServers {
			closeFn()
		}
	})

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
	defer cancel()
	go coord.Run(ctx)

	hs := httptest.NewServer(coord.Handler())
	defer hs.Close()
	c := client.New(hs.URL)

	const key = "alpha"
	var status string
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = nil
		status = ""
		if rerr := c.Refresh(ctx); rerr != nil {
			err = rerr
		} else {
			status, err = c.Put(ctx, key, []byte("one"))
		}
		if err == nil && (status == "ok" || status == "moved_retry") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("put before nodes had the map: status=%s err=%v", status, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	got, status, err := c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if status != "ok" || string(got) != "one" {
		t.Fatalf("get status=%s value=%q", status, got)
	}

	shard := shardmap.ShardOf(key)
	var current shardmap.NodeID
	for _, id := range ids {
		for _, owned := range coord.Map().ShardsOn(id) {
			if owned == shard {
				current = id
			}
		}
	}
	var other shardmap.NodeID
	for _, id := range ids {
		if id != current {
			other = id
			break
		}
	}
	if err := coord.Update(ctx, func(m *shardmap.Map) {
		m.Shards[shard].Primary = other
	}); err != nil {
		t.Fatal(err)
	}
	if coord.Map().Version != 2 {
		t.Fatalf("version = %d, want 2", coord.Map().Version)
	}
	status, err = c.Put(ctx, key, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	if status != "moved_retry" {
		t.Fatalf("put after move status = %s, want moved_retry", status)
	}
	got, status, err = c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if status != "ok" || string(got) != "two" {
		t.Fatalf("get after move status=%s value=%q", status, got)
	}
}
