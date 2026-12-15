package coordinator

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/node"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"
)

func TestMigrateKeepsWrites(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	addrs := map[shardmap.NodeID]string{}
	for _, id := range ids {
		srv := node.New(node.Config{ID: id, MaxInFlight: 8})
		hs := httptest.NewServer(srv.Handler())
		t.Cleanup(hs.Close)
		addrs[id] = hs.URL
	}
	pol, err := policy.New("static", policy.Options{})
	if err != nil {
		t.Fatal(err)
	}
	coord := New(Config{
		Nodes:    ids,
		Addrs:    addrs,
		Interval: time.Hour,
		Policy:   pol,
		LoadLog:  t.TempDir() + "/load.csv",
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := coord.pushMap(ctx); err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(coord.Handler())
	defer hs.Close()
	c := client.New(hs.URL)
	if err := c.Refresh(ctx); err != nil {
		t.Fatal(err)
	}

	const key = "alpha"
	if _, err := c.Put(ctx, key, []byte("one")); err != nil {
		t.Fatal(err)
	}
	shard := shardmap.ShardOf(key)
	from := coord.Map().Shards[shard].Primary
	var to shardmap.NodeID
	for _, id := range ids {
		if id != from {
			to = id
			break
		}
	}
	if err := coord.migrate(ctx, policy.Move{Shard: shard, From: from, To: to}); err != nil {
		t.Fatal(err)
	}
	if coord.Map().Shards[shard].Primary != to {
		t.Fatalf("primary = %s, want %s", coord.Map().Shards[shard].Primary, to)
	}
	got, status, err := c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if status != "moved_retry" && status != "ok" {
		t.Fatalf("status %s", status)
	}
	if string(got) != "one" {
		t.Fatalf("value %q", got)
	}
	if _, err := c.Put(ctx, key, []byte("two")); err != nil {
		t.Fatal(err)
	}
	got, _, err = c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "two" {
		t.Fatalf("value after move %q", got)
	}

	stats, err := coord.collectStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.ShardLoad[shard] <= 0 {
		t.Fatalf("expected load on shard %d, got %v", shard, stats.ShardLoad)
	}
}
