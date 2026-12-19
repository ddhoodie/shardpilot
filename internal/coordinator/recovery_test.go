package coordinator

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/node"
	"shardpilot/internal/shardmap"
)

func TestRecoverNodePromotesAndRestoresBackups(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	addrs := make(map[shardmap.NodeID]string)
	servers := make(map[shardmap.NodeID]*httptest.Server)
	for _, id := range ids {
		srv := node.New(node.Config{ID: id, SyncReplication: true})
		hs := httptest.NewServer(srv.Handler())
		t.Cleanup(hs.Close)
		servers[id] = hs
		addrs[id] = hs.URL
	}
	coord := New(Config{Nodes: ids, Addrs: addrs, ReplicaCount: 1})
	ctx := context.Background()
	if err := coord.pushMap(ctx); err != nil {
		t.Fatal(err)
	}
	if err := coord.bootstrapReplicas(ctx); err != nil {
		t.Fatal(err)
	}
	coordHTTP := httptest.NewServer(coord.Handler())
	defer coordHTTP.Close()
	cl := client.New(coordHTTP.URL)
	if err := cl.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	var key string
	for i := 0; i < 1000; i++ {
		candidate := fmt.Sprintf("fail-%d", i)
		if coord.Map().Shards[shardmap.ShardOf(candidate)].Primary == "n2" {
			key = candidate
			break
		}
	}
	if key == "" {
		t.Fatal("could not find a key on n2")
	}
	shard := shardmap.ShardOf(key)
	oldEpoch := coord.Map().Shards[shard].Epoch
	if _, err := cl.Put(ctx, key, []byte("confirmed")); err != nil {
		t.Fatal(err)
	}
	servers["n2"].Close()
	coord.mu.Lock()
	coord.dead["n2"] = time.Now()
	coord.mu.Unlock()
	if err := coord.failover(ctx, shard, "n2"); err != nil {
		t.Fatal(err)
	}
	// Recover remaining shards and make new backups on the two live nodes.
	coord.recoverNode(ctx, "n2")
	for s, assignment := range coord.Map().Shards {
		if assignment.Primary == "n2" || len(assignment.Replicas) != 1 || assignment.Replicas[0] == "n2" {
			t.Fatalf("shard %d assignment after recovery: %+v", s, assignment)
		}
	}
	if got := coord.Map().Shards[shard].Epoch; got != oldEpoch+1 {
		t.Fatalf("epoch = %d, want %d", got, oldEpoch+1)
	}
	value, status, err := cl.Get(ctx, key)
	if err != nil || string(value) != "confirmed" || status != "moved_retry" {
		t.Fatalf("client after failover: value=%q status=%s err=%v", value, status, err)
	}
	newBackup := coord.Map().Shards[shard].Replicas[0]
	if err := coord.Update(ctx, func(m *shardmap.Map) {
		m.Shards[shard].Primary = newBackup
		m.Shards[shard].Replicas = nil
	}); err != nil {
		t.Fatal(err)
	}
	value, _, err = cl.Get(ctx, key)
	if err != nil || string(value) != "confirmed" {
		t.Fatalf("replacement backup missing value: %q, %v", value, err)
	}
}

func TestFailoverNeedsSeededBackup(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	coord := New(Config{Nodes: ids, Addrs: map[shardmap.NodeID]string{
		"n1": "http://n1", "n2": "http://n2", "n3": "http://n3",
	}, ReplicaCount: 1})
	shard := shardmap.ShardID(0)
	if err := coord.failover(context.Background(), shard, "n1"); err == nil {
		t.Fatal("promoted a shard without a seeded backup")
	}
	if got := coord.Map().Shards[shard].Primary; got != "n1" {
		t.Fatalf("primary changed to %s without a seeded backup", got)
	}
}
