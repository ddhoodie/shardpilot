package coordinator

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"shardpilot/internal/node"
	"shardpilot/internal/shardmap"
)

func TestBootstrapSeedsBackupsWithoutGrantingPrimaryOwnership(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	addrs := make(map[shardmap.NodeID]string)
	for _, id := range ids {
		srv := node.New(node.Config{ID: id})
		hs := httptest.NewServer(srv.Handler())
		t.Cleanup(hs.Close)
		addrs[id] = hs.URL
	}
	coord := New(Config{Nodes: ids, Addrs: addrs, ReplicaCount: 1})
	ctx := context.Background()
	if err := coord.pushMap(ctx); err != nil {
		t.Fatal(err)
	}
	const key = "alpha"
	shard := shardmap.ShardOf(key)
	primary := coord.Map().Shards[shard].Primary
	if len(coord.Map().Shards[shard].Replicas) != 0 {
		t.Fatal("backup published before it was seeded")
	}
	put, err := http.NewRequest(http.MethodPut, addrs[primary]+"/kv/"+key, strings.NewReader("before-seed"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(put)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put: %s", resp.Status)
	}

	if err := coord.bootstrapReplicas(ctx); err != nil {
		t.Fatal(err)
	}
	desired := shardmap.RoundRobin(ids, addrs, 1)
	for s, assignment := range coord.Map().Shards {
		if len(assignment.Replicas) != 1 || assignment.Replicas[0] != desired.Shards[s].Replicas[0] {
			t.Fatalf("shard %d backup = %v, want %v", s, assignment.Replicas, desired.Shards[s].Replicas)
		}
	}
	version := coord.Map().Version
	if err := coord.bootstrapReplicas(ctx); err != nil {
		t.Fatal(err)
	}
	if coord.Map().Version != version {
		t.Fatalf("retry changed map version from %d to %d", version, coord.Map().Version)
	}
	backup := coord.Map().Shards[shard].Replicas[0]
	resp, err = http.Get(addrs[backup] + "/kv/" + key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("backup GET before promotion: %s", resp.Status)
	}
	if err := coord.Update(ctx, func(m *shardmap.Map) {
		m.Shards[shard].Primary = backup
		m.Shards[shard].Replicas = nil
	}); err != nil {
		t.Fatal(err)
	}
	resp, err = http.Get(addrs[backup] + "/kv/" + key)
	if err != nil {
		t.Fatal(err)
	}
	value, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || string(value) != "before-seed" {
		t.Fatalf("promoted backup GET: status=%s value=%q err=%v", resp.Status, value, err)
	}
}
