package node

import (
	"errors"
	"testing"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

func TestExportAllowsAssignedBackupOnly(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	m := shardmap.RoundRobin(ids, map[shardmap.NodeID]string{}, 1)
	shard := shardmap.ShardID(0)
	primary := m.Shards[shard].Primary
	backup := m.Shards[shard].Replicas[0]
	s := NewStore()
	s.ApplyMap(m, backup)
	s.Import(api.ShardDump{Shard: shard, Data: map[string][]byte{"k": []byte("v")}})
	dump, err := s.Export(shard, backup)
	if err != nil || string(dump.Data["k"]) != "v" {
		t.Fatalf("backup export = %+v, %v", dump, err)
	}
	if _, err := s.Export(shard, primary); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("unassigned export error = %v, want ErrNotOwner", err)
	}
	m.Shards[shard].Replicas = nil
	m.Version++
	s.ApplyMap(m, backup)
	if _, err := s.Export(shard, backup); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("stale backup export error = %v, want ErrNotOwner", err)
	}
}
