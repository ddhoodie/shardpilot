// Package shardmap defines how keys map to shards and shards map to nodes.
// It is the shared contract between coordinator, nodes and clients.
package shardmap

import "hash/fnv"

const NumShards = 64

type ShardID int

type NodeID string

type Assignment struct {
	Primary NodeID `json:"primary"`
	// Replicas is empty when the replication factor is 1.
	Replicas []NodeID `json:"replicas,omitempty"`
	// Epoch grows on every change of the primary, so a stale primary
	// that comes back after a failover can be fenced off.
	Epoch uint64 `json:"epoch"`
}

type Map struct {
	// Version grows on every change of the map. Clients compare it with
	// the version a node reports in order to detect a stale map.
	Version uint64            `json:"version"`
	Nodes   map[NodeID]string `json:"nodes"`
	Shards  []Assignment      `json:"shards"`
}

func ShardOf(key string) ShardID {
	h := fnv.New32a()
	h.Write([]byte(key))
	return ShardID(h.Sum32() % NumShards)
}

// RoundRobin assigns primaries in order and places replicaCount replicas
// on the following nodes.
func RoundRobin(ids []NodeID, addrs map[NodeID]string, replicaCount int) Map {
	m := Map{Version: 1, Nodes: addrs, Shards: make([]Assignment, NumShards)}
	for s := range m.Shards {
		a := Assignment{Primary: ids[s%len(ids)], Epoch: 1}
		for r := 1; r <= replicaCount && r < len(ids); r++ {
			a.Replicas = append(a.Replicas, ids[(s+r)%len(ids)])
		}
		m.Shards[s] = a
	}
	return m
}

func (m Map) Clone() Map {
	c := Map{Version: m.Version, Nodes: make(map[NodeID]string, len(m.Nodes)), Shards: make([]Assignment, len(m.Shards))}
	for id, addr := range m.Nodes {
		c.Nodes[id] = addr
	}
	for i, a := range m.Shards {
		a.Replicas = append([]NodeID(nil), a.Replicas...)
		c.Shards[i] = a
	}
	return c
}

func (m Map) ShardsOn(node NodeID) []ShardID {
	var out []ShardID
	for s, a := range m.Shards {
		if a.Primary == node {
			out = append(out, ShardID(s))
		}
	}
	return out
}
