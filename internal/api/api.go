// Package api holds the HTTP/JSON types exchanged between components.
//
// Node endpoints:
//
//	GET    /kv/{key}               value, 404, or 421 if the node does not own the shard
//	PUT    /kv/{key}               body is the raw value
//	GET    /stats                  NodeStats for the window since the previous call
//	PUT    /shardmap               coordinator pushes the current shardmap.Map
//	POST   /shards/{id}/freeze     reject writes to the shard until delete or unfreeze
//	POST   /shards/{id}/unfreeze
//	GET    /shards/{id}/export     ShardDump
//	POST   /shards/{id}/import     body is ShardDump
//	DELETE /shards/{id}
//	POST   /replicate              ReplicateRequest, primary to replica
//
// Coordinator endpoints:
//
//	GET    /shardmap               shardmap.Map
//	POST   /heartbeat              Heartbeat
package api

import (
	"net/http"
	"time"

	"shardpilot/internal/shardmap"
)

const (
	HeaderMapVersion = "X-Shard-Map-Version"
	HeaderEpoch      = "X-Shard-Epoch"

	// StatusMoved tells the client its map is stale and it must refresh it.
	StatusMoved = http.StatusMisdirectedRequest
	// StatusFrozen is returned for writes to a shard that is being migrated.
	StatusFrozen = http.StatusServiceUnavailable
	// StatusOverloaded is returned when the node's capacity limit is exceeded.
	StatusOverloaded = http.StatusTooManyRequests
)

type ShardStats struct {
	Shard  shardmap.ShardID `json:"shard"`
	Reads  int64            `json:"reads"`
	Writes int64            `json:"writes"`
}

type NodeStats struct {
	Node        shardmap.NodeID `json:"node"`
	WindowStart time.Time       `json:"window_start"`
	WindowEnd   time.Time       `json:"window_end"`
	Shards      []ShardStats    `json:"shards"`
	Rejected    int64           `json:"rejected"`
}

type ShardDump struct {
	Shard shardmap.ShardID  `json:"shard"`
	Data  map[string][]byte `json:"data"`
}

type Heartbeat struct {
	Node shardmap.NodeID `json:"node"`
	Addr string          `json:"addr"`
	At   time.Time       `json:"at"`
}

type ReplicateRequest struct {
	Shard shardmap.ShardID `json:"shard"`
	Epoch uint64           `json:"epoch"`
	Key   string           `json:"key"`
	Value []byte           `json:"value"`
}
