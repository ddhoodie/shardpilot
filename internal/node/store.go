package node

import (
	"errors"
	"sync"

	"shardpilot/internal/shardmap"
)

var (
	ErrNotOwner = errors.New("shard not owned by this node")
	ErrFrozen   = errors.New("shard is frozen for migration")
	ErrNotFound = errors.New("key not found")
)

type shard struct {
	mu     sync.RWMutex
	data   map[string][]byte
	frozen bool
	reads  int64
	writes int64
}

// Store keeps only the shards this node currently owns.
type Store struct {
	mu     sync.RWMutex
	shards map[shardmap.ShardID]*shard
}

func NewStore() *Store {
	return &Store{shards: make(map[shardmap.ShardID]*shard)}
}

func (s *Store) Get(key string) ([]byte, error) {
	// TODO(#5)
	return nil, ErrNotOwner
}

func (s *Store) Put(key string, value []byte) error {
	// TODO(#5)
	return ErrNotOwner
}
