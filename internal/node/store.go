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
	mu      sync.RWMutex
	shards  map[shardmap.ShardID]*shard
	owned   map[shardmap.ShardID]bool
	version uint64
}

func NewStore() *Store {
	return &Store{
		shards: make(map[shardmap.ShardID]*shard),
		owned:  make(map[shardmap.ShardID]bool),
	}
}

// ApplyMap records the shards this node is primary for and the map version.
func (s *Store) ApplyMap(m shardmap.Map, self shardmap.NodeID) {
	owned := make(map[shardmap.ShardID]bool)
	for i, a := range m.Shards {
		if a.Primary == self {
			owned[shardmap.ShardID(i)] = true
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version = m.Version
	s.owned = owned
	for id := range owned {
		if s.shards[id] == nil {
			s.shards[id] = &shard{data: make(map[string][]byte)}
		}
	}
}

func (s *Store) Version() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

func (s *Store) Get(key string) ([]byte, error) {
	sh, ok := s.shardFor(shardmap.ShardOf(key))
	if !ok {
		return nil, ErrNotOwner
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	v, ok := sh.data[key]
	if !ok {
		return nil, ErrNotFound
	}
	sh.reads++
	return append([]byte(nil), v...), nil
}

func (s *Store) Put(key string, value []byte) error {
	sh, ok := s.shardFor(shardmap.ShardOf(key))
	if !ok {
		return ErrNotOwner
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.frozen {
		return ErrFrozen
	}
	sh.data[key] = append([]byte(nil), value...)
	sh.writes++
	return nil
}

func (s *Store) shardFor(id shardmap.ShardID) (*shard, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.owned[id] {
		return nil, false
	}
	sh := s.shards[id]
	return sh, sh != nil
}
