package node

import (
	"errors"
	"sort"
	"sync"
	"time"

	"shardpilot/internal/api"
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

// Store keeps primary shards and staged copies of backup shards. Only primary
// shards are in owned and may serve client requests.
type Store struct {
	mu          sync.RWMutex
	shards      map[shardmap.ShardID]*shard
	owned       map[shardmap.ShardID]bool
	version     uint64
	windowStart time.Time
}

func NewStore() *Store {
	return &Store{
		shards:      make(map[shardmap.ShardID]*shard),
		owned:       make(map[shardmap.ShardID]bool),
		windowStart: time.Now(),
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
	sh.reads++
	v, ok := sh.data[key]
	if !ok {
		return nil, ErrNotFound
	}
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

func (s *Store) Owns(id shardmap.ShardID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.owned[id]
}

// TakeStats returns counters since the previous call and resets them.
func (s *Store) TakeStats(node shardmap.NodeID) api.NodeStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	out := api.NodeStats{Node: node, WindowStart: s.windowStart, WindowEnd: now}
	s.windowStart = now
	for id, sh := range s.shards {
		if !s.owned[id] {
			continue
		}
		sh.mu.Lock()
		out.Shards = append(out.Shards, api.ShardStats{Shard: id, Reads: sh.reads, Writes: sh.writes})
		sh.reads, sh.writes = 0, 0
		sh.mu.Unlock()
	}
	sort.Slice(out.Shards, func(i, j int) bool { return out.Shards[i].Shard < out.Shards[j].Shard })
	return out
}

func (s *Store) Freeze(id shardmap.ShardID) error {
	sh, ok := s.shardFor(id)
	if !ok {
		return ErrNotOwner
	}
	sh.mu.Lock()
	sh.frozen = true
	sh.mu.Unlock()
	return nil
}

func (s *Store) Unfreeze(id shardmap.ShardID) error {
	sh, ok := s.shardFor(id)
	if !ok {
		return ErrNotOwner
	}
	sh.mu.Lock()
	sh.frozen = false
	sh.mu.Unlock()
	return nil
}

func (s *Store) Export(id shardmap.ShardID) (api.ShardDump, error) {
	sh, ok := s.shardFor(id)
	if !ok {
		return api.ShardDump{}, ErrNotOwner
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	data := make(map[string][]byte, len(sh.data))
	for k, v := range sh.data {
		data[k] = append([]byte(nil), v...)
	}
	return api.ShardDump{Shard: id, Data: data}, nil
}

// Import stages a shard dump. ApplyMap decides whether it may serve clients.
func (s *Store) Import(d api.ShardDump) {
	sh := &shard{data: make(map[string][]byte, len(d.Data))}
	for k, v := range d.Data {
		sh.data[k] = append([]byte(nil), v...)
	}
	s.mu.Lock()
	s.shards[d.Shard] = sh
	s.mu.Unlock()
}

// Delete drops the shard. Later requests for it answer 421.
func (s *Store) Delete(id shardmap.ShardID) {
	s.mu.Lock()
	delete(s.owned, id)
	delete(s.shards, id)
	s.mu.Unlock()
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
