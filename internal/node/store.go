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
	ErrNotOwner               = errors.New("shard not owned by this node")
	ErrFrozen                 = errors.New("shard is frozen for migration")
	ErrNotFound               = errors.New("key not found")
	ErrReplicaNotReady        = errors.New("replica has no seeded shard")
	ErrReplicationUnavailable = errors.New("replication unavailable")
	ErrReplicationQueueFull   = errors.New("replication queue full")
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
	m           shardmap.Map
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
	if m.Version < s.version {
		return
	}
	s.version = m.Version
	s.m = m.Clone()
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
	return s.PutWith(key, value, nil)
}

// PutWith serializes writes to a shard, including the replication step.
// Holding the map read lock also prevents a role change during that step.
func (s *Store) PutWith(key string, value []byte, beforeCommit func(shardmap.Assignment, map[shardmap.NodeID]string) error) error {
	id := shardmap.ShardOf(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.owned[id] || s.shards[id] == nil {
		return ErrNotOwner
	}
	sh := s.shards[id]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.frozen {
		return ErrFrozen
	}
	if beforeCommit != nil {
		if err := beforeCommit(s.m.Shards[id], s.m.Nodes); err != nil {
			return err
		}
	}
	sh.data[key] = append([]byte(nil), value...)
	sh.writes++
	return nil
}

// Replicate applies an update only to a seeded backup in the current epoch.
func (s *Store) Replicate(req api.ReplicateRequest, self shardmap.NodeID) error {
	if req.Shard != shardmap.ShardOf(req.Key) {
		return ErrNotOwner
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if int(req.Shard) < 0 || int(req.Shard) >= len(s.m.Shards) {
		return ErrNotOwner
	}
	a := s.m.Shards[req.Shard]
	allowed := false
	for _, id := range a.Replicas {
		if id == self {
			allowed = true
			break
		}
	}
	if !allowed || a.Epoch != req.Epoch {
		return ErrNotOwner
	}
	sh := s.shards[req.Shard]
	if sh == nil {
		return ErrReplicaNotReady
	}
	sh.mu.Lock()
	sh.data[req.Key] = append([]byte(nil), req.Value...)
	sh.mu.Unlock()
	return nil
}

func (s *Store) IsReplicationCurrent(id shardmap.ShardID, self shardmap.NodeID, epoch uint64, targets []string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if int(id) < 0 || int(id) >= len(s.m.Shards) {
		return false
	}
	a := s.m.Shards[id]
	if a.Primary != self || a.Epoch != epoch || len(a.Replicas) != len(targets) {
		return false
	}
	for i, replica := range a.Replicas {
		if s.m.Nodes[replica] != targets[i] {
			return false
		}
	}
	return true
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

// Export is available for a current primary or assigned backup so recovery
// experiments can verify which acknowledged writes reached the backup.
func (s *Store) Export(id shardmap.ShardID, self shardmap.NodeID) (api.ShardDump, error) {
	s.mu.RLock()
	allowed := s.owned[id]
	if int(id) >= 0 && int(id) < len(s.m.Shards) {
		for _, replica := range s.m.Shards[id].Replicas {
			if replica == self {
				allowed = true
				break
			}
		}
	}
	sh := s.shards[id]
	s.mu.RUnlock()
	if !allowed || sh == nil {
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
