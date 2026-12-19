package coordinator

import (
	"context"
	"fmt"
	"log"
	"time"

	"shardpilot/internal/shardmap"
)

// RunFailureDetector records failures and starts recovery for affected shards.
func (c *Coordinator) RunFailureDetector(ctx context.Context) {
	if c.cfg.HeartbeatTimeout <= 0 {
		<-ctx.Done()
		return
	}
	interval := c.cfg.HeartbeatTimeout / 4
	if interval > 250*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, dead := range c.detectFailures(time.Now()) {
			go c.recoverNode(ctx, dead)
		}
	}
}

func (c *Coordinator) detectFailures(now time.Time) []shardmap.NodeID {
	type failure struct {
		id        shardmap.NodeID
		silentFor time.Duration
	}
	var failures []failure
	var ids []shardmap.NodeID
	c.mu.Lock()
	for _, id := range c.cfg.Nodes {
		if _, alreadyDead := c.dead[id]; alreadyDead {
			continue
		}
		last := c.started
		if seen, ok := c.lastSeen[id]; ok {
			last = seen
		}
		if silentFor := now.Sub(last); silentFor > c.cfg.HeartbeatTimeout {
			c.dead[id] = now
			failures = append(failures, failure{id: id, silentFor: silentFor})
			ids = append(ids, id)
		}
	}
	c.mu.Unlock()
	for _, f := range failures {
		log.Printf("node failure detected node=%s silent_for=%s timeout=%s at=%s", f.id, f.silentFor, c.cfg.HeartbeatTimeout, now.Format(time.RFC3339Nano))
	}
	return ids
}

func (c *Coordinator) recoverNode(ctx context.Context, dead shardmap.NodeID) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	for shard, assignment := range c.Map().Shards {
		id := shardmap.ShardID(shard)
		if assignment.Primary == dead {
			if err := c.failover(ctx, id, dead); err != nil {
				log.Printf("failover shard=%d: %v", id, err)
			}
		} else if hasReplica(assignment.Replicas, dead) {
			if err := c.Update(ctx, func(m *shardmap.Map) {
				m.Shards[id].Replicas = withoutNode(m.Shards[id].Replicas, dead)
			}); err != nil {
				log.Printf("remove dead backup shard=%d: %v", id, err)
			}
		}
	}
	for shard := range c.Map().Shards {
		if err := c.reReplicate(ctx, shardmap.ShardID(shard)); err != nil {
			log.Printf("restore backup shard=%d: %v", shard, err)
		}
	}
}

func withoutNode(ids []shardmap.NodeID, remove shardmap.NodeID) []shardmap.NodeID {
	out := make([]shardmap.NodeID, 0, len(ids))
	for _, id := range ids {
		if id != remove {
			out = append(out, id)
		}
	}
	return out
}

// failover promotes a replica to primary and bumps the shard epoch so the
// old primary is fenced off if it comes back.
func (c *Coordinator) failover(ctx context.Context, s shardmap.ShardID, dead shardmap.NodeID) error {
	m := c.Map()
	if m.Shards[s].Primary != dead {
		return nil
	}
	var promoted shardmap.NodeID
	c.mu.RLock()
	for _, id := range m.Shards[s].Replicas {
		if _, isDead := c.dead[id]; !isDead {
			promoted = id
			break
		}
	}
	c.mu.RUnlock()
	if promoted == "" {
		return fmt.Errorf("no ready live backup for shard %d", s)
	}
	if err := c.Update(ctx, func(next *shardmap.Map) {
		a := &next.Shards[s]
		a.Primary = promoted
		a.Epoch++
		a.Replicas = withoutNode(withoutNode(a.Replicas, promoted), dead)
	}); err != nil {
		return err
	}
	log.Printf("promoted shard=%d from=%s to=%s epoch=%d", s, dead, promoted, c.Map().Shards[s].Epoch)
	return nil
}

// reReplicate restores the replication factor by copying the shard to a
// live node, using the same export/import as migration.
func (c *Coordinator) reReplicate(ctx context.Context, s shardmap.ShardID) error {
	if c.cfg.ReplicaCount <= 0 {
		return nil
	}
	m := c.Map()
	a := m.Shards[s]
	c.mu.RLock()
	_, primaryDead := c.dead[a.Primary]
	c.mu.RUnlock()
	if primaryDead {
		return fmt.Errorf("primary %s unavailable", a.Primary)
	}
	for len(a.Replicas) < c.cfg.ReplicaCount && len(a.Replicas) < len(c.cfg.Nodes)-1 {
		var target shardmap.NodeID
		for offset := 1; offset < len(c.cfg.Nodes); offset++ {
			id := c.cfg.Nodes[(int(s)+offset)%len(c.cfg.Nodes)]
			c.mu.RLock()
			_, isDead := c.dead[id]
			c.mu.RUnlock()
			if id != a.Primary && !hasReplica(a.Replicas, id) && !isDead {
				target = id
				break
			}
		}
		if target == "" {
			return fmt.Errorf("no live backup target for shard %d", s)
		}
		if err := c.seedReplica(ctx, s, a.Primary, target); err != nil {
			return err
		}
		a = c.Map().Shards[s]
	}
	return nil
}
