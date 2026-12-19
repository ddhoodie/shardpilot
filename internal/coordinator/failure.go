package coordinator

import (
	"context"
	"log"
	"time"

	"shardpilot/internal/shardmap"
)

// RunFailureDetector records one failure event when a node has been silent
// longer than HeartbeatTimeout. Promotion is handled by a later recovery step.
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
		c.detectFailures(time.Now())
	}
}

func (c *Coordinator) detectFailures(now time.Time) {
	type failure struct {
		id        shardmap.NodeID
		silentFor time.Duration
	}
	var failures []failure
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
		}
	}
	c.mu.Unlock()
	for _, f := range failures {
		log.Printf("node failure detected node=%s silent_for=%s timeout=%s at=%s", f.id, f.silentFor, c.cfg.HeartbeatTimeout, now.Format(time.RFC3339Nano))
	}
}

// failover promotes a replica to primary and bumps the shard epoch so the
// old primary is fenced off if it comes back.
func (c *Coordinator) failover(ctx context.Context, s shardmap.ShardID, dead shardmap.NodeID) error {
	// TODO(#22)
	return nil
}

// reReplicate restores the replication factor by copying the shard to a
// live node, using the same export/import as migration.
func (c *Coordinator) reReplicate(ctx context.Context, s shardmap.ShardID) error {
	// TODO(#23)
	return nil
}
