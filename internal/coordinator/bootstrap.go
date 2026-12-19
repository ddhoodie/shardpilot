package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

// bootstrapReplicas seeds missing backup copies while leaving the normal
// no-replica control loop unchanged. Map membership records a completed seed.
func (c *Coordinator) bootstrapReplicas(ctx context.Context) error {
	if c.cfg.ReplicaCount <= 0 {
		return nil
	}
	desired := shardmap.RoundRobin(c.cfg.Nodes, c.cfg.Addrs, c.cfg.ReplicaCount)
	var firstErr error
	for shard, assignment := range desired.Shards {
		for _, backup := range assignment.Replicas {
			current := c.Map().Shards[shard]
			if hasReplica(current.Replicas, backup) {
				continue
			}
			if err := c.seedReplica(ctx, shardmap.ShardID(shard), current.Primary, backup); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				log.Printf("seed replica shard=%d primary=%s backup=%s: %v", shard, current.Primary, backup, err)
			}
		}
	}
	return firstErr
}

func hasReplica(replicas []shardmap.NodeID, id shardmap.NodeID) bool {
	for _, replica := range replicas {
		if replica == id {
			return true
		}
	}
	return false
}

// seedReplica freezes writes across the snapshot and map publication, so the
// copy matches the primary at the moment it becomes visible as a replica.
func (c *Coordinator) seedReplica(ctx context.Context, shard shardmap.ShardID, primary, backup shardmap.NodeID) (err error) {
	m := c.Map()
	from, to := m.Nodes[primary], m.Nodes[backup]
	if from == "" || to == "" || primary == backup {
		return fmt.Errorf("invalid replica placement %s -> %s", primary, backup)
	}
	shardURL := strconv.Itoa(int(shard))
	if _, err = c.call(ctx, http.MethodPost, from+"/shards/"+shardURL+"/freeze", nil); err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, unfreezeErr := c.call(cleanupCtx, http.MethodPost, from+"/shards/"+shardURL+"/unfreeze", nil); unfreezeErr != nil {
			if err == nil {
				err = fmt.Errorf("unfreeze shard %d: %w", shard, unfreezeErr)
			} else {
				log.Printf("unfreeze shard %d after error: %v", shard, unfreezeErr)
			}
		}
	}()
	body, err := c.call(ctx, http.MethodGet, from+"/shards/"+shardURL+"/export", nil)
	if err != nil {
		return err
	}
	var dump api.ShardDump
	if err = json.Unmarshal(body, &dump); err != nil {
		return err
	}
	if dump.Shard != shard {
		return fmt.Errorf("export returned shard %d, want %d", dump.Shard, shard)
	}
	if _, err = c.call(ctx, http.MethodPost, to+"/shards/"+shardURL+"/import", body); err != nil {
		return err
	}
	if err = c.Update(ctx, func(next *shardmap.Map) {
		next.Shards[shard].Replicas = append(next.Shards[shard].Replicas, backup)
	}); err != nil {
		return err
	}
	log.Printf("seeded replica shard=%d primary=%s backup=%s keys=%d", shard, primary, backup, len(dump.Data))
	return nil
}
