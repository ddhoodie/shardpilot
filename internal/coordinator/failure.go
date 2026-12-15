package coordinator

import (
	"context"

	"shardpilot/internal/shardmap"
)

// RunFailureDetector declares nodes dead after HeartbeatTimeout of silence
// and starts recovery for every shard whose primary or replica was there.
func (c *Coordinator) RunFailureDetector(ctx context.Context) {
	// TODO(#19)
	<-ctx.Done()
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
