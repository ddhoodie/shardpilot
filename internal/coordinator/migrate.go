package coordinator

import (
	"context"
	"errors"

	"shardpilot/internal/policy"
)

// migrate moves the primary of one shard. Writes to the shard are rejected
// while it is frozen; that pause is the measured cost of a migration.
//
// Protocol:
//  1. freeze the shard on the source
//  2. export from the source, import on the target
//  3. bump map version and push the map to all nodes
//  4. delete the shard on the source (it now answers 421)
func (c *Coordinator) migrate(ctx context.Context, mv policy.Move) error {
	// TODO(#12)
	return errors.New("migration not implemented")
}
