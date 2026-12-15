package policy

import (
	"time"

	"shardpilot/internal/shardmap"
)

// Reactive moves the hottest shard from the most loaded node to the least
// loaded one when the imbalance exceeds Threshold. A moved shard is not
// moved again before Cooldown passes, so it does not bounce between nodes.
type Reactive struct {
	// Threshold is max node load divided by mean node load.
	Threshold float64
	Cooldown  time.Duration

	lastMoved map[shardmap.ShardID]time.Time
}

func NewReactive() *Reactive {
	return &Reactive{Threshold: 1.5, Cooldown: 30 * time.Second, lastMoved: make(map[shardmap.ShardID]time.Time)}
}

func (p *Reactive) Name() string { return "reactive" }

func (p *Reactive) Decide(m shardmap.Map, s Stats) []Move {
	// TODO(#14)
	return nil
}
