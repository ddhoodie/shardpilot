// Package policy contains rebalancing policies. The coordinator calls
// Decide once per control-loop tick and executes the returned moves.
package policy

import (
	"fmt"
	"time"

	"shardpilot/internal/shardmap"
)

type Stats struct {
	At     time.Time
	Window time.Duration
	// ShardLoad is operations per second per shard in the last window.
	ShardLoad map[shardmap.ShardID]float64
}

type Move struct {
	Shard shardmap.ShardID
	From  shardmap.NodeID
	To    shardmap.NodeID
}

// Policy implementations may keep state across calls, e.g. load history.
type Policy interface {
	Name() string
	Decide(m shardmap.Map, s Stats) []Move
}

type Options struct {
	ForecasterURL string
}

func New(name string, opts Options) (Policy, error) {
	switch name {
	case "static":
		return Static{}, nil
	case "reactive":
		return NewReactive(), nil
	case "predictive":
		return NewPredictive(opts.ForecasterURL), nil
	default:
		return nil, fmt.Errorf("unknown policy %q", name)
	}
}

// Static never moves anything. It is the baseline for every experiment.
type Static struct{}

func (Static) Name() string { return "static" }

func (Static) Decide(shardmap.Map, Stats) []Move { return nil }
