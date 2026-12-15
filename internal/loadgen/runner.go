package loadgen

import (
	"context"
	"errors"
	"time"

	"shardpilot/internal/client"
)

type Config struct {
	// Rate is requests per second. Requests are sent on a fixed schedule
	// regardless of how fast responses come back (open loop); a closed loop
	// would slow down with the system and hide tail latency.
	Rate       int
	Duration   time.Duration
	WriteRatio float64
	Scenario   Scenario
	OutPath    string
}

// Record is one CSV row per request.
type Record struct {
	SentAt    time.Duration // since start
	Op        string        // "get" or "put"
	Key       string
	Shard     int
	LatencyUs int64
	Status    string // "ok", "not_found", "moved_retry", "frozen", "overloaded", "error"
}

func Run(ctx context.Context, c *client.Client, cfg Config) error {
	// TODO(#3)
	return errors.New("not implemented")
}
