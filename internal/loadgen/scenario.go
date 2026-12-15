package loadgen

import (
	"fmt"
	"math/rand"
	"time"

	"shardpilot/internal/shardmap"
)

// Hot requests are this fraction of hot-static traffic, aimed at one shard.
const hotFraction = 0.9

// Scenario decides which key the request sent at time t (since start) hits.
// It is a pure function of t, so a periodic hotspot follows a fixed schedule
// and the predictive policy can move the shard before that load arrives.
type Scenario interface {
	Name() string
	Key(t time.Duration, r *rand.Rand) string
}

func NewScenario(name string, keys int) (Scenario, error) {
	if keys <= 0 {
		return nil, fmt.Errorf("keys must be positive")
	}
	switch name {
	case "uniform":
		return uniform{n: keys}, nil
	case "hot-static":
		return hotStatic{n: keys, shard: 7, hot: keysInShard(7, 16)}, nil
	case "hot-periodic", "hot-sudden":
		return nil, fmt.Errorf("scenario %q not implemented", name)
	default:
		return nil, fmt.Errorf("unknown scenario %q", name)
	}
}

type uniform struct{ n int }

func (u uniform) Name() string { return "uniform" }

func (u uniform) Key(_ time.Duration, r *rand.Rand) string {
	return fmt.Sprintf("k%d", r.Intn(u.n))
}

// hotStatic sends hotFraction of requests to a handful of keys that all
// hash to the same shard. The rest are spread across the key space.
type hotStatic struct {
	n     int
	shard shardmap.ShardID
	hot   []string
}

func (h hotStatic) Name() string { return "hot-static" }

func (h hotStatic) Key(_ time.Duration, r *rand.Rand) string {
	if r.Float64() < hotFraction {
		return h.hot[r.Intn(len(h.hot))]
	}
	return fmt.Sprintf("k%d", r.Intn(h.n))
}

func keysInShard(shard shardmap.ShardID, n int) []string {
	out := make([]string, 0, n)
	for i := 0; len(out) < n; i++ {
		k := fmt.Sprintf("h%d", i)
		if shardmap.ShardOf(k) == shard {
			out = append(out, k)
		}
	}
	return out
}
