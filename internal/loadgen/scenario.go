package loadgen

import (
	"fmt"
	"math/rand"
	"time"
)

// Scenario decides which key the request sent at time t (since start) hits.
// It is a pure function of t, so a periodic hotspot follows a fixed schedule
// and the predictive policy can move the shard before that load arrives.
type Scenario interface {
	Name() string
	Key(t time.Duration, r *rand.Rand) string
}

func NewScenario(name string, keys int) (Scenario, error) {
	switch name {
	case "uniform", "hot-static", "hot-periodic", "hot-sudden":
		// TODO(#3, #13)
		return nil, fmt.Errorf("scenario %q not implemented", name)
	default:
		return nil, fmt.Errorf("unknown scenario %q", name)
	}
}
