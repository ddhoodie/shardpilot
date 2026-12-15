package policy

import (
	"net/http"
	"time"

	"shardpilot/internal/shardmap"
)

// Predictive keeps per-shard load history, asks the forecaster for the next
// window, and moves a shard before a node crosses the load threshold.
// Issue #27 optionally skips the move when migration cost exceeds the gain.
type Predictive struct {
	ForecasterURL string
	// Model is "naive" (next = current) or "seasonal".
	Model string
	// HistoryLen is how many windows of history are sent to the forecaster.
	HistoryLen int

	client  *http.Client
	history map[shardmap.ShardID][]float64
}

func NewPredictive(forecasterURL string) *Predictive {
	return &Predictive{
		ForecasterURL: forecasterURL,
		Model:         "naive",
		HistoryLen:    60,
		client:        &http.Client{Timeout: 2 * time.Second},
		history:       make(map[shardmap.ShardID][]float64),
	}
}

func (p *Predictive) Name() string { return "predictive-" + p.Model }

func (p *Predictive) Decide(m shardmap.Map, s Stats) []Move {
	// TODO(#16): append s to history, call forecast, move ahead of a predicted overload.
	return nil
}

// forecast returns the predicted load per shard for the next window.
func (p *Predictive) forecast() (map[shardmap.ShardID]float64, error) {
	// TODO(#15): POST {"model", "history"} to ForecasterURL + "/forecast".
	return nil, nil
}
