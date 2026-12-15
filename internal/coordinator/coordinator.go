package coordinator

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"
)

type Config struct {
	Nodes        []shardmap.NodeID
	Addrs        map[shardmap.NodeID]string
	ReplicaCount int
	Interval     time.Duration
	Policy       policy.Policy
	// HeartbeatTimeout is how long a node may stay silent before it is
	// declared dead.
	HeartbeatTimeout time.Duration
}

type Coordinator struct {
	cfg    Config
	client *http.Client

	mu       sync.RWMutex
	m        shardmap.Map
	lastSeen map[shardmap.NodeID]time.Time
}

func New(cfg Config) *Coordinator {
	return &Coordinator{
		cfg:      cfg,
		client:   &http.Client{Timeout: 5 * time.Second},
		m:        shardmap.RoundRobin(cfg.Nodes, cfg.Addrs, cfg.ReplicaCount),
		lastSeen: make(map[shardmap.NodeID]time.Time),
	}
}

func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /shardmap", c.handleShardMap)
	mux.HandleFunc("POST /heartbeat", c.handleHeartbeat)
	return mux
}

func (c *Coordinator) Map() shardmap.Map {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.m.Clone()
}

// Run is the control loop: collect stats, ask the policy, execute moves.
func (c *Coordinator) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		stats, err := c.collectStats(ctx)
		if err != nil {
			log.Printf("collect stats: %v", err)
			continue
		}
		for _, mv := range c.cfg.Policy.Decide(c.Map(), stats) {
			if err := c.migrate(ctx, mv); err != nil {
				log.Printf("migrate shard %d %s->%s: %v", mv.Shard, mv.From, mv.To, err)
			}
		}
	}
}

func (c *Coordinator) collectStats(ctx context.Context) (policy.Stats, error) {
	// TODO(#11): GET /stats from every node, merge into ops/s per shard.
	return policy.Stats{At: time.Now(), Window: c.cfg.Interval}, nil
}

// pushMap sends the current map to all nodes so they know what they own.
func (c *Coordinator) pushMap(ctx context.Context) error {
	// TODO(#9)
	return nil
}

func (c *Coordinator) handleShardMap(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(c.Map())
}

func (c *Coordinator) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	// TODO(#19)
	http.Error(w, "not implemented, see issue #19", http.StatusNotImplemented)
}
