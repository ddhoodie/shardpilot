package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	if err := c.pushMap(ctx); err != nil {
		log.Printf("push map: %v", err)
		if ctx.Err() != nil {
			return
		}
	}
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

// Update clones the map, applies fn, bumps Version, and pushes the result.
func (c *Coordinator) Update(ctx context.Context, fn func(*shardmap.Map)) error {
	c.mu.Lock()
	next := c.m.Clone()
	if fn != nil {
		fn(&next)
	}
	next.Version = c.m.Version + 1
	c.m = next
	c.mu.Unlock()
	return c.pushMap(ctx)
}

// pushMap sends the current map to all nodes so they know what they own.
// Each node is retried until it accepts the map or ctx is cancelled.
func (c *Coordinator) pushMap(ctx context.Context) error {
	m := c.Map()
	payload, err := json.Marshal(m)
	if err != nil {
		return err
	}
	var first error
	for id, addr := range m.Nodes {
		if err := c.putMap(ctx, addr, payload); err != nil {
			err = fmt.Errorf("push map to %s: %w", id, err)
			if first == nil {
				first = err
			}
			log.Printf("%v", err)
		}
	}
	return first
}

func (c *Coordinator) putMap(ctx context.Context, addr string, payload []byte) error {
	backoff := 50 * time.Millisecond
	var last error
	for {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return last
			}
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, addr+"/shardmap", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return nil
			}
			err = fmt.Errorf("status %s", resp.Status)
		}
		last = err
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if backoff < 500*time.Millisecond {
			backoff *= 2
		}
	}
}

func (c *Coordinator) handleShardMap(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(c.Map())
}

func (c *Coordinator) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	// TODO(#19)
	http.Error(w, "not implemented, see issue #19", http.StatusNotImplemented)
}
