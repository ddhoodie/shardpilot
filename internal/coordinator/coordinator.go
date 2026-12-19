package coordinator

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"
)

type Config struct {
	Nodes        []shardmap.NodeID
	Addrs        map[shardmap.NodeID]string
	ReplicaCount int
	Interval     time.Duration
	Policy       policy.Policy
	// LoadLog is a CSV of per-shard ops/s. Empty disables the file.
	LoadLog string
	// HeartbeatTimeout is how long a node may stay silent before it is
	// declared dead.
	HeartbeatTimeout time.Duration
}

type Coordinator struct {
	cfg    Config
	client *http.Client

	mu       sync.RWMutex
	opMu     sync.Mutex
	m        shardmap.Map
	lastSeen map[shardmap.NodeID]time.Time
	dead     map[shardmap.NodeID]time.Time
	started  time.Time
}

func New(cfg Config) *Coordinator {
	return &Coordinator{
		cfg:    cfg,
		client: &http.Client{Timeout: 5 * time.Second},
		// A replica appears in the published map only after its first copy
		// has been imported successfully.
		m:        shardmap.RoundRobin(cfg.Nodes, cfg.Addrs, 0),
		lastSeen: make(map[shardmap.NodeID]time.Time),
		dead:     make(map[shardmap.NodeID]time.Time),
		started:  time.Now(),
	}
}

func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /shardmap", c.handleShardMap)
	mux.HandleFunc("POST /heartbeat", c.handleHeartbeat)
	mux.HandleFunc("GET /nodes/health", c.handleNodeHealth)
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
	if err := c.bootstrapReplicas(ctx); err != nil {
		log.Printf("bootstrap replicas: %v", err)
	}
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := c.pushMap(ctx); err != nil {
			log.Printf("refresh node maps: %v", err)
		}
		if err := c.bootstrapReplicas(ctx); err != nil {
			log.Printf("bootstrap replicas: %v", err)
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
	m := c.Map()
	load := make(map[shardmap.ShardID]float64)
	var got int
	for id, addr := range m.Nodes {
		st, err := c.fetchStats(ctx, addr)
		if err != nil {
			log.Printf("stats %s: %v", id, err)
			continue
		}
		got++
		secs := st.WindowEnd.Sub(st.WindowStart).Seconds()
		if secs <= 0 {
			secs = c.cfg.Interval.Seconds()
		}
		if secs <= 0 {
			secs = 1
		}
		for _, sh := range st.Shards {
			load[sh.Shard] += float64(sh.Reads+sh.Writes) / secs
		}
	}
	if got == 0 && len(m.Nodes) > 0 {
		return policy.Stats{}, fmt.Errorf("no node stats")
	}
	out := policy.Stats{At: time.Now(), Window: c.cfg.Interval, ShardLoad: load}
	if err := c.appendLoad(out); err != nil {
		log.Printf("load log: %v", err)
	}
	log.Printf("load shards=%d", len(load))
	return out, nil
}

func (c *Coordinator) fetchStats(ctx context.Context, addr string) (api.NodeStats, error) {
	body, err := c.call(ctx, http.MethodGet, addr+"/stats", nil)
	if err != nil {
		return api.NodeStats{}, err
	}
	var st api.NodeStats
	if err := json.Unmarshal(body, &st); err != nil {
		return api.NodeStats{}, err
	}
	return st, nil
}

func (c *Coordinator) appendLoad(st policy.Stats) error {
	if c.cfg.LoadLog == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.cfg.LoadLog), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(c.cfg.LoadLog, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	if info.Size() == 0 {
		if err := w.Write([]string{"time", "shard", "ops_per_s"}); err != nil {
			return err
		}
	}
	ts := st.At.Format(time.RFC3339Nano)
	for shard, ops := range st.ShardLoad {
		if err := w.Write([]string{ts, strconv.Itoa(int(shard)), strconv.FormatFloat(ops, 'f', 3, 64)}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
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
		c.mu.RLock()
		_, dead := c.dead[id]
		c.mu.RUnlock()
		if dead {
			continue
		}
		pushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := c.putMap(pushCtx, addr, payload)
		cancel()
		if err != nil {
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
	var hb api.Heartbeat
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&hb); err != nil {
		http.Error(w, "invalid heartbeat", http.StatusBadRequest)
		return
	}
	if want, ok := c.cfg.Addrs[hb.Node]; !ok || hb.Node == "" || hb.Addr != want {
		http.Error(w, "unknown node or address", http.StatusBadRequest)
		return
	}
	// Use coordinator receipt time so node clock skew cannot cause false death.
	now := time.Now()
	c.mu.Lock()
	_, resumed := c.dead[hb.Node]
	_, first := c.lastSeen[hb.Node]
	delete(c.dead, hb.Node)
	c.lastSeen[hb.Node] = now
	c.mu.Unlock()
	if resumed {
		log.Printf("node heartbeat resumed node=%s at=%s", hb.Node, now.Format(time.RFC3339Nano))
	}
	if resumed || !first {
		go c.pushMapToNode(hb.Node)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *Coordinator) pushMapToNode(id shardmap.NodeID) {
	m := c.Map()
	payload, err := json.Marshal(m)
	if err != nil {
		log.Printf("map for %s: %v", id, err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.putMap(ctx, m.Nodes[id], payload); err != nil {
		log.Printf("push map to resumed node %s: %v", id, err)
	}
}

func (c *Coordinator) handleNodeHealth(w http.ResponseWriter, r *http.Request) {
	c.mu.RLock()
	status := make([]api.NodeHealth, 0, len(c.cfg.Nodes))
	for _, id := range c.cfg.Nodes {
		h := api.NodeHealth{Node: id, State: "starting"}
		if seen, ok := c.lastSeen[id]; ok {
			h.State = "alive"
			h.LastSeen = &seen
		}
		if detected, ok := c.dead[id]; ok {
			h.State = "dead"
			h.DetectedAt = &detected
		}
		status = append(status, h)
	}
	c.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}
