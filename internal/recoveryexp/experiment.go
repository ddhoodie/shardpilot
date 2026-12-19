package recoveryexp

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/client"
	"shardpilot/internal/shardmap"
)

type Config struct {
	Coordinator string
	Target      shardmap.NodeID
	OutDir      string
	Rate        int
	Mode        string
	Timeout     string
	Delay       string
	Wait        time.Duration
}

type Summary struct {
	Mode               string           `json:"mode"`
	HeartbeatTimeout   string           `json:"heartbeat_timeout"`
	ReplicationDelay   string           `json:"replication_delay"`
	WriteRate          int              `json:"write_rate"`
	Target             shardmap.NodeID  `json:"target"`
	Shard              shardmap.ShardID `json:"shard"`
	CrashAt            time.Time        `json:"crash_at"`
	DetectedAt         time.Time        `json:"detected_at"`
	FirstReadAt        time.Time        `json:"first_read_at"`
	ReplicaRestoredAt  time.Time        `json:"replica_restored_at"`
	DetectionMS        float64          `json:"detection_ms"`
	ReadRecoveryMS     float64          `json:"read_recovery_ms"`
	ReplicaRestoreMS   float64          `json:"replica_restore_ms"`
	AcknowledgedBefore int              `json:"acknowledged_before_crash"`
	Retained           int              `json:"retained"`
	Lost               int              `json:"lost"`
	Unverified         int              `json:"unverified"`
}

type write struct {
	Key   string
	Value string
	At    time.Time
	State string
}

// Run measures one abrupt primary crash. A host script creates crash.txt using
// Docker's FinishedAt timestamp; only acknowledgements before that instant
// enter the loss denominator.
func Run(ctx context.Context, cfg Config) (Summary, error) {
	if cfg.Coordinator == "" || cfg.Target == "" || cfg.OutDir == "" || cfg.Rate <= 0 || cfg.Wait <= 0 {
		return Summary{}, errors.New("coordinator, target, output directory, positive rate and wait are required")
	}
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return Summary{}, err
	}
	cl := client.New(cfg.Coordinator)
	httpClient := &http.Client{Timeout: 2 * time.Second}
	setupCtx, cancel := context.WithTimeout(ctx, cfg.Wait)
	defer cancel()
	var m shardmap.Map
	var shard shardmap.ShardID
	for {
		var err error
		m, err = getMap(setupCtx, httpClient, cfg.Coordinator)
		if err == nil {
			shard, err = targetShard(m, cfg.Target)
		}
		if err == nil {
			break
		}
		if err := pause(setupCtx, 100*time.Millisecond); err != nil {
			return Summary{}, fmt.Errorf("waiting for seeded backup: %w", err)
		}
	}
	if err := cl.Refresh(setupCtx); err != nil {
		return Summary{}, err
	}
	sentinel := keyForShard(shard, "sentinel", 0)
	value := []byte("ready")
	if _, err := cl.Put(setupCtx, sentinel, value); err != nil {
		return Summary{}, fmt.Errorf("seed sentinel: %w", err)
	}
	backup := m.Shards[shard].Replicas[0]
	for {
		got, err := exportValue(setupCtx, httpClient, m.Nodes[backup], shard, sentinel)
		if err == nil && string(got) == string(value) {
			break
		}
		if err := pause(setupCtx, 50*time.Millisecond); err != nil {
			return Summary{}, fmt.Errorf("sentinel did not reach backup: %w", err)
		}
	}
	if err := os.WriteFile(filepath.Join(cfg.OutDir, "ready.txt"), []byte(time.Now().UTC().Format(time.RFC3339Nano)+"\n"), 0o644); err != nil {
		return Summary{}, err
	}

	var mu sync.Mutex
	var writes []write
	var wg sync.WaitGroup
	interval := time.Second / time.Duration(cfg.Rate)
	if interval < time.Microsecond {
		interval = time.Microsecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	marker := filepath.Join(cfg.OutDir, "crash.txt")
	var crashAt time.Time
	seq := 0
	for crashAt.IsZero() {
		if b, err := os.ReadFile(marker); err == nil {
			crashAt, err = time.Parse(time.RFC3339Nano, strings.TrimSpace(string(b)))
			if err != nil {
				return Summary{}, fmt.Errorf("invalid crash timestamp: %w", err)
			}
			break
		} else if !os.IsNotExist(err) {
			return Summary{}, err
		}
		select {
		case <-ctx.Done():
			return Summary{}, ctx.Err()
		case <-ticker.C:
			seq++
			key := keyForShard(shard, "write", seq)
			wg.Add(1)
			go func() {
				defer wg.Done()
				status, err := cl.Put(ctx, key, []byte(key))
				if err != nil {
					return
				}
				mu.Lock()
				writes = append(writes, write{Key: key, Value: key, At: time.Now(), State: status})
				mu.Unlock()
			}()
		}
	}
	sum := Summary{Mode: cfg.Mode, HeartbeatTimeout: cfg.Timeout, ReplicationDelay: cfg.Delay,
		WriteRate: cfg.Rate, Target: cfg.Target, Shard: shard, CrashAt: crashAt}
	recoverCtx, stop := context.WithTimeout(ctx, cfg.Wait)
	defer stop()
	for sum.FirstReadAt.IsZero() || sum.ReplicaRestoredAt.IsZero() || sum.DetectedAt.IsZero() {
		if err := recoverCtx.Err(); err != nil {
			return sum, fmt.Errorf("waiting for recovery: %w", err)
		}
		if sum.DetectedAt.IsZero() {
			if detected, err := detectedAt(recoverCtx, httpClient, cfg.Coordinator, cfg.Target); err == nil {
				sum.DetectedAt = detected
			}
		}
		if current, err := getMap(recoverCtx, httpClient, cfg.Coordinator); err == nil && current.Shards[shard].Primary != cfg.Target {
			if sum.FirstReadAt.IsZero() {
				got, _, err := cl.Get(recoverCtx, sentinel)
				if err == nil && string(got) == string(value) {
					sum.FirstReadAt = time.Now()
				}
			}
			if sum.ReplicaRestoredAt.IsZero() && len(current.Shards[shard].Replicas) > 0 {
				sum.ReplicaRestoredAt = time.Now()
			}
		}
		if sum.FirstReadAt.IsZero() || sum.ReplicaRestoredAt.IsZero() || sum.DetectedAt.IsZero() {
			if err := pause(recoverCtx, 50*time.Millisecond); err != nil {
				return sum, fmt.Errorf("waiting for recovery: %w", err)
			}
		}
	}
	sum.DetectionMS = elapsedMS(sum.CrashAt, sum.DetectedAt)
	sum.ReadRecoveryMS = elapsedMS(sum.CrashAt, sum.FirstReadAt)
	sum.ReplicaRestoreMS = elapsedMS(sum.CrashAt, sum.ReplicaRestoredAt)
	wg.Wait()
	mu.Lock()
	confirmed := append([]write(nil), writes...)
	mu.Unlock()
	for _, w := range confirmed {
		if !w.At.Before(crashAt) {
			continue
		}
		sum.AcknowledgedBefore++
	}
	if err := audit(ctx, cl, cfg.OutDir, crashAt, confirmed, &sum); err != nil {
		return sum, err
	}
	b, err := json.MarshalIndent(sum, "", "  ")
	if err != nil {
		return sum, err
	}
	return sum, os.WriteFile(filepath.Join(cfg.OutDir, "summary.json"), append(b, '\n'), 0o644)
}

func elapsedMS(from, to time.Time) float64 { return float64(to.Sub(from).Microseconds()) / 1000 }

func targetShard(m shardmap.Map, target shardmap.NodeID) (shardmap.ShardID, error) {
	if len(m.Shards) != shardmap.NumShards {
		return 0, errors.New("shard map is incomplete")
	}
	for _, a := range m.Shards {
		if len(a.Replicas) == 0 {
			return 0, errors.New("waiting for all initial backups")
		}
	}
	for i, a := range m.Shards {
		if a.Primary == target && len(a.Replicas) > 0 && a.Replicas[0] != target {
			return shardmap.ShardID(i), nil
		}
	}
	return 0, fmt.Errorf("no seeded shard on %s", target)
}

func keyForShard(shard shardmap.ShardID, kind string, seq int) string {
	for suffix := 0; ; suffix++ {
		key := fmt.Sprintf("recovery-%s-%d-%d", kind, seq, suffix)
		if shardmap.ShardOf(key) == shard {
			return key
		}
	}
}

func getMap(ctx context.Context, h *http.Client, base string) (shardmap.Map, error) {
	var m shardmap.Map
	err := getJSON(ctx, h, base+"/shardmap", &m)
	return m, err
}

func detectedAt(ctx context.Context, h *http.Client, base string, target shardmap.NodeID) (time.Time, error) {
	var health []api.NodeHealth
	if err := getJSON(ctx, h, base+"/nodes/health", &health); err != nil {
		return time.Time{}, err
	}
	for _, node := range health {
		if node.Node == target && node.State == "dead" && node.DetectedAt != nil {
			return *node.DetectedAt, nil
		}
	}
	return time.Time{}, errors.New("failure not detected yet")
}

func exportValue(ctx context.Context, h *http.Client, base string, shard shardmap.ShardID, key string) ([]byte, error) {
	var dump api.ShardDump
	if err := getJSON(ctx, h, base+"/shards/"+strconv.Itoa(int(shard))+"/export", &dump); err != nil {
		return nil, err
	}
	return dump.Data[key], nil
}

func getJSON(ctx context.Context, h *http.Client, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := h.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func audit(ctx context.Context, cl *client.Client, dir string, crashAt time.Time, writes []write, sum *Summary) error {
	f, err := os.Create(filepath.Join(dir, "writes.csv"))
	if err != nil {
		return err
	}
	defer f.Close()
	csvWriter := csv.NewWriter(f)
	if err := csvWriter.Write([]string{"key", "ack_at", "status", "result"}); err != nil {
		return err
	}
	for _, w := range writes {
		if !w.At.Before(crashAt) {
			continue
		}
		got, _, err := cl.Get(ctx, w.Key)
		result := "retained"
		switch {
		case errors.Is(err, client.ErrNotFound), err == nil && string(got) != w.Value:
			result = "lost"
			sum.Lost++
		case err != nil:
			result = "unverified"
			sum.Unverified++
		default:
			sum.Retained++
		}
		if err := csvWriter.Write([]string{w.Key, w.At.UTC().Format(time.RFC3339Nano), w.State, result}); err != nil {
			return err
		}
	}
	csvWriter.Flush()
	return csvWriter.Error()
}

func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
