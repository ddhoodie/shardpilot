package loadgen

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/shardmap"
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

// Summary is printed at the end of a run.
type Summary struct {
	Count  int
	P50    time.Duration
	P99    time.Duration
	Errors int
}

func Run(ctx context.Context, c *client.Client, cfg Config) error {
	if cfg.Rate <= 0 {
		return errors.New("rate must be positive")
	}
	if cfg.Duration <= 0 {
		return errors.New("duration must be positive")
	}
	if cfg.Scenario == nil {
		return errors.New("scenario is nil")
	}
	if cfg.OutPath == "" {
		return errors.New("output path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(cfg.OutPath), 0o755); err != nil {
		return err
	}

	interval := time.Second / time.Duration(cfg.Rate)
	if interval <= 0 {
		interval = time.Microsecond
	}
	start := time.Now()
	deadline := start.Add(cfg.Duration)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	recs := make(chan Record, cfg.Rate)
	var wg sync.WaitGroup

	type written struct {
		sum Summary
		err error
	}
	done := make(chan written, 1)
	go func() {
		sum, err := writeCSV(cfg.OutPath, recs)
		done <- written{sum, err}
	}()

	next := start
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			break
		}
		if wait := time.Until(next); wait > 0 {
			if err := sleep(ctx, wait); err != nil {
				break
			}
		}
		sentAt := time.Since(start)
		key := cfg.Scenario.Key(sentAt, rng)
		op := "get"
		var val []byte
		if cfg.WriteRatio > 0 && rng.Float64() < cfg.WriteRatio {
			op = "put"
			val = []byte("v")
		}
		wg.Add(1)
		go func(sentAt time.Duration, op, key string, val []byte) {
			defer wg.Done()
			t0 := time.Now()
			var status string
			if op == "put" {
				status, _ = c.Put(ctx, key, val)
			} else {
				_, status, _ = c.Get(ctx, key)
			}
			if status == "" {
				status = "error"
			}
			recs <- Record{
				SentAt:    sentAt,
				Op:        op,
				Key:       key,
				Shard:     int(shardmap.ShardOf(key)),
				LatencyUs: time.Since(t0).Microseconds(),
				Status:    status,
			}
		}(sentAt, op, key, val)
		next = next.Add(interval)
	}
	wg.Wait()
	close(recs)
	res := <-done
	if res.err != nil {
		return res.err
	}
	log.Printf("%s requests=%d p50=%s p99=%s errors=%d", cfg.Scenario.Name(), res.sum.Count, res.sum.P50, res.sum.P99, res.sum.Errors)
	return nil
}

func writeCSV(path string, recs <-chan Record) (Summary, error) {
	f, err := os.Create(path)
	if err != nil {
		return Summary{}, err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write([]string{"sent_at_us", "op", "key", "shard", "latency_us", "status"}); err != nil {
		return Summary{}, err
	}
	var sum Summary
	var lats []int64
	for r := range recs {
		sum.Count++
		if r.Status == "error" {
			sum.Errors++
		}
		lats = append(lats, r.LatencyUs)
		row := []string{
			fmt.Sprintf("%d", r.SentAt.Microseconds()),
			r.Op,
			r.Key,
			fmt.Sprintf("%d", r.Shard),
			fmt.Sprintf("%d", r.LatencyUs),
			r.Status,
		}
		if err := w.Write(row); err != nil {
			return Summary{}, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return Summary{}, err
	}
	sum.P50 = percentile(lats, 0.50)
	sum.P99 = percentile(lats, 0.99)
	return sum, nil
}

func percentile(us []int64, p float64) time.Duration {
	if len(us) == 0 {
		return 0
	}
	sort.Slice(us, func(i, j int) bool { return us[i] < us[j] })
	idx := int(math.Ceil(p*float64(len(us)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(us) {
		idx = len(us) - 1
	}
	return time.Duration(us[idx]) * time.Microsecond
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
