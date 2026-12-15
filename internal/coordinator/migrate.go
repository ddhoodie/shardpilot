package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"
)

// migrate moves the primary of one shard. Writes to the shard are rejected
// while it is frozen; that pause is the measured cost of a migration.
//
// Protocol:
//  1. freeze the shard on the source
//  2. export from the source, import on the target
//  3. bump map version and push the map to all nodes
//  4. delete the shard on the source (it now answers 421)
func (c *Coordinator) migrate(ctx context.Context, mv policy.Move) (err error) {
	m := c.Map()
	if int(mv.Shard) < 0 || int(mv.Shard) >= len(m.Shards) {
		return fmt.Errorf("shard %d out of range", mv.Shard)
	}
	if m.Shards[mv.Shard].Primary != mv.From {
		return fmt.Errorf("shard %d primary is %s, not %s", mv.Shard, m.Shards[mv.Shard].Primary, mv.From)
	}
	from, to := m.Nodes[mv.From], m.Nodes[mv.To]
	if from == "" || to == "" {
		return fmt.Errorf("missing address for %s or %s", mv.From, mv.To)
	}
	shardURL := strconv.Itoa(int(mv.Shard))
	start := time.Now()
	if _, err = c.call(ctx, http.MethodPost, from+"/shards/"+shardURL+"/freeze", nil); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed && err != nil {
			_, _ = c.call(context.Background(), http.MethodPost, from+"/shards/"+shardURL+"/unfreeze", nil)
		}
	}()
	body, err := c.call(ctx, http.MethodGet, from+"/shards/"+shardURL+"/export", nil)
	if err != nil {
		return err
	}
	var dump api.ShardDump
	if err = json.Unmarshal(body, &dump); err != nil {
		return err
	}
	payload, err := json.Marshal(dump)
	if err != nil {
		return err
	}
	if _, err = c.call(ctx, http.MethodPost, to+"/shards/"+shardURL+"/import", payload); err != nil {
		return err
	}
	if err = c.Update(ctx, func(next *shardmap.Map) {
		next.Shards[mv.Shard].Primary = mv.To
	}); err != nil {
		return err
	}
	committed = true
	freezeFor := time.Since(start)
	if _, err = c.call(ctx, http.MethodDelete, from+"/shards/"+shardURL, nil); err != nil {
		return err
	}
	log.Printf("migrated shard %d %s->%s keys=%d freeze=%s", mv.Shard, mv.From, mv.To, len(dump.Data), freezeFor)
	return nil
}

func (c *Coordinator) call(ctx context.Context, method, url string, body []byte) ([]byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, r)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return b, fmt.Errorf("%s %s: %s", method, url, resp.Status)
	}
	return b, nil
}
