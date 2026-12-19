// Package client routes requests directly to nodes using a cached shard map.
// On 421 from a node it refreshes the map from the coordinator and retries.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

const (
	maxAttempts = 3
	freezePause = 20 * time.Millisecond
)

var (
	ErrNotFound   = errors.New("key not found")
	ErrFrozen     = errors.New("shard frozen")
	ErrOverloaded = errors.New("overloaded")
	errNoMap      = errors.New("shard map is empty")
)

// refreshCall is one in-flight map fetch. Concurrent callers wait on it
// instead of each hitting the coordinator.
type refreshCall struct {
	done chan struct{}
	err  error
}

type Client struct {
	coordinator string
	http        *http.Client

	mu       sync.RWMutex
	m        shardmap.Map
	inflight *refreshCall
}

func New(coordinator string) *Client {
	return &Client{
		coordinator: coordinator,
		http: &http.Client{
			Timeout:   2 * time.Second,
			Transport: &http.Transport{MaxIdleConnsPerHost: 256},
		},
	}
}

func (c *Client) Refresh(ctx context.Context) error {
	c.mu.Lock()
	if c.inflight != nil {
		call := c.inflight
		c.mu.Unlock()
		return waitCall(ctx, call)
	}
	call := &refreshCall{done: make(chan struct{})}
	c.inflight = call
	c.mu.Unlock()

	err := c.fetch(ctx)

	c.mu.Lock()
	c.inflight = nil
	call.err = err
	close(call.done)
	c.mu.Unlock()
	return err
}

func waitCall(ctx context.Context, call *refreshCall) error {
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) fetch(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.coordinator+"/shardmap", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("shardmap: %s", resp.Status)
	}
	var m shardmap.Map
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return err
	}
	if len(m.Shards) == 0 {
		return errNoMap
	}
	c.mu.Lock()
	c.m = m
	c.mu.Unlock()
	return nil
}

// Get returns the value and a CSV status: ok, not_found, moved_retry, frozen, overloaded, or error.
func (c *Client) Get(ctx context.Context, key string) ([]byte, string, error) {
	return c.do(ctx, http.MethodGet, key, nil)
}

// Put writes value and returns the same status vocabulary as Get.
func (c *Client) Put(ctx context.Context, key string, value []byte) (string, error) {
	_, status, err := c.do(ctx, http.MethodPut, key, value)
	return status, err
}

func (c *Client) do(ctx context.Context, method, key string, value []byte) ([]byte, string, error) {
	sawMove := false
	sawFreeze := false
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, "error", err
		}
		addr, err := c.addr(key)
		if errors.Is(err, errNoMap) {
			if err := c.Refresh(ctx); err != nil {
				return nil, "error", err
			}
			continue
		}
		if err != nil {
			return nil, "error", err
		}
		code, body, err := c.one(ctx, method, addr, key, value)
		if err != nil {
			if refreshErr := c.Refresh(ctx); refreshErr != nil {
				return nil, "error", refreshErr
			}
			sawMove = true
			continue
		}
		switch code {
		case http.StatusNotFound:
			return nil, "not_found", ErrNotFound
		case api.StatusMoved:
			sawMove = true
			if err := c.Refresh(ctx); err != nil {
				return nil, "error", err
			}
		case api.StatusFrozen:
			sawFreeze = true
			if err := sleep(ctx, freezePause); err != nil {
				return nil, "frozen", err
			}
		case api.StatusOverloaded:
			return nil, "overloaded", ErrOverloaded
		default:
			if code/100 == 2 {
				switch {
				case sawFreeze:
					return body, "frozen", nil
				case sawMove:
					return body, "moved_retry", nil
				default:
					return body, "ok", nil
				}
			}
			return nil, "error", fmt.Errorf("%s %s: status %d", method, key, code)
		}
	}
	if sawFreeze {
		return nil, "frozen", ErrFrozen
	}
	return nil, "error", errors.New("retries exhausted")
}

func (c *Client) addr(key string) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.m.Shards) == 0 {
		return "", errNoMap
	}
	id := shardmap.ShardOf(key)
	if int(id) < 0 || int(id) >= len(c.m.Shards) {
		return "", fmt.Errorf("shard %d out of range", id)
	}
	node := c.m.Shards[id].Primary
	addr := c.m.Nodes[node]
	if addr == "" {
		return "", fmt.Errorf("node %s has no address", node)
	}
	return addr, nil
}

func (c *Client) one(ctx context.Context, method, addr, key string, value []byte) (int, []byte, error) {
	var body io.Reader
	if method == http.MethodPut {
		body = bytes.NewReader(value)
	}
	req, err := http.NewRequestWithContext(ctx, method, addr+"/kv/"+url.PathEscape(key), body)
	if err != nil {
		return 0, nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, b, nil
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
