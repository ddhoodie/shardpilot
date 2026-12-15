// Package client routes requests directly to nodes using a cached shard map.
// On 421 from a node it refreshes the map from the coordinator and retries.
package client

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"shardpilot/internal/shardmap"
)

const maxRetries = 3

var ErrNotFound = errors.New("key not found")

type Client struct {
	coordinator string
	http        *http.Client

	mu sync.RWMutex
	m  shardmap.Map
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
	// TODO(#10): GET coordinator/shardmap.
	return errors.New("not implemented")
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	// TODO(#10)
	return nil, errors.New("not implemented")
}

func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	// TODO(#10)
	return errors.New("not implemented")
}
