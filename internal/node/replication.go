package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

const asyncQueueSize = 1024

type replicationJob struct {
	request api.ReplicateRequest
	targets []string
}

func (s *Server) replicationQueue(id shardmap.ShardID) chan replicationJob {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if queue := s.queues[id]; queue != nil {
		return queue
	}
	queue := make(chan replicationJob, asyncQueueSize)
	s.queues[id] = queue
	go s.runReplicationQueue(queue)
	return queue
}

// One worker per shard preserves write order on its backups. A crash loses
// jobs still in this in-memory queue, which is the async experiment's loss
// window.
func (s *Server) runReplicationQueue(queue <-chan replicationJob) {
	for job := range queue {
		failing := false
		for s.store.IsReplicationCurrent(job.request.Shard, s.cfg.ID, job.request.Epoch, job.targets) {
			if err := s.sendReplication(context.Background(), job); err == nil {
				if failing {
					log.Printf("replication resumed shard=%d", job.request.Shard)
				}
				break
			} else if !failing {
				log.Printf("replication stalled shard=%d: %v", job.request.Shard, err)
				failing = true
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (s *Server) sendReplication(ctx context.Context, job replicationJob) error {
	body, err := json.Marshal(job.request)
	if err != nil {
		return err
	}
	for _, addr := range job.targets {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/replicate", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.replicationClient.Do(req)
		if err != nil {
			return fmt.Errorf("replicate to %s: %w", addr, err)
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("replicate to %s: %s", addr, resp.Status)
		}
	}
	return nil
}
