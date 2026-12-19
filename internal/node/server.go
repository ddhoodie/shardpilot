package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

type Config struct {
	ID          shardmap.NodeID
	Advertise   string
	Coordinator string
	// MaxInFlight and ServiceTime make the node's capacity finite, so a hot
	// shard queues up and shows in p99 even on a laptop.
	MaxInFlight int
	ServiceTime time.Duration
	// HeartbeatInterval is the period between reports to the coordinator.
	HeartbeatInterval time.Duration
	// SyncReplication selects synchronous or asynchronous replication.
	SyncReplication bool
	// ReplicationDelay is applied by a backup before accepting each update.
	ReplicationDelay time.Duration
}

type Server struct {
	cfg   Config
	store *Store
	// slots limits how many KV requests run at once. Nil means no limit.
	slots             chan struct{}
	replicationClient *http.Client
	queueMu           sync.Mutex
	queues            map[shardmap.ShardID]chan replicationJob
}

func New(cfg Config) *Server {
	var slots chan struct{}
	if cfg.MaxInFlight > 0 {
		slots = make(chan struct{}, cfg.MaxInFlight)
	}
	return &Server{cfg: cfg, store: NewStore(), slots: slots,
		replicationClient: &http.Client{Timeout: 2 * time.Second},
		queues:            make(map[shardmap.ShardID]chan replicationJob)}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("PUT /shardmap", s.handleShardMap)
	mux.HandleFunc("POST /shards/{id}/freeze", s.handleFreeze)
	mux.HandleFunc("POST /shards/{id}/unfreeze", s.handleUnfreeze)
	mux.HandleFunc("GET /shards/{id}/export", s.handleExport)
	mux.HandleFunc("POST /shards/{id}/import", s.handleImport)
	mux.HandleFunc("DELETE /shards/{id}", s.handleDelete)
	mux.HandleFunc("POST /replicate", s.handleReplicate)
	return mux
}

// RunHeartbeats reports liveness immediately and then at a fixed interval.
// A failed report is retried on the next tick; it does not stop KV serving.
func (s *Server) RunHeartbeats(stop <-chan struct{}) {
	interval := s.cfg.HeartbeatInterval
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	httpClient := &http.Client{Timeout: time.Second}
	failing := false
	for {
		select {
		case <-stop:
			return
		default:
		}
		if err := s.sendHeartbeat(httpClient); err != nil {
			if !failing {
				log.Printf("heartbeat send failed node=%s: %v", s.cfg.ID, err)
			}
			failing = true
		} else if failing {
			log.Printf("heartbeat sending resumed node=%s", s.cfg.ID)
			failing = false
		}
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) sendHeartbeat(client *http.Client) error {
	body, err := json.Marshal(api.Heartbeat{Node: s.cfg.ID, Addr: s.cfg.Advertise, At: time.Now()})
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, s.cfg.Coordinator+"/heartbeat", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("coordinator returned %s", resp.Status)
	}
	return nil
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !s.store.Owns(shardmap.ShardOf(key)) {
		s.writeStoreErr(w, ErrNotOwner)
		return
	}
	release, err := s.acquire(r.Context())
	if err != nil {
		http.Error(w, err.Error(), api.StatusFrozen)
		return
	}
	defer release()
	val, err := s.store.Get(key)
	if err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.Write(val)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !s.store.Owns(shardmap.ShardOf(key)) {
		s.writeStoreErr(w, ErrNotOwner)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	release, err := s.acquire(r.Context())
	if err != nil {
		http.Error(w, err.Error(), api.StatusFrozen)
		return
	}
	defer release()
	if err := s.store.PutWith(key, body, func(a shardmap.Assignment, nodes map[shardmap.NodeID]string) error {
		if len(a.Replicas) == 0 {
			return nil
		}
		job := replicationJob{request: api.ReplicateRequest{
			Shard: shardmap.ShardOf(key), Epoch: a.Epoch, Key: key, Value: append([]byte(nil), body...),
		}}
		for _, id := range a.Replicas {
			addr := nodes[id]
			if addr == "" {
				return ErrReplicationUnavailable
			}
			job.targets = append(job.targets, addr)
		}
		if s.cfg.SyncReplication {
			if err := s.sendReplication(r.Context(), job); err != nil {
				return fmt.Errorf("%w: %v", ErrReplicationUnavailable, err)
			}
			return nil
		}
		queue := s.replicationQueue(job.request.Shard)
		select {
		case queue <- job:
			return nil
		default:
			return ErrReplicationQueueFull
		}
	}); err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// acquire waits for a free slot, then sleeps for ServiceTime while holding it.
func (s *Server) acquire(ctx context.Context) (func(), error) {
	if s.slots != nil {
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.cfg.ServiceTime > 0 {
		timer := time.NewTimer(s.cfg.ServiceTime)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			s.release()
			return nil, ctx.Err()
		}
	}
	return s.release, nil
}

func (s *Server) release() {
	if s.slots != nil {
		<-s.slots
	}
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.store.TakeStats(s.cfg.ID))
}

func (s *Server) handleShardMap(w http.ResponseWriter, r *http.Request) {
	var m shardmap.Map
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.store.ApplyMap(m, s.cfg.ID)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) writeStoreErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotOwner):
		w.Header().Set(api.HeaderMapVersion, strconv.FormatUint(s.store.Version(), 10))
		http.Error(w, "moved", api.StatusMoved)
	case errors.Is(err, ErrNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	case errors.Is(err, ErrFrozen):
		http.Error(w, "frozen", api.StatusFrozen)
	case errors.Is(err, ErrReplicaNotReady), errors.Is(err, ErrReplicationUnavailable), errors.Is(err, ErrReplicationQueueFull):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *Server) shardID(w http.ResponseWriter, r *http.Request) (shardmap.ShardID, bool) {
	n, err := strconv.Atoi(r.PathValue("id"))
	if err != nil {
		http.Error(w, "bad shard id", http.StatusBadRequest)
		return 0, false
	}
	return shardmap.ShardID(n), true
}

func (s *Server) handleFreeze(w http.ResponseWriter, r *http.Request) {
	id, ok := s.shardID(w, r)
	if !ok {
		return
	}
	if err := s.store.Freeze(id); err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUnfreeze(w http.ResponseWriter, r *http.Request) {
	id, ok := s.shardID(w, r)
	if !ok {
		return
	}
	if err := s.store.Unfreeze(id); err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	id, ok := s.shardID(w, r)
	if !ok {
		return
	}
	dump, err := s.store.Export(id, s.cfg.ID)
	if err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(dump)
}

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	var dump api.ShardDump
	if err := json.NewDecoder(r.Body).Decode(&dump); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.store.Import(dump)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	id, ok := s.shardID(w, r)
	if !ok {
		return
	}
	s.store.Delete(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) {
	var req api.ReplicateRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid replication request", http.StatusBadRequest)
		return
	}
	if s.cfg.ReplicationDelay > 0 {
		timer := time.NewTimer(s.cfg.ReplicationDelay)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}
	if err := s.store.Replicate(req, s.cfg.ID); err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func notImplemented(w http.ResponseWriter, issue string) {
	http.Error(w, "not implemented, see issue "+issue, http.StatusNotImplemented)
}
