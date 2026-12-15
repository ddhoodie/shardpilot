package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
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
	// SyncReplication selects synchronous or asynchronous replication.
	SyncReplication bool
}

type Server struct {
	cfg   Config
	store *Store
	// slots limits how many KV requests run at once. Nil means no limit.
	slots chan struct{}
}

func New(cfg Config) *Server {
	var slots chan struct{}
	if cfg.MaxInFlight > 0 {
		slots = make(chan struct{}, cfg.MaxInFlight)
	}
	return &Server{cfg: cfg, store: NewStore(), slots: slots}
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

// RunHeartbeats sends heartbeats to the coordinator until stop is closed.
func (s *Server) RunHeartbeats(stop <-chan struct{}) {
	// TODO(#19)
	<-stop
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
	if err := s.store.Put(key, body); err != nil {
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
	dump, err := s.store.Export(id)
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

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#21") }

func notImplemented(w http.ResponseWriter, issue string) {
	http.Error(w, "not implemented, see issue "+issue, http.StatusNotImplemented)
}
