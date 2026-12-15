package node

import (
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
}

func New(cfg Config) *Server {
	return &Server{cfg: cfg, store: NewStore()}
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
	val, err := s.store.Get(r.PathValue("key"))
	if err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.Write(val)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.store.Put(r.PathValue("key"), body); err != nil {
		s.writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#7") }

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

func (s *Server) handleFreeze(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleUnfreeze(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#21") }

func notImplemented(w http.ResponseWriter, issue string) {
	http.Error(w, "not implemented, see issue "+issue, http.StatusNotImplemented)
}
