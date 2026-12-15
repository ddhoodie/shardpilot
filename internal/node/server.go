package node

import (
	"net/http"
	"time"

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

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#5") }

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#5") }

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#7") }

func (s *Server) handleShardMap(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#5") }

func (s *Server) handleFreeze(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleUnfreeze(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#8") }

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) { notImplemented(w, "#21") }

func notImplemented(w http.ResponseWriter, issue string) {
	http.Error(w, "not implemented, see issue "+issue, http.StatusNotImplemented)
}
