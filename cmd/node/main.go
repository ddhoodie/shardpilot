package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"shardpilot/internal/node"
	"shardpilot/internal/shardmap"
)

func main() {
	id := flag.String("id", "n1", "node id")
	listen := flag.String("listen", ":9000", "listen address")
	advertise := flag.String("advertise", "http://localhost:9000", "address other components use to reach this node")
	coord := flag.String("coordinator", "http://localhost:8000", "coordinator address")
	maxInFlight := flag.Int("max-inflight", 8, "requests served concurrently")
	serviceTime := flag.Duration("service-time", 0, "artificial time spent on each request, e.g. 1ms")
	heartbeatInterval := flag.Duration("heartbeat-interval", 500*time.Millisecond, "time between coordinator heartbeats")
	syncRepl := flag.Bool("sync-replication", true, "acknowledge writes only after replicas have them")
	replicationDelay := flag.Duration("replication-delay", 0, "artificial delay before a backup accepts a replicated write")
	flag.Parse()

	srv := node.New(node.Config{
		ID:                shardmap.NodeID(*id),
		Advertise:         *advertise,
		Coordinator:       *coord,
		MaxInFlight:       *maxInFlight,
		ServiceTime:       *serviceTime,
		HeartbeatInterval: *heartbeatInterval,
		SyncReplication:   *syncRepl,
		ReplicationDelay:  *replicationDelay,
	})
	go srv.RunHeartbeats(make(chan struct{}))

	log.Printf("node %s listening on %s", *id, *listen)
	log.Fatal(http.ListenAndServe(*listen, srv.Handler()))
}
