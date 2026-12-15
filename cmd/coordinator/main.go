package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"strings"
	"time"

	"shardpilot/internal/coordinator"
	"shardpilot/internal/policy"
	"shardpilot/internal/shardmap"
)

func main() {
	listen := flag.String("listen", ":8000", "listen address")
	nodes := flag.String("nodes", "n1=http://localhost:9001,n2=http://localhost:9002,n3=http://localhost:9003", "comma-separated id=address list")
	replicas := flag.Int("replicas", 0, "replicas per shard in addition to the primary")
	interval := flag.Duration("interval", 10*time.Second, "control loop interval")
	policyName := flag.String("policy", "static", "static | reactive | predictive")
	forecaster := flag.String("forecaster", "http://localhost:7000", "forecaster address")
	hbTimeout := flag.Duration("heartbeat-timeout", 2*time.Second, "silence after which a node is declared dead")
	loadLog := flag.String("load-log", "results/load.csv", "CSV of ops/s per shard, empty to disable")
	flag.Parse()

	ids, addrs := parseNodes(*nodes)
	pol, err := policy.New(*policyName, policy.Options{ForecasterURL: *forecaster})
	if err != nil {
		log.Fatal(err)
	}

	c := coordinator.New(coordinator.Config{
		Nodes:            ids,
		Addrs:            addrs,
		ReplicaCount:     *replicas,
		Interval:         *interval,
		Policy:           pol,
		LoadLog:          *loadLog,
		HeartbeatTimeout: *hbTimeout,
	})
	ctx := context.Background()
	go c.Run(ctx)
	go c.RunFailureDetector(ctx)

	log.Printf("coordinator listening on %s, policy %s, nodes %v", *listen, pol.Name(), ids)
	log.Fatal(http.ListenAndServe(*listen, c.Handler()))
}

func parseNodes(s string) ([]shardmap.NodeID, map[shardmap.NodeID]string) {
	var ids []shardmap.NodeID
	addrs := make(map[shardmap.NodeID]string)
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		if !ok {
			log.Fatalf("bad node spec %q, want id=address", part)
		}
		ids = append(ids, shardmap.NodeID(id))
		addrs[shardmap.NodeID(id)] = addr
	}
	return ids, addrs
}
