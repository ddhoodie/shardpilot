package main

import (
	"context"
	"flag"
	"log"
	"time"

	"shardpilot/internal/recoveryexp"
	"shardpilot/internal/shardmap"
)

func main() {
	coord := flag.String("coordinator", "http://coordinator:8000", "coordinator address")
	target := flag.String("target", "n2", "node to crash")
	out := flag.String("out", "/results/recovery", "output directory shared with the host")
	rate := flag.Int("rate", 80, "writes per second to one target shard")
	mode := flag.String("mode", "sync", "replication mode label")
	timeout := flag.String("heartbeat-timeout", "2s", "configured heartbeat timeout label")
	delay := flag.String("replication-delay", "0s", "configured backup delay label")
	wait := flag.Duration("wait", 90*time.Second, "maximum wait for bootstrap or recovery")
	flag.Parse()
	sum, err := recoveryexp.Run(context.Background(), recoveryexp.Config{
		Coordinator: *coord, Target: shardmap.NodeID(*target), OutDir: *out,
		Rate: *rate, Mode: *mode, Timeout: *timeout, Delay: *delay, Wait: *wait,
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("recovery: detection=%.1fms first_read=%.1fms replica_restored=%.1fms acknowledged=%d lost=%d unverified=%d",
		sum.DetectionMS, sum.ReadRecoveryMS, sum.ReplicaRestoreMS,
		sum.AcknowledgedBefore, sum.Lost, sum.Unverified)
}
