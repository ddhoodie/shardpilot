package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"shardpilot/internal/api"
	"shardpilot/internal/shardmap"
)

func TestHeartbeatDetectionAndRecovery(t *testing.T) {
	coord := New(Config{
		Nodes:            []shardmap.NodeID{"n1"},
		Addrs:            map[shardmap.NodeID]string{"n1": "http://n1"},
		HeartbeatTimeout: 80 * time.Millisecond,
	})
	server := httptest.NewServer(coord.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go coord.RunFailureDetector(ctx)

	if got := nodeHealth(t, server.URL); got.State != "starting" {
		t.Fatalf("initial state = %s, want starting", got.State)
	}
	sendTestHeartbeat(t, server.URL, "n1", "http://n1", http.StatusNoContent)
	if got := nodeHealth(t, server.URL); got.State != "alive" || got.LastSeen == nil {
		t.Fatalf("after heartbeat = %+v, want alive with last_seen", got)
	}

	deadline := time.Now().Add(time.Second)
	var dead api.NodeHealth
	for {
		dead = nodeHealth(t, server.URL)
		if dead.State == "dead" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node never detected dead: %+v", dead)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if dead.DetectedAt == nil {
		t.Fatalf("dead node has no detection time: %+v", dead)
	}
	// Rechecking a dead node must not create another failure event.
	coord.detectFailures(time.Now().Add(time.Second))
	if got := nodeHealth(t, server.URL); !got.DetectedAt.Equal(*dead.DetectedAt) {
		t.Fatalf("detection time changed from %s to %s", dead.DetectedAt, got.DetectedAt)
	}

	sendTestHeartbeat(t, server.URL, "n1", "http://n1", http.StatusNoContent)
	if got := nodeHealth(t, server.URL); got.State != "alive" || got.DetectedAt != nil {
		t.Fatalf("after recovery = %+v, want alive", got)
	}
	sendTestHeartbeat(t, server.URL, "n1", "http://wrong", http.StatusBadRequest)
	if got := nodeHealth(t, server.URL); got.State != "alive" {
		t.Fatalf("invalid heartbeat changed state: %+v", got)
	}
}

func nodeHealth(t *testing.T, base string) api.NodeHealth {
	t.Helper()
	resp, err := http.Get(base + "/nodes/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health: %s", resp.Status)
	}
	var nodes []api.NodeHealth
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("health returned %d nodes, want 1", len(nodes))
	}
	return nodes[0]
}

func sendTestHeartbeat(t *testing.T, base string, id shardmap.NodeID, addr string, want int) {
	t.Helper()
	body, err := json.Marshal(api.Heartbeat{Node: id, Addr: addr, At: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(base+"/heartbeat", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("heartbeat status = %s, want %d", resp.Status, want)
	}
}
