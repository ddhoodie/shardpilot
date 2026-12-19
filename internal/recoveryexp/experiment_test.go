package recoveryexp

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"shardpilot/internal/client"
	"shardpilot/internal/shardmap"
)

func TestAuditCountsOnlyPreCrashAcknowledgements(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		switch r.PathValue("key") {
		case "retained":
			w.Write([]byte("retained"))
		case "gone":
			http.NotFound(w, r)
		case "wrong":
			w.Write([]byte("old"))
		case "unverified":
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected key %q", r.PathValue("key"))
		}
	})
	node := httptest.NewServer(mux)
	defer node.Close()
	coord := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(shardmap.RoundRobin([]shardmap.NodeID{"n1"}, map[shardmap.NodeID]string{"n1": node.URL}, 0))
	}))
	defer coord.Close()
	cl := client.New(coord.URL)
	if err := cl.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	crash := time.Now()
	writes := []write{
		{Key: "retained", Value: "retained", At: crash.Add(-time.Second), State: "ok"},
		{Key: "gone", Value: "gone", At: crash.Add(-time.Second), State: "ok"},
		{Key: "wrong", Value: "wrong", At: crash.Add(-time.Second), State: "ok"},
		{Key: "unverified", Value: "unverified", At: crash.Add(-time.Second), State: "ok"},
		{Key: "after", Value: "after", At: crash.Add(time.Second), State: "ok"},
	}
	dir := t.TempDir()
	sum := Summary{AcknowledgedBefore: 4}
	if err := audit(context.Background(), cl, dir, crash, writes, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Retained != 1 || sum.Lost != 2 || sum.Unverified != 1 {
		t.Fatalf("audit = %+v", sum)
	}
	f, err := os.Open(filepath.Join(dir, "writes.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 5 {
		t.Fatalf("CSV has %d rows, want header plus four pre-crash writes", len(rows))
	}
}

func TestTargetShardWaitsForSeededBackups(t *testing.T) {
	ids := []shardmap.NodeID{"n1", "n2", "n3"}
	m := shardmap.RoundRobin(ids, map[shardmap.NodeID]string{"n1": "one", "n2": "two", "n3": "three"}, 1)
	shard, err := targetShard(m, "n2")
	if err != nil || m.Shards[shard].Primary != "n2" {
		t.Fatalf("targetShard = %d, %v", shard, err)
	}
	m.Shards[shard].Replicas = nil
	if _, err := targetShard(m, "n2"); err == nil {
		t.Fatal("selected shard while a backup is unseeded")
	}
}
