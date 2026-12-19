package node

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"shardpilot/internal/api"
)

func TestRunHeartbeatsSendsUntilStopped(t *testing.T) {
	received := make(chan api.Heartbeat, 4)
	coordinator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/heartbeat" {
			http.Error(w, "wrong route", http.StatusNotFound)
			return
		}
		var hb api.Heartbeat
		if err := json.NewDecoder(r.Body).Decode(&hb); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		received <- hb
		w.WriteHeader(http.StatusNoContent)
	}))
	defer coordinator.Close()

	srv := New(Config{ID: "n1", Advertise: "http://n1", Coordinator: coordinator.URL, HeartbeatInterval: 20 * time.Millisecond})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		srv.RunHeartbeats(stop)
		close(done)
	}()
	for i := 0; i < 2; i++ {
		select {
		case hb := <-received:
			if hb.Node != "n1" || hb.Addr != "http://n1" || hb.At.IsZero() {
				t.Fatalf("heartbeat = %+v", hb)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for heartbeat")
		}
	}
	close(stop)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat sender did not stop")
	}
}
