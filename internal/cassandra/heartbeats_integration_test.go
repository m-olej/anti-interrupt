//go:build integration

package cassandra

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"anti-interrupt/internal/config"
)

// Run with a migrated cluster:  go test -tags integration -race ./internal/cassandra
// Nodes come from CASSANDRA_NODES (comma separated, default 127.0.0.1:9042).
func newIntegrationStore(t *testing.T) *HeartbeatStore {
	t.Helper()
	nodes := os.Getenv("CASSANDRA_NODES")
	if nodes == "" {
		nodes = "127.0.0.1:9042"
	}
	sess, err := NewSession(config.CassandraConfig{Nodes: strings.Split(nodes, ","), Keyspace: "anti_interrupt"})
	if err != nil {
		t.Skipf("cassandra unavailable: %v", err)
	}
	t.Cleanup(sess.Close)
	return NewHeartbeatStore(sess)
}

func TestHeartbeatTTLExpiry(t *testing.T) {
	s := newIntegrationStore(t)
	ctx := context.Background()
	room := fmt.Sprintf("it-hb-%d", time.Now().UnixNano())

	if err := s.WriteHeartbeat(ctx, room, 1, "u1", time.Now(), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	alive, err := s.TurnHasLiveHeartbeat(ctx, room, 1)
	if err != nil || !alive {
		t.Fatalf("alive=%v err=%v, want live heartbeat", alive, err)
	}
	if alive, _ := s.TurnHasLiveHeartbeat(ctx, room, 2); alive {
		t.Fatal("turn 2 must not see turn 1's heartbeat")
	}

	// Gone within TTL + tolerance.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if alive, err = s.TurnHasLiveHeartbeat(ctx, room, 1); err == nil && !alive {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("heartbeat still present 4 s after a 2 s TTL write (err=%v)", err)
}

func TestHeartbeatSkewedSeenAtStillExpires(t *testing.T) {
	s := newIntegrationStore(t)
	ctx := context.Background()
	room := fmt.Sprintf("it-hb-skew-%d", time.Now().UnixNano())
	// A +60 s client clock only changes seen_at; the server-side TTL governs expiry.
	if err := s.WriteHeartbeat(ctx, room, 1, "u1", time.Now().Add(60*time.Second), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if alive, err := s.TurnHasLiveHeartbeat(ctx, room, 1); err != nil || alive {
		t.Fatalf("alive=%v err=%v, want expired", alive, err)
	}
}
