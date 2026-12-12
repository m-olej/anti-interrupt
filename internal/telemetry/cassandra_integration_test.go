//go:build integration

package telemetry

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"

	"anti-interrupt/internal/cassandra"
	"anti-interrupt/internal/config"
)

// Run with: docker compose up -d --wait && go run ./cmd/anti-interrupt migrate --nodes 127.0.0.1:9042
// then: go test -tags integration -race ./internal/telemetry/
// CASSANDRA_NODES overrides the default 127.0.0.1:9042.
func integrationSession(t *testing.T) *gocql.Session {
	t.Helper()
	nodes := []string{"127.0.0.1:9042"}
	if env := os.Getenv("CASSANDRA_NODES"); env != "" {
		nodes = strings.Split(env, ",")
	}
	// Same session settings as the runtime (token-aware routing, timeouts).
	s, err := cassandra.NewSession(config.CassandraConfig{Nodes: nodes, Keyspace: "anti_interrupt"})
	if err != nil {
		t.Skipf("cassandra unavailable at %v: %v", nodes, err)
	}
	t.Cleanup(s.Close)
	return s.Session
}

func TestIntegrationWriteReadBackAndTTL(t *testing.T) {
	sess := integrationSession(t)
	store := &CassandraStore{Session: sess, Consistency: gocql.Quorum}
	room := fmt.Sprintf("it-%d", time.Now().UnixNano()) // unique per test run

	stats := NewStats()
	w := NewWriter(store, WriterConfig{BatchFrames: 25, BatchWait: 10 * time.Millisecond}, stats)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	gens := []*Generator{NewGenerator(1, room, "u1", DefaultProfile), NewGenerator(1, room, "u2", DefaultProfile)}
	if err := Drive(ctx, DriverConfig{Freq: 100, Duration: time.Second}, gens, w.Submit, stats); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	snap := stats.Snapshot()
	if snap.Failed != 0 || snap.Dropped != 0 || snap.Acked != snap.Generated {
		t.Fatalf("lossy ingest: %+v", snap)
	}

	// Frames may straddle a minute boundary; read every bucket the run touched.
	var got int
	now := time.Now().UTC()
	for _, b := range []string{MinuteBucket(now.Add(-time.Minute)), MinuteBucket(now)} {
		fs, err := store.ReadBucket(ctx, room, b)
		if err != nil {
			t.Fatal(err)
		}
		got += len(fs)
	}
	if uint64(got) != snap.Acked {
		t.Fatalf("read back %d rows, acked %d", got, snap.Acked)
	}

	var ttl int
	if err := sess.Query(`SELECT TTL(event_category) FROM audio_telemetry WHERE room_id = ? AND minute_bucket = ? LIMIT 1`,
		room, MinuteBucket(now)).WithContext(ctx).Scan(&ttl); err != nil && err != gocql.ErrNotFound {
		t.Fatal(err)
	} else if err == nil && (ttl <= 0 || ttl > int(TTL.Seconds())) {
		t.Fatalf("row TTL %d, want (0, %d]", ttl, int(TTL.Seconds()))
	}
}
