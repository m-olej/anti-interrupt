//go:build integration

package arbiter

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"

	"anti-interrupt/internal/cassandra"
	"anti-interrupt/internal/config"
	"anti-interrupt/internal/domain"
	"anti-interrupt/internal/schema"
)

// Run with: docker compose up -d --wait && go test -race -tags integration ./internal/arbiter/
// CASSANDRA_NODES overrides the default 127.0.0.1:9042 (comma-separated host:port).

func integrationSession(t *testing.T) gocqlx.Session {
	t.Helper()
	nodes := []string{"127.0.0.1:9042"}
	if env := os.Getenv("CASSANDRA_NODES"); env != "" {
		nodes = strings.Split(env, ",")
	}
	cfg := config.CassandraConfig{Nodes: nodes, Replication_factor: 3, Keyspace: "anti_interrupt"}
	probe, err := gocql.NewCluster(nodes...).CreateSession()
	if err != nil {
		t.Skipf("Cassandra unavailable at %v (start it with `docker compose up -d --wait`): %v", nodes, err)
	}
	probe.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := schema.Run(ctx, cfg); err != nil {
		t.Fatalf("migrations: %v", err)
	}
	sess, err := cassandra.NewSession(cfg)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	t.Cleanup(sess.Close)
	return sess
}

func uniqueRoom(t *testing.T) string {
	return fmt.Sprintf("it-%s-%d", t.Name(), time.Now().UnixNano())
}

func TestIntegrationSingleClaimLifecycle(t *testing.T) {
	store := NewCassandraStore(integrationSession(t), 0)
	a := New(store, Config{}, nil)
	ctx := context.Background()
	r := uniqueRoom(t)

	won, err := a.Acquire(ctx, Request{RoomID: r, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if won.Status != domain.ClaimSpeaking || won.TurnSeq != 1 || won.Position != 0 || won.StatusErr != nil {
		t.Fatalf("unexpected outcome: %+v", won)
	}
	if won.Acquire < a.Config().Window {
		t.Fatalf("acquisition %v shorter than the window %v", won.Acquire, a.Config().Window)
	}
	top, err := store.TopClaims(ctx, r, 1, 16)
	if err != nil || len(top) != 1 || top[0].Status != domain.ClaimSpeaking {
		t.Fatalf("read-back: %+v %v", top, err)
	}

	if _, err := a.Acquire(ctx, Request{RoomID: r, UserID: "bob"}); !errors.Is(err, ErrFloorBusy) {
		t.Fatalf("want busy while alice holds the floor, got %v", err)
	}
	if err := a.Release(ctx, won); err != nil {
		t.Fatal(err)
	}
	next, err := a.Acquire(ctx, Request{RoomID: r, UserID: "bob"})
	if err != nil || next.TurnSeq != 2 || next.Status != domain.ClaimSpeaking {
		t.Fatalf("next turn: %+v %v", next, err)
	}
}

// US-061 oracle: synchronized onsets spread over 2–15 ms, repeated; exactly one
// winner per turn, losers queued behind it or told the floor is busy, and the
// winner is index 0 of the stored turn.
func TestIntegrationRaceExactlyOneWinner(t *testing.T) {
	store := NewCassandraStore(integrationSession(t), 0)
	r := uniqueRoom(t)
	ctx := context.Background()
	rng := rand.New(rand.NewSource(42))
	const contenders, rounds = 5, 30

	var acquire []time.Duration
	busyTotal, queuedTotal := 0, 0
	for round := 1; round <= rounds; round++ {
		spread := time.Duration(2+rng.Intn(14)) * time.Millisecond
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			outcomes []Outcome
		)
		start := make(chan struct{})
		for i := 0; i < contenders; i++ {
			delay := time.Duration(rng.Int63n(int64(spread)))
			user := fmt.Sprintf("u%d", i)
			a := New(store, Config{}, nil)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				time.Sleep(delay)
				out, err := a.Acquire(ctx, Request{RoomID: r, UserID: user})
				mu.Lock()
				defer mu.Unlock()
				switch {
				case errors.Is(err, ErrFloorBusy):
					busyTotal++
				case err != nil:
					t.Errorf("round %d %s: %v", round, user, err)
				default:
					outcomes = append(outcomes, out)
				}
			}()
		}
		close(start)
		wg.Wait()

		var winners []Outcome
		for _, o := range outcomes {
			if o.Status == domain.ClaimSpeaking {
				winners = append(winners, o)
			} else {
				queuedTotal++
			}
		}
		if len(winners) != 1 {
			t.Fatalf("round %d: %d winners: %+v", round, len(winners), outcomes)
		}
		w := winners[0]
		if w.TurnSeq != round {
			t.Fatalf("round %d: winner claimed turn %d", round, w.TurnSeq)
		}
		for _, o := range outcomes {
			if o.Status == domain.ClaimQueued && o.Holder.UserID != w.UserID {
				t.Fatalf("round %d: %s queued behind %s, winner is %s", round, o.UserID, o.Holder.UserID, w.UserID)
			}
		}
		top, err := store.TopClaims(ctx, r, w.TurnSeq, 16)
		if err != nil || len(top) == 0 || top[0].UserID != w.UserID {
			t.Fatalf("round %d: stored index 0 %+v differs from winner %s (%v)", round, top, w.UserID, err)
		}
		acquire = append(acquire, w.Acquire)
		if err := New(store, Config{}, nil).Release(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("%d rounds x %d contenders: 1 winner each, %d queued after claiming, %d busy without claiming; winner acquisition latencies %v",
		rounds, contenders, queuedTotal, busyTotal, acquire)
}

func TestIntegrationCancelDuringWindowReleases(t *testing.T) {
	store := NewCassandraStore(integrationSession(t), 0)
	r := uniqueRoom(t)
	a := New(store, Config{Window: 5 * time.Second}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	out, err := a.Acquire(ctx, Request{RoomID: r, UserID: "alice"})
	if !errors.Is(err, context.DeadlineExceeded) || out.Status != domain.ClaimReleased || out.StatusErr != nil {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	next, err := New(store, Config{}, nil).Acquire(context.Background(), Request{RoomID: r, UserID: "bob"})
	if err != nil || next.TurnSeq != 2 || next.Status != domain.ClaimSpeaking {
		t.Fatalf("next: %+v %v", next, err)
	}
}
