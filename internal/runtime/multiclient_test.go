package runtime

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"anti-interrupt/internal/memstore"
)

// Two clients of one run (same run id, seed and start, different client ids)
// against one store: they share rooms, never share a user, and the store
// still has one winner per turn and exactly the frames both acknowledged.
func TestRunTwoClientsShareRoomsNotUsers(t *testing.T) {
	s := memstore.New()
	s.Latency = 2 * time.Millisecond
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	startAt := time.Now().Add(300 * time.Millisecond).UTC().Format(time.RFC3339Nano)

	clients := []string{"lab-01", "lab.02"}
	sums := make([]*Summary, len(clients))
	errs := make([]error, len(clients))
	var wg sync.WaitGroup
	for i, c := range clients {
		cfg := testCfg("random")
		cfg.ClientId, cfg.StartAt, cfg.Duration = c, startAt, 4
		wg.Add(1)
		go func() {
			defer wg.Done()
			sums[i], errs[i] = Run(context.Background(), cfg, Deps{Telemetry: s, Floor: s, Heartbeats: s, Accounting: s}, log)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("client %s: %v", clients[i], err)
		}
	}

	// Same rooms in both summaries.
	if len(sums[0].Rooms) != len(sums[1].Rooms) {
		t.Fatalf("room counts differ: %d vs %d", len(sums[0].Rooms), len(sums[1].Rooms))
	}
	for i := range sums[0].Rooms {
		if a, b := sums[0].Rooms[i].RoomID, sums[1].Rooms[i].RoomID; a != b {
			t.Errorf("room %d differs between clients: %s vs %s", i, a, b)
		}
	}
	// Both clients started at the shared time.
	for i, sum := range sums {
		if d := sum.StartedAt.Sub(sums[0].StartedAt); d != 0 {
			t.Errorf("client %s started %v after client %s", clients[i], d, clients[0])
		}
	}

	// Every winner is one user, and winners come from both clients.
	byClient := map[string]int{}
	for room, turns := range s.Winners() {
		for turn, users := range turns {
			if len(users) != 1 {
				t.Errorf("room %s turn %d winners %v", room, turn, users)
			}
			for _, u := range users {
				switch {
				case strings.Contains(u, "-lab-01-u"):
					byClient["lab-01"]++
				case strings.Contains(u, "-lab_02-u"):
					byClient["lab_02"]++
				default:
					t.Errorf("user %s has no client tag", u)
				}
			}
		}
	}
	if byClient["lab-01"] == 0 || byClient["lab_02"] == 0 {
		t.Errorf("both clients should win turns in the shared rooms: %v", byClient)
	}

	// Frames: the store holds exactly what both clients acknowledged, so no
	// frame of one client overwrote a frame of the other (disjoint user ids).
	var acked, ledger int64
	for _, sum := range sums {
		if sum.Telemetry.Unaccounted != 0 {
			t.Errorf("client %s: frames unaccounted for: %+v", sum.ClientID, sum.Telemetry)
		}
		acked += sum.Telemetry.Acked
		ledger += sum.Accounting.LedgerWrites
	}
	if int64(s.FrameCount()) != acked {
		t.Errorf("store has %d frames, clients acked %d", s.FrameCount(), acked)
	}
	if int64(s.LedgerRows()) != ledger {
		t.Errorf("store has %d ledger rows, clients acked %d", s.LedgerRows(), ledger)
	}
}

func TestStartAtInThePastIsRejected(t *testing.T) {
	cfg := testCfg("random")
	cfg.StartAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	s := memstore.New()
	_, err := Run(context.Background(), cfg, Deps{Telemetry: s, Floor: s, Heartbeats: s, Accounting: s}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil || !strings.Contains(err.Error(), "in the past") {
		t.Fatalf("want an error for a past start-at, got %v", err)
	}
}

func TestClientTag(t *testing.T) {
	for in, want := range map[string]string{
		"":                                "c",
		"lab-01":                          "lab-01",
		"pc12.lab.uni.pl":                 "pc12_lab_uni_pl",
		"a-very-long-hostname-of-the-lab": "a-very-long-hostname-of-",
	} {
		if got := clientTag(in); got != want {
			t.Errorf("clientTag(%q) = %q, want %q", in, got, want)
		}
	}
}
