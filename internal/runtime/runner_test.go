package runtime

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"anti-interrupt/internal/config"
	"anti-interrupt/internal/memstore"
)

func testCfg(mode string) config.RunConfig {
	return config.RunConfig{
		RunId: "11111111-2222-3333-4444-555555555555", ClientId: "test",
		Rooms: 2, UserPerRoom: 5, Freq: 100, TestMode: mode, Duration: 3, Seed: 42,
		TelemetryCl: "ONE", DelayMs: 10, BatchFrames: 10, BatchMs: 20,
	}
}

func doRun(t *testing.T, cfg config.RunConfig) (*Summary, *memstore.Store) {
	return doRunLatency(t, cfg, 300*time.Microsecond)
}

func doRunLatency(t *testing.T, cfg config.RunConfig, latency time.Duration) (*Summary, *memstore.Store) {
	t.Helper()
	s := memstore.New()
	s.Latency = latency
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sum, err := Run(context.Background(), cfg, Deps{Telemetry: s, Floor: s, Heartbeats: s, Accounting: s}, log)
	if err != nil {
		t.Fatal(err)
	}
	return sum, s
}

func checkCommon(t *testing.T, sum *Summary, s *memstore.Store) {
	t.Helper()
	tl := sum.Telemetry
	if tl.Generated == 0 || tl.Acked == 0 {
		t.Fatalf("no telemetry: %+v", tl)
	}
	if tl.Unaccounted != 0 {
		t.Errorf("frames unaccounted for: %+v", tl)
	}
	if int64(s.FrameCount()) != tl.Acked {
		t.Errorf("store has %d frames, summary acked %d", s.FrameCount(), tl.Acked)
	}
	if sum.Correctness.MultiWinnerTurns != 0 {
		t.Errorf("multi-winner turns: %d", sum.Correctness.MultiWinnerTurns)
	}
	for room, turns := range s.Winners() {
		for turn, users := range turns {
			if len(users) != 1 {
				t.Errorf("room %s turn %d winners %v", room, turn, users)
			}
		}
	}
	if sum.Floor.TurnsCompleted == 0 {
		t.Errorf("no turns completed: %+v", sum.Floor)
	}
	if !sum.Correctness.LedgerMatchesTurns || int64(s.LedgerRows()) != sum.Accounting.LedgerWrites {
		t.Errorf("ledger mismatch: rows=%d %+v", s.LedgerRows(), sum.Accounting)
	}
	if sum.Floor.Releases != sum.Floor.Wins {
		t.Errorf("every win must be released: %+v", sum.Floor)
	}
}

func TestRunRandomMode(t *testing.T) {
	sum, s := doRun(t, testCfg("random"))
	checkCommon(t, sum, s)
	if sum.Status != "done" || len(sum.Rooms) != 2 {
		t.Fatalf("summary: %+v", sum)
	}
}

func TestRunRacesModeContends(t *testing.T) {
	cfg := testCfg("races")
	cfg.Duration = 5
	// Contenders only race when their latest-turn reads overlap: a participant
	// that already sees another's claim for the open turn backs off as busy
	// instead of joining. A few ms per request (a realistic quorum RTT) makes
	// the 2–15 ms onset spread overlap, as it does on the lab cluster.
	sum, s := doRunLatency(t, cfg, 4*time.Millisecond)
	checkCommon(t, sum, s)
	if sum.Floor.Losses == 0 {
		t.Errorf("races should produce queued losers: %+v", sum.Floor)
	}
}

func TestRunSkewAndCollisionModes(t *testing.T) {
	for _, mode := range []string{"skew", "collision", "fairness"} {
		t.Run(mode, func(t *testing.T) {
			sum, s := doRun(t, testCfg(mode))
			checkCommon(t, sum, s)
			if mode == "skew" && sum.Scenario.ClockOffsetMs != 60000 {
				t.Errorf("skew default offset not applied: %d", sum.Scenario.ClockOffsetMs)
			}
		})
	}
}

func TestRunCancelStopsPromptly(t *testing.T) {
	cfg := testCfg("random")
	cfg.Duration = 60
	s := memstore.New()
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	start := time.Now()
	sum, err := Run(ctx, cfg, Deps{Telemetry: s, Floor: s, Heartbeats: s, Accounting: s}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 3*time.Second || sum.Status != "cancelled" {
		t.Fatalf("status=%s after %v", sum.Status, time.Since(start))
	}
	if sum.Telemetry.Unaccounted != 0 {
		t.Fatalf("frames lost on cancel: %+v", sum.Telemetry)
	}
}

func TestSeededRandIsDeterministic(t *testing.T) {
	a, b, c := seededRand(7, "r", "u"), seededRand(7, "r", "u"), seededRand(8, "r", "u")
	same, diff := true, false
	for range 10 {
		x, y, z := a.Uint64(), b.Uint64(), c.Uint64()
		same = same && x == y
		diff = diff || x != z
	}
	if !same || !diff {
		t.Fatalf("same=%v diff=%v", same, diff)
	}
}
