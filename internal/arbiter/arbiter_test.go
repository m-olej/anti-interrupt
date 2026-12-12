package arbiter

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"anti-interrupt/internal/domain"
)

const room = "room-1"

// instantWait makes the stabilization window free in unit tests.
func instantWait(ctx context.Context, _ time.Duration) error { return ctx.Err() }

func newTestArbiter(s Store, clk Clock) *Arbiter {
	a := New(s, Config{}, clk)
	a.wait = instantWait
	return a
}

func TestDefaults(t *testing.T) {
	c := New(newFakeStore(), Config{}, nil).Config()
	if c.Window != 25*time.Millisecond || c.TopK != 16 || c.StaleAfter != 2*time.Second || c.InsertAttempts != 2 {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestNextTurn(t *testing.T) {
	head := func(status domain.ClaimStatus) domain.Claim {
		return domain.Claim{TurnSeq: 7, Status: status}
	}
	cases := []struct {
		name     string
		st       TurnState
		v        TurnVerdict
		wantTurn int
		wantOpen bool
	}{
		{"empty room", TurnState{}, TurnOpen, 1, true},
		{"open", TurnState{Exists: true, Head: head(domain.ClaimReleased)}, TurnOpen, 8, true},
		{"held", TurnState{Exists: true, Head: head(domain.ClaimSpeaking), HeartbeatLive: true}, TurnHeld, 7, false},
		{"pending", TurnState{Exists: true, Head: head(domain.ClaimClaiming)}, TurnPending, 7, false},
		{"stale", TurnState{Exists: true, Head: head(domain.ClaimSpeaking)}, TurnStale, 8, true},
	}
	for _, tc := range cases {
		turn, open := NextTurn(tc.st, tc.v)
		if turn != tc.wantTurn || open != tc.wantOpen {
			t.Errorf("%s: got (%d,%v) want (%d,%v)", tc.name, turn, open, tc.wantTurn, tc.wantOpen)
		}
	}
}

// The grace window is measured from this process's first sight of the turn, not
// from claim_ts, so a claim written 60 s in the future does not hold the floor
// longer (A3).
func TestFutureSkewedClaimGoesStaleOnTime(t *testing.T) {
	s := newFakeStore()
	clk := &fixedClock{t: 1_000_000}
	a := newTestArbiter(s, clk)
	ctx := context.Background()
	if _, err := a.Acquire(ctx, Request{RoomID: room, UserID: "ghost", ClaimTS: 61_000_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"}); !errors.Is(err, ErrFloorBusy) {
		t.Fatalf("want busy inside the grace window, got %v", err)
	}
	clk.set(3_100_000)
	out, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"})
	if err != nil || out.TurnSeq != 2 || out.Status != domain.ClaimSpeaking {
		t.Fatalf("want bob to win turn 2 after the grace window, got %+v, %v", out, err)
	}
}

func TestWinOnEmptyRoom(t *testing.T) {
	s := newFakeStore()
	a := newTestArbiter(s, nil)
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != domain.ClaimSpeaking || out.Position != 0 || out.TurnSeq != 1 || out.Contenders != 1 {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if out.Claim.PriorityTier != domain.TierStandard {
		t.Fatalf("default tier not applied: %+v", out.Claim)
	}
	if got := s.status(room, "alice", 1); got != domain.ClaimSpeaking {
		t.Fatalf("row status = %q, want SPEAKING", got)
	}
}

// Two contenders in the same window: the one first in clustering order wins and
// the other learns its queue position.
func TestLossQueuesBehindEarlierClaim(t *testing.T) {
	s := newFakeStore()
	clk := &fixedClock{t: 1_000_000}
	a := newTestArbiter(s, clk)

	// bob's claim lands during alice's window with an earlier timestamp.
	a.wait = func(ctx context.Context, _ time.Duration) error {
		return s.InsertClaim(ctx, domain.Claim{RoomID: room, TurnSeq: 1, PriorityTier: 3, ClaimTS: 999_000, UserID: "bob", Status: domain.ClaimClaiming})
	}
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != domain.ClaimQueued || out.Position != 1 || out.Holder.UserID != "bob" || out.Contenders != 2 {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if got := s.status(room, "alice", 1); got != domain.ClaimQueued {
		t.Fatalf("row status = %q, want QUEUED", got)
	}
}

func TestPriorityTierBeatsEarlierTimestamp(t *testing.T) {
	s := newFakeStore()
	a := newTestArbiter(s, &fixedClock{t: 5_000_000})
	a.wait = func(ctx context.Context, _ time.Duration) error {
		return s.InsertClaim(ctx, domain.Claim{RoomID: room, TurnSeq: 1, PriorityTier: 3, ClaimTS: 1, UserID: "early", Status: domain.ClaimClaiming})
	}
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "mod", PriorityTier: domain.TierModerator})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != domain.ClaimSpeaking {
		t.Fatalf("moderator should win: %+v", out)
	}
}

func TestIdenticalTimestampTieBreaksOnUserID(t *testing.T) {
	s := newFakeStore()
	a := newTestArbiter(s, nil)
	a.wait = func(ctx context.Context, _ time.Duration) error {
		return s.InsertClaim(ctx, domain.Claim{RoomID: room, TurnSeq: 1, PriorityTier: 3, ClaimTS: 42, UserID: "aaron", Status: domain.ClaimClaiming})
	}
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "zoe", ClaimTS: 42})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != domain.ClaimQueued || out.Holder.UserID != "aaron" {
		t.Fatalf("user_id tie-break broken: %+v", out)
	}
}

func TestBusyWhileHeldWritesNothing(t *testing.T) {
	s := newFakeStore()
	clk := &fixedClock{t: 1_000_000}
	a := newTestArbiter(s, clk)
	won, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	s.setHeartbeat(room, won.TurnSeq, true)
	clk.set(60_000_000) // long after the claim: only the heartbeat keeps it held

	before := s.inserts
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "bob"})
	if !errors.Is(err, ErrFloorBusy) {
		t.Fatalf("want ErrFloorBusy, got %v", err)
	}
	if out.TurnSeq != 1 || out.Holder.UserID != "alice" || out.Status != "" {
		t.Fatalf("unexpected busy outcome: %+v", out)
	}
	if s.inserts != before {
		t.Fatal("a busy attempt must not write a claim")
	}
}

func TestReleaseOpensNextTurn(t *testing.T) {
	s := newFakeStore()
	a := newTestArbiter(s, nil)
	ctx := context.Background()
	won, err := a.Acquire(ctx, Request{RoomID: room, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Release(ctx, won); err != nil {
		t.Fatal(err)
	}
	if got := s.status(room, "alice", 1); got != domain.ClaimReleased {
		t.Fatalf("row status = %q, want RELEASED", got)
	}
	next, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if next.TurnSeq != 2 || next.Status != domain.ClaimSpeaking {
		t.Fatalf("unexpected outcome: %+v", next)
	}
	if err := a.Release(ctx, Outcome{Status: domain.ClaimQueued}); err == nil {
		t.Fatal("releasing a turn not held must fail")
	}
}

func TestStaleTurnAllowsNextTurn(t *testing.T) {
	s := newFakeStore()
	clk := &fixedClock{t: 1_000_000}
	a := newTestArbiter(s, clk)
	ctx := context.Background()
	if _, err := a.Acquire(ctx, Request{RoomID: room, UserID: "ghost"}); err != nil {
		t.Fatal(err)
	}
	// ghost never heartbeats. bob first sees the turn without a heartbeat at
	// 2.5 s; for the next 2 s (bob's own grace window) the turn is protected...
	clk.set(2_500_000)
	if _, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"}); !errors.Is(err, ErrFloorBusy) {
		t.Fatalf("want busy before staleness, got %v", err)
	}
	clk.set(4_000_000)
	if _, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"}); !errors.Is(err, ErrFloorBusy) {
		t.Fatalf("want busy inside the grace window, got %v", err)
	}
	// ...after that, the next turn proceeds.
	clk.set(4_600_000)
	out, err := a.Acquire(ctx, Request{RoomID: room, UserID: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if out.TurnSeq != 2 || out.Status != domain.ClaimSpeaking {
		t.Fatalf("unexpected outcome: %+v", out)
	}
}

func TestCanceledWaitReleasesOwnClaim(t *testing.T) {
	s := newFakeStore()
	a := New(s, Config{Window: time.Hour}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	s.onInsert = func(domain.Claim) { cancel() }

	done := make(chan struct{})
	var out Outcome
	var err error
	go func() { out, err = a.Acquire(ctx, Request{RoomID: room, UserID: "alice"}); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire did not return promptly after cancellation")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if out.Status != domain.ClaimReleased || out.StatusErr != nil {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if got := s.status(room, "alice", 1); got != domain.ClaimReleased {
		t.Fatalf("row status = %q, want RELEASED", got)
	}
	// The abandoned turn does not block the next contender.
	next, err := newTestArbiter(s, nil).Acquire(context.Background(), Request{RoomID: room, UserID: "bob"})
	if err != nil || next.TurnSeq != 2 || next.Status != domain.ClaimSpeaking {
		t.Fatalf("next contender blocked: %+v %v", next, err)
	}
}

func TestCanceledBeforeInsertWritesNothing(t *testing.T) {
	s := newFakeStore()
	a := newTestArbiter(s, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.insertErr = func(domain.Claim, int) (bool, error) { return false, context.Canceled }
	_, err := a.Acquire(ctx, Request{RoomID: room, UserID: "alice"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if len(s.claims[room]) != 0 {
		t.Fatalf("no row expected, got %+v", s.claims[room])
	}
}

// A timed-out insert that was in fact applied is found by the re-read and not
// inserted again; the claim proceeds normally.
func TestDuplicateClaimAfterAmbiguousTimeout(t *testing.T) {
	s := newFakeStore()
	s.insertErr = func(_ domain.Claim, attempt int) (bool, error) {
		if attempt == 1 {
			return true, errors.New("write timeout")
		}
		return true, nil
	}
	out, err := newTestArbiter(s, nil).Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if s.inserts != 1 {
		t.Fatalf("re-read should have prevented a re-insert; inserts = %d", s.inserts)
	}
	if out.Status != domain.ClaimSpeaking || len(s.claims[room]) != 1 {
		t.Fatalf("unexpected: %+v rows=%+v", out, s.claims[room])
	}
}

func TestInsertRetriedWhenNotApplied(t *testing.T) {
	s := newFakeStore()
	s.insertErr = func(_ domain.Claim, attempt int) (bool, error) {
		if attempt == 1 {
			return false, errors.New("unavailable")
		}
		return true, nil
	}
	out, err := newTestArbiter(s, nil).Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err != nil || out.Status != domain.ClaimSpeaking || s.inserts != 2 {
		t.Fatalf("out=%+v err=%v inserts=%d", out, err, s.inserts)
	}
}

func TestInsertGivesUpAfterAttempts(t *testing.T) {
	s := newFakeStore()
	s.insertErr = func(domain.Claim, int) (bool, error) { return false, errors.New("unavailable") }
	_, err := newTestArbiter(s, nil).Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err == nil || s.inserts != 2 {
		t.Fatalf("err=%v inserts=%d", err, s.inserts)
	}
}

func TestReadBackFailureIsAnError(t *testing.T) {
	s := newFakeStore()
	s.topErr = func() error { return errors.New("read timeout") }
	out, err := newTestArbiter(s, nil).Acquire(context.Background(), Request{RoomID: room, UserID: "alice"})
	if err == nil || out.Status != "" || out.Position != -1 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

func TestQueuedBeyondTopK(t *testing.T) {
	s := newFakeStore()
	a := New(s, Config{TopK: 2}, &fixedClock{t: 100})
	a.wait = func(ctx context.Context, _ time.Duration) error {
		for i := 0; i < 3; i++ {
			_ = s.InsertClaim(ctx, domain.Claim{RoomID: room, TurnSeq: 1, PriorityTier: 3, ClaimTS: int64(i), UserID: fmt.Sprint("u", i)})
		}
		return nil
	}
	out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: "late"})
	if err != nil || out.Status != domain.ClaimQueued || out.Position != 2 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}

// Property: N contenders racing for the same turn always yield exactly one winner,
// the winner is the minimum of the canonical order among written claims, and every
// other contender is either queued on that turn or told the floor is busy.
func TestPropertyExactlyOneWinner(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	base := time.Now().UnixMicro()
	for round := 0; round < 300; round++ {
		s := newFakeStore()
		n := 2 + rng.Intn(9)
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			outcomes []Outcome
			busy     int
		)
		start := make(chan struct{})
		for i := 0; i < n; i++ {
			jitter := time.Duration(rng.Intn(500)) * time.Microsecond
			tier := 1 + rng.Intn(3)
			ts := int64(rng.Intn(5)) // frequent collisions on claim_ts
			user := fmt.Sprintf("u%02d", i)
			a := New(s, Config{Window: 2 * time.Millisecond}, nil)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				time.Sleep(jitter)
				out, err := a.Acquire(context.Background(), Request{RoomID: room, UserID: user, PriorityTier: tier, ClaimTS: base + ts})
				mu.Lock()
				defer mu.Unlock()
				switch {
				case errors.Is(err, ErrFloorBusy):
					busy++
				case err != nil:
					t.Errorf("round %d: %s: %v", round, user, err)
				default:
					outcomes = append(outcomes, out)
				}
			}()
		}
		close(start)
		wg.Wait()

		winners := 0
		var winner Outcome
		for _, o := range outcomes {
			if o.TurnSeq != 1 {
				t.Fatalf("round %d: contender claimed turn %d", round, o.TurnSeq)
			}
			if o.Status == domain.ClaimSpeaking {
				winners++
				winner = o
			}
		}
		if winners != 1 {
			t.Fatalf("round %d: %d winners among %d claims (%d busy)", round, winners, len(outcomes), busy)
		}
		for _, o := range outcomes {
			if o.Status == domain.ClaimQueued && (o.Position < 1 || o.Holder.UserID != winner.UserID) {
				t.Fatalf("round %d: bad queued outcome %+v (winner %s)", round, o, winner.UserID)
			}
			if o.Claim.Less(winner.Claim) {
				t.Fatalf("round %d: %s ordered before winner %s", round, o.UserID, winner.UserID)
			}
		}
	}
}
