// Package arbiter implements lock-free floor acquisition (PROJECT.md §4 A2, §6.2):
// write a claim at QUORUM, wait a stabilization window, read the turn's claims
// back at QUORUM, and treat index 0 of Cassandra's clustering order as the winner.
//
// No LWT, no DELETE, and no read-modify-write of a shared cell is used. Each turn
// is a new turn_seq, so a skewed timestamp on turn N cannot shadow turn N+1 (A3).
package arbiter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"anti-interrupt/internal/domain"
)

var (
	// ErrFloorBusy means the latest turn is still held or being contested, so no
	// claim was written. The caller is queued behind Outcome.Holder.
	ErrFloorBusy = errors.New("arbiter: floor busy")
	// ErrClaimNotVisible means our own claim was missing from the QUORUM read-back.
	// The outcome is unknown; the claim may still surface later.
	ErrClaimNotVisible = errors.New("arbiter: own claim not visible in read-back")
)

// Config holds the protocol parameters. Zero values take the defaults.
type Config struct {
	Window time.Duration // stabilization window Δt; default 25 ms
	TopK   int           // claims read back per turn; default 16
	// StaleAfter is the grace window for a held turn with no live heartbeat. It is
	// measured on this process's monotonic clock from the first time it saw the turn
	// without a heartbeat (StaleWatch), never from claim_ts, so client clock skew
	// cannot shorten or stretch it (A3). Default 2 s, the heartbeat TTL.
	StaleAfter     time.Duration
	InsertAttempts int           // claim insert attempts, re-reading before each retry; default 2
	CleanupTimeout time.Duration // budget for the release written after cancellation; default 1 s
}

func (c Config) withDefaults() Config {
	if c.Window <= 0 {
		c.Window = 25 * time.Millisecond
	}
	if c.TopK <= 0 {
		c.TopK = 16
	}
	if c.StaleAfter <= 0 {
		c.StaleAfter = 2 * time.Second
	}
	if c.InsertAttempts <= 0 {
		c.InsertAttempts = 2
	}
	if c.CleanupTimeout <= 0 {
		c.CleanupTimeout = time.Second
	}
	return c
}

// Clock supplies the time used for claim_ts and for the stale grace window. It is where
// the --clock-offset chaos hook plugs in.
type Clock interface{ Now() time.Time }

// OffsetClock is the system clock shifted by Offset (A3 skew simulation).
type OffsetClock struct{ Offset time.Duration }

func (c OffsetClock) Now() time.Time { return time.Now().Add(c.Offset) }

// Request describes one attempt to take the floor.
type Request struct {
	RoomID       string
	UserID       string
	PriorityTier int   // from the fairness engine; defaults to TierStandard
	ClaimTS      int64 // microseconds; 0 = Clock.Now(). Set it to force collisions.
}

// Outcome is the observable result of an attempt (win/loss, queue position, latency).
type Outcome struct {
	RoomID   string
	UserID   string
	TurnSeq  int                // the contested turn, or the busy turn on ErrFloorBusy
	Status   domain.ClaimStatus // SPEAKING, QUEUED, RELEASED (abandoned) or "" (no claim written)
	Claim    domain.Claim       // our own row, when one was written
	Position int                // 0 = winner, n = n-th in queue, -1 = unknown
	Holder   domain.Claim       // index 0 of the turn: the winner, or the current holder when busy
	// StaleTakeover is set when the previous turn was neither released nor
	// heartbeating and its grace window had run out, so this attempt moved on
	// to the next turn (A3 evidence).
	StaleTakeover bool
	// Contenders is how many claims the read-back returned (capped at TopK).
	Contenders int
	Window     time.Duration // Δt actually configured for this attempt
	// Acquire is insert → decision, the part that should be ≈ Δt + two quorum RTTs.
	Acquire time.Duration
	// Total includes the initial latest-turn read.
	Total time.Duration
	// StatusErr is a failure to record SPEAKING/QUEUED on our own row. The decision
	// stands regardless; it comes from the read-back, not from this write.
	StatusErr error
}

// Arbiter runs the claim protocol for any number of rooms and users. It is safe
// for concurrent use.
type Arbiter struct {
	store Store
	cfg   Config
	clock Clock
	// wait blocks for d or until ctx is done; replaced in tests.
	wait func(ctx context.Context, d time.Duration) error

	watchMu sync.Mutex  // StaleWatch is not safe for concurrent use
	watch   *StaleWatch // grace-window bookkeeping shared by every caller of this Arbiter
}

// New builds an Arbiter. A nil clock uses the system clock.
func New(store Store, cfg Config, clock Clock) *Arbiter {
	if clock == nil {
		clock = OffsetClock{}
	}
	cfg = cfg.withDefaults()
	return &Arbiter{
		store: store, cfg: cfg, clock: clock, wait: sleepCtx,
		watch: NewStaleWatch(cfg.StaleAfter, clock),
	}
}

// Config returns the effective configuration, for recording in run metadata.
func (a *Arbiter) Config() Config { return a.cfg }

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// NextTurn decides which turn a contender may claim given the latest turn and the
// StaleWatch verdict on it. open is false while that turn is held or still inside
// its grace window.
func NextTurn(st TurnState, v TurnVerdict) (turn int, open bool) {
	if !st.Exists {
		return 1, true
	}
	if v.MayClaimNext() {
		return st.Head.TurnSeq + 1, true
	}
	return st.Head.TurnSeq, false
}

// verdict classifies the room's latest turn with the shared StaleWatch.
func (a *Arbiter) verdict(roomID string, st TurnState) TurnVerdict {
	if !st.Exists {
		return TurnOpen
	}
	a.watchMu.Lock()
	defer a.watchMu.Unlock()
	a.watch.Forget(roomID, st.Head.TurnSeq)
	return a.watch.Evaluate(roomID, st.Head.TurnSeq, st.Head.Status, st.HeartbeatLive)
}

// Acquire contests the next open turn in the room.
//
//  1. read the latest turn and pick the next open one (or return ErrFloorBusy);
//  2. insert our claim as CLAIMING at QUORUM;
//  3. wait Δt;
//  4. read the turn's top K claims at QUORUM;
//  5. index 0 is the winner: SPEAKING if it is us, otherwise QUEUED.
//
// If ctx is canceled after our claim is written, the claim is marked RELEASED (with
// a fresh, short context) so that it cannot hold the turn, and ctx.Err() is
// returned with Status RELEASED. Errors before the claim is known to exist leave
// nothing to clean up; an unconfirmed insert is left to the staleness rule.
func (a *Arbiter) Acquire(ctx context.Context, req Request) (Outcome, error) {
	start := time.Now()
	out := Outcome{RoomID: req.RoomID, UserID: req.UserID, Position: -1, Window: a.cfg.Window}
	if req.RoomID == "" || req.UserID == "" {
		return out, errors.New("arbiter: room and user are required")
	}
	tier := req.PriorityTier
	if tier == 0 {
		tier = domain.TierStandard
	}

	st, err := a.store.LatestTurn(ctx, req.RoomID)
	if err != nil {
		return a.finish(out, start, start), fmt.Errorf("arbiter: read latest turn: %w", err)
	}
	v := a.verdict(req.RoomID, st)
	turn, open := NextTurn(st, v)
	out.TurnSeq = turn
	out.StaleTakeover = open && v == TurnStale
	if !open {
		out.Holder = st.Head
		return a.finish(out, start, start), ErrFloorBusy
	}

	claimTS := req.ClaimTS
	if claimTS == 0 {
		claimTS = a.clock.Now().UnixMicro()
	}
	claim := domain.Claim{
		RoomID: req.RoomID, TurnSeq: turn, PriorityTier: tier,
		ClaimTS: claimTS, UserID: req.UserID, Status: domain.ClaimClaiming,
	}
	out.Claim = claim

	insertStart := time.Now()
	confirmed, err := a.insert(ctx, claim)
	if err != nil {
		if confirmed {
			return a.abandon(ctx, out, start, insertStart, err)
		}
		return a.finish(out, start, insertStart), fmt.Errorf("arbiter: insert claim: %w", err)
	}

	if err := a.wait(ctx, a.cfg.Window); err != nil {
		return a.abandon(ctx, out, start, insertStart, err)
	}

	top, err := a.store.TopClaims(ctx, req.RoomID, turn, a.cfg.TopK)
	if err != nil {
		if ctx.Err() != nil {
			return a.abandon(ctx, out, start, insertStart, ctx.Err())
		}
		return a.finish(out, start, insertStart), fmt.Errorf("arbiter: read claims: %w", err)
	}
	out.Contenders = len(top)
	if len(top) > 0 {
		out.Holder = top[0]
	}
	for i, c := range top {
		if c.UserID == req.UserID {
			out.Position = i
			break
		}
	}
	if out.Position < 0 {
		// Either the write is not visible at QUORUM (should not happen) or we are
		// beyond TopK. Either way we did not win; stay out of the way.
		if len(top) < a.cfg.TopK {
			return a.finish(out, start, insertStart), ErrClaimNotVisible
		}
		out.Status = domain.ClaimQueued
		out.Position = len(top)
		out = a.finish(out, start, insertStart)
		out.StatusErr = a.store.SetClaimStatus(ctx, claim, domain.ClaimQueued)
		return out, nil
	}

	out.Status = domain.ClaimQueued
	if out.Position == 0 {
		out.Status = domain.ClaimSpeaking
	}
	out = a.finish(out, start, insertStart)
	out.Claim.Status = out.Status
	out.StatusErr = a.store.SetClaimStatus(ctx, claim, out.Status)
	return out, nil
}

// insert writes the claim, retrying up to InsertAttempts times. Before each retry
// it re-reads the turn: an insert that timed out may have been applied, and the
// re-read avoids a blind re-insert. confirmed reports that the claim is known to
// exist (useful when the caller must clean it up after an error).
func (a *Arbiter) insert(ctx context.Context, c domain.Claim) (confirmed bool, err error) {
	for attempt := 1; ; attempt++ {
		err = a.store.InsertClaim(ctx, c)
		if err == nil {
			return true, nil
		}
		if ctx.Err() != nil || attempt >= a.cfg.InsertAttempts {
			return false, err
		}
		top, rerr := a.store.TopClaims(ctx, c.RoomID, c.TurnSeq, a.cfg.TopK)
		if rerr == nil {
			for _, t := range top {
				if t.SameKey(c) {
					return true, nil
				}
			}
		}
	}
}

// abandon marks our existing claim RELEASED so a canceled contender cannot hold the
// turn, then returns cause.
func (a *Arbiter) abandon(ctx context.Context, out Outcome, start, insertStart time.Time, cause error) (Outcome, error) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.CleanupTimeout)
	defer cancel()
	out.Status = domain.ClaimReleased
	out.Claim.Status = domain.ClaimReleased
	if err := a.store.SetClaimStatus(cctx, out.Claim, domain.ClaimReleased); err != nil {
		out.StatusErr = err
	}
	return a.finish(out, start, insertStart), cause
}

func (a *Arbiter) finish(out Outcome, start, insertStart time.Time) Outcome {
	now := time.Now()
	out.Total = now.Sub(start)
	out.Acquire = now.Sub(insertStart)
	return out
}

// Release ends a turn the caller won by writing RELEASED on its own claim row.
// It never deletes. Stopping heartbeats is the caller's job.
func (a *Arbiter) Release(ctx context.Context, won Outcome) error {
	if won.Status != domain.ClaimSpeaking {
		return fmt.Errorf("arbiter: release of a turn not held (status %q)", won.Status)
	}
	return a.store.SetClaimStatus(ctx, won.Claim, domain.ClaimReleased)
}
