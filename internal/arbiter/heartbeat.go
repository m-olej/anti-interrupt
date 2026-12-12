// Package arbiter holds the floor-control domain logic (PROJECT.md §6,
// IMPLEMENTATION.md US-013/US-014). This file covers liveness: the TTL
// heartbeat a speaker writes while holding the floor, stale-speaker detection,
// and the "is this turn open?" rule.
//
// # Liveness model
//
// A speaker that wins turn N writes a floor_heartbeats row keyed by
// (room_id, turn_seq, user_id) every Interval (500 ms) with a TTL of TTL (2 s).
// The row existing means "alive"; Cassandra's TTL removes it once the speaker
// stops refreshing it. Release never deletes anything: it writes a RELEASED
// claim row (owned by the claim state machine) and stops the heartbeat.
//
// # Interaction with --clock-offset
//
// The TTL is evaluated by the Cassandra server relative to the write's arrival,
// not relative to the client's wall clock, so heartbeats expire on time even
// when a participant runs with a ±60 s clock offset. The seen_at column is
// informational only (it carries the possibly skewed client time) and is never
// used to decide liveness. Likewise, every local timing decision in this file
// (stale detection, the grace window for a winner that never heartbeats) is
// measured with the process's monotonic clock, never with claim_ts or seen_at.
package arbiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"anti-interrupt/internal/domain"
)

const (
	// DefaultHeartbeatInterval is how often a speaker refreshes its row.
	DefaultHeartbeatInterval = 500 * time.Millisecond
	// DefaultHeartbeatTTL is the server-side TTL of a heartbeat row.
	DefaultHeartbeatTTL = 2 * time.Second
)

// HeartbeatStore is the persistence surface the heartbeat logic needs. It is
// deliberately primitive-typed so the Cassandra implementation does not have
// to import this package. Implementations must not issue DELETE statements.
type HeartbeatStore interface {
	// WriteHeartbeat upserts the (roomID, turnSeq, userID) row with the given
	// TTL. seenAt is informational. The write is idempotent.
	WriteHeartbeat(ctx context.Context, roomID string, turnSeq int, userID string, seenAt time.Time, ttl time.Duration) error
	// TurnHasLiveHeartbeat reports whether any heartbeat row exists for the
	// turn (a single-partition, clustering-prefix read).
	TurnHasLiveHeartbeat(ctx context.Context, roomID string, turnSeq int) (bool, error)
}

// HeartbeatKey identifies one speaker's heartbeat for one turn.
type HeartbeatKey struct {
	RoomID  string
	TurnSeq int
	UserID  string
}

// StaleEvent records that a speaker's heartbeat may have expired while the
// process still believed it held the floor: no write was acknowledged for at
// least the TTL, so the row can be gone and another contender may proceed.
type StaleEvent struct {
	Key HeartbeatKey
	// Gap is the time since the last acknowledged write (or since Start when
	// no write was ever acknowledged), measured on the monotonic clock.
	Gap time.Duration
	// At is the local time at which staleness was detected.
	At time.Time
	// LastErr is the last write error, if any.
	LastErr error
}

// TickClock is a Clock that can also create tickers. The heartbeat loop needs
// both so it can be tested deterministically.
type TickClock interface {
	Clock
	NewTicker(d time.Duration) Ticker
}

// Ticker is the subset of time.Ticker the loop uses.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// SystemClock is the real clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

func (SystemClock) NewTicker(d time.Duration) Ticker { return sysTicker{time.NewTicker(d)} }

type sysTicker struct{ t *time.Ticker }

func (s sysTicker) C() <-chan time.Time { return s.t.C }
func (s sysTicker) Stop()               { s.t.Stop() }

// HeartbeatConfig configures a Heartbeater. Zero values take the defaults.
type HeartbeatConfig struct {
	Interval time.Duration // default 500 ms
	TTL      time.Duration // default 2 s
	// WriteTimeout bounds each write; default Interval.
	WriteTimeout time.Duration
	// Clock drives ticks and staleness measurement; default SystemClock.
	Clock TickClock
	// SeenAt produces the informational seen_at value. It is where a chaos
	// clock offset is applied; default Clock.Now.
	SeenAt func() time.Time
	// OnStale is called at most once per Beat, from the heartbeat goroutine,
	// when staleness is detected. It must not block.
	OnStale func(StaleEvent)
}

// Heartbeater starts heartbeat loops for won turns.
type Heartbeater struct {
	store HeartbeatStore
	cfg   HeartbeatConfig
}

// NewHeartbeater validates cfg and returns a Heartbeater.
func NewHeartbeater(store HeartbeatStore, cfg HeartbeatConfig) (*Heartbeater, error) {
	if store == nil {
		return nil, errors.New("arbiter: nil heartbeat store")
	}
	if cfg.Interval == 0 {
		cfg.Interval = DefaultHeartbeatInterval
	}
	if cfg.TTL == 0 {
		cfg.TTL = DefaultHeartbeatTTL
	}
	if cfg.Interval < 0 || cfg.TTL < 0 || cfg.WriteTimeout < 0 {
		return nil, errors.New("arbiter: heartbeat durations must be positive")
	}
	if cfg.TTL <= cfg.Interval {
		return nil, errors.New("arbiter: heartbeat TTL must exceed the refresh interval")
	}
	if cfg.TTL%time.Second != 0 {
		// CQL TTLs are whole seconds; refuse rather than silently round.
		return nil, errors.New("arbiter: heartbeat TTL must be a whole number of seconds")
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = cfg.Interval
	}
	if cfg.Clock == nil {
		cfg.Clock = SystemClock{}
	}
	if cfg.SeenAt == nil {
		cfg.SeenAt = cfg.Clock.Now
	}
	return &Heartbeater{store: store, cfg: cfg}, nil
}

// Config returns the effective configuration (for the run manifest).
func (h *Heartbeater) Config() HeartbeatConfig { return h.cfg }

// HeartbeatStats are cumulative counters for one Beat.
type HeartbeatStats struct {
	Attempts uint64
	Acked    uint64
	Failed   uint64
	Stale    bool
}

// Beat is one running heartbeat loop. It is tied to the context passed to
// Start: cancelling that context stops it, as does Stop.
type Beat struct {
	key    HeartbeatKey
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once

	attempts atomic.Uint64
	acked    atomic.Uint64
	failed   atomic.Uint64
	stale    atomic.Bool
}

// Start begins heartbeating key. The first write is issued immediately (the
// winner must start heartbeats well within the TTL, PROJECT.md §6.2 step 7);
// later writes follow every Interval. The loop exits when ctx is cancelled or
// Stop is called.
func (h *Heartbeater) Start(ctx context.Context, key HeartbeatKey) *Beat {
	ctx, cancel := context.WithCancel(ctx)
	b := &Beat{key: key, cancel: cancel, done: make(chan struct{})}
	ticker := h.cfg.Clock.NewTicker(h.cfg.Interval)
	go h.loop(ctx, b, ticker)
	return b
}

func (h *Heartbeater) loop(ctx context.Context, b *Beat, ticker Ticker) {
	defer close(b.done)
	defer ticker.Stop()

	lastAck := h.cfg.Clock.Now() // the grace window starts at Start
	var lastErr error

	beat := func() {
		b.attempts.Add(1)
		wctx, cancel := context.WithTimeout(ctx, h.cfg.WriteTimeout)
		err := h.store.WriteHeartbeat(wctx, b.key.RoomID, b.key.TurnSeq, b.key.UserID, h.cfg.SeenAt(), h.cfg.TTL)
		cancel()
		now := h.cfg.Clock.Now()
		// The acked/failed counters are bumped last, after the stale check, so
		// that a reader who sees Acked+Failed == Attempts knows the write has
		// been fully accounted for.
		if err == nil {
			// An ack that arrives after a gap of >= TTL means the row
			// expired in between: still a stale episode.
			h.checkStale(b, now.Sub(lastAck), now, lastErr)
			lastAck, lastErr = now, nil
			b.acked.Add(1)
			return
		}
		if ctx.Err() != nil {
			return // shutting down; not a liveness failure
		}
		lastErr = err
		h.checkStale(b, now.Sub(lastAck), now, lastErr)
		b.failed.Add(1)
	}

	beat()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			if ctx.Err() != nil {
				return
			}
			beat()
		}
	}
}

func (h *Heartbeater) checkStale(b *Beat, gap time.Duration, now time.Time, lastErr error) {
	if gap < h.cfg.TTL || !b.stale.CompareAndSwap(false, true) {
		return
	}
	if h.cfg.OnStale != nil {
		h.cfg.OnStale(StaleEvent{Key: b.key, Gap: gap, At: now, LastErr: lastErr})
	}
}

// Key returns the heartbeat's key.
func (b *Beat) Key() HeartbeatKey { return b.key }

// Stop halts the loop and waits for it to exit. It is idempotent and safe to
// call concurrently. After Stop returns no further writes are issued.
func (b *Beat) Stop() {
	b.once.Do(b.cancel)
	<-b.done
}

// Done is closed once the loop has exited.
func (b *Beat) Done() <-chan struct{} { return b.done }

// Stale reports whether a stale episode was detected.
func (b *Beat) Stale() bool { return b.stale.Load() }

// Stats returns a snapshot of the counters.
func (b *Beat) Stats() HeartbeatStats {
	return HeartbeatStats{
		Attempts: b.attempts.Load(),
		Acked:    b.acked.Load(),
		Failed:   b.failed.Load(),
		Stale:    b.stale.Load(),
	}
}

// ---------------------------------------------------------------------------
// Turn openness

// TurnVerdict is the verdict on whether the next turn may be claimed.
type TurnVerdict int

const (
	// TurnOpen: released or absent, and no live heartbeat.
	TurnOpen TurnVerdict = iota
	// TurnHeld: a live heartbeat exists.
	TurnHeld
	// TurnPending: held without a heartbeat, but the grace window (TTL,
	// measured locally) has not yet elapsed.
	TurnPending
	// TurnStale: held without a heartbeat for at least the grace window.
	// The speaker lost the floor and the next turn may proceed.
	TurnStale
)

func (s TurnVerdict) String() string {
	switch s {
	case TurnOpen:
		return "open"
	case TurnHeld:
		return "held"
	case TurnPending:
		return "pending"
	case TurnStale:
		return "stale"
	}
	return "unknown"
}

// MayClaimNext reports whether a contender may race for turn_seq+1.
func (s TurnVerdict) MayClaimNext() bool { return s == TurnOpen || s == TurnStale }

// StaleWatch evaluates turn openness for one reader. It remembers, per turn,
// when this reader first saw the turn held without a heartbeat, so the grace
// window is measured on the reader's own monotonic clock and is immune to
// client clock offsets. It is not safe for concurrent use; give each
// participant its own.
type StaleWatch struct {
	grace     time.Duration
	clock     Clock
	firstMiss map[turnRef]time.Time
}

type turnRef struct {
	room string
	seq  int
}

// NewStaleWatch returns a watch with the given grace window (normally the
// heartbeat TTL). A nil clock means SystemClock.
func NewStaleWatch(grace time.Duration, clock Clock) *StaleWatch {
	if grace <= 0 {
		grace = DefaultHeartbeatTTL
	}
	if clock == nil {
		clock = SystemClock{}
	}
	return &StaleWatch{grace: grace, clock: clock, firstMiss: make(map[turnRef]time.Time)}
}

// Evaluate classifies (roomID, turnSeq) from its claim status and whether a
// live heartbeat exists:
//
//   - live heartbeat                    → held (even if RELEASED: the row
//     will expire within one TTL)
//   - RELEASED or absent (""), no heartbeat → open
//   - otherwise, no heartbeat           → pending until this reader has seen
//     it heartbeat-less for the grace window, then stale
func (w *StaleWatch) Evaluate(roomID string, turnSeq int, status domain.ClaimStatus, alive bool) TurnVerdict {
	ref := turnRef{roomID, turnSeq}
	if alive {
		delete(w.firstMiss, ref)
		return TurnHeld
	}
	if status == "" || status == domain.ClaimReleased {
		delete(w.firstMiss, ref)
		return TurnOpen
	}
	now := w.clock.Now()
	first, ok := w.firstMiss[ref]
	if !ok {
		w.firstMiss[ref] = now
		first = now
	}
	if now.Sub(first) >= w.grace {
		return TurnStale
	}
	return TurnPending
}

// Check reads liveness from the store and evaluates the turn.
func (w *StaleWatch) Check(ctx context.Context, store HeartbeatStore, roomID string, turnSeq int, status domain.ClaimStatus) (TurnVerdict, error) {
	alive, err := store.TurnHasLiveHeartbeat(ctx, roomID, turnSeq)
	if err != nil {
		return TurnHeld, err // fail closed: never open a turn on a read error
	}
	return w.Evaluate(roomID, turnSeq, status, alive), nil
}

// Forget drops tracking state for turns of roomID below turnSeq, bounding
// memory as turns advance.
func (w *StaleWatch) Forget(roomID string, belowTurnSeq int) {
	for ref := range w.firstMiss {
		if ref.room == roomID && ref.seq < belowTurnSeq {
			delete(w.firstMiss, ref)
		}
	}
}
