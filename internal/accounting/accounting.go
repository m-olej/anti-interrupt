// Package accounting keeps the two A5 tracks apart (PROJECT.md §6.5): an exact,
// idempotent turn ledger and best-effort counters that are aggregated in memory
// and flushed once per window, never per frame, never blindly retried.
package accounting

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"anti-interrupt/internal/domain"
	"anti-interrupt/internal/metrics"
)

// Store is the storage contract for accounting.
type Store interface {
	// WriteCompletedTurn is idempotent by TurnID and may be retried freely.
	WriteCompletedTurn(ctx context.Context, t domain.CompletedTurn) error
	// AddCounters is NOT idempotent; implementations must not retry it.
	AddCounters(ctx context.Context, d domain.CounterDelta) error
}

type Stats struct {
	LedgerWrites   metrics.Counter
	LedgerErrors   metrics.Counter
	CounterWrites  metrics.Counter
	CounterErrors  metrics.Counter
	CounterFrames  metrics.Counter // speech frames acknowledged by counter writes
	LostFrames     metrics.Counter // speech frames in counter writes that failed
	LedgerLatency  metrics.Histogram
	CounterLatency metrics.Histogram
}

type key struct{ room, user string }

// Accounting owns the in-memory mirror of the ledger (used for priority) and
// the pending counter deltas.
type Accounting struct {
	store     Store
	window    time.Duration
	opTimeout time.Duration
	Stats     Stats

	mu         sync.Mutex
	speakingMs map[key]int64
	turns      map[key]int64
	rooms      map[string][]string
	pending    map[key]*domain.CounterDelta
}

func New(store Store, window, opTimeout time.Duration) *Accounting {
	if window <= 0 {
		window = time.Second
	}
	if opTimeout <= 0 {
		opTimeout = time.Second
	}
	return &Accounting{
		store:      store,
		window:     window,
		opTimeout:  opTimeout,
		speakingMs: make(map[key]int64),
		turns:      make(map[key]int64),
		rooms:      make(map[string][]string),
		pending:    make(map[key]*domain.CounterDelta),
	}
}

// Window returns the counter aggregation window.
func (a *Accounting) Window() time.Duration { return a.window }

// Register declares a participant so it counts toward its room's mean.
func (a *Accounting) Register(room, user string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rooms[room] = append(a.rooms[room], user)
}

// RecordTurn writes one ledger row with a fresh UUID. Only acknowledged rows
// enter the in-memory mirror, so priority follows exactly what the ledger holds.
func (a *Accounting) RecordTurn(ctx context.Context, room, user string, duration time.Duration) error {
	t := domain.CompletedTurn{RoomID: room, UserID: user, TurnID: uuid.New(), DurationMs: int(duration.Milliseconds())}
	opCtx, cancel := context.WithTimeout(ctx, a.opTimeout)
	defer cancel()
	start := time.Now()
	err := a.store.WriteCompletedTurn(opCtx, t)
	a.Stats.LedgerLatency.Since(start)
	if err != nil {
		a.Stats.LedgerErrors.Inc()
		return err
	}
	a.Stats.LedgerWrites.Inc()
	a.mu.Lock()
	a.speakingMs[key{room, user}] += int64(t.DurationMs)
	a.turns[key{room, user}]++
	a.mu.Unlock()
	return nil
}

// SpeakingMs returns the user's exact acknowledged speaking time and the mean
// over every registered participant of the room.
func (a *Accounting) SpeakingMs(room, user string) (mine, roomMean int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	users := a.rooms[room]
	if len(users) == 0 {
		return 0, 0
	}
	var total int64
	for _, u := range users {
		total += a.speakingMs[key{room, u}]
	}
	return a.speakingMs[key{room, user}], total / int64(len(users))
}

// Ledger returns acknowledged turns and speaking time per room/user.
func (a *Accounting) Ledger() map[string]map[string][2]int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[string]map[string][2]int64)
	for k, n := range a.turns {
		if out[k.room] == nil {
			out[k.room] = make(map[string][2]int64)
		}
		out[k.room][k.user] = [2]int64{n, a.speakingMs[k]}
	}
	return out
}

// Count adds to the pending counter delta for a participant.
func (a *Accounting) Count(room, user string, speechFrames, interruptions, muted int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d := a.pending[key{room, user}]
	if d == nil {
		d = &domain.CounterDelta{RoomID: room, UserID: user}
		a.pending[key{room, user}] = d
	}
	d.SpeechFrames += speechFrames
	d.InterruptionAttempts += interruptions
	d.MutedByArbiter += muted
}

// Flush writes every pending delta once. A failed increment is recorded, not
// retried: retrying a timed-out counter write is exactly how drift happens.
func (a *Accounting) Flush(ctx context.Context) {
	a.mu.Lock()
	batch := make([]domain.CounterDelta, 0, len(a.pending))
	for k, d := range a.pending {
		if !d.IsZero() {
			batch = append(batch, *d)
		}
		delete(a.pending, k)
	}
	a.mu.Unlock()

	for _, d := range batch {
		opCtx, cancel := context.WithTimeout(ctx, a.opTimeout)
		start := time.Now()
		err := a.store.AddCounters(opCtx, d)
		cancel()
		a.Stats.CounterLatency.Since(start)
		if err != nil {
			a.Stats.CounterErrors.Inc()
			a.Stats.LostFrames.Add(d.SpeechFrames)
			continue
		}
		a.Stats.CounterWrites.Inc()
		a.Stats.CounterFrames.Add(d.SpeechFrames)
	}
}

// Run flushes counters every window until ctx ends, then flushes once more.
// Every flush, periodic or final, writes with drainCtx: ctx only says when to
// stop. Writing with ctx would let the stop signal cancel a flush that is
// already in flight, and those increments would be counted as failed (and
// their frames as lost) although Cassandra never rejected them.
func (a *Accounting) Run(ctx, drainCtx context.Context) {
	t := time.NewTicker(a.window)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			a.Flush(drainCtx)
			return
		case <-t.C:
			a.Flush(drainCtx)
		}
	}
}
