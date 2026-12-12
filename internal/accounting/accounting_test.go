package accounting

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"anti-interrupt/internal/domain"
)

type store struct {
	mu       sync.Mutex
	turns    map[[16]byte]domain.CompletedTurn
	counters map[string]int64
	failAdd  bool
}

func (s *store) WriteCompletedTurn(_ context.Context, t domain.CompletedTurn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turns[t.TurnID] = t
	return nil
}

func (s *store) AddCounters(_ context.Context, d domain.CounterDelta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failAdd {
		return errors.New("timeout")
	}
	s.counters[d.RoomID+"/"+d.UserID] += d.SpeechFrames
	return nil
}

func newStore() *store {
	return &store{turns: map[[16]byte]domain.CompletedTurn{}, counters: map[string]int64{}}
}

func TestLedgerMirrorsAcknowledgedTurnsAndMean(t *testing.T) {
	s := newStore()
	a := New(s, time.Second, time.Second)
	a.Register("r", "u1")
	a.Register("r", "u2")
	ctx := context.Background()
	_ = a.RecordTurn(ctx, "r", "u1", 900*time.Millisecond)
	_ = a.RecordTurn(ctx, "r", "u1", 100*time.Millisecond)
	mine, mean := a.SpeakingMs("r", "u1")
	if mine != 1000 || mean != 500 {
		t.Fatalf("mine=%d mean=%d", mine, mean)
	}
	if len(s.turns) != 2 || a.Ledger()["r"]["u1"] != [2]int64{2, 1000} {
		t.Fatalf("ledger=%v rows=%d", a.Ledger(), len(s.turns))
	}
}

func TestCountersAggregateAndNeverRetry(t *testing.T) {
	s := newStore()
	a := New(s, time.Second, time.Second)
	for range 100 {
		a.Count("r", "u", 1, 0, 0)
	}
	a.Flush(context.Background())
	if s.counters["r/u"] != 100 || a.Stats.CounterWrites.Load() != 1 {
		t.Fatalf("one aggregated write expected: %v writes=%d", s.counters, a.Stats.CounterWrites.Load())
	}
	s.failAdd = true
	a.Count("r", "u", 5, 0, 0)
	a.Flush(context.Background())
	a.Flush(context.Background()) // nothing pending: the failed delta is dropped, not retried
	if a.Stats.CounterErrors.Load() != 1 || a.Stats.LostFrames.Load() != 5 {
		t.Fatalf("errors=%d lost=%d", a.Stats.CounterErrors.Load(), a.Stats.LostFrames.Load())
	}
}
