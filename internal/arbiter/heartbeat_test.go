package arbiter

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"anti-interrupt/internal/domain"
)

// --- fakes --- //

// fakeClock is a manual clock. Tickers fire only on Advance.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*fakeTicker
}

type fakeTicker struct {
	c       chan time.Time
	period  time.Duration
	next    time.Time
	stopped bool
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTicker(d time.Duration) Ticker {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTicker{c: make(chan time.Time, 1), period: d, next: c.now.Add(d)}
	c.tickers = append(c.tickers, t)
	return &fakeTickerHandle{c: c, t: t}
}

type fakeTickerHandle struct {
	c *fakeClock
	t *fakeTicker
}

func (h *fakeTickerHandle) C() <-chan time.Time { return h.t.c }
func (h *fakeTickerHandle) Stop() {
	h.c.mu.Lock()
	h.t.stopped = true
	h.c.mu.Unlock()
}

// Advance moves time forward and fires due tickers (dropping ticks the way
// time.Ticker does when the reader is slow).
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	for _, t := range c.tickers {
		for !t.stopped && !t.next.After(c.now) {
			select {
			case t.c <- t.next:
			default:
			}
			t.next = t.next.Add(t.period)
		}
	}
	c.mu.Unlock()
}

type hbWrite struct {
	key    HeartbeatKey
	seenAt time.Time
	ttl    time.Duration
}

// fakeHBStore records writes and emulates TTL expiry against the fake clock.
type fakeHBStore struct {
	mu      sync.Mutex
	clock   *fakeClock
	writes  []hbWrite
	expiry  map[HeartbeatKey]time.Time
	failing bool
	written chan struct{}
}

func newFakeHBStore(c *fakeClock) *fakeHBStore {
	return &fakeHBStore{clock: c, expiry: map[HeartbeatKey]time.Time{}, written: make(chan struct{}, 1024)}
}

func (s *fakeHBStore) setFailing(v bool) {
	s.mu.Lock()
	s.failing = v
	s.mu.Unlock()
}

func (s *fakeHBStore) WriteHeartbeat(ctx context.Context, room string, seq int, user string, seenAt time.Time, ttl time.Duration) error {
	defer func() { s.written <- struct{}{} }()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failing {
		return errors.New("write timeout")
	}
	k := HeartbeatKey{room, seq, user}
	s.writes = append(s.writes, hbWrite{k, seenAt, ttl})
	s.expiry[k] = s.clock.Now().Add(ttl)
	return nil
}

func (s *fakeHBStore) TurnHasLiveHeartbeat(ctx context.Context, room string, seq int) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	for k, exp := range s.expiry {
		if k.RoomID == room && k.TurnSeq == seq && now.Before(exp) {
			return true, nil
		}
	}
	return false, nil
}

func (s *fakeHBStore) numWrites() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.writes)
}

// settle waits until every write the beat has issued has been fully processed
// (stale check and bookkeeping done). waitWrite alone only proves the store saw
// the write; the loop may not have looked at the result yet.
func settle(t *testing.T, b *Beat) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		st := b.Stats()
		if st.Acked+st.Failed == st.Attempts {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("heartbeat loop did not settle: %+v", st)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitWrite(t *testing.T, s *fakeHBStore) {
	t.Helper()
	select {
	case <-s.written:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for heartbeat write")
	}
}

var key = HeartbeatKey{RoomID: "r1", TurnSeq: 7, UserID: "u1"}

func newTestHB(t *testing.T, cfg HeartbeatConfig) (*Heartbeater, *fakeClock, *fakeHBStore) {
	t.Helper()
	c := newFakeClock()
	s := newFakeHBStore(c)
	cfg.Clock = c
	h, err := NewHeartbeater(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return h, c, s
}

// --- Heartbeater --- //

func TestHeartbeatDefaultsAndValidation(t *testing.T) {
	h, err := NewHeartbeater(newFakeHBStore(newFakeClock()), HeartbeatConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got := h.Config(); got.Interval != 500*time.Millisecond || got.TTL != 2*time.Second || got.WriteTimeout != 500*time.Millisecond {
		t.Fatalf("unexpected defaults: %+v", got)
	}
	bad := []HeartbeatConfig{
		{Interval: time.Second, TTL: time.Second},                        // TTL must exceed interval
		{Interval: 100 * time.Millisecond, TTL: 1500 * time.Millisecond}, // whole seconds
		{Interval: -1},
	}
	for _, cfg := range bad {
		if _, err := NewHeartbeater(newFakeHBStore(newFakeClock()), cfg); err == nil {
			t.Errorf("expected error for %+v", cfg)
		}
	}
	if _, err := NewHeartbeater(nil, HeartbeatConfig{}); err == nil {
		t.Error("expected error for nil store")
	}
}

func TestHeartbeatWritesImmediatelyThenEveryInterval(t *testing.T) {
	h, c, s := newTestHB(t, HeartbeatConfig{})
	b := h.Start(context.Background(), key)
	defer b.Stop()

	waitWrite(t, s) // immediate first write
	for i := 0; i < 4; i++ {
		c.Advance(500 * time.Millisecond)
		waitWrite(t, s)
	}
	b.Stop()
	if n := s.numWrites(); n != 5 {
		t.Fatalf("writes = %d, want 5", n)
	}
	for _, w := range s.writes {
		if w.key != key || w.ttl != 2*time.Second {
			t.Fatalf("bad write %+v", w)
		}
	}
	if st := b.Stats(); st.Attempts != 5 || st.Acked != 5 || st.Failed != 0 || st.Stale {
		t.Fatalf("stats = %+v", st)
	}
}

func TestHeartbeatRowExpiresAfterStop(t *testing.T) {
	h, c, s := newTestHB(t, HeartbeatConfig{})
	b := h.Start(context.Background(), key)
	waitWrite(t, s)
	c.Advance(500 * time.Millisecond)
	waitWrite(t, s)
	b.Stop()

	ctx := context.Background()
	if alive, _ := s.TurnHasLiveHeartbeat(ctx, key.RoomID, key.TurnSeq); !alive {
		t.Fatal("expected live heartbeat right after stop")
	}
	c.Advance(2 * time.Second)
	if alive, _ := s.TurnHasLiveHeartbeat(ctx, key.RoomID, key.TurnSeq); alive {
		t.Fatal("heartbeat should have expired one TTL after the last write")
	}
	// No writes after Stop, even if time keeps moving.
	n := s.numWrites()
	c.Advance(5 * time.Second)
	if s.numWrites() != n {
		t.Fatal("write issued after Stop")
	}
}

func TestHeartbeatStopsOnContextCancel(t *testing.T) {
	h, _, s := newTestHB(t, HeartbeatConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	b := h.Start(ctx, key)
	waitWrite(t, s)
	cancel()
	select {
	case <-b.Done():
	case <-time.After(time.Second):
		t.Fatal("heartbeat loop did not exit on cancel")
	}
	b.Stop() // idempotent after cancel
	b.Stop()
}

func TestHeartbeatNoGoroutineLeak(t *testing.T) {
	h, _, s := newTestHB(t, HeartbeatConfig{})
	before := runtime.NumGoroutine()
	beats := make([]*Beat, 200)
	for i := range beats {
		beats[i] = h.Start(context.Background(), HeartbeatKey{"r", i, "u"})
	}
	for range beats {
		waitWrite(t, s)
	}
	var wg sync.WaitGroup
	for _, b := range beats {
		wg.Add(1)
		go func() { defer wg.Done(); b.Stop() }()
	}
	wg.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutines: before=%d after=%d", before, after)
	}
}

func TestHeartbeatSeenAtUsesInjectedClockOffset(t *testing.T) {
	offset := 60 * time.Second
	var c *fakeClock
	h, c, s := newTestHB(t, HeartbeatConfig{SeenAt: func() time.Time { return c.Now().Add(offset) }})
	b := h.Start(context.Background(), key)
	waitWrite(t, s)
	b.Stop()
	if got := s.writes[0].seenAt.Sub(c.Now()); got != offset {
		t.Fatalf("seen_at offset = %v, want %v", got, offset)
	}
	// TTL is unaffected by the offset.
	if s.writes[0].ttl != 2*time.Second {
		t.Fatalf("ttl = %v", s.writes[0].ttl)
	}
}

func TestHeartbeatStaleDetectedOnceAfterTTLWithoutAck(t *testing.T) {
	var events []StaleEvent
	var mu sync.Mutex
	h, c, s := newTestHB(t, HeartbeatConfig{OnStale: func(e StaleEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}})
	b := h.Start(context.Background(), key)
	defer b.Stop()
	waitWrite(t, s) // acked at t0
	settle(t, b)

	s.setFailing(true)
	for i := 0; i < 3; i++ { // t0+0.5, +1.0, +1.5: failing but within TTL
		c.Advance(500 * time.Millisecond)
		waitWrite(t, s)
		settle(t, b)
	}
	if b.Stale() {
		t.Fatal("stale before TTL elapsed")
	}
	c.Advance(500 * time.Millisecond) // t0+2.0: gap == TTL
	waitWrite(t, s)
	settle(t, b)
	if !b.Stale() {
		t.Fatal("expected stale after TTL without ack")
	}
	// Recovery and further failures do not re-fire for the same Beat.
	s.setFailing(false)
	c.Advance(500 * time.Millisecond)
	waitWrite(t, s)
	settle(t, b)
	s.setFailing(true)
	for i := 0; i < 5; i++ {
		c.Advance(500 * time.Millisecond)
		waitWrite(t, s)
		settle(t, b)
	}
	b.Stop()
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 1 {
		t.Fatalf("stale events = %d, want 1", len(events))
	}
	e := events[0]
	if e.Key != key || e.Gap < 2*time.Second || e.LastErr == nil {
		t.Fatalf("bad event %+v", e)
	}
	if st := b.Stats(); st.Failed == 0 || !st.Stale {
		t.Fatalf("stats = %+v", st)
	}
}

func TestHeartbeatStaleWhenAckArrivesAfterGap(t *testing.T) {
	stale := make(chan StaleEvent, 1)
	// Slow store: the ack for the second write lands after a TTL-long gap.
	c := newFakeClock()
	s := &slowStore{fakeHBStore: newFakeHBStore(c), delayOn: 2, delay: 2500 * time.Millisecond}
	h, err := NewHeartbeater(s, HeartbeatConfig{Clock: c, OnStale: func(e StaleEvent) { stale <- e }})
	if err != nil {
		t.Fatal(err)
	}
	b := h.Start(context.Background(), key)
	defer b.Stop()
	waitWrite(t, s.fakeHBStore)
	c.Advance(500 * time.Millisecond)
	waitWrite(t, s.fakeHBStore)
	select {
	case e := <-stale:
		if e.LastErr != nil || e.Gap < 2*time.Second {
			t.Fatalf("bad event %+v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("expected stale event for a late ack")
	}
}

// slowStore advances the clock during the N-th write, simulating a write that
// is acknowledged long after it was issued.
type slowStore struct {
	*fakeHBStore
	n       int
	delayOn int
	delay   time.Duration
}

func (s *slowStore) WriteHeartbeat(ctx context.Context, room string, seq int, user string, seenAt time.Time, ttl time.Duration) error {
	s.n++
	if s.n == s.delayOn {
		s.clock.Advance(s.delay)
	}
	return s.fakeHBStore.WriteHeartbeat(ctx, room, seq, user, seenAt, ttl)
}

func TestHeartbeatCancelledWriteIsNotAFailure(t *testing.T) {
	c := newFakeClock()
	blocked := make(chan struct{})
	s := &blockingStore{started: blocked}
	h, err := NewHeartbeater(s, HeartbeatConfig{Clock: c, WriteTimeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	b := h.Start(context.Background(), key)
	<-blocked
	done := make(chan struct{})
	go func() { b.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop did not interrupt an in-flight write")
	}
	if st := b.Stats(); st.Failed != 0 || st.Stale {
		t.Fatalf("shutdown counted as failure: %+v", st)
	}
}

type blockingStore struct{ started chan struct{} }

func (s *blockingStore) WriteHeartbeat(ctx context.Context, _ string, _ int, _ string, _ time.Time, _ time.Duration) error {
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

func (s *blockingStore) TurnHasLiveHeartbeat(context.Context, string, int) (bool, error) {
	return false, nil
}

// --- StaleWatch / turn openness --- //

func TestStaleWatchEvaluate(t *testing.T) {
	cases := []struct {
		status domain.ClaimStatus
		alive  bool
		want   TurnVerdict
	}{
		{"", false, TurnOpen},
		{domain.ClaimReleased, false, TurnOpen},
		{domain.ClaimReleased, true, TurnHeld},
		{domain.ClaimSpeaking, true, TurnHeld},
		{domain.ClaimSpeaking, false, TurnPending},
		{domain.ClaimClaiming, false, TurnPending},
	}
	for _, tc := range cases {
		w := NewStaleWatch(2*time.Second, newFakeClock())
		if got := w.Evaluate("r", 1, tc.status, tc.alive); got != tc.want {
			t.Errorf("Evaluate(%q, alive=%v) = %v, want %v", tc.status, tc.alive, got, tc.want)
		}
	}
}

func TestStaleWatchGraceWindow(t *testing.T) {
	c := newFakeClock()
	w := NewStaleWatch(2*time.Second, c)
	if s := w.Evaluate("r", 3, domain.ClaimSpeaking, false); s != TurnPending || s.MayClaimNext() {
		t.Fatalf("first miss = %v", s)
	}
	c.Advance(1999 * time.Millisecond)
	if s := w.Evaluate("r", 3, domain.ClaimSpeaking, false); s != TurnPending {
		t.Fatalf("before grace = %v", s)
	}
	c.Advance(time.Millisecond)
	if s := w.Evaluate("r", 3, domain.ClaimSpeaking, false); s != TurnStale || !s.MayClaimNext() {
		t.Fatalf("after grace = %v", s)
	}
	// A heartbeat reappearing resets the window.
	if s := w.Evaluate("r", 3, domain.ClaimSpeaking, true); s != TurnHeld {
		t.Fatalf("alive = %v", s)
	}
	if s := w.Evaluate("r", 3, domain.ClaimSpeaking, false); s != TurnPending {
		t.Fatalf("after reset = %v", s)
	}
}

func TestStaleWatchCheckFailsClosed(t *testing.T) {
	w := NewStaleWatch(time.Second, newFakeClock())
	s, err := w.Check(context.Background(), errStore{}, "r", 1, "")
	if err == nil || s.MayClaimNext() {
		t.Fatalf("Check on read error = %v, %v; want held + error", s, err)
	}
}

type errStore struct{}

func (errStore) WriteHeartbeat(context.Context, string, int, string, time.Time, time.Duration) error {
	return nil
}
func (errStore) TurnHasLiveHeartbeat(context.Context, string, int) (bool, error) {
	return false, errors.New("read timeout")
}

func TestStaleWatchForget(t *testing.T) {
	w := NewStaleWatch(time.Second, newFakeClock())
	for i := 0; i < 10; i++ {
		w.Evaluate("r", i, domain.ClaimSpeaking, false)
	}
	w.Evaluate("other", 1, domain.ClaimSpeaking, false)
	w.Forget("r", 8)
	if len(w.firstMiss) != 3 {
		t.Fatalf("tracked = %d, want 3", len(w.firstMiss))
	}
}

// End to end on fakes: speaker heartbeats, releases (stops heartbeating), and
// the next turn opens once the row expires; a crashed speaker goes stale.
func TestReleaseThenNextTurnOpens(t *testing.T) {
	h, c, s := newTestHB(t, HeartbeatConfig{})
	w := NewStaleWatch(2*time.Second, c)
	ctx := context.Background()

	b := h.Start(ctx, key)
	waitWrite(t, s)
	if st, _ := w.Check(ctx, s, key.RoomID, key.TurnSeq, domain.ClaimSpeaking); st != TurnHeld {
		t.Fatalf("while speaking = %v", st)
	}
	b.Stop() // release: the claim machine writes RELEASED; heartbeats stop
	if st, _ := w.Check(ctx, s, key.RoomID, key.TurnSeq, domain.ClaimReleased); st != TurnHeld {
		t.Fatalf("released, row still live = %v", st)
	}
	c.Advance(2 * time.Second)
	if st, _ := w.Check(ctx, s, key.RoomID, key.TurnSeq, domain.ClaimReleased); st != TurnOpen {
		t.Fatalf("released, row expired = %v", st)
	}
}

func TestCrashedSpeakerGoesStale(t *testing.T) {
	h, c, s := newTestHB(t, HeartbeatConfig{})
	w := NewStaleWatch(2*time.Second, c)
	ctx := context.Background()
	b := h.Start(ctx, key)
	waitWrite(t, s)
	b.Stop() // crash: no RELEASED row is ever written
	c.Advance(2 * time.Second)
	if st, _ := w.Check(ctx, s, key.RoomID, key.TurnSeq, domain.ClaimSpeaking); st != TurnPending {
		t.Fatalf("first observation = %v", st)
	}
	c.Advance(2 * time.Second)
	if st, _ := w.Check(ctx, s, key.RoomID, key.TurnSeq, domain.ClaimSpeaking); st != TurnStale {
		t.Fatalf("after grace = %v", st)
	}
}

// --- static check: no CQL DELETE in floor-control code --- //

func TestNoDeleteInFloorControl(t *testing.T) {
	re := regexp.MustCompile(`(?i)\bdelete\s+from\b|qb\.Delete\(`)
	dirs := []string{".", filepath.Join("..", "cassandra")}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if loc := re.FindIndex(src); loc != nil {
				t.Errorf("%s contains a DELETE: %q", f, src[loc[0]:loc[1]])
			}
		}
	}
}
