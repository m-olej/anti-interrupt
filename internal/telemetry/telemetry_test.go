package telemetry

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMinuteBucketUTCBoundaries(t *testing.T) {
	warsaw := time.FixedZone("CET", 3600)
	cases := []struct {
		ts   time.Time
		want string
	}{
		{time.Date(2026, 12, 12, 11, 34, 59, 999_000_000, time.UTC), "2026-12-12T11:34"},
		{time.Date(2026, 12, 12, 11, 35, 0, 0, time.UTC), "2026-12-12T11:35"},
		// Local time 00:30 CET is 23:30 UTC on the previous day.
		{time.Date(2027, 1, 1, 0, 30, 0, 0, warsaw), "2026-12-31T23:30"},
		{time.Date(2026, 12, 31, 23, 59, 59, 999_999_999, time.UTC), "2026-12-31T23:59"},
	}
	for _, c := range cases {
		if got := MinuteBucket(c.ts); got != c.want {
			t.Errorf("MinuteBucket(%s) = %s, want %s", c.ts, got, c.want)
		}
	}
}

func TestGeneratorDeterministic(t *testing.T) {
	seq := func(seed int64, user string) []Category {
		g := NewGenerator(seed, "room-1", user, DefaultProfile)
		base := time.Unix(1_800_000_000, 0)
		out := make([]Category, 2000)
		for i := range out {
			out[i] = g.Next(base.Add(time.Duration(i) * 10 * time.Millisecond)).Category
		}
		return out
	}
	a, b := seq(42, "u1"), seq(42, "u1")
	if !slices.Equal(a, b) {
		t.Fatal("same seed and identity produced different sequences")
	}
	if slices.Equal(a, seq(43, "u1")) {
		t.Fatal("different seeds produced identical sequences")
	}
	if slices.Equal(a, seq(42, "u2")) {
		t.Fatal("different users produced identical sequences")
	}
	counts := map[Category]int{}
	for _, c := range a {
		counts[c]++
	}
	if counts[Active] == 0 || counts[Silence] == 0 {
		t.Fatalf("degenerate category mix: %v", counts)
	}
}

func TestGeneratorTimestampsStrictlyIncrease(t *testing.T) {
	g := NewGenerator(1, "r", "u", DefaultProfile)
	now := time.Date(2026, 1, 1, 0, 0, 0, 123_456_789, time.UTC)
	var prev time.Time
	for i := range 50 {
		f := g.Next(now) // same instant every time: coarse clock
		if f.TS.Nanosecond()%int(time.Millisecond) != 0 {
			t.Fatalf("frame %d not truncated to ms: %s", i, f.TS)
		}
		if i > 0 && !f.TS.After(prev) {
			t.Fatalf("frame %d ts %s not after %s", i, f.TS, prev)
		}
		if err := f.Validate(); err != nil {
			t.Fatal(err)
		}
		prev = f.TS
	}
}

func TestHistogramQuantiles(t *testing.T) {
	h := NewHistogram()
	for i := 1; i <= 1000; i++ {
		h.Record(time.Duration(i) * time.Millisecond)
	}
	within := func(name string, got, want time.Duration) {
		t.Helper()
		if d := float64(got-want) / float64(want); d < -0.001 || d > 0.05 {
			t.Errorf("%s = %s, want ≈%s (rel err %.3f)", name, got, want, d)
		}
	}
	s := h.Summary()
	if s.Count != 1000 || s.Min != time.Millisecond || s.Max != time.Second {
		t.Fatalf("bad extremes: %+v", s)
	}
	within("p50", s.P50, 500*time.Millisecond)
	within("p95", s.P95, 950*time.Millisecond)
	within("p99", s.P99, 990*time.Millisecond)
	within("mean", s.Mean, 500500*time.Microsecond)
	if NewHistogram().Quantile(0.5) != 0 {
		t.Fatal("empty histogram quantile must be 0")
	}
}

func TestHistogramConcurrent(t *testing.T) {
	h := NewHistogram()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				h.Record(time.Duration(g*1000+i) * time.Microsecond)
			}
		}()
	}
	wg.Wait()
	if h.Count() != 8000 {
		t.Fatalf("count = %d", h.Count())
	}
	if s := h.Summary(); s.Min != 0 || s.Max != 7999*time.Microsecond {
		t.Fatalf("bad extremes %+v", s)
	}
}

// fakeStore records written frames and can fail or block on demand.
type fakeStore struct {
	mu      sync.Mutex
	batches [][]Frame
	failN   atomic.Int64 // fail this many calls before succeeding
	block   chan struct{}
	calls   atomic.Int64
}

func (s *fakeStore) WriteFrames(ctx context.Context, frames []Frame) error {
	s.calls.Add(1)
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.failN.Add(-1) >= 0 {
		return errors.New("injected timeout")
	}
	s.mu.Lock()
	s.batches = append(s.batches, slices.Clone(frames))
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) frames() []Frame {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Frame
	for _, b := range s.batches {
		out = append(out, b...)
	}
	return out
}

func frame(i int) Frame {
	return Frame{RoomID: "r", UserID: "u", TS: time.Unix(0, 0).Add(time.Duration(i) * time.Millisecond), Category: Silence}
}

func startWriter(t *testing.T, s Store, cfg WriterConfig) (*Writer, context.CancelFunc, chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := NewWriter(s, cfg, nil)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(cancel)
	return w, cancel, done
}

func waitDone(t *testing.T, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not stop")
	}
}

func TestWriterFlushesOnSize(t *testing.T) {
	s := &fakeStore{}
	w, _, done := startWriter(t, s, WriterConfig{BatchFrames: 5, BatchWait: time.Hour, Workers: 1})
	for i := range 10 {
		w.Submit(frame(i))
	}
	deadline := time.Now().Add(2 * time.Second)
	for s.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := s.calls.Load(); got != 2 {
		t.Fatalf("size flush: %d store calls, want 2", got)
	}
	w.Close()
	waitDone(t, done)
	for _, b := range s.batches {
		if len(b) != 5 {
			t.Fatalf("batch of %d, want 5", len(b))
		}
	}
}

func TestWriterFlushesOnTimer(t *testing.T) {
	s := &fakeStore{}
	w, _, done := startWriter(t, s, WriterConfig{BatchFrames: 100, BatchWait: 20 * time.Millisecond})
	w.Submit(frame(1))
	w.Submit(frame(2))
	deadline := time.Now().Add(2 * time.Second)
	for len(s.frames()) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := len(s.frames()); n != 2 {
		t.Fatalf("timer flush wrote %d frames, want 2", n)
	}
	if wait := w.Stats().BatchWait.Summary(); wait.Min < 20*time.Millisecond {
		t.Fatalf("batch flushed before BatchWait: %s", wait.Min)
	}
	w.Close()
	waitDone(t, done)
}

func TestWriterDrainsOnCancel(t *testing.T) {
	s := &fakeStore{}
	w, cancel, done := startWriter(t, s, WriterConfig{BatchFrames: 1000, BatchWait: time.Hour})
	for i := range 250 {
		if !w.Submit(frame(i)) {
			t.Fatalf("submit %d rejected", i)
		}
	}
	cancel()
	waitDone(t, done)
	if n := len(s.frames()); n != 250 {
		t.Fatalf("lost frames on shutdown: wrote %d of 250", n)
	}
	if w.Submit(frame(999)) {
		t.Fatal("submit after shutdown must be rejected")
	}
	snap := w.Stats().Snapshot()
	if snap.Acked != 250 || snap.Dropped != 1 || snap.Failed != 0 {
		t.Fatalf("bad accounting: %+v", snap)
	}
}

func TestWriterRetriesThenSucceeds(t *testing.T) {
	s := &fakeStore{}
	s.failN.Store(2)
	w, _, done := startWriter(t, s, WriterConfig{BatchFrames: 3, BatchWait: time.Hour, MaxRetries: 3, RetryBase: time.Millisecond, Workers: 1})
	for i := range 3 {
		w.Submit(frame(i))
	}
	w.Close()
	waitDone(t, done)
	snap := w.Stats().Snapshot()
	if snap.Acked != 3 || snap.Failed != 0 || snap.Retried != 2 || snap.BatchErrors != 2 || snap.Attempted != 9 {
		t.Fatalf("bad retry accounting: %+v", snap)
	}
}

func TestWriterGivesUpAfterMaxRetries(t *testing.T) {
	s := &fakeStore{}
	s.failN.Store(1 << 30)
	w, _, done := startWriter(t, s, WriterConfig{BatchFrames: 2, BatchWait: time.Hour, MaxRetries: 2, RetryBase: time.Millisecond, Workers: 1})
	w.Submit(frame(1))
	w.Submit(frame(2))
	w.Close()
	waitDone(t, done)
	snap := w.Stats().Snapshot()
	if snap.Failed != 2 || snap.Acked != 0 || s.calls.Load() != 3 {
		t.Fatalf("want 3 attempts then 2 failed frames: calls=%d %+v", s.calls.Load(), snap)
	}
}

func TestWriterBoundedQueueDrops(t *testing.T) {
	s := &fakeStore{block: make(chan struct{})}
	w, _, done := startWriter(t, s, WriterConfig{BatchFrames: 1, QueueDepth: 4, Workers: 1, WriteTimeout: time.Minute, DrainTimeout: time.Second})
	accepted := 0
	for i := range 100 {
		if w.Submit(frame(i)) {
			accepted++
		}
	}
	// One frame is in the blocked worker, one in the blocked batcher hand-off,
	// QueueDepth in the queue; everything else must be dropped, not buffered.
	if accepted > 4+2+1 {
		t.Fatalf("queue not bounded: accepted %d", accepted)
	}
	if got := w.Stats().Dropped.Load(); got != uint64(100-accepted) {
		t.Fatalf("dropped = %d, want %d", got, 100-accepted)
	}
	close(s.block)
	w.Close()
	waitDone(t, done)
	snap := w.Stats().Snapshot()
	if snap.Acked+snap.Failed != uint64(accepted) {
		t.Fatalf("accepted frames unaccounted: accepted=%d %+v", accepted, snap)
	}
}

func TestWriterDrainTimeoutCountsFailed(t *testing.T) {
	s := &fakeStore{block: make(chan struct{})} // never unblocks
	w, cancel, done := startWriter(t, s, WriterConfig{BatchFrames: 1, QueueDepth: 16, Workers: 1, WriteTimeout: time.Minute, MaxRetries: -1, DrainTimeout: 50 * time.Millisecond})
	for i := range 5 {
		w.Submit(frame(i))
	}
	time.Sleep(10 * time.Millisecond)
	start := time.Now()
	cancel()
	waitDone(t, done)
	if el := time.Since(start); el > 2*time.Second {
		t.Fatalf("shutdown took %s despite 50ms drain budget", el)
	}
	if snap := w.Stats().Snapshot(); snap.Failed != 5 || snap.Acked != 0 {
		t.Fatalf("want 5 failed after drain timeout: %+v", snap)
	}
}

func TestDriveEndToEndAccounting(t *testing.T) {
	s := &fakeStore{}
	stats := NewStats()
	w := NewWriter(s, WriterConfig{BatchFrames: 20, BatchWait: 10 * time.Millisecond}, stats)
	ctx := context.Background()
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	var gens []*Generator
	for _, u := range []string{"u1", "u2", "u3"} {
		gens = append(gens, NewGenerator(7, "room-a", u, DefaultProfile))
	}
	if err := Drive(ctx, DriverConfig{Freq: 100, Duration: 300 * time.Millisecond, Clock: OffsetClock(-time.Minute)}, gens, w.Submit, stats); err != nil {
		t.Fatal(err)
	}
	w.Close()
	waitDone(t, done)

	snap := stats.Snapshot()
	if snap.Generated == 0 || snap.Generated != snap.Acked+snap.Failed+snap.Dropped {
		t.Fatalf("Generated != Acked+Failed+Dropped: %+v", snap)
	}
	if snap.Generated != 3*snap.TicksGenerated {
		t.Fatalf("frames per tick mismatch: %+v", snap)
	}
	// ~30 ticks expected; allow wide CI slack but catch a broken rate.
	if total := snap.TicksGenerated + snap.TicksDropped; total < 15 || total > 40 {
		t.Fatalf("tick count %d far from 30", total)
	}
	seen := map[[2]string]bool{}
	for _, f := range s.frames() {
		k := [2]string{f.UserID, f.TS.String()}
		if seen[k] {
			t.Fatalf("duplicate primary key %v", k)
		}
		seen[k] = true
		if time.Since(f.TS) < 50*time.Second {
			t.Fatalf("clock offset not applied: %s", f.TS)
		}
	}
}

func TestDriveRejectsBadFreq(t *testing.T) {
	if err := Drive(context.Background(), DriverConfig{Freq: 0}, nil, nil, nil); err == nil {
		t.Fatal("freq 0 accepted")
	}
}

func TestGroupByPartition(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 10, 0, 59, 990_000_000, time.UTC)
	fs := []Frame{
		{RoomID: "a", UserID: "u", TS: t0, Category: Active},
		{RoomID: "a", UserID: "u", TS: t0.Add(20 * time.Millisecond), Category: Active}, // next minute
		{RoomID: "b", UserID: "u", TS: t0, Category: Active},
		{RoomID: "a", UserID: "v", TS: t0, Category: Silence},
	}
	g := groupByPartition(fs)
	if len(g) != 3 {
		t.Fatalf("got %d partitions, want 3", len(g))
	}
	if n := len(g[PartitionKey{"a", "2026-01-01T10:00"}]); n != 2 {
		t.Fatalf("partition a/10:00 has %d frames, want 2", n)
	}
}
