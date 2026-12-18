package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// Store persists a batch of frames. Implementations must be idempotent by the
// frame primary key, because the writer retries failed batches.
type Store interface {
	WriteFrames(ctx context.Context, frames []Frame) error
}

// WriterConfig controls batching, queueing and retries. Zero fields take the
// defaults from PROJECT.md §8.2 (batch_frames=10, batch_ms=25).
type WriterConfig struct {
	BatchFrames  int           // flush when a batch reaches this many frames
	BatchWait    time.Duration // flush when the oldest frame has waited this long
	QueueDepth   int           // bounded frame queue; full → drop and count
	Workers      int           // concurrent store calls
	WriteTimeout time.Duration // deadline of one store call
	MaxRetries   int           // retries after the first attempt; <0 means none
	RetryBase    time.Duration // first backoff; doubles per retry, full jitter
	RetryMax     time.Duration // backoff cap
	DrainTimeout time.Duration // budget for flushing queued frames at shutdown
}

func (c WriterConfig) withDefaults() WriterConfig {
	if c.BatchFrames <= 0 {
		c.BatchFrames = 10
	}
	if c.BatchWait <= 0 {
		c.BatchWait = 25 * time.Millisecond
	}
	if c.QueueDepth <= 0 {
		c.QueueDepth = 8192
	}
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 500 * time.Millisecond
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = 3
	} else if c.MaxRetries < 0 {
		c.MaxRetries = 0
	}
	if c.RetryBase <= 0 {
		c.RetryBase = 10 * time.Millisecond
	}
	if c.RetryMax <= 0 {
		c.RetryMax = 200 * time.Millisecond
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 5 * time.Second
	}
	return c
}

type pending struct {
	frames []Frame
	opened time.Time
}

// Writer batches frames by size or time and writes them through a Store with
// capped, jittered retries. Submit never blocks: when the bounded queue is
// full the frame is dropped and counted. Memory is bounded by QueueDepth plus
// Workers+1 batches.
type Writer struct {
	store Store
	cfg   WriterConfig
	stats *Stats

	mu     sync.RWMutex // guards closed against concurrent Submit
	closed bool
	queue  chan Frame
	stop   chan struct{}
	once   sync.Once
}

// NewWriter creates a writer. stats may be shared with the generator side.
func NewWriter(store Store, cfg WriterConfig, stats *Stats) *Writer {
	cfg = cfg.withDefaults()
	if stats == nil {
		stats = NewStats()
	}
	return &Writer{
		store: store,
		cfg:   cfg,
		stats: stats,
		queue: make(chan Frame, cfg.QueueDepth),
		stop:  make(chan struct{}),
	}
}

// Config returns the effective configuration, for the run manifest.
func (w *Writer) Config() WriterConfig { return w.cfg }

// Stats returns the counters the writer updates.
func (w *Writer) Stats() *Stats { return w.stats }

// Submit enqueues a frame without blocking. It returns false, and counts the
// frame as dropped, when the queue is full or the writer has closed. It does
// not count Generated; the producer does.
func (w *Writer) Submit(f Frame) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		w.stats.Dropped.Add(1)
		return false
	}
	select {
	case w.queue <- f:
		return true
	default:
		w.stats.Dropped.Add(1)
		return false
	}
}

// Close stops accepting frames. Run then flushes what is queued and returns.
// It is safe to call more than once.
func (w *Writer) Close() { w.once.Do(func() { close(w.stop) }) }

// Run batches and writes until ctx is cancelled or Close is called, then
// flushes every queued frame within DrainTimeout and returns. Frames still
// unwritten when the drain budget runs out are counted as Failed. Run must be
// called once.
func (w *Writer) Run(ctx context.Context) error {
	batches := make(chan pending)
	var wg sync.WaitGroup

	// Workers write with a context that survives the parent's cancellation, so
	// the final flush can complete; drainCtx bounds it once shutdown starts.
	drainCtx, cancelDrain := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelDrain()
	for range w.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range batches {
				w.write(drainCtx, b)
			}
		}()
	}

	// halt closes when shutdown begins, so a batcher blocked on busy workers
	// still notices cancellation instead of waiting out a whole write.
	halt := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-w.stop:
		}
		close(halt)
	}()
	var held []pending // batches that could not be handed off before shutdown
	draining := false

	cur := pending{frames: make([]Frame, 0, w.cfg.BatchFrames)}
	timer := time.NewTimer(time.Hour)
	timer.Stop()

	flush := func() {
		if len(cur.frames) == 0 {
			return
		}
		timer.Stop()
		w.stats.BatchWait.Record(time.Since(cur.opened))
		// Blocks when all workers are busy → queue fills → Submit drops.
		if draining {
			batches <- cur
		} else {
			select {
			case batches <- cur:
			case <-halt:
				held = append(held, cur)
			}
		}
		cur = pending{frames: make([]Frame, 0, w.cfg.BatchFrames)}
	}
	add := func(f Frame) {
		if len(cur.frames) == 0 {
			cur.opened = time.Now()
			timer.Reset(w.cfg.BatchWait)
		}
		cur.frames = append(cur.frames, f)
		if len(cur.frames) >= w.cfg.BatchFrames {
			flush()
		}
	}

loop:
	for {
		select {
		case f := <-w.queue:
			add(f)
		case <-timer.C:
			flush()
		case <-halt:
			break loop
		}
	}

	// Shutdown: refuse new frames, then drain what is already queued. Holding
	// the write lock guarantees no Submit is between its closed check and its
	// send, so nothing can land in the queue after the drain.
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()

	deadline := time.AfterFunc(w.cfg.DrainTimeout, cancelDrain)
	defer deadline.Stop()
	draining = true
	for _, b := range held {
		batches <- b
	}
drain:
	for {
		select {
		case f := <-w.queue:
			add(f)
		default:
			break drain
		}
	}
	flush()
	close(batches)
	wg.Wait()

	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// write sends one batch with retries and resolves every frame in it as Acked
// or Failed.
func (w *Writer) write(ctx context.Context, b pending) {
	n := uint64(len(b.frames))
	w.stats.Batches.Add(1)
	w.stats.BatchSize.Record(time.Duration(n) * time.Microsecond)

	var err error
	for attempt := 0; attempt <= w.cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			w.stats.Retried.Add(1)
			if !sleepCtx(ctx, w.backoff(attempt)) {
				break
			}
		}
		w.stats.Attempted.Add(n)
		actx, cancel := context.WithTimeout(ctx, w.cfg.WriteTimeout)
		start := time.Now()
		err = w.store.WriteFrames(actx, b.frames)
		w.stats.DBWrite.Record(time.Since(start))
		cancel()
		if err == nil {
			w.stats.Acked.Add(n)
			return
		}
		w.stats.BatchErrors.Add(1)
		if ctx.Err() != nil {
			break // the run's drain deadline, not a Cassandra error
		}
		w.stats.ErrorKinds.Add(err)
	}
	w.stats.Failed.Add(n)
}

// backoff returns a full-jitter exponential delay for the given retry number.
func (w *Writer) backoff(retry int) time.Duration {
	d := w.cfg.RetryBase << (retry - 1)
	if d <= 0 || d > w.cfg.RetryMax {
		d = w.cfg.RetryMax
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// String is used in logs and the run manifest.
func (c WriterConfig) String() string {
	return fmt.Sprintf("batch_frames=%d batch_wait=%s queue=%d workers=%d timeout=%s retries=%d",
		c.BatchFrames, c.BatchWait, c.QueueDepth, c.Workers, c.WriteTimeout, c.MaxRetries)
}
