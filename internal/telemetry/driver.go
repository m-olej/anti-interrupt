package telemetry

import (
	"context"
	"fmt"
	"time"
)

// Clock returns the client's notion of now. Chaos modes pass a shifted clock
// (PROJECT.md §2.3: skew is simulated in the client, never on the OS clock).
type Clock func() time.Time

// OffsetClock returns a clock shifted by offset from the real one.
func OffsetClock(offset time.Duration) Clock {
	return func() time.Time { return time.Now().Add(offset) }
}

// DriverConfig controls the open-loop frame schedule.
type DriverConfig struct {
	Freq     int           // frames per second per participant (1..1000)
	Duration time.Duration // 0 means run until ctx is cancelled
	Clock    Clock         // nil means time.Now
}

// Drive emits one frame per participant per tick, at Freq ticks per second,
// from a single ticker rather than one timer per participant. Frames go to
// sink (normally Writer.Submit), which must not block. Ticks the ticker could
// not deliver because the loop fell behind are counted in TicksDropped, so a
// slow consumer is visible instead of silently lowering the rate.
//
// Drive returns nil when Duration elapses or ctx is cancelled.
func Drive(ctx context.Context, cfg DriverConfig, gens []*Generator, sink func(Frame) bool, stats *Stats) error {
	if cfg.Freq <= 0 || cfg.Freq > 1000 {
		return fmt.Errorf("telemetry: freq %d out of range 1..1000", cfg.Freq)
	}
	if stats == nil {
		stats = NewStats()
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}

	interval := time.Second / time.Duration(cfg.Freq)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	start := time.Now()
	var ticks uint64
	for {
		select {
		case <-ctx.Done():
			return nil
		case tick := <-ticker.C:
			ticks++
			stats.TicksGenerated.Add(1)
			// time.Ticker drops ticks for slow receivers; derive the miss count
			// from elapsed time instead of trusting the delivery count.
			if expected := uint64(tick.Sub(start) / interval); expected > ticks {
				stats.TicksDropped.Add(expected - ticks)
				ticks = expected
			}
			now := clock()
			for _, g := range gens {
				stats.Generated.Add(1)
				sink(g.Next(now))
			}
		}
	}
}
