package runtime

import (
	"context"
	"hash/fnv"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"anti-interrupt/internal/arbiter"
	"anti-interrupt/internal/telemetry"
)

// participant is one simulated user. The scheduler goroutine owns frameRng;
// the participant's own goroutine owns rng, arb and hb. Each participant has
// its own Arbiter and Heartbeater because each runs on its own skewed clock.
type participant struct {
	room      string
	user      string
	moderator bool
	offset    time.Duration // simulated clock skew (PROJECT.md D10)

	frameRng *rand.Rand
	rng      *rand.Rand
	arb      *arbiter.Arbiter
	hb       *arbiter.Heartbeater

	speaking   atomic.Bool
	turnFrames atomic.Int64 // 'A' frames emitted during the current turn
}

// seededRand derives an independent, reproducible stream per participant and
// purpose from the run seed; no global RNG is shared.
func seededRand(seed int64, parts ...string) *rand.Rand {
	h := fnv.New64a()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return rand.New(rand.NewPCG(uint64(seed), h.Sum64()))
}

// now is the participant's (possibly skewed) wall clock.
func (p *participant) now() time.Time { return time.Now().Add(p.offset) }

// frame builds the participant's frame for one scheduler tick.
// Frames are Active while the participant holds the floor, so speech frames
// line up with won turns; the telemetry package's Markov generator is not used
// here because it does not know about the floor.
func (p *participant) frame(tick time.Time) telemetry.Frame {
	cat := telemetry.Silence
	r := p.frameRng.Float64()
	if p.speaking.Load() {
		cat = telemetry.Active
		if r < 0.05 {
			cat = telemetry.Thud
		}
		p.turnFrames.Add(1)
	} else if r < 0.10 {
		cat = telemetry.Thud
	}
	ts := tick.Add(p.offset).Truncate(time.Millisecond) // CQL timestamp precision
	return telemetry.Frame{RoomID: p.room, UserID: p.user, TS: ts, Category: cat}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func uniform(r *rand.Rand, lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(r.Int64N(int64(hi-lo)))
}

func expDuration(r *rand.Rand, mean time.Duration) time.Duration {
	d := time.Duration(r.ExpFloat64() * float64(mean))
	if d > 4*mean {
		d = 4 * mean
	}
	return d
}
