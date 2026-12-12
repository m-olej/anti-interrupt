package telemetry

import (
	"hash/fnv"
	"math/rand/v2"
	"time"
)

// Profile holds the transition probabilities of the per-participant category
// Markov chain. Row i gives P(next | current=i) for next in A, S, T order.
// Rows must sum to 1; NewGenerator normalizes them defensively.
type Profile [3][3]float64

// DefaultProfile produces speech bursts separated by silence with occasional
// thuds. At 100 Hz the mean active burst is ~0.5 s and the mean silence ~2 s.
var DefaultProfile = Profile{
	{0.98, 0.019, 0.001},  // from A
	{0.005, 0.993, 0.002}, // from S
	{0.01, 0.6, 0.39},     // from T
}

var categoryIndex = map[Category]int{Active: 0, Silence: 1, Thud: 2}
var indexCategory = [3]Category{Active, Silence, Thud}

// Generator emits frames for one participant. It is deterministic for a given
// (seed, room, user) and owns its RNG, so it must not be shared between
// goroutines without external synchronization.
type Generator struct {
	room, user string
	rng        *rand.Rand
	profile    Profile
	state      int
	last       time.Time
}

// ParticipantSeed derives a per-participant RNG stream from the run seed and
// identity; no global RNG is shared (US-010).
func ParticipantSeed(runSeed int64, room, user string) (uint64, uint64) {
	h := fnv.New64a()
	h.Write([]byte(room))
	h.Write([]byte{0})
	h.Write([]byte(user))
	return uint64(runSeed), h.Sum64()
}

// NewGenerator creates a generator starting in Silence.
func NewGenerator(runSeed int64, room, user string, p Profile) *Generator {
	for i := range p {
		sum := p[i][0] + p[i][1] + p[i][2]
		if sum <= 0 {
			p[i] = [3]float64{0, 1, 0}
			continue
		}
		for j := range p[i] {
			p[i][j] /= sum
		}
	}
	s1, s2 := ParticipantSeed(runSeed, room, user)
	return &Generator{
		room:    room,
		user:    user,
		rng:     rand.New(rand.NewPCG(s1, s2)),
		profile: p,
		state:   categoryIndex[Silence],
	}
}

// RoomID returns the participant's room.
func (g *Generator) RoomID() string { return g.room }

// UserID returns the participant's user id.
func (g *Generator) UserID() string { return g.user }

// Next advances the chain and returns a frame stamped with now, truncated to
// the millisecond precision of CQL timestamp. Timestamps are strictly
// increasing per participant: if now does not advance past the previous frame
// (coarse clock, burst of ticks), the frame is placed 1 ms after it. Without
// this, two frames of one user in the same millisecond would share a primary
// key and one would be silently overwritten.
func (g *Generator) Next(now time.Time) Frame {
	ts := now.Truncate(time.Millisecond)
	if !g.last.IsZero() && !ts.After(g.last) {
		ts = g.last.Add(time.Millisecond)
	}
	g.last = ts

	r := g.rng.Float64()
	row := g.profile[g.state]
	switch {
	case r < row[0]:
		g.state = 0
	case r < row[0]+row[1]:
		g.state = 1
	default:
		g.state = 2
	}
	return Frame{RoomID: g.room, UserID: g.user, TS: ts, Category: indexCategory[g.state]}
}
