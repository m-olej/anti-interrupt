// Package memstore is an in-memory stand-in for Cassandra used by tests. It
// honors the parts of Cassandra semantics the runtime relies on: floor_claims
// clustering order, upserts by primary key, and heartbeat TTL.
package memstore

import (
	"context"
	"sort"
	"sync"
	"time"

	"anti-interrupt/internal/arbiter"
	"anti-interrupt/internal/domain"
	"anti-interrupt/internal/telemetry"
)

type claimKey struct {
	room string
	turn int
	tier int
	ts   int64
	user string
}

func keyOf(c domain.Claim) claimKey {
	return claimKey{c.RoomID, c.TurnSeq, c.PriorityTier, c.ClaimTS, c.UserID}
}

type hbKey struct {
	room string
	turn int
	user string
}

type frameKey struct {
	ts   time.Time
	user string
}

// Store implements telemetry.Store, arbiter.Store, arbiter.HeartbeatStore and
// accounting.Store.
type Store struct {
	// Latency, if set, is slept (honoring ctx) before every operation.
	Latency time.Duration

	mu         sync.Mutex
	frames     map[telemetry.PartitionKey]map[frameKey]telemetry.Frame
	claims     map[claimKey]domain.Claim
	heartbeats map[hbKey]time.Time // expiry
	turns      map[[16]byte]domain.CompletedTurn
	counters   map[[2]string]domain.CounterDelta
}

var (
	_ telemetry.Store        = (*Store)(nil)
	_ arbiter.Store          = (*Store)(nil)
	_ arbiter.HeartbeatStore = (*Store)(nil)
)

func New() *Store {
	return &Store{
		frames:     make(map[telemetry.PartitionKey]map[frameKey]telemetry.Frame),
		claims:     make(map[claimKey]domain.Claim),
		heartbeats: make(map[hbKey]time.Time),
		turns:      make(map[[16]byte]domain.CompletedTurn),
		counters:   make(map[[2]string]domain.CounterDelta),
	}
}

func (s *Store) wait(ctx context.Context) error {
	if s.Latency <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(s.Latency)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// ---- telemetry.Store ----

func (s *Store) WriteFrames(ctx context.Context, fs []telemetry.Frame) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range fs {
		pk := f.Partition()
		p := s.frames[pk]
		if p == nil {
			p = make(map[frameKey]telemetry.Frame)
			s.frames[pk] = p
		}
		p[frameKey{f.TS.UTC().Truncate(time.Millisecond), f.UserID}] = f
	}
	return nil
}

// FrameCount returns the number of distinct telemetry rows.
func (s *Store) FrameCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, p := range s.frames {
		n += len(p)
	}
	return n
}

// ---- arbiter.Store ----

// sorted returns the room's claims (of one turn when turn >= 0) in
// floor_claims clustering order: turn_seq DESC, then the in-turn order.
func (s *Store) sorted(room string, turn int) []domain.Claim {
	var out []domain.Claim
	for k, c := range s.claims {
		if k.room == room && (turn < 0 || k.turn == turn) {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].TurnSeq != out[j].TurnSeq {
			return out[i].TurnSeq > out[j].TurnSeq
		}
		return out[i].Less(out[j])
	})
	return out
}

func (s *Store) LatestTurn(ctx context.Context, room string) (arbiter.TurnState, error) {
	if err := s.wait(ctx); err != nil {
		return arbiter.TurnState{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := s.sorted(room, -1)
	if len(rows) == 0 {
		return arbiter.TurnState{}, nil
	}
	head := rows[0]
	st := arbiter.TurnState{Exists: true, Head: head}
	if head.Status != domain.ClaimReleased {
		st.HeartbeatLive = s.liveLocked(room, head.TurnSeq)
	}
	return st, nil
}

func (s *Store) InsertClaim(ctx context.Context, c domain.Claim) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims[keyOf(c)] = c
	return nil
}

func (s *Store) TopClaims(ctx context.Context, room string, turn, k int) ([]domain.Claim, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sorted(room, turn)
	if len(out) > k {
		out = out[:k]
	}
	return out, nil
}

// SetClaimStatus upserts the status, like a CQL UPDATE (which creates a missing row).
func (s *Store) SetClaimStatus(ctx context.Context, c domain.Claim, status domain.ClaimStatus) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c.Status = status
	s.claims[keyOf(c)] = c
	return nil
}

// ---- arbiter.HeartbeatStore ----

func (s *Store) WriteHeartbeat(ctx context.Context, room string, turn int, user string, _ time.Time, ttl time.Duration) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heartbeats[hbKey{room, turn, user}] = time.Now().Add(ttl)
	return nil
}

func (s *Store) TurnHasLiveHeartbeat(ctx context.Context, room string, turn int) (bool, error) {
	if err := s.wait(ctx); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.liveLocked(room, turn), nil
}

func (s *Store) liveLocked(room string, turn int) bool {
	now := time.Now()
	for k, exp := range s.heartbeats {
		if k.room == room && k.turn == turn && exp.After(now) {
			return true
		}
	}
	return false
}

// ---- accounting.Store ----

func (s *Store) WriteCompletedTurn(ctx context.Context, t domain.CompletedTurn) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.turns[t.TurnID] = t
	return nil
}

func (s *Store) AddCounters(ctx context.Context, d domain.CounterDelta) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k := [2]string{d.RoomID, d.UserID}
	cur := s.counters[k]
	cur.RoomID, cur.UserID = d.RoomID, d.UserID
	cur.SpeechFrames += d.SpeechFrames
	cur.InterruptionAttempts += d.InterruptionAttempts
	cur.MutedByArbiter += d.MutedByArbiter
	s.counters[k] = cur
	return nil
}

// ---- inspection for tests ----

// Winners returns, per room and turn, the users that hold or held the turn:
// index 0 when it is SPEAKING or RELEASED, plus any other row still SPEAKING.
// More than one entry for a turn is a correctness bug. (A RELEASED row below
// index 0 is a contender that gave up, e.g. canceled during the window.)
func (s *Store) Winners() map[string]map[int][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	byTurn := make(map[string]map[int][]domain.Claim)
	for _, c := range s.claims {
		if byTurn[c.RoomID] == nil {
			byTurn[c.RoomID] = make(map[int][]domain.Claim)
		}
		byTurn[c.RoomID][c.TurnSeq] = append(byTurn[c.RoomID][c.TurnSeq], c)
	}
	out := make(map[string]map[int][]string)
	for room, turns := range byTurn {
		for turn, rows := range turns {
			sort.Slice(rows, func(i, j int) bool { return rows[i].Less(rows[j]) })
			for i, c := range rows {
				if c.Status == domain.ClaimSpeaking || (i == 0 && c.Status == domain.ClaimReleased) {
					if out[room] == nil {
						out[room] = make(map[int][]string)
					}
					out[room][turn] = append(out[room][turn], c.UserID)
				}
			}
		}
	}
	return out
}

// LedgerRows returns the number of completed_speech_turns rows.
func (s *Store) LedgerRows() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.turns)
}
