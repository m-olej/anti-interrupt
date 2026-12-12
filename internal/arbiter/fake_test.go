package arbiter

import (
	"context"
	"sort"
	"sync"
	"time"

	"anti-interrupt/internal/domain"
)

// fakeStore is a linearizable in-memory stand-in for floor_claims/floor_heartbeats.
// It sorts like Cassandra's clustering order so the arbiter itself never sorts.
type fakeStore struct {
	mu         sync.Mutex
	claims     map[string][]domain.Claim // room -> rows
	heartbeats map[string]map[int]bool   // room -> turn -> live
	inserts    int

	// hooks (optional)
	insertErr func(c domain.Claim, attempt int) (apply bool, err error)
	topErr    func() error
	onInsert  func(c domain.Claim)
}

func newFakeStore() *fakeStore {
	return &fakeStore{claims: map[string][]domain.Claim{}, heartbeats: map[string]map[int]bool{}}
}

func (f *fakeStore) upsert(c domain.Claim) {
	rows := f.claims[c.RoomID]
	for i := range rows {
		if rows[i].SameKey(c) {
			rows[i].Status = c.Status
			return
		}
	}
	f.claims[c.RoomID] = append(rows, c)
}

// ordered returns rows in clustering order: turn_seq DESC, then Claim.Less.
func (f *fakeStore) ordered(room string) []domain.Claim {
	rows := append([]domain.Claim(nil), f.claims[room]...)
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TurnSeq != rows[j].TurnSeq {
			return rows[i].TurnSeq > rows[j].TurnSeq
		}
		return rows[i].Less(rows[j])
	})
	return rows
}

func (f *fakeStore) LatestTurn(_ context.Context, room string) (TurnState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rows := f.ordered(room)
	if len(rows) == 0 {
		return TurnState{}, nil
	}
	head := rows[0]
	return TurnState{Exists: true, Head: head, HeartbeatLive: f.heartbeats[room][head.TurnSeq]}, nil
}

func (f *fakeStore) InsertClaim(_ context.Context, c domain.Claim) error {
	f.mu.Lock()
	f.inserts++
	attempt := f.inserts
	apply, err := true, error(nil)
	if f.insertErr != nil {
		apply, err = f.insertErr(c, attempt)
	}
	if apply {
		f.upsert(c)
	}
	hook := f.onInsert
	f.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	return err
}

func (f *fakeStore) TopClaims(_ context.Context, room string, turn, k int) ([]domain.Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.topErr != nil {
		if err := f.topErr(); err != nil {
			return nil, err
		}
	}
	var out []domain.Claim
	for _, c := range f.ordered(room) {
		if c.TurnSeq == turn && len(out) < k {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *fakeStore) SetClaimStatus(_ context.Context, c domain.Claim, s domain.ClaimStatus) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c.Status = s
	f.upsert(c)
	return nil
}

func (f *fakeStore) setHeartbeat(room string, turn int, live bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.heartbeats[room] == nil {
		f.heartbeats[room] = map[int]bool{}
	}
	f.heartbeats[room][turn] = live
}

func (f *fakeStore) status(room string, user string, turn int) domain.ClaimStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.claims[room] {
		if c.UserID == user && c.TurnSeq == turn {
			return c.Status
		}
	}
	return ""
}

type fixedClock struct {
	mu sync.Mutex
	t  int64 // micros
}

func (c *fixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.UnixMicro(c.t)
}

func (c *fixedClock) set(micros int64) { c.mu.Lock(); c.t = micros; c.mu.Unlock() }
