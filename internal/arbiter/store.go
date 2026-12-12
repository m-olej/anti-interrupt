package arbiter

import (
	"context"
	"time"

	"github.com/scylladb/gocqlx/v3"

	"anti-interrupt/internal/cassandra"
	"anti-interrupt/internal/domain"
)

// TurnState is what a contender needs to know about the room's latest turn to
// decide which turn is open.
type TurnState struct {
	Exists        bool         // false for a room with no claims yet
	Head          domain.Claim // index 0 of the latest turn (its winner row)
	HeartbeatLive bool         // a live heartbeat exists for Head.TurnSeq
}

// Store is the narrow storage surface the claim state machine needs.
// Implementations must return TopClaims in Cassandra clustering order.
type Store interface {
	LatestTurn(ctx context.Context, roomID string) (TurnState, error)
	InsertClaim(ctx context.Context, c domain.Claim) error
	TopClaims(ctx context.Context, roomID string, turnSeq, k int) ([]domain.Claim, error)
	SetClaimStatus(ctx context.Context, c domain.Claim, status domain.ClaimStatus) error
}

// CassandraStore implements Store on the floor_claims and floor_heartbeats tables.
type CassandraStore struct {
	op cassandra.OpConfig
}

// NewCassandraStore wraps a session. timeout bounds each request (0 = 2 s).
func NewCassandraStore(session gocqlx.Session, timeout time.Duration) *CassandraStore {
	return &CassandraStore{op: cassandra.NewOpConfig(session, timeout)}
}

func (s *CassandraStore) LatestTurn(ctx context.Context, roomID string) (TurnState, error) {
	head, ok, err := cassandra.LatestClaim(ctx, s.op, roomID)
	if err != nil || !ok {
		return TurnState{}, err
	}
	// A released turn is open whatever its heartbeat says; skip the second read.
	if head.Status == domain.ClaimReleased {
		return TurnState{Exists: true, Head: head}, nil
	}
	live, err := cassandra.HeartbeatLive(ctx, s.op, roomID, head.TurnSeq)
	if err != nil {
		return TurnState{}, err
	}
	return TurnState{Exists: true, Head: head, HeartbeatLive: live}, nil
}

func (s *CassandraStore) InsertClaim(ctx context.Context, c domain.Claim) error {
	return cassandra.InsertClaim(ctx, s.op, c)
}

func (s *CassandraStore) TopClaims(ctx context.Context, roomID string, turnSeq, k int) ([]domain.Claim, error) {
	return cassandra.TurnClaims(ctx, s.op, roomID, turnSeq, k)
}

func (s *CassandraStore) SetClaimStatus(ctx context.Context, c domain.Claim, status domain.ClaimStatus) error {
	return cassandra.SetClaimStatus(ctx, s.op, c, status)
}
