package runtime

import (
	"context"
	"time"

	"anti-interrupt/internal/arbiter"
	"anti-interrupt/internal/domain"
)

// timedFloorStore measures the two quorum round trips of a claim (the insert
// and the read-back) without the arbiter having to know about metrics.
type timedFloorStore struct {
	arbiter.Store
	s *floorStats
}

func (t timedFloorStore) InsertClaim(ctx context.Context, c domain.Claim) error {
	defer t.s.ClaimWrite.Since(time.Now())
	return t.Store.InsertClaim(ctx, c)
}

func (t timedFloorStore) TopClaims(ctx context.Context, roomID string, turnSeq, k int) ([]domain.Claim, error) {
	defer t.s.VerifyRead.Since(time.Now())
	return t.Store.TopClaims(ctx, roomID, turnSeq, k)
}

// timedHeartbeatStore measures heartbeat writes.
type timedHeartbeatStore struct {
	arbiter.HeartbeatStore
	s *floorStats
}

func (t timedHeartbeatStore) WriteHeartbeat(ctx context.Context, roomID string, turnSeq int, userID string, seenAt time.Time, ttl time.Duration) error {
	defer t.s.HeartbeatWrite.Since(time.Now())
	return t.HeartbeatStore.WriteHeartbeat(ctx, roomID, turnSeq, userID, seenAt, ttl)
}
