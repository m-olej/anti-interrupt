package cassandra

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"

	"anti-interrupt/internal/domain"
)

// Floor-control requests (PROJECT.md §6.2, §6.3).
//
// Every request here runs at QUORUM, is marked idempotent (each one is an upsert
// or a read keyed by natural keys), and is bounded by the OpConfig timeout through
// the context rather than a driver-level timeout. None of them uses LWT, DELETE or
// ALLOW FILTERING.

const defaultOpTimeout = 2 * time.Second

// NewOpConfig builds the per-request settings shared by the request functions.
// A zero timeout uses a 2 s default.
func NewOpConfig(session gocqlx.Session, timeout time.Duration) OpConfig {
	if timeout <= 0 {
		timeout = defaultOpTimeout
	}
	return OpConfig{session: session, timeout: timeout}
}

func (op OpConfig) query(ctx context.Context, stmt string, names []string) (*gocqlx.Queryx, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, op.timeout)
	q := op.session.ContextQuery(ctx, stmt, names)
	q.Consistency(gocql.Quorum)
	q.Idempotent(true)
	return q, cancel
}

// InsertClaim writes a claim row. Re-inserting the same claim is a no-op upsert.
func InsertClaim(ctx context.Context, op OpConfig, c domain.Claim) error {
	q, cancel := op.query(ctx, InsertClaimStmt, InsertClaimNames)
	defer cancel()
	if err := q.BindStruct(c).ExecRelease(); err != nil {
		return fmt.Errorf("insert claim: %w", err)
	}
	return nil
}

// LatestClaim returns index 0 of the room's latest turn (turn_seq DESC, then the
// in-turn order), i.e. the current winner row. ok is false for a room with no claims.
func LatestClaim(ctx context.Context, op OpConfig, roomID string) (c domain.Claim, ok bool, err error) {
	q, cancel := op.query(ctx, LatestClaimStmt, LatestClaimNames)
	defer cancel()
	err = q.Bind(roomID).GetRelease(&c)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.Claim{}, false, nil
	}
	if err != nil {
		return domain.Claim{}, false, fmt.Errorf("latest claim: %w", err)
	}
	return c, true, nil
}

// TurnClaims returns the first k claims of one turn in clustering order
// (priority_tier ASC, claim_ts ASC, user_id ASC). The order is Cassandra's; callers
// must not re-sort.
func TurnClaims(ctx context.Context, op OpConfig, roomID string, turnSeq, k int) ([]domain.Claim, error) {
	q, cancel := op.query(ctx, TurnClaimsStmt, TurnClaimsNames)
	defer cancel()
	var out []domain.Claim
	if err := q.Bind(roomID, turnSeq, k).SelectRelease(&out); err != nil {
		return nil, fmt.Errorf("turn claims: %w", err)
	}
	return out, nil
}

// SetClaimStatus overwrites claim_status on an existing claim row. It is used for
// the SPEAKING/QUEUED transitions and for release; it never deletes. Only call it
// for a row known to exist: an UPDATE on a missing key creates the row.
func SetClaimStatus(ctx context.Context, op OpConfig, c domain.Claim, status domain.ClaimStatus) error {
	c.Status = status
	q, cancel := op.query(ctx, UpdateClaimStatusStmt, UpdateClaimStatusNames)
	defer cancel()
	if err := q.BindStruct(c).ExecRelease(); err != nil {
		return fmt.Errorf("set claim status %s: %w", status, err)
	}
	return nil
}

// HeartbeatLive reports whether any unexpired heartbeat exists for the turn.
// Expiry is the table's server-side TTL, so it does not depend on client clocks.
func HeartbeatLive(ctx context.Context, op OpConfig, roomID string, turnSeq int) (bool, error) {
	q, cancel := op.query(ctx, HeartbeatLiveStmt, HeartbeatLiveNames)
	defer cancel()
	var userID string
	err := q.Bind(roomID, turnSeq).Scan(&userID)
	q.Release()
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("heartbeat lookup: %w", err)
	}
	return true, nil
}
