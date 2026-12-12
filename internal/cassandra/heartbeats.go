package cassandra

import (
	"context"
	"errors"
	"time"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/qb"
)

// floor_heartbeats requests (A3: liveness without DELETE). The statements live
// in statements.go with the other floor-control CQL (HeartbeatInsertStmt,
// HeartbeatLiveStmt).

// HeartbeatStore implements arbiter.HeartbeatStore on Cassandra.
type HeartbeatStore struct {
	Session gocqlx.Session
	// WriteCL and ReadCL default to QUORUM, matching the claim protocol so a
	// reader that sees no heartbeat at QUORUM is not fooled by one replica.
	WriteCL gocql.Consistency
	ReadCL  gocql.Consistency
}

// NewHeartbeatStore returns a store with QUORUM reads and writes.
func NewHeartbeatStore(s gocqlx.Session) *HeartbeatStore {
	return &HeartbeatStore{Session: s, WriteCL: gocql.Quorum, ReadCL: gocql.Quorum}
}

// WriteHeartbeat upserts the heartbeat row with a server-side TTL. The write is
// an idempotent upsert, so the driver may retry it safely. Timeouts come from
// ctx, not from query-level settings.
func (s *HeartbeatStore) WriteHeartbeat(ctx context.Context, roomID string, turnSeq int, userID string, seenAt time.Time, ttl time.Duration) error {
	ttlSec := int64(ttl / time.Second)
	if ttlSec <= 0 || ttl%time.Second != 0 {
		return errors.New("cassandra: heartbeat TTL must be a positive whole number of seconds")
	}
	q := s.Session.ContextQuery(ctx, HeartbeatInsertStmt, HeartbeatInsertNames).
		BindMap(qb.M{
			"room_id":  roomID,
			"turn_seq": turnSeq,
			"user_id":  userID,
			"seen_at":  seenAt,
			"_ttl":     ttlSec,
		})
	q.Idempotent(true).Consistency(s.WriteCL)
	return q.ExecRelease()
}

// TurnHasLiveHeartbeat reports whether any heartbeat row exists for the turn.
// Single partition, clustering-prefix slice, LIMIT 1: no ALLOW FILTERING.
func (s *HeartbeatStore) TurnHasLiveHeartbeat(ctx context.Context, roomID string, turnSeq int) (bool, error) {
	var userID string
	q := s.Session.ContextQuery(ctx, HeartbeatLiveStmt, HeartbeatLiveNames).
		BindMap(qb.M{"room_id": roomID, "turn_seq": turnSeq})
	q.Idempotent(true).Consistency(s.ReadCL)
	err := q.GetRelease(&userID)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
