package cassandra

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gocql/gocql"

	"anti-interrupt/internal/domain"
)

// Retry policies for the A5 tracks (PROJECT.md §7.5). The driver retries any
// query whose policy allows it, idempotent or not, so the policy is per query.
var (
	// The completed-turn ledger is keyed by UUID: retry aggressively.
	ledgerRetry gocql.RetryPolicy = &gocql.ExponentialBackoffRetryPolicy{NumRetries: 6, Min: 10 * time.Millisecond, Max: 500 * time.Millisecond}
	// Counters are not idempotent: never retry.
	counterNoRetry gocql.RetryPolicy = &gocql.SimpleRetryPolicy{NumRetries: 0}
)

// AccountingStore implements accounting.Store: the exact ledger at QUORUM and
// the best-effort counters at ONE. Deadlines come from the caller's context.
type AccountingStore struct {
	Session *gocql.Session
}

// NewAccountingStore wraps a session.
func NewAccountingStore(s *gocql.Session) *AccountingStore { return &AccountingStore{Session: s} }

// WriteCompletedTurn writes one ledger row; safe to retry.
func (s *AccountingStore) WriteCompletedTurn(ctx context.Context, t domain.CompletedTurn) error {
	if s.Session == nil {
		return errors.New("cassandra: nil session")
	}
	return s.Session.Query(InsertCompletedTurnCQL, t.RoomID, t.UserID, gocql.UUID(t.TurnID), t.DurationMs).
		WithContext(ctx).Consistency(gocql.Quorum).Idempotent(true).RetryPolicy(ledgerRetry).Exec()
}

// AddCounters applies one counter delta exactly once from the client's point of
// view: a failure is reported, never retried.
func (s *AccountingStore) AddCounters(ctx context.Context, d domain.CounterDelta) error {
	if s.Session == nil {
		return errors.New("cassandra: nil session")
	}
	return s.Session.Query(AddCountersCQL, d.SpeechFrames, d.InterruptionAttempts, d.MutedByArbiter, d.RoomID, d.UserID).
		WithContext(ctx).Consistency(gocql.One).Idempotent(false).RetryPolicy(counterNoRetry).Exec()
}

// HealthCheck verifies the cluster answers a trivial query and returns the
// release version of the node that answered.
func HealthCheck(ctx context.Context, s *gocql.Session) (string, error) {
	var version string
	if err := s.Query(HealthCheckCQL).WithContext(ctx).Consistency(gocql.One).Scan(&version); err != nil {
		return "", fmt.Errorf("cassandra health check: %w", err)
	}
	return version, nil
}
