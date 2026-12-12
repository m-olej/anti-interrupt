package auditor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gocql/gocql"
)

// Single-partition reads for the A2/A4/A5 oracles. Every query names its partition key; none
// uses ALLOW FILTERING or writes anything.
const (
	roomClaimsCQL = `SELECT room_id, turn_seq, priority_tier, claim_ts, user_id, claim_status
FROM floor_claims WHERE room_id = ?`
	roomCountersCQL = `SELECT room_id, user_id, speech_frames_count, interruption_attempts, muted_by_arbiter_count
FROM room_call_counters WHERE room_id = ?`
	userLedgerCQL = `SELECT room_id, user_id, turn_id, duration_ms
FROM completed_speech_turns WHERE room_id = ? AND user_id = ?`
	correctedStateCQL = `SELECT room_id, speaker_state_json FROM room_active_state WHERE room_id = ?`
	naiveStateCQL     = `SELECT room_id, speaker_id, noise_threshold_db, inverse_gain_db
FROM room_active_state_naive WHERE room_id = ?`
)

// CassandraReader reads the oracle inputs of one run, room by room.
type CassandraReader struct {
	Session     *gocql.Session
	Consistency gocql.Consistency // default QUORUM
	Timeout     time.Duration     // per query; default 5 s
}

func (c *CassandraReader) query(ctx context.Context, stmt string, args ...any) (*gocql.Iter, context.CancelFunc) {
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	cl := c.Consistency
	if cl == 0 { // gocql.Any is 0 and never valid for reads
		cl = gocql.Quorum
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	return c.Session.Query(stmt, args...).WithContext(ctx).Consistency(cl).Idempotent(true).Iter(), cancel
}

// Claims returns every floor_claims row of the rooms.
func (c *CassandraReader) Claims(ctx context.Context, rooms []string) ([]Claim, error) {
	var out []Claim
	for _, room := range rooms {
		iter, cancel := c.query(ctx, roomClaimsCQL, room)
		var cl Claim
		for iter.Scan(&cl.RoomID, &cl.TurnSeq, &cl.PriorityTier, &cl.ClaimTS, &cl.UserID, &cl.Status) {
			out = append(out, cl)
		}
		err := iter.Close()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("floor_claims %s: %w", room, err)
		}
	}
	return out, nil
}

// Counters returns every room_call_counters row of the rooms.
func (c *CassandraReader) Counters(ctx context.Context, rooms []string) ([]CounterRow, error) {
	var out []CounterRow
	for _, room := range rooms {
		iter, cancel := c.query(ctx, roomCountersCQL, room)
		var r CounterRow
		for iter.Scan(&r.RoomID, &r.UserID, &r.SpeechFrames, &r.InterruptionAttempts, &r.MutedByArbiter) {
			out = append(out, r)
		}
		err := iter.Close()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("room_call_counters %s: %w", room, err)
		}
	}
	return out, nil
}

// Ledger returns the completed_speech_turns rows of the given users.
func (c *CassandraReader) Ledger(ctx context.Context, users []UserKey) ([]LedgerTurn, error) {
	var out []LedgerTurn
	for _, u := range users {
		iter, cancel := c.query(ctx, userLedgerCQL, u.RoomID, u.UserID)
		var (
			t  LedgerTurn
			id gocql.UUID
		)
		for iter.Scan(&t.RoomID, &t.UserID, &id, &t.DurationMs) {
			t.TurnID = id.String()
			out = append(out, t)
		}
		err := iter.Close()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("completed_speech_turns %s/%s: %w", u.RoomID, u.UserID, err)
		}
	}
	return out, nil
}

// ActiveState returns the A4 rows of the rooms from both tables. Rooms without a row are
// skipped. A missing table (schema older than migration 008) is reported as an error.
func (c *CassandraReader) ActiveState(ctx context.Context, rooms []string) ([]NaiveStateRow, []CorrectedStateRow, error) {
	var (
		naive     []NaiveStateRow
		corrected []CorrectedStateRow
	)
	for _, room := range rooms {
		iter, cancel := c.query(ctx, correctedStateCQL, room)
		var r CorrectedStateRow
		for iter.Scan(&r.RoomID, &r.SpeakerStateJSON) {
			corrected = append(corrected, r)
		}
		err := iter.Close()
		cancel()
		if err != nil {
			return nil, nil, fmt.Errorf("room_active_state %s: %w", room, err)
		}

		iter, cancel = c.query(ctx, naiveStateCQL, room)
		var n NaiveStateRow
		for iter.Scan(&n.RoomID, &n.State.SpeakerID, &n.State.NoiseThresholdDB, &n.State.InverseGainDB) {
			naive = append(naive, n)
		}
		err = iter.Close()
		cancel()
		if err != nil {
			return nil, nil, fmt.Errorf("room_active_state_naive %s: %w", room, err)
		}
	}
	return naive, corrected, nil
}

// ErrNoRooms means the run summary named no rooms to audit.
var ErrNoRooms = errors.New("auditor: no rooms to audit")
