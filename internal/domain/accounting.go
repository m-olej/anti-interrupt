package domain

import "github.com/google/uuid"

// CompletedTurn is one completed_speech_turns row: the exact, idempotent
// ledger (PROJECT.md §4 A5). TurnID makes a retried write a no-op.
type CompletedTurn struct {
	RoomID     string
	UserID     string
	TurnID     uuid.UUID
	DurationMs int
}

// CounterDelta is one aggregated room_call_counters increment.
type CounterDelta struct {
	RoomID               string
	UserID               string
	SpeechFrames         int64
	InterruptionAttempts int64
	MutedByArbiter       int64
}

// IsZero reports whether the delta would change nothing.
func (d CounterDelta) IsZero() bool {
	return d.SpeechFrames == 0 && d.InterruptionAttempts == 0 && d.MutedByArbiter == 0
}
