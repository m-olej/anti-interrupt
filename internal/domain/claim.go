// Package domain holds plain data types shared by the runtime, the arbiter and
// the storage layer. It must not import anything from this module.
package domain

// ClaimStatus is the lifecycle state recorded in floor_claims.claim_status.
type ClaimStatus string

const (
	ClaimClaiming ClaimStatus = "CLAIMING"
	ClaimSpeaking ClaimStatus = "SPEAKING"
	ClaimQueued   ClaimStatus = "QUEUED"
	ClaimReleased ClaimStatus = "RELEASED"
)

// Priority tiers (PROJECT.md §6.4). Lower wins.
const (
	TierModerator    = 1
	TierHighFairness = 2
	TierStandard     = 3
)

// Claim is one contender's row for a turn (PROJECT.md §5.2, floor_claims).
//
// The primary key is (room_id, turn_seq, priority_tier, claim_ts, user_id) and the
// clustering order is turn_seq DESC, priority_tier ASC, claim_ts ASC, user_id ASC,
// so within one turn Cassandra already returns claims in winner-first order.
type Claim struct {
	RoomID       string      `db:"room_id"`
	TurnSeq      int         `db:"turn_seq"`
	PriorityTier int         `db:"priority_tier"`
	ClaimTS      int64       `db:"claim_ts"` // client microseconds since epoch; may be skewed
	UserID       string      `db:"user_id"`
	Status       ClaimStatus `db:"claim_status"`
}

// SameKey reports whether two claims address the same floor_claims row.
func (c Claim) SameKey(o Claim) bool {
	return c.RoomID == o.RoomID && c.TurnSeq == o.TurnSeq &&
		c.PriorityTier == o.PriorityTier && c.ClaimTS == o.ClaimTS && c.UserID == o.UserID
}

// Less is the canonical in-turn ordering: tier ASC, claim_ts ASC, user_id ASC.
// Production code relies on Cassandra's clustering order and never re-sorts;
// this exists for fakes and test oracles.
func (c Claim) Less(o Claim) bool {
	if c.PriorityTier != o.PriorityTier {
		return c.PriorityTier < o.PriorityTier
	}
	if c.ClaimTS != o.ClaimTS {
		return c.ClaimTS < o.ClaimTS
	}
	return c.UserID < o.UserID
}
