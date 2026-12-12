package arbiter

import "anti-interrupt/internal/domain"

// Tier is the deterministic priority rule (PROJECT.md §6.4): the moderator is
// tier 1; a participant whose exact (ledger) speaking time is below the room
// mean is tier 2; everyone else is tier 3. It is pure so it can be tested in
// isolation and replayed from a recorded ledger.
func Tier(isModerator bool, speakingMs, roomMeanMs int64) int {
	switch {
	case isModerator:
		return domain.TierModerator
	case speakingMs < roomMeanMs:
		return domain.TierHighFairness
	default:
		return domain.TierStandard
	}
}
