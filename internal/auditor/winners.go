package auditor

import "sort"

// Claim statuses (floor_claims.claim_status).
const (
	StatusClaiming = "CLAIMING"
	StatusSpeaking = "SPEAKING"
	StatusQueued   = "QUEUED"
	StatusReleased = "RELEASED"
)

// Claim is one floor_claims row.
type Claim struct {
	RoomID       string
	TurnSeq      int
	PriorityTier int
	ClaimTS      int64 // client microseconds
	UserID       string
	Status       string
}

// ClaimLess is the floor order within a turn: tier, then claim_ts, then user_id ascending
// (PROJECT.md §6.4). Index 0 of a turn under this order is the winner.
func ClaimLess(a, b Claim) bool {
	if a.PriorityTier != b.PriorityTier {
		return a.PriorityTier < b.PriorityTier
	}
	if a.ClaimTS != b.ClaimTS {
		return a.ClaimTS < b.ClaimTS
	}
	return a.UserID < b.UserID
}

// Turn violation kinds.
const (
	ViolationMultipleWinners = "multiple_winners"
	ViolationWrongWinner     = "wrong_winner"   // the winner is not index 0
	ViolationLoserMismatch   = "loser_mismatch" // queued+abandoned != contenders-1
)

// TurnOutcome describes one turn.
type TurnOutcome struct {
	RoomID         string   `json:"room_id"`
	TurnSeq        int      `json:"turn_seq"`
	Contenders     int      `json:"contenders"` // distinct users
	ExpectedWinner string   `json:"expected_winner"`
	Winners        []string `json:"winners"` // index 0 if SPEAKING/RELEASED, plus any other SPEAKING user
	Queued         int      `json:"queued"`
	// Abandoned counts users whose own row is RELEASED below index 0: contenders that gave up
	// during the window (e.g. canceled) and marked their claim released. They are losers.
	Abandoned  int      `json:"abandoned"`
	Undecided  int      `json:"undecided"` // still CLAIMING
	Violations []string `json:"violations,omitempty"`
}

// WinnerReport is the A2 oracle result.
type WinnerReport struct {
	Turns           int `json:"turns"`
	ContestedTurns  int `json:"contested_turns"` // more than one contender
	MultipleWinners int `json:"multiple_winners"`
	WrongWinner     int `json:"wrong_winner"`
	NoWinner        int `json:"no_winner"` // e.g. the winner died before SPEAKING (stale turn)
	LoserMismatch   int `json:"loser_mismatch"`
	// ContendersHistogram maps the number of contenders to the number of turns.
	ContendersHistogram map[int]int `json:"contenders_histogram"`
	// Violations lists turns with any violation, sorted by room and turn, capped at
	// MaxViolationDetails; ViolatingTurns is the full count.
	ViolatingTurns int           `json:"violating_turns"`
	Violations     []TurnOutcome `json:"violations,omitempty"`
}

// MaxViolationDetails caps the per-item detail kept in oracle reports.
const MaxViolationDetails = 100

// OK is the oracle: no turn has more than one winner and every winner is index 0.
func (r WinnerReport) OK() bool { return r.MultipleWinners == 0 && r.WrongWinner == 0 }

type turnKey struct {
	room string
	seq  int
}

// CheckWinners checks exactly one winner (index 0) per turn and contenders-1 losers.
func CheckWinners(claims []Claim) WinnerReport {
	byTurn := map[turnKey][]Claim{}
	for _, c := range claims {
		k := turnKey{c.RoomID, c.TurnSeq}
		byTurn[k] = append(byTurn[k], c)
	}
	keys := make([]turnKey, 0, len(byTurn))
	for k := range byTurn {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].room != keys[j].room {
			return keys[i].room < keys[j].room
		}
		return keys[i].seq < keys[j].seq
	})

	rep := WinnerReport{ContendersHistogram: map[int]int{}}
	for _, k := range keys {
		o := checkTurn(k, byTurn[k])
		rep.Turns++
		rep.ContendersHistogram[o.Contenders]++
		if o.Contenders > 1 {
			rep.ContestedTurns++
		}
		if len(o.Winners) == 0 {
			rep.NoWinner++
		}
		for _, v := range o.Violations {
			switch v {
			case ViolationMultipleWinners:
				rep.MultipleWinners++
			case ViolationWrongWinner:
				rep.WrongWinner++
			case ViolationLoserMismatch:
				rep.LoserMismatch++
			}
		}
		if len(o.Violations) > 0 {
			rep.ViolatingTurns++
			if len(rep.Violations) < MaxViolationDetails {
				rep.Violations = append(rep.Violations, o)
			}
		}
	}
	return rep
}

func checkTurn(k turnKey, cs []Claim) TurnOutcome {
	sort.Slice(cs, func(i, j int) bool { return ClaimLess(cs[i], cs[j]) })
	o := TurnOutcome{RoomID: k.room, TurnSeq: k.seq, ExpectedWinner: cs[0].UserID}

	// A user may hold several rows for one turn (re-insert after a timeout); any winning row
	// makes it a winner. Limit: a second winner that has already released looks exactly like
	// an abandoned claim, so after the fact this oracle only catches double winners while at
	// least one of the extra winners is still SPEAKING. The runtime's in-process oracle sees
	// every win as it happens. SPEAKING anywhere is a winning row. RELEASED is one only at index 0:
	// the winner releases its own row when it finishes, while a contender that gives up during
	// the stabilization window also writes RELEASED on its own (losing) row.
	users := map[string]struct{}{}
	winners := map[string]struct{}{}
	queued := map[string]struct{}{}
	abandoned := map[string]struct{}{}
	for i, c := range cs {
		users[c.UserID] = struct{}{}
		switch {
		case c.Status == StatusSpeaking, c.Status == StatusReleased && i == 0:
			winners[c.UserID] = struct{}{}
		case c.Status == StatusReleased:
			abandoned[c.UserID] = struct{}{}
		case c.Status == StatusQueued:
			queued[c.UserID] = struct{}{}
		}
	}
	for u := range winners {
		o.Winners = append(o.Winners, u)
		delete(queued, u)
		delete(abandoned, u)
	}
	for u := range abandoned {
		delete(queued, u)
	}
	sort.Strings(o.Winners)
	o.Contenders = len(users)
	o.Queued = len(queued)
	o.Abandoned = len(abandoned)
	o.Undecided = o.Contenders - len(winners) - o.Queued - o.Abandoned

	if len(o.Winners) > 1 {
		o.Violations = append(o.Violations, ViolationMultipleWinners)
	}
	if len(o.Winners) >= 1 {
		if _, ok := winners[o.ExpectedWinner]; !ok {
			o.Violations = append(o.Violations, ViolationWrongWinner)
		}
		if len(o.Winners) == 1 && o.Queued+o.Abandoned != o.Contenders-1 {
			o.Violations = append(o.Violations, ViolationLoserMismatch)
		}
	}
	return o
}
