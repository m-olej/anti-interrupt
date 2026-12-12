package auditor

import "sort"

// UserKey identifies a participant within a room.
type UserKey struct {
	RoomID string `json:"room_id"`
	UserID string `json:"user_id"`
}

// CounterRow is one room_call_counters row.
type CounterRow struct {
	RoomID               string
	UserID               string
	SpeechFrames         int64
	InterruptionAttempts int64
	MutedByArbiter       int64
}

// LedgerTurn is one completed_speech_turns row.
type LedgerTurn struct {
	RoomID     string
	UserID     string
	TurnID     string // UUID text; the idempotency key
	DurationMs int
}

// FramesForDuration converts a turn duration to speech frames at freqHz. The accounting
// writer must use the same rule when it increments speech_frames_count once per turn, so
// that counter and ledger are comparable without rounding drift.
func FramesForDuration(durationMs, freqHz int) int64 {
	return int64(durationMs) * int64(freqHz) / 1000
}

// UserDrift compares one participant's counter with the ledger.
type UserDrift struct {
	RoomID        string  `json:"room_id"`
	UserID        string  `json:"user_id"`
	LedgerTurns   int64   `json:"ledger_turns"`
	ExpectedTurns *int64  `json:"expected_turns,omitempty"`
	LedgerFrames  int64   `json:"ledger_frames"`
	CounterFrames int64   `json:"counter_frames"`
	Drift         int64   `json:"drift"`       // counter - ledger; > 0 is overcount
	DriftRatio    float64 `json:"drift_ratio"` // drift / ledger frames (0 when ledger is 0)
}

// DriftReport is the A5 result.
type DriftReport struct {
	Users           []UserDrift `json:"users"` // sorted by room, user
	LedgerTurns     int64       `json:"ledger_turns"`
	DuplicateTurns  int64       `json:"duplicate_turn_rows"` // same turn_id seen twice in the input
	LedgerFrames    int64       `json:"ledger_frames"`
	CounterFrames   int64       `json:"counter_frames"`
	Drift           int64       `json:"drift"`
	DriftRatio      float64     `json:"drift_ratio"`
	OvercountUsers  int         `json:"overcount_users"`
	UndercountUsers int         `json:"undercount_users"`
	// LedgerExact is set when ExpectedTurns was given: every user's ledger turn count equals
	// the number of turns it actually completed.
	LedgerExact *bool `json:"ledger_exact,omitempty"`
}

// DriftOptions configure CheckDrift.
type DriftOptions struct {
	// FreqHz converts turn durations to frames with FramesForDuration. Required unless
	// FramesPerTurn is set.
	FreqHz int
	// FramesPerTurn overrides the conversion.
	FramesPerTurn func(LedgerTurn) int64
	// ExpectedTurns, if set, is the ground truth of completed turns per user (e.g. RELEASED
	// turns from floor_claims or the runtime's own count) used to check the ledger is exact.
	ExpectedTurns map[UserKey]int64
}

// CheckDrift compares the best-effort counters with the exact turn ledger.
//
// The oracle (PROJECT.md §10.3 A5) is: the ledger is exact, and under injected timeouts with
// blind retries the counter total is >= the ledger with the drift quantified here.
func CheckDrift(counters []CounterRow, turns []LedgerTurn, opt DriftOptions) DriftReport {
	frames := opt.FramesPerTurn
	if frames == nil {
		frames = func(t LedgerTurn) int64 { return FramesForDuration(t.DurationMs, opt.FreqHz) }
	}
	users := map[UserKey]*UserDrift{}
	get := func(k UserKey) *UserDrift {
		u := users[k]
		if u == nil {
			u = &UserDrift{RoomID: k.RoomID, UserID: k.UserID}
			users[k] = u
		}
		return u
	}

	var rep DriftReport
	seen := map[UserKey]map[string]struct{}{}
	for _, t := range turns {
		k := UserKey{t.RoomID, t.UserID}
		if seen[k] == nil {
			seen[k] = map[string]struct{}{}
		}
		if _, dup := seen[k][t.TurnID]; dup {
			rep.DuplicateTurns++
			continue
		}
		seen[k][t.TurnID] = struct{}{}
		u := get(k)
		u.LedgerTurns++
		u.LedgerFrames += frames(t)
	}
	for _, c := range counters {
		get(UserKey{c.RoomID, c.UserID}).CounterFrames += c.SpeechFrames
	}
	if opt.ExpectedTurns != nil {
		for k := range opt.ExpectedTurns {
			get(k)
		}
	}

	exact := true
	for k, u := range users {
		u.Drift = u.CounterFrames - u.LedgerFrames
		if u.LedgerFrames > 0 {
			u.DriftRatio = float64(u.Drift) / float64(u.LedgerFrames)
		}
		switch {
		case u.Drift > 0:
			rep.OvercountUsers++
		case u.Drift < 0:
			rep.UndercountUsers++
		}
		if opt.ExpectedTurns != nil {
			e := opt.ExpectedTurns[k]
			u.ExpectedTurns = &e
			if e != u.LedgerTurns {
				exact = false
			}
		}
		rep.LedgerTurns += u.LedgerTurns
		rep.LedgerFrames += u.LedgerFrames
		rep.CounterFrames += u.CounterFrames
		rep.Users = append(rep.Users, *u)
	}
	rep.Drift = rep.CounterFrames - rep.LedgerFrames
	if rep.LedgerFrames > 0 {
		rep.DriftRatio = float64(rep.Drift) / float64(rep.LedgerFrames)
	}
	if opt.ExpectedTurns != nil {
		rep.LedgerExact = &exact
	}
	sort.Slice(rep.Users, func(i, j int) bool {
		if rep.Users[i].RoomID != rep.Users[j].RoomID {
			return rep.Users[i].RoomID < rep.Users[j].RoomID
		}
		return rep.Users[i].UserID < rep.Users[j].UserID
	})
	return rep
}
