package auditor

import (
	"encoding/json"
	"math"
	"sort"
)

// SpeakerState is the coupled active-speaker state (A4). The invariant is
// NoiseThresholdDB + InverseGainDB == 0. It is also the JSON shape of
// room_active_state.speaker_state_json.
type SpeakerState struct {
	SpeakerID        string  `json:"speaker_id"`
	NoiseThresholdDB float64 `json:"noise_threshold_db"`
	InverseGainDB    float64 `json:"inverse_gain_db"`
}

// NaiveStateRow is one room_active_state_naive row: the three fields in separate cells.
type NaiveStateRow struct {
	RoomID string
	State  SpeakerState
}

// CorrectedStateRow is one room_active_state row: the state in one JSON cell.
type CorrectedStateRow struct {
	RoomID           string
	SpeakerStateJSON string
}

// Torn-row violation kinds.
const (
	TornInvariant   = "invariant"    // |noise + inverse| > epsilon
	TornMixedWriter = "mixed_writer" // values do not match what speaker_id wrote
	TornInvalidJSON = "invalid_json"
	TornMissing     = "missing_speaker"
)

// DefaultTornEpsilon tolerates float rounding in noise + inverse.
const DefaultTornEpsilon = 1e-9

// TornViolation is one bad row.
type TornViolation struct {
	RoomID string       `json:"room_id"`
	Kind   string       `json:"kind"`
	State  SpeakerState `json:"state"`
}

// TornReport is the A4 result for one table.
type TornReport struct {
	Rows          int             `json:"rows"`
	ViolatingRows int             `json:"violating_rows"`
	ByKind        map[string]int  `json:"by_kind"`
	Rate          float64         `json:"rate"`
	Violations    []TornViolation `json:"violations,omitempty"` // capped at MaxViolationDetails
}

// TornOptions configure the torn-row checks.
type TornOptions struct {
	// Epsilon for the invariant; default DefaultTornEpsilon.
	Epsilon float64
	// Written, if set, maps each writer's speaker_id to the exact state it wrote. A row whose
	// fields do not match its speaker's written state is a mixed-writer row even when the
	// invariant happens to hold.
	Written map[string]SpeakerState
}

// CheckNaiveState checks room_active_state_naive rows.
func CheckNaiveState(rows []NaiveStateRow, opt TornOptions) TornReport {
	t := newTornTally(opt)
	for _, r := range rows {
		t.check(r.RoomID, r.State, "")
	}
	return t.report()
}

// CheckCorrectedState checks room_active_state rows: the JSON must parse and the state inside
// must satisfy the same rules.
func CheckCorrectedState(rows []CorrectedStateRow, opt TornOptions) TornReport {
	t := newTornTally(opt)
	for _, r := range rows {
		var s SpeakerState
		if err := json.Unmarshal([]byte(r.SpeakerStateJSON), &s); err != nil {
			t.check(r.RoomID, s, TornInvalidJSON)
			continue
		}
		t.check(r.RoomID, s, "")
	}
	return t.report()
}

// TornComparison is the side-by-side A4 result.
type TornComparison struct {
	Naive     TornReport `json:"naive"`
	Corrected TornReport `json:"corrected"`
}

// OK is the A4 oracle: violations in the naive table, none in the corrected one.
func (c TornComparison) OK() bool {
	return c.Naive.ViolatingRows > 0 && c.Corrected.ViolatingRows == 0
}

// CompareTornRows runs both checks with the same options.
func CompareTornRows(naive []NaiveStateRow, corrected []CorrectedStateRow, opt TornOptions) TornComparison {
	return TornComparison{Naive: CheckNaiveState(naive, opt), Corrected: CheckCorrectedState(corrected, opt)}
}

type tornTally struct {
	opt TornOptions
	rep TornReport
}

func newTornTally(opt TornOptions) *tornTally {
	if opt.Epsilon <= 0 {
		opt.Epsilon = DefaultTornEpsilon
	}
	return &tornTally{opt: opt, rep: TornReport{ByKind: map[string]int{}}}
}

func (t *tornTally) check(room string, s SpeakerState, forced string) {
	t.rep.Rows++
	var kinds []string
	if forced != "" {
		kinds = append(kinds, forced)
	} else {
		if math.Abs(s.NoiseThresholdDB+s.InverseGainDB) > t.opt.Epsilon {
			kinds = append(kinds, TornInvariant)
		}
		if t.opt.Written != nil {
			w, ok := t.opt.Written[s.SpeakerID]
			switch {
			case !ok:
				kinds = append(kinds, TornMissing)
			case math.Abs(w.NoiseThresholdDB-s.NoiseThresholdDB) > t.opt.Epsilon ||
				math.Abs(w.InverseGainDB-s.InverseGainDB) > t.opt.Epsilon:
				kinds = append(kinds, TornMixedWriter)
			}
		}
	}
	if len(kinds) == 0 {
		return
	}
	t.rep.ViolatingRows++
	for _, k := range kinds {
		t.rep.ByKind[k]++
		if len(t.rep.Violations) < MaxViolationDetails {
			t.rep.Violations = append(t.rep.Violations, TornViolation{RoomID: room, Kind: k, State: s})
		}
	}
}

func (t *tornTally) report() TornReport {
	if t.rep.Rows > 0 {
		t.rep.Rate = float64(t.rep.ViolatingRows) / float64(t.rep.Rows)
	}
	sort.SliceStable(t.rep.Violations, func(i, j int) bool {
		return t.rep.Violations[i].RoomID < t.rep.Violations[j].RoomID
	})
	return t.rep
}
