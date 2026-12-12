package auditor

import (
	"encoding/json"
	"math/rand"
	"testing"
)

func TestWinnersExactlyOne(t *testing.T) {
	claims := []Claim{
		// turn 1: three contenders, tier wins over timestamp
		{"r", 1, 3, 100, "a", StatusQueued},
		{"r", 1, 2, 200, "b", StatusReleased},
		{"r", 1, 3, 150, "c", StatusQueued},
		// turn 2: uncontested
		{"r", 2, 3, 300, "a", StatusSpeaking},
		// turn 1 in another room, tie on tier and ts broken by user id
		{"q", 1, 3, 100, "y", StatusQueued},
		{"q", 1, 3, 100, "x", StatusSpeaking},
	}
	rep := CheckWinners(claims)
	if !rep.OK() || rep.ViolatingTurns != 0 {
		t.Fatalf("expected clean report, got %+v", rep)
	}
	if rep.Turns != 3 || rep.ContestedTurns != 2 || rep.ContendersHistogram[3] != 1 {
		t.Fatalf("bad counts %+v", rep)
	}
}

func TestWinnersViolations(t *testing.T) {
	claims := []Claim{
		// two winners
		{"r", 1, 3, 100, "a", StatusSpeaking},
		{"r", 1, 3, 101, "b", StatusSpeaking},
		// wrong winner: b is index 0 but a speaks
		{"r", 2, 3, 200, "a", StatusSpeaking},
		{"r", 2, 3, 100, "b", StatusQueued},
		// loser mismatch: c never transitioned
		{"r", 3, 3, 100, "a", StatusSpeaking},
		{"r", 3, 3, 200, "c", StatusClaiming},
		// no winner (stale): not a uniqueness violation
		{"r", 4, 3, 100, "a", StatusClaiming},
	}
	rep := CheckWinners(claims)
	if rep.OK() {
		t.Fatal("violations must fail the oracle")
	}
	if rep.MultipleWinners != 1 || rep.WrongWinner != 1 || rep.LoserMismatch != 1 || rep.NoWinner != 1 {
		t.Fatalf("got %+v", rep)
	}
	if rep.ViolatingTurns != 3 || len(rep.Violations) != 3 {
		t.Fatalf("violating turns %d", rep.ViolatingTurns)
	}
}

// A contender canceled during the window marks its own (losing) row RELEASED; that is not a
// second winner.
func TestWinnersAbandonedClaimIsALoser(t *testing.T) {
	rep := CheckWinners([]Claim{
		{"r", 1, 3, 100, "a", StatusReleased}, // winner, finished
		{"r", 1, 3, 150, "b", StatusQueued},
		{"r", 1, 3, 200, "c", StatusReleased}, // gave up during the window
	})
	if !rep.OK() || rep.ViolatingTurns != 0 {
		t.Fatalf("abandoned claim must not count as a winner: %+v", rep)
	}
	if o := checkTurn(turnKey{"r", 1}, []Claim{
		{"r", 1, 3, 100, "a", StatusReleased}, {"r", 1, 3, 150, "b", StatusQueued}, {"r", 1, 3, 200, "c", StatusReleased},
	}); o.Abandoned != 1 || o.Queued != 1 || len(o.Winners) != 1 || o.Winners[0] != "a" {
		t.Fatalf("outcome %+v", o)
	}
}

func TestWinnersDuplicateRowsSameUser(t *testing.T) {
	// a re-inserted its claim after a timeout: two rows, still one contender
	rep := CheckWinners([]Claim{
		{"r", 1, 3, 100, "a", StatusSpeaking},
		{"r", 1, 3, 180, "a", StatusClaiming},
		{"r", 1, 3, 150, "b", StatusQueued},
	})
	if !rep.OK() || rep.LoserMismatch != 0 || rep.ContendersHistogram[2] != 1 {
		t.Fatalf("got %+v", rep)
	}
}

// Property: if every turn marks the index-0 claim as the winner and the rest queued, the
// oracle is clean regardless of input order.
func TestWinnersPropertyOrderIndependent(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ {
		var claims []Claim
		for turn := 1; turn <= 5; turn++ {
			n := 1 + rng.Intn(6)
			var cs []Claim
			for i := 0; i < n; i++ {
				cs = append(cs, Claim{"r", turn, 1 + rng.Intn(3), int64(rng.Intn(20)), string(rune('a' + i)), StatusQueued})
			}
			best := 0
			for i := range cs {
				if ClaimLess(cs[i], cs[best]) {
					best = i
				}
			}
			cs[best].Status = StatusSpeaking
			claims = append(claims, cs...)
		}
		rng.Shuffle(len(claims), func(i, j int) { claims[i], claims[j] = claims[j], claims[i] })
		if rep := CheckWinners(claims); !rep.OK() || rep.ViolatingTurns != 0 {
			t.Fatalf("round %d: %+v", round, rep)
		}
	}
}

func TestTornRowsNaiveVsCorrected(t *testing.T) {
	written := map[string]SpeakerState{
		"a": {"a", -40, 40},
		"b": {"b", -55, 55},
	}
	// Forced collision: per-cell LWW mixes writers in the naive table.
	naive := []NaiveStateRow{
		{"r1", SpeakerState{"a", -40, 55}}, // torn: invariant broken
		{"r2", SpeakerState{"b", -55, 55}}, // clean
		{"r3", SpeakerState{"a", -55, 55}}, // torn: invariant holds but values are b's
	}
	enc := func(s SpeakerState) string { b, _ := json.Marshal(s); return string(b) }
	corrected := []CorrectedStateRow{
		{"r1", enc(written["b"])},
		{"r2", enc(written["b"])},
		{"r3", enc(written["a"])},
	}
	cmp := CompareTornRows(naive, corrected, TornOptions{Written: written})
	if !cmp.OK() {
		t.Fatalf("A4 oracle failed: %+v", cmp)
	}
	if cmp.Naive.ViolatingRows != 2 || cmp.Naive.ByKind[TornInvariant] != 1 || cmp.Naive.ByKind[TornMixedWriter] != 2 {
		t.Fatalf("naive %+v", cmp.Naive)
	}
	if cmp.Naive.Rate < 0.66 || cmp.Naive.Rate > 0.67 {
		t.Fatalf("rate %f", cmp.Naive.Rate)
	}

	// Without writer knowledge only the invariant is checked.
	if r := CheckNaiveState(naive, TornOptions{}); r.ViolatingRows != 1 {
		t.Fatalf("invariant-only %+v", r)
	}
}

func TestTornRowsCorrectedBadJSON(t *testing.T) {
	r := CheckCorrectedState([]CorrectedStateRow{
		{"r1", "{not json"},
		{"r2", `{"speaker_id":"a","noise_threshold_db":-40,"inverse_gain_db":40}`},
	}, TornOptions{})
	if r.ViolatingRows != 1 || r.ByKind[TornInvalidJSON] != 1 {
		t.Fatalf("got %+v", r)
	}
}

func TestDriftOvercountAndExactLedger(t *testing.T) {
	turns := []LedgerTurn{
		{"r", "a", "t1", 1000}, // 100 frames at 100 Hz
		{"r", "a", "t2", 500},  // 50
		{"r", "a", "t2", 500},  // duplicate read of the same turn: ignored
		{"r", "b", "t3", 2000}, // 200
	}
	counters := []CounterRow{
		{RoomID: "r", UserID: "a", SpeechFrames: 200}, // t2 increment retried blindly: +50
		{RoomID: "r", UserID: "b", SpeechFrames: 200},
	}
	rep := CheckDrift(counters, turns, DriftOptions{FreqHz: 100, ExpectedTurns: map[UserKey]int64{
		{"r", "a"}: 2, {"r", "b"}: 1,
	}})
	if rep.LedgerExact == nil || !*rep.LedgerExact {
		t.Fatal("ledger must be exact")
	}
	if rep.DuplicateTurns != 1 || rep.LedgerTurns != 3 {
		t.Fatalf("turns %+v", rep)
	}
	if rep.LedgerFrames != 350 || rep.CounterFrames != 400 || rep.Drift != 50 {
		t.Fatalf("frames %+v", rep)
	}
	if rep.OvercountUsers != 1 || rep.UndercountUsers != 0 {
		t.Fatalf("users %+v", rep)
	}
	a := rep.Users[0]
	if a.UserID != "a" || a.Drift != 50 || a.DriftRatio != 50.0/150.0 {
		t.Fatalf("user a %+v", a)
	}
}

func TestDriftLedgerNotExact(t *testing.T) {
	rep := CheckDrift(nil, []LedgerTurn{{"r", "a", "t1", 100}}, DriftOptions{FreqHz: 100,
		ExpectedTurns: map[UserKey]int64{{"r", "a"}: 2}})
	if rep.LedgerExact == nil || *rep.LedgerExact {
		t.Fatal("ledger is missing a turn")
	}
	if rep.UndercountUsers != 1 {
		t.Fatalf("counter 0 < ledger 10 should be undercount: %+v", rep)
	}
}
