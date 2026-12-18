package runtime

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"anti-interrupt/internal/errkind"
	"anti-interrupt/internal/metrics"
	"anti-interrupt/internal/telemetry"
)

// SummaryVersion is bumped whenever a field changes meaning or is removed.
const SummaryVersion = 1

// Summary is the final result of one client run (PROJECT.md §10). It is
// printed by the one-shot command, written to runs/<run_id>/summary.json and
// is the payload intended for bench_clients.summary once that table exists.
type Summary struct {
	SchemaVersion int        `json:"schema_version"`
	RunID         string     `json:"run_id"`
	ClientID      string     `json:"client_id"`
	Status        string     `json:"status"` // done | cancelled
	StartedAt     time.Time  `json:"started_at"`
	EndedAt       time.Time  `json:"ended_at"`
	ElapsedS      float64    `json:"elapsed_s"`
	Scenario      Scenario   `json:"scenario"`
	Parameters    Parameters `json:"parameters"`

	Telemetry   TelemetrySummary   `json:"telemetry"`
	Floor       FloorSummary       `json:"floor"`
	Accounting  AccountingSummary  `json:"accounting"`
	Correctness CorrectnessSummary `json:"correctness"`
	Rooms       []RoomSummary      `json:"rooms"`
}

type Scenario struct {
	Mode          string `json:"mode"`
	Rooms         int    `json:"rooms"`
	UsersPerRoom  int    `json:"users_per_room"`
	FreqHz        int    `json:"freq_hz"`
	DurationS     int    `json:"duration_s"`
	Seed          int64  `json:"seed"`
	ClockOffsetMs int    `json:"clock_offset_ms"`
	TelemetryCL   string `json:"telemetry_cl"`
	StartAt       string `json:"start_at,omitempty"` // shared start of a multi-machine run
}

type Parameters struct {
	DelayMs          int    `json:"delay_ms"`
	BatchFrames      int    `json:"batch_frames"`
	BatchMs          int    `json:"batch_ms"`
	TelemetryTTLs    int    `json:"telemetry_ttl_s"`
	HeartbeatEveryMs int    `json:"heartbeat_every_ms"`
	HeartbeatTTLs    int    `json:"heartbeat_ttl_s"`
	StaleAfterMs     int    `json:"stale_after_ms"`
	CounterWindowMs  int    `json:"counter_window_ms"`
	Generation       string `json:"generation"`
	ClaimCL          string `json:"claim_cl"`
	CounterCL        string `json:"counter_cl"`
}

type TelemetrySummary struct {
	Generated    int64           `json:"generated"`
	Acked        int64           `json:"acked"`
	Failed       int64           `json:"failed"`
	ErrorKinds   errkind.Summary `json:"error_kinds"`   // failed batch attempts by kind
	DroppedQueue int64           `json:"dropped_queue"` // writer buffer full
	DroppedTicks int64           `json:"dropped_ticks"` // scheduler fell behind
	Unaccounted  int64           `json:"unaccounted"`   // generated − acked − failed − dropped; 0 when drained
	Retried      int64           `json:"retried"`       // batch retries by the writer
	Batches      int64           `json:"batches"`
	AckedPerSec  float64         `json:"acked_per_s"`
	WriteLatency metrics.Summary `json:"write_latency"`
	BatchWait    metrics.Summary `json:"batch_wait"`
}

type FloorSummary struct {
	Attempts        int64           `json:"attempts"`
	Wins            int64           `json:"wins"`
	Losses          int64           `json:"losses"`
	Busy            int64           `json:"busy"`
	StaleTakeovers  int64           `json:"stale_takeovers"` // attempts that moved past a dead turn
	StaleSpeakers   int64           `json:"stale_speakers"`  // speakers whose own heartbeat lapsed for a TTL
	Errors          int64           `json:"errors"`
	ErrorKinds      errkind.Summary `json:"error_kinds"` // Errors by kind: unavailable = QUORUM lost
	TurnsCompleted  int64           `json:"turns_completed"`
	Releases        int64           `json:"releases"`
	ReleaseErrors   int64           `json:"release_errors"`
	Heartbeats      int64           `json:"heartbeats"`
	HeartbeatErrors int64           `json:"heartbeat_errors"`
	Acquire         metrics.Summary `json:"acquire_latency"`
	ClaimWrite      metrics.Summary `json:"claim_write_latency"`
	VerifyRead      metrics.Summary `json:"verify_read_latency"`
	HeartbeatWrite  metrics.Summary `json:"heartbeat_write_latency"`
}

type AccountingSummary struct {
	LedgerWrites   int64           `json:"ledger_writes"`
	LedgerErrors   int64           `json:"ledger_errors"`
	CounterWrites  int64           `json:"counter_writes"`
	CounterErrors  int64           `json:"counter_errors"`
	CounterFrames  int64           `json:"counter_speech_frames"`
	LostFrames     int64           `json:"counter_lost_speech_frames"`
	LedgerLatency  metrics.Summary `json:"ledger_latency"`
	CounterLatency metrics.Summary `json:"counter_latency"`
}

type CorrectnessSummary struct {
	// A2 oracle: turns where more than one participant of this process won.
	MultiWinnerTurns int `json:"multi_winner_turns"`
	// Ledger exactness: acknowledged ledger rows == completed turns minus
	// ledger write errors.
	LedgerMatchesTurns bool `json:"ledger_matches_turns"`
}

type RoomSummary struct {
	RoomID           string  `json:"room_id"`
	Turns            int     `json:"turns"`
	MaxTurnSeq       int     `json:"max_turn_seq"`
	SpeakingMs       int64   `json:"speaking_ms"`
	Speakers         int     `json:"distinct_speakers"`
	SpeakingStddevMs float64 `json:"speaking_stddev_ms"` // fairness: spread of per-user ledger time
}

func (r *run) summary(status string, ended time.Time) *Summary {
	c := r.cfg
	elapsed := ended.Sub(r.start).Seconds()
	s := &Summary{
		SchemaVersion: SummaryVersion,
		RunID:         c.RunId,
		ClientID:      c.ClientId,
		Status:        status,
		StartedAt:     r.start.UTC(),
		EndedAt:       ended.UTC(),
		ElapsedS:      round(elapsed),
		Scenario: Scenario{
			Mode: c.TestMode, Rooms: c.Rooms, UsersPerRoom: c.UserPerRoom, FreqHz: c.Freq,
			DurationS: c.Duration, Seed: c.Seed, ClockOffsetMs: c.ClockOffset, TelemetryCL: c.TelemetryCl,
			StartAt: c.StartAt,
		},
		Parameters: Parameters{
			DelayMs: c.DelayMs, BatchFrames: c.BatchFrames, BatchMs: c.BatchMs,
			TelemetryTTLs: int(telemetry.TTL.Seconds()), HeartbeatEveryMs: int(heartbeatEvery.Milliseconds()),
			HeartbeatTTLs: int(heartbeatTTL.Seconds()),
			StaleAfterMs:  int(staleAfter.Milliseconds()), CounterWindowMs: int(counterWindow.Milliseconds()),
			Generation: "open-loop", ClaimCL: "QUORUM", CounterCL: "ONE",
		},
	}

	ts := r.telStats.Snapshot()
	t := &s.Telemetry
	t.Generated = int64(ts.Generated)
	t.Acked = int64(ts.Acked)
	t.Failed = int64(ts.Failed)
	t.ErrorKinds = ts.ErrorKinds
	t.DroppedQueue = int64(ts.Dropped)
	t.DroppedTicks = int64(ts.TicksDropped)
	t.Unaccounted = t.Generated - t.Acked - t.Failed - t.DroppedQueue
	t.Retried = int64(ts.Retried)
	t.Batches = int64(ts.Batches)
	if elapsed > 0 {
		t.AckedPerSec = round(float64(t.Acked) / elapsed)
	}
	t.WriteLatency = fromTelemetry(ts.DBWrite)
	t.BatchWait = fromTelemetry(ts.BatchWait)

	f := &r.floor
	s.Floor = FloorSummary{
		Attempts: f.Attempts.Load(), Wins: f.Wins.Load(), Losses: f.Losses.Load(),
		Busy: f.Busy.Load(), StaleTakeovers: f.StaleTakeovers.Load(), StaleSpeakers: f.StaleSpeakers.Load(),
		Errors: f.Errors.Load(), ErrorKinds: f.ErrorKinds.Summary(), TurnsCompleted: r.turnsDone.Load(), Releases: f.Releases.Load(),
		ReleaseErrors: f.ReleaseErrors.Load(), Heartbeats: f.Heartbeats.Load(), HeartbeatErrors: f.HeartbeatErrs.Load(),
		Acquire: f.Acquire.Summary(), ClaimWrite: f.ClaimWrite.Summary(),
		VerifyRead: f.VerifyRead.Summary(), HeartbeatWrite: f.HeartbeatWrite.Summary(),
	}

	as := &r.acct.Stats
	s.Accounting = AccountingSummary{
		LedgerWrites: as.LedgerWrites.Load(), LedgerErrors: as.LedgerErrors.Load(),
		CounterWrites: as.CounterWrites.Load(), CounterErrors: as.CounterErrors.Load(),
		CounterFrames: as.CounterFrames.Load(), LostFrames: as.LostFrames.Load(),
		LedgerLatency: as.LedgerLatency.Summary(), CounterLatency: as.CounterLatency.Summary(),
	}

	r.mu.Lock()
	for _, turns := range r.winners {
		for _, us := range turns {
			if len(us) > 1 {
				s.Correctness.MultiWinnerTurns++
			}
		}
	}
	r.mu.Unlock()
	s.Correctness.LedgerMatchesTurns = s.Accounting.LedgerWrites == s.Floor.TurnsCompleted-s.Accounting.LedgerErrors

	ledger := r.acct.Ledger()
	names := make([]string, 0, len(r.rooms))
	for room := range r.rooms {
		names = append(names, room)
	}
	sort.Strings(names)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, room := range names {
		rs := RoomSummary{RoomID: room}
		for turn := range r.winners[room] {
			rs.MaxTurnSeq = max(rs.MaxTurnSeq, turn)
		}
		var per []float64
		for _, p := range r.rooms[room] {
			e := ledger[room][p.user]
			rs.Turns += int(e[0])
			rs.SpeakingMs += e[1]
			if e[0] > 0 {
				rs.Speakers++
			}
			per = append(per, float64(e[1]))
		}
		rs.SpeakingStddevMs = round(stddev(per))
		s.Rooms = append(s.Rooms, rs)
	}
	return s
}

// fromTelemetry converts the telemetry package's histogram view into the
// millisecond summary every other stage of the run summary uses.
func fromTelemetry(l telemetry.LatencySummary) metrics.Summary {
	ms := func(d time.Duration) float64 { return round(float64(d) / float64(time.Millisecond)) }
	return metrics.Summary{Count: l.Count, MeanMs: ms(l.Mean), P50Ms: ms(l.P50), P95Ms: ms(l.P95), P99Ms: ms(l.P99), MaxMs: ms(l.Max)}
}

func stddev(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var mean float64
	for _, x := range xs {
		mean += x
	}
	mean /= float64(len(xs))
	var v float64
	for _, x := range xs {
		v += (x - mean) * (x - mean)
	}
	return sqrt(v / float64(len(xs)))
}

// WriteArtifacts writes <run_id>/<client>/summary.json under dir and returns
// the client's directory. One directory per client lets several clients of
// one run (also on one machine) keep their summaries apart, and copying every
// machine's runs/<run_id>/ into one place gives `audit --run-dir` all of them.
func WriteArtifacts(dir string, s *Summary) (string, error) {
	runDir := filepath.Join(dir, s.RunID, clientTag(s.ClientID))
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return "", fmt.Errorf("create run dir: %w", err)
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(runDir, "summary.json"), append(b, '\n'), 0o644); err != nil {
		return "", fmt.Errorf("write summary: %w", err)
	}
	return runDir, nil
}
