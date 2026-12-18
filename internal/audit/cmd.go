// Package audit is the `audit` subcommand: it checks one finished run against
// what Cassandra actually holds (PROJECT.md §6.7, §10.3, §10.4). The checks
// themselves live in internal/auditor; this package reads the run summaries
// (one per client of the run), fetches the inputs and prints one JSON report.
package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"anti-interrupt/internal/auditor"
	"anti-interrupt/internal/cassandra"
	"anti-interrupt/internal/config"
	"anti-interrupt/internal/runtime"
)

// Options of one audit.
type Options struct {
	SummaryPaths []string      // runs/<run_id>/<client>/summary.json, one per client of the run
	RunDir       string        // alternative: every <run-dir>/*/summary.json
	PageTimeout  time.Duration // deadline of one token-scan page
	OutPath      string        // where to write the JSON report; empty: stdout only
	Scan         auditor.Options
}

func NewCommand() *cobra.Command {
	var (
		cassCfg config.CassandraConfig
		opts    Options
	)
	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Check a finished run against Cassandra: frame exactness (A6), one winner per turn (A2), counter drift (A5), torn rows (A4)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return Run(cmd.Context(), cassCfg, opts)
		},
	}
	cmd.Flags().StringSliceVar(&cassCfg.Nodes, "nodes", []string{"127.0.0.1:9042"}, "Cassandra cluster node address:port pair (repeatable)")
	cmd.Flags().StringVar(&cassCfg.Keyspace, "keyspace", "anti_interrupt", "Cassandra keyspace of the project")
	cmd.Flags().StringArrayVar(&opts.SummaryPaths, "summary", nil, "Client summary JSON (runs/<run_id>/<client>/summary.json); repeat once per client of the run")
	cmd.Flags().StringVar(&opts.RunDir, "run-dir", "", "Run directory (runs/<run_id>): audit every */summary.json in it")
	cmd.MarkFlagsOneRequired("summary", "run-dir")
	cmd.Flags().StringVar(&opts.OutPath, "out", "", "Also write the JSON report here (default: audit.json in the run directory, or next to a single --summary)")
	cmd.Flags().IntVar(&opts.Scan.Ranges, "ranges", 16, "Token ring splits")
	cmd.Flags().IntVar(&opts.Scan.PageSize, "page-size", 1000, "Rows per page")
	cmd.Flags().Int64Var(&opts.Scan.MaxRows, "max-rows", 0, "Stop after this many raw rows (0 = unlimited)")
	cmd.Flags().DurationVar(&opts.Scan.MaxDuration, "max-duration", 0, "Stop after this long (0 = unlimited)")
	cmd.Flags().DurationVar(&opts.PageTimeout, "page-timeout", 15*time.Second, "Deadline of one token-scan page (expired-TTL tombstones make pages slow)")
	cmd.Flags().BoolVar(&opts.Scan.DisableDedupe, "no-dedupe", false, "Diagnostic: count page-boundary duplicates as rows")
	return cmd
}

// Report is the combined audit output.
type Report struct {
	RunID     string                  `json:"run_id"`
	Clients   []string                `json:"clients"`
	AuditedAt time.Time               `json:"audited_at"`
	OK        bool                    `json:"ok"`
	Problems  []string                `json:"problems,omitempty"`
	Telemetry auditor.Report          `json:"telemetry"` // A6
	Winners   auditor.WinnerReport    `json:"winners"`   // A2
	Drift     auditor.DriftReport     `json:"drift"`     // A5
	Ledger    LedgerCheck             `json:"ledger"`    // ledger rows vs client acknowledgements
	Torn      *auditor.TornComparison `json:"torn_rows,omitempty"`
	TornNote  string                  `json:"torn_rows_note,omitempty"`
	Scan      auditor.ScanResult      `json:"scan"`
}

// Run audits the run described by the summaries in opts.
func Run(ctx context.Context, cassCfg config.CassandraConfig, opts Options) error {
	log := slog.With("service", "audit")
	paths, err := summaryPaths(opts)
	if err != nil {
		return err
	}
	sums := make([]*runtime.Summary, 0, len(paths))
	for _, p := range paths {
		s, err := readSummary(p)
		if err != nil {
			return err
		}
		sums = append(sums, s)
	}
	sum, err := MergeSummaries(sums)
	if err != nil {
		return err
	}
	rooms := sum.Rooms
	if len(rooms) == 0 {
		return auditor.ErrNoRooms
	}
	log.Info("Auditing run", "run_id", sum.RunID, "clients", sum.Clients, "rooms", len(rooms))

	sess, err := cassandra.NewSession(cassCfg)
	if err != nil {
		return fmt.Errorf("connect to cassandra %v: %w", cassCfg.Nodes, err)
	}
	defer sess.Close()
	reader := &auditor.CassandraReader{Session: sess.Session}

	rep := Report{RunID: sum.RunID, Clients: sum.Clients}

	// A6: full-ring token scan of audio_telemetry, then keep this run's rooms.
	log.Info("Scanning audio_telemetry", "ranges", opts.Scan.Ranges, "page_size", opts.Scan.PageSize)
	scan, err := auditor.Scan(ctx, &auditor.CassandraSource{Session: sess.Session, Timeout: opts.PageTimeout}, opts.Scan, nil)
	if err != nil && !scan.Complete && scan.StopReason == "" {
		return fmt.Errorf("token scan: %w", err)
	}
	finished := time.Now()
	rep.Scan = onlyRooms(scan, rooms)
	rep.Telemetry = auditor.BuildReport(auditor.ReportInput{
		RunID:          sum.RunID,
		Scan:           rep.Scan,
		Ledger:         auditor.Ledger{Generated: sum.Generated, Acked: sum.Acked},
		FirstFrameAt:   sum.StartedAt,
		ScanFinishedAt: finished,
	})

	// A2: one winner per turn, from floor_claims.
	claims, err := reader.Claims(ctx, rooms)
	if err != nil {
		return err
	}
	rep.Winners = auditor.CheckWinners(claims)

	// A5: best-effort counters against the exact ledger.
	counters, err := reader.Counters(ctx, rooms)
	if err != nil {
		return err
	}
	users := usersOf(counters)
	turns, err := reader.Ledger(ctx, users)
	if err != nil {
		return err
	}
	rep.Drift = auditor.CheckDrift(counters, turns, auditor.DriftOptions{FreqHz: sum.FreqHz})

	// A4: only when something wrote the state tables.
	naive, corrected, err := reader.ActiveState(ctx, rooms)
	switch {
	case err != nil:
		rep.TornNote = "not checked: " + err.Error()
	case len(naive) == 0 && len(corrected) == 0:
		rep.TornNote = "not checked: no room_active_state rows for this run (no A4 writer yet)"
	default:
		cmp := auditor.CompareTornRows(naive, corrected, auditor.TornOptions{})
		rep.Torn = &cmp
	}

	rep.Ledger = LedgerCheck{Rows: rep.Drift.LedgerTurns, Acked: sum.LedgerWrites, Failed: sum.LedgerErrors,
		Late: max(0, rep.Drift.LedgerTurns-sum.LedgerWrites)}

	rep.AuditedAt = time.Now().UTC()
	rep.Problems = problems(rep, sum)
	rep.OK = len(rep.Problems) == 0

	out, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	if _, err := os.Stdout.Write(out); err != nil {
		return err
	}
	path := opts.OutPath
	if path == "" {
		path = defaultOut(opts, paths)
	}
	if err := os.WriteFile(path, out, 0o644); err != nil {
		log.Warn("Could not write the audit report", "path", path, "error", err)
	} else {
		log.Info("Audit report written", "path", path)
	}
	_ = rep.Telemetry.WriteText(os.Stderr)
	if !rep.OK {
		return fmt.Errorf("audit failed: %s", strings.Join(rep.Problems, "; "))
	}
	return nil
}

// LedgerCheck compares completed_speech_turns with what the clients saw.
type LedgerCheck struct {
	Rows   int64 `json:"rows"`              // rows in Cassandra
	Acked  int64 `json:"acked"`             // writes acknowledged to the clients
	Failed int64 `json:"failed_unknown"`    // writes that failed on the client (e.g. timeout): may exist
	Late   int64 `json:"applied_after_err"` // rows beyond Acked: failed writes that were applied anyway
}

// Merged is the run as a whole: the union of its clients' rooms and the sums
// of their telemetry and ledger totals.
type Merged struct {
	RunID        string
	Clients      []string
	Rooms        []string
	Generated    int64 // telemetry frames generated by all clients
	Acked        int64 // telemetry frames acknowledged to all clients
	LedgerWrites int64 // ledger rows acknowledged to all clients
	LedgerErrors int64 // ledger writes that failed on the client: the row may still exist (timeout)
	StartedAt    time.Time
	FreqHz       int
}

// MergeSummaries combines the summaries of one run's clients. They must share
// the run id and frequency and come from distinct clients: the same summary
// twice would double-count its frames.
func MergeSummaries(sums []*runtime.Summary) (*Merged, error) {
	if len(sums) == 0 {
		return nil, errors.New("no run summaries")
	}
	m := &Merged{RunID: sums[0].RunID, FreqHz: sums[0].Scenario.FreqHz, StartedAt: sums[0].StartedAt}
	clients := map[string]bool{}
	rooms := map[string]bool{}
	for _, s := range sums {
		if s.RunID != m.RunID {
			return nil, fmt.Errorf("summaries of different runs: %s and %s", m.RunID, s.RunID)
		}
		if s.Scenario.FreqHz != m.FreqHz {
			return nil, fmt.Errorf("clients of run %s used different frequencies: %d and %d Hz", m.RunID, m.FreqHz, s.Scenario.FreqHz)
		}
		if clients[s.ClientID] {
			return nil, fmt.Errorf("two summaries from client %q: every client of a run needs its own --client-id", s.ClientID)
		}
		clients[s.ClientID] = true
		m.Clients = append(m.Clients, s.ClientID)
		m.Generated += s.Telemetry.Generated
		m.Acked += s.Telemetry.Acked
		m.LedgerWrites += s.Accounting.LedgerWrites
		m.LedgerErrors += s.Accounting.LedgerErrors
		if s.StartedAt.Before(m.StartedAt) {
			m.StartedAt = s.StartedAt
		}
		for _, r := range s.Rooms {
			if !rooms[r.RoomID] {
				rooms[r.RoomID] = true
				m.Rooms = append(m.Rooms, r.RoomID)
			}
		}
	}
	sort.Strings(m.Clients)
	sort.Strings(m.Rooms)
	return m, nil
}

// summaryPaths lists the summaries to audit: the --summary flags, then every
// <run-dir>/*/summary.json.
func summaryPaths(opts Options) ([]string, error) {
	paths := append([]string(nil), opts.SummaryPaths...)
	if opts.RunDir != "" {
		found, err := filepath.Glob(filepath.Join(opts.RunDir, "*", "summary.json"))
		if err != nil {
			return nil, err
		}
		if len(found) == 0 {
			return nil, fmt.Errorf("no */summary.json under %s", opts.RunDir)
		}
		paths = append(paths, found...)
	}
	if len(paths) == 0 {
		return nil, errors.New("pass --summary (once per client) or --run-dir")
	}
	return paths, nil
}

// defaultOut puts audit.json in the run directory: --run-dir, or the parent of
// the client directories; a single --summary keeps it next to that summary.
func defaultOut(opts Options, paths []string) string {
	switch {
	case opts.RunDir != "":
		return filepath.Join(opts.RunDir, "audit.json")
	case len(paths) == 1:
		return filepath.Join(filepath.Dir(paths[0]), "audit.json")
	default:
		return filepath.Join(filepath.Dir(filepath.Dir(paths[0])), "audit.json")
	}
}

func readSummary(path string) (*runtime.Summary, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read run summary: %w", err)
	}
	var s runtime.Summary
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("parse run summary %s: %w", path, err)
	}
	if s.RunID == "" {
		return nil, errors.New("run summary has no run_id")
	}
	return &s, nil
}

// onlyRooms narrows a whole-ring scan to the run's rooms. The envelope fields
// (rows read, pages, memory, completeness) still describe the whole scan.
func onlyRooms(s auditor.ScanResult, rooms []string) auditor.ScanResult {
	keep := make(map[string]bool, len(rooms))
	for _, r := range rooms {
		keep[r] = true
	}
	out := s
	out.Buckets = nil
	out.Unique, out.Duplicates = 0, 0
	for _, b := range s.Buckets {
		if keep[b.RoomID] {
			out.Buckets = append(out.Buckets, b)
			out.Unique += b.Unique
			out.Duplicates += b.Duplicates
		}
	}
	return out
}

func usersOf(rows []auditor.CounterRow) []auditor.UserKey {
	seen := map[auditor.UserKey]bool{}
	var out []auditor.UserKey
	for _, r := range rows {
		k := auditor.UserKey{RoomID: r.RoomID, UserID: r.UserID}
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RoomID != out[j].RoomID {
			return out[i].RoomID < out[j].RoomID
		}
		return out[i].UserID < out[j].UserID
	})
	return out
}

// problems lists the failed oracles. Counter drift is reported, not failed:
// best-effort counters are allowed to drift (A5).
func problems(r Report, sum *Merged) []string {
	var p []string
	if r.Telemetry.Verdict == auditor.VerdictLoss {
		p = append(p, fmt.Sprintf("telemetry: %d acked frames missing", r.Telemetry.Missing))
	}
	if r.Telemetry.Verdict == auditor.VerdictUnexpected {
		p = append(p, fmt.Sprintf("telemetry: %d unexpected rows", r.Telemetry.Extra))
	}
	if !r.Winners.OK() {
		p = append(p, fmt.Sprintf("floor: %d turns with several winners, %d with the wrong winner",
			r.Winners.MultipleWinners, r.Winners.WrongWinner))
	}
	// A ledger write that timed out may still have been applied ("potentially
	// executed"), so the rows lie between the acknowledged writes and the
	// acknowledged plus failed ones; outside that range rows were lost or invented.
	if rows, acked := r.Drift.LedgerTurns, sum.LedgerWrites; rows < acked || rows > acked+sum.LedgerErrors {
		p = append(p, fmt.Sprintf("ledger: %d rows in Cassandra, run acknowledged %d (+%d failed writes of unknown outcome)",
			rows, acked, sum.LedgerErrors))
	}
	if r.Torn != nil && r.Torn.Corrected.ViolatingRows > 0 {
		p = append(p, fmt.Sprintf("A4: %d torn rows in room_active_state", r.Torn.Corrected.ViolatingRows))
	}
	return p
}
