// Package results is the `table` subcommand: it collects finished runs
// (runs/<run_id>/ with one <client>/summary.json per client, and optionally
// audit.json, label and nodetool-tablestats.txt) into one CSV/Markdown table,
// one row per run (issue #7: stress test results).
package results

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"anti-interrupt/internal/runtime"
)

func NewCommand() *cobra.Command {
	var csvPath, mdPath string
	cmd := &cobra.Command{
		Use:   "table <run-dir>...",
		Short: "Collect finished runs (runs/<run_id>/) into one CSV/Markdown results table",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			rows := make([]Row, 0, len(args))
			for _, dir := range args {
				r, err := Load(dir)
				if err != nil {
					return err
				}
				rows = append(rows, r)
			}
			if csvPath != "" {
				if err := writeFile(csvPath, func(w io.Writer) error { return WriteCSV(w, rows) }); err != nil {
					return err
				}
			}
			if mdPath != "" {
				if err := writeFile(mdPath, func(w io.Writer) error { return WriteMarkdown(w, rows) }); err != nil {
					return err
				}
			}
			return WriteMarkdown(cmd.OutOrStdout(), rows)
		},
	}
	cmd.Flags().StringVar(&csvPath, "csv", "", "Also write the table as CSV here")
	cmd.Flags().StringVar(&mdPath, "md", "", "Also write the Markdown table here")
	return cmd
}

// Row is one run: the clients' summaries merged (counts summed, latency
// percentiles as the worst client's), plus the audit verdict.
type Row struct {
	Label        string
	RunID        string
	Clients      int
	Mode         string
	Rooms        int
	UsersPerRoom int // per client
	FreqHz       int
	TelemetryCL  string
	ElapsedS     float64

	OfferedFPS   float64 // clients × rooms × users × freq
	AckedFPS     float64 // acked frames / elapsed
	AckedPct     float64 // AckedFPS / OfferedFPS
	Generated    int64
	Acked        int64
	DroppedQueue int64
	DroppedTicks int64
	Failed       int64
	WriteP50Ms   float64
	WriteP99Ms   float64
	BatchWaitP99 float64

	Turns       int64
	ClaimErrors int64
	AcquireP50  float64
	AcquireP99  float64
	MultiWinner int

	RowsPerPartition int64 // frames in one (room, minute) partition at full rate
	TableMaxPartB    int64 // nodetool: largest audio_telemetry partition (whole table, -1 unknown)

	AuditOK      string // yes | no | "" (no audit.json)
	AuditMissing int64
}

// Load reads one run directory.
func Load(dir string) (Row, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*", "summary.json"))
	if err != nil {
		return Row{}, err
	}
	if len(paths) == 0 {
		return Row{}, fmt.Errorf("%s: no */summary.json", dir)
	}
	var r Row
	for i, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return Row{}, err
		}
		var s runtime.Summary
		if err := json.Unmarshal(b, &s); err != nil {
			return Row{}, fmt.Errorf("parse %s: %w", p, err)
		}
		if i == 0 {
			r.RunID, r.Mode, r.Rooms, r.UsersPerRoom = s.RunID, s.Scenario.Mode, s.Scenario.Rooms, s.Scenario.UsersPerRoom
			r.FreqHz, r.TelemetryCL = s.Scenario.FreqHz, s.Scenario.TelemetryCL
		} else if s.RunID != r.RunID {
			return Row{}, fmt.Errorf("%s: summaries of different runs (%s, %s)", dir, r.RunID, s.RunID)
		}
		r.Clients++
		r.ElapsedS = max(r.ElapsedS, s.ElapsedS)
		r.OfferedFPS += float64(s.Scenario.Rooms * s.Scenario.UsersPerRoom * s.Scenario.FreqHz)
		t := s.Telemetry
		r.Generated += t.Generated
		r.Acked += t.Acked
		r.DroppedQueue += t.DroppedQueue
		r.DroppedTicks += t.DroppedTicks
		r.Failed += t.Failed
		r.WriteP50Ms = max(r.WriteP50Ms, t.WriteLatency.P50Ms)
		r.WriteP99Ms = max(r.WriteP99Ms, t.WriteLatency.P99Ms)
		r.BatchWaitP99 = max(r.BatchWaitP99, t.BatchWait.P99Ms)
		r.Turns += s.Floor.TurnsCompleted
		r.ClaimErrors += s.Floor.Errors
		r.AcquireP50 = max(r.AcquireP50, s.Floor.Acquire.P50Ms)
		r.AcquireP99 = max(r.AcquireP99, s.Floor.Acquire.P99Ms)
		r.MultiWinner += s.Correctness.MultiWinnerTurns
		r.RowsPerPartition += int64(s.Scenario.UsersPerRoom * s.Scenario.FreqHz * 60)
	}
	if r.ElapsedS > 0 {
		r.AckedFPS = float64(r.Acked) / r.ElapsedS
	}
	if r.OfferedFPS > 0 {
		r.AckedPct = 100 * r.AckedFPS / r.OfferedFPS
	}
	r.Label = r.RunID[:min(8, len(r.RunID))]
	if b, err := os.ReadFile(filepath.Join(dir, "label")); err == nil && strings.TrimSpace(string(b)) != "" {
		r.Label = strings.TrimSpace(string(b))
	}
	r.TableMaxPartB = maxPartitionBytes(filepath.Join(dir, "nodetool-tablestats.txt"))
	if err := r.loadAudit(filepath.Join(dir, "audit.json")); err != nil {
		return Row{}, err
	}
	return r, nil
}

func (r *Row) loadAudit(path string) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var a struct {
		OK        bool `json:"ok"`
		Telemetry struct {
			Missing int64 `json:"missing"`
		} `json:"telemetry"`
	}
	if err := json.Unmarshal(b, &a); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	r.AuditOK, r.AuditMissing = "no", a.Telemetry.Missing
	if a.OK {
		r.AuditOK = "yes"
	}
	return nil
}

// maxPartitionBytes reads "Compacted partition maximum bytes" from a saved
// `nodetool tablestats`; -1 when absent.
func maxPartitionBytes(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		return -1
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if v, ok := strings.CutPrefix(line, "Compacted partition maximum bytes:"); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return n
			}
		}
	}
	return -1
}

var header = []string{
	"label", "clients", "mode", "rooms", "users_per_room", "freq_hz", "telemetry_cl", "elapsed_s",
	"offered_fps", "acked_fps", "acked_pct", "dropped_queue", "dropped_ticks", "failed",
	"write_p50_ms", "write_p99_ms", "batch_wait_p99_ms", "turns", "claim_errors",
	"acquire_p50_ms", "acquire_p99_ms", "multi_winner_turns", "rows_per_partition",
	"table_max_partition_bytes", "audit_ok", "audit_missing", "run_id",
}

func (r Row) fields() []string {
	f := func(x float64) string { return strconv.FormatFloat(x, 'f', 1, 64) }
	d := func(x int64) string { return strconv.FormatInt(x, 10) }
	part := ""
	if r.TableMaxPartB >= 0 {
		part = d(r.TableMaxPartB)
	}
	return []string{
		r.Label, strconv.Itoa(r.Clients), r.Mode, strconv.Itoa(r.Rooms), strconv.Itoa(r.UsersPerRoom),
		strconv.Itoa(r.FreqHz), r.TelemetryCL, f(r.ElapsedS),
		f(r.OfferedFPS), f(r.AckedFPS), f(r.AckedPct), d(r.DroppedQueue), d(r.DroppedTicks), d(r.Failed),
		f(r.WriteP50Ms), f(r.WriteP99Ms), f(r.BatchWaitP99), d(r.Turns), d(r.ClaimErrors),
		f(r.AcquireP50), f(r.AcquireP99), strconv.Itoa(r.MultiWinner), d(r.RowsPerPartition),
		part, r.AuditOK, d(r.AuditMissing), r.RunID,
	}
}

// WriteCSV writes every column.
func WriteCSV(w io.Writer, rows []Row) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(header); err != nil {
		return err
	}
	for _, r := range rows {
		if err := cw.Write(r.fields()); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// WriteMarkdown writes the columns that tell where the system saturates.
func WriteMarkdown(w io.Writer, rows []Row) error {
	if _, err := fmt.Fprintln(w, "| run | clients × rooms × users @ Hz | offered fps | acked fps | acked % | dropped | write p50/p99 ms | turns | claim p50/p99 ms | multi-winner | audit |"); err != nil {
		return err
	}
	fmt.Fprintln(w, "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
	for _, r := range rows {
		audit := r.AuditOK
		if audit == "no" && r.AuditMissing > 0 {
			audit = fmt.Sprintf("no (%d missing)", r.AuditMissing)
		}
		if audit == "" {
			audit = "–"
		}
		if _, err := fmt.Fprintf(w, "| %s | %d × %d × %d @ %d | %.0f | %.0f | %.1f | %d | %.1f / %.1f | %d | %.1f / %.1f | %d | %s |\n",
			r.Label, r.Clients, r.Rooms, r.UsersPerRoom, r.FreqHz, r.OfferedFPS, r.AckedFPS, r.AckedPct,
			r.DroppedQueue+r.DroppedTicks+r.Failed, r.WriteP50Ms, r.WriteP99Ms, r.Turns,
			r.AcquireP50, r.AcquireP99, r.MultiWinner, audit); err != nil {
			return err
		}
	}
	return nil
}

func writeFile(path string, write func(io.Writer) error) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := write(f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
