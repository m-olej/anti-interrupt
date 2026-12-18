package audit

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"anti-interrupt/internal/runtime"
)

func clientSummary(run, client string, started time.Time, rooms ...string) *runtime.Summary {
	s := &runtime.Summary{RunID: run, ClientID: client, StartedAt: started}
	s.Scenario.FreqHz = 100
	s.Telemetry.Generated, s.Telemetry.Acked = 1000, 990
	s.Accounting.LedgerWrites = 7
	for _, r := range rooms {
		s.Rooms = append(s.Rooms, runtime.RoomSummary{RoomID: r})
	}
	return s
}

func TestMergeSummariesSumsClients(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 15, 0, 0, 0, time.UTC)
	m, err := MergeSummaries([]*runtime.Summary{
		clientSummary("run", "b", t0.Add(time.Second), "r1", "r2"),
		clientSummary("run", "a", t0, "r1", "r2", "r3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.Generated != 2000 || m.Acked != 1980 || m.LedgerWrites != 14 {
		t.Errorf("totals not summed: %+v", m)
	}
	if !reflect.DeepEqual(m.Rooms, []string{"r1", "r2", "r3"}) || !reflect.DeepEqual(m.Clients, []string{"a", "b"}) {
		t.Errorf("rooms/clients: %v %v", m.Rooms, m.Clients)
	}
	if !m.StartedAt.Equal(t0) || m.FreqHz != 100 {
		t.Errorf("start/freq: %v %d", m.StartedAt, m.FreqHz)
	}
}

func TestMergeSummariesRejectsMismatches(t *testing.T) {
	t0 := time.Now()
	other := clientSummary("run", "b", t0, "r1")
	other.Scenario.FreqHz = 50
	for name, sums := range map[string][]*runtime.Summary{
		"different runs":   {clientSummary("run", "a", t0, "r1"), clientSummary("other", "b", t0, "r1")},
		"same client":      {clientSummary("run", "a", t0, "r1"), clientSummary("run", "a", t0, "r1")},
		"different freq":   {clientSummary("run", "a", t0, "r1"), other},
		"nothing to merge": nil,
	} {
		if _, err := MergeSummaries(sums); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestSummaryPathsFromRunDir(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []string{"lab-01", "lab-02"} {
		if err := os.MkdirAll(filepath.Join(dir, c), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, c, "summary.json"), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	paths, err := summaryPaths(Options{RunDir: dir})
	if err != nil || len(paths) != 2 {
		t.Fatalf("paths=%v err=%v", paths, err)
	}
	if got := defaultOut(Options{RunDir: dir}, paths); got != filepath.Join(dir, "audit.json") {
		t.Errorf("default out with --run-dir: %s", got)
	}
	if got := defaultOut(Options{}, paths); got != filepath.Join(dir, "audit.json") {
		t.Errorf("default out with several --summary: %s", got)
	}
	if got := defaultOut(Options{}, paths[:1]); !strings.HasSuffix(got, filepath.Join("lab-01", "audit.json")) {
		t.Errorf("default out with one --summary: %s", got)
	}
	if _, err := summaryPaths(Options{RunDir: t.TempDir()}); err == nil {
		t.Error("an empty run dir must be an error")
	}
}

func TestLedgerProblemAllowsTimedOutWrites(t *testing.T) {
	sum := &Merged{LedgerWrites: 34, LedgerErrors: 2}
	for rows, wantProblem := range map[int64]bool{33: true, 34: false, 35: false, 36: false, 37: true} {
		var r Report
		r.Drift.LedgerTurns = rows
		got := len(problems(r, sum)) > 0
		if got != wantProblem {
			t.Errorf("rows=%d: problem=%v, want %v (%v)", rows, got, wantProblem, problems(r, sum))
		}
	}
}
