package results

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"anti-interrupt/internal/runtime"
)

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLoadMergesClientsAndAudit(t *testing.T) {
	dir := t.TempDir()
	for i, c := range []string{"lab-01", "lab-02"} {
		s := runtime.Summary{RunID: "abcdef12-3456", ClientID: c, ElapsedS: 10 + float64(i)}
		s.Scenario = runtime.Scenario{Mode: "random", Rooms: 4, UsersPerRoom: 10, FreqHz: 100, TelemetryCL: "ONE"}
		s.Telemetry.Acked, s.Telemetry.Generated, s.Telemetry.DroppedQueue = 40000, 44000, 4000
		s.Telemetry.WriteLatency.P99Ms = 5 + float64(i)
		s.Floor.TurnsCompleted = 7
		writeJSON(t, filepath.Join(dir, c, "summary.json"), s)
	}
	writeJSON(t, filepath.Join(dir, "audit.json"), map[string]any{"ok": false, "telemetry": map[string]any{"missing": 3}})
	os.WriteFile(filepath.Join(dir, "label"), []byte("baseline\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "nodetool-tablestats.txt"), []byte("\t\tCompacted partition maximum bytes: 3379391\n"), 0o644)

	r, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if r.Clients != 2 || r.Acked != 80000 || r.DroppedQueue != 8000 || r.Turns != 14 {
		t.Errorf("counts not summed: %+v", r)
	}
	if r.OfferedFPS != 8000 || r.ElapsedS != 11 || r.WriteP99Ms != 6 || r.RowsPerPartition != 120000 {
		t.Errorf("offered=%v elapsed=%v p99=%v rows=%v", r.OfferedFPS, r.ElapsedS, r.WriteP99Ms, r.RowsPerPartition)
	}
	if r.Label != "baseline" || r.AuditOK != "no" || r.AuditMissing != 3 || r.TableMaxPartB != 3379391 {
		t.Errorf("label/audit/partition: %q %q %d %d", r.Label, r.AuditOK, r.AuditMissing, r.TableMaxPartB)
	}

	var md, csv bytes.Buffer
	if err := WriteMarkdown(&md, []Row{r}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md.String(), "| baseline | 2 × 4 × 10 @ 100 |") || !strings.Contains(md.String(), "no (3 missing)") {
		t.Errorf("markdown:\n%s", md.String())
	}
	if err := WriteCSV(&csv, []Row{r}); err != nil {
		t.Fatal(err)
	}
	if lines := strings.Count(csv.String(), "\n"); lines != 2 {
		t.Errorf("csv has %d lines:\n%s", lines, csv.String())
	}
}

func TestLoadWithoutSummaries(t *testing.T) {
	if _, err := Load(t.TempDir()); err == nil {
		t.Fatal("want an error for a directory without summaries")
	}
}
