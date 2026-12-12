package auditor

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func completeScan(buckets ...BucketCount) ScanResult {
	r := ScanResult{Deduplicated: true, Complete: true, StopReason: StopComplete, Buckets: buckets}
	for _, b := range buckets {
		r.Unique += b.Unique
		r.Duplicates += b.Duplicates
	}
	r.RowsRead = r.Unique + r.Duplicates
	return r
}

func TestReportNoLoss(t *testing.T) {
	scan := completeScan(
		BucketCount{"r1", "2026-12-12T11:00", 100, 3},
		BucketCount{"r1", "2026-12-12T11:01", 50, 0},
	)
	start := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	rep := BuildReport(ReportInput{
		RunID: "run-1", Scan: scan,
		Ledger: Ledger{Generated: 152, Acked: 150, Buckets: []LedgerBucket{
			{"r1", "2026-12-12T11:00", 101, 100},
			{"r1", "2026-12-12T11:01", 51, 50},
		}},
		FirstFrameAt: start, ScanFinishedAt: start.Add(5 * time.Minute),
	})
	if rep.Verdict != VerdictNoLoss || rep.Exactness != Exact {
		t.Fatalf("got %s/%s", rep.Verdict, rep.Exactness)
	}
	if rep.Missing != 0 || rep.Extra != 0 || rep.Unacked != 2 || rep.Duplicates != 3 {
		t.Fatalf("bad totals %+v", rep)
	}
	if rep.Envelope.WithinTTL == nil || !*rep.Envelope.WithinTTL {
		t.Fatal("scan finished inside the TTL")
	}
	if len(rep.Warnings) != 0 {
		t.Fatalf("unexpected warnings %v", rep.Warnings)
	}
}

func TestReportMissingAndExtraPerBucket(t *testing.T) {
	scan := completeScan(
		BucketCount{"r1", "b0", 90, 0}, // 10 acked frames missing
		BucketCount{"r2", "b0", 60, 0}, // 5 more than generated
		BucketCount{"r3", "b0", 7, 0},  // not in the ledger at all
	)
	rep := BuildReport(ReportInput{Scan: scan, Ledger: Ledger{
		Generated: 155, Acked: 155,
		Buckets: []LedgerBucket{{"r1", "b0", 100, 100}, {"r2", "b0", 55, 55}},
	}})
	if rep.Verdict != VerdictLoss {
		t.Fatalf("verdict %s", rep.Verdict)
	}
	want := map[string][2]int64{"r1": {10, 0}, "r2": {0, 5}, "r3": {0, 7}}
	if len(rep.Buckets) != 3 {
		t.Fatalf("buckets %+v", rep.Buckets)
	}
	for _, d := range rep.Buckets {
		w := want[d.RoomID]
		if d.Missing != w[0] || d.Extra != w[1] {
			t.Errorf("%s: missing=%d extra=%d want %v", d.RoomID, d.Missing, d.Extra, w)
		}
	}
}

func TestReportUnexpectedRows(t *testing.T) {
	rep := BuildReport(ReportInput{Scan: completeScan(BucketCount{"r", "b", 12, 0}),
		Ledger: Ledger{Generated: 10, Acked: 10}})
	if rep.Verdict != VerdictUnexpected || rep.Extra != 2 {
		t.Fatalf("got %+v", rep)
	}
}

func TestReportPartialIsApproximate(t *testing.T) {
	scan := completeScan(BucketCount{"r", "b", 40, 0})
	scan.Complete, scan.StopReason = false, StopMaxRows
	rep := BuildReport(ReportInput{Scan: scan, Ledger: Ledger{Generated: 100, Acked: 99}})
	if rep.Exactness != Approximate || rep.Verdict != VerdictInconclusive {
		t.Fatalf("got %s/%s", rep.Exactness, rep.Verdict)
	}
	if rep.StoredFrom != "ingestion_aggregates" || rep.Stored != 99 || rep.Scanned != 40 {
		t.Fatalf("fallback wrong: %+v", rep)
	}
	if !hasWarning(rep, "lower bound") {
		t.Fatalf("missing partial warning: %v", rep.Warnings)
	}
}

func TestReportOutsideTTLIsApproximate(t *testing.T) {
	start := time.Unix(0, 0)
	rep := BuildReport(ReportInput{Scan: completeScan(BucketCount{"r", "b", 10, 0}),
		Ledger:       Ledger{Generated: 10, Acked: 10},
		FirstFrameAt: start, ScanFinishedAt: start.Add(11 * time.Minute)})
	if rep.Exactness != Approximate || !hasWarning(rep, "TTL") {
		t.Fatalf("got %+v", rep)
	}
}

func TestReportDedupeDisabledIsApproximate(t *testing.T) {
	scan := completeScan(BucketCount{"r", "b", 12, 0})
	scan.Deduplicated = false
	rep := BuildReport(ReportInput{Scan: scan, Ledger: Ledger{Generated: 10, Acked: 10}})
	if rep.Exactness != Approximate || !hasWarning(rep, "dedupe disabled") {
		t.Fatalf("got %+v", rep)
	}
}

func TestReportDeterministicOutput(t *testing.T) {
	src := newFakeSource(fixture([]int{7, 3, 12, 1, 9, 5}))
	scan, err := Scan(context.Background(), src, Options{Ranges: 2, PageSize: 4,
		Now: func() time.Time { return time.Unix(0, 0) }}, nil)
	if err != nil {
		t.Fatal(err)
	}
	in := ReportInput{RunID: "fixed", Scan: scan, Ledger: Ledger{Generated: 37, Acked: 37}}
	var a, b bytes.Buffer
	if err := BuildReport(in).WriteText(&a); err != nil {
		t.Fatal(err)
	}
	if err := BuildReport(in).WriteText(&b); err != nil {
		t.Fatal(err)
	}
	if a.String() != b.String() {
		t.Fatal("text report is not deterministic")
	}
	if !strings.Contains(a.String(), "Verdict: no_loss (exact") {
		t.Fatalf("unexpected text:\n%s", a.String())
	}
	ja, _ := json.Marshal(BuildReport(in))
	jb, _ := json.Marshal(BuildReport(in))
	if !bytes.Equal(ja, jb) {
		t.Fatal("JSON report is not deterministic")
	}
}

func hasWarning(r Report, sub string) bool {
	for _, w := range r.Warnings {
		if strings.Contains(w, sub) {
			return true
		}
	}
	return false
}
