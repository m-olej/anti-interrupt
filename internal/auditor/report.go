package auditor

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// DefaultTelemetryTTL is the audio_telemetry TTL (PROJECT.md §5.1).
const DefaultTelemetryTTL = 600 * time.Second

// LedgerBucket is the client-side count for one partition, built with the same UTC-minute
// bucketing as the writer.
type LedgerBucket struct {
	RoomID       string `json:"room_id"`
	MinuteBucket string `json:"minute_bucket"`
	Generated    int64  `json:"generated"`
	Acked        int64  `json:"acked"`
}

// Ledger is what the clients say they produced (bench_clients / local artifacts).
// Buckets is optional; without it only totals are compared.
type Ledger struct {
	Generated int64          `json:"generated"`
	Acked     int64          `json:"acked"`
	Buckets   []LedgerBucket `json:"buckets,omitempty"`
}

// ReportInput collects everything BuildReport needs.
type ReportInput struct {
	RunID  string
	Scan   ScanResult
	Ledger Ledger

	// TTL of audio_telemetry; default DefaultTelemetryTTL.
	TTL time.Duration
	// FirstFrameAt is the timestamp of the oldest frame of the run and ScanFinishedAt the end
	// of the scan. With both set the report checks the scan finished before any row expired.
	FirstFrameAt   time.Time
	ScanFinishedAt time.Time
}

// Exactness labels.
const (
	Exact       = "exact"
	Approximate = "approximate"
)

// Verdicts.
const (
	VerdictNoLoss       = "no_loss"
	VerdictLoss         = "loss"
	VerdictUnexpected   = "unexpected_rows" // more stored than generated: foreign or duplicated rows
	VerdictInconclusive = "inconclusive"
)

// Envelope states the limits under which the audit number holds (PROJECT.md §10.4).
type Envelope struct {
	RowsRead      int64         `json:"rows_read"`
	Pages         int64         `json:"pages"`
	PeakSeenKeys  int           `json:"peak_seen_keys"`
	PeakSeenBytes int64         `json:"peak_seen_bytes"`
	WallClock     time.Duration `json:"wall_clock_ns"`
	Complete      bool          `json:"complete"`
	StopReason    string        `json:"stop_reason"`
	Deduplicated  bool          `json:"deduplicated"`
	TTL           time.Duration `json:"ttl_ns"`
	WithinTTL     *bool         `json:"within_ttl"` // nil when the run start was not given
}

// BucketDelta compares one partition.
type BucketDelta struct {
	RoomID       string `json:"room_id"`
	MinuteBucket string `json:"minute_bucket"`
	Generated    int64  `json:"generated"`
	Acked        int64  `json:"acked"`
	Stored       int64  `json:"stored"`
	Duplicates   int64  `json:"duplicates"`
	Missing      int64  `json:"missing"` // acked but not stored
	Extra        int64  `json:"extra"`   // stored but never generated
	Unacked      int64  `json:"unacked"` // generated but not acked (may or may not be stored)
}

// Report is the audit report of one run.
type Report struct {
	RunID      string        `json:"run_id"`
	Exactness  string        `json:"exactness"`
	Verdict    string        `json:"verdict"`
	StoredFrom string        `json:"stored_from"` // "token_scan" or "ingestion_aggregates"
	Generated  int64         `json:"generated"`
	Acked      int64         `json:"acked"`
	Stored     int64         `json:"stored"`
	Scanned    int64         `json:"scanned_unique"` // lower bound when the scan is partial
	Duplicates int64         `json:"duplicates"`
	Missing    int64         `json:"missing"`
	Extra      int64         `json:"extra"`
	Unacked    int64         `json:"unacked"`
	Envelope   Envelope      `json:"envelope"`
	Buckets    []BucketDelta `json:"buckets,omitempty"`
	Warnings   []string      `json:"warnings,omitempty"`
}

// BuildReport compares generated, acked and stored frames.
//
// The result is exact only when the scan completed with dedupe on and (when known) inside the
// TTL. Otherwise the stored figure falls back to the ingestion-time acked counter, the label
// becomes approximate and the verdict inconclusive: loss is neither proven nor disproven.
func BuildReport(in ReportInput) Report {
	ttl := in.TTL
	if ttl <= 0 {
		ttl = DefaultTelemetryTTL
	}
	s := in.Scan
	env := Envelope{
		RowsRead: s.RowsRead, Pages: s.Pages,
		PeakSeenKeys: s.PeakSeenKeys, PeakSeenBytes: s.PeakSeenBytes,
		WallClock: s.Elapsed, Complete: s.Complete, StopReason: s.StopReason,
		Deduplicated: s.Deduplicated, TTL: ttl,
	}
	r := Report{
		RunID: in.RunID, Generated: in.Ledger.Generated, Acked: in.Ledger.Acked,
		Scanned: s.Unique, Duplicates: s.Duplicates, Unacked: in.Ledger.Generated - in.Ledger.Acked,
	}
	if !in.FirstFrameAt.IsZero() && !in.ScanFinishedAt.IsZero() {
		ok := in.ScanFinishedAt.Sub(in.FirstFrameAt) <= ttl
		env.WithinTTL = &ok
	} else {
		r.Warnings = append(r.Warnings, "run start not given: cannot verify the scan finished inside the TTL")
	}
	r.Envelope = env

	exact := s.Complete && s.Deduplicated && (env.WithinTTL == nil || *env.WithinTTL)
	switch {
	case !s.Deduplicated:
		r.Warnings = append(r.Warnings, "dedupe disabled (diagnostic): stored count includes boundary duplicates")
	case !s.Complete:
		r.Warnings = append(r.Warnings, fmt.Sprintf("scan stopped early (%s): scanned count is a lower bound", s.StopReason))
	case env.WithinTTL != nil && !*env.WithinTTL:
		r.Warnings = append(r.Warnings, "scan outlived the TTL: early frames may have expired before being counted")
	}

	if exact {
		r.Exactness, r.StoredFrom, r.Stored = Exact, "token_scan", s.Unique
		r.Missing = max(0, r.Acked-r.Stored)
		r.Extra = max(0, r.Stored-r.Generated)
	}
	r.Buckets = bucketDeltas(in.Ledger.Buckets, s.Buckets, exact)
	if exact {
		// Per-bucket deltas are stricter than totals: a loss in one bucket must not be hidden
		// by extra rows in another.
		if len(r.Buckets) > 0 {
			r.Missing, r.Extra = 0, 0
			for _, d := range r.Buckets {
				r.Missing += d.Missing
				r.Extra += d.Extra
			}
		}
		switch {
		case r.Missing > 0:
			r.Verdict = VerdictLoss
		case r.Extra > 0:
			r.Verdict = VerdictUnexpected
		default:
			r.Verdict = VerdictNoLoss
		}
	} else {
		r.Exactness, r.StoredFrom, r.Stored = Approximate, "ingestion_aggregates", in.Ledger.Acked
		r.Verdict = VerdictInconclusive
	}
	return r
}

func bucketDeltas(ledger []LedgerBucket, scanned []BucketCount, exact bool) []BucketDelta {
	if len(ledger) == 0 {
		return nil
	}
	m := map[BucketKey]*BucketDelta{}
	get := func(k BucketKey) *BucketDelta {
		d := m[k]
		if d == nil {
			d = &BucketDelta{RoomID: k.RoomID, MinuteBucket: k.MinuteBucket}
			m[k] = d
		}
		return d
	}
	for _, l := range ledger {
		d := get(BucketKey{l.RoomID, l.MinuteBucket})
		d.Generated += l.Generated
		d.Acked += l.Acked
	}
	for _, b := range scanned {
		d := get(BucketKey{b.RoomID, b.MinuteBucket})
		d.Stored += b.Unique
		d.Duplicates += b.Duplicates
	}
	out := make([]BucketDelta, 0, len(m))
	for _, d := range m {
		d.Unacked = d.Generated - d.Acked
		if exact {
			d.Missing = max(0, d.Acked-d.Stored)
			d.Extra = max(0, d.Stored-d.Generated)
		}
		out = append(out, *d)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RoomID != out[j].RoomID {
			return out[i].RoomID < out[j].RoomID
		}
		return out[i].MinuteBucket < out[j].MinuteBucket
	})
	return out
}

// WriteText renders the report for people. The output is deterministic for a given report.
func (r Report) WriteText(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Audit report  run=%s\n", r.RunID)
	fmt.Fprintf(&b, "Verdict: %s (%s, stored from %s)\n\n", r.Verdict, r.Exactness, r.StoredFrom)
	fmt.Fprintf(&b, "  generated   %12d\n", r.Generated)
	fmt.Fprintf(&b, "  acked       %12d\n", r.Acked)
	fmt.Fprintf(&b, "  stored      %12d\n", r.Stored)
	fmt.Fprintf(&b, "  scanned     %12d\n", r.Scanned)
	fmt.Fprintf(&b, "  duplicates  %12d  (stripped)\n", r.Duplicates)
	fmt.Fprintf(&b, "  missing     %12d\n", r.Missing)
	fmt.Fprintf(&b, "  extra       %12d\n", r.Extra)
	fmt.Fprintf(&b, "  unacked     %12d\n\n", r.Unacked)

	e := r.Envelope
	within := "unknown"
	if e.WithinTTL != nil {
		within = fmt.Sprint(*e.WithinTTL)
	}
	fmt.Fprintf(&b, "Envelope: rows_read=%d pages=%d peak_seen_keys=%d peak_seen_bytes=%d wall_clock=%s\n",
		e.RowsRead, e.Pages, e.PeakSeenKeys, e.PeakSeenBytes, e.WallClock)
	fmt.Fprintf(&b, "          complete=%t stop=%s dedupe=%t ttl=%s within_ttl=%s\n",
		e.Complete, e.StopReason, e.Deduplicated, e.TTL, within)

	if len(r.Buckets) > 0 {
		fmt.Fprintf(&b, "\n%-12s %-17s %10s %10s %10s %6s %8s %6s\n",
			"room", "bucket", "generated", "acked", "stored", "dups", "missing", "extra")
		for _, d := range r.Buckets {
			fmt.Fprintf(&b, "%-12s %-17s %10d %10d %10d %6d %8d %6d\n",
				d.RoomID, d.MinuteBucket, d.Generated, d.Acked, d.Stored, d.Duplicates, d.Missing, d.Extra)
		}
	}
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "\nwarning: %s", w)
	}
	if len(r.Warnings) > 0 {
		b.WriteByte('\n')
	}
	_, err := io.WriteString(w, b.String())
	return err
}
