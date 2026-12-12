package auditor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"testing"
	"time"
)

// fakeSource serves a fixed, token-sorted row set with the same semantics as the Cassandra
// queries: LIMIT on range queries, offset-based paging state on drain queries.
type fakeSource struct {
	rows    []Row
	fetches int
	failAt  int // fail the n-th fetch (1-based); 0 = never
	onFetch func(n int)
}

func newFakeSource(rows []Row) *fakeSource {
	sorted := append([]Row(nil), rows...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Token < sorted[j].Token })
	return &fakeSource{rows: sorted}
}

func (f *fakeSource) Fetch(ctx context.Context, q PageQuery) (Page, error) {
	f.fetches++
	if f.onFetch != nil {
		f.onFetch(f.fetches)
	}
	if err := ctx.Err(); err != nil {
		return Page{}, err
	}
	if f.failAt == f.fetches {
		return Page{}, errors.New("injected timeout")
	}
	var match []Row
	for _, r := range f.rows {
		if r.Token >= q.From && r.Token <= q.To {
			match = append(match, r)
		}
	}
	if !q.Drain {
		if len(match) > q.Limit {
			match = match[:q.Limit]
		}
		return Page{Rows: match}, nil
	}
	off := 0
	if len(q.PagingState) == 8 {
		off = int(binary.BigEndian.Uint64(q.PagingState))
	}
	end := min(off+q.Limit, len(match))
	p := Page{Rows: match[off:end]}
	if end < len(match) {
		p.PagingState = binary.BigEndian.AppendUint64(nil, uint64(end))
	}
	return p, nil
}

// fixture builds partitions: sizes[i] rows in partition i, spread over the ring.
func fixture(sizes []int) []Row {
	var rows []Row
	n := len(sizes)
	for i, size := range sizes {
		// spread tokens over the whole ring, including both ends
		tok := int64(math.MinInt64) + int64(i)*(math.MaxInt64/int64(n))*2
		if i == n-1 && n > 1 {
			tok = math.MaxInt64
		}
		for j := 0; j < size; j++ {
			rows = append(rows, Row{Token: tok, Key: FrameKey{
				RoomID:       fmt.Sprintf("room-%d", i%3),
				MinuteBucket: fmt.Sprintf("2026-12-12T11:%02d", i),
				FrameTS:      int64(1_000_000 * j),
				UserID:       fmt.Sprintf("u%d", j%5),
			}})
		}
	}
	return rows
}

func total(sizes []int) int64 {
	var t int64
	for _, s := range sizes {
		t += int64(s)
	}
	return t
}

func TestSplitRingCoversRing(t *testing.T) {
	for _, n := range []int{1, 2, 3, 16, 1000} {
		rs := SplitRing(n)
		if len(rs) != n {
			t.Fatalf("n=%d: got %d ranges", n, len(rs))
		}
		if rs[0].Start != math.MinInt64 || rs[n-1].End != math.MaxInt64 {
			t.Fatalf("n=%d: ring not covered: %+v ... %+v", n, rs[0], rs[n-1])
		}
		for i := 1; i < n; i++ {
			if rs[i].Start != rs[i-1].End+1 {
				t.Fatalf("n=%d: gap/overlap between %d and %d: %+v %+v", n, i-1, i, rs[i-1], rs[i])
			}
			if rs[i].Start > rs[i].End {
				t.Fatalf("n=%d: empty range %+v", n, rs[i])
			}
		}
	}
}

func TestScanExactWithBoundaryDuplicates(t *testing.T) {
	sizes := []int{7, 3, 12, 1, 9, 5}
	src := newFakeSource(fixture(sizes))
	res, err := Scan(context.Background(), src, Options{Ranges: 2, PageSize: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Complete || res.StopReason != StopComplete || res.Checkpoint != nil {
		t.Fatalf("expected complete scan, got %+v", res)
	}
	if res.Unique != total(sizes) {
		t.Fatalf("unique=%d want %d", res.Unique, total(sizes))
	}
	if res.Duplicates == 0 {
		t.Fatal("page size 4 must cut partitions and produce boundary duplicates")
	}
	if res.RowsRead != res.Unique+res.Duplicates {
		t.Fatalf("rows=%d != unique %d + dups %d", res.RowsRead, res.Unique, res.Duplicates)
	}
	var sum int64
	for _, b := range res.Buckets {
		sum += b.Unique
	}
	if sum != res.Unique {
		t.Fatalf("bucket sum %d != unique %d", sum, res.Unique)
	}
	// Partitions larger than a page need a drain.
	if res.DrainPages == 0 {
		t.Fatal("expected drain pages for partitions larger than the page")
	}
}

func TestScanWithoutDedupeOvercounts(t *testing.T) {
	sizes := []int{7, 3, 12, 1, 9, 5}
	on, err := Scan(context.Background(), newFakeSource(fixture(sizes)), Options{Ranges: 2, PageSize: 4}, nil)
	if err != nil {
		t.Fatal(err)
	}
	off, err := Scan(context.Background(), newFakeSource(fixture(sizes)),
		Options{Ranges: 2, PageSize: 4, DisableDedupe: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if off.Deduplicated || off.Duplicates != 0 {
		t.Fatalf("dedupe off should not strip anything: %+v", off)
	}
	if off.Unique != on.Unique+on.Duplicates {
		t.Fatalf("raw %d != unique %d + duplicates %d", off.Unique, on.Unique, on.Duplicates)
	}
	if off.Unique <= total(sizes) {
		t.Fatal("without dedupe the count must exceed the truth")
	}
	if off.PeakSeenKeys != 0 {
		t.Fatal("seen-set must stay empty with dedupe off")
	}
}

func TestScanPageSizesAndRanges(t *testing.T) {
	sizes := []int{1, 2, 3, 4, 5, 6, 7, 8, 20, 1}
	for _, ps := range []int{1, 2, 3, 5, 8, 100} {
		for _, nr := range []int{1, 3, 7} {
			res, err := Scan(context.Background(), newFakeSource(fixture(sizes)),
				Options{Ranges: nr, PageSize: ps}, nil)
			if err != nil {
				t.Fatalf("ps=%d nr=%d: %v", ps, nr, err)
			}
			if res.Unique != total(sizes) {
				t.Fatalf("ps=%d nr=%d: unique=%d want %d", ps, nr, res.Unique, total(sizes))
			}
		}
	}
}

func TestScanSeenSetBoundedByLargestPartition(t *testing.T) {
	sizes := []int{50, 10, 200, 30, 5}
	res, err := Scan(context.Background(), newFakeSource(fixture(sizes)), Options{PageSize: 16}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.PeakSeenKeys > 200 {
		t.Fatalf("peak seen keys %d exceeds the largest partition 200", res.PeakSeenKeys)
	}
	if res.PeakSeenKeys == 0 || res.PeakSeenBytes == 0 {
		t.Fatal("peak memory must be reported")
	}
}

func TestScanMaxSeenKeysStopsPartial(t *testing.T) {
	sizes := []int{5, 50, 5}
	res, err := Scan(context.Background(), newFakeSource(fixture(sizes)),
		Options{PageSize: 8, MaxSeenKeys: 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Complete || res.StopReason != StopMaxSeenKeys || res.Checkpoint == nil {
		t.Fatalf("expected max_seen_keys stop, got %+v", res)
	}
	if res.Unique != 5 {
		t.Fatalf("only the first partition is committed, got %d", res.Unique)
	}
}

func TestScanMaxRowsAndResumeIsExact(t *testing.T) {
	sizes := []int{7, 3, 12, 1, 9, 5, 4, 4}
	src := newFakeSource(fixture(sizes))
	opts := Options{Ranges: 4, PageSize: 3, MaxRows: 10}
	var cp *Checkpoint
	var res ScanResult
	for i := 0; i < 100; i++ {
		var err error
		res, err = Scan(context.Background(), src, opts, cp)
		if err != nil {
			t.Fatal(err)
		}
		if res.Complete {
			break
		}
		if res.StopReason != StopMaxRows {
			t.Fatalf("unexpected stop %q", res.StopReason)
		}
		cp = res.Checkpoint
		// Each round must allow more than the largest partition plus one page, or the
		// partition the scan stops in is re-read forever.
		opts.MaxRows = res.RowsRead + 16
	}
	if !res.Complete {
		t.Fatal("scan never completed")
	}
	if res.Unique != total(sizes) {
		t.Fatalf("resumed unique=%d want %d", res.Unique, total(sizes))
	}
}

func TestScanCancellation(t *testing.T) {
	sizes := []int{7, 3, 12, 1, 9, 5}
	src := newFakeSource(fixture(sizes))
	ctx, cancel := context.WithCancel(context.Background())
	src.onFetch = func(n int) {
		if n == 3 {
			cancel()
		}
	}
	res, err := Scan(ctx, src, Options{PageSize: 2}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if res.Complete || res.StopReason != StopCancelled || res.Checkpoint == nil {
		t.Fatalf("expected cancelled partial result, got %+v", res)
	}
	// Resume to completion from the checkpoint.
	src.onFetch = nil
	full, err := Scan(context.Background(), src, Options{PageSize: 2}, res.Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if full.Unique != total(sizes) {
		t.Fatalf("unique after resume %d want %d", full.Unique, total(sizes))
	}
}

func TestScanSourceErrorResumes(t *testing.T) {
	sizes := []int{4, 4, 4, 4}
	src := newFakeSource(fixture(sizes))
	src.failAt = 3
	res, err := Scan(context.Background(), src, Options{PageSize: 3}, nil)
	if err == nil || res.StopReason != StopError || res.Checkpoint == nil {
		t.Fatalf("expected error stop with checkpoint, got %+v err=%v", res, err)
	}
	full, err := Scan(context.Background(), src, Options{PageSize: 3}, res.Checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if full.Unique != total(sizes) {
		t.Fatalf("unique %d want %d", full.Unique, total(sizes))
	}
}

func TestScanMaxDuration(t *testing.T) {
	now := time.Unix(0, 0)
	clock := func() time.Time { now = now.Add(time.Second); return now }
	res, err := Scan(context.Background(), newFakeSource(fixture([]int{3, 3, 3, 3})),
		Options{PageSize: 2, MaxDuration: 5 * time.Second, Now: clock}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Complete || res.StopReason != StopMaxDuration {
		t.Fatalf("expected max_duration stop, got %+v", res)
	}
}

type badSource struct{}

func (badSource) Fetch(_ context.Context, q PageQuery) (Page, error) {
	return Page{Rows: []Row{{Token: 10}, {Token: 5}}}, nil
}

func TestScanRejectsOutOfOrderSource(t *testing.T) {
	_, err := Scan(context.Background(), badSource{}, Options{Ranges: 1, PageSize: 10}, nil)
	if !errors.Is(err, ErrBadOrder) {
		t.Fatalf("want ErrBadOrder, got %v", err)
	}
}

func TestScanEmptyTable(t *testing.T) {
	res, err := Scan(context.Background(), newFakeSource(nil), Options{}, nil)
	if err != nil || !res.Complete || res.Unique != 0 || res.Pages != 16 {
		t.Fatalf("got %+v err=%v", res, err)
	}
}
