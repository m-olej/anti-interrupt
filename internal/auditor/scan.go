package auditor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// TokenRange is a closed interval [Start, End] of Murmur3 tokens.
type TokenRange struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// SplitRing splits the whole token ring [MinInt64, MaxInt64] into n contiguous, disjoint,
// closed ranges of (almost) equal width, in ascending order. n < 1 is treated as 1.
func SplitRing(n int) []TokenRange {
	if n < 1 {
		n = 1
	}
	// Width of the ring is 2^64; work in uint64 offsets from MinInt64 to avoid overflow.
	step := math.MaxUint64 / uint64(n)
	out := make([]TokenRange, n)
	var off uint64
	for i := 0; i < n; i++ {
		start := int64(off + 1<<63) // offset 0 maps to MinInt64
		var end int64
		if i == n-1 {
			end = math.MaxInt64
		} else {
			end = int64(off + step - 1 + 1<<63)
		}
		out[i] = TokenRange{Start: start, End: end}
		off += step
	}
	return out
}

// BucketKey identifies one audio_telemetry partition.
type BucketKey struct {
	RoomID       string `json:"room_id"`
	MinuteBucket string `json:"minute_bucket"`
}

// FrameKey is the full primary key of an audio_telemetry row.
type FrameKey struct {
	RoomID       string
	MinuteBucket string
	FrameTS      int64 // microseconds since epoch, UTC
	UserID       string
}

// Bucket returns the partition this frame belongs to.
func (k FrameKey) Bucket() BucketKey { return BucketKey{k.RoomID, k.MinuteBucket} }

// approximate in-memory size of one seen-set entry: strings + timestamp + map overhead.
func (k FrameKey) approxBytes() int64 {
	return int64(len(k.RoomID)+len(k.MinuteBucket)+len(k.UserID)) + 8 + 3*16 + 48
}

// Row is one row returned by a token-range read.
type Row struct {
	Token int64
	Key   FrameKey
}

// PageQuery asks for rows with From <= token <= To, in ascending token order.
//
// When PagingState is nil the source runs a fresh query with LIMIT Limit. When the paginator
// drains a single oversized partition it sends From == To and passes back the PagingState of
// the previous Page; the source then continues that query with page size Limit.
type PageQuery struct {
	From        int64
	To          int64
	Limit       int
	PagingState []byte
	Drain       bool // true while draining one partition with the driver's paging state
}

// Page is one page of rows. PagingState is only meaningful for drain queries; it is empty
// when the query is exhausted.
type Page struct {
	Rows        []Row
	PagingState []byte
}

// PageSource reads audio_telemetry by token range. Implementations must return rows in
// ascending token order and only rows inside [From, To].
type PageSource interface {
	Fetch(ctx context.Context, q PageQuery) (Page, error)
}

// Stop reasons reported in ScanResult.StopReason.
const (
	StopComplete    = "complete"
	StopMaxRows     = "max_rows"
	StopMaxDuration = "max_duration"
	StopMaxSeenKeys = "max_seen_keys"
	StopCancelled   = "cancelled"
	StopError       = "error"
)

// Options configure a scan. Zero values pick the documented defaults.
type Options struct {
	Ranges   int // ring splits; default 16. Fixed for a scan and its resumes.
	PageSize int // rows per page; default 1000
	// MaxRows is the raw rows read before stopping; 0 = unlimited. Rows of the partition the
	// scan stops in are not committed, so when resuming with a per-round budget, give each
	// round more than the largest partition plus one page or it cannot make progress.
	MaxRows     int64
	MaxDuration time.Duration // wall clock before stopping; 0 = unlimited
	MaxSeenKeys int           // seen-set entries before stopping; 0 = unlimited

	// DisableDedupe turns the seen-set off. Diagnostic only (US-065): boundary duplicates are
	// then counted as stored rows, which shows the duplication rate.
	DisableDedupe bool

	// Now is the clock; default time.Now. Injected by tests.
	Now func() time.Time

	// OnPage, if set, is called after each page with the running totals.
	OnPage func(Progress)
}

func (o Options) withDefaults() Options {
	if o.Ranges < 1 {
		o.Ranges = 16
	}
	if o.PageSize < 1 {
		o.PageSize = 1000
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// Progress is a running snapshot passed to Options.OnPage.
type Progress struct {
	RangeIndex  int
	Ranges      int
	Token       int64
	RowsRead    int64
	Unique      int64
	Duplicates  int64
	Pages       int64
	SeenKeys    int
	ElapsedTime time.Duration
}

// BucketCount is the per-partition result of a scan.
type BucketCount struct {
	RoomID       string `json:"room_id"`
	MinuteBucket string `json:"minute_bucket"`
	Unique       int64  `json:"unique"`
	Duplicates   int64  `json:"duplicates"`
}

// Checkpoint lets a stopped scan resume. Counts for every token below From are committed in
// it; the partition at From is read again from the start on resume.
type Checkpoint struct {
	Ranges        int           `json:"ranges"`
	RangeIndex    int           `json:"range_index"`
	From          int64         `json:"from"`
	RowsRead      int64         `json:"rows_read"`
	Unique        int64         `json:"unique"`
	Duplicates    int64         `json:"duplicates"`
	Pages         int64         `json:"pages"`
	DrainPages    int64         `json:"drain_pages"`
	PeakSeenKeys  int           `json:"peak_seen_keys"`
	PeakSeenBytes int64         `json:"peak_seen_bytes"`
	Elapsed       time.Duration `json:"elapsed_ns"`
	Buckets       []BucketCount `json:"buckets"`
}

// ScanResult is the outcome of a scan. Unique is exact only when Complete and Deduplicated
// are both true.
type ScanResult struct {
	Deduplicated  bool          `json:"deduplicated"`
	Complete      bool          `json:"complete"`
	StopReason    string        `json:"stop_reason"`
	RowsRead      int64         `json:"rows_read"`  // raw rows returned by Cassandra, duplicates included
	Unique        int64         `json:"unique"`     // committed distinct rows (= RowsRead-Duplicates)
	Duplicates    int64         `json:"duplicates"` // boundary re-reads stripped by the seen-set
	Pages         int64         `json:"pages"`
	DrainPages    int64         `json:"drain_pages"`
	PeakSeenKeys  int           `json:"peak_seen_keys"`
	PeakSeenBytes int64         `json:"peak_seen_bytes"`
	Elapsed       time.Duration `json:"elapsed_ns"`
	Buckets       []BucketCount `json:"buckets"` // sorted by room, then bucket
	Checkpoint    *Checkpoint   `json:"checkpoint,omitempty"`
}

// DuplicateRate is Duplicates / RowsRead (0 when nothing was read).
func (r ScanResult) DuplicateRate() float64 {
	if r.RowsRead == 0 {
		return 0
	}
	return float64(r.Duplicates) / float64(r.RowsRead)
}

// ErrBadOrder is returned when a source breaks the PageSource ordering contract; the
// seen-set eviction would be wrong, so the scan refuses to continue.
var ErrBadOrder = errors.New("auditor: page source returned rows out of token order or range")

type counts struct{ unique, dups int64 }

type scanner struct {
	src  PageSource
	opts Options

	// committed state
	buckets            map[BucketKey]*counts
	unique, dups, rows int64
	pages, drainPages  int64
	peakSeen           int
	peakSeenBytes      int64
	priorElapsed       time.Duration

	// current token state (uncommitted)
	hasCur    bool
	cur       int64
	pending   map[BucketKey]*counts
	seen      map[FrameKey]struct{}
	seenBytes int64

	started time.Time
}

// Scan reads all of audio_telemetry through src and counts distinct frames per partition.
//
// Pass the Checkpoint of a previous partial result as resume to continue it; Options.Ranges
// is then taken from the checkpoint. A budget stop returns a partial result and a nil error.
// Cancellation returns a partial result and ctx.Err(); a source error returns a partial
// result and that error. Every partial result carries a Checkpoint.
func Scan(ctx context.Context, src PageSource, opts Options, resume *Checkpoint) (ScanResult, error) {
	opts = opts.withDefaults()
	s := &scanner{
		src:     src,
		opts:    opts,
		buckets: make(map[BucketKey]*counts),
		pending: make(map[BucketKey]*counts),
		seen:    make(map[FrameKey]struct{}),
		started: opts.Now(),
	}
	startRange := 0
	var startFrom int64
	resumed := false
	if resume != nil {
		s.opts.Ranges = resume.Ranges
		startRange, startFrom, resumed = resume.RangeIndex, resume.From, true
		s.rows, s.unique, s.dups = resume.RowsRead, resume.Unique, resume.Duplicates
		s.pages, s.drainPages = resume.Pages, resume.DrainPages
		s.peakSeen, s.peakSeenBytes = resume.PeakSeenKeys, resume.PeakSeenBytes
		s.priorElapsed = resume.Elapsed
		for _, b := range resume.Buckets {
			s.buckets[BucketKey{b.RoomID, b.MinuteBucket}] = &counts{b.Unique, b.Duplicates}
		}
	}

	ranges := SplitRing(s.opts.Ranges)
	for ri := startRange; ri < len(ranges); ri++ {
		r := ranges[ri]
		from := r.Start
		if resumed && ri == startRange {
			from = startFrom
		}
		done, reason, err := s.scanRange(ctx, r, &from)
		if !done {
			return s.result(false, reason, &Checkpoint{RangeIndex: ri, From: from}), err
		}
	}
	return s.result(true, StopComplete, nil), nil
}

// scanRange scans [*from, r.End]. On a stop it leaves *from at the resume position.
func (s *scanner) scanRange(ctx context.Context, r TokenRange, from *int64) (bool, string, error) {
	for {
		if reason, err := s.checkBudget(ctx); reason != "" {
			s.discardPending()
			return false, reason, err
		}
		q := PageQuery{From: *from, To: r.End, Limit: s.opts.PageSize}
		page, err := s.src.Fetch(ctx, q)
		if err != nil {
			s.discardPending()
			return false, stopReasonFor(ctx, err), err
		}
		s.pages++
		if reason, err := s.consume(page.Rows, q); reason != "" {
			s.discardPending()
			return false, reason, err
		}
		s.progress(0)

		if len(page.Rows) < s.opts.PageSize {
			s.commit()
			return true, "", nil
		}
		last := page.Rows[len(page.Rows)-1].Token
		if last != *from {
			// Inclusive resume: the partition at `last` may be cut, read it again.
			*from = last
			continue
		}
		// Full page and no progress: the partition at *from is larger than a page.
		if done, reason, err := s.drain(ctx, *from); !done {
			s.discardPending()
			return false, reason, err
		}
		s.commit()
		if *from == r.End {
			return true, "", nil
		}
		*from++
	}
}

// drain reads every row of the partition at token t with the driver's paging state.
func (s *scanner) drain(ctx context.Context, t int64) (bool, string, error) {
	var state []byte
	for {
		if reason, err := s.checkBudget(ctx); reason != "" {
			return false, reason, err
		}
		q := PageQuery{From: t, To: t, Limit: s.opts.PageSize, PagingState: state, Drain: true}
		page, err := s.src.Fetch(ctx, q)
		if err != nil {
			return false, stopReasonFor(ctx, err), err
		}
		s.pages++
		s.drainPages++
		if reason, err := s.consume(page.Rows, q); reason != "" {
			return false, reason, err
		}
		s.progress(0)
		if len(page.PagingState) == 0 {
			return true, "", nil
		}
		state = page.PagingState
	}
}

func (s *scanner) consume(rows []Row, q PageQuery) (string, error) {
	for _, row := range rows {
		if row.Token < q.From || row.Token > q.To || (s.hasCur && row.Token < s.cur) {
			return StopError, fmt.Errorf("%w: token %d, query [%d, %d], current %d",
				ErrBadOrder, row.Token, q.From, q.To, s.cur)
		}
		if !s.hasCur || row.Token > s.cur {
			s.commit()
			s.hasCur, s.cur = true, row.Token
		}
		s.rows++
		c := s.pending[row.Key.Bucket()]
		if c == nil {
			c = &counts{}
			s.pending[row.Key.Bucket()] = c
		}
		if s.opts.DisableDedupe {
			c.unique++
			continue
		}
		if _, dup := s.seen[row.Key]; dup {
			c.dups++
			continue
		}
		s.seen[row.Key] = struct{}{}
		s.seenBytes += row.Key.approxBytes()
		c.unique++
		if len(s.seen) > s.peakSeen {
			s.peakSeen = len(s.seen)
		}
		if s.seenBytes > s.peakSeenBytes {
			s.peakSeenBytes = s.seenBytes
		}
		if s.opts.MaxSeenKeys > 0 && len(s.seen) > s.opts.MaxSeenKeys {
			return StopMaxSeenKeys, nil
		}
	}
	return "", nil
}

// commit moves the current token's counts into the committed totals and clears the seen-set.
func (s *scanner) commit() {
	for k, c := range s.pending {
		b := s.buckets[k]
		if b == nil {
			b = &counts{}
			s.buckets[k] = b
		}
		b.unique += c.unique
		b.dups += c.dups
		s.unique += c.unique
		s.dups += c.dups
		delete(s.pending, k)
	}
	clear(s.seen)
	s.seenBytes = 0
}

// discardPending drops the current token's counts; a resume will read that partition again.
// Raw rows read for it are kept out of the totals too, so RowsRead = Unique + Duplicates.
func (s *scanner) discardPending() {
	for k, c := range s.pending {
		s.rows -= c.unique + c.dups
		delete(s.pending, k)
	}
	clear(s.seen)
	s.seenBytes = 0
}

func (s *scanner) elapsed() time.Duration { return s.priorElapsed + s.opts.Now().Sub(s.started) }

func (s *scanner) checkBudget(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return StopCancelled, err
	}
	if s.opts.MaxRows > 0 && s.rows >= s.opts.MaxRows {
		return StopMaxRows, nil
	}
	if s.opts.MaxDuration > 0 && s.elapsed() >= s.opts.MaxDuration {
		return StopMaxDuration, nil
	}
	return "", nil
}

func stopReasonFor(ctx context.Context, err error) string {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return StopCancelled
	}
	return StopError
}

func (s *scanner) progress(ri int) {
	if s.opts.OnPage == nil {
		return
	}
	s.opts.OnPage(Progress{
		RangeIndex: ri, Ranges: s.opts.Ranges, Token: s.cur,
		RowsRead: s.rows, Unique: s.unique, Duplicates: s.dups,
		Pages: s.pages, SeenKeys: len(s.seen), ElapsedTime: s.elapsed(),
	})
}

func (s *scanner) result(complete bool, reason string, cp *Checkpoint) ScanResult {
	buckets := make([]BucketCount, 0, len(s.buckets))
	for k, c := range s.buckets {
		buckets = append(buckets, BucketCount{k.RoomID, k.MinuteBucket, c.unique, c.dups})
	}
	sort.Slice(buckets, func(i, j int) bool {
		if buckets[i].RoomID != buckets[j].RoomID {
			return buckets[i].RoomID < buckets[j].RoomID
		}
		return buckets[i].MinuteBucket < buckets[j].MinuteBucket
	})
	res := ScanResult{
		Deduplicated: !s.opts.DisableDedupe,
		Complete:     complete,
		StopReason:   reason,
		RowsRead:     s.rows,
		Unique:       s.unique,
		Duplicates:   s.dups,
		Pages:        s.pages,
		DrainPages:   s.drainPages,
		PeakSeenKeys: s.peakSeen, PeakSeenBytes: s.peakSeenBytes,
		Elapsed: s.elapsed(),
		Buckets: buckets,
	}
	if cp != nil {
		cp.Ranges = s.opts.Ranges
		cp.RowsRead, cp.Unique, cp.Duplicates = res.RowsRead, res.Unique, res.Duplicates
		cp.Pages, cp.DrainPages = res.Pages, res.DrainPages
		cp.PeakSeenKeys, cp.PeakSeenBytes = res.PeakSeenKeys, res.PeakSeenBytes
		cp.Elapsed = res.Elapsed
		cp.Buckets = append([]BucketCount(nil), buckets...)
		res.Checkpoint = cp
	}
	return res
}
