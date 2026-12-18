package telemetry

import (
	"sync/atomic"

	"anti-interrupt/internal/errkind"
)

// Stats are the ingest counters and stage latencies of one telemetry path
// (PROJECT.md §10.1, "Ingest"). All fields are safe for concurrent use. Every
// frame that is generated ends up in exactly one of Acked, Failed or Dropped
// once the writer has shut down:
//
//	Generated == Acked + Failed + Dropped
type Stats struct {
	TicksGenerated atomic.Uint64  // scheduler ticks that produced frames
	TicksDropped   atomic.Uint64  // ticks the scheduler missed (consumer too slow)
	Generated      atomic.Uint64  // frames produced by generators
	Dropped        atomic.Uint64  // frames rejected because the queue was full or closed
	Attempted      atomic.Uint64  // frames sent to the store, counting each retry
	Acked          atomic.Uint64  // frames whose write succeeded
	Failed         atomic.Uint64  // frames whose write failed after all retries
	Retried        atomic.Uint64  // batch retries (attempts after the first)
	Batches        atomic.Uint64  // batches flushed
	BatchErrors    atomic.Uint64  // failed store calls, counting each attempt
	ErrorKinds     errkind.Counts // BatchErrors by kind (unavailable, timeout, ...)

	BatchWait *Histogram // first frame enqueued → batch flushed
	DBWrite   *Histogram // one store call (one attempt)
	BatchSize *Histogram // frames per batch, recorded as µs = frames
}

// NewStats returns zeroed stats with allocated histograms.
func NewStats() *Stats {
	return &Stats{BatchWait: NewHistogram(), DBWrite: NewHistogram(), BatchSize: NewHistogram()}
}

// StatsSnapshot is the serializable view of Stats, for snapshots and the final
// client summary.
type StatsSnapshot struct {
	TicksGenerated uint64          `json:"ticks_generated"`
	TicksDropped   uint64          `json:"ticks_dropped"`
	Generated      uint64          `json:"generated"`
	Dropped        uint64          `json:"dropped"`
	Attempted      uint64          `json:"attempted"`
	Acked          uint64          `json:"acked"`
	Failed         uint64          `json:"failed"`
	Retried        uint64          `json:"retried"`
	Batches        uint64          `json:"batches"`
	BatchErrors    uint64          `json:"batch_errors"`
	ErrorKinds     errkind.Summary `json:"error_kinds"`
	InFlight       uint64          `json:"in_flight"`
	BatchWait      LatencySummary  `json:"batch_wait"`
	DBWrite        LatencySummary  `json:"db_write"`
	BatchSizeP50   uint64          `json:"batch_size_p50"`
	BatchSizeMax   uint64          `json:"batch_size_max"`
}

// Snapshot reads all counters. InFlight is frames generated but not yet
// resolved (queued, batching or being written).
func (s *Stats) Snapshot() StatsSnapshot {
	snap := StatsSnapshot{
		TicksGenerated: s.TicksGenerated.Load(),
		TicksDropped:   s.TicksDropped.Load(),
		Dropped:        s.Dropped.Load(),
		Attempted:      s.Attempted.Load(),
		Acked:          s.Acked.Load(),
		Failed:         s.Failed.Load(),
		Retried:        s.Retried.Load(),
		Batches:        s.Batches.Load(),
		BatchErrors:    s.BatchErrors.Load(),
		ErrorKinds:     s.ErrorKinds.Summary(),
		BatchWait:      s.BatchWait.Summary(),
		DBWrite:        s.DBWrite.Summary(),
	}
	// Read Generated last so InFlight never goes negative.
	snap.Generated = s.Generated.Load()
	if resolved := snap.Acked + snap.Failed + snap.Dropped; snap.Generated > resolved {
		snap.InFlight = snap.Generated - resolved
	}
	bs := s.BatchSize.Summary()
	snap.BatchSizeP50 = uint64(bs.P50.Microseconds())
	snap.BatchSizeMax = uint64(bs.Max.Microseconds())
	return snap
}
