package telemetry

import (
	"math"
	"sync/atomic"
	"time"
)

// Histogram is a lock-free latency histogram with log-spaced buckets from
// 1 µs to ~100 s (about 4 % relative error per bucket). Record is
// allocation-free and safe for concurrent use. Percentiles are computed from
// the raw bucket counts, never from sampled snapshots (PROJECT.md §10.2).
//
// It lives here until a shared internal/metrics package exists; nothing in it
// is telemetry-specific.
type Histogram struct {
	counts [histBuckets]atomic.Uint64
	n      atomic.Uint64
	sum    atomic.Uint64 // microseconds
	min    atomic.Uint64 // microseconds, valid when n > 0
	max    atomic.Uint64 // microseconds
}

const (
	histGrowth  = 1.04
	histBuckets = 470 // 1.04^470 µs ≈ 100 s
)

var histLogGrowth = math.Log(histGrowth)

// NewHistogram returns an empty histogram.
func NewHistogram() *Histogram {
	h := &Histogram{}
	h.min.Store(math.MaxUint64)
	return h
}

func bucketOf(us uint64) int {
	if us <= 1 {
		return 0
	}
	i := int(math.Ceil(math.Log(float64(us)) / histLogGrowth))
	if i >= histBuckets {
		return histBuckets - 1
	}
	return i
}

// bucketUpper is the inclusive upper bound of bucket i, in microseconds.
func bucketUpper(i int) float64 { return math.Pow(histGrowth, float64(i)) }

// Record adds one observation. Negative durations count as zero.
func (h *Histogram) Record(d time.Duration) {
	us := uint64(0)
	if d > 0 {
		us = uint64(d / time.Microsecond)
	}
	h.counts[bucketOf(us)].Add(1)
	h.n.Add(1)
	h.sum.Add(us)
	for {
		cur := h.min.Load()
		if us >= cur || h.min.CompareAndSwap(cur, us) {
			break
		}
	}
	for {
		cur := h.max.Load()
		if us <= cur || h.max.CompareAndSwap(cur, us) {
			break
		}
	}
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 { return h.n.Load() }

// Quantile returns the q-th quantile (0..1). The result is the upper bound of
// the bucket holding the q-th observation, clamped to [min, max], so it is
// exact at the extremes and within one bucket width elsewhere.
func (h *Histogram) Quantile(q float64) time.Duration {
	n := h.n.Load()
	if n == 0 {
		return 0
	}
	q = math.Min(math.Max(q, 0), 1)
	rank := uint64(math.Ceil(q * float64(n)))
	if rank == 0 {
		rank = 1
	}
	var seen uint64
	v := float64(h.max.Load())
	for i := range h.counts {
		seen += h.counts[i].Load()
		if seen >= rank {
			v = bucketUpper(i)
			break
		}
	}
	v = math.Min(math.Max(v, float64(h.min.Load())), float64(h.max.Load()))
	return time.Duration(v) * time.Microsecond
}

// LatencySummary is the serializable view of a Histogram.
type LatencySummary struct {
	Count uint64        `json:"count"`
	Min   time.Duration `json:"min_ns"`
	Mean  time.Duration `json:"mean_ns"`
	P50   time.Duration `json:"p50_ns"`
	P95   time.Duration `json:"p95_ns"`
	P99   time.Duration `json:"p99_ns"`
	Max   time.Duration `json:"max_ns"`
}

// Summary reads the histogram. Under concurrent Record calls the fields are
// individually consistent but may be from slightly different instants.
func (h *Histogram) Summary() LatencySummary {
	n := h.n.Load()
	if n == 0 {
		return LatencySummary{}
	}
	return LatencySummary{
		Count: n,
		Min:   time.Duration(h.min.Load()) * time.Microsecond,
		Mean:  time.Duration(h.sum.Load()/n) * time.Microsecond,
		P50:   h.Quantile(0.50),
		P95:   h.Quantile(0.95),
		P99:   h.Quantile(0.99),
		Max:   time.Duration(h.max.Load()) * time.Microsecond,
	}
}
