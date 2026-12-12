// Package metrics provides allocation-free, race-safe counters and latency
// histograms for the participant runtime. Percentiles are computed from the raw
// histogram (PROJECT.md §10.2), never from periodic snapshots.
package metrics

import (
	"math"
	"sync/atomic"
	"time"
)

// Counter is a monotonically increasing int64.
type Counter struct{ v atomic.Int64 }

func (c *Counter) Inc()        { c.v.Add(1) }
func (c *Counter) Add(n int64) { c.v.Add(n) }
func (c *Counter) Load() int64 { return c.v.Load() }

// Histogram buckets are log-spaced in microseconds: bucket i covers
// (growth^(i-1), growth^i] µs, so the relative error of a percentile is bounded
// by (growth-1) ≈ 4%. 512 buckets reach well past two minutes.
const (
	numBuckets = 512
	growth     = 1.04
)

var logGrowth = math.Log(growth)

// Histogram records durations. The zero value is ready to use.
type Histogram struct {
	buckets [numBuckets]atomic.Uint64
	count   atomic.Uint64
	sumUs   atomic.Uint64
	maxUs   atomic.Uint64
}

func bucketOf(us uint64) int {
	if us <= 1 {
		return 0
	}
	i := int(math.Ceil(math.Log(float64(us)) / logGrowth))
	if i >= numBuckets {
		return numBuckets - 1
	}
	return i
}

func upperBoundUs(i int) float64 { return math.Pow(growth, float64(i)) }

// Observe records one duration. Negative durations count as zero.
func (h *Histogram) Observe(d time.Duration) {
	us := uint64(0)
	if d > 0 {
		us = uint64(d / time.Microsecond)
	}
	h.buckets[bucketOf(us)].Add(1)
	h.count.Add(1)
	h.sumUs.Add(us)
	for {
		cur := h.maxUs.Load()
		if us <= cur || h.maxUs.CompareAndSwap(cur, us) {
			break
		}
	}
}

// Since is shorthand for Observe(time.Since(start)).
func (h *Histogram) Since(start time.Time) { h.Observe(time.Since(start)) }

// Summary is the JSON form of a histogram. All values are milliseconds.
type Summary struct {
	Count  uint64  `json:"count"`
	MeanMs float64 `json:"mean_ms"`
	P50Ms  float64 `json:"p50_ms"`
	P95Ms  float64 `json:"p95_ms"`
	P99Ms  float64 `json:"p99_ms"`
	MaxMs  float64 `json:"max_ms"`
}

// Summary computes percentiles from the bucket counts. A percentile is reported
// as its bucket's upper bound, clamped to the observed maximum.
func (h *Histogram) Summary() Summary {
	var counts [numBuckets]uint64
	var total uint64
	for i := range counts {
		counts[i] = h.buckets[i].Load()
		total += counts[i]
	}
	s := Summary{Count: total}
	if total == 0 {
		return s
	}
	maxUs := float64(h.maxUs.Load())
	s.MaxMs = round3(maxUs / 1000)
	s.MeanMs = round3(float64(h.sumUs.Load()) / float64(total) / 1000)
	pct := func(q float64) float64 {
		rank := uint64(math.Ceil(q * float64(total)))
		if rank == 0 {
			rank = 1
		}
		var seen uint64
		for i, c := range counts {
			seen += c
			if seen >= rank {
				return round3(math.Min(upperBoundUs(i), maxUs) / 1000)
			}
		}
		return s.MaxMs
	}
	s.P50Ms, s.P95Ms, s.P99Ms = pct(0.50), pct(0.95), pct(0.99)
	return s
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }
