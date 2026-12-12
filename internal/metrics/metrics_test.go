package metrics

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	var h Histogram
	// 1..100 ms, one sample each: p50≈50, p95≈95, p99≈99.
	for i := 1; i <= 100; i++ {
		h.Observe(time.Duration(i) * time.Millisecond)
	}
	s := h.Summary()
	if s.Count != 100 {
		t.Fatalf("count = %d", s.Count)
	}
	check := func(name string, got, want float64) {
		if math.Abs(got-want)/want > growth-1+1e-9 {
			t.Errorf("%s = %.3f, want %.1f within %.0f%%", name, got, want, (growth-1)*100)
		}
	}
	check("p50", s.P50Ms, 50)
	check("p95", s.P95Ms, 95)
	check("p99", s.P99Ms, 99)
	if s.MaxMs != 100 {
		t.Errorf("max = %v", s.MaxMs)
	}
	check("mean", s.MeanMs, 50.5)
}

func TestHistogramEmptyAndZero(t *testing.T) {
	var h Histogram
	if s := h.Summary(); s.Count != 0 || s.P99Ms != 0 {
		t.Fatalf("empty summary = %+v", s)
	}
	h.Observe(-time.Second)
	h.Observe(0)
	if s := h.Summary(); s.Count != 2 || s.MaxMs != 0 {
		t.Fatalf("zero summary = %+v", s)
	}
}

func TestHistogramConcurrent(t *testing.T) {
	var h Histogram
	var c Counter
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				h.Observe(time.Duration(i) * time.Microsecond)
				c.Inc()
			}
		}()
	}
	wg.Wait()
	if h.Summary().Count != 8000 || c.Load() != 8000 {
		t.Fatalf("lost updates: hist=%d counter=%d", h.Summary().Count, c.Load())
	}
}
