package loadgen

import (
	"math"
	"sync"
	"time"
)

// Histogram is a log-bucketed latency histogram (about 2% relative error), safe for
// concurrent use and cheap enough to keep for a run of any length.
type Histogram struct {
	mu     sync.Mutex
	counts []int64
	n      int64
	max    time.Duration
}

const (
	histMin    = float64(time.Microsecond)
	histFactor = 1.02
	histBins   = 1100 // 1µs * 1.02^1100 > 60s
)

func NewHistogram() *Histogram { return &Histogram{counts: make([]int64, histBins)} }

func bin(d time.Duration) int {
	if float64(d) <= histMin {
		return 0
	}
	b := int(math.Log(float64(d)/histMin) / math.Log(histFactor))
	if b >= histBins {
		return histBins - 1
	}
	return b
}

// Record adds one observation.
func (h *Histogram) Record(d time.Duration) {
	h.mu.Lock()
	h.counts[bin(d)]++
	h.n++
	if d > h.max {
		h.max = d
	}
	h.mu.Unlock()
}

// Quantile returns the q-th quantile (0..1) in milliseconds.
func (h *Histogram) Quantile(q float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.n == 0 {
		return 0
	}
	target := int64(math.Ceil(q * float64(h.n)))
	var seen int64
	for i, c := range h.counts {
		seen += c
		if seen >= target {
			upper := histMin * math.Pow(histFactor, float64(i+1))
			return math.Min(upper, float64(h.max)) / float64(time.Millisecond)
		}
	}
	return float64(h.max) / float64(time.Millisecond)
}

// Max returns the largest observation in milliseconds.
func (h *Histogram) Max() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return float64(h.max) / float64(time.Millisecond)
}

// Count returns the number of observations.
func (h *Histogram) Count() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.n
}
