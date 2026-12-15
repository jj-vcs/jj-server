// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package stats computes deterministic descriptive statistics, nearest-rank
// percentiles (p50, p95, p99), rates, and bounded reservoir summaries for
// high-volume ingestion and verification telemetry.
package stats

import (
	"math"
	"slices"
	"sync"
)

// Summary holds deterministic descriptive statistics for numeric latency or rate samples.
type Summary struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
}

// Round2 rounds v to two decimal places, returning 0 for NaN or Inf.
func Round2(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

// NearestRankPercentile computes the nearest-rank percentile p in [0, 1] over a
// sorted non-empty slice of float64 samples. Returns 0 for an empty slice.
func NearestRankPercentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if p <= 0 {
		return Round2(sorted[0])
	}
	if p >= 1 {
		return Round2(sorted[n-1])
	}
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return Round2(sorted[idx])
}

// Compute returns deterministic count/min/p50/p95/p99/max/mean statistics without
// mutating samples.
func Compute(samples []float64) Summary {
	if len(samples) == 0 {
		return Summary{}
	}
	ordered := slices.Clone(samples)
	slices.Sort(ordered)
	var sum float64
	for _, v := range ordered {
		sum += v
	}
	return Summary{
		Count: len(ordered),
		Min:   Round2(ordered[0]),
		P50:   NearestRankPercentile(ordered, 0.50),
		P95:   NearestRankPercentile(ordered, 0.95),
		P99:   NearestRankPercentile(ordered, 0.99),
		Max:   Round2(ordered[len(ordered)-1]),
		Mean:  Round2(sum / float64(len(ordered))),
	}
}

// Rate computes count / wallSec rounded to 2 decimals, or 0 when inputs are non-positive.
func Rate(count int64, wallSec float64) float64 {
	if count <= 0 || wallSec <= 0 {
		return 0
	}
	return Round2(float64(count) / wallSec)
}

// DeltaPct computes ((candidate - baseline) / baseline) * 100 when baseline > 0.
func DeltaPct(baseline, candidate float64) (float64, bool) {
	if baseline <= 0 {
		return 0, false
	}
	return Round2(((candidate - baseline) / baseline) * 100.0), true
}

// Speedup computes baseline / candidate (for latency where lower is faster) or
// candidate / baseline when inverted, returning false if denominator <= 0.
func Ratio(numerator, denominator float64) (float64, bool) {
	if denominator <= 0 || numerator <= 0 {
		return 0, false
	}
	return Round2(numerator / denominator), true
}

// KBToMiB converts kibibytes (e.g. Linux /proc/<pid>/status VmRSS) to MiB.
func KBToMiB(kb int64) float64 {
	return Round2(float64(kb) / 1024.0)
}

// BytesToMiB converts raw bytes to MiB rounded to 2 decimals.
func BytesToMiB(b int64) float64 {
	return Round2(float64(b) / (1024.0 * 1024.0))
}

// BytesToGiB converts raw bytes to GiB rounded to 2 decimals.
func BytesToGiB(b int64) float64 {
	return Round2(float64(b) / (1024.0 * 1024.0 * 1024.0))
}

// Recorder is a concurrency-safe bounded latency recorder using deterministic
// stride reservoir sampling so multi-million-RPC runs keep memory O(capacity)
// while tracking exact count, min, max, and mean across every single sample.
type Recorder struct {
	mu       sync.Mutex
	capacity int
	count    int64
	sum      float64
	minVal   float64
	maxVal   float64
	samples  []float64
	rngState uint64
}

// NewRecorder creates a bounded Recorder storing up to capacity representative samples.
func NewRecorder(capacity int) *Recorder {
	if capacity < 1 {
		capacity = 16384
	}
	return &Recorder{
		capacity: capacity,
		samples:  make([]float64, 0, min(capacity, 4096)),
		rngState: 0x9e3779b97f4a7c15,
	}
}

// Record appends one latency measurement in milliseconds.
func (r *Recorder) Record(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 {
		r.minVal = v
		r.maxVal = v
	} else {
		if v < r.minVal {
			r.minVal = v
		}
		if v > r.maxVal {
			r.maxVal = v
		}
	}
	r.count++
	r.sum += v
	if len(r.samples) < r.capacity {
		r.samples = append(r.samples, v)
		return
	}
	// Deterministic SplitMix64 reservoir replacement (Algorithm R).
	r.rngState += 0x9e3779b97f4a7c15
	z := r.rngState
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z = z ^ (z >> 31)
	slot := int(z % uint64(r.count))
	if slot < r.capacity {
		r.samples[slot] = v
	}
}

// Snapshot returns a deterministic Summary of all recorded observations.
func (r *Recorder) Snapshot() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 {
		return Summary{}
	}
	ordered := slices.Clone(r.samples)
	slices.Sort(ordered)
	return Summary{
		Count: int(r.count),
		Min:   Round2(r.minVal),
		P50:   NearestRankPercentile(ordered, 0.50),
		P95:   NearestRankPercentile(ordered, 0.95),
		P99:   NearestRankPercentile(ordered, 0.99),
		Max:   Round2(r.maxVal),
		Mean:  Round2(r.sum / float64(r.count)),
	}
}
