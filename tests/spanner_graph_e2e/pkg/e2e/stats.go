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

package e2e

import (
	"math"
	"slices"
)

// SummaryStats holds deterministic descriptive statistics for numeric samples.
type SummaryStats struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
}

// Round2 rounds v to two decimal places for deterministic JSON and Markdown output.
func Round2(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

// NearestRankPercentile returns the nearest-rank percentile p in [0, 1] for a
// sorted non-empty slice of float64 samples. Returns 0 for empty input.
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

// ComputeStats returns deterministic count/min/p50/p95/max/mean statistics
// without mutating samples.
func ComputeStats(samples []float64) SummaryStats {
	if len(samples) == 0 {
		return SummaryStats{}
	}
	ordered := slices.Clone(samples)
	slices.Sort(ordered)
	var sum float64
	for _, v := range ordered {
		sum += v
	}
	return SummaryStats{
		Count: len(ordered),
		Min:   Round2(ordered[0]),
		P50:   NearestRankPercentile(ordered, 0.50),
		P95:   NearestRankPercentile(ordered, 0.95),
		Max:   Round2(ordered[len(ordered)-1]),
		Mean:  Round2(sum / float64(len(ordered))),
	}
}

// ComputeRate returns count / wallSec rounded to 2 decimals, or 0 if wallSec <= 0.
func ComputeRate(count int, wallSec float64) float64 {
	if count <= 0 || wallSec <= 0 {
		return 0
	}
	return Round2(float64(count) / wallSec)
}

// ComputeCommitOnlyThroughput derives commit-only throughput (excluding sandbox boot
// and teardown overhead) using the max per-worker commit phase wall time.
func ComputeCommitOnlyThroughput(persisted int, workerWallSecs []float64) (float64, float64) {
	if persisted <= 0 || len(workerWallSecs) == 0 {
		return 0, 0
	}
	maxWall := 0.0
	for _, w := range workerWallSecs {
		if w > maxWall {
			maxWall = w
		}
	}
	if maxWall <= 0 {
		return 0, 0
	}
	return Round2(maxWall), ComputeRate(persisted, maxWall)
}

// KBToMiB converts kibibytes (Linux /proc/<pid>/status VmRSS) to MiB.
func KBToMiB(kb int64) float64 {
	return Round2(float64(kb) / 1024.0)
}

// DeltaPct computes ((candidate - baseline) / baseline) * 100 when baseline > 0.
func DeltaPct(baseline, candidate float64) (float64, bool) {
	if baseline <= 0 {
		return 0, false
	}
	return Round2(((candidate - baseline) / baseline) * 100.0), true
}
