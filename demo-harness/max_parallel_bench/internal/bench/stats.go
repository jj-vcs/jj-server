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

package bench

import (
	"math"
	"slices"
)

// Round2 rounds v to two decimal places for deterministic JSON and Markdown output.
func Round2(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*100) / 100
}

// NearestRankPercentile returns the nearest-rank percentile p in [0, 1] for a sorted non-empty slice.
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

// ComputeStats returns deterministic count/min/p50/p95/max/mean without mutating samples.
func ComputeStats(samples []float64) Stats {
	if len(samples) == 0 {
		return Stats{}
	}
	ordered := slices.Clone(samples)
	slices.Sort(ordered)
	var sum float64
	for _, v := range ordered {
		sum += v
	}
	return Stats{
		Count: len(ordered),
		Min:   Round2(ordered[0]),
		P50:   NearestRankPercentile(ordered, 0.50),
		P95:   NearestRankPercentile(ordered, 0.95),
		Max:   Round2(ordered[len(ordered)-1]),
		Mean:  Round2(sum / float64(len(ordered))),
	}
}

// ComputeRate returns count / wallSec rounded to 2 decimals, or 0 if inputs are non-positive.
func ComputeRate(count int, wallSec float64) float64 {
	if count <= 0 || wallSec <= 0 {
		return 0
	}
	return Round2(float64(count) / wallSec)
}

// ComputeRate64 returns count / wallSec rounded to 2 decimals for int64 totals.
func ComputeRate64(count int64, wallSec float64) float64 {
	if count <= 0 || wallSec <= 0 {
		return 0
	}
	return Round2(float64(count) / wallSec)
}

// ComputeCommitOnlyThroughput returns max per-worker commit loop wall seconds and
// logical commit-only throughput (persisted / maxWall), strictly excluding launch/teardown.
func ComputeCommitOnlyThroughput(persisted int, workerCommitWallSecs []float64) (float64, float64) {
	var maxWall float64
	for _, w := range workerCommitWallSecs {
		if w > maxWall {
			maxWall = w
		}
	}
	if maxWall <= 0 || persisted <= 0 {
		return 0, 0
	}
	return Round2(maxWall), ComputeRate(persisted, maxWall)
}

// Ratio returns candidate / baseline rounded to 2 decimals when baseline > 0.
func Ratio(baseline, candidate float64) (float64, bool) {
	if baseline <= 0 {
		return 0, false
	}
	return Round2(candidate / baseline), true
}
