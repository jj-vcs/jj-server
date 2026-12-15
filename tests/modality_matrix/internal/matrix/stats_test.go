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

package matrix

import (
	"math"
	"slices"
	"testing"
)

func TestComputeStats(t *testing.T) {
	tests := []struct {
		name    string
		samples []float64
		want    SummaryStats
	}{
		{
			name:    "empty",
			samples: nil,
			want:    SummaryStats{},
		},
		{
			name:    "single_value",
			samples: []float64{42.567},
			want:    SummaryStats{Count: 1, Min: 42.57, P50: 42.57, P95: 42.57, Max: 42.57, Mean: 42.57},
		},
		{
			name:    "unsorted_twenty_samples",
			samples: []float64{20, 1, 19, 2, 18, 3, 17, 4, 16, 5, 15, 6, 14, 7, 13, 8, 12, 9, 11, 10},
			want:    SummaryStats{Count: 20, Min: 1, P50: 10, P95: 19, Max: 20, Mean: 10.5},
		},
		{
			name:    "odd_sample_count",
			samples: []float64{50.123, 10.456, 30.789, 20.111, 40.999},
			want:    SummaryStats{Count: 5, Min: 10.46, P50: 30.79, P95: 50.12, Max: 50.12, Mean: 30.5},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			orig := slices.Clone(tc.samples)
			got := ComputeStats(tc.samples)
			if got != tc.want {
				t.Errorf("ComputeStats(%v) = %+v, want %+v", tc.samples, got, tc.want)
			}
			if !slices.Equal(tc.samples, orig) {
				t.Errorf("ComputeStats mutated input slice: got %v, want %v", tc.samples, orig)
			}
		})
	}
}

func TestNearestRankPercentileBounds(t *testing.T) {
	sorted := []float64{10, 20, 30, 40, 50}
	tests := []struct {
		name string
		p    float64
		want float64
	}{
		{name: "zero", p: 0, want: 10},
		{name: "negative", p: -0.5, want: 10},
		{name: "p50", p: 0.50, want: 30},
		{name: "p95", p: 0.95, want: 50},
		{name: "one", p: 1.0, want: 50},
		{name: "above_one", p: 1.5, want: 50},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NearestRankPercentile(sorted, tc.p)
			if got != tc.want {
				t.Errorf("NearestRankPercentile(%v, %v) = %v, want %v", sorted, tc.p, got, tc.want)
			}
		})
	}
	if got := NearestRankPercentile(nil, 0.5); got != 0 {
		t.Errorf("NearestRankPercentile(nil, 0.5) = %v, want 0", got)
	}
}

func TestUnitAndRateMath(t *testing.T) {
	if got := ComputeRate(200, 4.0); got != 50.0 {
		t.Errorf("ComputeRate(200, 4.0) = %v, want 50.0", got)
	}
	if got := ComputeRate(200, 0); got != 0 {
		t.Errorf("ComputeRate(200, 0) = %v, want 0", got)
	}
	if got := KBToMiB(24576); got != 24.0 {
		t.Errorf("KBToMiB(24576) = %v, want 24.0", got)
	}
	if got := BytesToMiB(DefaultLinuxLargeBlobBytes); got != 22.9 {
		t.Errorf("BytesToMiB(%d) = %v, want 22.9", DefaultLinuxLargeBlobBytes, got)
	}
	if got := Round2(math.NaN()); got != 0 {
		t.Errorf("Round2(NaN) = %v, want 0", got)
	}
	if got := Round2(math.Inf(1)); got != 0 {
		t.Errorf("Round2(+Inf) = %v, want 0", got)
	}
	delta, ok := DeltaPct(100, 125)
	if !ok || delta != 25.0 {
		t.Errorf("DeltaPct(100, 125) = (%v, %v), want (25.0, true)", delta, ok)
	}
	if _, ok := DeltaPct(0, 50); ok {
		t.Errorf("DeltaPct(0, 50) ok = true, want false")
	}
}
