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

package stats

import (
	"math"
	"sync"
	"testing"
)

func TestComputeSummary(t *testing.T) {
	samples := make([]float64, 100)
	for i := range samples {
		samples[i] = float64(100 - i)
	}
	got := Compute(samples)
	want := Summary{
		Count: 100,
		Min:   1,
		P50:   50,
		P95:   95,
		P99:   99,
		Max:   100,
		Mean:  50.5,
	}
	if got != want {
		t.Errorf("Compute(100..1) = %+v, want %+v", got, want)
	}
	// Verify Compute does not mutate caller slice.
	if samples[0] != 100 || samples[99] != 1 {
		t.Errorf("Compute mutated caller slice: first=%v last=%v, want 100 and 1", samples[0], samples[99])
	}
}

func TestComputeEmptyAndEdgeCases(t *testing.T) {
	if got := Compute(nil); got != (Summary{}) {
		t.Errorf("Compute(nil) = %+v, want zero Summary", got)
	}
	if got := NearestRankPercentile([]float64{42.126}, 0.99); got != 42.13 {
		t.Errorf("NearestRankPercentile([42.126], 0.99) = %v, want 42.13", got)
	}
	if got := Round2(math.NaN()); got != 0 {
		t.Errorf("Round2(NaN) = %v, want 0", got)
	}
	if got := Round2(math.Inf(1)); got != 0 {
		t.Errorf("Round2(+Inf) = %v, want 0", got)
	}
}

func TestRateAndDeltaPct(t *testing.T) {
	if got := Rate(1350000, 3600); got != 375 {
		t.Errorf("Rate(1350000, 3600) = %v, want 375", got)
	}
	if got := Rate(100, 0); got != 0 {
		t.Errorf("Rate(100, 0) = %v, want 0", got)
	}
	pct, ok := DeltaPct(100, 125)
	if !ok || pct != 25 {
		t.Errorf("DeltaPct(100, 125) = (%v, %v), want (25, true)", pct, ok)
	}
	if _, ok := DeltaPct(0, 10); ok {
		t.Errorf("DeltaPct(0, 10) ok = true, want false")
	}
}

func TestRecorderConcurrentBounded(t *testing.T) {
	rec := NewRecorder(256)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 1; i <= 250; i++ {
				rec.Record(float64(worker*250 + i))
			}
		}(g)
	}
	wg.Wait()

	snap := rec.Snapshot()
	if snap.Count != 2000 {
		t.Errorf("Recorder.Snapshot().Count = %d, want 2000", snap.Count)
	}
	if snap.Min != 1 || snap.Max != 2000 {
		t.Errorf("Recorder.Snapshot() min/max = (%v, %v), want (1, 2000)", snap.Min, snap.Max)
	}
	if snap.Mean != 1000.5 {
		t.Errorf("Recorder.Snapshot().Mean = %v, want 1000.5", snap.Mean)
	}
	if snap.P50 < 700 || snap.P50 > 1300 {
		t.Errorf("Recorder.Snapshot().P50 = %v, want within [700, 1300]", snap.P50)
	}
	if snap.P99 < 1750 || snap.P99 > 2000 {
		t.Errorf("Recorder.Snapshot().P99 = %v, want within [1750, 2000]", snap.P99)
	}
}
