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

package bep

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestParseTestSummaryStatusesAndStringInt64(t *testing.T) {
	tmpDir := t.TempDir()
	failLogPath := filepath.Join(tmpDir, "currency_test.log")
	if err := os.WriteFile(failLogPath, []byte("AssertionError: expected USD 12.50, got USD 12.5\n"), 0o644); err != nil {
		t.Fatalf("write fail log: %v", err)
	}

	stream := strings.Join([]string{
		`{"id":{"started":{}},"started":{"uuid":"11111111-2222-3333-4444-555555555555"}}`,
		// TargetCompleted precedes TestSummary for test targets and should be superseded by TestSummary.
		`{"id":{"targetCompleted":{"label":"//shop/fail:fail_test"}},"completed":{"success":true}}`,
		`{"id":{"testSummary":{"label":"//shop/pass:pass_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"145"}}`,
		fmt.Sprintf(`{"id":{"testSummary":{"label":"//shop/fail:fail_test"}},"testSummary":{"overallStatus":"FAILED","totalRunDurationMillis":290,"failed":[{"name":"test.log","uri":"file://%s"}]}}`, failLogPath),
		`{"id":{"testSummary":{"label":"//shop/flaky:flaky_test"}},"testSummary":{"overallStatus":"FLAKY","totalRunDuration":"0.415s"}}`,
		`{"id":{"testSummary":{"label":"//shop/timeout:timeout_test"}},"testSummary":{"overallStatus":"TIMEOUT","totalRunDurationMillis":"60000"}}`,
		`{"id":{"testSummary":{"label":"//shop/broken:broken_test"}},"testSummary":{"overallStatus":"FAILED_TO_BUILD","totalRunDurationMillis":"0"}}`,
		`{"id":{"testSummary":{"label":"//shop/rbe_err:rbe_err_test"}},"testSummary":{"overallStatus":"REMOTE_FAILURE","totalRunDurationMillis":12}}`,
		`{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsCreated":"25","actionsExecuted":"19","runnerCount":[{"name":"remote cache hit","count":"11"},{"name":"disk cache hit","count":2},{"name":"remote","count":5},{"name":"linux-sandbox","count":"1"},{"name":"local","count":1},{"name":"processwrapper-sandbox","count":1}]}}}`,
	}, "\n")

	summary, err := Parse(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("Parse returned unexpected error: %v", err)
	}

	if summary.InvocationID != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("InvocationID = %q, want UUID", summary.InvocationID)
	}

	wantStats := BuildStats{
		TotalActions:     19,
		RemoteCacheHits:  11,
		RemoteExecutions: 5,
		LocalExecutions:  3,
	}
	if summary.Stats != wantStats {
		t.Fatalf("Stats = %+v, want %+v", summary.Stats, wantStats)
	}

	wantTargets := []TargetResult{
		{Target: "//shop/broken:broken_test", Status: TargetStatusBuildError, Passed: false, DurationMs: 0},
		{Target: "//shop/fail:fail_test", Status: TargetStatusFailed, Passed: false, DurationMs: 290, LogExcerpt: "AssertionError: expected USD 12.50, got USD 12.5\n"},
		{Target: "//shop/flaky:flaky_test", Status: TargetStatusFlaky, Passed: false, DurationMs: 415},
		{Target: "//shop/pass:pass_test", Status: TargetStatusPassed, Passed: true, DurationMs: 145},
		{Target: "//shop/rbe_err:rbe_err_test", Status: TargetStatusFailed, Passed: false, DurationMs: 12},
		{Target: "//shop/timeout:timeout_test", Status: TargetStatusTimeout, Passed: false, DurationMs: 60000},
	}

	if len(summary.TargetResults) != len(wantTargets) {
		t.Fatalf("len(TargetResults) = %d, want %d: %+v", len(summary.TargetResults), len(wantTargets), summary.TargetResults)
	}
	for i, want := range wantTargets {
		if got := summary.TargetResults[i]; got != want {
			t.Errorf("TargetResults[%d] = %+v, want %+v", i, got, want)
		}
	}
}

func TestParseBuildTargetsAndAborted(t *testing.T) {
	inlineStderr := base64.StdEncoding.EncodeToString([]byte("shop/bad/bad.py:4: SyntaxError: invalid syntax"))
	stream := strings.Join([]string{
		`{"id":{"started":{}},"started":{"uuid":"build-uuid-99"}}`,
		// Aspect completion should be ignored so only real target labels appear.
		`{"id":{"targetCompleted":{"label":"//shop/core:core","aspect":"PyLintAspect"}},"completed":{"success":false}}`,
		`{"id":{"targetCompleted":{"label":"//shop/core:core","aspect":""}},"completed":{"success":true}}`,
		fmt.Sprintf(`{"id":{"actionCompleted":{"label":"//shop/bad:bad"}},"action":{"success":false,"stderr":{"name":"stderr","contents":%q}}}`, inlineStderr),
		`{"id":{"targetCompleted":{"label":"//shop/bad:bad"}},"completed":{"success":false}}`,
		`{"id":{"configuredLabel":{"label":"//shop/missing:lib"}},"aborted":{"reason":"ANALYSIS_FAILURE","description":"missing dependency //shop/nope:nope"}}`,
		`{"id":{"targetCompleted":{"label":"//shop/skipped:mac_only"}},"aborted":{"reason":"SKIPPED","description":"target skipped on linux"}}`,
		`{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":6,"runnerCount":[{"name":"remote cache hit","count":4},{"name":"remote","count":2}]}}}`,
	}, "\n")

	summary, err := Parse(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if !summary.Aborted {
		t.Fatalf("expected Aborted = true")
	}

	wantTargets := []TargetResult{
		{
			Target:     "//shop/bad:bad",
			Status:     TargetStatusBuildError,
			Passed:     false,
			LogExcerpt: "shop/bad/bad.py:4: SyntaxError: invalid syntax",
		},
		{
			Target: "//shop/core:core",
			Status: TargetStatusPassed,
			Passed: true,
		},
		{
			Target:     "//shop/missing:lib",
			Status:     TargetStatusBuildError,
			Passed:     false,
			LogExcerpt: "missing dependency //shop/nope:nope",
		},
	}
	if len(summary.TargetResults) != len(wantTargets) {
		t.Fatalf("len(TargetResults) = %d, want %d: %+v", len(summary.TargetResults), len(wantTargets), summary.TargetResults)
	}
	for i, want := range wantTargets {
		if got := summary.TargetResults[i]; got != want {
			t.Errorf("TargetResults[%d] = %+v, want %+v", i, got, want)
		}
	}
}

func TestLogExcerptTruncationPreservesUTF8(t *testing.T) {
	tmpDir := t.TempDir()
	logPath := filepath.Join(tmpDir, "huge.log")

	// Place a 3-byte UTF-8 rune ('€' = E2 82 AC) straddling the 4096-byte boundary:
	// 4094 ASCII bytes + "€" (bytes 4094, 4095, 4096) + trailing text.
	content := strings.Repeat("a", MaxLogExcerptBytes-2) + "€" + strings.Repeat("z", 2048)
	if err := os.WriteFile(logPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write huge log: %v", err)
	}

	stream := fmt.Sprintf(
		`{"id":{"testSummary":{"label":"//shop/utf8:utf8_test"}},"testSummary":{"overallStatus":"FAILED","failed":[{"name":"test.log","uri":%q}]}}`,
		logPath,
	)

	summary, err := Parse(strings.NewReader(stream))
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if len(summary.TargetResults) != 1 {
		t.Fatalf("expected 1 target result, got %d", len(summary.TargetResults))
	}
	excerpt := summary.TargetResults[0].LogExcerpt
	if len(excerpt) > MaxLogExcerptBytes {
		t.Fatalf("len(LogExcerpt) = %d, exceeds %d", len(excerpt), MaxLogExcerptBytes)
	}
	if !utf8.ValidString(excerpt) {
		t.Fatalf("LogExcerpt is not valid UTF-8 after truncation")
	}
	if len(excerpt) != MaxLogExcerptBytes-2 {
		t.Fatalf("len(LogExcerpt) = %d, want %d (partial multi-byte rune trimmed)", len(excerpt), MaxLogExcerptBytes-2)
	}
}

func TestParseEmptyLargeLineAndCorruptBEP(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		summary, err := Parse(strings.NewReader("   \n\n  "))
		if err != nil {
			t.Fatalf("unexpected error on empty stream: %v", err)
		}
		if summary.InvocationID != "" || len(summary.TargetResults) != 0 || summary.Stats != (BuildStats{}) {
			t.Fatalf("unexpected non-empty summary: %+v", summary)
		}
	})

	t.Run("large_line_over_64k", func(t *testing.T) {
		bigPadding := strings.Repeat("x", 128*1024)
		stream := strings.Join([]string{
			`{"id":{"started":{}},"started":{"uuid":"large-line-uuid"}}`,
			fmt.Sprintf(`{"id":{"progress":{"opaqueCount":1}},"progress":{"stdout":%q}}`, bigPadding),
			`{"id":{"testSummary":{"label":"//shop/core:core_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"19"}}`,
		}, "\n")
		summary, err := Parse(strings.NewReader(stream))
		if err != nil {
			t.Fatalf("Parse failed on >64KiB BEP line: %v", err)
		}
		if summary.InvocationID != "large-line-uuid" || len(summary.TargetResults) != 1 || !summary.TargetResults[0].Passed {
			t.Fatalf("unexpected summary: %+v", summary)
		}
	})

	t.Run("corrupt_line_returns_partial_summary_and_error", func(t *testing.T) {
		stream := strings.Join([]string{
			`{"id":{"started":{}},"started":{"uuid":"partial-uuid"}}`,
			`{"id":{"testSummary":{"label":"//shop/ok:ok_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"10"}}`,
			`{"id":{"broken": TRUNCATED_JSON`,
			`{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"3","runnerCount":[{"name":"remote cache hit","count":"3"}]}}}`,
		}, "\n")
		summary, err := Parse(strings.NewReader(stream))
		if err == nil {
			t.Fatalf("expected error for corrupt BEP line, got nil")
		}
		if summary.InvocationID != "partial-uuid" {
			t.Fatalf("InvocationID = %q, want partial-uuid", summary.InvocationID)
		}
		if len(summary.TargetResults) != 1 || summary.TargetResults[0].Target != "//shop/ok:ok_test" {
			t.Fatalf("expected partial target results preserved, got %+v", summary.TargetResults)
		}
		if summary.Stats.RemoteCacheHits != 3 {
			t.Fatalf("expected subsequent buildMetrics parsed, got %+v", summary.Stats)
		}
	})
}

func TestParseServerPIDAndPackagesLoaded(t *testing.T) {
	cases := []struct {
		name         string
		stream       string
		wantPID      int64
		wantPackages int64
		wantReported bool
	}{
		{
			name: "string int64 encoding",
			stream: `{"id":{"started":{}},"started":{"uuid":"inv-a","serverPid":"31337"}}
{"id":{"buildMetrics":{}},"buildMetrics":{"packageMetrics":{"packagesLoaded":"12"}}}`,
			wantPID:      31337,
			wantPackages: 12,
			wantReported: true,
		},
		{
			name: "number encoding with action summary",
			stream: `{"id":{"started":{}},"started":{"uuid":"inv-b","serverPid":77}}
{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"3"},"packageMetrics":{"packagesLoaded":0}}}`,
			wantPID:      77,
			wantPackages: 0,
			wantReported: true,
		},
		{
			name:         "fields absent",
			stream:       `{"id":{"started":{}},"started":{"uuid":"inv-c"}}`,
			wantPID:      0,
			wantPackages: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse(strings.NewReader(tc.stream))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if s.ServerPID != tc.wantPID || (s.PackagesLoaded != nil) != tc.wantReported {
				t.Fatalf("server_pid/packages_loaded = %d/%v, want %d/reported=%v", s.ServerPID, s.PackagesLoaded, tc.wantPID, tc.wantReported)
			}
			if tc.wantReported && *s.PackagesLoaded != tc.wantPackages {
				t.Fatalf("packages_loaded = %d, want %d", *s.PackagesLoaded, tc.wantPackages)
			}
		})
	}
}
