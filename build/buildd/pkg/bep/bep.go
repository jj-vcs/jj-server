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

// Package bep parses newline-delimited Bazel Build Event Protocol (BEP) JSON streams.
package bep

import (
	"bufio"
	"cmp"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// TargetStatus values match jjserver.build.v1.TargetStatus enum names.
	TargetStatusUnspecified = "TARGET_STATUS_UNSPECIFIED"
	TargetStatusPassed      = "TARGET_STATUS_PASSED"
	TargetStatusFailed      = "TARGET_STATUS_FAILED"
	TargetStatusFlaky       = "TARGET_STATUS_FLAKY"
	TargetStatusTimeout     = "TARGET_STATUS_TIMEOUT"
	TargetStatusBuildError  = "TARGET_STATUS_BUILD_ERROR"

	// MaxLogExcerptBytes caps per-target failure log excerpts to 4 KiB.
	MaxLogExcerptBytes = 4096

	// maxScannerTokenBytes allows large BEP lines (such as NamedSetOfFiles or OptionsParsed)
	// up to 32 MiB without failing bufio.Scanner.
	maxScannerTokenBytes = 32 * 1024 * 1024
)

// TargetResult captures the terminal outcome of one Bazel target.
type TargetResult struct {
	Target     string `json:"target"`
	Status     string `json:"status"`
	Passed     bool   `json:"passed"`
	DurationMs int64  `json:"duration_ms"`
	LogExcerpt string `json:"log_excerpt"`
}

// BuildStats captures action execution and cache hit counts from buildMetrics.
type BuildStats struct {
	TotalActions     int64 `json:"total_actions"`
	RemoteCacheHits  int64 `json:"remote_cache_hits"`
	RemoteExecutions int64 `json:"remote_executions"`
	LocalExecutions  int64 `json:"local_executions"`
}

// Summary holds the extracted telemetry and target outcomes from a BEP stream.
type Summary struct {
	InvocationID string `json:"invocation_id"`
	// ServerPID is BuildStarted.server_pid. The same PID on consecutive
	// invocations of one builder shows that Bazel reused its server (E8).
	ServerPID int64 `json:"server_pid"`
	// PackagesLoaded is buildMetrics.packageMetrics.packagesLoaded: 0 on a
	// warm server with an unchanged package graph, nil when the stream has no
	// packageMetrics (proto3 JSON drops a zero, so nil does not mean warm).
	PackagesLoaded   *int64         `json:"packages_loaded,omitempty"`
	Stats            BuildStats     `json:"stats"`
	TargetResults    []TargetResult `json:"target_results"`
	Aborted          bool           `json:"aborted"`
	AbortDescription string         `json:"abort_description,omitempty"`
}

// FlexInt64 unmarshals protobuf int64/int32 fields serialized as either JSON strings ("42")
// or JSON numbers (42).
type FlexInt64 int64

// UnmarshalJSON implements json.Unmarshaler.
func (f *FlexInt64) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "" || s == "null" {
		*f = 0
		return nil
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = strings.TrimSpace(s[1 : len(s)-1])
		if s == "" {
			*f = 0
			return nil
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid integer %s: %w", string(b), err)
	}
	*f = FlexInt64(v)
	return nil
}

type rawBuildEvent struct {
	ID           rawBuildEventID  `json:"id"`
	Started      *rawBuildStarted `json:"started"`
	Action       *rawAction       `json:"action"`
	Completed    *rawCompleted    `json:"completed"`
	TestSummary  *rawTestSummary  `json:"testSummary"`
	Aborted      *rawAborted      `json:"aborted"`
	BuildMetrics *rawBuildMetrics `json:"buildMetrics"`
}

type rawBuildEventID struct {
	TargetCompleted   *rawLabelAspectID `json:"targetCompleted"`
	TargetConfigured  *rawLabelAspectID `json:"targetConfigured"`
	ActionCompleted   *rawLabelID       `json:"actionCompleted"`
	ConfiguredLabel   *rawLabelID       `json:"configuredLabel"`
	UnconfiguredLabel *rawLabelID       `json:"unconfiguredLabel"`
	TestSummary       *rawLabelID       `json:"testSummary"`
	TestResult        *rawLabelID       `json:"testResult"`
}

type rawLabelAspectID struct {
	Label  string `json:"label"`
	Aspect string `json:"aspect"`
}

type rawLabelID struct {
	Label string `json:"label"`
}

type rawBuildStarted struct {
	UUID      string    `json:"uuid"`
	ServerPID FlexInt64 `json:"serverPid"`
}

type rawFile struct {
	Name     string `json:"name"`
	URI      string `json:"uri"`
	Contents string `json:"contents"`
}

type rawAction struct {
	Success bool     `json:"success"`
	Label   string   `json:"label"`
	Stdout  *rawFile `json:"stdout"`
	Stderr  *rawFile `json:"stderr"`
}

type rawFailureDetail struct {
	Message string `json:"message"`
}

type rawCompleted struct {
	Success       bool              `json:"success"`
	FailureDetail *rawFailureDetail `json:"failureDetail"`
}

type rawTestSummary struct {
	OverallStatus          string    `json:"overallStatus"`
	TotalRunDurationMillis FlexInt64 `json:"totalRunDurationMillis"`
	TotalRunDuration       string    `json:"totalRunDuration"`
	Failed                 []rawFile `json:"failed"`
}

type rawAborted struct {
	Reason      string `json:"reason"`
	Description string `json:"description"`
}

type rawBuildMetrics struct {
	ActionSummary  *rawActionSummary  `json:"actionSummary"`
	PackageMetrics *rawPackageMetrics `json:"packageMetrics"`
}

type rawPackageMetrics struct {
	PackagesLoaded FlexInt64 `json:"packagesLoaded"`
}

type rawActionSummary struct {
	ActionsCreated  FlexInt64        `json:"actionsCreated"`
	ActionsExecuted FlexInt64        `json:"actionsExecuted"`
	RemoteCacheHits FlexInt64        `json:"remoteCacheHits"`
	RunnerCount     []rawRunnerCount `json:"runnerCount"`
}

type rawRunnerCount struct {
	Name     string    `json:"name"`
	Count    FlexInt64 `json:"count"`
	ExecKind string    `json:"execKind"`
}

// ParseFile opens a newline-delimited BEP JSON file and parses its events.
func ParseFile(path string) (*Summary, error) {
	f, err := os.Open(path)
	if err != nil {
		return &Summary{TargetResults: []TargetResult{}}, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads newline-delimited BEP JSON events from r. If one or more lines contain
// malformed JSON, Parse continues scanning remaining lines and returns both the partial
// Summary and a joined parse error.
func Parse(r io.Reader) (*Summary, error) {
	summary := &Summary{
		TargetResults: []TargetResult{},
	}
	if r == nil {
		return summary, nil
	}

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), maxScannerTokenBytes)

	targets := make(map[string]TargetResult)
	hasTestSummary := make(map[string]bool)
	failedActionLogs := make(map[string]string)

	var parseErrs []error
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		var ev rawBuildEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			parseErrs = append(parseErrs, fmt.Errorf("bep line %d: %w", lineNum, err))
			continue
		}

		if ev.Started != nil {
			if ev.Started.UUID != "" {
				summary.InvocationID = ev.Started.UUID
			}
			if ev.Started.ServerPID > 0 {
				summary.ServerPID = int64(ev.Started.ServerPID)
			}
		}

		if ev.Action != nil && !ev.Action.Success {
			lbl := ""
			if ev.ID.ActionCompleted != nil {
				lbl = ev.ID.ActionCompleted.Label
			}
			if lbl == "" {
				lbl = ev.Action.Label
			}
			if lbl != "" && failedActionLogs[lbl] == "" {
				if excerpt := readActionFailureExcerpt(ev.Action); excerpt != "" {
					failedActionLogs[lbl] = excerpt
				}
			}
		}

		if ev.Completed != nil && ev.ID.TargetCompleted != nil {
			if ev.ID.TargetCompleted.Label != "" && ev.ID.TargetCompleted.Aspect == "" {
				lbl := ev.ID.TargetCompleted.Label
				if !hasTestSummary[lbl] {
					if ev.Completed.Success {
						// Do not overwrite an earlier failure/abort on the same label.
						if prev, exists := targets[lbl]; !exists || prev.Passed {
							targets[lbl] = TargetResult{
								Target: lbl,
								Status: TargetStatusPassed,
								Passed: true,
							}
						}
					} else {
						excerpt := failedActionLogs[lbl]
						if excerpt == "" && ev.Completed.FailureDetail != nil {
							excerpt = TruncateUTF8(ev.Completed.FailureDetail.Message, MaxLogExcerptBytes)
						}
						targets[lbl] = TargetResult{
							Target:     lbl,
							Status:     TargetStatusBuildError,
							Passed:     false,
							LogExcerpt: excerpt,
						}
					}
				}
			}
		}

		if ev.TestSummary != nil && ev.ID.TestSummary != nil && ev.ID.TestSummary.Label != "" {
			lbl := ev.ID.TestSummary.Label
			hasTestSummary[lbl] = true
			status, passed := mapTestStatus(ev.TestSummary.OverallStatus)
			durMs := int64(ev.TestSummary.TotalRunDurationMillis)
			if durMs == 0 && ev.TestSummary.TotalRunDuration != "" {
				if d, err := time.ParseDuration(ev.TestSummary.TotalRunDuration); err == nil {
					durMs = d.Milliseconds()
				}
			}
			var excerpt string
			if !passed || len(ev.TestSummary.Failed) > 0 {
				excerpt = readFirstFileExcerpt(ev.TestSummary.Failed)
			}
			if excerpt == "" && status == TargetStatusBuildError {
				excerpt = failedActionLogs[lbl]
			}
			targets[lbl] = TargetResult{
				Target:     lbl,
				Status:     status,
				Passed:     passed,
				DurationMs: durMs,
				LogExcerpt: excerpt,
			}
		}

		if ev.Aborted != nil && !isBenignAbortReason(ev.Aborted.Reason) {
			summary.Aborted = true
			if summary.AbortDescription == "" && ev.Aborted.Description != "" {
				summary.AbortDescription = TruncateUTF8(ev.Aborted.Description, MaxLogExcerptBytes)
			}
			if lbl, isAspect := extractAbortedLabel(ev.ID); lbl != "" && !isAspect && !hasTestSummary[lbl] {
				status := TargetStatusBuildError
				if ev.Aborted.Reason == "TIME_OUT" {
					status = TargetStatusTimeout
				}
				excerpt := TruncateUTF8(ev.Aborted.Description, MaxLogExcerptBytes)
				if excerpt == "" {
					excerpt = failedActionLogs[lbl]
				}
				targets[lbl] = TargetResult{
					Target:     lbl,
					Status:     status,
					Passed:     false,
					LogExcerpt: excerpt,
				}
			}
		}

		if ev.BuildMetrics != nil && ev.BuildMetrics.ActionSummary != nil {
			summary.Stats = extractActionStats(ev.BuildMetrics.ActionSummary)
		}
		if ev.BuildMetrics != nil && ev.BuildMetrics.PackageMetrics != nil {
			n := int64(ev.BuildMetrics.PackageMetrics.PackagesLoaded)
			summary.PackagesLoaded = &n
		}
	}

	if err := scanner.Err(); err != nil {
		parseErrs = append(parseErrs, fmt.Errorf("bep scan: %w", err))
	}

	results := make([]TargetResult, 0, len(targets))
	for _, tr := range targets {
		if !tr.Passed && tr.LogExcerpt == "" {
			if excerpt := failedActionLogs[tr.Target]; excerpt != "" {
				tr.LogExcerpt = excerpt
			}
		}
		results = append(results, tr)
	}
	slices.SortFunc(results, func(a, b TargetResult) int {
		return cmp.Compare(a.Target, b.Target)
	})
	summary.TargetResults = results

	return summary, errors.Join(parseErrs...)
}

func mapTestStatus(overallStatus string) (status string, passed bool) {
	switch strings.ToUpper(strings.TrimSpace(overallStatus)) {
	case "PASSED":
		return TargetStatusPassed, true
	case "FLAKY":
		return TargetStatusFlaky, false
	case "TIMEOUT":
		return TargetStatusTimeout, false
	case "FAILED_TO_BUILD":
		return TargetStatusBuildError, false
	case "FAILED", "REMOTE_FAILURE":
		return TargetStatusFailed, false
	default:
		return TargetStatusFailed, false
	}
}

func isBenignAbortReason(reason string) bool {
	switch strings.ToUpper(strings.TrimSpace(reason)) {
	case "SKIPPED", "NO_ANALYZE", "NO_BUILD":
		return true
	default:
		return false
	}
}

func extractAbortedLabel(id rawBuildEventID) (label string, isAspect bool) {
	switch {
	case id.TargetCompleted != nil && id.TargetCompleted.Label != "":
		return id.TargetCompleted.Label, id.TargetCompleted.Aspect != ""
	case id.TargetConfigured != nil && id.TargetConfigured.Label != "":
		return id.TargetConfigured.Label, id.TargetConfigured.Aspect != ""
	case id.ConfiguredLabel != nil && id.ConfiguredLabel.Label != "":
		return id.ConfiguredLabel.Label, false
	case id.UnconfiguredLabel != nil && id.UnconfiguredLabel.Label != "":
		return id.UnconfiguredLabel.Label, false
	case id.TestSummary != nil && id.TestSummary.Label != "":
		return id.TestSummary.Label, false
	case id.TestResult != nil && id.TestResult.Label != "":
		return id.TestResult.Label, false
	default:
		return "", false
	}
}

func extractActionStats(as *rawActionSummary) BuildStats {
	var stats BuildStats
	var runnerTotal int64

	for _, rc := range as.RunnerCount {
		c := int64(rc.Count)
		if c <= 0 {
			continue
		}
		runnerTotal += c
		switch strings.ToLower(strings.TrimSpace(rc.Name)) {
		case "remote cache hit":
			stats.RemoteCacheHits += c
		case "disk cache hit":
			// Local disk cache hits are intentionally excluded from remote_cache_hits.
		case "remote":
			stats.RemoteExecutions += c
		case "local", "linux-sandbox", "processwrapper-sandbox", "darwin-sandbox":
			stats.LocalExecutions += c
		}
	}

	if stats.RemoteCacheHits == 0 && len(as.RunnerCount) == 0 && as.RemoteCacheHits > 0 {
		stats.RemoteCacheHits = int64(as.RemoteCacheHits)
	}

	stats.TotalActions = int64(as.ActionsExecuted)
	if stats.TotalActions == 0 && runnerTotal > 0 {
		stats.TotalActions = runnerTotal
	}
	return stats
}

func readActionFailureExcerpt(a *rawAction) string {
	if a.Stderr != nil {
		if s := readFileExcerpt(*a.Stderr); s != "" {
			return s
		}
	}
	if a.Stdout != nil {
		if s := readFileExcerpt(*a.Stdout); s != "" {
			return s
		}
	}
	return ""
}

func readFirstFileExcerpt(files []rawFile) string {
	for _, f := range files {
		if s := readFileExcerpt(f); s != "" {
			return s
		}
	}
	return ""
}

func readFileExcerpt(f rawFile) string {
	if f.URI != "" {
		if path, ok := localPathFromURI(f.URI); ok {
			if file, err := os.Open(path); err == nil {
				buf, readErr := io.ReadAll(io.LimitReader(file, MaxLogExcerptBytes))
				_ = file.Close()
				if readErr == nil && len(buf) > 0 {
					return TruncateUTF8(string(buf), MaxLogExcerptBytes)
				}
			}
		}
	}
	if f.Contents != "" {
		if decoded, err := base64.StdEncoding.DecodeString(f.Contents); err == nil && len(decoded) > 0 {
			return TruncateUTF8(string(decoded), MaxLogExcerptBytes)
		}
	}
	return ""
}

func localPathFromURI(raw string) (string, bool) {
	if strings.HasPrefix(raw, "file://") {
		u, err := url.Parse(raw)
		if err != nil || u.Path == "" {
			return "", false
		}
		return u.Path, true
	}
	if strings.Contains(raw, "://") {
		return "", false
	}
	return raw, true
}

// TruncateUTF8 sanitizes invalid UTF-8 sequences and truncates s to at most maxBytes
// without splitting multi-byte UTF-8 runes.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || s == "" {
		return ""
	}
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= maxBytes {
		return s
	}
	b := []byte(s)[:maxBytes]
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[:len(b)-1]
	}
	return string(b)
}
