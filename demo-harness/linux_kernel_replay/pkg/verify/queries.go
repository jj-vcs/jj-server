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

// Package verify implements Stage 3 scale verification at ~1.51M commits / ~97k files
// across both Spanner Graph and PostgreSQL:
//  1. Server BatchWrite hash verification + read-back Git SHA-1 OID parity (tip, root, octopus merge)
//  2. Symmetric in-server HTTP `/graph/*` traversals (n=15) with exact SHA-set parity
//  3. Real client UX (n=5 samples: jj-vfs FUSE mount, jj status, jj log -n 50, jj diff, 24 MB blob cold read)
//  4. Zero-AX direct-Substrate audit (0 ax-system resources, demo-agentd exit-code capture,
//     CreateTag warm snapshot clone, and strict EgressPolicy enforcement)
package verify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

const (
	// DefaultGraphQueryTrials is the default trial count per symmetric in-server graph query.
	DefaultGraphQueryTrials = 15
	// DefaultClientUXSamples is the default sample count for Stage 3.3 client UX p50/p95 reporting.
	DefaultClientUXSamples = 5
	// maxGraphQueryResponseBytes bounds HTTP response bodies from /graph/* endpoints while
	// accommodating full ~103k-object Linux tree traversals (~4.5 MiB JSON).
	maxGraphQueryResponseBytes = 64 << 20
)

// QueryBenchmark captures one symmetric in-server HTTP /graph/* traversal benchmark.
type QueryBenchmark struct {
	Name           string        `json:"name"`
	Backend        string        `json:"backend"`
	Language       string        `json:"language"` // "ISO GQL" or "Recursive SQL"
	Endpoint       string        `json:"endpoint,omitempty"`
	Query          string        `json:"query"`
	RowCount       int           `json:"row_count"`
	ReachableCount int64         `json:"reachable_count,omitempty"`
	IDSetSHA256    string        `json:"id_set_sha256,omitempty"`
	SampleValues   []string      `json:"sample_values,omitempty"`
	Trials         int           `json:"trials"`
	LatencyMs      stats.Summary `json:"latency_ms"`
	HTTPLatencyMs  stats.Summary `json:"http_latency_ms,omitempty"`
	// LatencySource states what LatencyMs measures: jj-server query_ms, or client
	// HTTP wall time for trials where the server omitted query_ms.
	LatencySource string `json:"latency_source,omitempty"`
	Passed        bool   `json:"passed"`
	Error         string `json:"error,omitempty"`
}

// graphQueryHTTPResponse mirrors jj-server's GraphQueryResponse JSON schema on /graph/*.
type graphQueryHTTPResponse struct {
	Backend  string   `json:"backend"`
	Query    string   `json:"query"`
	QueryMs  float64  `json:"query_ms"`
	RowCount int      `json:"row_count"`
	IDs      []string `json:"ids"`
}

// BuildGraphAncestorsURL constructs the jj-server GET /graph/ancestors request URL.
func BuildGraphAncestorsURL(adminBaseURL, projectID, commitHex string, maxDepth int) string {
	if maxDepth < 1 {
		maxDepth = 64
	}
	q := url.Values{}
	q.Set("project_id", strings.TrimSpace(projectID))
	q.Set("commit_id", strings.ToLower(strings.TrimSpace(commitHex)))
	q.Set("max_depth", strconv.Itoa(maxDepth))
	return normalizeHTTPBase(adminBaseURL) + "/graph/ancestors?" + q.Encode()
}

// BuildGraphCommitParentsURL constructs the jj-server GET /graph/commit-parents request URL.
func BuildGraphCommitParentsURL(adminBaseURL, projectID, commitHex string) string {
	q := url.Values{}
	q.Set("project_id", strings.TrimSpace(projectID))
	q.Set("commit_id", strings.ToLower(strings.TrimSpace(commitHex)))
	return normalizeHTTPBase(adminBaseURL) + "/graph/commit-parents?" + q.Encode()
}

// BuildGraphTreeObjectsURL constructs the jj-server GET /graph/tree-objects request URL.
func BuildGraphTreeObjectsURL(adminBaseURL, projectID, treeHex string, maxDepth int) string {
	if maxDepth < 1 {
		maxDepth = 16
	}
	q := url.Values{}
	q.Set("project_id", strings.TrimSpace(projectID))
	q.Set("tree_id", strings.ToLower(strings.TrimSpace(treeHex)))
	q.Set("max_depth", strconv.Itoa(maxDepth))
	return normalizeHTTPBase(adminBaseURL) + "/graph/tree-objects?" + q.Encode()
}

// ComputeIDSetSHA256 computes a deterministic lowercase SHA-256 hex digest over the sorted,
// deduplicated set of returned hex object IDs. Returns empty string for an empty set.
func ComputeIDSetSHA256(ids []string) string {
	normalized := normalizeSortedIDs(ids)
	if len(normalized) == 0 {
		return ""
	}
	h := sha256.New()
	for _, id := range normalized {
		_, _ = h.Write([]byte(id))
		_, _ = h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func normalizeSortedIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		if norm := strings.ToLower(strings.TrimSpace(raw)); norm != "" {
			out = append(out, norm)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func normalizeHTTPBase(raw string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return s
	}
	return "http://" + s
}

func resolveGraphBearerToken(ctx context.Context, cfg config.Config, tokSrc grpcwire.TokenSource) (string, error) {
	if tokSrc != nil {
		tok, err := tokSrc.Token(ctx)
		if err != nil {
			return "", fmt.Errorf("fetching bearer token: %v", err)
		}
		return strings.TrimSpace(tok), nil
	}
	if tok := strings.TrimSpace(cfg.BearerToken); tok != "" {
		return tok, nil
	}
	if path := strings.TrimSpace(cfg.TokenFile); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("reading bearer token file %q: %v", path, err)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" {
			return "", fmt.Errorf("bearer token file %q is empty", path)
		}
		return tok, nil
	}
	return "", nil
}

func newGraphHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second
	return &http.Client{Transport: tr}
}

func runGraphHTTPQuery(ctx context.Context, httpClient *http.Client, rawURL, bearerToken string) (graphQueryHTTPResponse, float64, error) {
	qCtx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(qCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return graphQueryHTTPResponse{}, 0, fmt.Errorf("building HTTP request %q: %v", rawURL, err)
	}
	req.Header.Set("Accept", "application/json")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}

	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	t0 := time.Now()
	resp, err := httpClient.Do(req)
	if err != nil {
		return graphQueryHTTPResponse{}, stats.Round2(float64(time.Since(t0).Microseconds()) / 1000.0),
			fmt.Errorf("GET %s failed: %v", rawURL, err)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxGraphQueryResponseBytes+1))
	httpWallMs := stats.Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	if readErr != nil {
		return graphQueryHTTPResponse{}, httpWallMs, fmt.Errorf("reading response from %s: %v", rawURL, readErr)
	}
	if len(body) > maxGraphQueryResponseBytes {
		return graphQueryHTTPResponse{}, httpWallMs, fmt.Errorf("response from %s exceeded %d byte limit", rawURL, maxGraphQueryResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 512 {
			snippet = snippet[:512]
		}
		return graphQueryHTTPResponse{}, httpWallMs, fmt.Errorf("GET %s returned HTTP %d: %s", rawURL, resp.StatusCode, snippet)
	}

	var parsed graphQueryHTTPResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return graphQueryHTTPResponse{}, httpWallMs, fmt.Errorf("decoding JSON from %s: %v", rawURL, err)
	}
	if parsed.RowCount != len(parsed.IDs) {
		return graphQueryHTTPResponse{}, httpWallMs, fmt.Errorf("GET %s returned row_count=%d != len(ids)=%d", rawURL, parsed.RowCount, len(parsed.IDs))
	}
	return parsed, httpWallMs, nil
}

// GraphLatencySourceServer labels LatencyMs measured by jj-server query_ms on every trial.
const GraphLatencySourceServer = "server query_ms"

// GraphLatencySource labels LatencyMs given how many of trials fell back to client
// HTTP wall time because jj-server returned no query_ms.
func GraphLatencySource(wallTrials, trials int) string {
	switch {
	case trials <= 0:
		return ""
	case wallTrials <= 0:
		return GraphLatencySourceServer
	case wallTrials >= trials:
		return "client HTTP wall (server query_ms absent)"
	default:
		return fmt.Sprintf("mixed: client HTTP wall in %d of %d trials (server query_ms absent)", wallTrials, trials)
	}
}

func benchmarkGraphQuery(
	ctx context.Context,
	cfg config.Config,
	tokSrc grpcwire.TokenSource,
	httpClient *http.Client,
	name, lang, endpoint, rawURL string,
	trials int,
	setReachableCount bool,
) QueryBenchmark {
	if trials < 1 {
		trials = DefaultGraphQueryTrials
	}
	qb := QueryBenchmark{
		Name:     name,
		Backend:  cfg.Backend,
		Language: lang,
		Endpoint: endpoint,
		Query:    rawURL,
		Trials:   trials,
	}

	var (
		serverLats  []float64
		httpLats    []float64
		firstDigest string
		firstIDs    []string
		wallTrials  int
	)
	for trial := 1; trial <= trials; trial++ {
		tok, tErr := resolveGraphBearerToken(ctx, cfg, tokSrc)
		if tErr != nil {
			qb.Error = tErr.Error()
			return qb
		}
		resp, httpWallMs, err := runGraphHTTPQuery(ctx, httpClient, rawURL, tok)
		if err != nil {
			qb.Error = err.Error()
			return qb
		}
		sortedIDs := normalizeSortedIDs(resp.IDs)
		digest := ComputeIDSetSHA256(sortedIDs)
		if trial == 1 {
			firstDigest = digest
			firstIDs = sortedIDs
		} else if digest != firstDigest || len(sortedIDs) != len(firstIDs) {
			qb.Error = fmt.Sprintf("trial %d id_set_sha256 drift: got %q (%d rows), want %q (%d rows)",
				trial, digest, len(sortedIDs), firstDigest, len(firstIDs))
			return qb
		}

		srvMs := stats.Round2(resp.QueryMs)
		if resp.QueryMs <= 0 {
			srvMs = httpWallMs
			wallTrials++
		}
		serverLats = append(serverLats, srvMs)
		httpLats = append(httpLats, httpWallMs)
	}

	qb.LatencyMs = stats.Compute(serverLats)
	qb.HTTPLatencyMs = stats.Compute(httpLats)
	qb.LatencySource = GraphLatencySource(wallTrials, len(serverLats))
	qb.RowCount = len(firstIDs)
	qb.IDSetSHA256 = firstDigest
	if setReachableCount {
		qb.ReachableCount = int64(len(firstIDs))
	}
	if len(firstIDs) > 0 {
		qb.SampleValues = firstIDs[:min(len(firstIDs), 5)]
	}
	qb.Passed = qb.RowCount > 0 && qb.IDSetSHA256 != "" && qb.LatencyMs.Count == trials
	if !qb.Passed && qb.Error == "" {
		qb.Error = fmt.Sprintf("graph query %s returned %d rows (digest=%q trials=%d)", name, qb.RowCount, qb.IDSetSHA256, qb.LatencyMs.Count)
	}
	return qb
}
