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

package verify

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

func TestBuildGraphEndpointURLs(t *testing.T) {
	tip := strings.Repeat("A", 40)
	tree := strings.Repeat("B", 40)
	oct := "2CDE51FBD0F310C8A85A9E996215C25293680299"

	tests := []struct {
		name       string
		rawURL     string
		wantPath   string
		wantParams map[string]string
	}{
		{
			name:     "ancestors_default_depth",
			rawURL:   BuildGraphAncestorsURL("http://jj-server-admin:50052/", "linux-proj", tip, 0),
			wantPath: "/graph/ancestors",
			wantParams: map[string]string{
				"project_id": "linux-proj",
				"commit_id":  strings.ToLower(tip),
				"max_depth":  "64",
			},
		},
		{
			name:     "commit_parents",
			rawURL:   BuildGraphCommitParentsURL("jj-server-admin:50052", "linux-proj", oct),
			wantPath: "/graph/commit-parents",
			wantParams: map[string]string{
				"project_id": "linux-proj",
				"commit_id":  strings.ToLower(oct),
			},
		},
		{
			name:     "tree_objects_default_depth",
			rawURL:   BuildGraphTreeObjectsURL("http://jj-server-admin:50052", "linux-proj", tree, 0),
			wantPath: "/graph/tree-objects",
			wantParams: map[string]string{
				"project_id": "linux-proj",
				"tree_id":    strings.ToLower(tree),
				"max_depth":  "16",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u, err := url.Parse(tc.rawURL)
			if err != nil {
				t.Fatalf("url.Parse(%q) unexpected error: %v", tc.rawURL, err)
			}
			if u.Path != tc.wantPath {
				t.Errorf("URL path for %q = %q, want %q", tc.rawURL, u.Path, tc.wantPath)
			}
			gotQ := u.Query()
			for k, wantVal := range tc.wantParams {
				if got := gotQ.Get(k); got != wantVal {
					t.Errorf("query param %q in %q = %q, want %q", k, tc.rawURL, got, wantVal)
				}
			}
		})
	}
}

func TestComputeIDSetSHA256(t *testing.T) {
	if got := ComputeIDSetSHA256(nil); got != "" {
		t.Errorf("ComputeIDSetSHA256(nil) = %q, want empty string", got)
	}
	a := ComputeIDSetSHA256([]string{"bbb", "aaa", "AAA"})
	b := ComputeIDSetSHA256([]string{"aaa", "bbb"})
	if a == "" || a != b {
		t.Errorf("ComputeIDSetSHA256(unsorted/dup) = %q, want %q", a, b)
	}
	c := ComputeIDSetSHA256([]string{"aaa", "ccc"})
	if c == a {
		t.Errorf("ComputeIDSetSHA256(different same-cardinality set) = %q, want distinct from %q", c, a)
	}
}

func TestBenchmarkGraphQueryDefaultsTo15TrialsAndAuth(t *testing.T) {
	var hits atomic.Int32
	wantIDs := []string{
		"1da177e4c3f41524e886b7f1b8a0c1fc7321cac2",
		"2cde51fbd0f310c8a85a9e996215c25293680299",
		"fe6ff8d5d675c01793b9f051d16055dd4aa75244",
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if gotAuth := r.Header.Get("Authorization"); gotAuth != "Bearer test-sa-token" {
			http.Error(w, "missing bearer token", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/graph/tree-objects" {
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
			return
		}
		n := hits.Add(1)
		resp := graphQueryHTTPResponse{
			Backend:  "spanner-graph",
			Query:    "tree_objects",
			QueryMs:  10.0 + float64(n),
			RowCount: len(wantIDs),
			IDs:      wantIDs,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.Backend = config.BackendSpannerGraph
	cfg.AdminServer = srv.URL

	rawURL := BuildGraphTreeObjectsURL(cfg.AdminServer, "linux-proj", strings.Repeat("a", 40), 16)
	got := benchmarkGraphQuery(t.Context(), cfg, grpcwire.StaticToken("test-sa-token"), srv.Client(),
		"workspace_tree_objects_16_hop", "ISO GQL", "/graph/tree-objects", rawURL, 0, true)

	if !got.Passed {
		t.Fatalf("benchmarkGraphQuery() Passed = false (err=%q), want true", got.Error)
	}
	if int(hits.Load()) != DefaultGraphQueryTrials || got.Trials != DefaultGraphQueryTrials || got.LatencyMs.Count != DefaultGraphQueryTrials {
		t.Errorf("benchmarkGraphQuery() trials = (hits=%d trials=%d latCount=%d), want %d",
			hits.Load(), got.Trials, got.LatencyMs.Count, DefaultGraphQueryTrials)
	}
	wantDigest := ComputeIDSetSHA256(wantIDs)
	if got.RowCount != 3 || got.ReachableCount != 3 || got.IDSetSHA256 != wantDigest {
		t.Errorf("benchmarkGraphQuery() = (rows=%d reachable=%d sha=%q), want (3, 3, %q)",
			got.RowCount, got.ReachableCount, got.IDSetSHA256, wantDigest)
	}
	if !slices.Equal(got.SampleValues, wantIDs) {
		t.Errorf("benchmarkGraphQuery() SampleValues = %v, want %v", got.SampleValues, wantIDs)
	}
	// QueryMs values are 11..25 => p50 = 18.0, p95 = 25.0.
	if got.LatencyMs.P50 != 18.0 || got.LatencyMs.P95 != 25.0 {
		t.Errorf("benchmarkGraphQuery() LatencyMs p50/p95 = (%.2f, %.2f), want (18.00, 25.00)",
			got.LatencyMs.P50, got.LatencyMs.P95)
	}
}

func TestBenchmarkGraphQueryFailClosedCases(t *testing.T) {
	t.Run("http_401_unauthorized", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}))
		defer srv.Close()

		cfg := config.DefaultConfig(func(string) string { return "" })
		cfg.AdminServer = srv.URL
		rawURL := BuildGraphAncestorsURL(cfg.AdminServer, "linux-proj", strings.Repeat("a", 40), 64)
		got := benchmarkGraphQuery(t.Context(), cfg, nil, srv.Client(), "commit_ancestry_64_hop", "ISO GQL", "/graph/ancestors", rawURL, 3, false)
		if got.Passed || !strings.Contains(got.Error, "HTTP 401") {
			t.Errorf("benchmarkGraphQuery(401) = (passed=%v err=%q), want failed with HTTP 401", got.Passed, got.Error)
		}
	})

	t.Run("row_count_mismatch", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(graphQueryHTTPResponse{
				Backend:  "postgres",
				Query:    "ancestors",
				QueryMs:  5.0,
				RowCount: 99,
				IDs:      []string{"1da177e4c3f41524e886b7f1b8a0c1fc7321cac2"},
			})
		}))
		defer srv.Close()

		cfg := config.DefaultConfig(func(string) string { return "" })
		cfg.AdminServer = srv.URL
		rawURL := BuildGraphAncestorsURL(cfg.AdminServer, "linux-proj", strings.Repeat("a", 40), 64)
		got := benchmarkGraphQuery(t.Context(), cfg, nil, srv.Client(), "commit_ancestry_64_hop", "Recursive SQL", "/graph/ancestors", rawURL, 2, false)
		if got.Passed || !strings.Contains(got.Error, "row_count=99 != len(ids)=1") {
			t.Errorf("benchmarkGraphQuery(row_count_mismatch) = (passed=%v err=%q), want fail-closed row_count mismatch", got.Passed, got.Error)
		}
	})

	t.Run("id_set_drift_across_trials", func(t *testing.T) {
		var call atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			ids := []string{"1da177e4c3f41524e886b7f1b8a0c1fc7321cac2"}
			if call.Add(1) == 2 {
				ids = []string{"2cde51fbd0f310c8a85a9e996215c25293680299"}
			}
			_ = json.NewEncoder(w).Encode(graphQueryHTTPResponse{
				Backend:  "spanner-graph",
				Query:    "commit_parents",
				QueryMs:  2.5,
				RowCount: len(ids),
				IDs:      ids,
			})
		}))
		defer srv.Close()

		cfg := config.DefaultConfig(func(string) string { return "" })
		cfg.AdminServer = srv.URL
		rawURL := BuildGraphCommitParentsURL(cfg.AdminServer, "linux-proj", strings.Repeat("b", 40))
		got := benchmarkGraphQuery(t.Context(), cfg, nil, srv.Client(), "octopus_merge_fan_in", "ISO GQL", "/graph/commit-parents", rawURL, 3, false)
		if got.Passed || !strings.Contains(got.Error, "id_set_sha256 drift") {
			t.Errorf("benchmarkGraphQuery(drift) = (passed=%v err=%q), want fail-closed drift error", got.Passed, got.Error)
		}
	})

	t.Run("token_from_file_header", func(t *testing.T) {
		tokPath := filepath.Join(t.TempDir(), "jwt.tok")
		if err := os.WriteFile(tokPath, []byte("file-secret-jwt\n"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error: %v", tokPath, err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer file-secret-jwt" {
				http.Error(w, "wrong token", http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(graphQueryHTTPResponse{
				Backend:  "postgres",
				Query:    "commit_parents",
				QueryMs:  3.0,
				RowCount: 1,
				IDs:      []string{"1da177e4c3f41524e886b7f1b8a0c1fc7321cac2"},
			})
		}))
		defer srv.Close()

		cfg := config.DefaultConfig(func(string) string { return "" })
		cfg.AdminServer = srv.URL
		cfg.TokenFile = tokPath
		rawURL := BuildGraphCommitParentsURL(cfg.AdminServer, "linux-proj", strings.Repeat("b", 40))
		got := benchmarkGraphQuery(t.Context(), cfg, nil, srv.Client(), "octopus_merge_fan_in", "Recursive SQL", "/graph/commit-parents", rawURL, 2, false)
		if !got.Passed {
			t.Errorf("benchmarkGraphQuery(TokenFile) Passed = false (err=%q), want true", got.Error)
		}
	})
}

func TestBuildClientUXScriptAndAggregateSamples(t *testing.T) {
	script := BuildClientUXScript("drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h", 0)
	if !strings.Contains(script, "LKR_UX_SAMPLES=5") {
		t.Errorf("BuildClientUXScript(default) missing LKR_UX_SAMPLES=5: %s", script)
	}
	if strings.Contains(script, "exec jj-vfs") {
		t.Errorf("BuildClientUXScript() must not exec jj-vfs inside multi-sample loop")
	}
	if !strings.Contains(script, `--workspace-name "ux-s${s}"`) || !strings.Contains(script, "===LKR_UX_BEGIN===") {
		t.Errorf("BuildClientUXScript() missing per-sample workspace name or delimited output marker")
	}

	samples := []clientUXSample{
		{FUSEMountLatencyMs: 200, StatusLatencyMs: 30, Log50LatencyMs: 50, DiffLatencyMs: 40, LargeBlobReadMs: 400, LargeBlobBytes: 24009174, LargeBlobSHA256: "deadbeef", AgentVmRSSDeltaMiB: 23.0},
		{FUSEMountLatencyMs: 220, StatusLatencyMs: 35, Log50LatencyMs: 55, DiffLatencyMs: 42, LargeBlobReadMs: 420, LargeBlobBytes: 24009174, LargeBlobSHA256: "deadbeef", AgentVmRSSDeltaMiB: 23.2},
		{FUSEMountLatencyMs: 210, StatusLatencyMs: 32, Log50LatencyMs: 52, DiffLatencyMs: 41, LargeBlobReadMs: 410, LargeBlobBytes: 24009174, LargeBlobSHA256: "deadbeef", AgentVmRSSDeltaMiB: 23.1},
		{FUSEMountLatencyMs: 260, StatusLatencyMs: 48, Log50LatencyMs: 70, DiffLatencyMs: 50, LargeBlobReadMs: 480, LargeBlobBytes: 24009174, LargeBlobSHA256: "deadbeef", AgentVmRSSDeltaMiB: 23.5},
		{FUSEMountLatencyMs: 205, StatusLatencyMs: 31, Log50LatencyMs: 51, DiffLatencyMs: 39, LargeBlobReadMs: 405, LargeBlobBytes: 24009174, LargeBlobSHA256: "deadbeef", AgentVmRSSDeltaMiB: 23.1},
	}

	res := ClientUXResult{ClientFlavor: "jj-lite", MountMode: "fuse"}
	if err := aggregateClientUXSamples(samples, DefaultClientUXSamples, 24009174, &res); err != nil {
		t.Fatalf("aggregateClientUXSamples(5 valid) unexpected error: %v", err)
	}
	if !res.Passed || res.Samples != 5 {
		t.Fatalf("aggregateClientUXSamples(5 valid) passed=%v samples=%d, want true/5", res.Passed, res.Samples)
	}
	if res.FUSEMountStatsMs.P50 != 210 || res.FUSEMountStatsMs.P95 != 260 || res.FUSEMountLatencyMs != 210 {
		t.Errorf("FUSEMountStatsMs = %+v (scalar=%.2f), want p50=210 p95=260", res.FUSEMountStatsMs, res.FUSEMountLatencyMs)
	}
	if res.LargeBlobReadStats.P50 != 410 || res.LargeBlobReadStats.P95 != 480 {
		t.Errorf("LargeBlobReadStats = %+v, want p50=410 p95=480", res.LargeBlobReadStats)
	}

	// Short sample count fails closed.
	var shortRes ClientUXResult
	if err := aggregateClientUXSamples(samples[:3], DefaultClientUXSamples, 24009174, &shortRes); err == nil {
		t.Errorf("aggregateClientUXSamples(3 of 5) = nil error, want error")
	}

	// Blob SHA-256 mismatch across samples fails closed.
	badSamples := slices.Clone(samples)
	badSamples[4].LargeBlobSHA256 = "cafebabe"
	var badRes ClientUXResult
	if err := aggregateClientUXSamples(badSamples, DefaultClientUXSamples, 24009174, &badRes); err == nil {
		t.Errorf("aggregateClientUXSamples(sha mismatch) = nil error, want error")
	}
}

func TestGraphLatencySource(t *testing.T) {
	tests := []struct {
		wall, trials int
		want         string
	}{
		{0, 15, GraphLatencySourceServer},
		{15, 15, "client HTTP wall (server query_ms absent)"},
		{2, 15, "mixed: client HTTP wall in 2 of 15 trials (server query_ms absent)"},
		{0, 0, ""},
	}
	for _, tc := range tests {
		if got := GraphLatencySource(tc.wall, tc.trials); got != tc.want {
			t.Errorf("GraphLatencySource(%d, %d) = %q, want %q", tc.wall, tc.trials, got, tc.want)
		}
	}
}
