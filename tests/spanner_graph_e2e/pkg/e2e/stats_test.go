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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestComputeStatsAndPercentiles(t *testing.T) {
	input := []float64{50, 10, 40, 20, 30, 100, 60, 80, 70, 90}
	orig := slices.Clone(input)
	got := ComputeStats(input)
	if !slices.Equal(input, orig) {
		t.Fatalf("ComputeStats mutated caller input slice")
	}
	if got.Count != 10 || got.Min != 10 || got.P50 != 50 || got.P95 != 100 || got.Max != 100 || got.Mean != 55 {
		t.Errorf("ComputeStats = %+v, want count=10 min=10 p50=50 p95=100 max=100 mean=55", got)
	}

	empty := ComputeStats(nil)
	if empty.Count != 0 || empty.P50 != 0 || empty.P95 != 0 {
		t.Errorf("ComputeStats(nil) = %+v", empty)
	}
	if Round2(math.NaN()) != 0 || Round2(math.Inf(1)) != 0 {
		t.Errorf("Round2 did not guard NaN/Inf")
	}
	if ComputeRate(200, 25.0) != 8.0 {
		t.Errorf("ComputeRate(200, 25) = %v, want 8.0", ComputeRate(200, 25.0))
	}
	if ComputeRate(10, 0) != 0 {
		t.Errorf("ComputeRate(10, 0) != 0")
	}
	if KBToMiB(24576) != 24.0 {
		t.Errorf("KBToMiB(24576) = %v, want 24.0", KBToMiB(24576))
	}
	if pct, ok := DeltaPct(100, 125); !ok || pct != 25.0 {
		t.Errorf("DeltaPct(100, 125) = (%v, %v), want (25, true)", pct, ok)
	}
	if _, ok := DeltaPct(0, 50); ok {
		t.Errorf("DeltaPct(0, 50) ok = true, want false")
	}
}

func TestParseGraphzJSON(t *testing.T) {
	raw := []byte(`{
		"enabled": true,
		"backend": "spanner-graph",
		"graph_name": "JjServerMetadataGraph",
		"database": "instances/default/databases/jjserver",
		"projects": 3,
		"repos": 12,
		"objects": 120,
		"commits": 250,
		"commit_parent_edges": 248,
		"commit_tree_edges": 250,
		"tree_entry_edges": 500,
		"operations": 260,
		"operation_parent_edges": 259,
		"op_heads": 12,
		"workspaces": 4,
		"gql_queries_total": 42,
		"gql_errors_total": 0,
		"gql_p50_ms": 4.25,
		"gql_p95_ms": 12.80
	}`)
	snap, err := ParseGraphzJSON(raw)
	if err != nil {
		t.Fatalf("ParseGraphzJSON failed: %v", err)
	}
	if !snap.Passed || !snap.Enabled || snap.StoreBackend != "spanner-graph" || snap.GraphName != "JjServerMetadataGraph" {
		t.Fatalf("unexpected graphz snapshot: %+v", snap)
	}
	if snap.Commits != 250 || snap.CommitParents != 248 || snap.GQLQueriesTotal != 42 || snap.GQLP95Ms != 12.80 {
		t.Errorf("metric fields mismatch: %+v", snap)
	}

	disabled, err := ParseGraphzJSON([]byte(`{"enabled":false,"backend":"postgres"}`))
	if err != nil {
		t.Fatalf("ParseGraphzJSON disabled failed: %v", err)
	}
	if disabled.Passed {
		t.Errorf("expected enabled=false graphz to fail Passed")
	}
}

func TestBuildGQLQueriesAndRepoKey(t *testing.T) {
	rk := ComputeRepoKeyHex("demo-workload-repo")
	// 8-byte hash prefix (16 hex chars) + 18-byte ASCII string (36 hex chars) = 52 hex chars.
	if len(rk) != 52 {
		t.Fatalf("ComputeRepoKeyHex len = %d, want 52 (%s)", len(rk), rk)
	}

	queries := BuildJjServerGQLQueries(
		"JjServerMetadataGraph",
		"demo-workload",
		"demo-workload-repo",
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"demo-workload-repo/gql-probe",
		"system:serviceaccount:jj-server-system:seed",
	)
	expectedPatterns := map[string][]string{
		"commit_ancestry":        {"GRAPH JjServerMetadataGraph", "-[:PARENT_OF]->{1,64}", "FROM_HEX('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')", "TO_HEX(anc.commit_id)"},
		"op_dag_reachability":    {"-[:HAS_OP_HEAD]->(h:Operation)-[:OP_PARENT_OF]->{0,64}", "FROM_HEX('" + rk + "')"},
		"workspace_tree_objects": {"-[:CHECKED_OUT_COMMIT]->(c:Commit)-[:HAS_ROOT_TREE]->(t:GitObject)-[:CONTAINS_ENTRY]->{1,16}"},
		"owner_project_affinity": {"-[:WORKSPACE_IN_REPO]->(r:Repo)-[:BELONGS_TO_PROJECT]->(p:Project)"},
	}
	for key, wants := range expectedPatterns {
		q := queries[key]
		for _, want := range wants {
			if !strings.Contains(q, want) {
				t.Errorf("query %s missing %q:\n%s", key, want, q)
			}
		}
	}

	metaQ := BuildMetaProvenanceGQLQueries("MetaProvenanceGraph", "projects/demo-workload/commits/abc")
	if !strings.Contains(metaQ["meta_associated_with"], "-[a:ASSOCIATED_WITH]->{1,8}(target:Entity)") ||
		!strings.Contains(metaQ["meta_associated_with"], "ARRAY_LENGTH(a)") {
		t.Errorf("unexpected meta_associated_with query: %s", metaQ["meta_associated_with"])
	}
	if !strings.Contains(metaQ["meta_has_context"], "-[:HAS_CONTEXT]->(c:Context)") {
		t.Errorf("unexpected meta_has_context query: %s", metaQ["meta_has_context"])
	}
}

func TestWriteRawJSONRejectsRepo(t *testing.T) {
	gitRepo := t.TempDir()
	if err := os.Mkdir(filepath.Join(gitRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	if err := WriteRawJSON(filepath.Join(gitRepo, "sub", "bad.json"), map[string]int{"x": 1}); err == nil {
		t.Fatalf("WriteRawJSON allowed repository path")
	}
}
