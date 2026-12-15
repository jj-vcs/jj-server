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
	"errors"
	"os/exec"
	"strings"
	"testing"
)

const failedBuildPayload = `entrypoint.sh: client_mode=jj-lite bin=/usr/local/bin/jj-lite
E2E_TEST_FAILED rc=1 stdout='{"passed":false}' stderr='Error: remote tests failed\n'
===MATRIX_JSON_BEGIN===
{"edit_commit_wall_sec": 0.084, "build_test_wall_sec": 13.648, "commit_oid": "d537a570b6a00f21f2d904d081d1adfc3f0cdee7", "build_invocation_id": "d27b8829-f1d8-47eb-924f-accf5ff07b02", "build_passed": false, "build_total_actions": 0, "build_warm_tag_used": "", "build_portal_url": "http://bazel-build-portal/x", "build_target_results": [{"target": "//shop/core:core_test", "status": "FAILED_TO_BUILD", "passed": false, "duration_ms": 0, "log_excerpt": "ERROR: no such package '@rules_python//python'"}], "build_stderr_tail": "Error: remote tests failed\n"}
===MATRIX_JSON_END===
`

func TestApplyE2EScriptOutputKeepsPayloadWhenBuildFails(t *testing.T) {
	var res E2EWorkflowResult
	ok := applyE2EScriptOutput(&res, SandboxOutcome{
		Err:            errors.New("k8s Pod mx-kl-e2e failed (phase=Failed exit=1)"),
		CombinedOutput: failedBuildPayload,
	})
	if !ok {
		t.Fatalf("applyE2EScriptOutput() = false, want true (payload present); err=%q", res.Error)
	}
	if res.CommitOID != "d537a570b6a00f21f2d904d081d1adfc3f0cdee7" {
		t.Errorf("CommitOID = %q, want the payload commit", res.CommitOID)
	}
	if res.BuildTestWallSec != 13.65 || res.EditCommitWallSec != 0.08 {
		t.Errorf("walls = edit %v build %v, want 0.08 / 13.65", res.EditCommitWallSec, res.BuildTestWallSec)
	}
	if res.BuildPassed {
		t.Errorf("BuildPassed = true, want false")
	}
	if res.BuildInvocationID != "d27b8829-f1d8-47eb-924f-accf5ff07b02" {
		t.Errorf("BuildInvocationID = %q", res.BuildInvocationID)
	}
	if len(res.BuildTargetResults) != 1 || res.BuildTargetResults[0].Status != "FAILED_TO_BUILD" {
		t.Fatalf("BuildTargetResults = %+v, want one FAILED_TO_BUILD entry", res.BuildTargetResults)
	}
	for _, want := range []string{"phase=Failed", "build_passed=false", "total_actions=0", "d27b8829", "no such package"} {
		if !strings.Contains(res.Error, want) {
			t.Errorf("Error = %q, missing %q", res.Error, want)
		}
	}
	if res.Passed {
		t.Errorf("Passed = true after a failed build, want false")
	}
}

func TestApplyE2EScriptOutputWithoutPayloadStops(t *testing.T) {
	var res E2EWorkflowResult
	tail := strings.Repeat("x", 3000) + "jj-vfs error: unshare failed"
	ok := applyE2EScriptOutput(&res, SandboxOutcome{
		Err:            errors.New("k8s Pod failed (phase=Failed exit=1)"),
		CombinedOutput: tail,
	})
	if ok {
		t.Fatalf("applyE2EScriptOutput() = true without payload, want false")
	}
	if !strings.Contains(res.Error, "unshare failed") || !strings.Contains(res.Error, "phase=Failed") {
		t.Errorf("Error = %q, want pod error plus output tail", res.Error)
	}

	var res2 E2EWorkflowResult
	if applyE2EScriptOutput(&res2, SandboxOutcome{CombinedOutput: "no markers"}) {
		t.Fatalf("applyE2EScriptOutput() = true for unparsable success output, want false")
	}
	if !strings.HasPrefix(res2.Error, "parsing e2e JSON") {
		t.Errorf("Error = %q, want parsing error", res2.Error)
	}

	var res3 E2EWorkflowResult
	if applyE2EScriptOutput(&res3, SandboxOutcome{CombinedOutput: "===MATRIX_JSON_BEGIN===\n{\"build_passed\": true}\n===MATRIX_JSON_END===\n"}) {
		t.Fatalf("applyE2EScriptOutput() = true with empty commit_oid, want false")
	}
	if !strings.Contains(res3.Error, "empty commit_oid") {
		t.Errorf("Error = %q, want empty commit_oid error", res3.Error)
	}
}

func TestApplyE2EScriptOutputSuccess(t *testing.T) {
	var res E2EWorkflowResult
	out := "===MATRIX_JSON_BEGIN===\n" +
		`{"edit_commit_wall_sec": 0.08, "build_test_wall_sec": 7.38, "commit_oid": "ad7c762a9d6b0c0e233a4c74c09216f8946f33c5", "build_invocation_id": "inv", "build_passed": true, "build_total_actions": 12, "build_warm_tag_used": "bazel-warm-e80a37188972", "build_target_results": [{"target": "//shop/core:core_test", "status": "PASSED", "passed": true, "duration_ms": 900}]}` +
		"\n===MATRIX_JSON_END===\n"
	if !applyE2EScriptOutput(&res, SandboxOutcome{CombinedOutput: out}) {
		t.Fatalf("applyE2EScriptOutput() = false, err=%q", res.Error)
	}
	if res.Error != "" || !res.BuildPassed || res.BuildTotalActions != 12 || res.BuildWarmTagUsed != "bazel-warm-e80a37188972" {
		t.Errorf("res = %+v, want clean passing build with 12 actions and warm tag", res)
	}
}

func TestBuildE2EWorkflowScriptCapturesTestJSON(t *testing.T) {
	spec, err := ParseModality(CellK8sJJLite)
	if err != nil {
		t.Fatal(err)
	}
	script := buildE2EWorkflowScript(spec, CellRunConfig{RunID: "mxunit", DemoTestTarget: "//shop/core:core_test"})
	if strings.Contains(script, "%!") {
		t.Fatalf("script has fmt verb artifacts: %q", script)
	}
	for _, want := range []string{`"build_target_results": target_results`, `"build_total_actions"`, `"build_warm_tag_used"`, `stdout={tp.stdout[-4000:]!r}`} {
		if !strings.Contains(script, want) {
			t.Errorf("script missing %q", want)
		}
	}
	start := strings.Index(script, "python3 - <<'PY'\n")
	end := strings.Index(script, "\nPY\n")
	if start < 0 || end < start {
		t.Fatalf("could not locate embedded Python in script")
	}
	py := script[start+len("python3 - <<'PY'\n") : end]
	python, lookErr := exec.LookPath("python3")
	if lookErr != nil {
		t.Skip("python3 not on PATH; skipping embedded Python syntax check")
	}
	cmd := exec.Command(python, "-c", "import ast,sys; ast.parse(sys.stdin.read())")
	cmd.Stdin = strings.NewReader(py)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("embedded e2e Python does not parse: %v\n%s", err, out)
	}
}

func TestE2EBuilderLabel(t *testing.T) {
	cases := []struct {
		in   E2EWorkflowResult
		want string
	}{
		{E2EWorkflowResult{BuildWarmTagUsed: "bazel-warm-e80a37188972", BuildTotalActions: 12}, "warm `bazel-warm-e80a37188972`, 12 actions"},
		{E2EWorkflowResult{BuildTotalActions: 40, BuildTargetResults: []E2EBuildTargetResult{{Target: "//a:b", Passed: true}}}, "cold builder, 40 actions"},
		{E2EWorkflowResult{BuildInvocationID: "legacy"}, "builder unrecorded"},
	}
	for _, tc := range cases {
		if got := e2eBuilderLabel(tc.in); got != tc.want {
			t.Errorf("e2eBuilderLabel(%+v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func partialTestCell(t *testing.T, id string) *CellResult {
	t.Helper()
	return buildCellInputForFormatTest(t, id, 400, 120.0, 28.0, 45.0, 220.0, 8.5, 4.2, 12.5)
}

func TestApplyRequestedCellsSingleCellDefersCrossCellParity(t *testing.T) {
	spec, _ := ParseModality(CellSubstrateJJLite)
	cells := map[string]*CellResult{CellSubstrateJJLite: partialTestCell(t, CellSubstrateJJLite)}
	summary := BuildMatrixSummaryWithOptions(cells, "deploy/charts/jj-server", false)
	if summary.AllPassed {
		t.Fatalf("1-cell BuildMatrixSummary AllPassed = true, want strict false")
	}
	ApplyRequestedCells(&summary, []ModalitySpec{spec})
	if !summary.Partial || summary.AllPassed {
		t.Fatalf("Partial=%v AllPassed=%v, want partial with AllPassed false", summary.Partial, summary.AllPassed)
	}
	if !summary.RequestedCellsPassed {
		t.Fatalf("RequestedCellsPassed = false for a passing requested cell")
	}
	if len(summary.DeferredChecks) != 3 {
		t.Errorf("DeferredChecks = %v, want 3 deferred OID scopes", summary.DeferredChecks)
	}
	md := RenderReportMarkdown(summary, "")
	if !strings.Contains(md, "- **Status:** PARTIAL RUN, requested cells PASS (1/4 cells: substrate_jj_lite)") {
		t.Errorf("partial report status missing:\n%s", md)
	}
	if strings.Contains(md, "- **Status:** PASS") {
		t.Errorf("partial report must never claim a full-matrix PASS")
	}
	if !strings.Contains(md, "DEFERRED to combined report") {
		t.Errorf("deferred OID scope not labeled in report")
	}
}

func TestApplyRequestedCellsStillFailsRequestedGates(t *testing.T) {
	failing := partialTestCell(t, CellK8sJJLite)
	failing.E2EWorkflow.Passed = false
	failing.E2EWorkflow.Error = "remote build/test failed (total_actions=0)"
	failing.EvaluateCellPass()
	spec, _ := ParseModality(CellK8sJJLite)
	summary := BuildMatrixSummaryWithOptions(map[string]*CellResult{CellK8sJJLite: failing}, "c", false)
	ApplyRequestedCells(&summary, []ModalitySpec{spec})
	if summary.RequestedCellsPassed {
		t.Fatalf("RequestedCellsPassed = true with failing e2e gate")
	}
	md := RenderReportMarkdown(summary, "")
	if !strings.Contains(md, "PARTIAL RUN, requested cells FAIL") || !strings.Contains(md, "e2e_workflow error: remote build/test failed") {
		t.Errorf("report missing FAIL status or e2e error detail:\n%s", md)
	}

	// A requested cell with no result must fail.
	summary2 := BuildMatrixSummaryWithOptions(map[string]*CellResult{}, "c", false)
	ApplyRequestedCells(&summary2, []ModalitySpec{spec})
	if summary2.RequestedCellsPassed {
		t.Fatalf("RequestedCellsPassed = true with missing requested cell")
	}
}

func TestApplyRequestedCellsEnforcesScopesFullyRequested(t *testing.T) {
	lite := partialTestCell(t, CellSubstrateJJLite)
	jjCell := partialTestCell(t, CellSubstrateJJ)
	specs := []ModalitySpec{lite.Modality, jjCell.Modality}
	cells := map[string]*CellResult{CellSubstrateJJLite: lite, CellSubstrateJJ: jjCell}
	summary := BuildMatrixSummaryWithOptions(cells, "c", false)
	ApplyRequestedCells(&summary, specs)
	if !summary.RequestedCellsPassed || len(summary.DeferredChecks) != 2 {
		t.Fatalf("RequestedCellsPassed=%v deferred=%v, want pass with k8s+overall deferred", summary.RequestedCellsPassed, summary.DeferredChecks)
	}

	jjCell.E2EWorkflow.RootTreeOID = "9999999999999999999999999999999999999999"
	summary = BuildMatrixSummaryWithOptions(cells, "c", false)
	ApplyRequestedCells(&summary, specs)
	if summary.RequestedCellsPassed {
		t.Fatalf("RequestedCellsPassed = true with substrate SHA-1 tree mismatch between two requested cells")
	}

	jjCell.E2EWorkflow.RootTreeOID = lite.E2EWorkflow.RootTreeOID
	jjCell.LargeBlob.SHA256 = strings.Repeat("0", 64)
	summary = BuildMatrixSummaryWithOptions(cells, "c", false)
	ApplyRequestedCells(&summary, specs)
	if summary.RequestedCellsPassed {
		t.Fatalf("RequestedCellsPassed = true with inconsistent Linux blob SHA-256")
	}
}

func TestApplyRequestedCellsFullRequestStaysStrict(t *testing.T) {
	cells := map[string]*CellResult{
		CellSubstrateJJLite: partialTestCell(t, CellSubstrateJJLite),
		CellSubstrateJJ:     partialTestCell(t, CellSubstrateJJ),
		CellK8sJJLite:       partialTestCell(t, CellK8sJJLite),
		CellK8sJJ:           partialTestCell(t, CellK8sJJ),
	}
	summary := BuildMatrixSummaryWithOptions(cells, "c", false)
	ApplyRequestedCells(&summary, AllModalities())
	if summary.Partial || !summary.AllPassed || !summary.RequestedCellsPassed {
		t.Fatalf("full run: Partial=%v AllPassed=%v RequestedCellsPassed=%v, want false/true/true", summary.Partial, summary.AllPassed, summary.RequestedCellsPassed)
	}

	// All 4 requested but one produced no result: strict failure, never partial.
	delete(cells, CellK8sJJ)
	summary = BuildMatrixSummaryWithOptions(cells, "c", false)
	ApplyRequestedCells(&summary, AllModalities())
	if summary.Partial || summary.AllPassed || summary.RequestedCellsPassed {
		t.Fatalf("missing cell in full run: Partial=%v AllPassed=%v RequestedCellsPassed=%v, want all false", summary.Partial, summary.AllPassed, summary.RequestedCellsPassed)
	}
}
