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

package livewindow

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

func TestClassifySubsystem(t *testing.T) {
	tests := []struct {
		name  string
		paths []string
		want  string
	}{
		{name: "drivers_dominant", paths: []string{"drivers/gpu/drm/amd/amdgpu.c", "drivers/gpu/drm/amd/dcn.h", "include/drm/drm.h"}, want: "drivers"},
		{name: "mm_single", paths: []string{"mm/slub.c"}, want: "mm"},
		{name: "fs_single", paths: []string{"fs/ext4/inode.c"}, want: "fs"},
		{name: "net_single", paths: []string{"net/ipv4/tcp.c"}, want: "net"},
		{name: "arch_single", paths: []string{"arch/x86/kernel/cpu/common.c"}, want: "arch"},
		{name: "docs_maps_to_kernel", paths: []string{"Documentation/admin-guide/mm.rst"}, want: "kernel"},
		{name: "empty_paths", paths: nil, want: "other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifySubsystem(tc.paths); got != tc.want {
				t.Errorf("ClassifySubsystem(%v) = %q, want %q", tc.paths, got, tc.want)
			}
		})
	}
}

func TestPartitionLanesDefaultJJLiteAndMixedModes(t *testing.T) {
	commits := []WindowCommit{
		{OID: "c1", Parents: []string{"p0"}, Subsystem: "drivers", Subject: "drm/amd: fix1"},
		{OID: "c2", Parents: []string{"c1"}, Subsystem: "drivers", Subject: "drm/amd: fix2"},
		{OID: "c3", Parents: []string{"p0"}, Subsystem: "mm", Subject: "mm/slub: fix1"},
		{OID: "c4", Parents: []string{"p0"}, Subsystem: "net", Subject: "net/tcp: fix1"},
		{OID: "c5", Parents: []string{"p0"}, Subsystem: "fs", Subject: "fs/btrfs: fix1"},
		{OID: "m1", Parents: []string{"c2", "c3"}, Subsystem: "drivers", Subject: "Merge tag 'mm-fixes'", IsMerge: true},
	}

	// Default jj-lite mode: all lanes use zero-copy jj-lite FUSE.
	lanes, merges := PartitionLanes(commits, 3, "jj-lite")
	if len(lanes) != 3 {
		t.Fatalf("PartitionLanes(jj-lite) len(lanes) = %d, want 3 (overflow folded cleanly)", len(lanes))
	}
	if len(merges) != 1 || merges[0].OID != "m1" {
		t.Fatalf("PartitionLanes() merges = %+v, want [m1]", merges)
	}
	totalNonMerge := 0
	for i, l := range lanes {
		if l.ClientFlavor != "jj-lite" || l.MountMode != "fuse" {
			t.Errorf("lane[%d] = (%s, %s, %s), want (jj-lite, fuse)", i, l.Name, l.ClientFlavor, l.MountMode)
		}
		totalNonMerge += len(l.Commits)
	}
	if totalNonMerge != 5 {
		t.Errorf("total non-merge commits across lanes = %d, want 5", totalNonMerge)
	}

	// Mixed mode: alternates jj-lite (fuse) and jj (direct).
	mixed, _ := PartitionLanes(commits, 3, "mixed")
	if mixed[0].Name != "drivers" || mixed[0].ClientFlavor != "jj-lite" || mixed[0].MountMode != "fuse" {
		t.Errorf("mixed[0] = (%s, %s, %s), want (drivers, jj-lite, fuse)", mixed[0].Name, mixed[0].ClientFlavor, mixed[0].MountMode)
	}
	if mixed[1].ClientFlavor != "jj" || mixed[1].MountMode != "direct" {
		t.Errorf("mixed[1] flavor/mount = (%s, %s), want (jj, direct)", mixed[1].ClientFlavor, mixed[1].MountMode)
	}
}

func TestSubstrateCLIArgsMatchKubectlAteContract(t *testing.T) {
	// create actor: positional name, -a, --template=, optional --tag=, -o json; NO -f flag.
	gotCreate := BuildCreateActorArgs("jj-server-agents", "lkr-actor-1", "linux-replay-jj-lite", "")
	wantCreate := []string{"create", "actor", "lkr-actor-1", "-a", "jj-server-agents", "--template=linux-replay-jj-lite", "-o", "json"}
	if !slices.Equal(gotCreate, wantCreate) {
		t.Errorf("BuildCreateActorArgs(no tag) = %v, want %v", gotCreate, wantCreate)
	}
	if slices.Contains(gotCreate, "-f") {
		t.Errorf("BuildCreateActorArgs() must not emit invalid -f flag: %v", gotCreate)
	}

	gotClone := BuildCreateActorArgs("jj-server-agents", "lkr-actor-2", "linux-replay-jj-lite", "lkr-warmtag")
	wantClone := []string{"create", "actor", "lkr-actor-2", "-a", "jj-server-agents", "--template=linux-replay-jj-lite", "--tag=lkr-warmtag", "-o", "json"}
	if !slices.Equal(gotClone, wantClone) {
		t.Errorf("BuildCreateActorArgs(with tag) = %v, want %v", gotClone, wantClone)
	}

	// proxy actor: positional <local>:<remote>; NO --port flag.
	gotProxy := BuildProxyActorArgs("jj-server-agents", "lkr-actor-1", 43210, 8090)
	wantProxy := []string{"proxy", "actor", "lkr-actor-1", "43210:8090", "-a", "jj-server-agents"}
	if !slices.Equal(gotProxy, wantProxy) {
		t.Errorf("BuildProxyActorArgs() = %v, want %v", gotProxy, wantProxy)
	}
	if slices.Contains(gotProxy, "--port") {
		t.Errorf("BuildProxyActorArgs() must not emit invalid --port flag: %v", gotProxy)
	}

	// suspend actor --mode=sync prior to CreateTag.
	gotSync := BuildSuspendActorArgs("jj-server-agents", "lkr-actor-1", true)
	wantSync := []string{"suspend", "actor", "lkr-actor-1", "-a", "jj-server-agents", "--mode=sync"}
	if !slices.Equal(gotSync, wantSync) {
		t.Errorf("BuildSuspendActorArgs(sync=true) = %v, want %v", gotSync, wantSync)
	}
}

func TestBuildLaneStageRequestsBoundedPayloadAndRoundTrip(t *testing.T) {
	// Construct a large multi-hundred-KiB lane with 120 incompressible commits (~380 KiB raw).
	commits := make([]WindowCommit, 120)
	for i := range commits {
		var patch bytes.Buffer
		fmt.Fprintf(&patch, "diff --git a/drivers/sub/f%03d.c b/drivers/sub/f%03d.c\n", i, i)
		// Fill with incompressible SHA-256 hex blocks so gzipped payload spans multiple chunks.
		for blk := range 50 {
			h := sha256.Sum256([]byte(fmt.Sprintf("commit-%d-block-%d", i, blk)))
			patch.WriteString("+")
			patch.WriteString(hex.EncodeToString(h[:]))
			patch.WriteByte('\n')
		}
		commits[i] = WindowCommit{
			OID:       fmt.Sprintf("%040x", i+1),
			Parents:   []string{fmt.Sprintf("%040x", i)},
			Subsystem: "drivers",
			Files:     []string{fmt.Sprintf("drivers/sub/f%03d.c", i)},
			Subject:   fmt.Sprintf("drivers: fix %d with `quotes` and $vars", i),
			PatchDiff: patch.Bytes(),
		}
	}

	lane := SubsystemLane{
		Name:         "drivers",
		ClientFlavor: "jj-lite",
		MountMode:    "fuse",
		Commits:      commits,
	}
	reqs, err := BuildLaneStageRequests("lkr-test-drivers-0", lane)
	if err != nil {
		t.Fatalf("BuildLaneStageRequests() error: %v", err)
	}
	if len(reqs) < 4 {
		t.Fatalf("len(stage requests) = %d, want >= 4 chunks for ~380 KiB incompressible lane", len(reqs))
	}

	// Verify EVERY request respects MaxDemoAgentdArgvBytes (48 KiB) and MaxDemoAgentdJSONBytes (256 KiB),
	// and reassemble the base64 chunks to verify byte-exact tar.gz recovery.
	var reassembledB64 strings.Builder
	for i, r := range reqs {
		for _, arg := range r.Commands {
			if len(arg) > MaxDemoAgentdArgvBytes {
				t.Errorf("stage request %d argv len = %d > MaxDemoAgentdArgvBytes (%d)", i, len(arg), MaxDemoAgentdArgvBytes)
			}
		}
		rawJSON, mErr := json.Marshal(r)
		if mErr != nil {
			t.Fatalf("json.Marshal(stage req %d) error: %v", i, mErr)
		}
		if len(rawJSON) > MaxDemoAgentdJSONBytes {
			t.Errorf("stage request %d JSON len = %d > MaxDemoAgentdJSONBytes (%d)", i, len(rawJSON), MaxDemoAgentdJSONBytes)
		}
		if i < len(reqs)-1 {
			cmd := r.Commands[len(r.Commands)-1]
			marker := "printf '%s' '"
			s := strings.Index(cmd, marker)
			if s < 0 {
				t.Fatalf("stage request %d missing printf chunk marker: %q", i, cmd[:min(80, len(cmd))])
			}
			rest := cmd[s+len(marker):]
			e := strings.IndexByte(rest, '\'')
			if e < 0 {
				t.Fatalf("stage request %d missing closing quote", i)
			}
			reassembledB64.WriteString(rest[:e])
		}
	}

	gzBytes, err := base64.StdEncoding.DecodeString(reassembledB64.String())
	if err != nil {
		t.Fatalf("base64 decode reassembled bundle error: %v", err)
	}
	gr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		t.Fatalf("gzip.NewReader error: %v", err)
	}
	defer gr.Close()

	tr := tar.NewReader(gr)
	files := make(map[string][]byte)
	for {
		hdr, tErr := tr.Next()
		if tErr == io.EOF {
			break
		}
		if tErr != nil {
			t.Fatalf("tar.Next() error: %v", tErr)
		}
		data, rErr := io.ReadAll(tr)
		if rErr != nil {
			t.Fatalf("reading tar entry %q error: %v", hdr.Name, rErr)
		}
		files[hdr.Name] = data
	}

	if got := files["patch_0000.diff"]; !bytes.Equal(got, commits[0].PatchDiff) {
		t.Errorf("recovered patch_0000.diff mismatch (got %d B, want %d B)", len(got), len(commits[0].PatchDiff))
	}
	if got := files["patch_0119.diff"]; !bytes.Equal(got, commits[119].PatchDiff) {
		t.Errorf("recovered patch_0119.diff mismatch (got %d B, want %d B)", len(got), len(commits[119].PatchDiff))
	}
	runner := string(files["run_lane.sh"])
	if strings.Contains(runner, "git apply") && strings.Contains(runner, "|| true") {
		t.Errorf("run_lane.sh must not silently swallow git apply errors with '|| true'")
	}
	if strings.Contains(runner, "rglob(") {
		t.Errorf("run_lane.sh must not call rglob() across 97k-file jj-vfs FUSE mount")
	}
	if !strings.Contains(runner, "patches_applied_clean") || !strings.Contains(runner, "patches_conflicted") ||
		!strings.Contains(runner, "clean_commits_applied") || !strings.Contains(runner, "partial_reject_commits") {
		t.Errorf("run_lane.sh missing explicit clean vs partial-reject accounting fields")
	}
	var recoveredManifest []stagedPatchEntry
	if err := json.Unmarshal(files["manifest.json"], &recoveredManifest); err != nil {
		t.Fatalf("json.Unmarshal(manifest.json) error: %v", err)
	}
	if len(recoveredManifest) != 120 || !slices.Equal(recoveredManifest[0].Files, []string{"drivers/sub/f000.c"}) {
		t.Errorf("recovered manifest[0].Files = %v (len=%d), want [drivers/sub/f000.c] (len=120)", recoveredManifest[0].Files, len(recoveredManifest))
	}

	// Verify final exec request is compact and invokes jj-vfs run for jj-lite.
	execReq := BuildLaneExecRequest(config.DefaultConfig(func(string) string { return "" }), "lkr-test-drivers-0", "proj-lkr-test-drivers-0", strings.Repeat("a", 40), lane)
	rawExec, err := json.Marshal(execReq)
	if err != nil {
		t.Fatalf("json.Marshal(execReq) error: %v", err)
	}
	if len(rawExec) > 4096 {
		t.Errorf("BuildLaneExecRequest() JSON size = %d, want <= 4096", len(rawExec))
	}
	if len(execReq.Commands) < 3 || execReq.Commands[0] != "bash" || execReq.Commands[1] != "-c" {
		t.Errorf("BuildLaneExecRequest(jj-lite) Commands[:2] = %v, want [bash -c] (non-login shell avoids ~/.bash_logout clear_console)", execReq.Commands[:min(len(execReq.Commands), 2)])
	}
	if !strings.Contains(execReq.Commands[2], "jj-vfs") || !strings.Contains(execReq.Commands[2], "/tmp/lkr_patches/run_lane.sh") {
		t.Errorf("BuildLaneExecRequest(jj-lite) missing jj-vfs or staged runner invocation: %s", execReq.Commands[2])
	}
	// Mount retries happen only before any patch ran, are bounded, forward TERM/INT,
	// tee stderr live without polluting stdout, and keep T0 from the first attempt.
	for _, want := range []string{
		"trap 'trap - TERM INT; kill 0' TERM INT",
		"2>&1 1>&3 | tee /tmp/jj-vfs-open.err >&2; rc=${PIPESTATUS[0]}",
		"if [[ $rc -eq 0 ]]; then break; fi",
		"-f /tmp/jj-vfs-lane/ready.json",
		"$n -ge 3",
		"OpenWorkspace failed \\(Internal\\):.*(Cancelled|DeadlineExceeded|Timeout|operation was canceled)",
		"export LKR_OPEN_ATTEMPTS=$n",
	} {
		if !strings.Contains(execReq.Commands[2], want) {
			t.Errorf("BuildLaneExecRequest(jj-lite) missing %q in retry loop: %s", want, execReq.Commands[2])
		}
	}
	if out, err := exec.CommandContext(t.Context(), "bash", "-n", "-c", execReq.Commands[2]).CombinedOutput(); err != nil {
		t.Errorf("lane exec script fails bash -n: %v\n%s", err, out)
	}
	if strings.Index(execReq.Commands[2], "T0_NS=") > strings.Index(execReq.Commands[2], "while :;") {
		t.Errorf("T0_NS must be set before the retry loop so workspace_init_ms includes failed attempts: %s", execReq.Commands[2])
	}
}

func TestBuildMergeAndReconcileScriptsUseJJVFS(t *testing.T) {
	tips := []string{strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)}
	merges := []WindowCommit{
		{OID: strings.Repeat("1", 40), Subject: "Merge tag 'drm-fixes'"},
		{OID: strings.Repeat("2", 40), Subject: "Merge tag 'mm-fixes'"},
	}
	mergeScript := BuildMergeReplayScript(tips, merges)
	if !strings.Contains(mergeScript, "jj-vfs") || strings.Contains(mergeScript, "jj server init") {
		t.Errorf("BuildMergeReplayScript() must use zero-copy jj-vfs FUSE instead of jj server init: %s", mergeScript)
	}
	if len(mergeScript) > MaxDemoAgentdArgvBytes {
		t.Errorf("BuildMergeReplayScript() len = %d > MaxDemoAgentdArgvBytes", len(mergeScript))
	}
	// Decode embedded inner merge script and verify it emits synthetic_lane_tip_merges.
	if sIdx := strings.Index(mergeScript, "printf '%s' '"); sIdx >= 0 {
		rest := mergeScript[sIdx+len("printf '%s' '"):]
		if eIdx := strings.IndexByte(rest, '\''); eIdx >= 0 {
			decoded, err := base64.StdEncoding.DecodeString(rest[:eIdx])
			if err != nil {
				t.Fatalf("base64.DecodeString(merge inner) error: %v", err)
			}
			if !strings.Contains(string(decoded), "synthetic_lane_tip_merges") {
				t.Errorf("BuildMergeReplayScript() inner script missing synthetic_lane_tip_merges: %s", string(decoded))
			}
		}
	}

	recScript := BuildMultiWorkspaceReconcileScript(1, 6)
	if !strings.Contains(recScript, "threading.Barrier") || !strings.Contains(recScript, "--workspace-name") || !strings.Contains(recScript, "jj-vfs") {
		t.Errorf("BuildMultiWorkspaceReconcileScript() missing multi-workspace jj-vfs barrier logic")
	}
	if strings.Contains(recScript, "log -r @-") || strings.Contains(recScript, "jj -R {ws} log") {
		t.Errorf("BuildMultiWorkspaceReconcileScript() must not run trailing jj log that auto-reconciles sibling op heads: %s", recScript)
	}
	if !strings.Contains(recScript, ".jj/jj-server.json") {
		t.Errorf("BuildMultiWorkspaceReconcileScript() must read wc_commit_id locally from .jj/jj-server.json")
	}
}

func TestBuildActorTemplateAndEgressPolicyZeroAX(t *testing.T) {
	tmpl := BuildActorTemplateDoc("jj-server-agents", "linux-replay-jj-lite", "example/img:tag", "jj-lite", 8090, 2000, 2<<30)
	ep := BuildStrictEgressPolicyDoc("jj-server-agents", "jj-server-system")

	rawTmpl, err := json.Marshal(tmpl)
	if err != nil {
		t.Fatalf("json.Marshal(ActorTemplate) error: %v", err)
	}
	rawEP, err := json.Marshal(ep)
	if err != nil {
		t.Fatalf("json.Marshal(EgressPolicy) error: %v", err)
	}
	combined := strings.ToLower(string(rawTmpl) + string(rawEP))
	for _, banned := range []string{"ax-system", "ax-server", "ax-runner", "setuid", "setgid", "chown"} {
		if strings.Contains(combined, banned) {
			t.Errorf("direct-Substrate manifests must not contain %q, got:\n%s", banned, combined)
		}
	}
	if !strings.Contains(string(rawTmpl), `"/healthz"`) || !strings.Contains(string(rawTmpl), `8090`) {
		t.Errorf("ActorTemplate missing demo-agentd /healthz:8090 wakeupProbe: %s", string(rawTmpl))
	}
	if !strings.Contains(string(rawEP), "jj-server.jj-server-system.svc.cluster.local") {
		t.Errorf("EgressPolicy missing jj-server allow rule: %s", string(rawEP))
	}
}

func TestParseLaneOutputSeparatesCleanAndPartialReject(t *testing.T) {
	lane := SubsystemLane{
		Name: "drivers",
		Commits: []WindowCommit{
			{OID: strings.Repeat("1", 40), PatchDiff: []byte("diff --git a/a.c b/a.c\n")},
			{OID: strings.Repeat("2", 40), PatchDiff: []byte("diff --git a/b.c b/b.c\n")},
			{OID: strings.Repeat("3", 40), PatchDiff: nil}, // empty patch
		},
	}

	t.Run("honest_clean_and_reject_split", func(t *testing.T) {
		raw := "===LKR_LANE_BEGIN===\n" +
			`{"workspace_init_ms":120.5,"commit_ids":["` + strings.Repeat("a", 40) + `","` + strings.Repeat("b", 40) + `","` + strings.Repeat("c", 40) + `"],"commit_latencies_ms":[10.0,15.0,12.0],"clean_commits_applied":2,"partial_reject_commits":1,"patches_applied_clean":1,"patches_conflicted":1,"empty_patches":1}` +
			"\n===LKR_LANE_END===\n"
		res := LaneResult{Subsystem: "drivers", TargetCommits: 3}
		lats, err := parseLaneOutput(raw, lane, &res)
		if err != nil {
			t.Fatalf("parseLaneOutput(honest) unexpected error: %v", err)
		}
		if !res.Passed || len(lats) != 3 {
			t.Fatalf("parseLaneOutput(honest) passed=%v lats=%d err=%q, want passed=true lats=3", res.Passed, len(lats), res.Error)
		}
		if res.CleanCommitsApplied != 2 || res.PartialRejectCommits != 1 || res.PatchesAppliedClean != 1 || res.PatchesConflicted != 1 || res.EmptyPatches != 1 {
			t.Errorf("parseLaneOutput(honest) counts = (cleanCommits=%d partialReject=%d cleanPatches=%d conflicted=%d empty=%d), want (2, 1, 1, 1, 1)",
				res.CleanCommitsApplied, res.PartialRejectCommits, res.PatchesAppliedClean, res.PatchesConflicted, res.EmptyPatches)
		}
	})

	t.Run("inflated_clean_count_fails_closed", func(t *testing.T) {
		raw := "===LKR_LANE_BEGIN===\n" +
			`{"workspace_init_ms":120.5,"commit_ids":["` + strings.Repeat("a", 40) + `","` + strings.Repeat("b", 40) + `","` + strings.Repeat("c", 40) + `"],"commit_latencies_ms":[10.0,15.0,12.0],"clean_commits_applied":3,"partial_reject_commits":0,"patches_applied_clean":2,"patches_conflicted":1,"empty_patches":1}` +
			"\n===LKR_LANE_END===\n"
		res := LaneResult{Subsystem: "drivers", TargetCommits: 3}
		if _, err := parseLaneOutput(raw, lane, &res); err != nil {
			t.Fatalf("parseLaneOutput(inflated) unexpected decode error: %v", err)
		}
		if res.Passed {
			t.Errorf("parseLaneOutput(inflated) Passed = true, want false when --reject conflicts inflate clean counts")
		}
	})
}

type fakeOpHeadReconciler struct {
	mu                 sync.Mutex
	headsByRepo        map[string][][]byte
	preGetErrRound     int
	postGetErrRound    int
	prepareErrRound    int
	prepareNoOp        bool
	reconcileRespFn    func(repo string, preHeads int) (grpcwire.ReconcileOpHeadsResponse, error)
	postHeadsOverride  map[string][][]byte
	getCalls           map[string]int
	prepareCalls       int
	reconcileCallCount int
}

func newFakeOpHeadReconciler() *fakeOpHeadReconciler {
	return &fakeOpHeadReconciler{
		headsByRepo: make(map[string][][]byte),
		getCalls:    make(map[string]int),
	}
}

func (f *fakeOpHeadReconciler) EnsureRepository(_ context.Context, projectID, repoID string) (grpcwire.EnsureRepositoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.headsByRepo[repoID]; !ok {
		f.headsByRepo[repoID] = [][]byte{bytes.Repeat([]byte{0x01}, opStoreIDLen)}
	}
	return grpcwire.EnsureRepositoryResponse{ProjectID: projectID, RepoID: repoID, ObjectFormat: grpcwire.ObjectFormatSHA1, Created: true}, nil
}

func (f *fakeOpHeadReconciler) GetOpHeads(_ context.Context, repoID string) ([][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls[repoID]++
	callNum := f.getCalls[repoID]
	if f.preGetErrRound > 0 && strings.HasSuffix(repoID, fmt.Sprintf("-r%d", f.preGetErrRound)) && callNum == 1 {
		return nil, errors.New("simulated pre-reconcile GetOpHeads transport error")
	}
	if f.postGetErrRound > 0 && strings.HasSuffix(repoID, fmt.Sprintf("-r%d", f.postGetErrRound)) && callNum >= 2 && f.reconcileCallCount >= f.postGetErrRound {
		return nil, errors.New("simulated post-reconcile GetOpHeads transport error")
	}
	return slices.Clone(f.headsByRepo[repoID]), nil
}

func (f *fakeOpHeadReconciler) PrepareDivergentOpHeads(_ context.Context, _, sharedRepoID string, headCount int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepareCalls++
	if f.prepareErrRound > 0 && strings.HasSuffix(sharedRepoID, fmt.Sprintf("-r%d", f.prepareErrRound)) {
		return errors.New("simulated PrepareDivergentOpHeads error")
	}
	if f.prepareNoOp {
		f.headsByRepo[sharedRepoID] = [][]byte{bytes.Repeat([]byte{0x02}, opStoreIDLen)}
		return nil
	}
	heads := make([][]byte, headCount)
	for i := range headCount {
		h := make([]byte, opStoreIDLen)
		h[0] = byte(i + 10)
		heads[i] = h
	}
	f.headsByRepo[sharedRepoID] = heads
	return nil
}

func (f *fakeOpHeadReconciler) ReconcileOpHeads(_ context.Context, _, repoID string) (grpcwire.ReconcileOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconcileCallCount++
	pre := len(f.headsByRepo[repoID])
	if f.reconcileRespFn != nil {
		resp, err := f.reconcileRespFn(repoID, pre)
		if err != nil {
			return grpcwire.ReconcileOpHeadsResponse{}, err
		}
		if override, ok := f.postHeadsOverride[repoID]; ok {
			f.headsByRepo[repoID] = override
		} else {
			f.headsByRepo[repoID] = [][]byte{resp.OpHeadID}
		}
		return resp, nil
	}
	win := bytes.Repeat([]byte{0xee}, opStoreIDLen)
	if override, ok := f.postHeadsOverride[repoID]; ok {
		f.headsByRepo[repoID] = override
	} else {
		f.headsByRepo[repoID] = [][]byte{win}
	}
	return grpcwire.ReconcileOpHeadsResponse{
		OpHeadID:        win,
		Reconciled:      pre > 1,
		MergedHeadCount: uint32(pre),
	}, nil
}

func TestExecuteReconcileRoundsMultiHeadAndFailClosed(t *testing.T) {
	okWriter := func(workers int) reconcileRoundWriter {
		return func(_ context.Context, round int, _, _ string) ([]string, error) {
			out := make([]string, workers)
			for i := range workers {
				out[i] = fmt.Sprintf("%038x%02x", round, i)
			}
			return out, nil
		}
	}

	t.Run("multi_head_passes_across_all_rounds", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		// Round 1 already has 3 concurrent divergent heads; rounds 2 and 3 start with 1 and invoke PrepareDivergentOpHeads(4).
		r1Repo := "linux-proj-" + sanitizeActorName("lkr-run1-rec-r1")
		fake.headsByRepo[r1Repo] = [][]byte{
			bytes.Repeat([]byte{0x11}, opStoreIDLen),
			bytes.Repeat([]byte{0x22}, opStoreIDLen),
			bytes.Repeat([]byte{0x33}, opStoreIDLen),
		}
		got := executeReconcileRounds(t.Context(), "linux-proj", "run1", 4, 3, fake, okWriter(4))
		if !got.Passed {
			t.Fatalf("executeReconcileRounds(multi_head) Passed = false (err=%q), want true", got.Error)
		}
		if got.PreReconcileMaxHeads != 4 || got.ReconciledRounds != 3 || got.MergedHeadTotal != 11 || got.PostReconcileHeads != 1 || got.LatencyMs.Count != 3 {
			t.Errorf("executeReconcileRounds(multi_head) = (preMax=%d rounds=%d merged=%d post=%d lats=%d), want (4, 3, 11, 1, 3)",
				got.PreReconcileMaxHeads, got.ReconciledRounds, got.MergedHeadTotal, got.PostReconcileHeads, got.LatencyMs.Count)
		}
		if fake.prepareCalls != 2 {
			t.Errorf("PrepareDivergentOpHeads calls = %d, want 2 (only rounds with < 2 heads)", fake.prepareCalls)
		}
	})

	t.Run("pre_get_op_heads_error_fails_closed", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		fake.preGetErrRound = 1
		got := executeReconcileRounds(t.Context(), "linux-proj", "run2", 4, 3, fake, okWriter(4))
		if got.Passed || !strings.Contains(got.Error, "pre-reconcile GetOpHeads") {
			t.Errorf("executeReconcileRounds(preGetErr) = (passed=%v, err=%q), want failed with pre-reconcile GetOpHeads error", got.Passed, got.Error)
		}
		if got.ReconciledRounds != 0 || got.MergedHeadTotal != 0 {
			t.Errorf("executeReconcileRounds(preGetErr) rounds=%d merged=%d, want 0/0", got.ReconciledRounds, got.MergedHeadTotal)
		}
	})

	t.Run("single_head_noop_never_passes_or_sums_ones", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		fake.prepareNoOp = true
		got := executeReconcileRounds(t.Context(), "linux-proj", "run3", 4, 3, fake, okWriter(4))
		if got.Passed || got.ReconciledRounds != 0 || got.MergedHeadTotal != 0 {
			t.Errorf("executeReconcileRounds(single_head_noop) = (passed=%v rounds=%d merged=%d err=%q), want passed=false rounds=0 merged=0",
				got.Passed, got.ReconciledRounds, got.MergedHeadTotal, got.Error)
		}
	})

	t.Run("reconcile_false_or_merged_one_fails_closed", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		fake.reconcileRespFn = func(_ string, _ int) (grpcwire.ReconcileOpHeadsResponse, error) {
			return grpcwire.ReconcileOpHeadsResponse{
				OpHeadID:        bytes.Repeat([]byte{0xaa}, opStoreIDLen),
				Reconciled:      false,
				MergedHeadCount: 1,
			}, nil
		}
		got := executeReconcileRounds(t.Context(), "linux-proj", "run4", 4, 2, fake, okWriter(4))
		if got.Passed || got.ReconciledRounds != 0 || got.MergedHeadTotal != 0 || got.LatencyMs.Count != 0 {
			t.Errorf("executeReconcileRounds(reconcile=false) = (passed=%v rounds=%d merged=%d lats=%d), want false/0/0/0",
				got.Passed, got.ReconciledRounds, got.MergedHeadTotal, got.LatencyMs.Count)
		}

		fake2 := newFakeOpHeadReconciler()
		fake2.reconcileRespFn = func(_ string, _ int) (grpcwire.ReconcileOpHeadsResponse, error) {
			return grpcwire.ReconcileOpHeadsResponse{
				OpHeadID:        bytes.Repeat([]byte{0xbb}, opStoreIDLen),
				Reconciled:      true,
				MergedHeadCount: 1,
			}, nil
		}
		got2 := executeReconcileRounds(t.Context(), "linux-proj", "run4b", 4, 2, fake2, okWriter(4))
		if got2.Passed || got2.ReconciledRounds != 0 || got2.MergedHeadTotal != 0 {
			t.Errorf("executeReconcileRounds(merged=1) = (passed=%v rounds=%d merged=%d), want false/0/0",
				got2.Passed, got2.ReconciledRounds, got2.MergedHeadTotal)
		}
	})

	t.Run("post_reconcile_multiple_heads_fails_closed", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		r1Repo := "linux-proj-" + sanitizeActorName("lkr-run5-rec-r1")
		fake.postHeadsOverride = map[string][][]byte{
			r1Repo: {
				bytes.Repeat([]byte{0x01}, opStoreIDLen),
				bytes.Repeat([]byte{0x02}, opStoreIDLen),
			},
		}
		got := executeReconcileRounds(t.Context(), "linux-proj", "run5", 4, 2, fake, okWriter(4))
		if got.Passed || got.PostReconcileHeads != 2 {
			t.Errorf("executeReconcileRounds(postHeads=2) = (passed=%v post=%d err=%q), want passed=false post=2",
				got.Passed, got.PostReconcileHeads, got.Error)
		}
	})

	t.Run("post_get_op_heads_error_fails_closed", func(t *testing.T) {
		fake := newFakeOpHeadReconciler()
		fake.postGetErrRound = 1
		got := executeReconcileRounds(t.Context(), "linux-proj", "run6", 4, 2, fake, okWriter(4))
		if got.Passed || !strings.Contains(got.Error, "post-reconcile GetOpHeads") {
			t.Errorf("executeReconcileRounds(postGetErr) = (passed=%v err=%q), want failed with post-reconcile GetOpHeads",
				got.Passed, got.Error)
		}
	})
}

func TestGRPCOpHeadReconcilerPrepareDivergentAndReconcileWire(t *testing.T) {
	var (
		mu       sync.Mutex
		heads    = make(map[string][][]byte)
		nextOpID byte
	)

	writeGRPCResp := func(w http.ResponseWriter, payload []byte) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(grpcwire.FrameGRPC(payload))
		w.Header().Set("Grpc-Status", "0")
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		frames, err := grpcwire.UnframeGRPC(rawBody)
		if err != nil || len(frames) == 0 {
			http.Error(w, "invalid gRPC frame", http.StatusBadRequest)
			return
		}
		fields, err := grpcwire.DecodeFields(frames[0])
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()

		switch r.URL.Path {
		case "/jjserver.v1.StoreExt/EnsureRepository":
			var proj, repo string
			for _, f := range fields {
				if f.Number == 1 {
					proj = string(f.Bytes)
				} else if f.Number == 2 {
					repo = string(f.Bytes)
				}
			}
			if _, ok := heads[repo]; !ok {
				heads[repo] = [][]byte{make([]byte, opStoreIDLen)}
			}
			enc := grpcwire.NewEncoder(64)
			enc.AppendString(1, proj, false)
			enc.AppendString(2, repo, false)
			enc.AppendVarint(3, grpcwire.ObjectFormatSHA1, false)
			enc.AppendBool(4, true, false)
			writeGRPCResp(w, enc.Bytes())

		case "/jjserver.v1.StoreExt/BatchWrite":
			respEnc := grpcwire.NewEncoder(256)
			itemIdx := 0
			for _, f := range fields {
				if f.Number != 3 {
					continue
				}
				itemIdx++
				sub, _ := grpcwire.DecodeFields(f.Bytes)
				itemKind := uint32(4)
				if len(sub) > 0 {
					itemKind = sub[0].Number
				}
				h := sha256.Sum256(f.Bytes)
				resEnc := grpcwire.NewEncoder(32)
				resEnc.AppendBytes(itemKind, h[:20], true)
				respEnc.AppendBytes(1, resEnc.Bytes(), true)
			}
			writeGRPCResp(w, respEnc.Bytes())

		case "/commit_store.op_store.OpStoreService/GetOpHeads":
			var repo string
			for _, f := range fields {
				if f.Number == 1 {
					repo = string(f.Bytes)
				}
			}
			enc := grpcwire.NewEncoder(128)
			for _, h := range heads[repo] {
				enc.AppendBytes(1, h, true)
			}
			writeGRPCResp(w, enc.Bytes())

		case "/commit_store.op_store.OpStoreService/WriteView":
			nextOpID++
			vid := bytes.Repeat([]byte{nextOpID}, opStoreIDLen)
			enc := grpcwire.NewEncoder(32)
			enc.AppendBytes(1, vid, true)
			writeGRPCResp(w, enc.Bytes())

		case "/commit_store.op_store.OpStoreService/WriteOperation":
			nextOpID++
			oid := bytes.Repeat([]byte{nextOpID}, opStoreIDLen)
			enc := grpcwire.NewEncoder(32)
			enc.AppendBytes(1, oid, true)
			writeGRPCResp(w, enc.Bytes())

		case "/commit_store.op_store.OpStoreService/UpdateOpHeads":
			var repo string
			var oldIDs [][]byte
			var newID []byte
			for _, f := range fields {
				switch f.Number {
				case 1:
					repo = string(f.Bytes)
				case 2:
					oldIDs = append(oldIDs, append([]byte(nil), f.Bytes...))
				case 3:
					newID = append([]byte(nil), f.Bytes...)
				}
			}
			// Lock-free additive semantics matching jj-server: remove oldIDs if present, insert newID.
			var next [][]byte
			for _, cur := range heads[repo] {
				removed := false
				for _, old := range oldIDs {
					if bytes.Equal(cur, old) {
						removed = true
						break
					}
				}
				if !removed {
					next = append(next, cur)
				}
			}
			exists := false
			for _, cur := range next {
				if bytes.Equal(cur, newID) {
					exists = true
					break
				}
			}
			if !exists && len(newID) > 0 {
				next = append(next, newID)
			}
			heads[repo] = next
			enc := grpcwire.NewEncoder(128)
			for _, h := range next {
				enc.AppendBytes(1, h, true)
			}
			writeGRPCResp(w, enc.Bytes())

		case "/jjserver.v1.StoreExt/ReconcileOpHeads":
			var repo string
			for _, f := range fields {
				if f.Number == 2 {
					repo = string(f.Bytes)
				}
			}
			cur := heads[repo]
			merged := uint32(len(cur))
			reconciled := len(cur) > 1
			nextOpID++
			win := bytes.Repeat([]byte{nextOpID}, opStoreIDLen)
			if !reconciled && len(cur) == 1 {
				win = cur[0]
			} else {
				heads[repo] = [][]byte{win}
			}
			enc := grpcwire.NewEncoder(64)
			enc.AppendBytes(1, win, true)
			enc.AppendBool(2, reconciled, false)
			enc.AppendVarint(3, uint64(merged), false)
			writeGRPCResp(w, enc.Bytes())

		default:
			http.Error(w, "unknown RPC "+r.URL.Path, http.StatusNotFound)
		}
	}))
	var protos http.Protocols
	protos.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protos
	srv.Start()
	defer srv.Close()

	client, err := grpcwire.NewClient(grpcwire.ClientOptions{
		BaseURL:  srv.URL,
		PoolSize: 2,
	})
	if err != nil {
		t.Fatalf("grpcwire.NewClient() error: %v", err)
	}
	defer client.Close()

	rec := &grpcOpHeadReconciler{client: client}
	writer := func(_ context.Context, round int, _, _ string) ([]string, error) {
		return []string{
			fmt.Sprintf("%039x1", round),
			fmt.Sprintf("%039x2", round),
			fmt.Sprintf("%039x3", round),
			fmt.Sprintf("%039x4", round),
		}, nil
	}

	got := executeReconcileRounds(t.Context(), "linux-proj", "wiretest", 4, 2, rec, writer)
	if !got.Passed {
		t.Fatalf("executeReconcileRounds(wire) Passed = false (err=%q), want true", got.Error)
	}
	if got.PreReconcileMaxHeads != 4 || got.ReconciledRounds != 2 || got.MergedHeadTotal != 8 || got.PostReconcileHeads != 1 || got.LatencyMs.Count != 2 {
		t.Errorf("executeReconcileRounds(wire) = (preMax=%d rounds=%d merged=%d post=%d lats=%d), want (4, 2, 8, 1, 2)",
			got.PreReconcileMaxHeads, got.ReconciledRounds, got.MergedHeadTotal, got.PostReconcileHeads, got.LatencyMs.Count)
	}
}
