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

package swarmmerge

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
)

// The tests in this file use fakes for demo-agentd, jj-lite, jj-vfs, and the Marina
// launcher. They check orchestration only: ordering, environment, bounds, gating,
// and arithmetic. They are not evidence that a replay works against jj-server.

// requirePython fails the test when python3 is missing, because a skipped driver test proves nothing.
func requirePython(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatalf("python3 is not on PATH and this test runs the embedded Python drivers: %v", err)
	}
}

// requireUserNamespaces fails the test when the fake jj-vfs cannot enter a private mount namespace.
func requireUserNamespaces(t *testing.T) {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "unshare", "--user", "--map-root-user", "--mount", "true").CombinedOutput()
	if err != nil {
		t.Fatalf("the fake jj-vfs needs unprivileged user and mount namespaces (unshare --user --map-root-user --mount): %v\n%s", err, out)
	}
}

type fakeSubstrateOps struct {
	mu            sync.Mutex
	demoAgentdURL string
	created       []string
	suspended     []string
	deleted       []string
	createErr     map[string]error
	deleteErr     map[string]error
}

func (f *fakeSubstrateOps) record(list *[]string, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*list = append(*list, name)
}

func (f *fakeSubstrateOps) CreateActor(_ context.Context, actorName, _ string) error {
	f.record(&f.created, actorName)
	return f.createErr[actorName]
}
func (f *fakeSubstrateOps) ApplyAgyEgressPolicy(context.Context, string, bool) error { return nil }
func (f *fakeSubstrateOps) ResumeActor(context.Context, string) error                { return nil }
func (f *fakeSubstrateOps) SuspendActor(_ context.Context, actorName string) error {
	f.record(&f.suspended, actorName)
	return nil
}
func (f *fakeSubstrateOps) DeleteActor(_ context.Context, actorName string) error {
	f.record(&f.deleted, actorName)
	return f.deleteErr[actorName]
}
func (f *fakeSubstrateOps) ConnectDemoAgentd(context.Context, string) (*livewindow.DemoAgentdClient, func(), error) {
	cli, err := livewindow.NewDemoAgentdClient(f.demoAgentdURL, "", "", 8090)
	return cli, func() {}, err
}

// fakeStoreReconciler simulates StoreReconciler + MultiHeadDiverger with configurable
// pre/post head counts, errors, and no-op responses.
type fakeStoreReconciler struct {
	mu            sync.Mutex
	prepared      []string
	reconciled    []string
	headsFor      map[string]int
	postHeadsFor  map[string]int
	getHeadsErr   map[string]error
	prepareErr    error
	noDiverge     bool
	reconcileNoOp bool
	curHeads      map[string]int
}

func (f *fakeStoreReconciler) PrepareDivergentOpHeads(_ context.Context, _, sharedRepoID string, headCount int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepared = append(f.prepared, sharedRepoID)
	if f.prepareErr != nil {
		return f.prepareErr
	}
	if f.curHeads == nil {
		f.curHeads = map[string]int{}
	}
	if f.noDiverge {
		f.curHeads[sharedRepoID] = 1
		return nil
	}
	f.curHeads[sharedRepoID] = headCount
	return nil
}

func (f *fakeStoreReconciler) GetOpHeads(_ context.Context, repoID string) ([][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.getHeadsErr[repoID]; err != nil {
		return nil, err
	}
	heads := 1
	if n, ok := f.curHeads[repoID]; ok {
		heads = n
	} else if n, ok := f.headsFor[repoID]; ok {
		heads = n
	}
	return slices.Repeat([][]byte{[]byte("0123456789abcdef")}, heads), nil
}

func (f *fakeStoreReconciler) ReconcileOpHeads(_ context.Context, _, repoID string) (grpcwire.ReconcileOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconciled = append(f.reconciled, repoID)
	pre := 1
	if n, ok := f.curHeads[repoID]; ok {
		pre = n
	} else if n, ok := f.headsFor[repoID]; ok {
		pre = n
	}
	if f.curHeads == nil {
		f.curHeads = map[string]int{}
	}
	if f.reconcileNoOp || pre <= 1 {
		return grpcwire.ReconcileOpHeadsResponse{OpHeadID: []byte{0xaa, 0xbb}, Reconciled: false, MergedHeadCount: 1}, nil
	}
	if post, ok := f.postHeadsFor[repoID]; ok {
		f.curHeads[repoID] = post
	} else if _, keep := f.headsFor[repoID]; keep {
		// Preserve explicitly injected bad unit-repo head count when postHeadsFor is unset.
		f.curHeads[repoID] = pre
	} else {
		f.curHeads[repoID] = 1
	}
	return grpcwire.ReconcileOpHeadsResponse{OpHeadID: []byte{0xaa, 0xbb}, Reconciled: true, MergedHeadCount: uint32(pre)}, nil
}

type fakeMetaRecorder struct {
	mu          sync.Mutex
	resolved    []string
	mergedEdges []string
}

func (f *fakeMetaRecorder) RecordResolvedConflict(_ context.Context, _, _, mergeCommitOID string, _ map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resolved = append(f.resolved, mergeCommitOID)
	return nil
}
func (f *fakeMetaRecorder) RecordMergedInto(_ context.Context, _, sourceCommitOID, targetMergeOID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mergedEdges = append(f.mergedEdges, sourceCommitOID+"->"+targetMergeOID)
	return nil
}

// unpackStagedFiles reassembles the tar.gz that chunked stage requests carry.
func unpackStagedFiles(t *testing.T, reqs []livewindow.DemoAgentdRunRequest) map[string][]byte {
	t.Helper()
	var b64 strings.Builder
	const prefix = "printf '%s' '"
	for _, req := range reqs {
		if len(req.Commands) < 3 {
			continue
		}
		cmd := req.Commands[2]
		idx := strings.Index(cmd, prefix)
		if idx < 0 {
			continue
		}
		rest := cmd[idx+len(prefix):]
		end := strings.IndexByte(rest, '\'')
		if end < 0 {
			t.Fatalf("malformed stage printf command: %q", cmd)
		}
		b64.WriteString(rest[:end])
	}
	raw, err := base64.StdEncoding.DecodeString(b64.String())
	if err != nil {
		t.Fatalf("base64.StdEncoding.DecodeString() failed: %v", err)
	}
	gr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("gzip.NewReader() failed: %v", err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	out := make(map[string][]byte)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("tar.Reader.Next() failed: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("io.ReadAll(%q) failed: %v", hdr.Name, err)
		}
		out[hdr.Name] = data
	}
	return out
}

func fakeOID(label string) string {
	return fmt.Sprintf("%040x", []byte(fmt.Sprintf("%-20s", label))[:20])
}

// fakeDriverResolution is what a fake unit reports when nothing conflicts.
func fakeDriverResolution(label string) driverResolution {
	return driverResolution{
		MergedOID:              fakeOID("merged-" + label),
		TipCommitOID:           fakeOID("tip-" + label),
		DirectVFSMountVerified: true,
		ConflictFlag:           "false",
		AccountingChecked:      true,
		AgentWorkspace:         "mount",
		AgentSettings:          AgentSettings{Backend: config.AgentModeAgy, FilesPerSession: 8, SessionParallelism: 4, TimeoutSec: 2400},
	}
}

// fakeFleet is a demo-agentd that answers each staged driver with made-up measurements.
// It never runs a driver, so its numbers say nothing about jj.
type fakeFleet struct {
	t              *testing.T
	mu             sync.Mutex
	staged         map[string][]livewindow.DemoAgentdRunRequest
	execOrder      []string
	execAttempts   map[string]int
	execFailStatus map[string]int
	// execLosesResponse marks actors whose driver runs although the POST /run response is dropped.
	execLosesResponse map[string]bool
	lastTask          map[string]livewindow.DemoAgentdTaskStatus
	runningPolls      map[string]int
	statusPolls       map[string]int
	execEnv           map[string]map[string]string
	rawSpecs          map[string]string
	laneSpecs         map[string]laneSpec
	nodeSpecs         map[string]nodeSpec
	endBlobs          map[string]string
	mutateLane        func(spec laneSpec, out *laneDriverResult)
	mutateNode        func(spec nodeSpec, out *nodeDriverResult)
	server            *httptest.Server
}

func newFakeFleet(t *testing.T, endBlobs map[string]string) *fakeFleet {
	f := &fakeFleet{
		t:              t,
		staged:         map[string][]livewindow.DemoAgentdRunRequest{},
		execAttempts:   map[string]int{},
		execFailStatus: map[string]int{},

		execLosesResponse: map[string]bool{},
		lastTask:          map[string]livewindow.DemoAgentdTaskStatus{},
		runningPolls:      map[string]int{},
		statusPolls:       map[string]int{},
		execEnv:           map[string]map[string]string{},
		rawSpecs:          map[string]string{},
		laneSpecs:         map[string]laneSpec{},
		nodeSpecs:         map[string]nodeSpec{},
		endBlobs:          endBlobs,
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeFleet) handle(w http.ResponseWriter, r *http.Request) {
	actor := r.Header.Get("ate-target-actor")
	if idx := strings.LastIndex(actor, "/"); idx >= 0 {
		actor = actor[idx+1:]
	}
	switch r.URL.Path {
	case "/healthz":
		_ = json.NewEncoder(w).Encode(livewindow.DemoAgentdHealthResponse{Status: "ok", ClientMode: "jj-lite"})
		return
	case "/status":
		// Like demo-agentd, the fake reports the one task it knows: the last one that reached it.
		f.mu.Lock()
		f.statusPolls[actor]++
		st := f.lastTask[actor]
		if f.runningPolls[actor] > 0 {
			f.runningPolls[actor]--
			st = livewindow.DemoAgentdTaskStatus{TaskID: st.TaskID, State: "RUNNING"}
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(st)
		return
	case "/run":
	default:
		http.NotFound(w, r)
		return
	}
	var req livewindow.DemoAgentdRunRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, arg := range req.Commands {
		if len(arg) > MaxDemoAgentdArgvBytes {
			http.Error(w, "argv exceeded 48 KiB", http.StatusBadRequest)
			return
		}
	}
	if !strings.HasSuffix(req.TaskID, "-run") {
		staged := livewindow.DemoAgentdTaskStatus{TaskID: req.TaskID, State: "COMPLETED", Output: "staged ok"}
		f.mu.Lock()
		f.staged[actor] = append(f.staged[actor], req)
		f.lastTask[actor] = staged
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(staged)
		return
	}

	f.mu.Lock()
	f.execAttempts[actor]++
	failStatus := f.execFailStatus[actor]
	loseResponse := f.execLosesResponse[actor]
	files := unpackStagedFiles(f.t, f.staged[actor])
	f.execOrder = append(f.execOrder, actor)
	f.execEnv[actor] = req.Env
	f.rawSpecs[actor] = string(files[driverSpecName])
	f.mu.Unlock()
	if failStatus != 0 {
		// The request never reaches demo-agentd, so no task is recorded.
		http.Error(w, "the driver run did not reach demo-agentd", failStatus)
		return
	}

	var output string
	if strings.Contains(actor, "-auth-") {
		var spec laneSpec
		if err := json.Unmarshal(files[driverSpecName], &spec); err != nil || string(files[driverScriptName]) != laneDriverScript {
			http.Error(w, fmt.Sprintf("lane actor %s staged a bad spec or driver: %v", actor, err), http.StatusBadRequest)
			return
		}
		out := laneDriverResult{MergesDone: len(spec.Pulls), MergeLatenciesMs: slices.Repeat([]float64{12.5}, len(spec.Pulls))}
		out.driverResolution = fakeDriverResolution(spec.Category)
		if spec.Category == "fs" {
			out.Conflicts = []driverConflict{{Path: "fs/old_name.c", MarkerBlocks: 1, RenamedTo: "fs/new_name.c"}}
			out.MarkersObserved = true
			out.MergesOnConflictedLane = 1
			out.PullsAddingConflicts = 1
			out.ConflictsAdded = 1
			out.ResolvedByDeletion = []string{"fs/old_name.c"}
			out.AgentSessions = 1
			out.AgentWallMs = 1500
		}
		if spec.Rebase != nil {
			out.RebaseApplied = true
			out.RebaseConflictsCarried = 1
			out.RebaseConflictsAdded = 2
		}
		if f.mutateLane != nil {
			f.mutateLane(spec, &out)
		}
		f.mu.Lock()
		f.laneSpecs[spec.Category] = spec
		f.mu.Unlock()
		raw, _ := json.Marshal(out)
		output = laneBeginMarker + "\n" + string(raw) + "\n" + laneEndMarker + "\n"
	} else {
		var spec nodeSpec
		if err := json.Unmarshal(files[driverSpecName], &spec); err != nil || string(files[driverScriptName]) != nodeDriverScript {
			http.Error(w, fmt.Sprintf("node actor %s staged a bad spec or driver: %v", actor, err), http.StatusBadRequest)
			return
		}
		out := nodeDriverResult{MergeLatencyMs: 40}
		out.driverResolution = fakeDriverResolution(spec.NodeID)
		switch spec.NodeID {
		case "r1_m1":
			out.Conflicts = []driverConflict{{Path: "Makefile", MarkerBlocks: 1}}
		case "r2_m0":
			// The root reports a path that a lane already reported, so the sum and the distinct count differ.
			out.Conflicts = []driverConflict{{Path: "include/linux/shared.h", MarkerBlocks: 1}, {Path: "Makefile", MarkerBlocks: 2}}
		}
		if len(out.Conflicts) > 0 {
			out.MarkersObserved = true
			out.AgentSessions = 1
		}
		out.FinalBlobs = map[string]string{}
		for _, p := range spec.TruthPaths {
			out.FinalBlobs[p] = f.endBlobs[p]
		}
		for _, c := range out.Conflicts {
			out.FinalBlobs[c.Path] = f.endBlobs[c.Path]
		}
		// One verifiable file is reported with other content, so the comparison has a difference to find.
		if _, ok := out.FinalBlobs["fs/new_name.c"]; ok {
			out.FinalBlobs["fs/new_name.c"] = strings.Repeat("0", 40)
		}
		if f.mutateNode != nil {
			f.mutateNode(spec, &out)
		}
		f.mu.Lock()
		f.nodeSpecs[spec.NodeID] = spec
		f.mu.Unlock()
		raw, _ := json.Marshal(out)
		output = nodeBeginMarker + "\n" + string(raw) + "\n" + nodeEndMarker + "\n"
	}
	done := livewindow.DemoAgentdTaskStatus{TaskID: req.TaskID, State: "COMPLETED", Output: output}
	f.mu.Lock()
	f.lastTask[actor] = done
	if loseResponse {
		f.runningPolls[actor] = 2
	}
	f.mu.Unlock()
	if loseResponse {
		// The driver ran, but the gateway dropped the response.
		http.Error(w, "gateway timeout", http.StatusGatewayTimeout)
		return
	}
	_ = json.NewEncoder(w).Encode(done)
}

func swarmTestConfig(t *testing.T, fx *windowFixture, agentMode string) config.Config {
	t.Helper()
	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.RunID = "t1"
	cfg.RepoDir = fx.dir
	cfg.RepoID = "torvalds-linux"
	cfg.ProjectID = "linux-kernel-replay"
	cfg.OutDir = filepath.Join(t.TempDir(), "swarm-out")
	cfg.Mode = config.ModeSwarmMultiwayMergeTest
	cfg.AgentMode = agentMode
	cfg.ConflictVerify = config.ConflictVerifyStructural
	cfg.Categories = 8
	cfg.MergeArity = 4
	cfg.RebaseTurbulencePct = 25
	return cfg
}

func endBlobsOf(t *testing.T, fx *windowFixture, paths ...string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(paths))
	for _, p := range paths {
		blob, err := gitTry(t, fx.dir, "rev-parse", "--verify", "--quiet", fx.end+":"+p)
		if err != nil {
			blob = "(absent)"
		}
		out[p] = blob
	}
	return out
}

func laneOf(t *testing.T, sum *SwarmSummary, category string) CategoryRunResult {
	t.Helper()
	for _, lane := range sum.CategoryResults {
		if lane.Category == category {
			return lane
		}
	}
	t.Fatalf("summary has no lane %q", category)
	return CategoryRunResult{}
}

func TestOrchestrationOnly_AgyTransportWithFakeDemoAgentd(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	plan := fx.mustExtract(t, nil)
	repo, err := openGitRepo(t.Context(), "git", fx.dir)
	if err != nil {
		t.Fatalf("openGitRepo() error: %v", err)
	}
	endBlobs := endBlobsOf(t, fx, "fs/old_name.c", "fs/new_name.c", "include/linux/shared.h", "Makefile")
	cfg := swarmTestConfig(t, fx, config.AgentModeAgy)
	cfg.ServerAddr = "http://127.0.0.1:15051"
	laneActor := func(category string) string { return unitActorName("auth-"+category, cfg.RunID) }
	nodeActor := func(nodeID string) string { return unitActorName("res-"+nodeID, cfg.RunID) }

	type deps struct {
		rec    StoreReconciler
		upload func(context.Context, []string) (ingest.ClosureUploadStats, error)
		meta   MetaLineageRecorder
	}
	run := func(t *testing.T, fleet *fakeFleet, sub *fakeSubstrateOps, d deps) *SwarmSummary {
		t.Helper()
		sub.demoAgentdURL = fleet.server.URL
		sum, err := runSwarm(t.Context(), cfg, plan, runOptions{
			Transport:     newAgyTransport(cfg, sub, 2*time.Second, 5*time.Millisecond),
			TransportName: "fake-demo-agentd",
			Repo:          repo,
			Reconciler:    d.rec,
			Meta:          d.meta,
			UploadClosure: d.upload,
		})
		if err != nil {
			t.Fatalf("runSwarm() unexpected error: %v", err)
		}
		return sum
	}

	t.Run("passing_run_orders_units_and_adds_up", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		sub := &fakeSubstrateOps{}
		meta := &fakeMetaRecorder{}
		rec := &fakeStoreReconciler{}
		var uploaded []string
		actorsAtUpload := -1
		sum := run(t, fleet, sub, deps{rec: rec, meta: meta, upload: func(_ context.Context, oids []string) (ingest.ClosureUploadStats, error) {
			uploaded = oids
			sub.mu.Lock()
			actorsAtUpload = len(sub.created)
			sub.mu.Unlock()
			return ingest.ClosureUploadStats{Commits: int64(len(oids)), Trees: 7, Blobs: 9, WallSeconds: 0.5}, nil
		}})

		if !sum.Passed {
			t.Fatalf("summary passed = false (error %q), want true", sum.Error)
		}
		if actorsAtUpload != 0 || !slices.Equal(uploaded, plan.ClosureOIDs) {
			t.Errorf("closure upload saw %d actors and %d OIDs, want 0 actors and the %d plan OIDs", actorsAtUpload, len(uploaded), len(plan.ClosureOIDs))
		}
		if sum.ClosureUpload.Skipped || sum.ClosureUpload.OIDs != len(plan.ClosureOIDs) || sum.ClosureUpload.Trees != 7 || sum.ClosureUpload.Blobs != 9 {
			t.Errorf("closure_upload = %+v, want oids %d trees 7 blobs 9 not skipped", sum.ClosureUpload, len(plan.ClosureOIDs))
		}

		got := map[string]int{
			"categories_active": sum.CategoriesActive, "categories_completed": sum.CategoriesCompleted, "max_merge_arity": sum.MaxMergeArity,
			"merges_total": sum.MergesTotal, "merges_on_conflicted_lane": sum.MergesOnConflictedLane, "conflicts_created": sum.ConflictsCreated,
			"conflicted_files_distinct": sum.ConflictedFilesDistinct, "conflicts_resolved": sum.ConflictsResolved, "unresolved_conflicts": sum.UnresolvedConflicts,
			"jjconflict_leaks": sum.JJConflictLeaks, "marker_lines_left": sum.MarkerLinesLeft, "accounting_checked_units": sum.AccountingCheckedUnits,
			"accounting_mismatches": sum.AccountingMismatches, "rebase_conflicts_carried": sum.RebaseConflictsCarried, "rebase_conflicts_added": sum.RebaseConflictsAdded,
			"agent_sessions": sum.AgentSessions, "pulls_included": sum.PullsIncluded, "pulls_excluded": sum.PullsExcluded,
			"units_total": sum.UnitsTotal, "resolved_by_deletion": sum.ResolvedByDeletion, "cleanup_errors_total": sum.CleanupErrorsTotal,
		}
		// conflicts_created sums the units (1 + 1 + 2); Makefile conflicted in two nodes, so 3 paths are distinct.
		want := map[string]int{
			"categories_active": 6, "categories_completed": 6, "max_merge_arity": 3,
			"merges_total": 8, "merges_on_conflicted_lane": 1, "conflicts_created": 4,
			"conflicted_files_distinct": 3, "conflicts_resolved": 4, "unresolved_conflicts": 0,
			"jjconflict_leaks": 0, "marker_lines_left": 0, "accounting_checked_units": 9,
			"accounting_mismatches": 0, "rebase_conflicts_carried": 2, "rebase_conflicts_added": 4,
			"agent_sessions": 3, "pulls_included": 8, "pulls_excluded": 1,
			"units_total": 9, "resolved_by_deletion": 1, "cleanup_errors_total": 0,
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("summary counts = %v, want %v", got, want)
		}
		wantKinds := map[string]int{ConflictTextual: 1, ConflictDeleteModify: 1, ConflictTable: 2}
		if !reflect.DeepEqual(sum.ConflictsByKind, wantKinds) {
			t.Errorf("conflicts_by_kind = %v, want %v", sum.ConflictsByKind, wantKinds)
		}
		if wantSides := map[string]int{sidesNotReported: 4}; !reflect.DeepEqual(sum.ConflictsBySides, wantSides) {
			t.Errorf("conflicts_by_sides = %v, want %v because jj-server status reports no sides", sum.ConflictsBySides, wantSides)
		}
		if wantSettings := (AgentSettings{Backend: config.AgentModeAgy, FilesPerSession: 8, SessionParallelism: 4, TimeoutSec: 2400}); sum.AgentSettings != wantSettings {
			t.Errorf("agent_settings = %+v, want %+v", sum.AgentSettings, wantSettings)
		}
		if lane := laneOf(t, sum, "fs"); lane.ConflictsAdded != 1 || lane.ConflictsCleared != 0 || lane.AgentWorkspace != "mount" || lane.ConflictFlag != "false" || !lane.AccountingChecked {
			t.Errorf("fs lane = (added %d, cleared %d, workspace %q, flag %q, checked %t), want (1, 0, mount, false, true)",
				lane.ConflictsAdded, lane.ConflictsCleared, lane.AgentWorkspace, lane.ConflictFlag, lane.AccountingChecked)
		}
		if sum.FinalMergeCommitOID != fakeOID("tip-r2_m0") {
			t.Errorf("final_merge_commit_oid = %q, want the root node tip %q", sum.FinalMergeCommitOID, fakeOID("tip-r2_m0"))
		}
		if sum.MergeLatencyMs.Count != 8+3 {
			t.Errorf("merge_latency_ms count = %d, want 11 (8 lane merges and 3 node merges)", sum.MergeLatencyMs.Count)
		}

		// Truth is scored with real git against the fixture: Makefile was touched by a direct
		// commit and is not verifiable, and fs/new_name.c was reported with other content.
		truth := sum.Truth
		wantByKind := map[string]TruthKindCount{ConflictDeleteModify: {Verifiable: 2, Identical: 1}, ConflictTextual: {Verifiable: 1, Identical: 1}}
		if !truth.Compared || truth.CheckedFiles != 4 || truth.VerifiableFiles != 3 || truth.IdenticalFiles != 2 || !reflect.DeepEqual(truth.ByKind, wantByKind) {
			t.Errorf("truth = %+v, want compared, 4 checked, 3 verifiable, 2 identical, by_kind %v", truth, wantByKind)
		}
		if len(truth.Differing) != 1 || truth.Differing[0].Path != "fs/new_name.c" || truth.Differing[0].TruthBlob != endBlobs["fs/new_name.c"] {
			t.Errorf("truth.differing = %+v, want only fs/new_name.c against blob %s", truth.Differing, endBlobs["fs/new_name.c"])
		}

		// Every unit gets its own Actor, repository id, and in-cluster endpoints, and every Actor is deleted.
		if len(sub.created) != 9 || len(sub.deleted) != 9 || len(sub.suspended) != 9 {
			t.Errorf("actor lifecycle = created %d suspended %d deleted %d, want 9 each (6 lanes and 3 nodes)", len(sub.created), len(sub.suspended), len(sub.deleted))
		}
		repos := map[string]bool{}
		for actor, env := range fleet.execEnv {
			repos[env["JJ_SERVER_REPO"]] = true
			if env["JJ_SERVER_REPO"] != cfg.RepoID+"-"+actor {
				t.Errorf("actor %s JJ_SERVER_REPO = %q, want %q", actor, env["JJ_SERVER_REPO"], cfg.RepoID+"-"+actor)
			}
			if env["JJ_SERVER_BASE"] != plan.SinceOID || strings.Contains(env["JJ_SERVER_URL"], "127.0.0.1") {
				t.Errorf("actor %s env base %q server %q, want base %s and an in-cluster server", actor, env["JJ_SERVER_BASE"], env["JJ_SERVER_URL"], plan.SinceOID)
			}
			if fleet.execAttempts[actor] != 1 {
				t.Errorf("actor %s got %d driver run requests, want 1", actor, fleet.execAttempts[actor])
			}
		}
		if len(repos) != 9 {
			t.Errorf("distinct JJ_SERVER_REPO values = %d, want 9", len(repos))
		}
		// The resolver must not learn which upstream merge a pull is, and every unit gets the plan-wide rename map.
		for actor, raw := range fleet.rawSpecs {
			if strings.Contains(raw, "merge_oid") {
				t.Errorf("actor %s staged a spec that names merge_oid: %s", actor, raw)
			}
		}
		for category, spec := range fleet.laneSpecs {
			if !reflect.DeepEqual(spec.RenameMap, plan.RenameMap) || spec.UnitName != laneActor(category) {
				t.Errorf("lane %s spec = (renames %v, unit %q), want (%v, %q)", category, spec.RenameMap, spec.UnitName, plan.RenameMap, laneActor(category))
			}
		}
		for nodeID, spec := range fleet.nodeSpecs {
			if !reflect.DeepEqual(spec.RenameMap, plan.RenameMap) || spec.UnitName != nodeActor(nodeID) {
				t.Errorf("node %s spec = (renames %v, unit %q), want (%v, %q)", nodeID, spec.RenameMap, spec.UnitName, plan.RenameMap, nodeActor(nodeID))
			}
		}
		if want := map[string]string{"fs/old_name.c": "fs/new_name.c"}; !reflect.DeepEqual(plan.RenameMap, want) {
			t.Errorf("plan rename map = %v, want %v", plan.RenameMap, want)
		}

		// A turbulence lane starts after its target lane finished and receives that lane's tip.
		position := func(actor string) int { return slices.Index(fleet.execOrder, actor) }
		if len(plan.RebaseOps) != 2 {
			t.Fatalf("plan has %d rebase ops, want 2", len(plan.RebaseOps))
		}
		for _, op := range plan.RebaseOps {
			spec := fleet.laneSpecs[op.SourceCategory]
			if spec.Rebase == nil || spec.Rebase.TargetOID != fakeOID("tip-"+op.TargetCategory) || spec.Rebase.AfterPullIndex != op.AfterPullIndex {
				t.Errorf("lane %s rebase spec = %+v, want target tip of %s after %d", op.SourceCategory, spec.Rebase, op.TargetCategory, op.AfterPullIndex)
			}
			if position(laneActor(op.SourceCategory)) < position(laneActor(op.TargetCategory)) {
				t.Errorf("lane %s ran before its rebase target %s: order %v", op.SourceCategory, op.TargetCategory, fleet.execOrder)
			}
		}
		if spec := fleet.laneSpecs["fs"]; spec.Rebase != nil || len(spec.Pulls) != 3 {
			t.Errorf("fs lane spec = (rebase %+v, %d pulls), want no rebase and 3 pulls", spec.Rebase, len(spec.Pulls))
		}
		if spec := fleet.laneSpecs["drivers-hotspots"]; len(spec.Pulls) != 1 || len(spec.Pulls[0].Tips) != 2 {
			t.Errorf("drivers lane spec pulls = %+v, want one octopus pull with 2 tips", spec.Pulls)
		}

		// Nodes merge the reported tips in plan order, and later nodes are asked for every path that conflicted before them.
		wantRootInputs := []string{fakeOID("tip-r1_m0"), fakeOID("tip-r1_m1")}
		if got := fleet.nodeSpecs["r2_m0"].InputCommits; !slices.Equal(got, wantRootInputs) {
			t.Errorf("root node input_commits = %v, want %v", got, wantRootInputs)
		}
		wantFirstInputs := []string{fakeOID("tip-sched"), fakeOID("tip-mm"), fakeOID("tip-fs")}
		if got := fleet.nodeSpecs["r1_m0"].InputCommits; !slices.Equal(got, wantFirstInputs) {
			t.Errorf("node r1_m0 input_commits = %v, want %v", got, wantFirstInputs)
		}
		if got, want := fleet.nodeSpecs["r1_m0"].TruthPaths, []string{"fs/new_name.c", "fs/old_name.c"}; !slices.Equal(got, want) {
			t.Errorf("node r1_m0 truth_paths = %v, want %v", got, want)
		}
		if got, want := fleet.nodeSpecs["r2_m0"].TruthPaths, []string{"Makefile", "fs/new_name.c", "fs/old_name.c"}; !slices.Equal(got, want) {
			t.Errorf("root node truth_paths = %v, want %v", got, want)
		}

		if len(meta.resolved) != 3 || len(meta.mergedEdges) != 8 {
			t.Errorf("meta lineage = %d contexts and %d edges, want 3 and 8 (3+3+2 inputs)", len(meta.resolved), len(meta.mergedEdges))
		}

		// Reconcile exercises multi-head divergence on the shared reconcile repo and
		// single-head sanity checks on every unit repo without no-op reconciling them.
		wantShared := sharedReconcileRepoID(cfg.RunID)
		if !slices.Equal(rec.prepared, []string{wantShared}) {
			t.Errorf("prepared shared repos = %v, want [%q]", rec.prepared, wantShared)
		}
		if !slices.Equal(rec.reconciled, []string{wantShared}) {
			t.Errorf("reconciled repositories = %v, want only shared repo [%q] (no single-head no-ops)", rec.reconciled, wantShared)
		}
		recStats := sum.ReconcileOpHeads
		if !recStats.Ran || !recStats.Passed || recStats.SharedRepoID != wantShared ||
			recStats.ReposTotal != 9 || recStats.ReposReconciled != 9 || recStats.UnitReposSingleHeadChecked != 9 ||
			recStats.PreReconcileMaxHeads != defaultReconcileDivergentHeads || recStats.ReconciledRounds != 1 ||
			recStats.MergedHeadTotal != defaultReconcileDivergentHeads || recStats.MaxPostReconcileHeads != 1 || len(recStats.Errors) != 0 {
			t.Errorf("reconcile_op_heads = %+v, want ran+passed shared=%q pre=%d rounds=1 merged=%d post=1 unit_checked=9/9",
				recStats, wantShared, defaultReconcileDivergentHeads, defaultReconcileDivergentHeads)
		}

		outDir := cfg.BackendOutDir(cfg.Backend)
		jsonPath, err := WriteSummaryJSON(outDir, sum)
		if err != nil {
			t.Fatalf("WriteSummaryJSON(%q) error: %v", outDir, err)
		}
		raw, err := os.ReadFile(jsonPath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) failed: %v", jsonPath, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("json.Unmarshal(summary) failed: %v", err)
		}
		for _, key := range []string{"passed", "categories_completed", "categories_active", "conflicts_created", "conflicted_files_distinct", "conflicts_resolved",
			"unresolved_conflicts", "jjconflict_leaks", "marker_lines_left", "accounting_checked_units", "accounting_mismatches", "max_merge_arity",
			"final_merge_commit_oid", "merges_total", "merges_on_conflicted_lane", "conflicts_by_kind", "conflicts_by_sides", "rebase_conflicts_carried",
			"rebase_conflicts_added", "closure_upload", "closure_depth_bound_hit", "truth", "agent_sessions", "agent_settings", "agent_errors_total",
			"exchange_unexpected_files", "exchange_rejected_files", "units_total", "resolved_by_deletion", "unexpected_deletions", "cleanup_errors_total",
			"wall_seconds", "e2e_exec_wall_seconds", "total_wall_seconds", "require_truth_parity", "comparison_metadata",
			"reconcile_op_heads", "meta_lineage", "merge_latency_ms", "pulls_total", "pulls_included", "pulls_excluded"} {
			if _, ok := decoded[key]; !ok {
				t.Errorf("summary JSON is missing key %q", key)
			}
		}
		for _, key := range []string{"preservation_fidelity_pct", "preservation", "predicted_conflict_counts"} {
			if _, ok := decoded[key]; ok {
				t.Errorf("summary JSON still has removed key %q", key)
			}
		}
		if bytes.Contains(raw, []byte("merge_oid")) {
			t.Errorf("summary JSON names merge_oid")
		}
	})

	gateCases := []struct {
		name       string
		mutateLane func(laneSpec, *laneDriverResult)
		mutateNode func(nodeSpec, *nodeDriverResult)
		wantError  string
	}{
		{name: "jjconflict_leak", wantError: "jjconflict_leaks=1", mutateNode: func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.JJConflictLeaks = 1
			}
		}},
		{name: "unresolved_conflict", wantError: "unresolved_conflicts=1", mutateNode: func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.UnresolvedPaths = []string{"include/linux/shared.h"}
			}
		}},
		{name: "marker_lines_left", wantError: "marker_lines_left=2", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "fs" {
				o.MarkerLinesLeft = 2
			}
		}},
		{name: "accounting_mismatch", wantError: "accounting_mismatches=1", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "fs" {
				o.AccountingMismatch = true
			}
		}},
		{name: "no_conflicts_anywhere", wantError: "conflicts_created=0",
			mutateLane: func(_ laneSpec, o *laneDriverResult) { o.Conflicts = nil },
			mutateNode: func(_ nodeSpec, o *nodeDriverResult) { o.Conflicts = nil }},
		{name: "lane_merge_error", wantError: "categories_completed=5 of 6 active", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "arch-refactor" {
				o.MergesDone = 0
				o.MergeErrors = []string{"pull 1 (Merge tag 'arch-a'): boom"}
			}
		}},
		{name: "rebase_not_applied", wantError: "categories_completed=5 of 6 active", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "mm" {
				o.RebaseApplied = false
				o.RebaseError = "rebase refused"
			}
		}},
		{name: "lane_status_failed", wantError: "categories_completed=5 of 6 active", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "trace-bpf" {
				o.Error = "RuntimeError('jj-vfs phase merge failed (exit 1): jj-lite status failed (exit 1)')"
			}
		}},
		{name: "node_without_commit", wantError: "no final merge commit", mutateNode: func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.TipCommitOID = ""
				o.Error = "jj-vfs phase resolve failed"
			}
		}},
		{name: "agent_errors_fail_unit_and_summary", wantError: "agent_errors_total=1", mutateNode: func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.AgentErrors = []string{"swm-res-r2-m0-0: agy exit 1 quota exceeded"}
			}
		}},
		{name: "non_delete_modify_resolved_by_deletion", wantError: "unexpected_deletions=1", mutateNode: func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.ResolvedByDeletion = []string{"include/linux/shared.h"}
			}
		}},
		{name: "exchange_unexpected_files_gate", wantError: "exchange_unexpected_files=2", mutateLane: func(s laneSpec, o *laneDriverResult) {
			if s.Category == "fs" {
				o.ExchangeUnexpectedFiles = 2
			}
		}},
	}
	for _, tc := range gateCases {
		t.Run("gate_"+tc.name, func(t *testing.T) {
			fleet := newFakeFleet(t, endBlobs)
			fleet.mutateLane, fleet.mutateNode = tc.mutateLane, tc.mutateNode
			sum := run(t, fleet, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{}})
			if sum.Passed || !strings.Contains(sum.Error, tc.wantError) {
				t.Errorf("summary = (passed %t, error %q), want failed with %q", sum.Passed, sum.Error, tc.wantError)
			}
		})
	}

	t.Run("gate_verify_syntax_and_kbuild_pass_and_fail", func(t *testing.T) {
		for _, mode := range []string{config.ConflictVerifySyntax, config.ConflictVerifyKbuild} {
			// Passing verify -> unit and summary pass.
			passFleet := newFakeFleet(t, endBlobs)
			passFleet.mutateNode = func(s nodeSpec, o *nodeDriverResult) {
				if s.NodeID == "r2_m0" {
					o.VerifyChecked = 2
				}
			}
			vCfg := cfg
			vCfg.ConflictVerify = mode
			sub := &fakeSubstrateOps{demoAgentdURL: passFleet.server.URL}
			passSum, err := runSwarm(t.Context(), vCfg, plan, runOptions{
				Transport:  newAgyTransport(vCfg, sub, 2*time.Second, 5*time.Millisecond),
				Repo:       repo,
				Reconciler: &fakeStoreReconciler{},
			})
			if err != nil || !passSum.Passed {
				t.Fatalf("%s passing verify = (passed %t, err %v, summary err %q), want passed", mode, passSum.Passed, err, passSum.Error)
			}

			// Failing verify file -> unit and summary fail, diagnostic propagated to report.
			failFleet := newFakeFleet(t, endBlobs)
			failFleet.mutateNode = func(s nodeSpec, o *nodeDriverResult) {
				if s.NodeID == "r2_m0" {
					o.VerifyChecked = 2
					o.VerifyFailedFiles = []string{"include/linux/shared.h"}
					o.VerifyDiagnostics = map[string]string{"include/linux/shared.h": "include/linux/shared.h:2:1: error: syntax error"}
				}
			}
			subFail := &fakeSubstrateOps{demoAgentdURL: failFleet.server.URL}
			failSum, err := runSwarm(t.Context(), vCfg, plan, runOptions{
				Transport:  newAgyTransport(vCfg, subFail, 2*time.Second, 5*time.Millisecond),
				Repo:       repo,
				Reconciler: &fakeStoreReconciler{},
			})
			if err != nil {
				t.Fatalf("%s failing verify unexpected err: %v", mode, err)
			}
			root := failSum.TournamentRounds[len(failSum.TournamentRounds)-1].Nodes[0]
			if root.Passed || failSum.Passed || !strings.Contains(failSum.Error, "verify_failed_files=1") {
				t.Errorf("%s failing verify = (node passed %t, sum passed %t, err %q), want both false with verify_failed_files=1", mode, root.Passed, failSum.Passed, failSum.Error)
			}
			if md := RenderMarkdown(failSum); !strings.Contains(md, "error: syntax error") {
				t.Errorf("%s failing verify report missing diagnostic:\n%s", mode, md)
			}

			// Failing verify checker error -> unit and summary fail.
			errFleet := newFakeFleet(t, endBlobs)
			errFleet.mutateLane = func(s laneSpec, o *laneDriverResult) {
				if s.Category == "fs" {
					o.VerifyErrors = []string{mode + " checker could not start"}
				}
			}
			subErr := &fakeSubstrateOps{demoAgentdURL: errFleet.server.URL}
			errSum, err := runSwarm(t.Context(), vCfg, plan, runOptions{
				Transport:  newAgyTransport(vCfg, subErr, 2*time.Second, 5*time.Millisecond),
				Repo:       repo,
				Reconciler: &fakeStoreReconciler{},
			})
			if err != nil {
				t.Fatalf("%s verify error unexpected err: %v", mode, err)
			}
			if lane := laneOf(t, errSum, "fs"); lane.Passed || errSum.Passed || !strings.Contains(errSum.Error, "verify_errors=1") {
				t.Errorf("%s verify checker error = (lane passed %t, sum passed %t, err %q), want both false with verify_errors=1", mode, lane.Passed, errSum.Passed, errSum.Error)
			}
		}
	})

	t.Run("gate_require_truth_parity", func(t *testing.T) {
		// Default fakeFleet has 3 verifiable files, 2 identical (fs/new_name.c differs).
		// With RequireTruthParity=true, IdenticalFiles < VerifiableFiles must fail.
		tCfg := cfg
		tCfg.RequireTruthParity = true
		diffFleet := newFakeFleet(t, endBlobs)
		subDiff := &fakeSubstrateOps{demoAgentdURL: diffFleet.server.URL}
		diffSum, err := runSwarm(t.Context(), tCfg, plan, runOptions{
			Transport: newAgyTransport(tCfg, subDiff, 2*time.Second, 5*time.Millisecond),
			Repo:      repo,
		})
		if err != nil || diffSum.Passed || !strings.Contains(diffSum.Error, "truth_parity=") {
			t.Errorf("RequireTruthParity(diff) = (passed %t, err %q, runErr %v), want failed with truth_parity=", diffSum.Passed, diffSum.Error, err)
		}

		// With RequireTruthParity=true and all verifiable files identical -> passes!
		okFleet := newFakeFleet(t, endBlobs)
		okFleet.mutateNode = func(s nodeSpec, o *nodeDriverResult) {
			if s.NodeID == "r2_m0" {
				o.FinalBlobs["fs/new_name.c"] = endBlobs["fs/new_name.c"]
			}
		}
		subOK := &fakeSubstrateOps{demoAgentdURL: okFleet.server.URL}
		okSum, err := runSwarm(t.Context(), tCfg, plan, runOptions{
			Transport: newAgyTransport(tCfg, subOK, 2*time.Second, 5*time.Millisecond),
			Repo:      repo,
		})
		if err != nil || !okSum.Passed {
			t.Errorf("RequireTruthParity(all identical) = (passed %t, err %q, runErr %v), want passed", okSum.Passed, okSum.Error, err)
		}

		// With RequireTruthParity=true and VerifiableFiles == 0 -> must fail!
		zeroFleet := newFakeFleet(t, endBlobs)
		zeroFleet.mutateLane = func(_ laneSpec, o *laneDriverResult) {
			o.Conflicts = nil
			o.ResolvedByDeletion = nil
		}
		zeroFleet.mutateNode = func(s nodeSpec, o *nodeDriverResult) {
			// Makefile was touched by direct mainline commit -> checked=1, verifiable=0.
			if s.NodeID == "r2_m0" {
				o.Conflicts = []driverConflict{{Path: "Makefile", MarkerBlocks: 1}}
			} else {
				o.Conflicts = nil
			}
		}
		subZero := &fakeSubstrateOps{demoAgentdURL: zeroFleet.server.URL}
		zeroSum, err := runSwarm(t.Context(), tCfg, plan, runOptions{
			Transport: newAgyTransport(tCfg, subZero, 2*time.Second, 5*time.Millisecond),
			Repo:      repo,
		})
		if err != nil || zeroSum.Passed || zeroSum.Truth.VerifiableFiles != 0 || !strings.Contains(zeroSum.Error, "truth_parity=verifiable 0") {
			t.Errorf("RequireTruthParity(verifiable=0) = (passed %t, verifiable %d, err %q, runErr %v), want failed with verifiable 0",
				zeroSum.Passed, zeroSum.Truth.VerifiableFiles, zeroSum.Error, err)
		}
	})

	t.Run("gate_reconcile_leaves_two_heads_in_one_unit_repository", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		badRepo := ActorRepoID(cfg.RepoID, laneActor("mm"))
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{headsFor: map[string]int{badRepo: 2}}})
		wantError := fmt.Sprintf("reconcile=post-reconcile op heads for %s = 2, want 1", badRepo)
		if sum.Passed || !strings.Contains(sum.Error, wantError) {
			t.Errorf("summary = (passed %t, error %q), want failed with %q", sum.Passed, sum.Error, wantError)
		}
		if got := sum.ReconcileOpHeads; got.Passed || got.MaxPostReconcileHeads != 2 || got.ReposReconciled != 9 {
			t.Errorf("reconcile_op_heads = %+v, want not passed, max 2 heads, 9 repositories reconciled", got)
		}
	})

	t.Run("gate_reconcile_single_head_noop_never_passes_or_sums_merged_heads", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{noDiverge: true}})
		if sum.Passed || sum.ReconcileOpHeads.Passed || sum.ReconcileOpHeads.MergedHeadTotal != 0 || sum.ReconcileOpHeads.ReconciledRounds != 0 || sum.ReconcileOpHeads.PreReconcileMaxHeads != 1 {
			t.Errorf("single-head no-op reconcile = (passed %t, rec %+v), want failed with merged=0 rounds=0 pre_max=1", sum.Passed, sum.ReconcileOpHeads)
		}
		// Also reject a server returning reconciled=false despite >1 pre-heads.
		fleet2 := newFakeFleet(t, endBlobs)
		sum2 := run(t, fleet2, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{reconcileNoOp: true}})
		if sum2.Passed || sum2.ReconcileOpHeads.Passed || sum2.ReconcileOpHeads.MergedHeadTotal != 0 || sum2.ReconcileOpHeads.ReconciledRounds != 0 {
			t.Errorf("reconcileNoOp = (passed %t, rec %+v), want failed with merged=0 rounds=0", sum2.Passed, sum2.ReconcileOpHeads)
		}
	})

	t.Run("gate_reconcile_get_op_heads_and_prepare_errors_fail_closed", func(t *testing.T) {
		// GetOpHeads error on shared repo fails closed.
		sharedRepo := sharedReconcileRepoID(cfg.RunID)
		fleet := newFakeFleet(t, endBlobs)
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{
			getHeadsErr: map[string]error{sharedRepo: errors.New("spanner unavailable")},
		}})
		if sum.Passed || sum.ReconcileOpHeads.Passed || !strings.Contains(sum.Error, "GetOpHeads pre-reconcile("+sharedRepo+")") {
			t.Errorf("GetOpHeads shared error = (passed %t, err %q), want fail-closed", sum.Passed, sum.Error)
		}

		// GetOpHeads error on unit repo fails closed.
		badUnit := ActorRepoID(cfg.RepoID, laneActor("fs"))
		fleet2 := newFakeFleet(t, endBlobs)
		sum2 := run(t, fleet2, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{
			getHeadsErr: map[string]error{badUnit: errors.New("permission denied")},
		}})
		if sum2.Passed || sum2.ReconcileOpHeads.Passed || !strings.Contains(sum2.Error, "GetOpHeads("+badUnit+")") {
			t.Errorf("GetOpHeads unit error = (passed %t, err %q), want fail-closed", sum2.Passed, sum2.Error)
		}

		// PrepareDivergentOpHeads error fails closed.
		fleet3 := newFakeFleet(t, endBlobs)
		sum3 := run(t, fleet3, &fakeSubstrateOps{}, deps{rec: &fakeStoreReconciler{
			prepareErr: errors.New("ensure repo denied"),
		}})
		if sum3.Passed || sum3.ReconcileOpHeads.Passed || !strings.Contains(sum3.Error, "PrepareDivergentOpHeads("+sharedRepo+")") {
			t.Errorf("PrepareDivergentOpHeads error = (passed %t, err %q), want fail-closed", sum3.Passed, sum3.Error)
		}
	})

	t.Run("no_reconciler_reports_not_run_and_does_not_gate", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		if !sum.Passed || sum.ReconcileOpHeads.Ran || sum.ReconcileOpHeads.Passed {
			t.Errorf("summary = (passed %t, reconcile %+v), want passed with reconcile ran=false passed=false", sum.Passed, sum.ReconcileOpHeads)
		}
		if md := RenderMarkdown(sum); !strings.Contains(md, "| `StoreExt.ReconcileOpHeads` | not run |") {
			t.Errorf("report does not say that reconcile did not run:\n%s", md)
		}
	})

	t.Run("unavailable_conflict_flag_fails_accounting_coverage_gate", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		fleet.mutateLane = func(_ laneSpec, o *laneDriverResult) { o.ConflictFlag, o.AccountingChecked = "unavailable", false }
		fleet.mutateNode = func(_ nodeSpec, o *nodeDriverResult) { o.ConflictFlag, o.AccountingChecked = "unavailable", false }
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		if sum.Passed || sum.AccountingCheckedUnits != 0 || sum.AccountingMismatches != 0 || !strings.Contains(sum.Error, "accounting_checked_units=0/9") {
			t.Errorf("summary = (passed %t, checked units %d, mismatches %d, err %q), want failed with accounting_checked_units=0/9",
				sum.Passed, sum.AccountingCheckedUnits, sum.AccountingMismatches, sum.Error)
		}
		wantRow := "| Conflict flag disagrees with conflict list | 0 mismatches in 0 of 9 units checked | all units checked, 0 mismatches | FAIL |"
		if md := RenderMarkdown(sum); !strings.Contains(md, wantRow) {
			t.Errorf("report is missing the row %q:\n%s", wantRow, md)
		}
	})

	t.Run("lost_run_response_is_recovered_from_demo_agentd_status_without_a_second_post", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		actor := laneActor("trace-bpf")
		fleet.execLosesResponse[actor] = true
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		lane := laneOf(t, sum, "trace-bpf")
		// demo-agentd reports RUNNING twice and then the finished task.
		if fleet.execAttempts[actor] != 1 || fleet.statusPolls[actor] != 3 {
			t.Errorf("driver run for %s = (%d POST /run, %d GET /status), want (1, 3) because a second POST can run the driver twice",
				actor, fleet.execAttempts[actor], fleet.statusPolls[actor])
		}
		if !sum.Passed || !lane.Passed || lane.TipCommitOID != fakeOID("tip-trace-bpf") {
			t.Errorf("run = (passed %t, lane passed %t, lane tip %q, lane error %q), want the lane result read from the demo-agentd status",
				sum.Passed, lane.Passed, lane.TipCommitOID, lane.Error)
		}
	})

	t.Run("run_that_never_started_fails_without_a_second_post", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		actor := laneActor("trace-bpf")
		fleet.execFailStatus[actor] = http.StatusServiceUnavailable
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		lane := laneOf(t, sum, "trace-bpf")
		if fleet.execAttempts[actor] != 1 || fleet.statusPolls[actor] != demoAgentdOtherTaskPolls {
			t.Errorf("driver run for %s = (%d POST /run, %d GET /status), want (1, %d)", actor, fleet.execAttempts[actor], fleet.statusPolls[actor], demoAgentdOtherTaskPolls)
		}
		if sum.Passed || lane.Passed || !strings.Contains(lane.Error, "demo-agentd POST /run("+actor+")") || !strings.Contains(lane.Error, "did not start; it was not posted again") {
			t.Errorf("run = (passed %t, lane passed %t, lane error %q), want a failed lane that says the run did not start", sum.Passed, lane.Passed, lane.Error)
		}
	})

	t.Run("run_that_demo_agentd_rejects_fails_without_status_polls", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		actor := laneActor("trace-bpf")
		fleet.execFailStatus[actor] = http.StatusBadRequest
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		lane := laneOf(t, sum, "trace-bpf")
		if fleet.execAttempts[actor] != 1 || fleet.statusPolls[actor] != 0 {
			t.Errorf("driver run for %s = (%d POST /run, %d GET /status), want (1, 0) because demo-agentd answered", actor, fleet.execAttempts[actor], fleet.statusPolls[actor])
		}
		if sum.Passed || lane.Passed || !strings.Contains(lane.Error, "demo-agentd POST /run("+actor+")") {
			t.Errorf("run = (passed %t, lane passed %t, lane error %q), want a failed lane that names the demo-agentd run", sum.Passed, lane.Passed, lane.Error)
		}
	})

	t.Run("failed_create_still_deletes_the_actor", func(t *testing.T) {
		actor := laneActor("trace-bpf")
		for _, tc := range []struct {
			name        string
			deleteErr   error
			wantCleanup []string
		}{
			// An Actor that the failed create never made is the expected case, not a cleanup failure.
			{name: "not_found", deleteErr: fmt.Errorf("kubectl-ate [delete actor %s]: exit status 1 (Error from server (NotFound): actors %q not found)", actor, actor)},
			{name: "other_error", deleteErr: errors.New("permission denied"),
				wantCleanup: []string{"DeleteActor(" + actor + ") after the failed create: permission denied"}},
			{name: "deleted"},
		} {
			fleet := newFakeFleet(t, endBlobs)
			sub := &fakeSubstrateOps{createErr: map[string]error{actor: errors.New("quota exceeded")}, deleteErr: map[string]error{actor: tc.deleteErr}}
			sum := run(t, fleet, sub, deps{})
			lane := laneOf(t, sum, "trace-bpf")
			if !slices.Contains(sub.deleted, actor) || slices.Contains(sub.suspended, actor) {
				t.Errorf("%s: after a failed create: deleted %v, suspended %v, want a delete and no suspend for %s", tc.name, sub.deleted, sub.suspended, actor)
			}
			if !strings.Contains(lane.Error, "CreateActor("+actor+"): quota exceeded") || !slices.Equal(lane.CleanupErrors, tc.wantCleanup) {
				t.Errorf("%s: lane = (error %q, cleanup_errors %v), want the create error and cleanup errors %v", tc.name, lane.Error, lane.CleanupErrors, tc.wantCleanup)
			}
		}
	})

	t.Run("conflict_kind_follows_the_hint_of_the_unit", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		// The plan-wide rename map names fs/old_name.c, but this unit did not find the new name in its tree.
		fleet.mutateLane = func(s laneSpec, o *laneDriverResult) {
			if s.Category == "fs" {
				o.Conflicts[0].RenamedTo = ""
			}
		}
		sum := run(t, fleet, &fakeSubstrateOps{}, deps{})
		wantKinds := map[string]int{ConflictTextual: 2, ConflictDeleteModify: 0, ConflictTable: 2}
		if !reflect.DeepEqual(sum.ConflictsByKind, wantKinds) {
			t.Errorf("conflicts_by_kind = %v, want %v because no unit reported a rename hint", sum.ConflictsByKind, wantKinds)
		}
	})

	t.Run("cleanup_errors_reach_the_unit_result_and_gate_summary", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		actor := laneActor("fs")
		sub := &fakeSubstrateOps{deleteErr: map[string]error{actor: errors.New("actor still terminating")}}
		sum := run(t, fleet, sub, deps{})
		lane := laneOf(t, sum, "fs")
		wantErr := "DeleteActor(" + actor + "): actor still terminating"
		if sum.Passed || !strings.Contains(sum.Error, "cleanup_errors_total=1") {
			t.Errorf("summary = (passed %t, err %q), want failed with cleanup_errors_total=1", sum.Passed, sum.Error)
		}
		if !slices.Equal(lane.CleanupErrors, []string{wantErr}) || sum.CleanupErrorsTotal != 1 {
			t.Errorf("fs lane cleanup_errors = %v (summary total %d), want [%q] and a total of 1", lane.CleanupErrors, sum.CleanupErrorsTotal, wantErr)
		}
		if md := RenderMarkdown(sum); !strings.Contains(md, "- Cleanup error in lane fs: "+wantErr) {
			t.Errorf("report does not list the cleanup error:\n%s", md)
		}
	})

	t.Run("lane_without_tip_fails_dependent_units", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		fleet.mutateLane = func(s laneSpec, o *laneDriverResult) {
			if s.Category == "fs" {
				o.TipCommitOID = ""
			}
		}
		sub := &fakeSubstrateOps{}
		sum := run(t, fleet, sub, deps{})
		if sum.Passed || sum.FinalMergeCommitOID != "" || sum.Truth.Compared {
			t.Errorf("summary = (passed %t, final %q, truth compared %t), want failed without a final commit or comparison", sum.Passed, sum.FinalMergeCommitOID, sum.Truth.Compared)
		}
		// sched rebases onto fs, and nodes r1_m0 and r2_m0 need fs, so none of the three may start an Actor.
		for _, actor := range []string{laneActor("sched"), nodeActor("r1_m0"), nodeActor("r2_m0")} {
			if slices.Contains(sub.created, actor) {
				t.Errorf("actor %s was created although its input lane produced no tip", actor)
			}
		}
		if sum.CategoriesCompleted != 4 {
			t.Errorf("categories_completed = %d, want 4 (fs failed and sched could not rebase)", sum.CategoriesCompleted)
		}
	})

	t.Run("closure_upload_error_stops_before_any_actor", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		sub := &fakeSubstrateOps{}
		sum := run(t, fleet, sub, deps{upload: func(context.Context, []string) (ingest.ClosureUploadStats, error) {
			return ingest.ClosureUploadStats{Commits: 2}, errors.New("BatchWrite unavailable")
		}})
		if sum.Passed || !strings.Contains(sum.Error, "BatchWrite unavailable") || len(sub.created) != 0 || sum.ClosureUpload.Commits != 2 {
			t.Errorf("summary = (passed %t, error %q, actors %d, uploaded commits %d), want failed on the upload error with 0 actors and 2 commits",
				sum.Passed, sum.Error, len(sub.created), sum.ClosureUpload.Commits)
		}
	})

	t.Run("skip_flag_is_reported", func(t *testing.T) {
		fleet := newFakeFleet(t, endBlobs)
		skipCfg := cfg
		skipCfg.SwarmSkipClosureUpload = true
		sub := &fakeSubstrateOps{demoAgentdURL: fleet.server.URL}
		sum, err := runSwarm(t.Context(), skipCfg, plan, runOptions{Transport: newAgyTransport(skipCfg, sub, 2*time.Second, 5*time.Millisecond), Repo: repo})
		if err != nil {
			t.Fatalf("runSwarm() unexpected error: %v", err)
		}
		if !sum.ClosureUpload.Skipped || sum.ClosureUpload.SkipReason != "--swarm-skip-closure-upload" || !sum.Passed {
			t.Errorf("summary = (closure_upload %+v, passed %t), want skipped by the flag and passed", sum.ClosureUpload, sum.Passed)
		}
	})
}

// fakeJJLite is a stand-in for jj-lite that keeps commits as JSON files. It knows
// nothing about merging: a test tells it which merge inputs "conflict". Its status
// text follows the jj-server format: the working-copy line carries " (conflict)"
// after the 8-character commit id, and conflicted paths are listed bare. Its
// conflict text follows the markers that jj-lib 0.47 writes.
const fakeJJLite = `#!/usr/bin/env python3
import hashlib, json, os, re, sys

ROOT = os.environ["FAKE_JJ_DIR"]
REPO = os.environ["JJ_SERVER_REPO"]
MARK = ("<<<<<<< conflict 1 of 1\n%%%%%%% diff from: base\n\\\\\\\\\\\\\\        to: side #1\n-old\n+one\n"
        "+++++++ side #2\ntwo\n>>>>>>> conflict 1 of 1 ends\n")
BEGIN = re.compile(r"^<{7,} [Cc]onflict \d+ of \d+", re.M)
RULES = json.load(open(os.path.join(ROOT, "rules.json")))
QUERY_MAX_BYTES = 65536


def cpath(oid):
    return os.path.join(ROOT, "commits", oid + ".json")


def load(oid):
    try:
        return json.load(open(cpath(oid)))
    except FileNotFoundError:
        return {"parents": [], "conflicts": [], "files": dict(RULES["base_files"])}


def store(parents, conflicts, files, salt):
    oid = hashlib.sha1(json.dumps([parents, sorted(conflicts), files, salt], sort_keys=True).encode()).hexdigest()
    tmp = cpath(oid) + "." + str(os.getpid())
    json.dump({"parents": parents, "conflicts": sorted(conflicts), "files": files}, open(tmp, "w"))
    os.replace(tmp, cpath(oid))
    return oid


def ws_path():
    return os.path.join(ROOT, "ws-" + REPO + ".json")


def get_ws():
    return json.load(open(ws_path()))


def set_ws(ws):
    json.dump(ws, open(ws_path(), "w"))


def log(line):
    with open(os.path.join(ROOT, "calls.log"), "a") as fh:
        fh.write(REPO + " " + line + "\n")


def checkout(commit):
    for path, content in commit["files"].items():
        if content is None:
            if os.path.exists(path):
                os.remove(path)
            continue
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as fh:
            fh.write(content)


def snapshot(ws):
    cur = load(ws["at"])
    files = {p: (open(p).read() if os.path.isfile(p) else None) for p in cur["files"]}
    still = [p for p in cur["conflicts"]
             if p in RULES["absent_conflict_paths"] or (files.get(p) is not None and BEGIN.search(files[p]))]
    if files != cur["files"] or still != cur["conflicts"]:
        ws["at"] = store(cur["parents"], still, files, "snap-" + ws["at"])
    return ws


def repo_matches(rule):
    return bool(RULES.get(rule)) and RULES[rule] in REPO


def oneliner(oid, description):
    conflict = " (conflict)" if load(oid)["conflicts"] and RULES["flag_mode"] != "never" else ""
    return "kkkkkkkk dev@kernel.example 2026-01-01 00:00:00 +00:00 %s%s %s" % (oid[:8], conflict, description)


def status_text(ws):
    commit = load(ws["at"])
    out = []
    if repo_matches("status_pad_repo_substring"):
        out.append("Working copy changes:")
        out += ["M drivers/pad/generated_file_%05d_with_a_long_name.c" % i for i in range(2400)]
    else:
        out.append("The working copy has no changes.")
    if RULES["flag_mode"] != "omit_line":
        out.append("Working copy  (@) : " + oneliner(ws["at"], "(no description set)"))
    out.append("Parent commit (@-): " + oneliner(ws["prev"], "parent"))
    if commit["conflicts"]:
        out.append("There are unresolved conflicts at these paths:")
        out += commit["conflicts"]
    # jj-server cuts the text at its query limit and jj-lite prints the rest without a notice.
    return ("\n".join(out) + "\n").encode()[:QUERY_MAX_BYTES].decode(errors="ignore")


def main():
    args = sys.argv[1:]
    cmd = args[0]
    if cmd == "__mount":
        base = load(args[1])
        ws = {"at": store([args[1]], base["conflicts"], base["files"], "wc-" + REPO + args[1]), "prev": args[1], "seq": 0}
        checkout(base)
        set_ws(ws)
        log("mount " + args[1])
        return 0
    ws = get_ws()
    if cmd == "new":
        revs, i = [], 1
        while i < len(args):
            if args[i] == "-m":
                i += 2
                continue
            revs.append(args[i])
            i += 1
        ws = snapshot(ws)
        conflicts, files = set(), {}
        base_files = RULES["base_files"]
        for rev in revs:
            parent = load(rev)
            conflicts |= set(parent["conflicts"]) | set(RULES["conflicts_by_input"].get(rev, []))
            for path, content in parent["files"].items():
                # A side that changed a file wins over a side that still has the base content.
                if path not in files or (path in base_files and files[path] == base_files[path]):
                    files[path] = content
        for part, paths in RULES["conflicts_by_repo_substring"].items():
            if part in REPO:
                conflicts |= set(paths)
        for rev in revs:
            for path in RULES["clears_by_input"].get(rev, []):
                conflicts.discard(path)
                files[path] = "merged without conflict\n"
        for path in conflicts:
            if path in RULES["absent_conflict_paths"]:
                files[path] = None
            elif files.get(path) is None or not BEGIN.search(files[path]):
                files[path] = MARK
        ws["seq"] += 1
        ws["prev"] = revs[0]
        ws["at"] = store(revs, conflicts, files, "new-%s-%d" % (REPO, ws["seq"]))
        checkout(load(ws["at"]))
        set_ws(ws)
        log("new " + " ".join(revs))
        return 0
    if cmd == "log":
        rev, template = args[args.index("-r") + 1], args[args.index("-T") + 1]
        if template != "commit_id":
            # jj-server knows only commit_id, change_id, and description and echoes anything else.
            sys.stdout.write(template)
            return 0
        sys.stdout.write(ws["at"] if rev == "@" else ws["prev"])
        return 0
    if cmd == "status":
        if repo_matches("status_fail_repo_substring"):
            sys.stderr.write("Error: workspace query failed: backend unavailable\n")
            return 1
        ws = snapshot(ws)
        set_ws(ws)
        sys.stdout.write(status_text(ws))
        return 0
    if cmd == "commit":
        ws = snapshot(ws)
        commit = load(ws["at"])
        ws["prev"] = ws["at"]
        ws["at"] = store([ws["prev"]], commit["conflicts"], commit["files"], "wc-after-commit-" + REPO)
        set_ws(ws)
        log("commit")
        return 0
    if cmd == "rebase":
        ws = snapshot(ws)
        commit = load(ws["at"])
        conflicts, files = set(commit["conflicts"]), dict(commit["files"])
        for part, paths in RULES["rebase_conflicts_by_repo_substring"].items():
            if part in REPO:
                conflicts |= set(paths)
                files.update({path: MARK for path in paths})
        ws["at"] = store(commit["parents"], conflicts, files, "rebased-" + " ".join(args))
        checkout(load(ws["at"]))
        set_ws(ws)
        log("rebase " + " ".join(args[1:]))
        return 0
    sys.stderr.write("fake jj-lite: unsupported command %r\n" % (args,))
    return 2


sys.exit(main())
`

// fakeJJVFS stands in for jj-vfs. Like the real one it enters a private user and
// mount namespace, mounts a filesystem on the mountpoint that only its child can
// see, writes the ready file, runs the child, and removes the ready file.
const fakeJJVFS = `#!/usr/bin/env bash
set -euo pipefail
export FAKE_VFS_MOUNT="" FAKE_VFS_BASE="" FAKE_VFS_READY=""
shift
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mountpoint) FAKE_VFS_MOUNT="$2"; shift 2 ;;
    --base-commit) FAKE_VFS_BASE="$2"; shift 2 ;;
    --ready-file) FAKE_VFS_READY="$2"; shift 2 ;;
    --) shift; break ;;
    *) shift 2 ;;
  esac
done
exec unshare --user --map-root-user --mount bash -c '
set -euo pipefail
mount -t tmpfs tmpfs "${FAKE_VFS_MOUNT}"
cd "${FAKE_VFS_MOUNT}"
jj-lite __mount "${FAKE_VFS_BASE}"
printf "{\"pid\": %d, \"mountpoint\": \"%s\"}\n" "$$" "${FAKE_VFS_MOUNT}" > "${FAKE_VFS_READY}"
rc=0
"$@" || rc=$?
rm -f "${FAKE_VFS_READY}"
exit "${rc}"
' fake-jj-vfs "$@"
`

type fakeJJRules struct {
	BaseFiles                map[string]*string  `json:"base_files"`
	ConflictsByInput         map[string][]string `json:"conflicts_by_input"`
	ConflictsByRepoSubstring map[string][]string `json:"conflicts_by_repo_substring"`
	// ClearsByInput names paths that stop conflicting when a merge has that input.
	ClearsByInput map[string][]string `json:"clears_by_input"`
	// RebaseConflictsByRepoSubstring names paths that a rebase makes conflicted.
	RebaseConflictsByRepoSubstring map[string][]string `json:"rebase_conflicts_by_repo_substring"`
	// AbsentConflictPaths names conflicted paths that have no file in the working copy.
	AbsentConflictPaths []string `json:"absent_conflict_paths"`
	// FlagMode is "truthful", "never" (no conflict mark is ever printed), or
	// "omit_line" (the working-copy line is missing).
	FlagMode                string `json:"flag_mode"`
	StatusFailRepoSubstring string `json:"status_fail_repo_substring"`
	StatusPadRepoSubstring  string `json:"status_pad_repo_substring"`
}

// installFakeJJ puts the fake jj-lite and jj-vfs first on PATH and returns the fake store directory.
func installFakeJJ(t *testing.T, rules fakeJJRules) string {
	t.Helper()
	binDir := filepath.Join(t.TempDir(), "bin")
	store := filepath.Join(t.TempDir(), "fakejj")
	for _, dir := range []string{binDir, filepath.Join(store, "commits")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) failed: %v", dir, err)
		}
	}
	for name, body := range map[string]string{"jj-lite": fakeJJLite, "jj-vfs": fakeJJVFS} {
		if err := os.WriteFile(filepath.Join(binDir, name), []byte(body), 0o755); err != nil {
			t.Fatalf("os.WriteFile(%s) failed: %v", name, err)
		}
	}
	if rules.ConflictsByInput == nil {
		rules.ConflictsByInput = map[string][]string{}
	}
	if rules.ConflictsByRepoSubstring == nil {
		rules.ConflictsByRepoSubstring = map[string][]string{}
	}
	if rules.BaseFiles == nil {
		rules.BaseFiles = map[string]*string{}
	}
	if rules.ClearsByInput == nil {
		rules.ClearsByInput = map[string][]string{}
	}
	if rules.RebaseConflictsByRepoSubstring == nil {
		rules.RebaseConflictsByRepoSubstring = map[string][]string{}
	}
	if rules.AbsentConflictPaths == nil {
		rules.AbsentConflictPaths = []string{}
	}
	raw, err := json.Marshal(rules)
	if err != nil {
		t.Fatalf("json.Marshal(rules) failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "rules.json"), raw, 0o644); err != nil {
		t.Fatalf("os.WriteFile(rules.json) failed: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_JJ_DIR", store)
	return store
}

var (
	promptDirRE    = regexp.MustCompile(`Directory (\S+) holds only the conflicted files`)
	promptFileRE   = regexp.MustCompile(`^- (\S+) \(`)
	promptRenameRE = regexp.MustCompile(`RENAMED this file to (\S+),`)
)

// fakeLauncher answers POST /spawn like the Marina launcher. Like a real session
// it runs outside the jj-vfs namespace, so it can only reach the exchange
// directory a prompt names. It "resolves" each listed file by writing the content
// the test chose for it.
type fakeLauncher struct {
	mu sync.Mutex
	// forbidden is the directory that holds the unit mountpoints; no prompt may name it.
	forbidden  string
	tasks      []string
	prompts    []string
	models     []string
	violations []string
	content    map[string]string
	skip       map[string]bool
	// strayFile is written once into an exchange directory although no prompt asks for it.
	strayFile string
	// afterEdits, when set, changes the exchange directory after the files were resolved.
	afterEdits func(exchange string)
	// absent names listed files that the tree does not hold; the launcher expects them to be missing and leaves them so.
	absent map[string]bool
	server *httptest.Server
}

func newFakeLauncher(t *testing.T, content map[string]string) *fakeLauncher {
	l := &fakeLauncher{content: content, skip: map[string]bool{}}
	l.server = httptest.NewServer(http.HandlerFunc(l.handle))
	t.Cleanup(l.server.Close)
	return l
}

func (l *fakeLauncher) handle(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	refuse := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		l.violations = append(l.violations, msg)
		http.Error(w, msg, http.StatusBadRequest)
	}
	if r.URL.Path != "/spawn" || r.URL.Query().Get("wait") != "true" || r.URL.Query().Get("archive") != "true" {
		refuse("got %s, want POST /spawn?wait=true&archive=true", r.URL)
		return
	}
	var body struct {
		Tasks []struct {
			Name       string `json:"name"`
			Prompt     string `json:"prompt"`
			ResultFile string `json:"result_file"`
			Model      string `json:"model"`
		} `json:"tasks"`
		Wait    bool `json:"wait"`
		Archive bool `json:"archive"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !body.Wait || !body.Archive || len(body.Tasks) == 0 {
		refuse("bad spawn body: %v", err)
		return
	}

	type edit struct{ path, renamedTo string }
	var edits []edit
	listed := map[string]bool{}
	exchange := ""
	sessions := make([]map[string]any, 0, len(body.Tasks))
	for _, task := range body.Tasks {
		l.tasks = append(l.tasks, task.Name)
		l.prompts = append(l.prompts, task.Prompt)
		l.models = append(l.models, task.Model)
		if l.forbidden != "" && strings.Contains(task.Prompt, l.forbidden) {
			refuse("task %s: the prompt names the mount directory %s, which a session cannot see", task.Name, l.forbidden)
			return
		}
		if !strings.HasPrefix(task.ResultFile, "/tmp/swm-state-") {
			refuse("task %s: result_file %q is not under /tmp/swm-state-", task.Name, task.ResultFile)
			return
		}
		dir := promptDirRE.FindStringSubmatch(task.Prompt)
		if dir == nil || (exchange != "" && dir[1] != exchange) {
			refuse("task %s: the prompt names no exchange directory, or another one than the batch", task.Name)
			return
		}
		exchange = dir[1]
		for _, line := range strings.Split(task.Prompt, "\n") {
			m := promptFileRE.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			e := edit{path: m[1]}
			listed[m[1]] = true
			if rn := promptRenameRE.FindStringSubmatch(line); rn != nil {
				e.renamedTo = rn[1]
				listed[rn[1]] = true
			}
			edits = append(edits, e)
		}
		sessions = append(sessions, map[string]any{
			"name":            task.Name,
			"conversation_id": "conv-" + task.Name,
			"state":           "idle",
			"done":            true,
			"archived":        true,
			"model":           task.Model,
			"turns":           2,
			"usage":           map[string]any{"input_tokens": 250, "output_tokens": 60},
		})
	}

	// A session sees the exchange directory only, and that directory holds the listed files and nothing else.
	var present []string
	err := filepath.WalkDir(exchange, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(exchange, path)
		present = append(present, rel)
		return err
	})
	if err != nil {
		refuse("walking the exchange directory %s: %v", exchange, err)
		return
	}
	slices.Sort(present)
	maps.DeleteFunc(listed, func(path string, _ bool) bool { return l.absent[path] })
	if want := slices.Sorted(maps.Keys(listed)); !slices.Equal(present, want) {
		refuse("exchange directory holds %v, want exactly the listed files %v", present, want)
		return
	}

	for _, e := range edits {
		if l.skip[e.path] || l.absent[e.path] {
			continue
		}
		target := e.path
		if e.renamedTo != "" {
			_ = os.Remove(filepath.Join(exchange, e.path))
			target = e.renamedTo
		}
		content, ok := l.content[target]
		if !ok {
			content = "resolved by the fake launcher\n"
		}
		if err := os.WriteFile(filepath.Join(exchange, target), []byte(content), 0o644); err != nil {
			refuse("writing %s: %v", target, err)
			return
		}
	}
	if l.strayFile != "" {
		stray := filepath.Join(exchange, l.strayFile)
		if err := os.MkdirAll(filepath.Dir(stray), 0o755); err == nil {
			_ = os.WriteFile(stray, []byte("a plan nobody asked for\n"), 0o644)
		}
		l.strayFile = ""
	}
	if l.afterEdits != nil {
		l.afterEdits(exchange)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"sessions": sessions})
}

func TestOrchestrationOnly_LocalTransportRunsDriversAgainstFakeJJAndFakeLauncher(t *testing.T) {
	requirePython(t)
	requireUserNamespaces(t)
	useHermeticGit(t)
	fx := newWindowFixture(t)
	plan := fx.mustExtract(t, nil)
	repo, err := openGitRepo(t.Context(), "git", fx.dir)
	if err != nil {
		t.Fatalf("openGitRepo() error: %v", err)
	}
	endContent := map[string]string{}
	for _, p := range []string{"fs/new_name.c", "include/linux/shared.h", "Makefile", "MAINTAINERS"} {
		endContent[p] = gitIn(t, fx.dir, "show", fx.end+":"+p) + "\n"
	}
	placeholder := "the renamed file before the other side's edit\n"
	rules := func(flagMode string) fakeJJRules {
		return fakeJJRules{
			BaseFiles:                map[string]*string{"fs/new_name.c": &placeholder},
			ConflictsByInput:         map[string][]string{fx.tips["fs-edit-old"]: {"fs/old_name.c"}},
			ConflictsByRepoSubstring: map[string][]string{"-res-r2-m0-": {"include/linux/shared.h", "Makefile", "MAINTAINERS"}},
			FlagMode:                 flagMode,
		}
	}
	t.Setenv("SWARM_FILES_PER_SESSION", "2")
	t.Setenv("SWARM_SESSION_PARALLELISM", "3")
	t.Setenv("SWARM_AGENT_TIMEOUT_SEC", "120")
	t.Setenv("SWARM_AGENT_MODEL", "test-model")

	newCfg := func(t *testing.T, launcher *fakeLauncher) (config.Config, string) {
		t.Helper()
		cfg := swarmTestConfig(t, fx, config.AgentModeJetski)
		cfg.SwarmFilesPerSession = 2
		cfg.SwarmSessionParallelism = 3
		cfg.SwarmAgentTimeoutSec = 120
		cfg.SwarmAgentModel = "test-model"
		cfg.ServerAddr = "http://jj-server.test:50051"
		cfg.MarinaLauncherURL = launcher.server.URL
		workDir := filepath.Join(cfg.OutDir, "swarm-work")
		launcher.forbidden = workDir
		return cfg, workDir
	}
	run := func(t *testing.T, launcher *fakeLauncher) *SwarmSummary {
		t.Helper()
		cfg, workDir := newCfg(t, launcher)
		sum, err := runSwarm(t.Context(), cfg, plan, runOptions{Transport: newLocalTransport(cfg, workDir), TransportName: "local-fakes", Repo: repo})
		if err != nil {
			t.Fatalf("runSwarm() unexpected error: %v", err)
		}
		if len(launcher.violations) != 0 {
			t.Errorf("fake launcher refused requests: %v", launcher.violations)
		}
		return sum
	}
	allUnits := func(sum *SwarmSummary) []reportUnit { return sum.reportUnits() }

	t.Run("drivers_measure_merge_resolve_and_commit", func(t *testing.T) {
		store := installFakeJJ(t, rules("truthful"))
		launcher := newFakeLauncher(t, endContent)
		sum := run(t, launcher)
		if !sum.Passed {
			for _, lane := range sum.CategoryResults {
				t.Logf("lane %s: %+v", lane.Category, lane)
			}
			t.Fatalf("summary passed = false (error %q), want true", sum.Error)
		}
		got := map[string]int{
			"categories_completed": sum.CategoriesCompleted, "merges_total": sum.MergesTotal, "merges_on_conflicted_lane": sum.MergesOnConflictedLane,
			"conflicts_created": sum.ConflictsCreated, "conflicted_files_distinct": sum.ConflictedFilesDistinct, "conflicts_resolved": sum.ConflictsResolved,
			"unresolved_conflicts": sum.UnresolvedConflicts, "marker_lines_left": sum.MarkerLinesLeft, "jjconflict_leaks": sum.JJConflictLeaks,
			"accounting_checked_units": sum.AccountingCheckedUnits, "accounting_mismatches": sum.AccountingMismatches, "agent_sessions": sum.AgentSessions,
			"verify_checked": sum.VerifyChecked, "verify_failed_files": sum.VerifyFailedFiles, "exchange_unexpected_files": sum.ExchangeUnexpectedFiles,
			"exchange_rejected_files": sum.ExchangeRejectedFiles, "resolved_by_deletion": sum.ResolvedByDeletion, "units_total": sum.UnitsTotal,
		}
		// The fs lane conflicts on its third merge, so no merge runs on a conflicted lane. The marker
		// recheck sees the rename target of the fs lane and the 3 files of the root node.
		want := map[string]int{
			"categories_completed": 6, "merges_total": 8, "merges_on_conflicted_lane": 0,
			"conflicts_created": 4, "conflicted_files_distinct": 4, "conflicts_resolved": 4,
			"unresolved_conflicts": 0, "marker_lines_left": 0, "jjconflict_leaks": 0,
			"accounting_checked_units": 9, "accounting_mismatches": 0, "agent_sessions": 3,
			"verify_checked": 4, "verify_failed_files": 0, "exchange_unexpected_files": 0,
			"exchange_rejected_files": 0, "resolved_by_deletion": 1, "units_total": 9,
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("summary counts = %v, want %v", got, want)
		}
		wantKinds := map[string]int{ConflictTextual: 1, ConflictDeleteModify: 1, ConflictTable: 2}
		if !reflect.DeepEqual(sum.ConflictsByKind, wantKinds) {
			t.Errorf("conflicts_by_kind = %v, want %v", sum.ConflictsByKind, wantKinds)
		}
		if wantSettings := (AgentSettings{Backend: config.AgentModeJetski, Workspace: config.AgentWorkspaceExchange, FilesPerSession: 2, SessionParallelism: 3, TimeoutSec: 120, Model: "test-model"}); sum.AgentSettings != wantSettings {
			t.Errorf("agent_settings = %+v, want %+v from the SWARM_* environment", sum.AgentSettings, wantSettings)
		}
		if sum.AgentModel != "test-model" || sum.AgentTurns != 6 || sum.AgentInputTokens != 750 || sum.AgentOutputTokens != 180 {
			t.Errorf("jetski telemetry = (model %q, turns %d, in %d, out %d), want (test-model, 6, 750, 180)",
				sum.AgentModel, sum.AgentTurns, sum.AgentInputTokens, sum.AgentOutputTokens)
		}
		if len(sum.VerifyErrors) != 0 {
			t.Errorf("verify_errors = %v, want none", sum.VerifyErrors)
		}

		for _, unit := range allUnits(sum) {
			// Every unit read "false" from the working-copy line after resolution and compared it with the conflict list.
			if unit.res.ConflictFlag != "false" || !unit.res.AccountingChecked || unit.res.AccountingMismatch {
				t.Errorf("%s = (flag %q, checked %t, mismatch %t), want (false, true, false)", unit.id, unit.res.ConflictFlag, unit.res.AccountingChecked, unit.res.AccountingMismatch)
			}
			if unit.res.AgentWorkspace != "exchange" || !unit.res.DirectVFSMountVerified {
				t.Errorf("%s = (agent workspace %q, mount verified %t), want (exchange, true)", unit.id, unit.res.AgentWorkspace, unit.res.DirectVFSMountVerified)
			}
		}
		for _, lane := range sum.CategoryResults {
			if lane.MergeLatencyMs.Count != lane.Pulls {
				t.Errorf("lane %s has %d merge latencies, want %d", lane.Category, lane.MergeLatencyMs.Count, lane.Pulls)
			}
		}
		fsLane := laneOf(t, sum, "fs")
		wantConflict := []ConflictRecord{{Path: "fs/old_name.c", Kind: ConflictDeleteModify, MarkerBlocks: 1, RenamedTo: "fs/new_name.c"}}
		if !reflect.DeepEqual(fsLane.Conflicts, wantConflict) || fsLane.PullsAddingConflicts != 1 || fsLane.ConflictsAdded != 1 || fsLane.ConflictsCleared != 0 || !fsLane.ConflictMarkersObserved {
			t.Errorf("fs lane = (conflicts %+v, pulls adding %d, added %d, cleared %d, markers %t), want (%+v, 1, 1, 0, true)",
				fsLane.Conflicts, fsLane.PullsAddingConflicts, fsLane.ConflictsAdded, fsLane.ConflictsCleared, fsLane.ConflictMarkersObserved, wantConflict)
		}
		if want := []string{"conv-swm-auth-fs-t1-0"}; !slices.Equal(fsLane.AgentConversationIDs, want) {
			t.Errorf("fs lane agent_conversation_ids = %v, want %v", fsLane.AgentConversationIDs, want)
		}
		if want := []string{"fs/old_name.c"}; !slices.Equal(fsLane.ResolvedByDeletion, want) {
			t.Errorf("fs lane resolved_by_deletion = %v, want %v because the session deleted the file that was renamed away", fsLane.ResolvedByDeletion, want)
		}
		root := sum.TournamentRounds[len(sum.TournamentRounds)-1].Nodes[0]
		if want := []string{"conv-swm-res-r2-m0-t1-0", "conv-swm-res-r2-m0-t1-1"}; !slices.Equal(root.AgentConversationIDs, want) {
			t.Errorf("root node agent_conversation_ids = %v, want %v", root.AgentConversationIDs, want)
		}

		// The root driver hashed the files the fake launcher wrote, and git says which of them are verifiable.
		truth := sum.Truth
		wantByKind := map[string]TruthKindCount{ConflictDeleteModify: {Verifiable: 2, Identical: 2}, ConflictTextual: {Verifiable: 1, Identical: 1}}
		if !truth.Compared || truth.CheckedFiles != 5 || truth.VerifiableFiles != 3 || truth.IdenticalFiles != 3 || len(truth.Differing) != 0 || !reflect.DeepEqual(truth.ByKind, wantByKind) {
			t.Errorf("truth = %+v, want compared, 5 checked, 3 verifiable, 3 identical, by_kind %v", truth, wantByKind)
		}

		// Agent sessions: one for the fs lane and two for the 3 root files at 2 files per session; no session for clean units.
		slices.Sort(launcher.tasks)
		wantTasks := []string{"swm-auth-fs-t1-0", "swm-res-r2-m0-t1-0", "swm-res-r2-m0-t1-1"}
		if !slices.Equal(launcher.tasks, wantTasks) {
			t.Errorf("launcher tasks = %v, want %v", launcher.tasks, wantTasks)
		}
		if !slices.Equal(launcher.models, []string{"test-model", "test-model", "test-model"}) {
			t.Errorf("launcher task models = %v, want test-model for each task", launcher.models)
		}
		for _, prompt := range launcher.prompts {
			if strings.Contains(prompt, "/workspace") || !strings.Contains(prompt, "/tmp/swm-state-") {
				t.Errorf("prompt does not name an exchange directory under /tmp/swm-state-:\n%s", prompt)
			}
			for _, rule := range []string{"1. Edit each file in place", "2. Remove every conflict marker line", "3. If a side is absent in a conflict, the file may have been deleted on that side",
				"4. Use only the content in", "5. Do not run jj or git commands", "6. This is a file-editing task only", "'<<<<<<< Conflict N of M'", "'%%%%%%%'"} {
				if !strings.Contains(prompt, rule) {
					t.Errorf("prompt is missing %q:\n%s", rule, prompt)
				}
			}
			if strings.Contains(prompt, "one side deleted") || strings.Contains(prompt, "merge_oid") {
				t.Errorf("prompt claims a deletion or names an upstream merge:\n%s", prompt)
			}
		}

		rawCalls, err := os.ReadFile(filepath.Join(store, "calls.log"))
		if err != nil {
			t.Fatalf("os.ReadFile(calls.log) failed: %v", err)
		}
		calls := strings.Split(strings.TrimSpace(string(rawCalls)), "\n")
		callsOf := func(repoPart, verb string) []string {
			var out []string
			for _, line := range calls {
				repoID, rest, _ := strings.Cut(line, " ")
				if strings.Contains(repoID, repoPart) && strings.HasPrefix(rest, verb+" ") {
					out = append(out, strings.TrimPrefix(rest, verb+" "))
				}
			}
			return out
		}
		repos := map[string]bool{}
		for _, line := range calls {
			repoID, _, _ := strings.Cut(line, " ")
			repos[repoID] = true
		}
		if len(repos) != 9 {
			t.Errorf("distinct JJ_SERVER_REPO values seen by jj-lite = %d, want 9 (6 lanes and 3 nodes)", len(repos))
		}

		// Lane merges name explicit commits: the first parent is since, then the previous merge commit.
		fsNew := callsOf("-auth-fs-", "new")
		if len(fsNew) != 3 || fsNew[0] != plan.SinceOID+" "+fx.tips["fs-topic"] {
			t.Fatalf("fs lane jj-lite new calls = %v, want 3 calls starting with since and the fs-topic tip", fsNew)
		}
		for i, tip := range []string{fx.tips["fs-rename"], fx.tips["fs-edit-old"]} {
			parents := strings.Fields(fsNew[i+1])
			if len(parents) != 2 || parents[1] != tip || parents[0] == plan.SinceOID || strings.Contains(fsNew[i+1], "@") {
				t.Errorf("fs lane merge %d parents = %v, want the previous merge commit id and tip %s", i+2, parents, tip)
			}
		}
		if got, want := callsOf("-auth-drivers-hotspots-", "new"), []string{plan.SinceOID + " " + fx.tips["drv-a"] + " " + fx.tips["drv-b"]}; !slices.Equal(got, want) {
			t.Errorf("octopus lane jj-lite new calls = %v, want %v", got, want)
		}

		// Each unit mounts the base first and then the commit it built, which is the conflicted one when there are conflicts.
		fsMounts := callsOf("-auth-fs-", "mount")
		if len(fsMounts) != 2 || fsMounts[0] != plan.SinceOID || fsMounts[1] != fsLane.ConflictedOID || fsLane.ConflictedOID == "" {
			t.Errorf("fs lane mounts = %v, want since then the conflicted commit %q", fsMounts, fsLane.ConflictedOID)
		}

		// The mid-flight rebase keeps the first pull as a parent: -s <first merge> -d <target tip> -d <first pull tip>.
		for _, op := range plan.RebaseOps {
			rebases := callsOf("-auth-"+op.SourceCategory+"-", "rebase")
			firstTip := fx.tips[map[string]string{"sched": "sched-a", "mm": "mm-topic"}[op.SourceCategory]]
			targetTip := laneOf(t, sum, op.TargetCategory).TipCommitOID
			wantTail := " -d " + targetTip + " -d " + firstTip
			if len(rebases) != 1 || !strings.HasPrefix(rebases[0], "-s ") || !strings.HasSuffix(rebases[0], wantTail) || targetTip == "" {
				t.Errorf("lane %s rebase calls = %v, want one call `-s <first merge>%s`", op.SourceCategory, rebases, wantTail)
			}
		}

		// The root node merges the two round-1 tips in plan order.
		var round1 []string
		for _, node := range sum.TournamentRounds[0].Nodes {
			round1 = append(round1, node.ResolvedCommitOID)
		}
		if got, want := callsOf("-res-r2-m0-", "new"), []string{strings.Join(round1, " ")}; !slices.Equal(got, want) {
			t.Errorf("root node jj-lite new calls = %v, want %v", got, want)
		}
	})

	t.Run("unresolved_file_fails_the_run", func(t *testing.T) {
		installFakeJJ(t, rules("truthful"))
		launcher := newFakeLauncher(t, endContent)
		launcher.skip["Makefile"] = true
		sum := run(t, launcher)
		// The fake conflict text has a begin line, three section lines, and an end line.
		if sum.Passed || sum.UnresolvedConflicts != 1 || sum.MarkerLinesLeft != 5 || sum.ConflictsResolved != 3 || sum.VerifyFailedFiles != 1 || sum.AccountingMismatches != 0 {
			t.Errorf("summary = (passed %t, unresolved %d, marker lines %d, resolved %d, verify failed %d, mismatches %d), want (false, 1, 5, 3, 1, 0)",
				sum.Passed, sum.UnresolvedConflicts, sum.MarkerLinesLeft, sum.ConflictsResolved, sum.VerifyFailedFiles, sum.AccountingMismatches)
		}
		if !strings.Contains(sum.Error, "unresolved_conflicts=1") || !strings.Contains(sum.Error, "marker_lines_left=5") {
			t.Errorf("summary error = %q, want it to name unresolved_conflicts=1 and marker_lines_left=5", sum.Error)
		}
		if root := sum.TournamentRounds[len(sum.TournamentRounds)-1].Nodes[0]; root.ConflictFlag != "true" {
			t.Errorf("root node conflict flag = %q, want true because one file still conflicts", root.ConflictFlag)
		}
	})

	t.Run("status_line_that_never_marks_a_conflict_is_a_mismatch", func(t *testing.T) {
		installFakeJJ(t, rules("never"))
		sum := run(t, newFakeLauncher(t, endContent))
		// The line says no conflict while status lists conflicts in the fs lane and in the root node.
		if sum.Passed || sum.AccountingMismatches != 2 || sum.AccountingCheckedUnits != 9 || !strings.Contains(sum.Error, "accounting_mismatches=2") {
			t.Errorf("summary = (passed %t, mismatches %d, checked units %d, error %q), want (false, 2, 9, accounting_mismatches=2)",
				sum.Passed, sum.AccountingMismatches, sum.AccountingCheckedUnits, sum.Error)
		}
	})

	t.Run("missing_working_copy_line_and_stray_files_fail_tightened_gates", func(t *testing.T) {
		installFakeJJ(t, rules("omit_line"))
		launcher := newFakeLauncher(t, endContent)
		launcher.strayFile = "notes/plan.md"
		sum := run(t, launcher)
		if sum.Passed || sum.AccountingCheckedUnits != 0 || sum.AccountingMismatches != 0 {
			t.Errorf("summary = (passed %t, checked units %d, mismatches %d, error %q), want (false, 0, 0)", sum.Passed, sum.AccountingCheckedUnits, sum.AccountingMismatches, sum.Error)
		}
		if !strings.Contains(sum.Error, "accounting_checked_units=0/9") || !strings.Contains(sum.Error, "exchange_unexpected_files=2") {
			t.Errorf("summary error = %q, want accounting_checked_units=0/9 and exchange_unexpected_files=2", sum.Error)
		}
		for _, unit := range allUnits(sum) {
			if unit.res.ConflictFlag != "unavailable" || unit.res.AccountingChecked {
				t.Errorf("%s = (flag %q, checked %t), want (unavailable, false)", unit.id, unit.res.ConflictFlag, unit.res.AccountingChecked)
			}
		}
		if sum.ExchangeUnexpectedFiles != 2 || sum.ExchangeRejectedFiles != 0 {
			t.Errorf("exchange files = (unexpected %d, rejected %d), want (2, 0): the directory and the file that no prompt asked for",
				sum.ExchangeUnexpectedFiles, sum.ExchangeRejectedFiles)
		}
		if !strings.Contains(RenderMarkdown(sum), "| 0 mismatches in 0 of 9 units checked | all units checked, 0 mismatches | FAIL |") {
			t.Errorf("report does not say that the conflict flag gate failed")
		}
	})

	planLane := func(t *testing.T, category string) CategoryLane {
		t.Helper()
		for _, lane := range plan.Lanes {
			if lane.Category == category {
				return lane
			}
		}
		t.Fatalf("the fixture plan has no %s lane", category)
		return CategoryLane{}
	}
	runOneLane := func(t *testing.T, category string, rebase *laneRebaseSpec, mutate func(*fakeJJRules), setup ...func(*fakeLauncher)) CategoryRunResult {
		t.Helper()
		r := rules("truthful")
		mutate(&r)
		installFakeJJ(t, r)
		launcher := newFakeLauncher(t, endContent)
		for _, fn := range setup {
			fn(launcher)
		}
		cfg, workDir := newCfg(t, launcher)
		res, _ := runLaneUnit(t.Context(), cfg, newLocalTransport(cfg, workDir), plan.SinceOID, planLane(t, category), rebase, plan.RenameMap)
		if len(launcher.violations) != 0 {
			t.Errorf("fake launcher refused requests: %v", launcher.violations)
		}
		return res
	}
	runTraceLane := func(t *testing.T, mutate func(*fakeJJRules)) CategoryRunResult {
		t.Helper()
		return runOneLane(t, "trace-bpf", nil, mutate)
	}

	t.Run("lane_counts_conflicts_added_cleared_and_changed_by_the_rebase", func(t *testing.T) {
		// Merge 1 opens fs/inode.c. The rebase after merge 1 keeps that file conflicted and opens fs/super.c.
		// Merge 2 clears fs/inode.c. Merge 3 opens fs/old_name.c. The lane end resolves the 2 open files.
		rebase := &laneRebaseSpec{AfterPullIndex: 1, TargetCategory: "mm", TargetOID: fx.tips["mm-topic"]}
		res := runOneLane(t, "fs", rebase, func(r *fakeJJRules) {
			r.ConflictsByInput[fx.tips["fs-topic"]] = []string{"fs/inode.c"}
			r.ClearsByInput = map[string][]string{fx.tips["fs-rename"]: {"fs/inode.c"}}
			r.RebaseConflictsByRepoSubstring = map[string][]string{"-auth-fs-": {"fs/super.c"}}
		})
		got := map[string]int{
			"merges_done": res.MergesDone, "merges_on_conflicted_lane": res.MergesOnConflictedLane, "pulls_adding_conflicts": res.PullsAddingConflicts,
			"conflicts_added": res.ConflictsAdded, "conflicts_cleared": res.ConflictsCleared, "rebase_conflicts_carried": res.RebaseConflictsCarried,
			"rebase_conflicts_added": res.RebaseConflictsAdded, "conflicts_at_lane_end": res.ConflictsCreated, "unresolved": res.UnresolvedConflicts,
			"marker_lines_left": res.MarkerLinesLeft, "agent_sessions": res.AgentSessions,
		}
		want := map[string]int{
			"merges_done": 3, "merges_on_conflicted_lane": 2, "pulls_adding_conflicts": 2,
			"conflicts_added": 2, "conflicts_cleared": 1, "rebase_conflicts_carried": 1,
			"rebase_conflicts_added": 1, "conflicts_at_lane_end": 2, "unresolved": 0,
			"marker_lines_left": 0, "agent_sessions": 1,
		}
		if !reflect.DeepEqual(got, want) || !res.Passed || !res.RebaseApplied {
			t.Errorf("fs lane = (%v, passed %t, rebase applied %t, error %q), want (%v, true, true)", got, res.Passed, res.RebaseApplied, res.Error, want)
		}
	})

	t.Run("symlink_put_in_place_of_a_listed_file_fails_the_unit", func(t *testing.T) {
		res := runOneLane(t, "fs", nil, func(*fakeJJRules) {}, func(l *fakeLauncher) {
			l.afterEdits = func(exchange string) {
				target := filepath.Join(exchange, "fs/new_name.c")
				if err := os.Remove(target); err != nil {
					t.Errorf("os.Remove(%q) failed: %v", target, err)
				}
				if err := os.Symlink("/etc/hostname", target); err != nil {
					t.Errorf("os.Symlink(%q) failed: %v", target, err)
				}
			}
		})
		if res.Passed || res.ExchangeRejectedFiles != 1 || !strings.Contains(res.Error, "1 exchange paths were rejected at copy-back") {
			t.Errorf("lane = (passed %t, rejected %d, error %q), want a failed lane with 1 rejected exchange path", res.Passed, res.ExchangeRejectedFiles, res.Error)
		}
	})

	t.Run("removed_exchange_directory_fails_the_unit", func(t *testing.T) {
		res := runOneLane(t, "fs", nil, func(*fakeJJRules) {}, func(l *fakeLauncher) {
			l.afterEdits = func(exchange string) {
				if err := os.RemoveAll(exchange); err != nil {
					t.Errorf("os.RemoveAll(%q) failed: %v", exchange, err)
				}
			}
		})
		if res.Passed || res.TipCommitOID != "" || !strings.Contains(res.Error, "is missing or is not a directory after the agent step") {
			t.Errorf("lane = (passed %t, tip %q, error %q), want a failed lane without a commit that names the missing exchange directory", res.Passed, res.TipCommitOID, res.Error)
		}
	})

	t.Run("conflicted_path_without_a_file_is_not_resolved_by_deletion", func(t *testing.T) {
		// The path conflicts but has no file before the agent step, and the session leaves it so.
		const ghost = "kernel/trace/ghost.c"
		res := runOneLane(t, "trace-bpf", nil, func(r *fakeJJRules) {
			r.ConflictsByRepoSubstring["-auth-trace-bpf-"] = []string{ghost}
			r.AbsentConflictPaths = []string{ghost}
		}, func(l *fakeLauncher) { l.absent = map[string]bool{ghost: true} })
		if res.ConflictsCreated != 1 || res.UnresolvedConflicts != 1 || res.AgentSessions != 1 || len(res.ResolvedByDeletion) != 0 {
			t.Errorf("lane = (conflicts %d, unresolved %d, sessions %d, resolved_by_deletion %v, error %q), want (1, 1, 1, none) because no session deleted the file",
				res.ConflictsCreated, res.UnresolvedConflicts, res.AgentSessions, res.ResolvedByDeletion, res.Error)
		}
	})

	t.Run("failed_status_fails_the_unit", func(t *testing.T) {
		res := runTraceLane(t, func(r *fakeJJRules) { r.StatusFailRepoSubstring = "-auth-trace-bpf-" })
		if res.Passed || !strings.Contains(res.Error, "jj-lite status failed (exit 1)") || !strings.Contains(res.Error, "backend unavailable") {
			t.Errorf("lane = (passed %t, error %q), want a failed lane that names the failed status", res.Passed, res.Error)
		}
	})

	t.Run("status_at_the_server_limit_fails_the_unit", func(t *testing.T) {
		res := runTraceLane(t, func(r *fakeJJRules) { r.StatusPadRepoSubstring = "-auth-trace-bpf-" })
		if res.Passed || !strings.Contains(res.Error, "jj-server truncates at 65536 bytes") {
			t.Errorf("lane = (passed %t, error %q), want a failed lane that names the status limit", res.Passed, res.Error)
		}
	})

	t.Run("clean_lane_passes_alone", func(t *testing.T) {
		res := runTraceLane(t, func(*fakeJJRules) {})
		if !res.Passed || res.ConflictsCreated != 0 || res.AgentSessions != 0 || res.ConflictFlag != "false" {
			t.Errorf("lane = (passed %t, conflicts %d, sessions %d, flag %q, error %q), want (true, 0, 0, false)", res.Passed, res.ConflictsCreated, res.AgentSessions, res.ConflictFlag, res.Error)
		}
	})
}

func TestLocalTransportEnvironmentAndCancellation(t *testing.T) {
	requirePython(t)
	t.Setenv("TMPDIR", t.TempDir())
	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.ServerAddr = "http://jj-server.test:50051"
	cfg.ProjectID = "linux-kernel-replay"
	cfg.MarinaLauncherURL = "http://launcher.test:8787"
	cfg.TokenFile = "/tmp/swm-test-token-file"
	workDir := filepath.Join(t.TempDir(), "swarm-work")
	transport := newLocalTransport(cfg, workDir)

	t.Run("driver_environment", func(t *testing.T) {
		envCfg := cfg
		envCfg.SwarmAgentWorkspace = config.AgentWorkspaceMount
		envCfg.SwarmFilesPerSession = 6
		envCfg.SwarmSessionParallelism = 2
		envCfg.SwarmAgentTimeoutSec = 900
		envCfg.SwarmVFSMemCacheBytes = 268435456
		envCfg.SwarmVFSTTLSec = 45
		const script = `import json, os
keys = ["JJ_SERVER_URL", "JJ_SERVER_PROJECT", "JJ_SERVER_REPO", "JJ_SERVER_BASE", "JJ_SERVER_TOKEN_FILE", "SWARM_LAUNCHER_URL",
        "SWARM_AGENT_BACKEND", "SWARM_AGENT_MODEL", "SWARM_AGENT_WORKSPACE", "SWARM_FILES_PER_SESSION",
        "SWARM_SESSION_PARALLELISM", "SWARM_AGENT_TIMEOUT_SEC", "SWARM_VFS_MEM_CACHE_BYTES", "SWARM_VFS_TTL_SEC",
        "SWARM_STAGE_DIR", "SWARM_MOUNT_DIR", "SWARM_STATE_DIR"]
doc = {k: os.environ.get(k, "") for k in keys}
doc["state_dir_exists"] = os.path.isdir(os.environ["SWARM_STATE_DIR"])
doc["spec"] = open(os.path.join(os.environ["SWARM_STAGE_DIR"], "spec.json")).read()
print(json.dumps(doc))
`
		run, err := newLocalTransport(envCfg, workDir)(t.Context(), driverUnit{Name: "swm-env-t1", RepoID: "linux-swm-env-t1", BaseOID: "abc123", Script: script, Spec: []byte(`{"unit_name":"swm-env-t1"}`)})
		if err != nil {
			t.Fatalf("local transport error: %v", err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(run.Stdout), &got); err != nil {
			t.Fatalf("json.Unmarshal(%q) failed: %v", run.Stdout, err)
		}
		stateDir, _ := got["SWARM_STATE_DIR"].(string)
		// The launcher accepts result files only under /tmp or the home directory, whatever TMPDIR says.
		if !strings.HasPrefix(stateDir, "/tmp/swm-state-") || got["state_dir_exists"] != true {
			t.Errorf("SWARM_STATE_DIR = %q (exists %v), want an existing directory under /tmp/swm-state-", stateDir, got["state_dir_exists"])
		}
		if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("state dir %q still exists after the unit, stat err = %v", stateDir, err)
		}
		unitDir := filepath.Join(workDir, "units", "swm-env-t1")
		want := map[string]string{
			"JJ_SERVER_URL": envCfg.ServerAddr, "JJ_SERVER_PROJECT": envCfg.ProjectID, "JJ_SERVER_REPO": "linux-swm-env-t1", "JJ_SERVER_BASE": "abc123",
			"JJ_SERVER_TOKEN_FILE": envCfg.TokenFile, "SWARM_LAUNCHER_URL": envCfg.MarinaLauncherURL, "SWARM_AGENT_BACKEND": config.AgentModeJetski,
			"SWARM_AGENT_MODEL": config.DefaultSwarmAgyModel, "SWARM_AGENT_WORKSPACE": "mount",
			"SWARM_FILES_PER_SESSION": "6", "SWARM_SESSION_PARALLELISM": "2", "SWARM_AGENT_TIMEOUT_SEC": "900",
			"SWARM_VFS_MEM_CACHE_BYTES": "268435456", "SWARM_VFS_TTL_SEC": "45",
			"SWARM_STAGE_DIR": filepath.Join(unitDir, "stage"), "SWARM_MOUNT_DIR": filepath.Join(unitDir, "mnt"), "spec": `{"unit_name":"swm-env-t1"}`,
		}
		for key, wantValue := range want {
			if got[key] != wantValue {
				t.Errorf("driver saw %s = %v, want %q", key, got[key], wantValue)
			}
		}
	})

	t.Run("bearer_token_reaches_the_driver_only_through_a_private_file", func(t *testing.T) {
		const token = "secret-token-value-for-this-test"
		t.Setenv("JJ_SERVER_TOKEN", token)
		t.Setenv("JJ_SERVER_ACTOR_TOKEN", "Bearer "+token)
		tokenCfg := cfg
		tokenCfg.BearerToken = token
		const script = `import json, os, stat, sys
path = os.environ.get("JJ_SERVER_TOKEN_FILE", "")
token = open(path).read()
print(json.dumps({
    "path": path,
    "name": os.path.basename(path),
    "under_state_dir": os.path.realpath(path).startswith(os.path.realpath(os.environ["SWARM_STATE_DIR"]) + os.sep),
    "dir_mode": stat.S_IMODE(os.stat(os.path.dirname(path)).st_mode),
    "dir_entries": sorted(os.listdir(os.path.dirname(path))),
    "token": token,
    "mode": stat.S_IMODE(os.stat(path).st_mode),
    "token_env_set": "JJ_SERVER_TOKEN" in os.environ or "JJ_SERVER_ACTOR_TOKEN" in os.environ,
    "token_in_env_values": any(token in v for v in os.environ.values()),
    "token_in_argv": any(token in a for a in sys.argv),
}))
`
		run, err := newLocalTransport(tokenCfg, workDir)(t.Context(), driverUnit{Name: "swm-token-t1", RepoID: "linux-swm-token-t1", Script: script, Spec: []byte("{}")})
		if err != nil {
			t.Fatalf("local transport error: %v", err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(run.Stdout), &got); err != nil {
			t.Fatalf("json.Unmarshal(%q) failed: %v", run.Stdout, err)
		}
		tokenPath, _ := got["path"].(string)
		// The token has a 0700 directory of its own, away from the state dir that holds the session exchange directory.
		want := map[string]any{"path": tokenPath, "name": "jj-token", "under_state_dir": false, "dir_mode": float64(0o700),
			"dir_entries": []any{"jj-token"}, "token": token, "mode": float64(0o600),
			"token_env_set": false, "token_in_env_values": false, "token_in_argv": false}
		if !reflect.DeepEqual(got, want) || !strings.HasPrefix(tokenPath, "/tmp/swm-token-") {
			t.Errorf("driver saw %v, want %v with the token file under /tmp/swm-token-", got, want)
		}
		if _, err := os.Stat(filepath.Dir(tokenPath)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("token directory %q still exists after the unit, stat err = %v", filepath.Dir(tokenPath), err)
		}
	})

	t.Run("token_source_mints_private_token_file_when_token_sa_used", func(t *testing.T) {
		const minted = "minted-sa-jwt-value"
		t.Setenv("JJ_SERVER_TOKEN", "stale-env-token")
		t.Setenv("JJ_SERVER_ACTOR_TOKEN", "Bearer stale-actor-token")
		saCfg := cfg
		saCfg.BearerToken = ""
		saCfg.TokenFile = ""
		const script = `import json, os, stat
path = os.environ.get("JJ_SERVER_TOKEN_FILE", "")
print(json.dumps({
    "path": path,
    "token": open(path).read(),
    "mode": stat.S_IMODE(os.stat(path).st_mode),
    "token_env_set": "JJ_SERVER_TOKEN" in os.environ or "JJ_SERVER_ACTOR_TOKEN" in os.environ,
}))
`
		run, err := newLocalTransportWithTokenSource(saCfg, workDir, grpcwire.StaticToken(minted))(
			t.Context(), driverUnit{Name: "swm-toksrc-t1", RepoID: "linux-swm-toksrc-t1", Script: script, Spec: []byte("{}")})
		if err != nil {
			t.Fatalf("local transport with token source error: %v", err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(run.Stdout), &got); err != nil {
			t.Fatalf("json.Unmarshal(%q) failed: %v", run.Stdout, err)
		}
		tokenPath, _ := got["path"].(string)
		if got["token"] != minted || got["mode"] != float64(0o600) || got["token_env_set"] != false || !strings.HasPrefix(tokenPath, "/tmp/swm-token-") {
			t.Errorf("driver saw %v, want minted token in 0600 /tmp/swm-token-* file with env tokens stripped", got)
		}
		if _, err := os.Stat(filepath.Dir(tokenPath)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("token directory %q still exists after unit, stat err = %v", filepath.Dir(tokenPath), err)
		}

		// An empty token from a configured token source must fail closed instead of leaking ambient env tokens.
		if _, err := newLocalTransportWithTokenSource(saCfg, workDir, grpcwire.StaticToken("   "))(
			t.Context(), driverUnit{Name: "swm-toksrc-empty", RepoID: "linux-swm-toksrc-empty", Script: script, Spec: []byte("{}")}); err == nil || !strings.Contains(err.Error(), "empty bearer token") {
			t.Errorf("empty token source err = %v, want fail-closed empty bearer token error", err)
		}
	})

	t.Run("processes_left_by_a_finished_driver_are_stopped", func(t *testing.T) {
		const script = `import subprocess
child = subprocess.Popen(["sleep", "300"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print(child.pid)
`
		started := time.Now()
		run, err := transport(t.Context(), driverUnit{Name: "swm-left-t1", RepoID: "linux-swm-left-t1", Script: script, Spec: []byte("{}")})
		pid, convErr := strconv.Atoi(strings.TrimSpace(run.Stdout))
		if err != nil || convErr != nil || pid <= 0 {
			t.Fatalf("local transport = (stdout %q, err %v), want a child pid and no error", run.Stdout, err)
		}
		if elapsed := time.Since(started); elapsed > 15*time.Second {
			t.Errorf("unit took %s, want the leftover process stopped at once", elapsed)
		}
		gone := false
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && !gone; time.Sleep(20 * time.Millisecond) {
			gone = errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
		}
		if !gone {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Errorf("process %d outlived the driver that started it, want the group stopped before the state dir is removed", pid)
		}
	})

	t.Run("cancel_stops_the_whole_process_group", func(t *testing.T) {
		const script = `import os, subprocess, time
child = subprocess.Popen(["sleep", "300"])
pid_file = os.path.join(os.environ["SWARM_STAGE_DIR"], "child.pid")
with open(pid_file + ".tmp", "w") as fh:
    fh.write(str(child.pid))
os.replace(pid_file + ".tmp", pid_file)
time.sleep(300)
`
		pidFile := filepath.Join(workDir, "units", "swm-cancel-t1", "stage", "child.pid")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		childPID := make(chan int, 1)
		go func() {
			defer cancel()
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				if raw, err := os.ReadFile(pidFile); err == nil {
					pid, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
					childPID <- pid
					return
				}
			}
			childPID <- 0
		}()
		started := time.Now()
		_, err := transport(ctx, driverUnit{Name: "swm-cancel-t1", RepoID: "linux-swm-cancel-t1", Script: script, Spec: []byte("{}")})
		pid := <-childPID
		if err == nil || pid <= 0 {
			t.Fatalf("local transport after cancel = (err %v, child pid %d), want an error and a started child", err, pid)
		}
		if elapsed := time.Since(started); elapsed > 15*time.Second {
			t.Errorf("cancelled unit took %s, want it to stop well before the 300 s sleep", elapsed)
		}
		gone := false
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && !gone; time.Sleep(20 * time.Millisecond) {
			gone = errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
		}
		if !gone {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Errorf("grandchild %d outlived the cancelled driver, want the whole process group stopped", pid)
		}
	})

	t.Run("work_dir_inside_citc_is_refused_before_any_directory_is_made", func(t *testing.T) {
		citcWS := t.TempDir()
		if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
			t.Fatalf("mkdir .citc: %v", err)
		}
		before, _ := filepath.Glob("/tmp/swm-state-*")
		citc := newLocalTransport(config.Config{}, filepath.Join(citcWS, "swarm-work"))
		if _, err := citc(t.Context(), driverUnit{Name: "swm-x"}); !errors.Is(err, config.ErrCitCPath) {
			t.Errorf("local transport in .citc workspace err = %v, want errors.Is(ErrCitCPath)", err)
		}
		if after, _ := filepath.Glob("/tmp/swm-state-*"); len(after) > len(before) {
			t.Errorf("a refused unit left a state directory: before %v, after %v", before, after)
		}
	})
}

func TestEmbeddedDriverHelpers(t *testing.T) {
	requirePython(t)
	blobFile := filepath.Join(t.TempDir(), "blob.c")
	blobData := "int main(void)\n{\n\treturn 0;\n}\n"
	if err := os.WriteFile(blobFile, []byte(blobData), 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) failed: %v", blobFile, err)
	}
	hashCmd := exec.CommandContext(t.Context(), "git", "hash-object", blobFile)
	hashCmd.Env = hermeticGitEnv()
	hashOut, err := hashCmd.Output()
	if err != nil {
		t.Fatalf("git hash-object failed: %v", err)
	}
	wantBlob := strings.TrimSpace(string(hashOut))

	leakDir := t.TempDir()
	for _, rel := range []string{".jjconflict-base-0/x", "fs/.jjconflict-side-1/y", "fs/inode.c", "mm/slab.c"} {
		writeFile(t, leakDir, rel, "x\n")
	}

	// tree stands for the mount and exchange for the directory the agent sessions see.
	tree, exchange := t.TempDir(), filepath.Join(t.TempDir(), "exchange")
	writeFile(t, tree, "scripts/run.sh", "#!/bin/sh\n<<<<<<< Conflict 1 of 1\n")
	if err := os.Chmod(filepath.Join(tree, "scripts/run.sh"), 0o755); err != nil {
		t.Fatalf("os.Chmod() failed: %v", err)
	}
	writeFile(t, tree, "fs/keep.c", "kept\n")
	writeFile(t, tree, "fs/gone.c", "deleted by the agent\n")
	if err := os.Symlink("fs/keep.c", filepath.Join(tree, "link")); err != nil {
		t.Fatalf("os.Symlink() failed: %v", err)
	}
	writeFile(t, tree, "fs/target.c", "the rename target\n")
	writeFile(t, tree, "sub/evil.c", "inside the tree\n")
	writeFile(t, tree, "fs/swap.c", "a regular file\n")
	writeFile(t, tree, "docs/dir.c", "a file, not a directory\n")
	outside := t.TempDir()
	writeFile(t, outside, "evil.c", "from outside the exchange directory\n")

	// toolDir holds a make that always fails and an empty directory to use as PATH.
	toolDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(toolDir, "make"), []byte("#!/bin/sh\nexit 2\n"), 0o755); err != nil {
		t.Fatalf("os.WriteFile(make) failed: %v", err)
	}
	if err := os.Mkdir(filepath.Join(toolDir, "empty"), 0o755); err != nil {
		t.Fatalf("os.Mkdir() failed: %v", err)
	}

	// The harness executes the shared helper source itself, so the functions under test are the shipped ones.
	const harness = `
import json, os, pathlib, shutil, sys
ns = {"__name__": "driver_under_test"}
exec(compile(sys.stdin.read(), "driver_common", "exec"), ns)
parse, flag, lines = ns["parse_conflicts"], ns["conflict_flag"], ns["count_marker_lines"]
blob_file, leak_dir = sys.argv[1], sys.argv[2]
tree, exchange = pathlib.Path(sys.argv[3]), pathlib.Path(sys.argv[4])
tool_dir, outside = pathlib.Path(sys.argv[5]), pathlib.Path(sys.argv[6])
COMMIT = "abcdef0123456789abcdef0123456789abcdef01"
PREFIX = "Working copy  (@) : kkkkkkkk dev@kernel.example 2026-01-01 00:00:00 +00:00 "
PARENT = "Parent commit (@-): zzzzzzzz dev@kernel.example 2026-01-01 00:00:00 +00:00 12345678 (conflict) parent\n"
HEADER = "There are unresolved conflicts at these paths:\n"

conflicted = ["scripts/run.sh", "fs/keep.c", "fs/gone.c", "link", "sub/evil.c", "fs/swap.c", "docs/dir.c"]
copied = ns["copy_out"](tree, exchange, conflicted + ["fs/new.c", "fs/target.c"])
copy_out = {
    "files": sorted(os.path.relpath(os.path.join(r, n), exchange) for r, _, names in os.walk(exchange) for n in names),
    "exec_kept": os.access(exchange / "scripts/run.sh", os.X_OK) and not os.access(exchange / "fs/keep.c", os.X_OK),
    "link_target": os.readlink(exchange / "link") if (exchange / "link").is_symlink() else "",
    "absent_recorded": copied["fs/new.c"]["blob"],
}
keep_inode = os.stat(tree / "fs/keep.c").st_ino
# The session rewrites the script through a new file, which drops the exec bit.
(exchange / "scripts/run.sh").unlink()
(exchange / "scripts/run.sh").write_text("#!/bin/sh\nresolved\n")
os.chmod(exchange / "scripts/run.sh", 0o644)
(exchange / "fs/gone.c").unlink()
(exchange / "fs/new.c").write_text("created at the rename target\n")
# A rename target is not a conflicted path, so its deletion must not reach the tree.
(exchange / "fs/target.c").unlink()
# Three ways to make the driver read something it did not copy out.
shutil.rmtree(exchange / "sub")
os.symlink(outside, exchange / "sub")
(exchange / "fs/swap.c").unlink()
os.symlink("/etc/hostname", exchange / "fs/swap.c")
(exchange / "docs/dir.c").unlink()
(exchange / "docs/dir.c").mkdir()
# Entries that no prompt asked for: a directory, a file in it, and a symlink to a directory.
(exchange / "notes").mkdir()
(exchange / "notes/plan.md").write_text("not asked for\n")
os.symlink("/tmp", exchange / "tmp-link")
unexpected, rejected = ns["copy_back"](tree, exchange, copied, set(conflicted))

def copy_back_refuses(root_dir):
    try:
        ns["copy_back"](tree, root_dir, copied, set(conflicted))
    except RuntimeError as exc:
        return "is missing or is not a directory" in str(exc)
    return False

os.symlink(exchange, exchange.parent / "exchange-link")
copy_back = {
    "refuses_missing_root": copy_back_refuses(exchange.parent / "no-such-exchange"),
    "refuses_symlink_root": copy_back_refuses(exchange.parent / "exchange-link"),
    "unexpected": unexpected,
    "rejected": rejected,
    "target_kept": (tree / "fs/target.c").read_text() == "the rename target\n",
    "evil_untouched": (tree / "sub/evil.c").read_text() == "inside the tree\n",
    "swap_untouched": not (tree / "fs/swap.c").is_symlink() and (tree / "fs/swap.c").read_text() == "a regular file\n",
    "dir_c_untouched": (tree / "docs/dir.c").is_file(),
    "run_sh": (tree / "scripts/run.sh").read_text(),
    "run_sh_exec": os.access(tree / "scripts/run.sh", os.X_OK),
    "gone_exists": (tree / "fs/gone.c").exists(),
    "new_c": (tree / "fs/new.c").read_text(),
    "keep_untouched": os.stat(tree / "fs/keep.c").st_ino == keep_inode,
    "link_is_link": (tree / "link").is_symlink(),
    "stray_copied": (tree / "notes").exists() or (tree / "tmp-link").exists(),
}

def verify(mode, path_env, rel_paths):
    saved = os.environ["PATH"]
    os.environ["PATH"] = str(path_env) if path_env else saved
    try:
        res = ns["run_verify"](tree, mode, rel_paths)
    finally:
        os.environ["PATH"] = saved
    return {"checked": res["verify_checked"], "failed": res["verify_failed_files"], "errors": [e.split(":")[0] for e in res["verify_errors"]]}

os.environ["SWARM_KBUILD_CACHE"] = str(tool_dir / "no-cache")
os.environ["SWARM_KBUILD_DIR"] = str(tool_dir / "kbuild")
(tree / "fs/marked.c").write_text("a\n+++++++ Contents of side #2\nb\n")

out = {
    "verify_syntax_without_clang": verify("syntax", tool_dir / "empty", ["fs/keep.c", "fs/marked.c"]),
    "verify_kbuild_without_make": verify("kbuild", tool_dir / "empty", ["fs/keep.c"]),
    "verify_kbuild_prepare_fails": verify("kbuild", tool_dir, ["fs/keep.c", "fs/marked.c"]),
    "verify_structural": verify("structural", None, ["fs/keep.c", "fs/marked.c", "fs/gone.c"]),
    "parse_server": parse(
        "Working copy changes:\nM include/linux/sched.h\n" + PREFIX + "abcdef01 (conflict) (no description set)\n" + PARENT + HEADER
        + "include/linux/sched.h\nDocumentation/a file with spaces.rst\nHint: a path that only looks like a hint\nWorking copy notes.txt\nMakefile\n"),
    "parse_blank_ends": parse(HEADER + "fs/a.c\n\nfs/after_blank.c\n"),
    "parse_other_header": parse("Warning: There are unresolved conflicts at these paths:\nfs/inode.c    2-sided conflict\n"),
    "parse_c_lines": parse("Working copy changes:\nC fs/inode.c\nM mm/slab.c\n" + PREFIX + "abcdef01 (no description set)\n"),
    "parse_clean": parse("The working copy has no changes.\n" + PREFIX + "abcdef01 (no description set)\n" + PARENT),
    "flag_conflict": flag(PREFIX + "abcdef01 (conflict) (no description set)\n" + PARENT, COMMIT),
    "flag_bookmark": flag(PREFIX.rstrip() + " main next abcdef01 (conflict) [fs] Merge tag 'x'\n", COMMIT),
    "flag_clean_parent_conflicted": flag("The working copy has no changes.\n" + PREFIX + "abcdef01 (no description set)\n" + PARENT, COMMIT),
    "flag_description_mentions": flag(PREFIX + "abcdef01 fix the (conflict) handling\n", COMMIT),
    "flag_no_line": flag("The working copy has no changes.\n" + PARENT, COMMIT),
    "flag_other_commit": flag(PREFIX + "99999999 (conflict) (no description set)\n", COMMIT),
    "flag_longer_id": flag(PREFIX + "abcdef012 (conflict) (no description set)\n", COMMIT),
    "flag_negative_offset": flag(PREFIX.replace("+00:00", "-08:00") + "abcdef01 (conflict) x\n", COMMIT),
    "flag_id_before_timestamp": flag("Working copy  (@) : abcdef01 (conflict) 2026-01-01 00:00:00 +00:00 abcdef01 (no description set)\n", COMMIT),
    "flag_no_timestamp": flag("Working copy  (@) : kkkkkkkk dev@kernel.example 1796455107000ms abcdef01 (conflict) x\n", COMMIT),
    "blocks_upper": ns["count_marker_blocks"]("<<<<<<< Conflict 1 of 2\nx\n>>>>>>> Conflict 1 of 2 ends\n<<<<<<< Conflict 2 of 2\ny\n>>>>>>> Conflict 2 of 2 ends\n"),
    "blocks_lower_long": ns["count_marker_blocks"]("<<<<<<<<<<< conflict 1 of 1\nx\n>>>>>>>>>>> conflict 1 of 1 ends\n"),
    "lines_full_block": lines("<<<<<<< conflict 1 of 1\n%%%%%%% diff from: base\n\\\\\\\\\\\\\\        to: side #1\n-a\n+++++++ side #2\nb\n>>>>>>> conflict 1 of 1 ends\n"),
    "lines_sections_only": lines("%%%%%%% diff from: wqnwkozp 6a3d5a2f \"topic\"\n\\\\\\\\\\\\\\        to: side #1\n-a\n+b\n------- base\nc\n------- base #2\n"
                                 "+++++++++ kkmpptxz 0123abcd \"other topic\" (no terminating newline)\nd\n"),
    "lines_old_labels": lines("%%%%%%% Changes from base to side #1\n-a\n+++++++ Contents of side #2\nb\n------- Contents of base\nc\n"),
    "lines_bare_diff_and_note": lines("%%%%%%%\n\\\\\\\\\\\\\\\nx\n"),
    "lines_plain_text": lines("Heading\n-------\n\n+++++++\n=======\n--------------\n-------  -----------\n------- -------\n+++++++ added lines in a table\n"
                              "------- baseline numbers\n  ------- base\n-a\n+b\n%%%%%%%x\n"),
    "lines_git_markers": lines("<<<<<<< HEAD\na\n=======\nb\n>>>>>>> topic\n<<<<<< Conflict 1 of 1\n  <<<<<<< Conflict 1 of 1\n"),
    "blob": ns["git_blob_id"](open(blob_file, "rb").read()),
    "blob_path": ns["path_blob_id"](leak_dir, "fs/inode.c") == ns["git_blob_id"](b"x\n"),
    "blob_absent": ns["path_blob_id"](leak_dir, "no/such/file.c"),
    "blob_symlink": ns["path_blob_id"](tree, "link") == ns["git_blob_id"](b"fs/keep.c"),
    "leaks": ns["count_jjconflict_leaks"](leak_dir, ["fs/inode.c", "mm/slab.c", "gone/file.c"]),
    "mount_plain_dir": ns["mount_verified"](blob_file),
    "copy_out": copy_out,
    "copy_back": copy_back,
}
print(json.dumps(out))
`
	cmd := exec.CommandContext(t.Context(), "python3", "-c", harness, blobFile, leakDir, tree, exchange, toolDir, outside)
	cmd.Stdin = strings.NewReader(driverCommonPy)
	cmd.Env = append(os.Environ(), "SWARM_MOUNT_DIR="+leakDir)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python3 helper harness failed: %v\n%s", err, raw)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("json.Unmarshal(%q) failed: %v", raw, err)
	}
	list := func(items ...any) []any {
		if items == nil {
			return []any{}
		}
		return items
	}
	want := map[string]any{
		// The whole line is the path: spaces survive, and a path that looks like other status text is still a path.
		"parse_server": list("include/linux/sched.h", "Documentation/a file with spaces.rst", "Hint: a path that only looks like a hint", "Working copy notes.txt", "Makefile"),
		// jj-server prints the conflict list as the last block, so a blank line ends it.
		"parse_blank_ends": list("fs/a.c"),
		// The jj CLI header and "C path" change lines are not the jj-server conflict list.
		"parse_other_header": list(),
		"parse_c_lines":      list(),
		"parse_clean":        list(),

		"flag_conflict":                "true",
		"flag_bookmark":                "true",
		"flag_clean_parent_conflicted": "false",
		"flag_description_mentions":    "false",
		"flag_no_line":                 "unavailable",
		"flag_other_commit":            "unavailable",
		"flag_longer_id":               "unavailable",

		"blocks_upper":         2.0,
		"blocks_lower_long":    1.0,
		"flag_negative_offset": "true",
		// The parse starts after the timestamp, so an id-like change id and email do not count.
		"flag_id_before_timestamp": "false",
		"flag_no_timestamp":        "unavailable",

		// Begin, diff, note, side, end.
		"lines_full_block": 5.0,
		// A file whose begin and end lines were deleted still has 5 section lines: diff, note, base, base #2, commit label.
		"lines_sections_only": 5.0,
		// The labels of older jj versions count too.
		"lines_old_labels": 3.0,
		// A '%' or '\' run counts without a label.
		"lines_bare_diff_and_note": 2.0,
		// An RST underline, a table rule, and '+' or '-' runs with other text are ordinary content.
		"lines_plain_text":  0.0,
		"lines_git_markers": 0.0,

		"blob":         wantBlob,
		"blob_path":    true,
		"blob_absent":  "(absent)",
		"blob_symlink": true,
		// One entry at the root and one next to a conflicted file.
		"leaks": 2.0,
		// A ready file alone is not enough: the mountpoint must be a mount.
		"mount_plain_dir": false,

		// A file counts as checked only when the checker ran on it, and a checker that cannot start is an error entry.
		"verify_syntax_without_clang": map[string]any{"checked": 0.0, "failed": list(), "errors": list("syntax checker could not start")},
		"verify_kbuild_without_make":  map[string]any{"checked": 0.0, "failed": list(), "errors": list("kbuild checker could not start")},
		"verify_kbuild_prepare_fails": map[string]any{"checked": 0.0, "failed": list(), "errors": list("make defconfig modules_prepare failed (exit 2); no file was compiled")},
		// The structural mode only reads files again: a missing file is not checked and a section marker line fails.
		"verify_structural": map[string]any{"checked": 2.0, "failed": list("fs/marked.c"), "errors": list()},

		"copy_out": map[string]any{
			"files":           list("docs/dir.c", "fs/gone.c", "fs/keep.c", "fs/swap.c", "fs/target.c", "link", "scripts/run.sh", "sub/evil.c"),
			"exec_kept":       true,
			"link_target":     "fs/keep.c",
			"absent_recorded": "(absent)",
		},
		"copy_back": map[string]any{
			// Without an exchange directory the agent step cannot be trusted, so the unit fails.
			"refuses_missing_root": true,
			"refuses_symlink_root": true,
			// A directory, the file in it, and a symlink to a directory.
			"unexpected": 3.0,
			// A symlinked parent directory, a file replaced by a symlink, and a file replaced by a directory.
			"rejected":        3.0,
			"target_kept":     true,
			"evil_untouched":  true,
			"swap_untouched":  true,
			"dir_c_untouched": true,
			"run_sh":          "#!/bin/sh\nresolved\n",
			// The tree file keeps its exec bit although the session's copy lost it.
			"run_sh_exec":    true,
			"gone_exists":    false,
			"new_c":          "created at the rename target\n",
			"keep_untouched": true,
			"link_is_link":   true,
			"stray_copied":   false,
		},
	}
	for key, wantValue := range want {
		if !reflect.DeepEqual(got[key], wantValue) {
			t.Errorf("driver helper case %s = %#v, want %#v", key, got[key], wantValue)
		}
	}
	if len(got) != len(want) {
		t.Errorf("driver helper harness returned %d cases, want %d", len(got), len(want))
	}

	for name, script := range map[string]string{"lane": laneDriverScript, "node": nodeDriverScript} {
		check := exec.CommandContext(t.Context(), "python3", "-c", "import sys; compile(sys.stdin.read(), 'driver', 'exec')")
		check.Stdin = strings.NewReader(script)
		if out, err := check.CombinedOutput(); err != nil {
			t.Errorf("%s driver does not compile as Python: %v\n%s", name, err, out)
		}
		for _, banned := range []string{"/workspace", "merge_oid", "\"-T\", \"conflict\"", "/proc/"} {
			if strings.Contains(script, banned) {
				t.Errorf("%s driver contains %q", name, banned)
			}
		}
	}
}
