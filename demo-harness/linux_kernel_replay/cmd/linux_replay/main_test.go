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

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunMainDryRunAndGuards(t *testing.T) {
	tmpOut := filepath.Join(t.TempDir(), "dry-run-out")
	ok, err := runMain(t.Context(), []string{
		"--dry-run",
		"--mode=full",
		"--backend=spanner-graph",
		"--out-dir=" + tmpOut,
	})
	if err != nil || !ok {
		t.Fatalf("runMain(--dry-run) = (%v, %v), want (true, nil)", ok, err)
	}

	// Must refuse live execution without --allow-live.
	if _, err := runMain(t.Context(), []string{
		"--mode=full",
		"--backend=postgres",
		"--out-dir=" + tmpOut,
	}); err == nil {
		t.Errorf("runMain(live without --allow-live) = nil error, want error")
	}

	// Must refuse --out-dir inside a .citc workspace.
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	if _, err := runMain(t.Context(), []string{
		"--dry-run",
		"--out-dir=" + filepath.Join(citcWS, "tmp"),
	}); err == nil {
		t.Errorf("runMain(--out-dir inside .citc workspace) = nil error, want error")
	}
}

func TestRunMainSwarmMultiwayMergeGuards(t *testing.T) {
	tmpOut := filepath.Join(t.TempDir(), "swarm-out")
	gitRepo := filepath.Join(t.TempDir(), "real-git-repo")
	cmd := exec.CommandContext(t.Context(), "git", "init", gitRepo)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init %q failed: %v\n%s", gitRepo, err, string(out))
	}
	nonGitDir := t.TempDir()

	tests := []struct {
		name    string
		args    []string
		wantOK  bool
		wantErr bool
	}{
		{
			name: "dry_run_valid_git_repo",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--categories=8",
				"--merge-arity=4",
				"--rebase-turbulence-pct=25",
				"--agent-mode=agy",
				"--conflict-verify=syntax",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantOK:  true,
			wantErr: false,
		},
		{
			name: "dry_run_nonexistent_repo_reports_plan",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + filepath.Join(tmpOut, "missing-repo"),
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantOK:  true,
			wantErr: false,
		},
		{
			name: "dry_run_empty_repo_dir_fails_closed",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
		{
			name: "live_non_git_repo_dir_fails_closed",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + nonGitDir,
				"--gemini-api-key-credential-uri=secret://jj-server/gemini-api-key",
				"--allow-live",
				"--out-dir=" + tmpOut,
			},
			wantErr: true,
		},
		{
			name: "dry_run_pro_model_rejected_in_agy_mode",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--agent-mode=agy",
				"--swarm-agent-model=gemini-2.5-pro",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
		{
			name: "dry_run_pro_model_rejected_in_jetski_mode",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--agent-mode=jetski",
				"--swarm-agent-model=gemini-2.5-pro",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
		{
			name: "dry_run_like_for_like_parity_flags",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--agent-mode=jetski",
				"--swarm-agent-workspace=mount",
				"--swarm-files-per-session=4",
				"--swarm-session-parallelism=4",
				"--swarm-agent-timeout-sec=1800",
				"--swarm-vfs-mem-cache-bytes=134217728",
				"--swarm-vfs-ttl-sec=15",
				"--require-truth-parity",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantOK:  true,
			wantErr: false,
		},
		{
			name: "invalid_agent_workspace_fails_closed",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--swarm-agent-workspace=bogus",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
		{
			name: "invalid_categories_low_fails_closed",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--categories=4",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
		{
			name: "invalid_categories_high_fails_closed",
			args: []string{
				"--mode=swarm-multiway-merge-test",
				"--repo-dir=" + gitRepo,
				"--categories=9",
				"--out-dir=" + tmpOut,
				"--dry-run",
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ok, err := runMain(t.Context(), tc.args)
			if (err != nil) != tc.wantErr {
				t.Errorf("runMain(%v) err = %v, wantErr %v", tc.args, err, tc.wantErr)
				return
			}
			if !tc.wantErr && ok != tc.wantOK {
				t.Errorf("runMain(%v) ok = %v, want %v", tc.args, ok, tc.wantOK)
			}
		})
	}
}

// runGit runs git in dir with a fixed identity and without host configuration.
func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=Kernel Dev",
		"GIT_AUTHOR_EMAIL=dev@kernel.example",
		"GIT_COMMITTER_NAME=Kernel Dev",
		"GIT_COMMITTER_EMAIL=dev@kernel.example",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git -C %q %v failed: %v\n%s", dir, args, err, out)
	}
}

func TestRunMainSwarmPlanOnly(t *testing.T) {
	// A two-pull merge window built with git: v1.0, then --no-ff merges of an fs branch and an mm branch, then v1.1-rc1.
	repo := filepath.Join(t.TempDir(), "window-repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) failed: %v", repo, err)
	}
	write := func(rel, content string) {
		t.Helper()
		full := filepath.Join(repo, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) failed: %v", filepath.Dir(full), err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("os.WriteFile(%q) failed: %v", full, err)
		}
	}
	runGit(t, repo, "init", "-q", "-b", "main")
	write("Makefile", "VERSION = 1\n")
	runGit(t, repo, "add", "-A")
	runGit(t, repo, "commit", "-q", "-m", "Linux 1.0")
	runGit(t, repo, "tag", "v1.0")
	for branch, file := range map[string]string{"fs-topic": "fs/a.c", "mm-topic": "mm/b.c"} {
		runGit(t, repo, "checkout", "-q", "-b", branch, "v1.0")
		write(file, branch+"\n")
		runGit(t, repo, "add", "-A")
		runGit(t, repo, "commit", "-q", "-m", branch)
		runGit(t, repo, "checkout", "-q", "main")
	}
	runGit(t, repo, "merge", "-q", "--no-ff", "-m", "Merge tag 'fs'", "fs-topic")
	runGit(t, repo, "merge", "-q", "--no-ff", "-m", "Merge tag 'mm'", "mm-topic")
	runGit(t, repo, "tag", "v1.1-rc1")

	outDir := filepath.Join(t.TempDir(), "plan-out")
	ok, err := runMain(t.Context(), []string{
		"--mode=swarm-multiway-merge-test",
		"--backend=spanner-graph",
		"--repo-dir=" + repo,
		"--swarm-plan-only",
		"--out-dir=" + outDir,
	})
	if err != nil || !ok {
		t.Fatalf("runMain(--swarm-plan-only) = (%t, %v), want (true, nil)", ok, err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "spanner-graph", "swarm_plan.json"))
	if err != nil {
		t.Fatalf("reading swarm_plan.json failed: %v", err)
	}
	var plan struct {
		SinceRef      string `json:"since_ref"`
		EndRef        string `json:"end_ref"`
		PullsIncluded int    `json:"pulls_included"`
		Lanes         []struct {
			Category string `json:"category"`
		} `json:"lanes"`
		ClosureOIDs []string `json:"closure_oids"`
	}
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatalf("json.Unmarshal(swarm_plan.json) failed: %v", err)
	}
	if plan.SinceRef != "v1.0" || plan.EndRef != "v1.1-rc1" || plan.PullsIncluded != 2 || len(plan.Lanes) != 2 || len(plan.ClosureOIDs) != 3 {
		t.Errorf("swarm_plan.json = %+v, want window v1.0..v1.1-rc1, 2 pulls, 2 lanes, 3 closure commits", plan)
	}

	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	failing := []struct {
		name string
		args []string
	}{
		{name: "non_git_repo_dir", args: []string{"--mode=swarm-multiway-merge-test", "--repo-dir=" + t.TempDir(), "--swarm-plan-only", "--out-dir=" + outDir}},
		{name: "other_mode", args: []string{"--mode=ingest", "--repo-dir=" + repo, "--swarm-plan-only", "--out-dir=" + outDir}},
		{name: "citc_out_dir", args: []string{"--mode=swarm-multiway-merge-test", "--repo-dir=" + repo, "--swarm-plan-only", "--out-dir=" + filepath.Join(citcWS, "out")}},
		{name: "window_with_one_lane", args: []string{"--mode=swarm-multiway-merge-test", "--repo-dir=" + repo, "--swarm-plan-only", "--categories=5",
			"--since-ref=v1.1-rc1~1", "--end-ref=v1.1-rc1", "--out-dir=" + outDir}},
	}
	for _, tc := range failing {
		t.Run(tc.name, func(t *testing.T) {
			if ok, err := runMain(t.Context(), tc.args); err == nil {
				t.Errorf("runMain(%v) = (%t, nil), want an error", tc.args, ok)
			}
		})
	}
}

func TestStageFilesRepoScript(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	work := filepath.Join(t.TempDir(), "work")
	probe := exec.CommandContext(t.Context(), "git", "init", "--ref-format=reftable", work)
	if out, err := probe.CombinedOutput(); err != nil {
		t.Skipf("git does not support --ref-format=reftable (%v): %s", err, string(out))
	}
	runGit(t, work, "config", "user.email", "stage-test@example.com")
	runGit(t, work, "config", "user.name", "Stage Test")
	if err := os.WriteFile(filepath.Join(work, "Makefile"), []byte("all:\n\techo ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "add", "-A")
	runGit(t, work, "commit", "-q", "-m", "init reftable")
	runGit(t, work, "tag", "-a", "v7.4-rc5", "-m", "v7.4-rc5")
	runGit(t, work, "branch", "side")
	headOut, err := exec.CommandContext(t.Context(), "git", "-C", work, "rev-parse", "HEAD").CombinedOutput()
	if err != nil {
		t.Fatalf("git rev-parse HEAD failed: %v\n%s", err, string(headOut))
	}
	wantHead := strings.TrimSpace(string(headOut))

	bareRT := filepath.Join(t.TempDir(), "linux-rt.git")
	cmdClone := exec.CommandContext(t.Context(), "git", "clone", "--bare", "--ref-format=reftable", work, bareRT)
	if out, err := cmdClone.CombinedOutput(); err != nil {
		t.Fatalf("git clone --bare --ref-format=reftable failed: %v\n%s", err, string(out))
	}

	stagedDir := filepath.Join(t.TempDir(), "linux-files.git")
	outDir := filepath.Join(t.TempDir(), "out")
	scriptPath := filepath.Join("..", "..", "run_linux_replay.sh")
	cmd := exec.CommandContext(t.Context(), "bash", scriptPath,
		"--stage-only",
		"--repo-dir", bareRT,
		"--staged-repo-dir", stagedDir,
		"--out-dir", outDir,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("run_linux_replay.sh --stage-only failed: %v\n%s", err, string(out))
	}

	// Staged repo must use formatversion=0, have no extensions.refstorage, and preserve HEAD & refs.
	fmtVerCmd := exec.CommandContext(t.Context(), "git", "config", "--file", filepath.Join(stagedDir, "config"), "--get", "core.repositoryformatversion")
	fmtVerOut, err := fmtVerCmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(fmtVerOut)) != "0" {
		t.Fatalf("staged repositoryformatversion = %q (err=%v), want 0", strings.TrimSpace(string(fmtVerOut)), err)
	}
	extCmd := exec.CommandContext(t.Context(), "git", "config", "--file", filepath.Join(stagedDir, "config"), "--get", "extensions.refstorage")
	if extOut, err := extCmd.CombinedOutput(); err == nil {
		t.Fatalf("staged repo unexpectedly retained extensions.refstorage = %q", strings.TrimSpace(string(extOut)))
	}
	gotHeadCmd := exec.CommandContext(t.Context(), "git", "--git-dir="+stagedDir, "rev-parse", "HEAD")
	gotHeadOut, err := gotHeadCmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(gotHeadOut)) != wantHead {
		t.Fatalf("staged HEAD = %q (err=%v), want %q", strings.TrimSpace(string(gotHeadOut)), err, wantHead)
	}
	refsCmd := exec.CommandContext(t.Context(), "git", "--git-dir="+stagedDir, "show-ref")
	refsOut, err := refsCmd.CombinedOutput()
	if err != nil || !strings.Contains(string(refsOut), "refs/tags/v7.4-rc5") || !strings.Contains(string(refsOut), "refs/heads/side") {
		t.Fatalf("staged show-ref missing expected refs (err=%v):\n%s", err, string(refsOut))
	}

	// Source reftable repo must remain untouched.
	srcExtCmd := exec.CommandContext(t.Context(), "git", "config", "--file", filepath.Join(bareRT, "config"), "--get", "extensions.refstorage")
	srcExtOut, err := srcExtCmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(srcExtOut)) != "reftable" {
		t.Fatalf("source repo extensions.refstorage = %q (err=%v), want reftable", strings.TrimSpace(string(srcExtOut)), err)
	}
}

// newBareRepoForStaging creates a bare repo with one commit for run_linux_replay.sh staging tests.
func newBareRepoForStaging(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}
	work := filepath.Join(t.TempDir(), "work")
	runGit(t, t.TempDir(), "init", "-q", work)
	if err := os.WriteFile(filepath.Join(work, "Makefile"), []byte("all:\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "add", "-A")
	runGit(t, work, "commit", "-q", "-m", "init")
	bare := filepath.Join(t.TempDir(), "src", "linux.git")
	runGit(t, t.TempDir(), "clone", "-q", "--bare", work, bare)
	return bare
}

func TestStageFilesRepoScriptRejectsOverlappingTarget(t *testing.T) {
	src := newBareRepoForStaging(t)
	marker := filepath.Join(src, "MARKER")
	if err := os.WriteFile(marker, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join("..", "..", "run_linux_replay.sh")
	for name, dst := range map[string]string{
		"same as source":       src,
		"ancestor of source":   filepath.Dir(src),
		"inside source gitdir": filepath.Join(src, "staged.git"),
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "bash", scriptPath,
				"--stage-only", "--force-restage",
				"--repo-dir", src,
				"--staged-repo-dir", dst,
				"--out-dir", filepath.Join(t.TempDir(), "out"),
			)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("staging into %q succeeded, want overlap error:\n%s", dst, out)
			}
			if !strings.Contains(string(out), "overlaps the source repository") {
				t.Errorf("staging into %q failed without the overlap error:\n%s", dst, out)
			}
			if _, statErr := os.Stat(marker); statErr != nil {
				t.Fatalf("source marker lost after staging into %q: %v", dst, statErr)
			}
		})
	}
}

func TestStageFilesRepoWithoutStageOnlyStillEnforcesLiveGuard(t *testing.T) {
	src := newBareRepoForStaging(t)
	scriptPath := filepath.Join("..", "..", "run_linux_replay.sh")
	cmd := exec.CommandContext(t.Context(), "bash", scriptPath,
		"--stage-files-repo",
		"--repo-dir", src,
		"--staged-repo-dir", filepath.Join(t.TempDir(), "linux-files.git"),
		"--out-dir", filepath.Join(t.TempDir(), "out"),
	)
	cmd.Env = append(os.Environ(), "LINUX_REPLAY_ALLOW_LIVE=0")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("--stage-files-repo without --stage-only or --allow-live exited 0, want the live guard to refuse:\n%s", out)
	}
	if !strings.Contains(string(out), "refusing live execution") {
		t.Errorf("want live-guard refusal, got:\n%s", out)
	}
}
