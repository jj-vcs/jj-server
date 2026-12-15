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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

var (
	// ErrEmptyRepoDir is returned when --repo-dir is empty or whitespace-only.
	ErrEmptyRepoDir = errors.New("--repo-dir must not be empty")
	// ErrInvalidRepoDir is returned when --repo-dir does not exist or is not a valid Git repository.
	ErrInvalidRepoDir = errors.New("--repo-dir is not a valid Git repository")
)

const (
	pullInspectWorkers = 8
	// maxAncestorRecursion bounds how deep criss-cross merge bases are followed.
	maxAncestorRecursion = 8
)

// ExtractOptions configures merge-window extraction for swarm-multiway-merge-test.
type ExtractOptions struct {
	GitBin              string
	RepoDir             string
	SinceRef            string
	EndRef              string
	Categories          int
	MergeArity          int
	RebaseTurbulencePct int
	MaxPullsPerLane     int
}

// PullRecord holds the facts git reports about one pull merge on the mainline.
type PullRecord struct {
	MergeOID           string            `json:"merge_oid"`
	Subject            string            `json:"subject"`
	Tips               []string          `json:"tips"`
	MergeBases         []string          `json:"merge_bases"`
	CommitsBrought     int               `json:"commits_brought"`
	LinusConflict      bool              `json:"linus_conflict"`
	LinusConflictPaths []string          `json:"linus_conflict_paths,omitempty"`
	Renames            map[string]string `json:"renames,omitempty"`
}

// CategoryLane holds the pulls replayed by one category lane, in mainline order.
type CategoryLane struct {
	Category    string       `json:"category"`
	Description string       `json:"description"`
	Pulls       []PullRecord `json:"pulls"`
}

// SwarmPlan is the complete replay plan extracted from one merge window.
type SwarmPlan struct {
	SinceOID             string               `json:"since_oid"`
	EndOID               string               `json:"end_oid"`
	SinceRef             string               `json:"since_ref"`
	EndRef               string               `json:"end_ref"`
	PullsTotal           int                  `json:"pulls_total"`
	PullsIncluded        int                  `json:"pulls_included"`
	PullsExcluded        int                  `json:"pulls_excluded"`
	PullsDroppedByCap    int                  `json:"pulls_dropped_by_lane_cap"`
	CommitsIncluded      int                  `json:"commits_included"`
	CommitsExcluded      int                  `json:"commits_excluded"`
	DirectCommitsSkipped int                  `json:"direct_commits_skipped"`
	PullsLinusConflicted int                  `json:"pulls_linus_conflicted"`
	OctopusPulls         int                  `json:"octopus_pulls"`
	Lanes                []CategoryLane       `json:"lanes"`
	RenameMap            map[string]string    `json:"rename_map"`
	ClosureOIDs          []string             `json:"closure_oids"`
	ClosureDepthBoundHit bool                 `json:"closure_depth_bound_hit"`
	Reduction            ReductionPlan        `json:"reduction"`
	RebaseOps            []RebaseTurbulenceOp `json:"rebase_ops"`
}

// IncludedMergeOIDs returns the mainline merge commit of every pull a lane replays.
func (p *SwarmPlan) IncludedMergeOIDs() map[string]bool {
	out := make(map[string]bool, p.PullsIncluded)
	for _, lane := range p.Lanes {
		for _, pull := range lane.Pulls {
			out[pull.MergeOID] = true
		}
	}
	return out
}

// gitRepo runs git against one resolved git directory without repository discovery.
type gitRepo struct {
	bin    string
	gitDir string
	env    []string
}

// openGitRepo resolves repoDir to a git directory, accepting worktree clones and bare clones.
func openGitRepo(ctx context.Context, gitBin, repoDir string) (*gitRepo, error) {
	trimmed := strings.TrimSpace(repoDir)
	if trimmed == "" {
		return nil, ErrEmptyRepoDir
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: %q (%v)", ErrInvalidRepoDir, trimmed, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("%w: %q (%v)", ErrInvalidRepoDir, trimmed, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: %q is not a directory", ErrInvalidRepoDir, trimmed)
	}

	candidate := ""
	dotGit := filepath.Join(abs, ".git")
	switch {
	case isDir(dotGit):
		candidate = dotGit
	case isRegularFile(dotGit):
		// A linked worktree has a .git file that names the real git directory.
		raw, readErr := os.ReadFile(dotGit)
		target, found := strings.CutPrefix(strings.TrimSpace(string(raw)), "gitdir:")
		if readErr != nil || !found {
			return nil, fmt.Errorf("%w: %q has a .git file without a gitdir line", ErrInvalidRepoDir, trimmed)
		}
		candidate = strings.TrimSpace(target)
		if !filepath.IsAbs(candidate) {
			candidate = filepath.Join(abs, candidate)
		}
	case isRegularFile(filepath.Join(abs, "HEAD")) && isDir(filepath.Join(abs, "objects")):
		candidate = abs
	}
	if candidate == "" || !isDir(candidate) {
		return nil, fmt.Errorf("%w: %q has no git directory (.git, a .git file, or HEAD and objects/)", ErrInvalidRepoDir, trimmed)
	}

	bin := strings.TrimSpace(gitBin)
	if bin == "" {
		bin = "git"
	}
	g := &gitRepo{bin: bin, gitDir: candidate, env: gitBaseEnv(candidate)}
	resolved, err := g.out(ctx, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return nil, fmt.Errorf("%w: %q (%v)", ErrInvalidRepoDir, trimmed, err)
	}
	g.gitDir = strings.TrimSpace(resolved)
	g.env = gitBaseEnv(g.gitDir)
	return g, nil
}

// gitBaseEnv pins GIT_DIR because hosts that set safe.bareRepository=explicit refuse discovery.
func gitBaseEnv(gitDir string) []string {
	drop := []string{"GIT_DIR=", "GIT_WORK_TREE=", "GIT_INDEX_FILE=", "GIT_OBJECT_DIRECTORY=", "GIT_ALTERNATE_OBJECT_DIRECTORIES=", "GIT_COMMON_DIR="}
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if !slices.ContainsFunc(drop, func(prefix string) bool { return strings.HasPrefix(kv, prefix) }) {
			env = append(env, kv)
		}
	}
	return append(env, "GIT_DIR="+gitDir)
}

func isRegularFile(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.Mode().IsRegular()
}

func isDir(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.IsDir()
}

// status runs git and returns stdout with the exit code, for commands whose non-zero exit carries meaning.
func (g *gitRepo) status(ctx context.Context, extraEnv []string, args ...string) (string, int, error) {
	cmd := exec.CommandContext(ctx, g.bin, args...)
	cmd.Env = append(slices.Clone(g.env), extraEnv...)
	cmd.Dir = g.gitDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return stdout.String(), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() > 0 {
		return stdout.String(), exitErr.ExitCode(), fmt.Errorf("git %s: exit %d (%s)", strings.Join(args, " "), exitErr.ExitCode(), strings.TrimSpace(stderr.String()))
	}
	return "", -1, fmt.Errorf("git %s: %v (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
}

// out runs git and fails on any non-zero exit.
func (g *gitRepo) out(ctx context.Context, args ...string) (string, error) {
	stdout, _, err := g.status(ctx, nil, args...)
	return stdout, err
}

// ValidateRepoDir fails closed unless repoDir is an existing worktree or bare Git repository.
func ValidateRepoDir(ctx context.Context, gitBin, repoDir string) error {
	_, err := openGitRepo(ctx, gitBin, repoDir)
	return err
}

// resolveCommit returns the commit OID behind ref.
func (g *gitRepo) resolveCommit(ctx context.Context, ref string) (string, error) {
	out, err := g.out(ctx, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	if err != nil {
		return "", fmt.Errorf("resolving %q to a commit: %v", ref, err)
	}
	return strings.TrimSpace(out), nil
}

// resolveWindow turns the window flags into ref names, defaulting to the newest
// v*-rc1 tag reachable from endRef and the release tag before it.
func (g *gitRepo) resolveWindow(ctx context.Context, sinceRef, endRef string) (since, end string, err error) {
	end = strings.TrimSpace(endRef)
	if end == "" {
		end = "HEAD"
	}
	since = strings.TrimSpace(sinceRef)
	if since != "" {
		return since, end, nil
	}
	rc1, err := g.out(ctx, "describe", "--tags", "--match", "v*-rc1", "--abbrev=0", end)
	if err != nil {
		return "", "", fmt.Errorf("no v*-rc1 tag is reachable from %q, pass --since-ref and --end-ref: %v", end, err)
	}
	end = strings.TrimSpace(rc1)
	release, err := g.out(ctx, "describe", "--tags", "--abbrev=0", "--exclude", "*-rc*", end+"^")
	if err != nil {
		return "", "", fmt.Errorf("no release tag precedes %q, pass --since-ref: %v", end, err)
	}
	return strings.TrimSpace(release), end, nil
}

// scratch is a temporary object directory layered over the repository, so merge
// previews and synthetic commits create no object in the user's repository. git
// still refreshes the modification time of a repository object or pack file when
// a preview produces an object that the repository already holds.
type scratch struct {
	dir string
	env []string
}

func (g *gitRepo) newScratch(ctx context.Context) (*scratch, error) {
	objects, err := g.out(ctx, "rev-parse", "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "swarm-plan-objects-")
	if err != nil {
		return nil, fmt.Errorf("creating temporary object directory: %v", err)
	}
	// Model commits are dated after every real commit, because git orders its
	// merge-base walk by date and an old date makes it visit the whole history.
	const modelDate = "@4000000000 +0000"
	return &scratch{
		dir: dir,
		env: []string{
			"GIT_OBJECT_DIRECTORY=" + dir,
			"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + strings.TrimSpace(objects),
			"GIT_AUTHOR_NAME=swarm-plan",
			"GIT_AUTHOR_EMAIL=swarm-plan@example.invalid",
			"GIT_AUTHOR_DATE=" + modelDate,
			"GIT_COMMITTER_NAME=swarm-plan",
			"GIT_COMMITTER_EMAIL=swarm-plan@example.invalid",
			"GIT_COMMITTER_DATE=" + modelDate,
		},
	}, nil
}

type scannedPull struct {
	PullRecord
	excluded bool
	category string
}

// ExtractSwarmPlan enumerates the pulls of one merge window, assigns each pull to
// a category lane, and lists every commit whose tree jj needs to replay them.
func ExtractSwarmPlan(ctx context.Context, opts ExtractOptions) (*SwarmPlan, error) {
	g, err := openGitRepo(ctx, opts.GitBin, opts.RepoDir)
	if err != nil {
		return nil, err
	}
	if opts.Categories == 0 {
		opts.Categories = DefaultCategories
	}
	active, err := CategoriesForCount(opts.Categories)
	if err != nil {
		return nil, err
	}
	if opts.MergeArity == 0 {
		opts.MergeArity = DefaultMergeArity
	}
	if opts.MaxPullsPerLane < 0 {
		return nil, fmt.Errorf("swarm-max-pulls-per-lane must be >= 0, got %d", opts.MaxPullsPerLane)
	}

	sinceRef, endRef, err := g.resolveWindow(ctx, opts.SinceRef, opts.EndRef)
	if err != nil {
		return nil, err
	}
	sinceOID, err := g.resolveCommit(ctx, sinceRef)
	if err != nil {
		return nil, err
	}
	endOID, err := g.resolveCommit(ctx, endRef)
	if err != nil {
		return nil, err
	}

	mainline, err := g.out(ctx, "rev-list", "--first-parent", "--reverse", "--no-commit-header", "--format=%H%x00%P%x00%s", sinceOID+".."+endOID)
	if err != nil {
		return nil, err
	}
	plan := &SwarmPlan{SinceOID: sinceOID, EndOID: endOID, SinceRef: sinceRef, EndRef: endRef, RenameMap: map[string]string{}}
	var pulls []scannedPull
	firstWindowCommit := ""
	for _, line := range strings.Split(strings.TrimRight(mainline, "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.SplitN(line, "\x00", 3)
		if len(fields) != 3 {
			return nil, fmt.Errorf("unexpected rev-list line %q", line)
		}
		parents := strings.Fields(fields[1])
		if firstWindowCommit == "" {
			firstWindowCommit = fields[0]
			// Lanes start from since, so the window must begin directly after since on the mainline.
			if len(parents) == 0 || parents[0] != sinceOID {
				return nil, fmt.Errorf("--since-ref must be on the first-parent chain of --end-ref: %s is not the first parent of %s, the oldest first-parent commit of %s..%s",
					sinceRef, firstWindowCommit, sinceRef, endRef)
			}
		}
		if len(parents) < 2 {
			plan.DirectCommitsSkipped++
			continue
		}
		pulls = append(pulls, scannedPull{PullRecord: PullRecord{MergeOID: fields[0], Subject: fields[2], Tips: parents[1:], MergeBases: []string{}}})
	}
	plan.PullsTotal = len(pulls)
	if len(pulls) == 0 {
		return nil, fmt.Errorf("no pull merges on the first-parent chain of %s..%s", sinceRef, endRef)
	}

	sc, err := g.newScratch(ctx)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(sc.dir)

	if err := forEachParallel(ctx, pullInspectWorkers, len(pulls), func(ctx context.Context, i int) error {
		return g.inspectPull(ctx, sc, firstWindowCommit, active, &pulls[i])
	}); err != nil {
		return nil, err
	}

	byCategory := make(map[string][]PullRecord, len(active))
	for _, p := range pulls {
		if p.excluded {
			plan.PullsExcluded++
			plan.CommitsExcluded += p.CommitsBrought
			continue
		}
		if opts.MaxPullsPerLane > 0 && len(byCategory[p.category]) >= opts.MaxPullsPerLane {
			plan.PullsDroppedByCap++
			continue
		}
		byCategory[p.category] = append(byCategory[p.category], p.PullRecord)
	}
	for _, cat := range active {
		lanePulls := byCategory[cat.Name]
		if len(lanePulls) == 0 {
			continue
		}
		plan.Lanes = append(plan.Lanes, CategoryLane{Category: cat.Name, Description: cat.Description, Pulls: lanePulls})
		for _, p := range lanePulls {
			plan.PullsIncluded++
			plan.CommitsIncluded += p.CommitsBrought
			if p.LinusConflict {
				plan.PullsLinusConflicted++
			}
			if len(p.Tips) > 1 {
				plan.OctopusPulls++
			}
			for from, to := range p.Renames {
				plan.RenameMap[from] = to
			}
		}
	}
	if len(plan.Lanes) < MinActiveLanes {
		return nil, fmt.Errorf("window %s..%s fills %d category lanes, need at least %d (%d pulls, %d excluded because the branch contains window mainline)",
			sinceRef, endRef, len(plan.Lanes), MinActiveLanes, plan.PullsTotal, plan.PullsExcluded)
	}

	plan.RebaseOps, err = PlanRebaseTurbulence(plan.Lanes, opts.RebaseTurbulencePct)
	if err != nil {
		return nil, err
	}
	tips := make([]LaneTip, len(plan.Lanes))
	for i, lane := range plan.Lanes {
		tips[i] = LaneTip{Category: lane.Category}
	}
	plan.Reduction, err = BuildReductionPlan(tips, opts.MergeArity)
	if err != nil {
		return nil, err
	}

	if err := g.computeClosure(ctx, sc, plan); err != nil {
		return nil, err
	}
	return plan, nil
}

// inspectPull fills in the git facts for one pull and decides whether it is replayable.
// firstWindowCommit is the oldest commit on the first-parent chain of the window.
func (g *gitRepo) inspectPull(ctx context.Context, sc *scratch, firstWindowCommit string, active []CategorySpec, p *scannedPull) error {
	firstParent := p.MergeOID + "^1"
	firstBase := make(map[string]string, len(p.Tips))
	for _, tip := range p.Tips {
		// A tip that contains a window first-parent commit carries other pulls plus Linus's merge
		// resolutions, while a tip that only shares a topic branch with another pull does not.
		_, code, err := g.status(ctx, nil, "merge-base", "--is-ancestor", firstWindowCommit, tip)
		if code != 0 && code != 1 {
			return err
		}
		if code == 0 {
			p.excluded = true
		}
		bases, err := g.mergeBases(ctx, nil, firstParent, tip)
		if err != nil {
			return err
		}
		if len(bases) > 0 {
			firstBase[tip] = bases[0]
		}
		for _, base := range bases {
			if !slices.Contains(p.MergeBases, base) {
				p.MergeBases = append(p.MergeBases, base)
			}
		}
	}

	count, err := g.out(ctx, "rev-list", "--count", firstParent+".."+p.MergeOID)
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(strings.TrimSpace(count))
	if err != nil {
		return fmt.Errorf("parsing rev-list --count for %s: %v", p.MergeOID, err)
	}
	p.CommitsBrought = n - 1
	if p.excluded {
		return nil
	}

	files, err := g.out(ctx, "diff", "--name-only", "-z", firstParent, p.MergeOID)
	if err != nil {
		return err
	}
	p.category = CategorizePull(splitNul(files), active)

	if len(p.Tips) == 1 {
		// merge-tree writes the merged tree, so it runs against the temporary object directory.
		preview, code, err := g.status(ctx, sc.env, "merge-tree", "--write-tree", "--name-only", "--no-messages", "-z", firstParent, p.Tips[0])
		if code != 0 && code != 1 {
			return err
		}
		if code == 1 {
			p.LinusConflict = true
			if parts := splitNul(preview); len(parts) > 1 {
				p.LinusConflictPaths = slices.Compact(slices.Sorted(slices.Values(parts[1:])))
			}
		}
	}

	for _, tip := range p.Tips {
		base, ok := firstBase[tip]
		if !ok {
			continue
		}
		raw, err := g.out(ctx, "diff", "-M", "-l0", "--diff-filter=R", "--name-status", "-z", base, tip)
		if err != nil {
			return err
		}
		tokens := splitNul(raw)
		for i := 0; i+2 < len(tokens); i += 3 {
			if p.Renames == nil {
				p.Renames = map[string]string{}
			}
			p.Renames[tokens[i+1]] = tokens[i+2]
		}
	}
	return nil
}

// mergeBases returns `git merge-base --all a b`, which is empty for unrelated histories.
func (g *gitRepo) mergeBases(ctx context.Context, env []string, a, b string) ([]string, error) {
	out, code, err := g.status(ctx, env, "merge-base", "--all", a, b)
	if code == 1 && strings.TrimSpace(out) == "" {
		return nil, nil
	}
	if code != 0 {
		return nil, err
	}
	return strings.Fields(out), nil
}

func splitNul(raw string) []string {
	var out []string
	for _, tok := range strings.Split(raw, "\x00") {
		if tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

// closureBuilder mirrors the commit graph jj will build, using synthetic commits
// in the temporary object directory, and records every real commit whose tree a
// jj merge reads.
type closureBuilder struct {
	g        *gitRepo
	sc       *scratch
	treeOID  string
	merges   [][]string
	mu       sync.Mutex
	real     map[string]struct{}
	model    map[string]bool
	visited  map[string]bool
	boundHit bool
}

// commit writes a synthetic commit that stands for a merge commit jj creates.
func (b *closureBuilder) commit(ctx context.Context, parents []string) (string, error) {
	args := []string{"commit-tree", b.treeOID, "-m", "swarm plan model commit"}
	for _, p := range parents {
		args = append(args, "-p", p)
	}
	out, code, err := b.g.status(ctx, b.sc.env, args...)
	if code != 0 {
		return "", err
	}
	oid := strings.TrimSpace(out)
	b.mu.Lock()
	b.model[oid] = true
	b.mu.Unlock()
	return oid, nil
}

func (b *closureBuilder) add(oids ...string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, oid := range oids {
		if !b.model[oid] {
			b.real[oid] = struct{}{}
		}
	}
}

// merge models one merge commit that jj creates and queues its parents for addMerge.
func (b *closureBuilder) merge(ctx context.Context, parents []string) (string, error) {
	b.merges = append(b.merges, parents)
	return b.commit(ctx, parents)
}

// addMerge records the trees jj reads for one merge commit: it folds the parents
// left to right, and step i reads the common ancestors of parents[:i] and parents[i].
func (b *closureBuilder) addMerge(ctx context.Context, parents []string) error {
	b.add(parents...)
	for i := 1; i < len(parents); i++ {
		left := parents[0]
		if i > 1 {
			var err error
			if left, err = b.commit(ctx, parents[:i]); err != nil {
				return err
			}
		}
		bases, err := b.g.mergeBases(ctx, b.sc.env, left, parents[i])
		if err != nil {
			return err
		}
		if err := b.addAncestors(ctx, bases, 1); err != nil {
			return err
		}
	}
	return nil
}

// addAncestors records a set of common ancestors, and when there are several it
// also records the bases of every pair, which covers any order jj merges them in.
func (b *closureBuilder) addAncestors(ctx context.Context, ancestors []string, depth int) error {
	b.add(ancestors...)
	if len(ancestors) < 2 {
		return nil
	}
	key := strings.Join(slices.Sorted(slices.Values(ancestors)), ",")
	b.mu.Lock()
	seen := b.visited[key]
	b.visited[key] = true
	if !seen && depth >= maxAncestorRecursion {
		b.boundHit = true
	}
	b.mu.Unlock()
	if seen || depth >= maxAncestorRecursion {
		return nil
	}
	var next []string
	for i := range ancestors {
		for j := i + 1; j < len(ancestors); j++ {
			bases, err := b.g.mergeBases(ctx, b.sc.env, ancestors[i], ancestors[j])
			if err != nil {
				return err
			}
			for _, base := range bases {
				if !slices.Contains(next, base) {
					next = append(next, base)
				}
			}
		}
	}
	return b.addAncestors(ctx, next, depth+1)
}

// laneChain models `jj-lite new <current> <tips...>` for pulls on top of start and returns the last commit.
func (b *closureBuilder) laneChain(ctx context.Context, start string, pulls []PullRecord) (string, error) {
	current := start
	for _, pull := range pulls {
		next, err := b.merge(ctx, append([]string{current}, pull.Tips...))
		if err != nil {
			return "", err
		}
		current = next
	}
	return current, nil
}

// computeClosure lists since, every tip, and every common ancestor read by the
// lane merges, the mid-flight rebases, and the tournament nodes.
func (g *gitRepo) computeClosure(ctx context.Context, sc *scratch, plan *SwarmPlan) error {
	tree, err := g.out(ctx, "rev-parse", "--verify", "--quiet", plan.SinceOID+"^{tree}")
	if err != nil {
		return err
	}
	b := &closureBuilder{g: g, sc: sc, treeOID: strings.TrimSpace(tree), real: map[string]struct{}{}, model: map[string]bool{}, visited: map[string]bool{}}
	b.add(plan.SinceOID)

	rebaseBySource := make(map[string]RebaseTurbulenceOp, len(plan.RebaseOps))
	for _, op := range plan.RebaseOps {
		rebaseBySource[op.SourceCategory] = op
	}
	// Writing the model commits is cheap and ordered: lanes that do not rebase, then lanes that do, then nodes.
	tips := make(map[string]string, len(plan.Lanes))
	for _, lane := range plan.Lanes {
		if _, turbulent := rebaseBySource[lane.Category]; !turbulent {
			if tips[lane.Category], err = b.laneChain(ctx, plan.SinceOID, lane.Pulls); err != nil {
				return err
			}
		}
	}
	for _, lane := range plan.Lanes {
		op, turbulent := rebaseBySource[lane.Category]
		if !turbulent {
			continue
		}
		target := tips[op.TargetCategory]
		if target == "" {
			return fmt.Errorf("rebase target lane %q of %q has no model tip", op.TargetCategory, lane.Category)
		}
		// The pre-rebase merges and the rebased copies of the same merges both read trees.
		if _, err = b.laneChain(ctx, plan.SinceOID, lane.Pulls[:min(op.AfterPullIndex, len(lane.Pulls))]); err != nil {
			return err
		}
		if tips[lane.Category], err = b.laneChain(ctx, target, lane.Pulls); err != nil {
			return err
		}
	}
	for _, round := range plan.Reduction.Rounds {
		for _, node := range round.Nodes {
			parents := make([]string, len(node.Inputs))
			for i, in := range node.Inputs {
				parents[i] = tips[in]
			}
			if tips[node.NodeID], err = b.merge(ctx, parents); err != nil {
				return err
			}
		}
	}

	// The merge-base walks dominate the cost and are independent once every model commit exists.
	if err := forEachParallel(ctx, pullInspectWorkers, len(b.merges), func(ctx context.Context, i int) error {
		return b.addMerge(ctx, b.merges[i])
	}); err != nil {
		return err
	}

	plan.ClosureOIDs = make([]string, 0, len(b.real))
	for oid := range b.real {
		plan.ClosureOIDs = append(plan.ClosureOIDs, oid)
	}
	slices.Sort(plan.ClosureOIDs)
	plan.ClosureDepthBoundHit = b.boundHit
	return nil
}

// forEachParallel runs fn for every index on a bounded worker pool and returns the first error.
func forEachParallel(ctx context.Context, workers, total int, fn func(context.Context, int) error) error {
	if total == 0 {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	for range min(workers, total) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if runCtx.Err() != nil {
					continue
				}
				if err := fn(runCtx, i); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
				}
			}
		}()
	}
	for i := range total {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
