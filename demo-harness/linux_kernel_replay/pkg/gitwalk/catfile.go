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

package gitwalk

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// RawObject holds one raw Git object read from `git cat-file --batch`.
type RawObject struct {
	OID  OID
	Type string // "blob", "tree", "commit", "tag"
	Data []byte
}

// ObjectFetcher reads raw Git objects in batches by OID.
type ObjectFetcher interface {
	FetchBatch(ctx context.Context, oids []OID) ([]RawObject, error)
}

// CatFileWorker wraps one long-lived `git --git-dir=<repo> cat-file --batch` subprocess.
type CatFileWorker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	mu     sync.Mutex
}

func startCatFileWorker(gitBin, repoDir string) (*CatFileWorker, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	cmd := exec.Command(gitBin, "--git-dir="+repoDir, "cat-file", "--batch")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("creating cat-file stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("creating cat-file stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("starting git cat-file --batch: %v (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return &CatFileWorker{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 1<<20),
	}, nil
}

// FetchBatch streams all OID requests concurrently with response reads so pipe
// buffers never deadlock even for thousands of objects per call.
func (w *CatFileWorker) FetchBatch(ctx context.Context, oids []OID) ([]RawObject, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	writeErrCh := make(chan error, 1)
	go func() {
		var buf bytes.Buffer
		buf.Grow(len(oids) * 41)
		for _, oid := range oids {
			buf.WriteString(oid.Hex())
			buf.WriteByte('\n')
		}
		_, err := w.stdin.Write(buf.Bytes())
		writeErrCh <- err
	}()

	results := make([]RawObject, len(oids))
	for i, reqOID := range oids {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		header, err := w.stdout.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("reading cat-file header for %s: %v", reqOID.Hex(), err)
		}
		header = strings.TrimSuffix(header, "\n")
		fields := strings.Fields(header)
		if len(fields) == 2 && fields[1] == "missing" {
			return nil, fmt.Errorf("git object %s missing in repository", reqOID.Hex())
		}
		if len(fields) != 3 {
			return nil, fmt.Errorf("unexpected cat-file header %q for %s", header, reqOID.Hex())
		}
		respOID, err := ParseOIDHex(fields[0])
		if err != nil {
			return nil, fmt.Errorf("parsing cat-file OID %q: %v", fields[0], err)
		}
		objType := fields[1]
		size, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid cat-file size %q for %s", fields[2], respOID.Hex())
		}
		data := make([]byte, size)
		if _, err := io.ReadFull(w.stdout, data); err != nil {
			return nil, fmt.Errorf("reading cat-file payload (%d bytes) for %s: %v", size, respOID.Hex(), err)
		}
		// Consume trailing LF separator after object bytes.
		lf, err := w.stdout.ReadByte()
		if err != nil || lf != '\n' {
			return nil, fmt.Errorf("missing trailing LF after cat-file object %s: %v", respOID.Hex(), err)
		}
		results[i] = RawObject{
			OID:  respOID,
			Type: objType,
			Data: data,
		}
	}

	if wErr := <-writeErrCh; wErr != nil {
		return nil, fmt.Errorf("writing cat-file batch stdin: %v", wErr)
	}
	return results, nil
}

// Close shuts down the underlying git cat-file subprocess cleanly.
func (w *CatFileWorker) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stdin != nil {
		_ = w.stdin.Close()
		w.stdin = nil
	}
	if w.cmd != nil {
		err := w.cmd.Wait()
		w.cmd = nil
		return err
	}
	return nil
}

// CatFilePool maintains a bounded pool of persistent `git cat-file --batch` workers.
type CatFilePool struct {
	workers chan *CatFileWorker
	all     []*CatFileWorker
}

// NewCatFilePool spawns poolSize persistent `git cat-file --batch` subprocesses against repoDir.
// Callers must call Close when done.
func NewCatFilePool(gitBin, repoDir string, poolSize int) (*CatFilePool, error) {
	if poolSize < 1 {
		poolSize = 4
	}
	if poolSize > 32 {
		poolSize = 32
	}
	p := &CatFilePool{
		workers: make(chan *CatFileWorker, poolSize),
		all:     make([]*CatFileWorker, 0, poolSize),
	}
	for range poolSize {
		w, err := startCatFileWorker(gitBin, repoDir)
		if err != nil {
			_ = p.Close()
			return nil, err
		}
		p.all = append(p.all, w)
		p.workers <- w
	}
	return p, nil
}

// FetchBatch borrows one idle cat-file worker to read oids from the bare Git repo.
func (p *CatFilePool) FetchBatch(ctx context.Context, oids []OID) ([]RawObject, error) {
	select {
	case w := <-p.workers:
		defer func() { p.workers <- w }()
		return w.FetchBatch(ctx, oids)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close terminates every worker subprocess in the pool.
func (p *CatFilePool) Close() error {
	var firstErr error
	for _, w := range p.all {
		if err := w.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// RevRange constructs the Git rev-list range string. Empty sinceRef walks full history to endRef.
func RevRange(sinceRef, endRef string) string {
	end := strings.TrimSpace(endRef)
	if end == "" {
		end = "HEAD"
	}
	since := strings.TrimSpace(sinceRef)
	if since == "" {
		return end
	}
	return since + ".." + end
}

// ListCommitsTopoReverse returns all commit OIDs in topological parent-before-child order
// (`git rev-list --topo-order --reverse`) for [sinceRef..endRef] (full history when sinceRef is empty).
func ListCommitsTopoReverse(ctx context.Context, gitBin, repoDir, sinceRef, endRef string) ([]OID, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	revSpec := RevRange(sinceRef, endRef)
	cmd := exec.CommandContext(ctx, gitBin, "--git-dir="+repoDir, "rev-list", "--topo-order", "--reverse", revSpec)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("creating rev-list stdout pipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting git rev-list %q: %v", revSpec, err)
	}

	commits := make([]OID, 0, 65536)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 256*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		oid, pErr := ParseOIDHex(line)
		if pErr != nil {
			_ = cmd.Wait()
			return nil, fmt.Errorf("parsing rev-list OID %q: %v", line, pErr)
		}
		commits = append(commits, oid)
	}
	if sErr := scanner.Err(); sErr != nil {
		_ = cmd.Wait()
		return nil, fmt.Errorf("scanning rev-list stdout: %v", sErr)
	}
	if wErr := cmd.Wait(); wErr != nil {
		return nil, fmt.Errorf("git rev-list %q failed: %v (%s)", revSpec, wErr, strings.TrimSpace(stderr.String()))
	}
	return commits, nil
}

// RepoInventory captures verified live metadata from the real bare torvalds/linux repository.
type RepoInventory struct {
	RepoDir               string   `json:"repo_dir"`
	TotalCommits          int      `json:"total_commits"`
	RootCommitOID         string   `json:"root_commit_oid"`
	RootCommitOIDs        []string `json:"root_commit_oids,omitempty"`
	HeadCommitOID         string   `json:"head_commit_oid"`
	HeadRootTreeOID       string   `json:"head_root_tree_oid"`
	LargestOctopusOID     string   `json:"largest_octopus_oid"`
	LargestOctopusParents int      `json:"largest_octopus_parents"`
	OctopusMergeCount     int      `json:"octopus_merge_count"`
	MergeCommitCount      int      `json:"merge_commit_count,omitempty"`
	LatestTags            []string `json:"latest_tags,omitempty"`
	PackObjectsCount      string   `json:"pack_objects_summary,omitempty"`
	PackTotalObjects      int64    `json:"pack_total_objects,omitempty"`
	HeadTreeFileCount     int      `json:"head_tree_file_count,omitempty"`
	LargeBlobPath         string   `json:"large_blob_path,omitempty"`
	LargeBlobOID          string   `json:"large_blob_oid,omitempty"`
	LargeBlobSizeBytes    int64    `json:"large_blob_size_bytes,omitempty"`
}

// ResolveCommitOID resolves any Git ref or commit SHA in repoDir to a 20-byte OID.
func ResolveCommitOID(ctx context.Context, gitBin, repoDir, ref string) (OID, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	out, err := runGit(ctx, gitBin, repoDir, "rev-parse", strings.TrimSpace(ref)+"^{commit}")
	if err != nil {
		return OID{}, err
	}
	return ParseOIDHex(strings.TrimSpace(out))
}

// DiscoverRepoInventory inspects the live bare Git repository to extract verified ground-truth
// commit counts, root & HEAD OIDs, largest octopus merge, latest release tags, and large blob info.
func DiscoverRepoInventory(ctx context.Context, gitBin, repoDir, sinceRef, endRef, largeBlobPath string) (RepoInventory, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	end := strings.TrimSpace(endRef)
	if end == "" {
		end = "HEAD"
	}
	inv := RepoInventory{
		RepoDir:       repoDir,
		LargeBlobPath: largeBlobPath,
	}

	headOut, err := runGit(ctx, gitBin, repoDir, "rev-parse", end)
	if err != nil {
		return inv, fmt.Errorf("resolving %s: %v", end, err)
	}
	inv.HeadCommitOID = strings.TrimSpace(headOut)

	treeOut, err := runGit(ctx, gitBin, repoDir, "rev-parse", end+"^{tree}")
	if err != nil {
		return inv, fmt.Errorf("resolving %s root tree: %v", end, err)
	}
	inv.HeadRootTreeOID = strings.TrimSpace(treeOut)

	revSpec := RevRange(sinceRef, end)
	countOut, err := runGit(ctx, gitBin, repoDir, "rev-list", "--count", revSpec)
	if err != nil {
		return inv, fmt.Errorf("counting commits in %s: %v", revSpec, err)
	}
	if n, pErr := strconv.Atoi(strings.TrimSpace(countOut)); pErr == nil {
		inv.TotalCommits = n
	}

	rootOut, err := runGit(ctx, gitBin, repoDir, "rev-list", "--max-parents=0", end)
	if err == nil {
		lines := strings.Fields(rootOut)
		inv.RootCommitOIDs = lines
		if len(lines) > 0 {
			inv.RootCommitOID = lines[len(lines)-1]
		}
	}

	if mergeCountOut, mErr := runGit(ctx, gitBin, repoDir, "rev-list", "--count", "--merges", revSpec); mErr == nil {
		if mc, pErr := strconv.Atoi(strings.TrimSpace(mergeCountOut)); pErr == nil {
			inv.MergeCommitCount = mc
		}
	}

	// Scan real octopus merges (>= 3 parents) to identify the largest fan-in merge commit.
	octOut, err := runGit(ctx, gitBin, repoDir, "rev-list", "--min-parents=3", "--parents", revSpec)
	if err == nil {
		for _, line := range strings.Split(octOut, "\n") {
			fields := strings.Fields(line)
			if len(fields) < 4 {
				continue
			}
			inv.OctopusMergeCount++
			parentCount := len(fields) - 1
			if parentCount > inv.LargestOctopusParents {
				inv.LargestOctopusParents = parentCount
				inv.LargestOctopusOID = fields[0]
			}
		}
	}

	tagOut, err := runGit(ctx, gitBin, repoDir, "tag", "--sort=-creatordate")
	if err == nil {
		for _, line := range strings.Split(tagOut, "\n") {
			t := strings.TrimSpace(line)
			if t == "" {
				continue
			}
			inv.LatestTags = append(inv.LatestTags, t)
			if len(inv.LatestTags) >= 8 {
				break
			}
		}
	}

	if coOut, coErr := runGit(ctx, gitBin, repoDir, "count-objects", "-vH"); coErr == nil {
		inv.PackObjectsCount = strings.TrimSpace(coOut)
		for _, line := range strings.Split(inv.PackObjectsCount, "\n") {
			if strings.HasPrefix(line, "in-pack:") {
				if n, pErr := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "in-pack:")), 10, 64); pErr == nil {
					inv.PackTotalObjects += n
				}
			} else if strings.HasPrefix(line, "count:") {
				if n, pErr := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "count:")), 10, 64); pErr == nil {
					inv.PackTotalObjects += n
				}
			}
		}
	}

	if lsOut, lsErr := runGit(ctx, gitBin, repoDir, "ls-tree", "-r", "--name-only", end); lsErr == nil {
		count := 0
		for _, line := range strings.Split(lsOut, "\n") {
			if strings.TrimSpace(line) != "" {
				count++
			}
		}
		inv.HeadTreeFileCount = count
	}

	if strings.TrimSpace(largeBlobPath) != "" {
		if blobOID, bErr := runGit(ctx, gitBin, repoDir, "rev-parse", fmt.Sprintf("%s:%s", end, largeBlobPath)); bErr == nil {
			inv.LargeBlobOID = strings.TrimSpace(blobOID)
			if szOut, sErr := runGit(ctx, gitBin, repoDir, "cat-file", "-s", inv.LargeBlobOID); sErr == nil {
				if sz, pErr := strconv.ParseInt(strings.TrimSpace(szOut), 10, 64); pErr == nil {
					inv.LargeBlobSizeBytes = sz
				}
			}
		}
	}
	return inv, nil
}

func runGit(ctx context.Context, gitBin, repoDir string, args ...string) (string, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	fullArgs := append([]string{"--git-dir=" + repoDir}, args...)
	cmd := exec.CommandContext(ctx, gitBin, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errText := strings.TrimSpace(stderr.String())
		if strings.Contains(errText, "refstorage") {
			return "", fmt.Errorf("git %s: %v (%s; stage a files-format copy with run_linux_replay.sh --stage-files-repo)", strings.Join(args, " "), err, errText)
		}
		return "", fmt.Errorf("git %s: %v (%s)", strings.Join(args, " "), err, errText)
	}
	return stdout.String(), nil
}

// ReadRepoRefStorage inspects extensions.refstorage in repoDir's git config
// without requiring Git 2.45+ reftable runtime support.
func ReadRepoRefStorage(ctx context.Context, gitBin, repoDir string) (string, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	cfgPath := filepath.Join(repoDir, "config")
	if _, err := os.Stat(cfgPath); err != nil {
		dotCfg := filepath.Join(repoDir, ".git", "config")
		if _, dotErr := os.Stat(dotCfg); dotErr == nil {
			cfgPath = dotCfg
		} else {
			return "", fmt.Errorf("reading git config for %q: %w", repoDir, err)
		}
	}
	cmd := exec.CommandContext(ctx, gitBin, "config", "--file", cfgPath, "--get", "extensions.refstorage")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return "", nil
		}
		return "", fmt.Errorf("git config extensions.refstorage: %v (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return strings.ToLower(strings.TrimSpace(stdout.String())), nil
}
