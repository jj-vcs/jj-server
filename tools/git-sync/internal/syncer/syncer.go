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

// Package syncer syncs committed Git objects from jj-server's CNPG PostgreSQL +
// MinIO S3 store into the in-cluster git-server via fast streaming Packfile v2
// ingestion, standard git push (or pack-stream), and verified 1:1 SHA-1 parity.
package syncer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
	"jjserver.io/jjserver/tools/git-sync/internal/pack"
	"jjserver.io/jjserver/tools/git-sync/internal/store"
)

const (
	// DefaultGitServerURL is the in-cluster ClusterIP URL for deploy/git-server.
	DefaultGitServerURL = "http://git-server.jj-server-system.svc.cluster.local:8080"
	// TransportAuto uses http-push on empty repos or warm work-dirs, and pack-stream
	// (/has-objects + /receive-pack-stream) on cold incremental/pre-seeded repos to
	// avoid fetching multi-GB baseline histories before pushing small deltas.
	TransportAuto = "auto"
	// TransportHTTPPush pushes packed objects over standard Git Smart HTTP (`git push --force`).
	TransportHTTPPush = "http-push"
	// TransportPackStream streams Packfile v2 directly to `/admin/repos/{repo}/receive-pack-stream`.
	TransportPackStream = "pack-stream"
	// SyncModeAuto selects reachable traversal (incremental when remote already has refs).
	SyncModeAuto = "auto"
	// SyncModeReachable traverses commit -> parent/tree -> blob closure from target refs.
	SyncModeReachable = "reachable"
	// SyncModeAll keyset-scans all project objects in cc_objects.
	SyncModeAll = "all"
)

// Config configures a single Syncer run.
type Config struct {
	ProjectID        string
	RepoID           string
	GitServerURL     string
	GitRepo          string
	Branch           string
	Commits          []string
	Refs             map[string]string
	AllBookmarks     bool
	SyncHeads        bool
	SyncMode         string
	Transport        string
	WorkDir          string
	InitRemote       bool
	Verify           bool
	PackWorkers      int
	PackChunkObjects int
	PackChunkBytes   int64
	PackWindow       int
	BatchSize        int
	HTTPPostBuffer   int64
	GitBin           string
	HTTPClient       *http.Client
}

// RefVerification holds per-ref verification output from git-server /verify.
type RefVerification struct {
	Ref          string   `json:"ref"`
	ExpectedSHA1 string   `json:"expected_sha1"`
	ActualSHA1   string   `json:"actual_sha1"`
	SHA1Match    bool     `json:"sha1_match"`
	FsckOK       bool     `json:"fsck_ok"`
	CommitCount  int64    `json:"commit_count"`
	ParentCount  int      `json:"parent_count"`
	Parents      []string `json:"parents,omitempty"`
	Error        string   `json:"error,omitempty"`
}

// Report is the structured JSON output of a git-sync run.
type Report struct {
	ProjectID         string            `json:"project_id"`
	RepoID            string            `json:"repo_id"`
	GitRepo           string            `json:"git_repo"`
	Transport         string            `json:"transport"`
	SyncMode          string            `json:"sync_mode"`
	Incremental       bool              `json:"incremental"`
	CommitsSynced     int64             `json:"commits_synced"`
	TreesSynced       int64             `json:"trees_synced"`
	BlobsSynced       int64             `json:"blobs_synced"`
	ObjectsSynced     int64             `json:"objects_synced"`
	BytesSynced       int64             `json:"bytes_synced"`
	PackFilesWritten  int               `json:"pack_files_written"`
	SyncWallS         float64           `json:"sync_wall_s"`
	SyncCommitsPerSec float64           `json:"sync_commits_per_sec"`
	VerifiedRefs      []RefVerification `json:"verified_refs"`
	SHA1Parity        bool              `json:"sha1_parity"`
	FsckOK            bool              `json:"fsck_ok"`
}

type serverVerifyResponse struct {
	OK           bool     `json:"ok"`
	Repo         string   `json:"repo"`
	Ref          string   `json:"ref"`
	SHA1         string   `json:"sha1"`
	ExpectedSHA1 string   `json:"expected_sha1"`
	SHA1Match    bool     `json:"sha1_match"`
	FsckOK       bool     `json:"fsck_ok"`
	FsckSkipped  bool     `json:"fsck_skipped,omitempty"`
	CountSkipped bool     `json:"count_skipped,omitempty"`
	CommitCount  int64    `json:"commit_count"`
	ParentCount  int      `json:"parent_count"`
	Parents      []string `json:"parents,omitempty"`
	FsckOutput   string   `json:"fsck_output,omitempty"`
	Error        string   `json:"error,omitempty"`
}

type serverHasObjectsResponse struct {
	OK      bool     `json:"ok"`
	Present []string `json:"present"`
	Missing []string `json:"missing"`
	Error   string   `json:"error,omitempty"`
}

type serverReceivePackResponse struct {
	OK       bool   `json:"ok"`
	PackHash string `json:"pack_hash"`
	Error    string `json:"error,omitempty"`
}

// Syncer performs verified 1:1 SHA-1 Git synchronization from ObjectStore to git-server.
type Syncer struct {
	store      store.ObjectStore
	httpClient *http.Client
	gitBin     string
}

// New creates a Syncer backed by st.
func New(st store.ObjectStore, gitBin string, httpClient *http.Client) (*Syncer, error) {
	if st == nil {
		return nil, errors.New("object store must not be nil")
	}
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	resolvedGit, err := exec.LookPath(gitBin)
	if err != nil {
		return nil, fmt.Errorf("locate git binary %q: %w", gitBin, err)
	}
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: 0, // Context-bounded so multi-GB pack streams and 1.5M-commit fscks never hit short client timeouts.
		}
	}
	return &Syncer{
		store:      st,
		httpClient: httpClient,
		gitBin:     resolvedGit,
	}, nil
}

// NormalizeRef converts a short branch name (e.g. "main") to "refs/heads/main"
// while leaving full "refs/..." names untouched.
func NormalizeRef(ref string) (string, error) {
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return "", errors.New("ref must not be empty")
	}
	if strings.HasPrefix(trimmed, "-") || strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, " \t\r\n\x00") {
		return "", fmt.Errorf("invalid ref name %q", ref)
	}
	if strings.HasPrefix(trimmed, "refs/") {
		return trimmed, nil
	}
	return "refs/heads/" + trimmed, nil
}

// Run executes an end-to-end sync and 1:1 SHA-1 + fsck verification.
func (s *Syncer) Run(ctx context.Context, cfg Config) (Report, error) {
	start := time.Now()
	if strings.TrimSpace(cfg.ProjectID) == "" {
		return Report{}, errors.New("--project must not be empty")
	}
	gitServerURL := strings.TrimRight(strings.TrimSpace(cfg.GitServerURL), "/")
	if gitServerURL == "" {
		gitServerURL = DefaultGitServerURL
	}
	gitRepo := strings.TrimSuffix(strings.TrimSpace(cfg.GitRepo), ".git")
	if gitRepo == "" {
		gitRepo = strings.TrimSuffix(strings.TrimSpace(cfg.RepoID), ".git")
	}
	if gitRepo == "" {
		gitRepo = strings.TrimSuffix(strings.TrimSpace(cfg.ProjectID), ".git")
	}
	transport := strings.ToLower(strings.TrimSpace(cfg.Transport))
	if transport == "" {
		transport = TransportAuto
	}
	if transport != TransportAuto && transport != TransportHTTPPush && transport != TransportPackStream {
		return Report{}, fmt.Errorf("unsupported --transport %q (want %q, %q, or %q)", transport, TransportAuto, TransportHTTPPush, TransportPackStream)
	}
	syncMode := strings.ToLower(strings.TrimSpace(cfg.SyncMode))
	if syncMode == "" {
		syncMode = SyncModeAuto
	}
	if syncMode != SyncModeAuto && syncMode != SyncModeReachable && syncMode != SyncModeAll {
		return Report{}, fmt.Errorf("unsupported --sync-mode %q (want auto, reachable, or all)", syncMode)
	}
	packWorkers := cfg.PackWorkers
	if packWorkers <= 0 {
		packWorkers = runtime.NumCPU()
		if packWorkers < 1 {
			packWorkers = 1
		}
	}
	chunkObjects := cfg.PackChunkObjects
	if chunkObjects <= 0 {
		chunkObjects = pack.DefaultChunkObjects
	}
	chunkBytes := cfg.PackChunkBytes
	if chunkBytes <= 0 {
		chunkBytes = pack.DefaultChunkBytes
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	httpPostBuffer := cfg.HTTPPostBuffer
	if httpPostBuffer <= 0 {
		httpPostBuffer = 524288000 // 500 MiB
	}

	rep := Report{
		ProjectID:    cfg.ProjectID,
		RepoID:       cfg.RepoID,
		GitRepo:      gitRepo,
		Transport:    transport,
		SyncMode:     syncMode,
		VerifiedRefs: []RefVerification{},
	}

	format, err := s.store.ProjectFormat(ctx, cfg.ProjectID)
	if err != nil {
		return rep, err
	}
	if format != "sha1" {
		return rep, fmt.Errorf("project %q uses object_format=%q; git-sync requires sha1", cfg.ProjectID, format)
	}

	targetRefs, err := s.resolveTargetRefs(ctx, cfg)
	if err != nil {
		return rep, err
	}
	if len(targetRefs) == 0 {
		return rep, fmt.Errorf("no target refs or commits resolved for project=%q repo=%q", cfg.ProjectID, cfg.RepoID)
	}

	if cfg.InitRemote {
		if err := s.initRemoteRepo(ctx, gitServerURL, gitRepo); err != nil {
			return rep, err
		}
	}

	remoteURL := fmt.Sprintf("%s/%s.git", gitServerURL, url.PathEscape(gitRepo))
	remoteRefs, err := s.lsRemote(ctx, remoteURL)
	if err != nil {
		return rep, fmt.Errorf("git ls-remote %s: %w", remoteURL, err)
	}
	if len(remoteRefs) > 0 {
		rep.Incremental = true
	}

	effectiveMode := syncMode
	if effectiveMode == SyncModeAuto {
		effectiveMode = SyncModeReachable
	}
	rep.SyncMode = effectiveMode

	effectiveTransport := transport
	if effectiveTransport == TransportAuto {
		if len(remoteRefs) > 0 && strings.TrimSpace(cfg.WorkDir) == "" {
			// Cold incremental/pre-seeded remote repo: use /has-objects pruning + /receive-pack-stream
			// so git-sync never downloads a multi-GB baseline repo before pushing new delta objects.
			effectiveTransport = TransportPackStream
		} else {
			effectiveTransport = TransportHTTPPush
		}
	}
	rep.Transport = effectiveTransport

	// Fast no-op path: every target ref already points to the exact target SHA-1 on git-server.
	allMatched := true
	for ref, wantOID := range targetRefs {
		if gotOID, ok := remoteRefs[ref]; !ok || gotOID != wantOID {
			allMatched = false
			break
		}
	}

	if !allMatched {
		var (
			workDir     string
			cleanupWork func()
		)
		if effectiveTransport == TransportHTTPPush {
			workDir, cleanupWork, err = s.prepareBareRepo(ctx, cfg.WorkDir, httpPostBuffer, packWorkers)
			if err != nil {
				return rep, err
			}
			defer cleanupWork()

			if len(remoteRefs) > 0 {
				if err := s.ensureRemoteObjectsLocal(ctx, workDir, remoteURL, remoteRefs); err != nil {
					return rep, err
				}
			}
		}

		// Build batch object-presence checker so incremental and pre-seeded repos
		// stop walking parents/trees/blobs of any object already present on git-server.
		var checker objectChecker
		switch {
		case effectiveTransport == TransportPackStream:
			// Always query /has-objects in pack-stream mode (even if remoteRefs is empty,
			// e.g. pre-seeded packfiles without refs yet).
			checker = &remoteObjectChecker{
				syncer:       s,
				gitServerURL: gitServerURL,
				gitRepo:      gitRepo,
			}
		case effectiveTransport == TransportHTTPPush && (len(remoteRefs) > 0 || strings.TrimSpace(cfg.WorkDir) != ""):
			localChk, chkErr := newLocalObjectChecker(ctx, s.gitBin, workDir)
			if chkErr != nil {
				return rep, chkErr
			}
			defer localChk.Close()
			checker = localChk
		default:
			checker = noopObjectChecker{}
		}

		flushFn := func(packStream io.Reader, objectCount int, rawBytes int64) error {
			if effectiveTransport == TransportPackStream {
				return s.streamPackToServer(ctx, gitServerURL, gitRepo, packStream, nil)
			}
			return s.indexPackLocal(ctx, workDir, packStream)
		}
		chunker := pack.NewChunker(chunkObjects, chunkBytes, packWorkers, flushFn)

		var counters syncCounters
		if effectiveMode == SyncModeAll {
			err = s.syncAllObjects(ctx, cfg.ProjectID, targetRefs, batchSize, checker, chunker, &counters)
		} else {
			err = s.syncReachableObjects(ctx, cfg.ProjectID, targetRefs, batchSize, checker, chunker, &counters)
		}
		if err != nil {
			return rep, err
		}
		if err := chunker.Flush(); err != nil {
			return rep, err
		}

		if counters.pruned > 0 {
			rep.Incremental = true
		}
		rep.CommitsSynced = counters.commits
		rep.TreesSynced = counters.trees
		rep.BlobsSynced = counters.blobs
		rep.ObjectsSynced = counters.commits + counters.trees + counters.blobs
		rep.BytesSynced = counters.bytes
		rep.PackFilesWritten = chunker.PacksWritten

		if effectiveTransport == TransportPackStream {
			if err := s.streamPackToServer(ctx, gitServerURL, gitRepo, bytes.NewReader(nil), targetRefs); err != nil {
				return rep, err
			}
		} else {
			if err := s.updateLocalRefs(ctx, workDir, targetRefs); err != nil {
				return rep, err
			}
			if err := s.pushLocalRefs(ctx, workDir, remoteURL, targetRefs, httpPostBuffer, cfg.PackWindow, packWorkers); err != nil {
				return rep, err
			}
		}
	}

	if cfg.Verify {
		verifications, sha1Parity, fsckOK, vErr := s.verifyRemoteRefs(ctx, gitServerURL, gitRepo, targetRefs)
		rep.VerifiedRefs = verifications
		rep.SHA1Parity = sha1Parity
		rep.FsckOK = fsckOK
		rep.SyncWallS = time.Since(start).Seconds()
		if rep.SyncWallS > 0 && rep.CommitsSynced > 0 {
			rep.SyncCommitsPerSec = float64(rep.CommitsSynced) / rep.SyncWallS
		}
		if vErr != nil {
			return rep, vErr
		}
		if !rep.SHA1Parity || !rep.FsckOK {
			return rep, fmt.Errorf("git-server verification failed (sha1_parity=%v fsck_ok=%v)", rep.SHA1Parity, rep.FsckOK)
		}
	} else {
		rep.SyncWallS = time.Since(start).Seconds()
		if rep.SyncWallS > 0 && rep.CommitsSynced > 0 {
			rep.SyncCommitsPerSec = float64(rep.CommitsSynced) / rep.SyncWallS
		}
	}

	return rep, nil
}

type syncCounters struct {
	commits int64
	trees   int64
	blobs   int64
	bytes   int64
	pruned  int64
}

func (c *syncCounters) record(objType gitobj.ObjectType, bodyLen int) {
	switch objType {
	case gitobj.OBJCommit:
		c.commits++
	case gitobj.OBJTree:
		c.trees++
	default:
		c.blobs++
	}
	c.bytes += int64(bodyLen)
}

func (s *Syncer) resolveTargetRefs(ctx context.Context, cfg Config) (map[string]gitobj.OID, error) {
	targets := make(map[string]gitobj.OID)

	for rawRef, rawSHA := range cfg.Refs {
		ref, err := NormalizeRef(rawRef)
		if err != nil {
			return nil, err
		}
		oid, err := gitobj.ParseOID(rawSHA)
		if err != nil {
			return nil, fmt.Errorf("parse ref %q commit %q: %w", rawRef, rawSHA, err)
		}
		if oid.IsZero() {
			return nil, fmt.Errorf("ref %q cannot point to all-zero commit", rawRef)
		}
		targets[ref] = oid
	}

	if len(cfg.Commits) > 0 {
		parsed := make([]gitobj.OID, 0, len(cfg.Commits))
		for _, raw := range cfg.Commits {
			for _, part := range strings.Split(raw, ",") {
				trimmed := strings.TrimSpace(part)
				if trimmed == "" {
					continue
				}
				oid, err := gitobj.ParseOID(trimmed)
				if err != nil {
					return nil, fmt.Errorf("parse --commit %q: %w", trimmed, err)
				}
				if oid.IsZero() {
					return nil, errors.New("--commit cannot be all-zero commit")
				}
				parsed = append(parsed, oid)
			}
		}
		if len(parsed) > 0 {
			branch := strings.TrimSpace(cfg.Branch)
			if len(parsed) == 1 && len(targets) == 0 {
				if branch == "" {
					branch = "main"
				}
				ref, err := NormalizeRef(branch)
				if err != nil {
					return nil, err
				}
				targets[ref] = parsed[0]
			} else {
				startIdx := 0
				if branch != "" {
					ref, err := NormalizeRef(branch)
					if err != nil {
						return nil, err
					}
					targets[ref] = parsed[0]
					startIdx = 1
				}
				for _, oid := range parsed[startIdx:] {
					targets["refs/jj/commits/"+oid.Hex()] = oid
				}
			}
		}
	}

	if len(targets) == 0 {
		discovered, err := s.store.DiscoverRefs(ctx, cfg.ProjectID, cfg.RepoID, cfg.Branch, cfg.AllBookmarks, cfg.SyncHeads)
		if err != nil {
			return nil, err
		}
		for ref, oid := range discovered {
			normRef, err := NormalizeRef(ref)
			if err != nil {
				return nil, err
			}
			targets[normRef] = oid
		}
	}

	return targets, nil
}

func (s *Syncer) syncReachableObjects(
	ctx context.Context,
	projectID string,
	targetRefs map[string]gitobj.OID,
	batchSize int,
	checker objectChecker,
	chunker *pack.Chunker,
	counters *syncCounters,
) error {
	emitted := make(map[gitobj.OID]struct{})
	seenCommits := make(map[gitobj.OID]struct{})
	seenTrees := make(map[gitobj.OID]struct{})
	seenBlobs := make(map[gitobj.OID]struct{})

	commitQueue := make([]gitobj.OID, 0, len(targetRefs))
	for _, oid := range targetRefs {
		if _, ok := seenCommits[oid]; !ok {
			seenCommits[oid] = struct{}{}
			commitQueue = append(commitQueue, oid)
		}
	}
	treeQueue := make([]gitobj.OID, 0, 1024)
	blobQueue := make([]gitobj.OID, 0, 4096)

	// 1. BFS commits, pruning any commit already present on the destination repo.
	for len(commitQueue) > 0 {
		n := min(len(commitQueue), batchSize)
		batch := commitQueue[:n]
		commitQueue = commitQueue[n:]

		missing, err := checker.FilterMissing(ctx, batch)
		if err != nil {
			return fmt.Errorf("check existing commits: %w", err)
		}
		counters.pruned += int64(len(batch) - len(missing))
		if len(missing) == 0 {
			continue
		}

		objs, err := s.store.GetObjectsBatch(ctx, projectID, missing)
		if err != nil {
			return fmt.Errorf("fetch commits batch: %w", err)
		}
		found := make(map[gitobj.OID]store.RawObject, len(objs))
		for _, o := range objs {
			found[o.OID] = o
		}
		for _, want := range missing {
			obj, ok := found[want]
			if !ok {
				return fmt.Errorf("reachable commit %s missing from cc_objects (project=%q)", want.Hex(), projectID)
			}
			if obj.Type != gitobj.OBJCommit {
				return fmt.Errorf("expected commit for %s, got %s", want.Hex(), obj.Type.String())
			}
			refs, parseErr := gitobj.ParseCommitRefs(obj.Body)
			if parseErr != nil {
				return fmt.Errorf("parse commit %s: %w", want.Hex(), parseErr)
			}
			if _, ok := emitted[obj.OID]; !ok {
				emitted[obj.OID] = struct{}{}
				counters.record(obj.Type, len(obj.Body))
				if err := chunker.Add(obj.Type, obj.Body); err != nil {
					return err
				}
			}
			if _, ok := seenTrees[refs.Tree]; !ok {
				seenTrees[refs.Tree] = struct{}{}
				treeQueue = append(treeQueue, refs.Tree)
			}
			for _, jjTree := range refs.JJTrees {
				if _, ok := seenTrees[jjTree]; !ok {
					seenTrees[jjTree] = struct{}{}
					treeQueue = append(treeQueue, jjTree)
				}
			}
			for _, parent := range refs.Parents {
				if _, ok := seenCommits[parent]; !ok {
					seenCommits[parent] = struct{}{}
					commitQueue = append(commitQueue, parent)
				}
			}
		}
	}

	// 2. BFS trees, pruning any unmodified subtree already present on the destination repo.
	for len(treeQueue) > 0 {
		n := min(len(treeQueue), batchSize)
		batch := treeQueue[:n]
		treeQueue = treeQueue[n:]

		missing, err := checker.FilterMissing(ctx, batch)
		if err != nil {
			return fmt.Errorf("check existing trees: %w", err)
		}
		counters.pruned += int64(len(batch) - len(missing))
		if len(missing) == 0 {
			continue
		}

		objs, err := s.store.GetObjectsBatch(ctx, projectID, missing)
		if err != nil {
			return fmt.Errorf("fetch trees batch: %w", err)
		}
		found := make(map[gitobj.OID]store.RawObject, len(objs))
		for _, o := range objs {
			found[o.OID] = o
		}
		for _, want := range missing {
			obj, ok := found[want]
			if !ok {
				if want == gitobj.EmptyTreeOID {
					// Canonical Git empty tree has deterministic 0-byte body.
					obj = store.RawObject{
						OID:    gitobj.EmptyTreeOID,
						Type:   gitobj.OBJTree,
						CCKind: "tree",
						Body:   []byte{},
					}
				} else {
					return fmt.Errorf("reachable tree %s missing from cc_objects (project=%q)", want.Hex(), projectID)
				}
			}
			if obj.Type != gitobj.OBJTree {
				return fmt.Errorf("expected tree for %s, got %s", want.Hex(), obj.Type.String())
			}
			subTrees, subBlobs, parseErr := gitobj.ParseTreeEntries(obj.Body)
			if parseErr != nil {
				return fmt.Errorf("parse tree %s: %w", want.Hex(), parseErr)
			}
			if _, ok := emitted[obj.OID]; !ok {
				emitted[obj.OID] = struct{}{}
				counters.record(obj.Type, len(obj.Body))
				if err := chunker.Add(obj.Type, obj.Body); err != nil {
					return err
				}
			}
			for _, st := range subTrees {
				if _, ok := seenTrees[st]; !ok {
					seenTrees[st] = struct{}{}
					treeQueue = append(treeQueue, st)
				}
			}
			for _, sb := range subBlobs {
				if _, ok := seenBlobs[sb]; !ok {
					seenBlobs[sb] = struct{}{}
					blobQueue = append(blobQueue, sb)
				}
			}
		}
	}

	// 3. Fetch missing blobs/symlinks (inline PG + parallel MinIO S3) and stream to pack chunker.
	for len(blobQueue) > 0 {
		n := min(len(blobQueue), batchSize)
		batch := blobQueue[:n]
		blobQueue = blobQueue[n:]

		missing, err := checker.FilterMissing(ctx, batch)
		if err != nil {
			return fmt.Errorf("check existing blobs: %w", err)
		}
		counters.pruned += int64(len(batch) - len(missing))
		if len(missing) == 0 {
			continue
		}

		objs, err := s.store.GetObjectsBatch(ctx, projectID, missing)
		if err != nil {
			return fmt.Errorf("fetch blobs batch: %w", err)
		}
		found := make(map[gitobj.OID]store.RawObject, len(objs))
		for _, o := range objs {
			found[o.OID] = o
		}
		for _, want := range missing {
			obj, ok := found[want]
			if !ok {
				if want == gitobj.EmptyBlobOID {
					obj = store.RawObject{
						OID:    gitobj.EmptyBlobOID,
						Type:   gitobj.OBJBlob,
						CCKind: "blob",
						Body:   []byte{},
					}
				} else {
					return fmt.Errorf("reachable blob/symlink %s missing from cc_objects (project=%q)", want.Hex(), projectID)
				}
			}
			if obj.Type != gitobj.OBJBlob {
				return fmt.Errorf("expected blob for %s, got %s", want.Hex(), obj.Type.String())
			}
			if _, ok := emitted[obj.OID]; !ok {
				emitted[obj.OID] = struct{}{}
				counters.record(obj.Type, len(obj.Body))
				if err := chunker.Add(obj.Type, obj.Body); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func (s *Syncer) syncAllObjects(
	ctx context.Context,
	projectID string,
	targetRefs map[string]gitobj.OID,
	batchSize int,
	checker objectChecker,
	chunker *pack.Chunker,
	counters *syncCounters,
) error {
	emitted := make(map[gitobj.OID]struct{})
	needEmptyTree := false
	hasEmptyTree := false

	err := s.store.StreamAllObjects(ctx, projectID, batchSize, func(batch []store.RawObject) error {
		oids := make([]gitobj.OID, len(batch))
		for i := range batch {
			oids[i] = batch[i].OID
		}
		missing, chkErr := checker.FilterMissing(ctx, oids)
		if chkErr != nil {
			return chkErr
		}
		counters.pruned += int64(len(oids) - len(missing))
		missingSet := make(map[gitobj.OID]struct{}, len(missing))
		for _, m := range missing {
			missingSet[m] = struct{}{}
		}
		for _, obj := range batch {
			if obj.OID == gitobj.EmptyTreeOID {
				hasEmptyTree = true
			}
			if _, ok := missingSet[obj.OID]; !ok {
				continue
			}
			if obj.Type == gitobj.OBJCommit {
				if refs, parseErr := gitobj.ParseCommitRefs(obj.Body); parseErr == nil && refs.Tree == gitobj.EmptyTreeOID {
					needEmptyTree = true
				}
			}
			if _, dup := emitted[obj.OID]; dup {
				continue
			}
			emitted[obj.OID] = struct{}{}
			counters.record(obj.Type, len(obj.Body))
			if err := chunker.Add(obj.Type, obj.Body); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if needEmptyTree && !hasEmptyTree {
		missing, chkErr := checker.FilterMissing(ctx, []gitobj.OID{gitobj.EmptyTreeOID})
		if chkErr != nil {
			return chkErr
		}
		if len(missing) > 0 {
			counters.record(gitobj.OBJTree, 0)
			if err := chunker.Add(gitobj.OBJTree, []byte{}); err != nil {
				return err
			}
		}
	}
	// Ensure all target commits were seen or already existed.
	targetOIDs := make([]gitobj.OID, 0, len(targetRefs))
	for _, oid := range targetRefs {
		if _, ok := emitted[oid]; !ok {
			targetOIDs = append(targetOIDs, oid)
		}
	}
	if len(targetOIDs) > 0 {
		missing, chkErr := checker.FilterMissing(ctx, targetOIDs)
		if chkErr != nil {
			return chkErr
		}
		if len(missing) > 0 {
			return fmt.Errorf("target commit %s not found in cc_objects (project=%q)", missing[0].Hex(), projectID)
		}
	}
	return nil
}

func (s *Syncer) initRemoteRepo(ctx context.Context, gitServerURL, gitRepo string) error {
	endpoint := fmt.Sprintf("%s/admin/repos/%s/init", gitServerURL, url.PathEscape(gitRepo))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST %s returned %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *Syncer) lsRemote(ctx context.Context, remoteURL string) (map[string]gitobj.OID, error) {
	out, err := s.runGit(ctx, "", "ls-remote", "--refs", remoteURL)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	refs := make(map[string]gitobj.OID)
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		oid, parseErr := gitobj.ParseOID(fields[0])
		if parseErr != nil {
			continue
		}
		refs[fields[1]] = oid
	}
	return refs, sc.Err()
}

func (s *Syncer) prepareBareRepo(ctx context.Context, configuredWorkDir string, httpPostBuffer int64, packWorkers int) (string, func(), error) {
	cleanup := func() {}
	workDir := strings.TrimSpace(configuredWorkDir)
	if workDir == "" {
		tmp, err := os.MkdirTemp("", "git-sync-*")
		if err != nil {
			return "", cleanup, fmt.Errorf("create temp bare repo: %w", err)
		}
		workDir = tmp
		cleanup = func() { _ = os.RemoveAll(tmp) }
	} else {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return "", cleanup, fmt.Errorf("mkdir work-dir %q: %w", workDir, err)
		}
	}

	if _, err := os.Stat(filepath.Join(workDir, "HEAD")); err != nil {
		if out, initErr := s.runGit(ctx, "", "init", "--bare", workDir); initErr != nil {
			cleanup()
			return "", func() {}, fmt.Errorf("git init --bare %s: %w: %s", workDir, initErr, strings.TrimSpace(string(out)))
		}
	}

	configs := [][2]string{
		{"http.postBuffer", strconv.FormatInt(httpPostBuffer, 10)},
		{"pack.threads", strconv.Itoa(max(packWorkers, 1))},
		{"pack.windowMemory", "256m"},
		{"core.compression", "1"},
		{"gc.auto", "0"},
		{"core.logAllRefUpdates", "false"},
	}
	for _, kv := range configs {
		if out, err := s.runGit(ctx, workDir, "config", kv[0], kv[1]); err != nil {
			cleanup()
			return "", func() {}, fmt.Errorf("git config %s: %w: %s", kv[0], err, strings.TrimSpace(string(out)))
		}
	}
	return workDir, cleanup, nil
}

func (s *Syncer) ensureRemoteObjectsLocal(ctx context.Context, workDir, remoteURL string, remoteRefs map[string]gitobj.OID) error {
	// Check if local workDir already contains all remote ref commits (warm cache).
	chk, err := newLocalObjectChecker(ctx, s.gitBin, workDir)
	if err != nil {
		return err
	}
	remoteOIDs := make([]gitobj.OID, 0, len(remoteRefs))
	for _, oid := range remoteRefs {
		remoteOIDs = append(remoteOIDs, oid)
	}
	missing, chkErr := chk.FilterMissing(ctx, remoteOIDs)
	chk.Close()
	if chkErr != nil {
		return chkErr
	}
	if len(missing) == 0 {
		return nil
	}
	out, err := s.runGit(ctx, workDir, "fetch", "--no-tags", "--quiet", remoteURL, "+refs/*:refs/remotes/origin/*")
	if err != nil {
		return fmt.Errorf("git fetch remote objects from %s: %w: %s", remoteURL, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (s *Syncer) indexPackLocal(ctx context.Context, workDir string, packStream io.Reader) error {
	cmd := exec.CommandContext(ctx, s.gitBin, "--git-dir", workDir, "index-pack", "--stdin")
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	cmd.Stdin = packStream
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("git index-pack --stdin: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func (s *Syncer) updateLocalRefs(ctx context.Context, workDir string, targetRefs map[string]gitobj.OID) error {
	var stdin bytes.Buffer
	stdin.WriteString("start\n")
	keys := make([]string, 0, len(targetRefs))
	for k := range targetRefs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, ref := range keys {
		fmt.Fprintf(&stdin, "update %s %s\n", ref, targetRefs[ref].Hex())
	}
	stdin.WriteString("prepare\ncommit\n")

	cmd := exec.CommandContext(ctx, s.gitBin, "--git-dir", workDir, "update-ref", "--stdin")
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	cmd.Stdin = &stdin
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("git update-ref --stdin: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func (s *Syncer) pushLocalRefs(ctx context.Context, workDir, remoteURL string, targetRefs map[string]gitobj.OID, httpPostBuffer int64, packWindow, packWorkers int) error {
	keys := make([]string, 0, len(targetRefs))
	for k := range targetRefs {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	args := []string{
		"-c", fmt.Sprintf("http.postBuffer=%d", httpPostBuffer),
		"-c", fmt.Sprintf("pack.threads=%d", max(packWorkers, 1)),
		"-c", "pack.windowMemory=256m",
		"-c", "core.compression=1",
	}
	if packWindow >= 0 {
		args = append(args, "-c", fmt.Sprintf("pack.window=%d", packWindow))
	}
	args = append(args, "push", "--force", "--no-progress", remoteURL)
	for _, ref := range keys {
		args = append(args, ref+":"+ref)
	}

	out, err := s.runGit(ctx, workDir, args...)
	if err != nil {
		return fmt.Errorf("git push --force %s: %w: %s", remoteURL, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (s *Syncer) streamPackToServer(ctx context.Context, gitServerURL, gitRepo string, packStream io.Reader, refUpdates map[string]gitobj.OID) error {
	endpoint := fmt.Sprintf("%s/admin/repos/%s/receive-pack-stream", gitServerURL, url.PathEscape(gitRepo))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, packStream)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-git-packfile")
	if len(refUpdates) > 0 {
		refMap := make(map[string]string, len(refUpdates))
		for k, v := range refUpdates {
			refMap[k] = v.Hex()
		}
		hdrBytes, err := json.Marshal(refMap)
		if err != nil {
			return err
		}
		req.Header.Set("X-Git-Ref-Updates", string(hdrBytes))
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("POST %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var sr serverReceivePackResponse
	_ = json.Unmarshal(body, &sr)
	if resp.StatusCode != http.StatusOK || !sr.OK {
		return fmt.Errorf("POST %s failed (%d): %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *Syncer) verifyOneRef(ctx context.Context, gitServerURL, gitRepo, ref, wantSHA string, skipFsckAndCount bool) (serverVerifyResponse, error) {
	q := url.Values{}
	q.Set("ref", ref)
	q.Set("expected_sha", wantSHA)
	if skipFsckAndCount {
		q.Set("skip_fsck", "1")
		q.Set("skip_count", "1")
	}
	endpoint := fmt.Sprintf("%s/admin/repos/%s/verify?%s", gitServerURL, url.PathEscape(gitRepo), q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return serverVerifyResponse{}, err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return serverVerifyResponse{}, fmt.Errorf("GET %s: %w", endpoint, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()

	var sv serverVerifyResponse
	if err := json.Unmarshal(body, &sv); err != nil {
		return serverVerifyResponse{}, fmt.Errorf("decode verify response (%d): %w: %s", resp.StatusCode, err, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode != http.StatusOK {
		detail := strings.TrimSpace(sv.Error)
		if detail == "" {
			detail = strings.TrimSpace(string(body))
		}
		return sv, fmt.Errorf("verify %s returned HTTP %d: %s", ref, resp.StatusCode, detail)
	}
	return sv, nil
}

func (s *Syncer) verifyRemoteRefs(ctx context.Context, gitServerURL, gitRepo string, targetRefs map[string]gitobj.OID) ([]RefVerification, bool, bool, error) {
	keys := make([]string, 0, len(targetRefs))
	for k := range targetRefs {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	if len(keys) == 0 {
		return []RefVerification{}, false, false, nil
	}

	verifications := make([]RefVerification, len(keys))
	repoFsckOK := false
	nextIdx := 0

	// Run full verify (rev-parse + rev-list --parents + rev-list --count + repo-wide git fsck)
	// synchronously for small batches (<=4), and at least until one ref passes real repo-wide
	// git fsck on larger multi-ref waves (>4).
	for nextIdx < len(keys) {
		ref := keys[nextIdx]
		wantSHA := targetRefs[ref].Hex()
		sv, err := s.verifyOneRef(ctx, gitServerURL, gitRepo, ref, wantSHA, false)
		if err != nil {
			return verifications[:nextIdx], false, false, err
		}
		fsckOK := sv.FsckOK && !sv.FsckSkipped
		if fsckOK {
			repoFsckOK = true
		}
		verifications[nextIdx] = RefVerification{
			Ref:          ref,
			ExpectedSHA1: wantSHA,
			ActualSHA1:   sv.SHA1,
			SHA1Match:    sv.SHA1Match,
			FsckOK:       fsckOK,
			CommitCount:  sv.CommitCount,
			ParentCount:  sv.ParentCount,
			Parents:      sv.Parents,
			Error:        sv.Error,
		}
		nextIdx++
		if len(keys) > 4 && repoFsckOK {
			break
		}
	}

	// For remaining refs in a large wave (>4) AFTER full repo-wide fsck already passed,
	// verify 1:1 SHA-1 parity + parent OIDs concurrently with skip_fsck=1&skip_count=1
	// (avoiding N * 14.5s redundant 1.5M-commit rev-list --count walks).
	if nextIdx < len(keys) {
		remaining := len(keys) - nextIdx
		workers := min(8, remaining)
		jobs := make(chan int, remaining)
		for i := nextIdx; i < len(keys); i++ {
			jobs <- i
		}
		close(jobs)

		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		verifyCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range jobs {
					if verifyCtx.Err() != nil {
						return
					}
					ref := keys[idx]
					wantSHA := targetRefs[ref].Hex()
					sv, err := s.verifyOneRef(verifyCtx, gitServerURL, gitRepo, ref, wantSHA, true)
					if err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
							cancel()
						}
						errMu.Unlock()
						return
					}
					hasErr := strings.TrimSpace(sv.Error) != ""
					verifications[idx] = RefVerification{
						Ref:          ref,
						ExpectedSHA1: wantSHA,
						ActualSHA1:   sv.SHA1,
						SHA1Match:    sv.SHA1Match && !hasErr,
						FsckOK:       repoFsckOK && !hasErr,
						CommitCount:  sv.CommitCount,
						ParentCount:  sv.ParentCount,
						Parents:      sv.Parents,
						Error:        sv.Error,
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return verifications, false, false, firstErr
		}
	}

	allSHA1Match := true
	allFsckOK := true
	var refErrors []string
	for _, rv := range verifications {
		if !rv.SHA1Match {
			allSHA1Match = false
		}
		if !rv.FsckOK {
			allFsckOK = false
		}
		if strings.TrimSpace(rv.Error) != "" {
			allSHA1Match = false
			allFsckOK = false
			refErrors = append(refErrors, fmt.Sprintf("%s: %s", rv.Ref, strings.TrimSpace(rv.Error)))
		}
	}
	if len(refErrors) > 0 {
		return verifications, allSHA1Match, allFsckOK, fmt.Errorf("git-server verify reported ref error(s): %s", strings.Join(refErrors, "; "))
	}
	return verifications, allSHA1Match, allFsckOK, nil
}

func (s *Syncer) runGit(ctx context.Context, gitDir string, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(args)+2)
	if gitDir != "" {
		fullArgs = append(fullArgs, "--git-dir", gitDir)
	}
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, s.gitBin, fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	return cmd.CombinedOutput()
}

type objectChecker interface {
	FilterMissing(ctx context.Context, oids []gitobj.OID) ([]gitobj.OID, error)
}

type noopObjectChecker struct{}

func (noopObjectChecker) FilterMissing(_ context.Context, oids []gitobj.OID) ([]gitobj.OID, error) {
	return oids, nil
}

// localObjectChecker keeps one persistent `git cat-file --batch-check` process open
// so checking hundreds of thousands of OIDs has zero fork overhead.
type localObjectChecker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr bytes.Buffer
}

func newLocalObjectChecker(ctx context.Context, gitBin, gitDir string) (*localObjectChecker, error) {
	cmd := exec.CommandContext(ctx, gitBin, "--git-dir", gitDir, "cat-file", "--batch-check=%(objectname) %(objecttype)")
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	chk := &localObjectChecker{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 64*1024),
	}
	cmd.Stderr = &chk.stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start git cat-file --batch-check: %w", err)
	}
	return chk, nil
}

func (c *localObjectChecker) FilterMissing(_ context.Context, oids []gitobj.OID) ([]gitobj.OID, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	buf.Grow(len(oids) * 41)
	for _, oid := range oids {
		buf.WriteString(oid.Hex())
		buf.WriteByte('\n')
	}
	if _, err := c.stdin.Write(buf.Bytes()); err != nil {
		return nil, fmt.Errorf("write cat-file batch-check: %w", err)
	}
	missing := make([]gitobj.OID, 0, len(oids))
	for _, oid := range oids {
		line, err := c.stdout.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("read cat-file batch-check: %w (stderr=%s)", err, strings.TrimSpace(c.stderr.String()))
		}
		if strings.HasSuffix(strings.TrimSpace(line), " missing") {
			missing = append(missing, oid)
		}
	}
	return missing, nil
}

func (c *localObjectChecker) Close() {
	if c.stdin != nil {
		_ = c.stdin.Close()
	}
	if c.cmd != nil {
		_ = c.cmd.Wait()
	}
}

type remoteObjectChecker struct {
	syncer       *Syncer
	gitServerURL string
	gitRepo      string
}

func (r *remoteObjectChecker) FilterMissing(ctx context.Context, oids []gitobj.OID) ([]gitobj.OID, error) {
	if len(oids) == 0 {
		return nil, nil
	}
	var body bytes.Buffer
	body.Grow(len(oids) * 41)
	for _, oid := range oids {
		body.WriteString(oid.Hex())
		body.WriteByte('\n')
	}
	endpoint := fmt.Sprintf("%s/admin/repos/%s/has-objects", r.gitServerURL, url.PathEscape(r.gitRepo))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	resp, err := r.syncer.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("POST %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	var hr serverHasObjectsResponse
	if err := json.Unmarshal(respBytes, &hr); err != nil {
		return nil, fmt.Errorf("decode has-objects (%d): %w", resp.StatusCode, err)
	}
	if resp.StatusCode != http.StatusOK || !hr.OK {
		return nil, fmt.Errorf("has-objects failed (%d): %s", resp.StatusCode, hr.Error)
	}
	missing := make([]gitobj.OID, 0, len(hr.Missing))
	for _, hexOID := range hr.Missing {
		oid, parseErr := gitobj.ParseOID(hexOID)
		if parseErr != nil {
			return nil, parseErr
		}
		missing = append(missing, oid)
	}
	return missing, nil
}
