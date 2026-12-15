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

// Command seed_linux_vfs seeds a Linux commit, the tree chain along a target
// blob path, and every direct file blob and symlink referenced by those trees
// into jj-server so Workspaces/ReadTree succeeds for jj-vfs and jj clients.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

const (
	defaultProject      = "linux-vfs-gate"
	defaultRepo         = "linux-kernel"
	defaultCommit       = "fe6ff8d5d675c01793b9f051d16055dd4aa75244"
	defaultBlobPath     = "drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h"
	defaultDemoProject  = "demo-workload"
	defaultDemoRepo     = "demo-workload"
	defaultChunkBytes   = 1 << 20  // 1 MiB
	defaultBatchItems   = 256      // well below jj-server's 1024 cap
	defaultBatchBytes   = 16 << 20 // 16 MiB
	maxServerChunkBytes = 1 << 20  // WriteFileChunk enforces <= 1 MiB
	maxGRPCMsgBytes     = 64 << 20
)

type config struct {
	serverAddr     string
	adminAddr      string
	token          string
	tokenFile      string
	gitDir         string
	project        string
	repo           string
	commit         string
	blobPath       string
	demoProject    string
	demoRepo       string
	seedDemoBase   bool
	chunkThreshold int64
	batchSize      int
	maxBatchBytes  int64
	verifyReadTree bool
	dryRun         bool
}

type lsTreeEntry struct {
	mode string
	kind string
	oid  string
	name string
}

type treeNode struct {
	relPath string
	oid     string
	raw     []byte
	entries []lsTreeEntry
}

type blobObject struct {
	oid  string
	path string
	data []byte
}

type symlinkObject struct {
	oid    string
	path   string
	target string
}

type seedPlan struct {
	commitOID      string
	rawCommit      []byte
	targetBlobOID  string
	targetBlobSize int64
	treesBottomUp  []treeNode
	chunkedBlobs   []blobObject
	inlineBlobs    []blobObject
	symlinks       []symlinkObject
}

type seedSummary struct {
	Project        string   `json:"project"`
	Repo           string   `json:"repo"`
	CommitOID      string   `json:"commit_oid"`
	RootTreeOID    string   `json:"root_tree_oid"`
	BlobPath       string   `json:"blob_path"`
	TargetBlobOID  string   `json:"target_blob_oid"`
	TargetBlobSize int64    `json:"target_blob_size"`
	TreeCount      int      `json:"tree_count"`
	ChunkedBlobs   int      `json:"chunked_blobs"`
	InlineBlobs    int      `json:"inline_blobs"`
	Symlinks       int      `json:"symlinks"`
	VerifiedTrees  int      `json:"verified_trees"`
	DemoBaseCommit string   `json:"demo_base_commit,omitempty"`
	TreeOIDs       []string `json:"tree_oids"`
	DryRun         bool     `json:"dry_run"`
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	cfg, err := parseFlags(os.Args[1:], os.Getenv)
	if err != nil {
		log.Fatalf("%v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	sum, err := run(ctx, cfg)
	if err != nil {
		log.Fatalf("%v", err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(sum); err != nil {
		log.Fatalf("encoding summary: %v", err)
	}
}

func parseFlags(args []string, getenv func(string) string) (config, error) {
	cfg := config{
		serverAddr:     "127.0.0.1:50051",
		adminAddr:      "127.0.0.1:50052",
		project:        defaultProject,
		repo:           defaultRepo,
		commit:         defaultCommit,
		blobPath:       defaultBlobPath,
		demoProject:    defaultDemoProject,
		demoRepo:       defaultDemoRepo,
		chunkThreshold: defaultChunkBytes,
		batchSize:      defaultBatchItems,
		maxBatchBytes:  defaultBatchBytes,
		verifyReadTree: true,
	}
	fs := flag.NewFlagSet("seed_linux_vfs", flag.ContinueOnError)
	fs.StringVar(&cfg.serverAddr, "server", cfg.serverAddr, "jj-server gRPC address")
	fs.StringVar(&cfg.adminAddr, "admin", cfg.adminAddr, "jj-server admin gRPC address")
	fs.StringVar(&cfg.token, "token", "", "bearer JWT token (falls back to --token-file or JJ_SERVER_TOKEN)")
	fs.StringVar(&cfg.tokenFile, "token-file", "", "path to bearer JWT token file")
	fs.StringVar(&cfg.gitDir, "git-dir", "", "path to bare or worktree linux.git repository")
	fs.StringVar(&cfg.project, "project", cfg.project, "target jj-server project ID")
	fs.StringVar(&cfg.repo, "repo", cfg.repo, "target jj-server repository ID")
	fs.StringVar(&cfg.commit, "commit", cfg.commit, "Linux commit OID or ref to seed")
	fs.StringVar(&cfg.blobPath, "blob-path", cfg.blobPath, "target repository-relative blob path whose tree chain is seeded")
	fs.StringVar(&cfg.demoProject, "demo-project", cfg.demoProject, "demo project ID to register and ensure")
	fs.StringVar(&cfg.demoRepo, "demo-repo", cfg.demoRepo, "demo repository ID to ensure")
	fs.BoolVar(&cfg.seedDemoBase, "seed-demo-base", cfg.seedDemoBase, "also seed a minimal base commit in demo-project/demo-repo")
	fs.Int64Var(&cfg.chunkThreshold, "chunk-threshold", cfg.chunkThreshold, "blob byte threshold above which chunked upload is used")
	fs.IntVar(&cfg.batchSize, "batch-size", cfg.batchSize, "maximum items per StoreExt.BatchWrite RPC (1..1024)")
	fs.Int64Var(&cfg.maxBatchBytes, "max-batch-bytes", cfg.maxBatchBytes, "maximum inline payload bytes per BatchWrite RPC")
	fs.BoolVar(&cfg.verifyReadTree, "verify-read-tree", cfg.verifyReadTree, "verify Workspaces/ReadTree across all seeded trees")
	fs.BoolVar(&cfg.dryRun, "dry-run", cfg.dryRun, "enumerate objects locally without contacting jj-server")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}

	if cfg.token == "" && cfg.tokenFile != "" {
		raw, err := os.ReadFile(cfg.tokenFile)
		if err != nil {
			return cfg, fmt.Errorf("reading --token-file %q: %w", cfg.tokenFile, err)
		}
		cfg.token = strings.TrimSpace(string(raw))
	}
	if cfg.token == "" && getenv != nil {
		cfg.token = strings.TrimSpace(getenv("JJ_SERVER_TOKEN"))
	}
	if strings.TrimSpace(cfg.gitDir) == "" {
		return cfg, errors.New("--git-dir is required")
	}
	if !cfg.dryRun && strings.TrimSpace(cfg.token) == "" {
		return cfg, errors.New("--token (or --token-file / JJ_SERVER_TOKEN) is required unless --dry-run is set")
	}
	if strings.TrimSpace(cfg.project) == "" || strings.TrimSpace(cfg.repo) == "" {
		return cfg, errors.New("--project and --repo must not be empty")
	}
	if strings.TrimSpace(cfg.commit) == "" || strings.Trim(strings.TrimSpace(cfg.blobPath), "/") == "" {
		return cfg, errors.New("--commit and --blob-path must not be empty")
	}
	if cfg.batchSize < 1 || cfg.batchSize > 1024 {
		return cfg, fmt.Errorf("--batch-size must be in [1, 1024], got %d", cfg.batchSize)
	}
	if cfg.chunkThreshold < 1 {
		return cfg, fmt.Errorf("--chunk-threshold must be >= 1, got %d", cfg.chunkThreshold)
	}
	if cfg.maxBatchBytes < 64<<10 {
		return cfg, fmt.Errorf("--max-batch-bytes must be >= 65536, got %d", cfg.maxBatchBytes)
	}
	return cfg, nil
}

func run(ctx context.Context, cfg config) (seedSummary, error) {
	gitDir, err := resolveGitDir(cfg.gitDir)
	if err != nil {
		return seedSummary{}, err
	}
	plan, err := buildSeedPlan(ctx, gitDir, cfg.commit, cfg.blobPath, cfg.chunkThreshold)
	if err != nil {
		return seedSummary{}, err
	}
	rootTree := plan.treesBottomUp[len(plan.treesBottomUp)-1].oid
	treeOIDs := make([]string, 0, len(plan.treesBottomUp))
	for _, tn := range plan.treesBottomUp {
		treeOIDs = append(treeOIDs, tn.oid)
	}
	sum := seedSummary{
		Project:        cfg.project,
		Repo:           cfg.repo,
		CommitOID:      plan.commitOID,
		RootTreeOID:    rootTree,
		BlobPath:       strings.Trim(cfg.blobPath, "/"),
		TargetBlobOID:  plan.targetBlobOID,
		TargetBlobSize: plan.targetBlobSize,
		TreeCount:      len(plan.treesBottomUp),
		ChunkedBlobs:   len(plan.chunkedBlobs),
		InlineBlobs:    len(plan.inlineBlobs),
		Symlinks:       len(plan.symlinks),
		TreeOIDs:       treeOIDs,
		DryRun:         cfg.dryRun,
	}
	if cfg.dryRun {
		return sum, nil
	}

	admConn, err := grpc.NewClient(cfg.adminAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return sum, fmt.Errorf("dial admin %s: %w", cfg.adminAddr, err)
	}
	defer admConn.Close()

	srvConn, err := grpc.NewClient(cfg.serverAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxGRPCMsgBytes), grpc.MaxCallSendMsgSize(maxGRPCMsgBytes)),
	)
	if err != nil {
		return sum, fmt.Errorf("dial server %s: %w", cfg.serverAddr, err)
	}
	defer srvConn.Close()

	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+cfg.token))
	adm := jjserverv1.NewAdminClient(admConn)
	ext := jjserverv1.NewStoreExtClient(srvConn)
	ws := jjserverv1.NewWorkspacesClient(srvConn)

	demoBase, err := seedPlanToClients(authCtx, cfg, plan, adm, ext, ws)
	if err != nil {
		return sum, err
	}
	sum.DemoBaseCommit = demoBase
	if cfg.verifyReadTree {
		sum.VerifiedTrees = len(plan.treesBottomUp)
	}
	return sum, nil
}

func seedPlanToClients(
	authCtx context.Context,
	cfg config,
	plan *seedPlan,
	adm jjserverv1.AdminClient,
	ext jjserverv1.StoreExtClient,
	ws jjserverv1.WorkspacesClient,
) (string, error) {
	if err := ensureProjectsAndRepos(authCtx, cfg, adm, ext); err != nil {
		return "", err
	}

	var demoBaseCommit string
	if cfg.seedDemoBase && strings.TrimSpace(cfg.demoProject) != "" && strings.TrimSpace(cfg.demoRepo) != "" {
		cid, err := seedDemoWorkloadBase(authCtx, ext, cfg.demoProject, cfg.demoRepo)
		if err != nil {
			return "", err
		}
		demoBaseCommit = cid
	}

	// Upload >chunkThreshold blobs via InitiateChunkedFileWrite -> WriteFileChunk -> FinalizeChunkedFileWrite.
	for _, cb := range plan.chunkedBlobs {
		if err := uploadChunkedBlob(authCtx, ext, cfg.project, cfg.repo, cb); err != nil {
			return demoBaseCommit, err
		}
	}

	// Upload all <=chunkThreshold direct blobs and symlinks via bounded BatchWrite calls.
	var objItems []*jjserverv1.BatchWriteItem
	var batchBytes int64
	flushObjects := func() error {
		if len(objItems) == 0 {
			return nil
		}
		if _, err := ext.BatchWrite(authCtx, &jjserverv1.BatchWriteRequest{
			ProjectId: cfg.project,
			RepoId:    cfg.repo,
			Items:     objItems,
		}); err != nil {
			return fmt.Errorf("BatchWrite blobs/symlinks (%d items, %d bytes): %w", len(objItems), batchBytes, err)
		}
		objItems = objItems[:0]
		batchBytes = 0
		return nil
	}

	for _, b := range plan.inlineBlobs {
		sz := int64(len(b.data))
		if len(objItems) >= cfg.batchSize || (len(objItems) > 0 && batchBytes+sz > cfg.maxBatchBytes) {
			if err := flushObjects(); err != nil {
				return demoBaseCommit, err
			}
		}
		oidBytes, err := decodeHexOID(b.oid)
		if err != nil {
			return demoBaseCommit, err
		}
		objItems = append(objItems, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_File{
				File: &jjserverv1.BatchWriteFileItem{
					Content:    &jjserverv1.BatchWriteFileItem_RawContent{RawContent: b.data},
					ExpectedId: oidBytes,
				},
			},
		})
		batchBytes += sz
	}

	for _, s := range plan.symlinks {
		sz := int64(len(s.target))
		if len(objItems) >= cfg.batchSize || (len(objItems) > 0 && batchBytes+sz > cfg.maxBatchBytes) {
			if err := flushObjects(); err != nil {
				return demoBaseCommit, err
			}
		}
		oidBytes, err := decodeHexOID(s.oid)
		if err != nil {
			return demoBaseCommit, err
		}
		objItems = append(objItems, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_Symlink{
				Symlink: &jjserverv1.BatchWriteSymlinkItem{
					Target:     s.target,
					ExpectedId: oidBytes,
				},
			},
		})
		batchBytes += sz
	}
	if err := flushObjects(); err != nil {
		return demoBaseCommit, err
	}

	// Upload all trees along the path bottom-up, followed by the commit object.
	var metaItems []*jjserverv1.BatchWriteItem
	for _, tn := range plan.treesBottomUp {
		tidBytes, err := decodeHexOID(tn.oid)
		if err != nil {
			return demoBaseCommit, err
		}
		rawTree := tn.raw
		if rawTree == nil {
			rawTree = []byte{}
		}
		metaItems = append(metaItems, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_Tree{
				Tree: &jjserverv1.BatchWriteTreeItem{
					RawGitTree: rawTree,
					ExpectedId: tidBytes,
				},
			},
		})
	}
	commitBytes, err := decodeHexOID(plan.commitOID)
	if err != nil {
		return demoBaseCommit, err
	}
	metaItems = append(metaItems, &jjserverv1.BatchWriteItem{
		Item: &jjserverv1.BatchWriteItem_Commit{
			Commit: &jjserverv1.BatchWriteCommitItem{
				RawGitCommit: plan.rawCommit,
				ExpectedId:   commitBytes,
			},
		},
	})
	for start := 0; start < len(metaItems); start += cfg.batchSize {
		end := min(start+cfg.batchSize, len(metaItems))
		if _, err := ext.BatchWrite(authCtx, &jjserverv1.BatchWriteRequest{
			ProjectId: cfg.project,
			RepoId:    cfg.repo,
			Items:     metaItems[start:end],
		}); err != nil {
			return demoBaseCommit, fmt.Errorf("BatchWrite trees/commit [%d:%d]: %w", start, end, err)
		}
	}

	if cfg.verifyReadTree && ws != nil {
		for _, tn := range plan.treesBottomUp {
			resp, err := ws.ReadTree(authCtx, &jjserverv1.ReadTreeRequest{
				ProjectId: cfg.project,
				TreeId:    tn.oid,
			})
			if err != nil {
				return demoBaseCommit, fmt.Errorf("ReadTree(%s, %s path=%q) failed after seed: %w", cfg.project, tn.oid, tn.relPath, err)
			}
			wantEntries := countReadableTreeEntries(tn.entries)
			if len(resp.GetEntries()) != wantEntries {
				return demoBaseCommit, fmt.Errorf("ReadTree(%s, %s) returned %d entries, want %d", cfg.project, tn.oid, len(resp.GetEntries()), wantEntries)
			}
		}
	}
	return demoBaseCommit, nil
}

func ensureProjectsAndRepos(authCtx context.Context, cfg config, adm jjserverv1.AdminClient, ext jjserverv1.StoreExtClient) error {
	var projects []string
	var repos [][2]string
	if strings.TrimSpace(cfg.demoProject) != "" && cfg.demoProject != cfg.project {
		projects = append(projects, cfg.demoProject)
		if strings.TrimSpace(cfg.demoRepo) != "" {
			repos = append(repos, [2]string{cfg.demoProject, cfg.demoRepo})
		}
	}
	projects = append(projects, cfg.project)
	repos = append(repos, [2]string{cfg.project, cfg.repo})

	for _, proj := range projects {
		resp, err := adm.RegisterProject(authCtx, &jjserverv1.RegisterProjectRequest{
			ProjectId:    proj,
			ObjectFormat: jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1,
		})
		if err != nil {
			return fmt.Errorf("RegisterProject(%s): %w", proj, err)
		}
		log.Printf("RegisterProject(%s): created=%v format=%s", proj, resp.GetCreated(), resp.GetObjectFormat())
	}
	for _, pr := range repos {
		resp, err := ext.EnsureRepository(authCtx, &jjserverv1.EnsureRepositoryRequest{
			ProjectId: pr[0],
			RepoId:    pr[1],
		})
		if err != nil {
			return fmt.Errorf("EnsureRepository(%s/%s): %w", pr[0], pr[1], err)
		}
		log.Printf("EnsureRepository(%s/%s): created=%v", pr[0], pr[1], resp.GetCreated())
	}
	return nil
}

func uploadChunkedBlob(authCtx context.Context, ext jjserverv1.StoreExtClient, project, repo string, blob blobObject) error {
	initResp, err := ext.InitiateChunkedFileWrite(authCtx, &jjserverv1.InitiateChunkedFileWriteRequest{
		ProjectId: project,
		RepoId:    repo,
		Path:      blob.path,
	})
	if err != nil {
		return fmt.Errorf("InitiateChunkedFileWrite(%s, %s): %w", blob.oid, blob.path, err)
	}
	chunkMax := int(initResp.GetMaxChunkBytes())
	if chunkMax <= 0 || chunkMax > maxServerChunkBytes {
		chunkMax = maxServerChunkBytes
	}
	for off := 0; off < len(blob.data); off += chunkMax {
		end := min(off+chunkMax, len(blob.data))
		if _, err := ext.WriteFileChunk(authCtx, &jjserverv1.WriteFileChunkRequest{
			ProjectId: project,
			RepoId:    repo,
			UploadKey: initResp.GetUploadKey(),
			Offset:    uint64(off),
			Content:   blob.data[off:end],
		}); err != nil {
			_, _ = ext.AbortChunkedFileWrite(authCtx, &jjserverv1.AbortChunkedFileWriteRequest{
				ProjectId: project,
				RepoId:    repo,
				UploadKey: initResp.GetUploadKey(),
			})
			return fmt.Errorf("WriteFileChunk(%s offset=%d): %w", blob.oid, off, err)
		}
	}
	oidBytes, err := decodeHexOID(blob.oid)
	if err != nil {
		return err
	}
	finResp, err := ext.FinalizeChunkedFileWrite(authCtx, &jjserverv1.FinalizeChunkedFileWriteRequest{
		ProjectId:      project,
		RepoId:         repo,
		UploadKey:      initResp.GetUploadKey(),
		ExpectedFileId: oidBytes,
	})
	if err != nil {
		return fmt.Errorf("FinalizeChunkedFileWrite(%s): %w", blob.oid, err)
	}
	log.Printf("Finalized chunked blob %s (%s, %d bytes)", hex.EncodeToString(finResp.GetFileId()), blob.path, finResp.GetSizeBytes())
	return nil
}

// seedDemoWorkloadBase seeds a deterministic base commit containing shop/core/core.py
// into demoProject/demoRepo when --seed-demo-base is explicitly requested.
func seedDemoWorkloadBase(authCtx context.Context, ext jjserverv1.StoreExtClient, demoProject, demoRepo string) (string, error) {
	coreBytes := []byte("# demo-workload base\n")
	coreOID := gitSHA1("blob", coreBytes)
	coreTree := buildRawGitTree([]rawTreeMember{{mode: "100644", name: "core.py", oid: coreOID}})
	coreTreeOID := gitSHA1("tree", coreTree)
	shopTree := buildRawGitTree([]rawTreeMember{{mode: "40000", name: "core", oid: coreTreeOID}})
	shopTreeOID := gitSHA1("tree", shopTree)
	rootTree := buildRawGitTree([]rawTreeMember{{mode: "40000", name: "shop", oid: shopTreeOID}})
	rootTreeOID := gitSHA1("tree", rootTree)

	rawCommit := fmt.Appendf(nil,
		"tree %x\nauthor JJ Server Seed <seed@jjserver.local> 1700000000 +0000\ncommitter JJ Server Seed <seed@jjserver.local> 1700000000 +0000\n\ndemo-workload base seed\n",
		rootTreeOID,
	)
	commitOID := gitSHA1("commit", rawCommit)

	_, err := ext.BatchWrite(authCtx, &jjserverv1.BatchWriteRequest{
		ProjectId: demoProject,
		RepoId:    demoRepo,
		Items: []*jjserverv1.BatchWriteItem{
			{Item: &jjserverv1.BatchWriteItem_File{File: &jjserverv1.BatchWriteFileItem{
				Content:    &jjserverv1.BatchWriteFileItem_RawContent{RawContent: coreBytes},
				ExpectedId: coreOID[:],
			}}},
			{Item: &jjserverv1.BatchWriteItem_Tree{Tree: &jjserverv1.BatchWriteTreeItem{
				RawGitTree: coreTree,
				ExpectedId: coreTreeOID[:],
			}}},
			{Item: &jjserverv1.BatchWriteItem_Tree{Tree: &jjserverv1.BatchWriteTreeItem{
				RawGitTree: shopTree,
				ExpectedId: shopTreeOID[:],
			}}},
			{Item: &jjserverv1.BatchWriteItem_Tree{Tree: &jjserverv1.BatchWriteTreeItem{
				RawGitTree: rootTree,
				ExpectedId: rootTreeOID[:],
			}}},
			{Item: &jjserverv1.BatchWriteItem_Commit{Commit: &jjserverv1.BatchWriteCommitItem{
				RawGitCommit: rawCommit,
				ExpectedId:   commitOID[:],
			}}},
		},
	})
	if err != nil {
		return "", fmt.Errorf("seeding demo base commit in %s/%s: %w", demoProject, demoRepo, err)
	}
	return hex.EncodeToString(commitOID[:]), nil
}

type rawTreeMember struct {
	mode string
	name string
	oid  [20]byte
}

func buildRawGitTree(members []rawTreeMember) []byte {
	var buf bytes.Buffer
	for _, m := range members {
		buf.WriteString(m.mode)
		buf.WriteByte(' ')
		buf.WriteString(m.name)
		buf.WriteByte(0)
		buf.Write(m.oid[:])
	}
	return buf.Bytes()
}

func gitSHA1(kind string, body []byte) [20]byte {
	h := sha1.New()
	_, _ = fmt.Fprintf(h, "%s %d\x00", kind, len(body))
	_, _ = h.Write(body)
	var out [20]byte
	copy(out[:], h.Sum(nil))
	return out
}

func buildSeedPlan(ctx context.Context, gitDir, commitRef, blobPath string, chunkThreshold int64) (*seedPlan, error) {
	commitOID, err := gitText(ctx, gitDir, "rev-parse", "--verify", strings.TrimSpace(commitRef)+"^{commit}")
	if err != nil {
		return nil, fmt.Errorf("resolving commit %q: %w", commitRef, err)
	}
	rawCommit, err := gitBytes(ctx, gitDir, "cat-file", "commit", commitOID)
	if err != nil {
		return nil, fmt.Errorf("reading commit %s: %w", commitOID, err)
	}
	rootTreeOID, err := gitText(ctx, gitDir, "rev-parse", "--verify", commitOID+"^{tree}")
	if err != nil {
		return nil, fmt.Errorf("resolving root tree of %s: %w", commitOID, err)
	}

	cleanedPath := strings.Trim(strings.TrimSpace(blobPath), "/")
	parts := strings.Split(cleanedPath, "/")
	if len(parts) == 0 || slices.Contains(parts, "") {
		return nil, fmt.Errorf("invalid --blob-path %q", blobPath)
	}

	// Walk from root tree down to the parent directory of blobPath.
	var topDown []treeNode
	curTreeOID := rootTreeOID
	curRel := ""
	for i := 0; i < len(parts); i++ {
		entries, err := listTreeEntries(ctx, gitDir, curTreeOID)
		if err != nil {
			return nil, err
		}
		rawTree, err := gitBytes(ctx, gitDir, "cat-file", "tree", curTreeOID)
		if err != nil {
			return nil, fmt.Errorf("reading raw tree %s: %w", curTreeOID, err)
		}
		topDown = append(topDown, treeNode{
			relPath: curRel,
			oid:     curTreeOID,
			raw:     rawTree,
			entries: entries,
		})

		targetName := parts[i]
		var match *lsTreeEntry
		for idx := range entries {
			if entries[idx].name == targetName {
				match = &entries[idx]
				break
			}
		}
		if match == nil {
			return nil, fmt.Errorf("path component %q not found in tree %s (%q)", targetName, curTreeOID, curRel)
		}
		if i < len(parts)-1 {
			if match.mode != "040000" {
				return nil, fmt.Errorf("path component %q in tree %s has mode %s, want 040000 tree", targetName, curTreeOID, match.mode)
			}
			curTreeOID = match.oid
			if curRel == "" {
				curRel = targetName
			} else {
				curRel = curRel + "/" + targetName
			}
		} else {
			if match.mode == "040000" || match.mode == "120000" || match.mode == "160000" {
				return nil, fmt.Errorf("target --blob-path %q has mode %s, want regular or executable file blob", cleanedPath, match.mode)
			}
		}
	}

	// Reverse topDown -> bottomUp so child trees precede parent trees.
	bottomUp := make([]treeNode, len(topDown))
	for i := range topDown {
		bottomUp[i] = topDown[len(topDown)-1-i]
	}

	// Deduplicate all direct file blobs and symlinks across every tree in bottomUp.
	blobPaths := make(map[string]string)
	symlinkPaths := make(map[string]string)
	var blobOIDs []string
	var symlinkOIDs []string
	var targetBlobOID string

	for _, tn := range bottomUp {
		for _, e := range tn.entries {
			entryPath := e.name
			if tn.relPath != "" {
				entryPath = tn.relPath + "/" + e.name
			}
			switch e.mode {
			case "040000", "160000":
				// Subtree or gitlink submodule: ReadTree does not fetch child trees or gitlinks.
				continue
			case "120000":
				if _, seen := symlinkPaths[e.oid]; !seen {
					symlinkPaths[e.oid] = entryPath
					symlinkOIDs = append(symlinkOIDs, e.oid)
				}
			default:
				if entryPath == cleanedPath {
					targetBlobOID = e.oid
				}
				if _, seen := blobPaths[e.oid]; !seen {
					blobPaths[e.oid] = entryPath
					blobOIDs = append(blobOIDs, e.oid)
				}
			}
		}
	}

	// Fetch all blobs and symlinks in one git cat-file --batch invocation.
	allOIDs := make([]string, 0, len(blobOIDs)+len(symlinkOIDs))
	allOIDs = append(allOIDs, blobOIDs...)
	allOIDs = append(allOIDs, symlinkOIDs...)
	fetched, err := catFileBatch(ctx, gitDir, allOIDs)
	if err != nil {
		return nil, err
	}

	plan := &seedPlan{
		commitOID:     commitOID,
		rawCommit:     rawCommit,
		targetBlobOID: targetBlobOID,
		treesBottomUp: bottomUp,
	}
	for _, oid := range blobOIDs {
		data := fetched[oid]
		if oid == targetBlobOID {
			plan.targetBlobSize = int64(len(data))
		}
		item := blobObject{oid: oid, path: blobPaths[oid], data: data}
		if int64(len(data)) > chunkThreshold {
			plan.chunkedBlobs = append(plan.chunkedBlobs, item)
		} else {
			plan.inlineBlobs = append(plan.inlineBlobs, item)
		}
	}
	for _, oid := range symlinkOIDs {
		plan.symlinks = append(plan.symlinks, symlinkObject{
			oid:    oid,
			path:   symlinkPaths[oid],
			target: string(fetched[oid]),
		})
	}
	return plan, nil
}

func countReadableTreeEntries(entries []lsTreeEntry) int {
	n := 0
	for _, e := range entries {
		if e.mode == "160000" {
			continue
		}
		n++
	}
	return n
}

func listTreeEntries(ctx context.Context, gitDir, treeOID string) ([]lsTreeEntry, error) {
	raw, err := gitBytes(ctx, gitDir, "ls-tree", "-z", treeOID)
	if err != nil {
		return nil, fmt.Errorf("git ls-tree %s: %w", treeOID, err)
	}
	return parseLsTreeZ(raw)
}

func parseLsTreeZ(raw []byte) ([]lsTreeEntry, error) {
	var entries []lsTreeEntry
	for _, rec := range bytes.Split(raw, []byte{0}) {
		if len(rec) == 0 {
			continue
		}
		meta, name, ok := bytes.Cut(rec, []byte{'\t'})
		if !ok {
			return nil, fmt.Errorf("malformed ls-tree record %q", string(rec))
		}
		fields := strings.Fields(string(meta))
		if len(fields) != 3 {
			return nil, fmt.Errorf("malformed ls-tree metadata %q", string(meta))
		}
		entries = append(entries, lsTreeEntry{
			mode: fields[0],
			kind: fields[1],
			oid:  strings.ToLower(fields[2]),
			name: string(name),
		})
	}
	return entries, nil
}

func catFileBatch(ctx context.Context, gitDir string, oids []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(oids))
	if len(oids) == 0 {
		return out, nil
	}
	cmd := exec.CommandContext(ctx, "git", "--git-dir="+gitDir, "cat-file", "--batch")
	var input bytes.Buffer
	for _, oid := range oids {
		input.WriteString(oid)
		input.WriteByte('\n')
	}
	cmd.Stdin = &input
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("opening cat-file stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting git cat-file --batch: %w", err)
	}

	br := bufio.NewReaderSize(stdout, 1<<20)
	for _, reqOID := range oids {
		hdr, rErr := br.ReadString('\n')
		if rErr != nil {
			_ = cmd.Wait()
			return nil, fmt.Errorf("reading cat-file header for %s: %w", reqOID, rErr)
		}
		hdr = strings.TrimSuffix(hdr, "\n")
		fields := strings.Fields(hdr)
		if len(fields) == 2 && fields[1] == "missing" {
			_ = cmd.Wait()
			return nil, fmt.Errorf("git object %s missing", reqOID)
		}
		if len(fields) != 3 {
			_ = cmd.Wait()
			return nil, fmt.Errorf("unexpected cat-file header %q for %s", hdr, reqOID)
		}
		sz, pErr := strconv.ParseInt(fields[2], 10, 64)
		if pErr != nil || sz < 0 {
			_ = cmd.Wait()
			return nil, fmt.Errorf("invalid cat-file size %q for %s", fields[2], reqOID)
		}
		data := make([]byte, sz)
		if _, err := io.ReadFull(br, data); err != nil {
			_ = cmd.Wait()
			return nil, fmt.Errorf("reading cat-file body for %s: %w", reqOID, err)
		}
		lf, err := br.ReadByte()
		if err != nil || lf != '\n' {
			_ = cmd.Wait()
			return nil, fmt.Errorf("missing trailing newline after %s", reqOID)
		}
		out[strings.ToLower(fields[0])] = data
	}
	if err := cmd.Wait(); err != nil {
		return nil, fmt.Errorf("git cat-file --batch failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func resolveGitDir(dir string) (string, error) {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if _, err := os.Stat(cleaned); err != nil {
		return "", fmt.Errorf("--git-dir %q not accessible: %w", cleaned, err)
	}
	dotGit := filepath.Join(cleaned, ".git")
	if info, err := os.Stat(dotGit); err == nil {
		if info.IsDir() {
			return dotGit, nil
		}
		raw, rErr := os.ReadFile(dotGit)
		if rErr == nil {
			line := strings.TrimSpace(string(raw))
			if after, ok := strings.CutPrefix(line, "gitdir:"); ok {
				p := strings.TrimSpace(after)
				if !filepath.IsAbs(p) {
					p = filepath.Join(cleaned, p)
				}
				return filepath.Clean(p), nil
			}
		}
	}
	if _, err := os.Stat(filepath.Join(cleaned, "HEAD")); err == nil {
		return cleaned, nil
	}
	return "", fmt.Errorf("%q does not appear to be a bare or worktree Git repository", cleaned)
}

func gitText(ctx context.Context, gitDir string, args ...string) (string, error) {
	b, err := gitBytes(ctx, gitDir, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func gitBytes(ctx context.Context, gitDir string, args ...string) ([]byte, error) {
	full := append([]string{"--git-dir=" + gitDir}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func decodeHexOID(oid string) ([]byte, error) {
	b, err := hex.DecodeString(strings.TrimSpace(oid))
	if err != nil || len(b) == 0 {
		return nil, fmt.Errorf("invalid hex OID %q: %v", oid, err)
	}
	return b, nil
}
