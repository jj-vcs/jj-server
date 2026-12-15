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
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"jjserver.io/jjserver/tools/git-sync/internal/store"
	"jjserver.io/jjserver/tools/git-sync/internal/syncer"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func envFirst(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func envOrDefault(fallback string, keys ...string) string {
	if v := envFirst(keys...); v != "" {
		return v
	}
	return fallback
}

func parseRefArgs(refFlags []string, refsCSV string) (map[string]string, error) {
	out := make(map[string]string)
	addPair := func(pair string) error {
		trimmed := strings.TrimSpace(pair)
		if trimmed == "" {
			return nil
		}
		parts := strings.SplitN(trimmed, "=", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return fmt.Errorf("invalid ref mapping %q (expected <ref>=<sha1>)", pair)
		}
		out[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		return nil
	}
	for _, item := range refFlags {
		if err := addPair(item); err != nil {
			return nil, err
		}
	}
	for _, item := range strings.Split(refsCSV, ",") {
		if err := addPair(item); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func main() {
	var (
		pgDSN            string
		tablePrefix      string
		minioEndpoint    string
		minioBucket      string
		minioAccessKey   string
		minioSecretKey   string
		minioRegion      string
		minioUseSSL      bool
		pgMaxConns       int
		projectID        string
		repoID           string
		gitServerURL     string
		gitRepo          string
		branch           string
		commits          stringSliceFlag
		refFlags         stringSliceFlag
		refsCSV          string
		allBookmarks     bool
		syncHeads        bool
		syncMode         string
		transport        string
		workDir          string
		initRemote       bool
		verify           bool
		verifyHashes     bool
		packWorkers      int
		packChunkObjects int
		packChunkMB      int
		packWindow       int
		batchSize        int
		s3Concurrency    int
		httpPostBufferMB int
		gitBin           string
		timeout          time.Duration
		outputPath       string
	)

	flag.StringVar(&pgDSN, "pg-dsn", envFirst("DATABASE_URL", "PG_DSN"), "PostgreSQL 17 DSN for cc_* tables")
	flag.StringVar(&tablePrefix, "table-prefix", envOrDefault("cc_", "DB_TABLE_PREFIX"), "jj-server PostgreSQL table prefix")
	flag.StringVar(&minioEndpoint, "minio-endpoint", envFirst("MINIO_ENDPOINT", "BLOB_STORE_ENDPOINT"), "MinIO/S3 endpoint URL (e.g. http://minio.jj-server-system.svc.cluster.local:80)")
	flag.StringVar(&minioBucket, "minio-bucket", envOrDefault("jjserver-blobs", "MINIO_BUCKET", "BLOB_STORE_BUCKET"), "MinIO/S3 bucket name for spilled cc_objects blobs")
	flag.StringVar(&minioAccessKey, "minio-access-key", envFirst("MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID"), "MinIO/S3 access key")
	flag.StringVar(&minioSecretKey, "minio-secret-key", envFirst("MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"), "MinIO/S3 secret key")
	flag.StringVar(&minioRegion, "minio-region", envOrDefault(store.DefaultMinIORegion, "BLOB_STORE_REGION", "MINIO_REGION"), "MinIO/S3 SigV4 region")
	flag.BoolVar(&minioUseSSL, "minio-use-ssl", false, "Use HTTPS for MinIO/S3 when endpoint omits scheme")
	flag.IntVar(&pgMaxConns, "pg-max-conns", 4, "Maximum PostgreSQL pgxpool connections")
	flag.StringVar(&projectID, "project", envFirst("JJ_SERVER_PROJECT"), "jj-server project_id")
	flag.StringVar(&repoID, "repo", envFirst("JJ_SERVER_REPO"), "jj-server repo_id (for cc_op_heads/cc_views ref discovery)")
	flag.StringVar(&gitServerURL, "git-server-url", envOrDefault(syncer.DefaultGitServerURL, "GIT_SERVER_URL"), "In-cluster git-server base URL")
	flag.StringVar(&gitRepo, "git-repo", envFirst("GIT_REPO"), "Target bare repository name on git-server (defaults to --repo or --project)")
	flag.StringVar(&branch, "branch", "", "Target branch/ref name (e.g. main or refs/heads/main)")
	flag.Var(&commits, "commit", "Explicit 40-char commit SHA-1 to sync (repeatable or comma-separated)")
	flag.Var(&refFlags, "ref", "Explicit <ref>=<sha1> mapping to sync (repeatable)")
	flag.StringVar(&refsCSV, "refs", "", "Comma-separated <ref>=<sha1> mappings to sync")
	flag.BoolVar(&allBookmarks, "all-bookmarks", false, "Sync all non-conflicted local bookmarks discovered from cc_views")
	flag.BoolVar(&syncHeads, "sync-heads", false, "Also sync all view head_ids as refs/jj/heads/<sha1>")
	flag.StringVar(&syncMode, "sync-mode", syncer.SyncModeAuto, "Object traversal mode: auto, reachable, or all")
	flag.StringVar(&transport, "transport", syncer.TransportAuto, "Push transport: auto (http-push on empty/warm repos, pack-stream with /has-objects on cold incremental/pre-seeded repos), http-push, or pack-stream")
	flag.StringVar(&workDir, "work-dir", "", "Optional persistent bare repo cache directory for incremental pushes")
	flag.BoolVar(&initRemote, "init-remote", true, "Call POST /admin/repos/{repo}/init before syncing")
	flag.BoolVar(&verify, "verify", true, "Verify 1:1 SHA-1 parity and git fsck via /admin/repos/{repo}/verify")
	flag.BoolVar(&verifyHashes, "verify-hashes", true, "Verify every object's recomputed Git SHA-1 while reading from PG/MinIO")
	flag.IntVar(&packWorkers, "pack-workers", runtime.NumCPU(), "Parallel zlib compression workers for packfile v2 generation")
	flag.IntVar(&packChunkObjects, "pack-chunk-objects", 50000, "Max objects per streamed packfile chunk")
	flag.IntVar(&packChunkMB, "pack-chunk-mb", 128, "Max uncompressed MiB per streamed packfile chunk")
	flag.IntVar(&packWindow, "pack-window", 10, "Git pack.window for push delta compression (0 disables delta search)")
	flag.IntVar(&batchSize, "batch-size", 1000, "PostgreSQL cc_objects fetch batch size")
	flag.IntVar(&s3Concurrency, "s3-concurrency", 32, "Parallel MinIO/S3 blob fetch concurrency")
	flag.IntVar(&httpPostBufferMB, "http-post-buffer-mb", 500, "Git http.postBuffer size in MiB")
	flag.StringVar(&gitBin, "git-bin", "git", "Path to git executable")
	flag.DurationVar(&timeout, "timeout", 30*time.Minute, "Overall sync timeout")
	flag.StringVar(&outputPath, "output", "", "Optional path to write JSON report in addition to stdout")
	flag.Parse()

	refsMap, err := parseRefArgs(refFlags, refsCSV)
	if err != nil {
		fmt.Fprintf(os.Stderr, "git-sync error: %v\n", err)
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var blobFetcher store.BlobFetcher
	if strings.TrimSpace(minioEndpoint) != "" {
		bf, err := store.NewMinIOBlobStoreWithRegion(minioEndpoint, minioBucket, minioAccessKey, minioSecretKey, minioRegion, minioUseSSL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "git-sync minio init error: %v\n", err)
			os.Exit(2)
		}
		blobFetcher = bf
	}

	st, err := store.NewPGMinIOStore(ctx, store.PGMinIOConfig{
		PGDSN:         pgDSN,
		TablePrefix:   tablePrefix,
		Blobs:         blobFetcher,
		S3Concurrency: s3Concurrency,
		VerifyHashes:  verifyHashes,
		MaxConns:      int32(max(pgMaxConns, 1)),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "git-sync postgres init error: %v\n", err)
		os.Exit(1)
	}
	defer st.Close()

	s, err := syncer.New(st, gitBin, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "git-sync init error: %v\n", err)
		os.Exit(1)
	}

	rep, runErr := s.Run(ctx, syncer.Config{
		ProjectID:        projectID,
		RepoID:           repoID,
		GitServerURL:     gitServerURL,
		GitRepo:          gitRepo,
		Branch:           branch,
		Commits:          commits,
		Refs:             refsMap,
		AllBookmarks:     allBookmarks,
		SyncHeads:        syncHeads,
		SyncMode:         syncMode,
		Transport:        transport,
		WorkDir:          workDir,
		InitRemote:       initRemote,
		Verify:           verify,
		PackWorkers:      packWorkers,
		PackChunkObjects: packChunkObjects,
		PackChunkBytes:   int64(packChunkMB) << 20,
		PackWindow:       packWindow,
		BatchSize:        batchSize,
		HTTPPostBuffer:   int64(httpPostBufferMB) << 20,
		GitBin:           gitBin,
	})

	encBytes, _ := json.MarshalIndent(rep, "", "  ")
	encBytes = append(encBytes, '\n')
	_, _ = os.Stdout.Write(encBytes)
	if strings.TrimSpace(outputPath) != "" {
		if writeErr := os.WriteFile(outputPath, encBytes, 0o644); writeErr != nil {
			fmt.Fprintf(os.Stderr, "git-sync write --output %s: %v\n", outputPath, writeErr)
			os.Exit(1)
		}
	}

	if runErr != nil {
		fmt.Fprintf(os.Stderr, "git-sync failed: %v\n", runErr)
		os.Exit(1)
	}
}
