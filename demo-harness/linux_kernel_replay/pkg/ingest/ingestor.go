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

package ingest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

// Summary records complete Stage 1 full Linux history ingestion metrics and provenance.
type Summary struct {
	SchemaVersion         string                `json:"schema_version"`
	RunID                 string                `json:"run_id"`
	Backend               string                `json:"backend"`
	ObjectsScope          string                `json:"objects_scope"`
	ClosureCommitCount    int                   `json:"closure_commit_count"`
	ProjectID             string                `json:"project_id"`
	RepoID                string                `json:"repo_id"`
	StartedAt             string                `json:"started_at"`
	FinishedAt            string                `json:"finished_at"`
	WallSeconds           float64               `json:"wall_seconds"`
	Inventory             gitwalk.RepoInventory `json:"inventory"`
	TargetCommits         int64                 `json:"target_commits"`
	HistoricalTipOID      string                `json:"historical_tip_oid"`
	LiveWindowBaseOID     string                `json:"live_window_base_oid,omitempty"`
	CommitsIngested       int64                 `json:"commits_ingested"`
	CommitsResumedSkipped int64                 `json:"commits_resumed_skipped"`
	TreesIngested         int64                 `json:"trees_ingested"`
	BlobsIngested         int64                 `json:"blobs_ingested"`
	SymlinksIngested      int64                 `json:"symlinks_ingested"`
	ChunkedBlobsIngested  int64                 `json:"chunked_blobs_ingested"`
	GitlinksSkipped       int64                 `json:"gitlinks_skipped"`
	TotalObjectsIngested  int64                 `json:"total_objects_ingested"`
	TotalPayloadBytes     int64                 `json:"total_payload_bytes"`
	TotalPayloadGiB       float64               `json:"total_payload_gib"`
	CommitsPerSec         float64               `json:"commits_per_sec"`
	ObjectsPerSec         float64               `json:"objects_per_sec"`
	ThroughputMiBPerSec   float64               `json:"throughput_mib_per_sec"`
	TotalBatchRPCs        int64                 `json:"total_batch_rpcs"`
	Workers               int                   `json:"workers"`
	BatchSize             int                   `json:"batch_size"`
	HarnessPlacement      string                `json:"harness_placement,omitempty"`
	ResourceTelemetry     string                `json:"resource_telemetry,omitempty"`
	BatchLatencyMs        stats.Summary         `json:"batch_latency_ms"`
	BlobBatchLatencyMs    stats.Summary         `json:"blob_batch_latency_ms"`
	TreeBatchLatencyMs    stats.Summary         `json:"tree_batch_latency_ms"`
	CommitBatchLatencyMs  stats.Summary         `json:"commit_batch_latency_ms"`
	ChunkedUploadMs       stats.Summary         `json:"chunked_upload_ms"`
	PeakServerRSSMiB      float64               `json:"peak_server_rss_mib"`
	PeakServerCPUMillis   int64                 `json:"peak_server_cpu_millicores"`
	FinalMaxPVCUsedPct    float64               `json:"final_max_pvc_used_pct"`
	FinalPVCs             []PVCDiskSample       `json:"final_pvcs,omitempty"`
	FinalStatz            *StatzSnapshot        `json:"final_statz,omitempty"`
	FinalGraphz           *GraphzSnapshot       `json:"final_graphz,omitempty"`
	TimeSeries            []TelemetryPoint      `json:"time_series,omitempty"`
	Passed                bool                  `json:"passed"`
	Error                 string                `json:"error,omitempty"`
}

// Run executes Stage 1 full historical Git replay from cfg.RepoDir into jj-server
// using parallel StoreExt.BatchWrite and chunked large-blob uploads with checkpoint/resume.
//
// Under --objects=window-closure (default), 100% of all commits (e.g. all 1,509,287 Linux
// commits, all parent edges, and all root-tree edges) are ingested verbatim via raw_git_commit,
// while full recursive tree/blob/symlink/CcTreeEntries closure is ingested for the trailing
// live window + base commit + HEAD plus key historical milestones (all root commits, largest
// octopus merge, latest release tag, and optional --milestone-refs). Under --objects=all,
// complete tree and blob closures are ingested for every commit in history.
func Run(ctx context.Context, cfg config.Config, dataClient, adminClient *grpcwire.Client) (*Summary, error) {
	outDir := cfg.BackendOutDir(cfg.Backend)
	if err := config.ValidateNonCitCPath(outDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating ingest output dir %q: %v", outDir, err)
	}

	started := time.Now().UTC()
	sum := &Summary{
		SchemaVersion: config.SchemaVersion,
		RunID:         cfg.RunID,
		Backend:       cfg.Backend,
		ObjectsScope:  cfg.ObjectsScope,
		ProjectID:     cfg.ProjectID,
		RepoID:        cfg.RepoID,
		StartedAt:     started.Format(time.RFC3339),
		Workers:       cfg.Workers,
		BatchSize:     cfg.BatchSize,

		HarnessPlacement:  config.CurrentHarnessPlacement(cfg.ServerAddr),
		ResourceTelemetry: DescribeResourceTelemetry(cfg.KubectlBin),
	}

	// 1. Inspect real bare torvalds/linux repository ground truth.
	inv, err := gitwalk.DiscoverRepoInventory(ctx, cfg.GitBin, cfg.RepoDir, cfg.SinceRef, cfg.EndRef, cfg.LargeBlobPath)
	if err != nil {
		sum.Error = err.Error()
		return sum, err
	}
	sum.Inventory = inv

	// 2. Ensure project (SHA-1) and repository exist on jj-server.
	if _, err := adminClient.RegisterProject(ctx, cfg.ProjectID, grpcwire.ObjectFormatSHA1); err != nil {
		sum.Error = fmt.Sprintf("RegisterProject(%q): %v", cfg.ProjectID, err)
		return sum, fmt.Errorf("%s", sum.Error)
	}
	if _, err := dataClient.EnsureRepository(ctx, cfg.ProjectID, cfg.RepoID); err != nil {
		sum.Error = fmt.Sprintf("EnsureRepository(%q, %q): %v", cfg.ProjectID, cfg.RepoID, err)
		return sum, fmt.Errorf("%s", sum.Error)
	}

	// 3. Stream full topological commit list (parent-before-child) through HEAD.
	allCommits, err := gitwalk.ListCommitsTopoReverse(ctx, cfg.GitBin, cfg.RepoDir, cfg.SinceRef, cfg.EndRef)
	if err != nil {
		sum.Error = err.Error()
		return sum, err
	}
	if len(allCommits) == 0 {
		err := fmt.Errorf("no commits found in %q for range %q", cfg.RepoDir, gitwalk.RevRange(cfg.SinceRef, cfg.EndRef))
		sum.Error = err.Error()
		return sum, err
	}

	sum.TargetCommits = int64(len(allCommits))
	sum.HistoricalTipOID = allCommits[len(allCommits)-1].Hex()
	if cfg.LiveWindowCommits > 0 && len(allCommits) > cfg.LiveWindowCommits {
		sum.LiveWindowBaseOID = allCommits[len(allCommits)-cfg.LiveWindowCommits-1].Hex()
	}

	// Build selective closure set under --objects=window-closure (nil under --objects=all).
	var closureCommits map[gitwalk.OID]struct{}
	if cfg.ObjectsScope == config.ObjectsWindowClosure {
		closureCommits = buildClosureCommitSet(ctx, cfg, inv, allCommits)
		sum.ClosureCommitCount = len(closureCommits)
	} else {
		sum.ClosureCommitCount = len(allCommits)
	}

	// 4. Open or resume crash-safe dedup store and persistent git cat-file pool.
	ckptDir := filepath.Join(outDir, "checkpoint")
	dedup, prevState, err := gitwalk.OpenDedupStore(ckptDir, len(allCommits))
	if err != nil {
		sum.Error = err.Error()
		return sum, err
	}
	defer dedup.Close()

	catWorkers := min(max(cfg.Workers/2, 4), 16)
	pool, err := gitwalk.NewCatFilePool(cfg.GitBin, cfg.RepoDir, catWorkers)
	if err != nil {
		sum.Error = err.Error()
		return sum, err
	}
	defer pool.Close()

	// 5. Execute dependency-ordered waves with concurrent worker pool.
	recorders := newUploadRecorders()
	var (
		counters        uploadCounters
		commitsSkipped  atomic.Int64
		gitlinksSkipped atomic.Int64
	)
	counters.commits.Store(prevState.CommitsIngested)
	counters.trees.Store(prevState.TreesIngested)
	counters.blobs.Store(prevState.BlobsIngested)
	counters.symlinks.Store(prevState.SymlinksIngested)
	counters.chunked.Store(prevState.ChunkedBlobsIngested)
	counters.bytes.Store(prevState.BytesIngested)

	waveOpts := gitwalk.WaveOptions{
		MaxBatchItems:          cfg.BatchSize,
		MaxBatchBytes:          cfg.MaxBatchBytes,
		ChunkThresholdBytes:    cfg.ChunkThreshold,
		MaxTreeEntriesPerBatch: 1500,
		ClosureCommits:         closureCommits,
	}

	lastTelemetryCommits := counters.commits.Load()
	lastTelemetryTime := started
	cursor := 0
	if prevState.LastCommitIndex > 0 && prevState.LastCommitIndex < len(allCommits) {
		cursor = prevState.LastCommitIndex
		commitsSkipped.Add(int64(cursor))
	}

	sampleAndRecordTelemetry := func(force bool) {
		curCommits := counters.commits.Load()
		if !force && curCommits-lastTelemetryCommits < int64(cfg.TelemetryEvery) {
			return
		}
		now := time.Now().UTC()
		elapsed := now.Sub(started).Seconds()
		winSec := now.Sub(lastTelemetryTime).Seconds()
		winCommits := curCommits - lastTelemetryCommits
		curObjects := curCommits + counters.trees.Load() + counters.blobs.Load() + counters.symlinks.Load() + counters.chunked.Load()
		curBytes := counters.bytes.Load()

		stz := FetchStatz(ctx, cfg.AdminServer, cfg.ProjectID)
		var gph *GraphzSnapshot
		if cfg.Backend == config.BackendSpannerGraph {
			g := FetchGraphz(ctx, cfg.AdminServer)
			gph = &g
		}
		pods, totalCPU, totalRSS := SampleServerResources(ctx, cfg)
		if totalRSS > sum.PeakServerRSSMiB {
			sum.PeakServerRSSMiB = totalRSS
		}
		if totalCPU > sum.PeakServerCPUMillis {
			sum.PeakServerCPUMillis = totalCPU
		}
		pvcs, maxPVC := SampleDatabasePVCs(ctx, cfg)
		sum.FinalPVCs = pvcs
		sum.FinalMaxPVCUsedPct = maxPVC

		pt := TelemetryPoint{
			TimestampUTC:         now.Format(time.RFC3339),
			ElapsedSec:           stats.Round2(elapsed),
			CommitsIngested:      curCommits,
			TargetCommits:        sum.TargetCommits,
			ObjectsIngested:      curObjects,
			BytesIngested:        curBytes,
			WindowCommitsPerSec:  stats.Rate(winCommits, winSec),
			CumulCommitsPerSec:   stats.Rate(curCommits, elapsed),
			CumulObjectsPerSec:   stats.Rate(curObjects, elapsed),
			CumulMiBPerSec:       stats.Round2(stats.BytesToMiB(curBytes) / max(elapsed, 0.001)),
			BatchLatency:         recorders.all.Snapshot(),
			Statz:                &stz,
			Graphz:               gph,
			ServerPods:           pods,
			TotalServerCPUMillis: totalCPU,
			TotalServerRSSMiB:    totalRSS,
			DatabasePVCs:         pvcs,
			MaxPVCUsedPct:        maxPVC,
			DiskWarningThreshold: maxPVC >= 75.0,
		}
		sum.TimeSeries = append(sum.TimeSeries, pt)
		lastTelemetryCommits = curCommits
		lastTelemetryTime = now

		_ = writeJSON(filepath.Join(outDir, "ingest_timeseries.json"), sum.TimeSeries)
		pvcLabel := "not sampled"
		if ResourceTelemetrySampled(sum.ResourceTelemetry) {
			pvcLabel = fmt.Sprintf("%.1f%%", maxPVC)
		}
		fmt.Fprintf(os.Stderr, "[linux-replay %s/%s] %d/%d commits (%.1f c/s cumul, %.1f c/s window, %d objs, %.2f GiB, batch p50=%.1fms p95=%.1fms, pvc=%s)\n",
			cfg.Backend, cfg.ObjectsScope, curCommits, sum.TargetCommits, pt.CumulCommitsPerSec, pt.WindowCommitsPerSec,
			curObjects, stats.BytesToGiB(curBytes), pt.BatchLatency.P50, pt.BatchLatency.P95, pvcLabel)
	}

	for cursor < len(allCommits) {
		if ctx.Err() != nil {
			sum.Error = ctx.Err().Error()
			return sum, ctx.Err()
		}
		end := nextWaveEnd(allCommits, cursor, closureCommits, cfg.BatchSize)
		waveSlice := allCommits[cursor:end]

		plan, pErr := gitwalk.PlanWave(ctx, waveSlice, pool, dedup, waveOpts)
		if pErr != nil {
			sum.Error = fmt.Sprintf("planning wave [%d:%d]: %v", cursor, end, pErr)
			return sum, fmt.Errorf("%s", sum.Error)
		}
		commitsSkipped.Add(int64(plan.SkippedCommits))
		gitlinksSkipped.Add(int64(plan.GitlinkRefsSkipped))

		if err := uploadWavePlan(ctx, cfg, dataClient, dedup, plan, &counters, &recorders); err != nil {
			sum.Error = err.Error()
			return sum, err
		}

		cursor = end
		if sErr := dedup.SaveCheckpoint(gitwalk.CheckpointState{
			SchemaVersion:        config.SchemaVersion,
			Backend:              cfg.Backend,
			ProjectID:            cfg.ProjectID,
			RepoID:               cfg.RepoID,
			LastCommitIndex:      cursor,
			LastCommitOID:        allCommits[cursor-1].Hex(),
			CommitsIngested:      counters.commits.Load(),
			TreesIngested:        counters.trees.Load(),
			BlobsIngested:        counters.blobs.Load(),
			SymlinksIngested:     counters.symlinks.Load(),
			ChunkedBlobsIngested: counters.chunked.Load(),
			BytesIngested:        counters.bytes.Load(),
		}); sErr != nil {
			sum.Error = sErr.Error()
			return sum, sErr
		}
		sampleAndRecordTelemetry(false)
	}

	// Final post-ingest telemetry snapshot.
	sampleAndRecordTelemetry(true)

	finished := time.Now().UTC()
	wall := finished.Sub(started).Seconds()
	finalStz := FetchStatz(ctx, cfg.AdminServer, cfg.ProjectID)
	sum.FinalStatz = &finalStz
	if cfg.Backend == config.BackendSpannerGraph {
		g := FetchGraphz(ctx, cfg.AdminServer)
		sum.FinalGraphz = &g
	}

	sum.FinishedAt = finished.Format(time.RFC3339)
	sum.WallSeconds = stats.Round2(wall)
	sum.CommitsIngested = counters.commits.Load()
	sum.CommitsResumedSkipped = commitsSkipped.Load()
	sum.TreesIngested = counters.trees.Load()
	sum.BlobsIngested = counters.blobs.Load()
	sum.SymlinksIngested = counters.symlinks.Load()
	sum.ChunkedBlobsIngested = counters.chunked.Load()
	sum.GitlinksSkipped = gitlinksSkipped.Load()
	sum.TotalObjectsIngested = sum.CommitsIngested + sum.TreesIngested + sum.BlobsIngested + sum.SymlinksIngested + sum.ChunkedBlobsIngested
	sum.TotalPayloadBytes = counters.bytes.Load()
	sum.TotalPayloadGiB = stats.BytesToGiB(sum.TotalPayloadBytes)
	sum.CommitsPerSec = stats.Rate(sum.CommitsIngested, wall)
	sum.ObjectsPerSec = stats.Rate(sum.TotalObjectsIngested, wall)
	sum.ThroughputMiBPerSec = stats.Round2(stats.BytesToMiB(sum.TotalPayloadBytes) / max(wall, 0.001))
	sum.TotalBatchRPCs = counters.rpcs.Load()
	sum.BatchLatencyMs = recorders.all.Snapshot()
	sum.BlobBatchLatencyMs = recorders.blob.Snapshot()
	sum.TreeBatchLatencyMs = recorders.tree.Snapshot()
	sum.CommitBatchLatencyMs = recorders.commit.Snapshot()
	sum.ChunkedUploadMs = recorders.chunk.Snapshot()
	sum.Passed = sum.CommitsIngested >= sum.TargetCommits && sum.Error == ""

	if err := writeJSON(filepath.Join(outDir, "ingest_summary.json"), sum); err != nil {
		return sum, err
	}
	return sum, nil
}

// ObjectUploader is the part of *grpcwire.Client that uploads Git objects.
type ObjectUploader interface {
	BatchWrite(ctx context.Context, projectID, repoID string, items []grpcwire.BatchItem) ([]grpcwire.BatchResult, error)
	UploadLargeBlob(ctx context.Context, projectID, repoID, path string, data, expectedID []byte) (grpcwire.FinalizedChunkedFile, error)
}

// uploadCounters counts the objects and bytes that upload phases have made durable.
type uploadCounters struct {
	commits, trees, blobs, symlinks, chunked, bytes, rpcs atomic.Int64
}

// uploadRecorders holds the latency recorders the upload phases feed.
type uploadRecorders struct {
	all, blob, tree, commit, chunk *stats.Recorder
}

func newUploadRecorders() uploadRecorders {
	return uploadRecorders{
		all:    stats.NewRecorder(32768),
		blob:   stats.NewRecorder(16384),
		tree:   stats.NewRecorder(16384),
		commit: stats.NewRecorder(16384),
		chunk:  stats.NewRecorder(4096),
	}
}

// uploadWavePlan sends one planned wave in dependency order: chunked blobs, inline
// blobs and symlinks, trees, then commits. An OID is marked in dedup only after its RPC succeeds.
func uploadWavePlan(ctx context.Context, cfg config.Config, uploader ObjectUploader, dedup *gitwalk.DedupStore, plan *gitwalk.WavePlan, c *uploadCounters, r *uploadRecorders) error {
	// Phase A1: Upload > 4 MiB blobs via chunked upload RPCs (bounded concurrency to limit memory).
	if len(plan.ChunkedBlobs) > 0 {
		chunkWorkers := min(cfg.Workers, 8)
		if err := runParallel(ctx, chunkWorkers, len(plan.ChunkedBlobs), func(wCtx context.Context, i int) error {
			cb := plan.ChunkedBlobs[i]
			t0 := time.Now()
			if _, uErr := uploader.UploadLargeBlob(wCtx, cfg.ProjectID, cfg.RepoID, cb.Path, cb.Data, cb.OID.Bytes()); uErr != nil {
				return fmt.Errorf("chunked upload %s (%s, %d B): %v", cb.OID.Hex(), cb.Path, len(cb.Data), uErr)
			}
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			r.chunk.Record(ms)
			if mErr := dedup.MarkUploaded(gitwalk.KindTagBlob, []gitwalk.OID{cb.OID}); mErr != nil {
				return mErr
			}
			c.chunked.Add(1)
			c.bytes.Add(int64(len(cb.Data)))
			return nil
		}); err != nil {
			return err
		}
	}

	// Phase A2: Upload inline blobs (<= 4 MiB) and symlinks concurrently.
	// Cap concurrent blob-batch RPCs at 16 (symmetric across backends) so 48-worker
	// commit ingest does not stampede object-store PUT rate limits (MinIO HTTP 429)
	// during the trailing window closure burst.
	if len(plan.BlobAndSymlinkBatches) > 0 {
		blobWorkers := min(cfg.Workers, 16)
		if err := runParallel(ctx, blobWorkers, len(plan.BlobAndSymlinkBatches), func(wCtx context.Context, i int) error {
			grp := plan.BlobAndSymlinkBatches[i]
			t0 := time.Now()
			if _, bErr := uploader.BatchWrite(wCtx, cfg.ProjectID, cfg.RepoID, grp.Items); bErr != nil {
				return fmt.Errorf("blob/symlink BatchWrite (%d items, %d B): %v", len(grp.Items), grp.PayloadBytes, bErr)
			}
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			r.all.Record(ms)
			r.blob.Record(ms)
			c.rpcs.Add(1)
			if mErr := dedup.MarkUploaded(gitwalk.KindTagBlob, grp.BlobOIDs); mErr != nil {
				return mErr
			}
			if mErr := dedup.MarkUploaded(gitwalk.KindTagSymlink, grp.SymlinkOIDs); mErr != nil {
				return mErr
			}
			c.blobs.Add(int64(len(grp.BlobOIDs)))
			c.symlinks.Add(int64(len(grp.SymlinkOIDs)))
			c.bytes.Add(grp.PayloadBytes)
			return nil
		}); err != nil {
			return err
		}
	}

	// Phase B: Upload raw Git trees concurrently once referenced blobs/symlinks are durable.
	if len(plan.TreeBatches) > 0 {
		if err := runParallel(ctx, cfg.Workers, len(plan.TreeBatches), func(wCtx context.Context, i int) error {
			grp := plan.TreeBatches[i]
			t0 := time.Now()
			if _, tErr := uploader.BatchWrite(wCtx, cfg.ProjectID, cfg.RepoID, grp.Items); tErr != nil {
				return fmt.Errorf("tree BatchWrite (%d trees, %d B): %v", len(grp.Items), grp.PayloadBytes, tErr)
			}
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			r.all.Record(ms)
			r.tree.Record(ms)
			c.rpcs.Add(1)
			if mErr := dedup.MarkUploaded(gitwalk.KindTagTree, grp.TreeOIDs); mErr != nil {
				return mErr
			}
			c.trees.Add(int64(len(grp.TreeOIDs)))
			c.bytes.Add(grp.PayloadBytes)
			return nil
		}); err != nil {
			return err
		}
	}

	// Phase C: Upload raw Git commits concurrently.
	if len(plan.CommitBatches) > 0 {
		if err := runParallel(ctx, cfg.Workers, len(plan.CommitBatches), func(wCtx context.Context, i int) error {
			grp := plan.CommitBatches[i]
			t0 := time.Now()
			if _, cErr := uploader.BatchWrite(wCtx, cfg.ProjectID, cfg.RepoID, grp.Items); cErr != nil {
				return fmt.Errorf("commit BatchWrite (%d commits, %d B): %v", len(grp.Items), grp.PayloadBytes, cErr)
			}
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			r.all.Record(ms)
			r.commit.Record(ms)
			c.rpcs.Add(1)
			if mErr := dedup.MarkUploaded(gitwalk.KindTagCommit, grp.CommitOIDs); mErr != nil {
				return mErr
			}
			c.commits.Add(int64(len(grp.CommitOIDs)))
			c.bytes.Add(grp.PayloadBytes)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// ClosureUploadStats counts what UploadCommitClosures sent to jj-server.
type ClosureUploadStats struct {
	Commits      int64   `json:"commits"`
	Trees        int64   `json:"trees"`
	Blobs        int64   `json:"blobs"`
	Symlinks     int64   `json:"symlinks"`
	ChunkedBlobs int64   `json:"chunked_blobs"`
	PayloadBytes int64   `json:"payload_bytes"`
	BatchRPCs    int64   `json:"batch_rpcs"`
	WallSeconds  float64 `json:"wall_seconds"`
	// DedupStoreDiscarded is true when the server no longer held the probed tree of an earlier upload.
	DedupStoreDiscarded bool `json:"dedup_store_discarded"`
}

// ClosureUploader registers the target repository, uploads objects, and reads a tree
// back to confirm the server still holds what an earlier run uploaded.
type ClosureUploader interface {
	ObjectUploader
	EnsureRepository(ctx context.Context, projectID, repoID string) (grpcwire.EnsureRepositoryResponse, error)
	ReadTree(ctx context.Context, projectID, treeHex string) (grpcwire.ReadTreeResult, error)
}

// closureIdentity names the server-side store that a closure dedup store describes.
func closureIdentity(cfg config.Config) string {
	return cfg.ServerAddr + "\n" + cfg.ProjectID + "\n" + cfg.RepoID + "\n"
}

// ClosureDedupDir returns the dedup store directory under root for the server,
// project, and repository in cfg, so a run against another store starts empty.
func ClosureDedupDir(root string, cfg config.Config) string {
	sum := sha256.Sum256([]byte(closureIdentity(cfg)))
	return filepath.Join(root, "swarm-closure-checkpoint-"+hex.EncodeToString(sum[:6]))
}

// openClosureDedupDir empties dir unless its identity file matches cfg, because a
// dedup store from another server would make the upload skip objects that server lacks.
// It reports whether an earlier store was kept.
func openClosureDedupDir(dir string, cfg config.Config) (bool, error) {
	identityPath := filepath.Join(dir, "identity")
	raw, err := os.ReadFile(identityPath)
	reused := err == nil && string(raw) == closureIdentity(cfg)
	if !reused {
		if err := os.RemoveAll(dir); err != nil {
			return false, fmt.Errorf("resetting closure dedup store %q: %v", dir, err)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false, fmt.Errorf("creating closure dedup store %q: %v", dir, err)
	}
	return reused, os.WriteFile(identityPath, []byte(closureIdentity(cfg)), 0o644)
}

// serverHoldsRootTree reads the root tree of commit from the server. A dedup store
// says what was uploaded, not what the server holds now, so a kept store is
// trusted only after this read succeeds.
func serverHoldsRootTree(ctx context.Context, cfg config.Config, uploader ClosureUploader, gitDir, commit string) (bool, error) {
	out, err := exec.CommandContext(ctx, cfg.GitBin, "--git-dir="+gitDir, "rev-parse", "--verify", "--quiet", commit+"^{tree}").Output()
	if err != nil {
		return false, fmt.Errorf("resolving the root tree of probe commit %q: %v", commit, err)
	}
	treeHex := strings.TrimSpace(string(out))
	_, err = uploader.ReadTree(ctx, cfg.ProjectID, treeHex)
	var status *grpcwire.StatusError
	switch {
	case err == nil:
		return true, nil
	case errors.As(err, &status) && status.Code == grpcwire.CodeNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("probing the server for tree %s of commit %s: %v", treeHex, commit, err)
	}
}

const maxConnectingDAGCommits = 250000

func gitStderr(err error) string {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if msg := strings.TrimSpace(string(exitErr.Stderr)); msg != "" {
			return fmt.Sprintf("%v (%s)", err, msg)
		}
	}
	return fmt.Sprintf("%v", err)
}

// expandConnectingCommitDAG returns every commit on paths from any commit in oids
// down to their octopus merge-bases (inclusive) in reverse topological order,
// along with the closure set whose full trees and blobs must be uploaded.
// Intermediate commits are uploaded commit-only so jj-server can walk parent links
// from tips to merge-bases without falling back to the empty root commit.
func expandConnectingCommitDAG(ctx context.Context, gitBin, gitDir string, oids []string) ([]gitwalk.OID, map[gitwalk.OID]struct{}, error) {
	closureSet := make(map[gitwalk.OID]struct{}, len(oids))
	parsed := make([]gitwalk.OID, 0, len(oids))
	uniqueHex := make([]string, 0, len(oids))
	for _, hexOID := range oids {
		oid, err := gitwalk.ParseOIDHex(hexOID)
		if err != nil {
			return nil, nil, fmt.Errorf("closure commit %q: %v", hexOID, err)
		}
		if _, dup := closureSet[oid]; dup {
			continue
		}
		closureSet[oid] = struct{}{}
		parsed = append(parsed, oid)
		uniqueHex = append(uniqueHex, oid.Hex())
	}
	if len(parsed) <= 1 {
		return parsed, closureSet, nil
	}

	mbArgs := append([]string{"--git-dir=" + gitDir, "merge-base", "--all", "--octopus"}, uniqueHex...)
	mbOut, mbErr := exec.CommandContext(ctx, gitBin, mbArgs...).Output()
	if mbErr != nil {
		var exitErr *exec.ExitError
		if errors.As(mbErr, &exitErr) && exitErr.ExitCode() == 1 {
			return nil, nil, fmt.Errorf("closure commits have no common octopus merge-base across %d commits; refusing unbounded history walk", len(uniqueHex))
		}
		return nil, nil, fmt.Errorf("computing octopus merge-base for %d closure commits: %s", len(uniqueHex), gitStderr(mbErr))
	}
	mergeBases := strings.Fields(string(mbOut))
	if len(mergeBases) == 0 {
		return nil, nil, fmt.Errorf("git merge-base --all --octopus returned no merge-bases for %d closure commits", len(uniqueHex))
	}

	stopSeen := make(map[string]struct{}, len(mergeBases)*2)
	stopParents := make([]string, 0, len(mergeBases)*2)
	for _, mb := range mergeBases {
		parOut, parErr := exec.CommandContext(ctx, gitBin, "--git-dir="+gitDir, "rev-parse", mb+"^@").Output()
		if parErr != nil {
			return nil, nil, fmt.Errorf("resolving parents of octopus merge-base %s: %s", mb, gitStderr(parErr))
		}
		for _, p := range strings.Fields(string(parOut)) {
			if _, dup := stopSeen[p]; !dup {
				stopSeen[p] = struct{}{}
				stopParents = append(stopParents, p)
			}
		}
	}

	var revInput strings.Builder
	for _, h := range uniqueHex {
		revInput.WriteString(h)
		revInput.WriteByte('\n')
	}
	for _, p := range stopParents {
		revInput.WriteByte('^')
		revInput.WriteString(p)
		revInput.WriteByte('\n')
	}
	revCmd := exec.CommandContext(ctx, gitBin, "--git-dir="+gitDir, "rev-list", "--topo-order", "--reverse", "--stdin")
	revCmd.Stdin = strings.NewReader(revInput.String())
	var revStderr bytes.Buffer
	revCmd.Stderr = &revStderr
	stdout, err := revCmd.StdoutPipe()
	if err != nil {
		return nil, nil, fmt.Errorf("opening stdout pipe for git rev-list: %v", err)
	}
	if err := revCmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("starting git rev-list for %d closure commits: %v", len(uniqueHex), err)
	}

	dag := make([]gitwalk.OID, 0, len(parsed))
	inDAG := make(map[gitwalk.OID]struct{}, len(parsed))
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if len(dag) >= maxConnectingDAGCommits {
			_ = revCmd.Process.Kill()
			_ = revCmd.Wait()
			return nil, nil, fmt.Errorf("connecting commit DAG exceeded limit of %d commits", maxConnectingDAGCommits)
		}
		oid, err := gitwalk.ParseOIDHex(line)
		if err != nil {
			_ = revCmd.Process.Kill()
			_ = revCmd.Wait()
			return nil, nil, fmt.Errorf("parsing DAG commit %q: %v", line, err)
		}
		if _, dup := inDAG[oid]; dup {
			continue
		}
		inDAG[oid] = struct{}{}
		dag = append(dag, oid)
	}
	scanErr := scanner.Err()
	waitErr := revCmd.Wait()
	if scanErr != nil {
		return nil, nil, fmt.Errorf("reading git rev-list output: %v", scanErr)
	}
	if waitErr != nil {
		if msg := strings.TrimSpace(revStderr.String()); msg != "" {
			return nil, nil, fmt.Errorf("listing connecting commit DAG for %d closure commits: %v (%s)", len(uniqueHex), waitErr, msg)
		}
		return nil, nil, fmt.Errorf("listing connecting commit DAG for %d closure commits: %v", len(uniqueHex), waitErr)
	}
	for _, oid := range parsed {
		if _, ok := inDAG[oid]; !ok {
			dag = append(dag, oid)
		}
	}
	return dag, closureSet, nil
}

// nextClosureWaveEnd isolates every closure commit into a 1-commit wave so peak
// memory stays bounded to one full tree, while batching non-closure connecting
// commits into larger commit-only waves.
func nextClosureWaveEnd(commits []gitwalk.OID, cursor int, closureSet map[gitwalk.OID]struct{}, batchSize int) int {
	n := len(commits)
	if cursor >= n {
		return n
	}
	if _, inClosure := closureSet[commits[cursor]]; inClosure {
		return cursor + 1
	}
	limit := min(cursor+max(batchSize*8, 4096), n)
	for i := cursor + 1; i < limit; i++ {
		if _, inClosure := closureSet[commits[i]]; inClosure {
			return i
		}
	}
	return limit
}

// UploadCommitClosures uploads each commit in oids together with its full tree and
// blob closure (one closure commit per wave so memory stays bounded to one tree),
// plus the intermediate commit-only DAG edges connecting oids down to their octopus
// merge-base so jj-server resolves real merge-bases instead of the empty root.
// It reads objects from gitDir and keeps its own dedup store under dedupRoot,
// because the history ingest marks a commit as done without uploading its trees.
// A store kept from an earlier run is discarded when the server lacks the root
// tree of probeCommit.
func UploadCommitClosures(ctx context.Context, cfg config.Config, uploader ClosureUploader, gitDir, probeCommit string, oids []string, dedupRoot string) (ClosureUploadStats, error) {
	started := time.Now()
	if err := config.ValidateNonCitCPath(dedupRoot); err != nil {
		return ClosureUploadStats{}, err
	}
	dedupDir := ClosureDedupDir(dedupRoot, cfg)
	reused, err := openClosureDedupDir(dedupDir, cfg)
	if err != nil {
		return ClosureUploadStats{}, err
	}
	discarded := false
	if reused {
		held, err := serverHoldsRootTree(ctx, cfg, uploader, gitDir, probeCommit)
		if err != nil {
			return ClosureUploadStats{}, err
		}
		if !held {
			if err := os.RemoveAll(dedupDir); err != nil {
				return ClosureUploadStats{}, fmt.Errorf("discarding closure dedup store %q: %v", dedupDir, err)
			}
			if _, err := openClosureDedupDir(dedupDir, cfg); err != nil {
				return ClosureUploadStats{}, err
			}
			discarded = true
		}
	}
	if _, err := uploader.EnsureRepository(ctx, cfg.ProjectID, cfg.RepoID); err != nil {
		return ClosureUploadStats{}, fmt.Errorf("EnsureRepository(%q, %q): %v", cfg.ProjectID, cfg.RepoID, err)
	}
	dagCommits, closureSet, err := expandConnectingCommitDAG(ctx, cfg.GitBin, gitDir, oids)
	if err != nil {
		return ClosureUploadStats{}, err
	}
	dedup, _, err := gitwalk.OpenDedupStore(dedupDir, len(dagCommits))
	if err != nil {
		return ClosureUploadStats{}, err
	}
	defer dedup.Close()
	pool, err := gitwalk.NewCatFilePool(cfg.GitBin, gitDir, min(max(cfg.Workers/2, 4), 16))
	if err != nil {
		return ClosureUploadStats{}, err
	}
	defer pool.Close()

	var counters uploadCounters
	recorders := newUploadRecorders()
	snapshot := func() ClosureUploadStats {
		return ClosureUploadStats{
			Commits:      counters.commits.Load(),
			Trees:        counters.trees.Load(),
			Blobs:        counters.blobs.Load(),
			Symlinks:     counters.symlinks.Load(),
			ChunkedBlobs: counters.chunked.Load(),
			PayloadBytes: counters.bytes.Load(),
			BatchRPCs:    counters.rpcs.Load(),
			WallSeconds:  stats.Round2(time.Since(started).Seconds()),

			DedupStoreDiscarded: discarded,
		}
	}
	waveOpts := gitwalk.WaveOptions{
		MaxBatchItems:          cfg.BatchSize,
		MaxBatchBytes:          cfg.MaxBatchBytes,
		ChunkThresholdBytes:    cfg.ChunkThreshold,
		MaxTreeEntriesPerBatch: 1500,
		ClosureCommits:         closureSet,
	}
	for cursor := 0; cursor < len(dagCommits); {
		end := nextClosureWaveEnd(dagCommits, cursor, closureSet, cfg.BatchSize)
		plan, err := gitwalk.PlanWave(ctx, dagCommits[cursor:end], pool, dedup, waveOpts)
		if err != nil {
			return snapshot(), fmt.Errorf("planning closure wave [%d:%d]: %v", cursor, end, err)
		}
		if err := uploadWavePlan(ctx, cfg, uploader, dedup, plan, &counters, &recorders); err != nil {
			return snapshot(), fmt.Errorf("uploading closure wave [%d:%d]: %v", cursor, end, err)
		}
		cursor = end
		if err := dedup.SaveCheckpoint(gitwalk.CheckpointState{
			SchemaVersion:   config.SchemaVersion,
			Backend:         cfg.Backend,
			ProjectID:       cfg.ProjectID,
			RepoID:          cfg.RepoID,
			LastCommitIndex: cursor,
			LastCommitOID:   dagCommits[cursor-1].Hex(),
			CommitsIngested: counters.commits.Load(),
			TreesIngested:   counters.trees.Load(),
			BlobsIngested:   counters.blobs.Load(),
			BytesIngested:   counters.bytes.Load(),
		}); err != nil {
			return snapshot(), err
		}
	}
	return snapshot(), nil
}

func buildClosureCommitSet(ctx context.Context, cfg config.Config, inv gitwalk.RepoInventory, allCommits []gitwalk.OID) map[gitwalk.OID]struct{} {
	set := make(map[gitwalk.OID]struct{}, cfg.LiveWindowCommits+16)
	addHex := func(hexStr string) {
		if oid, err := gitwalk.ParseOIDHex(hexStr); err == nil {
			set[oid] = struct{}{}
		}
	}

	// 1. Full trailing live window + base commit + HEAD.
	if len(allCommits) > 0 {
		winStart := len(allCommits) - 1
		if cfg.LiveWindowCommits > 0 {
			winStart = max(0, len(allCommits)-cfg.LiveWindowCommits-1)
		}
		for _, oid := range allCommits[winStart:] {
			set[oid] = struct{}{}
		}
	}

	// 2. All historical root commits (v2.6.12-rc2 + 3 additional roots).
	for _, r := range inv.RootCommitOIDs {
		addHex(r)
	}
	addHex(inv.RootCommitOID)

	// 3. Largest octopus merge commit (66-parent asoc-next merge).
	if strings.TrimSpace(cfg.OctopusOID) != "" {
		addHex(cfg.OctopusOID)
	}
	addHex(inv.LargestOctopusOID)

	// 4. Latest release tag (e.g. v7.4-rc5) + any explicit --milestone-refs.
	if len(inv.LatestTags) > 0 {
		if oid, err := gitwalk.ResolveCommitOID(ctx, cfg.GitBin, cfg.RepoDir, inv.LatestTags[0]); err == nil {
			set[oid] = struct{}{}
		}
	}
	for _, ref := range strings.Split(cfg.MilestoneRefs, ",") {
		trimmed := strings.TrimSpace(ref)
		if trimmed == "" {
			continue
		}
		if oid, err := gitwalk.ResolveCommitOID(ctx, cfg.GitBin, cfg.RepoDir, trimmed); err == nil {
			set[oid] = struct{}{}
		}
	}
	return set
}

// nextWaveEnd chooses an adaptive wave boundary: large 16,384-commit waves for
// commit-only historical ranges, and memory-bounded 64-commit waves whenever
// full tree+blob closure walking is active.
func nextWaveEnd(allCommits []gitwalk.OID, cursor int, closureCommits map[gitwalk.OID]struct{}, batchSize int) int {
	n := len(allCommits)
	if cursor >= n {
		return n
	}
	if closureCommits == nil {
		// --objects=all: small initial wave on root commit, moderate waves thereafter.
		wave := max(batchSize*2, 512)
		if cursor == 0 {
			wave = min(wave, 32)
		}
		return min(cursor+wave, n)
	}
	if _, inClosure := closureCommits[allCommits[cursor]]; inClosure {
		// Entering a fresh closure snapshot (root, octopus milestone, or live-window base):
		// isolate as a 1-commit wave so peak RAM stays strictly bounded to 1 full Linux tree (~1.5 GiB).
		prevInClosure := false
		if cursor > 0 {
			_, prevInClosure = closureCommits[allCommits[cursor-1]]
		}
		if !prevInClosure {
			return cursor + 1
		}
		// Consecutive closure commits (trailing live-window deltas) batch up to 64 commits/wave.
		limit := min(cursor+64, n)
		for i := cursor + 1; i < limit; i++ {
			if _, ok := closureCommits[allCommits[i]]; !ok {
				return i
			}
		}
		return limit
	}
	// Commit-only wave: advance up to 16,384 commits or until hitting the next closure milestone.
	limit := min(cursor+max(batchSize*32, 16384), n)
	for i := cursor + 1; i < limit; i++ {
		if _, inClosure := closureCommits[allCommits[i]]; inClosure {
			return i
		}
	}
	return limit
}

func runParallel(ctx context.Context, workers, total int, fn func(context.Context, int) error) error {
	if total == 0 {
		return nil
	}
	if workers < 1 {
		workers = 1
	}
	if workers > total {
		workers = total
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, min(total, workers*2))
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if runCtx.Err() != nil {
					return
				}
				if err := fn(runCtx, idx); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}

	for i := range total {
		select {
		case jobs <- i:
		case <-runCtx.Done():
			close(jobs)
			wg.Wait()
			errMu.Lock()
			err := firstErr
			errMu.Unlock()
			if err != nil {
				return err
			}
			return runCtx.Err()
		}
	}
	close(jobs)
	wg.Wait()
	return firstErr
}

func writeJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling %q: %v", path, err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return fmt.Errorf("writing %q: %v", tmp, err)
	}
	return os.Rename(tmp, path)
}
