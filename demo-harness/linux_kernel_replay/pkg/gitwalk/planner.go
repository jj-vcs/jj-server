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
	"context"
	"fmt"
	"slices"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

// WaveOptions bounds batch sizing, Spanner mutation budgets, and optional selective
// tree/blob closure scoping during wave planning.
type WaveOptions struct {
	MaxBatchItems          int
	MaxBatchBytes          int64
	ChunkThresholdBytes    int64
	MaxTreeEntriesPerBatch int
	// ClosureCommits, when non-nil (--objects=window-closure), restricts recursive
	// tree/blob/symlink ingestion to commits in this set while still uploading 100%
	// of all commits verbatim via raw_git_commit. When nil (--objects=all), every
	// commit's full tree and blob closure is walked and uploaded.
	ClosureCommits map[OID]struct{}
}

// DefaultWaveOptions returns safe production bounds matching jj-server StoreExt and Spanner limits.
func DefaultWaveOptions() WaveOptions {
	return WaveOptions{
		MaxBatchItems:          512,
		MaxBatchBytes:          16 << 20,
		ChunkThresholdBytes:    4 << 20,
		MaxTreeEntriesPerBatch: 1500,
	}
}

func (o WaveOptions) normalized() WaveOptions {
	def := DefaultWaveOptions()
	if o.MaxBatchItems <= 0 || o.MaxBatchItems > 1024 {
		o.MaxBatchItems = def.MaxBatchItems
	}
	if o.MaxBatchBytes <= 0 {
		o.MaxBatchBytes = def.MaxBatchBytes
	}
	if o.ChunkThresholdBytes <= 0 {
		o.ChunkThresholdBytes = def.ChunkThresholdBytes
	}
	if o.MaxTreeEntriesPerBatch <= 0 {
		o.MaxTreeEntriesPerBatch = def.MaxTreeEntriesPerBatch
	}
	return o
}

// LargeBlobWork describes one blob exceeding ChunkThresholdBytes that must be uploaded
// via InitiateChunkedFileWrite -> WriteFileChunk -> FinalizeChunkedFileWrite.
type LargeBlobWork struct {
	OID  OID
	Path string
	Data []byte
}

// BatchGroup pairs one StoreExt.BatchWrite item slice with the exact OIDs it uploads
// so the caller marks OIDs as persisted strictly AFTER the RPC succeeds.
type BatchGroup struct {
	Items        []grpcwire.BatchItem
	BlobOIDs     []OID
	SymlinkOIDs  []OID
	TreeOIDs     []OID
	CommitOIDs   []OID
	PayloadBytes int64
}

// WavePlan holds strictly dependency-ordered upload work for one wave of Git commits:
// 1. ChunkedBlobs (> 4 MiB)
// 2. BlobAndSymlinkBatches (<= 4 MiB inline blobs + symlinks)
// 3. TreeBatches (raw_git_tree verbatim, bottom-up deduplicated)
// 4. CommitBatches (raw_git_commit verbatim, strictly topological order)
type WavePlan struct {
	ChunkedBlobs          []LargeBlobWork
	BlobAndSymlinkBatches []BatchGroup
	TreeBatches           []BatchGroup
	CommitBatches         []BatchGroup
	SkippedCommits        int
	GitlinkRefsSkipped    int
	UniqueBlobs           int
	UniqueSymlinks        int
	UniqueTrees           int
	UniqueCommits         int
	TotalPayloadBytes     int64
}

type queuedTree struct {
	oid        OID
	raw        []byte
	entryCount int
}

// PlanWave walks commitOIDs (in topological order) against fetcher and dedup,
// deduplicating every unique blob, symlink, tree, and commit so each object is
// uploaded once across the full Linux kernel history.
func PlanWave(ctx context.Context, commitOIDs []OID, fetcher ObjectFetcher, dedup *DedupStore, opts WaveOptions) (*WavePlan, error) {
	var blobsUploaded, symlinksUploaded, treesUploaded, commitsUploaded *OIDSet
	if dedup != nil {
		blobsUploaded = dedup.Blobs
		symlinksUploaded = dedup.Symlinks
		treesUploaded = dedup.Trees
		commitsUploaded = dedup.Commits
	}
	opts = opts.normalized()
	plan := &WavePlan{}

	// 1. Filter out already-persisted commits while preserving strict topological order.
	// Commits previously uploaded commit-only that later enter opts.ClosureCommits are
	// still fetched to walk any unseen trees/blobs without re-uploading the commit object.
	pendingCommits := make([]OID, 0, len(commitOIDs))
	waveCommits := make(map[OID]struct{}, len(commitOIDs))
	alreadyUploadedCommits := make(map[OID]struct{})
	for _, oid := range commitOIDs {
		if commitsUploaded != nil && commitsUploaded.Contains(oid) {
			if opts.ClosureCommits == nil || !isSeen(opts.ClosureCommits, oid) {
				plan.SkippedCommits++
				continue
			}
			alreadyUploadedCommits[oid] = struct{}{}
		}
		if _, dup := waveCommits[oid]; dup {
			continue
		}
		waveCommits[oid] = struct{}{}
		pendingCommits = append(pendingCommits, oid)
	}
	if len(pendingCommits) == 0 {
		return plan, nil
	}

	rawCommits, err := fetcher.FetchBatch(ctx, pendingCommits)
	if err != nil {
		return nil, fmt.Errorf("fetching %d commit objects: %v", len(pendingCommits), err)
	}

	// 2. Parse commits and collect unseen root trees.
	waveTrees := make(map[OID]struct{}, len(rawCommits)*2)
	var treeFrontier []OID
	treePaths := make(map[OID]string)

	for _, obj := range rawCommits {
		if obj.Type != "commit" {
			return nil, fmt.Errorf("expected commit object for %s, got %q", obj.OID.Hex(), obj.Type)
		}
		parsed, pErr := ParseRawGitCommit(obj.Data)
		if pErr != nil {
			return nil, fmt.Errorf("parsing commit %s: %v", obj.OID.Hex(), pErr)
		}
		walkTree := opts.ClosureCommits == nil || isSeen(opts.ClosureCommits, obj.OID)
		if walkTree && (treesUploaded == nil || !treesUploaded.Contains(parsed.Tree)) && !isSeen(waveTrees, parsed.Tree) {
			waveTrees[parsed.Tree] = struct{}{}
			treeFrontier = append(treeFrontier, parsed.Tree)
			treePaths[parsed.Tree] = ""
		}
	}

	// 3. Breadth-first recursive walk over all unseen Git trees in this wave.
	var collectedTrees []queuedTree
	waveBlobs := make(map[OID]string)
	waveSymlinks := make(map[OID]string)

	for len(treeFrontier) > 0 {
		batch := treeFrontier
		treeFrontier = nil

		// Chunk cat-file reads so single-wave frontier fetches stay memory-bounded.
		const catChunk = 2048
		for start := 0; start < len(batch); start += catChunk {
			end := min(start+catChunk, len(batch))
			rawTrees, fErr := fetcher.FetchBatch(ctx, batch[start:end])
			if fErr != nil {
				return nil, fmt.Errorf("fetching %d tree objects: %v", end-start, fErr)
			}
			for _, obj := range rawTrees {
				if obj.Type != "tree" {
					return nil, fmt.Errorf("expected tree object for %s, got %q", obj.OID.Hex(), obj.Type)
				}
				entries, pErr := ParseRawGitTree(obj.Data)
				if pErr != nil {
					return nil, fmt.Errorf("parsing tree %s: %v", obj.OID.Hex(), pErr)
				}
				collectedTrees = append(collectedTrees, queuedTree{
					oid:        obj.OID,
					raw:        obj.Data,
					entryCount: len(entries),
				})
				basePath := treePaths[obj.OID]
				for _, e := range entries {
					entryPath := e.Name
					if basePath != "" {
						entryPath = basePath + "/" + e.Name
					}
					switch e.Kind {
					case EntryTree:
						if (treesUploaded == nil || !treesUploaded.Contains(e.OID)) && !isSeen(waveTrees, e.OID) {
							waveTrees[e.OID] = struct{}{}
							treeFrontier = append(treeFrontier, e.OID)
							treePaths[e.OID] = entryPath
						}
					case EntryFile, EntryExecutable:
						if blobsUploaded != nil && blobsUploaded.Contains(e.OID) {
							continue
						}
						if _, dup := waveBlobs[e.OID]; !dup {
							waveBlobs[e.OID] = entryPath
						}
					case EntrySymlink:
						if symlinksUploaded != nil && symlinksUploaded.Contains(e.OID) {
							continue
						}
						if _, dup := waveSymlinks[e.OID]; !dup {
							waveSymlinks[e.OID] = entryPath
						}
					case EntryGitlink:
						// Gitlink submodule entries reference commits in external repos, not local blobs/trees.
						plan.GitlinkRefsSkipped++
					}
				}
			}
		}
	}

	// 4. Fetch unseen blobs and split into chunked (> ChunkThresholdBytes) vs inline BatchWrite groups.
	blobOIDs := make([]OID, 0, len(waveBlobs))
	for oid := range waveBlobs {
		blobOIDs = append(blobOIDs, oid)
	}
	slices.SortFunc(blobOIDs, compareOID)

	var curBlobGroup BatchGroup
	flushBlobGroup := func() {
		if len(curBlobGroup.Items) == 0 {
			return
		}
		plan.BlobAndSymlinkBatches = append(plan.BlobAndSymlinkBatches, curBlobGroup)
		curBlobGroup = BatchGroup{}
	}

	const blobFetchChunk = 1024
	for start := 0; start < len(blobOIDs); start += blobFetchChunk {
		end := min(start+blobFetchChunk, len(blobOIDs))
		rawBlobs, fErr := fetcher.FetchBatch(ctx, blobOIDs[start:end])
		if fErr != nil {
			return nil, fmt.Errorf("fetching %d blob objects: %v", end-start, fErr)
		}
		for _, obj := range rawBlobs {
			if obj.Type != "blob" {
				return nil, fmt.Errorf("expected blob object for %s, got %q", obj.OID.Hex(), obj.Type)
			}
			sz := int64(len(obj.Data))
			plan.UniqueBlobs++
			plan.TotalPayloadBytes += sz
			if sz > opts.ChunkThresholdBytes {
				plan.ChunkedBlobs = append(plan.ChunkedBlobs, LargeBlobWork{
					OID:  obj.OID,
					Path: waveBlobs[obj.OID],
					Data: obj.Data,
				})
				continue
			}
			if len(curBlobGroup.Items) >= opts.MaxBatchItems || (len(curBlobGroup.Items) > 0 && curBlobGroup.PayloadBytes+sz > opts.MaxBatchBytes) {
				flushBlobGroup()
			}
			curBlobGroup.Items = append(curBlobGroup.Items, grpcwire.BatchItem{
				Kind:       grpcwire.BatchItemFile,
				RawContent: obj.Data,
				ExpectedID: obj.OID.Bytes(),
			})
			curBlobGroup.BlobOIDs = append(curBlobGroup.BlobOIDs, obj.OID)
			curBlobGroup.PayloadBytes += sz
		}
	}

	// 5. Fetch unseen symlinks (mode 120000 -> BatchWriteSymlinkItem).
	symlinkOIDs := make([]OID, 0, len(waveSymlinks))
	for oid := range waveSymlinks {
		symlinkOIDs = append(symlinkOIDs, oid)
	}
	slices.SortFunc(symlinkOIDs, compareOID)

	for start := 0; start < len(symlinkOIDs); start += blobFetchChunk {
		end := min(start+blobFetchChunk, len(symlinkOIDs))
		rawSyms, fErr := fetcher.FetchBatch(ctx, symlinkOIDs[start:end])
		if fErr != nil {
			return nil, fmt.Errorf("fetching %d symlink objects: %v", end-start, fErr)
		}
		for _, obj := range rawSyms {
			sz := int64(len(obj.Data))
			plan.UniqueSymlinks++
			plan.TotalPayloadBytes += sz
			if len(curBlobGroup.Items) >= opts.MaxBatchItems || (len(curBlobGroup.Items) > 0 && curBlobGroup.PayloadBytes+sz > opts.MaxBatchBytes) {
				flushBlobGroup()
			}
			curBlobGroup.Items = append(curBlobGroup.Items, grpcwire.BatchItem{
				Kind:          grpcwire.BatchItemSymlink,
				SymlinkTarget: string(obj.Data),
				ExpectedID:    obj.OID.Bytes(),
			})
			curBlobGroup.SymlinkOIDs = append(curBlobGroup.SymlinkOIDs, obj.OID)
			curBlobGroup.PayloadBytes += sz
		}
	}
	flushBlobGroup()

	// 6. Pack unseen trees bottom-up (reverse BFS order) respecting item count, bytes, and entry budget.
	slices.Reverse(collectedTrees)
	var curTreeGroup BatchGroup
	curTreeEntries := 0
	flushTreeGroup := func() {
		if len(curTreeGroup.Items) == 0 {
			return
		}
		plan.TreeBatches = append(plan.TreeBatches, curTreeGroup)
		curTreeGroup = BatchGroup{}
		curTreeEntries = 0
	}
	for _, tr := range collectedTrees {
		sz := int64(len(tr.raw))
		plan.UniqueTrees++
		plan.TotalPayloadBytes += sz
		exceedsCount := len(curTreeGroup.Items) >= opts.MaxBatchItems
		exceedsBytes := len(curTreeGroup.Items) > 0 && curTreeGroup.PayloadBytes+sz > opts.MaxBatchBytes
		exceedsEntries := len(curTreeGroup.Items) > 0 && curTreeEntries+tr.entryCount > opts.MaxTreeEntriesPerBatch
		if exceedsCount || exceedsBytes || exceedsEntries {
			flushTreeGroup()
		}
		rawBytes := tr.raw
		if rawBytes == nil {
			rawBytes = []byte{}
		}
		curTreeGroup.Items = append(curTreeGroup.Items, grpcwire.BatchItem{
			Kind:       grpcwire.BatchItemTree,
			RawGitTree: rawBytes,
			ExpectedID: tr.oid.Bytes(),
		})
		curTreeGroup.TreeOIDs = append(curTreeGroup.TreeOIDs, tr.oid)
		curTreeGroup.PayloadBytes += sz
		curTreeEntries += tr.entryCount
	}
	flushTreeGroup()

	// 7. Pack commits strictly in topological order.
	var curCommitGroup BatchGroup
	flushCommitGroup := func() {
		if len(curCommitGroup.Items) == 0 {
			return
		}
		plan.CommitBatches = append(plan.CommitBatches, curCommitGroup)
		curCommitGroup = BatchGroup{}
	}
	for _, obj := range rawCommits {
		if isSeen(alreadyUploadedCommits, obj.OID) {
			plan.SkippedCommits++
			continue
		}
		sz := int64(len(obj.Data))
		plan.UniqueCommits++
		plan.TotalPayloadBytes += sz
		if len(curCommitGroup.Items) >= opts.MaxBatchItems || (len(curCommitGroup.Items) > 0 && curCommitGroup.PayloadBytes+sz > opts.MaxBatchBytes) {
			flushCommitGroup()
		}
		curCommitGroup.Items = append(curCommitGroup.Items, grpcwire.BatchItem{
			Kind:         grpcwire.BatchItemCommit,
			RawGitCommit: obj.Data,
			ExpectedID:   obj.OID.Bytes(),
		})
		curCommitGroup.CommitOIDs = append(curCommitGroup.CommitOIDs, obj.OID)
		curCommitGroup.PayloadBytes += sz
	}
	flushCommitGroup()

	return plan, nil
}

func isSeen(m map[OID]struct{}, oid OID) bool {
	_, ok := m[oid]
	return ok
}

func compareOID(a, b OID) int {
	for i := range 20 {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
