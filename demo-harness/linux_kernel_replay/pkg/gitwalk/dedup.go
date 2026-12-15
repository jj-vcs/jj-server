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
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Object kind tags stored in the compact binary uploaded_oids.bin log.
const (
	KindTagBlob    byte = 'B'
	KindTagSymlink byte = 'S'
	KindTagTree    byte = 'T'
	KindTagCommit  byte = 'C'
)

type oidTail [19]byte

type oidShard struct {
	mu sync.RWMutex
	m  map[oidTail]struct{}
}

// OIDSet is a 256-way sharded concurrency-safe deduplication set of 20-byte Git OIDs.
// Sharding by oid[0] eliminates global lock contention across 48+ ingestion workers while
// keeping memory compact (~35-40 bytes per unique OID, ~400 MiB for all ~12M Linux objects).
type OIDSet struct {
	shards [256]oidShard
	count  atomic.Int64
}

// NewOIDSet allocates a sharded OIDSet with optional initial capacity hint across all shards.
func NewOIDSet(expectedEntries int) *OIDSet {
	s := &OIDSet{}
	perShard := expectedEntries / 256
	if perShard < 16 {
		perShard = 16
	}
	for i := range s.shards {
		s.shards[i].m = make(map[oidTail]struct{}, perShard)
	}
	return s
}

func splitOID(oid OID) (byte, oidTail) {
	var tail oidTail
	copy(tail[:], oid[1:])
	return oid[0], tail
}

// Contains reports whether oid is already in the set.
func (s *OIDSet) Contains(oid OID) bool {
	b, tail := splitOID(oid)
	sh := &s.shards[b]
	sh.mu.RLock()
	_, ok := sh.m[tail]
	sh.mu.RUnlock()
	return ok
}

// Add inserts oid into the set, returning true if it was newly added.
func (s *OIDSet) Add(oid OID) bool {
	b, tail := splitOID(oid)
	sh := &s.shards[b]
	sh.mu.Lock()
	_, exists := sh.m[tail]
	if !exists {
		sh.m[tail] = struct{}{}
	}
	sh.mu.Unlock()
	if !exists {
		s.count.Add(1)
		return true
	}
	return false
}

// AddBatch inserts all OIDs in batch and returns the number newly added.
func (s *OIDSet) AddBatch(oids []OID) int {
	added := 0
	for _, oid := range oids {
		if s.Add(oid) {
			added++
		}
	}
	return added
}

// Len returns the total number of unique OIDs stored across all shards.
func (s *OIDSet) Len() int64 {
	return s.count.Load()
}

// CheckpointState records durable resume progress in --out-dir/checkpoint.json.
type CheckpointState struct {
	SchemaVersion        string `json:"schema_version"`
	Backend              string `json:"backend"`
	ProjectID            string `json:"project_id"`
	RepoID               string `json:"repo_id"`
	LastCommitIndex      int    `json:"last_commit_index"`
	LastCommitOID        string `json:"last_commit_oid"`
	CommitsIngested      int64  `json:"commits_ingested"`
	TreesIngested        int64  `json:"trees_ingested"`
	BlobsIngested        int64  `json:"blobs_ingested"`
	SymlinksIngested     int64  `json:"symlinks_ingested"`
	ChunkedBlobsIngested int64  `json:"chunked_blobs_ingested"`
	BytesIngested        int64  `json:"bytes_ingested"`
	UpdatedAt            string `json:"updated_at"`
}

// DedupStore combines four sharded OIDSets (blobs, symlinks, trees, commits) with
// an append-only 21-byte binary persistence log and JSON checkpoint under outDir.
type DedupStore struct {
	Blobs    *OIDSet
	Symlinks *OIDSet
	Trees    *OIDSet
	Commits  *OIDSet

	dir            string
	checkpointPath string
	oidLogPath     string

	logMu   sync.Mutex
	logFile *os.File
	logBuf  *bufio.Writer
}

// OpenDedupStore opens or resumes a DedupStore in outDir, replaying any existing
// uploaded_oids.bin records into the four sharded OIDSets.
func OpenDedupStore(outDir string, expectedCommits int) (*DedupStore, CheckpointState, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, CheckpointState{}, fmt.Errorf("creating checkpoint dir %q: %v", outDir, err)
	}
	if expectedCommits < 1024 {
		expectedCommits = 1024
	}
	ds := &DedupStore{
		Blobs:          NewOIDSet(expectedCommits * 3),
		Symlinks:       NewOIDSet(max(expectedCommits/32, 4096)),
		Trees:          NewOIDSet(expectedCommits * 4),
		Commits:        NewOIDSet(expectedCommits),
		dir:            outDir,
		checkpointPath: filepath.Join(outDir, "checkpoint.json"),
		oidLogPath:     filepath.Join(outDir, "uploaded_oids.bin"),
	}

	var state CheckpointState
	if raw, err := os.ReadFile(ds.checkpointPath); err == nil {
		if uErr := json.Unmarshal(raw, &state); uErr != nil {
			return nil, CheckpointState{}, fmt.Errorf("decoding checkpoint %q: %v", ds.checkpointPath, uErr)
		}
	}

	if err := ds.replayOIDLog(); err != nil {
		return nil, CheckpointState{}, err
	}

	f, err := os.OpenFile(ds.oidLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, CheckpointState{}, fmt.Errorf("opening oid log %q: %v", ds.oidLogPath, err)
	}
	ds.logFile = f
	ds.logBuf = bufio.NewWriterSize(f, 256*1024)
	return ds, state, nil
}

func (d *DedupStore) replayOIDLog() error {
	f, err := os.Open(d.oidLogPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("reading oid log %q: %v", d.oidLogPath, err)
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 1<<20)
	var rec [21]byte
	for {
		_, err := io.ReadFull(r, rec[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			// Ignore trailing partial record if previous process crashed mid-write.
			return nil
		}
		if err != nil {
			return fmt.Errorf("replaying oid log %q: %v", d.oidLogPath, err)
		}
		var oid OID
		copy(oid[:], rec[1:21])
		switch rec[0] {
		case KindTagBlob:
			d.Blobs.Add(oid)
		case KindTagSymlink:
			d.Symlinks.Add(oid)
		case KindTagTree:
			d.Trees.Add(oid)
		case KindTagCommit:
			d.Commits.Add(oid)
		}
	}
}

// MarkUploaded records a slice of persisted OIDs of the given kind tag in both memory
// and the buffered binary log.
func (d *DedupStore) MarkUploaded(kindTag byte, oids []OID) error {
	if len(oids) == 0 {
		return nil
	}
	var target *OIDSet
	switch kindTag {
	case KindTagBlob:
		target = d.Blobs
	case KindTagSymlink:
		target = d.Symlinks
	case KindTagTree:
		target = d.Trees
	case KindTagCommit:
		target = d.Commits
	default:
		return fmt.Errorf("unknown kind tag %q", kindTag)
	}

	var newlyAdded []OID
	for _, oid := range oids {
		if target.Add(oid) {
			newlyAdded = append(newlyAdded, oid)
		}
	}
	if len(newlyAdded) == 0 {
		return nil
	}

	d.logMu.Lock()
	defer d.logMu.Unlock()
	if d.logBuf == nil {
		return nil
	}
	var rec [21]byte
	rec[0] = kindTag
	for _, oid := range newlyAdded {
		copy(rec[1:21], oid[:])
		if _, err := d.logBuf.Write(rec[:]); err != nil {
			return fmt.Errorf("appending oid log: %v", err)
		}
	}
	return nil
}

// SaveCheckpoint flushes buffered OID log entries and atomically updates checkpoint.json.
func (d *DedupStore) SaveCheckpoint(state CheckpointState) error {
	d.logMu.Lock()
	if d.logBuf != nil {
		if err := d.logBuf.Flush(); err != nil {
			d.logMu.Unlock()
			return fmt.Errorf("flushing oid log: %v", err)
		}
	}
	d.logMu.Unlock()

	state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling checkpoint: %v", err)
	}
	tmpPath := d.checkpointPath + ".tmp"
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return fmt.Errorf("writing temp checkpoint %q: %v", tmpPath, err)
	}
	if err := os.Rename(tmpPath, d.checkpointPath); err != nil {
		return fmt.Errorf("renaming checkpoint %q: %v", d.checkpointPath, err)
	}
	return nil
}

// Close flushes and closes the underlying binary OID log file.
func (d *DedupStore) Close() error {
	d.logMu.Lock()
	defer d.logMu.Unlock()
	var firstErr error
	if d.logBuf != nil {
		if err := d.logBuf.Flush(); err != nil {
			firstErr = err
		}
		d.logBuf = nil
	}
	if d.logFile != nil {
		if err := d.logFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		d.logFile = nil
	}
	return firstErr
}
