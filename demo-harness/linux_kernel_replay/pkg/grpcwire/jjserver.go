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

package grpcwire

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
)

// ObjectFormat mirrors jjserver.v1.ObjectFormat.
const (
	ObjectFormatUnspecified uint64 = 0
	ObjectFormatSHA1        uint64 = 1
	ObjectFormatSHA256      uint64 = 2
)

// BatchWriteItemKind identifies the variant inside jjserver.v1.BatchWriteItem.
type BatchWriteItemKind int

const (
	BatchItemFile BatchWriteItemKind = iota + 1
	BatchItemSymlink
	BatchItemTree
	BatchItemCommit
)

// BatchItem represents a single write item in StoreExt.BatchWrite.
//
// Wire contract matches CL 19 (proto/jjserver/v1/store_ext.proto):
//   - File: BatchWriteFileItem{raw_content=1 | upload_key=2, expected_id=3}
//   - Symlink: BatchWriteSymlinkItem{target=1, expected_id=2}
//   - Tree: BatchWriteTreeItem{entries=1, expected_id=2, raw_git_tree=3}
//   - Commit: BatchWriteCommitItem{commit=1, expected_id=2, raw_git_commit=3}
type BatchItem struct {
	Kind       BatchWriteItemKind
	ExpectedID []byte

	// File fields (inline RawContent or chunked UploadKey).
	RawContent []byte
	UploadKey  string

	// Symlink field.
	SymlinkTarget string

	// Verbatim Git tree/commit payloads (WITHOUT "<kind> <len>\0" prefix).
	// A non-nil empty slice on RawGitTree encodes field #3 with length 0 (empty Git tree).
	RawGitTree   []byte
	RawGitCommit []byte
}

// BatchResult holds one positional result from StoreExt.BatchWriteResponse.
type BatchResult struct {
	Kind BatchWriteItemKind
	ID   []byte
}

// RegisterProjectResponse holds decoded fields from Admin.RegisterProject.
type RegisterProjectResponse struct {
	ProjectID       string
	ObjectFormat    uint64
	Created         bool
	CreatedAtUnixMs int64
}

// EnsureRepositoryResponse holds decoded fields from StoreExt.EnsureRepository.
type EnsureRepositoryResponse struct {
	ProjectID    string
	RepoID       string
	ObjectFormat uint64
	Created      bool
}

// ChunkedUploadSession holds decoded fields from StoreExt.InitiateChunkedFileWrite.
type ChunkedUploadSession struct {
	UploadKey     string
	MaxChunkBytes uint64
	MaxChunks     uint32
}

// FinalizedChunkedFile holds decoded fields from StoreExt.FinalizeChunkedFileWrite.
type FinalizedChunkedFile struct {
	FileID    []byte
	SizeBytes uint64
	SHA256    []byte
}

// ReconcileOpHeadsResponse holds decoded fields from StoreExt.ReconcileOpHeads.
type ReconcileOpHeadsResponse struct {
	OpHeadID        []byte
	Reconciled      bool
	MergedHeadCount uint32
}

// ReadCommitResult holds decoded fields from commit_store.backend.BackendService/ReadCommit.
type ReadCommitResult struct {
	CommitID        []byte
	ChangeID        []byte
	ParentCommitIDs [][]byte
	RootTreeIDs     [][]byte
	Description     string
}

// OpenWorkspaceResponse holds decoded fields from jjserver.v1.Workspaces/OpenWorkspace.
type OpenWorkspaceResponse struct {
	WorkspaceID string
	WCCommitID  string
	WCChangeID  string
	OperationID string
	TreeID      string
}

// WorkspacesTreeEntry holds one entry from jjserver.v1.Workspaces/ReadTree.
type WorkspacesTreeEntry struct {
	Name          string
	Kind          uint64
	ObjectID      string
	SizeBytes     uint64
	Executable    bool
	SymlinkTarget string
}

// ReadTreeResult holds decoded fields from jjserver.v1.Workspaces/ReadTree.
type ReadTreeResult struct {
	TreeID  string
	Entries []WorkspacesTreeEntry
}

// EncodeBatchWriteRequest encodes a jjserver.v1.BatchWriteRequest message.
func EncodeBatchWriteRequest(projectID, repoID string, items []BatchItem) ([]byte, error) {
	est := 64 + len(items)*64
	for _, it := range items {
		est += len(it.RawContent) + len(it.RawGitTree) + len(it.RawGitCommit) + len(it.SymlinkTarget)
	}
	req := NewEncoder(est)
	req.AppendString(1, projectID, false)
	req.AppendString(2, repoID, false)

	itemEnc := NewEncoder(256)
	subEnc := NewEncoder(256)
	for i, it := range items {
		itemEnc.Reset()
		subEnc.Reset()
		switch it.Kind {
		case BatchItemFile:
			if it.UploadKey != "" {
				subEnc.AppendString(2, it.UploadKey, true)
			} else {
				// Always encode raw_content (even 0-byte empty file) so oneof content is present.
				subEnc.AppendBytes(1, it.RawContent, true)
			}
			if len(it.ExpectedID) > 0 {
				subEnc.AppendBytes(3, it.ExpectedID, true)
			}
			itemEnc.AppendBytes(1, subEnc.Bytes(), true)
		case BatchItemSymlink:
			subEnc.AppendString(1, it.SymlinkTarget, true)
			if len(it.ExpectedID) > 0 {
				subEnc.AppendBytes(2, it.ExpectedID, true)
			}
			itemEnc.AppendBytes(2, subEnc.Bytes(), true)
		case BatchItemTree:
			if len(it.ExpectedID) > 0 {
				subEnc.AppendBytes(2, it.ExpectedID, true)
			}
			if it.RawGitTree == nil {
				return nil, fmt.Errorf("batch item %d (tree) missing RawGitTree payload", i)
			}
			// Explicit presence for proto3 optional bytes raw_git_tree = 3 (including empty tree b"").
			subEnc.AppendBytes(3, it.RawGitTree, true)
			itemEnc.AppendBytes(3, subEnc.Bytes(), true)
		case BatchItemCommit:
			if len(it.ExpectedID) > 0 {
				subEnc.AppendBytes(2, it.ExpectedID, true)
			}
			if len(it.RawGitCommit) == 0 {
				return nil, fmt.Errorf("batch item %d (commit) missing RawGitCommit payload", i)
			}
			subEnc.AppendBytes(3, it.RawGitCommit, true)
			itemEnc.AppendBytes(4, subEnc.Bytes(), true)
		default:
			return nil, fmt.Errorf("batch item %d has unsupported kind %d", i, it.Kind)
		}
		req.AppendBytes(3, itemEnc.Bytes(), true)
	}
	return req.Bytes(), nil
}

// DecodeBatchWriteResponse decodes a jjserver.v1.BatchWriteResponse message.
func DecodeBatchWriteResponse(raw []byte) ([]BatchResult, error) {
	top, err := DecodeFields(raw)
	if err != nil {
		return nil, fmt.Errorf("decoding BatchWriteResponse: %v", err)
	}
	var out []BatchResult
	for _, f := range top {
		if f.Number != 1 || f.Type != wireBytes {
			continue
		}
		sub, sErr := DecodeFields(f.Bytes)
		if sErr != nil {
			return nil, fmt.Errorf("decoding BatchWriteResult: %v", sErr)
		}
		var res BatchResult
		for _, sf := range sub {
			if sf.Type != wireBytes {
				continue
			}
			switch sf.Number {
			case 1:
				res = BatchResult{Kind: BatchItemFile, ID: append([]byte(nil), sf.Bytes...)}
			case 2:
				res = BatchResult{Kind: BatchItemSymlink, ID: append([]byte(nil), sf.Bytes...)}
			case 3:
				res = BatchResult{Kind: BatchItemTree, ID: append([]byte(nil), sf.Bytes...)}
			case 4:
				res = BatchResult{Kind: BatchItemCommit, ID: append([]byte(nil), sf.Bytes...)}
			}
		}
		out = append(out, res)
	}
	return out, nil
}

// RegisterProject invokes jjserver.v1.Admin/RegisterProject.
func (c *Client) RegisterProject(ctx context.Context, projectID string, format uint64) (RegisterProjectResponse, error) {
	enc := NewEncoder(64)
	enc.AppendString(1, projectID, false)
	enc.AppendVarint(2, format, false)
	raw, err := c.Unary(ctx, "/jjserver.v1.Admin/RegisterProject", enc.Bytes())
	if err != nil {
		return RegisterProjectResponse{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return RegisterProjectResponse{}, err
	}
	var out RegisterProjectResponse
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.ProjectID = string(f.Bytes)
		case 2:
			out.ObjectFormat = f.Varint
		case 3:
			out.Created = f.Varint != 0
		case 4:
			out.CreatedAtUnixMs = int64(f.Varint)
		}
	}
	return out, nil
}

// EnsureRepository invokes jjserver.v1.StoreExt/EnsureRepository.
func (c *Client) EnsureRepository(ctx context.Context, projectID, repoID string) (EnsureRepositoryResponse, error) {
	enc := NewEncoder(64)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/EnsureRepository", enc.Bytes())
	if err != nil {
		return EnsureRepositoryResponse{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return EnsureRepositoryResponse{}, err
	}
	var out EnsureRepositoryResponse
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.ProjectID = string(f.Bytes)
		case 2:
			out.RepoID = string(f.Bytes)
		case 3:
			out.ObjectFormat = f.Varint
		case 4:
			out.Created = f.Varint != 0
		}
	}
	return out, nil
}

// BatchWrite invokes jjserver.v1.StoreExt/BatchWrite.
func (c *Client) BatchWrite(ctx context.Context, projectID, repoID string, items []BatchItem) ([]BatchResult, error) {
	reqBytes, err := EncodeBatchWriteRequest(projectID, repoID, items)
	if err != nil {
		return nil, err
	}
	respBytes, err := c.Unary(ctx, "/jjserver.v1.StoreExt/BatchWrite", reqBytes)
	if err != nil {
		return nil, err
	}
	return DecodeBatchWriteResponse(respBytes)
}

// InitiateChunkedFileWrite invokes jjserver.v1.StoreExt/InitiateChunkedFileWrite.
func (c *Client) InitiateChunkedFileWrite(ctx context.Context, projectID, repoID, path string) (ChunkedUploadSession, error) {
	enc := NewEncoder(128)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, path, false)
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/InitiateChunkedFileWrite", enc.Bytes())
	if err != nil {
		return ChunkedUploadSession{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return ChunkedUploadSession{}, err
	}
	var out ChunkedUploadSession
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.UploadKey = string(f.Bytes)
		case 2:
			out.MaxChunkBytes = f.Varint
		case 3:
			out.MaxChunks = uint32(f.Varint)
		}
	}
	if out.UploadKey == "" {
		return ChunkedUploadSession{}, fmt.Errorf("InitiateChunkedFileWrite returned empty upload_key")
	}
	return out, nil
}

// WriteFileChunk invokes jjserver.v1.StoreExt/WriteFileChunk.
func (c *Client) WriteFileChunk(ctx context.Context, projectID, repoID, uploadKey string, offset uint64, content []byte) (uint64, error) {
	enc := NewEncoder(128 + len(content))
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, uploadKey, false)
	enc.AppendVarint(4, offset, false)
	enc.AppendBytes(5, content, true)
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/WriteFileChunk", enc.Bytes())
	if err != nil {
		return 0, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return 0, err
	}
	for _, f := range fields {
		if f.Number == 1 {
			return f.Varint, nil
		}
	}
	return 0, nil
}

// FinalizeChunkedFileWrite invokes jjserver.v1.StoreExt/FinalizeChunkedFileWrite.
func (c *Client) FinalizeChunkedFileWrite(ctx context.Context, projectID, repoID, uploadKey string, expectedID []byte) (FinalizedChunkedFile, error) {
	enc := NewEncoder(128)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, uploadKey, false)
	if len(expectedID) > 0 {
		enc.AppendBytes(4, expectedID, true)
	}
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/FinalizeChunkedFileWrite", enc.Bytes())
	if err != nil {
		return FinalizedChunkedFile{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return FinalizedChunkedFile{}, err
	}
	var out FinalizedChunkedFile
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.FileID = append([]byte(nil), f.Bytes...)
		case 2:
			out.SizeBytes = f.Varint
		case 3:
			out.SHA256 = append([]byte(nil), f.Bytes...)
		}
	}
	return out, nil
}

// AbortChunkedFileWrite invokes jjserver.v1.StoreExt/AbortChunkedFileWrite.
func (c *Client) AbortChunkedFileWrite(ctx context.Context, projectID, repoID, uploadKey string) error {
	enc := NewEncoder(128)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, uploadKey, false)
	_, err := c.Unary(ctx, "/jjserver.v1.StoreExt/AbortChunkedFileWrite", enc.Bytes())
	return err
}

// UploadLargeBlob performs InitiateChunkedFileWrite -> WriteFileChunk (<= 1 MiB) ->
// FinalizeChunkedFileWrite for blobs exceeding the 4 MiB inline threshold.
func (c *Client) UploadLargeBlob(ctx context.Context, projectID, repoID, path string, data, expectedID []byte) (FinalizedChunkedFile, error) {
	sess, err := c.InitiateChunkedFileWrite(ctx, projectID, repoID, path)
	if err != nil {
		return FinalizedChunkedFile{}, err
	}
	chunkSize := int(sess.MaxChunkBytes)
	if chunkSize <= 0 || chunkSize > 1<<20 {
		chunkSize = 1 << 20
	}
	for off := 0; off < len(data); off += chunkSize {
		end := min(off+chunkSize, len(data))
		if _, wErr := c.WriteFileChunk(ctx, projectID, repoID, sess.UploadKey, uint64(off), data[off:end]); wErr != nil {
			_ = c.AbortChunkedFileWrite(context.WithoutCancel(ctx), projectID, repoID, sess.UploadKey)
			return FinalizedChunkedFile{}, fmt.Errorf("chunk offset %d: %v", off, wErr)
		}
	}
	fin, err := c.FinalizeChunkedFileWrite(ctx, projectID, repoID, sess.UploadKey, expectedID)
	if err != nil {
		_ = c.AbortChunkedFileWrite(context.WithoutCancel(ctx), projectID, repoID, sess.UploadKey)
		return FinalizedChunkedFile{}, err
	}
	return fin, nil
}

// GetOpHeads invokes commit_store.op_store.OpStoreService/GetOpHeads.
func (c *Client) GetOpHeads(ctx context.Context, repoID string) ([][]byte, error) {
	enc := NewEncoder(64)
	enc.AppendString(1, repoID, false)
	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/GetOpHeads", enc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, f := range fields {
		if f.Number == 1 && f.Type == wireBytes {
			out = append(out, append([]byte(nil), f.Bytes...))
		}
	}
	return out, nil
}

// ReconcileOpHeads invokes jjserver.v1.StoreExt/ReconcileOpHeads.
func (c *Client) ReconcileOpHeads(ctx context.Context, projectID, repoID string) (ReconcileOpHeadsResponse, error) {
	enc := NewEncoder(64)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/ReconcileOpHeads", enc.Bytes())
	if err != nil {
		return ReconcileOpHeadsResponse{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return ReconcileOpHeadsResponse{}, err
	}
	var out ReconcileOpHeadsResponse
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.OpHeadID = append([]byte(nil), f.Bytes...)
		case 2:
			out.Reconciled = f.Varint != 0
		case 3:
			out.MergedHeadCount = uint32(f.Varint)
		}
	}
	return out, nil
}

// ReadCommit invokes commit_store.backend.BackendService/ReadCommit.
func (c *Client) ReadCommit(ctx context.Context, repoID string, commitID []byte) (ReadCommitResult, error) {
	enc := NewEncoder(64)
	enc.AppendString(1, repoID, false)
	enc.AppendBytes(2, commitID, false)
	raw, err := c.Unary(ctx, "/commit_store.backend.BackendService/ReadCommit", enc.Bytes())
	if err != nil {
		return ReadCommitResult{}, err
	}
	top, err := DecodeFields(raw)
	if err != nil {
		return ReadCommitResult{}, err
	}
	var out ReadCommitResult
	for _, tf := range top {
		if tf.Number != 1 || tf.Type != wireBytes {
			continue
		}
		cFields, cErr := DecodeFields(tf.Bytes)
		if cErr != nil {
			return ReadCommitResult{}, cErr
		}
		for _, cf := range cFields {
			switch cf.Number {
			case 1:
				out.CommitID = append([]byte(nil), cf.Bytes...)
			case 2:
				out.ChangeID = append([]byte(nil), cf.Bytes...)
			case 3:
				out.ParentCommitIDs = append(out.ParentCommitIDs, append([]byte(nil), cf.Bytes...))
			case 4:
				out.RootTreeIDs = append(out.RootTreeIDs, append([]byte(nil), cf.Bytes...))
			case 5:
				out.Description = string(cf.Bytes)
			}
		}
	}
	return out, nil
}

// OpenWorkspace invokes jjserver.v1.Workspaces/OpenWorkspace.
func (c *Client) OpenWorkspace(ctx context.Context, projectID, repoID, name, baseCommitHex string) (OpenWorkspaceResponse, error) {
	enc := NewEncoder(128)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, name, false)
	enc.AppendString(4, baseCommitHex, false)
	raw, err := c.Unary(ctx, "/jjserver.v1.Workspaces/OpenWorkspace", enc.Bytes())
	if err != nil {
		return OpenWorkspaceResponse{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return OpenWorkspaceResponse{}, err
	}
	var out OpenWorkspaceResponse
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.WorkspaceID = string(f.Bytes)
		case 2:
			out.WCCommitID = string(f.Bytes)
		case 3:
			out.WCChangeID = string(f.Bytes)
		case 4:
			out.OperationID = string(f.Bytes)
		case 5:
			out.TreeID = string(f.Bytes)
		}
	}
	return out, nil
}

// CloseWorkspace invokes jjserver.v1.Workspaces/CloseWorkspace.
func (c *Client) CloseWorkspace(ctx context.Context, workspaceID string) error {
	enc := NewEncoder(64)
	enc.AppendString(1, workspaceID, false)
	_, err := c.Unary(ctx, "/jjserver.v1.Workspaces/CloseWorkspace", enc.Bytes())
	return err
}

// ReadTree invokes jjserver.v1.Workspaces/ReadTree.
func (c *Client) ReadTree(ctx context.Context, projectID, treeHex string) (ReadTreeResult, error) {
	enc := NewEncoder(96)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, strings.ToLower(strings.TrimSpace(treeHex)), false)
	raw, err := c.Unary(ctx, "/jjserver.v1.Workspaces/ReadTree", enc.Bytes())
	if err != nil {
		return ReadTreeResult{}, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return ReadTreeResult{}, err
	}
	var out ReadTreeResult
	for _, f := range fields {
		switch f.Number {
		case 1:
			out.TreeID = string(f.Bytes)
		case 2:
			eFields, eErr := DecodeFields(f.Bytes)
			if eErr != nil {
				return ReadTreeResult{}, eErr
			}
			var entry WorkspacesTreeEntry
			for _, ef := range eFields {
				switch ef.Number {
				case 1:
					entry.Name = string(ef.Bytes)
				case 2:
					entry.Kind = ef.Varint
				case 3:
					entry.ObjectID = string(ef.Bytes)
				case 4:
					entry.SizeBytes = ef.Varint
				case 5:
					entry.Executable = ef.Varint != 0
				case 6:
					entry.SymlinkTarget = string(ef.Bytes)
				}
			}
			out.Entries = append(out.Entries, entry)
		}
	}
	return out, nil
}

// ReadBlob invokes the server-streaming jjserver.v1.Workspaces/ReadBlob RPC and
// reassembles the streamed payload.
func (c *Client) ReadBlob(ctx context.Context, projectID, objectHex string, offset, length uint64) ([]byte, uint64, error) {
	enc := NewEncoder(96)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, strings.ToLower(strings.TrimSpace(objectHex)), false)
	enc.AppendVarint(3, offset, false)
	enc.AppendVarint(4, length, false)
	frames, err := c.ServerStream(ctx, "/jjserver.v1.Workspaces/ReadBlob", enc.Bytes())
	if err != nil {
		return nil, 0, err
	}
	var out []byte
	var totalSize uint64
	for _, frame := range frames {
		fields, fErr := DecodeFields(frame)
		if fErr != nil {
			return nil, 0, fErr
		}
		for _, f := range fields {
			switch f.Number {
			case 1:
				out = append(out, f.Bytes...)
			case 2:
				totalSize = f.Varint
			}
		}
	}
	return out, totalSize, nil
}

// ResolveCommitPrefix invokes jjserver.v1.StoreExt/ResolveCommitPrefix.
func (c *Client) ResolveCommitPrefix(ctx context.Context, projectID, repoID, prefixHex string) (string, bool, error) {
	enc := NewEncoder(96)
	enc.AppendString(1, projectID, false)
	enc.AppendString(2, repoID, false)
	enc.AppendString(3, strings.ToLower(strings.TrimSpace(prefixHex)), false)
	raw, err := c.Unary(ctx, "/jjserver.v1.StoreExt/ResolveCommitPrefix", enc.Bytes())
	if err != nil {
		return "", false, err
	}
	fields, err := DecodeFields(raw)
	if err != nil {
		return "", false, err
	}
	for _, f := range fields {
		switch f.Number {
		case 1:
			return hex.EncodeToString(f.Bytes), true, nil
		case 2:
			return "", false, fmt.Errorf("prefix %q is ambiguous", prefixHex)
		case 3:
			return "", false, nil
		}
	}
	return "", false, nil
}
