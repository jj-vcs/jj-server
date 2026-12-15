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
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBatchWriteEncodeDecodeWireContract(t *testing.T) {
	fileOID := bytes.Repeat([]byte{0x11}, 20)
	symOID := bytes.Repeat([]byte{0x22}, 20)
	treeOID := bytes.Repeat([]byte{0x33}, 20)
	emptyTreeOID := []byte{
		0x4b, 0x82, 0x5d, 0xc6, 0x42, 0xcb, 0x6e, 0xb9, 0xa0, 0x60,
		0xe5, 0x4b, 0xf8, 0xd6, 0x92, 0x88, 0xfb, 0xee, 0x49, 0x04,
	}
	commitOID := bytes.Repeat([]byte{0x44}, 20)
	rawCommit := []byte("tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\nauthor Linus <torvalds@linux-foundation.org> 1113690036 -0700\ncommitter Linus <torvalds@linux-foundation.org> 1113690036 -0700\n\nLinux 2.6.12-rc2\n")

	items := []BatchItem{
		// Empty 0-byte file MUST still encode field #1 raw_content so oneof content is set.
		{Kind: BatchItemFile, RawContent: []byte{}, ExpectedID: fileOID},
		{Kind: BatchItemSymlink, SymlinkTarget: "../common/foo.h", ExpectedID: symOID},
		// Empty Git tree MUST still encode field #3 raw_git_tree with length 0.
		{Kind: BatchItemTree, RawGitTree: []byte{}, ExpectedID: emptyTreeOID},
		{Kind: BatchItemTree, RawGitTree: []byte("100644 README\x0012345678901234567890"), ExpectedID: treeOID},
		{Kind: BatchItemCommit, RawGitCommit: rawCommit, ExpectedID: commitOID},
	}

	wireBytes, err := EncodeBatchWriteRequest("linux-proj", "torvalds-linux", items)
	if err != nil {
		t.Fatalf("EncodeBatchWriteRequest() unexpected error: %v", err)
	}

	top, err := DecodeFields(wireBytes)
	if err != nil {
		t.Fatalf("DecodeFields(BatchWriteRequest) unexpected error: %v", err)
	}
	var gotProj, gotRepo string
	var gotItems [][]byte
	for _, f := range top {
		switch f.Number {
		case 1:
			gotProj = string(f.Bytes)
		case 2:
			gotRepo = string(f.Bytes)
		case 3:
			gotItems = append(gotItems, f.Bytes)
		}
	}
	if gotProj != "linux-proj" || gotRepo != "torvalds-linux" || len(gotItems) != len(items) {
		t.Fatalf("decoded request header = (%q, %q, %d items), want (linux-proj, torvalds-linux, %d items)",
			gotProj, gotRepo, len(gotItems), len(items))
	}

	// Verify item[0] empty file preserves field #1 raw_content presence.
	fileOneof, err := DecodeFields(gotItems[0])
	if err != nil || len(fileOneof) != 1 || fileOneof[0].Number != 1 {
		t.Fatalf("item[0] wrapper = (%v, %v), want field #1 (file)", fileOneof, err)
	}
	fileFields, err := DecodeFields(fileOneof[0].Bytes)
	if err != nil || len(fileFields) != 2 || fileFields[0].Number != 1 || len(fileFields[0].Bytes) != 0 || !bytes.Equal(fileFields[1].Bytes, fileOID) {
		t.Errorf("empty file fields = %+v (err=%v), want field #1 len=0 and field #3 expected_id", fileFields, err)
	}

	// Verify item[2] empty Git tree preserves field #3 raw_git_tree presence (CL 19 contract).
	emptyTreeOneof, err := DecodeFields(gotItems[2])
	if err != nil || len(emptyTreeOneof) != 1 || emptyTreeOneof[0].Number != 3 {
		t.Fatalf("item[2] wrapper = (%v, %v), want field #3 (tree)", emptyTreeOneof, err)
	}
	emptyTreeFields, err := DecodeFields(emptyTreeOneof[0].Bytes)
	if err != nil {
		t.Fatalf("DecodeFields(empty tree) error: %v", err)
	}
	sawRawGitTree := false
	for _, f := range emptyTreeFields {
		if f.Number == 3 && len(f.Bytes) == 0 {
			sawRawGitTree = true
		}
	}
	if !sawRawGitTree {
		t.Errorf("empty tree encoded fields %+v missing field #3 raw_git_tree presence", emptyTreeFields)
	}

	// Verify item[4] commit encodes field #3 raw_git_commit verbatim (CL 19 contract).
	commitOneof, err := DecodeFields(gotItems[4])
	if err != nil || len(commitOneof) != 1 || commitOneof[0].Number != 4 {
		t.Fatalf("item[4] wrapper = (%v, %v), want field #4 (commit)", commitOneof, err)
	}
	commitFields, err := DecodeFields(commitOneof[0].Bytes)
	if err != nil {
		t.Fatalf("DecodeFields(commit) error: %v", err)
	}
	var gotRawCommit []byte
	for _, f := range commitFields {
		if f.Number == 3 {
			gotRawCommit = f.Bytes
		}
	}
	if !bytes.Equal(gotRawCommit, rawCommit) {
		t.Errorf("commit field #3 raw_git_commit = %q, want %q", gotRawCommit, rawCommit)
	}
}

func TestFrameUnframeGRPCRoundTrip(t *testing.T) {
	msg1 := []byte("alpha")
	msg2 := []byte("beta-payload-12345")
	stream := append(FrameGRPC(msg1), FrameGRPC(msg2)...)
	got, err := UnframeGRPC(stream)
	if err != nil {
		t.Fatalf("UnframeGRPC() unexpected error: %v", err)
	}
	if len(got) != 2 || !bytes.Equal(got[0], msg1) || !bytes.Equal(got[1], msg2) {
		t.Errorf("UnframeGRPC() = %q, want [%q, %q]", got, msg1, msg2)
	}
}

func TestDecodeBatchWriteResponse(t *testing.T) {
	oid1 := bytes.Repeat([]byte{0xaa}, 20)
	oid2 := bytes.Repeat([]byte{0xbb}, 20)
	r1 := NewEncoder(32)
	r1.AppendBytes(3, oid1, true)
	r2 := NewEncoder(32)
	r2.AppendBytes(4, oid2, true)
	resp := NewEncoder(96)
	resp.AppendBytes(1, r1.Bytes(), true)
	resp.AppendBytes(1, r2.Bytes(), true)

	got, err := DecodeBatchWriteResponse(resp.Bytes())
	if err != nil {
		t.Fatalf("DecodeBatchWriteResponse() unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].Kind != BatchItemTree || !bytes.Equal(got[0].ID, oid1) || got[1].Kind != BatchItemCommit || !bytes.Equal(got[1].ID, oid2) {
		t.Errorf("DecodeBatchWriteResponse() = %+v, want tree+commit OIDs", got)
	}
}

func TestFileTokenSourceReloadsOnExpiry(t *testing.T) {
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte("tok-v1\n"), 0o600); err != nil {
		t.Fatalf("os.WriteFile() error: %v", err)
	}
	src := &FileTokenSource{Path: p, RefreshTTL: 10 * time.Millisecond}
	got1, err := src.Token(t.Context())
	if err != nil || got1 != "tok-v1" {
		t.Fatalf("FileTokenSource.Token() #1 = (%q, %v), want (tok-v1, nil)", got1, err)
	}
	if err := os.WriteFile(p, []byte("tok-v2\n"), 0o600); err != nil {
		t.Fatalf("os.WriteFile() update error: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	got2, err := src.Token(t.Context())
	if err != nil || got2 != "tok-v2" {
		t.Errorf("FileTokenSource.Token() #2 = (%q, %v), want (tok-v2, nil)", got2, err)
	}
}

func TestStatusErrorRetryableBlobStoreThrottle(t *testing.T) {
	tests := []struct {
		code int
		msg  string
		want bool
	}{
		{CodeInternal, "S3 PUT blobs/86/2b/x failed with HTTP 429 Too Many Requests: <Code>TooManyRequests</Code>", true},
		{CodeInternal, "S3 PUT failed with HTTP 503: <Code>SlowDown</Code>", true},
		{CodeInternal, "hash mismatch for object 862b5a75", false},
		{CodeInvalidArgument, "HTTP 429", false},
		{CodeUnavailable, "", true},
	}
	for _, tc := range tests {
		e := &StatusError{Method: "/jjserver.v1.StoreExt/BatchWrite", Code: tc.code, Message: tc.msg}
		if got := e.Retryable(); got != tc.want {
			t.Errorf("Retryable(code=%d, %q) = %v, want %v", tc.code, tc.msg, got, tc.want)
		}
	}
}
