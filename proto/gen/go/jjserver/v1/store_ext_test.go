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

package jjserverv1_test

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

func TestStoreExtServiceDescAndRawGitBatchWriteRoundTrip(t *testing.T) {
	if got := jjserverv1.StoreExt_ServiceDesc.ServiceName; got != "jjserver.v1.StoreExt" {
		t.Fatalf("ServiceName = %q, want jjserver.v1.StoreExt", got)
	}
	wantMethods := map[string]bool{
		"EnsureRepository":         false,
		"ReconcileOpHeads":         false,
		"BatchWrite":               false,
		"ResolveCommitPrefix":      false,
		"ResolveOperationPrefix":   false,
		"InitiateChunkedFileWrite": false,
		"WriteFileChunk":           false,
		"FinalizeChunkedFileWrite": false,
		"AbortChunkedFileWrite":    false,
	}
	for _, m := range jjserverv1.StoreExt_ServiceDesc.Methods {
		if _, ok := wantMethods[m.MethodName]; !ok {
			t.Errorf("unexpected StoreExt method %q", m.MethodName)
		}
		wantMethods[m.MethodName] = true
	}
	for name, seen := range wantMethods {
		if !seen {
			t.Errorf("missing StoreExt method %q", name)
		}
	}

	rawTree := append([]byte("160000 sub\x00"), bytes.Repeat([]byte{0x55}, 20)...)
	rawCommit := []byte("tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\nauthor A <a@b> 0 +0000\ncommitter A <a@b> 0 +0000\n\ninitial\n")
	expectedTreeID := bytes.Repeat([]byte{0x11}, 20)
	expectedCommitID := bytes.Repeat([]byte{0x22}, 20)

	req := &jjserverv1.BatchWriteRequest{
		ProjectId: "linux-replay",
		RepoId:    "linux-replay-main",
		Items: []*jjserverv1.BatchWriteItem{
			{
				Item: &jjserverv1.BatchWriteItem_Tree{
					Tree: &jjserverv1.BatchWriteTreeItem{
						ExpectedId: expectedTreeID,
						RawGitTree: rawTree,
					},
				},
			},
			{
				Item: &jjserverv1.BatchWriteItem_Commit{
					Commit: &jjserverv1.BatchWriteCommitItem{
						ExpectedId:   expectedCommitID,
						RawGitCommit: rawCommit,
					},
				},
			},
			// Backwards-compatible structured items with raw_git_* omitted.
			{
				Item: &jjserverv1.BatchWriteItem_Tree{
					Tree: &jjserverv1.BatchWriteTreeItem{
						Entries: []*backendpb.TreeEntry{
							{
								Name: "README.md",
								Value: &backendpb.TreeValue{
									Value: &backendpb.TreeValue_File{
										File: &backendpb.File{Id: bytes.Repeat([]byte{0x33}, 20)},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	wire, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("proto.Marshal(BatchWriteRequest): %v", err)
	}
	var got jjserverv1.BatchWriteRequest
	if err := proto.Unmarshal(wire, &got); err != nil {
		t.Fatalf("proto.Unmarshal(BatchWriteRequest): %v", err)
	}
	if !proto.Equal(req, &got) {
		t.Fatalf("BatchWriteRequest round-trip mismatch")
	}
	if !bytes.Equal(got.Items[0].GetTree().GetRawGitTree(), rawTree) {
		t.Fatalf("RawGitTree mismatch")
	}
	if !bytes.Equal(got.Items[1].GetCommit().GetRawGitCommit(), rawCommit) {
		t.Fatalf("RawGitCommit mismatch")
	}
	if got.Items[2].GetTree().GetRawGitTree() != nil {
		t.Fatalf("expected nil RawGitTree on structured BatchWriteTreeItem")
	}
}
