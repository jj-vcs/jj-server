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

package proto_test

import (
	"bytes"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

func assertServiceMethods(t *testing.T, desc grpc.ServiceDesc, wantService string, wantMethods []string, wantStreams []string) {
	t.Helper()
	if desc.ServiceName != wantService {
		t.Fatalf("service name = %q, want %q", desc.ServiceName, wantService)
	}
	gotMethods := make(map[string]bool, len(desc.Methods))
	for _, m := range desc.Methods {
		gotMethods[m.MethodName] = true
	}
	for _, want := range wantMethods {
		if !gotMethods[want] {
			t.Errorf("service %s missing unary method %q (got %v)", wantService, want, gotMethods)
		}
	}
	if len(desc.Methods) != len(wantMethods) {
		t.Errorf("service %s unary method count = %d, want %d", wantService, len(desc.Methods), len(wantMethods))
	}

	gotStreams := make(map[string]bool, len(desc.Streams))
	for _, s := range desc.Streams {
		gotStreams[s.StreamName] = true
	}
	for _, want := range wantStreams {
		if !gotStreams[want] {
			t.Errorf("service %s missing stream method %q (got %v)", wantService, want, gotStreams)
		}
	}
	if len(desc.Streams) != len(wantStreams) {
		t.Errorf("service %s stream method count = %d, want %d", wantService, len(desc.Streams), len(wantStreams))
	}
}

func TestGRPCServiceDescriptors(t *testing.T) {
	assertServiceMethods(t, backendpb.BackendService_ServiceDesc, "commit_store.backend.BackendService",
		[]string{
			"RegisterRepository",
			"ReadCommit",
			"WriteCommit",
			"ReadTree",
			"WriteTree",
			"WriteFile",
			"ReadSymlink",
			"WriteSymlink",
		},
		[]string{"ReadFile"},
	)

	assertServiceMethods(t, opstorepb.OpStoreService_ServiceDesc, "commit_store.op_store.OpStoreService",
		[]string{
			"ReadOperation",
			"WriteOperation",
			"ReadView",
			"WriteView",
			"GetOpHeads",
			"UpdateOpHeads",
		},
		nil,
	)

	assertServiceMethods(t, jjserverv1.Workspaces_ServiceDesc, "jjserver.v1.Workspaces",
		[]string{
			"OpenWorkspace",
			"WriteChanges",
			"RunActions",
			"Query",
			"Checkout",
			"CloseWorkspace",
			"ReadTree",
		},
		[]string{"ReadBlob"},
	)

	assertServiceMethods(t, jjserverv1.Admin_ServiceDesc, "jjserver.v1.Admin",
		[]string{
			"RegisterProject",
			"DeleteRepository",
			"MirrorTree",
			"GetStats",
		},
		nil,
	)

	assertServiceMethods(t, jjserverv1.Provenance_ServiceDesc, "jjserver.v1.Provenance",
		[]string{
			"RecordEntityContext",
			"CreateAssociation",
			"GetCommitProvenance",
		},
		nil,
	)

	assertServiceMethods(t, buildv1.Builds_ServiceDesc, "jjserver.build.v1.Builds",
		[]string{
			"Warm",
			"Test",
			"Build",
		},
		nil,
	)
}

func TestProtoreflectFileDescriptors(t *testing.T) {
	files := []struct {
		fd      protoreflect.FileDescriptor
		wantPkg protoreflect.FullName
	}{
		{backendpb.File_commit_store_backend_proto, "commit_store.backend"},
		{opstorepb.File_commit_store_op_store_proto, "commit_store.op_store"},
		{jjserverv1.File_jjserver_v1_workspaces_proto, "jjserver.v1"},
		{jjserverv1.File_jjserver_v1_admin_proto, "jjserver.v1"},
		{jjserverv1.File_jjserver_v1_provenance_proto, "jjserver.v1"},
		{buildv1.File_jjserver_build_v1_builds_proto, "jjserver.build.v1"},
	}
	for _, tc := range files {
		if tc.fd == nil {
			t.Fatalf("nil FileDescriptor for package %s", tc.wantPkg)
		}
		if tc.fd.Package() != tc.wantPkg {
			t.Errorf("file %s package = %s, want %s", tc.fd.Path(), tc.fd.Package(), tc.wantPkg)
		}
	}
}

func TestWorkspacesAllActionsRoundTrip(t *testing.T) {
	req := &jjserverv1.RunActionsRequest{
		WorkspaceId: "demo-workload-actor-1/default",
		MinSeq:      99,
		Actions: []*jjserverv1.Action{
			{Action: &jjserverv1.Action_New{New: &jjserverv1.NewAction{ParentRevisions: []string{"main"}, Message: "new", NoEdit: true}}},
			{Action: &jjserverv1.Action_Commit{Commit: &jjserverv1.CommitAction{Message: "commit", Paths: []string{"a.py"}}}},
			{Action: &jjserverv1.Action_Describe{Describe: &jjserverv1.DescribeAction{Revision: "@", Message: "desc"}}},
			{Action: &jjserverv1.Action_Edit{Edit: &jjserverv1.EditAction{Revision: "@-"}}},
			{Action: &jjserverv1.Action_Rebase{Rebase: &jjserverv1.RebaseAction{Sources: []string{"@"}, Destinations: []string{"main"}, SkipEmptied: true}}},
			{Action: &jjserverv1.Action_Squash{Squash: &jjserverv1.SquashAction{Sources: []string{"@"}, Destination: "@-", Message: "sq"}}},
			{Action: &jjserverv1.Action_Abandon{Abandon: &jjserverv1.AbandonAction{Revisions: []string{"abc"}}}},
			{Action: &jjserverv1.Action_Restore{Restore: &jjserverv1.RestoreAction{FromRevision: "@-", IntoRevision: "@", Paths: []string{"a.py"}}}},
			{Action: &jjserverv1.Action_BookmarkSet{BookmarkSet: &jjserverv1.BookmarkSetAction{Name: "main", Revision: "@-", AllowBackwards: true}}},
			{Action: &jjserverv1.Action_Merge{Merge: &jjserverv1.MergeAction{ParentRevisions: []string{"c1", "c2"}, Message: "Merge 2 heads", BookmarkName: "main"}}},
		},
	}

	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("proto.Marshal(RunActionsRequest): %v", err)
	}
	var got jjserverv1.RunActionsRequest
	if err := proto.Unmarshal(raw, &got); err != nil {
		t.Fatalf("proto.Unmarshal(RunActionsRequest): %v", err)
	}
	if !proto.Equal(req, &got) {
		t.Fatalf("RunActionsRequest round-trip mismatch: got %+v, want %+v", &got, req)
	}

	wc := &jjserverv1.WriteChangesRequest{
		WorkspaceId: "demo-workload-actor-1/default",
		FirstSeq:    1,
		Changes: []*jjserverv1.ChangeEntry{
			{
				Path:    "shop/currency/currency.py",
				Kind:    jjserverv1.ChangeKind_CHANGE_KIND_FILE,
				Content: []byte("print('ok')\n"),
				Seq:     1,
			},
		},
	}
	wcBytes, err := proto.Marshal(wc)
	if err != nil {
		t.Fatalf("proto.Marshal(WriteChangesRequest): %v", err)
	}
	var wcGot jjserverv1.WriteChangesRequest
	if err := proto.Unmarshal(wcBytes, &wcGot); err != nil {
		t.Fatalf("proto.Unmarshal(WriteChangesRequest): %v", err)
	}
	if !bytes.Equal(wcGot.GetChanges()[0].GetContent(), []byte("print('ok')\n")) {
		t.Fatalf("ChangeEntry content mismatch")
	}

	rtResp := &jjserverv1.ReadTreeResponse{
		TreeId: "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
		Entries: []*jjserverv1.TreeEntry{
			{
				Name:       "run.sh",
				Kind:       jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_EXECUTABLE,
				ObjectId:   "3b18e512dba79e4c8300dd08aeb37f8e728b8dad",
				SizeBytes:  12,
				Executable: true,
			},
			{
				Name:          "latest",
				Kind:          jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_SYMLINK,
				ObjectId:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				SizeBytes:     6,
				SymlinkTarget: "run.sh",
			},
			{
				Name:     "sub",
				Kind:     jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE,
				ObjectId: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			},
		},
	}
	rtBytes, err := proto.Marshal(rtResp)
	if err != nil {
		t.Fatalf("proto.Marshal(ReadTreeResponse): %v", err)
	}
	var rtGot jjserverv1.ReadTreeResponse
	if err := proto.Unmarshal(rtBytes, &rtGot); err != nil {
		t.Fatalf("proto.Unmarshal(ReadTreeResponse): %v", err)
	}
	if !proto.Equal(rtResp, &rtGot) {
		t.Fatalf("ReadTreeResponse round-trip mismatch")
	}

	rbReq := &jjserverv1.ReadBlobRequest{
		ProjectId: "demo-workload",
		ObjectId:  "3b18e512dba79e4c8300dd08aeb37f8e728b8dad",
		Offset:    4,
		Length:    8,
	}
	rbBytes, err := proto.Marshal(rbReq)
	if err != nil {
		t.Fatalf("proto.Marshal(ReadBlobRequest): %v", err)
	}
	var rbGot jjserverv1.ReadBlobRequest
	if err := proto.Unmarshal(rbBytes, &rbGot); err != nil {
		t.Fatalf("proto.Unmarshal(ReadBlobRequest): %v", err)
	}
	if !proto.Equal(rbReq, &rbGot) {
		t.Fatalf("ReadBlobRequest round-trip mismatch")
	}

	rbResp := &jjserverv1.ReadBlobResponse{
		Chunk:     []byte("world\n"),
		TotalSize: 12,
		Eof:       true,
	}
	rbRespBytes, err := proto.Marshal(rbResp)
	if err != nil {
		t.Fatalf("proto.Marshal(ReadBlobResponse): %v", err)
	}
	var rbRespGot jjserverv1.ReadBlobResponse
	if err := proto.Unmarshal(rbRespBytes, &rbRespGot); err != nil {
		t.Fatalf("proto.Unmarshal(ReadBlobResponse): %v", err)
	}
	if !proto.Equal(rbResp, &rbRespGot) {
		t.Fatalf("ReadBlobResponse round-trip mismatch")
	}
}

func TestAdminAndProvenanceRoundTrip(t *testing.T) {
	reg := &jjserverv1.RegisterProjectRequest{
		ProjectId:    "demo-workload",
		ObjectFormat: jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1,
	}
	regBytes, err := proto.Marshal(reg)
	if err != nil {
		t.Fatalf("proto.Marshal(RegisterProjectRequest): %v", err)
	}
	var regGot jjserverv1.RegisterProjectRequest
	if err := proto.Unmarshal(regBytes, &regGot); err != nil {
		t.Fatalf("proto.Unmarshal(RegisterProjectRequest): %v", err)
	}
	if regGot.GetObjectFormat() != jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1 {
		t.Fatalf("ObjectFormat = %v, want SHA1", regGot.GetObjectFormat())
	}

	prov := &jjserverv1.GetCommitProvenanceResponse{
		EntityUri: "projects/demo-workload/commits/deadbeef",
		Entities: []*jjserverv1.Entity{
			{
				EntityUri:     "projects/demo-workload/commits/deadbeef",
				Kind:          jjserverv1.EntityKind_ENTITY_KIND_COMMIT,
				ProjectId:     "demo-workload",
				RetentionDays: 60,
			},
		},
		Contexts: []*jjserverv1.EntityContext{
			{
				EntityUri:   "projects/demo-workload/commits/deadbeef",
				ContextId:   "ctx-01",
				ContextType: jjserverv1.ContextType_CONTEXT_TYPE_VERIFY_TEST_RESULT,
				Json:        `{"passed":true}`,
				ActorSub:    "actor/jj-server-agents/t01",
				ActorUid:    "uid-1",
			},
		},
		Associations: []*jjserverv1.EntityAssociation{
			{
				SourceUri:       "projects/demo-workload/commits/deadbeef",
				TargetUri:       "tasks/t01",
				AssociationType: jjserverv1.AssociationType_ASSOCIATION_TYPE_AUTHORED_BY,
			},
		},
	}
	provBytes, err := proto.Marshal(prov)
	if err != nil {
		t.Fatalf("proto.Marshal(GetCommitProvenanceResponse): %v", err)
	}
	var provGot jjserverv1.GetCommitProvenanceResponse
	if err := proto.Unmarshal(provBytes, &provGot); err != nil {
		t.Fatalf("proto.Unmarshal(GetCommitProvenanceResponse): %v", err)
	}
	if !proto.Equal(prov, &provGot) {
		t.Fatalf("GetCommitProvenanceResponse round-trip mismatch")
	}
}
