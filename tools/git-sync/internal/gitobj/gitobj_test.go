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

package gitobj

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestHashObjectAndKinds(t *testing.T) {
	if got := HashObject(OBJTree, nil); got != EmptyTreeOID {
		t.Fatalf("empty tree hash = %s, want %s", got.Hex(), EmptyTreeOID.Hex())
	}
	if got := HashObject(OBJBlob, nil); got != EmptyBlobOID {
		t.Fatalf("empty blob hash = %s, want %s", got.Hex(), EmptyBlobOID.Hex())
	}
	if typ, err := CCKindToGitType("symlink"); err != nil || typ != OBJBlob {
		t.Fatalf("CCKindToGitType(symlink) = (%v, %v), want (OBJBlob, nil)", typ, err)
	}
	if _, err := CCKindToGitType("unknown"); err == nil {
		t.Fatalf("expected error for unknown kind")
	}
}

func TestParseCommitRefsOctopusAndMultilineHeaders(t *testing.T) {
	treeHex := EmptyTreeOID.Hex()
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "tree %s\n", treeHex)
	wantParents := make([]OID, 32)
	for i := range wantParents {
		var oid OID
		oid[0] = byte(i + 1)
		oid[19] = byte(i + 1)
		wantParents[i] = oid
		fmt.Fprintf(&buf, "parent %s\n", oid.Hex())
	}
	jjTree1 := MustParseOID(strings.Repeat("1", 40))
	jjTree2 := MustParseOID(strings.Repeat("2", 40))
	buf.WriteString("author Test <test@jjserver.dev> 1700000000 +0000\n")
	buf.WriteString("committer Test <test@jjserver.dev> 1700000000 +0000\n")
	buf.WriteString("gpgsig -----BEGIN PGP SIGNATURE-----\n \n parent ffffffffffffffffffffffffffffffffffffffff\n -----END PGP SIGNATURE-----\n")
	fmt.Fprintf(&buf, "jj:trees %s %s\n", jjTree1.Hex(), jjTree2.Hex())
	buf.WriteString("\nCommit message mentioning\nparent 0123456789012345678901234567890123456789\n")

	refs, err := ParseCommitRefs(buf.Bytes())
	if err != nil {
		t.Fatalf("ParseCommitRefs: %v", err)
	}
	if refs.Tree != EmptyTreeOID {
		t.Fatalf("Tree = %s, want %s", refs.Tree.Hex(), EmptyTreeOID.Hex())
	}
	if len(refs.Parents) != 32 {
		t.Fatalf("Parents len = %d, want 32", len(refs.Parents))
	}
	for i, p := range wantParents {
		if refs.Parents[i] != p {
			t.Fatalf("parent[%d] = %s, want %s", i, refs.Parents[i].Hex(), p.Hex())
		}
	}
	if len(refs.JJTrees) != 2 || refs.JJTrees[0] != jjTree1 || refs.JJTrees[1] != jjTree2 {
		t.Fatalf("JJTrees = %v, want [%s %s]", refs.JJTrees, jjTree1.Hex(), jjTree2.Hex())
	}
}

func TestParseTreeEntriesModesAndGitlinkSkip(t *testing.T) {
	fileOID := MustParseOID(strings.Repeat("1", 40))
	execOID := MustParseOID(strings.Repeat("2", 40))
	symOID := MustParseOID(strings.Repeat("3", 40))
	dirOID := MustParseOID(strings.Repeat("4", 40))
	submodOID := MustParseOID(strings.Repeat("5", 40))

	var tree bytes.Buffer
	appendEntry := func(mode, name string, oid OID) {
		tree.WriteString(mode)
		tree.WriteByte(' ')
		tree.WriteString(name)
		tree.WriteByte(0)
		tree.Write(oid[:])
	}
	appendEntry("100644", "a.txt", fileOID)
	appendEntry("40000", "dir", dirOID)
	appendEntry("120000", "link", symOID)
	appendEntry("100755", "run.sh", execOID)
	appendEntry("160000", "submodule", submodOID)

	trees, blobs, err := ParseTreeEntries(tree.Bytes())
	if err != nil {
		t.Fatalf("ParseTreeEntries: %v", err)
	}
	if len(trees) != 1 || trees[0] != dirOID {
		t.Fatalf("trees = %v, want [%s]", trees, dirOID.Hex())
	}
	if len(blobs) != 3 || blobs[0] != fileOID || blobs[1] != symOID || blobs[2] != execOID {
		t.Fatalf("blobs = %v, want [file sym exec]", blobs)
	}
}
