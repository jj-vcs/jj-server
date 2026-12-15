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

// Package gitobj provides Git SHA-1 object hashing, commit/tree reference
// parsing, and jj-server repository key helpers.
package gitobj

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ObjectType matches Git packfile v2 object type numbers.
type ObjectType uint8

const (
	OBJCommit ObjectType = 1
	OBJTree   ObjectType = 2
	OBJBlob   ObjectType = 3
	OBJTag    ObjectType = 4
)

// OID is a 20-byte Git SHA-1 object ID.
type OID [20]byte

// EmptyTreeOID is the canonical Git SHA-1 for an empty tree ("tree 0\0").
var EmptyTreeOID = MustParseOID("4b825dc642cb6eb9a060e54bf8d69288fbee4904")

// EmptyBlobOID is the canonical Git SHA-1 for an empty blob ("blob 0\0").
var EmptyBlobOID = MustParseOID("e69de29bb2d1d6434b8b29ae775ad8c2e48c5391")

// Hex returns the lowercase 40-character hexadecimal representation of o.
func (o OID) Hex() string {
	return hex.EncodeToString(o[:])
}

// IsZero reports whether o is the all-zero OID.
func (o OID) IsZero() bool {
	var zero OID
	return o == zero
}

// ParseOID parses a 40-character hex SHA-1 string into an OID.
func ParseOID(s string) (OID, error) {
	var out OID
	trimmed := strings.TrimSpace(s)
	if len(trimmed) != 40 {
		return out, fmt.Errorf("invalid sha1 hex length %d (%q)", len(trimmed), s)
	}
	b, err := hex.DecodeString(trimmed)
	if err != nil {
		return out, fmt.Errorf("decode sha1 hex %q: %w", s, err)
	}
	copy(out[:], b)
	return out, nil
}

// MustParseOID panics if s is not a valid 40-char SHA-1 hex string.
func MustParseOID(s string) OID {
	o, err := ParseOID(s)
	if err != nil {
		panic(err)
	}
	return o
}

// OIDFromBytes converts a 20-byte slice into an OID.
func OIDFromBytes(b []byte) (OID, error) {
	var out OID
	if len(b) != 20 {
		return out, fmt.Errorf("invalid sha1 byte length %d (want 20)", len(b))
	}
	copy(out[:], b)
	return out, nil
}

// String returns the canonical Git object type name.
func (t ObjectType) String() string {
	switch t {
	case OBJCommit:
		return "commit"
	case OBJTree:
		return "tree"
	case OBJBlob:
		return "blob"
	case OBJTag:
		return "tag"
	default:
		return fmt.Sprintf("unknown(%d)", t)
	}
}

// CCKindToGitType maps cc_objects.kind to Git's packfile object type.
// Note that jj-server stores symlinks as kind="symlink" in cc_objects, which
// correspond to Git "blob" objects referenced by mode 120000 tree entries.
func CCKindToGitType(kind string) (ObjectType, error) {
	switch kind {
	case "commit":
		return OBJCommit, nil
	case "tree":
		return OBJTree, nil
	case "blob", "symlink":
		return OBJBlob, nil
	case "tag":
		return OBJTag, nil
	default:
		return 0, fmt.Errorf("unsupported cc_objects kind %q", kind)
	}
}

// HashObject computes Git's SHA-1 digest of "<type> <len>\0<body>".
func HashObject(objType ObjectType, body []byte) OID {
	h := sha1.New()
	var hdr [32]byte
	hSlice := append(hdr[:0], objType.String()...)
	hSlice = append(hSlice, ' ')
	hSlice = strconv.AppendInt(hSlice, int64(len(body)), 10)
	hSlice = append(hSlice, 0)
	_, _ = h.Write(hSlice)
	_, _ = h.Write(body)
	var out OID
	copy(out[:], h.Sum(nil))
	return out
}

// ComputeRepoKey returns sha256(repoID)[0:8] || repoID, matching jj-server's cc_repos.repo_key.
func ComputeRepoKey(repoID string) []byte {
	sum := sha256.Sum256([]byte(repoID))
	out := make([]byte, 8+len(repoID))
	copy(out[:8], sum[:8])
	copy(out[8:], repoID)
	return out
}

// CommitRefs holds the object references extracted from raw Git commit bytes.
type CommitRefs struct {
	Tree    OID
	Parents []OID
	JJTrees []OID
}

// ParseCommitRefs scans raw Git commit body bytes (without the "commit <len>\0" header)
// and extracts the primary tree OID, all parent commit OIDs (including octopus merges
// with arbitrary parent counts), and any jj:trees header OIDs.
func ParseCommitRefs(body []byte) (CommitRefs, error) {
	var refs CommitRefs
	hasTree := false

	pos := 0
	for pos < len(body) {
		nl := bytes.IndexByte(body[pos:], '\n')
		var line []byte
		if nl < 0 {
			line = body[pos:]
			pos = len(body)
		} else {
			line = body[pos : pos+nl]
			pos += nl + 1
		}
		if len(line) == 0 {
			// Blank line terminates commit headers.
			break
		}
		if line[0] == ' ' {
			// Multi-line continuation header (e.g., gpgsig, mergetag, jj:conflict-labels).
			continue
		}
		switch {
		case bytes.HasPrefix(line, []byte("tree ")):
			oid, err := ParseOID(string(line[5:]))
			if err != nil {
				return refs, fmt.Errorf("parse commit tree header: %w", err)
			}
			refs.Tree = oid
			hasTree = true
		case bytes.HasPrefix(line, []byte("parent ")):
			oid, err := ParseOID(string(line[7:]))
			if err != nil {
				return refs, fmt.Errorf("parse commit parent header: %w", err)
			}
			if !oid.IsZero() {
				refs.Parents = append(refs.Parents, oid)
			}
		case bytes.HasPrefix(line, []byte("jj:trees ")):
			for _, tok := range bytes.Fields(line[9:]) {
				oid, err := ParseOID(string(tok))
				if err != nil {
					return refs, fmt.Errorf("parse commit jj:trees header: %w", err)
				}
				if !oid.IsZero() {
					refs.JJTrees = append(refs.JJTrees, oid)
				}
			}
		}
	}

	if !hasTree {
		return refs, errors.New("raw git commit missing required 'tree' header")
	}
	return refs, nil
}

// ParseTreeEntries parses raw binary Git tree body bytes ("<mode> <name>\0<20-byte-oid>")
// into child subtree OIDs and child blob/symlink OIDs. Mode 160000 gitlinks are skipped
// because submodules are not local objects in the repository ODB.
func ParseTreeEntries(body []byte) (trees []OID, blobs []OID, err error) {
	pos := 0
	for pos < len(body) {
		sp := bytes.IndexByte(body[pos:], ' ')
		if sp <= 0 {
			return nil, nil, fmt.Errorf("corrupt git tree at offset %d: missing mode space", pos)
		}
		modeStr := string(body[pos : pos+sp])
		modeOct, parseErr := strconv.ParseUint(modeStr, 8, 32)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("corrupt git tree at offset %d: invalid octal mode %q", pos, modeStr)
		}
		pos += sp + 1

		nul := bytes.IndexByte(body[pos:], 0)
		if nul <= 0 {
			return nil, nil, fmt.Errorf("corrupt git tree at offset %d: missing entry name NUL", pos)
		}
		pos += nul + 1

		if pos+20 > len(body) {
			return nil, nil, fmt.Errorf("corrupt git tree at offset %d: truncated 20-byte OID", pos)
		}
		var oid OID
		copy(oid[:], body[pos:pos+20])
		pos += 20

		switch {
		case modeOct == 0o040000:
			trees = append(trees, oid)
		case modeOct == 0o160000:
			// Gitlink submodule: intentionally not an object in this ODB.
		case modeOct == 0o120000 || (modeOct&0o170000) == 0o100000:
			blobs = append(blobs, oid)
		default:
			return nil, nil, fmt.Errorf("unsupported git tree entry mode %q", modeStr)
		}
	}
	return trees, blobs, nil
}
