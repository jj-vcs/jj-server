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

// Package gitwalk streams real Git commit graphs from a local bare torvalds/linux
// repository, parses raw binary Git trees and raw Git commits verbatim, maintains
// a compact sharded 20-byte OID deduplication set with crash-safe checkpointing,
// and plans dependency-ordered ingestion waves for StoreExt.BatchWrite.
package gitwalk

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// OID is a 20-byte SHA-1 Git object identifier.
type OID [20]byte

// EmptyTreeOID is the canonical Git SHA-1 digest of an empty tree (4b825dc642cb6eb9a060e54bf8d69288fbee4904).
var EmptyTreeOID = OID{
	0x4b, 0x82, 0x5d, 0xc6, 0x42, 0xcb, 0x6e, 0xb9, 0xa0, 0x60,
	0xe5, 0x4b, 0xf8, 0xd6, 0x92, 0x88, 0xfb, 0xee, 0x49, 0x04,
}

// ParseOIDHex decodes a 40-character hexadecimal SHA-1 OID.
func ParseOIDHex(s string) (OID, error) {
	var out OID
	trimmed := strings.TrimSpace(s)
	if len(trimmed) != 40 {
		return out, fmt.Errorf("git SHA-1 hex %q has length %d, want 40", trimmed, len(trimmed))
	}
	n, err := hex.Decode(out[:], []byte(trimmed))
	if err != nil || n != 20 {
		return out, fmt.Errorf("invalid git SHA-1 hex %q: %v", trimmed, err)
	}
	return out, nil
}

// Hex returns the canonical 40-character lowercase hexadecimal string for o.
func (o OID) Hex() string {
	return hex.EncodeToString(o[:])
}

// Bytes returns a fresh 20-byte slice copy of o.
func (o OID) Bytes() []byte {
	b := make([]byte, 20)
	copy(b, o[:])
	return b
}

// IsZero reports whether all 20 bytes of o are zero.
func (o OID) IsZero() bool {
	return o == OID{}
}

// ComputeGitObjectSHA1 computes Git's canonical SHA-1 digest for "<kind> <len>\0<body>".
func ComputeGitObjectSHA1(kind string, body []byte) OID {
	h := sha1.New()
	header := fmt.Sprintf("%s %d\x00", kind, len(body))
	_, _ = h.Write([]byte(header))
	_, _ = h.Write(body)
	var out OID
	copy(out[:], h.Sum(nil))
	return out
}

// TreeEntryKind classifies a Git tree entry mode.
type TreeEntryKind uint8

const (
	EntryFile TreeEntryKind = iota + 1
	EntryExecutable
	EntrySymlink
	EntryTree
	EntryGitlink
)

// TreeEntry represents one parsed entry inside a raw binary Git tree object.
type TreeEntry struct {
	Mode string
	Name string
	OID  OID
	Kind TreeEntryKind
}

// ParseRawGitTree parses raw binary Git tree bytes (`<mode> <name>\0<20-byte-oid>`).
// Handles all standard and historical Linux kernel Git modes: 100644, 100664, 100755,
// 100xxx regular/executable files, 120000 symlinks, 40000/040000 subtrees, and 160000 gitlinks.
func ParseRawGitTree(raw []byte) ([]TreeEntry, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var entries []TreeEntry
	pos := 0
	for pos < len(raw) {
		spaceIdx := bytes.IndexByte(raw[pos:], ' ')
		if spaceIdx <= 0 {
			return nil, fmt.Errorf("corrupt git tree at offset %d: missing mode delimiter", pos)
		}
		modeStr := string(raw[pos : pos+spaceIdx])
		pos += spaceIdx + 1

		nulIdx := bytes.IndexByte(raw[pos:], 0)
		if nulIdx <= 0 {
			return nil, fmt.Errorf("corrupt git tree at offset %d: missing NUL filename terminator", pos)
		}
		name := string(raw[pos : pos+nulIdx])
		pos += nulIdx + 1

		if pos+20 > len(raw) {
			return nil, fmt.Errorf("corrupt git tree at offset %d: truncated 20-byte OID for %q", pos, name)
		}
		var oid OID
		copy(oid[:], raw[pos:pos+20])
		pos += 20

		kind, err := classifyGitMode(modeStr)
		if err != nil {
			return nil, fmt.Errorf("git tree entry %q: %v", name, err)
		}
		entries = append(entries, TreeEntry{
			Mode: modeStr,
			Name: name,
			OID:  oid,
			Kind: kind,
		})
	}
	return entries, nil
}

func classifyGitMode(modeStr string) (TreeEntryKind, error) {
	switch modeStr {
	case "100644":
		return EntryFile, nil
	case "100755":
		return EntryExecutable, nil
	case "120000":
		return EntrySymlink, nil
	case "40000", "040000":
		return EntryTree, nil
	case "160000":
		return EntryGitlink, nil
	}
	modeVal, err := strconv.ParseUint(modeStr, 8, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid octal git tree mode %q", modeStr)
	}
	fileType := modeVal & 0o170000
	switch fileType {
	case 0o100000:
		if modeVal&0o111 != 0 {
			return EntryExecutable, nil
		}
		return EntryFile, nil
	case 0o120000:
		return EntrySymlink, nil
	case 0o040000:
		return EntryTree, nil
	case 0o160000:
		return EntryGitlink, nil
	default:
		return 0, fmt.Errorf("unsupported git tree mode %q (octal %#o)", modeStr, modeVal)
	}
}

// ParsedCommit captures structural metadata extracted from a verbatim raw Git commit body.
type ParsedCommit struct {
	Tree        OID
	Parents     []OID
	Author      string
	Committer   string
	Encoding    string
	HasMergeTag bool
	HasGPGSig   bool
	Subject     string
}

// ParseRawGitCommit extracts tree, all parent OIDs (including 66-parent octopus merges),
// author/committer, encoding, mergetag/gpgsig markers, and subject line without altering raw bytes.
func ParseRawGitCommit(raw []byte) (ParsedCommit, error) {
	if len(raw) == 0 {
		return ParsedCommit{}, errors.New("empty git commit body")
	}
	headerBytes := raw
	var bodyBytes []byte
	if sep := bytes.Index(raw, []byte("\n\n")); sep >= 0 {
		headerBytes = raw[:sep]
		bodyBytes = raw[sep+2:]
	}

	var parsed ParsedCommit
	hasTree := false
	lines := bytes.Split(headerBytes, []byte{'\n'})
	for _, line := range lines {
		// Multi-line header continuations (mergetag, gpgsig) start with a leading space.
		if len(line) == 0 || line[0] == ' ' {
			continue
		}
		sp := bytes.IndexByte(line, ' ')
		if sp <= 0 {
			continue
		}
		key := string(line[:sp])
		val := string(line[sp+1:])
		switch key {
		case "tree":
			oid, err := ParseOIDHex(val)
			if err != nil {
				return ParsedCommit{}, fmt.Errorf("invalid commit tree header: %v", err)
			}
			parsed.Tree = oid
			hasTree = true
		case "parent":
			oid, err := ParseOIDHex(val)
			if err != nil {
				return ParsedCommit{}, fmt.Errorf("invalid commit parent header: %v", err)
			}
			parsed.Parents = append(parsed.Parents, oid)
		case "author":
			parsed.Author = val
		case "committer":
			parsed.Committer = val
		case "encoding":
			parsed.Encoding = strings.TrimSpace(val)
		case "mergetag":
			parsed.HasMergeTag = true
		case "gpgsig", "gpgsig-sha256":
			parsed.HasGPGSig = true
		}
	}
	if !hasTree {
		return ParsedCommit{}, errors.New("git commit missing required tree header")
	}
	if len(bodyBytes) > 0 {
		if nl := bytes.IndexByte(bodyBytes, '\n'); nl >= 0 {
			parsed.Subject = strings.TrimSpace(string(bodyBytes[:nl]))
		} else {
			parsed.Subject = strings.TrimSpace(string(bodyBytes))
		}
	}
	return parsed, nil
}
