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

// Package gitvectors implements canonical Git SHA-1 object serialization,
// canonical Git tree entry ordering, Jujutsu commit header serialization
// (change-id, jj:trees, jj:conflict-labels), and golden test vectors.
package gitvectors

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

const (
	// EmptyBlobIDHex is the canonical Git SHA-1 of an empty blob ("blob 0\x00").
	EmptyBlobIDHex = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
	// EmptyTreeIDHex is the canonical Git SHA-1 of an empty tree ("tree 0\x00").
	EmptyTreeIDHex = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	// RootCommitIDHex is Jujutsu's synthetic 20-byte all-zero root commit ID.
	RootCommitIDHex = "0000000000000000000000000000000000000000"
	// RootChangeIDReverseHex is Jujutsu's synthetic 16-byte all-zero root change ID in z-k reverse-hex.
	RootChangeIDReverseHex = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"
	// EmptyStringPlaceholder matches upstream jj GitBackend's fallback for empty Git signature names/emails.
	EmptyStringPlaceholder = "JJ_EMPTY_STRING"
)

// EntryMode represents a canonical Git tree entry mode.
type EntryMode string

const (
	ModeFile       EntryMode = "100644"
	ModeExecutable EntryMode = "100755"
	ModeSymlink    EntryMode = "120000"
	ModeTree       EntryMode = "40000"
	ModeSubmodule  EntryMode = "160000"
)

// NormalizeEntryMode normalizes tree modes such as "040000" into Git's wire format "40000".
func NormalizeEntryMode(mode EntryMode) (EntryMode, error) {
	switch mode {
	case ModeFile, ModeExecutable, ModeSymlink, ModeTree, ModeSubmodule:
		return mode, nil
	case "040000":
		return ModeTree, nil
	default:
		return "", fmt.Errorf("unsupported git tree entry mode %q", mode)
	}
}

// IsDir reports whether mode represents a directory subtree.
func (m EntryMode) IsDir() bool {
	return m == ModeTree || m == "040000"
}

// SerializeObject wraps body in a standard Git loose-object envelope "<kind> <len>\x00<body>".
func SerializeObject(kind string, body []byte) []byte {
	header := fmt.Sprintf("%s %d\x00", kind, len(body))
	out := make([]byte, len(header)+len(body))
	copy(out, header)
	copy(out[len(header):], body)
	return out
}

// HashObject computes the SHA-1 digest of a Git object with the given kind and body.
func HashObject(kind string, body []byte) ([20]byte, string) {
	raw := SerializeObject(kind, body)
	sum := sha1.Sum(raw)
	return sum, hex.EncodeToString(sum[:])
}

// SerializeBlob returns the full Git blob object bytes ("blob <len>\x00" + content).
func SerializeBlob(content []byte) []byte {
	return SerializeObject("blob", content)
}

// HashBlob computes the Git blob SHA-1 binary and lowercase hex digest.
func HashBlob(content []byte) ([20]byte, string) {
	return HashObject("blob", content)
}

// HashBlobHex computes the lowercase 40-character hex Git blob SHA-1 digest.
func HashBlobHex(content []byte) string {
	_, h := HashBlob(content)
	return h
}

// HashBlobSHA256Hex computes the raw content SHA-256 digest (used by Bazel CAS mirroring).
func HashBlobSHA256Hex(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// HashSymlink computes the Git SHA-1 digest for a symlink whose target path is target.
func HashSymlink(target string) ([20]byte, string) {
	return HashBlob([]byte(target))
}

// HashSymlinkHex computes the lowercase 40-character hex Git SHA-1 digest for a symlink target.
func HashSymlinkHex(target string) string {
	_, h := HashSymlink(target)
	return h
}

// TreeEntry represents a single entry inside a Git directory tree.
type TreeEntry struct {
	Name   string    `json:"name"`
	Mode   EntryMode `json:"mode"`
	OIDHex string    `json:"oid"`
}

// CompareTreeEntries implements Git's exact base_name_compare ordering rule:
// directory entries (mode 40000) compare as if their name had a trailing '/'.
// For example: "foo-bar" ('-' = 0x2d) < "foo.txt" ('.' = 0x2e) < "foo" dir ('/' = 0x2f) < "foo0" ('0' = 0x30).
// And if a file "foo" were compared with "foo-bar", file "foo" < "foo-bar".
func CompareTreeEntries(a, b TreeEntry) int {
	aDir := a.Mode.IsDir()
	bDir := b.Mode.IsDir()
	minLen := min(len(a.Name), len(b.Name))
	for i := range minLen {
		if a.Name[i] != b.Name[i] {
			return int(a.Name[i]) - int(b.Name[i])
		}
	}
	var c1, c2 int
	if len(a.Name) > minLen {
		c1 = int(a.Name[minLen])
	} else if aDir {
		c1 = '/'
	}
	if len(b.Name) > minLen {
		c2 = int(b.Name[minLen])
	} else if bDir {
		c2 = '/'
	}
	return c1 - c2
}

// SortTreeEntries returns a new slice sorted in canonical Git tree entry order.
func SortTreeEntries(entries []TreeEntry) []TreeEntry {
	out := slices.Clone(entries)
	slices.SortFunc(out, CompareTreeEntries)
	return out
}

// SerializeTree serializes entries into a Git tree body and full Git tree object ("tree <len>\x00" + body).
func SerializeTree(entries []TreeEntry) (body []byte, gitObj []byte, err error) {
	sorted := SortTreeEntries(entries)
	var buf bytes.Buffer
	seen := make(map[string]struct{}, len(sorted))
	for _, e := range sorted {
		if e.Name == "" {
			return nil, nil, fmt.Errorf("tree entry name must not be empty")
		}
		if strings.ContainsAny(e.Name, "/\x00") {
			return nil, nil, fmt.Errorf("invalid tree entry name %q: must not contain '/' or NUL", e.Name)
		}
		if _, dup := seen[e.Name]; dup {
			return nil, nil, fmt.Errorf("duplicate tree entry name %q", e.Name)
		}
		seen[e.Name] = struct{}{}

		mode, err := NormalizeEntryMode(e.Mode)
		if err != nil {
			return nil, nil, fmt.Errorf("entry %q: %w", e.Name, err)
		}
		oidBytes, err := decodeSHA1Hex(e.OIDHex)
		if err != nil {
			return nil, nil, fmt.Errorf("entry %q oid: %w", e.Name, err)
		}
		buf.WriteString(string(mode))
		buf.WriteByte(' ')
		buf.WriteString(e.Name)
		buf.WriteByte(0)
		buf.Write(oidBytes[:])
	}
	body = buf.Bytes()
	return body, SerializeObject("tree", body), nil
}

// HashTree computes the canonical Git SHA-1 digest of a directory tree.
func HashTree(entries []TreeEntry) ([20]byte, string, error) {
	body, _, err := SerializeTree(entries)
	if err != nil {
		return [20]byte{}, "", err
	}
	sum, hexStr := HashObject("tree", body)
	return sum, hexStr, nil
}

// MustHashTreeHex computes the canonical Git SHA-1 hex digest of entries or panics on invalid input.
func MustHashTreeHex(entries []TreeEntry) string {
	_, hexStr, err := HashTree(entries)
	if err != nil {
		panic(err)
	}
	return hexStr
}

// EncodeChangeIDReverseHex encodes raw change ID bytes (typically 16 bytes)
// into Jujutsu's canonical 'z'-'k' reverse-hex representation.
func EncodeChangeIDReverseHex(id []byte) string {
	out := make([]byte, len(id)*2)
	for i, b := range id {
		out[i*2] = 'z' - (b >> 4)
		out[i*2+1] = 'z' - (b & 0x0f)
	}
	return string(out)
}

// DecodeChangeIDReverseHex decodes a Jujutsu 'z'-'k' reverse-hex change ID into raw bytes.
func DecodeChangeIDReverseHex(s string) ([]byte, error) {
	if len(s)%2 != 0 {
		return nil, fmt.Errorf("odd length reverse-hex change-id %q", s)
	}
	out := make([]byte, len(s)/2)
	for i := 0; i < len(s); i += 2 {
		hi, err := decodeRevHexByte(s[i])
		if err != nil {
			return nil, err
		}
		lo, err := decodeRevHexByte(s[i+1])
		if err != nil {
			return nil, err
		}
		out[i/2] = (hi << 4) | lo
	}
	return out, nil
}

func decodeRevHexByte(c byte) (byte, error) {
	if c < 'k' || c > 'z' {
		return 0, fmt.Errorf("invalid reverse-hex char %q", c)
	}
	return 'z' - c, nil
}

// Signature represents a Git author or committer identity and timestamp.
type Signature struct {
	Name            string `json:"name"`
	Email           string `json:"email"`
	UnixSeconds     int64  `json:"unix_seconds"`
	TZOffsetMinutes int    `json:"tz_offset_minutes"`
}

// Format formats a Git signature line value ("Name <email> 1700000000 +0000").
func (s Signature) Format() string {
	name := sanitizeSigField(s.Name)
	if name == "" {
		name = EmptyStringPlaceholder
	}
	email := sanitizeSigField(s.Email)
	if email == "" {
		email = EmptyStringPlaceholder
	}
	sign := '+'
	tz := s.TZOffsetMinutes
	if tz < 0 {
		sign = '-'
		tz = -tz
	}
	hours := tz / 60
	mins := tz % 60
	return fmt.Sprintf("%s <%s> %d %c%02d%02d", name, email, s.UnixSeconds, sign, hours, mins)
}

func sanitizeSigField(v string) string {
	return strings.NewReplacer("<", "", ">", "", "\n", " ").Replace(v)
}

// Header is an extra Git commit header key/value pair.
type Header struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// CommitSpec describes a Git / Jujutsu commit to serialize and hash.
type CommitSpec struct {
	Tree           string    `json:"tree"`
	Parents        []string  `json:"parents,omitempty"`
	Author         Signature `json:"author"`
	Committer      Signature `json:"committer"`
	ChangeID       string    `json:"change_id,omitempty"`
	JJTrees        []string  `json:"jj_trees,omitempty"`
	ConflictLabels []string  `json:"conflict_labels,omitempty"`
	ExtraHeaders   []Header  `json:"extra_headers,omitempty"`
	Message        string    `json:"message"`
}

func writeHeader(buf *bytes.Buffer, key, value string) {
	buf.WriteString(key)
	buf.WriteByte(' ')
	// Git continuation lines inside extra header values prefix each embedded newline with a space.
	buf.WriteString(strings.ReplaceAll(value, "\n", "\n "))
	buf.WriteByte('\n')
}

// SerializeCommit serializes spec into a canonical Git commit payload and full Git loose object.
// Any parent matching Jujutsu's all-zero RootCommitIDHex is omitted, matching Git root commits
// and jj-server's compute_git_commit_hash.
func SerializeCommit(spec CommitSpec) (body []byte, gitObj []byte, err error) {
	treeHex := strings.ToLower(spec.Tree)
	if treeHex == "" {
		treeHex = EmptyTreeIDHex
	}
	if _, err := decodeSHA1Hex(treeHex); err != nil {
		return nil, nil, fmt.Errorf("commit tree: %w", err)
	}

	var buf bytes.Buffer
	buf.WriteString("tree ")
	buf.WriteString(treeHex)
	buf.WriteByte('\n')

	for _, p := range spec.Parents {
		pHex := strings.ToLower(p)
		if pHex == "" || pHex == RootCommitIDHex {
			continue
		}
		if _, err := decodeSHA1Hex(pHex); err != nil {
			return nil, nil, fmt.Errorf("commit parent %q: %w", p, err)
		}
		buf.WriteString("parent ")
		buf.WriteString(pHex)
		buf.WriteByte('\n')
	}

	buf.WriteString("author ")
	buf.WriteString(spec.Author.Format())
	buf.WriteByte('\n')

	buf.WriteString("committer ")
	buf.WriteString(spec.Committer.Format())
	buf.WriteByte('\n')

	// Emit Jujutsu headers in upstream jj's exact Git backend order:
	// 1. jj:conflict-labels (if present)
	// 2. jj:trees (if present)
	// 3. change-id (if present)
	if len(spec.ConflictLabels) > 0 {
		writeHeader(&buf, "jj:conflict-labels", strings.Join(spec.ConflictLabels, "\n"))
	}
	if len(spec.JJTrees) > 0 {
		normTrees := make([]string, 0, len(spec.JJTrees))
		for _, t := range spec.JJTrees {
			tHex := strings.ToLower(t)
			if _, err := decodeSHA1Hex(tHex); err != nil {
				return nil, nil, fmt.Errorf("jj:trees entry %q: %w", t, err)
			}
			normTrees = append(normTrees, tHex)
		}
		writeHeader(&buf, "jj:trees", strings.Join(normTrees, " "))
	}
	if spec.ChangeID != "" {
		writeHeader(&buf, "change-id", spec.ChangeID)
	}
	for _, h := range spec.ExtraHeaders {
		if h.Key == "" {
			return nil, nil, fmt.Errorf("extra header key must not be empty")
		}
		writeHeader(&buf, h.Key, h.Value)
	}

	buf.WriteByte('\n')
	buf.WriteString(spec.Message)

	body = buf.Bytes()
	return body, SerializeObject("commit", body), nil
}

// HashCommit computes the canonical Git SHA-1 commit digest for spec.
func HashCommit(spec CommitSpec) ([20]byte, string, error) {
	body, _, err := SerializeCommit(spec)
	if err != nil {
		return [20]byte{}, "", err
	}
	sum, hexStr := HashObject("commit", body)
	return sum, hexStr, nil
}

func decodeSHA1Hex(s string) ([20]byte, error) {
	var out [20]byte
	if len(s) != 40 {
		return out, fmt.Errorf("expected 40-char hex SHA-1, got %d chars (%q)", len(s), s)
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, err
	}
	copy(out[:], b)
	return out, nil
}
