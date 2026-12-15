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

package gitvectors

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// LeafFile represents a materialized file or symlink at a relative workspace path.
type LeafFile struct {
	Mode          EntryMode
	Content       []byte // Used for ModeFile and ModeExecutable
	SymlinkTarget string // Used for ModeSymlink
}

type dirNode struct {
	files map[string]LeafFile
	dirs  map[string]*dirNode
}

func newDirNode() *dirNode {
	return &dirNode{
		files: make(map[string]LeafFile),
		dirs:  make(map[string]*dirNode),
	}
}

// ValidateRelativePath checks that p is a clean POSIX relative file path suitable for a Git tree.
func ValidateRelativePath(p string) error {
	if p == "" {
		return fmt.Errorf("empty relative path")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("path %q must not start or end with '/'", p)
	}
	if strings.ContainsRune(p, 0) {
		return fmt.Errorf("path %q contains NUL byte", p)
	}
	parts := strings.Split(p, "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || seg == ".git" || seg == ".jj" {
			return fmt.Errorf("path %q contains disallowed segment %q", p, seg)
		}
	}
	return nil
}

// BuildTreeFromFiles constructs the full Merkle tree hierarchy from a flat map of
// POSIX relative file paths to LeafFile values. Empty subdirectories are pruned,
// matching Git and Jujutsu semantics.
//
// Returns:
//   - rootTreeHex: 40-char lowercase SHA-1 of the root tree (EmptyTreeIDHex when files is empty)
//   - trees: map from tree SHA-1 hex -> sorted []TreeEntry
//   - blobs: map from blob SHA-1 hex -> raw content bytes (UTF-8 target bytes for symlinks)
func BuildTreeFromFiles(files map[string]LeafFile) (rootTreeHex string, trees map[string][]TreeEntry, blobs map[string][]byte, err error) {
	trees = make(map[string][]TreeEntry)
	blobs = make(map[string][]byte)
	trees[EmptyTreeIDHex] = nil

	if len(files) == 0 {
		return EmptyTreeIDHex, trees, blobs, nil
	}

	root := newDirNode()
	sortedPaths := slices.Sorted(maps.Keys(files))
	for _, relPath := range sortedPaths {
		if err := ValidateRelativePath(relPath); err != nil {
			return "", nil, nil, err
		}
		leaf := files[relPath]
		parts := strings.Split(relPath, "/")
		cur := root
		for _, dirSeg := range parts[:len(parts)-1] {
			if _, existsAsFile := cur.files[dirSeg]; existsAsFile {
				return "", nil, nil, fmt.Errorf("path conflict at %q: parent %q is already a file", relPath, dirSeg)
			}
			next, ok := cur.dirs[dirSeg]
			if !ok {
				next = newDirNode()
				cur.dirs[dirSeg] = next
			}
			cur = next
		}
		base := parts[len(parts)-1]
		if _, existsAsDir := cur.dirs[base]; existsAsDir {
			return "", nil, nil, fmt.Errorf("path conflict at %q: %q is already a directory", relPath, base)
		}
		cur.files[base] = leaf
	}

	var hashDir func(n *dirNode) (string, error)
	hashDir = func(n *dirNode) (string, error) {
		entries := make([]TreeEntry, 0, len(n.files)+len(n.dirs))
		for name, leaf := range n.files {
			mode, err := NormalizeEntryMode(leaf.Mode)
			if err != nil {
				return "", fmt.Errorf("file %q: %w", name, err)
			}
			switch mode {
			case ModeFile, ModeExecutable:
				oidHex := HashBlobHex(leaf.Content)
				if _, ok := blobs[oidHex]; !ok {
					cp := make([]byte, len(leaf.Content))
					copy(cp, leaf.Content)
					blobs[oidHex] = cp
				}
				entries = append(entries, TreeEntry{
					Name:   name,
					Mode:   mode,
					OIDHex: oidHex,
				})
			case ModeSymlink:
				oidHex := HashSymlinkHex(leaf.SymlinkTarget)
				if _, ok := blobs[oidHex]; !ok {
					blobs[oidHex] = []byte(leaf.SymlinkTarget)
				}
				entries = append(entries, TreeEntry{
					Name:   name,
					Mode:   ModeSymlink,
					OIDHex: oidHex,
				})
			default:
				return "", fmt.Errorf("unsupported leaf mode %q for %q", mode, name)
			}
		}
		for dirName, child := range n.dirs {
			childHex, err := hashDir(child)
			if err != nil {
				return "", err
			}
			if childHex == EmptyTreeIDHex {
				// Git trees never include empty directory entries.
				continue
			}
			entries = append(entries, TreeEntry{
				Name:   dirName,
				Mode:   ModeTree,
				OIDHex: childHex,
			})
		}
		if len(entries) == 0 {
			return EmptyTreeIDHex, nil
		}
		sorted := SortTreeEntries(entries)
		_, treeHex, err := HashTree(sorted)
		if err != nil {
			return "", err
		}
		trees[treeHex] = sorted
		return treeHex, nil
	}

	rootHex, err := hashDir(root)
	if err != nil {
		return "", nil, nil, err
	}
	return rootHex, trees, blobs, nil
}
