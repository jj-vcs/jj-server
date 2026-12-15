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
	_ "embed"
	"encoding/json"
	"os"
)

//go:embed vectors.json
var embeddedVectorsJSON []byte

// BlobVector is a golden test vector for Git blob/symlink hashing.
type BlobVector struct {
	Name        string `json:"name"`
	ContentUTF8 string `json:"content_utf8"`
	ContentHex  string `json:"content_hex,omitempty"`
	ExpectedSHA string `json:"expected_sha1"`
	ExpectedCAS string `json:"expected_sha256,omitempty"`
}

// TreeVector is a golden test vector for Git canonical tree sorting and hashing.
type TreeVector struct {
	Name        string      `json:"name"`
	Entries     []TreeEntry `json:"entries"`
	SortedNames []string    `json:"sorted_names"`
	ExpectedSHA string      `json:"expected_sha1"`
}

// CommitVector is a golden test vector for Git / Jujutsu commit serialization and hashing.
type CommitVector struct {
	Name        string     `json:"name"`
	Spec        CommitSpec `json:"spec"`
	ExpectedSHA string     `json:"expected_sha1"`
}

// VectorSet holds the full golden vector table embedded in vectors.json.
type VectorSet struct {
	Blobs   []BlobVector   `json:"blobs"`
	Trees   []TreeVector   `json:"trees"`
	Commits []CommitVector `json:"commits"`
}

// LoadVectors parses and returns the embedded golden test vectors.
func LoadVectors() (*VectorSet, error) {
	var vs VectorSet
	if err := json.Unmarshal(embeddedVectorsJSON, &vs); err != nil {
		return nil, err
	}
	return &vs, nil
}

// LoadVectorsFromFile parses a golden vector JSON file from disk.
func LoadVectorsFromFile(path string) (*VectorSet, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var vs VectorSet
	if err := json.Unmarshal(raw, &vs); err != nil {
		return nil, err
	}
	return &vs, nil
}
