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

package store

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
)

func TestMinIOBlobStoreFetchAndRetry(t *testing.T) {
	payload := bytes.Repeat([]byte("spilled-blob-data-"), 2048)
	var hits atomic.Int32

	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/jjserver-blobs/blobs/ab/cd/abcd1234" {
			http.NotFound(w, r)
			return
		}
		if hits.Add(1) == 1 {
			http.Error(w, "transient 503", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
		w.Header().Set("ETag", `"abcd1234"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer s3Server.Close()

	fetcher, err := NewMinIOBlobStore(s3Server.URL, "jjserver-blobs", "minio-user", "minio-secret", false)
	if err != nil {
		t.Fatalf("NewMinIOBlobStore: %v", err)
	}

	got, err := fetcher.Fetch(context.Background(), "blobs/ab/cd/abcd1234")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %d bytes want %d", len(got), len(payload))
	}
	if hits.Load() < 2 {
		t.Fatalf("expected transient 503 retry, got hits=%d", hits.Load())
	}
}

func TestValidateObjectPayloadSymlinkAndCorruption(t *testing.T) {
	target := []byte("../scripts/run.sh")
	oid := gitobj.HashObject(gitobj.OBJBlob, target)
	if err := validateObjectPayload(oid, gitobj.OBJBlob, "symlink", target, int64(len(target)), true); err != nil {
		t.Fatalf("valid symlink payload rejected: %v", err)
	}

	// Corrupt 1 byte -> fail closed.
	corrupt := append([]byte(nil), target...)
	corrupt[0] = 'X'
	if err := validateObjectPayload(oid, gitobj.OBJBlob, "symlink", corrupt, int64(len(corrupt)), true); err == nil {
		t.Fatalf("expected hash mismatch error on corrupted payload")
	}

	// Size mismatch -> fail closed.
	if err := validateObjectPayload(oid, gitobj.OBJBlob, "symlink", target, int64(len(target)+1), true); err == nil {
		t.Fatalf("expected size_bytes mismatch error")
	}
}
