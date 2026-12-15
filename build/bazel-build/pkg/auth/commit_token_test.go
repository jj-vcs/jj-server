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

package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCommitTokenCrossLanguageVector(t *testing.T) {
	// Must stay byte-for-byte identical to `v10_commit_token_cross_language_vector_with_go_bazel_build`
	// in `jj-server/src/workspaces/v10_acl_tests.rs`.
	minter, err := NewHMACCommitTokenMinter(
		[]byte("cross-lang-test-secret-0123456789"),
		1800*time.Second,
		"system:serviceaccount:jj-server-system:bazel-build",
	)
	if err != nil {
		t.Fatalf("NewHMACCommitTokenMinter: %v", err)
	}
	now := time.Unix(1700000000, 0).UTC()
	tok, err := minter.MintCommitTokenAt(
		CommitTokenRequest{
			ProjectID: "demo-workload",
			CommitID:  "0123456789abcdef0123456789abcdef01234567",
		},
		now,
	)
	if err != nil {
		t.Fatalf("MintCommitTokenAt: %v", err)
	}
	if !strings.HasPrefix(tok, CommitTokenPrefix) {
		t.Fatalf("token %q missing prefix %q", tok, CommitTokenPrefix)
	}
	rest := strings.TrimPrefix(tok, CommitTokenPrefix)
	payloadB64, _, ok := strings.Cut(rest, ".")
	if !ok {
		t.Fatalf("malformed token %q", tok)
	}
	rawJSON, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	wantJSON := `{"v":1,"project_id":"demo-workload","commit_id":"0123456789abcdef0123456789abcdef01234567","iat":1700000000,"exp":1700001800,"iss":"jj-server","sub":"system:serviceaccount:jj-server-system:bazel-build"}`
	if string(rawJSON) != wantJSON {
		t.Fatalf("payload JSON mismatch:\ngot:  %s\nwant: %s", string(rawJSON), wantJSON)
	}

	claims, err := minter.VerifyCommitTokenAt(tok, time.Unix(1700000100, 0).UTC())
	if err != nil {
		t.Fatalf("VerifyCommitTokenAt: %v", err)
	}
	if claims.ProjectID != "demo-workload" || claims.CommitID != "0123456789abcdef0123456789abcdef01234567" || claims.BaseTreeID != "" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
}

func TestHMACCommitTokenValidationAndTamperRejection(t *testing.T) {
	if _, err := NewHMACCommitTokenMinter([]byte("too-short"), time.Minute, ""); err == nil {
		t.Fatal("expected short secret to be rejected")
	}
	if _, err := NewHMACCommitTokenMinter([]byte("0123456789abcdef"), 25*time.Hour, ""); err == nil {
		t.Fatal("expected TTL > 24h to be rejected")
	}

	secretFile := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secretFile, []byte("file-backed-secret-0123456789\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	minter, err := NewHMACCommitTokenMinterFromFile(secretFile, 10*time.Minute, "bazel-build")
	if err != nil {
		t.Fatalf("NewHMACCommitTokenMinterFromFile: %v", err)
	}
	baseTime := time.Unix(1700000000, 0).UTC()
	sha256Commit := strings.Repeat("ab", 32)
	sha256Tree := strings.Repeat("cd", 32)
	sha256BaseCommit := strings.Repeat("ef", 32)
	tok, err := minter.MintCommitTokenAt(CommitTokenRequest{
		ProjectID:    "proj-256",
		CommitID:     sha256Commit,
		BaseTreeID:   sha256Tree,
		BaseCommitID: sha256BaseCommit,
	}, baseTime)
	if err != nil {
		t.Fatalf("MintCommitTokenAt(sha256): %v", err)
	}
	claims, err := minter.VerifyCommitTokenAt(tok, baseTime.Add(time.Minute))
	if err != nil {
		t.Fatalf("VerifyCommitTokenAt: %v", err)
	}
	if claims.ProjectID != "proj-256" || claims.CommitID != sha256Commit || claims.BaseTreeID != sha256Tree || claims.BaseCommitID != sha256BaseCommit {
		t.Fatalf("unexpected sha256 claims: %+v", claims)
	}

	// Expired token must fail.
	if _, err := minter.VerifyCommitTokenAt(tok, baseTime.Add(11*time.Minute)); err == nil {
		t.Fatal("expected expired token to be rejected")
	}
	// Future-issued token beyond leeway must fail.
	if _, err := minter.VerifyCommitTokenAt(tok, baseTime.Add(-2*time.Minute)); err == nil {
		t.Fatal("expected future token to be rejected")
	}
	// Tampered signature (both trailing non-canonical bit and interior byte) must fail.
	tamperedTail := tok[:len(tok)-1] + "A"
	if tamperedTail == tok {
		tamperedTail = tok[:len(tok)-1] + "B"
	}
	if _, err := minter.VerifyCommitTokenAt(tamperedTail, baseTime.Add(time.Minute)); err == nil {
		t.Fatal("expected trailing-bit tampered token to be rejected")
	}
	dotIdx := strings.LastIndexByte(tok, '.')
	midChar := "A"
	if tok[dotIdx+1] == 'A' {
		midChar = "B"
	}
	tamperedMid := tok[:dotIdx+1] + midChar + tok[dotIdx+2:]
	if _, err := minter.VerifyCommitTokenAt(tamperedMid, baseTime.Add(time.Minute)); err == nil {
		t.Fatal("expected signature-tampered token to be rejected")
	}
	// Wrong secret must fail.
	other, _ := NewHMACCommitTokenMinter([]byte("other-secret-0123456789abcdef"), 10*time.Minute, "")
	if _, err := other.VerifyCommitTokenAt(tok, baseTime.Add(time.Minute)); err == nil {
		t.Fatal("expected wrong secret to fail verification")
	}
	// Invalid inputs must fail.
	if _, err := minter.MintCommitTokenAt(CommitTokenRequest{ProjectID: "bad/proj", CommitID: strings.Repeat("a", 40)}, baseTime); err == nil {
		t.Fatal("expected slash in project_id to fail")
	}
	if _, err := minter.MintCommitTokenAt(CommitTokenRequest{ProjectID: "proj", CommitID: "not-hex"}, baseTime); err == nil {
		t.Fatal("expected invalid commit hex to fail")
	}
	if _, err := minter.MintCommitTokenAt(CommitTokenRequest{ProjectID: "proj", CommitID: strings.Repeat("a", 40), BaseTreeID: strings.Repeat("b", 64)}, baseTime); err == nil {
		t.Fatal("expected mismatched base_tree_id length to fail")
	}
	if _, err := minter.MintCommitTokenAt(CommitTokenRequest{ProjectID: "proj", CommitID: strings.Repeat("a", 40), BaseCommitID: strings.Repeat("b", 64)}, baseTime); err == nil {
		t.Fatal("expected mismatched base_commit_id length to fail")
	}
}

func TestAdminCommitTokenMinter(t *testing.T) {
	saTokPath := filepath.Join(t.TempDir(), "sa-token")
	if err := os.WriteFile(saTokPath, []byte("projected-sa-jwt\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotAuth string
	var gotBody map[string]any
	statusToReturn := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/admin/commit-token" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		if statusToReturn != http.StatusOK {
			http.Error(w, "denied", statusToReturn)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":           "jjscs1.eyJ2IjoxfQ.sig",
			"project_id":      "demo-workload",
			"commit_id":       strings.Repeat("a", 40),
			"expires_at_unix": 1700001800,
		})
	}))
	defer srv.Close()

	minter, err := NewAdminCommitTokenMinter(srv.URL, "", saTokPath, 15*time.Minute)
	if err != nil {
		t.Fatalf("NewAdminCommitTokenMinter: %v", err)
	}
	tok, err := minter.MintCommitToken(context.Background(), CommitTokenRequest{
		ProjectID:    "demo-workload",
		CommitID:     strings.Repeat("a", 40),
		BaseCommitID: strings.Repeat("b", 40),
	})
	if err != nil {
		t.Fatalf("MintCommitToken: %v", err)
	}
	if tok != "jjscs1.eyJ2IjoxfQ.sig" {
		t.Fatalf("got token %q", tok)
	}
	if gotAuth != "Bearer projected-sa-jwt" {
		t.Fatalf("got Authorization %q, want Bearer projected-sa-jwt", gotAuth)
	}
	if gotBody["project_id"] != "demo-workload" || gotBody["commit_id"] != strings.Repeat("a", 40) || gotBody["base_commit_id"] != strings.Repeat("b", 40) {
		t.Fatalf("unexpected request body: %+v", gotBody)
	}

	statusToReturn = http.StatusForbidden
	if _, err := minter.MintCommitToken(context.Background(), CommitTokenRequest{ProjectID: "other-proj", CommitID: strings.Repeat("a", 40)}); err == nil {
		t.Fatal("expected HTTP 403 to fail closed")
	}
}
