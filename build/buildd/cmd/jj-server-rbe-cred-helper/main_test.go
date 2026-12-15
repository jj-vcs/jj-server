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

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunCredentialHelper(t *testing.T) {
	tmp := t.TempDir()
	tokPath := filepath.Join(tmp, "token")
	if err := os.WriteFile(tokPath, []byte("header.payload.sig\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := run([]string{"get"}, strings.NewReader(`{"uri":"grpc://bazel-build-frontend.jj-server-build.svc.cluster.local:8980"}`), &out, tokPath)
	if err != nil {
		t.Fatalf("run(get): %v", err)
	}
	var parsed credResponse
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal output: %v (%q)", err, out.String())
	}
	got := parsed.Headers["Authorization"]
	if len(got) != 1 || got[0] != "Bearer header.payload.sig" {
		t.Fatalf("Authorization header = %v, want [Bearer header.payload.sig]", got)
	}

	if err := run([]string{"put"}, strings.NewReader("{}"), &out, tokPath); err == nil {
		t.Fatal("expected non-get subcommand to fail")
	}

	badTok := filepath.Join(tmp, "bad")
	if err := os.WriteFile(badTok, []byte("bad token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"get"}, strings.NewReader("{}"), &out, badTok); err == nil {
		t.Fatal("expected whitespace token to fail")
	}
}
