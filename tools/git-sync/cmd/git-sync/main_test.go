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
	"testing"
)

func TestParseRefArgs(t *testing.T) {
	got, err := parseRefArgs(
		[]string{"refs/heads/main=1111111111111111111111111111111111111111"},
		"refs/heads/merge16=2222222222222222222222222222222222222222, refs/heads/merge32=3333333333333333333333333333333333333333",
	)
	if err != nil {
		t.Fatalf("parseRefArgs: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len(got) = %d, want 3", len(got))
	}
	if got["refs/heads/main"] != "1111111111111111111111111111111111111111" {
		t.Fatalf("main mismatch: %v", got)
	}
	if got["refs/heads/merge32"] != "3333333333333333333333333333333333333333" {
		t.Fatalf("merge32 mismatch: %v", got)
	}

	if _, err := parseRefArgs([]string{"invalid-no-equals"}, ""); err == nil {
		t.Fatalf("expected error for malformed --ref")
	}
}
