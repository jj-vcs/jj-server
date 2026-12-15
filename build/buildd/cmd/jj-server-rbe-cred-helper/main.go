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

// Command jj-server-rbe-cred-helper implements the Bazel Credential Helper protocol
// (`get`) for Kubernetes builder Pods, reading the projected ServiceAccount JWT
// from /var/run/secrets/jjserver-build/token (or BUILDD_RBE_TOKEN_FILE).
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

const defaultRBETokenFile = "/var/run/secrets/jjserver-build/token"

type credResponse struct {
	Headers map[string][]string `json:"headers"`
}

func run(args []string, stdin io.Reader, stdout io.Writer, tokenPath string) error {
	if len(args) != 1 || args[0] != "get" {
		return fmt.Errorf("expected single argument 'get'")
	}
	if _, err := io.Copy(io.Discard, stdin); err != nil {
		return fmt.Errorf("drain stdin: %w", err)
	}
	if strings.TrimSpace(tokenPath) == "" {
		tokenPath = defaultRBETokenFile
	}
	raw, err := os.ReadFile(tokenPath)
	if err != nil {
		return fmt.Errorf("read RBE token %q: %w", tokenPath, err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return fmt.Errorf("RBE token file %q is empty", tokenPath)
	}
	if strings.ContainsAny(tok, " \t\r\n\x00\"\\") {
		return fmt.Errorf("RBE token file %q contains invalid characters", tokenPath)
	}
	resp := credResponse{
		Headers: map[string][]string{
			"Authorization": {"Bearer " + tok},
		},
	}
	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(resp)
}

func main() {
	tokenPath := strings.TrimSpace(os.Getenv("BUILDD_RBE_TOKEN_FILE"))
	if err := run(os.Args[1:], os.Stdin, os.Stdout, tokenPath); err != nil {
		fmt.Fprintf(os.Stderr, "jj-server-rbe-cred-helper: %v\n", err)
		os.Exit(1)
	}
}
