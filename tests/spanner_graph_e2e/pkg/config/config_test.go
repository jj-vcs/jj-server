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

package config

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateRawOutputPathRejectsRepo(t *testing.T) {
	gitRepo := t.TempDir()
	if err := os.Mkdir(filepath.Join(gitRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	jjRepo := t.TempDir()
	if err := os.Mkdir(filepath.Join(jjRepo, ".jj"), 0o755); err != nil {
		t.Fatalf("mkdir .jj: %v", err)
	}
	linkParent := t.TempDir()
	linkToRepo := filepath.Join(linkParent, "repo-link")
	if err := os.Symlink(gitRepo, linkToRepo); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	safeDir := t.TempDir()

	forbidden := []string{
		filepath.Join(gitRepo, "sub", "tmp", "out"),
		filepath.Join(gitRepo, ".git", "out"),
		filepath.Join(jjRepo, "sub", "out"),
		filepath.Join(linkToRepo, "sub", "out"),
		"",
	}
	for _, p := range forbidden {
		if err := ValidateRawOutputPath(p); err == nil {
			t.Errorf("ValidateRawOutputPath(%q) = nil, want error", p)
		}
	}

	allowed := []string{
		filepath.Join(safeDir, "spanner_graph_e2e", "sg001"),
		"/tmp/spanner_graph_e2e_out",
	}
	for _, p := range allowed {
		if err := ValidateRawOutputPath(p); err != nil {
			t.Errorf("ValidateRawOutputPath(%q) = %v, want nil", p, err)
		}
	}
}

func TestConfigValidateAndFlags(t *testing.T) {
	envMap := map[string]string{
		"HOME":       "/tmp/sge2e-home",
		"RUN_ID":     "sgtest01",
		"GCS_BUCKET": "gs://my-gcp-project-jj-server-blobs/",
	}
	getenv := func(k string) string { return envMap[k] }

	cfg := DefaultConfig(getenv)
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg.BindFlags(fs)
	if err := fs.Parse([]string{
		"--dry-run",
		"--spanner-database", "instances/default/databases/jjserver",
		"--concurrency", "20",
		"--commit-chain-depth", "5",
		"--k8s-node-selector", "jj-server/pool=agents,disk=ssd",
	}); err != nil {
		t.Fatalf("fs.Parse failed: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if cfg.SpannerDatabase != "jjserver" {
		t.Errorf("SpannerDatabase = %q, want jjserver", cfg.SpannerDatabase)
	}
	if cfg.SpannerDatabaseURI() != "instances/default/databases/jjserver" {
		t.Errorf("SpannerDatabaseURI = %q", cfg.SpannerDatabaseURI())
	}
	if cfg.GCSBucket != "my-gcp-project-jj-server-blobs" {
		t.Errorf("GCSBucket = %q, want trimmed bucket name", cfg.GCSBucket)
	}
	if cfg.K8sNodeSelector["jj-server/pool"] != "agents" || cfg.K8sNodeSelector["disk"] != "ssd" {
		t.Errorf("unexpected K8sNodeSelector: %#v", cfg.K8sNodeSelector)
	}
	if !strings.HasSuffix(cfg.AgentImageForFlavor("jj-lite"), "/demo-agent-jj-lite:v0.1.0") {
		t.Errorf("unexpected jj-lite image: %s", cfg.AgentImageForFlavor("jj-lite"))
	}
	if !strings.HasSuffix(cfg.AgentImageForFlavor("jj"), "/demo-agent-jj:v0.1.0") {
		t.Errorf("unexpected jj image: %s", cfg.AgentImageForFlavor("jj"))
	}
}

func TestConfigValidationErrors(t *testing.T) {
	gitRepo := t.TempDir()
	if err := os.Mkdir(filepath.Join(gitRepo, ".git"), 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	baseCfg := func() Config {
		c := DefaultConfig(func(string) string { return "" })
		c.RawOutputDir = "/tmp/jj-server-work/spanner_graph_e2e/test"
		c.DryRun = true
		return c
	}

	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:    "dry_run_and_report_only_exclusive",
			mutate:  func(c *Config) { c.ReportOnly = true },
			wantErr: "mutually exclusive",
		},
		{
			name:    "live_without_allow_live",
			mutate:  func(c *Config) { c.DryRun = false; c.AllowLive = false },
			wantErr: "allow-live",
		},
		{
			name:    "repo_output_dir",
			mutate:  func(c *Config) { c.RawOutputDir = filepath.Join(gitRepo, "sub", "out") },
			wantErr: "repository",
		},
		{
			name:    "invalid_graph_identifier",
			mutate:  func(c *Config) { c.MetadataGraphName = "JjServer;DROP TABLE" },
			wantErr: "valid SQL identifier",
		},
		{
			name:    "concurrency_out_of_bounds",
			mutate:  func(c *Config) { c.Concurrency = 0 },
			wantErr: "concurrency",
		},
		{
			name:    "chain_depth_too_small",
			mutate:  func(c *Config) { c.CommitChainDepth = 1 },
			wantErr: "commit-chain-depth",
		},
		{
			name:    "invalid_gcs_endpoint",
			mutate:  func(c *Config) { c.GCSEndpoint = "ftp://storage.googleapis.com" },
			wantErr: "gcs-endpoint",
		},
		{
			name:    "invalid_node_selector",
			mutate:  func(c *Config) { c.K8sNodeSelectorRaw = "missing-equals" },
			wantErr: "invalid node selector",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := baseCfg()
			tc.mutate(&c)
			err := c.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate() error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestNormalizeDatabaseName(t *testing.T) {
	tests := map[string]string{
		"jjserver":                                       "jjserver",
		"instances/default/databases/jjserver":           "jjserver",
		"projects/default/instances/default/databases/x": "x",
		"  /jjserver/  ":                                 "jjserver",
	}
	for in, want := range tests {
		if got := NormalizeDatabaseName(in); got != want {
			t.Errorf("NormalizeDatabaseName(%q) = %q, want %q", in, got, want)
		}
	}
}
