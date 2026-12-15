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
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateNonCitCPath(t *testing.T) {
	tmpDir := t.TempDir()
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	symlinkIntoCitC := filepath.Join(tmpDir, "citc_link")
	if err := os.Symlink(citcWS, symlinkIntoCitC); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	tests := []struct {
		name    string
		path    string
		wantErr bool
		wantIs  error
	}{
		{name: "empty_path", path: "", wantErr: true},
		{name: "citc_nested_out", path: filepath.Join(citcWS, "repo", "out"), wantErr: true, wantIs: ErrCitCPath},
		{name: "citc_dot_dir", path: filepath.Join(citcWS, ".citc", "out"), wantErr: true, wantIs: ErrCitCPath},
		{name: "symlink_into_citc", path: filepath.Join(symlinkIntoCitC, "nested"), wantErr: true, wantIs: ErrCitCPath},
		{name: "local_tmp_dir", path: filepath.Join(tmpDir, "run1"), wantErr: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateNonCitCPath(tc.path)
			if (err != nil) != tc.wantErr {
				t.Errorf("ValidateNonCitCPath(%q) err = %v, wantErr %v", tc.path, err, tc.wantErr)
				return
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Errorf("ValidateNonCitCPath(%q) err = %v, want errors.Is(%v)", tc.path, err, tc.wantIs)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	tmpOut := filepath.Join(t.TempDir(), "replay-out")
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	baseCfg := func() Config {
		c := DefaultConfig(func(string) string { return "" })
		c.OutDir = tmpOut
		c.DryRun = true
		return c
	}

	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{name: "valid_dry_run_default", mutate: func(*Config) {}, wantErr: false},
		{name: "valid_report_only_without_allow_live", mutate: func(c *Config) {
			c.DryRun = false
			c.AllowLive = false
			c.Mode = ModeReportOnly
		}, wantErr: false},
		{name: "reject_live_without_allow_live", mutate: func(c *Config) {
			c.DryRun = false
			c.AllowLive = false
			c.Mode = ModeFull
		}, wantErr: true},
		{name: "allow_live_full_postgres", mutate: func(c *Config) {
			c.DryRun = false
			c.AllowLive = true
			c.Backend = BackendPostgres
		}, wantErr: false},
		{name: "reject_invalid_mode", mutate: func(c *Config) { c.Mode = "bogus" }, wantErr: true},
		{name: "reject_invalid_backend", mutate: func(c *Config) { c.Backend = "sqlite" }, wantErr: true},
		{name: "allow_objects_all", mutate: func(c *Config) { c.ObjectsScope = ObjectsAll }, wantErr: false},
		{name: "reject_invalid_objects_scope", mutate: func(c *Config) { c.ObjectsScope = "partial" }, wantErr: true},
		{name: "allow_lane_client_mode_mixed", mutate: func(c *Config) { c.LaneClientMode = "mixed" }, wantErr: false},
		{name: "reject_invalid_lane_client_mode", mutate: func(c *Config) { c.LaneClientMode = "git" }, wantErr: true},
		{name: "reject_batch_over_limit", mutate: func(c *Config) { c.BatchSize = MaxBatchSize + 1 }, wantErr: true},
		{name: "reject_zero_workers", mutate: func(c *Config) { c.Workers = 0 }, wantErr: true},
		{name: "reject_citc_out_dir", mutate: func(c *Config) {
			c.OutDir = filepath.Join(citcWS, "ws", "out")
		}, wantErr: true},
		{name: "allow_swarm_multiway_merge_dry_run", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.RepoDir = "/data/linux.git"
			c.Categories = 8
			c.MergeArity = 4
			c.RebaseTurbulencePct = 25
			c.AgentMode = AgentModeAgy
			c.ConflictVerify = ConflictVerifySyntax
		}, wantErr: false},
		{name: "allow_swarm_jetski_kbuild_bounds", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.RepoDir = "/data/linux.git"
			c.Categories = 5
			c.MergeArity = 8
			c.RebaseTurbulencePct = 50
			c.AgentMode = AgentModeJetski
			c.ConflictVerify = ConflictVerifyKbuild
		}, wantErr: false},
		{name: "reject_swarm_empty_repo_dir_dry_run", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.DryRun = true
			c.RepoDir = ""
		}, wantErr: true},
		{name: "reject_swarm_empty_repo_dir_live", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.DryRun = false
			c.AllowLive = true
			c.RepoDir = "   "
		}, wantErr: true},
		{name: "reject_swarm_categories_below_5", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.Categories = 4
		}, wantErr: true},
		{name: "reject_swarm_categories_above_8", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.Categories = 9
		}, wantErr: true},
		{name: "reject_swarm_merge_arity_below_2", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.MergeArity = 1
		}, wantErr: true},
		{name: "reject_swarm_merge_arity_above_8", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.MergeArity = 9
		}, wantErr: true},
		{name: "reject_swarm_rebase_turbulence_negative", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.RebaseTurbulencePct = -1
		}, wantErr: true},
		{name: "reject_swarm_rebase_turbulence_over_50", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.RebaseTurbulencePct = 51
		}, wantErr: true},
		{name: "reject_swarm_invalid_agent_mode", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = "both"
		}, wantErr: true},
		{name: "reject_swarm_invalid_conflict_verify", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.ConflictVerify = "none"
		}, wantErr: true},
		{name: "reject_swarm_negative_max_pulls_per_lane", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmMaxPullsPerLane = -1
		}, wantErr: true},
		{name: "allow_swarm_plan_only_without_allow_live", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.DryRun = false
			c.AllowLive = false
			c.SwarmPlanOnly = true
		}, wantErr: false},
		{name: "reject_swarm_plan_only_in_other_mode", mutate: func(c *Config) {
			c.Mode = ModeIngest
			c.SwarmPlanOnly = true
		}, wantErr: true},
		{name: "reject_swarm_live_without_allow_live", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.DryRun = false
			c.AllowLive = false
		}, wantErr: true},
		{name: "reject_swarm_agy_pro_model_dry_run", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeAgy
			c.SwarmAgentModel = "gemini-2.5-pro"
		}, wantErr: true},
		{name: "reject_swarm_jetski_pro_model_dry_run", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeJetski
			c.SwarmAgentModel = "gemini-2.5-pro"
		}, wantErr: true},
		{name: "allow_swarm_jetski_default_hydrogen_model", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeJetski
			c.SwarmAgentModel = ""
		}, wantErr: false},
		{name: "reject_swarm_invalid_agent_workspace", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmAgentWorkspace = "symlink"
		}, wantErr: true},
		{name: "reject_swarm_zero_files_per_session", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmFilesPerSession = 0
		}, wantErr: true},
		{name: "reject_swarm_zero_session_parallelism", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmSessionParallelism = 0
		}, wantErr: true},
		{name: "reject_swarm_zero_agent_timeout", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmAgentTimeoutSec = 0
		}, wantErr: true},
		{name: "reject_swarm_zero_vfs_mem_cache", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmVFSMemCacheBytes = 0
		}, wantErr: true},
		{name: "reject_swarm_negative_vfs_ttl", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.SwarmVFSTTLSec = -1
		}, wantErr: true},
		{name: "allow_swarm_agy_hydrogen_model_live_with_cred_uri", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeAgy
			c.DryRun = false
			c.AllowLive = true
			c.GeminiAPIKeyCredentialURI = "secret://jj-server/gemini-api-key"
		}, wantErr: false},
		{name: "reject_swarm_agy_live_without_cred_uri", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeAgy
			c.DryRun = false
			c.AllowLive = true
			c.GeminiAPIKeyCredentialURI = ""
		}, wantErr: true},
		{name: "reject_swarm_agy_raw_api_key_as_cred_uri", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeAgy
			c.DryRun = true
			c.GeminiAPIKeyCredentialURI = "AIzaSyFakeKeyDoNotAllow"
		}, wantErr: true},
		{name: "reject_swarm_agy_non_uri_cred_uri", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.AgentMode = AgentModeAgy
			c.DryRun = true
			c.GeminiAPIKeyCredentialURI = "just-a-plain-string"
		}, wantErr: true},
		{name: "reject_swarm_invalid_direct_gemini_port", mutate: func(c *Config) {
			c.Mode = ModeSwarmMultiwayMergeTest
			c.DirectGeminiPort = 0
		}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Errorf("Config.Validate() (%s) = %v, wantErr %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestConfigBindFlags(t *testing.T) {
	tmpOut := filepath.Join(t.TempDir(), "flags-out")
	cfg := DefaultConfig(func(string) string { return "" })
	fs := flag.NewFlagSet("linux_replay", flag.ContinueOnError)
	cfg.BindFlags(fs)

	args := []string{
		"--mode=ingest",
		"--backend=postgres",
		"--repo-dir=/data/linux.git",
		"--server=http://127.0.0.1:50051",
		"--admin-server=http://127.0.0.1:50052",
		"--project=linux-pg",
		"--repo=torvalds-linux",
		"--since-ref=v6.10",
		"--live-window-commits=500",
		"--workers=32",
		"--batch-size=256",
		"--out-dir=" + tmpOut,
		"--dry-run",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("fs.Parse(%v) unexpected error: %v", args, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("cfg.Validate() unexpected error: %v", err)
	}
	if cfg.Mode != ModeIngest || cfg.Backend != BackendPostgres || cfg.Workers != 32 || cfg.BatchSize != 256 || cfg.SinceRef != "v6.10" {
		t.Errorf("parsed flags = (%q, %q, %d, %d, %q), want (ingest, postgres, 32, 256, v6.10)",
			cfg.Mode, cfg.Backend, cfg.Workers, cfg.BatchSize, cfg.SinceRef)
	}
}

func TestConfigBindSwarmFlags(t *testing.T) {
	tmpOut := filepath.Join(t.TempDir(), "swarm-flags-out")
	cfg := DefaultConfig(func(string) string { return "" })
	fs := flag.NewFlagSet("linux_replay", flag.ContinueOnError)
	cfg.BindFlags(fs)

	args := []string{
		"--mode=swarm-multiway-merge-test",
		"--repo-dir=/data/linux.git",
		"--categories=6",
		"--merge-arity=3",
		"--rebase-turbulence-pct=30",
		"--agent-mode=jetski",
		"--conflict-verify=structural",
		"--broker-url=http://127.0.0.1:18095",
		"--marina-launcher-url=http://127.0.0.1:18096",
		"--agent-template-agy=demo-agent-agy-linux",
		"--direct-gemini-host=generativelanguage.googleapis.com",
		"--direct-gemini-port=443",
		"--gemini-api-key-credential-uri=secret://jj-server/gemini-api-key",
		"--swarm-agent-model=gemini-4-hydrogen",
		"--swarm-agent-workspace=exchange",
		"--swarm-files-per-session=6",
		"--swarm-session-parallelism=2",
		"--swarm-agent-timeout-sec=900",
		"--swarm-vfs-mem-cache-bytes=268435456",
		"--swarm-vfs-ttl-sec=30",
		"--require-truth-parity",
		"--since-ref=v7.3",
		"--end-ref=v7.4-rc1",
		"--swarm-max-pulls-per-lane=3",
		"--swarm-skip-closure-upload",
		"--out-dir=" + tmpOut,
		"--dry-run",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("fs.Parse(%v) unexpected error: %v", args, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("cfg.Validate() unexpected error: %v", err)
	}
	if cfg.SinceRef != "v7.3" || cfg.EndRef != "v7.4-rc1" || cfg.SwarmMaxPullsPerLane != 3 || !cfg.SwarmSkipClosureUpload || cfg.SwarmPlanOnly {
		t.Errorf("parsed swarm window flags = (%q, %q, %d, %t, %t), want (v7.3, v7.4-rc1, 3, true, false)",
			cfg.SinceRef, cfg.EndRef, cfg.SwarmMaxPullsPerLane, cfg.SwarmSkipClosureUpload, cfg.SwarmPlanOnly)
	}
	if cfg.Mode != ModeSwarmMultiwayMergeTest || cfg.Categories != 6 || cfg.MergeArity != 3 ||
		cfg.RebaseTurbulencePct != 30 || cfg.AgentMode != AgentModeJetski ||
		cfg.ConflictVerify != ConflictVerifyStructural || cfg.BrokerURL != "http://127.0.0.1:18095" ||
		cfg.MarinaLauncherURL != "http://127.0.0.1:18096" || cfg.AgentTemplateAgy != "demo-agent-agy-linux" ||
		cfg.DirectGeminiHost != DefaultDirectGeminiHost || cfg.DirectGeminiPort != DefaultDirectGeminiPort ||
		cfg.GeminiAPIKeyCredentialURI != "secret://jj-server/gemini-api-key" || cfg.SwarmAgentModel != DefaultSwarmAgyModel ||
		cfg.SwarmAgentWorkspace != AgentWorkspaceExchange || cfg.SwarmFilesPerSession != 6 ||
		cfg.SwarmSessionParallelism != 2 || cfg.SwarmAgentTimeoutSec != 900 ||
		cfg.SwarmVFSMemCacheBytes != 268435456 || cfg.SwarmVFSTTLSec != 30 || !cfg.RequireTruthParity {
		t.Errorf("parsed swarm config mismatch: %+v", cfg)
	}
	// Ensure no --fixture-corpus fallback flag exists.
	if fs.Lookup("fixture-corpus") != nil {
		t.Errorf("flag --fixture-corpus must never be registered")
	}
}

func TestSwarmAgentParityDefaults(t *testing.T) {
	cfg := DefaultConfig(func(string) string { return "" })
	if cfg.SwarmAgentWorkspace != AgentWorkspaceAuto ||
		cfg.SwarmFilesPerSession != DefaultSwarmFilesPerSession ||
		cfg.SwarmSessionParallelism != DefaultSwarmSessionParallelism ||
		cfg.SwarmAgentTimeoutSec != DefaultSwarmAgentTimeoutSec ||
		cfg.SwarmVFSMemCacheBytes != DefaultSwarmVFSMemCacheBytes ||
		cfg.SwarmVFSTTLSec != DefaultSwarmVFSTTLSec ||
		cfg.RequireTruthParity {
		t.Fatalf("unexpected parity defaults: %+v", cfg)
	}

	agyCfg := cfg
	agyCfg.AgentMode = AgentModeAgy
	jetskiCfg := cfg
	jetskiCfg.AgentMode = AgentModeJetski

	if agyCfg.EffectiveSwarmAgentModel() != DefaultSwarmAgyModel || jetskiCfg.EffectiveSwarmAgentModel() != DefaultSwarmAgyModel {
		t.Errorf("default models = (agy=%q, jetski=%q), want both %q",
			agyCfg.EffectiveSwarmAgentModel(), jetskiCfg.EffectiveSwarmAgentModel(), DefaultSwarmAgyModel)
	}
	if agyCfg.EffectiveSwarmAgentWorkspace() != AgentWorkspaceMount || jetskiCfg.EffectiveSwarmAgentWorkspace() != AgentWorkspaceExchange {
		t.Errorf("auto workspace = (agy=%q, jetski=%q), want (mount, exchange)",
			agyCfg.EffectiveSwarmAgentWorkspace(), jetskiCfg.EffectiveSwarmAgentWorkspace())
	}
	agyCfg.SwarmAgentWorkspace = AgentWorkspaceExchange
	jetskiCfg.SwarmAgentWorkspace = AgentWorkspaceMount
	if agyCfg.EffectiveSwarmAgentWorkspace() != AgentWorkspaceExchange || jetskiCfg.EffectiveSwarmAgentWorkspace() != AgentWorkspaceMount {
		t.Errorf("explicit workspace override = (agy=%q, jetski=%q), want (exchange, mount)",
			agyCfg.EffectiveSwarmAgentWorkspace(), jetskiCfg.EffectiveSwarmAgentWorkspace())
	}
}

func TestDefaultRawOutputBaseFallsBackWhenHomeInCitC(t *testing.T) {
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	got := DefaultRawOutputBase(func(k string) string {
		if k == "HOME" {
			return citcWS
		}
		return ""
	})
	want := filepath.Join(os.TempDir(), "jj-server-work", "linux_kernel_replay")
	if got != want {
		t.Errorf("DefaultRawOutputBase(.citc HOME) = %q, want %q", got, want)
	}
}

func TestHarnessPlacement(t *testing.T) {
	inPod := func(k string) string {
		if k == "KUBERNETES_SERVICE_HOST" {
			return "10.0.0.1"
		}
		return ""
	}
	noPod := func(string) string { return "" }
	tests := []struct {
		name   string
		getenv func(string) string
		server string
		want   string
	}{
		{"in-cluster", inPod, "http://jj-server.lkr-spanner.svc.cluster.local:50051", "in-cluster pod h1 -> jj-server.lkr-spanner.svc.cluster.local:50051"},
		{"loopback tunnel", noPod, "http://127.0.0.1:15251", "external host h1 -> 127.0.0.1:15251 (loopback tunnel, e.g. kubectl port-forward)"},
		{"localhost tunnel", noPod, "http://localhost:15251", "external host h1 -> localhost:15251 (loopback tunnel, e.g. kubectl port-forward)"},
		{"external direct", noPod, "https://jj.example.com:443", "external host h1 -> jj.example.com:443"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := HarnessPlacement(tc.getenv, "h1", tc.server); got != tc.want {
				t.Errorf("HarnessPlacement(%q) = %q, want %q", tc.server, got, tc.want)
			}
		})
	}
}
