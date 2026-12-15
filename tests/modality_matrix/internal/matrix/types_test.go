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

package matrix

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAllModalitiesContract(t *testing.T) {
	mods := AllModalities()
	if len(mods) != 4 {
		t.Fatalf("len(AllModalities()) = %d, want 4", len(mods))
	}
	wantIDs := []string{CellSubstrateJJLite, CellSubstrateJJ, CellK8sJJLite, CellK8sJJ}
	for i, m := range mods {
		if m.ID != wantIDs[i] {
			t.Errorf("AllModalities()[%d].ID = %q, want %q", i, m.ID, wantIDs[i])
		}
		wantSet := []string{"--set", "orchestrator.mode=" + m.OrchestratorMode, "--set", "client.flavor=" + m.ClientFlavor}
		if got := m.HelmSetArgs(); !slices.Equal(got, wantSet) {
			t.Errorf("%s.HelmSetArgs() = %v, want %v", m.ID, got, wantSet)
		}
		if m.ClientFlavor == ClientFlavorJJLite && m.MountMode != MountModeFuse {
			t.Errorf("%s MountMode = %q, want %q", m.ID, m.MountMode, MountModeFuse)
		}
		if m.ClientFlavor == ClientFlavorJJ && m.MountMode != MountModeDirect {
			t.Errorf("%s MountMode = %q, want %q", m.ID, m.MountMode, MountModeDirect)
		}
	}
	if mods[0].HelmDefault {
		t.Errorf("AllModalities()[0].HelmDefault = true, want false for substrate+jj-lite")
	}
	if !mods[1].HelmDefault {
		t.Errorf("AllModalities()[1].HelmDefault = false, want true for substrate+jj")
	}
}

func TestParseModalityAndList(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantID  string
		wantErr bool
	}{
		{name: "canonical_substrate_lite", input: "substrate_jj_lite", wantID: CellSubstrateJJLite},
		{name: "label_substrate_lite", input: "substrate+jj-lite", wantID: CellSubstrateJJLite},
		{name: "label_substrate_jj", input: "substrate+jj", wantID: CellSubstrateJJ},
		{name: "canonical_k8s_lite", input: "k8s_jj_lite", wantID: CellK8sJJLite},
		{name: "label_k8s_jj", input: "k8s+jj", wantID: CellK8sJJ},
		{name: "unknown_flavor_rejected", input: "k8s_unknown", wantErr: true},
		{name: "empty_rejected", input: "", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseModality(tc.input)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParseModality(%q) err = %v, wantErr %v", tc.input, err, tc.wantErr)
			}
			if !tc.wantErr && got.ID != tc.wantID {
				t.Errorf("ParseModality(%q).ID = %q, want %q", tc.input, got.ID, tc.wantID)
			}
		})
	}

	all, err := ParseModalityList("all")
	if err != nil || len(all) != 4 {
		t.Errorf("ParseModalityList(\"all\") = (%d items, %v), want (4, nil)", len(all), err)
	}
	subset, err := ParseModalityList("k8s+jj-lite,k8s+jj,k8s_jj")
	if err != nil || len(subset) != 2 {
		t.Errorf("ParseModalityList dedup = (%d items, %v), want (2, nil)", len(subset), err)
	}
}

func TestValidateRawOutputPath(t *testing.T) {
	safeDir := t.TempDir()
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

	tests := []struct {
		name    string
		path    string
		wantErr bool
	}{
		{name: "tmp_allowed", path: "/tmp/jj-server-work/modality_matrix", wantErr: false},
		{name: "temp_dir_allowed", path: filepath.Join(safeDir, "out.json"), wantErr: false},
		{name: "git_repo_nested_rejected", path: filepath.Join(gitRepo, "sub", "out.json"), wantErr: true},
		{name: "git_dir_rejected", path: filepath.Join(gitRepo, ".git", "out.json"), wantErr: true},
		{name: "jj_repo_nested_rejected", path: filepath.Join(jjRepo, "sub", "out.json"), wantErr: true},
		{name: "repo_symlink_rejected", path: filepath.Join(linkToRepo, "sub", "out.json"), wantErr: true},
		{name: "empty_rejected", path: "   ", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRawOutputPath(tc.path)
			if (err != nil) != tc.wantErr {
				t.Errorf("ValidateRawOutputPath(%q) err = %v, wantErr %v", tc.path, err, tc.wantErr)
			}
		})
	}
}

func TestBuildK8sNetworkPolicyZeroSubstrateRefs(t *testing.T) {
	np := BuildK8sNetworkPolicy("jj-server-agents", "mx-kl-test-w00", "jj-server-system", "jj-server-build")
	if np["kind"] != "NetworkPolicy" {
		t.Fatalf("BuildK8sNetworkPolicy kind = %v, want NetworkPolicy", np["kind"])
	}
	// Verify rendered policy contains zero Substrate tokens.
	if refs := ScanForbiddenSubstrateRefs(strings.TrimSpace(mustJSON(t, np))); len(refs) != 0 {
		t.Errorf("BuildK8sNetworkPolicy contained forbidden Substrate refs: %+v", refs)
	}
}
