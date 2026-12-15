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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jjserver.io/jjserver/demo-harness/max_parallel_bench/internal/bench"
)

func TestFlagParsers(t *testing.T) {
	lvls, err := parseIntCSV("50, 100,250,500")
	if err != nil || len(lvls) != 4 || lvls[0] != 50 || lvls[3] != 500 {
		t.Fatalf("parseIntCSV: %v %v", lvls, err)
	}
	if _, err := parseIntCSV("50,-1"); err == nil {
		t.Fatal("expected negative integer rejected")
	}

	kv, err := parseKVCSV("sandbox.gke.io/runtime=gvisor,jj-server/pool=build")
	if err != nil || kv["sandbox.gke.io/runtime"] != "gvisor" || kv["jj-server/pool"] != "build" {
		t.Fatalf("parseKVCSV: %v %v", kv, err)
	}

	tols, err := parseTolerationsCSV("jj-server/pool=build:NoSchedule,dedicated:NoExecute")
	if err != nil || len(tols) != 2 || tols[0].Operator != "Equal" || tols[1].Operator != "Exists" {
		t.Fatalf("parseTolerationsCSV: %+v %v", tols, err)
	}
}

func TestReportSubcommandMergesTracks(t *testing.T) {
	dir := t.TempDir()
	writeTrack := func(name, track, client string) string {
		tr := bench.TrackResult{
			SchemaVersion:      bench.SchemaVersion,
			Track:              track,
			RunID:              "cli01",
			OrchestratorMode:   track,
			BazelEnabled:       false,
			ControlPlaneClient: client,
			Verify: bench.RuntimeVerify{
				ClientMode:                "jj",
				ClientBin:                 "/usr/local/bin/jj-client",
				EntrypointVerified:        true,
				VFSMounted:                true,
				WorkingCopyType:           bench.ExpectedWorkingCopyType,
				BazelDisabledVerified:     true,
				BazelBuildPodsCount:       0,
				ZeroSubstrateInK8s:        track == bench.TrackK8s,
				ZeroKubectlAteInSubstrate: track == bench.TrackSubstrate,
			},
			Passed: true,
		}
		raw, _ := json.Marshal(tr)
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p1 := writeTrack("t1.json", bench.TrackK8s, bench.ControlPlaneK8sREST)
	p2 := writeTrack("t2.json", bench.TrackSubstrate, bench.ControlPlaneDirectGRPC)
	sumOut := filepath.Join(dir, "summary.json")
	repOut := filepath.Join(dir, "REPORT.md")

	if err := runReportCmd([]string{
		"--run-id", "cli01",
		"--track1-json", p1,
		"--track2-json", p2,
		"--summary-out", sumOut,
		"--report-out", repOut,
	}); err != nil {
		t.Fatalf("runReportCmd: %v", err)
	}

	mdBytes, err := os.ReadFile(repOut)
	if err != nil {
		t.Fatalf("reading report: %v", err)
	}
	if !strings.Contains(string(mdBytes), "cli01") || !strings.Contains(string(mdBytes), "PASS") {
		t.Fatalf("unexpected report output:\n%s", string(mdBytes))
	}
}
