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

package swarmmerge

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

const (
	// localStateRoot holds the per-unit state directories. It is /tmp whatever TMPDIR
	// says, because the Marina launcher accepts result files only under /tmp or the
	// home directory and a jj-vfs control socket path must stay short.
	localStateRoot = "/tmp"
	// localDriverStopGrace is how long a cancelled driver gets to unmount before it is killed.
	localDriverStopGrace = 20 * time.Second
)

// newLocalTransport runs each driver with bash on the harness host, which must
// have jj-lite, jj-vfs, and python3 on PATH and reach the Marina launcher. The
// driver calls the launcher for the agent step.
func newLocalTransport(cfg config.Config, workDir string) unitTransport {
	return newLocalTransportWithTokenSource(cfg, workDir, nil)
}

// newLocalTransportWithTokenSource is like newLocalTransport and falls back to
// minting a bearer token via tokSrc (for example KubectlTokenSource from
// --token-sa) into a private 0600 token file when neither cfg.BearerToken nor
// cfg.TokenFile is configured.
func newLocalTransportWithTokenSource(cfg config.Config, workDir string, tokSrc grpcwire.TokenSource) unitTransport {
	return func(ctx context.Context, unit driverUnit) (run unitRun, err error) {
		run.LifecycleMeasured = true
		tProvision := time.Now()
		unitDir := filepath.Join(workDir, "units", unit.Name)
		for _, dir := range []string{unitDir, localStateRoot} {
			if err := config.ValidateNonCitCPath(dir); err != nil {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, err
			}
		}
		stageDir := filepath.Join(unitDir, "stage")
		mountDir := filepath.Join(unitDir, "mnt")
		for _, dir := range []string{stageDir, mountDir} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("creating %q: %v", dir, err)
			}
		}
		if err := os.WriteFile(filepath.Join(stageDir, driverScriptName), []byte(unit.Script), 0o644); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("staging driver for %s: %v", unit.Name, err)
		}
		if err := os.WriteFile(filepath.Join(stageDir, driverSpecName), unit.Spec, 0o644); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("staging spec for %s: %v", unit.Name, err)
		}
		stateDir, err := os.MkdirTemp(localStateRoot, "swm-state-")
		if err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("creating state dir for %s: %v", unit.Name, err)
		}
		defer os.RemoveAll(stateDir)

		tokenFile := strings.TrimSpace(cfg.TokenFile)
		bearerToken := strings.TrimSpace(cfg.BearerToken)
		if bearerToken == "" && tokenFile == "" && tokSrc != nil {
			minted, err := tokSrc.Token(ctx)
			if err != nil {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("minting bearer token for %s: %v", unit.Name, err)
			}
			bearerToken = strings.TrimSpace(minted)
			if bearerToken == "" {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("token source returned empty bearer token for %s", unit.Name)
			}
		}
		if bearerToken != "" {
			// The token gets its own 0700 directory, so it is not next to the exchange
			// directory that agent sessions read and write.
			tokenDir, err := os.MkdirTemp(localStateRoot, "swm-token-")
			if err != nil {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("creating the token directory for %s: %v", unit.Name, err)
			}
			defer os.RemoveAll(tokenDir)
			tokenFile = filepath.Join(tokenDir, "jj-token")
			if err := os.WriteFile(tokenFile, []byte(bearerToken), 0o600); err != nil {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("writing the token file for %s: %v", unit.Name, err)
			}
		}
		rtEnv := swarmRuntimeEnv(cfg, config.AgentModeJetski)
		managedKeys := map[string]bool{
			"SWARM_AGENT_MODEL":         true,
			"SWARM_AGENT_WORKSPACE":     true,
			"SWARM_FILES_PER_SESSION":   true,
			"SWARM_SESSION_PARALLELISM": true,
			"SWARM_AGENT_TIMEOUT_SEC":   true,
			"SWARM_VFS_MEM_CACHE_BYTES": true,
			"SWARM_VFS_TTL_SEC":         true,
		}
		env := make([]string, 0, len(os.Environ())+16+len(rtEnv))
		for _, kv := range os.Environ() {
			// jj-lite and jj-vfs also accept a token from JJ_SERVER_ACTOR_TOKEN, JJ_SERVER_TOKEN,
			// or JJ_SERVER_TOKEN_FILE. With a token file, remove ambient copies so only the
			// transport's token file reaches the driver.
			if tokenFile != "" && (strings.HasPrefix(kv, "JJ_SERVER_TOKEN=") || strings.HasPrefix(kv, "JJ_SERVER_ACTOR_TOKEN=") || strings.HasPrefix(kv, "JJ_SERVER_TOKEN_FILE=")) {
				continue
			}
			if key, _, ok := strings.Cut(kv, "="); ok && managedKeys[key] {
				continue
			}
			env = append(env, kv)
		}

		cmd := exec.CommandContext(ctx, "bash", "-c", `exec python3 "${SWARM_STAGE_DIR}/`+driverScriptName+`"`)
		cmd.Dir = unitDir
		cmd.Env = append(env,
			"JJ_SERVER_URL="+cfg.ServerAddr,
			"JJ_SERVER_PROJECT="+cfg.ProjectID,
			"JJ_SERVER_REPO="+unit.RepoID,
			"JJ_SERVER_BASE="+unit.BaseOID,
			"SWARM_LAUNCHER_URL="+cfg.MarinaLauncherURL,
			"SWARM_AGENT_BACKEND="+config.AgentModeJetski,
			"SWARM_STAGE_DIR="+stageDir,
			"SWARM_MOUNT_DIR="+mountDir,
			"SWARM_STATE_DIR="+stateDir,
		)
		for _, k := range slices.Sorted(maps.Keys(rtEnv)) {
			cmd.Env = append(cmd.Env, k+"="+rtEnv[k])
		}
		if tokenFile != "" {
			cmd.Env = append(cmd.Env, "JJ_SERVER_TOKEN_FILE="+tokenFile)
		}
		// The driver gets its own process group, so a cancel reaches jj-vfs and the
		// inner driver too and jj-vfs can unmount before the group is killed.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
		cmd.WaitDelay = localDriverStopGrace
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		run.ProvisionWallSeconds = time.Since(tProvision).Seconds()

		tExec := time.Now()
		runErr := cmd.Run()
		run.ExecWallSeconds = time.Since(tExec).Seconds()
		run.ExecMeasured = true

		tTear := time.Now()
		if cmd.Process != nil {
			// A driver that ended can still leave a jj-vfs behind, so the group is stopped before the state dir goes away.
			stopProcessGroup(cmd.Process.Pid)
		}
		_ = os.WriteFile(filepath.Join(unitDir, "driver.stderr.log"), stderr.Bytes(), 0o644)
		run.TeardownWallSeconds = time.Since(tTear).Seconds()
		run.Stdout = stdout.String()
		if runErr != nil {
			tail := stderr.Bytes()
			if len(tail) > 600 {
				tail = tail[len(tail)-600:]
			}
			return run, fmt.Errorf("local driver %s: %v (%s)", unit.Name, runErr, bytes.TrimSpace(tail))
		}
		return run, nil
	}
}

// stopProcessGroup ends every process the driver left in its group. jj-vfs handles
// SIGTERM by unmounting, and anything still alive after the grace period is killed.
func stopProcessGroup(pgid int) {
	if syscall.Kill(-pgid, syscall.SIGTERM) != nil {
		// The group is already empty.
		return
	}
	deadline := time.Now().Add(localDriverStopGrace)
	for syscall.Kill(-pgid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
}
