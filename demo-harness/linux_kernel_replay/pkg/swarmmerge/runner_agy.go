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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
)

const (
	// MaxDemoAgentdArgvBytes matches livewindow's hard per-argv byte ceiling (48 KiB).
	MaxDemoAgentdArgvBytes = livewindow.MaxDemoAgentdArgvBytes
	// MaxDemoAgentdJSONBytes matches livewindow's hard per-request JSON ceiling (256 KiB).
	MaxDemoAgentdJSONBytes = livewindow.MaxDemoAgentdJSONBytes

	swarmStageChunkBase64Bytes = 36 << 10
	defaultActorReadyTimeout   = 120 * time.Second
	defaultActorPollInterval   = 1 * time.Second
	defaultHealthzTimeout      = 60 * time.Second
	defaultHealthzInterval     = 500 * time.Millisecond
	// defaultDemoAgentdStatusInterval is the wait between GET /status polls for a driver run whose response was lost.
	defaultDemoAgentdStatusInterval = 5 * time.Second
	// demoAgentdOtherTaskPolls is how often demo-agentd may report another task before the run counts as not started.
	demoAgentdOtherTaskPolls = 3
	// Provenance proto enum constants matching proto/jjserver/v1/provenance.proto.
	protoEntityKindCommit          uint64 = 1
	protoContextTypeAgentTraj      uint64 = 2
	protoAssociationTypeMergedInto uint64 = 3
)

// SubstrateOps abstracts direct-Substrate Actor lifecycle operations backed in
// production by livewindow.SubstrateController (zero AX).
type SubstrateOps interface {
	CreateActor(ctx context.Context, actorName, templateName string) error
	ApplyAgyEgressPolicy(ctx context.Context, actorName string, includeBroker bool) error
	ResumeActor(ctx context.Context, actorName string) error
	SuspendActor(ctx context.Context, actorName string) error
	DeleteActor(ctx context.Context, actorName string) error
	ConnectDemoAgentd(ctx context.Context, actorName string) (*livewindow.DemoAgentdClient, func(), error)
}

// BrokerClient queries demo-subagent-broker health and subagent lifecycle endpoints
// matching demo-harness/demo-subagent-broker/internal/broker/broker.go.
type BrokerClient struct {
	BaseURL     string
	BearerToken string
	HTTPClient  *http.Client
}

// Healthz queries GET /healthz on demo-subagent-broker.
func (b *BrokerClient) Healthz(ctx context.Context) (bool, error) {
	if b == nil || strings.TrimSpace(b.BaseURL) == "" {
		return false, nil
	}
	client := b.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	reqURL := strings.TrimRight(strings.TrimSpace(b.BaseURL), "/") + "/healthz"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return false, err
	}
	if tok := strings.TrimSpace(b.BearerToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("broker /healthz HTTP %d", resp.StatusCode)
	}
	return true, nil
}

// GRPCMetaRecorder writes RESOLVED_CONFLICT contexts and MERGED_INTO lineage edges
// to jj-meta over pure-stdlib HTTP/2 gRPC matching proto/jjserver/v1/provenance.proto.
type GRPCMetaRecorder struct {
	Client *grpcwire.Client
}

// RecordResolvedConflict invokes /jjserver.v1.Provenance/RecordEntityContext with
// CONTEXT_TYPE_AGENT_TRAJECTORY carrying a RESOLVED_CONFLICT JSON envelope.
func (m *GRPCMetaRecorder) RecordResolvedConflict(ctx context.Context, projectID, repoID, mergeCommitOID string, payload map[string]any) error {
	if m == nil || m.Client == nil {
		return nil
	}
	enriched := make(map[string]any, len(payload)+1)
	for k, v := range payload {
		enriched[k] = v
	}
	enriched["event"] = "RESOLVED_CONFLICT"
	rawJSON, err := json.Marshal(enriched)
	if err != nil {
		return fmt.Errorf("marshaling RESOLVED_CONFLICT metadata: %v", err)
	}
	sum := sha256.Sum256(rawJSON)
	fp := hex.EncodeToString(sum[:])

	entityURI := fmt.Sprintf("projects/%s/commits/%s", projectID, mergeCommitOID)
	contextID := fmt.Sprintf("swarm-resolved-%s", shortCommitOID(mergeCommitOID))

	ctxMsg := grpcwire.NewEncoder(len(rawJSON) + 192)
	ctxMsg.AppendString(1, entityURI, false)
	ctxMsg.AppendString(2, contextID, false)
	ctxMsg.AppendVarint(3, protoContextTypeAgentTraj, false)
	ctxMsg.AppendString(4, string(rawJSON), false)
	ctxMsg.AppendString(7, fp, false)
	ctxMsg.AppendString(8, projectID, false)
	ctxMsg.AppendString(9, repoID, false)

	req := grpcwire.NewEncoder(len(ctxMsg.Bytes()) + 32)
	req.AppendBytes(1, ctxMsg.Bytes(), true)
	req.AppendVarint(2, protoEntityKindCommit, false)

	_, err = m.Client.Unary(ctx, "/jjserver.v1.Provenance/RecordEntityContext", req.Bytes())
	return err
}

// RecordMergedInto invokes /jjserver.v1.Provenance/CreateAssociation with
// ASSOCIATION_TYPE_MERGED_INTO linking sourceCommitOID to targetMergeOID.
func (m *GRPCMetaRecorder) RecordMergedInto(ctx context.Context, projectID, sourceCommitOID, targetMergeOID string) error {
	if m == nil || m.Client == nil {
		return nil
	}
	srcURI := fmt.Sprintf("projects/%s/commits/%s", projectID, sourceCommitOID)
	dstURI := fmt.Sprintf("projects/%s/commits/%s", projectID, targetMergeOID)

	assoc := grpcwire.NewEncoder(len(srcURI) + len(dstURI) + 32)
	assoc.AppendString(1, srcURI, false)
	assoc.AppendString(2, dstURI, false)
	assoc.AppendVarint(3, protoAssociationTypeMergedInto, false)

	req := grpcwire.NewEncoder(len(assoc.Bytes()) + len(projectID) + 32)
	req.AppendBytes(1, assoc.Bytes(), true)
	req.AppendVarint(2, protoEntityKindCommit, false)
	req.AppendVarint(3, protoEntityKindCommit, false)
	req.AppendString(4, projectID, false)

	_, err := m.Client.Unary(ctx, "/jjserver.v1.Provenance/CreateAssociation", req.Bytes())
	return err
}

// ActorRepoID returns the per-actor repository ID `<repo>-<actor_name>` required to
// satisfy jj-server check_repo_caller_access (`repo_id.ends_with(actor_name)`).
func ActorRepoID(baseRepo, actorName string) string {
	base := strings.TrimSpace(baseRepo)
	actor := strings.TrimSpace(actorName)
	if actor == "" {
		return base
	}
	if base == "" {
		return actor
	}
	if strings.HasSuffix(base, "-"+actor) || base == actor {
		return base
	}
	return base + "-" + actor
}

// BuildSwarmAgyEgressPolicyDoc constructs a least-privilege Substrate EgressPolicy for
// swarm agy Actors allowing jj-server, jj-meta, direct Gemini HTTPS via ATE egress
// (x-goog-api-key replaced from credentialUri), and optionally demo-subagent-broker
// with ES256 actorJwt replacement (zero model-gateway or AX rules).
func BuildSwarmAgyEgressPolicyDoc(atespace, systemNS, directGeminiHost string, directGeminiPort int, geminiAPIKeyCredentialURI string, includeBroker bool) map[string]any {
	if strings.TrimSpace(systemNS) == "" {
		systemNS = "jj-server-system"
	}
	directGeminiHost = strings.TrimSpace(directGeminiHost)
	if directGeminiHost == "" {
		directGeminiHost = config.DefaultDirectGeminiHost
	}
	if directGeminiPort <= 0 {
		directGeminiPort = config.DefaultDirectGeminiPort
	}
	geminiAPIKeyCredentialURI = strings.TrimSpace(geminiAPIKeyCredentialURI)
	jwtRule := func(host string, port int, audience string) map[string]any {
		return map[string]any{
			"http": map[string]any{
				"hostnames": []string{host},
				"ports":     map[string]any{"numbers": []int{port}},
				"effects": map[string]any{
					"replaceHeaders": []map[string]any{
						{
							"header":   "authorization",
							"prefix":   "Bearer ",
							"actorJwt": map[string]any{"audiences": []string{audience}, "expirationSeconds": 900},
						},
					},
				},
			},
		}
	}
	httpsSpec := map[string]any{
		"hostnames": []string{directGeminiHost},
		"ports":     map[string]any{"numbers": []int{directGeminiPort}},
	}
	if geminiAPIKeyCredentialURI != "" {
		httpsSpec["effects"] = map[string]any{
			"replaceHeaders": []map[string]any{
				{
					"header":        "x-goog-api-key",
					"credentialUri": geminiAPIKeyCredentialURI,
				},
			},
		}
	}
	geminiRule := map[string]any{
		"https": httpsSpec,
	}
	rules := []map[string]any{
		jwtRule(fmt.Sprintf("jj-server.%s.svc.cluster.local", systemNS), 50051, "jj-server"),
		jwtRule(fmt.Sprintf("jj-meta.%s.svc.cluster.local", systemNS), 50053, "jj-server"),
		geminiRule,
	}
	if includeBroker {
		rules = append(rules, jwtRule(fmt.Sprintf("demo-subagent-broker.%s.svc.cluster.local", systemNS), 8095, "jj-server-subagents"))
	}
	return map[string]any{
		"metadata": map[string]any{
			"atespace": atespace,
			"name":     "default",
		},
		"rules": rules,
	}
}

type liveSubstrateOps struct {
	cfg          config.Config
	ctrl         *livewindow.SubstrateController
	routerClient *livewindow.DemoAgentdClient
	workDir      string
}

func (l *liveSubstrateOps) CreateActor(ctx context.Context, actorName, templateName string) error {
	return l.ctrl.CreateActor(ctx, actorName, templateName, "")
}

func (l *liveSubstrateOps) ApplyAgyEgressPolicy(ctx context.Context, actorName string, includeBroker bool) error {
	if err := config.ValidateCredentialURI(l.cfg.GeminiAPIKeyCredentialURI); err != nil {
		return fmt.Errorf("applying agy EgressPolicy for %s/%s: %w", l.cfg.AgentAtespace, actorName, err)
	}
	doc := BuildSwarmAgyEgressPolicyDoc(
		l.cfg.AgentAtespace,
		l.cfg.SystemNamespace,
		l.cfg.DirectGeminiHost,
		l.cfg.DirectGeminiPort,
		l.cfg.GeminiAPIKeyCredentialURI,
		includeBroker,
	)
	rules := doc["rules"]

	var lastErr error
	for attempt := 1; attempt <= 4; attempt++ {
		action := "create"
		applyDoc := doc
		if existing, err := l.runKate(ctx, "get", "egress-policy", actorName, "-a", l.cfg.AgentAtespace, "-o", "json"); err == nil && strings.TrimSpace(existing) != "" {
			var parsed map[string]any
			if uErr := json.Unmarshal([]byte(existing), &parsed); uErr == nil {
				parsed["rules"] = rules
				applyDoc = parsed
				action = "update"
			}
		}
		err := l.applyEgressJSON(ctx, actorName, action, applyDoc)
		if err == nil {
			return nil
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
	return fmt.Errorf("applying agy EgressPolicy for %s/%s: %v", l.cfg.AgentAtespace, actorName, lastErr)
}

func (l *liveSubstrateOps) applyEgressJSON(ctx context.Context, actorName, action string, doc map[string]any) error {
	if err := os.MkdirAll(l.workDir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(l.workDir, "swarm-egress-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	_, err = l.runKate(ctx, action, "egress-policy", actorName, "-a", l.cfg.AgentAtespace, "-f", tmp.Name(), "-o", "json")
	return err
}

func (l *liveSubstrateOps) runKate(ctx context.Context, extra ...string) (string, error) {
	bin := strings.TrimSpace(l.cfg.KubectlAteBin)
	if bin == "" {
		bin = "kubectl-ate"
	}
	var args []string
	if strings.TrimSpace(l.cfg.KubeContext) != "" {
		args = append(args, "--context="+strings.TrimSpace(l.cfg.KubeContext))
	}
	args = append(args, extra...)
	cmd := exec.CommandContext(ctx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("kubectl-ate %v: %v (%s)", extra, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func (l *liveSubstrateOps) ResumeActor(ctx context.Context, actorName string) error {
	if err := l.ctrl.ResumeActor(ctx, actorName); err != nil {
		return err
	}
	return WaitActorRunning(ctx, func(pCtx context.Context) (string, error) {
		raw, err := l.runKate(pCtx, "get", "actor", actorName, "-a", l.cfg.AgentAtespace, "-o", "json")
		if err != nil {
			return "", err
		}
		var doc struct {
			Status struct {
				State string `json:"state"`
			} `json:"status"`
		}
		if uErr := json.Unmarshal([]byte(raw), &doc); uErr != nil {
			return "", uErr
		}
		return strings.TrimSpace(doc.Status.State), nil
	}, defaultActorReadyTimeout, defaultActorPollInterval)
}

// WaitActorRunning polls actor state until ACTOR_STATE_RUNNING, failing fast on
// ACTOR_STATE_CRASHED or ACTOR_STATE_DELETING.
func WaitActorRunning(ctx context.Context, pollFn func(context.Context) (string, error), timeout, interval time.Duration) error {
	if timeout <= 0 {
		timeout = defaultActorReadyTimeout
	}
	if interval <= 0 {
		interval = defaultActorPollInterval
	}
	deadline := time.Now().Add(timeout)
	var lastState string
	var lastErr error
	for {
		state, err := pollFn(ctx)
		if err == nil {
			lastState = strings.TrimSpace(state)
			switch lastState {
			case "ACTOR_STATE_RUNNING":
				return nil
			case "ACTOR_STATE_CRASHED", "ACTOR_STATE_DELETING":
				return fmt.Errorf("actor entered terminal state %s", lastState)
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			if lastErr != nil && lastState == "" {
				return fmt.Errorf("timed out after %s waiting for ACTOR_STATE_RUNNING (last err=%v)", timeout, lastErr)
			}
			return fmt.Errorf("timed out after %s waiting for ACTOR_STATE_RUNNING (last state=%q)", timeout, lastState)
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func waitDemoAgentdHealthz(ctx context.Context, client *livewindow.DemoAgentdClient, atespace, actorName string, timeout, interval time.Duration) error {
	if timeout <= 0 {
		timeout = defaultHealthzTimeout
	}
	if interval <= 0 {
		interval = defaultHealthzInterval
	}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		if _, err := client.Healthz(ctx, atespace, actorName); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("demo-agentd /healthz(%s) not ready after %s: %v", actorName, timeout, lastErr)
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(ctx.Err(), lastErr)
		}
	}
}

func (l *liveSubstrateOps) SuspendActor(ctx context.Context, actorName string) error {
	return l.ctrl.SuspendActor(ctx, actorName)
}

func (l *liveSubstrateOps) DeleteActor(ctx context.Context, actorName string) error {
	return l.ctrl.DeleteActor(ctx, actorName)
}

func (l *liveSubstrateOps) ConnectDemoAgentd(ctx context.Context, actorName string) (*livewindow.DemoAgentdClient, func(), error) {
	if l.routerClient != nil {
		return l.routerClient, func() {}, nil
	}
	proxy, err := l.ctrl.OpenActorProxy(ctx, actorName)
	if err != nil {
		return nil, func() {}, fmt.Errorf("OpenActorProxy(%s): %v", actorName, err)
	}
	client, err := livewindow.NewDemoAgentdClient(proxy.BaseURL, "", "", l.cfg.DemoAgentdPort)
	if err != nil {
		proxy.Close()
		return nil, func() {}, fmt.Errorf("NewDemoAgentdClient(proxy %s): %v", actorName, err)
	}
	return client, proxy.Close, nil
}

// swarmRuntimeEnv returns the like-for-like agent and VFS environment settings
// forwarded identically into both agy Actors and local jetski drivers.
func swarmRuntimeEnv(cfg config.Config, backend string) map[string]string {
	model := strings.TrimSpace(cfg.SwarmAgentModel)
	if model == "" {
		model = cfg.EffectiveSwarmAgentModel()
	}
	if model == "" {
		model = config.DefaultSwarmAgyModel
	}
	filesPerSession := cfg.SwarmFilesPerSession
	if filesPerSession <= 0 {
		filesPerSession = config.DefaultSwarmFilesPerSession
	}
	parallelism := cfg.SwarmSessionParallelism
	if parallelism <= 0 {
		parallelism = config.DefaultSwarmSessionParallelism
	}
	timeoutSec := cfg.SwarmAgentTimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = config.DefaultSwarmAgentTimeoutSec
	}
	memCache := cfg.SwarmVFSMemCacheBytes
	if memCache <= 0 {
		memCache = config.DefaultSwarmVFSMemCacheBytes
	}
	env := map[string]string{
		"SWARM_AGENT_MODEL":         model,
		"SWARM_AGENT_WORKSPACE":     config.ResolveSwarmAgentWorkspace(cfg.SwarmAgentWorkspace, backend),
		"SWARM_FILES_PER_SESSION":   strconv.Itoa(filesPerSession),
		"SWARM_SESSION_PARALLELISM": strconv.Itoa(parallelism),
		"SWARM_AGENT_TIMEOUT_SEC":   strconv.Itoa(timeoutSec),
		"SWARM_VFS_MEM_CACHE_BYTES": strconv.FormatInt(memCache, 10),
	}
	if cfg.SwarmVFSTTLSec > 0 {
		env["SWARM_VFS_TTL_SEC"] = strconv.Itoa(cfg.SwarmVFSTTLSec)
	}
	return env
}

func inClusterActorEnv(cfg config.Config, actorRepo, baseOID string) map[string]string {
	systemNS := strings.TrimSpace(cfg.SystemNamespace)
	if systemNS == "" {
		systemNS = "jj-server-system"
	}
	metaURL := fmt.Sprintf("http://jj-meta.%s.svc.cluster.local:50053", systemNS)
	rtEnv := swarmRuntimeEnv(cfg, config.AgentModeAgy)
	env := map[string]string{
		"JJ_SERVER_URL":            fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", systemNS),
		"JJ_SERVER_META_SERVER":    metaURL,
		"JJ_SERVER_META":           metaURL,
		"JJ_SERVER_PROJECT":        cfg.ProjectID,
		"JJ_SERVER_REPO":           actorRepo,
		"JJ_SERVER_BASE":           baseOID,
		"JJ_SERVER_CLIENT_MODE":    "jj-lite",
		"JJ_SERVER_MOUNT_MODE":     "fuse",
		"AGY_LLM_ROUTE":            "direct-gemini",
		"AGY_MODEL":                rtEnv["SWARM_AGENT_MODEL"],
		"DEMO_SUBAGENT_BROKER_URL": fmt.Sprintf("http://demo-subagent-broker.%s.svc.cluster.local:8095", systemNS),
	}
	for k, v := range rtEnv {
		env[k] = v
	}
	return env
}

func buildBoundedStageRequests(taskPrefix, destDir, execScript string, files map[string][]byte) ([]livewindow.DemoAgentdRunRequest, error) {
	tarGz, err := buildDeterministicTarGz(files)
	if err != nil {
		return nil, err
	}
	b64 := base64.StdEncoding.EncodeToString(tarGz)
	numChunks := (len(b64) + swarmStageChunkBase64Bytes - 1) / swarmStageChunkBase64Bytes
	if numChunks == 0 {
		numChunks = 1
	}

	b64File := destDir + ".tgz.b64"
	reqs := make([]livewindow.DemoAgentdRunRequest, 0, numChunks+1)
	for i := range numChunks {
		start := i * swarmStageChunkBase64Bytes
		end := min(start+swarmStageChunkBase64Bytes, len(b64))
		chunk := b64[start:end]
		var cmd string
		if i == 0 {
			cmd = fmt.Sprintf("set -euo pipefail\nrm -rf %q %q\nmkdir -p %q\nprintf '%%s' '%s' > %q\n", destDir, b64File, destDir, chunk, b64File)
		} else {
			cmd = fmt.Sprintf("set -euo pipefail\nprintf '%%s' '%s' >> %q\n", chunk, b64File)
		}
		req := livewindow.DemoAgentdRunRequest{
			TaskID:     fmt.Sprintf("%s-stage-%03d", taskPrefix, i),
			Commands:   []string{"bash", "-lc", cmd},
			Workdir:    "/workspace",
			TimeoutSec: 120,
			Sync:       true,
		}
		if err := validateDemoAgentdRequestBounds(req); err != nil {
			return nil, fmt.Errorf("stage request %d: %w", i, err)
		}
		reqs = append(reqs, req)
	}

	unpackCmd := fmt.Sprintf("set -euo pipefail\nbase64 -d %q | tar -xzf - -C %q\nchmod +x %q\nrm -f %q\n",
		b64File, destDir, filepath.Join(destDir, execScript), b64File)
	unpackReq := livewindow.DemoAgentdRunRequest{
		TaskID:     taskPrefix + "-stage-unpack",
		Commands:   []string{"bash", "-lc", unpackCmd},
		Workdir:    "/workspace",
		TimeoutSec: 120,
		Sync:       true,
	}
	if err := validateDemoAgentdRequestBounds(unpackReq); err != nil {
		return nil, fmt.Errorf("unpack stage request: %w", err)
	}
	reqs = append(reqs, unpackReq)
	return reqs, nil
}

func buildDeterministicTarGz(files map[string][]byte) ([]byte, error) {
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)

	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		return nil, err
	}
	tw := tar.NewWriter(gw)
	for _, name := range names {
		data := files[name]
		mode := int64(0o644)
		if strings.HasSuffix(name, ".sh") {
			mode = 0o755
		}
		hdr := &tar.Header{
			Name:    name,
			Mode:    mode,
			Size:    int64(len(data)),
			ModTime: time.Unix(0, 0).UTC(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, err
		}
		if _, err := tw.Write(data); err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func validateDemoAgentdRequestBounds(req livewindow.DemoAgentdRunRequest) error {
	for i, arg := range req.Commands {
		if len(arg) > MaxDemoAgentdArgvBytes {
			return fmt.Errorf("argv[%d] length %d exceeds MaxDemoAgentdArgvBytes (%d)", i, len(arg), MaxDemoAgentdArgvBytes)
		}
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshaling demo-agentd request: %v", err)
	}
	if len(raw) > MaxDemoAgentdJSONBytes {
		return fmt.Errorf("JSON body size %d exceeds MaxDemoAgentdJSONBytes (%d)", len(raw), MaxDemoAgentdJSONBytes)
	}
	return nil
}

const (
	agyStageDir = "/tmp/swarm_unit"
	agyMountDir = "/workspace/merge"
	agyStateDir = "/tmp/jj-vfs-swarm"
	// agyUnitTimeoutSec bounds one lane or node, which can hold many merges and agent sessions.
	agyUnitTimeoutSec = 4 * 3600
)

// newAgyTransport runs each driver in its own Substrate Actor through demo-agentd, and
// suspends and deletes the Actor when the driver returns. Provisioning (actor
// creation, egress policy, boot, healthz, tarball staging) and teardown are timed
// separately from driver execution so E2E metrics exclude sandbox lifecycle overhead.
func newAgyTransport(cfg config.Config, sub SubstrateOps, healthzTimeout, healthzInterval time.Duration) unitTransport {
	return func(ctx context.Context, unit driverUnit) (run unitRun, err error) {
		actorName := unit.Name
		run.LifecycleMeasured = true
		tProvision := time.Now()
		if err := sub.CreateActor(ctx, actorName, cfg.AgentTemplateAgy); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			// A failed create can still leave an Actor behind, so the delete is tried anyway.
			tTear := time.Now()
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if dErr := sub.DeleteActor(cleanCtx, actorName); dErr != nil && !isActorNotFound(dErr) {
				run.CleanupErrors = append(run.CleanupErrors, fmt.Sprintf("DeleteActor(%s) after the failed create: %v", actorName, dErr))
			}
			run.TeardownWallSeconds = time.Since(tTear).Seconds()
			return run, fmt.Errorf("CreateActor(%s): %v", actorName, err)
		}
		defer func() {
			tTear := time.Now()
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			// A leaked Actor keeps running and holding quota, so cleanup failures go into the unit result.
			if sErr := sub.SuspendActor(cleanCtx, actorName); sErr != nil {
				run.CleanupErrors = append(run.CleanupErrors, fmt.Sprintf("SuspendActor(%s): %v", actorName, sErr))
			}
			if dErr := sub.DeleteActor(cleanCtx, actorName); dErr != nil {
				run.CleanupErrors = append(run.CleanupErrors, fmt.Sprintf("DeleteActor(%s): %v", actorName, dErr))
			}
			run.TeardownWallSeconds = time.Since(tTear).Seconds()
		}()

		if err := sub.ApplyAgyEgressPolicy(ctx, actorName, strings.TrimSpace(cfg.BrokerURL) != ""); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("ApplyAgyEgressPolicy(%s): %v", actorName, err)
		}
		if err := sub.ResumeActor(ctx, actorName); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("ResumeActor(%s): %v", actorName, err)
		}
		client, closeProxy, err := sub.ConnectDemoAgentd(ctx, actorName)
		if err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, err
		}
		defer closeProxy()
		if err := waitDemoAgentdHealthz(ctx, client, cfg.AgentAtespace, actorName, healthzTimeout, healthzInterval); err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, err
		}

		stageReqs, err := buildBoundedStageRequests(actorName, agyStageDir, driverScriptName, map[string][]byte{
			driverScriptName: []byte(unit.Script),
			driverSpecName:   unit.Spec,
		})
		if err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("staging %s: %v", actorName, err)
		}
		for i, sReq := range stageReqs {
			st, sErr := client.Run(ctx, cfg.AgentAtespace, actorName, sReq)
			if sErr != nil || st.State != "COMPLETED" || st.ExitCode != 0 {
				run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
				return run, fmt.Errorf("stage chunk %d/%d failed on %s: err=%v state=%s exit=%d", i+1, len(stageReqs), actorName, sErr, st.State, st.ExitCode)
			}
		}

		execReq, err := buildAgyExecRequest(cfg, unit)
		if err != nil {
			run.ProvisionWallSeconds = time.Since(tProvision).Seconds()
			return run, fmt.Errorf("building exec request for %s: %v", actorName, err)
		}
		run.ProvisionWallSeconds = time.Since(tProvision).Seconds()

		// The staging requests are idempotent and may retry; the driver run is not, so it is sent once.
		tExec := time.Now()
		status, err := client.RunOnce(ctx, cfg.AgentAtespace, actorName, execReq)
		var answered *livewindow.DemoAgentdHTTPError
		if err != nil && !errors.As(err, &answered) {
			// No answer from demo-agentd means a lost response, not a lost run, so the task is looked up and never posted again.
			status, err = awaitDemoAgentdTask(ctx, client, cfg.AgentAtespace, actorName, execReq.TaskID, err, healthzInterval, (agyUnitTimeoutSec+300)*time.Second)
		}
		run.ExecWallSeconds = time.Since(tExec).Seconds()
		run.ExecMeasured = true
		if err != nil {
			return run, fmt.Errorf("demo-agentd POST /run(%s): %v", actorName, err)
		}
		run.Stdout = status.Output
		if status.State != "COMPLETED" || status.ExitCode != 0 {
			return run, fmt.Errorf("actor %s failed: state=%s exit=%d err=%s", actorName, status.State, status.ExitCode, status.Error)
		}
		return run, nil
	}
}

// isActorNotFound reports a delete error that only says the Actor does not exist,
// which is the expected answer after a create that left nothing behind. kubectl-ate
// reports errors as text, so the check reads the message.
func isActorNotFound(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "notfound")
}

// awaitDemoAgentdTask polls GET /status after a POST /run that got no answer from
// demo-agentd. It returns the terminal status of taskID, or an error when demo-agentd keeps
// reporting another task, which means the run never started.
func awaitDemoAgentdTask(ctx context.Context, client *livewindow.DemoAgentdClient, atespace, actor, taskID string, runErr error, interval, timeout time.Duration) (livewindow.DemoAgentdTaskStatus, error) {
	if interval <= 0 {
		interval = defaultDemoAgentdStatusInterval
	}
	deadline := time.Now().Add(timeout)
	otherTask := 0
	var lastErr error
	for {
		st, err := client.Status(ctx, atespace, actor)
		switch {
		case err != nil:
			lastErr = err
		case st.TaskID != taskID:
			otherTask++
			if otherTask >= demoAgentdOtherTaskPolls {
				return st, fmt.Errorf("POST /run got no answer (%v) and demo-agentd reports task %q in state %q, so task %s did not start; it was not posted again", runErr, st.TaskID, st.State, taskID)
			}
		case st.IsTerminal():
			return st, nil
		default:
			otherTask = 0
		}
		if time.Now().After(deadline) {
			return livewindow.DemoAgentdTaskStatus{}, fmt.Errorf("POST /run got no answer (%v) and task %s did not finish within %s (last status error: %v)", runErr, taskID, timeout, lastErr)
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return livewindow.DemoAgentdTaskStatus{}, errors.Join(ctx.Err(), runErr)
		}
	}
}

// buildAgyExecRequest builds the demo-agentd POST /run request that starts a staged
// driver with the per-actor JJ_SERVER_REPO and in-cluster Service DNS.
func buildAgyExecRequest(cfg config.Config, unit driverUnit) (livewindow.DemoAgentdRunRequest, error) {
	env := inClusterActorEnv(cfg, unit.RepoID, unit.BaseOID)
	env["SWARM_STAGE_DIR"] = agyStageDir
	env["SWARM_MOUNT_DIR"] = agyMountDir
	env["SWARM_STATE_DIR"] = agyStateDir
	env["SWARM_AGENT_BACKEND"] = config.AgentModeAgy

	req := livewindow.DemoAgentdRunRequest{
		TaskID:     unit.Name + "-run",
		Commands:   []string{"bash", "-lc", "set -euo pipefail\nexec python3 " + agyStageDir + "/" + driverScriptName + "\n"},
		Env:        env,
		Workdir:    "/workspace",
		TimeoutSec: agyUnitTimeoutSec,
		Sync:       true,
	}
	if err := validateDemoAgentdRequestBounds(req); err != nil {
		return livewindow.DemoAgentdRunRequest{}, err
	}
	return req, nil
}
