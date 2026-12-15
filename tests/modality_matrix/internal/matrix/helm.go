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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type forbiddenPattern struct {
	name string
	re   *regexp.Regexp
}

var forbiddenSubstratePatterns = []forbiddenPattern{
	{name: "ate-system", re: regexp.MustCompile(`(?i)ate-system`)},
	{name: "EgressPolicy", re: regexp.MustCompile(`(?i)\bEgressPolicy\b`)},
	{name: "servicedns-ca", re: regexp.MustCompile(`(?i)servicedns-ca`)},
	{name: "/var/run/secrets/ateapi", re: regexp.MustCompile(`(?i)/var/run/secrets/ateapi`)},
	{name: "ateapi", re: regexp.MustCompile(`(?i)\bateapi\b`)},
	{name: "podidentity", re: regexp.MustCompile(`(?i)podidentity`)},
	{name: "ate.dev/api-access", re: regexp.MustCompile(`(?i)ate\.dev/api-access`)},
	{name: "podcert.ate.dev", re: regexp.MustCompile(`(?i)podcert\.ate\.dev`)},
	{name: "ate.dev", re: regexp.MustCompile(`(?i)ate\.dev`)},
	{name: "atenet-egress", re: regexp.MustCompile(`(?i)atenet-egress`)},
	{name: "atenet-router", re: regexp.MustCompile(`(?i)atenet-router`)},
	{name: "/run/podcert", re: regexp.MustCompile(`(?i)/run/podcert`)},
}

var (
	reYAMLKind          = regexp.MustCompile(`^\s*kind:\s*([A-Za-z0-9_.-]+)`)
	reYAMLName          = regexp.MustCompile(`^\s*name:\s*["']?([A-Za-z0-9_.-]+)["']?`)
	reYAMLReplicas      = regexp.MustCompile(`^\s*replicas:\s*(\d+)`)
	reYAMLMaxConnsCNPG  = regexp.MustCompile(`^\s*max_connections:\s*["']?(\d+)["']?`)
	reYAMLDBMaxConns    = regexp.MustCompile(`^\s*DB_MAX_CONNS:\s*["']?(\d+)["']?`)
	reYAMLAuthMode      = regexp.MustCompile(`^\s*(?:JJ_SERVER_AUTH_MODE|AUTH_MODE):\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLMetaMaxConns  = regexp.MustCompile(`--max-conns(?:=|\s+)(\d+)`)
	reYAMLOrchMode      = regexp.MustCompile(`^\s*ORCHESTRATOR_MODE:\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLClientMode    = regexp.MustCompile(`^\s*JJ_SERVER_CLIENT_MODE:\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLDisableRBE    = regexp.MustCompile(`^\s*K8S_SANDBOX_DISABLE_RBE:\s*["']?([A-Za-z0-9_-]+)["']?`)
	reLogOrchMode       = regexp.MustCompile(`(?:"orchestrator_mode"\s*:\s*"|orchestrator_mode\s*=\s*"?)([a-z0-9_-]+)`)
	reLogOrchBackend    = regexp.MustCompile(`(?:"orchestrator_backend"\s*:\s*"|orchestrator_backend\s*=\s*"?)([a-z0-9_-]+)`)
	reLogClientMode     = regexp.MustCompile(`(?:"client_mode"\s*:\s*"|client_mode\s*=\s*"?)([a-z0-9_-]+)`)
	reLogEntrypointBin  = regexp.MustCompile(`entrypoint\.sh:[^\n]*client_mode=([a-z0-9_-]+)\s+bin=([^\s]+)`)
	reLogSubstrateCalls = regexp.MustCompile(`(?i)(?:ate-system|api\.ate-system\.svc|atenet-router\.ate-system\.svc|idp\.ate-system\.svc)`)
	reModelGateway      = regexp.MustCompile(`(?i)model[-_]?gateway`)
	reANSI              = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
)

// ExecCommand executes a real external binary with context cancellation and captures
// stdout, stderr, and the process exit code.
func ExecCommand(ctx context.Context, dir string, extraEnv []string, name string, args ...string) (string, string, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return stdout.String(), stderr.String(), exitCode, err
}

// ScanForbiddenSubstrateRefs scans rendered YAML or log text for any prohibited
// Agent Substrate identifier.
func ScanForbiddenSubstrateRefs(content string) []ForbiddenRef {
	var found []ForbiddenRef
	lines := strings.Split(content, "\n")
	for idx, rawLine := range lines {
		trimmed := strings.TrimSpace(rawLine)
		if trimmed == "" || trimmed == "---" {
			continue
		}
		for _, pat := range forbiddenSubstratePatterns {
			if pat.re.MatchString(rawLine) {
				snippet := trimmed
				if len(snippet) > 160 {
					snippet = snippet[:160] + "..."
				}
				found = append(found, ForbiddenRef{
					Line:    idx + 1,
					Pattern: pat.name,
					Snippet: snippet,
				})
				break
			}
		}
	}
	return found
}

// ScanForbiddenModelGatewayRefs scans non-comment YAML lines for removed model-gateway references.
func ScanForbiddenModelGatewayRefs(content string) []ForbiddenRef {
	var found []ForbiddenRef
	for idx, rawLine := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(rawLine)
		if trimmed == "" || trimmed == "---" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if reModelGateway.MatchString(rawLine) {
			snippet := trimmed
			if len(snippet) > 160 {
				snippet = snippet[:160] + "..."
			}
			found = append(found, ForbiddenRef{
				Line:    idx + 1,
				Pattern: "model-gateway",
				Snippet: snippet,
			})
		}
	}
	return found
}

// CountYAMLDocuments counts non-empty Kubernetes manifest documents (those declaring
// a kind: field) in a multi-document YAML stream.
func CountYAMLDocuments(yamlContent string) int {
	count := 0
	for _, doc := range splitYAMLDocuments(yamlContent) {
		if extractDocumentKind(doc) != "" {
			count++
		}
	}
	return count
}

func splitYAMLDocuments(yamlContent string) []string {
	var docs []string
	var cur strings.Builder
	for _, line := range strings.Split(yamlContent, "\n") {
		if strings.TrimSpace(line) == "---" {
			if cur.Len() > 0 {
				docs = append(docs, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
	}
	if cur.Len() > 0 {
		docs = append(docs, cur.String())
	}
	return docs
}

func extractDocumentKind(doc string) string {
	for _, line := range strings.Split(doc, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if m := reYAMLKind.FindStringSubmatch(line); len(m) == 2 {
			return m[1]
		}
	}
	return ""
}

func extractDocumentName(doc string) string {
	inMeta := false
	for _, line := range strings.Split(doc, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(line, "metadata:") {
			inMeta = true
			continue
		}
		if inMeta && len(line) > 0 && line[0] != ' ' && line[0] != '\t' {
			inMeta = false
		}
		if inMeta {
			if m := reYAMLName.FindStringSubmatch(line); len(m) == 2 {
				return m[1]
			}
		}
	}
	return ""
}

// ManifestAudit summarizes offline structural checks on rendered Helm YAML.
type ManifestAudit struct {
	ResourceCount             int
	ZeroSubstrateRefs         bool
	ForbiddenRefs             []ForbiddenRef
	ZeroModelGatewayResources bool
	ModelGatewayResources     []string
	ModelGatewayRefs          []ForbiddenRef
	CNPGConnections           int
	CNPGMaxConnections        int
	ServerReplicas            int
	DisableRBE                bool
	StrictAuthVerified        bool
	ObservedOrchModes         []string
	ObservedClientMode        string
	Reasons                   []string
}

// AuditRenderedYAML validates resource count, Substrate isolation (for k8s cells),
// zero model-gateway resources, strict auth preservation, CNPG connection budget,
// and rendered mode settings.
func AuditRenderedYAML(yamlContent string, spec ModalitySpec) ManifestAudit {
	audit := ManifestAudit{
		ZeroSubstrateRefs:         true,
		ZeroModelGatewayResources: true,
		StrictAuthVerified:        true,
	}

	var (
		serverReplicas int
		serverDBConns  int
		metaReplicas   int
		metaMaxConns   int
		cnpgMaxConns   int
		sawAuthMode    bool
	)

	docs := splitYAMLDocuments(yamlContent)
	orchModes := make(map[string]bool)

	for _, doc := range docs {
		kind := extractDocumentKind(doc)
		if kind == "" {
			continue
		}
		audit.ResourceCount++
		name := extractDocumentName(doc)
		if reModelGateway.MatchString(name) {
			audit.ZeroModelGatewayResources = false
			resID := fmt.Sprintf("%s/%s", kind, name)
			audit.ModelGatewayResources = append(audit.ModelGatewayResources, resID)
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("forbidden model-gateway resource %s in rendered manifests", resID))
		}

		for _, line := range strings.Split(doc, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			if m := reYAMLAuthMode.FindStringSubmatch(line); len(m) == 2 {
				sawAuthMode = true
				if !strings.EqualFold(m[1], "strict") {
					audit.StrictAuthVerified = false
					audit.Reasons = append(audit.Reasons, fmt.Sprintf("non-strict auth mode %q in %s/%s", m[1], kind, name))
				}
			}
			if m := reYAMLOrchMode.FindStringSubmatch(line); len(m) == 2 {
				orchModes[strings.ToLower(m[1])] = true
			}
			if m := reYAMLClientMode.FindStringSubmatch(line); len(m) == 2 {
				audit.ObservedClientMode = strings.ToLower(m[1])
			}
			if kind == "Cluster" && strings.HasPrefix(name, "jjserver-pg") {
				if m := reYAMLMaxConnsCNPG.FindStringSubmatch(line); len(m) == 2 {
					if v, err := strconv.Atoi(m[1]); err == nil && v > 0 {
						cnpgMaxConns = v
					}
				}
			}
			if kind == "ConfigMap" && strings.Contains(name, "jj-server") {
				if m := reYAMLDBMaxConns.FindStringSubmatch(line); len(m) == 2 {
					if v, err := strconv.Atoi(m[1]); err == nil && v > 0 {
						serverDBConns = v
					}
				}
			}
			if kind == "ConfigMap" && strings.Contains(name, "bazel-build") {
				if m := reYAMLDisableRBE.FindStringSubmatch(line); len(m) == 2 {
					audit.DisableRBE = strings.EqualFold(m[1], "true")
				}
			}
			if kind == "Deployment" && strings.Contains(name, "jj-server") {
				if m := reYAMLReplicas.FindStringSubmatch(line); len(m) == 2 && serverReplicas == 0 {
					if v, err := strconv.Atoi(m[1]); err == nil && v > 0 {
						serverReplicas = v
					}
				}
			}
			if kind == "Deployment" && strings.Contains(name, "jj-meta") {
				if m := reYAMLReplicas.FindStringSubmatch(line); len(m) == 2 && metaReplicas == 0 {
					if v, err := strconv.Atoi(m[1]); err == nil && v > 0 {
						metaReplicas = v
					}
				}
				if m := reYAMLMetaMaxConns.FindStringSubmatch(line); len(m) == 2 {
					if v, err := strconv.Atoi(m[1]); err == nil && v > 0 {
						metaMaxConns = v
					}
				}
			}
		}
	}

	if audit.ResourceCount == 0 {
		audit.Reasons = append(audit.Reasons, "helm template produced 0 Kubernetes resources")
	}
	if !sawAuthMode {
		audit.StrictAuthVerified = false
		audit.Reasons = append(audit.Reasons, "rendered manifests missing strict auth mode configuration")
	}

	for mode := range orchModes {
		audit.ObservedOrchModes = append(audit.ObservedOrchModes, mode)
		if mode != spec.OrchestratorMode {
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("rendered ORCHESTRATOR_MODE=%q does not match expected %q", mode, spec.OrchestratorMode))
		}
	}
	if audit.ObservedClientMode != "" && audit.ObservedClientMode != spec.ClientFlavor {
		audit.Reasons = append(audit.Reasons, fmt.Sprintf("rendered JJ_SERVER_CLIENT_MODE=%q does not match expected %q", audit.ObservedClientMode, spec.ClientFlavor))
	}

	audit.ServerReplicas = serverReplicas
	if serverReplicas > 0 && serverDBConns > 0 {
		if metaReplicas > 0 && metaMaxConns == 0 {
			metaMaxConns = 20
		}
		audit.CNPGConnections = serverReplicas*serverDBConns + metaReplicas*metaMaxConns + 10
		if cnpgMaxConns == 0 {
			cnpgMaxConns = 250
		}
		audit.CNPGMaxConnections = cnpgMaxConns
		if audit.CNPGConnections > audit.CNPGMaxConnections {
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("CNPG connection budget %d exceeds max_connections %d", audit.CNPGConnections, audit.CNPGMaxConnections))
		}
	}

	mgRefs := ScanForbiddenModelGatewayRefs(yamlContent)
	audit.ModelGatewayRefs = mgRefs
	if len(mgRefs) > 0 {
		audit.ZeroModelGatewayResources = false
		if len(audit.ModelGatewayResources) == 0 {
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("found %d forbidden model-gateway reference(s) in rendered manifests", len(mgRefs)))
		}
	}

	if spec.OrchestratorMode == OrchestratorK8s {
		refs := ScanForbiddenSubstrateRefs(yamlContent)
		audit.ForbiddenRefs = refs
		audit.ZeroSubstrateRefs = len(refs) == 0
		if !audit.ZeroSubstrateRefs {
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("found %d forbidden Substrate reference(s) in k8s render", len(refs)))
		}
	} else {
		audit.ZeroSubstrateRefs = false
	}

	return audit
}

// HelmOptions configures real Helm lint, template, validation, and install/apply execution.
type HelmOptions struct {
	HelmBin          string
	KubectlBin       string
	KubeconformBin   string
	KubeContext      string
	ChartDir         string
	ReleaseName      string
	Namespace        string
	ValuesFiles      []string
	ExtraSetArgs     []string
	RenderedYAMLPath string
	Install          bool
	SkipJobsOnApply  bool
	WaitTimeout      time.Duration
}

// HelmSupportsUpgrade checks whether helmBin includes the `upgrade` subcommand
// (Google's internal helm v3.22 build is template-only).
func HelmSupportsUpgrade(ctx context.Context, helmBin string) bool {
	if helmBin == "" {
		helmBin = "helm"
	}
	_, _, code, err := ExecCommand(ctx, "", nil, helmBin, "upgrade", "--help")
	return err == nil && code == 0
}

// FilterNonJobManifests strips one-shot Job documents from a multi-document YAML stream
// so isolated apply runs never recreate migration or seed jobs against shared databases.
func FilterNonJobManifests(yamlContent string) string {
	var kept []string
	for _, doc := range splitYAMLDocuments(yamlContent) {
		kind := extractDocumentKind(doc)
		if kind == "" || kind == "Job" {
			continue
		}
		kept = append(kept, strings.TrimSpace(doc))
	}
	if len(kept) == 0 {
		return ""
	}
	return strings.Join(kept, "\n---\n") + "\n"
}

// RunHelmCheck runs real `helm lint --strict`, real `helm template`, optional real
// `kubeconform -strict`, audits rendered YAML, and optionally installs/applies the release.
func RunHelmCheck(ctx context.Context, opts HelmOptions, spec ModalitySpec) (HelmCheckResult, string, error) {
	helmBin := opts.HelmBin
	if helmBin == "" {
		helmBin = "helm"
	}
	kubectlBin := opts.KubectlBin
	if kubectlBin == "" {
		kubectlBin = "kubectl"
	}
	release := opts.ReleaseName
	if release == "" {
		release = "matrix-" + strings.ReplaceAll(spec.ID, "_", "-")
	}
	ns := opts.Namespace
	if ns == "" {
		ns = "jj-server-system"
	}

	setArgs := spec.HelmSetArgs()
	hasRegistry := false
	for _, kv := range opts.ExtraSetArgs {
		trimmed := strings.TrimSpace(kv)
		if trimmed != "" {
			if strings.HasPrefix(trimmed, "global.imageRegistry=") || strings.HasPrefix(trimmed, "imageRegistry=") {
				hasRegistry = true
			}
			setArgs = append(setArgs, "--set", trimmed)
		}
	}
	var valuesArgs []string
	for _, vf := range opts.ValuesFiles {
		trimmed := strings.TrimSpace(vf)
		if trimmed != "" {
			valuesArgs = append(valuesArgs, "-f", trimmed)
			if !hasRegistry {
				if raw, rErr := os.ReadFile(trimmed); rErr == nil && strings.Contains(string(raw), "imageRegistry") {
					hasRegistry = true
				}
			}
		}
	}
	if !hasRegistry {
		reg := strings.TrimSpace(os.Getenv("IMAGE_REGISTRY"))
		if reg == "" {
			reg = strings.TrimSpace(os.Getenv("AR_REPO"))
		}
		if reg == "" {
			reg = "us-central1-docker.pkg.dev/my-gcp-project/jj-server"
		}
		setArgs = append([]string{"--set", "global.imageRegistry=" + reg}, setArgs...)
	}

	res := HelmCheckResult{
		ChartDir:     opts.ChartDir,
		ReleaseName:  release,
		Namespace:    ns,
		HelmSetArgs:  setArgs,
		DeployMethod: "template-only",
	}

	if opts.RenderedYAMLPath != "" {
		if err := ValidateRawOutputPath(opts.RenderedYAMLPath); err != nil {
			return res, "", err
		}
	}

	// 1. Real `helm lint --strict`.
	lintArgs := append([]string{"lint", "--strict", opts.ChartDir}, valuesArgs...)
	lintArgs = append(lintArgs, setArgs...)
	_, lintErr, lintCode, err := ExecCommand(ctx, "", nil, helmBin, lintArgs...)
	if err != nil || lintCode != 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("helm lint failed (exit %d): %s", lintCode, strings.TrimSpace(lintErr)))
	} else {
		res.LintPassed = true
	}

	// 2. Real `helm template --include-crds`.
	tmplArgs := append([]string{"template", release, opts.ChartDir, "--namespace", ns, "--include-crds"}, valuesArgs...)
	tmplArgs = append(tmplArgs, setArgs...)
	rendered, tmplErr, tmplCode, err := ExecCommand(ctx, "", nil, helmBin, tmplArgs...)
	if err != nil || tmplCode != 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("helm template failed (exit %d): %s", tmplCode, strings.TrimSpace(tmplErr)))
		return res, "", fmt.Errorf("helm template %s: %s", spec.ID, strings.TrimSpace(tmplErr))
	}

	renderFile := opts.RenderedYAMLPath
	if renderFile == "" {
		tmp, tmpErr := os.CreateTemp("", "matrix-helm-*.yaml")
		if tmpErr != nil {
			return res, "", fmt.Errorf("creating temp manifest file: %v", tmpErr)
		}
		renderFile = tmp.Name()
		_ = tmp.Close()
		defer os.Remove(renderFile)
	} else {
		if err := os.MkdirAll(filepath.Dir(renderFile), 0o755); err != nil {
			return res, "", fmt.Errorf("creating directory for %q: %v", renderFile, err)
		}
	}
	if err := os.WriteFile(renderFile, []byte(rendered), 0o644); err != nil {
		return res, "", fmt.Errorf("writing rendered YAML %q: %v", renderFile, err)
	}

	// 3. Optional real `kubeconform -strict -summary -ignore-missing-schemas`.
	kcBin := opts.KubeconformBin
	if kcBin == "" {
		if found, lookErr := exec.LookPath("kubeconform"); lookErr == nil {
			kcBin = found
		}
	}
	if kcBin != "" {
		res.KubeconformChecked = true
		_, kcErr, kcCode, runErr := ExecCommand(ctx, "", nil, kcBin, "-strict", "-summary", "-ignore-missing-schemas", renderFile)
		if runErr != nil || kcCode != 0 {
			res.Reasons = append(res.Reasons, fmt.Sprintf("kubeconform failed (exit %d): %s", kcCode, strings.TrimSpace(kcErr)))
		} else {
			res.KubeconformPassed = true
		}
	}

	// 4. Audit rendered YAML for resource count, Substrate isolation, CNPG budget, strict auth.
	audit := AuditRenderedYAML(rendered, spec)
	res.ResourceCount = audit.ResourceCount
	res.ZeroSubstrateRefs = audit.ZeroSubstrateRefs
	res.ForbiddenRefs = audit.ForbiddenRefs
	res.CNPGConnections = audit.CNPGConnections
	res.CNPGMaxConnections = audit.CNPGMaxConnections
	res.ServerReplicas = audit.ServerReplicas
	res.DisableRBE = audit.DisableRBE
	res.StrictAuthVerified = audit.StrictAuthVerified
	res.Reasons = append(res.Reasons, audit.Reasons...)

	// 5. Optional live Helm install or template+kubectl apply fallback.
	if opts.Install && len(res.Reasons) == 0 {
		t0 := time.Now()
		timeout := opts.WaitTimeout
		if timeout <= 0 {
			timeout = 5 * time.Minute
		}
		if HelmSupportsUpgrade(ctx, helmBin) {
			res.DeployMethod = "helm-upgrade"
			upArgs := []string{
				"upgrade", "--install", release, opts.ChartDir,
				"--namespace", ns, "--create-namespace",
				"--wait", "--timeout", timeout.String(),
			}
			if opts.KubeContext != "" {
				upArgs = append(upArgs, "--kube-context", opts.KubeContext)
			}
			upArgs = append(upArgs, valuesArgs...)
			upArgs = append(upArgs, setArgs...)
			_, upErr, upCode, runErr := ExecCommand(ctx, "", nil, helmBin, upArgs...)
			res.InstallDurationMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
			if runErr != nil || upCode != 0 {
				res.Reasons = append(res.Reasons, fmt.Sprintf("helm upgrade --install failed (exit %d): %s", upCode, strings.TrimSpace(upErr)))
			} else {
				res.Installed = true
			}
		} else {
			res.DeployMethod = "helm-template-kubectl-apply"
			applyPath := renderFile
			if opts.SkipJobsOnApply {
				filtered := FilterNonJobManifests(rendered)
				nonJobPath := strings.TrimSuffix(renderFile, ".yaml") + "-nonjobs.yaml"
				if wErr := os.WriteFile(nonJobPath, []byte(filtered), 0o644); wErr != nil {
					return res, rendered, fmt.Errorf("writing non-job manifest %q: %v", nonJobPath, wErr)
				}
				applyPath = nonJobPath
			}
			kcArgs := kubectlBaseArgs(opts.KubeContext)
			kcArgs = append(kcArgs, "apply", "-f", applyPath)
			_, apErr, apCode, runErr := ExecCommand(ctx, "", nil, kubectlBin, kcArgs...)
			res.InstallDurationMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
			if runErr != nil || apCode != 0 {
				res.Reasons = append(res.Reasons, fmt.Sprintf("kubectl apply rendered chart failed (exit %d): %s", apCode, strings.TrimSpace(apErr)))
			} else {
				res.Installed = true
			}
		}
	}

	res.Passed = len(res.Reasons) == 0 && res.LintPassed && (!res.KubeconformChecked || res.KubeconformPassed) && (!opts.Install || res.Installed)
	return res, rendered, nil
}

// ParseStartupLog inspects raw container startup logs for one component and checks
// active orchestrator_mode, client_mode, binary selection, and k8s Substrate isolation.
func ParseStartupLog(service, podName, rawLog string, spec ModalitySpec) ServiceLogCheck {
	chk := ServiceLogCheck{
		Service: service,
		PodName: podName,
		Found:   strings.TrimSpace(rawLog) != "",
	}
	if !chk.Found {
		chk.Detail = "no log output captured"
		return chk
	}

	lines := strings.Split(rawLog, "\n")
	for _, rawLine := range lines {
		line := reANSI.ReplaceAllString(rawLine, "")
		if m := reLogEntrypointBin.FindStringSubmatch(line); len(m) == 3 {
			chk.ObservedClientMode = strings.ToLower(m[1])
			chk.ObservedBinaryPath = m[2]
			chk.MatchedLine = strings.TrimSpace(line)
		}
		if m := reLogOrchMode.FindStringSubmatch(line); len(m) == 2 {
			chk.ObservedOrchestratorMode = strings.ToLower(m[1])
			if chk.MatchedLine == "" {
				chk.MatchedLine = strings.TrimSpace(line)
			}
		}
		if m := reLogOrchBackend.FindStringSubmatch(line); len(m) == 2 {
			if chk.ObservedOrchestratorMode == "" {
				chk.ObservedOrchestratorMode = strings.ToLower(m[1])
			}
			if chk.MatchedLine == "" {
				chk.MatchedLine = strings.TrimSpace(line)
			}
		}
		if m := reLogClientMode.FindStringSubmatch(line); len(m) == 2 {
			chk.ObservedClientMode = strings.ToLower(m[1])
			if chk.MatchedLine == "" {
				chk.MatchedLine = strings.TrimSpace(line)
			}
		}
		if spec.OrchestratorMode == OrchestratorK8s && reLogSubstrateCalls.MatchString(line) {
			trimmed := strings.TrimSpace(line)
			if len(trimmed) > 160 {
				trimmed = trimmed[:160] + "..."
			}
			if len(chk.SubstrateRefsFound) < 10 {
				chk.SubstrateRefsFound = append(chk.SubstrateRefsFound, trimmed)
			}
		}
	}

	var errs []string
	switch service {
	case "agent-entrypoint":
		if chk.ObservedClientMode != spec.ClientFlavor {
			errs = append(errs, fmt.Sprintf("client_mode=%q, want %q", chk.ObservedClientMode, spec.ClientFlavor))
		}
		if chk.ObservedBinaryPath != "" && !strings.HasSuffix(chk.ObservedBinaryPath, filepath.Base(spec.ExpectedBinary)) {
			errs = append(errs, fmt.Sprintf("bin=%q, want suffix %q", chk.ObservedBinaryPath, filepath.Base(spec.ExpectedBinary)))
		}
	default:
		if chk.ObservedOrchestratorMode != spec.OrchestratorMode {
			errs = append(errs, fmt.Sprintf("orchestrator_mode=%q, want %q", chk.ObservedOrchestratorMode, spec.OrchestratorMode))
		}
	}

	if spec.OrchestratorMode == OrchestratorK8s && len(chk.SubstrateRefsFound) > 0 {
		errs = append(errs, fmt.Sprintf("detected %d ate-system log reference(s) in k8s mode", len(chk.SubstrateRefsFound)))
	}

	chk.Passed = len(errs) == 0
	if len(errs) > 0 {
		chk.Detail = strings.Join(errs, "; ")
	} else {
		chk.Detail = "ok"
	}
	return chk
}

// VerifyStartupLogs evaluates startup logs across all jj-server services and agent entrypoint.
func VerifyStartupLogs(spec ModalitySpec, serviceLogs, podNames map[string]string) StartupLogsResult {
	res := StartupLogsResult{
		ExpectedOrchestratorMode: spec.OrchestratorMode,
		ExpectedClientMode:       spec.ClientFlavor,
		Services:                 make(map[string]ServiceLogCheck),
		ZeroSubstrateCallsInK8s:  spec.OrchestratorMode == OrchestratorK8s,
	}

	required := []string{"jj-server", "jj-meta", "bazel-build", "agent-entrypoint"}
	for _, svc := range required {
		chk := ParseStartupLog(svc, podNames[svc], serviceLogs[svc], spec)
		res.Services[svc] = chk
		if !chk.Passed {
			res.Reasons = append(res.Reasons, fmt.Sprintf("%s: %s", svc, chk.Detail))
		}
		if spec.OrchestratorMode == OrchestratorK8s && len(chk.SubstrateRefsFound) > 0 {
			res.ZeroSubstrateCallsInK8s = false
		}
	}
	if spec.OrchestratorMode != OrchestratorK8s {
		res.ZeroSubstrateCallsInK8s = false
	}

	res.Passed = len(res.Reasons) == 0
	return res
}

// CollectLiveServiceLogs reads live startup logs from running pods in systemNS.
func CollectLiveServiceLogs(ctx context.Context, kubectlBin, kubeContext, systemNS string) (map[string]string, map[string]string, error) {
	if kubectlBin == "" {
		kubectlBin = "kubectl"
	}
	targets := []struct {
		service   string
		namespace string
		selector  string
	}{
		{service: "jj-server", namespace: systemNS, selector: "app=jj-server"},
		{service: "jj-meta", namespace: systemNS, selector: "app=jj-meta"},
		{service: "bazel-build", namespace: systemNS, selector: "app=bazel-build"},
	}

	logs := make(map[string]string, len(targets))
	pods := make(map[string]string, len(targets))
	for _, t := range targets {
		podName, err := firstRunningPod(ctx, kubectlBin, kubeContext, t.namespace, t.selector)
		if err != nil {
			logs[t.service] = ""
			continue
		}
		pods[t.service] = podName
		args := append(kubectlBaseArgs(kubeContext), "-n", t.namespace, "logs", podName, "--tail=400")
		stdout, stderr, code, runErr := ExecCommand(ctx, "", nil, kubectlBin, args...)
		if runErr != nil || code != 0 {
			logs[t.service] = stderr
			continue
		}
		logs[t.service] = stdout + "\n" + stderr
	}
	return logs, pods, nil
}

func kubectlBaseArgs(kubeContext string) []string {
	if strings.TrimSpace(kubeContext) == "" {
		return nil
	}
	return []string{"--context", strings.TrimSpace(kubeContext)}
}

func firstRunningPod(ctx context.Context, kubectlBin, kubeContext, ns, selector string) (string, error) {
	args := append(kubectlBaseArgs(kubeContext), "-n", ns, "get", "pods", "-l", selector,
		"--field-selector=status.phase=Running", "-o", "json")
	stdout, stderr, code, err := ExecCommand(ctx, "", nil, kubectlBin, args...)
	if err != nil || code != 0 {
		return "", fmt.Errorf("listing pods %s/%s: %s", ns, selector, strings.TrimSpace(stderr))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(stdout), &list); err != nil {
		return "", fmt.Errorf("decoding pod list %s/%s: %v", ns, selector, err)
	}
	if len(list.Items) == 0 {
		return "", fmt.Errorf("no running pods matching %s in %s", selector, ns)
	}
	return list.Items[0].Metadata.Name, nil
}
