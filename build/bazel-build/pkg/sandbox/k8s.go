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

package sandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultK8sAPIServer is the in-cluster Kubernetes Service URL.
	DefaultK8sAPIServer = "https://kubernetes.default.svc"
	// DefaultK8sCAFile is the standard in-cluster Kubernetes CA bundle path.
	DefaultK8sCAFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	// DefaultK8sTokenFile is the standard in-cluster Kubernetes ServiceAccount token path.
	DefaultK8sTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"

	// DefaultSandboxCRDGroup is the kubernetes-sigs/agent-sandbox core API group.
	DefaultSandboxCRDGroup = "agents.x-k8s.io"
	// DefaultSandboxClaimCRDGroup is the kubernetes-sigs/agent-sandbox extensions API group.
	DefaultSandboxClaimCRDGroup = "extensions.agents.x-k8s.io"
	// DefaultSandboxCRDVersion is the default agent-sandbox CRD API version.
	DefaultSandboxCRDVersion = "v1alpha1"
	// DefaultSandboxCRDPlural is the default plural resource for Sandbox.
	DefaultSandboxCRDPlural = "sandboxes"
	// DefaultSandboxClaimCRDPlural is the default plural resource for SandboxClaim.
	DefaultSandboxClaimCRDPlural = "sandboxclaims"

	// DefaultBuilderServiceAccount is the ServiceAccount assigned to k8s builder Pods.
	DefaultBuilderServiceAccount = "jj-server-builder"
	// DefaultTokenAudience is the projected ServiceAccount token audience mounted in builders.
	DefaultTokenAudience = "jj-server"
	// DefaultBuilderPort is the buildd HTTP port exposed by builder Pods.
	DefaultBuilderPort = 8080

	sandboxNameLabel          = "jj-server/sandbox"
	workloadLabel             = "jj-server/workload"
	workloadBuilders          = "builders"
	managedByLabel            = "app.kubernetes.io/managed-by"
	managedByBazelBuild       = "bazel-build"
	templateNameLabel         = "jj-server/template"
	sourceTagLabel            = "jj-server/source-tag"
	projectedTokenPath        = "/var/run/secrets/jjserver"
	projectedBuildTokenPath   = "/var/run/secrets/jjserver-build"
	DefaultBuildTokenAudience = "jj-server-build"
	nodeLocalDNSCIDR          = "169.254.20.10/32"
)

// EgressTarget describes one allowed namespace + TCP port egress destination
// rendered into a standard networking.k8s.io/v1 NetworkPolicy.
type EgressTarget struct {
	Namespace string
	Port      int32
}

// DefaultBuilderEgressTargets returns the canonical builder egress targets matching
// jj-server and bazel-build services without any Substrate-specific EgressPolicy rules.
func DefaultBuilderEgressTargets() []EgressTarget {
	return []EgressTarget{
		{Namespace: "jj-server-system", Port: 50051},
		{Namespace: "jj-server-build", Port: 8980},
		{Namespace: "jj-server-build", Port: 8986},
		{Namespace: "jj-server-build", Port: 8082},
	}
}

// K8sConfig configures K8sBackend against the real Kubernetes API server.
type K8sConfig struct {
	APIServer          string
	Namespace          string
	CAFile             string
	TokenFile          string
	BuilderImage       string
	BuilderPort        int
	ServiceAccount     string
	TokenAudience      string
	RuntimeClassName   string
	NodeSelector       map[string]string
	JJServerURL        string
	DisableRBE         bool
	UseAgentSandboxCRD bool
	UseSandboxClaim    bool
	CRDGroup           string
	CRDVersion         string
	CRDPlural          string
	TemplateName       string
	EgressTargets      []EgressTarget
	ReadyTimeout       time.Duration
	PollInterval       time.Duration
	HTTPClient         *http.Client
	StrictStartup      bool
}

type pendingSandbox struct {
	namespace string
	template  string
	submitted bool
	endpoint  string
}

// K8sBackend implements Backend over the native Kubernetes REST API using pure
// standard-library HTTPS (`core/v1` Pods or optional `kubernetes-sigs/agent-sandbox`
// `Sandbox`/`SandboxClaim` CRDs) plus standard `networking.k8s.io/v1` `NetworkPolicy`.
// Snapshot operations (`SuspendActor`, `CreateTag`, `DeleteTag`, and cloning from
// `sourceTag`) explicitly return ErrUnsupported because Pod Snapshots are unavailable.
type K8sBackend struct {
	cfg        K8sConfig
	apiBase    string
	httpClient *http.Client

	mu        sync.RWMutex
	sandboxes map[string]*pendingSandbox
}

var (
	_ Backend          = (*K8sBackend)(nil)
	_ EndpointResolver = (*K8sBackend)(nil)
)

// ResolveInClusterAPIServer returns explicit apiServer or derives https://host:port
// from KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT.
func ResolveInClusterAPIServer(explicit string) string {
	if trimmed := strings.TrimRight(strings.TrimSpace(explicit), "/"); trimmed != "" {
		return trimmed
	}
	host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
	if host == "" {
		return ""
	}
	port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
	if port == "" {
		port = "443"
	}
	return "https://" + net.JoinHostPort(host, port)
}

// ParseNodeSelector parses a comma-separated "k=v,k2=v2" selector string.
func ParseNodeSelector(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, entry := range strings.Split(trimmed, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("sandbox: invalid K8S_SANDBOX_NODE_SELECTOR entry %q (want key=value)", entry)
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// NewK8sBackend initializes a Kubernetes sandbox backend and validates TLS CA
// and optional startup token configuration upfront.
func NewK8sBackend(cfg K8sConfig) (*K8sBackend, error) {
	apiBase := ResolveInClusterAPIServer(cfg.APIServer)
	if apiBase == "" {
		return nil, errors.New("sandbox/k8s: Kubernetes API server URL is required (set K8S_API_SERVER or KUBERNETES_SERVICE_HOST)")
	}
	if u, err := url.Parse(apiBase); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("sandbox/k8s: invalid API server URL %q", apiBase)
	}
	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	cfg.CAFile = strings.TrimSpace(cfg.CAFile)
	cfg.TokenFile = strings.TrimSpace(cfg.TokenFile)
	cfg.BuilderImage = strings.TrimSpace(cfg.BuilderImage)
	cfg.ServiceAccount = strings.TrimSpace(cfg.ServiceAccount)
	cfg.TokenAudience = strings.TrimSpace(cfg.TokenAudience)
	cfg.RuntimeClassName = strings.TrimSpace(cfg.RuntimeClassName)
	cfg.JJServerURL = strings.TrimSpace(cfg.JJServerURL)
	cfg.TemplateName = strings.TrimSpace(cfg.TemplateName)
	cfg.CRDGroup = strings.TrimSpace(cfg.CRDGroup)
	cfg.CRDVersion = strings.TrimSpace(cfg.CRDVersion)
	cfg.CRDPlural = strings.TrimSpace(cfg.CRDPlural)

	if cfg.BuilderPort <= 0 {
		cfg.BuilderPort = DefaultBuilderPort
	}
	if cfg.ServiceAccount == "" {
		cfg.ServiceAccount = DefaultBuilderServiceAccount
	}
	if cfg.TokenAudience == "" {
		cfg.TokenAudience = DefaultTokenAudience
	}
	if cfg.ReadyTimeout <= 0 {
		cfg.ReadyTimeout = 2 * time.Minute
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.UseSandboxClaim {
		cfg.UseAgentSandboxCRD = true
	}
	if cfg.CRDGroup == "" {
		if cfg.UseSandboxClaim {
			cfg.CRDGroup = DefaultSandboxClaimCRDGroup
		} else {
			cfg.CRDGroup = DefaultSandboxCRDGroup
		}
	}
	if cfg.CRDVersion == "" {
		cfg.CRDVersion = DefaultSandboxCRDVersion
	}
	if cfg.CRDPlural == "" {
		if cfg.UseSandboxClaim {
			cfg.CRDPlural = DefaultSandboxClaimCRDPlural
		} else {
			cfg.CRDPlural = DefaultSandboxCRDPlural
		}
	}
	if len(cfg.EgressTargets) == 0 {
		cfg.EgressTargets = DefaultBuilderEgressTargets()
	} else {
		cfg.EgressTargets = slices.Clone(cfg.EgressTargets)
	}
	if cfg.JJServerURL != "" {
		if u, err := url.Parse(cfg.JJServerURL); err == nil {
			if targetNS := namespaceFromClusterHost(u.Hostname()); targetNS != "" {
				var port int32 = 50051
				if ps := u.Port(); ps != "" {
					if p, pErr := strconv.Atoi(ps); pErr == nil && p > 0 && p <= 65535 {
						port = int32(p)
					}
				}
				t := EgressTarget{Namespace: targetNS, Port: port}
				if !slices.Contains(cfg.EgressTargets, t) {
					cfg.EgressTargets = append(cfg.EgressTargets, t)
				}
			}
		}
	}
	if cfg.NodeSelector != nil {
		cfg.NodeSelector = maps.Clone(cfg.NodeSelector)
	}
	if cfg.StrictStartup && !cfg.UseSandboxClaim && cfg.BuilderImage == "" {
		return nil, errors.New("sandbox/k8s: K8S_SANDBOX_BUILDER_IMAGE (or BUILDER_IMAGE) is required when ORCHESTRATOR_BACKEND=k8s")
	}

	client := cfg.HTTPClient
	if client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if cfg.CAFile != "" {
			pemBytes, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("sandbox/k8s: read CA bundle %q: %w", cfg.CAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("sandbox/k8s: no valid PEM certificates in %q", cfg.CAFile)
			}
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
		} else if strings.HasPrefix(strings.ToLower(apiBase), "https://") {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		client = &http.Client{Transport: tr, Timeout: 30 * time.Second}
	}
	if cfg.StrictStartup && cfg.TokenFile != "" {
		raw, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("sandbox/k8s: read ServiceAccount token %q: %w", cfg.TokenFile, err)
		}
		if strings.TrimSpace(string(raw)) == "" {
			return nil, fmt.Errorf("sandbox/k8s: ServiceAccount token file %q is empty", cfg.TokenFile)
		}
	}

	return &K8sBackend{
		cfg:        cfg,
		apiBase:    apiBase,
		httpClient: client,
		sandboxes:  make(map[string]*pendingSandbox),
	}, nil
}

func (k *K8sBackend) namespaceFor(ref Ref) string {
	if k.cfg.Namespace != "" {
		return k.cfg.Namespace
	}
	if ns := strings.TrimSpace(ref.Atespace); ns != "" {
		return ns
	}
	return "jj-server-build"
}

func (k *K8sBackend) sandboxKey(ns, name string) string {
	return ns + "/" + name
}

func (k *K8sBackend) resourceCollectionPath(ns string) string {
	if k.cfg.UseAgentSandboxCRD {
		return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s",
			url.PathEscape(k.cfg.CRDGroup),
			url.PathEscape(k.cfg.CRDVersion),
			url.PathEscape(ns),
			url.PathEscape(k.cfg.CRDPlural),
		)
	}
	return fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(ns))
}

func (k *K8sBackend) resourceItemPath(ns, name string) string {
	return k.resourceCollectionPath(ns) + "/" + url.PathEscape(name)
}

func networkPolicyName(sandboxName string) string {
	name := sandboxName + "-egress"
	if len(name) > 63 {
		name = strings.TrimRight(sandboxName[:56], "-") + "-egress"
	}
	return name
}

// ValidateDNS1123Label checks that name is a valid Kubernetes DNS-1123 resource label.
func ValidateDNS1123Label(name string) error {
	if len(name) == 0 || len(name) > 63 {
		return fmt.Errorf("sandbox/k8s: invalid resource name %q (length must be 1..63)", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(name)-1 {
			if !isAlnum {
				return fmt.Errorf("sandbox/k8s: resource name %q must start and end with lowercase alphanumeric", name)
			}
		} else if !isAlnum && c != '-' {
			return fmt.Errorf("sandbox/k8s: resource name %q contains invalid character %q", name, c)
		}
	}
	return nil
}

// CreateActor validates and stages a builder sandbox spec. The Pod (or agent-sandbox
// CRD) is materialized in ResumeActor so CreateEgressPolicy installs the Kubernetes
// NetworkPolicy before any container starts executing.
func (k *K8sBackend) CreateActor(ctx context.Context, actor, template Ref, sourceTag *Ref) error {
	if err := actor.Validate(); err != nil {
		return err
	}
	if err := ValidateDNS1123Label(actor.Name); err != nil {
		return err
	}
	if sourceTag != nil && strings.TrimSpace(sourceTag.Name) != "" {
		return fmt.Errorf("%w: k8s sandbox backend cannot clone warm tag %s without Kubernetes Pod Snapshot support", ErrUnsupported, sourceTag.String())
	}
	if !k.cfg.UseSandboxClaim && k.cfg.BuilderImage == "" {
		return errors.New("sandbox/k8s: BuilderImage is required to create builder Pod/Sandbox")
	}

	ns := k.namespaceFor(actor)
	if err := ValidateDNS1123Label(ns); err != nil {
		return fmt.Errorf("namespace: %w", err)
	}
	tplName := k.cfg.TemplateName
	if tplName == "" {
		tplName = strings.TrimSpace(template.Name)
	}
	if k.cfg.UseSandboxClaim && tplName == "" {
		return errors.New("sandbox/k8s: template name is required when K8S_SANDBOX_USE_SANDBOX_CLAIM=true")
	}

	// Verify the object does not already exist in the live cluster.
	statusCode, body, err := k.doJSON(ctx, http.MethodGet, k.resourceItemPath(ns, actor.Name), nil)
	if err != nil {
		return err
	}
	switch statusCode {
	case http.StatusOK:
		return fmt.Errorf("%w: %s/%s already exists", ErrAlreadyExists, ns, actor.Name)
	case http.StatusNotFound:
	default:
		return mapK8sHTTPError("get sandbox", statusCode, body)
	}

	key := k.sandboxKey(ns, actor.Name)
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, exists := k.sandboxes[key]; exists {
		return fmt.Errorf("%w: %s already staged", ErrAlreadyExists, key)
	}
	k.sandboxes[key] = &pendingSandbox{
		namespace: ns,
		template:  tplName,
	}
	return nil
}

// CreateEgressPolicy creates (or updates) a standard networking.k8s.io/v1 NetworkPolicy
// locking egress of `actor` strictly to DNS and explicitly permitted cluster targets.
func (k *K8sBackend) CreateEgressPolicy(ctx context.Context, actor Ref, policyJSON []byte) error {
	if err := actor.Validate(); err != nil {
		return err
	}
	if err := ValidateDNS1123Label(actor.Name); err != nil {
		return err
	}
	ns := k.namespaceFor(actor)
	np, err := BuildNetworkPolicy(ns, actor.Name, policyJSON, k.cfg.EgressTargets)
	if err != nil {
		return err
	}
	if k.cfg.DisableRBE {
		if spec, ok := np["spec"].(map[string]any); ok {
			if egress, ok := spec["egress"].([]map[string]any); ok {
				spec["egress"] = append(egress, map[string]any{
					"to": []map[string]any{
						{
							"ipBlock": map[string]any{
								"cidr": "0.0.0.0/0",
								"except": []string{
									"10.0.0.0/8",
									"172.16.0.0/12",
									"192.168.0.0/16",
									"169.254.0.0/16",
								},
							},
						},
					},
					"ports": []map[string]any{
						{"protocol": "TCP", "port": 443},
					},
				})
			}
		}
	}

	collection := fmt.Sprintf("/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies", url.PathEscape(ns))
	statusCode, body, err := k.doJSON(ctx, http.MethodPost, collection, np)
	if err != nil {
		return err
	}
	if statusCode == http.StatusCreated || statusCode == http.StatusOK {
		return nil
	}
	if statusCode == http.StatusConflict {
		itemPath := collection + "/" + url.PathEscape(networkPolicyName(actor.Name))
		getCode, getBody, getErr := k.doJSON(ctx, http.MethodGet, itemPath, nil)
		if getErr != nil {
			return getErr
		}
		if getCode != http.StatusOK {
			return mapK8sHTTPError("get existing NetworkPolicy", getCode, getBody)
		}
		var existing struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(getBody, &existing); err == nil && existing.Metadata.ResourceVersion != "" {
			if meta, ok := np["metadata"].(map[string]any); ok {
				meta["resourceVersion"] = existing.Metadata.ResourceVersion
			}
		}
		putCode, putBody, putErr := k.doJSON(ctx, http.MethodPut, itemPath, np)
		if putErr != nil {
			return putErr
		}
		if putCode == http.StatusOK || putCode == http.StatusCreated {
			return nil
		}
		return mapK8sHTTPError("update NetworkPolicy", putCode, putBody)
	}
	return mapK8sHTTPError("create NetworkPolicy", statusCode, body)
}

// ResumeActor submits the Pod (or agent-sandbox CRD) if not yet created and waits
// until the builder reports Ready with a live reachable endpoint.
func (k *K8sBackend) ResumeActor(ctx context.Context, actor Ref) (ResumeInfo, error) {
	if err := actor.Validate(); err != nil {
		return ResumeInfo{}, err
	}
	ns := k.namespaceFor(actor)
	key := k.sandboxKey(ns, actor.Name)

	k.mu.RLock()
	st, ok := k.sandboxes[key]
	var tplName string
	var submitted bool
	if ok {
		tplName = st.template
		submitted = st.submitted
	}
	k.mu.RUnlock()

	if !ok {
		// Allow resuming an already-created object directly if it exists in Kubernetes.
		code, body, err := k.doJSON(ctx, http.MethodGet, k.resourceItemPath(ns, actor.Name), nil)
		if err != nil {
			return ResumeInfo{}, err
		}
		if code == http.StatusNotFound {
			return ResumeInfo{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		if code != http.StatusOK {
			return ResumeInfo{}, mapK8sHTTPError("get sandbox", code, body)
		}
		submitted = true
	}

	resumed := false
	if !submitted {
		manifest := k.BuildWorkloadManifest(ns, actor.Name, tplName)
		code, body, err := k.doJSON(ctx, http.MethodPost, k.resourceCollectionPath(ns), manifest)
		if err != nil {
			return ResumeInfo{}, err
		}
		switch code {
		case http.StatusCreated, http.StatusOK:
			resumed = true
		case http.StatusConflict:
			resumed = false
		default:
			return ResumeInfo{}, mapK8sHTTPError("create sandbox workload", code, body)
		}
		k.mu.Lock()
		if cur, exists := k.sandboxes[key]; exists {
			cur.submitted = true
		} else {
			k.sandboxes[key] = &pendingSandbox{namespace: ns, template: tplName, submitted: true}
		}
		k.mu.Unlock()
	}

	waitCtx, cancel := context.WithTimeout(ctx, k.cfg.ReadyTimeout)
	defer cancel()
	endpoint, err := k.waitForEndpoint(waitCtx, ns, actor.Name)
	if err != nil {
		return ResumeInfo{}, err
	}

	k.mu.Lock()
	if cur, exists := k.sandboxes[key]; exists {
		cur.endpoint = endpoint
	} else {
		k.sandboxes[key] = &pendingSandbox{namespace: ns, template: tplName, submitted: true, endpoint: endpoint}
	}
	k.mu.Unlock()

	return ResumeInfo{Resumed: resumed, Fidelity: "COLD", Endpoint: endpoint}, nil
}

// SandboxEndpoint resolves the live HTTP base URL (e.g. "http://10.0.0.12:8080")
// for a running builder Pod or agent-sandbox workload.
func (k *K8sBackend) SandboxEndpoint(ctx context.Context, actor Ref) (string, error) {
	if err := actor.Validate(); err != nil {
		return "", err
	}
	ns := k.namespaceFor(actor)
	key := k.sandboxKey(ns, actor.Name)
	k.mu.RLock()
	if cur, ok := k.sandboxes[key]; ok && cur.endpoint != "" {
		ep := cur.endpoint
		k.mu.RUnlock()
		return ep, nil
	}
	k.mu.RUnlock()

	ep, ready, terminalErr, err := k.probeEndpointOnce(ctx, ns, actor.Name)
	if err != nil {
		return "", err
	}
	if terminalErr != nil {
		return "", terminalErr
	}
	if !ready || ep == "" {
		return "", fmt.Errorf("sandbox/k8s: builder %s is not ready with an endpoint", key)
	}
	k.mu.Lock()
	if cur, ok := k.sandboxes[key]; ok {
		cur.endpoint = ep
	}
	k.mu.Unlock()
	return ep, nil
}

func (k *K8sBackend) waitForEndpoint(ctx context.Context, ns, name string) (string, error) {
	for {
		ep, ready, terminalErr, err := k.probeEndpointOnce(ctx, ns, name)
		if err != nil {
			return "", err
		}
		if terminalErr != nil {
			return "", terminalErr
		}
		if ready && ep != "" {
			return ep, nil
		}
		timer := time.NewTimer(k.cfg.PollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", fmt.Errorf("sandbox/k8s: timed out waiting for %s/%s readiness: %w", ns, name, ctx.Err())
		case <-timer.C:
		}
	}
}

func (k *K8sBackend) probeEndpointOnce(ctx context.Context, ns, name string) (endpoint string, ready bool, terminalErr error, reqErr error) {
	if k.cfg.UseAgentSandboxCRD {
		code, body, err := k.doJSON(ctx, http.MethodGet, k.resourceItemPath(ns, name), nil)
		if err != nil {
			return "", false, nil, err
		}
		if code == http.StatusNotFound {
			return "", false, fmt.Errorf("%w: %s/%s", ErrNotFound, ns, name), nil
		}
		if code != http.StatusOK {
			return "", false, nil, mapK8sHTTPError("get agent-sandbox resource", code, body)
		}
		var cr struct {
			Status struct {
				ServiceFQDN string `json:"serviceFQDN"`
				Sandbox     struct {
					Name string `json:"Name"`
					Alt  string `json:"name"`
				} `json:"sandbox"`
				Conditions []struct {
					Type    string `json:"type"`
					Status  string `json:"status"`
					Message string `json:"message"`
				} `json:"conditions"`
			} `json:"status"`
		}
		if err := json.Unmarshal(body, &cr); err != nil {
			return "", false, nil, fmt.Errorf("sandbox/k8s: decode CRD status: %w", err)
		}
		isReady := false
		for _, cond := range cr.Status.Conditions {
			if cond.Type == "Ready" && strings.EqualFold(cond.Status, "True") {
				isReady = true
				break
			}
		}
		if fqdn := strings.TrimSpace(cr.Status.ServiceFQDN); fqdn != "" && isReady {
			return fmt.Sprintf("http://%s", net.JoinHostPort(fqdn, fmt.Sprintf("%d", k.cfg.BuilderPort))), true, nil, nil
		}
		// Fall back to looking up the backing Pod by name or sandbox label.
		podName := strings.TrimSpace(cr.Status.Sandbox.Name)
		if podName == "" {
			podName = strings.TrimSpace(cr.Status.Sandbox.Alt)
		}
		if podName == "" {
			podName = name
		}
		ep, podReady, podTerm, podErr := k.probePodEndpoint(ctx, ns, podName)
		if podErr == nil && podTerm == nil && podReady && ep != "" {
			return ep, true, nil, nil
		}
		return "", false, nil, nil
	}
	return k.probePodEndpoint(ctx, ns, name)
}

func (k *K8sBackend) probePodEndpoint(ctx context.Context, ns, podName string) (string, bool, error, error) {
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(ns), url.PathEscape(podName))
	code, body, err := k.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return "", false, nil, err
	}
	if code == http.StatusNotFound {
		return "", false, fmt.Errorf("%w: pod %s/%s", ErrNotFound, ns, podName), nil
	}
	if code != http.StatusOK {
		return "", false, nil, mapK8sHTTPError("get pod", code, body)
	}
	var pod struct {
		Status struct {
			Phase      string `json:"phase"`
			PodIP      string `json:"podIP"`
			Reason     string `json:"reason"`
			Message    string `json:"message"`
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
		} `json:"status"`
	}
	if err := json.Unmarshal(body, &pod); err != nil {
		return "", false, nil, fmt.Errorf("sandbox/k8s: decode pod status: %w", err)
	}
	switch pod.Status.Phase {
	case "Failed", "Succeeded":
		return "", false, fmt.Errorf("sandbox/k8s: builder pod %s/%s exited early in phase %s (%s: %s)",
			ns, podName, pod.Status.Phase, pod.Status.Reason, pod.Status.Message), nil
	case "Pending":
		for _, c := range pod.Status.Conditions {
			if c.Type == "PodScheduled" && c.Status == "False" && c.Reason == "Unschedulable" {
				return "", false, fmt.Errorf("%w: pod %s/%s unschedulable: %s", ErrNoCapacity, ns, podName, c.Message), nil
			}
		}
		return "", false, nil, nil
	case "Running":
		ip := strings.TrimSpace(pod.Status.PodIP)
		if ip == "" {
			return "", false, nil, nil
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == "Ready" && strings.EqualFold(c.Status, "True") {
				return fmt.Sprintf("http://%s", net.JoinHostPort(ip, fmt.Sprintf("%d", k.cfg.BuilderPort))), true, nil, nil
			}
		}
		return "", false, nil, nil
	default:
		return "", false, nil, nil
	}
}

// SuspendActor returns ErrUnsupported because Kubernetes Pod Snapshots are unavailable.
func (k *K8sBackend) SuspendActor(_ context.Context, actor Ref, _ bool) error {
	return fmt.Errorf("%w: SuspendActor(%s) requires Kubernetes Pod Snapshot support, which is unavailable in k8s mode", ErrUnsupported, actor.String())
}

// DeleteActor deletes the builder Pod (or agent-sandbox CRD) and its per-sandbox
// NetworkPolicy. Returns ErrNotFound when the sandbox does not exist.
func (k *K8sBackend) DeleteActor(ctx context.Context, actor Ref) error {
	if err := actor.Validate(); err != nil {
		return err
	}
	ns := k.namespaceFor(actor)
	key := k.sandboxKey(ns, actor.Name)

	k.mu.Lock()
	staged, wasStaged := k.sandboxes[key]
	delete(k.sandboxes, key)
	k.mu.Unlock()

	// Always clean up per-sandbox NetworkPolicy first (ignore 404).
	npPath := fmt.Sprintf("/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies/%s",
		url.PathEscape(ns), url.PathEscape(networkPolicyName(actor.Name)))
	npCode, npBody, npErr := k.doJSON(ctx, http.MethodDelete, npPath, nil)
	if npErr != nil {
		return npErr
	}
	if npCode != http.StatusOK && npCode != http.StatusAccepted && npCode != http.StatusNotFound {
		return mapK8sHTTPError("delete NetworkPolicy", npCode, npBody)
	}

	code, body, err := k.doJSON(ctx, http.MethodDelete, k.resourceItemPath(ns, actor.Name), nil)
	if err != nil {
		return err
	}
	switch code {
	case http.StatusOK, http.StatusAccepted:
		return nil
	case http.StatusNotFound:
		if wasStaged && !staged.submitted {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrNotFound, key)
	default:
		return mapK8sHTTPError("delete sandbox", code, body)
	}
}

// CreateTag returns ErrUnsupported because Kubernetes Pod Snapshots are unavailable.
func (k *K8sBackend) CreateTag(_ context.Context, tag, sourceActor Ref) error {
	return fmt.Errorf("%w: CreateTag(%s from %s) requires Kubernetes Pod Snapshot support, which is unavailable in k8s mode", ErrUnsupported, tag.String(), sourceActor.String())
}

// TagExists reports false in k8s mode because warm snapshot tags are unavailable.
func (k *K8sBackend) TagExists(_ context.Context, tag Ref) (bool, error) {
	if err := tag.Validate(); err != nil {
		return false, err
	}
	return false, nil
}

// DeleteTag returns ErrUnsupported because Kubernetes Pod Snapshots are unavailable.
func (k *K8sBackend) DeleteTag(_ context.Context, tag Ref) error {
	return fmt.Errorf("%w: DeleteTag(%s) requires Kubernetes Pod Snapshot support, which is unavailable in k8s mode", ErrUnsupported, tag.String())
}

// ActorsBySourceTag queries live bazel-build-managed Pods/CRDs in the namespace and
// counts any bearing a `jj-server/source-tag` label.
func (k *K8sBackend) ActorsBySourceTag(ctx context.Context, atespace string) (map[string]int, error) {
	ns := k.namespaceFor(Ref{Atespace: atespace, Name: "list"})
	q := url.Values{}
	q.Set("labelSelector", fmt.Sprintf("%s=%s", managedByLabel, managedByBazelBuild))
	code, body, err := k.doJSON(ctx, http.MethodGet, k.resourceCollectionPath(ns)+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, mapK8sHTTPError("list sandboxes", code, body)
	}
	var list struct {
		Items []struct {
			Metadata struct {
				DeletionTimestamp string            `json:"deletionTimestamp"`
				Labels            map[string]string `json:"labels"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("sandbox/k8s: decode sandbox list: %w", err)
	}
	out := make(map[string]int)
	for _, item := range list.Items {
		if item.Metadata.DeletionTimestamp != "" {
			continue
		}
		if t := strings.TrimSpace(item.Metadata.Labels[sourceTagLabel]); t != "" {
			out[t]++
		}
	}
	return out, nil
}

// BuildWorkloadManifest constructs the Kubernetes API object submitted for a builder
// (`core/v1` Pod, `agents.x-k8s.io/v1alpha1` Sandbox, or `SandboxClaim`).
func (k *K8sBackend) BuildWorkloadManifest(ns, name, templateName string) map[string]any {
	labels := map[string]string{
		managedByLabel:   managedByBazelBuild,
		sandboxNameLabel: name,
		workloadLabel:    workloadBuilders,
	}
	if templateName != "" {
		labels[templateNameLabel] = templateName
	}

	if k.cfg.UseAgentSandboxCRD && k.cfg.UseSandboxClaim {
		return map[string]any{
			"apiVersion": k.cfg.CRDGroup + "/" + k.cfg.CRDVersion,
			"kind":       "SandboxClaim",
			"metadata": map[string]any{
				"name":      name,
				"namespace": ns,
				"labels":    labels,
			},
			"spec": map[string]any{
				"sandboxTemplateRef": map[string]any{
					"name": templateName,
				},
			},
		}
	}

	podSpec := map[string]any{
		"serviceAccountName":           k.cfg.ServiceAccount,
		"automountServiceAccountToken": false,
		"enableServiceLinks":           false,
		"restartPolicy":                "Never",
		"securityContext": map[string]any{
			"seccompProfile": map[string]any{"type": "RuntimeDefault"},
		},
		"containers": []map[string]any{
			{
				"name":  "buildd",
				"image": k.cfg.BuilderImage,
				"ports": []map[string]any{
					{"name": "http", "containerPort": k.cfg.BuilderPort, "protocol": "TCP"},
				},
				"env": func() []map[string]any {
					env := []map[string]any{
						{"name": "JJ_SERVER_TOKEN_FILE", "value": projectedTokenPath + "/token"},
						{"name": "ORCHESTRATOR_BACKEND", "value": string(BackendK8s)},
					}
					if k.cfg.JJServerURL != "" {
						env = append(env, map[string]any{"name": "JJ_SERVER_URL", "value": k.cfg.JJServerURL})
					}
					if k.cfg.DisableRBE {
						env = append(env, map[string]any{"name": "BUILDD_DISABLE_RBE", "value": "true"})
					} else {
						env = append(env, map[string]any{"name": "BUILDD_RBE_TOKEN_FILE", "value": projectedBuildTokenPath + "/token"})
					}
					return env
				}(),
				"readinessProbe": map[string]any{
					"httpGet":             map[string]any{"path": "/ready", "port": k.cfg.BuilderPort},
					"initialDelaySeconds": 1,
					"periodSeconds":       2,
				},
				"securityContext": map[string]any{
					"allowPrivilegeEscalation": false,
					"capabilities":             map[string]any{"drop": []string{"ALL"}},
				},
				"volumeMounts": func() []map[string]any {
					mounts := []map[string]any{
						{"name": "jjserver-token", "mountPath": projectedTokenPath, "readOnly": true},
						{"name": "workspace", "mountPath": "/workspace"},
					}
					if !k.cfg.DisableRBE {
						mounts = append(mounts, map[string]any{
							"name":      "jjserver-build-token",
							"mountPath": projectedBuildTokenPath,
							"readOnly":  true,
						})
					}
					return mounts
				}(),
			},
		},
		"volumes": func() []map[string]any {
			vols := []map[string]any{
				{
					"name": "jjserver-token",
					"projected": map[string]any{
						"defaultMode": 0o400,
						"sources": []map[string]any{
							{
								"serviceAccountToken": map[string]any{
									"audience":          k.cfg.TokenAudience,
									"expirationSeconds": 3600,
									"path":              "token",
								},
							},
						},
					},
				},
				{
					"name":     "workspace",
					"emptyDir": map[string]any{},
				},
			}
			if !k.cfg.DisableRBE {
				vols = append(vols, map[string]any{
					"name": "jjserver-build-token",
					"projected": map[string]any{
						"defaultMode": 0o400,
						"sources": []map[string]any{
							{
								"serviceAccountToken": map[string]any{
									"audience":          DefaultBuildTokenAudience,
									"expirationSeconds": 3600,
									"path":              "token",
								},
							},
						},
					},
				})
			}
			return vols
		}(),
	}
	if k.cfg.RuntimeClassName != "" {
		podSpec["runtimeClassName"] = k.cfg.RuntimeClassName
	}
	if len(k.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = maps.Clone(k.cfg.NodeSelector)
	}

	if k.cfg.UseAgentSandboxCRD {
		return map[string]any{
			"apiVersion": k.cfg.CRDGroup + "/" + k.cfg.CRDVersion,
			"kind":       "Sandbox",
			"metadata": map[string]any{
				"name":      name,
				"namespace": ns,
				"labels":    labels,
			},
			"spec": map[string]any{
				"replicas": 1,
				"podTemplate": map[string]any{
					"metadata": map[string]any{"labels": maps.Clone(labels)},
					"spec":     podSpec,
				},
			},
		}
	}

	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"labels":    labels,
		},
		"spec": podSpec,
	}
}

// ParseEgressTargetsFromPolicyJSON translates optional JSON rules (`rules[].http.{hostnames,ports.numbers}`)
// into deduplicated Kubernetes namespace + TCP port targets. Returns defaults when policyJSON is empty.
func ParseEgressTargetsFromPolicyJSON(policyJSON []byte, defaults []EgressTarget) ([]EgressTarget, error) {
	trimmed := bytes.TrimSpace(policyJSON)
	if len(trimmed) == 0 {
		return slices.Clone(defaults), nil
	}
	var doc struct {
		Rules []struct {
			HTTP *struct {
				Hostnames []string `json:"hostnames"`
				Ports     *struct {
					Numbers []int32 `json:"numbers"`
				} `json:"ports"`
			} `json:"http"`
		} `json:"rules"`
	}
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return nil, fmt.Errorf("sandbox/k8s: parse egress policy JSON: %w", err)
	}
	seen := make(map[EgressTarget]struct{})
	var targets []EgressTarget
	for _, r := range doc.Rules {
		if r.HTTP == nil || r.HTTP.Ports == nil {
			continue
		}
		for _, host := range r.HTTP.Hostnames {
			ns := namespaceFromClusterHost(host)
			if ns == "" {
				continue
			}
			for _, port := range r.HTTP.Ports.Numbers {
				if port <= 0 || port > 65535 {
					continue
				}
				t := EgressTarget{Namespace: ns, Port: port}
				if _, dup := seen[t]; !dup {
					seen[t] = struct{}{}
					targets = append(targets, t)
				}
			}
		}
	}
	if len(targets) == 0 && len(doc.Rules) == 0 {
		return nil, nil
	}
	slices.SortFunc(targets, func(a, b EgressTarget) int {
		if a.Namespace != b.Namespace {
			return strings.Compare(a.Namespace, b.Namespace)
		}
		return int(a.Port - b.Port)
	})
	return targets, nil
}

func namespaceFromClusterHost(host string) string {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	h = strings.TrimSuffix(h, ".cluster.local")
	if !strings.HasSuffix(h, ".svc") {
		return ""
	}
	base := strings.TrimSuffix(h, ".svc")
	parts := strings.Split(base, ".")
	if len(parts) < 2 {
		return ""
	}
	ns := parts[len(parts)-1]
	// Never emit egress rules targeting Substrate namespaces in k8s mode.
	if ns == "ate-system" {
		return ""
	}
	return ns
}

// BuildNetworkPolicy produces a standard networking.k8s.io/v1 NetworkPolicy
// permitting only cluster DNS and the resolved namespace+port TCP destinations.
func BuildNetworkPolicy(namespace, sandboxName string, policyJSON []byte, defaults []EgressTarget) (map[string]any, error) {
	targets, err := ParseEgressTargetsFromPolicyJSON(policyJSON, defaults)
	if err != nil {
		return nil, err
	}
	portsByNS := make(map[string][]int32)
	for _, t := range targets {
		ns := strings.TrimSpace(t.Namespace)
		if ns == "" || ns == "ate-system" || t.Port <= 0 {
			continue
		}
		if !slices.Contains(portsByNS[ns], t.Port) {
			portsByNS[ns] = append(portsByNS[ns], t.Port)
		}
	}

	egress := []map[string]any{
		{
			"to": []map[string]any{
				{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]string{
							"kubernetes.io/metadata.name": "kube-system",
						},
					},
				},
				{
					"ipBlock": map[string]any{
						"cidr": nodeLocalDNSCIDR,
					},
				},
			},
			"ports": []map[string]any{
				{"protocol": "UDP", "port": 53},
				{"protocol": "TCP", "port": 53},
			},
		},
	}

	namespaces := slices.Sorted(maps.Keys(portsByNS))
	for _, targetNS := range namespaces {
		ports := portsByNS[targetNS]
		slices.Sort(ports)
		portEntries := make([]map[string]any, 0, len(ports))
		for _, p := range ports {
			portEntries = append(portEntries, map[string]any{"protocol": "TCP", "port": p})
		}
		egress = append(egress, map[string]any{
			"to": []map[string]any{
				{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]string{
							"kubernetes.io/metadata.name": targetNS,
						},
					},
				},
			},
			"ports": portEntries,
		})
	}

	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      networkPolicyName(sandboxName),
			"namespace": namespace,
			"labels": map[string]string{
				managedByLabel:   managedByBazelBuild,
				sandboxNameLabel: sandboxName,
				workloadLabel:    workloadBuilders,
			},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{
				"matchLabels": map[string]string{
					sandboxNameLabel: sandboxName,
				},
			},
			"policyTypes": []string{"Egress"},
			"egress":      egress,
		},
	}, nil
}

func (k *K8sBackend) doJSON(ctx context.Context, method, reqPath string, payload any) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("sandbox/k8s: marshal %s %s: %w", method, reqPath, err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, k.apiBase+reqPath, bodyReader)
	if err != nil {
		return 0, nil, fmt.Errorf("sandbox/k8s: build request %s %s: %w", method, reqPath, err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if k.cfg.TokenFile != "" {
		rawTok, err := os.ReadFile(k.cfg.TokenFile)
		if err != nil {
			return 0, nil, fmt.Errorf("sandbox/k8s: read ServiceAccount token %q: %w", k.cfg.TokenFile, err)
		}
		tok := strings.TrimSpace(string(rawTok))
		if tok == "" {
			return 0, nil, fmt.Errorf("sandbox/k8s: ServiceAccount token file %q is empty", k.cfg.TokenFile)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := k.httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("sandbox/k8s: %s %s: %w", method, reqPath, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("sandbox/k8s: read %s %s response: %w", method, reqPath, err)
	}
	return resp.StatusCode, respBody, nil
}

// RunLiveSmokeCheck verifies K8sBackend against a live Kubernetes cluster:
// confirms CreateTag and SuspendActor return explicit ErrUnsupported without Pod Snapshots,
// stages and creates a real standard NetworkPolicy and Pod (or agent-sandbox CRD), and
// tears both down via DeleteActor. Intended only for live GKE verification (gated by caller).
func (k *K8sBackend) RunLiveSmokeCheck(ctx context.Context, name string) error {
	if err := ValidateDNS1123Label(name); err != nil {
		return err
	}
	ns := k.namespaceFor(Ref{})
	actor := Ref{Atespace: ns, Name: name}
	tmpl := Ref{Atespace: ns, Name: k.cfg.TemplateName}
	tag := Ref{Atespace: ns, Name: "bazel-warm-000000000000"}

	if err := k.SuspendActor(ctx, actor, true); !errors.Is(err, ErrUnsupported) {
		return fmt.Errorf("sandbox/k8s live check: expected ErrUnsupported from SuspendActor, got %v", err)
	}
	if err := k.CreateTag(ctx, tag, actor); !errors.Is(err, ErrUnsupported) {
		return fmt.Errorf("sandbox/k8s live check: expected ErrUnsupported from CreateTag, got %v", err)
	}
	if err := k.CreateActor(ctx, actor, tmpl, &tag); !errors.Is(err, ErrUnsupported) {
		return fmt.Errorf("sandbox/k8s live check: expected ErrUnsupported from CreateActor with sourceTag, got %v", err)
	}
	if err := k.CreateActor(ctx, actor, tmpl, nil); err != nil {
		return fmt.Errorf("sandbox/k8s live check: CreateActor: %w", err)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = k.DeleteActor(cleanCtx, actor)
	}()
	if err := k.CreateEgressPolicy(ctx, actor, nil); err != nil {
		return fmt.Errorf("sandbox/k8s live check: CreateEgressPolicy (NetworkPolicy): %w", err)
	}
	if _, err := k.ResumeActor(ctx, actor); err != nil {
		return fmt.Errorf("sandbox/k8s live check: ResumeActor: %w", err)
	}
	if err := k.DeleteActor(ctx, actor); err != nil {
		return fmt.Errorf("sandbox/k8s live check: DeleteActor: %w", err)
	}
	return nil
}

func mapK8sHTTPError(op string, code int, body []byte) error {
	var st struct {
		Message string `json:"message"`
		Reason  string `json:"reason"`
	}
	msg := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &st) == nil && st.Message != "" {
		msg = st.Message
	}
	switch code {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s: %s", ErrNotFound, op, msg)
	case http.StatusConflict:
		return fmt.Errorf("%w: %s: %s", ErrAlreadyExists, op, msg)
	case http.StatusTooManyRequests:
		return fmt.Errorf("%w: %s: %s", ErrNoCapacity, op, msg)
	default:
		return fmt.Errorf("sandbox/k8s: %s returned HTTP %d: %s", op, code, msg)
	}
}
