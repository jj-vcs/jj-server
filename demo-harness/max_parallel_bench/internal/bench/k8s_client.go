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

package bench

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

	// k8sRESTMaxAttempts bounds retries of throttled (HTTP 429) or, for idempotent methods,
	// transiently failing (HTTP 5xx) Kubernetes REST calls.
	k8sRESTMaxAttempts   = 8
	k8sRESTBackoffBase   = 200 * time.Millisecond
	k8sRESTBackoffCap    = 5 * time.Second
	k8sRESTRetryAfterCap = 10 * time.Second
)

// k8sRESTSleep is overridable in tests.
var k8sRESTSleep = func(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// K8sAPIError represents a non-2xx response from the Kubernetes REST API.
type K8sAPIError struct {
	StatusCode int
	Method     string
	Path       string
	Body       string
}

func (e *K8sAPIError) Error() string {
	return fmt.Sprintf("k8s API %s %s returned HTTP %d: %s", e.Method, e.Path, e.StatusCode, strings.TrimSpace(e.Body))
}

// IsNotFound reports whether err represents a Kubernetes 404 NotFound error.
func IsNotFound(err error) bool {
	var apiErr *K8sAPIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode == http.StatusNotFound
	}
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "notfound")
}

// IsAlreadyExists reports whether err represents a Kubernetes 409 AlreadyExists error.
func IsAlreadyExists(err error) bool {
	var apiErr *K8sAPIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode == http.StatusConflict
	}
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "alreadyexists")
}

// K8sPodSummary holds the essential Pod status fields returned by GetPod/ListPods.
type K8sPodSummary struct {
	Name             string `json:"name"`
	Namespace        string `json:"namespace"`
	Phase            string `json:"phase"`
	PodIP            string `json:"pod_ip"`
	NodeName         string `json:"node_name"`
	Unschedulable    bool   `json:"unschedulable"`
	UnschedulableMsg string `json:"unschedulable_msg,omitempty"`
	ExitCode         int    `json:"exit_code"`
	Terminated       bool   `json:"terminated"`
	TerminatedReason string `json:"terminated_reason,omitempty"`
	WaitingReason    string `json:"waiting_reason,omitempty"`
	WaitingMessage   string `json:"waiting_message,omitempty"`
}

// K8sClientConfig configures Kubernetes API access (in-cluster REST preferred, kubectl fallback out-of-cluster).
type K8sClientConfig struct {
	BaseURL     string
	BearerToken string
	TokenFile   string
	CAFile      string
	HTTPClient  *http.Client
	KubectlBin  string
	KubeContext string
	PreferREST  bool
}

// K8sClient talks to the Kubernetes API via pure stdlib HTTP in-cluster (or when
// BaseURL is provided) and falls back to kubectl out-of-cluster.
type K8sClient struct {
	baseURL     string
	tokenFile   string
	staticToken string
	httpClient  *http.Client
	kubectlBin  string
	kubeContext string

	tokMu     sync.Mutex
	cachedTok string
	tokReadAt time.Time
}

// NewK8sClient constructs a Kubernetes API client. When running inside a K8s Pod
// (KUBERNETES_SERVICE_HOST + projected SA token), it automatically uses direct
// in-cluster HTTPS REST with zero kubectl subprocesses.
func NewK8sClient(cfg K8sClientConfig) (*K8sClient, error) {
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		cfg.KubectlBin = "kubectl"
	}
	c := &K8sClient{
		baseURL:     strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		tokenFile:   strings.TrimSpace(cfg.TokenFile),
		staticToken: strings.TrimSpace(cfg.BearerToken),
		httpClient:  cfg.HTTPClient,
		kubectlBin:  cfg.KubectlBin,
		kubeContext: strings.TrimSpace(cfg.KubeContext),
	}

	if c.baseURL == "" {
		host := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST"))
		port := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_PORT"))
		if host != "" && port != "" {
			if c.tokenFile == "" {
				c.tokenFile = inClusterTokenPath
			}
			if _, err := os.Stat(c.tokenFile); err == nil {
				c.baseURL = "https://" + net.JoinHostPort(host, port)
				if cfg.CAFile == "" {
					cfg.CAFile = inClusterCAPath
				}
			}
		}
	}

	if c.baseURL != "" && c.httpClient == nil {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.CAFile != "" {
			pemBytes, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("reading k8s CA file %q: %w", cfg.CAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("k8s CA file %q contains no valid PEM certificates", cfg.CAFile)
			}
			tlsCfg.RootCAs = pool
		}
		c.httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy:                 nil,
				TLSClientConfig:       tlsCfg,
				MaxIdleConns:          512,
				MaxIdleConnsPerHost:   256,
				IdleConnTimeout:       90 * time.Second,
				ForceAttemptHTTP2:     true,
				ResponseHeaderTimeout: 60 * time.Second,
			},
		}
	}
	if cfg.PreferREST && c.baseURL == "" {
		return nil, errors.New("in-cluster REST mode requested but KUBERNETES_SERVICE_HOST / BaseURL is unavailable")
	}
	return c, nil
}

// UsingREST reports whether this client uses direct Kubernetes REST HTTP (zero kubectl).
func (c *K8sClient) UsingREST() bool {
	return c != nil && c.baseURL != "" && c.httpClient != nil
}

func (c *K8sClient) bearerToken() (string, error) {
	if c.staticToken != "" {
		return c.staticToken, nil
	}
	if c.tokenFile == "" {
		return "", nil
	}
	c.tokMu.Lock()
	defer c.tokMu.Unlock()
	if c.cachedTok != "" && time.Since(c.tokReadAt) < 30*time.Second {
		return c.cachedTok, nil
	}
	raw, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("reading k8s token file %q: %w", c.tokenFile, err)
	}
	c.cachedTok = strings.TrimSpace(string(raw))
	c.tokReadAt = time.Now()
	return c.cachedTok, nil
}

// doREST issues a Kubernetes REST call. HTTP 429 responses (API Priority and Fairness
// rejections, which kube-apiserver guarantees were not processed) are retried for every method;
// HTTP 5xx responses are retried only for idempotent methods. Retries honor Retry-After.
func (c *K8sClient) doREST(ctx context.Context, method, path string, body any) ([]byte, error) {
	var rawBody []byte
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshaling %s %s body: %w", method, path, err)
		}
		rawBody = raw
	}
	for attempt := 0; ; attempt++ {
		respBytes, retryAfter, err := c.doRESTOnce(ctx, method, path, rawBody)
		if err == nil {
			return respBytes, nil
		}
		var apiErr *K8sAPIError
		if attempt+1 >= k8sRESTMaxAttempts || !errors.As(err, &apiErr) || !isRetryableK8sStatus(method, apiErr.StatusCode) {
			return nil, err
		}
		if sleepErr := k8sRESTSleep(ctx, k8sRetryDelay(attempt, retryAfter)); sleepErr != nil {
			return nil, err
		}
	}
}

func isRetryableK8sStatus(method string, status int) bool {
	if status == http.StatusTooManyRequests {
		return true
	}
	if status >= 500 && status <= 599 {
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodDelete:
			return true
		}
	}
	return false
}

// k8sRetryDelay returns equal-jitter exponential backoff, raised to any server Retry-After.
func k8sRetryDelay(attempt int, retryAfter time.Duration) time.Duration {
	shift := attempt
	if shift > 16 {
		shift = 16
	}
	d := k8sRESTBackoffBase << uint(shift)
	if d > k8sRESTBackoffCap || d <= 0 {
		d = k8sRESTBackoffCap
	}
	half := d / 2
	d = half + time.Duration(rand.Int63n(int64(half)+1))
	if retryAfter > d {
		return retryAfter
	}
	return d
}

func parseK8sRetryAfter(h http.Header) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(h.Get("Retry-After")))
	if err != nil || secs <= 0 {
		return 0
	}
	d := time.Duration(secs) * time.Second
	if d > k8sRESTRetryAfterCap {
		d = k8sRESTRetryAfterCap
	}
	return d
}

func (c *K8sClient) doRESTOnce(ctx context.Context, method, path string, rawBody []byte) ([]byte, time.Duration, error) {
	var bodyReader io.Reader
	if rawBody != nil {
		bodyReader = bytes.NewReader(rawBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/json")
	if rawBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if tok, err := c.bearerToken(); err != nil {
		return nil, 0, err
	} else if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("k8s API %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, 0, fmt.Errorf("reading k8s API %s %s response: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, parseK8sRetryAfter(resp.Header), &K8sAPIError{
			StatusCode: resp.StatusCode,
			Method:     method,
			Path:       path,
			Body:       string(respBytes),
		}
	}
	return respBytes, 0, nil
}

func (c *K8sClient) kubectlArgs(extra ...string) []string {
	var args []string
	if c.kubeContext != "" {
		args = append(args, "--context="+c.kubeContext)
	}
	return append(args, extra...)
}

func (c *K8sClient) runKubectl(ctx context.Context, stdin []byte, extra ...string) (string, error) {
	cmd := exec.CommandContext(ctx, c.kubectlBin, c.kubectlArgs(extra...)...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("kubectl %s: %v: %s", strings.Join(extra, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// CheckNamespace verifies that namespace exists and is accessible.
func (c *K8sClient) CheckNamespace(ctx context.Context, namespace string) error {
	if c.UsingREST() {
		_, err := c.doREST(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(namespace), nil)
		return err
	}
	_, err := c.runKubectl(ctx, nil, "get", "namespace", namespace, "-o", "name")
	return err
}

// CreatePod creates a Kubernetes Pod from a manifest map.
func (c *K8sClient) CreatePod(ctx context.Context, namespace string, podObj map[string]any) error {
	if c.UsingREST() {
		_, err := c.doREST(ctx, http.MethodPost, "/api/v1/namespaces/"+url.PathEscape(namespace)+"/pods", podObj)
		return err
	}
	raw, err := json.Marshal(podObj)
	if err != nil {
		return err
	}
	_, err = c.runKubectl(ctx, raw, "create", "-f", "-")
	return err
}

// GetPod returns parsed status for a single Pod.
func (c *K8sClient) GetPod(ctx context.Context, namespace, name string) (K8sPodSummary, error) {
	var raw []byte
	var err error
	if c.UsingREST() {
		raw, err = c.doREST(ctx, http.MethodGet, fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(namespace), url.PathEscape(name)), nil)
	} else {
		var out string
		out, err = c.runKubectl(ctx, nil, "-n", namespace, "get", "pod", name, "-o", "json")
		raw = []byte(out)
	}
	if err != nil {
		return K8sPodSummary{}, err
	}
	return parsePodSummary(raw)
}

// ListPods lists Pods matching optional labelSelector and fieldSelector.
func (c *K8sClient) ListPods(ctx context.Context, namespace, labelSelector, fieldSelector string) ([]K8sPodSummary, error) {
	var raw []byte
	var err error
	if c.UsingREST() {
		q := url.Values{}
		if labelSelector != "" {
			q.Set("labelSelector", labelSelector)
		}
		if fieldSelector != "" {
			q.Set("fieldSelector", fieldSelector)
		}
		path := fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(namespace))
		if enc := q.Encode(); enc != "" {
			path += "?" + enc
		}
		raw, err = c.doREST(ctx, http.MethodGet, path, nil)
	} else {
		args := []string{"-n", namespace, "get", "pods", "-o", "json"}
		if labelSelector != "" {
			args = append(args, "-l", labelSelector)
		}
		if fieldSelector != "" {
			args = append(args, "--field-selector="+fieldSelector)
		}
		var out string
		out, err = c.runKubectl(ctx, nil, args...)
		raw = []byte(out)
	}
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decoding pod list: %w", err)
	}
	out := make([]K8sPodSummary, 0, len(list.Items))
	for _, item := range list.Items {
		s, pErr := parsePodSummary(item)
		if pErr == nil && s.Name != "" {
			out = append(out, s)
		}
	}
	return out, nil
}

// PodLogs fetches logs from container in pod.
func (c *K8sClient) PodLogs(ctx context.Context, namespace, name, container string) (string, error) {
	if c.UsingREST() {
		path := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/log", url.PathEscape(namespace), url.PathEscape(name))
		if container != "" {
			path += "?container=" + url.QueryEscape(container)
		}
		raw, err := c.doREST(ctx, http.MethodGet, path, nil)
		return string(raw), err
	}
	args := []string{"-n", namespace, "logs", name}
	if container != "" {
		args = append(args, "-c", container)
	}
	return c.runKubectl(ctx, nil, args...)
}

// DeletePod deletes a Pod, ignoring NotFound.
func (c *K8sClient) DeletePod(ctx context.Context, namespace, name string) error {
	if c.UsingREST() {
		_, err := c.doREST(ctx, http.MethodDelete, fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", url.PathEscape(namespace), url.PathEscape(name)), nil)
		if IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err := c.runKubectl(ctx, nil, "-n", namespace, "delete", "pod", name, "--ignore-not-found", "--wait=false")
	return err
}

// ApplyNetworkPolicy creates or replaces a networking.k8s.io/v1 NetworkPolicy.
func (c *K8sClient) ApplyNetworkPolicy(ctx context.Context, namespace, name string, obj map[string]any) error {
	if c.UsingREST() {
		createPath := fmt.Sprintf("/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies", url.PathEscape(namespace))
		_, err := c.doREST(ctx, http.MethodPost, createPath, obj)
		if err == nil {
			return nil
		}
		if IsAlreadyExists(err) {
			putPath := createPath + "/" + url.PathEscape(name)
			_, putErr := c.doREST(ctx, http.MethodPut, putPath, obj)
			return putErr
		}
		return err
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	_, err = c.runKubectl(ctx, raw, "apply", "-f", "-")
	return err
}

// GetNetworkPolicy verifies a NetworkPolicy exists in namespace.
func (c *K8sClient) GetNetworkPolicy(ctx context.Context, namespace, name string) error {
	if c.UsingREST() {
		_, err := c.doREST(ctx, http.MethodGet, fmt.Sprintf("/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies/%s", url.PathEscape(namespace), url.PathEscape(name)), nil)
		return err
	}
	_, err := c.runKubectl(ctx, nil, "-n", namespace, "get", "networkpolicy", name, "-o", "name")
	return err
}

// DeleteNetworkPolicy deletes a NetworkPolicy, ignoring NotFound.
func (c *K8sClient) DeleteNetworkPolicy(ctx context.Context, namespace, name string) error {
	if c.UsingREST() {
		_, err := c.doREST(ctx, http.MethodDelete, fmt.Sprintf("/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies/%s", url.PathEscape(namespace), url.PathEscape(name)), nil)
		if IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err := c.runKubectl(ctx, nil, "-n", namespace, "delete", "networkpolicy", name, "--ignore-not-found", "--wait=false")
	return err
}

// CreateServiceAccountToken mints a bound ServiceAccount JWT via TokenRequest API (or kubectl create token).
func (c *K8sClient) CreateServiceAccountToken(ctx context.Context, namespace, sa, audience string, expirationSeconds int64) (string, error) {
	if expirationSeconds <= 0 {
		expirationSeconds = 3600
	}
	if c.UsingREST() {
		payload := map[string]any{
			"apiVersion": "authentication.k8s.io/v1",
			"kind":       "TokenRequest",
			"spec": map[string]any{
				"audiences":         []string{audience},
				"expirationSeconds": expirationSeconds,
			},
		}
		path := fmt.Sprintf("/api/v1/namespaces/%s/serviceaccounts/%s/token", url.PathEscape(namespace), url.PathEscape(sa))
		raw, err := c.doREST(ctx, http.MethodPost, path, payload)
		if err != nil {
			return "", fmt.Errorf("TokenRequest %s/%s: %w", namespace, sa, err)
		}
		var resp struct {
			Status struct {
				Token string `json:"token"`
			} `json:"status"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", fmt.Errorf("decoding TokenRequest response: %w", err)
		}
		tok := strings.TrimSpace(resp.Status.Token)
		if tok == "" {
			return "", fmt.Errorf("empty token returned for %s/%s", namespace, sa)
		}
		return tok, nil
	}
	out, err := c.runKubectl(ctx, nil, "-n", namespace, "create", "token", sa,
		"--audience="+audience, fmt.Sprintf("--duration=%ds", expirationSeconds))
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(out)
	if tok == "" {
		return "", fmt.Errorf("empty token returned for %s/%s", namespace, sa)
	}
	return tok, nil
}

// GetClusterTrustBundlesRaw returns the raw ClusterTrustBundleList JSON matching labelSelector.
func (c *K8sClient) GetClusterTrustBundlesRaw(ctx context.Context, labelSelector string) ([]byte, error) {
	if c.UsingREST() {
		q := ""
		if labelSelector != "" {
			q = "?labelSelector=" + url.QueryEscape(labelSelector)
		}
		versions := []string{"v1", "v1beta1", "v1alpha1"}
		var lastErr error
		for _, ver := range versions {
			raw, err := c.doREST(ctx, http.MethodGet, "/apis/certificates.k8s.io/"+ver+"/clustertrustbundles"+q, nil)
			if err == nil {
				return raw, nil
			}
			lastErr = err
			if !IsNotFound(err) {
				return nil, err
			}
		}
		return nil, lastErr
	}
	out, err := c.runKubectl(ctx, nil, "get", "clustertrustbundles", "-l", labelSelector, "-o", "json")
	return []byte(out), err
}

// CreatePodCertificateRequest creates a PodCertificateRequest and returns (name, apiVersion, err).
func (c *K8sClient) CreatePodCertificateRequest(ctx context.Context, namespace string, csrDER []byte, requester, signerName, serviceAccount string) (string, string, error) {
	versions := []string{"v1", "v1beta1"}
	var lastErr error
	for _, ver := range versions {
		apiVersion := "certificates.k8s.io/" + ver
		doc := podCertificateRequestDoc(apiVersion, namespace, requester, signerName, serviceAccount, csrDER)
		if c.UsingREST() {
			path := fmt.Sprintf("/apis/certificates.k8s.io/%s/namespaces/%s/podcertificaterequests", ver, url.PathEscape(namespace))
			raw, err := c.doREST(ctx, http.MethodPost, path, doc)
			if err == nil {
				var created struct {
					Metadata struct {
						Name string `json:"name"`
					} `json:"metadata"`
				}
				if uErr := json.Unmarshal(raw, &created); uErr != nil {
					return "", "", uErr
				}
				return strings.TrimSpace(created.Metadata.Name), ver, nil
			}
			lastErr = err
			if IsNotFound(err) {
				continue
			}
			return "", "", err
		}
		rawDoc, err := json.Marshal(doc)
		if err != nil {
			return "", "", err
		}
		out, err := c.runKubectl(ctx, rawDoc, "create", "-f", "-", "-o", "jsonpath={.metadata.name}")
		if err == nil {
			return strings.TrimSpace(out), ver, nil
		}
		lastErr = err
		if strings.Contains(err.Error(), "no matches for kind") {
			continue
		}
		return "", "", err
	}
	return "", "", lastErr
}

// GetPodCertificateRequestRaw retrieves the raw PodCertificateRequest JSON.
func (c *K8sClient) GetPodCertificateRequestRaw(ctx context.Context, ver, namespace, name string) ([]byte, error) {
	if c.UsingREST() {
		path := fmt.Sprintf("/apis/certificates.k8s.io/%s/namespaces/%s/podcertificaterequests/%s", ver, url.PathEscape(namespace), url.PathEscape(name))
		return c.doREST(ctx, http.MethodGet, path, nil)
	}
	out, err := c.runKubectl(ctx, nil, "-n", namespace, "get", "podcertificaterequests", name, "-o", "json")
	return []byte(out), err
}

// DeletePodCertificateRequest deletes a PodCertificateRequest, ignoring NotFound.
func (c *K8sClient) DeletePodCertificateRequest(ctx context.Context, ver, namespace, name string) error {
	if c.UsingREST() {
		path := fmt.Sprintf("/apis/certificates.k8s.io/%s/namespaces/%s/podcertificaterequests/%s", ver, url.PathEscape(namespace), url.PathEscape(name))
		_, err := c.doREST(ctx, http.MethodDelete, path, nil)
		if IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err := c.runKubectl(ctx, nil, "-n", namespace, "delete", "podcertificaterequests", name, "--ignore-not-found", "--wait=false")
	return err
}

// ListEventsText returns a textual summary of Kubernetes Events in namespace for audit checks.
func (c *K8sClient) ListEventsText(ctx context.Context, namespace string) (string, error) {
	if c.UsingREST() {
		raw, err := c.doREST(ctx, http.MethodGet, fmt.Sprintf("/api/v1/namespaces/%s/events", url.PathEscape(namespace)), nil)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}
	return c.runKubectl(ctx, nil, "-n", namespace, "get", "events", "--no-headers")
}

// VerifyBazelDisabled asserts that 0 bazel-build pods are active.
// Returns (verified, activeBazelBuildPods, detail, err).
func (c *K8sClient) VerifyBazelDisabled(ctx context.Context, systemNS, buildNS string) (bool, int, string, error) {
	active := 0
	var offending []string

	if strings.TrimSpace(systemNS) != "" {
		pods, err := c.ListPods(ctx, systemNS, "app=bazel-build", "")
		if err != nil {
			return false, 0, "", fmt.Errorf("checking bazel-build pods in %s: %w", systemNS, err)
		}
		for _, p := range pods {
			if p.Phase != "Succeeded" && p.Phase != "Failed" {
				active++
				offending = append(offending, systemNS+"/"+p.Name)
			}
		}
	}

	if strings.TrimSpace(buildNS) != "" {
		pods, err := c.ListPods(ctx, buildNS, "", "")
		if err != nil && !IsNotFound(err) {
			return false, active, "", fmt.Errorf("checking bazel-build pods in %s: %w", buildNS, err)
		}
		for _, p := range pods {
			if p.Phase == "Succeeded" || p.Phase == "Failed" {
				continue
			}
			lower := strings.ToLower(p.Name)
			if strings.Contains(lower, "bazel-build") || strings.Contains(lower, "builder") {
				active++
				offending = append(offending, buildNS+"/"+p.Name)
			}
		}
	}

	if active > 0 {
		return false, active, fmt.Sprintf("bazel.enabled=false violated: %d active bazel-build pod(s): %s", active, strings.Join(offending, ", ")), nil
	}
	return true, 0, fmt.Sprintf("verified 0 bazel-build pods across %s and %s", systemNS, buildNS), nil
}

// VerifyZeroAteSystemEvents confirms no ate-system references appear in Track 1 namespace events.
func (c *K8sClient) VerifyZeroAteSystemEvents(ctx context.Context, namespaces ...string) (bool, string) {
	checked := 0
	seen := make(map[string]bool)
	for _, ns := range namespaces {
		ns = strings.TrimSpace(ns)
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		txt, err := c.ListEventsText(ctx, ns)
		if err != nil {
			return false, fmt.Sprintf("listing events in %s: %v", ns, err)
		}
		checked++
		if strings.Contains(strings.ToLower(txt), "ate-system") || strings.Contains(strings.ToLower(txt), "atenet-") {
			return false, fmt.Sprintf("found ate-system/atenet reference in %s events", ns)
		}
	}
	if checked == 0 {
		return false, "no namespaces checked"
	}
	return true, fmt.Sprintf("0 ate-system references across %d namespace event stream(s)", checked)
}

func parsePodSummary(raw []byte) (K8sPodSummary, error) {
	var pod struct {
		Metadata struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"metadata"`
		Spec struct {
			NodeName string `json:"nodeName"`
		} `json:"spec"`
		Status struct {
			Phase      string `json:"phase"`
			PodIP      string `json:"podIP"`
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
			ContainerStatuses []struct {
				Name  string `json:"name"`
				State struct {
					Waiting *struct {
						Reason  string `json:"reason"`
						Message string `json:"message"`
					} `json:"waiting"`
					Terminated *struct {
						ExitCode int    `json:"exitCode"`
						Reason   string `json:"reason"`
					} `json:"terminated"`
				} `json:"state"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	if err := json.Unmarshal(raw, &pod); err != nil {
		return K8sPodSummary{}, err
	}
	out := K8sPodSummary{
		Name:      pod.Metadata.Name,
		Namespace: pod.Metadata.Namespace,
		Phase:     pod.Status.Phase,
		PodIP:     pod.Status.PodIP,
		NodeName:  pod.Spec.NodeName,
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == "PodScheduled" && cond.Status == "False" && cond.Reason == "Unschedulable" {
			out.Unschedulable = true
			out.UnschedulableMsg = cond.Message
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated != nil {
			out.Terminated = true
			out.ExitCode = cs.State.Terminated.ExitCode
			out.TerminatedReason = cs.State.Terminated.Reason
		}
		if cs.State.Waiting != nil {
			out.WaitingReason = cs.State.Waiting.Reason
			out.WaitingMessage = cs.State.Waiting.Message
		}
	}
	return out, nil
}
