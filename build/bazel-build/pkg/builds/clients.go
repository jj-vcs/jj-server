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

package builds

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
	buildd "jjserver.io/jjserver/build/buildd/pkg/server"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// Buildd calls `bazel-buildd` inside a builder sandbox.
type Buildd interface {
	Warm(ctx context.Context, actor sandbox.Ref, req buildd.WarmRequest) (buildd.WarmResponse, error)
	Build(ctx context.Context, actor sandbox.Ref, req buildd.BuildRequest) (buildd.BuildResponse, error)
}

// K8sPodBuildd contacts `bazel-buildd` directly over in-cluster HTTP using the
// Pod IP or Service FQDN returned by a sandbox.EndpointResolver (no atenet-router).
type K8sPodBuildd struct {
	Resolver   sandbox.EndpointResolver
	Client     *http.Client
	Retries    int
	RetryDelay time.Duration
}

// NewK8sPodBuildd creates a direct Kubernetes Pod Buildd client.
func NewK8sPodBuildd(resolver sandbox.EndpointResolver) (*K8sPodBuildd, error) {
	if resolver == nil {
		return nil, errors.New("k8s pod buildd: EndpointResolver is required")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	return &K8sPodBuildd{
		Resolver:   resolver,
		Client:     &http.Client{Transport: tr},
		Retries:    10,
		RetryDelay: 500 * time.Millisecond,
	}, nil
}

// Warm implements Buildd.
func (k *K8sPodBuildd) Warm(ctx context.Context, actor sandbox.Ref, req buildd.WarmRequest) (buildd.WarmResponse, error) {
	var out buildd.WarmResponse
	err := k.post(ctx, actor, "/warm", req, &out)
	return out, err
}

// Build implements Buildd.
func (k *K8sPodBuildd) Build(ctx context.Context, actor sandbox.Ref, req buildd.BuildRequest) (buildd.BuildResponse, error) {
	var out buildd.BuildResponse
	err := k.post(ctx, actor, "/build", req, &out)
	return out, err
}

func (k *K8sPodBuildd) post(ctx context.Context, actor sandbox.Ref, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	baseURL, err := k.Resolver.SandboxEndpoint(ctx, actor)
	if err != nil {
		return fmt.Errorf("resolve sandbox %s endpoint: %w", actor.String(), err)
	}
	targetURL := strings.TrimRight(baseURL, "/") + path

	var lastErr error
	for attempt := 0; attempt <= k.Retries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(k.RetryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(ctx.Err(), lastErr)
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if commitTok := CommitTokenFromContext(ctx); commitTok != "" {
			req.Header.Set(CommitTokenHeader, commitTok)
		}
		resp, err := k.Client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			lastErr = err
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		switch {
		case resp.StatusCode == http.StatusOK:
			return json.Unmarshal(data, out)
		case resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout:
			lastErr = &BuilddError{Status: resp.StatusCode, Message: strings.TrimSpace(string(data))}
			continue
		default:
			var e struct {
				Error string `json:"error"`
			}
			msg := strings.TrimSpace(string(data))
			if json.Unmarshal(data, &e) == nil && e.Error != "" {
				msg = e.Error
			}
			return &BuilddError{Status: resp.StatusCode, Message: msg}
		}
	}
	return fmt.Errorf("buildd %s direct pod %s: %w", path, actor.String(), lastErr)
}

// RouterBuildd reaches buildd through atenet-router, which resumes the actor
// if needed and tunnels to its port 8080. The header `ate-target-actor:
// <atespace>/<name>` selects the actor; Host stays the application authority.
type RouterBuildd struct {
	// BaseURL is the router URL, for example `https://atenet-router.ate-system.svc`.
	BaseURL string
	// Host is sent as the HTTP Host header (application authority).
	Host string
	// Token, when set, is sent as the bearer token.
	Token *auth.FileTokenCredentials
	// Client is the HTTP client (with the router CA).
	Client *http.Client
	// Retries is how many times a 502/503/504 or connection error is retried
	// while the actor finishes its wakeup probe.
	Retries int
	// RetryDelay is the delay between retries.
	RetryDelay time.Duration
	// targetPort, when > 0, tunnels HTTP through atenet-router's CONNECT port.
	targetPort int
	tlsMu      sync.RWMutex
}

// NewRouterBuildd returns a RouterBuildd that trusts caFile (if set).
func NewRouterBuildd(baseURL, host, caFile, tokenFile string) (*RouterBuildd, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 128
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("router CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("router CA: no certificates in %s", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	r := &RouterBuildd{BaseURL: strings.TrimRight(baseURL, "/"), Host: host, Client: &http.Client{Transport: tr}, Retries: 10, RetryDelay: 500 * time.Millisecond}
	if tokenFile != "" {
		r.Token = &auth.FileTokenCredentials{Path: tokenFile, RequireTLS: true}
	}
	return r, nil
}

// SetClientCertBundle configures mTLS using a combined PEM cert+key file
// (such as a Kubernetes PodCertificate credential-bundle.pem), reloading it
// on each TLS handshake so kubelet rotations take effect without a restart.
func (r *RouterBuildd) SetClientCertBundle(bundleFile string) error {
	if _, err := tls.LoadX509KeyPair(bundleFile, bundleFile); err != nil {
		return fmt.Errorf("router client cert %s: %w", bundleFile, err)
	}
	tr, ok := r.Client.Transport.(*http.Transport)
	if !ok {
		return errors.New("router transport is not *http.Transport")
	}
	r.tlsMu.Lock()
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	tr.TLSClientConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		cert, err := tls.LoadX509KeyPair(bundleFile, bundleFile)
		if err != nil {
			return nil, err
		}
		return &cert, nil
	}
	r.tlsMu.Unlock()
	return nil
}

type actorCtxKey struct{}

// CommitTokenHeader carries the single-commit read-only bearer token (`jjscs1.*`)
// minted by bazel-build so buildd can authenticate read-only Checkout/ReadTree/ReadBlob
// calls to jj-server strictly scoped to the target (project_id, commit_id).
const CommitTokenHeader = "X-JJ-Server-Commit-Token"

type commitTokenCtxKey struct{}

// WithCommitToken attaches a commit-scoped read-only bearer token to ctx.
func WithCommitToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, commitTokenCtxKey{}, token)
}

// CommitTokenFromContext retrieves any commit-scoped read-only token attached to ctx.
func CommitTokenFromContext(ctx context.Context) string {
	tok, _ := ctx.Value(commitTokenCtxKey{}).(string)
	return tok
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// SetTargetPort switches RouterBuildd to tunnel HTTP requests through
// atenet-router's TLS HTTP CONNECT endpoint to a non-80 actor port (e.g. 8080).
func (r *RouterBuildd) SetTargetPort(port int) error {
	if port <= 0 {
		return fmt.Errorf("router target port must be positive, got %d", port)
	}
	u, err := url.Parse(r.BaseURL)
	if err != nil {
		return fmt.Errorf("parse router url %q: %w", r.BaseURL, err)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("router url %q has no host", r.BaseURL)
	}
	dialPort := u.Port()
	if dialPort == "" {
		dialPort = "8444"
	}
	dialAddr := net.JoinHostPort(host, dialPort)

	tr, ok := r.Client.Transport.(*http.Transport)
	if !ok {
		return errors.New("router transport is not *http.Transport")
	}
	// Clear ProxyFromEnvironment so HTTP_PROXY never diverts tunneled http:// actor requests.
	tr.Proxy = nil

	authorityHost := r.Host
	if authorityHost == "" {
		authorityHost = "bazel-buildd"
	}
	authority := fmt.Sprintf("%s:%d", authorityHost, port)

	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		actor, _ := ctx.Value(actorCtxKey{}).(sandbox.Ref)
		r.tlsMu.RLock()
		var connectTLS *tls.Config
		if tr.TLSClientConfig != nil {
			connectTLS = tr.TLSClientConfig.Clone()
		} else {
			connectTLS = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		r.tlsMu.RUnlock()
		if connectTLS.ServerName == "" {
			connectTLS.ServerName = host
		}
		connectTLS.NextProtos = []string{"http/1.1"}

		dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		conn, err := (&tls.Dialer{Config: connectTLS}).DialContext(dialCtx, "tcp", dialAddr)
		if err != nil {
			return nil, err
		}
		if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
			conn.Close()
			return nil, err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\n", authority)
		fmt.Fprintf(&b, "Host: %s\r\n", authority)
		if actor.Name != "" {
			fmt.Fprintf(&b, "ate-target-actor: %s\r\n", actor.String())
		}
		if r.Token != nil {
			tok, err := r.Token.Token()
			if err != nil {
				conn.Close()
				return nil, err
			}
			fmt.Fprintf(&b, "Proxy-Authorization: Bearer %s\r\n", tok)
		}
		b.WriteString("\r\n")
		if _, err := io.WriteString(conn, b.String()); err != nil {
			conn.Close()
			return nil, err
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			conn.Close()
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			conn.Close()
			return nil, &BuilddError{Status: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
		}
		resp.Body.Close()
		if err := conn.SetDeadline(time.Time{}); err != nil {
			conn.Close()
			return nil, err
		}
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	r.targetPort = port
	return nil
}

// Warm implements Buildd.
func (r *RouterBuildd) Warm(ctx context.Context, actor sandbox.Ref, req buildd.WarmRequest) (buildd.WarmResponse, error) {
	var out buildd.WarmResponse
	err := r.post(ctx, actor, "/warm", req, &out)
	return out, err
}

// Build implements Buildd.
func (r *RouterBuildd) Build(ctx context.Context, actor sandbox.Ref, req buildd.BuildRequest) (buildd.BuildResponse, error) {
	var out buildd.BuildResponse
	err := r.post(ctx, actor, "/build", req, &out)
	return out, err
}

// BuilddError is a non-2xx answer from buildd itself.
type BuilddError struct {
	Status  int
	Message string
}

func (e *BuilddError) Error() string { return fmt.Sprintf("buildd HTTP %d: %s", e.Status, e.Message) }

func (r *RouterBuildd) post(ctx context.Context, actor sandbox.Ref, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt <= r.Retries; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(r.RetryDelay):
			case <-ctx.Done():
				return errors.Join(ctx.Err(), lastErr)
			}
		}
		reqCtx := ctx
		reqURL := r.BaseURL + path
		if r.targetPort > 0 {
			if actor.Name == "" || actor.Atespace == "" {
				return fmt.Errorf("buildd %s via CONNECT requires non-empty actor ref, got %q", path, actor.String())
			}
			reqCtx = context.WithValue(ctx, actorCtxKey{}, actor)
			// Key keep-alive connection pool per actor while keeping r.Host on the wire.
			reqURL = fmt.Sprintf("http://%s.%s:%d%s", actor.Name, actor.Atespace, r.targetPort, path)
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, reqURL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("ate-target-actor", actor.String())
		if commitTok := CommitTokenFromContext(ctx); commitTok != "" {
			req.Header.Set(CommitTokenHeader, commitTok)
		}
		if r.Host != "" {
			req.Host = r.Host
		}
		if r.Token != nil && r.targetPort == 0 {
			tok, err := r.Token.Token()
			if err != nil {
				return err
			}
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := r.Client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			var be *BuilddError
			if errors.As(err, &be) && be.Status != http.StatusBadGateway && be.Status != http.StatusServiceUnavailable && be.Status != http.StatusGatewayTimeout {
				return be
			}
			lastErr = err
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		switch {
		case resp.StatusCode == http.StatusOK:
			return json.Unmarshal(data, out)
		case resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout:
			lastErr = &BuilddError{Status: resp.StatusCode, Message: strings.TrimSpace(string(data))}
			continue
		default:
			var e struct {
				Error string `json:"error"`
			}
			msg := strings.TrimSpace(string(data))
			if json.Unmarshal(data, &e) == nil && e.Error != "" {
				msg = e.Error
			}
			return &BuilddError{Status: resp.StatusCode, Message: msg}
		}
	}
	return fmt.Errorf("buildd %s via router: %w", path, lastErr)
}

// Mirrorer calls `jj-server` Admin.MirrorTree.
type Mirrorer interface {
	MirrorTree(ctx context.Context, projectID, commitID string) (*jjserverv1.MirrorTreeResponse, error)
}

// AdminMirrorer adapts jjserverv1.AdminClient to Mirrorer.
type AdminMirrorer struct{ Client jjserverv1.AdminClient }

// MirrorTree implements Mirrorer.
func (a AdminMirrorer) MirrorTree(ctx context.Context, projectID, commitID string) (*jjserverv1.MirrorTreeResponse, error) {
	return a.Client.MirrorTree(ctx, &jjserverv1.MirrorTreeRequest{ProjectId: projectID, CommitId: commitID})
}

// WarmTagResolver finds the active warm tag for a project outside this replica,
// from `JjRepository.status.warmTag`.
type WarmTagResolver interface {
	WarmTag(ctx context.Context, projectID string) (string, error)
}

// WarmBaseResolver optionally resolves the full base commit ID corresponding to a
// warm tag (e.g. from `JjRepository.status.baseCommitId`) so incremental commit-scoped
// build tokens authorize `Checkout(from_tree_id=<warm_base_tree>)`.
type WarmBaseResolver interface {
	WarmBaseCommit(ctx context.Context, projectID, warmTag string) (string, error)
}

// JjRepositoryResolver reads `jjserver.io/v1alpha1` JjRepository objects from
// the Kubernetes API with bazel-build's own ServiceAccount token.
type JjRepositoryResolver struct {
	// APIServer is the Kubernetes API base URL, `https://kubernetes.default.svc`.
	APIServer string
	Namespace string
	Token     *auth.FileTokenCredentials
	Client    *http.Client

	baseMu    sync.RWMutex
	baseByTag map[string]string
}

// NewJjRepositoryResolver returns a resolver that trusts caFile.
func NewJjRepositoryResolver(apiServer, namespace, caFile, tokenFile string) (*JjRepositoryResolver, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("kubernetes CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("kubernetes CA: no certificates in %s", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &JjRepositoryResolver{
		APIServer: strings.TrimRight(apiServer, "/"),
		Namespace: namespace,
		Token:     &auth.FileTokenCredentials{Path: tokenFile, RequireTLS: true},
		Client:    &http.Client{Transport: tr, Timeout: 10 * time.Second},
		baseByTag: map[string]string{},
	}, nil
}

type jjRepositoryList struct {
	Items []struct {
		Spec struct {
			ProjectID string `json:"projectId"`
		} `json:"spec"`
		Status struct {
			WarmTag      string `json:"warmTag"`
			BaseCommitID string `json:"baseCommitId"`
		} `json:"status"`
	} `json:"items"`
}

func (j *JjRepositoryResolver) listRepositories(ctx context.Context) (*jjRepositoryList, error) {
	url := fmt.Sprintf("%s/apis/jjserver.io/v1alpha1/namespaces/%s/jjrepositories", j.APIServer, j.Namespace)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	tok, err := j.Token.Token()
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := j.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("list jjrepositories: HTTP %d", resp.StatusCode)
	}
	var list jjRepositoryList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&list); err != nil {
		return nil, err
	}
	j.baseMu.Lock()
	if j.baseByTag == nil {
		j.baseByTag = map[string]string{}
	}
	for _, it := range list.Items {
		if it.Status.WarmTag != "" && it.Status.BaseCommitID != "" {
			j.baseByTag[it.Spec.ProjectID+"\x00"+it.Status.WarmTag] = it.Status.BaseCommitID
		}
	}
	j.baseMu.Unlock()
	return &list, nil
}

// WarmTag implements WarmTagResolver.
func (j *JjRepositoryResolver) WarmTag(ctx context.Context, projectID string) (string, error) {
	list, err := j.listRepositories(ctx)
	if err != nil {
		return "", err
	}
	for _, it := range list.Items {
		if it.Spec.ProjectID == projectID && it.Status.WarmTag != "" {
			return it.Status.WarmTag, nil
		}
	}
	return "", nil
}

// WarmBaseCommit implements WarmBaseResolver.
func (j *JjRepositoryResolver) WarmBaseCommit(ctx context.Context, projectID, warmTag string) (string, error) {
	key := projectID + "\x00" + warmTag
	j.baseMu.RLock()
	cached := j.baseByTag[key]
	j.baseMu.RUnlock()
	if cached != "" {
		return cached, nil
	}
	list, err := j.listRepositories(ctx)
	if err != nil {
		return "", err
	}
	for _, it := range list.Items {
		if it.Spec.ProjectID == projectID && it.Status.BaseCommitID != "" {
			if warmTag == "" || it.Status.WarmTag == warmTag || WarmTagName(it.Status.BaseCommitID) == warmTag {
				return it.Status.BaseCommitID, nil
			}
		}
	}
	return "", nil
}
