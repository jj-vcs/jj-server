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

package grpcwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Canonical gRPC status codes.
const (
	CodeOK                 = 0
	CodeCanceled           = 1
	CodeUnknown            = 2
	CodeInvalidArgument    = 3
	CodeDeadlineExceeded   = 4
	CodeNotFound           = 5
	CodeAlreadyExists      = 6
	CodePermissionDenied   = 7
	CodeResourceExhausted  = 8
	CodeFailedPrecondition = 9
	CodeAborted            = 10
	CodeOutOfRange         = 11
	CodeUnimplemented      = 12
	CodeInternal           = 13
	CodeUnavailable        = 14
	CodeDataLoss           = 15
	CodeUnauthenticated    = 16
)

// StatusError represents a non-OK gRPC status returned by a server.
type StatusError struct {
	Method  string
	Code    int
	Message string
}

// Error implements error.
func (e *StatusError) Error() string {
	return fmt.Sprintf("gRPC %s failed (code %d %s): %s", e.Method, e.Code, CodeName(e.Code), e.Message)
}

// Retryable reports whether e represents a transient gRPC failure worth retrying.
func (e *StatusError) Retryable() bool {
	switch e.Code {
	case CodeUnavailable, CodeAborted, CodeResourceExhausted, CodeDeadlineExceeded:
		return true
	case CodeInternal:
		// jj-server maps a throttled blob-store PUT (S3/MinIO HTTP 429 or 503 SlowDown) to
		// INTERNAL. BatchWrite is content-addressed and idempotent, so retry with backoff;
		// the wait stays inside the measured ingest wall time.
		return isBlobStoreThrottle(e.Message)
	default:
		return false
	}
}

func isBlobStoreThrottle(msg string) bool {
	for _, marker := range []string{"HTTP 429", "TooManyRequests", "SlowDown", "reduce your request rate"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// CodeName returns the canonical name for a gRPC status code.
func CodeName(code int) string {
	names := [...]string{
		"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED",
		"NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
		"FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED",
		"INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
	}
	if code >= 0 && code < len(names) {
		return names[code]
	}
	return fmt.Sprintf("CODE_%d", code)
}

// TokenSource supplies an up-to-date bearer JWT for authenticated gRPC calls.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// StaticToken returns a constant bearer token.
type StaticToken string

// Token implements TokenSource.
func (s StaticToken) Token(context.Context) (string, error) {
	return strings.TrimSpace(string(s)), nil
}

// FileTokenSource dynamically re-reads a projected Kubernetes ServiceAccount JWT
// file (caching briefly to avoid per-RPC syscalls while picking up kubelet rotations).
type FileTokenSource struct {
	Path       string
	RefreshTTL time.Duration

	mu        sync.Mutex
	cached    string
	fetchedAt time.Time
}

// Token implements TokenSource.
func (f *FileTokenSource) Token(context.Context) (string, error) {
	ttl := f.RefreshTTL
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cached != "" && time.Since(f.fetchedAt) < ttl {
		return f.cached, nil
	}

	raw, err := os.ReadFile(f.Path)
	if err != nil {
		return "", fmt.Errorf("reading token file %q: %v", f.Path, err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", fmt.Errorf("token file %q is empty", f.Path)
	}
	f.cached = tok
	f.fetchedAt = time.Now()
	return tok, nil
}

// KubectlTokenSource mints and periodically refreshes short-lived K8s ServiceAccount
// tokens via `kubectl create token` so multi-hour replays never hit JWT expiry.
type KubectlTokenSource struct {
	KubectlBin     string
	KubeContext    string
	Namespace      string
	ServiceAccount string
	Audience       string
	Duration       string
	RefreshTTL     time.Duration

	mu        sync.Mutex
	cached    string
	fetchedAt time.Time
}

// Token implements TokenSource.
func (k *KubectlTokenSource) Token(ctx context.Context) (string, error) {
	ttl := k.RefreshTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.cached != "" && time.Since(k.fetchedAt) < ttl {
		return k.cached, nil
	}

	bin := strings.TrimSpace(k.KubectlBin)
	if bin == "" {
		bin = "kubectl"
	}
	dur := strings.TrimSpace(k.Duration)
	if dur == "" {
		dur = "1h"
	}
	var args []string
	if strings.TrimSpace(k.KubeContext) != "" {
		args = append(args, "--context", strings.TrimSpace(k.KubeContext))
	}
	args = append(args, "-n", k.Namespace, "create", "token", k.ServiceAccount,
		"--audience", k.Audience, "--duration", dur)
	cmd := exec.CommandContext(ctx, bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("minting SA token for %s/%s: %v (%s)", k.Namespace, k.ServiceAccount, err, strings.TrimSpace(string(out)))
	}
	tok := strings.TrimSpace(string(out))
	if tok == "" {
		return "", fmt.Errorf("empty SA token returned for %s/%s", k.Namespace, k.ServiceAccount)
	}
	k.cached = tok
	k.fetchedAt = time.Now()
	return tok, nil
}

// ClientOptions configures a pooled HTTP/2 gRPC wire client.
type ClientOptions struct {
	BaseURL      string
	Authority    string
	CAFile       string
	ClientCert   string
	PoolSize     int
	MaxRetries   int
	BaseBackoff  time.Duration
	CallTimeout  time.Duration
	MaxRespBytes int64
	TokenSource  TokenSource
}

// Client invokes unary and server-streaming gRPC RPCs over pooled HTTP/2 transports
// using only the Go standard library (H2C for http:// and HTTP/2 over TLS for https://).
type Client struct {
	baseURL      string
	authority    string
	clients      []*http.Client
	transports   []*http.Transport
	nextIdx      atomic.Uint64
	maxRetries   int
	baseBackoff  time.Duration
	callTimeout  time.Duration
	maxRespBytes int64
	tokenSource  TokenSource
}

// NewClient constructs a pooled HTTP/2 gRPC Client. Callers should call Close when finished.
func NewClient(opts ClientOptions) (*Client, error) {
	base := normalizeBaseURL(opts.BaseURL)
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid gRPC endpoint %q", opts.BaseURL)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported gRPC scheme %q in %q", u.Scheme, opts.BaseURL)
	}

	var tlsCfg *tls.Config
	if u.Scheme == "https" {
		tlsCfg, err = buildTLSConfig(u.Hostname(), opts.Authority, opts.CAFile, opts.ClientCert)
		if err != nil {
			return nil, err
		}
	}

	poolSize := opts.PoolSize
	if poolSize < 1 {
		poolSize = 4
	}
	if poolSize > 32 {
		poolSize = 32
	}
	maxRetries := opts.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 5
	}
	baseBackoff := opts.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 150 * time.Millisecond
	}
	callTimeout := opts.CallTimeout
	if callTimeout <= 0 {
		callTimeout = 180 * time.Second
	}
	maxRespBytes := opts.MaxRespBytes
	if maxRespBytes <= 0 {
		maxRespBytes = 128 << 20
	}

	clients := make([]*http.Client, poolSize)
	transports := make([]*http.Transport, poolSize)
	for i := range poolSize {
		protos := new(http.Protocols)
		if u.Scheme == "http" {
			protos.SetUnencryptedHTTP2(true)
		} else {
			protos.SetHTTP2(true)
		}
		tr := &http.Transport{
			Protocols:             protos,
			TLSClientConfig:       tlsCfg,
			Proxy:                 nil,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			ExpectContinueTimeout: 0,
			DialContext: (&net.Dialer{
				Timeout:   15 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
		}
		transports[i] = tr
		clients[i] = &http.Client{Transport: tr}
	}

	return &Client{
		baseURL:      strings.TrimRight(base, "/"),
		authority:    strings.TrimSpace(opts.Authority),
		clients:      clients,
		transports:   transports,
		maxRetries:   maxRetries,
		baseBackoff:  baseBackoff,
		callTimeout:  callTimeout,
		maxRespBytes: maxRespBytes,
		tokenSource:  opts.TokenSource,
	}, nil
}

// Close releases idle TCP/HTTP2 connections across the client pool.
func (c *Client) Close() {
	for _, tr := range c.transports {
		tr.CloseIdleConnections()
	}
}

// TokenSource returns the client's configured bearer token source, if any.
func (c *Client) TokenSource() TokenSource {
	if c == nil {
		return nil
	}
	return c.tokenSource
}

// Unary invokes a unary gRPC method (e.g. "/jjserver.v1.StoreExt/BatchWrite")
// with automatic exponential backoff on transient gRPC/network failures.
func (c *Client) Unary(ctx context.Context, method string, reqBytes []byte) ([]byte, error) {
	frames, err := c.invokeWithRetry(ctx, method, reqBytes, false)
	if err != nil {
		return nil, err
	}
	if len(frames) == 0 {
		return nil, nil
	}
	return frames[0], nil
}

// ServerStream invokes a server-streaming gRPC method and returns all decoded frames.
func (c *Client) ServerStream(ctx context.Context, method string, reqBytes []byte) ([][]byte, error) {
	return c.invokeWithRetry(ctx, method, reqBytes, true)
}

func (c *Client) invokeWithRetry(ctx context.Context, method string, reqBytes []byte, allowMulti bool) ([][]byte, error) {
	if !strings.HasPrefix(method, "/") {
		method = "/" + method
	}
	framed := FrameGRPC(reqBytes)
	var lastErr error
	maxAttempts := c.maxRetries
	throttleRetry := false
	for attempt := 0; attempt <= maxAttempts; attempt++ {
		if attempt > 0 {
			capDur := 5 * time.Second
			if throttleRetry {
				capDur = 10 * time.Second
			}
			backoff := c.baseBackoff << min(attempt-1, 6)
			if backoff > capDur {
				backoff = capDur
			}
			// Jitter [0.5x, 1.5x] so concurrent ingest workers do not retry in lockstep
			// against a rate-limited blob store (e.g. MinIO HTTP 429).
			jitterFactor := 0.5 + rand.Float64()
			backoff = time.Duration(float64(backoff) * jitterFactor)
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, fmt.Errorf("gRPC %s canceled during retry backoff: %v", method, ctx.Err())
			}
		}
		frames, err := c.invokeOnce(ctx, method, framed, allowMulti)
		if err == nil {
			return frames, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, err
		}
		var stErr *StatusError
		if errors.As(err, &stErr) {
			if !stErr.Retryable() {
				return nil, err
			}
			if stErr.Code == CodeInternal && isBlobStoreThrottle(stErr.Message) {
				throttleRetry = true
				maxAttempts = max(maxAttempts, 20)
			}
			continue
		}
		// Retry transient transport/connection resets.
	}
	return nil, fmt.Errorf("gRPC %s exhausted %d attempts: %v", method, maxAttempts+1, lastErr)
}

func (c *Client) invokeOnce(ctx context.Context, method string, framed []byte, allowMulti bool) ([][]byte, error) {
	callCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.callTimeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, c.callTimeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, c.baseURL+method, bytes.NewReader(framed))
	if err != nil {
		return nil, fmt.Errorf("creating gRPC request %s: %v", method, err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	req.Header.Set("Grpc-Encoding", "identity")
	if c.authority != "" {
		req.Host = c.authority
	}
	if c.tokenSource != nil {
		tok, tErr := c.tokenSource.Token(callCtx)
		if tErr != nil {
			return nil, fmt.Errorf("fetching bearer token for %s: %v", method, tErr)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}

	idx := int(c.nextIdx.Add(1)-1) % len(c.clients)
	resp, err := c.clients[idx].Do(req)
	if err != nil {
		return nil, fmt.Errorf("transport error on %s: %v", method, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxRespBytes))
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, fmt.Errorf("reading gRPC response body for %s: %v", method, readErr)
	}

	// Check trailers first, then headers (gRPC trailers-only responses place grpc-status in headers).
	statusStr := resp.Trailer.Get("Grpc-Status")
	if statusStr == "" {
		statusStr = resp.Header.Get("Grpc-Status")
	}
	msgRaw := resp.Trailer.Get("Grpc-Message")
	if msgRaw == "" {
		msgRaw = resp.Header.Get("Grpc-Message")
	}
	msg := decodeGRPCMessage(msgRaw)

	if resp.StatusCode != http.StatusOK {
		code := httpStatusToGRPCCode(resp.StatusCode)
		if statusStr != "" {
			if parsed, pErr := strconv.Atoi(strings.TrimSpace(statusStr)); pErr == nil {
				code = parsed
			}
		}
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		return nil, &StatusError{Method: method, Code: code, Message: msg}
	}

	if statusStr != "" {
		code, pErr := strconv.Atoi(strings.TrimSpace(statusStr))
		if pErr != nil {
			return nil, fmt.Errorf("invalid grpc-status %q for %s", statusStr, method)
		}
		if code != CodeOK {
			return nil, &StatusError{Method: method, Code: code, Message: msg}
		}
	}

	frames, err := UnframeGRPC(body)
	if err != nil {
		return nil, fmt.Errorf("unframing gRPC response for %s: %v", method, err)
	}
	if !allowMulti && len(frames) > 1 {
		return nil, fmt.Errorf("unary gRPC %s returned %d frames, want <= 1", method, len(frames))
	}
	return frames, nil
}

func normalizeBaseURL(raw string) string {
	s := strings.TrimSpace(raw)
	switch {
	case strings.HasPrefix(s, "grpc://"):
		return "http://" + strings.TrimPrefix(s, "grpc://")
	case strings.HasPrefix(s, "grpcs://"):
		return "https://" + strings.TrimPrefix(s, "grpcs://")
	case strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://"):
		return s
	default:
		return "http://" + s
	}
}

func buildTLSConfig(host, authority, caFile, clientCert string) (*tls.Config, error) {
	serverName := strings.TrimSpace(authority)
	if serverName == "" {
		serverName = host
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		NextProtos: []string{"h2"},
	}
	if strings.TrimSpace(caFile) != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading TLS CA bundle %q: %v", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no PEM certificates found in %q", caFile)
		}
		cfg.RootCAs = pool
	}
	if strings.TrimSpace(clientCert) != "" {
		bundlePath := strings.TrimSpace(clientCert)
		if _, err := tls.LoadX509KeyPair(bundlePath, bundlePath); err != nil {
			return nil, fmt.Errorf("loading mTLS client certificate %q: %v", bundlePath, err)
		}
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(bundlePath, bundlePath)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		}
	}
	return cfg, nil
}

func decodeGRPCMessage(raw string) string {
	if raw == "" {
		return ""
	}
	if decoded, err := url.PathUnescape(raw); err == nil {
		return decoded
	}
	return raw
}

func httpStatusToGRPCCode(status int) int {
	switch status {
	case http.StatusBadRequest:
		return CodeInternal
	case http.StatusUnauthorized:
		return CodeUnauthenticated
	case http.StatusForbidden:
		return CodePermissionDenied
	case http.StatusNotFound:
		return CodeUnimplemented
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return CodeUnavailable
	default:
		return CodeUnknown
	}
}
