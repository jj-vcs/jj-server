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

// Long-lived Agent Substrate control-plane and atenet-router clients for
// SubstrateLauncher.
//
// The kubectl-ate path pays a fresh process, a gke-gcloud-auth-plugin exec, a
// ServiceAccount TokenRequest, a Kubernetes port-forward and a gRPC/TLS
// handshake on every create, egress-policy, resume, get and proxy call
// (measured 2.8-3.4 s per call from a developer workstation, 4.5-5.5 s with 20 concurrent
// launches). This file sets that up once per cell instead:
//
//   - one `kubectl port-forward svc/api` and one in-process gRPC Control client
//     (TLS verified against the live servicedns ClusterTrustBundle, bearer
//     token for ate-client with audience api.ate-system.svc, refreshed before
//     it expires);
//   - one `kubectl port-forward svc/atenet-router :8444` and one HTTP client
//     that opens a TLS CONNECT tunnel per demo-agentd connection, authenticated
//     with a podidentity client certificate for atenet-client, requested once
//     through a PodCertificateRequest (the same flow `kubectl-ate proxy actor`
//     runs per process).
//
// Nothing here changes what a metric measures: Run still starts its clocks
// before CreateActor and ResumeActor, and ResumeActor still restores from the
// snapshot (and pulls the image on a cold node) inside the measured window.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	substratev1 "jjserver.io/jjserver/tests/modality_matrix/internal/wireproto/substrate/v1"
)

// Control-plane client modes for SubstrateLauncherConfig.ControlPlaneClient.
const (
	// ControlPlaneGRPC uses one long-lived gRPC Control client and one shared
	// atenet-router tunnel for the whole cell.
	ControlPlaneGRPC = "grpc"
	// ControlPlaneKubectlAte runs one kubectl-ate process per operation and one
	// `kubectl-ate proxy actor` process per actor (the reval_20261206_v2 path).
	ControlPlaneKubectlAte = "kubectl-ate"
)

const (
	ateSystemNamespace      = "ate-system"
	ateAPIService           = "api"
	ateAPIServicePort       = 443
	ateAPIServerName        = "api.ate-system.svc"
	ateClientServiceAccount = "ate-client"
	atenetRouterService     = "atenet-router"
	atenetRouterServerName  = "atenet-router.ate-system.svc"
	atenetRouterConnectPort = 8444
	atenetClientSA          = "atenet-client"
	serviceDNSSignerName    = "servicedns.podcert.ate.dev/identity"
	podIdentitySignerName   = "podidentity.podcert.ate.dev/identity"
	liveTrustBundleSelector = "podcert.ate.dev/canarying=live"
	routerCertRequester     = "jj-server-matrix"
	ateTargetActorHeader    = "ate-target-actor"
	// actorHostSuffix marks per-actor demo-agentd URLs ("http://<actor>.actor.invalid:8090").
	// Each actor gets its own URL host, so net/http never reuses a tunnel
	// CONNECTed to one actor for another.
	actorHostSuffix = ".actor.invalid"
	// ateTokenTTL is the requested ate-client token lifetime.
	ateTokenTTL = time.Hour
	// ateTokenRefreshMargin re-mints the token this long before it expires.
	ateTokenRefreshMargin = 10 * time.Minute
)

// substrateControlPlane holds the shared clients built by setupControlPlane.
type substrateControlPlane struct {
	ctl       substratev1.ControlClient
	agentHTTP *http.Client
	closers   []func()
}

func (c *substrateControlPlane) close() {
	if c == nil {
		return
	}
	for i := len(c.closers) - 1; i >= 0; i-- {
		c.closers[i]()
	}
	c.closers = nil
}

// kubectlRunner runs kubectl with an optional --context and stdin.
type kubectlRunner struct {
	bin         string
	kubeContext string
}

func (k kubectlRunner) args(extra ...string) []string {
	var args []string
	if strings.TrimSpace(k.kubeContext) != "" {
		args = append(args, "--context="+strings.TrimSpace(k.kubeContext))
	}
	return append(args, extra...)
}

func (k kubectlRunner) run(ctx context.Context, stdin []byte, extra ...string) (string, error) {
	cmd := exec.CommandContext(ctx, k.bin, k.args(extra...)...)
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

// setupControlPlane builds the shared gRPC Control client and atenet-router
// HTTP client. It runs a fixed number of kubectl calls once per cell (CA
// bundle, token, PodCertificateRequest create/poll/delete, two port-forwards).
func setupControlPlane(ctx context.Context, k kubectlRunner, atespace string) (*substrateControlPlane, error) {
	cp := &substrateControlPlane{}
	ok := false
	defer func() {
		if !ok {
			cp.close()
		}
	}()

	roots, err := fetchServiceDNSRoots(ctx, k)
	if err != nil {
		return nil, err
	}

	apiPF, err := startPortForward(k, ateSystemNamespace, "svc/"+ateAPIService, ateAPIServicePort)
	if err != nil {
		return nil, err
	}
	cp.closers = append(cp.closers, apiPF.Close)
	routerPF, err := startPortForward(k, ateSystemNamespace, "svc/"+atenetRouterService, atenetRouterConnectPort)
	if err != nil {
		return nil, err
	}
	cp.closers = append(cp.closers, routerPF.Close)

	tokens := &ateTokenSource{mint: func(ctx context.Context) (string, error) {
		out, err := k.run(ctx, nil, "-n", ateSystemNamespace, "create", "token", ateClientServiceAccount,
			"--audience="+ateAPIServerName, fmt.Sprintf("--duration=%ds", int(ateTokenTTL.Seconds())))
		return strings.TrimSpace(out), err
	}}
	if _, err := tokens.get(ctx); err != nil {
		return nil, fmt.Errorf("minting ate-client token: %w", err)
	}

	conn, err := grpc.NewClient("passthrough:///"+ateAPIServerName,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return dialForwarded(ctx, apiPF)
		}),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    roots,
			ServerName: ateAPIServerName,
		})),
		grpc.WithPerRPCCredentials(tokens),
	)
	if err != nil {
		return nil, fmt.Errorf("dialing ate-api-server: %w", err)
	}
	cp.closers = append(cp.closers, func() { _ = conn.Close() })
	cp.ctl = substratev1.NewControlClient(conn)

	cert, err := requestRouterClientCert(ctx, k)
	if err != nil {
		return nil, err
	}
	dialer := &actorRouterDialer{
		addr:     routerPF.Addr,
		atespace: atespace,
		tlsConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			RootCAs:      roots,
			ServerName:   atenetRouterServerName,
			Certificates: []tls.Certificate{cert},
		},
	}
	cp.agentHTTP = newActorHTTPClient(dialer)
	cp.closers = append(cp.closers, cp.agentHTTP.CloseIdleConnections)
	ok = true
	return cp, nil
}

// fetchServiceDNSRoots reads the live servicedns ClusterTrustBundles, which
// sign the ate-api-server and atenet-router serving certificates.
func fetchServiceDNSRoots(ctx context.Context, k kubectlRunner) (*x509.CertPool, error) {
	out, err := k.run(ctx, nil, "get", "clustertrustbundles", "-l", liveTrustBundleSelector, "-o", "json")
	if err != nil {
		return nil, fmt.Errorf("reading servicedns ClusterTrustBundles: %w", err)
	}
	return parseServiceDNSRoots([]byte(out))
}

func parseServiceDNSRoots(raw []byte) (*x509.CertPool, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				SignerName  string `json:"signerName"`
				TrustBundle string `json:"trustBundle"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("parsing ClusterTrustBundle list: %w", err)
	}
	pool := x509.NewCertPool()
	found := false
	for _, it := range list.Items {
		if it.Spec.SignerName != serviceDNSSignerName {
			continue
		}
		if !pool.AppendCertsFromPEM([]byte(it.Spec.TrustBundle)) {
			return nil, fmt.Errorf("ClusterTrustBundle %q has no valid certificates", it.Metadata.Name)
		}
		found = true
	}
	if !found {
		return nil, fmt.Errorf("no live ClusterTrustBundle for signer %q", serviceDNSSignerName)
	}
	return pool, nil
}

// ateTokenSource attaches an ate-client bearer token and re-mints it before
// its JWT exp claim.
type ateTokenSource struct {
	mint func(ctx context.Context) (string, error)
	now  func() time.Time

	mu     sync.Mutex
	token  string
	expiry time.Time
}

func (t *ateTokenSource) clock() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

func (t *ateTokenSource) get(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token != "" && t.clock().Add(ateTokenRefreshMargin).Before(t.expiry) {
		return t.token, nil
	}
	tok, err := t.mint(ctx)
	if err != nil {
		return "", err
	}
	if tok == "" {
		return "", errors.New("empty token")
	}
	exp, err := jwtExpiry(tok)
	if err != nil {
		return "", err
	}
	t.token, t.expiry = tok, exp
	return tok, nil
}

// GetRequestMetadata implements credentials.PerRPCCredentials.
func (t *ateTokenSource) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	tok, err := t.get(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "ate-client token: %v", err)
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

// RequireTransportSecurity implements credentials.PerRPCCredentials.
func (t *ateTokenSource) RequireTransportSecurity() bool { return true }

func jwtExpiry(tok string) (time.Time, error) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return time.Time{}, errors.New("token is not a JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, fmt.Errorf("decoding JWT payload: %w", err)
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return time.Time{}, fmt.Errorf("parsing JWT claims: %w", err)
	}
	if claims.Exp <= 0 {
		return time.Time{}, errors.New("JWT has no exp claim")
	}
	return time.Unix(claims.Exp, 0), nil
}

// requestRouterClientCert gets a podidentity certificate for atenet-client
// through one PodCertificateRequest, as kubectl-ate does. The key stays in
// this process; the request is deleted after issuance.
func requestRouterClientCert(ctx context.Context, k kubectlRunner) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	manifest, err := podCertificateRequestManifest("certificates.k8s.io/v1", csr)
	if err != nil {
		return tls.Certificate{}, err
	}
	out, err := k.run(ctx, manifest, "create", "-f", "-", "-o", "jsonpath={.metadata.name}")
	if err != nil && strings.Contains(err.Error(), "no matches for kind") {
		manifest, _ = podCertificateRequestManifest("certificates.k8s.io/v1beta1", csr)
		out, err = k.run(ctx, manifest, "create", "-f", "-", "-o", "jsonpath={.metadata.name}")
	}
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating PodCertificateRequest for %s/%s: %w", ateSystemNamespace, atenetClientSA, err)
	}
	name := strings.TrimSpace(out)
	defer func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = k.run(delCtx, nil, "-n", ateSystemNamespace, "delete", "podcertificaterequests", name, "--wait=false")
	}()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		raw, err := k.run(waitCtx, nil, "-n", ateSystemNamespace, "get", "podcertificaterequests", name, "-o", "json")
		if err == nil {
			chain, done, perr := parsePodCertificateRequestStatus([]byte(raw))
			if perr != nil {
				return tls.Certificate{}, fmt.Errorf("PodCertificateRequest %s/%s: %w", ateSystemNamespace, name, perr)
			}
			if done {
				return tlsCertFromChain(chain, key)
			}
		}
		select {
		case <-waitCtx.Done():
			return tls.Certificate{}, fmt.Errorf("waiting for PodCertificateRequest %s/%s: %w", ateSystemNamespace, name, waitCtx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func podCertificateRequestManifest(apiVersion string, csrDER []byte) ([]byte, error) {
	doc := map[string]any{
		"apiVersion": apiVersion,
		"kind":       "PodCertificateRequest",
		"metadata": map[string]any{
			"generateName": routerCertRequester + "-",
			"namespace":    ateSystemNamespace,
		},
		"spec": map[string]any{
			"signerName":           podIdentitySignerName,
			"podName":              routerCertRequester,
			"podUID":               newUUID(),
			"serviceAccountName":   atenetClientSA,
			"serviceAccountUID":    newUUID(),
			"nodeName":             routerCertRequester,
			"nodeUID":              newUUID(),
			"maxExpirationSeconds": 24 * 60 * 60,
			"stubPKCS10Request":    base64.StdEncoding.EncodeToString(csrDER),
		},
	}
	return json.Marshal(doc)
}

// parsePodCertificateRequestStatus returns the issued chain, whether the
// request finished, and an error for Denied/Failed.
func parsePodCertificateRequestStatus(raw []byte) (string, bool, error) {
	var pcr struct {
		Status struct {
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
			CertificateChain string `json:"certificateChain"`
		} `json:"status"`
	}
	if err := json.Unmarshal(raw, &pcr); err != nil {
		return "", false, err
	}
	for _, c := range pcr.Status.Conditions {
		if c.Status != "True" {
			continue
		}
		switch c.Type {
		case "Issued":
			return pcr.Status.CertificateChain, true, nil
		case "Denied", "Failed":
			return "", true, fmt.Errorf("%s: %s: %s", c.Type, c.Reason, c.Message)
		}
	}
	return "", false, nil
}

func tlsCertFromChain(chainPEM string, key *ecdsa.PrivateKey) (tls.Certificate, error) {
	cert := tls.Certificate{PrivateKey: key}
	for rest := []byte(chainPEM); ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		cert.Certificate = append(cert.Certificate, block.Bytes)
	}
	if len(cert.Certificate) == 0 {
		return tls.Certificate{}, errors.New("issued with no certificates")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("parsing issued leaf: %w", err)
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		return tls.Certificate{}, errors.New("issued certificate does not carry the requested public key")
	}
	cert.Leaf = leaf
	return cert, nil
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// portForward supervises one long-lived `kubectl port-forward` and restarts it
// if it exits (kubectl ends a port-forward when one of its streams fails).
type portForward struct {
	k        kubectlRunner
	argv     []string
	cancel   context.CancelFunc
	done     chan struct{}
	mu       sync.Mutex
	addr     string
	changed  chan struct{}
	lastErr  string
	restarts int
}

var rePortForwardLine = regexp.MustCompile(`Forwarding from 127\.0\.0\.1:(\d+) ->`)

func startPortForward(k kubectlRunner, namespace, target string, remotePort int) (*portForward, error) {
	if _, err := exec.LookPath(k.bin); err != nil {
		return nil, fmt.Errorf("port-forward %s/%s: %w", namespace, target, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &portForward{
		k:       k,
		argv:    k.args("-n", namespace, "port-forward", "--address=127.0.0.1", target, fmt.Sprintf(":%d", remotePort)),
		cancel:  cancel,
		done:    make(chan struct{}),
		changed: make(chan struct{}),
	}
	go p.loop(ctx)
	return p, nil
}

func (p *portForward) setAddr(addr, errText string) {
	p.mu.Lock()
	p.addr = addr
	if errText != "" {
		p.lastErr = errText
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

func (p *portForward) loop(ctx context.Context) {
	defer close(p.done)
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, p.k.bin, p.argv...)
		bindChildToParent(cmd)
		stdout, err := cmd.StdoutPipe()
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err == nil {
			err = cmd.Start()
		}
		if err == nil {
			sc := bufio.NewScanner(stdout)
			for sc.Scan() {
				if m := rePortForwardLine.FindStringSubmatch(sc.Text()); m != nil {
					p.setAddr("127.0.0.1:"+m[1], "")
					backoff = 250 * time.Millisecond
				}
			}
			err = cmd.Wait()
		}
		p.mu.Lock()
		p.restarts++
		p.mu.Unlock()
		p.setAddr("", fmt.Sprintf("%v: %s", err, strings.TrimSpace(stderr.String())))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// Addr waits for a live local address.
func (p *portForward) Addr(ctx context.Context) (string, error) {
	for {
		p.mu.Lock()
		addr, ch, lastErr := p.addr, p.changed, p.lastErr
		p.mu.Unlock()
		if addr != "" {
			return addr, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("port-forward %s not ready (last error: %s): %w", strings.Join(p.argv, " "), lastErr, ctx.Err())
		case <-p.done:
			return "", fmt.Errorf("port-forward %s stopped (last error: %s)", strings.Join(p.argv, " "), lastErr)
		case <-ch:
		}
	}
}

// Close stops the port-forward.
func (p *portForward) Close() {
	p.cancel()
	<-p.done
}

type addrSource interface {
	Addr(ctx context.Context) (string, error)
}

// dialForwarded dials the forwarded address, retrying for up to 15 s while a
// restarted port-forward comes back.
func dialForwarded(ctx context.Context, src addrSource) (net.Conn, error) {
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		waitCtx, cancel := context.WithDeadline(ctx, deadline)
		addr, err := src.Addr(waitCtx)
		cancel()
		if err == nil {
			var d net.Dialer
			conn, dErr := d.DialContext(ctx, "tcp", addr)
			if dErr == nil {
				return conn, nil
			}
			err = dErr
		}
		lastErr = err
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil, lastErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// actorRouterDialer opens one CONNECT tunnel through atenet-router per demo-agentd
// connection. A nil tlsConfig speaks plain HTTP CONNECT (offline tests only).
type actorRouterDialer struct {
	addr      func(ctx context.Context) (string, error)
	tlsConfig *tls.Config
	atespace  string
}

type addrFunc func(ctx context.Context) (string, error)

func (f addrFunc) Addr(ctx context.Context) (string, error) { return f(ctx) }

// actorDemoAgentdURL returns the per-actor demo-agentd base URL for actorRouterDialer.
func actorDemoAgentdURL(actorName string, port int) string {
	return fmt.Sprintf("http://%s%s:%d", actorName, actorHostSuffix, port)
}

func actorFromDialAddr(address string) (string, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", err
	}
	name, ok := strings.CutSuffix(host, actorHostSuffix)
	if !ok || name == "" {
		return "", "", fmt.Errorf("address %q is not an actor URL host (*%s)", address, actorHostSuffix)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return "", "", fmt.Errorf("address %q has a bad port", address)
	}
	return name, port, nil
}

// DialContext implements http.Transport.DialContext.
func (d *actorRouterDialer) DialContext(ctx context.Context, _, address string) (net.Conn, error) {
	actor, port, err := actorFromDialAddr(address)
	if err != nil {
		return nil, err
	}
	raw, err := dialForwarded(ctx, addrFunc(d.addr))
	if err != nil {
		return nil, fmt.Errorf("dialing atenet-router: %w", err)
	}
	conn := raw
	if d.tlsConfig != nil {
		tc := tls.Client(raw, d.tlsConfig.Clone())
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("TLS handshake with atenet-router: %w", err)
		}
		conn = tc
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	}
	dest := net.JoinHostPort(actor, port)
	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n%s: %s/%s\r\n\r\n", dest, dest, ateTargetActorHeader, d.atespace, actor)
	if _, err := io.WriteString(conn, req); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("writing CONNECT for %s: %w", dest, err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("reading CONNECT response for %s: %w", dest, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("atenet-router rejected CONNECT %s: %s: %s", dest, resp.Status, strings.TrimSpace(string(body)))
	}
	_ = conn.SetDeadline(time.Time{})
	return &routerTunnelConn{Conn: conn, r: br}, nil
}

type routerTunnelConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *routerTunnelConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func newActorHTTPClient(d *actorRouterDialer) *http.Client {
	tr := &http.Transport{
		Proxy:               nil,
		DialContext:         d.DialContext,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	return &http.Client{Transport: tr}
}

// actorTemplateFromDoc converts the kubectl-ate JSON document into the
// ActorTemplate proto, rejecting unknown fields so both paths send the same spec.
func actorTemplateFromDoc(doc map[string]any) (*substratev1.ActorTemplate, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	tpl := &substratev1.ActorTemplate{}
	if err := protojson.Unmarshal(raw, tpl); err != nil {
		return nil, fmt.Errorf("ActorTemplate document does not match the Control API: %w", err)
	}
	return tpl, nil
}

// egressRulesFromDoc converts the kubectl-ate egress rule documents into protos.
func egressRulesFromDoc(rules []map[string]any) ([]*substratev1.EgressRule, error) {
	raw, err := json.Marshal(map[string]any{"rules": rules})
	if err != nil {
		return nil, err
	}
	policy := &substratev1.EgressPolicy{}
	if err := protojson.Unmarshal(raw, policy); err != nil {
		return nil, fmt.Errorf("EgressPolicy rules do not match the Control API: %w", err)
	}
	return policy.GetRules(), nil
}
