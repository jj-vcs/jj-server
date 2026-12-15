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

// Package substrate implements the Agent Substrate v1.0.1 Control API gRPC
// client (ate-api-server) and the atenet-router TLS HTTP CONNECT mTLS client
// for invoking embedded demo-agentd (:8090) inside Substrate actors (demo and
// benchmark test harness; not core jj-server).
package substrate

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
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	substratev1 "jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate/wireproto"
)

const (
	DefaultEndpoint         = "api.ate-system.svc.cluster.local:443"
	DefaultAuthority        = "api.ate-system.svc"
	DefaultTokenFile        = "/var/run/secrets/ateapi/token"
	DefaultCAFile           = "/run/servicedns-ca/trust-bundle.pem"
	DefaultClientCertFile   = "/run/podcert/credential-bundle.pem"
	DefaultRouterURL        = "https://atenet-router.ate-system.svc"
	DefaultRouterPort       = "8444"
	DefaultDemoAgentdPort   = 8090
	DefaultAuthorityHost    = "demo-agentd"
	TargetActorHeader       = "ate-target-actor"
	DefaultAtespace         = "jj-server-agents"
	DefaultPolicyName       = "default"
	DefaultJWTExpirySec     = int64(900)
	DefaultJJServerAudience = "jj-server"

	AgentStateIdle      = "IDLE"
	AgentStateRunning   = "RUNNING"
	AgentStateCompleted = "COMPLETED"
	AgentStateFailed    = "FAILED"
	AgentStateCancelled = "CANCELLED"
)

// ControlClient abstracts Agent Substrate Control API operations needed by the subagent broker.
type ControlClient interface {
	CreateActor(ctx context.Context, atespace, name, template string) (*substratev1.Actor, error)
	Actor(ctx context.Context, atespace, name string) (*substratev1.Actor, error)
	ResumeActor(ctx context.Context, atespace, name string) (*substratev1.Actor, error)
	SuspendActor(ctx context.Context, atespace, name string) error
	DeleteActor(ctx context.Context, atespace, name string) error
	CreateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []*substratev1.EgressRule) (*substratev1.EgressPolicy, error)
	Close() error
}

// DialOptions configures a gRPC connection to ate-api-server.
type DialOptions struct {
	Endpoint      string
	Authority     string
	TokenFile     string
	CAFile        string
	Plaintext     bool
	StrictStartup bool
}

// GRPCClient implements ControlClient over gRPC against ate-api-server.
type GRPCClient struct {
	conn    *grpc.ClientConn
	control substratev1.ControlClient
}

var _ ControlClient = (*GRPCClient)(nil)

// NewGRPCClient wraps an existing gRPC ClientConn.
func NewGRPCClient(conn *grpc.ClientConn) *GRPCClient {
	return &GRPCClient{
		conn:    conn,
		control: substratev1.NewControlClient(conn),
	}
}

// Dial connects to the Agent Substrate Control API (ate-api-server).
func Dial(opts DialOptions) (*GRPCClient, error) {
	endpoint := strings.TrimSpace(opts.Endpoint)
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	authority := strings.TrimSpace(opts.Authority)
	if authority == "" && !opts.Plaintext {
		authority = DefaultAuthority
	}

	var dialOpts []grpc.DialOption
	if opts.Plaintext {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		caFile := strings.TrimSpace(opts.CAFile)
		if caFile == "" {
			if opts.StrictStartup {
				caFile = DefaultCAFile
			} else if _, err := os.Stat(DefaultCAFile); err == nil {
				caFile = DefaultCAFile
			}
		}
		if opts.StrictStartup {
			if err := validateCAFile(caFile); err != nil {
				return nil, fmt.Errorf("substrate strict startup: %v", err)
			}
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(dynamicBundleTLS{
			serverName: authority,
			caFile:     caFile,
		}))
		if authority != "" {
			dialOpts = append(dialOpts, grpc.WithAuthority(authority))
		}

		tokenFile := strings.TrimSpace(opts.TokenFile)
		if tokenFile == "" {
			if opts.StrictStartup {
				tokenFile = DefaultTokenFile
			} else if _, err := os.Stat(DefaultTokenFile); err == nil {
				tokenFile = DefaultTokenFile
			}
		}
		if opts.StrictStartup {
			rawTok, err := os.ReadFile(tokenFile)
			if err != nil {
				return nil, fmt.Errorf("substrate strict startup: reading token %s: %v", tokenFile, err)
			}
			if strings.TrimSpace(string(rawTok)) == "" {
				return nil, fmt.Errorf("substrate strict startup: token file %s is empty", tokenFile)
			}
		}
		if tokenFile != "" {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(projectedTokenAuth{
				tokenFile:          tokenFile,
				requireTransportTS: true,
			}))
		}
	}

	conn, err := grpc.NewClient(endpoint, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("dialing substrate %s: %v", endpoint, err)
	}
	return NewGRPCClient(conn), nil
}

// Close closes the underlying gRPC connection.
func (c *GRPCClient) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// CreateActor creates a suspended Actor referencing template.
func (c *GRPCClient) CreateActor(ctx context.Context, atespace, name, template string) (*substratev1.Actor, error) {
	atespace = normalizeAtespace(atespace)
	name = strings.TrimSpace(name)
	template = strings.TrimSpace(template)
	if name == "" {
		return nil, errors.New("actor name is required")
	}
	if template == "" {
		return nil, fmt.Errorf("actor template is required for %s/%s", atespace, name)
	}

	tplAtespace, tplName := splitObjectRef(atespace, template)
	created, err := c.control.CreateActor(ctx, &substratev1.CreateActorRequest{
		Actor: &substratev1.Actor{
			Metadata: &substratev1.ResourceMetadata{
				Atespace: atespace,
				Name:     name,
			},
			ActorTemplate: &substratev1.ObjectRef{
				Atespace: tplAtespace,
				Name:     tplName,
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("creating actor %s/%s: %v", atespace, name, err)
	}
	return created, nil
}

// Actor retrieves the current Actor resource and lifecycle state from Substrate.
func (c *GRPCClient) Actor(ctx context.Context, atespace, name string) (*substratev1.Actor, error) {
	atespace = normalizeAtespace(atespace)
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("actor name is required")
	}
	actor, err := c.control.GetActor(ctx, &substratev1.GetActorRequest{
		Actor: &substratev1.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return nil, fmt.Errorf("getting actor %s/%s: %v", atespace, name, err)
	}
	return actor, nil
}

// ResumeActor activates a suspended Actor on Substrate so demo-agentd becomes reachable.
func (c *GRPCClient) ResumeActor(ctx context.Context, atespace, name string) (*substratev1.Actor, error) {
	atespace = normalizeAtespace(atespace)
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("actor name is required")
	}
	resp, err := c.control.ResumeActor(ctx, &substratev1.ResumeActorRequest{
		Actor: &substratev1.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return nil, fmt.Errorf("resuming actor %s/%s: %v", atespace, name, err)
	}
	return resp.GetActor(), nil
}

// SuspendActor suspends an Actor asynchronously, ignoring NotFound.
func (c *GRPCClient) SuspendActor(ctx context.Context, atespace, name string) error {
	atespace = normalizeAtespace(atespace)
	name = strings.TrimSpace(name)
	if name == "" {
		return nil
	}
	_, err := c.control.SuspendActor(ctx, &substratev1.SuspendActorRequest{
		Actor: &substratev1.ObjectRef{Atespace: atespace, Name: name},
		Options: &substratev1.SuspendOptions{
			Mode: substratev1.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("suspending actor %s/%s: %v", atespace, name, err)
	}
	return nil
}

// DeleteActor deletes an Actor on Substrate, ignoring NotFound.
func (c *GRPCClient) DeleteActor(ctx context.Context, atespace, name string) error {
	atespace = normalizeAtespace(atespace)
	name = strings.TrimSpace(name)
	if name == "" {
		return nil
	}
	_, err := c.control.DeleteActor(ctx, &substratev1.DeleteActorRequest{
		Actor: &substratev1.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting actor %s/%s: %v", atespace, name, err)
	}
	return nil
}

// CreateActorEgressPolicy creates or replaces the singleton "default" EgressPolicy
// on the target Actor strictly with rules.
func (c *GRPCClient) CreateActorEgressPolicy(
	ctx context.Context,
	atespace, actorName string,
	rules []*substratev1.EgressRule,
) (*substratev1.EgressPolicy, error) {
	atespace = normalizeAtespace(atespace)
	actorName = strings.TrimSpace(actorName)
	if actorName == "" {
		return nil, errors.New("actorName is required")
	}

	actorRef := &substratev1.ObjectRef{Atespace: atespace, Name: actorName}
	policy := &substratev1.EgressPolicy{
		Metadata: &substratev1.ResourceMetadata{
			Atespace: atespace,
			Name:     DefaultPolicyName,
		},
		Rules: rules,
	}

	created, err := c.control.CreateActorEgressPolicy(ctx, &substratev1.CreateActorEgressPolicyRequest{
		Actor:        actorRef,
		EgressPolicy: policy,
	})
	if err == nil {
		return created, nil
	}
	if status.Code(err) != codes.AlreadyExists {
		return nil, fmt.Errorf("creating egress policy for %s/%s: %v", atespace, actorName, err)
	}

	existing, getErr := c.control.GetActorEgressPolicy(ctx, &substratev1.GetActorEgressPolicyRequest{
		Actor: actorRef,
		Name:  DefaultPolicyName,
	})
	if getErr != nil {
		return nil, fmt.Errorf("fetching existing egress policy for %s/%s: %v", atespace, actorName, getErr)
	}

	updated, updErr := c.control.UpdateActorEgressPolicy(ctx, &substratev1.UpdateActorEgressPolicyRequest{
		Actor: actorRef,
		EgressPolicy: &substratev1.EgressPolicy{
			Metadata: &substratev1.ResourceMetadata{
				Atespace: atespace,
				Name:     DefaultPolicyName,
				Uid:      existing.GetMetadata().GetUid(),
				Version:  existing.GetMetadata().GetVersion(),
			},
			Rules: rules,
		},
	})
	if updErr != nil {
		return nil, fmt.Errorf("updating egress policy for %s/%s: %v", atespace, actorName, updErr)
	}
	return updated, nil
}

// ActorJWTHTTPRule builds a Substrate HttpRule injecting an ES256 Actor JWT Bearer header.
func ActorJWTHTTPRule(host string, port int32, audience string, expSec int64) *substratev1.EgressRule {
	if expSec <= 0 {
		expSec = DefaultJWTExpirySec
	}
	return &substratev1.EgressRule{
		Http: &substratev1.HttpRule{
			Hostnames: []string{normalizeHostname(host)},
			Ports:     &substratev1.Ports{Numbers: []int32{port}},
			Effects: &substratev1.HttpRuleEffects{
				ReplaceHeaders: []*substratev1.CredentialHeader{{
					Header: "authorization",
					Prefix: "Bearer ",
					ActorJwt: &substratev1.ActorJwtSource{
						Audiences:         []string{audience},
						ExpirationSeconds: expSec,
					},
				}},
			},
		},
	}
}

// HTTPSRule builds a Substrate HttpsRule for an external HTTPS host, optionally replacing
// a credential header via Substrate's MITM egress gateway.
func HTTPSRule(host string, port int32, credHeader, credURI string) *substratev1.EgressRule {
	rule := &substratev1.HttpsRule{
		Hostnames: []string{normalizeHostname(host)},
		Ports:     &substratev1.Ports{Numbers: []int32{port}},
	}
	if strings.TrimSpace(credHeader) != "" && strings.TrimSpace(credURI) != "" {
		rule.Effects = &substratev1.HttpRuleEffects{
			ReplaceHeaders: []*substratev1.CredentialHeader{{
				Header:        strings.ToLower(strings.TrimSpace(credHeader)),
				CredentialUri: strings.TrimSpace(credURI),
			}},
		}
	}
	return &substratev1.EgressRule{Https: rule}
}

// HealthResponse matches demo-agentd GET /healthz.
type HealthResponse struct {
	Status     string `json:"status"`
	ClientMode string `json:"client_mode"`
}

// RunRequest matches demo-agentd POST /run.
type RunRequest struct {
	TaskID     string            `json:"task_id"`
	Commands   []string          `json:"commands"`
	Env        map[string]string `json:"env,omitempty"`
	Workdir    string            `json:"workdir,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Sync       bool              `json:"sync,omitempty"`
}

// TaskStatus matches demo-agentd POST /run, GET /status, and POST /cancel.
type TaskStatus struct {
	TaskID          string     `json:"task_id,omitempty"`
	State           string     `json:"state"`
	ExitCode        int        `json:"exit_code"`
	Output          string     `json:"output"`
	OutputTruncated bool       `json:"output_truncated,omitempty"`
	Error           string     `json:"error,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

// HTTPError represents a non-2xx response from atenet-router or demo-agentd.
type HTTPError struct {
	Status  int
	Message string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("agentrunner HTTP %d: %s", e.Status, e.Message)
}

// AgentRunner abstracts command execution and polling against demo-agentd inside an Actor.
type AgentRunner interface {
	Health(ctx context.Context, atespace, actorName string) (HealthResponse, error)
	StartRun(ctx context.Context, atespace, actorName string, req RunRequest) (TaskStatus, error)
	Status(ctx context.Context, atespace, actorName string) (TaskStatus, error)
	Cancel(ctx context.Context, atespace, actorName string) (TaskStatus, error)
	Close() error
}

// RouterConfig configures a RouterClient for dialing demo-agentd over atenet-router.
type RouterConfig struct {
	RouterURL      string
	AuthorityHost  string
	TargetPort     int
	ClientCertFile string
	CAFile         string
	Retries        int
	RetryDelay     time.Duration
	StrictStartup  bool
}

// RouterClient dials demo-agentd inside Substrate actors via atenet-router TLS HTTP CONNECT
// with PodCertificate mTLS (https://) or direct HTTP with ate-target-actor (http://).
type RouterClient struct {
	baseURL       string
	scheme        string
	authorityHost string
	targetPort    int
	httpClient    *http.Client
	transport     *http.Transport
	retries       int
	retryDelay    time.Duration
}

var _ AgentRunner = (*RouterClient)(nil)

type actorCtxKey struct{}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// NewRouterClient constructs a RouterClient validated against cfg.
func NewRouterClient(cfg RouterConfig) (*RouterClient, error) {
	rawURL := strings.TrimSpace(cfg.RouterURL)
	if rawURL == "" {
		rawURL = DefaultRouterURL
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("agentrunner: parsing router URL %q: %v", rawURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return nil, fmt.Errorf("agentrunner: unsupported router URL scheme %q (expected https or http)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("agentrunner: router URL %q has no host", rawURL)
	}

	targetPort := cfg.TargetPort
	if targetPort <= 0 {
		targetPort = DefaultDemoAgentdPort
	}
	authorityHost := strings.TrimSpace(cfg.AuthorityHost)
	if authorityHost == "" {
		authorityHost = DefaultAuthorityHost
	}
	retries := cfg.Retries
	if retries <= 0 {
		retries = 10
	}
	retryDelay := cfg.RetryDelay
	if retryDelay <= 0 {
		retryDelay = 500 * time.Millisecond
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 128
	tr.Proxy = nil

	if scheme == "https" {
		caFile := strings.TrimSpace(cfg.CAFile)
		if caFile == "" {
			if cfg.StrictStartup {
				caFile = DefaultCAFile
			} else if _, err := os.Stat(DefaultCAFile); err == nil {
				caFile = DefaultCAFile
			}
		}
		certFile := strings.TrimSpace(cfg.ClientCertFile)
		if certFile == "" {
			if cfg.StrictStartup {
				certFile = DefaultClientCertFile
			} else if _, err := os.Stat(DefaultClientCertFile); err == nil {
				certFile = DefaultClientCertFile
			}
		}

		if cfg.StrictStartup {
			if err := validateCAFile(caFile); err != nil {
				return nil, fmt.Errorf("agentrunner strict startup: %v", err)
			}
			if _, err := tls.LoadX509KeyPair(certFile, certFile); err != nil {
				return nil, fmt.Errorf("agentrunner strict startup: client cert bundle %s: %v", certFile, err)
			}
		} else {
			if caFile != "" {
				if err := validateCAFile(caFile); err != nil {
					if caFile == DefaultCAFile && errors.Is(err, os.ErrNotExist) {
						caFile = ""
					} else {
						return nil, fmt.Errorf("agentrunner: %v", err)
					}
				}
			}
			if certFile != "" {
				if _, err := tls.LoadX509KeyPair(certFile, certFile); err != nil {
					if certFile == DefaultClientCertFile && errors.Is(err, os.ErrNotExist) {
						certFile = ""
					} else {
						return nil, fmt.Errorf("agentrunner: client cert bundle %s: %v", certFile, err)
					}
				}
			}
		}

		dialPort := u.Port()
		if dialPort == "" {
			dialPort = DefaultRouterPort
		}
		dialAddr := net.JoinHostPort(host, dialPort)
		connectAuthority := fmt.Sprintf("%s:%d", authorityHost, targetPort)

		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			actorRef, _ := ctx.Value(actorCtxKey{}).(string)
			tlsCfg, tlsErr := buildDynamicTLSConfig(host, caFile, certFile)
			if tlsErr != nil {
				return nil, tlsErr
			}

			dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			conn, err := (&tls.Dialer{Config: tlsCfg}).DialContext(dialCtx, "tcp", dialAddr)
			if err != nil {
				return nil, err
			}
			if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
				conn.Close()
				return nil, err
			}

			var b strings.Builder
			fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\n", connectAuthority)
			fmt.Fprintf(&b, "Host: %s\r\n", connectAuthority)
			if actorRef != "" {
				fmt.Fprintf(&b, "%s: %s\r\n", TargetActorHeader, actorRef)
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
				return nil, &HTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
			}
			resp.Body.Close()
			if err := conn.SetDeadline(time.Time{}); err != nil {
				conn.Close()
				return nil, err
			}
			return &bufferedConn{Conn: conn, r: br}, nil
		}
	}

	return &RouterClient{
		baseURL:       strings.TrimRight(rawURL, "/"),
		scheme:        scheme,
		authorityHost: authorityHost,
		targetPort:    targetPort,
		httpClient:    &http.Client{Transport: tr},
		transport:     tr,
		retries:       retries,
		retryDelay:    retryDelay,
	}, nil
}

// Health queries GET /healthz on the target actor's demo-agentd.
func (r *RouterClient) Health(ctx context.Context, atespace, actorName string) (HealthResponse, error) {
	var out HealthResponse
	err := r.doJSON(ctx, atespace, actorName, http.MethodGet, "/healthz", nil, &out)
	return out, err
}

// StartRun invokes POST /run on the target actor's demo-agentd.
func (r *RouterClient) StartRun(ctx context.Context, atespace, actorName string, req RunRequest) (TaskStatus, error) {
	var out TaskStatus
	err := r.doJSON(ctx, atespace, actorName, http.MethodPost, "/run", req, &out)
	return out, err
}

// Status queries GET /status on the target actor's demo-agentd.
func (r *RouterClient) Status(ctx context.Context, atespace, actorName string) (TaskStatus, error) {
	var out TaskStatus
	err := r.doJSON(ctx, atespace, actorName, http.MethodGet, "/status", nil, &out)
	return out, err
}

// Cancel invokes POST /cancel on the target actor's demo-agentd.
func (r *RouterClient) Cancel(ctx context.Context, atespace, actorName string) (TaskStatus, error) {
	var out TaskStatus
	err := r.doJSON(ctx, atespace, actorName, http.MethodPost, "/cancel", nil, &out)
	return out, err
}

// Close closes idle keep-alive connections held by the HTTP transport.
func (r *RouterClient) Close() error {
	if r.transport != nil {
		r.transport.CloseIdleConnections()
	}
	return nil
}

func (r *RouterClient) doJSON(
	ctx context.Context,
	atespace, actorName, method, path string,
	in, out any,
) error {
	atespace = strings.TrimSpace(atespace)
	actorName = strings.TrimSpace(actorName)
	if atespace == "" || actorName == "" {
		return fmt.Errorf("agentrunner %s %s: atespace and actorName are required", method, path)
	}
	actorRef := atespace + "/" + actorName

	var bodyBytes []byte
	if in != nil {
		var err error
		bodyBytes, err = json.Marshal(in)
		if err != nil {
			return err
		}
	}

	var lastErr error
	for attempt := 0; attempt <= r.retries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(r.retryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(ctx.Err(), lastErr)
			}
		}

		reqCtx := ctx
		var reqURL string
		if r.scheme == "https" {
			reqCtx = context.WithValue(ctx, actorCtxKey{}, actorRef)
			reqURL = fmt.Sprintf("http://%s.%s:%d%s", actorName, atespace, r.targetPort, path)
		} else {
			reqURL = r.baseURL + path
		}

		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(reqCtx, method, reqURL, bodyReader)
		if err != nil {
			return err
		}
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set(TargetActorHeader, actorRef)
		if r.scheme == "https" && r.authorityHost != "" {
			req.Host = r.authorityHost
		}

		resp, err := r.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			var he *HTTPError
			if errors.As(err, &he) && !isRetryableStatus(he.Status) {
				return he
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

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if out == nil || len(bytes.TrimSpace(data)) == 0 {
				return nil
			}
			return json.Unmarshal(data, out)
		}
		if isRetryableStatus(resp.StatusCode) {
			lastErr = &HTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(data))}
			continue
		}
		var e struct {
			Error string `json:"error"`
		}
		msg := strings.TrimSpace(string(data))
		if json.Unmarshal(data, &e) == nil && e.Error != "" {
			msg = e.Error
		}
		return &HTTPError{Status: resp.StatusCode, Message: msg}
	}
	return fmt.Errorf("agentrunner %s %s (%s): %v", method, path, actorRef, lastErr)
}

func isRetryableStatus(code int) bool {
	return code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

func normalizeAtespace(ns string) string {
	ns = strings.TrimSpace(ns)
	if ns == "" {
		return DefaultAtespace
	}
	return ns
}

func normalizeHostname(host string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
}

func splitObjectRef(defaultAtespace, raw string) (string, string) {
	if ns, name, ok := strings.Cut(raw, "/"); ok && strings.TrimSpace(ns) != "" && strings.TrimSpace(name) != "" {
		return strings.TrimSpace(ns), strings.TrimSpace(name)
	}
	return defaultAtespace, raw
}

func validateCAFile(caFile string) error {
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return fmt.Errorf("reading CA bundle %s: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return fmt.Errorf("no valid PEM certificates in %s", caFile)
	}
	return nil
}

func buildDynamicTLSConfig(serverName, caFile, certFile string) (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		NextProtos: []string{"http/1.1"},
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading router CA %s: %v", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("router CA %s contains no valid PEM certificates", caFile)
		}
		cfg.RootCAs = pool
	}
	if certFile != "" {
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certFile, certFile)
			if err != nil {
				return nil, fmt.Errorf("loading router client cert %s: %v", certFile, err)
			}
			return &cert, nil
		}
	}
	return cfg, nil
}

type projectedTokenAuth struct {
	tokenFile          string
	requireTransportTS bool
}

func (p projectedTokenAuth) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	raw, err := os.ReadFile(p.tokenFile)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "reading token %s: %v", p.tokenFile, err)
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(raw))}, nil
}

func (p projectedTokenAuth) RequireTransportSecurity() bool {
	return p.requireTransportTS
}

type dynamicBundleTLS struct {
	serverName string
	caFile     string
}

func (d dynamicBundleTLS) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if d.serverName != "" {
		cfg.ServerName = d.serverName
	} else if host, _, err := net.SplitHostPort(authority); err == nil {
		cfg.ServerName = host
	}
	if d.caFile != "" {
		pemBytes, err := os.ReadFile(d.caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("reading CA bundle %s: %v", d.caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, nil, fmt.Errorf("no PEM certificates in %s", d.caFile)
		}
		cfg.RootCAs = pool
	}
	targetAuth := cfg.ServerName
	if targetAuth == "" {
		targetAuth = authority
	}
	return credentials.NewTLS(cfg).ClientHandshake(ctx, targetAuth, rawConn)
}

func (dynamicBundleTLS) ServerHandshake(net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("client-only TLS credentials")
}

func (d dynamicBundleTLS) Info() credentials.ProtocolInfo {
	return credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, ServerName: d.serverName}).Info()
}

func (d dynamicBundleTLS) Clone() credentials.TransportCredentials { return d }

func (dynamicBundleTLS) OverrideServerName(string) error {
	return errors.New("server name fixed at dial time")
}
