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

// Package auth verifies bazel-build callers: Substrate actor JWTs issued by
// ate-idp-server (audience `jj-server`) and Kubernetes ServiceAccount tokens
// checked with the TokenReview API, the same two paths jj-server accepts.
package auth

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Kind classifies a verified caller.
type Kind string

const (
	// KindActor is a Substrate actor that called through atenet-egress.
	KindActor Kind = "actor"
	// KindServiceAccount is an in-cluster workload with a projected token.
	KindServiceAccount Kind = "serviceaccount"
	// KindAnonymous is only produced in permissive mode for local rehearsals.
	KindAnonymous Kind = "anonymous"
)

// Identity is a verified caller.
type Identity struct {
	Kind Kind
	// Subject is `actor/<atespace>/<name>` for actors and
	// `system:serviceaccount:<ns>:<name>` for ServiceAccounts.
	Subject string
	// ActorUID is the `actor.ate.dev.actorUID` claim for actors.
	ActorUID string
}

// Key returns the concurrency key: one build at a time per Key.
func (i Identity) Key() string { return string(i.Kind) + ":" + i.Subject }

// Config configures a Verifier.
type Config struct {
	// ActorIssuer is the trusted actor JWT issuer, `https://idp.ate-system.svc`.
	ActorIssuer string
	// ActorAudience is the required audience, `jj-server`.
	ActorAudience string
	// ActorCAFile is the PEM bundle that signs the issuer's serving certificate.
	ActorCAFile string
	// TokenReviewURL is the Kubernetes TokenReview endpoint.
	TokenReviewURL string
	// TokenReviewCAFile is the Kubernetes API server CA bundle.
	TokenReviewCAFile string
	// OwnTokenFile authenticates bazel-build to the TokenReview API.
	OwnTokenFile string
	// ServiceAccountAudience is the audience a caller's projected token must hold.
	ServiceAccountAudience string
	// AllowedServiceAccounts lists `<namespace>/<name>` entries.
	AllowedServiceAccounts []string
	// Permissive accepts missing tokens as KindAnonymous. Never set in a cluster.
	Permissive bool
	// Now overrides the clock in tests.
	Now func() time.Time
	// HTTPClient overrides the client for both the IdP and TokenReview.
	HTTPClient *http.Client
}

// Verifier verifies bearer tokens.
type Verifier struct {
	cfg        Config
	idpClient  *http.Client
	k8sClient  *http.Client
	allowedSAs map[string]bool

	mu          sync.Mutex
	keys        map[string]jwk
	keysFetched time.Time
	jwksURI     string
}

// NewVerifier builds a Verifier from cfg.
func NewVerifier(cfg Config) (*Verifier, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	v := &Verifier{cfg: cfg, allowedSAs: map[string]bool{}, keys: map[string]jwk{}}
	for _, sa := range cfg.AllowedServiceAccounts {
		sa = strings.TrimSpace(sa)
		if sa == "" {
			continue
		}
		parts := strings.SplitN(sa, "/", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("auth: allowed service account %q is not <namespace>/<name>", sa)
		}
		v.allowedSAs["system:serviceaccount:"+parts[0]+":"+parts[1]] = true
	}
	var err error
	if v.idpClient, err = httpClientWithCA(cfg.HTTPClient, cfg.ActorCAFile); err != nil {
		return nil, err
	}
	if v.k8sClient, err = httpClientWithCA(cfg.HTTPClient, cfg.TokenReviewCAFile); err != nil {
		return nil, err
	}
	return v, nil
}

func httpClientWithCA(base *http.Client, caFile string) (*http.Client, error) {
	if base != nil {
		return base, nil
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("auth: read CA %s: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("auth: no certificates in %s", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}, nil
}

// Verify checks a raw bearer token.
func (v *Verifier) Verify(ctx context.Context, token string) (Identity, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		if v.cfg.Permissive {
			return Identity{Kind: KindAnonymous, Subject: "anonymous"}, nil
		}
		return Identity{}, errors.New("missing bearer token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Identity{}, errors.New("malformed bearer token")
	}
	var unverified struct {
		Iss string `json:"iss"`
	}
	if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
		_ = json.Unmarshal(payload, &unverified)
	}
	if v.cfg.ActorIssuer != "" && unverified.Iss == v.cfg.ActorIssuer {
		return v.verifyActor(ctx, parts)
	}
	return v.verifyServiceAccount(ctx, token)
}

type actorClaims struct {
	Iss   string          `json:"iss"`
	Sub   string          `json:"sub"`
	Aud   json.RawMessage `json:"aud"`
	Exp   int64           `json:"exp"`
	Nbf   int64           `json:"nbf"`
	Actor *struct {
		Atespace  string `json:"atespace"`
		ActorName string `json:"actorName"`
		ActorUID  string `json:"actorUID"`
	} `json:"actor.ate.dev"`
}

func (v *Verifier) verifyActor(ctx context.Context, parts []string) (Identity, error) {
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	hb, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || json.Unmarshal(hb, &hdr) != nil {
		return Identity{}, errors.New("actor JWT: malformed header")
	}
	key, err := v.key(ctx, hdr.Kid)
	if err != nil {
		return Identity{}, err
	}
	if key.Alg != "" && key.Alg != hdr.Alg {
		return Identity{}, fmt.Errorf("actor JWT: alg %q does not match key alg %q", hdr.Alg, key.Alg)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Identity{}, errors.New("actor JWT: malformed signature")
	}
	if err := verifySignature(hdr.Alg, key.pub, []byte(parts[0]+"."+parts[1]), sig); err != nil {
		return Identity{}, err
	}
	pb, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Identity{}, errors.New("actor JWT: malformed payload")
	}
	var c actorClaims
	if err := json.Unmarshal(pb, &c); err != nil {
		return Identity{}, errors.New("actor JWT: malformed claims")
	}
	if c.Iss != v.cfg.ActorIssuer {
		return Identity{}, fmt.Errorf("actor JWT: issuer %q is not trusted", c.Iss)
	}
	if !audienceContains(c.Aud, v.cfg.ActorAudience) {
		return Identity{}, fmt.Errorf("actor JWT: audience does not contain %q", v.cfg.ActorAudience)
	}
	now := v.cfg.Now().Unix()
	// 30 s of leeway covers clock skew between nodes; Substrate already
	// backdates nbf by five minutes.
	if c.Exp == 0 || now > c.Exp+30 {
		return Identity{}, errors.New("actor JWT: expired")
	}
	if c.Nbf != 0 && now+30 < c.Nbf {
		return Identity{}, errors.New("actor JWT: not yet valid")
	}
	if !strings.HasPrefix(c.Sub, "actor/") {
		return Identity{}, fmt.Errorf("actor JWT: subject %q is not an actor", c.Sub)
	}
	if c.Actor == nil || c.Actor.Atespace == "" || c.Actor.ActorName == "" || c.Actor.ActorUID == "" {
		return Identity{}, errors.New("actor JWT: missing actor.ate.dev claim")
	}
	if want := "actor/" + c.Actor.Atespace + "/" + c.Actor.ActorName; c.Sub != want {
		return Identity{}, fmt.Errorf("actor JWT: subject %q does not match actor.ate.dev %q", c.Sub, want)
	}
	return Identity{Kind: KindActor, Subject: c.Sub, ActorUID: c.Actor.ActorUID}, nil
}

func audienceContains(raw json.RawMessage, want string) bool {
	var one string
	if json.Unmarshal(raw, &one) == nil {
		return one == want
	}
	var many []string
	if json.Unmarshal(raw, &many) == nil {
		return slices.Contains(many, want)
	}
	return false
}

func verifySignature(alg string, pub crypto.PublicKey, signed, sig []byte) error {
	sum := sha256.Sum256(signed)
	switch alg {
	case "RS256":
		k, ok := pub.(*rsa.PublicKey)
		if !ok {
			return errors.New("actor JWT: RS256 token with a non-RSA key")
		}
		if err := rsa.VerifyPKCS1v15(k, crypto.SHA256, sum[:], sig); err != nil {
			return errors.New("actor JWT: bad signature")
		}
		return nil
	case "ES256":
		k, ok := pub.(*ecdsa.PublicKey)
		if !ok || len(sig) != 64 {
			return errors.New("actor JWT: bad ES256 signature")
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(k, sum[:], r, s) {
			return errors.New("actor JWT: bad signature")
		}
		return nil
	}
	return fmt.Errorf("actor JWT: unsupported alg %q", alg)
}

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	N   string `json:"n"`
	E   string `json:"e"`
	pub crypto.PublicKey
}

func (k *jwk) parse() error {
	switch k.Kty {
	case "EC":
		if k.Crv != "P-256" {
			return fmt.Errorf("unsupported curve %q", k.Crv)
		}
		x, err1 := base64.RawURLEncoding.DecodeString(k.X)
		y, err2 := base64.RawURLEncoding.DecodeString(k.Y)
		if err1 != nil || err2 != nil {
			return errors.New("bad EC coordinates")
		}
		pk := &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
		if !pk.Curve.IsOnCurve(pk.X, pk.Y) {
			return errors.New("EC point not on curve")
		}
		k.pub = pk
	case "RSA":
		n, err1 := base64.RawURLEncoding.DecodeString(k.N)
		e, err2 := base64.RawURLEncoding.DecodeString(k.E)
		if err1 != nil || err2 != nil || len(e) > 4 {
			return errors.New("bad RSA parameters")
		}
		k.pub = &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(new(big.Int).SetBytes(e).Int64())}
	default:
		return fmt.Errorf("unsupported kty %q", k.Kty)
	}
	return nil
}

// minRefetch rate-limits key set fetches for unknown kids.
const minRefetch = 10 * time.Second

func (v *Verifier) key(ctx context.Context, kid string) (jwk, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if k, ok := v.keys[kid]; ok && v.cfg.Now().Sub(v.keysFetched) < time.Hour {
		return k, nil
	}
	if !v.keysFetched.IsZero() && v.cfg.Now().Sub(v.keysFetched) < minRefetch {
		if k, ok := v.keys[kid]; ok {
			return k, nil
		}
		return jwk{}, fmt.Errorf("actor JWT: unknown kid %q", kid)
	}
	if err := v.fetchKeysLocked(ctx); err != nil {
		return jwk{}, err
	}
	if k, ok := v.keys[kid]; ok {
		return k, nil
	}
	return jwk{}, fmt.Errorf("actor JWT: unknown kid %q", kid)
}

func (v *Verifier) fetchKeysLocked(ctx context.Context) error {
	if v.jwksURI == "" {
		var disc struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		if err := getJSON(ctx, v.idpClient, strings.TrimRight(v.cfg.ActorIssuer, "/")+"/.well-known/openid-configuration", &disc); err != nil {
			return fmt.Errorf("actor JWT: discovery: %w", err)
		}
		if disc.Issuer != v.cfg.ActorIssuer {
			return fmt.Errorf("actor JWT: discovery issuer %q does not match %q", disc.Issuer, v.cfg.ActorIssuer)
		}
		v.jwksURI = disc.JWKSURI
	}
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := getJSON(ctx, v.idpClient, v.jwksURI, &set); err != nil {
		return fmt.Errorf("actor JWT: fetch JWKS: %w", err)
	}
	keys := map[string]jwk{}
	for _, k := range set.Keys {
		if err := k.parse(); err != nil {
			continue
		}
		keys[k.Kid] = k
	}
	v.keys = keys
	v.keysFetched = v.cfg.Now()
	return nil
}

func getJSON(ctx context.Context, c *http.Client, url string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", url, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(dst)
}

func (v *Verifier) verifyServiceAccount(ctx context.Context, token string) (Identity, error) {
	if v.cfg.TokenReviewURL == "" {
		return Identity{}, errors.New("service account tokens are not accepted: no TokenReview endpoint")
	}
	own, err := os.ReadFile(v.cfg.OwnTokenFile)
	if err != nil {
		return Identity{}, fmt.Errorf("TokenReview: read own token: %w", err)
	}
	body, _ := json.Marshal(map[string]any{
		"apiVersion": "authentication.k8s.io/v1",
		"kind":       "TokenReview",
		"spec": map[string]any{
			"token":     token,
			"audiences": []string{v.cfg.ServiceAccountAudience},
		},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.cfg.TokenReviewURL, bytes.NewReader(body))
	if err != nil {
		return Identity{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(own)))
	resp, err := v.k8sClient.Do(req)
	if err != nil {
		return Identity{}, fmt.Errorf("TokenReview: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return Identity{}, fmt.Errorf("TokenReview: HTTP %d", resp.StatusCode)
	}
	var tr struct {
		Status struct {
			Authenticated bool     `json:"authenticated"`
			Audiences     []string `json:"audiences"`
			Error         string   `json:"error"`
			User          struct {
				Username string `json:"username"`
			} `json:"user"`
		} `json:"status"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tr); err != nil {
		return Identity{}, fmt.Errorf("TokenReview: decode: %w", err)
	}
	if !tr.Status.Authenticated {
		return Identity{}, fmt.Errorf("TokenReview: not authenticated: %s", tr.Status.Error)
	}
	if len(tr.Status.Audiences) > 0 && !slices.Contains(tr.Status.Audiences, v.cfg.ServiceAccountAudience) {
		return Identity{}, fmt.Errorf("TokenReview: audiences %v lack %q", tr.Status.Audiences, v.cfg.ServiceAccountAudience)
	}
	user := tr.Status.User.Username
	if !v.allowedSAs[user] {
		return Identity{}, fmt.Errorf("service account %q is not allowed", user)
	}
	return Identity{Kind: KindServiceAccount, Subject: user}, nil
}

type identityKey struct{}

// FromContext returns the verified caller stored by the interceptor.
func FromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityKey{}).(Identity)
	return id, ok
}

// WithIdentity stores id in ctx; tests use it to call handlers directly.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// UnaryInterceptor verifies `authorization: Bearer <token>` on every RPC
// except the gRPC health service.
func (v *Verifier) UnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
		return handler(ctx, req)
	}
	token := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("authorization"); len(vals) > 0 {
			h := vals[0]
			if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
				token = h[7:]
			} else if !v.cfg.Permissive {
				return nil, status.Error(codes.Unauthenticated, "authorization header must be a bearer token")
			}
		}
	}
	// M3's jj-lite client sends a fixed placeholder that atenet-egress replaces;
	// it only reaches bazel-build directly in permissive local rehearsals.
	if v.cfg.Permissive && token == "placeholder" {
		token = ""
	}
	id, err := v.Verify(ctx, token)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	return handler(WithIdentity(ctx, id), req)
}
