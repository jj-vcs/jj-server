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

package broker

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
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
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// CallerKind identifies the verified credential class.
type CallerKind string

const (
	// KindActor identifies a Substrate Actor authenticated via ES256 OIDC JWT.
	KindActor CallerKind = "actor"
	// KindServiceAccount identifies an allowlisted Kubernetes ServiceAccount verified via TokenReview.
	KindServiceAccount CallerKind = "serviceaccount"

	// OrchestratorSubstrate enables Substrate OIDC Actor JWT verification.
	OrchestratorSubstrate = "substrate"
	// OrchestratorK8s skips default ate-system OIDC discovery.
	OrchestratorK8s = "k8s"

	// DefaultActorIssuer is the Substrate OIDC IdP URL.
	DefaultActorIssuer = "https://idp.ate-system.svc"
	// DefaultActorAudience is the dedicated audience for subagent broker Actor JWTs.
	DefaultActorAudience = "jj-server-subagents"
	// DefaultActorCAFile is the Substrate ServiceDNS CA trust bundle mount path.
	DefaultActorCAFile = "/run/servicedns-ca/trust-bundle.pem"

	minJWKSRefetchInterval = 10 * time.Second
)

var (
	// ErrUnauthenticated indicates missing, malformed, expired, or invalid credentials.
	ErrUnauthenticated = errors.New("unauthenticated")
	// ErrForbidden indicates authenticated credentials lacking authorization.
	ErrForbidden = errors.New("forbidden")
)

// ParseOrchestratorMode validates ORCHESTRATOR_MODE ("substrate" or "k8s"; empty defaults to "substrate").
func ParseOrchestratorMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", OrchestratorSubstrate:
		return OrchestratorSubstrate, nil
	case OrchestratorK8s:
		return OrchestratorK8s, nil
	default:
		return "", fmt.Errorf("invalid orchestrator mode %q: expected %q or %q", raw, OrchestratorK8s, OrchestratorSubstrate)
	}
}

// IsSubstrateActorIssuer reports whether issuer points to a Substrate IdP in ate-system.
func IsSubstrateActorIssuer(issuer string) bool {
	trimmed := strings.TrimRight(strings.TrimSpace(issuer), "/")
	if trimmed == "" {
		return false
	}
	u, err := url.Parse(trimmed)
	host := ""
	if err == nil && u.Host != "" {
		host = strings.ToLower(u.Hostname())
	} else {
		host = strings.ToLower(strings.Split(strings.TrimPrefix(strings.TrimPrefix(trimmed, "https://"), "http://"), "/")[0])
		if i := strings.IndexByte(host, ':'); i >= 0 {
			host = host[:i]
		}
	}
	host = strings.TrimSuffix(host, ".")
	return host == "ate-system.svc" ||
		strings.HasSuffix(host, ".ate-system.svc") ||
		strings.HasSuffix(host, ".ate-system.svc.cluster.local")
}

// IsSubstrateCAFile reports whether path points to the Substrate ServiceDNS CA mount.
func IsSubstrateCAFile(path string) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return false
	}
	cleaned := filepath.Clean(trimmed)
	return cleaned == DefaultActorCAFile ||
		cleaned == "/run/servicedns-ca" ||
		strings.HasPrefix(cleaned, "/run/servicedns-ca/")
}

// CallerIdentity holds cryptographically verified caller attributes.
type CallerIdentity struct {
	Kind      CallerKind `json:"kind"`
	Subject   string     `json:"subject"`
	Atespace  string     `json:"atespace,omitempty"`
	ActorName string     `json:"actor_name,omitempty"`
	ActorUID  string     `json:"actor_uid"`
}

// VerifierConfig configures strict ES256 Actor JWT and optional K8s TokenReview verification.
type VerifierConfig struct {
	OrchestratorMode       string
	StrictStartup          bool
	ActorIssuer            string
	ActorAudience          string
	ActorCAFile            string
	TokenReviewURL         string
	TokenReviewCAFile      string
	OwnTokenFile           string
	ServiceAccountAudience string
	AllowedServiceAccounts []string
	Now                    func() time.Time
	HTTPClient             *http.Client
}

// Verifier verifies Substrate ES256 Actor JWTs and optional allowlisted Kubernetes ServiceAccount tokens.
type Verifier struct {
	cfg        VerifierConfig
	mode       string
	idpClient  *http.Client
	k8sClient  *http.Client
	allowedSAs map[string]struct{}

	mu          sync.Mutex
	keys        map[string]ecJWK
	keysFetched time.Time
	jwksURI     string
}

type ecJWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	pub *ecdsa.PublicKey
}

type actorJWTClaims struct {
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

// NewVerifier initializes a strict ES256 Actor JWT + optional K8s SA TokenReview verifier.
func NewVerifier(cfg VerifierConfig) (*Verifier, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	mode, err := ParseOrchestratorMode(cfg.OrchestratorMode)
	if err != nil {
		return nil, err
	}
	cfg.OrchestratorMode = mode
	cfg.ActorIssuer = strings.TrimRight(strings.TrimSpace(cfg.ActorIssuer), "/")
	cfg.ActorAudience = strings.TrimSpace(cfg.ActorAudience)
	cfg.ActorCAFile = strings.TrimSpace(cfg.ActorCAFile)
	cfg.TokenReviewURL = strings.TrimSpace(cfg.TokenReviewURL)
	cfg.TokenReviewCAFile = strings.TrimSpace(cfg.TokenReviewCAFile)
	cfg.OwnTokenFile = strings.TrimSpace(cfg.OwnTokenFile)
	cfg.ServiceAccountAudience = strings.TrimSpace(cfg.ServiceAccountAudience)

	if mode == OrchestratorK8s {
		if IsSubstrateActorIssuer(cfg.ActorIssuer) {
			cfg.ActorIssuer = ""
		}
		if IsSubstrateCAFile(cfg.ActorCAFile) {
			cfg.ActorCAFile = ""
		}
	}

	if cfg.ActorIssuer == "" && cfg.TokenReviewURL == "" {
		return nil, errors.New("verifier requires ActorIssuer or TokenReviewURL")
	}
	if cfg.ActorIssuer != "" && cfg.ActorAudience == "" {
		cfg.ActorAudience = DefaultActorAudience
	}
	if cfg.TokenReviewURL != "" && cfg.ServiceAccountAudience == "" {
		cfg.ServiceAccountAudience = cfg.ActorAudience
		if cfg.ServiceAccountAudience == "" {
			cfg.ServiceAccountAudience = DefaultActorAudience
		}
	}

	if cfg.HTTPClient == nil {
		if mode == OrchestratorSubstrate && strings.HasPrefix(strings.ToLower(cfg.ActorIssuer), "https://") && cfg.ActorCAFile == "" {
			return nil, errors.New("verifier requires ActorCAFile for HTTPS ActorIssuer")
		}
		if strings.HasPrefix(strings.ToLower(cfg.TokenReviewURL), "https://") && cfg.TokenReviewCAFile == "" {
			return nil, errors.New("verifier requires TokenReviewCAFile for HTTPS TokenReviewURL")
		}
		if cfg.StrictStartup && mode == OrchestratorSubstrate && cfg.ActorIssuer == "" {
			return nil, errors.New("verifier in substrate mode requires ActorIssuer")
		}
	}

	allowed := make(map[string]struct{}, len(cfg.AllowedServiceAccounts))
	for _, raw := range cfg.AllowedServiceAccounts {
		norm, err := normalizeServiceAccount(raw)
		if err != nil {
			return nil, err
		}
		if norm != "" {
			allowed[norm] = struct{}{}
		}
	}

	var idpClient *http.Client
	if cfg.ActorIssuer != "" {
		idpClient, err = httpClientWithCA(cfg.HTTPClient, cfg.ActorCAFile)
		if err != nil {
			return nil, err
		}
	}
	var k8sClient *http.Client
	if cfg.TokenReviewURL != "" {
		k8sClient, err = httpClientWithCA(cfg.HTTPClient, cfg.TokenReviewCAFile)
		if err != nil {
			return nil, err
		}
	}

	return &Verifier{
		cfg:        cfg,
		mode:       mode,
		idpClient:  idpClient,
		k8sClient:  k8sClient,
		allowedSAs: allowed,
		keys:       map[string]ecJWK{},
	}, nil
}

// VerifyAuthorizationHeader parses the Authorization header and verifies the bearer token.
func (v *Verifier) VerifyAuthorizationHeader(ctx context.Context, authHeader string) (CallerIdentity, error) {
	h := strings.TrimSpace(authHeader)
	if len(h) <= 7 || !strings.EqualFold(h[:7], "Bearer ") {
		return CallerIdentity{}, fmt.Errorf("%w: missing Authorization Bearer token", ErrUnauthenticated)
	}
	return v.VerifyToken(ctx, strings.TrimSpace(h[7:]))
}

// VerifyToken cryptographically verifies a Substrate ES256 Actor JWT or allowlisted K8s SA token.
func (v *Verifier) VerifyToken(ctx context.Context, token string) (CallerIdentity, error) {
	token = strings.TrimSpace(token)
	if token == "" || strings.EqualFold(token, "placeholder") || strings.EqualFold(token, "ate-egress-replace") {
		return CallerIdentity{}, fmt.Errorf("%w: empty or unreplaced bearer token", ErrUnauthenticated)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return CallerIdentity{}, fmt.Errorf("%w: malformed JWT structure", ErrUnauthenticated)
	}
	var unverified struct {
		Iss string `json:"iss"`
	}
	if payload, err := decodeBase64URL(parts[1]); err == nil {
		_ = json.Unmarshal(payload, &unverified)
	}
	if v.cfg.ActorIssuer != "" && strings.TrimRight(strings.TrimSpace(unverified.Iss), "/") == v.cfg.ActorIssuer {
		return v.verifyActorJWT(ctx, parts)
	}
	return v.verifyServiceAccount(ctx, token)
}

func (v *Verifier) verifyActorJWT(ctx context.Context, parts []string) (CallerIdentity, error) {
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	hb, err := decodeBase64URL(parts[0])
	if err != nil || json.Unmarshal(hb, &hdr) != nil {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT malformed header", ErrUnauthenticated)
	}
	// Strictly require ES256 for Substrate Actor JWTs.
	if hdr.Alg != "ES256" {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT unsupported alg %q (ES256 required)", ErrUnauthenticated, hdr.Alg)
	}
	key, err := v.resolveKey(ctx, hdr.Kid)
	if err != nil {
		return CallerIdentity{}, fmt.Errorf("%w: %v", ErrUnauthenticated, err)
	}
	if key.Alg != "" && key.Alg != "ES256" {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT JWK alg %q is not ES256", ErrUnauthenticated, key.Alg)
	}
	sig, err := decodeBase64URL(parts[2])
	if err != nil || len(sig) != 64 {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT invalid ES256 signature", ErrUnauthenticated)
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	r := new(big.Int).SetBytes(sig[:32])
	s := new(big.Int).SetBytes(sig[32:])
	if !ecdsa.Verify(key.pub, sum[:], r, s) {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT invalid ES256 signature", ErrUnauthenticated)
	}

	pb, err := decodeBase64URL(parts[1])
	if err != nil {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT malformed payload", ErrUnauthenticated)
	}
	var c actorJWTClaims
	if err := json.Unmarshal(pb, &c); err != nil {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT malformed claims", ErrUnauthenticated)
	}
	if strings.TrimRight(strings.TrimSpace(c.Iss), "/") != v.cfg.ActorIssuer {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT issuer %q is not trusted", ErrUnauthenticated, c.Iss)
	}
	if !audienceContains(c.Aud, v.cfg.ActorAudience) {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT audience lacks %q", ErrForbidden, v.cfg.ActorAudience)
	}

	now := v.cfg.Now().Unix()
	if c.Exp == 0 || now > c.Exp+30 {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT expired", ErrUnauthenticated)
	}
	if c.Nbf != 0 && now+30 < c.Nbf {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT not yet valid", ErrUnauthenticated)
	}
	if c.Actor == nil || strings.TrimSpace(c.Actor.Atespace) == "" ||
		strings.TrimSpace(c.Actor.ActorName) == "" || strings.TrimSpace(c.Actor.ActorUID) == "" {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT missing actor.ate.dev claims", ErrUnauthenticated)
	}
	atespace := strings.TrimSpace(c.Actor.Atespace)
	actorName := strings.TrimSpace(c.Actor.ActorName)
	actorUID := strings.TrimSpace(c.Actor.ActorUID)
	wantSub := "actor/" + atespace + "/" + actorName
	if strings.TrimSpace(c.Sub) != wantSub {
		return CallerIdentity{}, fmt.Errorf("%w: actor JWT sub %q does not match %q", ErrUnauthenticated, c.Sub, wantSub)
	}

	return CallerIdentity{
		Kind:      KindActor,
		Subject:   wantSub,
		Atespace:  atespace,
		ActorName: actorName,
		ActorUID:  actorUID,
	}, nil
}

func (v *Verifier) verifyServiceAccount(ctx context.Context, token string) (CallerIdentity, error) {
	if v.cfg.TokenReviewURL == "" {
		return CallerIdentity{}, fmt.Errorf("%w: token does not match trusted actor issuer and TokenReview is unconfigured", ErrUnauthenticated)
	}
	reqBody, err := json.Marshal(map[string]any{
		"apiVersion": "authentication.k8s.io/v1",
		"kind":       "TokenReview",
		"spec": map[string]any{
			"token":     token,
			"audiences": []string{v.cfg.ServiceAccountAudience},
		},
	})
	if err != nil {
		return CallerIdentity{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.cfg.TokenReviewURL, bytes.NewReader(reqBody))
	if err != nil {
		return CallerIdentity{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	if v.cfg.OwnTokenFile != "" {
		ownRaw, err := os.ReadFile(v.cfg.OwnTokenFile)
		if err != nil {
			return CallerIdentity{}, fmt.Errorf("%w: reading reviewer token: %v", ErrUnauthenticated, err)
		}
		ownTok := strings.TrimSpace(string(ownRaw))
		if ownTok == "" {
			return CallerIdentity{}, fmt.Errorf("%w: reviewer token file is empty", ErrUnauthenticated)
		}
		req.Header.Set("Authorization", "Bearer "+ownTok)
	}

	resp, err := v.k8sClient.Do(req)
	if err != nil {
		return CallerIdentity{}, fmt.Errorf("%w: TokenReview request failed: %v", ErrUnauthenticated, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return CallerIdentity{}, fmt.Errorf("%w: TokenReview HTTP %d", ErrUnauthenticated, resp.StatusCode)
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
		return CallerIdentity{}, fmt.Errorf("%w: TokenReview decode: %v", ErrUnauthenticated, err)
	}
	if !tr.Status.Authenticated {
		return CallerIdentity{}, fmt.Errorf("%w: TokenReview rejected token: %s", ErrUnauthenticated, tr.Status.Error)
	}
	if len(tr.Status.Audiences) > 0 && !slices.Contains(tr.Status.Audiences, v.cfg.ServiceAccountAudience) {
		return CallerIdentity{}, fmt.Errorf("%w: TokenReview audiences %v lack %q", ErrForbidden, tr.Status.Audiences, v.cfg.ServiceAccountAudience)
	}
	user := strings.TrimSpace(tr.Status.User.Username)
	if _, ok := v.allowedSAs[user]; !ok {
		return CallerIdentity{}, fmt.Errorf("%w: service account %q is not allowlisted", ErrForbidden, user)
	}
	return CallerIdentity{
		Kind:     KindServiceAccount,
		Subject:  user,
		ActorUID: user,
	}, nil
}

func (v *Verifier) resolveKey(ctx context.Context, kid string) (ecJWK, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if k, ok := v.keys[kid]; ok && v.cfg.Now().Sub(v.keysFetched) < time.Hour {
		return k, nil
	}
	if !v.keysFetched.IsZero() && v.cfg.Now().Sub(v.keysFetched) < minJWKSRefetchInterval {
		if k, ok := v.keys[kid]; ok {
			return k, nil
		}
		return ecJWK{}, fmt.Errorf("actor JWT unknown kid %q", kid)
	}
	if err := v.fetchKeysLocked(ctx); err != nil {
		return ecJWK{}, err
	}
	if k, ok := v.keys[kid]; ok {
		return k, nil
	}
	return ecJWK{}, fmt.Errorf("actor JWT unknown kid %q", kid)
}

func (v *Verifier) fetchKeysLocked(ctx context.Context) error {
	if v.jwksURI == "" {
		var disc struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		discURL := v.cfg.ActorIssuer + "/.well-known/openid-configuration"
		if err := fetchJSON(ctx, v.idpClient, discURL, &disc); err != nil {
			return fmt.Errorf("actor JWT discovery: %v", err)
		}
		if strings.TrimRight(strings.TrimSpace(disc.Issuer), "/") != v.cfg.ActorIssuer {
			return fmt.Errorf("actor JWT discovery issuer %q != %q", disc.Issuer, v.cfg.ActorIssuer)
		}
		if strings.TrimSpace(disc.JWKSURI) == "" {
			return errors.New("actor JWT discovery omitted jwks_uri")
		}
		v.jwksURI = disc.JWKSURI
	}

	var set struct {
		Keys []ecJWK `json:"keys"`
	}
	if err := fetchJSON(ctx, v.idpClient, v.jwksURI, &set); err != nil {
		return fmt.Errorf("actor JWT fetch JWKS: %v", err)
	}
	keys := make(map[string]ecJWK, len(set.Keys))
	for _, k := range set.Keys {
		if err := k.parseP256(); err != nil {
			continue
		}
		keys[k.Kid] = k
	}
	if len(keys) == 0 {
		return errors.New("actor JWT JWKS contained zero supported ES256 signing keys")
	}
	v.keys = keys
	v.keysFetched = v.cfg.Now()
	return nil
}

func (k *ecJWK) parseP256() error {
	if k.Kty != "EC" || k.Crv != "P-256" {
		return fmt.Errorf("unsupported JWK %s/%s", k.Kty, k.Crv)
	}
	x, err1 := decodeBase64URL(k.X)
	y, err2 := decodeBase64URL(k.Y)
	if err1 != nil || err2 != nil {
		return errors.New("invalid EC coordinates")
	}
	pk := &ecdsa.PublicKey{
		Curve: elliptic.P256(),
		X:     new(big.Int).SetBytes(x),
		Y:     new(big.Int).SetBytes(y),
	}
	if !pk.Curve.IsOnCurve(pk.X, pk.Y) {
		return errors.New("EC point not on P-256 curve")
	}
	k.pub = pk
	return nil
}

func fetchJSON(ctx context.Context, client *http.Client, targetURL string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", targetURL, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(dst)
}

func normalizeServiceAccount(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if strings.HasPrefix(s, "system:serviceaccount:") {
		parts := strings.Split(strings.TrimPrefix(s, "system:serviceaccount:"), ":")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return "", fmt.Errorf("invalid service account %q", raw)
		}
		return s, nil
	}
	parts := strings.Split(s, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", fmt.Errorf("invalid service account %q: want <namespace>/<name>", raw)
	}
	return "system:serviceaccount:" + parts[0] + ":" + parts[1], nil
}

func httpClientWithCA(base *http.Client, caFile string) (*http.Client, error) {
	if base != nil {
		return base, nil
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("reading CA bundle %s: %v", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no PEM certificates found in %s", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}, nil
}

func decodeBase64URL(s string) ([]byte, error) {
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.URLEncoding.DecodeString(s)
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
