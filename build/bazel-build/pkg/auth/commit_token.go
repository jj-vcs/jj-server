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

package auth

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// CommitTokenPrefix identifies commit-scoped read-only credentials shared with jj-server.
	CommitTokenPrefix = "jjscs1."
	// CommitTokenVersion is the wire schema version for jjscs1 tokens.
	CommitTokenVersion uint8 = 1
	// MinCommitTokenSecretBytes enforces at least 128-bit HMAC keys.
	MinCommitTokenSecretBytes = 16
	// MaxCommitTokenTTL bounds commit-scoped token lifetimes.
	MaxCommitTokenTTL = 24 * time.Hour
	// commitTokenClockLeeway allows minor clock skew on iat validation.
	commitTokenClockLeeway = 60 * time.Second
)

// CommitTokenClaims is the signed JSON payload of a jjscs1 commit-scoped read-only token.
// Field order intentionally matches Rust `jj-server/src/auth/commit_token.rs` for
// deterministic cross-language serialization.
type CommitTokenClaims struct {
	V            uint8  `json:"v"`
	ProjectID    string `json:"project_id"`
	CommitID     string `json:"commit_id"`
	BaseTreeID   string `json:"base_tree_id,omitempty"`
	BaseCommitID string `json:"base_commit_id,omitempty"`
	IAT          int64  `json:"iat"`
	EXP          int64  `json:"exp"`
	ISS          string `json:"iss"`
	SUB          string `json:"sub"`
}

// CommitTokenRequest describes the immutable commit scope for a minted builder credential.
// BaseTreeID or BaseCommitID may be set to authorize incremental `Checkout(from_tree_id=...)`
// from a warm builder base commit without granting read access to any other tree.
type CommitTokenRequest struct {
	ProjectID    string
	CommitID     string
	BaseTreeID   string
	BaseCommitID string
}

// CommitTokenMinter mints single-commit read-only credentials for builder runs.
type CommitTokenMinter interface {
	MintCommitToken(ctx context.Context, req CommitTokenRequest) (string, error)
}

// HMACCommitTokenMinter mints and verifies jjscs1 HMAC-SHA256 tokens locally using
// the shared secret configured on both jj-server and bazel-build.
type HMACCommitTokenMinter struct {
	secret  []byte
	ttl     time.Duration
	subject string
	// Now optionally overrides the clock in tests.
	Now func() time.Time
}

// NewHMACCommitTokenMinter builds a local HMAC-SHA256 commit-scoped token minter.
func NewHMACCommitTokenMinter(secret []byte, ttl time.Duration, subject string) (*HMACCommitTokenMinter, error) {
	if len(secret) < MinCommitTokenSecretBytes {
		return nil, fmt.Errorf("commit token secret must be at least %d bytes, got %d", MinCommitTokenSecretBytes, len(secret))
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	if ttl > MaxCommitTokenTTL {
		return nil, fmt.Errorf("commit token ttl %s exceeds maximum %s", ttl, MaxCommitTokenTTL)
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &HMACCommitTokenMinter{
		secret:  cp,
		ttl:     ttl,
		subject: strings.TrimSpace(subject),
	}, nil
}

// NewHMACCommitTokenMinterFromFile reads the trimmed secret from path.
func NewHMACCommitTokenMinterFromFile(path string, ttl time.Duration, subject string) (*HMACCommitTokenMinter, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read commit token secret %s: %w", path, err)
	}
	trimmed := strings.TrimSpace(string(raw))
	return NewHMACCommitTokenMinter([]byte(trimmed), ttl, subject)
}

func (m *HMACCommitTokenMinter) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func validateCommitTokenProject(projectID string) (string, error) {
	p := strings.TrimSpace(projectID)
	if p == "" || strings.Contains(p, "/") {
		return "", fmt.Errorf("invalid project_id %q", projectID)
	}
	for _, r := range p {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("invalid project_id %q: contains control char", projectID)
		}
	}
	return p, nil
}

func validateCommitTokenOID(field, raw string) (string, error) {
	s := strings.TrimSpace(raw)
	decoded, err := hex.DecodeString(s)
	if err != nil {
		return "", fmt.Errorf("invalid %s hex %q: %w", field, raw, err)
	}
	if len(decoded) != 20 && len(decoded) != 32 {
		return "", fmt.Errorf("%s decoded length %d must be 20 (SHA-1) or 32 (SHA-256) bytes", field, len(decoded))
	}
	return hex.EncodeToString(decoded), nil
}

// MintCommitToken mints a read-only bearer token scoped strictly to req.ProjectID / req.CommitID.
func (m *HMACCommitTokenMinter) MintCommitToken(_ context.Context, req CommitTokenRequest) (string, error) {
	return m.MintCommitTokenAt(req, m.now())
}

// MintCommitTokenAt mints a deterministic token at a specific timestamp (used in tests).
func (m *HMACCommitTokenMinter) MintCommitTokenAt(req CommitTokenRequest, now time.Time) (string, error) {
	proj, err := validateCommitTokenProject(req.ProjectID)
	if err != nil {
		return "", err
	}
	commitNorm, err := validateCommitTokenOID("commit_id", req.CommitID)
	if err != nil {
		return "", err
	}
	var baseTreeNorm string
	if strings.TrimSpace(req.BaseTreeID) != "" {
		baseTreeNorm, err = validateCommitTokenOID("base_tree_id", req.BaseTreeID)
		if err != nil {
			return "", err
		}
		if len(baseTreeNorm) != len(commitNorm) {
			return "", errors.New("base_tree_id hash length must match commit_id")
		}
	}
	var baseCommitNorm string
	if strings.TrimSpace(req.BaseCommitID) != "" {
		baseCommitNorm, err = validateCommitTokenOID("base_commit_id", req.BaseCommitID)
		if err != nil {
			return "", err
		}
		if len(baseCommitNorm) != len(commitNorm) {
			return "", errors.New("base_commit_id hash length must match commit_id")
		}
	}

	sub := m.subject
	if sub == "" {
		sub = fmt.Sprintf("commit-scope/%s/%s", proj, commitNorm)
	}
	nowUnix := now.Unix()
	ttlSecs := int64(m.ttl / time.Second)
	if ttlSecs <= 0 {
		ttlSecs = 1
	}

	claims := CommitTokenClaims{
		V:            CommitTokenVersion,
		ProjectID:    proj,
		CommitID:     commitNorm,
		BaseTreeID:   baseTreeNorm,
		BaseCommitID: baseCommitNorm,
		IAT:          nowUnix,
		EXP:          nowUnix + ttlSecs,
		ISS:          "jj-server",
		SUB:          sub,
	}
	payloadJSON, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("marshal commit token claims: %w", err)
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(payloadJSON)
	signingInput := CommitTokenPrefix + payloadB64

	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(signingInput))
	sigB64 := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	return signingInput + "." + sigB64, nil
}

// VerifyCommitToken verifies signature, structure, claims, and expiration of a jjscs1 token.
func (m *HMACCommitTokenMinter) VerifyCommitToken(token string) (CommitTokenClaims, error) {
	return m.VerifyCommitTokenAt(token, m.now())
}

// VerifyCommitTokenAt verifies a jjscs1 token at the supplied wall-clock time.
func (m *HMACCommitTokenMinter) VerifyCommitTokenAt(token string, now time.Time) (CommitTokenClaims, error) {
	if !strings.HasPrefix(token, CommitTokenPrefix) {
		return CommitTokenClaims{}, errors.New("malformed commit-scoped token prefix")
	}
	rest := strings.TrimPrefix(token, CommitTokenPrefix)
	payloadB64, sigB64, ok := strings.Cut(rest, ".")
	if !ok || payloadB64 == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return CommitTokenClaims{}, errors.New("malformed commit-scoped token segments")
	}

	gotSig, err := base64.RawURLEncoding.Strict().DecodeString(sigB64)
	if err != nil {
		return CommitTokenClaims{}, fmt.Errorf("decode commit-scoped token signature: %w", err)
	}
	signingInput := CommitTokenPrefix + payloadB64
	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(signingInput))
	if !hmac.Equal(gotSig, mac.Sum(nil)) {
		return CommitTokenClaims{}, errors.New("commit-scoped token signature mismatch")
	}

	payloadJSON, err := base64.RawURLEncoding.Strict().DecodeString(payloadB64)
	if err != nil {
		return CommitTokenClaims{}, fmt.Errorf("decode commit-scoped token payload: %w", err)
	}
	var claims CommitTokenClaims
	if err := json.Unmarshal(payloadJSON, &claims); err != nil {
		return CommitTokenClaims{}, fmt.Errorf("unmarshal commit-scoped token claims: %w", err)
	}
	if claims.V != CommitTokenVersion {
		return CommitTokenClaims{}, fmt.Errorf("unsupported commit-scoped token version %d", claims.V)
	}
	if _, err := validateCommitTokenProject(claims.ProjectID); err != nil {
		return CommitTokenClaims{}, err
	}
	commitNorm, err := validateCommitTokenOID("commit_id", claims.CommitID)
	if err != nil {
		return CommitTokenClaims{}, err
	}
	claims.CommitID = commitNorm
	if claims.BaseTreeID != "" {
		baseNorm, err := validateCommitTokenOID("base_tree_id", claims.BaseTreeID)
		if err != nil {
			return CommitTokenClaims{}, err
		}
		if len(baseNorm) != len(commitNorm) {
			return CommitTokenClaims{}, errors.New("base_tree_id length mismatch")
		}
		claims.BaseTreeID = baseNorm
	}
	if claims.BaseCommitID != "" {
		baseCommitNorm, err := validateCommitTokenOID("base_commit_id", claims.BaseCommitID)
		if err != nil {
			return CommitTokenClaims{}, err
		}
		if len(baseCommitNorm) != len(commitNorm) {
			return CommitTokenClaims{}, errors.New("base_commit_id length mismatch")
		}
		claims.BaseCommitID = baseCommitNorm
	}

	nowUnix := now.Unix()
	if claims.EXP <= nowUnix {
		return CommitTokenClaims{}, errors.New("commit-scoped token expired")
	}
	if claims.IAT > nowUnix+int64(commitTokenClockLeeway/time.Second) {
		return CommitTokenClaims{}, errors.New("commit-scoped token issued in the future")
	}
	if claims.EXP-claims.IAT > int64(MaxCommitTokenTTL/time.Second) {
		return CommitTokenClaims{}, errors.New("commit-scoped token TTL exceeds maximum")
	}
	return claims, nil
}

// AdminCommitTokenMinter mints commit-scoped credentials by calling jj-server's
// `POST /admin/commit-token` endpoint authenticated with bazel-build's projected SA token.
type AdminCommitTokenMinter struct {
	AdminURL string
	Token    *FileTokenCredentials
	TTL      time.Duration
	Client   *http.Client
}

// NewAdminCommitTokenMinter constructs an AdminCommitTokenMinter trusting caFile if set.
func NewAdminCommitTokenMinter(adminURL, caFile, tokenFile string, ttl time.Duration) (*AdminCommitTokenMinter, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("jj-server admin CA %s: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("jj-server admin CA %s: no certificates", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	m := &AdminCommitTokenMinter{
		AdminURL: strings.TrimRight(adminURL, "/"),
		TTL:      ttl,
		Client:   &http.Client{Transport: tr, Timeout: 10 * time.Second},
	}
	if tokenFile != "" {
		m.Token = &FileTokenCredentials{Path: tokenFile, RequireTLS: strings.HasPrefix(adminURL, "https://")}
	}
	return m, nil
}

// MintCommitToken requests a commit-scoped token from jj-server's admin HTTP endpoint.
func (a *AdminCommitTokenMinter) MintCommitToken(ctx context.Context, req CommitTokenRequest) (string, error) {
	payload := struct {
		ProjectID    string `json:"project_id"`
		CommitID     string `json:"commit_id"`
		BaseTreeID   string `json:"base_tree_id,omitempty"`
		BaseCommitID string `json:"base_commit_id,omitempty"`
		TTLSeconds   uint64 `json:"ttl_seconds,omitempty"`
	}{
		ProjectID:    req.ProjectID,
		CommitID:     req.CommitID,
		BaseTreeID:   req.BaseTreeID,
		BaseCommitID: req.BaseCommitID,
	}
	if a.TTL > 0 {
		payload.TTLSeconds = uint64(a.TTL / time.Second)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.AdminURL+"/admin/commit-token", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if a.Token != nil {
		tok, err := a.Token.Token()
		if err != nil {
			return "", fmt.Errorf("read SA token for /admin/commit-token: %w", err)
		}
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := a.Client.Do(httpReq)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("jj-server /admin/commit-token HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return "", fmt.Errorf("decode /admin/commit-token response: %w", err)
	}
	if !strings.HasPrefix(out.Token, CommitTokenPrefix) {
		return "", errors.New("jj-server returned empty or invalid commit-scoped token")
	}
	return out.Token, nil
}
