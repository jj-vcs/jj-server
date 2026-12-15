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
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

type signer struct {
	kid string
	alg string
	ec  *ecdsa.PrivateKey
	rsa *rsa.PrivateKey
}

func (s signer) jwk() map[string]string {
	if s.ec != nil {
		return map[string]string{"kty": "EC", "kid": s.kid, "alg": "ES256", "crv": "P-256", "use": "sig",
			"x": b64(s.ec.X.FillBytes(make([]byte, 32))), "y": b64(s.ec.Y.FillBytes(make([]byte, 32)))}
	}
	return map[string]string{"kty": "RSA", "kid": s.kid, "alg": "RS256", "use": "sig",
		"n": b64(s.rsa.N.Bytes()), "e": b64(big.NewInt(int64(s.rsa.E)).Bytes())}
}

func (s signer) sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	h, _ := json.Marshal(map[string]string{"typ": "JWT", "alg": s.alg, "kid": s.kid})
	p, _ := json.Marshal(claims)
	signed := b64(h) + "." + b64(p)
	sum := sha256.Sum256([]byte(signed))
	var sig []byte
	if s.ec != nil {
		r, ss, err := ecdsa.Sign(rand.Reader, s.ec, sum[:])
		if err != nil {
			t.Fatal(err)
		}
		sig = append(r.FillBytes(make([]byte, 32)), ss.FillBytes(make([]byte, 32))...)
	} else {
		var err error
		sig, err = rsa.SignPKCS1v15(rand.Reader, s.rsa, crypto.SHA256, sum[:])
		if err != nil {
			t.Fatal(err)
		}
	}
	return signed + "." + b64(sig)
}

type idp struct {
	srv       *httptest.Server
	keys      atomic.Value // []map[string]string
	jwksHits  atomic.Int64
	issuerURL string
}

func newIdP(t *testing.T, keys ...signer) *idp {
	t.Helper()
	i := &idp{}
	set := []map[string]string{}
	for _, k := range keys {
		set = append(set, k.jwk())
	}
	i.keys.Store(set)
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": i.issuerURL, "jwks_uri": i.issuerURL + "/openid/v1/jwks"})
	})
	mux.HandleFunc("/openid/v1/jwks", func(w http.ResponseWriter, _ *http.Request) {
		i.jwksHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": i.keys.Load()})
	})
	i.srv = httptest.NewTLSServer(mux)
	i.issuerURL = i.srv.URL
	t.Cleanup(i.srv.Close)
	return i
}

func actorClaimsFor(iss, atespace, name string, exp time.Time) map[string]any {
	return map[string]any{
		"iss": iss, "sub": "actor/" + atespace + "/" + name, "aud": []string{"jj-server"},
		"exp": exp.Unix(), "nbf": exp.Add(-20 * time.Minute).Unix(), "iat": exp.Add(-15 * time.Minute).Unix(), "jti": "j1",
		"actor.ate.dev": map[string]string{"atespace": atespace, "actorName": name, "actorUID": "uid-" + name},
	}
}

func newECSigner(t *testing.T, kid string) signer {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return signer{kid: kid, alg: "ES256", ec: k}
}

func newRSASigner(t *testing.T, kid string) signer {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return signer{kid: kid, alg: "RS256", rsa: k}
}

func TestActorJWT(t *testing.T) {
	es := newECSigner(t, "k-es")
	rs := newRSASigner(t, "k-rs")
	i := newIdP(t, es, rs)
	now := time.Now()
	v, err := NewVerifier(Config{ActorIssuer: i.issuerURL, ActorAudience: "jj-server", HTTPClient: i.srv.Client(), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, s := range []signer{es, rs} {
		id, err := v.Verify(ctx, s.sign(t, actorClaimsFor(i.issuerURL, "jj-server-agents", "agent-t01", now.Add(10*time.Minute))))
		if err != nil {
			t.Fatalf("%s: %v", s.alg, err)
		}
		if id.Kind != KindActor || id.Subject != "actor/jj-server-agents/agent-t01" || id.ActorUID != "uid-agent-t01" {
			t.Fatalf("%s identity = %+v", s.alg, id)
		}
		if id.Key() != "actor:actor/jj-server-agents/agent-t01" {
			t.Fatalf("key = %s", id.Key())
		}
	}
	if hits := i.jwksHits.Load(); hits != 1 {
		t.Fatalf("JWKS fetched %d times, want 1 (cached)", hits)
	}

	bad := map[string]func(map[string]any){
		"wrong audience":     func(c map[string]any) { c["aud"] = []string{"jj-server-build"} },
		"expired":            func(c map[string]any) { c["exp"] = now.Add(-time.Minute).Unix() },
		"not yet valid":      func(c map[string]any) { c["nbf"] = now.Add(5 * time.Minute).Unix() },
		"worker-for-actor":   func(c map[string]any) { c["sub"] = "worker-for-actor/jj-server-agents/agent-t01" },
		"sub mismatch":       func(c map[string]any) { c["sub"] = "actor/jj-server-agents/someone-else" },
		"missing actor info": func(c map[string]any) { delete(c, "actor.ate.dev") },
	}
	for name, mutate := range bad {
		c := actorClaimsFor(i.issuerURL, "jj-server-agents", "agent-t01", now.Add(10*time.Minute))
		mutate(c)
		if _, err := v.Verify(ctx, es.sign(t, c)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// A tampered payload fails the signature check.
	tok := es.sign(t, actorClaimsFor(i.issuerURL, "jj-server-agents", "agent-t01", now.Add(10*time.Minute)))
	parts := strings.Split(tok, ".")
	other := actorClaimsFor(i.issuerURL, "jj-server-agents", "agent-t99", now.Add(10*time.Minute))
	p, _ := json.Marshal(other)
	if _, err := v.Verify(ctx, parts[0]+"."+b64(p)+"."+parts[2]); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("tampered token: %v", err)
	}
	// An unknown kid is rate-limited: no refetch within 10 s.
	unknown := newECSigner(t, "k-new")
	if _, err := v.Verify(ctx, unknown.sign(t, actorClaimsFor(i.issuerURL, "a", "b", now.Add(time.Minute)))); err == nil {
		t.Fatal("unknown kid accepted")
	}
	if hits := i.jwksHits.Load(); hits != 1 {
		t.Fatalf("unknown kid refetched within rate limit: %d", hits)
	}
	// After rotation and the rate-limit window, the new key verifies.
	i.keys.Store([]map[string]string{es.jwk(), unknown.jwk()})
	now = now.Add(11 * time.Second)
	if _, err := v.Verify(ctx, unknown.sign(t, actorClaimsFor(i.issuerURL, "a", "b", now.Add(time.Minute)))); err != nil {
		t.Fatalf("rotated key: %v", err)
	}
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestServiceAccountTokenReview(t *testing.T) {
	var gotAuth atomic.Value
	k8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		var tr struct {
			Spec struct {
				Token     string   `json:"token"`
				Audiences []string `json:"audiences"`
			} `json:"spec"`
		}
		_ = json.NewDecoder(r.Body).Decode(&tr)
		resp := map[string]any{"authenticated": false, "error": "invalid token"}
		switch tr.Spec.Token {
		case "a.operator.z":
			resp = map[string]any{"authenticated": true, "audiences": tr.Spec.Audiences, "user": map[string]string{"username": "system:serviceaccount:jj-server-system:jj-server-operator"}}
		case "a.stranger.z":
			resp = map[string]any{"authenticated": true, "audiences": tr.Spec.Audiences, "user": map[string]string{"username": "system:serviceaccount:default:stranger"}}
		case "a.wrongaud.z":
			resp = map[string]any{"authenticated": true, "audiences": []string{"other"}, "user": map[string]string{"username": "system:serviceaccount:jj-server-system:jj-server-operator"}}
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "TokenReview", "status": resp})
	}))
	defer k8s.Close()
	dir := t.TempDir()
	v, err := NewVerifier(Config{
		ActorIssuer:            "https://idp.ate-system.svc",
		TokenReviewURL:         k8s.URL + "/apis/authentication.k8s.io/v1/tokenreviews",
		OwnTokenFile:           writeFile(t, dir, "token", "own-sa-token\n"),
		ServiceAccountAudience: "jj-server",
		AllowedServiceAccounts: []string{"jj-server-system/jj-server-operator", "jj-server-system/seed"},
	})
	if err != nil {
		t.Fatal(err)
	}
	id, err := v.Verify(context.Background(), "a.operator.z")
	if err != nil || id.Kind != KindServiceAccount || id.Subject != "system:serviceaccount:jj-server-system:jj-server-operator" {
		t.Fatalf("operator: %+v %v", id, err)
	}
	if gotAuth.Load() != "Bearer own-sa-token" {
		t.Fatalf("TokenReview auth header = %v", gotAuth.Load())
	}
	for _, tok := range []string{"a.stranger.z", "a.wrongaud.z", "a.invalid.z"} {
		if _, err := v.Verify(context.Background(), tok); err == nil {
			t.Errorf("%s accepted", tok)
		}
	}
	if _, err := v.Verify(context.Background(), ""); err == nil {
		t.Error("empty token accepted in strict mode")
	}
}

func TestInterceptor(t *testing.T) {
	v, err := NewVerifier(Config{Permissive: true})
	if err != nil {
		t.Fatal(err)
	}
	var seen Identity
	handler := func(ctx context.Context, _ any) (any, error) {
		seen, _ = FromContext(ctx)
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/jjserver.build.v1.Builds/Test"}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer placeholder"))
	if _, err := v.UnaryInterceptor(ctx, nil, info, handler); err != nil {
		t.Fatal(err)
	}
	if seen.Kind != KindAnonymous {
		t.Fatalf("permissive placeholder identity = %+v", seen)
	}

	strict, _ := NewVerifier(Config{ActorIssuer: "https://idp.ate-system.svc"})
	_, err = strict.UnaryInterceptor(context.Background(), nil, info, handler)
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("strict without token: %v", err)
	}
	// Health checks skip auth so kubelet gRPC probes work.
	if _, err := strict.UnaryInterceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, handler); err != nil {
		t.Fatalf("health check: %v", err)
	}
}

func TestBadAllowedServiceAccount(t *testing.T) {
	if _, err := NewVerifier(Config{AllowedServiceAccounts: []string{"no-slash"}}); err == nil {
		t.Fatal("accepted malformed allowlist entry")
	}
}
