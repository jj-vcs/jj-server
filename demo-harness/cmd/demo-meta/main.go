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

// Command demo-meta records demo-harness task provenance (AGENT.PROMPT,
// AGENT.TRAJECTORY, AUTHORED_BY, and EXECUTED_BY) to jj-meta over gRPC
// (jjserver.v1.Provenance on port 50053; demo and benchmark test harness,
// not core jj-server).
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

func main() {
	var (
		endpoint       = flag.String("endpoint", os.Getenv("JJ_SERVER_META"), "jj-meta gRPC endpoint URL or host:port")
		projectID      = flag.String("project", os.Getenv("JJ_SERVER_PROJECT"), "jj-server project ID")
		repoID         = flag.String("repo", os.Getenv("JJ_SERVER_REPO"), "jj-server repository ID")
		commitID       = flag.String("commit", "", "Finalized commit hex ID")
		taskID         = flag.String("task-id", os.Getenv("TASK_ID"), "Task identifier (e.g. t01)")
		actorSub       = flag.String("actor-sub", "", "Actor JWT subject")
		actorUID       = flag.String("actor-uid", "", "Actor UID or actor identifier")
		promptSHA256   = flag.String("prompt-sha256", "", "SHA-256 hex digest of prompt")
		promptJSON     = flag.String("prompt-json", "", "JSON metadata for AGENT.PROMPT")
		trajectoryJSON = flag.String("trajectory-json", "", "JSON summary for AGENT.TRAJECTORY")
		timeout        = flag.Duration("timeout", defaultTimeout(), "RPC timeout")
		strict         = flag.Bool("strict", defaultStrict(), "Fail non-zero if jj-meta is unreachable (default true)")
	)
	flag.Parse()

	rawEndpoint := strings.TrimSpace(*endpoint)
	if rawEndpoint == "" {
		return
	}
	if strings.TrimSpace(*projectID) == "" || strings.TrimSpace(*commitID) == "" {
		fmt.Fprintln(os.Stderr, "demo-meta: --project and --commit are required")
		os.Exit(2)
	}

	if err := recordProvenance(
		rawEndpoint,
		strings.TrimSpace(*projectID),
		strings.TrimSpace(*repoID),
		strings.TrimSpace(*commitID),
		strings.TrimSpace(*taskID),
		strings.TrimSpace(*actorSub),
		strings.TrimSpace(*actorUID),
		strings.TrimSpace(*promptSHA256),
		*promptJSON,
		*trajectoryJSON,
		*timeout,
	); err != nil {
		if *strict {
			fmt.Fprintf(os.Stderr, "demo-meta: provenance recording failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "demo-meta: warning: jj-meta unavailable or rejected write (continuing): %v\n", err)
	}
}

func defaultTimeout() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("JJ_SERVER_META_TIMEOUT_SECONDS")); raw != "" {
		if d, err := time.ParseDuration(raw + "s"); err == nil && d > 0 {
			return d
		}
	}
	return 5 * time.Second
}

func defaultStrict() bool {
	raw := strings.TrimSpace(os.Getenv("JJ_SERVER_META_STRICT"))
	if raw == "" {
		return true
	}
	switch strings.ToLower(raw) {
	case "0", "false", "no", "off":
		return false
	default:
		return true
	}
}

func parseDialTarget(raw string) (addr string, useTLS bool, err error) {
	if strings.Contains(raw, "://") {
		u, parseErr := url.Parse(raw)
		if parseErr != nil {
			return "", false, parseErr
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "grpc", "h2c":
			useTLS = false
		case "https", "grpcs":
			useTLS = true
		default:
			return "", false, fmt.Errorf("unsupported scheme %q in %q", u.Scheme, raw)
		}
		host := u.Host
		if host == "" {
			return "", false, fmt.Errorf("missing host in %q", raw)
		}
		if _, _, splitErr := net.SplitHostPort(host); splitErr != nil {
			if useTLS {
				host = net.JoinHostPort(host, "443")
			} else {
				host = net.JoinHostPort(host, "50053")
			}
		}
		return host, useTLS, nil
	}
	if _, _, splitErr := net.SplitHostPort(raw); splitErr != nil {
		return net.JoinHostPort(raw, "50053"), false, nil
	}
	return raw, false, nil
}

func buildTransportCredentials(useTLS bool) (credentials.TransportCredentials, error) {
	if !useTLS {
		return insecure.NewCredentials(), nil
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	for _, envName := range []string{"SSL_CERT_FILE", "ATE_TRUST_BUNDLE"} {
		if certPath := strings.TrimSpace(os.Getenv(envName)); certPath != "" {
			if pemBytes, readErr := os.ReadFile(certPath); readErr == nil && len(pemBytes) > 0 {
				pool.AppendCertsFromPEM(pemBytes)
			}
		}
	}
	return credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}), nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func recordProvenance(
	rawEndpoint string,
	projectID string,
	repoID string,
	commitID string,
	taskID string,
	actorSub string,
	actorUID string,
	promptSHA256 string,
	promptJSON string,
	trajectoryJSON string,
	timeout time.Duration,
) error {
	token := strings.TrimSpace(os.Getenv("JJ_SERVER_ACTOR_TOKEN"))
	if token == "" {
		if hasRealATETrustBundle() {
			// ATE egress proxy ReplaceHeaders overwrites this header with a signed ActorJwt.
			token = "ate-egress-replace"
		} else {
			return fmt.Errorf("JJ_SERVER_ACTOR_TOKEN is required outside an ATE actor sandbox")
		}
	}

	target, useTLS, err := parseDialTarget(rawEndpoint)
	if err != nil {
		return err
	}
	creds, err := buildTransportCredentials(useTLS)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	}

	client := jjserverv1.NewProvenanceClient(conn)
	nowMs := time.Now().UTC().UnixMilli()
	commitURI := fmt.Sprintf("projects/%s/commits/%s", projectID, commitID)

	if promptSHA256 == "" {
		promptSHA256 = sha256Hex(promptJSON)
	}

	if _, err := client.RecordEntityContext(ctx, &jjserverv1.RecordEntityContextRequest{
		EntityKind: jjserverv1.EntityKind_ENTITY_KIND_COMMIT,
		Context: &jjserverv1.EntityContext{
			EntityUri:       commitURI,
			ContextType:     jjserverv1.ContextType_CONTEXT_TYPE_AGENT_PROMPT,
			Json:            promptJSON,
			Fingerprint:     promptSHA256,
			ProjectId:       projectID,
			RepoId:          repoID,
			ActorSub:        actorSub,
			ActorUid:        actorUID,
			CreatedAtUnixMs: nowMs,
		},
	}); err != nil {
		return fmt.Errorf("RecordEntityContext(AGENT.PROMPT): %w", err)
	}

	if strings.TrimSpace(trajectoryJSON) != "" {
		if _, err := client.RecordEntityContext(ctx, &jjserverv1.RecordEntityContextRequest{
			EntityKind: jjserverv1.EntityKind_ENTITY_KIND_COMMIT,
			Context: &jjserverv1.EntityContext{
				EntityUri:       commitURI,
				ContextType:     jjserverv1.ContextType_CONTEXT_TYPE_AGENT_TRAJECTORY,
				Json:            trajectoryJSON,
				Fingerprint:     sha256Hex(trajectoryJSON),
				ProjectId:       projectID,
				RepoId:          repoID,
				ActorSub:        actorSub,
				ActorUid:        actorUID,
				CreatedAtUnixMs: nowMs,
			},
		}); err != nil {
			return fmt.Errorf("RecordEntityContext(AGENT.TRAJECTORY): %w", err)
		}
	}

	if taskID != "" {
		taskURI := fmt.Sprintf("tasks/%s", taskID)
		if _, err := client.CreateAssociation(ctx, &jjserverv1.CreateAssociationRequest{
			ProjectId:  projectID,
			SourceKind: jjserverv1.EntityKind_ENTITY_KIND_COMMIT,
			TargetKind: jjserverv1.EntityKind_ENTITY_KIND_TASK,
			Association: &jjserverv1.EntityAssociation{
				SourceUri:       commitURI,
				TargetUri:       taskURI,
				AssociationType: jjserverv1.AssociationType_ASSOCIATION_TYPE_AUTHORED_BY,
				CreatedAtUnixMs: nowMs,
			},
		}); err != nil {
			return fmt.Errorf("CreateAssociation(AUTHORED_BY): %w", err)
		}

		actorRef := actorUID
		if actorRef == "" {
			actorRef = strings.TrimPrefix(actorSub, "actor/")
		}
		if actorRef == "" && repoID != "" {
			actorRef = strings.TrimPrefix(repoID, projectID+"-")
		}
		if actorRef != "" {
			actorURI := fmt.Sprintf("actors/%s", actorRef)
			if _, err := client.CreateAssociation(ctx, &jjserverv1.CreateAssociationRequest{
				ProjectId:  projectID,
				SourceKind: jjserverv1.EntityKind_ENTITY_KIND_TASK,
				TargetKind: jjserverv1.EntityKind_ENTITY_KIND_ACTOR,
				Association: &jjserverv1.EntityAssociation{
					SourceUri:       taskURI,
					TargetUri:       actorURI,
					AssociationType: jjserverv1.AssociationType_ASSOCIATION_TYPE_EXECUTED_BY,
					CreatedAtUnixMs: nowMs,
				},
			}); err != nil {
				return fmt.Errorf("CreateAssociation(EXECUTED_BY): %w", err)
			}
		}
	}

	return nil
}

func hasRealATETrustBundle() bool {
	for _, p := range []string{strings.TrimSpace(os.Getenv("ATE_TRUST_BUNDLE")), "/run/ate/egress-trust-bundle/trust-bundle.pem"} {
		if p == "" {
			continue
		}
		if info, err := os.Stat(p); err == nil && !info.IsDir() && info.Size() > 0 {
			return true
		}
	}
	return false
}
