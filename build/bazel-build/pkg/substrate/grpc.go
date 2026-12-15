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

package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
)

// GRPCConfig configures a Control API connection.
type GRPCConfig struct {
	// Endpoint is the Control API address, for example `api.ate-system.svc:443`.
	Endpoint string
	// ServerName overrides the TLS server name (defaults to the endpoint host).
	ServerName string
	// CAFile is the PEM trust bundle for `servicedns.podcert.ate.dev/identity`.
	CAFile string
	// TokenFile is a projected ServiceAccount token with audience
	// `api.ate-system.svc`. bazel-build rereads it on every RPC so kubelet
	// rotation takes effect without a restart.
	TokenFile string
	// Insecure dials without TLS; only for in-process tests.
	Insecure bool
	// StrictStartup requires CAFile and TokenFile to be configured and readable at DialGRPC time.
	StrictStartup bool
}

// GRPCClient implements sandbox.Backend (Client) over `substrate.ateapi.v1.Control`.
type GRPCClient struct {
	conn *grpc.ClientConn
	ctl  ateapi.ControlClient
}

var _ sandbox.Backend = (*GRPCClient)(nil)

// DialGRPC connects to the Control API.
func DialGRPC(cfg GRPCConfig) (*GRPCClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("substrate: Control API endpoint is required")
	}
	var opts []grpc.DialOption
	if cfg.Insecure {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		if cfg.StrictStartup && strings.TrimSpace(cfg.CAFile) == "" {
			return nil, errors.New("substrate: CAFile is required in strict substrate startup mode")
		}
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.ServerName != "" {
			tlsCfg.ServerName = cfg.ServerName
		} else {
			tlsCfg.ServerName = strings.Split(cfg.Endpoint, ":")[0]
		}
		if cfg.CAFile != "" {
			pem, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("substrate: read CA bundle: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("substrate: no certificates in %s", cfg.CAFile)
			}
			tlsCfg.RootCAs = pool
		}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	}
	if cfg.StrictStartup && !cfg.Insecure {
		if strings.TrimSpace(cfg.TokenFile) == "" {
			return nil, errors.New("substrate: TokenFile is required in strict substrate startup mode")
		}
		rawTok, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("substrate: read token file %s: %w", cfg.TokenFile, err)
		}
		if strings.TrimSpace(string(rawTok)) == "" {
			return nil, fmt.Errorf("substrate: token file %s is empty", cfg.TokenFile)
		}
	}
	if cfg.TokenFile != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(&auth.FileTokenCredentials{Path: cfg.TokenFile, RequireTLS: !cfg.Insecure}))
	}
	// The Control API Service is headless; round_robin spreads RPCs across replicas.
	opts = append(opts, grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	target := cfg.Endpoint
	if !strings.Contains(target, "://") {
		target = "dns:///" + target
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("substrate: dial %s: %w", cfg.Endpoint, err)
	}
	return NewGRPCClient(conn), nil
}

// NewGRPCClient wraps an existing connection.
func NewGRPCClient(conn *grpc.ClientConn) *GRPCClient {
	return &GRPCClient{conn: conn, ctl: ateapi.NewControlClient(conn)}
}

// Close closes the underlying connection.
func (c *GRPCClient) Close() error { return c.conn.Close() }

func ref(r Ref) *ateapi.ObjectRef { return &ateapi.ObjectRef{Atespace: r.Atespace, Name: r.Name} }

// CreateActor implements Client.
func (c *GRPCClient) CreateActor(ctx context.Context, actor, template Ref, sourceTag *Ref) error {
	a := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: actor.Atespace, Name: actor.Name},
		ActorTemplate: ref(template),
	}
	if sourceTag != nil {
		a.SourceTag = ref(*sourceTag)
	}
	_, err := c.ctl.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: a})
	return mapErr(err)
}

// CreateEgressPolicy implements Client.
func (c *GRPCClient) CreateEgressPolicy(ctx context.Context, actor Ref, policyJSON []byte) error {
	var p ateapi.EgressPolicy
	if err := unmarshalPolicy(policyJSON, &p); err != nil {
		return err
	}
	// The policy is a singleton child of the actor; Substrate names it `default`.
	if p.Metadata == nil {
		p.Metadata = &ateapi.ResourceMetadata{}
	}
	p.Metadata.Atespace = actor.Atespace
	if p.Metadata.Name == "" {
		p.Metadata.Name = "default"
	}
	_, err := c.ctl.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{Actor: ref(actor), EgressPolicy: &p})
	return mapErr(err)
}

// ResumeActor implements Client.
func (c *GRPCClient) ResumeActor(ctx context.Context, actor Ref) (ResumeInfo, error) {
	resp, err := c.ctl.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref(actor)})
	if err != nil {
		return ResumeInfo{}, mapErr(err)
	}
	info := ResumeInfo{Resumed: resp.GetResumed()}
	snaps := resp.GetActor().GetStatus().GetSnapshots()
	if n := len(snaps); n > 0 {
		info.Fidelity = strings.TrimPrefix(snaps[n-1].GetFidelity().String(), "SNAPSHOT_FIDELITY_")
	}
	return info, nil
}

// SuspendActor implements Client.
func (c *GRPCClient) SuspendActor(ctx context.Context, actor Ref, synchronous bool) error {
	mode := ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS
	if synchronous {
		mode = ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS
	}
	_, err := c.ctl.SuspendActor(ctx, &ateapi.SuspendActorRequest{
		Actor:   ref(actor),
		Options: &ateapi.SuspendOptions{Mode: mode},
	})
	return mapErr(err)
}

// DeleteActor implements Client.
func (c *GRPCClient) DeleteActor(ctx context.Context, actor Ref) error {
	_, err := c.ctl.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref(actor)})
	return mapErr(err)
}

// CreateTag implements Client.
func (c *GRPCClient) CreateTag(ctx context.Context, tag, sourceActor Ref) error {
	_, err := c.ctl.CreateTag(ctx, &ateapi.CreateTagRequest{Tag: &ateapi.Tag{
		Metadata:    &ateapi.ResourceMetadata{Atespace: tag.Atespace, Name: tag.Name},
		Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: ref(sourceActor),
	}})
	return mapErr(err)
}

// TagExists implements Client.
func (c *GRPCClient) TagExists(ctx context.Context, tag Ref) (bool, error) {
	_, err := c.ctl.GetTag(ctx, &ateapi.GetTagRequest{Tag: ref(tag)})
	if err == nil {
		return true, nil
	}
	if err = mapErr(err); errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return false, err
}

// DeleteTag implements Client.
func (c *GRPCClient) DeleteTag(ctx context.Context, tag Ref) error {
	_, err := c.ctl.DeleteTag(ctx, &ateapi.DeleteTagRequest{Tag: ref(tag)})
	return mapErr(err)
}

// ActorsBySourceTag implements Client.
func (c *GRPCClient) ActorsBySourceTag(ctx context.Context, atespace string) (map[string]int, error) {
	out := map[string]int{}
	token := ""
	for {
		resp, err := c.ctl.ListActors(ctx, &ateapi.ListActorsRequest{
			Atespace: atespace,
			Options:  &ateapi.ListOptions{PageSize: 1000, PageToken: token},
		})
		if err != nil {
			return nil, mapErr(err)
		}
		for _, a := range resp.GetActors() {
			if a.GetMetadata().GetDeleteTime() != nil {
				continue
			}
			if t := a.GetSourceTag().GetName(); t != "" {
				out[t]++
			}
		}
		token = resp.GetNextPageToken()
		if token == "" {
			return out, nil
		}
	}
}

// unmarshalPolicy parses a protojson EgressPolicy and rejects unknown fields,
// so a field renamed in a Substrate release fails at startup, not at runtime.
func unmarshalPolicy(policyJSON []byte, p *ateapi.EgressPolicy) error {
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(policyJSON, p); err != nil {
		return fmt.Errorf("substrate: parse EgressPolicy: %w", err)
	}
	return nil
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	case codes.FailedPrecondition:
		// Substrate v1.0.1 returns FailedPrecondition ("Tag not found") when a source_tag was GC'd.
		if strings.Contains(strings.ToLower(status.Convert(err).Message()), "not found") {
			return fmt.Errorf("%w: %v", ErrNotFound, err)
		}
	case codes.AlreadyExists:
		return fmt.Errorf("%w: %v", ErrAlreadyExists, err)
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %v", ErrNoCapacity, err)
	}
	return err
}
