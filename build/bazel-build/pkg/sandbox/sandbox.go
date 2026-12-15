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

// Package sandbox defines the orchestrator-neutral builder sandbox lifecycle
// interface used by bazel-build, together with backend selection and the native
// Kubernetes Pod / agent-sandbox CRD driver.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// BackendKind selects the builder sandbox orchestration driver.
type BackendKind string

const (
	// BackendSubstrate dispatches builders via the Agent Substrate gRPC Control API.
	BackendSubstrate BackendKind = "substrate"
	// BackendK8s dispatches builders directly as Kubernetes Pods or agent-sandbox CRDs
	// with standard Kubernetes NetworkPolicy isolation.
	BackendK8s BackendKind = "k8s"
)

// ParseBackendKind validates ORCHESTRATOR_BACKEND ("k8s" or "substrate"; empty defaults to "substrate").
func ParseBackendKind(raw string) (BackendKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(BackendSubstrate):
		return BackendSubstrate, nil
	case string(BackendK8s):
		return BackendK8s, nil
	default:
		return "", fmt.Errorf("sandbox: invalid ORCHESTRATOR_BACKEND %q (expected %q or %q)", raw, BackendK8s, BackendSubstrate)
	}
}

// ErrNotFound reports that the named sandbox, tag, or policy does not exist.
var ErrNotFound = errors.New("sandbox: not found")

// ErrAlreadyExists reports that the named sandbox, tag, or policy already exists.
var ErrAlreadyExists = errors.New("sandbox: already exists")

// ErrNoCapacity reports that no worker in the pool had room for the sandbox.
var ErrNoCapacity = errors.New("sandbox: no worker capacity")

// ErrUnsupported reports that the selected sandbox backend does not implement
// the requested operation (for example, snapshot-based suspend or tag creation
// on Kubernetes without Pod Snapshot support).
var ErrUnsupported = errors.New("sandbox: unsupported operation")

// Ref names a namespace/atespace-scoped sandbox resource.
type Ref struct {
	Atespace string
	Name     string
}

// String returns the `<atespace>/<name>` canonical reference form.
func (r Ref) String() string { return r.Atespace + "/" + r.Name }

// Validate rejects empty namespaces/atespaces and names before any API call is sent.
func (r Ref) Validate() error {
	if strings.TrimSpace(r.Atespace) == "" || strings.TrimSpace(r.Name) == "" {
		return fmt.Errorf("sandbox: incomplete reference %q", r.String())
	}
	return nil
}

// ResumeInfo reports the outcome of ResumeActor.
type ResumeInfo struct {
	// Resumed is false when the sandbox was already running.
	Resumed bool
	// Fidelity is the restore fidelity when known (e.g. "MEMORY", "ROOTFS", or "COLD").
	Fidelity string
	// Endpoint is the optional direct HTTP base URL (e.g. "http://10.0.0.12:8080")
	// resolved by backends that address builder Pods directly without a proxy router.
	Endpoint string
}

// Backend is the orchestrator-neutral builder sandbox control plane used by bazel-build.
type Backend interface {
	// CreateActor creates `actor` from `template`. When `sourceTag` is non-nil
	// the sandbox clones the tag's snapshot on first resume (returns ErrUnsupported
	// when the backend lacks snapshot cloning).
	CreateActor(ctx context.Context, actor, template Ref, sourceTag *Ref) error
	// CreateEgressPolicy attaches egress isolation to `actor`. The Substrate driver
	// installs a Substrate EgressPolicy; the Kubernetes driver installs a standard
	// networking.k8s.io/v1 NetworkPolicy.
	CreateEgressPolicy(ctx context.Context, actor Ref, policyJSON []byte) error
	// ResumeActor schedules and starts the sandbox until ready.
	ResumeActor(ctx context.Context, actor Ref) (ResumeInfo, error)
	// SuspendActor snapshots and stops the sandbox. Returns ErrUnsupported on
	// Kubernetes when Pod Snapshot support is unavailable.
	SuspendActor(ctx context.Context, actor Ref, synchronous bool) error
	// DeleteActor deletes the sandbox and any per-sandbox egress policy.
	// Deleting a missing sandbox returns ErrNotFound.
	DeleteActor(ctx context.Context, actor Ref) error
	// CreateTag records the latest snapshot of `sourceActor` under `tag`.
	// Returns ErrUnsupported on Kubernetes when Pod Snapshot support is unavailable.
	CreateTag(ctx context.Context, tag, sourceActor Ref) error
	// TagExists reports whether `tag` exists.
	TagExists(ctx context.Context, tag Ref) (bool, error)
	// DeleteTag deletes `tag`. Running sandboxes cloned from it continue executing.
	DeleteTag(ctx context.Context, tag Ref) error
	// ActorsBySourceTag counts live sandboxes in `atespace` per source tag name.
	ActorsBySourceTag(ctx context.Context, atespace string) (map[string]int, error)
}

// EndpointResolver is optionally implemented by backends (such as K8sBackend)
// whose builders are contacted directly via Pod IP or Service FQDN rather than
// through a Substrate router.
type EndpointResolver interface {
	SandboxEndpoint(ctx context.Context, actor Ref) (string, error)
}
