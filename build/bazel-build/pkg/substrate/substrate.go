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

// Package substrate adapts the Agent Substrate v1.0.1 Control API to the
// orchestrator-neutral sandbox.Backend interface used by bazel-build.
package substrate

import "jjserver.io/jjserver/build/bazel-build/pkg/sandbox"

// ErrNotFound reports that the named actor, tag, or policy does not exist.
var ErrNotFound = sandbox.ErrNotFound

// ErrAlreadyExists reports that the named actor, tag, or policy already exists.
var ErrAlreadyExists = sandbox.ErrAlreadyExists

// ErrNoCapacity reports that no worker in the pool had room for the actor.
var ErrNoCapacity = sandbox.ErrNoCapacity

// ErrUnsupported reports that the backend does not support the requested operation.
var ErrUnsupported = sandbox.ErrUnsupported

// Ref aliases sandbox.Ref for backward compatibility with existing Substrate callers.
type Ref = sandbox.Ref

// ResumeInfo aliases sandbox.ResumeInfo for backward compatibility.
type ResumeInfo = sandbox.ResumeInfo

// Client aliases sandbox.Backend so GRPCClient implements both substrate.Client
// and sandbox.Backend without wrapper overhead.
type Client = sandbox.Backend
