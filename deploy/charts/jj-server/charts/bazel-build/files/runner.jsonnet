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

local common = import 'common.libsonnet';

{
  buildDirectoryPath: '/worker/build',
  // Disable diagnosticsHttpServer (:9980) on the runner because bazel-build-worker and
  // bazel-build-runner share the pod network namespace and bazel-build-worker serves :9980.
  global: common.global {
    diagnosticsHttpServer: null,
  },
  grpcServers: [{
    listenPaths: ['/worker/runner'],
    authenticationPolicy: { allow: {} },
    stopGracefully: true,
  }],
  cleanTemporaryDirectories: ['/tmp'],
  cleanProcessTable: true,
}
