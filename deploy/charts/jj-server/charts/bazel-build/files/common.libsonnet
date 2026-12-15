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

{
  portalUrl: 'http://bazel-build-portal.jj-server-build.svc.cluster.local:8081',
  maximumMessageSizeBytes: 2 * 1024 * 1024,
  global: {
    diagnosticsHttpServer: {
      httpServers: [{
        listenAddresses: [':9980'],
        authenticationPolicy: { allow: {} },
      }],
      enablePrometheus: true,
      enablePprof: true,
      enableActiveSpans: true,
    },
    tracing: {
      backends: [{
        otlpSpanExporter: {
          address: 'otel-collector.jj-server-build.svc.cluster.local:4317',
        },
        batchSpanProcessor: {},
      }],
      resourceAttributes: [
        { key: 'service.name', value: { stringValue: 'bazel-build' } },
        { key: 'service.namespace', value: { stringValue: 'jj-server-build' } },
      ],
      sampler: {
        parentBased: {
          noParent: { traceIdRatioBased: 0.05 },
          localParentNotSampled: { never: {} },
          localParentSampled: { always: {} },
          remoteParentNotSampled: { never: {} },
          remoteParentSampled: { always: {} },
        },
      },
    },
  },
}
