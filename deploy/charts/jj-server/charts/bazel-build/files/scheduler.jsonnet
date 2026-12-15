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
local topology = import 'topology.libsonnet';

local runnerImage = 'docker://us-central1-docker.pkg.dev/my-gcp-project/jj-server/bazel-build-runner@sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c';

{
  clientGrpcServers: [{
    listenAddresses: [':8982'],
    authenticationPolicy: { allow: {} },
    stopGracefully: true,
  }],
  workerGrpcServers: [{
    listenAddresses: [':8983'],
    tls: {
      serverKeyPair: {
        files: {
          certificatePath: '/certs/tls.crt',
          privateKeyPath: '/certs/tls.key',
          refreshInterval: '300s',
        },
      },
    },
    authenticationPolicy: {
      tlsClientCertificate: {
        clientCertificateAuthorities: importstr '/certs/ca.crt',
        validationJmespathExpression: { expression: '`true`' },
        metadataExtractionJmespathExpression: { expression: '`{}`' },
      },
    },
    stopGracefully: true,
  }],
  buildQueueStateGrpcServers: [{
    listenAddresses: [':8984'],
    authenticationPolicy: { allow: {} },
    stopGracefully: true,
  }],
  contentAddressableStorage: {
    chunkStorage: topology.chunkStorage,
    chunkMappingStorage: topology.chunkMappingStorage,
    cdcParameterCache: topology.cdcParameterCache,
  },
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  global: common.global,
  executeAuthorizer: { allow: {} },
  modifyDrainsAuthorizer: { allow: {} },
  killOperationsAuthorizer: { allow: {} },
  synchronizeAuthorizer: { allow: {} },
  predeclaredPlatformQueues: [{
    instanceNamePrefix: 'jj-server',
    platform: {
      properties: [
        { name: 'OSFamily', value: 'linux' },
        { name: 'container-image', value: runnerImage },
      ],
    },
    sizeClasses: [1, 8],
    maximumQueuedBackgroundLearningOperations: 0,
    backgroundLearningOperationPriority: 0,
  }],
  actionRouter: {
    simple: {
      platformKeyExtractor: { action: {} },
      invocationKeyExtractors: [
        { correlatedInvocationsId: {} },
        { toolInvocationId: {} },
      ],
      initialSizeClassAnalyzer: {
        defaultExecutionTimeout: '900s',
        maximumExecutionTimeout: '3600s',
        feedbackDriven: {
          failureCacheDuration: '86400s',
          historySize: 32,
          pageRank: {
            minimumExecutionTimeout: '60s',
            acceptableExecutionTimeIncreaseExponent: 0.5,
            smallerSizeClassExecutionTimeoutMultiplier: 1.5,
            maximumConvergenceError: 0.001,
          },
        },
      },
    },
  },
  initialSizeClassCache: {
    hierarchicalInstanceNames: topology.initialSizeClassCache,
  },
  platformQueueWithNoWorkersTimeout: '900s',
}
