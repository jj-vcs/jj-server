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

{
  global: common.global,
  httpServers: [{
    listenAddresses: [':8081'],
    authenticationPolicy: { allow: {} },
  }],
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  database: {
    postgres: {
      connectionString: std.extVar('DATABASE_URL'),
    },
    connectionPoolConfiguration: {
      maxOpenConnections: 10,
      maxIdleConnections: 10,
      connectionMaxLifetime: '120s',
      connectionMaxIdleTime: '30s',
    },
    cleanupConfiguration: {
      cleanupInterval: '60s',
      invocationMessageTimeout: '3600s',
      invocationRetention: '604800s',
      completedActionRetention: '604800s',
    },
  },
  besServiceConfiguration: {
    grpcServers: [{
      listenAddresses: [':8082'],
      authenticationPolicy: { allow: {} },
      maximumReceivedMessageSizeBytes: 10 * 1024 * 1024,
      stopGracefully: true,
    }],
    publishAuthorizer: { allow: {} },
    enableBepFileUpload: true,
    saveDataLevel: { basicAndTarget: {} },
    minEventBatchDuration: '0.1s',
    buildKey: 'build_id',
  },
  contentAddressableStorageServer: {
    contentAddressableStorage: {
      chunkStorage: topology.chunkStorage,
      chunkMappingStorage: topology.chunkMappingStorage,
      cdcParameterCache: topology.cdcParameterCache,
    },
    readAuthorizer: { allow: {} },
  },
  actionCache: {
    backend: topology.actionCache,
    readAuthorizer: { allow: {} },
  },
  initialSizeClassCache: {
    backend: topology.initialSizeClassCache,
    readAuthorizer: { allow: {} },
  },
  fileSystemAccessCache: {
    backend: topology.fileSystemAccessCache,
    readAuthorizer: { allow: {} },
  },
  blobstoreServiceConfiguration: {},
  schedulerServiceConfiguration: {
    buildQueueStateClient: {
      address: 'bazel-build-scheduler:8984',
    },
    killOperationsAuthorizer: {
      allow: {},
    },
    listOperationsPageSize: 500,
    readAuthorizer: { allow: {} },
  },
  graphqlApiServiceConfiguration: {
    readAuthorizer: { allow: {} },
  },
  frontendServiceConfiguration: {
    frontendSource: {
      embedded: {},
    },
    frontendConfig: {
      companyName: 'JJ Server',
      grpcBackendUrl: 'grpc://bazel-build-portal-bes.jj-server-build.svc.cluster.local:8082',
      featureFlags: {
        home: {
          fileUpload: {},
          instructions: {},
        },
        bes: {
          pageBuilds: {},
          pageInvocations: {},
          pageTargets: {},
          pageTests: {},
          pageTrends: {},
        },
        browser: {},
        scheduler: {},
      },
    },
  },
}
