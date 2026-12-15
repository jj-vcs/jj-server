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
  blobstore: {
    actionCache: topology.actionCache,
    contentAddressableStorage: {
      chunkStorage: topology.chunkStorage,
      chunkMappingStorage: topology.chunkMappingStorage,
      cdcParameterCache: topology.cdcParameterCache,
    },
  },
  portalUrl: common.portalUrl,
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  scheduler: {
    address: 'bazel-build-scheduler:8983',
    tls: {
      serverCertificateAuthorities: importstr '/certs/ca.crt',
      clientKeyPair: {
        files: {
          certificatePath: '/certs/tls.crt',
          privateKeyPath: '/certs/tls.key',
          refreshInterval: '300s',
        },
      },
    },
  },
  global: common.global {
    setUmask: { umask: 0 },
  },
  buildDirectories: [{
    native: {
      buildDirectoryPath: '/worker/build',
      cacheDirectoryPath: '/worker/cache',
      maximumCacheFileCount: 500000,
      maximumCacheSizeBytes: 150 * 1024 * 1024 * 1024,
      cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
    },
    runners: [{
      endpoint: { address: 'unix:///worker/runner' },
      concurrency: 1,
      sizeClass: 8,
      instanceNamePrefix: 'jj-server',
      buildDirectoryOwnerUserId: 65534,
      buildDirectoryOwnerGroupId: 65534,
      platform: {
        properties: [
          { name: 'OSFamily', value: 'linux' },
          { name: 'container-image', value: runnerImage },
        ],
      },
      workerId: {
        pod: std.extVar('POD_NAME'),
        node: std.extVar('NODE_NAME'),
      },
    }],
  }],
  inputDownloadConcurrency: 64,
  outputUploadConcurrency: 64,
  directoryCache: {
    maximumCount: 10000,
    maximumSizeBytes: 32 * 1024 * 1024,
    cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
  },
}
