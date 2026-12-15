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

// Shared 2-shard x 2-mirror bazel-build storage topology with mTLS client auth.
local grpc(address) = {
  grpc: {
    client: {
      address: address,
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
    enableCompression: true,
  },
};

local pair(a, b) = {
  mirrored: {
    backendA: grpc(a),
    backendB: grpc(b),
    replicatorAToB: { 'local': {} },
    replicatorBToA: { 'local': {} },
  },
};

local shards = [
  pair('bazel-build-storage-0.bazel-build-storage.jj-server-build:8981', 'bazel-build-storage-1.bazel-build-storage.jj-server-build:8981'),
  pair('bazel-build-storage-2.bazel-build-storage.jj-server-build:8981', 'bazel-build-storage-3.bazel-build-storage.jj-server-build:8981'),
];

local sharded = {
  sharding: {
    shards: {
      [std.toString(i)]: {
        backend: shards[i],
        weight: 1,
      }
      for i in std.range(0, std.length(shards) - 1)
    },
  },
};

// In-memory cache avoiding repeated GetCapabilities RPCs for CDC parameters.
local cdcParameterCache = {
  cacheSize: 1000,
  cacheDuration: '60s',
  cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
};

{
  chunkStorage: sharded,
  chunkMappingStorage: {
    chunkMappingValidating: {
      backend: sharded,
    },
  },
  cdcParameterCache: cdcParameterCache,
  actionCache: {
    completenessChecking: {
      backend: sharded,
      maximumTotalTreeSizeBytes: 64 * 1024 * 1024,
    },
  },
  fileSystemAccessCache: sharded,
  initialSizeClassCache: sharded,
}
