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

local localStore(dir, blocksBytes, keyLocationMapBytes, newBlocks=1, extra={}) = {
  'local': {
    keyLocationMap: {
      onBlockDevice: {
        file: {
          path: dir + '/key_location_map',
          sizeBytes: keyLocationMapBytes,
        },
      },
      maximumGetAttempts: 16,
      maximumPutAttempts: 64,
    },
    oldBlocks: 8,
    currentBlocks: 24,
    newBlocks: newBlocks,
    blocksOnBlockDevice: {
      source: {
        file: {
          path: dir + '/blocks',
          sizeBytes: blocksBytes,
        },
      },
      spareBlocks: 3,
    },
    persistent: {
      stateDirectoryPath: dir + '/persistent_state',
      minimumEpochInterval: '300s',
    },
  } + extra,
};

{
  grpcServers: [{
    listenAddresses: [':8981'],
    stopGracefully: true,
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
        validationJmespathExpression: {
          expression: '`true`',
        },
        metadataExtractionJmespathExpression: {
          expression: '`{}`',
        },
      },
    },
  }],
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  global: common.global,
  supportedCompressors: ['ZSTD'],
  contentAddressableStorageServer: {
    contentAddressableStorage: {
      chunkStorage: localStore(
        '/storage/cs',
        1000 * 1024 * 1024 * 1024,
        4 * 1024 * 1024 * 1024,
        newBlocks=3,
        extra={
          chunkingParameters: {
            minChunkSizeBytes: 256 * 1024,
            horizonSizeBytes: 8 * 256 * 1024,
          },
        },
      ),
      chunkMappingStorage: localStore(
        '/storage/cms',
        1024 * 1024 * 1024,
        64 * 1024 * 1024,
      ),
    },
    getAuthorizer: { allow: {} },
    putAuthorizer: { allow: {} },
    findMissingAuthorizer: { allow: {} },
    maximumChunkCount: 100000,
  },
  actionCache: {
    backend: localStore(
      '/storage/ac',
      4 * 1024 * 1024 * 1024,
      64 * 1024 * 1024,
    ),
    getAuthorizer: { allow: {} },
    putAuthorizer: { allow: {} },
  },
  fileSystemAccessCache: {
    backend: localStore(
      '/storage/fsac',
      512 * 1024 * 1024,
      16 * 1024 * 1024,
    ),
    getAuthorizer: { allow: {} },
    putAuthorizer: { allow: {} },
  },
  initialSizeClassCache: {
    backend: localStore(
      '/storage/iscc',
      512 * 1024 * 1024,
      16 * 1024 * 1024,
    ),
    getAuthorizer: { allow: {} },
    putAuthorizer: { allow: {} },
  },
}
