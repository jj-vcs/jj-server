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
  grpcServers: [
    {
      listenAddresses: [':8986'],
      stopGracefully: true,
      authenticationPolicy: {
        jwt: {
          jwksFile: '/jwks/ate-idp.json',
          maximumCacheSize: 10000,
          cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
          claimsValidationJmespathExpression: {
            expression: |||
              payload.iss == 'https://idp.ate-system.svc'
              && (payload.aud == 'jj-server-build' || (type(payload.aud) == 'array' && contains(payload.aud, 'jj-server-build')))
              && starts_with(payload.sub, 'actor/jj-server-build/')
            |||,
          },
          metadataExtractionJmespathExpression: {
            expression: '{public: {sub: payload.sub}}',
          },
        },
      },
    },
  ],
  contentAddressableStorage: {
    chunkStorage: topology.chunkStorage,
    chunkMappingStorage: topology.chunkMappingStorage,
    cdcParameterCache: topology.cdcParameterCache,
  },
  // Scope assetCache per instance instead of hierarchicalInstanceNames: bazel-build-storage scopes
  // chunkMappingStorage (>= 256 KiB blobs such as rules_python and Python toolchains)
  // to the writing instanceName, so returning a "jj-server" asset pointer to
  // "jj-server/agents" causes CacheNotFoundException on ByteStream.Read.
  assetCache: {
    actionCache: topology.actionCache,
  },
  fetcher: {
    http: {
      client: {},
    },
  },
  // In upstream remote-asset e72be5e (pkg/push/push_server.go),
  // allowUpdatesForInstances gates ONLY external client PushBlob/PushDirectory RPCs.
  // Keeping it empty denies all external client Push RPCs while allowing server-side
  // HTTP FetchBlob downloads.
  allowUpdatesForInstances: [],
  fetchAuthorizer: {
    instanceNamePrefix: {
      allowedInstanceNamePrefixes: ['jj-server'],
    },
  },
  // In upstream remote-asset e72be5e (pkg/configuration/new_asset_store.go &
  // pkg/fetch/caching_fetcher.go), AuthorizingAssetStore.Put checks pushAuthorizer
  // when cachingFetcher records a server-downloaded HTTP asset on a FetchBlob miss.
  // Scope cache writes by caller identity so only warm-* actors write to trusted
  // jj-server and b-* actors write only to jj-server/agents.
  pushAuthorizer: {
    jmespathExpression: {
      expression: |||
        (instanceName == 'jj-server' && starts_with(authenticationMetadata.public.sub, 'actor/jj-server-build/warm-'))
        || (instanceName == 'jj-server/agents' && starts_with(authenticationMetadata.public.sub, 'actor/jj-server-build/b-'))
        || instanceName == 'jj-server/dev'
      |||,
    },
  },
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  global: common.global,
}
