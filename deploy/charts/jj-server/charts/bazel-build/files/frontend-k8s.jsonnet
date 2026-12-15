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

local developers = [
  {
    key: 'developers',
    path: '/developers/developers.json',
  },
];

local ciServiceAccount = 'jj-server-ci@my-gcp-project.iam.gserviceaccount.com';

local hasJjServerBuildAud = "(payload.aud == 'jj-server-build' || (type(payload.aud) == 'array' && contains(payload.aud, 'jj-server-build')))";

local jwtAuth(jwksFile, claimsExpr, subjectExpr, files=[]) = {
  jwt: {
    jwksFile: jwksFile,
    maximumCacheSize: 10000,
    cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
    claimsValidationJmespathExpression: {
      expression: claimsExpr,
      [if std.length(files) > 0 then 'files']: files,
    },
    metadataExtractionJmespathExpression: {
      expression: '{public: {sub: %s}}' % subjectExpr,
    },
  },
};

local existenceCache = {
  cacheSize: 1000000,
  cacheDuration: '60s',
  cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
};

local jjServer = {
  instanceNamePrefix: {
    allowedInstanceNamePrefixes: ['jj-server'],
  },
};

local executeTier = {
  jmespathExpression: {
    files: developers,
    expression: |||
      type(authenticationMetadata.public.sub) == 'string'
      && (
        (
          instanceName == 'jj-server'
          && (
            starts_with(authenticationMetadata.public.sub, 'system:serviceaccount:')
            || authenticationMetadata.public.sub == '%s'
          )
        )
        || (
          instanceName == 'jj-server/agents'
          && starts_with(authenticationMetadata.public.sub, 'system:serviceaccount:')
        )
        || (
          instanceName == 'jj-server/dev'
          && contains(authenticationMetadata.public.sub, '@')
          && contains(files.developers, join('', ['"', authenticationMetadata.public.sub, '"']))
        )
      )
    ||| % ciServiceAccount,
  },
};

{
  grpcServers: [
    {
      // Kubernetes builder sandboxes (projected GKE ServiceAccount JWT).
      listenAddresses: [':8980'],
      stopGracefully: true,
      authenticationPolicy: jwtAuth(
        '/jwks/gke.json',
        |||
          payload.iss == '%s'
          && %s
          && type(payload.sub) == 'string'
          && starts_with(payload.sub, 'system:serviceaccount:')
        ||| % [std.extVar('GKE_ISSUER'), hasJjServerBuildAud],
        'payload.sub',
      ),
    },
    {
      // jj-server CAS mirror (projected GKE ServiceAccount JWT).
      listenAddresses: [':8990'],
      stopGracefully: true,
      authenticationPolicy: jwtAuth(
        '/jwks/gke.json',
        |||
          payload.iss == '%s'
          && %s
          && payload.sub == 'system:serviceaccount:jj-server-system:jj-server'
        ||| % [std.extVar('GKE_ISSUER'), hasJjServerBuildAud],
        'payload.sub',
      ),
    },
    {
      // Workstation developers and CI via GKE Gateway (Google ID token).
      listenAddresses: [':8970'],
      stopGracefully: true,
      authenticationPolicy: jwtAuth(
        '/jwks/google.json',
        |||
          payload.iss == 'https://accounts.google.com'
          && payload.email_verified == `true`
          && type(payload.email) == 'string'
          && (
            (payload.email == '%s' && %s)
            || (contains(payload.email, '@') && contains(files.developers, join('', ['"', payload.email, '"'])))
          )
        ||| % [ciServiceAccount, hasJjServerBuildAud],
        'payload.email',
        files=developers,
      ),
    },
  ],
  schedulers: {
    '': {
      endpoint: {
        address: 'bazel-build-scheduler:8982',
        addMetadataJmespathExpression: {
          expression: |||
            {
              "build.bazel.remote.execution.v2.requestmetadata-bin": incomingGRPCMetadata."build.bazel.remote.execution.v2.requestmetadata-bin"
            }
          |||,
        },
      },
    },
  },
  maximumMessageSizeBytes: common.maximumMessageSizeBytes,
  global: common.global,
  supportedCompressors: ['ZSTD'],
  contentAddressableStorageServer: {
    contentAddressableStorage: {
      chunkStorage: {
        existenceCaching: {
          backend: topology.chunkStorage,
          existenceCache: existenceCache,
        },
      },
      chunkMappingStorage: {
        existenceCaching: {
          backend: topology.chunkMappingStorage,
          existenceCache: existenceCache,
        },
      },
      cdcParameterCache: topology.cdcParameterCache,
    },
    getAuthorizer: jjServer,
    putAuthorizer: jjServer,
    findMissingAuthorizer: jjServer,
    maximumChunkCount: 100000,
  },
  actionCache: {
    backend: {
      actionResultExpiring: {
        backend: {
          hierarchicalInstanceNames: topology.actionCache,
        },
        minimumValidity: '604800s',
        maximumValidityJitter: '86400s',
        minimumTimestamp: '2026-11-25T00:00:00Z',
      },
    },
    getAuthorizer: jjServer,
    putAuthorizer: { deny: {} },
  },
  fileSystemAccessCache: {
    backend: topology.fileSystemAccessCache,
    getAuthorizer: jjServer,
    putAuthorizer: { deny: {} },
  },
  executeAuthorizer: executeTier,
}
