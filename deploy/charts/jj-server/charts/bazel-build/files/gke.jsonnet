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

local url = std.extVar('GKE_JWKS_URI');
local isInCluster =
  std.startsWith(url, 'https://172.')
  || std.startsWith(url, 'https://10.')
  || std.startsWith(url, 'https://192.168.')
  || std.startsWith(url, 'https://kubernetes.');
{
  httpClient: {
    tls: if isInCluster then {
      serverCertificateAuthorities: importstr '/var/run/secrets/kubernetes.io/serviceaccount/ca.crt',
    } else {},
    [if isInCluster then 'addHeaders']: [
      {
        header: 'Authorization',
        values: ['Bearer ' + std.rstripChars(importstr '/var/run/secrets/kubernetes.io/serviceaccount/token', '\n\r ')],
      },
    ],
  },
  jwksUrl: url,
  configMapNamespace: 'jj-server-build',
  configMapName: 'bazel-build-jwks-gke',
  configMapKey: 'gke.json',
}
