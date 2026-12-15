#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PROTOS=(
  commit_store/backend.proto
  commit_store/op_store.proto
  jjserver/v1/workspaces.proto
  jjserver/v1/admin.proto
  jjserver/v1/provenance.proto
  jjserver/v1/store_ext.proto
)

if [[ -f jjserver/build/v1/builds.proto ]]; then
  PROTOS+=(jjserver/build/v1/builds.proto)
fi

protoc -I . \
  --go_out=. --go_opt=module=jjserver.io/jjserver/proto \
  --go-grpc_out=. --go-grpc_opt=module=jjserver.io/jjserver/proto \
  "${PROTOS[@]}"
