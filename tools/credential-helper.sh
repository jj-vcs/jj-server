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

# Bazel / EngFlow Credential Helper for jj-server bazel-build Gateway.
# Spec: https://github.com/EngFlow/credential-helper-spec
#
# Usage: credential-helper.sh get
# Drains stdin JSON (e.g. {"uri":"grpcs://..."}) and outputs:
#   {"headers":{"Authorization":["Bearer <token>"]}}
#
# Environment overrides:
#   JJ_SERVER_GCLOUD_BIN      Path to gcloud binary (default: gcloud)
#   JJ_SERVER_AUDIENCE        Optional --audiences=<value> for print-identity-token
#   JJ_SERVER_IMPERSONATE_SA  Optional --impersonate-service-account=<email>

if [[ $# -ne 1 ]]; then
  echo "credential-helper.sh: expected 1 argument ('get'), got $#" >&2
  exit 2
fi

subcommand="$1"
if [[ "${subcommand}" != "get" ]]; then
  echo "credential-helper.sh: unsupported subcommand: ${subcommand}" >&2
  exit 2
fi

# Drain stdin JSON request so Bazel does not observe EPIPE.
if [[ ! -t 0 ]]; then
  cat >/dev/null
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -f "${script_dir}/lib/load_env.sh" ]]; then
  # shellcheck source=lib/load_env.sh
  source "${script_dir}/lib/load_env.sh"
fi

gcloud_bin="${JJ_SERVER_GCLOUD_BIN:-gcloud}"
gcloud_args=(auth print-identity-token)

if [[ -n "${JJ_SERVER_AUDIENCE:-}" ]]; then
  gcloud_args+=("--audiences=${JJ_SERVER_AUDIENCE}")
fi

if [[ -n "${JJ_SERVER_IMPERSONATE_SA:-}" ]]; then
  gcloud_args+=("--impersonate-service-account=${JJ_SERVER_IMPERSONATE_SA}")
fi

if ! raw_token="$("${gcloud_bin}" "${gcloud_args[@]}")"; then
  echo "credential-helper.sh: gcloud auth print-identity-token failed" >&2
  exit 1
fi

# Trim trailing whitespace (spaces, tabs, CR, LF).
token="${raw_token%"${raw_token##*[![:space:]]}"}"

if [[ -z "${token}" ]]; then
  echo "credential-helper.sh: received empty identity token" >&2
  exit 1
fi

# Reject multiline tokens without ever printing token contents to stderr.
if [[ "${token}" == *$'\n'* || "${token}" == *$'\r'* ]]; then
  echo "credential-helper.sh: received multiline identity token" >&2
  exit 1
fi

# Reject whitespace, quotes, or backslashes that would break Bearer/JSON syntax.
if [[ "${token}" =~ [[:space:]\"\\] ]]; then
  echo "credential-helper.sh: received malformed identity token" >&2
  exit 1
fi

printf '{"headers":{"Authorization":["Bearer %s"]}}\n' "${token}"
