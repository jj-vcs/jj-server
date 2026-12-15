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

# Renders developer.bazelrc with a concrete BUILD_HOST into a target output file
# (for example under ${TMPDIR:-/tmp}/jj-server-work/...) without modifying
# tracked repository files.
#
# Usage:
#   render_remote_bazelrc.sh <BUILD_HOST> <OUTPUT_FILE>
#   render_remote_bazelrc.sh --host <BUILD_HOST> --out <OUTPUT_FILE>

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
# shellcheck source=lib/load_env.sh
source "${script_dir}/lib/load_env.sh"
template_file="${script_dir}/developer.bazelrc"

build_host=""
output_file=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host)
      [[ $# -ge 2 ]] || { echo "render_remote_bazelrc.sh: --host requires a value" >&2; exit 2; }
      build_host="$2"
      shift 2
      ;;
    --out)
      [[ $# -ge 2 ]] || { echo "render_remote_bazelrc.sh: --out requires a value" >&2; exit 2; }
      output_file="$2"
      shift 2
      ;;
    -h|--help)
      echo "Usage: render_remote_bazelrc.sh <BUILD_HOST> <OUTPUT_FILE>"
      exit 0
      ;;
    -*)
      echo "render_remote_bazelrc.sh: unknown option: $1" >&2
      exit 2
      ;;
    *)
      if [[ -z "${build_host}" ]]; then
        build_host="$1"
      elif [[ -z "${output_file}" ]]; then
        output_file="$1"
      else
        echo "render_remote_bazelrc.sh: unexpected argument: $1" >&2
        exit 2
      fi
      shift
      ;;
  esac
done

if [[ -z "${build_host}" || -z "${output_file}" ]]; then
  echo "Usage: render_remote_bazelrc.sh <BUILD_HOST> <OUTPUT_FILE>" >&2
  exit 2
fi

if [[ "${build_host}" =~ [[:space:]/] || "${build_host}" == *"://"* || "${build_host}" == "<BUILD_HOST>" ]]; then
  echo "render_remote_bazelrc.sh: invalid BUILD_HOST: ${build_host}" >&2
  exit 2
fi

if [[ ! -f "${template_file}" ]]; then
  echo "render_remote_bazelrc.sh: missing template: ${template_file}" >&2
  exit 1
fi

out_dir="$(dirname "${output_file}")"
mkdir -p "${out_dir}"
repo_real="$(cd "${repo_root}" && pwd -P)"
out_abs_dir="$(cd "${out_dir}" && pwd)"
out_real_dir="$(cd "${out_dir}" && pwd -P)"
out_abs="${out_abs_dir}/$(basename "${output_file}")"
out_real="${out_real_dir}/$(basename "${output_file}")"

if [[ "${out_abs}" == "${repo_root}"/* || "${out_abs}" == "${script_dir}"/* || "${out_real}" == "${repo_real}"/* ]]; then
  echo "render_remote_bazelrc.sh: refusing to write inside repository path: ${out_abs}" >&2
  exit 2
fi

python3 - "${template_file}" "${build_host}" "${out_abs}" <<'PY'
import pathlib
import sys

template_path = pathlib.Path(sys.argv[1])
build_host = sys.argv[2]
out_path = pathlib.Path(sys.argv[3])

content = template_path.read_text(encoding="utf-8")
if "<BUILD_HOST>" not in content:
    sys.stderr.write("render_remote_bazelrc.sh: template contains no <BUILD_HOST> placeholder\n")
    sys.exit(1)

rendered = content.replace("<BUILD_HOST>", build_host)
out_path.write_text(rendered, encoding="utf-8")
PY
