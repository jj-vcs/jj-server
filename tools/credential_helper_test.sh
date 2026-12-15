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

# Offline unit test suite for credential-helper.sh, developer.bazelrc,
# and render_remote_bazelrc.sh. Uses a temporary mock gcloud binary in $TMPDIR.

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
helper="${script_dir}/credential-helper.sh"
bazelrc="${script_dir}/developer.bazelrc"
renderer="${script_dir}/render_remote_bazelrc.sh"

base_tmp="${TMPDIR:-/tmp}"
mkdir -p "${base_tmp}"
work_dir="$(mktemp -d "${base_tmp%/}/jj_server_cred_helper_test.XXXXXX")"
trap 'rm -rf "${work_dir}"' EXIT

# Isolate env-file resolution from host ~/.config/jj-server/env.
export XDG_CONFIG_HOME="${work_dir}/xdg"
unset JJ_SERVER_ENV_FILE || true

mock_gcloud="${work_dir}/gcloud"
args_file="${work_dir}/gcloud_args.txt"

cat > "${mock_gcloud}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

if [[ -n "${MOCK_GCLOUD_ARGS_FILE:-}" ]]; then
  printf '%s\n' "$@" > "${MOCK_GCLOUD_ARGS_FILE}"
fi

mode="${MOCK_GCLOUD_MODE:-ok}"
case "${mode}" in
  ok)
    printf '%s\n' "${MOCK_GCLOUD_TOKEN:-mock-id-token-123}"
    ;;
  trailing_ws)
    printf '%s  \t\r\n' "${MOCK_GCLOUD_TOKEN:-mock-trimmed-token}"
    ;;
  multiline)
    printf 'secret-line-1\nsecret-line-2\n'
    ;;
  empty)
    printf '   \r\n'
    ;;
  fail)
    echo "simulated gcloud error" >&2
    exit 42
    ;;
  *)
    echo "unknown MOCK_GCLOUD_MODE=${mode}" >&2
    exit 99
    ;;
esac
EOF
chmod +x "${mock_gcloud}"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

pass() {
  echo "PASS: $*"
}

assert_executable() {
  local path="$1"
  [[ -x "${path}" ]] || fail "expected executable file: ${path}"
}

assert_executable "${helper}"
assert_executable "${renderer}"
assert_executable "${script_dir}/credential_helper_test.sh"
pass "all helper scripts are executable"

# Test 1: Basic `get` with JSON stdin -> exact credential helper JSON output.
rm -f "${args_file}"
stdout_1="$(
  JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" \
  MOCK_GCLOUD_ARGS_FILE="${args_file}" \
  MOCK_GCLOUD_MODE="ok" \
  MOCK_GCLOUD_TOKEN="test-jwt-header.payload.sig" \
  "${helper}" get <<< '{"uri":"grpcs://build.jj-server.example.com:443"}'
)"
python3 - "${stdout_1}" <<'PY'
import json
import sys

raw = sys.argv[1]
parsed = json.loads(raw)
expected = {"headers": {"Authorization": ["Bearer test-jwt-header.payload.sig"]}}
assert parsed == expected, f"unexpected JSON: {parsed!r} != {expected!r}"
PY
python3 - "${args_file}" <<'PY'
import pathlib
import sys

args = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
assert args == ["auth", "print-identity-token"], f"unexpected gcloud args: {args!r}"
PY
pass "basic get returns valid Authorization Bearer JSON and calls print-identity-token"

# Test 2: Trailing whitespace trimming.
stdout_2="$(
  JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" \
  MOCK_GCLOUD_MODE="trailing_ws" \
  MOCK_GCLOUD_TOKEN="trimmed-token-abc" \
  "${helper}" get <<< '{"uri":"grpcs://build.jj-server.example.com:443"}'
)"
python3 - "${stdout_2}" <<'PY'
import json
import sys

parsed = json.loads(sys.argv[1])
expected = {"headers": {"Authorization": ["Bearer trimmed-token-abc"]}}
assert parsed == expected, f"trailing whitespace not trimmed: {parsed!r}"
PY
pass "trailing whitespace is trimmed from gcloud output"

# Test 3: Optional JJ_SERVER_AUDIENCE and JJ_SERVER_IMPERSONATE_SA forwarding.
rm -f "${args_file}"
stdout_3="$(
  JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" \
  MOCK_GCLOUD_ARGS_FILE="${args_file}" \
  JJ_SERVER_AUDIENCE="jj-server-build" \
  JJ_SERVER_IMPERSONATE_SA="jj-server-ci@my-gcp-project.iam.gserviceaccount.com" \
  MOCK_GCLOUD_TOKEN="ci-token-xyz" \
  "${helper}" get <<< '{"uri":"grpcs://build.jj-server.example.com:443"}'
)"
python3 - "${stdout_3}" "${args_file}" <<'PY'
import json
import pathlib
import sys

parsed = json.loads(sys.argv[1])
assert parsed == {"headers": {"Authorization": ["Bearer ci-token-xyz"]}}, parsed
args = pathlib.Path(sys.argv[2]).read_text(encoding="utf-8").splitlines()
expected_args = [
    "auth",
    "print-identity-token",
    "--audiences=jj-server-build",
    "--impersonate-service-account=jj-server-ci@my-gcp-project.iam.gserviceaccount.com",
]
assert args == expected_args, f"unexpected forwarded flags: {args!r}"
PY
pass "JJ_SERVER_AUDIENCE and JJ_SERVER_IMPERSONATE_SA flags are forwarded"

# Test 4: Invalid subcommand (`store`) fails non-zero and does not invoke gcloud.
rm -f "${args_file}"
set +e
err_4="$(JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" MOCK_GCLOUD_ARGS_FILE="${args_file}" "${helper}" store 2>&1 >/dev/null)"
rc_4=$?
set -e
[[ "${rc_4}" -ne 0 ]] || fail "expected non-zero exit for invalid subcommand 'store'"
[[ -n "${err_4}" ]] || fail "expected concise stderr message for invalid subcommand"
[[ ! -e "${args_file}" ]] || fail "gcloud must not be invoked on invalid subcommand"
pass "invalid subcommand 'store' rejected with non-zero exit"

# Test 5: Missing subcommand fails non-zero.
set +e
err_5="$(JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" "${helper}" 2>&1 >/dev/null)"
rc_5=$?
set -e
[[ "${rc_5}" -ne 0 ]] || fail "expected non-zero exit when subcommand is missing"
[[ -n "${err_5}" ]] || fail "expected concise stderr message when subcommand is missing"
pass "missing subcommand rejected with non-zero exit"

# Test 6: Empty token fails non-zero.
set +e
out_6="$(JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" MOCK_GCLOUD_MODE="empty" "${helper}" get <<< '{}' 2>"${work_dir}/err6.txt")"
rc_6=$?
set -e
[[ "${rc_6}" -ne 0 ]] || fail "expected non-zero exit for empty token"
[[ -z "${out_6}" ]] || fail "expected empty stdout on empty token"
[[ -s "${work_dir}/err6.txt" ]] || fail "expected stderr message on empty token"
pass "empty token rejected with non-zero exit"

# Test 7: Non-zero gcloud exit fails non-zero.
set +e
out_7="$(JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" MOCK_GCLOUD_MODE="fail" "${helper}" get <<< '{}' 2>"${work_dir}/err7.txt")"
rc_7=$?
set -e
[[ "${rc_7}" -ne 0 ]] || fail "expected non-zero exit when gcloud fails"
[[ -z "${out_7}" ]] || fail "expected empty stdout when gcloud fails"
[[ -s "${work_dir}/err7.txt" ]] || fail "expected stderr message when gcloud fails"
pass "non-zero gcloud exit propagates failure"

# Test 8: Multiline token fails non-zero and never logs token contents to stderr.
set +e
out_8="$(JJ_SERVER_GCLOUD_BIN="${mock_gcloud}" MOCK_GCLOUD_MODE="multiline" "${helper}" get <<< '{}' 2>"${work_dir}/err8.txt")"
rc_8=$?
set -e
[[ "${rc_8}" -ne 0 ]] || fail "expected non-zero exit for multiline token"
[[ -z "${out_8}" ]] || fail "expected empty stdout for multiline token"
if grep -q "secret-line" "${work_dir}/err8.txt"; then
  fail "token contents leaked to stderr on multiline rejection"
fi
pass "multiline token rejected without leaking token to stderr"

# Test 9: Validate developer.bazelrc required flags for build:remote and build:ci.
python3 - "${bazelrc}" <<'PY'
import pathlib
import sys

content = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
lines = [line.strip() for line in content.splitlines() if line.strip() and not line.strip().startswith("#")]

remote_lines = [l for l in lines if l.startswith("build:remote ")]
ci_lines = [l for l in lines if l.startswith("build:ci ")]

required_remote = [
    "--remote_executor=grpcs://<BUILD_HOST>",
    "--remote_instance_name=jj-server/dev",
    "--credential_helper=<BUILD_HOST>=%workspace%/tools/credential-helper.sh",
    "--remote_download_outputs=minimal",
    "--remote_cache_compression",
    "--noremote_upload_local_results",
    "--remote_timeout=600",
    "--remote_retries=5",
]
for flag in required_remote:
    expected_line = f"build:remote {flag}"
    assert expected_line in remote_lines, f"missing in developer.bazelrc: {expected_line}"

required_ci = [
    "--remote_executor=grpcs://<BUILD_HOST>",
    "--remote_instance_name=jj-server",
    "--credential_helper=<BUILD_HOST>=%workspace%/tools/credential-helper.sh",
]
for flag in required_ci:
    expected_line = f"build:ci {flag}"
    assert expected_line in ci_lines, f"missing in developer.bazelrc: {expected_line}"

assert "build:ci --noremote_upload_local_results" not in ci_lines, "build:ci should allow uploading results"
PY
pass "developer.bazelrc contains all required remote and ci flags"

# Test 10: render_remote_bazelrc.sh renders BUILD_HOST cleanly outside the repository.
rendered_out="${work_dir}/rendered.bazelrc"
"${renderer}" "build.jj-server.example.com" "${rendered_out}"
python3 - "${rendered_out}" <<'PY'
import pathlib
import sys

rendered = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
assert "<BUILD_HOST>" not in rendered, "placeholder <BUILD_HOST> left unrendered"
assert "build:remote --remote_executor=grpcs://build.jj-server.example.com" in rendered
assert "build:remote --credential_helper=build.jj-server.example.com=%workspace%/tools/credential-helper.sh" in rendered
assert "build:ci --remote_executor=grpcs://build.jj-server.example.com" in rendered
assert "build:ci --credential_helper=build.jj-server.example.com=%workspace%/tools/credential-helper.sh" in rendered
PY
set +e
"${renderer}" "build.jj-server.example.com" "${script_dir}/should_fail.bazelrc" 2>/dev/null
rc_repo=$?
set -e
[[ "${rc_repo}" -ne 0 ]] || fail "render_remote_bazelrc.sh must refuse writing inside tools/"
ln -s "${script_dir}" "${work_dir}/repo_link"
set +e
"${renderer}" "build.jj-server.example.com" "${work_dir}/repo_link/should_fail.bazelrc" 2>/dev/null
rc_link=$?
set -e
[[ "${rc_link}" -ne 0 ]] || fail "render_remote_bazelrc.sh must refuse writing through a symlink into the repository"
pass "render_remote_bazelrc.sh renders BUILD_HOST and blocks repository writes"

echo "ALL TESTS PASSED"
