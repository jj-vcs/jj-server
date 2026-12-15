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

# Zero-mocks full Linux kernel history replay & Spanner Graph vs PostgreSQL
# benchmark driver for jj-server.
#
# Usage:
#   run_linux_replay.sh [--dry-run] [--allow-live]
#                       [--mode full|ingest|live-window|verify|report-only|swarm-multiway-merge-test]
#                       [--backend spanner-graph|postgres]
#                       [--objects window-closure|all]
#                       [--repo-dir DIR] [--server URL] [--admin-server URL]
#                       [--stage-files-repo[=DIR]] [--staged-repo-dir DIR]
#                       [--stage-only] [--force-restage]
#                       [--meta-server URL]
#                       [--project ID] [--repo ID] [--since-ref REF] [--end-ref REF]
#                       [--live-window-commits N] [--workers N] [--batch-size N]
#                       [--categories 5..8] [--merge-arity 2..8]
#                       [--rebase-turbulence-pct 0..50] [--agent-mode agy|jetski]
#                       [--conflict-verify kbuild|syntax|structural]
#                       [--swarm-max-pulls-per-lane N]
#                       [--swarm-skip-closure-upload[=true|false]]
#                       [--swarm-plan-only]
#                       [--broker-url URL] [--marina-launcher-url URL]
#                       [--agent-template-agy NAME]
#                       [--run-id ID] [--out-dir DIR] [--report-out FILE]
#
# Raw JSON outputs and checkpoints are written strictly outside any .citc
# workspace or repository tree under:
#   ${WORK_ROOT}/linux_kernel_replay/<run_id>/
set -euo pipefail
shopt -s inherit_errexit

export PATH="${HOME}/.local/bin:${HOME}/.cargo/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JJS_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../../tools/lib/load_env.sh
source "${JJS_ROOT}/tools/lib/load_env.sh"

RUN_ID="${RUN_ID:-lkr$(date -u +%m%d%H%M%S)}"
REPLAY_MODE="${REPLAY_MODE:-full}"
BACKEND="${BACKEND:-spanner-graph}"
OBJECTS_SCOPE="${OBJECTS_SCOPE:-window-closure}"
REPO_DIR="${REPO_DIR:-/data/linux.git}"
JJ_SERVER_URL="${JJ_SERVER_URL:-http://jj-server.jj-server-system.svc.cluster.local:50051}"
JJ_SERVER_ADMIN_SERVER="${JJ_SERVER_ADMIN_SERVER:-http://jj-server-admin.jj-server-system.svc.cluster.local:50052}"
JJ_SERVER_META="${JJ_SERVER_META:-http://jj-meta.jj-server-system.svc.cluster.local:50053}"
JJ_SERVER_PROJECT="${JJ_SERVER_PROJECT:-linux-kernel-replay}"
JJ_SERVER_REPO="${JJ_SERVER_REPO:-torvalds-linux}"
SINCE_REF="${SINCE_REF:-}"
END_REF="${END_REF:-}"
LIVE_WINDOW_COMMITS="${LIVE_WINDOW_COMMITS:-500}"
WORKERS="${WORKERS:-48}"
BATCH_SIZE="${BATCH_SIZE:-512}"
REPORT_OUT="${REPORT_OUT:-}"
SWARM_CATEGORIES="${SWARM_CATEGORIES:-8}"
SWARM_MERGE_ARITY="${SWARM_MERGE_ARITY:-4}"
SWARM_REBASE_TURBULENCE_PCT="${SWARM_REBASE_TURBULENCE_PCT:-25}"
SWARM_AGENT_MODE="${SWARM_AGENT_MODE:-agy}"
SWARM_CONFLICT_VERIFY="${SWARM_CONFLICT_VERIFY:-syntax}"
SWARM_MAX_PULLS_PER_LANE="${SWARM_MAX_PULLS_PER_LANE:-0}"
SWARM_SKIP_CLOSURE_UPLOAD="${SWARM_SKIP_CLOSURE_UPLOAD:-0}"
SWARM_PLAN_ONLY=0
BROKER_URL="${DEMO_SUBAGENT_BROKER_URL:-http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095}"
MARINA_LAUNCHER_URL="${MARINA_LAUNCHER_URL:-http://127.0.0.1:8096}"
AGENT_TEMPLATE_AGY="${AGENT_TEMPLATE_AGY:-demo-agent-agy-linux}"

_has_citc_ancestor() {
  local target="${1:-}"
  [[ -n "${target}" ]] || return 1
  local cur="${target}"
  while [[ -n "${cur}" ]]; do
    [[ -e "${cur}/.citc" ]] && return 0
    [[ "${cur}" == "/" ]] && break
    local next="${cur%/*}"
    [[ -z "${next}" ]] && next="/"
    [[ "${next}" == "${cur}" ]] && break
    cur="${next}"
  done
  return 1
}

DEFAULT_OUT_ROOT="${WORK_ROOT}/linux_kernel_replay"
if _has_citc_ancestor "${DEFAULT_OUT_ROOT}"; then
  DEFAULT_OUT_ROOT="/tmp/jj-server-work/linux_kernel_replay"
fi
OUT_DIR="${OUT_DIR:-}"
GOCACHE="${GOCACHE:-${DEFAULT_OUT_ROOT}/go-cache}"

DRY_RUN=0
ALLOW_LIVE="${LINUX_REPLAY_ALLOW_LIVE:-0}"
STAGE_FILES_REPO="${STAGE_FILES_REPO:-0}"
STAGE_ONLY=0
FORCE_RESTAGE=0
STAGED_REPO_DIR="${STAGED_REPO_DIR:-${WORK_ROOT}/linux-files.git}"
EXTRA_ARGS=()
REPLAY_BIN=""
GO_BIN="${GO_BIN:-}"

log() {
  printf '[linux-replay %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2
}

die() {
  log "ERROR: $*"
  exit 2
}

guard_outside_citc() {
  local raw="$1"
  local label="$2"
  local jjs_real
  jjs_real="$(realpath "${JJS_ROOT}")"
  if _has_citc_ancestor "${raw}" || [[ "${raw}" == "${JJS_ROOT}" || "${raw}" == "${JJS_ROOT}"/* || "${raw}" == "${jjs_real}" || "${raw}" == "${jjs_real}"/* ]]; then
    die "${label} (${raw}) must never resolve inside a .citc workspace or repository tree"
  fi
  mkdir -p "${raw}"
  local real
  real="$(realpath "${raw}")"
  if _has_citc_ancestor "${real}" || [[ "${real}" == "${jjs_real}" || "${real}" == "${jjs_real}"/* ]]; then
    die "${label} (${real}) must never resolve inside a .citc workspace or repository tree"
  fi
}

resolve_go_bin() {
  if [[ -n "${GO_BIN}" && -x "${GO_BIN}" ]]; then
    return 0
  fi
  if command -v go >/dev/null 2>&1; then
    GO_BIN="$(command -v go)"
    return 0
  fi
  if [[ -n "${GOROOT:-}" && -x "${GOROOT}/bin/go" ]]; then
    GO_BIN="${GOROOT}/bin/go"
    return 0
  fi
  die "go binary not found on PATH (set GO_BIN or install Go)"
}

parse_args() {
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --dry-run)
        DRY_RUN=1
        shift
        ;;
      --allow-live)
        ALLOW_LIVE=1
        shift
        ;;
      --mode)
        REPLAY_MODE="$2"
        shift 2
        ;;
      --mode=*)
        REPLAY_MODE="${1#*=}"
        shift
        ;;
      --backend)
        BACKEND="$2"
        shift 2
        ;;
      --backend=*)
        BACKEND="${1#*=}"
        shift
        ;;
      --objects)
        OBJECTS_SCOPE="$2"
        shift 2
        ;;
      --objects=*)
        OBJECTS_SCOPE="${1#*=}"
        shift
        ;;
      --repo-dir)
        REPO_DIR="$2"
        shift 2
        ;;
      --repo-dir=*)
        REPO_DIR="${1#*=}"
        shift
        ;;
      --stage-files-repo)
        STAGE_FILES_REPO=1
        shift
        ;;
      --stage-files-repo=*)
        STAGE_FILES_REPO=1
        STAGED_REPO_DIR="${1#*=}"
        shift
        ;;
      --staged-repo-dir)
        [[ "$#" -ge 2 ]] || die "missing value for --staged-repo-dir"
        STAGE_FILES_REPO=1
        STAGED_REPO_DIR="$2"
        shift 2
        ;;
      --staged-repo-dir=*)
        STAGE_FILES_REPO=1
        STAGED_REPO_DIR="${1#*=}"
        shift
        ;;
      --stage-only)
        STAGE_FILES_REPO=1
        STAGE_ONLY=1
        shift
        ;;
      --force-restage)
        FORCE_RESTAGE=1
        shift
        ;;
      --server)
        JJ_SERVER_URL="$2"
        shift 2
        ;;
      --server=*)
        JJ_SERVER_URL="${1#*=}"
        shift
        ;;
      --admin-server)
        JJ_SERVER_ADMIN_SERVER="$2"
        shift 2
        ;;
      --admin-server=*)
        JJ_SERVER_ADMIN_SERVER="${1#*=}"
        shift
        ;;
      --meta-server)
        [[ "$#" -ge 2 ]] || die "missing value for --meta-server"
        JJ_SERVER_META="$2"
        shift 2
        ;;
      --meta-server=*)
        JJ_SERVER_META="${1#*=}"
        shift
        ;;
      --project)
        JJ_SERVER_PROJECT="$2"
        shift 2
        ;;
      --project=*)
        JJ_SERVER_PROJECT="${1#*=}"
        shift
        ;;
      --repo)
        JJ_SERVER_REPO="$2"
        shift 2
        ;;
      --repo=*)
        JJ_SERVER_REPO="${1#*=}"
        shift
        ;;
      --since-ref)
        SINCE_REF="$2"
        shift 2
        ;;
      --since-ref=*)
        SINCE_REF="${1#*=}"
        shift
        ;;
      --end-ref)
        [[ "$#" -ge 2 ]] || die "missing value for --end-ref"
        END_REF="$2"
        shift 2
        ;;
      --end-ref=*)
        END_REF="${1#*=}"
        shift
        ;;
      --live-window-commits)
        LIVE_WINDOW_COMMITS="$2"
        shift 2
        ;;
      --live-window-commits=*)
        LIVE_WINDOW_COMMITS="${1#*=}"
        shift
        ;;
      --workers)
        WORKERS="$2"
        shift 2
        ;;
      --workers=*)
        WORKERS="${1#*=}"
        shift
        ;;
      --batch-size)
        BATCH_SIZE="$2"
        shift 2
        ;;
      --batch-size=*)
        BATCH_SIZE="${1#*=}"
        shift
        ;;
      --run-id)
        RUN_ID="$2"
        shift 2
        ;;
      --run-id=*)
        RUN_ID="${1#*=}"
        shift
        ;;
      --out-dir)
        OUT_DIR="$2"
        shift 2
        ;;
      --out-dir=*)
        OUT_DIR="${1#*=}"
        shift
        ;;
      --report-out)
        REPORT_OUT="$2"
        shift 2
        ;;
      --report-out=*)
        REPORT_OUT="${1#*=}"
        shift
        ;;
      --categories)
        [[ "$#" -ge 2 ]] || die "missing value for --categories"
        SWARM_CATEGORIES="$2"
        shift 2
        ;;
      --categories=*)
        SWARM_CATEGORIES="${1#*=}"
        shift
        ;;
      --merge-arity)
        [[ "$#" -ge 2 ]] || die "missing value for --merge-arity"
        SWARM_MERGE_ARITY="$2"
        shift 2
        ;;
      --merge-arity=*)
        SWARM_MERGE_ARITY="${1#*=}"
        shift
        ;;
      --rebase-turbulence-pct)
        [[ "$#" -ge 2 ]] || die "missing value for --rebase-turbulence-pct"
        SWARM_REBASE_TURBULENCE_PCT="$2"
        shift 2
        ;;
      --rebase-turbulence-pct=*)
        SWARM_REBASE_TURBULENCE_PCT="${1#*=}"
        shift
        ;;
      --agent-mode)
        [[ "$#" -ge 2 ]] || die "missing value for --agent-mode"
        SWARM_AGENT_MODE="$2"
        shift 2
        ;;
      --agent-mode=*)
        SWARM_AGENT_MODE="${1#*=}"
        shift
        ;;
      --conflict-verify)
        [[ "$#" -ge 2 ]] || die "missing value for --conflict-verify"
        SWARM_CONFLICT_VERIFY="$2"
        shift 2
        ;;
      --conflict-verify=*)
        SWARM_CONFLICT_VERIFY="${1#*=}"
        shift
        ;;
      --swarm-max-pulls-per-lane)
        [[ "$#" -ge 2 ]] || die "missing value for --swarm-max-pulls-per-lane"
        SWARM_MAX_PULLS_PER_LANE="$2"
        shift 2
        ;;
      --swarm-max-pulls-per-lane=*)
        SWARM_MAX_PULLS_PER_LANE="${1#*=}"
        shift
        ;;
      --swarm-skip-closure-upload)
        SWARM_SKIP_CLOSURE_UPLOAD=1
        shift
        ;;
      --swarm-skip-closure-upload=*)
        case "${1#*=}" in
          true) SWARM_SKIP_CLOSURE_UPLOAD=1 ;;
          false) SWARM_SKIP_CLOSURE_UPLOAD=0 ;;
          *) die "--swarm-skip-closure-upload must be true or false, got '${1#*=}'" ;;
        esac
        shift
        ;;
      --swarm-plan-only)
        SWARM_PLAN_ONLY=1
        shift
        ;;
      --broker-url)
        [[ "$#" -ge 2 ]] || die "missing value for --broker-url"
        BROKER_URL="$2"
        shift 2
        ;;
      --broker-url=*)
        BROKER_URL="${1#*=}"
        shift
        ;;
      --marina-launcher-url)
        [[ "$#" -ge 2 ]] || die "missing value for --marina-launcher-url"
        MARINA_LAUNCHER_URL="$2"
        shift 2
        ;;
      --marina-launcher-url=*)
        MARINA_LAUNCHER_URL="${1#*=}"
        shift
        ;;
      --agent-template-agy)
        [[ "$#" -ge 2 ]] || die "missing value for --agent-template-agy"
        AGENT_TEMPLATE_AGY="$2"
        shift 2
        ;;
      --agent-template-agy=*)
        AGENT_TEMPLATE_AGY="${1#*=}"
        shift
        ;;
      -h|--help)
        sed -n '1,26p' "$0"
        exit 0
        ;;
      *)
        EXTRA_ARGS+=("$1")
        shift
        ;;
    esac
  done
  if [[ -z "${OUT_DIR}" ]]; then
    OUT_DIR="${DEFAULT_OUT_ROOT}/${RUN_ID}"
  fi
}

build_binary() {
  guard_outside_citc "${OUT_DIR}" "OUT_DIR"
  guard_outside_citc "${GOCACHE}" "GOCACHE"
  local bin_dir="${OUT_DIR}/bin"
  mkdir -p "${bin_dir}"
  REPLAY_BIN="${bin_dir}/linux_replay"
  log "building pure-stdlib linux_replay binary (GOPROXY=off CGO_ENABLED=0) -> ${REPLAY_BIN}"
  (
    cd "${SCRIPT_DIR}"
    GOPROXY=off GOCACHE="${GOCACHE}" CGO_ENABLED=0 "${GO_BIN}" build -o "${REPLAY_BIN}" ./cmd/linux_replay
  )
}

# Resolves a worktree clone or bare clone to its git dir without failing on
# bare-repository guards or reftable config extensions.
resolve_git_dir() {
  local dir="$1"
  [[ -d "${dir}" ]] || return 1
  if [[ -d "${dir}/.git" ]]; then
    printf '%s\n' "${dir}/.git"
    return 0
  elif [[ -f "${dir}/.git" ]]; then
    local line
    line="$(cat "${dir}/.git" 2>/dev/null || true)"
    if [[ "${line}" == gitdir:* ]]; then
      local p="${line#gitdir:}"
      p="${p#"${p%%[![:space:]]*}"}"
      if [[ "${p}" != /* ]]; then
        p="${dir}/${p}"
      fi
      printf '%s\n' "${p}"
      return 0
    fi
  elif [[ -f "${dir}/HEAD" && -d "${dir}/objects" ]]; then
    printf '%s\n' "${dir}"
    return 0
  fi
  return 1
}

# Reads extensions.refstorage directly from git config so it works on any Git version.
detect_ref_storage() {
  local git_dir="$1"
  local cfg="${git_dir}/config"
  [[ -f "${cfg}" ]] || return 0
  git config --file "${cfg}" --get extensions.refstorage 2>/dev/null | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]' || true
}

# Prints a SHA-256 digest over every "<oid> <refname>" pair so a staged copy is
# reused or accepted only when all branches and tags match the source.
ref_set_digest() {
  local git_dir="$1"
  local refs
  refs="$(git --git-dir="${git_dir}" for-each-ref --format='%(objectname) %(refname)')" || return 1
  printf '%s\n' "${refs}" | sha256sum | cut -d' ' -f1
}

# Stages a Git 2.45+ reftable repository into a Git 2.39-compatible --ref-format=files
# bare mirror under dst_dir without modifying the source repository.
stage_files_repo() {
  local src_dir="$1"
  local dst_dir="$2"
  local src_git_dir
  src_git_dir="$(resolve_git_dir "${src_dir}")" || die "cannot stage '${src_dir}': not a valid Git repository (worktree or bare clone)"

  local dst_parent dst_name
  dst_parent="$(dirname "${dst_dir}")"
  dst_name="$(basename "${dst_dir}")"
  guard_outside_citc "${dst_parent}" "STAGED_REPO_DIR parent"
  local real_dst jjs_real
  real_dst="$(realpath "${dst_parent}")/${dst_name}"
  jjs_real="$(realpath "${JJS_ROOT}")"
  if _has_citc_ancestor "${real_dst}" || [[ "${real_dst}" == "${jjs_real}" || "${real_dst}" == "${jjs_real}"/* ]]; then
    die "STAGED_REPO_DIR (${real_dst}) must never resolve inside a .citc workspace or repository tree"
  fi

  # Never let the staging target overlap the source: the swap below runs rm -rf on it.
  local real_src_dir real_src_git p
  real_src_dir="$(realpath "${src_dir}")"
  real_src_git="$(realpath "${src_git_dir}")"
  for p in "${real_src_dir}" "${real_src_git}"; do
    if [[ "${real_dst}" == "${p}" || "${p}" == "${real_dst}/"* || "${real_dst}" == "${p}/"* ]]; then
      die "STAGED_REPO_DIR (${real_dst}) overlaps the source repository (${p}); choose a separate directory"
    fi
  done

  local refstorage
  refstorage="$(detect_ref_storage "${src_git_dir}")"
  if [[ "${STAGE_ONLY}" == "0" && "${refstorage}" != "reftable" ]]; then
    log "source repo ${src_dir} uses refstorage=${refstorage:-files}; skipping reftable conversion"
    return 0
  fi

  local src_head="" src_refs=""
  if ! src_head="$(git --git-dir="${src_git_dir}" rev-parse HEAD 2>/dev/null)"; then
    if [[ "${refstorage}" == "reftable" ]]; then
      die "source repo ${src_dir} uses extensions.refstorage=reftable, which current $(git --version) cannot read; run staging on a host with Git >= 2.45"
    fi
    src_head=""
  fi
  if [[ -n "${src_head}" ]]; then
    src_refs="$(ref_set_digest "${src_git_dir}")" || die "cannot list refs of source repo ${src_dir}"
  fi

  if [[ "${FORCE_RESTAGE}" == "0" && -d "${real_dst}" ]]; then
    local dst_git_dir
    if dst_git_dir="$(resolve_git_dir "${real_dst}")"; then
      local dst_refstorage dst_fmt dst_head=""
      dst_refstorage="$(detect_ref_storage "${dst_git_dir}")"
      dst_fmt="$(git config --file "${dst_git_dir}/config" --get core.repositoryformatversion 2>/dev/null || true)"
      dst_head="$(git --git-dir="${dst_git_dir}" rev-parse HEAD 2>/dev/null || true)"
      local dst_refs=""
      if [[ -n "${src_head}" ]]; then
        dst_refs="$(ref_set_digest "${dst_git_dir}" 2>/dev/null || true)"
      fi
      if [[ "${dst_refstorage}" != "reftable" && "${dst_fmt}" == "0" ]] && { [[ -z "${src_head}" && -f "${dst_git_dir}/HEAD" ]] || [[ -n "${src_head}" && "${dst_head}" == "${src_head}" && "${dst_refs}" == "${src_refs}" ]]; }; then
        log "reusing staged files-format repo ${real_dst} (HEAD=${dst_head:-empty}, refs sha256=${dst_refs:-n/a})"
        REPO_DIR="${real_dst}"
        return 0
      fi
    fi
  fi

  local tmp_dst="${real_dst}.staging.$$"
  rm -rf "${tmp_dst}"
  log "staging files-format mirror (${src_dir} [refstorage=${refstorage:-files}] -> ${real_dst})"
  if [[ "${refstorage}" == "reftable" ]]; then
    git clone --mirror --ref-format=files "${src_git_dir}" "${tmp_dst}" || {
      rm -rf "${tmp_dst}"
      die "git clone --mirror --ref-format=files failed (requires Git >= 2.45 for reftable source)"
    }
  else
    if ! git clone --mirror --ref-format=files "${src_git_dir}" "${tmp_dst}" 2>/dev/null; then
      rm -rf "${tmp_dst}"
      git clone --mirror "${src_git_dir}" "${tmp_dst}" || {
        rm -rf "${tmp_dst}"
        die "git clone --mirror failed for ${src_git_dir}"
      }
    fi
  fi

  local staged_refstorage staged_fmt staged_head=""
  staged_refstorage="$(detect_ref_storage "${tmp_dst}")"
  staged_fmt="$(git config --file "${tmp_dst}/config" --get core.repositoryformatversion 2>/dev/null || true)"
  if [[ -n "${staged_refstorage}" || "${staged_fmt}" != "0" ]]; then
    rm -rf "${tmp_dst}"
    die "staged repo verification failed: refstorage=${staged_refstorage} formatversion=${staged_fmt}"
  fi
  if [[ -n "${src_head}" ]]; then
    staged_head="$(git --git-dir="${tmp_dst}" rev-parse HEAD 2>/dev/null || true)"
    if [[ "${staged_head}" != "${src_head}" ]]; then
      rm -rf "${tmp_dst}"
      die "staged repo HEAD mismatch: got '${staged_head}', want '${src_head}'"
    fi
    local staged_refs
    staged_refs="$(ref_set_digest "${tmp_dst}" 2>/dev/null || true)"
    if [[ "${staged_refs}" != "${src_refs}" ]]; then
      rm -rf "${tmp_dst}"
      die "staged repo ref set mismatch: sha256 got '${staged_refs}', want '${src_refs}'"
    fi
  fi

  rm -rf "${real_dst}"
  mv "${tmp_dst}" "${real_dst}"
  REPO_DIR="${real_dst}"
  log "staged files-format repo ready at ${REPO_DIR} (formatversion=0, HEAD=${staged_head:-empty})"
}

# Accepts a worktree clone or a bare clone. `git -C` discovery refuses bare
# clones on hosts that set safe.bareRepository=explicit, so GIT_DIR is set.
is_git_repo() {
  local dir="$1"
  local candidate
  candidate="$(resolve_git_dir "${dir}")" || return 1
  GIT_DIR="${candidate}" git rev-parse --absolute-git-dir >/dev/null 2>&1
}

validate_swarm_flags() {
  if ! [[ "${SWARM_CATEGORIES}" =~ ^[0-9]+$ ]] || (( SWARM_CATEGORIES < 5 || SWARM_CATEGORIES > 8 )); then
    die "--categories must be an integer in [5, 8], got '${SWARM_CATEGORIES}'"
  fi
  if ! [[ "${SWARM_MERGE_ARITY}" =~ ^[0-9]+$ ]] || (( SWARM_MERGE_ARITY < 2 || SWARM_MERGE_ARITY > 8 )); then
    die "--merge-arity must be an integer in [2, 8], got '${SWARM_MERGE_ARITY}'"
  fi
  if ! [[ "${SWARM_REBASE_TURBULENCE_PCT}" =~ ^[0-9]+$ ]] || (( SWARM_REBASE_TURBULENCE_PCT < 0 || SWARM_REBASE_TURBULENCE_PCT > 50 )); then
    die "--rebase-turbulence-pct must be an integer in [0, 50], got '${SWARM_REBASE_TURBULENCE_PCT}'"
  fi
  case "${SWARM_AGENT_MODE}" in
    agy|jetski) ;;
    *) die "unsupported --agent-mode '${SWARM_AGENT_MODE}' (want agy|jetski)" ;;
  esac
  case "${SWARM_CONFLICT_VERIFY}" in
    kbuild|syntax|structural) ;;
    *) die "unsupported --conflict-verify '${SWARM_CONFLICT_VERIFY}' (want kbuild|syntax|structural)" ;;
  esac
  if ! [[ "${SWARM_MAX_PULLS_PER_LANE}" =~ ^[0-9]+$ ]]; then
    die "--swarm-max-pulls-per-lane must be an integer >= 0, got '${SWARM_MAX_PULLS_PER_LANE}'"
  fi
  case "${SWARM_SKIP_CLOSURE_UPLOAD}" in
    0|1) ;;
    *) die "SWARM_SKIP_CLOSURE_UPLOAD must be 0 or 1, got '${SWARM_SKIP_CLOSURE_UPLOAD}'" ;;
  esac
  if [[ "${SWARM_PLAN_ONLY}" == "1" && "${REPLAY_MODE}" != "swarm-multiway-merge-test" ]]; then
    die "--swarm-plan-only requires --mode=swarm-multiway-merge-test"
  fi
  if [[ "${REPLAY_MODE}" == "swarm-multiway-merge-test" ]]; then
    if [[ -z "${REPO_DIR// /}" ]]; then
      die "--repo-dir is strictly required and must not be empty for --mode=swarm-multiway-merge-test"
    fi
    if [[ "${DRY_RUN}" == "0" ]]; then
      if ! is_git_repo "${REPO_DIR}"; then
        die "--repo-dir '${REPO_DIR}' must be an existing valid Git repository (worktree or bare clone)"
      fi
    fi
  fi
}

main() {
  parse_args "$@"
  validate_swarm_flags
  guard_outside_citc "${OUT_DIR}" "OUT_DIR"
  guard_outside_citc "${GOCACHE}" "GOCACHE"

  if [[ "${STAGE_FILES_REPO}" == "1" ]]; then
    if [[ "${DRY_RUN}" == "1" ]]; then
      local dry_git_dir dry_refstorage=""
      if dry_git_dir="$(resolve_git_dir "${REPO_DIR}" 2>/dev/null)"; then
        dry_refstorage="$(detect_ref_storage "${dry_git_dir}")"
      fi
      log "[dry-run] stage-files-repo enabled: source=${REPO_DIR} refstorage=${dry_refstorage:-unknown} target=${STAGED_REPO_DIR}"
    elif [[ "${STAGE_ONLY}" == "1" ]]; then
      stage_files_repo "${REPO_DIR}" "${STAGED_REPO_DIR}"
      printf '%s\n' "${REPO_DIR}"
      return 0
    else
      stage_files_repo "${REPO_DIR}" "${STAGED_REPO_DIR}"
    fi
  fi

  resolve_go_bin

  if [[ "${DRY_RUN}" == "0" && "${SWARM_PLAN_ONLY}" == "0" && "${REPLAY_MODE}" != "report-only" ]]; then
    if [[ "${ALLOW_LIVE}" != "1" ]]; then
      die "refusing live execution without LINUX_REPLAY_ALLOW_LIVE=1 or --allow-live (pass --dry-run to validate offline)"
    fi
    jj_server_require_live_env
  fi

  bash -n "${SCRIPT_DIR}/run_linux_replay.sh" || die "bash -n check failed"
  build_binary

  local args=(
    --run-id "${RUN_ID}"
    --mode "${REPLAY_MODE}"
    --backend "${BACKEND}"
    --objects "${OBJECTS_SCOPE}"
    --repo-dir "${REPO_DIR}"
    --server "${JJ_SERVER_URL}"
    --admin-server "${JJ_SERVER_ADMIN_SERVER}"
    --meta-server "${JJ_SERVER_META}"
    --project "${JJ_SERVER_PROJECT}"
    --repo "${JJ_SERVER_REPO}"
    --live-window-commits "${LIVE_WINDOW_COMMITS}"
    --workers "${WORKERS}"
    --batch-size "${BATCH_SIZE}"
    --categories "${SWARM_CATEGORIES}"
    --merge-arity "${SWARM_MERGE_ARITY}"
    --rebase-turbulence-pct "${SWARM_REBASE_TURBULENCE_PCT}"
    --agent-mode "${SWARM_AGENT_MODE}"
    --conflict-verify "${SWARM_CONFLICT_VERIFY}"
    --swarm-max-pulls-per-lane "${SWARM_MAX_PULLS_PER_LANE}"
    --broker-url "${BROKER_URL}"
    --marina-launcher-url "${MARINA_LAUNCHER_URL}"
    --agent-template-agy "${AGENT_TEMPLATE_AGY}"
    --out-dir "${OUT_DIR}"
  )
  if [[ -n "${SINCE_REF}" ]]; then
    args+=(--since-ref "${SINCE_REF}")
  fi
  if [[ -n "${END_REF}" ]]; then
    args+=(--end-ref "${END_REF}")
  fi
  if [[ "${SWARM_SKIP_CLOSURE_UPLOAD}" == "1" ]]; then
    args+=(--swarm-skip-closure-upload)
  fi
  if [[ "${SWARM_PLAN_ONLY}" == "1" ]]; then
    args+=(--swarm-plan-only)
  fi
  if [[ -n "${REPORT_OUT}" ]]; then
    args+=(--report-out "${REPORT_OUT}")
  fi
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi
  if [[ "${ALLOW_LIVE}" == "1" && "${DRY_RUN}" == "0" && "${SWARM_PLAN_ONLY}" == "0" && "${REPLAY_MODE}" != "report-only" ]]; then
    args+=(--allow-live)
  fi
  local extra
  for extra in "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"; do
    args+=("${extra}")
  done

  log "executing ${REPLAY_BIN} (mode=${REPLAY_MODE}, backend=${BACKEND}, objects=${OBJECTS_SCOPE}, out_dir=${OUT_DIR})"
  "${REPLAY_BIN}" "${args[@]}"
}

main "$@"
