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

# Checks a repository imported with `jj server import-git` against its Git source.
#
# The script exports the repository from the server with `jj server export-git` into a temporary
# bare Git repository and checks the source refs against it. git_bridge keeps Git SHA-1 ids, and
# a commit id covers its whole history and tree (parents, paths, bytes, modes, symlink targets),
# so a ref whose commit is in the export together with every object reachable from it has the
# same history and contents there. For each source ref:
#   - a local branch must point at the same commit in the export;
#   - a tag (peeled to its commit), remote-tracking branch, HEAD or other revision must have its
#     commit in the export, since export-git writes their commits but no refs for them;
#   - every commit, tree and blob reachable from it must be in the export.
# Without --ref it checks every local branch, tag, remote-tracking branch and HEAD that
# import-git reads, and the export must have no local branch that the source lacks. With --ref
# it checks only the given refs, and other branches in the export are ignored.
#
# On a mismatch it names the refs that differ, then reports the oldest commits reachable from the
# checked source refs that the export does not have: a commit whose contents changed is paired
# with an exported commit that the source lacks and that has the same parents, author, committer
# and subject, and the first differing paths are listed; a commit with no such pair is reported
# as missing. It also reports the oldest exported commits that the exported counterparts of the
# checked refs reach but the checked refs do not.
#
# Limitations: a bug that makes import and export wrong in the same way passes. The export has no
# refs for tags and remote-tracking branches, so only their commits are checked, not their names.
# The importer skips non-UTF-8 ref names and rejects legacy file modes such as 100664, so a
# source with either differs by design.
#
# Requires bash 4.4 or later and Git 2.31 or later.
#
# Exit status: 0 when the import matches, 1 on a mismatch or a failed export, 2 on bad usage.
#
# main() lists the steps; each step is a function below it.

set -eEuo pipefail
# A failing helper (say `sort` when $TMPDIR is full) exits 1 like a failed check, keeping 2 for
# bad usage; -E applies the trap inside functions and subshells too.
trap 'exit 1' ERR
export LC_ALL=C

# Read the repositories like git_bridge (see `git_command` in lib/src/git_bridge/git_repo.rs): no
# inherited repository overrides, config overrides or replace refs, so neither side sees refs or
# objects the importer did not. Unlike git_bridge, global and system config stay on (from their
# default locations), so `safe.directory` still admits a source owned by another user.
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
  GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_NAMESPACE GIT_SHALLOW_FILE GIT_REPLACE_REF_BASE \
  GIT_CONFIG_PARAMETERS GIT_CONFIG_COUNT GIT_CONFIG_SYSTEM
export GIT_NO_REPLACE_OBJECTS=1
# Only the jj export needs the server credential; keep it out of every git process.
git() { env -u JJ_SERVER_CLIENT_AUTH_TOKEN -u JJ_SERVER_CLIENT_AUTH_TOKEN_FILE git "$@"; }

main() {
  read_options "$@"
  check_source          # the source is a Git repository and every --ref is a commit in it
  find_jj               # as an absolute path, since the export runs in a temporary directory
  make_temp_dir         # removed when the script exits
  select_refs           # the source refs to check, with their commits
  export_repository     # jj server export-git --bare into $tmp/export.git
  check_branches        # each selected branch points at the same commit in the export
  check_tips            # the commits of the other selected refs are in the export
  check_extra_branches  # without --ref: the export has no branch the source lacks
  check_objects         # every object reachable from the selected refs is in the export
  report                # exits 0 when nothing differs, else explains the mismatch and exits 1
}

usage() {
  cat <<'EOF'
Usage: check-git-import.sh --source <git-repo> --server <url> --repo-id <id> [options]

Options:
  --source <path>      Git repository the import read from (working tree or .git directory)
  --server <url>       jj-server URL, for example http://127.0.0.1:8080
  --repo-id <id>       jj-server repository the import wrote to
  --project-id <id>    Project of the repository (needs write credentials; omit for read-only)
  --ref <rev>          Source branch, tag or revision to check; repeat for more (default: every
                       local branch, tag, remote-tracking branch and HEAD)
  --jj <path>          jj binary with the `jj server` commands (default: $JJ, then jj on PATH)
  --max-paths <n>      Differing paths listed per commit (default: 10)
  -h, --help           Show this help

Environment:
  TMPDIR               Directory for the temporary export (default: /tmp). The export holds
                       every object of the repository as a loose file, so a large repository
                       may not fit in a tmpfs /tmp.
EOF
}

die_usage() {
  echo "error: $*" >&2
  echo "Run with --help for usage." >&2
  exit 2
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# bash 4 for associative arrays, and 4.4 because older versions treat "${refs[@]}" on an empty
# array as unbound under `set -u`.
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
  die_usage "bash 4.4 or later is required (this is $BASH_VERSION)"

source_dir=""
server=""
repo_id=""
project_id=""
refs=()
jj_bin="${JJ:-jj}"
max_paths=10

read_options() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --source) source_dir="${2-}"; shift 2 || die_usage "--source needs a value" ;;
      --server) server="${2-}"; shift 2 || die_usage "--server needs a value" ;;
      --repo-id) repo_id="${2-}"; shift 2 || die_usage "--repo-id needs a value" ;;
      --project-id) project_id="${2-}"; shift 2 || die_usage "--project-id needs a value" ;;
      --ref) refs+=("${2-}"); shift 2 || die_usage "--ref needs a value" ;;
      --jj) jj_bin="${2-}"; shift 2 || die_usage "--jj needs a value" ;;
      --max-paths) max_paths="${2-}"; shift 2 || die_usage "--max-paths needs a value" ;;
      -h | --help) usage; exit 0 ;;
      *) die_usage "unknown argument: $1" ;;
    esac
  done

  [[ -n "$source_dir" ]] || die_usage "--source is required"
  [[ -n "$server" ]] || die_usage "--server is required"
  [[ -n "$repo_id" ]] || die_usage "--repo-id is required"
  [[ "$max_paths" =~ ^[0-9]+$ ]] || die_usage "--max-paths must be a number"
}

check_source() {
  src_git_dir="$(git -C "$source_dir" rev-parse --absolute-git-dir 2>&1)" ||
    die_usage "--source is not a usable Git repository: $source_dir: $src_git_dir"
  # A linked worktree's git dir has no objects of its own; --git-path follows its commondir.
  # Git before 2.31 does not reject --path-format: rev-parse passes an option it does not know
  # through, so it prints that option and a relative path and exits 0. Accept one absolute path.
  src_objects="$(git -C "$source_dir" rev-parse --path-format=absolute --git-path objects)" ||
    src_objects=""
  [[ "$src_objects" == /* && "$src_objects" != *$'\n'* ]] ||
    die_usage "Git 2.31 or later is required (for git rev-parse --path-format=absolute)"

  local ref
  for ref in "${refs[@]}"; do
    # A rev-list option such as --branches selects refs that the export side cannot match.
    [[ "$ref" != -* ]] || die_usage "--ref takes a branch, tag or revision, not an option: $ref"
    src_git rev-parse --verify --quiet "$ref^{commit}" >/dev/null ||
      die_usage "--ref $ref is not a commit in $source_dir"
  done
}

src_git() { git --git-dir "$src_git_dir" "$@"; }
exp_git() { git --git-dir "$export_git" "$@"; }

find_jj() {
  if [[ "$jj_bin" == */* ]]; then
    [[ -x "$jj_bin" ]] || die_usage "jj binary not found: $jj_bin (set --jj or JJ)"
    jj_bin="$(cd "$(dirname "$jj_bin")" && pwd)/$(basename "$jj_bin")"
  else
    jj_bin="$(command -v "$jj_bin")" || die_usage "jj binary not found: $jj_bin (set --jj or JJ)"
  fi
}

make_temp_dir() {
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-git-import.XXXXXX")"
  trap 'rm -rf "$tmp"' EXIT
  tmp="$(cd "$tmp" && pwd)"
  export_git="$tmp/export.git"
  problems="$tmp/problems.txt"
  : >"$problems"
}

# Writes $tmp/selected.txt, one tab-separated line per ref: its commit, its kind (branch, tag,
# remote, HEAD or revision) and its name without refs/heads/, refs/tags/ or refs/remotes/.
# $tmp/tips.txt gets the distinct commits.
select_refs() {
  if [[ ${#refs[@]} -eq 0 ]]; then
    select_default_refs
  else
    select_given_refs
  fi | awk '!seen[$0]++' >"$tmp/selected.txt"
  [[ -s "$tmp/selected.txt" ]] ||
    fail "the source has no branch, tag, remote-tracking branch or HEAD; nothing was compared"
  cut -f 1 "$tmp/selected.txt" | sort -u >"$tmp/tips.txt"
}

# The refs that import-git reads (`is_importable_git_ref` in lib/src/git_bridge/refs.rs), peeled
# to commits. A tag of a tree or blob is skipped, as the importer skips it.
select_default_refs() {
  {
    src_git for-each-ref --format='%(refname)' refs/heads refs/tags refs/remotes | awk '
      /^refs\/heads\// { b = substr($0, 12); if (b != ".invalid" && b != "HEAD") print; next }
      /^refs\/tags\// { print; next }
      /^refs\/remotes\// {
        r = substr($0, 14); i = index(r, "/")
        if (i < 2) next
        remote = substr(r, 1, i - 1); b = substr(r, i + 1)
        if (remote != "git" && index(remote, "@") == 0 && b != "" && b != "HEAD") print
      }'
    echo HEAD
  } | awk '{ print $0 "^{commit} " $0 }' |
    src_git cat-file --batch-check='%(objectname) %(rest)' | awk '
      $1 !~ /^[0-9a-f]+$/ { next }  # "<name>^{commit} missing": not a commit, or an unborn HEAD
      sub(/^refs\/heads\//, "", $2) { print $1 "\tbranch\t" $2; next }
      sub(/^refs\/tags\//, "", $2) { print $1 "\ttag\t" $2; next }
      sub(/^refs\/remotes\//, "", $2) { print $1 "\tremote\t" $2; next }
      { print $1 "\tHEAD\tHEAD" }'
}

select_given_refs() {
  local ref commit full
  for ref in "${refs[@]}"; do
    commit="$(src_git rev-parse --verify --quiet "$ref^{commit}")"
    full="$(src_git rev-parse --symbolic-full-name "$ref" 2>/dev/null)" || full=""
    case "$full" in
      refs/heads/*) printf '%s\tbranch\t%s\n' "$commit" "${full#refs/heads/}" ;;
      refs/tags/*) printf '%s\ttag\t%s\n' "$commit" "${full#refs/tags/}" ;;
      refs/remotes/*) printf '%s\tremote\t%s\n' "$commit" "${full#refs/remotes/}" ;;
      HEAD) printf '%s\tHEAD\tHEAD\n' "$commit" ;;
      *) printf '%s\trevision\t%s\n' "$commit" "$ref" ;;
    esac
  done
}

export_repository() {
  local args=(server export-git --bare --git-dir "$export_git" --server "$server" --repo-id "$repo_id")
  [[ -z "$project_id" ]] || args+=(--project-id "$project_id")
  echo "Exporting repository $repo_id from $(without_userinfo "$server")..."
  if ! (cd "$tmp" && "$jj_bin" "${args[@]}") >"$tmp/export.log" 2>&1; then
    echo "FAIL: jj server export-git failed:" >&2
    sed 's/^/  /' "$tmp/export.log" >&2
    exit 1
  fi
  # Export warns about bookmarks and heads it leaves out; the checks below report what that
  # leaves missing.
  grep -iE '^(warning|note):' "$tmp/export.log" | sed 's/^/  export: /' >&2 || true
  exp_git for-each-ref --format='%(objectname)%09%(refname:strip=2)' refs/heads \
    >"$tmp/export_branches.txt"
}

# Drops credentials from a URL such as https://user:token@host, so they stay out of CI logs.
without_userinfo() {
  local userinfo='^([A-Za-z][A-Za-z0-9+.-]*://)[^/@]*@(.*)$'
  if [[ "$1" =~ $userinfo ]]; then
    echo "${BASH_REMATCH[1]}${BASH_REMATCH[2]}"
  else
    echo "$1"
  fi
}

check_branches() {
  awk -F '\t' '
    FILENAME == ARGV[1] { exported[$2] = $1; next }
    $2 != "branch" { next }
    !($3 in exported) { print "branch " $3 " is at " $1 " in the source but missing in the export"; next }
    exported[$3] != $1 { print "branch " $3 " is at " $1 " in the source but " exported[$3] " in the export" }
  ' "$tmp/export_branches.txt" "$tmp/selected.txt" >>"$problems"
}

# Writes $tmp/present_tips.txt, the selected commits that the export has.
check_tips() {
  exp_git cat-file --batch-check='%(objectname) %(objecttype)' <"$tmp/tips.txt" |
    awk '$2 == "commit" { print $1 }' >"$tmp/present_tips.txt"
  awk -F '\t' '
    FILENAME == ARGV[1] { present[$1] = 1; next }
    $2 == "branch" || ($1 in present) { next }
    { label = $2 == "remote" ? "remote branch " $3 : $2 == "HEAD" ? "HEAD" : $2 " " $3
      print label " is at " $1 " in the source, which is missing from the export" }
  ' "$tmp/present_tips.txt" "$tmp/selected.txt" >>"$problems"
}

check_extra_branches() {
  [[ ${#refs[@]} -eq 0 ]] || return 0
  awk -F '\t' '
    FILENAME == ARGV[1] { if ($2 == "branch") source[$3] = 1; next }
    !($2 in source) { print "branch " $2 " is in the export at " $1 " but not in the source" }
  ' "$tmp/selected.txt" "$tmp/export_branches.txt" >>"$problems"
}

# A walk over every commit, tree and blob fails at the first missing one. Missing selected
# commits are already reported, so the walk starts from the others.
check_objects() {
  [[ -s "$tmp/present_tips.txt" ]] || return 0
  if ! exp_git rev-list --objects --stdin <"$tmp/present_tips.txt" >/dev/null 2>"$tmp/objects.log"; then
    echo "objects reachable from the source refs are missing from the export:" >>"$problems"
    sed 's/^/  /' "$tmp/objects.log" >>"$problems"
  fi
}

report() {
  if [[ -s "$problems" ]]; then
    echo "FAIL: the import does not match the Git source." >&2
    sed 's/^/  /' "$problems" >&2
    explain_mismatch
    exit 1
  fi
  local commit_count verb=match
  commit_count="$(src_git rev-list --count --stdin <"$tmp/tips.txt")"
  [[ ${#refs[@]} -eq 0 || "$(count_lines "$tmp/selected.txt")" -gt 1 ]] || verb=matches
  echo "OK: $(describe_selected_refs) $verb the Git source ($commit_count commits)."
  exit 0
}

# "2 branches, 3 tags, 1 remote branch and HEAD" without --ref; the refs themselves with it.
describe_selected_refs() {
  local parts=()
  if [[ ${#refs[@]} -eq 0 ]]; then
    parts+=("$(count_kind branch branch branches)" "$(count_kind tag tag tags)")
    parts+=("$(count_kind remote "remote branch" "remote branches")")
    if grep -q $'\tHEAD\t' "$tmp/selected.txt"; then parts+=(HEAD); fi
  else
    local _commit kind name
    while IFS=$'\t' read -r _commit kind name; do
      case "$kind" in
        remote) parts+=("remote branch $name") ;;
        HEAD) parts+=(HEAD) ;;
        *) parts+=("$kind $name") ;;
      esac
    done <"$tmp/selected.txt"
  fi
  join_words "${parts[@]}"
}

count_lines() { wc -l <"$1" | tr -d ' '; }

# Prints "<count> <singular|plural>" for the selected refs of kind $1.
count_kind() {
  local n
  n="$(awk -F '\t' -v kind="$1" '$2 == kind { n++ } END { print n + 0 }' "$tmp/selected.txt")"
  if [[ "$n" -eq 1 ]]; then echo "1 $2"; else echo "$n $3"; fi
}

# Joins its arguments as "a, b and c".
join_words() {
  local out="$1"
  shift
  while [[ $# -gt 1 ]]; do out+=", $1"; shift; done
  [[ $# -eq 0 ]] || out+=" and $1"
  echo "$out"
}

# Only the oldest differing commits matter: a descendant of a changed commit gets a new id just
# because its parent id changed.
explain_mismatch() {
  list_missing_commits
  oldest_commits "$tmp/missing.txt" "$src_git_dir" >"$tmp/missing_oldest.txt"
  : >"$tmp/export_only.txt"
  [[ ! -s "$tmp/missing_oldest.txt" ]] || list_export_only_commits
  oldest_commits "$tmp/export_only.txt" "$export_git" >"$tmp/export_only_oldest.txt"
  list_unexpected_commits
  oldest_commits "$tmp/extra.txt" "$export_git" >"$tmp/extra_oldest.txt"
  # Let the export repository read source objects, so diff-tree can compare trees across them.
  # Only now: every lookup in the export above must see the export's own objects alone.
  echo "$src_objects" >>"$export_git/objects/info/alternates" ||
    fail "cannot add the source objects as alternates of the export"

  report_source_commits
  report_unexpected_exports
  local descendants
  descendants=$(($(count_lines "$tmp/missing.txt") - $(count_lines "$tmp/missing_oldest.txt")))
  if [[ "$descendants" -gt 0 ]]; then
    echo "  $descendants more source commits differ only through an ancestor." >&2
  fi
}

# Writes $tmp/source_commits.txt, every commit reachable from the checked refs, and
# $tmp/missing.txt, those the export's object store lacks. Presence decides, not reachability
# from exported refs: the export has no refs for tags and remote-tracking branches, and a checked
# ref with no exported counterpart still shares most of its history with the export.
list_missing_commits() {
  src_git rev-list --stdin <"$tmp/tips.txt" >"$tmp/source_commits.unsorted" ||
    fail "git rev-list failed on the source"
  sort "$tmp/source_commits.unsorted" >"$tmp/source_commits.txt"
  exp_git cat-file --batch-check='%(objectname) %(objecttype)' <"$tmp/source_commits.txt" |
    awk '$2 != "commit" { print $1 }' >"$tmp/missing.txt"
}

# Writes $tmp/export_only.txt, every commit in the export that the source's object store lacks:
# the candidates to pair a missing source commit with. A commit the source has is the same commit
# on both sides, so it cannot be the changed version of another.
list_export_only_commits() {
  exp_git cat-file --batch-all-objects --unordered \
    --batch-check='%(objectname) %(objecttype)' | awk '$2 == "commit" { print $1 }' |
    src_git cat-file --batch-check='%(objectname) %(objecttype)' |
    awk '$2 != "commit" { print $1 }' >"$tmp/export_only.txt"
}

# Writes $tmp/extra.txt, the exported commits that the exported counterparts of the checked refs
# reach but the checked source refs do not. The counterparts are the branch of the same name for
# a branch, the same commit for any other ref when the export has it, and without --ref also
# every exported branch, so that an extra branch is explained too; with --ref, other exported
# branches stay out of the report.
list_unexpected_commits() {
  awk -F '\t' '
    FILENAME == ARGV[1] { exported[$2] = $1; next }
    FILENAME == ARGV[2] { present[$1] = 1; next }
    $2 == "branch" { if ($3 in exported) print exported[$3]; next }
    $1 in present { print $1 }
  ' "$tmp/export_branches.txt" "$tmp/present_tips.txt" "$tmp/selected.txt" >"$tmp/export_tips.txt"
  if [[ ${#refs[@]} -eq 0 ]]; then
    cut -f 1 "$tmp/export_branches.txt" >>"$tmp/export_tips.txt"
  fi
  : >"$tmp/extra.txt"
  : >"$tmp/export_commits.unsorted"
  if [[ -s "$tmp/export_tips.txt" ]] &&
    ! exp_git rev-list --stdin <"$tmp/export_tips.txt" >"$tmp/export_commits.unsorted" 2>/dev/null; then
    echo "  The exported history has gaps, so unexpected exported commits are not listed." >&2
    return 0
  fi
  sort "$tmp/export_commits.unsorted" >"$tmp/export_commits.txt"
  comm -13 "$tmp/source_commits.txt" "$tmp/export_commits.txt" >"$tmp/extra.txt"
}

# A record per commit: the id, its parents, and a pairing key (parents, author, committer,
# subject). Fields are split on 0x1e, which, unlike a tab, `read` does not merge when a root
# commit has no parents; the key's own fields are split on 0x1f.
sep=$'\x1e'
key_sep=$'\x1f'

# Prints the records of the commits in the id file $1 that have no parent in the same file,
# reading them from the Git directory $2.
oldest_commits() {
  [[ -s "$1" ]] || return 0
  git --git-dir "$2" -c log.showSignature=false log --no-walk=unsorted --stdin \
    --format='%H%x1e%P%x1e%P%x1f%an%x1f%ae%x1f%at%x1f%cn%x1f%ce%x1f%ct%x1f%s' \
    <"$1" >"$1.records" || fail "git log failed on $2"
  awk -F "$sep" 'NR == FNR { set[$1] = 1; next }
    { n = split($2, p, " "); for (i = 1; i <= n; i++) if (p[i] in set) next; print }' \
    "$1" "$1.records"
}

# Exported commits paired with a source commit; report_unexpected_exports skips them.
declare -A paired_exports=()

# Each oldest source commit missing from the export: changed if an exported commit that the
# source lacks has the same pairing key, missing otherwise. Such a pair has the same parents, which
# both sides have, so it is among the oldest of the exported commits that the source lacks.
report_source_commits() {
  local -A export_by_key=()
  local id _parents key exported
  while IFS="$sep" read -r id _parents key; do
    export_by_key["$key"]="$id"
  done <"$tmp/export_only_oldest.txt"

  while IFS="$sep" read -r id _parents key; do
    exported="${export_by_key[$key]-}"
    if [[ -z "$exported" ]]; then
      echo "  missing commit $id (${key##*"$key_sep"})" >&2
    else
      paired_exports["$exported"]=1
      echo "  commit $id (${key##*"$key_sep"}) differs: exported as $exported" >&2
      print_differing_paths "$id" "$exported"
    fi
  done <"$tmp/missing_oldest.txt"
}

print_differing_paths() {
  exp_git diff-tree -r --no-commit-id --no-renames --name-status "$1" "$2" >"$tmp/paths.txt" ||
    fail "git diff-tree failed for $1 and $2"
  if [[ ! -s "$tmp/paths.txt" ]]; then
    echo "    trees match; the commit headers differ" >&2
    return
  fi
  head -n "$max_paths" "$tmp/paths.txt" | sed 's/^/    /' >&2
  local path_count
  path_count=$(count_lines "$tmp/paths.txt")
  if [[ "$path_count" -gt "$max_paths" ]]; then
    echo "    ... and $((path_count - max_paths)) more paths" >&2
  fi
}

# Each oldest exported commit that is not reachable from the checked source refs and was not
# paired.
report_unexpected_exports() {
  local id _parents key
  while IFS="$sep" read -r id _parents key; do
    if [[ -z "${paired_exports[$id]-}" ]]; then
      echo "  unexpected exported commit $id (${key##*"$key_sep"}), not reachable from the source refs" >&2
    fi
  done <"$tmp/extra_oldest.txt"
}

main "$@"
