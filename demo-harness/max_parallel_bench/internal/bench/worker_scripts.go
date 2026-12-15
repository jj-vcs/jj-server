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

package bench

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

const (
	benchJSONBegin = "===BENCH_JSON_BEGIN==="
	benchJSONEnd   = "===BENCH_JSON_END==="
)

// W2ExpectedConflictPaths are the real Linux kernel files guaranteed to conflict in the
// N-way (16-way and 32-way) octopus merge workload rooted at d06ce6f1.
var W2ExpectedConflictPaths = []string{
	"Documentation/admin-guide/README.rst",
	"Documentation/process/deprecated.rst",
	"Kbuild",
	"init/version.c",
}

// W2RenamedTargetPath is the rename destination created by worker 0 and merged with worker 1's edits.
const W2RenamedTargetPath = "Documentation/admin-guide/README_w2_renamed.rst"

// W2DeletedCleanPath is deleted uncontested by worker 4 to verify clean deletion propagation.
const W2DeletedCleanPath = "CREDITS"

// W2CleanEditPath is modified cleanly by worker 5 only to verify non-overlapping edits merge cleanly.
const W2CleanEditPath = "README"

// BuildW1WorkerScript builds the in-sandbox bash+python worker script for W1 concurrency waves.
// Every worker uses real `jj` + `jj-vfs run --jj-client` + `jj server init --vfs-socket`
// and verifies `.jj/working_copy/type == jjserver-vfs` and `os.path.ismount("/workspace/ws")`.
func BuildW1WorkerScript(workerIdx, commits int) string {
	return fmt.Sprintf(`set -euo pipefail
export WORKER_IDX=%d
export COMMITS_COUNT=%d
WS="/workspace/ws"
ST="/tmp/jj-vfs-w${WORKER_IDX}"
mkdir -p "${WS}" "${ST}"
SOCK="${ST}/vfs.sock"
READY="${ST}/ready.json"
export JJ_SERVER_VFS_SOCKET="${SOCK}"
export JJ_SERVER_VFS_JJ_CLIENT=1
export JJ_SERVER_SHALLOW_BOUNDARIES="${JJ_SERVER_BASE}"
export JJ_SERVER_INDEX_MAX_COMMITS=128

T0_NS="$(date +%%s%%N)"
export T0_NS

cat > /tmp/w1_inner.py <<'PY'
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time

ws = pathlib.Path("/workspace/ws")
ready_file = pathlib.Path(os.environ["VFS_READY_FILE"])
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
worker_idx = int(os.environ["WORKER_IDX"])
commits = int(os.environ["COMMITS_COUNT"])
t0_ns = int(os.environ["T0_NS"])
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

jj_path = shutil.which("jj") or ""
jj_real = os.path.realpath(jj_path) if jj_path else ""

vfs_mounted = ready_file.is_file() and os.path.ismount(str(ws))
if not vfs_mounted:
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps({
        "client_mode": os.environ.get("JJ_SERVER_CLIENT_MODE", ""),
        "client_bin": jj_real,
        "vfs_mounted": False,
        "working_copy_type": "",
        "workspace_init_ms": 0,
        "commit_latencies_ms": [],
        "commit_ids": [],
        "commit_wall_sec": 0,
        "errors": 1,
        "error_detail": f"jj-vfs mount verification failed (ready={ready_file.is_file()} ismount={os.path.ismount(str(ws))})",
    }))
    print("===BENCH_JSON_END===")
    sys.exit(1)

init_cmd = [
    "jj", "server", "init",
    "--server", os.environ["JJ_SERVER_URL"],
    "--project", os.environ["JJ_SERVER_PROJECT"],
    "--repo", os.environ["JJ_SERVER_REPO"],
    "--base", os.environ["JJ_SERVER_BASE"],
    "--vfs-socket", sock,
    str(ws),
]
init_proc = subprocess.run(init_cmd, capture_output=True, text=True, check=False)
if init_proc.returncode != 0:
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps({
        "client_mode": os.environ.get("JJ_SERVER_CLIENT_MODE", ""),
        "client_bin": jj_real,
        "vfs_mounted": True,
        "working_copy_type": "",
        "workspace_init_ms": 0,
        "commit_latencies_ms": [],
        "commit_ids": [],
        "commit_wall_sec": 0,
        "errors": 1,
        "error_detail": f"jj server init failed (rc={init_proc.returncode}): {(init_proc.stderr or init_proc.stdout)[-400:]}",
    }))
    print("===BENCH_JSON_END===")
    sys.exit(1)

wc_type_path = ws / ".jj" / "working_copy" / "type"
wc_type = wc_type_path.read_text(encoding="utf-8").strip() if wc_type_path.is_file() else ""
init_ms = round(max(0, time.time_ns() - t0_ns) / 1e6, 2)

if wc_type != "jjserver-vfs":
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps({
        "client_mode": os.environ.get("JJ_SERVER_CLIENT_MODE", ""),
        "client_bin": jj_real,
        "vfs_mounted": True,
        "working_copy_type": wc_type,
        "workspace_init_ms": init_ms,
        "commit_latencies_ms": [],
        "commit_ids": [],
        "commit_wall_sec": 0,
        "errors": 1,
        "error_detail": f"expected .jj/working_copy/type == jjserver-vfs, got {wc_type!r}",
    }))
    print("===BENCH_JSON_END===")
    sys.exit(1)

target_file = ws / "drivers" / "misc" / f"mpb_w1_worker_{worker_idx:04d}.c"
target_file.parent.mkdir(parents=True, exist_ok=True)
target_file.write_text(f"/* jj-server max-parallel bench worker {worker_idx:04d} */\n", encoding="utf-8")

latencies = []
commit_ids = []
errors = 0
first_err = ""
t_commit_start = time.monotonic()
for seq in range(1, commits + 1):
    with open(target_file, "a", encoding="utf-8") as fh:
        fh.write(f"int mpb_w{worker_idx:04d}_seq_{seq:03d}(void) {{ return {seq}; }}\n")
    t0 = time.monotonic()
    proc = subprocess.run(
        ["jj", "commit", "-m", f"mpb w1 worker={worker_idx:04d} seq={seq}"],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )
    dt_ms = round((time.monotonic() - t0) * 1000.0, 2)
    if proc.returncode != 0:
        errors += 1
        if not first_err:
            first_err = f"jj commit seq={seq} rc={proc.returncode}: {(proc.stderr or proc.stdout)[-300:]}"
        continue
    lp = subprocess.run(
        ["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )
    m = hex_re.search(lp.stdout) or hex_re.search(proc.stdout + "\n" + proc.stderr)
    if not m:
        errors += 1
        if not first_err:
            first_err = f"missing commit_id after seq={seq}: {lp.stdout!r} {lp.stderr!r}"
        continue
    latencies.append(dt_ms)
    commit_ids.append(m.group(1))

wall_s = round(time.monotonic() - t_commit_start, 3)
print("===BENCH_JSON_BEGIN===")
print(json.dumps({
    "client_mode": os.environ.get("JJ_SERVER_CLIENT_MODE", ""),
    "client_bin": jj_real,
    "vfs_mounted": True,
    "working_copy_type": wc_type,
    "workspace_init_ms": init_ms,
    "commit_latencies_ms": latencies,
    "commit_ids": commit_ids,
    "commit_wall_sec": wall_s,
    "errors": errors,
    "error_detail": first_err,
}))
print("===BENCH_JSON_END===")
sys.exit(0 if errors == 0 and len(commit_ids) == commits else 1)
PY

export VFS_READY_FILE="${READY}"
exec jj-vfs run \
  --jj-client \
  --mountpoint "${WS}" \
  --server "${JJ_SERVER_URL}" \
  --project "${JJ_SERVER_PROJECT}" \
  --repo "${JJ_SERVER_REPO}" \
  --base-commit "${JJ_SERVER_BASE}" \
  --state-dir "${ST}" \
  --control-socket "${SOCK}" \
  --ready-file "${READY}" \
  -- python3 /tmp/w1_inner.py
`, workerIdx, commits)
}

// W2WorkerFilePath returns the deterministic non-overlapping file added by W2 branch worker idx.
func W2WorkerFilePath(arity, workerIdx int) string {
	return fmt.Sprintf("drivers/misc/w2_arity%d_worker_%02d.c", arity, workerIdx)
}

// W2WorkerFileContent returns the exact expected content of W2WorkerFilePath.
func W2WorkerFileContent(arity, workerIdx int) string {
	return fmt.Sprintf("/* W2 octopus merge arity=%d worker=%02d */\nint w2_arity%d_worker_%02d(void) { return %d; }\n",
		arity, workerIdx, arity, workerIdx, workerIdx)
}

// W2WorkerFileSHA256 returns the hex SHA-256 of W2WorkerFileContent.
func W2WorkerFileSHA256(arity, workerIdx int) string {
	sum := sha256.Sum256([]byte(W2WorkerFileContent(arity, workerIdx)))
	return hex.EncodeToString(sum[:])
}

// BuildW2BranchWorkerScript builds the script for branch author worker `workerIdx` of an N-way octopus merge.
// Creates:
//   - N-way overlapping conflicts on `init/version.c` and `Kbuild`
//   - Rename + modify conflict on `Documentation/admin-guide/README.rst` -> `Documentation/admin-guide/README_w2_renamed.rst`
//   - Delete + modify conflict on `Documentation/process/deprecated.rst`
//   - Clean uncontested deletion on `CREDITS` (worker 4)
//   - Clean non-overlapping edit on `README` (worker 5) and per-worker file `drivers/misc/w2_arity<N>_worker_<ii>.c`
func BuildW2BranchWorkerScript(arity, workerIdx int) string {
	return fmt.Sprintf(`set -euo pipefail
export W2_ARITY=%d
export W2_WORKER_IDX=%d
WS="/workspace/ws"
ST="/tmp/jj-vfs-w2b-${W2_WORKER_IDX}"
mkdir -p "${WS}" "${ST}"
SOCK="${ST}/vfs.sock"
READY="${ST}/ready.json"
export JJ_SERVER_VFS_SOCKET="${SOCK}"
export JJ_SERVER_VFS_JJ_CLIENT=1
export JJ_SERVER_SHALLOW_BOUNDARIES="${JJ_SERVER_BASE}"
export JJ_SERVER_INDEX_MAX_COMMITS=128
export VFS_READY_FILE="${READY}"
T0_NS="$(date +%%s%%N)"
export T0_NS

cat > /tmp/w2_branch_inner.py <<'PY'
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time

ws = pathlib.Path("/workspace/ws")
ready_file = pathlib.Path(os.environ["VFS_READY_FILE"])
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
arity = int(os.environ["W2_ARITY"])
idx = int(os.environ["W2_WORKER_IDX"])
t0_ns = int(os.environ["T0_NS"])
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

def fail(msg, wc_type=""):
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps({
        "worker_idx": idx,
        "commit_id": "",
        "vfs_mounted": ready_file.is_file() and os.path.ismount(str(ws)),
        "working_copy_type": wc_type,
        "workspace_init_ms": 0,
        "commit_ms": 0,
        "error": msg,
    }))
    print("===BENCH_JSON_END===")
    sys.exit(1)

if not (ready_file.is_file() and os.path.ismount(str(ws))):
    fail("jj-vfs not mounted")

init_proc = subprocess.run([
    "jj", "server", "init",
    "--server", os.environ["JJ_SERVER_URL"],
    "--project", os.environ["JJ_SERVER_PROJECT"],
    "--repo", os.environ["JJ_SERVER_REPO"],
    "--base", os.environ["JJ_SERVER_BASE"],
    "--workspace", f"w2-w{idx:02d}",
    "--vfs-socket", sock,
    str(ws),
], capture_output=True, text=True, check=False)
if init_proc.returncode != 0:
    fail(f"jj server init failed: {(init_proc.stderr or init_proc.stdout)[-300:]}")

wc_type = (ws / ".jj" / "working_copy" / "type").read_text(encoding="utf-8").strip()
init_ms = round(max(0, time.time_ns() - t0_ns) / 1e6, 2)
if wc_type != "jjserver-vfs":
    fail(f"unexpected working_copy_type={wc_type!r}", wc_type)

# 1. Overlapping N-way conflict hunk in init/version.c (line 1 replacement/prepend).
p_ver = ws / "init" / "version.c"
orig_ver = p_ver.read_text(encoding="utf-8", errors="replace").splitlines(True)
p_ver.write_text(f"/* W2_OVERLAP arity={arity} worker={idx:02d} */\n" + "".join(orig_ver[1:]), encoding="utf-8")

# 2. Overlapping N-way conflict hunk in Kbuild (line 1 replacement).
p_kb = ws / "Kbuild"
orig_kb = p_kb.read_text(encoding="utf-8", errors="replace").splitlines(True)
p_kb.write_text(f"# W2_KBUILD_OVERLAP arity={arity} worker={idx:02d}\n" + "".join(orig_kb[1:]), encoding="utf-8")

# 3. Rename + modify conflict on Documentation/admin-guide/README.rst.
p_doc = ws / "Documentation" / "admin-guide" / "README.rst"
p_doc_renamed = ws / "Documentation" / "admin-guide" / "README_w2_renamed.rst"
if idx == 0:
    doc_txt = p_doc.read_text(encoding="utf-8", errors="replace")
    p_doc_renamed.write_text(doc_txt + f"\nW2_RENAME_WORKER_00 arity={arity}\n", encoding="utf-8")
    p_doc.unlink()
elif idx == 1:
    doc_txt = p_doc.read_text(encoding="utf-8", errors="replace")
    p_doc.write_text(doc_txt + f"\nW2_EDIT_WORKER_01 arity={arity}\n", encoding="utf-8")

# 4. Delete + modify conflict on Documentation/process/deprecated.rst.
p_dep = ws / "Documentation" / "process" / "deprecated.rst"
if idx == 2:
    p_dep.unlink()
elif idx == 3:
    dep_txt = p_dep.read_text(encoding="utf-8", errors="replace")
    p_dep.write_text(dep_txt + f"\nW2_DEPRECATED_WORKER_03 arity={arity}\n", encoding="utf-8")

# 5. Clean uncontested deletion on CREDITS (worker 4).
if idx == 4:
    (ws / "CREDITS").unlink()

# 6. Clean non-overlapping edit on README (worker 5).
if idx == 5:
    p_readme = ws / "README"
    p_readme.write_text(p_readme.read_text(encoding="utf-8", errors="replace") + f"\nW2_CLEAN_EDIT_WORKER_05 arity={arity}\n", encoding="utf-8")

# 7. Per-worker non-overlapping file under drivers/misc/.
p_misc = ws / "drivers" / "misc" / f"w2_arity{arity}_worker_{idx:02d}.c"
p_misc.parent.mkdir(parents=True, exist_ok=True)
p_misc.write_text(
    f"/* W2 octopus merge arity={arity} worker={idx:02d} */\n"
    f"int w2_arity{arity}_worker_{idx:02d}(void) {{ return {idx}; }}\n",
    encoding="utf-8",
)

t_c = time.monotonic()
cp = subprocess.run(["jj", "commit", "-m", f"w2 arity={arity} branch worker={idx:02d}"],
                    cwd=str(ws), capture_output=True, text=True, check=False)
commit_ms = round((time.monotonic() - t_c) * 1000.0, 2)
if cp.returncode != 0:
    fail(f"jj commit failed: {(cp.stderr or cp.stdout)[-300:]}", wc_type)

lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"],
                    cwd=str(ws), capture_output=True, text=True, check=False)
m = hex_re.search(lp.stdout) or hex_re.search(cp.stdout + "\n" + cp.stderr)
if not m:
    fail(f"missing commit_id after commit: {lp.stdout!r}", wc_type)

print("===BENCH_JSON_BEGIN===")
print(json.dumps({
    "worker_idx": idx,
    "commit_id": m.group(1),
    "vfs_mounted": True,
    "working_copy_type": wc_type,
    "workspace_init_ms": init_ms,
    "commit_ms": commit_ms,
}))
print("===BENCH_JSON_END===")
PY

exec jj-vfs run \
  --jj-client \
  --mountpoint "${WS}" \
  --server "${JJ_SERVER_URL}" \
  --project "${JJ_SERVER_PROJECT}" \
  --repo "${JJ_SERVER_REPO}" \
  --base-commit "${JJ_SERVER_BASE}" \
  --state-dir "${ST}" \
  --control-socket "${SOCK}" \
  --ready-file "${READY}" \
  -- python3 /tmp/w2_branch_inner.py
`, arity, workerIdx)
}

// BuildW2CoordinatorMergeScript builds the coordinator script that performs the real
// `jj new <p1> <p2> ... <pN>` octopus merge over jj-vfs, verifies conflict detection & markers,
// resolves every conflict deterministically, commits, and asserts exact N parent OIDs & contents.
func BuildW2CoordinatorMergeScript(arity int, parentCommitIDs []string) string {
	parentsJSON, _ := json.Marshal(parentCommitIDs)
	expectedJSON, _ := json.Marshal(W2ExpectedConflictPaths)
	return fmt.Sprintf(`set -euo pipefail
export W2_ARITY=%d
export W2_PARENTS_JSON='%s'
export W2_EXPECTED_CONFLICTS_JSON='%s'
WS="/workspace/ws"
ST="/tmp/jj-vfs-w2-coord-${W2_ARITY}"
mkdir -p "${WS}" "${ST}"
SOCK="${ST}/vfs.sock"
READY="${ST}/ready.json"
export JJ_SERVER_VFS_SOCKET="${SOCK}"
export JJ_SERVER_VFS_JJ_CLIENT=1
export JJ_SERVER_SHALLOW_BOUNDARIES="${JJ_SERVER_BASE}"
export JJ_SERVER_INDEX_MAX_COMMITS=128
export VFS_READY_FILE="${READY}"

cat > /tmp/w2_coord_inner.py <<'PY'
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys
import time

ws = pathlib.Path("/workspace/ws")
ready_file = pathlib.Path(os.environ["VFS_READY_FILE"])
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
arity = int(os.environ["W2_ARITY"])
parents = json.loads(os.environ["W2_PARENTS_JSON"])
expected_conflicts = json.loads(os.environ["W2_EXPECTED_CONFLICTS_JSON"])

HEX_RE = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")
MARKER_BEGIN_RE = re.compile(r"^<{7,} [Cc]onflict \d+ of \d+", re.M)
MARKER_END_RE = re.compile(r"^>{7,} [Cc]onflict \d+ of \d+ ends", re.M)
STATUS_HEADER = "There are unresolved conflicts at these paths:"
CONFLICT_DESC_RE = re.compile(r"\s+\d+-sided conflict.*$")

def emit(doc, rc):
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps(doc))
    print("===BENCH_JSON_END===")
    sys.exit(rc)

def parse_conflicts(status_text):
    paths, in_block = [], False
    for line in status_text.splitlines():
        stripped = line.strip()
        if not in_block:
            if STATUS_HEADER in stripped:
                in_block = True
            continue
        if not stripped or stripped.startswith(("Hint:", "Warning:", "Working copy", "Parent commit")):
            break
        # jj 0.43.0 pads paths to max(len(path))+1, so the longest path has a
        # single space before "<N>-sided conflict ...".
        path = CONFLICT_DESC_RE.sub("", stripped)
        path = path.split("    ")[0].strip()
        if path and path not in paths:
            paths.append(path)
    return paths

def count_markers(text):
    return len(MARKER_BEGIN_RE.findall(text)) + len(MARKER_END_RE.findall(text))

vfs_mounted = ready_file.is_file() and os.path.ismount(str(ws))
if not vfs_mounted:
    emit({"vfs_mounted": False, "error": "jj-vfs not mounted"}, 1)

init_cmd = [
    "jj", "server", "init",
    "--server", os.environ["JJ_SERVER_URL"],
    "--project", os.environ["JJ_SERVER_PROJECT"],
    "--repo", os.environ["JJ_SERVER_REPO"],
    "--base", os.environ["JJ_SERVER_BASE"],
    "--workspace", "w2-coord",
    "--vfs-socket", sock,
]
for parent_oid in parents:
    init_cmd.extend(["--extra-head", parent_oid])
init_cmd.append(str(ws))
init_proc = subprocess.run(init_cmd, capture_output=True, text=True, check=False)
if init_proc.returncode != 0:
    emit({"vfs_mounted": True, "error": f"jj server init failed: {(init_proc.stderr or init_proc.stdout)[-400:]}"}, 1)

wc_type = (ws / ".jj" / "working_copy" / "type").read_text(encoding="utf-8").strip()
if wc_type != "jjserver-vfs":
    emit({"vfs_mounted": True, "working_copy_type": wc_type, "error": f"wrong working_copy_type={wc_type!r}"}, 1)

# Execute real jj N-way octopus merge: jj new <p1> <p2> ... <pN>.
t_merge = time.monotonic()
mp = subprocess.run(["jj", "new", *parents, "-m", f"w2 {arity}-way octopus merge"],
                    cwd=str(ws), capture_output=True, text=True, check=False)
merge_ms = round((time.monotonic() - t_merge) * 1000.0, 2)
if mp.returncode != 0:
    emit({
        "vfs_mounted": True,
        "working_copy_type": wc_type,
        "merge_latency_ms": merge_ms,
        "error": f"jj new {arity}-way failed: {(mp.stderr or mp.stdout)[-400:]}",
    }, 1)

st_before = subprocess.run(["jj", "status"], cwd=str(ws), capture_output=True, text=True, check=False)
if st_before.returncode != 0:
    emit({"vfs_mounted": True, "working_copy_type": wc_type, "error": f"jj status failed: {st_before.stderr[-300:]}"}, 1)

detected = parse_conflicts(st_before.stdout + "\n" + st_before.stderr)
markers_verified = []
for rel in expected_conflicts:
    p = ws / rel
    if p.is_file():
        txt = p.read_text(encoding="utf-8", errors="replace")
        if MARKER_BEGIN_RE.search(txt) and MARKER_END_RE.search(txt):
            markers_verified.append(rel)

missing_conflicts = [c for c in expected_conflicts if c not in detected]
missing_markers = [c for c in expected_conflicts if c not in markers_verified]
if missing_conflicts or missing_markers:
    emit({
        "vfs_mounted": True,
        "working_copy_type": wc_type,
        "merge_latency_ms": merge_ms,
        "detected_conflicts": detected,
        "markers_verified_paths": markers_verified,
        "error": f"missing conflicts={missing_conflicts} missing_markers={missing_markers}",
    }, 1)

# Deterministic resolution preserving every side's edits without conflict markers.
def strip_markers_keep_tail(text):
    lines = text.splitlines(True)
    out = []
    in_conflict = False
    for ln in lines:
        if MARKER_BEGIN_RE.match(ln):
            in_conflict = True
            continue
        if MARKER_END_RE.match(ln):
            in_conflict = False
            continue
        if not in_conflict:
            out.append(ln)
    return "".join(out)

t_resolve = time.monotonic()

# 1. Resolve init/version.c combining all N workers' annotations in deterministic sorted order.
p_ver = ws / "init" / "version.c"
ver_tail = strip_markers_keep_tail(p_ver.read_text(encoding="utf-8", errors="replace"))
ver_hdr = "".join(f"/* W2_OVERLAP arity={arity} worker={i:02d} */\n" for i in range(arity))
p_ver.write_text(ver_hdr + ver_tail, encoding="utf-8")

# 2. Resolve Kbuild combining all N workers' annotations in deterministic sorted order.
p_kb = ws / "Kbuild"
kb_tail = strip_markers_keep_tail(p_kb.read_text(encoding="utf-8", errors="replace"))
kb_hdr = "".join(f"# W2_KBUILD_OVERLAP arity={arity} worker={i:02d}\n" for i in range(arity))
p_kb.write_text(kb_hdr + kb_tail, encoding="utf-8")

# 3. Resolve rename+modify: port worker 1's edit into README_w2_renamed.rst and delete old README.rst.
p_doc_old = ws / "Documentation" / "admin-guide" / "README.rst"
p_doc_new = ws / "Documentation" / "admin-guide" / "README_w2_renamed.rst"
renamed_txt = p_doc_new.read_text(encoding="utf-8", errors="replace")
edit_tag = f"W2_EDIT_WORKER_01 arity={arity}"
if edit_tag not in renamed_txt:
    renamed_txt = renamed_txt + f"\n{edit_tag}\n"
p_doc_new.write_text(renamed_txt, encoding="utf-8")
if p_doc_old.exists() or p_doc_old.is_symlink():
    p_doc_old.unlink()

# 4. Resolve delete+modify on Documentation/process/deprecated.rst: retain worker 3's edited content.
p_dep = ws / "Documentation" / "process" / "deprecated.rst"
dep_clean = strip_markers_keep_tail(p_dep.read_text(encoding="utf-8", errors="replace"))
dep_tag = f"W2_DEPRECATED_WORKER_03 arity={arity}"
if dep_tag not in dep_clean:
    dep_clean = dep_clean + f"\n{dep_tag}\n"
p_dep.write_text(dep_clean, encoding="utf-8")

# Verify 0 conflicts remain before committing the resolved N-parent merge commit.
st_after = subprocess.run(["jj", "status"], cwd=str(ws), capture_output=True, text=True, check=False)
remaining = parse_conflicts(st_after.stdout + "\n" + st_after.stderr) if st_after.returncode == 0 else ["<status-failed>"]

marker_left = 0
for rel in [
    "init/version.c",
    "Kbuild",
    "Documentation/admin-guide/README_w2_renamed.rst",
    "Documentation/process/deprecated.rst",
]:
    p = ws / rel
    if p.is_file():
        marker_left += count_markers(p.read_text(encoding="utf-8", errors="replace"))

# Verify deterministic content checks across overlapping, renamed, deleted, and non-overlapping files.
checks_total = 0
checks_passed = 0

checks_total += 1
if not (ws / "CREDITS").exists():
    checks_passed += 1

checks_total += 1
if not p_doc_old.exists() and p_doc_new.is_file():
    rt = p_doc_new.read_text(encoding="utf-8", errors="replace")
    if f"W2_RENAME_WORKER_00 arity={arity}" in rt and f"W2_EDIT_WORKER_01 arity={arity}" in rt:
        checks_passed += 1

checks_total += 1
if p_dep.is_file() and dep_tag in p_dep.read_text(encoding="utf-8", errors="replace"):
    checks_passed += 1

checks_total += 1
readme_txt = (ws / "README").read_text(encoding="utf-8", errors="replace") if (ws / "README").is_file() else ""
if f"W2_CLEAN_EDIT_WORKER_05 arity={arity}" in readme_txt:
    checks_passed += 1

checks_total += 1
vtxt = p_ver.read_text(encoding="utf-8", errors="replace")
if all(f"worker={i:02d}" in vtxt for i in range(arity)):
    checks_passed += 1

checks_total += 1
ktxt = p_kb.read_text(encoding="utf-8", errors="replace")
if all(f"worker={i:02d}" in ktxt for i in range(arity)):
    checks_passed += 1

for i in range(arity):
    checks_total += 1
    mf = ws / "drivers" / "misc" / f"w2_arity{arity}_worker_{i:02d}.c"
    expected_content = f"/* W2 octopus merge arity={arity} worker={i:02d} */\nint w2_arity{arity}_worker_{i:02d}(void) {{ return {i}; }}\n"
    if mf.is_file() and hashlib.sha256(mf.read_bytes()).hexdigest() == hashlib.sha256(expected_content.encode()).hexdigest():
        checks_passed += 1

# Freeze the resolved N-parent merge commit via jj commit.
cp = subprocess.run(["jj", "commit", "-m", f"w2 {arity}-way resolved octopus merge"],
                    cwd=str(ws), capture_output=True, text=True, check=False)
resolve_ms = round((time.monotonic() - t_resolve) * 1000.0, 2)
if cp.returncode != 0:
    emit({
        "vfs_mounted": True,
        "working_copy_type": wc_type,
        "detected_conflicts": detected,
        "markers_verified_paths": markers_verified,
        "remaining_conflicts": remaining,
        "marker_lines_left": marker_left,
        "content_checks_passed": checks_passed,
        "content_checks_total": checks_total,
        "merge_latency_ms": merge_ms,
        "resolve_commit_ms": resolve_ms,
        "error": f"jj commit merge failed: {(cp.stderr or cp.stdout)[-400:]}",
    }, 1)

lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"],
                    cwd=str(ws), capture_output=True, text=True, check=False)
mm = HEX_RE.search(lp.stdout)
merge_cid = mm.group(1) if mm else ""

pp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", 'parents.map(|c| c.commit_id()).join(" ")'],
                    cwd=str(ws), capture_output=True, text=True, check=False)
observed_parents = HEX_RE.findall(pp.stdout)

ok = (
    merge_cid != ""
    and len(observed_parents) == arity
    and sorted(observed_parents) == sorted(parents)
    and len(remaining) == 0
    and marker_left == 0
    and checks_passed == checks_total
)
err_msg = ""
if not ok:
    err_msg = (
        f"merge check failed: cid={merge_cid} parents={len(observed_parents)}/{arity} "
        f"remaining={len(remaining)} markers_left={marker_left} checks={checks_passed}/{checks_total}"
    )

emit({
    "merge_commit_id": merge_cid,
    "parent_commit_ids": observed_parents,
    "detected_conflicts": detected,
    "markers_verified_paths": markers_verified,
    "remaining_conflicts": remaining,
    "marker_lines_left": marker_left,
    "content_checks_passed": checks_passed,
    "content_checks_total": checks_total,
    "merge_latency_ms": merge_ms,
    "resolve_commit_ms": resolve_ms,
    "vfs_mounted": True,
    "working_copy_type": wc_type,
    "error": err_msg,
}, 0 if ok else 1)
PY

exec jj-vfs run \
  --jj-client \
  --mountpoint "${WS}" \
  --server "${JJ_SERVER_URL}" \
  --project "${JJ_SERVER_PROJECT}" \
  --repo "${JJ_SERVER_REPO}" \
  --base-commit "${JJ_SERVER_BASE}" \
  --state-dir "${ST}" \
  --control-socket "${SOCK}" \
  --ready-file "${READY}" \
  -- python3 /tmp/w2_coord_inner.py
`, arity, string(parentsJSON), string(expectedJSON))
}
