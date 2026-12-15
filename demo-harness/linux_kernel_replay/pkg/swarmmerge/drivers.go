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

package swarmmerge

// lanePullSpec names one pull a lane driver merges.
type lanePullSpec struct {
	Subject string   `json:"subject"`
	Tips    []string `json:"tips"`
}

// laneRebaseSpec tells a lane driver when and where to rebase mid-flight.
type laneRebaseSpec struct {
	AfterPullIndex int    `json:"after_pull_index"`
	TargetCategory string `json:"target_category"`
	TargetOID      string `json:"target_oid"`
}

// laneSpec is the spec.json a lane driver reads from its stage directory.
type laneSpec struct {
	UnitName       string            `json:"unit_name"`
	Category       string            `json:"category"`
	SinceOID       string            `json:"since_oid"`
	Pulls          []lanePullSpec    `json:"pulls"`
	Rebase         *laneRebaseSpec   `json:"rebase,omitempty"`
	RenameMap      map[string]string `json:"rename_map"`
	ConflictVerify string            `json:"conflict_verify"`
}

// nodeSpec is the spec.json a merge-node driver reads from its stage directory.
type nodeSpec struct {
	UnitName       string            `json:"unit_name"`
	NodeID         string            `json:"node_id"`
	Round          int               `json:"round"`
	Categories     []string          `json:"categories"`
	InputCommits   []string          `json:"input_commits"`
	RenameMap      map[string]string `json:"rename_map"`
	TruthPaths     []string          `json:"truth_paths"`
	ConflictVerify string            `json:"conflict_verify"`
}

// driverConflict is one conflicted path as a driver measured it before resolution.
type driverConflict struct {
	Path         string `json:"path"`
	MarkerBlocks int    `json:"marker_blocks"`
	RenamedTo    string `json:"renamed_to,omitempty"`
}

// AgentSettings records the agent step settings a driver ran with.
type AgentSettings struct {
	Backend            string  `json:"backend"`
	Workspace          string  `json:"workspace,omitempty"`
	FilesPerSession    int     `json:"files_per_session"`
	SessionParallelism int     `json:"session_parallelism"`
	TimeoutSec         float64 `json:"timeout_sec"`
	Model              string  `json:"model"`
}

// driverResolution holds the measurements both drivers take around the agent step.
type driverResolution struct {
	MergedOID               string            `json:"merged_oid"`
	TipCommitOID            string            `json:"tip_commit_oid"`
	DirectVFSMountVerified  bool              `json:"direct_vfs_mount_verified"`
	MarkersObserved         bool              `json:"markers_observed"`
	Conflicts               []driverConflict  `json:"conflicts"`
	UnresolvedPaths         []string          `json:"unresolved_paths"`
	MarkerLinesLeft         int               `json:"marker_lines_left"`
	JJConflictLeaks         int               `json:"jjconflict_leaks"`
	ConflictFlag            string            `json:"conflict_flag"`
	AccountingChecked       bool              `json:"accounting_checked"`
	AccountingMismatch      bool              `json:"accounting_mismatch"`
	ResolvedByDeletion      []string          `json:"resolved_by_deletion"`
	AgentWorkspace          string            `json:"agent_workspace"`
	AgentModel              string            `json:"agent_model,omitempty"`
	AgentSessions           int               `json:"agent_sessions"`
	AgentWallMs             float64           `json:"agent_wall_ms"`
	DriverWallMs            float64           `json:"driver_wall_ms,omitempty"`
	AgentTurns              int               `json:"agent_turns,omitempty"`
	AgentInputTokens        int64             `json:"agent_input_tokens,omitempty"`
	AgentOutputTokens       int64             `json:"agent_output_tokens,omitempty"`
	AgentErrors             []string          `json:"agent_errors"`
	AgentConversationIDs    []string          `json:"agent_conversation_ids"`
	AgentSettings           AgentSettings     `json:"agent_settings"`
	ExchangeUnexpectedFiles int               `json:"exchange_unexpected_files"`
	ExchangeRejectedFiles   int               `json:"exchange_rejected_files"`
	VerifyChecked           int               `json:"verify_checked"`
	VerifyFailedFiles       []string          `json:"verify_failed_files"`
	VerifyErrors            []string          `json:"verify_errors"`
	VerifyDiagnostics       map[string]string `json:"verify_diagnostics,omitempty"`
	Error                   string            `json:"error"`
}

// laneDriverResult is the JSON a lane driver prints between the author markers.
type laneDriverResult struct {
	driverResolution
	MergesDone             int       `json:"merges_done"`
	MergeLatenciesMs       []float64 `json:"merge_latencies_ms"`
	MergeErrors            []string  `json:"merge_errors"`
	MergesOnConflictedLane int       `json:"merges_on_conflicted_lane"`
	PullsAddingConflicts   int       `json:"pulls_adding_conflicts"`
	ConflictsAdded         int       `json:"conflicts_added"`
	ConflictsCleared       int       `json:"conflicts_cleared"`
	RebaseApplied          bool      `json:"rebase_applied"`
	RebaseConflictsCarried int       `json:"rebase_conflicts_carried"`
	RebaseConflictsAdded   int       `json:"rebase_conflicts_added"`
	RebaseError            string    `json:"rebase_error"`
}

// nodeDriverResult is the JSON a merge-node driver prints between the resolver markers.
type nodeDriverResult struct {
	driverResolution
	MergeLatencyMs float64           `json:"merge_latency_ms"`
	FinalBlobs     map[string]string `json:"final_blobs"`
}

const (
	laneBeginMarker = "===SWARM_AUTHOR_BEGIN==="
	laneEndMarker   = "===SWARM_AUTHOR_END==="
	nodeBeginMarker = "===SWARM_RESOLVER_BEGIN==="
	nodeEndMarker   = "===SWARM_RESOLVER_END==="

	driverScriptName = "driver.py"
	driverSpecName   = "spec.json"
)

// laneDriverScript replays one lane: it merges every pull, rebases mid-flight
// when asked, and resolves the conflicts left at the lane end.
const laneDriverScript = driverCommonPy + `

def lane_merge(spec):
    ws = MOUNT
    cat = spec["category"]
    out = {"merges_done": 0, "merge_latencies_ms": [], "merge_errors": [], "merges_on_conflicted_lane": 0,
           "pulls_adding_conflicts": 0, "conflicts_added": 0, "conflicts_cleared": 0, "rebase_applied": False,
           "rebase_conflicts_carried": 0, "rebase_conflicts_added": 0, "rebase_error": ""}
    rebase = spec.get("rebase")
    current = spec["since_oid"]
    first_merge, first_tips = "", []
    open_paths = set()
    for index, pull in enumerate(spec["pulls"]):
        was_conflicted = bool(open_paths)
        t0 = now_ms()
        r = jj(ws, "new", current, *pull["tips"], "-m", ("[%s] %s" % (cat, pull["subject"]))[:200])
        ms = round(now_ms() - t0, 2)
        if r.returncode != 0:
            out["merge_errors"].append("pull %d (%s): %s" % (index + 1, pull["subject"][:60], (r.stderr or r.stdout).strip()[-300:]))
            continue
        current = commit_id(ws, "@")
        if not first_merge:
            first_merge, first_tips = current, list(pull["tips"])
        out["merges_done"] += 1
        out["merge_latencies_ms"].append(ms)
        if was_conflicted:
            out["merges_on_conflicted_lane"] += 1
        now_open = set(parse_conflicts(status(ws)))
        out["conflicts_added"] += len(now_open - open_paths)
        out["conflicts_cleared"] += len(open_paths - now_open)
        if now_open - open_paths:
            out["pulls_adding_conflicts"] += 1
        open_paths = now_open
        if rebase and not out["rebase_applied"] and not out["rebase_error"] and out["merges_done"] >= int(rebase["after_pull_index"]):
            dests = ["-d", rebase["target_oid"]]
            for tip in first_tips:
                dests += ["-d", tip]
            r = jj(ws, "rebase", "-s", first_merge, *dests)
            if r.returncode != 0:
                out["rebase_error"] = (r.stderr or r.stdout).strip()[-300:]
            else:
                out["rebase_applied"] = True
                current = commit_id(ws, "@")
                after = set(parse_conflicts(status(ws)))
                out["rebase_conflicts_carried"] = len(open_paths & after)
                out["rebase_conflicts_added"] = len(after - open_paths)
                open_paths = after
    out["merged_oid"] = current
    return out


def main():
    spec = json.loads((STAGE / "spec.json").read_text(encoding="utf-8"))
    phase = sys.argv[1] if len(sys.argv) > 1 else "outer"
    if phase == "merge":
        write_phase("merge", lane_merge(spec))
        return
    if phase == "resolve":
        write_phase("resolve", resolve_unit(spec, [spec["category"]], "resolve %s lane" % spec["category"], False))
        return
    doc = {}
    t_driver = now_ms()
    try:
        doc.update(run_phase(os.environ["JJ_SERVER_BASE"], "merge"))
        doc.update(run_phase(doc["merged_oid"], "resolve"))
    except Exception as exc:
        doc["error"] = repr(exc)[:800]
    doc["driver_wall_ms"] = round(now_ms() - t_driver, 2)
    print("===SWARM_AUTHOR_BEGIN===")
    print(json.dumps(doc))
    print("===SWARM_AUTHOR_END===")


main()
`

// nodeDriverScript merges the inputs of one tournament node, resolves the
// conflicts, and reports the blob id of every path the truth comparison needs.
const nodeDriverScript = driverCommonPy + `

def node_merge(spec):
    ws = MOUNT
    t0 = now_ms()
    r = jj(ws, "new", *spec["input_commits"], "-m", "swarm-merge: round %s node %s" % (spec["round"], spec["node_id"]))
    ms = round(now_ms() - t0, 2)
    if r.returncode != 0:
        raise RuntimeError("jj-lite new failed: " + (r.stderr or r.stdout).strip()[-400:])
    return {"merged_oid": commit_id(ws, "@"), "merge_latency_ms": ms}


def main():
    spec = json.loads((STAGE / "spec.json").read_text(encoding="utf-8"))
    phase = sys.argv[1] if len(sys.argv) > 1 else "outer"
    if phase == "merge":
        write_phase("merge", node_merge(spec))
        return
    if phase == "resolve":
        msg = "resolve swarm merge round %s node %s" % (spec["round"], spec["node_id"])
        write_phase("resolve", resolve_unit(spec, spec["categories"], msg, True))
        return
    doc = {}
    t_driver = now_ms()
    try:
        doc.update(run_phase(os.environ["JJ_SERVER_BASE"], "merge"))
        doc.update(run_phase(doc["merged_oid"], "resolve"))
    except Exception as exc:
        doc["error"] = repr(exc)[:800]
    doc["driver_wall_ms"] = round(now_ms() - t_driver, 2)
    print("===SWARM_RESOLVER_BEGIN===")
    print(json.dumps(doc))
    print("===SWARM_RESOLVER_END===")


main()
`

// driverCommonPy holds the helpers both drivers share; every path comes from
// the environment so the same script runs in an Actor and on the harness host.
const driverCommonPy = `#!/usr/bin/env python3
import concurrent.futures
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import urllib.request

STAGE = pathlib.Path(os.environ.get("SWARM_STAGE_DIR", "."))
MOUNT = pathlib.Path(os.environ.get("SWARM_MOUNT_DIR", "."))
STATE = pathlib.Path(os.environ.get("SWARM_STATE_DIR", "."))

HEX_RE = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")
MARKER_BEGIN_RE = re.compile(r"^<{7,} [Cc]onflict \d+ of \d+", re.M)
MARKER_END_RE = re.compile(r"^>{7,} [Cc]onflict \d+ of \d+ ends", re.M)
# A '%' or '\' run starts a diff section or its second header line. A '+' or '-'
# run is also an RST underline or a table rule, so it counts only with a label
# that jj writes after it: 'side #N', 'base', 'base #N', a commit label
# ('<change id> <commit id>'), or the words of older jj versions.
MARKER_SECTION_RE = re.compile(
    r"^(?:(?:%{7,}|\\{7,})(?: |$)"
    r"|(?:\+{7,}|-{7,}) (?:side #\d+|base(?: #\d+)?(?: |$)|[k-z]{8} [0-9a-f]{8}|contents of |changes from |diff from: |to: ))",
    re.M | re.I)
STATUS_TIME_RE = re.compile(r" \d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d\d:\d\d ")
STATUS_HEADER = "There are unresolved conflicts at these paths:"
# jj-server caps a query at DEFAULT_QUERY_MAX_BYTES and jj-lite does not report truncation.
STATUS_LIMIT_BYTES = 65536
STATUS_LINE_MARGIN = 4096


def now_ms():
    return time.monotonic() * 1000.0


def parse_conflicts(status_text):
    """Returns the conflicted paths that a jj-server status text lists.

    jj-server prints the header line and then one bare path per line as the last
    block of the status text. The whole line is the path, so spaces survive.
    """
    paths, in_block = [], False
    for line in status_text.splitlines():
        if not in_block:
            in_block = line.strip() == STATUS_HEADER
            continue
        path = line.strip()
        if not path:
            break
        if path not in paths:
            paths.append(path)
    return paths


def conflict_flag(status_text, commit_hex):
    """Reads the conflict flag that jj-server prints on the working-copy line.

    After the commit timestamp the line holds optional bookmark names, the 8 hex
    commit id, '(conflict)' when the commit has conflicts, and the description.
    The parse starts after the timestamp, so the change id and the email cannot
    be taken for the commit id.
    """
    for line in status_text.splitlines():
        if line.startswith("Working copy") and "(@)" in line:
            m = STATUS_TIME_RE.search(line)
            tokens = line[m.end():].split(" ") if m else []
            if commit_hex[:8] not in tokens:
                return "unavailable"
            at = tokens.index(commit_hex[:8])
            return "true" if tokens[at + 1:at + 2] == ["(conflict)"] else "false"
    return "unavailable"


def count_marker_blocks(text):
    return len(MARKER_BEGIN_RE.findall(text))


def count_marker_lines(text):
    """Counts begin, end, and labelled section marker lines in a file that was conflicted."""
    return len(MARKER_BEGIN_RE.findall(text)) + len(MARKER_END_RE.findall(text)) + len(MARKER_SECTION_RE.findall(text))


def git_blob_id(data):
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()


def path_blob_id(root, rel):
    p = pathlib.Path(root) / rel
    if p.is_symlink():
        return git_blob_id(os.readlink(p).encode())
    if p.is_file():
        return git_blob_id(p.read_bytes())
    return "(absent)"


def read_text(p):
    return p.read_text(encoding="utf-8", errors="replace") if p.is_file() else ""


def count_jjconflict_leaks(root, rel_paths):
    dirs = {pathlib.Path(root)}
    for rel in rel_paths:
        parent = (pathlib.Path(root) / rel).parent
        if parent.is_dir():
            dirs.add(parent)
    leaks = 0
    for d in dirs:
        try:
            leaks += sum(1 for name in os.listdir(d) if name.startswith(".jjconflict-"))
        except OSError:
            pass
    return leaks


def jj(ws, *args):
    return subprocess.run(["jj-lite", *args], cwd=str(ws), capture_output=True, text=True, check=False)


def status(ws):
    """Returns the jj-lite status text; a failed or possibly truncated status fails the unit."""
    r = jj(ws, "status")
    if r.returncode != 0:
        raise RuntimeError("jj-lite status failed (exit %d): %s" % (r.returncode, (r.stderr or r.stdout).strip()[-400:]))
    size = len(r.stdout.encode("utf-8", "replace"))
    if size >= STATUS_LIMIT_BYTES - STATUS_LINE_MARGIN:
        raise RuntimeError("jj-lite status output is %d bytes; jj-server truncates at %d bytes without notice, "
                           "so the conflict list cannot be trusted" % (size, STATUS_LIMIT_BYTES))
    return r.stdout


def commit_id(ws, rev):
    r = jj(ws, "log", "--no-graph", "-r", rev, "-T", "commit_id")
    m = HEX_RE.search(r.stdout)
    if not m:
        raise RuntimeError("no commit id for %s: %r %r" % (rev, r.stdout[-200:], r.stderr[-200:]))
    return m.group(1)


def mount_verified(ready_file):
    """True when jj-vfs wrote its ready file and the mountpoint is a mount in this namespace."""
    return pathlib.Path(ready_file).is_file() and os.path.ismount(str(MOUNT))


def write_phase(phase, doc):
    (STATE / (phase + ".json")).write_text(json.dumps(doc), encoding="utf-8")


def run_phase(base_commit, phase):
    """Mounts base_commit through jj-vfs and runs one phase of this script inside the mount."""
    state = STATE / ("vfs-" + phase)
    MOUNT.mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)
    out_file = STATE / (phase + ".json")
    if out_file.exists():
        out_file.unlink()
    cmd = [
        "jj-vfs", "run",
        "--mountpoint", str(MOUNT),
        "--server", os.environ["JJ_SERVER_URL"],
        "--project", os.environ["JJ_SERVER_PROJECT"],
        "--repo", os.environ["JJ_SERVER_REPO"],
        "--base-commit", base_commit,
        "--state-dir", str(state),
        "--control-socket", str(state / "vfs.sock"),
        "--ready-file", str(state / "ready.json"),
        "--mem-cache-bytes", (os.environ.get("SWARM_VFS_MEM_CACHE_BYTES") or "134217728").strip() or "134217728",
    ]
    vfs_ttl = (os.environ.get("SWARM_VFS_TTL_SEC") or "").strip()
    if vfs_ttl:
        cmd += ["--ttl-sec", vfs_ttl]
    cache = os.environ.get("JJ_SERVER_CACHE_SOCKET", "")
    if cache and os.path.exists(cache):
        cmd += ["--cache-socket", cache]
    cmd += ["--", sys.executable, os.path.abspath(__file__), phase]
    r = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, check=False)
    if r.returncode != 0 or not out_file.is_file():
        raise RuntimeError("jj-vfs phase %s failed (exit %s): %s" % (phase, r.returncode, r.stderr.strip()[-600:]))
    return json.loads(out_file.read_text(encoding="utf-8"))


def is_pro_model(model):
    m = (model or "").strip().lower()
    return m == "pro" or "-pro" in m or "pro-" in m


def resolve_workspace_mode(backend):
    raw = (os.environ.get("SWARM_AGENT_WORKSPACE", "auto") or "auto").strip().lower()
    if raw in ("mount", "exchange"):
        return raw
    return "exchange" if backend == "jetski" else "mount"


def agent_settings():
    backend = os.environ.get("SWARM_AGENT_BACKEND", "agy")
    model = (os.environ.get("SWARM_AGENT_MODEL", "") or "").strip()
    if not model and backend == "agy":
        model = (os.environ.get("AGY_MODEL", "") or "").strip()
    if not model:
        model = "gemini-4-hydrogen"
    return {
        "backend": backend,
        "workspace": resolve_workspace_mode(backend),
        "files_per_session": max(1, int(os.environ.get("SWARM_FILES_PER_SESSION", "4") or "4")),
        "session_parallelism": max(1, int(os.environ.get("SWARM_SESSION_PARALLELISM", "4") or "4")),
        "timeout_sec": float(os.environ.get("SWARM_AGENT_TIMEOUT_SEC", "1800") or "1800"),
        "model": model,
    }


def _safe_nonneg_int(val):
    if isinstance(val, bool) or val is None:
        return 0
    try:
        n = int(val)
    except (TypeError, ValueError):
        return 0
    return n if n > 0 else 0


def _truncate_utf8_bytes(text, limit=4096):
    raw = (text or "").encode("utf-8", "replace")
    if len(raw) <= limit:
        return raw.decode("utf-8", "replace")
    return raw[:limit].decode("utf-8", "ignore")


def extract_telemetry_from_objects(objs):
    """Best-effort extraction of session id, model, turns, and token counts from JSON dicts."""
    info = {"session_id": "", "model": "", "turns": 0, "input_tokens": 0, "output_tokens": 0}
    explicit_turns, event_turns = 0, 0
    for obj in objs:
        if not isinstance(obj, dict):
            continue
        for key in ("session_id", "sessionId", "conversation_id", "conversationId"):
            val = obj.get(key)
            if isinstance(val, str) and val.strip() and not info["session_id"]:
                info["session_id"] = val.strip()
        for key in ("model", "model_name", "modelName", "agent_model", "agentModel"):
            val = obj.get(key)
            if isinstance(val, str) and val.strip() and not info["model"]:
                info["model"] = val.strip()
        for key in ("turns", "num_turns", "numTurns", "agent_turns", "agentTurns"):
            n = _safe_nonneg_int(obj.get(key))
            if n > explicit_turns:
                explicit_turns = n
        if obj.get("type") in ("turn", "assistant", "assistant_message", "model_turn"):
            event_turns += 1
        usage = obj.get("usage") if isinstance(obj.get("usage"), dict) else obj
        for key in ("input_tokens", "inputTokens", "prompt_tokens", "promptTokens", "agent_input_tokens"):
            n = _safe_nonneg_int(usage.get(key))
            if n > info["input_tokens"]:
                info["input_tokens"] = n
        for key in ("output_tokens", "outputTokens", "completion_tokens", "completionTokens", "candidates_tokens", "candidatesTokens", "agent_output_tokens"):
            n = _safe_nonneg_int(usage.get(key))
            if n > info["output_tokens"]:
                info["output_tokens"] = n
        stats_obj = obj.get("stats")
        if isinstance(stats_obj, dict) and isinstance(stats_obj.get("models"), dict):
            in_sum, out_sum = 0, 0
            for mname, mdata in stats_obj["models"].items():
                if isinstance(mname, str) and mname.strip() and not info["model"]:
                    info["model"] = mname.strip()
                if not isinstance(mdata, dict):
                    continue
                toks = mdata.get("tokens")
                if isinstance(toks, dict):
                    in_sum += _safe_nonneg_int(toks.get("prompt")) or _safe_nonneg_int(toks.get("input"))
                    out_sum += _safe_nonneg_int(toks.get("candidates")) or _safe_nonneg_int(toks.get("output"))
            if in_sum > info["input_tokens"]:
                info["input_tokens"] = in_sum
            if out_sum > info["output_tokens"]:
                info["output_tokens"] = out_sum
    info["turns"] = max(explicit_turns, event_turns)
    return info


def parse_agy_json_telemetry(raw_text):
    """Best-effort extraction of session id, model, turns, and token counts from agy --output-format json stdout."""
    text = (raw_text or "").strip()
    if not text:
        return {"session_id": "", "model": "", "turns": 0, "input_tokens": 0, "output_tokens": 0}
    objs = []
    try:
        parsed = json.loads(text)
        objs = parsed if isinstance(parsed, list) else [parsed]
    except Exception:
        for line in text.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                objs.append(json.loads(line))
            except Exception:
                pass
    return extract_telemetry_from_objects(objs)


def build_prompt(agent_dir, holds_only_conflicted, areas, chunk, result_file):
    lines = []
    for c in chunk:
        d = "- %s (%d conflict blocks" % (c["path"], c.get("marker_blocks", 0))
        if c.get("renamed_to"):
            d += ("; one side RENAMED this file to %s, which is also present: port the other side's edits into %s and delete %s"
                  % (c["renamed_to"], c["renamed_to"], c["path"]))
        lines.append(d + ")")
    holds = "holds only the conflicted files" if holds_only_conflicted else "is the working tree"
    return (
        "You are resolving real merge conflicts from Linux kernel development. Directory %s %s of a merge "
        "of independent kernel branches (areas: %s).\n" % (agent_dir, holds, ", ".join(areas))
        + "The conflicted files contain Jujutsu (jj) conflict markers. A block starts with a line '<<<<<<< Conflict N of M' "
        "(the word can also be lowercase) and ends with '>>>>>>> Conflict N of M ends'. The marker runs can be longer than 7 "
        "characters when the file itself contains similar lines. Inside a block, a section that starts with '%%%%%%%' is a "
        "diff from the common base to one side (lines with '-' removed, '+' added, ' ' context; a following line that starts "
        "with '\\\\\\\\\\\\\\' continues the section header), and a section that starts with '+++++++' is the full text of another side.\n"
        + "Resolve exactly these files (paths relative to %s):\n%s\n\n" % (agent_dir, "\n".join(lines))
        + "Rules:\n"
        "1. Edit each file in place so the intended change of EVERY side survives. Apply each diff section on top of the "
        "full-text section. Never just pick one side unless the sides are identical.\n"
        "2. Remove every conflict marker line. The result must be valid source that a kernel maintainer would accept for this merge.\n"
        "3. If a side is absent in a conflict, the file may have been deleted on that side. Decide from the content whether "
        "the deletion (for example a file that was converted or moved) or the edit should win, and say which in your notes. "
        "Delete the file if deletion wins.\n"
        + "4. Use only the content in %s. Do not read any other git repository or clone, do not use the network, and do not "
        "look up upstream Linux. This is a graded test of merge resolution.\n" % agent_dir
        + "5. Do not run jj or git commands. Do not touch files that are not named above.\n"
        "6. This is a file-editing task only. Do not write plans or artifacts, do not file or update bugs, do not create CLs, "
        "and do not start subagents or other conversations.\n"
        + "When finished, write JSON to %s: " % result_file
        + '{"resolved_files": ["path", ...], "deleted_files": ["path", ...], "notes": {"path": "one sentence on how you combined the sides"}} '
        "and then stop."
    )


def copy_entry(src, dst, exec_bit=None):
    """Copies one file or symlink; exec_bit, when given, sets the mode instead of the source mode."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.is_symlink() or dst.exists():
        dst.unlink()
    if src.is_symlink():
        os.symlink(os.readlink(src), dst)
    else:
        shutil.copyfile(src, dst)
        if exec_bit is None:
            exec_bit = bool(os.stat(src).st_mode & 0o111)
        os.chmod(dst, 0o755 if exec_bit else 0o644)


def copy_out(ws, exchange, rel_paths):
    """Copies the listed files out of the mount, because agent sessions outside jj-vfs cannot see the mount."""
    if exchange.is_symlink():
        exchange.unlink()
    elif exchange.exists():
        shutil.rmtree(exchange)
    exchange.mkdir(parents=True)
    copied = {}
    for rel in rel_paths:
        src = ws / rel
        is_link = src.is_symlink()
        copied[rel] = {"blob": path_blob_id(ws, rel), "symlink": is_link,
                       "exec": not is_link and src.is_file() and bool(os.stat(src).st_mode & 0o111)}
        if copied[rel]["blob"] != "(absent)":
            copy_entry(src, exchange / rel)
    return copied


def exchange_path_state(exchange, rel, was_symlink):
    """Returns 'ok', 'absent', or 'rejected' for one copied path after the agent step.

    A session must not make the driver read or write outside the exchange
    directory, so a symlink that the driver did not put there rejects the path.
    """
    root = os.path.realpath(exchange)
    cur = pathlib.Path(exchange)
    parts = pathlib.PurePosixPath(rel).parts
    for i, part in enumerate(parts):
        cur = cur / part
        last = i == len(parts) - 1
        if not os.path.lexists(cur):
            return "absent"
        if cur.is_symlink():
            if not (last and was_symlink):
                return "rejected"
        elif cur.is_dir() == last:
            # A directory where the file was is not a file; a file where a directory was hides the path.
            return "rejected" if last else "absent"
    parent = os.path.realpath(cur.parent)
    if parent != root and not parent.startswith(root + os.sep):
        return "rejected"
    return "ok"


def copy_back(ws, exchange, copied, deletable):
    """Applies the sessions' edits and deletions to the mount.

    Only the paths in deletable, the conflicted ones, can be deleted. Returns the
    number of entries that no prompt asked for and the number of rejected paths.
    """
    if exchange.is_symlink() or not exchange.is_dir():
        raise RuntimeError("exchange directory %s is missing or is not a directory after the agent step" % exchange)
    rejected = 0
    for rel, info in copied.items():
        state = exchange_path_state(exchange, rel, info["symlink"])
        if state == "rejected":
            rejected += 1
        elif state == "absent":
            if rel in deletable and ((ws / rel).is_symlink() or (ws / rel).exists()):
                (ws / rel).unlink()
        elif path_blob_id(exchange, rel) != info["blob"] or (exchange / rel).is_symlink() != info["symlink"]:
            # A file that was in the mount keeps its mode, because a rewrite by an editor can drop the exec bit.
            keep_mode = info["blob"] != "(absent)" and not info["symlink"]
            copy_entry(exchange / rel, ws / rel, info["exec"] if keep_mode else None)
    expected_dirs = {str(p) for rel in copied for p in pathlib.PurePosixPath(rel).parents}
    unexpected = 0
    for root, dirs, names in os.walk(exchange):
        for name in dirs + names:
            rel = os.path.relpath(os.path.join(root, name), exchange)
            if rel not in copied and rel not in expected_dirs:
                unexpected += 1
    return unexpected, rejected


def run_agent(ws, areas, conflicts, rename_targets, unit_name):
    """Runs one agent session per chunk of conflicted files; nothing the agent reports is measured."""
    settings = agent_settings()
    result_dir = STATE / "agent-results"
    result_dir.mkdir(parents=True, exist_ok=True)
    workspace_mode = settings["workspace"]
    model = settings["model"]
    out = {"agent_sessions": 0, "agent_wall_ms": 0.0, "agent_model": model, "agent_turns": 0, "agent_input_tokens": 0,
           "agent_output_tokens": 0, "agent_errors": [], "agent_conversation_ids": [],
           "agent_workspace": workspace_mode, "exchange_unexpected_files": 0, "exchange_rejected_files": 0}
    if is_pro_model(model):
        msg = ("disallowed *-pro* model in %s mode: %s (use gemini-4-hydrogen or a flash model)" % (settings["backend"], model))[:300]
        out["agent_errors"].append(msg)
        out["error"] = msg
        return out
    agent_dir, copied = ws, None
    if workspace_mode == "exchange":
        agent_dir = STATE / "exchange"
        copied = copy_out(ws, agent_dir, [c["path"] for c in conflicts] + rename_targets)
    tasks = []
    per_session = settings["files_per_session"]
    for k in range(0, len(conflicts), per_session):
        name = "%s-%d" % (unit_name, k // per_session)
        result_file = str(result_dir / (name + ".json"))
        task = {"name": name, "title": "Linux merge-window resolve " + name, "result_file": result_file,
                "prompt": build_prompt(agent_dir, copied is not None, areas, conflicts[k:k + per_session], result_file)}
        if model:
            task["model"] = model
        tasks.append(task)
    out["agent_sessions"] = len(tasks)
    timeout = settings["timeout_sec"]
    observed_model = ""
    t0 = now_ms()
    if settings["backend"] == "jetski":
        url = os.environ["SWARM_LAUNCHER_URL"].rstrip("/") + "/spawn?wait=true&archive=true"
        parallel = settings["session_parallelism"]
        for b in range(0, len(tasks), parallel):
            body = json.dumps({"tasks": tasks[b:b + parallel], "wait": True, "archive": True,
                               "poll_interval_sec": 3.0, "timeout_sec": timeout}).encode()
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=timeout + 300) as resp:
                    sessions = json.loads(resp.read().decode()).get("sessions", [])
                for s in sessions:
                    if not isinstance(s, dict):
                        continue
                    if s.get("conversation_id"):
                        out["agent_conversation_ids"].append(s["conversation_id"])
                    objs = [s]
                    if isinstance(s.get("metadata"), dict):
                        objs.append(s["metadata"])
                    if isinstance(s.get("result"), dict):
                        objs.append(s["result"])
                    else:
                        rf = s.get("result_file")
                        if isinstance(rf, str) and rf and os.path.isfile(rf):
                            try:
                                loaded = json.loads(pathlib.Path(rf).read_text(encoding="utf-8", errors="replace"))
                                if isinstance(loaded, dict):
                                    objs.append(loaded)
                            except Exception:
                                pass
                    tel = extract_telemetry_from_objects(objs)
                    if tel.get("model") and not observed_model:
                        observed_model = tel["model"]
                    out["agent_turns"] += int(tel.get("turns", 0) or 0)
                    out["agent_input_tokens"] += int(tel.get("input_tokens", 0) or 0)
                    out["agent_output_tokens"] += int(tel.get("output_tokens", 0) or 0)
                    if s.get("error") or s.get("state") in ("failed", "timeout"):
                        out["agent_errors"].append(("%s: state=%s %s" % (s.get("name"), s.get("state"), s.get("error", "")))[:300])
            except Exception as exc:
                out["agent_errors"].append(("launcher batch %d: %r" % (b // parallel, exc))[:300])
    else:
        def run_one_agy(task):
            cmd = ["agy", "-p", task["prompt"], "--output-format", "json", "--dangerously-skip-permissions"]
            if model:
                cmd += ["--model", model]
            try:
                r = subprocess.run(cmd, cwd=str(agent_dir), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True, check=False, timeout=timeout)
                try:
                    (result_dir / (task["name"] + ".agy.json")).write_text(r.stdout or "", encoding="utf-8")
                except OSError:
                    pass
                try:
                    tel = parse_agy_json_telemetry(r.stdout)
                except Exception:
                    tel = {"session_id": "", "model": "", "turns": 0, "input_tokens": 0, "output_tokens": 0}
                err = ""
                if r.returncode != 0:
                    err = ("%s: agy exit %d %s" % (task["name"], r.returncode, (r.stderr or "").strip()[-200:]))[:300]
                return tel, err
            except (OSError, subprocess.TimeoutExpired) as exc:
                return {"session_id": "", "model": "", "turns": 0, "input_tokens": 0, "output_tokens": 0}, ("%s: %r" % (task["name"], exc))[:300]

        max_workers = max(1, min(len(tasks), settings["session_parallelism"]))
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
            futs = [pool.submit(run_one_agy, task) for task in tasks]
            for fut in futs:
                tel, err = fut.result()
                if tel.get("session_id"):
                    out["agent_conversation_ids"].append(tel["session_id"])
                if tel.get("model") and not observed_model:
                    observed_model = tel["model"]
                out["agent_turns"] += int(tel.get("turns", 0) or 0)
                out["agent_input_tokens"] += int(tel.get("input_tokens", 0) or 0)
                out["agent_output_tokens"] += int(tel.get("output_tokens", 0) or 0)
                if err:
                    out["agent_errors"].append(err)
    if observed_model:
        out["agent_model"] = observed_model
    if copied is not None:
        out["exchange_unexpected_files"], out["exchange_rejected_files"] = copy_back(
            ws, agent_dir, copied, {c["path"] for c in conflicts})
    out["agent_wall_ms"] = round(now_ms() - t0, 2)
    return out


def run_verify(ws, mode, rel_paths):
    """Post-resolution verification of resolved files; captures up to 4096 bytes of combined diagnostics on failure."""
    checked, failed, errors, diagnostics = 0, [], [], {}
    cache = pathlib.Path(os.environ.get("SWARM_KBUILD_CACHE", "/opt/linux-kbuild-cache"))
    kbuild = pathlib.Path(os.environ.get("SWARM_KBUILD_DIR", "/tmp/kbuild"))
    try:
        if mode == "syntax":
            clang = ["clang", "-fsyntax-only", "-D__KERNEL__", "-Iinclude", "-Iinclude/uapi", "-Iarch/x86/include", "-Iarch/x86/include/uapi"]
            for root in (cache, kbuild):
                for sub in ("include", "arch/x86/include/generated", "arch/x86/include/generated/uapi"):
                    if (root / sub).is_dir():
                        clang.append("-I%s" % (root / sub))
            for root in (kbuild, cache):
                if (root / "include/generated/autoconf.h").is_file():
                    clang += ["-include", str(root / "include/generated/autoconf.h")]
                    break
            for rel in rel_paths:
                if rel.endswith((".c", ".h")) and (ws / rel).is_file():
                    p = subprocess.run(clang + [str(ws / rel)], cwd=str(ws), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       text=True, errors="replace", check=False)
                    checked += 1
                    if p.returncode != 0:
                        failed.append(rel)
                        diagnostics[rel] = _truncate_utf8_bytes((p.stdout or "").strip(), 4096)
        elif mode == "kbuild":
            make = ["make", "LLVM=1", "CC=clang", "HOSTCC=clang", "O=%s" % kbuild]
            kbuild.mkdir(parents=True, exist_ok=True)
            prepared = (kbuild / "include/generated/autoconf.h").is_file()
            if not prepared:
                p = subprocess.run(make + ["defconfig", "modules_prepare"], cwd=str(ws), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   text=True, errors="replace", check=False)
                prepared = p.returncode == 0
                if not prepared:
                    errors.append("make defconfig modules_prepare failed (exit %d); no file was compiled" % p.returncode)
                    diag = _truncate_utf8_bytes((p.stdout or "").strip(), 4096)
                    if diag:
                        diagnostics["<kbuild-prepare>"] = diag
            for rel in rel_paths if prepared else []:
                if rel.endswith(".c") and (ws / rel).is_file():
                    p = subprocess.run(make + [rel[:-2] + ".o"], cwd=str(ws), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       text=True, errors="replace", check=False)
                    checked += 1
                    if p.returncode != 0:
                        failed.append(rel)
                        diagnostics[rel] = _truncate_utf8_bytes((p.stdout or "").strip(), 4096)
        else:
            for rel in rel_paths:
                if (ws / rel).is_file():
                    checked += 1
                    left = count_marker_lines(read_text(ws / rel))
                    if left > 0:
                        failed.append(rel)
                        diagnostics[rel] = "leftover conflict marker lines: %d" % left
    except OSError as exc:
        errors.append("%s checker could not start: %r" % (mode, exc))
    return {"verify_checked": checked, "verify_failed_files": failed, "verify_errors": [e[:300] for e in errors], "verify_diagnostics": diagnostics}


def resolve_unit(spec, areas, commit_message, with_blobs):
    """Measures the conflicts of the mounted commit, runs the agent, measures again, and commits."""
    ws = MOUNT
    rename_map = spec.get("rename_map") or {}
    verified = mount_verified(STATE / "vfs-resolve" / "ready.json")
    status_text = status(ws)
    flag = conflict_flag(status_text, commit_id(ws, "@"))
    conflicts = []
    rename_targets = []
    for path in parse_conflicts(status_text):
        c = {"path": path, "marker_blocks": count_marker_blocks(read_text(ws / path))}
        target = rename_map.get(path)
        if target and (ws / target).is_file():
            # jj has no rename detection, so the agent is told where the other side moved the file.
            c["renamed_to"] = target
            if target not in rename_targets:
                rename_targets.append(target)
        conflicts.append(c)
    paths = [c["path"] for c in conflicts]
    existed = {rel for rel in paths if os.path.lexists(ws / rel)}
    touched = paths + rename_targets
    settings = agent_settings()
    out = {
        "direct_vfs_mount_verified": verified,
        "markers_observed": any(c["marker_blocks"] > 0 for c in conflicts),
        "conflicts": conflicts,
        "jjconflict_leaks": count_jjconflict_leaks(ws, paths),
        "agent_sessions": 0, "agent_wall_ms": 0.0, "agent_model": settings["model"], "agent_turns": 0, "agent_input_tokens": 0, "agent_output_tokens": 0,
        "agent_errors": [], "agent_conversation_ids": [],
        "agent_workspace": settings["workspace"],
        "exchange_unexpected_files": 0,
        "exchange_rejected_files": 0,
        "agent_settings": settings,
    }
    checked = flag != "unavailable"
    mismatch = checked and (flag == "true") != bool(conflicts)
    if is_pro_model(settings["model"]):
        msg = ("disallowed *-pro* model in %s mode: %s (use gemini-4-hydrogen or a flash model)" % (settings["backend"], settings["model"]))[:300]
        out["agent_errors"].append(msg)
        out["error"] = msg
        out["unresolved_paths"] = paths
        out["conflict_flag"] = flag
        out["accounting_checked"] = checked
        out["accounting_mismatch"] = mismatch
        return out
    if conflicts:
        out.update(run_agent(ws, areas, conflicts, rename_targets, spec["unit_name"]))
        if out.get("error"):
            out["unresolved_paths"] = paths
            out["conflict_flag"] = flag
            out["accounting_checked"] = checked
            out["accounting_mismatch"] = mismatch
            return out
    status_text = status(ws)
    unresolved = parse_conflicts(status_text)
    flag = conflict_flag(status_text, commit_id(ws, "@"))
    if flag != "unavailable":
        checked = True
        mismatch = mismatch or (flag == "true") != bool(unresolved)
    out["unresolved_paths"] = unresolved
    out["resolved_by_deletion"] = [rel for rel in paths if rel in existed and not os.path.lexists(ws / rel)]
    if out["exchange_rejected_files"]:
        out["error"] = ("%d exchange paths were rejected at copy-back: a symlink that the driver did not create, "
                        "or a directory in place of a file" % out["exchange_rejected_files"])
    out["marker_lines_left"] = sum(count_marker_lines(read_text(ws / rel)) for rel in touched)
    out["conflict_flag"] = flag
    out["accounting_checked"] = checked
    out["accounting_mismatch"] = mismatch
    out.update(run_verify(ws, spec.get("conflict_verify", "structural"), touched))
    if with_blobs:
        wanted = sorted(set(spec.get("truth_paths") or []) | set(touched))
        out["final_blobs"] = {rel: path_blob_id(ws, rel) for rel in wanted}
    r = jj(ws, "commit", "-m", commit_message)
    if r.returncode != 0:
        raise RuntimeError("jj-lite commit failed: " + (r.stderr or r.stdout).strip()[-400:])
    out["tip_commit_oid"] = commit_id(ws, "@-")
    return out
`
