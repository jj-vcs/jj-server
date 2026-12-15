#!/usr/bin/env python3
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

"""Offline smoke test suite for demo-harness (demo and benchmark test harness; not core jj-server).

Verifies Dockerfile directives and zero pipe-to-shell patterns, `bash -n` on
shell scripts, `ast.parse` on Python runner scripts, and end-to-end execution
of `demo-init`, `demo-load`, and `demo-feature` (including p50/p95 math,
fuse/direct mount modes with zero baked-seed copy, allowed-path enforcement,
and timeout enforcement).
"""

from __future__ import annotations

import ast
import json
import math
import os
import pathlib
import re
import shutil
import stat
import subprocess
import tempfile
import time
import unittest

DEMO_HARNESS_DIR = pathlib.Path(__file__).resolve().parent
DEFAULT_SCRATCH_BASE = pathlib.Path(
    os.environ.get(
        "JJ_SERVER_WP75_SCRATCH",
        str(
            pathlib.Path(tempfile.gettempdir())
            / "jj-server-work"
            / "m7a"
            / "wp7-5"
            / "py-smoke"
        ),
    )
)

MOCK_JJ_SOURCE = """#!/usr/bin/env python3
import hashlib
import json
import os
import sys
import time
from pathlib import Path

STATE_FILE = os.environ["MOCK_JJ_STATE_FILE"]


def load_state():
    if os.path.isfile(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as fh:
            return json.load(fh)
    return {
        "inits": [],
        "commits": [],
        "tests": [],
        "baseline": {},
        "last_commit_id": "",
    }


def save_state(st):
    Path(STATE_FILE).parent.mkdir(parents=True, exist_ok=True)
    with open(STATE_FILE, "w", encoding="utf-8") as fh:
        json.dump(st, fh)


def snap(root: Path):
    res = {}
    if not root.is_dir():
        return res
    for dp, dns, fns in os.walk(root):
        dns[:] = [d for d in sorted(dns) if d != ".jj"]
        for fn in sorted(fns):
            p = Path(dp) / fn
            rel = p.relative_to(root).as_posix()
            res[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return res


args = sys.argv[1:]
st = load_state()
ws = Path(os.environ.get("WORKSPACE_DIR") or os.getcwd()).resolve()

if args[:2] == ["server", "init"]:
    st["inits"].append(args[2:])
    st["seeded"] = (ws / "SEED_MARKER").is_file()
    ws.mkdir(parents=True, exist_ok=True)
    st["baseline"] = snap(ws)
    save_state(st)
    sys.exit(0)

if args == ["diff", "--name-only"]:
    cur = snap(ws)
    base = st.get("baseline") or {}
    changed = {k for k, v in cur.items() if base.get(k) != v}
    for p in sorted(changed | (set(base) - set(cur))):
        print(p)
    sys.exit(0)

if len(args) >= 3 and args[:2] == ["commit", "-m"]:
    idx = len(st["commits"])
    raw_delays = os.environ.get("MOCK_JJ_DELAYS_MS", "").split(",")
    delays = [float(x) for x in raw_delays if x.strip()]
    if idx < len(delays):
        time.sleep(delays[idx] / 1000.0)
    raw_id = f"{idx + 1}:{args[2]}".encode("utf-8")
    cid = hashlib.sha1(raw_id).hexdigest()
    st["commits"].append({"msg": args[2], "commit": cid})
    st["last_commit_id"] = cid
    st["baseline"] = snap(ws)
    save_state(st)
    print(f"Committed {cid}")
    sys.exit(0)

if args[:1] == ["log"]:
    if st.get("last_commit_id"):
        print(st["last_commit_id"])
        sys.exit(0)
    sys.exit(1)

if args[:2] == ["server", "test"]:
    slp = float(os.environ.get("MOCK_JJ_TEST_SLEEP", "0") or "0")
    if slp > 0:
        time.sleep(slp)
    inv = os.environ.get("MOCK_JJ_INVOCATION", "inv-py-smoke-001")
    portal_base = (
        "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081"
        "/bazel-invocations"
    )
    print(json.dumps({
        "passed": True,
        "invocation_id": inv,
        "portal_url": f"{portal_base}/{inv}",
        "duration_ms": 55,
        "stats": {
            "total_actions": 8,
            "remote_cache_hits": 6,
            "remote_executions": 2,
            "local_executions": 0,
        },
    }, separators=(",", ":")))
    sys.exit(0)

sys.exit(2)
"""


def _extract_python_sources(script_path: pathlib.Path) -> list[str]:
  text = script_path.read_text(encoding="utf-8")
  first_line = text.splitlines()[0] if text else ""
  if first_line.startswith("#!") and "python" in first_line:
    return [text]
  return re.findall(r"<<'PY'\r?\n(.*?)\r?\nPY(?:\r?\n|\Z)", text, re.DOTALL)


class DemoHarnessSmokeTest(unittest.TestCase):

  def setUp(self) -> None:
    super().setUp()
    DEFAULT_SCRATCH_BASE.mkdir(parents=True, exist_ok=True)
    self.tmp = pathlib.Path(
        tempfile.mkdtemp(prefix="case-", dir=str(DEFAULT_SCRATCH_BASE))
    )
    self.mock_bin = self.tmp / "bin"
    self.mock_bin.mkdir(parents=True, exist_ok=True)
    jj_file = self.mock_bin / "jj"
    jj_file.write_text(MOCK_JJ_SOURCE, encoding="utf-8")
    jj_file.chmod(0o755)
    self.state_file = self.tmp / "state.json"

  def tearDown(self) -> None:
    shutil.rmtree(self.tmp, ignore_errors=True)
    super().tearDown()

  def test_dockerfile_and_zero_pipe_to_shell(self) -> None:
    dockerfile = (DEMO_HARNESS_DIR / "Dockerfile").read_text(encoding="utf-8")
    for expected in (
        "node:22-bookworm-slim",
        "python3.11",
        "python3-pytest",
        "python3-yaml",
        "/usr/local/bin/jj",
        "/usr/local/bin/jj-lite",
        "/usr/local/bin/jj-client",
        "DEFAULT_CLIENT_MODE=jj",
        "DEFAULT_ACTOR_SUBAGENTS=0",
        "ENABLE_LINUX_KBUILD=0",
        "REQUIRE_JJ_CLIENT=1",
        "REQUIRE_JJ_VFS=1",
        "/usr/local/bin/jj-sync",
        "/usr/local/bin/demo-meta",
        "/usr/local/bin/demo-agentd",
        "/usr/local/bin/demo-subagent-mcp",
        "/usr/local/bin/jj-vfs",
        "/usr/local/bin/demo-init",
        "/usr/local/bin/demo-load",
        "/usr/local/bin/demo-feature",
        "DEMO_AGENTD_PORT=8090",
        "EXPOSE 8090",
        "WORKDIR /workspace",
        "entrypoint.sh",
    ):
      self.assertIn(expected, dockerfile)
    for forbidden in (
        "REQUIRE_AGY_BIN",
        "/usr/local/bin/agy",
        "agy-bin",
        "agy-native",
        "/etc/antigravity",
        "/home/node/.gemini",
        "AGY_MODEL",
        "AGY_LLM_ROUTE",
        "AGY_CLI_DISABLE_AUTO_UPDATE",
        "/opt/jj-server/seed",
        "SnapshotSeed",
        "RUN --mount=",
        "jj-th" + "in",
        "jj-thi" + "ck",
        "REQUIRE_THI" + "CK_CLIENT",
        "jj-" + "full",
        "REQUIRE_JJ_" + "FULL",
        "/opt/" + "ax",
        "ax" + "-runner",
        "MODEL_" + "GATEWAY",
        "model-" + "gateway",
        "GATEWAY_" + "PROXY",
    ):
      self.assertNotIn(forbidden, dockerfile)

    ep_src = (DEMO_HARNESS_DIR / "entrypoint.sh").read_text(encoding="utf-8")
    self.assertIn("/usr/local/bin/demo-agentd", ep_src)
    for forbidden in (
        "/opt/" + "ax",
        "ax" + "-task-runner",
        "MODEL_" + "GATEWAY",
        "model-" + "gateway",
        "GATEWAY_" + "PROXY",
        "/usr/local/bin/agy",
        "/etc/antigravity",
        "AGY_MODEL",
        "AGY_LLM_ROUTE",
    ):
      self.assertNotIn(forbidden, ep_src)

    self.assertFalse((DEMO_HARNESS_DIR / "bin" / "agy").exists())
    self.assertFalse((DEMO_HARNESS_DIR / "config").exists())
    self.assertFalse((DEMO_HARNESS_DIR / "fetch_agy.sh").exists())

    init_src = (DEMO_HARNESS_DIR / "bin" / "demo-init").read_text(
        encoding="utf-8"
    )
    self.assertNotIn("/opt/jj-server/seed", init_src)
    self.assertNotIn("cp -a", init_src)
    self.assertNotIn("SnapshotSeed", init_src)

    pipe_re = re.compile(
        r"\b" + "cu" + "rl" + r"\b[^\n]*\|[^\n]*\b(?:ba|da|z)?" + "sh" + r"\b",
        re.I,
    )
    for path in DEMO_HARNESS_DIR.rglob("*"):
      if path.is_file():
        text = path.read_text(encoding="utf-8", errors="ignore")
        self.assertIsNone(
            pipe_re.search(text), f"Forbidden pipe-to-shell found in {path}"
        )

  def test_bash_and_python_syntax_on_all_scripts(self) -> None:
    bash_scripts = [
        DEMO_HARNESS_DIR / "entrypoint.sh",
        DEMO_HARNESS_DIR / "stage_and_build.sh",
        DEMO_HARNESS_DIR / "bin" / "demo-init",
        DEMO_HARNESS_DIR / "bin" / "demo-load",
        DEMO_HARNESS_DIR / "bin" / "demo-feature",
    ]
    python_scripts = [
        DEMO_HARNESS_DIR / "bin" / "demo-load",
        DEMO_HARNESS_DIR / "bin" / "demo-feature",
    ]
    for script in bash_scripts:
      self.assertTrue(script.is_file(), f"Missing script {script}")
      self.assertTrue(
          bool(script.stat().st_mode & stat.S_IXUSR),
          f"Not executable: {script}",
      )
      proc = subprocess.run(
          ["bash", "-n", str(script)],
          capture_output=True,
          text=True,
          check=False,
      )
      self.assertEqual(proc.returncode, 0, proc.stderr)

    for script in python_scripts:
      self.assertTrue(script.is_file(), f"Missing script {script}")
      self.assertTrue(
          bool(script.stat().st_mode & stat.S_IXUSR),
          f"Not executable: {script}",
      )
      blocks = _extract_python_sources(script)
      self.assertGreater(
          len(blocks), 0, f"No Python source blocks found in {script}"
      )
      for block in blocks:
        ast.parse(block, filename=str(script))

  def test_demo_init_and_load(self) -> None:
    base_sha = "1" * 40
    ws = self.tmp / "workspace"

    env = os.environ.copy()
    env.update({
        "PATH": f"{self.mock_bin}:{env.get('PATH', '')}",
        "MOCK_JJ_STATE_FILE": str(self.state_file),
        "MOCK_JJ_DELAYS_MS": "5,25,10,50,15",
        "WORKSPACE_DIR": str(ws),
        "JJ_SERVER_MOUNT_MODE": "direct",
        "JJ_SERVER_URL": (
            "http://jj-server.jj-server-system.svc.cluster.local:50051"
        ),
        "JJ_SERVER_PROJECT": "demo-workload",
        "JJ_SERVER_REPO": "demo-workload-actor-py",
        "JJ_SERVER_BASE": base_sha,
        "COMMITS": "5",
        "SLEEP_MS_MIN": "1",
        "SLEEP_MS_MAX": "2",
    })
    proc = subprocess.run(
        [str(DEMO_HARNESS_DIR / "bin" / "demo-load")],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(proc.returncode, 0, proc.stderr)
    events = [json.loads(line) for line in proc.stdout.strip().splitlines()]
    self.assertEqual(len(events), 7)
    self.assertEqual(events[0]["event"], "ready")
    self.assertEqual(events[0]["repo"], "demo-workload-actor-py")
    self.assertEqual(events[0]["mount_mode"], "direct")
    self.assertEqual(events[0]["client_mode"], "jj")

    commit_ms = []
    for idx, ev in enumerate(events[1:6], start=1):
      self.assertEqual(ev["event"], "commit")
      self.assertEqual(ev["seq"], idx)
      self.assertEqual(len(ev["commit"]), 40)
      self.assertIsInstance(ev["ts_ms"], int)
      self.assertGreater(ev["ts_ms"], 1_000_000_000_000)
      commit_ms.append(ev["ms"])

    sorted_ms = sorted(commit_ms)
    want_p50 = round(sorted_ms[math.ceil(0.50 * 5) - 1], 3)
    want_p95 = round(sorted_ms[math.ceil(0.95 * 5) - 1], 3)
    summary = events[6]
    self.assertEqual(summary["event"], "summary")
    self.assertEqual(summary["commits"], 5)
    self.assertEqual(summary["errors"], 0)
    self.assertAlmostEqual(summary["p50_ms"], want_p50, places=2)
    self.assertAlmostEqual(summary["p95_ms"], want_p95, places=2)

    st = json.loads(self.state_file.read_text(encoding="utf-8"))
    self.assertFalse(st["seeded"])

    # Verify opt-in jj-lite + fuse mode passes --mount to `jj server init`.
    fuse_state = self.tmp / "fuse-state.json"
    fuse_env = dict(env)
    fuse_env.update({
        "MOCK_JJ_STATE_FILE": str(fuse_state),
        "WORKSPACE_DIR": str(self.tmp / "ws-fuse"),
        "JJ_SERVER_CLIENT_MODE": "jj-lite",
        "JJ_SERVER_MOUNT_MODE": "fuse",
    })
    fuse_proc = subprocess.run(
        [str(DEMO_HARNESS_DIR / "bin" / "demo-init")],
        env=fuse_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(fuse_proc.returncode, 0, fuse_proc.stderr)
    fuse_ready = json.loads(fuse_proc.stdout.strip())
    self.assertEqual(fuse_ready["client_mode"], "jj-lite")
    self.assertEqual(fuse_ready["mount_mode"], "fuse")
    fuse_st = json.loads(fuse_state.read_text(encoding="utf-8"))
    self.assertIn("--mount", fuse_st["inits"][0])

  def test_demo_feature_paths_and_timeouts(self) -> None:
    agy_argv_file = self.tmp / "agy-argv.json"
    agy = self.mock_bin / "agy"
    agy.write_text(
        """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path
argv_out = os.environ.get("AGY_ARGV_LOG", "").strip()
if argv_out:
    Path(argv_out).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
mode = os.environ.get("AGY_TEST_MODE", "ok")
if mode == "hang":
    time.sleep(60)
elif mode == "bad_path":
    p = Path("shop/other/unauthorized.py")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("bad = 1\\n", encoding="utf-8")
else:
    paths = (
        "shop/currency/BUILD.bazel",
        "shop/currency/currency.py",
        "shop/currency/currency_test.py",
    )
    for rel in paths:
        p = Path(rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("# generated\\n", encoding="utf-8")
""",
        encoding="utf-8",
    )
    agy.chmod(0o755)

    def run_case(
        name: str, extra: dict[str, str]
    ) -> tuple[subprocess.CompletedProcess[str], float]:
      case_ws = self.tmp / f"ws-{name}"
      env = os.environ.copy()
      env.pop("AGY_MODEL", None)
      env.update({
          "PATH": f"{self.mock_bin}:{env.get('PATH', '')}",
          "MOCK_JJ_STATE_FILE": str(self.tmp / f"state-{name}.json"),
          "AGY_ARGV_LOG": str(agy_argv_file),
          "WORKSPACE_DIR": str(case_ws),
          "JJ_SERVER_URL": "http://jj-server:50051",
          "JJ_SERVER_PROJECT": "demo-workload",
          "JJ_SERVER_REPO": "demo-workload-a1",
          "JJ_SERVER_BASE": "2" * 40,
          "TASK_ID": "t01",
          "TASK_TITLE": "Add currency",
          "TASK_PROMPT": "Create shop/currency",
          "TASK_PATHS": (
              "shop/currency/BUILD.bazel,"
              "shop/currency/currency.py,"
              "shop/currency/currency_test.py"
          ),
          "TASK_TEST": "//shop/currency:currency_test",
      })
      env.update(extra)
      t0 = time.monotonic()
      proc = subprocess.run(
          [str(DEMO_HARNESS_DIR / "bin" / "demo-feature")],
          env=env,
          capture_output=True,
          text=True,
          check=False,
      )
      return proc, time.monotonic() - t0

    # Valid path passes, passes explicit --model, and emits ready/commit/done.
    ok_proc, _ = run_case("ok", {"AGY_TEST_MODE": "ok"})
    self.assertEqual(ok_proc.returncode, 0, ok_proc.stderr)
    self.assertEqual(
        json.loads(agy_argv_file.read_text(encoding="utf-8")),
        ["--model", "gemini-4-hydrogen", "-p", "Create shop/currency"],
    )
    override_proc, _ = run_case(
        "ok-model-override",
        {"AGY_TEST_MODE": "ok", "AGY_MODEL": "gemini-3.8-flash"},
    )
    self.assertEqual(override_proc.returncode, 0, override_proc.stderr)
    self.assertEqual(
        json.loads(agy_argv_file.read_text(encoding="utf-8")),
        ["--model", "gemini-3.8-flash", "-p", "Create shop/currency"],
    )
    out_lines = [json.loads(x) for x in ok_proc.stdout.strip().splitlines()]
    self.assertEqual(len(out_lines), 3)
    self.assertEqual(out_lines[1]["event"], "commit")
    self.assertIsInstance(out_lines[1]["ts_ms"], int)
    self.assertGreater(out_lines[1]["ts_ms"], 1_000_000_000_000)
    self.assertEqual(len(out_lines[1]["commit_id"]), 40)
    self.assertEqual(out_lines[2]["event"], "done")
    self.assertTrue(out_lines[2]["tests_passed"])
    self.assertEqual(out_lines[2]["invocation"], "inv-py-smoke-001")
    self.assertEqual(out_lines[2]["invocation_id"], "inv-py-smoke-001")
    self.assertEqual(out_lines[2]["build_duration_ms"], 55)
    self.assertEqual(out_lines[2]["build_total_actions"], 8)
    self.assertEqual(out_lines[2]["build_remote_cache_hits"], 6)
    self.assertEqual(out_lines[2]["build_remote_executions"], 2)
    self.assertEqual(out_lines[2]["build_local_executions"], 0)
    self.assertAlmostEqual(
        out_lines[2]["build_cache_hit_rate_pct"], 75.0, places=2
    )

    # Unauthorized file modification fails non-zero immediately.
    bad_proc, _ = run_case("bad", {"AGY_TEST_MODE": "bad_path"})
    self.assertNotEqual(bad_proc.returncode, 0)
    self.assertNotIn('"event":"done"', bad_proc.stdout)

    # Agent timeout kills runaway agy with exit code 124.
    hang_proc, elapsed = run_case(
        "hang", {"AGY_TEST_MODE": "hang", "AGENT_TIMEOUT_SECONDS": "1"}
    )
    self.assertEqual(hang_proc.returncode, 124)
    self.assertLess(elapsed, 30.0)

    # AGENT_CLI_BIN override runs custom CLI without agy on PATH, and a missing
    # CLI fails cleanly with exit code 127.
    custom_cli = self.tmp / "custom-agent-cli"
    shutil.copy2(agy, custom_cli)
    custom_cli.chmod(0o755)
    custom_proc, _ = run_case(
        "custom-cli",
        {"AGY_TEST_MODE": "ok", "AGENT_CLI_BIN": str(custom_cli)},
    )
    self.assertEqual(custom_proc.returncode, 0, custom_proc.stderr)

    missing_proc, _ = run_case(
        "missing-cli",
        {"AGENT_CLI_BIN": str(self.tmp / "nonexistent-cli")},
    )
    self.assertEqual(missing_proc.returncode, 127)
    self.assertIn("missing or not executable", missing_proc.stderr)

    # Remote test timeout kills runaway jj server test with exit code 124.
    test_hang_proc, test_elapsed = run_case(
        "test-hang",
        {
            "AGY_TEST_MODE": "ok",
            "MOCK_JJ_TEST_SLEEP": "60",
            "TEST_TIMEOUT_SECONDS": "1",
        },
    )
    self.assertEqual(test_hang_proc.returncode, 124)
    self.assertLess(test_elapsed, 30.0)

  def test_entrypoint_client_mode_toggle_and_fail_fast(self) -> None:
    entrypoint = DEMO_HARNESS_DIR / "entrypoint.sh"
    bin_dir = self.tmp / "flavor-bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    true_bin = pathlib.Path("/bin/true")
    jj_lite = bin_dir / "jj-lite"
    jj_client = bin_dir / "jj-client"
    shutil.copy2(true_bin, jj_lite)
    shutil.copy2(true_bin, jj_client)
    jj_lite.chmod(0o755)
    jj_client.chmod(0o755)

    def run_ep(
        extra_env: dict[str, str], cmd: list[str]
    ) -> subprocess.CompletedProcess[str]:
      env = os.environ.copy()
      env.pop("JJ_SERVER_CLIENT_MODE", None)
      env.pop("JJ_BIN", None)
      env.update({
          "JJ_SERVER_CLIENT_BIN_DIR": str(bin_dir),
          "WORKSPACE_DIR": str(self.tmp / "ep-ws"),
      })
      env.update(extra_env)
      return subprocess.run(
          [str(entrypoint), *cmd],
          env=env,
          capture_output=True,
          text=True,
          check=False,
      )

    # 1. Default mode selects jj (jj-client), updates symlink, exports JJ_BIN,
    # and logs startup line.
    p_default = run_ep(
        {},
        [
            "bash",
            "-c",
            (
                'printf "%s|%s|%s\\n" "$JJ_SERVER_CLIENT_MODE" "$(readlink -f'
                ' "$JJ_SERVER_CLIENT_BIN_DIR/jj")" "$JJ_BIN"'
            ),
        ],
    )
    self.assertEqual(p_default.returncode, 0, p_default.stderr)
    self.assertEqual(
        p_default.stdout.strip(),
        f"jj|{jj_client.resolve()}|{jj_client}",
    )
    self.assertIn(
        f"entrypoint.sh: client_mode=jj bin={jj_client}", p_default.stderr
    )

    # 2. Opt-in JJ_SERVER_CLIENT_MODE=jj-lite toggles symlink to jj-lite and
    # logs startup.
    p_lite_ep = run_ep(
        {"JJ_SERVER_CLIENT_MODE": "jj-lite"},
        [
            "bash",
            "-c",
            (
                'printf "%s|%s|%s\\n" "$JJ_SERVER_CLIENT_MODE" "$(readlink -f'
                ' "$JJ_SERVER_CLIENT_BIN_DIR/jj")" "$JJ_BIN"'
            ),
        ],
    )
    self.assertEqual(p_lite_ep.returncode, 0, p_lite_ep.stderr)
    self.assertEqual(
        p_lite_ep.stdout.strip(),
        f"jj-lite|{jj_lite.resolve()}|{jj_lite}",
    )
    self.assertIn(
        f"entrypoint.sh: client_mode=jj-lite bin={jj_lite}", p_lite_ep.stderr
    )

    # 3. Read-only bin dir falls back to writable runtime shim on PATH.
    ro_dir = self.tmp / "ro-bin"
    ro_dir.mkdir(parents=True, exist_ok=True)
    ro_lite = ro_dir / "jj-lite"
    ro_client = ro_dir / "jj-client"
    shutil.copy2(true_bin, ro_lite)
    shutil.copy2(true_bin, ro_client)
    ro_lite.chmod(0o755)
    ro_client.chmod(0o755)
    (ro_dir / "jj").symlink_to(ro_client)
    ro_dir.chmod(0o555)
    shim_dir = self.tmp / "runtime-shim"
    try:
      p_ro = run_ep(
          {
              "JJ_SERVER_CLIENT_BIN_DIR": str(ro_dir),
              "JJ_SERVER_CLIENT_MODE": "jj-lite",
              "JJ_SERVER_RUNTIME_BIN_DIR": str(shim_dir),
              "PATH": f"{ro_dir}:{os.environ.get('PATH', '')}",
          },
          [
              "bash",
              "-c",
              (
                  'printf "%s|%s|%s\\n" "$(command -v jj)" "$(readlink -f'
                  ' "$(command -v jj)")" "$JJ_BIN"'
              ),
          ],
      )
      self.assertEqual(p_ro.returncode, 0, p_ro.stderr)
      self.assertEqual(
          p_ro.stdout.strip(),
          f"{shim_dir / 'jj'}|{ro_lite.resolve()}|{ro_lite}",
      )
      self.assertIn(
          f"entrypoint.sh: client_mode=jj-lite bin={ro_lite}", p_ro.stderr
      )
    finally:
      ro_dir.chmod(0o755)

    # 4. Invalid JJ_SERVER_CLIENT_MODE fails exit 2.
    for bad_mode in ("unsupported", "invalid"):
      p_bad = run_ep({"JJ_SERVER_CLIENT_MODE": bad_mode}, ["true"])
      self.assertEqual(p_bad.returncode, 2, f"expected exit 2 for {bad_mode}")
      self.assertIn("expected jj-lite or jj", p_bad.stderr)

    # 5. Missing flavor binary fails fast exit 2.
    lite_only = self.tmp / "lite-only"
    lite_only.mkdir(parents=True, exist_ok=True)
    shutil.copy2(true_bin, lite_only / "jj-lite")
    (lite_only / "jj-lite").chmod(0o755)
    p_missing_client = run_ep(
        {
            "JJ_SERVER_CLIENT_BIN_DIR": str(lite_only),
            "JJ_SERVER_CLIENT_MODE": "jj",
        },
        ["true"],
    )
    self.assertEqual(p_missing_client.returncode, 2)
    self.assertIn("demo-agent-jj", p_missing_client.stderr)

    client_only = self.tmp / "client-only"
    client_only.mkdir(parents=True, exist_ok=True)
    shutil.copy2(true_bin, client_only / "jj-client")
    (client_only / "jj-client").chmod(0o755)
    p_missing_lite = run_ep(
        {
            "JJ_SERVER_CLIENT_BIN_DIR": str(client_only),
            "JJ_SERVER_CLIENT_MODE": "jj-lite",
        },
        ["true"],
    )
    self.assertEqual(p_missing_lite.returncode, 2)
    self.assertIn("demo-agent-jj-lite", p_missing_lite.stderr)

    # 6. Task scripts accept jj + fuse and fail fast with exit 2 without jj-vfs.
    no_vfs_dir = self.tmp / "no-vfs-bin"
    no_vfs_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(true_bin, no_vfs_dir / "jj-client")
    (no_vfs_dir / "jj-client").chmod(0o755)
    task_scripts = ("demo-init", "demo-load", "demo-feature")
    for script_name in task_scripts:
      env = {
          "PATH": f"{no_vfs_dir}:/usr/bin:/bin",
          "JJ_SERVER_CLIENT_BIN_DIR": str(no_vfs_dir),
          "JJ_SERVER_URL": "http://jj-server:50051",
          "JJ_SERVER_PROJECT": "demo-workload",
          "JJ_SERVER_REPO": "demo-workload-a1",
          "JJ_SERVER_CLIENT_MODE": "jj",
          "JJ_SERVER_MOUNT_MODE": "fuse",
          "WORKSPACE_DIR": str(self.tmp / f"ws-novfs-{script_name}"),
          "TASK_ID": "t01",
          "TASK_TITLE": "Test",
          "TASK_PROMPT": "Test",
          "TASK_PATHS": "a.py",
          "TASK_TEST": "//a:test",
      }
      p_missing_vfs = subprocess.run(
          [str(DEMO_HARNESS_DIR / "bin" / script_name)],
          env=env,
          capture_output=True,
          text=True,
          check=False,
      )
      self.assertEqual(
          p_missing_vfs.returncode, 2, f"{script_name}: {p_missing_vfs.stderr}"
      )
      self.assertIn("requires jj-vfs", p_missing_vfs.stderr)

  def test_stage_and_build_flavors(self) -> None:
    stage_script = DEMO_HARNESS_DIR / "stage_and_build.sh"
    true_bin = pathlib.Path("/bin/true")
    bins = {}
    for name in (
        "jj-lite",
        "jj",
        "jj-vfs",
        "jj-sync",
        "demo-meta",
        "demo-agentd",
        "demo-subagent-mcp",
    ):
      dst = self.tmp / name
      shutil.copy2(true_bin, dst)
      dst.chmod(0o755)
      bins[name] = str(dst)

    isolated_env = os.environ.copy()
    for var in (
        "JJ_SERVER_ENV_FILE",
        "IMAGE_REGISTRY",
        "AR_REPO",
        "IMAGE_TAG",
        "GCP_PROJECT_ID",
        "PROJECT_ID",
        "GCP_PROJECT",
        "JJ_SERVER_CLIENT_MODE",
    ):
      isolated_env.pop(var, None)
    empty_xdg = self.tmp / "empty-xdg"
    empty_xdg.mkdir(parents=True, exist_ok=True)
    isolated_env["XDG_CONFIG_HOME"] = str(empty_xdg)
    isolated_env["M3_RESULT_JSON"] = str(self.tmp / "nonexistent-m3.json")
    isolated_env["M3_WORK_DIR"] = str(self.tmp / "nonexistent-m3-work")

    # Default (no --flavor) targets demo-agent-jj with jj-client + jj-vfs.
    p_default = subprocess.run(
        [
            str(stage_script),
            "--jj-lite-bin",
            bins["jj-lite"],
            "--jj-bin",
            bins["jj"],
            "--sync-bin",
            bins["jj-sync"],
            "--vfs-bin",
            bins["jj-vfs"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--dry-run",
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(p_default.returncode, 0, p_default.stderr)
    self.assertIn("DEFAULT_CLIENT_MODE=jj", p_default.stdout)
    self.assertIn("REQUIRE_JJ_CLIENT=1", p_default.stdout)
    self.assertIn("REQUIRE_JJ_VFS=1", p_default.stdout)
    self.assertIn("demo-agent-jj:", p_default.stdout)
    self.assertNotIn("REQUIRE_AGY_BIN", p_default.stdout)

    # Opt-in jj-lite flavor dry-run targets demo-agent-jj-lite without
    # jj-client.
    p_lite = subprocess.run(
        [
            str(stage_script),
            "--flavor",
            "jj-lite",
            "--jj-lite-bin",
            bins["jj-lite"],
            "--sync-bin",
            bins["jj-sync"],
            "--vfs-bin",
            bins["jj-vfs"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--dry-run",
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(p_lite.returncode, 0, p_lite.stderr)
    self.assertIn("DEFAULT_CLIENT_MODE=jj-lite", p_lite.stdout)
    self.assertIn("REQUIRE_JJ_CLIENT=0", p_lite.stdout)
    self.assertIn("REQUIRE_JJ_VFS=1", p_lite.stdout)
    self.assertIn("demo-agent-jj-lite:", p_lite.stdout)

    # Opt-in jj-lite flavor stages jj-lite + jj-vfs and bakes Kaniko
    # defaults into Dockerfile.
    ctx_lite = self.tmp / "ctx-jj-lite"
    p_lite_stage = subprocess.run(
        [
            str(stage_script),
            "--flavor",
            "jj-lite",
            "--jj-lite-bin",
            bins["jj-lite"],
            "--vfs-bin",
            bins["jj-vfs"],
            "--sync-bin",
            bins["jj-sync"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--stage-only",
            str(ctx_lite),
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(p_lite_stage.returncode, 0, p_lite_stage.stderr)
    self.assertTrue((ctx_lite / "staged" / "bin" / "jj-lite").is_file())
    self.assertFalse((ctx_lite / "staged" / "bin" / "jj-client").exists())
    self.assertTrue((ctx_lite / "staged" / "bin" / "jj-vfs").is_file())
    self.assertTrue((ctx_lite / "staged" / "bin" / "demo-meta").is_file())
    self.assertTrue((ctx_lite / "staged" / "bin" / "demo-agentd").is_file())
    self.assertTrue(
        (ctx_lite / "staged" / "bin" / "demo-subagent-mcp").is_file()
    )
    self.assertFalse((ctx_lite / "bin" / "agy").exists())
    self.assertFalse((ctx_lite / "config").exists())
    staged_lite_df = (ctx_lite / "Dockerfile").read_text(encoding="utf-8")
    self.assertIn("ARG DEFAULT_CLIENT_MODE=jj-lite", staged_lite_df)
    self.assertIn("ARG REQUIRE_JJ_CLIENT=0", staged_lite_df)
    self.assertIn("ARG REQUIRE_JJ_VFS=1", staged_lite_df)
    self.assertNotIn("REQUIRE_AGY_BIN", staged_lite_df)

    # --push with placeholder/local registry fails fast before staging.
    for bad_img_args in (
        ["--push"],
        ["--push", "--image", "localhost/jj-server/demo-agent-jj:dev"],
    ):
      p_push_fail = subprocess.run(
          [str(stage_script), *bad_img_args],
          env=isolated_env,
          capture_output=True,
          text=True,
          check=False,
      )
      self.assertEqual(p_push_fail.returncode, 2, p_push_fail.stderr)
      self.assertIn("IMAGE_REGISTRY", p_push_fail.stderr)

    # jj flavor stages jj-lite, jj-client, and jj-vfs with Kaniko defaults.
    ctx_jj = self.tmp / "ctx-jj"
    p_jj = subprocess.run(
        [
            str(stage_script),
            "--flavor",
            "jj",
            "--jj-lite-bin",
            bins["jj-lite"],
            "--jj-client-bin",
            bins["jj"],
            "--vfs-bin",
            bins["jj-vfs"],
            "--sync-bin",
            bins["jj-sync"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--stage-only",
            str(ctx_jj),
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(p_jj.returncode, 0, p_jj.stderr)
    self.assertTrue((ctx_jj / "staged" / "bin" / "jj-lite").is_file())
    self.assertTrue((ctx_jj / "staged" / "bin" / "jj-client").is_file())
    self.assertTrue((ctx_jj / "staged" / "bin" / "jj-vfs").is_file())
    self.assertTrue((ctx_jj / "staged" / "bin" / "demo-meta").is_file())
    self.assertTrue((ctx_jj / "staged" / "bin" / "demo-agentd").is_file())
    self.assertTrue((ctx_jj / "staged" / "bin" / "demo-subagent-mcp").is_file())
    staged_df = (ctx_jj / "Dockerfile").read_text(encoding="utf-8")
    self.assertIn("ARG DEFAULT_CLIENT_MODE=jj", staged_df)
    self.assertIn("ARG REQUIRE_JJ_CLIENT=1", staged_df)
    self.assertIn("ARG REQUIRE_JJ_VFS=1", staged_df)

    # --linux-kbuild enables kbuild without requiring any proprietary CLI.
    p_kbuild = subprocess.run(
        [
            str(stage_script),
            "--linux-kbuild",
            "--jj-lite-bin",
            bins["jj-lite"],
            "--jj-bin",
            bins["jj"],
            "--vfs-bin",
            bins["jj-vfs"],
            "--sync-bin",
            bins["jj-sync"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--dry-run",
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertEqual(p_kbuild.returncode, 0, p_kbuild.stderr)
    self.assertIn("ENABLE_LINUX_KBUILD=1", p_kbuild.stdout)
    self.assertIn("demo-agent-linux:v0.1.0", p_kbuild.stdout)

    # jj client flavor fails fast if jj-vfs binary is omitted.
    p_jj_no_vfs = subprocess.run(
        [
            str(stage_script),
            "--flavor",
            "jj",
            "--jj-lite-bin",
            bins["jj-lite"],
            "--jj-bin",
            bins["jj"],
            "--sync-bin",
            bins["jj-sync"],
            "--demo-meta-bin",
            bins["demo-meta"],
            "--demo-agentd-bin",
            bins["demo-agentd"],
            "--demo-subagent-mcp-bin",
            bins["demo-subagent-mcp"],
            "--stage-only",
            str(self.tmp / "ctx-jj-novfs"),
        ],
        env=isolated_env,
        capture_output=True,
        text=True,
        check=False,
    )
    self.assertNotEqual(p_jj_no_vfs.returncode, 0)
    self.assertIn("jj-vfs", p_jj_no_vfs.stderr)

    # Unsupported flavor names and removed flags fail fast with exit 2.
    for bad_flavor in ("unsupported", "invalid"):
      p_bad_flavor = subprocess.run(
          [str(stage_script), "--flavor", bad_flavor],
          capture_output=True,
          text=True,
          check=False,
      )
      self.assertEqual(p_bad_flavor.returncode, 2)
      self.assertIn("expected jj-lite or jj", p_bad_flavor.stderr)

    for removed_flag in (
        "--fetch-agy",
        "--agy-bin",
        "--agentd-bin",
        "--meta-bin",
        "--subagent-mcp-bin",
    ):
      p_removed = subprocess.run(
          [str(stage_script), removed_flag],
          capture_output=True,
          text=True,
          check=False,
      )
      self.assertEqual(p_removed.returncode, 2)
      self.assertIn("unknown argument", p_removed.stderr)


if __name__ == "__main__":
  unittest.main(verbosity=2)
