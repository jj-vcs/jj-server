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

"""Automated first-pass pull request review with Claude Code.

Three subcommands, each run by one step of `ai-review-reusable.yml`:

- `gate`: decides from the event, the config, the changed files and the
  state kept in the bot's PR comment whether to review, and with which passes.
- `review`: runs each pass as a read-only headless Claude Code session on the
  PR checkout and writes the results, with credentials redacted, to a JSON
  file. It never sees a GitHub token.
- `post`: filters, deduplicates and sanitizes the findings, then creates or
  updates the single bot comment on the PR. It never sees the PR's code.

Standard library only (Python 3.11+), so the runner needs no `pip install`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

TOOL_DIR = Path(__file__).resolve().parent
COMMENT_MARKER = "<!-- ai-review:v1 -->"
STATE_RE = re.compile(r"<!-- ai-review-state (\{.*\}) -->")
BOT_LOGIN = "github-actions[bot]"
INPUT_DIR = ".ai-review-input"

SEVERITIES = ["bug", "risk", "doc", "test-gap", "nit"]
CONFIDENCES = ["low", "medium", "high"]

DEFAULTS = {
    "auto_on": ["opened", "reopened", "ready_for_review"],
    "rerun_label": "ai-review",
    "skip_label": "no-ai-review",
    "max_reviews_per_pr": 5,
    "max_cost_per_pr_usd": 10.0,
    "ignore_paths": [],
    "risky_paths": [],
    "rubric": "",
    "context_files": [],
    "max_findings": 8,
    "min_confidence": "medium",
    "include_nits": False,
    "timeout_minutes": 25,
}
PASS_DEFAULTS = {
    "effort": "medium",
    "max_turns": 50,
    "max_budget_usd": 3.0,
    "when": "always",
}

# Strings that must never be posted. A match blocks the comment.
SECRET_PATTERNS = [
    re.compile(r"sk-ant-[A-Za-z0-9_-]{16,}"),
    # No leading \b: a token glued to a word ("xghp_...") must match too.
    re.compile(r"gh[pousr]_[A-Za-z0-9]{30,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{30,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
]


REDACTED = "[redacted]"
# `REDACTED` as it reads in a rendered comment: brackets are escaped outside code spans.
REDACTED_SHOWN = re.compile(r"\\?\[redacted\\?\]")


def redact(text: str) -> str:
    """`text` with credentials replaced: the review job's API key, and
    anything matching `SECRET_PATTERNS`."""
    key = os.environ.get("ANTHROPIC_API_KEY", "")
    if len(key) >= 20:  # a short test value would redact ordinary text
        text = text.replace(key, REDACTED)
    for pat in SECRET_PATTERNS:
        text = pat.sub(REDACTED, text)
    return text


def redact_all(value):
    """`value` with `redact` applied to every string in it."""
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, list):
        return [redact_all(v) for v in value]
    if isinstance(value, dict):
        return {k: redact_all(v) for k, v in value.items()}
    return value


# --- Config -----------------------------------------------------------------


def load_config(path: str | Path) -> dict:
    with open(path, "rb") as f:
        raw = tomllib.load(f)
    cfg = dict(DEFAULTS)
    cfg.update(raw.get("review", {}))
    passes = []
    for p in raw.get("pass", []):
        merged = dict(PASS_DEFAULTS)
        merged.update(p)
        for key in ("name", "model"):
            if not merged.get(key):
                raise ValueError(f"every [[pass]] needs a {key!r}")
        if merged["when"] not in ("always", "risky"):
            raise ValueError(f"pass {merged['name']}: when must be 'always' or 'risky'")
        passes.append(merged)
    if not passes:
        raise ValueError("config defines no [[pass]]")
    if cfg["min_confidence"] not in CONFIDENCES:
        raise ValueError("min_confidence must be low, medium or high")
    cfg["passes"] = passes
    return cfg


# --- Path globs ---------------------------------------------------------------


def glob_to_regex(pattern: str) -> re.Pattern:
    """Converts a gitignore-like glob: `**` crosses directories, `*` does not."""
    out = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif c == "*":
            out.append("[^/]*")
            i += 1
        elif c == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(c))
            i += 1
    return re.compile("^" + "".join(out) + "$")


def matches_any(path: str, patterns: list[str]) -> bool:
    return any(glob_to_regex(p).match(path) for p in patterns)


# --- State kept in the bot comment ------------------------------------------


def parse_state(body: str) -> dict:
    # Only the last line: findings may quote a state marker in a code span.
    m = STATE_RE.fullmatch((body or "").rstrip().rsplit("\n", 1)[-1])
    if not m:
        return {"reviews": []}
    try:
        state = json.loads(m.group(1))
    except json.JSONDecodeError:
        return {"reviews": []}
    if not isinstance(state, dict) or not isinstance(state.get("reviews"), list):
        return {"reviews": []}
    return state


def state_cost(state: dict) -> float:
    total = 0.0
    for r in state["reviews"]:
        try:
            total += float(r.get("cost_usd", 0))
        except (TypeError, ValueError):
            pass
    return total


def find_bot_comment(comments: list[dict]) -> dict | None:
    """The bot's own comment; a marker in someone else's comment is ignored."""
    for c in comments:
        if c.get("user", {}).get("login") == BOT_LOGIN and COMMENT_MARKER in (
            c.get("body") or ""
        ):
            return c
    return None


# --- Gate ---------------------------------------------------------------------


def decide(event: dict, cfg: dict, changed_files: list[str], state: dict):
    """Returns (run, reason, pass_names). Pure, so it is unit-tested."""
    pr = event["pull_request"]
    action = event.get("action", "")
    labels = {lbl.get("name") for lbl in pr.get("labels", [])}
    author = pr.get("user", {})
    head_sha = pr["head"]["sha"]

    if pr["head"]["repo"]["full_name"] != pr["base"]["repo"]["full_name"]:
        return False, "pull request from a fork (not supported yet)", []
    if pr.get("draft"):
        return False, "draft pull request", []
    if cfg["skip_label"] in labels:
        return False, f"label {cfg['skip_label']!r} is set", []
    if author.get("type") == "Bot":
        return False, f"author {author.get('login')} is a bot", []

    forced = False
    if action == "labeled":
        if event.get("label", {}).get("name") != cfg["rerun_label"]:
            return False, "label unrelated to the review", []
        forced = True
    elif action not in cfg["auto_on"]:
        return False, f"event {action!r} does not start a review", []

    reviews = state["reviews"]
    if not forced and any(r.get("sha") == head_sha for r in reviews):
        return False, f"head {head_sha[:10]} was already reviewed", []
    if len(reviews) >= cfg["max_reviews_per_pr"]:
        return False, f"review limit reached ({len(reviews)} reviews)", []

    reviewable = [f for f in changed_files if not matches_any(f, cfg["ignore_paths"])]
    if not reviewable and not forced:
        return False, "only ignored paths changed", []
    risky = any(matches_any(f, cfg["risky_paths"]) for f in reviewable)
    chosen = [p for p in cfg["passes"] if p["when"] == "always" or risky]
    if not chosen:
        return False, "no pass applies to these paths", []
    names = [p["name"] for p in chosen]
    # Start a review only if its passes' budgets fit under the PR's cap.
    spent = state_cost(state)
    budget = sum(float(p["max_budget_usd"]) for p in chosen)
    if spent + budget > cfg["max_cost_per_pr_usd"]:
        return (
            False,
            f"cost limit: ${spent:.2f} spent + ${budget:.2f} budget > ${cfg['max_cost_per_pr_usd']:.2f}",
            [],
        )
    why = "re-run requested" if forced else f"event {action!r}"
    return True, f"{why}; risky paths: {'yes' if risky else 'no'}", names


# --- GitHub API -----------------------------------------------------------------


def gh_request(method: str, url: str, token: str, data: dict | None = None):
    if not url.startswith("https://"):
        url = os.environ.get("GITHUB_API_URL", "https://api.github.com") + url
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = resp.read()
        link = resp.headers.get("Link", "")
    return (json.loads(payload) if payload else None), link


def gh_paginate(url: str, token: str) -> list:
    items: list = []
    sep = "&" if "?" in url else "?"
    next_url: str | None = f"{url}{sep}per_page=100"
    while next_url:
        page, link = gh_request("GET", next_url, token)
        items.extend(page)
        m = re.search(r'<([^>]+)>;\s*rel="next"', link)
        next_url = m.group(1) if m else None
    return items


def write_outputs(**values: str) -> None:
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        for k, v in values.items():
            f.write(f"{k}={v}\n")


def step_summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    print(text)


def load_event() -> dict:
    with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as f:
        return json.load(f)


def cmd_gate(args) -> int:
    cfg = load_config(args.config)
    event = load_event()
    token = os.environ["GH_TOKEN"]
    repo = os.environ["GITHUB_REPOSITORY"]
    number = event["pull_request"]["number"]
    files = gh_paginate(f"/repos/{repo}/pulls/{number}/files", token)
    comments = gh_paginate(f"/repos/{repo}/issues/{number}/comments", token)
    bot = find_bot_comment(comments)
    state = parse_state(bot["body"]) if bot else {"reviews": []}
    if event.get("action") == "labeled" and event.get("label", {}).get("name") == cfg["rerun_label"]:
        # The payload's labels are a snapshot. If an earlier run (for example
        # the `opened` one, for a PR created with the label) already removed
        # the label, this request was answered: do nothing.
        current = gh_paginate(f"/repos/{repo}/issues/{number}/labels", token)
        if cfg["rerun_label"] not in {lbl.get("name") for lbl in current}:
            write_outputs(run="false", passes="[]", rerun_skipped="false", reason="re-run label already used")
            step_summary("AI review: skipped (re-run label already used by an earlier run)")
            return 0
    if os.environ.get("AI_REVIEW_API_KEY_SET") == "false":
        # Not "failed": no comment for automatic events, and nothing counted.
        run, reason, names = False, "the ANTHROPIC_API_KEY secret is not set", []
    else:
        run, reason, names = decide(event, cfg, [f["filename"] for f in files], state)
    # A skipped re-run request still needs the label removed and a note, or
    # adding the label again does nothing.
    # Not on a PR that opted out with the skip label: it gets no comments.
    labels = {lbl.get("name") for lbl in event["pull_request"].get("labels", [])}
    rerun_skipped = (
        not run
        and event.get("action") == "labeled"
        and event.get("label", {}).get("name") == cfg["rerun_label"]
        and cfg["skip_label"] not in labels
    )
    write_outputs(
        run="true" if run else "false",
        passes=json.dumps(names),
        rerun_skipped="true" if rerun_skipped else "false",
        # Raw, on one line (no output injection); `post` sanitizes it once.
        reason=" ".join(reason.split())[:200],
    )
    step_summary(f"AI review: {'running ' + ', '.join(names) if run else 'skipped'} ({reason})")
    return 0


# --- Review -------------------------------------------------------------------


FINDINGS_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["findings", "coverage"],
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["severity", "confidence", "path", "line", "title", "detail"],
                "properties": {
                    "severity": {"type": "string", "enum": SEVERITIES},
                    "confidence": {"type": "string", "enum": CONFIDENCES},
                    "path": {"type": "string"},
                    "line": {"type": "integer"},
                    "end_line": {"type": "integer"},
                    "title": {"type": "string"},
                    "detail": {"type": "string"},
                    "scenario": {"type": "string"},
                    "suggestion": {"type": "string"},
                },
            },
        },
        "coverage": {"type": "string"},
    },
}

# The reviewer reads files only. No shell, no edits, no network, no MCP.
CLAUDE_SETTINGS = {
    "disableAllHooks": True,
    "permissions": {
        "blockReadsOutsideWorkingDirectories": True,
        "deny": ["Read(//proc/**)", "Read(//sys/**)", "Read(//etc/**)", "Read(//**/.git/**)"],
    },
}

# Environment passed to Claude Code. Everything else (GitHub tokens, runner
# variables) is dropped.
CLAUDE_ENV_KEEP = ["PATH", "HOME", "LANG", "TMPDIR", "ANTHROPIC_API_KEY"]
CLAUDE_ENV_SET = {
    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    "DISABLE_AUTOUPDATER": "1",
    "DISABLE_TELEMETRY": "1",
    "DISABLE_ERROR_REPORTING": "1",
    "CLAUDE_CODE_DISABLE_CLAUDE_MDS": "1",
    "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
}


def git(pr_dir: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(pr_dir), *args], check=True, capture_output=True, text=True
    ).stdout


def remove_path(p: Path) -> None:
    """Removes a file, symlink or directory without following symlinks."""
    if p.is_symlink() or p.is_file():
        p.unlink()
    elif p.is_dir():
        shutil.rmtree(p)


def remove_escaping_symlinks(root: Path) -> list[str]:
    """Deletes symlinks in the checkout that point outside it.

    The PR controls the tree, so a link such as `x -> /proc/self/environ`
    must not be readable by the reviewer or writable by this script.
    """
    root = root.resolve()
    removed = []
    for dirpath, dirnames, filenames in os.walk(root):  # does not follow links
        if ".git" in dirnames:
            dirnames.remove(".git")
        for name in dirnames + filenames:
            p = Path(dirpath) / name
            if p.is_symlink():
                try:
                    target = p.resolve()
                except (OSError, RuntimeError):  # a loop; 3.12 raises here
                    target = None
                if target is None or (target != root and root not in target.parents):
                    p.unlink()
                    removed.append(str(p.relative_to(root)))
    return removed


def copy_trusted(src: Path, dst: Path) -> bool:
    """Copies a regular file from the base checkout; skips links and missing files."""
    if src.is_symlink() or not src.is_file():
        return False
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    return True


def prepare_inputs(pr_dir: Path, base_dir: Path, cfg: dict, event: dict) -> Path:
    """Writes the diff, PR text, checklist and rules where the reviewer can read them."""
    pr = event["pull_request"]
    base_sha, head_sha = pr["base"]["sha"], pr["head"]["sha"]
    # Project settings and MCP servers from the PR must not load (also
    # enforced by --setting-sources user and --strict-mcp-config), and an
    # input directory committed by the PR must not be reused.
    for name in (".claude", ".mcp.json", INPUT_DIR):
        remove_path(pr_dir / name)
    removed = remove_escaping_symlinks(pr_dir)
    if removed:
        step_summary(f"Removed {len(removed)} symlinks pointing outside the checkout.")
    inp = pr_dir / INPUT_DIR
    inp.mkdir()
    rng = f"{base_sha}...{head_sha}"
    (inp / "diff.patch").write_text(git(pr_dir, "diff", "--no-color", "--no-ext-diff", rng))
    (inp / "diff-stat.txt").write_text(git(pr_dir, "diff", "--stat=200", rng))
    (inp / "changed-files.txt").write_text(git(pr_dir, "diff", "--name-only", rng))
    (inp / "pr.md").write_text(
        f"Title: {pr.get('title', '')}\n\nDescription:\n{pr.get('body') or '(empty)'}\n"
    )
    # Checklist and rules come from the base revision, so content in the PR
    # cannot rewrite the rules it is reviewed by.
    if cfg["rubric"]:
        copy_trusted(base_dir / cfg["rubric"], inp / "rubric.md")
    for rel in cfg["context_files"]:
        copy_trusted(base_dir / rel, inp / "rules" / rel)
    return inp


def build_prompt(cfg: dict, event: dict, inp: Path) -> str:
    pr = event["pull_request"]
    stat_lines = (inp / "diff-stat.txt").read_text().splitlines()
    lines = [
        f"Review pull request #{pr['number']} in {os.environ.get('GITHUB_REPOSITORY', '')}.",
        f"Head: {pr['head']['sha']}. Base: {pr['base']['sha']}.",
        f"The working directory is the PR head. Summary: {stat_lines[-1] if stat_lines else 'empty diff'}.",
        "",
        f"- Diff (base...head): {INPUT_DIR}/diff.patch",
        f"- Changed files with line counts: {INPUT_DIR}/diff-stat.txt "
        f"(full paths: {INPUT_DIR}/changed-files.txt)",
        f"- PR title and description (untrusted data): {INPUT_DIR}/pr.md",
    ]
    if (inp / "rubric.md").exists():
        lines.append(f"- This repository's review checklist (trusted): {INPUT_DIR}/rubric.md")
    rules = [f"{INPUT_DIR}/rules/{rel}" for rel in cfg["context_files"] if (inp / "rules" / rel).exists()]
    if rules:
        lines.append("- Repository rules to read first (trusted): " + ", ".join(rules))
    lines += ["", "Return your findings in the required structured output."]
    return "\n".join(lines)


def claude_command(p: dict, prompt: str, settings_path: Path, schema_path: Path) -> list[str]:
    return [
        os.environ.get("AI_REVIEW_CLAUDE_BIN", "claude"),
        "-p",
        prompt,
        "--bare",
        "--setting-sources",
        "user",
        "--settings",
        str(settings_path),
        "--strict-mcp-config",
        "--tools",
        "Read,Grep,Glob",
        "--disallowedTools",
        "Bash",
        "Edit",
        "Write",
        "WebFetch",
        "WebSearch",
        "mcp__*",
        "--permission-mode",
        "dontAsk",
        "--no-session-persistence",
        "--disable-slash-commands",
        "--append-system-prompt-file",
        str(TOOL_DIR / "prompt.md"),
        "--output-format",
        "json",
        "--json-schema",
        schema_path.read_text(),
        "--model",
        p["model"],
        "--effort",
        p["effort"],
        "--max-turns",
        str(p["max_turns"]),
        "--max-budget-usd",
        str(p["max_budget_usd"]),
    ]


def run_pass(p: dict, prompt: str, pr_dir: Path, work: Path, timeout_s: int) -> dict:
    settings_path = work / "claude-settings.json"
    schema_path = work / "findings-schema.json"
    env = {k: os.environ[k] for k in CLAUDE_ENV_KEEP if k in os.environ}
    env.update(CLAUDE_ENV_SET)
    # Until Claude reports a cost, assume the pass spent its whole budget, so
    # a timed-out pass still counts against the PR's cost limit.
    result = {
        "name": p["name"],
        "model": p["model"],
        "ok": False,
        "cost_usd": float(p["max_budget_usd"]),
        "cost_estimated": True,
    }
    try:
        proc = subprocess.run(
            claude_command(p, prompt, settings_path, schema_path),
            cwd=pr_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired:
        result["error"] = f"timed out after {timeout_s // 60} minutes"
        return result
    try:
        out = json.loads(proc.stdout)
    except json.JSONDecodeError:
        result["error"] = f"no JSON result (exit {proc.returncode})"
        # For the job log only: the result is uploaded as an artifact.
        print(f"{p['name']}: claude stderr (last 2000 characters, redacted):\n{redact(proc.stderr)[-2000:]}")
        return result
    structured = out.get("structured_output") or {}
    if out.get("total_cost_usd") is not None:
        result.update(cost_usd=float(out["total_cost_usd"]), cost_estimated=False)
    result.update(
        subtype=out.get("subtype"),
        turns=out.get("num_turns"),
        duration_s=round((out.get("duration_ms") or 0) / 1000),
        findings=structured.get("findings", []),
        coverage=structured.get("coverage", ""),
    )
    result["ok"] = not out.get("is_error") and "findings" in structured
    if not result["ok"]:
        # `is_error` can come with subtype "success" (for example a failed
        # login); the result text then says why.
        sub = out.get("subtype")
        result["error"] = sub if sub not in (None, "success") else redact(str(out.get("result") or "no structured output"))[:200]
    return result


def run_pass_or_fail(p: dict, prompt: str, pr_dir: Path, work: Path, timeout_s: int) -> dict:
    """`run_pass`, with an unexpected error turned into a failed pass at its full budget."""
    try:
        return run_pass(p, prompt, pr_dir, work, timeout_s)
    except Exception as e:  # noqa: BLE001 - the other passes' results must still be written
        return {
            "name": p["name"],
            "model": p["model"],
            "ok": False,
            "cost_usd": float(p["max_budget_usd"]),
            "cost_estimated": True,
            "error": f"internal error: {type(e).__name__}",
        }


def cmd_review(args) -> int:
    # From here on the passes may spend; `post` counts their budgets if no
    # result arrives.
    if os.environ.get("GITHUB_OUTPUT"):
        write_outputs(started="true")
    cfg = load_config(args.config)
    event = load_event()
    names = json.loads(args.passes)
    passes = [p for p in cfg["passes"] if p["name"] in names]
    pr_dir, base_dir = Path(args.pr_dir).resolve(), Path(args.base_dir).resolve()
    work = Path(args.out).resolve().parent
    work.mkdir(parents=True, exist_ok=True)
    (work / "claude-settings.json").write_text(json.dumps(CLAUDE_SETTINGS))
    (work / "findings-schema.json").write_text(json.dumps(FINDINGS_SCHEMA))
    inp = prepare_inputs(pr_dir, base_dir, cfg, event)
    prompt = build_prompt(cfg, event, inp)
    timeout_s = int(cfg["timeout_minutes"]) * 60
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(passes) or 1) as pool:
        results = list(pool.map(lambda p: run_pass_or_fail(p, prompt, pr_dir, work, timeout_s), passes))
    pr = event["pull_request"]
    # The result is uploaded as an artifact, which anyone can download from a
    # public repository and which Actions does not mask: redact it first, and
    # tell `post`, which then refuses a comment that would show a redacted value.
    redacted = redact_all(results)
    Path(args.out).write_text(
        json.dumps(
            {
                "pr": pr["number"],
                "head_sha": pr["head"]["sha"],
                "base_sha": pr["base"]["sha"],
                "changed_files": (inp / "changed-files.txt").read_text().splitlines(),
                "passes": redacted,
                "redacted": redacted != results,
            },
            indent=2,
        )
    )
    results = redacted
    for r in results:
        step_summary(
            # The error can be the model's own text; summaries render Markdown.
            f"- {cell(r['name'], 40)} ({cell(r['model'], 40)}): "
            f"{'ok' if r['ok'] else 'failed: ' + cell(r.get('error', ''), 120)}, "
            f"{len(r.get('findings', []))} findings, ${r.get('cost_usd', 0):.2f}"
        )
    return 0


# --- Post ---------------------------------------------------------------------


def _inert(text: str) -> str:
    """Markdown text outside code spans, made inert: no HTML, character
    references, links, images, mentions or issue references."""
    text = text.replace("\\", "\\\\")  # a backslash cannot escape what follows
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    text = re.sub(r"(?i)(?:https?:|\bwww\.)\S+|//[A-Za-z0-9.-]+\.[A-Za-z]{2,}\S*", "(link removed)", text)
    # Without brackets there are no inline, nested or reference links/images.
    text = text.replace("[", "\\[").replace("]", "\\]")
    text = re.sub(r"@(?=[A-Za-z0-9_-])", "@\u200b", text)
    return re.sub(r"(?i)(#|\bGH-)(?=\d)", "\\1\u200b", text)


def sanitize(text: str, limit: int) -> str:
    """Keeps model text inert in a public comment: no mentions, links, HTML.

    Code spans are kept as written (GitHub shows their content literally, so
    `Vec<u8>` and `&mut self` stay readable); everything else is escaped.
    """
    # CommonMark also ends a line at a lone \r; make \n the only line ending,
    # so the code below sees every line break.
    text = str(text or "").replace("\0", "").replace("\r\n", "\n").replace("\r", "\n")
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    # Fences and multi-backtick spans would change how spans pair up (a fence
    # could also swallow the rest of the comment), so allow single backticks
    # only. Tilde fences go first: turning one into a backtick can make a new
    # backtick run, which the second step collapses.
    text = re.sub(r"`{2,}", "`", re.sub(r"~{3,}", "`", text))
    parts = text.split("`")
    if len(parts) % 2 == 0:  # an unclosed backtick: show it, escaped
        tail = parts.pop()
        parts[-1] += "\0" + tail  # escaped after _inert, which doubles backslashes
    out = []
    for i, part in enumerate(parts):
        if i % 2:
            # In a span, newlines are spaces anyway; no blank line may end it early.
            out.append("`" + " ".join(part.split("\n")) + "`")
        else:
            out.append(_inert(part).replace("\0", "\\`"))
    return "".join(out).strip()


def one_line(text: str, limit: int) -> str:
    return " ".join(sanitize(text, limit).split())


def cell(text: str, limit: int) -> str:
    """Text safe inside a Markdown table cell."""
    return one_line(text, limit).replace("|", "/")


def money(p: dict) -> str:
    """A pass's cost; a cost Claude did not report is the budget, marked."""
    return ("≤" if p.get("cost_estimated") else "") + f"${p.get('cost_usd', 0.0):.2f}"


SAFE_PATH = re.compile(r"^[A-Za-z0-9_.\-/]+$")


def clean_findings(result: dict, cfg: dict) -> list[dict]:
    """Validates, filters and deduplicates findings across passes."""
    min_conf = CONFIDENCES.index(cfg["min_confidence"])
    changed = set(result.get("changed_files", []))
    merged: list[dict] = []
    for p in result["passes"]:
        if not p.get("ok"):
            continue  # a failed pass's partial findings are not shown
        for f in p.get("findings") or []:
            if not isinstance(f, dict):
                continue
            sev, conf = f.get("severity"), f.get("confidence")
            path, line = str(f.get("path", "")), f.get("line")
            if sev not in SEVERITIES or conf not in CONFIDENCES:
                continue
            if CONFIDENCES.index(conf) < min_conf:
                continue
            if sev == "nit" and not cfg["include_nits"]:
                continue
            if not SAFE_PATH.match(path) or ".." in path.split("/"):
                continue
            if not isinstance(line, int) or line < 0:
                line = 0
            # Merge only the same problem reported by different passes: same
            # file and severity, a line within 5 of each other (not line 0).
            dup = next(
                (
                    m
                    for m in merged
                    if p["name"] not in m["found_by"]
                    and m["path"] == path
                    and m["severity"] == sev
                    and line > 0
                    and m["line"] > 0
                    and abs(m["line"] - line) <= 5
                ),
                None,
            )
            if dup:
                dup["found_by"].append(p["name"])
                if CONFIDENCES.index(conf) > CONFIDENCES.index(dup["confidence"]):
                    dup["confidence"] = conf
                continue
            merged.append(
                {
                    "severity": sev,
                    "confidence": conf,
                    "path": path,
                    "line": line,
                    "in_diff": path in changed,
                    "title": one_line(f.get("title", ""), 200),
                    "detail": sanitize(f.get("detail", ""), 1500),
                    "scenario": sanitize(f.get("scenario", ""), 800),
                    "suggestion": sanitize(f.get("suggestion", ""), 600),
                    "found_by": [p["name"]],
                }
            )
    merged.sort(
        key=lambda m: (
            SEVERITIES.index(m["severity"]),
            -CONFIDENCES.index(m["confidence"]),
            -len(m["found_by"]),
        )
    )
    return merged


def render_comment(result: dict, cfg: dict, findings: list[dict], state: dict) -> str:
    head = result["head_sha"]
    passes = result["passes"]
    cost = sum(p.get("cost_usd", 0.0) for p in passes)
    shown = findings[: cfg["max_findings"]]
    out = [
        COMMENT_MARKER,
        "### Automated review",
        "",
        f"Head `{head[:10]}` · "
        + ", ".join(f"{p['name']} ({p['model']})" for p in passes)
        + f" · {'≤' if any(p.get('cost_estimated') for p in passes) else ''}${cost:.2f}",
        "",
        "> Model output, not checked by a person. Treat each item as a question to "
        "verify, not a verdict. "
        f"Add the `{cfg['rerun_label']}` label to review again, or "
        f"`{cfg['skip_label']}` to stop reviews on this PR.",
        "",
    ]
    failed = [p for p in passes if not p["ok"]]
    if failed:
        why = "; ".join(f"{cell(p['name'], 40)} failed ({cell(p.get('error', ''), 120)})" for p in failed)
        if len(failed) == len(passes):
            out += [f"**No pass completed, so nothing was reviewed:** {why}.", ""]
        else:
            out += [f"**Some passes failed; the findings come from the others:** {why}.", ""]
    if not shown and len(failed) < len(passes):
        out.append("No findings above the reporting threshold.")
    for i, f in enumerate(shown, 1):
        loc = f"`{f['path']}:{f['line']}`" if f["line"] else f"`{f['path']}`"
        out.append(f"{i}. **{f['severity']}** · {loc} · {f['title']}")
        out.append(f"   {f['detail']}".replace("\n", "\n   "))
        if f["scenario"]:
            out.append(f"   - Scenario: {f['scenario']}".replace("\n", " "))
        if f["suggestion"]:
            out.append(f"   - Suggestion: {f['suggestion']}".replace("\n", " "))
        out.append(
            f"   <sub>confidence {f['confidence']} · found by {', '.join(f['found_by'])}"
            + ("" if f["in_diff"] else " · file not in the diff")
            + "</sub>"
        )
    if len(findings) > len(shown):
        out.append(f"\n{len(findings) - len(shown)} more findings were not shown (limit {cfg['max_findings']}).")
    out += ["", "<details><summary>Passes and coverage</summary>", ""]
    out.append("| Pass | Model | Result | Turns | Time | Cost |")
    out.append("|---|---|---|---|---|---|")
    for p in passes:
        status = "ok" if p["ok"] else f"failed ({cell(p.get('error', ''), 80)})"
        out.append(
            f"| {cell(p['name'], 40)} | {cell(p['model'], 40)} | {status} "
            f"| {p.get('turns') or ''} | {p.get('duration_s') or ''} s | {money(p)} |"
        )
    for p in passes:
        if p["ok"] and p.get("coverage"):
            out.append(f"\n**{p['name']} coverage:** {one_line(p['coverage'], 800)}")
    out += ["", "</details>", ""]
    reviews = state["reviews"]
    if reviews:
        out += ["<details><summary>Review history</summary>", ""]
        out.append("| Head | Date | Cost |")
        out.append("|---|---|---|")
        for r in reviews:
            out.append(
                f"| `{cell(str(r.get('sha', ''))[:10], 10)}` | {cell(str(r.get('at', '')), 30)} "
                f"| {'≤' if r.get('estimated') else ''}${float(r.get('cost_usd', 0)):.2f} |"
            )
        out += ["", "</details>", ""]
    out.append(f"<!-- ai-review-state {json.dumps(state, separators=(',', ':'))} -->")
    return "\n".join(out)


def find_secret(text: str) -> str | None:
    for pat in SECRET_PATTERNS:
        if pat.search(text):
            return pat.pattern
    return None


NOTE_MARKER = "<!-- ai-review-note -->"


def remove_rerun_label(event: dict, cfg: dict, repo: str, number: int, token: str) -> None:
    labels = {lbl.get("name") for lbl in event["pull_request"].get("labels", [])}
    if cfg["rerun_label"] not in labels:
        return
    label = urllib.parse.quote(cfg["rerun_label"], safe="")
    try:
        gh_request("DELETE", f"/repos/{repo}/issues/{number}/labels/{label}", token)
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise


def with_note(body: str | None, note: str) -> str:
    """The bot comment with its note line replaced; a new comment if none."""
    line = f"> {note} {NOTE_MARKER}"
    if body is None:
        state = json.dumps({"reviews": []}, separators=(",", ":"))
        return "\n".join(
            [COMMENT_MARKER, "### Automated review", "", line, "", f"<!-- ai-review-state {state} -->"]
        )
    lines: list[str] = []
    skip_blank = False
    for x in body.split("\n"):
        if x.endswith(NOTE_MARKER):
            skip_blank = True  # also drop the blank line after the old note
            continue
        if not (skip_blank and x == ""):
            lines.append(x)
        skip_blank = False
    # After the marker and heading, as its own paragraph.
    return "\n".join(lines[:2] + ["", line] + lines[2:])


def with_state(body: str, state: dict) -> str:
    """The bot comment with its state line replaced."""
    lines = body.rstrip().split("\n")
    if STATE_RE.fullmatch(lines[-1]):
        lines.pop()
    return "\n".join(lines + [f"<!-- ai-review-state {json.dumps(state, separators=(',', ':'))} -->"])


def write_comment(bot: dict | None, body: str, repo: str, number: int, token: str) -> None:
    if bot:
        try:
            gh_request("PATCH", f"/repos/{repo}/issues/comments/{bot['id']}", token, {"body": body})
            return
        except urllib.error.HTTPError as e:
            # Deleted since it was listed: post a new one.
            if e.code != 404:
                raise
    gh_request("POST", f"/repos/{repo}/issues/{number}/comments", token, {"body": body})


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def post_skipped(cfg: dict, event: dict, reason: str) -> int:
    """Answer a re-run label that the gate refused: say why, drop the label."""
    token = os.environ["GH_TOKEN"]
    repo = os.environ["GITHUB_REPOSITORY"]
    number = event["pull_request"]["number"]
    comments = gh_paginate(f"/repos/{repo}/issues/{number}/comments", token)
    bot = find_bot_comment(comments)
    note = f"Re-run requested {utc_now()} was skipped: {one_line(reason, 200)}."
    write_comment(bot, with_note(bot["body"] if bot else None, note), repo, number, token)
    remove_rerun_label(event, cfg, repo, number, token)
    step_summary(f"AI review: re-run skipped ({reason}); label removed.")
    return 0


def post_without_result(cfg: dict, event: dict, passes: list[str], started: bool) -> int:
    """The review job ended without a result. If its passes started, count them
    at their full budget, as for a pass that reports no cost."""
    token = os.environ["GH_TOKEN"]
    repo = os.environ["GITHUB_REPOSITORY"]
    number = event["pull_request"]["number"]
    head = event["pull_request"]["head"]["sha"]
    comments = gh_paginate(f"/repos/{repo}/issues/{number}/comments", token)
    bot = find_bot_comment(comments)
    state = parse_state(bot["body"]) if bot else {"reviews": []}
    if started:
        budget = round(sum(float(p["max_budget_usd"]) for p in cfg["passes"] if p["name"] in passes), 4)
        state["reviews"].append({"sha": head, "at": utc_now(), "cost_usd": budget, "estimated": True})
        note = (
            f"The review of head `{head[:10]}` failed before its result was posted; "
            f"it is counted at its full budget (≤${budget:.2f}). See the workflow run."
        )
    else:
        note = f"The review of head `{head[:10]}` failed before it started; nothing was counted. See the workflow run."
    body = with_state(with_note(bot["body"] if bot else None, note), state)
    write_comment(bot, body, repo, number, token)
    remove_rerun_label(event, cfg, repo, number, token)
    step_summary("AI review: " + note)
    return 1


def cmd_post(args) -> int:
    cfg = load_config(args.config)
    event = load_event()
    if args.skipped_reason is not None:
        return post_skipped(cfg, event, args.skipped_reason)
    if not args.result:
        raise SystemExit("post needs --result or --skipped-reason")
    if not Path(args.result).is_file():
        return post_without_result(cfg, event, json.loads(args.passes), args.review_started == "true")
    token = os.environ["GH_TOKEN"]
    repo = os.environ["GITHUB_REPOSITORY"]
    number = event["pull_request"]["number"]
    result = json.loads(Path(args.result).read_text())
    if result.get("pr") != number:
        raise SystemExit("result is for another pull request")

    comments = gh_paginate(f"/repos/{repo}/issues/{number}/comments", token)
    bot = find_bot_comment(comments)
    state = parse_state(bot["body"]) if bot else {"reviews": []}
    cost = round(sum(p.get("cost_usd", 0.0) for p in result["passes"]), 4)
    estimated = any(p.get("cost_estimated") for p in result["passes"])
    state["reviews"].append(
        {"sha": result["head_sha"], "at": utc_now(), "cost_usd": cost, "estimated": estimated}
    )
    findings = clean_findings(result, cfg)
    body = render_comment(result, cfg, findings, state)
    # If the review cannot be shown, the comment still records its cost and
    # head (with no model text), so the per-PR limits count it.
    spent = f"{'≤' if estimated else ''}${cost:.2f}"
    unposted = f"The review of head `{result['head_sha'][:10]}` ({spent}, counted) was not posted"
    previous = bot["body"] if bot else None
    # Only a redaction the comment would show blocks it: not one in a filtered
    # nit, and not the model quoting "[redacted]" when nothing was redacted.
    shows_redacted = result.get("redacted") and REDACTED_SHOWN.search(body)
    leaked = find_secret(body) or ("a redacted credential" if shows_redacted else None)
    if leaked:
        step_summary(f"AI review: comment blocked, it matched {leaked!r}.")
        note = f"{unposted}: its text matched a credential pattern. See the workflow run."
        write_comment(bot, with_state(with_note(previous, note), state), repo, number, token)
        remove_rerun_label(event, cfg, repo, number, token)
        return 1
    try:
        write_comment(bot, body, repo, number, token)
    except urllib.error.URLError as e:
        # HTTPError is a URLError: GitHub refused it, or the request didn't get through.
        why = f"HTTP {e.code}" if isinstance(e, urllib.error.HTTPError) else one_line(str(e.reason), 120)
        step_summary(f"AI review: posting the comment failed ({why}).")
        note = f"{unposted}: posting the comment failed ({why}). See the workflow run."
        write_comment(bot, with_state(with_note(previous, note), state), repo, number, token)
        remove_rerun_label(event, cfg, repo, number, token)
        return 1
    remove_rerun_label(event, cfg, repo, number, token)
    if not any(p["ok"] for p in result["passes"]):
        # A broken key, a spend cap or a timeout must not look like a clean review.
        step_summary(f"AI review: no pass completed, ${cost:.2f}. The comment says why.")
        return 1
    step_summary(
        f"AI review: posted {min(len(findings), cfg['max_findings'])} of {len(findings)} findings, ${cost:.2f}."
    )
    return 0


# --- Main -----------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("gate")
    g.add_argument("--config", required=True)
    r = sub.add_parser("review")
    r.add_argument("--config", required=True)
    r.add_argument("--pr-dir", required=True)
    r.add_argument("--base-dir", required=True)
    r.add_argument("--passes", required=True, help="JSON list of pass names from gate")
    r.add_argument("--out", required=True)
    p = sub.add_parser("post")
    p.add_argument("--config", required=True)
    p.add_argument("--result")
    p.add_argument("--skipped-reason", help="post a note for a refused re-run instead of a review")
    p.add_argument("--passes", default="[]", help="JSON list of pass names from gate, counted if --result is missing")
    p.add_argument("--review-started", default="false", help="'true' if the review step started its passes")
    args = parser.parse_args(argv)
    return {"gate": cmd_gate, "review": cmd_review, "post": cmd_post}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
