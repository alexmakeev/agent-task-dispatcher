"""Read-only depth-1 consultants on cross-family models (Stage 3).

Provides:
- Model family validation (no self-consultation across same family)
- Technical depth >= 1 enforcement (consult_depth_exceeded + no broker/MCP)
- Quotas & limits (max_consults_per_task, max_concurrent_consults, timeout, context size)
- Strictly read-only ephemeral launch profiles for claude, astra, neon
- Host-side file IPC broker (Variant A) for sandboxed workers
- Thin MCP stdio wrapper (Variant C) over the file IPC broker
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid

import dispatcher as d
import registry as old

PRESET_FAMILY = {
    "claude": "anthropic",
    "astra": "openai",
    "neon": "google",
}

MAX_CONSULTS_PER_TASK = 5
MAX_CONCURRENT_CONSULTS = 2
CONSULT_TIMEOUT_S = 180
MAX_CONTEXT_BYTES = 256 * 1024
MAX_QUESTION_BYTES = 32 * 1024
MAX_ANSWER_BYTES = 512 * 1024
MAX_CONTEXT_FILES = 32
MAX_IPC_REQ_BYTES = 128 * 1024

REQ_PATTERN = re.compile(r"^req-([A-Za-z0-9_-]{1,64})\.json$")

CONSULT_SCHEMA = """
CREATE TABLE IF NOT EXISTS consultations(
 consult_id TEXT PRIMARY KEY, parent_task_id TEXT NOT NULL REFERENCES tasks(task_id),
 parent_run_id TEXT NOT NULL, caller_preset TEXT NOT NULL, target_preset TEXT NOT NULL,
 actual_model TEXT, depth INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL,
 question_sha256 TEXT NOT NULL, context_files TEXT NOT NULL DEFAULT '[]',
 answer_bytes INTEGER NOT NULL DEFAULT 0, duration_s REAL, created REAL NOT NULL,
 finished REAL, error TEXT);
CREATE INDEX IF NOT EXISTS consultations_by_parent ON consultations(parent_task_id,created);
CREATE INDEX IF NOT EXISTS consultations_by_run ON consultations(parent_run_id,status);
"""


class ConsultTimeoutError(TimeoutError):
    """Raised when a consultant process exceeds consult_timeout_s."""


def ensure_schema(db):
    db.executescript(CONSULT_SCHEMA)
    cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
    if "depth" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN depth INTEGER NOT NULL DEFAULT 0")
    if "parent_task_id" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN parent_task_id TEXT REFERENCES tasks(task_id)")


def family(preset):
    if not isinstance(preset, str) or preset not in PRESET_FAMILY:
        raise ValueError("unknown_preset")
    return PRESET_FAMILY[preset]


def check_family_pair(caller_preset, target_preset):
    caller_fam = family(caller_preset)
    target_fam = family(target_preset)
    if caller_fam == target_fam:
        raise ValueError("same_model_family")
    return caller_fam, target_fam


def check_depth(parent_depth):
    env_depth = os.environ.get("AGENT_STATUS_CONSULT_DEPTH")
    if env_depth is not None:
        try:
            if int(env_depth) >= 1:
                raise ValueError("consult_depth_exceeded")
        except ValueError as exc:
            if str(exc) == "consult_depth_exceeded":
                raise
            raise ValueError("consult_depth_exceeded") from exc
    if parent_depth is None:
        parent_depth = 0
    if int(parent_depth) >= 1:
        raise ValueError("consult_depth_exceeded")


def validate_context_files(folder, context_files, max_bytes=MAX_CONTEXT_BYTES):
    """Resolve and read context_files strictly inside folder without symlink escape."""
    if context_files is None:
        return [], []
    if not isinstance(context_files, list) or len(context_files) > MAX_CONTEXT_FILES:
        raise ValueError("invalid_context_files")
    base = Path(folder).resolve(strict=True)
    rel_paths = []
    entries = []
    seen = set()
    total_bytes = 0
    for raw in context_files:
        if not isinstance(raw, str) or not raw.strip() or "\0" in raw or "\n" in raw or "\r" in raw:
            raise ValueError("invalid_context_file")
        s = raw.strip()
        p = Path(s)
        if not p.is_absolute():
            pp = PurePosixPath(s)
            if ".." in pp.parts:
                raise ValueError("consult_context_escape")
            candidate = base / s
        else:
            candidate = p
        try:
            resolved = candidate.resolve(strict=True)
        except OSError as exc:
            raise ValueError(f"consult_context_missing:{s}") from exc
        if not resolved.is_relative_to(base):
            raise ValueError("consult_context_escape")
        if not resolved.is_file():
            raise ValueError(f"consult_context_not_file:{s}")
        rel = resolved.relative_to(base).as_posix()
        if rel in seen:
            continue
        seen.add(rel)
        data = resolved.read_bytes()
        total_bytes += len(data)
        if total_bytes > max_bytes:
            raise ValueError("consult_context_too_large")
        rel_paths.append(rel)
        entries.append((rel, data.decode("utf-8", errors="replace"), len(data)))
    return rel_paths, entries


def build_consult_prompt(question, context_entries):
    parts = [
        "Ты read-only консультант (depth=1) на модели другого семейства.",
        "СТРОГИЕ ПРАВИЛА: не изменяй, не создавай и не удаляй файлы; не запускай изменяющие команды; "
        "не вызывай вложенных консультантов. Дай точный, краткий и проверенный ответ по существу.",
        "",
        "ВОПРОС:",
        question.strip(),
    ]
    if context_entries:
        parts.append("")
        parts.append("КОНТЕКСТНЫЕ ФАЙЛЫ:")
        for rel, content, _size in context_entries:
            parts.append(f"--- FILE: {rel} ---")
            parts.append(content)
            parts.append(f"--- END FILE: {rel} ---")
    return "\n".join(parts)


def build_consult_command(target_preset, folder):
    """Build strictly read-only ephemeral command argv and cwd for claude, astra, or neon."""
    if target_preset not in d.PRESETS:
        raise ValueError("unknown_preset")
    cwd = str(Path(folder).resolve(strict=True))
    if target_preset == "claude":
        argv = [
            str(old.ADAPTERS["claude-code"][0]),
            "-p",
            "--model", d.PRESETS["claude"],
            "--effort", "medium",
            "--permission-mode", "plan",
            "--safe-mode",
            "--restricted",
            "--strict-mcp-config",
            "--permission-prompts", "none",
            "--disable-slash-commands",
            "--no-session-persistence",
            "--tools", "Read,Grep,Glob",
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--verbose",
        ]
        return argv, cwd
    if target_preset == "astra":
        argv = [
            str(old.ADAPTERS["codex-local"][0]),
            "exec",
            "--json",
            "--ephemeral",
            "--sandbox", "read-only",
            "--ask-for-approval", "never",
            "-m", d.PRESETS["astra"],
            "-c", 'model_reasoning_effort="medium"',
            "-",
        ]
        return argv, cwd
    if target_preset == "neon":
        settings = {
            "agentMode": "plan",
            "allowNonWorkspaceAccess": False,
            "permissions": {
                "deny": ["command(*)", "write_file(*)", "edit_file(*)", "mcp(*)", "unsandboxed(*)"]
            },
        }
        argv = [
            str(old.ADAPTERS["antigravity"][0]),
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--model", d.PRESETS["neon"],
            "--effort", "medium",
            "--sandbox",
            "--mode", "plan",
            "--disable-slash-commands",
            "--settings", json.dumps(settings),
            "--log-file", os.devnull,
        ]
        return argv, cwd
    raise ValueError("unknown_preset")


def _consult_env():
    env = dict(os.environ)
    env["AGENT_STATUS_CONSULT_DEPTH"] = "1"
    env.pop("AGENT_STATUS_CONSULT_DIR", None)
    return env


def _format_stdin(target_preset, prompt, consult_id):
    if target_preset == "claude":
        payload = {
            "type": "user",
            "session_id": consult_id,
            "uuid": consult_id,
            "message": {"role": "user", "content": [{"type": "text", "text": prompt}]},
            "parent_tool_use_id": None,
        }
        return (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    if target_preset == "neon":
        payload = {"event": "user", "message": {"content": prompt}}
        return (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    # astra (`codex exec --json -`) reads plain prompt text on stdin
    return (prompt + "\n").encode("utf-8")


def _parse_harness_output(target_preset, stdout_bytes):
    model = None
    answer = None
    lines = stdout_bytes.decode("utf-8", errors="replace").splitlines()
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if not isinstance(ev, dict):
            continue
        if target_preset == "claude":
            if ev.get("type") == "system" and ev.get("subtype") == "init" and ev.get("model"):
                model = ev.get("model")
            if ev.get("type") == "result":
                if ev.get("is_error") or ev.get("subtype") not in (None, "success"):
                    raise ValueError("consult_harness_error")
                usage = ev.get("modelUsage") or {}
                if d.PRESETS["claude"] in usage:
                    model = d.PRESETS["claude"]
                answer = ev.get("result")
        elif target_preset == "neon":
            if ev.get("event") == "init" and ev.get("model"):
                model = ev.get("model")
            if ev.get("event") == "result":
                res = ev.get("result") or {}
                if res.get("status") != "SUCCESS":
                    raise ValueError("consult_harness_error")
                if res.get("model"):
                    model = res.get("model")
                answer = res.get("response")
        elif target_preset == "astra":
            if ev.get("model"):
                model = ev.get("model")
            ev_type = ev.get("type")
            if ev_type == "item.completed":
                item = ev.get("item") or {}
                if item.get("type") in ("agent_message", "agentMessage"):
                    answer = item.get("text")
            elif ev.get("method") == "item/completed":
                item = (ev.get("params") or {}).get("item") or {}
                if item.get("type") in ("agent_message", "agentMessage"):
                    answer = item.get("text")
            elif ev_type == "turn.failed":
                raise ValueError("consult_harness_error")
            elif ev_type == "result" and isinstance(ev.get("result"), str):
                answer = ev.get("result")
    if not isinstance(answer, str) or not answer.strip():
        raise ValueError("consult_empty_answer")
    if len(answer.encode("utf-8")) > MAX_ANSWER_BYTES:
        raise ValueError("consult_answer_too_large")
    return answer, model or d.PRESETS[target_preset]


def run_harness(target_preset, folder, prompt, timeout_s=CONSULT_TIMEOUT_S, consult_id=None):
    """Execute one ephemeral read-only consultant turn outside any sandbox."""
    argv, cwd = build_consult_command(target_preset, folder)
    stdin_bytes = _format_stdin(target_preset, prompt, consult_id or str(uuid.uuid4()))
    proc = subprocess.Popen(
        argv,
        cwd=cwd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        env=_consult_env(),
    )
    try:
        stdout_bytes, _stderr_bytes = proc.communicate(input=stdin_bytes, timeout=timeout_s)
    except subprocess.TimeoutExpired as exc:
        with contextlib.suppress(ProcessLookupError, OSError):
            os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=1.5)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError, OSError):
                os.killpg(proc.pid, signal.SIGKILL)
            with contextlib.suppress(Exception):
                proc.wait(timeout=1.5)
        raise ConsultTimeoutError("consult_timeout") from exc
    if proc.returncode != 0:
        raise ValueError(f"consult_harness_exit:{proc.returncode}")
    return _parse_harness_output(target_preset, stdout_bytes)


def consult_materials_dir(parent_task_id, consult_id):
    return d.path_for(parent_task_id) / "consultations" / consult_id


def run_consultation(
    parent_task_id,
    target_preset,
    question,
    context_files=None,
    parent_run_id=None,
    timeout_s=None,
    max_consults=MAX_CONSULTS_PER_TASK,
    max_concurrent=MAX_CONCURRENT_CONSULTS,
    max_context_bytes=MAX_CONTEXT_BYTES,
):
    """Validate, enforce depth/family/quotas, execute read-only consultant, persist materials & DB row."""
    d.path_for(parent_task_id)
    question = d.bounded(question, MAX_QUESTION_BYTES)
    if timeout_s is None:
        timeout_s = CONSULT_TIMEOUT_S
    timeout_s = float(timeout_s)
    if timeout_s <= 0 or timeout_s > CONSULT_TIMEOUT_S:
        timeout_s = min(max(timeout_s, 1.0), float(CONSULT_TIMEOUT_S)) if timeout_s > 0 else float(CONSULT_TIMEOUT_S)

    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure_schema(db)
        parent = d.get(db, parent_task_id)
        if parent["archived"] or parent["phase"] in d.END or parent["cancel_requested"]:
            raise ValueError("parent_task_inactive")
        parent_depth = parent["depth"] if "depth" in parent.keys() else 0
        check_depth(parent_depth)
        caller_preset = parent["harness"]
        check_family_pair(caller_preset, target_preset)
        host = parent["host_ref"]
        if host in d.HOST_PRESETS and target_preset not in d.HOST_PRESETS[host]:
            raise ValueError("target_preset_unavailable_on_host")
        if host != "mac":
            raise ValueError("consult_host_unsupported")
        run_id = parent_run_id or parent["run_id"]
        if run_id != parent["run_id"]:
            raise ValueError("parent_run_mismatch")
        folder = parent["folder"]
        if not folder or not Path(folder).is_dir():
            raise ValueError("parent_folder_missing")
        rel_files, context_entries = validate_context_files(folder, context_files, max_bytes=max_context_bytes)

        total_count = db.execute(
            "SELECT COUNT(*) FROM consultations WHERE parent_task_id=? AND status IN ('running','done','error','timeout')",
            (parent_task_id,),
        ).fetchone()[0]
        if total_count >= max_consults:
            raise ValueError("consult_limit_exceeded")
        running_count = db.execute(
            "SELECT COUNT(*) FROM consultations WHERE parent_task_id=? AND status='running'",
            (parent_task_id,),
        ).fetchone()[0]
        if running_count >= max_concurrent:
            raise ValueError("consult_concurrency_exceeded")

        consult_id = str(uuid.uuid4())
        now = time.time()
        q_sha = hashlib.sha256(question.encode("utf-8")).hexdigest()
        db.execute(
            """INSERT INTO consultations(
                consult_id, parent_task_id, parent_run_id, caller_preset, target_preset,
                actual_model, depth, status, question_sha256, context_files,
                answer_bytes, duration_s, created, finished, error
            ) VALUES (?,?,?,?,?,NULL,1,'running',?,?,0,NULL,?,NULL,NULL)""",
            (consult_id, parent_task_id, run_id, caller_preset, target_preset,
             q_sha, json.dumps(rel_files, ensure_ascii=False), now),
        )

    mat_dir = consult_materials_dir(parent_task_id, consult_id)
    req_record = {
        "consult_id": consult_id,
        "parent_task_id": parent_task_id,
        "parent_run_id": run_id,
        "caller_preset": caller_preset,
        "target_preset": target_preset,
        "depth": 1,
        "question": question,
        "question_sha256": q_sha,
        "context_files": rel_files,
        "context_bytes": sum(sz for _, _, sz in context_entries),
        "timeout_s": timeout_s,
        "created_at": old.utc(now),
    }
    d.atomic(mat_dir / "request.json", json.dumps(req_record, ensure_ascii=False, indent=2))

    prompt = build_consult_prompt(question, context_entries)
    started = time.monotonic()
    status = "error"
    answer = None
    actual_model = None
    error_msg = None
    try:
        answer, actual_model = run_harness(
            target_preset, folder, prompt, timeout_s=timeout_s, consult_id=consult_id
        )
        d.atomic(mat_dir / "response.md", answer)
        status = "done"
    except ConsultTimeoutError as exc:
        status = "timeout"
        error_msg = str(exc) or "consult_timeout"
    except Exception as exc:  # noqa: BLE001
        status = "error"
        error_msg = str(exc) or type(exc).__name__

    duration_s = round(time.monotonic() - started, 3)
    finished = time.time()
    answer_bytes = len(answer.encode("utf-8")) if isinstance(answer, str) else 0

    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            """UPDATE consultations
               SET status=?, actual_model=?, answer_bytes=?, duration_s=?, finished=?, error=?
               WHERE consult_id=?""",
            (status, actual_model, answer_bytes, duration_s, finished, error_msg, consult_id),
        )

    result = {
        "ok": status == "done",
        "consult_id": consult_id,
        "parent_task_id": parent_task_id,
        "parent_run_id": run_id,
        "caller_preset": caller_preset,
        "target_preset": target_preset,
        "actual_model": actual_model,
        "depth": 1,
        "status": status,
        "question_sha256": q_sha,
        "context_files": rel_files,
        "answer_bytes": answer_bytes,
        "duration_s": duration_s,
        "created_at": old.utc(now),
        "finished_at": old.utc(finished),
        "materials_dir": str(mat_dir),
        "error": error_msg,
    }
    if answer is not None:
        result["answer"] = answer
    return result


def consultation_view(row):
    item = dict(row)
    raw_cf = item.get("context_files")
    item["context_files"] = json.loads(raw_cf) if isinstance(raw_cf, str) else (raw_cf or [])
    if item.get("created") is not None:
        item["created_at"] = old.utc(item["created"])
    if item.get("finished") is not None:
        item["finished_at"] = old.utc(item["finished"])
    item["materials_dir"] = str(consult_materials_dir(item["parent_task_id"], item["consult_id"]))
    return item


def summarize_for_task(db, task_id):
    """Read-only summary of consultations for read() and lifecycle.derive()."""
    has_table = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='consultations'"
    ).fetchone() is not None
    if not has_table:
        return {"count": 0, "running": 0, "done": 0, "failed": 0, "items": []}
    rows = db.execute(
        "SELECT * FROM consultations WHERE parent_task_id=? ORDER BY created ASC, consult_id ASC",
        (task_id,),
    ).fetchall()
    items = [consultation_view(r) for r in rows]
    running = sum(1 for i in items if i["status"] == "running")
    done = sum(1 for i in items if i["status"] == "done")
    failed = sum(1 for i in items if i["status"] not in ("running", "done"))
    return {
        "count": len(items),
        "running": running,
        "done": done,
        "failed": failed,
        "items": items,
    }


def list_consultations(task_id):
    d.path_for(task_id)
    with old.connect() as db:
        d.get(db, task_id)
        return summarize_for_task(db, task_id)


# ------------------------------------------------------------------ Variant A: Host-side File IPC Broker
def execute_ipc_request(task, req_path, res_path, **limits):
    """Process one <folder>/.dispatch/consult/req-<uuid>.json and atomically write res-<uuid>.json."""
    try:
        raw = req_path.read_bytes()
        if len(raw) > MAX_IPC_REQ_BYTES:
            raise ValueError("consult_ipc_request_too_large")
        req = json.loads(raw.decode("utf-8"))
        if not isinstance(req, dict):
            raise ValueError("invalid_consult_request")
        target_preset = req.get("target_preset")
        question = req.get("question")
        context_files = req.get("context_files")
        timeout_s = req.get("timeout_s")
        if not isinstance(target_preset, str) or not isinstance(question, str):
            raise ValueError("invalid_consult_request")
        result = run_consultation(
            parent_task_id=task["task_id"],
            parent_run_id=task["run_id"],
            target_preset=target_preset,
            question=question,
            context_files=context_files,
            timeout_s=timeout_s,
            **limits,
        )
    except Exception as exc:  # noqa: BLE001
        result = {
            "ok": False,
            "status": "timeout" if isinstance(exc, ConsultTimeoutError) else "error",
            "error": str(exc) or type(exc).__name__,
            "parent_task_id": task["task_id"],
            "depth": 1,
        }
    d.atomic(res_path, json.dumps(result, ensure_ascii=False))
    return result


class ConsultBroker:
    """Host-side file IPC watcher for depth == 0 workers (Variant A).

    Monitors <folder>/.dispatch/consult/req-<uuid>.json and dispatches each request
    to a background thread outside any sandbox, writing res-<uuid>.json atomically.
    Never instantiated for depth >= 1.
    """

    def __init__(self, task, poll_interval=0.25, **limits):
        check_depth(task.get("depth", 0))
        self.task = task
        self.folder = Path(task["folder"]).resolve(strict=True)
        self.consult_dir = self.folder / ".dispatch" / "consult"
        self.consult_dir.mkdir(parents=True, exist_ok=True)
        self.poll_interval = poll_interval
        self.limits = limits
        self._last_poll = 0.0
        self._seen = set()
        self._threads = []
        self._lock = threading.Lock()
        self._closed = False

    def poll(self, force=False):
        if self._closed:
            return 0
        now = time.monotonic()
        if not force and now - self._last_poll < self.poll_interval:
            return 0
        self._last_poll = now
        if not self.consult_dir.is_dir():
            return 0
        started = 0
        try:
            entries = sorted(self.consult_dir.iterdir(), key=lambda p: p.name)
        except OSError:
            return 0
        for entry in entries:
            m = REQ_PATTERN.fullmatch(entry.name)
            if not m or not entry.is_file():
                continue
            req_id = m.group(1)
            res_path = self.consult_dir / f"res-{req_id}.json"
            with self._lock:
                if req_id in self._seen or res_path.exists():
                    self._seen.add(req_id)
                    continue
                self._seen.add(req_id)
            t = threading.Thread(
                target=execute_ipc_request,
                args=(self.task, entry, res_path),
                kwargs=self.limits,
                daemon=True,
                name=f"consult-ipc-{req_id[:8]}",
            )
            t.start()
            with self._lock:
                self._threads = [th for th in self._threads if th.is_alive()]
                self._threads.append(t)
            started += 1
        return started

    def close(self, timeout=5.0):
        self._closed = True
        with self._lock:
            threads = list(self._threads)
        deadline = time.monotonic() + timeout
        for t in threads:
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            t.join(timeout=rem)


# ------------------------------------------------------------------ Variant C: Thin MCP Wrapper over File IPC
def ipc_call(consult_dir, target_preset, question, context_files=None, timeout_s=CONSULT_TIMEOUT_S, poll_s=0.05):
    """Write req-<uuid>.json atomically and wait for res-<uuid>.json from the host broker."""
    cdir = Path(consult_dir)
    cdir.mkdir(parents=True, exist_ok=True)
    req_id = uuid.uuid4().hex
    req_path = cdir / f"req-{req_id}.json"
    res_path = cdir / f"res-{req_id}.json"
    payload = {
        "target_preset": target_preset,
        "question": question,
        "context_files": context_files,
        "timeout_s": timeout_s,
    }
    with tempfile.NamedTemporaryFile(dir=cdir, prefix=".tmp-req-", delete=False) as f:
        f.write(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, req_path)

    wait_limit = float(timeout_s) + 15.0
    deadline = time.monotonic() + wait_limit
    while time.monotonic() < deadline:
        if res_path.is_file():
            try:
                return json.loads(res_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
        time.sleep(poll_s)
    return {
        "ok": False,
        "status": "timeout",
        "error": "consult_ipc_timeout",
        "req_id": req_id,
    }


MCP_TOOLS = [
    {
        "name": "consult",
        "description": "Ask a read-only depth-1 consultant from a different model family via host file IPC broker.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "target_preset": {"type": "string", "enum": sorted(PRESET_FAMILY)},
                "question": {"type": "string"},
                "context_files": {"type": "array", "items": {"type": "string"}},
                "timeout_s": {"type": "number"},
            },
            "required": ["target_preset", "question"],
        },
    }
]


def mcp_serve(consult_dir, default_timeout=CONSULT_TIMEOUT_S):
    """Thin stdio JSON-RPC 2.0 MCP server (dispatch-consult) operating strictly via file IPC."""
    versions = {"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}
    for line in sys.stdin:
        request_id = None
        error_code = -32600
        try:
            try:
                request = json.loads(line)
            except ValueError:
                error_code = -32700
                raise ValueError("parse error") from None
            if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
                raise ValueError("invalid request")
            if "id" not in request:
                continue
            request_id = request["id"]
            method = request.get("method")
            params = request.get("params", {})
            if not isinstance(params, dict):
                error_code = -32602
                raise ValueError("invalid parameters")
            if method == "initialize":
                version = params.get("protocolVersion")
                result = {
                    "protocolVersion": version if isinstance(version, str) and version in versions else "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "dispatch-consult", "version": "1.0.0"},
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": MCP_TOOLS}
            elif method == "tools/call":
                tool_name = params.get("name")
                args = params.get("arguments") or {}
                if tool_name != "consult" or not isinstance(args, dict):
                    result = {"content": [{"type": "text", "text": json.dumps({"ok": False, "error": "unknown_tool"})}], "isError": True}
                else:
                    res = ipc_call(
                        consult_dir=consult_dir,
                        target_preset=args.get("target_preset"),
                        question=args.get("question"),
                        context_files=args.get("context_files"),
                        timeout_s=args.get("timeout_s", default_timeout),
                    )
                    result = {
                        "content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False)}],
                        "isError": not bool(res.get("ok")),
                    }
            else:
                error_code = -32601
                raise ValueError("method not found")
            reply = {"result": result}
        except ValueError as err:
            reply = {"error": {"code": error_code, "message": str(err)}}
        print(json.dumps({"jsonrpc": "2.0", "id": request_id, **reply}, ensure_ascii=False), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="op", required=True)
    p_run = sub.add_parser("run")
    p_run.add_argument("task_id")
    p_run.add_argument("target_preset", choices=sorted(PRESET_FAMILY))
    p_run.add_argument("question")
    p_run.add_argument("--context-file", dest="context_files", action="append")
    p_run.add_argument("--timeout", type=float, default=CONSULT_TIMEOUT_S)
    p_list = sub.add_parser("list")
    p_list.add_argument("task_id")
    p_mcp = sub.add_parser("mcp")
    p_mcp.add_argument("--consult-dir", default=os.environ.get("AGENT_STATUS_CONSULT_DIR"))
    p_mcp.add_argument("--timeout", type=float, default=CONSULT_TIMEOUT_S)
    args = parser.parse_args(argv)
    if args.op == "run":
        val = run_consultation(
            parent_task_id=args.task_id,
            target_preset=args.target_preset,
            question=args.question,
            context_files=args.context_files,
            timeout_s=args.timeout,
        )
        print(json.dumps(val, ensure_ascii=False))
        return 0 if val.get("ok") else 3
    if args.op == "list":
        val = list_consultations(args.task_id)
        print(json.dumps(val, ensure_ascii=False))
        return 0
    if args.op == "mcp":
        if not args.consult_dir:
            raise ValueError("--consult-dir or AGENT_STATUS_CONSULT_DIR is required")
        mcp_serve(args.consult_dir, default_timeout=args.timeout)
        return 0
    return 1


if __name__ == "__main__":
    os.umask(0o077)
    try:
        sys.exit(main())
    except (ValueError, OSError) as exc:
        sys.exit(str(exc))
