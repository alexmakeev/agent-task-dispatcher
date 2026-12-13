"""Local task registry. Workers carry IDs and timing metadata only."""
import argparse
import concurrent.futures
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import selectors
import signal
import sqlite3
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parent
DB = Path(os.environ.get("AGENT_STATUS_DB", ROOT / "statuses.sqlite")).resolve()
SELF = [sys.executable, "-B", str(Path(__file__).resolve())]
NULL = subprocess.DEVNULL
PHASES = (
    "queued", "running", "waiting_for_user", "done", "error",
    "unreachable", "stale", "cancelled",
)
TERMINAL = {"done", "error", "cancelled"}
LEASE = 30
FANOUT = 10
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}\Z")
SESSION = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}\Z")
ADAPTERS = {
    "codex-local": (
        Path.home() / ".nvm/versions/node/v20.15.0/bin/codex",
        ("--ask-for-approval", "never", "exec", "--json", "--ephemeral",
         "--sandbox", "read-only", "--skip-git-repo-check", "-"),
    ),
    "claude-code": (
        Path.home() / ".nvm/versions/node/v20.15.0/bin/claude",
        ("-p", "--output-format", "stream-json", "--verbose",
         "--no-session-persistence", "--restricted", "--tools", ""),
    ),
    "antigravity": (
        Path.home() / ".local/bin/agy",
        ("--input-format", "stream-json", "--output-format", "stream-json",
         "--mode", "plan", "--disable-slash-commands", "--log-file", os.devnull),
    ),
}
FIXTURES = {
    "fast": "done", "queued": "queued", "running": "running",
    "waiting": "waiting_for_user", "cancelled": "cancelled", "error": "error",
    "unreachable": "unreachable", "malformed": "error", "hang": "unreachable",
    "stale": "stale",
}
TRACKED_HOSTS = {
    "codex-local": "mac", "codex-linux-remote": "linux-remote",
    "claude-code": "mac", "antigravity": "mac",
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY, harness TEXT NOT NULL, host_ref TEXT NOT NULL,
    session_id TEXT, title TEXT NOT NULL, adapter TEXT NOT NULL,
    phase TEXT NOT NULL, summary TEXT NOT NULL, verified_at REAL, verified_event TEXT,
    checked_at REAL, heartbeat REAL, timeout_s REAL NOT NULL DEFAULT 1.5,
    retries INTEGER NOT NULL DEFAULT 0, last_probe TEXT,
    probe_sequence INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS polls (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, poll_id TEXT UNIQUE NOT NULL,
    mode TEXT NOT NULL, started REAL NOT NULL, deadline REAL NOT NULL,
    finished REAL
);
CREATE TABLE IF NOT EXISTS results (
    poll_id TEXT REFERENCES polls(poll_id), task_id TEXT REFERENCES tasks(task_id),
    started REAL, finished REAL, attempts INTEGER, observed_phase TEXT, outcome TEXT,
    PRIMARY KEY (poll_id, task_id)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY, task_id TEXT REFERENCES tasks(task_id),
    at REAL NOT NULL, event TEXT NOT NULL, phase TEXT NOT NULL
);
"""


def connect():
    db = sqlite3.connect(DB, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


def initialize():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)


def utc(value):
    if value is None:
        return None
    return dt.datetime.fromtimestamp(value, dt.timezone.utc).isoformat(timespec="milliseconds")


def verify_event(db, task_id, phase, at, event, summary, session=None):
    changed = db.execute(
        """UPDATE tasks SET phase=?, verified_at=?, verified_event=?, summary=?,
           heartbeat=?, session_id=COALESCE(?,session_id)
           WHERE task_id=? AND (verified_at IS NULL OR verified_at<?)""",
        (phase, at, event, summary, at, session, task_id, at),
    ).rowcount
    if changed:
        db.execute("INSERT INTO events(task_id,at,event,phase) VALUES (?,?,?,?)",
                   (task_id, at, event, phase))


def task_view(row):
    data = dict(row)
    now = time.time()
    freshness_time = data["heartbeat"] if data["adapter"] == "launch" else data["verified_at"]
    age = max(0, int(now - freshness_time)) if freshness_time is not None else None
    fresh_for = LEASE if data["adapter"] == "launch" else 300
    stale = age is None or age >= fresh_for
    data["display_phase"] = data["phase"]
    if data["phase"] not in TERMINAL | {"closed"} and stale:
        data["display_phase"] = "stale"
    data["stale"] = stale
    data["age_seconds"] = age
    for key in ("verified_at", "checked_at", "heartbeat", "created"):
        data[key] = utc(data[key])
    return data


def cached(ids=()):
    with connect() as db:
        rows = db.execute("SELECT * FROM tasks ORDER BY created,task_id").fetchall()
    return [task_view(row) for row in rows if not ids or row["task_id"] in ids]


def track(task_id, harness, session_id):
    if not ID.fullmatch(task_id) or not SESSION.fullmatch(session_id) or harness not in TRACKED_HOSTS:
        raise ValueError("invalid task ID, session UUID or tracked harness")
    with connect() as db:
        inserted = db.execute(
            """INSERT INTO tasks(task_id,harness,host_ref,session_id,title,adapter,phase,summary,created)
               VALUES (?,?,?,?,?,'manual','stale',?,?) ON CONFLICT(task_id) DO NOTHING""",
            (task_id, harness, TRACKED_HOSTS[harness], session_id, task_id,
             "Ожидается внешнее подтверждение", time.time()),
        ).rowcount
        row = db.execute("SELECT harness,session_id,adapter FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if (row["harness"], row["session_id"], row["adapter"]) != (harness, session_id, "manual"):
            raise ValueError("task ID is bound to different task metadata")
    return {"task_id": task_id, "registered": bool(inserted)}


def record(task_id, phase, timestamp):
    observed = dt.datetime.fromisoformat(timestamp)
    if observed.tzinfo is None or observed.timestamp() > time.time():
        raise ValueError("use an observation timestamp with UTC offset at or before now")
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task = db.execute("SELECT adapter, verified_at FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if task is None or task["adapter"] != "manual":
            raise ValueError("record requires a manually tracked task")
        migrated = db.execute("SELECT 1 FROM sqlite_master WHERE name='dispatch'").fetchone()
        if migrated:
            managed = db.execute("""SELECT d.archived,t.phase FROM dispatch d JOIN tasks t USING(task_id)
                                   WHERE d.task_id=?""",(task_id,)).fetchone()
            if managed and (managed["archived"] or managed["phase"] in TERMINAL | {"closed"}):
                return {"task_id": task_id, "recorded": False}
        at = observed.timestamp()
        if task["verified_at"] is not None and task["verified_at"] >= at:
            return {"task_id": task_id, "recorded": False}
        verify_event(db, task_id, phase, at, "external_confirmation", "Подтверждено оператором")
        db.execute("UPDATE tasks SET checked_at=? WHERE task_id=?", (at, task_id))
        if migrated and managed:
            import dispatcher
            dispatcher.snapshot(db,task_id,"external_confirmation")
    if migrated and managed:
        dispatcher.flush(task_id)
    return {"task_id": task_id, "recorded": True}


def spawn(args, pipe=False):
    return subprocess.Popen(SELF + args, start_new_session=True,
                            stdin=subprocess.PIPE if pipe else NULL, stdout=NULL, stderr=NULL)


def poll_start(ids=(), mode="cached"):
    if mode not in {"cached", "fixture"}:
        raise ValueError("mode must be cached or fixture")
    if len(ids) > FANOUT or len(set(ids)) != len(ids):
        raise ValueError("provide at most 10 distinct task IDs")
    poll_id = str(uuid.uuid4())
    now = time.time()
    with connect() as db:
        rows = db.execute("SELECT task_id, adapter, timeout_s, retries FROM tasks ORDER BY task_id")
        selected = [row for row in rows if row["task_id"] in ids or
                    (not ids and (mode == "cached" or row["adapter"] in FIXTURES))]
        if ids and len(selected) != len(ids):
            raise ValueError("unknown task ID")
        if len(selected) > FANOUT:
            raise ValueError("select a batch of at most 10 task IDs")
        if mode == "fixture" and any(row["adapter"] not in FIXTURES for row in selected):
            raise ValueError("fixture mode accepts fixture tasks only")
        db.execute("INSERT INTO polls(poll_id,mode,started,deadline) VALUES (?,?,?,?)",
                   (poll_id, mode, now, now + 4))
        db.executemany("INSERT INTO results(poll_id,task_id) VALUES (?,?)",
                       [(poll_id, row["task_id"]) for row in selected])
    try:
        spawn(["_poll", poll_id])
    except OSError:
        finish_poll(poll_id, "worker_start_error")
    return {"poll_id": poll_id}


def finish_poll(poll_id, outcome):
    now = time.time()
    with connect() as db:
        db.execute("""UPDATE results SET finished=?, outcome=?, attempts=COALESCE(attempts,0)
                      WHERE poll_id=? AND finished IS NULL""", (now, outcome, poll_id))
        db.execute("UPDATE polls SET finished=COALESCE(finished,?) WHERE poll_id=?", (now, poll_id))


def poll_result(poll_id):
    with connect() as db:
        row = db.execute("SELECT * FROM polls WHERE poll_id=?", (poll_id,)).fetchone()
    if row is None:
        raise ValueError("unknown poll ID")
    if row["finished"] is None and time.time() >= row["deadline"]:
        finish_poll(poll_id, "budget_exceeded")
    with connect() as db:
        poll = dict(db.execute("SELECT * FROM polls WHERE poll_id=?", (poll_id,)).fetchone())
        rows = db.execute("""SELECT r.*, t.phase AS latest_verified_phase,
                             t.verified_at AS latest_verified_at, t.summary AS latest_summary
                             FROM results r JOIN tasks t USING(task_id)
                             WHERE poll_id=? ORDER BY task_id""", (poll_id,))
        results = [dict(row) for row in rows]
    for key in ("started", "deadline", "finished"):
        poll[key] = utc(poll[key])
    for row in results:
        for key in ("started", "finished", "latest_verified_at"):
            row[key] = utc(row[key])
    return {**poll, "results": results}


def kill_probe(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=0.3)


def probe_fixture(adapter, timeout):
    try:
        with subprocess.Popen(SELF + ["_fixture", adapter], stdout=subprocess.PIPE,
                              stderr=NULL, stdin=NULL, start_new_session=True) as process:
            try:
                output, _ = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                kill_probe(process)
                return "timeout", "unreachable"
            if process.returncode:
                return "unreachable", "unreachable"
    except OSError:
        return "unreachable", "unreachable"
    try:
        response = json.loads(output)
        if not isinstance(response, dict) or response.get("phase") not in PHASES:
            raise ValueError
    except ValueError:
        return "malformed", "error"
    return "verified", response["phase"]


def probe_one(poll, task):
    poll_id, task_id = poll["poll_id"], task["task_id"]
    started = time.time()
    with connect() as db:
        db.execute("UPDATE results SET started=? WHERE poll_id=? AND task_id=? AND finished IS NULL",
                   (started, poll_id, task_id))
    attempts = 0
    outcome, observed = "budget_exceeded", None
    if poll["mode"] == "cached":
        outcome, observed = "cached", task_view(task)["display_phase"]
    else:
        deadline = time.monotonic() + max(0, poll["deadline"] - started - 0.35)
        for _ in range(1 + task["retries"]):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            attempts += 1
            outcome, observed = probe_fixture(task["adapter"], min(remaining, task["timeout_s"]))
            if outcome in {"verified", "malformed"}:
                break
    now = time.time()
    with connect() as db:
        recorded = db.execute(
            """UPDATE results SET finished=?, attempts=?, outcome=?, observed_phase=?
               WHERE poll_id=? AND task_id=? AND finished IS NULL""",
            (now, attempts, outcome, observed, poll_id, task_id),
        ).rowcount
        if recorded and poll["mode"] == "fixture":
            advanced = db.execute(
                """UPDATE tasks SET checked_at=?, last_probe=?, probe_sequence=?
                   WHERE task_id=? AND probe_sequence<?""",
                (now, outcome, poll["seq"], task_id, poll["seq"]),
            ).rowcount
            if advanced and outcome == "verified":
                verify_event(db, task_id, observed, started, "fixture_observed",
                             "Подтверждено фикстурой")


def poll_worker(poll_id):
    with connect() as db:
        poll = db.execute("SELECT * FROM polls WHERE poll_id=?", (poll_id,)).fetchone()
        tasks = db.execute("SELECT t.* FROM tasks t JOIN results r USING(task_id) WHERE poll_id=?",
                           (poll_id,)).fetchall()
    if poll["mode"] == "fixture":
        with DB.with_suffix(".probe.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                finish_poll(poll_id, "busy_retry")
                return
            run_probes(poll, tasks)
    else:
        run_probes(poll, tasks)
    finish_poll(poll_id, "worker_incomplete")


def run_probes(poll, tasks):
    with concurrent.futures.ThreadPoolExecutor(max_workers=FANOUT) as pool:
        futures = [pool.submit(probe_one, poll, task) for task in tasks]
        for future in concurrent.futures.as_completed(futures):
            future.result()


def fixture(adapter):
    if adapter == "hang":
        subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        time.sleep(30)
    if adapter == "unreachable":
        return 1
    print("{invalid" if adapter == "malformed" else json.dumps({"phase": FIXTURES[adapter]}))
    return 0


def submit(task_id, harness, mode="fixture", prompt=None, allow_live=False):
    if not isinstance(task_id, str) or not ID.fullmatch(task_id):
        raise ValueError("invalid task ID")
    if mode == "fixture":
        if harness not in FIXTURES or prompt is not None:
            raise ValueError("select a fixture adapter without a prompt")
        adapter, host = harness, "fixture"
    elif mode == "live":
        if not allow_live or harness not in ADAPTERS:
            raise ValueError("live requires opt-in and an installed local adapter")
        executable, _ = ADAPTERS[harness]
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise ValueError("approved executable not installed")
        if not isinstance(prompt, str) or not prompt.strip() or len(prompt.encode()) > 1024:
            raise ValueError("stdin prompt must contain 1–1024 bytes")
        adapter, host = "launch", "mac"
    else:
        raise ValueError("mode must be fixture or live")
    now = time.time()
    with connect() as db:
        inserted = db.execute(
            """INSERT INTO tasks(task_id,harness,host_ref,title,adapter,phase,summary,
                verified_at,verified_event,heartbeat,created)
               VALUES (?,?,?,?,?,'queued',? ,?,'accepted',?,?) ON CONFLICT(task_id) DO NOTHING""",
            (task_id, harness, host, task_id, adapter, "Заявка принята локально", now, now, now),
        ).rowcount
        row = db.execute("SELECT harness,adapter FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if (row["harness"], row["adapter"]) != (harness, adapter):
            raise ValueError("task ID is bound to another adapter")
        if inserted:
            db.execute("INSERT INTO events(task_id,at,event,phase) VALUES (?,?,'accepted','queued')",
                       (task_id, now))
    if inserted and mode == "live":
        try:
            process = spawn(["_launch", task_id], pipe=True)
            with process.stdin as pipe:
                pipe.write(prompt.encode("utf-8"))
        except OSError:
            with connect() as db:
                verify_event(db, task_id, "error", time.time(), "worker_start_error",
                             "Не удалось передать заявку лаунчеру")
    return {"task_id": task_id, "accepted": bool(inserted)}


def heartbeat(task_id):
    with connect() as db:
        db.execute("UPDATE tasks SET heartbeat=? WHERE task_id=?", (time.time(), task_id))


def live_event(harness, message):
    if harness == "codex-local":
        if message.get("type") == "thread.started":
            return message.get("thread_id"), None
        return None, {"turn.completed": "done", "turn.failed": "error"}.get(message.get("type"))
    if harness == "claude-code":
        if message.get("type") == "result":
            return message.get("session_id"), "done" if message.get("subtype") == "success" and not message.get("is_error") else "error"
        return message.get("session_id") if message.get("type") == "system" and message.get("subtype") == "init" else None, None
    if message.get("event") == "init":
        return message.get("conversation_id"), None
    if message.get("event") == "result" and isinstance(message.get("result"), dict):
        result = message["result"]
        phase = {"SUCCESS": "done", "CANCELED": "cancelled",
                 "INTERRUPTED": "cancelled", "WAITING": "waiting_for_user"}.get(result.get("status"), "error")
        return result.get("conversation_id"), phase
    return None, None


def stream_lines(process, task_id):
    buffer = bytearray()
    skip = False
    pulse = time.monotonic()
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while True:
            ready = selector.select(timeout=5)
            if time.monotonic() - pulse >= 5:
                heartbeat(task_id)
                pulse = time.monotonic()
            if not ready:
                continue
            chunk = os.read(process.stdout.fileno(), 16384)
            if not chunk:
                if buffer and not skip:
                    yield bytes(buffer)
                return
            parts = chunk.split(b"\n")
            for index, part in enumerate(parts):
                if not skip:
                    buffer.extend(part)
                    if len(buffer) > 256 * 1024:
                        skip = True
                if index < len(parts) - 1:
                    if buffer and not skip:
                        yield bytes(buffer)
                    buffer.clear()
                    skip = False


def launch_worker(task_id):
    prompt = sys.stdin.buffer.read(1025)
    with connect() as db:
        task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if task is None or task["adapter"] != "launch" or task["phase"] != "queued":
            return
        if not prompt or len(prompt) > 1024:
            verify_event(db, task_id, "error", time.time(), "invalid_input", "Лаунчер не получил ввод")
            return
        # Claim atomically so duplicate workers cannot launch the same task.
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT phase FROM tasks WHERE task_id=?", (task_id,)).fetchone()[0] != "queued":
            return
        verify_event(db, task_id, "running", time.time(), "worker_claimed", "Лаунчер принял заявку")
    harness = task["harness"]
    executable, arguments = ADAPTERS[harness]
    workdir = ROOT / "runs" / task_id
    final_phase, event = "error", "launch_error"
    try:
        workdir.mkdir(parents=True, exist_ok=True)
        if harness == "antigravity":
            prompt = (json.dumps({"event": "user", "message": {"content": prompt.decode()}}) + "\n").encode()
        env = {**os.environ, "PATH": os.pathsep.join((str(executable.parent), os.environ.get("PATH", os.defpath)))}
        with subprocess.Popen([str(executable), *arguments], cwd=workdir, env=env,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=NULL) as process:
            with connect() as db:
                verify_event(db, task_id, "running", time.time(), "process_started",
                             "Процесс запущен")
            with process.stdin:
                process.stdin.write(prompt)
            final_phase = None
            for line in stream_lines(process, task_id):
                try:
                    message = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(message, dict):
                    continue
                session, terminal = live_event(harness, message)
                if isinstance(session, str) and SESSION.fullmatch(session):
                    with connect() as db:
                        db.execute("UPDATE tasks SET session_id=COALESCE(session_id,?) WHERE task_id=?",
                                   (session, task_id))
                if terminal:
                    final_phase = terminal
            code = process.wait()
            if code and final_phase not in {"cancelled", "waiting_for_user"}:
                final_phase, event = "error", "nonzero_exit"
            elif final_phase:
                event = "harness_terminal_event"
            else:
                final_phase, event = "error", "missing_terminal_event"
    except (OSError, UnicodeError):
        final_phase, event = "error", "launch_io_error"
    with connect() as db:
        summary = {
            "done": "Финальное событие подтверждено",
            "cancelled": "Harness подтвердил отмену",
            "waiting_for_user": "Harness завершил процесс в ожидании ввода",
        }.get(final_phase, "Запуск завершился с ошибкой")
        verify_event(db, task_id, final_phase, time.time(), event, summary)


def export():
    def cell(value):
        return str(value if value is not None else "—").replace("|", r"\|").replace("\n", " ")
    lines = [
        "# Статусы задач",
        "",
        "| Задача | Исполнитель / хост | Session ID | Последний подтверждённый статус | Последняя проверка UTC | Безопасный способ обновления | Следующий шаг |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for task in cached():
        adapter = task["adapter"]
        method, next_step = {
            "manual": ("Native read_thread по ID после снятия паузы", "Дождаться снятия паузы"),
            "launch": ("check-statuses cached", "Проверить heartbeat или финальное событие"),
            "dispatcher": ("dispatch refresh; dispatch result", "Проверить локальный снимок"),
            "network": ("Подтверждение исходной сессии", "Отложено до снятия паузы"),
        }.get(adapter, ("check-statuses start --mode fixture", "Получить результат по poll ID"))
        status = f'{task["phase"]} · {task["summary"]}'
        if task["stale"]:
            status += " · проверка устарела или время неизвестно"
        lines.append("| " + " | ".join(map(cell, (
            task["title"], f'{task["harness"]} / {task["host_ref"]}', task["session_id"], status,
            task["checked_at"] or task["verified_at"], method, next_step,
        ))) + " |")
    return "\n".join(lines)


TOOLS = [
    {"name": "status", "description": "List cached states, enqueue a fixture/cached poll or read a poll result.",
     "inputSchema": {"type": "object", "additionalProperties": False, "properties": {
         "action": {"enum": ["list", "check", "result"]}, "mode": {"enum": ["cached", "fixture"]},
         "task_ids": {"type": "array", "items": {"type": "string"}, "maxItems": 10},
         "poll_id": {"type": "string"},
     }}},
    {"name": "submit", "description": "Accept a fixture task, or a live task with both server opt-in and explicit request.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["task_id", "harness"],
                     "properties": {"task_id": {"type": "string"}, "harness": {"type": "string"},
                                    "mode": {"enum": ["fixture", "live"]}, "prompt": {"type": "string"},
                                    "confirm_live": {"type": "boolean"}}}},
]


def rpc_call(name, args, allow_live):
    if not isinstance(args, dict):
        raise ValueError("arguments must be an object")
    if name == "status":
        action = args.get("action", "list")
        ids = args.get("task_ids", [])
        if not isinstance(ids, list) or not all(isinstance(item, str) for item in ids) or len(ids) > FANOUT:
            raise ValueError("invalid task_ids")
        if action == "list":
            return cached(ids)
        if action == "check":
            return poll_start(ids, args.get("mode", "cached"))
        if action == "result" and isinstance(args.get("poll_id"), str):
            return poll_result(args["poll_id"])
        raise ValueError("invalid status action")
    if name == "submit" and isinstance(args.get("harness"), str):
        return submit(args.get("task_id"), args["harness"], args.get("mode", "fixture"),
                      args.get("prompt"), allow_live and args.get("confirm_live") is True)
    raise ValueError("invalid tool request")


def mcp(allow_live):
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
                result = {"protocolVersion": version if isinstance(version, str) and version in versions else "2025-11-25",
                          "capabilities": {"tools": {}}, "serverInfo": {"name": "agent-status", "version": "1.0.0"}}
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS}
            elif method == "tools/call":
                try:
                    value = rpc_call(params.get("name"), params.get("arguments", {}), allow_live)
                    result = {"content": [{"type": "text", "text": json.dumps(value, ensure_ascii=False)}]}
                except (ValueError, sqlite3.Error):
                    result = {"content": [{"type": "text", "text": "Request rejected or registry busy"}],
                              "isError": True}
            else:
                error_code = -32601
                raise ValueError("method not found")
            reply = {"result": result}
        except ValueError as error:
            reply = {"error": {"code": error_code, "message": str(error)}}
        print(json.dumps({"jsonrpc": "2.0", "id": request_id, **reply}, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init")
    check = commands.add_parser("start")
    check.add_argument("ids", nargs="*")
    check.add_argument("--mode", choices=("fixture", "cached"), default="cached")
    commands.add_parser("result").add_argument("id")
    commands.add_parser("cached").add_argument("ids", nargs="*")
    commands.add_parser("export")
    monitored = commands.add_parser("track")
    monitored.add_argument("task_id")
    monitored.add_argument("harness", choices=tuple(TRACKED_HOSTS))
    monitored.add_argument("session_id")
    observation = commands.add_parser("record")
    observation.add_argument("task_id")
    observation.add_argument("phase", choices=PHASES)
    observation.add_argument("timestamp")
    start = commands.add_parser("submit")
    start.add_argument("task_id")
    start.add_argument("harness")
    start.add_argument("--live", action="store_true")
    commands.add_parser("mcp").add_argument("--allow-live", action="store_true")
    for name in ("_poll", "_fixture", "_launch"):
        commands.add_parser(name).add_argument("id")
    args = parser.parse_args()
    try:
        if getattr(args, "live", False) or getattr(args, "allow_live", False) or args.command=="_launch":
            raise ValueError("live launch disabled until trusted headless transport is verified")
        match args.command:
            case "init":
                initialize()
                return 0
            case "start":
                value = poll_start(args.ids, args.mode)
            case "result":
                value = poll_result(args.id)
            case "cached":
                value = cached(args.ids)
            case "export":
                print(export())
                return 0
            case "track":
                value = track(args.task_id, args.harness, args.session_id)
            case "record":
                value = record(args.task_id, args.phase, args.timestamp)
            case "submit":
                prompt = sys.stdin.buffer.read(1025).decode() if args.live else None
                value = submit(args.task_id, args.harness, "live" if args.live else "fixture", prompt, args.live)
            case "mcp":
                mcp(args.allow_live)
                return 0
            case "_poll":
                try:
                    poll_worker(args.id)
                except Exception:
                    finish_poll(args.id, "worker_error")
                return 0
            case "_fixture":
                return fixture(args.id)
            case "_launch":
                launch_worker(args.id)
                return 0
        print(json.dumps(value, ensure_ascii=False))
        return 0
    except (ValueError, OSError, sqlite3.Error) as error:
        parser.exit(2, f"{error}\n")


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main())
