"""Изолированный офлайн smoke-тест Этапа 3: вложенные read-only консультанты глубины 1.

Проверяет:
1. Миграцию БД (таблица consultations + колонки dispatch.depth, dispatch.parent_task_id).
2. Правило разных семейств моделей (claude↔astra/neon, astra↔claude/neon, neon↔claude/astra).
3. Технический запрет depth >= 1 (consult_depth_exceeded + отсутствие брокера в dialogue.work).
4. Профили запуска (strictly read-only ephemeral) для claude, astra, neon.
5. Валидацию context_files (no symlink escape, лимит 256KB) и материалы вне БД.
6. Лимиты: max_consults_per_task=5, max_concurrent_consults=2, consult_timeout_s.
7. Файловый IPC-брокер (Вариант A) в dialogue.work и тонкую MCP-обёртку dispatch-consult (Вариант C).
8. Отображение счётчика и списка консультаций в read, lifecycle и consult list.

Живую БД statuses.sqlite не трогает (работает только в tmp, без платных вызовов).
Запуск: python3 -B smoke_consult.py
"""
import concurrent.futures
import importlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

CLI = str(Path(__file__).with_name("dispatch").resolve())


def cli(*args, env=None, payload=None, ok=True):
    result = subprocess.run(
        [CLI, *args],
        input=json.dumps(payload) if payload is not None else "",
        capture_output=True,
        text=True,
        timeout=20,
        env=env,
    )
    if not ok:
        assert result.returncode != 0, f"expected failure for {args}, got stdout={result.stdout!r}"
        return result.stderr
    assert result.returncode == 0, f"command failed {args}: stderr={result.stderr!r}"
    return json.loads(result.stdout) if result.stdout.strip() else None


FAKE_CONSULTANT = r"""
import json, os, sys, time

preset = sys.argv[1]
mode = sys.argv[2]
raw_in = sys.stdin.read()

# Verify depth=1 marker is set and IPC dir is stripped
assert os.environ.get("AGENT_STATUS_CONSULT_DEPTH") == "1", os.environ.get("AGENT_STATUS_CONSULT_DEPTH")
assert "AGENT_STATUS_CONSULT_DIR" not in os.environ

if mode == "sleep":
    time.sleep(5)
    sys.exit(0)
if mode == "slow":
    time.sleep(0.6)
if mode == "fail":
    sys.exit(2)

if preset == "claude":
    ev = json.loads(raw_in.strip())
    q = ev["message"]["content"][0]["text"]
    ans = f"[claude-consult] len={len(q)}"
    print(json.dumps({"type": "system", "subtype": "init", "model": "claude-opus-5-5"}), flush=True)
    print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": ans, "modelUsage": {"claude-opus-5-5": {}}}), flush=True)
elif preset == "neon":
    ev = json.loads(raw_in.strip())
    q = ev["message"]["content"]
    ans = f"[neon-consult] len={len(q)}"
    print(json.dumps({"event": "init", "model": "gemini-4-neon-medium"}), flush=True)
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": ans, "model": "gemini-4-neon-medium"}}), flush=True)
elif preset == "astra":
    ans = f"[astra-consult] len={len(raw_in.strip())}"
    print(json.dumps({"type": "thread.started", "model": "gpt-6.2-astra"}), flush=True)
    print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": ans}}), flush=True)
    print(json.dumps({"type": "turn.completed"}), flush=True)
"""


FAKE_NEON_WORKER = r"""
import json, os, pathlib, sys, time, uuid

folder = pathlib.Path(sys.argv[1])
mode = sys.argv[2]
conv_id = str(uuid.uuid4())

for line in sys.stdin:
    ev = json.loads(line)
    print(json.dumps({"event": "init", "conversation_id": conv_id, "model": "gemini-4-neon-medium"}), flush=True)
    if mode == "ipc_consult":
        cdir = folder / ".dispatch" / "consult"
        cdir.mkdir(parents=True, exist_ok=True)
        req_id = "worker-" + uuid.uuid4().hex[:8]
        tmp = cdir / f".tmp-{req_id}"
        req = cdir / f"req-{req_id}.json"
        res = cdir / f"res-{req_id}.json"
        tmp.write_text(json.dumps({
            "target_preset": "claude",
            "question": "Check architecture edge case",
            "context_files": ["notes.txt"],
        }), encoding="utf-8")
        os.replace(tmp, req)
        deadline = time.monotonic() + 8.0
        got = None
        while time.monotonic() < deadline:
            if res.is_file():
                got = json.loads(res.read_text(encoding="utf-8"))
                break
            time.sleep(0.05)
        assert got and got.get("ok"), f"IPC consult failed: {got}"
        reply = f"worker_got:{got['answer']}"
    elif mode == "depth1_probe":
        cdir = folder / ".dispatch" / "consult"
        cdir.mkdir(parents=True, exist_ok=True)
        req = cdir / "req-depth1probe.json"
        res = cdir / "res-depth1probe.json"
        req.write_text(json.dumps({"target_preset": "claude", "question": "Should not be served"}), encoding="utf-8")
        time.sleep(0.6)
        reply = "no_broker" if not res.exists() else "BROKER_LEAKED"
    elif mode == "wait_mcp":
        # Stay busy until marker file appears so external MCP client can talk to host broker
        marker = folder / ".mcp_done"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not marker.exists():
            time.sleep(0.05)
        reply = "mcp_wait_done"
    else:
        reply = "ok"
    print(json.dumps({"event": "result", "result": {"conversation_id": conv_id, "status": "SUCCESS", "response": reply}}), flush=True)
    break
"""


def smoke(root: Path):
    db_path = (root / "consult-test.sqlite").resolve()
    assert str(db_path).startswith(str(root.resolve()))
    assert "statuses.sqlite" not in str(db_path)

    os.environ["AGENT_STATUS_DB"] = str(db_path)
    os.environ["AGENT_STATUS_PROJECTS_ROOT"] = str((root / "projects").resolve())
    os.environ["DISPATCH_NO_SUPERVISOR"] = "1"
    env = dict(os.environ)

    # 1. Миграция старой БД без consultations и без dispatch.depth / dispatch.parent_task_id
    with sqlite3.connect(db_path) as db:
        db.executescript(
            """
            CREATE TABLE tasks (
                task_id TEXT PRIMARY KEY, harness TEXT NOT NULL, host_ref TEXT NOT NULL,
                session_id TEXT, title TEXT NOT NULL, adapter TEXT NOT NULL,
                phase TEXT NOT NULL, summary TEXT NOT NULL, verified_at REAL, verified_event TEXT,
                checked_at REAL, heartbeat REAL, timeout_s REAL NOT NULL DEFAULT 1.5,
                retries INTEGER NOT NULL DEFAULT 0, last_probe TEXT,
                probe_sequence INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL
            );
            CREATE TABLE dispatch (
                task_id TEXT PRIMARY KEY REFERENCES tasks, run_id TEXT UNIQUE NOT NULL, fingerprint TEXT,
                brief TEXT, requested_model TEXT, effort TEXT, actual_model TEXT, actual_effort TEXT,
                folder TEXT, source TEXT, staged_hash TEXT, refs TEXT NOT NULL DEFAULT '[]',
                last_answer TEXT, archived INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0,
                generation INTEGER NOT NULL DEFAULT 0, remote_seq INTEGER NOT NULL DEFAULT 0,
                waiting_reason TEXT, request_id TEXT, blocked_step TEXT, cancel_token TEXT, cancel_requested INTEGER DEFAULT 0
            );
            """
        )

    cli("init", env=env)
    cli("init", env=env)

    with sqlite3.connect(db_path) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "consultations" in tables, tables
        ccols = {r[1] for r in db.execute("PRAGMA table_info(consultations)")}
        expected_ccols = {
            "consult_id", "parent_task_id", "parent_run_id", "caller_preset", "target_preset",
            "actual_model", "depth", "status", "question_sha256", "context_files",
            "answer_bytes", "duration_s", "created", "finished", "error",
        }
        assert expected_ccols.issubset(ccols), f"missing columns: {expected_ccols - ccols}"
        dcols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
        assert "depth" in dcols and "parent_task_id" in dcols, dcols

    import registry as old
    import dispatcher as d
    import dialogue
    import lifecycle
    import consult

    importlib.reload(old)
    importlib.reload(d)
    importlib.reload(dialogue)
    importlib.reload(lifecycle)
    importlib.reload(consult)

    # Подготовим рабочую папку и тестовые файлы
    work_dir = (root / "workspace").resolve()
    work_dir.mkdir(parents=True)
    (work_dir / "notes.txt").write_text("important architecture note\n", encoding="utf-8")
    (work_dir / "big.bin").write_bytes(b"x" * (consult.MAX_CONTEXT_BYTES + 10))
    outside_file = (root / "secret.txt").resolve()
    outside_file.write_text("outside secret\n", encoding="utf-8")
    (work_dir / "escape_link.txt").symlink_to(outside_file)

    fake_consult_py = (root / "fake_consultant.py").resolve()
    fake_consult_py.write_text(FAKE_CONSULTANT, encoding="utf-8")
    fake_worker_py = (root / "fake_neon_worker.py").resolve()
    fake_worker_py.write_text(FAKE_NEON_WORKER, encoding="utf-8")

    cli("trust-root", "mac", str(work_dir), env=env)

    # 2. Проверка семейств моделей
    for same in ("claude", "astra", "neon"):
        try:
            consult.check_family_pair(same, same)
            raise AssertionError(f"same family {same}->{same} was allowed")
        except ValueError as exc:
            assert str(exc) == "same_model_family", exc

    for a, b in (("claude", "astra"), ("claude", "neon"), ("astra", "claude"), ("astra", "neon"), ("neon", "claude"), ("neon", "astra")):
        fa, fb = consult.check_family_pair(a, b)
        assert fa != fb

    # 3. Проверка строго read-only ephemeral профилей запуска
    c_argv, c_cwd = consult.build_consult_command("claude", work_dir)
    assert c_cwd == str(work_dir)
    assert "--permission-mode" in c_argv and "plan" in c_argv
    assert "--safe-mode" in c_argv and "--restricted" in c_argv and "--strict-mcp-config" in c_argv
    assert "--no-session-persistence" in c_argv and "--disable-slash-commands" in c_argv
    assert "--dangerously-skip-permissions" not in c_argv

    a_argv, a_cwd = consult.build_consult_command("astra", work_dir)
    assert a_cwd == str(work_dir)
    assert "exec" in a_argv and "--ephemeral" in a_argv and "--sandbox" in a_argv and "read-only" in a_argv
    assert "--ask-for-approval" in a_argv and "never" in a_argv

    n_argv, n_cwd = consult.build_consult_command("neon", work_dir)
    assert n_cwd == str(work_dir)
    assert "--sandbox" in n_argv and "--mode" in n_argv and "plan" in n_argv
    n_settings = json.loads(n_argv[n_argv.index("--settings") + 1])
    assert n_settings["agentMode"] == "plan" and n_settings["allowNonWorkspaceAccess"] is False
    deny = set(n_settings["permissions"]["deny"])
    assert {"command(*)", "write_file(*)", "edit_file(*)", "mcp(*)", "unsandboxed(*)"}.issubset(deny)

    # 4. Проверка валидации context_files (symlink escape, .., >256KB)
    rels, entries = consult.validate_context_files(work_dir, ["notes.txt"])
    assert rels == ["notes.txt"] and len(entries) == 1
    for bad in (["../secret.txt"], ["escape_link.txt"]):
        try:
            consult.validate_context_files(work_dir, bad)
            raise AssertionError(f"escape allowed: {bad}")
        except ValueError as exc:
            assert str(exc) == "consult_context_escape", exc
    try:
        consult.validate_context_files(work_dir, ["big.bin"])
        raise AssertionError("oversized context allowed")
    except ValueError as exc:
        assert str(exc) == "consult_context_too_large", exc

    # Создаём родительские карточки (neon и claude)
    t_neon = d.create(title="Neon Parent", brief="Main task", preset="neon", host="mac", folder=str(work_dir), task_id="parent-neon")
    t_claude = d.create(title="Claude Parent", brief="Main task 2", preset="claude", host="mac", folder=str(work_dir), task_id="parent-claude")

    # 5. Полный прогон stub-драйвера по всем 3 пресетам + материалы вне БД
    def stub_cmd(preset, folder, mode="ok"):
        return [sys.executable, "-B", str(fake_consult_py), preset, mode], str(Path(folder).resolve())

    with patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "ok")):
        r1 = consult.run_consultation(t_neon["task_id"], "claude", "Audit design", context_files=["notes.txt"])
        assert r1["ok"] and r1["status"] == "done" and r1["depth"] == 1
        assert r1["actual_model"] == "claude-opus-5-5" and r1["answer"].startswith("[claude-consult]")
        mat1 = Path(r1["materials_dir"])
        assert (mat1 / "request.json").is_file() and (mat1 / "response.md").is_file()
        assert (mat1 / "response.md").read_text(encoding="utf-8") == r1["answer"]
        assert mat1.parent.name == "consultations"

        r2 = consult.run_consultation(t_neon["task_id"], "astra", "Review SQL", context_files=["notes.txt"])
        assert r2["ok"] and r2["actual_model"] == "gpt-6.2-astra" and r2["answer"].startswith("[astra-consult]")

        r3 = consult.run_consultation(t_claude["task_id"], "neon", "Check UI plan")
        assert r3["ok"] and r3["actual_model"] == "gemini-4-neon-medium" and r3["answer"].startswith("[neon-consult]")

        # Самоконсультация через run_consultation отклоняется
        try:
            consult.run_consultation(t_neon["task_id"], "neon", "Self ask")
            raise AssertionError("self-consultation allowed")
        except ValueError as exc:
            assert str(exc) == "same_model_family", exc

    # 6. Таймаут консультанта (consult_timeout_s)
    with patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "sleep")):
        rt = consult.run_consultation(t_neon["task_id"], "claude", "Slow question", timeout_s=0.5)
        assert not rt["ok"] and rt["status"] == "timeout" and rt["error"] == "consult_timeout"

    # 7. Конкурентный лимит (max_concurrent_consults = 2) и общий лимит (max_consults_per_task = 5)
    # У t_neon уже 3 записи (r1, r2, rt). Запускаем 2 одновременных (4-я и 5-я) + 1 сверх конкурентного лимита.
    with patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "slow")):
        results = {}
        errors = {}

        def worker_call(name):
            try:
                results[name] = consult.run_consultation(t_neon["task_id"], "claude", f"Concurrent {name}")
            except ValueError as exc:
                errors[name] = str(exc)

        th1 = threading.Thread(target=worker_call, args=("c1",))
        th2 = threading.Thread(target=worker_call, args=("c2",))
        th1.start()
        th2.start()
        time.sleep(0.15)
        # 3-я одновременная должна получить consult_concurrency_exceeded (или consult_limit_exceeded)
        try:
            consult.run_consultation(t_neon["task_id"], "astra", "Third concurrent")
            raise AssertionError("3rd concurrent consult was allowed")
        except ValueError as exc:
            assert str(exc) in ("consult_concurrency_exceeded", "consult_limit_exceeded"), exc
        th1.join(timeout=5)
        th2.join(timeout=5)
        assert results.get("c1", {}).get("ok") and results.get("c2", {}).get("ok"), (results, errors)

    # Теперь у t_neon ровно 5 консультаций; 6-я обязана получить consult_limit_exceeded
    with patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "ok")):
        try:
            consult.run_consultation(t_neon["task_id"], "claude", "Sixth consult")
            raise AssertionError("6th consult was allowed")
        except ValueError as exc:
            assert str(exc) == "consult_limit_exceeded", exc

    # 8. Отражение в read, lifecycle и CLI consult list
    card_read = cli("read", t_neon["task_id"], env=env)
    assert card_read["depth"] == 0 and card_read["parent_task_id"] is None
    assert card_read["consultations_count"] == 5, card_read["consultations_count"]
    assert len(card_read["consultations"]) == 5
    assert card_read["lifecycle"]["consultations_count"] == 5

    card_lc = cli("lifecycle", t_neon["task_id"], env=env)
    assert card_lc["consultations_count"] == 5 and len(card_lc["consultations"]) == 5

    clist = cli("consult", "list", t_neon["task_id"], env=env)
    assert clist["count"] == 5 and clist["done"] == 4 and clist["failed"] == 1

    # 9. Технический запрет depth >= 1 (БД + ConsultBroker + env + dialogue.work без брокера)
    t_d1 = d.create(title="Depth1 Task", brief="Subtask", preset="neon", host="mac", folder=str(work_dir), task_id="depth1-task")
    with old.connect() as db:
        db.execute("UPDATE dispatch SET depth=1, parent_task_id=? WHERE task_id=?", (t_neon["task_id"], t_d1["task_id"]))
    try:
        consult.run_consultation(t_d1["task_id"], "claude", "Nested ask")
        raise AssertionError("depth=1 consultation allowed")
    except ValueError as exc:
        assert str(exc) == "consult_depth_exceeded", exc

    try:
        consult.ConsultBroker({"task_id": t_d1["task_id"], "run_id": t_d1["run_id"], "folder": str(work_dir), "depth": 1})
        raise AssertionError("ConsultBroker started for depth=1")
    except ValueError as exc:
        assert str(exc) == "consult_depth_exceeded", exc

    # Запускаем dialogue.work() для depth=1 и убеждаемся, что брокер не запускается
    with patch.object(subprocess, "Popen", return_value=SimpleNamespace()):
        dialogue.start(t_d1["task_id"], t_d1["run_id"])
    with patch.object(dialogue, "command", return_value=([sys.executable, "-B", str(fake_worker_py), str(work_dir), "depth1_probe"], str(work_dir))):
        dialogue.work(t_d1["task_id"], t_d1["run_id"])
    j_d1 = dialogue.journal(t_d1["task_id"])
    assert j_d1["messages"][0]["answer"] == "no_broker", j_d1

    # 10. Файловый IPC-брокер (Вариант A) внутри dialogue.work() для depth == 0
    work_dir_ipc = (root / "workspace-ipc").resolve()
    work_dir_ipc.mkdir(parents=True)
    (work_dir_ipc / "notes.txt").write_text("ipc context payload\n", encoding="utf-8")
    cli("trust-root", "mac", str(work_dir_ipc), env=env)

    t_ipc = d.create(title="IPC Neon", brief="Do IPC consult", preset="neon", host="mac", folder=str(work_dir_ipc), task_id="ipc-neon")
    with patch.object(subprocess, "Popen", return_value=SimpleNamespace()):
        dialogue.start(t_ipc["task_id"], t_ipc["run_id"])

    with patch.object(dialogue, "command", return_value=([sys.executable, "-B", str(fake_worker_py), str(work_dir_ipc), "ipc_consult"], str(work_dir_ipc))), \
         patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "ok")):
        dialogue.work(t_ipc["task_id"], t_ipc["run_id"])

    j_ipc = dialogue.journal(t_ipc["task_id"])
    assert j_ipc["messages"][0]["answer"].startswith("worker_got:[claude-consult]"), j_ipc
    ipc_read = cli("read", t_ipc["task_id"], env=env)
    assert ipc_read["consultations_count"] == 1 and ipc_read["consultations"][0]["target_preset"] == "claude"

    # 11. Тонкая MCP-обёртка dispatch-consult (Вариант C) поверх файлового IPC брокера
    work_dir_mcp = (root / "workspace-mcp").resolve()
    work_dir_mcp.mkdir(parents=True)
    (work_dir_mcp / "notes.txt").write_text("mcp context payload\n", encoding="utf-8")
    cli("trust-root", "mac", str(work_dir_mcp), env=env)

    t_mcp = d.create(title="MCP Neon", brief="Wait for MCP consult", preset="neon", host="mac", folder=str(work_dir_mcp), task_id="mcp-neon")
    with patch.object(subprocess, "Popen", return_value=SimpleNamespace()):
        dialogue.start(t_mcp["task_id"], t_mcp["run_id"])

    with patch.object(dialogue, "command", return_value=([sys.executable, "-B", str(fake_worker_py), str(work_dir_mcp), "wait_mcp"], str(work_dir_mcp))), \
         patch.object(consult, "build_consult_command", side_effect=lambda p, f: stub_cmd(p, f, "ok")), \
         concurrent.futures.ThreadPoolExecutor(1) as pool:
        fut = pool.submit(dialogue.work, t_mcp["task_id"], t_mcp["run_id"])
        consult_dir = work_dir_mcp / ".dispatch" / "consult"
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not consult_dir.is_dir():
            time.sleep(0.05)
        assert consult_dir.is_dir(), "broker did not create .dispatch/consult"

        with subprocess.Popen(
            [CLI, "consult", "mcp", "--consult-dir", str(consult_dir)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env=env,
        ) as mcp_proc:
            def mcp_rpc(method, params=None, req_id=1):
                msg = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}
                mcp_proc.stdin.write(json.dumps(msg) + "\n")
                mcp_proc.stdin.flush()
                return json.loads(mcp_proc.stdout.readline())

            init_r = mcp_rpc("initialize", {"protocolVersion": "2025-11-25"}, 1)
            assert init_r["result"]["serverInfo"]["name"] == "dispatch-consult"
            tools_r = mcp_rpc("tools/list", {}, 2)
            assert [t["name"] for t in tools_r["result"]["tools"]] == ["consult"]

            call_ok = mcp_rpc("tools/call", {
                "name": "consult",
                "arguments": {"target_preset": "astra", "question": "MCP check", "context_files": ["notes.txt"]},
            }, 3)
            assert not call_ok["result"].get("isError"), call_ok
            body = json.loads(call_ok["result"]["content"][0]["text"])
            assert body["ok"] and body["answer"].startswith("[astra-consult]")

            call_same = mcp_rpc("tools/call", {
                "name": "consult",
                "arguments": {"target_preset": "neon", "question": "Self MCP check"},
            }, 4)
            assert call_same["result"].get("isError") is True, call_same
            body_err = json.loads(call_same["result"]["content"][0]["text"])
            assert body_err["error"] == "same_model_family"

            mcp_proc.stdin.close()
            assert mcp_proc.wait(timeout=3) == 0

        (work_dir_mcp / ".mcp_done").write_text("1", encoding="utf-8")
        fut.result(timeout=8)

    mcp_read = cli("read", t_mcp["task_id"], env=env)
    assert mcp_read["consultations_count"] == 1 and mcp_read["consultations"][0]["target_preset"] == "astra"

    print("PASS smoke_consult: schema migration, cross-family rules, depth>=1 block, read-only profiles, context validation, limits/timeout, IPC broker (A), MCP wrapper (C), read/lifecycle visibility")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        smoke(Path(tmp).resolve())
