"""Изолированный офлайн smoke-тест Этапа 2: одна папка на проект без git worktrees.

Проверяет folder_leases, матрицу совместимости, FIFO-очередь, защиту правок оператора
(SCOPE_RULE, dirty_scope, scope_violation, ручной щит lock/unlock и .dispatch/human.lock)
и адаптацию completion.py, restart.py, supervisor.py.
Живую БД statuses.sqlite не трогает (работает только в tmp).
Запуск: python3 -B smoke_leases.py
"""
import importlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest.mock as mock

CLI = str(Path(__file__).with_name("dispatch").resolve())


def cli(*args, env=None, payload=None, ok=True):
    result = subprocess.run(
        [CLI, *args],
        input=json.dumps(payload) if payload is not None else "",
        capture_output=True,
        text=True,
        timeout=15,
        env=env,
    )
    if not ok:
        assert result.returncode != 0, f"expected failure for {args}, got stdout={result.stdout!r}"
        return result.stderr
    assert result.returncode == 0, f"command failed {args}: stderr={result.stderr!r}"
    return json.loads(result.stdout) if result.stdout.strip() else None


def git(cwd, *args):
    r = subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True)
    return r.stdout


def smoke(root: Path):
    db_path = (root / "leases-test.sqlite").resolve()
    projects_root = (root / "projects-root").resolve()
    assert str(db_path).startswith(str(root.resolve()))
    assert "statuses.sqlite" not in str(db_path)

    os.environ["AGENT_STATUS_DB"] = str(db_path)
    os.environ["AGENT_STATUS_PROJECTS_ROOT"] = str(projects_root)
    os.environ["DISPATCH_NO_SUPERVISOR"] = "1"
    env = dict(os.environ)

    # 1. Миграция существующей БД без folder_leases и без новых колонок dispatch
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
        assert "folder_leases" in tables, tables
        lcols = {r[1] for r in db.execute("PRAGMA table_info(folder_leases)")}
        for col in ("lease_id", "folder", "task_id", "run_id", "write_mode", "owned_paths", "shared_locks", "state", "created", "acquired_at"):
            assert col in lcols, f"missing column {col} in folder_leases: {lcols}"
        dcols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
        for col in ("write_mode", "owned_paths", "shared_locks", "allow_dirty"):
            assert col in dcols, f"missing column {col} in dispatch: {dcols}"

    # Импортируем модули уже с выставленным AGENT_STATUS_DB
    import registry as old
    import dispatcher as d
    import dialogue
    import lifecycle
    import completion
    import restart
    import supervisor

    importlib.reload(old)
    importlib.reload(d)
    importlib.reload(dialogue)
    importlib.reload(lifecycle)
    importlib.reload(completion)
    importlib.reload(restart)
    importlib.reload(supervisor)

    # 2. Создаём проект с git-репозиторием и структурой папок
    proj = cli("project", "create", "shared-app", "--title", "Shared App", "--init-git", env=env)
    app_dir = Path(proj["root_path"]).resolve()
    (app_dir / "src" / "ui").mkdir(parents=True)
    (app_dir / "src" / "api").mkdir(parents=True)
    (app_dir / "src" / "ui" / "view.py").write_text("ui = 1\n")
    (app_dir / "src" / "api" / "handler.py").write_text("api = 1\n")
    (app_dir / "README.md").write_text("# Shared App\n")
    git(app_dir, "config", "user.email", "smoke@local")
    git(app_dir, "config", "user.name", "Smoke")
    git(app_dir, "add", ".")
    git(app_dir, "commit", "-m", "init")

    # 3. Валидация параметров write_mode / owned_paths / shared_locks
    for bad in (
        dict(write_mode="bogus"),
        dict(write_mode="read_only", owned_paths=["src/ui"]),
        dict(write_mode="scoped_write", owned_paths=[]),
        dict(write_mode="scoped_write", owned_paths=["../escape"]),
        dict(write_mode="scoped_write", owned_paths=["/etc/passwd"]),
        dict(write_mode="exclusive", owned_paths=["src/ui"]),
        dict(write_mode="scoped_write", owned_paths=["src/ui"], shared_locks=["bad lock!"]),
    ):
        try:
            d.normalize_lease_spec(**bad)
            raise AssertionError(f"expected ValueError for {bad}")
        except ValueError:
            pass

    # 4. Матрица совместимости (MECE)
    f = str(app_dir)
    ro = dict(folder=f, write_mode="read_only", owned_paths=[], shared_locks=[])
    sw_ui = dict(folder=f, write_mode="scoped_write", owned_paths=["src/ui"], shared_locks=[])
    sw_ui_sub = dict(folder=f, write_mode="scoped_write", owned_paths=["src/ui/view.py"], shared_locks=[])
    sw_api = dict(folder=f, write_mode="scoped_write", owned_paths=["src/api"], shared_locks=[])
    sw_ui_bld = dict(folder=f, write_mode="scoped_write", owned_paths=["src/ui"], shared_locks=["build"])
    sw_api_bld = dict(folder=f, write_mode="scoped_write", owned_paths=["src/api"], shared_locks=["build"])
    ex = dict(folder=f, write_mode="exclusive", owned_paths=["."], shared_locks=[])

    assert not d.leases_conflict(ro, ro)
    assert not d.leases_conflict(ro, sw_ui)
    assert not d.leases_conflict(sw_ui, ro)
    assert not d.leases_conflict(ro, ex, strict_read_isolation=False)
    assert d.leases_conflict(ro, ex, strict_read_isolation=True)
    assert not d.leases_conflict(ex, ro, strict_read_isolation=False)
    assert d.leases_conflict(ex, ro, strict_read_isolation=True)
    assert not d.leases_conflict(sw_ui, sw_api)
    assert d.leases_conflict(sw_ui, sw_ui_sub)
    assert d.leases_conflict(sw_ui_sub, sw_ui)
    assert d.leases_conflict(sw_ui_bld, sw_api_bld)
    assert d.leases_conflict(sw_ui, ex)
    assert d.leases_conflict(ex, sw_ui)
    assert d.leases_conflict(ex, ex)

    # 5. Атомарный захват и FIFO-очередь (без реального запуска харнессов — мокаем Popen)
    spawned = []
    real_popen = subprocess.Popen

    def fake_popen(argv, **kwargs):
        if isinstance(argv, (list, tuple)) and "_conversation" in argv:
            spawned.append(argv)
            m = mock.MagicMock()
            m.pid = 99000 + len(spawned)
            return m
        return real_popen(argv, **kwargs)

    with mock.patch("subprocess.Popen", side_effect=fake_popen):
        c_ui = d.create("UI task", "Edit UI", "claude", "mac", project_id="shared-app",
                        write_mode="scoped_write", owned_paths=["src/ui"], shared_locks=["ui-gen"])
        c_api = d.create("API task", "Edit API", "astra", "mac", project_id="shared-app",
                         write_mode="scoped_write", owned_paths=["src/api"])
        c_ro = d.create("RO audit", "Read only audit", "neon", "mac", project_id="shared-app",
                        write_mode="read_only")
        c_ui2 = d.create("UI sub task", "Edit UI sub", "claude", "mac", project_id="shared-app",
                         write_mode="scoped_write", owned_paths=["src/ui/view.py"])
        c_lock_conflict = d.create("Shared lock conflict", "Uses ui-gen", "claude", "mac", project_id="shared-app",
                                   write_mode="scoped_write", owned_paths=["README.md"], shared_locks=["ui-gen"])
        c_ex = d.create("Exclusive task", "Refactor all", "claude", "mac", project_id="shared-app")  # default exclusive

        r_ui = dialogue.start(c_ui["task_id"], c_ui["run_id"], work_folder=f)
        r_api = dialogue.start(c_api["task_id"], c_api["run_id"], work_folder=f)
        r_ro = dialogue.start(c_ro["task_id"], c_ro["run_id"], work_folder=f)
        assert r_ui["state"] == "starting", r_ui
        assert r_api["state"] == "starting", r_api
        assert r_ro["state"] == "starting", r_ro

        # Конфликтующие уходят в FIFO-очередь
        r_ui2 = dialogue.start(c_ui2["task_id"], c_ui2["run_id"], work_folder=f)
        assert r_ui2["state"] == "queued", r_ui2
        assert r_ui2["waiting_reason"] == f"folder_lock:{c_ui['task_id']}", r_ui2

        r_sl = dialogue.start(c_lock_conflict["task_id"], c_lock_conflict["run_id"], work_folder=f)
        assert r_sl["state"] == "queued", r_sl
        assert r_sl["waiting_reason"] == f"folder_lock:{c_ui['task_id']}", r_sl

        r_ex = dialogue.start(c_ex["task_id"], c_ex["run_id"], work_folder=f)
        assert r_ex["state"] == "queued", r_ex
        assert r_ex["waiting_reason"].startswith("folder_lock:"), r_ex

        # Проверяем lifecycle для queued-карточки
        lc_ui2 = lifecycle.board(c_ui2["task_id"])
        assert lc_ui2["phase"] == "queued"
        assert lc_ui2["user_state"] == "заблокирована"
        assert any("folder_lock:" in fl for fl in lc_ui2["flags"]), lc_ui2["flags"]
        assert lc_ui2["lease"]["state"] == "queued"

        # Освобождаем c_ui → должны пробудиться ОБЕ непересекающиеся queued-задачи c_ui2 и c_lock_conflict (FIFO!),
        # а c_ex остаётся в очереди (конфликтует с c_api, c_ui2, c_lock_conflict)
        rel_ui = d.release_lock(c_ui["task_id"])
        assert rel_ui["released"] is True
        woken_ids = [w["task_id"] for w in rel_ui["woken"]]
        assert woken_ids == [c_ui2["task_id"], c_lock_conflict["task_id"]], woken_ids

        # Проверяем, что c_ex всё ещё в очереди
        with old.connect() as db:
            ex_row = d.get(db, c_ex["task_id"])
            assert ex_row["phase"] == "queued"

        # Освобождаем c_api, c_ui2, c_lock_conflict → пробуждается c_ex (c_ro read_only не мешает!)
        d.release_lock(c_api["task_id"])
        d.release_lock(c_ui2["task_id"])
        rel_last = d.release_lock(c_lock_conflict["task_id"])
        assert [w["task_id"] for w in rel_last["woken"]] == [c_ex["task_id"]], rel_last
        d.release_lock(c_ex["task_id"])
        d.release_lock(c_ro["task_id"])

    # 6. Защита правок оператора: SCOPE_RULE
    rule_ro = dialogue.build_scope_rule("read_only")
    rule_sw = dialogue.build_scope_rule("scoped_write", ["src/ui"], ["build"])
    rule_ex = dialogue.build_scope_rule("exclusive")
    assert "read_only" in rule_ro and "git checkout/reset/stash/clean" in rule_ro
    assert "src/ui" in rule_sw and "build" in rule_sw and "git checkout/reset/stash/clean" in rule_sw
    assert "exclusive" in rule_ex and "git checkout/reset/stash/clean" in rule_ex

    # Проверяем, что SCOPE_RULE попадает в аргументы Claude work_profile
    argv, _cwd = dialogue.command({
        "harness": "claude", "host_ref": "mac", "folder": f, "run_id": c_ui["run_id"],
        "work_profile": True, "scope_rule": rule_sw,
    })
    assert "--append-system-prompt" in argv
    sys_prompt = argv[argv.index("--append-system-prompt") + 1]
    assert "src/ui" in sys_prompt and "ПРАВИЛО ОБЛАСТИ ЗАПИСИ" in sys_prompt

    # 7. Защита правок оператора: baseline_dirty -> dirty_scope
    (app_dir / "src" / "ui" / "view.py").write_text("ui = 2  # Alex edit\n")
    with mock.patch("subprocess.Popen", side_effect=fake_popen):
        c_dirty = d.create("Dirty UI", "Touch UI", "claude", "mac", project_id="shared-app",
                           write_mode="scoped_write", owned_paths=["src/ui"])
        r_dirty = dialogue.start(c_dirty["task_id"], c_dirty["run_id"], work_folder=f)
        assert r_dirty["state"] == "blocked" and r_dirty["reason"] == "dirty_scope", r_dirty
        assert "src/ui/view.py" in r_dirty["dirty_files"], r_dirty

        lc_dirty = lifecycle.board(c_dirty["task_id"])
        assert any("dirty_scope" in fl for fl in lc_dirty["flags"]), lc_dirty["flags"]

        # Параллельная задача в чистом src/api стартует без блокера!
        c_clean_api = d.create("Clean API", "Touch API", "claude", "mac", project_id="shared-app",
                               write_mode="scoped_write", owned_paths=["src/api"])
        r_clean = dialogue.start(c_clean_api["task_id"], c_clean_api["run_id"], work_folder=f)
        assert r_clean["state"] == "starting", r_clean

        # Повторный старт c_dirty с allow_dirty=True проходит!
        r_dirty_ok = dialogue.start(c_dirty["task_id"], c_dirty["run_id"], work_folder=f, allow_dirty=True)
        assert r_dirty_ok["state"] == "starting", r_dirty_ok

        # 8. Детекция scope_violation после хода + блок автовыдачи в completion.py
        before_snap = d.snapshot_folder_state(f)
        before_git = set(d.git_dirty_files(f))
        # Правка внутри owned_paths соседа (src/api) НЕ должна обвинять c_dirty
        (app_dir / "src" / "api" / "handler.py").write_text("api = 2\n")
        task_dirty = dict(task_id=c_dirty["task_id"], run_id=c_dirty["run_id"], folder=f,
                          write_mode="scoped_write", owned_paths=["src/ui"])
        v_none = dialogue.detect_scope_violation(task_dirty, "m1", before_snap, before_git)
        assert v_none is None, f"neighbor edit should not trigger violation: {v_none}"

        # А правка вне owned_paths всех активных карточек (README.md) -> scope_violation!
        (app_dir / "README.md").write_text("# Unauthorized edit\n")
        v_hit = dialogue.detect_scope_violation(task_dirty, "m2", before_snap, before_git)
        assert v_hit is not None and "README.md" in v_hit["files"], v_hit

        lc_viol = lifecycle.board(c_dirty["task_id"])
        assert any("scope_violation" in fl for fl in lc_viol["flags"]), lc_viol["flags"]
        assert "README.md" in lc_viol["scope_violation"]["files"]

        # 9. Адаптация completion.py: shared_with разрешает owned_paths, но scope_violation блокирует автовыдачу
        # Проверим roots для c_clean_api (непересекающиеся owned_paths=["src/api"] в общей папке!)
        with old.connect() as db:
            # Закроем старые карточки кроме c_dirty и c_clean_api, чтобы их shared_with был только друг с другом
            for cid in (c_ui, c_api, c_ro, c_ui2, c_lock_conflict, c_ex):
                db.execute("UPDATE dispatch SET archived=1 WHERE task_id=?", (cid["task_id"],))
            api_roots = completion.roots(db, c_clean_api["task_id"])
            assert (app_dir / "src" / "api").resolve() in api_roots, api_roots
            assert app_dir.resolve() not in api_roots, api_roots

        # Артефакт внутри src/api проходит регистрацию, а вне src/api — отклоняется!
        skel_api = completion.skeleton(c_clean_api["task_id"])
        skel_api["summary"] = "API updated"
        skel_api["artifacts"] = [{"path": str(app_dir / "src" / "api" / "handler.py"), "kind": "file"}]
        reg_ok = completion.register(skel_api, "smoke")
        assert reg_ok["outcome"] == "registered", reg_ok

        # Регистрация валидного манифеста освободила lease c_clean_api!
        with old.connect() as db:
            api_active = db.execute("SELECT state FROM folder_leases WHERE task_id=?", (c_clean_api["task_id"],)).fetchall()
            assert all(r["state"] == "released" for r in api_active), [dict(r) for r in api_active]

        # Для c_dirty регистрируем артефакт в src/ui, но recheck/auto должен заблокировать из-за scope_violation!
        skel_dirty = completion.skeleton(c_dirty["task_id"])
        skel_dirty["summary"] = "UI updated"
        skel_dirty["artifacts"] = [{"path": str(app_dir / "src" / "ui" / "view.py"), "kind": "file"}]
        reg_dirty = completion.register(skel_dirty, "smoke")
        assert reg_dirty["outcome"] == "registered", reg_dirty
        auto_res = completion.auto(reg_dirty["entry"], dry_run=True)
        assert auto_res["outcome"] == "checks_failed", auto_res
        assert any("scope_violation" in str(x) for x in auto_res["detail"]), auto_res

        # 10. Ручной щит оператора: ./dispatch lock / unlock и .dispatch/human.lock
        lock_res = cli("lock", "shared-app", "src/ui", "--owner", "alex", env=env)
        assert lock_res["state"] == "active" and lock_res["owner"] == "alex"
        assert lock_res["write_mode"] == "scoped_write" and lock_res["owned_paths"] == ["src/ui"]

        c_after_lock = d.create("After Alex lock", "Edit UI", "claude", "mac", project_id="shared-app",
                                write_mode="scoped_write", owned_paths=["src/ui"], allow_dirty=True)
        r_al = dialogue.start(c_after_lock["task_id"], c_after_lock["run_id"], work_folder=f)
        assert r_al["state"] == "queued" and r_al["waiting_reason"] == "folder_lock:human:alex", r_al

        c_ro_during_lock = d.create("RO during Alex lock", "Audit", "neon", "mac", project_id="shared-app",
                                    write_mode="read_only")
        r_ro2 = dialogue.start(c_ro_during_lock["task_id"], c_ro_during_lock["run_id"], work_folder=f)
        assert r_ro2["state"] == "starting", r_ro2

        # Снимаем щит через unlock -> пробуждается c_after_lock!
        un_res = d.unlock_lease(lock_res["lease_id"])
        assert lock_res["lease_id"] in un_res["unlocked"]
        assert [w["task_id"] for w in un_res["woken"]] == [c_after_lock["task_id"]], un_res
        d.release_lock(c_after_lock["task_id"])
        d.release_lock(c_ro_during_lock["task_id"])

        # Проверка маркер-файла .dispatch/human.lock
        marker = app_dir / ".dispatch" / "human.lock"
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(json.dumps({"owner": "alex"}))
        c_marker = d.create("Blocked by marker", "Edit", "claude", "mac", project_id="shared-app",
                            write_mode="scoped_write", owned_paths=["src/api"], allow_dirty=True)
        r_m = dialogue.start(c_marker["task_id"], c_marker["run_id"], work_folder=f)
        assert r_m["state"] == "queued" and r_m["waiting_reason"] == "folder_lock:human:alex", r_m
        marker.unlink()

        # 11. Пробуждение queued-задачи через supervisor.tick()
        supervisor.set_policy("observe", "smoke")
        tick_events = supervisor.tick()
        assert any(e.get("task_id") == c_marker["task_id"] and e.get("state") == "lease_woken" for e in tick_events), tick_events
        d.release_lock(c_marker["task_id"])

        # 12. Адаптация restart.py: owners() и checkpoint()
        with old.connect() as db:
            db.execute("UPDATE dispatch SET archived=1")
            db.execute("UPDATE folder_leases SET state='released' WHERE state IN ('active','queued')")
        c_r1 = d.create("Restart UI", "UI", "claude", "mac", project_id="shared-app",
                        write_mode="scoped_write", owned_paths=["src/ui"], allow_dirty=True)
        c_r2 = d.create("Restart API", "API", "claude", "mac", project_id="shared-app",
                        write_mode="scoped_write", owned_paths=["src/api"], allow_dirty=True)
        dialogue.start(c_r1["task_id"], c_r1["run_id"], work_folder=f)
        dialogue.start(c_r2["task_id"], c_r2["run_id"], work_folder=f)
        with old.connect() as db:
            t_r1 = d.get(db, c_r1["task_id"])
            with mock.patch("restart._cwd_processes", return_value=[]):
                # Непересекающаяся c_r2 не должна блокировать c_r1!
                blockers = restart.owners(db, t_r1)
                assert blockers == [], blockers
            # А если добавить живую пересекающуюся карточку — должна блокировать!
            c_r3 = d.create("Restart UI overlap", "UI2", "claude", "mac", project_id="shared-app",
                            write_mode="scoped_write", owned_paths=["src/ui/view.py"], allow_dirty=True)
            db.execute("INSERT INTO conversations VALUES (?,?,'busy',NULL,?,NULL)", (c_r3["run_id"], c_r3["task_id"], time.time()))
            with mock.patch("restart._cwd_processes", return_value=[]):
                blockers2 = restart.owners(db, t_r1)
                assert any(c_r3["task_id"] in b for b in blockers2), blockers2
            # А checkpoint() для c_r1 должен включать только файлы из src/ui!
            cp_file = root / "cp-ui.json"
            cp = restart.checkpoint(t_r1, None, cp_file)
            cp_data = json.loads(cp_file.read_text())
            cp_paths = [x["path"] for x in cp_data["files"]]
            assert cp_paths == ["src/ui/view.py"], cp_paths

        # 13. Адаптация supervisor.py: _folder_mtime строго внутри owned_paths
        t0 = supervisor._folder_mtime(f, owned_paths=["src/ui"])
        time.sleep(0.05)
        (app_dir / "src" / "api" / "handler.py").write_text("api = 3\n")
        t1 = supervisor._folder_mtime(f, owned_paths=["src/ui"])
        assert t1 == t0, f"neighbor edit changed scoped mtime: {t0} -> {t1}"
        time.sleep(0.05)
        (app_dir / "src" / "ui" / "view.py").write_text("ui = 3\n")
        t2 = supervisor._folder_mtime(f, owned_paths=["src/ui"])
        assert t2 > t1, f"own edit did not advance scoped mtime: {t1} -> {t2}"

    print("PASS smoke_leases: migration, compatibility matrix, FIFO queue, SCOPE_RULE, dirty_scope, scope_violation, lock/unlock, human.lock, completion/restart/supervisor")


def main():
    with tempfile.TemporaryDirectory(prefix="agent-status-leases-") as tmp:
        smoke(Path(tmp))


if __name__ == "__main__":
    main()
