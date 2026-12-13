"""Изолированный офлайн smoke-тест Этапа 1: проекты с автосозданием папок.

Использует временную SQLite-БД (AGENT_STATUS_DB) и временный каталог проектов
(AGENT_STATUS_PROJECTS_ROOT). Живую БД statuses.sqlite и Codex/Projects/ не трогает.
Запуск: python3 -B smoke_projects.py
"""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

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


def smoke(root: Path):
    db_path = (root / "projects-test.sqlite").resolve()
    projects_root = (root / "projects-root").resolve()
    assert str(db_path).startswith(str(root.resolve()))
    assert str(projects_root).startswith(str(root.resolve()))
    assert "Codex/Projects" not in str(projects_root)

    env = dict(os.environ)
    env["AGENT_STATUS_DB"] = str(db_path)
    env["AGENT_STATUS_PROJECTS_ROOT"] = str(projects_root)

    # 1. Миграция существующей БД без таблицы projects и без колонки dispatch.project_id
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
            INSERT INTO tasks(task_id,harness,host_ref,title,adapter,phase,summary,created,verified_at)
            VALUES ('legacy-1','claude','mac','Legacy card','dispatcher','queued','ok',1700000000,1700000000);
            INSERT INTO dispatch(task_id,run_id,brief,folder)
            VALUES ('legacy-1','00000000-0000-4000-8000-000000000001','Legacy brief','/workspace/legacy');
            """
        )

    cli("init", env=env)
    cli("init", env=env)  # идемпотентность повторного init

    with sqlite3.connect(db_path) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "projects" in tables, tables
        cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
        assert "project_id" in cols, cols

    legacy = cli("read", "legacy-1", env=env)
    assert legacy["project_id"] is None, legacy

    # 2. Строгая валидация slug, host, default-harness
    bad_slugs = [
        "a", "ab", "-abc", "abc-", "Alpha-One", "my_proj",
        "../escape", "a/b", "my proj", "a" * 65,
    ]
    for bad in bad_slugs:
        cli("project", "create", bad, "--title", "Bad", env=env, ok=False)
    cli("project", "create", "good-slug", "--title", "Bad host", "--host", "unknown-host", env=env, ok=False)
    cli("project", "create", "good-slug", "--title", "Bad host", "--host", "../mac", env=env, ok=False)
    cli("project", "create", "good-slug", "--title", "Bad harness", "--default-harness", "unknown", env=env, ok=False)
    cli("project", "create", "good-slug", "--title", "Bad harness", "--host", "linux-remote", "--default-harness", "neon", env=env, ok=False)
    assert not projects_root.exists(), "invalid project create must not create directory"

    # 3. project create + --init-git + точечный trust-root + идемпотентность/конфликт
    p1 = cli(
        "project", "create", "alpha-one",
        "--title", "Alpha One",
        "--host", "mac",
        "--init-git",
        "--default-harness", "claude",
        env=env,
    )
    expected_p1_root = str((projects_root / "alpha-one").resolve())
    assert p1["created"] is True
    assert p1["project_id"] == "alpha-one"
    assert p1["title"] == "Alpha One"
    assert p1["host"] == "mac"
    assert p1["root_path"] == expected_p1_root
    assert p1["default_harness"] == "claude"
    assert p1["archived"] is False
    assert (projects_root / "alpha-one").is_dir()
    assert (projects_root / "alpha-one" / ".git").is_dir()
    exclude_text = (projects_root / "alpha-one" / ".git" / "info" / "exclude").read_text()
    assert ".dispatch/" in exclude_text.splitlines(), exclude_text

    # Проверка точечного trust-root (не общий PROJECTS_BASE)
    with sqlite3.connect(db_path) as db:
        roots = {(r[0], r[1]) for r in db.execute("SELECT host, root FROM roots")}
    assert ("mac", expected_p1_root) in roots, roots
    assert ("mac", str(projects_root)) not in roots, "PROJECTS_BASE must not be trusted globally"

    # Идемпотентный повтор с теми же параметрами
    p1_again = cli(
        "project", "create", "alpha-one",
        "--title", "Alpha One",
        "--host", "mac",
        "--default-harness", "claude",
        env=env,
    )
    assert p1_again["created"] is False and p1_again["project_id"] == "alpha-one"

    # Конфликт при изменении параметров
    cli("project", "create", "alpha-one", "--title", "Different Title", "--default-harness", "claude", env=env, ok=False)
    cli("project", "create", "alpha-one", "--title", "Alpha One", "--default-harness", "neon", env=env, ok=False)

    # Второй проект без --init-git на другом хосте
    p2 = cli(
        "project", "create", "beta-2",
        "--title", "Beta Two",
        "--host", "linux-remote",
        "--default-harness", "claude",
        env=env,
    )
    assert p2["created"] is True and not (projects_root / "beta-2" / ".git").exists()

    # 4. Интеграция project_id в create, view() и status.json
    # 4a. Автоподстановка folder из projects.root_path
    c1 = cli(
        "create", "-",
        payload=dict(task_id="proj-task-1", title="Auto folder", brief="Бриф 1", preset="claude", host="mac", project_id="alpha-one"),
        env=env,
    )
    assert c1["accepted"] is True
    card1 = cli("read", "proj-task-1", env=env)
    assert card1["project_id"] == "alpha-one"
    assert card1["folder"] == expected_p1_root
    status1 = json.loads((Path(card1["materials_dir"]) / "status.json").read_text())
    assert status1["project_id"] == "alpha-one" and status1["folder"] == expected_p1_root

    # 4b. Явно заданная вложенная папка внутри root_path
    nested = str((projects_root / "alpha-one" / "packages" / "web").resolve())
    c2 = cli(
        "create", "-",
        payload=dict(task_id="proj-task-2", title="Nested folder", brief="Бриф 2", preset="astra", host="mac", project_id="alpha-one", folder=nested),
        env=env,
    )
    assert c2["accepted"] is True
    card2 = cli("read", "proj-task-2", env=env)
    assert card2["project_id"] == "alpha-one" and card2["folder"] == nested

    # 4c. Папка вне root_path проекта — отказ
    cli(
        "create", "-",
        payload=dict(task_id="proj-bad-outside", title="Outside", brief="Бриф", preset="claude", host="mac", project_id="alpha-one", folder="/workspace/demo"),
        env=env,
        ok=False,
    )
    # 4d. Несуществующий проект — отказ без автосоздания
    cli(
        "create", "-",
        payload=dict(task_id="proj-bad-unknown", title="Unknown", brief="Бриф", preset="claude", host="mac", project_id="ghost-proj"),
        env=env,
        ok=False,
    )
    assert not (projects_root / "ghost-proj").exists()
    # 4e. Несовпадение host — отказ
    cli(
        "create", "-",
        payload=dict(task_id="proj-bad-host", title="Host mismatch", brief="Бриф", preset="claude", host="mac", project_id="beta-2"),
        env=env,
        ok=False,
    )
    # 4f. Ни folder, ни project_id — отказ
    cli(
        "create", "-",
        payload=dict(task_id="proj-bad-none", title="No folder", brief="Бриф", preset="claude", host="mac"),
        env=env,
        ok=False,
    )
    # 4g. Случайный путь внутри PROJECTS_BASE без зарегистрированного проекта — отказ (точечный trust-root)
    cli(
        "create", "-",
        payload=dict(task_id="proj-untrusted", title="Untrusted", brief="Бриф", preset="claude", host="mac", folder=str(projects_root / "unregistered")),
        env=env,
        ok=False,
    )
    # 4h. Обратная совместимость: карточка без project_id
    c_plain = cli(
        "create", "-",
        payload=dict(task_id="plain-task", title="Plain", brief="Бриф", preset="neon", host="mac", folder="/workspace/demo"),
        env=env,
    )
    assert c_plain["accepted"] is True
    plain_card = cli("read", "plain-task", env=env)
    assert plain_card["project_id"] is None
    plain_status = json.loads((Path(plain_card["materials_dir"]) / "status.json").read_text())
    assert plain_status["project_id"] is None

    # 5. Фильтры --project в read и lifecycle
    alpha_read = cli("read", "--project", "alpha-one", env=env)
    assert [c["task_id"] for c in alpha_read] == ["proj-task-1", "proj-task-2"]
    assert cli("read", "--project", "beta-2", env=env) == []
    cli("read", "plain-task", "--project", "alpha-one", env=env, ok=False)
    assert cli("read", "proj-task-1", "--project", "alpha-one", env=env)["project_id"] == "alpha-one"

    alpha_lc = cli("lifecycle", "--project", "alpha-one", env=env)
    assert [c["task_id"] for c in alpha_lc["cards"]] == ["proj-task-1", "proj-task-2"]
    assert all(c["project_id"] == "alpha-one" for c in alpha_lc["cards"])
    beta_lc = cli("lifecycle", "--project", "beta-2", env=env)
    assert beta_lc["cards"] == []
    cli("lifecycle", "plain-task", "--project", "alpha-one", env=env, ok=False)

    # 6. project list, project show, project archive
    plist = cli("project", "list", env=env)
    assert [p["project_id"] for p in plist] == ["alpha-one", "beta-2"]
    assert plist[0]["cards"]["total"] == 2 and plist[0]["cards"]["active"] == 2 and plist[0]["cards"]["archived"] == 0
    assert plist[1]["cards"]["total"] == 0

    pshow = cli("project", "show", "alpha-one", env=env)
    assert pshow["folder_exists"] is True and pshow["git_initialized"] is True and pshow["trusted_root"] is True
    assert [c["task_id"] for c in pshow["cards"]] == ["proj-task-1", "proj-task-2"]

    # Нельзя архивировать проект с активными неархивными карточками
    cli("project", "archive", "alpha-one", env=env, ok=False)

    # Закрываем и архивируем все карточки alpha-one
    for tid in ("proj-task-1", "proj-task-2"):
        rev = cli("read", tid, env=env)["revision"]
        cli("manage", "-", payload=dict(action="close", task_id=tid, revision=rev), env=env)
        rev = cli("read", tid, env=env)["revision"]
        cli(
            "manage", "-",
            payload=dict(
                action="archive", task_id=tid, revision=rev,
                archive_reason="closed", evidence="smoke done", author="smoke",
            ),
            env=env,
        )

    archived = cli("project", "archive", "alpha-one", env=env)
    assert archived["archived"] is True

    # Скрыт в list по умолчанию, виден в list --all
    assert [p["project_id"] for p in cli("project", "list", env=env)] == ["beta-2"]
    assert [p["project_id"] for p in cli("project", "list", "--all", env=env)] == ["alpha-one", "beta-2"]

    # Нельзя создавать карточки в архивном проекте и нельзя пересоздать его через create
    cli(
        "create", "-",
        payload=dict(task_id="proj-after-arch", title="After", brief="Бриф", preset="claude", host="mac", project_id="alpha-one"),
        env=env,
        ok=False,
    )
    cli("project", "create", "alpha-one", "--title", "Alpha One", "--default-harness", "claude", env=env, ok=False)

    # 7. Проверка MCP/RPC с project_id
    os.environ["AGENT_STATUS_DB"] = str(db_path)
    os.environ["AGENT_STATUS_PROJECTS_ROOT"] = str(projects_root)
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import dispatcher as d
    c_mcp = d.rpc("create", dict(task_id="mcp-beta-1", title="MCP Beta", brief="Бриф MCP", preset="claude", host="linux-remote", project_id="beta-2"))
    assert c_mcp["accepted"] is True
    assert [c["task_id"] for c in d.rpc("read", dict(project_id="beta-2"))] == ["mcp-beta-1"]
    assert [c["task_id"] for c in d.rpc("lifecycle", dict(project_id="beta-2"))["cards"]] == ["mcp-beta-1"]

    print("PASS projects migration, slug/host validation, create/idempotency/git/trust-root, create/read/lifecycle/MCP integration, archive guards")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="projects-smoke-") as tmp:
        smoke(Path(tmp))
