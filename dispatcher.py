"""Offline task dispatcher. CLI and MCP share the same validated operations."""
import argparse
import concurrent.futures
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
import uuid

import registry as old
import fixture_approval

BASE = old.DB.parent / (old.DB.stem + "-files")
PROJECTS_BASE = Path(os.environ.get("AGENT_STATUS_PROJECTS_ROOT", str(Path.home() / "agent-status-projects")))
PROJECT_SLUG = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$")
WRITE_MODES = ("read_only", "scoped_write", "exclusive")
LOCK_NAME = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,63}$")
LEASE_STATES = ("active", "queued", "released")
SNAPSHOT_SKIP_DIRS = {".git", ".dispatch", "node_modules", "build", ".gradle", "__pycache__", ".venv"}
SELF = [sys.executable, "-B", str(Path(__file__).resolve())]
PRESETS = {"claude": "claude-opus-5-5", "astra": "gpt-6.2-astra", "neon": "gemini-4-neon-medium"}
HOST_PRESETS = {"mac": tuple(PRESETS), "linux-remote": ("claude",)}
END = old.TERMINAL | {"closed"}
PHASE = {"queued", "running", "waiting_for_user", "done", "error", "cancelled"}
JOIN = """SELECT t.*,d.*,f.state AS launch_state,c.capabilities,c.preflight,c.blocker FROM tasks t JOIN dispatch d USING(task_id)
          LEFT JOIN fixture_launch f ON f.run_id=d.run_id LEFT JOIN capability_check c ON c.run_id=d.run_id"""
SCHEMA = """
CREATE TABLE IF NOT EXISTS projects(
 project_id TEXT PRIMARY KEY, title TEXT NOT NULL, host TEXT NOT NULL DEFAULT 'mac',
 root_path TEXT NOT NULL UNIQUE, default_harness TEXT, archived INTEGER NOT NULL DEFAULT 0,
 created REAL NOT NULL, meta TEXT NOT NULL DEFAULT '{}');
CREATE TABLE IF NOT EXISTS dispatch(
 task_id TEXT PRIMARY KEY REFERENCES tasks, run_id TEXT UNIQUE NOT NULL, fingerprint TEXT,
 brief TEXT, requested_model TEXT, effort TEXT, actual_model TEXT, actual_effort TEXT,
 folder TEXT, source TEXT, staged_hash TEXT, refs TEXT NOT NULL DEFAULT '[]',
 last_answer TEXT, archived INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0,
 generation INTEGER NOT NULL DEFAULT 0, remote_seq INTEGER NOT NULL DEFAULT 0, waiting_reason TEXT, request_id TEXT, blocked_step TEXT, cancel_token TEXT, cancel_requested INTEGER DEFAULT 0,
 project_id TEXT REFERENCES projects(project_id),
 write_mode TEXT, owned_paths TEXT, shared_locks TEXT, allow_dirty INTEGER NOT NULL DEFAULT 0,
 depth INTEGER NOT NULL DEFAULT 0, parent_task_id TEXT REFERENCES tasks(task_id));
CREATE TABLE IF NOT EXISTS work_edges(
 parent_task TEXT NOT NULL REFERENCES tasks(task_id), parent_run TEXT NOT NULL,
 child_task TEXT PRIMARY KEY REFERENCES tasks(task_id), child_run TEXT NOT NULL UNIQUE,
 folder TEXT NOT NULL, preset TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS work_requests(
 message_id TEXT PRIMARY KEY REFERENCES messages(message_id), run_id TEXT NOT NULL, session TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS work_requests_session ON work_requests(run_id,session);
CREATE INDEX IF NOT EXISTS work_edges_parent ON work_edges(parent_run);
CREATE TABLE IF NOT EXISTS consultations(
 consult_id TEXT PRIMARY KEY, parent_task_id TEXT NOT NULL REFERENCES tasks(task_id),
 parent_run_id TEXT NOT NULL, caller_preset TEXT NOT NULL, target_preset TEXT NOT NULL,
 actual_model TEXT, depth INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL,
 question_sha256 TEXT NOT NULL, context_files TEXT NOT NULL DEFAULT '[]',
 answer_bytes INTEGER NOT NULL DEFAULT 0, duration_s REAL, created REAL NOT NULL,
 finished REAL, error TEXT);
CREATE INDEX IF NOT EXISTS consultations_by_parent ON consultations(parent_task_id,created);
CREATE INDEX IF NOT EXISTS consultations_by_run ON consultations(parent_run_id,status);
CREATE TABLE IF NOT EXISTS folder_leases(
 lease_id TEXT PRIMARY KEY, folder TEXT NOT NULL, task_id TEXT, run_id TEXT,
 write_mode TEXT NOT NULL, owned_paths TEXT NOT NULL DEFAULT '[]', shared_locks TEXT NOT NULL DEFAULT '[]',
 state TEXT NOT NULL, created REAL NOT NULL, acquired_at REAL,
 owner TEXT, allow_dirty INTEGER NOT NULL DEFAULT 0, scope_violation TEXT, meta TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS folder_leases_by_folder ON folder_leases(folder,state,created);
CREATE INDEX IF NOT EXISTS folder_leases_by_task ON folder_leases(task_id,state);
CREATE TABLE IF NOT EXISTS journal(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fixture_launch(run_id TEXT PRIMARY KEY, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS capability_check(run_id TEXT PRIMARY KEY,capabilities TEXT,preflight TEXT,blocker TEXT);
CREATE TABLE IF NOT EXISTS schedule_slots(slot INTEGER, task_id TEXT, PRIMARY KEY(slot,task_id));
CREATE TABLE IF NOT EXISTS poll_guard(poll_id TEXT, task_id TEXT, generation INTEGER, PRIMARY KEY(poll_id,task_id));
CREATE TABLE IF NOT EXISTS roots(host TEXT, root TEXT, PRIMARY KEY(host,root));
CREATE TABLE IF NOT EXISTS task_comments(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks,
 created REAL NOT NULL, body TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS task_comments_by_task ON task_comments(task_id,entry);
"""


def initialize():
    old.initialize()
    BASE.mkdir(parents=True,exist_ok=True)
    with old.connect() as db:
        import dialogue
        db.executescript(SCHEMA+dialogue.SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
        if "project_id" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN project_id TEXT REFERENCES projects(project_id)")
        if "write_mode" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN write_mode TEXT")
        if "owned_paths" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN owned_paths TEXT")
        if "shared_locks" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN shared_locks TEXT")
        if "allow_dirty" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN allow_dirty INTEGER NOT NULL DEFAULT 0")
        if "depth" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN depth INTEGER NOT NULL DEFAULT 0")
        if "parent_task_id" not in cols:
            db.execute("ALTER TABLE dispatch ADD COLUMN parent_task_id TEXT REFERENCES tasks(task_id)")
        db.executemany("INSERT OR IGNORE INTO roots VALUES (?,?)",
                       [("mac", "/workspace"), ("linux-remote", "/workspace")])
        for task, in db.execute("SELECT task_id FROM tasks WHERE task_id NOT IN (SELECT task_id FROM dispatch)"):
            db.execute("INSERT INTO dispatch(task_id,run_id) VALUES (?,?)", (task, str(uuid.uuid4())))
            snapshot(db, task, "imported")
    flush()


def path_for(task):
    if not isinstance(task, str) or not old.ID.fullmatch(task):
        raise ValueError("invalid task ID")
    return BASE / "tasks" / task


def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data.encode())
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def view(row):
    value = old.task_view(row)
    for key in ("source", "fingerprint", "cancel_token"):
        value.pop(key, None)
    value["refs"] = json.loads(value["refs"])
    value["capabilities"] = json.loads(value["capabilities"] or "[]")
    value["materials_dir"] = str(path_for(value["task_id"]))
    value.setdefault("project_id", None)
    value.setdefault("write_mode", None)
    raw_op = value.get("owned_paths")
    value["owned_paths"] = json.loads(raw_op) if isinstance(raw_op, str) else (raw_op if isinstance(raw_op, list) else None)
    raw_sl = value.get("shared_locks")
    value["shared_locks"] = json.loads(raw_sl) if isinstance(raw_sl, str) else (raw_sl if isinstance(raw_sl, list) else None)
    value["allow_dirty"] = bool(value.get("allow_dirty", 0))
    value["depth"] = int(value["depth"]) if value.get("depth") is not None else 0
    value.setdefault("parent_task_id", None)
    if value["phase"] in END:
        value["display_phase"] = value["phase"]
    return value


def get(db, task):
    row = db.execute(JOIN + " WHERE t.task_id=?", (task,)).fetchone()
    if row is None:
        raise ValueError("unknown task")
    return row


def snapshot(db, task, reason):
    db.execute("UPDATE dispatch SET revision=revision+1 WHERE task_id=?", (task,))
    body = dict(view(get(db, task)), snapshot_reason=reason, snapshot_at=old.utc(time.time()))
    db.execute("INSERT INTO journal(task_id,body) VALUES (?,?)", (task, json.dumps(body, ensure_ascii=False)))


def flush(task=None):
    # SQLite journal is the durable outbox. Rebuild missing files on init.
    with old.connect() as db:
        ids = [task] if task else [r[0] for r in db.execute("SELECT task_id FROM dispatch")]
        for key in ids:
            folder = path_for(key)
            (folder / "materials").mkdir(parents=True, exist_ok=True)
            with (folder / ".projection.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                (folder / "notes.md").touch(exist_ok=True)
                latest = db.execute("SELECT entry,body FROM journal WHERE task_id=? ORDER BY entry DESC LIMIT 1", (key,)).fetchone()
                if latest:
                    cursor = folder / ".projected"
                    since = int(cursor.read_text()) if cursor.exists() else 0
                    for n, body in db.execute("SELECT entry,body FROM journal WHERE task_id=? AND entry>? AND entry<=? ORDER BY entry", (key,since,latest[0])):
                        atomic(folder / "history" / f"{n:012}.json", body)
                    atomic(folder / "status.json", latest[1])
                    atomic(cursor, str(latest[0]))


def bounded(value, size):
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > size or "\0" in value:
        raise ValueError("invalid or oversized text")
    return value


def absolute(value):
    p = PurePosixPath(bounded(value, 2048))
    if not p.is_absolute() or ".." in p.parts or str(p).startswith("//"):
        raise ValueError("expected absolute path without traversal")
    return p


def check_refs(refs):
    if not isinstance(refs, list) or len(refs) > 32:
        raise ValueError("invalid refs")
    for ref in refs:
        if not isinstance(ref, dict) or set(ref) != {"kind", "value"}:
            raise ValueError("expected kind and value")
        if ref["kind"] in ("file","folder"):
            absolute(ref["value"])
        elif ref["kind"] != "url" or urlsplit(bounded(ref["value"],2048)).scheme not in ("https","http") or not urlsplit(ref["value"]).hostname:
            raise ValueError("invalid reference")


BRIEF_LIMIT = 32*1024  # готовый бриф целиком в карточке (раньше 2048 байт вынуждали «заглушку» и бриф вторым сообщением)


def valid_slug(slug):
    if not isinstance(slug, str) or "\n" in slug or "\r" in slug or not PROJECT_SLUG.fullmatch(slug):
        raise ValueError("invalid project slug")
    return slug


def valid_host(host):
    if not isinstance(host, str) or not old.ID.fullmatch(host) or host not in HOST_PRESETS:
        raise ValueError("invalid host")
    return host


def ensure_lease_schema(db):
    db.executescript("""
CREATE TABLE IF NOT EXISTS folder_leases(
 lease_id TEXT PRIMARY KEY, folder TEXT NOT NULL, task_id TEXT, run_id TEXT,
 write_mode TEXT NOT NULL, owned_paths TEXT NOT NULL DEFAULT '[]', shared_locks TEXT NOT NULL DEFAULT '[]',
 state TEXT NOT NULL, created REAL NOT NULL, acquired_at REAL,
 owner TEXT, allow_dirty INTEGER NOT NULL DEFAULT 0, scope_violation TEXT, meta TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS folder_leases_by_folder ON folder_leases(folder,state,created);
CREATE INDEX IF NOT EXISTS folder_leases_by_task ON folder_leases(task_id,state);
""")
    cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
    if "write_mode" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN write_mode TEXT")
    if "owned_paths" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN owned_paths TEXT")
    if "shared_locks" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN shared_locks TEXT")
    if "allow_dirty" not in cols:
        db.execute("ALTER TABLE dispatch ADD COLUMN allow_dirty INTEGER NOT NULL DEFAULT 0")


def normalize_owned_paths(paths):
    if paths is None:
        return None
    if not isinstance(paths, (list, tuple)) or len(paths) > 64:
        raise ValueError("invalid owned_paths")
    out = []
    for raw in paths:
        if not isinstance(raw, str) or "\0" in raw or "\n" in raw or "\r" in raw or len(raw.encode()) > 1024:
            raise ValueError("invalid owned_path")
        s = raw.strip()
        if not s or s in (".", "./"):
            out.append(".")
            continue
        p = PurePosixPath(s)
        if p.is_absolute() or ".." in p.parts:
            raise ValueError(f"invalid relative owned_path: {raw}")
        norm = str(p)
        if norm in ("", "."):
            norm = "."
        out.append(norm)
    dedup = sorted(set(out))
    return ["."] if "." in dedup else dedup


def normalize_shared_locks(locks):
    if locks is None:
        return None
    if not isinstance(locks, (list, tuple)) or len(locks) > 32:
        raise ValueError("invalid shared_locks")
    out = []
    for raw in locks:
        if not isinstance(raw, str) or not LOCK_NAME.fullmatch(raw):
            raise ValueError(f"invalid shared_lock: {raw}")
        out.append(raw)
    return sorted(set(out))


def normalize_lease_spec(write_mode=None, owned_paths=None, shared_locks=None, default_mode=None):
    if write_mode is None:
        if owned_paths is not None:
            op_tmp = normalize_owned_paths(owned_paths)
            write_mode = "scoped_write" if op_tmp else (default_mode or "read_only")
        else:
            write_mode = default_mode
    if write_mode is None:
        sl = normalize_shared_locks(shared_locks)
        return None, None, sl
    if write_mode not in WRITE_MODES:
        raise ValueError("write_mode must be read_only, scoped_write, or exclusive")
    op = normalize_owned_paths(owned_paths)
    sl = normalize_shared_locks(shared_locks) or []
    if write_mode == "read_only":
        if op:
            raise ValueError("read_only cannot specify owned_paths")
        op = []
    elif write_mode == "exclusive":
        if op is not None and op != ["."]:
            raise ValueError("exclusive owns the whole folder ['.']")
        op = ["."]
    else:  # scoped_write
        if not op:
            raise ValueError("scoped_write requires non-empty owned_paths")
    return write_mode, op, sl


def _norm_folder(folder):
    p = Path(folder)
    try:
        return p.resolve()
    except OSError:
        return p


def folders_overlap(folder_a, folder_b):
    fa, fb = _norm_folder(folder_a), _norm_folder(folder_b)
    return fa == fb or fa.is_relative_to(fb) or fb.is_relative_to(fa)


def _abs_owned(folder, owned_paths):
    base = _norm_folder(folder)
    res = []
    for p in owned_paths or []:
        if p == ".":
            res.append(base)
        else:
            res.append(base / p)
    return res


def owned_paths_overlap(folder_a, owned_a, folder_b, owned_b):
    if not folders_overlap(folder_a, folder_b):
        return False
    pa = _abs_owned(folder_a, owned_a)
    pb = _abs_owned(folder_b, owned_b)
    for a in pa:
        for b in pb:
            if a == b or a.is_relative_to(b) or b.is_relative_to(a):
                return True
    return False


def path_in_owned(rel_path, owned_paths):
    if not owned_paths:
        return False
    if "." in owned_paths:
        return True
    p = PurePosixPath(rel_path)
    for op in owned_paths:
        o = PurePosixPath(op)
        if p == o or p.is_relative_to(o):
            return True
    return False


def leases_conflict(active_lease, candidate_lease, strict_read_isolation=False):
    """Compatibility matrix (MECE) between an active lease and a candidate lease."""
    if not folders_overlap(active_lease["folder"], candidate_lease["folder"]):
        return False
    ma = active_lease["write_mode"]
    mb = candidate_lease["write_mode"]
    if ma == "read_only":
        if mb in ("read_only", "scoped_write"):
            return False
        return bool(strict_read_isolation)
    if mb == "read_only":
        if ma in ("read_only", "scoped_write"):
            return False
        return bool(strict_read_isolation)
    if ma == "exclusive" or mb == "exclusive":
        return True
    # Both scoped_write
    if owned_paths_overlap(active_lease["folder"], active_lease["owned_paths"],
                           candidate_lease["folder"], candidate_lease["owned_paths"]):
        return True
    if set(active_lease.get("shared_locks") or []) & set(candidate_lease.get("shared_locks") or []):
        return True
    return False


def human_lock_marker(folder):
    """Check optional .dispatch/human.lock marker inside folder or its parents."""
    base = _norm_folder(folder)
    for parent in [base, *base.parents]:
        marker = parent / ".dispatch" / "human.lock"
        if marker.is_file():
            owner = "alex"
            write_mode = "exclusive"
            owned_paths = ["."]
            try:
                raw = marker.read_text(encoding="utf-8").strip()
                if raw.startswith("{"):
                    data = json.loads(raw)
                    if isinstance(data, dict):
                        owner = str(data.get("owner") or owner)
                        if data.get("owned_paths"):
                            owned_paths = normalize_owned_paths(data["owned_paths"])
                            write_mode = "scoped_write"
            except (OSError, ValueError):
                pass
            return {
                "lease_id": f"human-lock-file:{parent}",
                "folder": str(parent),
                "task_id": None,
                "run_id": None,
                "write_mode": write_mode,
                "owned_paths": owned_paths,
                "shared_locks": [],
                "state": "active",
                "owner": owner,
                "marker_file": str(marker),
            }
    return None


def lease_view(row):
    item = {
        "lease_id": row["lease_id"],
        "folder": row["folder"],
        "task_id": row["task_id"],
        "run_id": row["run_id"],
        "write_mode": row["write_mode"],
        "owned_paths": json.loads(row["owned_paths"] or "[]"),
        "shared_locks": json.loads(row["shared_locks"] or "[]"),
        "state": row["state"],
        "created": old.utc(row["created"]),
        "acquired_at": old.utc(row["acquired_at"]) if row["acquired_at"] else None,
        "owner": row["owner"],
        "allow_dirty": bool(row["allow_dirty"]),
        "scope_violation": json.loads(row["scope_violation"]) if row["scope_violation"] else None,
    }
    return item


def active_leases_for(db, folder):
    """Return active folder_leases overlapping folder (plus any .dispatch/human.lock marker)."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone():
        marker = human_lock_marker(folder)
        return [marker] if marker else []
    rows = db.execute("SELECT * FROM folder_leases WHERE state='active' ORDER BY created,lease_id").fetchall()
    out = []
    for r in rows:
        if folders_overlap(r["folder"], folder):
            out.append({
                "lease_id": r["lease_id"],
                "folder": r["folder"],
                "task_id": r["task_id"],
                "run_id": r["run_id"],
                "write_mode": r["write_mode"],
                "owned_paths": json.loads(r["owned_paths"] or "[]"),
                "shared_locks": json.loads(r["shared_locks"] or "[]"),
                "state": r["state"],
                "owner": r["owner"],
                "created": r["created"],
                "acquired_at": r["acquired_at"],
            })
    marker = human_lock_marker(folder)
    if marker:
        out.append(marker)
    return out


def find_lease_conflict(db, candidate, exclude_task_id=None, strict_read_isolation=False):
    for active in active_leases_for(db, candidate["folder"]):
        if exclude_task_id and active.get("task_id") == exclude_task_id:
            continue
        if leases_conflict(active, candidate, strict_read_isolation=strict_read_isolation):
            return active
    return None


def release_leases_in_db(db, task_id=None, lease_id=None, folder=None, only_manual=False):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone():
        return []
    clauses = ["state IN ('active','queued')"]
    params = []
    if task_id is not None:
        clauses.append("task_id=?")
        params.append(task_id)
    if lease_id is not None:
        clauses.append("lease_id=?")
        params.append(lease_id)
    if only_manual:
        clauses.append("task_id IS NULL")
    rows = db.execute(f"SELECT lease_id,folder FROM folder_leases WHERE {' AND '.join(clauses)}", params).fetchall()
    matched = []
    for r in rows:
        if folder is not None and not folders_overlap(r["folder"], folder):
            continue
        matched.append(r)
    for r in matched:
        db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (r["lease_id"],))
    return sorted({r["folder"] for r in matched})


def resolve_folder_or_project(db, target):
    if isinstance(target, str) and PROJECT_SLUG.fullmatch(target):
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='projects'").fetchone():
            proj = db.execute("SELECT root_path FROM projects WHERE project_id=?", (target,)).fetchone()
            if proj:
                return str(_norm_folder(proj["root_path"]))
    return str(_norm_folder(str(absolute(target))))


def lock_folder(target, paths=None, owner="alex", shared_locks=None):
    owner = bounded(owner, 128).strip()
    op = normalize_owned_paths(paths) if paths else None
    write_mode = "scoped_write" if op and op != ["."] else "exclusive"
    write_mode, op, sl = normalize_lease_spec(write_mode, op, shared_locks)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure_lease_schema(db)
        folder = resolve_folder_or_project(db, target)
        if not Path(folder).is_dir():
            raise ValueError(f"folder does not exist: {folder}")
        now = time.time()
        lid = str(uuid.uuid4())
        db.execute("""INSERT INTO folder_leases(lease_id,folder,task_id,run_id,write_mode,owned_paths,shared_locks,state,created,acquired_at,owner,allow_dirty,meta)
                      VALUES (?,?,NULL,NULL,?,?,?,'active',?,?,?,0,'{}')""",
                   (lid, folder, write_mode, json.dumps(op), json.dumps(sl), now, now, owner))
        row = db.execute("SELECT * FROM folder_leases WHERE lease_id=?", (lid,)).fetchone()
    return lease_view(row)


def unlock_lease(target, wake=True):
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure_lease_schema(db)
        by_id = db.execute("SELECT * FROM folder_leases WHERE lease_id=?", (target,)).fetchone()
        released_ids = []
        folders = []
        if by_id is not None:
            if by_id["state"] in ("active", "queued"):
                db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (target,))
                released_ids.append(target)
                folders.append(by_id["folder"])
        else:
            folder = resolve_folder_or_project(db, target)
            rows = db.execute("SELECT lease_id,folder FROM folder_leases WHERE state IN ('active','queued') AND task_id IS NULL").fetchall()
            for r in rows:
                if folders_overlap(r["folder"], folder):
                    db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (r["lease_id"],))
                    released_ids.append(r["lease_id"])
                    folders.append(r["folder"])
    woken = []
    if wake and folders:
        import dialogue
        for f in sorted(set(folders)):
            woken += dialogue.wake_queued(f)
    return {"unlocked": released_ids, "folders": sorted(set(folders)), "woken": woken}


def release_lock(task_id, wake=True):
    path_for(task_id)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure_lease_schema(db)
        get(db, task_id)
        folders = release_leases_in_db(db, task_id=task_id)
    woken = []
    if wake and folders:
        import dialogue
        for f in folders:
            woken += dialogue.wake_queued(f)
    return {"task_id": task_id, "released": bool(folders), "folders": folders, "woken": woken}


def list_locks(target=None, include_released=False):
    with old.connect() as db:
        ensure_lease_schema(db)
        folder = resolve_folder_or_project(db, target) if target else None
        rows = db.execute(
            "SELECT * FROM folder_leases WHERE (?=1 OR state IN ('active','queued')) ORDER BY created,lease_id",
            (int(bool(include_released)),),
        ).fetchall()
        out = [lease_view(r) for r in rows if folder is None or folders_overlap(r["folder"], folder)]
    if folder:
        marker = human_lock_marker(folder)
        if marker:
            out.append(marker)
    return out


def git_dirty_files(folder):
    """Return relative POSIX paths of uncommitted/untracked files inside folder (excluding .dispatch/)."""
    base = _norm_folder(folder)
    if not base.is_dir():
        return []
    if not any((p / ".git").exists() for p in (base, *base.parents)):
        return []
    try:
        top = subprocess.run(
            ["git", "-C", str(base), "rev-parse", "--show-toplevel"],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5,
        )
        if top.returncode != 0:
            return []
        repo_root = Path(top.stdout.strip()).resolve()
        res = subprocess.run(
            ["git", "-C", str(repo_root), "status", "--porcelain=v1", "-uall", "-z"],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=10,
        )
        if res.returncode != 0:
            return []
    except (OSError, subprocess.SubprocessError):
        return []
    raw = res.stdout
    entries = raw.split(b"\0")
    out = []
    i = 0
    while i < len(entries):
        item = entries[i]
        i += 1
        if len(item) < 4:
            continue
        status = item[:2].decode("utf-8", errors="replace")
        p1 = item[3:].decode("utf-8", errors="replace")
        paths = [p1]
        if "R" in status or "C" in status:
            if i < len(entries) and entries[i]:
                paths.append(entries[i].decode("utf-8", errors="replace"))
            i += 1
        for p in paths:
            full = (repo_root / p).resolve() if (repo_root / p).exists() else (repo_root / p)
            try:
                rel = full.relative_to(base).as_posix()
            except ValueError:
                continue
            if rel == ".dispatch" or rel.startswith(".dispatch/"):
                continue
            out.append(rel)
    return sorted(set(out))


def check_dirty_scope(folder, owned_paths):
    dirty = git_dirty_files(folder)
    return [p for p in dirty if path_in_owned(p, owned_paths)]


def snapshot_folder_state(folder, limit=5000):
    """Lightweight mtime_ns+size snapshot of files in folder (excluding service dirs)."""
    base = _norm_folder(folder)
    snap = {}
    n = 0
    with contextlib.suppress(OSError):
        for root, dirs, files in os.walk(base):
            dirs[:] = sorted(x for x in dirs if x not in SNAPSHOT_SKIP_DIRS)
            for name in files:
                n += 1
                if n > limit:
                    return snap
                full = Path(root) / name
                try:
                    st = full.lstat()
                except OSError:
                    continue
                rel = full.relative_to(base).as_posix()
                snap[rel] = (st.st_mtime_ns, st.st_size)
    return snap


def diff_snapshots(before, after):
    touched = set()
    for k, v in after.items():
        if k not in before or before[k] != v:
            touched.add(k)
    for k in before:
        if k not in after:
            touched.add(k)
    return touched


def task_lease_spec(db, task_id, default_mode=None):
    """Return effective (write_mode, owned_paths, shared_locks, allow_dirty) for a task."""
    cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
    has_wm = "write_mode" in cols
    if has_wm:
        r = db.execute("SELECT write_mode,owned_paths,shared_locks,allow_dirty FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
        wm = r["write_mode"] if r else None
        op = json.loads(r["owned_paths"]) if r and r["owned_paths"] else None
        sl = json.loads(r["shared_locks"]) if r and r["shared_locks"] else None
        ad = bool(r["allow_dirty"]) if r else False
    else:
        wm, op, sl, ad = None, None, None, False
    if wm is None and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone():
        lr = db.execute("SELECT write_mode,owned_paths,shared_locks,allow_dirty FROM folder_leases WHERE task_id=? ORDER BY created DESC LIMIT 1", (task_id,)).fetchone()
        if lr:
            wm = lr["write_mode"]
            op = json.loads(lr["owned_paths"] or "[]")
            sl = json.loads(lr["shared_locks"] or "[]")
            ad = bool(lr["allow_dirty"])
    if wm is None:
        wm = default_mode
    if wm is not None:
        wm, op, sl = normalize_lease_spec(wm, op, sl)
    return wm, op or [], sl or [], ad


def project_view(row):
    return {
        "project_id": row["project_id"],
        "title": row["title"],
        "host": row["host"],
        "root_path": row["root_path"],
        "default_harness": row["default_harness"],
        "archived": bool(row["archived"]),
        "created": old.utc(row["created"]),
        "meta": json.loads(row["meta"] or "{}"),
    }


def _project_card_stats(db, project_id):
    rows = db.execute(
        "SELECT t.phase, d.archived FROM tasks t JOIN dispatch d USING(task_id) WHERE d.project_id=?",
        (project_id,),
    ).fetchall()
    active = [r for r in rows if not r["archived"]]
    archived = len(rows) - len(active)
    by_phase = {}
    for r in active:
        by_phase[r["phase"]] = by_phase.get(r["phase"], 0) + 1
    return {"total": len(rows), "active": len(active), "archived": archived, "by_phase": by_phase}


def project_create(slug, title, host="mac", init_git=False, default_harness=None, meta=None):
    slug = valid_slug(slug)
    title = bounded(title, 256).strip()
    host = valid_host(host)
    if default_harness is not None:
        if default_harness not in PRESETS:
            raise ValueError("unknown default_harness")
        if default_harness not in HOST_PRESETS[host]:
            raise ValueError("default_harness unavailable on this host")
    meta = {} if meta is None else meta
    if not isinstance(meta, dict):
        raise ValueError("invalid project meta")
    meta_json = json.dumps(meta, ensure_ascii=False, sort_keys=True)
    if len(meta_json.encode()) > 16384:
        raise ValueError("oversized project meta")
    base_dir = PROJECTS_BASE.resolve()
    root_dir = base_dir / slug
    if root_dir.parent != base_dir:
        raise ValueError("invalid project root")
    root_path = str(absolute(str(root_dir)))
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("SELECT * FROM projects WHERE project_id=?", (slug,)).fetchone()
        if existing is not None:
            same = (
                existing["title"] == title
                and existing["host"] == host
                and existing["root_path"] == root_path
                and existing["default_harness"] == default_harness
                and (existing["meta"] or "{}") == meta_json
                and not existing["archived"]
            )
            if not same:
                raise ValueError("conflicting project")
            db.execute("INSERT OR IGNORE INTO roots(host,root) VALUES (?,?)", (host, root_path))
            return {**project_view(existing), "created": False}
        root_dir.mkdir(parents=True, exist_ok=True)
        if init_git:
            if not (root_dir / ".git").exists():
                res = subprocess.run(
                    ["git", "init", "-q", str(root_dir)],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if res.returncode != 0:
                    raise ValueError(f"git init failed: {(res.stderr or res.stdout).strip()}")
            exclude = root_dir / ".git" / "info" / "exclude"
            if exclude.parent.exists():
                lines = exclude.read_text().splitlines() if exclude.exists() else []
                if ".dispatch/" not in lines:
                    lines.append(".dispatch/")
                    exclude.write_text("\n".join(lines) + "\n")
        db.execute("INSERT OR IGNORE INTO roots(host,root) VALUES (?,?)", (host, root_path))
        db.execute(
            """INSERT INTO projects(project_id,title,host,root_path,default_harness,archived,created,meta)
               VALUES (?,?,?,?,?,0,?,?)""",
            (slug, title, host, root_path, default_harness, time.time(), meta_json),
        )
        row = db.execute("SELECT * FROM projects WHERE project_id=?", (slug,)).fetchone()
    return {**project_view(row), "created": True}


def project_list(include_archived=False):
    with old.connect() as db:
        rows = db.execute(
            "SELECT * FROM projects WHERE ?=1 OR archived=0 ORDER BY created,project_id",
            (int(bool(include_archived)),),
        ).fetchall()
        has_leases = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone() is not None
        out = []
        for row in rows:
            item = project_view(row)
            item["cards"] = _project_card_stats(db, row["project_id"])
            if has_leases:
                item["leases"] = [
                    lease_view(lr) for lr in db.execute(
                        "SELECT * FROM folder_leases WHERE state IN ('active','queued') ORDER BY created,lease_id"
                    ).fetchall()
                    if folders_overlap(lr["folder"], row["root_path"])
                ]
            else:
                item["leases"] = []
            out.append(item)
        return out


def project_show(slug):
    slug = valid_slug(slug)
    with old.connect() as db:
        row = db.execute("SELECT * FROM projects WHERE project_id=?", (slug,)).fetchone()
        if row is None:
            raise ValueError("unknown project")
        trusted = db.execute(
            "SELECT 1 FROM roots WHERE host=? AND root=?",
            (row["host"], row["root_path"]),
        ).fetchone() is not None
        card_rows = db.execute(JOIN + " WHERE d.project_id=? ORDER BY t.created", (slug,)).fetchall()
        cards = [_with_lifecycle(db, view(r)) for r in card_rows]
        stats = _project_card_stats(db, slug)
        has_leases = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone() is not None
        leases = [
            lease_view(lr) for lr in db.execute(
                "SELECT * FROM folder_leases WHERE state IN ('active','queued') ORDER BY created,lease_id"
            ).fetchall()
            if folders_overlap(lr["folder"], row["root_path"])
        ] if has_leases else []
    root_dir = Path(row["root_path"])
    return {
        **project_view(row),
        "folder_exists": root_dir.is_dir(),
        "git_initialized": (root_dir / ".git").exists(),
        "trusted_root": trusted,
        "cards_summary": stats,
        "leases": leases,
        "cards": cards,
    }


def project_archive(slug):
    slug = valid_slug(slug)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM projects WHERE project_id=?", (slug,)).fetchone()
        if row is None:
            raise ValueError("unknown project")
        active = [
            r[0]
            for r in db.execute(
                "SELECT task_id FROM dispatch WHERE project_id=? AND archived=0 ORDER BY task_id",
                (slug,),
            )
        ]
        if active:
            raise ValueError("project has active non-archived tasks: " + ", ".join(active[:5]))
        if not row["archived"]:
            db.execute("UPDATE projects SET archived=1 WHERE project_id=?", (slug,))
            row = db.execute("SELECT * FROM projects WHERE project_id=?", (slug,)).fetchone()
    return project_view(row)


def accept_card(db, *, task_id, title, brief, preset, host, folder, source, refs, capabilities,
                project_id, norm_wm, norm_op, norm_sl, allow_dirty, parent=None):
    """Insert or replay a validated card inside the caller's write transaction."""
    if project_id is not None:
        proj = db.execute("SELECT * FROM projects WHERE project_id=?", (project_id,)).fetchone()
        if proj is None:
            raise ValueError("unknown project")
        if proj["archived"]:
            raise ValueError("project is archived")
        if host != proj["host"]:
            raise ValueError("project host mismatch")
        if folder is None:
            folder = proj["root_path"]
        elif not PurePosixPath(folder).is_relative_to(PurePosixPath(proj["root_path"])):
            raise ValueError("folder outside project root")
    fp_parts = [title,brief,preset,host,folder,source,refs,capabilities]
    if project_id is not None:
        fp_parts.append(project_id)
    if norm_wm is not None or norm_op is not None or norm_sl is not None or allow_dirty:
        fp_parts.append({"write_mode": norm_wm, "owned_paths": norm_op, "shared_locks": norm_sl, "allow_dirty": allow_dirty})
    if parent:
        fp_parts.append([parent["task_id"], parent["run_id"]])
    digest = hashlib.sha256(json.dumps(fp_parts,sort_keys=True).encode()).hexdigest()
    row = db.execute("SELECT run_id,fingerprint FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if row:
        if digest != row["fingerprint"]:
            raise ValueError("conflicting task ID")
        return dict(task_id=task_id,run_id=row["run_id"],accepted=False)
    roots = db.execute("SELECT root FROM roots WHERE host=?", (host,))
    if not any(PurePosixPath(folder).is_relative_to(r[0]) for r in roots):
        raise ValueError("unapproved host/folder")
    now = time.time()
    run = str(uuid.uuid4())
    db.execute("""INSERT INTO tasks(task_id,title,harness,host_ref,adapter,phase,summary,created,verified_at)
                  VALUES (?,?,?,?,'dispatcher','queued','Заявка принята',?,?)""",(task_id,title,preset,host,now,now))
    db.execute("""INSERT INTO dispatch(task_id,run_id,fingerprint,brief,requested_model,effort,folder,source,refs,project_id,write_mode,owned_paths,shared_locks,allow_dirty)
                  VALUES (?,?,?,?,?,'medium',?,?,?,?,?,?,?,?)""",
               (task_id,run,digest,brief,PRESETS[preset],folder,source,json.dumps(refs),project_id,
                norm_wm, json.dumps(norm_op) if norm_op is not None else None,
                json.dumps(norm_sl) if norm_sl is not None else None, int(allow_dirty)))
    db.execute("INSERT INTO capability_check VALUES (?,?,'pending',NULL)",(run,json.dumps(capabilities)))
    if parent:
        db.execute("UPDATE dispatch SET parent_task_id=?,depth=? WHERE task_id=?",
                   (parent["task_id"], parent["depth"] + 1, task_id))
        db.execute("INSERT INTO work_edges VALUES (?,?,?,?,?,?)",
                   (parent["task_id"], parent["run_id"], task_id, run,folder,preset))
    snapshot(db,task_id,"accepted")
    return dict(task_id=task_id,run_id=run,accepted=True)


def create(title, brief, preset, host, folder=None, task_id=None, source=None, refs=None, capabilities=None, request_key=None, start=None, project_id=None, write_mode=None, owned_paths=None, shared_locks=None, allow_dirty=False):
    if request_key is not None:
        bounded(request_key,256)
        if task_id is not None:
            raise ValueError("choose task_id or request_key")
        task_id = str(uuid.uuid5(uuid.NAMESPACE_URL,"agent-status/request/"+request_key))
    if task_id is None:
        task_id = str(uuid.uuid4())
    path_for(task_id)
    bounded(title, 256)
    bounded(brief, BRIEF_LIMIT)
    if start not in (None, "work", "dialogue"):
        raise ValueError("start must be work or dialogue")
    if preset not in PRESETS:
        raise ValueError("unknown preset")
    if host in HOST_PRESETS and preset not in HOST_PRESETS[host]:
        raise ValueError("preset unavailable on this host")
    if project_id is not None:
        project_id = valid_slug(project_id)
    if folder is not None:
        folder = str(absolute(folder))
    if folder is None and project_id is None:
        raise ValueError("folder or project_id is required")
    if source is not None:
        absolute(source)
    refs = [] if refs is None else refs
    check_refs(refs)
    capabilities = ["read"] if capabilities is None else capabilities
    if (not isinstance(capabilities,list) or not all(isinstance(c,str) and old.ID.fullmatch(c) for c in capabilities)
            or len(capabilities)>32):
        raise ValueError("invalid declared capabilities")
    capabilities = sorted(set(["read",*capabilities]))
    if not isinstance(allow_dirty, bool):
        raise ValueError("allow_dirty must be boolean")
    norm_wm, norm_op, norm_sl = normalize_lease_spec(write_mode, owned_paths, shared_locks)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure_lease_schema(db)
        result = accept_card(db, task_id=task_id, title=title, brief=brief, preset=preset, host=host,
                             folder=folder, source=source, refs=refs, capabilities=capabilities,
                             project_id=project_id, norm_wm=norm_wm, norm_op=norm_op, norm_sl=norm_sl,
                             allow_dirty=allow_dirty)
        if not result["accepted"]:
            return result
        folder = get(db, task_id)["folder"]
        run = result["run_id"]
    flush(task_id)
    result = dict(task_id=task_id,run_id=run,accepted=True)
    if start:
        # Готовый бриф сразу запускает сессию: карточка без старта не остаётся «в буфере».
        import dialogue
        try:
            result["start"] = dialogue.start(
                task_id, run, work_folder=folder if start=="work" else None,
                write_mode=norm_wm, owned_paths=norm_op, shared_locks=norm_sl, allow_dirty=allow_dirty,
            )
        except (ValueError,OSError) as exc:
            result["start"] = dict(state="not_started",error=str(exc))
    return result


def manage(action, task_id, revision, token=None, title=None, brief=None, refs=None, comment=None,
           archive_reason=None, evidence=None, main_task=None, confirmation=None, author=None):
    import lifecycle
    released_folders = []
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = get(db,task_id)
        if row["revision"] != revision:
            raise ValueError("revision changed; read again")
        if action == "comment":
            db.execute("INSERT INTO task_comments(task_id,created,body) VALUES (?,?,?)",
                       (task_id, time.time(), bounded(comment, 8192)))
        elif action == "edit":
            if refs is not None:
                check_refs(refs)
            db.execute("UPDATE tasks SET title=COALESCE(?,title) WHERE task_id=?", (bounded(title,256) if title is not None else None,task_id))
            db.execute("UPDATE dispatch SET brief=COALESCE(?,brief),refs=COALESCE(?,refs) WHERE task_id=?",
                       (bounded(brief,BRIEF_LIMIT) if brief is not None else None,json.dumps(refs) if refs is not None else None,task_id))
        elif action == "archive":
            # Архив только с причиной и доказательством (жизненный цикл 2026-12-07); история и материалы сохраняются.
            checked = lifecycle.check_archive(db,row,archive_reason,evidence,main_task,confirmation,author)
            db.execute("UPDATE dispatch SET generation=generation+1,archived=1 WHERE task_id=?", (task_id,))
            lifecycle.record_archive(db,row,checked)
            released_folders = release_leases_in_db(db, task_id=task_id)
        elif action == "restore":
            db.execute("UPDATE dispatch SET generation=generation+1,archived=0 WHERE task_id=?", (task_id,))
            lifecycle.record_restore(db,row,author or "unknown")
        elif row["phase"] in END or row["archived"]:
            raise ValueError("inactive task")
        elif action == "close":
            db.execute("UPDATE tasks SET phase='closed',summary='Закрыто вручную',verified_at=? WHERE task_id=?", (time.time(),task_id))
            released_folders = release_leases_in_db(db, task_id=task_id)
        elif action == "prepare_cancel":
            token = str(uuid.uuid4())
            db.execute("UPDATE dispatch SET cancel_token=? WHERE task_id=?", (token,task_id))
        elif action == "confirm_cancel" and token and token == row["cancel_token"]:
            db.execute("UPDATE dispatch SET cancel_requested=1,cancel_token=NULL WHERE task_id=?", (task_id,))
            released_folders = release_leases_in_db(db, task_id=task_id)
        else:
            raise ValueError("invalid operation or confirmation")
        snapshot(db,task_id,action)
        result = view(get(db,task_id))
    flush(task_id)
    if released_folders:
        import dialogue
        for f in released_folders:
            with contextlib.suppress(Exception):
                dialogue.wake_queued(f)
    if action == "confirm_cancel" and row["adapter"]=="dispatcher":
        subprocess.Popen(SELF+["_deliver_cancel",task_id],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL,start_new_session=True)
    if action == "prepare_cancel":
        result["confirmation_token"] = token
    return result


def preflight(row):
    """Evaluate only the registered synthetic profile. No remote or credential access."""
    profile_path = BASE/"fake-profiles"/row["host_ref"]/(hashlib.sha256(row["folder"].encode()).hexdigest()+".json")
    allowed = HOST_PRESETS.get(row["host_ref"], tuple(PRESETS))
    if row["harness"] not in allowed:
        return "harness_unavailable"
    profile = {"harnesses":list(allowed),"authenticated":True,"folder_exists":True,
               "readable":True,"writable":True,"available_dependencies":[]}
    if profile_path.exists():
        try:
            supplied = json.loads(profile_path.read_text())
            if isinstance(supplied,dict):
                supplied.pop("operations",None)  # Legacy profiles listed actions; ordinary work inherits account rights.
                supplied.setdefault("available_dependencies",[])
            if not isinstance(supplied,dict) or set(supplied)!=set(profile):
                raise ValueError()
            for flag in ("authenticated","folder_exists","readable","writable"):
                if type(supplied[flag]) is not bool:
                    raise ValueError()
            for field in ("harnesses","available_dependencies"):
                if not isinstance(supplied[field],list) or not all(isinstance(v,str) for v in supplied[field]):
                    raise ValueError()
            profile = supplied
        except (OSError,ValueError):
            return "profile_invalid"
    caps = json.loads(row["capabilities"] or '["read"]')
    if row["harness"] not in profile["harnesses"]:
        return "harness_unavailable"
    if not profile["authenticated"]:
        return "auth_missing"
    if not profile["folder_exists"]:
        return "folder_missing"
    if not profile["readable"]:
        return "folder_not_readable"
    if "write" in caps and not profile["writable"]:
        return "folder_not_writable"
    for dependency in caps:
        if dependency not in ("read","write") and dependency not in profile["available_dependencies"]:
            return "dependency_missing/"+dependency
    return None


def fake_worker(task_id, scenario, input_root=None, request_id=None):
    """Operator-only local counterpart of a remote launcher, keyed by run identity."""
    with old.connect() as db:
        row = get(db,task_id)
    if row["adapter"] != "dispatcher" or row["archived"] or row["phase"] in END:
        raise ValueError("inactive or legacy task")
    run = row["run_id"]
    folder = path_for(task_id)
    target = BASE / "fake-host" / run / "snapshot.json"
    target.parent.mkdir(parents=True,exist_ok=True)
    with (target.parent / ".lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        prior = json.loads(target.read_text()) if target.exists() else {}
        if prior.get("phase") in END:
            return {"run_id":run,"duplicate":True}
        with old.connect() as db:
            row = get(db,task_id)
        if row["archived"] or row["phase"] in END:
            raise ValueError("inactive task")
        if request_id and prior.get("request_id") != request_id:
            raise ValueError("obsolete request")
        if prior.get("reason") == "needs_sudo" and not row["cancel_requested"]:
            scope = dict(host=row["host_ref"],task_id=task_id,run_id=run,request_id=request_id)
            if not request_id or not fixture_approval.completed(target.parent/"fixture-audit.sqlite",scope):
                return {"phase":"waiting_for_user","reason":"needs_sudo","run_id":run}
        if row["cancel_requested"]:
            scenario = "cancelled"
        if scenario != "cancelled":
            blocker = preflight(row)
            with old.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                current = get(db,task_id)
                if current["archived"] or current["phase"] in END:
                    return {"run_id":run,"superseded":True}
                db.execute("UPDATE capability_check SET preflight=?,blocker=? WHERE run_id=?",
                           ("blocked" if blocker else "passed",blocker,run))
                if blocker:
                    db.execute("UPDATE tasks SET phase='waiting_for_user',summary=?,verified_at=? WHERE task_id=?",
                               ("Предварительная проверка: "+blocker,time.time(),task_id))
                    db.execute("UPDATE dispatch SET waiting_reason='preflight' WHERE task_id=?",(task_id,))
                snapshot(db,task_id,"preflight_blocked" if blocker else "preflight_passed")
            flush(task_id)
            if blocker:
                return {"run_id":run,"phase":"waiting_for_user","preflight":"blocked","blocker":blocker}
        if row["source"] and not row["staged_hash"] and scenario != "cancelled":
            if not input_root:
                raise ValueError("provide trusted local --input-root")
            src = Path(row["source"]).resolve(strict=True)
            if not src.is_relative_to(Path(input_root).resolve(strict=True)) or folder.resolve().is_relative_to(src):
                raise ValueError("source outside input root or recursive copy")
            with tempfile.TemporaryDirectory(dir=folder) as temp:
                bundle = Path(temp)/"bundle"
                bundle.mkdir()
                digest = hashlib.sha256()
                def copy(p, dest):
                    mode = p.lstat().st_mode
                    digest.update(json.dumps([str(dest.relative_to(bundle)),stat.S_IFMT(mode)]).encode()+b"\n")
                    if stat.S_ISDIR(mode):
                        dest.mkdir()
                        for child in sorted(p.iterdir()):
                            copy(child,dest/child.name)
                    elif stat.S_ISREG(mode):
                        sha = hashlib.sha256()
                        with p.open("rb") as reader, dest.open("xb") as writer:
                            while chunk := reader.read(1024*1024):
                                sha.update(chunk)
                                writer.write(chunk)
                        digest.update(sha.digest())
                    else:
                        raise ValueError("unsupported source entry")
                copy(src,bundle/src.name)
                checksum = digest.hexdigest()
                dest = folder/"materials"/checksum
                if not dest.exists():
                    os.rename(bundle,dest)
                with old.connect() as db:
                    db.execute("UPDATE dispatch SET staged_hash=? WHERE task_id=?", (checksum,task_id))
        with old.connect() as db:
            current = get(db,task_id)
        if current["phase"] in END or current["archived"]:
            return {"run_id":run,"superseded":True}
        if current["cancel_requested"]:
            scenario = "cancelled"
        session = prior.get("session_id",str(uuid.uuid4()))
        reason, answer = None, None
        # This executable is shipped with the prototype and has no tool or model access.
        try:
            process = subprocess.run([sys.executable,"-B",str(Path(__file__).with_name("fixture_harness.py")),
                                      row["harness"],scenario,session],stdin=subprocess.DEVNULL,
                                     capture_output=True,timeout=2,check=True,cwd=folder)
            message = json.loads(process.stdout)
            if message["kind"]=="adapter_block":
                reason = message["reason"]
                phase = "error" if reason=="eacces" else "waiting_for_user"
            else:
                phase, answer = message["phase"], message["short_answer"]
        except subprocess.TimeoutExpired:
            phase, reason = "error", "harness_timeout"
        event = dict(run_id=run,seq=prior.get("seq",0)+1,session_id=session,phase=phase,
                     observed=time.time(),model="fixture/"+row["harness"],effort="medium",answer=answer,
                     reason=reason,request_id=str(uuid.uuid4()) if reason=="needs_sudo" else None,
                     blocked_step="fixture.configure_service" if reason=="needs_sudo" else None)
        atomic(target,json.dumps(event,ensure_ascii=False))
        return {"run_id":run,"seq":event["seq"],"phase":phase}


def start_fixture(task_id):
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        row = get(db,task_id)
        if row["adapter"]!="dispatcher" or row["phase"] in END or row["archived"]:
            raise ValueError("inactive or unmanaged task")
        inserted = db.execute("INSERT OR IGNORE INTO fixture_launch(run_id,state) VALUES (?,'pending')",
                              (row["run_id"],)).rowcount
        state = db.execute("SELECT state FROM fixture_launch WHERE run_id=?",(row["run_id"],)).fetchone()[0]
    if state in ("pending","delivery_failed","preflight_blocked"):
        subprocess.Popen(SELF+["_launch_fixture",task_id],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL,start_new_session=True)
    return dict(task_id=task_id,run_id=row["run_id"],accepted=bool(inserted),launch_state=state)


def launch_fixture(task_id):
    # A crash releases the OS lock. Recovery reuses run_id and any published terminal snapshot.
    with (path_for(task_id)/".fixture-launch.lock").open("a") as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return
        with old.connect() as db:
            row = get(db,task_id)
            state = db.execute("SELECT state FROM fixture_launch WHERE run_id=?",(row["run_id"],)).fetchone()
            if state is None or state[0]=="finished":
                return
        try:
            result = fake_worker(task_id,"success",os.environ.get("AGENT_STATUS_INPUT_ROOT"))
            state = "preflight_blocked" if result.get("blocker") else "finished"
        except (OSError,ValueError):
            state = "delivery_failed"
        with old.connect() as db:
            db.execute("UPDATE fixture_launch SET state=? WHERE run_id=?",(state,row["run_id"]))
            snapshot(db,task_id,state)
        flush(task_id)
        if state=="finished":
            refresh([task_id])


def resume(task_id, request_id):
    with old.connect() as db:
        row = get(db,task_id)
    if (row["adapter"]!="dispatcher" or row["archived"] or row["phase"]!="waiting_for_user"
            or row["waiting_reason"]!="needs_sudo" or not request_id or request_id!=row["request_id"]):
        raise ValueError("no matching blocked request")
    # Only a synthetic host can provide this proof. The MCP cannot create it.
    result = fake_worker(task_id,"running",request_id=request_id)
    return {**result, **refresh([task_id])}


def read_remote(run):
    if str(uuid.UUID(run)) != run:
        raise ValueError("invalid run")
    with (BASE/"fake-host"/run/"snapshot.json").open("rb") as f:
        raw = f.read(8193)
    if len(raw)>8192:
        raise ValueError("oversized snapshot")
    sys.stdout.buffer.write(raw)


def probe(poll, task):
    start = time.time()
    deadline = poll["deadline"]
    outcome, event = "unsupported_transport", None
    if task["adapter"]=="dialogue":
        outcome="channel_observed"
    if task["adapter"] == "dispatcher" and deadline > start:
        try:
            p = subprocess.run(SELF+["_read",task["run_id"]],stdin=subprocess.DEVNULL,
                               capture_output=True,timeout=min(1.5,deadline-start),check=True)
            e = json.loads(p.stdout)
            if e["run_id"] != task["run_id"] or type(e["seq"]) is not int or e["seq"]<1 or e["phase"] not in PHASE:
                raise ValueError()
            if not old.SESSION.fullmatch(e["session_id"]) or e["effort"]!="medium" or e["model"]!="fixture/"+task["harness"]:
                raise ValueError()
            if not 0 < e["observed"] <= time.time() or (e["answer"] is not None and not bounded(e["answer"],2048)):
                raise ValueError()
            if e.get("reason") not in (None,"auth_missing","ssh_unknown","eacces","needs_sudo","harness_timeout"):
                raise ValueError()
            if e.get("reason")=="needs_sudo" and (e["phase"]!="waiting_for_user" or
                    e["blocked_step"]!="fixture.configure_service" or not old.SESSION.fullmatch(e["request_id"])):
                raise ValueError()
            event, outcome = e, "verified"
        except subprocess.TimeoutExpired:
            outcome = "timeout"
        except (subprocess.CalledProcessError,OSError):
            outcome = "unreachable"
        except (TypeError,ValueError,KeyError):
            outcome = "malformed"
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        now = time.time()
        row = get(db,task["task_id"])
        if now >= deadline:
            outcome,event = "budget_exceeded",None
        elif (row["archived"] or row["phase"] in END or row["probe_sequence"]>=poll["seq"] or
              row["generation"]!=db.execute("SELECT generation FROM poll_guard WHERE poll_id=? AND task_id=?",
                                             (poll["poll_id"],row["task_id"])).fetchone()[0]):
            outcome,event = "superseded",None
        if outcome=="channel_observed":
            import dialogue
            conv=dialogue.reconcile(db,row)
            if not conv or conv["state"] not in dialogue.ACTIVE:
                outcome="channel_closed"
        updated = db.execute("""UPDATE results SET started=?,finished=?,outcome=?,attempts=1,observed_phase=?
                            WHERE task_id=? AND poll_id=? AND finished IS NULL""",
                            (start,now,outcome,event and event["phase"],task["task_id"],poll["poll_id"])).rowcount
        if not updated or outcome=="superseded":
            return
        key = row["task_id"]
        if event and event["seq"]>row["remote_seq"] and (row["preflight"]!="blocked" or event["phase"]=="cancelled"):
            db.execute("""UPDATE tasks SET phase=?,summary=?,session_id=?,verified_at=?,verified_event='snapshot' WHERE task_id=?""",
                       (event["phase"],"Подтверждено локальным тестовым транспортом",event["session_id"],event["observed"],key))
            db.execute("""UPDATE dispatch SET actual_model=?,actual_effort=?,last_answer=COALESCE(?,last_answer),remote_seq=?,waiting_reason=?,request_id=?,blocked_step=?
                         WHERE task_id=?""",(event["model"],event["effort"],event["answer"],event["seq"],event.get("reason"),event.get("request_id"),event.get("blocked_step"),key))
        db.execute("UPDATE tasks SET checked_at=?,last_probe=?,probe_sequence=? WHERE task_id=?", (now,outcome,poll["seq"],key))
        snapshot(db,key,outcome)
    flush(key)


def refresh(task_ids=None):
    return enqueue(task_ids,None)


def enqueue(task_ids,slot):
    if task_ids is not None and (not isinstance(task_ids,list) or not all(isinstance(k,str) for k in task_ids) or len(set(task_ids))!=len(task_ids)):
        raise ValueError("select distinct tasks")
    now = time.time()
    poll = str(uuid.uuid4())
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        rows = [get(db,k) for k in task_ids] if task_ids is not None else db.execute(JOIN+" ORDER BY COALESCE(t.checked_at,0)").fetchall()
        ids = [r["task_id"] for r in rows if not r["archived"] and r["phase"] not in END]
        if slot is not None:
            ids = [k for k in ids if db.execute("INSERT OR IGNORE INTO schedule_slots VALUES (?,?)",(slot,k)).rowcount]
            if not ids:
                return None
        db.execute("INSERT INTO polls(poll_id,mode,started,deadline) VALUES (?,'snapshot',?,?)",(poll,now,now+4*max(1,(len(ids)+19)//20)))
        db.executemany("INSERT INTO results(poll_id,task_id) VALUES (?,?)",[(poll,k) for k in ids])
        db.execute("""INSERT INTO poll_guard SELECT ?,d.task_id,d.generation FROM dispatch d JOIN results r USING(task_id)
                      WHERE r.poll_id=?""",(poll,poll))
    try:
        subprocess.Popen(SELF+["_poll",poll],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
    except OSError:
        old.finish_poll(poll,"worker_start_error")
    return {"poll_id":poll}


def bounded_probe(poll,task,slots):
    """Share the 20 read slots across overlapping manual and scheduled batches."""
    deadline=time.monotonic()+max(0,poll["deadline"]-time.time())
    while time.monotonic()<deadline:
        for index in range(20):
            with (slots/str(index)).open("a") as slot:
                try:
                    fcntl.flock(slot,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                return probe(poll,task)
        time.sleep(.03)
    with old.connect() as db:
        db.execute("""UPDATE results SET finished=?,attempts=0,outcome='budget_exceeded'
                      WHERE poll_id=? AND task_id=? AND finished IS NULL""",
                   (time.time(),poll["poll_id"],task["task_id"]))


def worker(poll):
    with old.connect() as db:
        data = db.execute("SELECT * FROM polls WHERE poll_id=?",(poll,)).fetchone()
        rows = [get(db,r[0]) for r in db.execute("SELECT task_id FROM results WHERE poll_id=?", (poll,))]
    try:
        slots=BASE/".probe-slots"
        slots.mkdir(exist_ok=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            list(pool.map(lambda t: bounded_probe(data,t,slots), rows))
    finally:
        old.finish_poll(poll,"worker_incomplete")


def cached(task_id=None, include_archived=False, project_id=None):
    if project_id is not None:
        project_id = valid_slug(project_id)
    with old.connect() as db:
        if task_id is not None:
            path_for(task_id)
            row = get(db,task_id)
            row_proj = row["project_id"] if "project_id" in row.keys() else None
            if project_id is not None and row_proj != project_id:
                raise ValueError("task does not belong to project")
            return _with_lifecycle(db,view(row))
        return [_with_lifecycle(db,view(r)) for r in db.execute(JOIN+" ORDER BY t.created")
                if (include_archived or not r["archived"])
                and (project_id is None or (r["project_id"] if "project_id" in r.keys() else None) == project_id)]


def _with_lifecycle(db, value):
    """«Ответ получен» — не финал: к карточке добавляется вычисленная стадия жизненного цикла."""
    import lifecycle
    try:
        lc = lifecycle.derive(db, value["task_id"])
        value["lifecycle"] = {k: lc.get(k) for k in ("user_state","user_reason","user_next_step","undelivered","stage","stage_ru","owner","next_step","question_to","launch_confirmed","stale","flags","since","completion","supervisor","consultations_count","consultations")}
        value["consultations_count"] = lc.get("consultations_count", 0)
        value["consultations"] = lc.get("consultations", [])
    except Exception as exc:  # чтение кеша не должно падать из-за слоя жизненного цикла
        value["lifecycle"] = {"error": str(exc)}
        value.setdefault("consultations_count", 0)
        value.setdefault("consultations", [])
    return value


def comments(task_id, before=None):
    path_for(task_id)
    if before is not None and (type(before) is not int or before < 1):
        raise ValueError("invalid comment cursor")
    with old.connect() as db:
        get(db, task_id)
        rows = db.execute(
            """SELECT entry,created,body FROM task_comments
               WHERE task_id=? AND (? IS NULL OR entry<?) ORDER BY entry DESC LIMIT 21""",
            (task_id, before, before),
        ).fetchall()
    return {
        "comments": [dict(entry=row["entry"], created_at=old.utc(row["created"]), body=row["body"])
                     for row in rows[:20]],
        "before": rows[19]["entry"] if len(rows) > 20 else None,
    }


def availability():
    return {host: {preset: PRESETS[preset] for preset in allowed}
            for host, allowed in HOST_PRESETS.items()}


def tick():
    ids = [r["task_id"] for r in cached() if r["phase"] not in END]
    slot = int(time.time()//300)
    result=enqueue(ids,slot)
    _completion_tick()
    return [result] if result else []


def _completion_tick():
    """Страховка автовыдачи (completion.py, владелец completion-example): записи после включения политики auto без единой попытки
    (процесс из register_file не стартовал). Отдельный процесс: tick не ждёт отправку; sending/uncertain не трогаются."""
    with contextlib.suppress(Exception):
        import completion
        if completion.policy()["mode"] == "auto":
            subprocess.Popen([sys.executable, "-B", str(Path(__file__).resolve().with_name("completion.py")), "auto-tick", "--only-unstarted"],
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, close_fds=True)


def rpc(name,args,*_):
    import dialogue
    operations = {"start_dialogue":dialogue.start,"clarify":dialogue.clarify,"dialogue":dialogue.journal,"create":create,"read":cached,"manage":manage,"refresh":refresh,"result":old.poll_result,
                  "resume":resume,"start_fixture":start_fixture,"comments":comments,
                  "lifecycle":_lifecycle_board,"lifecycle_note":_lifecycle_note}
    try:
        return operations[name](**args)
    except (KeyError,TypeError) as e:
        raise ValueError("invalid operation or parameters") from e


def _lifecycle_board(task_id=None, include_archived=False, stale_only=False, project_id=None):
    import lifecycle
    return lifecycle.board(task_id, include_archived, stale_only, project_id=project_id)


def _lifecycle_note(task_id, stage, owner, next_step, author, question_to=None, decision_data=None, report=None, reason=None):
    import lifecycle
    return lifecycle.note(task_id, stage, owner, next_step, author, question_to, decision_data, report, reason)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="op",required=True)
    for name in ("init","mcp","tick","runner","availability"):
        cmd.add_parser(name)
    for name in ("create","manage","lifecycle-note","release-qa","release-send","release-resolve","release-reissue","restart-deliver"):
        cmd.add_parser(name).add_argument("json_file",help="JSON object or - for stdin")
    cmd.add_parser("release-status").add_argument("task_id")
    cmd.add_parser("completion",help="завершение карточки: register|accept|plan|route-check|deliver|resolve|status|skeleton|hook|add-root").add_argument("args",nargs=argparse.REMAINDER)
    cmd.add_parser("consult",help="read-only консультации глубины 1: run | list | mcp").add_argument("args",nargs=argparse.REMAINDER)
    cmd.add_parser("restart-status").add_argument("task_id")
    p = cmd.add_parser("lifecycle")
    p.add_argument("task_id",nargs="?")
    p.add_argument("--all",action="store_true")
    p.add_argument("--stale",action="store_true",help="только устаревшие и карточки с флагами")
    p.add_argument("--project",dest="project_id")
    p = cmd.add_parser("read")
    p.add_argument("task_id",nargs="?")
    p.add_argument("--all",action="store_true")
    p.add_argument("--project",dest="project_id")
    p = cmd.add_parser("project",help="проекты с автосозданием папок: create | list | show | archive")
    proj_cmd = p.add_subparsers(dest="project_op",required=True)
    pc = proj_cmd.add_parser("create")
    pc.add_argument("slug")
    pc.add_argument("--title",required=True)
    pc.add_argument("--host",default="mac")
    pc.add_argument("--init-git",action="store_true")
    pc.add_argument("--default-harness")
    pc.add_argument("--delegate-preset", action="append", choices=PRESETS)
    pc.add_argument("--delegate-depth", type=int, choices=(1,2))
    pl = proj_cmd.add_parser("list")
    pl.add_argument("--all",action="store_true")
    proj_cmd.add_parser("show").add_argument("slug")
    proj_cmd.add_parser("archive").add_argument("slug")
    p = cmd.add_parser("comments")
    p.add_argument("task_id")
    p.add_argument("--before",type=int)
    cmd.add_parser("refresh").add_argument("ids",nargs="*")
    for name in ("result","_read","_poll"):
        cmd.add_parser(name).add_argument("id")
    p = cmd.add_parser("fixture")
    p.add_argument("task_id")
    p.add_argument("scenario",choices=["running","waiting","success","denied","hang","needs_sudo","auth_missing","ssh_unknown","eacces"])
    p.add_argument("--input-root")
    for name in ("start-fixture","_launch_fixture","_deliver_cancel"):
        cmd.add_parser(name).add_argument("task_id")
    p = cmd.add_parser("start-dialogue")
    p.add_argument("task_id")
    p.add_argument("run_id")
    p = cmd.add_parser("start-work")
    p.add_argument("task_id")
    p.add_argument("run_id")
    p.add_argument("folder")
    p.add_argument("--profile",choices=["colloquium_full_trust"])
    p.add_argument("--write-mode",dest="write_mode",choices=list(WRITE_MODES))
    p.add_argument("--owned-path",dest="owned_paths",action="append")
    p.add_argument("--shared-lock",dest="shared_locks",action="append")
    p.add_argument("--allow-dirty",dest="allow_dirty",action="store_true",default=None)
    p.add_argument("--strict-read-isolation",dest="strict_read_isolation",action="store_true")
    p = cmd.add_parser("lock",help="ручная блокировка папки/проекта от имени человека (щит оператора)")
    p.add_argument("target",help="путь к папке или slug проекта")
    p.add_argument("paths",nargs="*",help="опциональные относительные owned_paths внутри папки")
    p.add_argument("--owner",default="alex")
    p.add_argument("--shared-lock",dest="shared_locks",action="append")
    p = cmd.add_parser("unlock",help="снять ручную блокировку по lease_id или папке/проекту")
    p.add_argument("target",help="lease_id, путь к папке или slug проекта")
    p = cmd.add_parser("release-lock",help="освободить folder_leases карточки и пробудить очередь")
    p.add_argument("task_id")
    p = cmd.add_parser("locks",help="список активных и очередных folder_leases")
    p.add_argument("target",nargs="?",help="опционально папка или slug проекта")
    p.add_argument("--all",action="store_true")
    p = cmd.add_parser("apply-profile")
    p.add_argument("task_id")
    p.add_argument("profile",choices=["colloquium_full_trust"])
    p.add_argument("text",nargs="?")
    p.add_argument("--key",required=True)
    p = cmd.add_parser("recover-work")
    p.add_argument("task_id")
    p.add_argument("text")
    p.add_argument("--key",required=True)
    p.add_argument("--checkpoint",required=True,help="verified checkpoint file inside the work folder")
    cmd.add_parser("recovery-check").add_argument("task_id")
    p = cmd.add_parser("promote-work")
    p.add_argument("task_id")
    p.add_argument("folder")
    p.add_argument("text",nargs="?")
    p.add_argument("--key",required=True)
    p.add_argument("--continue-session",action="store_true")
    p.add_argument("--profile",choices=["colloquium_full_trust"])
    p.add_argument("--write-mode",dest="write_mode",choices=list(WRITE_MODES))
    p.add_argument("--owned-path",dest="owned_paths",action="append")
    p.add_argument("--shared-lock",dest="shared_locks",action="append")
    p.add_argument("--allow-dirty",dest="allow_dirty",action="store_true",default=None)
    p.add_argument("--strict-read-isolation",dest="strict_read_isolation",action="store_true")
    p = cmd.add_parser("resume-work")
    p.add_argument("task_id")
    p.add_argument("text")
    p.add_argument("--key",required=True)
    p = cmd.add_parser("_conversation")
    p.add_argument("task_id")
    p.add_argument("run_id")
    cmd.add_parser("dialogue").add_argument("task_id")
    p = cmd.add_parser("clarify")
    p.add_argument("task_id")
    p.add_argument("text",nargs="?")
    p.add_argument("--key")
    p.add_argument("--require-receipt",type=float,metavar="SECONDS",help="ждать квитанции сессии; без неё код выхода 4")
    p = cmd.add_parser("delivery")
    p.add_argument("task_id")
    p.add_argument("--key")
    p = cmd.add_parser("retry")
    p.add_argument("task_id")
    p.add_argument("key")
    p.add_argument("--author",default="coordinator")
    p = cmd.add_parser("redirect")
    p.add_argument("task_id")
    p.add_argument("key")
    p.add_argument("to_task")
    p.add_argument("--author",default="coordinator")
    p = cmd.add_parser("resume")
    p.add_argument("task_id")
    p.add_argument("request_id")
    p = cmd.add_parser("fixture-profile")
    p.add_argument("host")
    p.add_argument("folder")
    p.add_argument("file")
    p = cmd.add_parser("trust-root")
    p.add_argument("host")
    p.add_argument("root")
    p = cmd.add_parser("supervisor",help="автодоведение: status | tick | policy off|observe|act")
    p.add_argument("action",choices=("status","tick","policy"))
    p.add_argument("mode",nargs="?")
    p.add_argument("--author",default="coordinator")
    cmd.add_parser("_supervisor")
    a = parser.parse_args()
    if a.op not in ("_supervisor","_read","_poll","init"):
        with contextlib.suppress(Exception):   # автодоведение: единственный процесс супервизора поднимает сам диспетчер (без cron)
            import supervisor
            supervisor.ensure_running()
    if a.op == "_supervisor":
        import supervisor
        return supervisor.serve()
    if a.op == "supervisor":
        import supervisor
        if a.action == "status":
            value = supervisor.status()
        elif a.action == "tick":
            value = supervisor.tick()
        else:
            value = supervisor.set_policy(a.mode, a.author)
        print(json.dumps(value, ensure_ascii=False, default=str))
        return
    if a.op == "_read":
        return read_remote(a.id)
    if a.op == "init":
        return initialize()
    if a.op == "completion":
        import completion
        sys.exit(completion.main(a.args))   # код выхода completion (3 = блок/не доставлено, 2 = ошибка) не теряется
    if a.op == "consult":
        import consult
        sys.exit(consult.main(a.args))
    if a.op == "release-reissue":
        import release
        with contextlib.nullcontext(sys.stdin.buffer) if a.json_file=="-" else open(a.json_file,"rb") as f:
            j = json.loads(f.read(64*1024))
        v = release.reissue(j.get("task_id"), j.get("file"), j.get("archive_entry"), j.get("request"), j.get("caption"), j.get("author"))
        print(json.dumps(v, ensure_ascii=False))
        sys.exit(0 if v["status"] == "sent" else 3)
    if a.op in ("release-qa","release-send","release-resolve"):
        import release
        with contextlib.nullcontext(sys.stdin.buffer) if a.json_file=="-" else open(a.json_file,"rb") as f:
            args = json.loads(f.read(96*1024))
        if a.op=="release-qa":
            value = release.record_qa(args["task_id"],args["file"],args["method"],args["verdict"],args["report"],args["author"],args["brief_hash"])
        elif a.op=="release-resolve":
            value = release.resolve(args["task_id"],int(args["entry"]),args["outcome"],args["receipt"],args["author"])
        else:
            value = release.send(args["task_id"],args["file"],args["method"],args["caption"],args["author"])
        print(json.dumps(value,ensure_ascii=False))
        if a.op=="release-send" and value["status"]!="sent":  # sent_superseded тоже 3: выдано, но устарело
            sys.exit(3)  # заблокировано: сборка внутренняя, блокеры в выводе и release_log
        return
    if a.op=="restart-deliver":
        import restart
        with contextlib.nullcontext(sys.stdin.buffer) if a.json_file=="-" else open(a.json_file,"rb") as f:
            args = json.loads(f.read(64*1024))
        if args.get("abandon"):
            print(json.dumps(restart.abandon(args["task_id"],args["key"],args["author"]),ensure_ascii=False))
            return
        value = restart.restart(args["task_id"],args["text"],args["key"],args["author"],allow_kill=tuple(args.get("allow_kill") or ()),
                                force=bool(args.get("force")),receipt_wait=float(args.get("receipt_wait",180)),
                                boundary=bool(args.get("boundary")))
        print(json.dumps(value,ensure_ascii=False,default=str))
        if value["status"]!="confirmed":
            sys.exit(3 if value["status"]=="blocked" else 4)
        return
    if a.op=="restart-status":
        import restart
        print(json.dumps(restart.status(a.task_id),ensure_ascii=False,default=str))
        return
    if a.op=="release-status":
        import release
        print(json.dumps(release.status(a.task_id),ensure_ascii=False))
        return
    if a.op in ("create","manage","lifecycle-note"):
        with contextlib.nullcontext(sys.stdin.buffer) if a.json_file=="-" else open(a.json_file,"rb") as f:
            raw = f.read(96*1024+1)
        if len(raw)>96*1024:
            raise ValueError("template too large")
        value = rpc(a.op.replace("-","_"),json.loads(raw))
    elif a.op=="lifecycle":
        value = _lifecycle_board(a.task_id,a.all,a.stale,a.project_id)
    elif a.op=="project":
        if a.project_op == "create":
            meta = {}
            if a.delegate_preset or a.delegate_depth is not None:
                if not a.delegate_preset or a.delegate_depth is None or a.host != "mac":
                    raise ValueError("delegation requires Mac, --delegate-preset and --delegate-depth")
                meta["delegation"] = dict(presets=sorted(set(a.delegate_preset)),max_depth=a.delegate_depth)
            value = project_create(a.slug, a.title, host=a.host, init_git=a.init_git,
                                   default_harness=a.default_harness, meta=meta)
        elif a.project_op == "list":
            value = project_list(include_archived=a.all)
        elif a.project_op == "show":
            value = project_show(a.slug)
        elif a.project_op == "archive":
            value = project_archive(a.slug)
    elif a.op=="start-dialogue":
        value=rpc("start_dialogue",dict(task_id=a.task_id,run_id=a.run_id))
    elif a.op=="start-work":
        import dialogue
        value=dialogue.start(a.task_id,a.run_id,work_folder=a.folder,profile=a.profile,
                             write_mode=a.write_mode,owned_paths=a.owned_paths,shared_locks=a.shared_locks,
                             allow_dirty=a.allow_dirty,strict_read_isolation=a.strict_read_isolation)
    elif a.op=="lock":
        value=lock_folder(a.target,paths=a.paths or None,owner=a.owner,shared_locks=a.shared_locks)
    elif a.op=="unlock":
        value=unlock_lease(a.target)
    elif a.op=="release-lock":
        value=release_lock(a.task_id)
    elif a.op=="locks":
        value=list_locks(a.target,include_released=a.all)
    elif a.op=="apply-profile":
        import dialogue
        if a.text is None and sys.stdin.isatty():
            raise ValueError("provide plain text or pipe it on stdin")
        text=a.text if a.text is not None else sys.stdin.buffer.read(32769).decode()
        value=dialogue.apply_profile(a.task_id,a.profile,text,a.key)
    elif a.op=="recover-work":
        import dialogue
        value=dialogue.recover_work(a.task_id,a.text,a.key,a.checkpoint)
    elif a.op=="recovery-check":
        import dialogue
        value=dialogue.recovery_check(a.task_id)
    elif a.op=="promote-work":
        import dialogue
        if a.text is None and sys.stdin.isatty():
            raise ValueError("provide plain text or pipe it on stdin")
        text=a.text if a.text is not None else sys.stdin.buffer.read(32769).decode()
        value=dialogue.promote_work(a.task_id,a.folder,text,a.key,continue_session=a.continue_session,profile=a.profile,
                                    write_mode=a.write_mode,owned_paths=a.owned_paths,shared_locks=a.shared_locks,
                                    allow_dirty=a.allow_dirty,strict_read_isolation=a.strict_read_isolation)
    elif a.op=="resume-work":
        import dialogue
        value=dialogue.resume_work(a.task_id,a.text,a.key)
    elif a.op=="_conversation":
        import dialogue
        return dialogue.work(a.task_id,a.run_id)
    elif a.op=="dialogue":
        value=rpc("dialogue",dict(task_id=a.task_id))
    elif a.op=="clarify":
        if a.text is None and sys.stdin.isatty():
            raise ValueError("provide plain text or pipe it on stdin")
        value=rpc("clarify",dict(task_id=a.task_id,text=a.text if a.text is not None else sys.stdin.buffer.read(32769).decode(),request_key=a.key))
        import delivery
        if a.require_receipt and value.get("message_id") and not value.get("delivered"):
            value=delivery.wait_receipt(a.task_id,value["message_id"],a.require_receipt)
        if value.get("message_id") and not value.get("delivered"):
            b=value.get("blocker") or {}
            print(f"НЕ ДОСТАВЛЕНО: {value.get('stage_ru')}; причина: {b.get('reason')}; дальше: {b.get('next_action')}",file=sys.stderr)
            if a.require_receipt:
                print(json.dumps(value,ensure_ascii=False,default=str))
                sys.exit(4)
    elif a.op=="delivery":
        import delivery
        value=delivery.status(a.task_id,a.key)
    elif a.op=="retry":
        import delivery
        value=delivery.retry(a.task_id,a.key,a.author)
    elif a.op=="redirect":
        import delivery
        value=delivery.redirect(a.task_id,a.key,a.to_task,a.author)
    elif a.op=="read":
        value = cached(a.task_id,a.all,a.project_id)
    elif a.op=="comments":
        value = comments(a.task_id, a.before)
    elif a.op=="availability":
        value = availability()
    elif a.op=="start-fixture":
        value = start_fixture(a.task_id)
    elif a.op=="_deliver_cancel":
        with old.connect() as db:
            row = get(db,a.task_id)
        if row["cancel_requested"] and row["adapter"]=="dispatcher" and row["phase"] not in END and not row["archived"]:
            fake_worker(a.task_id,"running")
            refresh([a.task_id])
        return
    elif a.op=="_launch_fixture":
        return launch_fixture(a.task_id)
    elif a.op=="fixture":
        value = fake_worker(a.task_id,a.scenario,a.input_root)
    elif a.op=="refresh":
        value = refresh(a.ids or None)
    elif a.op=="result":
        value = old.poll_result(a.id)
    elif a.op=="_poll":
        return worker(a.id)
    elif a.op=="resume":
        value = resume(a.task_id,a.request_id)
    elif a.op=="fixture-profile":
        if not old.ID.fullmatch(a.host):
            raise ValueError("invalid host")
        folder = str(absolute(a.folder))
        with open(a.file,"rb") as f:
            raw = f.read(8193)
        if len(raw)>8192:
            raise ValueError("oversized profile")
        path = BASE/"fake-profiles"/a.host/(hashlib.sha256(folder.encode()).hexdigest()+".json")
        atomic(path,json.dumps(json.loads(raw)))
        value = {"host":a.host,"folder":folder}
    elif a.op=="trust-root":
        if not old.ID.fullmatch(a.host):
            raise ValueError("invalid host")
        with old.connect() as db:
            db.execute("INSERT OR IGNORE INTO roots VALUES (?,?)",(a.host,str(absolute(a.root))))
        value = {"host":a.host,"root":a.root}
    elif a.op=="tick":
        value = tick()
    elif a.op=="runner":
        with (BASE/".runner.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            while True:
                tick()
                time.sleep(300)
    elif a.op=="mcp":
        schemas = {
            "start_dialogue":({"task_id":"string","run_id":"string"},["task_id","run_id"]),
            "clarify":({"task_id":"string","text":"string","request_key":"string"},["task_id","text"]),
            "dialogue":({"task_id":"string"},["task_id"]),
            "start_fixture":({"task_id":"string"},["task_id"]),
            "resume":({"task_id":"string","request_id":"string"},["task_id","request_id"]),
            "create":({"task_id":"string","request_key":"string","title":"string","brief":"string","preset":"string","host":"string","folder":"string","project_id":"string","write_mode":"string","owned_paths":"array","shared_locks":"array","allow_dirty":"boolean","source":"string","refs":"array","capabilities":"array","start":"string"},["title","brief","preset","host"]),
            "read":({"task_id":"string","include_archived":"boolean","project_id":"string"},[]),
            "manage":({"action":"string","task_id":"string","revision":"integer","token":"string","title":"string","brief":"string","refs":"array","comment":"string",
                       "archive_reason":"string","evidence":"string","main_task":"string","confirmation":"string","author":"string"},["action","task_id","revision"]),
            "lifecycle":({"task_id":"string","include_archived":"boolean","stale_only":"boolean","project_id":"string"},[]),
            "lifecycle_note":({"task_id":"string","stage":"string","owner":"string","next_step":"string","author":"string","question_to":"string",
                               "decision_data":"string","report":"string","reason":"string"},["task_id","stage","owner","next_step","author"]),
            "comments":({"task_id":"string","before":"integer"},["task_id"]),
            "refresh":({"task_ids":"array"},[]),"result":({"poll_id":"string"},["poll_id"])}
        old.TOOLS = [{"name":name,"description": {"start_dialogue":"Launch a dedicated live text dialogue","clarify":"Queue ordinary text for the same task","dialogue":"Read message delivery and processing status","start_fixture":"Queue a synthetic local launch","resume":"Recheck host proof for an existing privilege request","manage":"edit, comment, close, archive (archive_reason+evidence required), restore, prepare_cancel or confirm_cancel","lifecycle":"Card lifecycle stage, owner, next step, question, staleness","lifecycle_note":"Append coordinator lifecycle note (history kept)","comments":"Read task comments, including archived tasks","create":"Accept a small task template","read":"Read cached cards","refresh":"Queue snapshot checks","result":"Read partial poll results"}[name],
                     "inputSchema":{"type":"object","additionalProperties":False,"properties":{k:{"type":v} for k,v in fields.items()},"required":required}}
                     for name,(fields,required) in schemas.items()]
        old.rpc_call = rpc
        return old.mcp(False)
    print(json.dumps(value,ensure_ascii=False))


if __name__=="__main__":
    os.umask(0o077)
    try:
        main()
    except (ValueError,OSError,sqlite3.Error) as exc:
        sys.exit(str(exc))
