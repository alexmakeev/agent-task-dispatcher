"""One private JSON stdio child per run. No attach, resume-by-name or automatic redelivery."""
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import queue
import shlex
import signal
import select
import sqlite3
import subprocess
import sys
import threading
import time
import uuid

import dispatcher as d
import delivery
import registry as old

SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations(
 run_id TEXT PRIMARY KEY REFERENCES dispatch(run_id), task_id TEXT NOT NULL UNIQUE REFERENCES tasks,
 state TEXT NOT NULL, session TEXT, heartbeat REAL NOT NULL, failure TEXT);
CREATE TABLE IF NOT EXISTS messages(
 seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL REFERENCES conversations,
 message_id TEXT NOT NULL UNIQUE, request_key TEXT NOT NULL, digest TEXT NOT NULL,
 session TEXT, state TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0, detail TEXT, answer TEXT, created REAL NOT NULL,
 UNIQUE(run_id,request_key));
CREATE INDEX IF NOT EXISTS messages_pending ON messages(run_id,state,seq);
"""
ACTIVE = ("starting","ready","busy")
# Work-profile failures after which the same persisted session may be continued by an explicit resume-work.
RESUMABLE_FAILURES = {"turn_timeout","worker_lost","channel_eof","channel_failure","write_timeout","unexpected_terminal","operator_restart"}  # operator_restart — подтверждённая остановка restart.py
# Самопроизвольные ходы в простое (уведомления фоновых задач исполнителя) сохраняются в карточку, а не роняют канал.
UNSOLICITED_LIMIT = 50
# Доставка уточнений ВНУТРИ идущего хода (2026-12-07). Раньше воркер брал следующее сообщение только после конца хода
# (до 10 800 с), и правки молча лежали в pending. Claude Code принимает user-сообщение в stdin во время хода и вводит его
# на ближайшей границе инструмента (квитанция по uuid); Codex app-server — turn/steer с expectedTurnId (без гонок).
# Antigravity stream-json запускает отдельный ход на каждое сообщение — там только явный блокер queued_behind_turn.
STEER_POLL = 1.0
STEER_HARNESSES = ("claude","astra")
STEER_SETTLE = 5.0
# Инцидент APK 1.2.0: исполнитель сам отправил сборку по устаревшему брифу. Правило добавляется в системный промпт рабочих
# сессий Claude (новые воркеры). Это инструкция модели, не техническая блокировка: технически запрет держит только шлюз
# `dispatch release-send` на пути координатора.
BROWSER_RULE='ЗАПРЕТ АЛЕКСАНДРА (2026-12-08): агентам запрещено использовать личный браузер оператора, его профиль, вкладки и историю. Не открывать личный браузер (open/osascript/AppleScript/расширение Chrome), не читать и не копировать его History/Cookies/вкладки/профиль, не закрывать его вкладки и сам браузер, не менять профиль. UI проверять только собственным изолированным профилем (отдельный --user-data-dir во временной папке) или headless. Исходники и данные искать только через файлы, git и журналы.'
EXECUTOR_RELEASE_RULE=("Правило диспетчера: ты исполнитель карточки. Не отправляй оператору сборки, APK и другие выпускные файлы "
                       "(delivery channel, send-notes.py, мессенджеры) — выпуск делает только координатор через `dispatch release-send` "
                       "после QA именно этого файла по последней версии брифа. Сообщи путь, SHA-256 и версию брифа, которой соответствует сборка; "
                       "если пришла новая правка — прежняя сборка к выдаче не допускается. " + BROWSER_RULE)


def build_scope_rule(write_mode, owned_paths=None, shared_locks=None):
    """Инструкция соблюдения границ записи в общей папке проекта (Этап 2)."""
    if write_mode == "read_only":
        return ("ПРАВИЛО ОБЛАСТИ ЗАПИСИ (read_only): запрещено изменять, создавать или удалять любые файлы в рабочей папке, "
                "а также выполнять изменяющие git-операции (git checkout/reset/stash/clean/commit/add). "
                "Разрешены только чтение и read-only команды (git status/diff/log).")
    if write_mode == "scoped_write":
        paths_str = ", ".join(owned_paths or [])
        locks_note = f" Логические блокировки: {', '.join(shared_locks)}." if shared_locks else ""
        return (f"ПРАВИЛО ОБЛАСТИ ЗАПИСИ (scoped_write): запись, создание и удаление файлов разрешены СТРОГО в owned_paths: [{paths_str}].{locks_note} "
                "Запрещено изменять файлы вне этих путей и выполнять разрушительные git-операции "
                "(git checkout/reset/stash/clean/commit -a). Коммиты — только по явному поручению и строго по своим owned_paths.")
    if write_mode == "exclusive":
        return ("ПРАВИЛО ОБЛАСТИ ЗАПИСИ (exclusive): запрещены разрушительные git-операции "
                "(git checkout/reset/stash/clean/commit -a). Коммиты — только по явному поручению.")
    return ""


def _record_scope_violation(db, task_id, run_id, files, mid=None):
    d.ensure_lease_schema(db)
    payload = json.dumps({"files": sorted(files), "at": old.utc(time.time()), "message_id": mid}, ensure_ascii=False)
    updated = db.execute(
        "UPDATE folder_leases SET scope_violation=? WHERE task_id=? AND run_id=? AND state='active'",
        (payload, task_id, run_id),
    ).rowcount
    if not updated:
        db.execute(
            "UPDATE folder_leases SET scope_violation=? WHERE lease_id=(SELECT lease_id FROM folder_leases WHERE task_id=? AND run_id=? ORDER BY created DESC LIMIT 1)",
            (payload, task_id, run_id),
        )
    return json.loads(payload)


def detect_scope_violation(task, mid, before_snap, before_git):
    """Проверка после хода: не затронуты ли файлы вне owned_paths этой карточки."""
    if before_snap is None:
        return None
    wm = task.get("write_mode")
    if wm not in ("scoped_write", "read_only"):
        return None
    folder = task["folder"]
    owned = task.get("owned_paths") or []
    after_snap = d.snapshot_folder_state(folder)
    after_git = set(d.git_dirty_files(folder))
    touched = d.diff_snapshots(before_snap, after_snap) | (after_git - (before_git or set()))
    if not touched:
        return None
    # Исключаем owned_paths самой карточки и owned_paths других активных scoped_write карточек на этой же папке
    with old.connect() as db:
        other_active = [
            a for a in d.active_leases_for(db, folder)
            if a.get("task_id") != task["task_id"] and a.get("write_mode") == "scoped_write"
        ]
    outside = []
    base = Path(folder).resolve()
    for rel in sorted(touched):
        if d.path_in_owned(rel, owned):
            continue
        full = base / rel
        owned_by_other = False
        for a in other_active:
            try:
                other_rel = full.relative_to(Path(a["folder"]).resolve()).as_posix()
            except ValueError:
                continue
            if d.path_in_owned(other_rel, a.get("owned_paths") or []):
                owned_by_other = True
                break
        if not owned_by_other:
            outside.append(rel)
    if not outside:
        return None
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        viol = _record_scope_violation(db, task["task_id"], task["run_id"], outside, mid=mid)
        d.snapshot(db, task["task_id"], "scope_violation")
    d.flush(task["task_id"])
    return viol
CONFIG = Path(os.environ.get("AGENT_STATUS_REMOTE_SSH_CONFIG", str(Path.home()/".ssh"/"agent-status-remote.conf")))
TURN_TIMEOUT = 150
WORK_TURN_TIMEOUT = 10800
WORK_HARNESSES = ("claude","astra","neon")
# Answers are stored in full. The old 2048-byte cut silently truncated plans, reviews and HTML (colloquium 2026-12-06).
ANSWER_LIMIT = 16*1024*1024
PREVIEW_BYTES = 2048


def session_persisted(harness, session):
    """True when the harness keeps a resumable transcript for this session on this Mac."""
    if not session or not old.SESSION.fullmatch(session):
        return False
    home=Path.home()
    if harness=="claude":
        return any((home/".claude/projects").rglob(session+".jsonl"))
    if harness=="astra":
        return any((home/".codex/sessions").rglob("*"+session+".jsonl"))
    if harness=="neon":
        return (home/".gemini/antigravity-cli/conversations"/(session+".db")).is_file()
    return False


def is_delegated_worker(db, task):
    return bool(task["parent_task_id"] and db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='work_edges'").fetchone() and db.execute(
        "SELECT 1 FROM work_edges WHERE child_task=?", (task["task_id"],)).fetchone())


def is_work_profile(db, run_id):
    exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='claude_work_profiles'").fetchone()
    return bool(exists and db.execute("SELECT 1 FROM claude_work_profiles WHERE run_id=?",(run_id,)).fetchone())


def message_view(db, mid):
    r = db.execute("SELECT message_id,request_key,run_id,session AS session_id,state,acknowledged,detail,answer,created FROM messages WHERE message_id=?", (mid,)).fetchone()
    status=r["state"]
    transport = "accepted" if r["acknowledged"] else status
    if status=="delivered":
        transport="delivered"
    elif status=="failed" and not r["acknowledged"] and r["detail"]=="delivery_or_result_unknown":
        transport="unknown"
    extra={}
    if r["answer"] is not None:
        raw=r["answer"].encode()
        extra=dict(answer_bytes=len(raw),answer_sha256=hashlib.sha256(raw).hexdigest())
    # Совместимость: persisted/transport/processing сохранены. Успех доставки — только delivered=True (stage received|applied)
    # с receipt.message_id и brief_revision; при недоставке — blocker с причиной и следующим действием (delivery.py).
    return dict(r,persisted=True,transport=transport,**extra,
                processing="completed" if r["answer"] is not None else "failed" if status=="failed" else "pending",
                **delivery.enrich(db,r))


def persist(db, task, key, text, session):
    d.bounded(key,256)
    d.bounded(text,32*1024)
    run = task["run_id"]
    digest = hashlib.sha256(text.encode()).hexdigest()
    previous = db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?",(run,key)).fetchone()
    if previous:
        if previous["digest"] != digest or (session and session!=previous["session"]):
            raise ValueError("idempotency conflict")
        return message_view(db,previous["message_id"])
    mid = str(uuid.uuid4())
    d.atomic(d.path_for(task["task_id"])/"outbox"/mid,text)
    db.execute("""INSERT INTO messages(run_id,message_id,request_key,digest,session,state,created)
                  VALUES (?,?,?,?,?,'pending',?)""",(run,mid,key,digest,session,time.time()))
    import restart
    hold=restart.draining(db,task["task_id"])
    if hold and hold!=key:   # рестарт ждёт границы хода: сообщение не должно попасть в сессию раньше сводного брифа
        db.execute("UPDATE messages SET state='failed',detail=? WHERE message_id=?",(f"held_for_restart:{hold}:pending:",mid))
    return message_view(db,mid)


def failure(db,task,why):
    task=d.get(db,task["task_id"])
    run = task["run_id"]
    graceful = why=="operator_stop" and task["phase"] in d.END
    db.execute("UPDATE conversations SET state=?,failure=? WHERE run_id=?",("closed" if graceful else "failed",None if graceful else why,run))
    db.execute("""UPDATE messages SET state='failed',detail=CASE WHEN state='pending' THEN ? ELSE 'delivery_or_result_unknown' END
                  WHERE run_id=? AND state IN ('pending','sending','accepted','delivered') AND answer IS NULL""",(why,run))
    db.execute("UPDATE tasks SET phase='error',verified_at=?,summary=? WHERE task_id=? AND phase NOT IN ('closed','done','error','cancelled')",
               (time.time(),why,task["task_id"]))
    d.snapshot(db,task["task_id"],why)


def _worker_lock_free(task_id):
    lock=d.path_for(task_id)/".dialogue-owner"
    if not lock.exists():
        return True
    with lock.open("a") as handle:
        try:
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        fcntl.flock(handle,fcntl.LOCK_UN)
        return True


def reconcile(db, task):
    conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(task["run_id"],)).fetchone()
    stale=conv and conv["state"] in ACTIVE and time.time()-conv["heartbeat"]>45
    # A running/idle channel always holds the owner lock; a free lock means the worker died (kill, crash, EOF).
    dead=conv and conv["state"] in ("ready","busy") and time.time()-conv["heartbeat"]>5 and _worker_lock_free(task["task_id"])
    if stale or dead:
        failure(db,task,"worker_lost")
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(task["run_id"],)).fetchone()
    return conv


def _worker_log(task_id):
    """stderr воркера — в материалы карточки (раньше /dev/null: причина channel_failure терялась)."""
    try:
        path=d.path_for(task_id)/"worker-stderr.log"
        path.parent.mkdir(parents=True,exist_ok=True)
        return path.open("ab")
    except OSError:
        return subprocess.DEVNULL


def _acquire_or_queue_lease(db, task, folder, write_mode, owned_paths, shared_locks, allow_dirty, meta, strict_read_isolation=False):
    d.ensure_lease_schema(db)
    task_id, run_id = task["task_id"], task["run_id"]
    now = time.time()
    norm_folder = str(Path(folder).resolve()) if Path(folder).exists() else str(folder)
    candidate = dict(folder=norm_folder, write_mode=write_mode, owned_paths=owned_paths, shared_locks=shared_locks)
    blocker = d.find_lease_conflict(db, candidate, exclude_task_id=task_id, strict_read_isolation=strict_read_isolation)
    meta_json = json.dumps(meta or {}, ensure_ascii=False)
    existing = db.execute(
        "SELECT lease_id,state FROM folder_leases WHERE task_id=? AND run_id=? AND state IN ('active','queued') ORDER BY created DESC LIMIT 1",
        (task_id, run_id),
    ).fetchone()
    if blocker is not None:
        blocking_id = blocker.get("task_id") or f"human:{blocker.get('owner') or blocker.get('lease_id')}"
        reason = f"folder_lock:{blocking_id}"
        if existing and existing["state"] == "queued":
            lid = existing["lease_id"]
            db.execute(
                """UPDATE folder_leases SET folder=?,write_mode=?,owned_paths=?,shared_locks=?,allow_dirty=?,meta=?
                   WHERE lease_id=?""",
                (norm_folder, write_mode, json.dumps(owned_paths), json.dumps(shared_locks), int(bool(allow_dirty)), meta_json, lid),
            )
        else:
            if existing:
                db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (existing["lease_id"],))
            lid = str(uuid.uuid4())
            db.execute(
                """INSERT INTO folder_leases(lease_id,folder,task_id,run_id,write_mode,owned_paths,shared_locks,state,created,acquired_at,owner,allow_dirty,meta)
                   VALUES (?,?,?,?,?,?,?,'queued',?,NULL,NULL,?,?)""",
                (lid, norm_folder, task_id, run_id, write_mode, json.dumps(owned_paths), json.dumps(shared_locks), now, int(bool(allow_dirty)), meta_json),
            )
        return "queued", lid, blocker, reason
    if existing:
        lid = existing["lease_id"]
        db.execute(
            """UPDATE folder_leases SET folder=?,write_mode=?,owned_paths=?,shared_locks=?,state='active',
               acquired_at=COALESCE(acquired_at,?),allow_dirty=?,meta=? WHERE lease_id=?""",
            (norm_folder, write_mode, json.dumps(owned_paths), json.dumps(shared_locks), now, int(bool(allow_dirty)), meta_json, lid),
        )
    else:
        lid = str(uuid.uuid4())
        db.execute(
            """INSERT INTO folder_leases(lease_id,folder,task_id,run_id,write_mode,owned_paths,shared_locks,state,created,acquired_at,owner,allow_dirty,meta)
               VALUES (?,?,?,?,?,?,?,'active',?,?,NULL,?,?)""",
            (lid, norm_folder, task_id, run_id, write_mode, json.dumps(owned_paths), json.dumps(shared_locks), now, now, int(bool(allow_dirty)), meta_json),
        )
    return "active", lid, None, None


def start(task_id, run_id, work_folder=None, profile=None, write_mode=None, owned_paths=None, shared_locks=None, allow_dirty=None, strict_read_isolation=False):
    if profile is not None:
        if work_folder is None:
            raise ValueError("profile requires start-work")
        ensure_mode_schema()
    queued_resp = None
    blocked_resp = None
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        d.ensure_lease_schema(db)
        task=d.get(db,task_id)
        if task["run_id"]!=run_id:
            raise ValueError("run mismatch")
        if is_delegated_worker(db,task):
            if work_folder or profile or write_mode not in (None,"read_only") or owned_paths or allow_dirty:
                raise ValueError("delegated worker is read-only")
            parent_lease = db.execute("""SELECT l.meta FROM work_edges e JOIN folder_leases l
                                        ON l.run_id=e.parent_run AND l.task_id=e.parent_task
                                        WHERE e.child_run=? ORDER BY l.created DESC LIMIT 1""",(run_id,)).fetchone()
            if parent_lease and json.loads(parent_lease[0]).get("strict_read_isolation"):
                strict_read_isolation = True
        previous=reconcile(db,task)
        if previous:
            return dict(task_id=task_id,run_id=run_id,state=previous["state"],created=False)
        retry_dirty = task["phase"]=="waiting_for_user" and task["waiting_reason"]=="dirty_scope"
        if (task["adapter"]!="dispatcher" or (task["phase"]!="queued" and not retry_dirty) or task["archived"] or task["session_id"]
                or task["cancel_requested"] or task["launch_state"] or task["remote_seq"] or task["staged_hash"]):
            raise ValueError("a new, unclaimed task is required")
        if task["harness"] not in d.HOST_PRESETS.get(task["host_ref"],()) or task["source"] or set(json.loads(task["capabilities"] or "[]"))-{"read"}:
            return dict(task_id=task_id,run_id=run_id,state="unsupported",detail="dialogue supports text and registered host presets")
        stored_wm, stored_op, stored_sl, stored_ad = d.task_lease_spec(db, task_id, default_mode=None)
        eff_wm = write_mode if write_mode is not None else stored_wm
        eff_op = owned_paths if owned_paths is not None else (stored_op if stored_wm is not None else None)
        eff_sl = shared_locks if shared_locks is not None else (stored_sl if stored_wm is not None else None)
        eff_ad = bool(stored_ad) if allow_dirty is None else bool(allow_dirty)
        default_mode = "exclusive" if work_folder is not None else "read_only"
        eff_wm, eff_op, eff_sl = d.normalize_lease_spec(eff_wm, eff_op, eff_sl, default_mode=default_mode)
        if work_folder is not None:
            if task["host_ref"]!="mac" or task["harness"] not in WORK_HARNESSES:
                raise ValueError("work profile requires a registered harness on Mac")
            folder_path=Path(str(d.absolute(work_folder))).resolve(strict=True)
            actual = folder_path
        else:
            folder=Path(task["folder"])
            actual=folder.resolve(strict=True) if task["host_ref"]=="mac" else folder
        roots=[r[0] for r in db.execute("SELECT root FROM roots WHERE host=?",(task["host_ref"],))]
        if not any(actual.is_relative_to(Path(root)) for root in roots) or (task["host_ref"]=="mac" and not actual.is_dir()):
            raise ValueError("folder outside approved roots")
        db.execute(
            "UPDATE dispatch SET write_mode=?,owned_paths=?,shared_locks=?,allow_dirty=? WHERE task_id=?",
            (eff_wm, json.dumps(eff_op), json.dumps(eff_sl), int(eff_ad), task_id),
        )
        if task["host_ref"]=="mac" and eff_wm in ("scoped_write","exclusive") and not eff_ad:
            dirty = d.check_dirty_scope(str(actual), eff_op)
            if dirty:
                db.execute("UPDATE tasks SET phase='waiting_for_user',summary='Блокер dirty_scope: незакоммиченные правки в owned_paths',verified_at=? WHERE task_id=?",(time.time(),task_id))
                db.execute("UPDATE dispatch SET waiting_reason='dirty_scope',folder=? WHERE task_id=?",(str(actual),task_id))
                d.snapshot(db,task_id,"dirty_scope_blocked")
                blocked_resp = dict(task_id=task_id,run_id=run_id,state="blocked",reason="dirty_scope",dirty_files=dirty,created=False)
        if blocked_resp is None:
            meta = {"op": "start", "work_folder": str(actual) if work_folder is not None else None,
                    "profile": profile, "strict_read_isolation": bool(strict_read_isolation)}
            lstate, lid, blocker, reason = _acquire_or_queue_lease(
                db, task, str(actual), eff_wm, eff_op, eff_sl, eff_ad, meta, strict_read_isolation=strict_read_isolation
            )
            if lstate == "queued":
                db.execute("UPDATE tasks SET phase='queued',summary=? WHERE task_id=?",(f"В очереди на папку ({reason})",task_id))
                db.execute("UPDATE dispatch SET waiting_reason=?,folder=? WHERE task_id=?",(reason,str(actual),task_id))
                d.snapshot(db,task_id,"folder_lock_queued")
                queued_resp = dict(task_id=task_id,run_id=run_id,state="queued",waiting_reason=reason,lease_id=lid,
                                   blocking_task_id=blocker.get("task_id"),blocking_lease_id=blocker.get("lease_id"),created=False)
            else:
                if work_folder is not None:
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_profiles(run_id TEXT PRIMARY KEY, folder TEXT NOT NULL)")
                    db.execute("INSERT OR REPLACE INTO claude_work_profiles(run_id,folder) VALUES (?,?)",(run_id,str(actual)))
                    db.execute("UPDATE dispatch SET folder=? WHERE task_id=?",(str(actual),task_id))
                    caps = ["read"] if eff_wm == "read_only" else ["read","write"]
                    db.execute("UPDATE capability_check SET capabilities=? WHERE run_id=?",(json.dumps(caps),run_id))
                    task=d.get(db,task_id)
                    set_mode(db,task,profile,actual)
                db.execute("UPDATE dispatch SET waiting_reason=NULL WHERE task_id=?",(task_id,))
                db.execute("INSERT INTO conversations VALUES (?,?,'starting',NULL,?,NULL)",(run_id,task_id,time.time()))
                db.execute("UPDATE tasks SET adapter='dialogue',phase='running',summary='Запускается диалог' WHERE task_id=?",(task_id,))
                msg=persist(db,task,"@initial",task["brief"],None)
                d.snapshot(db,task_id,"dialogue_start")
    if blocked_resp is not None:
        d.flush(task_id)
        return blocked_resp
    if queued_resp is not None:
        d.flush(task_id)
        return queued_resp
    try:
        subprocess.Popen(d.SELF+["_conversation",task_id,run_id],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,
                         stderr=_worker_log(task_id),start_new_session=True)
    except OSError:
        with old.connect() as db:
            failure(db,task,"worker_start_failed")
            d.release_leases_in_db(db, task_id=task_id)
        d.flush(task_id)
        raise
    return dict(task_id=task_id,run_id=run_id,created=True,initial=msg,state="starting",lease_id=lid,write_mode=eff_wm,owned_paths=eff_op,shared_locks=eff_sl)


def promote_work(task_id, folder, text, request_key, continue_session=False, wait_s=60, profile=None,
                 write_mode=None, owned_paths=None, shared_locks=None, allow_dirty=None, strict_read_isolation=False):
    """Move an existing text-dialogue card to the Mac work profile on the SAME card and run.

    A text profile cannot gain write access in place (clarify never changes capabilities). The old text
    channel is fenced and must exit first. continue_session=True resumes the same harness session and is
    refused unless its transcript is persisted; otherwise a new session is opened and recorded explicitly
    as a new session (old_session/new_session), never presented as a continuation."""
    d.bounded(request_key,256)
    d.bounded(text,32*1024)
    if request_key=="@initial":
        raise ValueError("reserved key")
    folder_path=Path(str(d.absolute(folder))).resolve(strict=True)
    if profile is not None:
        ensure_mode_schema()
        load_template()
        authorize_full_trust(task_id,folder_path)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        d.ensure_lease_schema(db)
        task=d.get(db,task_id)
        if is_delegated_worker(db,task):
            raise ValueError("delegated worker is read-only")
        run_id=task["run_id"]
        if task["host_ref"]!="mac" or task["harness"] not in WORK_HARNESSES:
            raise ValueError("work profile requires a registered harness on Mac")
        if task["archived"] or task["cancel_requested"]:
            raise ValueError("inactive task")
        if is_work_profile(db,run_id):
            return dict(task_id=task_id,run_id=run_id,promoted=False,reason="already_work_profile")
        roots=[r[0] for r in db.execute("SELECT root FROM roots WHERE host='mac'")]
        if not folder_path.is_dir() or not any(folder_path.is_relative_to(Path(r)) for r in roots):
            raise ValueError("folder outside approved roots")
        stored_wm, stored_op, stored_sl, stored_ad = d.task_lease_spec(db, task_id, default_mode=None)
        # promote_work повышает текстовый read_only-диалог до рабочего профиля (по умолчанию exclusive), если write_mode не задан явно.
        if write_mode is not None:
            eff_wm = write_mode
            eff_op = owned_paths
            eff_sl = shared_locks if shared_locks is not None else stored_sl
        elif stored_wm == "scoped_write":
            eff_wm, eff_op = stored_wm, owned_paths if owned_paths is not None else stored_op
            eff_sl = shared_locks if shared_locks is not None else stored_sl
        else:
            eff_wm = "exclusive"
            eff_op = owned_paths
            eff_sl = shared_locks if shared_locks is not None else stored_sl
        eff_ad = bool(stored_ad) if allow_dirty is None else bool(allow_dirty)
        eff_wm, eff_op, eff_sl = d.normalize_lease_spec(eff_wm, eff_op, eff_sl, default_mode="exclusive")
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(run_id,)).fetchone()
        if not conv:
            raise ValueError("no text dialogue on this card")
        if db.execute("SELECT 1 FROM messages WHERE run_id=? AND state IN ('pending','sending','accepted')",(run_id,)).fetchone():
            return dict(task_id=task_id,run_id=run_id,promoted=False,reason="message_in_flight")
        if continue_session and not session_persisted(task["harness"],conv["session"]):
            return dict(task_id=task_id,run_id=run_id,promoted=False,reason="session_not_persisted",session=conv["session"])
        if eff_wm in ("scoped_write","exclusive") and not eff_ad:
            dirty = d.check_dirty_scope(str(folder_path), eff_op)
            if dirty:
                db.execute("UPDATE dispatch SET waiting_reason='dirty_scope',write_mode=?,owned_paths=?,shared_locks=?,allow_dirty=? WHERE task_id=?",
                           (eff_wm, json.dumps(eff_op), json.dumps(eff_sl), int(eff_ad), task_id))
                d.snapshot(db, task_id, "dirty_scope_blocked")
                return dict(task_id=task_id,run_id=run_id,promoted=False,state="blocked",reason="dirty_scope",dirty_files=dirty)
        if conv["state"] in ACTIVE:
            db.execute("UPDATE conversations SET state='handover' WHERE run_id=?",(run_id,))
    lock=d.path_for(task_id)/".dialogue-owner"
    deadline=time.monotonic()+wait_s
    queued_resp = None
    with lock.open("a") as handle:
        while True:
            try:
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic()>deadline:
                    raise ValueError("old text channel did not stop")
                time.sleep(.5)
        try:
            with old.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                d.ensure_lease_schema(db)
                task=d.get(db,task_id)
                conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(run_id,)).fetchone()
                if conv["state"] in ACTIVE:
                    raise ValueError("text channel reactivated")
                previous=conv["session"]
                db.execute(
                    "UPDATE dispatch SET write_mode=?,owned_paths=?,shared_locks=?,allow_dirty=? WHERE task_id=?",
                    (eff_wm, json.dumps(eff_op), json.dumps(eff_sl), int(eff_ad), task_id),
                )
                meta = {"op": "promote", "folder": str(folder_path), "request_key": request_key, "text": text,
                        "continue_session": bool(continue_session), "profile": profile,
                        "strict_read_isolation": bool(strict_read_isolation)}
                lstate, lid, blocker, reason = _acquire_or_queue_lease(
                    db, task, str(folder_path), eff_wm, eff_op, eff_sl, eff_ad, meta, strict_read_isolation=strict_read_isolation
                )
                if lstate == "queued":
                    db.execute("UPDATE conversations SET state='paused',failure=NULL,heartbeat=? WHERE run_id=?",(time.time(),run_id))
                    db.execute("UPDATE tasks SET phase='queued',summary=? WHERE task_id=?",(f"В очереди на папку ({reason})",task_id))
                    db.execute("UPDATE dispatch SET folder=?,waiting_reason=? WHERE task_id=?",(str(folder_path),reason,task_id))
                    d.snapshot(db,task_id,"folder_lock_queued")
                    queued_resp = dict(task_id=task_id,run_id=run_id,promoted=False,queued=True,state="queued",
                                       waiting_reason=reason,lease_id=lid,blocking_task_id=blocker.get("task_id"),
                                       blocking_lease_id=blocker.get("lease_id"))
                else:
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_profiles(run_id TEXT PRIMARY KEY, folder TEXT NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_resumes(run_id TEXT PRIMARY KEY, count INTEGER NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_recoveries(seq INTEGER PRIMARY KEY,run_id TEXT NOT NULL,old_session TEXT,new_session TEXT NOT NULL,created REAL NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS work_promotions(seq INTEGER PRIMARY KEY,run_id TEXT NOT NULL,old_session TEXT,mode TEXT NOT NULL,folder TEXT NOT NULL,created REAL NOT NULL)")
                    db.execute("INSERT OR REPLACE INTO claude_work_profiles(run_id,folder) VALUES (?,?)",(run_id,str(folder_path)))
                    set_mode(db,task,profile,folder_path)
                    db.execute("UPDATE dispatch SET folder=?,waiting_reason=NULL WHERE task_id=?",(str(folder_path),task_id))
                    caps = ["read"] if eff_wm == "read_only" else ["read","write"]
                    db.execute("UPDATE capability_check SET capabilities=?,preflight='work_promoted',blocker=NULL WHERE run_id=?",(json.dumps(caps),run_id))
                    if continue_session:
                        db.execute("INSERT INTO claude_work_resumes VALUES (?,1) ON CONFLICT(run_id) DO UPDATE SET count=count+1",(run_id,))
                        session=previous
                        mode="continue_session"
                    else:
                        db.execute("DELETE FROM claude_work_resumes WHERE run_id=?",(run_id,))
                        new_session=str(uuid.uuid4()) if task["harness"]=="claude" else "new:"+str(uuid.uuid4())
                        db.execute("INSERT INTO claude_work_recoveries(run_id,old_session,new_session,created) VALUES (?,?,?,?)",(run_id,previous,new_session,time.time()))
                        session=None
                        mode="new_session"
                    db.execute("INSERT INTO work_promotions(run_id,old_session,mode,folder,created) VALUES (?,?,?,?,?)",(run_id,previous,mode,str(folder_path),time.time()))
                    msg=persist(db,dict(task),request_key,text,session)
                    db.execute("UPDATE conversations SET state='starting',session=?,failure=NULL,heartbeat=? WHERE run_id=?",(session,time.time(),run_id))
                    db.execute("UPDATE tasks SET phase='running',session_id=?,summary=? WHERE task_id=?",
                               (session,"Рабочий профиль: продолжение той же сессии" if continue_session else "Рабочий профиль: новая сессия той же карточки",task_id))
                    d.snapshot(db,task_id,"work_promoted_"+mode)
        finally:
            fcntl.flock(handle,fcntl.LOCK_UN)
    if queued_resp is not None:
        d.flush(task_id)
        return queued_resp
    try:
        subprocess.Popen(d.SELF+["_conversation",task_id,run_id],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=_worker_log(task_id),start_new_session=True)
    except OSError:
        with old.connect() as db:
            failure(db,task,"worker_start_failed")
            d.release_leases_in_db(db, task_id=task_id)
        d.flush(task_id)
        raise
    d.flush(task_id)
    return dict(task_id=task_id,run_id=run_id,promoted=True,mode=mode,previous_session=previous,
                session_id=session,folder=str(folder_path),state="starting",message=msg,lease_id=lid,write_mode=eff_wm,owned_paths=eff_op)


# ---------------------------------------------------------------- recovery after an accidental break
# Order (руководство оператора): 1) is the previous turn still alive? 2) does the native
# transcript already hold its result? 3) ONE resume in the same harness / native session / card / folder;
# 4) only if resume is impossible or already failed: a new session of the same author from a verified checkpoint.
INTERRUPTED_DETAILS = ("turn_timeout_result_unknown","delivery_or_result_unknown")
RECOVERY_SCHEMA = """
CREATE TABLE IF NOT EXISTS work_resume_attempts(run_id TEXT NOT NULL, interrupted TEXT NOT NULL, request_key TEXT NOT NULL,
 message_id TEXT NOT NULL, native_session TEXT NOT NULL, created REAL NOT NULL, PRIMARY KEY(run_id,interrupted));
CREATE TABLE IF NOT EXISTS work_recovery_log(seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, kind TEXT NOT NULL,
 interrupted TEXT, old_session TEXT, new_session TEXT, reason TEXT, checkpoint TEXT, checkpoint_sha256 TEXT, created REAL NOT NULL);
"""


def harness_record_path(task_id):
    return d.path_for(task_id)/"harness.json"


def _pid_alive(pid, argv0):
    try:
        os.kill(pid,0)
    except (ProcessLookupError,PermissionError):
        return False
    r=subprocess.run(["/bin/ps","-o","command=","-p",str(pid)],capture_output=True,text=True)
    return bool(r.stdout.strip()) and Path(argv0).name in r.stdout


def turn_alive(task_id):
    """(worker_alive, harness_alive): the owner lock is held, or the recorded harness process still runs."""
    worker=False
    lock=d.path_for(task_id)/".dialogue-owner"
    if lock.exists():
        with lock.open("a") as handle:
            try:
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
                fcntl.flock(handle,fcntl.LOCK_UN)
            except BlockingIOError:
                worker=True
    harness=False
    rec=harness_record_path(task_id)
    if rec.exists():
        with contextlib.suppress(ValueError,KeyError,OSError):
            info=json.loads(rec.read_text())
            harness=_pid_alive(int(info["pid"]),info["argv0"])
    return worker,harness


def native_transcript(harness, session):
    if not session or not old.SESSION.fullmatch(session):
        return None
    home=Path.home()
    found=[]
    if harness=="claude":
        found=list((home/".claude/projects").rglob(session+".jsonl"))
    elif harness=="astra":
        found=list((home/".codex/sessions").rglob("*"+session+".jsonl"))
    elif harness=="neon":
        p=home/".gemini/antigravity-cli/brain"/session/".system_generated/logs/transcript_full.jsonl"
        found=[p] if p.is_file() else []
    return found[0] if found else None


def _lines(path):
    with path.open(errors="replace") as f:
        for line in f:
            with contextlib.suppress(ValueError):
                e=json.loads(line)
                if isinstance(e,dict):
                    yield e


def transcript_result(harness, session, message_id, text):
    """Look for the interrupted turn in the harness' own transcript.
    Returns dict(state=completed|incomplete|absent|unsupported, answer, source, matched_by)."""
    path=native_transcript(harness,session)
    if not path:
        return dict(state="unsupported",answer=None,source=None)
    events=list(_lines(path))
    probe=" ".join(text.split())[:200]
    def same_text(value):
        return probe and probe in " ".join(str(value).split())
    if harness=="claude":
        start=None
        for i,e in enumerate(events):
            if e.get("type")!="user":
                continue
            content=(e.get("message") or {}).get("content")
            texts=[c.get("text","") for c in content if isinstance(c,dict) and c.get("type")=="text"] if isinstance(content,list) else [content or ""]
            if e.get("uuid")==message_id or any(same_text(t) for t in texts if t):
                start=(i,"uuid" if e.get("uuid")==message_id else "text")
        if start is None:
            return dict(state="absent",answer=None,source=str(path))
        answer=None
        for e in events[start[0]+1:]:
            m=e.get("message") or {}
            if e.get("type")=="user" and isinstance(m.get("content"),list) and any(isinstance(c,dict) and c.get("type")=="text" for c in m["content"]):
                break  # a later prompt: the interrupted turn did not end with a final answer
            if e.get("type")=="assistant" and m.get("stop_reason")=="end_turn":
                answer="".join(c.get("text","") for c in m.get("content",[]) if isinstance(c,dict) and c.get("type")=="text")
        return dict(state="completed" if answer else "incomplete",answer=answer or None,source=str(path),matched_by=start[1])
    if harness=="astra":
        turn=None
        matched=None
        for e in events:
            p=e.get("payload") or {}
            item=p.get("item") or {}
            if p.get("type")=="item_completed" and item.get("type")=="UserMessage" and (item.get("client_id")==message_id or same_text(item.get("content",""))):
                turn,matched=p.get("turn_id"),"client_id" if item.get("client_id")==message_id else "text"
        if turn is None:
            return dict(state="absent",answer=None,source=str(path))
        for e in events:
            p=e.get("payload") or {}
            if p.get("turn_id")==turn and p.get("type")=="task_complete" and p.get("last_agent_message"):
                return dict(state="completed",answer=p["last_agent_message"],source=str(path),matched_by=matched)
        return dict(state="incomplete",answer=None,source=str(path),matched_by=matched)
    if harness=="neon":
        start=None
        for i,e in enumerate(events):
            if e.get("type")=="USER_INPUT" and same_text(e.get("content","")):
                start=i
        if start is None:
            return dict(state="absent",answer=None,source=str(path))
        tail=events[start+1:]
        if any(e.get("type")=="USER_INPUT" for e in tail):
            tail=tail[:next(i for i,e in enumerate(tail) if e.get("type")=="USER_INPUT")]
        last=tail[-1] if tail else None
        if last and last.get("type")=="PLANNER_RESPONSE" and last.get("status")=="DONE" and last.get("content") and not last.get("tool_calls"):
            return dict(state="completed",answer=last["content"],source=str(path),matched_by="text")
        return dict(state="incomplete",answer=None,source=str(path),matched_by="text")
    return dict(state="unsupported",answer=None,source=None)


def _interrupted(db, run_id):
    return db.execute("""SELECT * FROM messages WHERE run_id=? AND answer IS NULL AND state='failed' AND detail IN (?,?)
                         ORDER BY seq DESC LIMIT 1""",(run_id,*INTERRUPTED_DETAILS)).fetchone()


def recovery_check(task_id):
    """Diagnosis before any recovery step. Records a detected break (worker_lost) but never sends anything."""
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        reconcile(db,d.get(db,task_id))
    with old.connect() as db:
        task=d.get(db,task_id)
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(task["run_id"],)).fetchone()
        msg=_interrupted(db,task["run_id"])
        db.executescript(RECOVERY_SCHEMA)
        attempt=db.execute("SELECT * FROM work_resume_attempts WHERE run_id=? AND interrupted=?",(task["run_id"],msg["message_id"] if msg else "")).fetchone()
        # A turn that itself was the one resume of an earlier break must not be resumed again.
        is_resume=bool(msg and db.execute("SELECT 1 FROM work_resume_attempts WHERE run_id=? AND message_id=? AND interrupted NOT LIKE 'none:%' AND interrupted NOT LIKE 'restart:%'",(task["run_id"],msg["message_id"])).fetchone())
    worker,harness=turn_alive(task_id)
    native=conv["session"] if conv else None
    result=None
    if msg:
        text=(d.path_for(task_id)/"outbox"/msg["message_id"]).read_text()
        result=transcript_result(task["harness"],msg["session"] or native,msg["message_id"],text)
    return dict(task_id=task_id,run_id=task["run_id"],harness=task["harness"],folder=task["folder"],
                conversation=conv["state"] if conv else None,failure=conv["failure"] if conv else None,
                native_session_id=native,session_persisted=session_persisted(task["harness"],native),
                worker_alive=worker,harness_alive=harness,turn_alive=worker or harness,
                interrupted=dict(message_id=msg["message_id"],request_key=msg["request_key"],detail=msg["detail"],native_session_id=msg["session"]) if msg else None,
                interrupted_is_resume=is_resume,resume_attempt=dict(attempt) if attempt else None,transcript=result)


def _spawn(task_id, task):
    try:
        subprocess.Popen(d.SELF+["_conversation",task_id,task["run_id"]],stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=_worker_log(task_id),start_new_session=True)
    except OSError:
        with old.connect() as db:
            failure(db,task,"worker_start_failed")
        d.flush(task_id)
        raise


def resume_work(task_id, text, request_key):
    """Steps 1–3. Harvests an already finished result instead of resending; otherwise exactly ONE resume per
    interrupted turn in the same harness, native session, card and folder. Same key + same text = idempotent replay."""
    d.bounded(request_key,256)
    d.bounded(text,32*1024)
    if request_key=="@initial":
        raise ValueError("reserved key")
    check=recovery_check(task_id)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task=d.get(db,task_id)
        run_id=task["run_id"]
        if not is_work_profile(db,run_id):
            raise ValueError("not a work profile")
        previous=db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?",(run_id,request_key)).fetchone()
        if previous:
            if previous["digest"]!=hashlib.sha256(text.encode()).hexdigest():
                raise ValueError("idempotency conflict")
            return dict(task_id=task_id,run_id=run_id,resumed=True,replay=True,session_id=previous["session"],message=message_view(db,previous["message_id"]))
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(run_id,)).fetchone()
        resumable=conv and (conv["state"]=="paused" or (conv["state"]=="failed" and conv["failure"] in RESUMABLE_FAILURES))
        if not resumable or task["archived"] or task["cancel_requested"]:
            return dict(task_id=task_id,state=conv["state"] if conv else "missing",resumed=False,reason="not_paused")
        if check["turn_alive"]:
            return dict(task_id=task_id,resumed=False,reason="previous_turn_active",worker_alive=check["worker_alive"],harness_alive=check["harness_alive"])
        interrupted=check["interrupted"]
        t=check["transcript"]
        if interrupted and t and t["state"]=="completed":
            mid=interrupted["message_id"]
            preview=t["answer"].encode()[:PREVIEW_BYTES].decode(errors="ignore")
            db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer=?,detail='recovered_from_native_transcript' WHERE message_id=? AND answer IS NULL",(t["answer"],mid))
            db.execute("UPDATE conversations SET state='paused',failure=? WHERE run_id=?",("harvested_after_"+str(conv["failure"]),run_id))
            db.execute("UPDATE tasks SET phase='waiting_for_user',verified_at=?,summary='Результат прерванного хода найден в журнале харнесса' WHERE task_id=?",(time.time(),task_id))
            db.execute("UPDATE dispatch SET last_answer=? WHERE task_id=?",(preview,task_id))
            db.execute("INSERT INTO work_recovery_log(run_id,kind,interrupted,old_session,reason,created) VALUES (?,?,?,?,?,?)",
                       (run_id,"harvested",mid,check["native_session_id"],t["source"],time.time()))
            d.snapshot(db,task_id,"work_result_harvested")
            return dict(task_id=task_id,run_id=run_id,resumed=False,harvested=True,message_id=mid,source=t["source"],
                        native_session_id=check["native_session_id"])
        session=conv["session"]
        if check["interrupted_is_resume"]:
            return dict(task_id=task_id,resumed=False,reason="resume_already_attempted",interrupted=interrupted)
        if interrupted and check["resume_attempt"]:
            return dict(task_id=task_id,resumed=False,reason="resume_already_attempted",interrupted=interrupted,attempt=check["resume_attempt"])
        if not session_persisted(task["harness"],session):
            db.execute("INSERT INTO work_recovery_log(run_id,kind,interrupted,old_session,reason,created) VALUES (?,?,?,?,?,?)",
                       (run_id,"resume_impossible",interrupted["message_id"] if interrupted else None,session,"session_not_persisted",time.time()))
            return dict(task_id=task_id,state=conv["state"],resumed=False,reason="session_not_persisted",native_session_id=session)
        d.ensure_lease_schema(db)
        eff_wm, eff_op, eff_sl, eff_ad = d.task_lease_spec(db, task_id, default_mode="exclusive")
        meta = {"op": "resume", "request_key": request_key, "text": text,
                "interrupted_id": interrupted["message_id"] if interrupted else None, "failure": conv["failure"]}
        lstate, lid, blocker, reason = _acquire_or_queue_lease(
            db, task, task["folder"], eff_wm, eff_op, eff_sl, eff_ad, meta
        )
        if lstate == "queued":
            db.execute("UPDATE tasks SET phase='queued',summary=? WHERE task_id=?",(f"В очереди на папку ({reason})",task_id))
            db.execute("UPDATE dispatch SET waiting_reason=? WHERE task_id=?",(reason,task_id))
            d.snapshot(db,task_id,"folder_lock_queued")
            queued_resp = dict(task_id=task_id,run_id=run_id,resumed=False,queued=True,state="queued",
                               waiting_reason=reason,lease_id=lid,blocking_task_id=blocker.get("task_id"),
                               blocking_lease_id=blocker.get("lease_id"))
        else:
            queued_resp = None
            db.execute("CREATE TABLE IF NOT EXISTS claude_work_resumes(run_id TEXT PRIMARY KEY, count INTEGER NOT NULL)")
            db.execute("INSERT INTO claude_work_resumes VALUES (?,1) ON CONFLICT(run_id) DO UPDATE SET count=count+1",(run_id,))
            msg=persist(db,task,request_key,text,session)
            db.execute("INSERT INTO work_resume_attempts VALUES (?,?,?,?,?,?)",
                       (run_id,interrupted["message_id"] if interrupted else "none:"+request_key,request_key,msg["message_id"],session,time.time()))
            db.execute("INSERT INTO work_recovery_log(run_id,kind,interrupted,old_session,new_session,reason,created) VALUES (?,?,?,?,?,?,?)",
                       (run_id,"resume",interrupted["message_id"] if interrupted else None,session,session,conv["failure"],time.time()))
            db.execute("UPDATE conversations SET state='starting',failure=NULL,heartbeat=? WHERE run_id=?",(time.time(),run_id))
            db.execute("UPDATE tasks SET phase='running',summary='Возобновление рабочего диалога' WHERE task_id=?",(task_id,))
            db.execute("UPDATE dispatch SET waiting_reason=NULL WHERE task_id=?",(task_id,))
            d.snapshot(db,task_id,"work_resume_requested")
    if queued_resp is not None:
        d.flush(task_id)
        return queued_resp
    _spawn(task_id,task)
    return dict(task_id=task_id,run_id=task["run_id"],session_id=session,native_session_id=session,state="starting",resumed=True,
                interrupted=interrupted,message=msg,lease_id=lid)


def wake_queued(folder=None, spawn=True):
    """FIFO wakeup of queued folder_leases whose folder/paths/shared_locks no longer conflict with active leases."""
    woken = []
    while True:
        picked = None
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone():
                return woken
            rows = db.execute("SELECT * FROM folder_leases WHERE state='queued' ORDER BY created ASC, lease_id ASC").fetchall()
            for lr in rows:
                if folder is not None and not d.folders_overlap(lr["folder"], folder):
                    continue
                tid = lr["task_id"]
                if not tid:
                    db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (lr["lease_id"],))
                    continue
                try:
                    task = d.get(db, tid)
                except ValueError:
                    db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (lr["lease_id"],))
                    continue
                if task["archived"] or task["cancel_requested"] or task["phase"] != "queued" or task["run_id"] != lr["run_id"]:
                    db.execute("UPDATE folder_leases SET state='released' WHERE lease_id=?", (lr["lease_id"],))
                    continue
                meta = {}
                with contextlib.suppress(ValueError):
                    meta = json.loads(lr["meta"] or "{}")
                strict = bool(meta.get("strict_read_isolation"))
                candidate = dict(
                    folder=lr["folder"],
                    write_mode=lr["write_mode"],
                    owned_paths=json.loads(lr["owned_paths"] or "[]"),
                    shared_locks=json.loads(lr["shared_locks"] or "[]"),
                )
                blocker = d.find_lease_conflict(db, candidate, exclude_task_id=tid, strict_read_isolation=strict)
                if blocker is not None:
                    blocking_id = blocker.get("task_id") or f"human:{blocker.get('owner') or blocker.get('lease_id')}"
                    reason = f"folder_lock:{blocking_id}"
                    if task["waiting_reason"] != reason:
                        db.execute("UPDATE dispatch SET waiting_reason=? WHERE task_id=?", (reason, tid))
                    continue
                op = meta.get("op", "start")
                run_id = task["run_id"]
                now = time.time()
                db.execute("UPDATE folder_leases SET state='active',acquired_at=? WHERE lease_id=?", (now, lr["lease_id"]))
                if op == "start":
                    wf = meta.get("work_folder")
                    if wf:
                        db.execute("CREATE TABLE IF NOT EXISTS claude_work_profiles(run_id TEXT PRIMARY KEY, folder TEXT NOT NULL)")
                        db.execute("INSERT OR REPLACE INTO claude_work_profiles(run_id,folder) VALUES (?,?)", (run_id, wf))
                        db.execute("UPDATE dispatch SET folder=? WHERE task_id=?", (wf, tid))
                        caps = ["read"] if lr["write_mode"] == "read_only" else ["read", "write"]
                        db.execute("UPDATE capability_check SET capabilities=? WHERE run_id=?", (json.dumps(caps), run_id))
                        task = d.get(db, tid)
                        if meta.get("profile"):
                            set_mode(db, task, meta["profile"], Path(wf))
                    db.execute("UPDATE dispatch SET waiting_reason=NULL WHERE task_id=?", (tid,))
                    db.execute("INSERT OR REPLACE INTO conversations VALUES (?,?,'starting',NULL,?,NULL)", (run_id, tid, now))
                    db.execute("UPDATE tasks SET adapter='dialogue',phase='running',summary='Запускается диалог (из очереди)' WHERE task_id=?", (tid,))
                    persist(db, task, "@initial", task["brief"], None)
                    d.snapshot(db, tid, "folder_lock_acquired")
                elif op == "promote":
                    wf = meta["folder"]
                    conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (run_id,)).fetchone()
                    previous = conv["session"] if conv else None
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_profiles(run_id TEXT PRIMARY KEY, folder TEXT NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_resumes(run_id TEXT PRIMARY KEY, count INTEGER NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_recoveries(seq INTEGER PRIMARY KEY,run_id TEXT NOT NULL,old_session TEXT,new_session TEXT NOT NULL,created REAL NOT NULL)")
                    db.execute("CREATE TABLE IF NOT EXISTS work_promotions(seq INTEGER PRIMARY KEY,run_id TEXT NOT NULL,old_session TEXT,mode TEXT NOT NULL,folder TEXT NOT NULL,created REAL NOT NULL)")
                    db.execute("INSERT OR REPLACE INTO claude_work_profiles(run_id,folder) VALUES (?,?)", (run_id, wf))
                    if meta.get("profile"):
                        set_mode(db, task, meta["profile"], Path(wf))
                    db.execute("UPDATE dispatch SET folder=?,waiting_reason=NULL WHERE task_id=?", (wf, tid))
                    caps = ["read"] if lr["write_mode"] == "read_only" else ["read", "write"]
                    db.execute("UPDATE capability_check SET capabilities=?,preflight='work_promoted',blocker=NULL WHERE run_id=?", (json.dumps(caps), run_id))
                    if meta.get("continue_session"):
                        db.execute("INSERT INTO claude_work_resumes VALUES (?,1) ON CONFLICT(run_id) DO UPDATE SET count=count+1", (run_id,))
                        session, mode = previous, "continue_session"
                    else:
                        db.execute("DELETE FROM claude_work_resumes WHERE run_id=?", (run_id,))
                        new_session = str(uuid.uuid4()) if task["harness"] == "claude" else "new:" + str(uuid.uuid4())
                        db.execute("INSERT INTO claude_work_recoveries(run_id,old_session,new_session,created) VALUES (?,?,?,?)", (run_id, previous, new_session, now))
                        session, mode = None, "new_session"
                    db.execute("INSERT INTO work_promotions(run_id,old_session,mode,folder,created) VALUES (?,?,?,?,?)", (run_id, previous, mode, wf, now))
                    persist(db, dict(task), meta["request_key"], meta["text"], session)
                    db.execute("UPDATE conversations SET state='starting',session=?,failure=NULL,heartbeat=? WHERE run_id=?", (session, now, run_id))
                    db.execute("UPDATE tasks SET phase='running',session_id=?,summary='Рабочий профиль запущен из очереди' WHERE task_id=?", (session, tid))
                    d.snapshot(db, tid, "folder_lock_acquired")
                elif op == "resume":
                    conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (run_id,)).fetchone()
                    session = conv["session"] if conv else None
                    db.execute("CREATE TABLE IF NOT EXISTS claude_work_resumes(run_id TEXT PRIMARY KEY, count INTEGER NOT NULL)")
                    db.execute("INSERT INTO claude_work_resumes VALUES (?,1) ON CONFLICT(run_id) DO UPDATE SET count=count+1", (run_id,))
                    msg = persist(db, task, meta["request_key"], meta["text"], session)
                    db.executescript(RECOVERY_SCHEMA)
                    inter_id = meta.get("interrupted_id")
                    db.execute("INSERT OR IGNORE INTO work_resume_attempts VALUES (?,?,?,?,?,?)",
                               (run_id, inter_id if inter_id else "none:" + meta["request_key"], meta["request_key"], msg["message_id"], session or "", now))
                    db.execute("INSERT INTO work_recovery_log(run_id,kind,interrupted,old_session,new_session,reason,created) VALUES (?,?,?,?,?,?,?)",
                               (run_id, "resume", inter_id, session, session, meta.get("failure"), now))
                    db.execute("UPDATE conversations SET state='starting',failure=NULL,heartbeat=? WHERE run_id=?", (now, run_id))
                    db.execute("UPDATE tasks SET phase='running',summary='Возобновление рабочего диалога (из очереди)' WHERE task_id=?", (tid,))
                    db.execute("UPDATE dispatch SET waiting_reason=NULL WHERE task_id=?", (tid,))
                    d.snapshot(db, tid, "folder_lock_acquired")
                picked = (tid, dict(task), lr["lease_id"], op)
                break
        if picked is None:
            break
        tid, task_dict, lid, op = picked
        d.flush(tid)
        if spawn:
            try:
                _spawn(tid, task_dict)
            except OSError:
                with old.connect() as db:
                    d.release_leases_in_db(db, task_id=tid)
                continue
        woken.append(dict(task_id=tid, run_id=task_dict["run_id"], lease_id=lid, op=op, state="starting"))
    return woken


RECOVER_HEADER = ("Это НОВАЯ рабочая сессия той же карточки (автор и папка прежние). Предыдущая сессия {old} не может быть продолжена: {reason}. "
                  "Чекпойнт {checkpoint} (sha256 {sha}). Сначала осмотри файлы рабочей папки и чекпойнт, выясни, что уже сделано незавершённым ходом, "
                  "и не повторяй вслепую действия с побочными эффектами.\n\n")


def recover_work(task_id, text, request_key, checkpoint):
    """Step 4: same author, same card and folder, explicitly NEW session, from a verified checkpoint file."""
    d.bounded(request_key,256)
    d.bounded(text,24*1024)
    if request_key=="@initial":
        raise ValueError("reserved key")
    check=recovery_check(task_id)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task=d.get(db,task_id)
        run_id=task["run_id"]
        if not is_work_profile(db,run_id):
            raise ValueError("not a work profile")
        previous_msg=db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?",(run_id,request_key)).fetchone()
        if previous_msg:
            return dict(task_id=task_id,recovered=True,replay=True,message=message_view(db,previous_msg["message_id"]))
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(run_id,)).fetchone()
        if not conv or not (conv["state"]=="paused" or (conv["state"]=="failed" and conv["failure"] in RESUMABLE_FAILURES)):
            return dict(task_id=task_id,state=conv["state"] if conv else "missing",recovered=False,reason="not_interrupted")
        if check["turn_alive"]:
            return dict(task_id=task_id,recovered=False,reason="previous_turn_active")
        if check["interrupted"] and check["transcript"] and check["transcript"]["state"]=="completed":
            return dict(task_id=task_id,recovered=False,reason="result_in_transcript_harvest_with_resume_work")
        previous=conv["session"]
        if not session_persisted(task["harness"],previous):
            reason="session_not_persisted"
        elif check["interrupted_is_resume"] or check["resume_attempt"]:
            reason="resume_attempt_failed"
        else:
            return dict(task_id=task_id,recovered=False,reason="resume_first",native_session_id=previous)
        folder=Path(task["folder"]).resolve()
        cp=Path(str(d.absolute(checkpoint))).resolve(strict=True)
        if not cp.is_file() or not cp.is_relative_to(folder):
            raise ValueError("checkpoint must be a file inside the work folder")
        cp_sha=hashlib.sha256(cp.read_bytes()).hexdigest()
        new_session=str(uuid.uuid4()) if task["harness"]=="claude" else "new:"+str(uuid.uuid4())
        db.execute("CREATE TABLE IF NOT EXISTS claude_work_recoveries(seq INTEGER PRIMARY KEY,run_id TEXT NOT NULL,old_session TEXT,new_session TEXT NOT NULL,created REAL NOT NULL)")
        db.execute("INSERT INTO claude_work_recoveries(run_id,old_session,new_session,created) VALUES (?,?,?,?)",(run_id,previous,new_session,time.time()))
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='claude_work_resumes'").fetchone():
            db.execute("DELETE FROM claude_work_resumes WHERE run_id=?",(run_id,))
        full=RECOVER_HEADER.format(old=previous,reason=reason,checkpoint=cp,sha=cp_sha)+text
        msg=persist(db,task,request_key,full,None)
        db.execute("INSERT INTO work_recovery_log(run_id,kind,interrupted,old_session,new_session,reason,checkpoint,checkpoint_sha256,created) VALUES (?,?,?,?,?,?,?,?,?)",
                   (run_id,"new_session",check["interrupted"]["message_id"] if check["interrupted"] else None,previous,new_session,reason,str(cp),cp_sha,time.time()))
        db.execute("UPDATE conversations SET state='starting',session=NULL,failure=NULL,heartbeat=? WHERE run_id=?",(time.time(),run_id))
        db.execute("UPDATE tasks SET phase='running',session_id=NULL,summary='Новая рабочая сессия того же автора с чекпойнта' WHERE task_id=?",(task_id,))
        db.execute("UPDATE dispatch SET waiting_reason=NULL WHERE task_id=?",(task_id,))
        d.snapshot(db,task_id,"work_new_session_from_checkpoint")
    _spawn(task_id,task)
    return dict(task_id=task_id,run_id=run_id,previous_session=previous,new_session=new_session if task["harness"]=="claude" else None,
                reason=reason,checkpoint=str(cp),checkpoint_sha256=cp_sha,state="starting",recovered=True,message=msg)


# ---------------------------------------------------------------- Colloquium full-trust profile (templates/colloquium.json)
FULL_TRUST = "colloquium_full_trust"
TEMPLATES = Path(__file__).resolve().parent/"templates"
MODE_SCHEMA = """
CREATE TABLE IF NOT EXISTS work_profile_modes(run_id TEXT PRIMARY KEY, mode TEXT NOT NULL, template TEXT NOT NULL,
 template_sha256 TEXT NOT NULL, folder TEXT NOT NULL, created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS work_profile_observed(seq INTEGER PRIMARY KEY, run_id TEXT NOT NULL, session TEXT, mode TEXT NOT NULL,
 observed TEXT NOT NULL, ok INTEGER NOT NULL, created REAL NOT NULL);
"""


def load_template(name="colloquium"):
    path=TEMPLATES/f"{name}.json"
    raw=path.read_bytes()
    t=json.loads(raw)
    hp=t.get("harness_profiles",{})
    if (t.get("profile")!=FULL_TRUST or t.get("fallback_allowed") is not False or t.get("text_profile_allowed") is not False
            or t.get("coordinator_may_choose_profile") is not False or set(hp)!=set(WORK_HARNESSES)):
        raise ValueError("invalid colloquium template")
    for h,p in hp.items():
        if not p.get("argv_add") or not isinstance(p.get("expect"),dict) or not p["expect"] or p.get("native_flag") not in p["argv_add"]:
            raise ValueError(f"invalid colloquium template entry {h}")
        if set(p["argv_add"])&set(p.get("argv_forbid",[])):
            raise ValueError(f"contradictory colloquium template entry {h}")
    return t,hashlib.sha256(raw).hexdigest()


def authorize_full_trust(task_id, folder):
    """Full trust only inside an approved Colloquium run: the author's own folder or this run's preflight folder."""
    folder=Path(folder).resolve()
    run_dir=next((p for p in [folder,*folder.parents] if (p/"run.json").is_file()),None)
    if run_dir is None:
        raise ValueError("full trust outside an approved colloquium run")
    run=json.loads((run_dir/"run.json").read_text())
    if run.get("template")!="colloquium" or not (run.get("full_trust_approved") or {}).get("by"):
        raise ValueError("colloquium run has no approved full-trust template")
    authors=run.get("authors",{})
    own=[a for a,s in authors.items() if s.get("task_id")==task_id]
    folders={a:Path(s["folder"]).resolve() for a,s in authors.items()}
    for a,f in folders.items():
        if a not in own and (folder==f or folder.is_relative_to(f) or f.is_relative_to(folder)):
            raise ValueError(f"folder belongs to another author ({a})")
    if own:
        if folder!=folders[own[0]]:
            raise ValueError("author must use its own registered folder")
        return str(run_dir)
    if folder.is_relative_to((run_dir/"preflight").resolve()) and folder!=(run_dir/"preflight").resolve():
        return str(run_dir)
    raise ValueError("full trust only for colloquium author or preflight folders")


def set_mode(db, task, mode, folder):
    if mode is None:
        return
    if mode!=FULL_TRUST:
        raise ValueError("unknown profile")
    if task["host_ref"]!="mac" or task["harness"] not in WORK_HARNESSES:
        raise ValueError("unsupported_harness_for_profile")
    t,digest=load_template()
    authorize_full_trust(task["task_id"],folder)
    db.execute("INSERT INTO work_profile_modes VALUES (?,?,?,?,?,?) ON CONFLICT(run_id) DO UPDATE SET mode=excluded.mode,template=excluded.template,template_sha256=excluded.template_sha256,folder=excluded.folder",
               (task["run_id"],mode,"colloquium",digest,str(folder),time.time()))


def ensure_mode_schema():
    with old.connect() as db:
        db.executescript(MODE_SCHEMA)


def check_observed(task, observed):
    """Compare the harness' own report of its permission/sandbox mode with the template. Raise on mismatch."""
    if task.get("delegated_worker"):
        expected = {"astra":{"sandbox":"readOnly","approvalPolicy":"never"},
                    "claude":{"permissionMode":"plan"}, "neon":{"permission_mode":"plan"}}[task["harness"]]
        if any(observed.get(key) != value for key,value in expected.items()):
            raise ValueError("profile_mismatch")
        return
    mode=task.get("trust_mode")
    if mode!=FULL_TRUST:
        return
    t,_=load_template()
    expect=t["harness_profiles"][task["harness"]]["expect"]
    ok=all(observed.get(k)==v for k,v in expect.items())
    with old.connect() as db:
        db.execute("INSERT INTO work_profile_observed(run_id,session,mode,observed,ok,created) VALUES (?,?,?,?,?,?)",
                   (task["run_id"],task.get("observed_session"),mode,json.dumps(observed,ensure_ascii=False),int(ok),time.time()))
    if not ok:
        raise ValueError("profile_mismatch")


def apply_profile(task_id, profile, text, request_key, wait_s=60):
    """Switch an existing work card to the template profile, resuming the SAME native session. No fallback:
    if the session is not persisted or the mode is unsupported, nothing is started and the reason is returned."""
    d.bounded(request_key,256)
    d.bounded(text,32*1024)
    ensure_mode_schema()
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task=d.get(db,task_id)
        run_id=task["run_id"]
        if not is_work_profile(db,run_id):
            return dict(task_id=task_id,applied=False,reason="not_a_work_card_use_promote_work")
        prior=db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?",(run_id,request_key)).fetchone()
        if prior:
            return dict(task_id=task_id,applied=True,replay=True,message=message_view(db,prior["message_id"]))
        folder=db.execute("SELECT folder FROM claude_work_profiles WHERE run_id=?",(run_id,)).fetchone()[0]
        try:
            load_template(); authorize_full_trust(task_id,folder)
        except ValueError as e:
            return dict(task_id=task_id,applied=False,reason=str(e))
        if db.execute("SELECT 1 FROM messages WHERE run_id=? AND state IN ('pending','sending','accepted')",(run_id,)).fetchone():
            return dict(task_id=task_id,applied=False,reason="message_in_flight")
        conv=db.execute("SELECT * FROM conversations WHERE run_id=?",(run_id,)).fetchone()
        session=conv["session"] if conv else None
        if not session_persisted(task["harness"],session):
            return dict(task_id=task_id,applied=False,reason="session_not_persisted",native_session_id=session)
        if conv["state"]=="busy":
            return dict(task_id=task_id,applied=False,reason="previous_turn_active")
        if conv["state"] in ACTIVE:
            db.execute("UPDATE conversations SET state='handover' WHERE run_id=?",(run_id,))
    lock=d.path_for(task_id)/".dialogue-owner"
    deadline=time.monotonic()+wait_s
    with lock.open("a") as handle:
        while True:
            try:
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB); break
            except BlockingIOError:
                if time.monotonic()>deadline:
                    raise ValueError("old channel did not stop")
                time.sleep(.5)
        try:
            worker,harness=False,turn_alive(task_id)[1]
            if harness:
                raise ValueError("previous harness process still alive")
            with old.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                task=d.get(db,task_id)
                set_mode(db,task,profile,folder)
                db.execute("CREATE TABLE IF NOT EXISTS claude_work_resumes(run_id TEXT PRIMARY KEY, count INTEGER NOT NULL)")
                db.execute("INSERT INTO claude_work_resumes VALUES (?,1) ON CONFLICT(run_id) DO UPDATE SET count=count+1",(run_id,))
                msg=persist(db,task,request_key,text,session)
                db.execute("UPDATE conversations SET state='starting',session=?,failure=NULL,heartbeat=? WHERE run_id=?",(session,time.time(),run_id))
                db.execute("UPDATE capability_check SET preflight=? WHERE run_id=?",(profile,run_id))
                db.execute("UPDATE tasks SET phase='running',summary='Профиль шаблона Коллоквиум: та же native-сессия' WHERE task_id=?",(task_id,))
                d.snapshot(db,task_id,"profile_applied_"+profile)
        finally:
            fcntl.flock(handle,fcntl.LOCK_UN)
    _spawn(task_id,task)
    return dict(task_id=task_id,run_id=run_id,applied=True,profile=profile,native_session_id=session,folder=folder,state="starting",message=msg)


def clarify(task_id, text, request_key=None):
    request_key = str(uuid.uuid4()) if request_key is None else request_key
    if request_key=="@initial":
        raise ValueError("reserved key")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task=d.get(db,task_id)
        return queue_text(db,task,text,request_key)


def queue_text(db, task, text, request_key):
    """Shared dialogue delivery, within the caller's transaction."""
    run_id=task["run_id"]
    conv=reconcile(db,task)
    if not conv:
        return dict(state="unsupported",persisted=False,reason="no dedicated channel")
    session_id=conv["session"]
    existing=db.execute("SELECT 1 FROM messages WHERE run_id=? AND request_key=?",(run_id,request_key)).fetchone()
    if not existing and (conv["state"] not in ACTIVE or task["archived"] or task["phase"] in d.END or task["cancel_requested"]):
        return dict(state="failed",persisted=False,reason="channel_closed")
    return persist(db,task,request_key,text,session_id)


def journal(task_id):
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task=d.get(db,task_id)
        conv=reconcile(db,task)
        if not conv:
            return dict(task_id=task_id,state="unsupported",messages=[])
        result={
            **dict(conv),"messages":[message_view(db,m[0]) for m in db.execute(
                "SELECT message_id FROM messages WHERE run_id=? ORDER BY seq",(task["run_id"],))]}
    if conv["state"]=="failed":
        d.flush(task_id)
    return result


def command(task):
    preset=task["harness"]
    if task.get("delegated_worker") and task["host_ref"] != "mac":
        raise ValueError("worker launch outside grant")
    if task["host_ref"]=="mac":
        actual=Path(task["folder"]).resolve(strict=True)
        with old.connect() as db:
            if task.get("delegated_worker"):
                import delegation
                delegation.check_launch(db,task,actual)
            if not any(actual.is_relative_to(r[0]) for r in db.execute("SELECT root FROM roots WHERE host='mac'")):
                raise ValueError("unapproved_folder")
    run=task["run_id"]
    folder=str(actual) if task["host_ref"]=="mac" else task["folder"]
    if task.get("delegated_worker") and preset == "astra":
        return delegation.codex_command(task,folder),folder
    if task.get("delegated_worker") and preset in ("claude","neon"):
        import consult
        argv,cwd = consult.build_consult_command(preset,folder)
        if preset == "claude":
            argv.extend(["--session-id",run,"--replay-user-messages"])
        return argv,cwd
    if task.get("trust_mode")==FULL_TRUST:
        t,_=load_template()
        add=t["harness_profiles"][preset]["argv_add"]
        if preset=="claude":
            session_option="--resume" if task.get("work_resume",False) else "--session-id"
            work_session=task.get("work_session") or run
            sys_prompt = EXECUTOR_RELEASE_RULE + ((" " + task["scope_rule"]) if task.get("scope_rule") else "")
            return [str(old.ADAPTERS["claude-code"][0]),"-p","--model",d.PRESETS[preset],"--effort","medium",session_option,work_session,
                    "--input-format","stream-json","--output-format","stream-json","--verbose","--replay-user-messages",*add,
                    "--append-system-prompt",sys_prompt],folder   # T-11: и у полного доверия (инструкция, не блокировка)
        if preset=="astra":
            return [str(old.ADAPTERS["codex-local"][0]),*add,"app-server","--listen","stdio://"],folder
        argv=[str(old.ADAPTERS["antigravity"][0]),"--input-format","stream-json","--output-format","stream-json",
              "--model",d.PRESETS[preset],"--effort","medium",*add,"--disable-slash-commands","--log-file",os.devnull]
        if task.get("work_resume",False) and task.get("work_session"):
            argv+=["--conversation",task["work_session"]]
        return argv,folder
    if preset=="claude" and task.get("work_profile",False):
        session_option="--resume" if task.get("work_resume",False) else "--session-id"
        work_session=task.get("work_session") or run
        args=["-p","--model",d.PRESETS[preset],"--effort","medium",session_option,work_session,
              "--input-format","stream-json","--output-format","stream-json","--verbose",
              "--replay-user-messages","--dangerously-skip-permissions"]
        sys_prompt = EXECUTOR_RELEASE_RULE + ((" " + task["scope_rule"]) if task.get("scope_rule") else "")
        args+=["--append-system-prompt",sys_prompt]
        return [str(old.ADAPTERS["claude-code"][0]),*args],folder
    if preset=="claude":
        args=["-p","--model",d.PRESETS[preset],"--effort","medium","--session-id",run,"--input-format","stream-json",
              "--output-format","stream-json","--verbose","--replay-user-messages","--no-session-persistence",
              "--permission-mode","plan","--safe-mode","--tools","","--restricted","--strict-mcp-config","--permission-prompts","none","--disable-slash-commands"]
        if task["host_ref"]=="linux-remote":
            with old.connect() as db:
                roots=[r[0] for r in db.execute("SELECT root FROM roots WHERE host='linux-remote'")]
            script=("import json,os,pathlib,sys; p=pathlib.Path(sys.argv[1]).resolve(strict=True); "
                    "roots=json.loads(sys.argv[2]); "
                    "sys.exit(64) if not any(p.is_relative_to(pathlib.Path(r)) for r in roots) else None; "
                    "os.chdir(p); exe=str(pathlib.Path.home()/'.local/bin/claude'); os.execv(exe,[exe,*sys.argv[3:]])")
            return ["/usr/bin/ssh","-F",str(CONFIG),"-T","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes",
                    "-o","ClearAllForwardings=yes","-o","ForwardAgent=no","-o","ConnectTimeout=8","-o","ServerAliveInterval=10",
                    "-o","ServerAliveCountMax=2","linux-remote",shlex.join(["python3","-c",script,folder,json.dumps(roots),*args])],str(d.BASE)
        return [str(old.ADAPTERS["claude-code"][0]),*args],folder
    if preset=="astra" and task.get("work_profile",False):
        return [str(old.ADAPTERS["codex-local"][0]),"--ask-for-approval","never","app-server","--listen","stdio://"],folder
    if preset=="astra":
        return [str(old.ADAPTERS["codex-local"][0]),"--disable","shell_tool","--ask-for-approval","never","app-server","--listen","stdio://"],folder
    if preset=="neon" and task.get("work_profile",False):
        argv=[str(old.ADAPTERS["antigravity"][0]),"--input-format","stream-json","--output-format","stream-json",
              "--model",d.PRESETS[preset],"--effort","medium","--sandbox","--mode","accept-edits","--dangerously-skip-permissions",
              "--disable-slash-commands","--settings",json.dumps({"allowNonWorkspaceAccess":False}),"--log-file",os.devnull]
        if task.get("work_resume",False) and task.get("work_session"):
            argv+=["--conversation",task["work_session"]]
        return argv,folder
    settings={"agentMode":"plan","allowNonWorkspaceAccess":False,"permissions":{"deny":["command(*)","write_file(*)","mcp(*)","unsandboxed(*)"]}}
    return [str(old.ADAPTERS["antigravity"][0]),"--input-format","stream-json","--output-format","stream-json",
            "--model",d.PRESETS[preset],"--effort","medium","--sandbox","--mode","plan","--settings",json.dumps(settings),
            "--log-file",os.devnull],folder


def claude_input(run,mid,text):
    return {"type":"user","session_id":run,"uuid":mid,
            "message":{"role":"user","content":[{"type":"text","text":text}]},"parent_tool_use_id":None}


def neon_input(text):
    return {"event":"user","message":{"content":text}}


def astra_input(session,mid,text):
    return {"method":"turn/start","id":mid,"params":{"threadId":session,"effort":"medium",
            "clientUserMessageId":mid,"input":[{"type":"text","text":text,"text_elements":[]}]}}


class Channel:
    def __init__(self,task):
        argv,cwd=command(task)
        self.proc=subprocess.Popen(argv,cwd=cwd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,start_new_session=True)
        # Recorded so that recovery can tell whether an interrupted turn is still running in the harness.
        with contextlib.suppress(OSError):
            d.atomic(harness_record_path(task["task_id"]),json.dumps(dict(pid=self.proc.pid,pgid=self.proc.pid,argv0=argv[0],
                     run_id=task["run_id"],folder=cwd,started=time.time())))
        self.events=queue.Queue(128)
        self.stopping=threading.Event()
        self.task=task
        self.session=(task.get("work_session") or task["run_id"]) if task.get("work_resume",False) else None
        if task["harness"]=="claude":
            self.session=task.get("work_session") or task["run_id"]  # Claude's native session ID is chosen by us up front
        self.model=None
        self.consult_broker=None
        threading.Thread(target=self.reader,daemon=True).start()

    def reader(self):
        try:
            while raw:=self.proc.stdout.readline(2**20+1):
                if len(raw)>2**20:
                    break
                try:
                    event=json.loads(raw)
                except (ValueError,UnicodeError):
                    continue
                if isinstance(event,dict):
                    self.publish(event)
        finally:
            self.publish(None)

    def publish(self,event):
        while not self.stopping.is_set():
            try:
                self.events.put(event,timeout=.2)
                return
            except queue.Full:
                continue

    def idle_events(self):
        for _ in range(128):
            try:
                event=self.events.get_nowait()
            except queue.Empty:
                return
            if event is None:
                raise ValueError("channel_eof")
            if (event.get("event")=="result" or event.get("type")=="result"
                    or event.get("method")=="turn/completed"):
                self.unsolicited_result(event)

    def unsolicited_result(self,event):
        """До 2026-12-07 такой ход давал unexpected_terminal: канал падал, а итоговый отчёт исполнителя терялся
        (observed in prior runs). Теперь ответ сохраняется как отдельное
        сообщение @unsolicited:<id>, карточка получает «ответ получен» (требует разбора координатором), канал живёт."""
        import lifecycle
        self.unsolicited=getattr(self,"unsolicited",0)+1
        if self.unsolicited>UNSOLICITED_LIMIT:
            raise ValueError("unexpected_terminal")
        text,error=None,False
        if event.get("type")=="result":
            text,error=event.get("result"),bool(event.get("is_error") or event.get("subtype") not in (None,"success"))
        elif event.get("event")=="result":
            result=event.get("result") or {}
            text,error=result.get("response"),result.get("status") not in (None,"SUCCESS")
        run_id=self.task["run_id"]
        task_id=self.task["task_id"]
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=d.get(db,task_id)
            if row["run_id"]!=run_id:
                raise ValueError("worker_fenced")
            mid,answer=lifecycle.unsolicited(db,run_id,self.session,text,error)
            preview=answer.encode()[:PREVIEW_BYTES].decode(errors="ignore")
            now=time.time()
            if row["phase"] not in d.END:
                db.execute("UPDATE tasks SET phase='waiting_for_user',verified_at=?,heartbeat=?,summary='Самопроизвольный ход исполнителя сохранён' WHERE task_id=?",(now,now,task_id))
            db.execute("UPDATE dispatch SET last_answer=? WHERE task_id=?",(preview,task_id))
            d.snapshot(db,task_id,"dialogue_unsolicited_reply")
        d.flush(task_id)

    def write(self,event):
        data=memoryview(json.dumps(event,ensure_ascii=False).encode()+b"\n")
        fd=self.proc.stdin.fileno()
        os.set_blocking(fd,False)
        deadline=time.monotonic()+5
        while data:
            self.pulse()
            remaining=deadline-time.monotonic()
            if remaining<=0:
                raise ValueError("write_timeout")
            if select.select([], [fd], [], min(.2,remaining))[1]:
                try:
                    data=data[os.write(fd,data):]
                except BlockingIOError:
                    continue

    def bind(self,session,model=None):
        if not isinstance(session,str) or not old.SESSION.fullmatch(session) or (self.session and self.session!=session):
            raise ValueError("session_mismatch")
        if self.task["harness"]=="claude" and session!=(self.task.get("work_session") or self.task["run_id"]):
            raise ValueError("session_mismatch")
        if session==self.session and (not model or model==self.model):
            return
        self.session=session
        if model:
            self.model=model
        with old.connect() as db:
            db.execute("UPDATE conversations SET session=? WHERE run_id=?",(session,self.task["run_id"]))
            db.execute("UPDATE tasks SET session_id=? WHERE task_id=?",(session,self.task["task_id"]))
            db.execute("UPDATE messages SET session=? WHERE run_id=? AND session IS NULL",(session,self.task["run_id"]))

    def event(self,deadline,tick=None):
        until=None if tick is None else time.monotonic()+tick
        while time.monotonic()<deadline:
            self.pulse()
            try:
                e=self.events.get(timeout=.2)
            except queue.Empty:
                if until is not None and time.monotonic()>=until:
                    return None
                continue
            if e is None:
                raise ValueError("channel_eof")
            return e
        raise ValueError("turn_timeout")

    def steer_poll(self,cur,turn_id=None,force=False):
        """Отправить ожидающие уточнения в идущий ход (Claude/Astra) или явно пометить их блокером (Neon)."""
        now=time.monotonic()
        if not force and now-getattr(self,"_steer_at",0)<STEER_POLL:
            return
        self._steer_at=now
        task_id,run_id,harness=self.task["task_id"],self.task["run_id"],self.task["harness"]
        out=[]
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=d.get(db,task_id)
            if row["archived"] or row["phase"] in d.END or row["cancel_requested"]:
                return
            msgs=db.execute("SELECT * FROM messages WHERE run_id=? AND state='pending' ORDER BY seq",(run_id,)).fetchall()
            if not msgs:
                return
            if harness not in STEER_HARNESSES or (harness=="astra" and not turn_id) or not self.session:
                db.execute("""UPDATE messages SET detail=? WHERE run_id=? AND state='pending'
                              AND (detail IS NULL OR detail<>?)""",("queued_behind_turn:"+cur,run_id,"queued_behind_turn:"+cur))
                return
            for m in msgs:
                if m["session"] and m["session"]!=self.session:
                    continue
                text=(d.path_for(task_id)/"outbox"/m["message_id"]).read_bytes().decode("utf-8")
                if hashlib.sha256(text.encode()).hexdigest()!=m["digest"]:
                    continue
                db.execute("UPDATE messages SET state='sending',session=?,detail=? WHERE message_id=? AND state='pending'",
                           (self.session,"steered_into:"+cur,m["message_id"]))
                out.append((m["message_id"],text))
            if out:
                d.snapshot(db,task_id,"dialogue_steering")
        if not out:
            return
        d.flush(task_id)
        if not hasattr(self,"steered"):
            self.steered={}
        for mid,text in out:
            self.steered[mid]=False
            if harness=="claude":
                self.write(claude_input(self.task.get("work_session") or self.task["run_id"],mid,text))
            else:
                self.write({"method":"turn/steer","id":"steer:"+mid,"params":{"threadId":self.session,"expectedTurnId":turn_id,
                            "clientUserMessageId":mid,"input":[{"type":"text","text":text,"text_elements":[]}]}})

    def deliver_extra(self,mid,answer,detail=None):
        """Ответ на сообщение, вошедшее в ход другого сообщения (или промежуточный ответ перед следующим ходом)."""
        task_id,run_id=self.task["task_id"],self.task["run_id"]
        preview=answer.encode()[:PREVIEW_BYTES].decode(errors="ignore")
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("""UPDATE messages SET state='delivered',acknowledged=1,answer=?,session=?,detail=COALESCE(?,detail)
                                 WHERE message_id=? AND run_id=? AND state IN ('sending','accepted')""",
                              (answer,self.session,detail,mid,run_id)).rowcount:
                raise ValueError("worker_fenced")
            db.execute("UPDATE dispatch SET last_answer=? WHERE task_id=?",(preview,task_id))
            if detail is None and self.task.get("delegation"):
                import delegation
                delegation.record(db,self.task,self.session,mid,answer)
            d.snapshot(db,task_id,"dialogue_steered_reply")
        d.flush(task_id)

    def unsteer(self,mid,detail):
        """Steer не принят харнессом: вернуть сообщение в обычную очередь (отправится следующим ходом)."""
        with old.connect() as db:
            db.execute("UPDATE messages SET state='pending',detail=? WHERE message_id=? AND state='sending'",(detail,mid))

    def pulse(self):
        broker = getattr(self, "consult_broker", None)
        if broker is not None:
            with contextlib.suppress(Exception):
                broker.poll()
        now=time.monotonic()
        if now<getattr(self,"next_pulse",0):
            return
        self.next_pulse=now+1
        try:
            self._pulse()
        except sqlite3.OperationalError as exc:
            # Временная блокировка базы чужой записью (2026-12-08 13:35: одна долгая запись уронила все каналы разом).
            # Пульс пропускается и повторяется через секунду; настоящую потерю воркера ловит reconcile (нет пульса > 45 с).
            if "locked" not in str(exc) and "busy" not in str(exc):
                raise
            self.lock_misses=getattr(self,"lock_misses",0)+1

    def _pulse(self):
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=d.get(db,self.task["task_id"])
            conv=db.execute("SELECT state FROM conversations WHERE run_id=?",(self.task["run_id"],)).fetchone()
            if conv is None or row["run_id"]!=self.task["run_id"]:
                raise ValueError("worker_fenced")
            state=conv[0]
            if state not in ACTIVE or row["phase"] in d.END or row["cancel_requested"]:
                raise ValueError("operator_stop")
            db.execute("UPDATE conversations SET heartbeat=? WHERE run_id=?",(time.time(),self.task["run_id"]))

    def init(self):
        if self.task["harness"]!="astra":
            return
        self.write({"id":1,"method":"initialize","params":{"clientInfo":{"name":"alena_dispatch","version":"1"}}})
        deadline=time.monotonic()+35
        while self.event(deadline).get("id")!=1:
            pass
        self.write({"method":"initialized","params":{}})
        work=self.task.get("work_profile",False)
        sandbox,approval="workspace-write" if work else "read-only","never"
        if self.task.get("trust_mode")==FULL_TRUST:
            th=load_template()[0]["harness_profiles"]["astra"]["thread"]
            sandbox,approval=th["sandbox"],th["approvalPolicy"]
        if work and self.task.get("work_resume",False) and self.task.get("work_session"):
            self.write({"id":2,"method":"thread/resume","params":{"threadId":self.task["work_session"],"cwd":self.task["folder"],
                        "model":d.PRESETS["astra"],"sandbox":sandbox,"approvalPolicy":approval,"config":{"model_reasoning_effort":"medium"}}})
        else:
            self.write({"id":2,"method":"thread/start","params":{"cwd":self.task["folder"],"ephemeral":not work,
                        "model":d.PRESETS["astra"],"sandbox":sandbox,"approvalPolicy":approval,"config":{"model_reasoning_effort":"medium"}}})
        while True:
            e=self.event(deadline)
            if e.get("id")==2:
                if "error" in e:
                    raise ValueError("thread_rejected")
                r=e["result"]
                if bool(r["thread"].get("ephemeral"))==work:
                    raise ValueError("thread_rejected")
                self.task["observed_session"]=r["thread"]["id"]
                check_observed(self.task,{"sandbox":(r.get("sandbox") or {}).get("type"),"approvalPolicy":r.get("approvalPolicy")})
                self.bind(r["thread"]["id"],r["model"])
                if self.task.get("delegated_worker"):
                    import delegation
                    delegation.verify_codex_inventory(self, deadline)
                return

    def mark(self,mid,state):
        with old.connect() as db:
            db.execute("UPDATE messages SET state=?,acknowledged=1 WHERE message_id=? AND state IN ('sending','accepted')",(state,mid))

    def turn(self,msg,text):
        preset=self.task["harness"]
        mid=msg["message_id"]
        if preset=="astra":
            return self.astra_turn(mid,text)
        if preset=="claude":
            self.write(claude_input(self.task.get("work_session") or self.task["run_id"],mid,text))
        elif preset=="neon":
            self.write(neon_input(text))

        deadline=time.monotonic()+self.limit()
        receipt=False
        self.final_mid=None
        self.steered={}
        cur=mid
        while True:
            self.steer_poll(cur)
            e=self.event(deadline,tick=STEER_POLL)
            if e is None:
                continue
            if preset=="claude":
                if e.get("type")=="system" and e.get("subtype")=="init" and not getattr(self,"profile_checked",False):
                    self.task["observed_session"]=e.get("session_id")
                    check_observed(self.task,{"permissionMode":e.get("permissionMode")})
                    self.profile_checked=True
                if e.get("session_id"):
                    self.bind(e["session_id"],e.get("model") if e.get("subtype")=="init" else None)
                if e.get("type")=="user" and e.get("uuid")==cur and e.get("session_id")==self.session:
                    receipt=True
                    self.mark(cur,"accepted")
                elif e.get("type")=="user" and e.get("uuid") in self.steered and e.get("session_id")==self.session:
                    self.steered[e["uuid"]]=True
                    self.mark(e["uuid"],"accepted")
                if e.get("type")=="result":
                    if self.task.get("delegated_worker") and not getattr(self,"profile_checked",False):
                        raise ValueError("profile_mismatch")
                    if not receipt:
                        raise ValueError("unconfirmed_message")
                    if self.session!=(self.task.get("work_session") or self.task["run_id"]) or e.get("session_id")!=self.session or e.get("is_error") or e.get("subtype")!="success":
                        raise ValueError("harness_result_error")
                    usage=e.get("modelUsage",{})
                    if d.PRESETS[preset] in usage:
                        self.model=d.PRESETS[preset]
                    answer=e["result"]
                    consumed=[m for m,r in self.steered.items() if r]
                    waiting=[m for m,r in self.steered.items() if not r]
                    for m in consumed:
                        self.deliver_extra(m,answer,"answered_in_turn:"+cur)
                    if not waiting:
                        self.final_mid=cur
                        self.steered={}
                        return answer
                    # Записанные, но ещё не принятые сообщения Claude выполнит следующим ходом той же сессии.
                    self.deliver_extra(cur,answer)
                    cur=waiting[0]
                    self.steered={m:False for m in waiting[1:]}
                    receipt=False
                    deadline=time.monotonic()+self.limit()
            elif preset=="neon":
                if e.get("event")=="init":
                    if not getattr(self,"profile_checked",False):
                        self.task["observed_session"]=e.get("conversation_id")
                        check_observed(self.task,{"permission_mode":(e.get("init") or {}).get("permission_mode")})
                        self.profile_checked=True
                    self.bind(e["conversation_id"],e.get("model"))
                if e.get("event")=="result":
                    if self.task.get("delegated_worker") and not getattr(self,"profile_checked",False):
                        raise ValueError("profile_mismatch")
                    result=e["result"]
                    self.bind(result["conversation_id"])
                    if result.get("status")!="SUCCESS":
                        raise ValueError("harness_result_error")
                    self.final_mid=cur
                    return result["response"]

    def limit(self):
        work=getattr(self,"task",{}).get("work_profile",False)
        limit=WORK_TURN_TIMEOUT if work else TURN_TIMEOUT
        test_timeout=os.environ.get("DISPATCH_TEST_WORK_TIMEOUT")
        db_override=os.environ.get("AGENT_STATUS_DB","")
        if work and test_timeout and db_override and Path(db_override).resolve().is_relative_to(Path("/private/tmp")):
            limit=min(30,max(1,float(test_timeout)))
        return limit

    def astra_turn(self,mid,text):
        self.write(astra_input(self.session,mid,text))
        deadline=time.monotonic()+self.limit()
        turn=None
        answers={}
        completed={}
        self.final_mid=None
        self.steered={}
        while True:
            if turn is not None and turn not in completed:
                self.steer_poll(mid,turn)
            e=self.event(deadline,tick=STEER_POLL)
            if e is None:
                continue
            if e.get("id")==mid:
                if "error" in e:
                    raise ValueError("turn_rejected")
                turn=e["result"]["turn"]["id"]
                self.mark(mid,"accepted")
            sid=e.get("id")
            if isinstance(sid,str) and sid.startswith("steer:") and sid[6:] in self.steered:
                if "error" in e:
                    self.steered.pop(sid[6:])
                    self.unsteer(sid[6:],"steer_rejected")
                else:
                    self.steered[sid[6:]]=True
                    self.mark(sid[6:],"accepted")
            params=e.get("params",{})
            if params.get("threadId")==self.session:
                if e.get("method")=="item/completed" and params["item"]["type"]=="agentMessage":
                    answers[params["turnId"]]=params["item"]["text"]
                if e.get("method")=="turn/completed":
                    completed[params["turn"]["id"]]=params["turn"]["status"]
            if turn is not None and turn in completed:
                if completed[turn]!="completed":
                    raise ValueError("harness_result_error")
                answer=answers.get(turn,"")
                # Ход завершился раньше ответа на turn/steer (находка neon-02 Коллоквиума): ответ ещё может прийти.
                # Ждём его до STEER_SETTLE секунд; без ответа сообщение НЕ возвращается в очередь автоматически
                # (это могло дать дубль), а остаётся sent_unconfirmed → delivery.retry сверит транскрипт.
                settle=time.monotonic()+STEER_SETTLE
                while any(not ok for ok in self.steered.values()) and time.monotonic()<settle:
                    ev=self.event(settle+1,tick=0.2)   # tick вернёт None раньше дедлайна — turn_timeout здесь невозможен
                    sid=(ev or {}).get("id")
                    if isinstance(sid,str) and sid.startswith("steer:") and sid[6:] in self.steered:
                        if "error" in ev:
                            self.steered.pop(sid[6:])
                            self.unsteer(sid[6:],"steer_rejected")
                        else:
                            self.steered[sid[6:]]=True
                            self.mark(sid[6:],"accepted")
                for m,ok in list(self.steered.items()):
                    if ok:
                        self.deliver_extra(m,answer,"answered_in_turn:"+mid)
                    else:
                        with old.connect() as db:
                            db.execute("UPDATE messages SET detail='steer_result_unknown' WHERE message_id=? AND state='sending'",(m,))
                self.steered={}
                self.final_mid=mid
                return answer

    def close(self):
        self.stopping.set()
        with contextlib.suppress(OSError):
            self.proc.stdin.close()
        try:
            self.proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.proc.pid,signal.SIGTERM)
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(self.proc.pid,signal.SIGKILL)
                self.proc.wait()


def work(task_id,run_id):
    with old.connect() as db:
        task=d.get(db,task_id)
        if task["run_id"]!=run_id or task["adapter"]!="dialogue":
            return
        task=dict(task)
        exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='claude_work_profiles'").fetchone()
        task["work_profile"]=bool(exists and db.execute("SELECT 1 FROM claude_work_profiles WHERE run_id=?",(run_id,)).fetchone())
        resume_table=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='claude_work_resumes'").fetchone()
        task["work_resume"]=bool(resume_table and db.execute("SELECT 1 FROM claude_work_resumes WHERE run_id=?",(run_id,)).fetchone())
        recovery_table=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='claude_work_recoveries'").fetchone()
        recovery=db.execute("SELECT new_session FROM claude_work_recoveries WHERE run_id=? ORDER BY seq DESC LIMIT 1",(run_id,)).fetchone() if recovery_table else None
        task["work_session"]=recovery["new_session"] if recovery else None
        mode_table=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='work_profile_modes'").fetchone()
        mode=db.execute("SELECT mode FROM work_profile_modes WHERE run_id=?",(run_id,)).fetchone() if mode_table else None
        task["trust_mode"]=mode["mode"] if mode else None
        wm, op, sl, _ad = d.task_lease_spec(db, task_id, default_mode="exclusive" if task["work_profile"] else None)
        task["write_mode"] = wm
        task["owned_paths"] = op
        task["shared_locks"] = sl
        task["scope_rule"] = build_scope_rule(wm, op, sl) if (task["work_profile"] or wm is not None) else ""
        import delegation
        task["delegation"] = delegation.enabled(db, task)
        task["delegated_worker"] = is_delegated_worker(db,task)
        task["depth"] = int(task.get("depth") or 0)
        if task["harness"]!="claude":
            # Codex threads and Antigravity conversations get their ID from the harness; resume uses the bound one.
            conv=db.execute("SELECT session FROM conversations WHERE run_id=?",(run_id,)).fetchone()
            task["work_session"]=conv["session"] if task["work_resume"] and conv and conv["session"] else None
            task["work_resume"]=bool(task["work_resume"] and task["work_session"])
    lock=d.path_for(task_id)/".dialogue-owner"
    released_folders = []
    with lock.open("a") as handle:
        try:
            fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return
        with old.connect() as db:
            if db.execute("UPDATE conversations SET state='busy' WHERE run_id=? AND state='starting'",(run_id,)).rowcount!=1:
                return
            delivery.stamp_worker(db,run_id,steer=task["harness"] in STEER_HARNESSES)
        channel=None
        consult_broker=None
        scope_injected=False
        try:
            if task["depth"] == 0 and task["host_ref"] == "mac" and task.get("folder") and Path(task["folder"]).is_dir():
                import consult as consult_mod
                consult_broker = consult_mod.ConsultBroker(task)
            channel=Channel(task)
            channel.consult_broker = consult_broker
            channel.init()
            if channel.session:
                with old.connect() as db:  # native session known before the first turn: persist it now
                    db.execute("UPDATE conversations SET session=? WHERE run_id=?",(channel.session,run_id))
                    db.execute("UPDATE tasks SET session_id=? WHERE task_id=?",(channel.session,task_id))
            while True:
                channel.pulse()
                if task["delegation"] and channel.session:
                    delegation.drain(task_id,run_id,channel.session)
                if consult_broker is not None:
                    with contextlib.suppress(Exception):
                        consult_broker.poll()
                if channel.proc.poll() is not None:
                    raise ValueError("channel_eof")
                with old.connect() as db:
                    has_pending=db.execute("SELECT 1 FROM messages WHERE run_id=? AND state='pending' LIMIT 1",(run_id,)).fetchone()
                if not has_pending:
                    channel.idle_events()
                    time.sleep(.2)
                    continue
                with old.connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    row=d.get(db,task_id)
                    msg=db.execute("SELECT * FROM messages WHERE run_id=? AND state='pending' ORDER BY seq LIMIT 1",(run_id,)).fetchone()
                    if msg and not row["archived"] and row["phase"] not in d.END and not row["cancel_requested"]:
                        if msg["session"] and msg["session"]!=channel.session:
                            raise ValueError("session_mismatch")
                        # The native session ID (harness thread/conversation/session, not task_id/run_id) is stored
                        # on the message BEFORE the turn is written, so a later break can resume exactly this session.
                        db.execute("UPDATE messages SET state='sending',session=COALESCE(?,session) WHERE message_id=?",(channel.session,msg["message_id"]))
                        if not db.execute("UPDATE conversations SET state='busy' WHERE run_id=? AND state IN ('ready','busy')",(run_id,)).rowcount:
                            raise ValueError("worker_fenced")
                        db.execute("UPDATE tasks SET phase='running' WHERE task_id=?",(task_id,))
                        d.snapshot(db,task_id,"dialogue_sending")
                    else:
                        msg=None
                if msg is None:
                    time.sleep(.15)
                    continue
                d.flush(task_id)
                mid=msg["message_id"]
                text=(d.path_for(task_id)/"outbox"/mid).read_bytes().decode("utf-8")
                if hashlib.sha256(text.encode()).hexdigest()!=msg["digest"]:
                    raise ValueError("outbox_mismatch")
                turn_text = text
                if not scope_injected and task.get("scope_rule") and (task["harness"] != "claude" or not task.get("work_profile")):
                    turn_text = task["scope_rule"] + "\n\n" + text
                    scope_injected = True
                if task["delegation"] and msg["request_key"] == "@initial":
                    turn_text = delegation.instructions(task) + "\n\n" + turn_text
                before_snap, before_git = None, None
                if task["host_ref"] == "mac" and task.get("write_mode") in ("scoped_write", "read_only"):
                    before_snap = d.snapshot_folder_state(task["folder"])
                    before_git = set(d.git_dirty_files(task["folder"]))
                answer=channel.turn(msg,turn_text)
                mid=getattr(channel,"final_mid",None) or mid
                if before_snap is not None:
                    with contextlib.suppress(Exception):
                        detect_scope_violation(task, mid, before_snap, before_git)
                if not isinstance(answer,str) or not answer.strip():
                    raise ValueError("missing_answer")
                if len(answer.encode())>ANSWER_LIMIT:
                    raise ValueError("oversized_answer")
                preview=answer.encode()[:PREVIEW_BYTES].decode(errors="ignore")
                with old.connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    row=d.get(db,task_id)
                    if row["phase"] in d.END or row["cancel_requested"]:
                        raise ValueError("operator_stop")
                    now=time.time()
                    if not db.execute("""UPDATE messages SET state='delivered',answer=?,session=?
                                         WHERE message_id=? AND run_id=? AND state IN ('sending','accepted')
                                         AND EXISTS(SELECT 1 FROM conversations WHERE run_id=? AND state='busy')""",
                                      (answer,channel.session,mid,run_id,run_id)).rowcount:
                        raise ValueError("worker_fenced")
                    db.execute("UPDATE tasks SET phase='waiting_for_user',verified_at=?,heartbeat=?,summary='Ответ исполнителя получен' WHERE task_id=?",(now,now,task_id))
                    db.execute("UPDATE dispatch SET last_answer=?,actual_model=?,actual_effort='medium' WHERE task_id=?",(preview,channel.model,task_id))
                    db.execute("UPDATE conversations SET state='ready',heartbeat=? WHERE run_id=?",(now,run_id))
                    delegation.record(db,task,channel.session,mid,answer)
                    d.snapshot(db,task_id,"dialogue_reply")
                d.flush(task_id)
                # Конец хода ≠ завершение карточки: регистрируется только финальный манифест, если исполнитель его записал
                # (completion.py). Воркер ничего не принимает и не отправляет; сбой регистрации виден в worker-error.log.
                try:
                    import completion
                    completion.register_file(task_id,f"worker:{task['harness']}",event_id=f"{channel.session}:{mid}")
                except Exception as exc:  # noqa: BLE001 — регистрация не должна ронять диалог
                    with contextlib.suppress(OSError), (d.path_for(task_id)/"worker-error.log").open("a") as log:
                        log.write(f"--- {time.strftime('%Y-%m-%dT%H:%M:%S%z')} completion_register_failed {type(exc).__name__}: {exc}\n")
        except Exception as exc:
            why=str(exc) if type(exc) is ValueError and str(exc) in {
                "channel_eof","operator_stop","idle_channel_expired","outbox_mismatch","session_mismatch",
                "harness_result_error","thread_rejected","turn_rejected","turn_timeout","missing_answer","write_timeout","unapproved_folder","worker_fenced","unexpected_terminal","unconfirmed_message","oversized_answer","profile_mismatch"} else "channel_failure"
            # «Сломалась» должна иметь журнал: трассировка неожиданного исключения пишется в материалы карточки.
            with contextlib.suppress(OSError):
                import traceback
                with (d.path_for(task_id)/"worker-error.log").open("a") as log:
                    log.write(f"--- {time.strftime('%Y-%m-%dT%H:%M:%S%z')} why={why}\n{traceback.format_exc()}\n")
        else:
            why="channel_closed"
        finally:
            if consult_broker is not None:
                with contextlib.suppress(Exception):
                    consult_broker.close()
            if channel:
                if why=="turn_timeout" and task.get("work_profile",False):
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(channel.proc.pid,signal.SIGTERM)
                channel.close()
            with old.connect() as db:
                db.execute("BEGIN IMMEDIATE")
                row=d.get(db,task_id)
                conv_row=db.execute("SELECT 1 FROM conversations WHERE run_id=? AND task_id=?",(run_id,task_id)).fetchone()
                # Ограждение: воркер чужого/исчезнувшего запуска не пишет сбой в карточку (найдено живым тестом 2026-12-07).
                fenced=row["run_id"]!=run_id or not conv_row
                if fenced:
                    why="worker_fenced"
                elif row["cancel_requested"] and row["host_ref"]!="mac":
                    why="remote_stop_unconfirmed"
                if not fenced and row["cancel_requested"] and row["host_ref"]=="mac" and why=="operator_stop" and row["phase"] not in d.END:
                    db.execute("UPDATE tasks SET phase='cancelled',verified_at=? WHERE task_id=?",(time.time(),task_id))
                    row=d.get(db,task_id)
                if fenced:
                    pass
                elif why=="turn_timeout" and task.get("work_profile",False) and row["phase"] not in d.END and not row["cancel_requested"]:
                    db.execute("UPDATE messages SET state='failed',detail=CASE WHEN state='pending' THEN 'not_delivered_pause' ELSE 'turn_timeout_result_unknown' END WHERE run_id=? AND state IN ('pending','sending','accepted') AND answer IS NULL",(run_id,))
                    db.execute("UPDATE conversations SET state='paused',failure='turn_timeout',heartbeat=? WHERE run_id=?",(time.time(),run_id))
                    db.execute("UPDATE tasks SET phase='waiting_for_user',verified_at=?,summary='Пауза: лимит рабочего хода; требуется решение' WHERE task_id=?",(time.time(),task_id))
                    db.execute("UPDATE dispatch SET waiting_reason='work_turn_timeout' WHERE task_id=?",(task_id,))
                    d.snapshot(db,task_id,"work_turn_paused")
                else:
                    failure(db,row,why)
                if not fenced:
                    released_folders = d.release_leases_in_db(db, task_id=task_id)
            d.flush(task_id)
    for f in released_folders:
        with contextlib.suppress(Exception):
            wake_queued(f)
