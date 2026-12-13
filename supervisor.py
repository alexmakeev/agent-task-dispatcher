#!/usr/bin/env python3
"""Автодоведение задач диспетчером (2026-12-08, handoff-example; поручение оператора). Без cron/launchd и без пользовательской
автоматизации: единственный процесс `dispatch _supervisor` запускает сам диспетчер при любом своём вызове (flock-синглтон),
тик раз в TICK_S. Политика хранится в базе: off | observe | act. Действует только на сбои, случившиеся ПОСЛЕ включения
(activated), и не на защищённые карточки (там только наблюдение и блокер).

Что делает за тик для каждой живой карточки с каналом:
1. Канал упал (failed с возобновимой причиной / paused) и ход не жив → harvest результата из транскрипта или ОДИН resume_work
   в той же сессии; если он уже был или сессия не сохранена → ОДИН recover_work (новая сессия того же автора) с авто-чекпойнтом;
   иначе — явный блокер (запись lifecycle error, владелец — координатор).
2. Канал жив, но есть прерванный ход без продолжения (случай channel_eof → новый старт → recover «not_interrupted»):
   продолжение уточнением в живой сессии, связанное через work_resume_attempts (delivery.resumed_by его учитывает).
3. Ход идёт: прогресс = рост транскрипта харнесса, изменение файлов рабочей папки, CPU дерева процессов харнесса.
   Нет прогресса STALL_S → «завис» (блокер-флаг + эскалация); нет прогресса STALL_ACT_S → SIGTERM группе харнесса
   (канал падает штатно и дальше п.1). Живой долгий ход с прогрессом не трогается.
4. Недоставленные уточнения (сессия их не получила) → delivery.retry: сперва сверка с транскриптом, лимит повторов.
5. Незавершённая выдача: release_log sending → только блокер (исход неизвестен, повтор дал бы дубль);
   completion — через собственный путь completion.py (владелец completion-example), если он предоставлен.
Каждое действие пишется в supervisor_actions с ключом (incident, kind, attempt) — повторов нет.
"""
import contextlib
import fcntl
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import registry as old  # noqa: E402

TICK_S = 30
STALL_S = int(os.environ.get("DISPATCH_SUPERVISOR_STALL_S", 1200))           # 20 мин без прогресса → «завис», эскалация
STALL_ACT_S = int(os.environ.get("DISPATCH_SUPERVISOR_STALL_ACT_S", 3600))   # 60 мин без прогресса → остановить харнесс
UNDELIVERED_S = 120                                                           # уточнение не получено 2 мин при живом канале
CPU_MIN_S = 2.0                                                               # CPU дерева харнесса, считающийся прогрессом
RELEASE_OPEN_S = 600                                                          # выдача без итога 10 мин → блокер
STORM_N = 3                                                                   # ≥3 каналов упали в пределах STORM_WINDOW_S — массовый сбой
STORM_WINDOW_S = 60                                                           # (причина вне карточек: автодействия запрещены)
MAX_ACTIONS_PER_TICK = 2                                                      # resume/recover/continue/stop за один тик
MAX_RECOVER = 1                                                               # новых сессий на запуск карточки
DEFAULT_PROTECTED = []  # set via "supervisor policy … protected"                      # APK-сессии: только наблюдение
AUTHOR = "supervisor"
_BUDGET = [0]                                                                 # активных восстановлений в текущем тике
SCHEMA = """
CREATE TABLE IF NOT EXISTS supervisor_policy(id INTEGER PRIMARY KEY CHECK(id=1), mode TEXT NOT NULL, activated REAL NOT NULL,
 protected TEXT NOT NULL, updated REAL NOT NULL, author TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS supervisor_progress(run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, turn TEXT, signature TEXT NOT NULL,
 changed REAL NOT NULL, observed REAL NOT NULL, detail TEXT);
CREATE TABLE IF NOT EXISTS supervisor_incidents(incident TEXT PRIMARY KEY, task_id TEXT NOT NULL, kind TEXT NOT NULL, opened REAL NOT NULL,
 state TEXT NOT NULL, updated REAL NOT NULL, reason TEXT, next_action TEXT, escalated REAL);
CREATE TABLE IF NOT EXISTS supervisor_actions(seq INTEGER PRIMARY KEY, incident TEXT NOT NULL, task_id TEXT NOT NULL, kind TEXT NOT NULL,
 attempt INTEGER NOT NULL, created REAL NOT NULL, outcome TEXT, detail TEXT, UNIQUE(incident, kind, attempt));
"""
RESUME_TEXT = ("Автовосстановление диспетчера: предыдущий ход оборвался ({why}) до ответа. Продолжи ту же задачу с места обрыва. "
               "Сначала проверь файлы рабочей папки и свой транскрипт, что уже сделано; не повторяй вслепую действия с побочными эффектами "
               "(отправки, публикации, удаления). Если всё уже готово — дай итоговый ответ.")
CONTINUE_TEXT = ("Автовосстановление диспетчера: ход по сообщению «{key}» оборвался ({why}) и не был продолжен; канал перезапущен. "
                 "Продолжи эту задачу. Сначала проверь файлы рабочей папки и что уже сделано; не повторяй вслепую побочные действия. "
                 "Исходный текст сообщения:\n\n{text}")
RECOVER_TEXT = ("Продолжи задачу карточки по брифу и чекпойнту. Если результат уже готов — проверь его и дай итоговый ответ.")


def base():
    return Path(old.DB).resolve().parent


def ensure(db):
    db.executescript(SCHEMA)


def policy(db=None):
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='supervisor_policy'").fetchone():
            return dict(mode="off", activated=None, protected=DEFAULT_PROTECTED)
        r = db.execute("SELECT * FROM supervisor_policy WHERE id=1").fetchone()
        if not r:
            return dict(mode="off", activated=None, protected=DEFAULT_PROTECTED)
        return dict(mode=r["mode"], activated=r["activated"], protected=json.loads(r["protected"]), updated=old.utc(r["updated"]), author=r["author"])


def set_policy(mode, author, protected=None):
    if mode not in ("off", "observe", "act"):
        raise ValueError("supervisor: режим off|observe|act")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        cur = db.execute("SELECT * FROM supervisor_policy WHERE id=1").fetchone()
        prot = protected if protected is not None else (json.loads(cur["protected"]) if cur else DEFAULT_PROTECTED)
        now = time.time()
        # activated — граница «новых» сбоев: сдвигается только при включении из off (старые сбои не подхватываются задним числом)
        activated = cur["activated"] if cur and cur["mode"] != "off" else now
        db.execute("INSERT OR REPLACE INTO supervisor_policy VALUES (1,?,?,?,?,?)", (mode, activated, json.dumps(prot), now, author))
    return policy()


# ---------------------------------------------------------------- журнал действий и инцидентов
ACTIVE_KINDS = ("resume", "recover", "continue", "stop_harness")


class Deferred(Exception):
    """Лимит активных восстановлений за тик исчерпан — действие откладывается до следующего тика."""


def _action(db, incident, task_id, kind, outcome=None, detail=None, attempt=1):
    """Одно действие на (incident, kind, attempt). Возвращает False, если такое уже было (дедуп).
    Активные виды списывают бюджет тика только при реальной записи действия; без бюджета — Deferred."""
    if kind in ACTIVE_KINDS:
        if db.execute("SELECT 1 FROM supervisor_actions WHERE incident=? AND kind=? AND attempt=?", (incident, kind, attempt)).fetchone():
            return False
        if _BUDGET[0] >= MAX_ACTIONS_PER_TICK:
            raise Deferred(kind)
        _BUDGET[0] += 1
    return bool(db.execute("INSERT OR IGNORE INTO supervisor_actions(incident,task_id,kind,attempt,created,outcome,detail) VALUES (?,?,?,?,?,?,?)",
                           (incident, task_id, kind, attempt, time.time(), outcome, json.dumps(detail, ensure_ascii=False) if detail else None)).rowcount)


def _done(db, incident, kind):
    return db.execute("SELECT 1 FROM supervisor_actions WHERE incident=? AND kind=?", (incident, kind)).fetchone() is not None


def _set_outcome(db, incident, kind, outcome, detail=None):
    db.execute("UPDATE supervisor_actions SET outcome=?,detail=COALESCE(?,detail) WHERE incident=? AND kind=?",
               (outcome, json.dumps(detail, ensure_ascii=False) if detail else None, incident, kind))


def _incident(db, incident, task_id, kind, state, reason=None, next_action=None):
    now = time.time()
    db.execute("""INSERT INTO supervisor_incidents(incident,task_id,kind,opened,state,updated,reason,next_action) VALUES (?,?,?,?,?,?,?,?)
                  ON CONFLICT(incident) DO UPDATE SET state=excluded.state,updated=excluded.updated,
                  reason=COALESCE(excluded.reason,reason),next_action=COALESCE(excluded.next_action,next_action)""",
               (incident, task_id, kind, now, state, now, reason, next_action))


def _escalate(incident, task_id, reason, next_action, stage="error"):
    """Явный блокер: запись lifecycle (стадия error, владелец — координатор). Один раз на инцидент."""
    import lifecycle
    with old.connect() as db:
        ensure(db)
        if db.execute("SELECT escalated FROM supervisor_incidents WHERE incident=?", (incident,)).fetchone()[0]:
            return False
        db.execute("UPDATE supervisor_incidents SET escalated=? WHERE incident=?", (time.time(), incident))
    with contextlib.suppress(ValueError):
        if stage == "error":
            lifecycle.note(task_id, "error", "координатор", next_action, AUTHOR, reason=f"[автодоведение] {reason}")
        else:
            lifecycle.note(task_id, stage, "автодоведение (диспетчер)", f"[автодоведение] {reason}; {next_action}", AUTHOR)
    return True


def _blocked(incident, task_id, kind, reason, next_action):
    with old.connect() as db:
        ensure(db)
        _incident(db, incident, task_id, kind, "blocked", reason, next_action)
    _escalate(incident, task_id, reason, next_action)
    return dict(task_id=task_id, incident=incident, state="blocked", reason=reason, next_action=next_action)


def open_incidents(db, task_id):
    """Для доски lifecycle: открытые инциденты карточки (только чтение)."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='supervisor_incidents'").fetchone():
        return []
    return [dict(r) for r in db.execute("SELECT incident,kind,state,reason,next_action,opened,updated FROM supervisor_incidents "
                                        "WHERE task_id=? AND state IN ('open','stalled','blocked','recovering') ORDER BY opened", (task_id,))]


# ---------------------------------------------------------------- прогресс хода
def _cpu_seconds(pgid):
    r = subprocess.run(["/bin/ps", "-A", "-o", "pgid=,time="], capture_output=True, text=True)
    total = 0.0
    for line in r.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == str(pgid):
            t = parts[1].replace("-", ":").split(":")
            with contextlib.suppress(ValueError):
                secs = 0.0
                for x in t:
                    secs = secs * 60 + float(x)
                total += secs
    return round(total, 1)


def _folder_mtime(folder, owned_paths=None, limit=3000):
    """Последнее изменение файлов рабочей папки (при scoped_write — строго внутри owned_paths)."""
    best, n = 0.0, 0
    base = Path(folder)
    if owned_paths is not None and "." not in owned_paths:
        if not owned_paths:
            return 0.0
        with contextlib.suppress(OSError):
            for rel in owned_paths:
                target = base / rel
                if not target.exists():
                    continue
                if target.is_file() or target.is_symlink():
                    n += 1
                    if n > limit:
                        return best
                    with contextlib.suppress(OSError):
                        best = max(best, target.stat().st_mtime)
                elif target.is_dir():
                    for root, dirs, files in os.walk(target):
                        dirs[:] = [x for x in dirs if x not in (".git", "node_modules", "build", ".gradle", "__pycache__", ".venv")]
                        for f in files:
                            n += 1
                            if n > limit:
                                return best
                            with contextlib.suppress(OSError):
                                best = max(best, os.stat(os.path.join(root, f)).st_mtime)
        return best
    with contextlib.suppress(OSError):
        for root, dirs, files in os.walk(folder):
            dirs[:] = [x for x in dirs if x not in (".git", "node_modules", "build", ".gradle", "__pycache__", ".venv")]
            for f in files:
                n += 1
                if n > limit:
                    return best
                with contextlib.suppress(OSError):
                    best = max(best, os.stat(os.path.join(root, f)).st_mtime)
    return best


def progress(db, task, conv):
    """Подпись прогресса хода и время её последнего изменения. Возвращает dict(changed, idle_s, detail)."""
    import dialogue
    import dispatcher as d
    sig = {}
    path = dialogue.native_transcript(task["harness"], conv["session"]) if conv["session"] else None
    if path:
        with contextlib.suppress(OSError):
            st = path.stat()
            sig["transcript"] = [st.st_size, st.st_mtime]
    wm, op, _sl, _ad = d.task_lease_spec(db, task["task_id"], default_mode=None)
    if not task["folder"] or wm == "read_only":
        sig["folder"] = 0
    elif wm == "scoped_write" and op and "." not in op:
        sig["folder"] = _folder_mtime(task["folder"], owned_paths=op)
    else:
        sig["folder"] = _folder_mtime(task["folder"])
    cpu = None
    rec = dialogue.harness_record_path(task["task_id"])
    with contextlib.suppress(ValueError, KeyError, OSError):
        info = json.loads(rec.read_text())
        cpu = _cpu_seconds(info["pgid"])
    turn = db.execute("SELECT message_id FROM messages WHERE run_id=? AND state IN ('sending','accepted') ORDER BY seq DESC LIMIT 1",
                      (task["run_id"],)).fetchone()
    turn = turn[0] if turn else None
    signature = hashlib.sha256(json.dumps(sig, sort_keys=True).encode()).hexdigest()
    now = time.time()
    prev = db.execute("SELECT * FROM supervisor_progress WHERE run_id=?", (task["run_id"],)).fetchone()
    base_cpu = (json.loads(prev["detail"] or "{}").get("cpu_base") if prev else None)
    # CPU — прогресс только при заметной работе (фоновые таймеры харнесса дают доли секунды и прогрессом не считаются)
    cpu_moved = cpu is not None and base_cpu is not None and cpu - base_cpu >= CPU_MIN_S
    if not prev or prev["signature"] != signature or prev["turn"] != turn or cpu_moved or base_cpu is None:
        changed, base_cpu = now, cpu
    else:
        changed = prev["changed"]
    sig.update(cpu=cpu, cpu_base=base_cpu)
    db.execute("INSERT OR REPLACE INTO supervisor_progress VALUES (?,?,?,?,?,?,?)",
               (task["run_id"], task["task_id"], turn, signature, changed, now, json.dumps(sig)))
    return dict(changed=changed, idle_s=int(now - changed), detail=sig, turn=turn)


# ---------------------------------------------------------------- обработчики
def _checkpoint(task, check, reason):
    """Авто-чекпойнт для новой сессии — файл в рабочей папке (.dispatch/), только факты из базы диспетчера."""
    import dispatcher as d
    folder = Path(task["folder"]).resolve()
    cp = folder / ".dispatch" / f"auto-checkpoint-{task['task_id'][:8]}-{int(time.time())}.md"
    cp.parent.mkdir(parents=True, exist_ok=True)
    with old.connect() as db:
        msgs = db.execute("SELECT seq,request_key,state,detail,answer IS NOT NULL AS answered FROM messages WHERE run_id=? ORDER BY seq DESC LIMIT 15",
                          (task["run_id"],)).fetchall()
        last = db.execute("SELECT last_answer FROM dispatch WHERE task_id=?", (task["task_id"],)).fetchone()
    lines = [f"# Авто-чекпойнт диспетчера: {task['title']}", "", f"Карточка {task['task_id']}, причина: {reason}.",
             f"Прерванное сообщение: {json.dumps(check.get('interrupted'), ensure_ascii=False)}", "", "## Последние сообщения (новые сверху)"]
    lines += [f"- #{m['seq']} {m['request_key']}: {m['state']}{' ' + m['detail'] if m['detail'] else ''}{' (с ответом)' if m['answered'] else ''}" for m in msgs]
    lines += ["", "## Последний ответ (превью)", (last[0] if last and last[0] else "—")[:4000], "",
              f"Полный бриф и материалы: {d.path_for(task['task_id'])}"]
    cp.write_text("\n".join(lines))
    return cp


def handle_failure(task, conv, act):
    """Канал упал: harvest / один resume / один recover / блокер."""
    import dialogue
    check = dialogue.recovery_check(task["task_id"])
    if check["turn_alive"]:
        return dict(state="waiting", reason="ход ещё жив (воркер или харнесс)")
    intr = check["interrupted"]
    incident = f"fail:{task['run_id']}:{intr['message_id'] if intr else 'none'}"
    why = conv["failure"] or conv["state"]
    with old.connect() as db:
        ensure(db)
        work = dialogue.is_work_profile(db, task["run_id"])
        _incident(db, incident, task["task_id"], "channel_failure", "open", f"канал {conv['state']} ({why})")
        recovers = db.execute("SELECT COUNT(*) FROM supervisor_actions WHERE task_id=? AND kind='recover' AND incident LIKE ?",
                              (task["task_id"], f"fail:{task['run_id']}:%")).fetchone()[0]
    if not intr:
        with old.connect() as db:
            pending = db.execute("""SELECT COUNT(*) FROM messages WHERE run_id=? AND answer IS NULL AND acknowledged=0 AND created>=?
                                    AND state IN ('pending','failed') AND COALESCE(detail,'') NOT LIKE 'redirected:%'
                                    AND COALESCE(detail,'') NOT LIKE 'superseded_by:%' AND COALESCE(detail,'') NOT LIKE 'not_delivered_withdrawn%'""",
                                 (task["run_id"], conv["heartbeat"] - 3600)).fetchone()[0]
        if not pending:
            # Канал закрылся между ходами, незавершённой работы нет: ничего не отправлять (2026-12-08 13:35 — урок массового resume)
            with old.connect() as db:
                _incident(db, incident, task["task_id"], "channel_failure", "idle", f"канал {conv['state']} ({why}) между ходами; незавершённой работы нет",
                          "ничего не требуется; при следующем поручении — resume-work/start-work координатором")
            return dict(state="idle_closed", incident=incident)
    if not act:
        return dict(state="observe", incident=incident)
    if not work:
        return _blocked(incident, task["task_id"], "channel_failure", f"канал упал ({why}); карточка не в рабочем профиле — автовозобновление не поддерживается",
                        "решение координатора: start-work/promote-work или закрыть карточку")
    if not check["interrupted_is_resume"] and not check["resume_attempt"]:
        key = f"auto-resume:{intr['message_id'][:8] if intr else 'none-' + str(int(conv['heartbeat']))}"
        with old.connect() as db:
            if not _action(db, incident, task["task_id"], "resume"):
                return dict(state="already", incident=incident)
        r = dialogue.resume_work(task["task_id"], RESUME_TEXT.format(why=why), key)
        with old.connect() as db:
            _set_outcome(db, incident, "resume", "harvested" if r.get("harvested") else ("resumed" if r.get("resumed") else r.get("reason")), r)
            _incident(db, incident, task["task_id"], "channel_failure", "resolved" if r.get("harvested") else ("recovering" if r.get("resumed") else "open"))
        if r.get("harvested") or r.get("resumed"):
            return dict(state="harvested" if r.get("harvested") else "resumed", incident=incident, key=key)
        if r.get("reason") not in ("resume_already_attempted", "session_not_persisted"):
            return _blocked(incident, task["task_id"], "channel_failure", f"resume не выполнен: {r.get('reason')}", "recovery-check и решение координатора")
    if recovers >= MAX_RECOVER:
        return _blocked(incident, task["task_id"], "channel_failure",
                        f"автовосстановление исчерпано: resume и {MAX_RECOVER} новая сессия не довели ход ({why})",
                        "решение координатора: передать задачу свободной карточке (create start=work + redirect) или разбор харнесса")
    with old.connect() as db:
        if not _action(db, incident, task["task_id"], "recover"):
            return dict(state="already", incident=incident)
    cp = _checkpoint(task, check, f"канал {why}, resume невозможен или уже был")
    r = dialogue.recover_work(task["task_id"], RECOVER_TEXT, f"auto-recover:{incident[-8:]}", str(cp))
    with old.connect() as db:
        _set_outcome(db, incident, "recover", "recovered" if r.get("recovered") else r.get("reason"), r)
        _incident(db, incident, task["task_id"], "channel_failure", "recovering" if r.get("recovered") else "open")
    if r.get("recovered"):
        return dict(state="recovered", incident=incident, checkpoint=str(cp))
    return _blocked(incident, task["task_id"], "channel_failure", f"новая сессия не создана: {r.get('reason')}", "решение координатора")


def handle_orphan(task, conv, act, since):
    """Живой канал, но прерванный ход не продолжен (recover отвечает not_interrupted): продолжение в живой сессии."""
    import delivery
    import dialogue
    with old.connect() as db:
        rows = db.execute("""SELECT * FROM messages WHERE run_id=? AND state='failed' AND acknowledged=1 AND answer IS NULL
                             AND detail IN (?,?) AND created>=? ORDER BY seq DESC LIMIT 1""",
                          (task["run_id"], *dialogue.INTERRUPTED_DETAILS, since)).fetchall()
        if not rows or delivery.resumed_by(rows[0]):
            return None
        m = rows[0]
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='work_resume_attempts'").fetchone() and \
                db.execute("SELECT 1 FROM work_resume_attempts WHERE run_id=? AND interrupted IN (?,?)", (task["run_id"], m["message_id"], "restart:" + m["message_id"])).fetchone():
            return None            # продолжение уже отправлено (ждём его ответа)
        later = db.execute("SELECT 1 FROM messages WHERE run_id=? AND seq>? AND answer IS NOT NULL AND request_key NOT LIKE '@unsolicited:%'",
                           (task["run_id"], m["seq"])).fetchone()
        incident = f"orphan:{m['message_id']}"
        ensure(db)
        _incident(db, incident, task["task_id"], "interrupted_turn", "open", f"ход {m['request_key']} оборван ({m['detail']}), канал жив, продолжения нет")
    if later:
        # После обрыва сессия уже отвечала на другие сообщения — продолжать вслепую нельзя (контекст мог смениться)
        return _blocked(incident, task["task_id"], "interrupted_turn", f"ход {m['request_key']} оборван, после него сессия отвечала на новые сообщения",
                        f"решение координатора: retry {m['request_key']} или снять как неактуальное")
    if not act:
        return dict(state="observe", incident=incident)
    with old.connect() as db:
        if not _action(db, incident, task["task_id"], "continue"):
            return dict(state="already", incident=incident)
    import dispatcher as d
    text = (d.path_for(task["task_id"]) / "outbox" / m["message_id"]).read_bytes().decode()
    key = f"auto-continue:{m['message_id'][:8]}"
    r = dialogue.clarify(task["task_id"], CONTINUE_TEXT.format(key=m["request_key"], why=m["detail"], text=text[:24000]), key)
    with old.connect() as db:
        if r.get("message_id"):
            db.executescript(dialogue.RECOVERY_SCHEMA)
            db.execute("INSERT OR IGNORE INTO work_resume_attempts VALUES (?,?,?,?,?,?)",
                       (task["run_id"], m["message_id"], key, r["message_id"], conv["session"] or "", time.time()))
        _set_outcome(db, incident, "continue", "sent" if r.get("message_id") else r.get("reason"), dict(key=key))
        _incident(db, incident, task["task_id"], "interrupted_turn", "recovering" if r.get("message_id") else "open")
    return dict(state="continued", incident=incident, key=key)


def handle_stall(task, conv, act):
    import dialogue
    with old.connect() as db:
        ensure(db)
        p = progress(db, task, conv)
    incident = f"stall:{task['run_id']}:{p['turn'] or 'none'}"
    if p["idle_s"] < STALL_S:
        with old.connect() as db:
            db.execute("UPDATE supervisor_incidents SET state='resolved',updated=? WHERE incident=? AND state='stalled'", (time.time(), incident))
        return dict(state="live", idle_s=p["idle_s"])
    with old.connect() as db:
        _incident(db, incident, task["task_id"], "stall", "stalled", f"ход без прогресса {p['idle_s'] // 60} мин (транскрипт, файлы папки, CPU не менялись)",
                  "ждать; при отсутствии прогресса автодоведение остановит харнесс и возобновит ход")
    if not act or p["idle_s"] < STALL_ACT_S:
        return dict(state="stalled", idle_s=p["idle_s"], incident=incident)
    rec = dialogue.harness_record_path(task["task_id"])
    try:
        info = json.loads(rec.read_text())
    except (OSError, ValueError):
        return _blocked(incident, task["task_id"], "stall", "завис, но процесс харнесса неизвестен", "разбор координатора")
    with old.connect() as db:
        if not _action(db, incident, task["task_id"], "stop_harness", detail=dict(pgid=info.get("pgid"), idle_s=p["idle_s"])):
            return dict(state="already", incident=incident)
    with contextlib.suppress(ProcessLookupError, PermissionError):
        if dialogue._pid_alive(int(info["pid"]), info["argv0"]):
            os.killpg(int(info["pgid"]), signal.SIGTERM)
    with old.connect() as db:
        _incident(db, incident, task["task_id"], "stall", "recovering", next_action="канал упадёт штатно, дальше resume")
    _escalate(incident, task["task_id"], f"ход без прогресса {p['idle_s'] // 60} мин при живом воркере — харнесс остановлен автодоведением",
              "дальше автоматически: resume той же сессии; при неудаче — новая сессия или блокер", stage="executing")
    return dict(state="stopped_harness", incident=incident)


def handle_undelivered(task, conv, act, since):
    import delivery
    out = []
    with old.connect() as db:
        rows = db.execute("""SELECT * FROM messages WHERE run_id=? AND acknowledged=0 AND answer IS NULL AND created>=? AND created<?
                             AND state IN ('failed','sending','accepted') ORDER BY seq""", (task["run_id"], since, time.time() - UNDELIVERED_S)).fetchall()
    for m in rows:
        st = delivery.stage_of(m)
        if st not in ("failed", "sent_unconfirmed") or (m["detail"] or "").startswith(("not_delivered_withdrawn", "redirected:", "superseded_by:", "held_for_restart:")):
            continue
        incident = f"undelivered:{m['message_id']}"
        with old.connect() as db:
            ensure(db)
            _incident(db, incident, task["task_id"], "undelivered", "open", f"уточнение {m['request_key']} не получено сессией ({m['detail'] or m['state']})")
            n = db.execute("SELECT COUNT(*) FROM supervisor_actions WHERE incident=? AND kind='retry'", (incident,)).fetchone()[0]
        if not act:
            out.append(dict(state="observe", incident=incident))
            continue
        if n >= delivery.RETRY_LIMIT:
            out.append(_blocked(incident, task["task_id"], "undelivered", f"уточнение {m['request_key']} не доставлено после {n} повторов",
                                f"решение координатора: redirect {m['request_key']} в свободную карточку"))
            continue
        with old.connect() as db:
            _action(db, incident, task["task_id"], "retry", attempt=n + 1)
        r = delivery.retry(task["task_id"], m["request_key"], AUTHOR)
        with old.connect() as db:
            db.execute("UPDATE supervisor_actions SET outcome=?,detail=? WHERE incident=? AND kind='retry' AND attempt=?",
                       (r.get("action"), json.dumps(r, ensure_ascii=False), incident, n + 1))
            _incident(db, incident, task["task_id"], "undelivered", "resolved" if r.get("action") == "receipt_recovered" else
                      ("recovering" if r.get("action") == "resend" else "open"))
        if r.get("action") == "refused" and "лимит" not in r.get("reason", ""):
            out.append(_blocked(incident, task["task_id"], "undelivered", f"повтор {m['request_key']} отклонён: {r.get('reason')}", r.get("next_action") or "решение координатора"))
        else:
            out.append(dict(state=r.get("action"), incident=incident))
    return out


def handle_releases(since):
    out = []
    with old.connect() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='release_log'").fetchone():
            return out
        rows = db.execute("SELECT entry,task_id,file_path,created FROM release_log WHERE status='sending' AND created>=? AND created<?",
                          (since, time.time() - RELEASE_OPEN_S)).fetchall()
    for r in rows:
        incident = f"release:{r['entry']}"
        with old.connect() as db:
            ensure(db)
            _incident(db, incident, r["task_id"], "release_open", "blocked")
        out.append(_blocked(incident, r["task_id"], "release_open", f"выдача #{r['entry']} ({Path(r['file_path']).name}) без итога {int((time.time() - r['created']) // 60)} мин — "
                            "исход отправки неизвестен, автоматический повтор дал бы дубль",
                            f"сверить delivery channel и release-resolve {r['entry']} sent|not_sent"))
    with contextlib.suppress(Exception):
        import completion
        if hasattr(completion, "supervise_view"):
            with old.connect() as db:
                items = completion.supervise_view(db)
            for it in items:
                if it.get("safe_action") == "resume" and hasattr(completion, "resume_unstarted"):
                    incident = f"completion:{it['entry']}:{it.get('item')}"
                    with old.connect() as db:
                        ensure(db)
                        fresh = _action(db, incident, it["task_id"], "completion_resume")
                    if fresh:
                        r = completion.resume_unstarted(it["entry"], actor=AUTHOR)
                        with old.connect() as db:
                            _set_outcome(db, incident, "completion_resume", r.get("outcome"), r)
                        out.append(dict(task_id=it["task_id"], state="completion_" + str(r.get("outcome")), incident=incident))
                elif it.get("safe_action") == "blocker":
                    out.append(_blocked(f"completion:{it['entry']}:{it.get('item')}", it["task_id"], "completion_open", it.get("reason", "выдача завершения без итога"),
                                        "completion status / resolve (сверить delivery channel)"))
    return out


def storms(db, since):
    """Массовые сбои: ≥STORM_N каналов упали в окне STORM_WINDOW_S. Возвращает множество run_id, попавших в шторм, и описание."""
    rows = db.execute("""SELECT c.run_id,c.heartbeat FROM conversations c JOIN dispatch x USING(run_id) JOIN tasks t ON t.task_id=x.task_id
                         WHERE c.state IN ('failed','paused') AND c.heartbeat>=? AND x.archived=0 AND t.phase NOT IN ('closed','done','cancelled')
                         AND NOT EXISTS (SELECT 1 FROM supervisor_actions a WHERE a.incident LIKE 'fail:'||c.run_id||'%')
                         AND NOT EXISTS (SELECT 1 FROM supervisor_incidents i WHERE i.incident LIKE 'fail:'||c.run_id||'%' AND i.state IN ('blocked','idle'))
                         ORDER BY c.heartbeat""", (since,)).fetchall()
    hit, desc = set(), []
    i = 0
    while i < len(rows):
        j = i
        while j + 1 < len(rows) and rows[j + 1]["heartbeat"] - rows[i]["heartbeat"] <= STORM_WINDOW_S:
            j += 1
        if j - i + 1 >= STORM_N:
            hit |= {r["run_id"] for r in rows[i:j + 1]}
            desc.append(dict(at=old.utc(rows[i]["heartbeat"]), channels=j - i + 1))
            i = j + 1
        else:
            i += 1
    return hit, desc


def settle(db, task, conv):
    """Закрыть инциденты, которые восстановились: канал снова жив; прерванный ход учтён продолжением; уточнение получено."""
    import delivery
    now = time.time()
    if conv["state"] in ("ready", "busy"):
        db.execute("UPDATE supervisor_incidents SET state='resolved',updated=? WHERE task_id=? AND kind='channel_failure' AND state IN ('open','recovering')",
                   (now, task["task_id"]))
    for r in db.execute("SELECT incident,kind FROM supervisor_incidents WHERE task_id=? AND kind IN ('interrupted_turn','undelivered') AND state!='resolved'",
                        (task["task_id"],)).fetchall():
        m = db.execute("SELECT * FROM messages WHERE message_id=?", (r["incident"].split(":", 1)[1],)).fetchone()
        if m and delivery.stage_of(m) in (("applied",) if r["kind"] == "interrupted_turn" else ("received", "applied")):
            db.execute("UPDATE supervisor_incidents SET state='resolved',updated=? WHERE incident=?", (now, r["incident"]))


def tick():
    """Один проход. Возвращает список событий (для журнала и тестов)."""
    import dispatcher as d
    import restart
    pol = policy()
    if pol["mode"] == "off":
        return []
    since = pol["activated"]
    events = []
    _BUDGET[0] = 0
    with old.connect() as db:
        ensure(db)
        storm_runs, storm_desc = storms(db, since)
        if storm_desc:
            _incident(db, f"storm:{storm_desc[0]['at']}", "*", "storm", "blocked",
                      f"массовый сбой каналов: {storm_desc} — причина вне карточек, автовосстановление не применяется",
                      "решение координатора: разобрать причину (блокировка базы, перезагрузка, харнесс) и восстановить нужные карточки")
        tasks = db.execute("""SELECT t.task_id FROM tasks t JOIN dispatch x USING(task_id) JOIN conversations c ON c.run_id=x.run_id
                              WHERE x.archived=0 AND t.phase NOT IN ('closed','done','cancelled')""").fetchall()
    for (task_id,) in tasks:
        try:
            with old.connect() as db:
                task = d.get(db, task_id)
                conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
                if task["archived"] or task["phase"] in ("closed", "done", "cancelled") or task["cancel_requested"] or restart.pending_restart(db, task_id):
                    continue
                settle(db, task, conv)
            act = pol["mode"] == "act" and not any(task_id.startswith(p) for p in pol["protected"])
            import dialogue
            ev = None
            if conv["run_id"] in storm_runs:
                ev = dict(state="storm_observe", reason="массовый сбой — только решение координатора")
            elif conv["state"] == "paused" or (conv["state"] == "failed" and conv["failure"] in dialogue.RESUMABLE_FAILURES):
                if conv["heartbeat"] >= since:
                    ev = handle_failure(task, conv, act)
            elif conv["state"] == "failed" and conv["heartbeat"] >= since:
                ev = _blocked(f"fail:{task['run_id']}:{conv['failure']}", task_id, "channel_failure",
                              f"канал упал ({conv['failure']}) — причина не из возобновимых, автовосстановление не применяется",
                              "recovery-check и решение координатора (разбор причины, новая карточка или закрытие)") if act else \
                    dict(state="observe", reason=conv["failure"])
            elif conv["state"] in ("ready", "busy"):
                ev = handle_orphan(task, conv, act, since)
                if conv["state"] == "busy" and not ev:
                    ev = handle_stall(task, conv, act)
                for u in handle_undelivered(task, conv, act, since):
                    events.append({**u, "task_id": task_id})
            if ev:
                events.append({**ev, "task_id": task_id})
        except Deferred as exc:
            events.append(dict(task_id=task_id, state="deferred", reason=f"лимит {MAX_ACTIONS_PER_TICK} восстановлений за тик ({exc})"))
        except Exception as exc:  # noqa: BLE001 — одна карточка не должна останавливать остальные
            events.append(dict(task_id=task_id, state="error", error=f"{type(exc).__name__}: {exc}"))
    events += [dict(e) for e in handle_releases(since)]
    with contextlib.suppress(Exception):
        import dialogue
        for w in dialogue.wake_queued():
            events.append({**w, "state": "lease_woken"})
    return events


# ---------------------------------------------------------------- процесс-синглтон
def _lock_path():
    return base() / ".supervisor.lock"


def running():
    p = _lock_path()
    if not p.exists():
        return False
    with p.open("a") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(f, fcntl.LOCK_UN)
    return False


def ensure_running():
    """Вызывается диспетчером при любом вызове: при включённой политике поднимает единственный процесс супервизора."""
    if os.environ.get("DISPATCH_NO_SUPERVISOR"):
        return False
    try:
        if policy()["mode"] == "off" or running():
            return False
    except Exception:  # noqa: BLE001 — запуск супервизора не должен ломать основной вызов
        return False
    log = base() / "supervisor.log"
    subprocess.Popen([sys.executable, "-B", str(Path(__file__).resolve().with_name("dispatcher.py")), "_supervisor"],
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log.open("a"), start_new_session=True, close_fds=True)
    return True


def serve():
    me = Path(__file__).resolve()
    code = me.stat().st_mtime
    with _lock_path().open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        log = base() / "supervisor.log"
        while True:
            if policy()["mode"] == "off":
                return
            if me.stat().st_mtime != code:       # обновлён код — выйти; следующий вызов dispatch поднимет новую версию
                return
            try:
                ev = [e for e in tick() if e.get("state") not in ("live", "waiting", "idle_closed", "storm_observe")]
                if ev:
                    with log.open("a") as f:
                        f.write(json.dumps(dict(at=old.utc(time.time()), events=ev), ensure_ascii=False) + "\n")
            except Exception as exc:  # noqa: BLE001
                with log.open("a") as f:
                    f.write(json.dumps(dict(at=old.utc(time.time()), error=f"{type(exc).__name__}: {exc}"), ensure_ascii=False) + "\n")
            time.sleep(TICK_S)


def status():
    with old.connect() as db:
        ensure(db)
        inc = [dict(r) for r in db.execute("SELECT * FROM supervisor_incidents WHERE state!='resolved' ORDER BY opened DESC LIMIT 50")]
        acts = [dict(r) for r in db.execute("SELECT * FROM supervisor_actions ORDER BY seq DESC LIMIT 30")]
    for r in inc:
        r["opened"], r["updated"] = old.utc(r["opened"]), old.utc(r["updated"])
    for r in acts:
        r["created"] = old.utc(r["created"])
    return dict(policy=policy(), running=running(), incidents=inc, actions=acts)
