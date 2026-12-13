"""Контракт доставки сообщений исполнителю (разбор инцидента incident-example / APK 1.2.0, 7 декабря 2026).

Корень инцидента: `clarify` возвращал `persisted: true, transport: "pending", processing: "pending"` с кодом 0. Отправители
читали это как «передано», хотя сообщение лишь лежало в локальном буфере (messages.state='pending'). Старый воркер передаёт
следующее сообщение в сессию только после конца текущего хода (dialogue.work: выбор pending идёт после channel.turn).

Этапы (поле `stage`) различимы и пишутся разными событиями:
  saved_local       messages.state='pending'               — сохранено в базе и outbox; в сессию не передавалось
  sent_unconfirmed  'sending' без acknowledged              — записано в stdin/API харнесса, квитанции сессии нет
  received          'accepted' + acknowledged=1             — сессия подтвердила получение (Claude: эхо user.uuid == message_id;
                                                              Codex: ответ на turn/start или turn/steer; квитанция из транскрипта)
  applied           'delivered' + answer                    — ход, в котором сообщение учтено, завершился ответом
  failed / redirected
`delivered` (bool) = received или applied; только это считается успехом доставки, вместе с message_id и ревизией брифа.

Ревизия брифа: sha256 по префиксу существенных сообщений (ключ не `minor-*`, не `@unsolicited:*`, не перенаправленные).
`revisions()` даёт latest / received / applied: сколько последней версии брифа сессия получила и сколько учла.
Прерывание идущего хода диспетчер НЕ выполняет: API прерывания с продолжением не проверялось; остановка карточки
(prepare_cancel/confirm_cancel) закрывает карточку без resume; для правки в занятую сессию — restart.py (restart-deliver).
"""
import hashlib
import json
import os
import time

import registry as old

STAGE_RU = dict(saved_local="сохранено локально, в сессию не передано", sent_unconfirmed="передано в канал, квитанции сессии нет",
                received="получено сессией (квитанция по message_id)", applied="учтено: ход с этим сообщением завершён ответом",
                failed="не доставлено (сбой)", redirected="перенаправлено в другую карточку",
                superseded="заменено полным брифом при рестарте (restart.py)",
                held="придержано рестартом: в сессию отдельно не уйдёт, должно войти в сводный бриф")
RETRY_LIMIT = 3
STEER_HARNESSES = ("claude", "astra")


def ensure(db):
    db.execute("""CREATE TABLE IF NOT EXISTS worker_caps(run_id TEXT PRIMARY KEY, pid INTEGER, started REAL, steer INTEGER,
                  code_sha256 TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS delivery_events(entry INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, message_id TEXT,
                  created REAL, action TEXT, detail TEXT, author TEXT)""")


def stamp_worker(db, run_id, steer):
    """Вызывается воркером новой версии при старте. Отсутствие строки = воркер старого кода (без доставки внутри хода)."""
    ensure(db)
    code = hashlib.sha256(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "dialogue.py"), "rb").read()).hexdigest()
    db.execute("INSERT OR REPLACE INTO worker_caps VALUES (?,?,?,?,?)", (run_id, os.getpid(), time.time(), int(steer), code))


def worker(db, run_id):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_caps'").fetchone():
        return dict(known=False, steer=False, alive=None)
    r = db.execute("SELECT * FROM worker_caps WHERE run_id=?", (run_id,)).fetchone()
    if not r:
        return dict(known=False, steer=False, alive=None)
    try:
        os.kill(r["pid"], 0)
        alive = True
    except ProcessLookupError:
        alive = False
    except PermissionError:
        alive = True
    return dict(known=True, steer=bool(r["steer"]), alive=alive, pid=r["pid"], started=old.utc(r["started"]))


def substantive(key):
    return not (key.startswith("minor-") or key.startswith("@unsolicited:"))


def stage_of(m):
    state, detail = m["state"], m["detail"] or ""
    if state == "pending":
        return "saved_local"
    if state == "sending":
        return "received" if m["acknowledged"] else "sent_unconfirmed"
    if state == "accepted":
        return "received" if m["acknowledged"] else "sent_unconfirmed"
    if state == "delivered":
        return "applied" if m["answer"] is not None else "received"
    if detail.startswith("redirected:"):
        return "redirected"
    if detail.startswith("superseded_by:"):
        return "superseded"
    if detail.startswith("held_for_restart:"):
        return "held"
    if m["acknowledged"] and m["answer"] is None and detail in RESULT_UNKNOWN and resumed_by(m):
        return "applied"
    return "failed"


RESULT_UNKNOWN = ("delivery_or_result_unknown", "turn_timeout_result_unknown")


def resumed_by(m):
    """Сообщение с квитанцией сессии (acknowledged=1), чей ход оборвался, учтено через штатное продолжение resume-work
    (руководство оператора), если в work_resume_attempts записан обрыв этого хода и ход продолжения
    завершён ответом. Только чтение существующих записей; строки messages не меняются (история и детали обрыва сохраняются).
    Покрываются сообщения того же запуска с seq не больше прерванного и раньше сообщения продолжения
    (основное сообщение хода и правки, вошедшие в него). Возвращает ключ продолжения или None."""
    try:
        with old.connect() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='work_resume_attempts'").fetchone():
                return None
            for a in db.execute("SELECT interrupted,request_key,message_id FROM work_resume_attempts WHERE run_id=? ORDER BY created",
                                (m["run_id"],)).fetchall():
                intr = a["interrupted"].removeprefix("restart:")
                i = db.execute("SELECT seq FROM messages WHERE message_id=? AND run_id=?", (intr, m["run_id"])).fetchone()
                r = db.execute("SELECT seq,state,answer FROM messages WHERE message_id=? AND run_id=?", (a["message_id"], m["run_id"])).fetchone()
                if i and r and r["state"] == "delivered" and r["answer"] is not None and m["seq"] <= i["seq"] < r["seq"]:
                    return a["request_key"]
    except Exception:  # noqa: BLE001 — нет данных для вывода: остаётся failed (консервативно)
        return None
    return None


def _receipt(harness, m, stage):
    if stage not in ("received", "applied"):
        return None
    detail = m["detail"] or ""
    if "transcript" in detail:
        by = "native_transcript"
    elif m["acknowledged"]:
        by = {"claude": "claude:user.uuid==message_id", "astra": "codex:turn/start|turn/steer response"}.get(harness, f"{harness}:ack")
    else:
        by = f"{harness}:turn_reply_without_id_echo"
    return dict(by=by, by_id=bool(m["acknowledged"]), message_id=m["message_id"], session=m["session"])


def _rows(db, run_id):
    return db.execute("SELECT seq,run_id,message_id,request_key,digest,state,acknowledged,detail,answer,session,created FROM messages WHERE run_id=? ORDER BY seq",
                      (run_id,)).fetchall()


def brief_rows(rows):
    return [m for m in rows if substantive(m["request_key"]) and not (m["detail"] or "").startswith(("redirected:", "superseded_by:"))]


def _hash(rows):
    return hashlib.sha256("\n".join(f"{m['request_key']}:{m['digest']}" for m in rows).encode()).hexdigest()


def revisions(db, run_id):
    """latest — вся версия брифа; received/applied — наибольший префикс, который сессия получила / учла."""
    rows = brief_rows(_rows(db, run_id))
    out = dict(latest=dict(seq=rows[-1]["seq"] if rows else 0, hash=_hash(rows), keys=len(rows)))
    for level, ok in (("received", ("received", "applied")), ("applied", ("applied",))):
        n = 0
        while n < len(rows) and stage_of(rows[n]) in ok:
            n += 1
        out[level] = dict(seq=rows[n - 1]["seq"] if n else 0, hash=_hash(rows[:n]), keys=n, complete=n == len(rows),
                          missing=[r["request_key"] for r in rows[n:]][:20])
    return out


def revision_of(db, run_id, seq):
    rows = [m for m in brief_rows(_rows(db, run_id)) if m["seq"] <= seq]
    return dict(seq=rows[-1]["seq"] if rows else 0, hash=_hash(rows))


def blocker(db, task, conv, m, now=None):
    """Причина недоставки и следующее действие. Не обещает прерывание хода: его диспетчер не умеет."""
    now = now or time.time()
    stage = stage_of(m)
    if stage in ("received", "applied", "redirected", "superseded"):
        return None
    key, harness = m["request_key"], task["harness"]
    retry = f"./dispatch retry {task['task_id']} {key}"
    redirect = f"./dispatch redirect {task['task_id']} {key} <другая карточка>"
    if stage == "held":
        rk = (m["detail"] or "").split(":")[1]
        return dict(reason=f"придержано рестартом {rk} (ожидание границы хода или замена сводным брифом)",
                    next_action=f"включить текст в сводный бриф: ./dispatch restart-status {task['task_id']}; ./dispatch restart-deliver (тот же ключ {rk} "
                                "продолжит шаг; если сообщение пришло после начала — abandon и новый ключ с полным брифом)",
                    retry=None, redirect=None, restart=rk)
    if stage == "failed":
        return dict(reason=f"сбой доставки: {m['detail']}", next_action=f"recovery-check; если канал жив — {retry}", retry=retry, redirect=None)
    if not conv:
        return dict(reason="у карточки нет рабочей сессии", next_action="запустить карточку (start-work)", retry=None, redirect=redirect)
    if conv["state"] in ("failed", "closed", "paused"):
        return dict(reason=f"канал {conv['state']} ({conv['failure']})", next_action="recovery-check → resume-work", retry=None, redirect=redirect)
    current = db.execute("""SELECT request_key,created FROM messages WHERE run_id=? AND state IN ('sending','accepted') AND answer IS NULL
                            AND COALESCE(detail,'') NOT LIKE 'steered_into:%' AND message_id<>? ORDER BY seq LIMIT 1""",
                         (m["run_id"], m["message_id"])).fetchone()
    w = worker(db, task["run_id"])
    if stage == "sent_unconfirmed":
        return dict(reason="передано в канал, квитанции сессии нет" + (" (воркер жив, ждём границы инструмента)" if w.get("alive") else ""),
                    next_action=f"ждать квитанции; если воркер умер — {retry} (сверит транскрипт, без дубля)", retry=retry, redirect=None)
    if current:
        since = old.utc(current["created"])
        if harness in STEER_HARNESSES and w["known"] and w["steer"] and w["alive"]:
            why = f"сессия занята ходом {current['request_key']} с {since}; воркер доставит в ход на ближайшей границе инструмента"
            nxt = "ждать квитанции (обычно секунды–минуты); если важно немедленно и ход длинный — redirect в отдельную карточку"
        else:
            kind = ("воркер без отметки возможностей (запущен до её внедрения) — доставка внутри хода не гарантирована" if not w["known"]
                    else "воркер не жив" if not w["alive"] else f"харнесс {harness} не принимает сообщения внутри хода")
            why = f"сессия занята ходом {current['request_key']} с {since}; {kind} — сообщение попадёт в сессию только после конца хода"
            nxt = ("ждать конца хода, либо сводный бриф без прерывания хода: ./dispatch restart-deliver с boundary:true (очередь придерживается, "
                   "рестарт после конца хода), либо управляемый рестарт сразу: ./dispatch restart-deliver (resume той же сессии; "
                   "незавершённые действия проверяются, принудительно — только явно разрешённые PID); либо redirect в отдельную карточку. "
                   "prepare_cancel/confirm_cancel для этого НЕ годится: после отмены resume-work невозможен")
        return dict(reason=why, next_action=nxt, retry=None, redirect=redirect, busy_with=current["request_key"], busy_since=since,
                    worker=w)
    return dict(reason="в очереди воркера", next_action=f"ждать до 2 мин; дольше — recovery-check", retry=None, redirect=redirect, worker=w)


def enrich(db, view, harness=None):
    """Дополняет message_view полями нового контракта (старые поля сохранены для совместимости)."""
    m = db.execute("SELECT * FROM messages WHERE message_id=?", (view["message_id"],)).fetchone()
    task = db.execute("SELECT t.task_id,t.harness,x.run_id FROM dispatch x JOIN tasks t ON t.task_id=x.task_id WHERE x.run_id=?",
                      (m["run_id"],)).fetchone()
    harness = harness or (task["harness"] if task else "?")
    stage = stage_of(m)
    out = dict(stage=stage, stage_ru=STAGE_RU[stage], delivered=stage in ("received", "applied"), applied=stage == "applied",
               receipt=_receipt(harness, m, stage), brief_revision=revision_of(db, m["run_id"], m["seq"]))
    if stage == "applied" and m["state"] == "failed":
        out["applied_via"] = dict(resume=resumed_by(m), interrupted=m["detail"],
                                  note="ход с этим сообщением оборвался после квитанции; продолжен resume-work и завершён ответом")
    if task is not None and stage not in ("received", "applied"):
        conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (m["run_id"],)).fetchone()
        out["blocker"] = blocker(db, task, conv, m)
    return out


def _log(db, run_id, mid, action, detail, author):
    ensure(db)
    db.execute("INSERT INTO delivery_events(run_id,message_id,created,action,detail,author) VALUES (?,?,?,?,?,?)",
               (run_id, mid, time.time(), action, json.dumps(detail, ensure_ascii=False), author))


def status(task_id, key=None):
    import dispatcher as d
    with old.connect() as db:
        task = d.get(db, task_id)
        conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
        rows = _rows(db, task["run_id"])
        msgs = []
        for m in rows:
            if key and m["request_key"] != key:
                continue
            full = db.execute("SELECT * FROM messages WHERE message_id=?", (m["message_id"],)).fetchone()
            st = stage_of(full)
            msgs.append(dict(key=m["request_key"], message_id=m["message_id"], stage=st, since=old.utc(m["created"]),
                             receipt=_receipt(task["harness"], full, st), blocker=blocker(db, task, conv, full)))
        return dict(task_id=task_id, conversation=conv["state"] if conv else None, worker=worker(db, task["run_id"]),
                    revisions=revisions(db, task["run_id"]), messages=msgs)


def retry(task_id, key, author):
    """Контролируемый повтор без дублей. Сначала ищем сообщение в транскрипте сессии (по message_id/тексту):
    нашли — восстанавливаем квитанцию без повторной отправки; не нашли и канал жив — возвращаем в очередь (лимит 3)."""
    import dialogue
    import dispatcher as d
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task = d.get(db, task_id)
        m = db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?", (task["run_id"], key)).fetchone()
        if m is None:
            raise ValueError("retry: нет сообщения с таким ключом в текущем запуске карточки")
        st = stage_of(m)
        conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
        if st in ("received", "applied"):
            return dict(action="none", stage=st, reason="уже получено сессией — повтор дал бы дубль")
        if st in ("saved_local", "redirected", "held"):
            return dict(action="none", stage=st, reason="сообщение ещё в очереди или перенаправлено — повторять нечего",
                        blocker=blocker(db, task, conv, m))
        w = worker(db, task["run_id"])
        if st == "sent_unconfirmed" and conv and conv["state"] == "busy" and w.get("alive") is not False:
            return dict(action="refused", stage=st, reason="сообщение в полёте у живого воркера; повтор запрещён (гонка/дубль)",
                        next_action="ждать квитанции или конца хода; после сбоя воркера — повторить retry")
        attempts = db.execute("SELECT COUNT(*) FROM delivery_events WHERE message_id=? AND action='resend'", (m["message_id"],)).fetchone()[0] \
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='delivery_events'").fetchone() else 0
        text = (d.path_for(task_id) / "outbox" / m["message_id"]).read_bytes().decode()
        found = dialogue.transcript_result(task["harness"], m["session"] or (conv["session"] if conv else None), m["message_id"], text) \
            if (m["session"] or conv) else dict(state="unsupported")
        if found["state"] == "completed":
            db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer=?,detail='receipt_recovered_from_transcript' WHERE message_id=?",
                       (found["answer"], m["message_id"]))
            _log(db, task["run_id"], m["message_id"], "receipt_recovered", dict(found="completed", source=found.get("source")), author)
            return dict(action="receipt_recovered", stage="applied", resent=False, source=found.get("source"))
        if found["state"] == "incomplete":
            db.execute("UPDATE messages SET state='accepted',acknowledged=1,detail='receipt_recovered_from_transcript' WHERE message_id=?",
                       (m["message_id"],))
            _log(db, task["run_id"], m["message_id"], "receipt_recovered", dict(found="incomplete", source=found.get("source")), author)
            return dict(action="receipt_recovered", stage="received", resent=False,
                        next_action="ход в сессии прерван до ответа — recovery-check → resume-work")
        if found["state"] != "absent":
            return dict(action="refused", stage=st, reason=f"получение не проверяемо по транскрипту ({task['harness']}) — повтор мог бы дать дубль",
                        next_action="решение координатора: redirect в другую карточку или resume-work по recovery-check")
        if not conv or conv["state"] not in ("ready", "busy"):
            return dict(action="refused", stage=st, reason=f"канал {conv['state'] if conv else 'нет'} — повторять некуда",
                        next_action="recovery-check → resume-work")
        if attempts >= RETRY_LIMIT:
            return dict(action="refused", stage=st, reason=f"исчерпан лимит повторов ({RETRY_LIMIT})", next_action="redirect или разбор канала")
        db.execute("UPDATE messages SET state='pending',acknowledged=0,detail=? WHERE message_id=? AND state IN ('sending','accepted','failed')",
                   (f"retry:{attempts + 1}", m["message_id"]))
        _log(db, task["run_id"], m["message_id"], "resend", dict(attempt=attempts + 1, transcript="absent"), author)
        return dict(action="resend", stage="saved_local", attempt=attempts + 1, resent=True, same_message_id=m["message_id"])


def redirect(task_id, key, to_task, author):
    """Безопасное перенаправление ещё не переданного сообщения в другую карточку: в одной транзакции исходное сообщение
    снимается из очереди (только из 'pending', иначе отказ — оно уже могло попасть в сессию) и сохраняется в целевой."""
    import dialogue
    import dispatcher as d
    if to_task == task_id:
        raise ValueError("redirect: целевая карточка совпадает с исходной")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        src = d.get(db, task_id)
        m = db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?", (src["run_id"], key)).fetchone()
        if m is None:
            raise ValueError("redirect: нет сообщения с таким ключом")
        target = d.get(db, to_task)
        conv = dialogue.reconcile(db, target)
        if not conv or conv["state"] not in dialogue.ACTIVE or target["archived"] or target["phase"] in d.END:
            raise ValueError("redirect: у целевой карточки нет живой сессии — сначала create(start=work)")
        if not db.execute("UPDATE messages SET state='failed',detail=? WHERE message_id=? AND state='pending'",
                          (f"redirected:{to_task}", m["message_id"])).rowcount:
            return dict(action="refused", stage=stage_of(m), reason="сообщение уже передано в сессию исходной карточки — перенаправление дало бы дубль")
        text = (d.path_for(task_id) / "outbox" / m["message_id"]).read_bytes().decode()
        view = dialogue.persist(db, target, f"{key}@from-{task_id[:8]}", text, conv["session"])
        _log(db, src["run_id"], m["message_id"], "redirect", dict(to_task=to_task, new_message_id=view["message_id"]), author)
        return dict(action="redirected", from_message_id=m["message_id"], to_task=to_task, message=view)


def wait_receipt(task_id, message_id, seconds):
    deadline = time.monotonic() + seconds
    while True:
        with old.connect() as db:
            m = db.execute("SELECT * FROM messages WHERE message_id=?", (message_id,)).fetchone()
            if stage_of(m) in ("received", "applied") or time.monotonic() >= deadline:
                import dialogue
                return dialogue.message_view(db, message_id)
        time.sleep(0.5)


# Стабильный публичный интерфейс для completion.py (владелец completion-example, согласовано через dispatch 2026-12-08):
# менять сигнатуры/смысл только с уведомлением владельца completion.py. Внутренние имена остаются для совместимости.
rows = _rows              # rows(db, run_id) -> все сообщения запуска по seq
revision_hash = _hash     # revision_hash(rows) -> sha256 версии брифа по строкам brief_rows
