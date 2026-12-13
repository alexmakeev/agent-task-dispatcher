"""Жизненный цикл карточки поверх фаз диспетчера (поручение оператора 2026-12-07).

Стадии (stage):
  initiated              — карточка создана; запуск ещё не подтверждён рабочей сессией;
  brief_clarification    — сессия подтвердила запуск и ждёт полного брифа от координатора;
  executing              — исполнение; правки в ходе видны с состоянием доставки каждой;
  needs_triage           — «ответ получен»: НЕ финал, координатор обязан разобрать ответ
                           (дальше исполнение / ожидание уточнения / ошибка / результат на вычитке);
  waiting_clarification  — явное ожидание: кому вопрос и данные для решения обязательны;
  error                  — сбой: причина, последний шаг, журнал и порядок восстановления;
  result_review          — результат на вычитке (с отчётом);
  closed_pending_archive — карточка закрыта вручную, но не архивирована;
  archived               — архив; только после отчёта и явного «архивируем» оператора,
                           либо как заменённая попытка/дубль с основной карточкой, либо по ревизии.

Стадия выводится из фактов (фаза, канал, сообщения) и из явных записей координатора
(lifecycle_notes, только добавление — история не стирается). Запись координатора действует,
пока после неё не появилось новых фактов (нового ответа, сбоя, запуска).
"""
import json
import time

import registry as old

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS lifecycle_notes(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, created REAL NOT NULL,
 stage TEXT NOT NULL, owner TEXT NOT NULL, next_step TEXT NOT NULL, question_to TEXT,
 decision_data TEXT, report TEXT, reason TEXT, author TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS lifecycle_notes_by_task ON lifecycle_notes(task_id,entry)",
    """CREATE TABLE IF NOT EXISTS lifecycle_archive(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, created REAL NOT NULL,
 reason TEXT NOT NULL, main_task TEXT, evidence TEXT NOT NULL, confirmation TEXT,
 author TEXT NOT NULL, generation INTEGER NOT NULL, action TEXT NOT NULL DEFAULT 'archive')""",
)

NOTE_STAGES = ("brief_clarification", "executing", "waiting_clarification", "error", "result_review")
ARCHIVE_REASONS = ("confirmed", "replaced", "duplicate", "closed", "audit")
ACTIVE_CONV = ("starting", "busy")
INFLIGHT = ("pending", "sending", "accepted")
END = {"closed", "done", "cancelled"}
STAGE_RU = {
    "initiated": "инициирована",
    "brief_clarification": "уточнение брифа",
    "executing": "исполнение",
    "needs_triage": "ответ получен — требует разбора координатором (не финал)",
    "waiting_clarification": "ждёт уточнения",
    "error": "ошибка",
    "result_review": "результат на вычитке",
    "closed_pending_archive": "закрыта, не архивирована",
    "archived": "архив",
}
DELIVERY_RU = {
    "pending": "в очереди, ещё не отправлено",
    "sending": "отправляется харнессу",
    "accepted": "принято сессией, ответа ещё нет",
    "delivered": "доставлено, ответ получен",
    "failed": "не доставлено или исход неизвестен",
}
# Пороги подсветки устаревших статусов, секунды.
STALE = {
    "initiated": 60,               # готовый бриф запускает сессию сразу; буфер не оправдывает карточку без старта
    "brief_clarification": 3600,   # полный бриф не передан за час
    "needs_triage": 1800,          # ответ не разобран координатором за 30 мин
    "error": 1800,                 # сбой не разобран за 30 мин
    "waiting_clarification": 86400,
    "result_review": 3 * 86400,
    "closed_pending_archive": 86400,
    "executing_heartbeat": 120,    # занятый канал без пульса
    "undelivered": 120,            # уточнение не доставлено в сессию дольше 2 мин — блокер
}
USER_STATE = {"running": "выполняется", "blocked": "заблокирована", "done": "сделана", "broken": "сломалась"}
FULL_BRIEF_MARKERS = ("дождись полного брифа", "дождись брифа", "полный бриф придёт", "полный бриф будет",
                      "бриф придёт следующим", "дождись его", "дождись завершения передачи")


def ensure(db):
    for statement in SCHEMA:
        db.execute(statement)


def _text(value, name, size=4096, required=True):
    if value is None and not required:
        return None
    if not isinstance(value, str) or not value.strip() or len(value.encode()) > size or "\0" in value:
        raise ValueError(f"lifecycle: поле {name} обязательно (непустой текст до {size} байт)")
    return value.strip()


def _row(db, task_id):
    cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
    proj_col = ",d.project_id" if "project_id" in cols else ",NULL AS project_id"
    wm_col = ",d.write_mode,d.owned_paths,d.shared_locks" if "write_mode" in cols else ",NULL AS write_mode,NULL AS owned_paths,NULL AS shared_locks"
    dep_col = ",d.depth,d.parent_task_id" if "depth" in cols else ",0 AS depth,NULL AS parent_task_id"
    row = db.execute(f"""SELECT t.*,d.run_id,d.archived,d.generation,d.brief,d.revision,d.waiting_reason{proj_col}{wm_col}{dep_col}
                         FROM tasks t JOIN dispatch d USING(task_id) WHERE t.task_id=?""", (task_id,)).fetchone()
    if row is None:
        raise ValueError("unknown task")
    return row


def _has(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def _materials(task_id):
    import dispatcher as d
    return str(d.path_for(task_id))


def _recovery(row, conv, work):
    failure = (conv["failure"] if conv else None) or row["summary"]
    tid = row["task_id"]
    if failure == "unexpected_terminal":
        return ("Самопроизвольный ход исполнителя в простое (обычно уведомление фоновой задачи). Итоговый отчёт мог остаться "
                f"только в нативном журнале сессии: `./dispatch recovery-check {tid}`, затем прочитать журнал сессии; "
                f"продолжение той же сессии — `./dispatch resume-work {tid} ТЕКСТ --key <ключ>:resume`. "
                "С 2026-12-07 такой ход сохраняется в карточку и канал не роняет.")
    if work:
        return (f"`./dispatch recovery-check {tid}` → забрать результат из нативного журнала, если он есть → одна попытка "
                f"`resume-work {tid} ТЕКСТ --key <ключ>:resume` → только если resume невозможен, `recover-work --checkpoint` "
                "(раздел «Восстановление после обрыва» ALENA.md).")
    return ("Текстовый профиль: сессия не сохраняется, продолжить её нельзя. Если задача ещё нужна — новая рабочая карточка "
            "с чекпойнтом (бриф, последний ответ, ссылка на эту карточку); эту архивировать как заменённую попытку.")


def derive(db, task_id, now=None):
    """Вычисленная стадия карточки. Только чтение."""
    now = time.time() if now is None else now
    ensure(db)
    row = _row(db, task_id)
    conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (row["run_id"],)).fetchone() if _has(db, "conversations") else None
    msgs = db.execute("SELECT * FROM messages WHERE run_id=? ORDER BY seq", (row["run_id"],)).fetchall() if _has(db, "messages") else []
    note = db.execute("SELECT * FROM lifecycle_notes WHERE task_id=? ORDER BY entry DESC LIMIT 1", (task_id,)).fetchone()
    arch = db.execute("SELECT * FROM lifecycle_archive WHERE task_id=? ORDER BY entry DESC LIMIT 1", (task_id,)).fetchone()
    work = bool(_has(db, "claude_work_profiles") and db.execute("SELECT 1 FROM claude_work_profiles WHERE run_id=?", (row["run_id"],)).fetchone())

    initial = next((m for m in msgs if m["request_key"] == "@initial"), None)
    later = [m for m in msgs if m["request_key"] != "@initial"]
    # Квитанция сессии: Claude — echo uuid, Astra — ответ turn/start; у Neon квитанции до результата нет по протоколу,
    # подтверждением запуска служит conversation_id из события init, привязанный к живому каналу.
    confirmed = bool(conv and conv["session"] and (any(m["state"] in ("accepted", "delivered") for m in msgs)
                     or (row["harness"] == "neon" and conv["state"] in ACTIVE_CONV)))
    inflight = [m for m in msgs if m["state"] in INFLIGHT]
    answers = [m for m in msgs if m["answer"] is not None]
    last_fact = max([row["created"]] + [m["created"] for m in msgs] + [row["verified_at"] or 0])
    brief = (row["brief"] or "").lower()
    awaits_brief = any(k in brief for k in FULL_BRIEF_MARKERS)

    out = dict(task_id=task_id, project_id=row["project_id"], phase=row["phase"], archived=bool(row["archived"]), launch_confirmed=confirmed,
               work_profile=work, write_mode=row["write_mode"],
               owned_paths=json.loads(row["owned_paths"]) if row["owned_paths"] else None,
               shared_locks=json.loads(row["shared_locks"]) if row["shared_locks"] else None,
               depth=int(row["depth"]) if row["depth"] is not None else 0,
               parent_task_id=row["parent_task_id"],
               owner=None, next_step=None, question_to=None, decision_data=None, report=None,
               flags=[], materials_dir=_materials(task_id))
    lease_row = None
    violation = None
    if _has(db, "folder_leases"):
        lease_row = db.execute(
            "SELECT * FROM folder_leases WHERE task_id=? AND state IN ('active','queued') ORDER BY created DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        viol_row = db.execute(
            "SELECT scope_violation FROM folder_leases WHERE run_id=? AND scope_violation IS NOT NULL ORDER BY created DESC LIMIT 1",
            (row["run_id"],),
        ).fetchone()
        if viol_row and viol_row["scope_violation"]:
            try:
                violation = json.loads(viol_row["scope_violation"])
            except ValueError:
                violation = {"raw": viol_row["scope_violation"]}
    if lease_row:
        out["lease"] = dict(
            lease_id=lease_row["lease_id"],
            folder=lease_row["folder"],
            write_mode=lease_row["write_mode"],
            owned_paths=json.loads(lease_row["owned_paths"] or "[]"),
            shared_locks=json.loads(lease_row["shared_locks"] or "[]"),
            state=lease_row["state"],
        )
    if violation:
        out["scope_violation"] = violation
        vfiles = ", ".join((violation.get("files") or [])[:5])
        out["flags"].append(f"scope_violation: изменены файлы вне owned_paths ({vfiles})" if vfiles else "scope_violation: нарушение owned_paths")
    out["corrections"] = [dict(key=m["request_key"], state=m["state"], delivery=DELIVERY_RU.get(m["state"], m["state"]),
                               acknowledged=bool(m["acknowledged"]), detail=m["detail"], at=old.utc(m["created"]))
                          for m in later[-10:]]
    out["corrections_total"] = len(later)

    note_valid = bool(note and note["created"] >= last_fact)
    if row["archived"]:
        stage = "archived"
        if arch:
            out.update(owner=None, next_step=None, archive=dict(reason=arch["reason"], main_task=arch["main_task"],
                       evidence=arch["evidence"], confirmation=arch["confirmation"], by=arch["author"], at=old.utc(arch["created"])))
        else:
            out["flags"].append("архивирована без записи причины (до 2026-12-07)")
    elif row["phase"] in END:
        stage = "closed_pending_archive"
        out.update(owner="координатор", next_step="архивировать с причиной (closed) и ссылкой на результат")
    elif conv and conv["state"] in ACTIVE_CONV or row["phase"] == "running" or inflight:
        stage = "executing" if confirmed or later else "initiated"
        if stage == "executing":
            out.update(owner=f"исполнитель {row['harness']}", next_step="дождаться ответа; правки — clarify в ту же сессию")
        else:
            out.update(owner="координатор", next_step="подтвердить запуск по событию рабочей сессии")
        if conv and conv["state"] == "busy" and now - (conv["heartbeat"] or 0) > STALE["executing_heartbeat"]:
            out["flags"].append(f"нет пульса воркера {int(now - conv['heartbeat'])} с — проверить recovery-check")
    elif row["phase"] == "error" or (conv and conv["state"] == "failed"):
        stage = "error"
        last = msgs[-1] if msgs else None
        out["error"] = dict(
            failure=(conv["failure"] if conv else None) or row["summary"],
            last_step=dict(key=last["request_key"], state=last["state"], detail=last["detail"], at=old.utc(last["created"])) if last else None,
            last_answer_at=old.utc(answers[-1]["created"]) if answers else None,
            log=dict(status=f"{out['materials_dir']}/status.json", history=f"{out['materials_dir']}/history/",
                     harness=f"{out['materials_dir']}/harness.json", native_session=conv["session"] if conv else None),
            recovery=_recovery(row, conv, work))
        out.update(owner="координатор", next_step="разобрать сбой: восстановить, заменить или архивировать с основанием")
    elif row["phase"] == "queued" and (row["waiting_reason"] or "").startswith("folder_lock:"):
        stage = "initiated"
        blocker = row["waiting_reason"].split(":", 1)[1]
        op_txt = ", ".join((out.get("lease") or {}).get("owned_paths") or out.get("owned_paths") or ["."])
        out.update(owner="диспетчер (очередь)", next_step=f"ждёт освобождения папки от {blocker} (пути: {op_txt})")
        out["flags"].append(f"folder_lock:{blocker} (ждёт пути: {op_txt})")
    elif row["phase"] == "queued" and not conv:
        stage = "initiated"
        out.update(owner="координатор", next_step="запустить (start-dialogue/start-work) и подтвердить запуск сессией")
        if row["adapter"] not in ("dispatcher", "dialogue"):
            out["flags"].append(f"унаследованная карточка ({row['adapter']}) без канала диспетчера")
    elif row["phase"] == "waiting_for_user" and row["waiting_reason"] == "dirty_scope":
        stage = "waiting_clarification"
        out.update(owner="координатор", question_to="оператор",
                   decision_data="в owned_paths есть незакоммиченные правки (dirty_scope)",
                   next_step="подтвердить запуск с allow_dirty=true или закоммитить/очистить правки")
        out["flags"].append("dirty_scope: незакоммиченные правки в owned_paths (требуется allow_dirty=true)")
    elif row["phase"] == "waiting_for_user" and row["waiting_reason"] == "work_turn_timeout":
        stage = "error"
        out["error"] = dict(failure="work_turn_timeout", last_step=None, log=dict(status=f"{out['materials_dir']}/status.json"),
                            recovery=_recovery(row, conv, True))
        out.update(owner="координатор", next_step="решить: resume-work или остановка")
    elif row["phase"] == "waiting_for_user" and conv and initial and not later and awaits_brief:
        stage = "brief_clarification"
        out.update(owner="координатор", next_step="передать полный бриф (clarify) — исполнитель ждёт")
    elif row["phase"] == "waiting_for_user":
        stage = "needs_triage"
        out.update(owner="координатор", next_step="разобрать ответ: исполнение / уточнение (кому) / ошибка / результат на вычитке")
        if not conv:
            out["flags"].append(f"унаследованная карточка ({row['adapter']}) без канала диспетчера")
    else:
        stage = "initiated"
        out.update(owner="координатор", next_step="запустить и подтвердить запуск сессией")

    since = last_fact
    if note_valid and stage not in ("archived", "executing", "closed_pending_archive"):
        stage = note["stage"]
        out.update(owner=note["owner"], next_step=note["next_step"], question_to=note["question_to"],
                   decision_data=note["decision_data"], report=note["report"], note_reason=note["reason"],
                   note_by=note["author"], note_at=old.utc(note["created"]))
        since = note["created"]
    elif note and stage not in ("archived",):
        out["previous_note"] = dict(stage=note["stage"], owner=note["owner"], next_step=note["next_step"],
                                    at=old.utc(note["created"]), superseded_by_newer_facts=True)

    out["stage"] = stage
    out["stage_ru"] = STAGE_RU[stage]
    _user_state(out, row, conv, msgs, now)
    out["since"] = old.utc(since)
    age = now - since
    out["age_seconds"] = int(age)
    limit = STALE.get(stage)
    # C-08: не перетирать stale, выставленный в _user_state за недоставку
    out["stale"] = bool(out.get("stale")) or bool(limit and age > limit) or any(f.startswith("нет пульса") for f in out["flags"])
    if limit and age > limit:
        out["flags"].append(f"устарело: «{STAGE_RU[stage]}» {int(age // 3600)} ч {int(age % 3600 // 60)} мин")
    if stage not in ("archived",) and (not out["owner"] or not out["next_step"]):
        out["flags"].append("нет владельца или следующего шага")
    if stage == "waiting_clarification" and (not out["question_to"] or not out["decision_data"]):
        out["flags"].append("ожидание без адресата вопроса или данных для решения")
    out["completion"] = _completion(db, task_id)
    c = out["completion"]
    if c and c.get("delivery_status") == "uncertain":
        out["flags"].append(f"завершение #{c['entry']}: квитанция доставки неясна — сверить delivery channel и completion resolve, не повторять")
    elif c and c.get("delivery_status") == "failed":
        out["flags"].append(f"завершение #{c['entry']}: доставка не удалась (подтверждено, что не ушло) — completion deliver повторно")
    try:   # автодоведение (supervisor.py): открытые инциденты видны на доске; блокер — с причиной и следующим шагом
        import supervisor
        out["supervisor"] = supervisor.open_incidents(db, task_id)
        ru = {"open": "обнаружено", "stalled": "нет прогресса", "recovering": "восстанавливается", "blocked": "БЛОКЕР"}
        for i in out["supervisor"]:
            out["flags"].append(f"автодоведение: {ru.get(i['state'], i['state'])} — {i['reason'] or i['kind']}"
                                + (f"; дальше: {i['next_action']}" if i["state"] == "blocked" and i["next_action"] else ""))
    except Exception:  # noqa: BLE001 — доска не должна падать из-за слоя автодоведения
        out["supervisor"] = []
    try:   # консультации глубины 1 (consult.py): счётчик и список видны на доске
        import consult as consult_mod
        csum = consult_mod.summarize_for_task(db, task_id)
        out["consultations_count"] = csum["count"]
        out["consultations"] = csum["items"]
    except Exception:  # noqa: BLE001
        out["consultations_count"] = 0
        out["consultations"] = []
    return out


def _completion(db, task_id):
    """Статус завершения карточки по контракту completion-example (completion.card_status): последняя невытесненная запись.
    Только чтение; без таблиц completion — None; сбой слоя завершения не ломает доску."""
    if not _has(db, "completion_result"):
        return None
    try:
        import completion
        rs = [r for r in completion.card_status(task_id)["results"] if r["result_status"] != "superseded"]
    except Exception as exc:  # noqa: BLE001
        return dict(error=f"{type(exc).__name__}: {exc}"[:300])
    if not rs:
        return None
    r = rs[-1]
    return dict(entry=r["entry"], result_status=r["result_status"], acceptance=r["acceptance"], delivery_status=r["delivery_status"],
                summary=(r["summary"] or "")[:300], warnings=len(r.get("warnings") or []),
                message_ids=[i["message_id"] for i in r.get("items") or [] if i.get("message_id")])


def _undelivered(row, conv, msgs, now):
    current = next((m for m in msgs if m["state"] in ("sending", "accepted") and not (m["detail"] or "").startswith("steered_into:")), None)
    items = []
    for m in msgs:
        detail = m["detail"] or ""
        if m["state"] == "pending":
            if not conv:
                why, step = "карточка не запущена — сессии нет", "запустить карточку (start-work/start-dialogue)"
            elif detail.startswith("queued_behind_turn:"):
                why = (f"харнесс {row['harness']} не принимает сообщения внутри хода; сессия занята ходом "
                       f"{current['request_key'] if current else detail.split(':', 1)[1]}")
                step = "дождаться конца хода, либо отдельная карточка create(start=work) в другой папке для параллельного продолжения"
            elif current:
                why = f"сессия занята ходом {current['request_key']} с {old.utc(current['created'])}"
                step = "доставка внутри хода на ближайшей границе инструмента (воркер новой версии); старый воркер — только после хода"
            elif conv["state"] in ("failed", "closed", "paused"):
                why, step = f"канал {conv['state']} ({conv['failure']})", "recovery-check → resume-work"
            else:
                why, step = "ждёт воркера", "проверить recovery-check, если дольше 2 мин"
        elif m["state"] == "sending" and detail.startswith("steered_into:"):
            why, step = "отправлено в идущий ход, ждёт квитанции сессии (граница инструмента)", "ждать квитанции"
        elif (m["state"] == "sending" and not m["acknowledged"]
              and not (row["harness"] == "neon" and current is not None and m["message_id"] == current["message_id"])):  # у Neon эха ID нет вовсе
            why, step = "передано в канал, квитанции сессии нет", "ждать квитанции; после сбоя воркера — ./dispatch retry (сверка транскрипта без дубля)"
        elif (m["state"] == "failed" and m["answer"] is None and not m["acknowledged"]
              and not detail.startswith(("superseded_by:", "redirected:", "held_for_restart:"))):
            # C-08: недоставленное при паузе/обрыве (not_delivered_pause, worker_lost, channel_eof…) остаётся видимым
            why = f"не доставлено: {detail or 'сбой канала'}"
            step = "сводный бриф: ./dispatch restart-deliver (или resume-work при паузе); устаревшее — не пересылать"
        elif m["state"] == "failed" and m["answer"] is None and detail.startswith("held_for_restart:"):
            rk = detail.split(":")[1]
            why = f"придержано рестартом {rk}: в сессию отдельно не уйдёт"
            step = f"включить в сводный бриф; ./dispatch restart-status {row['task_id']} → restart-deliver (тот же ключ {rk})"
        else:
            continue
        items.append(dict(key=m["request_key"], state=m["state"], since=old.utc(m["created"]),
                          age_seconds=int(now - m["created"]), reason=why, next_step=step))
    return items


def _user_state(out, row, conv, msgs, now):
    """Только четыре пользовательских состояния: выполняется / заблокирована / сделана / сломалась."""
    stage = out["stage"]
    und = _undelivered(row, conv, msgs, now)
    out["undelivered"] = und
    late = [u for u in und if u["age_seconds"] > STALE["undelivered"]]
    if late:
        out["flags"].append(f"недоставлено {len(late)} сообщ., старейшее {late[0]['key']} {late[0]['age_seconds'] // 60} мин")
        out["stale"] = True
    if stage == "error":
        state, reason = "broken", (out.get("error") or {}).get("failure") or out.get("note_reason")
        nxt = (out.get("error") or {}).get("recovery") or out["next_step"]
    elif stage in ("result_review", "closed_pending_archive", "archived"):
        state, reason, nxt = "done", out.get("report") or (out.get("archive") or {}).get("evidence"), out["next_step"]
    elif late:
        state, reason, nxt = "blocked", f"недоставлено: {late[0]['key']} — {late[0]['reason']}", late[0]["next_step"]
    elif stage == "executing" and out["launch_confirmed"]:
        state, reason, nxt = "running", None, out["next_step"]
    elif row["phase"] == "queued" and (row["waiting_reason"] or "").startswith("folder_lock:"):
        state, reason, nxt = "blocked", row["waiting_reason"], out["next_step"]
    elif stage in ("initiated", "executing"):
        age = now - row["created"]
        if age > STALE["initiated"]:
            state, reason, nxt = "blocked", "запуск не подтверждён рабочей сессией", out["next_step"]
        else:
            state, reason, nxt = "running", "запускается", out["next_step"]
    elif stage == "needs_triage":
        state, reason, nxt = "blocked", "ответ исполнителя не разобран координатором", out["next_step"]
    elif stage == "waiting_clarification":
        state, reason, nxt = "blocked", f"вопрос к: {out['question_to']}", out["next_step"]
    else:  # brief_clarification
        state, reason, nxt = "blocked", STAGE_RU[stage], out["next_step"]
    out["user_state"] = USER_STATE[state]
    out["user_reason"] = reason
    out["user_next_step"] = nxt


def board(task_id=None, include_archived=False, stale_only=False, now=None, project_id=None):
    if project_id is not None:
        import dispatcher as d
        project_id = d.valid_slug(project_id)
    with old.connect() as db:
        ensure(db)
        if task_id is not None:
            card = derive(db, task_id, now)
            if project_id is not None and card.get("project_id") != project_id:
                raise ValueError("task does not belong to project")
            return card
        if project_id is not None:
            cols = {r[1] for r in db.execute("PRAGMA table_info(dispatch)")}
            if "project_id" not in cols:
                ids = []
            else:
                ids = [r[0] for r in db.execute("""SELECT t.task_id FROM tasks t JOIN dispatch d USING(task_id)
                                                   WHERE (?=1 OR d.archived=0) AND d.project_id=?
                                                   ORDER BY t.created""", (int(include_archived), project_id))]
        else:
            ids = [r[0] for r in db.execute("""SELECT t.task_id FROM tasks t JOIN dispatch d USING(task_id)
                                               WHERE ?=1 OR d.archived=0 ORDER BY t.created""", (int(include_archived),))]
        cards = [derive(db, t, now) for t in ids]
    if stale_only:
        cards = [c for c in cards if c["stale"] or c["flags"]]
    summary = {}
    for c in cards:
        summary[c["stage"]] = summary.get(c["stage"], 0) + 1
    return dict(summary=summary, cards=cards)


def note(task_id, stage, owner, next_step, author, question_to=None, decision_data=None, report=None, reason=None):
    """Явная запись координатора о стадии. Только добавление: история не стирается."""
    if stage not in NOTE_STAGES:
        raise ValueError(f"lifecycle: стадия {stage!r} не задаётся вручную; допустимо {', '.join(NOTE_STAGES)}")
    owner = _text(owner, "owner", 256)
    next_step = _text(next_step, "next_step")
    author = _text(author, "author", 256)
    question_to = _text(question_to, "question_to", 256, required=stage == "waiting_clarification")
    decision_data = _text(decision_data, "decision_data", 8192, required=stage == "waiting_clarification")
    report = _text(report, "report", 4096, required=stage == "result_review")
    reason = _text(reason, "reason", 4096, required=stage == "error")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        row = _row(db, task_id)
        if row["archived"]:
            raise ValueError("lifecycle: карточка в архиве; сначала restore")
        db.execute("""INSERT INTO lifecycle_notes(task_id,created,stage,owner,next_step,question_to,decision_data,report,reason,author)
                      VALUES (?,?,?,?,?,?,?,?,?,?)""",
                   (task_id, time.time(), stage, owner, next_step, question_to, decision_data, report, reason, author))
        result = derive(db, task_id)
    return result


def check_archive(db, row, reason, evidence, main_task=None, confirmation=None, author=None):
    """Проверки перед архивом. Вызывается внутри транзакции manage(archive)."""
    ensure(db)
    if reason not in ARCHIVE_REASONS:
        raise ValueError("archive: нужна причина archive_reason: " + ", ".join(ARCHIVE_REASONS))
    evidence = _text(evidence, "evidence (подтверждённый результат или основание)", 8192)
    author = _text(author, "author", 256)
    task_id = row["task_id"]
    conv = db.execute("SELECT state FROM conversations WHERE run_id=?", (row["run_id"],)).fetchone() if _has(db, "conversations") else None
    inflight = db.execute("SELECT count(*) FROM messages WHERE run_id=? AND state IN ('pending','sending','accepted')",
                          (row["run_id"],)).fetchone()[0] if _has(db, "messages") else 0
    if row["phase"] == "running" or (conv and conv["state"] in ACTIVE_CONV) or inflight:
        raise ValueError("archive: карточка активна (идёт ход или есть недоставленные сообщения) — активные не архивируются")
    if reason in ("replaced", "duplicate"):
        main_task = _text(main_task, "main_task", 80)
        if main_task == task_id or not db.execute("SELECT 1 FROM tasks WHERE task_id=?", (main_task,)).fetchone():
            raise ValueError("archive: main_task должна быть другой существующей карточкой")
    elif main_task is not None:
        main_task = _text(main_task, "main_task", 80)
        if not db.execute("SELECT 1 FROM tasks WHERE task_id=?", (main_task,)).fetchone():
            raise ValueError("archive: main_task не найдена")
    if reason == "confirmed":
        confirmation = _text(confirmation, "confirmation (дословное подтверждение оператора)", 4096)
        if "архивируем" not in confirmation.lower():
            raise ValueError("archive: для confirmed нужно явное «архивируем» оператора в confirmation")
        stage = derive(db, task_id)["stage"]
        if stage not in ("result_review", "closed_pending_archive"):
            raise ValueError(f"archive: сначала отчёт и стадия «результат на вычитке» (сейчас {stage})")
    elif reason == "closed":
        if row["phase"] not in END:
            raise ValueError("archive: closed допустим только для закрытой/завершённой карточки")
    elif reason == "audit":
        confirmation = _text(confirmation, "confirmation (ссылка на поручение ревизии)", 4096)
    return dict(reason=reason, evidence=evidence, main_task=main_task, confirmation=confirmation, author=author)


def record_archive(db, row, checked, action="archive"):
    ensure(db)
    gen = db.execute("SELECT generation FROM dispatch WHERE task_id=?", (row["task_id"],)).fetchone()[0]
    db.execute("""INSERT INTO lifecycle_archive(task_id,created,reason,main_task,evidence,confirmation,author,generation,action)
                  VALUES (?,?,?,?,?,?,?,?,?)""",
               (row["task_id"], time.time(), checked["reason"], checked["main_task"], checked["evidence"],
                checked["confirmation"], checked["author"], gen, action))
    body = f"Архив ({checked['reason']}): {checked['evidence']}"
    if checked["main_task"]:
        body += f" · основная карточка {checked['main_task']}"
    if checked["confirmation"]:
        body += f" · основание: {checked['confirmation']}"
    body += f" · {checked['author']}"
    db.execute("INSERT INTO task_comments(task_id,created,body) VALUES (?,?,?)", (row["task_id"], time.time(), body[:8192]))


def record_restore(db, row, author="unknown"):
    ensure(db)
    gen = db.execute("SELECT generation FROM dispatch WHERE task_id=?", (row["task_id"],)).fetchone()[0]
    db.execute("""INSERT INTO lifecycle_archive(task_id,created,reason,main_task,evidence,confirmation,author,generation,action)
                  VALUES (?,?,'restore',NULL,'восстановлена из архива',NULL,?,?,'restore')""",
               (row["task_id"], time.time(), author, gen))


def unsolicited(db, run_id, session, text, error=False):
    """Самопроизвольный ход исполнителя в простое: сохранить ответ в карточку, канал не ронять."""
    import hashlib
    import uuid
    mid = str(uuid.uuid4())
    answer = text if isinstance(text, str) and text.strip() else "(самопроизвольный ход без текста; см. нативный журнал сессии)"
    db.execute("""INSERT INTO messages(run_id,message_id,request_key,digest,session,state,acknowledged,detail,answer,created)
                  VALUES (?,?,?,?,?,'delivered',1,?,?,?)""",
               (run_id, mid, "@unsolicited:" + mid, hashlib.sha256(b"").hexdigest(), session,
                "unsolicited_turn_error" if error else "unsolicited_turn", answer, time.time()))
    return mid, answer


if __name__ == "__main__":
    import sys
    print(json.dumps(board(sys.argv[1] if len(sys.argv) > 1 else None), ensure_ascii=False, indent=1))
