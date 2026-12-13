"""Офлайн-регрессия жизненного цикла карточки (2026-12-07). Отдельная временная SQLite, без харнессов.

Примеры: успешное завершение, корректировка в ходе, уточнение, сбой, самопроизвольный ход в простое.
Запуск: python3 -B smoke_lifecycle.py
"""
import os
import queue
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="lifecycle-smoke-")).resolve()
os.environ["AGENT_STATUS_DB"] = str(ROOT / "test.sqlite")
sys.path.insert(0, str(Path(__file__).resolve().parent))

import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import lifecycle  # noqa: E402

assert str(old.DB).startswith(str(ROOT)), "smoke must not touch the production base"
d.initialize()
NOW = time.time()


def expect_error(fn, *args, contains="", **kw):
    try:
        fn(*args, **kw)
    except ValueError as exc:
        assert contains in str(exc), (contains, str(exc))
        return str(exc)
    raise AssertionError(f"expected ValueError {contains!r}")


def create(key, brief="Сделай проверку. Дождись полного брифа."):
    d.create(key, brief, "claude", "mac", "/workspace/demo", task_id=key)
    with old.connect() as db:
        return db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (key,)).fetchone()[0]


def conv(key, run, state, session="sess-" + "x"):
    with old.connect() as db:
        db.execute("INSERT OR REPLACE INTO conversations VALUES (?,?,?,?,?,NULL)", (run, key, state, session, time.time()))
        db.execute("UPDATE tasks SET adapter='dialogue' WHERE task_id=?", (key,))


def msg(run, key, state, answer=None, ack=1, at=None):
    import uuid
    with old.connect() as db:
        db.execute("""INSERT INTO messages(run_id,message_id,request_key,digest,session,state,acknowledged,answer,created)
                      VALUES (?,?,?,?,?,?,?,?,?)""", (run, str(uuid.uuid4()), key, "0" * 64, "sess", state, ack, answer, at or time.time()))


def setmsg(run, key, state, answer=None):
    with old.connect() as db:
        db.execute("UPDATE messages SET state=?,answer=COALESCE(?,answer) WHERE run_id=? AND request_key=?", (state, answer, run, key))


def phase(key, value, summary="Ответ исполнителя получен", conv_state=None, run=None):
    with old.connect() as db:
        db.execute("UPDATE tasks SET phase=?,summary=?,verified_at=? WHERE task_id=?", (value, summary, time.time(), key))
        if conv_state:
            db.execute("UPDATE conversations SET state=?,heartbeat=? WHERE run_id=?", (conv_state, time.time(), run))


def stage(key, now=None):
    return lifecycle.board(key, now=now)


def manage(key, action, **kw):
    rev = d.cached(key)["revision"]
    return d.manage(action, key, rev, **kw)


# ---------- 1. Успешное завершение ----------
run = create("ok")
s = stage("ok")
assert s["stage"] == "initiated" and not s["launch_confirmed"] and s["owner"] == "координатор", s
conv("ok", run, "busy")
msg(run, "@initial", "sending", ack=0)
phase("ok", "running")
s = stage("ok")
assert s["stage"] == "initiated" and not s["launch_confirmed"], s          # запуск не подтверждён без квитанции сессии
setmsg(run, "@initial", "delivered", "Готов. Жду полный бриф.")
phase("ok", "waiting_for_user", conv_state="ready", run=run)
s = stage("ok")
assert s["stage"] == "brief_clarification" and s["launch_confirmed"], s
msg(run, "full-brief", "accepted")
phase("ok", "running", conv_state="busy", run=run)
s = stage("ok")
assert s["stage"] == "executing" and s["corrections"][-1]["delivery"].startswith("принято"), s
setmsg(run, "full-brief", "delivered", "Отчёт: всё сделано, файл /tmp/x, sha 00")
phase("ok", "waiting_for_user", conv_state="ready", run=run)
s = stage("ok")
assert s["stage"] == "needs_triage" and "не финал" in s["stage_ru"] and not s["stale"], s   # «ответ получен» ≠ финал
assert stage("ok", now=time.time() + 2000)["stale"], "неразобранный ответ должен подсвечиваться"
expect_error(manage, "ok", "archive", contains="причина")
expect_error(manage, "ok", "archive", archive_reason="confirmed", evidence="отчёт доставлен", author="smoke",
             confirmation="оператор: архивируем", contains="вычитке")
expect_error(lifecycle.note, "ok", "result_review", "оператор", "вычитка", "smoke", contains="report")
lifecycle.note("ok", "result_review", "оператор", "вычитать отчёт и ответить «архивируем» или правки", "smoke",
               report="delivery channel 9999, /tmp/x sha 00")
assert stage("ok")["stage"] == "result_review"
expect_error(manage, "ok", "archive", archive_reason="confirmed", evidence="отчёт доставлен", author="smoke",
             confirmation="ок, спасибо", contains="архивируем")
with old.connect() as db:
    journal_before = db.execute("SELECT count(*) FROM journal WHERE task_id='ok'").fetchone()[0]
manage("ok", "archive", archive_reason="confirmed", evidence="отчёт доставлен (delivery channel 9999)", author="smoke",
       confirmation="оператор 2026-12-07: архивируем")
s = stage("ok")
assert s["stage"] == "archived" and s["archive"]["reason"] == "confirmed", s
assert "ok" not in {c["task_id"] for c in d.cached()} and "ok" in {c["task_id"] for c in d.cached(include_archived=True)}
with old.connect() as db:
    assert db.execute("SELECT count(*) FROM journal WHERE task_id='ok'").fetchone()[0] > journal_before   # история только растёт
    assert db.execute("SELECT count(*) FROM messages WHERE run_id=?", (run,)).fetchone()[0] == 2
assert any("Архив (confirmed)" in c["body"] for c in d.comments("ok")["comments"])
expect_error(lifecycle.note, "ok", "executing", "x", "y", "smoke", contains="архиве")
manage("ok", "restore", author="smoke")
assert stage("ok")["stage"] == "result_review"                         # восстановление обратимо, запись координатора на месте
with old.connect() as db:
    assert [r[0] for r in db.execute("SELECT action FROM lifecycle_archive WHERE task_id='ok' ORDER BY entry")] == ["archive", "restore"]

# ---------- 2. Корректировка в ходе ----------
run2 = create("fix", "Сделай отчёт.")
conv("fix", run2, "busy")
msg(run2, "@initial", "delivered", "Начал")
msg(run2, "fix-1", "pending", ack=0)
phase("fix", "running", conv_state="busy", run=run2)
s = stage("fix")
assert s["stage"] == "executing" and s["corrections"][-1] == {**s["corrections"][-1], "key": "fix-1", "state": "pending"}, s
assert "в очереди" in s["corrections"][-1]["delivery"]
expect_error(manage, "fix", "archive", archive_reason="audit", evidence="x" * 12, author="smoke", confirmation="ревизия",
             contains="активна")                                        # активные не архивируются
setmsg(run2, "fix-1", "accepted")
assert "принято" in stage("fix")["corrections"][-1]["delivery"]
setmsg(run2, "fix-1", "delivered", "Правка учтена")
phase("fix", "waiting_for_user", conv_state="ready", run=run2)
assert stage("fix")["corrections"][-1]["delivery"].startswith("доставлено")
with old.connect() as db:   # пульс воркера пропал во время хода — подсветка
    db.execute("UPDATE conversations SET state='busy',heartbeat=? WHERE run_id=?", (time.time() - 600, run2))
    db.execute("UPDATE tasks SET phase='running' WHERE task_id='fix'")
assert any("нет пульса" in f for f in stage("fix")["flags"]) and stage("fix")["stale"]

# ---------- 3. Уточнение ----------
run3 = create("ask", "Сделай выбор.")
conv("ask", run3, "ready")
msg(run3, "@initial", "delivered", "Нужно решение: вариант А или Б?")
phase("ask", "waiting_for_user")
assert stage("ask")["stage"] == "needs_triage"
expect_error(lifecycle.note, "ask", "waiting_clarification", "координатор", "ждать ответа", "smoke", contains="question_to")
expect_error(lifecycle.note, "ask", "waiting_clarification", "координатор", "ждать ответа", "smoke",
             question_to="оператор", contains="decision_data")
time.sleep(0.01)
lifecycle.note("ask", "waiting_clarification", "оператор", "ответить А или Б", "smoke", question_to="оператор",
               decision_data="А: 10 мин, без риска; Б: 1 ч, быстрее в работе. Рекомендация — А.")
s = stage("ask")
assert s["stage"] == "waiting_clarification" and s["question_to"] == "оператор" and not s["stale"], s
assert stage("ask", now=time.time() + 90000)["stale"], "ожидание >24 ч подсвечивается"
time.sleep(0.01)
msg(run3, "answer-A", "delivered", "Сделал А")
phase("ask", "waiting_for_user")
s = stage("ask")
assert s["stage"] == "needs_triage" and s["previous_note"]["superseded_by_newer_facts"], s   # новые факты важнее старой записи

# ---------- 4. Сбой ----------
run4 = create("fail", "Сделай сборку.")
conv("fail", run4, "busy")
msg(run4, "@initial", "delivered", "Начал")
msg(run4, "build", "accepted")
with old.connect() as db:
    db.execute("BEGIN IMMEDIATE")
    dialogue.failure(db, d.get(db, "fail"), "channel_eof")
s = stage("fail")
assert s["stage"] == "error" and s["error"]["failure"] == "channel_eof", s
assert s["error"]["last_step"]["key"] == "build" and s["error"]["last_step"]["detail"] == "delivery_or_result_unknown"
assert "status.json" in s["error"]["log"]["status"] and "Текстовый профиль" in s["error"]["recovery"]
assert stage("fail", now=time.time() + 2000)["stale"], "неразобранный сбой подсвечивается"
expect_error(lifecycle.note, "fail", "error", "координатор", "восстановить", "smoke", contains="reason")
expect_error(manage, "fail", "archive", archive_reason="replaced", evidence="заменена", author="smoke", contains="main_task")
expect_error(manage, "fail", "archive", archive_reason="replaced", evidence="заменена", author="smoke", main_task="fail",
             contains="другой")
manage("fail", "archive", archive_reason="replaced", evidence="та же задача выполнена в карточке fix", main_task="fix", author="smoke")
assert stage("fail")["archive"]["main_task"] == "fix"
expect_error(manage, "ask", "archive", archive_reason="closed", evidence="x" * 12, author="smoke", contains="закрыт")

# ---------- 5. Самопроизвольный ход в простое (бывший unexpected_terminal) ----------
assert "unexpected_terminal" in dialogue.RESUMABLE_FAILURES
for harness, event, expected in (
        ("claude", {"type": "result", "subtype": "success", "result": "Итоговый отчёт после фоновой задачи"}, "Итоговый отчёт"),
        ("neon", {"event": "result", "result": {"status": "SUCCESS", "response": "Ответ Neon"}}, "Ответ Neon"),
        ("astra", {"method": "turn/completed", "params": {}}, "без текста")):
    key = "spont-" + harness
    runx = create(key, "Сделай.")
    conv(key, runx, "ready")
    msg(runx, "@initial", "delivered", "Готово, жду")
    phase(key, "waiting_for_user")
    ch = object.__new__(dialogue.Channel)
    ch.events = queue.Queue()
    ch.task = dict(task_id=key, run_id=runx, harness=harness)
    ch.session = "sess"
    ch.events.put(event)
    ch.idle_events()                                                    # раньше: ValueError("unexpected_terminal")
    with old.connect() as db:
        row = db.execute("SELECT * FROM messages WHERE run_id=? AND request_key LIKE '@unsolicited:%'", (runx,)).fetchone()
        task = d.get(db, key)
    assert row and expected in row["answer"] and row["detail"] == "unsolicited_turn", dict(row) if row else None
    assert task["phase"] == "waiting_for_user" and task["summary"] == "Самопроизвольный ход исполнителя сохранён"
    assert stage(key)["stage"] == "needs_triage"
ch.events.put(None)
expect_error(ch.idle_events, contains="channel_eof")                    # настоящий обрыв по-прежнему ошибка

# ---------- 6. Доска и read ----------
b = lifecycle.board()
assert set(b["summary"]) <= set(lifecycle.STAGE_RU) and b["summary"].get("result_review") == 1, b["summary"]
assert all(c["owner"] and c["next_step"] for c in b["cards"] if c["stage"] != "archived")
assert {c["task_id"] for c in lifecycle.board(stale_only=True)["cards"]} >= {"fix"}
assert d.cached("ask")["lifecycle"]["stage"] == "needs_triage"
# Статус завершения (контракт completion-example: completion.card_status): без таблиц — None; последняя невытесненная запись; неясная квитанция — флаг
assert lifecycle.derive(old.connect(), "ask")["completion"] is None
import completion, json as _json  # noqa: E402,E401
create("done-card")
art = completion.materials("done-card") / "out.txt"
art.parent.mkdir(parents=True, exist_ok=True)
art.write_text("итог")
def _man(summary):
    m = completion.skeleton("done-card"); m.pop("_write_to"); m.pop("_rules")
    m.update(summary=summary, artifacts=[dict(path=str(art))])
    return completion.register(m, "test")
first = _man("первая")
second = _man("вторая")
lc = lifecycle.derive(old.connect(), "done-card")["completion"]
assert lc["entry"] == second["entry"] and lc["result_status"] == "registered" and lc["acceptance"] == "pending" and lc["delivery_status"] == "not_accepted", lc
with old.connect() as db:
    db.execute("UPDATE completion_result SET acceptance='accepted' WHERE entry=?", (second["entry"],))
    db.execute("""INSERT INTO completion_delivery(entry,idem_key,kind,status,attempts,created,updated,author)
                  VALUES (?,?,?,?,1,?,?,?)""", (second["entry"], "k1", "text", "uncertain", time.time(), time.time(), "test"))
out = lifecycle.derive(old.connect(), "done-card")
assert out["completion"]["delivery_status"] == "uncertain" and any("квитанция доставки неясна" in f for f in out["flags"]), out
assert d.cached("done-card")["lifecycle"]["completion"]["entry"] == second["entry"]
print("smoke_lifecycle: OK (успех, правка в ходе, уточнение, сбой, самопроизвольный ход, статус завершения; база", old.DB, ")")
