"""Офлайн-регрессия доставки уточнений во время идущего хода (2026-12-07). Временная SQLite, поддельный канал.

Claude: уточнение пишется в stdin идущего хода; принято в том же ходе (одна квитанция результата на оба)
        или, если ход закончился раньше, — следующим ходом той же сессии.
Astra:  turn/steer c expectedTurnId; отказ возвращает сообщение в обычную очередь.
Neon:   доставки внутри хода нет — явный блокер queued_behind_turn, затем обычная очередь.
Запуск: python3 -B smoke_steer.py
"""
import os
import queue
import sys
import tempfile
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="steer-smoke-")).resolve()
os.environ["AGENT_STATUS_DB"] = str(ROOT / "test.sqlite")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import lifecycle  # noqa: E402

assert str(old.DB).startswith(str(ROOT)), "smoke must not touch the production base"
d.initialize()


def card(key, harness):
    d.create(key, "Сделай.", harness, "mac", "/workspace/demo", task_id=key)
    with old.connect() as db:
        run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (key,)).fetchone()[0]
        session = run if harness == "claude" else "sess-" + key
        db.execute("INSERT INTO conversations VALUES (?,?,'busy',?,strftime('%s','now'),NULL)", (run, key, session))
        db.execute("UPDATE tasks SET adapter='dialogue',phase='running' WHERE task_id=?", (key,))
        task = d.get(db, key)
        cur = dialogue.persist(db, task, "@initial", "Длинная работа", session)
        db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (cur["message_id"],))
        steer = dialogue.persist(db, task, "fix-1", "Срочная правка", session)
    return run, session, cur["message_id"], steer["message_id"]


def channel(key, run, harness, session, events):
    ch = object.__new__(dialogue.Channel)
    ch.task = dict(task_id=key, run_id=run, harness=harness, work_profile=True)
    ch.events = queue.Queue()
    for e in events:
        ch.events.put(e)
    ch.session, ch.model, ch.writes = session, None, []
    ch.write = ch.writes.append
    return ch


def rows(run):
    with old.connect() as db:
        return {r["request_key"]: dict(r) for r in db.execute("SELECT * FROM messages WHERE run_id=?", (run,))}


# 1. Claude: правка принята внутри хода, один результат закрывает оба сообщения
run, s, cur, fix = card("claude-in", "claude")
ch = channel("claude-in", run, "claude", s, [
    {"type": "user", "uuid": cur, "session_id": s},
    {"type": "user", "uuid": fix, "session_id": s},          # квитанция на границе инструмента
    {"type": "result", "subtype": "success", "session_id": s, "result": "R1 с учётом правки"}])
answer = ch.turn(dict(message_id=cur), "Длинная работа")
r = rows(run)
assert answer == "R1 с учётом правки" and ch.final_mid == cur
assert [w["uuid"] for w in ch.writes] == [cur, fix], "правка записана в stdin во время хода"
assert r["fix-1"]["state"] == "delivered" and r["fix-1"]["detail"] == "answered_in_turn:" + cur and r["fix-1"]["acknowledged"] == 1

# 2. Claude: ход закончился раньше границы инструмента — правка выполняется следующим ходом той же сессии
run, s, cur, fix = card("claude-next", "claude")
ch = channel("claude-next", run, "claude", s, [
    {"type": "user", "uuid": cur, "session_id": s},
    {"type": "result", "subtype": "success", "session_id": s, "result": "R1"},
    {"type": "system", "subtype": "init", "session_id": s},
    {"type": "user", "uuid": fix, "session_id": s},
    {"type": "result", "subtype": "success", "session_id": s, "result": "R2 правка"}])
answer = ch.turn(dict(message_id=cur), "Длинная работа")
r = rows(run)
assert answer == "R2 правка" and ch.final_mid == fix, "итог относится к правке"
assert r["@initial"]["state"] == "delivered" and r["@initial"]["answer"] == "R1"
assert r["fix-1"]["state"] == "accepted"            # work() запишет R2 в fix-1 по final_mid

# 3. Astra: turn/steer принят — ответ хода относится и к правке
run, s, cur, fix = card("astra-ok", "astra")
ch = channel("astra-ok", run, "astra", s, [
    {"id": cur, "result": {"turn": {"id": "T1"}}},
    {"id": "steer:" + fix, "result": {"turnId": "T1"}},
    {"method": "item/completed", "params": {"threadId": s, "turnId": "T1", "item": {"type": "agentMessage", "text": "A1+правка"}}},
    {"method": "turn/completed", "params": {"threadId": s, "turn": {"id": "T1", "status": "completed"}}}])
answer = ch.astra_turn(cur, "Длинная работа")
steer = [w for w in ch.writes if w.get("method") == "turn/steer"]
assert answer == "A1+правка" and steer and steer[0]["params"]["expectedTurnId"] == "T1"
assert rows(run)["fix-1"]["state"] == "delivered" and rows(run)["fix-1"]["detail"] == "answered_in_turn:" + cur

# 4. Astra: steer отклонён (ход уже не активен) — правка возвращается в обычную очередь, без потери и дубля
run, s, cur, fix = card("astra-rej", "astra")
ch = channel("astra-rej", run, "astra", s, [
    {"id": cur, "result": {"turn": {"id": "T1"}}},
    {"id": "steer:" + fix, "error": {"message": "expectedTurnId mismatch"}},
    {"method": "turn/completed", "params": {"threadId": s, "turn": {"id": "T1", "status": "completed"}}}])
ch.astra_turn(cur, "Длинная работа")
r = rows(run)["fix-1"]
assert r["state"] == "pending" and r["detail"] == "steer_rejected" and r["answer"] is None

# 4a. Гонка (находка neon-02): turn/completed пришёл раньше ответа на turn/steer — ответ дожидается, дубля нет
run, s, cur, fix = card("astra-race", "astra")
ch = channel("astra-race", run, "astra", s, [
    {"id": cur, "result": {"turn": {"id": "T1"}}},
    {"method": "item/completed", "params": {"threadId": s, "turnId": "T1", "item": {"type": "agentMessage", "text": "A1+правка"}}},
    {"method": "turn/completed", "params": {"threadId": s, "turn": {"id": "T1", "status": "completed"}}},
    {"id": "steer:" + fix, "result": {"turnId": "T1"}}])
ch.astra_turn(cur, "Длинная работа")
r = rows(run)["fix-1"]
assert r["state"] == "delivered" and r["detail"] == "answered_in_turn:" + cur, dict(r)

# 4b. Ответа на steer нет вовсе — сообщение не возвращается в очередь (иначе возможен дубль), остаётся без квитанции
run, s, cur, fix = card("astra-lost", "astra")
ch = channel("astra-lost", run, "astra", s, [
    {"id": cur, "result": {"turn": {"id": "T1"}}},
    {"method": "turn/completed", "params": {"threadId": s, "turn": {"id": "T1", "status": "completed"}}}])
ch.astra_turn(cur, "Длинная работа")
r = rows(run)["fix-1"]
assert r["state"] == "sending" and r["detail"] == "steer_result_unknown" and not r["acknowledged"], dict(r)

# 5. Neon: доставки внутри хода нет — явный блокер с причиной и следующим шагом
run, s, cur, fix = card("neon-q", "neon")
ch = channel("neon-q", run, "neon", s, [
    {"event": "result", "result": {"status": "SUCCESS", "conversation_id": s, "response": "N1"}}])
ch.bind = lambda *a, **k: None
assert ch.turn(dict(message_id=cur), "Длинная работа") == "N1"
r = rows(run)["fix-1"]
assert r["state"] == "pending" and r["detail"] == "queued_behind_turn:" + cur and ch.writes == [{"event": "user", "message": {"content": "Длинная работа"}}]
lc = lifecycle.board("neon-q")
assert lc["undelivered"] and "не принимает сообщения внутри хода" in lc["undelivered"][0]["reason"], lc["undelivered"]
assert lc["launch_confirmed"], "у Neon запуск подтверждает привязанный conversation_id"
with old.connect() as db:   # блокер старше 2 минут — пользовательское состояние «заблокирована» с причиной
    db.execute("UPDATE messages SET created=created-600 WHERE run_id=? AND request_key='fix-1'", (run,))
lc = lifecycle.board("neon-q")
assert lc["user_state"] == "заблокирована" and "fix-1" in lc["user_reason"] and lc["user_next_step"], lc

# 5b. Ограждение: воркер исчезнувшего/чужого запуска не пишет в карточку (живой тест 2026-12-07)
run, s, cur, fix = card("fence", "claude")
ch = channel("fence", run, "claude", s, [])
with old.connect() as db:
    db.execute("DELETE FROM messages WHERE run_id=?", (run,))
    db.execute("DELETE FROM conversations WHERE run_id=?", (run,))
ch.next_pulse = 0
try:
    ch.pulse()
    raise AssertionError("pulse must refuse a vanished run")
except ValueError as exc:
    assert str(exc) == "worker_fenced", exc

# 6. Пользовательских состояний ровно четыре
assert set(lifecycle.USER_STATE.values()) == {"выполняется", "заблокирована", "сделана", "сломалась"}
assert all(c["user_state"] in lifecycle.USER_STATE.values() for c in lifecycle.board()["cards"])
print("smoke_steer: OK (Claude в ходе и следующим ходом, Astra steer и отказ, Neon явный блокер; база", old.DB, ")")
