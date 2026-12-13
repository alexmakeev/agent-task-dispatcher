"""Контракт доставки clarify (разбор incident-example, 7 декабря 2026). Изолированная SQLite во временном каталоге, без харнессов.

Сценарии: занятая сессия (2 уточнения) · потерянная квитанция и контролируемый повтор без дублей · параллельные карточки
и безопасное перенаправление · выпуск старой версии при полученной, но не учтённой правке.
Запуск: python3 -B smoke_contract.py
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="contract-smoke-")).resolve()
DB = ROOT / "test.sqlite"
os.environ["AGENT_STATUS_DB"] = str(DB)
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import delivery  # noqa: E402
import release  # noqa: E402

assert str(old.DB).startswith(str(ROOT))
d.initialize()
ENV = {**os.environ, "AGENT_STATUS_DB": str(DB)}


def card(tid, harness="claude", state="busy", current="long-turn"):
    d.create(tid, "бриф " + tid, harness, "mac", "/workspace/" + tid, task_id=tid)
    with old.connect() as db:
        run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (tid,)).fetchone()[0]
        db.execute("INSERT INTO conversations VALUES (?,?,'ready','sess-'||?,?,NULL)", (run, tid, tid, time.time()))
        db.execute("UPDATE tasks SET adapter='dialogue',phase='running' WHERE task_id=?", (tid,))
        t = d.get(db, tid)
        m = dialogue.persist(db, t, "@initial", "бриф " + tid, "sess-" + tid)
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
        if current:
            m = dialogue.persist(db, t, current, "длинная работа", "sess-" + tid)
            db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (m["message_id"],))
            db.execute("UPDATE conversations SET state=? WHERE run_id=?", (state, run))
    return run


def cli(*args, body="", rc=0):
    r = subprocess.run([str(HERE / "dispatch"), *args], input=body, capture_output=True, text=True, env=ENV, timeout=60)
    assert r.returncode == rc, (args, r.returncode, r.stdout[-400:], r.stderr[-400:])
    return json.loads(r.stdout), r.stderr


def msg(run, key):
    with old.connect() as db:
        return db.execute("SELECT * FROM messages WHERE run_id=? AND request_key=?", (run, key)).fetchone()


def count(run):
    with old.connect() as db:
        return db.execute("SELECT COUNT(*) FROM messages WHERE run_id=?", (run,)).fetchone()[0]


# ── 1. Занятая сессия: два уточнения во время длинного хода ───────────────────────────────────────────────
A = card("busy")
v1, err = cli("clarify", "busy", "--key", "fix-1", body="правка 1")
assert v1["persisted"] is True and v1["delivered"] is False and v1["stage"] == "saved_local", v1
assert v1["receipt"] is None and "занята ходом long-turn" in v1["blocker"]["reason"], v1["blocker"]
assert "restart-deliver" in v1["blocker"]["next_action"] and "НЕ годится" in v1["blocker"]["next_action"] and v1["blocker"]["redirect"]
assert "НЕ ДОСТАВЛЕНО" in err, err                                   # код 0 сохранён для совместимости, но предупреждение явное
v2, _ = cli("clarify", "busy", "--key", "fix-2", "--require-receipt", "1", body="правка 2", rc=4)
assert v2["stage"] == "saved_local" and v2["brief_revision"]["seq"] > v1["brief_revision"]["seq"]
# Воркер новой версии с доставкой внутри хода: причина другая
with old.connect() as db:
    delivery.stamp_worker(db, A, steer=True)
    b = dialogue.message_view(db, v1["message_id"])["blocker"]
assert "воркер доставит в ход" in b["reason"] and b["worker"]["alive"], b
# Квитанция сессии по message_id → received; конец хода с ответом → applied
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending',detail='steered_into:x' WHERE message_id=?", (v1["message_id"],))
    assert dialogue.message_view(db, v1["message_id"])["stage"] == "sent_unconfirmed"
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (v1["message_id"],))
    r = dialogue.message_view(db, v1["message_id"])
assert r["delivered"] and r["stage"] == "received" and r["receipt"]["by"] == "claude:user.uuid==message_id" and r["receipt"]["message_id"] == v1["message_id"]
again, _ = cli("clarify", "busy", "--key", "fix-1", "--require-receipt", "1", body="правка 1")   # идемпотентный повтор: код 0, тот же ID
assert again["message_id"] == v1["message_id"] and again["delivered"] and count(A) == 4
with old.connect() as db:
    rev = delivery.revisions(db, A)
    assert rev["received"]["keys"] == 3 and not rev["received"]["complete"] and rev["received"]["missing"] == ["fix-2"], rev
    db.execute("UPDATE messages SET state='delivered',answer='учёл' WHERE request_key IN ('long-turn','fix-1') AND run_id=?", (A,))
    assert dialogue.message_view(db, v1["message_id"])["stage"] == "applied"

# ── 2. Потерянная квитанция и контролируемый повтор ───────────────────────────────────────────────────────
B = card("lost", current=None)
lost = dialogue.clarify("lost", "сделай X", "do-x")
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (lost["message_id"],))   # записано в stdin, воркер умер до эха
    db.execute("UPDATE conversations SET state='busy' WHERE run_id=?", (B,))
    delivery.stamp_worker(db, B, steer=True)                                                     # «живой» воркер = этот процесс
r = delivery.retry("lost", "do-x", "test")
assert r["action"] == "refused" and "в полёте" in r["reason"], r                                 # живой воркер: повтор запрещён
with old.connect() as db:
    db.execute("UPDATE worker_caps SET pid=999999 WHERE run_id=?", (B,))                         # воркер умер
transcript = ROOT / "native.jsonl"
transcript.write_text(json.dumps({"type": "user", "uuid": lost["message_id"], "message": {"content": [{"type": "text", "text": "сделай X"}]}}) + "\n"
                      + json.dumps({"type": "assistant", "message": {"stop_reason": "end_turn", "content": [{"type": "text", "text": "X готово"}]}}) + "\n")
dialogue.native_transcript = lambda harness, session: transcript
r = delivery.retry("lost", "do-x", "test")
assert r["action"] == "receipt_recovered" and r["resent"] is False and r["stage"] == "applied", r
assert msg(B, "do-x")["answer"] == "X готово" and count(B) == 2                                   # без повторной отправки и без дубля
assert delivery.retry("lost", "do-x", "test")["action"] == "none"
# Транскрипт без сообщения → возврат в очередь тем же message_id, лимит 3
lost2 = dialogue.clarify("lost", "сделай Y", "do-y")
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (lost2["message_id"],))
    db.execute("UPDATE conversations SET state='ready' WHERE run_id=?", (B,))
r = delivery.retry("lost", "do-y", "test")
assert r["action"] == "resend" and r["same_message_id"] == lost2["message_id"] and msg(B, "do-y")["state"] == "pending" and count(B) == 3, r
assert delivery.retry("lost", "do-y", "test")["action"] == "none"                                 # уже в очереди — второй повтор ничего не делает
for _ in range(2):
    with old.connect() as db:
        db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (lost2["message_id"],))
    assert delivery.retry("lost", "do-y", "test")["action"] == "resend"
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (lost2["message_id"],))
assert "лимит" in delivery.retry("lost", "do-y", "test")["reason"]
# Харнесс без проверяемого транскрипта → отказ (повтор мог бы дать дубль)
dialogue.native_transcript = lambda harness, session: None
N = card("neon", harness="neon", current=None)
n = dialogue.clarify("neon", "сделай Z", "do-z")
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending' WHERE message_id=?", (n["message_id"],))
r = delivery.retry("neon", "do-z", "test")
assert r["action"] == "refused" and "не проверяемо" in r["reason"] and count(N) == 2, r

# ── 3. Параллельные карточки и безопасное перенаправление ─────────────────────────────────────────────────
P1, P2 = card("par-1"), card("par-2", state="ready", current=None)
out = {}
threads = [threading.Thread(target=lambda t=t: out.__setitem__(t, [dialogue.clarify(t, f"{t} #{i}", f"k{i}") for i in range(10)])) for t in ("par-1", "par-2")]
[t.start() for t in threads]
[t.join() for t in threads]
assert count(P1) == 12 and count(P2) == 11                                                        # гонок и чужих записей нет
with old.connect() as db:
    assert {r[0] for r in db.execute("SELECT DISTINCT run_id FROM messages WHERE request_key LIKE 'k%' AND run_id IN (?,?)", (P1, P2))} == {P1, P2}
    assert all(dialogue.message_view(db, m["message_id"])["stage"] == "saved_local" for m in out["par-1"])
before = delivery.status("par-1")["revisions"]["latest"]
r = delivery.redirect("par-1", "k3", "par-2", "test")
assert r["action"] == "redirected" and r["message"]["request_key"] == "k3@from-par-1" and msg(P1, "k3")["detail"] == "redirected:par-2"
assert delivery.redirect("par-1", "k3", "par-2", "test")["action"] == "refused" and count(P2) == 12   # повтор — без дубля
assert delivery.status("par-1")["revisions"]["latest"]["hash"] != before["hash"]                   # перенаправленное не в брифе par-1
with old.connect() as db:
    db.execute("UPDATE messages SET state='sending' WHERE run_id=? AND request_key='k4'", (P1,))
assert "дубль" in delivery.redirect("par-1", "k4", "par-2", "test")["reason"]                   # уже в канале — нельзя
try:
    delivery.redirect("par-1", "k5", "par-1", "test")
    raise AssertionError("redirect в ту же карточку")
except ValueError:
    pass

# ── 4. Выпуск старой версии: правка получена, но не учтена → блок ──────────────────────────────────────────
R = card("rel", state="ready", current=None)
apk = ROOT / "old.apk"
apk.write_bytes(b"old build")
with old.connect() as db:
    h = release.brief_version(db, "rel")["hash"]
release.record_qa("rel", str(apk), "mynotes:file", "pass", "QA v1", "Координатор", h)
fix = dialogue.clarify("rel", "отклонено: нужен один экран", "rejected-build")
blockers, *_ = release.check("rel", str(apk), "mynotes:file")
assert any("буфер не доставка" in b for b in blockers) and any("допуск этой сборки отменён" in b for b in blockers), blockers
with old.connect() as db:
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (fix["message_id"],))
    db.execute("UPDATE conversations SET state='busy' WHERE run_id=?", (R,))
blockers, *_ = release.check("rel", str(apk), "mynotes:file")
assert any("получена сессией, но ещё не учтена" in b for b in blockers) and not any("буфер" in b for b in blockers), blockers
# ── 5. C-08 (Коллоквиум clarify): недоставленное при паузе видно и делает карточку stale ─────────────────────
import lifecycle  # noqa: E402
Pz = card("paused", state="paused", current=None)
pz = dialogue.clarify("paused", "правка до паузы", "before-pause")
with old.connect() as db:
    db.execute("UPDATE messages SET state='failed',detail='not_delivered_pause',created=created-600 WHERE message_id=?", (pz["message_id"],))
    sent_only = dialogue.persist(db, d.get(db, "paused"), "no-ack", "без квитанции", "sess-paused")
    db.execute("UPDATE messages SET state='sending',created=created-600 WHERE message_id=?", (sent_only["message_id"],))
lc = lifecycle.board("paused")
keys = {u["key"]: u["reason"] for u in lc["undelivered"]}
assert "before-pause" in keys and "not_delivered_pause" in keys["before-pause"] and "no-ack" in keys, lc["undelivered"]
assert lc["stale"] and any(c["task_id"] == "paused" for c in lifecycle.board(stale_only=True)["cards"]), lc
# 6. Обрыв хода после квитанции + штатный resume-work, завершённый ответом (случай проекта 7ef1ee5b):
# сообщения с квитанцией считаются учтёнными через resume — без изменения строк; без ответа resume / без квитанции / после resume — нет
run6 = card("resumed", state="ready", current=None)
with old.connect() as db:
    t6 = d.get(db, "resumed")
    db.execute("""CREATE TABLE IF NOT EXISTS work_resume_attempts(run_id TEXT NOT NULL, interrupted TEXT NOT NULL, request_key TEXT NOT NULL,
                  message_id TEXT NOT NULL, native_session TEXT NOT NULL, created REAL NOT NULL, PRIMARY KEY(run_id,interrupted))""")
    main6 = dialogue.persist(db, t6, "main-turn", "основной бриф", "sess-resumed")
    steer6 = dialogue.persist(db, t6, "steered-fix", "правка в ход", "sess-resumed")
    lost6 = dialogue.persist(db, t6, "never-acked", "без квитанции", "sess-resumed")
    for m6, ack in ((main6, 1), (steer6, 1), (lost6, 0)):
        db.execute("UPDATE messages SET state='failed',acknowledged=?,detail='delivery_or_result_unknown' WHERE message_id=?", (ack, m6["message_id"]))
    res6 = dialogue.persist(db, t6, "steered-fix:resume", "сверь и продолжи", "sess-resumed")
    db.execute("INSERT INTO work_resume_attempts VALUES (?,?,?,?,?,?)", (run6, steer6["message_id"], "steered-fix:resume", res6["message_id"], "sess-resumed", time.time()))
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (res6["message_id"],))
rv6 = lambda: release.brief_version(old.connect(), "resumed")
assert delivery.stage_of(msg(run6, "main-turn")) == "failed"                         # resume ещё не завершён — не учтено
with old.connect() as db:
    db.execute("UPDATE messages SET state='delivered',answer='полный отчёт' WHERE message_id=?", (res6["message_id"],))
assert delivery.stage_of(msg(run6, "main-turn")) == delivery.stage_of(msg(run6, "steered-fix")) == "applied"
assert delivery.stage_of(msg(run6, "never-acked")) == "failed"                        # без квитанции сессии — не выводится
v6 = rv6()
assert [u["key"] for u in v6["undelivered"]] == ["never-acked"] and not v6["unapplied"], v6
with old.connect() as db:
    r6 = delivery.revisions(db, run6)
assert r6["applied"]["keys"] >= 3 and r6["applied"]["missing"][:1] == ["never-acked"], r6          # ревизии согласованы со стадиями
assert msg(run6, "main-turn")["state"] == "failed" and msg(run6, "main-turn")["detail"] == "delivery_or_result_unknown"   # история не тронута
with old.connect() as db:
    mv6 = dialogue.message_view(db, main6["message_id"])
    assert mv6["applied_via"]["resume"] == "steered-fix:resume", mv6
    late6 = dialogue.persist(db, t6, "after-resume", "позже", "sess-resumed")
    db.execute("UPDATE messages SET state='failed',acknowledged=1,detail='delivery_or_result_unknown' WHERE message_id=?", (late6["message_id"],))
assert delivery.stage_of(msg(run6, "after-resume")) == "failed"                       # обрыв после продолжения не покрыт
assert delivery.retry("resumed", "main-turn", "test")["action"] == "none"            # повтор не шлёт учтённое второй раз

print("smoke_contract: OK (занятая сессия: saved_local+blocker, код 4 со --require-receipt; квитанция → received → applied; "
      "потерянная квитанция: восстановлена из транскрипта без повтора, повтор тем же ID с лимитом, отказ без транскрипта; "
      "параллельные карточки без гонок, redirect без дублей; выпуск при неучтённой правке заблокирован; база", DB, ")")
