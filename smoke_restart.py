"""Офлайн-регрессия restart.py (без харнессов): блокеры там, где resume не поддержан/не нужен, поздние сообщения, замена недоставленного,
прерванный ход не заменяется до resume, шлюз выдачи на время рестарта, идемпотентность. Живая проверка — work/restart-live-20261207/live_restart.py.
Запуск: python3 -B smoke_restart.py
"""
import json
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="restart-smoke-")).resolve()
os.environ["AGENT_STATUS_DB"] = str(ROOT / "test.sqlite")
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import delivery  # noqa: E402
import release  # noqa: E402
import restart  # noqa: E402

assert str(old.DB).startswith(str(ROOT))
d.initialize()
with old.connect() as db:
    db.execute("INSERT INTO roots(host,root) VALUES ('mac',?)", (str(ROOT / "w"),))
spawned = []
dialogue._spawn = lambda task_id, task: spawned.append(task_id)        # воркер не запускается
dialogue.session_persisted = lambda harness, session: session != "s-lost"


def card(tid, state="busy", host="mac", work=True, session=None, harness="claude"):
    folder = ROOT / "w" / tid
    folder.mkdir(parents=True)
    d.create(tid, "бриф " + tid, harness, "mac", str(folder), task_id=tid)
    with old.connect() as db:
        db.execute("UPDATE tasks SET host_ref=? WHERE task_id=?", (host, tid))
        run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (tid,)).fetchone()[0]
        db.execute("INSERT INTO conversations VALUES (?,?,?,?,?,NULL)", (run, tid, state, session or "s-" + tid, time.time()))
        db.execute("UPDATE tasks SET adapter='dialogue',phase='running' WHERE task_id=?", (tid,))
        if work:
            db.execute("CREATE TABLE IF NOT EXISTS claude_work_profiles(run_id TEXT PRIMARY KEY)")
            db.execute("INSERT INTO claude_work_profiles(run_id) VALUES (?)", (run,))
        t = d.get(db, tid)
        m = dialogue.persist(db, t, "@initial", "бриф " + tid, "s-" + tid)
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
    return run, folder


def go(tid, key="rev-2", text="ПОЛНЫЙ БРИФ", **kw):
    return restart.restart(tid, text, key, "test", receipt_wait=0.5, **kw)


# Блокеры: где resume не поддержан или не нужен
card("remote", host="remote2")
assert any("удалённый хост" in b for b in go("remote")["blockers"])
card("text", work=False)
assert any("текстовый профиль" in b for b in go("text")["blockers"])
card("lost", session="s-lost")
assert any("не сохранена" in b for b in go("lost")["blockers"])
card("idle", state="ready")
assert any("сессия свободна" in b for b in go("idle")["blockers"])
run, _ = card("steer")
with old.connect() as db:
    delivery.stamp_worker(db, run, steer=True)
assert any("штатный steer доступен" in b for b in go("steer")["blockers"])

# Канал уже остановлен (failed после обрыва): без остановки → замена недоставленного → resume с полным брифом
run, folder = card("main", state="failed")
with old.connect() as db:
    t = d.get(db, "main")
    cur = dialogue.persist(db, t, "long-turn", "долгая работа", "s-main")
    db.execute("UPDATE messages SET state='failed',acknowledged=1,detail='delivery_or_result_unknown' WHERE message_id=?", (cur["message_id"],))
    for k in ("fix-1", "fix-2"):
        m = dialogue.persist(db, t, k, "правка " + k, "s-main")
        db.execute("UPDATE messages SET state='failed',detail='channel_eof' WHERE message_id=?", (m["message_id"],))
    db.execute("UPDATE conversations SET failure='channel_eof' WHERE run_id=?", (run,))
(folder / "work.txt").write_text("сделано")
apk = ROOT / "old.apk"
apk.write_bytes(b"v1")
with old.connect() as db:
    h = release.brief_version(db, "main")
# QA по старой версии брифа: исполнитель её не получил полностью, но QA допускаем для проверки отмены
r = go("main")
assert r["step"] == "resumed" and r["status"] == "in_progress" and spawned == ["main"], r
assert r["data"]["superseded"] == ["fix-1", "fix-2"], r["data"]["superseded"]
with old.connect() as db:
    rows = {m["request_key"]: m for m in db.execute("SELECT * FROM messages WHERE run_id=?", (run,))}
    first = (d.path_for("main") / "outbox" / r["data"]["message_id"]).read_text()
assert rows["long-turn"]["detail"] == "superseded_by:rev-2" and rows["fix-1"]["detail"] == "superseded_by:rev-2"
assert "ПОЛНЫЙ БРИФ" in first and "fix-1, fix-2" in first and r["data"]["ack_file"] in first, first[:400]
assert delivery.stage_of(rows["fix-1"]) == "superseded"
with old.connect() as db:
    v = release.brief_version(db, "main")
assert v["keys"] == ["@initial", "rev-2"] and not any(u["key"].startswith("fix") for u in v["undelivered"]), v
blockers, *_ = release.check("main", str(apk), "mynotes:file")
assert any("рестарт с новой ревизией" in b for b in blockers), blockers          # пока исполнитель не подтвердил ревизию
# Квитанция сессии + файл ревизии от исполнителя → confirmed
with old.connect() as db:
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (r["data"]["message_id"],))
ack = Path(r["data"]["ack_file"])
ack.parent.mkdir(parents=True, exist_ok=True)
ack.write_text(r["data"]["brief_sha256"][:12] + "\n")          # подделка: хеш из заголовка, без кода из конца брифа
assert go("main")["status"] == "in_progress"
assert r["data"]["ack_line"].split()[1] in first.strip().splitlines()[-1] and r["data"]["ack_line"].split()[1] not in first.split("Ниже — ПОЛНЫЙ")[0]
ack.write_text(r["data"]["ack_line"] + "\n")
r2 = go("main")
assert r2["status"] == "confirmed" and spawned == ["main"], r2                   # повтор: без нового resume и без новой отправки
assert not any("рестарт с новой ревизией" in b for b in release.check("main", str(apk), "mynotes:file")[0])
try:
    go("main", text="другой текст")
    raise AssertionError("тот же ключ с другим текстом")
except ValueError:
    pass
assert restart.compare(r["data"]["checkpoint"]["path"], folder)["missing"] == []

# Канал упал сам с НЕвозобновляемой причиной — рестарт не превращает её в возобновляемую
run, _ = card("broken", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='profile_mismatch' WHERE run_id=?", (run,))
r = go("broken")
assert r["status"] == "blocked" and r["step"] is None and "невозобновляемой" in r["blockers"][0], r
with old.connect() as db:
    assert db.execute("SELECT failure FROM conversations WHERE run_id=?", (run,)).fetchone()[0] == "profile_mismatch"

# Второй рестарт той же карточки с другим ключом, пока первый не подтверждён, запрещён (находка neon: один активный рестарт на карточку)
run, _ = card("twice", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='channel_eof' WHERE run_id=?", (run,))
assert go("twice", key="rev-a")["step"] == "resumed"
r = go("twice", key="rev-b")
assert r["status"] == "blocked" and "уже идёт рестарт rev-a" in r["blockers"][0], r

# Поздние сообщения после начала рестарта — блок до включения в бриф
run, _ = card("late", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='channel_eof' WHERE run_id=?", (run,))
    restart.ensure(db)
    db.execute("INSERT INTO restarts VALUES ('late','rev-2',?,?,?,?,?)",
               (__import__("hashlib").sha256("ПОЛНЫЙ БРИФ".encode()).hexdigest(), "stopped",
                json.dumps(dict(why="x", ack_file=str(ROOT / "a"), checkpoint=dict(path="p", sha256="0" * 64), brief_sha256="0" * 64)), time.time() - 5, time.time()))
    dialogue.persist(db, d.get(db, "late"), "late-fix", "пришло позже", "s-late")
r = go("late")
assert r["status"] == "blocked" and "late-fix" in r["blockers"][0], r
assert any("уже идёт рестарт rev-2" in b for b in go("late", key="rev-3")["blockers"])     # застрявший рестарт держит карточку…
restart.abandon("late", "rev-2", "test")                                                    # …пока его явно не закроют
r = go("late", key="rev-3", text="ПОЛНЫЙ БРИФ + late-fix")
assert r["step"] == "resumed", r
with old.connect() as db:
    assert db.execute("SELECT detail FROM messages WHERE request_key='late-fix'").fetchone()[0] == "superseded_by:rev-3"

# resume отказал → придержанное возвращается (требования не исчезают из брифа)
run, _ = card("refused", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='channel_eof' WHERE run_id=?", (run,))
    m = dialogue.persist(db, d.get(db, "refused"), "keep-me", "важно", "s-refused")
orig = dialogue.resume_work
dialogue.resume_work = lambda *a: dict(resumed=False, reason="previous_turn_active")
r = go("refused")
dialogue.resume_work = orig
with old.connect() as db:
    row = db.execute("SELECT state,detail FROM messages WHERE message_id=?", (m["message_id"],)).fetchone()
    v = release.brief_version(db, "refused")
assert r["status"] == "blocked" and tuple(row) == ("pending", None) and "keep-me" in v["keys"], (r, tuple(row))
r = go("refused")                                                                           # повтор после сбоя: тот же конверт, без конфликта
assert r["step"] == "resumed", r

# Внешние действия с побочным эффектом не прерываются никогда; защита от повторного использования PID
for cmd in ("python3 send-notes.py --file a.apk", "git push origin main", "adb -s emulator-5554 install app.apk", "scp a host:b"):
    assert restart.EXTERNAL.search(cmd), cmd
assert not restart.EXTERNAL.search("perl -e 'print 1'") and not restart.EXTERNAL.search("./gradlew assembleRelease")
assert restart._same(dict(pid=os.getpid(), lstart=restart.descendants(os.getppid()) and next(r for r in restart._ps_full() if r["pid"] == os.getpid())["lstart"]))
assert not restart._same(dict(pid=os.getpid(), lstart="Mon Jan  1 00:00:00 2001"))

# Владелец папки: другая живая карточка в той же папке
run, folder = card("own-a", state="failed")
d.create("own-b", "x", "claude", "mac", str(folder), task_id="own-b")
with old.connect() as db:
    rb = db.execute("SELECT run_id FROM dispatch WHERE task_id='own-b'").fetchone()[0]
    db.execute("INSERT INTO conversations VALUES (?,?,'busy','s',?,NULL)", (rb, "own-b", time.time()))
    db.execute("UPDATE conversations SET failure='channel_eof' WHERE run_id=?", (run,))
assert any("own-b" in b for b in go("own-a")["blockers"])
# T-02: boundary — ход не прерывается; очередь (в т.ч. новые сообщения) придерживается до конца хода; затем resume со сводным брифом
run, _ = card("bound")
with old.connect() as db:
    t = d.get(db, "bound")
    cur = dialogue.persist(db, t, "stale-turn", "идущий ход", "s-bound")
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (cur["message_id"],))
    queued = dialogue.persist(db, t, "queued-fix", "ждёт в очереди", "s-bound")
alive = {"v": True}
orig_h = restart._harness
restart._harness = lambda tid: dict(pid=999999, argv0="/nonexistent", alive=alive["v"]) if tid == "bound" else orig_h(tid)
r = go("bound", key="rev-b", boundary=True)
assert r["step"] == "draining" and r["status"] == "in_progress", r
with old.connect() as db:
    st = lambda k: tuple(db.execute("SELECT state,detail FROM messages WHERE run_id=? AND request_key=?", (run, k)).fetchone())
    assert st("queued-fix") == ("failed", "held_for_restart:rev-b:pending:"), st("queued-fix")       # старый воркер его не возьмёт
    assert st("stale-turn")[0] == "accepted"                                                            # идущий ход не тронут
    late = dialogue.persist(db, d.get(db, "bound"), "late-b", "пришло во время ожидания", "s-bound")
    assert st("late-b") == ("failed", "held_for_restart:rev-b:pending:"), st("late-b")               # новое — сразу придержано
    assert not db.execute("SELECT 1 FROM messages WHERE run_id=? AND state='pending'", (run,)).fetchone()
assert go("bound", key="rev-b", boundary=True)["step"] == "draining"                                  # повтор, пока ход идёт
with old.connect() as db:
    mv = dialogue.message_view(db, late["message_id"])
assert mv["stage"] == "held" and mv["blocker"]["restart"] == "rev-b" and mv["blocker"]["retry"] is None, mv
assert delivery.retry("bound", "late-b", "test")["action"] == "none"                                  # придержанное не пересылается
import lifecycle  # noqa: E402
ud = {u["key"]: u for u in lifecycle.board("bound")["undelivered"]}
assert "придержано рестартом rev-b" in ud["late-b"]["reason"] and "queued-fix" in ud, ud                 # видно в карточке
assert any("рестарт" in b for b in release.check("bound", str(apk), "mynotes:file")[0])              # выдача заблокирована
# ход закончился сам, воркер ушёл в паузу по лимиту (процесс завершён) — рестарт ничего не убивает
with old.connect() as db:
    db.execute("UPDATE messages SET state='delivered',answer='готово' WHERE message_id=?", (cur["message_id"],))
    db.execute("UPDATE conversations SET state='paused' WHERE run_id=?", (run,))
alive["v"] = False
r = go("bound", key="rev-b", boundary=True)
assert r["status"] == "blocked" and "late-b" in r["blockers"][0] and not r.get("data", {}).get("signalled"), r   # позднее — в бриф
restart.abandon("bound", "rev-b", "test")
with old.connect() as db:
    assert st("late-b") == ("pending", None) and st("queued-fix") == ("pending", None)                  # abandon возвращает очередь
r = go("bound", key="rev-c", text="ПОЛНЫЙ БРИФ + queued-fix + late-b")
assert r["step"] == "resumed" and set(r["data"]["superseded"]) == {"queued-fix", "late-b"}, r
with old.connect() as db:
    assert st("stale-turn") == ("delivered", None) and db.execute("SELECT state FROM conversations WHERE run_id=?", (run,)).fetchone()[0] != "failed"
restart._harness = orig_h

# После подтверждённой остановки карточка в phase=error (failure() воркера) — новый рестарт допустим при возобновляемой причине
run, _ = card("err", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='operator_restart' WHERE run_id=?", (run,))
    db.execute("UPDATE tasks SET phase='error' WHERE task_id='err'")
assert go("err")["step"] == "resumed"
run, _ = card("err2", state="failed")
with old.connect() as db:
    db.execute("UPDATE conversations SET failure='harness_result_error' WHERE run_id=?", (run,))
    db.execute("UPDATE tasks SET phase='error' WHERE task_id='err2'")
assert go("err2")["status"] == "blocked"

print("smoke_restart: OK (блокеры: удалённый хост, текстовый профиль, сессия не сохранена, свободна, steer доступен; замена недоставленного "
      "и прерванного, полный бриф в первом ходе, шлюз на время рестарта, confirmed по квитанции и файлу ревизии, повтор без resume, "
      "конфликт ключа, поздние сообщения, владелец папки, boundary без прерывания хода; база", old.DB, ")")
