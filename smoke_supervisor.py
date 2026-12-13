"""Офлайн-регрессия автодоведения (supervisor.py). Изолированная SQLite во временной папке, поддельный харнесс, без моделей и сети.

Сценарии:
  A. channel_eof посреди хода → один авто-resume в той же сессии → ход доведён, прерванное сообщение учтено (applied), повтор тика без действий;
  B. resume тоже обрывается → одна новая сессия с авто-чекпойнтом → снова обрыв → явный блокер (lifecycle error, координатор), без бесконечных попыток;
  C. channel_eof → канал перезапущен (ready) → recover_work отвечает not_interrupted → супервизор продолжает ход уточнением в живой сессии;
  D. живой долгий ход с прогрессом (CPU) не трогается; живой воркер без прогресса → «завис» + эскалация → остановка харнесса;
  E. недоставленное уточнение → сверка с транскриптом и повтор (без дубля) → получено; лимит повторов;
  F. прерванная выдача (release_log sending) → только блокер, без повтора отправки; одна эскалация;
  G. policy off — ничего; защищённая карточка — только наблюдение; сбои до включения — не подхватываются.
Запуск: python3 -B smoke_supervisor.py
"""
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

FAKE = """
import sys,json,os
mode,session,log=sys.argv[1:]
n=0
for line in sys.stdin:
    e=json.loads(line)
    text=e['message']['content'][0]['text']
    open(log,'a').write(json.dumps(text,ensure_ascii=False)+'\\n')
    print(json.dumps(dict(type='system',subtype='init',session_id=session)),flush=True)
    print(json.dumps(dict(type='user',uuid=e['uuid'],session_id=session)),flush=True)
    n+=1
    if text.startswith('break') or (mode=='eof-always') or text=='stop':
        sys.exit(0)          # обрыв посреди принятого хода
    print(json.dumps(dict(type='result',subtype='success',session_id=session,result='ok:'+text[:30])),flush=True)
"""


def main(root):
    os.environ["AGENT_STATUS_DB"] = str(root / "sup.sqlite")
    os.environ["DISPATCH_NO_SUPERVISOR"] = "1"
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import dispatcher as d
    import dialogue
    import delivery
    import lifecycle
    import registry as old
    import supervisor as sv
    assert str(old.DB).startswith(str(root))
    d.initialize()
    with old.connect() as db:
        db.execute("INSERT INTO roots VALUES ('mac',?)", (str(root),))
    fake = root / "fake.py"
    fake.write_text(FAKE)
    no_popen = patch.object(subprocess, "Popen", return_value=SimpleNamespace())
    persisted = patch.object(dialogue, "session_persisted", return_value=True)
    incomplete = patch.object(dialogue, "transcript_result", return_value=dict(state="incomplete", answer=None, source="fake"))
    absent = patch.object(dialogue, "transcript_result", return_value=dict(state="absent", answer=None, source="fake"))
    no_spawn = patch.object(dialogue, "_spawn", return_value=None)

    def card(tid, mode="ok"):
        folder = root / tid
        folder.mkdir()
        t = d.create(title=tid, brief="бриф " + tid, preset="claude", host="mac", folder=str(folder), task_id=tid)
        with no_popen:
            dialogue.start(tid, t["run_id"], work_folder=str(folder))
        return t, folder

    def inputs(folder):
        p = folder / "inputs.log"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []

    def worker(tid, folder, mode="ok", background=False):
        with old.connect() as db:
            session = db.execute("SELECT session FROM conversations c JOIN dispatch x USING(run_id) WHERE x.task_id=?", (tid,)).fetchone()[0]
            if not session and db.execute("SELECT 1 FROM sqlite_master WHERE name='claude_work_recoveries'").fetchone():
                r = db.execute("SELECT new_session FROM claude_work_recoveries WHERE run_id=? ORDER BY seq DESC LIMIT 1", (d.cached(tid)["run_id"],)).fetchone()
                session = r[0] if r else None
            session = session or d.cached(tid)["run_id"]
        cmd = patch.object(dialogue, "command", return_value=([sys.executable, str(fake), mode, session, str(folder / "inputs.log")], str(folder)))
        if not background:
            with cmd:
                dialogue.work(tid, d.cached(tid)["run_id"])
            return None
        def run():
            with cmd:
                dialogue.work(tid, d.cached(tid)["run_id"])
        th = threading.Thread(target=run)
        th.start()
        return th

    def wait_answer(tid, key, n=300):
        for _ in range(n):
            m = next((m for m in dialogue.journal(tid)["messages"] if m["request_key"] == key), None)
            if m and m["answer"]:
                return m
            time.sleep(.03)
        raise AssertionError(f"нет ответа {tid}/{key}")

    def tick():
        with persisted, incomplete, no_spawn:
            return sv.tick()

    def events(evs, tid):
        return [e for e in evs if e["task_id"] == tid]

    # --- G0: до включения политики супервизор ничего не делает; сбой до включения — «старый»
    legacy, lf = card("legacy-0")
    th = worker("legacy-0", lf, background=True)
    wait_answer("legacy-0", "@initial")
    dialogue.clarify("legacy-0", "break legacy", "l-1")
    th.join(10)
    assert sv.tick() == [] and sv.policy()["mode"] == "off"
    time.sleep(0.05)
    sv.set_policy("act", "smoke")
    assert sv.policy()["activated"] > 0

    # --- A: channel_eof → один resume → доведено
    ta, fa = card("sup-a")
    th = worker("sup-a", fa, background=True)
    wait_answer("sup-a", "@initial")
    dialogue.clarify("sup-a", "break side", "a-1")
    th.join(10)
    j = dialogue.journal("sup-a")
    assert j["state"] == "failed" and j["failure"] == "channel_eof", j["state"]
    ev = events(tick(), "sup-a")
    assert ev and ev[0]["state"] == "resumed" and ev[0]["key"].startswith("auto-resume:"), ev
    assert not events(tick(), "legacy-0"), "сбой до включения не подхватывается"
    worker("sup-a", fa, background=True)
    resume_key = ev[0]["key"]
    wait_answer("sup-a", resume_key)
    with old.connect() as db:
        m = db.execute("SELECT * FROM messages WHERE request_key='a-1'").fetchone()
    assert delivery.stage_of(m) == "applied", "прерванный ход учтён продолжением"
    ev2 = events(tick(), "sup-a")
    assert not [e for e in ev2 if e["state"] not in ("live",)], ev2
    with old.connect() as db:
        assert db.execute("SELECT COUNT(*) FROM supervisor_actions WHERE task_id='sup-a' AND kind='resume'").fetchone()[0] == 1
        assert db.execute("SELECT state FROM supervisor_incidents WHERE task_id='sup-a' AND kind='channel_failure'").fetchone()[0] == "resolved"
    assert inputs(fa).count("break side") == 1, inputs(fa)
    dialogue.clarify("sup-a", "stop", "a-stop")       # закрыть фоновый воркер
    for _ in range(300):
        if dialogue.journal("sup-a")["state"] == "failed":
            break
        time.sleep(.03)
    sv.set_policy("act", "smoke", protected=["sup-a", "protected-example"])   # дальше sup-a не трогаем

    # --- B: resume обрывается → новая сессия с чекпойнтом → обрыв → явный блокер
    tb, fb = card("sup-b")
    th = worker("sup-b", fb, background=True)
    wait_answer("sup-b", "@initial")
    dialogue.clarify("sup-b", "break b", "b-1")
    th.join(10)
    seq = []
    for _ in range(6):
        evs = events(tick(), "sup-b")
        st = [e["state"] for e in evs if e["state"] not in ("live",)]
        seq += st
        if "blocked" in st:
            break
        if st and st[0] in ("resumed", "recovered"):
            worker("sup-b", fb, mode="eof-always")
    assert seq[:2] == ["resumed", "recovered"] and seq[-1] == "blocked", seq
    assert len([s for s in seq if s == "recovered"]) == 1, seq
    cps = list((fb / ".dispatch").glob("auto-checkpoint-*.md"))
    assert len(cps) == 1 and "Авто-чекпойнт" in cps[0].read_text(), cps
    lc = lifecycle.derive(old.connect(), "sup-b")
    assert lc["stage"] == "error" and any("БЛОКЕР" in f for f in lc["flags"]), (lc["stage"], lc["flags"])
    with old.connect() as db:
        notes = db.execute("SELECT owner,reason FROM lifecycle_notes WHERE task_id='sup-b' AND author='supervisor'").fetchall()
    assert len(notes) == 1 and notes[0]["owner"] == "координатор" and "исчерпано" in notes[0]["reason"], [dict(n) for n in notes]
    n_before = len(inputs(fb))
    for _ in range(3):
        assert not [e for e in events(tick(), "sup-b") if e["state"] in ("resumed", "recovered")]
    assert len(inputs(fb)) == n_before, "после блокера ничего не отправляется"

    # --- C: channel_eof → канал перезапущен (ready) → recover «not_interrupted» → продолжение в живой сессии
    tc, fc = card("sup-c")
    th = worker("sup-c", fc, background=True)
    wait_answer("sup-c", "@initial")
    with old.connect() as db:                                       # ход c-1 принят сессией и оборван (канал позже перезапущен)
        m = dialogue.persist(db, d.get(db, "sup-c"), "c-1", "долгая работа c", None)
        db.execute("UPDATE messages SET state='failed',acknowledged=1,detail='delivery_or_result_unknown' WHERE message_id=?", (m["message_id"],))
    cp = fc / "cp.md"
    cp.write_text("cp")
    with persisted, no_spawn:
        assert dialogue.recover_work("sup-c", "x", "c-1:recover", str(cp))["reason"] == "not_interrupted"
    ev = events(tick(), "sup-c")
    assert ev and ev[0]["state"] == "continued" and ev[0]["key"].startswith("auto-continue:"), ev
    wait_answer("sup-c", ev[0]["key"])
    with old.connect() as db:
        m = db.execute("SELECT * FROM messages WHERE request_key='c-1'").fetchone()
    assert delivery.stage_of(m) == "applied"
    assert not [e for e in events(tick(), "sup-c") if e["state"] == "continued"], "продолжение одно"
    assert sum(1 for x in inputs(fc) if x.startswith("Автовосстановление")) == 1

    # --- E: недоставленное уточнение (сессия не получила) → повтор после сверки транскрипта → получено, без дубля
    with old.connect() as db:
        db.execute("UPDATE supervisor_policy SET activated=activated-3600")     # сообщение «старше» 2 мин, но после включения
        m = dialogue.persist(db, d.get(db, "sup-c"), "c-lost", "уточнение c", None)
        db.execute("UPDATE messages SET state='failed',acknowledged=0,detail='channel_eof',created=? WHERE message_id=?",
                   (time.time() - sv.UNDELIVERED_S - 5, m["message_id"]))
    with persisted, absent, no_spawn:
        ev = events(sv.tick(), "sup-c")
    assert any(e["state"] == "resend" for e in ev), ev
    wait_answer("sup-c", "c-lost")
    with persisted, absent, no_spawn:
        sv.tick()
    with old.connect() as db:
        assert db.execute("SELECT state FROM supervisor_incidents WHERE incident=?", ("undelivered:" + m["message_id"],)).fetchone()[0] == "resolved"
    assert inputs(fc).count("уточнение c") == 1
    dialogue.clarify("sup-c", "stop", "c-stop")
    th.join(10)

    # --- D: живой долгий ход с прогрессом vs зависание
    sv.STALL_S, sv.STALL_ACT_S, sv.CPU_MIN_S = 2, 4, 0.5
    td, fd = card("sup-d")
    lock = (d.path_for("sup-d") / ".dialogue-owner").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)                                # воркер жив (держит лок владельца)
    busy = subprocess.Popen([sys.executable, "-c", "import time\nt=time.time()\nwhile time.time()-t<7: pass"], start_new_session=True)
    d.atomic(dialogue.harness_record_path("sup-d"), json.dumps(dict(pid=busy.pid, pgid=busy.pid, argv0=sys.executable, run_id=td["run_id"])))
    def beat(state="busy"):
        with old.connect() as db:
            db.execute("UPDATE conversations SET state=?,heartbeat=? WHERE run_id=?", (state, time.time(), td["run_id"]))
            db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE run_id=? AND request_key='@initial'", (td["run_id"],))
    states = []
    for _ in range(4):                                              # CPU растёт → живой долгий ход
        beat()
        states += [e["state"] for e in events(tick(), "sup-d")]
        time.sleep(1.2)
    assert states and set(states) == {"live"}, states
    busy.kill(); busy.wait()
    idle = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True)   # харнесс жив, но ничего не делает
    d.atomic(dialogue.harness_record_path("sup-d"), json.dumps(dict(pid=idle.pid, pgid=idle.pid, argv0="/bin/sleep", run_id=td["run_id"])))
    seen = []
    for _ in range(10):
        beat()
        seen += [e["state"] for e in events(tick(), "sup-d")]
        if "stopped_harness" in seen:
            break
        time.sleep(1)
    assert "stalled" in seen and seen[-1] == "stopped_harness", seen
    assert idle.wait(5) is not None, "харнесс остановлен"
    with old.connect() as db:
        esc = db.execute("SELECT COUNT(*) FROM lifecycle_notes WHERE task_id='sup-d' AND author='supervisor'").fetchone()[0]
    assert esc == 1, esc                                            # одна эскалация на инцидент
    fcntl.flock(lock, fcntl.LOCK_UN); lock.close()

    # --- F: прерванная выдача — только блокер, без повтора
    with old.connect() as db:
        import release
        release.ensure(db)
        db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                      VALUES ('sup-c',?,?,?,'mynotes:file','sending',NULL,NULL,'[]',NULL,'t')""", (time.time() - sv.RELEASE_OPEN_S - 5, str(fc / "x.html"), "a" * 64))
    evs = [e for e in tick() if e.get("incident", "").startswith("release:")]
    assert evs and evs[0]["state"] == "blocked" and "release-resolve" in evs[0]["next_action"], evs
    tick()
    with old.connect() as db:
        assert db.execute("SELECT status FROM release_log WHERE status='sending'").fetchone()[0] == "sending"   # не тронута
        assert db.execute("SELECT COUNT(*) FROM lifecycle_notes WHERE task_id='sup-c' AND reason LIKE '%выдача #%'").fetchone()[0] == 1

    # --- H: обрыв между ходами без незавершённой работы → ничего не отправлять; массовый сбой → никаких действий; лимит за тик
    def quiet(tid, interrupted=False, hb=None):
        t_, f_ = card(tid)
        th_ = worker(tid, f_, background=True)
        wait_answer(tid, "@initial")
        with old.connect() as db:
            db.execute("UPDATE conversations SET state='failed',failure='channel_failure' WHERE run_id=?", (t_["run_id"],))
        th_.join(10)                                                # воркер видит закрытый канал и выходит
        with old.connect() as db:
            if interrupted:
                m_ = dialogue.persist(db, d.get(db, tid), tid + "-work", "работа " + tid, None)
                db.execute("UPDATE messages SET state='failed',acknowledged=1,detail='delivery_or_result_unknown' WHERE message_id=?", (m_["message_id"],))
            db.execute("UPDATE conversations SET state='failed',failure='channel_failure',heartbeat=? WHERE run_id=?", (hb or time.time(), t_["run_id"]))
        return t_, f_
    ti, fi = quiet("sup-idle")
    n_in = len(inputs(fi))
    ev = events(tick(), "sup-idle")
    assert ev and ev[0]["state"] == "idle_closed", ev
    assert len(inputs(fi)) == n_in and not [m for m in dialogue.journal("sup-idle")["messages"] if m["request_key"].startswith("auto-")]
    now = time.time()
    storm = [quiet(f"sup-storm{i}", interrupted=True, hb=now + i) for i in range(3)]
    evs = tick()
    for i in range(3):
        e = events(evs, f"sup-storm{i}")
        assert e and e[0]["state"] == "storm_observe", e
    with old.connect() as db:
        assert not db.execute("SELECT 1 FROM supervisor_actions WHERE task_id LIKE 'sup-storm%'").fetchone()
        assert db.execute("SELECT state FROM supervisor_incidents WHERE kind='storm'").fetchone()[0] == "blocked"
        for i in range(3):                                          # координатор разобрал шторм и закрыл эти карточки
            db.execute("UPDATE tasks SET phase='closed' WHERE task_id=?", (f"sup-storm{i}",))
    spread = [quiet(f"sup-rate{i}", interrupted=True, hb=time.time() - 300 + i * 100) for i in range(3)]
    done_rate = set()
    for _ in range(6):
        with old.connect() as db:
            before = db.execute("SELECT MAX(seq) FROM supervisor_actions").fetchone()[0] or 0
        evs = tick()
        with old.connect() as db:
            n_act = db.execute("SELECT COUNT(*) FROM supervisor_actions WHERE seq>? AND kind IN ('resume','recover','continue','stop_harness')", (before,)).fetchone()[0]
        assert n_act <= sv.MAX_ACTIONS_PER_TICK, (n_act, evs)                   # не больше 2 восстановлений за тик
        done_rate |= {e["task_id"] for e in evs if e["task_id"].startswith("sup-rate") and e["state"] == "resumed"}
        if len(done_rate) == 3:
            break
    assert done_rate == {"sup-rate0", "sup-rate1", "sup-rate2"}, done_rate

    # --- G: защищённая карточка — только наблюдение; off — ничего
    tg, fg = card("protected-example-prot")
    th = worker("protected-example-prot", fg, background=True)
    wait_answer("protected-example-prot", "@initial")
    dialogue.clarify("protected-example-prot", "break g", "g-1")
    th.join(10)
    ev = events(tick(), "protected-example-prot")
    assert ev and ev[0]["state"] == "observe", ev
    with old.connect() as db:
        assert not db.execute("SELECT 1 FROM supervisor_actions WHERE task_id='protected-example-prot'").fetchone()
    sv.set_policy("off", "smoke")
    assert sv.tick() == []
    print("smoke_supervisor: OK (eof→resume доведён; resume+новая сессия→блокер; not_interrupted→продолжение в живой сессии; "
          "живой долгий ход vs зависание→остановка; обрыв между ходами→ничего; массовый сбой→ничего; лимит 2 за тик; недоставленное уточнение→повтор без дубля; прерванная выдача→блокер; off/защита/старые сбои) база", old.DB)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir="/private/tmp") as tmp:
        main(Path(tmp).resolve())
