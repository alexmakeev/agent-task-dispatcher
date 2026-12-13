"""Offline regression for recovery after an accidental break (timeout/EOF). No real model is started.

The fake harness appends every received input to inputs.log and performs a side effect (side.log) for 'side',
so duplicates of a delivered command are directly countable. Checks the order from ALENA.md:
  1. native session ID is stored on the message before the turn (and is not the task/run ID for Codex/Neon);
  2. while the previous turn is alive, resume and recover are refused;
  3. a result already present in the native transcript is harvested — nothing is resent;
  4. exactly one resume per break, same native session/card/folder; same key = replay, new key = refused;
  5. a resume of a resume is refused; then recovery opens an explicitly NEW session from a verified checkpoint;
  6. lost session: resume refused with session_not_persisted, recovery records that reason;
  7. the side-effect command reached the harness exactly once.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

FAKE = """
import sys,json,os
mode,session,log=sys.argv[1:]
for line in sys.stdin:
    e=json.loads(line)
    text=e['message']['content'][0]['text']
    open(log,'a').write(json.dumps(text,ensure_ascii=False)+'\\n')
    print(json.dumps(dict(type='system',subtype='init',session_id=session)),flush=True)
    print(json.dumps(dict(type='user',uuid=e['uuid'],session_id=session)),flush=True)
    if text=='side':
        open(os.path.join(os.path.dirname(log),'side.log'),'a').write('done\\n')
    if text in ('side','next') or text.startswith('break'):
        sys.exit(0)          # accidental EOF in the middle of an accepted turn
    print(json.dumps(dict(type='result',subtype='success',session_id=session,result='ok:'+text[:20])),flush=True)
"""


def test(root):
    os.environ["AGENT_STATUS_DB"] = str(root/"rec.sqlite")
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import dispatcher as d
    import dialogue
    import registry as old
    d.initialize()
    folder = root/"author"; folder.mkdir()
    with old.connect() as db:
        db.execute("INSERT INTO roots VALUES ('mac',?)", (str(root),))
    fake = root/"fake.py"; fake.write_text(FAKE)
    log = folder/"inputs.log"
    inputs = lambda: [json.loads(x) for x in log.read_text().splitlines()] if log.exists() else []
    no_spawn = patch.object(dialogue, "_spawn", return_value=None)
    no_popen = patch.object(subprocess, "Popen", return_value=SimpleNamespace())

    def run_worker(task, session):
        with patch.object(dialogue, "command", return_value=([sys.executable, str(fake), "ok", session, str(log)], str(folder))):
            dialogue.work(task, d.cached(task)["run_id"])

    def queue(task, key, text):
        return dialogue.clarify(task, text, key)

    # card A: work profile on the same folder
    t = d.create(title="rec", brief="hello", preset="claude", host="mac", folder=str(folder), task_id="rec-a")
    with no_popen:
        dialogue.start("rec-a", t["run_id"], work_folder=str(folder))
    native = t["run_id"]  # Claude: native session ID chosen up front (run_id for a fresh work card)
    with patch.object(dialogue, "command", return_value=([sys.executable, str(fake), "ok", native, str(log)], str(folder))):
        import threading
        th = threading.Thread(target=dialogue.work, args=("rec-a", t["run_id"])); th.start()
        for _ in range(200):
            j = dialogue.journal("rec-a")
            if j["messages"][0]["answer"]:
                break
            time.sleep(.03)
        queue("rec-a", "side-1", "side")
        th.join(10)
    j = dialogue.journal("rec-a")
    side = next(m for m in j["messages"] if m["request_key"] == "side-1")
    assert j["state"] == "failed" and j["failure"] == "channel_eof", (j["state"], j["failure"])
    assert side["session_id"] == native and side["detail"] == "delivery_or_result_unknown", side   # 1
    rec = json.loads(dialogue.harness_record_path("rec-a").read_text())
    assert rec["run_id"] == t["run_id"] and rec["folder"] == str(folder)

    # 2: previous turn still alive -> refuse everything
    sleeper = subprocess.Popen(["/bin/sleep", "30"])
    d.atomic(dialogue.harness_record_path("rec-a"), json.dumps(dict(pid=sleeper.pid, argv0="/bin/sleep", run_id=t["run_id"])))
    with patch.object(dialogue, "session_persisted", return_value=True), no_spawn:
        assert dialogue.recovery_check("rec-a")["turn_alive"] is True
        assert dialogue.resume_work("rec-a", "continue", "side-1:resume")["reason"] == "previous_turn_active"
        cp = folder/"cp.json"; cp.write_text("{}")
        assert dialogue.recover_work("rec-a", "x", "side-1:recover", str(cp))["reason"] == "previous_turn_active"
    sleeper.kill(); sleeper.wait()

    # 3: result already in the native transcript -> harvested, nothing resent
    done = dict(state="completed", answer="DONE from transcript", source="fake.jsonl", matched_by="uuid")
    with patch.object(dialogue, "session_persisted", return_value=True), patch.object(dialogue, "transcript_result", return_value=done), no_spawn:
        r = dialogue.resume_work("rec-a", "continue", "side-1:resume")
    assert r.get("harvested") and r["message_id"] == side["message_id"], r
    m = next(m for m in dialogue.journal("rec-a")["messages"] if m["request_key"] == "side-1")
    assert m["answer"] == "DONE from transcript" and m["detail"] == "recovered_from_native_transcript"
    assert not any(x["request_key"] == "side-1:resume" for x in dialogue.journal("rec-a")["messages"]), "resent after harvest"

    # 4: next instruction after harvest goes to the same session; it breaks; ONE resume allowed
    absent = dict(state="incomplete", answer=None, source="fake.jsonl")
    with patch.object(dialogue, "session_persisted", return_value=True), patch.object(dialogue, "transcript_result", return_value=absent):
        with no_spawn:
            r = dialogue.resume_work("rec-a", "next", "next-1")
        assert r["resumed"] and r["native_session_id"] == native, r
        run_worker("rec-a", native)
        assert dialogue.journal("rec-a")["state"] == "failed"
        with no_spawn:
            r1 = dialogue.resume_work("rec-a", "break-1 continue", "next-1:resume")
            assert r1["resumed"] and r1["session_id"] == native and r1["interrupted"]["request_key"] == "next-1", r1
            again = dialogue.resume_work("rec-a", "break-1 continue", "next-1:resume")
            assert again.get("replay") and again["message"]["message_id"] == r1["message"]["message_id"], again
            try:
                dialogue.resume_work("rec-a", "other text", "next-1:resume"); raise AssertionError("conflict accepted")
            except ValueError as e:
                assert "idempotency" in str(e)
        run_worker("rec-a", native)  # the single resume breaks too ('break-1 ...' -> EOF)
        with no_spawn:
            r2 = dialogue.resume_work("rec-a", "continue again", "next-1:resume-2")
        assert r2["resumed"] is False and r2["reason"] == "resume_already_attempted", r2       # 5
        # 5: explicit new session from a verified checkpoint, header added, reason logged
        with no_spawn:
            try:
                dialogue.recover_work("rec-a", "go", "next-1:recover", str(root/"fake.py")); raise AssertionError("checkpoint outside folder")
            except ValueError as e:
                assert "checkpoint" in str(e)
            rv = dialogue.recover_work("rec-a", "go on", "next-1:recover", str(cp))
    assert rv["recovered"] and rv["reason"] == "resume_attempt_failed" and rv["previous_session"] == native and rv["new_session"] != native, rv
    text = (d.path_for("rec-a")/"outbox"/rv["message"]["message_id"]).read_text()
    assert text.startswith("Это НОВАЯ рабочая сессия") and rv["checkpoint_sha256"] in text
    with old.connect() as db:
        kinds = [r[0] for r in db.execute("SELECT kind FROM work_recovery_log WHERE run_id=? ORDER BY seq", (t["run_id"],))]
    assert kinds == ["harvested", "resume", "resume", "new_session"], kinds

    # 6: lost session on card B
    t2 = d.create(title="rec-b", brief="hello", preset="claude", host="mac", folder=str(folder), task_id="rec-b")
    with no_popen:
        dialogue.start("rec-b", t2["run_id"], work_folder=str(folder))
    with patch.object(dialogue, "command", return_value=([sys.executable, str(fake), "ok", t2["run_id"], str(log)], str(folder))):
        th = threading.Thread(target=dialogue.work, args=("rec-b", t2["run_id"])); th.start()
        for _ in range(200):
            if dialogue.journal("rec-b")["messages"][0]["answer"]:
                break
            time.sleep(.03)
        queue("rec-b", "b-1", "break-b")
        th.join(10)
    with patch.object(dialogue, "session_persisted", return_value=False), no_spawn:
        r = dialogue.resume_work("rec-b", "continue", "b-1:resume")
        assert r["resumed"] is False and r["reason"] == "session_not_persisted", r
        rv = dialogue.recover_work("rec-b", "go", "b-1:recover", str(cp))
    assert rv["recovered"] and rv["reason"] == "session_not_persisted", rv

    # 7: no duplicates reached the harness
    got = inputs()
    assert got.count("side") == 1 and (folder/"side.log").read_text() == "done\n", got
    assert got.count("next") == 1 and got.count("break-1 continue") == 1 and got.count("break-b") == 1, got
    print("PASS pre-turn native session, live turn blocks recovery, transcript result harvested without resend, one resume per break "
          "(replay idempotent, conflict rejected, resume-of-resume refused), new session only from checkpoint with logged reason, "
          "lost session reason, side effect delivered once")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir="/private/tmp") as tmp:
        test(Path(tmp).resolve())
