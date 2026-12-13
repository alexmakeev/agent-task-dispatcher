"""Offline regression for the Colloquium full-trust template (templates/colloquium.json). No real model.

  1. the template validates; a copy with fallback allowed or a missing harness is rejected;
  2. full trust is authorised only for the author's own folder in a run.json with template=colloquium and approval,
     or for that run's preflight folders; another author's folder and non-colloquium folders are refused;
  3. argv per harness carries the native flag from the template and never --sandbox / workspace restrictions;
  4. the harness' own report is checked before the model acts: a fake Claude reporting permissionMode=default stops with
     profile_mismatch (no answer, no fallback); bypassPermissions passes; the observation is recorded.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

FAKE = """
import sys,json
mode,session=sys.argv[1:]
for line in sys.stdin:
    e=json.loads(line)
    print(json.dumps(dict(type='system',subtype='init',session_id=session,permissionMode=mode)),flush=True)
    print(json.dumps(dict(type='user',uuid=e['uuid'],session_id=session)),flush=True)
    open('acted.log','a').write('x\\n')
    print(json.dumps(dict(type='result',subtype='success',session_id=session,result='ok')),flush=True)
"""


def test(root):
    os.environ["AGENT_STATUS_DB"] = str(root/"ft.sqlite")
    here = Path(__file__).resolve().parent
    sys.path.insert(0, str(here))
    import dispatcher as d
    import dialogue
    import registry as old
    d.initialize()
    t, _ = dialogue.load_template()
    bad = root/"tpl"; bad.mkdir()
    for mutate in (lambda x: x.update(fallback_allowed=True), lambda x: x["harness_profiles"].pop("neon"),
                   lambda x: x["harness_profiles"]["astra"]["argv_forbid"].append(x["harness_profiles"]["astra"]["native_flag"])):
        c = json.loads(json.dumps(t)); mutate(c); (bad/"colloquium.json").write_text(json.dumps(c))
        with patch.object(dialogue, "TEMPLATES", bad):
            try:
                dialogue.load_template(); raise AssertionError("bad template accepted")
            except ValueError:
                pass
    run = root/"run"; authors = {a: run/"authors"/a for a in ("astra", "opus", "neon")}
    for f in authors.values():
        f.mkdir(parents=True)
    (run/"preflight"/"claude-fulltrust-x"/"ws").mkdir(parents=True)
    other = root/"elsewhere"; other.mkdir()
    state = dict(template="colloquium", full_trust_approved=dict(by="оператор"),
                 authors={a: dict(task_id=f"card-{a}", folder=str(f)) for a, f in authors.items()})
    (run/"run.json").write_text(json.dumps(state))
    assert dialogue.authorize_full_trust("card-opus", authors["opus"])
    assert dialogue.authorize_full_trust("probe", run/"preflight"/"claude-fulltrust-x"/"ws")
    for task, folder, why in [("card-opus", authors["astra"], "another author"), ("card-opus", other, "outside"),
                              ("probe", authors["neon"], "another author"), ("card-opus", run, "own")]:
        try:
            dialogue.authorize_full_trust(task, folder); raise AssertionError(("accepted", task, folder))
        except ValueError:
            pass
    unapproved = dict(state, full_trust_approved=None); (run/"run.json").write_text(json.dumps(unapproved))
    try:
        dialogue.authorize_full_trust("card-opus", authors["opus"]); raise AssertionError("unapproved run accepted")
    except ValueError:
        pass
    (run/"run.json").write_text(json.dumps(state))
    with old.connect() as db:
        db.execute("INSERT INTO roots VALUES ('mac',?)", (str(root),))
    for h in ("claude", "astra", "neon"):
        argv, _ = dialogue.command(dict(harness=h, host_ref="mac", folder=str(authors["opus"]), run_id="r", trust_mode=dialogue.FULL_TRUST,
                                        work_profile=True, work_resume=False, work_session=None))
        assert t["harness_profiles"][h]["native_flag"] in argv and "--sandbox" not in argv and "--settings" not in argv, (h, argv)
        assert not ({"--permission-mode", "--disable"} & set(argv)), (h, argv)
    fake = root/"fake.py"; fake.write_text(FAKE)
    results = {}
    for name, mode in (("card-opus", "default"), ("card-opus-ok", "bypassPermissions")):
        folder = authors["opus"]
        if name == "card-opus-ok":
            state["authors"]["opus"]["task_id"] = "card-opus-ok"; (run/"run.json").write_text(json.dumps(state))
        c = d.create(title=name, brief="hello", preset="claude", host="mac", folder=str(folder), task_id=name)
        with patch.object(subprocess, "Popen", return_value=SimpleNamespace()):
            dialogue.start(name, c["run_id"], work_folder=str(folder), profile=dialogue.FULL_TRUST)
        before = (folder/"acted.log").read_text().count("x") if (folder/"acted.log").exists() else 0
        import threading, time
        with patch.object(dialogue, "command", return_value=([sys.executable, str(fake), mode, c["run_id"]], str(folder))):
            th = threading.Thread(target=dialogue.work, args=(name, c["run_id"])); th.start()
            for _ in range(300):
                j = dialogue.journal(name)
                if j["state"] == "failed" or j["messages"][0]["answer"] is not None:
                    break
                time.sleep(.05)
            with old.connect() as db:  # stop the idle fake channel
                db.execute("UPDATE conversations SET state='closed' WHERE run_id=? AND state IN ('ready','busy')", (c["run_id"],))
            th.join(10)
        j = dialogue.journal(name)
        with old.connect() as db:
            obs = db.execute("SELECT observed,ok FROM work_profile_observed WHERE run_id=?", (c["run_id"],)).fetchall()
        results[mode] = (j["state"], j["failure"], j["messages"][0]["answer"], [(json.loads(o[0]), o[1]) for o in obs])
    st, failure, answer, obs = results["default"]
    assert failure == "profile_mismatch" and answer is None and obs == [({"permissionMode": "default"}, 0)], results["default"]
    st, failure, answer, obs = results["bypassPermissions"]
    assert answer == "ok" and obs == [({"permissionMode": "bypassPermissions"}, 1)], results["bypassPermissions"]
    print("PASS template validated (fallback/missing harness/contradiction rejected), full trust only for own author or run preflight folder, "
          "native flags without sandbox, native profile mismatch stops the session before work (profile_mismatch), match recorded")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir="/private/tmp") as tmp:
        test(Path(tmp).resolve())
