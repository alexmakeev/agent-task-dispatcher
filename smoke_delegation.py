"""Drive real dispatcher workers and their native stdio with three isolated fake binaries."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid


def test_inventory_failures():
    from types import SimpleNamespace
    import delegation

    inert = dict(name="configured",authStatus="unsupported",runtimeStatus="disabled",
                 tools={},resources=[],resourceTemplates=[])
    def verify(pages):
        requests = []
        stream = iter(pages)
        fake = SimpleNamespace(task={"disabled_mcp_servers":{"configured"}},session="fixture",
                               write=requests.append,
                               event=lambda deadline: dict(id=requests[-1]["id"],**next(stream)))
        delegation.verify_codex_inventory(fake, time.monotonic()+2)
        return requests
    empty = {"result":{"data":[]}}
    assert len(verify([empty])) == 1
    def page(row):
        return {"result":{"data":[row]}}
    for patch in ({"name":"unknown"},{"authStatus":"bearerToken"},{"runtimeStatus":"ready"},
                  {"runtimeStatus":None},{"tools":{"call":{}}},{"resources":[{}]},
                  {"resourceTemplates":[{}]},{"toolsError":"discovery failed"},{"serverCapabilities":{}}):
        try:
            verify([{"result":{"data":[],"nextCursor":"2"}}, page(dict(inert,**patch))])
        except ValueError as exc:
            assert str(exc)=="profile_mismatch"
        else:
            raise AssertionError(patch)
    bad_pages = [
        [{"error":{"code":-1},"result":{"data":[]}}], [{"result":{}}],
        [{"result":{"data":[],"nextCursor":"loop"}}]*2,
        [{"result":{"data":[],"nextCursor":str(i)}} for i in range(delegation.MCP_MAX_PAGES)],
        [{"result":{"data":[inert,inert]}}], [page({k:v for k,v in inert.items() if k!="tools"})],
    ]
    for pages in bad_pages:
        try:
            verify(pages)
        except ValueError as exc:
            assert str(exc)=="profile_mismatch"
        else:
            raise AssertionError("unsafe or incomplete inventory accepted")


def test(root, root_preset):
    child_preset = "claude" if root_preset == "astra" else "astra"
    os.environ.update(HOME=str(root/"home"), AGENT_STATUS_DB=str(root/"offline.sqlite"),
                      AGENT_STATUS_PROJECTS_ROOT=str(root/"projects"), DISPATCH_NO_SUPERVISOR="1")
    import dispatcher as d
    import registry as old
    import dialogue
    import delegation

    for exe, _ in old.ADAPTERS.values():
        assert exe.is_relative_to(root)
        exe.parent.mkdir(parents=True,exist_ok=True)
        exe.write_bytes(("#!"+sys.executable+"\n").encode() +
                        Path(__file__).with_name("fixtures").joinpath("delegation_harness.py").read_bytes())
        exe.chmod(0o700)

    def cli(*args, data=None):
        return json.loads(subprocess.check_output(d.SELF+list(args),text=True,input=json.dumps(data)))

    def wait_answer(card, key):
        deadline = time.monotonic()+10
        while time.monotonic()<deadline:
            messages = dialogue.journal(card)["messages"]
            for msg in messages:
                if msg["request_key"] == key and msg["stage"] == "applied":
                    return msg
            time.sleep(.05)
        raise AssertionError((card,key,[(m["request_key"],m["detail"]) for m in messages]))

    def call(card, req, ok=True):
        # Fixture echoes this test input as its authenticated native turn result.
        key = str(uuid.uuid4())
        message = cli("clarify",card,delegation.PREFIX+json.dumps(req),"--key",key)
        reply = wait_answer(card,"minor-work-reply/"+message["message_id"])
        value = json.loads(reply["answer"])
        assert value["ok"] == ok, value
        return value.get("result",value)

    d.initialize()
    project = cli("project","create","test-project","--title","Fixture","--delegate-depth","2",
                  "--delegate-preset",child_preset,"--delegate-preset","neon")
    base = Path(project["root_path"])
    for rel in ("main/one/two",):
        (base/rel).mkdir(parents=True,exist_ok=True)
    root_card = cli("create","-",data=dict(title="Root",brief="hello",preset=root_preset,host="mac",
                                            project_id=project["project_id"],folder=str(base/"main"),
                                            start="work"))
    a = root_card["task_id"]
    try:
        wait_answer(a,"@initial")
        req = dict(op="create",key="one",title="Child",brief="work",preset=child_preset,subfolder="one")
        b = call(a,req)["task_id"]
        wait_answer(b,"@initial")
        assert call(a,req)["task_id"] == b
        call(a,dict(req,title="changed"),False)
        call(a,dict(req,preset=root_preset,key="bad-preset"),False)
        c = call(b,dict(req,preset="neon",subfolder="two"))["task_id"]
        wait_answer(c,"@initial")
        assert "depth" in call(c,dict(req,subfolder="."),False)["error"]
        try:
            dialogue.promote_work(b,str(base/"main/one"),"promote","escalate")
        except ValueError as exc:
            assert "read-only" in str(exc)
        else:
            raise AssertionError("promoted delegated child")
        call(b,dict(req,write=True,key="writer"),False)
        outside = root/"outside"
        outside.mkdir()
        (base/"main"/"alias").symlink_to(outside,target_is_directory=True)
        for path in ("alias","..",str(outside)):
            call(a,dict(req,subfolder=path,key="outside"),False)
        call(a,dict(req,project_id="other"),False)
        for src,peer in ((a,b),(b,"parent"),(b,c),(c,"parent")):
            target = a if src == b and peer=="parent" else b if peer=="parent" else peer
            key = "to-"+target
            payload = {"result":["reviewed",42],"quoted":"«готово»"}
            send = dict(op="send",key=key,peer=peer,payload=payload)
            mid = call(src,send)["message_id"]
            assert call(src,send)["message_id"] == mid
            deadline = time.monotonic()+8
            while True:
                receipt = call(src,dict(op="receipt",peer=peer,key=key))
                if receipt["stage"]=="applied" or time.monotonic()>=deadline:
                    break
            assert receipt["stage"]=="applied" and receipt["receipt"]["message_id"]==mid,receipt
            body=json.loads(receipt["answer"])
            assert body["task_id"]==src and body["to_task"]==target and body["payload"]==payload
            call(src,dict(send,payload={"changed":True}),False)
            call(src,dict(send,from_task=a),False)
        call(a,dict(op="status",peer=c),False)
        call(c,dict(op="send",peer=a,key="foreign",text="no"),False)
        assert call(a,dict(op="status",peer=b))["harness"]==child_preset
        for field in ("parent_task_id","depth","capabilities","write_mode"):
            call(a,dict(req,**{field:"override"}),False)
        with old.connect() as db:
            assert dialogue.is_work_profile(db,d.get(db,a)["run_id"])
            for tid in (b,c):
                task = d.get(db,tid)
                assert not dialogue.is_work_profile(db,task["run_id"])
                assert json.loads(task["capabilities"]) == ["read"] and task["write_mode"]=="read_only"
                assert db.execute("SELECT state,write_mode FROM folder_leases WHERE run_id=?",
                                  (task["run_id"],)).fetchone()[:] == ("active","read_only")
            assert [Path(d.get(db,tid)["folder"]).relative_to(base).as_posix() for tid in (a,b,c)] == [
                "main","main/one","main/one/two"]
            rows=db.execute("SELECT task_id,depth,parent_task_id FROM dispatch ORDER BY depth").fetchall()
            assert list(map(tuple,rows))==[(a,0,None),(b,1,a),(c,2,b)]
            assert db.execute("SELECT count(*) FROM messages WHERE request_key LIKE 'work/%'").fetchone()[0]==4
            for parent,child in ((a,b),(b,c)):
                assert db.execute("SELECT 1 FROM work_edges WHERE parent_task=? AND child_task=? AND parent_run=? AND child_run=?",
                                  (parent,child,d.get(db,parent)["run_id"],d.get(db,child)["run_id"])).fetchone()
            # Roll back policy probes so the acceptance database retains exactly three cards.
            db.execute("SAVEPOINT policy_probe")
            try:
                parent = d.get(db,a)
                delegation.create(db,parent,dict(req,key="second"))
                assert not delegation.create(db,parent,req)["accepted"]
                try:
                    delegation.create(db,parent,dict(req,key="third"))
                except ValueError as exc:
                    assert "quota" in str(exc)
                else:
                    raise AssertionError("active worker quota bypassed")
                db.execute("UPDATE work_edges SET child_run=? WHERE child_task=?", (str(uuid.uuid4()),b))
                try:
                    delegation.peer_card(db,parent,b)
                except ValueError as exc:
                    assert "stale" in str(exc)
                else:
                    raise AssertionError("stale run accepted")
            finally:
                db.execute("ROLLBACK TO policy_probe")
                db.execute("RELEASE policy_probe")
            for preset in ("astra","claude","neon"):
                try:
                    dialogue.check_observed(dict(harness=preset,delegated_worker=True),{})
                except ValueError as exc:
                    assert str(exc)=="profile_mismatch"
                else:
                    raise AssertionError("unconfirmed delegated profile accepted")
    finally:
        with old.connect() as db:
            db.execute("UPDATE dispatch SET cancel_requested=1")
        deadline=time.monotonic()+8
        while time.monotonic()<deadline:
            with old.connect() as db:
                if not db.execute("SELECT 1 FROM conversations WHERE state IN ('starting','busy','ready')").fetchone():
                    break
            time.sleep(.1)


if __name__ == "__main__":
    if len(sys.argv)>1:
        with tempfile.TemporaryDirectory() as tmp:
            test(Path(tmp).resolve(),sys.argv[1])
    else:
        test_inventory_failures()
        for preset in ("astra","claude"):
            subprocess.run([sys.executable,"-B",__file__,preset],check=True)
        print("PASS all three restricted profiles, direct-edge receipts, depth, scope, role and replay")
