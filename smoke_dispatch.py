"""End-to-end offline checks. No host, harness, service or credential access."""
import concurrent.futures
import json
import copy
import hmac
import uuid

import fixture_approval
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time

CLI = str(Path(__file__).with_name("dispatch").resolve())


def cli(*args, payload=None, ok=True):
    result = subprocess.run([CLI,*args],input=json.dumps(payload) if payload is not None else "",
                            capture_output=True,text=True,timeout=12)
    if not ok:
        assert result.returncode != 0, args
        return
    assert result.returncode==0,(args,result.stderr)
    return json.loads(result.stdout) if result.stdout else None


def poll(key):
    for _ in range(100):
        batch = cli("result",key)
        if batch["finished"]:
            return batch
        time.sleep(.02)
    raise AssertionError("poll hung")


def fresh(*keys):
    return poll(cli("refresh",*keys)["poll_id"])


def template(key,preset="astra"):
    return dict(task_id=key,title=key,brief="Короткий бриф",preset=preset,host="mac",folder="/workspace/demo")


def change(key,action,**fields):
    return cli("manage","-",payload=dict(task_id=key,revision=cli("read",key)["revision"],action=action,**fields))


def smoke(root):
    import registry
    registry.DB = root/"test.sqlite"
    os.environ["AGENT_STATUS_DB"] = str(registry.DB)
    registry.initialize()
    registry.track("original","codex-local","11111111-2222-4333-8444-555555555555")
    before = registry.cached()[0]
    cli("init")
    cli("init")
    assert registry.cached()[0]["session_id"] == before["session_id"]
    assert set(cli("availability")["mac"]) == {"astra", "claude", "neon"}
    assert set(cli("availability")["linux-remote"]) == {"claude"}
    for preset in ("astra", "neon"):
        cli("create", "-", payload=dict(template("unsupported", preset), host="linux-remote"), ok=False)
    assert cli("create", "-", payload=dict(template("remote-claude", "claude"), host="linux-remote"))["accepted"]
    fields=template("unused")
    del fields["task_id"]
    generated=cli("create","-",payload=dict(fields,request_key="stable-request"))
    assert generated["accepted"]
    assert cli("create","-",payload=dict(fields,request_key="stable-request"))["task_id"]==generated["task_id"]
    inp = root/"incoming"
    task = dict(template("large"),source=str(inp/"package"))
    start=time.monotonic()
    first=cli("create","-",payload=task)
    accept=time.monotonic()-start
    assert accept<1 and first["accepted"]
    assert not cli("create","-",payload=task)["accepted"]
    cli("create","-",payload=dict(task,brief="conflict"),ok=False)
    (inp/"package").mkdir(parents=True)
    (inp/"package"/"large.txt").write_bytes(b"synthetic-private-mark\n"*300000)
    cli("fixture","large","running","--input-root",str(inp))
    fresh("large")
    row=cli("read","large")
    assert row["phase"]=="running" and row["actual_model"]=="fixture/astra" and row["staged_hash"]
    directory=Path(row["materials_dir"])
    assert (directory/"materials"/row["staged_hash"]/"package"/"large.txt").stat().st_size>6_000_000
    cli("fixture","large","success")
    fresh("large")
    assert cli("read","large")["last_answer"]=="Синтетическая задача выполнена."
    assert not fresh("large")["results"]
    with sqlite3.connect(registry.DB) as db:
        assert "synthetic-private-mark" not in "\n".join(db.iterdump())

    profile={"harnesses":["astra","claude","neon"],"authenticated":True,"folder_exists":True,
             "readable":True,"writable":True,"available_dependencies":["renderer"]}
    workdir="/workspace/preflight"
    for index,(setting,val,expected) in enumerate([("harnesses",[],"harness_unavailable"),
            ("authenticated",False,"auth_missing"),("folder_exists",False,"folder_missing"),
            ("readable",False,"folder_not_readable"),("writable",False,"folder_not_writable"),
            ("available_dependencies",[],"dependency_missing/renderer")]):
        path=root/"profile.json"
        path.write_text(json.dumps(dict(profile,**{setting:val})))
        cli("fixture-profile","mac",workdir,str(path))
        k=f"preflight-{index}"
        accepted=cli("create","-",payload=dict(template(k),folder=workdir,capabilities=["read","write","renderer"]))
        cli("start-fixture",k)
        for _ in range(40):
            card=cli("read",k)
            if card["launch_state"]=="preflight_blocked":
                break
            time.sleep(.02)
        assert card["blocker"]==expected and card["phase"]=="waiting_for_user"
        assert not card["session_id"] and not card["actual_model"]
        assert not (root/"test-files"/"fake-host"/accepted["run_id"]/"snapshot.json").exists()
    ordinary=dict(template("ordinary-account-task"),folder=workdir)
    cli("create","-",payload=ordinary)
    cli("start-fixture","ordinary-account-task")
    for _ in range(60):
        account_row=cli("read","ordinary-account-task")
        if account_row["phase"]=="done":
            break
    assert account_row["phase"]=="done" and not account_row["request_id"]
    path.write_text(json.dumps(profile))
    cli("fixture-profile","mac",workdir,str(path))
    cli("start-fixture",k)
    for _ in range(60):
        card=cli("read",k)
        if card["phase"]=="done":
            break
    assert card["phase"]=="done" and card["preflight"]=="passed" and not card["blocker"]
    for preset in ("claude","astra","neon"):
        cli("create","-",payload=template(preset,preset))
        cli("fixture",preset,"needs_sudo")
        fresh(preset)
        row=cli("read",preset)
        request=row["request_id"]
        assert row["phase"]=="waiting_for_user" and row["waiting_reason"]=="needs_sudo"
        cli("resume",preset,"obsolete",ok=False)
        poll(cli("resume",preset,request)["poll_id"])
        assert cli("read",preset)["phase"]=="waiting_for_user"
        audit_db=root/"test-files"/"fake-host"/row["run_id"]/"fixture-audit.sqlite"
        scope=dict(host=row["host_ref"],task_id=preset,run_id=row["run_id"],request_id=request)
        now=int(time.time())
        key=os.urandom(32)
        claims=dict(scope,nonce=str(uuid.uuid4()),subject="synthetic-operator",version=1,
                    issued=now,expires=now+45,operation=copy.deepcopy(fixture_approval.OPERATION))
        def signed(data):
            sig=hmac.digest(key,fixture_approval.canonical(data).encode(),"sha256").hex()
            return {"claims":data,"signature":sig}
        def decision(envelope,when=now):
            return fixture_approval.decide(audit_db,key,envelope,scope,when)
        assert decision(signed(claims),now+45)=="expired"
        altered=copy.deepcopy(signed(claims))
        altered["claims"]["operation"]["args"]["service"]="other"
        assert decision(altered)=="invalid_signature"
        assert decision(signed(altered["claims"]))=="scope_mismatch"
        for field in scope:
            assert decision(signed(dict(claims,**{field:"unrelated"})))=="scope_mismatch"
        poll(cli("resume",preset,request)["poll_id"])
        assert cli("read",preset)["phase"]=="waiting_for_user"
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=list(pool.map(decision,[signed(claims),signed(claims)]))
        assert sorted(outcomes)==["replay","synthetic_success"]
        assert decision(signed(dict(claims,nonce=str(uuid.uuid4()))))=="replay"
        with sqlite3.connect(audit_db) as audit:
            assert audit.execute("SELECT event FROM audit WHERE outcome IN ('allowed','synthetic','synthetic_success') ORDER BY rowid").fetchall()==[("decision",),("start",),("outcome",)]
            assert signed(claims)["signature"] not in "\n".join(audit.iterdump())

        poll(cli("resume",preset,request)["poll_id"])
        resumed=cli("read",preset)
        assert resumed["phase"]=="running" and resumed["session_id"]==row["session_id"]
    cli("create","-",payload=template("headless"))
    cli("fixture","headless","hang")
    fresh("headless")
    assert cli("read","headless")["waiting_reason"]=="harness_timeout"
    cli("create","-",payload=template("async"))
    assert cli("start-fixture","async")["accepted"]
    for _ in range(60):
        if cli("read","async")["phase"]=="done":
            break
        time.sleep(.02)
    assert cli("read","async")["actual_model"]=="fixture/astra"
    for reason in ("auth_missing","ssh_unknown","eacces"):
        cli("fixture","neon",reason)
        fresh("neon")
        row=cli("read","neon")
        assert row["waiting_reason"]==reason and not row["request_id"]
        assert row["phase"]==("error" if reason=="eacces" else "waiting_for_user")

    res=change("claude","prepare_cancel")
    cli("manage","-",payload=dict(action="confirm_cancel",task_id="claude",revision=res["revision"],token="bad"),ok=False)
    pending=change("claude","confirm_cancel",token=res["confirmation_token"])
    assert pending["phase"]=="running" and pending["cancel_requested"]
    for _ in range(60):
        if cli("read","claude")["phase"]=="cancelled":
            break
        time.sleep(.02)
    assert cli("read","claude")["phase"]=="cancelled"
    change("astra","edit",title="Новая задача",refs=[dict(kind="url",value="https://example.org")])
    change("astra","close")
    cli("manage","-",payload=dict(task_id="astra",revision=cli("read","astra")["revision"],action="archive"),ok=False)  # без причины — отказ
    change("astra","archive",archive_reason="closed",evidence="smoke: закрытая карточка",author="smoke")
    assert "astra" not in {r["task_id"] for r in cli("read")}
    change("astra", "comment", comment="Архивный комментарий на русском")
    assert cli("comments", "astra")["comments"][0]["body"] == "Архивный комментарий на русском"
    assert change("astra","restore")["phase"]=="closed"
    assert not fresh("astra")["results"]

    keys=[f"batch-{i}" for i in range(20)]
    def make(k):
        cli("create","-",payload=template(k))
        cli("fixture",k,"running")
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(make,keys))
    row=cli("read",keys[-1])
    # Simulate a stuck remote status endpoint; writer process belongs to no task.
    fifo=root/"test-files"/"fake-host"/row["run_id"]/"snapshot.json"
    fifo.unlink()
    os.mkfifo(fifo)
    start=time.monotonic()
    poll_id=cli("refresh",*keys)["poll_id"]
    enqueue=time.monotonic()-start
    partial=False
    while time.monotonic()-start < 5:
        result=cli("result",poll_id)
        count=sum(r["finished"] is not None for r in result["results"])
        partial |= 0<count<20
        if result["finished"]:
            break
    elapsed=time.monotonic()-start
    assert result["finished"] and partial and elapsed<4
    assert sorted(r["outcome"] for r in result["results"])==["timeout"]+["verified"]*19
    assert cli("read",keys[-1])["phase"]=="queued"
    cli("trust-root","relay","/build")
    cli("create","-",payload=dict(template("remote"),host="relay",folder="/build/example"))
    cli("create","-",payload=dict(template("escape"),folder="/workspace/../x"),ok=False)
    with subprocess.Popen([CLI,"mcp"],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as m:
        def req(method,**params):
            m.stdin.write(json.dumps(dict(jsonrpc="2.0",id=1,method=method,params=params))+"\n")
            m.stdin.flush()
            return json.loads(m.stdout.readline())["result"]
        assert req("initialize")["capabilities"]["tools"]=={}
        assert len(req("tools/list")["tools"])==13  # +lifecycle, lifecycle_note (2026-12-07)
        assert not req("tools/call",name="create",arguments=template("mcp")).get("isError")
        assert req("tools/call",name="resume",arguments={"task_id":"mcp","request_id":"x","password":"synthetic"})["isError"]
        m.stdin.close()
        assert m.wait(timeout=2)==0
    for batch in cli("tick"):
        poll(batch["poll_id"])
    assert not cli("tick")   # Same five-minute slot
    history = list((directory/"history").glob("*.json"))
    assert len(history)>=3 and (directory/"status.json").exists() and (directory/"notes.md").exists()
    print(f"PASS migration, staging, lifecycle, typed blocks and resume x3, MCP, 20 probes; accept={accept:.3f}s enqueue={enqueue:.3f}s batch={elapsed:.3f}s")


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as temp:
        smoke(Path(temp))
