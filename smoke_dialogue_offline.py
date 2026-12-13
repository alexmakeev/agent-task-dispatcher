"""Exercise MCP clarification, malformed identities and lost replies without any real model."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

from types import SimpleNamespace


def test(root):
    os.environ["AGENT_STATUS_DB"]=str(root/"test.sqlite")
    import dispatcher as d
    import dialogue
    import registry as old
    d.initialize()
    # Notifications may race ahead of the turn/start response on the private RPC stream.
    session="thread-A"
    early=[
        {"method":"item/completed","params":{"threadId":session,"turnId":"t","item":{"type":"agentMessage","text":"mine"}}},
        {"method":"item/completed","params":{"threadId":"other","turnId":"t","item":{"type":"agentMessage","text":"foreign"}}},
        {"method":"turn/completed","params":{"threadId":session,"turn":{"id":"t","status":"completed"}}},
        {"id":"m","result":{"turn":{"id":"t"}}}]
    ch=dialogue.Channel.__new__(dialogue.Channel)
    ch.session=session
    ch.write=lambda event: None
    ch.event=lambda _, **kw: early.pop(0)  # tick= с 2026-12-07 (доставка внутри хода)
    ch.mark=lambda mid,state: None
    assert ch.astra_turn("m","request")=="mine"

    with old.connect() as db:
        db.execute("INSERT INTO roots VALUES ('mac',?)",(str(root),))
    fake=root/"fake.py"
    fake.write_text("""
import sys,json,time
mode,session=sys.argv[1:]
for line in sys.stdin:
    e=json.loads(line)
    text=e['message']['content'][0]['text']
    print(json.dumps(dict(type='system',subtype='init',session_id=session)),flush=True)
    print(json.dumps(dict(type='user',uuid=e['uuid'],session_id=session)),flush=True)
    time.sleep(.12)
    if text=='drop':
        break
    print(json.dumps(dict(type='result',subtype='success',session_id=session if mode!='wrong' else '0'*36,result=text)),flush=True)
""")
    with subprocess.Popen(d.SELF+["mcp"],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as m:
        def rpc(name,**args):
            m.stdin.write(json.dumps(dict(jsonrpc="2.0",id=1,method="tools/call",params=dict(name=name,arguments=args)))+"\n")
            m.stdin.flush()
            result=json.loads(m.stdout.readline())["result"]
            if result.get("isError"):
                raise ValueError("rejected")
            return json.loads(result["content"][0]["text"])
        def wait(task,state):
            end=time.monotonic()+6
            while time.monotonic()<end:
                result=rpc("dialogue",task_id=task)
                if result["messages"][-1]["state"]==state:
                    return result
                time.sleep(.03)
            raise AssertionError((task,state,result))
        for key,mode in [("good","ok"),("wrong","wrong")]:
            t=rpc("create",task_id=key,title=key,brief="hello",host="mac",folder=str(root),preset="claude")
            assert rpc("clarify",task_id=key,text="noop")["state"]=="unsupported"
            with patch.object(subprocess,"Popen",return_value=SimpleNamespace()):
                dialogue.start(key,t["run_id"])
            with patch.object(dialogue,"command",return_value=([sys.executable,str(fake),mode,t["run_id"]],str(root))), concurrent.futures.ThreadPoolExecutor(1) as pool:
                work=pool.submit(dialogue.work,key,t["run_id"])
                if mode=="wrong":
                    r=wait(key,"failed")
                    assert not r["messages"][0]["answer"]
                else:
                    text='«ёж» "quoted"\r\n$(touch never) ; --flag'
                    a=rpc("clarify",task_id=key,text=text,request_key="one")
                    assert a["persisted"] and a["processing"]=="pending"
                    assert rpc("clarify",task_id=key,text=text,request_key="one")["message_id"]==a["message_id"]
                    try:
                        rpc("clarify",task_id=key,text="changed",request_key="one")
                        raise AssertionError("conflicting key accepted")
                    except ValueError:
                        pass
                    r=wait(key,"delivered")
                    assert len(r["messages"])==2 and r["messages"][1]["answer"]==text
                    assert not (root/"never").exists()
                    rpc("clarify",task_id=key,text="drop")
                    failed=wait(key,"failed")["messages"][-1]
                    assert failed["transport"]=="accepted" and failed["processing"]=="failed"
                work.result(timeout=6)
            assert dialogue.start(key,t["run_id"])["created"] is False
        stale=rpc("create",task_id="lost",title="lost",brief="test",host="mac",folder=str(root),preset="claude")
        with patch.object(subprocess,"Popen",return_value=SimpleNamespace()):
            dialogue.start("lost",stale["run_id"])
        with old.connect() as db:
            db.execute("UPDATE conversations SET heartbeat=? WHERE run_id=?",(time.time()-100,stale["run_id"]))
        pid=rpc("refresh",task_ids=["lost"])["poll_id"]
        for _ in range(100):
            result=rpc("result",poll_id=pid)
            if result["finished"]:
                break
            time.sleep(.03)
        assert result["results"][0]["outcome"]=="channel_closed"
        assert rpc("read",task_id="lost")["phase"]=="error"
        assert json.loads((d.path_for("lost")/"status.json").read_text())["last_probe"]=="channel_closed"
        m.stdin.close()
        assert m.wait(timeout=2)==0
    print("PASS MCP plain text, pending FIFO, exact replay, mismatched session rejected, accepted vs lost reply, no relaunch")


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as tmp:
        test(Path(tmp).resolve())
