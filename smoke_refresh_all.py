"""Offline regression: one receipt for a mixed-speed 101-task poll."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid


def check(directory):
    os.environ["AGENT_STATUS_DB"]=str(directory/"test.sqlite")
    import dispatcher as d
    import registry as old
    d.initialize()
    count=101
    for index in range(count):
        task=f"all-{index:03}"
        result=d.create(title=task,brief="fixture",preset="astra",host="mac",folder="/workspace",task_id=task)
        run=result["run_id"]
        path=d.BASE/"fake-host"/run/"snapshot.json"
        path.parent.mkdir(parents=True)
        if index in (0,99):
            os.mkfifo(path)
        else:
            path.write_text(json.dumps(dict(run_id=run,seq=1,session_id=str(uuid.uuid4()),phase="running",
                        observed=time.time(),model="fixture/astra",effort="medium",answer="fixture")))
    cli=str(Path(__file__).resolve().with_name("dispatch"))
    start=time.monotonic()
    poll=json.loads(subprocess.check_output([cli,"refresh"],timeout=2))["poll_id"]
    accepted=time.monotonic()-start
    partial=False
    while time.monotonic()-start<25:
        r=old.poll_result(poll)
        assert len(r["results"])==count
        finished=sum(x["finished"] is not None for x in r["results"])
        partial |= 0<finished<count
        if r["finished"]:
            break
        time.sleep(.04)
    elapsed=time.monotonic()-start
    outcomes=[x["outcome"] for x in r["results"]]
    assert accepted<1 and partial and outcomes.count("verified")==99 and outcomes.count("timeout")==2,outcomes
    assert all(x["attempts"]==1 for x in r["results"])
    # Compute observed peak from recorded start/end intervals.
    from datetime import datetime
    timeline=sorted((datetime.fromisoformat(x[k]),delta) for x in r["results"] for k,delta in (("started",1),("finished",-1)))
    current=peak=0
    for _,delta in timeline:
        current+=delta
        peak=max(current,peak)
    assert 1<peak<=20
    print(f"PASS {count} active cards, one poll, {accepted:.3f}s acceptance, {elapsed:.3f}s total, peak={peak}, partial results, 99 verified and 2 bounded timeouts")


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(Path(temp))
