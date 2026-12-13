"""Worker requests on the authenticated native dialogue channel."""
import hashlib
import json
import re
import subprocess
import uuid
from pathlib import Path

import dialogue
import dispatcher as d
import registry as old


PREFIX = "dispatch-work/v1\n"


def policy(db, task):
    row = db.execute("SELECT root_path,meta FROM projects WHERE project_id=? AND host=? AND archived=0",
                     (task["project_id"], task["host_ref"])).fetchone()
    if not row or task["host_ref"] != "mac":
        return None
    config = json.loads(row["meta"]).get("delegation")
    if not isinstance(config, dict):
        return None
    presets = config.get("presets")
    depth = config.get("max_depth")
    if (not isinstance(presets, list) or not presets or
            any(not isinstance(p,str) or p not in d.HOST_PRESETS["mac"] for p in presets)
            or type(depth) is not int or not 1 <= depth <= 2):
        return None
    return Path(row["root_path"]), presets, depth


def enabled(db, task):
    return bool(task["project_id"] and policy(db, task))


def check_launch(db, task, actual):
    """Recheck the original grant after a queued launch or a restart."""
    if not task.get("delegated_worker"):
        return
    grant = db.execute("SELECT * FROM work_edges WHERE child_task=? AND child_run=?",
                       (task["task_id"],task["run_id"])).fetchone()
    config = policy(db,task)
    if (not grant or not config or task["harness"] not in config[1] or task["depth"] > config[2]
            or actual != Path(grant["folder"]) or task["harness"] != grant["preset"]
            or not actual.is_relative_to(config[0]) or task.get("trust_mode")
            or task.get("work_profile") or task["write_mode"] != "read_only"):
        raise ValueError("worker launch outside grant")


def codex_command(task, folder):
    """Disable inherited server entries individually. An empty TOML table merges with the user config."""
    argv = [str(old.ADAPTERS["codex-local"][0])]
    for feature in ("apps","plugins","hooks","multi_agent","multi_agent_v2"):
        argv.extend(["--disable",feature])
    try:
        probe = subprocess.run([*argv,"mcp","list","--json"],cwd=folder,stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,check=True,timeout=10)
        servers = json.loads(probe.stdout)
        if not isinstance(servers,list):
            raise ValueError("invalid MCP inventory")
        disabled = set()
        for server in servers:
            name = server["name"]
            if not isinstance(name,str) or not re.fullmatch(r"[A-Za-z0-9_-]+",name):
                raise ValueError("invalid MCP server name")
            argv.extend(["-c",f"mcp_servers.{name}.enabled=false"])
            disabled.add(name)
    except (OSError,subprocess.SubprocessError,ValueError,TypeError,KeyError) as exc:
        raise ValueError("cannot verify delegated Codex MCP configuration") from exc
    task["disabled_mcp_servers"] = frozenset(disabled)
    return [*argv,"--sandbox","read-only","--ask-for-approval","never","app-server","--listen","stdio://"]


MCP_PAGE_SIZE = 16
MCP_MAX_PAGES = 32


def inert_mcp_server(row, disabled):
    if not isinstance(row, dict):
        return False
    name = row.get("name")
    return (isinstance(name, str) and name in disabled
            and row.get("authStatus") == "unsupported"
            and row.get("runtimeStatus", "disabled") == "disabled"
            and row.get("tools") == {} and row.get("resources") == [] and row.get("resourceTemplates") == []
            and all(row.get(field) is None for field in
                    ("toolsError", "serverInfo", "serverCapabilities", "toolListMeta")))


def verify_codex_inventory(channel, deadline):
    """Validate the native thread inventory against the switches actually passed to this process."""
    disabled = channel.task["disabled_mcp_servers"]
    params = {"threadId": channel.session, "limit": MCP_PAGE_SIZE, "detail": "full"}
    cursors = set()
    names = set()
    for number in range(MCP_MAX_PAGES):
        request_id = f"worker-mcp-{number}"
        channel.write({"id": request_id, "method": "mcpServerStatus/list", "params": dict(params)})
        while True:
            reply = channel.event(deadline)
            if reply.get("id") == request_id:
                break
        page = reply.get("result")
        if "error" in reply or not isinstance(page, dict):
            raise ValueError("profile_mismatch")
        rows = page.get("data")
        if not isinstance(rows, list) or len(rows) > MCP_PAGE_SIZE:
            raise ValueError("profile_mismatch")
        for row in rows:
            if not inert_mcp_server(row, disabled) or row["name"] in names:
                raise ValueError("profile_mismatch")
            names.add(row["name"])
        cursor = page.get("nextCursor")
        if cursor is None:
            return
        if not isinstance(cursor, str) or not cursor or len(cursor) > 2048 or cursor in cursors:
            raise ValueError("profile_mismatch")
        cursors.add(cursor)
        params["cursor"] = cursor
    raise ValueError("profile_mismatch")


def instructions(task):
    return ("For a dispatcher operation return exactly dispatch-work/v1 on the first line and one JSON "
            "object on the following line. create needs key,title,brief,preset and an optional read-only "
            "subfolder relative to this workspace. Depth is limited to 2. status needs peer (direct child ID). send needs "
            "peer,key and either text or a JSON object in payload. receipt needs peer,key of your send. Use peer=parent to message your parent. "
            "Use the op field for the operation. The dispatcher replies in this session. "
            f"Your card is {task['task_id']} and run is {task['run_id']}.")


def identity(db, task_id, run_id, session, mid):
    task = d.get(db, task_id)
    if (not session or task["run_id"] != run_id or task["archived"] or task["cancel_requested"]
            or task["phase"] in d.END):
        raise ValueError("inactive worker")
    if not db.execute("""SELECT 1 FROM messages m JOIN conversations c USING(run_id)
                         WHERE m.run_id=? AND m.message_id=? AND m.session=? AND c.session=?
                         AND c.state IN ('busy','ready') AND m.state='delivered'""",
                      (run_id,mid,session,session)).fetchone():
        raise ValueError("worker session mismatch")
    return task


def mapping(req, required, optional=()):
    if not isinstance(req, dict) or not set(required) <= req.keys() <= set(required) | set(optional):
        raise ValueError("invalid worker request fields")


def create(db, task, req):
    mapping(req, ("op","key","title","brief","preset"), ("subfolder",))
    root, presets, max_depth = policy(db, task)
    if task["depth"] >= max_depth or req["preset"] not in presets:
        raise ValueError("delegation depth or preset denied")
    key = d.bounded(req["key"], 256)
    title = d.bounded(req["title"], 256)
    brief = d.bounded(req["brief"], d.BRIEF_LIMIT)
    base = Path(task["folder"])
    if base.resolve(strict=True) != base:
        raise ValueError("parent workspace moved")
    rel = Path(d.bounded(req.get("subfolder","."),2048))
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError("folder outside parent")
    folder = (base / rel).resolve(strict=True)
    if folder != base / rel or not folder.is_relative_to(root) or not folder.is_dir():
        raise ValueError("folder outside authorized scope")
    child = str(uuid.uuid5(uuid.UUID(task["run_id"]), "work/"+key))
    if not db.execute("SELECT 1 FROM work_edges WHERE child_task=?", (child,)).fetchone():
        import consult
        counts = db.execute("""SELECT count(*),count(*) FILTER (WHERE x.archived=0 AND t.phase NOT IN
                               ('done','error','cancelled','closed')) FROM work_edges e
                               JOIN dispatch x ON x.run_id=e.child_run JOIN tasks t ON t.task_id=e.child_task
                               WHERE e.parent_run=?""",(task["run_id"],)).fetchone()
        if counts[0] >= consult.MAX_CONSULTS_PER_TASK or counts[1] >= consult.MAX_CONCURRENT_CONSULTS:
            raise ValueError("work delegation quota exceeded")
    return d.accept_card(db, task_id=child, title=title, brief=brief, preset=req["preset"],
                         host=task["host_ref"], folder=str(folder), source=None, refs=[], capabilities=["read"],
                         project_id=task["project_id"], norm_wm="read_only",
                         norm_op=[], norm_sl=json.loads(task["shared_locks"] or "[]"), allow_dirty=False, parent=task)


def peer_card(db, task, peer):
    if peer == "parent":
        edge = db.execute("SELECT parent_task,parent_run FROM work_edges WHERE child_task=? AND child_run=?",
                          (task["task_id"],task["run_id"])).fetchone()
    else:
        edge = db.execute("SELECT child_task,child_run FROM work_edges WHERE parent_task=? AND parent_run=? AND child_task=?",
                          (task["task_id"],task["run_id"],d.bounded(peer,128))).fetchone()
    if not edge:
        raise ValueError("no direct work relationship")
    peer = d.get(db,edge[0])
    if peer["run_id"] != edge[1] or peer["project_id"] != task["project_id"]:
        raise ValueError("stale work relationship")
    return peer


def operate(db, task, req):
    if not enabled(db,task):
        raise ValueError("project delegation disabled")
    op = req.get("op") if isinstance(req, dict) else None
    if op == "create":
        return create(db,task,req)
    if op == "status":
        mapping(req, ("op","peer"))
        if req["peer"] == "parent":
            raise ValueError("status requires a child")
        peer = peer_card(db,task,req["peer"])
        fields = ("task_id","run_id","harness","phase","waiting_reason","last_answer","archived","verified_at","cancel_requested")
        return {"source":"cache", **{k:peer[k] for k in fields}}
    if op not in ("send","receipt"):
        raise ValueError("unknown worker operation")
    if op == "send":
        body_field = "payload" if "payload" in req else "text"
        mapping(req, ("op","peer","key",body_field))
    else:
        mapping(req, ("op","peer","key"), ("offset",))
    offset = req.get("offset",0)
    if type(offset) is not int or offset < 0:
        raise ValueError("invalid answer offset")
    peer = peer_card(db,task,req["peer"])
    digest = hashlib.sha256(d.bounded(req["key"],256).encode()).hexdigest()
    key = f"work/{task['run_id']}/{digest}"
    if op == "send":
        envelope = {k:task[k] for k in ("task_id","run_id")}
        envelope.update(to_task=peer["task_id"],to_run=peer["run_id"])
        if body_field == "payload":
            if not isinstance(req["payload"],dict):
                raise ValueError("payload requires a JSON object")
            envelope["payload"] = req["payload"]
        else:
            envelope["text"] = d.bounded(req["text"],24000)
        encoded = json.dumps(envelope,ensure_ascii=False,sort_keys=True,allow_nan=False)
        msg = dialogue.queue_text(db,peer,encoded,key)
    else:
        row = db.execute("SELECT message_id FROM messages WHERE run_id=? AND request_key=?",
                         (peer["run_id"],key)).fetchone()
        if not row:
            raise ValueError("unknown worker message")
        msg = dialogue.message_view(db,row[0])
    result = {k:msg[k] for k in ("message_id","stage","receipt","delivered","state","persisted","reason")
              if k in msg}
    result.update(from_task=task["task_id"],from_run=task["run_id"],to_task=peer["task_id"],to_run=peer["run_id"])
    answer = msg.get("answer")
    if answer is not None:
        result["answer"] = answer[offset:offset+2048]
        result["next_offset"] = offset+2048 if offset+2048 < len(answer) else None
    return result


def record(db, task, session, mid, answer):
    if task.get("delegation") and answer.startswith(PREFIX):
        db.execute("INSERT OR IGNORE INTO work_requests VALUES (?,?,?)",(mid,task["run_id"],session))


def drain(task_id, run_id, session):
    with old.connect() as db:
        pending = db.execute("""SELECT r.message_id,m.answer FROM work_requests r JOIN messages m
                                ON m.message_id=r.message_id AND m.run_id=r.run_id
                                WHERE r.run_id=? AND r.session=? ORDER BY m.seq LIMIT 1""",
                             (run_id,session)).fetchone()
    if pending is None:
        return
    mid,answer = pending
    reply_key = "minor-work-reply/"+mid
    try:
        req = json.loads(d.bounded(answer[len(PREFIX):],96*1024))
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            task = identity(db,task_id,run_id,session,mid)
            result = operate(db,task,req)
        if req["op"] == "create":
            child = result["task_id"]
            d.flush(child)
            with old.connect() as db:
                row = d.get(db,child)
            if row["run_id"] != result["run_id"]:
                raise ValueError("child run changed")
            if row["phase"] == "queued" and not row["archived"] and not row["cancel_requested"]:
                try:
                    started = dialogue.start(child,result["run_id"])
                    result["start"] = started["state"]
                except (ValueError,OSError) as exc:
                    result.update(start="not_started",error=str(exc))
            else:
                result["phase"] = row["phase"]
        response = {"ok":True,"result":result}
    except (OSError,ValueError,TypeError,RecursionError) as exc:
        response = {"ok":False,"error":str(exc)[:512]}
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task = identity(db,task_id,run_id,session,mid)
        dialogue.queue_text(db,task,json.dumps(response,ensure_ascii=False),reply_key)
        db.execute("DELETE FROM work_requests WHERE message_id=? AND run_id=?",(mid,run_id))
