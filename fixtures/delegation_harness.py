"""Synthetic native protocols for smoke_delegation. Echo input as a model answer."""
import json
from pathlib import Path
import sys
import uuid


def emit(**event):
    print(json.dumps(event), flush=True)


name = Path(sys.argv[0]).name
session = str(uuid.uuid4())
argv = sys.argv[1:]
if name == "codex" and "mcp" in argv:
    print(json.dumps([{"name":"coordinator","enabled":True},{"name":"disabled_fixture","enabled":False}]))
    sys.exit(0)
if name == "claude" and "--dangerously-skip-permissions" not in argv:
    assert argv[argv.index("--permission-mode")+1] == "plan"
    assert argv[argv.index("--tools")+1] == "Read,Grep,Glob"
    assert {"--safe-mode","--strict-mcp-config","--restricted"} <= set(argv)
if name == "agy":
    assert "--sandbox" in argv and "--dangerously-skip-permissions" not in argv
    assert argv[argv.index("--mode")+1] == "plan"
    settings = json.loads(argv[argv.index("--settings")+1])
    assert settings["allowNonWorkspaceAccess"] is False
    assert {"command(*)","edit_file(*)","write_file(*)","mcp(*)","unsandboxed(*)"} <= set(settings["permissions"]["deny"])

for line in sys.stdin:
    event = json.loads(line)
    if name == "claude":
        session = event["session_id"]
        emit(type="system",subtype="init",session_id=session,permissionMode="plan")
        emit(type="user",uuid=event["uuid"],session_id=session)
        emit(type="result",subtype="success",session_id=session,result=event["message"]["content"][0]["text"])
    elif name == "agy":
        emit(event="init",conversation_id=session,init={"permission_mode":"plan"})
        emit(event="result",result=dict(status="SUCCESS",conversation_id=session,
                                         response=event["message"]["content"]))
    elif event["method"] == "initialize":
        emit(id=event["id"],result={})
    elif event["method"] == "thread/start":
        sandbox = event["params"]["sandbox"]
        if event["params"]["ephemeral"]:
            assert "mcp_servers.coordinator.enabled=false" in argv
            assert {"plugins","hooks","apps","multi_agent","multi_agent_v2"} <= set(argv)
            assert sandbox=="read-only" and argv[argv.index("--sandbox")+1]=="read-only"
            assert event["params"]["approvalPolicy"]=="never" and argv[argv.index("--ask-for-approval")+1]=="never"
        emit(id=event["id"],result=dict(sandbox={"type":"readOnly" if sandbox=="read-only" else "workspaceWrite"},
                                         approvalPolicy="never",thread=dict(id=session,ephemeral=event["params"]["ephemeral"]),
                                         model=event["params"]["model"]))
    elif event["method"] == "mcpServerStatus/list":
        assert event["params"]["threadId"]==session
        cursor = event["params"].get("cursor")
        assert event["params"]["detail"] == "full" and cursor in (None,"second")
        row = {"name":"coordinator" if cursor is None else "disabled_fixture",
               "runtimeStatus":"disabled","authStatus":"unsupported",
               "tools":{},"resources":[],"resourceTemplates":[]}
        assert f"mcp_servers.{row['name']}.enabled=false" in argv
        emit(id=event["id"],result={"data":[row],"nextCursor":"second" if cursor is None else None})
        inventory_done = cursor == "second"
    elif event["method"] == "turn/start":
        if "--sandbox" in argv:
            assert inventory_done
        turn = str(uuid.uuid4())
        emit(id=event["id"],result=dict(turn=dict(id=turn)))
        emit(method="item/completed",params=dict(threadId=session,turnId=turn,
             item=dict(type="agentMessage",text=event["params"]["input"][0]["text"])))
        emit(method="turn/completed",params=dict(threadId=session,turn=dict(id=turn,status="completed")))
