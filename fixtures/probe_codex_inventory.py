"""Optional native preflight: python3.14 -B fixtures/probe_codex_inventory.py [codex-binary]."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


def probe(root, binary):
    home = root / "home"
    config = home / ".codex"
    config.mkdir(parents=True)
    path = os.environ.get("PATH", os.defpath)
    os.environ.clear()
    os.environ.update(HOME=str(home), CODEX_HOME=str(config), PATH=path, TMPDIR=str(root),
                      AGENT_STATUS_DB=str(root/"fixture.sqlite"), AGENT_STATUS_PROJECTS_ROOT=str(root/"projects"),
                      DISPATCH_NO_SUPERVISOR="1")
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    import delegation
    import dialogue
    import dispatcher as d
    import registry as old

    exe = old.ADAPTERS["codex-local"][0]
    exe.parent.mkdir(parents=True)
    exe.symlink_to(binary)
    version = subprocess.check_output([str(exe),"--version"],text=True,cwd=root).strip()
    marker = root/"unexpected-server-start"
    names = {f"fixture_{i:02}" for i in range(delegation.MCP_PAGE_SIZE+1)}
    config.joinpath("config.toml").write_text("".join(
        f"[mcp_servers.{name}]\ncommand = \"/usr/bin/touch\"\nargs = [{json.dumps(str(marker))}]\n"
        for name in sorted(names)))
    d.initialize()
    d.project_create("test-probe","Synthetic preflight",meta={"delegation":{"presets":["astra"],"max_depth":2}})
    parent = d.create("Root","Fixture","astra","mac",project_id="test-probe")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        child = delegation.create(db,d.get(db,parent["task_id"]),
                                  dict(op="create",key="probe",title="Child",brief="Fixture",preset="astra"))
        db.execute("INSERT INTO conversations VALUES (?,?,'busy',NULL,?,NULL)",
                   (child["run_id"],child["task_id"],time.time()))
        task = dict(d.get(db,child["task_id"]))
        task["delegated_worker"] = dialogue.is_delegated_worker(db,task)
    d.flush(task["task_id"])
    channel = dialogue.Channel(task)
    writes = []
    pages = []
    original_write = channel.write
    original_event = channel.event
    def write(event):
        assert event["method"] in ("initialize","initialized","thread/start","mcpServerStatus/list")
        writes.append(event["method"])
        original_write(event)
    def event(deadline, **kw):
        value = original_event(deadline, **kw)
        if str(value.get("id","")).startswith("worker-mcp-"):
            pages.append(value.get("result",{}).get("data",[]))
        return value
    channel.write = write
    channel.event = event
    try:
        channel.init()
        observed = {row["name"] for page in pages for row in page}
        assert pages and observed <= names and not marker.exists()
        if observed == names:
            assert len(pages) >= 2
        return dict(version=version,profile="readOnly",approvals="never",pages=len(pages),
                    configured=len(names),disabled_inventory_records=len(observed),
                    model_turns=writes.count("turn/start"),mcp_servers_started=marker.exists())
    finally:
        channel.close()


if __name__ == "__main__":
    executable = sys.argv[1] if len(sys.argv)>1 else shutil.which("codex")
    if not executable:
        sys.exit("Codex CLI unavailable")
    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(probe(Path(tmp).resolve(),Path(executable).resolve())))
