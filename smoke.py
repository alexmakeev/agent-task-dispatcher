"""Two offline smoke runs. Every write goes to a temporary directory."""
import concurrent.futures
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import registry

CLI = [str(Path(__file__).resolve().with_name("check-statuses"))]


def cli(*args):
    process = subprocess.run(CLI + list(args), check=True, text=True, capture_output=True, timeout=3)
    return json.loads(process.stdout)


def until_result(reader, poll_id, on_partial=None):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = reader(poll_id)
        if on_partial:
            on_partial(result)
        if result["finished"]:
            return result
        time.sleep(0.04)
    raise AssertionError("poll did not finish within deadline")


def smoke_cli():
    start = time.monotonic()
    assert cli("submit", "fx-hang", "hang") == {"task_id": "fx-hang", "accepted": True}
    submit_time = time.monotonic() - start
    assert submit_time < 1
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(lambda _: cli("submit", "fx-fast", "fast"), range(4)))
    assert sum(reply["accepted"] for reply in replies) == 1
    for name in registry.FIXTURES.keys() - {"fast", "hang"}:
        cli("submit", f"fx-{name}", name)
    with registry.connect() as db:
        db.execute("UPDATE tasks SET retries=1 WHERE task_id='fx-unreachable'")
    start = time.monotonic()
    poll_id = cli("start", "--mode", "fixture")["poll_id"]
    poll_time = time.monotonic() - start
    assert poll_time < 1
    fast_before_hang = False

    def check_partial(result):
        nonlocal fast_before_hang
        rows = {row["task_id"]: row for row in result["results"]}
        fast_before_hang |= bool(rows["fx-fast"]["finished"] and not rows["fx-hang"]["finished"])

    result = until_result(lambda key: cli("result", key), poll_id, check_partial)
    elapsed = time.monotonic() - start
    rows = {row["task_id"]: row for row in result["results"]}
    assert len(rows) == 10 and fast_before_hang and elapsed < 3
    assert rows["fx-hang"]["outcome"] == "timeout"
    assert rows["fx-unreachable"]["outcome"] == "unreachable"
    assert rows["fx-unreachable"]["attempts"] == 2
    assert rows["fx-malformed"]["outcome"] == "malformed"
    assert rows["fx-malformed"]["latest_verified_phase"] == "queued"
    for name in ("fast", "waiting", "running", "cancelled", "stale", "error"):
        assert rows[f"fx-{name}"]["latest_verified_phase"] == registry.FIXTURES[name]
    before = cli("cached", "fx-fast")[0]["verified_at"]
    cached_poll = cli("start", "fx-fast")["poll_id"]
    assert until_result(lambda key: cli("result", key), cached_poll)["results"][0]["outcome"] == "cached"
    assert cli("cached", "fx-fast")[0]["verified_at"] == before
    session = "11111111-2222-4333-8444-555555555555"
    cli("track", "remote-fixture", "codex-linux-remote", session)
    assert cli("record", "remote-fixture", "done", "2026-01-02T00:00:00Z")["recorded"]
    assert not cli("record", "remote-fixture", "running", "2026-01-01T00:00:00Z")["recorded"]
    assert cli("cached", "remote-fixture")[0]["phase"] == "done"
    exported = subprocess.check_output(CLI + ["export"], text=True)
    assert "| fx-fast |" in exported and "| waiting" in exported
    with registry.connect() as db:
        # Simulate a delayed older fixture finishing after its replacement.
        db.execute("INSERT INTO polls(poll_id,mode,started,deadline) VALUES ('older','fixture',?,?)",
                   (time.time(), time.time() + 2))
        db.execute("INSERT INTO results(poll_id,task_id) VALUES ('older','fx-fast')")
        db.execute("UPDATE tasks SET probe_sequence=999 WHERE task_id='fx-fast'")
        old_poll = db.execute("SELECT * FROM polls WHERE poll_id='older'").fetchone()
        task = db.execute("SELECT * FROM tasks WHERE task_id='fx-fast'").fetchone()
    registry.probe_one(old_poll, task)
    assert cli("cached", "fx-fast")[0]["verified_at"] == before
    print(f"CLI PASS: submit={submit_time:.3f}s start={poll_time:.3f}s all 10={elapsed:.3f}s, "
          "fast before hang, retry, timeout, malformed, cached/export, concurrent dedup, stale event rejected")


def smoke_mcp():
    with subprocess.Popen(CLI + ["mcp"], text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as client:
        def request(method, params=None):
            message = {"jsonrpc": "2.0", "id": method, "method": method, "params": params or {}}
            client.stdin.write(json.dumps(message) + "\n")
            client.stdin.flush()
            return json.loads(client.stdout.readline())["result"]

        def call(name, **args):
            return request("tools/call", {"name": name, "arguments": args})

        def content(reply):
            assert not reply.get("isError")
            return json.loads(reply["content"][0]["text"])

        assert request("initialize", {"protocolVersion": "2025-11-25"})["serverInfo"]["name"] == "agent-status"
        client.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
        client.stdin.flush()
        assert [tool["name"] for tool in request("tools/list")["tools"]] == ["status", "submit"]
        assert call("submit", task_id="blocked", harness="codex-local", mode="live",
                    confirm_live=True, prompt="Fixture marker")["isError"]
        assert content(call("submit", task_id="mcp-fast", harness="fast"))["accepted"]
        poll_id = content(call("status", action="check", mode="fixture", task_ids=["mcp-fast"]))["poll_id"]
        result = until_result(lambda key: content(call("status", action="result", poll_id=key)), poll_id)
        assert result["results"][0]["outcome"] == "verified"
        assert content(call("status", action="list", task_ids=["mcp-fast"]))[0]["phase"] == "done"
        client.stdin.close()
        assert client.wait(timeout=2) == 0
    print("MCP PASS: initialize, tools/list, fixture submit/check/result/list, live rejected")


def fake_launches(temp):
    # Run the same input pipe and event reader against a fake executable.
    fake = temp / "fake-harness"
    fake.write_text(f"""#!{sys.executable}
import json
import sys
assert sys.stdin.read() == "private-fixture-input"
print(json.dumps({{"type": "thread.started", "thread_id": "11111111-2222-4333-8444-555555555555"}}))
print(json.dumps({{"type": "item.completed", "text": "private-fixture-output"}}))
print(json.dumps({{"type": sys.argv[1]}}))
""")
    fake.chmod(0o700)
    registry.ROOT = temp
    original_stdin = sys.stdin
    try:
        for index, (event, expected) in enumerate((("turn.completed", "done"), ("turn.failed", "error"))):
            task_id = f"fake-launch-{index}"
            registry.ADAPTERS["codex-local"] = (fake, (event,))
            # Enqueue through the real submit code, with the detached process replaced
            # by a pipe buffer so the worker can use only the synthetic adapter.
            original_spawn = registry.spawn
            stream = io.BytesIO()

            class Input:
                def __enter__(self):
                    return stream

                def __exit__(self, *_):
                    return None

            from types import SimpleNamespace
            registry.spawn = lambda args, pipe: SimpleNamespace(stdin=Input())
            try:
                assert registry.submit(task_id, "codex-local", "live", "private-fixture-input", True)["accepted"]
            finally:
                registry.spawn = original_spawn
            stream.seek(0)
            sys.stdin = SimpleNamespace(buffer=stream)
            registry.launch_worker(task_id)
            assert registry.cached([task_id])[0]["phase"] == expected
            with registry.connect() as db:
                events = db.execute("SELECT event FROM events WHERE task_id=? ORDER BY seq", (task_id,))
                assert [row["event"] for row in events] == [
                    "accepted", "worker_claimed", "process_started", "harness_terminal_event"]
                archive = "\n".join(db.iterdump())
                assert "private-fixture-input" not in archive and "private-fixture-output" not in archive
    finally:
        sys.stdin = original_stdin
    print("Launcher PASS: two fake subprocesses, success and failure, lifecycle metadata only")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="agent-status-smoke-") as folder:
        registry.DB = Path(folder) / "statuses.sqlite"
        os.environ["AGENT_STATUS_DB"] = str(registry.DB)
        registry.initialize()
        smoke_cli()
        smoke_mcp()
        fake_launches(Path(folder))
