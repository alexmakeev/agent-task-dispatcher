# Agent Task Dispatcher

A local, single-host task dispatcher that lets a conversational (voice) coordinator agent hand work
to separate coding-agent sessions — **Claude Code**, **Codex** and **Antigravity (`agy`)** — and track
each card from brief to verified result. State lives in one SQLite file; everything is Python 3 stdlib.

Each task or subtask can use a different harness from its parent. For example, Codex can take
the parent task, Claude Code can implement a subtask, and Antigravity can provide a linked
read-only review as a grandchild card. Each card has its own run, session and delivery history.

> Status: personal research prototype, extracted from a working setup. Code comments and many
> CLI messages are in Russian. Not a product; no support or stability guarantees.

## How it fits together

```
 operator (voice) ──► coordinator chat (Antigravity / Codex desktop agent)
                          │  shell: ./dispatch <command>   (or ./dispatch mcp — 13 core tools over stdio)
                          ▼
                 dispatcher.py  ──►  SQLite (tasks, messages, lifecycle, leases, supervisor, …)
                          │
            one private stdio child per card (dialogue.py)
        ┌─────────────────┼──────────────────────┐
   claude -p (stream-json)   codex app-server (JSON-RPC)   agy (stream-json)
        └─ optional: the same Claude flow on a Linux host over a pinned SSH profile
```

The voice part is **not in this repository**: the operator talks to a coordinator agent in an
existing app (Antigravity chat or a Codex desktop/remote session). That agent follows a written
runbook and calls `./dispatch` from a terminal tool. This repository is the dispatcher it calls.

| Area | Module | What it does |
| --- | --- | --- |
| CLI + MCP entrypoint | `dispatcher.py`, `dispatch` | `create`, `read`, `manage`, `refresh`/`result`, `start-dialogue`, `start-work`, `clarify`, `delivery`, `retry`, `redirect`, `lifecycle`, `project`, `lock`/`unlock`, `consult`, `release-*`, `completion`, `supervisor`, `mcp` |
| Harness sessions | `dialogue.py` | Spawns one child per run; read-only text profile vs. write ("work") profile; native session ID persisted **before** the first turn; resume via `--resume` / `thread/resume` / `--conversation` |
| Reading/writing | `dispatcher.py`, `dialogue.py` | Trusted roots per host (`trust-root`), folder leases with owned paths and shared locks, `promote-work` to grant write |
| Task / subtask | `delegation.py`, `dispatcher.py`, `consult.py` | Project-scoped worker cards through depth 2 and separate one-shot cross-family consultations |
| Message delivery contract | `delivery.py` | `saved_local → sent_unconfirmed → received → applied`, receipts, idempotent `--key`, bounded retry |
| Lifecycle | `lifecycle.py` | Card stages (`waiting_clarification`, `result_review`, `error`, archive with reason/evidence) |
| Scheduler / auto-recovery | `supervisor.py` | Singleton (flock) tick every 30 s started by the dispatcher itself, policy `off/observe/act`, stall detection, one resume/recover per incident, idempotent action log |
| Recovery & restart | `restart.py`, `dispatcher.py` | `recovery-check`, `resume-work`, `recover-work`, controlled restart to deliver an edit into a busy session |
| Result gate | `completion.py`, `release.py` | Final manifest → coordinator acceptance → delivery through a pluggable sender; build release gate tied to the current brief revision |
| Legacy status registry | `registry.py`, `check-statuses` | Original poller with cached/fixture modes and an MCP stdio server |
| Approval fixture | `fixture_approval.py` | Signed one-time approval model, test-only |

## Mac vs. remote

* **Mac (primary):** all three executors (`claude`, `astra` = Codex, `neon` = Antigravity) run locally.
* **`linux-remote` (optional):** only the Claude executor, launched over `ssh -F $AGENT_STATUS_REMOTE_SSH_CONFIG linux-remote`
  with `BatchMode` and strict host keys. No other remote transport is implemented here.
* Running a full second dispatcher instance on Linux was prototyped separately and is **not** part of this export.

## Requirements

* Python 3.13 or 3.14. Recovery, restart and supervisor smoke tests require permission to run macOS `/bin/ps`. No third-party Python packages.
* macOS for the full test suite: some guards only accept test databases under `/private/tmp` or `/private/var/folders`.
* For real (non-fixture) runs only: the harness CLIs installed and logged in (see `registry.ADAPTERS` and `dialogue.py` for the expected paths). **The demo and tests below do not need them.**

## Safe local demo (fixtures only, nothing leaves the machine)

```sh
export PYTHONDONTWRITEBYTECODE=1
demo="$(mktemp -d)"
export HOME="$demo"                       # no real harness binaries or ssh config are reachable
export AGENT_STATUS_DB="$demo/demo.sqlite"

./dispatch init
./dispatch availability
echo '{"task_id":"demo-1","title":"Demo task","brief":"Summarise notes.md","preset":"claude","host":"mac","folder":"/workspace/demo"}' \
  | ./dispatch create -
./dispatch start-fixture demo-1           # fake transport, no model call
./dispatch read demo-1
./dispatch lifecycle demo-1
./dispatch supervisor status              # policy is "off" by default
```

`template.json` shows the full card schema. Remove `$demo` afterwards.

## Delegating work from a running session

Run `./dispatch init` to install the additive schema. The coordinator can enable delegation
when creating a local project. This command enables all three presets.

```sh
./dispatch project create demo-team --title "Research" --delegate-depth 2 \
  --delegate-preset astra --delegate-preset claude --delegate-preset neon
```

Start the root with the usual CLI or coordinator MCP `create` operation and its `project_id`.
The root keeps its existing profile. Each child gets a read-only lease and the selected
native dialogue adapter. A worker requests an operation by returning the following as its
entire native turn result. Omit the Markdown fence when sending it.

```text
dispatch-work/v1
{"op":"create","key":"review","title":"Review parser","brief":"Read parser.py and report ambiguities","preset":"claude"}
```

The worker receives the JSON reply on its own session. The dispatcher obtains sender card,
run and session from the private transport. A child can delegate once more if project
policy allows it. Each parent has up to five child cards over its run and two active
children. Replays with an identical key and payload reuse the original card or message.

| Operation | Worker input | Response |
| --- | --- | --- |
| `create` | Stable `key`, `title`, `brief`, `preset`, optional relative `subfolder` | Child card and run IDs, launch or queue state |
| `status` | `peer` set to a direct child ID | Cached card phase, wait reason and latest answer preview |
| `send` | `peer` set to a direct child ID or `parent`, stable `key`, either `text` or a JSON object in `payload` | Addressed card/run IDs, persisted state and message ID when queued |
| `receipt` | Same `peer` and `key`, optional character `offset` | Delivery stage, native session receipt when available, answer page and next offset |

A queued message can have no receipt yet. Claude acknowledges a message UUID, Codex
acknowledges a turn request, and Antigravity associates its reply with the bound conversation.
The dispatcher uses `dialogue.queue_text` (also used by `clarify`) and `delivery.py` for these states.
It records worker operations with their originating native reply so the same session can
resume a pending operation. Project, host, depth, identity and permissions are host-owned.
A worker may select an existing canonical subdirectory inside its own project workspace.

Delegated Claude sessions use plan mode and Read/Grep/Glob. Codex uses a read-only thread
with approvals disabled. The worker disables inherited MCP servers, apps, plugins, hooks and native
subagents. Before its first model turn it checks up to 32 pages of 16 native MCP records.
It accepts an empty inventory or inert records for names explicitly disabled at launch.
Those records must report unsupported authentication, empty tool/resource/template catalogs
and no conflicting runtime or discovery metadata. Incomplete or inconsistent inventories block the turn. Antigravity uses sandboxed plan mode with command, edit, write,
MCP and unsandboxed tools denied. The adapter checks the mode reported by the runtime and
rejects a mismatch. These controls depend on each native harness. This interface does
not establish OS-user isolation or protect a coordinator database independently exposed
to an executor. Keep the coordinator CLI, MCP and database outside untrusted workspaces.

A consultation (`consult.py`) is a single read-only cross-family answer with its existing
depth-one, size, concurrency and timeout limits. Its file request/response broker and
stdio MCP wrapper keep their existing depth checks. A delegated card instead owns a
persistent dispatcher message history and admits further direct-child work within project limits.

## Tests

```sh
./run_tests.sh            # 19 offline smoke tests, temp SQLite each, fake harnesses and fake senders
```

Each test isolates its own database; `run_tests.sh` also points `HOME` at an empty temp directory so
no real harness can be launched. To check an installed Codex app-server separately, run
`python3.14 -B fixtures/probe_codex_inventory.py`. It creates an isolated HOME and project,
configures 17 synthetic MCP entries, and uses the production channel startup through the
inventory check. It reports the CLI version, page and record counts. It sends zero model turns.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `AGENT_STATUS_DB` | `./statuses.sqlite` | SQLite database (materials go to `<db-stem>-files/`) |
| `AGENT_STATUS_PROJECTS_ROOT` | `~/agent-status-projects` | Root for auto-created project folders |
| `AGENT_STATUS_REMOTE_SSH_CONFIG` | `~/.ssh/agent-status-remote.conf` | SSH config with a `linux-remote` host entry |
| `AGENT_STATUS_NOTES_SENDER` | `./senders/send-notes.py` | Delivery script (`--check`, `--file … --caption …`, prints JSON with `message_id`) — not included |
| `DISPATCH_SUPERVISOR_STALL_S` | `1200` | Seconds without progress before a turn is flagged stalled |

## Security notes

* The "work" profile launches harnesses with write access in a registered folder; some profiles use the
  harness's own permission-bypass flags. Read `dialogue.py` before enabling real runs.
* A read-only instruction in a brief is policy, not a sandbox.
* Never point `AGENT_STATUS_DB` at a database you care about while running tests.

## License

[MIT](LICENSE). See [provenance](PROVENANCE.md) for dependency details.
