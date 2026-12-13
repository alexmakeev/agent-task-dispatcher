# Provenance, dependencies and licensing

## Origin of the code

* Every source file in this repository was written in the owner's private workspace between
  2026-12-05 and 2026-12-10 by AI coding agents (Claude Code, Codex, Antigravity) working on the
  owner's instructions. No third-party source code was copied in:
  a search for copyright, license and SPDX headers, and for "adapted from" notes, found none.
* The export is produced by a reproducible script from an explicit allowlist. That script replaced
  local absolute paths, private host names, the owner's name, live card IDs used as defaults and the name of the
  private delivery bot with neutral values or environment variables. The published snapshot also replaces internal
  task references and project labels with examples, and adds documentation, licensing and test fixtures.
* `fixtures/hook-payloads/*` are **synthetic**. They copy only the field names of the Stop-hook
  payloads emitted by the three harnesses; every value is made up.

## Runtime dependencies

| Dependency | Kind | Bundled? | License / terms |
| --- | --- | --- | --- |
| CPython 3.13 / 3.14 standard library | interpreter | no | PSF License |
| `sqlite3` (via Python stdlib) | storage | no | public domain |
| `/bin/ps`, `/bin/sleep`, `/usr/sbin/lsof`, `/usr/bin/ssh` | OS tools invoked by path | no | OS vendor |
| Claude Code CLI (`claude`) | optional executor, real runs only | no | Anthropic commercial terms |
| Codex CLI (`codex app-server`, `codex exec`) | optional executor, real runs only | no | see the OpenAI Codex CLI repository / terms |
| Antigravity CLI (`agy`) | optional executor, real runs only | no | Google terms |

There are no third-party Python packages, no `requirements.txt` and no vendored code.
The tests and the demo run without any harness CLI.

## License of this repository

[MIT](LICENSE).
