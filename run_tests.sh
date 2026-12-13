#!/bin/sh
# Offline test suite. Each test uses its own temporary SQLite and fake harnesses/senders.
# HOME is pointed at an empty temp dir so no real claude/codex/agy binary or ssh config can be reached.
set -u
cd "$(dirname "$0")"
PY="${PYTHON:-python3}"
export PYTHONDONTWRITEBYTECODE=1
fake_home="$(mktemp -d)"
trap 'rm -rf "$fake_home"' EXIT
pass=0; fail=0; failed=""
for t in smoke*.py; do
  start=$(date +%s)
  if HOME="$fake_home" PATH="/usr/bin:/bin:$(dirname "$(command -v "$PY")")" "$PY" -B "$t" >"$fake_home/$t.log" 2>&1; then
    pass=$((pass+1)); echo "PASS $t ($(( $(date +%s)-start ))s)"
  else
    fail=$((fail+1)); failed="$failed $t"; echo "FAIL $t"; tail -n 15 "$fake_home/$t.log" | sed 's/^/    /'
  fi
done
echo "passed=$pass failed=$fail${failed:+ ($failed )}"
[ "$fail" -eq 0 ]
