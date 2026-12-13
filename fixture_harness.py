"""Synthetic headless executables. No network or real model adapters."""
import json
import sys
import time

preset, scenario, session = sys.argv[1:]
assert not sys.stdin.isatty() and sys.stdin.read()==""  # no prompt channel
if scenario=="hang":
    time.sleep(30)
if scenario in {"auth_missing","needs_sudo","ssh_unknown","eacces"}:
    print(json.dumps({"kind":"adapter_block","reason":scenario,"session_id":session}))
    sys.exit(0)
phase = {"running":"running","waiting":"waiting_for_user","success":"done",
         "denied":"error","cancelled":"cancelled"}[scenario]
answer = {"done":"Синтетическая задача выполнена.","error":"Операция запрещена профилем."}.get(phase)
print(json.dumps({"kind":"task_status","phase":phase,"short_answer":answer,"session_id":session,
                  "actual_model":"fixture/"+preset,"effort":"medium"}))
