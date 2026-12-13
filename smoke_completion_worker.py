"""Сквозная проверка интеграции: настоящий dialogue.work() + поддельный Claude stream-json.
Ход 1 без манифеста → ничего; ход 2 исполнитель пишет манифест → воркер регистрирует; ход 3 (новая правка, манифест тот же) →
duplicate; Stop-хук той же сессии → duplicate (хук и воркер не создают дублей); приёмка запрещена, т.к. после результата пришла правка.
Запуск: python3 -B smoke_completion_worker.py (только в копии с применёнными integration/*.patch)
"""
import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
root = Path(tempfile.mkdtemp(prefix="completion-worker-")).resolve()
os.environ["AGENT_STATUS_DB"] = str(root / "test.sqlite")
sys.path.insert(0, str(HERE))
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import registry as old  # noqa: E402
import completion as c  # noqa: E402

d.initialize()
with old.connect() as db:
    db.execute("INSERT INTO roots VALUES ('mac',?)", (str(root),))
fake = root / "fake.py"
fake.write_text(f"""
import sys, json, time, os
sys.path.insert(0, {str(HERE)!r})
import completion
task, session = sys.argv[1:]
for line in sys.stdin:
    e = json.loads(line)
    text = e['message']['content'][0]['text']
    print(json.dumps(dict(type='system', subtype='init', session_id=session)), flush=True)
    print(json.dumps(dict(type='user', uuid=e['uuid'], session_id=session)), flush=True)
    if text == 'drop':
        break
    if text == 'finish':
        art = os.path.join({str(root)!r}, 'result.md'); open(art, 'w').write('итог')
        m = completion.skeleton(task); m.pop('_write_to'); m.pop('_rules')
        m.update(summary='Готово: отчёт в result.md', artifacts=[dict(path=art, kind='report')])
        p = completion.manifest_path(task); p.parent.mkdir(parents=True, exist_ok=True); p.write_text(json.dumps(m, ensure_ascii=False))
    print(json.dumps(dict(type='result', subtype='success', session_id=session, result='ok:' + text)), flush=True)
""")
T = "worker-card"
t = d.create(T, "Сделай отчёт", "claude", "mac", str(root), task_id=T)
with patch.object(subprocess, "Popen", return_value=SimpleNamespace()):
    dialogue.start(T, t["run_id"])


def wait_answers(n):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        with old.connect() as db:
            k = db.execute("SELECT count(*) FROM messages WHERE run_id=? AND state='delivered'", (t["run_id"],)).fetchone()[0]
        if k >= n:
            time.sleep(.3)  # регистрация идёт сразу после записи ответа
            return
        time.sleep(.05)
    raise AssertionError(f"нет {n} ответов")


def clar(text, key):
    with old.connect() as db:
        dialogue.persist(db, d.get(db, T), key, text, None)


with patch.object(dialogue, "command", return_value=([sys.executable, str(fake), T, t["run_id"]], str(root))), \
        concurrent.futures.ThreadPoolExecutor(1) as pool:
    w = pool.submit(dialogue.work, T, t["run_id"])
    wait_answers(1)  # @initial: «Сделай отчёт» — конец хода без манифеста
    assert c.card_status(T)["results"] == [], c.card_status(T)
    clar("finish", "finish")
    wait_answers(2)
    st = c.card_status(T)
    assert len(st["results"]) == 1 and st["results"][0]["source"] == "worker:claude" and st["results"][0]["result_status"] == "registered", st
    clar("again", "again")
    wait_answers(3)
    st = c.card_status(T)
    assert len(st["results"]) == 1 and [e["outcome"] for e in st["events"]] == ["registered", "duplicate_manifest"], st
    clar("drop", "drop")
    w.result(timeout=10)

with old.connect() as db:
    session = db.execute("SELECT session FROM conversations WHERE run_id=?", (t["run_id"],)).fetchone()[0]
r = subprocess.run([sys.executable, "-B", str(HERE / "completion.py"), "hook", "claude"],
                   input=json.dumps(dict(session_id=session, prompt_id="p3", hook_event_name="Stop", stop_hook_active=False)),
                   capture_output=True, text=True, env={**os.environ, "AGENT_STATUS_COMPLETION_HOOK_LOG": str(root / "hook.log")})
assert r.returncode == 0 and json.loads((root / "hook.log").read_text())["outcome"] == "duplicate_manifest", (r.stderr, (root / "hook.log").read_text())
entry = c.card_status(T)["results"][0]["entry"]
try:
    c.accept(entry, "accepted", "QA", "Координатор")
    raise AssertionError("приёмка устаревшего результата прошла")
except ValueError as e:
    assert "изменилась версия брифа" in str(e), e
err = (d.path_for(T) / "worker-error.log")
assert not err.exists() or "completion_register_failed" not in err.read_text()
print(json.dumps(dict(ok=True, worker_events=c.card_status(T)["events"], db=str(root / "test.sqlite")), ensure_ascii=False))
