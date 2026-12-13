"""Воспроизведение инцидента APK 1.2.0 и проверка шлюза выдачи (2026-12-07). Изолированная SQLite, поддельный отправитель.

Сценарий: старая APK готова и прошла QA → сохранена новая существенная правка → исполнитель занят ходом →
координатор пытается отправить старую APK → отправка заблокирована, сборка внутренняя, блокеры конкретные.
Запуск: python3 -B smoke_release.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="release-smoke-")).resolve()
DB = ROOT / "test.sqlite"
SENT = ROOT / "sent.jsonl"
FAKE = ROOT / "fake-sender.py"
FAKE.write_text(f"#!/usr/bin/env python3\nimport sys,json\nopen({str(SENT)!r},'a').write(json.dumps(sys.argv[1:])+'\\n')\n"
                "print(json.dumps({'ok':True,'message_id':9999}))\n")
FAKE.chmod(0o700)
ENV = {**os.environ, "AGENT_STATUS_DB": str(DB), "AGENT_STATUS_RELEASE_SENDER": str(FAKE)}
os.environ.update(AGENT_STATUS_DB=str(DB))
HERE = Path(__file__).resolve().parent
CLI = str(HERE / "dispatch")
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402

assert str(old.DB).startswith(str(ROOT))
d.initialize()


def cli(*args, payload=None, rc=0):
    r = subprocess.run([CLI, *args], input=json.dumps(payload, ensure_ascii=False) if payload is not None else "",
                       capture_output=True, text=True, env=ENV, timeout=60)
    assert r.returncode == rc, (args, r.returncode, r.stdout[-500:], r.stderr[-500:])
    return json.loads(r.stdout) if r.stdout.strip() else None


def sent():
    return SENT.read_text().splitlines() if SENT.exists() else []


T = "bench"
d.create("bench", "Собери APK по брифу.", "claude", "mac", "/workspace/demo", task_id=T)
with old.connect() as db:
    run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (T,)).fetchone()[0]
    db.execute("INSERT INTO conversations VALUES (?,?,'ready','sess',?,NULL)", (run, T, time.time()))
    db.execute("UPDATE tasks SET adapter='dialogue',phase='waiting_for_user' WHERE task_id=?", (T,))
    task = d.get(db, T)
    for key in ("@initial", "storage-v1"):
        m = dialogue.persist(db, task, key, "Собери APK по брифу." if key == "@initial" else "требование " + key, "sess")  # @initial = dispatch.brief
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))

old_apk = ROOT / "bench-1.2.0.apk"
old_apk.write_bytes(b"APK 1.2.0 built for brief v1")
v1 = cli("release-status", T)["brief_version"]
assert not v1["undelivered"]

# QA координатора по старой сборке и версии v1 — до правки отправка была бы допустима
qa = cli("release-qa", "-", payload=dict(task_id=T, file=str(old_apk), method="mynotes:file", verdict="pass",
                                          report="QA на эмуляторе по брифу v1", author="Координатор", brief_hash=v1["hash"]))
assert qa["verdict"] == "pass"

# Исполнитель занят длинным ходом; оператор отклоняет и даёт существенную правку — она СОХРАНЕНА в буфер, но не доставлена
with old.connect() as db:
    task = d.get(db, T)
    long_turn = dialogue.persist(db, task, "batch-sequential-warmup", "длинная работа", "sess")
    db.execute("UPDATE messages SET state='accepted',acknowledged=1 WHERE message_id=?", (long_turn["message_id"],))
    db.execute("UPDATE conversations SET state='busy' WHERE run_id=?", (run,))
    db.execute("UPDATE tasks SET phase='running' WHERE task_id=?", (T,))
    dialogue.persist(db, task, "rejected-apk-final-acceptance", "СРОЧНО: APK отклонена, нужен один экран «Запустить»", "sess")

# === Воспроизведение: старая APK готова, новая правка сохранена, исполнитель занят → старая отправка ЗАБЛОКИРОВАНА
r = cli("release-send", "-", payload=dict(task_id=T, file=str(old_apk), method="mynotes:file", caption="1.2.0", author="Координатор"), rc=3)
assert r["status"] == "blocked_internal" and r["note"].startswith("сборка остаётся внутренней"), r
text = " | ".join(r["blockers"])
assert "существенная правка после QA" in text and "rejected-apk-final-acceptance" in text, text
assert "не подтверждено получение исполнителем: rejected-apk-final-acceptance (pending" in text, text
assert "буфер не доставка" in text
assert sent() == [], "отправитель не вызывался"

# QA «по устаревшей версии» отклоняется (гонка: правка пришла во время QA)
r = subprocess.run([CLI, "release-qa", "-"], input=json.dumps(dict(task_id=T, file=str(old_apk), method="mynotes:file", verdict="pass",
                   report="повторный QA", author="Координатор", brief_hash=v1["hash"])), capture_output=True, text=True, env=ENV)
assert r.returncode != 0 and "не по последней версии брифа" in r.stderr, r.stderr

# Правка доставлена исполнителю (Terra подтвердила квитанцию сессии) — старая сборка всё равно не допускается: версия другая
with old.connect() as db:
    db.execute("UPDATE messages SET state='delivered',answer='ok' WHERE run_id=? AND state IN ('accepted','pending')", (run,))
    db.execute("UPDATE conversations SET state='ready' WHERE run_id=?", (run,))
r = cli("release-send", "-", payload=dict(task_id=T, file=str(old_apk), method="mynotes:file", caption="1.2.0", author="Координатор"), rc=3)
assert "допуск этой сборки отменён" in r["blockers"][0] and len(r["blockers"]) == 2 and "собран раньше последней правки" in r["blockers"][1], r["blockers"]
assert sent() == []

# Новая сборка без QA — блок; с QA, но другой способ выдачи — блок
new_apk = ROOT / "bench-1.3.0.apk"
new_apk.write_bytes(b"APK 1.3.0 built for brief v2")
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="1.3.0", author="Координатор"), rc=3)
assert any("нет QA координатора" in b for b in r["blockers"]), r["blockers"]
v2 = cli("release-status", T)["brief_version"]
assert v2["hash"] != v1["hash"] and not v2["undelivered"]
cli("release-qa", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", verdict="pass",
                                     report="QA 1.3.0 по брифу v2, способ — файл в delivery channel", author="Координатор", brief_hash=v2["hash"]))
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="telegram:link", caption="1.3.0", author="Координатор"), rc=3)
assert any("неизвестный способ выдачи" in b or "не совпадает" in b for b in r["blockers"]), r["blockers"]

# Мелкая правка (minor-*) не отменяет допуск; существенная — отменяет
with old.connect() as db:
    m = dialogue.persist(db, d.get(db, T), "minor-typo-caption", "опечатка в подписи", "sess")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="1.3.0", author="Координатор"))
assert r["status"] == "sent" and len(sent()) == 1 and json.loads(sent()[0])[:2] == ["--file", str(new_apk)], (r, sent())

# Подмена файла после QA (тот же путь, другие байты) — блок
new_apk.write_bytes(b"APK 1.3.0 rebuilt silently")
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="1.3.0", author="Координатор"), rc=3)
assert any("нет QA координатора" in b for b in r["blockers"]) and len(sent()) == 1

# Журнал: все попытки записаны, допуск старой QA снят
st = cli("release-status", T)
assert [x["status"] for x in st["releases"]] == ["blocked_internal", "blocked_internal", "blocked_internal", "blocked_internal", "sent", "blocked_internal"], st["releases"]
assert st["qa"][0]["admitted"] is False

# Попытка без итога (процесс оборвался во время отправки) блокирует любую следующую выдачу до ручной сверки
with old.connect() as db:
    db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                  VALUES (?,?,?,?,?,'sending',NULL,NULL,'[]',NULL,'test')""", (T, time.time(), "x", "f" * 64, "mynotes:file"))
    open_entry = db.execute("SELECT MAX(entry) FROM release_log").fetchone()[0]
new_apk.write_bytes(b"APK 1.3.1")
v3 = cli("release-status", T)["brief_version"]
cli("release-qa", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", verdict="pass", report="QA 1.3.1", author="Координатор", brief_hash=v3["hash"]))
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="1.3.1", author="Координатор"), rc=3)
assert any(f"попытка выдачи #{open_entry}" in b for b in r["blockers"]) and len(sent()) == 1, r["blockers"]
cli("release-resolve", "-", payload=dict(task_id=T, entry=open_entry, outcome="not_sent", receipt="в delivery channel нет", author="Координатор"))

# Правка пришла во время отправки: выдача состоялась, но помечена sent_superseded (код 3), а не «успех»
LATE = ROOT / "late-sender.py"
LATE.write_text(f"#!/usr/bin/env python3\nimport subprocess,json\nsubprocess.run([{CLI!r},'clarify',{T!r},'--key','late-fix','поздняя правка'],check=True,capture_output=True)\n"
                "open(" + repr(str(SENT)) + ",'a').write('late\\n')\nprint(json.dumps({'ok':True,'message_id':4242}))\n")
LATE.chmod(0o700)
r = subprocess.run([CLI, "release-send", "-"], input=json.dumps(dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="1.3.1", author="Координатор")),
                   capture_output=True, text=True, env={**ENV, "AGENT_STATUS_RELEASE_SENDER": str(LATE)}, timeout=60)
out = json.loads(r.stdout)
assert r.returncode == 3 and out["status"] == "sent_superseded" and "во время отправки" in out["blockers"][0], (r.returncode, out)

# Исход отправки: неизвестен → попытка открыта (sending), повтор заблокирован до release-resolve; подтверждённый сбой → send_failed
def _sender(name, code):
    p = ROOT / f"{name}.py"
    p.write_text(f"#!/usr/bin/env python3\nimport sys\nopen({str(SENT)!r},'a').write('{name}\\n')\n" + code)
    p.chmod(0o700)
    return str(p)
fresh_apk = ROOT / "bench-1.3.2.apk"
fresh_apk.write_bytes(b"apk 1.3.2 after late-fix")
with old.connect() as db:
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE run_id=? AND answer IS NULL", (run,))
for name, code, expect in (("unconfirmed", "print('Отправка не подтверждена: таймаут', file=sys.stderr); sys.exit(1)\n", "sending"),
                           ("noid", "print('{\"ok\": true}')\n", "sending")):
    v = cli("release-status", T)
    cli("release-qa", "-", payload=dict(task_id=T, file=str(fresh_apk), method="mynotes:file", verdict="pass", report="QA", author="Координатор",
                                         brief_hash=v["brief_version"]["hash"]))
    n0 = len(sent())
    r = subprocess.run([CLI, "release-send", "-"], input=json.dumps(dict(task_id=T, file=str(fresh_apk), method="mynotes:file", caption="x", author="Координатор")),
                       capture_output=True, text=True, env={**ENV, "AGENT_STATUS_RELEASE_SENDER": _sender(name, code)}, timeout=60)
    out = json.loads(r.stdout)
    assert r.returncode == 3 and out["status"] == expect and "release-resolve" in out["blockers"][0], (name, r.returncode, out)
    r2 = cli("release-send", "-", payload=dict(task_id=T, file=str(fresh_apk), method="mynotes:file", caption="x", author="Координатор"), rc=3)
    assert any(f"попытка выдачи #{out['entry']}" in b for b in r2["blockers"]) and len(sent()) == n0 + 1, r2   # без слепого повтора
    cli("release-resolve", "-", payload=dict(task_id=T, entry=out["entry"], outcome="not_sent", receipt="сверено: в delivery channel нет", author="Координатор"))
v = cli("release-status", T)
cli("release-qa", "-", payload=dict(task_id=T, file=str(fresh_apk), method="mynotes:file", verdict="pass", report="QA", author="Координатор", brief_hash=v["brief_version"]["hash"]))
r = subprocess.run([CLI, "release-send", "-"], input=json.dumps(dict(task_id=T, file=str(fresh_apk), method="mynotes:file", caption="x", author="Координатор")),
                   capture_output=True, text=True, env={**ENV, "AGENT_STATUS_RELEASE_SENDER": _sender("notsent", "print('Ничего не отправлено: SSH-туннель недоступен', file=sys.stderr); sys.exit(1)\n")}, timeout=60)
out = json.loads(r.stdout)
assert out["status"] == "send_failed" and "ничего не ушло" in out["blockers"][0], out

# Бриф изменён через manage edit после старта и не передан — блок; пустая версия брифа — блок
with old.connect() as db:
    db.execute("UPDATE dispatch SET brief='новый бриф' WHERE task_id=?", (T,))
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE run_id=? AND answer IS NULL", (run,))
r = cli("release-send", "-", payload=dict(task_id=T, file=str(new_apk), method="mynotes:file", caption="x", author="Координатор"), rc=3)
assert any("manage edit" in b for b in r["blockers"]), r["blockers"]
d.create("empty", "бриф", "claude", "mac", "/workspace/empty", task_id="empty")
r = cli("release-send", "-", payload=dict(task_id="empty", file=str(new_apk), method="mynotes:file", caption="x", author="Координатор"), rc=3)
assert any("пустая версия брифа" in b for b in r["blockers"]), r["blockers"]

# Отдельная выдача файлов из уже выданного архива (случай проекта 4303): mtime отдельного файла старше правки,
# но файл побайтно входит в выданный по текущей ревизии ZIP — блок mtime снимается с доказательством; повторы не выдаются
import zipfile  # noqa: E402
Z = "zipcard"
d.create("zipcard", "Три макета.", "claude", "mac", "/workspace/zip", task_id=Z)
with old.connect() as db:
    zrun = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (Z,)).fetchone()[0]
    db.execute("INSERT INTO conversations VALUES (?,?,'ready','zs',?,NULL)", (zrun, Z, time.time()))
    m = dialogue.persist(db, d.get(db, Z), "@initial", "Три макета.", "zs")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
parts = {n: ROOT / "zipcard" / n for n in ("01-a.html", "02-b.html", "03-c.html")}
for n, f in parts.items():
    f.parent.mkdir(exist_ok=True); f.write_text("макет " + n)
old_t = time.time() - 600
for f in parts.values():
    os.utime(f, (old_t, old_t))                                      # собраны ДО правки
outsider = ROOT / "zipcard" / "04-not-in-zip.html"; outsider.write_text("не в архиве"); os.utime(outsider, (old_t, old_t))
with old.connect() as db:                                           # правка после сборки частей, ход завершён
    m = dialogue.persist(db, d.get(db, Z), "fix:resume", "сверь и заверши", "zs")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='готово' WHERE message_id=?", (m["message_id"],))
zf = ROOT / "zipcard" / "all.zip"
with zipfile.ZipFile(zf, "w") as z:
    for n, f in parts.items():
        z.write(f, n)
zv = cli("release-status", Z)["brief_version"]
def qa_send(f, rc=0):
    cli("release-qa", "-", payload=dict(task_id=Z, file=str(f), method="mynotes:file", verdict="pass", report="QA", author="Координатор", brief_hash=zv["hash"]))
    return cli("release-send", "-", payload=dict(task_id=Z, file=str(f), method="mynotes:file", caption=f.name, author="Координатор"), rc=rc)
r = cli("release-send", "-", payload=dict(task_id=Z, file=str(parts["01-a.html"]), method="mynotes:file", caption="a", author="Координатор"), rc=3)
assert any("раньше последней правки" in b for b in r["blockers"]) or any("нет QA" in b for b in r["blockers"]), r   # до выдачи архива — блок
r = qa_send(parts["01-a.html"], rc=3)
assert any("раньше последней правки" in b for b in r["blockers"]), r                                            # архив ещё не выдан
assert qa_send(zf)["status"] == "sent"
n0 = len(sent())
r = qa_send(parts["01-a.html"])
assert r["status"] == "sent" and r["evidence"]["member"] == "01-a.html" and r["evidence"]["archive_sha256"], r
with old.connect() as db:
    assert db.execute("SELECT evidence FROM release_log WHERE entry=?", (r["entry"],)).fetchone()[0]
assert os.stat(parts["01-a.html"]).st_mtime == old_t                                                            # время не подделано
r = cli("release-send", "-", payload=dict(task_id=Z, file=str(parts["01-a.html"]), method="mynotes:file", caption="a", author="Координатор"), rc=3)
assert any("уже выдан" in b for b in r["blockers"]), r                                                         # идемпотентно
r = cli("release-send", "-", payload=dict(task_id=Z, file=str(zf), method="mynotes:file", caption="zip", author="Координатор"), rc=3)
assert any("уже выдан" in b for b in r["blockers"]), r                                                         # архив повторно не уходит
r = qa_send(outsider, rc=3)
assert any("раньше последней правки" in b for b in r["blockers"]), r                                           # не в архиве — блок остаётся
assert len(sent()) == n0 + 1

# Новая итерация брифа после выдачи архива: обычная выдача отдельного файла блокируется (не текущая ревизия);
# release-reissue — байты из ранее выданного архива по ЕГО версии, по явному запросу, без подмены текущей ревизии
zip_entry = next(e for e in cli("release-status", Z)["releases"] if e["file_sha256"] == __import__("hashlib").sha256(zf.read_bytes()).hexdigest())["entry"]
with old.connect() as db:
    m = dialogue.persist(db, d.get(db, Z), "next-iteration", "новая итерация: мессенджер", "zs")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
cur = cli("release-status", Z)["brief_version"]
assert cur["hash"] != zv["hash"]
b = parts["02-b.html"]
r = cli("release-send", "-", payload=dict(task_id=Z, file=str(b), method="mynotes:file", caption="b", author="Координатор"), rc=3)
assert r["status"] == "blocked_internal"                                                                       # обычный путь — блок
def reissue(f, rc=0, **kw):
    return cli("release-reissue", "-", payload=dict(dict(task_id=Z, file=str(f), archive_entry=zip_entry, request="оператор 2026-12-08: прислать файлы из архива отдельно",
                                                         caption=f.name, author="Координатор"), **kw), rc=rc)
assert any("явный отдельный запрос" in x for x in reissue(b, rc=3, request="")["blockers"])
n0 = len(sent())
r = reissue(b)
assert r["status"] == "sent" and r["evidence"]["brief_hash"] == zv["hash"] and r["evidence"]["member"] == "02-b.html", r
assert "не новая итерация" in json.loads(sent()[-1])[3] and len(sent()) == n0 + 1, sent()[-1]                                 # пометка в подписи — кодом
with old.connect() as db:
    row = db.execute("SELECT brief_hash,evidence,status FROM release_log WHERE entry=?", (r["entry"],)).fetchone()
assert row["brief_hash"] == zv["hash"] and row["status"] == "sent" and "reissue_from_archive" in row["evidence"]   # версия архива, не текущая
assert cli("release-status", Z)["brief_version"]["hash"] == cur["hash"]                                         # текущая ревизия не подменена
assert any("уже выдан" in x for x in reissue(b, rc=3)["blockers"])                                             # идемпотентно
assert any("уже выдан" in x for x in reissue(parts["01-a.html"], rc=3)["blockers"])                           # выдан ранее обычным путём
assert any("только для отдельных документов" in x for x in reissue(zf, rc=3)["blockers"])                     # архив повторно — нет
assert any("не входит побайтно" in x for x in reissue(outsider, rc=3)["blockers"])
assert any("не найдена" in x for x in reissue(parts["03-c.html"], rc=3, archive_entry=99999)["blockers"])
c3 = parts["03-c.html"].read_bytes()
zf.write_bytes(zf.read_bytes() + b"x")                                                                         # архив изменён — не доказуемо
assert any("изменён или отсутствует" in x for x in reissue(parts["03-c.html"], rc=3)["blockers"])
assert len(sent()) == n0 + 1

# Неизменённая сборка после уточнения (случай Всему v6 / seq 1382): время файла старше правки — не самостоятельный стоп,
# если исполнитель ПОСЛЕ правки привязал полный sha к полному hash текущей ревизии и QA pass по ней; иначе блок сохраняется
import hashlib  # noqa: E402
A = "attest"
d.create("attest", "Макет одного захода.", "claude", "mac", "/workspace/attest", task_id=A)
with old.connect() as db:
    arun = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (A,)).fetchone()[0]
    db.execute("INSERT INTO conversations VALUES (?,?,'ready','as',?,NULL)", (arun, A, time.time()))
    m = dialogue.persist(db, d.get(db, A), "@initial", "Макет одного захода.", "as")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
v6 = ROOT / "attest" / "v6.html"; v6.parent.mkdir(); v6.write_text("макет v6")
apk = ROOT / "attest" / "stale.apk"; apk.write_bytes(b"APK built before fix")
for f in (v6, apk):
    os.utime(f, (old_t, old_t))                                                                 # собраны ДО правки
dv6, dapk = (hashlib.sha256(f.read_bytes()).hexdigest() for f in (v6, apk))
def change(key, answer):
    with old.connect() as db:
        m = dialogue.persist(db, d.get(db, A), key, "правка " + key, "as")
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer=? WHERE message_id=?", (answer, m["message_id"]))
        return m
def attest_send(f, rc=0):
    h = cli("release-status", A)["brief_version"]["hash"]
    cli("release-qa", "-", payload=dict(task_id=A, file=str(f), method="mynotes:file", verdict="pass", report="QA", author="Координатор", brief_hash=h))
    return cli("release-send", "-", payload=dict(task_id=A, file=str(f), method="mynotes:file", caption=f.name, author="Координатор"), rc=rc)
m1 = change("structure-first", "принял")
h1 = cli("release-status", A)["brief_version"]["hash"]
n0 = len(sent())
r = attest_send(v6, rc=3)                                                                       # нет подтверждения автора — блок
assert any("раньше последней правки" in b and "touch не принимается" in b for b in r["blockers"]), r
with old.connect() as db:
    db.execute("UPDATE messages SET answer=? WHERE message_id=?", (f"Файл не менялся, SHA-256 {dv6}", m1["message_id"]))
assert any("раньше последней правки" in b for b in attest_send(v6, rc=3)["blockers"])           # sha без ревизии — блок
with old.connect() as db:
    db.execute("UPDATE messages SET answer=? WHERE message_id=?", (f"SHA-256 {dv6}, ревизия {h1}; новая сборка {'e' * 64}", m1["message_id"]))
assert any("раньше последней правки" in b for b in attest_send(v6, rc=3)["blockers"])           # неоднозначно (другой sha) — блок
with old.connect() as db:
    db.execute("UPDATE messages SET answer=? WHERE message_id=?",
               (f"Правка не требует изменений. SHA-256 `{dv6.upper()}`; бриф hash `{h1}`", m1["message_id"]))
with old.connect() as db:                                                                        # ответ другой сессии — не доказательство
    db.execute("UPDATE conversations SET session='other' WHERE run_id=?", (arun,))
assert any("раньше последней правки" in b for b in attest_send(v6, rc=3)["blockers"])
with old.connect() as db:
    db.execute("UPDATE conversations SET session='as' WHERE run_id=?", (arun,))
r = attest_send(v6)
assert r["status"] == "sent" and r["evidence"]["mode"] == "author_attested_revision" and r["evidence"]["request_key"] == "structure-first", r
assert r["evidence"]["source"] == "answer" and r["evidence"]["brief_hash"] == h1 and os.stat(v6).st_mtime == old_t and len(sent()) == n0 + 1   # время не подделано
with old.connect() as db:
    assert "author_attested_revision" in db.execute("SELECT evidence FROM release_log WHERE entry=?", (r["entry"],)).fetchone()[0]
assert any("уже выдан" in b for b in cli("release-send", "-", payload=dict(task_id=A, file=str(v6), method="mynotes:file",
                                                                         caption="v6", author="Координатор"), rc=3)["blockers"])   # без дубля
# Действительно устаревшая APK: автор привязал её к ревизии h1, но пришла новая правка — подтверждение не переносится
with old.connect() as db:
    db.execute("UPDATE messages SET answer=? WHERE message_id=?", (f"SHA-256 {dv6} и {dapk}, бриф {h1}", m1["message_id"]))
change("one-screen-launch", "сделаю")
r = attest_send(apk, rc=3)
assert any("раньше последней правки" in b and "one-screen-launch" in b for b in r["blockers"]), r
m3 = change("late-requirement", None)                                                            # неучтённая правка — блок даже с подтверждением
h3 = cli("release-status", A)["brief_version"]["hash"]
with old.connect() as db:
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer=NULL WHERE message_id=?", (m3["message_id"],))
    db.execute("UPDATE messages SET answer=? WHERE request_key='one-screen-launch' AND run_id=?", (f"APK {dapk} годится для {h3}", arun))
r = attest_send(apk, rc=3)
assert any("ещё не учтена" in b for b in r["blockers"]), r
apk.write_bytes(b"APK silently rebuilt"); os.utime(apk, (old_t, old_t))                          # байты изменены — нет QA
r = cli("release-send", "-", payload=dict(task_id=A, file=str(apk), method="mynotes:file", caption="apk", author="Координатор"), rc=3)
assert any("нет QA координатора" in b for b in r["blockers"]), r
assert len(sent()) == n0 + 1

# Нет QA — блок даже при подтверждении; touch по уже известным (QA до правки) байтам не освежает «время сборки»
with old.connect() as db:
    rows = db.execute("SELECT message_id FROM messages WHERE run_id=? AND answer IS NULL", (arun,)).fetchall()
    for (mid,) in rows:
        db.execute("UPDATE messages SET answer='ok' WHERE message_id=?", (mid,))
B2 = ROOT / "attest" / "b2.html"; B2.write_text("макет b2")
db2 = hashlib.sha256(B2.read_bytes()).hexdigest()
hb = cli("release-status", A)["brief_version"]["hash"]
cli("release-qa", "-", payload=dict(task_id=A, file=str(B2), method="mynotes:file", verdict="pass", report="QA до правки", author="Координатор", brief_hash=hb))
change("after-b2", "ok")
r = cli("release-send", "-", payload=dict(task_id=A, file=str(B2), method="mynotes:file", caption="b2", author="Координатор"), rc=3)
assert any("допуск этой сборки отменён" in b for b in r["blockers"]), r
os.utime(B2, None)                                                                              # touch: время свежее, байты те же
r = attest_send(B2, rc=3)
assert any("раньше последней правки" in b for b in r["blockers"]), r                            # touch не снимает блок
NQ = ROOT / "attest" / "noqa.html"; NQ.write_text("без QA"); os.utime(NQ, (old_t, old_t))
hn = cli("release-status", A)["brief_version"]["hash"]
change("attest-noqa", f"{hashlib.sha256(NQ.read_bytes()).hexdigest()} для {hn}")
r = cli("release-send", "-", payload=dict(task_id=A, file=str(NQ), method="mynotes:file", caption="nq", author="Координатор"), rc=3)
assert any("нет QA координатора" in b for b in r["blockers"]), r
# Структурное подтверждение: финал карточки (completion_result) этого запуска по текущей ревизии после правки — тоже доказательство
import completion  # noqa: E402
hc = cli("release-status", A)["brief_version"]["hash"]
with old.connect() as db:
    completion.ensure(db)
    db.execute("""INSERT INTO completion_result(task_id,run_id,created,manifest_key,manifest,revision_seq,revision_hash,status,summary,artifacts,
                  delivery_kind,result_status,errors,warnings,source) VALUES (?,?,?,?,?,?,?,'done','s',?,'files','registered','[]','[]','test')""",
               (A, arun, time.time(), "k-b2", "{}", 0, hc, json.dumps([dict(path=str(B2), sha256=db2, local=True)])))
r = attest_send(B2)
assert r["status"] == "sent" and r["evidence"]["source"] == "completion_manifest", r
assert len(sent()) == n0 + 2

# Подмена отправителя вне временной базы запрещена
r = subprocess.run([sys.executable, "-B", "-c", "import sys;sys.path.insert(0,%r);import release;release._sender_argv('x','y')" % str(HERE)],
                   capture_output=True, text=True, env={**ENV, "AGENT_STATUS_DB": str(HERE / "statuses.sqlite")})
assert r.returncode != 0 and "только для тестовой базы" in r.stderr, r.stderr
print("smoke_release: OK (старая APK + сохранённая правка + занятый исполнитель → отправка заблокирована; QA по устаревшей версии, "
      "без QA, другой способ, подмена файла — блок; minor не отменяет; база", DB, ")")
