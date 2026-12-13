"""Регрессия завершения карточки (completion/v1). Изолированная SQLite во временном каталоге, поддельный отправитель.
Боевой send-notes.py не вызывается: подмена отправителя разрешена кодом только для временной базы.

Сценарии: конец хода без манифеста; два завершения (две карточки и два результата одной); повтор события
(тот же хук дважды, хук + воркер); проверки артефактов; ZIP/исключение/APK/бенчмарк; маршрут; сбой до отправки;
неясная квитанция без слепого повтора; ручная сверка; изменение файла после приёмки; новая правка брифа; массовая рассылка.
Запуск: python3 -B smoke_completion.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="completion-smoke-")).resolve()
DB = ROOT / "test.sqlite"
SENT = ROOT / "sent.jsonl"
MODE = ROOT / "mode"
FAKE = ROOT / "fake-sender.py"
FAKE.write_text(f"""#!/usr/bin/env python3
import sys, json
mode = open({str(MODE)!r}).read().strip() if __import__('os').path.exists({str(MODE)!r}) else 'ok'
a = sys.argv[1:]
if a == ['--check']:
    if mode == 'route_fail':
        print('Личка не совпала с проверенным адресатом. Ничего не отправлено.', file=sys.stderr); sys.exit(1)
    print(json.dumps({{'ok': True, 'bot': 'notes_bot', 'recipient': 'verified private DM'}})); sys.exit(0)
if mode == 'presend_fail':
    print('SSH-туннель к relay не поднялся.', file=sys.stderr); sys.exit(1)
open({str(SENT)!r}, 'a').write(json.dumps(a, ensure_ascii=False) + '\\n')
if mode == 'uncertain':
    print('sendDocument: TimeoutError. Отправка не подтверждена: сначала проверьте чат, не повторяйте вслепую.', file=sys.stderr); sys.exit(1)
if mode == 'ok_no_id':
    print(json.dumps({{'ok': True}})); sys.exit(0)
n = sum(1 for _ in open({str(SENT)!r}))
print(json.dumps({{'ok': True, 'bot': 'notes_bot', 'message_id': 5000 + n}}))
""")
FAKE.chmod(0o700)
os.environ.update(AGENT_STATUS_DB=str(DB), AGENT_STATUS_COMPLETION_SENDER=str(FAKE))
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import completion as c  # noqa: E402

assert str(old.DB).startswith(str(ROOT)), old.DB
d.initialize()
with old.connect() as db:
    db.execute("INSERT INTO roots(host,root) VALUES ('mac',?)", (str(ROOT),))
PROBES = HERE / "fixtures" / "hook-payloads"


def mode(m):
    MODE.write_text(m)


def sent():
    return [json.loads(x) for x in SENT.read_text().splitlines()] if SENT.exists() else []


def card(t, harness="claude"):
    folder = ROOT / f"proj-{t}"
    folder.mkdir()
    d.create(f"Карточка {t}", f"Бриф {t}", harness, "mac", str(folder), task_id=t)
    with old.connect() as db:
        run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (t,)).fetchone()[0]
        db.execute("INSERT INTO conversations VALUES (?,?,'ready',?,?,NULL)", (run, t, f"sess-{t}", time.time()))
        db.execute("UPDATE tasks SET adapter='dialogue',phase='waiting_for_user' WHERE task_id=?", (t,))
        m = dialogue.persist(db, d.get(db, t), "@initial", f"Бриф {t}", f"sess-{t}")
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (m["message_id"],))
    return folder


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data if isinstance(data, bytes) else data.encode())
    return path


def manifest(t, arts, status="completed", summary=None, kind="files", **kw):
    m = c.skeleton(t)
    m.pop("_write_to"), m.pop("_rules")
    m.update(status=status, summary=summary or f"Итог {t}", artifacts=arts, delivery=dict(kind=kind), **kw)
    p = c.manifest_path(t)
    write(p, json.dumps(m, ensure_ascii=False))
    return m


def hook(harness, payload, task_id=None):
    args = [sys.executable, "-B", str(HERE / "completion.py"), "hook", harness] + (["--task-id", task_id] if task_id else [])
    r = subprocess.run(args, input=json.dumps(payload), capture_output=True, text=True, env={**os.environ, "AGENT_STATUS_COMPLETION_HOOK_LOG": str(ROOT / "hook.log")}, timeout=60)
    assert r.returncode == 0 and r.stdout.strip() == "{}", (r.returncode, r.stdout, r.stderr)
    return json.loads((ROOT / "hook.log").read_text().splitlines()[-1])


def expect_error(fn, *a, contains):
    try:
        fn(*a)
    except ValueError as e:
        assert contains in str(e), str(e)
        return str(e)
    raise AssertionError(f"ожидалась ошибка: {contains}")


def real_payload(h):
    f = sorted((PROBES / h / "out").glob("Stop*.json"))
    assert f, f"нет живой пробы {h}"
    return json.loads(json.loads(f[-1].read_text())["stdin"])


A, B = "card-a", "card-b"
fa, fb = card(A), card(B)

# 1. Конец хода без манифеста ≠ завершение карточки: хук ничего не регистрирует (реальная полезная нагрузка Claude Stop)
pl = real_payload("claude")
pl["session_id"] = f"sess-{A}"
r = hook("claude", pl)
assert r["outcome"] == "turn_end_no_manifest", r
assert c.card_status(A)["results"] == []
# Промежуточные события не финальны: Claude stop_hook_active, agy fullyIdle=false/continuationActive, PostInvocation
assert hook("claude", {**pl, "stop_hook_active": True})["outcome"] == "ignored"
ag = real_payload("agy")
assert hook("neon", {**ag, "conversationId": f"sess-{A}", "fullyIdle": False})["outcome"] == "ignored"
assert hook("neon", {**ag, "conversationId": f"sess-{A}", "continuationActive": True})["outcome"] == "ignored"
assert hook("neon", {**ag, "hookEventName": "PostInvocation", "conversationId": f"sess-{A}"})["outcome"] == "ignored"
assert hook("claude", {**pl, "session_id": "чужая-сессия"})["outcome"] == "ignored"  # не карточка диспетчера

# 2. Два завершения двух карточек одновременно — две независимые записи
r1 = write(fa / "out" / "report.md", "отчёт A")
manifest(A, [dict(path=str(r1), kind="report")])
manifest(B, [dict(path=str(write(fb / "b.txt", "B")), kind="file")])
ra = hook("claude", pl)
cx = real_payload("codex")
rb = hook("astra", {**cx, "session_id": f"sess-{B}"})
assert ra["outcome"] == "registered" and rb["outcome"] == "registered" and ra["entry"] != rb["entry"], (ra, rb)

# 3. Повтор события: тот же хук ещё раз → duplicate_event; тот же манифест от воркера (другой источник) → duplicate_manifest
assert hook("claude", pl)["outcome"] == "duplicate_event"
w = c.register_file(A, "worker:claude", event_id="sess-card-a:turn-7")
assert w["outcome"] == "duplicate_manifest" and w["entry"] == ra["entry"], w
# Следующий ход без нового манифеста (старый файл остался) — тоже не новое завершение
assert hook("claude", {**pl, "prompt_id": "next-turn"})["outcome"] == "duplicate_manifest"
assert len(c.card_status(A)["results"]) == 1

# 4. Второе завершение той же карточки заменяет прежнее (ещё не доставленное)
r2 = write(fa / "out" / "report-v2.md", "отчёт A v2")
manifest(A, [dict(path=str(r2), kind="report")], summary="Итог A, вторая версия")
ra2 = c.register_file(A, "worker:claude", event_id="turn-8")
st = {x["entry"]: x for x in c.card_status(A)["results"]}
assert st[ra["entry"]]["result_status"] == "superseded" and st[ra["entry"]]["superseded_by"] == ra2["entry"]
expect_error(c.accept, ra["entry"], "accepted", "QA", "Координатор", contains="superseded")

# 5. Проверки артефактов: вне каталога, симлинк наружу, чужая карточка, нет файла, секрет, плохой URI, sha, run, ревизия
outside = write(ROOT / "outside.txt", "x")
link = fa / "link.txt"
link.symlink_to(outside)
other = write(c.materials(B) / "b-private.txt", "чужое")
secret = write(fa / ".env", "TOKEN=1")
m = manifest(A, [dict(path=str(outside)), dict(path=str(link)), dict(path=str(other)), dict(path=str(fa / "nope.txt")),
                 dict(path=str(secret)), dict(uri="ftp://x/y"), dict(path=str(r2), sha256="0" * 64), dict(path="rel/path.txt")])
bad = c.register_file(A, "cli")
txt = " | ".join(bad["errors"])
for needle in ("вне разрешённых каталогов", "материалам другой карточки", "файл недоступен", "секрет", "схема URI 'ftp'", "sha256 в манифесте", "не абсолютный"):
    assert needle in txt, (needle, txt)
assert txt.count("вне разрешённых каталогов") >= 2, txt  # outside и симлинк на него
assert bad["outcome"] == "invalid"
assert {x["entry"]: x for x in c.card_status(A)["results"]}[ra2["entry"]]["result_status"] == "registered"  # невалидный не вытесняет
expect_error(c.accept, bad["entry"], "accepted", "QA", "Координатор", contains="invalid")
m = c.skeleton(A); m.pop("_write_to"); m.pop("_rules")
m.update(run_id="старый-run", summary="s", artifacts=[])
assert any("run_id манифеста" in e for e in c.register(m, "cli")["errors"])
assert c.register(dict(m, task_id="нет-такой"), "cli")["outcome"] == "rejected"
# Разрешённый каталог, добавленный координатором
extra = ROOT / "shared-out"
extra.mkdir()
c.add_root(A, str(extra), "Координатор")
m2 = manifest(A, [dict(path=str(write(extra / "ok.txt", "ok")))], summary="через доп. каталог")
assert c.register_file(A, "cli")["outcome"] == "registered"

# 6. Устаревшая ревизия: результат по старому брифу, потом пришла существенная правка → приёмка запрещена
C = "card-c"
fc = card(C)
manifest(C, [dict(path=str(write(fc / "c.txt", "C")))])
rc = c.register_file(C, "cli")
with old.connect() as db:
    t = d.get(db, C)
    mm = dialogue.persist(db, t, "change-colors", "поменяй цвета", f"sess-{C}")
    db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer='ok' WHERE message_id=?", (mm["message_id"],))
expect_error(c.accept, rc["entry"], "accepted", "QA", "Координатор", contains="изменилась версия брифа")
manifest(C, [dict(path=str(write(fc / "c.txt", "C stale")))], revision=dict(seq=1, hash="f" * 64))
rs = c.register_file(C, "cli")
assert any(w.startswith("stale_revision") for w in rs["warnings"]), rs
expect_error(c.accept, rs["entry"], "accepted", "QA", "Координатор", contains="stale_revision")

# 7. Доставка: без приёмки и без проверки маршрута — блок; маршрут не прошёл — блок; ничего не отправлено
mode("ok")
x = c.deliver(rb["entry"], "Координатор")
assert x["status"] == "blocked" and any("не принят" in b for b in x["blockers"]) and any("маршрут delivery channel не проверен" in b for b in x["blockers"]), x
c.accept(rb["entry"], "accepted", "QA: файл открыт, соответствует брифу", "Координатор")
mode("route_fail")
assert c.route_check("Координатор")["ok"] is False
x = c.deliver(rb["entry"], "Координатор")
assert x["status"] == "blocked" and any("проверка маршрута не прошла" in b for b in x["blockers"]), x
assert sent() == []
expect_error(c.deliver_pending, contains="массовые уведомления выключены")

# 8. Подтверждённый маршрут → доставка 1 файла: текст + файл, у каждого message_id; повтор deliver не шлёт заново
mode("ok")
assert c.route_check("Координатор")["ok"] is True
x = c.deliver(rb["entry"], "Координатор")
assert x["status"] == "delivered" and [i["kind"] for i in x["sent"]] == ["text", "file"] and all(isinstance(i["message_id"], int) for i in x["sent"]), x
n = len(sent())
assert n == 2 and sent()[0][0] == "--text" and sent()[1][0] == "--file"
y = c.deliver(rb["entry"], "Координатор")
assert y["status"] == "delivered" and all(i.get("repeat") for i in y["sent"]) and len(sent()) == n, y
s = c.card_status(B)["results"][0]
assert (s["result_status"], s["acceptance"], s["delivery_status"]) == ("registered", "accepted", "delivered"), s

# 9. Упаковка (предпочтение оператора 2026-12-08): ≤5 файлов — отдельными документами, ≥6 — один ZIP; явное указание важнее
D = "card-d"
fd = card(D)
files = [write(fd / f"f{i}.txt", f"файл {i}") for i in range(6)]
manifest(D, [dict(path=str(f)) for f in files])
rd = c.register_file(D, "cli")
p = c.plan(rd["entry"])
assert [i["kind"] for i in p["items"]] == ["zip"] and p["packaging"] == "zip", p
c.accept(rd["entry"], "accepted", "QA шести файлов", "Координатор")
x = c.deliver(rd["entry"], "Координатор")
assert x["status"] == "delivered" and len(x["sent"]) == 1, x
zpath = Path(sent()[-1][1])
assert zpath.suffix == ".zip" and sorted(zipfile.ZipFile(zpath).namelist()) == [f"f{i}.txt" for i in range(6)]
E = "card-e"
fe = card(E)
manifest(E, [dict(path=str(write(fe / f"e{i}.png", f"img {i}"))) for i in range(5)])
re_ = c.register_file(E, "cli")
p = c.plan(re_["entry"])
assert [i["kind"] for i in p["items"]] == ["text"] + ["file"] * 5 and p["packaging"] == "separate", p  # пять — ещё отдельно
c.accept(re_["entry"], "accepted", "QA пяти файлов", "Координатор")
x = c.deliver(re_["entry"], "Координатор")
assert x["status"] == "delivered" and [i["kind"] for i in x["sent"]] == ["text"] + ["file"] * 5 and all(i["message_id"] for i in x["sent"]), x
assert c.deliver(re_["entry"], "Координатор")["status"] == "delivered" and all(i.get("repeat") for i in c.deliver(re_["entry"], "Координатор")["sent"])
# Явное указание: 6 файлов отдельно (старый zip_exception) и 2 файла одним ZIP (packaging при приёмке)
E2 = "card-e2"
fe2 = card(E2)
manifest(E2, [dict(path=str(write(fe2 / f"p{i}.png", f"p {i}"))) for i in range(6)])
re2 = c.register_file(E2, "cli")
c.accept(re2["entry"], "accepted", "QA", "Координатор", zip_exception="оператор просил картинки отдельно для превью")
assert [i["kind"] for i in c.plan(re2["entry"])["items"]] == ["text"] + ["file"] * 6
E3 = "card-e3"
fe3 = card(E3)
manifest(E3, [dict(path=str(write(fe3 / f"q{i}.txt", f"q {i}"))) for i in range(2)])
re3 = c.register_file(E3, "cli")
expect_error(c.accept, re3["entry"], "accepted", "QA", "Координатор", None, (), "zip", "коротко", contains="не короче 10")
c.accept(re3["entry"], "accepted", "QA", "Координатор", None, (), "zip", "оператор попросил одним архивом")
p = c.plan(re3["entry"])
assert [i["kind"] for i in p["items"]] == ["zip"] and "указание при приёмке" in p["packaging_why"], p
# Указание в манифесте исполнителя (по брифу пользователя): 7 файлов отдельно; без причины — невалидно
E4 = "card-e4"
fe4 = card(E4)
m4 = manifest(E4, [dict(path=str(write(fe4 / f"r{i}.txt", f"r {i}"))) for i in range(7)])
m4["delivery"] = dict(kind="files", packaging="separate")
assert any("packaging_reason" in e for e in c.register(m4, "cli")["errors"])
m4["delivery"]["packaging_reason"] = "бриф: оператор просит без архива"
r4 = c.register(m4, "cli")
assert r4["outcome"] == "registered" and [i["kind"] for i in c.plan(r4["entry"])["items"]] == ["text"] + ["file"] * 7

# 10. APK/релиз — только release-qa → release-send; бенчмарк — ровно один APK
F = "card-f"
ff = card(F)
manifest(F, [dict(path=str(write(ff / "app-1.3.0.apk", b"APK"))), dict(path=str(write(ff / "notes.md", "n")))])
rf = c.register_file(F, "cli")
c.accept(rf["entry"], "accepted", "QA", "Координатор")
before = len(sent())
x = c.deliver(rf["entry"], "Координатор")
assert x["status"] == "release_gate" and any("release-qa" in s for s in x["next"]) and len(sent()) == before, x
G = "card-g"
fg = card(G)
manifest(G, [dict(path=str(write(fg / "bench-a.apk", b"A")), kind="benchmark-apk"), dict(path=str(write(fg / "bench-b.apk", b"B")), kind="benchmark-apk")], kind="benchmark")
rg = c.register_file(G, "cli")
assert any("ровно один APK" in b for b in c.plan(rg["entry"])["blockers"])
assert c.card_status(F)["results"][0]["delivery_status"] == "release_gate"

# 11. Сбой до отправки → failed, повтор разрешён и даёт message_id
H = "card-h"
fh = card(H)
manifest(H, [], kind="notify", summary="Только уведомление")
rh = c.register_file(H, "cli")
c.accept(rh["entry"], "accepted", "QA текста", "Координатор")
mode("presend_fail")
before = len(sent())
x = c.deliver(rh["entry"], "Координатор")
assert x["status"] == "failed" and len(sent()) == before, x
mode("ok")
x = c.deliver(rh["entry"], "Координатор")
assert x["status"] == "delivered" and x["sent"][0]["message_id"], x
with old.connect() as db:
    assert db.execute("SELECT attempts FROM completion_delivery WHERE entry=?", (rh["entry"],)).fetchone()[0] == 2

# 12. Неясная квитанция → uncertain, без слепого повтора; ручная сверка закрывает
I = "card-i"
fi = card(I)
manifest(I, [dict(path=str(write(fi / "i.pdf", b"%PDF")))])
ri = c.register_file(I, "cli")
c.accept(ri["entry"], "accepted", "QA", "Координатор")
mode("uncertain")
x = c.deliver(ri["entry"], "Координатор")
assert x["status"] == "uncertain" and "не повторять вслепую" in x["blockers"][0], x
mode("ok")
before = len(sent())
y = c.deliver(ri["entry"], "Координатор")
assert y["status"] == "blocked" and "resolve" in " ".join(y["blockers"]) and len(sent()) == before, y
assert c.card_status(I)["results"][0]["delivery_status"] == "uncertain"
item = [i for i in x["sent"] if i["status"] == "uncertain"][0]["item"]
expect_error(c.resolve, item, "delivered", "нашёл в чате", "Координатор", contains="message_id")
c.resolve(item, "not_sent", "в чате delivery channel сообщения нет (сверено 02:10)", "Координатор")
z = c.deliver(ri["entry"], "Координатор")
assert z["status"] == "delivered", z
# код 0 без message_id — тоже неясная квитанция
J = "card-j"
fj = card(J)
manifest(J, [], kind="notify")
rj = c.register_file(J, "cli")
c.accept(rj["entry"], "accepted", "QA", "Координатор")
mode("ok_no_id")
assert c.deliver(rj["entry"], "Координатор")["status"] == "uncertain"
it = c.card_status(J)["results"][0]["items"][0]["item"]
c.resolve(it, "delivered", "сообщение есть в чате", "Координатор", message_id=4321)
assert c.card_status(J)["results"][0]["delivery_status"] == "delivered"

# 13. Файл изменён после приёмки → доставка заблокирована
mode("ok")
K = "card-k"
fk = card(K)
kf = write(fk / "k.txt", "v1")
manifest(K, [dict(path=str(kf))])
rk = c.register_file(K, "cli")
c.accept(rk["entry"], "accepted", "QA v1", "Координатор")
kf.write_text("v2 подменён")
before = len(sent())
x = c.deliver(rk["entry"], "Координатор")
assert x["status"] == "blocked" and any("изменён после регистрации" in b for b in x["blockers"]) and len(sent()) == before, x

# 14. Устаревшая проверка маршрута → блок
with old.connect() as db:
    db.execute("UPDATE completion_route SET checked_at=checked_at-3600")
L = "card-l"
card(L)
manifest(L, [], kind="notify")
rl = c.register_file(L, "cli")
c.accept(rl["entry"], "accepted", "QA", "Координатор")
assert any("устарела" in b for b in c.deliver(rl["entry"], "Координатор")["blockers"])

# 15. Подмена отправителя на боевой базе запрещена кодом
os.environ["AGENT_STATUS_DB"] = str(Path(__file__).resolve().parent / "statuses.sqlite")
old_db = c.old.DB
c.old.DB = Path(os.environ["AGENT_STATUS_DB"])
expect_error(c._sender, ["--check"], contains="только для тестовой базы")
c.old.DB = old_db
os.environ["AGENT_STATUS_DB"] = str(DB)

# 16. Реальные полезные нагрузки трёх харнессов разбираются в (session, turn, final)
for h, key in (("claude", "session_id"), ("codex", "session_id"), ("agy", "conversationId")):
    s_, t_, f_, _ = c.parse_hook(h, real_payload(h))
    assert s_ and t_ and f_ is True, (h, s_, t_, f_)

# 17 (handoff-example). Шаблон даёт ревизию, ПОЛУЧЕННУЮ сессией; несохранённая в сессии правка блокирует приёмку
E = "card-x"
fe = card(E)
with old.connect() as db:
    pend = dialogue.persist(db, d.get(db, E), "new-requirement", "добавь экспорт CSV", f"sess-{E}")   # сохранено, не доставлено
sk = c.skeleton(E)
with old.connect() as db:
    import delivery  # noqa: E402
    rv = delivery.revisions(db, d.get(db, E)["run_id"])
assert sk["revision"]["hash"] == rv["received"]["hash"] != rv["latest"]["hash"], (sk["revision"], rv)
manifest(E, [dict(path=str(write(fe / "e.txt", "E")))])
re_ = c.register_file(E, "cli")
assert any(w.startswith("stale_revision") for w in re_["warnings"]), re_
expect_error(c.accept, re_["entry"], "accepted", "QA", "Координатор", contains="new-requirement")
# исполнитель подставил последнюю ревизию сам — всё равно блок: сессия правку не получала
m = c.skeleton(E); m.pop("_write_to"); m.pop("_rules")
m.update(revision=dict(seq=rv["latest"]["seq"], hash=rv["latest"]["hash"]), summary="подделка ревизии", artifacts=[dict(path=str(fe / "e.txt"))])
rf = c.register(m, "cli")
assert rf["outcome"] == "registered" and not rf["warnings"], rf
expect_error(c.accept, rf["entry"], "accepted", "QA", "Координатор", contains="сессия не получила правки брифа: new-requirement")

# 17б. Neon: эха message_id нет — сообщение идущего хода (sending без квитанции) входит в ревизию шаблона, иначе ревизия пустая
N_ = "card-n"
card(N_, harness="neon")
with old.connect() as db:
    run_n = d.get(db, N_)["run_id"]
    db.execute("UPDATE messages SET state='sending',acknowledged=0,answer=NULL WHERE run_id=?", (run_n,))
    assert c.skeleton(N_)["revision"]["hash"] == delivery.revisions(db, run_n)["latest"]["hash"]

# 18 (handoff-example). Общая рабочая папка (как Projects/example у боевых карточек) не доказывает принадлежность задаче
G, H = "card-g2", "card-h2"
fg = card(G)
d.create("Карточка h", "Бриф h", "claude", "mac", str(fg), task_id=H)          # вторая карточка в той же папке
gf = write(fg / "g-result.txt", "G")
manifest(G, [dict(path=str(gf))])
rg = c.register_file(G, "cli")
assert rg["outcome"] == "invalid" and any("вне разрешённых каталогов" in e for e in rg["errors"]) and any("общая с 1" in w for w in rg["warnings"]), rg
# координатор добавляет каталог задачи → тот же манифест перепроверяется (не тупик duplicate_manifest на invalid)
c.add_root(G, str(fg), "Координатор")
rg2 = c.register_file(G, "worker:claude", event_id="g-turn-2")
assert rg2["outcome"] == "registered" and rg2["entry"] == rg["entry"], rg2
assert c.register_file(G, "worker:claude", event_id="g-turn-3")["outcome"] == "duplicate_manifest"
assert c.accept(rg["entry"], "accepted", "QA G", "Координатор")["acceptance"] == "accepted"

# 19. Пустая/относительная папка другой карточки не делает папку «общей» в зависимости от cwd процесса (completion-example)
with old.connect() as db:
    db.execute("INSERT INTO tasks(task_id,title,harness,host_ref,adapter,phase,summary,created) VALUES ('empty-folder','e','claude','mac','manual','queued','',0)")
    db.execute("INSERT INTO dispatch(task_id,run_id,folder) VALUES ('empty-folder','run-empty','')")
    _cwd = os.getcwd()
    os.chdir(ROOT)
    try:
        assert "empty-folder" not in c.shared_with(db, A), c.shared_with(db, A)
    finally:
        os.chdir(_cwd)
    db.execute("DELETE FROM dispatch WHERE task_id='empty-folder'")
    db.execute("DELETE FROM tasks WHERE task_id='empty-folder'")

# 20. card_status — только чтение: на базе без таблиц completion ничего не создаёт (её зовёт доска lifecycle)
import sqlite3 as _sq
_e = ROOT / "empty.sqlite"
_sq.connect(_e).close()
_old_db = c.old.DB
c.old.DB = _e
try:
    assert c.card_status("x")["results"] == []
    assert not _sq.connect(_e).execute("SELECT name FROM sqlite_master WHERE name LIKE 'completion_%'").fetchall()
finally:
    c.old.DB = _old_db

# 21. attestation(): структурное подтверждение sha↔ревизия для шлюза выдачи (только чтение)
AT = "card-attest"
fat = card(AT)
af = write(fat / "doc.html", "<p>v1</p>")
manifest(AT, [dict(path=str(af))])
rat = c.register_file(AT, "cli")
with old.connect() as db:
    rev = c.skeleton(AT)["revision"]["hash"]
    t0 = db.execute("SELECT created FROM completion_result WHERE entry=?", (rat["entry"],)).fetchone()[0]
    assert c.attestation(db, AT, c.sha256(af), rev, t0 - 1)["entry"] == rat["entry"]
    assert c.attestation(db, AT, c.sha256(af), rev, t0 + 1) is None          # финал раньше последней правки — не доказательство
    assert c.attestation(db, AT, "0" * 64, rev, 0) is None                    # другой sha (файл изменён)
    assert c.attestation(db, AT, c.sha256(af), "f" * 64, 0) is None           # другая ревизия
    n_tables = db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
with old.connect() as db:
    db.execute("UPDATE completion_result SET result_status='superseded' WHERE entry=?", (rat["entry"],))
    assert c.attestation(db, AT, c.sha256(af), rev, 0) is None                # вытесненный финал не считается
    assert db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0] == n_tables

print(json.dumps(dict(ok=True, db=str(DB), sent=len(sent()), cases=21), ensure_ascii=False))
