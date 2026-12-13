"""Регрессия автоматической выдачи (поручение оператора 2026-12-08, карточка completion-example).
Изолированная SQLite во временном каталоге; поддельные отправители completion и release; боевой send-notes.py не вызывается.

Сценарии: политика manual; записи до включения политики не рассылаются (ни auto, ни tick); явный финал хода блоком
```completion-manifest``` в ответе воркера; автоприёмка → маршрут → доставка с message_id; повтор auto/события без повторной
отправки; два завершения параллельно; невалидный финал виден; сбой до отправки → tick повторяет; неясная квитанция → tick
НЕ повторяет; релиз без QA → ждёт release-qa → после QA release-send → повтор не дублирует; файл, уже выданный шлюзом
(как проекта 4303), не отправляется повторно; бенчмарк с двумя APK; dry-run ничего не меняет; запуск процесса из
register_file; порог упаковки 5/6.
Запуск: python3 -B smoke_completion_auto.py
"""
import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(tempfile.mkdtemp(prefix="completion-auto-")).resolve()
DB = ROOT / "test.sqlite"
SENT = ROOT / "sent.jsonl"
MODE = ROOT / "mode"
FAKE = ROOT / "fake-sender.py"
FAKE.write_text(f"""#!/usr/bin/env python3
import sys, json, os, fcntl
mode = open({str(MODE)!r}).read().strip() if os.path.exists({str(MODE)!r}) else 'ok'
a = sys.argv[1:]
if a == ['--check']:
    print(json.dumps({{'ok': True, 'bot': 'notes_bot', 'recipient': 'verified private DM'}})); sys.exit(0)
if mode == 'presend_fail':
    print('SSH-туннель к relay не поднялся.', file=sys.stderr); sys.exit(1)
with open({str(SENT)!r}, 'a') as f:
    fcntl.flock(f, fcntl.LOCK_EX); f.write(json.dumps(a, ensure_ascii=False) + '\\n')
if mode == 'uncertain':
    print('sendMessage: TimeoutError. Отправка не подтверждена: сначала проверьте чат, не повторяйте вслепую.', file=sys.stderr); sys.exit(1)
n = sum(1 for _ in open({str(SENT)!r}))
print(json.dumps({{'ok': True, 'bot': 'notes_bot', 'message_id': 7000 + n}}))
""")
FAKE.chmod(0o700)
os.environ.update(AGENT_STATUS_DB=str(DB), AGENT_STATUS_COMPLETION_SENDER=str(FAKE), AGENT_STATUS_RELEASE_SENDER=str(FAKE))
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402
import dispatcher as d  # noqa: E402
import dialogue  # noqa: E402
import completion as c  # noqa: E402
import release  # noqa: E402

assert str(old.DB).startswith(str(ROOT)), old.DB
d.initialize()
with old.connect() as db:
    db.execute("INSERT INTO roots(host,root) VALUES ('mac',?)", (str(ROOT),))


def mode(m):
    MODE.write_text(m)


def sent():
    return [json.loads(x) for x in SENT.read_text().splitlines()] if SENT.exists() else []


def card(t):
    folder = ROOT / f"proj-{t}"
    folder.mkdir()
    d.create(f"Карточка {t}", f"Бриф {t}", "claude", "mac", str(folder), task_id=t)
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


def final_turn(t, arts, summary=None, kind="files", raw=None, **delivery):
    """Имитация воркера: последний ход исполнителя заканчивается блоком completion-manifest; ответ лежит в messages.answer."""
    m = c.skeleton(t)
    m.pop("_write_to"), m.pop("_rules")
    m.update(summary=summary or f"Итог {t}", artifacts=arts, delivery=dict(kind=kind, **delivery))
    body = raw if raw is not None else json.dumps(m, ensure_ascii=False, indent=1)
    answer = f"Готово, подробности в отчёте.\n\n```completion-manifest\n{body}\n```\n"
    with old.connect() as db:
        msg = dialogue.persist(db, d.get(db, t), f"final-{time.time_ns()}", "заверши", f"sess-{t}")
        db.execute("UPDATE messages SET state='delivered',acknowledged=1,answer=? WHERE message_id=?", (answer, msg["message_id"]))
    # ревизия брифа изменилась (новое сообщение) — манифест берёт её заново, как настоящий исполнитель в финальном ходе
    m2 = c.skeleton(t)
    m["revision"] = dict(seq=m2["revision"]["seq"], hash=m2["revision"]["hash"])
    body = raw if raw is not None else json.dumps(m, ensure_ascii=False, indent=1)
    answer = f"Готово.\n\n```completion-manifest\n{body}\n```\n"
    with old.connect() as db:
        db.execute("UPDATE messages SET answer=? WHERE message_id=?", (answer, msg["message_id"]))
    return f"sess-{t}:{msg['message_id']}"


def last(entry):
    with old.connect() as db:
        return db.execute("SELECT step,outcome,detail FROM completion_auto WHERE entry=? AND dry_run=0 ORDER BY seq DESC LIMIT 1", (entry,)).fetchone()


mode("ok")
# 1. Политика manual (по умолчанию): регистрация есть, автовыдачи нет
OLD = "card-old"
fo = card(OLD)
ev = final_turn(OLD, [dict(path=str(write(fo / "old.md", "старое")))])
r_old = c.register_file(OLD, "worker:claude", event_id=ev)
assert r_old["outcome"] == "registered" and r_old["auto"]["outcome"] == "manual_policy", r_old
assert c.auto(r_old["entry"])["outcome"] == "manual_policy" and sent() == []

# 2. Включение политики. Запись, созданная ДО включения, не рассылается ни auto, ни tick (нет массовой рассылки старых)
time.sleep(0.01)
pol = c.set_policy("auto", "Координатор (по поручению оператора)", "оператор 2026-12-08: автоматическая выдача в личный delivery channel через диспетчер")
assert pol["mode"] == "auto"
assert c.auto(r_old["entry"])["outcome"] == "before_policy"
assert c.auto_tick()["processed"] == [] and sent() == []

# 3. Явный финал хода в ответе воркера → регистрация → автоприёмка → маршрут → доставка (2 файла: текст + 2 документа)
A = "card-a"
fa = card(A)
ev = final_turn(A, [dict(path=str(write(fa / "report.md", "отчёт"))), dict(path=str(write(fa / "data.csv", "a,b")))])
ra = c._register_turn(A, "worker:claude", event_id=ev)  # без запуска процесса: маршрут ниже вызывается явно
assert ra["outcome"] == "registered", ra
x = c.auto(ra["entry"])
assert x["outcome"] == "delivered", x
items = x["detail"]["sent"]
assert [i["kind"] for i in items] == ["text", "file", "file"] and all(isinstance(i["message_id"], int) for i in items), items
n = len(sent())
st = c.card_status(A)["results"][-1]
assert (st["acceptance"], st["delivery_status"]) == ("accepted", "delivered"), st
assert [j["step"] for j in st["auto"]] == ["acceptance", "deliver"], st["auto"]
# повтор маршрута и повтор события — без повторной отправки
assert c.auto(ra["entry"])["outcome"] == "delivered" and len(sent()) == n
assert c.register_file(A, "worker:claude", event_id=ev)["outcome"] == "duplicate_event" and len(sent()) == n
assert c.auto_tick()["processed"] == [] and len(sent()) == n  # доставленное tick не трогает

# 4. Два завершения параллельно (две карточки) — каждая доставлена ровно один раз
B, C2 = "card-b", "card-c"
fb, fc = card(B), card(C2)
eb = final_turn(B, [], kind="notify", summary="Только уведомление B")
ec = final_turn(C2, [], kind="notify", summary="Только уведомление C")
rb, rc = c._register_turn(B, "worker:claude", event_id=eb), c._register_turn(C2, "worker:claude", event_id=ec)
before = len(sent())
with concurrent.futures.ThreadPoolExecutor(4) as pool:
    outs = list(pool.map(lambda e: c.auto(e)["outcome"], [rb["entry"], rc["entry"], rb["entry"], rc["entry"]]))
assert outs.count("delivered") >= 2 and set(outs) <= {"delivered", "busy"}, outs
time.sleep(0.2)
assert len(sent()) - before == 2, sent()[before:]
texts = [s[1] for s in sent()[before:]]
assert any("Только уведомление B" in t for t in texts) and any("Только уведомление C" in t for t in texts)

# 5. Невалидный финал (битый JSON в блоке) — видимая ошибка, ничего не отправляется
I = "card-invalid"
card(I)
ev = final_turn(I, [], raw="{не json")
ri = c._register_turn(I, "worker:claude", event_id=ev)
assert ri["outcome"] == "invalid" and any("не разобран" in e for e in ri["errors"]), ri
before = len(sent())
assert c.auto(ri["entry"])["outcome"] == "result_invalid" and len(sent()) == before

# 6. Сбой до отправки → failed (повторяемый) → tick повторяет → delivered
F = "card-fail"
card(F)
rf = c._register_turn(F, "worker:claude", event_id=final_turn(F, [], kind="notify"))
mode("presend_fail")
assert c.auto(rf["entry"])["outcome"] == "failed"
mode("ok")
t = c.auto_tick()
assert any(p["entry"] == rf["entry"] and p["outcome"] == "delivered" for p in t["processed"]), t

# 7. Неясная квитанция → uncertain → tick НЕ повторяет (без слепого повтора) → resolve
U = "card-uncertain"
card(U)
ru = c._register_turn(U, "worker:claude", event_id=final_turn(U, [], kind="notify"))
mode("uncertain")
assert c.auto(ru["entry"])["outcome"] == "uncertain"
mode("ok")
before = len(sent())
t = c.auto_tick()
assert all(p["entry"] != ru["entry"] for p in t["processed"]) and len(sent()) == before, t
assert c.card_status(U)["results"][-1]["delivery_status"] == "uncertain"
item = c.card_status(U)["results"][-1]["items"][0]["item"]
c.resolve(item, "delivered", "сообщение найдено в чате delivery channel", "Координатор", message_id=4400)
assert c.card_status(U)["results"][-1]["delivery_status"] == "delivered"

# 8. Релиз (APK): без QA → ждёт release-qa, не отправляется; после QA → release-send (одним файлом); повтор не дублирует
R = "card-release"
fr = card(R)
apk = write(fr / "app-2.0.0.apk", b"APK 2.0.0")
rr = c._register_turn(R, "worker:claude", event_id=final_turn(R, [dict(path=str(apk), kind="apk"), dict(path=str(write(fr / "notes.md", "n")))],
                                                               kind="release", release_scope="app-2"))
os.utime(apk, None)  # сборка появилась в финальном ходе — после последнего сообщения брифа (иначе шлюз справедливо блокирует)
before = len(sent())
x = c.auto(rr["entry"])
assert x["outcome"] == "checks_failed" and "не владелец выпуска" in json.dumps(x["detail"], ensure_ascii=False) and len(sent()) == before, x
c.set_release_owner("app-2", R, "Координатор", "решение координатора: выпуск app-2 ведёт card-release")
x = c.auto(rr["entry"])
assert x["outcome"] == "awaiting_release_qa" and len(sent()) == before, x
with old.connect() as db:  # требование handoff-example: автомат НЕ пишет QA сам
    assert db.execute("SELECT count(*) FROM release_qa WHERE task_id=?", (R,)).fetchone()[0] == 0
v = release.status(R)["brief_version"]
release.record_qa(R, str(apk), "mynotes:file", "pass", "QA APK на эмуляторе", "Координатор", v["hash"])
t = c.auto_tick()
p = [p for p in t["processed"] if p["entry"] == rr["entry"]][0]
assert p["outcome"] == "delivered" and p["detail"][0]["outcome"] == "release_sent" and p["detail"][0]["message_id"], p
assert len(sent()) == before + 1 and sent()[-1][1] == str(apk)  # ровно один файл, через шлюз
assert c.auto(rr["entry"])["detail"][0]["outcome"] == "already_released" and len(sent()) == before + 1
assert c.card_status(R)["results"][-1]["delivery_status"] == "delivered"

# 9. Файл, уже выданный шлюзом (как проекта ZIP 4303), в новом манифесте другой карточки не отправляется повторно
Z = "card-zip-dup"
fz = card(Z)
zipf = write(fz / "Kollokvium.zip", b"PK zip already released")
with old.connect() as db:
    release.ensure(db)
    db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                  VALUES (?,?,?,?,?,'sent',NULL,NULL,'[]',?,?)""",
               (OLD, time.time(), str(zipf), c.sha256(zipf), "mynotes:file", json.dumps({"ok": True, "message_id": 4303}), "Координатор"))
rz = c._register_turn(Z, "worker:claude", event_id=final_turn(Z, [dict(path=str(zipf), kind="archive")]))
before = len(sent())
x = c.auto(rz["entry"])
assert x["outcome"] == "delivered", x
files_sent = [s for s in sent()[before:] if s[0] == "--file"]
assert files_sent == [] and any(i.get("dedup") and i["message_id"] == 4303 for i in x["detail"]["sent"]), (sent()[before:], x)

# 10. Бенчмарк с двумя APK — блок, ничего не отправлено
G = "card-bench"
fg = card(G)
rg = c._register_turn(G, "worker:claude", event_id=final_turn(G, [dict(path=str(write(fg / "a.apk", b"A")), kind="benchmark-apk"),
                                                                 dict(path=str(write(fg / "b.apk", b"B")), kind="benchmark-apk")], kind="benchmark"))
before = len(sent())
x = c.auto(rg["entry"])
assert x["outcome"] == "checks_failed" and "ровно один APK" in json.dumps(x["detail"], ensure_ascii=False) and len(sent()) == before, x

# 11. Порог упаковки в автомаршруте: 6 файлов → один ZIP
S = "card-six"
fs = card(S)
rs = c._register_turn(S, "worker:claude", event_id=final_turn(S, [dict(path=str(write(fs / f"s{i}.txt", f"s{i}"))) for i in range(6)]))
before = len(sent())
x = c.auto(rs["entry"])
assert x["outcome"] == "delivered" and [i["kind"] for i in x["detail"]["sent"]] == ["zip"] and len(sent()) == before + 1, x

# 12. dry-run ничего не принимает и не отправляет
DR = "card-dry"
fdr = card(DR)
rdr = c._register_turn(DR, "worker:claude", event_id=final_turn(DR, [dict(path=str(write(fdr / "d.md", "d")))]))
before = len(sent())
x = c.auto(rdr["entry"], dry_run=True)
assert x["outcome"] == "would_deliver" and len(sent()) == before and c.card_status(DR)["results"][-1]["acceptance"] == "pending", x

# 13. Запуск из register_file (как воркер в конце хода): отдельный процесс доставляет сам
W = "card-spawn"
card(W)
ew = final_turn(W, [], kind="notify", summary="Доставлено отдельным процессом")
rw = c.register_file(W, "worker:claude", event_id=ew)
assert rw["auto"]["outcome"] == "spawned", rw
end = time.time() + 20
while time.time() < end and c.card_status(W)["results"][-1]["delivery_status"] != "delivered":
    time.sleep(0.2)
assert c.card_status(W)["results"][-1]["delivery_status"] == "delivered", (c.card_status(W), (c.materials(W) / "completion" / "auto.log").read_text())

# 14. Цитата чужого блока (бриф с примером, другая карточка/запуск) — не финал: ничего не регистрируется
Q = "card-quote"
card(Q)
foreign = json.dumps(dict(schema="completion/v1", task_id="другая-карточка", run_id="r", revision=dict(seq=1, hash="h"),
                          status="completed", summary="пример из брифа", artifacts=[]), ensure_ascii=False)
eq = final_turn(Q, [], raw=foreign)
rq = c._register_turn(Q, "worker:claude", event_id=eq)
assert rq["outcome"] == "ignored_foreign_block" and c.card_status(Q)["results"] == [], rq
m_ = c.skeleton(Q); m_.pop("_write_to"); m_.pop("_rules"); m_["run_id"] = "чужой-запуск"; m_["summary"] = "s"
assert c._register_turn(Q, "worker:claude", event_id=final_turn(Q, [], raw=json.dumps(m_)))["outcome"] == "ignored_foreign_block"
# ответ другой сессии (event_id с чужой сессией) — блок не читается
with old.connect() as db:
    mid_ = eq.split(":", 1)[1]
assert c._turn_answer(Q, "worker:claude", "чужая-сессия:" + mid_) is None

# 15. Шлюз: открытая попытка (sending) и blocked_internal на тот же sha — автомат стоит с блокером, не шлёт
H = "card-gate"
fh = card(H)
f_open, f_blk = write(fh / "open.html", "o"), write(fh / "blocked.html", "b")
with old.connect() as db:
    for f, st_ in ((f_open, "sending"), (f_blk, "blocked_internal")):
        db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                      VALUES (?,?,?,?,'mynotes:file',?,NULL,NULL,'[]',NULL,'Координатор')""", (OLD, time.time(), str(f), c.sha256(f), st_))
rh = c._register_turn(H, "worker:claude", event_id=final_turn(H, [dict(path=str(f_open)), dict(path=str(f_blk))]))
before = len(sent())
x = c.auto(rh["entry"])
txt = json.dumps(x["detail"], ensure_ascii=False)
assert x["outcome"] == "checks_failed" and "открытая попытка" in txt and "blocked_internal" in txt and len(sent()) == before, x

# 16. Релиз: неясная квитанция шлюза → release_log остаётся sending → uncertain; tick не повторяет
R2 = "card-release-u"
fr2 = card(R2)
apk2 = write(fr2 / "app-3.apk", b"APK 3")
rr2 = c._register_turn(R2, "worker:claude", event_id=final_turn(R2, [dict(path=str(apk2), kind="apk")], kind="release", release_scope="app-3"))
os.utime(apk2, None)
c.set_release_owner("app-3", R2, "Координатор", "решение координатора: app-3")
release.record_qa(R2, str(apk2), "mynotes:file", "pass", "QA", "Координатор", release.status(R2)["brief_version"]["hash"])
mode("uncertain")
x = c.auto(rr2["entry"])
mode("ok")
assert x["outcome"] == "uncertain", x
with old.connect() as db:
    assert db.execute("SELECT status FROM release_log WHERE task_id=? ORDER BY entry DESC LIMIT 1", (R2,)).fetchone()[0] == "sending"
before = len(sent())
t = c.auto_tick()  # (заодно доставит запись из dry-run сценария 12: dry-run попыткой не считается)
assert all(p["entry"] != rr2["entry"] for p in t["processed"]) and not any(str(apk2) in a for a in sent()[before:]), t

# 17. dispatch tick (only_unstarted): берёт только записи без попыток старше 60 с; уже пробованные/неясные — нет
N = "card-unstarted"
card(N)
rn = c._register_turn(N, "worker:claude", event_id=final_turn(N, [], kind="notify", summary="процесс не стартовал"))
assert all(p["entry"] != rn["entry"] for p in c.auto_tick(only_unstarted=True)["processed"])  # моложе 60 с — ещё может стартовать
with old.connect() as db:
    db.execute("UPDATE completion_result SET created=created-120 WHERE entry=?", (rn["entry"],))
    db.execute("UPDATE completion_policy SET enabled_at=enabled_at-600")  # сдвиг часов теста: запись всё равно после включения
    db.execute("UPDATE completion_result SET created=created-600 WHERE entry=?", (r_old["entry"],))  # старая — по-прежнему до
t = c.auto_tick(only_unstarted=True)
got = [p["entry"] for p in t["processed"]]
assert rn["entry"] in got and ru["entry"] not in got and rf["entry"] not in got and rr2["entry"] not in got, t
assert c.card_status(N)["results"][-1]["delivery_status"] == "delivered"

# 18. Политика: автор и время видны в status
assert c.card_status(A)["policy"]["author"].startswith("Координатор") and c.card_status(A)["policy"]["since"]

# 19. supervise_view / resume_unstarted для супервизора диспетчера: только чтение; resume — только безопасное
with old.connect() as db:
    n_tables = db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0]
    view = c.supervise_view(db)
    assert db.execute("SELECT count(*) FROM sqlite_master").fetchone()[0] == n_tables
by = {}
for v in view:
    by.setdefault(v["entry"], []).append(v)
assert r_old["entry"] not in by, by.get(r_old["entry"])                          # до включения политики — не трогаем
assert all(v["safe_action"] == "blocker" for v in by.get(ru["entry"], [])) and by.get(ru["entry"]), view   # uncertain → блокер
assert by.get(rr2["entry"]) and by[rr2["entry"]][0]["safe_action"] == "blocker"  # release sending → блокер
assert ra["entry"] not in by and rn["entry"] not in by                            # доставленные не показываются
assert c.resume_unstarted(ru["entry"])["outcome"] == "refused"                    # неясная квитанция — без повтора
# не стартовавшая запись: resume → доставка; повтор resume → отказ (уже нечего делать)
S = "card-supervise"
fs = card(S)
rs = c._register_turn(S, "worker:claude", event_id=final_turn(S, [dict(path=str(write(fs / "s.md", "супервизор")))]))
with old.connect() as db:
    assert not [v for v in c.supervise_view(db, S)]                               # моложе 60 с — ещё может стартовать сам
    db.execute("UPDATE completion_result SET created=created-120 WHERE entry=?", (rs["entry"],))
    v = c.supervise_view(db, S)
assert [(x["status"], x["safe_action"]) for x in v] == [("pending", "resume")], v
before = len(sent())
x = c.resume_unstarted(rs["entry"])
assert x["outcome"] == "resumed" and x["result"]["outcome"] == "delivered" and len(sent()) == before + 2, x
assert c.resume_unstarted(rs["entry"])["outcome"] == "refused" and len(sent()) == before + 2
# сбой до отправки → failed → resume; лимит возобновлений → блокер
F2 = "card-supervise-fail"
ff2 = card(F2)
rf2 = c._register_turn(F2, "worker:claude", event_id=final_turn(F2, [dict(path=str(write(ff2 / "f.md", "сбой")))]))
mode("presend_fail")
assert c.auto(rf2["entry"])["outcome"] == "failed"
with old.connect() as db:
    v = c.supervise_view(db, F2)
assert [(x["status"], x["safe_action"]) for x in v] == [("failed", "resume")], v
for _ in range(c.SUPERVISE_MAX_RESUMES):
    assert c.resume_unstarted(rf2["entry"])["result"]["outcome"] == "failed"
with old.connect() as db:
    v = c.supervise_view(db, F2)
assert [x["safe_action"] for x in v] == ["blocker"] and "лимит" in v[0]["reason"], v
assert c.resume_unstarted(rf2["entry"])["outcome"] == "refused"
mode("ok")
assert not any("сбой" in json.dumps(a, ensure_ascii=False) for a in sent())

print(json.dumps(dict(ok=True, db=str(DB), sent=len(sent()), cases=19), ensure_ascii=False))
