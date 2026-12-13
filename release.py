"""Шлюз выдачи сборок (инцидент APK 1.2.0, поручение оператора 2026-12-07).

Инцидент: исполнитель incident-example сам отправил 1.2.0 по брифу версии 18:49. В это время в его очереди
лежали недоставленные существенные правки: отклонение 1.1.0 (20:37), JSONL вместо HTML (20:39), итог предрелизного ревью (20:51/20:55).
Сохранение в буфере диспетчера выглядело как доставка, а выпуск никто не сверял с последней версией требований.

Правила, которые здесь ПРОВЕРЯЮТСЯ кодом (путь координатора `dispatch release-send`):
  * версия брифа = все требования карточки (@initial и каждое уточнение, кроме ключей minor-* и @unsolicited:*);
    любое новое существенное уточнение меняет версию и отменяет допуск всего, что прошло QA по прежней версии;
  * подтверждение Terra: каждое требование этой версии принято сессией исполнителя (accepted с квитанцией или delivered);
    pending/sending/failed — «в буфере», это не доставка;
  * QA координатора: запись по SHA-256 именно отправляемого файла, по той же версии брифа и тому же способу выдачи, вердикт pass;
  * версия брифа, подтверждение и SHA файла проверяются заново непосредственно перед вызовом отправки;
  * если чего-то нет — отправки нет, сборка остаётся внутренней, конкретные блокеры записываются в release_log.
Не проверяется кодом (только инструкция): исполнитель с полными правами технически может вызвать send-notes.py сам;
глобальный доступ к delivery channel не менялся по поручению.
"""
import contextlib
import hashlib
import json
import os
import sys
import subprocess
import time
from pathlib import Path

import delivery
import restart
import registry as old

SENDER = Path(os.environ.get("AGENT_STATUS_NOTES_SENDER", str(Path(__file__).resolve().parent / "senders" / "send-notes.py")))
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS release_qa(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, created REAL NOT NULL,
 file_path TEXT NOT NULL, file_sha256 TEXT NOT NULL, file_size INTEGER NOT NULL,
 brief_seq INTEGER NOT NULL, brief_hash TEXT NOT NULL, brief_keys TEXT NOT NULL,
 method TEXT NOT NULL, verdict TEXT NOT NULL, report TEXT NOT NULL, author TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS release_log(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, created REAL NOT NULL,
 file_path TEXT NOT NULL, file_sha256 TEXT NOT NULL, method TEXT NOT NULL, status TEXT NOT NULL,
 qa_entry INTEGER, brief_hash TEXT, blockers TEXT NOT NULL, receipt TEXT, author TEXT NOT NULL)""",
)
METHODS = ("mynotes:file",)


def ensure(db):
    for s in SCHEMA:
        db.execute(s)
    if "evidence" not in {r[1] for r in db.execute("PRAGMA table_info(release_log)")}:
        db.execute("ALTER TABLE release_log ADD COLUMN evidence TEXT")   # доказательство снятия эвристики mtime (released_member)


def released_member(db, task_id, digest, brief_hash):
    """Файл побайтно (sha256) совпадает с содержимым архива, который уже ВЫДАН по этой карточке (status=sent) по той же,
    текущей версии брифа, и архив не изменился. Тогда время изменения отдельного файла не довод против него:
    это же содержимое уже прошло QA и выдачу после последней правки. Только чтение; времена файлов не меняются."""
    import zipfile
    for r in db.execute("""SELECT entry,file_path,file_sha256,receipt FROM release_log WHERE task_id=? AND status='sent' AND brief_hash=?
                           ORDER BY entry DESC""", (task_id, brief_hash)).fetchall():
        z = Path(r["file_path"])
        if not z.is_file() or z.suffix.lower() != ".zip" or sha256(z) != r["file_sha256"]:
            continue
        try:
            with zipfile.ZipFile(z) as zf:
                for i in zf.infolist():
                    if not i.is_dir() and hashlib.sha256(zf.read(i)).hexdigest() == digest:
                        mid = None
                        try:
                            mid = json.loads(r["receipt"] or "{}").get("message_id")
                        except ValueError:
                            pass
                        return dict(release_entry=r["entry"], archive=str(z), archive_sha256=r["file_sha256"], member=i.filename,
                                    message_id=mid, brief_hash=brief_hash)
        except zipfile.BadZipFile:
            continue
    return None


SHA_HEX = __import__("re").compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])")


def author_attested(db, task_id, digest, v, qa):
    """Доказательство вместо времени файла: исполнитель ПОСЛЕ последней правки брифа письменно привязал именно эти байты
    (полный sha256) к текущей принятой ревизии (полный hash версии брифа), и координатор проверил этот sha по ней же (QA pass).
    Неоднозначность — блок: в ответе есть иной 64-hex, не являющийся этим sha или хешем версии брифа; ревизия не принята целиком;
    есть недоставленные/неучтённые правки, рестарт, правка брифа или открытая попытка. Только чтение, времена файлов не меняются."""
    if qa is None or qa["verdict"] != "pass" or qa["brief_hash"] != v["hash"]:
        return None
    rev = v["revisions"]
    if (v["undelivered"] or v["unapplied"] or v.get("restart") or v.get("brief_edited") or v.get("open_attempt")
            or rev["applied"]["hash"] != v["hash"] or not rev["applied"]["complete"]):
        return None
    run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone()[0]
    rows = delivery.brief_rows(delivery.rows(db, run))
    known = {delivery.revision_hash(rows[:i]) for i in range(1, len(rows) + 1)}
    last_seq = rev["latest"]["seq"]
    conv = db.execute("SELECT session FROM conversations WHERE run_id=?", (run,)).fetchone()
    for m in db.execute("SELECT * FROM messages WHERE run_id=? AND seq>=? AND answer IS NOT NULL ORDER BY seq DESC", (run, last_seq)):
        if delivery.stage_of(m) != "applied" or not conv or m["session"] != conv[0]:      # только этот запуск и текущая сессия
            continue
        found = set(SHA_HEX.findall(m["answer"].lower()))
        if digest in found and v["hash"] in found and not (found - known - {digest}):
            return dict(mode="author_attested_revision", source="answer", message_seq=m["seq"], request_key=m["request_key"], file_sha256=digest,
                        brief_hash=v["hash"], brief_seq=last_seq, qa_entry=qa["entry"])
    import completion   # структурное подтверждение: финал карточки этого запуска по текущей ревизии после правки (владелец — completion-example)
    c = completion.attestation(db, task_id, digest, v["hash"], v["last_change"]["created"])
    if c:
        return dict(mode="author_attested_revision", source="completion_manifest", completion_entry=c["entry"], path=c["path"],
                    file_sha256=digest, brief_hash=v["hash"], brief_seq=last_seq, qa_entry=qa["entry"], message_seq=None,
                    request_key=f"completion#{c['entry']}")
    return None


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _text(v, name, size=4096):
    if not isinstance(v, str) or not v.strip() or len(v.encode()) > size or "\0" in v:
        raise ValueError(f"release: поле {name} обязательно")
    return v.strip()


def substantive(key):
    return not (key.startswith("minor-") or key.startswith("@unsolicited:"))


def brief_version(db, task_id):
    """Версия требований карточки и состояние их доставки исполнителю (общая ревизия — delivery.revisions)."""
    row = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if row is None:
        raise ValueError("unknown task")
    rows = delivery.brief_rows(db.execute("SELECT * FROM messages WHERE run_id=? ORDER BY seq", (row[0],)).fetchall())
    stages = [(m, delivery.stage_of(m)) for m in rows]
    undelivered = [dict(key=m["request_key"], state=m["state"], stage=st, detail=m["detail"], since=old.utc(m["created"]))
                   for m, st in stages if st not in ("received", "applied")]
    unapplied = [dict(key=m["request_key"], since=old.utc(m["created"])) for m, st in stages if st == "received"]
    rev = delivery.revisions(db, row[0])
    initial = next((m for m in rows if m["request_key"] == "@initial"), None)
    brief = db.execute("SELECT brief FROM dispatch WHERE task_id=?", (task_id,)).fetchone()[0]
    edited = bool(initial and brief is not None and hashlib.sha256(brief.encode()).hexdigest() != initial["digest"])
    ensure(db)
    o = db.execute("SELECT entry,file_sha256,created FROM release_log WHERE task_id=? AND status='sending' ORDER BY entry LIMIT 1", (task_id,)).fetchone()
    return dict(seq=rev["latest"]["seq"], hash=rev["latest"]["hash"], keys=[m["request_key"] for m in rows], undelivered=undelivered,
                unapplied=unapplied, revisions=rev, brief_edited=edited,
                open_attempt=dict(entry=o[0], file_sha256=o[1], since=old.utc(o[2])) if o else None,
                restart=restart.pending_restart(db, task_id),
                last_change=dict(key=rows[-1]["request_key"], created=rows[-1]["created"], since=old.utc(rows[-1]["created"])) if rows else None)


def record_qa(task_id, file, method, verdict, report, author, brief_hash):
    """QA координатора по конкретному файлу. brief_hash — версия, по которой проверяли (защита от гонки с новой правкой)."""
    file = Path(_text(file, "file")).resolve(strict=True)
    if method not in METHODS:
        raise ValueError("release: способ выдачи должен быть одним из " + ", ".join(METHODS))
    if verdict not in ("pass", "fail"):
        raise ValueError("release: verdict pass или fail")
    report, author = _text(report, "report (путь и итог QA)", 8192), _text(author, "author", 256)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        v = brief_version(db, task_id)
        if brief_hash != v["hash"]:
            raise ValueError(f"release: QA проведён не по последней версии брифа (сейчас {v['hash'][:12]}…, ключи {v['keys'][-3:]})")
        db.execute("""INSERT INTO release_qa(task_id,created,file_path,file_sha256,file_size,brief_seq,brief_hash,brief_keys,method,verdict,report,author)
                      VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                   (task_id, time.time(), str(file), sha256(file), file.stat().st_size, v["seq"], v["hash"], json.dumps(v["keys"], ensure_ascii=False),
                    method, verdict, report, author))
        entry = db.execute("SELECT last_insert_rowid()").fetchone()[0]
    return dict(qa_entry=entry, file_sha256=sha256(file), brief_hash=v["hash"], verdict=verdict)


def check(task_id, file, method, db=None):
    """Все условия выдачи. Возвращает (blockers, qa, version, file_sha)."""
    blockers = []
    path = Path(file)
    if not path.is_file():
        return [f"файл не найден: {file}"], None, None, None
    digest = sha256(path)
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        ensure(db)
        v = brief_version(db, task_id)
        qa = db.execute("""SELECT * FROM release_qa WHERE task_id=? AND file_sha256=? ORDER BY entry DESC LIMIT 1""",
                        (task_id, digest)).fetchone()
        newer = [r[0] for r in db.execute("""SELECT m.request_key FROM messages m JOIN dispatch d USING(run_id)
                                              WHERE d.task_id=? AND m.seq>? ORDER BY m.seq""", (task_id, qa["brief_seq"] if qa else 0))]
        last = v.get("last_change")
        # «Собран раньше правки»: время файла ИЛИ эти же байты уже встречались в QA/журнале выдачи до правки (touch не освежает)
        stale_mtime = bool(last and (path.stat().st_mtime < last["created"] or db.execute(
            """SELECT 1 FROM release_qa WHERE task_id=? AND file_sha256=? AND created<? UNION ALL
               SELECT 1 FROM release_log WHERE task_id=? AND file_sha256=? AND created<? LIMIT 1""",
            (task_id, digest, last["created"], task_id, digest, last["created"])).fetchone()))
        ev = released_member(db, task_id, digest, v["hash"]) if stale_mtime else None
        att = author_attested(db, task_id, digest, v, qa) if stale_mtime and not ev else None
        dup = db.execute("""SELECT entry,status FROM release_log WHERE task_id=? AND file_sha256=? AND status IN ('sent','sent_superseded')
                            ORDER BY entry LIMIT 1""", (task_id, digest)).fetchone()
    if method not in METHODS:
        blockers.append(f"неизвестный способ выдачи {method}")
    if qa is None:
        blockers.append(f"нет QA координатора для этого файла (sha256 {digest[:12]}…)")
    else:
        if qa["verdict"] != "pass":
            blockers.append(f"QA #{qa['entry']} для этого файла: {qa['verdict']}")
        if qa["brief_hash"] != v["hash"]:
            later = [k for k in newer if substantive(k)]
            blockers.append(f"существенная правка после QA #{qa['entry']}: {', '.join(later) or 'версия брифа изменилась'} — допуск этой сборки отменён")
        if qa["method"] != method:
            blockers.append(f"способ выдачи {method} не совпадает с проверенным в QA ({qa['method']})")
    for u in v["undelivered"]:
        blockers.append(f"не подтверждено получение исполнителем: {u['key']} ({u['state']}{', ' + u['detail'] if u['detail'] else ''}, с {u['since']}) — буфер не доставка")
    if stale_mtime:
        if ev:
            v["mtime_waiver"] = dict(ev, reason=f"файл старше правки {last['key']}, но побайтно входит в выданный архив #{ev['release_entry']} "
                                                f"(QA и выдача по текущей версии брифа {v['hash'][:12]}…)")
        elif att:
            v["mtime_waiver"] = dict(att, reason=f"файл старше правки {last['key']}, но исполнитель ({att['source']}: {att['request_key']}) "
                                                 f"привязал этот sha к текущей ревизии {v['hash'][:12]}…, QA #{qa['entry']} pass по ней же")
        else:
            blockers.append(f"файл собран раньше последней правки брифа {last['key']} ({last['since']}) — сборка не может учитывать актуальную ревизию; "
                            "снять можно только доказательством: ответ исполнителя после правки с полным sha файла и полным hash текущей ревизии "
                            "+ QA pass по ней (touch не принимается)")
    if dup:
        blockers.append(f"этот файл (sha256 {digest[:12]}…) уже выдан: попытка #{dup['entry']} ({dup['status']}) — повторная выдача не делается")
    if not v["keys"]:
        blockers.append("у карточки нет ни одного требования (пустая версия брифа) — допуск невозможен")
    if v.get("brief_edited"):
        blockers.append("бриф карточки изменён через manage edit после старта и исполнителю не передан — передать правку clarify")
    if v.get("restart"):
        blockers.append(f"рестарт с новой ревизией брифа ({v['restart']['request_key']}) на шаге {v['restart']['step']} — исполнитель ещё не подтвердил ревизию")
    if v.get("open_attempt"):
        o = v["open_attempt"]
        blockers.append(f"попытка выдачи #{o['entry']} ({o['file_sha256'][:12]}…, с {o['since']}) без итога — сверить delivery channel и закрыть: release-resolve {o['entry']} sent|not_sent")
    for u in v["unapplied"]:
        blockers.append(f"правка {u['key']} получена сессией, но ещё не учтена (ход с ней не завершён ответом, с {u['since']})")
    return blockers, qa, v, digest


def _sender_argv(file, caption):
    override = os.environ.get("AGENT_STATUS_RELEASE_SENDER")
    if override:
        db = os.environ.get("AGENT_STATUS_DB", "")
        resolved = Path(db).resolve() if db else None
        if not (resolved and (resolved.is_relative_to(Path("/private/tmp")) or resolved.is_relative_to(Path("/private/var/folders")))):
            raise ValueError("release: подмена отправителя разрешена только для тестовой базы во временном каталоге")
        return [override, "--file", str(file), "--caption", caption]
    return [sys.executable, str(SENDER), "--file", str(file), "--caption", caption]


# Признаки того, что отправитель упал ДО отправки (ничего не ушло) — тексты send-notes.py (как в completion.NOT_SENT).
NOT_SENT = ("Ничего не отправлено", "SSH-туннель", "Нет действующего токена", "Проверка настроек не прошла",
            "getMe:", "getChat:", "Не удалось однозначно", "Файл .env", "file not found", "Адресат не в списке")


def classify(rc, out, err):
    """sent — есть Telegram message_id; send_failed — отправитель подтвердил, что не ушло (повтор допустим);
    sending — исход неизвестен (код 0 без message_id, «не подтверждена», неизвестная ошибка): попытка остаётся открытой."""
    if rc == 0:
        try:
            j = json.loads((out or "").strip().splitlines()[-1])
            if j.get("ok") and isinstance(j.get("message_id"), int):
                return "sent", None
        except (ValueError, IndexError, AttributeError):
            pass
        return "sending", "код 0 без message_id"
    e = (err or "").strip()
    if any(x in e for x in NOT_SENT) and "не подтверждена" not in e:
        return "send_failed", e[-300:]
    return "sending", (e[-300:] or f"код {rc}")


def send(task_id, file, method, caption, author):
    """Выпуск только через координатора. Проверка непосредственно перед отправкой; иначе сборка остаётся внутренней."""
    author = _text(author, "author", 256)
    caption = _text(caption, "caption", 1024)
    blockers, qa, v, digest = check(task_id, file, method)
    status, receipt, entry = "blocked_internal", None, None
    if not blockers:
        # Повторная проверка и запись намерения — одной транзакцией: решение о выдаче принимается в этот момент.
        # Вторая выдача того же или другого файла невозможна, пока у попытки нет итога (потеря результата ≠ повтор).
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            again, _, v2, digest2 = check(task_id, file, method, db=db)
            if again or v2["hash"] != v["hash"] or digest2 != digest:
                blockers = again or ["версия брифа или файл изменились перед отправкой"]
            else:
                entry = db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                                      VALUES (?,?,?,?,?,'sending',?,?,'[]',NULL,?)""",
                                   (task_id, time.time(), str(file), digest, method, qa["entry"], v["hash"], author)).lastrowid
    if entry is not None:
        try:
            r = subprocess.run(_sender_argv(file, caption), capture_output=True, text=True, timeout=600)
            status, why = classify(r.returncode, r.stdout, r.stderr)
            receipt = (r.stdout or "").strip()[-2000:]
        except subprocess.TimeoutExpired:
            status, why, receipt = "sending", "таймаут отправителя", None
        if status == "send_failed":
            blockers = [f"отправитель подтвердил, что ничего не ушло: {why}"]
        elif status == "sending":
            # Исход неизвестен: попытка остаётся открытой (sending) — повтор и другая выдача заблокированы до release-resolve.
            blockers = [f"исход отправки неизвестен ({why}) — сверить delivery channel и закрыть: release-resolve {{entry:{entry}, outcome: sent|not_sent}}; "
                        "повторять вслепую нельзя"]
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            after = brief_version(db, task_id)
            if status == "sent" and after["hash"] != v["hash"]:
                # Правка пришла, пока шла отправка: выдача уже состоялась — это фиксируется и показывается, а не скрывается.
                status = "sent_superseded"
                blockers = ["существенная правка поступила во время отправки — выданная сборка устарела, сообщить оператору"]
            db.execute("UPDATE release_log SET status=?,blockers=?,receipt=?,evidence=? WHERE entry=?",
                       (status, json.dumps(blockers, ensure_ascii=False), receipt,
                        json.dumps(v.get("mtime_waiver"), ensure_ascii=False) if v and v.get("mtime_waiver") else None, entry))
    else:
        with old.connect() as db:
            ensure(db)
            db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author)
                          VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                       (task_id, time.time(), str(file), digest or "", method, status, qa["entry"] if qa else None,
                        v["hash"] if v else None, json.dumps(blockers, ensure_ascii=False), receipt, author))
    return dict(task_id=task_id, file=str(file), file_sha256=digest, status=status, blockers=blockers,
                brief_version=v and dict(seq=v["seq"], hash=v["hash"]), receipt=receipt, evidence=v and v.get("mtime_waiver"),
                entry=entry, note=None if status in ("sent", "sent_superseded") else
                ("исход неизвестен — попытка открыта до release-resolve" if status == "sending" else "сборка остаётся внутренней; оператору не отправлялась"))


def reissue_check(task_id, file, archive_entry, request, db=None):
    """Повторная выдача ОТДЕЛЬНОГО файла из архива, уже выданного по этой карточке, — по версии брифа ЭТОГО архива.
    Не выпуск текущей итерации: допуск текущей ревизии не используется и не меняется. Возвращает (blockers, evidence, sha)."""
    import zipfile
    blockers = []
    path = Path(file)
    if not path.is_file():
        return [f"файл не найден: {file}"], None, None
    if not isinstance(request, str) or len(request.strip()) < 10:
        blockers.append("нужна ссылка на явный отдельный запрос (request: кто/когда/где попросил), не короче 10 символов")
    if path.suffix.lower() in (".apk", ".aab", ".ipa", ".zip"):
        blockers.append("повторная выдача из архива — только для отдельных документов; APK/релизы и сами архивы — только release-qa → release-send")
    digest = sha256(path)
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        ensure(db)
        a = db.execute("SELECT * FROM release_log WHERE entry=? AND task_id=?", (archive_entry, task_id)).fetchone()
        qa = db.execute("SELECT * FROM release_qa WHERE entry=?", (a["qa_entry"],)).fetchone() if a and a["qa_entry"] else None
        dup = db.execute("""SELECT entry,status FROM release_log WHERE task_id=? AND file_sha256=? AND status IN ('sent','sent_superseded')
                            ORDER BY entry LIMIT 1""", (task_id, digest)).fetchone()
        o = db.execute("SELECT entry FROM release_log WHERE task_id=? AND status='sending' LIMIT 1", (task_id,)).fetchone()
    ev = None
    if a is None:
        blockers.append(f"выдача #{archive_entry} этой карточки не найдена")
    elif a["status"] != "sent":
        blockers.append(f"архив #{archive_entry} не выдан штатно (status {a['status']}) — повторять из него нечего")
    else:
        z = Path(a["file_path"])
        if not z.is_file() or sha256(z) != a["file_sha256"]:
            blockers.append(f"архив #{archive_entry} изменён или отсутствует — содержимое не доказуемо")
        elif qa is None or qa["verdict"] != "pass" or qa["file_sha256"] != a["file_sha256"] or qa["brief_hash"] != a["brief_hash"]:
            blockers.append(f"у архива #{archive_entry} нет QA pass по его версии брифа")
        else:
            try:
                with zipfile.ZipFile(z) as zf:
                    member = next((i.filename for i in zf.infolist() if not i.is_dir() and hashlib.sha256(zf.read(i)).hexdigest() == digest), None)
            except zipfile.BadZipFile:
                member = None
            if member is None:
                blockers.append(f"файл (sha256 {digest[:12]}…) не входит побайтно в архив #{archive_entry}")
            else:
                try:
                    mid = json.loads(a["receipt"] or "{}").get("message_id")
                except ValueError:
                    mid = None
                ev = dict(mode="reissue_from_archive", archive_entry=archive_entry, archive=str(z), archive_sha256=a["file_sha256"],
                          archive_message_id=mid, archive_qa_entry=qa["entry"], member=member, brief_hash=a["brief_hash"],
                          request=(request or "").strip()[:1000])
    if dup:
        blockers.append(f"этот файл (sha256 {digest[:12]}…) уже выдан: попытка #{dup['entry']} ({dup['status']}) — повторная выдача не делается")
    if o:
        blockers.append(f"попытка выдачи #{o['entry']} без итога — сверить delivery channel и закрыть release-resolve")
    return blockers, ev, digest


def reissue(task_id, file, archive_entry, request, caption, author):
    """Выдача отдельного файла из ранее выданного архива по прямому запросу. Подпись помечается кодом (версия архива, не новая
    итерация); в журнал пишется версия брифа АРХИВА; неизвестный исход — открытая попытка до release-resolve."""
    author = _text(author, "author", 256)
    caption = _text(caption, "caption", 700)
    blockers, ev, digest = reissue_check(task_id, file, archive_entry, request)
    status, receipt, entry = "blocked_internal", None, None
    if not blockers:
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            again, ev2, digest2 = reissue_check(task_id, file, archive_entry, request, db=db)
            if again or digest2 != digest:
                blockers = again or ["файл изменился перед отправкой"]
            else:
                entry = db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author,evidence)
                                      VALUES (?,?,?,?,?,'sending',?,?,'[]',NULL,?,?)""",
                                   (task_id, time.time(), str(file), digest, "mynotes:file", ev["archive_qa_entry"], ev["brief_hash"], author,
                                    json.dumps(ev, ensure_ascii=False))).lastrowid
    if entry is not None:
        mark = (f"Из ранее выданного архива{' (delivery channel ' + str(ev['archive_message_id']) + ')' if ev.get('archive_message_id') else ''}, "
                f"версия брифа {ev['brief_hash'][:8]} — не новая итерация. ")
        try:
            r = subprocess.run(_sender_argv(file, (mark + caption)[:1024]), capture_output=True, text=True, timeout=600)
            status, why = classify(r.returncode, r.stdout, r.stderr)
            receipt = (r.stdout or "").strip()[-2000:]
        except subprocess.TimeoutExpired:
            status, why, receipt = "sending", "таймаут отправителя", None
        if status == "send_failed":
            blockers = [f"отправитель подтвердил, что ничего не ушло: {why}"]
        elif status == "sending":
            blockers = [f"исход отправки неизвестен ({why}) — сверить delivery channel и закрыть: release-resolve {{entry:{entry}}}; повторять вслепую нельзя"]
        with old.connect() as db:
            db.execute("UPDATE release_log SET status=?,blockers=?,receipt=? WHERE entry=?", (status, json.dumps(blockers, ensure_ascii=False), receipt, entry))
    else:
        with old.connect() as db:
            ensure(db)
            db.execute("""INSERT INTO release_log(task_id,created,file_path,file_sha256,method,status,qa_entry,brief_hash,blockers,receipt,author,evidence)
                          VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                       (task_id, time.time(), str(file), digest or "", "mynotes:file", status, ev["archive_qa_entry"] if ev else None,
                        ev["brief_hash"] if ev else None, json.dumps(blockers, ensure_ascii=False), None, author,
                        json.dumps(ev, ensure_ascii=False) if ev else None))
    return dict(task_id=task_id, file=str(file), file_sha256=digest, status=status, blockers=blockers, evidence=ev, receipt=receipt, entry=entry,
                note="выдача байтов ранее выданного архива по его версии брифа; допуск текущей ревизии не затронут")


def resolve(task_id, entry, outcome, receipt, author):
    """Закрыть попытку без итога (процесс оборвался во время отправки) после ручной сверки delivery channel."""
    if outcome not in ("sent", "not_sent"):
        raise ValueError("release: outcome sent или not_sent")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        if not db.execute("UPDATE release_log SET status=?,receipt=?,author=author||' / resolved: '||? WHERE entry=? AND task_id=? AND status='sending'",
                          ("sent" if outcome == "sent" else "send_failed", _text(receipt, "receipt (message_id или итог сверки)", 2000),
                           _text(author, "author", 256), entry, task_id)).rowcount:
            raise ValueError("release: нет незакрытой попытки с таким номером")
    return dict(task_id=task_id, entry=entry, status=outcome)


def status(task_id):
    with old.connect() as db:
        ensure(db)
        v = brief_version(db, task_id)
        qa = [dict(r) for r in db.execute("SELECT entry,created,file_path,file_sha256,brief_hash,method,verdict,author FROM release_qa WHERE task_id=? ORDER BY entry", (task_id,))]
        log = [dict(r) for r in db.execute("SELECT entry,created,file_path,file_sha256,status,blockers,receipt FROM release_log WHERE task_id=? ORDER BY entry", (task_id,))]
    for q in qa:
        q["admitted"] = q["verdict"] == "pass" and q["brief_hash"] == v["hash"] and not v["undelivered"] and not v["unapplied"]
        q["created"] = old.utc(q["created"])
    for entry in log:
        entry["created"] = old.utc(entry["created"])
        entry["blockers"] = json.loads(entry["blockers"])
    return dict(task_id=task_id, brief_version=v, qa=qa, releases=log)
