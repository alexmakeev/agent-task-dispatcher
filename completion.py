"""Завершение карточки: финальный манифест → регистрация → приёмка координатором → доставка в delivery channel.

Поручение оператора (2026-12-08, карточка completion-example, связана с handoff-example).

Разделение ролей (проверяется кодом):
  * исполнитель пишет манифест `<materials_dir>/completion/manifest.json` (схема completion/v1);
  * хук или адаптер (Stop-хук Claude/Codex/agy или воркер диспетчера в конце хода) ТОЛЬКО вызывает register():
    ничего не отправляет и ничего не принимает;
  * конец хода ≠ завершение карточки: без манифеста конец хода ничего не регистрирует;
  * приёмку (accept) и доставку (deliver) выполняет координатор. Доставка возможна только после accepted
    и свежей проверки маршрута (route-check), по одной записи за вызов. Массовой рассылки нет.

Правила выдачи (из инструкции координатора):
  * до 5 файлов включительно — отдельными документами, 6 и более — одним ZIP, если пользователь не указал иное
    (packaging zip|separate с причиной: при приёмке или в манифесте; zip_exception = separate) — предпочтение оператора 2026-12-08;
  * APK и релизы этим путём не отправляются: маршрут release-qa → release-send (release.py);
    для бенчмарка нужен ровно один APK;
  * квитанция — Telegram message_id. Если исход неясен (uncertain), запись блокируется
    до ручной сверки (resolve), слепого повтора нет. Повтор разрешён только при явном failed:
    отправитель подтвердил, что ничего не ушло.

Статусы в БД разделены:
  completion_result.result_status    registered | invalid | superseded
  completion_result.acceptance       pending | accepted | rejected
  completion_delivery.status         sending | delivered | failed | uncertain  (по каждому элементу: текст/файл/ZIP)
  сводный delivery_status карточки   not_accepted | release_gate | blocked | pending | partial | delivered | failed | uncertain
"""
import argparse
import contextlib
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from urllib.parse import unquote, urlparse

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import registry as old  # noqa: E402

SCHEMA_ID = "completion/v1"
STATUSES = ("completed", "partial", "failed", "blocked")
KINDS = ("file", "report", "archive", "apk", "release", "benchmark-apk", "log", "data")
RELEASE_KINDS = {"apk", "release", "benchmark-apk"}
RELEASE_SUFFIXES = {".apk", ".aab", ".ipa", ".dmg", ".pkg", ".msi", ".exe", ".appimage"}
SECRET_NAMES = re.compile(r"(?i)(^\.env(\..*)?$|^id_(rsa|ed25519|ecdsa)|\.pem$|\.key$|\.p12$|credentials|secret|token|\.sqlite(-wal|-shm)?$|^recipient\.json$)")
MAX_ARTIFACTS = 50
# Глобальное предпочтение оператора (2026-12-08, заменяет порог «3»): до 5 файлов включительно — отдельными документами,
# 6 и более — одним ZIP, если пользователь не указал иное (packaging zip|separate с причиной). APK — всегда одним файлом через шлюз.
ZIP_MIN_FILES = 6
MAX_SUMMARY = 1500
MAX_FILE = 2 * 1024 ** 3  # предел локального Bot API
ROUTE_TTL = 30 * 60
SENDER = Path(os.environ.get("AGENT_STATUS_NOTES_SENDER", str(Path(__file__).resolve().parent / "senders" / "send-notes.py")))
PYTHON = sys.executable
# Признаки того, что отправитель упал ДО отправки (ничего не ушло) — повтор безопасен.
NOT_SENT = ("Ничего не отправлено", "SSH-туннель", "Нет действующего токена", "Проверка настроек не прошла",
            "getMe:", "getChat:", "Не удалось однозначно", "Файл .env", "file not found", "Адресат не в списке")
HARNESS_OF = {"claude": "claude", "astra": "codex", "codex": "codex", "neon": "agy", "agy": "agy"}

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS completion_result(
 entry INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks, run_id TEXT NOT NULL, created REAL NOT NULL,
 manifest_key TEXT NOT NULL UNIQUE, manifest TEXT NOT NULL, revision_seq INTEGER, revision_hash TEXT,
 status TEXT NOT NULL, summary TEXT NOT NULL, artifacts TEXT NOT NULL, delivery_kind TEXT NOT NULL,
 result_status TEXT NOT NULL, errors TEXT NOT NULL, warnings TEXT NOT NULL, source TEXT NOT NULL,
 acceptance TEXT NOT NULL DEFAULT 'pending', accepted_at REAL, accepted_by TEXT, acceptance_report TEXT,
 zip_exception TEXT, superseded_by INTEGER)""",
    """CREATE TABLE IF NOT EXISTS completion_events(
 seq INTEGER PRIMARY KEY, task_id TEXT, source TEXT NOT NULL, event_id TEXT NOT NULL, created REAL NOT NULL,
 outcome TEXT NOT NULL, entry INTEGER, detail TEXT, UNIQUE(source, event_id))""",
    """CREATE TABLE IF NOT EXISTS completion_roots(
 task_id TEXT NOT NULL REFERENCES tasks, root TEXT NOT NULL, added_by TEXT NOT NULL, created REAL NOT NULL,
 PRIMARY KEY(task_id, root))""",
    """CREATE TABLE IF NOT EXISTS completion_delivery(
 item INTEGER PRIMARY KEY, entry INTEGER NOT NULL REFERENCES completion_result(entry), idem_key TEXT NOT NULL UNIQUE,
 kind TEXT NOT NULL, file_path TEXT, file_sha256 TEXT, caption TEXT, status TEXT NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0, message_id INTEGER, receipt TEXT, error TEXT,
 created REAL NOT NULL, updated REAL NOT NULL, author TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS completion_policy(
 seq INTEGER PRIMARY KEY, mode TEXT NOT NULL, enabled_at REAL NOT NULL, author TEXT NOT NULL, reason TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS completion_auto(
 seq INTEGER PRIMARY KEY, entry INTEGER NOT NULL, at REAL NOT NULL, step TEXT NOT NULL, outcome TEXT NOT NULL,
 detail TEXT NOT NULL, actor TEXT NOT NULL, dry_run INTEGER NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS completion_release_owner(
 seq INTEGER PRIMARY KEY, scope TEXT NOT NULL, task_id TEXT NOT NULL, author TEXT NOT NULL, reason TEXT NOT NULL, created REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS completion_auto_claim(
 entry INTEGER PRIMARY KEY, pid INTEGER NOT NULL, at REAL NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS completion_route(
 seq INTEGER PRIMARY KEY, checked_at REAL NOT NULL, ok INTEGER NOT NULL, detail TEXT NOT NULL, author TEXT NOT NULL)""",
)


def ensure(db):
    for s in SCHEMA:
        db.execute(s)
    cols = {r[1] for r in db.execute("PRAGMA table_info(completion_result)")}
    if "packaging" not in cols:
        db.execute("ALTER TABLE completion_result ADD COLUMN packaging TEXT")  # «zip:<причина>» | «separate:<причина>»


def _now():
    return time.time()


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _text(v, name, size=4096):
    if not isinstance(v, str) or not v.strip() or len(v.encode()) > size or "\0" in v:
        raise ValueError(f"completion: поле {name} обязательно (строка до {size} байт)")
    return v.strip()


def materials(task_id):
    if not old.ID.fullmatch(task_id or ""):
        raise ValueError("completion: неверный task_id")
    return old.DB.parent / (old.DB.stem + "-files") / "tasks" / task_id


def manifest_path(task_id):
    return materials(task_id) / "completion" / "manifest.json"


def _revision(db, run_id, level="latest"):
    try:
        import delivery
        return delivery.revisions(db, run_id)[level]
    except Exception:  # noqa: BLE001 — старые базы без messages: ревизия неизвестна, не падаем
        return dict(seq=0, hash=None, keys=0)


def _session_revision(db, run_id):
    """Наибольший префикс брифа, который сессия получила, плюс сообщение идущего хода (исполнитель его сейчас выполняет;
    у Neon эха message_id нет, поэтому без этого шаблон, взятый внутри хода, давал бы пустую ревизию)."""
    try:
        import delivery
        rows = delivery.brief_rows(delivery.rows(db, run_id))
    except Exception:  # noqa: BLE001
        return dict(seq=0, hash=None, keys=0)
    n = 0
    while n < len(rows) and (delivery.stage_of(rows[n]) in ("received", "applied")
                             or (rows[n]["state"] in ("sending", "accepted") and rows[n]["answer"] is None
                                 and not (rows[n]["detail"] or "").startswith("steered_into:"))):
        n += 1
    return dict(seq=rows[n - 1]["seq"] if n else 0, hash=delivery.revision_hash(rows[:n]), keys=n)


def _undelivered_brief(db, run_id):
    """Правки брифа, которые сохранены, но сессией не получены (handoff-example: урок APK 1.2.0 — результат по ним не проверен)."""
    try:
        import delivery
        rv = delivery.revisions(db, run_id)
    except Exception:  # noqa: BLE001
        return []
    return [] if rv["received"]["complete"] else rv["received"]["missing"]


def _scoped_roots(db, task_id, shared=None):
    """При общей папке: разрешённые пути строго внутри непересекающихся owned_paths этой карточки."""
    import dispatcher as d
    row = db.execute("SELECT folder FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if not row or not row[0] or not Path(row[0]).is_absolute():
        return []
    mine_folder = str(Path(row[0]).resolve())
    wm, op, _sl, _ad = d.task_lease_spec(db, task_id, default_mode=None)
    if wm != "scoped_write" or not op or "." in op:
        return []
    others = shared_with(db, task_id) if shared is None else shared
    for tid in others:
        orow = db.execute("SELECT folder FROM dispatch WHERE task_id=?", (tid,)).fetchone()
        if not orow or not orow[0] or not Path(orow[0]).is_absolute():
            continue
        owm, oop, _osl, _oad = d.task_lease_spec(db, tid, default_mode="exclusive")
        if owm == "read_only":
            continue
        other_paths = oop if owm == "scoped_write" and oop else ["."]
        if d.owned_paths_overlap(mine_folder, op, str(Path(orow[0]).resolve()), other_paths):
            return []
    base = Path(mine_folder)
    return [base / p for p in op]


def _scope_violation(db, task_id, run_id):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='folder_leases'").fetchone():
        return None
    r = db.execute(
        "SELECT scope_violation FROM folder_leases WHERE task_id=? AND run_id=? AND scope_violation IS NOT NULL ORDER BY created DESC LIMIT 1",
        (task_id, run_id),
    ).fetchone()
    if not r or not r[0]:
        return None
    try:
        return json.loads(r[0])
    except ValueError:
        return {"files": [], "raw": r[0]}


def roots(db, task_id):
    """Разрешённые каталоги карточки: её материалы, рабочая папка карточки (или непересекающиеся owned_paths при общей папке) и каталоги, добавленные координатором."""
    ensure(db)
    out = [materials(task_id)]
    row = db.execute("SELECT folder FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if row and row[0] and Path(row[0]).is_absolute() and Path(row[0]).resolve() != Path("/"):
        shared = shared_with(db, task_id)
        if not shared:
            out.append(Path(row[0]))
        else:
            out += _scoped_roots(db, task_id, shared=shared)
    out += [Path(r[0]) for r in db.execute("SELECT root FROM completion_roots WHERE task_id=? ORDER BY root", (task_id,))]
    seen, res = set(), []
    for r in out:
        try:
            rr = r.resolve()
        except OSError:
            continue
        if rr not in seen:
            seen.add(rr)
            res.append(rr)
    return res


def shared_with(db, task_id):
    """Другие неархивные карточки, чья рабочая папка совпадает с папкой карточки или вложена в неё (в любую сторону).
    Такая папка не доказывает принадлежность файла задаче — разрешённым каталогом она становится только через add-root."""
    row = db.execute("SELECT folder FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if not row or not row[0] or not Path(row[0]).is_absolute():
        return []
    mine = Path(row[0]).resolve()
    out = []
    for tid, folder in db.execute("SELECT task_id,folder FROM dispatch WHERE task_id<>? AND archived=0 AND folder IS NOT NULL", (task_id,)):
        # Пустая/относительная папка разрешилась бы в cwd процесса — результат зависел бы от того, откуда вызван dispatch.
        if not folder or not Path(folder).is_absolute():
            continue
        try:
            f = Path(folder).resolve()
        except (OSError, RuntimeError):
            continue
        if f == mine or f.is_relative_to(mine) or mine.is_relative_to(f):
            out.append(tid)
    return out


def add_root(task_id, root, author):
    root = Path(_text(root, "root")).resolve(strict=True)
    if not root.is_dir() or root == Path("/") or root == Path.home():
        raise ValueError("completion: разрешённый каталог должен быть существующей папкой (не / и не домашняя)")
    with old.connect() as db:
        ensure(db)
        if db.execute("SELECT 1 FROM dispatch WHERE task_id=?", (task_id,)).fetchone() is None:
            raise ValueError("unknown task")
        db.execute("INSERT OR IGNORE INTO completion_roots VALUES (?,?,?,?)", (task_id, str(root), _text(author, "author", 256), _now()))
    return dict(task_id=task_id, root=str(root))


def _other_materials(task_id, path):
    base = (old.DB.parent / (old.DB.stem + "-files") / "tasks").resolve()
    if path.is_relative_to(base):
        rel = path.relative_to(base).parts
        return bool(rel) and rel[0] != task_id
    return False


def check_artifact(db, task_id, a, allowed):
    """Проверка одного артефакта: доступность, принадлежность задаче, разрешённый каталог. Возвращает (record, errors)."""
    errs = []
    if not isinstance(a, dict):
        return None, ["артефакт должен быть объектом {path|uri, kind}"]
    kind = a.get("kind", "file")
    if kind not in KINDS:
        errs.append(f"неизвестный kind {kind!r}")
    raw = a.get("path") or a.get("uri")
    if not isinstance(raw, str) or not raw or "\0" in raw:
        return None, ["у артефакта нет path/uri"]
    rec = dict(kind=kind, role=str(a.get("role") or "")[:200], source=raw)
    if a.get("uri") and not a.get("path"):
        u = urlparse(raw)
        if u.scheme == "file":
            raw = unquote(u.path)
        elif u.scheme == "https":
            rec.update(uri=raw, local=False, verified=False)
            return rec, [] if not errs else errs
        else:
            return None, [f"схема URI {u.scheme!r} не разрешена (только file:// и https://)"]
    p = Path(raw)
    if not p.is_absolute():
        return None, [f"путь не абсолютный: {raw}"]
    try:
        lst = os.lstat(p)
        real = p.resolve(strict=True)
    except OSError as e:
        return None, [f"файл недоступен: {raw} ({type(e).__name__})"]
    if stat.S_ISLNK(lst.st_mode) and real != p:
        rec["symlink_to"] = str(real)
    if not real.is_file():
        return None, [f"не обычный файл: {raw}"]
    if not os.access(real, os.R_OK):
        errs.append(f"файл не читается: {raw}")
    if not any(real.is_relative_to(r) for r in allowed):
        errs.append(f"файл вне разрешённых каталогов карточки: {real}")
    if _other_materials(task_id, real):
        errs.append(f"файл принадлежит материалам другой карточки: {real}")
    if SECRET_NAMES.search(real.name):
        errs.append(f"имя похоже на секрет/служебную базу, выдача запрещена: {real.name}")
    size = real.stat().st_size
    if size > MAX_FILE:
        errs.append(f"файл больше 2 ГБ: {real}")
    digest = sha256(real)
    if a.get("sha256") and a["sha256"] != digest:
        errs.append(f"sha256 в манифесте не совпадает с файлом: {real.name}")
    rec.update(path=str(real), sha256=digest, size=size, mtime=real.stat().st_mtime, local=True,
               release=kind in RELEASE_KINDS or real.suffix.lower() in RELEASE_SUFFIXES)
    return rec, errs


def _canonical(m):
    return json.dumps(m, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def register(manifest, source, event_id=None, db=None):
    """Единственное действие хука/адаптера. Идемпотентно по (source,event_id) и по содержимому манифеста."""
    source = _text(source, "source", 128)
    own = db is None
    released_folders = []
    with (old.connect() if own else contextlib.nullcontext(db)) as db:
        if own:
            db.execute("BEGIN IMMEDIATE")
        ensure(db)
        task_id = manifest.get("task_id") if isinstance(manifest, dict) else None
        if event_id is not None:
            ev = db.execute("SELECT outcome,entry FROM completion_events WHERE source=? AND event_id=?", (source, event_id)).fetchone()
            if ev:
                return dict(outcome="duplicate_event", entry=ev["entry"], first_outcome=ev["outcome"], task_id=task_id)
        res = _register(db, manifest, source)
        if res.get("outcome") == "registered" and isinstance(task_id, str):
            import dispatcher as d
            released_folders = d.release_leases_in_db(db, task_id=task_id)
        if event_id is not None:
            db.execute("INSERT INTO completion_events(task_id,source,event_id,created,outcome,entry,detail) VALUES (?,?,?,?,?,?,?)",
                       (task_id if isinstance(task_id, str) else None, source, event_id, _now(), res["outcome"], res.get("entry"),
                        json.dumps(res.get("errors") or [], ensure_ascii=False)))
    if own and released_folders:
        import dialogue
        for f in released_folders:
            with contextlib.suppress(Exception):
                dialogue.wake_queued(f)
    return res


def _register(db, m, source):
    errors, warnings = [], []
    if isinstance(m, dict) and m.get("_parse_error"):
        errors.append("финальный манифест не разобран: " + str(m["_parse_error"])[:300])
    if not isinstance(m, dict):
        return dict(outcome="rejected", errors=["манифест не объект JSON"])
    if m.get("schema") != SCHEMA_ID:
        errors.append(f"schema должна быть {SCHEMA_ID}")
    task_id = m.get("task_id")
    row = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone() if isinstance(task_id, str) else None
    if row is None:
        # Нечего привязать: запись невозможна (нет FK). Видимый отказ, а не тишина.
        return dict(outcome="rejected", errors=[f"неизвестная карточка {task_id!r}"])
    run_id = row[0]
    if m.get("run_id") != run_id:
        errors.append(f"run_id манифеста {m.get('run_id')!r} не совпадает с текущим запуском карточки {run_id}")
    rev = m.get("revision") or {}
    latest = _revision(db, run_id)
    if not isinstance(rev, dict) or not rev.get("hash"):
        errors.append("нет revision.hash — неизвестно, по какой версии брифа сделан результат")
    elif latest.get("hash") and rev["hash"] != latest["hash"]:
        warnings.append(f"stale_revision: результат по ревизии {str(rev['hash'])[:12]}…, текущая {latest['hash'][:12]}… — приёмка запрещена")
    status = m.get("status")
    if status not in STATUSES:
        errors.append(f"status должен быть одним из {', '.join(STATUSES)}")
    summary = m.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        errors.append("нет короткой сводки summary")
        summary = ""
    elif len(summary) > MAX_SUMMARY:
        errors.append(f"summary длиннее {MAX_SUMMARY} символов — нужна короткая сводка")
    arts = m.get("artifacts") or []
    if not isinstance(arts, list) or len(arts) > MAX_ARTIFACTS:
        errors.append(f"artifacts: список до {MAX_ARTIFACTS} элементов")
        arts = []
    allowed = roots(db, task_id)
    shared = shared_with(db, task_id)
    if shared and not _scoped_roots(db, task_id, shared=shared):
        warnings.append(f"рабочая папка общая с {len(shared)} карточками — она не считается каталогом задачи; "
                        "файлы — в материалах карточки или в каталоге, добавленном координатором (completion add-root)")
    recs = []
    for a in arts:
        rec, e = check_artifact(db, task_id, a, allowed)
        errors += e
        if rec:
            recs.append(rec)
    dk = (m.get("delivery") or {}).get("kind", "files")
    pk = (m.get("delivery") or {}).get("packaging")
    if pk is not None and (pk not in ("zip", "separate") or len(str((m.get("delivery") or {}).get("packaging_reason") or "").strip()) < 10):
        errors.append("delivery.packaging: zip | separate и packaging_reason (чьё указание, не короче 10 символов)")
    if dk not in ("notify", "files", "release", "benchmark"):
        errors.append("delivery.kind: notify | files | release | benchmark")
    if status == "completed" and not recs and dk != "notify":
        warnings.append("completed без артефактов — будет только текстовое уведомление")
    # Ключ идемпотентности — смысл результата (а не байты JSON и не время события): тот же манифест из хука и из воркера = одна запись.
    key = hashlib.sha256(_canonical(dict(t=task_id, r=m.get("run_id"), v=rev.get("hash") if isinstance(rev, dict) else None,
                                         s=status, sum=summary, dk=dk,
                                         a=sorted((r.get("path") or r.get("uri"), r.get("sha256")) for r in recs))).encode()).hexdigest()
    dup = db.execute("SELECT entry,result_status FROM completion_result WHERE manifest_key=?", (key,)).fetchone()
    rstatus = "invalid" if errors else "registered"
    if dup and not (dup["result_status"] == "invalid" and rstatus == "registered"):
        return dict(outcome="duplicate_manifest", entry=dup["entry"], result_status=dup["result_status"], task_id=task_id)
    if dup:
        # Тот же манифест был невалиден (например, каталог не был разрешён), теперь проходит: перепроверенная запись, не дубль и не тупик.
        entry = dup["entry"]
        db.execute("""UPDATE completion_result SET artifacts=?,errors=?,warnings=?,result_status='registered',source=?,created=? WHERE entry=?""",
                   (json.dumps(recs, ensure_ascii=False), "[]", json.dumps(warnings + ["revalidated: прежде invalid"], ensure_ascii=False),
                    source, _now(), entry))
    else:
        entry = db.execute("""INSERT INTO completion_result(task_id,run_id,created,manifest_key,manifest,revision_seq,revision_hash,status,summary,
                          artifacts,delivery_kind,result_status,errors,warnings,source) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                       (task_id, run_id, _now(), key, _canonical(m), rev.get("seq") if isinstance(rev, dict) else None,
                        rev.get("hash") if isinstance(rev, dict) else None, status or "", summary, json.dumps(recs, ensure_ascii=False),
                        dk, rstatus, json.dumps(errors, ensure_ascii=False), json.dumps(warnings, ensure_ascii=False), source)).lastrowid
    if rstatus == "registered":
        # Второе завершение той же карточки заменяет прежнее, ещё не доставленное (доставленное остаётся в истории как есть).
        for prev in db.execute("""SELECT entry FROM completion_result WHERE task_id=? AND entry<>? AND result_status='registered'""", (task_id, entry)).fetchall():
            delivered = db.execute("SELECT 1 FROM completion_delivery WHERE entry=? AND status IN ('delivered','sending','uncertain')", (prev[0],)).fetchone()
            if not delivered:
                db.execute("UPDATE completion_result SET result_status='superseded',superseded_by=? WHERE entry=?", (entry, prev[0]))
    return dict(outcome=rstatus, entry=entry, task_id=task_id, errors=errors, warnings=warnings)


def skeleton(task_id):
    """Шаблон манифеста с текущими task/run/revision — исполнитель заполняет status, summary, artifacts."""
    with old.connect() as db:
        row = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            raise ValueError("unknown task")
        # Ревизия, которую сессия ПОЛУЧИЛА, а не последняя сохранённая: иначе исполнитель «подтвердит» правки, которых не видел.
        rev = _session_revision(db, row[0])
    return dict(schema=SCHEMA_ID, task_id=task_id, run_id=row[0], revision=dict(seq=rev["seq"], hash=rev["hash"]),
                status="completed", summary="", artifacts=[], delivery=dict(kind="files"),
                _write_to=str(manifest_path(task_id)),
                _rules="конец хода ≠ завершение: финал — только когда карточка завершена: блок ```completion-manifest <JSON> ``` в последнем ответе "
                       "(или этот JSON в _write_to); пути — абсолютные, внутри разрешённых каталогов; "
                       "APK/релиз — delivery.kind=release (benchmark — ровно один APK); ничего не отправляй сам")


FENCE = re.compile(r"```completion-manifest[ \t]*\n(.*?)\n```", re.S)


def manifest_from_answer(answer):
    """Явный структурированный финал хода: последний блок ```completion-manifest … ``` в ответе. (None, None) — блока нет."""
    if not isinstance(answer, str):
        return None, None
    blocks = FENCE.findall(answer)
    if not blocks:
        return None, None
    try:
        m = json.loads(blocks[-1])
    except ValueError as e:
        return None, f"JSON блока completion-manifest не разобран: {e}"
    return (m, None) if isinstance(m, dict) else (None, "блок completion-manifest должен быть объектом JSON")


def _turn_answer(task_id, source, event_id):
    """Ответ хода, о котором сообщил воркер (event_id = «<session>:<message_id>»): только сообщение ЭТОЙ карточки
    и ЭТОЙ сессии. Берётся из БД, dialogue.py не меняется."""
    if not (source.startswith("worker:") and event_id and ":" in event_id):
        return None
    session, mid = event_id.split(":", 1)
    with old.connect() as db:
        r = db.execute("""SELECT m.answer,m.session FROM messages m JOIN dispatch d USING(run_id) WHERE m.message_id=? AND d.task_id=?""",
                       (mid, task_id)).fetchone()
    if r is None or (r["session"] and session not in ("None", "") and r["session"] != session):
        return None
    return r[0]


def register_file(task_id, source, event_id=None, path=None, answer=None):
    """Регистрация финала хода. Приоритет: блок completion-manifest в ответе этого хода, затем файл manifest.json."""
    res = _register_turn(task_id, source, event_id, path, answer)
    if res.get("outcome") == "registered" and res.get("entry") and not source.startswith("cli"):
        res["auto"] = spawn_auto(res["entry"])
    return res


def _register_turn(task_id, source, event_id=None, path=None, answer=None):
    if path is None:
        ans = answer if answer is not None else _turn_answer(task_id, source, event_id)
        m, err = manifest_from_answer(ans)
        if err:  # свой финальный блок не разобран — видимая запись invalid, а не тишина
            return register(dict(task_id=task_id, _parse_error=err), source, event_id)
        if m is not None:
            with old.connect() as db:
                run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
            if m.get("task_id") != task_id or not run or m.get("run_id") != run[0]:
                # Цитата чужого/примерного блока (бриф, отчёт другой карточки) — не финал этого хода: не регистрируется.
                return dict(outcome="ignored_foreign_block", task_id=task_id,
                            note=f"блок completion-manifest в ответе относится к {m.get('task_id')!r}/{m.get('run_id')!r}, а не к этой карточке и запуску")
            return register(m, source, event_id)
    p = Path(path) if path else manifest_path(task_id)
    if not p.is_file():
        return dict(outcome="turn_end_no_manifest", task_id=task_id,
                    note="конец хода без манифеста — карточка не считается завершённой, ничего не регистрируется")
    try:
        m = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        m = dict(task_id=task_id, _parse_error=str(e))
        return dict(outcome="rejected", task_id=task_id, errors=[f"манифест не читается: {type(e).__name__}"])
    if m.get("task_id") != task_id:
        return dict(outcome="rejected", task_id=task_id, errors=[f"манифест в папке {task_id} указывает на {m.get('task_id')!r}"])
    return register(m, source, event_id)


# ---------- хуки: разбор реальных событий трёх харнессов ----------

def parse_hook(harness, payload):
    """Нормализует Stop-событие. Возвращает (session, turn_ref, is_final_stop, detail).

    Реальные поля (живые пробы 2026-12-08, sandbox/probe/*):
      claude 2.1.337  Stop: session_id, prompt_id, stop_hook_active, last_assistant_message; SessionEnd: reason
      codex 0.170     Stop: session_id(=thread), turn_id, stop_hook_active, last_assistant_message
      agy 1.5.25      Stop: conversationId, executionNum, fullyIdle, continuationActive, terminationReason, error
    """
    h = HARNESS_OF.get(harness)
    if h is None:
        raise ValueError(f"completion: неизвестный харнесс {harness}")
    ev = payload.get("hook_event_name") or payload.get("hookEventName")
    if h in ("claude", "codex"):
        session = payload.get("session_id")
        turn = payload.get("turn_id") or payload.get("prompt_id")
        final = ev == "Stop" and not payload.get("stop_hook_active")
    else:
        session = payload.get("conversationId")
        turn = f"exec{payload.get('executionNum')}"
        final = ev == "Stop" and payload.get("fullyIdle") is True and not payload.get("continuationActive") and not payload.get("error")
    return session, turn, final, dict(event=ev)


def task_for_session(db, session):
    r = db.execute("SELECT task_id FROM conversations WHERE session=?", (session,)).fetchone()
    if r:
        return r[0]
    r = db.execute("SELECT task_id FROM dispatch WHERE run_id=?", (session,)).fetchone()
    return r[0] if r else None


def on_turn_end(harness, payload, task_id=None):
    """Хук/адаптер: только регистрация. Никогда не блокирует агента и не отправляет сообщений."""
    session, turn, final, detail = parse_hook(harness, payload)
    if not final:
        return dict(outcome="ignored", reason=f"не финальная остановка хода ({detail['event']})")
    with old.connect() as db:
        tid = task_id or (task_for_session(db, session) if session else None)
    if not tid:
        return dict(outcome="ignored", reason="сессия не принадлежит карточке диспетчера")
    return register_file(tid, f"hook:{HARNESS_OF[harness]}-stop", event_id=f"{session}:{turn}")


# ---------- приёмка ----------

def _entry(db, entry):
    r = db.execute("SELECT * FROM completion_result WHERE entry=?", (entry,)).fetchone()
    if r is None:
        raise ValueError("completion: нет такой записи")
    return r


def recheck(db, r):
    """Блокеры приёмки/доставки, проверяемые заново в момент действия."""
    b = []
    if r["result_status"] != "registered":
        b.append(f"результат {r['result_status']}" + (f" (заменён записью #{r['superseded_by']})" if r["superseded_by"] else "")
                 + ("" if r["result_status"] != "invalid" else ": " + "; ".join(json.loads(r["errors"]))))
    run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (r["task_id"],)).fetchone()
    if not run or run[0] != r["run_id"]:
        b.append("карточка перезапущена (другой run_id)")
    latest = _revision(db, r["run_id"])
    if latest.get("hash") and r["revision_hash"] != latest["hash"]:
        b.append(f"после результата изменилась версия брифа ({latest['hash'][:12]}…) — результат устарел")
    missing = _undelivered_brief(db, r["run_id"])
    if missing:
        b.append("сессия не получила правки брифа: " + ", ".join(missing) + " — результат по ним не проверен")
    viol = _scope_violation(db, r["task_id"], r["run_id"])
    if viol:
        vfiles = ", ".join((viol.get("files") or [])[:5])
        b.append(f"scope_violation: во время хода изменены файлы вне owned_paths ({vfiles})" if vfiles else "scope_violation: нарушены границы owned_paths")
    allowed = roots(db, r["task_id"])
    for a in json.loads(r["artifacts"]):
        if not a.get("local"):
            continue
        p = Path(a["path"])
        if not p.is_file():
            b.append(f"артефакт исчез: {p}")
        elif sha256(p) != a["sha256"]:
            b.append(f"артефакт изменён после регистрации: {p.name}")
        elif not any(p.resolve().is_relative_to(x) for x in allowed):
            b.append(f"артефакт вне разрешённых каталогов: {p}")
        else:
            g = _gate_state(db, a["sha256"])
            if g:
                b.append(g + f": {p.name}")
    return b


def _gate_state(db, sha):
    """Файл (sha) в шлюзе выдачи: открытая попытка или заблокированная внутренняя сборка — completion его не выдаёт."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='release_log'").fetchone():
        return None
    if db.execute("SELECT 1 FROM release_log WHERE file_sha256=? AND status IN ('sent','sent_superseded')", (sha,)).fetchone():
        return None  # уже выдан: дедуп в deliver/_auto_release, не блок
    o = db.execute("SELECT entry FROM release_log WHERE file_sha256=? AND status='sending' ORDER BY entry LIMIT 1", (sha,)).fetchone()
    if o:
        return f"в шлюзе выдачи открытая попытка release_log #{o[0]} (исход неизвестен) — release-resolve после сверки, не повторять"
    bl = db.execute("SELECT entry FROM release_log WHERE file_sha256=? AND status='blocked_internal' ORDER BY entry DESC LIMIT 1", (sha,)).fetchone()
    if bl:
        return f"файл заблокирован шлюзом выдачи (release_log #{bl[0]} blocked_internal) — только через release-qa → release-send"
    return None


def accept(entry, verdict, report, author, zip_exception=None, verified_remote=(), packaging=None, packaging_reason=None):
    if verdict not in ("accepted", "rejected"):
        raise ValueError("completion: verdict accepted или rejected")
    report, author = _text(report, "report", 8192), _text(author, "author", 256)
    if zip_exception is not None:
        zip_exception = _text(zip_exception, "zip_exception (причина)", 1024)
        if len(zip_exception) < 10:
            raise ValueError("completion: zip_exception — явная причина, не короче 10 символов")
        packaging, packaging_reason = packaging or "separate", packaging_reason or zip_exception
    if packaging is not None:
        if packaging not in ("zip", "separate"):
            raise ValueError("completion: packaging zip или separate")
        packaging_reason = _text(packaging_reason, "packaging_reason (чьё указание)", 1024)
        if len(packaging_reason) < 10:
            raise ValueError("completion: packaging_reason — явная причина, не короче 10 символов")
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        r = _entry(db, entry)
        if r["acceptance"] != "pending":
            if r["acceptance"] == verdict:
                return dict(entry=entry, acceptance=verdict, outcome="already")
            raise ValueError(f"completion: приёмка уже {r['acceptance']}")
        if verdict == "accepted":
            b = recheck(db, r)
            for a in json.loads(r["artifacts"]):
                if not a.get("local") and a["uri"] not in verified_remote:
                    b.append(f"удалённый артефакт не проверен координатором: {a['uri']}")
            for w in json.loads(r["warnings"]):
                if w.startswith("stale_revision"):
                    b.append(w)
            if b:
                raise ValueError("completion: приёмка невозможна: " + " | ".join(dict.fromkeys(b)))
        db.execute("UPDATE completion_result SET acceptance=?,accepted_at=?,accepted_by=?,acceptance_report=?,zip_exception=?,packaging=? WHERE entry=?",
                   (verdict, _now(), author, report, zip_exception, f"{packaging}:{packaging_reason}" if packaging else None, entry))
    return dict(entry=entry, acceptance=verdict)


# ---------- план и доставка ----------

def _caption(db, r, extra=""):
    status_ru = dict(completed="готово", partial="частично", failed="не выполнено", blocked="заблокировано")[r["status"]]
    t = db.execute("SELECT title FROM tasks WHERE task_id=?", (r["task_id"],)).fetchone()
    title = t[0] if t else ""
    head = f"[{r['task_id'][:8]}] {title} — {status_ru}"
    text = f"{head}\n{r['summary']}{extra}"
    return text[:1000]


def plan(entry, db=None):
    """Что и как будет отправлено. Чистая функция от записи: ничего не пишет."""
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        ensure(db)
        r = _entry(db, entry)
        return _plan(db, r)


def _plan(db, r):
    entry = r["entry"]
    arts = [a for a in json.loads(r["artifacts"]) if a.get("local")]
    blockers = []
    rel = [a for a in arts if a.get("release")]
    if r["delivery_kind"] in ("release", "benchmark") or rel:
        if r["delivery_kind"] == "benchmark":
            apks = [a for a in arts if Path(a["path"]).suffix.lower() == ".apk"]
            if len(apks) != 1:
                blockers.append(f"бенчмарк: нужен ровно один APK, в манифесте {len(apks)}")
        return dict(entry=entry, route="release_gate", items=[], blockers=blockers,
                    next=[f"dispatch release-qa (task {r['task_id']}, файл {a['path']}, sha {a['sha256'][:12]}…)" for a in (rel or arts)]
                    + ["dispatch release-send — только после QA по последней версии брифа"],
                    note="APK/релизы через completion не отправляются")
    items = []
    mode, why = packaging_of(r, len(arts))
    if arts and mode == "zip":
        items.append(dict(kind="zip", files=[a["path"] for a in arts], shas=[a["sha256"] for a in arts],
                          caption=_caption(db, r, f"\nАрхив: {len(arts)} файлов")))
    elif arts:
        items.append(dict(kind="text", caption=_caption(db, r, f"\nФайлов: {len(arts)}")))
        for a in arts:
            items.append(dict(kind="file", file=a["path"], sha256=a["sha256"], caption=f"[{r['task_id'][:8]}] {Path(a['path']).name}"))
    else:
        items.append(dict(kind="text", caption=_caption(db, r)))
    for it in items:
        # Текст — один на запись: ключ не зависит от подписи (смена заголовка карточки не даёт повторной отправки).
        basis = it.get("shas") or [it.get("sha256") or "text"]
        it["idem_key"] = hashlib.sha256(f"{r['manifest_key']}|{it['kind']}|{'|'.join(basis)}".encode()).hexdigest()
    return dict(entry=entry, route="mynotes", items=items, blockers=blockers, zip_exception=r["zip_exception"], packaging=mode, packaging_why=why)


def packaging_of(r, n):
    """Упаковка: явное указание (приёмка координатора, затем манифест) важнее порога; иначе ≤5 — отдельно, ≥6 — ZIP."""
    keys = r.keys()
    acc = r["packaging"] if "packaging" in keys else None
    if acc:
        mode, _, why = acc.partition(":")
        return mode, "указание при приёмке: " + why
    if r["zip_exception"]:
        return "separate", "zip_exception: " + r["zip_exception"]
    d = (json.loads(r["manifest"]).get("delivery") or {})
    if d.get("packaging") in ("zip", "separate"):
        return d["packaging"], "указание в манифесте: " + str(d.get("packaging_reason"))
    return ("zip" if n >= ZIP_MIN_FILES else "separate"), f"правило по умолчанию: {n} файл(ов), ZIP от {ZIP_MIN_FILES}"


def _zip(r, it):
    out = materials(r["task_id"]) / "completion" / "deliver" / f"result-{r['entry']}-{it['idem_key'][:12]}.zip"
    if out.exists():
        return out
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    names = set()
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
        for f, s in zip(it["files"], it["shas"]):
            if sha256(f) != s:
                raise ValueError(f"completion: файл изменился перед упаковкой: {f}")
            n = Path(f).name
            while n in names:
                n = "_" + n
            names.add(n)
            info = zipfile.ZipInfo(n, date_time=(2026, 1, 1, 0, 0, 0))  # детерминированный архив
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, Path(f).read_bytes())
    tmp.replace(out)
    return out


def _sender(args):
    override = os.environ.get("AGENT_STATUS_COMPLETION_SENDER")
    if override:
        db = old.DB.resolve()
        if not (db.is_relative_to(Path("/private/tmp")) or db.is_relative_to(Path("/private/var/folders"))):
            raise ValueError("completion: подмена отправителя разрешена только для тестовой базы во временном каталоге")
        return [override, *args]
    return [PYTHON, str(SENDER), *args]


def classify(rc, out, err):
    """delivered (есть message_id) | failed (точно не ушло) | uncertain (неизвестно — без слепого повтора)."""
    if rc == 0:
        try:
            j = json.loads((out or "").strip().splitlines()[-1])
            if j.get("ok") and isinstance(j.get("message_id"), int):
                return "delivered", j["message_id"], None
        except (ValueError, IndexError, AttributeError):
            pass
        return "uncertain", None, "код 0 без message_id в ответе отправителя"
    e = (err or "").strip()
    if any(s in e for s in NOT_SENT) and "не подтверждена" not in e:
        return "failed", None, e[-300:]
    return "uncertain", None, (e[-300:] or f"код {rc}") + " — исход не известен, сверить чат delivery channel, не повторять вслепую"


def route_check(author, timeout=60):
    """Проверка маршрута: send-notes.py --check (getMe+getChat, ничего не отправляет)."""
    author = _text(author, "author", 256)
    try:
        r = subprocess.run(_sender(["--check"]), capture_output=True, text=True, timeout=timeout)
        ok = r.returncode == 0 and '"ok": true' in r.stdout.replace('"ok":true', '"ok": true')
        detail = (r.stdout.strip() or r.stderr.strip())[-500:]
    except subprocess.TimeoutExpired:
        ok, detail = False, "таймаут проверки маршрута"
    with old.connect() as db:
        ensure(db)
        db.execute("INSERT INTO completion_route(checked_at,ok,detail,author) VALUES (?,?,?,?)", (_now(), int(ok), detail, author))
    return dict(ok=ok, detail=detail)


def _route_ok(db):
    r = db.execute("SELECT checked_at,ok,detail FROM completion_route ORDER BY seq DESC LIMIT 1").fetchone()
    if r is None:
        return "маршрут delivery channel не проверен (completion route-check)"
    if not r["ok"]:
        return f"последняя проверка маршрута не прошла: {r['detail'][-200:]}"
    if _now() - r["checked_at"] > ROUTE_TTL:
        return "проверка маршрута устарела (старше 30 мин) — повторить route-check"
    return None


def deliver(entry, author, timeout=600):
    """Доставка одной принятой записи. Каждый элемент — отдельная идемпотентная попытка с квитанцией."""
    author = _text(author, "author", 256)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        r = _entry(db, entry)
        blockers = []
        if r["acceptance"] != "accepted":
            blockers.append(f"результат не принят координатором (acceptance={r['acceptance']})")
        blockers += recheck(db, r)
        p = plan(entry, db=db)
        if p["route"] == "release_gate":
            return dict(entry=entry, status="release_gate", sent=[], blockers=p["blockers"], next=p["next"])
        blockers += p["blockers"]
        rb = _route_ok(db)
        if rb:
            blockers.append(rb)
        open_ = db.execute("SELECT item,kind,status,updated FROM completion_delivery WHERE entry=? AND status IN ('sending','uncertain')", (entry,)).fetchall()
        for o in open_:
            blockers.append(f"элемент #{o['item']} ({o['kind']}) в состоянии {o['status']} с {old.utc(o['updated'])} — сверить delivery channel и закрыть: completion resolve {o['item']} delivered <message_id> | not_sent")
        if blockers:
            return dict(entry=entry, status="blocked", sent=[], blockers=list(dict.fromkeys(blockers)))
    sent = []
    for it in p["items"]:
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM completion_delivery WHERE idem_key=?", (it["idem_key"],)).fetchone()
            if row and row["status"] == "delivered":
                sent.append(dict(item=row["item"], kind=row["kind"], status="delivered", message_id=row["message_id"], repeat=True))
                continue
            if row and row["status"] in ("sending", "uncertain"):
                return dict(entry=entry, status="blocked", sent=sent, blockers=[f"элемент #{row['item']} {row['status']} — без слепого повтора"])
            fpath = None
            if it["kind"] == "zip":
                fpath = str(_zip(r, it))
            elif it["kind"] == "file":
                fpath = it["file"]
                if sha256(fpath) != it["sha256"]:
                    return dict(entry=entry, status="blocked", sent=sent, blockers=[f"файл изменён перед отправкой: {fpath}"])
            fsha = sha256(fpath) if fpath else None
            prior = _prior_delivery(db, fsha) if fsha else None
            if prior:
                # Тот же файл (sha) уже получен оператором — через шлюз выдачи или прежнюю запись: не дублировать.
                note = f"dedup: уже доставлен ({prior['via']}, message_id {prior['message_id']})"
                if row:
                    db.execute("UPDATE completion_delivery SET status='delivered',message_id=?,receipt=?,error=NULL,updated=? WHERE item=?",
                               (prior["message_id"], note, _now(), row["item"]))
                    item = row["item"]
                else:
                    item = db.execute("""INSERT INTO completion_delivery(entry,idem_key,kind,file_path,file_sha256,caption,status,attempts,message_id,receipt,created,updated,author)
                                         VALUES (?,?,?,?,?,?,'delivered',0,?,?,?,?,?)""",
                                      (entry, it["idem_key"], it["kind"], fpath, fsha, it["caption"], prior["message_id"], note, _now(), _now(), author)).lastrowid
                sent.append(dict(item=item, kind=it["kind"], status="delivered", message_id=prior["message_id"], dedup=prior["via"]))
                continue
            if row:  # failed: отправитель подтвердил, что ничего не ушло — повтор разрешён
                db.execute("UPDATE completion_delivery SET status='sending',attempts=attempts+1,updated=?,error=NULL,author=? WHERE item=?",
                           (_now(), author, row["item"]))
                item = row["item"]
            else:
                item = db.execute("""INSERT INTO completion_delivery(entry,idem_key,kind,file_path,file_sha256,caption,status,attempts,created,updated,author)
                                     VALUES (?,?,?,?,?,?,'sending',1,?,?,?)""",
                                  (entry, it["idem_key"], it["kind"], fpath, fsha, it["caption"], _now(), _now(), author)).lastrowid
        args = ["--file", fpath, "--caption", it["caption"]] if fpath else ["--text", it["caption"]]
        try:
            pr = subprocess.run(_sender(args), capture_output=True, text=True, timeout=timeout)
            st, mid, err = classify(pr.returncode, pr.stdout, pr.stderr)
            receipt = (pr.stdout or "").strip()[-1000:]
        except subprocess.TimeoutExpired:
            st, mid, err, receipt = "uncertain", None, "таймаут отправителя — исход неизвестен, сверить чат, не повторять вслепую", None
        with old.connect() as db:
            db.execute("UPDATE completion_delivery SET status=?,message_id=?,receipt=?,error=?,updated=? WHERE item=?",
                       (st, mid, receipt, err, _now(), item))
        sent.append(dict(item=item, kind=it["kind"], status=st, message_id=mid, error=err))
        if st != "delivered":
            return dict(entry=entry, status=st, sent=sent, blockers=[err])
    return dict(entry=entry, status="delivered", sent=sent, blockers=[])


def _prior_delivery(db, sha):
    r = db.execute("SELECT message_id,entry FROM completion_delivery WHERE file_sha256=? AND status='delivered' AND message_id IS NOT NULL ORDER BY item LIMIT 1", (sha,)).fetchone()
    if r:
        return dict(via=f"completion #{r['entry']}", message_id=r["message_id"])
    done, _ = _released(db, sha)
    if done:
        return dict(via=f"release_log #{done['entry']} ({done['task_id'][:8]})", message_id=_message_id(done["receipt"]))
    return None


def resolve(item, outcome, evidence, author, message_id=None):
    """Закрыть uncertain/sending после ручной сверки чата delivery channel."""
    if outcome not in ("delivered", "not_sent"):
        raise ValueError("completion: outcome delivered или not_sent")
    if outcome == "delivered" and not isinstance(message_id, int):
        raise ValueError("completion: для delivered нужен Telegram message_id из чата")
    evidence, author = _text(evidence, "evidence (что сверено)", 2000), _text(author, "author", 256)
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        ensure(db)
        n = db.execute("""UPDATE completion_delivery SET status=?,message_id=?,error=?,updated=?,author=author||' / resolved: '||?
                          WHERE item=? AND status IN ('sending','uncertain')""",
                       ("delivered" if outcome == "delivered" else "failed", message_id,
                        None if outcome == "delivered" else "сверено: не отправлено — " + evidence, _now(), author, item)).rowcount
        if not n:
            raise ValueError("completion: нет открытого (sending/uncertain) элемента с таким номером")
    return dict(item=item, status="delivered" if outcome == "delivered" else "failed")


def deliver_pending(*_a, **_k):
    raise ValueError("completion: массовые уведомления выключены — по одной записи через deliver после route-check; "
                     "включение только решением оператора после подтверждённого маршрута")


# ---------- автоматический координаторский маршрут (поручение оператора 2026-12-08) ----------
# Выполняет диспетчер (отдельный процесс, не исполнитель). Только записи, созданные ПОСЛЕ включения политики auto:
# старые карточки не рассылаются. Порядок: проверки → автоприёмка → маршрут → доставка/шлюз релизов. Каждый шаг — в журнал.

AUTO_ACTOR = "auto:dispatcher"
RETRYABLE = {"checks_failed", "route_failed", "awaiting_release_qa", "failed", "claim_stale", "spawn_failed"}


def set_policy(mode, author, reason):
    if mode not in ("auto", "manual"):
        raise ValueError("completion: политика auto или manual")
    author, reason = _text(author, "author", 256), _text(reason, "reason (чьё решение)", 2000)
    with old.connect() as db:
        ensure(db)
        db.execute("INSERT INTO completion_policy(mode,enabled_at,author,reason) VALUES (?,?,?,?)", (mode, _now(), author, reason))
    return policy()


def policy(db=None):
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='completion_policy'").fetchone():
            return dict(mode="manual", enabled_at=None, author=None, reason="политика не задана")
        r = db.execute("SELECT * FROM completion_policy ORDER BY seq DESC LIMIT 1").fetchone()
    if r is None:
        return dict(mode="manual", enabled_at=None, author=None, reason="политика не задана")
    return dict(mode=r["mode"], enabled_at=r["enabled_at"], since=old.utc(r["enabled_at"]), author=r["author"], reason=r["reason"])


def _log(entry, step, outcome, detail, actor, dry_run):
    with old.connect() as db:
        ensure(db)
        db.execute("INSERT INTO completion_auto(entry,at,step,outcome,detail,actor,dry_run) VALUES (?,?,?,?,?,?,?)",
                   (entry, _now(), step, outcome, json.dumps(detail, ensure_ascii=False)[:8000], actor, int(dry_run)))
    return dict(step=step, outcome=outcome, detail=detail)


def spawn_auto(entry):
    """Запуск автомаршрута отдельным процессом: воркер исполнителя не ждёт отправку. Без политики auto — ничего."""
    pol = policy()
    if pol["mode"] != "auto":
        return dict(outcome="manual_policy")
    try:
        log = materials_of_entry(entry) / "completion" / "auto.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        with open(log, "a") as out:
            pr = subprocess.Popen([PYTHON, "-B", str(Path(__file__).resolve()), "auto", str(entry)], stdin=subprocess.DEVNULL,
                                  stdout=out, stderr=out, start_new_session=True, close_fds=True)
        return dict(outcome="spawned", pid=pr.pid)
    except Exception as e:  # noqa: BLE001 — регистрация уже сделана; сбой запуска виден в журнале и подбирается tick
        _log(entry, "spawn", "spawn_failed", f"{type(e).__name__}: {e}", AUTO_ACTOR, False)
        return dict(outcome="spawn_failed")


def materials_of_entry(entry):
    with old.connect() as db:
        return materials(_entry(db, entry)["task_id"])


def _released(db, sha):
    """Уже выданный через шлюз релиз с этим sha (любая карточка): не дублировать (проекта 4303)."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='release_log'").fetchone():
        return None, None
    done = db.execute("SELECT entry,task_id,status,receipt FROM release_log WHERE file_sha256=? AND status IN ('sent','sent_superseded') ORDER BY entry LIMIT 1", (sha,)).fetchone()
    opened = db.execute("SELECT entry,task_id FROM release_log WHERE file_sha256=? AND status='sending' ORDER BY entry LIMIT 1", (sha,)).fetchone()
    return (dict(done) if done else None), (dict(opened) if opened else None)


def _message_id(receipt):
    with contextlib.suppress(Exception):
        return json.loads((receipt or "").strip().splitlines()[-1]).get("message_id")
    return None


def set_release_owner(scope, task_id, author, reason):
    """Владелец выпуска области (например, benchmark → protected-example). Автомат выдаёт APK только карточке-владельцу."""
    scope, author, reason = _text(scope, "scope", 128), _text(author, "author", 256), _text(reason, "reason", 2000)
    with old.connect() as db:
        ensure(db)
        if db.execute("SELECT 1 FROM dispatch WHERE task_id=?", (task_id,)).fetchone() is None:
            raise ValueError("unknown task")
        db.execute("INSERT INTO completion_release_owner(scope,task_id,author,reason,created) VALUES (?,?,?,?,?)", (scope, task_id, author, reason, _now()))
    return release_owner(scope)


def release_owner(scope, db=None):
    with (contextlib.nullcontext(db) if db is not None else old.connect()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='completion_release_owner'").fetchone():
            return None
        r = db.execute("SELECT * FROM completion_release_owner WHERE scope=? ORDER BY seq DESC LIMIT 1", (scope,)).fetchone()
    return dict(scope=r["scope"], task_id=r["task_id"], author=r["author"], reason=r["reason"], since=old.utc(r["created"])) if r else None


def _auto_release(r, p, actor, dry_run):
    import release
    if p["blockers"]:
        return _log(r["entry"], "release", "checks_failed", p["blockers"], actor, dry_run)
    d = json.loads(r["manifest"]).get("delivery") or {}
    scope = d.get("release_scope") or ("benchmark" if r["delivery_kind"] == "benchmark" else None)
    owner = release_owner(scope) if scope else None
    if not scope:
        return _log(r["entry"], "release", "checks_failed", ["релиз без delivery.release_scope — автомат не знает владельца выпуска; выдача вручную через шлюз"], actor, dry_run)
    if not owner or owner["task_id"] != r["task_id"]:
        return _log(r["entry"], "release", "checks_failed",
                    [f"карточка не владелец выпуска «{scope}» (владелец: {owner['task_id'] if owner else 'не назначен'}) — автомат не выдаёт; "
                     "назначение: completion release-owner"], actor, dry_run)
    arts = [a for a in json.loads(r["artifacts"]) if a.get("local") and a.get("release")] or \
           [a for a in json.loads(r["artifacts"]) if a.get("local") and Path(a["path"]).suffix.lower() == ".apk"]
    results = []
    for a in arts:
        with old.connect() as db:
            done, opened = _released(db, a["sha256"])
        if done:
            results.append(dict(file=a["path"], outcome="already_released", release_entry=done["entry"], task_id=done["task_id"],
                                message_id=_message_id(done["receipt"])))
            continue
        if opened:
            results.append(dict(file=a["path"], outcome="uncertain", detail=f"release_log #{opened['entry']} sending без итога — release-resolve после сверки"))
            continue
        blockers, qa, v, digest = release.check(r["task_id"], a["path"], "mynotes:file")
        if blockers:
            results.append(dict(file=a["path"], outcome="awaiting_release_qa" if any("нет QA" in b for b in blockers) else "blocked",
                                blockers=blockers))
            continue
        if dry_run:
            results.append(dict(file=a["path"], outcome="would_release_send"))
            continue
        with old.connect() as db:
            cap = _caption(db, r, f"\n{Path(a['path']).name}")
        sres = release.send(r["task_id"], a["path"], "mynotes:file", cap, actor)
        results.append(dict(file=a["path"], outcome="release_" + sres["status"], message_id=_message_id(sres.get("receipt")),
                            blockers=sres.get("blockers")))
    outs = {x["outcome"] for x in results}
    if not results:
        overall = "checks_failed"
    elif outs <= {"already_released", "release_sent"}:
        overall = "delivered"
    elif "uncertain" in outs or "release_sending" in outs:
        overall = "uncertain"  # исход неизвестен: release_log остаётся sending до release-resolve, повтора нет
    elif "release_send_failed" in outs:
        overall = "failed"  # отправитель подтвердил, что не ушло: tick повторит через шлюз
    elif "awaiting_release_qa" in outs:
        overall = "awaiting_release_qa"
    elif dry_run and outs <= {"already_released", "would_release_send"}:
        overall = "would_deliver"
    else:
        overall = "blocked"
    return _log(r["entry"], "release", overall, results, actor, dry_run)


def auto(entry, actor=AUTO_ACTOR, dry_run=False):
    """Автоматический координаторский маршрут для одной записи. dry_run — только диагностика: ничего не принимает и не шлёт."""
    with old.connect() as db:
        ensure(db)
        r = _entry(db, entry)
        pol = policy(db)
    if not dry_run:
        if pol["mode"] != "auto":
            return _log(entry, "policy", "manual_policy", pol, actor, dry_run)
        if r["created"] < pol["enabled_at"]:
            return _log(entry, "policy", "before_policy", f"запись создана до включения автовыдачи ({pol['since']}) — только вручную", actor, dry_run)
    if r["result_status"] != "registered":
        detail = json.loads(r["errors"]) if r["result_status"] == "invalid" else f"результат {r['result_status']}"
        return _log(entry, "result", "result_" + r["result_status"], detail, actor, dry_run)
    if r["acceptance"] == "rejected":
        return _log(entry, "acceptance", "rejected", r["acceptance_report"], actor, dry_run)
    claimed = False
    if not dry_run:
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            c = db.execute("SELECT pid,at FROM completion_auto_claim WHERE entry=?", (entry,)).fetchone()
            if c and _now() - c["at"] < 900:
                alive = False
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(c["pid"], 0)
                    alive = True
                if alive:
                    return dict(step="claim", outcome="busy", detail=f"маршрут уже выполняется (pid {c['pid']})")
            db.execute("INSERT OR REPLACE INTO completion_auto_claim VALUES (?,?,?)", (entry, os.getpid(), _now()))
            claimed = True
    try:
        return _auto_steps(entry, actor, dry_run)
    finally:
        if claimed:
            with old.connect() as db:
                db.execute("DELETE FROM completion_auto_claim WHERE entry=? AND pid=?", (entry, os.getpid()))


def _auto_steps(entry, actor, dry_run):
    with old.connect() as db:
        r = _entry(db, entry)
        b = recheck(db, r)
        for a in json.loads(r["artifacts"]):
            if not a.get("local"):
                b.append(f"удалённый артефакт без проверки координатора: {a['uri']} — автоматически не выдаётся")
        b += [w for w in json.loads(r["warnings"]) if w.startswith("stale_revision")]
        p = _plan(db, r)
    if b:
        return _log(entry, "checks", "checks_failed", list(dict.fromkeys(b)), actor, dry_run)
    if r["acceptance"] == "pending" and not dry_run:
        try:
            accept(entry, "accepted", "автоприёмка диспетчера: ревизия брифа = текущая и получена сессией; файлы на месте, sha совпадают, "
                                      "в разрешённых каталогах карточки; удалённых артефактов нет", actor)
        except ValueError as e:
            return _log(entry, "acceptance", "checks_failed", str(e), actor, dry_run)
        _log(entry, "acceptance", "accepted", "автоприёмка после обязательных проверок", actor, dry_run)
    with old.connect() as db:
        r = _entry(db, entry)
    if p["route"] == "release_gate":
        return _auto_release(r, p, actor, dry_run)
    if p["blockers"]:
        return _log(entry, "plan", "checks_failed", p["blockers"], actor, dry_run)
    with old.connect() as db:
        ensure(db)
        rb = _route_ok(db)
        items = {x["idem_key"]: dict(x) for x in db.execute("SELECT idem_key,item,status,message_id FROM completion_delivery WHERE entry=?", (entry,))}
    if dry_run:
        return _log(entry, "plan", "would_deliver", dict(items=[dict(kind=i["kind"], idem=i["idem_key"][:12], state=items.get(i["idem_key"], {}).get("status"))
                                                               for i in p["items"]], route=rb or "маршрут подтверждён"), actor, dry_run)
    if rb:
        rc = route_check(actor)
        if not rc["ok"]:
            return _log(entry, "route", "route_failed", rc["detail"], actor, dry_run)
    res = deliver(entry, actor)
    return _log(entry, "deliver", res["status"], dict(sent=res["sent"], blockers=res["blockers"]), actor, dry_run)


def auto_tick(limit=5, actor=AUTO_ACTOR, only_unstarted=False):
    """Догоняющий проход: только записи после включения политики, последний итог — повторяемый. uncertain не трогается.
    only_unstarted (dispatch tick): только записи без единой попытки — страховка, если процесс из register_file не стартовал."""
    pol = policy()
    if pol["mode"] != "auto":
        return dict(outcome="manual_policy", processed=[])
    with old.connect() as db:
        ensure(db)
        cand = db.execute("""SELECT r.entry FROM completion_result r WHERE r.created>=? AND r.result_status='registered' AND r.acceptance<>'rejected'
                             ORDER BY r.entry""", (pol["enabled_at"],)).fetchall()
        todo = []
        for (e,) in cand:
            last = db.execute("SELECT outcome FROM completion_auto WHERE entry=? AND dry_run=0 ORDER BY seq DESC LIMIT 1", (e,)).fetchone()
            if only_unstarted:
                tried = db.execute("SELECT 1 FROM completion_delivery WHERE entry=? LIMIT 1", (e,)).fetchone()
                if not tried and (last is None or last[0] == "spawn_failed") and \
                        not db.execute("SELECT 1 FROM completion_auto_claim WHERE entry=?", (e,)).fetchone() and _now() - _entry(db, e)["created"] > 60:
                    todo.append(e)
            elif last is None or last[0] in RETRYABLE:
                todo.append(e)
    return dict(outcome="ok", processed=[dict(entry=e, **auto(e, actor)) for e in todo[:limit]], pending=len(todo))


def auto_journal(db, entry, n=8):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='completion_auto'").fetchone():
        return []
    return [dict(at=old.utc(x["at"]), step=x["step"], outcome=x["outcome"], dry_run=bool(x["dry_run"]), detail=json.loads(x["detail"]))
            for x in db.execute("SELECT * FROM completion_auto WHERE entry=? ORDER BY seq DESC LIMIT ?", (entry, n))][::-1]


def attestation(db, task_id, sha, revision_hash, since):
    """Структурное подтверждение исполнителя для шлюза выдачи (вариант 2 Коллоквиума выдачи проекта, 2026-12-08). Только чтение.
    Есть ли зарегистрированный (не invalid/superseded) финал этой карточки и ТЕКУЩЕГО запуска с revision_hash == revision_hash,
    созданный не раньше since (последняя правка брифа), где среди артефактов есть файл с этим sha и ровно одна версия этого пути.
    Возвращает {"entry","created","path"} или None. Таблиц не создаёт."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='completion_result'").fetchone():
        return None
    run = db.execute("SELECT run_id FROM dispatch WHERE task_id=?", (task_id,)).fetchone()
    if not run or not sha or not revision_hash:
        return None
    for r in db.execute("""SELECT entry,created,artifacts FROM completion_result WHERE task_id=? AND run_id=? AND revision_hash=?
                           AND result_status='registered' AND created>=? ORDER BY entry DESC""", (task_id, run[0], revision_hash, since)):
        arts = [x for x in json.loads(r[2]) if x.get("local")]
        hit = [x for x in arts if x.get("sha256") == sha]
        if hit and len({x.get("sha256") for x in arts if x.get("path") == hit[0]["path"]}) == 1:
            return dict(entry=r[0], created=r[1], path=hit[0]["path"])
    return None


SUPERVISOR_ACTOR = "supervisor"
SUPERVISE_MAX_RESUMES = 3   # сколько раз супервизор может возобновить одну запись; дальше — блокер
SUPERVISE_GRACE = 60        # запись моложе — процесс из register_file ещё может стартовать


def _claim_alive(db, entry):
    c = db.execute("SELECT pid,at FROM completion_auto_claim WHERE entry=?", (entry,)).fetchone()
    if not c or _now() - c["at"] >= 900:
        return False
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(c["pid"], 0)
        return True
    return False


def supervise_view(db, task_id=None):
    """Незавершённая выдача completion для супервизора диспетчера (поручение оператора 2026-12-08, владелец супервизора handoff-example).
    Только чтение, таблиц не создаёт, ничего не шлёт. Строка: {task_id, entry, item, status, attempts, since, safe_action, reason}.
      safe_action="resume"  — можно возобновить ТОЛЬКО через resume_unstarted(entry): записи после включения политики auto,
                              без единой попытки (процесс не стартовал) или с элементом failed (отправитель подтвердил «не ушло»);
      safe_action="blocker" — только показать/эскалировать: sending/uncertain (элемент или release_log), исчерпан лимит
                              возобновлений, маршрут ждёт внешнего (QA, проверки, маршрут) — сам по себе не сдвинется.
    Записи, у которых маршрут прямо сейчас выполняется (живой claim), и завершённые — не показываются."""
    have = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "completion_result" not in have:
        return []
    out = []

    def row(r, item, status, attempts, since, action, reason):
        out.append(dict(task_id=r["task_id"], entry=r["entry"], item=item, status=status, attempts=attempts,
                        since=old.utc(since), safe_action=action, reason=reason))

    claims = "completion_auto_claim" in have
    deliv = "completion_delivery" in have
    journal = "completion_auto" in have
    q = "SELECT * FROM completion_result WHERE result_status='registered' AND acceptance<>'rejected'" + (" AND task_id=?" if task_id else "")
    pol = policy(db) if "completion_policy" in have else dict(mode="manual", enabled_at=None)
    for r in db.execute(q + " ORDER BY entry", (task_id,) if task_id else ()).fetchall():
        if claims and _claim_alive(db, r["entry"]):
            continue
        items = db.execute("SELECT * FROM completion_delivery WHERE entry=? ORDER BY item", (r["entry"],)).fetchall() if deliv else []
        open_ = [i for i in items if i["status"] in ("sending", "uncertain")]
        for i in open_:  # независимо от политики: и ручные выдачи
            row(r, i["item"], i["status"], i["attempts"], i["updated"], "blocker",
                f"элемент {i['kind']} {i['status']} — исход неизвестен; сверить delivery channel и закрыть: completion resolve {i['item']} delivered <message_id> | not_sent")
        if open_ or pol["mode"] != "auto" or r["created"] < pol["enabled_at"]:
            continue  # до включения автовыдачи — только наблюдение (никакой массовой рассылки старых)
        last = db.execute("SELECT outcome,detail,at FROM completion_auto WHERE entry=? AND dry_run=0 ORDER BY seq DESC LIMIT 1",
                          (r["entry"],)).fetchone() if journal else None
        resumed = db.execute("SELECT count(*) FROM completion_auto WHERE entry=? AND dry_run=0 AND actor=?",
                             (r["entry"], SUPERVISOR_ACTOR)).fetchone()[0] if journal else 0
        failed = [i for i in items if i["status"] == "failed"]
        if last and last["outcome"] == "uncertain":
            row(r, None, "uncertain", resumed, last["at"], "blocker",
                "выдача через шлюз без итога (release_log sending) — release-resolve после сверки, повтора нет")
            continue
        if failed:
            status, since, att, why = "failed", max(i["updated"] for i in failed), max(i["attempts"] for i in failed), \
                "отправитель подтвердил, что ничего не ушло: " + (failed[-1]["error"] or "")[:200]
            item = failed[0]["item"]
        elif not items and (last is None or last["outcome"] in ("spawn_failed", "claim_stale")):
            if _now() - r["created"] <= SUPERVISE_GRACE:
                continue
            status, since, att, item = "pending", r["created"], resumed, None
            why = "нет ни одной попытки выдачи (процесс маршрута не стартовал)" if last is None else "запуск маршрута не удался"
        elif last and last["outcome"] in RETRYABLE:
            row(r, None, last["outcome"], resumed, last["at"], "blocker",
                "маршрут ждёт внешнего условия: " + str(json.loads(last["detail"]))[:300])
            continue
        else:
            continue  # доставлено / выдано / нечего выдавать
        if resumed >= SUPERVISE_MAX_RESUMES:
            row(r, item, status, att, since, "blocker", f"исчерпан лимит возобновлений ({SUPERVISE_MAX_RESUMES}): {why}")
        else:
            row(r, item, status, att, since, "resume", why)
    return out


def resume_unstarted(entry, actor=SUPERVISOR_ACTOR):
    """Возобновить незавершённую выдачу записи тем же автомаршрутом (auto). Только если supervise_view сейчас даёт resume;
    иначе отказ без действий. Дедуп и единственность исполнителя — внутри auto (claim) и deliver (idem_key, sha)."""
    with old.connect() as db:
        r = db.execute("SELECT task_id FROM completion_result WHERE entry=?", (entry,)).fetchone()
        v = [x for x in supervise_view(db, r["task_id"]) if x["entry"] == entry] if r else []
    if not v or any(x["safe_action"] != "resume" for x in v):
        return dict(entry=entry, outcome="refused", view=v)
    return dict(entry=entry, outcome="resumed", result=auto(entry, actor))


def card_status(task_id):
    """Только чтение (её вызывает доска lifecycle для каждой карточки): таблицы не создаются; без них — пустой статус."""
    with old.connect() as db:
        have = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'completion_%'")}
        if not {"completion_result", "completion_delivery", "completion_events"} <= have:
            return dict(task_id=task_id, results=[], events=[], manifest=str(manifest_path(task_id)))
        rows = db.execute("SELECT * FROM completion_result WHERE task_id=? ORDER BY entry", (task_id,)).fetchall()
        out = []
        for r in rows:
            items = [dict(x) for x in db.execute("SELECT item,kind,status,attempts,message_id,error,file_path,updated FROM completion_delivery WHERE entry=? ORDER BY item", (r["entry"],))]
            for x in items:
                x["updated"] = old.utc(x["updated"])
            if r["acceptance"] != "accepted":
                ds = "not_accepted"
            elif plan(r["entry"], db=db)["route"] == "release_gate":
                ds = "release_gate"
                rel = [a for a in json.loads(r["artifacts"]) if a.get("local") and a.get("release")]
                if rel and all(_released(db, a["sha256"])[0] for a in rel):
                    ds = "delivered"
            elif not items:
                ds = "pending"
            elif any(x["status"] == "uncertain" or x["status"] == "sending" for x in items):
                ds = "uncertain"
            elif any(x["status"] == "failed" for x in items):
                ds = "failed"
            else:
                ds = "delivered" if len([x for x in items if x["status"] == "delivered"]) == len(plan(r["entry"], db=db)["items"]) else "partial"
            out.append(dict(entry=r["entry"], created=old.utc(r["created"]), source=r["source"], status=r["status"], summary=r["summary"],
                            result_status=r["result_status"], acceptance=r["acceptance"], delivery_status=ds,
                            revision=dict(seq=r["revision_seq"], hash=r["revision_hash"]), errors=json.loads(r["errors"]),
                            warnings=json.loads(r["warnings"]), artifacts=json.loads(r["artifacts"]), items=items,
                            superseded_by=r["superseded_by"], zip_exception=r["zip_exception"], auto=auto_journal(db, r["entry"])))
        ev = [dict(x) for x in db.execute("SELECT source,event_id,outcome,entry FROM completion_events WHERE task_id=? ORDER BY seq", (task_id,))]
    return dict(task_id=task_id, results=out, events=ev, manifest=str(manifest_path(task_id)), policy=policy())


def main(argv=None):
    p = argparse.ArgumentParser(description="Завершение карточки: манифест, приёмка, доставка (completion/v1)")
    sub = p.add_subparsers(dest="op", required=True)
    s = sub.add_parser("register"); s.add_argument("task_id"); s.add_argument("--source", default="cli"); s.add_argument("--event-id"); s.add_argument("--path")
    s = sub.add_parser("hook"); s.add_argument("harness"); s.add_argument("--task-id")
    s = sub.add_parser("accept"); s.add_argument("json_file")
    s = sub.add_parser("plan"); s.add_argument("entry", type=int)
    s = sub.add_parser("route-check"); s.add_argument("--author", required=True)
    s = sub.add_parser("deliver"); s.add_argument("entry", type=int); s.add_argument("--author", required=True)
    sub.add_parser("deliver-pending")
    s = sub.add_parser("resolve"); s.add_argument("json_file")
    s = sub.add_parser("add-root"); s.add_argument("task_id"); s.add_argument("root"); s.add_argument("--author", required=True)
    s = sub.add_parser("status"); s.add_argument("task_id")
    s = sub.add_parser("skeleton"); s.add_argument("task_id")
    s = sub.add_parser("policy"); s.add_argument("mode", nargs="?", choices=("auto", "manual")); s.add_argument("--author"); s.add_argument("--reason")
    s = sub.add_parser("auto"); s.add_argument("entry", type=int); s.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("auto-tick"); s.add_argument("--limit", type=int, default=5); s.add_argument("--only-unstarted", action="store_true")
    s = sub.add_parser("release-owner"); s.add_argument("scope"); s.add_argument("task_id", nargs="?"); s.add_argument("--author"); s.add_argument("--reason")
    a = p.parse_args(argv)
    load = lambda f: json.load(sys.stdin if f == "-" else open(f))  # noqa: E731
    try:
        if a.op == "register":
            v = register_file(a.task_id, a.source, a.event_id, a.path)
        elif a.op == "hook":
            # Хук никогда не мешает агенту: любой сбой — запись в stderr и код 0, пустой ответ без решения.
            try:
                v = on_turn_end(a.harness, json.loads(sys.stdin.read() or "{}"), a.task_id)
            except Exception as e:  # noqa: BLE001
                print(f"completion hook: {type(e).__name__}: {e}", file=sys.stderr)
                v = dict(outcome="hook_error")
            log = os.environ.get("AGENT_STATUS_COMPLETION_HOOK_LOG")
            if log:
                with open(log, "a") as f:
                    f.write(json.dumps(dict(t=_now(), harness=a.harness, **v), ensure_ascii=False) + "\n")
            print("{}")
            return 0
        elif a.op == "accept":
            j = load(a.json_file)
            v = accept(j.get("entry"), j.get("verdict"), j.get("report"), j.get("author"), j.get("zip_exception"), tuple(j.get("verified_remote") or ()),
                       j.get("packaging"), j.get("packaging_reason"))
        elif a.op == "plan":
            v = plan(a.entry)
        elif a.op == "route-check":
            v = route_check(a.author)
        elif a.op == "deliver":
            v = deliver(a.entry, a.author)
        elif a.op == "deliver-pending":
            v = deliver_pending()
        elif a.op == "resolve":
            j = load(a.json_file)
            v = resolve(j.get("item"), j.get("outcome"), j.get("evidence"), j.get("author"), j.get("message_id"))
        elif a.op == "add-root":
            v = add_root(a.task_id, a.root, a.author)
        elif a.op == "skeleton":
            v = skeleton(a.task_id)
        elif a.op == "policy":
            v = set_policy(a.mode, a.author, a.reason) if a.mode else policy()
        elif a.op == "auto":
            v = auto(a.entry, dry_run=a.dry_run)
        elif a.op == "auto-tick":
            v = auto_tick(a.limit, only_unstarted=a.only_unstarted)
        elif a.op == "release-owner":
            v = set_release_owner(a.scope, a.task_id, a.author, a.reason) if a.task_id else release_owner(a.scope)
        else:
            v = card_status(a.task_id)
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 2
    print(json.dumps(v, ensure_ascii=False, indent=1))
    if a.op == "deliver" and v["status"] != "delivered":
        return 3
    if a.op == "register" and v["outcome"] in ("invalid", "rejected"):
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
