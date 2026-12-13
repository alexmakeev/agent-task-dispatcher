"""Управляемый рестарт с resume для доставки правки в занятую сессию (поручение оператора 7 декабря 2026, Коллоквиум
work/colloquium-resume-20261207).

Применяется только когда штатный steer недоступен (старый воркер без отметки возможностей, Neon, или воркер не жив).
Конечный автомат, шаги идемпотентны и продолжаются после обрыва (таблица restarts, ключ task_id+request_key):
  checked       предусловия; единственный владелец рабочей папки; незавершённые действия харнесса (дерево процессов)
  checkpointed  native ID сессии, транскрипт (размер, sha256), манифест папки (размер/mtime, sha256 файлов до 16 МБ)
  stopped       SIGTERM харнессу; дочерние процессы — только если их PID явно разрешены после проверки (allow_kill);
                подтверждение: харнесс и воркер не живы, транскрипт не растёт, канал failed/paused
  resumed       resume-work той же native-сессии (Claude --resume, Codex thread/resume, agy --conversation);
                ПЕРВЫЙ ход = заголовок рестарта + полный актуальный бриф; недоставленные старые сообщения → superseded_by
  received      квитанция сессии по message_id (delivery.stage received/applied) с ревизией брифа
  confirmed     исполнитель первым действием записал хеш брифа в <папка>/.dispatch/revision.txt
Где resume не поддержан или небезопасен — явный блокер, процесс не трогается.
Прерывание хода через API харнесса здесь НЕ используется (см. interrupt-probe: у Codex interrupt не останавливает команды).
"""
import contextlib
import hashlib
import json
import os
import re
import signal
import subprocess
import time
from pathlib import Path

import registry as old

STEPS = ("checked", "checkpointed", "stopped", "resumed", "received", "confirmed")
SKIP_DIRS = {".git", "build", ".gradle", "node_modules", ".cxx", "__pycache__", ".dart_tool", ".dispatch"}
HASH_LIMIT = 16 * 1024 * 1024
MAX_FILES = 50000
STOP_WAIT = 20
WORKER_WAIT = 30
SUPPORTED = ("claude", "astra", "neon")
HEADER = """РЕСТАРТ С ВОССТАНОВЛЕНИЕМ ТОЙ ЖЕ СЕССИИ (координатор, ключ {key}). Предыдущий ход остановлен, потому что правку нельзя было доставить в идущий ход ({why}).
Ревизия брифа (sha256 текста ниже): {brief}.
ПЕРВЫМ действием запиши в файл {ack} ровно одну строку: «{key} <код подтверждения из ПОСЛЕДНЕЙ строки этого сообщения>» — дочитай бриф до конца.
Чекпойнт состояния: {checkpoint} (sha256 {cp_sha}). Перед продолжением осмотри рабочую папку и сверь с чекпойнтом; не повторяй вслепую действия с побочными эффектами (сборки, установки, отправки, коммиты) — сначала проверь, сделаны ли они.
Прерванный ход (результат неизвестен — проверь по файлам): {interrupted}. Если в истории видишь «tool use was rejected» или «Request interrupted» — команда могла быть ЗАПУЩЕНА и выполнена частично: проверь её следы на диске, неидемпотентное не повторяй. Незавершённые действия, остановленные координатором: {unfinished}.
Ниже — ПОЛНЫЙ актуальный бриф. Он заменяет недоставленные сообщения ({superseded}); если ты видел эти правки частично или в истории, они отменены — действует этот бриф.

"""


def ensure(db):
    db.execute("""CREATE TABLE IF NOT EXISTS restarts(task_id TEXT, request_key TEXT, digest TEXT, step TEXT, data TEXT, created REAL, updated REAL,
                  PRIMARY KEY(task_id, request_key))""")


EXTERNAL = re.compile(r"send-notes|git\s+push|adb\s+(-s\s+\S+\s+)?(install|push|uninstall)|\bssh\s|\bscp\s|\brsync\s|curl\s.*-X\s*(POST|PUT|DELETE)|"
                      r"\bgh\s+(pr|release|api)|npm\s+publish|twine\s+upload|gradle\S*\s.*publish|dokploy|kubectl\s+apply")


def _ps_full():
    r = subprocess.run(["/bin/ps", "-axo", "pid=,ppid=,pgid=,lstart=,command="], capture_output=True, text=True)
    if r.returncode or not r.stdout.strip():
        raise ValueError("restart: ps не отработал — без инвентаризации процессов остановка запрещена")
    rows = []
    for line in r.stdout.splitlines():
        parts = line.split(None, 8)
        if len(parts) >= 8 and parts[0].isdigit():
            rows.append(dict(pid=int(parts[0]), ppid=int(parts[1]), pgid=int(parts[2]), lstart=" ".join(parts[3:8]),
                             command=(parts[8] if len(parts) > 8 else "")[:300]))
    return rows


def _ps():
    return [(r["pid"], r["ppid"], r["command"]) for r in _ps_full()]


def _same(k):
    """Процесс жив и это тот же процесс (время старта совпадает) — защита от повторного использования PID."""
    r = subprocess.run(["/bin/ps", "-o", "lstart=", "-p", str(k["pid"])], capture_output=True, text=True)
    return bool(r.stdout.strip()) and (not k.get("lstart") or " ".join(r.stdout.split()) == " ".join(k["lstart"].split()))


def h_pgid(pid):
    try:
        return os.getpgid(pid)
    except ProcessLookupError:
        return None


def _alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def descendants(pid):
    rows, out, frontier = _ps_full(), [], {pid}
    while frontier:
        nxt = {r["pid"] for r in rows if r["ppid"] in frontier}
        out += [r for r in rows if r["pid"] in nxt]
        frontier = nxt
    return out


HELPER_MARKERS = ("cua_node", "/node_modules/@openai/codex", "/node_modules/@anthropic-ai/claude-code", "mcp-server", "/.local/bin/agy")


def split_helpers(kids, argv0):
    """Служебные процессы самого харнесса (его бинарники, MCP/помощники) — не «действия». Действия: shell, сборки, скрипты."""
    pkg = str(Path(os.path.realpath(argv0)).parent.parent) if argv0 else None
    helpers, actions = [], []
    for k in kids:
        cmd = k["command"]
        first = cmd.split()[0] if cmd else ""
        is_helper = any(m in cmd for m in HELPER_MARKERS) or (pkg and first.startswith(pkg)) or (first and Path(first).name in ("codex", "claude", "agy"))
        (helpers if is_helper and "zsh" not in first and "bash" not in first else actions).append(k)
    return helpers, actions


def _cwd_processes(folder):
    """Процессы, у которых текущий каталог внутри рабочей папки (lsof)."""
    r = subprocess.run(["/usr/sbin/lsof", "-a", "-d", "cwd", "-Fpn"], capture_output=True, text=True)
    if not r.stdout.strip():
        raise ValueError("restart: lsof не отработал — проверка владельца папки невозможна")
    res, pid = [], None
    for line in r.stdout.splitlines():
        if line.startswith("p"):
            pid = int(line[1:])
        elif line.startswith("n") and pid is not None:
            path = Path(line[1:])
            if path == folder or folder in path.parents:
                res.append(pid)
    return res


def _harness(task_id):
    import dialogue
    rec = dialogue.harness_record_path(task_id)
    if not rec.exists():
        return None
    info = json.loads(rec.read_text())
    return dict(pid=int(info["pid"]), argv0=info["argv0"], alive=dialogue._pid_alive(int(info["pid"]), info["argv0"]))


def owners(db, task, own_pids=()):
    """Блокеры единственного владельца: другие живые карточки с пересекающимися owned_paths и чужие процессы в той же папке (или вложенной)."""
    import dialogue
    import dispatcher as d
    folder = Path(task["folder"]).resolve()
    my_wm, my_op, my_sl, _ = d.task_lease_spec(db, task["task_id"], default_mode="exclusive")
    my_lease = dict(folder=str(folder), write_mode=my_wm, owned_paths=my_op, shared_locks=my_sl)
    out = []
    disjoint_pids = set()
    for r in db.execute("""SELECT t.task_id,x.folder,c.state FROM tasks t JOIN dispatch x ON x.task_id=t.task_id
                           LEFT JOIN conversations c ON c.run_id=x.run_id WHERE t.task_id<>? AND x.archived=0""", (task["task_id"],)):
        if not r["folder"] or r["state"] not in ("starting", "ready", "busy"):
            continue
        with_folder = Path(r["folder"]).resolve() if Path(r["folder"]).exists() else Path(r["folder"])
        if with_folder == folder or folder in with_folder.parents or with_folder in folder.parents:
            other_wm, other_op, other_sl, _ = d.task_lease_spec(db, r["task_id"], default_mode="exclusive")
            other_lease = dict(folder=str(with_folder), write_mode=other_wm, owned_paths=other_op, shared_locks=other_sl)
            if d.leases_conflict(other_lease, my_lease):
                out.append(f"папкой {folder} владеет и живая карточка {r['task_id']} ({r['state']})")
            else:
                with contextlib.suppress(Exception):
                    h = _harness(r["task_id"])
                    if h and h["alive"]:
                        disjoint_pids.add(h["pid"])
                        for k in descendants(h["pid"]):
                            disjoint_pids.add(k["pid"])
    allowed = set(own_pids) | disjoint_pids | {os.getpid()}
    foreign = [p for p in _cwd_processes(folder) if p not in allowed]
    if foreign:
        rows = {p: c for p, _, c in _ps()}
        out.append("в папке работают чужие процессы: " + "; ".join(f"{p} {rows.get(p, '')[:80]}" for p in foreign[:10]))
    return out


def _iter_checkpoint_paths(folder, owned_paths=None):
    """Yield (path, skipped_dir_rel_or_None) for checkpoint: scoped to owned_paths when set."""
    if not owned_paths or "." in owned_paths:
        for root, dirs, names in os.walk(folder):
            for dname in list(dirs):
                if dname in SKIP_DIRS:
                    yield None, str(Path(root, dname).relative_to(folder))
                    dirs.remove(dname)
            for n in names:
                yield Path(root, n), None
        return
    seen = set()
    for rel in owned_paths:
        target = folder / rel
        if not target.exists():
            continue
        if target.is_file() or target.is_symlink():
            if target not in seen:
                seen.add(target)
                yield target, None
        elif target.is_dir():
            for root, dirs, names in os.walk(target):
                for dname in list(dirs):
                    if dname in SKIP_DIRS:
                        yield None, str(Path(root, dname).relative_to(folder))
                        dirs.remove(dname)
                for n in names:
                    p = Path(root, n)
                    if p not in seen:
                        seen.add(p)
                        yield p, None


def checkpoint(task, conv, target):
    import dialogue
    import dispatcher as d
    folder = Path(task["folder"]).resolve()
    owned_paths = None
    with contextlib.suppress(Exception):
        with old.connect() as db:
            wm, op, _sl, _ad = d.task_lease_spec(db, task["task_id"], default_mode=None)
            if wm == "scoped_write" and op and "." not in op:
                owned_paths = op
    files, total, skipped = [], 0, []
    for p, sk in _iter_checkpoint_paths(folder, owned_paths):
        if sk is not None:
            skipped.append(sk)
            continue
        try:
            st = p.lstat()
        except OSError:
            continue
        item = dict(path=str(p.relative_to(folder)), size=st.st_size, mtime=st.st_mtime)
        if st.st_size <= HASH_LIMIT and p.is_file():
            item["sha256"] = hashlib.sha256(p.read_bytes()).hexdigest()
        files.append(item)
        total += 1
        if total > MAX_FILES:
            raise ValueError(f"restart: в папке больше {MAX_FILES} файлов — нужен внешний чекпойнт (архив/снимок ФС)")
    tr = dialogue.native_transcript(task["harness"], conv["session"]) if conv and conv["session"] else None
    data = dict(created=old.utc(time.time()), task_id=task["task_id"], run_id=task["run_id"], harness=task["harness"], folder=str(folder),
                owned_paths=owned_paths,
                native_session_id=conv["session"] if conv else None,
                transcript=dict(path=str(tr), size=tr.stat().st_size, sha256=hashlib.sha256(tr.read_bytes()).hexdigest()) if tr and tr.exists() else None,
                skipped_dirs=skipped, files=files)
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(data, ensure_ascii=False, indent=1).encode()
    tmp = target.with_suffix(".tmp")
    tmp.write_bytes(raw)
    os.replace(tmp, target)
    return dict(path=str(target), sha256=hashlib.sha256(raw).hexdigest(), files=len(files), skipped_dirs=skipped,
                native_session_id=data["native_session_id"], transcript=data["transcript"])


def compare(cp_path, folder):
    """Сверка папки с чекпойнтом: что изменилось/исчезло/появилось (для отчёта и тестов)."""
    data = json.loads(Path(cp_path).read_text())
    before = {f["path"]: f for f in data["files"]}
    now = {}
    for root, dirs, names in os.walk(folder):
        dirs[:] = [x for x in dirs if x not in SKIP_DIRS]
        for n in names:
            p = Path(root, n)
            if p.is_file():
                size = p.stat().st_size
                now[str(p.relative_to(folder))] = (hashlib.sha256(p.read_bytes()).hexdigest() if size <= HASH_LIMIT else None, size)
    return dict(missing=sorted(set(before) - set(now)), added=sorted(set(now) - set(before)),
                changed=sorted(k for k in set(before) & set(now) if (before[k].get("sha256") and now[k][0] and before[k]["sha256"] != now[k][0])
                               or before[k]["size"] != now[k][1]))


def _record(db, task_id, key):
    ensure(db)
    r = db.execute("SELECT * FROM restarts WHERE task_id=? AND request_key=?", (task_id, key)).fetchone()
    return (dict(r) | {"data": json.loads(r["data"])}) if r else None


def _save(task_id, key, digest, step, data):
    with old.connect() as db:
        ensure(db)
        now = time.time()
        db.execute("""INSERT INTO restarts VALUES (?,?,?,?,?,?,?) ON CONFLICT(task_id,request_key)
                      DO UPDATE SET step=excluded.step,data=excluded.data,updated=excluded.updated""",
                   (task_id, key, digest, step, json.dumps(data, ensure_ascii=False), now, now))


def preconditions(db, task, conv, force=False):
    import delivery
    import dialogue
    import dispatcher as d
    b = []
    other = pending_restart(db, task["task_id"])
    if other:
        b.append(f"уже идёт рестарт {other['request_key']} (шаг {other['step']}) — продолжите его тем же ключом; второй рестарт карточки запрещён")
    if task["host_ref"] != "mac":
        b.append("resume не поддержан: удалённый хост — только ожидание или смена исполнителя на Mac")
    if task["harness"] not in SUPPORTED:
        b.append(f"resume не поддержан для харнесса {task['harness']}")
    if not dialogue.is_work_profile(db, task["run_id"]):
        b.append("resume не поддержан: текстовый профиль (нет resume-work) — ожидание конца хода или новая карточка")
    # phase=error после подтверждённой остановки (operator_restart и др. возобновляемые) не мешает продолжить сессию: resume_work это допускает
    recoverable = bool(conv and conv["state"] == "failed" and conv["failure"] in dialogue.RESUMABLE_FAILURES and task["phase"] == "error")
    if task["archived"] or task["cancel_requested"] or (task["phase"] in d.END and not recoverable):
        b.append(f"карточка закрыта/архивирована/отменяется ({task['phase']})")
    if not conv or not conv["session"]:
        b.append("нет native ID сессии — продолжение той же сессии невозможно")
    elif not dialogue.session_persisted(task["harness"], conv["session"]):
        b.append(f"сессия {conv['session']} не сохранена харнессом — resume невозможен")
    if conv and conv["state"] in ("busy", "starting"):
        w = delivery.worker(db, task["run_id"])
        if not force and w["known"] and w["steer"] and w["alive"]:
            b.append("штатный steer доступен (воркер новой версии) — используйте clarify --require-receipt; рестарт не нужен")
        cur = db.execute("""SELECT message_id FROM messages WHERE run_id=? AND state IN ('sending','accepted') AND answer IS NULL
                            ORDER BY seq LIMIT 1""", (task["run_id"],)).fetchone()
        dialogue_schema = db.execute("SELECT 1 FROM sqlite_master WHERE name='work_resume_attempts'").fetchone()
        if cur and dialogue_schema and db.execute("SELECT 1 FROM work_resume_attempts WHERE run_id=? AND message_id=? AND interrupted NOT LIKE 'none:%' AND interrupted NOT LIKE 'restart:%'",
                                                  (task["run_id"], cur[0])).fetchone():
            b.append("идущий ход сам является resume после обрыва — повторный resume запрещён (resume_already_attempted); дождаться конца хода")
    elif conv and conv["state"] == "ready":
        b.append("сессия свободна — рестарт не нужен, используйте clarify --require-receipt")
    elif conv and conv["state"] == "failed" and conv["failure"] not in dialogue.RESUMABLE_FAILURES:
        b.append(f"канал упал с невозобновляемой причиной {conv['failure']} — resume запрещён; recovery-check и решение координатора")
    elif conv and conv["state"] not in ("failed", "paused"):
        b.append(f"канал в состоянии {conv['state']} — рестарт не применим")
    return b


def _hold_pending(db, run, key):
    """Режим boundary: ждущие сообщения придерживаются (state failed + held_for_restart), чтобы воркер — в том числе старой версии,
    который на границе хода берёт следующее pending, — не начал с ними новый ход. Возврат — _release_held (abandon / отказ resume)."""
    return db.execute("UPDATE messages SET state='failed',detail='held_for_restart:'||?||':pending:' WHERE run_id=? AND state='pending'",
                      (key, run)).rowcount


def draining(db, task_id):
    """Ключ рестарта в режиме boundary, ожидающего границы хода (для dialogue.persist: новое сообщение сразу придерживается)."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='restarts'").fetchone():
        return None
    r = db.execute("SELECT request_key FROM restarts WHERE task_id=? AND step='draining' ORDER BY created DESC LIMIT 1", (task_id,)).fetchone()
    return r[0] if r else None


def restart(task_id, text, request_key, author, allow_kill=(), force=False, receipt_wait=180.0, boundary=False):
    import delivery
    import dialogue
    import dispatcher as d
    d.bounded(request_key, 200)
    d.bounded(text, 30 * 1024)
    digest = hashlib.sha256(text.encode()).hexdigest()
    with old.connect() as db:
        db.execute("BEGIN IMMEDIATE")
        task = d.get(db, task_id)
        rec = _record(db, task_id, request_key)
        if rec and rec["digest"] != digest:
            raise ValueError("restart: тот же ключ с другим текстом брифа (idempotency conflict)")
        if rec is None:
            conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
            blockers = preconditions(db, task, conv, force)
            h = _harness(task_id)
            live_harness = bool(h and h["alive"] and conv and conv["state"] in ("busy", "starting"))
            own = [h["pid"]] + [x["pid"] for x in descendants(h["pid"])] if live_harness else []
            blockers += owners(db, task, own)
            if blockers:
                return dict(task_id=task_id, step=None, status="blocked", blockers=blockers)
            data = dict(author=author, started=old.utc(time.time()), native_session_id=conv["session"], conv_state=conv["state"],
                        harness_pid=h["pid"] if live_harness else None, ack_file=str(Path(task["folder"]) / ".dispatch" / "revision.txt"),
                        brief_sha256=digest, why=("воркер без доставки внутри хода" if conv["state"] in ("busy", "starting") else f"канал {conv['state']}"))
            first = "checked"
            if boundary and conv["state"] in ("busy", "starting"):
                # T-02 (Коллоквиум clarify, круг 2): перевод живой карточки на новый код БЕЗ прерывания хода — очередь придерживается,
                # идущий ход заканчивается сам, затем останавливается уже простаивающий процесс (без незавершённых действий).
                first = "draining"
                data["boundary"] = dict(requested=old.utc(time.time()), held=_hold_pending(db, task["run_id"], request_key))
            db.execute("INSERT INTO restarts VALUES (?,?,?,?,?,?,?)", (task_id, request_key, digest, first, json.dumps(data, ensure_ascii=False),
                                                                      time.time(), time.time()))
            rec = dict(step=first, data=data)
    data, step = rec["data"], rec["step"]

    if step == "draining":
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            _hold_pending(db, task["run_id"], request_key)
            conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
        h = _harness(task_id)
        if conv["state"] in ("busy", "starting") and h and h["alive"]:
            return dict(task_id=task_id, request_key=request_key, step=step, status="in_progress", data=data,
                        note="граница хода: ход не прерывается; новые сообщения карточки придерживаются и в сессию не уходят",
                        next_action="повторить с тем же ключом после конца хода (или паузы по лимиту); выдача заблокирована до подтверждения ревизии")
        data["harness_pid"] = h["pid"] if h and h["alive"] else None
        data["drained"] = dict(at=old.utc(time.time()), conversation=conv["state"], failure=conv["failure"])
        data["conv_state"] = conv["state"]
        step = "checked"
        _save(task_id, request_key, digest, step, data)

    if step == "checked":
        with old.connect() as db:
            conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
        cp = checkpoint(task, conv, d.path_for(task_id) / "materials" / f"restart-{hashlib.sha256(request_key.encode()).hexdigest()[:12]}" / "checkpoint.json")
        data["checkpoint"] = cp
        step = "checkpointed"
        _save(task_id, request_key, digest, step, data)

    if step == "checkpointed":
        pid = data.get("harness_pid")
        if pid:
            h = _harness(task_id)
            if h and h["pid"] == pid and h["alive"]:
                # Барьер (находка opus): SIGSTOP харнессу на время инвентаризации — новые инструменты не стартуют между осмотром и остановкой.
                os.kill(pid, signal.SIGSTOP)
                try:
                    kids = descendants(pid)
                    helpers, actions = split_helpers(kids, h["argv0"])
                    external = [k for k in actions if EXTERNAL.search(k["command"])]
                    unknown = [k for k in actions if k["pid"] not in set(allow_kill)]
                    if external or unknown:
                        data["unfinished"] = actions
                        _save(task_id, request_key, digest, step, data)
                        why = (["внешние действия с побочным эффектом — прерывать нельзя, только дождаться: " +
                                "; ".join(f"{k['pid']} {k['command'][:120]}" for k in external)] if external else []) + \
                              (["незавершённые действия харнесса — принудительная остановка небезопасна без явного разрешения: " +
                                "; ".join(f"{k['pid']} {k['command'][:120]}" for k in unknown)] if unknown else [])
                        return dict(task_id=task_id, step=step, status="blocked", checkpoint=data["checkpoint"], blockers=why,
                                    next_action="дождаться их завершения и повторить с тем же ключом, либо после проверки передать allow_kill=[PID…]")
                    data["helpers"], data["unfinished"] = helpers, actions
                    _save(task_id, request_key, digest, step, data)      # список наблюдения сохранён ДО сигналов
                    own_pgid = os.getpgid(0)
                    for k in sorted(actions, key=lambda k: -k["pid"]):   # группа инструмента целиком (у инструментов свой pgid)
                        if not _same(k):
                            continue
                        try:
                            if k["pgid"] not in (own_pgid, h_pgid(pid)):
                                os.killpg(k["pgid"], signal.SIGTERM)
                            else:
                                os.kill(k["pid"], signal.SIGTERM)
                        except (ProcessLookupError, PermissionError):
                            pass
                    os.kill(pid, signal.SIGTERM)
                    data["signalled"] = True
                finally:
                    try:
                        os.kill(pid, signal.SIGCONT)
                    except ProcessLookupError:
                        pass
                deadline = time.monotonic() + STOP_WAIT
                while time.monotonic() < deadline and dialogue._pid_alive(pid, h["argv0"]):
                    time.sleep(0.3)
                if dialogue._pid_alive(pid, h["argv0"]):
                    if split_helpers(descendants(pid), h["argv0"])[1] or [k for k in data["unfinished"] if _same(k)]:
                        return dict(task_id=task_id, step=step, status="blocked",
                                    blockers=["харнесс не остановился по SIGTERM, а действия ещё живы — SIGKILL небезопасен"])
                    os.kill(pid, signal.SIGKILL)
                    data["sigkill"] = True
                    time.sleep(1)
            deadline = time.monotonic() + WORKER_WAIT
            while time.monotonic() < deadline and any(dialogue.turn_alive(task_id)):
                time.sleep(0.5)
        worker, harness = dialogue.turn_alive(task_id)
        tr = (data["checkpoint"].get("transcript") or {}).get("path")
        sizes = []
        for _ in range(3):
            sizes.append(Path(tr).stat().st_size if tr and Path(tr).exists() else None)
            time.sleep(1)
        with old.connect() as db:
            conv = db.execute("SELECT * FROM conversations WHERE run_id=?", (task["run_id"],)).fetchone()
        tracked = data.get("unfinished", []) + data.get("helpers", [])
        deadline = time.monotonic() + STOP_WAIT
        while time.monotonic() < deadline and [k for k in tracked if _same(k)]:
            time.sleep(0.5)
        survivors = [k["pid"] for k in tracked if _same(k)]
        with old.connect() as db:
            in_folder = owners(db, task)
        transcript_ok = (not tr and not data["checkpoint"].get("transcript")) or (None not in sizes and len(set(sizes)) == 1)
        confirmed = (not worker and not harness and transcript_ok and conv["state"] in ("failed", "paused", "closed")
                     and not survivors and not in_folder)
        data["stop"] = dict(at=old.utc(time.time()), worker_alive=worker, harness_alive=harness, transcript_sizes=sizes,
                            conversation=conv["state"], failure=conv["failure"], survivors=survivors, folder_owners=in_folder, confirmed=confirmed)
        if not confirmed:
            _save(task_id, request_key, digest, step, data)
            return dict(task_id=task_id, step=step, status="blocked", blockers=[f"остановка не подтверждена: {data['stop']}"])
        if data.get("signalled"):   # причину знаем точно, только если остановку выполнил сам рестарт (харнесс мог сообщить свою ошибку)
            with old.connect() as db:
                db.execute("UPDATE conversations SET state='failed',failure='operator_restart' WHERE run_id=? AND state IN ('failed','paused')",
                           (task["run_id"],))
        step = "stopped"
        _save(task_id, request_key, digest, step, data)

    if step == "stopped":
        run = task["run_id"]
        with old.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            started = rec_created(db, task_id, request_key)
            late = [r["request_key"] for r in db.execute("""SELECT request_key FROM messages WHERE run_id=? AND created>? AND answer IS NULL
                     AND state IN ('pending','failed') AND COALESCE(detail,'') NOT LIKE 'superseded_by:%' AND request_key<>?""", (run, started, request_key))]
            if late:
                return dict(task_id=task_id, step=step, status="blocked",
                            blockers=["после начала рестарта пришли новые сообщения: " + ", ".join(late) +
                                      " — включите их в полный бриф: этот рестарт закройте (abandon:true, тот же ключ) и запустите с новым ключом"])
            # Недоставленное придерживается (не теряется из брифа и не уйдёт раньше конверта); заменяется только после успешного resume.
            undelivered = """run_id=? AND answer IS NULL AND (state='pending' OR (state='failed' AND COALESCE(detail,'') NOT IN
                             ('delivery_or_result_unknown','turn_timeout_result_unknown') AND COALESCE(detail,'') NOT LIKE 'superseded_by:%'
                             AND COALESCE(detail,'') NOT LIKE 'redirected:%' AND COALESCE(detail,'') NOT LIKE 'held_for_restart:%' AND acknowledged=0))"""
            for r in db.execute("SELECT message_id,state,detail FROM messages WHERE " + undelivered, (run,)).fetchall():
                db.execute("UPDATE messages SET state='failed',detail=? WHERE message_id=?",
                           (f"held_for_restart:{request_key}:{r['state']}:{r['detail'] or ''}", r["message_id"]))
            held = [r["request_key"] for r in db.execute("SELECT request_key FROM messages WHERE run_id=? AND detail LIKE ? ORDER BY seq",
                                                          (run, f"held_for_restart:{request_key}:%"))]
            interrupted = [r["request_key"] for r in db.execute("""SELECT request_key FROM messages WHERE run_id=? AND state='failed' AND answer IS NULL
                           AND acknowledged=1 AND detail IN ('delivery_or_result_unknown','turn_timeout_result_unknown')""", (run,))]
        if "envelope" not in data:   # конверт строится один раз и хранится: повтор после сбоя передаёт тот же текст (replay в resume_work)
            cp = data["checkpoint"]
            nonce = hashlib.sha256((request_key + digest).encode()).hexdigest()[:20]
            data["ack_line"] = f"{request_key} {nonce}"
            data["envelope"] = HEADER.format(why=data["why"], key=request_key, ack=data["ack_file"], checkpoint=cp["path"], cp_sha=cp["sha256"],
                                             brief=digest, interrupted=", ".join(interrupted) or "нет",
                                             unfinished=("; ".join(k["command"][:100] for k in data.get("unfinished", [])) or "нет"),
                                             superseded=", ".join(held) or "нет") + text + f"\n\nПоследняя строка брифа — код подтверждения: {nonce}\n"
            data["superseded"], data["interrupted"] = held, interrupted
            ack = Path(data["ack_file"])
            if ack.exists():
                ack.unlink()   # старое подтверждение не должно засчитаться (находка neon)
            _save(task_id, request_key, digest, step, data)
        r = dialogue.resume_work(task_id, data["envelope"], request_key)
        if r.get("harvested"):
            r = dialogue.resume_work(task_id, data["envelope"], request_key)
        if not r.get("resumed"):
            _release_held(run, request_key)
            data["resume"] = r
            data.pop("envelope", None)
            _save(task_id, request_key, digest, step, data)
            return dict(task_id=task_id, step=step, status="blocked", blockers=[f"resume отказал: {r.get('reason')} — придержанные сообщения возвращены"], resume=r)
        with old.connect() as db:   # одной транзакцией: замена придержанного и прерванного, отдельный бюджет resume (opus-06)
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE messages SET detail=? WHERE run_id=? AND detail LIKE ?", ("superseded_by:" + request_key, run, f"held_for_restart:{request_key}:%"))
            db.execute("""UPDATE messages SET detail=? WHERE run_id=? AND state='failed' AND answer IS NULL AND acknowledged=1
                          AND detail IN ('delivery_or_result_unknown','turn_timeout_result_unknown')""", ("superseded_by:" + request_key, run))
            db.execute("UPDATE work_resume_attempts SET interrupted='restart:'||interrupted WHERE run_id=? AND message_id=? AND interrupted NOT LIKE 'restart:%'",
                       (run, r["message"]["message_id"]))
        data["message_id"] = r["message"]["message_id"]
        step = "resumed"
        _save(task_id, request_key, digest, step, data)

    if step in ("resumed", "received"):
        deadline = time.monotonic() + receipt_wait
        while True:
            with old.connect() as db:
                view = dialogue.message_view(db, data["message_id"])
            ack = Path(data["ack_file"])
            ack_ok = ack.exists() and ack.read_text().strip() == data["ack_line"]
            if step == "resumed" and not view["delivered"] and ack_ok:   # Neon: эха ID нет — квитанция = файл с кодом из конца брифа
                view = dict(view, delivered=True, receipt=dict(by="executor_ack_file", by_id=False, message_id=data["message_id"]))
            if view["delivered"] and step == "resumed":
                data["receipt"] = dict(view["receipt"], brief_revision=view["brief_revision"], at=old.utc(time.time()))
                step = "received"
                _save(task_id, request_key, digest, step, data)
            if step == "received" and ack_ok:
                data["executor_ack"] = dict(file=str(ack), line=data["ack_line"], at=old.utc(time.time()))
                step = "confirmed"
                _save(task_id, request_key, digest, step, data)
                break
            if time.monotonic() >= deadline:
                break
            time.sleep(1)
    with old.connect() as db:
        applied = dialogue.message_view(db, data["message_id"])["stage"] == "applied" if data.get("message_id") else False
    status = "confirmed" if step == "confirmed" else "in_progress"
    return dict(task_id=task_id, request_key=request_key, step=step, status=status, applied=applied, data=data,
                note="confirmed = исполнитель получил и прочёл ревизию до конца; учтена (applied) — когда ход с ней завершится ответом; до этого шлюз выдачи блокирует",
                next_action=None if status == "confirmed" else "повторить с тем же ключом позже — шаг продолжится (ожидание квитанции/подтверждения ревизии)")


def _release_held(run, key):
    with old.connect() as db:
        for r in db.execute("SELECT message_id,detail FROM messages WHERE run_id=? AND detail LIKE ?", (run, f"held_for_restart:{key}:%")).fetchall():
            _, _, st, det = r["detail"].split(":", 3)
            db.execute("UPDATE messages SET state=?,detail=? WHERE message_id=?", (st, det or None, r["message_id"]))


def abandon(task_id, key, author):
    """Закрыть рестарт, который ещё не дошёл до resume (например, блок «поздние сообщения»): придержанное возвращается."""
    import dispatcher as d
    with old.connect() as db:
        task = d.get(db, task_id)
        rec = _record(db, task_id, key)
    if rec is None:
        raise ValueError("restart: нет рестарта с таким ключом")
    if rec["step"] not in ("draining", "checked", "checkpointed", "stopped") or rec["data"].get("message_id"):
        raise ValueError(f"restart: шаг {rec['step']} — конверт уже передан, закрыть нельзя")
    _release_held(task["run_id"], key)
    rec["data"]["abandoned"] = dict(by=author, at=old.utc(time.time()))
    _save(task_id, key, rec["digest"], "abandoned", rec["data"])
    return dict(task_id=task_id, request_key=key, step="abandoned")


def rec_created(db, task_id, key):
    return db.execute("SELECT created FROM restarts WHERE task_id=? AND request_key=?", (task_id, key)).fetchone()[0]


def status(task_id):
    with old.connect() as db:
        ensure(db)
        return [dict(r) | {"data": json.loads(r["data"])} for r in db.execute("SELECT * FROM restarts WHERE task_id=? ORDER BY created", (task_id,))]


def pending_restart(db, task_id):
    """Для шлюза выдачи: рестарт с новой ревизией начат, но ревизия ещё не подтверждена исполнителем."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='restarts'").fetchone():
        return None
    r = db.execute("SELECT request_key,step FROM restarts WHERE task_id=? AND step NOT IN ('confirmed','abandoned') ORDER BY created DESC LIMIT 1", (task_id,)).fetchone()
    return dict(r) if r else None
