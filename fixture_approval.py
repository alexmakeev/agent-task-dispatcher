"""Unprivileged approval test double. Its only operation inserts a synthetic result."""
import datetime
import hashlib
import hmac
import json
from pathlib import Path
import sqlite3
import uuid

OPERATION = {"name": "fixture.configure_service", "args": {"service": "demo"}}
SCOPE = ("host", "task_id", "run_id", "request_id")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def decide(database, verification_key, envelope, expected, now):
    """Simulate one target-host decision. Caller supplies its outstanding request."""
    at = datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat()
    with sqlite3.connect(database) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS spent(nonce TEXT PRIMARY KEY, request_id TEXT UNIQUE);
            CREATE TABLE IF NOT EXISTS audit(at_utc TEXT, subject TEXT, host TEXT, task_id TEXT,
                run_id TEXT, request_id TEXT, operation TEXT, event TEXT, outcome TEXT);
        """)
        db.execute("BEGIN IMMEDIATE")
        subject = "unverified"

        def audit(event, result):
            db.execute("INSERT INTO audit VALUES (?,?,?,?,?,?,?,?,?)",
                       (at, subject, *(expected[k] for k in SCOPE), canonical(OPERATION), event, result))

        def reject(reason):
            audit("decision",reason)
            return reason

        if not isinstance(envelope,dict) or set(envelope)!={"claims","signature"}:
            return reject("invalid_envelope")
        claims = envelope["claims"]
        if not isinstance(claims,dict) or set(claims)!=set(SCOPE)|{
                "operation","subject","issued","expires","nonce","version"}:
            return reject("invalid_claims")
        signature = hmac.digest(verification_key, canonical(claims).encode(), hashlib.sha256).hex()
        if not isinstance(envelope["signature"],str) or not envelope["signature"].isascii():
            return reject("invalid_signature")
        if not hmac.compare_digest(signature,envelope["signature"]):
            return reject("invalid_signature")
        if claims["subject"]!="synthetic-operator" or claims["version"]!=1:
            return reject("untrusted_subject_or_version")
        subject = claims["subject"]
        if any(claims[k]!=expected[k] for k in SCOPE) or claims["operation"]!=OPERATION:
            return reject("scope_mismatch")
        try:
            if str(uuid.UUID(claims["nonce"]))!=claims["nonce"]:
                return reject("invalid_nonce")
        except (AttributeError,ValueError,TypeError):
            return reject("invalid_nonce")
        if type(claims["issued"]) is not int or type(claims["expires"]) is not int:
            return reject("invalid_time")
        if not 0<claims["expires"]-claims["issued"]<=60 or claims["issued"]>now:
            return reject("invalid_window")
        if now>=claims["expires"]:
            return reject("expired")
        try:
            db.execute("INSERT INTO spent VALUES (?,?)",(claims["nonce"],claims["request_id"]))
        except sqlite3.IntegrityError:
            return reject("replay")
        audit("decision","allowed")
        audit("start","synthetic")
        audit("outcome","synthetic_success")
        return "synthetic_success"


def completed(database, expected):
    if not database.is_file():
        return False
    try:
        with sqlite3.connect(Path(database).resolve().as_uri()+"?mode=ro",uri=True,timeout=.25) as db:
            return bool(db.execute("""SELECT 1 FROM audit WHERE host=? AND task_id=? AND run_id=?
                                   AND request_id=? AND operation=? AND event='outcome'
                                   AND outcome='synthetic_success'""",
                                   (*(expected[k] for k in SCOPE),canonical(OPERATION))).fetchone())
    except sqlite3.Error:
        return False
