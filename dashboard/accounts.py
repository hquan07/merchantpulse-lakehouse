"""SQLite store for dashboard accounts and single-use invitations."""

import hashlib
import json
import os
import secrets
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from werkzeug.security import generate_password_hash

SCHEMA = """
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('viewer','operator')),
    is_active INTEGER NOT NULL DEFAULT 1 CHECK(is_active IN (0,1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    last_login_at INTEGER
);
CREATE TABLE invitations (
    id INTEGER PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    used_at INTEGER,
    used_by_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL
);
"""


def path():
    return Path(os.environ["MP_DASHBOARD_AUTH_DB"])


def enabled():
    return bool(os.getenv("MP_DASHBOARD_AUTH_DB"))


@contextmanager
def connection():
    with closing(sqlite3.connect(path().absolute().as_uri() + "?mode=rw", uri=True, timeout=10)) as db:
        db.execute("PRAGMA foreign_keys=ON")
        with db:
            yield db


def migrate(source: Path):
    target = path()
    target.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    raw = source.read_bytes() if source.exists() else b"{}"
    records = json.loads(raw)
    if source.exists():
        backup = source.with_name(source.name + ".backup-" + secrets.token_hex(6))
        with os.fdopen(os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as out:
            out.write(raw)
    os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    try:
        with connection() as db:
            db.executescript(SCHEMA)
            now = int(time.time())
            for name, record in records.items():
                db.execute(
                    "INSERT INTO users(username,password_hash,role,created_at,updated_at) VALUES(?,?,?,?,?)",
                    (name, record["password"], record["role"], now, now),
                )
            if read_users(db) != records:
                raise ValueError("Dữ liệu sau chuyển đổi không khớp.")
    except Exception:
        target.unlink()
        raise
    return len(records)


def read_users(db):
    rows = db.execute("SELECT username,password_hash,role FROM users WHERE is_active=1")
    return {name: {"password": password, "role": role} for name, password, role in rows}


def lookup(name):
    with connection() as db:
        row = db.execute(
            "SELECT password_hash,role FROM users WHERE username=? AND is_active=1", (name,)
        ).fetchone()
    return {"password": row[0], "role": row[1]} if row else None


def save(name, password_hash, role):
    now = int(time.time())
    with connection() as db:
        db.execute(
            """INSERT INTO users(username,password_hash,role,created_at,updated_at) VALUES(?,?,?,?,?)
            ON CONFLICT(username) DO UPDATE SET password_hash=excluded.password_hash,
            role=excluded.role, is_active=1, updated_at=excluded.updated_at""",
            (name, password_hash, role, now, now),
        )


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def invite(hours):
    token = secrets.token_urlsafe(32)
    now = int(time.time())
    with connection() as db:
        db.execute(
            "INSERT INTO invitations(token_hash,created_at,expires_at) VALUES(?,?,?)",
            (digest(token), now, now + hours * 3600),
        )
    return token


def redeem(name, password, token):
    password_hash = generate_password_hash(password)
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        now = int(time.time())
        invitation = db.execute(
            "SELECT id FROM invitations WHERE token_hash=? AND used_at IS NULL AND expires_at>?",
            (digest(token), now),
        ).fetchone()
        if not invitation:
            return "Mã mời không hợp lệ, đã dùng hoặc hết hạn.", 400
        user = db.execute(
            """INSERT INTO users(username,password_hash,role,created_at,updated_at)
            VALUES(?,?,'viewer',?,?) ON CONFLICT(username) DO NOTHING""",
            (name, password_hash, now, now),
        )
        if not user.rowcount:
            return "Tên đăng nhập đã tồn tại.", 409
        db.execute(
            "UPDATE invitations SET used_at=?,used_by_user_id=? WHERE id=?",
            (now, user.lastrowid, invitation[0]),
        )
    return None, 201
