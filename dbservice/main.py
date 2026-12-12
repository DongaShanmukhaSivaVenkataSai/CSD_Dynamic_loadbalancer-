#!/usr/bin/env python3
"""
Chat Database Service (DBaaS)

The single source of truth shared by every chat backend. It stores messages
(already encrypted, signed and HMAC-protected by the backends), the backends'
public signing keys and user presence, in SQLite.

* Every endpoint except /health requires the shared service token
  (header X-Service-Token). /reset-state also requires the admin token.
* All writes go through one asyncio writer task that owns the only write
  connection and commits queued writes in batches (one transaction per batch).
* Deduplication: msg_id is UNIQUE and inserts use ON CONFLICT DO NOTHING, so a
  retried message is stored once no matter which backend receives it.

    python3 dbservice/main.py --port 8001
"""

import argparse
import asyncio
import hmac
import os
import sqlite3
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import List

import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.secrets import load_secret  # noqa: E402

DEFAULT_DB_PATH = Path(__file__).resolve().parent / "data" / "chat_service.db"
PRESENCE_TTL_SEC = 15.0  # a backend that stops sending heartbeats loses its users after this
MAX_BATCH = 200
NOW_SQL = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')"

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS messages (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    msg_id       TEXT NOT NULL UNIQUE,
    username     TEXT NOT NULL,
    display_name TEXT NOT NULL,
    ciphertext   TEXT NOT NULL,
    signature    TEXT NOT NULL,
    signer       TEXT NOT NULL,
    hmac_digest  TEXT NOT NULL,
    timestamp    TEXT NOT NULL,
    created_at   TEXT NOT NULL DEFAULT ({NOW_SQL})
);
CREATE TABLE IF NOT EXISTS users (
    username     TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    first_seen   TEXT NOT NULL DEFAULT ({NOW_SQL}),
    last_seen    TEXT NOT NULL DEFAULT ({NOW_SQL})
);
CREATE TABLE IF NOT EXISTS signers (
    signer_id      TEXT PRIMARY KEY,
    public_key_pem TEXT NOT NULL,
    registered_at  TEXT NOT NULL DEFAULT ({NOW_SQL})
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO meta (key, value) VALUES ('epoch', '1');
"""

MESSAGE_COLUMNS = "id, msg_id, username, display_name, ciphertext, signature, signer, hmac_digest, timestamp, created_at"


# ============================================================
# REQUEST MODELS
# ============================================================

class MessageIn(BaseModel):
    msg_id: str = Field(min_length=1, max_length=128)
    username: str = Field(min_length=1, max_length=64)
    display_name: str = Field(min_length=1, max_length=64)
    ciphertext: str
    signature: str
    signer: str = Field(min_length=1, max_length=64)
    hmac_digest: str
    timestamp: str


class SignerIn(BaseModel):
    signer_id: str = Field(min_length=1, max_length=64)
    public_key_pem: str


class OnlineUser(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    display_name: str = Field(min_length=1, max_length=64)


class PresenceIn(BaseModel):
    users: List[OnlineUser]


class SignerConflict(Exception):
    pass


# ============================================================
# STORAGE
# ============================================================

def connect(db_path: str, read_only: bool = False) -> sqlite3.Connection:
    if read_only:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10.0)
    else:
        # isolation_level=None: we issue BEGIN/COMMIT/SAVEPOINT ourselves.
        conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")  # durable with WAL; OFF could lose commits
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


class Store:
    def __init__(self, db_path: str):
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        conn = connect(db_path)
        conn.executescript(SCHEMA)
        conn.close()

        self._local = threading.local()  # one read connection per worker thread
        self._queue: asyncio.Queue = None
        self._writer: asyncio.Task = None
        # server_id -> (last heartbeat time, {username: display_name}); presence is ephemeral
        self.presence = {}

    # ---- reads (run in FastAPI's thread pool) ----

    def reader(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = connect(self.db_path, read_only=True)
            self._local.conn = conn
        return conn

    def epoch(self) -> int:
        return int(self.reader().execute("SELECT value FROM meta WHERE key = 'epoch'").fetchone()[0])

    # ---- writes (single writer task, batched transactions) ----

    async def start(self):
        self._queue = asyncio.Queue()
        self._writer = asyncio.create_task(self._writer_loop())

    async def stop(self):
        if self._writer:
            self._writer.cancel()
            await asyncio.gather(self._writer, return_exceptions=True)

    async def write(self, kind: str, payload):
        future = asyncio.get_running_loop().create_future()
        await self._queue.put((kind, payload, future))
        return await future

    async def _writer_loop(self):
        conn = connect(self.db_path)
        try:
            while True:
                batch = [await self._queue.get()]
                while len(batch) < MAX_BATCH and not self._queue.empty():
                    batch.append(self._queue.get_nowait())
                self._commit_batch(conn, batch)
        finally:
            conn.close()

    def _commit_batch(self, conn, batch):
        results = []
        try:
            conn.execute("BEGIN IMMEDIATE")
            for kind, payload, _ in batch:
                # A savepoint per item: one bad item fails alone instead of the whole batch.
                conn.execute("SAVEPOINT item")
                try:
                    results.append(self._apply(conn, kind, payload))
                    conn.execute("RELEASE item")
                except Exception as exc:  # noqa: BLE001 - reported to that item's caller
                    conn.execute("ROLLBACK TO item")
                    conn.execute("RELEASE item")
                    results.append(exc)
            conn.execute("COMMIT")
        except Exception as exc:  # noqa: BLE001
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            results = [exc] * len(batch)

        # Callers are answered only after the commit, so "saved" really means saved.
        for (_, _, future), result in zip(batch, results):
            if future.done():
                continue
            if isinstance(result, Exception):
                future.set_exception(result)
            else:
                future.set_result(result)

    def _apply(self, conn, kind, payload):
        if kind == "message":
            m: MessageIn = payload
            inserted = conn.execute(
                "INSERT INTO messages (msg_id, username, display_name, ciphertext, signature, signer, hmac_digest, timestamp) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(msg_id) DO NOTHING RETURNING id",
                (m.msg_id, m.username, m.display_name, m.ciphertext, m.signature, m.signer, m.hmac_digest, m.timestamp),
            ).fetchone()
            stored = conn.execute(f"SELECT {MESSAGE_COLUMNS} FROM messages WHERE msg_id = ?", (m.msg_id,)).fetchone()
            self._upsert_user(conn, m.username, m.display_name)
            return {"is_new": inserted is not None, "message": dict(stored)}

        if kind == "signer":
            s: SignerIn = payload
            row = conn.execute("SELECT public_key_pem FROM signers WHERE signer_id = ?", (s.signer_id,)).fetchone()
            if row is None:
                conn.execute("INSERT INTO signers (signer_id, public_key_pem) VALUES (?, ?)", (s.signer_id, s.public_key_pem))
            elif row["public_key_pem"].strip() != s.public_key_pem.strip():
                # Replacing a key would let anyone re-sign history under another server's name.
                raise SignerConflict(s.signer_id)
            return {"status": "ok"}

        if kind == "users":
            for u in payload:
                self._upsert_user(conn, u.username, u.display_name)
            return {"status": "ok"}

        if kind == "reset":
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM users")
            conn.execute("UPDATE meta SET value = CAST(value AS INTEGER) + 1 WHERE key = 'epoch'")
            epoch = int(conn.execute("SELECT value FROM meta WHERE key = 'epoch'").fetchone()[0])
            return {"status": "ok", "epoch": epoch}

        raise ValueError(f"unknown write kind {kind}")

    @staticmethod
    def _upsert_user(conn, username, display_name):
        conn.execute(
            "INSERT INTO users (username, display_name) VALUES (?, ?) "
            f"ON CONFLICT(username) DO UPDATE SET display_name = excluded.display_name, last_seen = {NOW_SQL}",
            (username, display_name),
        )


# ============================================================
# APPLICATION
# ============================================================

def create_app(db_path: str, service_token: str, admin_token: str) -> FastAPI:
    store = Store(db_path)

    @asynccontextmanager
    async def lifespan(_app):
        await store.start()
        yield
        await store.stop()

    app = FastAPI(title="Chat Database Service", lifespan=lifespan)
    app.state.store = store

    def require_service_token(x_service_token: str = Header(default="")):
        if not hmac.compare_digest(x_service_token.encode(), service_token.encode()):
            raise HTTPException(status_code=401, detail="invalid or missing X-Service-Token")

    def require_admin_token(x_admin_token: str = Header(default="")):
        if not admin_token or not hmac.compare_digest(x_admin_token.encode(), admin_token.encode()):
            raise HTTPException(status_code=403, detail="invalid or missing X-Admin-Token")

    auth = [Depends(require_service_token)]

    @app.get("/health")
    def health():
        count = store.reader().execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        return {"status": "healthy", "service": "dbservice", "messages": count, "epoch": store.epoch()}

    # ---- messages ----

    @app.post("/messages", dependencies=auth)
    async def save_message(msg: MessageIn):
        return await store.write("message", msg)

    @app.get("/messages/since", dependencies=auth)
    def messages_since(last_id: int = Query(0, ge=0), limit: int = Query(1000, ge=1, le=5000)):
        conn = store.reader()
        rows = conn.execute(
            f"SELECT {MESSAGE_COLUMNS} FROM messages WHERE id > ? ORDER BY id LIMIT ?", (last_id, limit)
        ).fetchall()
        return {"epoch": store.epoch(), "messages": [dict(r) for r in rows]}

    # ---- signing keys (public keys only; private keys never leave the backends) ----

    @app.post("/signers", dependencies=auth)
    async def register_signer(signer: SignerIn):
        try:
            return await store.write("signer", signer)
        except SignerConflict:
            raise HTTPException(status_code=409, detail=f"signer '{signer.signer_id}' is registered with a different key")

    @app.get("/signers", dependencies=auth)
    def list_signers():
        rows = store.reader().execute("SELECT signer_id, public_key_pem FROM signers").fetchall()
        return {r["signer_id"]: r["public_key_pem"] for r in rows}

    # ---- presence ----

    @app.put("/presence/{server_id}", dependencies=auth)
    async def update_presence(server_id: str, body: PresenceIn):
        # Each backend reports the complete set of users connected to it (heartbeat),
        # so one tab closing does not log out the same user's other tabs, and a crashed
        # backend's users expire after PRESENCE_TTL_SEC.
        store.presence[server_id] = (time.monotonic(), {u.username: u.display_name for u in body.users})
        if body.users:
            await store.write("users", body.users)
        return {"status": "ok"}

    @app.get("/users/online", dependencies=auth)
    def online_users():
        now = time.monotonic()
        online = {}
        for seen, users in list(store.presence.values()):
            if now - seen <= PRESENCE_TTL_SEC:
                online.update(users)
        return [{"username": u, "display_name": d} for u, d in sorted(online.items())]

    @app.get("/users/count", dependencies=auth)
    def user_count():
        return {"count": store.reader().execute("SELECT COUNT(*) FROM users").fetchone()[0]}

    # ---- admin ----

    @app.post("/reset-state", dependencies=auth + [Depends(require_admin_token)])
    async def reset_state():
        result = await store.write("reset", None)
        store.presence.clear()
        return result

    return app


def main():
    parser = argparse.ArgumentParser(description="Chat Database Service")
    parser.add_argument("--host", default=os.environ.get("DB_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("DB_PORT", 8001)))
    parser.add_argument("--db", default=os.environ.get("SERVICE_DB_PATH", str(DEFAULT_DB_PATH)))
    args = parser.parse_args()

    app = create_app(args.db, load_secret("service_token"), load_secret("admin_token", required=False))
    print(f"[*] DB service on http://{args.host}:{args.port} (db: {args.db})", flush=True)
    uvicorn.run(app, host=args.host, port=args.port, access_log=False, log_level="warning")


if __name__ == "__main__":
    main()
