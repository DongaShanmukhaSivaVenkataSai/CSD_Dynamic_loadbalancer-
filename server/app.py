#!/usr/bin/env python3
"""
Group chat backend (aiohttp).

Routes
  GET  /             chat web page
  GET  /ws           WebSocket chat: join, send_message, get_feed
  POST /message      send a message: {"client-name", "msg", optional "msg-id"}
  GET  /feed         all messages: [{"id", "client-name", "msg", "timestamp"}]
  GET  /health       status and load metrics (polled by the load balancer)
  POST /reset-state  delete all messages               (header X-Admin-Token)
  GET  /api/verify   re-check every stored row         (header X-Admin-Token)

Each message is encrypted, signed and HMAC-protected, then stored in the shared
DB service, which deduplicates by msg-id. Every backend keeps an in-memory copy
of the feed that it keeps in sync by polling the DB service for new rows. A
POST /message returns only after the row is stored and visible in this backend's
/feed; other backends see it within one sync interval (~200 ms).

    python3 server/app.py --port 6250 --db-service-url http://127.0.0.1:8001
"""

import argparse
import asyncio
import hmac
import json
import logging
import os
import resource
import socket
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psutil
from aiohttp import web

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR.parent))
sys.path.insert(0, str(BASE_DIR))

from common.secrets import MissingSecret, load_secret, secrets_dir  # noqa: E402
from crypto_utils import TAMPERED, VERIFIED, MessageCrypto, load_or_create_signing_key  # noqa: E402
from db_client import DBClient, DBServiceError  # noqa: E402

MAX_MESSAGE_LENGTH = 500
MAX_NAME_LENGTH = 64
MAX_MSG_ID_LENGTH = 128
SYNC_INTERVAL_SEC = 0.2
PRESENCE_INTERVAL_SEC = 5.0
USERS_REFRESH_SEC = 1.0
HISTORY_ON_CONNECT = 500  # most recent messages sent to a new WebSocket client

log = logging.getLogger("backend")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ValidationError(Exception):
    pass


def feed_view(entry: dict) -> dict:
    return {"id": entry["msg_id"], "client-name": entry["username"], "msg": entry["msg"], "timestamp": entry["timestamp"]}


def ws_view(entry: dict) -> dict:
    return {
        "id": entry["msg_id"],
        "msg_id": entry["msg_id"],
        "username": entry["username"],
        "client-name": entry["username"],
        "display_name": entry["display_name"],
        "message": entry["msg"],
        "msg": entry["msg"],
        "timestamp": entry["timestamp"],
        "is_verified": entry["is_verified"],
        "is_tampered": entry["is_tampered"],
    }


def make_entry(row: dict, text, status: str) -> dict:
    if status == TAMPERED:
        display = "[integrity check failed: this message was modified in the database]"
    elif status != VERIFIED:
        display = f"[unverified signature] {text}"
    else:
        display = text
    return {
        "msg_id": row["msg_id"],
        "db_id": row["id"],
        "username": row["username"],
        "display_name": row["display_name"],
        "msg": display,
        "timestamp": row["timestamp"],
        "status": status,
        "is_verified": status == VERIFIED,
        "is_tampered": status == TAMPERED,
    }


class ChatBackend:
    def __init__(self, server_id: str, db: DBClient, crypto: MessageCrypto, admin_token):
        self.server_id = server_id
        self.db = db
        self.crypto = crypto
        self.admin_token = admin_token

        self.feed = []       # entries in DB id order
        self.by_msg_id = {}  # msg_id -> entry
        self.last_db_id = 0
        self.epoch = None    # changes when the DB is reset
        self.db_ok = False

        self.sockets = {}    # WebSocketResponse -> {"username", "display_name"} (None until joined)
        self.online = []     # last online-user list sent to clients
        self.inflight = 0

        self._sync_lock = asyncio.Lock()
        self._sync_wakeup = asyncio.Event()
        self._tasks = []
        self._process = psutil.Process()
        self._process.cpu_percent(None)

        # Our own messages can always be verified, even before the DB service is reachable.
        crypto.set_public_keys({server_id: crypto.public_key_pem})

    # ============================================================
    # FEED SYNCHRONISATION
    # ============================================================

    def _clear(self):
        self.feed = []
        self.by_msg_id = {}
        self.last_db_id = 0

    def _set_db_ok(self, ok: bool, error=None):
        if ok and not self.db_ok:
            log.info("DB service reachable")
        elif not ok and self.db_ok:
            log.warning("DB service unreachable: %s", error)
        self.db_ok = ok

    async def sync(self):
        """Pulls every row newer than last_db_id from the DB service into the local feed."""
        async with self._sync_lock:
            try:
                while True:
                    epoch, rows = await self.db.messages_since(self.last_db_id)
                    if self.epoch is not None and epoch != self.epoch:
                        log.info("database was reset (epoch %s -> %s), reloading feed", self.epoch, epoch)
                        self._clear()
                        self.epoch = epoch
                        await self.broadcast({"type": "chat_history", "messages": []})
                        continue
                    self.epoch = epoch
                    if rows:
                        await self._ingest(rows)
                    if len(rows) < 1000:
                        break
                self._set_db_ok(True)
            except DBServiceError as exc:
                self._set_db_ok(False, exc)

    async def sync_until(self, db_id: int):
        if self.last_db_id < db_id:
            await self.sync()

    async def _ingest(self, rows: list):
        if any(not self.crypto.knows_signer(r["signer"]) for r in rows):
            try:
                self.crypto.set_public_keys(await self.db.signers())
            except DBServiceError:
                pass  # unknown signers are shown as unverified; retried on the next batch

        # RSA verification is CPU work: keep it off the event loop.
        loop = asyncio.get_running_loop()
        checked = await loop.run_in_executor(None, lambda: [self.crypto.check(r) for r in rows])

        for row, (text, status) in zip(rows, checked):
            self.last_db_id = max(self.last_db_id, row["id"])
            if row["msg_id"] in self.by_msg_id:
                continue
            entry = make_entry(row, text, status)
            self.feed.append(entry)
            self.by_msg_id[entry["msg_id"]] = entry
            await self.broadcast({"type": "new_message", **ws_view(entry)})

    async def sync_loop(self):
        while True:
            try:
                await asyncio.wait_for(self._sync_wakeup.wait(), SYNC_INTERVAL_SEC)
            except asyncio.TimeoutError:
                pass
            self._sync_wakeup.clear()
            await self.sync()

    # ============================================================
    # MESSAGES
    # ============================================================

    async def submit(self, username, display_name, text, msg_id):
        """Validates, protects and stores a message. Returns (is_new, entry)."""
        username = str(username or "").strip()
        display_name = str(display_name or username).strip()
        text = str(text or "").strip()
        msg_id = str(msg_id).strip() if msg_id else str(uuid.uuid4())

        if not username or not text:
            raise ValidationError("Both 'client-name' and 'msg' are required.")
        if len(username) > MAX_NAME_LENGTH or len(display_name) > MAX_NAME_LENGTH:
            raise ValidationError(f"Names are limited to {MAX_NAME_LENGTH} characters.")
        if len(text) > MAX_MESSAGE_LENGTH:
            raise ValidationError(f"Message exceeds maximum length of {MAX_MESSAGE_LENGTH} characters.")
        if len(msg_id) > MAX_MSG_ID_LENGTH:
            raise ValidationError(f"msg-id is limited to {MAX_MSG_ID_LENGTH} characters.")

        existing = self.by_msg_id.get(msg_id)
        if existing:
            return False, existing

        loop = asyncio.get_running_loop()
        record = await loop.run_in_executor(None, self.crypto.protect, msg_id, username, display_name, utc_now(), text)
        is_new, row = await self.db.save_message(record)  # dedup happens here, across all backends

        await self.sync_until(row["id"])
        entry = self.by_msg_id.get(msg_id)
        if entry is None:  # stored, but the follow-up sync failed
            entry = make_entry(row, *self.crypto.check(row))
        return is_new, entry

    # ============================================================
    # WEBSOCKETS & PRESENCE
    # ============================================================

    async def broadcast(self, payload: dict):
        if not self.sockets:
            return
        data = json.dumps(payload)
        for ws in list(self.sockets):
            try:
                await ws.send_str(data)
            except (ConnectionResetError, RuntimeError):
                self.sockets.pop(ws, None)

    def local_users(self) -> list:
        users = {u["username"]: u["display_name"] for u in self.sockets.values() if u}
        return [{"username": name, "display_name": display} for name, display in sorted(users.items())]

    async def push_presence(self):
        try:
            await self.db.update_presence(self.server_id, self.local_users())
        except DBServiceError as exc:
            log.warning("presence update failed: %s", exc)

    async def refresh_online(self, force: bool = False):
        try:
            users = await self.db.online_users()
        except DBServiceError:
            return
        names = [u["username"] for u in users]
        if force or names != self.online:
            self.online = names
            await self.broadcast({"type": "user_list", "users": names})

    async def presence_loop(self):
        while True:
            await self.push_presence()  # heartbeat: the DB service expires users of silent backends
            await asyncio.sleep(PRESENCE_INTERVAL_SEC)

    async def users_loop(self):
        while True:
            await asyncio.sleep(USERS_REFRESH_SEC)
            if self.sockets:
                await self.refresh_online()

    # ============================================================
    # LIFECYCLE
    # ============================================================

    async def register_signer_loop(self):
        while True:
            try:
                await self.db.register_signer(self.server_id, self.crypto.public_key_pem)
                log.info("registered signing key as '%s'", self.server_id)
                return
            except DBServiceError as exc:
                if exc.status == 409:
                    log.error("server id '%s' is already registered with a different signing key; "
                              "other backends will mark this server's messages as unverified. "
                              "Restore the original key or start with a new --server-id.", self.server_id)
                    return
                await asyncio.sleep(1.0)

    async def start(self, _app=None):
        await self.db.start()
        for coro in (self.register_signer_loop(), self.sync_loop(), self.presence_loop(), self.users_loop()):
            self._tasks.append(asyncio.create_task(coro))

    async def stop(self, _app=None):
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self.sockets.clear()
        await self.push_presence()  # tell the DB service our users are gone
        await self.db.close()

    def health(self) -> dict:
        return {
            "status": "healthy" if self.db_ok else "degraded",
            "server_id": self.server_id,
            "db_service": "ok" if self.db_ok else "unreachable",
            "active_websockets": len(self.sockets),
            "inflight_requests": self.inflight,
            "messages": len(self.feed),
            "cpu_percent": self._process.cpu_percent(None),
            "memory_mb": round(self._process.memory_info().rss / 2**20, 1),
        }

    def is_admin(self, request) -> bool:
        token = request.headers.get("X-Admin-Token", "")
        return bool(self.admin_token) and hmac.compare_digest(token.encode(), self.admin_token.encode())


# ============================================================
# HTTP HANDLERS
# ============================================================

def _first(fields: dict, *keys):
    for key in keys:
        value = fields.get(key)
        if value not in (None, "") and isinstance(value, (str, int, float)):
            return str(value)
    return None


async def read_message_fields(request) -> dict:
    """Accepts JSON, form-encoded or multipart bodies, plus query parameters."""
    fields = {}
    if request.can_read_body:
        if request.content_type in ("application/x-www-form-urlencoded", "multipart/form-data"):
            fields = dict(await request.post())
        else:
            try:
                data = json.loads(await request.text())
                if isinstance(data, dict):
                    fields = data
            except (ValueError, UnicodeDecodeError):
                pass
    for key, value in request.query.items():
        fields.setdefault(key, value)
    return fields


def create_app(backend: ChatBackend) -> web.Application:
    @web.middleware
    async def count_inflight(request, handler):
        if request.path == "/ws":
            return await handler(request)
        backend.inflight += 1
        try:
            return await handler(request)
        finally:
            backend.inflight -= 1

    async def handle_home(_request):
        return web.FileResponse(BASE_DIR / "templates" / "index.html")

    async def handle_health(_request):
        data = backend.health()
        return web.json_response(data, status=200 if backend.db_ok else 503)

    async def handle_feed(_request):
        return web.json_response([feed_view(e) for e in backend.feed])

    async def handle_message(request):
        fields = await read_message_fields(request)
        name = _first(fields, "client-name", "client_name", "username")
        # The load balancer adds X-Request-Id, so a retry on another backend reuses the same msg-id.
        msg_id = _first(fields, "msg-id", "msg_id", "id") or request.headers.get("X-Request-Id")
        try:
            is_new, entry = await backend.submit(name, _first(fields, "display_name"), _first(fields, "msg", "message", "text"), msg_id)
        except ValidationError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=400)
        except DBServiceError as exc:
            log.warning("could not store message: %s", exc)
            return web.json_response(
                {"status": "error", "error": "message storage is unavailable; retry with the same msg-id"}, status=503
            )
        return web.json_response({"status": "ok", **feed_view(entry), "is_duplicate": not is_new},
                                 status=201 if is_new else 200)

    async def handle_reset(request):
        if not backend.is_admin(request):
            return web.json_response({"status": "error", "error": "invalid or missing X-Admin-Token"}, status=403)
        try:
            result = await backend.db.reset(backend.admin_token)
        except DBServiceError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=503)
        async with backend._sync_lock:
            backend._clear()
            backend.epoch = result.get("epoch")
        await backend.broadcast({"type": "chat_history", "messages": []})
        return web.json_response({"status": "ok", "server_id": backend.server_id, "epoch": backend.epoch})

    async def handle_verify(request):
        """Re-reads every row from the DB service and checks HMAC and signature."""
        if not backend.is_admin(request):
            return web.json_response({"status": "error", "error": "invalid or missing X-Admin-Token"}, status=403)
        rows, last_id = [], 0
        try:
            while True:
                _, batch = await backend.db.messages_since(last_id)
                rows.extend(batch)
                if len(batch) < 1000:
                    break
                last_id = batch[-1]["id"]
            backend.crypto.set_public_keys(await backend.db.signers())
        except DBServiceError as exc:
            return web.json_response({"status": "error", "error": str(exc)}, status=503)
        loop = asyncio.get_running_loop()
        results = await loop.run_in_executor(None, lambda: [backend.crypto.check(r) for r in rows])
        report = {"total": len(rows), "verified": 0, "tampered": [], "bad_signature": [], "unknown_signer": []}
        for row, (_, status) in zip(rows, results):
            if status == VERIFIED:
                report["verified"] += 1
            else:
                report[status].append(row["msg_id"])
        return web.json_response(report)

    async def handle_websocket(request):
        ws = web.WebSocketResponse(heartbeat=30.0)
        await ws.prepare(request)
        backend.sockets[ws] = None

        await ws.send_json({"type": "chat_history", "messages": [ws_view(e) for e in backend.feed[-HISTORY_ON_CONNECT:]]})
        await ws.send_json({"type": "user_list", "users": backend.online})

        try:
            async for msg in ws:
                if msg.type != web.WSMsgType.TEXT:
                    continue
                try:
                    payload = json.loads(msg.data)
                except ValueError:
                    continue
                if not isinstance(payload, dict):
                    continue
                kind = payload.get("type", "")

                if kind == "join":
                    username = str(payload.get("username") or payload.get("client-name") or "").strip()
                    display_name = str(payload.get("display_name") or username).strip()
                    if not username or len(username) > MAX_NAME_LENGTH or len(display_name) > MAX_NAME_LENGTH:
                        await ws.send_json({"type": "error_message",
                                            "message": f"Names must be 1-{MAX_NAME_LENGTH} characters."})
                        continue
                    backend.sockets[ws] = {"username": username, "display_name": display_name}
                    await backend.push_presence()
                    await backend.refresh_online(force=True)
                    await backend.broadcast({"type": "system_message", "message": f"{display_name} joined the chat",
                                             "timestamp": utc_now()})

                elif kind in ("send_message", "message"):
                    user = backend.sockets.get(ws) or {}
                    msg_id = payload.get("msg-id") or payload.get("msg_id") or payload.get("id")
                    try:
                        is_new, _entry = await backend.submit(
                            payload.get("client-name") or payload.get("username") or user.get("username"),
                            payload.get("display_name") or user.get("display_name"),
                            payload.get("msg") or payload.get("message"),
                            msg_id,
                        )
                    except ValidationError as exc:
                        await ws.send_json({"type": "error_message", "message": str(exc), "msg-id": msg_id})
                        continue
                    except DBServiceError as exc:
                        log.warning("could not store message: %s", exc)
                        await ws.send_json({"type": "error_message", "msg-id": msg_id,
                                            "message": "Message could not be stored, please retry."})
                        continue
                    # The message itself reaches every client (including this one) via broadcast.
                    await ws.send_json({"type": "ack", "msg-id": _entry["msg_id"], "is_duplicate": not is_new})

                elif kind == "get_feed":
                    await ws.send_json({"type": "feed", "messages": [ws_view(e) for e in backend.feed]})
        finally:
            user = backend.sockets.pop(ws, None)
            if user:
                await backend.push_presence()
                await backend.refresh_online(force=True)
                await backend.broadcast({"type": "system_message", "message": f"{user['display_name']} left the chat",
                                         "timestamp": utc_now()})
        return ws

    app = web.Application(middlewares=[count_inflight], client_max_size=64 * 1024)
    app.router.add_get("/", handle_home)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/feed", handle_feed)
    app.router.add_post("/message", handle_message)
    app.router.add_get("/ws", handle_websocket)
    app.router.add_post("/reset-state", handle_reset)
    app.router.add_get("/api/verify", handle_verify)
    app.router.add_static("/static/", BASE_DIR / "static")
    app.on_startup.append(backend.start)
    app.on_cleanup.append(backend.stop)
    return app


def raise_fd_limit():
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < hard:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))


def main():
    parser = argparse.ArgumentParser(description="Group chat backend")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", 6250)))
    parser.add_argument("--server-id", default=None, help="unique name of this backend (default: <hostname>-<port>)")
    parser.add_argument("--db-service-url", default=os.environ.get("DB_SERVICE_URL", "http://127.0.0.1:8001"))
    parser.add_argument("--signing-key", default=None, help="RSA key file (default: secrets/signing/<server-id>.pem)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    server_id = args.server_id or f"{socket.gethostname()}-{args.port}"
    try:
        crypto = MessageCrypto(
            load_secret("fernet.key"),
            load_secret("hmac.key"),
            server_id,
            load_or_create_signing_key(args.signing_key or secrets_dir() / "signing" / f"{server_id}.pem"),
        )
        db = DBClient(args.db_service_url, load_secret("service_token"))
        backend = ChatBackend(server_id, db, crypto, load_secret("admin_token", required=False))
    except MissingSecret as exc:
        sys.exit(f"error: {exc}")

    raise_fd_limit()
    log.info("backend '%s' on http://%s:%d, DB service %s", server_id, args.host, args.port, args.db_service_url)
    web.run_app(create_app(backend), host=args.host, port=args.port, backlog=2048, access_log=None, print=None)


if __name__ == "__main__":
    main()
