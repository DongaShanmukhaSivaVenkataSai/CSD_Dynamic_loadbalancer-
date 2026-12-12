"""Integration tests: real DB service, backends and load balancer processes on free ports."""

import asyncio
import json
import sqlite3
import time
import uuid

import aiohttp
import pytest
import requests

from cluster import Cluster, free_port
from common.secrets import load_secret


def new_cluster(tmp_path, **kwargs):
    return Cluster(tmp_path, lb_port=free_port(), db_port=free_port(),
                   backend_ports=[free_port() for _ in range(3)], health_interval=0.3, fail_threshold=2, **kwargs)


@pytest.fixture(scope="module")
def cluster(tmp_path_factory, secrets_dir):
    with new_cluster(tmp_path_factory.mktemp("cluster")) as c:
        yield c


def post(url, **body):
    return requests.post(url + "/message", json=body, timeout=10)


def feed_ids(url):
    return [m["id"] for m in requests.get(url + "/feed", timeout=5).json()]


def eventually(predicate, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.1)
    return predicate()


def uid(prefix="m"):
    return f"{prefix}-{uuid.uuid4().hex}"


# ---------------------------------------------------------------- messages & dedup

def test_post_then_duplicate_across_backends(cluster):
    msg_id = uid()
    first = post(cluster.lb_url, **{"client-name": "alice", "msg": "hello", "msg-id": msg_id})
    assert first.status_code == 201
    assert first.json()["is_duplicate"] is False

    # The same msg-id sent straight to every backend is recognised everywhere.
    for i in range(3):
        again = post(cluster.backend_url(i), **{"client-name": "alice", "msg": "changed text", "msg-id": msg_id})
        assert again.status_code == 200
        assert again.json()["is_duplicate"] is True
        assert again.json()["msg"] == "hello"  # the stored original is returned

    assert feed_ids(cluster.lb_url).count(msg_id) == 1


def test_read_your_write_and_sync_to_other_backends(cluster):
    msg_id = uid()
    assert post(cluster.backend_url(0), **{"client-name": "bob", "msg": "sync me", "msg-id": msg_id}).status_code == 201
    assert msg_id in feed_ids(cluster.backend_url(0))  # visible immediately where it was written
    for i in (1, 2):
        assert eventually(lambda: msg_id in feed_ids(cluster.backend_url(i)), timeout=2)


def test_feed_order_is_identical_on_every_backend(cluster):
    for i in range(9):
        post(cluster.backend_url(i % 3), **{"client-name": "order", "msg": f"#{i}"})
    assert eventually(lambda: len({tuple(feed_ids(cluster.backend_url(i))) for i in range(3)}) == 1, timeout=3)


def test_request_id_makes_lb_retries_idempotent(cluster):
    headers = {"X-Request-Id": uid("req")}
    body = {"client-name": "carol", "msg": "no msg-id from client"}
    r1 = requests.post(cluster.lb_url + "/message", json=body, headers=headers, timeout=5)
    r2 = requests.post(cluster.lb_url + "/message", json=body, headers=headers, timeout=5)
    assert (r1.status_code, r2.status_code) == (201, 200)
    assert r1.json()["id"] == r2.json()["id"] == headers["X-Request-Id"]


def test_form_encoded_body(cluster):
    r = requests.post(cluster.lb_url + "/message", data={"client-name": "dave", "msg": "form body"}, timeout=5)
    assert r.status_code == 201
    assert r.json()["client-name"] == "dave"


@pytest.mark.parametrize("body", [
    {"client-name": "erin", "msg": "x" * 501},
    {"client-name": "", "msg": "no name"},
    {"client-name": "erin"},
    {"client-name": "n" * 65, "msg": "long name"},
])
def test_validation_is_enforced_through_the_lb(cluster, body):
    r = requests.post(cluster.lb_url + "/message", json=body, timeout=5)
    assert r.status_code == 400
    assert r.json()["status"] == "error"


def test_lb_status_reports_real_metrics(cluster):
    post(cluster.lb_url, **{"client-name": "metrics", "msg": "x"})
    status = requests.get(cluster.lb_url + "/lb-status", timeout=5).json()
    assert status["threshold_connections"] == 15
    assert sum(b["total_requests"] for b in status["backends"]) >= 1
    assert all(b["alive"] for b in status["backends"])
    assert all("cpu_percent" in b["health"] for b in status["backends"])


# ---------------------------------------------------------------- websockets

async def _recv_until(ws, predicate, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        msg = await ws.receive(timeout=max(0.05, deadline - time.time()))
        if msg.type == aiohttp.WSMsgType.TEXT:
            data = json.loads(msg.data)
            if predicate(data):
                return data
    raise AssertionError("expected WebSocket message not received")


def test_websocket_chat_through_lb(cluster):
    async def scenario():
        msg_id = uid("ws")
        async with aiohttp.ClientSession() as s:
            async with s.ws_connect(cluster.lb_url + "/ws") as ws:
                await _recv_until(ws, lambda d: d["type"] == "chat_history")
                await ws.send_json({"type": "join", "username": "wsuser", "display_name": "WS User"})
                await ws.send_json({"type": "send_message", "msg": "over websocket", "msg-id": msg_id})
                # The broadcast and the ack may arrive in either order; other tests' messages may also arrive.
                seen = {}

                def collect(d):
                    if d["type"] == "ack" or (d["type"] == "new_message" and d["id"] == msg_id):
                        seen[d["type"]] = d
                    return {"ack", "new_message"} <= seen.keys()

                await _recv_until(ws, collect)
                assert seen["ack"] == {"type": "ack", "msg-id": msg_id, "is_duplicate": False}
                assert seen["new_message"]["is_verified"] is True

                await ws.send_json({"type": "send_message", "msg": "again", "msg-id": msg_id})
                dup = await _recv_until(ws, lambda d: d["type"] == "ack" or (d["type"] == "new_message" and d["id"] == msg_id))
                assert dup["type"] == "ack" and dup["is_duplicate"] is True  # no second broadcast
        return msg_id

    msg_id = asyncio.run(scenario())
    # The next request may reach another backend, which shows new rows within one sync interval.
    for i in range(3):
        assert eventually(lambda: feed_ids(cluster.backend_url(i)).count(msg_id) == 1, timeout=2)


def test_presence_is_shared_between_backends(cluster):
    async def scenario():
        async with aiohttp.ClientSession() as s:
            observer = await s.ws_connect(cluster.backend_url(0) + "/ws")
            await observer.send_json({"type": "join", "username": "observer"})
            user = await s.ws_connect(cluster.backend_url(2) + "/ws")
            await user.send_json({"type": "join", "username": "praveen"})
            await _recv_until(observer, lambda d: d["type"] == "user_list" and "praveen" in d["users"])
            await user.close()
            await _recv_until(observer, lambda d: d["type"] == "user_list" and "praveen" not in d["users"])
            await observer.close()

    asyncio.run(scenario())


# ---------------------------------------------------------------- security

def test_db_service_requires_service_token(cluster):
    assert requests.get(cluster.db_url + "/messages/since", timeout=5).status_code == 401
    assert requests.get(cluster.db_url + "/signers", headers={"X-Service-Token": "wrong"}, timeout=5).status_code == 401
    signers = requests.get(cluster.db_url + "/signers", headers={"X-Service-Token": load_secret("service_token")},
                           timeout=5).json()
    assert len(signers) == 3
    assert all("PUBLIC KEY" in pem and "PRIVATE" not in pem for pem in signers.values())


def test_plaintext_never_reaches_the_database(cluster):
    secret_text = f"plaintext-{uuid.uuid4().hex}"
    post(cluster.lb_url, **{"client-name": "alice", "msg": secret_text})
    raw = cluster.db_path.read_bytes() + (cluster.db_path.with_name(cluster.db_path.name + "-wal").read_bytes()
                                          if cluster.db_path.with_name(cluster.db_path.name + "-wal").exists() else b"")
    assert secret_text.encode() not in raw


def test_reset_requires_admin_token(tmp_path):
    with new_cluster(tmp_path) as c:
        post(c.lb_url, **{"client-name": "alice", "msg": "to be deleted"})
        assert requests.post(c.lb_url + "/lb/reset-state", timeout=5).status_code == 403
        assert requests.post(c.backend_url(0) + "/reset-state", timeout=5).status_code == 403
        r = requests.post(c.lb_url + "/lb/reset-state", headers={"X-Admin-Token": load_secret("admin_token")}, timeout=10)
        assert r.status_code == 200
        for i in range(3):
            assert eventually(lambda: feed_ids(c.backend_url(i)) == [], timeout=3)
        # the cluster keeps working after a reset
        assert post(c.lb_url, **{"client-name": "alice", "msg": "after reset"}).status_code == 201
        for i in range(3):
            assert eventually(lambda: len(feed_ids(c.backend_url(i))) == 1, timeout=3)


def test_tampered_row_is_detected(tmp_path):
    with new_cluster(tmp_path) as c:
        msg_id = uid()
        post(c.lb_url, **{"client-name": "alice", "msg": "original", "msg-id": msg_id})
        with sqlite3.connect(c.db_path) as conn:
            conn.execute("UPDATE messages SET username = 'mallory' WHERE msg_id = ?", (msg_id,))

        admin = {"X-Admin-Token": load_secret("admin_token")}
        assert requests.get(c.backend_url(0) + "/api/verify", timeout=5).status_code == 403
        report = requests.get(c.backend_url(0) + "/api/verify", headers=admin, timeout=10).json()
        assert report["tampered"] == [msg_id]

        c.kill_backend(1)  # a freshly started backend reads the modified row from the database
        c.start_backend(1)
        assert eventually(lambda: msg_id in feed_ids(c.backend_url(1)))
        entry = next(m for m in requests.get(c.backend_url(1) + "/feed").json() if m["id"] == msg_id)
        assert entry["msg"].startswith("[integrity check failed")


# ---------------------------------------------------------------- failover

def test_failover_and_recovery(tmp_path):
    with new_cluster(tmp_path) as c:
        c.kill_backend(1)
        # No request fails, even before the health checker notices: failed attempts are retried elsewhere.
        results = [post(c.lb_url, **{"client-name": "f", "msg": f"during outage {i}"}).status_code for i in range(20)]
        assert results == [201] * 20

        def alive(i):
            backends = requests.get(c.lb_url + "/lb-status", timeout=5).json()["backends"]
            return next(b["alive"] for b in backends if b["url"] == c.backend_url(i))

        assert eventually(lambda: not alive(1), timeout=3)
        c.start_backend(1)
        assert eventually(lambda: alive(1), timeout=3)
        # the restarted backend catches up on messages written while it was down
        assert eventually(lambda: len(feed_ids(c.backend_url(1))) == 20, timeout=3)


def test_lb_returns_503_when_no_backend_is_left(tmp_path):
    with new_cluster(tmp_path) as c:
        for i in range(3):
            c.kill_backend(i)
        r = post(c.lb_url, **{"client-name": "x", "msg": "nobody home"})
        assert r.status_code == 503
