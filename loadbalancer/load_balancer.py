#!/usr/bin/env python3
"""
Dynamic load balancer (reverse proxy) for the group chat backends.

Every client request (HTTP and WebSocket) is forwarded to one backend, chosen
per request:

  1. Only backends marked alive are considered.
  2. A backend is "under threshold" while its active connections (in-flight
     HTTP requests + open WebSockets routed through this balancer) are below
     --threshold and its EWMA response latency is below --latency-threshold-ms.
  3. If any backend is under threshold, the least loaded of those is used.
     If every backend is over threshold, traffic switches to the least loaded
     backend overall (counted as "overflow" in /lb-status).

  load score = in-flight HTTP requests + 0.2 x open WebSockets + EWMA latency (ms) / 50
  (an open, mostly idle WebSocket weighs a fifth of an in-flight request, and
  50 ms of average latency weighs as much as one in-flight request). Backends
  within 0.5 of the best score count as tied and one is picked at random, so
  light traffic is spread instead of all going to the marginally fastest one.
  The EWMA is fed by proxied requests and by health-check round trips.

Health and failover
  * Active checks: GET <backend>/health every --health-interval seconds.
  * Passive checks: connection errors, timeouts and 502/503/504 responses.
  * --fail-threshold consecutive failures mark a backend DOWN; one successful
    health check brings it back.
  * A failed attempt is retried on another backend before anything is sent to
    the client. The balancer adds an X-Request-Id header that backends use as
    the msg-id when the client sent none, so a retried POST /message is stored
    once.
  * A WebSocket stays on its backend. If that backend dies the socket closes
    and the client reconnects (the web client does so after 2 s) to a healthy one.

Own endpoints: GET /lb-status (metrics), GET /lb-health, POST /lb/reset-state
(forwards /reset-state to every backend; needs X-Admin-Token).

    python3 loadbalancer/load_balancer.py --port 8000 \\
        --backends http://127.0.0.1:6250,http://127.0.0.1:6251,http://127.0.0.1:6252
"""

import argparse
import asyncio
import hmac
import logging
import random
import resource
import sys
import time
import uuid
from pathlib import Path

import aiohttp
import psutil
from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.secrets import load_secret  # noqa: E402

LATENCY_PER_CONNECTION_MS = 50.0
LOAD_TIE_TOLERANCE = 0.5
WEBSOCKET_WEIGHT = 0.2  # an open, mostly idle WebSocket costs far less than an in-flight request
RETRYABLE_STATUS = {502, 503, 504}
MAX_BODY_BYTES = 1024 * 1024
# Headers that describe one hop of the connection and must not be forwarded (RFC 9110 section 7.6.1).
HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "proxy-connection",
    "te", "trailer", "transfer-encoding", "upgrade", "host", "content-length",
}

log = logging.getLogger("loadbalancer")


class Backend:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self.alive = True
        self.consecutive_failures = 0
        self.active = 0            # in-flight HTTP requests + open WebSockets
        self.open_websockets = 0
        self.total_requests = 0
        self.total_errors = 0
        self.ewma_latency_ms = 0.0
        self.last_health = {}

    def load_score(self) -> float:
        inflight_http = self.active - self.open_websockets
        return (inflight_http + WEBSOCKET_WEIGHT * self.open_websockets
                + self.ewma_latency_ms / LATENCY_PER_CONNECTION_MS)

    def record_latency(self, ms: float, alpha: float):
        # Exponentially weighted moving average: recent requests count most.
        if self.ewma_latency_ms == 0.0:
            self.ewma_latency_ms = ms
        else:
            self.ewma_latency_ms = alpha * ms + (1 - alpha) * self.ewma_latency_ms

    def status(self) -> dict:
        return {
            "url": self.url,
            "alive": self.alive,
            "active_connections": self.active,
            "open_websockets": self.open_websockets,
            "total_requests": self.total_requests,
            "total_errors": self.total_errors,
            "consecutive_failures": self.consecutive_failures,
            "ewma_latency_ms": round(self.ewma_latency_ms, 2),
            "load_score": round(self.load_score(), 2),
            "health": self.last_health,
        }


class LoadBalancer:
    def __init__(self, backend_urls, threshold=15, latency_threshold_ms=250.0, health_interval=2.0,
                 fail_threshold=3, ewma_alpha=0.3, admin_token=None):
        if not backend_urls:
            raise ValueError("at least one backend is required")
        self.backends = [Backend(u) for u in backend_urls]
        self.threshold = threshold
        self.latency_threshold_ms = latency_threshold_ms
        self.health_interval = health_interval
        self.fail_threshold = fail_threshold
        self.ewma_alpha = ewma_alpha
        self.admin_token = admin_token

        self.total_requests = 0
        self.total_errors = 0
        self.overflow_routed = 0   # requests sent while every backend was over threshold
        self.started = time.time()
        self.session: aiohttp.ClientSession = None
        self._health_task = None
        self._process = psutil.Process()
        self._process.cpu_percent(None)

    # ============================================================
    # BACKEND SELECTION
    # ============================================================

    def under_threshold(self, b: Backend) -> bool:
        return b.active < self.threshold and b.ewma_latency_ms < self.latency_threshold_ms

    def select(self, exclude=()):
        alive = [b for b in self.backends if b.alive and b not in exclude]
        if not alive:
            return None
        pool = [b for b in alive if self.under_threshold(b)]
        if not pool:
            pool = alive
            self.overflow_routed += 1
        # Scores this close count as a tie; picking randomly among them spreads light
        # traffic instead of always sending it to the one backend that is a few ms faster.
        best = min(b.load_score() for b in pool)
        return random.choice([b for b in pool if b.load_score() <= best + LOAD_TIE_TOLERANCE])

    # ============================================================
    # HEALTH
    # ============================================================

    def record_failure(self, b: Backend, reason: str):
        b.total_errors += 1
        self.total_errors += 1
        b.consecutive_failures += 1
        if b.alive and b.consecutive_failures >= self.fail_threshold:
            b.alive = False
            log.warning("backend %s marked DOWN after %d failures (%s)", b.url, b.consecutive_failures, reason)

    def record_success(self, b: Backend):
        b.consecutive_failures = 0
        if not b.alive:
            b.alive = True
            log.info("backend %s recovered, back in rotation", b.url)

    async def check_backend(self, b: Backend):
        started = time.monotonic()
        try:
            async with self.session.get(b.url + "/health", timeout=aiohttp.ClientTimeout(total=1.5)) as resp:
                b.last_health = await resp.json(content_type=None)
                if resp.status == 200:
                    # Health round trips keep the latency estimate fresh for backends that get no traffic.
                    b.record_latency((time.monotonic() - started) * 1000, self.ewma_alpha)
                    self.record_success(b)
                    return
                reason = f"health returned HTTP {resp.status}"
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            b.last_health = {}
            reason = f"health check failed: {exc.__class__.__name__}"
        b.consecutive_failures += 1
        if b.alive and b.consecutive_failures >= self.fail_threshold:
            b.alive = False
            log.warning("backend %s marked DOWN (%s)", b.url, reason)

    async def health_loop(self):
        while True:
            await asyncio.gather(*(self.check_backend(b) for b in self.backends))
            await asyncio.sleep(self.health_interval)

    # ============================================================
    # PROXYING
    # ============================================================

    @staticmethod
    def forward_headers(request) -> dict:
        headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_BY_HOP}
        peer = request.remote or ""
        prior = request.headers.get("X-Forwarded-For")
        headers["X-Forwarded-For"] = f"{prior}, {peer}" if prior else peer
        headers["X-Forwarded-Host"] = request.host
        headers["X-Forwarded-Proto"] = request.scheme
        headers.setdefault("X-Request-Id", uuid.uuid4().hex)
        return headers

    async def proxy_http(self, request):
        body = await request.read()
        headers = self.forward_headers(request)
        tried = set()
        self.total_requests += 1

        while True:
            backend = self.select(exclude=tried)
            if backend is None:
                return web.json_response({"status": "error", "error": "no healthy backend available"}, status=503)
            tried.add(backend)
            backend.active += 1
            backend.total_requests += 1
            started = time.monotonic()
            out = None
            try:
                async with self.session.request(request.method, backend.url + request.path_qs, headers=headers,
                                                data=body or None, allow_redirects=False) as resp:
                    backend.record_latency((time.monotonic() - started) * 1000, self.ewma_alpha)
                    if resp.status in RETRYABLE_STATUS:
                        self.record_failure(backend, f"HTTP {resp.status}")
                        if self.select(exclude=tried) is not None:
                            continue  # nothing sent to the client yet, try another backend
                    else:
                        self.record_success(backend)

                    out = web.StreamResponse(status=resp.status, reason=resp.reason)
                    for key, value in resp.headers.items():
                        if key.lower() not in HOP_BY_HOP:
                            out.headers.add(key, value)
                    out.headers["X-Backend"] = backend.url
                    await out.prepare(request)
                    async for chunk in resp.content.iter_chunked(64 * 1024):
                        await out.write(chunk)
                    await out.write_eof()
                    return out
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if out is not None and out.prepared:
                    raise  # response already started (or the client went away): cannot switch backends now
                self.record_failure(backend, exc.__class__.__name__)
                log.warning("request to %s failed (%s), trying another backend", backend.url, exc.__class__.__name__)
                continue
            finally:
                backend.active -= 1

    async def proxy_websocket(self, request):
        tried = set()
        self.total_requests += 1
        while True:
            backend = self.select(exclude=tried)
            if backend is None:
                return web.json_response({"status": "error", "error": "no healthy backend available"}, status=503)
            tried.add(backend)
            backend.total_requests += 1
            try:
                upstream = await self.session.ws_connect(
                    backend.url + request.path_qs, heartbeat=30.0, timeout=aiohttp.ClientWSTimeout(ws_close=5.0),
                    headers={k: v for k, v in self.forward_headers(request).items()
                             if k.lower().startswith("x-") or k.lower() in ("cookie", "user-agent", "origin")},
                )
                self.record_success(backend)
                break
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                self.record_failure(backend, exc.__class__.__name__)
                continue

        client = web.WebSocketResponse(heartbeat=30.0)
        try:
            await client.prepare(request)
        except Exception:
            await upstream.close()
            raise
        backend.active += 1
        backend.open_websockets += 1

        async def pump(source, target):
            async for msg in source:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await target.send_str(msg.data)
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    await target.send_bytes(msg.data)
                else:
                    break

        tasks = [asyncio.create_task(pump(client, upstream)), asyncio.create_task(pump(upstream, client))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await upstream.close()
            await client.close()
            backend.active -= 1
            backend.open_websockets -= 1
        return client

    async def handle(self, request):
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return await self.proxy_websocket(request)
        return await self.proxy_http(request)

    # ============================================================
    # OWN ENDPOINTS
    # ============================================================

    def status(self) -> dict:
        return {
            "load_balancer": "Python dynamic load balancer",
            "algorithm": "least load score among backends under threshold; overflow to least loaded",
            "threshold_connections": self.threshold,
            "latency_threshold_ms": self.latency_threshold_ms,
            "uptime_sec": round(time.time() - self.started, 1),
            "total_requests": self.total_requests,
            "total_errors": self.total_errors,
            "overflow_routed": self.overflow_routed,
            "process": {
                "cpu_percent": self._process.cpu_percent(None),
                "memory_mb": round(self._process.memory_info().rss / 2**20, 1),
            },
            "backends": [b.status() for b in self.backends],
        }

    async def handle_status(self, _request):
        return web.json_response(self.status())

    async def handle_own_health(self, _request):
        alive = sum(b.alive for b in self.backends)
        return web.json_response({"status": "healthy" if alive else "no_backends", "alive_backends": alive},
                                 status=200 if alive else 503)

    async def handle_reset(self, request):
        token = request.headers.get("X-Admin-Token", "")
        if not self.admin_token or not hmac.compare_digest(token.encode(), self.admin_token.encode()):
            return web.json_response({"status": "error", "error": "invalid or missing X-Admin-Token"}, status=403)

        async def reset_one(b):
            try:
                async with self.session.post(b.url + "/reset-state", headers={"X-Admin-Token": token}) as resp:
                    return {"url": b.url, "status": resp.status}
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                return {"url": b.url, "error": exc.__class__.__name__}

        results = await asyncio.gather(*(reset_one(b) for b in self.backends))
        ok = any(r.get("status") == 200 for r in results)
        return web.json_response({"status": "ok" if ok else "error", "backends": results}, status=200 if ok else 502)

    # ============================================================
    # LIFECYCLE
    # ============================================================

    async def start(self, _app=None):
        self.session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=1000, limit_per_host=500),
            timeout=aiohttp.ClientTimeout(total=None, connect=2.0, sock_read=15.0),
            auto_decompress=False,  # pass bodies through byte-for-byte
        )
        await asyncio.gather(*(self.check_backend(b) for b in self.backends))  # know who is up before serving
        self._health_task = asyncio.create_task(self.health_loop())
        log.info("backends: %s", ", ".join(f"{b.url} ({'UP' if b.alive else 'DOWN'})" for b in self.backends))

    async def stop(self, _app=None):
        if self._health_task:
            self._health_task.cancel()
            await asyncio.gather(self._health_task, return_exceptions=True)
        await self.session.close()

    def create_app(self) -> web.Application:
        app = web.Application(client_max_size=MAX_BODY_BYTES)
        app.router.add_get("/lb-status", self.handle_status)
        app.router.add_get("/lb-health", self.handle_own_health)
        app.router.add_post("/lb/reset-state", self.handle_reset)
        app.router.add_route("*", "/{tail:.*}", self.handle)
        app.on_startup.append(self.start)
        app.on_cleanup.append(self.stop)
        return app


def main():
    parser = argparse.ArgumentParser(description="Dynamic load balancer for the group chat backends")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--backends", required=True, help="comma-separated backend URLs")
    parser.add_argument("--threshold", type=int, default=15, help="active connections per backend before overflow")
    parser.add_argument("--latency-threshold-ms", type=float, default=250.0)
    parser.add_argument("--health-interval", type=float, default=2.0, help="seconds between health checks")
    parser.add_argument("--fail-threshold", type=int, default=3, help="consecutive failures before marking DOWN")
    parser.add_argument("--ewma-alpha", type=float, default=0.3, help="weight of the newest latency sample (0-1)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < hard:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))

    lb = LoadBalancer(
        [u.strip() for u in args.backends.split(",") if u.strip()],
        threshold=args.threshold,
        latency_threshold_ms=args.latency_threshold_ms,
        health_interval=args.health_interval,
        fail_threshold=args.fail_threshold,
        ewma_alpha=args.ewma_alpha,
        admin_token=load_secret("admin_token", required=False),
    )
    log.info("load balancer on http://%s:%d, threshold=%d connections / %.0f ms",
             args.host, args.port, args.threshold, args.latency_threshold_ms)
    web.run_app(lb.create_app(), host=args.host, port=args.port, backlog=4096, access_log=None, print=None)


if __name__ == "__main__":
    main()
