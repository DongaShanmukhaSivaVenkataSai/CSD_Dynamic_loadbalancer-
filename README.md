# Dynamic Load Balancer & Distributed Group Chat

A group chat that runs on several backend servers behind a dynamic load
balancer, with a shared database service, encrypted and signed messages, and
cross-server deduplication. Written in Python 3 (aiohttp, FastAPI, SQLite).

```text
      browsers / load generator / API clients
                      │  HTTP + WebSocket
                      ▼
      ┌───────────────────────────────────────┐
      │ Load balancer   loadbalancer/         │  reverse proxy, picks a backend per request,
      │ :8000                                 │  health checks, failover, /lb-status
      └───────┬──────────────┬──────────────┬─┘
              ▼              ▼              ▼
      ┌────────────┐  ┌────────────┐  ┌────────────┐
      │ Backend 1  │  │ Backend 2  │  │ Backend 3  │  server/ (same code, different --port)
      │ :6250      │  │ :6251      │  │ :6252      │  encrypt + sign, WebSockets, /feed
      └─────┬──────┘  └─────┬──────┘  └─────┬──────┘
            └───────────────┼───────────────┘
                            ▼  HTTP + service token
              ┌───────────────────────────┐
              │ DB service   dbservice/   │  SQLite (WAL), dedup by msg-id,
              │ :8001                     │  public signing keys, presence
              └───────────────────────────┘
```

## Quick start (one machine)

```bash
pip install -r requirements.txt
python3 scripts/generate_secrets.py        # creates secrets/ (never commit it)
python3 scripts/cluster.py up              # DB service + 3 backends + load balancer
```

Open http://127.0.0.1:8000, enter a name and chat. Open a second browser tab to
see messages and the online-user list update in real time, even when the tabs
are served by different backends. Stop everything with Ctrl+C. Logs and the database are in `run/`.

## How the load balancer decides

For every request, `loadbalancer/load_balancer.py`:

1. Considers only backends currently marked **alive**.
2. Treats a backend as **under threshold** while its active connections
   (in-flight HTTP requests + open WebSockets routed through it) are below
   `--threshold` (default 15) **and** its EWMA latency is below
   `--latency-threshold-ms` (default 250).
3. Picks the lowest **load score** among the under-threshold backends:

   ```
   load score = in-flight HTTP requests + 0.2 × open WebSockets + EWMA latency (ms) / 50
   ```

   Scores within 0.5 of the best count as a tie and one is chosen at random,
   so light traffic is spread evenly.
4. If **every** backend is over threshold, it switches to the least loaded
   backend overall instead of rejecting the request (counted as
   `overflow_routed` in `/lb-status`).

**Latency** is an exponentially weighted moving average (`--ewma-alpha`,
default 0.3) of proxied response times and health-check round trips.

**Health and failover**
- Active checks: `GET /health` on every backend every `--health-interval` seconds (default 2).
- Passive checks: connection errors, timeouts and 502/503/504 responses.
- `--fail-threshold` consecutive failures (default 3) mark a backend DOWN.
  One successful health check brings it back.
- A failed attempt is **retried on another backend** before anything is sent
  to the client. The balancer adds an `X-Request-Id` header, which a backend
  uses as the msg-id when the client sent none, so a retried `POST /message`
  is stored only once.
- A WebSocket stays on the backend it was routed to. If that backend dies the
  socket closes and the web client reconnects after 2 s, which routes it to a
  healthy backend.

## API

| Method | Path | Where | Description |
|---|---|---|---|
| POST | `/message` | backends (via LB) | `{"client-name", "msg", "msg-id"?}` as JSON or form data. `201` new, `200` duplicate, `400` invalid, `503` storage unavailable |
| GET | `/feed` | backends (via LB) | `[{"id", "client-name", "msg", "timestamp"}]` in storage order |
| GET | `/ws` | backends (via LB) | WebSocket, see below |
| GET | `/health` | backends | status, CPU, memory, connections (`503` if the DB service is unreachable) |
| POST | `/reset-state` | backends | delete all messages, needs `X-Admin-Token` |
| GET | `/api/verify` | backends | re-check HMAC and signature of every stored row, needs `X-Admin-Token` |
| GET | `/lb-status` | load balancer | per-backend alive, connections, requests, errors, EWMA, load score, health |
| GET | `/lb-health` | load balancer | `200` if at least one backend is alive |
| POST | `/lb/reset-state` | load balancer | forwards `/reset-state` to all backends, needs `X-Admin-Token` |

```bash
curl -X POST http://127.0.0.1:8000/message -H 'Content-Type: application/json' \
     -d '{"client-name": "Alice", "msg": "Hello everyone!", "msg-id": "a1"}'
# {"status": "ok", "id": "a1", "client-name": "Alice", "msg": "Hello everyone!",
#  "timestamp": "2026-12-11T11:50:27Z", "is_duplicate": false}
```

The limits are 500 characters per message and 64 per name. Timestamps are ISO 8601 UTC.

**WebSocket protocol.** The client sends `{"type": "join", "username"}`,
`{"type": "send_message", "msg", "msg-id"}` and `{"type": "get_feed"}`. The server sends:
- `chat_history` (the last 500 messages)
- `new_message`
- `ack` (`{"msg-id", "is_duplicate"}`, once the message is stored)
- `user_list`
- `system_message`
- `error_message`

## Storage, consistency and deduplication

- The **DB service** is the single source of truth. One writer task owns the
  SQLite write connection and commits queued writes in batches, one
  transaction per batch with a savepoint per item. Callers get their answer
  only after the commit. The database runs in WAL mode with `synchronous=NORMAL`.
- **Deduplication:** `msg_id` is `UNIQUE` and inserts use
  `ON CONFLICT(msg_id) DO NOTHING`. A retry sent to *any* backend returns the
  originally stored message with `is_duplicate: true`.
- **Consistency:** each backend keeps the feed in memory and pulls new rows
  every 200 ms. A `POST /message` returns only after the message is in that
  backend's `/feed` (read-your-writes). Other backends show it within about 200 ms.
  Every backend lists messages in the same order (database id).
- **Reset:** `/reset-state` bumps an epoch counter in the DB service, and
  every backend that sees the new epoch reloads its feed.
- **Presence:** each backend reports the full set of users connected to it every 5 s.
  A user stays online while any of their tabs is open on any backend. The users of
  a backend that crashes disappear after 15 s.

## Security model

| Mechanism | What it protects against |
|---|---|
| Fernet encryption (AES-128-CBC + HMAC) of message text; key shared by all backends | reading messages from a stolen database file. The DB service never sees plaintext |
| HMAC-SHA256 over every stored field | rows modified directly in the database |
| RSA-2048 signature by the backend that accepted the message; only **public** keys are registered with the DB service, and a registered key cannot be replaced | forged rows, and it records which server accepted each message |
| Service token (`X-Service-Token`) on every DB service endpoint except `/health` | anyone else on the network reading or writing the database |
| Admin token (`X-Admin-Token`) on reset and verify | wiping or scanning the data without permission |
| Secrets in `secrets/` or environment variables, never in the code | leaking keys through the repository |

Users choose a display name without a password (as the assignment requires), so
the signature identifies the **server**, not the person. It is not
end-to-end encryption.

## Running on several machines

1. Copy the repository **and the `secrets/` directory** to every machine (all
   components need the same `fernet.key`, `hmac.key`, `service_token` and `admin_token`).
   Signing keys are created per backend in `secrets/signing/` and stay on that machine.
2. DB service machine: `python3 dbservice/main.py --port 8001`
3. Each backend machine:
   `python3 server/app.py --port 6250 --db-service-url http://<db-host>:8001`
   (add `--server-id <name>` if two backends could have the same hostname and port)
4. Load balancer machine:
   `python3 loadbalancer/load_balancer.py --port 8000 --backends http://<b1>:6250,http://<b2>:6250,http://<b3>:6250`

The secrets can also be passed as environment variables: `CHAT_FERNET_KEY`,
`CHAT_HMAC_KEY`, `CHAT_SERVICE_TOKEN` and `CHAT_ADMIN_TOKEN`. Use `CHAT_SECRETS_DIR` for another secrets directory.

## Tests and tools

```bash
python3 -m pytest tests        # 34 tests: crypto, routing logic, and a real cluster
                               # (dedup, sync, WebSockets via the LB, failover, auth, tampering)
```

| Script | What it does |
|---|---|
| `scripts/cluster.py up` | start a local cluster |
| `scripts/test_failover.py` | kill a backend, check no request fails, restart it |
| `scripts/test_high_load.py` | burst of 5,000 POSTs, check every accepted message is in `/feed` once |
| `scripts/test_deduplication.py --target URL` | concurrent retries of one msg-id against a running cluster |
| `scripts/test_user_presence.py --backends URLS` | presence across backends |
| `scripts/tamper_test.py` | show stored ciphertext, modify a row, see it detected |
| `scripts/benchmark_thresholds.py` | compare `--threshold` values on fresh clusters |
| `scripts/run_benchmarks_and_plot.py` | staged load test + plots, from measured data only |
| `loadgenerator/generator.py` | configurable load (users, message length, interval, ws/http/mixed, duplicate rate, `--verify`) |

## Measured results

These come from one laptop running all 5 processes, so they show behaviour rather than capacity:

| Test | Result |
|---|---|
| 5,000 POSTs, 200 concurrent | 5,000 × `201`, all in `/feed` exactly once, ~283 req/s |
| 30 users, mixed WS/HTTP, 15 % duplicates, 10 s | 0 failures, 259 / 259 duplicates detected, p50 14 ms, p99 123 ms, ~177 req/s |
| 30 HTTP users, 10 s | requests split 579 / 600 / 608 across the 3 backends |
| Backend killed with SIGKILL | 20 / 20 requests succeeded, marked DOWN and back in rotation after restart |

Throughput is limited by doing the real work on every request: an RSA signature
plus a committed database write before the client gets `201`.

## Limitations

- The DB service is a single point of failure (all backends depend on it).
- The feed is kept fully in memory on every backend.
- The load balancer sees only connections routed through it. Clients that
  connect to a backend directly are not counted in its load score.
