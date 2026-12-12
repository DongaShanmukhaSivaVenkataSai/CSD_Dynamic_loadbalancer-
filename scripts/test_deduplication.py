#!/usr/bin/env python3
"""
Deduplication check against a running cluster.

1. Sends a message with a fresh msg-id through the load balancer (expects 201).
2. Re-sends the same msg-id 20 times concurrently; the load balancer spreads
   them over the backends (expects 200 + is_duplicate=true every time).
3. Checks that /feed contains the message exactly once.
4. Optionally checks the SQLite file of the DB service (--db).

    python3 scripts/test_deduplication.py --target http://127.0.0.1:8000 --db run/chat_service.db
"""

import argparse
import concurrent.futures
import sqlite3
import sys
import time

import requests


def main():
    parser = argparse.ArgumentParser(description="Deduplication check against a running cluster")
    parser.add_argument("--target", default="http://127.0.0.1:8000")
    parser.add_argument("--db", help="path to the DB service's SQLite file (optional)")
    args = parser.parse_args()

    msg_id = f"dedup-test-{time.time_ns()}"
    payload = {"client-name": "DeduplicationBot", "msg": "idempotency test", "msg-id": msg_id}
    failures = []

    first = requests.post(f"{args.target}/message", json=payload, timeout=5)
    print(f"1. first send:  HTTP {first.status_code} {first.json()}")
    if first.status_code != 201 or first.json().get("is_duplicate") is not False:
        failures.append("first send should return 201 with is_duplicate=false")

    def resend(_):
        r = requests.post(f"{args.target}/message", json=payload, timeout=5)
        return r.status_code, r.json().get("is_duplicate"), r.headers.get("X-Backend")

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(resend, range(20)))
    detected = sum(1 for status, dup, _ in results if status == 200 and dup is True)
    backends = sorted({b for _, _, b in results if b})
    print(f"2. 20 resends:  {detected}/20 reported as duplicate, spread over {len(backends)} backend(s)")
    if detected != 20:
        failures.append(f"only {detected}/20 resends were reported as duplicates")

    # A backend that handled none of the sends shows the message within one sync interval (~200 ms).
    deadline = time.time() + 2.0
    while True:
        feed = requests.get(f"{args.target}/feed", timeout=5).json()
        occurrences = sum(1 for m in feed if m.get("id") == msg_id)
        if occurrences == 1 or time.time() > deadline:
            break
        time.sleep(0.1)
    print(f"3. /feed:       {occurrences} occurrence(s) of the msg-id")
    if occurrences != 1:
        failures.append(f"/feed contains the message {occurrences} times")

    if args.db:
        with sqlite3.connect(f"file:{args.db}?mode=ro", uri=True) as conn:
            rows = conn.execute("SELECT COUNT(*) FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()[0]
        print(f"4. SQLite:      {rows} row(s)")
        if rows != 1:
            failures.append(f"database has {rows} rows for the msg-id")

    if failures:
        print("\nFAILED:\n  " + "\n  ".join(failures))
        sys.exit(1)
    print("\nPASSED: the message was stored exactly once.")


if __name__ == "__main__":
    main()
