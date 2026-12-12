#!/usr/bin/env python3
"""
Burst test: N POST /message requests with C concurrent connections, then checks
that every accepted message is in /feed exactly once.

    python3 scripts/test_high_load.py                       # own local cluster
    python3 scripts/test_high_load.py --target http://127.0.0.1:8000 --requests 5000 --concurrency 200
"""

import argparse
import asyncio
import sys
import tempfile
import time
from collections import Counter

import aiohttp

from cluster import Cluster, free_port


async def burst(target, total, concurrency):
    statuses = Counter()
    accepted = set()
    queue = asyncio.Queue()
    for i in range(total):
        queue.put_nowait(i)

    async def worker(session):
        while not queue.empty():
            i = queue.get_nowait()
            msg_id = f"burst-{i}"
            try:
                async with session.post(f"{target}/message", json={"client-name": f"load{i % 50}", "msg": "hello", "msg-id": msg_id}) as r:
                    statuses[r.status] += 1
                    if r.status in (200, 201):
                        accepted.add(msg_id)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                statuses[exc.__class__.__name__] += 1

    connector = aiohttp.TCPConnector(limit=concurrency)
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=30)) as session:
        started = time.perf_counter()
        await asyncio.gather(*(worker(session) for _ in range(concurrency)))
        elapsed = time.perf_counter() - started
        # The backend answering /feed may still be pulling the last rows (sync every ~200 ms).
        deadline = time.time() + 3.0
        while True:
            async with session.get(f"{target}/feed") as r:
                feed = await r.json()
            if accepted <= {m["id"] for m in feed} or time.time() > deadline:
                break
            await asyncio.sleep(0.2)
    return statuses, accepted, feed, elapsed


def main():
    parser = argparse.ArgumentParser(description="Burst load test")
    parser.add_argument("--target", help="load balancer URL (default: start a local cluster)")
    parser.add_argument("--requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=200)
    args = parser.parse_args()

    cluster = None
    target = args.target
    if not target:
        cluster = Cluster(tempfile.mkdtemp(prefix="chat-burst-"), lb_port=free_port(), db_port=free_port(),
                          backend_ports=[free_port() for _ in range(3)]).start()
        target = cluster.lb_url
    try:
        statuses, accepted, feed, elapsed = asyncio.run(burst(target.rstrip("/"), args.requests, args.concurrency))
    finally:
        if cluster:
            cluster.stop()

    counts = Counter(m["id"] for m in feed if m["id"].startswith("burst-"))
    missing = accepted - set(counts)
    repeated = [k for k, v in counts.items() if v > 1]
    print(f"{args.requests} requests, concurrency {args.concurrency}: {elapsed:.1f} s "
          f"({args.requests / elapsed:.0f} req/s)")
    print(f"responses: {dict(statuses)}")
    print(f"accepted: {len(accepted)}, in /feed: {len(counts)}, missing: {len(missing)}, repeated: {len(repeated)}")
    if missing or repeated:
        sys.exit("FAILED: accepted messages missing from or repeated in /feed")
    print("PASSED: every accepted message is in /feed exactly once.")


if __name__ == "__main__":
    main()
