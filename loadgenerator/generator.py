#!/usr/bin/env python3
"""
Load generator for the group chat cluster.

  --users N                     concurrent virtual users
  --min-len / --max-len         random message length
  --min-interval / --max-interval   random pause between messages (ms)
  --mode ws | http | mixed      WebSocket clients, HTTP clients (POST /message + GET /feed) or half each
  --dup-rate P                  probability that a message re-sends an earlier msg-id (dedup test)
  --verify                      afterwards, read /feed and check that no msg-id appears twice

Latency is measured end to end: for HTTP until the response arrives, for
WebSockets until the server's "ack" for that msg-id arrives (i.e. the message
is stored). Duplicates are counted as detected only when the server says so.
"""

import argparse
import asyncio
import json
import random
import string
import sys
import time
from collections import Counter

import aiohttp

sys.stdout.reconfigure(line_buffering=True)
ACK_TIMEOUT_SEC = 10.0


class LoadMetrics:
    def __init__(self):
        self.total_sent = 0
        self.total_success = 0
        self.total_failed = 0
        self.connect_failures = 0
        self.duplicates_sent = 0
        self.duplicates_detected = 0
        self.latencies = []
        self.start_time = None
        self.end_time = None

    # asyncio is single-threaded, so these counters need no lock.
    def success(self, latency_ms, was_dup=False, server_said_dup=False):
        self.total_sent += 1
        self.total_success += 1
        self.latencies.append(latency_ms)
        if was_dup:
            self.duplicates_sent += 1
            if server_said_dup:
                self.duplicates_detected += 1

    def failure(self, was_dup=False):
        self.total_sent += 1
        self.total_failed += 1
        if was_dup:
            self.duplicates_sent += 1

    def summary(self):
        duration = max((self.end_time or 0) - (self.start_time or 0), 1e-9)
        lats = sorted(self.latencies)
        n = len(lats)

        def pct(p):
            return round(lats[int(round(p * (n - 1)))], 2) if n else 0.0

        return {
            "duration_sec": round(duration, 2),
            "total_sent": self.total_sent,
            "total_success": self.total_success,
            "total_failed": self.total_failed,
            "connect_failures": self.connect_failures,
            "throughput_req_per_sec": round(self.total_success / duration, 2),
            "duplicates_sent": self.duplicates_sent,
            "duplicates_detected": self.duplicates_detected,
            "latency_min_ms": round(lats[0], 2) if n else 0.0,
            "latency_max_ms": round(lats[-1], 2) if n else 0.0,
            "latency_mean_ms": round(sum(lats) / n, 2) if n else 0.0,
            "latency_p50_ms": pct(0.50),
            "latency_p90_ms": pct(0.90),
            "latency_p95_ms": pct(0.95),
            "latency_p99_ms": pct(0.99),
        }


def random_text(min_len, max_len):
    chars = string.ascii_letters + string.digits + " !?.,:;@#-_"
    return "".join(random.choice(chars) for _ in range(random.randint(min_len, max_len)))


def next_message(client_name, recent_ids, dup_rate, min_len, max_len):
    """Returns (msg_id, text, is_duplicate)."""
    if recent_ids and random.random() < dup_rate:
        return random.choice(recent_ids), f"[RETRY] duplicate from {client_name}", True
    msg_id = f"{client_name}-{time.time_ns()}-{random.randint(1000, 9999)}"
    recent_ids.append(msg_id)
    del recent_ids[:-20]
    return msg_id, random_text(min_len, max_len), False


async def pause(args):
    await asyncio.sleep(random.uniform(args.min_interval, args.max_interval) / 1000.0)


async def ws_user(user_id, args, metrics):
    url = args.target.replace("http://", "ws://").replace("https://", "wss://").rstrip("/") + "/ws"
    client_name = f"ws_user_{user_id:03d}"
    end_time = time.time() + args.duration
    recent_ids = []
    pending = {}  # msg_id -> future resolved by the server's ack

    async def reader(ws):
        async for msg in ws:
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            data = json.loads(msg.data)
            future = pending.get(data.get("msg-id"))
            if future and not future.done():
                if data.get("type") == "ack":
                    future.set_result(bool(data.get("is_duplicate")))
                elif data.get("type") == "error_message":
                    future.set_exception(RuntimeError(data.get("message")))

    try:
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(url, timeout=aiohttp.ClientWSTimeout(ws_close=5.0)) as ws:
                read_task = asyncio.create_task(reader(ws))
                await ws.send_json({"type": "join", "username": client_name, "display_name": f"User {user_id}"})
                while time.time() < end_time:
                    msg_id, text, is_dup = next_message(client_name, recent_ids, args.dup_rate, args.min_len, args.max_len)
                    future = asyncio.get_running_loop().create_future()
                    pending[msg_id] = future
                    started = time.perf_counter()
                    try:
                        await ws.send_json({"type": "send_message", "client-name": client_name, "msg": text, "msg-id": msg_id})
                        server_said_dup = await asyncio.wait_for(future, ACK_TIMEOUT_SEC)
                        metrics.success((time.perf_counter() - started) * 1000, is_dup, server_said_dup)
                    except (asyncio.TimeoutError, RuntimeError, ConnectionError, aiohttp.ClientError):
                        metrics.failure(is_dup)
                        if ws.closed:
                            break
                    finally:
                        pending.pop(msg_id, None)
                    await pause(args)
                read_task.cancel()
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
        metrics.connect_failures += 1


async def http_user(user_id, args, metrics):
    base = args.target.rstrip("/")
    client_name = f"http_user_{user_id:03d}"
    end_time = time.time() + args.duration
    recent_ids = []

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10.0)) as session:
        while time.time() < end_time:
            if random.random() < 0.85:  # 85 % POST /message, 15 % GET /feed
                msg_id, text, is_dup = next_message(client_name, recent_ids, args.dup_rate, args.min_len, args.max_len)
                started = time.perf_counter()
                try:
                    async with session.post(base + "/message", json={"client-name": client_name, "msg": text, "msg-id": msg_id}) as resp:
                        body = await resp.json(content_type=None)
                        latency = (time.perf_counter() - started) * 1000
                        if resp.status in (200, 201):
                            metrics.success(latency, is_dup, bool(body.get("is_duplicate")))
                        else:
                            metrics.failure(is_dup)
                except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                    metrics.failure(is_dup)
            else:
                started = time.perf_counter()
                try:
                    async with session.get(base + "/feed") as resp:
                        await resp.read()
                        if resp.status == 200:
                            metrics.success((time.perf_counter() - started) * 1000)
                        else:
                            metrics.failure()
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    metrics.failure()
            await pause(args)


async def verify_feed(target):
    async with aiohttp.ClientSession() as session:
        async with session.get(target.rstrip("/") + "/feed") as resp:
            feed = await resp.json()
    counts = Counter(m["id"] for m in feed)
    repeated = {k: v for k, v in counts.items() if v > 1}
    return len(feed), repeated


async def run_load_generator(args):
    print("=" * 65)
    print("  LOAD GENERATOR")
    print("=" * 65)
    print(f"Target:            {args.target}")
    print(f"Users / mode:      {args.users} / {args.mode}")
    print(f"Duration:          {args.duration} s")
    print(f"Message length:    {args.min_len}-{args.max_len} chars")
    print(f"Interval:          {args.min_interval}-{args.max_interval} ms")
    print(f"Duplicate rate:    {args.dup_rate:.0%}")
    print("=" * 65)

    metrics = LoadMetrics()
    metrics.start_time = time.time()
    tasks = []
    for i in range(1, args.users + 1):
        use_ws = args.mode == "ws" or (args.mode == "mixed" and i % 2 == 0)
        tasks.append((ws_user if use_ws else http_user)(i, args, metrics))
    await asyncio.gather(*tasks)
    metrics.end_time = time.time()
    summary = metrics.summary()

    lb_stats = None
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3.0)) as session:
            async with session.get(args.target.rstrip("/") + "/lb-status") as resp:
                if resp.status == 200:
                    lb_stats = await resp.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        pass

    print(f"\nRequests sent:        {summary['total_sent']}")
    print(f"Succeeded / failed:   {summary['total_success']} / {summary['total_failed']}")
    if summary["connect_failures"]:
        print(f"WebSocket connect failures: {summary['connect_failures']}")
    print(f"Throughput:           {summary['throughput_req_per_sec']} req/s")
    print(f"Duplicates sent:      {summary['duplicates_sent']}  (server reported {summary['duplicates_detected']} as duplicate)")
    print(f"Latency min/mean/max: {summary['latency_min_ms']} / {summary['latency_mean_ms']} / {summary['latency_max_ms']} ms")
    print(f"Latency p50/p90/p95/p99: {summary['latency_p50_ms']} / {summary['latency_p90_ms']} / "
          f"{summary['latency_p95_ms']} / {summary['latency_p99_ms']} ms")

    if lb_stats:
        print(f"\nLoad balancer: {lb_stats['total_requests']} requests, {lb_stats['overflow_routed']} overflow-routed")
        for b in lb_stats["backends"]:
            print(f"  {b['url']} [{'UP' if b['alive'] else 'DOWN'}] {b['total_requests']} requests, "
                  f"{b['total_errors']} errors, EWMA {b['ewma_latency_ms']} ms")

    if args.verify:
        total, repeated = await verify_feed(args.target)
        summary["feed_messages"] = total
        summary["feed_repeated_ids"] = len(repeated)
        print(f"\nFeed check: {total} messages, {len(repeated)} msg-ids stored more than once "
              f"{'(OK)' if not repeated else '(DUPLICATES FOUND)'}")

    result = {"benchmark": summary, "latencies": metrics.latencies, "lb_stats": lb_stats, "config": vars(args)}
    if args.output:
        with open(args.output, "w") as f:
            json.dump(result, f, indent=2)
        print(f"Results saved to {args.output}")
    return result


def build_parser():
    parser = argparse.ArgumentParser(description="Load generator for the group chat cluster")
    parser.add_argument("--target", default="http://127.0.0.1:8000", help="load balancer URL")
    parser.add_argument("--users", "-u", type=int, default=20)
    parser.add_argument("--duration", "-d", type=float, default=10)
    parser.add_argument("--min-len", type=int, default=10)
    parser.add_argument("--max-len", type=int, default=120)
    parser.add_argument("--min-interval", type=int, default=50, help="ms")
    parser.add_argument("--max-interval", type=int, default=250, help="ms")
    parser.add_argument("--mode", choices=["ws", "http", "mixed"], default="ws")
    parser.add_argument("--dup-rate", type=float, default=0.15)
    parser.add_argument("--verify", action="store_true", help="check /feed for repeated msg-ids afterwards")
    parser.add_argument("--output", "-o", default="", help="write results as JSON")
    return parser


def main():
    asyncio.run(run_load_generator(build_parser().parse_args()))


if __name__ == "__main__":
    main()
