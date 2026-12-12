#!/usr/bin/env python3
"""
Cross-backend presence check against a running cluster.

Connects "praveen" to backend 3 over WebSocket and checks that a client on
backend 1 sees him in its user list, then disconnects him and checks that he
disappears again.

    python3 scripts/test_user_presence.py --backends http://127.0.0.1:6250,http://127.0.0.1:6251,http://127.0.0.1:6252
"""

import argparse
import asyncio
import json
import sys
import time

import aiohttp


async def wait_for_user_list(ws, predicate, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            msg = await ws.receive(timeout=max(0.1, deadline - time.time()))
        except asyncio.TimeoutError:
            break
        if msg.type != aiohttp.WSMsgType.TEXT:
            continue
        data = json.loads(msg.data)
        if data.get("type") == "user_list" and predicate(data["users"]):
            return data["users"]
    return None


async def run(backends):
    first, last = backends[0], backends[-1]
    async with aiohttp.ClientSession() as session:
        observer = await session.ws_connect(first + "/ws")
        await observer.send_json({"type": "join", "username": "observer", "display_name": "Observer"})

        praveen = await session.ws_connect(last + "/ws")
        await praveen.send_json({"type": "join", "username": "praveen", "display_name": "Praveen Kumar"})
        users = await wait_for_user_list(observer, lambda u: "praveen" in u)
        print(f"1. praveen joined {last}; {first} sees: {users}")
        if users is None:
            return "praveen never appeared on the first backend"

        await praveen.close()
        users = await wait_for_user_list(observer, lambda u: "praveen" not in u)
        print(f"2. praveen left; {first} sees: {users}")
        await observer.close()
        if users is None:
            return "praveen was still listed after disconnecting"
    return None


def main():
    parser = argparse.ArgumentParser(description="Cross-backend presence check")
    parser.add_argument("--backends", default="http://127.0.0.1:6250,http://127.0.0.1:6251,http://127.0.0.1:6252")
    args = parser.parse_args()
    error = asyncio.run(run([u.strip().rstrip("/") for u in args.backends.split(",")]))
    if error:
        print(f"\nFAILED: {error}")
        sys.exit(1)
    print("\nPASSED: presence is shared across backends.")


if __name__ == "__main__":
    main()
