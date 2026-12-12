#!/usr/bin/env python3
"""
Failover demo on a throwaway local cluster (own ports and database):

1. Starts the DB service, 3 backends and the load balancer.
2. Kills backend 2 with SIGKILL and waits until the load balancer marks it DOWN.
3. Sends 20 messages through the load balancer: all must succeed.
4. Restarts backend 2 and waits until it is back in rotation.

    python3 scripts/test_failover.py
"""

import sys
import tempfile
import time

import requests

from cluster import Cluster, free_port


def backend_alive(cluster, index):
    status = requests.get(cluster.lb_url + "/lb-status", timeout=2).json()
    url = cluster.backend_url(index)
    return next(b["alive"] for b in status["backends"] if b["url"] == url)


def wait_until(predicate, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.2)
    return False


def main():
    cluster = Cluster(tempfile.mkdtemp(prefix="chat-failover-"), lb_port=free_port(), db_port=free_port(),
                      backend_ports=[free_port() for _ in range(3)], health_interval=0.5, fail_threshold=2)
    failures = []
    with cluster:
        alive = sum(b["alive"] for b in requests.get(cluster.lb_url + "/lb-status").json()["backends"])
        print(f"1. cluster up, {alive}/3 backends alive")

        cluster.kill_backend(1)
        detected = wait_until(lambda: not backend_alive(cluster, 1), timeout=5)
        print(f"2. backend 2 killed -> marked DOWN: {detected}")
        if not detected:
            failures.append("dead backend was not marked DOWN within 5 s")

        ok = 0
        for i in range(20):
            r = requests.post(cluster.lb_url + "/message", json={"client-name": "FailoverTester", "msg": f"failover {i}"}, timeout=5)
            ok += r.status_code == 201
        print(f"3. {ok}/20 messages accepted while backend 2 is down")
        if ok != 20:
            failures.append(f"only {ok}/20 requests succeeded during the outage")

        cluster.start_backend(1)
        recovered = wait_until(lambda: backend_alive(cluster, 1), timeout=5)
        print(f"4. backend 2 restarted -> back in rotation: {recovered}")
        if not recovered:
            failures.append("restarted backend was not brought back within 5 s")

    if failures:
        print("\nFAILED:\n  " + "\n  ".join(failures))
        sys.exit(1)
    print("\nPASSED: no request was lost during the backend crash.")


if __name__ == "__main__":
    main()
