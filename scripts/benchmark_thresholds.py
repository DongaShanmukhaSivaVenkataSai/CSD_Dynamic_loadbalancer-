#!/usr/bin/env python3
"""
Compares load balancer thresholds. For each threshold a fresh local cluster
(3 backends) is started and the same mixed workload is run against it.

    python3 scripts/benchmark_thresholds.py --thresholds 5 10 15 20 30 --users 25 --duration 8
"""

import argparse
import asyncio
import json
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "loadgenerator"))
import generator  # noqa: E402
from cluster import Cluster, free_port  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description="Load balancer threshold comparison")
    parser.add_argument("--thresholds", type=int, nargs="+", default=[5, 10, 15, 20, 30])
    parser.add_argument("--users", type=int, default=25)
    parser.add_argument("--duration", type=float, default=8)
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "benchmark_results")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    rows = []
    for threshold in args.thresholds:
        cluster = Cluster(tempfile.mkdtemp(prefix=f"chat-thresh-{threshold}-"), lb_port=free_port(),
                          db_port=free_port(), backend_ports=[free_port() for _ in range(3)], threshold=threshold)
        with cluster:
            gen_args = generator.build_parser().parse_args([
                "--target", cluster.lb_url, "--users", str(args.users), "--duration", str(args.duration),
                "--mode", "mixed", "--output", str(args.out / f"result_thresh_{threshold}.json"),
            ])
            result = asyncio.run(generator.run_load_generator(gen_args))
        b, lb = result["benchmark"], result["lb_stats"] or {}
        rows.append((threshold, b["throughput_req_per_sec"], b["latency_mean_ms"], b["latency_p95_ms"],
                     b["total_failed"], lb.get("overflow_routed", 0),
                     "/".join(str(x["total_requests"]) for x in lb.get("backends", []))))

    print(f"\n{'threshold':>9} | {'req/s':>8} | {'mean ms':>8} | {'p95 ms':>8} | {'failed':>6} | {'overflow':>8} | per-backend requests")
    print("-" * 90)
    for row in rows:
        print(f"{row[0]:>9} | {row[1]:>8} | {row[2]:>8} | {row[3]:>8} | {row[4]:>6} | {row[5]:>8} | {row[6]}")
    with open(args.out / "thresholds_summary.json", "w") as f:
        json.dump([dict(zip(["threshold", "throughput", "mean_ms", "p95_ms", "failed", "overflow", "per_backend"], r))
                   for r in rows], f, indent=2)


if __name__ == "__main__":
    main()
