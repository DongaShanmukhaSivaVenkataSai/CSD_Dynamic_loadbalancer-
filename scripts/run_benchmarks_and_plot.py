#!/usr/bin/env python3
"""
Runs staged load tests and plots the results. Every plotted value is measured:
latencies come from the load generator, CPU / memory / connections from the
load balancer's /lb-status (which includes each backend's /health report),
sampled once per second during the run.

    python3 scripts/run_benchmarks_and_plot.py                 # starts its own local cluster
    python3 scripts/run_benchmarks_and_plot.py --target http://<lb-host>:8000

Output: benchmark_results/plot1_response_time.png, plot2_system_utilization.png,
plot3_traffic_distribution.png and benchmark_results.json
"""

import argparse
import asyncio
import json
import sys
import tempfile
import threading
import time
from pathlib import Path

import matplotlib
import numpy as np
import requests

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "loadgenerator"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import generator  # noqa: E402
from cluster import Cluster, free_port  # noqa: E402

STAGES = [
    {"name": "Low load", "users": 15, "duration": 8},
    {"name": "Moderate", "users": 50, "duration": 12},
    {"name": "High burst", "users": 120, "duration": 15},
]


class Telemetry(threading.Thread):
    """Samples /lb-status every second."""

    def __init__(self, target):
        super().__init__(daemon=True)
        self.target = target.rstrip("/")
        self.samples = []
        self._stop_event = threading.Event()
        self._t0 = time.time()

    def run(self):
        while not self._stop_event.is_set():
            try:
                status = requests.get(self.target + "/lb-status", timeout=1.0).json()
                self.samples.append({"t": round(time.time() - self._t0, 2), "status": status})
            except (requests.RequestException, ValueError):
                pass
            self._stop_event.wait(1.0)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=3)


async def run_stages(target, mode):
    results = []
    for i, stage in enumerate(STAGES, 1):
        print(f"\n[{i}/{len(STAGES)}] {stage['name']}: {stage['users']} users for {stage['duration']} s")
        args = generator.build_parser().parse_args([
            "--target", target, "--users", str(stage["users"]), "--duration", str(stage["duration"]),
            "--min-len", "15", "--max-len", "100", "--min-interval", "30", "--max-interval", "180",
            "--mode", mode, "--dup-rate", "0.10",
        ])
        results.append({**stage, **await generator.run_load_generator(args)})
        await asyncio.sleep(2.0)
    return results


def plot(stages, samples, out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    backends = [b["url"] for b in samples[-1]["status"]["backends"]] if samples else []
    labels = {url: f"Backend {i + 1} ({url.rsplit(':', 1)[-1]})" for i, url in enumerate(backends)}
    times = [s["t"] for s in samples]

    def series(fn):
        return {url: [fn(next((b for b in s["status"]["backends"] if b["url"] == url), {})) for s in samples]
                for url in backends}

    # ---- plot 1: latency ----
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(16, 5))
    names = [f"{s['users']} users" for s in stages]
    x = np.arange(len(stages))
    for offset, key, label in [(-0.3, "latency_p50_ms", "p50"), (-0.1, "latency_mean_ms", "mean"),
                               (0.1, "latency_p90_ms", "p90"), (0.3, "latency_p99_ms", "p99")]:
        ax1.bar(x + offset, [s["benchmark"][key] for s in stages], 0.2, label=label)
    ax1.set_xticks(x, names)
    ax1.set_ylabel("latency (ms)")
    ax1.set_title("Response time percentiles")
    ax1.legend()

    for s in stages:  # real empirical CDF from every measured request
        lats = np.sort(np.array(s["latencies"]))
        if len(lats):
            ax2.plot(lats, np.arange(1, len(lats) + 1) / len(lats), label=f"{s['users']} users")
    ax2.set_xscale("log")
    ax2.set_xlabel("latency (ms, log scale)")
    ax2.set_ylabel("fraction of requests <= x")
    ax2.set_title("Latency CDF (measured)")
    ax2.legend()

    ax3.plot([s["users"] for s in stages], [s["benchmark"]["throughput_req_per_sec"] for s in stages], marker="o")
    ax3.set_xlabel("concurrent users")
    ax3.set_ylabel("requests / s")
    ax3.set_title("Throughput")
    for ax in (ax1, ax2, ax3):
        ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "plot1_response_time.png", dpi=150)
    plt.close(fig)

    # ---- plot 2: utilisation over time ----
    fig, axes = plt.subplots(2, 2, figsize=(15, 9))
    lb_cpu = [s["status"]["process"]["cpu_percent"] for s in samples]
    lb_mem = [s["status"]["process"]["memory_mb"] for s in samples]
    axes[0][0].plot(times, lb_cpu, label="Load balancer", linewidth=2)
    axes[0][1].plot(times, lb_mem, label="Load balancer", linewidth=2)
    for url, values in series(lambda b: b.get("health", {}).get("cpu_percent")).items():
        axes[0][0].plot(times, values, label=labels[url])
    for url, values in series(lambda b: b.get("health", {}).get("memory_mb")).items():
        axes[0][1].plot(times, values, label=labels[url])
    for url, values in series(lambda b: b.get("active_connections", 0)).items():
        axes[1][0].plot(times, values, label=labels[url])
    if samples:
        axes[1][0].axhline(samples[-1]["status"]["threshold_connections"], linestyle="--", color="gray", label="threshold")
    for url, values in series(lambda b: b.get("ewma_latency_ms", 0)).items():
        axes[1][1].plot(times, values, label=labels[url])
    if samples:
        axes[1][1].axhline(samples[-1]["status"]["latency_threshold_ms"], linestyle="--", color="gray", label="threshold")
    titles = [("CPU % (process)", "%"), ("Memory (RSS)", "MB"),
              ("Active connections per backend (LB view)", "connections"), ("EWMA latency per backend", "ms")]
    for ax, (title, unit) in zip([a for row in axes for a in row], titles):
        ax.set_title(title)
        ax.set_xlabel("time (s)")
        ax.set_ylabel(unit)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(out_dir / "plot2_system_utilization.png", dpi=150)
    plt.close(fig)

    # ---- plot 3: traffic distribution (requests routed during the run) ----
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5))
    if len(samples) >= 2:
        first = {b["url"]: b["total_requests"] for b in samples[0]["status"]["backends"]}
        counts = [b["total_requests"] - first.get(b["url"], 0) for b in samples[-1]["status"]["backends"]]
        names = [labels[b["url"]] for b in samples[-1]["status"]["backends"]]
        bars = ax1.bar(names, counts)
        ax1.bar_label(bars)
        ax1.set_ylabel("requests routed")
        ax1.set_title("Requests routed per backend")
        if sum(counts):
            ax2.pie(counts, labels=names, autopct="%1.1f%%", wedgeprops={"width": 0.45})
        ax2.set_title("Traffic share")
    fig.tight_layout()
    fig.savefig(out_dir / "plot3_traffic_distribution.png", dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", help="load balancer URL (default: start a local cluster)")
    parser.add_argument("--mode", choices=["http", "ws", "mixed"], default="mixed")
    parser.add_argument("--out", type=Path, default=REPO_ROOT / "benchmark_results")
    args = parser.parse_args()

    cluster = None
    target = args.target
    if not target:
        cluster = Cluster(tempfile.mkdtemp(prefix="chat-bench-"), lb_port=free_port(), db_port=free_port(),
                          backend_ports=[free_port() for _ in range(3)], health_interval=1.0).start()
        target = cluster.lb_url
        print(f"Started local cluster, load balancer at {target}")

    telemetry = Telemetry(target)
    telemetry.start()
    try:
        stages = asyncio.run(run_stages(target, args.mode))
    finally:
        telemetry.stop()
        if cluster:
            cluster.stop()

    plot(stages, telemetry.samples, args.out)
    with open(args.out / "benchmark_results.json", "w") as f:
        json.dump({"stages": [{k: v for k, v in s.items() if k != "latencies"} for s in stages],
                   "telemetry": telemetry.samples}, f, indent=2)
    print(f"\nPlots and raw data written to {args.out}")


if __name__ == "__main__":
    main()
