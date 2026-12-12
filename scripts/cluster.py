#!/usr/bin/env python3
"""
Starts a complete local cluster: DB service + N chat backends + load balancer.

    python3 scripts/cluster.py up                      # runs until Ctrl+C
    python3 scripts/cluster.py up --backends 3 --threshold 15 --lb-port 8000

Logs and the database go to run/ (or --run-dir). The tests and benchmark
scripts import Cluster from here to create throwaway clusters.
"""

import argparse
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

REPO_ROOT = Path(__file__).resolve().parent.parent
PYTHON = sys.executable


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(url: str, timeout: float = 15.0, expect_ok: bool = True) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urlopen(url, timeout=1.0) as resp:
                if resp.status == 200 or not expect_ok:
                    return True
        except (URLError, ConnectionError, OSError):
            pass
        time.sleep(0.1)
    return False


class Cluster:
    def __init__(self, run_dir, backends=3, lb_port=8000, backend_ports=None, db_port=8001,
                 threshold=15, latency_threshold_ms=250.0, health_interval=2.0, fail_threshold=3, env=None):
        self.run_dir = Path(run_dir)
        self.logs = self.run_dir / "logs"
        self.lb_port = lb_port
        self.db_port = db_port
        self.backend_ports = backend_ports or [6250 + i for i in range(backends)]
        self.lb_args = ["--threshold", str(threshold), "--latency-threshold-ms", str(latency_threshold_ms),
                        "--health-interval", str(health_interval), "--fail-threshold", str(fail_threshold)]
        self.env = {**os.environ, **(env or {}), "PYTHONUNBUFFERED": "1"}
        self.db_proc = None
        self.lb_proc = None
        self.backend_procs = {}

    # ---- URLs ----

    @property
    def lb_url(self):
        return f"http://127.0.0.1:{self.lb_port}"

    @property
    def db_url(self):
        return f"http://127.0.0.1:{self.db_port}"

    def backend_url(self, i):
        return f"http://127.0.0.1:{self.backend_ports[i]}"

    @property
    def db_path(self):
        return self.run_dir / "chat_service.db"

    # ---- processes ----

    def _spawn(self, name, args):
        self.logs.mkdir(parents=True, exist_ok=True)
        log = open(self.logs / f"{name}.log", "ab")
        return subprocess.Popen([PYTHON, *args], cwd=REPO_ROOT, env=self.env, stdout=log, stderr=subprocess.STDOUT)

    def start_db(self):
        self.db_proc = self._spawn("dbservice", ["dbservice/main.py", "--host", "127.0.0.1",
                                                 "--port", str(self.db_port), "--db", str(self.db_path)])
        if not wait_for(self.db_url + "/health"):
            raise RuntimeError(f"DB service did not start, see {self.logs / 'dbservice.log'}")

    def start_backend(self, i):
        port = self.backend_ports[i]
        self.backend_procs[i] = self._spawn(f"backend-{port}", [
            "server/app.py", "--host", "127.0.0.1", "--port", str(port), "--server-id", f"backend-{port}",
            "--db-service-url", self.db_url,
        ])
        if not wait_for(self.backend_url(i) + "/health"):
            raise RuntimeError(f"backend {port} did not start, see {self.logs / f'backend-{port}.log'}")

    def start_lb(self):
        backends = ",".join(self.backend_url(i) for i in range(len(self.backend_ports)))
        self.lb_proc = self._spawn("loadbalancer", ["loadbalancer/load_balancer.py", "--host", "127.0.0.1",
                                                    "--port", str(self.lb_port), "--backends", backends, *self.lb_args])
        if not wait_for(self.lb_url + "/lb-health"):
            raise RuntimeError(f"load balancer did not start, see {self.logs / 'loadbalancer.log'}")

    def start(self):
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.start_db()
        for i in range(len(self.backend_ports)):
            self.start_backend(i)
        self.start_lb()
        return self

    @staticmethod
    def _stop(proc, sig=signal.SIGTERM):
        if proc and proc.poll() is None:
            proc.send_signal(sig)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def kill_backend(self, i):
        """Simulates a crash (SIGKILL: no clean shutdown)."""
        self._stop(self.backend_procs.pop(i, None), signal.SIGKILL)

    def stop(self):
        self._stop(self.lb_proc)
        for proc in self.backend_procs.values():
            self._stop(proc)
        self.backend_procs.clear()
        self._stop(self.db_proc)

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["up"])
    parser.add_argument("--backends", type=int, default=3)
    parser.add_argument("--lb-port", type=int, default=8000)
    parser.add_argument("--backend-base-port", type=int, default=6250)
    parser.add_argument("--db-port", type=int, default=8001)
    parser.add_argument("--threshold", type=int, default=15)
    parser.add_argument("--latency-threshold-ms", type=float, default=250.0)
    parser.add_argument("--run-dir", type=Path, default=REPO_ROOT / "run")
    args = parser.parse_args()

    cluster = Cluster(args.run_dir, lb_port=args.lb_port, db_port=args.db_port, threshold=args.threshold,
                      latency_threshold_ms=args.latency_threshold_ms,
                      backend_ports=[args.backend_base_port + i for i in range(args.backends)])
    # Treat `kill` like Ctrl+C so the cleanup below always runs. (Handlers, unlike a
    # blocked signal mask, are reset in the child processes when they exec.)
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)  # also when started with SIGINT ignored (e.g. `cmd &` in a script)
    exit_code = 0
    try:
        cluster.start()
        print(f"DB service:     {cluster.db_url}")
        for i in range(args.backends):
            print(f"Backend {i + 1}:      {cluster.backend_url(i)}")
        print(f"Load balancer:  {cluster.lb_url}   <- open this in a browser")
        print(f"Logs:           {cluster.logs}")
        print("Press Ctrl+C to stop.", flush=True)
        while True:
            signal.pause()
    except KeyboardInterrupt:
        pass
    except RuntimeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        print("Stopping cluster...", flush=True)
        cluster.stop()
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
