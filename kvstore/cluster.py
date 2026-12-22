"""Start a local 3-node cluster with plain Python (Docker is optional).

    python -m kvstore.cluster                 # nodes on ports 8001-8003
    python -m kvstore.cluster --fresh         # wipe data/ first
    python -m kvstore.cluster --policy quorum

Each node is a separate OS process with its own SQLite file, exactly as
it would be in its own container.
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time

import httpx


def node_urls(base_port: int, n: int = 3) -> dict[int, str]:
    return {i: f"http://127.0.0.1:{base_port + i - 1}" for i in range(1, n + 1)}


def start_node(node_id: int, base_port: int, data_dir: str, n: int = 3,
               extra_env: dict | None = None, log_dir: str | None = None) -> subprocess.Popen:
    urls = node_urls(base_port, n)
    env = {
        **os.environ,
        "NODE_ID": str(node_id),
        "PORT": str(base_port + node_id - 1),
        "PEERS": ",".join(f"{i}={u}" for i, u in urls.items() if i != node_id),
        "DATA_DIR": data_dir,
        **(extra_env or {}),
    }
    out = open(os.path.join(log_dir, f"node{node_id}.log"), "a") if log_dir else None
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "kvstore.server:app",
         "--host", "127.0.0.1", "--port", str(base_port + node_id - 1), "--log-level", "warning"],
        env=env,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT if out else None,
    )


def wait_ready(urls: dict[int, str], timeout: float = 20) -> None:
    deadline = time.time() + timeout
    for url in urls.values():
        while True:
            try:
                httpx.get(url + "/status", timeout=1).raise_for_status()
                break
            except Exception:
                if time.time() > deadline:
                    raise RuntimeError(f"{url} did not start")
                time.sleep(0.2)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base-port", type=int, default=8001)
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--fresh", action="store_true", help="delete existing data first")
    ap.add_argument("--mode", default="strong", choices=["strong", "eventual"], help="default consistency mode")
    ap.add_argument("--policy", default="all", choices=["all", "quorum"], help="strong write policy")
    args = ap.parse_args()

    if args.fresh and os.path.isdir(args.data_dir):
        shutil.rmtree(args.data_dir)
    os.makedirs(args.data_dir, exist_ok=True)
    env = {"DEFAULT_MODE": args.mode, "STRONG_WRITE_POLICY": args.policy}
    procs = [start_node(i, args.base_port, os.path.abspath(args.data_dir), extra_env=env) for i in (1, 2, 3)]
    urls = node_urls(args.base_port)
    try:
        wait_ready(urls)
        print("Cluster running (Ctrl+C to stop):")
        for i, u in urls.items():
            print(f"  node{i}: {u}   docs: {u}/docs")
        print("Leader: the highest live node (Bully election), normally node" + str(max(urls)))
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()


if __name__ == "__main__":
    main()
