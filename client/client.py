"""Command-line client for the distributed KV store.

Examples
    python client/client.py put student_101 Ahmed --node 2 --mode strong
    python client/client.py get student_101 --node 3 --mode eventual
    python client/client.py delete student_101
    python client/client.py compare student_101      # read the key on every node
    python client/client.py status                   # health, digests, outbox
    python client/client.py crash 3                  # simulate node 3 failure
    python client/client.py recover 3
    python client/client.py delay 1 3                # node1 replicates 3s late
    python client/client.py demo                     # guided demo of all concepts
    python client/client.py mode eventual            # switch the cluster's default mode

Node addresses come from KV_NODES, default
    1=http://127.0.0.1:8001,2=http://127.0.0.1:8002,3=http://127.0.0.1:8003
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

import httpx

DEFAULT_NODES = "1=http://127.0.0.1:8001,2=http://127.0.0.1:8002,3=http://127.0.0.1:8003"


def nodes() -> dict[int, str]:
    out = {}
    for part in os.environ.get("KV_NODES", DEFAULT_NODES).split(","):
        i, url = part.split("=", 1)
        out[int(i)] = url.rstrip("/")
    return out


class KVClient:
    def __init__(self, urls: dict[int, str] | None = None, timeout: float = 5) -> None:
        self.urls = urls or nodes()
        self.http = httpx.Client(timeout=timeout)

    def _req(self, node: int, method: str, path: str, **kw) -> tuple[int, dict]:
        try:
            r = self.http.request(method, self.urls[node] + path, **kw)
        except httpx.HTTPError as exc:
            return 0, {"detail": f"node{node} unreachable ({type(exc).__name__})"}
        try:
            return r.status_code, r.json()
        except ValueError:
            return r.status_code, {"detail": r.text}

    def put(self, key, value, node=1, mode=None):
        return self._req(node, "PUT", f"/kv/{key}", json={"value": value, "mode": mode})

    def get(self, key, node=1, mode=None):
        return self._req(node, "GET", f"/kv/{key}", params={"mode": mode} if mode else None)

    def delete(self, key, node=1, mode=None):
        return self._req(node, "DELETE", f"/kv/{key}", params={"mode": mode} if mode else None)

    def status(self, node):
        return self._req(node, "GET", "/status")

    def crash(self, node):
        return self._req(node, "POST", "/admin/crash")

    def recover(self, node):
        return self._req(node, "POST", "/admin/recover")

    def delay(self, node, seconds):
        return self._req(node, "POST", "/admin/delay", json={"seconds": seconds})

    def compare(self, key) -> dict[int, str | None]:
        """Read `key` locally on each node (eventual read = that node's own copy)."""
        result = {}
        for n in self.urls:
            code, body = self.get(key, n, "eventual")
            result[n] = body.get("value") if code == 200 else f"<{code or 'down'}>"
        return result


# ------------------------------------------------------------------ output
def show(code: int, body: dict) -> None:
    print(f"HTTP {code or 'ERR'}")
    print(json.dumps(body, indent=2, ensure_ascii=False))


def print_status(c: KVClient) -> None:
    print(f"{'node':<6}{'role':<10}{'leader':<8}{'state':<12}{'digest':<18}{'ops':<6}{'outbox':<14}peers")
    for n in c.urls:
        code, s = c.status(n)
        if code != 200:
            print(f"node{n:<2}{'-':<10}{'-':<8}{'DOWN':<12}{'-':<18}{'-':<6}{'-':<14}")
            continue
        peers = " ".join(f"{k}:{v}" for k, v in s["peers"].items())
        print(f"node{n:<2}{s['role']:<10}{'node' + str(s['leader']):<8}{s['state']:<12}{s['digest']:<18}"
              f"{s['ops']:<6}{json.dumps(s['outbox']):<14}{peers}")


# -------------------------------------------------------------------- demo
def step(title: str) -> None:
    print("\n" + "=" * 70 + f"\n{title}\n" + "=" * 70)


def demo(c: KVClient) -> None:
    timeout = 4.0

    step("1. Strong write on node2 (forwarded to the leader node3, 2PC to all)")
    show(*c.put("student_101", "Ahmed", node=2, mode="strong"))
    print("Copies right after success:", c.compare("student_101"))

    step("2. Eventual write with a slow link from node1 (3 s replication delay)")
    c.delay(1, 3)
    show(*c.put("student_102", "Sara", node=1, mode="eventual"))
    print("Immediately:   ", c.compare("student_102"), " <- temporarily different")
    time.sleep(4)
    print("After 4 s:     ", c.compare("student_102"), " <- converged")
    c.delay(1, 0)

    step("3. Crash the leader node3: heartbeats notice, Bully election picks node2")
    c.crash(3)
    time.sleep(timeout + 2)
    print_status(c)

    step("4. Strong write while node3 is down (policy=all) -> must be REJECTED")
    show(*c.put("student_103", "Ali", node=1, mode="strong"))

    step("5. Eventual write while node3 is down -> ACCEPTED, queued for node3")
    show(*c.put("student_104", "Zainab", node=1, mode="eventual"))
    print("Copies:", c.compare("student_104"))

    step("6. node3 comes back: recovery pulls what it missed, then it bullies back to leader")
    show(*c.recover(3))
    time.sleep(2)
    print_status(c)
    print("Copies:", c.compare("student_104"))

    step("7. Concurrent eventual writes to the same key on two nodes")
    c.put("course", "DS-from-node1", node=1, mode="eventual")
    c.put("course", "DS-from-node2", node=2, mode="eventual")
    print("Immediately:", c.compare("course"))
    time.sleep(2)
    print("Later:      ", c.compare("course"), " <- same winner everywhere (Lamport LWW)")

    step("8. Final state: identical digests mean identical replicas")
    print_status(c)


# --------------------------------------------------------------------- CLI
def main() -> None:
    if len(sys.argv) == 1:  # no command (e.g. VS Code's Run button): open the dashboard
        import dashboard
        return dashboard.main()

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def with_opts(p):
        p.add_argument("--node", type=int, default=1, help="node to send the request to")
        p.add_argument("--mode", choices=["strong", "eventual"], help="consistency mode")
        return p

    p = with_opts(sub.add_parser("put"))
    p.add_argument("key")
    p.add_argument("value")
    with_opts(sub.add_parser("get")).add_argument("key")
    with_opts(sub.add_parser("delete")).add_argument("key")
    sub.add_parser("compare").add_argument("key")
    sub.add_parser("status")
    sub.add_parser("crash").add_argument("node", type=int)
    sub.add_parser("recover").add_argument("node", type=int)
    d = sub.add_parser("delay")
    d.add_argument("node", type=int)
    d.add_argument("seconds", type=float)
    sub.add_parser("demo")
    sub.add_parser("mode", help="switch the whole cluster's default mode").add_argument(
        "mode", choices=["strong", "eventual"])
    a = ap.parse_args()

    c = KVClient()
    if a.cmd == "put":
        show(*c.put(a.key, a.value, a.node, a.mode))
    elif a.cmd == "get":
        show(*c.get(a.key, a.node, a.mode))
    elif a.cmd == "delete":
        show(*c.delete(a.key, a.node, a.mode))
    elif a.cmd == "compare":
        for n, v in c.compare(a.key).items():
            print(f"node{n}: {v}")
    elif a.cmd == "status":
        print_status(c)
    elif a.cmd == "crash":
        show(*c.crash(a.node))
    elif a.cmd == "recover":
        show(*c.recover(a.node))
    elif a.cmd == "delay":
        show(*c.delay(a.node, a.seconds))
    elif a.cmd == "demo":
        demo(c)
    elif a.cmd == "mode":
        for n in c.urls:
            code, body = c._req(n, "POST", "/admin/mode", json={"mode": a.mode})
            print(f"node{n}: " + (body.get("default_mode", "") if code == 200 else f"HTTP {code or 'ERR'}"))


if __name__ == "__main__":
    sys.exit(main())
