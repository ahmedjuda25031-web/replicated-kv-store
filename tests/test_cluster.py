"""Integration tests: start a real 3-process cluster and check each
distributed-systems property from the project description.

    python -m pytest -v
"""
from __future__ import annotations

import os
import sys
import threading
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "client")]

from client import KVClient  # noqa: E402
from kvstore.cluster import node_urls, start_node, wait_ready  # noqa: E402

BASE_PORT = 18001
FAST = {
    "HEARTBEAT_INTERVAL": "0.3",
    "FAILURE_TIMEOUT": "1.0",
    "RETRY_INTERVAL": "0.5",
    "ANTI_ENTROPY_INTERVAL": "3",
    "RPC_TIMEOUT": "1.0",
    "DEFAULT_MODE": "strong",
}


def wait_until(cond, timeout=8.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def make_cluster(tmp_path_factory, base_port, env):
    data = str(tmp_path_factory.mktemp("data"))
    procs = {i: start_node(i, base_port, data, extra_env=env, log_dir=data) for i in (1, 2, 3)}
    urls = node_urls(base_port)
    wait_ready(urls)
    c = KVClient(urls)
    assert wait_leader(c, 3, timeout=15), "startup Bully election did not settle on node3"
    return procs, urls, data


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    procs, urls, data = make_cluster(tmp_path_factory, BASE_PORT, FAST)
    c = KVClient(urls)
    c.data_dir = data
    c.procs = procs
    yield c
    for p in procs.values():
        p.terminate()
        p.wait()


def peer_status(c, observer, peer):
    code, s = c.status(observer)
    return s["peers"].get(f"node{peer}") if code == 200 else None


def leader_seen_by(c, observer):
    code, s = c.status(observer)
    return s.get("leader") if code == 200 else None


def wait_leader(c, expected, nodes=(1, 2, 3), timeout=12.0):
    """Wait until every listed node agrees that `expected` is the leader."""
    return wait_until(lambda: all(leader_seen_by(c, n) == expected for n in nodes), timeout=timeout)


def converged(c):
    digests = {c.status(n)[1].get("digest") for n in c.urls}
    return len(digests) == 1


# ----------------------------------------------------------------- basics
def test_write_and_read(cluster):
    code, body = cluster.put("student_101", "Ahmed", node=1)
    assert code == 200, body
    code, body = cluster.get("student_101", node=1)
    assert code == 200 and body["value"] == "Ahmed"


def test_read_from_any_node_after_replication(cluster):
    cluster.put("r1", "v1", node=2, mode="eventual")
    assert wait_until(lambda: cluster.compare("r1") == {1: "v1", 2: "v1", 3: "v1"})


def test_delete_is_replicated(cluster):
    cluster.put("tmp", "x", node=1, mode="strong")
    code, _ = cluster.delete("tmp", node=3, mode="strong")
    assert code == 200
    assert all(v == "<404>" for v in cluster.compare("tmp").values())


# ---------------------------------------------------------- consistency
def test_strong_write_visible_everywhere_on_success(cluster):
    code, body = cluster.put("strong_k", "S1", node=3, mode="strong")  # forwarded to leader
    assert code == 200, body
    assert body["committed_on"] == [1, 2, 3]
    # No waiting: every replica already holds the value when success returns.
    assert cluster.compare("strong_k") == {1: "S1", 2: "S1", 3: "S1"}


def test_strong_read_goes_through_leader(cluster):
    cluster.put("sr", "A", node=1, mode="strong")
    code, body = cluster.get("sr", node=2, mode="strong")
    assert code == 200 and body["served_by"] == 3 and body["forwarded_by"] == 2


def test_eventual_temporary_divergence_then_convergence(cluster):
    cluster.delay(1, 2.0)
    try:
        code, body = cluster.put("ev_k", "E1", node=1, mode="eventual")
        assert code == 200 and body["mode"] == "eventual"
        snapshot = cluster.compare("ev_k")
        assert snapshot[1] == "E1"
        assert snapshot[2] == "<404>" and snapshot[3] == "<404>"  # not there yet
        assert wait_until(lambda: cluster.compare("ev_k") == {1: "E1", 2: "E1", 3: "E1"})
    finally:
        cluster.delay(1, 0)


# ------------------------------------------------- failure and recovery
def test_failure_detection(cluster):
    cluster.crash(3)
    try:
        assert wait_until(lambda: peer_status(cluster, 1, 3) == "FAILED")
        assert wait_until(lambda: peer_status(cluster, 2, 3) == "FAILED")
        assert peer_status(cluster, 1, 2) == "ACTIVE"
    finally:
        cluster.recover(3)
    assert wait_until(lambda: peer_status(cluster, 1, 3) == "ACTIVE")
    assert wait_leader(cluster, 3)


def test_strong_rejected_eventual_accepted_when_node_down_then_recovery(cluster):
    cluster.crash(3)
    assert wait_until(lambda: peer_status(cluster, 1, 3) == "FAILED")

    code, body = cluster.put("down_strong", "X", node=1, mode="strong")
    assert code == 503, body
    # A rejected strong write is visible nowhere.
    assert cluster.get("down_strong", node=1, mode="eventual")[0] == 404
    assert cluster.get("down_strong", node=2, mode="eventual")[0] == 404

    code, body = cluster.put("down_eventual", "Y", node=1, mode="eventual")
    assert code == 200
    assert wait_until(lambda: cluster.get("down_eventual", node=2, mode="eventual")[0] == 200)
    assert cluster.status(1)[1]["outbox"].get("3", 0) >= 1  # queued for node3

    code, body = cluster.recover(3)
    assert code == 200
    assert cluster.get("down_eventual", node=3, mode="eventual")[1]["value"] == "Y"
    assert wait_until(lambda: converged(cluster))
    assert wait_leader(cluster, 3)


def test_bully_elects_new_leader_when_leader_crashes(cluster):
    """Leader node3 crashes -> node2 (highest live ID) wins the Bully election.
    node3 comes back -> it bullies its way back to leadership."""
    assert leader_seen_by(cluster, 1) == 3
    assert cluster.put("bk", "before", node=1, mode="strong")[0] == 200
    cluster.crash(3)
    try:
        assert wait_leader(cluster, 2, nodes=(1, 2))
        code, body = cluster.get("bk", node=1, mode="strong")  # strong reads work again
        assert code == 200 and body["served_by"] == 2
        # policy=all still needs all 3 replicas for a strong write:
        assert cluster.put("ld", "a", node=1, mode="strong")[0] == 503
        assert cluster.put("ld", "b", node=1, mode="eventual")[0] == 200
        _, s = cluster.status(2)
        assert s["role"] == "leader" and s["election"]["elections_started"] >= 1
    finally:
        cluster.recover(3)
    assert wait_leader(cluster, 3)
    assert wait_until(lambda: cluster.compare("ld") == {1: "b", 2: "b", 3: "b"})


def test_follower_crash_does_not_change_leader(cluster):
    cluster.crash(1)
    try:
        assert wait_until(lambda: peer_status(cluster, 3, 1) == "FAILED")
        time.sleep(1)
        assert leader_seen_by(cluster, 2) == 3 and leader_seen_by(cluster, 3) == 3
    finally:
        cluster.recover(1)
    assert wait_leader(cluster, 3)


def test_process_restart_recovers_from_disk_and_peers(cluster):
    """Real crash: kill node2's process, write meanwhile, restart it."""
    cluster.procs[2].kill()
    cluster.procs[2].wait()
    assert wait_until(lambda: peer_status(cluster, 1, 2) == "FAILED")
    cluster.put("while_dead", "Z", node=1, mode="eventual")
    cluster.procs[2] = start_node(2, BASE_PORT, cluster.data_dir, extra_env=FAST, log_dir=cluster.data_dir)
    wait_ready({2: cluster.urls[2]})
    assert wait_until(lambda: cluster.get("while_dead", node=2, mode="eventual")[0] == 200)
    assert cluster.get("student_101", node=2, mode="eventual")[1]["value"] == "Ahmed"  # from disk
    assert wait_until(lambda: converged(cluster))
    assert wait_leader(cluster, 3)


# ------------------------------------------------------------ concurrency
def test_concurrent_eventual_writes_converge(cluster):
    def w(n):
        for i in range(10):
            cluster.put("hot", f"n{n}-{i}", node=n, mode="eventual")

    ts = [threading.Thread(target=w, args=(n,)) for n in (1, 2, 3)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert wait_until(lambda: len(set(cluster.compare("hot").values())) == 1, timeout=10)
    assert wait_until(lambda: converged(cluster))


def test_concurrent_strong_writes_are_serialised(cluster):
    results = []

    def w(n):
        for i in range(5):
            results.append(cluster.put("ctr", f"n{n}-{i}", node=n, mode="strong"))

    ts = [threading.Thread(target=w, args=(n,)) for n in (1, 2, 3)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert all(code == 200 for code, _ in results), results
    versions = [tuple(b["version"]) for _, b in results]
    assert len(set(versions)) == len(versions)  # each write got its own slot
    # Replicas agree immediately, and the final value is the latest committed write.
    latest = max(results, key=lambda r: tuple(r[1]["version"]))
    snap = cluster.compare("ctr")
    assert len(set(snap.values())) == 1
    assert cluster.get("ctr", node=1, mode="strong")[1]["version"] == latest[1]["version"]


# ------------------------------------------------- dashboard and mode switch
def test_tkinter_dashboard_shows_live_cluster(cluster, monkeypatch):
    """Open the pure-Python dashboard (hidden window) and check it renders all nodes."""
    import tkinter as tk
    import dashboard  # client/ is already on sys.path

    monkeypatch.setenv("KV_NODES", ",".join(f"{i}={u}" for i, u in cluster.urls.items()))
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("no display for Tkinter")
    root.withdraw()
    try:
        app = dashboard.Dashboard(root)
        deadline = time.time() + 8
        while time.time() < deadline and "replicas identical" not in app.summary.cget("text"):
            root.update()
            time.sleep(0.05)
        assert "3/3 nodes up" in app.summary.cget("text")
        assert all(c.state.cget("text") == "ACTIVE" for c in app.cards.values())
        assert app.cards[3].role.cget("text") == "leader"
        assert "leader: node3" in app.summary.cget("text")
    finally:
        root.destroy()


def test_mode_switch_changes_default_mode(cluster):
    try:
        for n in cluster.urls:
            code, body = cluster._req(n, "POST", "/admin/mode", json={"mode": "eventual"})
            assert code == 200 and body["default_mode"] == "eventual"
        code, body = cluster.put("sw", "1", node=2)  # no mode given
        assert code == 200 and body["mode"] == "eventual"
        assert cluster._req(1, "POST", "/admin/mode", json={"mode": "bogus"})[0] == 400
    finally:
        for n in cluster.urls:
            cluster._req(n, "POST", "/admin/mode", json={"mode": "strong"})
    code, body = cluster.put("sw", "2", node=2)
    assert code == 200 and body["mode"] == "strong"


# ----------------------------------------------------------- quorum policy
@pytest.fixture(scope="module")
def quorum_cluster(tmp_path_factory):
    procs, urls, _ = make_cluster(tmp_path_factory, BASE_PORT + 10, {**FAST, "STRONG_WRITE_POLICY": "quorum"})
    yield KVClient(urls)
    for p in procs.values():
        p.terminate()
        p.wait()


def test_quorum_policy_tolerates_one_failure(quorum_cluster):
    """Quorum + Bully: losing the leader costs only an election, then strong
    writes continue on the 2 remaining nodes."""
    c = quorum_cluster
    c.crash(3)                                   # the leader
    assert wait_leader(c, 2, nodes=(1, 2))       # Bully: node2 takes over
    code, body = c.put("q", "ok", node=1, mode="strong")
    assert code == 200 and body["committed_on"] == [1, 2] and body["leader"] == 2
    c.crash(2)                                   # the new leader
    assert wait_leader(c, 1, nodes=(1,))
    assert c.put("q", "no", node=1, mode="strong")[0] == 503  # 1 of 3 is not a majority
    c.recover(2)
    c.recover(3)
    assert wait_leader(c, 3)                     # highest node is back in charge
    assert wait_until(lambda: c.compare("q") == {1: "ok", 2: "ok", 3: "ok"})
    assert c.get("q", node=1, mode="strong")[1]["served_by"] == 3
