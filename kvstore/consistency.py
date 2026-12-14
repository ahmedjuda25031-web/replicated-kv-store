"""Consistency Manager: decides when a write counts as successful and
where a read is served from.

STRONG consistency (primary-backup + two-phase commit)
------------------------------------------------------
Sending a write to three databases and waiting for replies is NOT enough
for strong consistency: two clients writing the same key on two different
nodes at the same time could be applied in different orders on different
replicas. So in strong mode:

1. One node is the leader: the highest live ID, chosen by the Bully
   election (election.py). Every strong write and every strong read goes
   through it; followers forward to it. One leader means one order of
   writes. A forwarded request is never forwarded again, so two nodes that
   briefly disagree about the leader during an election cannot loop.
2. The leader serialises strong writes with a lock and gives each one a
   sequence number.
3. Phase 1 - PREPARE: the leader sends the op to the followers, which
   stage it (not yet visible).
4. If enough followers acknowledged (all of them, or a majority if
   STRONG_WRITE_POLICY=quorum), phase 2 - COMMIT: the leader applies it,
   tells followers to apply it, then answers the client "success".
   Otherwise ABORT: the followers discard the staged op and the client
   gets HTTP 503. A rejected write is never visible anywhere.
5. Strong reads are answered by the leader, which has every committed write.

Trade-off (CAP): while the leader is down and no new one is elected yet,
or (policy=all) while any node is down, strong writes are refused.
Consistency is chosen over availability.

EVENTUAL consistency (multi-leader, asynchronous)
-------------------------------------------------
Any node accepts the write, applies it locally and answers immediately.
Replication happens in the background. Replicas may differ for a while,
but every op carries a Lamport version (lamport, origin) and every node
keeps the highest version, so all replicas converge to the same value.
Reads are answered by the local node and may be stale.
"""
from __future__ import annotations

import asyncio

import httpx

from .node import Node
from .storage import Op


class ConsistencyError(Exception):
    def __init__(self, status_code: int, detail: dict | str) -> None:
        super().__init__(str(detail))
        self.status_code = status_code
        self.detail = detail


MODES = ("strong", "eventual")
FORWARDED_HEADER = "X-KV-Forwarded-By"


class ConsistencyManager:
    def __init__(self, node: Node) -> None:
        self.node = node
        self.write_lock = asyncio.Lock()  # serialises strong writes on the leader

    def resolve_mode(self, mode: str | None) -> str:
        mode = (mode or self.node.config.default_mode).lower()
        if mode not in MODES:
            raise ConsistencyError(400, f"mode must be one of {MODES}")
        return mode

    @property
    def required_acks(self) -> int:
        """Replicas (leader included) that must hold a strong write."""
        n = self.node.config.cluster_size
        return n if self.node.config.strong_write_policy == "all" else n // 2 + 1

    # ============================================================= writes
    async def write(self, op_type: str, key: str, value: str | None, mode: str | None,
                    forwarded: bool = False) -> dict:
        mode = self.resolve_mode(mode)
        if mode == "eventual":
            return self._write_eventual(op_type, key, value)
        if not self.node.config.is_leader:
            self._refuse_if_forwarded(forwarded)
            return await self._forward_to_leader(op_type, key, value)
        return await self._write_strong(op_type, key, value)

    def _write_eventual(self, op_type: str, key: str, value: str | None) -> dict:
        op = self.node.new_op(op_type, key, value)
        self.node.storage.apply(op)
        self.node.replication.replicate_async(op)
        return {
            "status": "ok",
            "mode": "eventual",
            "accepted_by": self.node.id,
            "version": [op["lamport"], op["origin"]],
            "replication": "in progress (asynchronous)",
        }

    async def _write_strong(self, op_type: str, key: str, value: str | None) -> dict:
        node, peers = self.node, list(self.node.config.peers)
        async with self.write_lock:
            # Fast fail: the detector already knows too many peers are down.
            alive = [p for p in peers if node.peer_status(p) == "ACTIVE"]
            if 1 + len(alive) < self.required_acks:
                raise ConsistencyError(503, {
                    "error": "write rejected: not enough replicas available",
                    "required_acks": self.required_acks,
                    "available": 1 + len(alive),
                    "peer_status": {p: node.peer_status(p) for p in peers},
                })

            op = node.new_op(op_type, key, value)

            # ---- phase 1: PREPARE
            results = await asyncio.gather(*(self._call(p, "/internal/prepare", op) for p in peers))
            prepared = [p for p, ok in zip(peers, results) if ok]

            if 1 + len(prepared) < self.required_acks:
                await asyncio.gather(*(self._call(p, "/internal/abort", op) for p in prepared))
                # Fill the reserved seq with a noop so the sequence has no gap.
                noop = {**op, "type": "noop", "key": None, "value": None}
                node.storage.apply(noop)
                node.replication.replicate_async(noop)
                raise ConsistencyError(503, {
                    "error": "write rejected: replicas did not acknowledge",
                    "required_acks": self.required_acks,
                    "acks": 1 + len(prepared),
                    "failed_peers": [p for p in peers if p not in prepared],
                })

            # ---- phase 2: COMMIT
            node.storage.apply(op)
            results = await asyncio.gather(*(self._call(p, "/internal/commit", op) for p in prepared))
            committed = [p for p, ok in zip(prepared, results) if ok]
            # Anyone who missed it (quorum policy, or lost COMMIT) gets it via the outbox.
            for p in peers:
                if p not in committed:
                    node.storage.outbox_add(p, op)

            return {
                "status": "ok",
                "mode": "strong",
                "leader": node.id,
                "version": [op["lamport"], op["origin"]],
                "committed_on": sorted([node.id, *committed]),
                "policy": node.config.strong_write_policy,
            }

    async def _call(self, peer: int, path: str, op: Op) -> bool:
        if self.node.peer_status(peer) == "FAILED":
            return False
        try:
            await self.node.rpc(peer, "POST", path, json={"op": op})
            return True
        except Exception:
            return False

    async def _forward_to_leader(self, op_type: str, key: str, value: str | None) -> dict:
        method = "PUT" if op_type == "put" else "DELETE"
        body = {"value": value, "mode": "strong"} if op_type == "put" else None
        params = None if op_type == "put" else {"mode": "strong"}
        return await self._leader_request(method, f"/kv/{key}", json=body, params=params)

    def _refuse_if_forwarded(self, forwarded: bool) -> None:
        if forwarded:
            raise ConsistencyError(503, {
                "error": f"node{self.node.id} is not the leader (it thinks node{self.node.config.leader_id} is); "
                         "leader election in progress, retry shortly"})

    async def _leader_request(self, method: str, path: str, **kwargs) -> dict:
        leader = self.node.config.leader_id
        if self.node.peer_status(leader) == "FAILED":
            raise ConsistencyError(503, {"error": f"leader node{leader} is down; "
                                                  "strong operations unavailable until a new leader is elected"})
        try:
            resp = await self.node.rpc(leader, method, path, headers={FORWARDED_HEADER: str(self.node.id)},
                                       **kwargs)
        except httpx.HTTPStatusError as exc:
            try:
                detail = exc.response.json().get("detail", exc.response.text)
            except ValueError:
                detail = exc.response.text
            raise ConsistencyError(exc.response.status_code, detail)
        except httpx.HTTPError:
            raise ConsistencyError(503, {"error": f"leader node{leader} unreachable; strong operations unavailable"})
        data = resp.json()
        data["forwarded_by"] = self.node.id
        return data

    # ============================================================== reads
    async def read(self, key: str, mode: str | None, forwarded: bool = False) -> dict:
        mode = self.resolve_mode(mode)
        if mode == "strong" and not self.node.config.is_leader:
            self._refuse_if_forwarded(forwarded)
            return await self._leader_request("GET", f"/kv/{key}", params={"mode": "strong"})
        row = self.node.storage.get(key)
        if row is None or row["deleted"]:
            raise ConsistencyError(404, {"error": "key not found", "key": key,
                                         "served_by": self.node.id, "mode": mode})
        return {
            "key": key,
            "value": row["value"],
            "version": [row["lamport"], row["origin"]],
            "served_by": self.node.id,
            "mode": mode,
        }

    # =========================================== follower side of 2PC
    def on_prepare(self, op: Op) -> None:
        self.node.storage.stage(op)

    def on_commit(self, op: Op) -> None:
        self.node.storage.apply(op)
        self.node.storage.unstage(op["origin"], op["seq"])

    def on_abort(self, op: Op) -> None:
        self.node.storage.unstage(op["origin"], op["seq"])
