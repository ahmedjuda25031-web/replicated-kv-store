"""Failure Detector based on heartbeats.

Every node sends POST /heartbeat to each peer every HEARTBEAT_INTERVAL
seconds. Each node records when it last heard from each peer. If a peer
has been silent for longer than FAILURE_TIMEOUT it is marked FAILED.
When a heartbeat arrives from a FAILED peer it is marked ACTIVE again and
the recovery callback runs (flush the outbox to it, exchange missed ops).

Note: in an asynchronous network a timeout can't distinguish "crashed"
from "slow". The detector can be wrong (a slow node is suspected). That is
fine here: being wrongly marked FAILED only makes strong writes refuse
earlier, it never makes data inconsistent.
"""
from __future__ import annotations

import asyncio
import time
from typing import Awaitable, Callable

from .node import Node


class FailureDetector:
    def __init__(self, node: Node, on_peer_recovered: Callable[[int], Awaitable[None]]) -> None:
        self.node = node
        self.on_peer_recovered = on_peer_recovered
        now = time.monotonic()
        # Peers get one timeout of grace at start-up before being suspected.
        self.last_seen: dict[int, float] = {p: now for p in node.config.peers}
        self._status: dict[int, str] = {p: "ACTIVE" for p in node.config.peers}
        self.events: list[dict] = []  # small history shown in /status

    def status(self, peer: int) -> str:
        return self._status.get(peer, "UNKNOWN")

    def all_status(self) -> dict[int, str]:
        return dict(self._status)

    def _set(self, peer: int, new: str) -> None:
        old = self._status.get(peer)
        if old == new:
            return
        self._status[peer] = new
        self.events.append({"time": time.time(), "peer": peer, "from": old, "to": new})
        del self.events[:-20]
        self.node.log.warning("node%s: %s -> %s", peer, old, new)
        if new == "ACTIVE" and old == "FAILED":
            asyncio.create_task(self.on_peer_recovered(peer))
        election = self.node.election
        if election and not self.node.crashed:
            if new == "FAILED":
                election.on_peer_failed(peer)       # leader gone -> Bully election
            elif old == "FAILED":
                election.on_peer_recovered(peer)    # a bigger node is back

    # ------------------------------------------------------ receiving side
    def heartbeat_received(self, peer: int) -> None:
        if peer in self.last_seen:
            self.last_seen[peer] = time.monotonic()
            self._set(peer, "ACTIVE")

    # -------------------------------------------------------- loops
    async def send_loop(self) -> None:
        while True:
            if not self.node.crashed:
                await asyncio.gather(*(self._beat(p) for p in self.node.config.peers))
            await asyncio.sleep(self.node.config.heartbeat_interval)

    async def _beat(self, peer: int) -> None:
        try:
            await self.node.rpc(peer, "POST", "/heartbeat", json={"node_id": self.node.id})
        except Exception:
            pass  # silence is exactly what the peer's detector measures

    async def check_loop(self) -> None:
        while True:
            await asyncio.sleep(self.node.config.heartbeat_interval / 2)
            now = time.monotonic()
            for peer, seen in self.last_seen.items():
                if now - seen > self.node.config.failure_timeout:
                    self._set(peer, "FAILED")
