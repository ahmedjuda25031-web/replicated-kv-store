"""Shared state of one node: config, storage, clock, HTTP client, flags.

The managers (replication, consistency, failure detection, recovery) all
receive this object, so each one stays small and focused on one problem.
"""
from __future__ import annotations

import logging
import time
from typing import Any

import httpx

from .config import Config
from .storage import Op, Storage


class Node:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.id = config.node_id
        self.storage = Storage(config.db_path)
        self.http: httpx.AsyncClient | None = None
        # Fault injection: when True the node behaves as if it crashed
        # (rejects every request, sends no heartbeats, replicates nothing).
        self.crashed = False
        # Artificial delay added before async replication (eventual demo).
        self.replication_delay = config.replication_delay
        self.log = logging.getLogger(f"node{self.id}")
        # Filled in by server.py once the managers exist.
        self.detector: Any = None
        self.replication: Any = None
        self.recovery: Any = None
        self.consistency: Any = None
        self.election: Any = None

    # --------------------------------------------------------- lifecycle
    async def start(self) -> None:
        self.http = httpx.AsyncClient(timeout=self.config.rpc_timeout)

    async def stop(self) -> None:
        if self.http:
            await self.http.aclose()

    # ------------------------------------------------------ Lamport clock
    def tick(self) -> int:
        """Advance the Lamport clock for a new local event."""
        t = self.storage.get_meta("lamport") + 1
        self.storage.set_meta("lamport", t)
        return t

    # ---------------------------------------------------- op construction
    def new_op(self, op_type: str, key: str | None, value: str | None = None) -> Op:
        """Create an op with this node as origin and reserve its seq.

        The seq is persisted immediately so no other write on this node can
        take the same number, even while a strong write is waiting on peers.
        """
        seq = self.storage.get_meta("seq") + 1
        self.storage.set_meta("seq", seq)
        return {
            "origin": self.id,
            "seq": seq,
            "lamport": self.tick(),
            "type": op_type,
            "key": key,
            "value": value,
            "ts": time.time(),
        }

    # --------------------------------------------------------------- RPC
    def peer_url(self, peer: int) -> str:
        return self.config.peers[peer]

    def leader_url(self) -> str:
        return self.peer_url(self.config.leader_id)

    async def rpc(self, peer: int, method: str, path: str, **kwargs) -> httpx.Response:
        """One node-to-node HTTP call. Raises on network error or non-2xx."""
        assert self.http is not None
        resp = await self.http.request(method, self.peer_url(peer) + path, **kwargs)
        resp.raise_for_status()
        return resp

    def peer_status(self, peer: int) -> str:
        return self.detector.status(peer) if self.detector else "UNKNOWN"
