"""Recovery Manager: bring a node that was down back in sync.

Steps (matching the project description)
1. The node comes back (process restart, or POST /admin/recover).
2. It contacts its peers.
3. It tells each peer the last update it has from every origin:
   its "progress" map {origin: highest contiguous seq}.
4. The peer answers with every op it holds beyond that point.
5. The node applies them (idempotently, highest version wins).
6. Its digest now matches the others: it is in sync.

The same pull also runs periodically (anti-entropy), which repairs any
divergence that slipped through, e.g. an op whose origin crashed before
it could replicate it to everyone.
"""
from __future__ import annotations

import asyncio
import time

from .node import Node


class RecoveryManager:
    def __init__(self, node: Node) -> None:
        self.node = node
        self.state = "ACTIVE"
        self.last_recovery: dict | None = None

    async def sync_from(self, peer: int) -> int:
        """Pull and apply every op `peer` has that we are missing."""
        progress = self.node.storage.progress()
        resp = await self.node.rpc(
            peer, "POST", "/internal/sync",
            json={"progress": {str(k): v for k, v in progress.items()}},
        )
        applied = 0
        for op in resp.json()["ops"]:
            if self.node.storage.apply(op):
                applied += 1
        return applied

    async def recover(self, reason: str) -> dict:
        self.state = "RECOVERING"
        started = time.time()
        before = self.node.storage.progress()
        pulled: dict[int, int | str] = {}
        for peer in self.node.config.peers:
            try:
                pulled[peer] = await self.sync_from(peer)
            except Exception as exc:
                pulled[peer] = f"unreachable ({type(exc).__name__})"
        # Also push whatever we accepted that peers never got.
        for peer in self.node.config.peers:
            await self.node.replication.flush(peer)
        self.state = "ACTIVE"
        self.last_recovery = {
            "reason": reason,
            "time": started,
            "progress_before": before,
            "progress_after": self.node.storage.progress(),
            "ops_pulled_from": pulled,
            "duration_ms": round((time.time() - started) * 1000, 1),
        }
        self.node.log.warning("recovery (%s): %s", reason, pulled)
        return self.last_recovery

    async def on_peer_recovered(self, peer: int) -> None:
        """A peer came back: send it what it missed, and take what it has."""
        if self.node.crashed:
            return
        await self.node.replication.flush(peer)
        try:
            await self.sync_from(peer)
        except Exception:
            pass

    async def anti_entropy_loop(self) -> None:
        while True:
            await asyncio.sleep(self.node.config.anti_entropy_interval)
            if self.node.crashed:
                continue
            for peer in self.node.config.peers:
                if self.node.peer_status(peer) == "ACTIVE":
                    try:
                        await self.sync_from(peer)
                    except Exception:
                        pass
