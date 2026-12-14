"""Replication Manager: moves operations from one node to the others.

Problem it solves: a write lands on one node; the other replicas must
receive it even if the network is slow or a peer is down.

How
---
* Before trying to send, the op is written to the persistent `outbox`
  for every peer. Only a successful acknowledgement removes it.
  So a failure (timeout, refused connection, peer crashed) never loses
  the update: it simply stays in the outbox.
* A background loop retries the outbox every RETRY_INTERVAL seconds.
* Receiving is idempotent (ops are keyed by (origin, seq)), so sending
  the same op twice is harmless. That makes "retry until acked" safe.
"""
from __future__ import annotations

import asyncio

from .node import Node
from .storage import Op


class ReplicationManager:
    def __init__(self, node: Node) -> None:
        self.node = node
        self.stats = {"sent": 0, "failed": 0, "retried": 0}

    # ---------------------------------------------------- async (eventual)
    def replicate_async(self, op: Op) -> None:
        """Queue op for every peer and start delivering it in the background."""
        for peer in self.node.config.peers:
            self.node.storage.outbox_add(peer, op)
        for peer in self.node.config.peers:
            asyncio.create_task(self.send(peer, op))

    async def send(self, peer: int, op: Op) -> bool:
        """Send one op to one peer; on success drop it from the outbox."""
        # A simulated slow link delays every outgoing copy, retries included.
        if self.node.replication_delay:
            await asyncio.sleep(self.node.replication_delay)
        if self.node.crashed:
            return False
        try:
            await self.node.rpc(peer, "POST", "/internal/replicate", json={"op": op})
        except Exception as exc:  # network error, timeout, 5xx
            self.stats["failed"] += 1
            self.node.log.info("replicate %s:%s -> node%s failed (%s); kept in outbox",
                               op["origin"], op["seq"], peer, type(exc).__name__)
            self.node.storage.outbox_add(peer, op)
            return False
        self.stats["sent"] += 1
        self.node.storage.outbox_remove(peer, op)
        return True

    # ------------------------------------------------------------ retries
    async def flush(self, peer: int) -> int:
        """Retry everything queued for `peer`, in order. Stops at first failure."""
        delivered = 0
        for op in self.node.storage.outbox_for(peer):
            self.stats["retried"] += 1
            if not await self.send(peer, op):
                break
            delivered += 1
        return delivered

    async def retry_loop(self) -> None:
        while True:
            await asyncio.sleep(self.node.config.retry_interval)
            if self.node.crashed:
                continue
            for peer in self.node.config.peers:
                # Don't hammer a peer the failure detector says is down;
                # it will be flushed as soon as it comes back.
                if self.node.peer_status(peer) == "ACTIVE":
                    await self.flush(peer)

    # ------------------------------------------------------------ receive
    def receive(self, op: Op) -> bool:
        """Apply an op that came from a peer. Returns True if it was new."""
        return self.node.storage.apply(op)
