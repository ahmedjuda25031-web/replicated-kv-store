"""Leader election with the Bully algorithm.

Rule: the live node with the highest ID is the leader.

Messages (HTTP, node to node)
    POST /election/election     {"node_id": i}  "I am starting an election."
                                A 200 reply is the OK ("I am bigger and alive,
                                stand down"); the receiver then starts its own.
    POST /election/coordinator  {"node_id": i}  "I am the new leader."

An election, run by node i
1. Send ELECTION to every node with a higher ID.
2. Nobody answers -> i is the highest live node. It first pulls every op it
   is missing from the others (so it holds every committed strong write),
   then makes itself leader and sends COORDINATOR to everyone.
3. Somebody answers -> a bigger node takes over. Wait for its COORDINATOR;
   if none arrives in time (it died meanwhile), start again.

When an election starts
* at startup and when a crashed node comes back: a returning node with a
  higher ID than the current leader "bullies" its way back to leadership;
* when the failure detector marks the current leader FAILED;
* when a node hears COORDINATOR from a lower node (it is bigger, so it
  takes over), or sees a peer with a higher ID than the leader come back.

Known weakness (classic Bully): it trusts the failure detector. If the
leader is only slow or cut off (network partition), two nodes can each
believe they are leader for a while. Strong writes stay safe under
STRONG_WRITE_POLICY=all, because every write still needs every replica.
"""
from __future__ import annotations

import asyncio
import time

from .node import Node


class BullyElection:
    def __init__(self, node: Node) -> None:
        self.node = node
        self.running = False
        self.elections = 0                 # how many this node started
        self.events: list[dict] = []       # small history shown in /status
        self._coordinator = asyncio.Event()

    @property
    def leader(self) -> int:
        return self.node.config.leader_id

    @property
    def coordinator_timeout(self) -> float:
        # Long enough for a bigger node to run its own election and catch up.
        return max(3.0, 4 * self.node.config.rpc_timeout + 1)

    def _record(self, text: str) -> None:
        self.events.append({"time": time.time(), "event": text})
        del self.events[:-20]
        self.node.log.warning("election: %s", text)

    def _set_leader(self, leader: int, why: str) -> None:
        if leader != self.node.config.leader_id:
            self._record(f"leader node{self.node.config.leader_id} -> node{leader} ({why})")
        self.node.config.leader_id = leader

    # ----------------------------------------------------------- running
    async def start(self, reason: str) -> None:
        """Run an election unless one is already running on this node."""
        if self.running or self.node.crashed:
            return
        self.running = True
        try:
            while not self.node.crashed:
                self.elections += 1
                self._coordinator.clear()
                higher = sorted(p for p in self.node.config.peers if p > self.node.id)
                self._record(f"ELECTION started ({reason}); asking {['node%d' % p for p in higher] or 'nobody'}")
                answers = await asyncio.gather(*(self._send(p, "/election/election") for p in higher))
                alive = [p for p, ok in zip(higher, answers) if ok]
                if not alive:
                    await self._become_leader()
                    return
                self._record(f"OK from {['node%d' % p for p in alive]}; waiting for COORDINATOR")
                reason = await self._wait_for_coordinator(alive)
                if reason is None:
                    return
        finally:
            self.running = False

    async def _wait_for_coordinator(self, bigger: list[int]) -> str | None:
        """None once a COORDINATOR arrives; otherwise why we must re-elect."""
        deadline = asyncio.get_running_loop().time() + self.coordinator_timeout
        while asyncio.get_running_loop().time() < deadline:
            if self._coordinator.is_set():
                return None
            if all(self.node.peer_status(p) == "FAILED" for p in bigger):
                return "the bigger nodes failed while we waited"
            await asyncio.sleep(0.1)
        return "no COORDINATOR arrived"

    async def _become_leader(self) -> None:
        # Catch up first: a committed strong write may exist on a peer only.
        await self.node.recovery.recover("elected leader")
        self._set_leader(self.node.id, "won the election")
        await asyncio.gather(*(self._send(p, "/election/coordinator") for p in self.node.config.peers))
        self._record("COORDINATOR sent: I am the leader")

    async def _send(self, peer: int, path: str) -> bool:
        try:
            await self.node.rpc(peer, "POST", path, json={"node_id": self.node.id})
            return True
        except Exception:
            return False  # down, crashed (503) or too slow: no answer

    # ------------------------------------------------- receiving messages
    def on_election(self, sender: int) -> None:
        """A lower node is electing: our 200 reply is the OK; now we run one.
        If we already are the leader, just tell it so again."""
        if self.leader == self.node.id and not self.running:
            asyncio.create_task(self._send(sender, "/election/coordinator"))
        else:
            asyncio.create_task(self.start(f"ELECTION from node{sender}"))

    def on_coordinator(self, sender: int) -> None:
        if sender < self.node.id:
            # A smaller node claims leadership while we are alive: bully it.
            asyncio.create_task(self.start(f"COORDINATOR from smaller node{sender}"))
            return
        self._set_leader(sender, "COORDINATOR received")
        self._coordinator.set()

    # ------------------------------------------- failure detector hooks
    def on_peer_failed(self, peer: int) -> None:
        if peer == self.leader:
            asyncio.create_task(self.start(f"leader node{peer} failed"))

    def on_peer_recovered(self, peer: int) -> None:
        if peer > self.leader:
            asyncio.create_task(self.start(f"node{peer} (higher than leader) is back"))

    def status(self) -> dict:
        return {
            "algorithm": "bully",
            "leader": self.leader,
            "running": self.running,
            "elections_started": self.elections,
            "events": self.events[-6:],
        }
