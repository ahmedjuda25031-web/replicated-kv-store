"""Node configuration, read from environment variables.

One code base serves every node; only the environment differs
(NODE_ID, PORT, PEERS, DATA_DIR). This replaces the original idea of
copying server.py into node1/, node2/, node3/.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _parse_peers(raw: str) -> dict[int, str]:
    """"2=http://localhost:8002,3=http://localhost:8003" -> {2: url, 3: url}"""
    peers: dict[int, str] = {}
    for part in filter(None, (p.strip() for p in raw.split(","))):
        node_id, url = part.split("=", 1)
        peers[int(node_id)] = url.rstrip("/")
    return peers


@dataclass
class Config:
    node_id: int
    port: int
    peers: dict[int, str]
    leader_id: int               # current leader; changed at runtime by the Bully election
    data_dir: str
    default_mode: str            # "strong" | "eventual"
    strong_write_policy: str     # "all" | "quorum"
    heartbeat_interval: float    # seconds between heartbeats a node sends
    failure_timeout: float       # silence after which a peer is FAILED
    retry_interval: float        # how often the outbox is retried
    anti_entropy_interval: float # how often a node pulls missed ops from peers
    rpc_timeout: float           # timeout for one node-to-node HTTP call
    replication_delay: float = 0.0  # artificial delay before async replication
    cluster_size: int = field(init=False)

    def __post_init__(self) -> None:
        self.cluster_size = len(self.peers) + 1

    @property
    def is_leader(self) -> bool:
        return self.node_id == self.leader_id

    @property
    def db_path(self) -> str:
        return os.path.join(self.data_dir, f"node{self.node_id}.db")

    @classmethod
    def from_env(cls) -> "Config":
        e = os.environ.get
        node_id = int(e("NODE_ID", "1"))
        peers = _parse_peers(e("PEERS", ""))
        return cls(
            node_id=node_id,
            port=int(e("PORT", "8001")),
            peers=peers,
            # Until the first election finishes, assume the Bully winner:
            # the highest ID in the cluster.
            leader_id=max([node_id, *peers]),
            data_dir=e("DATA_DIR", "data"),
            default_mode=e("DEFAULT_MODE", "strong"),
            strong_write_policy=e("STRONG_WRITE_POLICY", "all"),
            heartbeat_interval=float(e("HEARTBEAT_INTERVAL", "1.0")),
            failure_timeout=float(e("FAILURE_TIMEOUT", "3.0")),
            retry_interval=float(e("RETRY_INTERVAL", "2.0")),
            anti_entropy_interval=float(e("ANTI_ENTROPY_INTERVAL", "10.0")),
            rpc_timeout=float(e("RPC_TIMEOUT", "1.0")),
            replication_delay=float(e("REPLICATION_DELAY", "0")),
        )
