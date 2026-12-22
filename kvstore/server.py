"""FastAPI server for one node. Run with:  uvicorn kvstore.server:app

Client API          PUT/GET/DELETE /kv/{key}, GET /kv, GET /status
Node-to-node API    POST /heartbeat, /internal/replicate, /internal/prepare,
                    /internal/commit, /internal/abort, /internal/sync
Fault injection     POST /admin/crash, /admin/recover, /admin/delay
Mode switch         POST /admin/mode
Leader election     POST /election/election, /election/coordinator (Bully)
The dashboard (client/dashboard.py) is a Tkinter app that uses this same API.
"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

if __name__ == "__main__" and not __package__:
    # Run directly (python kvstore/server.py or the editor's Run button):
    # make the relative imports below resolve against the kvstore package.
    import os
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    __package__ = "kvstore"

from .config import Config
from .consistency import FORWARDED_HEADER, ConsistencyError, ConsistencyManager
from .election import BullyElection
from .heartbeat import FailureDetector
from .node import Node
from .recovery import RecoveryManager
from .replication import ReplicationManager

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # don't log every heartbeat

config = Config.from_env()
node = Node(config)
node.replication = ReplicationManager(node)
node.recovery = RecoveryManager(node)
node.detector = FailureDetector(node, node.recovery.on_peer_recovered)
node.consistency = ConsistencyManager(node)
node.election = BullyElection(node)


async def rejoin(reason: str) -> dict:
    """Catch up with the peers, then hold a Bully election (a returning
    node with a higher ID than the current leader takes over)."""
    result = await node.recovery.recover(reason)
    asyncio.create_task(node.election.start(reason))
    return result


@asynccontextmanager
async def lifespan(_: FastAPI):
    await node.start()
    tasks = [
        asyncio.create_task(node.detector.send_loop()),
        asyncio.create_task(node.detector.check_loop()),
        asyncio.create_task(node.replication.retry_loop()),
        asyncio.create_task(node.recovery.anti_entropy_loop()),
    ]
    # A (re)started node first catches up with whatever it missed.
    asyncio.create_task(rejoin("startup"))
    yield
    for t in tasks:
        t.cancel()
    await node.stop()


app = FastAPI(title=f"KV node {config.node_id}", lifespan=lifespan)


@app.middleware("http")
async def simulated_crash(request: Request, call_next):
    """While 'crashed', the node answers nothing except /admin (so it can be revived)."""
    if node.crashed and not request.url.path.startswith("/admin"):
        return JSONResponse({"detail": f"node{node.id} is down (simulated crash)"}, status_code=503)
    return await call_next(request)


@app.exception_handler(ConsistencyError)
async def consistency_error(_: Request, exc: ConsistencyError):
    return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)


# ============================================================ client API
class PutBody(BaseModel):
    value: str
    mode: str | None = None


def forwarded(request: Request) -> bool:
    return FORWARDED_HEADER in request.headers


@app.put("/kv/{key}")
async def put(key: str, body: PutBody, request: Request):
    return await node.consistency.write("put", key, body.value, body.mode, forwarded(request))


@app.get("/kv/{key}")
async def get(key: str, request: Request, mode: str | None = None):
    return await node.consistency.read(key, mode, forwarded(request))


@app.delete("/kv/{key}")
async def delete(key: str, request: Request, mode: str | None = None):
    return await node.consistency.write("delete", key, None, mode, forwarded(request))


@app.get("/kv")
async def all_items():
    return {"node": node.id, "items": node.storage.items()}


@app.get("/status")
async def status():
    return {
        "node": node.id,
        "role": "leader" if config.is_leader else "follower",
        "leader": config.leader_id,
        "election": node.election.status(),
        "state": node.recovery.state,
        "default_mode": config.default_mode,
        "strong_write_policy": config.strong_write_policy,
        "peers": {f"node{p}": s for p, s in node.detector.all_status().items()},
        "progress": node.storage.progress(),
        "ops": node.storage.op_count(),
        "digest": node.storage.digest(),
        "outbox": node.storage.outbox_size(),
        "pending_prepared": node.storage.pending_count(),
        "replication_stats": node.replication.stats,
        "replication_delay": node.replication_delay,
        "detector_events": node.detector.events[-5:],
        "last_recovery": node.recovery.last_recovery,
    }


# ====================================================== node-to-node API
class HeartbeatBody(BaseModel):
    node_id: int


class OpBody(BaseModel):
    op: dict


class SyncBody(BaseModel):
    progress: dict[str, int]


@app.post("/heartbeat")
async def heartbeat(body: HeartbeatBody):
    node.detector.heartbeat_received(body.node_id)
    return {"ok": True, "node": node.id}


@app.post("/election/election")
async def election_message(body: HeartbeatBody):
    node.detector.heartbeat_received(body.node_id)  # any message proves the sender is alive
    node.election.on_election(body.node_id)
    return {"ok": True, "node": node.id}  # this reply is the Bully "OK"


@app.post("/election/coordinator")
async def coordinator_message(body: HeartbeatBody):
    node.detector.heartbeat_received(body.node_id)
    node.election.on_coordinator(body.node_id)
    return {"ok": True, "node": node.id, "leader": config.leader_id}


@app.post("/internal/replicate")
async def replicate(body: OpBody):
    return {"ok": True, "new": node.replication.receive(body.op)}


@app.post("/internal/prepare")
async def prepare(body: OpBody):
    node.consistency.on_prepare(body.op)
    return {"ok": True}


@app.post("/internal/commit")
async def commit(body: OpBody):
    node.consistency.on_commit(body.op)
    return {"ok": True}


@app.post("/internal/abort")
async def abort(body: OpBody):
    node.consistency.on_abort(body.op)
    return {"ok": True}


@app.post("/internal/sync")
async def sync(body: SyncBody):
    # A slow link is slow for sync traffic too.
    if node.replication_delay:
        await asyncio.sleep(node.replication_delay)
    progress = {int(k): v for k, v in body.progress.items()}
    return {"node": node.id, "ops": node.storage.ops_missing_for(progress)}


# ======================================================= fault injection
@app.post("/admin/crash")
async def crash():
    node.crashed = True
    node.log.warning("SIMULATED CRASH")
    return {"node": node.id, "crashed": True}


@app.post("/admin/recover")
async def recover():
    if not node.crashed:
        raise HTTPException(400, "node is not crashed")
    node.crashed = False
    return {"node": node.id, "recovery": await rejoin("admin/recover")}


class DelayBody(BaseModel):
    seconds: float


@app.post("/admin/delay")
async def delay(body: DelayBody):
    node.replication_delay = max(0.0, body.seconds)
    return {"node": node.id, "replication_delay": node.replication_delay}


class ModeBody(BaseModel):
    mode: str


@app.post("/admin/mode")
async def set_mode(body: ModeBody):
    """Switch this node's default consistency mode at runtime.

    Requests that name a mode explicitly are unaffected; this changes what
    a request without ?mode= gets. The dashboard switches all three nodes.
    """
    config.default_mode = node.consistency.resolve_mode(body.mode)
    return {"node": node.id, "default_mode": config.default_mode}


if __name__ == "__main__":
    import uvicorn

    # Pass the app object itself: "kvstore.server:app" would import this
    # file a second time and build a second Node.
    uvicorn.run(app, host="127.0.0.1", port=config.port)
