"""Per-node SQLite storage.

Every node owns its own database file. Nothing is shared between nodes:
the only way data moves is through replication messages.

Tables
------
kv       current value of each key, plus the version that wrote it.
         Deletes are kept as tombstones (deleted=1) so a late, older PUT
         cannot bring a deleted key back to life.
oplog    every operation this node has applied, identified by
         (origin, seq): the node that created it and that node's own
         counter. This is what recovery replays.
outbox   operations that still have to reach a given peer (retry queue).
pending  operations staged by the leader's PREPARE in strong mode,
         waiting for COMMIT or ABORT.
meta     small counters: this node's next seq and its Lamport clock.

Versions
--------
Each operation carries (lamport, origin). Comparing these tuples gives a
total order that every node computes the same way, so concurrent writes
to one key end with the same winner everywhere (last-writer-wins).
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
from typing import Any

Op = dict[str, Any]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    deleted    INTEGER NOT NULL DEFAULT 0,
    lamport    INTEGER NOT NULL,
    origin     INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS oplog (
    origin  INTEGER NOT NULL,
    seq     INTEGER NOT NULL,
    op      TEXT NOT NULL,
    PRIMARY KEY (origin, seq)
);
CREATE TABLE IF NOT EXISTS outbox (
    peer    INTEGER NOT NULL,
    origin  INTEGER NOT NULL,
    seq     INTEGER NOT NULL,
    PRIMARY KEY (peer, origin, seq)
);
CREATE TABLE IF NOT EXISTS pending (
    origin  INTEGER NOT NULL,
    seq     INTEGER NOT NULL,
    op      TEXT NOT NULL,
    PRIMARY KEY (origin, seq)
);
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v INTEGER NOT NULL
);
"""


def version(op_or_row: dict) -> tuple[int, int]:
    return (int(op_or_row["lamport"]), int(op_or_row["origin"]))


class Storage:
    def __init__(self, path: str) -> None:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(_SCHEMA)

    # ---------------------------------------------------------------- meta
    def get_meta(self, k: str, default: int = 0) -> int:
        row = self._db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return int(row["v"]) if row else default

    def set_meta(self, k: str, v: int) -> None:
        self._db.execute("INSERT OR REPLACE INTO meta(k, v) VALUES (?, ?)", (k, v))

    # ----------------------------------------------------------- apply op
    def apply(self, op: Op) -> bool:
        """Apply an operation idempotently. Returns False if already seen.

        The op is always recorded in the oplog (so it can be forwarded during
        recovery), but it only changes the kv row if its version is newer
        than the one already stored for that key.
        """
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                seen = self._db.execute(
                    "SELECT 1 FROM oplog WHERE origin=? AND seq=?",
                    (op["origin"], op["seq"]),
                ).fetchone()
                if seen:
                    self._db.execute("COMMIT")
                    return False
                self._db.execute(
                    "INSERT INTO oplog(origin, seq, op) VALUES (?, ?, ?)",
                    (op["origin"], op["seq"], json.dumps(op)),
                )
                # A "noop" fills the seq of an aborted strong write so the
                # origin's sequence has no gap; it never touches kv.
                cur = None if op["type"] == "noop" else self._db.execute(
                    "SELECT lamport, origin FROM kv WHERE key=?", (op["key"],)
                ).fetchone()
                if op["type"] != "noop" and (cur is None or version(op) > version(cur)):
                    self._db.execute(
                        "INSERT OR REPLACE INTO kv(key, value, deleted, lamport, origin, seq, updated_at)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            op["key"],
                            op.get("value"),
                            1 if op["type"] == "delete" else 0,
                            op["lamport"],
                            op["origin"],
                            op["seq"],
                            op["ts"],
                        ),
                    )
                # Keep the clock at least as high as anything we've applied.
                if op["lamport"] > self.get_meta("lamport"):
                    self.set_meta("lamport", op["lamport"])
                self._db.execute("COMMIT")
                return True
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def has_op(self, origin: int, seq: int) -> bool:
        return (
            self._db.execute(
                "SELECT 1 FROM oplog WHERE origin=? AND seq=?", (origin, seq)
            ).fetchone()
            is not None
        )

    def get_op(self, origin: int, seq: int) -> Op | None:
        row = self._db.execute(
            "SELECT op FROM oplog WHERE origin=? AND seq=?", (origin, seq)
        ).fetchone()
        return json.loads(row["op"]) if row else None

    # --------------------------------------------------------------- reads
    def get(self, key: str) -> dict | None:
        row = self._db.execute("SELECT * FROM kv WHERE key=?", (key,)).fetchone()
        return dict(row) if row else None

    def items(self) -> dict[str, dict]:
        rows = self._db.execute(
            "SELECT * FROM kv WHERE deleted=0 ORDER BY key"
        ).fetchall()
        return {r["key"]: {"value": r["value"], "version": [r["lamport"], r["origin"]]} for r in rows}

    def digest(self) -> str:
        """Hash of the whole visible state: equal digests == identical replicas."""
        rows = self._db.execute(
            "SELECT key, value, deleted, lamport, origin FROM kv ORDER BY key"
        ).fetchall()
        h = hashlib.sha256()
        for r in rows:
            h.update(json.dumps(list(r)).encode())
        return h.hexdigest()[:16]

    # ------------------------------------------------------------ recovery
    def progress(self) -> dict[int, int]:
        """For every origin, the highest seq N such that 1..N are all here.

        Using the *contiguous* prefix (not the max) means an op that arrived
        out of order never hides an earlier one we are still missing.
        """
        result: dict[int, int] = {}
        rows = self._db.execute("SELECT origin, seq FROM oplog ORDER BY origin, seq").fetchall()
        for r in rows:
            o, s = r["origin"], r["seq"]
            if s == result.get(o, 0) + 1:
                result[o] = s
            else:
                result.setdefault(o, 0)
        return result

    def ops_missing_for(self, progress: dict[int, int]) -> list[Op]:
        """Ops this node holds that a peer with `progress` may not have."""
        rows = self._db.execute("SELECT origin, seq, op FROM oplog ORDER BY origin, seq").fetchall()
        return [json.loads(r["op"]) for r in rows if r["seq"] > progress.get(r["origin"], 0)]

    def op_count(self) -> int:
        return self._db.execute("SELECT COUNT(*) AS c FROM oplog").fetchone()["c"]

    # -------------------------------------------------------------- outbox
    def outbox_add(self, peer: int, op: Op) -> None:
        self._db.execute(
            "INSERT OR IGNORE INTO outbox(peer, origin, seq) VALUES (?, ?, ?)",
            (peer, op["origin"], op["seq"]),
        )

    def outbox_remove(self, peer: int, op: Op) -> None:
        self._db.execute(
            "DELETE FROM outbox WHERE peer=? AND origin=? AND seq=?",
            (peer, op["origin"], op["seq"]),
        )

    def outbox_for(self, peer: int) -> list[Op]:
        rows = self._db.execute(
            "SELECT o.op FROM outbox b JOIN oplog o ON o.origin=b.origin AND o.seq=b.seq"
            " WHERE b.peer=? ORDER BY b.origin, b.seq",
            (peer,),
        ).fetchall()
        return [json.loads(r["op"]) for r in rows]

    def outbox_size(self) -> dict[int, int]:
        rows = self._db.execute("SELECT peer, COUNT(*) AS c FROM outbox GROUP BY peer").fetchall()
        return {r["peer"]: r["c"] for r in rows}

    # ------------------------------------------------- strong-mode staging
    def stage(self, op: Op) -> None:
        self._db.execute(
            "INSERT OR REPLACE INTO pending(origin, seq, op) VALUES (?, ?, ?)",
            (op["origin"], op["seq"], json.dumps(op)),
        )

    def unstage(self, origin: int, seq: int) -> None:
        self._db.execute("DELETE FROM pending WHERE origin=? AND seq=?", (origin, seq))

    def pending_count(self) -> int:
        return self._db.execute("SELECT COUNT(*) AS c FROM pending").fetchone()["c"]
