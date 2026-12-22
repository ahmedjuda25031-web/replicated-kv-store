# Distributed Key-Value Store with Replication, Consistency Models, and Fault Tolerance

Three independent nodes, each with its own SQLite database, that replicate
data over HTTP. You can choose strong or eventual consistency for each
request. The nodes detect failures with heartbeats and catch up
automatically after a crash.

This is a teaching implementation, not a production database. Its job is to
show the distributed-systems problems clearly and solve each one correctly.

**Lab 4, Lab 9 brief:** *A REST-based key-value store replicated across 3
nodes, with a switchable strong vs. eventual consistency mode, demonstrating
the difference in a live read.*

| Brief | Where it is |
|---|---|
| REST-based key-value store | `PUT / GET / DELETE /kv/{key}` on every node |
| Replicated across 3 nodes | 3 Python processes, each with its own SQLite file |
| Switchable strong vs. eventual mode | The **Strong / Eventual switch** in the dashboard, `POST /admin/mode`, `client.py mode`, or `?mode=` per request |
| Difference in a live read | The dashboard's **Live read** panel (below) |

---

## Quick start

```powershell
pip install -r requirements.txt
python -m kvstore.cluster --fresh          # 3 nodes on ports 8001-8003 (leader: node3, by Bully election)
```

Then, in a second terminal, open the **dashboard** (a desktop window):

```powershell
python client/dashboard.py
```

## Run with Docker (optional)

`Dockerfile` and `docker-compose.yml` run the same 3 nodes as containers,
each with its own volume (its own SQLite file) on ports 8001-8003:

```powershell
docker compose up --build -d       # start node1, node2, node3
python client/client.py status     # the client and dashboard work unchanged
docker compose stop node3          # a real crash of the leader: node2 takes over
docker compose start node3         # node3 recovers and is leader again
docker compose down -v             # stop and delete the data
```

Set `DEFAULT_MODE=eventual` or `STRONG_WRITE_POLICY=quorum` in the
environment before `docker compose up` to change the defaults.

Docker is only an extra way to run the project. The course instructions
ask for plain Python, so `python -m kvstore.cluster` stays the main way,
and nothing needs Docker.

## Python only

Everything the project needs is Python:

* **Nodes**: FastAPI + uvicorn (Python packages), SQLite through the standard
  `sqlite3` module.
* **Node-to-node and client traffic**: httpx (a Python package).
* **Cluster launcher**: `kvstore/cluster.py` starts the 3 nodes as Python
  processes, so Docker is not needed (it is optional, see above).
* **Dashboard**: `client/dashboard.py`, built with Tkinter from the standard
  library. No HTML, JavaScript or browser.
* **Tests**: pytest.

## Dashboard (`client/dashboard.py`)

* **Strong / Eventual switch** (top right): switches the default mode on all
  3 nodes. Every request the dashboard sends uses the selected mode.
* **Node cards**: live status, refreshed every second. Each card shows the
  node's role, ACTIVE or CRASHED, what it sees of its peers (heartbeat
  detector), its digest (green when all replicas are identical), op count,
  outbox (updates waiting for a down peer), and every key it holds.
  The buttons are **Crash**, **Recover**, **Slow link 3 s** and **Normal link**.
* **Live read: strong vs eventual**: the demonstration the brief asks for.
  Node 1 gets a slow outgoing link. A key is set to `old`, then a write of
  `new` goes to node 1, and nodes 2 and 3 are read every 200 ms. Example run:

  | | Write acknowledged after | Stale reads on nodes 2 and 3 | All reads return `new` from |
  |---|---|---|---|
  | **Strong** | 88 ms (waits for all replicas) | **0 of 34** | 88 ms |
  | **Eventual** | 14 ms (local only) | **24 of 38** | 2563 ms |

  Strong pays a little latency up front and never returns stale data.
  Eventual answers faster but serves the old value until replication arrives.
* **Client request**: PUT, GET or DELETE on any node, or read one key on every node.
* **Event log**: everything you did and how the cluster answered.

## Command line

In a second terminal:

```powershell
python client/client.py demo               # guided walk-through of every concept
python client/client.py put student_101 Ahmed --node 2 --mode strong
python client/client.py compare student_101
python client/client.py status
python client/client.py mode eventual      # switch the whole cluster
python -m pytest -v                         # 16 integration tests
```

For a real crash instead of a simulated one, close the cluster terminal or
kill one node's Python process, then start it again with
`python -m kvstore.cluster` (it reuses the data folder and the node recovers).

---

## Architecture

```
                    Client (client.py CLI / dashboard.py)
                     │  PUT / GET / DELETE  ?mode=strong|eventual
        ┌────────────┼──────────────────────────┐
        ▼            ▼                          ▼
   ┌─────────┐  ┌─────────┐                ┌─────────┐
   │ Node 1  │  │ Node 2  │                │ Node 3  │
   │follower ├─►│follower ├───────────────►│ LEADER  │
   │ SQLite  │  │ SQLite  │ strong ops are │ SQLite  │
   └────┬────┘  └────┬────┘ forwarded to   └────┬────┘
        │            │      the leader          │
        └─ heartbeats · replicate · 2PC · sync · Bully election ┘
```

All nodes run the same code. Only the environment changes (`NODE_ID`,
`PEERS`, ...). The leader is not configured: the nodes elect it.

| Module | Problem it solves |
|---|---|
| `kvstore/storage.py` | Per-node SQLite: current values, the **operation log**, the outbox (retry queue), and staged 2PC ops. Deletes are **tombstones**. |
| `kvstore/node.py` | Shared node state: the **Lamport clock** and per-node sequence numbers. |
| `kvstore/replication.py` | **Replication Manager**: async push, a persistent outbox, and retries until the peer acknowledges. |
| `kvstore/consistency.py` | **Consistency Manager**: strong mode (leader plus two-phase commit) and eventual mode (local write plus async replication). |
| `kvstore/election.py` | **Leader election (Bully algorithm)**: the highest live node ID becomes leader. |
| `kvstore/heartbeat.py` | **Failure Detector**: periodic heartbeats and a timeout that marks a peer ACTIVE or FAILED. |
| `kvstore/recovery.py` | **Recovery Manager**: catch-up on startup or return, plus periodic anti-entropy. |
| `kvstore/server.py` | FastAPI endpoints: client API, node-to-node API, and fault injection. |
| `client/client.py` | CLI client and the guided `demo`. |
| `tests/test_cluster.py` | Starts a real 3-process cluster and checks every property. |

### Every operation has an identity and a version

```json
{"origin": 1, "seq": 7, "lamport": 42, "type": "put", "key": "student_101", "value": "Ahmed"}
```

* `(origin, seq)` is a unique ID: "the 7th op created on node 1". Receiving
  the same op twice has no effect, so retrying is always safe.
* `(lamport, origin)` is the version. Every node compares versions the same
  way, so concurrent writes have **one winner on every replica**
  (last-writer-wins by Lamport time, not wall-clock time).

---

## Consistency models

### Strong: primary-backup + two-phase commit

1. Every strong write and strong read goes to the **leader** (the highest
   live node, chosen by the Bully election below; normally node 3).
   Followers forward requests to it. With one leader there is one order of
   writes.
2. The leader takes a lock and gives the write the next sequence number.
3. **PREPARE**: the followers stage the op, but nobody can read it yet.
4. If enough replicas acknowledged, the leader sends **COMMIT**: every
   replica applies the op, then the client gets `200`.
   If not, the leader sends **ABORT** and the client gets `503`.
   **A rejected write is not visible on any node.**
5. Strong reads are served by the leader.

The `STRONG_WRITE_POLICY` setting controls how many replicas must acknowledge:
* `all` (default): all 3 replicas must acknowledge. One down node blocks strong writes.
* `quorum`: a majority (2 of 3) is enough. The node that missed the write
  catches up through the outbox or recovery.

### Eventual: multi-leader, asynchronous

Any node accepts the write, stores it, and answers right away. The op then
spreads in the background. Replicas can differ for a while, then converge.
Reads are served by the local node and may be stale.

| Scenario | Strong (`all`) | Strong (`quorum`) | Eventual |
|---|---|---|---|
| All nodes up | Every replica has the write when `200` returns | Same | `200` at once; others catch up within milliseconds |
| node3 down | **503 rejected** | 200 | 200, queued for node3 |
| Leader down | 503 for 1 to 2 s, then a new leader is elected: reads work, writes stay 503 (needs all 3) | 503 for 1 to 2 s, then reads **and writes** work again | 200 |
| Concurrent writes, same key | Leader serializes them | Same | Lamport last-writer-wins, same result everywhere |

This is the CAP trade-off you can see in practice. Strong mode gives up
availability to stay consistent. Eventual mode stays available and accepts
temporary divergence.

---

## Failure detection

Each node sends `POST /heartbeat` to its peers every `HEARTBEAT_INTERVAL`
(1 s). A peer that stays silent longer than `FAILURE_TIMEOUT` (3 s) becomes
**FAILED**. When it sends a heartbeat again it becomes **ACTIVE**, and the
other nodes immediately flush its outbox to it and exchange missed ops.

```
node  role      leader  state   digest            ops  outbox  peers
node1 follower  node2   ACTIVE  394041283c6384a6  2    {}      node2:ACTIVE node3:FAILED
```

A timeout cannot tell a crashed node from a slow one. A wrong suspicion here
only makes strong writes fail earlier. It never causes inconsistent data.

## Leader election: Bully algorithm

Rule: **the live node with the highest ID is the leader.** All up: node 3.

1. A node starts an election when the leader stops sending heartbeats, at
   startup, and when it comes back after a crash.
2. It sends `ELECTION` (`POST /election/election`) to every node with a
   **higher** ID.
3. If a higher node answers (`OK`), that node takes over the election, and
   this node waits for its `COORDINATOR` message. If none arrives in time,
   it starts again.
4. If nobody higher answers, this node is the highest one alive. It first
   pulls every op it is missing (so it has every committed strong write),
   then becomes leader and sends `COORDINATOR` (`POST
   /election/coordinator`) to everyone.

What you see:

| Event | Result |
|---|---|
| Leader node3 crashes | Within about 1 s of being detected, node2 wins and becomes leader |
| node3 comes back | It "bullies" its way back: node3 is leader again |
| A follower crashes | Nothing changes: the leader stays |

The current leader appears in `GET /status` (`leader`, `election.events`),
in `client.py status`, and in the dashboard header.

**Bully's weakness:** it trusts the failure detector. If the leader is only
slow, or cut off by a network partition, two nodes can believe they are
leader for a short time. A node that hears `COORDINATOR` from a smaller
node bullies back right away, and a request forwarded once is never
forwarded again, so the cluster settles quickly. Under the default
`STRONG_WRITE_POLICY=all` strong writes stay safe even then, because
every write still needs all 3 replicas.

## Recovery

1. The node returns (process restart, or `POST /admin/recover`).
2. It sends each peer its **progress**: for each origin, the highest
   contiguous sequence number it holds (for example `{"1": 2}`).
3. The peer replies with every op past that point.
4. The node applies them idempotently. Its **digest** (a hash of the whole
   state) then matches the other nodes.

The same pull runs every `ANTI_ENTROPY_INTERVAL` seconds as a safety net.

## Fault injection (for the demo)

| Endpoint | Effect |
|---|---|
| `POST /admin/crash` | The node behaves as dead: it answers only `503`, sends no heartbeats, and replicates nothing |
| `POST /admin/recover` | The node comes back and runs recovery |
| `POST /admin/delay {"seconds": 3}` | Slow link: this node's replication arrives 3 s late |
| `POST /admin/mode {"mode": "eventual"}` | Switch this node's default consistency mode |

You can also kill a node's process. The test suite does both.

## Test matrix

| Test | Proves |
|---|---|
| `test_write_and_read` | Write and read operations |
| `test_read_from_any_node_after_replication` | Data reaches every node |
| `test_delete_is_replicated` | Deletes replicate as tombstones |
| `test_strong_write_visible_everywhere_on_success` | All nodes are in sync before the write is acknowledged |
| `test_strong_read_goes_through_leader` | Strong reads are served by the leader |
| `test_eventual_temporary_divergence_then_convergence` | Replicas differ briefly, then match |
| `test_failure_detection` | Heartbeats detect FAILED and ACTIVE peers |
| `test_strong_rejected_eventual_accepted_when_node_down_then_recovery` | The key scenario from the proposal, end to end |
| `test_bully_elects_new_leader_when_leader_crashes` | Leader node3 crashes, node2 is elected, node3 comes back and takes over again |
| `test_follower_crash_does_not_change_leader` | A follower crash does not start a leader change |
| `test_process_restart_recovers_from_disk_and_peers` | A killed process recovers its data from disk and from peers |
| `test_concurrent_eventual_writes_converge` | Concurrent writes produce one winner |
| `test_concurrent_strong_writes_are_serialised` | Strong writes are put in one total order |
| `test_quorum_policy_tolerates_one_failure` | Quorum + Bully: after the leader crashes, the new leader keeps committing strong writes on 2 of 3 |
| `test_tkinter_dashboard_shows_live_cluster` | The Tkinter dashboard opens and shows all 3 nodes live |
| `test_mode_switch_changes_default_mode` | The strong/eventual switch works at runtime |

## Known limitations (say these to your instructor before they ask)

* **Bully trusts the failure detector.** During a network partition two
  leaders can exist for a short time (see the election section). Raft
  avoids that with terms and majority votes.
* **policy=all and a dead leader.** A new leader is elected, but strong
  writes still need all 3 replicas, so they stay unavailable until the node
  returns. Use `--policy quorum` to keep strong writes going.
* **2PC blocking.** If the leader crashes between PREPARE and COMMIT,
  followers keep a staged op that is never applied. This is the classic
  weakness of 2PC. Data stays correct but the staged op is never cleaned up.
* **Mixing modes on one key.** Strong guarantees hold only for keys written
  in strong mode. An eventual write to the same key competes by Lamport
  version.
* **Unbounded oplog.** The log is never compacted (no snapshots).

---

## ما الذي تغيّر عن المقترح الأصلي ولماذا

1. **كود واحد لكل العقد** بدل نسخ `server.py` في `node1/ node2/ node3/`. العقد تختلف فقط بالإعدادات (`NODE_ID`, `PEERS`)، وكل عقدة تبقى عملية مستقلة بقاعدة بيانات مستقلة.
2. **Strong Consistency = Leader + Two-Phase Commit** وليس مجرد "أرسل للثلاثة وانتظر". القائد الواحد يحدد ترتيباً واحداً للكتابات، و2PC يضمن أن الكتابة المرفوضة لا تظهر في أي عقدة. القراءة القوية تمر عبر القائد. هذه هي النقطة التي نبّه عليها المقترح نفسه.
3. **Lamport Clock + Last-Writer-Wins** لحل الكتابات المتزامنة في النمط Eventual، حتى تتفق كل العقد على نفس القيمة دون الاعتماد على ساعات الأجهزة.
4. **سجل عمليات (oplog) بمعرّف `(origin, seq)`**: يجعل إعادة الإرسال آمنة (idempotent)، ويجعل الاسترجاع دقيقاً ("أعطني كل شيء بعد التسلسل N").
5. **Tombstones للحذف** حتى لا ترجع قيمة محذوفة عند وصول تحديث قديم متأخر.
6. **Outbox دائم** بدل إعادة المحاولة في الذاكرة، فلا يضيع تحديث حتى لو أُعيد تشغيل العقدة المرسِلة.
7. **سياسة `all` أو `quorum`** لتوضيح الفرق بين انتظار الجميع وانتظار الأغلبية.
8. **أدوات حقن الأعطال** (`crash`, `recover`, `delay`) لعرض كل حالة أمام الدكتور بأمر واحد، إضافة إلى الإيقاف الحقيقي بإغلاق عملية Python للعقدة.
9. **يعمل بـ Python فقط** حسب تعليمات المشروع: العقد الثلاث تُشغَّل كعمليات Python عبر `kvstore/cluster.py`. يوجد أيضاً `Dockerfile` و`docker-compose.yml` كطريقة إضافية اختيارية (`docker compose up --build`)، ولا يحتاجها المشروع.
10. **Dashboard بلغة Python (Tkinter)** تُفتح بالأمر `python client/dashboard.py`، فيها مفتاح تبديل Strong/Eventual لكل العقد، وحالة العقد مباشرة، وأزرار تعطيل واستعادة العقد، واختبار **Live read** يعرض الفرق بين النمطين في قراءة حية (مطلوب في Lab 4 وLab 9).
11. **انتخاب القائد بخوارزمية Bully**: العقدة الحية صاحبة أكبر رقم تصبح القائد (عادةً node3). إذا تعطل القائد تفوز node2 خلال ثانية تقريباً، وعندما تعود node3 تستعيد القيادة. الملف: `kvstore/election.py`.
