"""Desktop dashboard for the replicated KV store, written in plain Python (Tkinter).

    python client/dashboard.py

It talks to the three nodes over the same REST API as client.py
(node addresses from KV_NODES, same default as client.py) and shows:

* a Strong / Eventual switch that changes the default mode on every node,
* one live card per node (role, state, digest, outbox, which peers it sees,
  its keys) with Crash / Recover / Slow-link buttons,
* the "live read" experiment: write `new` over `old` while node 1's link is
  slow, then read nodes 2 and 3 every 200 ms. Strong never returns `old`;
  eventual returns `old` until replication arrives,
* a client request panel (PUT / GET / DELETE / read on every node),
* an event log.

All network calls run in worker threads; results come back to the Tk thread
through a queue, so the window never freezes while a node is slow or down.
"""
from __future__ import annotations

import queue
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import ttk

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import KVClient, nodes  # noqa: E402

# ---------------------------------------------------------------- colours
BG, PANEL, LINE = "#0f172a", "#1e293b", "#334155"
FG, MUTED = "#e2e8f0", "#94a3b8"
GREEN, RED, AMBER, BLUE, VIOLET = "#22c55e", "#ef4444", "#f59e0b", "#3b82f6", "#8b5cf6"
FONT, MONO = ("Segoe UI", 10), ("Consolas", 10)
POLL_SECONDS = 1.0


def label(parent, text="", fg=FG, font=FONT, **kw):
    return tk.Label(parent, text=text, bg=parent["bg"], fg=fg, font=font, **kw)


def button(parent, text, command, color=LINE):
    return tk.Button(parent, text=text, command=command, bg=color, fg=FG, activebackground=BLUE,
                     activeforeground=FG, relief="flat", font=FONT, padx=8, pady=2, cursor="hand2")


def entry(parent, width, value=""):
    e = tk.Entry(parent, width=width, bg=BG, fg=FG, insertbackground=FG, relief="flat", font=MONO)
    e.insert(0, value)
    return e


class NodeCard:
    """One node's live view."""

    def __init__(self, app: "Dashboard", parent, node_id: int, url: str) -> None:
        self.id = node_id
        f = self.frame = tk.Frame(parent, bg=PANEL, padx=10, pady=8,
                                  highlightthickness=1, highlightbackground=LINE)
        top = tk.Frame(f, bg=PANEL)
        top.pack(fill="x")
        label(top, f"node {node_id}", font=("Segoe UI", 13, "bold")).pack(side="left")
        self.role = label(top, "", fg=MUTED)
        self.role.pack(side="left", padx=8)
        self.state = label(top, "…", font=("Segoe UI", 10, "bold"))
        self.state.pack(side="right")
        label(f, url, fg=MUTED, font=("Consolas", 9)).pack(anchor="w")

        stats = tk.Frame(f, bg=PANEL)
        stats.pack(fill="x", pady=4)
        self.stat = {}
        for col, name in enumerate(("digest", "ops", "outbox", "delay")):
            label(stats, name, fg=MUTED, font=("Segoe UI", 8)).grid(row=0, column=col, sticky="w", padx=(0, 12))
            self.stat[name] = label(stats, "–", font=MONO)
            self.stat[name].grid(row=1, column=col, sticky="w", padx=(0, 12))
        self.sees = label(f, "sees: –", fg=MUTED, anchor="w", justify="left")
        self.sees.pack(fill="x")

        self.keys = ttk.Treeview(f, columns=("value",), height=7, style="KV.Treeview")
        self.keys.heading("#0", text="key")
        self.keys.heading("value", text="value")
        self.keys.column("#0", width=120)
        self.keys.column("value", width=130)
        self.keys.pack(fill="both", expand=True, pady=6)

        btns = tk.Frame(f, bg=PANEL)
        btns.pack(fill="x")
        button(btns, "Crash", lambda: app.node_action(node_id, "crash"), RED).pack(side="left")
        button(btns, "Recover", lambda: app.node_action(node_id, "recover"), GREEN).pack(side="left", padx=4)
        button(btns, "Slow link 3 s", lambda: app.node_action(node_id, "slow")).pack(side="left")
        button(btns, "Normal link", lambda: app.node_action(node_id, "fast")).pack(side="left", padx=4)

    def show(self, status: dict | None, items: dict | None, digests_match: bool) -> None:
        if status is None:
            self.state.config(text="CRASHED / DOWN", fg=RED)
            self.role.config(text="")
            for w in self.stat.values():
                w.config(text="–", fg=FG)
            self.sees.config(text="sees: –")
            self.keys.delete(*self.keys.get_children())
            return
        st = status["state"]
        self.state.config(text=st, fg=GREEN if st == "ACTIVE" else AMBER)
        self.role.config(text=status["role"], fg=AMBER if status["role"] == "leader" else MUTED)
        self.stat["digest"].config(text=status["digest"][:10], fg=GREEN if digests_match else AMBER)
        self.stat["ops"].config(text=str(status["ops"]))
        outbox = sum(status["outbox"].values()) if isinstance(status["outbox"], dict) else status["outbox"]
        self.stat["outbox"].config(text=str(outbox), fg=AMBER if outbox else FG)
        delay = status.get("replication_delay") or 0
        self.stat["delay"].config(text=f"{delay}s" if delay else "0", fg=AMBER if delay else FG)
        self.sees.config(text="sees: " + "  ".join(f"{p} {s}" for p, s in status["peers"].items()))
        self.keys.delete(*self.keys.get_children())
        for k, v in sorted((items or {}).items()):
            self.keys.insert("", "end", text=k, values=(v,))


class Dashboard:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.urls = nodes()
        self.events: queue.Queue = queue.Queue()  # (callable, args) to run on the Tk thread
        self.mode = None
        self.leader = None
        root.title("Replicated KV store — dashboard")
        root.configure(bg=BG)
        root.geometry("1220x860")
        style = ttk.Style(root)
        style.theme_use("clam")
        style.configure("KV.Treeview", background=BG, fieldbackground=BG, foreground=FG,
                        rowheight=20, font=MONO, borderwidth=0)
        style.configure("KV.Treeview.Heading", background=LINE, foreground=FG, font=FONT, relief="flat")
        style.configure("TCombobox", fieldbackground=BG, background=LINE, foreground=FG)

        self._header()
        cards = tk.Frame(root, bg=BG)
        cards.pack(fill="both", expand=True, padx=10)
        self.cards = {}
        for col, (i, url) in enumerate(self.urls.items()):
            card = NodeCard(self, cards, i, url)
            card.frame.grid(row=0, column=col, sticky="nsew", padx=4, pady=4)
            cards.columnconfigure(col, weight=1)
            self.cards[i] = card
        cards.rowconfigure(0, weight=1)

        bottom = tk.Frame(root, bg=BG)
        bottom.pack(fill="both", expand=True, padx=10, pady=(0, 10))
        bottom.columnconfigure(0, weight=3)
        bottom.columnconfigure(1, weight=2)
        bottom.rowconfigure(0, weight=1)
        self._live_read_panel(bottom).grid(row=0, column=0, sticky="nsew", padx=4)
        right = tk.Frame(bottom, bg=BG)
        right.grid(row=0, column=1, sticky="nsew", padx=4)
        self._client_panel(right).pack(fill="x")
        self._log_panel(right).pack(fill="both", expand=True, pady=(8, 0))

        threading.Thread(target=self._poll_loop, daemon=True).start()
        root.after(50, self._drain)
        self.log("dashboard started; polling " + ", ".join(self.urls.values()))

    # ------------------------------------------------------------ layout
    def _header(self) -> None:
        h = tk.Frame(self.root, bg=BG, padx=14, pady=10)
        h.pack(fill="x")
        label(h, "Replicated Key-Value Store", font=("Segoe UI", 16, "bold")).pack(side="left")
        self.summary = label(h, "connecting…", fg=MUTED)
        self.summary.pack(side="left", padx=16)
        sw = tk.Frame(h, bg=PANEL, padx=3, pady=3)
        sw.pack(side="right")
        label(sw, "default mode", fg=MUTED).pack(side="left", padx=6)
        self.mode_btn = {
            m: button(sw, m.capitalize(), lambda m=m: self.set_mode(m)) for m in ("strong", "eventual")
        }
        for b in self.mode_btn.values():
            b.pack(side="left", padx=1)

    def _live_read_panel(self, parent) -> tk.Frame:
        f = tk.Frame(parent, bg=PANEL, padx=10, pady=8, highlightthickness=1, highlightbackground=LINE)
        label(f, "Live read: strong vs eventual", font=("Segoe UI", 12, "bold")).pack(anchor="w")
        label(f, "Seeds a key as 'old', slows node 1's outgoing link, writes 'new' on node 1, then reads "
                 "nodes 2 and 3 every 200 ms.\nStrong: the write returns only once every replica has it, so "
                 "no read is stale. Eventual: the write returns at once, reads stay stale until replication "
                 "arrives.", fg=MUTED, justify="left", wraplength=640).pack(anchor="w", pady=(2, 6))
        row = tk.Frame(f, bg=PANEL)
        row.pack(fill="x")
        self.lr_buttons = [
            button(row, "Run both", lambda: self.live_read(["strong", "eventual"]), BLUE),
            button(row, "Strong only", lambda: self.live_read(["strong"])),
            button(row, "Eventual only", lambda: self.live_read(["eventual"])),
        ]
        for b in self.lr_buttons:
            b.pack(side="left", padx=(0, 4))
        label(row, "delay (s)", fg=MUTED).pack(side="left", padx=(12, 4))
        self.lr_delay = entry(row, 5, "2.5")
        self.lr_delay.pack(side="left")

        res = tk.Frame(f, bg=PANEL)
        res.pack(fill="both", expand=True, pady=(8, 0))
        self.lr_out = {}
        for col, m in enumerate(("strong", "eventual")):
            res.columnconfigure(col, weight=1)
            box = tk.Frame(res, bg=PANEL)
            box.grid(row=0, column=col, sticky="nsew", padx=(0 if col == 0 else 6, 0))
            label(box, m.upper(), fg=BLUE if m == "strong" else VIOLET, font=("Segoe UI", 10, "bold")).pack(anchor="w")
            summary = label(box, "not run yet", fg=MUTED, justify="left", wraplength=300, anchor="w")
            summary.pack(fill="x")
            text = tk.Text(box, height=12, bg=BG, fg=FG, font=MONO, relief="flat", wrap="none")
            text.tag_config("old", foreground=RED)
            text.tag_config("new", foreground=GREEN)
            text.tag_config("err", foreground=AMBER)
            text.tag_config("head", foreground=MUTED)
            text.pack(fill="both", expand=True, pady=(4, 0))
            self.lr_out[m] = (summary, text)
        res.rowconfigure(0, weight=1)
        return f

    def _client_panel(self, parent) -> tk.Frame:
        f = tk.Frame(parent, bg=PANEL, padx=10, pady=8, highlightthickness=1, highlightbackground=LINE)
        label(f, "Client request", font=("Segoe UI", 12, "bold")).grid(row=0, column=0, columnspan=4, sticky="w")
        label(f, "key", fg=MUTED).grid(row=1, column=0, sticky="w")
        self.c_key = entry(f, 16, "student_101")
        self.c_key.grid(row=1, column=1, sticky="we", pady=2)
        label(f, "value", fg=MUTED).grid(row=1, column=2, sticky="w", padx=(8, 0))
        self.c_val = entry(f, 16, "Ahmed")
        self.c_val.grid(row=1, column=3, sticky="we", pady=2)
        label(f, "node", fg=MUTED).grid(row=2, column=0, sticky="w")
        self.c_node = ttk.Combobox(f, values=[str(i) for i in self.urls], width=5, state="readonly")
        self.c_node.set(str(next(iter(self.urls))))
        self.c_node.grid(row=2, column=1, sticky="w", pady=2)
        label(f, "mode", fg=MUTED).grid(row=2, column=2, sticky="w", padx=(8, 0))
        self.c_mode = ttk.Combobox(f, values=["strong", "eventual"], width=9, state="readonly")
        self.c_mode.set("strong")
        self.c_mode.grid(row=2, column=3, sticky="w", pady=2)
        row = tk.Frame(f, bg=PANEL)
        row.grid(row=3, column=0, columnspan=4, sticky="w", pady=(6, 0))
        for name in ("PUT", "GET", "DELETE", "Read on every node"):
            button(row, name, lambda n=name: self.client_request(n)).pack(side="left", padx=(0, 4))
        f.columnconfigure(1, weight=1)
        f.columnconfigure(3, weight=1)
        return f

    def _log_panel(self, parent) -> tk.Frame:
        f = tk.Frame(parent, bg=PANEL, padx=10, pady=8, highlightthickness=1, highlightbackground=LINE)
        label(f, "Event log", font=("Segoe UI", 12, "bold")).pack(anchor="w")
        self.log_text = tk.Text(f, height=10, bg=BG, fg=FG, font=("Consolas", 9), relief="flat", wrap="word")
        self.log_text.tag_config("time", foreground=MUTED)
        self.log_text.pack(fill="both", expand=True, pady=(4, 0))
        return f

    # ---------------------------------------------------- thread plumbing
    def ui(self, fn, *args) -> None:
        """Schedule fn(*args) on the Tk thread (safe to call from any thread)."""
        self.events.put((fn, args))

    def _drain(self) -> None:
        try:
            while True:
                fn, args = self.events.get_nowait()
                fn(*args)
        except queue.Empty:
            pass
        self.root.after(50, self._drain)

    def background(self, fn, *args) -> None:
        threading.Thread(target=fn, args=args, daemon=True).start()

    def log(self, msg: str) -> None:
        self.log_text.insert("1.0", msg + "\n")
        self.log_text.insert("1.0", time.strftime("%H:%M:%S  "), "time")

    # -------------------------------------------------------------- polling
    def _poll_loop(self) -> None:
        c = KVClient(self.urls, timeout=1.5)
        while True:
            snap = {}
            for i in self.urls:
                code, status = c.status(i)
                items = None
                if code == 200:
                    kc, kv = c._req(i, "GET", "/kv")
                    items = kv.get("items") if kc == 200 else None
                snap[i] = (status if code == 200 else None, items)
            self.ui(self._render, snap)
            time.sleep(POLL_SECONDS)

    def _render(self, snap: dict) -> None:
        up = {i: s for i, (s, _) in snap.items() if s}
        digests = {s["digest"] for s in up.values()}
        same = len(digests) == 1
        for i, (s, items) in snap.items():
            self.cards[i].show(s, items, same and len(up) == len(snap))
        n, total = len(up), len(snap)
        if n == total and same:
            text, color = f"{n}/{total} nodes up · replicas identical", GREEN
        elif n < total:
            text, color = f"{n}/{total} nodes up · {total - n} node(s) down", RED
        else:
            text, color = f"{n}/{total} nodes up · replicas differ (syncing)", AMBER
        if up:
            any_status = next(iter(up.values()))
            # The leader as seen by the live nodes (they agree once the Bully election settles).
            views = {s.get("leader") for s in up.values()}
            leader = views.pop() if len(views) == 1 else None
            text += f" · leader: node{leader}" if leader else " · leader: electing…"
            if leader and leader != self.leader:
                if self.leader is not None:
                    self.log(f"Bully election: new leader node{leader} (was node{self.leader})")
                self.leader = leader
            text += f" · strong write policy: {any_status['strong_write_policy']}"
            modes = {s["default_mode"] for s in up.values()}
            self.mode = modes.pop() if len(modes) == 1 else None
        self.summary.config(text=text, fg=color)
        for m, b in self.mode_btn.items():
            b.config(bg=(BLUE if m == "strong" else VIOLET) if m == self.mode else LINE)

    # -------------------------------------------------------------- actions
    def set_mode(self, mode: str) -> None:
        def work():
            c = KVClient(self.urls, timeout=2)
            res = [f"node{i} {body.get('default_mode', code or 'down')}"
                   for i in self.urls
                   for code, body in [c._req(i, "POST", "/admin/mode", json={"mode": mode})]]
            self.ui(self.log, f"mode → {mode}: " + ", ".join(res))
        self.background(work)

    def node_action(self, node_id: int, act: str) -> None:
        def work():
            c = KVClient(self.urls, timeout=5)
            if act == "crash":
                code, body = c.crash(node_id)
            elif act == "recover":
                code, body = c.recover(node_id)
            else:
                code, body = c.delay(node_id, 3 if act == "slow" else 0)
            detail = body.get("detail", "ok") if code != 200 else "ok"
            if act == "recover" and code == 200:
                pulled = body.get("recovery", {}).get("ops_pulled_from") or {}
                detail = f"recovered, pulled {sum(pulled.values())} op(s)"
            self.ui(self.log, f"node{node_id} {act}: HTTP {code or 'ERR'} {detail}")
        self.background(work)

    def client_request(self, op: str) -> None:
        key, value = self.c_key.get().strip(), self.c_val.get()
        node, mode = int(self.c_node.get()), self.c_mode.get()
        if not key:
            self.log("enter a key first")
            return

        def work():
            c = KVClient(self.urls, timeout=5)
            if op == "PUT":
                code, body = c.put(key, value, node, mode)
                msg = f"PUT {key}={value} → node{node} ({mode})"
            elif op == "GET":
                code, body = c.get(key, node, mode)
                msg = f"GET {key} ← node{node} ({mode})"
            elif op == "DELETE":
                code, body = c.delete(key, node, mode)
                msg = f"DELETE {key} → node{node} ({mode})"
            else:
                vals = []
                for i in self.urls:
                    rc, rb = c.get(key, i, mode)
                    vals.append(f"node{i}={rb.get('value') if rc == 200 else f'<{rc or 'down'}>'}")
                self.ui(self.log, f"read {key} on every node ({mode}): " + "  ".join(vals))
                return
            if code == 200:
                extra = {k: v for k, v in body.items() if k in ("value", "committed_on", "served_by", "forwarded_by")}
                self.ui(self.log, f"{msg}: 200 {extra}")
            else:
                self.ui(self.log, f"{msg}: HTTP {code or 'ERR'} {body.get('detail')}")
        self.background(work)

    # ------------------------------------------------------------ live read
    def live_read(self, modes: list[str]) -> None:
        try:
            delay = max(0.5, min(6.0, float(self.lr_delay.get())))
        except ValueError:
            delay = 2.5
        for b in self.lr_buttons:
            b.config(state="disabled")

        def work():
            try:
                for m in modes:  # one after the other: both use node 1's link
                    self._live_read_one(m, delay)
            finally:
                self.ui(lambda: [b.config(state="normal") for b in self.lr_buttons])
        self.background(work)

    def _live_read_one(self, m: str, delay: float) -> None:
        summary, text = self.lr_out[m]
        self.ui(summary.config, {"text": "preparing…", "fg": MUTED})
        self.ui(text.delete, "1.0", "end")
        c = KVClient(self.urls, timeout=8)
        key = f"live_{m}_{int(time.time() * 1000) % 100000}"
        followers = [i for i in self.urls if i != 1]

        # 1. seed the old value on every replica (strong write)
        code, body = c.put(key, "old", 1, "strong")
        if code != 200:
            self.ui(summary.config, {"text": f"could not seed the key (HTTP {code or 'ERR'}). Strong mode "
                                             "needs all nodes up; recover any crashed node first.", "fg": RED})
            return
        # Build the reader now: creating an HTTP client takes ~0.5 s and must
        # not delay the first read after the write.
        reader = KVClient(self.urls, timeout=1.5)
        # 2. slow link on node 1
        c.delay(1, delay)
        try:
            # 3. the write under test
            t0 = time.perf_counter()
            code, body = c.put(key, "new", 1, m)
            ack_ms = round((time.perf_counter() - t0) * 1000)
            if code != 200:
                self.ui(summary.config, {"text": f"write rejected: HTTP {code or 'ERR'} {body.get('detail')}",
                                         "fg": RED})
                return
            header = "t (ms)  " + "".join(f"node {i:<8}" for i in followers) + "\n"
            self.ui(text.insert, "end", f"write acknowledged at {ack_ms} ms\n", "head")
            self.ui(text.insert, "end", header, "head")
            # 4. read the followers repeatedly, in the same mode
            stale = total = 0
            converged = None
            until = time.perf_counter() + delay + 1.5
            while time.perf_counter() < until:
                t = round((time.perf_counter() - t0) * 1000)
                vals = []
                for i in followers:
                    rc, rb = reader.get(key, i, m)
                    vals.append(rb.get("value") if rc == 200 else f"<{rc or 'down'}>")
                total += len(vals)
                stale += sum(v != "new" for v in vals)
                if converged is None and all(v == "new" for v in vals):
                    converged = t
                self.ui(text.insert, "end", f"{t:>6}  ")
                for v in vals:
                    self.ui(text.insert, "end", f"{v:<13}", "new" if v == "new" else "old" if v == "old" else "err")
                self.ui(text.insert, "end", "\n")
                self.ui(text.see, "end")
                time.sleep(0.2)
            conv = "not converged in window" if converged is None else f"all replicas 'new' from {converged} ms"
            self.ui(summary.config, {"text": f"ack after {ack_ms} ms · {stale} of {total} reads stale · {conv}",
                                     "fg": RED if stale else GREEN})
            self.ui(self.log, f"live read ({m}): ack {ack_ms} ms, {stale}/{total} stale reads, {conv}")
        finally:
            c.delay(1, 0)


def main() -> None:
    root = tk.Tk()
    Dashboard(root)
    root.mainloop()


if __name__ == "__main__":
    main()
