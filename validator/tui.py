#!/usr/bin/env python3
"""
Interactive real-time TUI for Percona XtraDB Cluster (PXC) Read-After-Write validation
across HAProxy writer (`haproxy:3306`) and replica (`haproxy-replicas:3307`) endpoints.

Shows:
  - Live per-node Galera metrics (role, state, wsrep_local_recv_queue, avg, flow control, applier threads)
  - Live ordered write -> read stored procedure execution trace (with +50ms retry proof on misses)
  - Live knobs & levers with clear descriptions controllable in real time via single keystrokes
"""

import argparse
import atexit
import os
import select
import statistics
import sys
import termios
import threading
import time
import tty
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pymysql
from rich import box
from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from setup_db import wait_and_setup


WRITER_HOST = os.getenv("WRITER_HOST", "haproxy")
WRITER_PORT = int(os.getenv("WRITER_PORT", "3306"))
READER_HOST = os.getenv("READER_HOST", "haproxy-replicas")
READER_PORT = int(os.getenv("READER_PORT", "3307"))
DB_USER = os.getenv("DB_USER", "appuser")
DB_PASS = os.getenv("DB_PASS", "apppass")
DB_NAME = os.getenv("DB_NAME", "raw_test")
PXC_NODES = os.getenv("PXC_NODES", "pxc-node1,pxc-node2,pxc-node3").split(",")

SYNC_MODES = {
    "0": {
        "short": "wsrep_sync_wait=0 (Off)",
        "proc": "sp_read_record",
        "session_val": 0,
        "desc": "Default: read InnoDB now without waiting for recv_queue (fast; can return 0 rows under lag)",
    },
    "1": {
        "short": "wsrep_sync_wait=1 (Session)",
        "proc": "sp_read_record",
        "session_val": 1,
        "desc": "SET SESSION wsrep_sync_wait=1 before CALL; waits for certified writes to apply before SELECT",
    },
    "sp": {
        "short": "wsrep_sync_wait=1 (In SP)",
        "proc": "sp_read_record_sync",
        "session_val": None,
        "desc": "Calls sp_read_record_sync() which toggles wsrep_sync_wait=1 inside the stored procedure itself",
    },
    "7": {
        "short": "wsrep_sync_wait=7 (All)",
        "proc": "sp_read_record",
        "session_val": 7,
        "desc": "Bitmask 1+2+4: causality barrier before SELECT, UPDATE/DELETE, and INSERT/REPLACE on session",
    },
}

NOISE_LEVELS = [0, 4, 8, 12]
SPEED_LEVELS = [
    ("Slow", 0.50),
    ("Medium", 0.15),
    ("Fast", 0.0),
]
APPLIER_LEVELS = [1, 2, 4, 8]


def connect_db(host: str, port: int, database: str | None = DB_NAME):
    return pymysql.connect(
        host=host,
        port=port,
        user=DB_USER,
        password=DB_PASS,
        database=database,
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=3,
        read_timeout=15,
        write_timeout=15,
    )


def drain_results(cursor):
    while cursor.nextset():
        pass


@dataclass
class LabState:
    lock: threading.Lock = field(default_factory=threading.Lock)
    running: bool = True
    paused: bool = False

    # Live controllable knobs
    sync_mode: str = "0"
    noise_level_idx: int = 0
    pooled_reader: bool = True
    speed_idx: int = 1
    applier_idx: int = 1  # index into APPLIER_LEVELS (PXC 8.0 default = 2)

    # Counters
    seq: int = 0
    hits: int = 0
    misses: int = 0
    retries_found: int = 0
    same_node_reads: int = 0
    noise_writes_total: int = 0
    last_noise_snapshot: int = 0
    noise_wps: float = 0.0
    write_ms: deque = field(default_factory=lambda: deque(maxlen=200))
    read_ms: deque = field(default_factory=lambda: deque(maxlen=200))

    # Event log (latest entries)
    events: deque = field(default_factory=lambda: deque(maxlen=28))
    status_banner: str = "Ready — press keys below to adjust wsrep knobs in real time."

    # Per-node Galera telemetry
    node_metrics: dict = field(default_factory=dict)

    def reset_stats(self):
        with self.lock:
            self.hits = 0
            self.misses = 0
            self.retries_found = 0
            self.same_node_reads = 0
            self.write_ms.clear()
            self.read_ms.clear()
            self.status_banner = "Counters reset for clean A/B comparison."


class NoiseController:
    """Manages dynamic pool of background writer threads hitting haproxy:3306."""

    def __init__(self, state: LabState):
        self.state = state
        self._stop_events: list[threading.Event] = []
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()

    def set_count(self, target: int):
        with self._lock:
            current = len(self._threads)
            if target > current:
                for _ in range(target - current):
                    ev = threading.Event()
                    t = threading.Thread(target=self._worker, args=(ev,), daemon=True)
                    t.start()
                    self._stop_events.append(ev)
                    self._threads.append(t)
            elif target < current:
                while len(self._threads) > target:
                    ev = self._stop_events.pop()
                    ev.set()
                    self._threads.pop()

    def stop_all(self):
        self.set_count(0)

    def _worker(self, stop_event: threading.Event):
        pad = "x" * 200
        conn = None
        while not stop_event.is_set() and self.state.running:
            try:
                if conn is None:
                    conn = connect_db(WRITER_HOST, WRITER_PORT)
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO background_load (pad) VALUES (%s)", (pad,))
                with self.state.lock:
                    self.state.noise_writes_total += 1
            except Exception:
                try:
                    if conn:
                        conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.2)
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def set_replica_applier_threads(count: int, state: LabState):
    """Dynamically tunes wsrep_applier_threads (PXC 8.4) or wsrep_slave_threads (PXC 8.0) on replicas."""
    updated = []
    errors = []
    var_used = "wsrep_applier_threads"
    for node in PXC_NODES:
        if node.strip() == "pxc-node1":
            continue
        try:
            conn = connect_db(node.strip(), 3306, database=None)
            try:
                with conn.cursor() as cur:
                    try:
                        cur.execute(f"SET GLOBAL wsrep_applier_threads = {int(count)}")
                        var_used = "wsrep_applier_threads"
                    except pymysql.MySQLError:
                        cur.execute(f"SET GLOBAL wsrep_slave_threads = {int(count)}")
                        var_used = "wsrep_slave_threads"
                updated.append(node.strip())
            finally:
                conn.close()
        except Exception as exc:
            errors.append(f"{node}:{exc}")
    with state.lock:
        if errors:
            state.status_banner = f"{var_used}={count} partial error: {'; '.join(errors)}"
        else:
            state.status_banner = f"Updated {var_used}={count} live on {', '.join(updated)}"


def telemetry_loop(state: LabState):
    """Polls live Galera receive queue / applier / flow-control metrics from all 3 PXC nodes."""
    last_time = time.time()
    while state.running:
        now = time.time()
        dt = max(0.1, now - last_time)
        with state.lock:
            delta_noise = state.noise_writes_total - state.last_noise_snapshot
            state.last_noise_snapshot = state.noise_writes_total
            state.noise_wps = delta_noise / dt
        last_time = now

        snapshot = {}
        for node in PXC_NODES:
            node = node.strip()
            try:
                conn = connect_db(node, 3306, database=None)
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SHOW GLOBAL VARIABLES WHERE Variable_name IN ("
                            "'hostname','version','wsrep_sync_wait','wsrep_applier_threads','wsrep_slave_threads'"
                            ")"
                        )
                        gv = {r["Variable_name"]: r["Value"] for r in cur.fetchall()}
                        appliers = int(gv.get("wsrep_applier_threads", gv.get("wsrep_slave_threads", 0)))
                        cur.execute(
                            "SHOW GLOBAL STATUS WHERE Variable_name IN ("
                            "'wsrep_local_state_comment','wsrep_local_recv_queue',"
                            "'wsrep_local_recv_queue_avg','wsrep_local_recv_queue_max',"
                            "'wsrep_flow_control_paused','wsrep_received','wsrep_cluster_size'"
                            ")"
                        )
                        st = {r["Variable_name"]: r["Value"] for r in cur.fetchall()}
                        snapshot[node] = {
                            "ok": True,
                            "role": "WRITER" if node == "pxc-node1" else "REPLICA",
                            "version": gv.get("version", "").split("-")[0],
                            "state": st.get("wsrep_local_state_comment", "?"),
                            "recv_q": int(st.get("wsrep_local_recv_queue", 0)),
                            "recv_q_avg": float(st.get("wsrep_local_recv_queue_avg", 0.0)),
                            "recv_q_max": int(st.get("wsrep_local_recv_queue_max", 0)),
                            "fc_paused": float(st.get("wsrep_flow_control_paused", 0.0)),
                            "received": int(st.get("wsrep_received", 0)),
                            "appliers": appliers,
                            "g_sync": int(gv.get("wsrep_sync_wait", 0)),
                        }
                finally:
                    conn.close()
            except Exception as exc:
                snapshot[node] = {"ok": False, "role": "?", "error": str(exc)[:40]}
        with state.lock:
            state.node_metrics = snapshot
        time.sleep(0.5)


def workload_loop(state: LabState):
    """Continuously writes via sp_write_record on haproxy:3306 and reads via haproxy-replicas:3307."""
    write_conn = None
    pooled_read_conn = None

    while state.running:
        with state.lock:
            if state.paused:
                paused = True
            else:
                paused = False
                mode = state.sync_mode
                pooled = state.pooled_reader
                delay = SPEED_LEVELS[state.speed_idx][1]

        if paused:
            time.sleep(0.1)
            continue

        cfg = SYNC_MODES[mode]
        read_proc = cfg["proc"]
        session_val = cfg["session_val"]

        try:
            if write_conn is None:
                write_conn = connect_db(WRITER_HOST, WRITER_PORT)

            with state.lock:
                state.seq += 1
                seq = state.seq

            ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
            key = f"k-{mode}-{seq:05d}-{uuid.uuid4().hex[:6]}"
            payload = f"seq={seq} mode={mode}"

            # 1. WRITE via stored procedure on haproxy (writer)
            t0 = time.perf_counter()
            with write_conn.cursor() as wcur:
                wcur.execute("CALL sp_write_record(%s, %s)", (key, payload))
                wrow = wcur.fetchone()
                drain_results(wcur)
            w_ms = (time.perf_counter() - t0) * 1000.0
            writer_node = wrow["writer_node"]
            row_id = wrow["id"]

            # 2. IMMEDIATE READ via stored procedure on haproxy-replicas (reader)
            rconn = None
            close_after = False
            if pooled:
                if pooled_read_conn is None:
                    pooled_read_conn = connect_db(READER_HOST, READER_PORT)
                rconn = pooled_read_conn
            else:
                if pooled_read_conn is not None:
                    try:
                        pooled_read_conn.close()
                    except Exception:
                        pass
                    pooled_read_conn = None
                rconn = connect_db(READER_HOST, READER_PORT)
                close_after = True

            try:
                t1 = time.perf_counter()
                with rconn.cursor() as rcur:
                    if session_val is not None:
                        rcur.execute(f"SET SESSION wsrep_sync_wait = {int(session_val)}")
                    rcur.execute(f"CALL {read_proc}(%s)", (key,))
                    rrow = rcur.fetchone()
                    drain_results(rcur)
                    if rrow is None:
                        rcur.execute("SELECT @@hostname AS reader_node, @@wsrep_sync_wait AS sync_wait")
                        meta = rcur.fetchone()
                        reader_node = meta["reader_node"]
                        sync_used = meta["sync_wait"]
                    else:
                        reader_node = rrow["reader_node"]
                        sync_used = rrow["sync_wait"]
                r_ms = (time.perf_counter() - t1) * 1000.0

                is_hit = rrow is not None and rrow["payload"] == payload
                retry_hit = False
                if not is_hit:
                    time.sleep(0.05)
                    with rconn.cursor() as rcur:
                        rcur.execute("CALL sp_read_record(%s)", (key,))
                        retry_row = rcur.fetchone()
                        drain_results(rcur)
                    retry_hit = retry_row is not None

                with state.lock:
                    state.write_ms.append(w_ms)
                    state.read_ms.append(r_ms)
                    if reader_node == writer_node:
                        state.same_node_reads += 1
                    if is_hit:
                        state.hits += 1
                    else:
                        state.misses += 1
                        if retry_hit:
                            state.retries_found += 1

                    state.events.append(
                        {
                            "ts": ts,
                            "seq": seq,
                            "key": key,
                            "id": row_id,
                            "writer": writer_node,
                            "w_ms": w_ms,
                            "reader": reader_node,
                            "r_ms": r_ms,
                            "proc": read_proc,
                            "sync": sync_used,
                            "hit": is_hit,
                            "retry_hit": retry_hit,
                        }
                    )
            finally:
                if close_after and rconn is not None:
                    rconn.close()

            if delay > 0:
                time.sleep(delay)

        except Exception as exc:
            with state.lock:
                state.status_banner = f"Reconnect after DB error: {str(exc)[:70]}"
            for c in (write_conn, pooled_read_conn):
                if c:
                    try:
                        c.close()
                    except Exception:
                        pass
            write_conn = None
            pooled_read_conn = None
            time.sleep(0.5)

    for c in (write_conn, pooled_read_conn):
        if c:
            try:
                c.close()
            except Exception:
                pass


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def build_ui(state: LabState) -> Layout:
    with state.lock:
        mode = state.sync_mode
        paused = state.paused
        noise_cnt = NOISE_LEVELS[state.noise_level_idx]
        noise_wps = state.noise_wps
        pooled = state.pooled_reader
        speed_name, speed_sec = SPEED_LEVELS[state.speed_idx]
        applier_cnt = APPLIER_LEVELS[state.applier_idx]
        hits = state.hits
        misses = state.misses
        retries = state.retries_found
        same_node = state.same_node_reads
        w_list = list(state.write_ms)
        r_list = list(state.read_ms)
        events = list(state.events)
        metrics = dict(state.node_metrics)
        banner = state.status_banner

    total = hits + misses
    hit_pct = (hits / total * 100.0) if total else 100.0
    w_p50 = statistics.median(w_list) if w_list else 0.0
    w_p95 = pct(w_list, 95)
    r_p50 = statistics.median(r_list) if r_list else 0.0
    r_p95 = pct(r_list, 95)

    # Header panel
    ver = next((m.get("version") for m in metrics.values() if m.get("ok") and m.get("version")), "PXC")
    header_txt = Text()
    header_txt.append(f" PXC {ver} + HAProxy Read-After-Write Lab ", style="bold white on blue")
    header_txt.append("  ")
    header_txt.append(f"Writer: {WRITER_HOST}:{WRITER_PORT}", style="bold magenta")
    header_txt.append("  ->  ")
    header_txt.append(f"Replica: {READER_HOST}:{READER_PORT}", style="bold cyan")
    header_txt.append("  |  ")
    if paused:
        header_txt.append("PAUSED", style="bold black on yellow")
    else:
        header_txt.append("LIVE", style="bold black on green")
    header_txt.append(f"  |  {banner}", style="dim")

    # Top-left: Per-Node Galera Telemetry Table (like PMM Galera Node Summary)
    node_tbl = Table(box=None, expand=True, padding=(0, 1))
    node_tbl.add_column("Node", style="bold", no_wrap=True)
    node_tbl.add_column("Role", no_wrap=True)
    node_tbl.add_column("State", no_wrap=True)
    node_tbl.add_column("recv_q", justify="right", no_wrap=True)
    node_tbl.add_column("avg", justify="right", no_wrap=True)
    node_tbl.add_column("FC%", justify="right", no_wrap=True)
    node_tbl.add_column("Appliers", justify="right", no_wrap=True)

    for n in PXC_NODES:
        n = n.strip()
        m = metrics.get(n)
        if not m or not m.get("ok"):
            node_tbl.add_row(n, "?", "[red]connecting[/red]", "-", "-", "-", "-")
            continue
        role_style = "magenta" if m["role"] == "WRITER" else "cyan"
        q_val = m["recv_q"]
        q_style = "bold red" if q_val > 5 else ("yellow" if q_val > 0 else "green")
        fc_pct = m["fc_paused"] * 100.0
        fc_style = "bold red" if fc_pct > 5 else ("yellow" if fc_pct > 0.1 else "green")
        node_tbl.add_row(
            n,
            f"[{role_style}]{m['role']}[/{role_style}]",
            f"[green]{m['state']}[/green]" if m["state"] == "Synced" else f"[yellow]{m['state']}[/yellow]",
            f"[{q_style}]{q_val}[/{q_style}]",
            f"{m['recv_q_avg']:.1f}",
            f"[{fc_style}]{fc_pct:.1f}%[/{fc_style}]",
            str(m["appliers"]),
        )

    # Top-right: Live Read-After-Write Scoreboard
    score_tbl = Table(box=None, show_header=False, expand=True, padding=(0, 1))
    score_tbl.add_column("Metric", style="bold", no_wrap=True)
    score_tbl.add_column("Value", justify="right", no_wrap=True)
    hit_style = "bold green" if misses == 0 else "bold red"
    score_tbl.add_row("Mode", f"[bold cyan]{SYNC_MODES[mode]['short']}[/bold cyan]")
    score_tbl.add_row("HIT / MISS", f"[{hit_style}]{hits}/{total} HIT ({hit_pct:.1f}%) | {misses} MISS[/{hit_style}]")
    score_tbl.add_row("+50ms Retry OK", f"[yellow]{retries}[/yellow] (transient apply lag)")
    score_tbl.add_row("W / R p50 ms", f"W {w_p50:.1f}ms (p95 {w_p95:.1f}) | R {r_p50:.1f}ms (p95 {r_p95:.1f})")
    score_tbl.add_row("Load / Conn", f"{noise_cnt}w ({noise_wps:.0f}/s) | {'POOLED' if pooled else 'FRESH'} | same={same_node}")

    # Middle: Real-Time Ordered Write -> Read Event Stream
    ev_tbl = Table(box=None, expand=True, padding=(0, 1))
    ev_tbl.add_column("Time", style="dim", width=12, no_wrap=True)
    ev_tbl.add_column("#", width=5, justify="right", no_wrap=True)
    ev_tbl.add_column("1. WRITE (haproxy:3306)", ratio=5, no_wrap=True)
    ev_tbl.add_column("2. READ (haproxy-replicas:3307)", ratio=6, no_wrap=True)
    ev_tbl.add_column("Outcome", width=24, no_wrap=True)

    for e in events[-10:]:
        w_str = f"[magenta]{e['writer']}[/magenta] CALL sp_write_record id={e['id']} [dim]({e['w_ms']:.1f}ms)[/dim]"
        r_str = f"[cyan]{e['reader']}[/cyan] CALL {e['proc']} sw={e['sync']} [dim]({e['r_ms']:.1f}ms)[/dim]"
        if e["hit"]:
            out_str = "[bold green]HIT (row matched)[/bold green]"
        elif e["retry_hit"]:
            out_str = "[bold red]0 ROWS MISS[/bold red] [yellow](+50ms OK)[/yellow]"
        else:
            out_str = "[bold red]0 ROWS MISS (lag>50ms)[/bold red]"
        ev_tbl.add_row(e["ts"], f"#{e['seq']}", w_str, r_str, out_str)

    # Bottom: Knobs & Levers Control Panel WITH Descriptions
    knobs = Table(box=None, show_header=False, expand=True, padding=(0, 1))
    knobs.add_column("Key", style="bold yellow", width=4, no_wrap=True)
    knobs.add_column("Knob / Lever", width=28, no_wrap=True)
    knobs.add_column("What It Does", no_wrap=True, overflow="ellipsis")

    def mark(active: bool, label: str) -> str:
        return f"[bold black on green]{label}[/bold black on green]" if active else label

    knobs.add_row("[0]", mark(mode == "0", "wsrep_sync_wait = 0 (Off)"), SYNC_MODES["0"]["desc"])
    knobs.add_row("[1]", mark(mode == "1", "wsrep_sync_wait = 1 (Sess)"), SYNC_MODES["1"]["desc"])
    knobs.add_row("[2]", mark(mode == "sp", "wsrep_sync_wait = 1 (In SP)"), SYNC_MODES["sp"]["desc"])
    knobs.add_row("[3]", mark(mode == "7", "wsrep_sync_wait = 7 (All)"), SYNC_MODES["7"]["desc"])
    knobs.add_row("[L]", f"Bg Write Load: [bold]{noise_cnt}[/bold] writers", "Cycles 0/4/8/12 concurrent writers on pxc-node1 to fill replica recv_queue & expose lag")
    knobs.add_row("[C]", f"Reader Conn: [bold]{'POOLED' if pooled else 'FRESH'}[/bold]", "POOLED mimics HikariCP warm conn (sub-ms read); FRESH opens new TCP conn per read")
    knobs.add_row("[T]", f"Applier Threads: [bold]{applier_cnt}[/bold]", "Live SET GLOBAL wsrep_applier_threads (1/2/4/8) on replicas to drain recv_queue faster")
    knobs.add_row("[S]", f"Speed: [bold]{speed_name}[/bold] ({int(speed_sec * 1000)}ms)", "Pacing 500/150/0ms  |  [P] Pause/Resume  |  [R] Reset Stats  |  [Q] Quit")

    layout = Layout()
    layout.split_column(
        Layout(Panel(header_txt, box=box.ROUNDED, padding=(0, 1)), size=3),
        Layout(name="top", size=7),
        Layout(
            Panel(ev_tbl, title="Real-Time Execution Stream (Write SP -> Immediate Read SP)", border_style="cyan", padding=(0, 1)),
            ratio=1,
            minimum_size=8,
        ),
        Layout(
            Panel(knobs, title="Interactive Knobs & Levers (Press Key Anytime — Changes Apply Live)", border_style="yellow", padding=(0, 1)),
            size=10,
        ),
    )
    layout["top"].split_row(
        Layout(Panel(node_tbl, title="Live Galera Node Metrics (recv_q & Appliers)", border_style="magenta", padding=(0, 1)), ratio=1),
        Layout(Panel(score_tbl, title="Read-After-Write Scoreboard", border_style="green", padding=(0, 1)), ratio=1),
    )
    return layout


def handle_key(ch: str, state: LabState, noise: NoiseController):
    k = ch.lower()
    if k == "q":
        state.running = False
    elif k == "0":
        with state.lock:
            state.sync_mode = "0"
            state.status_banner = "Switched to wsrep_sync_wait=0 (PXC default: no causality barrier)"
    elif k == "1":
        with state.lock:
            state.sync_mode = "1"
            state.status_banner = "Switched to SESSION wsrep_sync_wait=1 (causal reads before CALL)"
    elif k == "2":
        with state.lock:
            state.sync_mode = "sp"
            state.status_banner = "Switched to sp_read_record_sync() (stored procedure enforces wsrep_sync_wait=1)"
    elif k == "3":
        with state.lock:
            state.sync_mode = "7"
            state.status_banner = "Switched to SESSION wsrep_sync_wait=7 (causality on SELECT + UPDATE/DELETE + INSERT)"
    elif k == "l":
        with state.lock:
            state.noise_level_idx = (state.noise_level_idx + 1) % len(NOISE_LEVELS)
            cnt = NOISE_LEVELS[state.noise_level_idx]
            state.status_banner = f"Background write load set to {cnt} concurrent writer threads"
        noise.set_count(cnt)
    elif k == "c":
        with state.lock:
            state.pooled_reader = not state.pooled_reader
            kind = "POOLED (HikariCP-like warm conn)" if state.pooled_reader else "FRESH (new TCP conn per read)"
            state.status_banner = f"Reader connection mode switched to {kind}"
    elif k == "t":
        with state.lock:
            state.applier_idx = (state.applier_idx + 1) % len(APPLIER_LEVELS)
            cnt = APPLIER_LEVELS[state.applier_idx]
        threading.Thread(target=set_replica_applier_threads, args=(cnt, state), daemon=True).start()
    elif k == "s":
        with state.lock:
            state.speed_idx = (state.speed_idx + 1) % len(SPEED_LEVELS)
            name, sec = SPEED_LEVELS[state.speed_idx]
            state.status_banner = f"Stream speed set to {name} ({int(sec * 1000)}ms delay)"
    elif k == "p":
        with state.lock:
            state.paused = not state.paused
            state.status_banner = "Stream PAUSED (press P to resume)" if state.paused else "Stream RESUMED"
    elif k == "r":
        state.reset_stats()


def main():
    parser = argparse.ArgumentParser(description="Interactive PXC + HAProxy Read-After-Write TUI")
    parser.add_argument("--skip-setup", action="store_true", help="Skip idempotent DB/SP bootstrap check")
    parser.add_argument("--demo-seconds", type=float, default=0.0, help="Auto-exit after N seconds (for non-interactive testing)")
    parser.add_argument("--initial-mode", choices=["0", "1", "sp", "7"], default="0")
    parser.add_argument("--initial-noise", type=int, choices=NOISE_LEVELS, default=0)
    args = parser.parse_args()

    if not args.skip_setup:
        wait_and_setup()

    state = LabState(
        sync_mode=args.initial_mode,
        noise_level_idx=NOISE_LEVELS.index(args.initial_noise),
    )
    noise = NoiseController(state)
    if args.initial_noise > 0:
        noise.set_count(args.initial_noise)

    t_tel = threading.Thread(target=telemetry_loop, args=(state,), daemon=True)
    t_work = threading.Thread(target=workload_loop, args=(state,), daemon=True)
    t_tel.start()
    t_work.start()

    console = Console()
    is_tty = sys.stdin.isatty()
    old_settings = None
    if is_tty:
        old_settings = termios.tcgetattr(sys.stdin)
        tty.setcbreak(sys.stdin.fileno())

        def restore_tty():
            try:
                termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old_settings)
            except Exception:
                pass

        atexit.register(restore_tty)

    start_time = time.time()
    try:
        with Live(build_ui(state), console=console, refresh_per_second=6, screen=is_tty) as live:
            while state.running:
                if args.demo_seconds > 0 and (time.time() - start_time) >= args.demo_seconds:
                    state.running = False
                    break
                if is_tty:
                    rlist, _, _ = select.select([sys.stdin], [], [], 0.12)
                    if rlist:
                        ch = sys.stdin.read(1)
                        handle_key(ch, state, noise)
                else:
                    time.sleep(0.15)
                live.update(build_ui(state))
    except KeyboardInterrupt:
        state.running = False
    finally:
        state.running = False
        noise.stop_all()
        if old_settings is not None:
            try:
                termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old_settings)
            except Exception:
                pass


if __name__ == "__main__":
    main()
