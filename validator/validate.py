#!/usr/bin/env python3
"""
Real-time PXC Read-After-Write Validator via HAProxy Writer & Replica Endpoints.

Writes via stored procedure (sp_write_record) through the `haproxy` endpoint (port 3306)
and immediately reads via stored procedure (sp_read_record / sp_read_record_sync) through
the `haproxy-replicas` endpoint (port 3307), streaming every operation in real time.
"""

import argparse
import os
import statistics
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

import pymysql


# ANSI colors (auto-disabled if NO_COLOR is set)
USE_COLOR = sys.stdout.isatty() and not os.getenv("NO_COLOR")
RESET = "\033[0m" if USE_COLOR else ""
BOLD = "\033[1m" if USE_COLOR else ""
DIM = "\033[2m" if USE_COLOR else ""
CYAN = "\033[36m" if USE_COLOR else ""
GREEN = "\033[32m" if USE_COLOR else ""
YELLOW = "\033[33m" if USE_COLOR else ""
RED = "\033[31m" if USE_COLOR else ""
MAGENTA = "\033[35m" if USE_COLOR else ""


def connect(host: str, port: int, user: str, password: str, database: str):
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        read_timeout=15,
        write_timeout=15,
    )


def drain_results(cursor):
    """Consume all remaining result sets from a CALL statement to avoid 'Commands out of sync'."""
    while cursor.nextset():
        pass


def fetch_node_info(host: str, port: int, user: str, password: str, database: str) -> dict:
    conn = connect(host, port, user, password, database)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT @@hostname AS host, @@wsrep_sync_wait AS sync_wait, "
                "@@transaction_isolation AS isolation, @@autocommit AS autocommit"
            )
            info = cur.fetchone()
            cur.execute(
                "SHOW STATUS WHERE Variable_name IN ("
                "'wsrep_cluster_size', 'wsrep_local_state_comment', 'wsrep_local_recv_queue')"
            )
            for row in cur.fetchall():
                info[row["Variable_name"]] = row["Value"]
            return info
    finally:
        conn.close()


def background_noise_worker(
    stop_event: threading.Event,
    host: str,
    port: int,
    user: str,
    password: str,
    database: str,
    counter: list,
):
    """Generates concurrent writes on the writer to populate replica applier queues."""
    pad = "x" * 200
    conn = connect(host, port, user, password, database)
    try:
        with conn.cursor() as cur:
            while not stop_event.is_set():
                cur.execute("INSERT INTO background_load (pad) VALUES (%s)", (pad,))
                counter[0] += 1
    except Exception:
        pass
    finally:
        conn.close()


def run_phase(
    label: str,
    mode: str,
    iterations: int,
    delay: float,
    fresh_read_conn: bool,
    noise_writers: int,
    writer_host: str,
    writer_port: int,
    reader_host: str,
    reader_port: int,
    user: str,
    password: str,
    database: str,
) -> dict:
    print(f"\n{BOLD}{CYAN}{'=' * 88}{RESET}")
    print(f"{BOLD}{CYAN}  PHASE: {label}{RESET}")
    print(
        f"{DIM}  Mode={mode} | Iterations={iterations} | Delay={delay}s | "
        f"NoiseWriters={noise_writers} | FreshReaderConn={fresh_read_conn}{RESET}"
    )
    print(f"{BOLD}{CYAN}{'=' * 88}{RESET}\n")

    stop_noise = threading.Event()
    noise_count = [0]
    noise_threads = []
    for _ in range(noise_writers):
        t = threading.Thread(
            target=background_noise_worker,
            args=(stop_noise, writer_host, writer_port, user, password, database, noise_count),
            daemon=True,
        )
        t.start()
        noise_threads.append(t)

    write_conn = connect(writer_host, writer_port, user, password, database)
    read_conn = None if fresh_read_conn else connect(reader_host, reader_port, user, password, database)

    hits = 0
    misses = 0
    recovered_on_retry = 0
    same_node_reads = 0
    writer_nodes = set()
    reader_nodes = set()
    write_latencies_ms = []
    read_latencies_ms = []

    read_proc = "sp_read_record_sync" if mode == "sp" else "sp_read_record"

    try:
        for i in range(1, iterations + 1):
            ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
            key = f"raw-{mode}-{i:04d}-{uuid.uuid4().hex[:8]}"
            payload = f"iteration={i} mode={mode} ts={ts}"

            # 1. WRITE via stored procedure on haproxy writer endpoint
            t0 = time.perf_counter()
            with write_conn.cursor() as wcur:
                wcur.execute("CALL sp_write_record(%s, %s)", (key, payload))
                wrow = wcur.fetchone()
                drain_results(wcur)
            w_ms = (time.perf_counter() - t0) * 1000.0
            write_latencies_ms.append(w_ms)
            writer_node = wrow["writer_node"]
            row_id = wrow["id"]
            writer_nodes.add(writer_node)

            print(
                f"{DIM}[{ts}]{RESET} {BOLD}#{i:03d}{RESET} "
                f"{MAGENTA}WRITE{RESET} -> {writer_host}:{writer_port} "
                f"({BOLD}{writer_node}{RESET}) "
                f"CALL sp_write_record('{key}') "
                f"id={row_id} {DIM}({w_ms:.2f} ms){RESET}",
                flush=True,
            )

            # 2. IMMEDIATE READ via stored procedure on haproxy-replicas endpoint
            rconn = (
                connect(reader_host, reader_port, user, password, database)
                if fresh_read_conn
                else read_conn
            )
            try:
                t1 = time.perf_counter()
                with rconn.cursor() as rcur:
                    if mode == "1":
                        rcur.execute("SET SESSION wsrep_sync_wait = 1")
                    elif mode == "0":
                        rcur.execute("SET SESSION wsrep_sync_wait = 0")
                    rcur.execute(f"CALL {read_proc}(%s)", (key,))
                    rrow = rcur.fetchone()
                    drain_results(rcur)

                    if rrow is None:
                        # Capture reader node identity even when 0 rows came back
                        rcur.execute("SELECT @@hostname AS reader_node, @@wsrep_sync_wait AS sync_wait")
                        meta = rcur.fetchone()
                        reader_node = meta["reader_node"]
                        sync_wait = meta["sync_wait"]
                    else:
                        reader_node = rrow["reader_node"]
                        sync_wait = rrow["sync_wait"]

                r_ms = (time.perf_counter() - t1) * 1000.0
                read_latencies_ms.append(r_ms)
                reader_nodes.add(reader_node)
                if reader_node == writer_node:
                    same_node_reads += 1

                if rrow is not None and rrow["payload"] == payload:
                    hits += 1
                    node_tag = (
                        f"{YELLOW}{reader_node} (SAME AS WRITER!){RESET}"
                        if reader_node == writer_node
                        else f"{BOLD}{reader_node}{RESET}"
                    )
                    print(
                        f"             {GREEN}READ {RESET} <- {reader_host}:{reader_port} "
                        f"({node_tag}, sync_wait={sync_wait}) "
                        f"CALL {read_proc}('{key}') "
                        f"=> {GREEN}HIT{RESET} id={rrow['id']} payload_ok=True "
                        f"{DIM}({r_ms:.2f} ms){RESET}",
                        flush=True,
                    )
                else:
                    misses += 1
                    print(
                        f"             {RED}READ {RESET} <- {reader_host}:{reader_port} "
                        f"({BOLD}{reader_node}{RESET}, sync_wait={sync_wait}) "
                        f"CALL {read_proc}('{key}') "
                        f"=> {RED}{BOLD}0 ROWS (MISS - APPLY LAG!){RESET} "
                        f"{DIM}({r_ms:.2f} ms){RESET}",
                        flush=True,
                    )
                    # Retry after 50ms to confirm row appears once replica applies write-set
                    time.sleep(0.05)
                    with rconn.cursor() as rcur:
                        rcur.execute("CALL sp_read_record(%s)", (key,))
                        retry_row = rcur.fetchone()
                        drain_results(rcur)
                    if retry_row is not None:
                        recovered_on_retry += 1
                        print(
                            f"             {YELLOW}RETRY{RESET} <- +50ms on {retry_row['reader_node']}: "
                            f"{YELLOW}FOUND id={retry_row['id']} (confirmed transient Galera apply lag){RESET}",
                            flush=True,
                        )
            finally:
                if fresh_read_conn:
                    rconn.close()

            if delay > 0 and i < iterations:
                time.sleep(delay)
    finally:
        stop_noise.set()
        for t in noise_threads:
            t.join(timeout=2)
        write_conn.close()
        if read_conn is not None:
            read_conn.close()

    def pct(values, p):
        if not values:
            return 0.0
        s = sorted(values)
        idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
        return s[idx]

    summary = {
        "label": label,
        "mode": mode,
        "iterations": iterations,
        "hits": hits,
        "misses": misses,
        "recovered_on_retry": recovered_on_retry,
        "writer_nodes": sorted(writer_nodes),
        "reader_nodes": sorted(reader_nodes),
        "same_node_reads": same_node_reads,
        "write_p50": statistics.median(write_latencies_ms) if write_latencies_ms else 0.0,
        "write_p95": pct(write_latencies_ms, 95),
        "read_p50": statistics.median(read_latencies_ms) if read_latencies_ms else 0.0,
        "read_p95": pct(read_latencies_ms, 95),
        "noise_writes": noise_count[0],
    }

    status_color = GREEN if misses == 0 else RED
    print(f"\n{BOLD}--- Summary: {label} ---{RESET}")
    print(
        f"  Result:       {status_color}{hits}/{iterations} HIT, {misses} MISS"
        f"{f' ({recovered_on_retry} found on +50ms retry)' if misses else ''}{RESET}"
    )
    print(f"  Writer nodes: {', '.join(summary['writer_nodes'])}")
    print(
        f"  Reader nodes: {', '.join(summary['reader_nodes'])} "
        f"(same-node reads: {same_node_reads})"
    )
    print(
        f"  Latency:      Write p50={summary['write_p50']:.2f}ms p95={summary['write_p95']:.2f}ms | "
        f"Read p50={summary['read_p50']:.2f}ms p95={summary['read_p95']:.2f}ms"
    )
    if noise_writers > 0:
        print(f"  Bg load:      {noise_count[0]} concurrent background writes during phase")
    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Real-time PXC read-after-write validator via HAProxy writer & replica endpoints."
    )
    parser.add_argument("--writer-host", default=os.getenv("WRITER_HOST", "haproxy"))
    parser.add_argument("--writer-port", type=int, default=int(os.getenv("WRITER_PORT", "3306")))
    parser.add_argument("--reader-host", default=os.getenv("READER_HOST", "haproxy-replicas"))
    parser.add_argument("--reader-port", type=int, default=int(os.getenv("READER_PORT", "3307")))
    parser.add_argument("--user", default=os.getenv("DB_USER", "appuser"))
    parser.add_argument("--password", default=os.getenv("DB_PASS", "apppass"))
    parser.add_argument("--database", default=os.getenv("DB_NAME", "raw_test"))
    parser.add_argument(
        "--mode",
        choices=["0", "1", "sp", "compare"],
        default="compare",
        help="0=wsrep_sync_wait=0, 1=session wsrep_sync_wait=1, sp=stored proc sync, compare=run 0 then 1",
    )
    parser.add_argument("--iterations", type=int, default=15, help="Write->read pairs per phase")
    parser.add_argument("--delay", type=float, default=0.25, help="Delay between iterations in seconds (0=max speed)")
    parser.add_argument(
        "--noise-writers",
        type=int,
        default=0,
        help="Concurrent background writer threads to create replica applier lag",
    )
    parser.add_argument(
        "--reuse-reader-conn",
        action="store_true",
        help="Reuse one reader TCP connection instead of opening a new one per read (note: HAProxy balances per connection)",
    )
    args = parser.parse_args()

    print(f"{BOLD}{CYAN}Percona XtraDB Cluster Read-After-Write Live Validator{RESET}")
    print(f"{DIM}Writer endpoint: {args.writer_host}:{args.writer_port}  |  Replica endpoint: {args.reader_host}:{args.reader_port}{RESET}\n")

    # 1. Inspect topology and cluster config on both endpoints
    w_info = fetch_node_info(args.writer_host, args.writer_port, args.user, args.password, args.database)
    r_info_1 = fetch_node_info(args.reader_host, args.reader_port, args.user, args.password, args.database)
    r_info_2 = fetch_node_info(args.reader_host, args.reader_port, args.user, args.password, args.database)

    print(f"{BOLD}Cluster & Endpoint Topology Check:{RESET}")
    print(
        f"  Writer  ({args.writer_host}:{args.writer_port})          -> "
        f"node={BOLD}{w_info['host']}{RESET}, cluster_size={w_info.get('wsrep_cluster_size')}, "
        f"state={w_info.get('wsrep_local_state_comment')}, wsrep_sync_wait={w_info['sync_wait']}, "
        f"isolation={w_info['isolation']}"
    )
    print(
        f"  Replica ({args.reader_host}:{args.reader_port}) probe 1 -> "
        f"node={BOLD}{r_info_1['host']}{RESET}, cluster_size={r_info_1.get('wsrep_cluster_size')}, "
        f"state={r_info_1.get('wsrep_local_state_comment')}, wsrep_sync_wait={r_info_1['sync_wait']}, "
        f"isolation={r_info_1['isolation']}"
    )
    print(
        f"  Replica ({args.reader_host}:{args.reader_port}) probe 2 -> "
        f"node={BOLD}{r_info_2['host']}{RESET}, cluster_size={r_info_2.get('wsrep_cluster_size')}, "
        f"state={r_info_2.get('wsrep_local_state_comment')}, wsrep_sync_wait={r_info_2['sync_wait']}, "
        f"isolation={r_info_2['isolation']}"
    )

    fresh_read_conn = not args.reuse_reader_conn

    if args.mode == "compare":
        run_phase(
            label="Cluster Default (wsrep_sync_wait = 0) via sp_write_record -> sp_read_record",
            mode="0",
            iterations=args.iterations,
            delay=args.delay,
            fresh_read_conn=fresh_read_conn,
            noise_writers=args.noise_writers,
            writer_host=args.writer_host,
            writer_port=args.writer_port,
            reader_host=args.reader_host,
            reader_port=args.reader_port,
            user=args.user,
            password=args.password,
            database=args.database,
        )
        run_phase(
            label="Causal Reads Enabled (wsrep_sync_wait = 1) via sp_write_record -> sp_read_record_sync",
            mode="sp",
            iterations=args.iterations,
            delay=args.delay,
            fresh_read_conn=fresh_read_conn,
            noise_writers=args.noise_writers,
            writer_host=args.writer_host,
            writer_port=args.writer_port,
            reader_host=args.reader_host,
            reader_port=args.reader_port,
            user=args.user,
            password=args.password,
            database=args.database,
        )
    else:
        labels = {
            "0": "wsrep_sync_wait = 0 via sp_write_record -> sp_read_record",
            "1": "Session wsrep_sync_wait = 1 via sp_write_record -> sp_read_record",
            "sp": "Stored Procedure wsrep_sync_wait = 1 via sp_write_record -> sp_read_record_sync",
        }
        run_phase(
            label=labels[args.mode],
            mode=args.mode,
            iterations=args.iterations,
            delay=args.delay,
            fresh_read_conn=fresh_read_conn,
            noise_writers=args.noise_writers,
            writer_host=args.writer_host,
            writer_port=args.writer_port,
            reader_host=args.reader_host,
            reader_port=args.reader_port,
            user=args.user,
            password=args.password,
            database=args.database,
        )


if __name__ == "__main__":
    main()
