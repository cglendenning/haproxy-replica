#!/usr/bin/env python3
"""
Idempotent PXC database, user, table, and stored-procedure bootstrapper.
Runs against the writer endpoint (haproxy:3306); PXC replicates all DDL to pxc-node2 & pxc-node3 via TOI.
"""

import os
import sys
import time
import pymysql


WRITER_HOST = os.getenv("WRITER_HOST", "haproxy")
WRITER_PORT = int(os.getenv("WRITER_PORT", "3306"))
ROOT_PASS = os.getenv("MYSQL_ROOT_PASSWORD", "rootpassword")


SETUP_STATEMENTS = [
    "CREATE DATABASE IF NOT EXISTS raw_test",
    "CREATE USER IF NOT EXISTS 'haproxy_check'@'%' IDENTIFIED WITH mysql_native_password BY ''",
    "CREATE USER IF NOT EXISTS 'appuser'@'%' IDENTIFIED WITH mysql_native_password BY 'apppass'",
    "GRANT ALL PRIVILEGES ON raw_test.* TO 'appuser'@'%'",
    "GRANT PROCESS, REPLICATION CLIENT, SYSTEM_VARIABLES_ADMIN ON *.* TO 'appuser'@'%'",
    "FLUSH PRIVILEGES",
    """
    CREATE TABLE IF NOT EXISTS raw_test.records (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        record_key VARCHAR(64) NOT NULL UNIQUE,
        payload VARCHAR(255) NOT NULL,
        writer_node VARCHAR(64) NOT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS raw_test.background_load (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        pad VARCHAR(255) NOT NULL,
        created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
    ) ENGINE=InnoDB
    """,
    "DROP PROCEDURE IF EXISTS raw_test.sp_write_record",
    """
    CREATE PROCEDURE raw_test.sp_write_record(
        IN p_key VARCHAR(64),
        IN p_payload VARCHAR(255)
    )
    BEGIN
        INSERT INTO raw_test.records (record_key, payload, writer_node)
        VALUES (p_key, p_payload, @@hostname);

        SELECT
            LAST_INSERT_ID() AS id,
            p_key AS record_key,
            p_payload AS payload,
            @@hostname AS writer_node,
            @@wsrep_sync_wait AS sync_wait;
    END
    """,
    "DROP PROCEDURE IF EXISTS raw_test.sp_read_record",
    """
    CREATE PROCEDURE raw_test.sp_read_record(
        IN p_key VARCHAR(64)
    )
    BEGIN
        SELECT
            r.id,
            r.record_key,
            r.payload,
            r.writer_node,
            r.created_at,
            @@hostname AS reader_node,
            @@wsrep_sync_wait AS sync_wait,
            CURRENT_TIMESTAMP(6) AS read_at
        FROM raw_test.records r
        WHERE r.record_key = p_key;
    END
    """,
    "DROP PROCEDURE IF EXISTS raw_test.sp_read_record_sync",
    """
    CREATE PROCEDURE raw_test.sp_read_record_sync(
        IN p_key VARCHAR(64)
    )
    BEGIN
        DECLARE v_prev_sync INT DEFAULT 0;
        SET v_prev_sync = @@SESSION.wsrep_sync_wait;
        SET SESSION wsrep_sync_wait = 1;

        SELECT
            r.id,
            r.record_key,
            r.payload,
            r.writer_node,
            r.created_at,
            @@hostname AS reader_node,
            @@wsrep_sync_wait AS sync_wait,
            CURRENT_TIMESTAMP(6) AS read_at
        FROM raw_test.records r
        WHERE r.record_key = p_key;

        SET SESSION wsrep_sync_wait = v_prev_sync;
    END
    """,
]


def wait_and_setup(timeout_sec: int = 90) -> None:
    deadline = time.time() + timeout_sec
    last_err = None
    while time.time() < deadline:
        try:
            conn = pymysql.connect(
                host=WRITER_HOST,
                port=WRITER_PORT,
                user="root",
                password=ROOT_PASS,
                autocommit=True,
                connect_timeout=3,
                read_timeout=10,
            )
            try:
                with conn.cursor() as cur:
                    cur.execute("SHOW STATUS LIKE 'wsrep_cluster_size'")
                    row = cur.fetchone()
                    size = int(row[1]) if row else 0
                    if size < 3:
                        time.sleep(2)
                        continue
                    for stmt in SETUP_STATEMENTS:
                        cur.execute(stmt)
                print(f"[setup] PXC cluster synced (size={size}); schema & stored procedures ready on all nodes.")
                return
            finally:
                conn.close()
        except Exception as exc:
            last_err = exc
            time.sleep(2)
    print(f"[setup] ERROR: timed out waiting for PXC writer {WRITER_HOST}:{WRITER_PORT}: {last_err}", file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    wait_and_setup()
