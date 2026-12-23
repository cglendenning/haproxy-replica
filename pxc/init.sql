-- Executed on bootstrap node (pxc-node1); replicated via SST/TOI to pxc-node2 and pxc-node3

CREATE DATABASE IF NOT EXISTS raw_test;

-- Passwordless user for HAProxy mysql-check
CREATE USER IF NOT EXISTS 'haproxy_check'@'%' IDENTIFIED WITH mysql_native_password BY '';

-- Application / validator user
CREATE USER IF NOT EXISTS 'appuser'@'%' IDENTIFIED WITH mysql_native_password BY 'apppass';
GRANT ALL PRIVILEGES ON raw_test.* TO 'appuser'@'%';
GRANT PROCESS, REPLICATION CLIENT, SYSTEM_VARIABLES_ADMIN ON *.* TO 'appuser'@'%';
FLUSH PRIVILEGES;

USE raw_test;

CREATE TABLE IF NOT EXISTS records (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    record_key VARCHAR(64) NOT NULL UNIQUE,
    payload VARCHAR(255) NOT NULL,
    writer_node VARCHAR(64) NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS background_load (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    pad VARCHAR(255) NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

DELIMITER $$

DROP PROCEDURE IF EXISTS sp_write_record$$
CREATE PROCEDURE sp_write_record(
    IN p_key VARCHAR(64),
    IN p_payload VARCHAR(255)
)
BEGIN
    INSERT INTO records (record_key, payload, writer_node)
    VALUES (p_key, p_payload, @@hostname);

    SELECT
        LAST_INSERT_ID() AS id,
        p_key AS record_key,
        p_payload AS payload,
        @@hostname AS writer_node,
        @@wsrep_sync_wait AS sync_wait;
END$$

DROP PROCEDURE IF EXISTS sp_read_record$$
CREATE PROCEDURE sp_read_record(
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
    FROM records r
    WHERE r.record_key = p_key;
END$$

DROP PROCEDURE IF EXISTS sp_read_record_sync$$
CREATE PROCEDURE sp_read_record_sync(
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
    FROM records r
    WHERE r.record_key = p_key;

    SET SESSION wsrep_sync_wait = v_prev_sync;
END$$

DELIMITER ;
