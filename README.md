# PXC + HAProxy Read-After-Write Interactive Lab

A self-contained Docker lab for **macOS** and **Windows (WSL2)** that stands up a **3-node Percona XtraDB Cluster 8.4.6** behind **HAProxy** (mirroring the Percona Kubernetes Operator's `haproxy` writer and `haproxy-replicas` reader endpoints), provisions test tables and stored procedures across all 3 nodes, and launches a **real-time interactive Terminal UI (TUI)** to test and demonstrate Galera `wsrep_sync_wait` read-after-write consistency live.

---

## Architecture

- **3 PXC 8.4.6 nodes** (native multi-arch `arm64` + `amd64`): `pxc-node1` (writer), `pxc-node2` (replica 1), `pxc-node3` (replica 2)
- **HAProxy** (`haproxy:3.0-alpine`):
  - `haproxy:3306` (host `localhost:13306`) → routes writes to `pxc-node1` (`pxc-node2`/`pxc-node3` as backups)
  - `haproxy-replicas:3307` (host `localhost:13307`) → round-robins reads across `pxc-node2` and `pxc-node3` (`pxc-node1` as backup)
  - Live stats UI: `http://localhost:8404/stats`
- **Stored Procedures** (in `raw_test`, replicated across every node):
  - `sp_write_record(p_key, p_payload)` — inserts row + writer hostname
  - `sp_read_record(p_key)` — selects row using the session's active `wsrep_sync_wait`
  - `sp_read_record_sync(p_key)` — toggles `SESSION wsrep_sync_wait = 1` inside the stored procedure before selecting

---

## How to Download & Run

### Option 1: macOS (Apple Silicon & Intel)

#### Prerequisites
Install **either**:
- **Docker Desktop for Mac** (`docker compose` included), **or**
- **Colima + Docker CLI via Homebrew**:
  ```bash
  brew install colima docker docker-compose
  brew link docker
  ```
  *(Ensure Docker has at least **4 CPUs** and **8 GB RAM** allocated for the 3-node PXC cluster.)*

#### Download & Start
```bash
git clone https://github.com/cglendenning/haproxy-replica.git haproxy-replica
cd haproxy-replica
./start-lab.sh
```
> If you use Colima and it isn't running yet, `./start-lab.sh` will automatically start Colima (`4 CPU / 8 GB RAM`) for you.

---

### Option 2: Windows (WSL2)

#### Prerequisites
1. Install **WSL2** with a Linux distro (e.g., Ubuntu):
   ```powershell
   wsl --install -d Ubuntu
   ```
2. Install **Docker Desktop for Windows**, open **Settings → Resources → WSL Integration**, and enable integration for your WSL2 distro (e.g., Ubuntu).
   *(Alternatively, run native Docker Engine + Compose plugin inside WSL2.)*

#### Download & Start (Inside Your WSL2 Terminal)
> **Important:** Clone the repository inside your **Linux home directory (`~`)** rather than `/mnt/c/...` for fast Docker bind mounts and clean Unix permissions/line endings.

```bash
cd ~
git clone https://github.com/cglendenning/haproxy-replica.git haproxy-replica
cd haproxy-replica
chmod +x start-lab.sh
./start-lab.sh
```
> Because this repo includes `.gitattributes` enforcing `LF` line endings, shell scripts will not break with CRLF errors on WSL. Once running, open `http://localhost:8404/stats` in your Windows browser to view the HAProxy backend dashboard.

---

## What `./start-lab.sh` Does Automatically
1. Detects `docker compose` (v2) or `docker-compose` (standalone) and verifies the Docker daemon is running.
2. Pulls/builds and starts `pxc-node1`, `pxc-node2`, `pxc-node3`, and `pxc-haproxy`.
3. Waits for `wsrep_cluster_size = 3` (`Synced`) and idempotently provisions the `raw_test` schema, tables, user grants, and stored procedures across all 3 nodes.
4. Opens the live real-time TUI.

---

## 60-Second Team Demo Walkthrough

Once the TUI opens:
1. **Baseline (light load):** Starts on **`[0]` `wsrep_sync_wait = 0`** with `0` background writers — reads through `haproxy-replicas` succeed near 100% in `<1 ms`.
2. **Expose real Galera apply lag:** Press **`L`** repeatedly to ramp background load to **`12 writers`** (with reader connection on **`POOLED`**, mimicking HikariCP). Watch replica **`recv_q`** climb in the top-left Galera panel and **`0 ROWS MISS`** appear in real time in the stream (with `+50ms OK` proving the row existed right after the applier caught up).
3. **Fix it live with causal reads:** Press **`R`** to reset counters, then press **`1`** (session `wsrep_sync_wait = 1`, like HikariCP `connectionInitSql`) or **`2`** (`sp_read_record_sync` inside the stored procedure). Watch hits immediately return to **100% (`0 MISS`)**, while read latency reflects the exact milliseconds spent waiting for the receive queue to drain.
4. **Tune replica appliers live:** Press **`T`** to raise `wsrep_applier_threads` (`2 → 4 → 8`) on `pxc-node2` and `pxc-node3` and watch `recv_q` and causal read latency drop.

---

## Live TUI Keystroke Controls

| Key | Knob / Lever | What It Does |
| :---: | :--- | :--- |
| **`0`** | `wsrep_sync_wait = 0` (Default) | PXC default. Replica reads InnoDB immediately without waiting for `recv_queue` to apply. Fastest reads, can return **0 rows** under load. |
| **`1`** | `wsrep_sync_wait = 1` (Session) | Sets `SET SESSION wsrep_sync_wait = 1` before `CALL sp_read_record()`. Replica waits until prior certified writes apply before reading. |
| **`2`** | `wsrep_sync_wait = 1` (In SP) | Calls `sp_read_record_sync()`, toggling `SESSION wsrep_sync_wait = 1` inside the stored procedure itself (no Java/pool changes needed). |
| **`3`** | `wsrep_sync_wait = 7` (All DML) | Bitmask `1+2+4`: enforces causality barrier on `SELECT`, `UPDATE/DELETE`, and `INSERT/REPLACE`. |
| **`L`** | Background Write Load (`0/4/8/12`) | Spawns concurrent writers against `haproxy:3306` to populate replica `wsrep_local_recv_queue` and expose apply lag. |
| **`C`** | Reader Conn (`POOLED` / `FRESH`) | `POOLED` reuses a warm TCP connection like HikariCP (sub-ms read after write); `FRESH` opens a new TCP connection per read (round-robins replicas). |
| **`T`** | Applier Threads (`1/2/4/8`) | Runs `SET GLOBAL wsrep_applier_threads = N` live on `pxc-node2` & `pxc-node3` to drain `recv_queue` faster. |
| **`S`** | Stream Speed (`Slow` / `Medium` / `Fast`) | Cycles pacing (`500ms` / `150ms` / `0ms`). |
| **`P`** | Pause / Resume | Freezes the stream for inspection or discussion. |
| **`R`** | Reset Counters | Resets HIT/MISS and latency stats for clean A/B comparisons. |
| **`Q`** | Quit | Exits the TUI cleanly (containers stay running for fast re-entry). |

---

## Non-Interactive Batch Mode & Cleanup

```bash
# Scripted A/B comparison (wsrep_sync_wait=0 vs 1 under pooled concurrent load)
./start-lab.sh --batch --mode compare --iterations 30 --delay 0 --noise-writers 12 --reuse-reader-conn

# Stop and remove all containers, networks, and volumes
./start-lab.sh --down
```

## Troubleshooting
- **First startup takes ~60–90 seconds** while Docker pulls `percona/percona-xtradb-cluster:8.4.6` and `pxc-node2`/`pxc-node3` complete their initial SST join. Subsequent runs of `./start-lab.sh` launch the TUI in seconds.
- **Port conflicts:** Host ports `13306` (writer), `13307` (replicas), and `8404` (HAProxy stats) are exposed on `localhost`. Adjust them in `docker-compose.yml` if needed.
- **Line endings on Windows:** Always run `./start-lab.sh` from inside WSL2 (not PowerShell/CMD). If files were copied from Windows with CRLF endings, run `sed -i 's/\r$//' start-lab.sh`.
