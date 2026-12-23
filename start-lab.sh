#!/usr/bin/env bash
# Single-command launcher for the PXC + HAProxy Read-After-Write Interactive Lab.
# Works on macOS (Docker Desktop or Colima) and Windows WSL2 (Docker Desktop or native Docker).
set -euo pipefail

cd "$(dirname "$0")"

# 1. Locate Docker CLI (covers standard PATH + Homebrew Cellar fallback on macOS)
if ! command -v docker >/dev/null 2>&1; then
  echo "ERROR: 'docker' CLI not found in PATH." >&2
  echo "  - macOS: install Docker Desktop or run 'brew install docker colima && brew link docker'" >&2
  echo "  - Windows WSL2: enable WSL2 integration in Docker Desktop Settings -> Resources -> WSL Integration" >&2
  exit 1
fi

# 2. Detect Docker Compose v2 plugin ('docker compose') or standalone ('docker-compose')
if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE=(docker-compose)
else
  echo "ERROR: Neither 'docker compose' nor 'docker-compose' was found." >&2
  exit 1
fi

# 3. Handle teardown command
if [ "${1:-}" = "--down" ]; then
  echo "Stopping and removing PXC cluster, HAProxy, and volumes..."
  "${COMPOSE[@]}" --profile tools down -v
  exit 0
fi

# 4. Ensure Docker daemon is running (helpful diagnostics for macOS & WSL2)
if ! docker info >/dev/null 2>&1; then
  if [ "$(uname -s)" = "Darwin" ] && command -v colima >/dev/null 2>&1; then
    echo "Docker daemon is not running; starting Colima (4 CPU, 8GB RAM)..."
    colima start --cpu 4 --memory 8 --disk 40 --vm-type vz
  else
    echo "ERROR: Cannot connect to the Docker daemon." >&2
    if grep -qi microsoft /proc/version 2>/dev/null; then
      echo "  WSL2 detected: start Docker Desktop on Windows and enable WSL integration for this distro." >&2
    else
      echo "  Start Docker Desktop (or Colima on macOS) and re-run ./start-lab.sh" >&2
    fi
    exit 1
  fi
fi

# 5. Stand up the 3-node PXC cluster + HAProxy + build validator TUI image
echo "[1/3] Starting 3-node Percona XtraDB Cluster + HAProxy in Docker..."
"${COMPOSE[@]}" up -d pxc-node1 pxc-node2 pxc-node3 haproxy
"${COMPOSE[@]}" --profile tools build validator

# Detect TTY so interactive TUI runs full-screen in terminals and still works in non-TTY scripts
if [ -t 0 ] && [ -t 1 ]; then
  RUN_TTY_ARGS=()
else
  RUN_TTY_ARGS=(-T)
fi

# 6. Wait for all 3 Galera nodes to sync & bootstrap schema / stored procedures idempotently
echo "[2/3] Waiting for wsrep_cluster_size=3 and verifying tables & stored procedures..."
"${COMPOSE[@]}" --profile tools run --rm -T --entrypoint python validator /app/setup_db.py

# 7. Launch either batch validator (--batch) or the interactive real-time TUI (default)
if [ "${1:-}" = "--batch" ]; then
  shift
  echo "[3/3] Running batch read-after-write validator..."
  exec "${COMPOSE[@]}" --profile tools run --rm ${RUN_TTY_ARGS[@]+"${RUN_TTY_ARGS[@]}"} --entrypoint python validator /app/validate.py "$@"
else
  echo "[3/3] Launching interactive real-time TUI (press Q to quit; HAProxy stats at http://localhost:8404/stats)..."
  exec "${COMPOSE[@]}" --profile tools run --rm ${RUN_TTY_ARGS[@]+"${RUN_TTY_ARGS[@]}"} validator --skip-setup "$@"
fi
