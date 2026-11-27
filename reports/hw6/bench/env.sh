#!/usr/bin/env bash
# Shared setup for the hw6 scripts (sourced). Separate compose project: own data volume and network.
# Node config is the hw5 one (reports/hw5/wrk/cluster.sh defaults), only the node count differs (1, range is local):
#   G1 MaxGCPauseMillis=10, HEAP 2g, MEM_LIMIT 4g, CPUS 4 on cores 0-3, FLUSH_THRESHOLD_MB 128,
#   WORKERS 8, COORDINATORS 4, client (wrk2 / curl) on cores 12-15.
# Env: CHUNK (RANGE_CHUNK_BYTES, default 65536)

BENCH=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$BENCH/../../.." && pwd)
RESULTS="$BENCH/../results"
export COMPOSE_PROJECT_NAME=hw6
export COMPOSE_FILE="$ROOT/compose.yaml"
export WRK_DIR="$BENCH"
export CPUS=4 CPUSET=0-3 HEAP=2g MEM_LIMIT=4g FLUSH_THRESHOLD_MB=128 WORKERS=8 COORDINATORS=4
export GC_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=10"
CLIENT_CPUSET=12-15
export WRK_CPUSET=$CLIENT_CPUSET
NETWORK=hw6_default
SERVER=hl-server
RANGE_URL="http://$SERVER:8080/v0/entities?start=k"

source "$ROOT/reports/hw5/wrk/profile.sh"

# server_up [chunk bytes]: recreates the server (data volume is kept), waits until it answers
# Stops explicitly first: shutdown flushes / compacts the DB, which takes longer than compose's stop_grace_period
server_up() {
    docker stop -t 900 "$SERVER" > /dev/null 2>&1 || true
    RANGE_CHUNK_BYTES=${1:-65536} docker compose up -d --force-recreate --wait server > /dev/null 2>&1 \
        || RANGE_CHUNK_BYTES=${1:-65536} docker compose up -d --force-recreate server > /dev/null
    until curl -s -o /dev/null "http://localhost:8080/v0/entity?id=ping"; do sleep 0.5; done
    prof_install "$SERVER"
}

# client <docker run args...> -- curl args: curl container on the server network and client cores
client() {
    docker run --rm --network "$NETWORK" --cpuset-cpus "$CLIENT_CPUSET" "$@"
}
