#!/usr/bin/env bash
# Usage: ./stalled.sh <clients> <seconds>: N almost stalled readers (1 KB/s) of the full range at once.
# Live heap (after a full GC) before and with the readers: each open stream should cost about one chunk buffer.
set -euo pipefail
source "$(dirname "$0")/env.sh"
N=${1:?clients}
HOLD=${2:-20}
CHUNK=${CHUNK:-65536}
OUT="$RESULTS/stalled-$N-$CHUNK"
NAME=hw6-stalled
mkdir -p "$OUT"

live_heap() {
    docker exec "$SERVER" /opt/async-profiler/bin/asprof jcmd 1 GC.run > /dev/null
    docker exec "$SERVER" /opt/async-profiler/bin/asprof jcmd 1 GC.heap_info > "$1"
}

server_up "$CHUNK"
docker rm -f "$NAME" > /dev/null 2>&1 || true
live_heap "$OUT/heap-before.txt"
cgroup_snapshot "$SERVER" "$OUT/cgroup-before.txt"
docker run -d --name "$NAME" --network "$NETWORK" --cpuset-cpus "$CLIENT_CPUSET" --entrypoint sh curlimages/curl \
    -c "for i in \$(seq $N); do curl -s --limit-rate 1K -o /dev/null '$RANGE_URL' & done; sleep 3600" > /dev/null
sleep "$HOLD"
live_heap "$OUT/heap-with-readers.txt"
cgroup_snapshot "$SERVER" "$OUT/cgroup-with-readers.txt"
docker exec "$SERVER" sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null' > "$OUT/server-sockets.txt"
docker rm -f "$NAME" > /dev/null
sleep 3
live_heap "$OUT/heap-after.txt"
docker logs "$SERVER" 2>&1 | grep -E '\[gc' > "$OUT/gc.log" || true
grep -h -A1 "garbage-first heap" "$OUT"/heap-{before,with-readers,after}.txt
