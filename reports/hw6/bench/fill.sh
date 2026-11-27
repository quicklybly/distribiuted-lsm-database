#!/usr/bin/env bash
# Usage: ./fill.sh <rps> <duration>: PUTs rps x duration new keys of VALUE_SIZE bytes (profiled)
set -euo pipefail
source "$(dirname "$0")/env.sh"
RATE=${1:?rps}
DURATION=${2:?duration, e.g. 80s}
OUT="$RESULTS/fill"
mkdir -p "$OUT"

docker compose --profile load build -q wrk
server_up
cgroup_snapshot "$SERVER" "$OUT/fill.cgroup-before.txt"
prof_start "$SERVER"
docker compose --profile load run --rm -T -e VALUE_SIZE="${VALUE_SIZE:-4000}" wrk \
    -t6 -c96 -d"$DURATION" -R"$RATE" -L -s /wrk/fill.lua "http://$SERVER:8080" | tee "$OUT/fill.txt"
prof_stop "$SERVER" "$OUT/fill.$SERVER.jfr"
cgroup_snapshot "$SERVER" "$OUT/fill.cgroup-after.txt"
# restart flushes the memtable, the data dir then holds everything
docker stop -t 900 "$SERVER" > /dev/null
docker compose start server > /dev/null
sleep 3
docker exec "$SERVER" sh -c 'du -sh /var/lib/highload; ls /var/lib/highload | wc -l' | tee "$OUT/data-dir.txt"
