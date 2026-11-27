#!/usr/bin/env bash
# Usage: ./range.sh <chunk bytes>: REPEAT (default 5) sequential full-range reads by a fast curl client, one profile
set -euo pipefail
source "$(dirname "$0")/env.sh"
CHUNK=${1:?chunk bytes}
REPEAT=${REPEAT:-5}
OUT="$RESULTS/range-$CHUNK"
mkdir -p "$OUT"

server_up "$CHUNK"
cgroup_snapshot "$SERVER" "$OUT/cgroup-before.txt"
prof_start "$SERVER"
printf "run\thttp\tbytes\ttime_s\tspeed_Bps\n" > "$OUT/curl.tsv"
client --entrypoint sh curlimages/curl -c "for i in \$(seq $REPEAT); do
    curl -s -o /dev/null -w \"\$i\t%{http_code}\t%{size_download}\t%{time_total}\t%{speed_download}\n\" '$RANGE_URL'
done" | tee -a "$OUT/curl.tsv"
prof_stop "$SERVER" "$OUT/range.$SERVER.jfr"
cgroup_snapshot "$SERVER" "$OUT/cgroup-after.txt"
docker logs "$SERVER" 2>&1 | grep -E '\[gc' > "$OUT/gc.log" || true
