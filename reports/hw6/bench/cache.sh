#!/usr/bin/env bash
# Usage: ./cache.sh [runs]: why the first full-range read after a restart is faster.
# RUNS (default 3) sequential reads by a fast client, server cgroup memory.stat sampled every second:
# page cache size vs the limit, direct / kswapd reclaim, faults, refaults, reads of the VM disk (/proc/diskstats
# is not namespaced: vda is the Docker VM disk, a file on the macOS host).
# COLD=1: drop the VM page cache first (privileged container, cache only).
set -euo pipefail
source "$(dirname "$0")/env.sh"
RUNS=${1:-3}
CHUNK=${CHUNK:-65536}
OUT="$RESULTS/cache-$CHUNK"
mkdir -p "$OUT"
FIELDS="anon file file_mapped active_file inactive_file pgfault pgmajfault pgscan_kswapd pgscan_direct pgsteal_kswapd pgsteal_direct workingset_refault_file workingset_activate_file"

server_up "$CHUNK"
if [[ ${COLD:-0} == 1 ]]; then
    docker run --rm --privileged alpine sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
    OUT="$OUT-cold"
    mkdir -p "$OUT"
fi
{
    printf "t"; for f in $FIELDS; do printf "\t%s" "$f"; done; printf "\tusage_usec\tvda_read_sectors\tvda_read_ms\n"
    start=$(date +%s.%N)
    while :; do
        { docker exec "$SERVER" sh -c 'cat /sys/fs/cgroup/memory.stat; grep usage_usec /sys/fs/cgroup/cpu.stat; cat /proc/diskstats' || true; } \
            | awk -v t="$(echo "$(date +%s.%N) - $start" | bc)" -v fields="$FIELDS usage_usec vda_read_sectors vda_read_ms" '
                NF == 2 { v[$1] = $2 }
                $3 == "vda" { v["vda_read_sectors"] = $6; v["vda_read_ms"] = $7 }
                END { n = split(fields, f, " "); printf "%.1f", t; for (i = 1; i <= n; i++) printf "\t%s", v[f[i]]; print "" }'
        sleep 1
    done
} > "$OUT/samples.tsv" &
sampler=$!
trap 'kill $sampler 2> /dev/null || true' EXIT
sleep 2
printf "run\tstart_s\tbytes\ttime_s\tspeed_Bps\n" > "$OUT/runs.tsv"
t0=$(date +%s.%N)
for (( i = 1; i <= RUNS; i++ )); do
    s=$(echo "$(date +%s.%N) - $t0 + 2" | bc)
    r=$(client curlimages/curl -s -o /dev/null -w '%{size_download}\t%{time_total}\t%{speed_download}' "$RANGE_URL")
    printf "%s\t%.1f\t%s\n" "$i" "$s" "$r" | tee -a "$OUT/runs.tsv"
    sleep 2
done
kill $sampler
docker logs "$SERVER" 2>&1 | grep -E '\[gc' > "$OUT/gc.log" || true
