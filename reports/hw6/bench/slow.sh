#!/usr/bin/env bash
# Usage: ./slow.sh <curl --limit-rate> <seconds>: one slow reader of the full range, sampled every second.
# samples.tsv: client bytes on disk, client socket rx_queue, server socket tx_queue, server cgroup anon / file.
# The server is ahead of the client by tx_queue + rx_queue + at most one chunk.
set -euo pipefail
source "$(dirname "$0")/env.sh"
RATE=${1:?rate, e.g. 1M}
SECONDS_TOTAL=${2:?seconds}
CHUNK=${CHUNK:-65536}
OUT="$RESULTS/slow-$RATE"
NAME=hw6-slow
mkdir -p "$OUT"

# queues <container> <server|client>: tx and rx queue bytes of established sockets from / to :8080
queues() {
    docker exec "$1" cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | awk -v side="$2" '
        function hex(h,   i, n) { n = 0; for (i = 1; i <= length(h); i++) n = n * 16 + index("0123456789ABCDEF", substr(h, i, 1)) - 1; return n }
        $4 == "01" && ((side == "server" && $2 ~ /:1F90$/) || (side == "client" && $3 ~ /:1F90$/)) {
            split($5, q, ":"); tx += hex(q[1]); rx += hex(q[2])
        } END { printf "%d\t%d", tx, rx }'
}

server_up "$CHUNK"
docker rm -f "$NAME" > /dev/null 2>&1 || true
PROF_EVENTS="-e cpu --alloc 512k --lock 10us --wall 20ms"
cgroup_snapshot "$SERVER" "$OUT/cgroup-before.txt"
prof_start "$SERVER"
docker run -d --name "$NAME" --network "$NETWORK" --cpuset-cpus "$CLIENT_CPUSET" --entrypoint sh curlimages/curl \
    -c "curl -s --limit-rate $RATE -o /tmp/body '$RANGE_URL'; sleep 3600" > /dev/null

printf "t\tclient_bytes\tclient_rx_queue\tclient_tx_queue\tserver_tx_queue\tserver_rx_queue\tserver_anon\tserver_file\n" \
    > "$OUT/samples.tsv"
start=$(date +%s)
for (( i = 1; i <= SECONDS_TOTAL; i++ )); do
    sleep 1
    bytes=$(docker exec "$NAME" stat -c %s /tmp/body 2>/dev/null || echo 0)
    client_q=$(queues "$NAME" client)
    server_q=$(queues "$SERVER" server)
    mem=$(docker exec "$SERVER" grep -E '^(anon|file) ' /sys/fs/cgroup/memory.stat | awk '{printf "%s%s", sep, $2; sep="\t"}')
    printf "%s\t%s\t%s\t%s\t%s\n" "$(( $(date +%s) - start ))" "$bytes" "$(echo "$client_q" | awk -F'\t' '{print $2 "\t" $1}')" \
        "$server_q" "$mem" >> "$OUT/samples.tsv"
done
docker exec "$SERVER" /opt/async-profiler/bin/asprof jcmd 1 GC.heap_info > "$OUT/heap-info.txt" 2>&1 || true
prof_stop "$SERVER" "$OUT/slow.$SERVER.jfr"
cgroup_snapshot "$SERVER" "$OUT/cgroup-after.txt"
docker rm -f "$NAME" > /dev/null
docker logs "$SERVER" 2>&1 | grep -E '\[gc' > "$OUT/gc.log" || true
column -t "$OUT/samples.tsv" | sed -n '1p;2p;$p'
