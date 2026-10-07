#!/usr/bin/env bash
# Runs the PUT (or GET, LOAD=get) ramp for every (flush threshold, GC) combination.
# The data volume is kept between runs: each run continues on the DB left by the previous one,
# compacted on the previous container's shutdown.
#
# Usage: ./matrix.sh [start_rps] [step_rps] [end_rps] [duration]
#   defaults: 5000 1000 10000 1m
# Env: THRESHOLDS (default "1 4 8 16", MB), GCS (default "serial g1"),
#      CONFIGS (explicit "<mb>:<gc>[:<mem_limit>]" list, e.g. "4:g1 8:serial:384m"; overrides THRESHOLDS × GCS;
#               mem_limit defaults to compose.yaml's and is appended to the result name when set),
#      NAME_SUFFIX (appended to result folder names),
#      WARMUP (e.g. 1m: unrecorded, unprofiled load at start_rps before the ramp, lets JIT settle),
#      plus ramp.sh env vars (e.g. PROFILE=1)
set -uo pipefail

START=${1:-5000}
STEP=${2:-1000}
END=${3:-10000}
DURATION=${4:-1m}
THRESHOLDS=${THRESHOLDS:-1 4 8 16}
GCS=${GCS:-serial g1}
NAME_SUFFIX=${NAME_SUFFIX:-}
LOAD=${LOAD:-put}

if [[ -z ${CONFIGS:-} ]]; then
    CONFIGS=""
    for gc in $GCS; do
        for mb in $THRESHOLDS; do
            CONFIGS+="$mb:$gc "
        done
    done
fi

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$DIR/../../.." && pwd)
RESULTS="$DIR/../results"

gc_opts() {
    case "$1" in
        serial) echo "-XX:+UseSerialGC" ;;
        g1) echo "-XX:+UseG1GC" ;;
        *) echo "unknown gc: $1" >&2; exit 1 ;;
    esac
}

wait_ready() {
    for _ in $(seq 1 60); do
        curl -s -o /dev/null "http://localhost:8080/v0/entity?id=ping" && return 0
        sleep 1
    done
    echo "server did not start" >&2
    return 1
}

sstables() {
    docker exec hl-server sh -c 'find /var/lib/highload -name "*.data" | wc -l; du -sh /var/lib/highload | cut -f1' | paste -sd' ' -
}

docker compose -f "$ROOT/compose.yaml" build

names=()
for config in $CONFIGS; do
    IFS=: read -r mb gc mem <<< "$config"
    name="${LOAD}-${mb}mb-${gc}${mem:+-$mem}-ramp-${START}-${END}-step-${STEP}${NAME_SUFFIX}"
    names+=("$name")
    echo "=== $name"

    FLUSH_THRESHOLD_MB=$mb GC_OPTS=$(gc_opts "$gc") MEM_LIMIT=${mem:-256m} \
        docker compose -f "$ROOT/compose.yaml" up -d --force-recreate
    wait_ready || continue

    if [[ -n ${WARMUP:-} ]]; then
        echo ">>> warmup @ $START rps for $WARMUP (not recorded)"
        wrk2 -t"${THREADS:-1}" -c"${CONNECTIONS:-1}" -d"$WARMUP" -R"$START" -s "$DIR/$LOAD.lua" http://localhost:8080 \
            | grep -E "^Requests/sec|5xx"
    fi

    before=$(sstables)
    OUT_NAME=$name "$DIR/ramp.sh" "$LOAD" "$START" "$STEP" "$END" "$DURATION" || echo "ramp failed: $name" >&2
    after=$(sstables)

    # Stop explicitly: shutdown compacts the DB, which takes longer than compose's stop_grace_period
    docker stop -t 900 hl-server > /dev/null

    out="$RESULTS/$name"
    docker logs hl-server > "$out/server.log" 2>&1
    grep -E '\[gc' "$out/server.log" > "$out/gc.log" || true
    {
        echo "flush_threshold_mb=$mb"
        echo "gc=$gc"
        echo "mem_limit=${mem:-256m}"
        echo "warmup=${WARMUP:-none}"
        echo "sstables_and_size_before=$before"
        echo "sstables_and_size_after=$after"
        echo "shutdown: $(grep -o 'DAO closed in [0-9]* ms' "$out/server.log")"
    } > "$out/meta.txt"
done

echo
for name in "${names[@]}"; do
    echo "=== $name"
    column -t "$RESULTS/$name/summary.tsv"
done
