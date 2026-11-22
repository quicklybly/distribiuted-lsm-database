#!/usr/bin/env bash
# Usage: ./ramp.sh <put|get> <start_rps> <step_rps> <end_rps> <duration> [url]
#   e.g. ./ramp.sh put 5000 5000 100000 30s
# Env: KEYSPACE (default 1000000), TOLERANCE (default 0.95 - min actual/target rps ratio),
#      OUT_NAME (results folder name, default <type>-<timestamp>)
#      ERR_TOLERANCE (default 0.00001 = 0.001% - max (5xx + socket errors) / requests ratio)
#      CONNECTIONS / THREADS (wrk2 -c / -t, default 64 / 8)
#      WRK_MODE / WRK_CPUSET / NODES - where wrk2 runs and which nodes it loads (see wrk.sh)
#      PROFILE=1 - record async-profiler cpu/alloc/lock/wall per step and cgroup counters (see profile.sh)
#      CONTAINERS (default "hl-node1 hl-node2") - profiled containers, files are named <rate>.<container>.*
set -euo pipefail

TYPE=${1:?type put|get}
START=${2:?start rps}
STEP=${3:?step rps}
END=${4:?end rps}
DURATION=${5:?duration, e.g. 30s}
URL=${6:-${URL:-}} # default depends on WRK_MODE, see wrk.sh
TOLERANCE=${TOLERANCE:-0.95}
ERR_TOLERANCE=${ERR_TOLERANCE:-0.00001} # 0.001%
CONNECTIONS=${CONNECTIONS:-64}
THREADS=${THREADS:-8}
CONTAINERS=${CONTAINERS:-hl-node1 hl-node2}

DIR=$(cd "$(dirname "$0")" && pwd)
SCRIPT="$DIR/$TYPE.lua"
[[ -f "$SCRIPT" ]] || { echo "unknown type: $TYPE" >&2; exit 1; }
source "$DIR/wrk.sh"
wrk_build

OUT="$DIR/../results/${OUT_NAME:-$TYPE-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
SUMMARY="$OUT/summary.tsv"
PROFILE=${PROFILE:-0}
if [[ $PROFILE == 1 ]]; then
    source "$DIR/profile.sh"
    for c in $CONTAINERS; do
        prof_install "$c"
    done
fi

printf "target_rps\tactual_rps\tp50\tp90\tp99\tp99.9\tmax\tnon2xx\t5xx\tsock_err\n" > "$SUMMARY"

for (( rate = START; rate <= END; rate += STEP )); do
    echo ">>> $TYPE @ $rate rps for $DURATION"
    file="$OUT/$rate.txt"
    if [[ $PROFILE == 1 ]]; then
        for c in $CONTAINERS; do
            cgroup_snapshot "$c" "$OUT/$rate.$c.cgroup-before.txt"
            prof_start "$c"
        done
    fi
    run_wrk2 "$TYPE" -t"$THREADS" -c"$CONNECTIONS" -d"$DURATION" -R"$rate" -L | tee "$file"
    if [[ $PROFILE == 1 ]]; then
        for c in $CONTAINERS; do
            prof_stop "$c" "$OUT/$rate.$c.jfr"
            cgroup_snapshot "$c" "$OUT/$rate.$c.cgroup-after.txt"
        done
    fi

    actual=$(awk '/^Requests\/sec:/ {print $2}' "$file")
    pct() { awk -v p="$1" '$1 == p {print $2; exit}' "$file"; }
    max=$(awk '/Latency/ && !/Distribution/ {print $4; exit}' "$file")
    non2xx=$(awk '/Non-2xx or 3xx responses:/ {print $5}' "$file")
    requests=$(awk '/requests in/ {print $1; exit}' "$file")
    e5xx=$(awk '/^5xx responses:/ {print $3}' "$file")
    # "Socket errors: connect 0, read 0, write 0, timeout 21" -> sum of counters
    sock_err=$(awk '/Socket errors:/ {gsub(",", ""); print $4 + $6 + $8 + $10}' "$file")
    e5xx=${e5xx:-0}; sock_err=${sock_err:-0}
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" "$rate" "$actual" \
        "$(pct 50.000%)" "$(pct 90.000%)" "$(pct 99.000%)" "$(pct 99.900%)" "$max" "${non2xx:-0}" \
        "$e5xx" "$sock_err" >> "$SUMMARY"

    if awk -v e=$((e5xx + sock_err)) -v n="$requests" -v tol="$ERR_TOLERANCE" 'BEGIN { exit !(e > n * tol) }'; then
        echo "!!! breakdown: $e5xx 5xx + $sock_err socket errors of $requests requests > ${ERR_TOLERANCE}, stopping"
        break
    fi

    if awk -v a="$actual" -v t="$rate" -v tol="$TOLERANCE" 'BEGIN { exit !(a < t * tol) }'; then
        echo "!!! breakdown: actual $actual rps < ${TOLERANCE} * $rate target, stopping"
        break
    fi
done

# Convert after the ramp: host CPU spent on conversion must not overlap with wrk2
if [[ $PROFILE == 1 ]]; then
    echo "converting profiles..."
    prof_convert "$OUT"
fi

echo
column -t "$SUMMARY"
echo "results: $OUT"
