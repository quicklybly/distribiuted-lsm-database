#!/usr/bin/env bash
# Usage: ./peak.sh <chunk bytes> <start_rps> <step_rps> <end_rps> <duration>
# Two wrk2 processes at once, each with its own criteria:
#   GET:   ramped rate, -t4 -c86 on CLIENT_CPUSET; breaks on actual < TOLERANCE x target or any 5xx / socket error
#   range: fixed RANGE_RPS, -t2 -c10 (10% of the connections) on RANGE_CPUSET; breaks on the same rate rule
#          or any non-2xx / socket error,
#          latency is the time of one whole range (10-100% of keys)
# Server is profiled per step.
set -euo pipefail
source "$(dirname "$0")/env.sh"
CHUNK=${1:?chunk bytes}
START=${2:?start rps}
STEP=${3:?step rps}
END=${4:?end rps}
DURATION=${5:?duration, e.g. 60s}
RANGE_RPS=${RANGE_RPS:-1}
RANGE_CPUSET=${RANGE_CPUSET:-8-11}
TOLERANCE=${TOLERANCE:-0.95}
OUT="$RESULTS/peak-$CHUNK"
mkdir -p "$OUT"
SUMMARY="$OUT/summary.tsv"

wrk2() {
    local cpuset=$1 share=$2
    shift 2
    docker run --rm --network "$NETWORK" --cpuset-cpus "$cpuset" -v "$BENCH:/wrk:ro" -e RANGE_SHARE="$share" \
        hl-wrk2 "$@" -L --timeout 120s -s /wrk/hybrid.lua "http://$SERVER:8080"
}

# stats <wrk2 output>: actual p50 p90 p99 p99.9 max transfer errors
# errors: 5xx (GET run, misses are 404) or non-2xx (range run) + socket errors
stats() {
    local f=$1 pct
    pct() { awk -v p="$1" '$1 == p {print $2; exit}' "$f"; }
    local non2xx sock
    non2xx=$(awk '/^5xx responses:/ {print $3; found = 1} END {if (!found) print ""}' "$f")
    [[ -n $non2xx ]] || non2xx=$(awk '/Non-2xx or 3xx responses:/ {print $5}' "$f")
    sock=$(awk '/Socket errors:/ {gsub(",", ""); print $4 + $6 + $8 + $10}' "$f")
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s" "$(awk '/^Requests\/sec:/ {print $2}' "$f")" \
        "$(pct 50.000%)" "$(pct 90.000%)" "$(pct 99.000%)" "$(pct 99.900%)" \
        "$(awk '/Latency/ && !/Distribution/ {print $4; exit}' "$f")" \
        "$(awk '/^Transfer\/sec:/ {print $2}' "$f")" $(( ${non2xx:-0} + ${sock:-0} ))
}

broken() {
    local f=$1 target=$2 actual errors
    actual=$(awk '/^Requests\/sec:/ {print $2}' "$f")
    errors=$(stats "$f" | cut -f8)
    (( errors > 0 )) && { echo "!!! breakdown: $errors errors in $(basename "$f")"; return 0; }
    awk -v a="$actual" -v t="$target" -v tol="$TOLERANCE" 'BEGIN { exit !(a < t * tol) }' \
        && { echo "!!! breakdown: actual $actual rps < ${TOLERANCE} * $target in $(basename "$f")"; return 0; }
    return 1
}

docker compose --profile load build -q wrk
server_up "$CHUNK"
printf "get_rps\tget_actual\tget_p50\tget_p90\tget_p99\tget_p99.9\tget_max\tget_transfer\tget_errors\t%b\n" \
    "range_rps\trange_actual\trange_p50\trange_p90\trange_p99\trange_p99.9\trange_max\trange_transfer\trange_errors" \
    > "$SUMMARY"

for (( rate = START; rate <= END; rate += STEP )); do
    echo ">>> chunk $CHUNK: GET $rate rps + range $RANGE_RPS rps for $DURATION"
    cgroup_snapshot "$SERVER" "$OUT/$rate.$SERVER.cgroup-before.txt"
    prof_start "$SERVER"
    wrk2 "$RANGE_CPUSET" 1 -t2 -c10 -d"$DURATION" -R"$RANGE_RPS" > "$OUT/$rate.range.txt" &
    range_pid=$!
    wrk2 "$CLIENT_CPUSET" 0 -t4 -c86 -d"$DURATION" -R"$rate" > "$OUT/$rate.get.txt"
    wait "$range_pid"
    prof_stop "$SERVER" "$OUT/$rate.$SERVER.jfr"
    cgroup_snapshot "$SERVER" "$OUT/$rate.$SERVER.cgroup-after.txt"
    printf "%s\t%s\t%s\t%s\n" "$rate" "$(stats "$OUT/$rate.get.txt")" "$RANGE_RPS" "$(stats "$OUT/$rate.range.txt")" \
        | tee -a "$SUMMARY"
    if broken "$OUT/$rate.get.txt" "$rate" || broken "$OUT/$rate.range.txt" "$RANGE_RPS"; then
        break
    fi
done
docker logs "$SERVER" 2>&1 | grep -E '\[gc' > "$OUT/gc.log" || true

echo "converting profiles..."
prof_convert "$OUT"
column -t "$SUMMARY"
