#!/usr/bin/env bash
# Runs a list of steps against one three-node cluster, which is started once and not restarted between steps.
#
# Usage: PHASES="<step> ..." ./phases.sh <run name>
#   <name>:<put|get>:<rps>:<duration>[:<key prefix>]  a fixed-rate wrk2 run, recorded and profiled (PROFILE=1);
#                                                     the prefix "@" is the run's outage prefix (o<epoch>-)
#   warmup:<put|get>:<rps>:<duration>                 unrecorded, unprofiled wrk2 run
#   fail | recover                                    docker stop | pause FAIL_NODE, then docker start | unpause it
#   drain                                             wait until FAIL_NODE holds every outage key node1 holds
#   idle:<seconds>                                    no load, lets flushes and compactions settle
#   e.g. PHASES="warmup:put:40000:30s healthy:put:40000:30s fail outage:put:40000:60s:@ recover
#                recovery:put:40000:60s drain" ./phases.sh l1-pause
# Env: FAIL (stop | pause, default pause), FAIL_NODE (default hl-node3), NODES (wrk2 targets, default all three),
#      SRC_ROOT (checkout to build the server image from, default this repo), WIPE=1 (remove the node volumes first),
#      DRAIN_TIMEOUT (seconds, default 180), DRAIN_STALL (polls without progress before giving up, default 4),
#      server env as in reports/hw5/wrk/cluster.sh (WORKERS, COORDINATORS, MB, GC, HEAP, HINT_*, HEARTBEAT_*, ...),
#      PROFILE=1, CONNECTIONS / THREADS (default 96 / 6), WRK_CPUSET (default 12-15)
set -uo pipefail

RUN=${1:?run name}
PHASES=${PHASES:?PHASES}
MB=${MB:-128}
GC=${GC:-g1p10}
export WORKERS=${WORKERS:-8} CPUS=${CPUS:-4} HEAP=${HEAP:-2g} MEM_LIMIT=${MEM_LIMIT:-4g} FLUSH_THRESHOLD_MB=$MB
export COORDINATORS=${COORDINATORS:-4}
export QUEUE_CAPACITY=${QUEUE_CAPACITY:-} QUEUE_TYPE=${QUEUE_TYPE:-} QUEUE_TIMEOUT_MS=${QUEUE_TIMEOUT_MS:-}
export SELECTORS=${SELECTORS:-} VNODES=${VNODES:-} PROXY_TIMEOUT_MS=${PROXY_TIMEOUT_MS:-}
export NODE_CLIENT=${NODE_CLIENT:-jdk} CLIENT_THREADS=${CLIENT_THREADS:-}
export NODE_CONNECTIONS=${NODE_CONNECTIONS:-} NODE_QUEUE_CAPACITY=${NODE_QUEUE_CAPACITY:-}
export BREAKER_ENABLED=${BREAKER_ENABLED:-false}
export CONNECTIONS=${CONNECTIONS:-96} THREADS=${THREADS:-6} WRK_CPUSET=${WRK_CPUSET:-12-15}
export ACK=${ACK:-} FROM=${FROM:-} KEY_PREFIX=""
export HINTS_ENABLED=${HINTS_ENABLED:-} HINT_INTERVAL_MS=${HINT_INTERVAL_MS:-} HINT_BATCH=${HINT_BATCH:-}
export HINT_BATCH_PAUSE_MS=${HINT_BATCH_PAUSE_MS:-} HINT_TTL_MS=${HINT_TTL_MS:-}
export HINTS_FLUSH_THRESHOLD_MB=${HINTS_FLUSH_THRESHOLD_MB:-} HINTS_COMPACTION_THRESHOLD=${HINTS_COMPACTION_THRESHOLD:-}
export HEARTBEAT_INTERVAL_MS=${HEARTBEAT_INTERVAL_MS:-} FAILURE_DETECTION_MS=${FAILURE_DETECTION_MS:-}
export NODE1_CPUSET=${NODE1_CPUSET:-0-3} NODE2_CPUSET=${NODE2_CPUSET:-4-7} NODE3_CPUSET=${NODE3_CPUSET:-8-11}
export CLUSTER_URLS="http://node1:8080,http://node2:8080,http://node3:8080"
export NODES=${NODES:-node1:8080,node2:8080,node3:8080}
export URL="http://${NODES%%,*}"
FAIL=${FAIL:-pause}
FAIL_NODE=${FAIL_NODE:-hl-node3}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-180}
DRAIN_STALL=${DRAIN_STALL:-4}
PROFILE=${PROFILE:-0}
case $FAIL in
    stop|pause) ;;
    *) echo "unknown FAIL: $FAIL" >&2; exit 1 ;;
esac

SERVICES="node1 node2 node3"
PORTS="8081 8082 8083"
ALL_CONTAINERS="hl-node1 hl-node2 hl-node3"
DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$DIR/../../.." && pwd)
SRC_ROOT=${SRC_ROOT:-$ROOT}
# The wrk2 container comes from this repo's compose file: both must share one project (network, volumes)
export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-$(basename "$ROOT")}
COMPOSE=(docker compose -f "$SRC_ROOT/compose.yaml" --profile cluster)
OUT="$DIR/../results/$RUN"
OUTAGE_PREFIX="o$(date +%s)-"
SUMMARY="$OUT/summary.tsv"
EVENTS="$OUT/events.tsv"

source "$DIR/wrk.sh"
source "$DIR/lib.sh"
[[ $PROFILE == 1 ]] && source "$DIR/profile.sh"

running() {
    local c
    for c in $ALL_CONTAINERS; do
        [[ $(docker inspect -f '{{.State.Status}}' "$c" 2> /dev/null) == running ]] && printf '%s ' "$c"
    done
}

event() {
    printf "%s\t%s\n" "$(date -u +%H:%M:%S)" "$1" >> "$EVENTS"
    echo ">>> $(date -u +%H:%M:%S) $1"
}

summary_row() {
    local file=$2 actual max non2xx requests e5xx sock_err
    pct() { awk -v p="$1" '$1 == p {print $2; exit}' "$file"; }
    actual=$(awk '/^Requests\/sec:/ {print $2}' "$file")
    max=$(awk '/Latency/ && !/Distribution/ {print $4; exit}' "$file")
    non2xx=$(awk '/Non-2xx or 3xx responses:/ {print $5}' "$file")
    e5xx=$(awk '/^5xx responses:/ {print $3}' "$file")
    sock_err=$(awk '/Socket errors:/ {gsub(",", ""); print $4 + $6 + $8 + $10}' "$file")
    printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n" "$1" "$3" "$actual" \
        "$(pct 50.000%)" "$(pct 90.000%)" "$(pct 99.000%)" "$(pct 99.900%)" "$max" "${non2xx:-0}" \
        "${e5xx:-0}" "${sock_err:-0}"
}

run_phase() {
    local name=$1 load=$2 rate=$3 duration=$4 prefix=${5:-} c containers file="$OUT/$1.txt"
    [[ $prefix == "@" ]] && prefix=$OUTAGE_PREFIX
    export KEY_PREFIX=$prefix
    if [[ $name == warmup ]]; then
        event "warmup $load $rate rps $duration"
        run_wrk2 "$load" -t"$THREADS" -c"$CONNECTIONS" -d"$duration" -R"$rate" | grep -E "^Requests/sec|5xx"
        return
    fi
    containers=$(running)
    if [[ $PROFILE == 1 ]]; then
        for c in $containers; do
            cgroup_snapshot "$c" "$OUT/$name.$c.cgroup-before.txt"
            prof_start "$c"
        done
    fi
    event "start $name $load $rate rps $duration${prefix:+ keys $prefix*}"
    run_wrk2 "$load" -t"$THREADS" -c"$CONNECTIONS" -d"$duration" -R"$rate" -L | tee "$file"
    event "end $name"
    if [[ $PROFILE == 1 ]]; then
        for c in $containers; do
            prof_stop "$c" "$OUT/$name.$c.jfr"
            cgroup_snapshot "$c" "$OUT/$name.$c.cgroup-after.txt"
        done
    fi
    summary_row "$name" "$file" "$rate" >> "$SUMMARY"
}

outage_keys() {
    curl -s "http://localhost:$(host_port "$1")/v0/entities?start=$OUTAGE_PREFIX&end=${OUTAGE_PREFIX%-}." \
        | LC_ALL=C grep -a -o "${OUTAGE_PREFIX}k[0-9]*" | sort -u | wc -l | tr -d ' '
}

drain() {
    local ref ref2 got last=-1 stalled=0 start=$SECONDS
    ref=$(outage_keys hl-node1)
    ref2=$(outage_keys hl-node2)
    while :; do
        got=$(outage_keys "$FAIL_NODE")
        echo "drain: $FAIL_NODE holds $got of $ref outage keys, $((SECONDS - start)) s"
        (( got >= ref )) && break
        if (( got == last )); then
            (( ++stalled >= DRAIN_STALL )) && break
        else
            stalled=0
        fi
        (( SECONDS - start >= DRAIN_TIMEOUT )) && break
        last=$got
        sleep 5
    done
    event "drain done after $((SECONDS - start)) s"
    {
        printf "prefix\tnode1\tnode2\t%s\tshare\tpoll_s\n" "${FAIL_NODE#hl-}"
        awk -v p="$OUTAGE_PREFIX" -v a="$ref" -v b="$ref2" -v g="$got" -v s="$((SECONDS - start))" \
            'BEGIN { printf "%s\t%d\t%d\t%d\t%.4f\t%d\n", p, a, b, g, a ? g / a : 0, s }'
    } > "$OUT/consistency.tsv"
}

rm -rf "$OUT"
mkdir -p "$OUT"
printf "phase\ttarget_rps\tactual_rps\tp50\tp90\tp99\tp99.9\tmax\tnon2xx\t5xx\tsock_err\n" > "$SUMMARY"
echo "=== $RUN: $PHASES"

wrk_build || exit 1
"${COMPOSE[@]}" build -q $SERVICES || exit 1
docker stop -t 900 $ALL_CONTAINERS > /dev/null 2>&1
if [[ ${WIPE:-0} == 1 ]]; then
    docker rm $ALL_CONTAINERS > /dev/null 2>&1
    for s in $SERVICES; do docker volume rm "${COMPOSE_PROJECT_NAME}_$s-data" > /dev/null 2>&1; done
    echo ">>> node volumes removed"
fi
"${COMPOSE[@]}" up -d --force-recreate $SERVICES > /dev/null 2>&1 && wait_ready || exit 1
if [[ $PROFILE == 1 ]]; then
    for c in $ALL_CONTAINERS; do prof_install "$c"; done
fi
event "cluster up"

before=""
for c in $ALL_CONTAINERS; do before+="$c: sstables_and_size_before=$(sstables "$c")"$'\n'; done

for step in $PHASES; do
    IFS=: read -r name load rate duration prefix <<< "$step"
    case $name in
        fail) docker "$FAIL" "$FAIL_NODE" > /dev/null && event "$FAIL $FAIL_NODE" ;;
        recover)
            if [[ $FAIL == pause ]]; then docker unpause "$FAIL_NODE" > /dev/null; else docker start "$FAIL_NODE" > /dev/null; fi
            event "recover $FAIL_NODE"
            ;;
        drain) drain ;;
        idle) event "idle ${load}s"; sleep "$load" ;;
        *) run_phase "$name" "$load" "$rate" "$duration" "$prefix" ;;
    esac
done

[[ $(docker inspect -f '{{.State.Status}}' "$FAIL_NODE") == paused ]] && docker unpause "$FAIL_NODE" > /dev/null
after=""
for c in $ALL_CONTAINERS; do after+="$c: sstables_and_size_after=$(sstables "$c")"$'\n'; done
hints=""
for c in $ALL_CONTAINERS; do
    hints+="$c: hints_dir=$(docker exec "$c" du -sh /var/lib/highload/data/hints 2> /dev/null | cut -f1)"$'\n'
done
event "stopping"
docker stop -t 900 $ALL_CONTAINERS > /dev/null
event "stopped"

for c in $ALL_CONTAINERS; do
    docker logs "$c" > "$OUT/$c.server.log" 2>&1
    grep -E '\[gc' "$OUT/$c.server.log" > "$OUT/$c.gc.log" || true
done
{
    printf "container\tphase\tcurrent_mb\tanon_mb\tfile_mb\tfile_dirty_mb\tmajfault\trefault_file\n"
    for f in "$OUT"/*.cgroup-after.txt; do
        [[ -f $f ]] || continue
        b=$(basename "$f" .cgroup-after.txt)
        memory_row "${b#*.}" "${b%%.*}" "$f"
    done
} > "$OUT/memory.tsv"
{
    printf "container\tphase\tcg_cores\tcg_user\tcg_sys\tthrottled_ms\tcpuset_cores\tcpuset_user\tcpuset_sys"
    printf "\tcpuset_irq\tcs_vol_k/s\tcs_invol_k/s\n"
    for f in "$OUT"/*.cgroup-before.txt; do
        [[ -f $f && -f ${f/before/after} ]] || continue
        b=$(basename "$f" .cgroup-before.txt)
        cpu_row "${b#*.}" "${b%%.*}" "$f" "${f/before/after}"
    done
} > "$OUT/cpu.tsv"
{
    echo "run=$RUN phases=$PHASES"
    echo "fail=$FAIL fail_node=$FAIL_NODE outage_prefix=$OUTAGE_PREFIX nodes=$NODES"
    echo "flush_threshold_mb=$MB gc=$GC mem_limit=$MEM_LIMIT heap=$HEAP cpus=$CPUS workers=$WORKERS" \
        "coordinators=$COORDINATORS node_client=$NODE_CLIENT breaker_enabled=$BREAKER_ENABLED"
    echo "hints_enabled=${HINTS_ENABLED:-default} hint_interval_ms=${HINT_INTERVAL_MS:-default}" \
        "hint_batch=${HINT_BATCH:-default} hint_batch_pause_ms=${HINT_BATCH_PAUSE_MS:-default}" \
        "heartbeat_interval_ms=${HEARTBEAT_INTERVAL_MS:-default} failure_detection_ms=${FAILURE_DETECTION_MS:-default}"
    echo "src=$SRC_ROOT git_head=$(git -C "$SRC_ROOT" rev-parse --short HEAD)" \
        "dirty=$(git -C "$SRC_ROOT" status --porcelain -- src | wc -l | tr -d ' ')"
    echo "connections=$CONNECTIONS threads=$THREADS wrk_cpuset=$WRK_CPUSET"
    printf "%s%s%s" "$before" "$after" "$hints"
    for c in $ALL_CONTAINERS; do
        log="$OUT/$c.server.log"
        echo "$c: $(grep -o 'Hints: .*' "$log" | tail -1)"
        echo "$c: down_events=$(grep -c 'is DOWN, not heard' "$log") up_events=$(grep -c 'is UP, generation' "$log")" \
            "delivered_rounds=$(grep -c 'Delivered [0-9]* hints' "$log")" \
            "delivered_total=$(grep -o 'Delivered [0-9]* hints' "$log" | awk '{s += $2} END {print s + 0}')"
        grep -o 'Pool [a-z]*: rejected by full queue: .*' "$log" | tail -2 | sed "s/^/$c: /"
    done
} > "$OUT/meta.txt"

if [[ $PROFILE == 1 ]]; then
    echo "converting profiles..."
    prof_convert "$OUT"
fi

echo
column -t "$SUMMARY"
[[ -f $OUT/consistency.tsv ]] && column -t "$OUT/consistency.tsv"
column -t "$OUT/cpu.tsv"
cat "$OUT/events.tsv" "$OUT/meta.txt"
echo "results: $OUT"
