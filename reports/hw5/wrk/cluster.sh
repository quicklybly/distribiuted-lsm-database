#!/usr/bin/env bash
# Runs one ramp (start = end: one fixed-rate run) against a three-node replicated cluster.
# The data volumes are kept between runs: each run continues on the DB left by the previous one,
# compacted on the previous containers' shutdown.
#
# Usage: ./cluster.sh <start_rps> <step_rps> <end_rps> <duration>
#   e.g. LOAD=put PROFILE=1 ./cluster.sh 20000 20000 200000 30s
# Env: node1 / node2 / node3 on NODE1_CPUSET / NODE2_CPUSET / NODE3_CPUSET (default 0-3 / 4-7 / 8-11),
#      wrk2 threads spread over all nodes,
#      LOAD (put | get, default put), WORKERS (storage threads, default 8),
#      COORDINATORS (threads that start coordination of client requests, 0: on selectors, default 4),
#      NODE_CLIENT (jdk | onenio, default jdk), CLIENT_THREADS (jdk HttpClient executor, unset: server default),
#      NODE_CONNECTIONS (max connections / in-flight requests per peer node), NODE_QUEUE_CAPACITY (jdk requests
#      waiting for a connection per peer node) (unset: server defaults),
#      BREAKER (1: circuit breaker on, default 0), BREAKER_WINDOW_MS, BREAKER_MIN_CALLS, BREAKER_FAILURE_PERCENT,
#      BREAKER_CONSECUTIVE_FAILURES, BREAKER_BACKOFF_MS, BREAKER_MAX_BACKOFF_MS (unset: server defaults),
#      ACK / FROM (replication query parameters, unset: server default 2/3),
#      FAIL (stop | pause, unset: none) and FAIL_NODE (default hl-node3): the node is stopped / paused after the warmup,
#      HINTS_ENABLED, HINT_INTERVAL_MS, HINT_BATCH, HINT_BATCH_PAUSE_MS, HINT_TTL_MS, HINTS_FLUSH_THRESHOLD_MB,
#      HINTS_COMPACTION_THRESHOLD (hinted handoff, unset: server defaults),
#      HEARTBEAT_INTERVAL_MS (0: failure detector off), FAILURE_DETECTION_MS (liveness, unset: server defaults),
#      QUEUE_CAPACITY, QUEUE_TYPE, QUEUE_TIMEOUT_MS, SELECTORS, VNODES, PROXY_TIMEOUT_MS (unset: server defaults),
#      MB (flush threshold, default 128), GC (serial | g1 | g1p<ms>, default g1p10),
#      MEM_LIMIT / HEAP / CPUS per node (default 4g / 2g / 4),
#      COMPACT_FIRST (default 1 for LOAD=get, else 0): bring every node down to one SSTable before the run,
#      WARMUP (e.g. 30s: unrecorded, unprofiled load at start_rps before the ramp, lets JIT settle),
#      NAME_SUFFIX (appended to the result folder name),
#      plus ramp.sh env vars (PROFILE=1; CONNECTIONS / THREADS default 96 / 6; WRK_CPUSET default 12-15)
set -uo pipefail

START=${1:?start rps}
STEP=${2:?step rps}
END=${3:?end rps}
DURATION=${4:?duration, e.g. 30s}
LOAD=${LOAD:-put}
MB=${MB:-128}
GC=${GC:-g1p10}
NAME_SUFFIX=${NAME_SUFFIX:-}
export WORKERS=${WORKERS:-8} CPUS=${CPUS:-4} HEAP=${HEAP:-2g} MEM_LIMIT=${MEM_LIMIT:-4g} FLUSH_THRESHOLD_MB=$MB
export COORDINATORS=${COORDINATORS:-4}
export QUEUE_CAPACITY=${QUEUE_CAPACITY:-} QUEUE_TYPE=${QUEUE_TYPE:-} QUEUE_TIMEOUT_MS=${QUEUE_TIMEOUT_MS:-}
export SELECTORS=${SELECTORS:-} VNODES=${VNODES:-} PROXY_TIMEOUT_MS=${PROXY_TIMEOUT_MS:-}
export NODE_CLIENT=${NODE_CLIENT:-jdk} CLIENT_THREADS=${CLIENT_THREADS:-}
export NODE_CONNECTIONS=${NODE_CONNECTIONS:-} NODE_QUEUE_CAPACITY=${NODE_QUEUE_CAPACITY:-}
BREAKER=${BREAKER:-0}
case $BREAKER in
    0) BREAKER_ENABLED=false BREAKER_TAG="" ;;
    1) BREAKER_ENABLED=true BREAKER_TAG="-cb" ;;
    *) echo "unknown BREAKER: $BREAKER" >&2; exit 1 ;;
esac
export BREAKER_ENABLED BREAKER_WINDOW_MS=${BREAKER_WINDOW_MS:-} BREAKER_MIN_CALLS=${BREAKER_MIN_CALLS:-}
export BREAKER_FAILURE_PERCENT=${BREAKER_FAILURE_PERCENT:-} BREAKER_BACKOFF_MS=${BREAKER_BACKOFF_MS:-}
export BREAKER_CONSECUTIVE_FAILURES=${BREAKER_CONSECUTIVE_FAILURES:-} BREAKER_MAX_BACKOFF_MS=${BREAKER_MAX_BACKOFF_MS:-}
export CONNECTIONS=${CONNECTIONS:-96} THREADS=${THREADS:-6} WRK_CPUSET=${WRK_CPUSET:-12-15}
export ACK=${ACK:-} FROM=${FROM:-}
export HINTS_ENABLED=${HINTS_ENABLED:-} HINT_INTERVAL_MS=${HINT_INTERVAL_MS:-} HINT_BATCH=${HINT_BATCH:-}
export HINT_BATCH_PAUSE_MS=${HINT_BATCH_PAUSE_MS:-} HINT_TTL_MS=${HINT_TTL_MS:-}
export HINTS_FLUSH_THRESHOLD_MB=${HINTS_FLUSH_THRESHOLD_MB:-} HINTS_COMPACTION_THRESHOLD=${HINTS_COMPACTION_THRESHOLD:-}
export HEARTBEAT_INTERVAL_MS=${HEARTBEAT_INTERVAL_MS:-} FAILURE_DETECTION_MS=${FAILURE_DETECTION_MS:-}
FAIL=${FAIL:-}
FAIL_NODE=${FAIL_NODE:-hl-node3}

SERVICES="node1 node2 node3"
PORTS="8081 8082 8083"
ALL_CONTAINERS="hl-node1 hl-node2 hl-node3"
export CONTAINERS=$ALL_CONTAINERS NODES="node1:8080,node2:8080,node3:8080" URL=http://node1:8080
export CLUSTER_URLS="http://node1:8080,http://node2:8080,http://node3:8080"
export NODE1_CPUSET=${NODE1_CPUSET:-0-3} NODE2_CPUSET=${NODE2_CPUSET:-4-7} NODE3_CPUSET=${NODE3_CPUSET:-8-11}
case $FAIL in
    ""|stop|pause) ;;
    *) echo "unknown FAIL: $FAIL" >&2; exit 1 ;;
esac

DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$DIR/../../.." && pwd)
RESULTS="$DIR/../results"
COMPOSE=(docker compose -f "$ROOT/compose.yaml" --profile cluster)
source "$DIR/wrk.sh"
wrk_build

gc_opts() {
    case "$1" in
        serial) echo "-XX:+UseSerialGC" ;;
        g1) echo "-XX:+UseG1GC" ;;
        # g1p<ms>: G1 with a pause target (default target is 200ms, which lets the young gen grow large)
        g1p*) echo "-XX:+UseG1GC -XX:MaxGCPauseMillis=${1#g1p}" ;;
        *) echo "unknown gc: $1" >&2; exit 1 ;;
    esac
}
GC_OPTS=$(gc_opts "$GC") || exit 1
export GC_OPTS

# A node that comes up first may proxy a ping to a node that is still starting: give the breaker time to recover.
wait_ready() {
    local port
    for port in $PORTS; do
        for _ in $(seq 1 60); do
            curl -s -o /dev/null "http://localhost:$port/v0/entity?id=ping" && continue 2
            sleep 1
        done
        echo "port $port did not start" >&2
        return 1
    done
    sleep 2
}

start_nodes() {
    "${COMPOSE[@]}" up -d --force-recreate $SERVICES && wait_ready
}

# "0-3" / "0,1" -> "0 1 2 3" / "0 1"
cpuset_list() {
    local part out=""
    for part in ${1//,/ }; do
        if [[ $part == *-* ]]; then out+="$(seq -s' ' "${part%-*}" "${part#*-}") "; else out+="$part "; fi
    done
    echo "$out"
}

# cpu_row <container> <rate> <before snapshot> <after snapshot>: CPU cores used during a step.
# cg_*: the container cgroup; cpuset_*: everything that ran on the container's cores (softirq is not charged to
# the cgroup); cs_*: voluntary / involuntary context switches of all JVM threads, thousands per second.
cpu_row() {
    local cpuset
    cpuset=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$1")
    awk -v c="$1" -v r="$2" -v cpus="$(cpuset_list "$cpuset")" '
        BEGIN { n = split(cpus, k, " "); for (i = 1; i <= n; i++) want[k[i]] = 1 }
        FNR == 1 { f++ }
        /^## / { sec = $2; next }
        sec == "time" { t[f] = $1 }
        sec == "cpu.stat" { cg[f, $1] = $2 }
        sec == "proc.stat" && (substr($1, 4) in want) { u[f] += $2 + $3; s[f] += $4; q[f] += $7 + $8 }
        sec == "ctxt" {
            for (i = 1; i < NF; i++) {
                if ($i == "voluntary_ctxt_switches:") vol[f] += $(i + 1)
                if ($i == "nonvoluntary_ctxt_switches:") inv[f] += $(i + 1)
            }
        }
        END {
            dt = t[2] - t[1]
            if (dt <= 0) exit
            printf "%s\t%s\t%.2f\t%.2f\t%.2f\t%d\t%.2f\t%.2f\t%.2f\t%.2f\t%.1f\t%.1f\n", c, r,
                (cg[2, "usage_usec"] - cg[1, "usage_usec"]) / 1e6 / dt,
                (cg[2, "user_usec"] - cg[1, "user_usec"]) / 1e6 / dt,
                (cg[2, "system_usec"] - cg[1, "system_usec"]) / 1e6 / dt,
                (cg[2, "throttled_usec"] - cg[1, "throttled_usec"]) / 1000,
                (u[2] - u[1] + s[2] - s[1] + q[2] - q[1]) / 100 / dt,
                (u[2] - u[1]) / 100 / dt, (s[2] - s[1]) / 100 / dt, (q[2] - q[1]) / 100 / dt,
                (vol[2] - vol[1]) / 1000 / dt, (inv[2] - inv[1]) / 1000 / dt
        }' "$3" "$4"
}

# memory_row <container> <rate> <after snapshot>: container memory after a step (heap vs page cache)
memory_row() {
    awk -v c="$1" -v r="$2" '
        /^## /{sec=$2; next}
        sec=="memory.current"{cur=$1}
        $1=="anon"{anon=$2} $1=="file"{file=$2} $1=="file_dirty"{dirty=$2}
        $1=="pgmajfault"{mj=$2} $1=="workingset_refault_file"{rf=$2}
        END{printf "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\n", c, r, cur/1048576, anon/1048576, file/1048576, dirty/1048576, mj, rf}' "$3"
}

sstables() {
    docker exec "$1" sh -c 'find /var/lib/highload -name "*.data" | wc -l; du -sh /var/lib/highload | cut -f1' \
        | paste -sd' ' -
}

host_port() {
    docker port "$1" 8080/tcp | head -1 | sed 's/.*://'
}

# The DAO merges SSTables only once it has 4 of them, shutdown just flushes the memtable. Every restart of a node
# with more than one table adds one: a marker record is written straight into it through the internal replica API.
compact_db() {
    local c left
    for _ in 1 2 3 4; do
        start_nodes > /dev/null 2>&1 || return 1
        left=0
        for c in $CONTAINERS; do
            if [[ $(sstables "$c" | cut -d' ' -f1) -gt 1 ]]; then
                printf '\000\000\000\000\000\000\000\001\000compact' | curl -s -o /dev/null -X PUT --data-binary @- \
                    "http://localhost:$(host_port "$c")/v0/internal/entity?id=compact"
                left=1
            fi
        done
        docker stop -t 900 $ALL_CONTAINERS > /dev/null
        [[ $left == 0 ]] && return 0
    done
    echo "could not compact the DB" >&2
    return 1
}

"${COMPOSE[@]}" build -q $SERVICES || exit 1

name="${LOAD}-n3-${NODE_CLIENT}${CLIENT_THREADS:+-ct$CLIENT_THREADS}${NODE_CONNECTIONS:+-nc$NODE_CONNECTIONS}${BREAKER_TAG}-w${WORKERS}-co${COORDINATORS}-c${CONNECTIONS}${ACK:+-a$ACK}${FROM:+-f$FROM}${FAIL:+-$FAIL}-ramp-${START}-${END}-step-${STEP}${NAME_SUFFIX}"
out="$RESULTS/$name"
echo "=== $name"

if [[ ${COMPACT_FIRST:-$([[ $LOAD == get ]] && echo 1 || echo 0)} == 1 ]]; then
    echo ">>> compacting the DB to one SSTable per node"
    compact_db || exit 1
fi

start_nodes || exit 1

if [[ -n ${WARMUP:-} ]]; then
    echo ">>> warmup @ $START rps for $WARMUP (not recorded)"
    run_wrk2 "$LOAD" -t"$THREADS" -c"$CONNECTIONS" -d"$WARMUP" -R"$START" | grep -E "^Requests/sec|5xx"
fi

if [[ -n $FAIL ]]; then
    echo ">>> docker $FAIL $FAIL_NODE"
    docker "$FAIL" "$FAIL_NODE" > /dev/null || exit 1
    CONTAINERS=""
    NODES=""
    for c in $ALL_CONTAINERS; do
        [[ $c == "$FAIL_NODE" ]] && continue
        CONTAINERS+="$c "
        NODES+="${c#hl-}:8080,"
    done
    export CONTAINERS=${CONTAINERS% } NODES=${NODES%,}
    export URL="http://${NODES%%,*}"
fi

before=""
for c in $CONTAINERS; do before+="$c: sstables_and_size_before=$(sstables "$c")"$'\n'; done
OUT_NAME=$name "$DIR/ramp.sh" "$LOAD" "$START" "$STEP" "$END" "$DURATION" || echo "ramp failed: $name" >&2
after=""
for c in $CONTAINERS; do after+="$c: sstables_and_size_after=$(sstables "$c")"$'\n'; done

[[ $FAIL == pause ]] && docker unpause "$FAIL_NODE" > /dev/null
# Stop explicitly: shutdown compacts the DB, which takes longer than compose's stop_grace_period
docker stop -t 900 $ALL_CONTAINERS > /dev/null

{
    printf "container\ttarget_rps\tcurrent_mb\tanon_mb\tfile_mb\tfile_dirty_mb\tmajfault\trefault_file\n"
    for c in $CONTAINERS; do
        for f in $(ls "$out"/*."$c".cgroup-after.txt 2> /dev/null | sort -V); do
            memory_row "$c" "$(basename "$f" ".$c.cgroup-after.txt")" "$f"
        done
    done
} > "$out/memory.tsv"
{
    printf "container\ttarget_rps\tcg_cores\tcg_user\tcg_sys\tthrottled_ms\tcpuset_cores\tcpuset_user\tcpuset_sys"
    printf "\tcpuset_irq\tcs_vol_k/s\tcs_invol_k/s\n"
    for c in $CONTAINERS; do
        for f in $(ls "$out"/*."$c".cgroup-before.txt 2> /dev/null | sort -V); do
            [[ -f ${f/before/after} ]] && cpu_row "$c" "$(basename "$f" ".$c.cgroup-before.txt")" "$f" "${f/before/after}"
        done
    done
} > "$out/cpu.tsv"
# Cluster totals per step: the containers' cpusets do not overlap, every column is a plain sum
awk -F'\t' -v OFS='\t' 'NR > 1 {
        if (!($2 in seen)) { seen[$2] = 1; order[++n] = $2 }
        for (i = 3; i <= NF; i++) sum[$2, i] += $i
    }
    END {
        for (j = 1; j <= n; j++) {
            r = order[j]; line = "total" OFS r
            for (i = 3; i <= 12; i++) line = line OFS (i == 6 ? sprintf("%d", sum[r, i]) : sprintf("%.2f", sum[r, i]))
            print line
        }
    }' "$out/cpu.tsv" >> "$out/cpu.tsv"

for c in $ALL_CONTAINERS; do
    docker logs "$c" > "$out/$c.server.log" 2>&1
    grep -E '\[gc' "$out/$c.server.log" > "$out/$c.gc.log" || true
done
{
    echo "services=$SERVICES load=$LOAD ack=${ACK:-default} from=${FROM:-default} fail=${FAIL:-none} fail_node=${FAIL:+$FAIL_NODE}"
    echo "flush_threshold_mb=$MB gc=$GC mem_limit=$MEM_LIMIT heap=$HEAP cpus=$CPUS"
    for c in $ALL_CONTAINERS; do echo "$c: cpuset=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$c")"; done
    echo "workers=$WORKERS coordinators=$COORDINATORS" \
        "queue_capacity=${QUEUE_CAPACITY:-default} queue_type=${QUEUE_TYPE:-default}" \
        "queue_timeout_ms=${QUEUE_TIMEOUT_MS:-default} selectors=${SELECTORS:-default}" \
        "vnodes=${VNODES:-default} proxy_timeout_ms=${PROXY_TIMEOUT_MS:-default}"
    echo "node_client=$NODE_CLIENT client_threads=${CLIENT_THREADS:-default}" \
        "node_connections=${NODE_CONNECTIONS:-default} node_queue_capacity=${NODE_QUEUE_CAPACITY:-default}" \
        "breaker_enabled=$BREAKER_ENABLED" \
        "breaker_window_ms=${BREAKER_WINDOW_MS:-default} breaker_min_calls=${BREAKER_MIN_CALLS:-default}" \
        "breaker_failure_percent=${BREAKER_FAILURE_PERCENT:-default} breaker_backoff_ms=${BREAKER_BACKOFF_MS:-default}" \
        "breaker_consecutive_failures=${BREAKER_CONSECUTIVE_FAILURES:-default} breaker_max_backoff_ms=${BREAKER_MAX_BACKOFF_MS:-default}"
    echo "hints_enabled=${HINTS_ENABLED:-default} hint_interval_ms=${HINT_INTERVAL_MS:-default}" \
        "hint_batch=${HINT_BATCH:-default} hint_batch_pause_ms=${HINT_BATCH_PAUSE_MS:-default}" \
        "hint_ttl_ms=${HINT_TTL_MS:-default} hints_flush_threshold_mb=${HINTS_FLUSH_THRESHOLD_MB:-default}" \
        "hints_compaction_threshold=${HINTS_COMPACTION_THRESHOLD:-default}"
    echo "heartbeat_interval_ms=${HEARTBEAT_INTERVAL_MS:-default}" \
        "failure_detection_ms=${FAILURE_DETECTION_MS:-default}"
    echo "git_head=$(git -C "$ROOT" rev-parse --short HEAD) src_hash=$(cd "$ROOT" && find src/main -type f | sort | xargs cat | md5 2> /dev/null || true)"
    echo "connections=$CONNECTIONS threads=$THREADS wrk_mode=$WRK_MODE wrk_cpuset=$WRK_CPUSET nodes=${NODES:-url}"
    echo "warmup=${WARMUP:-none} compact_first=${COMPACT_FIRST:-default}"
    printf "%s%s" "$before" "$after"
    for c in $ALL_CONTAINERS; do
        log="$out/$c.server.log"
        echo "$c: $(grep -o 'Requests: .*' "$log" | tail -1)"
        grep -o 'Pool [a-z]*: rejected by full queue: .*' "$log" | tail -2 | sed "s/^/$c: /"
        echo "$c: breaker_opened=$(grep -c 'is unavailable: ' "$log")" \
            "probes_failed=$(grep -c 'probe failed, failing fast' "$log")" \
            "recovered=$(grep -c 'is available again' "$log")"
        echo "$c: shutdown: $(grep -o 'DAO closed in [0-9]* ms' "$log" | tail -1)"
        echo "$c: $(grep -o 'Hints: .*' "$log" | tail -1)"
        echo "$c: down_events=$(grep -c 'is DOWN, not heard' "$log") up_events=$(grep -c 'is UP, generation' "$log")"
    done
} > "$out/meta.txt"

echo
column -t "$out/summary.tsv"
[[ -s "$out/cpu.tsv" ]] && column -t "$out/cpu.tsv"
[[ -s "$out/memory.tsv" ]] && column -t "$out/memory.tsv"
cat "$out/meta.txt"
