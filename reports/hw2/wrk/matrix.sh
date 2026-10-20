#!/usr/bin/env bash
# Runs the PUT (or GET, LOAD=get) ramp for every (flush threshold, GC) combination.
# The data volume is kept between runs: each run continues on the DB left by the previous one,
# compacted on the previous container's shutdown.
#
# Usage: ./matrix.sh [start_rps] [step_rps] [end_rps] [duration]
#   defaults: 5000 1000 10000 1m
# Env: THRESHOLDS (default "1 4 8 16", MB), GCS (default "serial g1"),
#      CONFIGS (explicit "<mb>:<gc>[:<mem_limit>[:<workers>[:<queue_capacity>[:<queue_type>]]]]" list,
#               e.g. "16:g1:384m 16:g1:384m:4:1024:array"; overrides THRESHOLDS × GCS;
#               mem_limit defaults to compose.yaml's; optional parts are appended to the result name when set;
#               workers/queue_capacity/queue_type are passed to the server as WORKERS/QUEUE_CAPACITY/QUEUE_TYPE),
#      CPUS / CPUSET (container cpu limit and pinning, default 4 / 0-3),
#      HEAP (JVM -Xms/-Xmx, default 2g; the memtable is on-heap, keep heap >= ~8x flush threshold),
#      SELECTORS (one-nio selector threads, default: one per cpu; appended to the result name when set),
#      QUEUE_TIMEOUT_MS (passed to the server as is),
#      NAME_SUFFIX (appended to result folder names),
#      COMPACT_FIRST (default 1 for LOAD=get, else 0): idle start/stop cycle before the run. Shutdown compacts
#               the SSTables and only then flushes the memtable, so one shutdown leaves more than one table,
#      DROP_CACHES=1 — drop the VM page cache before each run: pages cached by earlier containers are not charged
#               to the new one, so without this a small mem_limit does not constrain the page cache,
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
CPUS=${CPUS:-4}
CPUSET=${CPUSET:-0-3}
HEAP=${HEAP:-2g}
export SELECTORS=${SELECTORS:-} QUEUE_TIMEOUT_MS=${QUEUE_TIMEOUT_MS:-}
export CONNECTIONS=${CONNECTIONS:-64} THREADS=${THREADS:-8}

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

wait_ready() {
    for _ in $(seq 1 60); do
        curl -s -o /dev/null "http://localhost:8080/v0/entity?id=ping" && return 0
        sleep 1
    done
    echo "server did not start" >&2
    return 1
}

# "0-3" / "0,1" -> "0 1 2 3" / "0 1"
cpuset_list() {
    local part out=""
    for part in ${1//,/ }; do
        if [[ $part == *-* ]]; then out+="$(seq -s' ' "${part%-*}" "${part#*-}") "; else out+="$part "; fi
    done
    echo "$out"
}

# cpu_row <rate> <before snapshot> <after snapshot>: CPU cores used during a step.
# cg_*: the server cgroup; cpuset_*: everything that ran on the server cores (softirq is not charged to the cgroup);
# cs_*: voluntary / involuntary context switches of all JVM threads, thousands per second.
cpu_row() {
    awk -v r="$1" -v cpus="$(cpuset_list "$CPUSET")" '
        BEGIN { n = split(cpus, c, " "); for (i = 1; i <= n; i++) want[c[i]] = 1 }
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
            printf "%s\t%.2f\t%.2f\t%.2f\t%d\t%.2f\t%.2f\t%.2f\t%.2f\t%.1f\t%.1f\n", r,
                (cg[2, "usage_usec"] - cg[1, "usage_usec"]) / 1e6 / dt,
                (cg[2, "user_usec"] - cg[1, "user_usec"]) / 1e6 / dt,
                (cg[2, "system_usec"] - cg[1, "system_usec"]) / 1e6 / dt,
                (cg[2, "throttled_usec"] - cg[1, "throttled_usec"]) / 1000,
                (u[2] - u[1] + s[2] - s[1] + q[2] - q[1]) / 100 / dt,
                (u[2] - u[1]) / 100 / dt, (s[2] - s[1]) / 100 / dt, (q[2] - q[1]) / 100 / dt,
                (vol[2] - vol[1]) / 1000 / dt, (inv[2] - inv[1]) / 1000 / dt
        }' "$2" "$3"
}

sstables() {
    docker exec hl-server sh -c 'find /var/lib/highload -name "*.data" | wc -l; du -sh /var/lib/highload | cut -f1' | paste -sd' ' -
}

docker compose -f "$ROOT/compose.yaml" build

names=()
for config in $CONFIGS; do
    IFS=: read -r mb gc mem workers queue qtype <<< "$config"
    name="${LOAD}-${mb}mb-${gc}${mem:+-$mem}-heap${HEAP}-${CPUS}cpu${SELECTORS:+-s$SELECTORS}${workers:+-w$workers}${queue:+-q$queue}${qtype:+-$qtype}-c${CONNECTIONS}-ramp-${START}-${END}-step-${STEP}${NAME_SUFFIX}"
    names+=("$name")
    echo "=== $name"

    if [[ ${COMPACT_FIRST:-$([[ $LOAD == get ]] && echo 1 || echo 0)} == 1 ]]; then
        echo ">>> idle start/stop cycle to compact the DB"
        FLUSH_THRESHOLD_MB=$mb GC_OPTS=$(gc_opts "$gc") MEM_LIMIT=${mem:-256m} CPUS=$CPUS CPUSET=$CPUSET HEAP=$HEAP \
            docker compose -f "$ROOT/compose.yaml" up -d --force-recreate
        wait_ready && docker stop -t 900 hl-server > /dev/null
    fi

    if [[ ${DROP_CACHES:-0} == 1 ]]; then
        docker run --rm --privileged debian:bookworm-slim sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'
    fi

    FLUSH_THRESHOLD_MB=$mb GC_OPTS=$(gc_opts "$gc") MEM_LIMIT=${mem:-256m} \
        CPUS=$CPUS CPUSET=$CPUSET HEAP=$HEAP WORKERS=${workers:-} QUEUE_CAPACITY=${queue:-} QUEUE_TYPE=${qtype:-} \
        docker compose -f "$ROOT/compose.yaml" up -d --force-recreate
    wait_ready || continue

    if [[ -n ${WARMUP:-} ]]; then
        echo ">>> warmup @ $START rps for $WARMUP (not recorded)"
        run_wrk2 "$LOAD" -t"$THREADS" -c"$CONNECTIONS" -d"$WARMUP" -R"$START" \
            | grep -E "^Requests/sec|5xx"
    fi

    before=$(sstables)
    OUT_NAME=$name "$DIR/ramp.sh" "$LOAD" "$START" "$STEP" "$END" "$DURATION" || echo "ramp failed: $name" >&2
    after=$(sstables)

    # Stop explicitly: shutdown compacts the DB, which takes longer than compose's stop_grace_period
    docker stop -t 900 hl-server > /dev/null

    out="$RESULTS/$name"
    # Container memory after every step: is the limit actually used, and by what (heap vs page cache)
    {
        printf "target_rps\tcurrent_mb\tanon_mb\tfile_mb\tfile_dirty_mb\tmajfault\trefault_file\n"
        for f in $(ls "$out"/*.cgroup-after.txt 2> /dev/null | sort -V); do
            awk -v r="$(basename "$f" .cgroup-after.txt)" '
                /^## /{sec=$2; next}
                sec=="memory.current"{cur=$1}
                $1=="anon"{anon=$2} $1=="file"{file=$2} $1=="file_dirty"{dirty=$2}
                $1=="pgmajfault"{mj=$2} $1=="workingset_refault_file"{rf=$2}
                END{printf "%s\t%d\t%d\t%d\t%d\t%d\t%d\n", r, cur/1048576, anon/1048576, file/1048576, dirty/1048576, mj, rf}' "$f"
        done
    } > "$out/memory.tsv"
    {
        printf "target_rps\tcg_cores\tcg_user\tcg_sys\tthrottled_ms\tcpuset_cores\tcpuset_user\tcpuset_sys\tcpuset_irq\tcs_vol_k/s\tcs_invol_k/s\n"
        for f in $(ls "$out"/*.cgroup-before.txt 2> /dev/null | sort -V); do
            [[ -f ${f/before/after} ]] && cpu_row "$(basename "$f" .cgroup-before.txt)" "$f" "${f/before/after}"
        done
    } > "$out/cpu.tsv"
    docker logs hl-server > "$out/server.log" 2>&1
    grep -E '\[gc' "$out/server.log" > "$out/gc.log" || true
    {
        echo "flush_threshold_mb=$mb"
        echo "gc=$gc"
        echo "mem_limit=${mem:-256m}"
        echo "heap=$HEAP"
        echo "cpus=$CPUS cpuset=$CPUSET"
        echo "selectors=${SELECTORS:-default} workers=${workers:-default} queue_capacity=${queue:-default} queue_type=${qtype:-default} queue_timeout_ms=${QUEUE_TIMEOUT_MS:-default}"
        echo "git_head=$(git -C "$ROOT" rev-parse --short HEAD) src_hash=$(cd "$ROOT" && find src/main -type f | sort | xargs cat | md5 2> /dev/null || true)"
        echo "connections=$CONNECTIONS threads=$THREADS"
        echo "wrk_mode=$WRK_MODE wrk_cpuset=$WRK_CPUSET"
        echo "warmup=${WARMUP:-none} drop_caches=${DROP_CACHES:-0}"
        echo "sstables_and_size_before=$before"
        echo "sstables_and_size_after=$after"
        echo "shutdown: $(grep -o 'DAO closed in [0-9]* ms' "$out/server.log")"
    } > "$out/meta.txt"
done

echo
for name in "${names[@]}"; do
    echo "=== $name"
    column -t "$RESULTS/$name/summary.tsv"
    [[ -s "$RESULTS/$name/cpu.tsv" ]] && column -t "$RESULTS/$name/cpu.tsv"
    [[ -s "$RESULTS/$name/memory.tsv" ]] && column -t "$RESULTS/$name/memory.tsv"
done
