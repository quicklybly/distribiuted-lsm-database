#!/usr/bin/env bash
# Cluster helpers taken from reports/hw5/wrk/cluster.sh (sourced, not executed). wait_ready reads PORTS.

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
