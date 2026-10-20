#!/usr/bin/env bash
# async-profiler + cgroup helpers for ramp.sh (sourced, not executed).
#
# Recording happens inside the container (JVM is PID 1), conversion happens on the host:
# the container has almost no free memory, and jfrconv starts its own JVM.
#
# Env: CONTAINER (default hl-server), TOOLS (default <repo>/.tools)
#      PROF_EVENTS (default "-e cpu --alloc 512k --lock 10us --wall 20ms")

CONTAINER=${CONTAINER:-hl-server}
TOOLS=${TOOLS:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)/.tools}
PROF_EVENTS=${PROF_EVENTS:--e cpu --alloc 512k --lock 10us --wall 20ms}
ASPROF_LINUX="$TOOLS/async-profiler-4.5-linux-arm64"
JFRCONV="$TOOLS/async-profiler-4.5-macos/bin/jfrconv"
FLAMEGRAPH="$TOOLS/FlameGraph/flamegraph.pl"
CONTAINER_ASPROF=/opt/async-profiler/bin/asprof
CONTAINER_JFR=/tmp/profile.jfr

# Copies async-profiler into the container unless it is already there (recreate wipes it).
prof_install() {
    docker exec "$CONTAINER" test -x "$CONTAINER_ASPROF" 2>/dev/null \
        || docker cp "$ASPROF_LINUX" "$CONTAINER:/opt/async-profiler"
}

prof_start() {
    # shellcheck disable=SC2086
    docker exec "$CONTAINER" "$CONTAINER_ASPROF" start $PROF_EVENTS -f "$CONTAINER_JFR" 1 > /dev/null
}

# prof_stop <host.jfr>
prof_stop() {
    docker exec "$CONTAINER" "$CONTAINER_ASPROF" stop 1 > /dev/null
    docker cp "$CONTAINER:$CONTAINER_JFR" "$1" > /dev/null
    docker exec "$CONTAINER" rm -f "$CONTAINER_JFR"
}

# cgroup_snapshot <file>: counters are cumulative since container start, diff before/after a step.
# proc.stat holds per-cpu counters of the whole VM: softirq/ksoftirqd time on the server cores is not in the cgroup.
# ctxt: context switches per JVM thread (the JVM is PID 1).
cgroup_snapshot() {
    docker exec "$CONTAINER" sh -c '
        echo "## time"; date +%s.%N
        cd /sys/fs/cgroup
        for f in memory.events memory.pressure io.pressure cpu.pressure cpu.stat; do
            echo "## $f"; cat "$f"
        done
        echo "## memory.stat"
        grep -E "^(anon|file|file_dirty|file_writeback|pgmajfault|workingset_refault_file) " memory.stat
        echo "## memory.current"; cat memory.current
        echo "## proc.stat"; grep "^cpu[0-9]" /proc/stat
        echo "## ctxt"
        for t in /proc/1/task/*; do
            echo "$(cat $t/comm): $(grep ctxt_switches $t/status | tr -s "\t\n" "  ")"
        done' > "$1" 2>&1 || true
}

# prof_convert <dir>: every <rate>.jfr -> <rate>-{cpu,alloc,lock,wall}.{html,svg}
prof_convert() {
    local jfr base ev tmp
    for jfr in "$1"/*.jfr; do
        [[ -f "$jfr" ]] || continue
        base=${jfr%.jfr}
        for ev in cpu alloc lock wall; do
            # Skip events not requested in PROF_EVENTS (e.g. no --wall)
            [[ " $PROF_EVENTS " == *"$ev"* ]] || continue
            local opts=(--"$ev")
            [[ $ev == wall ]] && opts+=(--threads)
            "$JFRCONV" "${opts[@]}" --title "$(basename "$base") $ev" "$jfr" "$base-$ev.html" > /dev/null
            tmp=$(mktemp)
            "$JFRCONV" "${opts[@]}" -o collapsed "$jfr" "$tmp" > /dev/null
            # No samples (e.g. no contended locks above the threshold): flamegraph.pl fails on empty input
            if [[ ! -s $tmp ]]; then
                echo "no $ev samples in $(basename "$jfr")" >&2
                rm -f "$tmp"
                continue
            fi
            if [[ $ev == alloc ]]; then
                "$FLAMEGRAPH" --title "$(basename "$base") alloc" --colors mem --countname bytes "$tmp" > "$base-$ev.svg"
            elif [[ $ev == lock ]]; then
                "$FLAMEGRAPH" --title "$(basename "$base") lock" --colors java --countname ns "$tmp" > "$base-$ev.svg"
            else
                "$FLAMEGRAPH" --title "$(basename "$base") $ev" --colors java "$tmp" > "$base-$ev.svg"
            fi
            rm -f "$tmp"
        done
    done
}
