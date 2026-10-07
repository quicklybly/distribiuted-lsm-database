#!/usr/bin/env bash
# async-profiler + cgroup helpers for ramp.sh (sourced, not executed).
#
# Recording happens inside the container (JVM is PID 1), conversion happens on the host:
# the container has almost no free memory, and jfrconv starts its own JVM.
#
# Env: CONTAINER (default hl-server), TOOLS (default <repo>/.tools)
#      PROF_EVENTS (default "-e cpu --alloc 512k --wall 20ms")

CONTAINER=${CONTAINER:-hl-server}
TOOLS=${TOOLS:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)/.tools}
PROF_EVENTS=${PROF_EVENTS:--e cpu --alloc 512k --wall 20ms}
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
cgroup_snapshot() {
    docker exec "$CONTAINER" sh -c '
        cd /sys/fs/cgroup
        for f in memory.events memory.pressure io.pressure cpu.pressure cpu.stat; do
            echo "## $f"; cat "$f"
        done
        echo "## memory.stat"
        grep -E "^(anon|file|file_dirty|file_writeback|pgmajfault|workingset_refault_file) " memory.stat
        echo "## memory.current"; cat memory.current' > "$1" 2>&1 || true
}

# prof_convert <dir>: every <rate>.jfr -> <rate>-{cpu,alloc,wall}.{html,svg}
prof_convert() {
    local jfr base ev tmp
    for jfr in "$1"/*.jfr; do
        [[ -f "$jfr" ]] || continue
        base=${jfr%.jfr}
        for ev in cpu alloc wall; do
            # Skip events not requested in PROF_EVENTS (e.g. no --wall)
            [[ " $PROF_EVENTS " == *"$ev"* ]] || continue
            local opts=(--"$ev")
            [[ $ev == wall ]] && opts+=(--threads)
            "$JFRCONV" "${opts[@]}" --title "$(basename "$base") $ev" "$jfr" "$base-$ev.html" > /dev/null
            tmp=$(mktemp)
            "$JFRCONV" "${opts[@]}" -o collapsed "$jfr" "$tmp" > /dev/null
            if [[ $ev == alloc ]]; then
                "$FLAMEGRAPH" --title "$(basename "$base") alloc" --colors mem --countname bytes "$tmp" > "$base-$ev.svg"
            else
                "$FLAMEGRAPH" --title "$(basename "$base") $ev" --colors java "$tmp" > "$base-$ev.svg"
            fi
            rm -f "$tmp"
        done
    done
}
