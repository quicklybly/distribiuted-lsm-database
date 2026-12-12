#!/usr/bin/env bash

WRK_SCRIPTS=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
WRK_COMPOSE="$WRK_SCRIPTS/../../../compose.yaml"
WRK_MODE=${WRK_MODE:-docker}
# compose builds the wrk image from and mounts /wrk to WRK_DIR
export WRK_DIR=$WRK_SCRIPTS
export WRK_CPUSET=${WRK_CPUSET:-8-15}
# "node1:8080,node2:8080": wrk2 threads are spread over these nodes (common.lua), empty: the URL's host
export NODES=${NODES:-}

wrk_build() {
    [[ $WRK_MODE == docker ]] || return 0
    docker compose -f "$WRK_COMPOSE" --profile load build -q wrk
}

# run_wrk2 <put|get> <wrk2 args...>
run_wrk2() {
    local type=$1
    shift
    if [[ $WRK_MODE == host ]]; then
        wrk2 "$@" -s "$WRK_SCRIPTS/$type.lua" "${URL:-http://localhost:8080}"
        return
    fi
    docker compose -f "$WRK_COMPOSE" --profile load run --rm -T wrk \
        "$@" -s "/wrk/$type.lua" "${URL:-http://server:8080}"
}
