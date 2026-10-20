#!/usr/bin/env bash

WRK_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
WRK_COMPOSE="$WRK_DIR/../../../compose.yaml"
WRK_MODE=${WRK_MODE:-docker}
export WRK_CPUSET=${WRK_CPUSET:-4-11}

wrk_build() {
    [[ $WRK_MODE == docker ]] || return 0
    docker compose -f "$WRK_COMPOSE" --profile load build -q wrk
}

# run_wrk2 <put|get> <wrk2 args...>
run_wrk2() {
    local type=$1
    shift
    if [[ $WRK_MODE == host ]]; then
        wrk2 "$@" -s "$WRK_DIR/$type.lua" "${URL:-http://localhost:8080}"
        return
    fi
    docker compose -f "$WRK_COMPOSE" --profile load run --rm -T wrk \
        "$@" -s "/wrk/$type.lua" "${URL:-http://server:8080}"
}
