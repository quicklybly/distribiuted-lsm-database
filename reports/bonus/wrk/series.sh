#!/usr/bin/env bash
# The bonus load series: L0 (healthy cost, main vs homework-bonus), L1 (outage + replay), L2 (replay batch).
# Usage: MAIN_SRC=<checkout of main> caffeinate -is ./series.sh [run ...]   (default: every run, in order)
set -uo pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
MAIN_SRC=${MAIN_SRC:?checkout of main, e.g. git worktree add --detach <dir> main}
export PROFILE=1

L0="warmup:put:40000:20s put40k:put:40000:30s put50k:put:50000:30s put60k:put:60000:30s idle:20 get60k:get:60000:30s"
L1="warmup:put:40000:30s healthy:put:40000:30s fail outage:put:40000:60s:@ recover recovery:put:40000:60s drain"
TWO_NODES=node1:8080,node2:8080

run() {
    case $1 in
        l0-main) WIPE=1 SRC_ROOT=$MAIN_SRC PHASES=$L0 "$DIR/phases.sh" l0-main ;;
        l0-bonus) WIPE=1 PHASES=$L0 "$DIR/phases.sh" l0-bonus ;;
        l1-hints) NODES=$TWO_NODES PHASES=$L1 "$DIR/phases.sh" l1-pause-hints ;;
        l1-no-hints) HINTS_ENABLED=false NODES=$TWO_NODES PHASES=$L1 "$DIR/phases.sh" l1-pause-no-hints ;;
        l1-no-heartbeat) HEARTBEAT_INTERVAL_MS=0 NODES=$TWO_NODES PHASES=$L1 "$DIR/phases.sh" l1-pause-no-heartbeat ;;
        l2-batch256) HINT_BATCH=256 NODES=$TWO_NODES PHASES=$L1 "$DIR/phases.sh" l2-pause-batch256 ;;
        *) echo "unknown run: $1" >&2; return 1 ;;
    esac
}

RUNS=${*:-l0-main l0-bonus l1-hints l1-no-hints l1-no-heartbeat l2-batch256}
for r in $RUNS; do
    echo "##### $r $(date +%T)"
    run "$r"
done
echo "##### done $(date +%T)"
