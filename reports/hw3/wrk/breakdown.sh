#!/usr/bin/env bash
# Usage: ./breakdown.sh <result dir> <rate>
# CPU us per request by category (all nodes of the run summed) and worker / selector states, from the run's
# <rate>.<container>.jfr files (raw .jfr are in results/results-archive.tar.xz).
set -euo pipefail

DIR=${1:?result dir}
RATE=${2:?rate}
SCRIPTS=$(cd "$(dirname "$0")" && pwd)
JFRCONV="$SCRIPTS/../../../.tools/async-profiler-4.5-macos/bin/jfrconv"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

for jfr in "$DIR/$RATE".*.jfr; do
    name=$(basename "$jfr" .jfr)
    "$JFRCONV" --cpu -o collapsed "$jfr" "$TMP/$name.cpu" > /dev/null
    "$JFRCONV" --wall --threads -o collapsed "$jfr" "$TMP/$name.wall" > /dev/null
done
requests=$(awk '/requests in/ {print $1; exit}' "$DIR/$RATE.txt")
python3 "$SCRIPTS/cpu_breakdown.py" "$requests" "$TMP"/*.cpu
python3 "$SCRIPTS/wall_breakdown.py" "$TMP"/*.wall
