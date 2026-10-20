#!/bin/sh
set -eu
SRC=$1

# char is unsigned on arm64: getopt_long's -1 never matches and every run ends in usage()
sed -i 's/^    char c, \*\*header = headers;/    int c; char **header = headers;/' "$SRC"
grep -q '^    int c; char \*\*header = headers;' "$SRC"

# time_us() reads the wall clock (gettimeofday). When the clock is stepped back (time sync in the Docker
# Desktop VM), latency comes out negative and hdr_histogram asserts. Use the monotonic clock instead.
sed -i '/^static uint64_t time_us() {/,/^}/c\
static uint64_t time_us() {\
    struct timespec t;\
    clock_gettime(CLOCK_MONOTONIC, \&t);\
    return ((uint64_t) t.tv_sec * 1000000) + t.tv_nsec / 1000;\
}' "$SRC"
sed -i 's/^#include "wrk.h"/#include <time.h>\n&/' "$SRC"
grep -q 'clock_gettime(CLOCK_MONOTONIC, &t);' "$SRC"
