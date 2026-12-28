#!/usr/bin/env bash
# Each series uses a new stack. Keep the process, connections and caches across files.
set -euo pipefail
export IMPORT_SET_BASED_ERRORS=0 IMPORT_SET_BASED=0 IMPORT_ALLOCATIONS=0
cd "$(dirname "$0")"
: "${BENCH_DIR:?Run prepare.sh first in a fresh directory}"
export ROWS_PER_BATCH=1000 EF_MAX_BATCH_SIZE='' IMPORT_PROFILE=0 IMPORT_INSERT_MODEL=0
export IMPORT_OPTIMISTIC_INSERTS=0 WORKER_TIERED=1 BENCH_LOH=0 BENCH_STATEMENTS=0
run() {
    while pgrep -x updatedb >/dev/null || ! awk 'NR==1{split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io; do sleep 3; done
    nice -n 12 python3 run.py "$@"
}
series() {
    case "$1" in
        baseline-profile) IMPORT_PROFILE=1 run prepared "$1" 1m ;;
        insert-profile) IMPORT_INSERT_MODEL=1 IMPORT_PROFILE=1 run prepared "$1" 1m ;;
        nest) run nest "$1" 1m 1m 1m ;;
        control) run prepared "$1" 1m 1m 1m ;;
        pg-nest) BENCH_STATEMENTS=1 run nest "$1" 100k ;;
        pg-ef) BENCH_STATEMENTS=1 IMPORT_PROFILE=1 run prepared "$1" 100k ;;
        loh-profile) BENCH_LOH=1 IMPORT_PROFILE=1 run prepared "$1" 1m ;;
        candidate) IMPORT_OPTIMISTIC_INSERTS=1 BENCH_LOH=1 IMPORT_INSERT_MODEL=1 run prepared "$1" 1m 1m 1m ;;
        combined-profile) IMPORT_OPTIMISTIC_INSERTS=1 BENCH_LOH=1 IMPORT_INSERT_MODEL=1 IMPORT_PROFILE=1 run prepared "$1" 1m ;;
        previous) WORKER_TIERED=0 run prepared "$1" 1m 1m 1m ;;
        *) echo "Unknown series $1" >&2; exit 2 ;;
    esac
}
if (( $# == 0 )); then
    [[ ! -e $BENCH_DIR/measurements.jsonl ]] || { echo "Use a new benchmark directory"; exit 1; }
    set -- baseline-profile insert-profile pg-nest pg-ef loh-profile previous nest control candidate combined-profile
fi
for name in "$@"; do
    series "$name"
done
