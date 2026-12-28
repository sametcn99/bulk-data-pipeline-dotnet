#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${BENCH_DIR:?Run prepare.sh first}"
export ROWS_PER_BATCH=1000 EF_MAX_BATCH_SIZE='' IMPORT_PROFILE=0 IMPORT_ALLOCATIONS=0
export IMPORT_OPTIMISTIC_INSERTS=1 IMPORT_INSERT_MODEL=1 WORKER_TIERED=1 BENCH_LOH=1 BENCH_STATEMENTS=0
export IMPORT_SET_BASED_ERRORS=0 IMPORT_SET_BASED=0
if (( $# == 0 )); then
    [[ ! -e $BENCH_DIR/measurements.jsonl ]] || { echo "Use a new benchmark directory"; exit 1; }
    set -- nest1 set1 row1 row2 set2 nest2 row-profile set-profile row-ticks set-ticks
fi
for trial in "$@"; do
    while pgrep -x updatedb >/dev/null || ! awk 'NR==1{split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io; do sleep 3; done
    (
        label=prepared
        cases=(1m grow)
        case "$trial" in
            nest[12]) label=nest ;;
            row[12]|set[12]) ;;
            row-profile|set-profile) export IMPORT_PROFILE=1 BENCH_STATEMENTS=1; cases=(1m) ;;
            row-ticks|set-ticks) export IMPORT_PROFILE=1 IMPORT_ALLOCATIONS=1; cases=(100k) ;;
            set-check) cases=(mixed invalid pair) ;;
            *) echo "Unknown trial $trial" >&2; exit 2 ;;
        esac
        if [[ $trial == set* ]]; then export IMPORT_SET_BASED=1; fi
        nice -n 12 python3 run.py "$label" "$trial" "${cases[@]}"
    )
done
