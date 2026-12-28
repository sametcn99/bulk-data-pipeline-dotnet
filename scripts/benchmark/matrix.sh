#!/usr/bin/env bash
set -euo pipefail
export IMPORT_SET_BASED_ERRORS=0 IMPORT_SET_BASED=0 IMPORT_ALLOCATIONS=0
cd "$(dirname "$0")"
: "${BENCH_DIR:?Run prepare.sh first}"
[[ ! -e $BENCH_DIR/measurements.jsonl ]] || { echo "Use a fresh benchmark directory"; exit 1; }
run() {
    while pgrep -x updatedb >/dev/null || ! awk 'NR==1{split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io; do sleep 3; done
    nice -n 12 python3 run.py "$@"
}
for label in base nest ef; do run "$label" 1 10k 100k mixed invalid pair 1m; done
for label in nest ef base; do run "$label" 2 10k 100k; done
for label in ef base nest; do run "$label" 3 10k 100k; done
if [[ ${TUNE:-0} = 1 ]]; then
    run prepared 1 10k 100k 1m
    run ef control 10k 100k 1m
    run prepared full 10k 100k mixed invalid pair 1m
    for trial in 2 3; do run prepared "$trial" 10k 100k; done
fi
for label in ef nest; do run "$label" 4 10k 100k mixed invalid pair 1m; done
for label in nest ef; do run "$label" 5 10k 100k mixed invalid pair 1m; done
python3 compare.py
