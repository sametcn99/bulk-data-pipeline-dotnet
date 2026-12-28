#!/usr/bin/env bash
# Use an isolated prepared workspace. One fresh stack per trial.
set -euo pipefail
export IMPORT_SET_BASED_ERRORS=0 IMPORT_SET_BASED=0 IMPORT_ALLOCATIONS=0
cd "$(dirname "$0")"
: "${BENCH_DIR:?Run prepare.sh first}"
phase=${1:-all}
case "$phase" in all|first|repeat|validate) ;; *) exit 2 ;; esac
run() {
    while pgrep -x updatedb >/dev/null || ! awk 'NR==1{split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io; do sleep 3; done
    nice -n 12 python3 run.py "$@"
}
screen() {
    local round=$1 key limit size label tier
    shift
    for key in "$@"; do
        limit='' size=1000 label=ef tier=1
        case "$key" in
            cdefault) ;;
            c50|c100) limit=${key#c} ;;
            r500|r2000|r4000) size=${key#r} ;;
            jit) tier=0 ;;
            combo) label=prepared tier=0 ;;
            prepare) label=prepared ;;
            *) exit 2 ;;
        esac
        IMPORT_PROFILE=1 ROWS_PER_BATCH=$size EF_MAX_BATCH_SIZE=$limit WORKER_TIERED=$tier run "$label" "$key$round" 10k 100k
    done
}
if [[ $phase == all || $phase == first ]]; then
    [[ ! -e $BENCH_DIR/measurements.jsonl ]] || { echo "Use a fresh benchmark directory"; exit 1; }
    screen '' cdefault c50 c100 r500 r2000 r4000 jit combo prepare
fi
if [[ $phase == all || $phase == repeat ]]; then
    screen -2 r4000 r2000 r500 c100 c50 cdefault
    screen -3 c100 r2000 cdefault r4000 c50 r500
fi
if [[ $phase == all || $phase == validate ]]; then
    export IMPORT_PROFILE=0 ROWS_PER_BATCH=1000 EF_MAX_BATCH_SIZE=''
    confirm() {
        local round=$1
        shift
        local cases=(10k 100k)
        if [[ $round == 1 ]]; then cases+=(mixed invalid pair 1m); fi
        for label in "$@"; do
            if [[ $label == prepared ]]; then
                WORKER_TIERED=0 run prepared "validate-$round" "${cases[@]}"
            else
                WORKER_TIERED=1 run "$label" "validate-$round" "${cases[@]}"
            fi
        done
    }
    confirm 1 ef prepared nest
    confirm 2 prepared nest ef
    confirm 3 nest ef prepared
fi
