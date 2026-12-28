#!/usr/bin/env bash
# These runs include profiling overhead and must stay out of timing summaries.
set -euo pipefail
cd "$(dirname "$0")"
: "${BENCH_DIR:?Run prepare.sh first}"
base=$BENCH_DIR
[[ $base = /* && -d $base/ef/worker && -d $base/csv ]]
exec 9>"$base/workloads.lock"
flock -n 9 || { echo "Another benchmark is running"; exit 1; }
umask 077
export BENCH_VERIFY_PAYLOAD=1
export IMPORT_INSERT_MODEL=1 IMPORT_PROFILE=1 IMPORT_OPTIMISTIC_INSERTS=1 IMPORT_SET_BASED=1
export WORKER_TIERED=1 IMPORT_ALLOCATIONS=0 BENCH_DUPLICATE_MODE='' BENCH_LOH=1
export EF_MAX_BATCH_SIZE='' ROWS_PER_BATCH=1000
if [[ ! -f "$base/previous-parser/.published" ]]; then
    mkdir "$base/previous-parser"
    # Hold the batch writer, database and EF options constant during parser comparison.
    repo=$(cd ../.. && pwd)
    tar --exclude=obj --exclude=bin --exclude=wwwroot -C "$repo" -cf - src Directory.Build.props Directory.Packages.props global.json |
        tar -xf - -C "$base/previous-parser"
    patch --batch -p1 -d "$base/previous-parser" < previous-parser.patch
    mkdir "$base/previous-parser/ef"
    ln -s "$base/ef/api" "$base/previous-parser/ef/api"
    DOTNET_PROCESSOR_COUNT=1 nice -n 12 dotnet publish "$base/previous-parser/src/BulkDataPipeline.Worker" -m:1 -c Release -o "$base/previous-parser/ef/worker"
    touch "$base/previous-parser/.published"
fi
for mode in previous-parser final statement-batch statement-row; do
    export BENCH_DIR="$base/$mode"
    mkdir -p "$BENCH_DIR"
    if [[ -f "$BENCH_DIR/.complete" && -f "$BENCH_DIR/measurements.jsonl" ]]; then
        echo "Already recorded $mode"
        continue
    fi
    for folder in csv ef; do
        if [[ ! -e "$BENCH_DIR/$folder" ]]; then ln -s "$base/$folder" "$BENCH_DIR/"; fi
    done
    if [[ -e "$BENCH_DIR/measurements.jsonl" ]]; then
        mkdir -p "$BENCH_DIR/interrupted"
        mv "$BENCH_DIR/measurements.jsonl" "$BENCH_DIR/interrupted/$(date +%s%N).jsonl"
    fi
    while pgrep -x updatedb >/dev/null || ! awk 'NR==1{split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io;do sleep 3;done
    if [[ $mode == final || $mode == previous-parser ]]; then
        IMPORT_SET_BASED_ERRORS=1 BENCH_STATEMENTS=0 nice -n 12 ionice -c 2 -n 7 python3 run.py prepared "$mode-profile" 1m invalid mixed
    else
        isbatch=0
        if [[ $mode == statement-batch ]];then isbatch=1;fi
        IMPORT_SET_BASED_ERRORS=$isbatch BENCH_STATEMENTS=1 nice -n 12 ionice -c 2 -n 7 python3 run.py prepared "$mode" invalid mixed
    fi
    touch "$BENCH_DIR/.complete"
done
