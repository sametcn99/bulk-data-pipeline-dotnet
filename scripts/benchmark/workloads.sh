#!/usr/bin/env bash
# Run one disposable stack at a time. Resume after interruption by passing
# the same phase again. Reference files and published binaries must be unchanged.
set -euo pipefail
cd "$(dirname "$0")"
: "${BENCH_DIR:?Prepare a fresh benchmark directory}"
[[ $BENCH_DIR = /* && -x $BENCH_DIR/bun && -d $BENCH_DIR/ef && -f $BENCH_DIR/workload-inputs.json ]]
umask 077
exec 9>"$BENCH_DIR/workloads.lock"
flock -n 9 || { echo "Another benchmark is running"; exit 1; }
trial() {
    local suffix="" dir="$BENCH_DIR/trials"
    if [[ ${4:-} == --profile ]]; then suffix="-profile"; fi
    local file="$dir/$2-$1-$3$suffix"
    if [[ -e $file.json ]]; then echo "Already recorded $file"; return; fi
    if [[ -e $file.partial ]]; then
        mkdir -p "$dir/interrupted"
        mv "$file.partial" "$dir/interrupted/$(basename "$file")-$(date +%s%N).json"
    fi
    while [[ -n $(docker ps -q --filter name=bdp-bench-) ]] || pgrep -x updatedb >/dev/null ||
        ! awk 'NR==1 {split($2,a,"=");exit (a[2]>1)}' /proc/pressure/io; do sleep 3; done
    nice -n 12 ionice -c 2 -n 7 python3 workloads.py "$@"
}
if (( $# == 0 )); then set -- mix million aligned cold concurrent recovery scale profile; fi
for phase in "$@"; do
    case "$phase" in
        mix)
            for engine in optimistic nest preflight row-errors returning; do trial "$engine" mix 1; done
            for engine in returning row-errors preflight nest optimistic; do trial "$engine" mix 2; done ;;
        million)
            for engine in optimistic nest preflight returning; do trial "$engine" million 1; done
            for engine in returning preflight nest optimistic; do trial "$engine" million 2; done ;;
        aligned)
            for engine in optimistic nest; do trial "$engine" aligned 1; done
            for engine in nest optimistic; do trial "$engine" aligned 2; done ;;
        concurrent)
            for engine in nest optimistic preflight returning; do trial "$engine" concurrent 1; done
            for engine in returning preflight optimistic nest; do trial "$engine" concurrent 2; done ;;
        cold|scale)
            for engine in nest optimistic; do trial "$engine" "$phase" 1; done ;;
        recovery)
            for engine in optimistic nest preflight returning; do trial "$engine" recovery 1; done ;;
        profile)
            for engine in row-errors optimistic preflight returning; do trial "$engine" mix 1 --profile; done ;;
        *) echo "Unknown phase $phase" >&2; exit 2 ;;
    esac
done
