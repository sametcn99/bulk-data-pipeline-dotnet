#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${BENCH_DIR:?Set BENCH_DIR to a new absolute directory outside the repository}"
[[ $BENCH_DIR = /* && $BENCH_DIR != "$PWD"/* ]]
reference=${1:-../bulk-data-pipeline}
revision=9191414a17bbb63926b62f03bbabf151d395a073
export DOTNET_PROCESSOR_COUNT=1
umask 077
mkdir "$BENCH_DIR"
mkdir "$BENCH_DIR"/{nest,csv,base,ef}
git -C "$reference" archive "$revision" | tar -x -C "$BENCH_DIR/nest"
if command -v bun >/dev/null && [[ $(bun --version) = 1.4.4 ]]; then
    cp "$(command -v bun)" "$BENCH_DIR/bun"
else
    # Match the reference Dockerfile without changing the developer's Bun version.
    source_container=$(docker create oven/bun:1.4.4)
    trap 'docker rm -v "$source_container" >/dev/null' EXIT
    docker cp "$source_container:/usr/local/bin/bun" "$BENCH_DIR/bun"
    docker rm -v "$source_container" >/dev/null
    trap - EXIT
fi
export PATH="$BENCH_DIR:$PATH"
[[ $("$BENCH_DIR/bun" --version) = 1.4.4 ]]
cp scripts/benchmark/generate.ts "$BENCH_DIR/"
(cd "$BENCH_DIR/nest" && ../bun install --frozen-lockfile && ../bun run --bun build:api)
(cd "$BENCH_DIR" && ./bun generate.ts)
tar --exclude=bin --exclude=obj --exclude=wwwroot -cf - src Directory.*.props global.json | tar -xf - -C "$BENCH_DIR/base"
patch --batch -p1 -d "$BENCH_DIR/base" < scripts/benchmark/baseline.patch
for version in base ef; do
    source_dir=$PWD
    if [[ $version == base ]]; then source_dir=$BENCH_DIR/base; fi
    for host in Api Worker; do
        dotnet publish "$source_dir/src/BulkDataPipeline.$host" -m:1 -c Release -o "$BENCH_DIR/$version/${host,,}"
    done
done
docker pull postgres:18.7-bookworm
