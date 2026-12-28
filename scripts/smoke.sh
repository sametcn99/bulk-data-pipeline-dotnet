#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export TEST_DB_CONTAINER=bdp-test-$$ DEMO_AUTH_USERNAME=test DEMO_AUTH_PASSWORD="$(openssl rand -hex 16)" PGPASSWORD="$(openssl rand -hex 16)" PGHOST=127.0.0.1 PGUSER=postgres PGDATABASE=postgres
export POSTGRES_PASSWORD=$PGPASSWORD
temp=$(mktemp -d)
export UPLOAD_DIR="$temp/uploads"
cleanup(){
 for pid in ${worker:-} ${api:-}; do kill "$pid" 2>/dev/null || true; wait "$pid" || true; done
 docker rm -fv "$TEST_DB_CONTAINER" >/dev/null
 rm -rf "$temp"
}
docker run --rm -d --label bdp.test=disposable --name "$TEST_DB_CONTAINER" -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:18.7-bookworm >/dev/null
trap cleanup EXIT
trap "exit 1" TERM INT
export PGPORT=$(docker port "$TEST_DB_CONTAINER" 5432/tcp|cut -d: -f2)
export PORT=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
export TEST_URL=http://127.0.0.1:$PORT
for n in {1..60}; do pg_isready -q && break; sleep .2; done
if [[ ${1:-} == reference ]]; then
 cp -r ../bulk-data-pipeline/dist "$temp/"
 ln -s "$(realpath ../bulk-data-pipeline/node_modules)" "$temp/node_modules"
 (cd "$temp"; exec bun dist/main.js) >"$temp/api" 2>&1 & api=$!
else
 export ASPNETCORE_CONTENTROOT="$PWD/src/BulkDataPipeline.Api" RESET_SLOTS=1 ASPNETCORE_URLS=$TEST_URL ConnectionStrings__Pipeline="Host=$PGHOST;Port=$PGPORT;Database=postgres;Username=postgres;Password=$PGPASSWORD"
 dotnet src/BulkDataPipeline.Api/bin/Debug/net10.0/BulkDataPipeline.Api.dll --migrate
 dotnet src/BulkDataPipeline.Api/bin/Debug/net10.0/BulkDataPipeline.Api.dll >"$temp/api" 2>&1 & api=$!
fi
for n in {1..80}; do curl -fs "$TEST_URL/api/health" && break; sleep .2; done
if [[ ${1:-} == recovery ]]; then
 python3 scripts/recovery.py || { tail -45 "$temp/api"; exit 1; }
 exit
fi
if [[ ${1:-} == reference ]]; then
 (cd "$temp"; exec bun dist/worker-main.js) >"$temp/worker" 2>&1 & worker=$!
else
 dotnet src/BulkDataPipeline.Worker/bin/Debug/net10.0/BulkDataPipeline.Worker.dll >"$temp/worker" 2>&1 & worker=$!
fi
python3 scripts/compare.py || { tail -n 30 "$temp/api" "$temp/worker"; exit 1; }
if [[ ${IMPORT_SET_BASED_ERRORS:-0} == 1 && ${1:-} != reference ]]; then
 python3 scripts/batch_checks.py || { tail -n 30 "$temp/api" "$temp/worker"; exit 1; }
fi
