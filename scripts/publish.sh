#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export DOTNET_PROCESSOR_COUNT=1
(cd web && bun install --frozen-lockfile && bun run build)
dotnet publish src/BulkDataPipeline.Api -c Release -m:1 -o .publish/api
dotnet publish src/BulkDataPipeline.Worker -c Release -m:1 -o .publish/worker
