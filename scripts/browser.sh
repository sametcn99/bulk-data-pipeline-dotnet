#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=bdp-browser-$(openssl rand -hex 8)
export POSTGRES_PASSWORD=$(openssl rand -hex 16)
export DEMO_AUTH_PASSWORD=$(openssl rand -hex 16) DEMO_AUTH_USERNAME=demo
export API_PORT=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
trap 'docker compose down -v' EXIT
trap 'exit 1' TERM INT
docker compose up -d
curl --retry 30 --retry-delay 1 --retry-all-errors -fs "http://127.0.0.1:$API_PORT/api/health"
node web/browser/import.mjs
