#!/usr/bin/env bash
# End-to-end acceptance runner for the snapshot/rollback feature.
#
# Builds (or reuses) the Permify binary, starts it with the in-memory engine on
# isolated ports, and runs scripts/acceptance/snapshot_rollback_acceptance.py
# against the REST API.
#
# Overrides:
#   PERMIFY_BIN   path to an existing permify binary (default: build to /tmp)
#   HTTP_PORT     REST port (default 3496)
#   GRPC_PORT     gRPC port (default 3498)
#   DIST_PORT     distributed invoker port (default 3499)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

HTTP_PORT="${HTTP_PORT:-3496}"
GRPC_PORT="${GRPC_PORT:-3498}"
DIST_PORT="${DIST_PORT:-3499}"

if [[ -z "${PERMIFY_BIN:-}" ]]; then
  PERMIFY_BIN="/tmp/permify-snap-accept"
  echo "==> building permify binary to ${PERMIFY_BIN}"
  (
    cd "${REPO_ROOT}"
    # Prefer a preinstalled Go 1.26+ toolchain; fall back to the toolchain
    # shipped with this evaluation image.
    if [[ -x /home/dev/go1.27.4/go/bin/go ]]; then
      export PATH="/home/dev/go1.27.4/go/bin:${PATH}"
    elif [[ -x /home/dev/tools/go1.27.1/bin/go ]]; then
      export PATH="/home/dev/tools/go1.27.1/bin:${PATH}"
    fi
    export GOTOOLCHAIN=local
    [[ -d /home/dev/go/pkg/mod ]] && export GOPATH=/home/dev/go GOMODCACHE=/home/dev/go/pkg/mod
    [[ -d /home/dev/.cache/go-build ]] && export GOCACHE=/home/dev/.cache/go-build
    export GOPROXY=https://goproxy.cn,direct GOSUMDB=off
    unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY all_proxy || true
    go build -o "${PERMIFY_BIN}" ./cmd/permify
  )
fi

CONFIG_FILE="/tmp/permify-accept-config.$$.yaml"
LOG_FILE="/tmp/permify-accept.log.$$"

cat > "${CONFIG_FILE}" <<EOF
server:
  host: 127.0.0.1
  rate_limit: 100000
  http:
    enabled: true
    port: "${HTTP_PORT}"
    grpc_target_host: 127.0.0.1
  grpc:
    port: "${GRPC_PORT}"
distributed:
  enabled: false
  port: "${DIST_PORT}"
database:
  engine: memory
  auto_migrate: false
logger:
  level: warn
  enabled: false
EOF

echo "==> starting permify (http=${HTTP_PORT} grpc=${GRPC_PORT}) log=${LOG_FILE}"
"${PERMIFY_BIN}" serve --config "${CONFIG_FILE}" >"${LOG_FILE}" 2>&1 &
SERVER_PID=$!

cleanup() {
  if kill -0 "${SERVER_PID}" 2>/dev/null; then
    kill "${SERVER_PID}" 2>/dev/null || true
    wait "${SERVER_PID}" 2>/dev/null || true
  fi
  rm -f "${CONFIG_FILE}" "${LOG_FILE}"
}
trap cleanup EXIT

echo "==> waiting for healthz"
for i in $(seq 1 120); do
  if curl -fsS "http://127.0.0.1:${HTTP_PORT}/healthz" >/dev/null 2>&1; then
    echo "    healthy"
    break
  fi
  if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
    echo "server exited early; log tail:" >&2
    tail -n 80 "${LOG_FILE}" >&2 || true
    exit 1
  fi
  sleep 0.5
  if [[ "${i}" -eq 120 ]]; then
    echo "health check timeout; log tail:" >&2
    tail -n 80 "${LOG_FILE}" >&2 || true
    exit 1
  fi
done

echo "==> running acceptance scenario"
python3 "${SCRIPT_DIR}/snapshot_rollback_acceptance.py" --base-url "http://127.0.0.1:${HTTP_PORT}"
