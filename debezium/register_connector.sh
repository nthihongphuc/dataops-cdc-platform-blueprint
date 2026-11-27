#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONNECTOR_FILE="${SCRIPT_DIR}/connectors/pg_retail_connector.json"
CONNECTOR_NAME="retail-pg-cdc-connector"

# Load local .env defaults when present without overwriting already-exported variables
if [[ -f "${REPO_ROOT}/.env" ]]; then
  while IFS='=' read -r raw_key raw_val; do
    key="${raw_key#"${raw_key%%[![:space:]]*}"}"
    key="${key%"${key##*[![:space:]]}"}"
    [[ -z "${key}" || "${key}" == \#* ]] && continue
    val="${raw_val%$'\r'}"
    val="${val#\"}"
    val="${val%\"}"
    val="${val#\'}"
    val="${val%\'}"
    if [[ -z "${!key+x}" ]]; then
      export "${key}=${val}"
    fi
  done < "${REPO_ROOT}/.env"
fi

DEBEZIUM_URL="${DEBEZIUM_URL:-http://127.0.0.1:${DEBEZIUM_PORT:-28083}}"
PG_DB="${PG_DB:-retail_oltp}"
PG_CDC_USER="${PG_CDC_USER:-debezium_cdc}"
PG_CDC_PASSWORD="${PG_CDC_PASSWORD:-CHANGE_ME_LOCAL_CDC_PWD}"

if command -v python3 >/dev/null 2>&1 && python3 --version >/dev/null 2>&1; then
  PYTHON_BIN="python3"
elif command -v python >/dev/null 2>&1 && python --version >/dev/null 2>&1; then
  PYTHON_BIN="python"
else
  echo "ERROR: Neither python3 nor python is available in PATH." >&2
  exit 1
fi

echo "Waiting for Debezium Connect API at ${DEBEZIUM_URL} ..."
READY=0
for _ in $(seq 1 30); do
  if curl -sf "${DEBEZIUM_URL}/connectors" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 2
done
if [[ "${READY}" -ne 1 ]]; then
  echo "ERROR: Debezium Connect API at ${DEBEZIUM_URL} did not become ready in time." >&2
  exit 1
fi

PAYLOAD="$(
  PG_DB="$PG_DB" PG_CDC_USER="$PG_CDC_USER" PG_CDC_PASSWORD="$PG_CDC_PASSWORD" \
  "${PYTHON_BIN}" - "$CONNECTOR_FILE" <<'PY'
import json
import os
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    doc = json.load(fh)

cfg = doc["config"]
for key, val in list(cfg.items()):
    if isinstance(val, str):
        val = val.replace("${PG_DB}", os.environ["PG_DB"])
        val = val.replace("${PG_CDC_USER}", os.environ["PG_CDC_USER"])
        val = val.replace("${PG_CDC_PASSWORD}", os.environ["PG_CDC_PASSWORD"])
        cfg[key] = val

print(json.dumps(cfg))
PY
)"

echo "Registering connector '${CONNECTOR_NAME}' (idempotent PUT) ..."
curl -sf -X PUT \
  -H "Content-Type: application/json" \
  --data "${PAYLOAD}" \
  "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}/config" >/dev/null

echo "Polling connector status until RUNNING ..."
for _ in $(seq 1 30); do
  STATUS_JSON="$(curl -sf "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
  if [[ -n "${STATUS_JSON}" ]] && "${PYTHON_BIN}" - "${STATUS_JSON}" <<'PY'
import json
import sys

try:
    payload = json.loads(sys.argv[1])
except Exception:
    sys.exit(1)

conn_state = payload.get("connector", {}).get("state")
tasks = payload.get("tasks") or []
ok = conn_state == "RUNNING" and len(tasks) > 0 and all(t.get("state") == "RUNNING" for t in tasks)
sys.exit(0 if ok else 1)
PY
  then
    echo "Connector '${CONNECTOR_NAME}' is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "ERROR: Connector '${CONNECTOR_NAME}' did not reach RUNNING state in time." >&2
curl -s "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}/status" >&2 || true
exit 1
