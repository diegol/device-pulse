#!/usr/bin/env bash
# Expands ${env:VAR} placeholders in the connector JSON and registers it with
# the local Connect worker. Run after `docker compose --profile cdc up` is
# healthy. Requires env: BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET,
# RUNBOOK_REPLICATOR_PASSWORD, and optionally CONNECT_URL (default
# http://localhost:58083).
set -euo pipefail
cd "$(dirname "$0")"
CONNECT_URL="${CONNECT_URL:-http://localhost:58083}"

config=$(python3 - <<'EOF'
import json, os, re
doc = json.load(open("connector/runbooks-connector.json"))
text = json.dumps(doc)
missing = []

def sub(m):
    name = m.group(1)
    if name not in os.environ:
        missing.append(name)
        return m.group(0)
    return os.environ[name]

text = re.sub(r"\$\{env:([A-Z0-9_]+)\}", sub, text)
if missing:
    raise SystemExit("missing env vars: " + ", ".join(missing))
print(text)
EOF
)

curl -sf -X POST "$CONNECT_URL/connectors" -H 'Content-Type: application/json' \
  -d "$config" | python3 -m json.tool
