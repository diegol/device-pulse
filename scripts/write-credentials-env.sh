#!/usr/bin/env bash
# Persist terraform/phase0/core outputs to credentials.env (gitignored, chmod 600).
# Keys that don't apply (e.g. Flink disabled) are written empty rather than stale.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CREDS="$ROOT/credentials.env"
CORE="$ROOT/terraform/phase0/core"

cd "$CORE"
OUT=$(terraform output -json)

val() { python3 -c "import json,sys;print(json.loads(sys.argv[1])['$1']['value'])" "$OUT"; }

if git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  git -C "$ROOT" check-ignore credentials.env >/dev/null || {
    echo "credentials.env is not gitignored — refusing to write secrets" >&2
    exit 1
  }
else
  grep -qx 'credentials.env' "$ROOT/.gitignore" 2>/dev/null || {
    echo "credentials.env" >> "$ROOT/.gitignore"
    echo "Added credentials.env to .gitignore (repo is not git-initialised yet)"
  }
fi

{
  echo "# --- Deployment settings ---"
  echo "TF_VAR_environment_name=$(val environment_id)"
  echo "CONFLUENT_ENVIRONMENT_ID=$(val environment_id)"
  echo "CONFLUENT_DEPLOYED_AS=${USER:-unknown}@example.com"
  echo
  echo "# --- Kafka cluster ---"
  echo "KAFKA_CLUSTER_ID=$(val kafka_cluster_id)"
  echo "BOOTSTRAP_SERVERS=$(val bootstrap_servers)"
  echo "KAFKA_REST_ENDPOINT=$(val kafka_rest_endpoint)"
  echo "KAFKA_API_KEY=$(val kafka_api_key)"
  echo "KAFKA_API_SECRET=$(val kafka_api_secret)"
  echo
  echo "# --- Schema Registry ---"
  echo "SCHEMA_REGISTRY_URL=$(val schema_registry_url)"
  echo "SCHEMA_REGISTRY_API_KEY=$(val schema_registry_api_key)"
  echo "SCHEMA_REGISTRY_API_SECRET=$(val schema_registry_api_secret)"
  echo
  echo "# --- Flink ---"
  echo "FLINK_COMPUTE_POOL_ID=$(val flink_compute_pool_id)"
  echo "FLINK_API_KEY=$(val flink_api_key)"
  echo "FLINK_API_SECRET=$(val flink_api_secret)"
} > "$CREDS"

chmod 600 "$CREDS"
echo "Wrote $(grep -c '=' "$CREDS") keys to credentials.env"
