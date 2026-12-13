#!/bin/sh
# Sets the replication user's password from the environment at first init.
set -eu
: "${RUNBOOK_REPLICATOR_PASSWORD:?set RUNBOOK_REPLICATOR_PASSWORD}"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "ALTER ROLE runbook_replicator PASSWORD '${RUNBOOK_REPLICATOR_PASSWORD}'"
