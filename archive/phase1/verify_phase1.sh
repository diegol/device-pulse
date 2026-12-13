#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export PYTHONDONTWRITEBYTECODE=1
(
  cd "$ROOT/telemetry-ingest-validator"
  .venv/bin/python -m pytest -q -p no:cacheprovider tests
)
(
  cd "$ROOT/telemetry-load-simulator"
  .venv/bin/python -m pytest -q -p no:cacheprovider tests
)
(
  cd "$ROOT"
  telemetry-ingest-validator/.venv/bin/python -m pytest -q -p no:cacheprovider tests/phase1
  telemetry-ingest-validator/.venv/bin/python scripts/phase1_acceptance.py --help
)
terraform -chdir="$ROOT/terraform/phase1/pipeline" fmt -check -recursive
terraform -chdir="$ROOT/terraform/phase1/pipeline" validate
terraform -chdir="$ROOT/terraform/phase1/pipeline" test -no-color
