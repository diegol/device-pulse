#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export PYTHONDONTWRITEBYTECODE=1
bash "$ROOT/scripts/verify_phase1.sh"
cd "$ROOT"
telemetry-ingest-validator/.venv/bin/python -m pytest -q -p no:cacheprovider tests/phase2
telemetry-ingest-validator/.venv/bin/ruff check scripts/phase2_*.py tests/phase2
terraform -chdir=terraform/phase2/pipeline fmt -check -recursive
terraform -chdir=terraform/phase2/pipeline validate
terraform -chdir=terraform/phase2/pipeline test -no-color
