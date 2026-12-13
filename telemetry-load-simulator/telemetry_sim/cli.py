"""uv run telemetry-sim --scenario scenarios/demo.yaml [--dry-run|--kafka ...]"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import load_scenario
from .producer import Emitters
from .simulator import Simulator, run

ROOT = Path(__file__).resolve().parent.parent


def main():
    ap = argparse.ArgumentParser(prog="telemetry-sim",
                                 description="Deterministic synthetic telemetry producer")
    ap.add_argument("--scenario", required=True, help="scenario YAML path")
    ap.add_argument("--dry-run", action="store_true", help="print events instead of producing")
    ap.add_argument("--export-device-registry", help="write trusted POC device registry JSON, then exit")
    ap.add_argument("--bootstrap", help="Kafka bootstrap servers")
    ap.add_argument("--topic", default="telemetry.raw")
    ap.add_argument("--schema-registry", help="Schema Registry URL (enables Avro)")
    ap.add_argument("--schema", default=str(ROOT / "schemas/telemetry_metric.avsc"))
    args = ap.parse_args()

    sc = load_scenario(args.scenario)
    if args.export_device_registry:
        fields = ("tenant_id", "device_id", "site_id", "device_type", "site_tag")
        devices = [{field: getattr(device, field) for field in fields}
                   for device in Simulator(sc).devices]
        Path(args.export_device_registry).write_text(
            json.dumps({"version": 1, "devices": devices}, indent=2) + "\n")
        return

    if args.dry_run or not args.bootstrap:
        if not args.dry_run:
            print("no --bootstrap given; falling back to dry-run")
        emit = Emitters.dry_run()
    else:
        emit = Emitters.kafka(
            bootstrap=args.bootstrap, topic=args.topic,
            schema_registry=args.schema_registry, schema_path=args.schema,
            delivered=print, failed=print)

    run(sc, emit)
    if hasattr(emit, "flush"):
        emit.flush()


if __name__ == "__main__":
    main()
