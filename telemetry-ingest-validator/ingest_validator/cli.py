"""telemetry-validate --lateness-ms N [--max-events N]"""
from __future__ import annotations

import argparse
from pathlib import Path

from .registry import DeviceRegistry
from .stream import run

ROOT = Path(__file__).resolve().parent.parent


def main():
    ap = argparse.ArgumentParser(prog="telemetry-validate",
                                 description="Validate telemetry.raw into validated/late/dlq lanes")
    ap.add_argument("--lateness-seconds", type=float, default=300,
                    help="max accepted device timestamp age (default: 300 seconds)")
    ap.add_argument("--future-skew-seconds", type=float, default=30,
                    help="maximum future clock skew (default: 30 seconds)")
    ap.add_argument("--device-registry", required=True,
                    help="trusted version 1 simulator device registry JSON")
    ap.add_argument("--dedupe-size", type=int, default=100_000)
    ap.add_argument("--group-id", default="telemetry-ingest-validator")
    ap.add_argument("--offset-reset", choices=("earliest", "latest"), default="earliest",
                    help="initial position for a group without committed offsets")
    ap.add_argument("--idle-timeout-seconds", type=float, default=30,
                    help="idle stop timeout for bounded runs (default: 30 seconds)")
    ap.add_argument("--max-events", type=int, default=None,
                    help="stop after N consumed events (default: run forever)")
    ap.add_argument("--schema", default=str(
        ROOT.parent / "telemetry-load-simulator/schemas/telemetry_metric.avsc"),
        help="envelope .avsc for telemetry.validated serialization")
    ap.add_argument("--device-state", action="store_true",
                    help="also publish compacted latest-readings snapshots to device.state")
    ap.add_argument("--device-state-schema-dir", default=str(ROOT.parent / "schemas"),
                    help="directory containing device.state-key.avsc and device.state-value.avsc")
    args = ap.parse_args()
    if args.lateness_seconds < 0 or args.future_skew_seconds < 0 or args.idle_timeout_seconds <= 0:
        ap.error("timestamp limits must be nonnegative and idle timeout must be positive")
    registry = DeviceRegistry.load(args.device_registry)
    try:
        run(device_registry=registry, lateness_ms=int(args.lateness_seconds * 1000),
            max_future_ms=int(args.future_skew_seconds * 1000),
            dedupe_size=args.dedupe_size,
            group_id=args.group_id, offset_reset=args.offset_reset,
            max_events=args.max_events, idle_timeout_seconds=args.idle_timeout_seconds,
            schema_path=args.schema, device_state=args.device_state,
            device_state_schema_dir=args.device_state_schema_dir)
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
