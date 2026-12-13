"""runbook-materialize [--max-events N] --group-id G"""
from __future__ import annotations

import argparse
from pathlib import Path

from .stream import run

ROOT = Path(__file__).resolve().parent.parent


def main():
    ap = argparse.ArgumentParser(
        prog="runbook-materialize",
        description="Materialize runbooks.cdc Debezium envelopes into normalized runbooks")
    ap.add_argument("--group-id", default="runbook-materializer")
    ap.add_argument("--offset-reset", choices=("earliest", "latest"), default="earliest",
                    help="initial position for a group without committed offsets")
    ap.add_argument("--idle-timeout-seconds", type=float, default=30,
                    help="idle stop timeout for bounded runs (default: 30 seconds)")
    ap.add_argument("--max-events", type=int, default=None,
                    help="stop after N consumed records (default: run forever)")
    ap.add_argument("--schema-dir", default=str(ROOT.parent / "schemas"),
                    help="directory containing the phase4 .avsc output schemas")
    args = ap.parse_args()
    if args.idle_timeout_seconds <= 0:
        ap.error("idle timeout must be positive")
    try:
        run(schema_dir=args.schema_dir, group_id=args.group_id,
            offset_reset=args.offset_reset, max_events=args.max_events,
            idle_timeout_seconds=args.idle_timeout_seconds)
    except KeyboardInterrupt:
        raise SystemExit(130)


if __name__ == "__main__":
    main()
