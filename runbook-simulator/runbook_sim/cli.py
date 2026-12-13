"""runbook-sim: seed | run bounded mutation scenarios against runbook_source.runbooks.

The simulator writes SQL only — it never produces Kafka records. Committed
operations and an expected-state manifest are emitted per run for end-to-end
comparison against the normalized runbooks topic.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

from . import db
from .model import (committed_manifest, expected_state_manifest, load_scenario,
                    load_seed)


def _fail(errors: list[str]) -> "SystemExit":
    for e in errors:
        print(f"error: {e}", file=sys.stderr)
    return SystemExit(2)


def cmd_seed(args) -> int:
    doc = json.loads(Path(args.seed).read_text())
    rows, errors = load_seed(doc)
    if errors:
        raise _fail(errors)
    conn = db._connect(args.dsn)
    try:
        for row in rows:
            db.insert_row(conn, row)
        print(f"seed committed: {len(rows)} rows")
        if args.manifest_out:
            manifest = {"seed": doc.get("seed_version"), "committed_rows": [r["runbook_id"] for r in rows]}
            out = Path(args.manifest_out) / "seed-committed.json"
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(manifest, indent=2) + "\n")
            print(f"manifest: {out}")
    finally:
        conn.close()
    return 0


def cmd_run(args) -> int:
    doc = yaml.safe_load(Path(args.scenario).read_text())
    ops, errors = load_scenario(doc)
    if errors:
        raise _fail(errors)
    if args.dry_run:
        for op in ops:
            print(f"would {op['type']} runbook_id={op['runbook_id']} (id={op['id']})")
        return 0
    conn = db._connect(args.dsn)
    committed: list[dict] = []
    try:
        for op in ops:
            if op["type"] == "insert":
                db.insert_row(conn, op["row"])
                affected = 1
            elif op["type"] == "update":
                affected = db.update_row(conn, op["runbook_id"], op["set"])
            else:
                affected = db.delete_row(conn, op["runbook_id"])
            committed.append({"id": op["id"], "type": op["type"],
                              "runbook_id": op["runbook_id"], "affected_rows": affected})
            print(f"committed {op['id']}: {op['type']} {op['runbook_id']} ({affected} row)")
        rows = db.fetch_all(conn)
    finally:
        conn.close()

    out_dir = Path(args.manifest_out)
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, manifest in (
        ("committed-operations.json", committed_manifest(doc, committed)),
        ("expected-state.json", expected_state_manifest(doc, rows)),
    ):
        (out_dir / name).write_text(json.dumps(manifest, indent=2) + "\n")
        print(f"manifest: {out_dir / name}")
    return 0


def main():
    ap = argparse.ArgumentParser(prog="runbook-sim",
                                 description="Bounded PostgreSQL mutations for runbook CDC")
    ap.add_argument("--dsn", default=None,
                    help="PostgreSQL DSN (default: $RUNBOOK_DB_DSN)")
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("seed", help="apply a validated seed manifest")
    p.add_argument("--seed", required=True, help="seed JSON file")
    p.add_argument("--manifest-out", default=None, help="directory for the committed seed manifest")
    p.set_defaults(func=cmd_seed)

    p = sub.add_parser("run", help="execute a mutation scenario")
    p.add_argument("--scenario", required=True, help="scenario YAML")
    p.add_argument("--manifest-out", default="manifests", help="manifest output directory")
    p.add_argument("--dry-run", action="store_true", help="print ops without touching the database")
    p.set_defaults(func=cmd_run)

    args = ap.parse_args()
    import os
    args.dsn = args.dsn or os.environ.get("RUNBOOK_DB_DSN")
    if not args.dsn and not getattr(args, "dry_run", False):
        ap.error("--dsn or RUNBOOK_DB_DSN is required")
    raise SystemExit(args.func(args))


if __name__ == "__main__":
    main()
