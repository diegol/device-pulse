"""Bounded read-only diagnostics for the retained p2raw-491102170ef6 run data.

Creates uniquely named COMPLETED-style statements; no Kafka writes, no deletes.
"""
import argparse
import json
from pathlib import Path

from flink_inspect import Flink
from phase2_discovery import run

ROOT = Path(__file__).resolve().parents[1]
RUN = "p2raw-491102170ef6"

QUERIES = {
    "p2r-scalar-case-v1": (
        "SELECT * FROM `metrics.aggregated.scalar` "
        "WHERE key_device_id = '" + RUN + "-case' LIMIT 50"),
    "p2r-scalar-prog-v1": (
        "SELECT * FROM `metrics.aggregated.scalar` "
        "WHERE key_device_id LIKE '" + RUN + "-progress-%' LIMIT 60"),
    "p2r-state-case-v1": (
        "SELECT * FROM `alerts.state` "
        "WHERE key_device_id = '" + RUN + "-case' LIMIT 50"),
    "p2r-events-case-v1": (
        "SELECT * FROM `alerts.events` "
        "WHERE key_device_id = '" + RUN + "-case' LIMIT 50"),
    "p2r-reject-case-v1": (
        "SELECT * FROM `alerts.evaluation-rejections` "
        "WHERE key_device_id = '" + RUN + "-case' LIMIT 50"),
}


def main():
    parser = argparse.ArgumentParser(description="Bounded read-only retained-data probe for run " + RUN)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval for five bounded read-only SELECT statements")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")
    client = Flink()
    report = {"run_id": RUN, "kafka_publications": 0, "statements": []}
    try:
        for name, query in QUERIES.items():
            result = run(client, name, query)
            report["statements"].append(result)
            phase = result["status"]["phase"]
            rows = (result.get("results", {}).get("results", {}) or {}).get("data") or []
            print(name + ": " + phase + " rows=" + str(len(rows)), flush=True)
    finally:
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
