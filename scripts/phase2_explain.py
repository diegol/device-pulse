import argparse
import json
from pathlib import Path

from flink_inspect import Flink
from phase2_discovery import run

ROOT = Path(__file__).resolve().parents[1]


def queries(revision="v1", sinks_only=False):
    directory = ROOT / "sql"
    input_query = (directory / "input-windows.sql").read_text().split(" AS\n", 1)[1].strip().removesuffix(";")
    evaluation = (directory / "alert-evaluations.sql").read_text().split(" AS\n", 1)[1].strip().removesuffix(";")
    evaluation = evaluation.replace("FROM `phase2_input_windows`", "FROM (" + input_query + ") AS finalized_input")
    result = {} if sinks_only else {"phase2-explain-input-" + revision: "EXPLAIN " + input_query}
    for name in ("state", "events", "rejections"):
        sql = (directory / f"alerts-{name}.sql").read_text()
        sql = sql.replace("FROM `phase2_alert_evaluations`", "FROM (" + evaluation + ") AS final_evaluation")
        sql = sql.replace("FROM `phase2_input_windows`", "FROM (" + input_query + ") AS input_window")
        result["phase2-explain-" + name + "-" + revision] = "EXPLAIN " + sql
    return result


def main():
    parser = argparse.ArgumentParser(description="EXPLAIN the four approved Phase 2 paths without sink writes.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--revision", choices=("v1", "v2", "v3"), default="v1")
    parser.add_argument("--sinks-only", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires approval for the four named bounded EXPLAIN statements")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")
    client = Flink()
    report = {"statements": [], "kafka_publications": 0}
    try:
        for name, sql in queries(args.revision, args.sinks_only).items():
            result = run(client, name, sql)
            report["statements"].append(result)
            print(name + ": " + result["status"]["phase"], flush=True)
            if result["status"]["phase"] != "COMPLETED":
                raise RuntimeError(json.dumps(result["status"]))
    finally:
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
