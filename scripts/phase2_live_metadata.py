import argparse
import json
import time
from pathlib import Path

from flink_inspect import Flink
from phase2_discovery import run

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description="Approved bounded catalog-readiness and real-view EXPLAIN checks only.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval for up to six readiness probes and three EXPLAIN statements")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")
    client = Flink()
    report = {"statements": [], "kafka_publications": 0, "catalog_ready": False, "all_paths_explained": False}
    try:
        for attempt in range(1, 7):
            result = run(client, f"phase2-inspect-evaluation-view-v{attempt}", "SHOW CREATE VIEW `phase2_alert_evaluations`;")
            report["statements"].append(result)
            print(result["name"] + ": " + result["status"]["phase"], flush=True)
            if result["status"]["phase"] == "COMPLETED":
                if not result.get("results", {}).get("results", {}).get("data"):
                    raise RuntimeError("catalog probe completed without a view definition")
                report["catalog_ready"] = True
                break
            if "does not exist" not in result["status"].get("detail", "") or attempt == 6:
                raise RuntimeError(json.dumps(result["status"]))
            time.sleep(15)
        for name in ("state", "events", "rejections"):
            sql = (ROOT / "sql" / f"alerts-{name}.sql").read_text()
            result = run(client, "phase2-explain-live-" + name + "-v1", "EXPLAIN " + sql)
            report["statements"].append(result)
            print(result["name"] + ": " + result["status"]["phase"], flush=True)
            if result["status"]["phase"] != "COMPLETED":
                raise RuntimeError(json.dumps(result["status"]))
        report["all_paths_explained"] = True
    finally:
        with args.evidence.open("x") as output:
            json.dump(report, output, indent=2)
            output.write("\n")


if __name__ == "__main__":
    main()
