import argparse
import json
import time
import urllib.error
from pathlib import Path

from flink_inspect import Flink

ROOT = Path(__file__).resolve().parents[1]
QUERIES = {"phase2-inspect-" + key + "-v1": "SHOW CREATE TABLE `" + table + "`;"
           for key, table in {"scalar": "metrics.aggregated.scalar", "state": "alerts.state",
                              "events": "alerts.events", "rejections": "alerts.evaluation-rejections"}.items()}


def run(client, name, query):
    try:
        statement = client.request("/statements/" + name)
        if statement["spec"]["statement"] != query:
            raise ValueError("existing diagnostic SQL differs; no replacement permitted: " + name)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        spec = client.spec | {"statement": query}
        spec["properties"] = spec["properties"] | {"sql.local-time-zone": "UTC"}
        statement = client.request("/statements", {"name": name, "spec": spec})
    started = time.monotonic()
    while True:
        phase = statement.get("status", {}).get("phase")
        if phase == "COMPLETED":
            return {"name": name, "status": statement["status"], "results": client.request("/statements/" + name + "/results")}
        if phase in ("FAILED", "STOPPED", "DELETED"):
            return {"name": name, "status": statement["status"]}
        if time.monotonic() - started > (60 if phase == "PENDING" else 120):
            raise TimeoutError("diagnostic requires inspection; no automatic replacement: " + name)
        time.sleep(2)
        statement = client.request("/statements/" + name)


def main():
    parser = argparse.ArgumentParser(description="Only the five approved bounded Phase 2 discovery diagnostics.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval of the five diagnostic statements")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")
    client = Flink()
    queries = QUERIES | {"phase2-explain-scalar-v1": "EXPLAIN " + (ROOT / "sql/aggregate-device-app-1m.sql").read_text()}
    report = {"statements": [], "kafka_publications": 0}
    try:
        for name, query in queries.items():
            result = run(client, name, query)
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
