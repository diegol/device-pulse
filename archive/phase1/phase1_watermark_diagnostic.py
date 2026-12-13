import argparse
import json
import re
import time
import sys
import urllib.error
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

from flink_inspect import Flink
from phase1_late_proof import Probe


def stop_payload(statement):
    spec = {k: v for k, v in statement["spec"].items()
            if k in ("compute_pool_id", "principal", "properties", "statement")}
    return {"metadata": {"resource_version": statement["metadata"]["resource_version"]},
            "spec": spec | {"stopped": True}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--registry", required=True)
    parser.add_argument("--validator-group", required=True)
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute authorizes the approved bounded query and remaining 32 raw records")
    document = json.loads(Path(args.registry).read_text())
    namespace = document["run_id"].replace("p1late-", "p1wm-", 1)
    if not re.fullmatch("[a-z0-9-]+", namespace):
        parser.error("invalid diagnostic namespace")
    client = Flink()
    name = "phase1-inspect-watermarks-v1"
    path = "/statements/" + name
    try:
        client.request(path)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
    else:
        raise RuntimeError("diagnostic already exists; refusing to repeat its record budget")
    probe = Probe(document | {"run_id": namespace}, args.validator_group, 32)
    rows = {}
    results_path = path + "/results"
    sql = ("SELECT event_id, ts_device, CURRENT_WATERMARK(ts_device) AS observed_watermark "
           "FROM `telemetry.validated` WHERE labels['probe'] = '" + namespace + "' LIMIT 32;")
    spec = client.spec | {"statement": sql, "properties": client.spec["properties"] |
                          {"sql.local-time-zone": "UTC", "sql.tables.scan.idle-timeout": "60 s"}}
    created = False
    error = None
    def collect():
        nonlocal results_path
        page = client.request(results_path)
        for entry in page.get("results", {}).get("data", []):
            row = entry["row"]
            rows[row[0]] = row
        following = page.get("metadata", {}).get("next")
        if following:
            if not following.startswith(client.url + "/"):
                raise RuntimeError("refusing a result cursor outside the authenticated endpoint")
            results_path = following[len(client.url):]
    try:
        client.request("/statements", {"name": name, "spec": spec})
        created = True
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            statement = client.request(path)
            phase = statement["status"]["phase"]
            if phase == "RUNNING":
                break
            if phase in ("FAILED", "STOPPED"):
                raise RuntimeError(str(statement["status"]))
            time.sleep(2)
        else:
            raise TimeoutError("bounded watermark query did not start")
        collect()
        time.sleep(3)
        for round_index in range(2):
            for partition in range(12):
                probe.send(partition, time.time_ns() // 1_000_000, 50, f"watermark-round-{round_index}")
            time.sleep(2)
            collect()
        deadline = time.monotonic() + 65
        while time.monotonic() < deadline:
            collect()
            time.sleep(2)
        for partition in range(8):
            probe.send(partition, time.time_ns() // 1_000_000, 50, "watermark-after-idleness")
        deadline = time.monotonic() + 60
        while len(rows) < 32 and time.monotonic() < deadline:
            collect()
            time.sleep(2)
        if len(rows) != 32:
            raise TimeoutError("bounded query returned " + str(len(rows)) + " of 32 expected rows")
    except Exception as exc:
        error = exc
    finally:
        phase = "NOT_CREATED"
        try:
            probe.close()
            if created:
                statement = client.request(path)
                if statement["status"]["phase"] not in ("COMPLETED", "STOPPED", "FAILED"):
                    client.request(path, stop_payload(statement), method="PUT")
                    deadline = time.monotonic() + 90
                    while time.monotonic() < deadline:
                        statement = client.request(path)
                        if statement["status"]["phase"] in ("COMPLETED", "STOPPED", "FAILED"):
                            break
                        time.sleep(2)
                phase = statement["status"]["phase"]
                if phase not in ("COMPLETED", "STOPPED", "FAILED"):
                    raise TimeoutError("diagnostic query has not stopped")
        except Exception as cleanup_error:
            error = RuntimeError(f"{error}; cleanup failed: {cleanup_error}")
            phase = "CLEANUP_FAILED"
        report = {"status": "failed" if error else "completed", "run": namespace,
                  "raw_records": len(probe.sent), "prior_experiment_records": 48,
                  "combined_record_cap": 80, "query": name, "query_phase": phase,
                  "row_count": len(rows), "rows_with_watermark": sum(r[2] is not None for r in rows.values()),
                  "rows": list(rows.values()), "error": str(error) if error else None,
                  "interpretation": "watermark observation only; not late-routing acceptance"}
        Path(args.evidence).write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report))
    if error:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
