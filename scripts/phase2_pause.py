import argparse
import hashlib
import json
import time
import urllib.error
import urllib.request
from pathlib import Path

from flink_inspect import Flink

WRITERS = ("events", "state", "rejections", "scalar")


def pause(client, name, digest):
    path = "/statements/phase2-" + name + "-v1"
    for attempt in range(3):
        try:
            data = client.request(path)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return {"phase": "NOT_CREATED"}
            raise
        if hashlib.sha256(data["spec"]["statement"].encode()).hexdigest() != digest:
            raise ValueError("SQL differs from the approved compiled proof; refusing to alter " + name)
        phase = data.get("status", {}).get("phase")
        if phase in ("STOPPED", "FAILED", "COMPLETED"):
            return {"phase": phase, "stopped": data["spec"].get("stopped", False)}
        payload = {"name": "phase2-" + name + "-v1",
                   "metadata": {"resource_version": data["metadata"]["resource_version"]},
                   "spec": data["spec"] | {"stopped": True}}
        request = urllib.request.Request(client.url + path, data=json.dumps(payload).encode(), method="PUT",
                                         headers={"Authorization": "Basic " + client.auth, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                response.read()
            break
        except urllib.error.HTTPError as error:
            if error.code != 409 or attempt == 2:
                raise
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        data = client.request(path)
        phase = data.get("status", {}).get("phase")
        if phase in ("STOPPED", "FAILED", "COMPLETED"):
            return {"phase": phase, "stopped": data["spec"].get("stopped", False)}
        time.sleep(2)
    raise TimeoutError("pause was requested but quiescence is unconfirmed: " + name)


def main():
    parser = argparse.ArgumentParser(description="Pause only the four exact Phase 2 writer SQL hashes; never resume/delete.")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--compiled-proof", required=True, type=Path)
    parser.add_argument("--evidence", required=True, type=Path)
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute requires explicit approval to pause these four statements")
    if args.evidence.exists():
        parser.error("refusing to overwrite existing evidence")
    proof = json.loads(args.compiled_proof.read_text())
    digests = {row["writer"]: row["sha256"] for row in proof["writer_sql"]}
    if set(digests) != set(WRITERS):
        parser.error("compiled proof must identify exactly the four approved writers")
    client = Flink()
    if ("/environments/" + proof["environment_id"] not in client.url
            or client.spec["compute_pool_id"] != proof["compute_pool_id"]):
        parser.error("compiled proof differs from the active environment/pool")
    outcomes = {}
    for name in WRITERS:
        try:
            outcomes[name] = pause(client, name, digests[name])
        except Exception as error:
            outcomes[name] = {"error": type(error).__name__ + ": " + str(error)}
    report = {"writers": outcomes, "all_quiescent": all("error" not in value for value in outcomes.values()),
              "deleted": 0, "resumed": 0, "kafka_publications": 0}
    with args.evidence.open("x") as output:
        json.dump(report, output, indent=2)
        output.write("\n")
    print(json.dumps(report, indent=2))
    if not report["all_quiescent"]:
        raise RuntimeError("some Phase 2 writer pauses need operator attention; see evidence")


if __name__ == "__main__":
    main()
