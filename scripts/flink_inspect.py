import argparse
import base64
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Flink:
    def __init__(self):
        state = json.loads(subprocess.check_output([
            "terraform", f"-chdir={ROOT / 'terraform/phase0/core'}", "show", "-json",
        ]))
        resources = {r["address"]: r["values"] for r in state["values"]["root_module"]["resources"]}
        outputs = state["values"]["outputs"]
        org = resources["data.confluent_organization.main"]["id"]
        env = outputs["environment_id"]["value"]
        if env != os.environ["CONFLUENT_ENVIRONMENT_ID"]:
            raise ValueError("credentials and core state environments differ")
        endpoint = resources["data.confluent_flink_region.this"]["rest_endpoint"]
        self.url = endpoint + f"/sql/v1/organizations/{org}/environments/{env}"
        self.auth = base64.b64encode((os.environ["FLINK_API_KEY"] + ":" + os.environ["FLINK_API_SECRET"]).encode()).decode()
        self.spec = {"compute_pool_id": outputs["flink_compute_pool_id"]["value"],
                     "principal": outputs["service_account_id"]["value"],
                     "properties": {
                         "sql.current-catalog": resources["confluent_environment.this[0]"]["display_name"],
                         "sql.current-database": resources["confluent_kafka_cluster.this"]["display_name"],
                     }}

    def request(self, path, body=None, method=None):
        request = urllib.request.Request(self.url + path, method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={"Authorization": "Basic " + self.auth,
                                                  "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    def inspect(self, name, sql):
        try:
            statement = self.request("/statements/" + name)
            if statement["spec"]["statement"] != sql:
                raise ValueError("existing diagnostic statement differs; refusing to replace it")
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            statement = self.request("/statements", {"name": name, "spec": self.spec | {"statement": sql}})
        deadline = time.monotonic() + 120
        previous = None
        while time.monotonic() < deadline:
            phase = statement.get("status", {}).get("phase")
            if phase != previous:
                print(name + ": " + str(phase), flush=True)
                previous = phase
            if phase == "COMPLETED":
                print(json.dumps(self.request("/statements/" + name + "/results"), indent=2))
                return
            if phase in ("FAILED", "STOPPED", "DELETED"):
                raise RuntimeError(json.dumps(statement.get("status", {})))
            time.sleep(3)
            statement = self.request("/statements/" + name)
        raise TimeoutError("diagnostic statement did not complete")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if not args.execute:
        parser.error("--execute authorizes creation of the two SHOW CREATE TABLE diagnostic statements")
    client = Flink()
    client.inspect("phase1-inspect-source-v1", "SHOW CREATE TABLE `telemetry.validated`;")
    client.inspect("phase1-inspect-sink-v1", "SHOW CREATE TABLE `metrics.aggregated`;")


if __name__ == "__main__":
    main()
