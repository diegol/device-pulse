import argparse
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TF_DIR = ROOT / "terraform/phase8/pipeline"


def context():
    required = ("CONFLUENT_ENVIRONMENT_ID", "FLINK_COMPUTE_POOL_ID", "FLINK_API_KEY", "FLINK_API_SECRET",
                "KAFKA_CLUSTER_ID", "RTCE_CONNECTION_API_KEY")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise ValueError("load credentials.env; missing variable names: " + ", ".join(missing))
    state = json.loads(subprocess.check_output(["terraform", f"-chdir={ROOT / 'terraform/phase0/core'}", "show", "-json"]))
    resources = {r["address"]: r["values"] for r in state["values"]["root_module"]["resources"]}
    outputs = {k: v["value"] for k, v in state["values"]["outputs"].items()}
    if (outputs["environment_id"] != os.environ["CONFLUENT_ENVIRONMENT_ID"]
            or outputs["flink_compute_pool_id"] != os.environ["FLINK_COMPUTE_POOL_ID"]):
        raise ValueError("credentials environment/compute pool differs from existing core state")
    return resources, outputs


def environment(values):
    prefixes = ("KAFKA_", "SCHEMA_REGISTRY_", "FLINK_", "CONFLUENT_", "TF_VAR_")
    result = {k: v for k, v in os.environ.items() if not k.startswith(prefixes)}
    result.update({"TF_VAR_" + k: json.dumps(v) if isinstance(v, (dict, bool)) else str(v)
                   for k, v in values.items()})
    return result


def check_changes(plan):
    changed = [r for r in plan.get("resource_changes", []) if r["change"]["actions"] != ["no-op"]]
    for item in changed:
        actions = item["change"]["actions"]
        if "delete" in actions:
            raise ValueError("destructive/replacement action blocked: " + item["address"])
    return [{"address": r["address"], "actions": r["change"]["actions"]} for r in changed]


def main():
    parser = argparse.ArgumentParser(description="Plan Phase 8 only; never apply.")
    parser.add_argument("--adopted", action="store_true",
                        help="required once the REST-created statements are imported into state")
    parser.add_argument("--stop", nargs="*", choices=("pipeline", "dedupe"), default=[],
                        help="mark statements stopped in the plan (default: keep running)")
    args = parser.parse_args()
    resources, out = context()
    values = dict(
        organization_id=resources["data.confluent_organization.main"]["id"],
        environment_id=out["environment_id"],
        catalog_name=resources["confluent_environment.this[0]"]["display_name"],
        database_name=resources["confluent_kafka_cluster.this"]["id"],  # live statements use the lkc id
        flink_compute_pool_id=out["flink_compute_pool_id"],
        service_account_id=out["service_account_id"],
        flink_rest_endpoint=resources["data.confluent_flink_region.this"]["rest_endpoint"],
        flink_api_key=os.environ["FLINK_API_KEY"],
        flink_api_secret=os.environ["FLINK_API_SECRET"],
        kafka_cluster_id=os.environ["KAFKA_CLUSTER_ID"],
        confluent_cloud_api_key=os.environ["TF_VAR_confluent_cloud_api_key"],
        confluent_cloud_api_secret=os.environ["TF_VAR_confluent_cloud_api_secret"],
        rtce_connection_api_key=os.environ["RTCE_CONNECTION_API_KEY"],
        adopted=args.adopted,
        statements_stopped={"pipeline": "pipeline" in args.stop, "dedupe": "dedupe" in args.stop},
    )
    env = environment(values)
    subprocess.run(["terraform", f"-chdir={TF_DIR}", "init", "-input=false"], env=env, check=True)
    subprocess.run(["terraform", f"-chdir={TF_DIR}", "plan", "-input=false", "-out=/tmp/phase8.tfplan"],
                   env=env, check=True)
    plan = json.loads(subprocess.check_output(
        ["terraform", f"-chdir={TF_DIR}", "show", "-json", "/tmp/phase8.tfplan"], env=env))
    changes = check_changes(plan)
    print(json.dumps({"changes": changes}, indent=2))
    print("Plan saved to /tmp/phase8.tfplan (contains secrets — keep private). Review then apply deliberately.")


if __name__ == "__main__":
    main()
