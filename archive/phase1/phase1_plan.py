import argparse
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--enable-statements", action="store_true")
    parser.add_argument("--start-aggregation", action="store_true")
    parser.add_argument("--paused", action="store_true", help="keep a deployed aggregation statement stopped")
    parser.add_argument("--mappings-reviewed", action="store_true")
    parser.add_argument("--late-proof", action="store_true")
    parser.add_argument("--pause-late-proof", action="store_true")
    parser.add_argument("--base-writer-only", action="store_true", help="target only the retained base writer for an approved pause/resume")
    args = parser.parse_args()
    if args.base_writer_only and not all((args.enable_statements, args.start_aggregation, args.mappings_reviewed,
                                         args.late_proof, args.pause_late_proof)):
        parser.error("--base-writer-only requires reviewed, retained writers with the late proof paused")
    required = ("CONFLUENT_ENVIRONMENT_ID", "FLINK_COMPUTE_POOL_ID", "FLINK_API_KEY",
                "FLINK_API_SECRET", "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY",
                "SCHEMA_REGISTRY_API_SECRET")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        parser.error("load credentials.env into the environment; missing: " + ", ".join(missing))
    state = json.loads(subprocess.check_output([
        "terraform", f"-chdir={ROOT / 'terraform/phase0/core'}", "show", "-json",
    ]))
    resources = {item["address"]: item["values"] for item in state["values"]["root_module"]["resources"]}
    outputs = state["values"]["outputs"]
    if outputs["environment_id"]["value"] != os.environ["CONFLUENT_ENVIRONMENT_ID"]:
        parser.error("credentials environment differs from the existing core state")
    if outputs["flink_compute_pool_id"]["value"] != os.environ["FLINK_COMPUTE_POOL_ID"]:
        parser.error("credentials compute pool differs from the existing core state")
    values = {
        "organization_id": resources["data.confluent_organization.main"]["id"],
        "environment_id": os.environ["CONFLUENT_ENVIRONMENT_ID"],
        "catalog_name": resources["confluent_environment.this[0]"]["display_name"],
        "database_name": resources["confluent_kafka_cluster.this"]["display_name"],
        "flink_compute_pool_id": os.environ["FLINK_COMPUTE_POOL_ID"],
        "service_account_id": outputs["service_account_id"]["value"],
        "flink_rest_endpoint": resources["data.confluent_flink_region.this"]["rest_endpoint"],
        "flink_api_key": os.environ["FLINK_API_KEY"],
        "flink_api_secret": os.environ["FLINK_API_SECRET"],
        "schema_registry_cluster_id": outputs["schema_registry_cluster_id"]["value"],
        "schema_registry_rest_endpoint": os.environ["SCHEMA_REGISTRY_URL"],
        "schema_registry_api_key": os.environ["SCHEMA_REGISTRY_API_KEY"],
        "schema_registry_api_secret": os.environ["SCHEMA_REGISTRY_API_SECRET"],
        "enable_statements": str(args.enable_statements).lower(),
        "start_aggregation": str(args.start_aggregation).lower(),
        "aggregation_stopped": str(args.paused).lower(),
        "enable_late_proof": str(args.late_proof).lower(),
        "late_proof_stopped": str(args.pause_late_proof).lower(),
        "mappings_reviewed": str(args.mappings_reviewed).lower(),
    }
    prefixes = ("KAFKA_", "SCHEMA_REGISTRY_", "FLINK_", "CONFLUENT_", "TF_VAR_")
    environment = {key: value for key, value in os.environ.items() if not key.startswith(prefixes)}
    environment.update({"TF_VAR_" + key: value for key, value in values.items()})
    os.umask(0o077)
    target = ["-target=confluent_flink_statement.aggregate[0]"] if args.base_writer_only else []
    subprocess.run(["terraform", f"-chdir={ROOT / 'terraform/phase1/pipeline'}", "plan",
                    "-input=false", "-no-color", "-out=phase1.tfplan", *target], env=environment, check=True)


if __name__ == "__main__":
    main()
