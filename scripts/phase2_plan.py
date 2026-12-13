import argparse
import hashlib
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WRITERS = ("metric_avg", "state", "events", "rejections")
NEW_TOPICS = ("metrics.aggregated.scalar", "alerts.evaluation-rejections")


def context():
    required = ("CONFLUENT_ENVIRONMENT_ID", "FLINK_COMPUTE_POOL_ID", "FLINK_API_KEY", "FLINK_API_SECRET",
                "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET")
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


def environment(values, cloud=False):
    prefixes = ("KAFKA_", "SCHEMA_REGISTRY_", "FLINK_", "CONFLUENT_", "TF_VAR_")
    result = {k: v for k, v in os.environ.items() if not k.startswith(prefixes)}
    result.update({"TF_VAR_" + k: json.dumps(v) if isinstance(v, (dict, bool)) else str(v)
                   for k, v in values.items()})
    if cloud:
        credentials = {"CONFLUENT_CLOUD_API_" + suffix:
                       os.environ.get("CONFLUENT_CLOUD_API_" + suffix)
                       or os.environ.get("TF_VAR_confluent_cloud_api_" + suffix.lower())
                       for suffix in ("KEY", "SECRET")}
        if any(credentials.values()) and not all(credentials.values()):
            raise ValueError("cloud-level authentication is only partially configured")
        result.update({key: value for key, value in credentials.items() if value})
    return result


def check_changes(plan, topics=False):
    changed = [r for r in plan.get("resource_changes", []) if r["change"]["actions"] != ["no-op"]]
    allowed = {f'confluent_kafka_topic.this["{t}"]' for t in NEW_TOPICS}
    for item in changed:
        actions = item["change"]["actions"]
        if "delete" in actions:
            raise ValueError("destructive/replacement action blocked: " + item["address"])
        if topics and (item["address"] not in allowed or actions not in (["create"], ["read"])):
            raise ValueError("unexpected existing-resource change blocked: " + item["address"])
    return [{"address": r["address"], "actions": r["change"]["actions"]} for r in changed]


def main():
    parser = argparse.ArgumentParser(description="Plan Phase 2 only; never apply or publish Kafka records.")
    parser.add_argument("--topics", action="store_true")
    parser.add_argument("--enable-metadata", action="store_true")
    parser.add_argument("--prepare-source", action="store_true", help="target only format/watermark prerequisites before EXPLAIN")
    parser.add_argument("--prepare-input-view", action="store_true", help="create input view separately, then verify catalog visibility")
    parser.add_argument("--input-view-ready", action="store_true")
    parser.add_argument("--inline-queries-reviewed", action="store_true")
    parser.add_argument("--rejection-schema-only", action="store_true", help="plan only the reviewed rejection value field-order evolution")
    parser.add_argument("--enable-writers", action="store_true")
    parser.add_argument("--mappings-reviewed", action="store_true")
    parser.add_argument("--input-policy-reviewed", action="store_true")
    parser.add_argument("--replay-policy-reviewed", action="store_true")
    parser.add_argument("--run-writers", nargs="*", choices=WRITERS, default=[])
    args = parser.parse_args()
    if args.run_writers and not args.enable_writers:
        parser.error("--run-writers requires --enable-writers; preserve all retained writer resources")
    preparation = (args.prepare_source, args.prepare_input_view, args.rejection_schema_only)
    if any(preparation) and (args.topics or not args.enable_metadata or args.enable_writers):
        parser.error("targeted metadata/schema plans require --enable-metadata and cannot include topics or writers")
    if sum(preparation) > 1:
        parser.error("select only one targeted preparation stage")
    resources, out = context()
    values = dict(environment_id=out["environment_id"], schema_registry_cluster_id=out["schema_registry_cluster_id"],
                  schema_registry_rest_endpoint=os.environ["SCHEMA_REGISTRY_URL"],
                  schema_registry_api_key=os.environ["SCHEMA_REGISTRY_API_KEY"],
                  schema_registry_api_secret=os.environ["SCHEMA_REGISTRY_API_SECRET"])
    targets = []
    if args.topics:
        missing = [k for k in ("KAFKA_API_KEY", "KAFKA_API_SECRET") if not os.environ.get(k)]
        if missing:
            parser.error("missing variable names: " + ", ".join(missing))
        values.update(kafka_cluster_id=out["kafka_cluster_id"], kafka_rest_endpoint=out["kafka_rest_endpoint"],
                      kafka_api_key=os.environ["KAFKA_API_KEY"], kafka_api_secret=os.environ["KAFKA_API_SECRET"])
        directory = ROOT / "terraform/phase0/pipeline"
        targets = [f'-target=confluent_kafka_topic.this["{t}"]' for t in NEW_TOPICS]
        filename = "phase2-topics.tfplan"
    else:
        values.update(organization_id=resources["data.confluent_organization.main"]["id"],
                      catalog_name=resources["confluent_environment.this[0]"]["display_name"],
                      database_name=resources["confluent_kafka_cluster.this"]["display_name"],
                      flink_compute_pool_id=out["flink_compute_pool_id"], service_account_id=out["service_account_id"],
                      flink_rest_endpoint=resources["data.confluent_flink_region.this"]["rest_endpoint"],
                      flink_api_key=os.environ["FLINK_API_KEY"], flink_api_secret=os.environ["FLINK_API_SECRET"],
                      enable_metadata=args.enable_metadata, enable_writers=args.enable_writers,
                      enable_recent=True,  # recent_format is deployed; retain it in every plan
                      mappings_reviewed=args.mappings_reviewed, input_policy_reviewed=args.input_policy_reviewed,
                      replay_policy_reviewed=args.replay_policy_reviewed,
                      input_view_ready=args.input_view_ready, inline_queries_reviewed=args.inline_queries_reviewed,
                      writers_stopped={k: k not in args.run_writers for k in WRITERS})
        directory = ROOT / "terraform/phase2/pipeline"
        filename = "phase2.tfplan"
        if args.prepare_source:
            targets = ["-target=confluent_flink_statement.watermark[0]"]
            filename = "phase2-source.tfplan"
        if args.prepare_input_view:
            targets = ["-target=confluent_flink_statement.input_view[0]"]
            filename = "phase2-input-view.tfplan"
        if args.rejection_schema_only:
            targets = ['-target=confluent_schema.phase2["alerts.evaluation-rejections-value"]']
            filename = "phase2-rejection-schema.tfplan"
    os.umask(0o077)
    result = subprocess.run(["terraform", f"-chdir={directory}", "plan", "-input=false", "-no-color",
                             "-out=" + filename, *targets], env=environment(values, cloud=args.topics), capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError("Terraform plan failed; no apply occurred.\n" + result.stderr)
    plan = json.loads(subprocess.check_output(["terraform", f"-chdir={directory}", "show", "-json", filename]))
    changes = check_changes(plan, topics=args.topics)
    digest = hashlib.sha256((directory / filename).read_bytes()).hexdigest()
    print(json.dumps({"plan": str(directory / filename), "sha256": digest,
                      "environment": out["environment_id"], "compute_pool": out["flink_compute_pool_id"],
                      "changes": changes, "applied": False}, indent=2))


if __name__ == "__main__":
    main()
