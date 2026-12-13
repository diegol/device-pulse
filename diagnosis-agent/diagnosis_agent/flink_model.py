"""Real inference via Confluent Managed Model Inference (provider='confluent',
Bedrock-hosted Claude on our AWS pool) — no provider API key needed; calls go
through the Flink REST API with the existing FLINK_API_KEY/SECRET.

The model resource is created once (CREATE MODEL); each diagnose() submits a
bounded statement `SELECT * FROM (VALUES (prompt)) t(p), LATERAL
TABLE(ML_PREDICT('diagnosis_llm', p))` and polls its results.
"""

import base64
import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

MODEL_NAME = "diagnosis_llm"
MODEL_VERSION = "anthropic.claude-sonnet-4-6(confluent-managed)"

SYSTEM_PROMPT = (
    "You are an advisory device-diagnosis assistant. One alert transition "
    "triggered this run. Using ONLY the structured evidence the user message "
    "provides, return a single JSON object with keys: probable_cause (string), "
    "confidence (\"high\"|\"medium\"|\"low\"), evidence (array of short strings "
    "citing the evidence), recommended_action (advisory string, never machine "
    "truth). Do not invent runbook guidance; matched runbooks are already "
    "attached. Return only the JSON object."
)

_ROOT = Path(__file__).resolve().parents[2]


class FlinkRest:
    def __init__(self):
        state = json.loads(subprocess.check_output([
            "terraform", f"-chdir={_ROOT / 'terraform/phase0/core'}", "show", "-json"]))
        resources = {r["address"]: r["values"]
                     for r in state["values"]["root_module"]["resources"]}
        outputs = state["values"]["outputs"]
        org = resources["data.confluent_organization.main"]["id"]
        env = outputs["environment_id"]["value"]
        if env != os.environ["CONFLUENT_ENVIRONMENT_ID"]:
            raise ValueError("credentials and core state environments differ")
        endpoint = resources["data.confluent_flink_region.this"]["rest_endpoint"]
        self.url = endpoint + f"/sql/v1/organizations/{org}/environments/{env}"
        self.auth = "Basic " + base64.b64encode(
            (os.environ["FLINK_API_KEY"] + ":" + os.environ["FLINK_API_SECRET"]).encode()).decode()
        self.spec = {"compute_pool_id": outputs["flink_compute_pool_id"]["value"],
                     "principal": outputs["service_account_id"]["value"],
                     "properties": {
                         "sql.current-catalog": resources["confluent_environment.this[0]"]["display_name"],
                         "sql.current-database": resources["confluent_kafka_cluster.this"]["display_name"],
                     }}

    def request(self, path, body=None, method=None):
        req = urllib.request.Request(self.url + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Authorization": self.auth,
                                              "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.load(resp)

    def run_statement(self, name, sql, timeout=180, reuse=True):
        if reuse:
            try:
                existing = self.request("/statements/" + name)
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    raise
            else:
                if existing["spec"]["statement"] == sql:
                    if existing.get("status", {}).get("phase") == "COMPLETED":
                        rows = []
                        results = self.request("/statements/" + name + "/results")
                        for r in (results.get("results") or {}).get("data") or []:
                            rows.append(r.get("row", []))
                        return rows
                else:
                    raise ValueError(f"statement {name} exists with different SQL")
        self.request("/statements", {"name": name, "spec": self.spec | {"statement": sql}})
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            st = self.request("/statements/" + name)
            phase = st.get("status", {}).get("phase")
            if phase == "COMPLETED":
                rows = []
                results = self.request("/statements/" + name + "/results")
                for r in (results.get("results") or {}).get("data") or []:
                    rows.append(r.get("row", []))
                return rows
            if phase in ("FAILED", "STOPPED", "DELETED"):
                raise RuntimeError(f"statement {name} {phase}: "
                                   + json.dumps(st.get("status", {}).get("detail", st.get("status"))))
            time.sleep(3)
        raise TimeoutError(f"statement {name} did not complete")


def _esc(s):
    return s.replace("'", "''")


class FlinkManagedModel:
    """One ML_PREDICT call per diagnose via a bounded Flink statement."""

    version = MODEL_VERSION

    def __init__(self):
        self.flink = FlinkRest()
        self._counter = 0

    def ensure_model(self):
        ddl = (
            f"CREATE MODEL IF NOT EXISTS `{MODEL_NAME}` "
            "INPUT (prompt STRING) OUTPUT (response STRING) "
            f"WITH ('provider' = 'confluent', 'task' = 'text_generation', "
            f"'confluent.model' = 'anthropic.claude-sonnet-4-6', "
            f"'confluent.system_prompt' = '{_esc(SYSTEM_PROMPT)}', "
            f"'confluent.params.max_tokens' = '1024')"
        )
        self.flink.run_statement("diag-model-create", ddl)

    def diagnose(self, evidence_bundle):
        self.ensure_model()
        self._counter += 1
        prompt = "EVIDENCE:\n" + json.dumps(evidence_bundle, indent=1)
        sql = (
            "SELECT * FROM (VALUES ('" + _esc(prompt) + "')) AS t(prompt), "
            f"LATERAL TABLE(ML_PREDICT('{MODEL_NAME}', prompt))"
        )
        name = "diag-infer-" + re.sub(r"[^a-z0-9]", "", evidence_bundle["trigger"]["event_id"].lower())[:20] + f"-{self._counter}"
        rows = self.flink.run_statement(name, sql)
        text = rows[0][-1] if rows else ""
        try:
            parsed = json.loads(text[text.index("{"):text.rindex("}") + 1])
            _validate(parsed)
            return parsed, text
        except Exception as e:
            return {
                "probable_cause": f"MODEL_PARSE_ERROR: {e}",
                "confidence": "low",
                "evidence": [],
                "recommended_action": "Model output failed validation; see raw_output.",
            }, text


def _validate(r):
    if not isinstance(r.get("probable_cause"), str) or not r["probable_cause"]:
        raise ValueError("probable_cause missing")
    if r.get("confidence") not in ("high", "medium", "low"):
        raise ValueError("confidence must be high|medium|low")
    if not isinstance(r.get("evidence"), list):
        raise ValueError("evidence must be an array")
    if not isinstance(r.get("recommended_action"), str) or not r["recommended_action"]:
        raise ValueError("recommended_action missing")
