"""Model clients. Real Anthropic call when ANTHROPIC_API_KEY is set, else a
deterministic stub clearly marked model_version="stub-local" so stub records
are never mistaken for model output."""

import json
import os
import urllib.request

STUB_VERSION = "stub-local"
ANTHROPIC_MODEL = "claude-sonnet-4-20250514"

PROMPT_TEMPLATE = (
    "You are an advisory device-diagnosis assistant. One alert transition "
    "triggered this run. Using ONLY the structured evidence below, return a "
    "JSON object with keys: probable_cause (string), confidence "
    "(\"high\"|\"medium\"|\"low\"), evidence (array of short strings citing the "
    "evidence), recommended_action (advisory string, never machine truth). "
    "Do not invent runbook guidance; matched runbooks are already attached.\n\n"
    "EVIDENCE:\n{evidence}"
)


def select_model():
    """Preference per ADR-0001 (Confluent-hosted inference): Managed Model
    Inference via Flink REST when FLINK_API_KEY is present — no provider key
    needed. Anthropic API key next, stub last."""
    if os.environ.get("FLINK_API_KEY"):
        from .flink_model import FlinkManagedModel
        return FlinkManagedModel()
    key = os.environ.get("ANTHROPIC_API_KEY")
    if key:
        return AnthropicModel(key)
    return StubModel()


class StubModel:
    """Deterministic placeholder — marks output model_version=stub-local so it
    is never mistaken for model inference."""

    version = STUB_VERSION

    def diagnose(self, evidence_bundle):
        trig = evidence_bundle["trigger"]
        matched = evidence_bundle["matched_runbooks"]
        rb_hint = f"; {len(matched)} runbook(s) matched" if matched else "; no runbooks matched"
        result = {
            "probable_cause": (
                f"Stub diagnosis: {trig['rule_id']} transitioned "
                f"{trig['from_state']} -> {trig['to_state']} on device "
                f"{trig['device_id']} (metric {trig['metric_name']}"
                f"{rb_hint}). Real inference requires ANTHROPIC_API_KEY."
            ),
            "confidence": "low",
            "evidence": [
                f"trigger {trig['event_id']}",
                f"transition {trig['from_state']} -> {trig['to_state']}",
                f"matched_runbooks: {[r['runbook_id'] for r in matched]}",
            ],
            "recommended_action": (
                "Install a real model credential (ANTHROPIC_API_KEY) for advisory "
                "reasoning; review matched runbook actions if any."
            ),
        }
        return result, None


class AnthropicModel:
    version = ANTHROPIC_MODEL

    def __init__(self, api_key):
        self._key = api_key

    def diagnose(self, evidence_bundle):
        prompt = PROMPT_TEMPLATE.format(evidence=json.dumps(evidence_bundle, indent=1))
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=json.dumps({
                "model": self.version,
                "max_tokens": 1024,
                "messages": [{"role": "user", "content": prompt}],
            }).encode(),
            headers={
                "x-api-key": self._key,
                "anthropic-version": "2023-06-01",
                "content-type": "application/json",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            body = json.loads(resp.read())
        text = "".join(b.get("text", "") for b in body.get("content", []))
        try:
            parsed = json.loads(text[text.index("{"):text.rindex("}") + 1])
            _validate_result(parsed)
            return parsed, text
        except Exception as e:
            return {
                "probable_cause": f"MODEL_PARSE_ERROR: {e}",
                "confidence": "low",
                "evidence": [],
                "recommended_action": "Model output failed validation; see raw_output.",
            }, text


def _validate_result(r):
    if not isinstance(r.get("probable_cause"), str) or not r["probable_cause"]:
        raise ValueError("probable_cause missing")
    if r.get("confidence") not in ("high", "medium", "low"):
        raise ValueError("confidence must be high|medium|low")
    if not isinstance(r.get("evidence"), list) or not all(isinstance(e, str) for e in r["evidence"]):
        raise ValueError("evidence must be a string array")
    if not isinstance(r.get("recommended_action"), str) or not r["recommended_action"]:
        raise ValueError("recommended_action missing")
