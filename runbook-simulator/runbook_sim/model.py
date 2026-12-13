"""Seed/scenario validation and manifest construction — pure, DB-free logic."""
from __future__ import annotations

import json
from typing import Any

REQUIRED_TEXT = ("runbook_id", "rule_id", "title", "content")
ARRAY_FIELDS = ("recommended_actions", "document_links")
CONDITION_FIELDS = ("device_state_conditions", "alarm_state_conditions",
                    "alarm_history_conditions")

OP_TYPES = ("insert", "update", "delete")


def validate_row(row: dict, *, context: str) -> list[str]:
    """Structural validation matching database/schema.md invariants.

    DB checks enforce the outer {"all": [...]} shape; deeper predicate-syntax
    validation is owned by the runbooks contract and the materializer.
    """
    errors: list[str] = []
    for name in REQUIRED_TEXT:
        if not isinstance(row.get(name), str) or not row[name].strip():
            errors.append(f"{context}.{name}: must be a nonblank string")
    for name in ARRAY_FIELDS:
        arr = row.get(name)
        if not isinstance(arr, list):
            errors.append(f"{context}.{name}: must be an array")
            continue
        for i, item in enumerate(arr):
            if not isinstance(item, str):
                errors.append(f"{context}.{name}[{i}]: must be a non-null string")
    for name in CONDITION_FIELDS:
        cond = row.get(name)
        if isinstance(cond, str):
            try:
                cond = json.loads(cond)
            except ValueError:
                errors.append(f"{context}.{name}: invalid JSON")
                continue
        if not isinstance(cond, dict) or set(cond.keys()) != {"all"} \
                or not isinstance(cond["all"], list):
            errors.append(f"{context}.{name}: must be an object with exactly one 'all' array")
    return errors


def load_seed(doc: dict) -> tuple[list[dict], list[str]]:
    """Validate a seed manifest; returns (rows, errors)."""
    errors: list[str] = []
    if not isinstance(doc, dict):
        return [], ["seed file is not a JSON object"]
    rows = doc.get("source_row_manifest")
    if not isinstance(rows, list) or not rows:
        return [], ["seed has no source_row_manifest rows"]
    seen: set[str] = set()
    out = []
    for i, row in enumerate(rows):
        ctx = f"row[{i}]"
        if not isinstance(row, dict):
            errors.append(f"{ctx}: not an object")
            continue
        errors.extend(validate_row(row, context=ctx))
        rid = row.get("runbook_id")
        if rid in seen:
            errors.append(f"{ctx}: duplicate runbook_id {rid!r}")
        seen.add(rid)
        out.append(row)
    return out, errors


def load_scenario(doc: dict) -> tuple[list[dict], list[str]]:
    """Validate a mutation scenario. Each op commits in its own transaction.

    ops: [{id, type: insert|update|delete, runbook_id, row?|set?}]
    """
    errors: list[str] = []
    if not isinstance(doc, dict):
        return [], ["scenario is not a mapping"]
    if not doc.get("name"):
        errors.append("scenario.name: required")
    if not doc.get("seed"):
        errors.append("scenario.seed: required for repeatability")
    ops = doc.get("ops")
    if not isinstance(ops, list) or not ops:
        return [], ["scenario has no ops"]
    seen_ids: set[str] = set()
    for i, op in enumerate(ops):
        ctx = f"ops[{i}]"
        if not isinstance(op, dict):
            errors.append(f"{ctx}: not a mapping")
            continue
        oid = op.get("id")
        if not oid or oid in seen_ids:
            errors.append(f"{ctx}.id: required and unique")
        seen_ids.add(oid)
        if op.get("type") not in OP_TYPES:
            errors.append(f"{ctx}.type: must be one of {OP_TYPES}")
            continue
        if not isinstance(op.get("runbook_id"), str) or not op["runbook_id"].strip():
            errors.append(f"{ctx}.runbook_id: required nonblank")
            continue
        if op["type"] == "insert":
            errors.extend(validate_row(op.get("row") or {}, context=f"{ctx}.row"))
        elif op["type"] == "update":
            updates = op.get("set") or {}
            if not isinstance(updates, dict) or not updates:
                errors.append(f"{ctx}.set: required nonempty mapping")
            else:
                errors.extend(validate_row(dict(_update_defaults(), **updates),
                                           context=f"{ctx}.set"))
        elif op["type"] == "delete" and op.get("row"):
            errors.append(f"{ctx}: delete takes no row")
    return ops, errors


def _update_defaults() -> dict:
    """A row skeleton so partial `set` maps can be validated field-by-field."""
    return {"runbook_id": "x", "rule_id": "x", "title": "x", "content": "x",
            "recommended_actions": [], "document_links": [],
            "device_state_conditions": {"all": []},
            "alarm_state_conditions": {"all": []},
            "alarm_history_conditions": {"all": []}}


def committed_manifest(scenario: dict, committed: list[dict]) -> dict:
    """Manifest of mutations that committed, in commit order."""
    return {"scenario": scenario["name"], "seed": scenario["seed"],
            "committed_ops": committed,
            "committed_count": len(committed)}


def expected_state_manifest(scenario: dict, rows: list[dict]) -> dict:
    """Test-oracle manifest: full source table snapshot after the run."""
    normalized = []
    for r in rows:
        row = dict(r)
        for name in CONDITION_FIELDS:
            if isinstance(row.get(name), str):
                row[name] = json.loads(row[name])
        normalized.append(row)
    return {"scenario": scenario["name"],
            "expected_rows": sorted(normalized, key=lambda r: r["runbook_id"]),
            "expected_count": len(normalized)}
