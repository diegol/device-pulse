"""Offline tests for the Lightning Tables read path (ADR-0008)."""
from __future__ import annotations

import base64
import json
import time
from unittest import mock

from telemetry_dashboard import lt_client
from telemetry_dashboard.lt_client import LtClient


def _jwt(exp: int) -> str:
    payload = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode())
    return f"h.{payload.decode().rstrip('=')}.s"


def test_available_requires_both(monkeypatch):
    monkeypatch.delenv("CONFLUENT_CLOUD_API_KEY", raising=False)
    monkeypatch.delenv("TF_VAR_confluent_cloud_api_key", raising=False)
    monkeypatch.delenv("CONFLUENT_CLOUD_API_SECRET", raising=False)
    monkeypatch.delenv("TF_VAR_confluent_cloud_api_secret", raising=False)
    assert not lt_client.available()
    monkeypatch.setenv("TF_VAR_confluent_cloud_api_key", "k")
    assert not lt_client.available()
    monkeypatch.setenv("TF_VAR_confluent_cloud_api_secret", "s")
    assert lt_client.available()


def test_query_maps_columns_to_dicts(monkeypatch):
    calls = []

    def fake_post(url, body, auth=None, bearer=None):
        calls.append((url, body, bool(auth), bool(bearer)))
        if url == lt_client._TOKEN_URL:
            return {"token": _jwt(int(time.time()) + 3600)}
        assert bearer
        return {"result": {
            "schema": {"columns": [{"name": "a"}, {"name": "b"}]},
            "data": [[1, "x"], [2, "y"]]}}

    monkeypatch.setattr(lt_client, "_post", fake_post)
    c = LtClient(environment="env-x", cluster="lkc-y")
    rows = c.query("SELECT a, b FROM `t`")
    assert rows == [{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]
    # token fetched once, query carried catalog/database
    assert calls[0][0] == lt_client._TOKEN_URL
    assert calls[1][1]["catalog_name"] == "env-x"
    assert calls[1][1]["database_name"] == "lkc-y"
    assert calls[1][1]["query"].startswith("SELECT")


def test_token_cached_until_near_expiry(monkeypatch):
    token_calls = []

    def fake_post(url, body, auth=None, bearer=None):
        if url == lt_client._TOKEN_URL:
            token_calls.append(1)
            return {"token": _jwt(int(time.time()) + 3600)}
        return {"result": {"schema": {"columns": []}, "data": []}}

    monkeypatch.setattr(lt_client, "_post", fake_post)
    c = LtClient()
    c.query("SELECT 1")
    c.query("SELECT 2")
    assert len(token_calls) == 1


def test_expired_token_refreshes(monkeypatch):
    token_calls = []

    def fake_post(url, body, auth=None, bearer=None):
        if url == lt_client._TOKEN_URL:
            token_calls.append(1)
            return {"token": _jwt(int(time.time()) - 10)}
        return {"result": {"schema": {"columns": []}, "data": []}}

    monkeypatch.setattr(lt_client, "_post", fake_post)
    c = LtClient()
    c.query("SELECT 1")
    c.query("SELECT 2")
    assert len(token_calls) == 2


def test_table_builds_where_and_limit():
    c = LtClient()
    seen = {}
    c.query = lambda sql: seen.setdefault("sql", sql) or []
    c.table("alerts.recent", where="device_id = 'd-1'", limit=5)
    assert seen["sql"] == ("SELECT * FROM `alerts.recent` "
                           "WHERE device_id = 'd-1' LIMIT 5")


def test_query_raises_on_api_errors(monkeypatch):
    def fake_post(url, body, auth=None, bearer=None):
        if url == lt_client._TOKEN_URL:
            return {"token": _jwt(int(time.time()) + 3600)}
        return {"errors": [{"detail": "GROUP BY not supported"}]}

    monkeypatch.setattr(lt_client, "_post", fake_post)
    try:
        LtClient().query("SELECT COUNT(*) FROM `t`")
        raise AssertionError("expected RuntimeError")
    except RuntimeError as e:
        assert "GROUP BY" in str(e)
