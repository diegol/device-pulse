"""Lightning Tables SQL read path (ADR-0008).

Two-step auth: exchange the cloud-scoped API key for a dataplane JWT at
confluent.cloud/api/access_tokens, then POST queries to the regional
sql.<region>.<cloud>.confluent.cloud/query/v1 endpoint.

The LT surface supports row scans with WHERE predicates — no GROUP BY or
aggregate functions — so counts/cardinality are computed client-side over
the (compacted, bounded) table contents.
"""
from __future__ import annotations

import base64
import json
import os
import time
import urllib.request

_TOKEN_URL = "https://confluent.cloud/api/access_tokens"
_DEFAULT_SQL = "https://sql.us-east-1.aws.confluent.cloud/query/v1"

# Tables LT-enabled by Phase 7 (state-serving-lightning-tables).
SERVED_TABLES = (
    "runbooks",
    "device.state",
    "device.connectivity",
    "alerts.state",
    "alerts.recent",
)


def available() -> bool:
    """True when cloud API credentials for the token exchange are present."""
    return bool(_api_key() and _api_secret())


def _api_key() -> str:
    return os.environ.get("CONFLUENT_CLOUD_API_KEY",
                          os.environ.get("TF_VAR_confluent_cloud_api_key", ""))


def _api_secret() -> str:
    return os.environ.get("CONFLUENT_CLOUD_API_SECRET",
                          os.environ.get("TF_VAR_confluent_cloud_api_secret", ""))


def _jwt_exp(token: str) -> float:
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return float(json.loads(base64.urlsafe_b64decode(payload))["exp"])
    except Exception:
        return 0.0


def _post(url: str, body: dict, auth: tuple[str, str] | None = None,
          bearer: str | None = None) -> dict:
    req = urllib.request.Request(
        url, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    if auth:
        cred = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {cred}")
    elif bearer:
        req.add_header("Authorization", f"Bearer {bearer}")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


class LtClient:
    """Thin LT query client with cached dataplane token."""

    def __init__(self, environment: str | None = None,
                 cluster: str | None = None,
                 sql_endpoint: str | None = None):
        self.catalog = environment or os.environ.get(
            "CONFLUENT_ENVIRONMENT_ID", "env-61o2gj")
        self.database = cluster or os.environ.get(
            "KAFKA_CLUSTER_ID", "lkc-w7p5yxm")
        self.sql_endpoint = sql_endpoint or os.environ.get(
            "LT_SQL_ENDPOINT", _DEFAULT_SQL)
        self._token: str | None = None
        self._token_exp = 0.0

    def _ensure_token(self) -> str:
        if self._token and time.time() < self._token_exp - 60:
            return self._token
        out = _post(_TOKEN_URL, {}, auth=(_api_key(), _api_secret()))
        self._token = out["token"]
        self._token_exp = _jwt_exp(self._token)
        return self._token

    def query(self, sql: str) -> list[dict]:
        """Run a row-returning query; returns records as column->value dicts."""
        out = _post(self.sql_endpoint, {
            "query": sql,
            "catalog_name": self.catalog,
            "database_name": self.database,
        }, bearer=self._ensure_token())
        if out.get("errors"):
            raise RuntimeError(f"LT query failed: {out['errors']}")
        result = out.get("result", {})
        cols = [c["name"] for c in result.get("schema", {}).get("columns", [])]
        return [dict(zip(cols, row)) for row in result.get("data", [])]

    def table(self, name: str, where: str | None = None,
              limit: int | None = None) -> list[dict]:
        """Fetch all rows of a served table (compact set, POC-sized)."""
        sql = f"SELECT * FROM `{name}`"
        if where:
            sql += f" WHERE {where}"
        if limit:
            sql += f" LIMIT {int(limit)}"
        return self.query(sql)
