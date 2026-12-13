"""PostgreSQL access for the simulator. psycopg is imported lazily so the
package stays importable in offline/test environments without a driver."""
from __future__ import annotations

import json

COLUMNS = ("runbook_id", "rule_id", "title", "content",
           "recommended_actions", "document_links",
           "device_state_conditions", "alarm_state_conditions",
           "alarm_history_conditions")

_TABLE = "runbook_source.runbooks"


def _connect(dsn: str):
    try:
        import psycopg
        return psycopg.connect(dsn)
    except ImportError:
        import psycopg2  # type: ignore
        return psycopg2.connect(dsn)


def _adapt_conditions(row: dict) -> dict:
    out = dict(row)
    for name in ("device_state_conditions", "alarm_state_conditions",
                 "alarm_history_conditions"):
        if name in out and not isinstance(out[name], str):
            out[name] = json.dumps(out[name])
    return out


def insert_row(conn, row: dict) -> None:
    row = _adapt_conditions(row)
    cols = ", ".join(COLUMNS)
    phs = ", ".join(f"%({c})s" for c in COLUMNS)
    with conn.cursor() as cur:
        cur.execute(f"INSERT INTO {_TABLE} ({cols}) VALUES ({phs})", row)
    conn.commit()


def update_row(conn, runbook_id: str, fields: dict) -> int:
    fields = _adapt_conditions({k: v for k, v in fields.items() if k != "runbook_id"})
    assignments = ", ".join(f"{c} = %({c})s" for c in fields)
    with conn.cursor() as cur:
        cur.execute(f"UPDATE {_TABLE} SET {assignments} WHERE runbook_id = %(runbook_id)s",
                    {**fields, "runbook_id": runbook_id})
        n = cur.rowcount
    conn.commit()
    return n


def delete_row(conn, runbook_id: str) -> int:
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {_TABLE} WHERE runbook_id = %s", (runbook_id,))
        n = cur.rowcount
    conn.commit()
    return n


def fetch_all(conn) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(COLUMNS)} FROM {_TABLE} ORDER BY runbook_id")
        cols = [d.name if hasattr(d, "name") else d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
