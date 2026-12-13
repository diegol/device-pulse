"""Durable (event_id, target) dedupe store — sqlite3, survives restarts."""

import sqlite3


class DedupeStore:
    """Records deliveries: (event_id, target, action) -> status.
    Statuses: delivered | failed | conflicted."""

    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS deliveries ("
            " event_id TEXT NOT NULL, target TEXT NOT NULL,"
            " action TEXT NOT NULL, dedup_key TEXT NOT NULL,"
            " status TEXT NOT NULL, detail TEXT,"
            " delivered_at INTEGER NOT NULL,"
            " PRIMARY KEY (event_id, target, action))")
        self.db.commit()

    def lookup(self, event_id, target, action):
        row = self.db.execute(
            "SELECT status, dedup_key FROM deliveries "
            "WHERE event_id=? AND target=? AND action=?",
            (event_id, target, action)).fetchone()
        return (row[0], row[1]) if row else None

    def record(self, event_id, target, action, dedup_key, status,
               detail, delivered_at):
        self.db.execute(
            "INSERT OR REPLACE INTO deliveries VALUES (?,?,?,?,?,?,?)",
            (event_id, target, action, dedup_key, status, detail,
             delivered_at))
        self.db.commit()

    def counts(self):
        return {r[0]: r[1] for r in self.db.execute(
            "SELECT status, COUNT(*) FROM deliveries GROUP BY status")}
