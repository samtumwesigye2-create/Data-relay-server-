from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict
from datetime import datetime, timezone, timedelta

from durable_delivery import Delivery, DuplicateDelivery


class SQLiteDeliveryStore:
    def __init__(self, db: str):
        self.db = db
        self.init()

    def c(self):
        c = sqlite3.connect(self.db, timeout=15, isolation_level=None)
        c.row_factory = sqlite3.Row
        return c

    def init(self):
        c = self.c()
        c.executescript("""
        CREATE TABLE IF NOT EXISTS delivery_queue(
            message_id TEXT PRIMARY KEY,
            idempotency_key TEXT UNIQUE,
            source TEXT NOT NULL,
            target TEXT NOT NULL,
            event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            priority INTEGER NOT NULL,
            attempts INTEGER NOT NULL,
            max_attempts INTEGER NOT NULL,
            status TEXT NOT NULL,
            next_attempt_at TEXT,
            last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_delivery_status ON delivery_queue(status,next_attempt_at);
        CREATE TABLE IF NOT EXISTS delivery_dlq(
            message_id TEXT PRIMARY KEY,
            record_json TEXT NOT NULL,
            dead_lettered_at DATETIME DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS delivery_idempotency(
            idempotency_key TEXT PRIMARY KEY,
            message_id TEXT NOT NULL,
            state TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """)
        columns = {r["name"] for r in c.execute("PRAGMA table_info(delivery_queue)")}
        if "lease_owner" not in columns:
            c.execute("ALTER TABLE delivery_queue ADD COLUMN lease_owner TEXT")
        if "lease_until" not in columns:
            c.execute("ALTER TABLE delivery_queue ADD COLUMN lease_until TEXT")
        # Backfill durable keys for existing active queue and DLQ records.
        now = datetime.now(timezone.utc).isoformat()
        for row in c.execute("SELECT message_id,idempotency_key,status FROM delivery_queue").fetchall():
            key = row["idempotency_key"] or row["message_id"]
            c.execute("INSERT OR IGNORE INTO delivery_idempotency VALUES(?,?,?,?)",
                      (key, row["message_id"], row["status"], now))
        for row in c.execute("SELECT message_id,record_json FROM delivery_dlq").fetchall():
            try:
                record = json.loads(row["record_json"])
                key = record.get("idempotency_key") or row["message_id"]
            except (TypeError, json.JSONDecodeError):
                key = row["message_id"]
            c.execute("INSERT OR IGNORE INTO delivery_idempotency VALUES(?,?,?,?)",
                      (key, row["message_id"], "dead-letter", now))
        c.close()

    def seen(self, key: str) -> bool:
        c = self.c()
        try:
            return c.execute(
                "SELECT 1 FROM delivery_idempotency WHERE idempotency_key=? LIMIT 1", (key,)
            ).fetchone() is not None
        finally:
            c.close()

    def save(self, d: Delivery):
        key = d.idempotency_key or d.message_id
        target = d.targets[0] if d.targets else ""
        c = self.c()
        try:
            c.execute("BEGIN IMMEDIATE")
            existing = c.execute(
                "SELECT message_id FROM delivery_idempotency WHERE idempotency_key=?", (key,)
            ).fetchone()
            if existing and existing["message_id"] != d.message_id:
                raise DuplicateDelivery(key)
            if not existing:
                c.execute("INSERT INTO delivery_idempotency VALUES(?,?,?,?)",
                          (key, d.message_id, d.status, datetime.now(timezone.utc).isoformat()))
            c.execute("""
                INSERT INTO delivery_queue(
                    message_id,idempotency_key,source,target,event_type,payload_json,
                    priority,attempts,max_attempts,status,next_attempt_at,last_error
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(message_id) DO UPDATE SET
                    priority=excluded.priority,attempts=excluded.attempts,
                    max_attempts=excluded.max_attempts,status=excluded.status,
                    next_attempt_at=excluded.next_attempt_at,last_error=excluded.last_error
            """, (d.message_id, key, d.source, target, d.event_type,
                  json.dumps(d.payload, separators=(",", ":")), d.priority, d.attempts,
                  d.max_attempts, d.status, d.next_attempt_at, d.last_error))
            c.execute("UPDATE delivery_idempotency SET state=?,updated_at=? WHERE idempotency_key=?",
                      (d.status, datetime.now(timezone.utc).isoformat(), key))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        finally:
            c.close()

    def dead_letter(self, d: Delivery):
        key = d.idempotency_key or d.message_id
        c = self.c()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute("INSERT OR REPLACE INTO delivery_dlq(message_id,record_json) VALUES(?,?)",
                      (d.message_id, json.dumps(asdict(d), separators=(",", ":"))))
            c.execute("DELETE FROM delivery_queue WHERE message_id=?", (d.message_id,))
            c.execute("INSERT INTO delivery_idempotency VALUES(?,?,?,?) "
                      "ON CONFLICT(idempotency_key) DO UPDATE SET state='dead-letter',updated_at=excluded.updated_at",
                      (key, d.message_id, "dead-letter", datetime.now(timezone.utc).isoformat()))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        finally:
            c.close()

    def claim_due(self, limit=100, lease_seconds=30):
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        lease_iso = (now + timedelta(seconds=lease_seconds)).isoformat()
        c = self.c()
        try:
            c.execute("BEGIN IMMEDIATE")
            rows = c.execute("""
                SELECT * FROM delivery_queue
                WHERE status IN ('queued','retry')
                  AND (next_attempt_at IS NULL OR next_attempt_at<=?)
                  OR (status='processing' AND (lease_until IS NULL OR lease_until<=?))
                ORDER BY priority DESC,rowid ASC LIMIT ?
            """, (now_iso, now_iso, limit)).fetchall()
            claimed = []
            for row in rows:
                changed = c.execute("""
                    UPDATE delivery_queue SET status='processing',lease_until=?,lease_owner='pulsar-worker'
                    WHERE message_id=? AND (
                      status IN ('queued','retry') OR
                      (status='processing' AND (lease_until IS NULL OR lease_until<=?))
                    )
                """, (lease_iso, row["message_id"], now_iso)).rowcount
                if changed:
                    claimed.append(dict(row) | {"status": "processing", "lease_until": lease_iso})
            c.execute("COMMIT")
            return claimed
        except Exception:
            c.execute("ROLLBACK")
            raise
        finally:
            c.close()

    def mark_delivered(self, message_id: str):
        c = self.c()
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT idempotency_key FROM delivery_queue WHERE message_id=?", (message_id,)).fetchone()
            if row:
                c.execute("UPDATE delivery_queue SET status='delivered',last_error=NULL,lease_owner=NULL,lease_until=NULL WHERE message_id=?", (message_id,))
                c.execute("UPDATE delivery_idempotency SET state='delivered',updated_at=? WHERE idempotency_key=?",
                          (datetime.now(timezone.utc).isoformat(), row["idempotency_key"] or message_id))
            c.execute("COMMIT")
        finally:
            c.close()

    def mark_failed(self, row: dict, error: str, permanent=False):
        attempts = int(row.get("attempts") or 0) + 1
        max_attempts = int(row.get("max_attempts") or 5)
        c = self.c()
        try:
            c.execute("BEGIN IMMEDIATE")
            if permanent or attempts >= max_attempts:
                record = dict(row)
                record.update(attempts=attempts, status="dead-letter", last_error=error)
                c.execute("INSERT OR REPLACE INTO delivery_dlq(message_id,record_json) VALUES(?,?)",
                          (row["message_id"], json.dumps(record, separators=(",", ":"))))
                c.execute("DELETE FROM delivery_queue WHERE message_id=?", (row["message_id"],))
                c.execute("UPDATE delivery_idempotency SET state='dead-letter',updated_at=? WHERE idempotency_key=?",
                          (datetime.now(timezone.utc).isoformat(), row.get("idempotency_key") or row["message_id"]))
            else:
                delay = min(300, 2 ** max(0, attempts - 1))
                next_at = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
                c.execute("""
                    UPDATE delivery_queue SET attempts=?,status='retry',next_attempt_at=?,
                    last_error=?,lease_owner=NULL,lease_until=NULL WHERE message_id=?
                """, (attempts, next_at, error, row["message_id"]))
                c.execute("UPDATE delivery_idempotency SET state='retry',updated_at=? WHERE idempotency_key=?",
                          (datetime.now(timezone.utc).isoformat(), row.get("idempotency_key") or row["message_id"]))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
        finally:
            c.close()

    def list_queue(self, status=None, limit=100):
        c = self.c()
        try:
            q = "SELECT * FROM delivery_queue"
            args = []
            if status:
                q += " WHERE status=?"
                args.append(status)
            q += " ORDER BY priority DESC,rowid ASC LIMIT ?"
            args.append(limit)
            return [dict(r) for r in c.execute(q, args)]
        finally:
            c.close()

    def list_dlq(self, limit=100):
        c = self.c()
        try:
            return [dict(r) for r in c.execute(
                "SELECT * FROM delivery_dlq ORDER BY dead_lettered_at DESC LIMIT ?", (limit,)
            )]
        finally:
            c.close()
