"""SQLite WAL time-series analytical storage with Pandas summary support."""

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

import pandas as pd

DEFAULT_DB_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "streampulse.db",
)


class TimeSeriesStore:
    """Thread-safe analytical persistence for telemetry streams, alerts, and dead letters."""

    def __init__(self, db_path: str = DEFAULT_DB_PATH) -> None:
        self.db_path = db_path
        self._lock = threading.RLock()
        self.init_schema()

    @contextmanager
    def _connect(self):
        with self._lock:
            conn = sqlite3.connect(self.db_path, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS telemetry_events (
                    event_id TEXT PRIMARY KEY,
                    timestamp REAL NOT NULL,
                    service TEXT NOT NULL,
                    region TEXT NOT NULL,
                    latency_ms REAL NOT NULL,
                    amount_usd REAL NOT NULL,
                    requests_per_sec REAL NOT NULL,
                    error_rate REAL NOT NULL,
                    cpu_pct REAL NOT NULL,
                    is_anomaly INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_events_svc_ts
                ON telemetry_events(service, timestamp DESC);

                CREATE TABLE IF NOT EXISTS anomaly_alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    timestamp REAL NOT NULL,
                    service TEXT NOT NULL,
                    region TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    max_z_score REAL NOT NULL,
                    isolation_score REAL NOT NULL,
                    top_feature TEXT NOT NULL,
                    detectors_json TEXT NOT NULL,
                    metrics_json TEXT NOT NULL,
                    acknowledged INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS dead_letters (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    reason TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )

    def insert_event(self, evt: Dict[str, Any], is_anomaly: bool = False) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO telemetry_events
                (event_id, timestamp, service, region, latency_ms, amount_usd, requests_per_sec, error_rate, cpu_pct, is_anomaly)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evt["event_id"],
                    evt["timestamp"],
                    evt["service"],
                    evt["region"],
                    evt["latency_ms"],
                    evt["amount_usd"],
                    evt["requests_per_sec"],
                    evt["error_rate"],
                    evt["cpu_pct"],
                    1 if is_anomaly else 0,
                ),
            )

    def insert_anomaly(self, scoring: Dict[str, Any]) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO anomaly_alerts
                (event_id, timestamp, service, region, severity, max_z_score, isolation_score, top_feature, detectors_json, metrics_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scoring["event_id"],
                    scoring["timestamp"],
                    scoring["service"],
                    scoring["region"],
                    scoring["severity"],
                    scoring["max_z_score"],
                    scoring["isolation_score"],
                    scoring["top_feature"],
                    json.dumps(scoring["detectors"]),
                    json.dumps(scoring["metrics"]),
                ),
            )
            return int(cur.lastrowid)

    def insert_dead_letter(self, reason: str, raw_payload: Any, ts: float) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO dead_letters (reason, raw_payload, created_at) VALUES (?, ?, ?)",
                (reason, json.dumps(raw_payload, default=str), ts),
            )

    def list_recent_events(self, limit: int = 80, service: Optional[str] = None) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            if service:
                rows = conn.execute(
                    "SELECT * FROM telemetry_events WHERE service = ? ORDER BY timestamp DESC LIMIT ?",
                    (service, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM telemetry_events ORDER BY timestamp DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(r) for r in reversed(rows)]

    def list_anomalies(self, limit: int = 40) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM anomaly_alerts ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                d["detectors"] = json.loads(d.pop("detectors_json"))
                d["metrics"] = json.loads(d.pop("metrics_json"))
                out.append(d)
            return out

    def acknowledge_anomaly(self, alert_id: int) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE anomaly_alerts SET acknowledged = 1 WHERE id = ?", (alert_id,)
            )
            return cur.rowcount > 0

    def query_service_dataframe(self, limit: int = 500) -> pd.DataFrame:
        """Return recent telemetry events as a Pandas DataFrame for vectorized analytics."""
        with self._connect() as conn:
            return pd.read_sql_query(
                "SELECT * FROM telemetry_events ORDER BY timestamp DESC LIMIT ?",
                conn,
                params=(limit,),
            )

    def summary_counts(self) -> Dict[str, Any]:
        with self._connect() as conn:
            total_events = conn.execute("SELECT COUNT(*) FROM telemetry_events").fetchone()[0]
            total_alerts = conn.execute("SELECT COUNT(*) FROM anomaly_alerts").fetchone()[0]
            unack_alerts = conn.execute(
                "SELECT COUNT(*) FROM anomaly_alerts WHERE acknowledged = 0"
            ).fetchone()[0]
            dead_letters = conn.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
            return {
                "stored_events": total_events,
                "total_alerts": total_alerts,
                "unacknowledged_alerts": unack_alerts,
                "dead_letters": dead_letters,
            }
