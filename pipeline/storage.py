"""Stockage de sortie (SQLite) : écriture **idempotente**.

- `price_observations` : clé primaire `event_id` -> `INSERT OR IGNORE` : rejouer les
  mêmes messages (reprise, re-run Airflow, doublon Kafka) n'ajoute aucune ligne.
- `rejected_messages`  : archive consultable de la DLQ, unique par position Kafka.
- `pipeline_runs`      : métriques et alertes de chaque exécution (observabilité).
- `v_latest_prices`    : vue métier = dernier prix connu par station et carburant.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pipeline.config import PATHS

DDL = """
CREATE TABLE IF NOT EXISTS price_observations (
    event_id         TEXT PRIMARY KEY,
    correlation_id   TEXT NOT NULL,
    run_id           TEXT NOT NULL,
    source           TEXT NOT NULL,
    station_id       INTEGER NOT NULL,
    fuel_type        TEXT NOT NULL,
    price_eur        REAL NOT NULL,
    price_updated_at TEXT NOT NULL,
    postal_code      TEXT NOT NULL,
    city             TEXT NOT NULL,
    address          TEXT,
    department_code  TEXT NOT NULL,
    latitude         REAL,
    longitude        REAL,
    extracted_at     TEXT NOT NULL,
    loaded_at        TEXT NOT NULL,
    kafka_partition  INTEGER,
    kafka_offset     INTEGER
);
CREATE INDEX IF NOT EXISTS ix_obs_station_fuel ON price_observations(station_id, fuel_type, price_updated_at);
CREATE INDEX IF NOT EXISTS ix_obs_correlation ON price_observations(correlation_id);

CREATE TABLE IF NOT EXISTS rejected_messages (
    dlq_position     TEXT PRIMARY KEY,          -- topic:partition:offset du message DLQ
    correlation_id   TEXT,
    run_id           TEXT,
    stage            TEXT NOT NULL,             -- deserialization | normalization | validation
    error_type       TEXT NOT NULL,
    errors           TEXT NOT NULL,             -- JSON
    source_topic     TEXT,
    source_partition INTEGER,
    source_offset    INTEGER,
    failed_at        TEXT NOT NULL,
    original         TEXT,                      -- message d'origine (JSON ou texte brut)
    archived_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_rej_correlation ON rejected_messages(correlation_id);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id        TEXT PRIMARY KEY,
    window_start  TEXT,
    window_end    TEXT,
    status        TEXT NOT NULL,
    metrics       TEXT NOT NULL,
    alerts        TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

-- État courant de chaque alerte (déduplication, cooldown, résolution).
CREATE TABLE IF NOT EXISTS alert_state (
    fingerprint    TEXT PRIMARY KEY,   -- règle[:clé], ex. consumer_lag:fuel-loader
    name           TEXT NOT NULL,
    status         TEXT NOT NULL,      -- firing | resolved
    severity       TEXT NOT NULL,
    source         TEXT NOT NULL,      -- évaluateur qui l'a levée (ingestion, monitoring, airflow)
    message        TEXT,
    value          TEXT,
    first_seen     TEXT NOT NULL,
    last_seen      TEXT NOT NULL,
    last_notified  TEXT,
    notify_count   INTEGER NOT NULL DEFAULT 0,
    resolved_at    TEXT,
    context        TEXT                -- JSON : DAG, run, tâche, liens... (réutilisé à la résolution)
);

-- Historique de toutes les décisions (envoyée, dédupliquée, silencée, résolue).
CREATE TABLE IF NOT EXISTS alert_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           TEXT NOT NULL,
    fingerprint  TEXT NOT NULL,
    action       TEXT NOT NULL,        -- fired | escalated | reminder | suppressed | silenced | resolved | logged
    severity     TEXT NOT NULL,
    source       TEXT NOT NULL,
    message      TEXT,
    channels     TEXT                  -- JSON {canal: ok/erreur}
);
CREATE INDEX IF NOT EXISTS ix_alert_events_ts ON alert_events(ts);

CREATE VIEW IF NOT EXISTS v_latest_prices AS
SELECT o.*
FROM price_observations o
JOIN (
    SELECT station_id, fuel_type, MAX(price_updated_at) AS last_update
    FROM price_observations GROUP BY station_id, fuel_type
) l ON l.station_id = o.station_id AND l.fuel_type = o.fuel_type
   AND l.last_update = o.price_updated_at;
"""

OBS_COLUMNS = [
    "event_id", "correlation_id", "run_id", "source", "station_id", "fuel_type",
    "price_eur", "price_updated_at", "postal_code", "city", "address", "department_code",
    "latitude", "longitude", "extracted_at", "loaded_at", "kafka_partition", "kafka_offset",
]


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@contextmanager
def connect(db_path: Path | str = PATHS.db_path):
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(DDL)
        _migrate(conn)
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _migrate(conn: sqlite3.Connection) -> None:
    """Ajoute les colonnes apparues après la création d'une base existante."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(alert_state)")}
    if "context" not in cols:
        conn.execute("ALTER TABLE alert_state ADD COLUMN context TEXT")


def insert_observations(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> int:
    """Insère les observations ; retourne le nombre de NOUVELLES lignes."""
    before = conn.total_changes
    placeholders = ", ".join("?" for _ in OBS_COLUMNS)
    conn.executemany(
        f"INSERT OR IGNORE INTO price_observations ({', '.join(OBS_COLUMNS)}) VALUES ({placeholders})",
        [tuple(r.get(c) for c in OBS_COLUMNS) for r in rows],
    )
    return conn.total_changes - before


def insert_rejected(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> int:
    before = conn.total_changes
    conn.executemany(
        """INSERT OR IGNORE INTO rejected_messages
           (dlq_position, correlation_id, run_id, stage, error_type, errors, source_topic,
            source_partition, source_offset, failed_at, original, archived_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        [(
            r["dlq_position"], r.get("correlation_id"), r.get("run_id"), r["stage"],
            r["error_type"], json.dumps(r["errors"], ensure_ascii=False), r.get("source_topic"),
            r.get("source_partition"), r.get("source_offset"), r["failed_at"],
            r["original"] if isinstance(r.get("original"), str)
            else json.dumps(r.get("original"), ensure_ascii=False),
            now_iso(),
        ) for r in rows],
    )
    return conn.total_changes - before


def save_run(conn: sqlite3.Connection, run_id: str, window: dict[str, str] | None,
             status: str, metrics: dict, alerts: list) -> None:
    conn.execute(
        """INSERT INTO pipeline_runs (run_id, window_start, window_end, status, metrics, alerts, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(run_id) DO UPDATE SET status=excluded.status, metrics=excluded.metrics,
               alerts=excluded.alerts, updated_at=excluded.updated_at,
               window_start=excluded.window_start, window_end=excluded.window_end""",
        (run_id, (window or {}).get("start"), (window or {}).get("end"), status,
         json.dumps(metrics, ensure_ascii=False, default=str),
         json.dumps(alerts, ensure_ascii=False), now_iso()),
    )
