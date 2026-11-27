"""Étapes du pipeline, indépendantes d'Airflow (appelables depuis le DAG, la CLI ou les tests).

    extract_to_kafka  : API -> landing (data/input) -> topic fuel.prices.raw
    validate_and_route: fuel.prices.raw -> normalisation/validation/dédup
                        -> fuel.prices.validated  |  fuel.prices.dlq
    load_to_storage   : fuel.prices.validated -> SQLite (idempotent) ; DLQ -> archive SQLite
    monitor           : volumes, erreurs, fraîcheur, lag -> alertes + métriques persistées
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Message

from connectors.fault_injection import corrupt_messages, install_outage
from connectors.fuel_prices import FuelPricesConnector
from pipeline import storage
from pipeline.config import ALERTS, KAFKA, PATHS
from pipeline.kafka_io import (
    DeliveryTracker, consume_until_end, consumer_lag, flush_or_raise, headers_to_dict,
    make_producer, produce_json,
)
from pipeline.logging_utils import get_logger, set_context
from validation.normalize import NormalizationError, flatten_raw_message
from validation.validator import validate_observation

log = get_logger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _safe(run_id: str) -> str:
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in run_id)


# --------------------------------------------------------------------------- extract
def extract_to_kafka(
    window_start: datetime,
    window_end: datetime,
    run_id: str,
    *,
    simulate_api_outage: bool = False,
    inject_invalid_ratio: float = 0.0,
    connector: FuelPricesConnector | None = None,
) -> dict[str, Any]:
    set_context(run_id=run_id, stage="extract")
    connector = connector or FuelPricesConnector()
    if simulate_api_outage:
        log.warning("fault_injection_api_outage_enabled")
        install_outage(connector.client.session)

    log.info("extract_start", extra={"window_start": window_start.isoformat(),
                                     "window_end": window_end.isoformat(),
                                     "departments": connector.config.departments})
    messages = list(connector.extract(window_start, window_end, run_id))
    messages, n_corrupted = corrupt_messages(messages, inject_invalid_ratio)

    # Zone d'atterrissage : copie brute de ce qui a été extrait -> rejouable sans l'API.
    landing = PATHS.input_dir / window_end.strftime("%Y-%m-%d") / f"raw_{_safe(run_id)}.jsonl"
    landing.parent.mkdir(parents=True, exist_ok=True)
    with landing.open("w", encoding="utf-8") as fh:  # "w" : un re-run écrase, pas d'append
        for m in messages:
            fh.write(json.dumps(m, ensure_ascii=False) + "\n")

    producer = make_producer("fuel-extractor")
    tracker = DeliveryTracker()
    for m in messages:
        key = str(m["station_id"]) if m.get("station_id") is not None else None
        produce_json(producer, KAFKA.topic_raw, key, m, tracker=tracker, headers={
            "correlation_id": m["correlation_id"], "run_id": run_id, "source": m["source"],
        })
    if inject_invalid_ratio > 0:
        # Message illisible (JSON tronqué) pour tester l'étape de désérialisation.
        producer.produce(KAFKA.topic_raw, key=b"corrupted", value=b'{"payload": {"id": 1',
                         headers=[("run_id", run_id.encode())], on_delivery=tracker.callback)
    flush_or_raise(producer, tracker)

    updates = [
        m["payload"].get(f"{f}_maj") for m in messages for f in ("gazole", "sp95", "sp98", "e10", "e85", "gplc")
    ]
    max_update = max((u for u in updates if isinstance(u, str) and u < "2090"), default=None)
    metrics = {
        "extracted_records": len(messages),
        "produced_raw": sum(tracker.delivered.values()),
        "raw_partition_distribution": dict(tracker.delivered),
        "api_requests": connector.client.stats["requests"],
        "api_retries": connector.client.stats["retries"],
        "fault_injected_records": n_corrupted + (1 if inject_invalid_ratio > 0 else 0),
        "source_max_price_updated_at": max_update,
        "landing_file": str(landing),
    }
    log.info("extract_done", extra=metrics)
    return metrics


# --------------------------------------------------------------------------- validate
def _dlq_record(stage: str, error_type: str, errors: list, msg: Message,
                original: Any, correlation_id: str | None, run_id: str | None) -> dict:
    return {
        "stage": stage,
        "error_type": error_type,
        "errors": errors,
        "correlation_id": correlation_id,
        "run_id": run_id,
        "source_topic": msg.topic(),
        "source_partition": msg.partition(),
        "source_offset": msg.offset(),
        "source_key": msg.key().decode() if msg.key() else None,
        "failed_at": _now().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "original": original,
    }


def validate_and_route(run_id: str) -> dict[str, Any]:
    set_context(run_id=run_id, stage="validate")
    producer = make_producer("fuel-validator")
    tracker = DeliveryTracker()
    counters = {"raw_consumed": 0, "observations": 0, "valid": 0, "invalid": 0,
                "duplicates_in_run": 0, "dlq_by_stage": {}}
    seen: set[str] = set()

    def to_dlq(rec: dict) -> None:
        counters["invalid"] += 1
        counters["dlq_by_stage"][rec["stage"]] = counters["dlq_by_stage"].get(rec["stage"], 0) + 1
        log.warning("message_rejected", extra={
            "correlation_id": rec["correlation_id"], "stage_failed": rec["stage"],
            "errors": rec["errors"][:3], "source_offset": f"{rec['source_partition']}:{rec['source_offset']}",
        })
        produce_json(producer, KAFKA.topic_dlq, rec.get("source_key"), rec, tracker=tracker, headers={
            "correlation_id": rec["correlation_id"] or "", "run_id": rec["run_id"] or "",
            "error_stage": rec["stage"], "error_type": rec["error_type"],
        })

    def handle(batch: list[Message]) -> None:
        for msg in batch:
            counters["raw_consumed"] += 1
            hdr = headers_to_dict(msg)
            corr, msg_run = hdr.get("correlation_id"), hdr.get("run_id")
            try:
                raw = json.loads(msg.value())
            except (json.JSONDecodeError, UnicodeDecodeError, TypeError) as exc:
                to_dlq(_dlq_record("deserialization", type(exc).__name__,
                                   [{"field": "(message)", "rule": "json", "message": str(exc)}],
                                   msg, (msg.value() or b"").decode("utf-8", "replace"), corr, msg_run))
                continue
            try:
                observations = flatten_raw_message(raw)
            except (NormalizationError, ValueError, TypeError) as exc:
                to_dlq(_dlq_record("normalization", type(exc).__name__,
                                   [{"field": "payload", "rule": "structure", "message": str(exc)}],
                                   msg, raw, corr, msg_run))
                continue
            for obs in observations:
                counters["observations"] += 1
                errors = validate_observation(obs)
                if errors:
                    to_dlq(_dlq_record("validation", "ContractViolation", errors, msg, obs,
                                       obs.get("correlation_id"), obs.get("run_id")))
                    continue
                if obs["event_id"] in seen:  # même prix déjà vu dans cette exécution
                    counters["duplicates_in_run"] += 1
                    continue
                seen.add(obs["event_id"])
                counters["valid"] += 1
                produce_json(producer, KAFKA.topic_validated, str(obs["station_id"]), obs,
                             tracker=tracker, headers={
                                 "correlation_id": obs["correlation_id"], "run_id": obs["run_id"],
                                 "event_id": obs["event_id"], "schema_version": "1",
                             })
        # Les sorties doivent être acquittées AVANT le commit des offsets d'entrée.
        flush_or_raise(producer, tracker)

    stats = consume_until_end(KAFKA.topic_raw, KAFKA.group_validator, handle)
    metrics = {**counters, "validated_partition_distribution": {
        k: v for k, v in tracker.delivered.items() if k.startswith(KAFKA.topic_validated)},
        "raw_lag_before": stats["lag_before"]}
    log.info("validate_done", extra=metrics)
    return metrics


# --------------------------------------------------------------------------- load
def load_to_storage(run_id: str) -> dict[str, Any]:
    set_context(run_id=run_id, stage="load")
    counters = {"validated_consumed": 0, "inserted": 0, "duplicates_ignored": 0,
                "dlq_consumed": 0, "dlq_archived": 0}

    def handle_valid(batch: list[Message]) -> None:
        loaded_at = storage.now_iso()
        rows = []
        for msg in batch:
            obs = json.loads(msg.value())
            obs.update(loaded_at=loaded_at, kafka_partition=msg.partition(), kafka_offset=msg.offset())
            rows.append(obs)
        with storage.connect() as conn:
            inserted = storage.insert_observations(conn, rows)
        counters["validated_consumed"] += len(rows)
        counters["inserted"] += inserted
        counters["duplicates_ignored"] += len(rows) - inserted

    def handle_dlq(batch: list[Message]) -> None:
        rows = []
        for msg in batch:
            rec = json.loads(msg.value())
            rec["dlq_position"] = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
            rows.append(rec)
        with storage.connect() as conn:
            counters["dlq_archived"] += storage.insert_rejected(conn, rows)
        counters["dlq_consumed"] += len(rows)

    consume_until_end(KAFKA.topic_validated, KAFKA.group_loader, handle_valid)
    consume_until_end(KAFKA.topic_dlq, KAFKA.group_dlq_archiver, handle_dlq)
    log.info("load_done", extra=counters)
    return counters


# --------------------------------------------------------------------------- monitor
def _minutes_since(iso: str | None, now: datetime) -> float | None:
    if not iso:
        return None
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return round((now - dt).total_seconds() / 60, 1)


def evaluate_alerts(m: dict[str, Any]) -> list[dict[str, Any]]:
    alerts = []

    def add(severity: str, name: str, value: Any, threshold: Any, message: str) -> None:
        alerts.append({"severity": severity, "name": name, "value": value,
                       "threshold": threshold, "message": message})

    if m["extracted_records"] < ALERTS.min_records:
        add("warning", "low_volume", m["extracted_records"], ALERTS.min_records,
            "la source n'a renvoyé aucune station mise à jour sur la fenêtre")
    rate = m["dlq_rate"]
    if rate >= ALERTS.dlq_rate_critical:
        add("critical", "dlq_rate", rate, ALERTS.dlq_rate_critical, "taux de rejet anormalement élevé")
    elif rate >= ALERTS.dlq_rate_warning:
        add("warning", "dlq_rate", rate, ALERTS.dlq_rate_warning, "taux de rejet au-dessus du seuil")
    fresh = m["freshness_minutes"]
    if fresh is None or fresh >= ALERTS.freshness_critical_min:
        add("critical", "freshness", fresh, ALERTS.freshness_critical_min,
            "aucune donnée récente : source figée ou pipeline bloqué")
    elif fresh >= ALERTS.freshness_warning_min:
        add("warning", "freshness", fresh, ALERTS.freshness_warning_min, "données moins fraîches qu'attendu")
    for group, lag in m["consumer_lag"].items():
        if lag > ALERTS.max_consumer_lag:
            add("warning", "consumer_lag", lag, ALERTS.max_consumer_lag, f"retard résiduel du groupe {group}")
    if m.get("api_retries", 0) > 0:
        add("info", "api_retries", m["api_retries"], 0, "l'API a nécessité des reprises")
    return alerts


def monitor(run_id: str, window: dict[str, str], extract_m: dict, validate_m: dict,
            load_m: dict) -> dict[str, Any]:
    set_context(run_id=run_id, stage="monitor")
    now = _now()
    with storage.connect() as conn:
        db_max = conn.execute("SELECT MAX(price_updated_at) FROM price_observations").fetchone()[0]
        db_rows = conn.execute("SELECT COUNT(*) FROM price_observations").fetchone()[0]
        db_rejected = conn.execute("SELECT COUNT(*) FROM rejected_messages").fetchone()[0]

    candidates = [x for x in (extract_m.get("source_max_price_updated_at"), db_max) if x]
    latest = max((datetime.fromisoformat(x.replace("Z", "+00:00")) for x in candidates), default=None)
    routed = validate_m["valid"] + validate_m["invalid"]
    metrics = {
        **{k: extract_m[k] for k in ("extracted_records", "produced_raw", "api_requests",
                                      "api_retries", "fault_injected_records")},
        **{k: validate_m[k] for k in ("raw_consumed", "observations", "valid", "invalid",
                                       "duplicates_in_run", "dlq_by_stage")},
        **{k: load_m[k] for k in ("inserted", "duplicates_ignored", "dlq_archived")},
        "dlq_rate": round(validate_m["invalid"] / routed, 4) if routed else 0.0,
        "freshness_minutes": _minutes_since(latest.isoformat() if latest else None, now),
        "consumer_lag": {
            KAFKA.group_validator: consumer_lag(KAFKA.topic_raw, KAFKA.group_validator),
            KAFKA.group_loader: consumer_lag(KAFKA.topic_validated, KAFKA.group_loader),
            KAFKA.group_dlq_archiver: consumer_lag(KAFKA.topic_dlq, KAFKA.group_dlq_archiver),
        },
        "partition_distribution": {
            "raw": extract_m.get("raw_partition_distribution"),
            "validated": validate_m.get("validated_partition_distribution"),
        },
        "storage_total_observations": db_rows,
        "storage_total_rejected": db_rejected,
        "measured_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    alerts = evaluate_alerts(metrics)
    status = "critical" if any(a["severity"] == "critical" for a in alerts) else (
        "warning" if any(a["severity"] == "warning" for a in alerts) else "ok")

    with storage.connect() as conn:
        storage.save_run(conn, run_id, window, status, metrics, alerts)
    PATHS.metrics_dir.mkdir(parents=True, exist_ok=True)
    out = PATHS.metrics_dir / f"run_{_safe(run_id)}.json"
    out.write_text(json.dumps({"run_id": run_id, "window": window, "status": status,
                               "metrics": metrics, "alerts": alerts}, indent=2, ensure_ascii=False))

    for a in alerts:
        level = {"critical": 40, "warning": 30}.get(a["severity"], 20)
        log.log(level, "alert", extra={"alert": a})
    log.info("run_summary", extra={"status": status, "metrics": metrics, "metrics_file": str(out)})
    return {"status": status, "metrics": metrics, "alerts": alerts, "metrics_file": str(out)}
