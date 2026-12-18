"""Étapes du pipeline, indépendantes d'Airflow (appelables depuis le DAG, la CLI ou les tests).

    extract_to_kafka  : API -> landing (data/input) -> topic fuel.prices.raw
    validate_and_route: fuel.prices.raw -> normalisation/validation/dédup
                        -> fuel.prices.validated  |  fuel.prices.dlq
    load_to_storage   : fuel.prices.validated -> SQLite (idempotent) ; DLQ -> archive SQLite
    monitor           : volumes, erreurs, fraîcheur, lag -> alertes + métriques persistées
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Message

from connectors.fault_injection import corrupt_messages, install_outage
from connectors.fuel_prices import FuelPricesConnector
from pipeline import storage
from pipeline.alert_rules import evaluate_health, evaluate_run, worst_status
from pipeline.config import KAFKA, NOTIFY, PATHS
from pipeline.kafka_io import (
    DeliveryTracker, consume_until_end, consumer_lag, flush_or_raise, headers_to_dict,
    make_producer, produce_json,
)
from pipeline.logging_utils import get_logger, set_context
from pipeline.notifier import Notifier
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


def _latency_minutes(conn, run_id: str, window: dict[str, str] | None) -> dict[str, float | None]:
    """Latence = loaded_at - price_updated_at des prix NOUVEAUX de ce run et mis à jour
    dans la fenêtre. Les autres carburants d'une station (mis à jour il y a des jours mais
    jamais vus) sont exclus : leur « latence » mesurerait l'historique, pas le pipeline."""
    if not window:
        return {"latency_median_minutes": None, "latency_p95_minutes": None}
    rows = conn.execute(
        "SELECT (julianday(loaded_at) - julianday(price_updated_at)) * 1440 FROM price_observations "
        "WHERE run_id = ? AND price_updated_at >= ? ORDER BY 1", (run_id, window["start"])).fetchall()
    values = [r[0] for r in rows]
    if not values:
        return {"latency_median_minutes": None, "latency_p95_minutes": None}
    pick = lambda q: round(values[int(q * (len(values) - 1))], 1)  # noqa: E731
    return {"latency_median_minutes": pick(0.5), "latency_p95_minutes": pick(0.95)}


def monitor(run_id: str, window: dict[str, str], extract_m: dict, validate_m: dict,
            load_m: dict, *, notify: bool = True, context: dict[str, Any] | None = None) -> dict[str, Any]:
    set_context(run_id=run_id, stage="monitor")
    now = _now()
    with storage.connect() as conn:
        db_max = conn.execute("SELECT MAX(price_updated_at) FROM price_observations").fetchone()[0]
        db_rows = conn.execute("SELECT COUNT(*) FROM price_observations").fetchone()[0]
        db_rejected = conn.execute("SELECT COUNT(*) FROM rejected_messages").fetchone()[0]
        latency = _latency_minutes(conn, run_id, window)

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
        **latency,
        "storage_total_observations": db_rows,
        "storage_total_rejected": db_rejected,
        "measured_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    alert_objs, evaluated = evaluate_run(metrics, window, now)
    for a in alert_objs:
        _enrich(a, context, run_id=run_id, window=window, metrics=metrics)
    status = worst_status(alert_objs)
    alerts = [a.to_dict() for a in alert_objs]

    with storage.connect() as conn:
        storage.save_run(conn, run_id, window, status, metrics, alerts)
    PATHS.metrics_dir.mkdir(parents=True, exist_ok=True)
    out = PATHS.metrics_dir / f"run_{_safe(run_id)}.json"
    out.write_text(json.dumps({"run_id": run_id, "window": window, "status": status,
                               "metrics": metrics, "alerts": alerts}, indent=2, ensure_ascii=False))

    notifications = Notifier().process(alert_objs, evaluated, source="ingestion") if notify else {}
    log.info("run_summary", extra={"status": status, "metrics": metrics, "metrics_file": str(out)})
    return {"status": status, "metrics": metrics, "alerts": alerts, "metrics_file": str(out),
            "notifications": {k: v for k, v in notifications.items() if v}}


# --------------------------------------------------------------------------- détails des alertes
def _rejections(run_id: str | None, since: str | None = None, limit: int = 5) -> tuple[dict, list[str]]:
    """Rejets par règle et exemples de correlation_id (pour un run ou depuis une date)."""
    where, args = ("run_id = ?", (run_id,)) if run_id else ("failed_at >= ?", (since,))
    with storage.connect() as conn:
        rows = conn.execute(f"SELECT stage, errors, correlation_id FROM rejected_messages WHERE {where}",
                            args).fetchall()
    by_rule: dict[str, int] = {}
    corr: list[str] = []
    for r in rows:
        errors = json.loads(r["errors"]) or [{}]
        label = f"{r['stage']} · {errors[0].get('field', '?')} ({errors[0].get('rule', '?')})"
        by_rule[label] = by_rule.get(label, 0) + 1
        if r["correlation_id"] and r["correlation_id"] not in corr and len(corr) < limit:
            corr.append(r["correlation_id"])
    top = dict(sorted(by_rule.items(), key=lambda kv: -kv[1])[:5])
    return top, corr


def _enrich(alert, context: dict[str, Any] | None, *, run_id: str | None = None,
            window: dict[str, str] | None = None, metrics: dict | None = None,
            health: dict | None = None) -> None:
    """Ajoute à l'alerte le contexte d'exécution (DAG, run, tâche, liens) et les détails
    utiles au diagnostic de CETTE règle."""
    ctx = json.loads(json.dumps(context or {}, default=str))  # copie indépendante par alerte
    ctx.setdefault("links", {})
    details: dict[str, Any] = {}
    if window:
        details["Fenêtre extraite"] = f"{window['start']} → {window['end']}"
    name = alert.name
    if name == "dlq_rate":
        top, corr = _rejections(run_id, since=None if run_id else
                                (_now() - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        if metrics:
            details["Messages routés (run)"] = f"{metrics['valid']} valides / {metrics['invalid']} rejetés"
        if health:
            details["Messages routés (1 h)"] = f"{health['valid_1h']} valides / {health['rejected_1h']} rejetés"
        for label, n in top.items():
            details[f"Rejets : {label}"] = n
        ctx["correlation_ids"] = corr
        ctx["links"][f"Topic DLQ {KAFKA.topic_dlq} (Kafka UI)"] = (
            f"{NOTIFY.kafka_ui_url}/all-topics/{KAFKA.topic_dlq}/messages")
    elif name == "freshness":
        source = metrics or health or {}
        details["Âge du dernier prix"] = f"{source.get('freshness_minutes')} min"
    elif name in ("consumer_lag", "consumer_lag_after_load"):
        lags = (metrics or health or {}).get("consumer_lag", {})
        details.update({f"Lag {g}": v for g, v in lags.items()})
        ctx["links"]["Consumer groups (Kafka UI)"] = f"{NOTIFY.kafka_ui_url}/consumer-groups"
    elif name == "low_volume" and metrics:
        details["Requêtes API"] = metrics.get("api_requests")
    elif name == "latency_p95" and metrics:
        details["Latence médiane"] = f"{metrics.get('latency_median_minutes')} min"
    elif name in ("pipeline_stale", "dag_run_duration") and health:
        details["Dernier run réussi"] = health.get("last_success_run_id")
        details["Runs récents"] = ", ".join(f"{r['run_id']} ({r['state']})"
                                            for r in health.get("recent_runs", [])[:3])
    if metrics:
        details["Volumes du run"] = (f"{metrics['extracted_records']} stations · {metrics['valid']} prix valides"
                                     f" · {metrics['invalid']} rejetés · {metrics['inserted']} insérés")
    if run_id and "run_id" not in ctx:
        ctx["run_id"] = run_id
    ctx["details"] = {k: v for k, v in details.items() if v not in (None, "")}
    alert.context.update(ctx)


# --------------------------------------------------------------------------- health (DAG monitoring)
def collect_health(airflow_state: dict[str, Any] | None = None) -> dict[str, Any]:
    """État global du pipeline, mesuré hors de tout run d'ingestion."""
    now = _now()
    since = (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with storage.connect() as conn:
        db_max = conn.execute("SELECT MAX(price_updated_at) FROM price_observations").fetchone()[0]
        # Volumes routés par les runs de la dernière heure (valides + rejetés). On ne compte
        # pas les lignes insérées : les doublons ignorés fausseraient le dénominateur.
        valid_1h, rejected_1h = conn.execute(
            "SELECT COALESCE(SUM(json_extract(metrics, '$.valid')), 0), "
            "COALESCE(SUM(json_extract(metrics, '$.invalid')), 0) FROM pipeline_runs WHERE updated_at >= ?",
            (since,)).fetchone()
        loaded_1h = conn.execute("SELECT COUNT(*) FROM price_observations WHERE loaded_at >= ?",
                                 (since,)).fetchone()[0]
    routed = valid_1h + rejected_1h
    health = {
        "measured_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "freshness_minutes": _minutes_since(db_max, now),
        "consumer_lag": {
            KAFKA.group_validator: consumer_lag(KAFKA.topic_raw, KAFKA.group_validator),
            KAFKA.group_loader: consumer_lag(KAFKA.topic_validated, KAFKA.group_loader),
            KAFKA.group_dlq_archiver: consumer_lag(KAFKA.topic_dlq, KAFKA.group_dlq_archiver),
        },
        "valid_1h": valid_1h,
        "rejected_1h": rejected_1h,
        "inserted_1h": loaded_1h,
        "routed_1h": routed,
        "dlq_rate_1h": round(rejected_1h / routed, 4) if routed else 0.0,
        **(airflow_state or {}),
    }
    log.info("health_collected", extra={"health": health})
    return health


def check_health(airflow_state: dict[str, Any] | None = None, notify: bool = True,
                 context: dict[str, Any] | None = None) -> dict[str, Any]:
    set_context(stage="health")
    health = collect_health(airflow_state)
    alert_objs, evaluated = evaluate_health(health)
    if airflow_state is None:  # hors Airflow (CLI) : l'état des DAG n'est pas connu
        evaluated -= {"pipeline_stale", "dag_run_duration"}
        alert_objs = [a for a in alert_objs if a.name not in {"pipeline_stale", "dag_run_duration"}]
    for a in alert_objs:
        _enrich(a, context, health=health)
    notifications = Notifier().process(alert_objs, evaluated, source="monitoring") if notify else {}
    return {"status": worst_status(alert_objs), "health": health,
            "alerts": [a.to_dict() for a in alert_objs],
            "notifications": {k: v for k, v in notifications.items() if v}}
