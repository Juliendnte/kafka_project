"""Écriture idempotente et règles d'alerte (SLO / seuils)."""
from datetime import datetime, timezone

from pipeline import storage
from pipeline.alert_rules import evaluate_health, evaluate_run, worst_status
from validation.normalize import flatten_raw_message

DAY = datetime(2026, 12, 18, 11, 0, tzinfo=timezone.utc)     # 12 h à Paris : heures actives
NIGHT = datetime(2026, 12, 18, 2, 0, tzinfo=timezone.utc)    # 3 h à Paris
WINDOW = {"start": "2026-12-18T09:30:00Z", "end": "2026-12-18T11:00:00Z"}


def test_insert_is_idempotent(tmp_path, raw_message):
    db = tmp_path / "t.db"
    rows = [o | {"loaded_at": "x"} for o in flatten_raw_message(raw_message)]
    with storage.connect(db) as c:
        assert storage.insert_observations(c, rows) == len(rows)
    with storage.connect(db) as c:  # rejeu complet = 0 nouvelle ligne
        assert storage.insert_observations(c, rows) == 0
        assert c.execute("SELECT COUNT(*) FROM price_observations").fetchone()[0] == len(rows)


def _run(**kw):
    base = {"extracted_records": 20, "valid": 50, "invalid": 0, "dlq_rate": 0.0,
            "freshness_minutes": 20, "consumer_lag": {"g": 0}, "api_retries": 0,
            "latency_p95_minutes": 60}
    return base | kw


def names(alerts):
    return {(a.name, a.severity) for a in alerts}


def test_healthy_run_has_no_alert():
    alerts, evaluated = evaluate_run(_run(), WINDOW, DAY)
    assert alerts == []
    assert {"dlq_rate", "freshness", "low_volume", "latency_p95"} <= evaluated


def test_run_alert_levels():
    alerts, _ = evaluate_run(_run(extracted_records=0, valid=5, invalid=5, dlq_rate=0.5,
                                  freshness_minutes=400, consumer_lag={"g": 3},
                                  latency_p95_minutes=130, api_retries=2), WINDOW, DAY)
    assert names(alerts) == {("low_volume", "warning"), ("dlq_rate", "critical"),
                             ("freshness", "critical"), ("consumer_lag_after_load", "warning"),
                             ("latency_p95", "warning"), ("api_retries", "info")}
    assert worst_status(alerts) == "critical"
    assert names(evaluate_run(_run(dlq_rate=0.1, invalid=5), WINDOW, DAY)[0]) == {("dlq_rate", "warning")}


def test_no_volume_or_freshness_warning_at_night():
    """Fatigue d'alerte : la nuit, 0 station et 4 h sans prix sont normaux."""
    alerts, evaluated = evaluate_run(_run(extracted_records=0, freshness_minutes=240), WINDOW, NIGHT)
    assert alerts == [] and "low_volume" not in evaluated
    alerts, _ = evaluate_run(_run(freshness_minutes=2000), WINDOW, NIGHT)
    assert names(alerts) == {("freshness", "critical")}


def test_latency_ignored_for_catch_up_runs():
    big = {"start": "2026-12-16T11:00:00Z", "end": "2026-12-18T11:00:00Z"}
    alerts, evaluated = evaluate_run(_run(latency_p95_minutes=2000), big, DAY)
    assert alerts == [] and "latency_p95" not in evaluated


def _health(**kw):
    base = {"freshness_minutes": 20, "consumer_lag": {"g": 0}, "dlq_rate_1h": 0.0, "routed_1h": 100,
            "last_success_age_minutes": 10, "longest_recent_run_minutes": 0.3}
    return base | kw


def test_health_rules():
    assert evaluate_health(_health(), DAY)[0] == []
    alerts, _ = evaluate_health(_health(last_success_age_minutes=200, longest_recent_run_minutes=20,
                                        consumer_lag={"g": 6000}, dlq_rate_1h=0.06), DAY)
    assert names(alerts) == {("pipeline_stale", "critical"), ("dag_run_duration", "warning"),
                             ("consumer_lag", "critical"), ("dlq_rate", "warning")}
    alerts, _ = evaluate_health(_health(last_success_age_minutes=None), DAY)
    assert names(alerts) == {("pipeline_stale", "critical")}
