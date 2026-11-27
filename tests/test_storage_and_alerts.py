"""Écriture idempotente et règles d'alerte."""
from pipeline import storage
from pipeline.steps import evaluate_alerts
from validation.normalize import flatten_raw_message


def test_insert_is_idempotent(tmp_path, raw_message):
    db = tmp_path / "t.db"
    rows = [o | {"loaded_at": "x"} for o in flatten_raw_message(raw_message)]
    with storage.connect(db) as c:
        assert storage.insert_observations(c, rows) == len(rows)
    with storage.connect(db) as c:  # rejeu complet = 0 nouvelle ligne
        assert storage.insert_observations(c, rows) == 0
        assert c.execute("SELECT COUNT(*) FROM price_observations").fetchone()[0] == len(rows)


def _metrics(**kw):
    base = {"extracted_records": 100, "dlq_rate": 0.0, "freshness_minutes": 20,
            "consumer_lag": {"g": 0}, "api_retries": 0}
    return base | kw


def test_no_alert_when_healthy():
    assert evaluate_alerts(_metrics()) == []


def test_alert_levels():
    names = {(a["name"], a["severity"]) for a in evaluate_alerts(
        _metrics(extracted_records=0, dlq_rate=0.5, freshness_minutes=2000, consumer_lag={"g": 3}))}
    assert names == {("low_volume", "warning"), ("dlq_rate", "critical"),
                     ("freshness", "critical"), ("consumer_lag", "warning")}
    assert {a["name"] for a in evaluate_alerts(_metrics(dlq_rate=0.1))} == {"dlq_rate"}
