"""Notifications : format Teams, déduplication, cooldown, aggravation, résolution, silence."""
from datetime import datetime, timedelta, timezone

import pytest
import requests

from pipeline.alert_rules import Alert
from pipeline.config import NotifyConfig
from pipeline.notifier import Notifier, TeamsWebhookChannel

T0 = datetime(2026, 12, 18, 11, 0, tzinfo=timezone.utc)


class Capture:
    name = "capture"

    def __init__(self):
        self.sent = []

    def send(self, notif):
        self.sent.append((notif["action"], notif["severity"], notif["alert"]["fingerprint"]))


class Broken:
    name = "broken"

    def send(self, notif):
        raise RuntimeError("canal injoignable")


@pytest.fixture
def setup(tmp_path):
    cap = Capture()
    n = Notifier([cap], NotifyConfig(cooldown_min=60), db_path=tmp_path / "a.db")
    return n, cap


def fresh(sev="warning", value=150):
    return Alert("freshness", sev, "données pas fraîches", value, 120)


def test_dedup_cooldown_escalation_resolution(setup):
    n, cap = setup
    ev = {"freshness"}
    n.process([fresh()], ev, "monitoring", T0)                                    # nouvelle -> envoyée
    n.process([fresh()], ev, "monitoring", T0 + timedelta(minutes=15))           # dédupliquée
    n.process([fresh("critical", 400)], ev, "monitoring", T0 + timedelta(minutes=30))  # aggravée
    n.process([fresh("critical")], ev, "monitoring", T0 + timedelta(minutes=45))       # dédupliquée
    s = n.process([fresh("critical")], ev, "monitoring", T0 + timedelta(minutes=91))   # rappel (> 60 min)
    assert s["reminder"] == ["freshness"]
    n.process([], ev, "monitoring", T0 + timedelta(minutes=100))                  # disparue -> résolue
    assert [a for a, _, _ in cap.sent] == ["fired", "escalated", "reminder", "resolved"]


def test_info_is_never_notified(setup):
    n, cap = setup
    s = n.process([Alert("api_retries", "info", "reprises", 2, 0)], {"api_retries"}, "ingestion", T0)
    assert cap.sent == [] and s["logged"] == ["api_retries"]


def test_only_owner_evaluator_resolves(setup):
    """Le DAG de monitoring ne résout pas une alerte levée par un run d'ingestion."""
    n, cap = setup
    n.process([Alert("dlq_rate", "warning", "rejets", 0.1, 0.05)], {"dlq_rate"}, "ingestion", T0)
    n.process([], {"dlq_rate"}, "monitoring", T0 + timedelta(minutes=5))
    assert [a for a, _, _ in cap.sent] == ["fired"]
    n.process([], {"dlq_rate"}, "ingestion", T0 + timedelta(minutes=30))
    assert [a for a, _, _ in cap.sent] == ["fired", "resolved"]


def test_rule_not_evaluated_is_not_resolved(setup):
    n, cap = setup
    n.process([Alert("low_volume", "warning", "0 station", 0, 1)], {"low_volume"}, "ingestion", T0)
    n.process([], {"dlq_rate"}, "ingestion", T0 + timedelta(minutes=30))  # la nuit : low_volume non évaluée
    assert [a for a, _, _ in cap.sent] == ["fired"]


def test_task_failure_and_resolution_by_prefix(setup):
    n, cap = setup
    a = Alert("task_failed", "critical", "échec", key="fuel_prices_ingestion.extract_to_kafka")
    n.process([a], set(), "airflow", T0)
    assert n.resolve_prefix("task_failed:fuel_prices_ingestion.", "airflow", T0) == [
        "task_failed:fuel_prices_ingestion.extract_to_kafka"]
    assert [x for x, _, _ in cap.sent] == ["fired", "resolved"]


def test_silence_during_maintenance(tmp_path):
    cap = Capture()
    n = Notifier([cap], NotifyConfig(silenced_until="2026-12-18T12:00:00Z"), db_path=tmp_path / "a.db")
    assert n.process([fresh()], {"freshness"}, "monitoring", T0)["silenced"] == ["freshness"]
    assert cap.sent == []
    # Fin de la maintenance : l'alerte toujours active est enfin envoyée.
    n.process([fresh()], {"freshness"}, "monitoring", T0 + timedelta(hours=2))
    assert [x for x, _, _ in cap.sent] == ["reminder"]


def test_broken_channel_does_not_break_pipeline(tmp_path):
    cap = Capture()
    n = Notifier([Broken(), cap], NotifyConfig(), db_path=tmp_path / "a.db")
    n.process([fresh()], {"freshness"}, "monitoring", T0)
    assert len(cap.sent) == 1


class FakeResp:
    def __init__(self, status):
        self.status_code, self.text = status, ""


class FakeSession(requests.Session):
    def __init__(self, statuses):
        super().__init__()
        self.statuses, self.payloads = list(statuses), []

    def post(self, url, json=None, timeout=None):  # noqa: A002, ARG002
        self.payloads.append(json)
        return FakeResp(self.statuses.pop(0))


def _notif(action="fired"):
    a = Alert("task_failed", "critical", "la tâche a échoué", key="d.t", context={
        "dag_id": "fuel_prices_ingestion", "run_id": "manual__x", "task_id": "extract_to_kafka",
        "try": "4 / 4", "data_interval": "2026-12-18 09:00 UTC → 2026-12-18 09:30 UTC",
        "exception": "SourceUnavailableError: API indisponible",
        "details": {"Fenêtre extraite": "a → b"},
        "correlation_ids": ["0b8f2f9e-1c7a-4d3e-9a51-2f1f0f6c9b11"],
        "links": {"Ouvrir le log de la tâche": "http://x/log", "Voir le graphe du run": "http://x/graph"},
    }).to_dict()
    return {"ts": "2026-12-18T11:00:00Z", "action": action, "severity": "critical", "source": "airflow",
            "environment": "test", "alert": a, "incident_id": "INC-12345678", "since": None}


def _texts(card):
    out = []
    for b in card["body"]:
        out += [i.get("text", "") for i in b.get("items", [])] + [b.get("text", "")]
        out += [f"{f['title']}={f['value']}" for f in b.get("facts", [])]
    return "\n".join(out)


def test_teams_card_is_complete(monkeypatch):
    monkeypatch.setattr("pipeline.notifier.time.sleep", lambda _s: None)
    s = FakeSession([503, 202])                       # 1 panne puis succès (202 comme Workflows)
    TeamsWebhookChannel("https://secret", session=s).send(_notif())
    p = s.payloads[-1]
    assert p["type"] == "message"
    att = p["attachments"][0]
    assert att["contentType"] == "application/vnd.microsoft.card.adaptive"
    card = att["content"]
    assert card["type"] == "AdaptiveCard" and card["body"][0]["style"] == "attention"
    text = _texts(card)
    for expected in ("Incident=INC-12345678", "DAG (graphe)=fuel_prices_ingestion", "Run=manual__x",
                     "Tâche=extract_to_kafka", "Tentative=4 / 4", "Fenêtre de données=",
                     "SourceUnavailableError", "0b8f2f9e-1c7a-4d3e-9a51-2f1f0f6c9b11", "À vérifier"):
        assert expected in text, expected
    assert [a["title"] for a in card["actions"]] == ["Ouvrir le log de la tâche", "Voir le graphe du run"]


def test_teams_resolved_is_green_and_4xx_not_retried(monkeypatch):
    monkeypatch.setattr("pipeline.notifier.time.sleep", lambda _s: None)
    ch = TeamsWebhookChannel("https://secret", session=FakeSession([202]))
    card = ch.payload(_notif("resolved"))["attachments"][0]["content"]
    assert card["body"][0]["style"] == "good" and "À vérifier" not in _texts(card)
    s = FakeSession([404, 202])
    with pytest.raises(RuntimeError):
        TeamsWebhookChannel("https://secret", session=s).send(_notif())
    assert len(s.payloads) == 1


def test_incident_id_is_stable_and_resolution_keeps_context(tmp_path):
    cap = []

    class Keep:
        name = "keep"

        def send(self, notif):
            cap.append(notif)

    n = Notifier([Keep()], NotifyConfig(), db_path=tmp_path / "a.db")
    alert = fresh()
    alert.context = {"dag_id": "pipeline_monitoring", "run_id": "r1"}
    n.process([alert], {"freshness"}, "monitoring", T0)
    n.process([], {"freshness"}, "monitoring", T0 + timedelta(minutes=40))
    fired, resolved = cap
    assert fired["incident_id"] == resolved["incident_id"]
    assert resolved["alert"]["context"]["dag_id"] == "pipeline_monitoring"
    assert "40 min" in resolved["alert"]["message"]
