"""DAG : ingestion des prix des carburants (API open data -> Kafka -> validation -> SQLite).

    ensure_topics -> compute_window -> extract_to_kafka -> validate_and_route
                  -> load_to_storage -> monitor -> quality_gate

Planification : toutes les 30 min. Chaque exécution traite l'intervalle de données
Airflow [data_interval_start - lookback, data_interval_end[ : la fenêtre ne dépend que de
l'intervalle -> relancer un run (clear) refait exactement le même travail. Le chevauchement
(`lookback_hours`) rattrape les mises à jour publiées en retard ; les doublons qu'il crée
sont éliminés par `event_id` (dédup + insertion idempotente).

Paramètres (Trigger DAG w/ config) :
    lookback_hours        chevauchement de fenêtre (défaut 1 h ; ex. 48 pour un 1er chargement)
    simulate_api_outage   true -> l'API répond 503 au 1er essai (démo reprises)
    inject_invalid_ratio  0..1 -> part de messages corrompus (démo DLQ)
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")
if PROJECT_DIR not in sys.path:
    sys.path.append(PROJECT_DIR)


def _alert_on_failure(context) -> None:
    """Callback d'échec : log structuré exploitable par un outil d'alerting."""
    ti = context["task_instance"]
    print(json.dumps({
        "level": "ERROR", "event": "task_failed", "alert": True,
        "dag_id": ti.dag_id, "task_id": ti.task_id, "run_id": ti.run_id,
        "try_number": ti.try_number, "exception": str(context.get("exception")),
    }, ensure_ascii=False))


@dag(
    dag_id="fuel_prices_ingestion",
    description="Prix des carburants : API -> Kafka -> validation/DLQ -> SQLite",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule="*/30 * * * *",
    catchup=False,          # pas de rattrapage massif : l'API ne donne que l'état courant
    max_active_runs=1,      # un seul run à la fois : consumers et fenêtres ne se chevauchent pas
    default_args={
        "owner": "data-eng",
        "retries": 3,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(minutes=15),
        "on_failure_callback": _alert_on_failure,
    },
    params={
        "lookback_hours": Param(1, type="number", minimum=0, maximum=168),
        "simulate_api_outage": Param(False, type="boolean"),
        "inject_invalid_ratio": Param(0.0, type="number", minimum=0, maximum=1),
    },
    tags=["kafka", "ingestion", "api", "carburants"],
)
def fuel_prices_ingestion():

    @task(retries=5)
    def ensure_topics() -> dict:
        from pipeline.kafka_io import ensure_topics as _ensure
        return _ensure()

    @task
    def compute_window(data_interval_start=None, data_interval_end=None, params=None) -> dict:
        start = data_interval_start - timedelta(hours=float(params["lookback_hours"]))
        return {"start": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end": data_interval_end.strftime("%Y-%m-%dT%H:%M:%SZ")}

    @task
    def extract_to_kafka(window: dict, run_id=None, params=None, ti=None) -> dict:
        from pipeline.steps import extract_to_kafka as _extract

        parse = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)  # noqa: E731
        return _extract(
            parse(window["start"]), parse(window["end"]), run_id,
            # La panne simulée ne touche que le 1er essai : le retry Airflow doit réussir.
            simulate_api_outage=bool(params["simulate_api_outage"]) and ti.try_number == 1,
            inject_invalid_ratio=float(params["inject_invalid_ratio"]),
        )

    @task
    def validate_and_route(_extract_metrics: dict, run_id=None) -> dict:
        from pipeline.steps import validate_and_route as _validate
        return _validate(run_id)

    @task
    def load_to_storage(_validate_metrics: dict, run_id=None) -> dict:
        from pipeline.steps import load_to_storage as _load
        return _load(run_id)

    @task(retries=1)
    def monitor(window: dict, extract_m: dict, validate_m: dict, load_m: dict, run_id=None) -> dict:
        from pipeline.steps import monitor as _monitor
        return _monitor(run_id, window, extract_m, validate_m, load_m)

    @task(retries=0)
    def quality_gate(report: dict) -> str:
        critical = [a for a in report["alerts"] if a["severity"] == "critical"]
        if critical:
            # Échec sans retry : relancer ne corrigerait pas une donnée de mauvaise qualité.
            raise AirflowFailException(f"Alertes critiques : {critical}")
        return report["status"]

    topics = ensure_topics()
    window = compute_window()
    topics >> window
    extracted = extract_to_kafka(window)
    validated = validate_and_route(extracted)
    loaded = load_to_storage(validated)
    report = monitor(window, extracted, validated, loaded)
    quality_gate(report)


fuel_prices_ingestion()
