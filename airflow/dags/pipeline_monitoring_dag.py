"""DAG de monitoring : surveille l'ingestion de l'extérieur et alerte sur Teams.

    collect_airflow_state -> check_health_and_alert

Pourquoi un DAG séparé : si l'ingestion s'arrête (DAG en pause, scheduler bloqué, échecs en
série), son étape `monitor` ne s'exécute plus et ne peut donc pas alerter. Ce DAG vérifie :
- pipeline_stale    : dernier run d'ingestion réussi trop ancien ;
- dag_run_duration  : run d'ingestion anormalement long (ou bloqué) ;
- freshness         : âge du prix le plus récent en base ;
- consumer_lag      : retard accumulé dans Kafka par groupe ;
- dlq_rate          : volume de la DLQ sur la dernière heure.

Planifié aux minutes 5, 20, 35, 50 : décalé de l'ingestion (minutes 0 et 30) pour ne pas
mesurer un lag transitoire pendant un run.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

from utils.alerte import alert_teams, ingestion_dag_state, log_retry, resolve_task_alerts, task_context

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")
if PROJECT_DIR not in sys.path:
    sys.path.append(PROJECT_DIR)

INGESTION_DAG_ID = "fuel_prices_ingestion"


@dag(
    dag_id="pipeline_monitoring",
    description="Surveillance de l'ingestion (fraîcheur, lag, DLQ, runs) et alertes Teams",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    schedule="5,20,35,50 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=5),
        "on_failure_callback": alert_teams,
        "on_retry_callback": log_retry,
    },
    on_success_callback=resolve_task_alerts,
    tags=["monitoring", "alerting"],
)
def pipeline_monitoring():

    @task
    def collect_airflow_state() -> dict:
        return ingestion_dag_state(INGESTION_DAG_ID)

    @task
    def check_health_and_alert(airflow_state: dict, **context) -> dict:
        from pipeline.notifier import airflow_links
        from pipeline.steps import check_health

        ctx = task_context(context)
        # Lien vers le DAG surveillé (l'ingestion), en plus de celui du monitoring.
        ctx["links"].update({f"DAG surveillé : {INGESTION_DAG_ID}": airflow_links(INGESTION_DAG_ID)[
            "Historique du DAG"]})
        report = check_health(airflow_state, context=ctx)
        # Le DAG de monitoring ne passe pas en échec quand il détecte un problème :
        # son rôle est de notifier (c'est fait), pas d'ajouter une alerte « task_failed ».
        return {"status": report["status"], "alerts": [a["fingerprint"] for a in report["alerts"]],
                "notifications": report["notifications"]}

    check_health_and_alert(collect_airflow_state())


pipeline_monitoring()
