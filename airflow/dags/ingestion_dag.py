"""Pipeline d'ingestion : data/input -> validation -> Kafka -> data/output."""
import json
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

PROJECT_DIR = "/opt/airflow/project"  # monté par docker-compose
sys.path.insert(0, PROJECT_DIR)

INPUT_DIR = f"{PROJECT_DIR}/data/input"
OUTPUT_DIR = f"{PROJECT_DIR}/data/output"
ARCHIVE_DIR = f"{PROJECT_DIR}/data/archive"

log = logging.getLogger(__name__)


@dag(
    dag_id="ingestion_kafka",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["kafka", "ingestion"],
)
def ingestion_kafka():

    @task
    def extract_and_validate() -> dict:
        from connectors.file_connector import read_events
        from validation.validate import validate_events

        events, files = read_events(INPUT_DIR)
        if not files:
            raise AirflowSkipException("Aucun fichier dans data/input")

        valid, rejected = validate_events(events)
        log.info(f"{len(events)} lus, {len(valid)} valides, {len(rejected)} rejetés")
        if rejected:
            Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
            rej = Path(OUTPUT_DIR) / f"rejets_{datetime.now():%Y%m%d_%H%M%S}.json"
            rej.write_text(json.dumps(rejected, ensure_ascii=False, indent=2), encoding="utf-8")
            log.warning(f"Rejets écrits dans {rej}")
        return {"events": valid, "files": files}

    @task
    def produce(payload: dict) -> int:
        from connectors.file_connector import archive_files
        from src.producers.producer import publish_events

        n = publish_events(payload["events"])
        archive_files(payload["files"], ARCHIVE_DIR)
        return n

    @task
    def consume(n_sent: int) -> str | None:
        from src.consumers.consumer import consume_to_file

        n, path = consume_to_file(OUTPUT_DIR)
        log.info(f"{n_sent} envoyés, {n} consommés -> {path}")
        return path

    consume(produce(extract_and_validate()))


ingestion_kafka()
