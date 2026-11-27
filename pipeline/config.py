"""Configuration centralisée du pipeline (lue depuis les variables d'environnement).

Toutes les valeurs ont un défaut raisonnable pour un usage local ; elles peuvent être
surchargées via le fichier `.env` (docker-compose) ou l'environnement du shell.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_DIR = Path(os.getenv("PROJECT_DIR", Path(__file__).resolve().parent.parent))


def _env_list(name: str, default: str) -> list[str]:
    return [v.strip() for v in os.getenv(name, default).split(",") if v.strip()]


@dataclass(frozen=True)
class ApiConfig:
    base_url: str = os.getenv(
        "FUEL_API_BASE_URL", "https://data.economie.gouv.fr/api/explore/v2.1"
    )
    dataset: str = os.getenv(
        "FUEL_API_DATASET", "prix-des-carburants-en-france-flux-instantane-v2"
    )
    # Optionnel : l'API est publique, une clé augmente simplement les quotas.
    api_key: str | None = os.getenv("FUEL_API_KEY") or None
    departments: list[str] = field(default_factory=lambda: _env_list("FUEL_DEPARTMENTS", "13"))
    page_size: int = int(os.getenv("FUEL_API_PAGE_SIZE", "100"))  # max imposé par l'API
    timeout_s: float = float(os.getenv("FUEL_API_TIMEOUT_S", "20"))
    max_retries: int = int(os.getenv("FUEL_API_MAX_RETRIES", "4"))
    backoff_base_s: float = float(os.getenv("FUEL_API_BACKOFF_BASE_S", "1"))


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    topic_raw: str = os.getenv("TOPIC_RAW", "fuel.prices.raw")
    topic_validated: str = os.getenv("TOPIC_VALIDATED", "fuel.prices.validated")
    topic_dlq: str = os.getenv("TOPIC_DLQ", "fuel.prices.dlq")
    partitions_data: int = int(os.getenv("TOPIC_DATA_PARTITIONS", "3"))
    partitions_dlq: int = int(os.getenv("TOPIC_DLQ_PARTITIONS", "1"))
    replication_factor: int = int(os.getenv("TOPIC_REPLICATION_FACTOR", "1"))
    group_validator: str = "fuel-validator"
    group_loader: str = "fuel-loader"
    group_dlq_archiver: str = "fuel-dlq-archiver"


@dataclass(frozen=True)
class PathsConfig:
    input_dir: Path = PROJECT_DIR / "data" / "input"
    output_dir: Path = PROJECT_DIR / "data" / "output"
    db_path: Path = Path(os.getenv("FUEL_DB_PATH", PROJECT_DIR / "data" / "output" / "fuel_prices.db"))
    metrics_dir: Path = PROJECT_DIR / "data" / "output" / "metrics"
    schema_path: Path = PROJECT_DIR / "validation" / "schemas" / "price_observation.schema.json"


@dataclass(frozen=True)
class AlertThresholds:
    # Taux de messages rejetés (DLQ / brut) au-delà duquel on alerte.
    dlq_rate_warning: float = float(os.getenv("ALERT_DLQ_RATE_WARNING", "0.05"))
    dlq_rate_critical: float = float(os.getenv("ALERT_DLQ_RATE_CRITICAL", "0.30"))
    # Fraîcheur : âge (minutes) du prix le plus récent reçu de la source.
    freshness_warning_min: int = int(os.getenv("ALERT_FRESHNESS_WARNING_MIN", "180"))
    freshness_critical_min: int = int(os.getenv("ALERT_FRESHNESS_CRITICAL_MIN", "1440"))
    # Volume minimal attendu par exécution (0 = la source ne renvoie rien).
    min_records: int = int(os.getenv("ALERT_MIN_RECORDS", "1"))
    # Lag résiduel des consumers après chargement.
    max_consumer_lag: int = int(os.getenv("ALERT_MAX_CONSUMER_LAG", "0"))


API = ApiConfig()
KAFKA = KafkaConfig()
PATHS = PathsConfig()
ALERTS = AlertThresholds()
