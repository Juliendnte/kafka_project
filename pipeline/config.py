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


def _env_hours(name: str, default: str) -> tuple[int, int]:
    start, end = os.getenv(name, default).split("-")
    return int(start), int(end)


@dataclass(frozen=True)
class AlertThresholds:
    """Seuils d'alerte. Valeurs par défaut fixées à partir des mesures réelles
    (voir docs/05_alerting.md : « valeur nominale » puis « écart inacceptable »)."""
    # Heures d'activité des stations (heure de Paris) : hors de cette plage, peu ou pas de
    # mises à jour -> on n'alerte ni sur le volume, ni sur la fraîcheur "warning".
    timezone: str = os.getenv("ALERT_TIMEZONE", "Europe/Paris")
    active_hours: tuple[int, int] = field(default_factory=lambda: _env_hours("ALERT_ACTIVE_HOURS", "8-18"))
    # Taux de messages rejetés (DLQ / messages routés) au-delà duquel on alerte.
    dlq_rate_warning: float = float(os.getenv("ALERT_DLQ_RATE_WARNING", "0.05"))
    dlq_rate_critical: float = float(os.getenv("ALERT_DLQ_RATE_CRITICAL", "0.30"))
    # Fraîcheur : âge (minutes) du prix le plus récent connu.
    freshness_warning_min: int = int(os.getenv("ALERT_FRESHNESS_WARNING_MIN", "120"))     # heures actives
    freshness_critical_min: int = int(os.getenv("ALERT_FRESHNESS_CRITICAL_MIN", "360"))   # heures actives
    freshness_offhours_critical_min: int = int(os.getenv("ALERT_FRESHNESS_OFFHOURS_CRITICAL_MIN", "1440"))
    # Volume minimal attendu par exécution, pendant les heures actives.
    min_records: int = int(os.getenv("ALERT_MIN_RECORDS", "1"))
    # Lag résiduel des consumers juste après chargement (doit être nul).
    max_consumer_lag: int = int(os.getenv("ALERT_MAX_CONSUMER_LAG", "0"))
    # Lag observé par le DAG de monitoring (entre deux exécutions).
    lag_warning: int = int(os.getenv("ALERT_LAG_WARNING", "1000"))
    lag_critical: int = int(os.getenv("ALERT_LAG_CRITICAL", "5000"))
    # Latence p95 (mise à jour en station -> disponible en base), en minutes.
    latency_p95_warning_min: int = int(os.getenv("ALERT_LATENCY_P95_WARNING_MIN", "120"))
    latency_p95_critical_min: int = int(os.getenv("ALERT_LATENCY_P95_CRITICAL_MIN", "240"))
    # Durée d'un run du DAG d'ingestion, en minutes.
    dag_duration_warning_min: int = int(os.getenv("ALERT_DAG_DURATION_WARNING_MIN", "15"))
    # Dernier run réussi du DAG d'ingestion trop ancien (pipeline arrêté / en échec).
    stale_pipeline_critical_min: int = int(os.getenv("ALERT_STALE_PIPELINE_CRITICAL_MIN", "90"))


def _env_bool(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class NotifyConfig:
    """Canaux de notification. Les secrets (URL de webhook, mot de passe SMTP) viennent
    UNIQUEMENT de l'environnement (.env non versionné) : jamais du code ni du dépôt."""
    environment: str = os.getenv("ALERT_ENV", "local")
    # Canal principal : Microsoft Teams (webhook de l'app Workflows / Power Automate).
    teams_webhook_url: str | None = os.getenv("ALERT_TEAMS_WEBHOOK_URL") or None
    # Canal optionnel : Slack (Incoming Webhook), comme dans le cours.
    slack_webhook_url: str | None = os.getenv("ALERT_SLACK_WEBHOOK_URL") or None
    email_to: list[str] = field(default_factory=lambda: _env_list("ALERT_EMAIL_TO", ""))
    email_from: str = os.getenv("ALERT_EMAIL_FROM", "fuel-pipeline@localhost")
    smtp_host: str | None = os.getenv("SMTP_HOST") or None
    smtp_port: int = int(os.getenv("SMTP_PORT", "25"))
    smtp_user: str | None = os.getenv("SMTP_USER") or None
    smtp_password: str | None = os.getenv("SMTP_PASSWORD") or None
    smtp_starttls: bool = _env_bool("SMTP_STARTTLS")
    # Anti-fatigue : une alerte toujours active n'est renvoyée qu'après ce délai.
    cooldown_min: int = int(os.getenv("ALERT_COOLDOWN_MIN", "60"))
    # Sévérité minimale envoyée sur Slack / email ("info" reste dans les logs).
    min_severity: str = os.getenv("ALERT_NOTIFY_MIN_SEVERITY", "warning")
    # Maintenance planifiée : notifications coupées jusqu'à cette date (ISO 8601 UTC).
    silenced_until: str | None = os.getenv("ALERTS_SILENCED_UNTIL") or None
    airflow_base_url: str = os.getenv("AIRFLOW_BASE_URL", "http://localhost:8090")
    kafka_ui_url: str = os.getenv("KAFKA_UI_URL", "http://localhost:8082/ui/clusters/fuel-local")
    alerts_log_path: Path = PROJECT_DIR / "data" / "output" / "alerts" / "alerts.jsonl"


API = ApiConfig()
KAFKA = KafkaConfig()
PATHS = PathsConfig()
ALERTS = AlertThresholds()
NOTIFY = NotifyConfig()
