"""Règles d'alerte : métriques de santé -> alertes. Fonctions pures (testables sans infra).

Les 4 métriques de santé du cours (latence, volume, fraîcheur, lag) + qualité (taux DLQ)
+ santé de l'orchestration (pipeline arrêté, run trop long). Chaque règle a :
- un **SLO** (objectif, valeur nominale mesurée sur les données réelles) ;
- un seuil **warning** et/ou **critical** (écart jugé inacceptable pour le métier) ;
- un **runbook** : quoi vérifier en premier quand l'alerte arrive.

Deux évaluateurs utilisent ces règles :
- `evaluate_run`    : appelé à la fin de chaque run d'ingestion (métriques du run) ;
- `evaluate_health` : appelé par le DAG `pipeline_monitoring`, indépendant de l'ingestion
                      (détecte ce que l'ingestion ne peut pas voir sur elle-même : être arrêtée).
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from pipeline.config import ALERTS, AlertThresholds

SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


@dataclass(frozen=True)
class Rule:
    name: str
    metric: str
    slo: str
    warning: str
    critical: str
    runbook: str


RULES: dict[str, Rule] = {r.name: r for r in [
    Rule("task_failed", "Échec définitif d'une tâche Airflow (après tous les retries)",
         "0 échec définitif", "—", "toute tâche en échec",
         "Ouvrir le log de la tâche dans Airflow (lien dans l'alerte), corriger, puis Clear."),
    Rule("pipeline_stale", "Âge du dernier run d'ingestion réussi",
         "< 30 min (1 run / 30 min)", "—", f"> {ALERTS.stale_pipeline_critical_min} min",
         "DAG en pause ? scheduler arrêté ? runs en échec ? `docker compose ps` puis la vue Grid."),
    Rule("dag_run_duration", "Durée d'un run d'ingestion",
         "< 10 min (nominal ~15 s)", f"> {ALERTS.dag_duration_warning_min} min", "—",
         "Tâche bloquée ? API lente (voir source_request_retry) ? Kafka indisponible ?"),
    Rule("freshness", "Âge du prix le plus récent en base",
         "< 60 min en heures actives (nominal p95 34 min)",
         f"> {ALERTS.freshness_warning_min} min (heures actives)",
         f"> {ALERTS.freshness_critical_min} min (heures actives) ou "
         f"> {ALERTS.freshness_offhours_critical_min} min (la nuit)",
         "La source publie-t-elle encore ? (requête manuelle sur l'API) Sinon pipeline bloqué."),
    Rule("low_volume", "Stations extraites par run",
         "≥ 2 en heures actives (nominal 2 à 35)", f"< {ALERTS.min_records} en heures actives", "—",
         "Filtre `where` / départements corrects ? API qui renvoie 0 ? Changement de format ?"),
    Rule("latency_p95", "Latence p95 : mise à jour en station -> disponible en base",
         "≤ 90 min (nominal p95 75 min, médiane 26 min)",
         f"> {ALERTS.latency_p95_warning_min} min", f"> {ALERTS.latency_p95_critical_min} min",
         "Runs en retard (file d'attente, retries) ? Vérifier les dates de début des runs."),
    Rule("dlq_rate", "Part des messages envoyés en DLQ",
         "0 % (nominal mesuré : 0 %)", f"≥ {ALERTS.dlq_rate_warning:.0%}", f"≥ {ALERTS.dlq_rate_critical:.0%}",
         "`pipeline.cli alerts` puis `rejected_messages` : quelle règle ? changement de schéma source ?"),
    Rule("consumer_lag_after_load", "Lag des consumer groups juste après chargement",
         "0", f"> {ALERTS.max_consumer_lag}", "—",
         "Un consumer a-t-il planté en cours de lot ? `kafka/scripts/check_distribution.py`."),
    Rule("consumer_lag", "Lag des consumer groups (DAG de monitoring)",
         "< 1 run de retard", f"> {ALERTS.lag_warning}", f"> {ALERTS.lag_critical}",
         "Le validateur/loader ne suit plus : runs en échec ? `kafka-consumer-groups --describe`."),
    Rule("api_retries", "Reprises nécessaires sur l'API", "0", "—", "—",
         "Information seulement (pas de notification) : suivre la stabilité de la source."),
]}


@dataclass
class Alert:
    name: str
    severity: str                     # info | warning | critical
    message: str
    value: Any = None
    threshold: Any = None
    key: str = ""                     # sous-clé : consumer group, dag.task...
    context: dict[str, Any] = field(default_factory=dict)

    @property
    def fingerprint(self) -> str:
        return f"{self.name}:{self.key}" if self.key else self.name

    @property
    def runbook(self) -> str | None:
        rule = RULES.get(self.name)
        return rule.runbook if rule else None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"fingerprint": self.fingerprint, "runbook": self.runbook}


def is_active_hours(now: datetime, cfg: AlertThresholds = ALERTS) -> bool:
    local = now.astimezone(ZoneInfo(cfg.timezone))
    start, end = cfg.active_hours
    return start <= local.hour < end


def _freshness(minutes: float | None, now: datetime, cfg: AlertThresholds) -> Alert | None:
    if minutes is None:
        return Alert("freshness", "critical", "aucune donnée en base : rien n'a jamais été chargé",
                     None, cfg.freshness_critical_min)
    if is_active_hours(now, cfg):
        if minutes > cfg.freshness_critical_min:
            return Alert("freshness", "critical", f"aucun nouveau prix depuis {minutes:.0f} min en journée",
                         minutes, cfg.freshness_critical_min)
        if minutes > cfg.freshness_warning_min:
            return Alert("freshness", "warning", f"données moins fraîches qu'attendu ({minutes:.0f} min)",
                         minutes, cfg.freshness_warning_min)
    elif minutes > cfg.freshness_offhours_critical_min:
        return Alert("freshness", "critical", f"aucun nouveau prix depuis {minutes:.0f} min",
                     minutes, cfg.freshness_offhours_critical_min)
    return None


def _dlq(rate: float, routed: int, scope: str, cfg: AlertThresholds) -> Alert | None:
    if routed == 0:
        return None
    if rate >= cfg.dlq_rate_critical:
        return Alert("dlq_rate", "critical", f"taux de rejet anormalement élevé ({rate:.1%}, {scope})",
                     rate, cfg.dlq_rate_critical)
    if rate >= cfg.dlq_rate_warning:
        return Alert("dlq_rate", "warning", f"taux de rejet au-dessus du seuil ({rate:.1%}, {scope})",
                     rate, cfg.dlq_rate_warning)
    return None


def evaluate_run(m: dict[str, Any], window: dict[str, str] | None, now: datetime | None = None,
                 cfg: AlertThresholds = ALERTS) -> tuple[list[Alert], set[str]]:
    """Alertes d'un run d'ingestion. Retourne (alertes, règles évaluées)."""
    now = now or datetime.now(timezone.utc)
    alerts: list[Alert] = []
    evaluated = {"dlq_rate", "freshness", "consumer_lag_after_load", "api_retries"}

    if (a := _dlq(m["dlq_rate"], m.get("valid", 0) + m.get("invalid", 0), "run", cfg)):
        alerts.append(a)
    if (a := _freshness(m["freshness_minutes"], now, cfg)):
        alerts.append(a)
    for group, lag in m["consumer_lag"].items():
        if lag > cfg.max_consumer_lag:
            alerts.append(Alert("consumer_lag_after_load", "warning",
                                f"retard résiduel du groupe {group} après chargement", lag,
                                cfg.max_consumer_lag, key=group))
    if is_active_hours(now, cfg):
        evaluated.add("low_volume")
        if m["extracted_records"] < cfg.min_records:
            alerts.append(Alert("low_volume", "warning",
                                "aucune station mise à jour sur la fenêtre, en pleine journée",
                                m["extracted_records"], cfg.min_records))
    # La latence n'a de sens que pour un run "normal" : un rattrapage (lookback de 48 h)
    # a par construction une latence élevée.
    p95 = m.get("latency_p95_minutes")
    if p95 is not None and window and _window_hours(window) <= 3:
        evaluated.add("latency_p95")
        if p95 > cfg.latency_p95_critical_min:
            alerts.append(Alert("latency_p95", "critical", f"latence p95 de {p95:.0f} min", p95,
                                cfg.latency_p95_critical_min))
        elif p95 > cfg.latency_p95_warning_min:
            alerts.append(Alert("latency_p95", "warning", f"latence p95 de {p95:.0f} min", p95,
                                cfg.latency_p95_warning_min))
    if m.get("api_retries", 0) > 0:
        alerts.append(Alert("api_retries", "info", "l'API a nécessité des reprises", m["api_retries"], 0))
    return alerts, evaluated


def evaluate_health(h: dict[str, Any], now: datetime | None = None,
                    cfg: AlertThresholds = ALERTS) -> tuple[list[Alert], set[str]]:
    """Alertes du DAG de monitoring (état global, indépendant d'un run)."""
    now = now or datetime.now(timezone.utc)
    alerts: list[Alert] = []
    evaluated = {"freshness", "consumer_lag", "dlq_rate", "pipeline_stale", "dag_run_duration"}

    if (a := _freshness(h["freshness_minutes"], now, cfg)):
        alerts.append(a)
    for group, lag in h["consumer_lag"].items():
        if lag > cfg.lag_critical:
            alerts.append(Alert("consumer_lag", "critical", f"le groupe {group} accumule du retard",
                                lag, cfg.lag_critical, key=group))
        elif lag > cfg.lag_warning:
            alerts.append(Alert("consumer_lag", "warning", f"le groupe {group} accumule du retard",
                                lag, cfg.lag_warning, key=group))
    if (a := _dlq(h["dlq_rate_1h"], h["routed_1h"], "dernière heure", cfg)):
        alerts.append(a)

    age = h.get("last_success_age_minutes")
    if age is None:
        alerts.append(Alert("pipeline_stale", "critical", "aucun run d'ingestion réussi trouvé",
                            None, cfg.stale_pipeline_critical_min))
    elif age > cfg.stale_pipeline_critical_min:
        alerts.append(Alert("pipeline_stale", "critical",
                            f"dernier run d'ingestion réussi il y a {age:.0f} min",
                            age, cfg.stale_pipeline_critical_min))
    duration = h.get("longest_recent_run_minutes")
    if duration is not None and duration > cfg.dag_duration_warning_min:
        alerts.append(Alert("dag_run_duration", "warning",
                            f"un run d'ingestion a duré (ou dure encore) {duration:.0f} min",
                            duration, cfg.dag_duration_warning_min))
    return alerts, evaluated


def _window_hours(window: dict[str, str]) -> float:
    start = datetime.fromisoformat(window["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(window["end"].replace("Z", "+00:00"))
    return (end - start).total_seconds() / 3600


def worst_status(alerts: list[Alert]) -> str:
    rank = max((SEVERITY_RANK[a.severity] for a in alerts), default=0)
    return {2: "critical", 1: "warning"}.get(rank, "ok")
