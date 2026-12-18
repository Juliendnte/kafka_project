"""Callbacks d'alerte Airflow, partagés par tous les DAG (module isolé, comme dans le cours).

    from utils.alerte import alert_teams, log_retry, resolve_task_alerts

    @dag(..., default_args={"on_failure_callback": alert_teams, "on_retry_callback": log_retry},
         on_success_callback=resolve_task_alerts)

- `alert_teams`        : échec DÉFINITIF d'une tâche (tous les retries épuisés) -> alerte
                         critique sur Teams (+ email / Slack si configurés).
- `log_retry`          : un retry n'est PAS une alerte (fatigue d'alerte) : simple log.
- `resolve_task_alerts`: le DAG réussit à nouveau -> les alertes « tâche en échec » de ce
                         DAG passent en « résolu » (message de retour à la normale).

L'URL du webhook Teams n'est jamais écrite ici : elle vient de ALERT_TEAMS_WEBHOOK_URL
(.env, non versionné). L'envoi, la déduplication et le cooldown sont dans pipeline/notifier.py.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")
if PROJECT_DIR not in sys.path:
    sys.path.append(PROJECT_DIR)


def _log(event: str, **fields: Any) -> None:
    print(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "event": event, **fields},
                     ensure_ascii=False, default=str))


def _fmt_date(value: Any) -> str | None:
    return value.strftime("%Y-%m-%d %H:%M UTC") if value else None


def task_context(context: dict[str, Any]) -> dict[str, Any]:
    """Toutes les informations utiles d'une tâche Airflow, pour le message d'alerte."""
    from pipeline.notifier import airflow_links

    ti = context["task_instance"]
    start, end = context.get("data_interval_start"), context.get("data_interval_end")
    max_tries = (ti.max_tries or 0) + 1  # max_tries = nombre de retries
    duration = f"{ti.duration:.1f} s" if ti.duration else None
    return {
        "dag_id": ti.dag_id,
        "run_id": ti.run_id,
        "task_id": ti.task_id,
        "logical_date": _fmt_date(context.get("logical_date")),
        "data_interval": f"{_fmt_date(start)} → {_fmt_date(end)}" if start and end else None,
        "try": f"{ti.try_number} / {max_tries}",
        "duration": duration,
        "operator": getattr(ti, "operator", None),
        "hostname": ti.hostname,
        "links": {"Ouvrir le log de la tâche": ti.log_url,
                  **airflow_links(ti.dag_id, ti.run_id, ti.task_id)},
    }


def alert_teams(context: dict[str, Any]) -> None:
    """on_failure_callback : appelé par Airflow avec le contexte de la tâche en échec."""
    import traceback

    ti = context["task_instance"]
    exception = context.get("exception")
    try:
        from pipeline.alert_rules import Alert
        from pipeline.notifier import Notifier

        ctx = task_context(context)
        if exception is not None:
            ctx["exception"] = f"{type(exception).__name__}: {exception}"
            frames = traceback.format_exception(type(exception), exception, exception.__traceback__)
            ctx["traceback"] = "".join(frames[-3:]).strip()  # fin de la pile : là où ça casse
        alert = Alert(
            name="task_failed",
            severity="critical",
            message=(f"la tâche « {ti.task_id} » du DAG « {ti.dag_id} » a échoué définitivement "
                     f"après {ti.try_number} tentative(s)"),
            key=f"{ti.dag_id}.{ti.task_id}",
            context=ctx,
        )
        summary = Notifier().process([alert], evaluated=set(), source="airflow")
        _log("task_failure_alert", dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id,
             summary={k: v for k, v in summary.items() if v})
    except Exception as exc:  # noqa: BLE001  un callback ne doit jamais masquer l'erreur d'origine
        _log("task_failure_alert_error", level="ERROR", error=repr(exc), dag_id=ti.dag_id, task_id=ti.task_id)


def log_retry(context: dict[str, Any]) -> None:
    """on_retry_callback : tracé dans les logs, sans notification."""
    ti = context["task_instance"]
    _log("task_retry", level="WARNING", dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id,
         try_number=ti.try_number, exception=str(context.get("exception"))[:300])


def resolve_task_alerts(context: dict[str, Any]) -> None:
    """on_success_callback du DAG : clôture les alertes d'échec de tâche de ce DAG."""
    dag_id = context["dag"].dag_id
    try:
        from pipeline.notifier import Notifier

        resolved = Notifier().resolve_prefix(f"task_failed:{dag_id}.", source="airflow")
        if resolved:
            _log("task_alerts_resolved", dag_id=dag_id, resolved=resolved)
    except Exception as exc:  # noqa: BLE001
        _log("task_alerts_resolve_error", level="ERROR", error=repr(exc), dag_id=dag_id)


def ingestion_dag_state(dag_id: str, lookback_runs: int = 10) -> dict[str, Any]:
    """État d'un DAG lu dans la base Airflow : âge du dernier succès, durée des runs récents
    (y compris un run encore en cours). Utilisé par le DAG de monitoring."""
    from airflow.models import DagRun
    from airflow.utils.session import create_session
    from airflow.utils.state import DagRunState

    now = datetime.now(timezone.utc)
    with create_session() as session:
        runs = (session.query(DagRun).filter(DagRun.dag_id == dag_id)
                .order_by(DagRun.start_date.desc().nullslast()).limit(lookback_runs).all())
        last_success = (session.query(DagRun)
                        .filter(DagRun.dag_id == dag_id, DagRun.state == DagRunState.SUCCESS)
                        .order_by(DagRun.end_date.desc()).first())
        durations = []
        for r in runs:
            if r.start_date is None:
                continue
            end = r.end_date or now
            durations.append(round((end - r.start_date).total_seconds() / 60, 1))
        return {
            "ingestion_dag_id": dag_id,
            "last_success_run_id": last_success.run_id if last_success else None,
            "last_success_age_minutes": (round((now - last_success.end_date).total_seconds() / 60, 1)
                                         if last_success and last_success.end_date else None),
            "longest_recent_run_minutes": max(durations, default=None),
            "recent_runs": [{"run_id": r.run_id, "state": str(r.state)} for r in runs[:5]],
        }
