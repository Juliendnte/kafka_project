"""Envoi des alertes : déduplication, cooldown, résolution, silence, canaux (Teams, Slack, email, fichier).

Principe « n'alerter que ce qui compte » (fatigue d'alerte) :
- **nouvelle** alerte                -> notifiée tout de suite ;
- alerte **qui s'aggrave**            -> notifiée tout de suite (warning -> critical) ;
- alerte **toujours active**          -> rappel seulement après `cooldown_min` (60 min) ;
  entre-temps elle est *dédupliquée* (tracée en base, pas renvoyée) ;
- alerte **qui disparaît**            -> message « résolu » (on sait que c'est réparé) ;
- sévérité `info`                    -> logs uniquement, jamais sur Teams / email ;
- **maintenance** (`ALERTS_SILENCED_UNTIL`) -> rien n'est envoyé, tout reste tracé.

Un canal en panne (Teams injoignable...) ne fait jamais échouer le pipeline : l'erreur est
loggée et enregistrée dans `alert_events`. L'URL du webhook n'est jamais loggée.
"""
from __future__ import annotations

import json
import smtplib
import time
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any, Protocol

import requests

from pipeline import storage
from pipeline.alert_rules import SEVERITY_RANK, Alert
from pipeline.config import NOTIFY, PATHS, NotifyConfig
from pipeline.logging_utils import get_logger

log = get_logger(__name__)

EMOJI = {"critical": ":red_circle:", "warning": ":warning:", "info": ":information_source:",
         "resolved": ":white_check_mark:"}
TITLE = {"fired": "Nouvelle alerte", "escalated": "Alerte aggravée", "reminder": "Rappel : alerte toujours active",
         "resolved": "Alerte résolue", "test": "Test du canal d'alerte"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse(value: str | None) -> datetime | None:
    if not value:
        return None
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# --------------------------------------------------------------------------- canaux
class Channel(Protocol):
    name: str

    def send(self, notif: dict[str, Any]) -> None: ...


# Ordre et libellés des informations de contexte affichées dans toutes les notifications.
CONTEXT_LABELS = [
    ("dag_id", "DAG (graphe)"), ("run_id", "Run"), ("task_id", "Tâche"),
    ("logical_date", "Date logique"), ("data_interval", "Fenêtre de données"),
    ("try", "Tentative"), ("duration", "Durée de la tâche"), ("operator", "Opérateur"),
    ("hostname", "Machine"),
]


def airflow_links(dag_id: str | None, run_id: str | None = None, task_id: str | None = None,
                  cfg: NotifyConfig = NOTIFY) -> dict[str, str]:
    """Liens directs vers le graphe (DAG) et le run dans l'interface Airflow."""
    from urllib.parse import quote
    if not dag_id:
        return {}
    base = cfg.airflow_base_url.rstrip("/")
    links = {}
    if run_id:
        query = f"dag_run_id={quote(run_id)}"
        if task_id:
            query += f"&task_id={quote(task_id)}"
        links["Voir le graphe du run"] = f"{base}/dags/{quote(dag_id)}/grid?{query}&tab=graph"
    links["Historique du DAG"] = f"{base}/dags/{quote(dag_id)}/grid"
    return links


def incident_id(fingerprint: str, first_seen: str) -> str:
    """Identifiant court et stable d'un épisode d'alerte (le même pour l'alerte, ses rappels
    et sa résolution) : à citer dans les échanges (« je prends INC-3f2a9c1e »)."""
    import hashlib
    return "INC-" + hashlib.sha1(f"{fingerprint}|{first_seen}".encode()).hexdigest()[:8]


def summary_facts(notif: dict[str, Any]) -> list[tuple[str, str]]:
    a = notif["alert"]
    facts = [("Incident", notif.get("incident_id") or "—"),
             ("Sévérité", notif["severity"].upper()),
             ("Règle", a["name"])]
    if a.get("value") is not None:
        facts.append(("Valeur mesurée", f"{a['value']} (seuil {a.get('threshold')})"))
    if notif.get("since"):
        facts.append(("Active depuis", notif["since"]))
    facts += [("Détectée par", notif["source"]), ("Environnement", notif["environment"]),
              ("Horodatage", notif["ts"])]
    return facts


def context_facts(alert: dict[str, Any]) -> list[tuple[str, str]]:
    ctx = alert.get("context") or {}
    facts = [(label, str(ctx[k])) for k, label in CONTEXT_LABELS if ctx.get(k) not in (None, "")]
    facts += [(str(k), str(v)) for k, v in (ctx.get("details") or {}).items()]
    return facts


def alert_links(alert: dict[str, Any]) -> list[tuple[str, str]]:
    return list(((alert.get("context") or {}).get("links") or {}).items())


def format_text(notif: dict[str, Any]) -> str:
    a = notif["alert"]
    ctx = a.get("context") or {}
    lines = [f"{TITLE[notif['action']]} [{notif['severity'].upper()}] {a['name']} — {a['message']}", ""]
    lines += [f"{k} : {v}" for k, v in summary_facts(notif)]
    if context_facts(a):
        lines += ["", "Contexte :"] + [f"  {k} : {v}" for k, v in context_facts(a)]
    if ctx.get("exception"):
        lines += ["", f"Erreur : {ctx['exception']}"]
    if ctx.get("traceback"):
        lines += ["", "Trace :", ctx["traceback"]]
    if ctx.get("correlation_ids"):
        lines += ["", "correlation_id concernés : " + ", ".join(ctx["correlation_ids"])]
    if notif["action"] != "resolved" and a.get("runbook"):
        lines += ["", f"À vérifier : {a['runbook']}"]
    if alert_links(a):
        lines += [""] + [f"{t} : {u}" for t, u in alert_links(a)]
    return "\n".join(lines)


class _WebhookChannel:
    """POST JSON vers une URL secrète, avec reprises sur 429 / 5xx / erreurs réseau."""
    name = "webhook"

    def __init__(self, url: str, timeout_s: float = 10, attempts: int = 3,
                 session: requests.Session | None = None) -> None:
        self._url = url  # secret (signature dans l'URL) : jamais loggé
        self.timeout_s, self.attempts = timeout_s, attempts
        self.session = session or requests.Session()

    def payload(self, notif: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def send(self, notif: dict[str, Any]) -> None:
        last = ""
        for attempt in range(1, self.attempts + 1):
            try:
                resp = self.session.post(self._url, json=self.payload(notif), timeout=self.timeout_s)
                if resp.status_code < 300:  # Teams Workflows répond 202 Accepted
                    return
                last = f"HTTP {resp.status_code} {resp.text[:100]}"
                if resp.status_code < 500 and resp.status_code != 429:
                    break  # 4xx : URL invalide ou révoquée, inutile de réessayer
            except requests.RequestException as exc:
                last = type(exc).__name__
            if attempt < self.attempts:
                time.sleep(attempt)
        raise RuntimeError(f"webhook {self.name} en échec : {last}")


TEAMS_COLOR = {"critical": "Attention", "warning": "Warning", "info": "Accent", "resolved": "Good"}


class TeamsWebhookChannel(_WebhookChannel):
    """Microsoft Teams via l'app **Workflows** (modèle « Publier dans un canal lors de la
    réception d'une requête webhook »). Le flux attend un message contenant une Adaptive Card.

    Les anciens « Incoming Webhooks » (connecteurs Office 365) sont retirés par Microsoft :
    on n'utilise donc pas l'ancien format MessageCard.
    """
    name = "teams"

    def payload(self, notif: dict[str, Any]) -> dict[str, Any]:
        a = notif["alert"]
        ctx = a.get("context") or {}
        resolved = notif["action"] == "resolved"
        color = TEAMS_COLOR["resolved" if resolved else notif["severity"]]
        facts = lambda pairs: {"type": "FactSet", "facts": [  # noqa: E731
            {"title": k, "value": v[:300]} for k, v in pairs]}

        body: list[dict[str, Any]] = [
            {"type": "Container", "style": "attention" if color == "Attention" else
             "warning" if color == "Warning" else "good" if color == "Good" else "accent",
             "bleed": True, "items": [
                 {"type": "TextBlock", "size": "Large", "weight": "Bolder", "wrap": True,
                  "text": f"{TITLE[notif['action']]} · {notif['severity'].upper()} · {a['name']}"},
                 {"type": "TextBlock", "wrap": True, "spacing": "Small", "text": a["message"]},
             ]},
            facts(summary_facts(notif)),
        ]
        if context_facts(a):
            body += [{"type": "TextBlock", "weight": "Bolder", "separator": True, "spacing": "Medium",
                      "text": "Contexte d'exécution"}, facts(context_facts(a))]
        if ctx.get("exception"):
            body += [{"type": "TextBlock", "weight": "Bolder", "separator": True, "text": "Erreur"},
                     {"type": "TextBlock", "wrap": True, "fontType": "Monospace", "color": "Attention",
                      "text": str(ctx["exception"])[:600]}]
        if ctx.get("traceback"):
            body.append({"type": "TextBlock", "wrap": True, "fontType": "Monospace", "isSubtle": True,
                         "size": "Small", "text": str(ctx["traceback"])[-1200:]})
        if ctx.get("correlation_ids"):
            body += [{"type": "TextBlock", "weight": "Bolder", "separator": True,
                      "text": f"Messages concernés ({len(ctx['correlation_ids'])} correlation_id)"},
                     {"type": "TextBlock", "wrap": True, "fontType": "Monospace", "size": "Small",
                      "text": "\n".join(ctx["correlation_ids"])}]
        if not resolved and a.get("runbook"):
            body += [{"type": "TextBlock", "weight": "Bolder", "separator": True, "text": "À vérifier en premier"},
                     {"type": "TextBlock", "wrap": True, "text": a["runbook"]}]
        body.append({"type": "TextBlock", "isSubtle": True, "size": "Small", "wrap": True, "separator": True,
                     "text": f"Empreinte : {a['fingerprint']} · pipeline prix-carburants"})
        card: dict[str, Any] = {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
            "type": "AdaptiveCard", "version": "1.4", "msteams": {"width": "Full"}, "body": body,
        }
        if alert_links(a):
            card["actions"] = [{"type": "Action.OpenUrl", "title": t, "url": u} for t, u in alert_links(a)]
        return {"type": "message", "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive", "contentUrl": None, "content": card}]}


class SlackWebhookChannel(_WebhookChannel):
    """Slack *Incoming Webhook* (POST JSON {"text", "blocks"}), canal optionnel."""
    name = "slack"

    def payload(self, notif: dict[str, Any]) -> dict[str, Any]:
        a = notif["alert"]
        emoji = EMOJI["resolved"] if notif["action"] == "resolved" else EMOJI[notif["severity"]]
        text = format_text(notif)
        fields = [f"*Sévérité*\n{notif['severity']}", f"*Source*\n{notif['source']}"]
        if a.get("value") is not None:
            fields.append(f"*Valeur*\n{a['value']}")
            fields.append(f"*Seuil*\n{a.get('threshold')}")
        blocks: list[dict[str, Any]] = [
            {"type": "header", "text": {"type": "plain_text",
                                        "text": f"{TITLE[notif['action']]} : {a['name']}"[:150]}},
            {"type": "section", "text": {"type": "mrkdwn", "text": f"{emoji} {a['message']}"},
             "fields": [{"type": "mrkdwn", "text": f} for f in fields]},
        ]
        ctx = a.get("context") or {}
        details = [f"*{k}* : `{v[:200]}`" for k, v in context_facts(a)]
        if ctx.get("exception"):
            details.append(f"*Erreur* : `{str(ctx['exception'])[:300]}`")
        if notif["action"] != "resolved" and a.get("runbook"):
            details.append(f"*À vérifier* : {a['runbook']}")
        details += [f"<{u}|{t}>" for t, u in alert_links(a)]
        if details:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(details)}})
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text":
                       f"{notif.get('incident_id')} · {notif['environment']} · {a['fingerprint']} · {notif['ts']}"}]})
        return {"text": text, "blocks": blocks}


class EmailChannel:
    name = "email"

    def __init__(self, cfg: NotifyConfig) -> None:
        self.cfg = cfg

    def send(self, notif: dict[str, Any]) -> None:
        a = notif["alert"]
        msg = EmailMessage()
        state = "RÉSOLU" if notif["action"] == "resolved" else notif["severity"].upper()
        msg["Subject"] = (f"[{state}] {notif.get('incident_id')} fuel-pipeline ({notif['environment']}) : "
                          f"{a['name']} — {a['message']}")[:200]
        msg["From"] = self.cfg.email_from
        msg["To"] = ", ".join(self.cfg.email_to)
        msg.set_content(format_text(notif))
        with smtplib.SMTP(self.cfg.smtp_host, self.cfg.smtp_port, timeout=15) as smtp:
            if self.cfg.smtp_starttls:
                smtp.starttls()
            if self.cfg.smtp_user:
                smtp.login(self.cfg.smtp_user, self.cfg.smtp_password or "")
            smtp.send_message(msg)


class FileChannel:
    """Journal local des notifications (JSONL) : toujours actif, sert d'audit."""
    name = "file"

    def __init__(self, path: Path) -> None:
        self.path = path

    def send(self, notif: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(notif, ensure_ascii=False, default=str) + "\n")


def build_channels(cfg: NotifyConfig = NOTIFY) -> list[Channel]:
    channels: list[Channel] = [FileChannel(cfg.alerts_log_path)]
    if cfg.teams_webhook_url:
        channels.append(TeamsWebhookChannel(cfg.teams_webhook_url))
    if cfg.slack_webhook_url:
        channels.append(SlackWebhookChannel(cfg.slack_webhook_url))
    if cfg.email_to and cfg.smtp_host:
        channels.append(EmailChannel(cfg))
    return channels


# --------------------------------------------------------------------------- notifier
class Notifier:
    def __init__(self, channels: list[Channel] | None = None, cfg: NotifyConfig = NOTIFY,
                 db_path: Path | str = PATHS.db_path) -> None:
        self.cfg = cfg
        self.channels = channels if channels is not None else build_channels(cfg)
        self.db_path = db_path

    # ----------------------------------------------------------------- envoi
    def _silenced(self, now: datetime) -> bool:
        until = _parse(self.cfg.silenced_until)
        return bool(until and now < until)

    def _dispatch(self, action: str, alert: dict[str, Any], severity: str, source: str,
                  now: datetime, first_seen: str | None = None) -> dict[str, str]:
        first_seen = first_seen or _iso(now)
        notif = {"ts": _iso(now), "action": action, "severity": severity, "source": source,
                 "environment": self.cfg.environment, "alert": alert,
                 "incident_id": incident_id(alert["fingerprint"], first_seen),
                 "since": first_seen if action in ("reminder", "escalated", "resolved") else None}
        results = {}
        for ch in self.channels:
            try:
                ch.send(notif)
                results[ch.name] = "ok"
            except Exception as exc:  # noqa: BLE001  un canal ne doit jamais casser le pipeline
                results[ch.name] = f"error: {exc}"[:200]
                log.error("alert_channel_failed", extra={"channel": ch.name, "error": str(exc)[:200],
                                                         "fingerprint": alert["fingerprint"]})
        return results

    @staticmethod
    def _event(conn, now, fp, action, severity, source, message, channels=None) -> None:
        conn.execute(
            "INSERT INTO alert_events (ts, fingerprint, action, severity, source, message, channels) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (_iso(now), fp, action, severity, source, message,
             json.dumps(channels, ensure_ascii=False) if channels is not None else None))

    def process(self, alerts: list[Alert], evaluated: set[str], source: str,
                now: datetime | None = None) -> dict[str, list[str]]:
        """Traite le résultat d'une évaluation. `evaluated` = règles vérifiées par cet
        évaluateur : une alerte active de ces règles, absente de `alerts`, est résolue."""
        now = now or _now()
        silenced = self._silenced(now)
        min_rank = SEVERITY_RANK.get(self.cfg.min_severity, 1)
        cooldown = timedelta(minutes=self.cfg.cooldown_min)
        summary: dict[str, list[str]] = {k: [] for k in
                                         ("fired", "escalated", "reminder", "suppressed", "silenced",
                                          "resolved", "logged")}
        current = {a.fingerprint for a in alerts}

        with storage.connect(self.db_path) as conn:
            for alert in alerts:
                fp, sev = alert.fingerprint, alert.severity
                level = {"critical": 40, "warning": 30}.get(sev, 20)
                log.log(level, "alert", extra={"alert": alert.to_dict(), "alert_source": source})
                if SEVERITY_RANK[sev] < min_rank:
                    self._event(conn, now, fp, "logged", sev, source, alert.message)
                    summary["logged"].append(fp)
                    continue

                st = conn.execute("SELECT * FROM alert_state WHERE fingerprint = ?", (fp,)).fetchone()
                if st is None or st["status"] == "resolved":
                    action = "fired"
                elif SEVERITY_RANK[sev] > SEVERITY_RANK[st["severity"]]:
                    action = "escalated"
                elif st["last_notified"] is None or now - _parse(st["last_notified"]) >= cooldown:
                    action = "reminder"
                else:
                    action = "suppressed"
                if silenced and action != "suppressed":
                    action = "silenced"

                first_seen = _iso(now) if st is None or st["status"] == "resolved" else st["first_seen"]
                channels = None
                if action in ("fired", "escalated", "reminder"):
                    channels = self._dispatch(action, alert.to_dict(), sev, source, now, first_seen)
                notified = action in ("fired", "escalated", "reminder")
                conn.execute(
                    """INSERT INTO alert_state (fingerprint, name, status, severity, source, message, value,
                           first_seen, last_seen, last_notified, notify_count, resolved_at, context)
                       VALUES (?, ?, 'firing', ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
                       ON CONFLICT(fingerprint) DO UPDATE SET status='firing', severity=excluded.severity,
                           source=excluded.source, message=excluded.message, value=excluded.value,
                           first_seen=excluded.first_seen, last_seen=excluded.last_seen,
                           last_notified=COALESCE(excluded.last_notified, alert_state.last_notified),
                           notify_count=CASE WHEN alert_state.status = 'resolved' THEN excluded.notify_count
                                        ELSE alert_state.notify_count + excluded.notify_count END,
                           resolved_at=NULL, context=excluded.context""",
                    (fp, alert.name, sev, source, alert.message, json.dumps(alert.value, default=str),
                     first_seen, _iso(now), _iso(now) if notified else None, 1 if notified else 0,
                     json.dumps(alert.context, ensure_ascii=False, default=str)))
                self._event(conn, now, fp, action, sev, source, alert.message, channels)
                summary[action].append(fp)
                if action == "suppressed":
                    log.info("alert_deduplicated", extra={"fingerprint": fp, "cooldown_min": self.cfg.cooldown_min})

            # Résolution : alertes actives levées par CET évaluateur, sur une règle qu'il
            # vient de vérifier, et qui ne sont plus présentes.
            firing = conn.execute(
                "SELECT * FROM alert_state WHERE status = 'firing' AND source = ?", (source,)).fetchall()
            for st in firing:
                if st["name"] not in evaluated or st["fingerprint"] in current:
                    continue
                summary["resolved"].append(self._resolve(conn, st, source, now, silenced))
        if any(summary[k] for k in ("fired", "escalated", "reminder", "resolved")):
            log.info("alerts_processed", extra={"alert_source": source,
                                                "summary": {k: v for k, v in summary.items() if v}})
        return summary

    def _resolve(self, conn, st, source: str, now: datetime, silenced: bool) -> str:
        fp = st["fingerprint"]
        conn.execute("UPDATE alert_state SET status='resolved', resolved_at=? WHERE fingerprint=?",
                     (_iso(now), fp))
        channels = None
        # On ne prévient de la résolution que si l'alerte avait été notifiée.
        if not silenced and st["last_notified"] is not None:
            minutes = round((now - _parse(st["first_seen"])).total_seconds() / 60)
            context = json.loads(st["context"]) if st["context"] else {}
            context.pop("traceback", None)
            context.pop("correlation_ids", None)
            alert = {"name": st["name"], "fingerprint": fp, "message":
                     f"retour à la normale après {minutes} min — c'était : {st['message']}",
                     "value": None, "threshold": None, "context": context, "runbook": None}
            channels = self._dispatch("resolved", alert, st["severity"], source, now, st["first_seen"])
        self._event(conn, now, fp, "resolved", st["severity"], source, st["message"], channels)
        log.info("alert_resolved", extra={"fingerprint": fp, "alert_source": source})
        return fp

    def resolve_prefix(self, prefix: str, source: str, now: datetime | None = None) -> list[str]:
        """Résout toutes les alertes actives dont l'empreinte commence par `prefix`
        (ex. `task_failed:fuel_prices_ingestion.` quand le DAG réussit à nouveau)."""
        now = now or _now()
        with storage.connect(self.db_path) as conn:
            rows = conn.execute("SELECT * FROM alert_state WHERE status='firing' AND fingerprint LIKE ?",
                                (prefix.replace("%", r"\%") + "%",)).fetchall()
            return [self._resolve(conn, st, source, now, self._silenced(now)) for st in rows]

    def send_test(self) -> dict[str, str]:
        alert = Alert("test", "warning", "message de test : la configuration des canaux fonctionne").to_dict()
        return self._dispatch("test", alert, "warning", "cli", _now())
