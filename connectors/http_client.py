"""Client HTTP générique et réutilisable : authentification, timeouts, reprises.

Politique de reprise :
- erreurs réseau (timeout, connexion refusée) et HTTP 429 / 5xx  -> reprise ;
- backoff exponentiel avec jitter ; l'en-tête `Retry-After` est respecté s'il existe ;
- erreurs HTTP 4xx (hors 429) -> PAS de reprise (requête invalide : reprendre ne sert à rien).
Après `max_retries` reprises, une `SourceUnavailableError` est levée : c'est alors
Airflow (retries de la tâche) qui prend le relais à plus grande échelle de temps.
"""
from __future__ import annotations

import random
import time
from typing import Any

import requests

from pipeline.logging_utils import get_logger

log = get_logger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class SourceError(Exception):
    """Erreur générique côté source."""


class SourceUnavailableError(SourceError):
    """La source est indisponible après toutes les reprises (erreur transitoire)."""


class SourceRequestError(SourceError):
    """La requête est refusée par la source (erreur permanente, 4xx)."""


class RestApiClient:
    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        auth_scheme: str = "Apikey",
        timeout_s: float = 20,
        max_retries: int = 4,
        backoff_base_s: float = 1.0,
        backoff_max_s: float = 30.0,
        session: requests.Session | None = None,
        user_agent: str = "fuel-prices-pipeline/1.0 (projet pedagogique)",
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.backoff_base_s = backoff_base_s
        self.backoff_max_s = backoff_max_s
        self.session = session or requests.Session()
        self.session.headers.update({"Accept": "application/json", "User-Agent": user_agent})
        if api_key:
            # Le secret n'est jamais loggé ; il vient de l'environnement (.env).
            self.session.headers["Authorization"] = f"{auth_scheme} {api_key}"
        self.stats = {"requests": 0, "retries": 0}

    def _sleep_before_retry(self, attempt: int, retry_after: str | None) -> float:
        if retry_after and retry_after.isdigit():
            delay = float(retry_after)
        else:
            delay = min(self.backoff_max_s, self.backoff_base_s * 2 ** (attempt - 1))
            delay += random.uniform(0, delay / 2)  # jitter : évite les rafales synchronisées
        time.sleep(delay)
        return delay

    def get_json(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        last_error: str = ""
        for attempt in range(1, self.max_retries + 2):  # 1 essai + max_retries reprises
            self.stats["requests"] += 1
            retry_after = None
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout_s)
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            else:
                if resp.status_code == 200:
                    try:
                        return resp.json()
                    except ValueError as exc:  # réponse non JSON (proxy, page d'erreur...)
                        last_error = f"invalid JSON body: {exc}"
                elif resp.status_code in RETRYABLE_STATUS:
                    retry_after = resp.headers.get("Retry-After")
                    last_error = f"HTTP {resp.status_code}"
                else:
                    log.error(
                        "source_request_rejected",
                        extra={"url": url, "status": resp.status_code, "body": resp.text[:300]},
                    )
                    raise SourceRequestError(f"HTTP {resp.status_code} on {url}: {resp.text[:300]}")

            if attempt > self.max_retries:
                break
            self.stats["retries"] += 1
            delay = self._sleep_before_retry(attempt, retry_after)
            log.warning(
                "source_request_retry",
                extra={"url": url, "attempt": attempt, "error": last_error, "sleep_s": round(delay, 2)},
            )

        log.error("source_unavailable", extra={"url": url, "error": last_error, "attempts": attempt})
        raise SourceUnavailableError(f"{url} indisponible après {attempt} essais : {last_error}")
