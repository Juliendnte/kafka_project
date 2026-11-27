"""Injection de pannes pour tester les scénarios d'erreur (démo / tests).

1. `OutageAdapter` : simule une API indisponible (HTTP 503) -> teste les reprises du
   connecteur puis les retries Airflow.
2. `corrupt_messages` : abîme une partie des messages bruts (prix négatif, code postal
   invalide, carburant inconnu, champ manquant...) -> teste la validation et la DLQ.

Rien n'est activé par défaut : il faut le demander explicitement (paramètres du DAG
`simulate_api_outage` / `inject_invalid_ratio`, ou options des scripts).
"""
from __future__ import annotations

import copy
import random
from typing import Any

import requests
from requests.adapters import BaseAdapter


class OutageAdapter(BaseAdapter):
    """Adapter `requests` qui répond toujours 503 Service Unavailable."""

    def send(self, request, **kwargs):  # noqa: ANN001
        resp = requests.Response()
        resp.status_code = 503
        resp.url = request.url
        resp.request = request
        resp._content = b'{"error": "simulated outage"}'
        return resp

    def close(self) -> None:
        pass


def install_outage(session: requests.Session) -> None:
    session.mount("https://", OutageAdapter())
    session.mount("http://", OutageAdapter())


def _negative_price(p: dict) -> str:
    p["gazole_prix"] = -1.5
    p["gazole_maj"] = p.get("gazole_maj") or "2026-01-01T00:00:00+00:00"
    return "negative_price"


def _bad_postal_code(p: dict) -> str:
    p["cp"] = "ABC"
    return "bad_postal_code"


def _missing_station_id(p: dict) -> str:
    p.pop("id", None)
    return "missing_station_id"


def _absurd_price(p: dict) -> str:
    p["sp98_prix"] = 42.0
    p["sp98_maj"] = p.get("sp98_maj") or "2026-01-01T00:00:00+00:00"
    return "absurd_price"


def _future_date(p: dict) -> str:
    p["e10_maj"] = "2099-01-01T00:00:00+00:00"
    p["e10_prix"] = p.get("e10_prix") or 1.8
    return "future_update_date"


CORRUPTIONS = [_negative_price, _bad_postal_code, _missing_station_id, _absurd_price, _future_date]


def corrupt_messages(
    messages: list[dict[str, Any]], ratio: float, seed: int = 42
) -> tuple[list[dict[str, Any]], int]:
    """Retourne (messages, nb corrompus). Les messages corrompus sont marqués `_fault`."""
    if ratio <= 0 or not messages:
        return messages, 0
    rng = random.Random(seed)
    n = max(1, int(len(messages) * ratio))
    out = list(messages)
    for i, idx in enumerate(rng.sample(range(len(out)), n)):
        msg = copy.deepcopy(out[idx])
        msg["_fault"] = CORRUPTIONS[i % len(CORRUPTIONS)](msg["payload"])
        out[idx] = msg
    return out, n
