"""Normalisation : message brut (1 station) -> N observations de prix (1 par carburant).

Règles de normalisation :
- `fuel_type`     : nom de colonne -> code canonique en majuscules (GAZOLE, SP95, ...) ;
- `price_eur`     : float arrondi à 3 décimales ; les prix exprimés en millièmes
                    d'euro (ancien format du flux, ex. 1859 pour 1.859 €) sont convertis ;
- dates           : converties en UTC, format ISO-8601 `YYYY-MM-DDTHH:MM:SSZ` ;
- `postal_code`   : chaîne de 5 caractères (complétée à gauche par des zéros) ;
- `city`/`address`: espaces superflus supprimés, villes en MAJUSCULES remises en casse titre ;
- `station_id`    : entier ;
- `event_id`      : empreinte déterministe servant à la déduplication.

La normalisation ne "répare" pas une donnée fausse : elle harmonise les formats.
Une valeur absurde (prix négatif...) reste telle quelle et sera rejetée par le contrat.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any

FUEL_COLUMNS = {
    "gazole": "GAZOLE", "sp95": "SP95", "sp98": "SP98",
    "e10": "E10", "e85": "E85", "gplc": "GPLC",
}


class NormalizationError(ValueError):
    """Message brut inexploitable (structure inattendue)."""


def to_utc_iso(value: Any) -> str | None:
    if value in (None, ""):
        return None
    text = str(value).strip().replace(" ", "T", 1)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_price(value: Any) -> Any:
    if value is None:
        return None
    try:
        price = float(value)
    except (TypeError, ValueError):
        return value  # laissé tel quel -> rejeté par le contrat (type number)
    if price > 100:  # ancien format en millièmes d'euro
        price = price / 1000
    return round(price, 3)


def normalize_text(value: Any) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split())
    if text.isupper():
        text = text.title()
    return text or None


def normalize_postal_code(value: Any) -> Any:
    if value is None:
        return None
    text = str(value).strip()
    return text.zfill(5) if text.isdigit() and len(text) < 5 else text


def normalize_station_id(value: Any) -> Any:
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return value


def compute_event_id(station_id: Any, fuel_type: str, updated_at: Any, price: Any) -> str:
    price_txt = f"{price:.3f}" if isinstance(price, (int, float)) else str(price)
    raw = f"{station_id}|{fuel_type}|{updated_at}|{price_txt}"
    return hashlib.sha256(raw.encode()).hexdigest()


def flatten_raw_message(raw: dict[str, Any]) -> list[dict[str, Any]]:
    """Transforme un message brut en observations normalisées (non encore validées)."""
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        raise NormalizationError("champ 'payload' absent ou non objet")

    geom = payload.get("geom") or {}
    station_id = normalize_station_id(payload.get("id"))
    common = {
        "correlation_id": raw.get("correlation_id"),
        "run_id": raw.get("run_id"),
        "source": raw.get("source"),
        "schema_version": raw.get("schema_version"),
        "station_id": station_id,
        "postal_code": normalize_postal_code(payload.get("cp")),
        "city": normalize_text(payload.get("ville")),
        "address": normalize_text(payload.get("adresse")),
        "department_code": (str(payload["code_departement"]).zfill(2)
                            if payload.get("code_departement") is not None else None),
        "latitude": geom.get("lat"),
        "longitude": geom.get("lon"),
        "extracted_at": to_utc_iso(raw.get("extracted_at")),
    }

    observations = []
    for column, fuel_type in FUEL_COLUMNS.items():
        price = normalize_price(payload.get(f"{column}_prix"))
        if price is None:
            continue  # carburant non distribué par la station : pas d'observation
        try:
            updated_at = to_utc_iso(payload.get(f"{column}_maj"))
        except ValueError:
            updated_at = payload.get(f"{column}_maj")  # rejeté par le contrat
        obs = {
            "event_id": compute_event_id(station_id, fuel_type, updated_at, price),
            **common,
            "fuel_type": fuel_type,
            "price_eur": price,
            "price_updated_at": updated_at,
        }
        observations.append(obs)
    return observations
