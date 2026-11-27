"""Validation des observations contre le contrat de données (JSON Schema) + règles métier.

`validate_observation` renvoie la liste des erreurs (vide = valide). Chaque erreur est
un dict {"field", "rule", "message"} : c'est ce qui est envoyé dans la DLQ.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from pipeline.config import PATHS

# Tolérance pour les horloges des stations légèrement en avance.
MAX_FUTURE_SKEW = timedelta(minutes=15)


@lru_cache(maxsize=4)
def load_validator(schema_path: str | Path = PATHS.schema_path) -> Draft202012Validator:
    schema = json.loads(Path(schema_path).read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def _business_rules(obs: dict[str, Any], now: datetime) -> list[dict[str, str]]:
    errors = []
    updated = obs.get("price_updated_at")
    if isinstance(updated, str):
        try:
            dt = datetime.strptime(updated, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        except ValueError:
            pass  # format déjà signalé par le schéma
        else:
            if dt > now + MAX_FUTURE_SKEW:
                errors.append({
                    "field": "price_updated_at",
                    "rule": "not_in_future",
                    "message": f"date de mise à jour dans le futur : {updated}",
                })
    return errors


def validate_observation(obs: dict[str, Any], now: datetime | None = None) -> list[dict[str, str]]:
    validator = load_validator()
    errors = [
        {
            "field": ".".join(str(p) for p in err.absolute_path) or "(racine)",
            "rule": str(err.validator),
            "message": err.message,
        }
        for err in sorted(validator.iter_errors(obs), key=lambda e: list(e.absolute_path))
    ]
    errors += _business_rules(obs, now or datetime.now(timezone.utc))
    return errors
