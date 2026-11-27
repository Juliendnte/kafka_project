"""Valide et normalise les événements selon validation/schemas/schema.json."""
import json
from pathlib import Path

SCHEMA = json.loads((Path(__file__).parent / "schemas" / "schema.json").read_text(encoding="utf-8"))


def _normalize(event: dict) -> dict:
    """Les CSV donnent des chaînes : on convertit selon le schéma."""
    out = {}
    for key, value in event.items():
        typ = SCHEMA["properties"].get(key, {}).get("type")
        try:
            if typ == "integer":
                value = int(value)
            elif typ == "number":
                value = float(value)
            elif typ == "string":
                value = str(value).strip()
        except (TypeError, ValueError):
            pass  # laissé tel quel -> sera rejeté par la validation
        out[key] = value
    return out


def _errors(event: dict) -> list[str]:
    errors = [f"champ manquant: {k}" for k in SCHEMA["required"] if k not in event]
    py_types = {"string": str, "integer": int, "number": (int, float)}
    for key, rules in SCHEMA["properties"].items():
        if key not in event:
            continue
        v = event[key]
        if not isinstance(v, py_types[rules["type"]]) or isinstance(v, bool):
            errors.append(f"{key}: type attendu {rules['type']}")
            continue
        if "minimum" in rules and v < rules["minimum"]:
            errors.append(f"{key}: doit être >= {rules['minimum']}")
        if "minLength" in rules and len(v) < rules["minLength"]:
            errors.append(f"{key}: vide")
    return errors


def validate_events(events: list[dict]) -> tuple[list[dict], list[dict]]:
    """Retourne (valides, rejetés). Les rejetés contiennent la raison."""
    valid, rejected = [], []
    for event in events:
        e = _normalize(event)
        errs = _errors(e)
        if errs:
            rejected.append({"event": event, "errors": errs})
        else:
            valid.append(e)
    return valid, rejected
