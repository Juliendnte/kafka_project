"""Logs structurés JSON + contexte (run_id, stage) propagé automatiquement.

Chaque ligne de log est un objet JSON sur une ligne : facile à filtrer (`jq`),
à indexer (ELK, Loki) et à corréler grâce aux champs `run_id` et `correlation_id`.

Usage :
    log = get_logger(__name__)
    log.info("page_fetched", extra={"page": 2, "records": 100})
"""
from __future__ import annotations

import contextvars
import json
import logging
import sys
from datetime import datetime, timezone

_run_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("run_id", default=None)
_stage: contextvars.ContextVar[str | None] = contextvars.ContextVar("stage", default=None)

# Attributs standards d'un LogRecord : tout le reste vient de `extra=` et est sérialisé.
_STD_ATTRS = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


def set_context(run_id: str | None = None, stage: str | None = None) -> None:
    if run_id is not None:
        _run_id.set(run_id)
    if stage is not None:
        _stage.set(stage)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
            "run_id": _run_id.get(),
            "stage": _stage.get(),
        }
        for key, value in record.__dict__.items():
            if key not in _STD_ATTRS and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


_HANDLER_NAME = "fuel_pipeline_json"


class _StdoutHandler(logging.StreamHandler):
    """Résout `sys.stdout` à chaque écriture (Airflow le redirige vers le log de tâche)."""

    def __init__(self) -> None:
        super().__init__(sys.stdout)

    @property
    def stream(self):  # type: ignore[override]
        return sys.stdout

    @stream.setter
    def stream(self, _value) -> None:
        pass


def get_logger(name: str) -> logging.Logger:
    """Logger dont la sortie (stdout) est en JSON. Idempotent."""
    root = logging.getLogger("fuel")
    if not any(h.get_name() == _HANDLER_NAME for h in root.handlers):
        handler = _StdoutHandler()
        handler.set_name(_HANDLER_NAME)
        handler.setFormatter(JsonFormatter())
        root.addHandler(handler)
        root.setLevel(logging.INFO)
        # Airflow capture stdout dans le log de la tâche : pas besoin de propager
        # (évite les lignes en double).
        root.propagate = False
    short = name.split(".")[-1]
    return logging.getLogger(f"fuel.{short}")
