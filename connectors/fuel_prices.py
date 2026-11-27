"""Connecteur spécifique : prix des carburants en France (flux instantané v2).

Source : https://data.economie.gouv.fr/explore/dataset/prix-des-carburants-en-france-flux-instantane-v2
- une ligne = une station-service, avec le dernier prix connu de chaque carburant
  (colonnes `<carburant>_prix` / `<carburant>_maj`) ;
- le flux est rafraîchi toutes les ~10 minutes par le Ministère de l'Économie.

Extraction incrémentale : on ne demande que les stations dont AU MOINS un prix a été
mis à jour dans la fenêtre [start, end[ (filtre `where` sur les colonnes *_maj).
La fenêtre est fournie par l'orchestrateur (intervalle de données Airflow) : une même
fenêtre rejouée renvoie les mêmes données -> exécution répétable.

Sortie : des messages "bruts" structurés (enveloppe + payload source intact), prêts à
être publiés dans Kafka. La normalisation/validation est faite plus loin (étape 5).
"""
from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

from connectors.http_client import RestApiClient
from connectors.opendatasoft import OpenDataSoftConnector
from pipeline.config import API, ApiConfig

FUEL_COLUMNS = ("gazole", "sp95", "sp98", "e10", "e85", "gplc")
SCHEMA_VERSION = 1


def _iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_where(departments: list[str], start: datetime, end: datetime) -> str:
    deps = ", ".join(f'"{d}"' for d in departments)
    s, e = _iso_z(start), _iso_z(end)
    updated = " or ".join(
        f"({c}_maj >= date'{s}' and {c}_maj < date'{e}')" for c in FUEL_COLUMNS
    )
    return f"code_departement in ({deps}) and ({updated})"


class FuelPricesConnector:
    """Extrait les stations mises à jour sur une fenêtre et les emballe en messages."""

    def __init__(self, config: ApiConfig = API, client: RestApiClient | None = None) -> None:
        self.config = config
        self.client = client or RestApiClient(
            config.base_url,
            api_key=config.api_key,
            timeout_s=config.timeout_s,
            max_retries=config.max_retries,
            backoff_base_s=config.backoff_base_s,
        )
        self.ods = OpenDataSoftConnector(self.client, config.dataset, config.page_size)

    @property
    def source_name(self) -> str:
        host = self.config.base_url.split("//")[-1].split("/")[0]
        return f"{host}/{self.config.dataset}"

    def extract(
        self, start: datetime, end: datetime, run_id: str
    ) -> Iterator[dict[str, Any]]:
        where = build_where(self.config.departments, start, end)
        for _page, records, _total in self.ods.iter_pages(where=where, order_by="id"):
            extracted_at = _iso_z(datetime.now(timezone.utc))
            for record in records:
                yield self.to_message(record, run_id, extracted_at, start, end)

    def to_message(
        self, record: dict[str, Any], run_id: str, extracted_at: str,
        start: datetime, end: datetime,
    ) -> dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "source": self.source_name,
            # Identifiant de corrélation : suit ce message de l'API jusqu'à la base / DLQ.
            "correlation_id": str(uuid.uuid4()),
            "run_id": run_id,
            "extracted_at": extracted_at,
            "window": {"start": _iso_z(start), "end": _iso_z(end)},
            "station_id": record.get("id"),
            "payload": record,
        }
