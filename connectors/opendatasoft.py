"""Connecteur réutilisable pour n'importe quel jeu de données OpenDataSoft (Explore API v2.1).

Beaucoup de portails open data français utilisent OpenDataSoft (data.economie.gouv.fr,
opendata.paris.fr, data.iledefrance-mobilites.fr, ...) : ce connecteur fonctionne pour
tous, seul le `dataset` et la clause `where` changent.

Pagination : par `offset`/`limit` (limit <= 100), triée par une colonne stable
(`order_by`) pour ne pas sauter/dupliquer de lignes entre deux pages.
Contrainte de l'API : offset + limit <= 10 000. Au-delà, il faut découper la requête
(ex. par département ou par fenêtre de temps) : on lève une erreur explicite.
"""
from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from connectors.http_client import RestApiClient, SourceRequestError
from pipeline.logging_utils import get_logger

log = get_logger(__name__)

ODS_MAX_PAGE_SIZE = 100
ODS_MAX_WINDOW = 10_000


class OpenDataSoftConnector:
    def __init__(self, client: RestApiClient, dataset: str, page_size: int = 100) -> None:
        if not 1 <= page_size <= ODS_MAX_PAGE_SIZE:
            raise ValueError(f"page_size doit être entre 1 et {ODS_MAX_PAGE_SIZE}")
        self.client = client
        self.dataset = dataset
        self.page_size = page_size

    @property
    def records_path(self) -> str:
        return f"catalog/datasets/{self.dataset}/records"

    def count(self, where: str | None = None) -> int:
        params = {"limit": 0}
        if where:
            params["where"] = where
        return int(self.client.get_json(self.records_path, params).get("total_count", 0))

    def iter_pages(
        self,
        where: str | None = None,
        order_by: str = "id",
        select: str | None = None,
    ) -> Iterator[tuple[int, list[dict[str, Any]], int]]:
        """Itère sur les pages : (numéro de page, enregistrements, total annoncé)."""
        offset, page = 0, 0
        total: int | None = None
        while True:
            params: dict[str, Any] = {"limit": self.page_size, "offset": offset, "order_by": order_by}
            if where:
                params["where"] = where
            if select:
                params["select"] = select
            body = self.client.get_json(self.records_path, params)
            total = int(body.get("total_count", 0)) if total is None else total
            if total > ODS_MAX_WINDOW:
                raise SourceRequestError(
                    f"{total} enregistrements > {ODS_MAX_WINDOW} (limite OpenDataSoft) : "
                    "réduire le périmètre (départements) ou la fenêtre de temps"
                )
            results = body.get("results", [])
            page += 1
            log.info(
                "page_fetched",
                extra={"dataset": self.dataset, "page": page, "offset": offset,
                       "records": len(results), "total_count": total},
            )
            if results:
                yield page, results, total
            offset += len(results)
            if not results or offset >= total:
                return
