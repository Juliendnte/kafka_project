import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def api_page() -> dict:
    return json.loads((FIXTURES / "api_page.json").read_text(encoding="utf-8"))


@pytest.fixture
def raw_message(api_page) -> dict:
    """Message brut tel que produit par le connecteur, pour une station réelle."""
    return {
        "schema_version": 1,
        "source": "data.economie.gouv.fr/prix-des-carburants-en-france-flux-instantane-v2",
        "correlation_id": "0b8f2f9e-1c7a-4d3e-9a51-2f1f0f6c9b11",
        "run_id": "test_run",
        "extracted_at": "2026-11-27T12:00:00Z",
        "window": {"start": "2026-11-27T10:00:00Z", "end": "2026-11-27T12:00:00Z"},
        "station_id": api_page["results"][0]["id"],
        "payload": api_page["results"][0],
    }
