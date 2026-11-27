"""Connecteur : reprises, erreurs non reprises, pagination, extraction incrémentale."""
from datetime import datetime, timezone

import pytest
import requests

from connectors.fault_injection import install_outage
from connectors.fuel_prices import FuelPricesConnector, build_where
from connectors.http_client import RestApiClient, SourceRequestError, SourceUnavailableError
from connectors.opendatasoft import OpenDataSoftConnector
from pipeline.config import ApiConfig


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None):
        self.status_code, self._body, self.headers, self.text = status, body or {}, {}, str(body)

    def json(self):
        return self._body


class FakeSession(requests.Session):
    """Session qui renvoie une suite de réponses prédéfinies."""

    def __init__(self, responses):
        super().__init__()
        self.responses, self.calls = list(responses), []

    def get(self, url, params=None, timeout=None):  # noqa: ARG002
        self.calls.append(params)
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def client(session, retries=3):
    return RestApiClient("https://x", session=session, max_retries=retries, backoff_base_s=0)


def test_retry_on_transient_errors_then_success():
    s = FakeSession([FakeResponse(503), requests.Timeout("lent"), FakeResponse(429),
                     FakeResponse(200, {"ok": 1})])
    c = client(s)
    assert c.get_json("p") == {"ok": 1}
    assert c.stats == {"requests": 4, "retries": 3}


def test_gives_up_after_max_retries():
    c = client(FakeSession([FakeResponse(503)] * 3), retries=2)
    with pytest.raises(SourceUnavailableError):
        c.get_json("p")


def test_no_retry_on_client_error():
    s = FakeSession([FakeResponse(400, {"message": "bad where"})])
    with pytest.raises(SourceRequestError):
        client(s).get_json("p")
    assert len(s.calls) == 1


def test_api_key_sent_in_header():
    c = RestApiClient("https://x", api_key="secret", session=requests.Session())
    assert c.session.headers["Authorization"] == "Apikey secret"


def test_pagination_reads_all_pages():
    pages = [FakeResponse(200, {"total_count": 5, "results": [{"id": i} for i in range(2)]}),
             FakeResponse(200, {"total_count": 5, "results": [{"id": i} for i in range(2, 4)]}),
             FakeResponse(200, {"total_count": 5, "results": [{"id": 4}]})]
    s = FakeSession(pages)
    ods = OpenDataSoftConnector(client(s), "ds", page_size=2)
    ids = [r["id"] for _, recs, _ in ods.iter_pages() for r in recs]
    assert ids == [0, 1, 2, 3, 4]
    assert [c["offset"] for c in s.calls] == [0, 2, 4]


def test_pagination_refuses_more_than_10000():
    s = FakeSession([FakeResponse(200, {"total_count": 20000, "results": [{"id": 1}]})])
    with pytest.raises(SourceRequestError):
        list(OpenDataSoftConnector(client(s), "ds").iter_pages())


def test_incremental_where_clause():
    w = build_where(["13", "84"], datetime(2026, 11, 27, 10, tzinfo=timezone.utc),
                    datetime(2026, 11, 27, 12, tzinfo=timezone.utc))
    assert 'code_departement in ("13", "84")' in w
    assert "gazole_maj >= date'2026-11-27T10:00:00Z' and gazole_maj < date'2026-11-27T12:00:00Z'" in w


def test_messages_are_structured(api_page):
    s = FakeSession([FakeResponse(200, api_page | {"total_count": 3})])
    conn = FuelPricesConnector(ApiConfig(), client=client(s))
    msgs = list(conn.extract(datetime(2026, 11, 1, tzinfo=timezone.utc),
                             datetime(2026, 11, 2, tzinfo=timezone.utc), "run1"))
    assert len(msgs) == 3
    m = msgs[0]
    assert {"correlation_id", "run_id", "source", "extracted_at", "window", "station_id", "payload"} <= set(m)
    assert m["station_id"] == api_page["results"][0]["id"]
    assert len({x["correlation_id"] for x in msgs}) == 3  # un identifiant par message


def test_simulated_outage_raises_after_retries():
    c = RestApiClient("https://example.invalid", max_retries=1, backoff_base_s=0)
    install_outage(c.session)
    with pytest.raises(SourceUnavailableError):
        c.get_json("records")
    assert c.stats == {"requests": 2, "retries": 1}
