"""Exercise the real ArcticDB library and S3 gateway without cloud credentials."""

from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from arctic_service.arctic_client import ArcticClient
from arctic_service.service import make_app, storage


@pytest.fixture
def api(tmp_path):
    with (
        storage("sample-data", str(tmp_path)) as (db, gateway),
        TestClient(make_app(db, "owner", gateway)) as client,
    ):
        yield client


def test_access(api):
    assert api.get("/health").text.strip() == "OK"
    assert api.get("/").status_code == 403
    for identity in ('{"name":"other"}', "invalid", "null"):
        api.headers["X-Datatailr-User"] = identity
        assert api.get("/libraries/market_demo").status_code == 403
        assert api.post("/libraries/demo/example", json={"rows": []}).status_code == 403


def test_sample_and_intervals(api):
    api.headers["X-Datatailr-User"] = '{"name":"owner"}'
    assert api.get("/").json()["libraries"] == ["market_demo"]
    assert api.get("/libraries/market_demo").json() == ["NORTH"]
    url = "/libraries/market_demo/NORTH"
    first = api.get(url, params={"version": 0}).json()
    latest = api.get(url).json()
    assert latest["version"] == 1
    assert len(latest["rows"]) == 90
    assert first["rows"] == latest["rows"][:60]
    bounds = {"start": "2025-01-02", "end": "2025-01-03"}
    assert api.get(url, params=bounds).json()["rows"] == first["rows"][:2]
    assert api.get(url, params={"version": 200}).status_code == 404
    assert api.get(url, params={"start": "invalid"}).status_code == 422


def test_two_writes_survive_restart(tmp_path):
    url = "/libraries/options/DEMO"
    rows = [{"ts": "2025-02-01T00:00:00Z", "strike": k} for k in (70, 75)]
    extra = [{"ts": "2025-02-02T00:00:00Z", "strike": 80}]
    with (
        storage("persist", str(tmp_path)) as (db, gateway),
        TestClient(make_app(db, None, gateway)) as api,
    ):
        assert api.post(url, json={"rows": extra + rows}).status_code == 422
        assert api.post(url, json={"rows": rows}).json()["version"] == 0
        assert api.post(url, json={"rows": rows}).status_code == 409
        assert api.post(url + "?mode=append", json={"rows": rows}).status_code == 409
        assert api.post(url + "?mode=append", json={"rows": extra}).json()["version"] == 1
    with (
        storage("persist", str(tmp_path)) as (db, gateway),
        TestClient(make_app(db, None, gateway)) as api,
    ):
        assert [r["strike"] for r in api.get(url).json()["rows"]] == [70, 75, 80]
        assert len(api.get(url + "?version=0").json()["rows"]) == 2
        assert api.get("/libraries/market_demo/NORTH").json()["version"] == 1


def test_internal_client(monkeypatch):
    monkeypatch.setenv("DATATAILR_JOB_NAME", "example")
    monkeypatch.setenv("ARCTIC_SERVICE", "arcticdb-42")
    client = ArcticClient()
    assert client.url == "http://arcticdb-42/"
    assert client.session.headers["Connection"] == "close"
    client.session.request = Mock()
    with pytest.raises(ValueError):
        client.read("../invalid", "DEMO")
    client.session.request.assert_not_called()


def test_pages_are_bounded_and_versioned(api):
    api.headers["X-Datatailr-User"] = '{"name":"owner"}'
    url = "/libraries/market_demo/LARGE"
    # Repeated timestamps at page boundaries must not skip or duplicate rows.
    rows = [{"ts": "2025-01-01T00:00:00+00:00", "value": i} for i in range(2001)]
    assert api.post(url, json={"rows": rows}).status_code == 200
    latest = api.get(url, params={"page": 0}).json()
    assert latest["total"] == 2001
    assert latest["page_size"] == 1000
    assert latest["rows"] == rows[-1000:]

    extra = [{"ts": "2025-01-02T00:00:00+00:00", "value": 2001}]
    assert api.post(url + "?mode=append", json={"rows": extra}).status_code == 200
    assert api.get(url + "?page=0").json()["total"] == 2002
    assert api.get(url + "?page=1&version=0").json()["rows"] == rows[1:1001]
    assert api.get(url + "?page=2&version=0").json()["rows"] == rows[:1]
    assert api.get(url + "?page=3").status_code == 404
    assert api.get(url + "?page=0&version=100").status_code == 404
    assert api.get(url + "?page=-1").status_code == 422
    assert api.get(url + "?page=0&start=2025-01-01").status_code == 422
    assert api.get(url).json()["rows"] == rows + extra


def test_all_write_modes_enforce_request_limit(api):
    from arctic_service.arctic_client import MAX_WRITE_ROWS

    api.headers["X-Datatailr-User"] = '{"name":"owner"}'
    for mode in ("create", "append", "replace"):
        response = api.post(
            "/libraries/quotes/A",
            params={"mode": mode},
            json={"rows": [{"ts": "2025-01-01T00:00:00Z", "n": 1}] * (MAX_WRITE_ROWS + 1)},
        )
        assert response.status_code == 422
        assert response.json()["detail"][0]["type"] == "too_long"
