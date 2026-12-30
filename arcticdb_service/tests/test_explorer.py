"""Check the read-only Explorer routes and their requests to the database service."""

from unittest.mock import Mock

import pytest
import requests
from fastapi.testclient import TestClient

from arctic_service import explorer
from arctic_service.arctic_client import ArcticClient


@pytest.fixture
def browser(monkeypatch):
    db = ArcticClient(local=True)
    db.session.request = Mock()
    monkeypatch.setattr(explorer, "client", lambda: db)
    with TestClient(explorer.app) as app:
        yield app, db.session.request


def test_explorer_catalog_and_pages(browser):
    app, request = browser
    assert "ArcticDB Explorer" in app.get("/").text
    assert app.get("/health").status_code == 200
    response = request.return_value
    response.is_redirect = False
    response.json.return_value = {"libraries": ["market_demo"]}
    assert app.get("/catalog").json() == ["market_demo"]
    response.json.return_value = ["NORTH"]
    assert app.get("/catalog/market_demo").json() == ["NORTH"]

    path = "/catalog/market_demo/NORTH"
    response.json.return_value = {"version": 2, "rows": [], "total": 1234, "page_size": 1000}
    assert app.get(path).json() == response.json.return_value
    assert request.call_args.kwargs["params"] == {"version": None, "page": 0}
    assert app.get(path + "?version=0&page=1").status_code == 200
    assert request.call_args.kwargs["params"] == {"version": 0, "page": 1}
    assert request.call_args.args[0] == "GET"
    assert app.post(path).status_code == 405


def test_explorer_failures(browser):
    app, request = browser
    path = "/catalog/market_demo/NORTH"
    assert app.get("/catalog/invalid!").status_code == 422
    assert app.get(path + "?page=-1").status_code == 422
    request.assert_not_called()
    request.side_effect = requests.HTTPError(response=Mock(status_code=404))
    assert app.get(path + "?version=42").status_code == 404
    request.side_effect = requests.ConnectionError("internal details")
    result = app.get(path)
    assert result.status_code == 502
    assert "internal details" not in result.text
