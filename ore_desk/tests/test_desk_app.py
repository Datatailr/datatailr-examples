import json
import subprocess
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from ore_desk.common.store import LocalStore
from ore_desk.desk_app import client as pricing
from ore_desk.desk_app.app import RunRefused, create_app

CALL = dict(product="option", commodity="NYMEX:NG", quantity=500000, option_type="call", position="long", strike=3.5, expiry="2026-04-19")
RUN = {
    "run_time": "20250210T220000Z", "market_date": "2025-02-10", "total": 5.0,
    "trades": [{"trade_id": "NG-OPT-01", "product": "option", "commodity": "NYMEX:NG", "price": 5.0}],
    "sensitivities": [], "stress": [],
}


@pytest.fixture
def store(tmp_path):
    return LocalStore(tmp_path)


@pytest.fixture
def started():
    return []


@pytest.fixture
def web(store, started, monkeypatch):
    monkeypatch.setattr(pricing, "post", lambda path, body: (200, {"price": 1.0}))  # no Pricing API in these tests
    return TestClient(create_app(store=store, start_workflow=lambda: started.append(1) or "started"))


def test_page_shows_the_market_banner_and_a_base_path(web):
    page = web.get("/").text
    assert "Market date 2025-02-10, ORE sample data" in page
    assert '<base href="/">' in page and "{{" not in page


def test_page_has_the_four_tabs(web):
    page = web.get("/").text
    for tab in ("Pricer", "Market", "Book", "Risk"):
        assert f">{tab}<" in page


def test_static_files_are_served(web):
    for name in ("app.js", "style.css", "vendor/chart.umd.js"):
        assert web.get(f"/static/{name}").status_code == 200


def test_page_script_uses_relative_urls_only():
    script = (Path(__file__).resolve().parents[1] / "desk_app" / "static" / "app.js").read_text()
    assert 'fetch("/' not in script and "fetch('/" not in script and "http://" not in script


def test_me_is_local_with_no_header_and_the_header_name_with_one(web):
    assert web.get("/api/me").json()["user"] == "local"
    header = {"x-datatailr-user": json.dumps({"name": "dana"})}
    assert web.get("/api/me", headers=header).json()["user"] == "dana"


def test_market_and_price_are_passed_to_the_pricing_api(web, monkeypatch):
    seen = []
    monkeypatch.setattr(pricing, "get_market", lambda: (200, {"market_date": "2025-02-10", "commodities": []}))
    monkeypatch.setattr(pricing, "post", lambda path, body: seen.append((path, body)) or (200, {"price": 1.5}))
    assert web.get("/api/market").json()["market_date"] == "2025-02-10"
    for path in ("/price", "/price/delta-by-month", "/price/ladder"):
        assert web.post(f"/api{path}", json={"ticket": CALL}).json() == {"price": 1.5}
    assert [path for path, _ in seen] == ["/price", "/price/delta-by-month", "/price/ladder"]
    assert seen[0][1] == {"ticket": CALL}


def test_a_422_and_a_502_from_the_service_pass_through(web, monkeypatch):
    monkeypatch.setattr(pricing, "post", lambda path, body: (422, {"detail": "expiry must be after the market date"}))
    response = web.post("/api/price", json={"ticket": CALL})
    assert response.status_code == 422 and "market date" in response.json()["detail"]
    monkeypatch.setattr(pricing, "post", lambda path, body: (502, {"detail": "ORE said no"}))
    assert web.post("/api/price", json={"ticket": CALL}).status_code == 502


def test_pricing_api_down_gives_503_with_a_clear_message(web, monkeypatch):
    def down(*args):
        raise pricing.PricingUnavailable()

    monkeypatch.setattr(pricing, "post", down)
    monkeypatch.setattr(pricing, "get_market", down)
    message = "The pricing service is not reachable. Try again in a minute."
    for response in (web.post("/api/price", json={"ticket": CALL}), web.get("/api/market")):
        assert response.status_code == 503 and response.json() == {"detail": message}


def test_client_turns_a_connection_error_into_pricing_unavailable(monkeypatch):
    monkeypatch.setenv("ORE_DESK_PRICING_URL", "http://127.0.0.1:9")  # nothing listens there
    with pytest.raises(pricing.PricingUnavailable):
        pricing.get_market()


def test_body_that_is_not_json_gets_422(web):
    response = web.post("/api/price", content="not json", headers={"content-type": "application/json"})
    assert response.status_code == 422


def test_book_lists_the_sample_trades_with_no_price_before_a_risk_run(web):
    trades = web.get("/api/book").json()
    assert len(trades) == 12
    assert all(trade["price"] is None for trade in trades)
    assert {"trade_id", "ticket", "added_by", "added_at", "price"} <= set(trades[0])


def test_book_shows_the_price_of_the_newest_risk_run(web, store):
    store.put_json("ore-desk/risk/latest.json", RUN)
    prices = {trade["trade_id"]: trade["price"] for trade in web.get("/api/book").json()}
    assert prices["NG-OPT-01"] == 5.0 and prices["NG-OPT-02"] is None


def test_add_a_trade_records_the_user_and_remove_deletes_it(web):
    header = {"x-datatailr-user": json.dumps({"name": "dana"})}
    added = web.post("/api/book", json={"ticket": CALL}, headers=header)
    assert added.status_code == 200 and added.json()["added_by"] == "dana"
    trade_id = added.json()["trade_id"]
    assert trade_id in [trade["trade_id"] for trade in web.get("/api/book").json()]
    assert web.delete(f"/api/book/{trade_id}").status_code == 200
    assert trade_id not in [trade["trade_id"] for trade in web.get("/api/book").json()]
    assert web.delete(f"/api/book/{trade_id}").status_code == 404


def test_add_an_invalid_ticket_gets_422_and_changes_nothing(web):
    response = web.post("/api/book", json={"ticket": dict(CALL, expiry="2025-01-01")})
    assert response.status_code == 422 and "market date" in response.text
    assert len(web.get("/api/book").json()) == 12


def test_an_empty_book_is_an_empty_list(web):
    for trade in web.get("/api/book").json():
        web.delete(f"/api/book/{trade['trade_id']}")
    assert web.get("/api/book").json() == []


def test_risk_latest_before_any_run_has_no_run_time(web):
    assert web.get("/api/risk/latest").json() == {"run_time": None}


def test_risk_latest_returns_the_saved_run(web, store):
    store.put_json("ore-desk/risk/latest.json", RUN)
    assert web.get("/api/risk/latest").json() == RUN


def test_run_now_starts_the_workflow(web, started):
    response = web.post("/api/risk/run")
    assert response.status_code == 200 and started == [1]


def test_run_now_that_is_refused_gives_503_with_the_reason(store):
    def refuse():
        raise RunRefused("The workflow 'ORE Desk Nightly Risk' is not deployed in this environment.")

    web = TestClient(create_app(store=store, start_workflow=refuse))
    response = web.post("/api/risk/run")
    assert response.status_code == 503 and "not deployed" in response.json()["detail"]


def test_importing_the_app_does_not_load_ore():
    code = "import sys, ore_desk.desk_app.app; bad = [m for m in ('ORE', 'ore_desk.common.engine', 'ore_desk.common.greeks') if m in sys.modules]; print(bad)"
    root = Path(__file__).resolve().parents[2]
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=root)
    assert done.stdout.strip() == "[]", done.stderr


def test_a_trade_that_the_pricing_api_cannot_price_is_not_added(web, monkeypatch):
    monkeypatch.setattr(pricing, "post", lambda path, body: (502, {"detail": "ORE said no"}))
    response = web.post("/api/book", json={"ticket": CALL})
    assert response.status_code == 502 and response.json() == {"detail": "ORE said no"}
    assert len(web.get("/api/book").json()) == 12


def test_add_to_book_prices_the_ticket_first(web, monkeypatch):
    seen = []
    monkeypatch.setattr(pricing, "post", lambda path, body: seen.append((path, body)) or (200, {"price": 1.0}))
    assert web.post("/api/book", json={"ticket": CALL}).status_code == 200
    assert seen[0][0] == "/price" and seen[0][1]["ticket"]["product"] == "option"


def test_book_lists_a_saved_trade_that_no_longer_validates_and_removes_it(web, store):
    from ore_desk.common import book

    trades = [trade.model_dump(mode="json") for trade in book.sample_book()]
    trades[0]["ticket"]["expiry"] = "2020-01-01"
    store.put_json(book.BOOK_KEY, trades)
    listed = web.get("/api/book")
    assert listed.status_code == 200 and len(listed.json()) == 12
    (bad,) = [trade for trade in listed.json() if trade["error"]]
    assert bad["trade_id"] == "NG-OPT-01" and "market date" in bad["error"] and bad["price"] is None
    assert web.delete("/api/book/NG-OPT-01").status_code == 200
    assert len(web.get("/api/book").json()) == 11
