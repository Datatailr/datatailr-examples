import pytest
from fastapi.testclient import TestClient

from ore_desk.common.engine import OreError
from ore_desk.common.greeks import Greeks
from ore_desk.services import pricing_api

client = TestClient(pricing_api.app)

CALL = dict(product="option", commodity="NYMEX:NG", quantity=500000, option_type="call", position="long", strike=3.5, expiry="2026-04-19")
STUB = Greeks(price=1.0, delta=2.0, gamma=3.0, vega=4.0, delta_lots=0.0002, unit="MMBtu")


def test_health_returns_ok():
    response = client.get("/health")
    assert response.status_code == 200 and response.text.strip() == "OK"


def test_openapi_document_lists_the_routes():
    paths = client.get("/openapi.json").json()["paths"]
    assert {"/health", "/market", "/price", "/price/delta-by-month", "/price/ladder"} <= set(paths)


def test_price_returns_the_greeks_and_the_trade_xml(monkeypatch):
    monkeypatch.setattr(pricing_api.greeks, "greeks", lambda ticket, bumps: STUB)
    body = client.post("/price", json={"ticket": CALL}).json()
    assert {k: body[k] for k in ("price", "delta", "gamma", "vega", "unit")} == dict(price=1.0, delta=2.0, gamma=3.0, vega=4.0, unit="MMBtu")
    assert "<TradeType>CommodityOption</TradeType>" in body["trade_xml"]


def test_price_passes_the_bumps_on(monkeypatch):
    seen = {}
    monkeypatch.setattr(pricing_api.greeks, "greeks", lambda ticket, bumps: seen.update(bumps=bumps) or STUB)
    client.post("/price", json={"ticket": CALL, "bumps": [{"commodity": "NYMEX:NG", "forward_pct": 10}]})
    assert [(b.commodity, b.forward_pct) for b in seen["bumps"]] == [("NYMEX:NG", 10)]


def test_expiry_before_the_market_date_gets_422_with_a_reason():
    response = client.post("/price", json={"ticket": dict(CALL, expiry="2025-01-01")})
    assert response.status_code == 422
    assert "market date" in response.text


def test_unknown_product_gets_422():
    assert client.post("/price", json={"ticket": dict(CALL, product="forward")}).status_code == 422


def test_ore_error_gets_502_with_the_ore_message(monkeypatch):
    def boom(ticket, bumps):
        raise OreError("boom")

    monkeypatch.setattr(pricing_api.greeks, "greeks", boom)
    response = client.post("/price", json={"ticket": CALL})
    assert response.status_code == 502 and "boom" in response.json()["detail"]


def test_bump_that_breaks_the_market_gets_422(monkeypatch):
    def bad(ticket, bumps):
        raise ValueError("the bump makes a NYMEX:NG volatility zero or negative")

    monkeypatch.setattr(pricing_api.greeks, "greeks", bad)
    response = client.post("/price", json={"ticket": CALL, "bumps": [{"commodity": "NYMEX:NG", "vol_points": -90}]})
    assert response.status_code == 422 and "volatility" in response.json()["detail"]


def test_ladder_rejects_more_than_41_shifts_and_a_shift_below_minus_90():
    assert client.post("/price/ladder", json={"ticket": CALL, "shifts_pct": list(range(42))}).status_code == 422
    assert client.post("/price/ladder", json={"ticket": CALL, "shifts_pct": [-95]}).status_code == 422


def test_market_lists_three_commodities_with_curves():
    body = client.get("/market").json()
    assert body["market_date"] == "2025-02-10"
    assert [c["name"] for c in body["commodities"]] == ["NYMEX:NG", "NYMEX:CL", "ICE:B"]
    for commodity in body["commodities"]:
        assert len(commodity["forwards"]) > 20 and len(commodity["atm_vols"]) == 27
        assert commodity["unit"] in ("MMBtu", "bbl") and commodity["lot_size"] in (1000, 10000)


def test_price_of_a_long_call_with_ore():
    pytest.importorskip("ORE")
    body = client.post("/price", json={"ticket": CALL}).json()
    assert body["price"] > 0 and body["delta"] > 0 and body["vega"] > 0
    assert "CommodityOption" in body["trade_xml"]


def test_ladder_default_has_13_points_with_ore():
    pytest.importorskip("ORE")
    points = client.post("/price/ladder", json={"ticket": CALL}).json()["points"]
    assert [p[0] for p in points] == list(range(-30, 31, 5))
    assert points[0][1] < points[-1][1]


def test_delta_by_month_with_ore():
    pytest.importorskip("ORE")
    body = client.post("/price/delta-by-month", json={"ticket": CALL}).json()
    assert body["unit"] == "MMBtu" and 1 <= len(body["buckets"]) <= 2
    assert body["buckets"][0][0].startswith("2026-")


def test_real_ore_failure_gets_502_and_never_a_zero_price(monkeypatch):
    pytest.importorskip("ORE")
    monkeypatch.setattr(pricing_api.greeks.market, "default_lines", lambda: [
        line for line in pricing_api.greeks.engine.default_market_lines() if "RATE_LNVOL/NYMEX:NG" not in line
    ])
    response = client.post("/price", json={"ticket": CALL})
    assert response.status_code == 502 and "NYMEX:NG" in response.json()["detail"]
