from collections import Counter

import pytest

from ore_desk.common import book
from ore_desk.common.constants import COMMODITIES
from ore_desk.common.scenarios import SCENARIOS
from ore_desk.common.store import LocalStore, default_store
from ore_desk.tests.helpers import sample_tickets


@pytest.fixture
def store(tmp_path):
    return LocalStore(tmp_path)


def test_store_round_trip_and_missing_key(store):
    assert store.get_json("ore-desk/none.json") is None
    store.put_json("ore-desk/a/b.json", {"x": [1, 2]})
    assert store.get_json("ore-desk/a/b.json") == {"x": [1, 2]}


def test_store_ls_lists_keys_under_a_prefix(store):
    store.put_json("ore-desk/risk/2.json", {})
    store.put_json("ore-desk/risk/1.json", {})
    store.put_json("ore-desk/book.json", [])
    assert store.ls("ore-desk/risk/") == ["ore-desk/risk/1.json", "ore-desk/risk/2.json"]


def test_default_store_is_local_on_a_laptop(monkeypatch):
    monkeypatch.delenv("DATATAILR_JOB_TYPE", raising=False)
    monkeypatch.delenv("ORE_DESK_STORE", raising=False)
    assert isinstance(default_store(), LocalStore)


def test_first_load_seeds_the_sample_book(store):
    trades = book.load_book(store)
    assert len(trades) == 12
    assert store.get_json(book.BOOK_KEY) is not None
    assert all(trade.added_by == "sample" for trade in trades)


def test_sample_book_covers_every_product_and_commodity():
    trades = book.sample_book()
    products = Counter(trade.ticket.product for trade in trades)
    commodities = Counter(trade.ticket.commodity for trade in trades)
    assert set(products) == {"option", "strip", "apo", "swap", "swaption"} and min(products.values()) >= 2
    assert set(commodities) == set(COMMODITIES) and min(commodities.values()) >= 3


def test_trade_ids_are_unique(store):
    for ticket in sample_tickets():
        book.add_trade(store, ticket, "dana")
        book.add_trade(store, ticket, "dana")
    ids = [trade.trade_id for trade in book.load_book(store)]
    assert len(ids) == 22 and len(set(ids)) == 22


def test_add_then_remove(store):
    added = book.add_trade(store, sample_tickets()[0], "dana")
    assert added.added_by == "dana" and added.added_at.endswith("Z")
    assert added.trade_id in [trade.trade_id for trade in book.load_book(store)]
    assert book.remove_trade(store, added.trade_id) is True
    assert added.trade_id not in [trade.trade_id for trade in book.load_book(store)]
    assert book.remove_trade(store, added.trade_id) is False


def test_an_empty_saved_book_stays_empty(store):
    for trade in book.load_book(store):
        book.remove_trade(store, trade.trade_id)
    assert book.load_book(store) == []


def test_book_survives_a_reload_with_the_same_tickets(store):
    first = book.load_book(store)
    assert book.load_book(store) == first


def test_scenarios_are_the_five_of_the_design():
    assert [scenario.name for scenario in SCENARIOS] == ["Gas up", "Gas down", "Oil down", "Volatility up", "Winter spike"]
    by_name = {scenario.name: scenario.bumps for scenario in SCENARIOS}
    assert [(b.commodity, b.forward_pct, b.vol_points) for b in by_name["Gas up"]] == [("NYMEX:NG", 20, 0)]
    assert [(b.commodity, b.forward_pct, b.vol_points) for b in by_name["Gas down"]] == [("NYMEX:NG", -20, 0)]
    assert sorted((b.commodity, b.forward_pct) for b in by_name["Oil down"]) == [("ICE:B", -25), ("NYMEX:CL", -25)]
    assert sorted((b.commodity, b.vol_points) for b in by_name["Volatility up"]) == [("ICE:B", 10), ("NYMEX:CL", 10), ("NYMEX:NG", 10)]
    assert [(b.commodity, b.forward_pct, b.vol_points) for b in by_name["Winter spike"]] == [("NYMEX:NG", 50, 20)]


def test_sample_book_prices_with_no_error():
    pytest.importorskip("ORE")
    from ore_desk.common.greeks import price

    prices = price([trade.ticket for trade in book.sample_book()])
    assert len(prices) == 12 and all(abs(p) > 1.0 for p in prices)
