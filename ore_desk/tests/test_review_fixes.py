"""Tests for the findings of the whole-branch review."""

import threading

import pytest

from ore_desk.common import book, engine
from ore_desk.common.store import LocalStore
from ore_desk.tests.helpers import NG_PUT, sample_tickets


@pytest.fixture
def store(tmp_path):
    return LocalStore(tmp_path)


# ---- the book


def test_twenty_adds_at_the_same_time_are_all_saved(store):
    book.load_book(store)
    threads = [threading.Thread(target=book.add_trade, args=(store, sample_tickets()[0], f"user{i}")) for i in range(20)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(book.load_book(store)) == 32


def test_a_saved_trade_that_no_longer_validates_is_listed_as_invalid_and_can_be_removed(store):
    trades = [trade.model_dump(mode="json") for trade in book.sample_book()]
    trades[0]["ticket"]["expiry"] = "2020-01-01"  # before the market date
    store.put_json(book.BOOK_KEY, trades)
    assert len(book.load_book(store)) == 11
    (bad,) = book.invalid_trades(store)
    assert bad["trade_id"] == "NG-OPT-01" and "market date" in bad["error"]
    assert book.remove_trade(store, "NG-OPT-01") is True
    assert book.invalid_trades(store) == []


def test_the_sample_book_is_built_on_demand_not_at_import():
    assert not hasattr(book, "_SAMPLE")  # a new market date must not break `import ore_desk.common.book`


# ---- the engine


def test_default_worker_count_is_capped_and_can_be_set(monkeypatch):
    monkeypatch.setattr(engine.os, "cpu_count", lambda: 64)
    monkeypatch.delenv("ORE_DESK_WORKERS", raising=False)
    assert engine.worker_count() == 4
    monkeypatch.setenv("ORE_DESK_WORKERS", "6")
    assert engine.worker_count() == 6
    monkeypatch.setattr(engine.os, "cpu_count", lambda: 1)
    monkeypatch.delenv("ORE_DESK_WORKERS")
    assert engine.worker_count() == 1


def test_a_trade_that_is_missing_from_the_ore_report_raises_ore_error(monkeypatch):
    pytest.importorskip("ORE")
    real = engine.report_rows

    def without_npv_rows(report):
        rows = real(report)
        return [] if rows and "NPV" in rows[0] else rows

    monkeypatch.setattr(engine, "report_rows", without_npv_rows)
    with pytest.raises(engine.OreError, match="NG_PUT"):
        engine.run_ore([NG_PUT])
