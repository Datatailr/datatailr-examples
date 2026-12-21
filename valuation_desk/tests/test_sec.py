"""Tests for the SEC client. No test uses the network."""

import json

import pytest

from valuation_desk.common.sec import SecClient
from valuation_desk.common.store import MemoryStore


def test_cik_has_ten_digits(client):
    assert client.cik("cat") == "0000018230"


def test_second_call_uses_the_cache(client, calls):
    client.company_facts("cat")
    client.company_facts("CAT ")
    assert calls["facts"] == 1
    assert calls["tickers"] == 1


def test_old_cache_is_fetched_again(client, calls, clock):
    client.company_facts("CAT")
    clock.advance(hours=25)
    client.company_facts("CAT")
    assert calls["facts"] == 2


def test_cache_file_layout(client, store, clock):
    client.company_facts("CAT")
    saved = json.loads(store.get_text("valuation-desk/dev/sec/facts/CAT.json"))
    assert saved["fetched_at"] == clock()
    assert saved["data"]["cik"] == 18230
    assert store.exists("valuation-desk/dev/sec/tickers.json")


def test_network_error_serves_the_old_copy(client, clock, break_network):
    first = client.company_facts("CAT")
    clock.advance(hours=25)
    break_network()
    assert client.company_facts("CAT") == first
    assert client.facts_age_hours("CAT") == pytest.approx(25)


def test_bad_status_serves_the_old_copy(client, clock, sec):
    first = client.company_facts("CAT")
    clock.advance(hours=25)
    sec.status = 503
    assert client.company_facts("CAT") == first


def test_network_error_without_a_copy(client, break_network):
    break_network()
    with pytest.raises(ValueError, match="SEC is not reachable and CAT is not in the cache."):
        client.company_facts("CAT")


def test_unknown_ticker(client):
    with pytest.raises(ValueError, match="Ticker ZZZZ is not in the SEC company list."):
        client.cik("zzzz")


def test_old_ticker_list_is_used_when_the_network_fails(client, clock, break_network):
    client.cik("CAT")
    clock.advance(hours=30)
    break_network()
    assert client.cik("DE") == "0000315189"


def test_age_is_none_without_a_copy(client):
    assert client.facts_age_hours("CAT") is None


def test_user_agent(monkeypatch, store, seen_headers):
    monkeypatch.delenv("VALUATION_DESK_SEC_CONTACT", raising=False)
    SecClient(store, get=seen_headers.get).cik("CAT")
    assert seen_headers.last["User-Agent"] == "valuation-desk-example"
    monkeypatch.setenv("VALUATION_DESK_SEC_CONTACT", "desk@example.com")
    SecClient(MemoryStore(), get=seen_headers.get).cik("CAT")
    assert seen_headers.last["User-Agent"] == "valuation-desk-example desk@example.com"


def test_environment_sets_the_cache_path(sec, clock, sleeps):
    store = MemoryStore()
    SecClient(store, environment="prod", get=sec.get, clock=clock, sleep=sleeps).cik("CAT")
    assert store.exists("valuation-desk/prod/sec/tickers.json")


def test_requests_are_spaced(client, clock, sleeps):
    client.company_facts("CAT")
    assert sleeps.pauses == [pytest.approx(0.2)]
    clock.advance(seconds=0.05)
    client.company_facts("DE")
    assert sleeps.pauses == [pytest.approx(0.2), pytest.approx(0.15)]
