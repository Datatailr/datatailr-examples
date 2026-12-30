"""Tests for the SEC client. No test uses the network."""

import json
import re
from pathlib import Path

import pytest

from valuation_desk.common.sec import SecClient, clean_ticker
from valuation_desk.tests.conftest import FakeResponse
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


def _answer(client, status, only):
    """Make every URL that contains `only` answer with `status`. Other URLs work as before."""
    original = client._get

    def get(url, headers=None, timeout=None):
        if only in url:
            return FakeResponse(status, {})
        return original(url, headers=headers, timeout=timeout)

    client._get = get


def _list_down(client):
    """Make only the ticker list fail with the 403 that the SEC sends on a rate limit."""
    _answer(client, 403, "company_tickers.json")


def test_built_in_list_is_the_last_fallback(client, sec):
    _list_down(client)
    assert client.cik("cat") == "0000018230"


def test_built_in_list_is_loaded_once(client, sec, monkeypatch):
    _list_down(client)
    reads = []
    original = Path.read_text
    monkeypatch.setattr(Path, "read_text",
                        lambda self, *a, **k: reads.append(self) or original(self, *a, **k))
    client.cik("CAT")
    client.cik("DE")
    assert len(reads) == 1


def test_ticker_missing_from_every_list(client, sec):
    _list_down(client)
    with pytest.raises(ValueError,
                       match="ZZZZ is not in the built-in company list, and the SEC company list is "
                             "not available. Ask an administrator to set the SEC contact of "
                             "the add-in."):
        client.cik("zzzz")


def test_built_in_list_is_not_used_when_the_list_is_available(client, sec):
    sec.TICKERS = {"0": {"cik_str": 1, "ticker": "AAA", "title": "A"}}
    with pytest.raises(ValueError, match="Ticker CAT is not in the SEC company list."):
        client.cik("CAT")


def test_facts_come_back_when_only_the_list_is_down(client, sec):
    _list_down(client)
    assert client.company_facts("CAT")["cik"] == 18230


def test_reply_that_is_not_json_is_a_network_error(client, sec, break_network):
    class Broken(FakeResponse):
        def json(self):
            raise json.JSONDecodeError("bad", "", 0)

    client._get = lambda url, headers=None, timeout=None: Broken(200, {})
    with pytest.raises(ValueError, match="SEC is not reachable and CAT is not in the cache."):
        client.company_facts("CAT")


def test_cache_file_that_is_not_json_is_a_miss(client, store, calls):
    store.put_text("valuation-desk/dev/sec/facts/CAT.json", "{not json")
    assert client.company_facts("CAT")["cik"] == 18230
    assert calls["facts"] == 1


def test_unknown_company_facts_are_not_cached(client, sec, store, calls):
    _answer(client, 404, "companyfacts")
    with pytest.raises(ValueError, match="SEC has no filing data for CAT."):
        client.company_facts("CAT")
    assert not store.exists("valuation-desk/dev/sec/facts/CAT.json")


def _count_reads(store, monkeypatch) -> list[str]:
    """Record the name of each store read."""
    reads: list[str] = []
    original = store.get_text
    monkeypatch.setattr(store, "get_text", lambda name: reads.append(name) or original(name))
    return reads


def test_memory_serves_a_second_call_without_a_read_or_a_request(client, store, sec, clock,
                                                                 monkeypatch):
    first = client.company_facts("CAT")
    reads = _count_reads(store, monkeypatch)
    clock.advance(seconds=9 * 60)
    assert client.company_facts(" cat ") is first
    assert client.cik("CAT") == "0000018230"
    assert reads == [] and len(sec.urls) == 2


def test_memory_expires_after_its_window(client, store, sec, clock, monkeypatch):
    client.company_facts("CAT")
    reads = _count_reads(store, monkeypatch)
    clock.advance(seconds=11 * 60)
    client.company_facts("CAT")
    assert reads == ["valuation-desk/dev/sec/facts/CAT.json"]
    assert len(sec.urls) == 2  # the copy in the store is still fresh


def test_memory_window_is_a_constructor_argument(store, sec, clock, sleeps, monkeypatch):
    client = SecClient(store, get=sec.get, clock=clock, sleep=sleeps, memory_minutes=0)
    client.company_facts("CAT")
    reads = _count_reads(store, monkeypatch)
    clock.advance(seconds=1)
    client.company_facts("CAT")
    assert reads == ["valuation-desk/dev/sec/facts/CAT.json"]


def test_a_stale_copy_after_a_failure_is_served_from_memory(client, sec, clock, break_network):
    first = client.company_facts("CAT")
    clock.advance(hours=25)
    break_network()
    assert client.company_facts("CAT") == first
    requests_so_far = len(sec.urls)
    clock.advance(seconds=5 * 60)
    assert client.company_facts("CAT") == first
    assert client.cik("CAT") == "0000018230"
    assert len(sec.urls) == requests_so_far
    clock.advance(seconds=6 * 60)
    client.company_facts("CAT")
    assert len(sec.urls) > requests_so_far


def test_requests_time_out_after_ten_seconds(store, clock, sleeps):
    timeouts = []

    def get(url, headers=None, timeout=None):
        timeouts.append(timeout)
        return FakeResponse(200, {"0": {"cik_str": 18230, "ticker": "CAT", "title": "C"}})

    SecClient(store, get=get, clock=clock, sleep=sleeps).cik("CAT")
    assert timeouts == [10]


def test_the_download_time_comes_from_the_same_data(client, store, clock):
    assert client.facts_fetched_at("CAT") is None
    downloaded = clock()
    client.company_facts("CAT")
    clock.advance(hours=2)
    assert client.facts_fetched_at(" cat ") == downloaded
    assert client.facts_age_hours("CAT") == pytest.approx(2)
    fresh = SecClient(store, clock=clock)
    assert fresh.facts_fetched_at("CAT") == downloaded


@pytest.mark.parametrize("text,ticker", [(" cat ", "CAT"), ("brk.b", "BRK.B"), ("BF-B", "BF-B"),
                                         ("ABCDEFGHIJ", "ABCDEFGHIJ"), ("7203", "7203")])
def test_a_ticker_is_cleaned(text, ticker):
    assert clean_ticker(text) == ticker


@pytest.mark.parametrize("text", ["CAT/../x", "ABCDEFGHIJK", "C A T", "CAT$", "ÇAT"])
def test_a_text_that_is_not_a_ticker_is_refused(client, store, text):
    with pytest.raises(ValueError, match=f"^{re.escape(text.strip())} is not a ticker.$"):
        client.company_facts(text)
    with pytest.raises(ValueError, match="is not a ticker."):
        client.cik(text)
    assert store.list("valuation-desk/") == []


@pytest.mark.parametrize("text", ["", "   ", None])
def test_an_empty_ticker_is_refused(client, text):
    with pytest.raises(ValueError, match="^Type a ticker.$"):
        clean_ticker(text)
    with pytest.raises(ValueError, match="^Type a ticker.$"):
        client.company_facts(text)
