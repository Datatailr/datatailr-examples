"""A small client for SEC EDGAR, the public database of company filings.

The client turns a ticker into a CIK (the ten digit company number of the SEC)
and downloads the "company facts" of that company. Company facts hold every
number that the company reported in XBRL, the tagged format of its filings.
The client keeps a copy of each download in a text store, so that the desk
stays fast and keeps working when the SEC cannot be reached. It also keeps
each parsed copy in memory for a few minutes, because one change in Excel
can ask for the same company several times.
"""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Any, Callable

import requests

from valuation_desk.common.store import TextStore

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
CONTACT_VARIABLE = "VALUATION_DESK_SEC_CONTACT"
DEFAULT_USER_AGENT = "valuation-desk-example"
REQUEST_TIMEOUT_S = 10
TICKER_PATTERN = re.compile(r"[A-Z0-9.\-]{1,10}")
BUILT_IN_TICKERS = Path(__file__).parent / "sample_data" / "tickers.json"


def clean_ticker(value: object) -> str:
    """Return a ticker in capital letters, or raise a sentence.

    A ticker has letters, digits, dots and hyphens only, with at most 10 characters.
    The check also keeps the ticker safe to use in a file path.
    """
    text = "" if value is None else str(value).strip()
    if not text:
        raise ValueError("Type a ticker.")
    if not TICKER_PATTERN.fullmatch(text.upper()):
        raise ValueError(f"{text} is not a ticker.")
    return text.upper()


class SecClient:
    """Reads SEC data through a cache. The cache lives in a text store.

    A parsed copy also stays in memory for memory_minutes. This includes an old copy that the
    client served because the SEC was not reachable, so the client does not ask the SEC again
    on each call.
    """

    def __init__(self, store: TextStore, environment: str = "dev", contact: str | None = None,
                 max_age_hours: float = 24, min_interval_s: float = 0.2,
                 get: Callable[..., Any] = requests.get, clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep, memory_minutes: float = 10) -> None:
        self._store = store
        self._max_age_hours = max_age_hours
        self._memory_s = memory_minutes * 60
        self._memory: dict[str, tuple[float, dict]] = {}
        self._min_interval_s = min_interval_s
        self._get = get
        self._clock = clock
        self._sleep = sleep
        self._last_request: float | None = None
        contact = contact if contact is not None else os.environ.get(CONTACT_VARIABLE)
        self._user_agent = f"{DEFAULT_USER_AGENT} {contact}" if contact else DEFAULT_USER_AGENT
        self._root = f"valuation-desk/{environment}/sec"
        self._built_in: dict[str, str] | None = None

    def cik(self, ticker: str) -> str:
        """Return the CIK of a ticker with ten digits."""
        return self._cik(clean_ticker(ticker))

    def _cik(self, ticker: str) -> str:
        """Look in the SEC list first. Use the built-in list only when the SEC list is missing."""
        try:
            entries = self._tickers()
        except _NetworkError:
            return self._built_in_cik(ticker)
        for entry in entries.values():
            if entry["ticker"].upper() == ticker:
                return f"{int(entry['cik_str']):010d}"
        raise ValueError(f"Ticker {ticker} is not in the SEC company list.")

    def _built_in_cik(self, ticker: str) -> str:
        if self._built_in is None:
            self._built_in = json.loads(BUILT_IN_TICKERS.read_text(encoding="utf-8"))
        if ticker not in self._built_in:
            raise ValueError(
                f"{ticker} is not in the built-in company list, and the SEC company list is not "
                "available. Ask an administrator to set the SEC contact of the add-in.")
        return self._built_in[ticker]

    def company_facts(self, ticker: str) -> dict:
        """Return the company facts of a ticker, from the cache when the copy is fresh.

        The returned dictionary is shared. Do not change it.
        """
        ticker = clean_ticker(ticker)
        try:
            return self._cached(self._facts_name(ticker),
                                lambda: FACTS_URL.format(cik=self._cik(ticker)), ticker)["data"]
        except _NetworkError:
            raise ValueError(f"SEC is not reachable and {ticker} is not in the cache.") from None

    def facts_fetched_at(self, ticker: str) -> float | None:
        """Return the time of the download of the cached facts, or None when there is no copy.

        The time is in seconds since 1970-01-01 UTC, like time.time().
        """
        cached = self._copy(self._facts_name(clean_ticker(ticker)))
        return None if cached is None else cached["fetched_at"]

    def facts_age_hours(self, ticker: str) -> float | None:
        """Return the age of the cached facts in hours, or None when there is no copy."""
        cached = self._copy(self._facts_name(clean_ticker(ticker)))
        return None if cached is None else self._age_hours(cached)

    def _facts_name(self, ticker: str) -> str:
        return f"{self._root}/facts/{ticker}.json"

    def _tickers(self) -> dict:
        return self._cached(f"{self._root}/tickers.json", lambda: TICKERS_URL)["data"]

    def _cached(self, name: str, url: Callable[[], str], missing: str | None = None) -> dict:
        """Return a copy from memory, from the store when it is fresh, or from the SEC.

        If the SEC cannot be reached, an old copy from the store is served and kept in memory.
        Without any copy, the _NetworkError goes to the caller.
        """
        remembered = self._remembered(name)
        if remembered is not None:
            return remembered
        cached = self._read(name)
        if cached is not None and self._age_hours(cached) <= self._max_age_hours:
            return self._remember(name, cached)
        try:
            data = self._download(url(), missing=missing)
        except _NetworkError:
            if cached is not None:
                return self._remember(name, cached)
            raise
        return self._remember(name, self._write(name, data))

    def _copy(self, name: str) -> dict | None:
        """Return the copy in memory, else the copy in the store, without a download."""
        remembered = self._remembered(name)
        return remembered if remembered is not None else self._read(name)

    def _remembered(self, name: str) -> dict | None:
        entry = self._memory.get(name)
        if entry is None or self._clock() - entry[0] > self._memory_s:
            return None
        return entry[1]

    def _remember(self, name: str, cached: dict) -> dict:
        self._memory[name] = (self._clock(), cached)
        return cached

    def _download(self, url: str, missing: str | None = None) -> dict:
        """Fetch one URL, at least min_interval_s after the last request.

        A status 404 means that the SEC has no data for the ticker in missing.
        """
        if self._last_request is not None:
            wait = self._min_interval_s - (self._clock() - self._last_request)
            if wait > 0:
                self._sleep(wait)
        self._last_request = self._clock()
        try:
            response = self._get(url, headers={"User-Agent": self._user_agent},
                                 timeout=REQUEST_TIMEOUT_S)
        except requests.RequestException as error:
            raise _NetworkError(str(error)) from error
        if response.status_code == 404 and missing is not None:
            raise ValueError(f"SEC has no filing data for {missing}.")
        if response.status_code != 200:
            raise _NetworkError(f"SEC answered with status {response.status_code}.")
        try:
            return response.json()
        except ValueError as error:
            raise _NetworkError("SEC did not answer with JSON.") from error

    def _read(self, name: str) -> dict | None:
        text = self._store.get_text(name)
        if text is None:
            return None
        try:
            return json.loads(text)
        except ValueError:
            return None

    def _write(self, name: str, data: dict) -> dict:
        cached = {"fetched_at": self._clock(), "data": data}
        self._store.put_text(name, json.dumps(cached))
        return cached

    def _age_hours(self, cached: dict) -> float:
        return (self._clock() - cached["fetched_at"]) / 3600


class _NetworkError(Exception):
    """The SEC could not be reached or did not answer with status 200."""
