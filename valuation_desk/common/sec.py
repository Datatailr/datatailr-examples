"""A small client for SEC EDGAR, the public database of company filings.

The client turns a ticker into a CIK (the ten digit company number of the SEC)
and downloads the "company facts" of that company. Company facts hold every
number that the company reported in XBRL, the tagged format of its filings.
The client keeps a copy of each download in a text store, so that the desk
stays fast and keeps working when the SEC cannot be reached.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable

import requests

from valuation_desk.common.store import TextStore

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
CONTACT_VARIABLE = "VALUATION_DESK_SEC_CONTACT"
DEFAULT_USER_AGENT = "valuation-desk-example"
REQUEST_TIMEOUT_S = 30
BUILT_IN_TICKERS = Path(__file__).parent / "sample_data" / "tickers.json"


class SecClient:
    """Reads SEC data through a cache. The cache lives in a text store."""

    def __init__(self, store: TextStore, environment: str = "dev", contact: str | None = None,
                 max_age_hours: float = 24, min_interval_s: float = 0.2,
                 get: Callable[..., Any] = requests.get, clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self._store = store
        self._max_age_hours = max_age_hours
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
        return self._cik(ticker.strip().upper())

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
                f"SEC is not reachable and {ticker} is not in the built-in company list.")
        return self._built_in[ticker]

    def company_facts(self, ticker: str) -> dict:
        """Return the company facts of a ticker, from the cache when the copy is fresh."""
        ticker = ticker.strip().upper()
        name = self._facts_name(ticker)
        cached = self._read(name)
        if cached is not None and self._age_hours(cached) <= self._max_age_hours:
            return cached["data"]
        try:
            data = self._download(FACTS_URL.format(cik=self._cik(ticker)), missing=ticker)
        except _NetworkError:
            if cached is not None:
                return cached["data"]
            raise ValueError(f"SEC is not reachable and {ticker} is not in the cache.") from None
        self._write(name, data)
        return data

    def facts_age_hours(self, ticker: str) -> float | None:
        """Return the age of the cached facts in hours, or None when there is no copy."""
        cached = self._read(self._facts_name(ticker.strip().upper()))
        return None if cached is None else self._age_hours(cached)

    def _facts_name(self, ticker: str) -> str:
        return f"{self._root}/facts/{ticker}.json"

    def _tickers(self) -> dict:
        name = f"{self._root}/tickers.json"
        cached = self._read(name)
        if cached is not None and self._age_hours(cached) <= self._max_age_hours:
            return cached["data"]
        try:
            data = self._download(TICKERS_URL)
        except _NetworkError:
            if cached is not None:
                return cached["data"]
            raise
        self._write(name, data)
        return data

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

    def _write(self, name: str, data: dict) -> None:
        self._store.put_text(name, json.dumps({"fetched_at": self._clock(), "data": data}))

    def _age_hours(self, cached: dict) -> float:
        return (self._clock() - cached["fetched_at"]) / 3600


class _NetworkError(Exception):
    """The SEC could not be reached or did not answer with status 200."""
