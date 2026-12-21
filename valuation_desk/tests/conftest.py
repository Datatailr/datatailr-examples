"""Shared test fixtures."""

import json
import time
from pathlib import Path

import pytest
import requests

from valuation_desk.common.store import LocalDirStore, MemoryStore


@pytest.fixture(params=["memory", "local"])
def store(request, tmp_path):
    """Each store class runs the same tests."""
    return MemoryStore() if request.param == "memory" else LocalDirStore(tmp_path)


class FakeClock:
    """A clock in seconds that only moves when a test moves it."""

    def __init__(self) -> None:
        self.now = 1_700_000_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, hours: float = 0, seconds: float = 0) -> None:
        self.now += hours * 3600 + seconds


class FakeSec:
    """A stand-in for requests.get that serves SEC shaped data and counts the calls."""

    TICKERS = {
        "0": {"cik_str": 18230, "ticker": "CAT", "title": "CATERPILLAR INC"},
        "1": {"cik_str": 315189, "ticker": "DE", "title": "DEERE & CO"},
    }

    def __init__(self) -> None:
        self.calls = {"tickers": 0, "facts": 0}
        self.broken = False
        self.status = 200
        self.last: dict = {}
        self.urls: list[str] = []

    def get(self, url, headers=None, timeout=None):
        self.last = dict(headers or {})
        self.urls.append(url)
        if self.broken:
            raise requests.ConnectionError("no network")
        if url.endswith("company_tickers.json"):
            self.calls["tickers"] += 1
            return FakeResponse(self.status, self.TICKERS)
        self.calls["facts"] += 1
        cik = url.rsplit("CIK", 1)[1].removesuffix(".json")
        return FakeResponse(self.status, {"cik": int(cik), "facts": {"us-gaap": {}}})


class FakeResponse:
    def __init__(self, status_code: int, payload: dict) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self) -> dict:
        return self._payload


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def sec():
    return FakeSec()


@pytest.fixture
def calls(sec):
    return sec.calls


@pytest.fixture
def seen_headers(sec):
    return sec


@pytest.fixture
def break_network(sec):
    def _break() -> None:
        sec.broken = True

    return _break


@pytest.fixture
def sleeps():
    """Records each pause instead of waiting. The fake clock stays where it is."""
    pauses: list[float] = []

    def sleep(seconds: float) -> None:
        pauses.append(seconds)

    sleep.pauses = pauses
    return sleep


@pytest.fixture
def client(store, sec, clock, sleeps, monkeypatch):
    monkeypatch.delenv("VALUATION_DESK_SEC_CONTACT", raising=False)
    from valuation_desk.common.sec import SecClient

    return SecClient(store, get=sec.get, clock=clock, sleep=sleeps)


FIXTURE_DIR = Path(__file__).parent / "fixtures"


def _load_facts(ticker: str) -> dict:
    return json.loads((FIXTURE_DIR / f"{ticker}.json").read_text())


@pytest.fixture
def cat() -> dict:
    """Trimmed SEC company facts of Caterpillar."""
    return _load_facts("CAT")


@pytest.fixture
def aapl() -> dict:
    """Trimmed SEC company facts of Apple, which has a 52 or 53 week year."""
    return _load_facts("AAPL")


@pytest.fixture
def msft() -> dict:
    """Trimmed SEC company facts of Microsoft, whose year ends in June."""
    return _load_facts("MSFT")


@pytest.fixture
def nvda() -> dict:
    """Trimmed SEC company facts of Nvidia, which had a stock split."""
    return _load_facts("NVDA")


@pytest.fixture
def de() -> dict:
    """Trimmed SEC company facts of Deere, which does not report operating income."""
    return _load_facts("DE")


@pytest.fixture
def jpm() -> dict:
    """Trimmed SEC company facts of JPMorgan, a bank without capital expenditure."""
    return _load_facts("JPM")


@pytest.fixture
def cmi() -> dict:
    """Trimmed SEC company facts of Cummins, which reports debt with lease obligations."""
    return _load_facts("CMI")


@pytest.fixture
def fixture_sec():
    """Return a function that builds a SecClient which serves the committed fixtures, offline."""
    from valuation_desk.common.sec import BUILT_IN_TICKERS, SecClient

    ciks = json.loads(BUILT_IN_TICKERS.read_text())
    tickers = {str(i): {"cik_str": int(cik), "ticker": ticker, "title": ticker}
               for i, (ticker, cik) in enumerate(ciks.items())}
    by_cik = {f"{int(cik):010d}": ticker for ticker, cik in ciks.items()
              if (FIXTURE_DIR / f"{ticker}.json").is_file()}

    def get(url, headers=None, timeout=None):
        if url.endswith("company_tickers.json"):
            return FakeResponse(200, tickers)
        cik = url.rsplit("CIK", 1)[1].removesuffix(".json")
        if cik not in by_cik:
            return FakeResponse(404, {})
        return FakeResponse(200, _load_facts(by_cik[cik]))

    def build(store, environment: str = "dev", clock=time.time) -> SecClient:
        return SecClient(store, environment=environment, get=get, min_interval_s=0, clock=clock)

    return build
