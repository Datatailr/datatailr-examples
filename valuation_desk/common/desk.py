"""The thirteen worksheet functions of the desk, as plain Python functions.

The Excel add-in in valuation_desk/excel/valuation_tools.py only calls these functions. All the
logic is here, so a test can call a function without the Excel layer.

Excel sends a number as a float and a range as a list of rows. A single cell can arrive as a bare
value. Every table that goes back to Excel has rows of equal length, and a missing number is an
empty text. Money is in USD millions. Every error is a ValueError with one plain sentence.
"""

from __future__ import annotations

import os
from dataclasses import asdict
from typing import Any

import valuation_desk
from valuation_desk.common.comps import comp_row, implied_range
from valuation_desk.common.dcf import (Assumptions, Inputs, assumptions_from_rows,
                                       assumptions_to_rows, run_dcf, sensitivity)
from valuation_desk.common.fundamentals import (annual_history, derive_assumptions,
                                                latest_inputs, shares_outstanding)
from valuation_desk.common.models import ModelRegistry
from valuation_desk.common.prices import PriceProvider, SnapshotPrices
from valuation_desk.common.sec import SecClient
from valuation_desk.common.store import TextStore, default_store

FINANCIALS_HEADER = ["Fiscal year", "Revenue", "EBIT", "D&A", "Capex", "Tax rate", "Net income"]
COMPS_HEADER = ["Ticker", "Price", "Market cap", "Enterprise value", "EV/Revenue", "EV/EBITDA",
                "P/E"]
VERSIONS_HEADER = ["Version", "Author", "Published (UTC)", "Engine", "Note"]
SUMMARY_LABELS = ["PV of cash flows", "PV of terminal value", "Enterprise value", "Net debt",
                  "Equity value", "Shares", "Value per share"]

_store: TextStore | None = None
_prices: PriceProvider | None = None
_sec: SecClient | None = None
_registry: ModelRegistry | None = None


def _environment() -> str:
    return os.environ.get("DATATAILR_JOB_ENVIRONMENT", "dev")


def configure(store: TextStore, prices: PriceProvider, sec: SecClient) -> None:
    """Replace the default store, price provider and SEC client. The registry uses the store."""
    global _store, _prices, _sec, _registry
    _store, _prices, _sec = store, prices, sec
    _registry = ModelRegistry(store, environment=_environment())


def _ensure() -> None:
    """Build the collaborators that are still missing, on first use."""
    global _store, _prices, _sec, _registry
    if _store is None:
        _store = default_store()
    if _prices is None:
        _prices = SnapshotPrices()
    if _sec is None:
        _sec = SecClient(_store, environment=_environment())
    if _registry is None:
        _registry = ModelRegistry(_store, environment=_environment())


def _sec_client() -> SecClient:
    _ensure()
    assert _sec is not None
    return _sec


def _price_provider() -> PriceProvider:
    _ensure()
    assert _prices is not None
    return _prices


def _model_registry() -> ModelRegistry:
    _ensure()
    assert _registry is not None
    return _registry


def _name(value: Any) -> str:
    """Return a model name as text. A number such as 2025.0 becomes 2025 and None becomes empty."""
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def _number(value: Any, label: str) -> float:
    """Return a cell as a number, or raise a sentence that names the cell."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a number.")
    return value


def _ticker(value: Any) -> str:
    return str(value).strip().upper()


def _cells(value: Any) -> list:
    """Flatten a range or a single cell into a list of cells and drop the empty ones."""
    items = value if isinstance(value, (list, tuple)) else [value]
    found: list = []
    for item in items:
        if isinstance(item, (list, tuple)):
            found.extend(_cells(item))
        elif item is not None and not (isinstance(item, str) and not item.strip()):
            found.append(item)
    return found


def _blank(value: Any) -> Any:
    """Excel gets an empty text, never None, for a missing number."""
    return "" if value is None else value


def _rectangular(rows: list[list]) -> list[list]:
    width = max(len(row) for row in rows)
    return [list(row) + [""] * (width - len(row)) for row in rows]


def _inputs(ticker: str) -> Inputs:
    return latest_inputs(ticker, _sec_client().company_facts(ticker))


def financials(ticker: str, years: int) -> list:
    """Return a header row and one row for each fiscal year, oldest first."""
    ticker = _ticker(ticker)
    history = annual_history(_sec_client().company_facts(ticker), int(_number(years, "The number of years")))
    rows = [list(FINANCIALS_HEADER)]
    for fy in history:
        usable = fy.tax is not None and fy.pretax is not None and fy.pretax > 0
        rows.append([fy.year, fy.revenue, _blank(fy.ebit), _blank(fy.d_and_a), _blank(fy.capex),
                     fy.tax / fy.pretax if usable else "", _blank(fy.net_income)])
    return rows


def price(ticker: str) -> float:
    """Return the snapshot close price of a ticker."""
    return _price_provider().price(_ticker(ticker))


def price_date() -> str:
    """Return the date of the price snapshot as text."""
    return _price_provider().as_of()


def base_assumptions(ticker: str) -> list:
    """Return the assumptions that come from the history of the company, as key and value rows."""
    ticker = _ticker(ticker)
    history = annual_history(_sec_client().company_facts(ticker))
    return assumptions_to_rows(derive_assumptions(ticker, history))


def dcf_table(ticker: str, assumptions: list) -> list:
    """Return the projection and the value summary of a DCF."""
    ticker = _ticker(ticker)
    inputs = _inputs(ticker)
    result = run_dcf(inputs, assumptions_from_rows(_as_rows(assumptions)))
    summary = [result.pv_fcff, result.pv_terminal, result.enterprise_value, inputs.net_debt,
               result.equity_value, inputs.shares, result.value_per_share]
    rows = [["Year", *result.years], ["Revenue", *result.revenue], ["FCFF", *result.fcff], []]
    rows += [[label, value] for label, value in zip(SUMMARY_LABELS, summary)]
    return _rectangular(rows)


def dcf_value(ticker: str, assumptions: list) -> float:
    """Return the value per share of a DCF."""
    inputs = _inputs(_ticker(ticker))
    return run_dcf(inputs, assumptions_from_rows(_as_rows(assumptions))).value_per_share


def dcf_sensitivity(ticker: str, assumptions: list, waccs: list, growths: list) -> list:
    """Return the value per share for each WACC (rows) and terminal growth (columns).

    A cell whose WACC is not greater than its growth stays empty.
    """
    inputs = _inputs(_ticker(ticker))
    base = assumptions_from_rows(_as_rows(assumptions))
    wacc_values = [float(_number(w, "Each WACC")) for w in _cells(waccs)]
    growth_values = [float(_number(g, "Each growth rate")) for g in _cells(growths)]
    grid = []
    for wacc in wacc_values:
        row: list = []
        for growth in growth_values:
            if wacc > growth:
                row.append(sensitivity(inputs, base, [wacc], [growth])[0][0])
            else:
                row.append("")
        grid.append(row)
    return grid


def comps_table(ticker: str, peers: list) -> list:
    """Return the multiples of each peer, then the value per share that the peers imply."""
    ticker = _ticker(ticker)
    sec, prices = _sec_client(), _price_provider()
    rows = [list(COMPS_HEADER)]
    peer_rows = []
    for peer in (_ticker(p) for p in _cells(peers)):
        facts = sec.company_facts(peer)
        newest = annual_history(facts, 1)[-1]
        quote = prices.price(peer)
        row = comp_row(peer, newest, shares_outstanding(facts), quote)
        peer_rows.append(row)
        rows.append([peer, quote, row.market_cap, _blank(row.enterprise_value),
                     _blank(row.ev_revenue), _blank(row.ev_ebitda), _blank(row.pe)])
    rows.append([])
    facts = sec.company_facts(ticker)
    inputs = latest_inputs(ticker, facts)
    try:
        low, median, high = implied_range(annual_history(facts, 1)[-1], inputs.net_debt,
                                          inputs.shares, peer_rows)
    except ValueError:
        low = median = high = ""
    rows += [["Implied value per share, low", low], ["Implied value per share, median", median],
             ["Implied value per share, high", high]]
    return _rectangular(rows)


def publish_model(name: str, ticker: str, assumptions: list, note: str) -> str:
    """Publish the assumptions as a new version of a named model and return its name and version."""
    ticker = _ticker(ticker)
    parsed = assumptions_from_rows(_as_rows(assumptions))
    version = _model_registry().publish(_name(name), ticker, parsed, _inputs(ticker), str(note),
                                        os.environ.get("DATATAILR_USER", "unknown"))
    return f"{version.name} v{version.version}"


def model_versions(name: str) -> list:
    """Return a header row and one row for each published version, oldest first."""
    rows = [list(VERSIONS_HEADER)]
    for v in _model_registry().versions(_name(name)):
        rows.append([v.version, v.author, v.created_at, v.engine, v.note])
    return rows


def model_assumptions(name: str, version: int) -> list:
    """Return the key and value rows of one version. Version 0 is the newest."""
    record = _model_registry().get(_name(name), int(_number(version, "The version")))
    return assumptions_to_rows(Assumptions(**record.assumptions))


def model_value(name: str, version: int) -> float:
    """Return the value per share of one version, from the inputs that were saved with it."""
    record = _model_registry().get(_name(name), int(_number(version, "The version")))
    return run_dcf(Inputs(**record.inputs), Assumptions(**record.assumptions)).value_per_share


def engine_version() -> str:
    """Return the version of the valuation code."""
    return valuation_desk.__version__


def _as_rows(assumptions: Any) -> list:
    """Return the assumptions as a list of rows. Excel sends one row as a flat list."""
    if isinstance(assumptions, (list, tuple)) and assumptions and not isinstance(
            assumptions[0], (list, tuple)):
        return [assumptions]
    return list(assumptions) if isinstance(assumptions, (list, tuple)) else [[assumptions]]
