"""The fourteen worksheet functions of the desk, as plain Python functions.

The Excel add-in in valuation_desk/excel/valuation_tools.py only calls these functions. All the
logic is here, so a test can call a function without the Excel layer.

Excel sends a number as a float and a range as a list of rows. A single cell can arrive as a bare
value. Every table that goes back to Excel has rows of equal length, and a missing number is an
empty text. Money is in USD millions. Every error is a ValueError with one plain sentence.
"""

from __future__ import annotations

import math
import os
import re
from datetime import datetime, timezone
from typing import Any

import valuation_desk
from valuation_desk.common.comps import comp_row, implied_range
from valuation_desk.common.dcf import (Inputs, assumptions_from_record, assumptions_from_rows,
                                       assumptions_to_rows, check_value, run_dcf, sensitivity)
from valuation_desk.common.fundamentals import (annual_history, derive_assumptions,
                                                latest_inputs, require_capex, shares_outstanding)
from valuation_desk.common.models import ModelRegistry
from valuation_desk.common.prices import PriceProvider, SnapshotPrices
from valuation_desk.common.sec import SecClient, clean_ticker
from valuation_desk.common.store import TextStore, default_store

FINANCIALS_HEADER = ["Fiscal year", "Revenue", "EBIT", "D&A", "Capex", "Tax rate", "Net income"]
COMPS_HEADER = ["Ticker", "Price", "Market cap", "Enterprise value", "EV/Revenue", "EV/EBITDA",
                "P/E"]
VERSIONS_HEADER = ["Version", "Author", "Published (UTC)", "Engine", "Note"]

_store: TextStore | None = None
_prices: PriceProvider | None = None
_sec: SecClient | None = None
_registry: ModelRegistry | None = None


def _environment() -> str:
    return os.environ.get("DATATAILR_JOB_ENVIRONMENT", "dev").lower()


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
    """Return a cell as a finite number, or raise a sentence that names the cell."""
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value)):
        raise ValueError(f"{label} must be a number.")
    return value


def _version(value: Any) -> int:
    """Return a version cell as a whole number. Excel sends 1 as 1.0."""
    number = _number(value, "The version")
    if number != int(number):
        raise ValueError("The version must be a whole number.")
    return int(number)


def _ticker(value: Any) -> str:
    return clean_ticker(value)


def _is_blank(cell: Any) -> bool:
    return cell is None or (isinstance(cell, str) and not cell.strip())


def _cells(value: Any, keep_blanks: bool = False) -> list:
    """Flatten a range or a single cell into a list of cells.

    An empty cell is dropped, or kept as None when keep_blanks is true.
    """
    items = value if isinstance(value, (list, tuple)) else [value]
    found: list = []
    for item in items:
        if isinstance(item, (list, tuple)):
            found.extend(_cells(item, keep_blanks))
        elif not _is_blank(item):
            found.append(item)
        elif keep_blanks:
            found.append(None)
    return found


def _blank(value: Any) -> Any:
    """Excel gets an empty text, never None, for a missing number."""
    return "" if value is None else value


def _rectangular(rows: list[list]) -> list[list]:
    width = max(len(row) for row in rows)
    return [list(row) + [""] * (width - len(row)) for row in rows]


def _inputs(ticker: str) -> Inputs:
    """Return the DCF inputs, or refuse a company without capital expenditure, such as a bank."""
    facts = _sec_client().company_facts(ticker)
    require_capex(ticker, annual_history(facts, 1)[-1])
    return latest_inputs(ticker, facts)


def financials(ticker: str, years: float) -> list:
    """Return a header row and one row for each fiscal year, oldest first."""
    ticker = _ticker(ticker)
    count = _number(years, "The number of years")
    if count < 1:
        raise ValueError("The number of years must be 1 or more.")
    if count != int(count):
        raise ValueError("The number of years must be a whole number.")
    history = annual_history(_sec_client().company_facts(ticker), int(count))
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


def facts_date(ticker: str) -> str:
    """Return the UTC time of the download of the SEC data of a company, as text.

    The text has the form 2026-12-21T09:30:00Z. The desk uses a cached copy while it is fresh,
    so this time can be hours old.
    """
    ticker = _ticker(ticker)
    sec = _sec_client()
    sec.company_facts(ticker)
    fetched = sec.facts_fetched_at(ticker)
    if fetched is None:
        raise ValueError(f"There is no SEC data for {ticker}.")
    return datetime.fromtimestamp(fetched, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def base_assumptions(ticker: str) -> list:
    """Return the assumptions that come from the history of the company, as key and value rows."""
    ticker = _ticker(ticker)
    history = annual_history(_sec_client().company_facts(ticker))
    return assumptions_to_rows(derive_assumptions(ticker, history))


def dcf_table(ticker: str, assumptions: list) -> list:
    """Return the projection and the value summary of a DCF."""
    ticker = _ticker(ticker)
    inputs = _inputs(ticker)
    parsed = assumptions_from_rows(_as_rows(assumptions))
    result = run_dcf(inputs, parsed)
    method = "exit multiple" if parsed.exit_multiple > 0 else "growth method"
    summary = [("PV of cash flows", result.pv_fcff),
               (f"PV of terminal value ({method})", result.pv_terminal),
               ("Enterprise value", result.enterprise_value), ("Net debt", inputs.net_debt),
               ("Equity value", result.equity_value), ("Shares", inputs.shares),
               ("Value per share", result.value_per_share)]
    rows = [["Year", *result.years], ["Revenue", *result.revenue], ["FCFF", *result.fcff], []]
    rows += [list(pair) for pair in summary]
    return _rectangular(rows)


def dcf_value(ticker: str, assumptions: list) -> float:
    """Return the value per share of a DCF."""
    inputs = _inputs(_ticker(ticker))
    return run_dcf(inputs, assumptions_from_rows(_as_rows(assumptions))).value_per_share


def dcf_sensitivity(ticker: str, assumptions: list, waccs: list, growths: list) -> list:
    """Return the value per share for each WACC (rows) and terminal growth (columns).

    A cell whose WACC is not greater than its growth stays empty. A blank WACC cell gives a row
    of empty cells, and a blank growth cell gives a column of empty cells. Any other invalid
    value raises its sentence for the whole grid.
    """
    inputs = _inputs(_ticker(ticker))
    base = assumptions_from_rows(_as_rows(assumptions))
    wacc_values = [_rate(w, "Each WACC", "wacc") for w in _cells(waccs, keep_blanks=True)]
    growth_values = [_rate(g, "Each growth rate", "terminal_growth")
                     for g in _cells(growths, keep_blanks=True)]
    if all(w is None for w in wacc_values) or all(g is None for g in growth_values):
        raise ValueError("Give at least one WACC and one growth rate.")
    grid = []
    for wacc in wacc_values:
        row: list = []
        for growth in growth_values:
            if wacc is not None and growth is not None and wacc > growth:
                row.append(sensitivity(inputs, base, [wacc], [growth])[0][0])
            else:
                row.append("")
        grid.append(row)
    return grid


def _rate(cell: Any, label: str, key: str) -> float | None:
    """Return a rate of the grid, None for a blank cell, or raise the sentence of the rate."""
    if cell is None:
        return None
    value = float(_number(cell, label))
    check_value(key, value)
    return value


def comps_table(ticker: str, peers: list) -> list:
    """Return the multiples of each peer, then the value per share that the peers imply."""
    ticker = _ticker(ticker)
    sec, prices = _sec_client(), _price_provider()
    rows = [list(COMPS_HEADER)]
    peer_rows = []
    for peer in (_ticker(p) for p in _cells(peers)):
        try:
            facts = sec.company_facts(peer)
            newest = annual_history(facts, 1)[-1]
            shares = shares_outstanding(facts)
        except ValueError as error:
            raise ValueError(f"{peer}: {error}") from None
        try:
            quote = prices.price(peer)
        except ValueError:
            raise ValueError(f"No snapshot price for {peer}. Add it to the price file or remove "
                             "it from the peers.") from None
        row = comp_row(peer, newest, shares, quote)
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
    version = _model_registry().publish(_name(name), ticker, parsed, _inputs(ticker), _name(note),
                                        os.environ.get("DATATAILR_USER", "unknown"))
    return f"{version.name} v{version.version}"


def model_versions(name: str) -> list:
    """Return a header row and one row for each published version, oldest first.

    The name can also be the text that a publish returns, such as "CAT base v2". A formula that
    refers to the publish cell then recalculates after each publish. A name can end with a space,
    the letter v and digits. If no model has that exact name, the function tries the name without
    that ending. An unknown name gives the header only.
    """
    rows = [list(VERSIONS_HEADER)]
    registry = _model_registry()
    text = _name(name)
    versions = registry.versions(text)
    if not versions:
        stripped = re.sub(r" v\d+$", "", text)
        if stripped != text:
            versions = registry.versions(stripped)
    for v in versions:
        rows.append([v.version, v.author, v.created_at, v.engine, v.note])
    return rows


def model_assumptions(name: str, version: float) -> list:
    """Return the key and value rows of one version. Version 0 is the newest."""
    record = _model_registry().get(_name(name), _version(version))
    return assumptions_to_rows(assumptions_from_record(record.assumptions))


def model_value(name: str, version: float) -> float:
    """Return the value per share that was stored with one version at its publish.

    The number does not change when a later engine changes the math. Version 0 is the newest.
    """
    return _model_registry().get(_name(name), _version(version)).value_per_share


def engine_version() -> str:
    """Return the version of the valuation code."""
    return valuation_desk.__version__


def _as_rows(assumptions: Any) -> list:
    """Return the assumptions as a list of rows. Excel sends one row as a flat list."""
    if isinstance(assumptions, (list, tuple)) and assumptions and not isinstance(
            assumptions[0], (list, tuple)):
        return [assumptions]
    return list(assumptions) if isinstance(assumptions, (list, tuple)) else [[assumptions]]
