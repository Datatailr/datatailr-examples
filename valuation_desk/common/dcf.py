"""The discounted cash flow (DCF) math. This module only calculates and does no input or output.

A DCF values a company as the cash it will make in the future, converted to a price today.
These terms are used below:

- Free cash flow (FCFF) is the cash that is left after tax, investment and working capital.
- WACC is the weighted average cost of capital. It is the yearly rate that discounts future cash.
- Terminal value is the value of all cash after the last forecast year.
- EBIT is the profit before interest and tax. The EBIT margin is EBIT divided by revenue.
- D&A is depreciation and amortization, the yearly cost of old equipment and intangible assets.
  The D&A share is D&A divided by revenue.
- EBITDA is the profit before interest, tax, depreciation and amortization. For a forecast year
  it is the revenue times the sum of the EBIT margin and the D&A share.
- Net debt is debt minus cash. It is taken from enterprise value to get equity value.
- Enterprise value is the value of the whole business. Equity value belongs to the shareholders.

There are two methods for the terminal value. The assumption exit_multiple picks one.

- With the value 0, the growth method applies. The cash flow of the last forecast year grows at
  the terminal growth rate without end.
- With a value above 0, the exit-multiple method applies. The terminal value is that multiple
  times the EBITDA of the last forecast year.

All money amounts use one unit, for example USD millions. Shares use the same scale.

The cash flow of each forecast year falls at the end of that year. The value is as of the last
fiscal year end, which is the date of the newest annual report.
"""

from __future__ import annotations

import math
from dataclasses import MISSING, dataclass, fields

MAX_YEARS = 50
MAX_EXIT_MULTIPLE = 100
PERCENT_HINT = "Type 0.085 for 8.5 percent."


@dataclass(frozen=True)
class Assumptions:
    """The forecast assumptions. Every rate is a fraction, so 0.10 means 10 percent.

    A field that a later engine adds must have a default, so that older records still load.
    """

    revenue_growth: float
    ebit_margin: float
    tax_rate: float
    da_pct: float  # Depreciation and amortization as a share of revenue.
    capex_pct: float  # Capital spending as a share of revenue.
    nwc_pct: float  # Net working capital as a share of the change in revenue.
    wacc: float
    terminal_growth: float
    years: int = 5
    exit_multiple: float = 0.0  # A multiple of EBITDA. 0 means the growth method.


@dataclass(frozen=True)
class Inputs:
    """The facts about the company at the last reported fiscal year.

    A field that a later engine adds must have a default, so that older records still load.
    """

    ticker: str
    fiscal_year: int
    revenue: float
    net_debt: float
    shares: float


@dataclass(frozen=True)
class DcfResult:
    """The projection and the value. The lists have one entry for each forecast year."""

    years: list[int]
    revenue: list[float]
    fcff: list[float]
    pv_fcff: float
    pv_terminal: float
    enterprise_value: float
    equity_value: float
    value_per_share: float


def run_dcf(inputs: Inputs, a: Assumptions) -> DcfResult:
    """Project the cash flows and discount them to a value per share."""
    check_assumptions(a)
    if inputs.shares <= 0:
        raise ValueError("The share count must be greater than zero.")

    years: list[int] = []
    revenues: list[float] = []
    fcffs: list[float] = []
    pv_fcff = 0.0
    previous = inputs.revenue
    for t in range(1, int(a.years) + 1):
        revenue = previous * (1 + a.revenue_growth)
        fcff = revenue * (a.ebit_margin * (1 - a.tax_rate) + a.da_pct - a.capex_pct) - a.nwc_pct * (
            revenue - previous
        )
        years.append(inputs.fiscal_year + t)
        revenues.append(revenue)
        fcffs.append(fcff)
        pv_fcff += fcff / (1 + a.wacc) ** t
        previous = revenue

    if a.exit_multiple > 0:
        terminal = a.exit_multiple * revenues[-1] * (a.ebit_margin + a.da_pct)
    else:
        terminal = fcffs[-1] * (1 + a.terminal_growth) / (a.wacc - a.terminal_growth)
    pv_terminal = terminal / (1 + a.wacc) ** a.years
    enterprise_value = pv_fcff + pv_terminal
    equity_value = enterprise_value - inputs.net_debt
    return DcfResult(
        years=years,
        revenue=revenues,
        fcff=fcffs,
        pv_fcff=pv_fcff,
        pv_terminal=pv_terminal,
        enterprise_value=enterprise_value,
        equity_value=equity_value,
        value_per_share=equity_value / inputs.shares,
    )


def sensitivity(
    inputs: Inputs, a: Assumptions, waccs: list[float], growths: list[float]
) -> list[list[float]]:
    """Return the value per share with one row for each WACC and one column for each growth rate.

    With exit_multiple above 0, the growth rate does not change the value.
    """
    return [
        [run_dcf(inputs, _with_rates(a, wacc, growth)).value_per_share for growth in growths]
        for wacc in waccs
    ]


def _with_rates(a: Assumptions, wacc: float, growth: float) -> Assumptions:
    values = {f.name: getattr(a, f.name) for f in fields(Assumptions)}
    values.update(wacc=wacc, terminal_growth=growth)
    return Assumptions(**values)


def assumptions_to_rows(a: Assumptions) -> list:
    """Return one [key, value] list for each field, in the field order."""
    return [[f.name, getattr(a, f.name)] for f in fields(Assumptions)]


def check_value(key: str, value: object) -> None:
    """Raise a sentence if one assumption value is outside its range.

    Every rate is a fraction above -1 and below 1. The WACC is above 0 and the tax rate is not
    negative. The year count is a whole number from 1 to 50. The exit multiple is a number from
    0 to 100.
    """
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value)):
        raise ValueError(f"{key} must be a number.")
    if key == "years":
        if value != int(value) or not 1 <= value <= MAX_YEARS:
            raise ValueError(f"years must be a whole number from 1 to {MAX_YEARS}.")
        return
    if key == "exit_multiple":
        if not 0 <= value <= MAX_EXIT_MULTIPLE:
            raise ValueError(f"exit_multiple must be a number from 0 to {MAX_EXIT_MULTIPLE}. "
                             "Type 0 to use the growth method.")
        return
    if not -1 < value < 1:
        raise ValueError(f"{key} must be a fraction between -1 and 1. {PERCENT_HINT}")
    if key == "wacc" and value <= 0:
        raise ValueError(f"wacc must be above 0. {PERCENT_HINT}")
    if key == "tax_rate" and value < 0:
        raise ValueError("tax_rate must not be negative.")


def check_assumptions(a: Assumptions) -> None:
    """Raise a sentence if a value is outside its range or the WACC is not above the growth."""
    for f in fields(Assumptions):
        check_value(f.name, getattr(a, f.name))
    if a.wacc <= a.terminal_growth:
        raise ValueError("WACC must be greater than terminal growth.")


def assumptions_from_rows(rows: list) -> Assumptions:
    """Read assumptions from [key, value] rows, as Excel sends them.

    Empty rows are ignored. Keys may have spaces or capital letters. Excel sends every number as a
    float, so the year count is converted to an integer. A key that has a default, such as
    exit_multiple, may be absent.
    """
    names = [f.name for f in fields(Assumptions)]
    values: dict[str, object] = {}
    for row in rows:
        key = row[0] if len(row) > 0 else None
        value = row[1] if len(row) > 1 else None
        if _is_empty(key) and _is_empty(value):
            continue
        if _is_empty(key):
            raise ValueError("An assumption value has no key.")
        key = str(key).strip().lower()
        if key not in names:
            raise ValueError(f"Unknown assumption: {key}.")
        if key in values:
            raise ValueError(f"The assumption {key} is in the range twice.")
        values[key] = value
    required = [f.name for f in fields(Assumptions) if f.default is MISSING]
    for name in required:
        if name not in values:
            raise ValueError(f"Missing assumption: {name}.")
    assumptions = Assumptions(**values)
    check_assumptions(assumptions)
    return Assumptions(**{**values, "years": int(assumptions.years)})


class NewerRecord(ValueError):
    """A saved record has a field that this engine does not know. A newer engine wrote it."""


def assumptions_from_record(data: dict) -> Assumptions:
    """Read the assumptions of a saved model record. A missing field takes its default."""
    return _from_record(Assumptions, data)


def inputs_from_record(data: dict) -> Inputs:
    """Read the company inputs of a saved model record. A missing field takes its default."""
    return _from_record(Inputs, data)


def _from_record(kind: type, data: object):
    damaged = ValueError("The model record is damaged.")
    if not isinstance(data, dict):
        raise damaged
    known = {f.name for f in fields(kind)}
    for key in data:
        if key not in known:
            raise NewerRecord(f"unknown field {key}")
    for f in fields(kind):
        if f.name not in data and f.default is MISSING and f.default_factory is MISSING:
            raise damaged
    return kind(**data)


def _is_empty(cell: object) -> bool:
    return cell is None or (isinstance(cell, str) and not cell.strip())
