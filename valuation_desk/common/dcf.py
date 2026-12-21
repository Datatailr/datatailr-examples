"""The discounted cash flow (DCF) math. This module only calculates and does no input or output.

A DCF values a company as the cash it will make in the future, converted to a price today.
These terms are used below:

- Free cash flow (FCFF) is the cash that is left after tax, investment and working capital.
- WACC is the weighted average cost of capital. It is the yearly rate that discounts future cash.
- Terminal value is the value of all cash after the last forecast year.
- Net debt is debt minus cash. It is taken from enterprise value to get equity value.
- Enterprise value is the value of the whole business. Equity value belongs to the shareholders.

All money amounts use one unit, for example USD millions. Shares use the same scale.
"""

from __future__ import annotations

from dataclasses import dataclass, fields


@dataclass(frozen=True)
class Assumptions:
    """The forecast assumptions. Every rate is a fraction, so 0.10 means 10 percent."""

    revenue_growth: float
    ebit_margin: float
    tax_rate: float
    da_pct: float  # Depreciation and amortization as a share of revenue.
    capex_pct: float  # Capital spending as a share of revenue.
    nwc_pct: float  # Net working capital as a share of the change in revenue.
    wacc: float
    terminal_growth: float
    years: int = 5


@dataclass(frozen=True)
class Inputs:
    """The facts about the company at the last reported fiscal year."""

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
    if inputs.shares <= 0:
        raise ValueError("The share count must be greater than zero.")
    if a.years < 1:
        raise ValueError("The model needs at least one forecast year.")
    if a.wacc <= a.terminal_growth:
        raise ValueError("WACC must be greater than terminal growth.")

    years: list[int] = []
    revenues: list[float] = []
    fcffs: list[float] = []
    pv_fcff = 0.0
    previous = inputs.revenue
    for t in range(1, a.years + 1):
        revenue = previous * (1 + a.revenue_growth)
        fcff = revenue * (a.ebit_margin * (1 - a.tax_rate) + a.da_pct - a.capex_pct) - a.nwc_pct * (
            revenue - previous
        )
        years.append(inputs.fiscal_year + t)
        revenues.append(revenue)
        fcffs.append(fcff)
        pv_fcff += fcff / (1 + a.wacc) ** t
        previous = revenue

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
    """Return the value per share with one row for each WACC and one column for each growth rate."""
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


def assumptions_from_rows(rows: list) -> Assumptions:
    """Read assumptions from [key, value] rows, as Excel sends them.

    Empty rows are ignored. Keys may have spaces or capital letters. Excel sends every number as a
    float, so the year count is converted to an integer.
    """
    names = [f.name for f in fields(Assumptions)]
    values: dict[str, float] = {}
    for row in rows:
        key = row[0] if len(row) > 0 else None
        value = row[1] if len(row) > 1 else None
        if _is_empty(key) and _is_empty(value):
            continue
        key = str(key).strip().lower()
        if key not in names:
            raise ValueError(f"Unknown assumption: {key}.")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"The assumption {key} must be a number.")
        values[key] = value
    required = [n for n in names if n != "years"]
    for name in required:
        if name not in values:
            raise ValueError(f"Missing assumption: {name}.")
    if "years" in values:
        values["years"] = int(values["years"])
    return Assumptions(**values)


def _is_empty(cell: object) -> bool:
    return cell is None or (isinstance(cell, str) and not cell.strip())
