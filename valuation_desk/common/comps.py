"""Trading comparables: value a company from the price multiples of similar listed companies.

All money is in USD millions, except a price, which is in USD per share.
These terms are used below:

- Market cap is the value of all shares at the share price.
- Enterprise value (EV) is the market cap plus debt minus cash. It is the price of the whole business.
- EBITDA is the operating income plus depreciation and amortization. It is a measure of cash profit.
- A multiple is a value divided by a figure of the company, for example EV divided by EBITDA.
- P/E is the market cap divided by the net income. It shows what investors pay for one dollar of profit.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass

from valuation_desk.common.fundamentals import FiscalYear


@dataclass(frozen=True)
class CompRow:
    """The multiples of one peer. A multiple is None when the peer does not give the inputs."""

    ticker: str
    market_cap: float
    enterprise_value: float | None
    ev_revenue: float | None
    ev_ebitda: float | None
    pe: float | None


def comp_row(ticker: str, fy: FiscalYear, shares: float, price: float) -> CompRow:
    """Return the multiples of one peer from its newest fiscal year, its shares and its price.

    A missing cash counts as zero. A missing debt gives no enterprise value and no EV multiple,
    because a wrong enterprise value is worse than an empty cell. The P/E is None when the net
    income is missing or not positive. The EV/EBITDA is None when the EBITDA is missing or not
    positive. The EV/Revenue is None when the revenue is missing or not positive.
    """
    market_cap = shares * price
    enterprise_value = None
    ev_revenue = None
    ev_ebitda = None
    if fy.debt is not None:
        enterprise_value = market_cap + fy.debt - (fy.cash or 0.0)
        if fy.revenue is not None and fy.revenue > 0:
            ev_revenue = enterprise_value / fy.revenue
        if fy.ebit is not None and fy.d_and_a is not None:
            ebitda = fy.ebit + fy.d_and_a
            if ebitda > 0:
                ev_ebitda = enterprise_value / ebitda
    pe = None
    if fy.net_income is not None and fy.net_income > 0:
        pe = market_cap / fy.net_income
    return CompRow(ticker, market_cap, enterprise_value, ev_revenue, ev_ebitda, pe)


def implied_range(
    target: FiscalYear, target_net_debt: float, target_shares: float, peers: list[CompRow]
) -> tuple[float, float, float]:
    """Return the low, median and high value per share of the target from the peer EV/EBITDA.

    Each multiple gives an enterprise value (multiple times the EBITDA of the target). The net debt
    is taken off to get the equity value, which is divided by the shares. Peers without an
    EV/EBITDA multiple are skipped. A target with EBITDA that is not positive gets a sentence,
    because a multiple of it gives no value.
    """
    if target_shares <= 0:
        raise ValueError("The share count must be greater than zero.")
    if target.ebit is None or target.d_and_a is None:
        raise ValueError(
            "The company does not report the items of EBITDA. A comps range is not available."
        )
    multiples = [peer.ev_ebitda for peer in peers if peer.ev_ebitda is not None]
    if not multiples:
        raise ValueError("No peer has an EV/EBITDA multiple.")
    ebitda = target.ebit + target.d_and_a
    if ebitda <= 0:
        raise ValueError(
            "The EBITDA of this company is not positive, so the peer multiples give no value."
        )
    values = [(m * ebitda - target_net_debt) / target_shares for m in multiples]
    return min(values), statistics.median(values), max(values)
