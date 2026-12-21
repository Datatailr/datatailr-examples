"""Annual fundamentals of a company, read from its SEC company facts.

Company facts are the numbers that a company tagged in its filings with XBRL (a tagged format).
Each number has a tag name, for example "OperatingIncomeLoss". Companies do not all use the same
tag for the same item. For each item below, a list of tags is tried in order.

All money is in USD millions and all share counts are in millions.
These terms are used below:

- EBIT is the operating income, which is the profit before interest and tax.
- D&A is depreciation and amortization, the yearly cost of old equipment and intangible assets.
- Capex is capital expenditure, the cash that the company spends on equipment and buildings.
- Pretax income is the profit before income tax. The tax rate is the tax divided by this number.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

from valuation_desk.common.dcf import Assumptions, Inputs, check_assumptions

ANNUAL_FORMS = ("10-K", "10-K/A")
MIN_YEAR_DAYS = 350  # A 52 week year has 364 days and a 53 week year has 371 days.
MAX_YEAR_DAYS = 380
DEFAULT_TAX_RATE = 0.21
MAX_TAX_RATE = 0.35
GROWTH_YEARS = 3
MAX_GROWTH = 0.15
SHARES_TAG = "EntityCommonStockSharesOutstanding"

REVENUE_TAGS = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
    "Revenues",
    "SalesRevenueNet",
)
EBIT_TAGS = ("OperatingIncomeLoss", "OperatingIncomeLossFromContinuingOperations")
D_AND_A_TAGS = (
    "DepreciationDepletionAndAmortization",
    "DepreciationAndAmortization",
    "DepreciationAmortizationAndAccretionNet",
    "Depreciation",  # Microsoft reports its depreciation, amortization and other under this tag.
    "DepreciationExpense",
)
CAPEX_TAGS = (
    "PaymentsToAcquirePropertyPlantAndEquipment",
    "PaymentsToAcquireOtherPropertyPlantAndEquipment",
    "PaymentsToAcquireProductiveAssets",
    "PaymentsToAcquireOtherProductiveAssets",
    "CapitalExpenditures",
)
TAX_TAGS = ("IncomeTaxExpenseBenefit", "IncomeTaxExpenseBenefitContinuingOperations")
PRETAX_TAGS = (
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxes",
)
NET_INCOME_TAGS = (
    "NetIncomeLoss",
    "ProfitLoss",  # Caterpillar reports its net income under this tag.
    "NetIncomeLossAvailableToCommonStockholdersBasic",
)
CASH_TAGS = (
    "CashAndCashEquivalentsAtCarryingValue",
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
    "Cash",
)
TOTAL_DEBT_TAGS = ("LongTermDebt",)
TOTAL_DEBT_WITH_LEASES_TAGS = ("DebtAndCapitalLeaseObligations",)
LONG_DEBT_TAGS = ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations")
CURRENT_DEBT_TAGS = ("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent")
# Caterpillar reports the current part of its long-term debt only under this tag.
NEXT_YEAR_MATURITY_TAGS = ("LongTermDebtMaturitiesRepaymentsOfPrincipalInNextTwelveMonths",)
SHORT_BORROWING_TAGS = ("ShortTermBorrowings",)
SHORT_OTHER_DEBT_TAGS = ("CommercialPaper", "ShortTermBankLoansAndNotesPayable")
ALL_TAGS = tuple(dict.fromkeys(
    REVENUE_TAGS + EBIT_TAGS + D_AND_A_TAGS + CAPEX_TAGS + TAX_TAGS + PRETAX_TAGS
    + NET_INCOME_TAGS + CASH_TAGS + TOTAL_DEBT_TAGS + TOTAL_DEBT_WITH_LEASES_TAGS + LONG_DEBT_TAGS
    + CURRENT_DEBT_TAGS + NEXT_YEAR_MATURITY_TAGS + SHORT_BORROWING_TAGS + SHORT_OTHER_DEBT_TAGS
))


@dataclass(frozen=True)
class FiscalYear:
    """One fiscal year. The year is the calendar year of the end date. A value is None if absent."""

    year: int
    end: date
    revenue: float
    ebit: float | None
    d_and_a: float | None
    capex: float | None
    tax: float | None
    pretax: float | None
    net_income: float | None
    cash: float | None
    debt: float | None


def annual_history(facts: dict, years: int = 6) -> list[FiscalYear]:
    """Return the newest fiscal years of a company, oldest first.

    The revenue decides which years exist. Every other item is matched by the end date of the year.
    The debt is the long-term part plus the short-term part. The long-term part is, in this order:
    LongTermDebt; DebtAndCapitalLeaseObligations; or the non-current part (LongTermDebtNoncurrent,
    else LongTermDebtAndCapitalLeaseObligations) plus the current part. The current part is
    LongTermDebtCurrent, else LongTermDebtAndCapitalLeaseObligationsCurrent. If neither tag has a
    value for the year, the current part is
    LongTermDebtMaturitiesRepaymentsOfPrincipalInNextTwelveMonths when it is reported. The
    short-term part is ShortTermBorrowings. If that is missing, it is CommercialPaper plus
    ShortTermBankLoansAndNotesPayable, each when reported. If a year has no long-term part, the
    debt of that year is None, because the short-term part alone would understate it.
    """
    revenue = _flows(facts, REVENUE_TAGS)
    if not revenue:
        raise ValueError("SEC has no annual revenue for this company.")
    ebit = _flows(facts, EBIT_TAGS)
    d_and_a = _flows(facts, D_AND_A_TAGS)
    capex = _flows(facts, CAPEX_TAGS)
    tax = _flows(facts, TAX_TAGS)
    pretax = _flows(facts, PRETAX_TAGS)
    net_income = _flows(facts, NET_INCOME_TAGS)
    cash = _balances(facts, CASH_TAGS)
    debt = _debt(facts)

    history = []
    for end in sorted(revenue)[-years:]:
        history.append(FiscalYear(
            year=end.year, end=end, revenue=revenue[end], ebit=ebit.get(end),
            d_and_a=d_and_a.get(end), capex=capex.get(end), tax=tax.get(end),
            pretax=pretax.get(end), net_income=net_income.get(end), cash=cash.get(end),
            debt=debt.get(end),
        ))
    return history


def shares_outstanding(facts: dict) -> float:
    """Return the newest share count of the cover page of a filing, in millions.

    The cover page count is used because older counts in the history do not match the
    current share price after a stock split.
    """
    rows = _units(facts, "dei", SHARES_TAG, "shares")
    if not rows:
        raise ValueError("SEC has no share count for this company.")
    newest = max(rows, key=lambda row: (row["end"], row["filed"]))
    return newest["val"] / 1_000_000


def latest_inputs(ticker: str, facts: dict) -> Inputs:
    """Return the DCF inputs of the newest fiscal year. A missing cash or debt counts as zero."""
    newest = annual_history(facts, years=1)[-1]
    net_debt = (newest.debt or 0.0) - (newest.cash or 0.0)
    return Inputs(
        ticker=ticker, fiscal_year=newest.year, revenue=newest.revenue, net_debt=net_debt,
        shares=shares_outstanding(facts),
    )


def require_capex(ticker: str, fy: FiscalYear) -> None:
    """Raise a sentence if the year has no capital expenditure, as for a bank."""
    if fy.capex is None:
        raise ValueError(
            f"{ticker} does not report capital expenditure. A DCF does not fit this company."
        )


def derive_assumptions(ticker: str, history: list[FiscalYear]) -> Assumptions:
    """Derive starting assumptions for a DCF from the history of a company.

    Growth is the revenue growth per year over the last three years, limited to 0 to 15 percent.
    If the history is shorter, the oldest year is the start. With one year, the growth is 0.
    The margin, D&A share and capex share come from the newest year. A missing D&A counts as 0.
    The tax rate is tax divided by pretax income of the newest year with pretax income above zero
    and a reported tax. It is limited to 0 to 35 percent. It is 21 percent when no year has both.
    The function raises a sentence if a derived value is outside the range that the DCF accepts.
    The other values are common defaults. A year with revenue that is not
    above zero is skipped.
    """
    history = [fy for fy in history if fy.revenue > 0]
    if not history:
        raise ValueError(f"{ticker} has no fiscal year with revenue above zero, so the desk "
                         "cannot derive the assumptions.")
    newest = history[-1]
    require_capex(ticker, newest)
    if newest.ebit is None:
        raise ValueError(
            f"{ticker} does not report operating income. Type the EBIT margin in the assumptions."
        )
    start_index = max(0, len(history) - 1 - GROWTH_YEARS)
    start = history[start_index]
    periods = len(history) - 1 - start_index
    growth = 0.0
    if periods > 0 and start.revenue > 0:
        growth = (newest.revenue / start.revenue) ** (1 / periods) - 1
    growth = min(max(growth, 0.0), MAX_GROWTH)
    tax_rate = _tax_rate(history)
    assumptions = Assumptions(
        revenue_growth=growth,
        ebit_margin=newest.ebit / newest.revenue,
        tax_rate=tax_rate,
        da_pct=(newest.d_and_a or 0.0) / newest.revenue,
        capex_pct=newest.capex / newest.revenue,
        nwc_pct=0.0,
        wacc=0.085,
        terminal_growth=0.025,
        years=5,
    )
    try:
        check_assumptions(assumptions)
    except ValueError:
        raise ValueError(f"The history of {ticker} gives no usable starting assumptions. "
                         "Type the assumptions in the range.") from None
    return assumptions


def _tax_rate(history: list[FiscalYear]) -> float:
    """Return the starting tax rate: tax divided by pretax income of the newest profitable year.

    A year counts only when its pretax income is above zero and its tax is reported. The rate is
    limited to 0 to 35 percent. If no year counts, it is 21 percent.
    """
    for fy in reversed(history):
        if fy.pretax is not None and fy.pretax > 0 and fy.tax is not None:
            return min(max(fy.tax / fy.pretax, 0.0), MAX_TAX_RATE)
    return DEFAULT_TAX_RATE


def _units(facts: dict, taxonomy: str, tag: str, unit: str = "USD") -> list[dict]:
    """Return the rows of one tag in one unit. Money uses the unit USD and shares use "shares"."""
    node = facts.get("facts", {}).get(taxonomy, {}).get(tag)
    if node is None:
        return []
    return node["units"].get(unit, [])


def _newest_by_end(rows: list[dict]) -> dict[date, float]:
    """Keep one value for each end date. When filings repeat a year, the newest filing wins."""
    best: dict[date, tuple[str, float]] = {}
    for row in rows:
        end = date.fromisoformat(row["end"])
        if end not in best or row["filed"] > best[end][0]:
            best[end] = (row["filed"], row["val"])
    return {end: value / 1_000_000 for end, (_, value) in best.items()}


def _is_annual_filing(row: dict) -> bool:
    return row.get("form") in ANNUAL_FORMS and row.get("fp") == "FY"


def _is_year_long(row: dict) -> bool:
    if "start" not in row:
        return False
    days = (datetime.fromisoformat(row["end"]) - datetime.fromisoformat(row["start"])).days
    return MIN_YEAR_DAYS <= days <= MAX_YEAR_DAYS


def _first_tag_wins(per_tag: list[dict[date, float]]) -> dict[date, float]:
    merged: dict[date, float] = {}
    for values in per_tag:
        for end, value in values.items():
            merged.setdefault(end, value)
    return merged


def _flows(facts: dict, tags: tuple[str, ...]) -> dict[date, float]:
    """Return the yearly amounts of an item, by end date. Each year uses the first tag with it."""
    return _first_tag_wins([
        _newest_by_end([
            row for row in _units(facts, "us-gaap", tag)
            if _is_annual_filing(row) and _is_year_long(row)
        ])
        for tag in tags
    ])


def _balances(facts: dict, tags: tuple[str, ...]) -> dict[date, float]:
    """Return the year end balances of an item, by end date. A balance has no start date."""
    return _first_tag_wins([
        _newest_by_end([
            row for row in _units(facts, "us-gaap", tag)
            if _is_annual_filing(row) and "start" not in row
        ])
        for tag in tags
    ])


def _debt(facts: dict) -> dict[date, float]:
    total = _balances(facts, TOTAL_DEBT_TAGS)
    total_with_leases = _balances(facts, TOTAL_DEBT_WITH_LEASES_TAGS)
    long_term = _balances(facts, LONG_DEBT_TAGS)
    current = _balances(facts, CURRENT_DEBT_TAGS)
    next_year = _balances(facts, NEXT_YEAR_MATURITY_TAGS)
    borrowings = _balances(facts, SHORT_BORROWING_TAGS)
    other_short = [_balances(facts, (tag,)) for tag in SHORT_OTHER_DEBT_TAGS]
    debt: dict[date, float] = {}
    for end in set(total) | set(total_with_leases) | set(long_term):
        if end in total:
            long_part = total[end]
        elif end in total_with_leases:
            long_part = total_with_leases[end]
        elif end in long_term:
            long_part = long_term[end] + current.get(end, next_year.get(end, 0.0))
        else:
            continue
        if end in borrowings:
            short_part = borrowings[end]
        else:
            short_part = sum(values.get(end, 0.0) for values in other_short)
        debt[end] = long_part + short_part
    return debt
