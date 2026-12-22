"""Tests for the annual history and the DCF inputs that come from SEC company facts."""

from datetime import date

import pytest

from valuation_desk.common.fundamentals import (
    FiscalYear,
    annual_history,
    derive_assumptions,
    latest_inputs,
    shares_outstanding,
)


def test_caterpillar_2025(cat):
    fy = annual_history(cat)[-1]
    assert (fy.year, fy.end.month) == (2025, 12)
    assert fy.revenue == pytest.approx(67_590, abs=10)
    assert fy.ebit == pytest.approx(11_150, abs=10)
    assert fy.capex == pytest.approx(2_820, abs=10)
    assert fy.net_income is not None  # reported under ProfitLoss


def test_fiscal_years_that_do_not_end_in_december(aapl, msft):
    assert [fy.year for fy in annual_history(aapl)] == [2021, 2022, 2023, 2024, 2025, 2026]
    assert annual_history(msft)[-1].end.month == 6
    assert annual_history(msft)[-1].d_and_a is not None


def test_share_count_after_a_split(nvda):
    assert shares_outstanding(nvda) > 20_000


def test_company_without_operating_income(de):
    with pytest.raises(
        ValueError,
        match="DE does not report operating income. Type the EBIT margin in the assumptions.",
    ):
        derive_assumptions("DE", annual_history(de))


def test_bank(jpm):
    with pytest.raises(
        ValueError,
        match="JPM does not report capital expenditure. A DCF does not fit this company.",
    ):
        derive_assumptions("JPM", annual_history(jpm))


def test_derived_assumptions_for_caterpillar(cat):
    a = derive_assumptions("CAT", annual_history(cat))
    assert a.revenue_growth == pytest.approx(0.044, abs=0.002)
    assert a.ebit_margin == pytest.approx(0.165, abs=0.002)
    assert a.tax_rate == pytest.approx(0.240, abs=0.002)
    assert (a.wacc, a.terminal_growth, a.years) == (0.085, 0.025, 5)


def test_latest_inputs_use_the_newest_year_and_the_cover_page_shares(cat):
    inputs = latest_inputs("CAT", cat)
    assert (inputs.ticker, inputs.fiscal_year) == ("CAT", 2025)
    assert inputs.revenue == pytest.approx(67_590, abs=10)
    assert inputs.shares == pytest.approx(shares_outstanding(cat))
    assert 400 < inputs.shares < 600


def test_a_company_without_revenue_gets_a_plain_sentence():
    with pytest.raises(ValueError, match="SEC has no annual revenue for this company."):
        annual_history({"facts": {"us-gaap": {}, "dei": {}}})


def _facts(revenue_rows: list[dict]) -> dict:
    unit = {"units": {"USD": revenue_rows}}
    return {"facts": {"us-gaap": {"Revenues": unit}, "dei": {}}}


def _row(start, end, value, filed, form="10-K", fp="FY"):
    return {"start": start, "end": end, "val": value, "filed": filed, "form": form, "fp": fp}


def test_the_newest_filing_wins_when_two_facts_cover_one_year():
    facts = _facts([
        _row("2024-01-01", "2024-12-31", 100_000_000, "2025-02-01"),
        _row("2024-01-01", "2024-12-31", 110_000_000, "2025-03-01", form="10-K/A"),
    ])
    assert annual_history(facts)[-1].revenue == pytest.approx(110)


def test_quarters_and_two_year_spans_are_not_annual():
    facts = _facts([
        _row("2024-01-01", "2024-12-31", 100_000_000, "2025-02-01"),
        _row("2024-10-01", "2024-12-31", 30_000_000, "2025-02-01", fp="Q4"),
        _row("2023-01-01", "2024-12-31", 200_000_000, "2025-02-01"),
        _row("2024-01-01", "2024-12-31", 90_000_000, "2025-02-01", form="10-Q"),
    ])
    history = annual_history(facts)
    assert len(history) == 1
    assert history[0].revenue == pytest.approx(100)


def test_growth_uses_the_oldest_year_when_the_history_is_short():
    facts = _facts([
        _row("2023-01-01", "2023-12-31", 100_000_000, "2024-02-01"),
        _row("2024-01-01", "2024-12-31", 110_000_000, "2025-02-01"),
    ])
    facts["facts"]["us-gaap"]["PaymentsToAcquirePropertyPlantAndEquipment"] = {"units": {"USD": [
        _row("2024-01-01", "2024-12-31", 5_000_000, "2025-02-01"),
    ]}}
    facts["facts"]["us-gaap"]["OperatingIncomeLoss"] = {"units": {"USD": [
        _row("2024-01-01", "2024-12-31", 11_000_000, "2025-02-01"),
    ]}}
    a = derive_assumptions("XYZ", annual_history(facts))
    assert a.revenue_growth == pytest.approx(0.10)
    assert a.tax_rate == 0.21  # no pretax income in the facts
    assert a.da_pct == 0.0


def test_cummins_debt_includes_leases_and_short_term_borrowing(cmi):
    fy = annual_history(cmi)[-1]
    assert fy.year == 2025
    assert fy.debt == pytest.approx(7_552, abs=5)


def _balance(tag: str, value: int, unit: str = "USD") -> dict:
    row = {"end": "2024-12-31", "val": value, "filed": "2025-02-01", "form": "10-K", "fp": "FY"}
    return {tag: {"units": {unit: [row]}}}


def test_a_year_with_only_short_term_debt_has_no_debt_value():
    facts = _facts([_row("2024-01-01", "2024-12-31", 100_000_000, "2025-02-01")])
    facts["facts"]["us-gaap"].update(_balance("ShortTermBorrowings", 5_000_000))
    assert annual_history(facts)[-1].debt is None


def test_a_fact_in_another_unit_is_ignored():
    facts = _facts([_row("2024-01-01", "2024-12-31", 100_000_000, "2025-02-01")])
    facts["facts"]["us-gaap"].update(_balance("LongTermDebt", 7_000_000, unit="EUR"))
    assert annual_history(facts)[-1].debt is None


def test_caterpillar_debt_includes_the_maturities_of_the_next_twelve_months(cat):
    debt = {fy.year: fy.debt for fy in annual_history(cat)}
    assert debt[2024] == pytest.approx(38_409, abs=1)  # the total of the 10-K for 2024
    assert debt[2025] == pytest.approx(43_330, abs=1)


def test_the_debt_of_other_companies_does_not_change(cmi, aapl, msft, nvda):
    expected = {
        "CMI": [4_164, 4_159, 7_855, 6_696, 7_059, 7_552],
        "AAPL": [124_719, 120_069, 111_088, 106_629, 98_657, 80_111],
        "MSFT": [58_146, 49_781, 47_237, 51_630, 43_151, 40_294],
        "NVDA": [6_963, 10_946, 10_953, 9_709, 8_463, 8_468],
    }
    for ticker, facts in (("CMI", cmi), ("AAPL", aapl), ("MSFT", msft), ("NVDA", nvda)):
        assert [fy.debt for fy in annual_history(facts)] == pytest.approx(expected[ticker], abs=1)


MATURITIES = "LongTermDebtMaturitiesRepaymentsOfPrincipalInNextTwelveMonths"


@pytest.mark.parametrize("tags,debt", [
    ({"LongTermDebtNoncurrent": 20, MATURITIES: 6}, 26),
    ({"LongTermDebtAndCapitalLeaseObligations": 20, MATURITIES: 6}, 26),
    ({"LongTermDebtNoncurrent": 20, "LongTermDebtCurrent": 4, MATURITIES: 6}, 24),
    ({"LongTermDebtNoncurrent": 20, "LongTermDebtAndCapitalLeaseObligationsCurrent": 3,
      MATURITIES: 6}, 23),
    ({"LongTermDebt": 30, MATURITIES: 6}, 30),
    ({"DebtAndCapitalLeaseObligations": 30, MATURITIES: 6}, 30),
    ({MATURITIES: 6}, None),
])
def test_the_maturities_count_only_for_the_non_current_branch(tags, debt):
    facts = _facts([_row("2024-01-01", "2024-12-31", 100_000_000, "2025-02-01")])
    for tag, millions in tags.items():
        facts["facts"]["us-gaap"].update(_balance(tag, millions * 1_000_000))
    assert annual_history(facts)[-1].debt == debt


def _with_flows(facts: dict, year: int, capex: int, ebit: int) -> None:
    for tag, value in (("PaymentsToAcquirePropertyPlantAndEquipment", capex),
                       ("OperatingIncomeLoss", ebit)):
        rows = facts["facts"]["us-gaap"].setdefault(tag, {"units": {"USD": []}})["units"]["USD"]
        rows.append(_row(f"{year}-01-01", f"{year}-12-31", value, f"{year + 1}-02-01"))


def test_a_year_without_revenue_is_skipped_in_the_assumptions():
    facts = _facts([_row("2023-01-01", "2023-12-31", 100_000_000, "2024-02-01"),
                    _row("2024-01-01", "2024-12-31", 0, "2025-02-01")])
    _with_flows(facts, 2023, 5_000_000, 10_000_000)
    _with_flows(facts, 2024, 1_000_000, -3_000_000)
    a = derive_assumptions("XYZ", annual_history(facts))
    assert (a.ebit_margin, a.capex_pct, a.revenue_growth) == pytest.approx((0.10, 0.05, 0.0))


def test_no_year_with_revenue_gives_a_sentence():
    facts = _facts([_row("2024-01-01", "2024-12-31", 0, "2025-02-01")])
    _with_flows(facts, 2024, 1_000_000, -3_000_000)
    with pytest.raises(ValueError, match="^XYZ has no fiscal year with revenue above zero, so the "
                                         "desk cannot derive the assumptions.$"):
        derive_assumptions("XYZ", annual_history(facts))


def _year(year: int, pretax: float | None, tax: float | None, **changes) -> FiscalYear:
    values = dict(year=year, end=date(year, 12, 31), revenue=1_000.0, ebit=150.0, d_and_a=40.0,
                  capex=50.0, tax=tax, pretax=pretax, net_income=None, cash=None, debt=None)
    values.update(changes)
    return FiscalYear(**values)


def test_a_loss_year_does_not_make_the_tax_rate_negative():
    history = [_year(2023, 100.0, 20.0), _year(2024, 120.0, 30.0), _year(2025, -50.0, 8.0)]
    a = derive_assumptions("XYZ", history)
    assert a.tax_rate == pytest.approx(0.25)


def test_a_history_with_only_loss_years_gets_the_default_tax_rate():
    history = [_year(2024, -20.0, 3.0), _year(2025, -50.0, 8.0)]
    assert derive_assumptions("XYZ", history).tax_rate == 0.21


def test_a_year_without_a_reported_tax_is_not_used_for_the_tax_rate():
    history = [_year(2024, 100.0, 30.0), _year(2025, 100.0, None)]
    assert derive_assumptions("XYZ", history).tax_rate == pytest.approx(0.30)


def test_a_tax_rate_above_the_limit_is_limited():
    assert derive_assumptions("XYZ", [_year(2025, 100.0, 60.0)]).tax_rate == 0.35


def test_a_tax_benefit_in_a_profitable_year_gives_a_tax_rate_of_zero():
    assert derive_assumptions("XYZ", [_year(2025, 100.0, -5.0)]).tax_rate == 0.0


def test_derived_assumptions_that_the_range_check_refuses_raise_a_sentence():
    history = [_year(2025, 100.0, 20.0, ebit=-2_000.0)]
    with pytest.raises(
        ValueError,
        match="The history of XYZ gives no usable starting assumptions. "
              "Type the assumptions in the range.",
    ):
        derive_assumptions("XYZ", history)


@pytest.mark.parametrize("name, expected", [
    ("cat", 0.2398), ("cmi", 0.2538), ("aapl", 0.1699), ("msft", 0.1940), ("nvda", 0.1512),
])
def test_the_tax_rates_of_the_fixture_companies_do_not_change(request, name, expected):
    facts = request.getfixturevalue(name)
    a = derive_assumptions(name.upper(), annual_history(facts))
    assert a.tax_rate == pytest.approx(expected, abs=0.00005)
