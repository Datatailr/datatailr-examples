"""The Valuation Desk add-in. Each Excel function calls the function of the same name in desk.py."""

from typing import Callable

from datatailr.excel import Addin

from valuation_desk.common import desk

addin = Addin("Valuation", "Company valuation from SEC filings")


def _text(call: Callable[[], str]) -> str:
    """Return the text of the call. A ValueError becomes its sentence, so the cell shows it."""
    try:
        return call()
    except ValueError as error:
        return str(error)


def _table(call: Callable[[], object]) -> list:
    """Return the table of the call. A single value becomes one cell and an error its sentence."""
    try:
        result = call()
    except ValueError as error:
        return [[str(error)]]
    return result if isinstance(result, list) else [[result]]


@addin.expose(
    description="Fiscal years of a company: revenue, EBIT, D&A, capex, tax rate and net income",
    help="ticker: the stock symbol, for example CAT. years: how many fiscal years to show, for example 6.",
)
def financials(ticker: str, years: float) -> list:
    return _table(lambda: desk.financials(ticker, years))


@addin.expose(
    description="Snapshot close price of a share in USD",
    help="ticker: the stock symbol, for example CAT.",
)
def price(ticker: str) -> list:
    return _table(lambda: desk.price(ticker))


@addin.expose(
    description="Date of the price snapshot",
    help="This function has no parameter. Example: =VALUATION.PRICEDATE().",
)
def price_date() -> str:
    return _text(lambda: desk.price_date())


@addin.expose(
    description="UTC time of the download of the SEC data of a company",
    help="ticker: the stock symbol, for example CAT. The result is text such as 2026-12-21T09:30:00Z.",
)
def facts_date(ticker: str) -> str:
    return _text(lambda: desk.facts_date(ticker))


@addin.expose(
    description="Starting DCF assumptions that come from the filings of a company",
    help="ticker: the stock symbol, for example CAT.",
)
def base_assumptions(ticker: str) -> list:
    return _table(lambda: desk.base_assumptions(ticker))


@addin.expose(
    description="DCF projection with the value summary",
    help="ticker: the stock symbol, for example CAT. assumptions: a two-column range of keys and values, for example B4:C13. The key exit_multiple is optional, and 0 means the growth method. A value above 0 sets the terminal value, the worth of the years after the forecast, to that multiple of EBITDA, the profit before interest, tax, depreciation and amortization.",
)
def dcf_table(ticker: str, assumptions: list) -> list:
    return _table(lambda: desk.dcf_table(ticker, assumptions))


@addin.expose(
    description="DCF value per share in USD",
    help="ticker: the stock symbol, for example CAT. assumptions: a two-column range of keys and values, for example B4:C13. The key exit_multiple is optional, and 0 means the growth method. A value above 0 sets the terminal value, the worth of the years after the forecast, to that multiple of EBITDA, the profit before interest, tax, depreciation and amortization.",
)
def dcf_value(ticker: str, assumptions: list) -> list:
    return _table(lambda: desk.dcf_value(ticker, assumptions))


@addin.expose(
    description="DCF value per share for a grid of WACC and terminal growth",
    help="ticker: the stock symbol, for example CAT. assumptions: a range of keys and values, for example B4:C13. The key exit_multiple is optional, and 0 means the growth method. A value above 0 sets the terminal value, the worth of the years after the forecast, to that multiple of EBITDA, the profit before interest, tax, depreciation and amortization. waccs: a range of discount rates, for example E4:E8. growths: a range of terminal growth rates, for example F3:J3. A cell stays empty when its WACC is not above its growth rate. With exit_multiple above 0, the growth rate does not change the value.",
)
def dcf_sensitivity(ticker: str, assumptions: list, waccs: list, growths: list) -> list:
    return _table(lambda: desk.dcf_sensitivity(ticker, assumptions, waccs, growths))


@addin.expose(
    description="Peer multiples and the value per share that they imply",
    help="ticker: the stock symbol, for example CAT. peers: a range of peer symbols, for example L4:L7.",
)
def comps_table(ticker: str, peers: list) -> list:
    return _table(lambda: desk.comps_table(ticker, peers))


@addin.expose(
    description="Publish the assumptions as a new version of a named model",
    help="name: the model name, for example CAT base. ticker: the stock symbol, for example CAT. assumptions: a range of keys and values, for example B4:C13. The key exit_multiple is optional, and 0 means the growth method. A value above 0 sets the terminal value, the worth of the years after the forecast, to that multiple of EBITDA, the profit before interest, tax, depreciation and amortization. note: a short comment, for example Higher WACC.",
)
def publish_model(name: str, ticker: str, assumptions: list, note: str) -> str:
    return _text(lambda: desk.publish_model(name, ticker, assumptions, note))


@addin.expose(
    description="Every published version of a model",
    help="name: the model name, for example CAT base. It can also be the cell with the publish formula.",
)
def model_versions(name: str) -> list:
    return _table(lambda: desk.model_versions(name))


@addin.expose(
    description="The assumptions of one published version",
    help="name: the model name, for example CAT base. version: the version number, for example 1. Use 0 for the newest.",
)
def model_assumptions(name: str, version: float) -> list:
    return _table(lambda: desk.model_assumptions(name, version))


@addin.expose(
    description="Value per share that one published version stored at its publish",
    help="name: the model name, for example CAT base. version: the version number, for example 1. Use 0 for the newest.",
)
def model_value(name: str, version: float) -> list:
    return _table(lambda: desk.model_value(name, version))


@addin.expose(
    description="Version of the valuation code",
    help="This function has no parameter. Example: =VALUATION.ENGINEVERSION().",
)
def engine_version() -> str:
    return _text(lambda: desk.engine_version())


def main(port=8080, ws_port=8000):
    addin.run(port, ws_port)
