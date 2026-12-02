"""ORE Desk Nightly Risk: revalue the book, compute sensitivities, run the stress scenarios.

The valuation runs first. The sensitivities of each commodity and each
stress scenario are then separate tasks, so Datatailr runs these eight in
parallel. Each task imports ORE directly. It does not call the Pricing API,
so a batch run cannot slow the interactive pricer.
"""

from datetime import datetime, timezone
from pathlib import Path

import datatailr
from datatailr import Resources, Schedule, task
from pydantic import TypeAdapter

from ore_desk.common import book as book_store
from ore_desk.common import greeks
from ore_desk.common.constants import COMMODITIES, MARKET_DATE, UNIT
from ore_desk.common.engine import OreError
from ore_desk.common.scenarios import SCENARIOS, scenario
from ore_desk.common.store import Store, default_store

REQUIREMENTS = str(Path(__file__).with_name("requirements.txt"))  # works from any folder
RISK_PREFIX = "ore-desk/risk/"
LATEST_KEY = f"{RISK_PREFIX}latest.json"

_BOOK = TypeAdapter(list[book_store.BookTrade])


def _tickets(book: list[dict], commodity: str | None = None) -> list:
    trades = _BOOK.validate_python(book)
    return [trade.ticket for trade in trades if commodity is None or trade.ticket.commodity == commodity]


# ---- the calculations, as plain functions


def compute_values(book: list[dict]) -> list[dict]:
    """The price of each trade of the book.

    One ORE run prices the whole book. If that run fails, each trade is priced
    alone. A trade that ORE cannot price gets the price None and the reason, so
    one bad trade does not stop the run.
    """
    trades = _BOOK.validate_python(book)
    tickets = [trade.ticket for trade in trades]
    try:
        prices = [(price, None) for price in greeks.price(tickets)]
    except (OreError, ValueError):
        prices = []
        for ticket in tickets:
            try:
                prices.append((greeks.price([ticket])[0], None))
            except (OreError, ValueError) as error:
                prices.append((None, str(error)))
    rows = []
    for trade, (price, error) in zip(trades, prices):
        row = {"trade_id": trade.trade_id, "product": trade.ticket.product, "commodity": trade.ticket.commodity, "price": price}
        if error:
            row["error"] = error
        rows.append(row)
    return rows


def priced_trades(book: list[dict], values: list[dict]) -> list[dict]:
    """The trades of the book that have a price. The sensitivities and the stress runs use only these."""
    priced = {row["trade_id"] for row in values if row["price"] is not None}
    return [trade for trade in book if trade["trade_id"] in priced]


def compute_sensitivities(book: list[dict], commodity: str) -> dict:
    """The delta, the vega and the delta for each futures expiry of the book, for one commodity."""
    tickets = _tickets(book, commodity)
    totals = greeks.book_greeks(tickets, commodity)
    buckets = greeks.delta_by_expiry(tickets, commodity)
    return {
        "commodity": commodity,
        "unit": UNIT[commodity],
        "delta_total": totals.delta,
        "delta_lots": totals.delta_lots,
        "gamma": totals.gamma,
        "vega": totals.vega,
        "delta_by_expiry": [[expiry.isoformat(), delta] for expiry, delta in buckets],
    }


def compute_stress(book: list[dict], scenario_name: str) -> dict:
    """The value of the book in one scenario, and the change from today's value."""
    tickets = _tickets(book)
    base = sum(greeks.price(tickets))
    total = sum(greeks.price(tickets, scenario(scenario_name).bumps))
    return {"scenario": scenario_name, "total": total, "pnl": total - base}


def build_run(
    values: list[dict],
    sensitivities: list[dict],
    stresses: list[dict],
    run_time: str,
    invalid: list[dict] | None = None,
) -> dict:
    """One risk run. `failed` lists each trade with no price: ORE could not price it, or its ticket is not valid."""
    failed = [{"trade_id": row["trade_id"], "error": row["error"]} for row in values if row["price"] is None]
    failed += [{"trade_id": item["trade_id"], "error": item["error"]} for item in invalid or []]
    return {
        "run_time": run_time,
        "market_date": MARKET_DATE.isoformat(),
        "total": sum(row["price"] for row in values if row["price"] is not None),
        "trades": values,
        "failed": failed,
        "sensitivities": sensitivities,
        "stress": stresses,
    }


def save_run(store: Store, run: dict) -> str:
    """Write the run under its own time, and again as the latest run."""
    key = f"{RISK_PREFIX}{run['run_time']}.json"
    store.put_json(key, run)
    store.put_json(LATEST_KEY, run)
    return key


# ---- the tasks


@task()
def load_book() -> dict:
    store = default_store()
    trades = [trade.model_dump(mode="json") for trade in book_store.load_book(store)]
    return {"trades": trades, "invalid": book_store.invalid_trades(store)}


@task()
def value_book(loaded: dict) -> dict:
    values = compute_values(loaded["trades"])
    return {"values": values, "priced": priced_trades(loaded["trades"], values), "invalid": loaded["invalid"]}


@task()
def sensitivities(valued: dict, commodity: str) -> dict:
    return compute_sensitivities(valued["priced"], commodity)


@task()
def stress_scenario(valued: dict, scenario_name: str) -> dict:
    return compute_stress(valued["priced"], scenario_name)


@task(memory="512m", cpu=0.25)
def publish(valued: dict, sensitivity_blocks: list, stress_rows: list) -> str:
    run_time = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run = build_run(valued["values"], sensitivity_blocks, stress_rows, run_time, valued["invalid"])
    return save_run(default_store(), run)


def _alias(prefix: str, name: str) -> str:
    return f"{prefix}_{''.join(c if c.isalnum() else '_' for c in name).lower()}"


@datatailr.workflow(
    name="ORE Desk Nightly Risk",
    schedule=Schedule(at_hours=[22], at_minutes=[0], weekdays=["Mon", "Tue", "Wed", "Thu", "Fri"], timezone="UTC"),
    resources=Resources(memory="4g", cpu=2),
    python_version="3.12",
    python_requirements=REQUIREMENTS,
)
def nightly_risk():
    valued = value_book(load_book())  # the trades that have a price go on to the risk tasks
    blocks = [sensitivities(valued, name).alias(_alias("sensitivities", name)) for name in COMMODITIES]
    rows = [stress_scenario(valued, item.name).alias(_alias("stress", item.name)) for item in SCENARIOS]
    publish(valued, blocks, rows)
