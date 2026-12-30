"""Download the SEC company facts of seven companies and keep only what the tests need.

Run it from the repository root. It is the only code of the template that contacts the network:

    .venv/bin/python -m valuation_desk.tests.fixtures.make_fixtures

The tests read only the files that this script writes. Each file keeps the JSON shape of the SEC
"company facts", but only the tags of the fundamentals module, the annual filings since 2018 and
the share count of the cover page.
"""

from __future__ import annotations

import json
from pathlib import Path

from valuation_desk.common.fundamentals import ALL_TAGS, ANNUAL_FORMS, SHARES_TAG
from valuation_desk.common.sec import SecClient
from valuation_desk.common.store import MemoryStore

TICKERS = ("CAT", "CMI", "AAPL", "MSFT", "NVDA", "DE", "JPM")
FIRST_END = "2018-01-01"
MAX_BYTES = 200_000
FIXTURE_DIR = Path(__file__).parent


def trim(facts: dict) -> dict:
    """Return a copy of company facts that holds only the tags and the filings that the tests use."""
    kept_gaap = {tag: _trim_tag(facts["facts"]["us-gaap"][tag], annual_only=True)
                 for tag in ALL_TAGS if tag in facts["facts"]["us-gaap"]}
    dei = facts["facts"].get("dei", {})
    kept_dei = {SHARES_TAG: _trim_tag(dei[SHARES_TAG], annual_only=False)} if SHARES_TAG in dei else {}
    return {
        "cik": facts["cik"],
        "entityName": facts["entityName"],
        "facts": {"us-gaap": kept_gaap, "dei": kept_dei},
    }


def _trim_tag(node: dict, annual_only: bool) -> dict:
    units = {}
    for unit, rows in node["units"].items():
        kept = [
            {key: row[key] for key in ("start", "end", "val", "form", "fp", "filed") if key in row}
            for row in rows
            if row["end"] >= FIRST_END and (not annual_only or row.get("form") in ANNUAL_FORMS)
        ]
        if kept:
            units[unit] = kept
    return {"units": units}


def main() -> None:
    client = SecClient(MemoryStore(), min_interval_s=0.5)
    for ticker in TICKERS:
        text = json.dumps(trim(client.company_facts(ticker)), separators=(",", ":"))
        if len(text) >= MAX_BYTES:
            raise SystemExit(f"{ticker}.json has {len(text)} bytes. The limit is {MAX_BYTES}.")
        (FIXTURE_DIR / f"{ticker}.json").write_text(text)
        print(f"{ticker}.json {len(text)} bytes")


if __name__ == "__main__":
    main()
