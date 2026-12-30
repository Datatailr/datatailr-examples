"""Fill the blob cache with the SEC data of the demo companies.

Run it once after the deploy, from the repository root:

    python -m valuation_desk.admin.precache [--environment dev] [TICKER ...]

It writes to Datatailr blob storage, because the add-in on the cluster reads blob storage.
Without a ticker, it caches Caterpillar and its four peers.
"""

import argparse
import sys

from valuation_desk.common.sec import SecClient
from valuation_desk.common.store import BlobStore, TextStore

DEFAULT_TICKERS = ["CAT", "CMI", "OSK", "TEX", "AGCO"]


def _cache(sec: SecClient, ticker: str) -> str | None:
    """Cache one ticker. Return the reason for a skip, or None when the ticker was cached."""
    try:
        sec.company_facts(ticker)
    except ValueError as error:
        return str(error)
    return None


def precache(tickers: list[str], store: TextStore, environment: str,
             sec: SecClient | None = None) -> list[str]:
    """Download and cache the SEC data of each ticker. Return the tickers that were cached."""
    sec = sec or SecClient(store, environment=environment)
    return [ticker for ticker in tickers if _cache(sec, ticker) is None]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Cache the SEC data of the demo companies.")
    parser.add_argument("--environment", default="dev", help="dev, pre or prod (default: dev)")
    parser.add_argument("tickers", nargs="*", help="the stock symbols (default: the demo list)")
    args = parser.parse_args(argv)
    sec = SecClient(BlobStore(), environment=args.environment)
    for ticker in (t.strip().upper() for t in args.tickers or DEFAULT_TICKERS):
        reason = _cache(sec, ticker)
        print(f"{ticker}: cached" if reason is None else f"{ticker}: skipped, {reason}")


if __name__ == "__main__":
    sys.exit(main())
