"""The book: the trades that the desk holds. It is one JSON file in the store."""

import threading
import uuid
from datetime import datetime, timezone

from pydantic import BaseModel, TypeAdapter, ValidationError

from ore_desk.common.store import Store
from ore_desk.common.tickets import (
    AveragePriceOption,
    EuropeanOption,
    OptionStrip,
    Swap,
    Swaption,
    Ticket,
)

BOOK_KEY = "ore-desk/book.json"
CODE = {"NYMEX:NG": "NG", "NYMEX:CL": "WTI", "ICE:B": "BRT"}
SAMPLE_TIME = "2025-02-10T00:00:00Z"


class BookTrade(BaseModel):
    trade_id: str
    ticket: Ticket
    added_by: str
    added_at: str  # UTC, ISO 8601


_TRADE = TypeAdapter(BookTrade)
# The app is one process. This lock makes each change of the book one step: read, change, write.
# Two processes that change the book at the same time can still lose a trade.
_LOCK = threading.Lock()

NG, WTI, BRT = "NYMEX:NG", "NYMEX:CL", "ICE:B"


def sample_book() -> list[BookTrade]:
    """A small book of a desk that sells gas to utilities and hedges oil producers.

    The tickets are made here and not at import, so a new market date cannot break the import.
    """
    sample = [
        ("NG-OPT-01", EuropeanOption(commodity=NG, quantity=1_000_000, option_type="call", position="long", strike=4.0, expiry="2025-11-24")),
        ("NG-OPT-02", EuropeanOption(commodity=NG, quantity=1_000_000, option_type="put", position="short", strike=3.0, expiry="2025-11-24")),
        ("NG-STRIP-01", OptionStrip(commodity=NG, quantity=300_000, option_type="call", position="long", strike=4.5, first_month="2025-11", last_month="2026-03")),
        ("NG-SWAP-01", Swap(commodity=NG, quantity=310_000, pay_fixed=True, fixed_price=3.8, first_month="2026-01", last_month="2026-12")),
        ("NG-SWPN-01", Swaption(commodity=NG, quantity=310_000, position="long", pay_fixed=True, exercise="2025-12-15", fixed_price=4.0, first_month="2026-01", last_month="2026-12")),
        ("WTI-APO-01", AveragePriceOption(commodity=WTI, quantity=100_000, option_type="put", position="long", strike=68.0, start="2025-09-01", end="2025-09-30")),
        ("WTI-SWAP-01", Swap(commodity=WTI, quantity=50_000, pay_fixed=False, fixed_price=69.5, first_month="2025-07", last_month="2025-12")),
        ("WTI-OPT-01", EuropeanOption(commodity=WTI, quantity=200_000, option_type="call", position="short", strike=80.0, expiry="2026-06-16")),
        ("WTI-SWPN-01", Swaption(commodity=WTI, quantity=50_000, position="short", pay_fixed=False, exercise="2026-06-15", fixed_price=65.0, first_month="2026-07", last_month="2027-06")),
        ("BRT-APO-01", AveragePriceOption(commodity=BRT, quantity=150_000, option_type="call", position="long", strike=76.0, start="2025-10-01", end="2025-10-31")),
        ("BRT-STRIP-01", OptionStrip(commodity=BRT, quantity=60_000, option_type="put", position="long", strike=68.0, first_month="2026-01", last_month="2026-06")),
        ("BRT-SWAP-01", Swap(commodity=BRT, quantity=40_000, pay_fixed=True, fixed_price=71.0, first_month="2026-01", last_month="2026-12")),
    ]
    return [BookTrade(trade_id=trade_id, ticket=ticket, added_by="sample", added_at=SAMPLE_TIME) for trade_id, ticket in sample]


def _load_raw(store: Store) -> list[dict]:
    """The saved book as plain dicts. The first load writes the sample book. A saved empty book stays empty."""
    saved = store.get_json(BOOK_KEY)
    if saved is None:
        saved = [trade.model_dump(mode="json") for trade in sample_book()]
        store.put_json(BOOK_KEY, saved)
    return saved


def _split(raw: list[dict]) -> tuple[list[BookTrade], list[dict]]:
    """The trades that still pass the ticket checks, and the saved items that do not."""
    valid, invalid = [], []
    for item in raw:
        try:
            valid.append(_TRADE.validate_python(item))
        except ValidationError as error:
            reason = str(error.errors()[0].get("msg", "not a valid trade")).removeprefix("Value error, ")
            shown = item if isinstance(item, dict) else {}
            invalid.append({
                "trade_id": str(shown.get("trade_id", "")),
                "ticket": shown.get("ticket"),
                "added_by": str(shown.get("added_by", "")),
                "added_at": str(shown.get("added_at", "")),
                "error": reason,
            })
    return valid, invalid


def load_book(store: Store) -> list[BookTrade]:
    """The trades of the book that pass the ticket checks."""
    with _LOCK:
        raw = _load_raw(store)
    return _split(raw)[0]


def invalid_trades(store: Store) -> list[dict]:
    """Saved trades that no longer pass the ticket checks, each with the reason. The page can still remove them."""
    with _LOCK:
        raw = _load_raw(store)
    return _split(raw)[1]


def add_trade(store: Store, ticket, user: str) -> BookTrade:
    trade = BookTrade(
        trade_id=f"{CODE[ticket.commodity]}-{ticket.product.upper()}-{uuid.uuid4().hex[:6]}",
        ticket=ticket,
        added_by=user,
        added_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    with _LOCK:
        store.put_json(BOOK_KEY, [*_load_raw(store), trade.model_dump(mode="json")])
    return trade


def remove_trade(store: Store, trade_id: str) -> bool:
    """Remove one trade. False if the book has no trade with this id."""
    with _LOCK:
        raw = _load_raw(store)
        kept = [item for item in raw if not (isinstance(item, dict) and item.get("trade_id") == trade_id)]
        if len(kept) == len(raw):
            return False
        store.put_json(BOOK_KEY, kept)
    return True
