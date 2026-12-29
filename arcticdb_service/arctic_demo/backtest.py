"""Store ordered futures and option legs as scalar rows. Keep daily P&L in a separate symbol."""

from math import isfinite
from numbers import Real

import pandas as pd

SECTIONS = ("starting_position", "eod_orders", "final_position")


def _number(value):
    if isinstance(value, bool) or not isinstance(value, Real) or not isfinite(value):
        raise ValueError("Expected a finite number")
    return float(value)


def flatten_positions(days):
    """Turn a daily DataFrame with three list columns into rows for one versioned write."""
    if not isinstance(days.index, pd.DatetimeIndex) or days.index.tz is None or not days.index.is_unique:
        raise ValueError("Use one timezone-aware timestamp per record")
    if days.empty or set(days.columns) != set(SECTIONS) or not days.columns.is_unique:
        raise ValueError(f"Provide nonempty records with columns {SECTIONS}. Write P&L separately.")
    rows = []
    for ts, day in days.sort_index().iterrows():
        # A marker preserves dates on which all three lists are empty.
        rows.append((ts, "day", 0, "", 0.0, "", 0.0, False, 0.0))
        for kind in SECTIONS:
            if not isinstance(day[kind], list):
                raise TypeError(f"{kind} must be a list of dictionaries")
            for ordinal, leg in enumerate(day[kind]):
                if not isinstance(leg, dict) or leg.keys() - {"contract", "size", "strike", "cp", "price"}:
                    raise ValueError("Unsupported leg fields")
                contract = leg.get("contract")
                if not isinstance(contract, str) or not contract:
                    raise ValueError("Each leg needs a contract")
                cp = leg.get("cp", "")
                if ("strike" in leg) != ("cp" in leg) or ("cp" in leg and cp not in ("C", "P")):
                    raise ValueError("Options need a strike and C or P")
                rows.append(
                    (
                        ts,
                        kind,
                        ordinal,
                        contract,
                        _number(leg.get("size")),
                        cp,
                        _number(leg.get("strike", 0)),
                        "price" in leg,
                        _number(leg.get("price", 0)),
                    )
                )
    return pd.DataFrame(
        rows, columns=["ts", "kind", "ordinal", "contract", "size", "cp", "strike", "has_price", "price"]
    ).set_index("ts")


def restore_positions(rows):
    """Rebuild lists from complete, date-bounded records, preserving leg order and empty lists."""
    days = []
    dates = []
    for ts, group in rows.groupby(level=0):
        if (group.kind == "day").sum() != 1 or not group.kind.isin(("day", *SECTIONS)).all():
            raise ValueError("Expected complete position data for each timestamp")
        day = {kind: [] for kind in SECTIONS}
        for row in group.sort_values("ordinal").itertuples():
            if row.kind == "day":
                continue
            legs = day[row.kind]
            if row.ordinal != len(legs):
                raise ValueError("Missing or duplicate leg")
            leg = {"contract": row.contract, "size": row.size}
            if row.cp:
                leg.update(cp=row.cp, strike=row.strike)
            if row.has_price:
                leg["price"] = row.price
            legs.append(leg)
        days.append(day)
        dates.append(ts)
    result = pd.DataFrame(days, columns=SECTIONS, index=pd.DatetimeIndex(dates, tz="UTC", name="ts"))
    result.attrs.update(rows.attrs)
    return result
