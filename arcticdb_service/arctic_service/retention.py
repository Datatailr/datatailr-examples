"""Rolling seven-day window for explicitly configured live feeds."""

import pandas as pd


def retain_live(db, libraries, *, apply=False, now=None):
    cutoff = (now if now is not None else pd.Timestamp.now(tz="UTC")) - pd.Timedelta(days=7)
    changes = []
    for name in libraries:
        if not db.has_library(name):
            continue
        lib = db[name]
        for symbol in sorted(lib.list_symbols()):
            first, last = lib.get_description(symbol).date_range
            if first >= cutoff:
                continue
            expired = last < cutoff
            changes.append({"library": name, "symbol": symbol, "action": "delete" if expired else "trim"})
            if apply:
                if expired:
                    lib.delete(symbol)
                else:
                    # Date ranges include both endpoints. Keep the exact boundary.
                    lib.delete_data_in_range(
                        symbol, (first, cutoff - pd.Timedelta(1, "ns")), prune_previous_versions=True
                    )
    return {"cutoff": cutoff.isoformat(), "applied": apply, "changes": changes}
