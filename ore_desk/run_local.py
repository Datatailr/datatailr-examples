"""Run ORE Desk on a laptop, with no Datatailr cluster.

Run it from the repository root, in an environment that has the ORE wheel:

    python ore_desk/run_local.py          # the Pricing API on port 8811 and the app on port 8810
    python ore_desk/run_local.py risk     # one risk run of the book, saved to the local store

The local store is the folder .ore_desk_data in the working folder.
"""

import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVICE_PORT = 8811
APP_PORT = 8810


def serve() -> None:
    """Start the Pricing API in a second process and the app in this one."""
    import uvicorn

    env = {**os.environ, "PYTHONPATH": str(ROOT), "ORE_DESK_STORE": "local"}
    # Both servers listen on 127.0.0.1 only. A port that is in use stops the start with an error.
    command = (
        "import uvicorn; from ore_desk.services.pricing_api import app; "
        f"uvicorn.run(app, host='127.0.0.1', port={SERVICE_PORT})"
    )
    service = subprocess.Popen([sys.executable, "-c", command], env=env, cwd=ROOT)
    os.environ["ORE_DESK_STORE"] = "local"
    os.environ["ORE_DESK_PRICING_URL"] = f"http://127.0.0.1:{SERVICE_PORT}"
    try:
        from ore_desk.desk_app.app import app

        print(f"ORE Desk: http://127.0.0.1:{APP_PORT}")
        uvicorn.run(app, host="127.0.0.1", port=APP_PORT)
    finally:
        service.terminate()


def risk() -> None:
    """Do the work of the nightly workflow in this process."""
    from ore_desk.common import book
    from ore_desk.common.constants import COMMODITIES
    from ore_desk.common.scenarios import SCENARIOS
    from ore_desk.common.store import LocalStore
    from ore_desk.common.store import LOCAL_FOLDER
    from ore_desk.workflows import nightly_risk

    store = LocalStore(LOCAL_FOLDER)
    trades = [trade.model_dump(mode="json") for trade in book.load_book(store)]
    values = nightly_risk.compute_values(trades)
    priced = nightly_risk.priced_trades(trades, values)
    run = nightly_risk.build_run(
        values,
        [nightly_risk.compute_sensitivities(priced, name) for name in COMMODITIES],
        [nightly_risk.compute_stress(priced, scenario.name) for scenario in SCENARIOS],
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
        book.invalid_trades(store),
    )
    print(f"Saved {nightly_risk.save_run(store, run)}: {len(trades)} trades, total {run['total']:,.0f} USD")


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))  # so "python ore_desk/run_local.py" finds the package
    target = sys.argv[1] if len(sys.argv) > 1 else "serve"
    if target == "serve":
        serve()
    elif target == "risk":
        risk()
    else:
        print(__doc__)
        sys.exit(1)
