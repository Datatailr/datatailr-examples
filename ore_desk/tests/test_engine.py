import pytest

pytest.importorskip("ORE")

from ore_desk.common.engine import OreError, default_market_lines, run_many, run_ore  # noqa: E402
from ore_desk.tests.helpers import NG_PUT, black_put, bump_ng_forwards  # noqa: E402


def test_price_matches_black():
    r = run_ore([NG_PUT])
    a = r.additional["NG_PUT"]
    F, K, s, T, D = (float(a[k]) for k in ("forward", "strike", "volatility", "timeToExpiry", "discountFactor"))
    assert r.npv["NG_PUT"] == pytest.approx(-500000 * black_put(F, K, s, T, D), rel=1e-6)


def test_bad_trade_raises_with_ore_message():
    with pytest.raises(OreError, match="NYMEX:XX"):
        run_ore([NG_PUT.replace("NYMEX:NG", "NYMEX:XX")])


def test_custom_market_changes_price():
    base = run_ore([NG_PUT]).npv["NG_PUT"]
    lines = [bump_ng_forwards(line, 0.5) for line in default_market_lines()]
    assert run_ore([NG_PUT], lines).npv["NG_PUT"] != pytest.approx(base)


def test_run_many_keeps_order_and_isolation():
    jobs = [([NG_PUT], None), ([NG_PUT.replace("3.5", "4.5")], None)] * 4
    out = run_many(jobs, workers=2)
    assert [round(o.npv["NG_PUT"], 2) for o in out[:2]] * 4 == [round(o.npv["NG_PUT"], 2) for o in out]
    assert out[0].npv["NG_PUT"] != out[1].npv["NG_PUT"]


def test_one_run_takes_less_than_one_second():
    import time

    run_ore([NG_PUT])  # the first run loads the library
    start = time.perf_counter()
    run_ore([NG_PUT])
    assert time.perf_counter() - start < 1.0


def test_run_many_works_when_the_main_script_cannot_be_imported_again():
    """A job runner can start Python from a script that worker processes cannot load."""
    import subprocess
    import sys
    from pathlib import Path

    script = (
        "from ore_desk.common.engine import run_many\n"
        "from ore_desk.tests.helpers import NG_PUT\n"
        "out = run_many([([NG_PUT], None)] * 4, workers=2)\n"
        "print('DONE', len(out))\n"
    )
    root = Path(__file__).resolve().parents[2]
    done = subprocess.run([sys.executable, "-"], input=script, capture_output=True, text=True, cwd=root, timeout=90)
    assert "DONE 4" in done.stdout
    assert "Traceback" not in done.stderr
    assert done.returncode == 0
