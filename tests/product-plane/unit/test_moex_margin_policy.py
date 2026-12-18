import hashlib
import json
from datetime import datetime

import pytest

from trading_advisor_3000.product_plane.common.margin_policy import (
    evaluate_margin,
    load_margin_packets,
    scenario_amount,
)

SCOPE = dict(
    contract_id="BRU6",
    assetcode="BR",
    clearing_type="mc",
    economics_session_date="2026-07-22",
    effective_session_date="2026-07-23",
)
START = "2026-07-23T07:00:00+03:00"
END = "2026-07-23T23:50:00+03:00"
MID = "2026-07-23T18:14:08+03:00"
ROW = dict(
    SCOPE,
    effective_from_ts=START,
    effective_to_ts=END,
    maturity_rank=2,
    mr1=0.18,
    min_step=0.01,
    step_price_rub=7.8,
    last_settle_price=90,
    expiration_date="2026-08-31",
    quote_currency="USD",
    radius_pct=15,
    spec_known=True,
    risk_known=True,
)
COMMON = dict(
    SCOPE,
    effective_from=START,
    effective_to=END,
    published_at=START,
    observed_at=START,
    source_hash="a" * 64,
)
SCENARIO = dict(
    COMMON,
    kind="scenario",
    maturity_rank=2,
    last_trade_date="2026-08-31",
    mr_base=0.18,
    mr_current=0.18,
    min_step=0.01,
    step_price_rub=7.8,
    normalized_spot=93,
    settle=90,
    center=90,
    ir_up=0.1,
    ir_down=0.1,
    addon_up=0.011,
    addon_down=0.011,
    radius_pct=15,
)
OFFICIAL = dict(COMMON, kind="official", imtime=START, initial_margin=15000)


def us(s):
    return int(datetime.fromisoformat(s).timestamp() * 1_000_000)


def amounts(*states, row=ROW):
    result = evaluate_margin(row, json.dumps(states))
    return [(v["start_us"], v["end_us"], v["amount"]) for v in result["margin_timeline"]]


def test_delayed_official_and_correction_never_rewrite_the_past():
    later = dict(OFFICIAL, observed_at=MID)
    revised = dict(later, imtime=MID, published_at=MID, initial_margin=17000)
    first = amounts(SCENARIO, later)
    assert first[0] == (us(START), us(MID), scenario_amount(SCENARIO))
    assert first[1] == (us(MID), us(END), 15000)
    assert amounts(revised, later, SCENARIO) == [first[0], (us(MID), us(END), 17000)]
    assert amounts(OFFICIAL, row=dict(ROW, risk_known=False)) == [(us(START), us(END), 15000)]
    assert not amounts(SCENARIO, row=dict(ROW, risk_known=False))


def test_new_risk_interval_ends_the_old_official_scope():
    changed = dict(SCENARIO, effective_from=MID, observed_at=MID, published_at=MID, ir_down=0.28)
    assert amounts(OFFICIAL, changed) == [
        (us(START), us(MID), 15000),
        (us(MID), us(END), scenario_amount(changed)),
    ]
    late_old = dict(OFFICIAL, observed_at="2026-07-23T20:00:00+03:00", initial_margin=1)
    assert amounts(changed, late_old) == [(us(MID), us(END), scenario_amount(changed))]


def test_no_resurrection_on_expiry_conflict_or_withdrawal():
    new = dict(
        OFFICIAL,
        effective_from=MID,
        published_at=MID,
        observed_at=MID,
        effective_to="2026-07-23T19:00:00+03:00",
        initial_margin=12000,
    )
    assert amounts(OFFICIAL, new)[-1] == (us(MID), us(new["effective_to"]), 12000)
    assert amounts(OFFICIAL, new, dict(new, initial_margin=1)) == [(us(START), us(MID), 15000)]
    stop = dict(COMMON, kind="withdraw", effective_from=MID)
    assert amounts(OFFICIAL, stop) == [(us(START), us(MID), 15000)]


@pytest.mark.parametrize(
    "changes",
    [
        {"observed_at": "2026-07-23T06:59:59+03:00"},
        {"imtime": MID},
        {"initial_margin": float("inf")},
        {"initial_margin": "1e-500"},
        {"source_hash": "x"},
        {"contract_id": "BRQ6"},
        {"clearing_type": "tc"},
        {"imtime": "2026-07-22T21:59:59+03:00"},
        {"effective_session_date": "2026-07-24"},
        {"published_at": "2026-07-23T07:00:00"},
        {"initial_margin": False},
        {"margin_calibration_factor": 1.1},
    ],
)
def test_unproved_official_cannot_admit_money(changes):
    assert not amounts(OFFICIAL | changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"min_step": 1},
        {"step_price_rub": 7.9},
        {"mr_base": 0.1},
        {"addon_down": None},
        {"radius_pct": 0},
        {"center": 90.001},
        {"settle": 91},
        {"maturity_rank": 1},
        {"last_trade_date": "2026-07-24"},
        {"normalized_spot": 10000},
    ],
)
def test_wrong_scenario_regime_cannot_admit_money(changes):
    assert not amounts(SCENARIO | changes)


def test_loader_checks_scope_and_pins(tmp_path):
    p = tmp_path / "margin.jsonl"
    row = {k: SCOPE[k] for k in ("contract_id", "effective_session_date", "economics_session_date")}
    data = (json.dumps(dict(row, states=[SCENARIO])) + "\n").encode()
    p.write_bytes(data)
    pin = hashlib.sha256(data).hexdigest()
    (packet,) = load_margin_packets(p, pin).values()
    assert evaluate_margin(ROW, packet)["model_quality"] == "scenario_no_k"
    p.write_bytes(data * 2)
    for digest in (pin, hashlib.sha256(p.read_bytes()).hexdigest()):
        with pytest.raises(ValueError):
            load_margin_packets(p, digest)
    assert load_margin_packets(None, None) == {}
    assert not amounts(row=ROW)


@pytest.mark.parametrize(
    "values,expected",
    [
        # MOEX snapshots at the amended risk boundaries. These are arithmetic
        # comparisons only. Publication and capture are not inferred from IMTIME.
        (
            dict(
                normalized_spot=101789.13506447528,
                settle=101900,
                center=100250,
                mr_base=0.13,
                mr_current=0.14625,
                ir_up=0.033,
                ir_down=0.033,
                addon_up=0,
                addon_down=0,
                min_step=10,
                step_price_rub=14.6878,
                last_trade_date="2026-09-17",
                effective_session_date="2026-06-22",
                maturity_rank=1,
            ),
            29061.72,
        ),
        (
            dict(
                normalized_spot=14870,
                settle=15630,
                center=15440,
                mr_base=0.1,
                mr_current=0.1125,
                min_step=10,
                step_price_rub=10,
                addon_up=0,
                addon_down=0,
                radius_pct=0,
                last_trade_date="2026-09-30",
                effective_session_date="2026-08-06",
            ),
            2068.77,
        ),
        (
            dict(
                normalized_spot=15380,
                settle=16580,
                center=16580,
                mr_base=0.1,
                mr_current=0.1,
                min_step=10,
                step_price_rub=10,
                addon_up=0,
                addon_down=0,
                radius_pct=0,
                ir_up=0.235,
                effective_session_date="2026-07-24",
            ),
            1986.74,
        ),
        (
            dict(
                normalized_spot=72.558757,
                settle=73.84,
                center=73.84,
                step_price_rub=7.82696,
                last_trade_date="2026-08-03",
                effective_session_date="2026-07-01",
            ),
            13184.64,
        ),
    ],
)
def test_iss_references(values, expected):
    assert scenario_amount(SCENARIO | values) == pytest.approx(expected, abs=0.01, rel=0)
