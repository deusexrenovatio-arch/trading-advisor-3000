import csv
import hashlib
import json

import pytest

from trading_advisor_3000.product_plane.common.margin_policy import load_margin_packets
from trading_advisor_3000.product_plane.data_plane.moex.margin_states import compile_margin_states
from trading_advisor_3000.product_plane.data_plane.moex.rms_intraday import (
    link_notices,
    shift_sensitivity,
)

DAY = "2026-11-20"
NAME = "BR-12.26"
FIRST = "https://www.nationalclearingcentre.ru/catalog/0701/111"
SECOND = "https://www.nationalclearingcentre.com/catalog/5701/112"


def notice(**kw):
    return dict(
        dict(
            day=DAY,
            asset="BR",
            url=FIRST,
            side="down",
            rate="0.1125",
            bounds={NAME: "90.0"},
            published_at=None,
            effective_from=None,
            observed_at=None,
        ),
        **kw,
    )


def band(**kw):
    return dict(
        dict(
            day=DAY,
            asset="BR",
            contract="BRZ6",
            exchange_series=NAME,
            source_sha256="b" * 64,
            minstep="0.1",
            lowlimit="90",
            highlimit="107",
            imtime=DAY + " 12:00:00",
            observed_at=DAY + "T09:00:05Z",
        ),
        **kw,
    )


def state(**kw):
    return dict(
        dict(
            contract_id="BRZ6",
            assetcode="BR",
            effective_session_date=DAY,
            last_trade_date=DAY,
            maturity_rank=1,
            settle=100,
            normalized_spot=100,
            min_step=0.1,
            step_price_rub=1,
            mr_base=0.1,
            futshift=0.25,
            radius_pct=0,
            ir_up=0,
            ir_down=0,
            addon_up=0,
            addon_down=0,
        ),
        **kw,
    )


def pin(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(root, notices=None, bands=None, as_of=None):
    root.mkdir(exist_ok=True)
    file, prices, out = root / "n.jsonl", root / "b.csv", root / "out.json"
    records = notices if notices is not None else [notice()]
    file.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    rows = bands or [band()]
    with prices.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    sha = link_notices(file, pin(file), prices, pin(prices), out, as_of=as_of)
    assert sha == pin(out)
    result = json.loads(out.read_bytes())
    assert result["execution_admissible"] is False
    return result["observations"]


def test_date_only_is_not_a_clock_or_a_packet(tmp_path):
    (row,) = run(tmp_path)
    assert row["status"] == "matched" and row["contract"] == "BRZ6"
    assert row["published_at"] is None
    assert row["effective_from"] is None
    assert run(tmp_path / "late", as_of="2026-11-21T11:00:00+03:00") == []
    out = tmp_path / "out.json"
    with pytest.raises(ValueError):
        load_margin_packets(out, pin(out))
    with pytest.raises(ValueError):
        compile_margin_states(out, pin(out), tmp_path / "states")
    with pytest.raises(FileExistsError):
        run(tmp_path)


def test_all_clocks_before_selection(tmp_path):
    now = notice(
        published_at=DAY + "T11:59:58+03:00",
        observed_at=DAY + "T09:00:02Z",
        effective_from=DAY + "T12:00:00+03:00",
    )
    future = notice(
        url=SECOND,
        published_at=DAY + "T09:01:00Z",
        observed_at=DAY + "T09:02:00Z",
        effective_from=DAY + "T09:00:00Z",
    )
    assert run(tmp_path / "a", [now], as_of=DAY + "T09:00:01Z") == []
    (pending,) = run(tmp_path / "b", [now], as_of=DAY + "T09:00:04.999999Z")
    assert pending["status"] == "no_snapshot"
    seen = run(tmp_path / "c", [now], as_of=DAY + "T09:00:05Z")
    assert seen[0]["status"] == "matched"
    assert run(tmp_path / "d", [now, future], as_of=DAY + "T09:00:05Z") == seen
    assert all(r["status"] == "ambiguous" for r in run(tmp_path / "e", [now, future]))
    with pytest.raises(ValueError):
        run(tmp_path / "f", as_of=DAY)
    with pytest.raises(ValueError):
        run(tmp_path / "g", [dict(now, observed_at=DAY + "T08:00:00Z")])


@pytest.mark.parametrize(
    "change,status",
    [
        (dict(asset="BRM", exchange_series="BRM-12.26"), "no_snapshot"),
        (dict(day="2026-11-21"), "no_snapshot"),
        (dict(exchange_series="BR-1.27"), "no_snapshot"),
        (dict(lowlimit="89.9"), "different_bound"),
        (dict(lowlimit="", highlimit="90"), "missing_bound"),
        (dict(lowlimit="90.000000000001"), "off_grid"),
        (dict(imtime="2026-11-19 12:00:00"), "invalid_clock"),
        (dict(imtime=""), "invalid_clock"),
        (dict(imtime="2026-11-20 12:00:06"), "invalid_clock"),
    ],
)
def test_exact_scope_required(tmp_path, change, status):
    (match,) = run(tmp_path, bands=[band(**change)])
    assert match["status"] == status
    with pytest.raises(ValueError):
        shift_sensitivity(state(), [match])


@pytest.mark.parametrize(
    "changes",
    [
        dict(bounds={"BR-11.26-12.26": "2"}),
        dict(rate="NaN"),
        dict(rate="0"),
        dict(rate=True),
        dict(url="https://example.com/111"),
        dict(side=""),
        dict(initial_margin="99"),
        dict(bounds={"BRM-12.26": "90"}),
        dict(effective_from=DAY + "T12:00:00"),
    ],
)
def test_invalid_notice(tmp_path, changes):
    with pytest.raises(ValueError):
        run(tmp_path, [notice(**changes)])


def test_pins_and_duplicates(tmp_path):
    run(tmp_path)
    n, b = tmp_path / "n.jsonl", tmp_path / "b.csv"
    for i, (p, q) in enumerate([("a" * 64, pin(b)), (pin(n), "f" * 64)]):
        with pytest.raises(ValueError):
            link_notices(n, p, b, q, tmp_path / str(i))
    with pytest.raises(ValueError):
        run(tmp_path / "dup", [notice(), notice()])
    with pytest.raises(ValueError):
        run(tmp_path / "label", bands=[band(official_initial_margin="123")])
    with pytest.raises(ValueError):
        run(tmp_path / "snapshot", bands=[band(), band(contract="other")])


def test_sequential_expansions_round_each_center_and_require_every_step(tmp_path):
    first = notice()
    last = notice(url=SECOND, rate="0.125", bounds={NAME: "88"})
    rows = run(tmp_path, [last, first], [band(lowlimit="88")])
    revised = shift_sensitivity(state(), rows)
    # Half-up at each step, 100 -> 98.8 -> 97.6. A single shift would give 97.5.
    assert revised["center"] == 97.6 and revised["rate"] == 0.125
    assert revised["scenario_rub"] == 149 and revised["execution_admissible"] is False
    with pytest.raises(ValueError):
        shift_sensitivity(state(), [r for r in rows if r["url"] == SECOND])
    for key in [dict(contract_id="BRZ5"), dict(futshift=0), dict(mr_base=0.12), dict(min_step=1)]:
        with pytest.raises(ValueError):
            shift_sensitivity(state(**key), rows)


def test_up_and_no_implicit_prior_when_not_evidenced(tmp_path):
    (row,) = run(tmp_path, [notice(side="up", bounds={NAME: "107"})])
    result = shift_sensitivity(state(), [row])
    assert result["center"] == 101.3 and result["scenario_rub"] == 125.5


def test_bad_minutes_in_offset_rejected(tmp_path):
    with pytest.raises(ValueError):
        run(tmp_path, [notice(observed_at=DAY + "T11:10:01+00:99")])


def test_later_imtime_cannot_leak_even_when_receipt_is_inconsistent(tmp_path):
    fact = notice(
        published_at=DAY + "T09:00:00Z",
        effective_from=DAY + "T09:00:00Z",
        observed_at=DAY + "T09:00:02Z",
    )
    before = run(tmp_path / "a", [fact], [band(imtime=DAY + " 12:00:06")], as_of=DAY + "T09:00:05Z")
    after = run(
        tmp_path / "b",
        [fact],
        [band(imtime=DAY + " 12:01:00", lowlimit="80")],
        as_of=DAY + "T09:00:05Z",
    )
    assert before == after and before[0]["status"] == "no_snapshot"
    assert "confirmed_bound" not in before[0]


@pytest.mark.parametrize("when", ["11:58:00", "12:00:00"])
def test_known_chronology_beats_rate_sorting(tmp_path, when):
    first = notice(effective_from=DAY + "T12:00:00+03:00")
    second = notice(
        url=SECOND, rate="0.125", bounds={NAME: "88"}, effective_from=DAY + "T" + when + "+03:00"
    )
    rows = run(tmp_path, [first, second], [band(lowlimit="88")])
    with pytest.raises(ValueError, match="chronology"):
        shift_sensitivity(state(), rows)


def test_replay_measured_wheat_limit_without_backdating_it(tmp_path):
    # NCC 104287 and W4Z6 on 18 Dec. Prices in quote units, STEPPRICE in RUB.
    day = "2026-12-18"
    name = "WHEAT-12.26"
    fact = notice(
        day=day,
        asset="WHEAT",
        bounds={name: "9740"},
        rate="0.135",
        url="https://www.nationalclearingcentre.ru/catalog/0701/104287",
    )
    quote = band(
        day=day,
        asset="WHEAT",
        contract="W4Z6",
        exchange_series=name,
        minstep="10",
        lowlimit="9740.0",
        highlimit="11350.0",
        imtime=day + " 18:15:03",
        observed_at=day + "T23:03:02Z",
    )
    rows = run(tmp_path, [fact], [quote])
    result = shift_sensitivity(
        state(
            effective_session_date=day,
            last_trade_date="2026-12-30",
            contract_id="W4Z6",
            assetcode="WHEAT",
            min_step=10,
            step_price_rub=10,
            settle=10700,
            normalized_spot=10700,
            mr_base=0.12,
            ir_up=0.1,
            ir_down=0.1,
        ),
        rows,
    )
    assert result["center"] == 10540
    assert result["rate"] == 0.135
    assert result["scenario_rub"] == pytest.approx(1634.36, abs=0.01)
    assert not result["execution_admissible"]
    assert run(tmp_path / "asof", [fact], [quote], as_of=day + "T18:15:03+03:00") == []


def test_ordered_receipts_and_same_series_are_required(tmp_path):
    rows = run(
        tmp_path,
        [notice(), notice(url=SECOND, rate="0.125", bounds={NAME: "88"})],
        [band(lowlimit="88")],
    )
    assert shift_sensitivity(state(), rows) == shift_sensitivity(state(), list(reversed(rows)))
    for change in (
        dict(side="up"),
        dict(exchange_series="BR-1.27"),
        dict(bound="87"),
        dict(asset="NG"),
        dict(source_sha256="a" * 64),
    ):
        with pytest.raises(ValueError):
            shift_sensitivity(state(), [dict(rows[0], **change), rows[1]])
