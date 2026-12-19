import csv
import hashlib
import json
from datetime import date
from decimal import Decimal as D

import pytest

from trading_advisor_3000.product_plane.common.margin_policy import load_margin_packets
from trading_advisor_3000.product_plane.data_plane.moex import rms_estimates as est
from trading_advisor_3000.product_plane.data_plane.moex.margin_states import compile_margin_states
from trading_advisor_3000.product_plane.data_plane.moex.rms_history import RiskBook


def price(**updates):
    return dict(
        {
            "assetcode": "BR",
            "contract_id": "BRU6",
            "economics_session_date": "2026-07-01",
            "effective_session_date": "2026-07-02",
            "expiration_date": "2026-07-22",
            "maturity_rank": "2",
            "session_open": "2026-07-02T03:50:00Z",
            "last_settle_price": "105",
            "front_settle": "100",
            "front_contract_id": "BRQ6",
            "front_assetcode": "BR",
            "front_maturity_rank": "1",
            "lot_volume": "10",
            "front_lot_volume": "10",
            "front_min_step": "0.05",
            "front_step_price_mc": "0.50",
            "front_quote_currency": "USD",
            "front_economics_session_date": "2026-07-01",
            "fx_mc_ts_utc": "2026-07-01T16:00:00Z",
            "fx_tc_ts_utc": "2026-07-01T11:00:00Z",
            "min_step": "0.05",
            "step_price_mc": "0.50",
            "quote_currency": "USD",
            "fx_mc": "80",
            "fx_tc": "84",
            "radius_exempt": "0",
            "addon_rate": "0.011",
            "addon_reference": "NCC-91098",
        },
        **updates,
    )


def journal(day="2026-07-01", missing=(), rate=0.1):
    for block, values in (
        ("limits", dict(mr1=rate)),
        ("staticparams", dict(radius=15, futshift=0.2)),
        ("staticparamskeyterm", dict(t=10, ir=0.12)),
        ("staticparamskeyterm", dict(t=30, ir=0.06)),
    ):
        if block not in missing:
            yield dict(
                block=block,
                values=values,
                tradedate=day,
                assetcode="BR",
                updatetime=day + "T09:00:00+03:00",
                retrieved_utc="2026-10-01T22:00:00Z",
                journal_published_utc=None,
                journal_sha256="b" * 64,
                page_sha256="d" * 64,
            )


def test_diagnostic_has_distinct_units_and_no_authority():
    result = est.estimate(RiskBook(journal()), price())
    assert result["execution_admissible"] is False
    assert result["market_rub"] == 100
    assert result["market_radius_rub"] == 115
    assert result["ir"] == 0.09
    assert result["status"] == "normal_scenario"
    assert result["ir_day"] == "2026-07-01"
    exp = (D("0.09") * 20 / 365).exp()
    assert result["normal_rub"] == pytest.approx(float((115 * exp - 105) * D("11.5")))
    assert result["addon_rub"] == pytest.approx(result["normal_rub"] + 12.65)
    assert result["tc_mc_rub"] == pytest.approx(
        float((D("115.5") * exp - 105 + D("1.155")) * D("11.5"))
    )
    assert result["sources"]["limits"]["published_utc"] is None
    other = list(journal("2026-07-02", rate=0.25))
    assert est.estimate(RiskBook([*other, *journal()]), price()) == result


def test_cold_start_and_one_session_sensitivity():
    current = list(journal(missing=("staticparamskeyterm", "staticparams")))
    result = est.estimate(RiskBook(current), price())
    assert result["status"] == "partial"
    assert result["market_rub"] == 100
    assert result["market_radius_rub"] is None
    assert result["normal_rub"] is None
    result = est.estimate(RiskBook([*journal("2026-06-30"), *current]), price())
    assert result["status"] == "prior_sensitivity"
    assert result["ir_day"] == result["radius_day"] == "2026-06-30"
    assert result["ir_age_days"] == result["radius_age_days"] == 1
    assert result["execution_admissible"] is False
    intervening = list(journal("2026-06-30", missing=("staticparamskeyterm", "staticparams")))
    assert (
        est.estimate(RiskBook([*journal("2026-06-29"), *intervening, *current]), price())["status"]
        == "partial"
    )
    no_mr = [*journal("2026-06-30"), *journal(missing=("limits",))]
    assert est.estimate(RiskBook(no_mr), price())["reason"] == "missing_mr1"


def test_invalid_or_partial_price_cannot_be_a_number():
    for change in (
        dict(session_open=""),
        dict(fx_mc="0"),
        dict(step_price_mc="nan"),
        dict(radius_exempt="1"),
        dict(last_settle_price="105.01"),
        dict(maturity_rank="0"),
        dict(front_min_step="0.5"),
        dict(front_assetcode="NG"),
        dict(front_maturity_rank="2"),
        dict(front_quote_currency="RUB"),
        dict(front_lot_volume="1"),
        dict(fx_mc_ts_utc="2026-07-02T09:00:00Z"),
        dict(front_contract_id="BRU6"),
    ):
        result = est.estimate(RiskBook(journal()), price(**change))
        assert result["status"] == "unavailable" and not result["execution_admissible"]
        assert result.get("normal_rub") is None


def test_no_curve_extension_and_no_requirement_for_ir_at_expiry():
    assert (
        est.estimate(RiskBook(journal()), price(expiration_date="2026-08-31"))["status"]
        == "partial"
    )
    flat = est.estimate(
        RiskBook(journal(missing=("staticparamskeyterm",))), price(expiration_date="2026-07-02")
    )
    assert flat["normal_rub"] == 115
    assert flat["ir"] is None


def test_pinned_report_incompatible_with_v8_and_labels(tmp_path, monkeypatch):
    def feed(path, pin, *, assets, start, end):
        assert assets == {"BR", "Si"} and start == end == date(2026, 7, 1)
        return journal()

    monkeypatch.setattr(est, "iter_rms_archive", feed)
    inp = tmp_path / "prices.csv"
    output = tmp_path / "result.jsonl"

    def write(row):
        with inp.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=row)
            writer.writeheader()
            writer.writerow(row)
        return hashlib.sha256(inp.read_bytes()).hexdigest()

    pin = write(price())
    with pytest.raises(ValueError):
        est.reconstruct(inp, "b" * 64, inp, "a" * 64, output)
    sha = est.reconstruct(inp, "b" * 64, inp, pin, output)
    assert json.loads(output.read_text())["status"] == "normal_scenario"
    assert sha == hashlib.sha256(output.read_bytes()).hexdigest()
    with pytest.raises(FileExistsError):
        est.reconstruct(inp, "b" * 64, inp, pin, output)
    with pytest.raises(ValueError):
        load_margin_packets(output, sha)
    with pytest.raises(ValueError):
        compile_margin_states(output, sha, tmp_path / "states.jsonl")
    with pytest.raises(ValueError):
        est.reconstruct(inp, "b" * 64, inp, write(price(initial_margin="77")), tmp_path / "bad")


def test_si_is_same_day_sensitivity_only():
    rows = list(journal(missing=("staticparams",)))
    proxy = dict(next(journal(rate=0.15)), assetcode="Si")
    future = dict(proxy, tradedate="2026-07-02")
    assert est.estimate(RiskBook([*rows, future]), price())["normal_rub"] is None
    measured = est.estimate(RiskBook([*rows, proxy]), price())
    assert measured["status"] == "proxy_sensitivity"
    assert measured["radius_basis"] == "si_mr1_sensitivity"
    assert measured["radius_pct"] == 15
    assert measured["sources"]["si_limits"]["assetcode"] == "Si"
    assert measured["normal_rub"] == est.estimate(RiskBook(journal()), price())["normal_rub"]
    assert not measured["execution_admissible"]
    assert (
        est.estimate(RiskBook([*journal(), dict(proxy, values={"mr1": 0.55})]), price())[
            "radius_basis"
        ]
        == "static"
    )


def test_exempt_rub_only_without_conflicting_observation():
    row = price(
        assetcode="MIX",
        front_assetcode="MIX",
        quote_currency="RUB",
        front_quote_currency="RUB",
        radius_exempt="1",
    )
    rows = [dict(r, assetcode="MIX") for r in journal()]
    assert est.estimate(RiskBook(rows), row)["status"] == "unavailable"
    rows[1]["values"]["radius"] = None
    result = est.estimate(RiskBook(rows), row)
    assert result["radius_basis"] == "assumed_pure_rub"
    assert result["market_radius_rub"] == result["market_rub"]
    assert result["tc_mc_rub"] is None


def test_future_limits_do_not_change_prior_session():
    rows = [*journal("2026-06-29"), *journal(missing=("staticparamskeyterm",))]
    before = est.estimate(RiskBook(rows), price())
    late = dict(next(journal("2026-06-30")), updatetime="2026-07-05T05:00:00Z")
    assert before["ir_day"] == "2026-06-29"
    assert est.estimate(RiskBook([*rows, late]), price()) == before


def test_older_stress_profiles_never_fill_missing_curve(tmp_path):
    profiles = [
        dict(
            source=str(i),
            published_on="2025-01-02",
            effective_on="2025-01-04",
            points=[dict(t=20, ir=i)],
        )
        for i in [0.09, 0.12]
    ]
    path = tmp_path / "ir.json"
    path.write_text(json.dumps(profiles))
    book = RiskBook(journal(missing=("staticparamskeyterm",)))
    with pytest.raises(ValueError):
        est._profiles(path, "a" * 64)
    shocks = est._profiles(path, hashlib.sha256(path.read_bytes()).hexdigest())
    result = est.estimate(book, price(), profiles=shocks)
    assert result["status"] == "partial" and result["normal_rub"] is None
    assert result["stress"][0]["rub"] == est.estimate(RiskBook(journal()), price())["normal_rub"]
    assert result["stress"][0]["rub"] < result["stress"][1]["rub"]
    shocks[1]["published_on"] = "2026-07-02"
    assert "stress" not in est.estimate(book, price(), profiles=shocks)
    notices = profiles + [
        dict(profiles[0], source="BR notice", assetcode="BR", scope="continuation")
    ]
    path.write_text(json.dumps(notices))
    data = est._profiles(path, hashlib.sha256(path.read_bytes()).hexdigest())
    test = est.estimate(book, price(), profiles=data)
    assert test["notice_sensitivity"]["rub"] == test["stress"][0]["rub"]
    assert test["notice_sensitivity"]["age_days"] == 543
    assert test["normal_rub"] is None
    data[2]["assetcode"] = "NG"
    assert "notice_sensitivity" not in est.estimate(book, price(), profiles=data)


def test_complete_day_never_depends_on_unrelated_older_conflict():
    older = next(journal("2026-06-30"))
    conflict = dict(older, journal_sha256="f" * 64)
    assert est.estimate(RiskBook([older, conflict, *journal()]), price()) == est.estimate(
        RiskBook(journal()), price()
    )
