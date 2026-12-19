from __future__ import annotations

import hashlib
import json

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
    MOEX_USD_LINKED_ASSETS,
    MoexContractParameterRegime,
    compute_contract_economics,
    margin_buffer_pct,
    moex_economics_store_contract,
)


def test_historical_contract_parameter_regimes_keep_canonical_moex_parameters() -> None:
    expected = {
        "BR": (0.01, 10.0, "USD", 0.1),
        "GOLD": (0.1, 1.0, "USD", 0.1),
        "SILV": (0.01, 10.0, "USD", 0.1),
        "PLD": (0.01, 1.0, "USD", 0.01),
        "PLT": (0.1, 1.0, "USD", 0.1),
        "NG": (0.001, 100.0, "USD", 0.1),
        "SPYF": (0.01, 1.0, "USD", 0.01),
        "NASD": (1.0, 41.0, "USD", 0.01),
        "RTS": (10.0, 1.0, "USD", 0.2),
        "MIX": (25.0, 1.0, "RUB", 25.0),
        "MXI": (0.05, 1.0, "RUB", 0.5),
        "RGBI": (1.0, 1.0, "RUB", 1.0),
        "WHEAT": (10.0, 1.0, "RUB", 10.0),
    }
    actual = {
        rule.assetcode: (
            rule.min_step,
            rule.lot_volume,
            rule.quote_currency,
            rule.tick_value_quote,
        )
        for rule in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES
    }

    assert actual == expected
    assert {"PLD", "PLT"}.issubset(MOEX_USD_LINKED_ASSETS)
    legacy = [
        r for r in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES if r.rule_id.endswith("2026-v1")
    ]
    assert len(legacy) == 13
    assert all(r.effective_from == "2022-06-17" and r.effective_to == "2026-06-16" for r in legacy)


def test_pre2020_regimes_require_dated_evidence_and_keep_later_regimes() -> None:
    early = [
        r for r in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES if r.rule_id.endswith("pre2020-v1")
    ]
    assert {r.assetcode: r.effective_from for r in early} == {
        "BR": "2018-06-26",
        "GOLD": "2019-03-07",
        "SILV": "2019-03-07",
        "PLD": "2019-06-07",
        "PLT": "2019-06-07",
        "RTS": "2018-01-10",
        "MIX": "2019-03-07",
        "MXI": "2019-03-07",
    }
    assert all(r.effective_to == "2020-01-26" for r in early)
    assert all("ta3000-early-audit-17ab91c2" in r.source_document_id for r in early)


def test_early_parameter_regimes_are_bounded_and_do_not_overlap_existing_history() -> None:
    early = [
        r for r in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES if r.rule_id.endswith("pre2022-v1")
    ]
    assert len(early) == 11
    starts = {r.assetcode: r.effective_from for r in early}
    assert starts == {
        "BR": "2020-01-27",
        "GOLD": "2020-01-27",
        "SILV": "2020-01-27",
        "PLD": "2020-01-27",
        "PLT": "2020-01-27",
        "NG": "2020-02-03",
        "SPYF": "2021-05-25",
        "RTS": "2020-01-27",
        "MIX": "2020-01-27",
        "MXI": "2020-01-27",
        "RGBI": "2022-02-28",
    }
    assert all(r.effective_to == "2022-06-16" for r in early)
    assert all("ta3000-parameter-audit-20260929" in r.source_document_id for r in early)
    for asset in starts:
        regimes = sorted(
            (r for r in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES if r.assetcode == asset),
            key=lambda r: r.effective_from,
        )
        assert all(a.effective_to < b.effective_from for a, b in zip(regimes, regimes[1:]))


def test_br_step_price_and_margin_formula_use_moex_stepprice() -> None:
    economics = compute_contract_economics(
        contract_id="BRN6",
        instrument_id="FUT_BR",
        economics_session_date="2026-06-12",
        effective_from_ts="2026-06-12T19:00:00Z",
        min_step=0.01,
        lot_volume=10,
        fx_rate_to_rub=71.9077,
        last_settle_price=93.99,
        mr1=0.12,
        official_initial_margin=17_721.61,
        official_margin_available_ts="2026-06-12T18:45:00Z",
        radius_pct=None,
        maturity_rank=1,
        days_to_expiry=30,
        quote_currency="USD",
        official_step_price=7.19077,
    )

    assert economics["tick_value_currency"] == pytest.approx(0.1)
    assert economics["step_price_rub"] == pytest.approx(7.19077)
    assert economics["margin_formula_base"] == pytest.approx(8110.3256676)
    assert economics["margin_required_no_buffer"] is None
    assert economics["margin_buffer_pct"] == pytest.approx(0.0)
    assert economics["margin_required_estimate"] is None
    assert economics["radius_source"] == "policy_default"
    assert economics["radius_pct"] == pytest.approx(15.0)
    assert economics["model_version"] == MOEX_CONTRACT_ECONOMICS_MODEL_VERSION
    assert economics["buffer_policy_version"] == MOEX_MARGIN_BUFFER_POLICY_VERSION


def test_undated_official_observation_cannot_supply_margin() -> None:
    economics = compute_contract_economics(
        contract_id="BRN6",
        instrument_id="FUT_BR",
        economics_session_date="2026-06-12",
        effective_from_ts="2026-06-12T19:00:00Z",
        min_step=0.01,
        lot_volume=10,
        fx_rate_to_rub=71.9077,
        last_settle_price=93.99,
        mr1=0.12,
        official_initial_margin=1_000.0,
        official_margin_available_ts="2026-06-12T18:45:00Z",
        radius_pct=25.0,
        maturity_rank=1,
        days_to_expiry=30,
        quote_currency="USD",
        official_step_price=7.19077,
    )

    assert economics["margin_formula_base"] == pytest.approx(8110.3256676)
    assert economics["margin_radius_adjusted"] == pytest.approx(10137.9070845)
    assert economics["margin_required_no_buffer"] is None
    assert economics["margin_buffer_pct"] == pytest.approx(0.0)
    assert economics["margin_required_estimate"] is None
    assert economics["model_quality"] == "unavailable"


def _br_packet_inputs():
    # Historical exchange amounts, synthetic availability for the as-of tests.
    source = {
        "contract_id": "BRQ6",
        "assetcode": "BR",
        "clearing_type": "mc",
        "economics_session_date": "2026-06-30",
        "effective_session_date": "2026-07-01",
    }
    start = "2026-07-01T09:00:00+03:00"
    end = "2026-07-01T23:50:00+03:00"
    state = dict(
        source,
        effective_from=start,
        effective_to=end,
        published_at="2026-07-01T08:55:00+03:00",
        observed_at="2026-07-01T08:56:00+03:00",
        source_hash="a" * 64,
    )
    funds = dict(
        source,
        instrument_id="FUT_BR",
        effective_from_ts=start,
        effective_to_ts=end,
        expiration_date="2026-08-03",
        min_step=0.01,
        lot_volume=10,
        fx_rate_to_rub=78.2696,
        last_settle_price=73.84,
        mr1=0.18,
        radius_pct=15,
        maturity_rank=2,
        days_to_expiry=34,
        quote_currency="USD",
        official_initial_margin=999999,
        official_step_price=7.82696,
        source_flags={
            "effective_session_source": "canonical_session_calendar",
            "margin_session_end": "2026-07-01T20:50:00.000000Z",
            "contract_available_ts": start,
            "fx_capture_ts": start,
            "fx_available_ts": "2026-06-30T19:00:00+03:00",
            "risk_available_from_ts": start,
        },
    )
    scenario = dict(
        state,
        kind="scenario",
        maturity_rank=2,
        last_trade_date="2026-08-03",
        normalized_spot=72.558757,
        mr_base=0.18,
        mr_current=0.18,
        center=73.84,
        ir_up=0.1,
        ir_down=0.1,
        addon_up=0.011,
        addon_down=0.011,
        settle=73.84,
        min_step=0.01,
        step_price_rub=7.82696,
        radius_pct=15,
    )
    official = dict(
        state,
        kind="official",
        imtime="2026-07-01T08:54:00+03:00",
        initial_margin=13184.64,
        source_hash="b" * 64,
    )
    return funds, scenario, official


def test_second_expiry_uses_scenario_then_published_official_without_backfill():
    inputs, scenario, official = _br_packet_inputs()
    official["observed_at"] = "2026-07-01T09:30:00+03:00"
    packet = json.dumps([official, scenario])
    row = compute_contract_economics(**inputs, margin_packet=packet)
    assert row["model_quality"] == "scenario_no_k"
    assert row["official_initial_margin"] is None
    assert row["margin_required_estimate"] == pytest.approx(13184.6359, abs=0.0001)
    assert row["margin_required_no_buffer"] == row["margin_required_estimate"]
    assert row["margin_calibration_factor"] is None
    assert (
        row["source_document_hashes_json"]["margin_states"]
        == hashlib.sha256(packet.encode()).hexdigest()
    )
    a, b = row["source_flags_json"]["margin_timeline"]
    assert a["end_us"] == b["start_us"]
    assert b["amount"] == 13184.64
    assert b["quality"] == "official_initial_margin"


@pytest.mark.parametrize(
    "flag,invalid",
    [
        ("contract_available_ts", "2026-07-01T06:00:01Z"),
        ("effective_session_source", "calendar_day_fallback"),
        ("margin_session_end", None),
        ("margin_session_end", "2026-07-02T06:00:00.000000Z"),
        ("execution_admissible", False),
        ("fx_capture_ts", None),
        ("fx_capture_ts", "2026-06-30T15:59:59Z"),
        ("fx_available_ts", "2026-07-01T06:00:01Z"),
    ],
)
def test_unverified_spec_or_fx_cannot_supply_official_or_estimated_margin(flag, invalid):
    inputs, scenario, official = _br_packet_inputs()
    inputs["source_flags"][flag] = invalid
    row = compute_contract_economics(**inputs, margin_packet=json.dumps([scenario, official]))
    assert row["model_quality"] == "unavailable"
    assert row["margin_required_estimate"] is None
    assert row["source_flags_json"]["margin_timeline"] == []


def test_price_interval_may_span_overnight_but_margin_stops_at_confirmed_close():
    inputs, _, official = _br_packet_inputs()
    inputs["effective_to_ts"] = official["effective_to"] = "2026-07-02T06:00:00Z"
    inputs["source_flags"]["margin_session_end"] = "2026-07-01T20:50:00.000001Z"
    row = compute_contract_economics(**inputs, margin_packet=json.dumps([official]))
    assert row["effective_to_ts"] == inputs["effective_to_ts"]
    assert row["source_flags_json"]["margin_timeline"][0]["end_us"] == 1_782_939_000_000_001


def test_missing_quote_currency_cannot_bypass_fx_provenance():
    inputs, _, official = _br_packet_inputs()
    inputs.pop("quote_currency")
    inputs["source_flags"].pop("fx_capture_ts")
    row = compute_contract_economics(**inputs, margin_packet=json.dumps([official]))
    assert row["model_quality"] == "unavailable"


@pytest.mark.parametrize("missing", ["radius", "available_at"])
def test_unproved_scenario_inputs_block_only_estimates(missing):
    inputs, scenario, official = _br_packet_inputs()
    if missing == "radius":
        inputs["radius_pct"] = None
    else:
        inputs["source_flags"]["risk_available_from_ts"] = "2026-07-01T06:00:01Z"
    assert (
        compute_contract_economics(**inputs, margin_packet=json.dumps([scenario]))[
            "margin_required_estimate"
        ]
        is None
    )
    actual = compute_contract_economics(**inputs, margin_packet=json.dumps([official]))
    assert actual["model_quality"] == "official_initial_margin"
    assert actual["official_initial_margin"] == actual["margin_required_estimate"] == 13184.64


def test_historical_margin_rejects_even_timely_rank_calibration() -> None:
    economics = compute_contract_economics(
        contract_id="BRN4",
        instrument_id="FUT_BR",
        economics_session_date="2024-06-14",
        effective_from_ts="2024-06-14T19:00:00Z",
        min_step=0.01,
        lot_volume=10.0,
        fx_rate_to_rub=89.0658,
        last_settle_price=82.84,
        mr1=0.12,
        official_initial_margin=None,
        radius_pct=15.0,
        maturity_rank=3,
        days_to_expiry=184,
        quote_currency="USD",
        assetcode="BR",
        official_step_price=8.90658,
        margin_calibration_factor=1.2,
        margin_calibration_as_of_date="2024-06-14",
        margin_calibration_available_ts="2024-06-14T18:59:59Z",
        margin_calibration_assetcode="BR",
        margin_calibration_clearing_type="mc",
        margin_calibration_rank=2,
        margin_calibration_source="latest_official_nearest_rank",
    )

    for field in ("factor", "as_of_date", "rank", "source"):
        assert economics["margin_calibration_" + field] is None
    assert economics["margin_required_no_buffer"] is None
    assert economics["margin_buffer_pct"] == 0.0
    assert economics["margin_required_estimate"] is None
    assert economics["model_quality"] == "unavailable"


@pytest.mark.parametrize(
    "calibration_date,available",
    [
        ("2026-08-14", "2026-08-14T17:00:00Z"),
        ("2026-03-16", "2026-03-17T03:45:01Z"),
        ("2026-03-16", None),
        ("2026-03-13", "2026-03-13T17:00:00Z"),
        (None, "2026-03-16T18:00:00Z"),
    ],
)
def test_margin_rejects_future_stale_and_unproven_pairs(calibration_date, available):
    result = compute_contract_economics(
        contract_id="BRJ6",
        instrument_id="FUT_BR",
        economics_session_date="2026-03-16",
        effective_from_ts="2026-03-17T03:45:00Z",
        min_step=0.01,
        lot_volume=10,
        fx_rate_to_rub=80,
        last_settle_price=100,
        mr1=0.12,
        radius_pct=15,
        maturity_rank=1,
        days_to_expiry=14,
        official_initial_margin=None,
        official_step_price=8,
        quote_currency="USD",
        margin_calibration_factor=1.0352894795221979,
        margin_calibration_as_of_date=calibration_date,
        margin_calibration_rank=1,
        margin_calibration_source="latest_official_asset_rank",
        margin_calibration_available_ts=available,
        margin_calibration_assetcode="BR",
        margin_calibration_clearing_type="mc",
    )
    assert result["margin_required_estimate"] is None
    assert result["model_quality"] == "unavailable"
    assert result["margin_calibration_factor"] is None
    assert result["margin_calibration_as_of_date"] is None


def test_naz6_dated_quote_tick_survives_official_stepprice_rounding():
    regime = MoexContractParameterRegime(
        "NASD-frozen-december",
        "NASD",
        "2026-12-09",
        "2026-12-15",
        1.0,
        41.0,
        "USD",
        0.01,
        "fixture-observed-specification",
    )
    inputs = dict(
        contract_id="NAZ6",
        instrument_id="FUT_NASD",
        economics_session_date="2026-12-15",
        min_step=1.0,
        lot_volume=41.0,
        fx_rate_to_rub=83.4818,
        last_settle_price=1000,
        mr1=0.1,
        official_initial_margin=None,
        radius_pct=15,
        maturity_rank=1,
        days_to_expiry=2,
        quote_currency="USD",
        official_step_price=0.83482,
        contract_parameter_regime=regime,
    )
    row = compute_contract_economics(**inputs)
    assert row["step_price_rub"] == 0.83482
    assert row["tick_value_currency"] == 0.01
    with pytest.raises(ValueError, match="STEPPRICE"):
        compute_contract_economics(**{**inputs, "fx_rate_to_rub": 84.5449})
    for invalid in (
        {"economics_session_date": "2026-12-16"},
        {"lot_volume": 1.0},
        {"min_step": 0.1},
    ):
        with pytest.raises(ValueError, match="inapplicable"):
            compute_contract_economics(**{**inputs, **invalid})


def test_si_step_price_does_not_multiply_lot_volume_or_fx() -> None:
    economics = compute_contract_economics(
        contract_id="SiU6",
        instrument_id="FUT_SI",
        economics_session_date="2026-07-09",
        effective_from_ts="2026-07-09T19:00:00Z",
        min_step=1.0,
        lot_volume=1_000.0,
        fx_rate_to_rub=76.4026,
        last_settle_price=77_426.0,
        mr1=0.15,
        official_initial_margin=12_316.83,
        official_margin_available_ts="2026-07-09T18:45:00Z",
        official_step_price=1.0,
        radius_pct=15.0,
        maturity_rank=1,
        days_to_expiry=70,
        quote_currency="RUB",
        assetcode="SI",
    )

    assert economics["step_price_rub"] == pytest.approx(1.0)
    assert economics["tick_value_currency"] == pytest.approx(1.0)
    assert economics["margin_formula_base"] == pytest.approx(11_613.9)
    assert economics["margin_radius_adjusted"] == pytest.approx(13_355.985)
    assert economics["margin_required_estimate"] is None


def test_pure_rub_contract_does_not_apply_currency_radius() -> None:
    economics = compute_contract_economics(
        contract_id="SBER-9.26",
        instrument_id="FUT_SBER",
        economics_session_date="2026-07-09",
        effective_from_ts="2026-07-09T19:00:00Z",
        min_step=1.0,
        lot_volume=1.0,
        fx_rate_to_rub=1.0,
        last_settle_price=100.0,
        mr1=0.10,
        official_initial_margin=0.0,
        official_step_price=1.0,
        radius_pct=25.0,
        maturity_rank=1,
        days_to_expiry=70,
        quote_currency="RUB",
        assetcode="SBER",
        margin_calibration_factor=1.0,
        margin_calibration_as_of_date="2026-07-09",
        margin_calibration_available_ts="2026-07-09T18:59:59Z",
        margin_calibration_assetcode="SBER",
        margin_calibration_clearing_type="mc",
        margin_calibration_rank=1,
        margin_calibration_source="latest_official_asset_rank",
    )

    assert economics["radius_pct"] == pytest.approx(0.0)
    assert economics["radius_source"] == "not_applicable_pure_rub"
    assert economics["margin_formula_base"] == pytest.approx(10.0)
    assert economics["margin_radius_adjusted"] == pytest.approx(10.0)
    assert economics["margin_required_estimate"] is None


def test_canonical_margin_buffer_policy_is_zero() -> None:
    assert margin_buffer_pct(
        instrument_id="FUT_SBER",
        quote_currency="RUB",
        maturity_rank=1,
        days_to_expiry=30,
    ) == pytest.approx(0.0)
    assert margin_buffer_pct(
        instrument_id="FUT_BR",
        quote_currency="USD",
        maturity_rank=1,
        days_to_expiry=30,
    ) == pytest.approx(0.0)
    assert margin_buffer_pct(
        instrument_id="FUT_SI",
        quote_currency="RUB",
        maturity_rank=1,
        days_to_expiry=30,
    ) == pytest.approx(0.0)
    assert margin_buffer_pct(
        instrument_id="FUT_BR",
        quote_currency="USD",
        maturity_rank=3,
        days_to_expiry=90,
    ) == pytest.approx(0.0)
    assert margin_buffer_pct(
        instrument_id="FUT_SBER",
        quote_currency="RUB",
        maturity_rank=1,
        days_to_expiry=121,
    ) == pytest.approx(0.0)


@pytest.mark.parametrize(
    ("field", "kwargs"),
    [
        ("MINSTEP", {"min_step": None}),
        ("LOTVOLUME", {"lot_volume": None}),
        ("FX", {"fx_rate_to_rub": None}),
        ("MR1", {"mr1": None}),
        ("STEPPRICE", {"official_step_price": None}),
    ],
)
def test_economics_fail_closed_on_missing_required_inputs(
    field: str, kwargs: dict[str, object]
) -> None:
    base = {
        "contract_id": "BRN6",
        "instrument_id": "FUT_BR",
        "economics_session_date": "2026-06-12",
        "min_step": 0.01,
        "lot_volume": 10,
        "fx_rate_to_rub": 71.9077,
        "last_settle_price": 93.99,
        "mr1": 0.12,
        "official_initial_margin": 17_721.61,
        "radius_pct": 15.0,
        "maturity_rank": 1,
        "days_to_expiry": 30,
        "quote_currency": "USD",
        "official_step_price": 7.19077,
    }
    base.update(kwargs)

    with pytest.raises(ValueError, match=field):
        compute_contract_economics(**base)


def test_economics_store_contract_declares_raw_and_canonical_side_tables() -> None:
    contract = moex_economics_store_contract()

    assert {
        "raw_moex_contract_securities",
        "raw_moex_indicative_fx_rates",
        "raw_moex_rms_limits",
        "raw_moex_rms_staticparams",
        "canonical_fx_rates",
        "canonical_asset_risk_parameters",
        "canonical_contract_economics",
    }.issubset(contract)
    assert contract["canonical_contract_economics"]["constraints"] == [
        "unique(contract_id, economics_session_date, clearing_type)"
    ]
    assert {
        "margin_calibration_factor",
        "margin_calibration_as_of_date",
        "margin_calibration_rank",
        "margin_calibration_source",
    }.issubset(contract["canonical_contract_economics"]["columns"])
    assert "execution_step_price_rub" not in contract["canonical_contract_economics"]["columns"]
