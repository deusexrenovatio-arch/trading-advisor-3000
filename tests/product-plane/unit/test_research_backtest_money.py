from __future__ import annotations

import pandas as pd
import pytest

from trading_advisor_3000.product_plane.research.backtests.money import (
    MONEY_DATA_CONNECTORS,
    MONEY_SOURCE,
    MoneyModelError,
    MoneySizingConfig,
    execution_economics_from_row,
    money_aggregate_metrics,
    prepare_money_surface,
    trade_ledger_from_vectorbt_records,
)


def test_money_model_declares_data_connectors() -> None:
    assert MONEY_DATA_CONNECTORS == {
        "execution_bar_view": "research_bar_views",
        "contract_economics": "canonical_contract_economics",
    }


def _column() -> pd.MultiIndex:
    return pd.MultiIndex.from_tuples(
        [("trend", "surface", "template", "PARAM1", "FUT_BR")],
        names=("family_key", "surface_key", "template_key", "param_hash", "instrument_id"),
    )


def _metadata(rows: int = 3) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "execution_min_step": [0.1] * rows,
            "execution_fx_rate_to_rub": [10.0] * rows,
            "execution_step_price_rub": [10.0] * rows,
            "execution_lot_volume": [10.0] * rows,
            "execution_tick_value_currency": [1.0] * rows,
            "execution_margin_required_estimate": [15_000.0] * rows,
            "economics_model_version": ["moex_contract_economics_v8"] * rows,
            "economics_effective_from_ts": ["2026-03-16T00:00:00Z"] * rows,
        }
    )


def test_execution_economics_resolves_tick_contract_from_research_connector() -> None:
    economics = execution_economics_from_row(
        _metadata(1).iloc[0].to_dict(),
        entry_price=100.0,
        commission_per_contract=2.0,
        slippage_ticks=1.0,
    )

    assert economics.tick_size == pytest.approx(0.1)
    assert economics.tick_value == pytest.approx(10.0)
    assert economics.notional_value == pytest.approx(10_000.0)
    assert economics.money_source == MONEY_SOURCE


def test_pre_scenario_economics_and_ledger_are_incompatible() -> None:
    from trading_advisor_3000.product_plane.research.backtests.results import require_current_money

    row = _metadata(1).iloc[0].to_dict()
    row["economics_model_version"] = "moex_contract_economics_v7"
    with pytest.raises(MoneyModelError, match="unsupported economics_model_version"):
        execution_economics_from_row(
            row, entry_price=100, commission_per_contract=0, slippage_ticks=0
        )
    with pytest.raises(ValueError, match="incompatible money_model_version"):
        require_current_money([{"money_model_version": "futures_trade_ledger.v2"}])
    with pytest.raises(ValueError, match="incompatible money_model_version"):
        require_current_money([{"money_model_version": "futures_trade_ledger.v3"}])


def test_risk_sizing_uses_stop_distance_and_margin_cap() -> None:
    index = pd.date_range("2026-03-16T09:00:00Z", periods=3, freq="15min")
    columns = _column()
    entries = pd.DataFrame([True, False, False], index=index, columns=columns)
    shorts = pd.DataFrame(False, index=index, columns=columns)
    close = pd.DataFrame([100.0, 101.0, 102.0], index=index, columns=columns)
    sl_stop = pd.DataFrame([0.02, 0.02, 0.02], index=index, columns=columns)

    prepared = prepare_money_surface(
        entries=entries,
        short_entries=shorts,
        close=close,
        sl_stop=sl_stop,
        metadata_by_instrument={"FUT_BR": _metadata()},
        initial_cash=100_000.0,
        sizing_config=MoneySizingConfig(risk_per_trade_pct=0.01, max_margin_fraction=0.5),
        commission_per_contract=2.0,
        slippage_ticks=1.0,
        default_size=1.0,
    )

    assert prepared.size.iloc[0, 0] == 3.0
    assert prepared.risk_cash.iloc[0, 0] == pytest.approx(1_000.0)
    assert prepared.risk_per_contract.iloc[0, 0] == pytest.approx(200.0)
    assert prepared.margin_required.iloc[0, 0] == pytest.approx(45_000.0)


def test_missing_execution_economics_rejects_money_entry_fail_closed() -> None:
    index = pd.date_range("2026-03-16T09:00:00Z", periods=1, freq="15min")
    columns = _column()

    prepared = prepare_money_surface(
        entries=pd.DataFrame([True], index=index, columns=columns),
        short_entries=pd.DataFrame(False, index=index, columns=columns),
        close=pd.DataFrame([100.0], index=index, columns=columns),
        sl_stop=pd.DataFrame([0.02], index=index, columns=columns),
        metadata_by_instrument={"FUT_BR": pd.DataFrame(index=index)},
        initial_cash=100_000.0,
        sizing_config=MoneySizingConfig(),
        commission_per_contract=0.0,
        slippage_ticks=0.0,
        default_size=1.0,
    )

    assert not bool(prepared.entries.iloc[0, 0])
    assert prepared.rejection_events[0]["failure_code"] == "MONEY_ECONOMICS_MISSING"


def test_trade_ledger_reprices_long_and_short_by_tick_economics() -> None:
    run_row = {"backtest_run_id": "RUN1", "initial_cash": 100_000.0}
    records = [
        {
            "id": 1,
            "entry_idx": 0,
            "exit_idx": 1,
            "direction": 0,
            "status": 1,
            "entry_price": 100.0,
            "exit_price": 102.0,
            "size": 3.0,
        },
        {
            "id": 2,
            "entry_idx": 1,
            "exit_idx": 2,
            "direction": 1,
            "status": 1,
            "entry_price": 102.0,
            "exit_price": 100.0,
            "size": 2.0,
        },
    ]
    ledger = trade_ledger_from_vectorbt_records(
        records=records,
        run_row=run_row,
        index=pd.date_range("2026-03-16T09:00:00Z", periods=3, freq="15min"),
        metadata_frame=_metadata(),
        risk_cash_frame=pd.Series([1_000.0, 1_000.0, 1_000.0]),
        risk_per_contract_frame=pd.Series([200.0, 200.0, 200.0]),
        margin_required_frame=pd.Series([45_000.0, 30_000.0, 0.0]),
        commission_per_contract=2.0,
        slippage_ticks=1.0,
    )

    assert [row["gross_pnl"] for row in ledger.trade_rows] == pytest.approx([600.0, 400.0])
    assert [row["net_pnl"] for row in ledger.trade_rows] == pytest.approx([528.0, 352.0])
    assert ledger.aggregate_metrics["net_pnl"] == pytest.approx(880.0)
    assert ledger.aggregate_metrics["fees_paid"] == pytest.approx(20.0)
    assert ledger.aggregate_metrics["slippage_paid"] == pytest.approx(100.0)


def test_execution_economics_missing_required_fields_raises_failure_code() -> None:
    with pytest.raises(MoneyModelError) as error:
        execution_economics_from_row(
            {"execution_step_price_rub": 10.0},
            entry_price=100.0,
            commission_per_contract=0.0,
            slippage_ticks=0.0,
        )

    assert error.value.failure_code == "MONEY_ECONOMICS_MISSING"


def _ledger(metadata, *, records=None, costs=None, run=None, **overrides):
    record = dict(
        id=1,
        entry_idx=0,
        exit_idx=len(metadata) - 1,
        direction=0,
        status=1,
        entry_price=100,
        exit_price=101,
        size=1,
    )
    return trade_ledger_from_vectorbt_records(
        records=records if records is not None else [{**record, **overrides}],
        run_row={"backtest_run_id": "RUN1", "initial_cash": 100_000.0, **(run or {})},
        index=pd.date_range("2026-12-14T09:00:00Z", periods=len(metadata), freq="D"),
        metadata_frame=metadata,
        risk_cash_frame=None,
        risk_per_contract_frame=None,
        margin_required_frame=pd.Series([45_000.0] * len(metadata)),
        **(costs or dict(commission_per_contract=2.0, slippage_ticks=1.0)),
    )


@pytest.mark.parametrize(
    "step,rub,lot,quote,fx",
    [
        (0.05, 0.5, 1, 0.5, 1),
        (10, 16.69636, 1, 0.2, 83.4818),
        (1, 0.83482, 41, 0.01, 83.4818),
        (1, 0.83482, 41, 0.83482 / 83.4818, 83.4818),
    ],
    ids=["MMZ6", "RIZ6", "NAZ6-quoted", "NAZ6-canonical"],
)
def test_one_native_tick_is_published_step_price(step, rub, lot, quote, fx):
    # MOEX control cases, 2026-12-15. Each has a different quote-tick/lot trap.
    frame = _metadata(2).assign(
        execution_min_step=step,
        execution_step_price_rub=rub,
        execution_lot_volume=lot,
        execution_tick_value_currency=quote,
        execution_fx_rate_to_rub=fx,
    )
    trade = _ledger(frame, exit_price=100 + step).trade_rows[0]
    assert trade["gross_pnl"] == pytest.approx(rub)
    assert trade["tick_size"] == step
    assert trade["notional_value"] == pytest.approx(100 / step * rub)


@pytest.mark.parametrize("bad_step", [None, 0, -0.5, float("nan"), float("inf")])
def test_tick_size_is_not_reconstructed_from_currency_or_lot(bad_step):
    with pytest.raises(MoneyModelError, match="execution_min_step"):
        _ledger(_metadata(2).assign(execution_min_step=bad_step))


def test_legacy_or_future_economics_cannot_price_a_trade():
    with pytest.raises(MoneyModelError, match="economics_model_version"):
        _ledger(_metadata(2).assign(economics_model_version="moex_contract_economics_v6"))
    with pytest.raises(MoneyModelError, match="effective_from_ts"):
        _ledger(_metadata(2).assign(economics_effective_from_ts="2027-01-01T00:00:00Z"))


def test_a_record_must_stay_on_one_native_contract_even_if_price_gap_is_zero():
    with pytest.raises(MoneyModelError, match="active_contract_id"):
        _ledger(_metadata(3).assign(active_contract_id=["OLD", "NEW", "OLD"]), exit_price=100)
    with pytest.raises(MoneyModelError, match="roll_epoch"):
        _ledger(_metadata(3).assign(roll_epoch=[1, 2, 2]))


def test_partial_exit_and_open_remainder_charge_only_executed_sides():
    base = dict(entry_idx=0, direction=0, entry_price=100)
    ledger = _ledger(
        _metadata(3),
        records=[
            dict(base, id=1, exit_idx=1, exit_price=101, size=1, status=1),
            dict(base, id=2, exit_idx=2, exit_price=99, size=2, status=0),
        ],
    )
    closed, opened = ledger.trade_rows
    assert closed["margin_required"] == 15_000
    assert opened["margin_required"] == 30_000
    assert [closed["net_pnl"], opened["net_pnl"]] == [76, -224]
    assert ledger.equity_points == ((1, 76), (2, -148))
    assert ledger.aggregate_metrics["max_drawdown_cash"] == 224


@pytest.mark.parametrize("invalid", [dict(size=0.5), dict(exit_price=0), dict(exit_idx=2)])
def test_bad_fills_cannot_be_rounded_or_clamped(invalid):
    with pytest.raises(MoneyModelError):
        _ledger(_metadata(2), **invalid)


def _two_sessions():
    boundary = "2026-12-15T00:00:00Z"
    return _metadata(2).assign(
        economics_effective_from_ts=["2026-12-14T00:00:00Z", boundary],
        economics_effective_to_ts=[boundary, None],
        execution_last_settle_price=[99, 102],
        execution_step_price_rub=[10, 12],
        execution_fx_rate_to_rub=[10, 12],
        execution_margin_required_estimate=[10_000, 15_000],
    )


def test_dated_tick_changes_use_adjacent_settlements_and_actual_execution_costs():
    # 100 -> 102 at 10 RUB per 0.1, then 102 -> 101 at 12 RUB per 0.1.
    ledger = _ledger(_two_sessions(), size=2)
    trade = ledger.trade_rows[0]
    assert trade["gross_pnl"] == 160
    assert trade["slippage"] == 44
    assert trade["commission"] == 8
    assert trade["net_pnl"] == 108
    assert trade["peak_margin_required"] == 30_000
    assert trade["valuation_method"] == "effective_interval_estimate"
    mark = _ledger(_two_sessions(), size=2, status=0).trade_rows[0]
    assert mark["slippage"] == 20
    assert mark["commission"] == 4


@pytest.mark.parametrize("column", ["execution_last_settle_price", "economics_effective_to_ts"])
def test_unproven_change_of_tick_value_never_falls_back_to_entry_value(column):
    with pytest.raises(MoneyModelError, match=column):
        _ledger(_two_sessions().drop(columns=column))


def test_invalid_price_or_cost_cannot_become_zero_or_negative_expense():
    for price, fee, slip in [(0, 0, 0), (100, -1, 1), (100, 1, float("nan"))]:
        with pytest.raises(MoneyModelError):
            execution_economics_from_row(
                _metadata(1).iloc[0].to_dict(),
                entry_price=price,
                commission_per_contract=fee,
                slippage_ticks=slip,
            )


def test_missing_or_discontinuous_economics_cannot_authorize_a_fill():
    with pytest.raises(MoneyModelError, match="economics_effective_from_ts"):
        _ledger(_metadata(2).drop(columns="economics_effective_from_ts"))
    # Even matching endpoint rates cannot prove the price sensitivity in a skipped interval.
    gap = _two_sessions().assign(
        execution_step_price_rub=10,
        execution_fx_rate_to_rub=10,
        economics_effective_to_ts=["2026-12-14T20:00:00Z", None],
    )
    with pytest.raises(MoneyModelError, match="economics_effective_to_ts"):
        _ledger(gap)


def test_open_position_cannot_ignore_margin_breach_or_create_a_forced_exit():
    frame = _two_sessions().assign(execution_margin_required_estimate=[10_000, 55_000])
    with pytest.raises(MoneyModelError) as error:
        _ledger(frame, status=0, size=2)
    assert error.value.failure_code == "MONEY_MARGIN_BREACH"


def test_repeated_settlement_segments_and_a_change_of_quote_increment():
    first = "2026-12-15T00:00:00Z"
    second = "2026-12-16T00:00:00Z"
    frame = _metadata(3).assign(
        economics_effective_from_ts=["2026-12-14T00:00:00Z", first, second],
        economics_effective_to_ts=[first, second, None],
        execution_last_settle_price=[99, 102, 101],
        execution_step_price_rub=[10, 12, 8],
        execution_fx_rate_to_rub=[10, 12, 8],
        execution_min_step=[0.1, 0.1, 0.2],
    )
    short = _ledger(frame, direction=1, exit_price=103).trade_rows[0]
    # Short 100 -> 102 -> 101 -> 103, rates 100, 120 and 40 RUB per quote point.
    assert short["gross_pnl"] == -200 + 120 - 80
    assert short["exit_tick_size"] == 0.2
    assert short["net_pnl"] == -182


def test_sizing_uses_exchange_increment_and_only_current_bar_margin():
    index = pd.date_range("2026-12-14T09:00:00Z", periods=2, freq="D")
    cols = _column()
    kwargs = dict(
        entries=pd.DataFrame(True, index=index, columns=cols),
        short_entries=pd.DataFrame(False, index=index, columns=cols),
        close=pd.DataFrame(2500, index=index, columns=cols),
        sl_stop=pd.DataFrame(0.02, index=index, columns=cols),
        initial_cash=100_000.0,
        sizing_config=MoneySizingConfig(),
        commission_per_contract=0.0,
        slippage_ticks=0.0,
        default_size=1.0,
    )
    for future_margin in (100_001, 200_000):
        frame = _two_sessions().assign(
            execution_min_step=0.05,
            execution_step_price_rub=0.5,
            execution_lot_volume=1,
            execution_tick_value_currency=0.5,
            execution_fx_rate_to_rub=1,
            execution_margin_required_estimate=[1000, future_margin],
        )
        surface = prepare_money_surface(**kwargs, metadata_by_instrument={"FUT_BR": frame})
        assert surface.risk_per_contract.iloc[0, 0] == 500
        assert surface.size.iloc[0, 0] == 2
        assert not bool(surface.entries.iloc[1, 0])
        assert surface.rejection_events[0]["failure_code"] == "MONEY_SIZE_REJECTED"

    # 2500 * 7% / 0.05 * 0.50 = 1750 exactly. Binary intermediate
    # 1750.0000000000002 would refuse an exactly funded contract.
    kwargs.update(initial_cash=175_000.0, sl_stop=pd.DataFrame(0.07, index=index, columns=cols))
    exact = prepare_money_surface(**kwargs, metadata_by_instrument={"FUT_BR": frame})
    assert bool(exact.entries.iloc[0, 0])
    assert exact.risk_per_contract.iloc[0, 0] == 1750
    assert exact.size.iloc[0, 0] == 1


def test_margin_at_partial_exit_uses_quantity_still_held():
    records = [
        dict(
            id=0,
            entry_idx=0,
            exit_idx=1,
            direction=0,
            status=1,
            entry_price=100,
            exit_price=101,
            size=1,
        ),
        dict(
            id=1,
            entry_idx=0,
            exit_idx=2,
            direction=0,
            status=0,
            entry_price=100,
            exit_price=101,
            size=2,
        ),
    ]
    frame = _metadata(3).assign(execution_margin_required_estimate=[20_000, 30_000, 50_000])
    assert _ledger(frame, records=records).trade_rows[1]["peak_margin_required"] == 100_000
    # All three were still held on reaching the first exit.
    frame.loc[1, "execution_margin_required_estimate"] = 35_000
    with pytest.raises(MoneyModelError, match="MONEY_MARGIN_BREACH"):
        _ledger(frame, records=records)


def test_economics_apply_at_real_bar_close_and_expire_exclusively():
    daily = _metadata(1).assign(
        timeframe="1d",
        bar_end_ts="2026-12-14T23:59:59Z",
        session_close_ts="2026-12-14T20:50:00Z",
        economics_effective_from_ts="2026-12-14T10:00:00Z",
        economics_effective_to_ts="2026-12-14T21:00:00Z",
    )
    assert _ledger(daily).trade_rows[0]["gross_pnl"] == 100
    with pytest.raises(MoneyModelError, match="MONEY_INVALID_INTERVAL"):
        _ledger(daily.assign(economics_effective_to_ts="2026-12-14T20:50:00Z"))
    with pytest.raises(MoneyModelError, match="MONEY_INVALID_INTERVAL"):
        _ledger(daily.assign(timeframe="1w"))
    with pytest.raises(MoneyModelError, match="execution close precedes"):
        _ledger(daily.assign(session_close_ts="2026-12-14T08:55:00Z"))


@pytest.mark.parametrize(
    "values,expected",
    [([], None), ([0], None), ([100], None), ([200], None), ([-10], 0.0), ([20, -10], 2.0)],
)
def test_profit_factor_is_dimensionless_and_requires_a_loss(values, expected):
    rows = [dict(net_pnl=value, commission=0.0, slippage=0.0) for value in values]
    assert money_aggregate_metrics(rows, initial_cash=1000)["profit_factor"] == expected


@pytest.mark.parametrize(
    "points,largest_cash,largest_fraction",
    [([(0, 100), (1, 70)], 30, 0.15), ([(0, -30), (1, 100), (2, 60)], 40, 0.30)],
)
def test_percent_and_cash_drawdown_can_have_different_peaks(points, largest_cash, largest_fraction):
    previous = 0
    rows = []
    for _, cumulative in points:
        rows.append(dict(net_pnl=cumulative - previous, commission=0.0, slippage=0.0))
        previous = cumulative
    metrics = money_aggregate_metrics(rows, initial_cash=100, equity_points=points)
    assert metrics["max_drawdown"] == pytest.approx(largest_fraction)
    assert metrics["max_drawdown_cash"] == largest_cash


def test_basis_point_costs_price_each_executed_side_at_its_own_notional():
    costs = dict(commission_per_contract=0, slippage_ticks=0, fees_bps=1, slippage_bps=2)
    # 2 contracts, notionals per contract 100 * 100 RUB and 101 * 120 RUB.
    closed = _ledger(_two_sessions(), costs=costs, size=2).trade_rows[0]
    assert closed["commission"] == pytest.approx(4.424)
    assert closed["slippage"] == pytest.approx(8.848)
    assert closed["net_pnl"] == pytest.approx(160 - 4.424 - 8.848)
    mark = _ledger(_two_sessions(), costs=costs, size=2, status=0).trade_rows[0]
    assert mark["commission"] == 2
    assert mark["slippage"] == 4


@pytest.mark.parametrize(
    "extra",
    [
        dict(commission_per_contract=1),
        dict(slippage_ticks=2),
        dict(fees_bps=float("inf")),
        dict(slippage_bps=-1),
    ],
)
def test_conflicting_or_invalid_basis_point_costs_reject(extra):
    costs = dict(commission_per_contract=0, slippage_ticks=0, fees_bps=1, slippage_bps=2)
    with pytest.raises(MoneyModelError):
        _ledger(_two_sessions(), costs={**costs, **extra})


def test_closed_loss_removes_margin_capacity_for_next_position():
    base = dict(direction=0, status=1, size=1, entry_price=100)
    records = [
        dict(base, id=1, entry_idx=0, exit_idx=1, exit_price=99),
        dict(base, id=2, entry_idx=2, exit_idx=3, exit_price=101),
    ]
    frame = _metadata(4).assign(execution_margin_required_estimate=950)
    # Loss 100 and two paid sides 24 leave 876. The later profit is unavailable.
    with pytest.raises(MoneyModelError, match="MONEY_MARGIN_BREACH"):
        _ledger(frame, records=records, run=dict(initial_cash=1000))
    frame.loc[2:, "execution_margin_required_estimate"] = 876
    assert (
        _ledger(frame, records=records, run=dict(initial_cash=1000)).aggregate_metrics["net_pnl"]
        == -48
    )


def test_native_trade_uses_actual_contract_identity_independent_of_front():
    native = dict(series_mode="contract", contract_id="RIM6@MOEX")
    frame = _metadata(2).assign(
        contract_id="RIM6@MOEX",
        active_contract_id=["RIH6@MOEX", "RIM6@MOEX"],
        roll_epoch=[1, 2],
    )
    assert _ledger(frame, run=native).trade_rows[0]["gross_pnl"] == 100
    frame.loc[1, "contract_id"] = "RIU6@MOEX"
    with pytest.raises(MoneyModelError, match="MONEY_CROSS_CONTRACT_TRADE"):
        _ledger(frame, run=native)


@pytest.mark.parametrize(
    "first_exit,margin",
    [
        (94, [450, 450, 300, 300]),  # 376 remaining on the exit bar, below 450
        (96, [450, 450, 577, 450]),  # 576 until the next fill, below 577
    ],
)
def test_partial_loss_limits_held_margin_before_next_exit(first_exit, margin):
    base = dict(entry_idx=0, direction=0, status=1, size=1, entry_price=100)
    records = [
        dict(base, id=1, exit_idx=1, exit_price=first_exit),
        dict(base, id=2, exit_idx=3, exit_price=110),
    ]
    frame = _metadata(4).assign(execution_margin_required_estimate=margin)
    with pytest.raises(MoneyModelError, match="MONEY_MARGIN_BREACH"):
        _ledger(frame, records=records, run=dict(initial_cash=1000))
    # Two simultaneous exits leave no open contracts. Do not test a transient residual.
    records[1]["exit_idx"] = 1
    assert (
        _ledger(frame, records=records, run=dict(initial_cash=1000)).aggregate_metrics[
            "trade_count"
        ]
        == 2
    )
    records[1]["status"] = 0
    if first_exit == 94:
        with pytest.raises(MoneyModelError, match="MONEY_MARGIN_BREACH"):
            _ledger(frame, records=records, run=dict(initial_cash=1000))
