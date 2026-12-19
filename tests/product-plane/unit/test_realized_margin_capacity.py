"""Actual VectorBT fills, synthetic prices and indicator states. One-bar signal delay."""

import pandas as pd
import pytest

from trading_advisor_3000.product_plane.research.backtests import batch_runner, engine, money
from trading_advisor_3000.product_plane.research.io.loaders import ResearchSeriesFrame


def _run(prices, state, margins, *, peer=None, dataset="sample"):
    frame = pd.DataFrame(
        dict(
            ts=pd.date_range("2026-12-17T10:00:00Z", periods=len(prices), freq="15min"),
            close=prices,
            execution_close=prices,
            ema_10=[100 + s for s in state],
            ema_20=100,
            ema_50=100,
            atr_14=20,
            execution_min_step=1.0,
            execution_step_price_rub=1.0,
            execution_tick_value_currency=1.0,
            execution_fx_rate_to_rub=1.0,
            execution_lot_volume=1.0,
            execution_margin_required_estimate=margins,
            economics_effective_from_ts="2026-12-17T00:00:00Z",
            economics_model_version="moex_contract_economics_v8"
            if dataset == "sample"
            else dataset,
        )
    ).set_index("ts", drop=False)
    space = batch_runner.build_ephemeral_strategy_space(
        strategy_version_labels=("ma-cross-v1",), instances_per_strategy=1
    )
    series = [ResearchSeriesFrame("TEST", "FUT_TEST", "15m", frame)]
    if peer is not None:
        other = frame.assign(close=peer, execution_close=peer)
        series.append(ResearchSeriesFrame("PEER", "FUT_PEER", "15m", other))
    return engine.run_vectorbt_family_search(
        series_frames=series,
        search_spec=space.search_specs[0],
        config=engine.BacktestEngineConfig(
            initial_cash=1000, risk_per_trade_pct=0.1, commission_per_contract=1, slippage_ticks=1
        ),
        backtest_batch_id="batch",
        campaign_run_id="campaign",
        strategy_space_id=space.strategy_space_id,
        dataset_version=dataset,
        indicator_set_version="i",
        derived_indicator_set_version="d",
        split_windows=None,
        param_batch_size=1,
    )


@pytest.mark.parametrize("margin,qty", [(489, 2), (490, 1), (100, 5)])
def test_realized_loss_caps_next_order_without_changing_risk_budget(margin, qty):
    # 2 contracts lose 7 each plus 2 RUB per side. 978 remains before entry 2.
    report = _run([100, 100, 93, 100, 110], [1, 0, 1, 0, 0], [500, 500, 500, margin, margin])
    first, second = report["trade_rows"]
    assert first["qty"] == 2 and first["net_pnl"] == -22
    assert second["qty"] == qty and second["margin_required"] == qty * margin
    assert second["risk_cash"] == 100 and second["risk_per_contract"] == 20
    assert [o["fill_qty"] for o in report["order_rows"]] == [2, 2, qty, qty]
    for charge in ("commission", "slippage"):
        assert sum(o[charge] for o in report["order_rows"]) == 2 * (2 + qty)
    assert report["param_result_rows"][0]["net_pnl"] == -22 + 6 * qty
    assert report["stat_rows"][0]["exposure"] == (200 + 100 * qty) / 5000


def test_profit_does_not_increase_starting_margin_ceiling():
    # Profit lifts balance to 1012, but the original ceiling excludes 2 x 505.
    report = _run([100, 100, 110, 100, 110], [1, 0, 1, 0, 0], [500, 500, 500, 505, 505])
    assert [t["qty"] for t in report["trade_rows"]] == [2, 1]


def test_unaffordable_reversal_keeps_the_exit_and_rejects_only_the_new_side():
    report = _run([100, 100, 93, 92, 91], [1, -1, -1, 0, 0], [1000] * 5)
    (trade,) = report["trade_rows"]
    assert (trade["side"], trade["status"], trade["net_pnl"]) == ("long", "closed", -11)
    assert [(o["side"], o["fill_qty"], o["price"]) for o in report["order_rows"]] == [
        ("buy", 1, 100),
        ("sell", 1, 93),
    ]
    assert [g["failure_code"] for g in report["gate_rows"] if g["gate_name"] == "money_entry"] == [
        "MONEY_SIZE_REJECTED"
    ]


def test_future_margin_increase_on_held_contracts_must_not_retroactively_reduce_entry():
    # Entry 2 exactly fits at 2 x 489. A later increase while still held is a breach.
    with pytest.raises(money.MoneyModelError, match="MONEY_MARGIN_BREACH"):
        _run([100, 100, 93, 100, 100, 100], [1, 0, 1, 1, 0, 0], [500, 500, 500, 489, 490, 489])


def test_historical_replay_keeps_parallel_columns_independent():
    dataset = "historical-go-v1-" + "a" * 64
    with money.historical_margin_run(dataset):
        report = _run(
            [100, 100, 93, 100, 110],
            [1, 0, 1, 0, 0],
            [500, 500, 500, 490, 490],
            peer=[100, 100, 110, 100, 110],
            dataset=dataset,
        )
    trades = report["trade_rows"]
    assert [t["qty"] for t in trades if t["instrument_id"] == "FUT_TEST"] == [2, 1]
    assert [t["qty"] for t in trades if t["instrument_id"] == "FUT_PEER"] == [2, 2]
    assert all(dataset in t["money_model_version"] for t in trades)


@pytest.mark.parametrize("exit_price", [504, 500])
def test_zero_or_negative_cash_cannot_open_another_position(exit_price):
    # A gap consumes all cash or more. The first loss and both fill costs remain.
    report = _run([1000, 1000, exit_price, 1000, 1010], [1, 0, 1, 0, 0], [500] * 5)
    (trade,) = report["trade_rows"]
    assert trade["net_pnl"] == 2 * (exit_price - 1000) - 8
    assert len(report["order_rows"]) == 2
    assert [g["failure_code"] for g in report["gate_rows"] if g["gate_name"] == "money_entry"] == [
        "MONEY_SIZE_REJECTED"
    ]


def test_subsequent_size_uses_pnl_from_the_resized_trade():
    # 978 permits one at 490. It loses 9 including costs, leaving 969, below 2 x 485.
    report = _run(
        [100, 100, 93, 100, 95, 100, 110],
        [1, 0, 1, 0, 1, 0, 0],
        [500, 500, 500, 490, 490, 485, 485],
    )
    assert [t["qty"] for t in report["trade_rows"]] == [2, 1, 1]
    assert [t["net_pnl"] for t in report["trade_rows"]] == [-22, -9, 6]
