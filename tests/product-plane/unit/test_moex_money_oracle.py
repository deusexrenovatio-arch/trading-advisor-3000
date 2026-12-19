from __future__ import annotations

from decimal import Decimal as D

import pandas as pd
import pytest

from scripts.verify_moex_money_oracle import (
    check_adapter,
    expected_trade,
    margin_stats,
    payload,
    productbook_vm,
    reported_step,
)
from trading_advisor_3000.product_plane.research.backtests import money


def test_december_ninth_tie_is_not_rounded_below_the_published_step():
    # 0.01 * 83.7995 as float gives 0.8379949999999999.
    assert reported_step(0.01, 83.7995) == D("0.83800")


def test_exchange_step_is_not_a_rounded_settlement_credit():
    # MOEX Productbook example convention: round unit rate before movement.
    gross = expected_trade(
        movement=100, direction="long", size=1, closed=True, step_rub=D("16.69636")
    )
    assert gross["gross_pnl"] == D("1669.636")
    assert productbook_vm(D("10"), D("16.69636"), 1) == D("16.70")
    assert productbook_vm(D("10"), D("16.69636"), 100) == D("1669.64")


def test_short_and_open_records_charge_only_executed_sides():
    terms = dict(movement=-10, direction="short", size=3, step_rub=D("0.83482"))
    assert expected_trade(closed=True, **terms) == {
        "gross_pnl": D("25.04460"),
        "commission": D("7.50"),
        "slippage": D("5.00892"),
        "net_pnl": D("12.53568"),
    }
    assert expected_trade(closed=False, **terms)["net_pnl"] == D("18.79014")
    with pytest.raises(ValueError, match="STEPPRICE"):
        expected_trade(closed=False, **dict(terms, step_rub=D(0)))


def test_control_reproduces_lot_volume_confusion_on_original_december_specification():
    # Retained MOEX snapshot NAZ6, 2026-12-15. The lot is not a tick denominator.
    spec = dict(
        SECID="NAZ6",
        MINSTEP=D(1),
        STEPPRICE=D("0.83482"),
        LOTVOLUME=D(41),
        INITIALMARGIN=D("2048.62"),
        LASTSETTLEPRICE=D(26497),
    )
    result = check_adapter(money, spec, fx=83.4818, quote=0.01)
    assert result["one_tick_rub"] == pytest.approx(0.83482)
    assert result["failed"] == 0


def test_untrusted_raw_row_is_not_an_expected_result():
    with pytest.raises(ValueError, match="raw payload hash"):
        payload('{"INITIALMARGIN":1.0}', "00" * 32)


def test_position_capacity_and_signed_errors_are_kept_separate():
    first = dict(error_pct=D("-50"), day="a", excess=2, late=False)
    second = dict(error_pct=D("50"), day="b", excess=-1, late=True)
    stats = margin_stats([first, second])
    assert stats["bias_pct"] == 0 and stats["mae_pct"] == 50
    assert stats["max_extra"] == 2 and stats["worst"] == first
    assert stats["fetched_after_checkpoint"] == 1


@pytest.mark.parametrize("direction", [0, 1])
@pytest.mark.parametrize("flat", [True, False])
def test_three_independent_legs_exclude_both_gaps_and_reconcile_costs(direction, flat):
    # Three separate fills per side, positive then negative gap. No auto-reopen implied.
    terms = [
        # contract, entry, exit, quantity, MINSTEP, RUB/tick, FX, signed ticks long
        ("A", 100, 105, 2, 1, 1, 50, 5),
        ("B", 120, 123, 3, 0.5, 2, 100, 6),
        ("C", 80, 79, 1, 0.25, 3, 75, -4),
    ]
    metadata, records, expected = [], [], []
    for i, (contract, start, end, size, step, rub, fx, ticks) in enumerate(terms):
        for bar in range(3):
            metadata.append(
                dict(
                    economics_model_version="moex_contract_economics_v8",
                    economics_effective_from_ts="2026-12-15T03:50:00Z",
                    active_contract_id=contract,
                    roll_epoch=i,
                    volume=10,
                    execution_roll_exit=bar == 2 and i < 2,
                    bar_usage_flags=133 if bar == 0 and i else 127,
                    execution_min_step=step,
                    execution_lot_volume=1,
                    execution_step_price_rub=rub,
                    execution_fx_rate_to_rub=fx,
                    execution_tick_value_currency=rub / fx,
                    execution_margin_required_estimate=1000 + 100 * i,
                )
            )
        records.append(
            dict(
                id=i,
                entry_idx=i * 3 + 1,
                exit_idx=i * 3 + 2,
                entry_price=start,
                exit_price=start if flat else end,
                direction=direction,
                size=size,
                status=1,
            )
        )
        expected.append(
            expected_trade(
                movement=0 if flat else ticks,
                size=size,
                step_rub=D(rub),
                direction="short" if direction else "long",
                closed=True,
            )
        )
    index = pd.date_range("2026-12-15 09:00Z", periods=len(metadata), freq="15min")
    result = money.trade_ledger_from_vectorbt_records(
        records=records,
        run_row=dict(backtest_run_id="roll", initial_cash=100000.0, series_mode="continuous_front"),
        index=index,
        metadata_frame=pd.DataFrame(metadata, index=index),
        risk_cash_frame=None,
        risk_per_contract_frame=None,
        margin_required_frame=None,
        commission_per_contract=1.25,
        slippage_ticks=1.0,
    )
    for actual, ref in zip(result.trade_rows, expected, strict=True):
        assert {k: D(str(actual[k])) for k in ref} == ref
    net = (0 if flat else (-34 if direction else 34)) - 15 - 22
    assert result.aggregate_metrics["fees_paid"] == 15
    assert result.aggregate_metrics["slippage_paid"] == 22
    assert result.aggregate_metrics["net_pnl"] == net == result.equity_points[-1][1]
