from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.backtests import (
    MONEY_MODEL_VERSION,
    RankingPolicy,
    default_ranking_policy,
    rank_backtest_results,
    score_optimizer_trial,
    store,
)
from trading_advisor_3000.product_plane.research.backtests.projection import (
    CandidateProjectionRequest,
    _optimizer_selection_rows,
    _select_rows,
    supported_selection_policies,
)


def _run_row(
    *,
    run_id: str,
    params_hash: str,
    params_json: dict[str, object],
    window_id: str,
) -> dict[str, object]:
    return {
        "money_model_version": MONEY_MODEL_VERSION,
        "backtest_run_id": run_id,
        "backtest_batch_id": "BTBATCH-STAGE6",
        "strategy_version": "ma-cross-v1",
        "strategy_family": "ma_cross",
        "dataset_version": "dataset-v5",
        "indicator_set_version": "indicators-v1",
        "derived_indicator_set_version": "derived-v1",
        "contract_id": "BR-6.26",
        "instrument_id": "BR",
        "timeframe": "15m",
        "window_id": window_id,
        "params_hash": params_hash,
        "params_json": params_json,
        "execution_mode": "signals",
        "engine_name": "vectorbt",
        "row_count": 12,
        "trade_count": 2,
        "started_at": "2026-03-16T09:00:00Z",
        "finished_at": "2026-03-16T11:45:00Z",
    }


def _stat_row(
    *,
    run_id: str,
    params_hash: str,
    window_id: str,
    total_return: float,
    sharpe: float,
    profit_factor: float,
    max_drawdown: float,
    trade_count: int,
) -> dict[str, object]:
    return {
        "money_model_version": MONEY_MODEL_VERSION,
        "backtest_run_id": run_id,
        "backtest_batch_id": "BTBATCH-STAGE6",
        "strategy_version": "ma-cross-v1",
        "strategy_family": "ma_cross",
        "dataset_version": "dataset-v5",
        "indicator_set_version": "indicators-v1",
        "derived_indicator_set_version": "derived-v1",
        "contract_id": "BR-6.26",
        "instrument_id": "BR",
        "timeframe": "15m",
        "window_id": window_id,
        "params_hash": params_hash,
        "total_return": total_return,
        "annualized_return": total_return * 2.0,
        "sharpe": sharpe,
        "sortino": sharpe + 0.2,
        "calmar": 1.1,
        "max_drawdown": max_drawdown,
        "win_rate": 0.6,
        "profit_factor": profit_factor,
        "expectancy": 0.1,
        "trade_count": trade_count,
        "exposure": 0.4,
        "avg_trade_duration_bars": 3.0,
        "commission_total": 0.2 * trade_count,
        "slippage_total": 0.1 * trade_count,
        "created_at": "2026-03-16T12:00:00Z",
    }


def _trade_row(
    *,
    run_id: str,
    trade_id: str,
    pnl: float,
    entry_price: float = 100.0,
    exit_price: float = 102.0,
    window: str = "wf-01",
) -> dict[str, object]:
    return {
        "money_model_version": MONEY_MODEL_VERSION,
        "backtest_run_id": run_id,
        "backtest_batch_id": "BTBATCH-STAGE6",
        "strategy_version": "ma-cross-v1",
        "strategy_family": "ma_cross",
        "dataset_version": "dataset-v5",
        "indicator_set_version": "indicators-v1",
        "derived_indicator_set_version": "derived-v1",
        "contract_id": "BR-6.26",
        "instrument_id": "BR",
        "timeframe": "15m",
        "window_id": window,
        "trade_id": trade_id,
        "position_id": 1,
        "direction": "long",
        "status": "closed",
        "entry_ts": "2026-03-16T09:15:00Z",
        "exit_ts": "2026-03-16T09:45:00Z",
        "entry_price": entry_price,
        "exit_price": exit_price,
        "qty": 1.0,
        "gross_pnl": pnl + 0.3,
        "commission": 0.2,
        "slippage": 0.1,
        "net_pnl": pnl,
        "tick_size": 1.0,
        "tick_value": 1.0,
        "exit_tick_size": 1.0,
        "exit_tick_value": 1.0,
        "size": 1.0,
        "pnl": pnl,
        "return": pnl / entry_price,
        "fees_total": 0.2,
        "duration_bars": 2,
    }


def test_default_ranking_policy_is_declared_for_stage6() -> None:
    policy = default_ranking_policy()
    assert policy.policy_id == "research_screen_strict_v1"
    assert policy.metric_order == ("sharpe", "profit_factor", "max_drawdown", "total_return")
    assert policy.min_trade_count == 12
    assert policy.min_trade_count_per_fold == 4
    assert policy.min_fold_count == 2
    assert policy.max_drawdown_cap == 0.25
    assert policy.min_positive_fold_ratio == 0.67
    assert policy.stress_slippage_bps == 12.5
    assert policy.min_parameter_stability == 0.55
    assert policy.min_slippage_score == 0.60


def _cash_trade(net, fee, slippage):
    return dict(
        money_model_version=MONEY_MODEL_VERSION,
        status="closed",
        qty=1,
        tick_size=1,
        tick_value=1,
        exit_tick_size=1,
        exit_tick_value=1,
        commission=fee,
        slippage=slippage,
        gross_pnl=net + fee + slippage,
        net_pnl=net,
        entry_price=100,
        exit_price=100 + net + fee + slippage,
    )


@pytest.mark.parametrize("defect", ["missing_fee", "lost_trade", "wrong_sum"])
def test_optimizer_rejects_incomplete_cash_ledger(defect):
    param = dict(
        money_model_version=MONEY_MODEL_VERSION,
        trade_count=1,
        net_pnl=100,
        total_return=0.001,
        annualized_return=0.25,
        max_drawdown=0,
        profit_factor=None,
        win_rate=1,
        avg_trade=100,
        turnover=1,
        fees_paid=1,
        slippage_paid=2,
    )
    if defect == "missing_fee":
        del param["fees_paid"]
    with pytest.raises(ValueError, match="ledger"):
        score_optimizer_trial(
            param_rows=[param],
            trade_rows=[]
            if defect == "lost_trade"
            else [_cash_trade(99 if defect == "wrong_sum" else 100, 1, 2)],
        )


def test_optimizer_objective_components_keep_raw_strategy_metrics() -> None:
    scored = score_optimizer_trial(
        param_rows=[
            {
                "money_model_version": MONEY_MODEL_VERSION,
                "total_return": 0.00012,
                "annualized_return": 0.03,
                "net_pnl": 12.0,
                "trade_count": 3,
                "max_drawdown": 0.08,
                "profit_factor": 1.7,
                "win_rate": 0.62,
                "avg_trade": 4.0,
                "turnover": 0.3,
                "fees_paid": 1.5,
                "slippage_paid": 0.5,
            },
            {
                "money_model_version": MONEY_MODEL_VERSION,
                "total_return": 0.00008,
                "annualized_return": 0.02,
                "net_pnl": 8.0,
                "trade_count": 2,
                "max_drawdown": 0.10,
                "profit_factor": 1.3,
                "win_rate": 0.55,
                "avg_trade": 3.0,
                "turnover": 0.25,
                "fees_paid": 1.0,
                "slippage_paid": 0.4,
            },
        ],
        trade_rows=[
            _cash_trade(*args)
            for args in [
                (5, 0.5, 0.25),
                (9, 0.5, 0.25),
                (-2, 0.5, 0),
                (12, 0.5, 0.2),
                (-4, 0.5, 0.2),
            ]
        ],
        policy=RankingPolicy(
            policy_id="objective-components-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            max_drawdown_cap=0.35,
            min_positive_fold_ratio=0.5,
            min_parameter_stability=0.0,
            min_slippage_score=0.0,
        ),
    )

    assert scored["net_pnl_total"] == 20.0
    assert scored["total_return_mean"] == pytest.approx(0.0001)
    assert scored["profit_factor_mean"] == 1.5
    assert scored["trade_net_pnl_total"] == 20.0
    assert scored["trade_commission_total"] == 2.5
    assert scored["policy_metric_vector"]["total_return"] > 0.0


def test_optimizer_objective_rejects_single_fold_when_policy_requires_more() -> None:
    scored = score_optimizer_trial(
        param_rows=[
            {
                "money_model_version": MONEY_MODEL_VERSION,
                "total_return": 0.00012,
                "annualized_return": 0.03,
                "net_pnl": 12.0,
                "trade_count": 3,
                "max_drawdown": 0.08,
                "profit_factor": 1.7,
                "win_rate": 0.62,
                "fees_paid": 1.5,
                "slippage_paid": 0.5,
                "turnover": 0.3,
                "avg_trade": 4.0,
            }
        ],
        trade_rows=[_cash_trade(*args) for args in [(5, 0.5, 0.25), (9, 0.5, 0.25), (-2, 0.5, 0)]],
        policy=RankingPolicy(
            policy_id="fold-count-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            min_fold_count=2,
            max_drawdown_cap=0.35,
            min_positive_fold_ratio=0.0,
            min_parameter_stability=0.0,
            min_slippage_score=0.0,
        ),
    )

    assert scored["fold_count"] == 1
    assert scored["constraint_names"][0] == "min_fold_count"
    assert scored["constraint_values"][0] == 1.0
    assert scored["constraints_passed"] is False


def test_ranking_orders_robust_parameter_sets_and_marks_weak_ones() -> None:
    run_rows = [
        _run_row(
            run_id="RUN-A-1",
            params_hash="PA",
            params_json={"fast_window": 10, "slow_window": 20},
            window_id="wf-01",
        ),
        _run_row(
            run_id="RUN-A-2",
            params_hash="PA",
            params_json={"fast_window": 10, "slow_window": 20},
            window_id="wf-02",
        ),
        _run_row(
            run_id="RUN-B-1",
            params_hash="PB",
            params_json={"fast_window": 20, "slow_window": 20},
            window_id="wf-01",
        ),
        _run_row(
            run_id="RUN-B-2",
            params_hash="PB",
            params_json={"fast_window": 20, "slow_window": 20},
            window_id="wf-02",
        ),
        _run_row(
            run_id="RUN-C-1",
            params_hash="PC",
            params_json={"fast_window": 10, "slow_window": 50},
            window_id="wf-01",
        ),
        _run_row(
            run_id="RUN-C-2",
            params_hash="PC",
            params_json={"fast_window": 10, "slow_window": 50},
            window_id="wf-02",
        ),
    ]
    stat_rows = [
        _stat_row(
            run_id="RUN-A-1",
            params_hash="PA",
            window_id="wf-01",
            total_return=0.12,
            sharpe=1.6,
            profit_factor=1.8,
            max_drawdown=0.10,
            trade_count=3,
        ),
        _stat_row(
            run_id="RUN-A-2",
            params_hash="PA",
            window_id="wf-02",
            total_return=0.08,
            sharpe=1.4,
            profit_factor=1.7,
            max_drawdown=0.12,
            trade_count=4,
        ),
        _stat_row(
            run_id="RUN-B-1",
            params_hash="PB",
            window_id="wf-01",
            total_return=-0.03,
            sharpe=0.4,
            profit_factor=0.9,
            max_drawdown=0.42,
            trade_count=1,
        ),
        _stat_row(
            run_id="RUN-B-2",
            params_hash="PB",
            window_id="wf-02",
            total_return=0.01,
            sharpe=0.5,
            profit_factor=0.95,
            max_drawdown=0.39,
            trade_count=1,
        ),
        _stat_row(
            run_id="RUN-C-1",
            params_hash="PC",
            window_id="wf-01",
            total_return=0.10,
            sharpe=1.3,
            profit_factor=1.5,
            max_drawdown=0.14,
            trade_count=3,
        ),
        _stat_row(
            run_id="RUN-C-2",
            params_hash="PC",
            window_id="wf-02",
            total_return=0.07,
            sharpe=1.2,
            profit_factor=1.4,
            max_drawdown=0.16,
            trade_count=3,
        ),
    ]
    trade_rows = [
        _trade_row(run_id="RUN-A-1", trade_id="TRD-A0", pnl=-10.0),
        _trade_row(window="wf-02", run_id="RUN-A-2", trade_id="TRD-A5", pnl=-10.0),
        _trade_row(window="wf-02", run_id="RUN-A-2", trade_id="TRD-A6", pnl=-15.0),
        _trade_row(run_id="RUN-C-1", trade_id="TRD-C5", pnl=-10.0),
        _trade_row(window="wf-02", run_id="RUN-C-2", trade_id="TRD-C6", pnl=-10.0),
        _trade_row(run_id="RUN-A-1", trade_id="TRD-A1", pnl=120.0),
        _trade_row(run_id="RUN-A-1", trade_id="TRD-A2", pnl=80.0),
        _trade_row(window="wf-02", run_id="RUN-A-2", trade_id="TRD-A3", pnl=70.0),
        _trade_row(window="wf-02", run_id="RUN-A-2", trade_id="TRD-A4", pnl=65.0),
        _trade_row(
            run_id="RUN-B-1", trade_id="TRD-B1", pnl=-40.0, entry_price=100.0, exit_price=99.2
        ),
        _trade_row(
            window="wf-02",
            run_id="RUN-B-2",
            trade_id="TRD-B2",
            pnl=5.0,
            entry_price=100.0,
            exit_price=100.1,
        ),
        _trade_row(run_id="RUN-C-1", trade_id="TRD-C1", pnl=90.0),
        _trade_row(run_id="RUN-C-1", trade_id="TRD-C2", pnl=70.0),
        _trade_row(window="wf-02", run_id="RUN-C-2", trade_id="TRD-C3", pnl=60.0),
        _trade_row(window="wf-02", run_id="RUN-C-2", trade_id="TRD-C4", pnl=55.0),
    ]
    policy = RankingPolicy(
        policy_id="stage6-test-policy",
        metric_order=("total_return", "profit_factor", "max_drawdown"),
        min_trade_count=2,
        min_trade_count_per_fold=1,
        max_drawdown_cap=0.35,
        min_positive_fold_ratio=0.5,
        min_parameter_stability=0.0,
        min_slippage_score=0.0,
    )

    report = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=run_rows,
        stat_rows=stat_rows,
        trade_rows=trade_rows,
        policy=policy,
    )

    ranking_rows = sorted(report["ranking_rows"], key=lambda row: row["selected_rank"])
    finding_rows = report["finding_rows"]
    assert len(ranking_rows) == 3
    assert ranking_rows[0]["policy_pass"] == 1
    assert ranking_rows[0]["robust_score"] > ranking_rows[1]["robust_score"]
    weak = next(row for row in ranking_rows if row["params_hash"] == "PB")
    assert weak["policy_pass"] == 0
    assert weak["worst_max_drawdown"] > policy.max_drawdown_cap
    assert any(row["strategy_instance_id"] == weak["strategy_instance_id"] for row in finding_rows)
    assert {row["finding_type"] for row in finding_rows} == {"ranking_policy_reject"}
    stable = next(row for row in ranking_rows if row["params_hash"] == "PA")
    assert 0.0 <= stable["parameter_stability_score"] <= 1.0
    assert "policy_failure_reasons_json" in weak


def test_ranking_blocks_projection_when_fold_count_is_too_low() -> None:
    run_rows = [
        _run_row(
            run_id="RUN-FOLD-1",
            params_hash="PF",
            params_json={"fast_window": 10},
            window_id="wf-01",
        ),
    ]
    stat_rows = [
        _stat_row(
            run_id="RUN-FOLD-1",
            params_hash="PF",
            window_id="wf-01",
            total_return=0.12,
            sharpe=1.4,
            profit_factor=1.8,
            max_drawdown=0.10,
            trade_count=3,
        ),
    ]
    report = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=run_rows,
        stat_rows=stat_rows,
        trade_rows=[
            _trade_row(run_id="RUN-FOLD-1", trade_id="TRD-F2", pnl=-5),
            _trade_row(run_id="RUN-FOLD-1", trade_id="TRD-F3", pnl=25),
            {
                **_trade_row(run_id="RUN-FOLD-1", trade_id="TRD-F1", pnl=90.0),
                "money_model_version": MONEY_MODEL_VERSION,
                "net_pnl": 90.0,
                "qty": 1.0,
            },
        ],
        policy=RankingPolicy(
            policy_id="fold-count-ranking-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            min_fold_count=2,
            max_drawdown_cap=0.35,
            min_positive_fold_ratio=0.0,
            min_parameter_stability=0.0,
            min_slippage_score=0.0,
        ),
    )

    row = report["ranking_rows"][0]
    assert row["out_of_sample_pass"] == 0
    assert row["policy_pass"] == 0
    assert row["qualifies_for_projection"] is False
    assert "min_fold_count" in row["policy_failure_reasons_json"]
    assert row["rank_reason_json"]["policy_thresholds"]["min_fold_count"] == 2


def test_ranking_writes_strategy_evaluation_profile_artifact(tmp_path: Path) -> None:
    report = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=[
            _run_row(
                run_id="RUN-ACCEPT-1",
                params_hash="PA",
                params_json={"fast_window": 10},
                window_id="wf-01",
            )
        ],
        stat_rows=[
            _stat_row(
                run_id="RUN-ACCEPT-1",
                params_hash="PA",
                window_id="wf-01",
                total_return=0.12,
                sharpe=1.4,
                profit_factor=1.8,
                max_drawdown=0.10,
                trade_count=3,
            )
        ],
        trade_rows=[
            _trade_row(run_id="RUN-ACCEPT-1", trade_id=f"TRD-ACCEPT-{i}", pnl=30.0)
            for i in range(3)
        ],
        policy=RankingPolicy(
            policy_id="acceptance-artifact-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            min_fold_count=1,
            min_parameter_stability=0.0,
            min_slippage_score=0.0,
        ),
    )

    with store.transaction(tmp_path) as db:
        store.write(db, "research_strategy_evaluation_profiles", report["evaluation_profile_rows"])
        db.commit()
    with duckdb.connect(str(tmp_path / "research.duckdb"), read_only=True) as db:
        (profile,) = db.execute("""
            SELECT ranking_id, policy_pass, verdict, blocker_reasons_json
            FROM research_strategy_evaluation_profiles
        """).fetchall()
    ranking_id, policy_pass, verdict, blockers = profile
    assert ranking_id == report["ranking_rows"][0]["ranking_id"]
    assert policy_pass is True
    assert verdict == "research-only"
    assert "missing_projected_candidate" in json.loads(blockers)


def test_ranking_trade_stress_uses_composite_run_identity_when_run_ids_repeat() -> None:
    base_run = _run_row(
        run_id="RUN-DUP", params_hash="PA", params_json={"fast_window": 10}, window_id="wf-01"
    )
    other_run = {
        **base_run,
        "contract_id": "BR-9.26",
        "instrument_id": "BRX",
    }
    base_stat = _stat_row(
        run_id="RUN-DUP",
        params_hash="PA",
        window_id="wf-01",
        total_return=0.08,
        sharpe=1.2,
        profit_factor=1.8,
        max_drawdown=0.08,
        trade_count=1,
    )
    other_stat = {
        **base_stat,
        "contract_id": "BR-9.26",
        "instrument_id": "BRX",
        "total_return": 0.04,
        "profit_factor": 1.2,
    }
    trade_rows = [
        {
            **_trade_row(run_id="RUN-DUP", trade_id="TRD-A", pnl=120.0),
            "contract_id": "BR-6.26",
            "instrument_id": "BR",
            "window_id": "wf-01",
            "net_pnl": 120.0,
            "qty": 1.0,
        },
        {
            **_trade_row(run_id="RUN-DUP", trade_id="TRD-B", pnl=-10.0),
            "contract_id": "BR-9.26",
            "instrument_id": "BRX",
            "window_id": "wf-01",
            "net_pnl": -10.0,
            "qty": 1.0,
        },
    ]

    report = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=[base_run, other_run],
        stat_rows=[base_stat, other_stat],
        trade_rows=trade_rows,
        policy=RankingPolicy(
            policy_id="composite-run-key-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            min_fold_count=1,
            max_drawdown_cap=0.35,
            min_positive_fold_ratio=0.5,
            min_parameter_stability=0.0,
            min_slippage_score=0.45,
        ),
    )

    rows_by_contract = {row["contract_id"]: row for row in report["ranking_rows"]}
    assert rows_by_contract["BR-6.26"]["slippage_sensitivity_score"] == 1.0
    assert rows_by_contract["BR-6.26"]["policy_pass"] == 1
    assert rows_by_contract["BR-9.26"]["slippage_sensitivity_score"] == 0.0
    assert rows_by_contract["BR-9.26"]["policy_pass"] == 0
    assert "slippage_sensitivity" in rows_by_contract["BR-9.26"]["policy_failure_reasons_json"]


def test_metric_order_really_changes_ranking_priority() -> None:
    run_rows = [
        _run_row(
            run_id="RUN-R-1", params_hash="PA", params_json={"fast_window": 10}, window_id="wf-01"
        ),
        _run_row(
            run_id="RUN-R-2", params_hash="PB", params_json={"fast_window": 20}, window_id="wf-01"
        ),
    ]
    stat_rows = [
        _stat_row(
            run_id="RUN-R-1",
            params_hash="PA",
            window_id="wf-01",
            total_return=0.14,
            sharpe=1.0,
            profit_factor=1.05,
            max_drawdown=0.16,
            trade_count=3,
        ),
        _stat_row(
            run_id="RUN-R-2",
            params_hash="PB",
            window_id="wf-01",
            total_return=0.09,
            sharpe=1.0,
            profit_factor=1.90,
            max_drawdown=0.10,
            trade_count=3,
        ),
    ]
    trade_rows = [
        *[
            _trade_row(run_id=f"RUN-R-{i}", trade_id=f"R-{i}-{j}", pnl=5)
            for i in (1, 2)
            for j in (1, 2)
        ],
        _trade_row(run_id="RUN-R-1", trade_id="TRD-R1", pnl=70.0),
        _trade_row(run_id="RUN-R-2", trade_id="TRD-R2", pnl=60.0),
    ]
    return_first = RankingPolicy(
        policy_id="return-first",
        metric_order=("total_return", "profit_factor", "max_drawdown"),
        min_trade_count=1,
        min_trade_count_per_fold=1,
        max_drawdown_cap=0.5,
        min_positive_fold_ratio=0.0,
        min_parameter_stability=0.0,
        min_slippage_score=0.0,
    )
    pf_first = RankingPolicy(
        policy_id="pf-first",
        metric_order=("profit_factor", "total_return", "max_drawdown"),
        min_trade_count=1,
        min_trade_count_per_fold=1,
        max_drawdown_cap=0.5,
        min_positive_fold_ratio=0.0,
        min_parameter_stability=0.0,
        min_slippage_score=0.0,
    )

    return_ranked = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=run_rows,
        stat_rows=stat_rows,
        trade_rows=trade_rows,
        policy=return_first,
    )["ranking_rows"]
    pf_ranked = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=run_rows,
        stat_rows=stat_rows,
        trade_rows=trade_rows,
        policy=pf_first,
    )["ranking_rows"]

    top_return = min(return_ranked, key=lambda row: row["selected_rank"])
    top_pf = min(pf_ranked, key=lambda row: row["selected_rank"])
    assert top_return["policy_metric_order_json"] != top_pf["policy_metric_order_json"]
    assert top_return["objective_score"] != top_pf["objective_score"]


def test_ranking_keeps_family_first_survivors_before_cross_family_selection() -> None:
    run_rows: list[dict[str, object]] = []
    stat_rows: list[dict[str, object]] = []
    for run_id, label, family, params_hash, total_return in (
        ("RUN-MA-A", "ma-cross-v1", "ma_cross", "MA-A", 0.14),
        ("RUN-MA-B", "ma-cross-v1", "ma_cross", "MA-B", 0.12),
        ("RUN-BR-A", "breakout-v1", "breakout", "BR-A", 0.08),
    ):
        run_rows.append(
            {
                **_run_row(
                    run_id=run_id,
                    params_hash=params_hash,
                    params_json={"slot": params_hash},
                    window_id="wf-01",
                ),
                "strategy_version_label": label,
                "family_key": family,
                "strategy_template_id": f"stpl_{family}",
            }
        )
        stat_rows.append(
            {
                **_stat_row(
                    run_id=run_id,
                    params_hash=params_hash,
                    window_id="wf-01",
                    total_return=total_return,
                    sharpe=1.2,
                    profit_factor=1.4,
                    max_drawdown=0.10,
                    trade_count=4,
                ),
                "strategy_version_label": label,
                "family_key": family,
                "strategy_template_id": f"stpl_{family}",
            }
        )
    report = rank_backtest_results(
        batch_rows=[{"backtest_batch_id": "BTBATCH-STAGE6"}],
        run_rows=run_rows,
        stat_rows=stat_rows,
        trade_rows=[
            _trade_row(
                run_id=row["backtest_run_id"],
                trade_id=f"TRD-{row['backtest_run_id']}-{part}",
                pnl=12.5,
            )
            for row in run_rows
            for part in range(4)
        ],
        policy=RankingPolicy(
            policy_id="family-first-test",
            metric_order=("total_return", "profit_factor", "max_drawdown"),
            min_trade_count=1,
            min_trade_count_per_fold=1,
            max_drawdown_cap=0.5,
            min_positive_fold_ratio=0.0,
            min_parameter_stability=0.0,
            min_slippage_score=0.0,
        ),
    )

    ranked = sorted(report["ranking_rows"], key=lambda row: row["selected_rank"])
    assert [row["family_rank"] for row in ranked] == [1, 1, 2]
    assert ranked[1]["family_key"] == "breakout"
    assert ranked[2]["params_hash"] == "MA-B"


def test_projection_selection_policy_really_changes_selected_rows() -> None:
    rows = [
        {
            "ranking_policy_id": "research_screen_strict_v1",
            "policy_pass": 1,
            "robust_score": 0.80,
            "policy_metric_score": 0.60,
            "selected_rank": 1,
            "strategy_family": "ma_cross",
            "representative_backtest_run_id": "RUN-A",
            "dataset_version": "dataset-v5",
            "contract_id": "BR-6.26",
            "timeframe": "15m",
        },
        {
            "ranking_policy_id": "research_screen_strict_v1",
            "policy_pass": 1,
            "robust_score": 0.66,
            "policy_metric_score": 0.92,
            "selected_rank": 2,
            "strategy_family": "breakout",
            "representative_backtest_run_id": "RUN-B",
            "dataset_version": "dataset-v5",
            "contract_id": "BR-6.26",
            "timeframe": "15m",
        },
        {
            "ranking_policy_id": "research_screen_strict_v1",
            "policy_pass": 1,
            "robust_score": 0.64,
            "policy_metric_score": 0.58,
            "selected_rank": 3,
            "strategy_family": "ma_cross",
            "representative_backtest_run_id": "RUN-C",
            "dataset_version": "dataset-v5",
            "contract_id": "BR-6.26",
            "timeframe": "15m",
        },
    ]

    robust_selected = _select_rows(
        rows,
        request=CandidateProjectionRequest(selection_policy="top_robust_per_series"),
    )
    policy_selected = _select_rows(
        rows,
        request=CandidateProjectionRequest(selection_policy="top_policy_per_series"),
    )
    family_selected = _select_rows(
        rows,
        request=CandidateProjectionRequest(
            selection_policy="top_by_family_per_series", max_candidates_per_partition=2
        ),
    )
    all_selected = _select_rows(
        rows,
        request=CandidateProjectionRequest(selection_policy="all_policy_pass"),
    )

    assert supported_selection_policies() == (
        "top_robust_per_series",
        "top_policy_per_series",
        "top_by_family_per_series",
        "all_policy_pass",
    )
    assert [row["representative_backtest_run_id"] for row in robust_selected] == ["RUN-A"]
    assert [row["representative_backtest_run_id"] for row in policy_selected] == ["RUN-B"]
    assert {row["strategy_family"] for row in family_selected} == {"ma_cross", "breakout"}
    assert len(all_selected) == 3


def test_projection_can_select_accepted_optuna_trials_without_strategy_ranking_rows() -> None:
    artifacts = {
        "research_optimizer_studies": [
            {
                "optimizer_study_id": "OPTSTUDY-A",
                "campaign_run_id": "CRUN-A",
                "family_key": "ma_cross",
                "template_key": "ma_cross",
                "study_config_json": {
                    "money_model_version": MONEY_MODEL_VERSION,
                    "selection_owner": "optuna.study",
                    "ranking_policy": {"policy_id": "research_screen_strict_v1"},
                },
            }
        ],
        "research_optimizer_trials": [
            {
                "optimizer_trial_id": "OPTTRIAL-A",
                "optimizer_study_id": "OPTSTUDY-A",
                "trial_number": 3,
                "trial_kind": "optuna_trial",
                "param_hash": "PA",
                "params_json": {"fast_window": 10, "slow_window": 20},
                "value": 0.72,
                "status": "completed",
                "constraints_passed": True,
                "objective_components_json": {
                    "objective_score": 0.70,
                    "score_total": 0.72,
                    "money_model_version": MONEY_MODEL_VERSION,
                    "selection_owner": "optuna.study",
                    "constraint_names": ("min_trade_count",),
                    "constraint_values": (-2.0,),
                },
            },
            {
                "optimizer_trial_id": "OPTTRIAL-B",
                "optimizer_study_id": "OPTSTUDY-A",
                "trial_number": 4,
                "trial_kind": "optuna_trial",
                "param_hash": "PB",
                "params_json": {"fast_window": 30, "slow_window": 80},
                "value": 0.91,
                "status": "completed",
                "constraints_passed": False,
                "objective_components_json": {
                    "objective_score": 0.91,
                    "score_total": 0.91,
                    "money_model_version": MONEY_MODEL_VERSION,
                    "selection_owner": "optuna.study",
                    "constraint_names": ("slippage_sensitivity",),
                    "constraint_values": (0.45,),
                },
            },
        ],
        "research_backtest_runs": [
            {
                **_run_row(
                    run_id="RUN-A-1",
                    params_hash="PA",
                    params_json={"fast_window": 10, "slow_window": 20},
                    window_id="wf-01",
                ),
                "campaign_run_id": "CRUN-A",
                "strategy_version_label": "ma-cross-v1",
                "family_key": "ma_cross",
                "strategy_template_id": "stpl_ma_cross",
            }
        ],
    }

    projection_rows = _optimizer_selection_rows(artifacts)
    selected = _select_rows(projection_rows, request=CandidateProjectionRequest())

    assert len(projection_rows) == 1
    assert selected[0]["ranking_id"].startswith("OPTSEL-")
    assert selected[0]["score_total"] == 0.72
    assert selected[0]["rank_reason_json"]["parameter_values"] == {
        "fast_window": 10,
        "slow_window": 20,
    }
    assert selected[0]["rank_reason_json"]["selection_owner"] == "optuna.study"


@pytest.mark.parametrize("old", [None, "futures_trade_ledger.v1", "futures_trade_ledger.v3"])
def test_obsolete_money_cannot_enter_ranking_optimizer_or_evaluation(old) -> None:
    from trading_advisor_3000.product_plane.research.backtests.evaluation import (
        build_strategy_evaluation_profiles,
    )

    stale = {} if old is None else {"money_model_version": old}
    current = {"money_model_version": MONEY_MODEL_VERSION}
    with pytest.raises(ValueError, match="money_model_version"):
        rank_backtest_results(run_rows=[current], stat_rows=[current], trade_rows=[stale])
    with pytest.raises(ValueError, match="money_model_version"):
        score_optimizer_trial(param_rows=[stale], trade_rows=[])
    with pytest.raises(ValueError, match="money_model_version"):
        build_strategy_evaluation_profiles(ranking_rows=[stale])
    with pytest.raises(ValueError, match="money_model_version"):
        _optimizer_selection_rows(
            {
                "research_optimizer_studies": [{"study_config_json": stale}],
                "research_optimizer_trials": [{}],
                "research_backtest_runs": [current],
            }
        )


@pytest.mark.parametrize(("status", "expected"), [("closed", 49.6), ("open", 90.0)])
def test_stress_cash_charges_only_filled_sides_at_native_ruble_notional(status, expected):
    from trading_advisor_3000.product_plane.research.backtests.ranking import _trade_stress

    # 2 contracts, 50k RUB entry and 20.2k exit each. 10 bps = 0.001.
    trade = dict(
        status=status,
        net_pnl=190,
        qty=2,
        entry_price=100,
        exit_price=101,
        tick_size=0.1,
        tick_value=50,
        exit_tick_size=0.2,
        exit_tick_value=40,
    )
    stressed, _ = _trade_stress([trade], extra_slippage_bps=10)
    assert stressed == pytest.approx(expected)


def test_no_losses_do_not_turn_profit_in_rubles_into_a_ratio():
    scored = score_optimizer_trial(
        param_rows=[
            dict(
                net_pnl=180,
                total_return=0.0018,
                annualized_return=0.45,
                profit_factor=None,
                money_model_version=MONEY_MODEL_VERSION,
                trade_count=1,
                max_drawdown=0,
                win_rate=1,
                avg_trade=180,
                turnover=1,
                fees_paid=1,
                slippage_paid=2,
            )
        ],
        trade_rows=[_cash_trade(180, 1, 2)],
    )
    assert scored["profit_factor_mean"] is None
    assert scored["policy_metric_vector"]["profit_factor"] == 0.0


def test_ranking_rejects_missing_trade_even_when_slippage_gate_disabled():
    run = _run_row(run_id="R", params_hash="P", params_json={}, window_id="wf-01")
    stats = _stat_row(
        run_id="R",
        params_hash="P",
        window_id="wf-01",
        total_return=0.1,
        sharpe=1,
        profit_factor=2,
        max_drawdown=0.05,
        trade_count=1,
    )
    with pytest.raises(ValueError, match="ledger"):
        rank_backtest_results(
            run_rows=[run],
            stat_rows=[stats],
            trade_rows=[],
            policy=RankingPolicy(
                policy_id="no-stress", metric_order=("total_return",), min_slippage_score=0
            ),
        )
