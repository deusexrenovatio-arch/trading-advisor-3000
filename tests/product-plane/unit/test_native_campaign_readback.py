"""Cross-check the native publisher with a separate consumer on two synthetic series."""

import runpy
from pathlib import Path

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.backtests import store

ROOT = Path(__file__).resolve().parents[3]
verify = runpy.run_path(str(ROOT / "deployment/duckdb-production/verify_campaign.py"))[
    "verify_tables"
]
MODEL = "model"


@pytest.fixture(scope="module")
def published():
    instruments = ["A", "B"]
    cfg = dict(
        dataset=dict(instrument_ids=instruments),
        backtest=dict(backtest_timeframe="15m"),
        strategy_space=dict(family_keys=["ma_cross"]),
    )
    info = dict(
        campaign_run_id="run",
        campaign_id="campaign",
        campaign_name="pair",
        dagster_run_id="job",
        config_fingerprint="fingerprint",
        strategy_space_id="space",
        dataset_version="dataset",
        status="success",
        publication={},
        durations={"total_seconds": 1},
    )
    base = dict(
        **info,
        money_model_version=MODEL,
        backtest_batch_id="batch",
        uses_future_margin=True,
        projection_allowed=False,
    )
    # The publisher projects the supplied values onto each table's declared columns.
    rows = [
        dict(
            **base,
            instrument_id=i,
            universe_key=i,
            instrument_count=1,
            dataset_id="dataset",
            contract_id="continuous-front",
            timeframe="15m",
            family_key="ma_cross",
            strategy_instance_id="same",
            backtest_run_id=i,
            search_run_id=i,
            trade_id=i,
            ranking_id=i,
            evaluation_profile_id=i,
            rank=1,
            score_total=0.25,
            policy_failure_reasons_json=[],
            params_json={"window": 10},
            trade_count=1,
            trade_count_total=1,
            optimizer_visible=True,
            fold_role="legacy_validation",
            qualifies_for_projection=False,
            verdict="reject",
            paper_trade_ready=False,
            paper_signal_ready=False,
            live_candidate_ready=False,
        )
        for i in instruments
    ]
    with duckdb.connect() as db:
        store.write(db, "research_backtest_batches", [base])
        for table in (
            "vbt_search_runs",
            "backtest_runs",
            "strategy_stats",
            "trade_records",
            "strategy_rankings",
            "strategy_evaluation_profiles",
        ):
            store.write(db, "research_" + table, rows)
        info["result_digest"] = store.digest(db)
        info["rows_by_table"] = store.publish(db, info, cfg)
        assert [r["instrument"] for r in verify(db, info, cfg, MODEL)] == instruments
        yield db, info, cfg


@pytest.mark.parametrize(
    ("change", "label"),
    [
        ("rankings_index SET score_total=0", "rankings_index"),
        ("backtest_runs SET trade_count=2", "statistics"),
        ("backtest_batches SET projection_allowed=true", "historical batch"),
        ("strategy_evaluation_profiles SET ranking_id='bad'", "evaluation references"),
        ("strategy_rankings SET rank=2", "instrument ranks"),
        ("strategy_stats SET money_model_version='bad'", "research_strategy_stats"),
        ("vbt_search_runs SET universe_key='bad'", "backtest references"),
        ("strategy_rankings SET trade_count_total=2", "ranked statistics"),
    ],
)
def test_corrupt_rows_are_rejected(published, change, label):
    db, info, cfg = published
    db.begin()
    try:
        db.execute("UPDATE research_" + change)
        with pytest.raises(ValueError, match=label):
            verify(db, info, cfg, MODEL)
    finally:
        db.rollback()
