"""Synthetic, sealed DuckDB. Only the new binding attribute is supplied by the test."""

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from trading_advisor_3000.dagster_defs import research_assets as assets
from trading_advisor_3000.product_plane.data_plane import market_reads as mr
from trading_advisor_3000.product_plane.data_plane.delta_runtime import read_delta_table_rows
from trading_advisor_3000.product_plane.research.backtests import (
    batch_runner,
    money,
    projection,
    ranking,
)
from trading_advisor_3000.product_plane.research.io.cache import ResearchFrameCache

PIN = "historical-go-v1-" + "a" * 64
DATASET = "daily-oi-msk-bf5bc36a"
CONTOUR = "pit_active_front"


def install(root, change=None, native=False):
    dbfile = root / "test.duckdb"
    with duckdb.connect(str(dbfile)) as db:
        db.execute(f"""
        CREATE TABLE research_datasets AS SELECT '{DATASET}' dataset_version,
          '{CONTOUR}' contour_id, 'continuous_front' series_mode;
        CREATE TABLE research_bar_views AS
        WITH a AS (
           SELECT *,i bar_index,'2026-03-16 07:00:00+00'::TIMESTAMPTZ AS session_open_ts,
               '2026-03-16 23:59:00+00'::TIMESTAMPTZ session_close_ts,
               session_open_ts + i * INTERVAL '15 minute' ts,
               IF(i < 32, 'BRJ6@MOEX','BRK6@MOEX') contract_id,
               IF(i < 32, 0,1) roll_epoch FROM range(64) t(i), research_datasets)
        SELECT *, 'FUT_BR' instrument_id, '15m' timeframe,
            'analysis' slice_role, contract_id active_contract_id, 'br' series_id,
            ts bar_start_ts, ts + INTERVAL '15 minute' bar_end_ts,
            '2026-03-16'::DATE session_date,
            session_open_ts economics_effective_from_ts,
            session_close_ts economics_effective_to_ts,
            '{PIN}' economics_model_version, 'continuous' price_space,
            i = 31 execution_roll_exit, i = 32 is_roll_bar,
            IF(i = 32, 133, 127) bar_usage_flags, 100 volume,
            100 + i * 0.1 AS close, close + 15 * roll_epoch AS native_close,
            native_close execution_close, 1 execution_step_price_rub,
            0.1 execution_min_step, 1 execution_fx_rate_to_rub, 1 execution_lot_volume,
            1 execution_tick_value_currency, 100 execution_last_settle_price,
            2000::DOUBLE execution_margin_required_estimate
        FROM a;
        CREATE TABLE research_indicator_frames AS
        SELECT ts, instrument_id, contract_id, series_id, series_mode, contour_id,
            dataset_version, 'indicators-v1' indicator_set_version, timeframe,
            IF(i BETWEEN 5 AND 36 OR i BETWEEN 40 AND 55, 102,98) ema_10,
            100 ema_20, 100 ema_50, 1 atr_14 FROM research_bar_views;
        """)
        if native:
            db.execute("""
            UPDATE research_datasets SET series_mode='contract', contour_id='native_tradable';
            UPDATE research_indicator_frames
            SET series_mode='contract',contour_id='native_tradable';
            UPDATE research_bar_views SET series_mode='contract',contour_id='native_tradable',
                price_space='native', active_contract_id='OTHER', execution_roll_exit=false;
            """)
        if change:
            db.execute("UPDATE research_bar_views SET " + change)
    token = hashlib.sha256(dbfile.read_bytes()).hexdigest()
    identity = dict(snapshot_id=token, manifest_sha256=token)
    tables = ["research_datasets", "research_bar_views", "research_indicator_frames"]
    binding = dict(
        schema="market_read_binding.v1",
        engine="duckdb",
        data=identity,
        research=identity,
        research_data_parent=identity,
        catalog_owners={"data": "test_alias", "research": "test_alias"},
        catalogs={"test_alias": {"path": "test.duckdb", "sha256": token}},
        tables={f"research/{t}.delta": "research" for t in tables},
    )
    payload = json.dumps(binding, sort_keys=True).encode()
    sha = hashlib.sha256(payload).hexdigest()
    (root / "bindings").mkdir()
    (root / f"bindings/{sha}.json").write_bytes(payload)
    init = dict(schema="market_storage_selection.v1")
    selection = dict(init, binding_sha256=sha, engine="duckdb", revision=1)
    (root / "storage-selection-initialized.json").write_text(json.dumps(init))
    (root / "storage-selection.json").write_text(json.dumps(selection))
    return mr.market_read_scope(data_root=root, env={mr.MARKET_STORAGE_ROOT_ENV: str(root)})


def kwargs(root, mode="grid", cache=None):
    space = batch_runner.build_ephemeral_strategy_space(
        strategy_version_labels=("ma-cross-v1",), instances_per_strategy=1
    )
    spec = space.search_specs[0]
    if mode == "optuna":
        fixed = {k: (v,) for k, v in spec.parameter_space["rows"][0].items()}
        spec = replace(spec, parameter_mode="product", parameter_space=fixed)
    request = batch_runner.BacktestBatchRequest(
        campaign_run_id="trial",
        strategy_space_id=space.strategy_space_id,
        dataset_version=DATASET,
        contour_id=CONTOUR,
        indicator_set_version="indicators-v1",
        search_specs=(spec,),
        combination_count=1,
        timeframe="15m",
        instrument_ids=("FUT_BR",),
        optimizer_policy={"engine": mode, "n_trials": 1, "seed": 32},
    )
    path = root / "research"
    return dict(
        dataset_output_dir=path,
        indicator_output_dir=path,
        derived_indicator_output_dir=path,
        output_dir=root / "results",
        cache=cache,
        request=request,
    )


@pytest.mark.parametrize("mode", ["grid", "optuna"])
def test_published(tmp_path, mode, monkeypatch):
    cache = ResearchFrameCache()
    args = kwargs(tmp_path, mode, cache)
    args["output_dir"] = tmp_path.parent / mode
    with install(tmp_path) as holder:
        holder.historical_money_version = PIN
        report = batch_runner.run_backtest_batch(**args)
        assert not money.is_historical_margin_run()
        assert not report["cache_hit"] and report["trade_rows"]
        row = read_delta_table_rows(Path(report["output_paths"]["research_backtest_batches"]))[0]
        assert row["dataset_version"] == DATASET and row["uses_future_margin"]
        assert row["money_model_version"] == "futures_trade_ledger.v4." + PIN
        assert not row["projection_allowed"]
        for group in ("run_rows", "trade_rows", "stat_rows"):
            assert {r["money_model_version"] for r in report[group]} == {row["money_model_version"]}
        values = next(iter(cache._entries.values()))[0]
        assert "execution_margin_required_estimate" not in values.signal_frame
        assert "execution_roll_exit" not in values.signal_frame
        assert values.execution_frame["execution_roll_exit"].sum() == 1
        trades = report["trade_rows"]
        assert [(t["entry_price"], t["exit_price"], t["qty"], t["gross_pnl"]) for t in trades] == [
            (100.1, 100.6, 50, -250),
            (100.6, 103.1, 49, 1225),
            (118.8, 119.1, 50, -150),
            (119.1, 120.7, 50, 800),
            (120.7, 121.3, 50, -300),
        ]
        if mode == "optuna":
            assert PIN in str(report["optimizer_study_rows"])
            assert PIN in str(report["optimizer_trial_rows"])
        ranks = ranking.rank_backtest_results(
            backtest_output_dir=args["output_dir"], output_dir=args["output_dir"]
        )
        assert ranks["ranking_rows"]
        assert all(not x["qualifies_for_projection"] for x in ranks["ranking_rows"])
        if mode == "grid":
            check_campaign(args, ranks, monkeypatch)
        with pytest.raises(ValueError, match="historical"):
            projection.project_runtime_candidates(**args, ranking_rows=[])
        assert batch_runner.run_backtest_batch(**args)["cache_hit"]
        holder.historical_money_version = PIN[:-1] + "d"
        with pytest.raises(ValueError, match="economics_model_version"):
            batch_runner.run_backtest_batch(**args)
        assert not money.is_historical_margin_run()


def check_campaign(args, ranks, monkeypatch):
    root, data = args["output_dir"], args["dataset_output_dir"]
    profiles = "research_strategy_evaluation_profiles"
    trades = "research_trade_records"
    for name in (profiles, trades):
        assets.write_delta_table_rows(
            table_path=root / f"{name}.delta", columns={"old": "int"}, rows=[{"old": 1}] * 2
        )
    rank_file = ranks["output_paths"]["research_strategy_rankings"]
    ds = dict(results_output_dir=str(root), materialized_output_dir=str(data))
    profile = assets.research_strategy_evaluation_profiles.op.compute_fn.decorated_fn(
        ds, {"table_path": rank_file}
    )
    assert Path(profile["table_path"]).parent == root / PIN and profile["row_count"] == 1
    with pytest.raises(ValueError, match="different money pin"):
        assets.research_strategy_evaluation_profiles.op.compute_fn.decorated_fn(
            ds, {"table_path": root / "research_strategy_rankings.delta"}
        )
    config = dict(
        dataset_version=DATASET, strategy_space_id=args["request"].strategy_space_id, **ds
    )
    ctx = dict(
        campaign_run_id="trial",
        materialized_root=str(data),
        results_output_dir=str(root),
        research_config=config,
        output_paths={
            k: str(root / f"{k}.delta")
            for k in (*assets.RESEARCH_BACKTEST_ASSETS, "research_run_findings")
        },
    )

    def finalize(**kw):
        del kw["terminal_stage"]
        return assets._campaign_report_from_materialized_assets(**kw)

    monkeypatch.setattr(assets, "_finalize_research_campaign_stage", finalize)
    summary = assets.research_campaign_backtest_summary.op.compute_fn.decorated_fn
    report = summary(ctx, profile)
    assert report["rows_by_table"][trades] == 5 and report["rows_by_table"][profiles] == 1
    assert Path(report["output_paths"][trades]).parent == root / PIN
    with pytest.raises(ValueError, match="unverified"):
        summary(dict(ctx, campaign_run_id="other"), profile)
    with pytest.raises(ValueError):
        summary(ctx, dict(profile, table_path=str(root / f"{profiles}.delta")))
    monkeypatch.setattr(assets, "_existing_research_backtest_context", lambda *_: pytest.fail())
    with pytest.raises(ValueError, match="historical"):
        assets.research_signal_candidates.op.compute_fn.decorated_fn(
            SimpleNamespace(op_execution_context=SimpleNamespace(op_config=config))
        )


@pytest.mark.parametrize(
    "edit",
    [
        "execution_close=close",
        "execution_roll_exit=false",
        "volume=0 WHERE i=31",
        "economics_model_version='stale' WHERE i=1",
    ],
)
def test_bad_root(tmp_path, edit):
    with install(tmp_path, change=edit) as holder:
        holder.historical_money_version = PIN
        with pytest.raises(ValueError, match="scheduled|unverified"):
            batch_runner.run_backtest_batch(**kwargs(tmp_path))
        assert not money.is_historical_margin_run()
        assert not (tmp_path / "results").exists()


@pytest.mark.parametrize("missing", [True, False])
def test_native(tmp_path, missing):
    edit = "execution_margin_required_estimate=NULL" if missing else None
    with install(tmp_path, change=edit, native=True) as holder:
        holder.historical_money_version = PIN
        args = kwargs(tmp_path)
        args["output_dir"] = tmp_path.parent / ("ng" if missing else "ok")
        args["request"] = replace(
            args["request"], contour_id="native_tradable", contract_ids=("BRJ6@MOEX",)
        )
        report = batch_runner.run_backtest_batch(**args)
        if missing:
            assert not report["trade_rows"]
            assert "MONEY_ECONOMICS_MISSING" in {
                r["failure_code"] for r in report["gate_event_rows"]
            }
        else:
            assert report["trade_rows"]
            assert {t["contract_id"] for t in report["trade_rows"]} == {"BRJ6@MOEX"}


def test_history_boundary_and_unchanged_input():
    from dataclasses import make_dataclass

    import pandas as pd
    from trading_advisor_3000.product_plane.research.backtests.publication_money import (
        historical_window,
    )

    frame = pd.DataFrame(
        {"n": [1, 2]}, index=pd.to_datetime(["2022-12-15 20:59Z", "2022-12-15 21:00Z"])
    )
    pair = make_dataclass("Series", ["frame", "signal_frame", "execution_frame"])
    original = pair(frame, frame, frame)
    (kept,) = historical_window([original])
    assert kept.frame.n.tolist() == kept.execution_frame.n.tolist() == [2]
    assert kept.signal_frame.n.tolist() == [2] and len(original.frame) == 2


def test_intervening_settlement_crosses_no_synthetic_fill(monkeypatch, tmp_path):
    from contextlib import nullcontext

    import pandas as pd
    import pricing

    def day(d):
        return pd.Timestamp(f"2026-03-{d}T00:00:00Z")

    def interval(d, tick, price):
        return dict(
            contract_id="BRJ6@MOEX",
            instrument_id="FUT_BR",
            economics_model_version=PIN,
            economics_effective_from_ts=day(d),
            economics_effective_to_ts=day(d + 1),
            execution_last_settle_price=price,
            execution_min_step=1,
            execution_lot_volume=1,
            execution_step_price_rub=tick,
            execution_tick_value_currency=1,
            execution_margin_required_estimate=100 * d,
            execution_fx_rate_to_rub=tick,
        )

    a, b, c = interval(16, 2, 99), interval(17, 3, 104), interval(18, 4, 107)
    b["execution_margin_required_estimate"] = 3500

    class Selected:
        historical_money_version = PIN
        logical_root = tmp_path

        def read_arrow(self, path, **kwargs):
            assert ("contract_id", "=", "BRJ6") in kwargs["filters"]
            return self

        def to_pylist(self):
            return [{k: b.get(v) for k, v in pricing.FIELDS.items()}]

    monkeypatch.setattr(mr, "market_read_scope", lambda: nullcontext(Selected()))

    def value():
        return money._value_native_leg(
            pd.DataFrame([a, c]),
            [day(16), day(18)],
            0,
            1,
            100,
            105,
            0,
            0,
            dict(series_mode="contract", contract_id="BRJ6@MOEX"),
            initial_row=a,
            initial=money.execution_economics_from_row(
                a, entry_price=100, commission_per_contract=0, slippage_ticks=0
            ),
            margin_start=0,
        )

    with money.historical_margin_run(PIN):
        with pytest.raises(money.MoneyModelError, match="nonadjacent"):
            value()
        monkeypatch.setattr(money, "_published", type("Enabled", (), {"get": lambda self: True})())
        assert value()[2:5] == (4 * 2 + 3 * 3 - 2 * 4, 3500, 3500)
        b["execution_margin_required_estimate"] = None
        with pytest.raises(money.MoneyModelError, match="MONEY_ECONOMICS_MISSING"):
            value()
