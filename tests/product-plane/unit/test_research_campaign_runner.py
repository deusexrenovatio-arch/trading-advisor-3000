from __future__ import annotations

import inspect
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from trading_advisor_3000.dagster_defs import research_assets
from trading_advisor_3000.dagster_defs.research_assets import _resolve_research_output_dirs
from trading_advisor_3000.product_plane.contracts.schema_validation import SchemaValidationError
from trading_advisor_3000.product_plane.research import campaigns
from trading_advisor_3000.product_plane.research.datasets import ContinuousFrontPolicy

ROOT = Path(__file__).resolve().parents[3]


def _campaign_payload(
    tmp_path: Path,
    *,
    target_stage: str = "backtest",
    force_rematerialize: bool = False,
) -> dict[str, object]:
    return {
        "campaign_name": "research-campaign-smoke",
        "target_stage": target_stage,
        "canonical_output_dir": (tmp_path / "canonical").as_posix(),
        "materialized_root": (tmp_path / "materialized").as_posix(),
        "runs_root": (tmp_path / "runs").as_posix(),
        "dataset": {
            "dataset_version": "dataset-v1",
            "dataset_name": "dataset",
            "universe_id": "moex-futures",
            "series_mode": "contract",
            "timeframes": ["15m"],
            "base_timeframe": "15m",
            "start_ts": None,
            "end_ts": None,
            "warmup_bars": 10,
            "split_method": "walk_forward",
            "contract_ids": [],
            "instrument_ids": [],
        },
        "profiles": {
            "indicator_set_version": "indicators-v1",
            "indicator_profile_version": "core_v1",
            "derived_indicator_set_version": "derived-v1",
            "derived_indicator_profile_version": "core_v1",
        },
        "strategy_space": {
            "family_keys": ["ma_cross"],
            "template_ids": [],
            "exclude_template_manifest_hashes": [],
            "max_parameter_combinations": 64,
            "search_space_overrides": {},
        },
        "backtest": {
            "param_batch_size": 10,
            "series_batch_size": 2,
            "backtest_timeframe": "15m",
            "fees_bps": 0.0,
            "slippage_bps": 2.5,
            "allow_short": True,
            "window_count": 1,
        },
        "ranking_policy": {
            "policy_id": "research_screen_strict_v1",
            "metric_order": ["sharpe", "profit_factor", "max_drawdown", "total_return"],
            "require_out_of_sample_pass": True,
            "min_trade_count": 12,
            "min_trade_count_per_fold": 4,
            "min_fold_count": 2,
            "max_drawdown_cap": 0.25,
            "min_positive_fold_ratio": 0.67,
            "stress_slippage_bps": 12.5,
            "min_parameter_stability": 0.55,
            "min_slippage_score": 0.6,
        },
        "projection_policy": {
            "selection_policy": "all_policy_pass",
            "max_candidates_per_partition": 1,
            "min_robust_score": 0.0,
            "decision_lag_bars_max": 4,
        },
        "execution": {
            "force_rematerialize": force_rematerialize,
            "raise_on_error": True,
        },
    }


def _load_json(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return payload


def test_run_campaign_route_is_removed_from_operator_surface() -> None:
    assert not hasattr(campaigns, "run_campaign")


def _seed_reusable_materialization(
    materialized_root: Path, *, materialization_key: str = ""
) -> None:
    for table_name in campaigns.DATA_PREP_TABLES:
        log_dir = materialized_root / f"{table_name}.delta" / "_delta_log"
        log_dir.mkdir(parents=True, exist_ok=True)
        (log_dir / "00000000000000000000.json").write_text("{}", encoding="utf-8")
    if materialization_key:
        (materialized_root / campaigns.MATERIALIZATION_LOCK_FILENAME).write_text(
            json.dumps({"materialization_key": materialization_key}),
            encoding="utf-8",
        )


def test_normalize_campaign_accepts_optuna_strategy_optimizer(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="backtest")
    strategy_space = dict(payload["strategy_space"])  # type: ignore[arg-type]
    strategy_space["optimizer"] = {
        "engine": "optuna",
        "sampler": "tpe",
        "seed": 7,
        "n_trials": 16,
        "objective": "robust_oos_trial_v1",
        "direction": "maximize",
        "top_k": 2,
        "radius": 1,
        "max_neighborhood_trials": 4,
        "ranking_policy": {
            "policy_id": "optimizer_smoke_v1",
            "metric_order": ["sharpe", "profit_factor"],
            "require_out_of_sample_pass": False,
            "min_trade_count": 1,
            "min_trade_count_per_fold": 1,
            "min_fold_count": 1,
            "max_drawdown_cap": 1.0,
            "min_positive_fold_ratio": 0.0,
            "stress_slippage_bps": 0.0,
            "min_parameter_stability": 0.0,
            "min_slippage_score": 0.0,
        },
    }
    payload["strategy_space"] = strategy_space

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)

    assert normalized["strategy_space"]["optimizer"] == strategy_space["optimizer"]


def test_normalize_campaign_forwards_money_backtest_policy(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="backtest")
    backtest = payload["backtest"]
    assert isinstance(backtest, dict)
    backtest.update(
        {
            "sizing_mode": "risk_per_trade",
            "risk_per_trade_pct": 0.02,
            "max_contracts": 7,
            "max_margin_fraction": 0.4,
            "commission_per_contract": 3.5,
            "slippage_ticks": 1.25,
        }
    )

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)
    common = campaigns._dagster_common_kwargs(  # type: ignore[attr-defined]
        normalized_config=normalized,
        materialized_root=tmp_path / "materialized",
        results_root=tmp_path / "results",
        reuse_existing_materialization=False,
        campaign_id="campaign",
        campaign_run_id="run",
    )

    assert common["sizing_mode"] == "risk_per_trade"
    assert common["risk_per_trade_pct"] == 0.02
    assert common["max_contracts"] == 7
    assert common["max_margin_fraction"] == 0.4
    assert common["commission_per_contract"] == 3.5
    assert common["slippage_ticks"] == 1.25


def test_normalize_campaign_rejects_removed_money_mode(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="backtest")
    backtest = payload["backtest"]
    assert isinstance(backtest, dict)
    backtest["money_mode"] = "legacy_vectorbt"

    with pytest.raises(SchemaValidationError, match="money_mode"):
        campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)


def test_campaign_routes_continuous_front_indicator_execution_modes(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    execution = dict(payload["execution"])  # type: ignore[arg-type]
    execution["continuous_front_indicator_qc_mode"] = "audit"
    execution["continuous_front_indicator_sidecar_materialization_mode"] = "spark"
    execution["spark_master"] = "local[4]"
    payload["execution"] = execution

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)
    common = campaigns._dagster_common_kwargs(  # type: ignore[attr-defined]
        normalized_config=normalized,
        materialized_root=tmp_path / "materialized",
        results_root=tmp_path / "runs",
        reuse_existing_materialization=False,
        campaign_id="campaign",
        campaign_run_id="run",
    )

    assert common["continuous_front_indicator_qc_mode"] == "audit"
    assert common["continuous_front_indicator_sidecar_materialization_mode"] == "spark"
    assert common["spark_master"] == "local[4]"


def test_backtest_cannot_be_submitted_to_data_prep(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not compatible"):
        research_assets.build_research_campaign_run_config(
            operation="rebuild",
            campaign_config=_campaign_payload(tmp_path, target_stage="backtest"),
            repo_root=ROOT,
            dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        )
    assert not (tmp_path / "runs").exists()


def test_campaign_rejects_python_continuous_front_sidecar_mode(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    execution = dict(payload["execution"])  # type: ignore[arg-type]
    execution["continuous_front_indicator_sidecar_materialization_mode"] = "python"
    payload["execution"] = execution

    with pytest.raises(
        ValueError,
        match="execution.continuous_front_indicator_sidecar_materialization_mode",
    ):
        campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)


def test_normalize_campaign_builds_default_nested_validation_plan(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="backtest")
    dataset = dict(payload["dataset"])  # type: ignore[arg-type]
    dataset["start_ts"] = "2021-04-01T00:00:00Z"
    dataset["end_ts"] = "2026-03-31T23:59:59Z"
    dataset["warmup_bars"] = 300
    payload["dataset"] = dataset
    payload["validation"] = {
        "scheme": "nested_walk_forward_v1",
        "leakage_controls": {"purge_bars": 32, "embargo_bars": 16},
    }

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)
    plan = campaigns._build_validation_plan(normalized)  # type: ignore[attr-defined]

    assert normalized["validation"]["outer_folds"]["train_months"] == 18
    assert plan["outer_fold_count"] == 14
    assert plan["inner_fold_count"] == 42
    assert {
        row["optimizer_visible"] for row in plan["windows"] if row["fold_role"] == "confirmation"
    } == {False}


def test_public_data_prep_summary_validates_actual_physical_tables_and_total_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from trading_advisor_3000.product_plane.research.continuous_front import (
        continuous_front_store_contract,
    )
    from trading_advisor_3000.product_plane.research.continuous_front_indicators import (
        continuous_front_indicator_store_contract,
    )
    from trading_advisor_3000.product_plane.research.datasets import research_dataset_store_contract
    from trading_advisor_3000.product_plane.research.derived_indicators import (
        research_derived_indicator_store_contract,
    )
    from trading_advisor_3000.product_plane.research.indicators import indicator_store_contract
    from trading_advisor_3000.product_plane.research.jobs import _common

    assets = list(research_assets.RESEARCH_DATA_PREP_JOB_ASSETS)
    assert len(assets) == 17 and "research_data_snapshot" in assets
    contracts = {
        **continuous_front_store_contract(),
        **research_dataset_store_contract(),
        **indicator_store_contract(),
        **research_derived_indicator_store_contract(),
        **continuous_front_indicator_store_contract(),
    }
    physical_assets = set(assets) - {"research_data_snapshot"}
    annual_tables = {
        "research_bar_views",
        "research_indicator_frames",
        "research_derived_indicator_frames",
        "continuous_front_indicator_frames",
        "continuous_front_derived_indicator_frames",
    }
    actual_columns = {
        name: list(dict(contracts[name]["columns"]))
        + (["ts_close_year"] if name in annual_tables else [])
        for name in physical_assets
    }
    # CF bars and input-frame are physically flat in the consumed candidate.
    assert "ts_close_year" not in actual_columns["continuous_front_bars"]
    assert "ts_close_year" not in actual_columns["cf_indicator_input_frame"]
    report = {
        "selected_assets": assets,
        "materialized_assets": assets,
        "output_paths": {name: str(tmp_path / f"{name}.delta") for name in assets},
        "rows_by_table": {name: 3 for name in assets},
        "total_rows_by_table": {name: 10 for name in assets},
    }
    touched: set[str] = set()

    def has_log(path):
        assert path.stem != "research_data_snapshot", "snapshot publication is not a Delta table"
        touched.add(path.stem)
        return True

    monkeypatch.setattr(_common, "has_delta_log", has_log)
    monkeypatch.setattr(_common, "delta_table_columns", lambda path: actual_columns[path.stem])
    monkeypatch.setattr(_common, "count_delta_table_rows", lambda path: 10)
    monkeypatch.setattr(
        research_assets, "_campaign_report_from_materialized_assets", lambda **kwargs: report
    )
    for helper in (
        "_write_materialization_lock",
        "_write_publish_commit",
        "write_json",
        "_write_logs",
        "_write_terminal_artifacts",
        "_write_status",
    ):
        monkeypatch.setattr(campaigns, helper, lambda *args, **kwargs: None)
    for helper in (
        "_campaign_registry_output_paths",
        "_build_duration_metrics",
        "_build_result_digest",
        "_build_artifacts_index",
    ):
        monkeypatch.setattr(campaigns, helper, lambda *args, **kwargs: {})
    monkeypatch.setattr(campaigns, "_build_terminal_summary", lambda **kwargs: kwargs)
    monkeypatch.setattr(research_assets, "write_campaign_run", lambda **kwargs: None)
    monkeypatch.setattr(research_assets, "write_strategy_note", lambda **kwargs: None)
    context = {
        "target_stage": "data_prep",
        "repo_root": str(ROOT),
        "run_root": str(tmp_path / "run"),
        "results_output_dir": str(tmp_path / "results"),
        "registry_root": str(tmp_path / "registry"),
        "materialized_root": str(tmp_path / "materialized"),
        "normalized_config": _campaign_payload(tmp_path, target_stage="data_prep"),
        "warnings": [],
        "executed_steps": ["research_data_prep"],
        "reused_steps": [],
        "materialization_key": "summary-fixture",
        "campaign_id": "campaign-fixture",
        "campaign_run_id": "campaign-run-fixture",
        "campaign_name": "summary-fixture",
        "config_fingerprint": "fingerprint-fixture",
        "reuse_existing_materialization": False,
        "started_at": "2026-10-12T00:00:00Z",
        "run_id": "summary-run-fixture",
    }
    public_summary = research_assets.research_campaign_data_prep_summary.op.compute_fn.decorated_fn
    summary = public_summary(context, {})
    assert campaigns.validate_research_contracts is _common.validate_research_contracts
    assert summary["status"] == "success"
    assert summary["dagster_materialized_assets"] == assets
    assert "research_data_snapshot" in summary["dagster_materialized_assets"]
    assert summary["rows_by_table"] == report["rows_by_table"]
    assert touched == physical_assets

    actual_columns["continuous_front_derived_indicator_frames"].append(
        "unregistered_business_value"
    )
    with pytest.raises(RuntimeError, match="schema mismatch.*unregistered_business_value"):
        public_summary(context, {})


def test_normalize_campaign_config_sorts_timeframes_and_filters(tmp_path: Path) -> None:
    raw = _campaign_payload(tmp_path)
    raw["dataset"]["timeframes"] = ["1h", "15m", "15m"]  # type: ignore[index]
    raw["dataset"]["contract_ids"] = ["Si-6.26", "BR-6.26", "BR-6.26"]  # type: ignore[index]
    raw["dataset"]["instrument_ids"] = ["Si", "BR", "BR"]  # type: ignore[index]

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)

    assert normalized["dataset"]["timeframes"] == ["15m", "1h"]
    assert normalized["dataset"]["contract_ids"] == ["BR-6.26", "Si-6.26"]
    assert normalized["dataset"]["instrument_ids"] == ["BR", "Si"]


def test_normalize_campaign_config_keeps_absent_volume_profile_absent(tmp_path: Path) -> None:
    raw = _campaign_payload(tmp_path)

    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)

    assert "volume_profile" not in normalized


def test_materialization_key_is_deterministic_for_semantically_equivalent_configs(
    tmp_path: Path,
) -> None:
    raw_a = _campaign_payload(tmp_path)
    raw_b = _campaign_payload(tmp_path)
    raw_b["dataset"]["timeframes"] = ["15m", "15m"]  # type: ignore[index]
    raw_b["dataset"]["contract_ids"] = ["BR-6.26", "BR-6.26"]  # type: ignore[index]
    raw_a["dataset"]["contract_ids"] = ["BR-6.26"]  # type: ignore[index]

    normalized_a = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_a)
    normalized_b = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_b)

    assert campaigns.build_config_fingerprint(normalized_a) == campaigns.build_config_fingerprint(
        normalized_b
    )
    assert campaigns.build_materialization_key(normalized_a) == campaigns.build_materialization_key(
        normalized_b
    )


def test_materialization_key_ignores_dataset_name_and_universe_id(tmp_path: Path) -> None:
    raw_a = _campaign_payload(tmp_path)
    raw_b = _campaign_payload(tmp_path)
    raw_b["dataset"]["dataset_name"] = "renamed-dataset"  # type: ignore[index]
    raw_b["dataset"]["universe_id"] = "renamed-universe"  # type: ignore[index]

    normalized_a = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_a)
    normalized_b = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_b)

    assert campaigns.build_materialization_key(normalized_a) == campaigns.build_materialization_key(
        normalized_b
    )


def test_materialization_key_changes_when_continuous_front_policy_changes(tmp_path: Path) -> None:
    raw_a = _campaign_payload(tmp_path)
    raw_b = _campaign_payload(tmp_path)
    raw_a["dataset"]["series_mode"] = "continuous_front"  # type: ignore[index]
    raw_b["dataset"]["series_mode"] = "continuous_front"  # type: ignore[index]
    raw_a["dataset"]["continuous_front_policy"] = ContinuousFrontPolicy(
        confirmation_bars=1
    ).to_config_dict()  # type: ignore[index]
    raw_b["dataset"]["continuous_front_policy"] = ContinuousFrontPolicy(
        confirmation_bars=3
    ).to_config_dict()  # type: ignore[index]

    normalized_a = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_a)
    normalized_b = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_b)

    assert campaigns.build_materialization_key(normalized_a) != campaigns.build_materialization_key(
        normalized_b
    )


def test_materialization_key_changes_when_volume_profile_source_changes(tmp_path: Path) -> None:
    raw_a = _campaign_payload(tmp_path)
    raw_b = _campaign_payload(tmp_path)
    raw_a["volume_profile"] = {
        "raw_1m_table_path": (tmp_path / "raw-a" / "raw_moex_history.delta").as_posix(),
        "tick_size_by_instrument": {"BR": 1.0},
    }
    raw_b["volume_profile"] = {
        "raw_1m_table_path": (tmp_path / "raw-b" / "raw_moex_history.delta").as_posix(),
        "tick_size_by_instrument": {"BR": 1.0},
    }

    normalized_a = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_a)
    normalized_b = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw_b)

    assert campaigns.build_materialization_key(normalized_a) != campaigns.build_materialization_key(
        normalized_b
    )


def test_volume_profile_tick_sizes_reject_non_finite_values(tmp_path: Path) -> None:
    raw = _campaign_payload(tmp_path)
    raw["volume_profile"] = {
        "raw_1m_table_path": (tmp_path / "raw" / "raw_moex_history.delta").as_posix(),
        "tick_size_by_instrument": {"BR": float("inf")},
    }

    with pytest.raises(
        campaigns.CampaignBlockedError,
        match=re.escape("volume_profile.tick_size_by_instrument values must be finite and > 0"),
    ):
        campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)


def test_materialization_lock_records_continuous_front_policy(tmp_path: Path) -> None:
    raw = _campaign_payload(tmp_path, target_stage="data_prep")
    raw["dataset"]["series_mode"] = "continuous_front"  # type: ignore[index]
    raw["dataset"]["continuous_front_policy"] = ContinuousFrontPolicy(
        confirmation_bars=3
    ).to_config_dict()  # type: ignore[index]
    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)
    materialized_root = tmp_path / "materialized-lock"

    campaigns._write_materialization_lock(  # type: ignore[attr-defined]
        materialized_root=materialized_root,
        materialization_key=campaigns.build_materialization_key(normalized),
        normalized_config=normalized,
        campaign_id="camp_lock",
        campaign_run_id="crun_lock",
        report={
            "output_paths": {
                name: (materialized_root / f"{name}.delta").as_posix()
                for name in campaigns.DATA_PREP_TABLES
            }
        },
    )

    lock = _load_json(materialized_root / campaigns.MATERIALIZATION_LOCK_FILENAME)
    assert lock["continuous_front_policy"]["confirmation_bars"] == 3


def test_campaign_run_config_forwards_volume_profile_config_to_data_prep(
    tmp_path: Path,
) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    raw_1m_path = tmp_path / "raw" / "raw_moex_history.delta"
    payload["volume_profile"] = {
        "raw_1m_table_path": raw_1m_path.as_posix(),
        "tick_size_by_instrument": {"Si": 10.0, "BR": 1.0},
    }
    execution = dict(payload["execution"])  # type: ignore[arg-type]
    execution["spark_master"] = "local[4]"
    payload["execution"] = execution

    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=payload,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
    )
    context_config = run_config["ops"]["research_campaign_context"]["config"]
    data_prep_config = run_config["ops"]["research_datasets"]["config"]

    assert context_config["campaign_config"]["target_stage"] == "data_prep"
    assert data_prep_config["derived_indicator_profile_version"] == "core_v1"
    assert data_prep_config["spark_master"] == "local[4]"
    assert data_prep_config["volume_profile_raw_1m_table_path"] == raw_1m_path.resolve().as_posix()
    assert data_prep_config["volume_profile_tick_size_by_instrument"] == {"BR": 1.0, "Si": 10.0}


def test_research_output_dirs_fail_closed_for_partial_or_mixed_dir_inputs(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        _resolve_research_output_dirs(materialized_output_dir=tmp_path / "materialized-only")

    with pytest.raises(ValueError):
        _resolve_research_output_dirs(
            research_output_dir=tmp_path / "shared-research-root",
            results_output_dir=tmp_path / "results",
        )


def test_dispatch_campaign_route_is_removed() -> None:
    assert not hasattr(campaigns, "_dispatch_campaign")


@pytest.mark.parametrize(
    ("force_rematerialize", "expected_reuse"),
    (
        (False, True),
        (True, False),
    ),
)
def test_campaign_run_config_reuse_decision_respects_force_flag(
    tmp_path: Path,
    force_rematerialize: bool,
    expected_reuse: bool,
) -> None:
    payload = _campaign_payload(
        tmp_path, target_stage="data_prep", force_rematerialize=force_rematerialize
    )
    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)
    materialization_key = campaigns.build_materialization_key(normalized)
    materialized_root = Path(str(normalized["materialized_root"]))
    _seed_reusable_materialization(materialized_root, materialization_key=materialization_key)

    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=payload,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
    )
    prep_config = run_config["ops"]["research_datasets"]["config"]

    assert prep_config["reuse_existing_materialization"] is expected_reuse
    assert "start_strategy_cascade" not in prep_config
    assert prep_config["materialized_output_dir"] == materialized_root.as_posix()


def test_campaign_run_config_rejects_invalid_config(tmp_path: Path) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    del payload["dataset"]["base_timeframe"]  # type: ignore[index]

    with pytest.raises(SchemaValidationError):
        research_assets.build_research_campaign_run_config(
            operation="rebuild",
            campaign_config=payload,
            repo_root=ROOT,
            dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        )


def test_campaign_run_config_does_not_write_artifacts_before_dagster_run(
    tmp_path: Path,
) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=payload,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
    )

    assert "research_campaign_context" in run_config["ops"]
    assert not (tmp_path / "runs").exists()


def test_data_prep_summary_cannot_publish_backtest_results(tmp_path: Path) -> None:
    with pytest.raises(campaigns.CampaignBlockedError, match="only data preparation"):
        campaigns._build_result_digest(target_stage="backtest", results_root=tmp_path)


def test_native_ranking_digest_orders_scores_and_reports_policy_failures(tmp_path: Path) -> None:
    from trading_advisor_3000.product_plane.research.backtests import store

    with store.transaction(tmp_path) as db:
        store.write(
            db,
            "research_strategy_rankings",
            [
                {
                    "ranking_id": f"R{i}",
                    "instrument_id": "BR",
                    "contract_id": "BR-7.26",
                    "timeframe": "15m",
                    "rank": 2 - i,
                    "strategy_instance_id": f"S{i}",
                    "family_key": "test",
                    "score_total": score,
                    "policy_failure_reasons_json": ["too_few_trades"] if i else [],
                }
                for i, score in enumerate((0.71, 0.9123456))
            ],
        )
        store.write(
            db,
            "research_strategy_evaluation_profiles",
            [
                {"evaluation_profile_id": "P0", "verdict": "research"},
                {"evaluation_profile_id": "P1", "verdict": "reject"},
            ],
        )
        digest = store.digest(db)

    first, second = digest["ranking_top_rows"]
    assert (first["strategy_instance_id"], second["strategy_instance_id"]) == ("S1", "S0")
    assert first["score_total"] == 0.912346
    assert first["policy_failure_reasons"] == ["too_few_trades"]
    assert second["policy_failure_reasons"] == []
    assert digest["strategy_evaluation_count"] == 2
    assert digest["strategy_evaluations_by_verdict"] == {"research": 1, "reject": 1}
    assert digest["projection_qualified_count"] == 0


def test_result_digest_records_forced_data_prep_proof(tmp_path: Path) -> None:
    materialized_root = tmp_path / "forced-proof"
    output_paths = {}
    rows_by_table = {}
    for index, table_name in enumerate(campaigns.DATA_PREP_TABLES, start=1):
        table_path = materialized_root / f"{table_name}.delta"
        (table_path / "_delta_log").mkdir(parents=True, exist_ok=True)
        output_paths[table_name] = table_path.as_posix()
        rows_by_table[table_name] = index * 10

    digest = campaigns._build_result_digest(
        target_stage="data_prep",
        results_root=tmp_path / "results",
        rows_by_table=rows_by_table,
        materialized_root=materialized_root,
        output_paths=output_paths,
        executed_steps=("research_data_prep",),
        reused_steps=(),
        force_rematerialize=True,
    )

    assert digest is not None
    proof = digest["data_prep_proof"]
    assert proof["mode"] == "forced_refresh"
    assert proof["force_rematerialize"] is True
    assert proof["materialized_root"] == materialized_root.as_posix()
    assert proof["tables"]["research_bar_views"]["row_count"] == rows_by_table["research_bar_views"]
    assert proof["tables"]["research_bar_views"]["has_delta_log"] is True


def test_dagster_failure_summary_writer_persists_failed_campaign_artifacts(
    tmp_path: Path,
) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=payload)
    _seed_reusable_materialization(
        Path(str(normalized["materialized_root"])),
        materialization_key=campaigns.build_materialization_key(normalized),
    )
    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=payload,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        run_id="failed-dagster-run",
    )

    wrote = research_assets._write_failed_research_campaign_summary(  # type: ignore[attr-defined]
        run_config=run_config,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        dagster_run_id="dagster-run-id",
    )
    context_config = run_config["ops"]["research_campaign_context"]["config"]
    campaign_context = research_assets._build_research_campaign_context_payload(  # type: ignore[attr-defined]
        context_config=context_config,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        dagster_run_id="dagster-run-id",
        write_start_artifacts=False,
    )
    run_root = Path(str(campaign_context["run_root"]))
    persisted_summary = _load_json(run_root / "run-summary.json")

    assert wrote is True
    assert persisted_summary["status"] == "failed"
    assert persisted_summary["error"]["type"] == "DagsterRunFailure"
    assert persisted_summary["dagster_selected_assets"][0] == "research_campaign_context"
    assert _load_json(run_root / "status.json")["status"] == "failed"


def test_continuous_front_sidecar_failure_marks_campaign_status_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _campaign_payload(tmp_path, target_stage="data_prep")
    dataset = dict(payload["dataset"])  # type: ignore[arg-type]
    dataset["series_mode"] = "continuous_front"
    payload["dataset"] = dataset
    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=payload,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        run_id="failed-data-prep-run",
    )
    op_config = run_config["ops"]["continuous_front_indicator_acceptance_report"]["config"]
    dagster_run = SimpleNamespace(
        run_config=run_config,
        job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        run_id="dagster-run-id",
    )
    context = SimpleNamespace(
        op_execution_context=SimpleNamespace(
            op_config=op_config,
            run_config=run_config,
            dagster_run=dagster_run,
            job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
            run_id="dagster-run-id",
        ),
        dagster_run=dagster_run,
        job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        run_id="dagster-run-id",
        log=SimpleNamespace(warning=lambda *_args, **_kwargs: None),
    )

    monkeypatch.setattr(
        research_assets,
        "_existing_research_dataset_context",
        lambda _config: {
            "materialized_output_dir": (tmp_path / "materialized").as_posix(),
            "dataset_manifest": {"series_mode": "continuous_front"},
        },
    )

    def _fail_sidecar(_research_datasets: dict[str, object]) -> dict[str, object]:
        raise RuntimeError("sidecar failed")

    monkeypatch.setattr(
        research_assets,
        "_run_continuous_front_indicator_sidecar",
        _fail_sidecar,
    )

    with pytest.raises(RuntimeError, match="sidecar failed"):
        research_assets.continuous_front_indicator_acceptance_report.op.compute_fn.decorated_fn(  # type: ignore[attr-defined]
            context
        )

    context_config = run_config["ops"]["research_campaign_context"]["config"]
    campaign_context = research_assets._build_research_campaign_context_payload(  # type: ignore[attr-defined]
        context_config=context_config,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
        dagster_run_id="dagster-run-id",
        write_start_artifacts=False,
    )
    run_root = Path(str(campaign_context["run_root"]))

    assert _load_json(run_root / "status.json")["status"] == "failed"
    assert _load_json(run_root / "run-summary.json")["status"] == "failed"


def test_dagster_failure_summary_writer_ignores_non_campaign_runs() -> None:
    wrote = research_assets._write_failed_research_campaign_summary(  # type: ignore[attr-defined]
        run_config={"ops": {}},
        dagster_job_name=research_assets.RESEARCH_BACKTEST_JOB_NAME,
        dagster_run_id="dagster-run-id",
    )

    assert wrote is False


def _calendar_roll_fixture():
    return _load_json(ROOT / "tests/product-plane/fixtures/contracts/native_cf_inputs.v1.json")[
        "calendar_roll_schedule"
    ]


def test_calendar_schedule_survives_campaign_and_legacy_dagster_route(tmp_path, monkeypatch):
    raw = _campaign_payload(tmp_path, target_stage="data_prep")
    schedule = _calendar_roll_fixture()
    raw["dataset"]["series_mode"] = "continuous_front"
    raw["dataset"]["calendar_roll_schedule"] = schedule
    normalized = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)
    assert normalized["dataset"]["calendar_roll_schedule"] == schedule
    run_config = research_assets.build_research_campaign_run_config(
        operation="rebuild",
        campaign_config=raw,
        repo_root=ROOT,
        dagster_job_name=research_assets.RESEARCH_DATA_PREP_JOB_NAME,
    )
    config = run_config["ops"]["continuous_front_bars"]["config"]
    assert config["calendar_roll_schedule"] == schedule
    calls = []

    def legacy_job(**kwargs):
        calls.append(kwargs)
        return {"status": "PASS", "output_paths": {}, "rows_by_table": {}, "qc_rows": []}

    monkeypatch.setattr(research_assets, "run_continuous_front_spark_job", legacy_job)
    monkeypatch.setattr(
        research_assets,
        "_canonical_contract_economics_path",
        lambda _config: tmp_path / "economics.delta",
    )
    context = SimpleNamespace(op_execution_context=SimpleNamespace(op_config=config))
    function = inspect.unwrap(research_assets.continuous_front_bars.op.compute_fn.decorated_fn)
    function(context)
    assert len(calls) == 1
    assert calls[0]["calendar_roll_schedule"] == schedule
    assert calls[0]["policy"].calendar_roll_offset_trading_days == 2
    assert "input_mode" not in calls[0] and "definitions" not in calls[0]


def test_calendar_source_pin_changes_materialization_identity(tmp_path):
    raw = _campaign_payload(tmp_path, target_stage="data_prep")
    raw["dataset"]["calendar_roll_schedule"] = _calendar_roll_fixture()
    original = campaigns.normalize_campaign_config(repo_root=ROOT, raw=raw)
    changed = json.loads(json.dumps(original))
    changed["dataset"]["calendar_roll_schedule"]["governing_rules"][0]["body"]["sha256"] = "f" * 64
    assert campaigns.build_config_fingerprint(original) != campaigns.build_config_fingerprint(
        changed
    )
    assert campaigns.build_materialization_key(original) != campaigns.build_materialization_key(
        changed
    )
