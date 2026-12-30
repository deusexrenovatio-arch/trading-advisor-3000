from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from trading_advisor_3000.product_plane.contracts.schema_validation import (
    load_schema,
    validate_schema,
)
from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    delta_table_column_value_counts,
    delta_table_columns,
    has_delta_log,
    read_delta_table_frame,
    read_delta_table_rows,
)
from trading_advisor_3000.product_plane.research.jobs._common import (
    validate_research_contracts as validate_research_contracts,
)
from trading_advisor_3000.product_plane.research.jobs._common import (
    write_json,
)
from trading_advisor_3000.product_plane.research.registry_store import (
    append_rankings_index,
    append_run_stats_index,
    registry_output_paths,
)

from .campaign_config import (
    CampaignBlockedError,
    _build_validation_plan,
    _stable_hash,
    build_config_fingerprint,
    resolve_path,
)
from .campaign_config import (
    load_campaign_file as load_campaign_file,
)
from .campaign_config import (
    normalize_campaign_config as normalize_campaign_config,
)

RUN_SUMMARY_SCHEMA = Path(
    "src/trading_advisor_3000/product_plane/contracts/schemas/research_run_summary.v1.json"
)
STATUS_VALUES = {"queued", "running", "success", "failed", "blocked"}
TARGET_STEPS = {
    "data_prep": ("research_data_prep",),
    "backtest": ("research_data_prep", "strategy_registry_refresh", "backtest", "ranking"),
    "projection": (
        "research_data_prep",
        "strategy_registry_refresh",
        "backtest",
        "ranking",
        "projection",
    ),
}
DATA_PREP_TABLES = (
    "continuous_front_bars",
    "continuous_front_roll_events",
    "continuous_front_adjustment_ladder",
    "continuous_front_qc_report",
    "research_datasets",
    "research_instrument_tree",
    "research_bar_views",
    "research_indicator_frames",
    "research_derived_indicator_frames",
)
MATERIALIZATION_LOCK_FILENAME = "materialization.lock.json"
RESEARCH_DATA_PREP_KWARGS = {
    "canonical_output_dir",
    "materialized_output_dir",
    "results_output_dir",
    "campaign_id",
    "campaign_run_id",
    "dataset_version",
    "dataset_name",
    "universe_id",
    "timeframes",
    "base_timeframe",
    "start_ts",
    "end_ts",
    "warmup_bars",
    "split_method",
    "series_mode",
    "continuous_front_policy",
    "calendar_roll_schedule",
    "dataset_contract_ids",
    "dataset_instrument_ids",
    "spark_master",
    "indicator_set_version",
    "indicator_profile_version",
    "derived_indicator_set_version",
    "derived_indicator_profile_version",
    "volume_profile_raw_1m_table_path",
    "volume_profile_tick_size_by_instrument",
    "validation_plan",
    "continuous_front_indicator_qc_mode",
    "continuous_front_indicator_sidecar_materialization_mode",
    "code_version",
    "reuse_existing_materialization",
}


def resolve_repo_root() -> Path:
    return Path(__file__).resolve().parents[4]


def utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def build_run_id() -> str:
    return datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%S%fZ")


def build_materialization_key(normalized_config: dict[str, Any]) -> str:
    dataset = dict(normalized_config["dataset"])
    profiles = dict(normalized_config["profiles"])
    payload = {
        "canonical_output_dir": normalized_config["canonical_output_dir"],
        "dataset_version": dataset["dataset_version"],
        "series_mode": dataset["series_mode"],
        "timeframes": dataset["timeframes"],
        "base_timeframe": dataset["base_timeframe"],
        "start_ts": dataset["start_ts"],
        "end_ts": dataset["end_ts"],
        "warmup_bars": dataset["warmup_bars"],
        "split_method": dataset["split_method"],
        "contract_ids": dataset["contract_ids"],
        "instrument_ids": dataset["instrument_ids"],
        "continuous_front_policy": dict(dataset["continuous_front_policy"]),
        "indicator_set_version": profiles["indicator_set_version"],
        "indicator_profile_version": profiles["indicator_profile_version"],
        "derived_indicator_set_version": profiles["derived_indicator_set_version"],
        "derived_indicator_profile_version": profiles["derived_indicator_profile_version"],
        "volume_profile": dict(normalized_config.get("volume_profile", {})),
        "validation": dict(normalized_config.get("validation", {})),
    }
    if dataset.get("calendar_roll_schedule"):
        payload["calendar_roll_schedule"] = dataset["calendar_roll_schedule"]
    return _stable_hash(payload)


def _dagster_common_kwargs(
    *,
    normalized_config: dict[str, Any],
    materialized_root: Path,
    results_root: Path,
    reuse_existing_materialization: bool,
    campaign_id: str,
    campaign_run_id: str,
) -> dict[str, Any]:
    dataset = dict(normalized_config["dataset"])
    profiles = dict(normalized_config["profiles"])
    backtest = dict(normalized_config["backtest"])
    ranking = dict(normalized_config["ranking_policy"])
    projection = dict(normalized_config["projection_policy"])
    volume_profile = dict(normalized_config.get("volume_profile", {}))
    validation_plan = _build_validation_plan(normalized_config)
    return {
        "canonical_output_dir": Path(str(normalized_config["canonical_output_dir"])),
        "materialized_output_dir": materialized_root,
        "results_output_dir": results_root,
        "campaign_id": campaign_id,
        "campaign_run_id": campaign_run_id,
        "dataset_version": str(dataset["dataset_version"]),
        "dataset_name": str(dataset["dataset_name"]),
        "universe_id": str(dataset["universe_id"]),
        "timeframes": tuple(str(item) for item in dataset["timeframes"]),
        "base_timeframe": str(dataset["base_timeframe"]),
        "start_ts": str(dataset["start_ts"] or ""),
        "end_ts": str(dataset["end_ts"] or ""),
        "warmup_bars": int(dataset["warmup_bars"]),
        "split_method": "walk_forward" if validation_plan else str(dataset["split_method"]),
        "validation_plan": validation_plan,
        "series_mode": str(dataset["series_mode"]),
        "continuous_front_policy": dict(dataset["continuous_front_policy"]),
        **(
            {"calendar_roll_schedule": dataset["calendar_roll_schedule"]}
            if "calendar_roll_schedule" in dataset
            else {}
        ),
        "dataset_contract_ids": tuple(str(item) for item in dataset["contract_ids"]),
        "dataset_instrument_ids": tuple(str(item) for item in dataset["instrument_ids"]),
        "indicator_set_version": str(profiles["indicator_set_version"]),
        "indicator_profile_version": str(profiles["indicator_profile_version"]),
        "derived_indicator_set_version": str(profiles["derived_indicator_set_version"]),
        "derived_indicator_profile_version": str(profiles["derived_indicator_profile_version"]),
        "volume_profile_raw_1m_table_path": str(volume_profile.get("raw_1m_table_path") or ""),
        "volume_profile_tick_size_by_instrument": dict(
            volume_profile.get("tick_size_by_instrument", {})
        ),
        "continuous_front_indicator_qc_mode": str(
            normalized_config["execution"]["continuous_front_indicator_qc_mode"]
        ),
        "continuous_front_indicator_sidecar_materialization_mode": str(
            normalized_config["execution"][
                "continuous_front_indicator_sidecar_materialization_mode"
            ]
        ),
        "spark_master": str(normalized_config["execution"]["spark_master"]),
        "code_version": "product-plane-run-campaign",
        "strategy_space": dict(normalized_config["strategy_space"]),
        "param_batch_size": int(backtest["param_batch_size"]),
        "series_batch_size": int(backtest["series_batch_size"]),
        "backtest_timeframe": str(backtest["backtest_timeframe"]),
        "backtest_contract_ids": tuple(str(item) for item in dataset["contract_ids"]),
        "backtest_instrument_ids": tuple(str(item) for item in dataset["instrument_ids"]),
        "fees_bps": float(backtest["fees_bps"]),
        "slippage_bps": float(backtest["slippage_bps"]),
        "allow_short": bool(backtest["allow_short"]),
        "window_count": int(backtest["window_count"]),
        "sizing_mode": str(backtest["sizing_mode"]),
        "risk_per_trade_pct": float(backtest["risk_per_trade_pct"]),
        "max_contracts": backtest["max_contracts"],
        "max_margin_fraction": backtest["max_margin_fraction"],
        "commission_per_contract": float(backtest["commission_per_contract"]),
        "slippage_ticks": float(backtest["slippage_ticks"]),
        "ranking_policy_id": str(ranking["policy_id"]),
        "ranking_metric_order": tuple(str(item) for item in ranking["metric_order"]),
        "require_out_of_sample_pass": bool(ranking["require_out_of_sample_pass"]),
        "min_trade_count": int(ranking["min_trade_count"]),
        "min_trade_count_per_fold": int(ranking["min_trade_count_per_fold"]),
        "min_fold_count": int(ranking["min_fold_count"]),
        "max_drawdown_cap": float(ranking["max_drawdown_cap"]),
        "min_positive_fold_ratio": float(ranking["min_positive_fold_ratio"]),
        "stress_slippage_bps": float(ranking["stress_slippage_bps"]),
        "min_parameter_stability": float(ranking["min_parameter_stability"]),
        "min_slippage_score": float(ranking["min_slippage_score"]),
        "selection_policy": str(projection["selection_policy"]),
        "max_candidates_per_partition": int(projection["max_candidates_per_partition"]),
        "min_robust_score": float(projection["min_robust_score"]),
        "decision_lag_bars_max": int(projection["decision_lag_bars_max"]),
        "reuse_existing_materialization": reuse_existing_materialization,
    }


def _build_terminal_summary(
    *,
    repo_root: Path,
    run_id: str,
    campaign_id: str,
    campaign_run_id: str,
    campaign_name: str,
    target_stage: str,
    canonical_output_dir: str,
    registry_root: str,
    materialization_key: str,
    strategy_space_id: str,
    materialized_root: str,
    run_root: str,
    dataset_version: str,
    config_fingerprint: str,
    executed_steps: list[str],
    reused_steps: list[str],
    durations: dict[str, Any],
    rows_by_table: dict[str, Any],
    output_paths: dict[str, Any],
    dagster_selected_assets: list[str],
    dagster_materialized_assets: list[str],
    warnings: list[str],
    status: str,
    error: dict[str, str] | None,
    result_digest: dict[str, Any] | None,
) -> dict[str, Any]:
    summary = {
        "run_id": run_id,
        "campaign_id": campaign_id,
        "campaign_run_id": campaign_run_id,
        "campaign_name": campaign_name,
        "target_stage": target_stage,
        "status": status,
        "canonical_output_dir": canonical_output_dir,
        "registry_root": registry_root,
        "materialization_key": materialization_key,
        "strategy_space_id": strategy_space_id,
        "materialized_root": materialized_root,
        "run_root": run_root,
        "dataset_version": dataset_version,
        "config_fingerprint": config_fingerprint,
        "executed_steps": executed_steps,
        "reused_steps": reused_steps,
        "durations": durations,
        "rows_by_table": rows_by_table,
        "output_paths": output_paths,
        "dagster_selected_assets": dagster_selected_assets,
        "dagster_materialized_assets": dagster_materialized_assets,
        "warnings": warnings,
        "error": error,
        "result_digest": result_digest,
    }
    validate_schema(load_schema(repo_root / RUN_SUMMARY_SCHEMA), summary)
    return summary


def _rate(count: object, total_seconds: float) -> float:
    try:
        value = float(count)
    except (TypeError, ValueError):
        value = 0.0
    return round(value / max(total_seconds, 1e-9), 6)


def _build_duration_metrics(
    *,
    total_seconds: float,
    rows_by_table: dict[str, Any],
    results_root: Path | None = None,
) -> dict[str, float]:
    backtest_seconds = _backtest_stage_seconds(results_root) if results_root is not None else None
    throughput_seconds = backtest_seconds or total_seconds
    metrics = {
        "total_seconds": total_seconds,
        "optimizer_trials_per_second": _rate(
            rows_by_table.get("research_optimizer_trials", 0), throughput_seconds
        ),
        "backtest_runs_per_second": _rate(
            rows_by_table.get("research_backtest_runs", 0), throughput_seconds
        ),
        "strategy_stats_per_second": _rate(
            rows_by_table.get("research_strategy_stats", 0), throughput_seconds
        ),
        "trade_records_per_second": _rate(
            rows_by_table.get("research_trade_records", 0), throughput_seconds
        ),
        "order_records_per_second": _rate(
            rows_by_table.get("research_order_records", 0), throughput_seconds
        ),
        "campaign_optimizer_trials_per_second": _rate(
            rows_by_table.get("research_optimizer_trials", 0), total_seconds
        ),
        "campaign_backtest_runs_per_second": _rate(
            rows_by_table.get("research_backtest_runs", 0), total_seconds
        ),
        "campaign_strategy_stats_per_second": _rate(
            rows_by_table.get("research_strategy_stats", 0), total_seconds
        ),
        "campaign_trade_records_per_second": _rate(
            rows_by_table.get("research_trade_records", 0), total_seconds
        ),
        "campaign_order_records_per_second": _rate(
            rows_by_table.get("research_order_records", 0), total_seconds
        ),
        "ranking_rows_per_campaign_second": _rate(
            rows_by_table.get("research_strategy_rankings", 0), total_seconds
        ),
    }
    if backtest_seconds is not None:
        metrics["backtest_duration_seconds"] = round(backtest_seconds, 6)
    return metrics


def _backtest_stage_seconds(results_root: Path) -> float | None:
    batch_path = results_root / "research_backtest_batches.delta"
    if not has_delta_log(batch_path):
        return None
    rows = _read_projected_delta_records(batch_path, columns=["duration_seconds"])
    durations: list[float] = []
    for row in rows:
        try:
            duration = float(row.get("duration_seconds", 0.0) or 0.0)
        except (TypeError, ValueError):
            duration = 0.0
        if duration > 0:
            durations.append(duration)
    if not durations:
        return None
    return sum(durations)


def _optimizer_status_counts(rows: list[dict[str, object]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in rows:
        status = str(row.get("status", ""))
        counts[status] = counts.get(status, 0) + 1
    return dict(sorted(counts.items()))


def _study_config_dict(value: object) -> dict[str, Any]:
    if isinstance(value, dict):
        return {str(key): item for key, item in value.items()}
    if isinstance(value, str) and value.strip():
        try:
            payload = json.loads(value)
        except json.JSONDecodeError:
            return {}
        if isinstance(payload, dict):
            return {str(key): item for key, item in payload.items()}
    return {}


def _json_value(value: object) -> object:
    if isinstance(value, str) and value.strip():
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _optimizer_digest(results_root: Path) -> dict[str, Any]:
    studies_path = results_root / "research_optimizer_studies.delta"
    trials_path = results_root / "research_optimizer_trials.delta"
    study_rows = read_delta_table_rows(studies_path) if has_delta_log(studies_path) else []
    trial_rows = read_delta_table_rows(trials_path) if has_delta_log(trials_path) else []
    batch_counts: list[int] = []
    fixed_parameters: dict[str, object] = {}
    observed_unique_value_counts: dict[str, int] = {}
    for row in study_rows:
        config = _study_config_dict(row.get("study_config_json", {}))
        if "ask_tell_batch_count" in config:
            batch_counts.append(int(config.get("ask_tell_batch_count", 0) or 0))
        diagnostics = config.get("parameter_space_diagnostics", {})
        if isinstance(diagnostics, dict):
            raw_fixed = diagnostics.get("fixed_parameters", {})
            if isinstance(raw_fixed, dict):
                fixed_parameters.update({str(key): value for key, value in raw_fixed.items()})
            raw_counts = diagnostics.get("observed_unique_value_counts", {})
            if isinstance(raw_counts, dict):
                for key, value in raw_counts.items():
                    observed_unique_value_counts[str(key)] = max(
                        observed_unique_value_counts.get(str(key), 0),
                        int(value or 0),
                    )
    return {
        "study_count": len(study_rows),
        "trial_count": len(trial_rows),
        "trial_status_counts": _optimizer_status_counts(trial_rows),
        "ask_tell_batch_count_min": min(batch_counts) if batch_counts else 0,
        "ask_tell_batch_count_max": max(batch_counts) if batch_counts else 0,
        "fixed_parameters": dict(sorted(fixed_parameters.items())),
        "observed_unique_value_counts": dict(sorted(observed_unique_value_counts.items())),
    }


def _build_result_digest(
    *,
    target_stage: str,
    results_root: Path,
    duration_metrics: dict[str, float] | None = None,
    rows_by_table: dict[str, Any] | None = None,
    materialized_root: Path | None = None,
    output_paths: dict[str, Any] | None = None,
    executed_steps: Sequence[str] = (),
    reused_steps: Sequence[str] = (),
    force_rematerialize: bool = False,
) -> dict[str, Any] | None:
    data_prep_proof = (
        _build_data_prep_proof_digest(
            materialized_root=materialized_root,
            output_paths=output_paths or {},
            rows_by_table=rows_by_table or {},
            executed_steps=executed_steps,
            reused_steps=reused_steps,
            force_rematerialize=force_rematerialize,
        )
        if materialized_root is not None
        else None
    )
    if target_stage == "data_prep":
        return {"data_prep_proof": data_prep_proof} if data_prep_proof is not None else None

    ranking_path = results_root / "research_strategy_rankings.delta"
    ranking_rows = _read_projected_delta_records(
        ranking_path,
        columns=[
            "strategy_instance_id",
            "family_key",
            "contract_id",
            "timeframe",
            "rank",
            "score_total",
            "objective_score",
            "parameter_stability_score",
            "slippage_sensitivity_score",
            "policy_failure_reasons_json",
            "qualifies_for_projection",
        ],
    )
    evaluation_path = results_root / "research_strategy_evaluation_profiles.delta"
    evaluation_rows = _read_projected_delta_records(
        evaluation_path,
        columns=[
            "evaluation_profile_id",
            "strategy_instance_id",
            "family_key",
            "contract_id",
            "timeframe",
            "verdict",
            "promotion_state",
            "paper_signal_ready",
            "paper_trade_ready",
            "live_candidate_ready",
            "blocker_reasons_json",
            "missing_data_json",
            "evidence_snapshot_json",
        ],
    )
    ranking_sorted = sorted(
        ranking_rows,
        key=lambda row: (
            float(row.get("score_total", 0.0) or 0.0),
            float(row.get("objective_score", 0.0) or 0.0),
            -int(row.get("rank", 0)),
        ),
        reverse=True,
    )
    ranking_top_rows = [_digest_ranking_row(row) for row in ranking_sorted[:5]]
    projection_eligible_top_rows = [
        _digest_ranking_row(row)
        for row in ranking_sorted
        if bool(row.get("qualifies_for_projection", False))
    ][:5]
    evaluation_by_verdict: dict[str, int] = {}
    for row in evaluation_rows:
        verdict = str(row.get("verdict", ""))
        evaluation_by_verdict[verdict] = evaluation_by_verdict.get(verdict, 0) + 1
    digest: dict[str, Any] = {
        "runtime_metrics": duration_metrics or {},
        "rows_by_table": dict(rows_by_table or {}),
        "optimizer": _optimizer_digest(results_root),
        "projection_qualified_count": sum(
            1 for row in ranking_rows if bool(row.get("qualifies_for_projection", False))
        ),
        "strategy_evaluation_count": len(evaluation_rows),
        "strategy_evaluations_by_verdict": dict(sorted(evaluation_by_verdict.items())),
        "paper_signal_ready_count": sum(
            1 for row in evaluation_rows if bool(row.get("paper_signal_ready", False))
        ),
        "paper_trade_ready_count": sum(
            1 for row in evaluation_rows if bool(row.get("paper_trade_ready", False))
        ),
        "live_candidate_ready_count": sum(
            1 for row in evaluation_rows if bool(row.get("live_candidate_ready", False))
        ),
        "strategy_evaluation_top_rows": [
            _digest_strategy_evaluation(row) for row in evaluation_rows[:5]
        ],
        "ranking_top_rows": ranking_top_rows,
        "best_overall_rows": ranking_top_rows,
        "projection_eligible_top_rows": projection_eligible_top_rows,
    }
    if data_prep_proof is not None:
        digest["data_prep_proof"] = data_prep_proof
    if target_stage == "projection":
        candidate_path = results_root / "research_signal_candidates.delta"
        candidate_rows = _read_projected_delta_records(
            candidate_path,
            columns=["strategy_instance_id", "timeframe"],
        )
        by_strategy: dict[str, int] = {}
        by_timeframe: dict[str, int] = {}
        for row in candidate_rows:
            strategy = str(row.get("strategy_instance_id", ""))
            timeframe = str(row.get("timeframe", ""))
            by_strategy[strategy] = by_strategy.get(strategy, 0) + 1
            by_timeframe[timeframe] = by_timeframe.get(timeframe, 0) + 1
        digest["candidate_count"] = len(candidate_rows)
        digest["candidate_rows_by_strategy"] = dict(sorted(by_strategy.items()))
        digest["candidate_rows_by_timeframe"] = dict(sorted(by_timeframe.items()))
    return digest


def _digest_ranking_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "strategy_instance_id": str(row.get("strategy_instance_id", "")),
        "family_key": str(row.get("family_key", "")),
        "contract_id": str(row.get("contract_id", "")),
        "timeframe": str(row.get("timeframe", "")),
        "rank": int(row.get("rank", 0)),
        "score_total": round(float(row.get("score_total", 0.0) or 0.0), 6),
        "objective_score": round(float(row.get("objective_score", 0.0) or 0.0), 6),
        "parameter_stability_score": round(
            float(row.get("parameter_stability_score", 0.0) or 0.0), 6
        ),
        "slippage_sensitivity_score": round(
            float(row.get("slippage_sensitivity_score", 0.0) or 0.0), 6
        ),
        "qualifies_for_projection": bool(row.get("qualifies_for_projection", False)),
        "policy_failure_reasons": _json_value(row.get("policy_failure_reasons_json", ())),
    }


def _digest_strategy_evaluation(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "evaluation_profile_id": str(row.get("evaluation_profile_id", "")),
        "strategy_instance_id": str(row.get("strategy_instance_id", "")),
        "family_key": str(row.get("family_key", "")),
        "contract_id": str(row.get("contract_id", "")),
        "timeframe": str(row.get("timeframe", "")),
        "verdict": str(row.get("verdict", "")),
        "promotion_state": str(row.get("promotion_state", "")),
        "paper_signal_ready": bool(row.get("paper_signal_ready", False)),
        "paper_trade_ready": bool(row.get("paper_trade_ready", False)),
        "live_candidate_ready": bool(row.get("live_candidate_ready", False)),
        "blocker_reasons": _json_value(row.get("blocker_reasons_json", ())),
        "missing_data": _json_value(row.get("missing_data_json", ())),
        "evidence_snapshot": _json_value(row.get("evidence_snapshot_json", {})),
    }


def _build_data_prep_proof_digest(
    *,
    materialized_root: Path,
    output_paths: dict[str, Any],
    rows_by_table: dict[str, Any],
    executed_steps: Sequence[str],
    reused_steps: Sequence[str],
    force_rematerialize: bool,
) -> dict[str, Any]:
    data_prep_executed = "research_data_prep" in set(executed_steps)
    data_prep_reused = "research_data_prep" in set(reused_steps)
    if data_prep_executed and force_rematerialize:
        mode = "forced_refresh"
    elif data_prep_executed:
        mode = "fresh_materialization"
    elif data_prep_reused:
        mode = "reused_materialization"
    else:
        mode = "not_requested"

    tables: dict[str, dict[str, Any]] = {}
    for table_name in DATA_PREP_TABLES:
        raw_path = output_paths.get(table_name)
        table_path = Path(str(raw_path)) if raw_path else materialized_root / f"{table_name}.delta"
        tables[table_name] = {
            "path": table_path.as_posix(),
            "row_count": int(rows_by_table.get(table_name, 0) or 0),
            "has_delta_log": has_delta_log(table_path),
        }
    return {
        "mode": mode,
        "force_rematerialize": bool(force_rematerialize),
        "materialized_root": materialized_root.as_posix(),
        "tables": tables,
    }


def _read_projected_delta_records(path: Path, *, columns: list[str]) -> list[dict[str, Any]]:
    if not has_delta_log(path):
        return []
    frame = read_delta_table_frame(path, columns=columns)
    return [{str(key): value for key, value in row.items()} for row in frame.to_dict("records")]


def _write_publish_commit(
    *,
    final_results_root: Path,
    campaign_run_id: str,
    published_output_paths: dict[str, str],
    registry_output_paths: dict[str, str],
) -> None:
    write_json(
        final_results_root / "publish-commit.json",
        {
            "campaign_run_id": campaign_run_id,
            "published_at": utc_now_iso(),
            "tables": sorted(published_output_paths),
            "registry_tables": sorted(registry_output_paths),
        },
    )


def _campaign_registry_output_paths(*, registry_root: Path) -> dict[str, str]:
    all_paths = registry_output_paths(registry_root=registry_root)
    return {
        table_name: all_paths[table_name]
        for table_name in (
            "research_campaigns",
            "research_campaign_runs",
            "research_strategy_notes",
        )
    }


def _publish_global_indices(*, registry_root: Path, results_root: Path) -> dict[str, str]:
    stats_path = results_root / "research_strategy_stats.delta"
    ranking_path = results_root / "research_strategy_rankings.delta"
    published_paths: dict[str, str] = {}
    if has_delta_log(stats_path):
        append_run_stats_index(
            registry_root=registry_root,
            rows=[
                {
                    "campaign_run_id": row["campaign_run_id"],
                    "backtest_run_id": row["backtest_run_id"],
                    "strategy_instance_id": row["strategy_instance_id"],
                    "strategy_template_id": row["strategy_template_id"],
                    "family_id": row["family_id"],
                    "family_key": row["family_key"],
                    "dataset_version": row["dataset_version"],
                    "instrument_id": row["instrument_id"],
                    "contract_id": row["contract_id"],
                    "timeframe": row["timeframe"],
                    "window_id": row["window_id"],
                    "total_return": row["total_return"],
                    "sharpe": row["sharpe"],
                    "sortino": row["sortino"],
                    "calmar": row["calmar"],
                    "max_drawdown": row["max_drawdown"],
                    "profit_factor": row["profit_factor"],
                    "win_rate": row["win_rate"],
                    "trade_count": row["trade_count"],
                    "turnover": row["turnover"],
                    "commission_total": row["commission_total"],
                    "slippage_total": row["slippage_total"],
                    "status": row["status"],
                    "created_at": row["created_at"],
                }
                for row in _read_projected_delta_records(
                    stats_path,
                    columns=[
                        "campaign_run_id",
                        "backtest_run_id",
                        "strategy_instance_id",
                        "strategy_template_id",
                        "family_id",
                        "family_key",
                        "dataset_version",
                        "instrument_id",
                        "contract_id",
                        "timeframe",
                        "window_id",
                        "total_return",
                        "sharpe",
                        "sortino",
                        "calmar",
                        "max_drawdown",
                        "profit_factor",
                        "win_rate",
                        "trade_count",
                        "turnover",
                        "commission_total",
                        "slippage_total",
                        "status",
                        "created_at",
                    ],
                )
            ],
        )
        published_paths["research_run_stats_index"] = (
            registry_root / "research_run_stats_index.delta"
        ).as_posix()
    if has_delta_log(ranking_path):
        append_rankings_index(
            registry_root=registry_root,
            rows=[
                {
                    "campaign_run_id": row["campaign_run_id"],
                    "ranking_id": row["ranking_id"],
                    "strategy_instance_id": row["strategy_instance_id"],
                    "backtest_run_id": row["backtest_run_id"],
                    "family_id": row["family_id"],
                    "family_key": row["family_key"],
                    "dataset_version": row["dataset_version"],
                    "timeframe": row["timeframe"],
                    "rank": row["rank"],
                    "objective_score": row["objective_score"],
                    "score_total": row["score_total"],
                    "qualifies_for_projection": row["qualifies_for_projection"],
                    "ranking_policy_version": row["ranking_policy_id"],
                    "rank_reason_json": row["rank_reason_json"],
                    "created_at": row["created_at"],
                }
                for row in _read_projected_delta_records(
                    ranking_path,
                    columns=[
                        "campaign_run_id",
                        "ranking_id",
                        "strategy_instance_id",
                        "backtest_run_id",
                        "family_id",
                        "family_key",
                        "dataset_version",
                        "timeframe",
                        "rank",
                        "objective_score",
                        "score_total",
                        "qualifies_for_projection",
                        "ranking_policy_id",
                        "rank_reason_json",
                        "created_at",
                    ],
                )
            ],
        )
        published_paths["research_rankings_index"] = (
            registry_root / "research_rankings_index.delta"
        ).as_posix()
    return published_paths


def _build_artifacts_index(
    output_paths: dict[str, Any], rows_by_table: dict[str, Any]
) -> dict[str, Any]:
    artifacts: list[dict[str, Any]] = []
    for name, raw_path in sorted(output_paths.items()):
        path = Path(str(raw_path))
        artifacts.append(
            {
                "name": name,
                "path": path.as_posix(),
                "row_count": int(rows_by_table.get(name, 0)),
                "size_bytes": _dir_size(path),
            }
        )
    return {"artifacts": artifacts}


def _prepare_run_root(
    *, repo_root: Path, runs_root_raw: str, campaign_name: str, run_id: str
) -> Path:
    runs_root = resolve_path(repo_root=repo_root, raw=runs_root_raw)
    run_root = runs_root / campaign_name / run_id
    run_root.mkdir(parents=True, exist_ok=False)
    (run_root / "logs").mkdir(parents=True, exist_ok=True)
    return run_root


def _write_terminal_artifacts(*, run_root: Path, summary: dict[str, Any]) -> None:
    write_json(run_root / "run-summary.json", summary)


def _write_status(path: Path, *, run_id: str, campaign_name: str, status: str) -> None:
    if status not in STATUS_VALUES:
        raise CampaignBlockedError(f"unsupported campaign status `{status}`")
    write_json(
        path,
        {
            "run_id": run_id,
            "campaign_name": campaign_name,
            "status": status,
            "updated_at": utc_now_iso(),
        },
    )


def _write_logs(*, run_root: Path, stdout_lines: list[str], stderr_lines: list[str]) -> None:
    (run_root / "logs" / "stdout.log").write_text(
        ("\n".join(stdout_lines).strip() + "\n") if stdout_lines else "",
        encoding="utf-8",
    )
    (run_root / "logs" / "stderr.log").write_text(
        ("\n".join(stderr_lines).strip() + "\n") if stderr_lines else "",
        encoding="utf-8",
    )


def _materialization_lock_path(materialized_root: Path) -> Path:
    return materialized_root / MATERIALIZATION_LOCK_FILENAME


def _read_materialization_lock(materialized_root: Path) -> dict[str, object] | None:
    lock_path = _materialization_lock_path(materialized_root)
    if not lock_path.exists():
        return None
    try:
        payload = json.loads(lock_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def _data_prep_timeframe_qc(
    *,
    materialized_root: Path,
    expected_timeframes: Sequence[str],
    output_paths: dict[str, Any] | None = None,
) -> dict[str, Any]:
    allowed_timeframes = tuple(dict.fromkeys(str(item) for item in expected_timeframes))
    allowed = set(allowed_timeframes)
    provided_paths = {str(key): value for key, value in dict(output_paths or {}).items()}
    table_names = tuple(
        table_name
        for table_name in DATA_PREP_TABLES
        if not provided_paths or table_name in provided_paths
    )
    tables: dict[str, dict[str, Any]] = {}
    failed = False

    for table_name in table_names:
        raw_path = provided_paths.get(table_name)
        table_path = Path(str(raw_path)) if raw_path else materialized_root / f"{table_name}.delta"
        entry: dict[str, Any] = {
            "path": table_path.as_posix(),
            "status": "not_applicable",
            "unexpected_timeframes": {},
        }
        if not has_delta_log(table_path):
            entry["status"] = "missing"
            failed = True
            tables[table_name] = entry
            continue
        try:
            table_columns = set(delta_table_columns(table_path))
            if "timeframe" not in table_columns:
                tables[table_name] = entry
                continue
            counts = delta_table_column_value_counts(table_path, column="timeframe")
        except Exception as exc:
            entry["status"] = "unreadable"
            entry["error"] = f"{type(exc).__name__}: {exc}"
            failed = True
            tables[table_name] = entry
            continue

        unexpected = {
            timeframe: int(count) for timeframe, count in counts.items() if timeframe not in allowed
        }
        entry["status"] = "failed" if unexpected else "passed"
        entry["row_count"] = int(sum(counts.values()))
        entry["expected_timeframes"] = list(allowed_timeframes)
        entry["unexpected_timeframes"] = unexpected
        if unexpected:
            failed = True
        tables[table_name] = entry

    return {
        "status": "failed" if failed else "passed",
        "expected_timeframes": list(allowed_timeframes),
        "tables": tables,
    }


def _data_prep_timeframe_qc_message(qc: dict[str, Any]) -> str:
    messages: list[str] = []
    for table_name, raw_entry in dict(qc.get("tables", {})).items():
        entry = dict(raw_entry) if isinstance(raw_entry, dict) else {}
        status = str(entry.get("status", ""))
        unexpected = dict(entry.get("unexpected_timeframes", {}))
        if unexpected:
            values = ", ".join(f"{timeframe}={count}" for timeframe, count in unexpected.items())
            messages.append(f"{table_name}: unexpected timeframes {values}")
        elif status in {"missing", "unreadable"}:
            detail = str(entry.get("error", "")).strip()
            suffix = f" ({detail})" if detail else ""
            messages.append(f"{table_name}: {status}{suffix}")
    return "; ".join(messages)


def _assert_data_prep_timeframe_qc(qc: dict[str, Any]) -> None:
    if str(qc.get("status", "")) == "passed":
        return
    detail = _data_prep_timeframe_qc_message(qc)
    raise CampaignBlockedError(
        "research data prep timeframe scope violation" + (f": {detail}" if detail else "")
    )


def _has_reusable_materialization(
    materialized_root: Path,
    *,
    materialization_key: str | None = None,
    expected_timeframes: Sequence[str] | None = None,
) -> bool:
    if not all(
        has_delta_log(materialized_root / f"{table_name}.delta") for table_name in DATA_PREP_TABLES
    ):
        return False
    if materialization_key is None:
        return True
    lock = _read_materialization_lock(materialized_root)
    if lock is None or str(lock.get("materialization_key", "")) != materialization_key:
        return False
    if expected_timeframes is None:
        return True
    qc = _data_prep_timeframe_qc(
        materialized_root=materialized_root,
        expected_timeframes=expected_timeframes,
    )
    return str(qc.get("status", "")) == "passed"


def _write_materialization_lock(
    *,
    materialized_root: Path,
    materialization_key: str,
    normalized_config: dict[str, Any],
    campaign_id: str,
    campaign_run_id: str,
    report: dict[str, Any],
) -> None:
    dataset = dict(normalized_config["dataset"])
    profiles = dict(normalized_config["profiles"])
    volume_profile = dict(normalized_config.get("volume_profile", {}))
    validation = dict(normalized_config.get("validation", {}))
    validation_plan = _build_validation_plan(normalized_config)
    data_prep_output_paths = {
        table_name: path
        for table_name, path in dict(report.get("output_paths", {})).items()
        if table_name in DATA_PREP_TABLES
    }
    write_json(
        _materialization_lock_path(materialized_root),
        {
            "materialization_key": materialization_key,
            "config_fingerprint": build_config_fingerprint(normalized_config),
            "campaign_id": campaign_id,
            "campaign_run_id": campaign_run_id,
            "canonical_output_dir": str(normalized_config["canonical_output_dir"]),
            "materialized_root": materialized_root.as_posix(),
            "dataset_version": str(dataset["dataset_version"]),
            "dataset_name": str(dataset["dataset_name"]),
            "series_mode": str(dataset["series_mode"]),
            "continuous_front_policy": dict(dataset["continuous_front_policy"]),
            **(
                {"calendar_roll_schedule": dataset["calendar_roll_schedule"]}
                if "calendar_roll_schedule" in dataset
                else {}
            ),
            "timeframes": list(dataset["timeframes"]),
            "indicator_set_version": str(profiles["indicator_set_version"]),
            "indicator_profile_version": str(profiles["indicator_profile_version"]),
            "derived_indicator_set_version": str(profiles["derived_indicator_set_version"]),
            "derived_indicator_profile_version": str(profiles["derived_indicator_profile_version"]),
            "volume_profile": volume_profile,
            "validation": validation,
            "validation_plan": validation_plan,
            "rows_by_table": dict(report.get("rows_by_table", {})),
            "timeframe_qc": dict(report.get("timeframe_qc", {})),
            "output_paths": data_prep_output_paths,
            "created_at": utc_now_iso(),
        },
    )


def _dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())
