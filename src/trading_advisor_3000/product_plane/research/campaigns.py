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
)
from trading_advisor_3000.product_plane.research.jobs._common import (
    validate_research_contracts as validate_research_contracts,
)
from trading_advisor_3000.product_plane.research.jobs._common import (
    write_json,
)
from trading_advisor_3000.product_plane.research.jobs.preparation_registry import (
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
TARGET_STEPS = {"data_prep": ("research_data_prep",)}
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


def _build_duration_metrics(
    *,
    total_seconds: float,
    rows_by_table: dict[str, Any],
    results_root: Path | None = None,
) -> dict[str, float]:
    return {"total_seconds": total_seconds}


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
    if target_stage != "data_prep":
        raise CampaignBlockedError("only data preparation can use the materialization report")
    if materialized_root is None:
        return None
    proof = _build_data_prep_proof_digest(
        materialized_root=materialized_root,
        output_paths=output_paths or {},
        rows_by_table=rows_by_table or {},
        executed_steps=executed_steps,
        reused_steps=reused_steps,
        force_rematerialize=force_rematerialize,
    )
    return {"data_prep_proof": proof}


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
