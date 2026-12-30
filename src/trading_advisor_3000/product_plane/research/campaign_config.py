"""Pure schema validation and normalization shared by Research campaign jobs."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any

import yaml

from trading_advisor_3000.product_plane.contracts.schema_validation import (
    load_schema,
    validate_schema,
)

from .datasets.continuous import ContinuousFrontPolicy
from .validation import NESTED_WALK_FORWARD_SCHEME, build_nested_walk_forward_plan

CAMPAIGN_SCHEMA = Path(
    "src/trading_advisor_3000/product_plane/contracts/schemas/research_campaign.v1.json"
)
TIMEFRAME_ORDER = {
    "1m": 1,
    "5m": 5,
    "10m": 10,
    "15m": 15,
    "30m": 30,
    "1h": 60,
    "4h": 240,
    "1d": 1440,
    "1w": 10080,
}


class CampaignBlockedError(RuntimeError):
    """Raised for fail-closed campaign validation or route decisions."""


def resolve_path(*, repo_root: Path, raw: str) -> Path:
    path = Path(raw)
    if path.is_absolute():
        return path.resolve()
    return (repo_root / path).resolve()


def load_campaign_file(*, config_path: Path) -> dict[str, Any]:
    payload = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise CampaignBlockedError(
            f"campaign config must decode into an object: {config_path.as_posix()}"
        )
    return {str(key): value for key, value in payload.items()}


def normalize_campaign_config(*, repo_root: Path, raw: dict[str, Any]) -> dict[str, Any]:
    schema = load_schema(repo_root / CAMPAIGN_SCHEMA)
    validate_schema(schema, raw)
    # This project validator handles ordinary object schemas, not JSON Schema conditionals.
    if raw["target_stage"] != "backtest":
        validate_schema(schema["else"], raw)

    volume_profile = _normalize_volume_profile(raw.get("volume_profile"), repo_root=repo_root)
    normalized = {
        "campaign_name": _normalized_non_empty(raw["campaign_name"]),
        "target_stage": _normalized_enum(
            raw["target_stage"], {"data_prep", "backtest", "projection"}, field="target_stage"
        ),
        **{
            field: resolve_path(repo_root=repo_root, raw=str(raw[field])).as_posix()
            for field in ("canonical_output_dir", "materialized_root", "runs_root")
            if field in raw
        },
        "dataset": _normalize_dataset(payload=_expect_dict(raw, "dataset")),
        "profiles": _normalize_profiles(_expect_dict(raw, "profiles")),
        "strategy_space": _normalize_strategy_space(_expect_dict(raw, "strategy_space")),
        "backtest": _normalize_backtest(_expect_dict(raw, "backtest")),
        "ranking_policy": _normalize_ranking_policy(_expect_dict(raw, "ranking_policy")),
        "projection_policy": _normalize_projection_policy(_expect_dict(raw, "projection_policy")),
        "execution": _normalize_execution(_expect_dict(raw, "execution")),
    }
    if volume_profile:
        normalized["volume_profile"] = volume_profile
    validation = _normalize_validation(
        raw.get("validation"),
        dataset=dict(normalized["dataset"]),
        backtest=dict(normalized["backtest"]),
    )
    if validation:
        normalized["validation"] = validation
    if normalized["dataset"]["base_timeframe"] not in normalized["dataset"]["timeframes"]:
        raise CampaignBlockedError("dataset.base_timeframe must be included in dataset.timeframes")
    if normalized["backtest"]["backtest_timeframe"] not in normalized["dataset"]["timeframes"]:
        raise CampaignBlockedError(
            "backtest.backtest_timeframe must be included in dataset.timeframes"
        )
    validate_schema(schema, normalized)
    return normalized


def build_config_fingerprint(normalized_config: dict[str, Any]) -> str:
    return _stable_hash(normalized_config)


def _build_validation_plan(normalized_config: dict[str, Any]) -> dict[str, object]:
    validation = dict(normalized_config.get("validation", {}))
    if not validation:
        return {}
    return _build_validation_plan_from_parts(
        validation=validation,
        dataset=dict(normalized_config["dataset"]),
        backtest=dict(normalized_config["backtest"]),
    )


def _build_validation_plan_from_parts(
    *,
    validation: dict[str, Any],
    dataset: dict[str, Any],
    backtest: dict[str, Any],
) -> dict[str, object]:
    if str(validation.get("scheme", "")) != NESTED_WALK_FORWARD_SCHEME:
        raise ValueError(f"unsupported validation.scheme `{validation.get('scheme', '')}`")
    leakage = dict(validation.get("leakage_controls", {}))
    outer = dict(validation.get("outer_folds", {}))
    inner = dict(validation.get("inner_folds", {}))
    plan = build_nested_walk_forward_plan(
        start_ts=str(dataset.get("start_ts") or ""),
        end_ts=str(dataset.get("end_ts") or ""),
        backtest_timeframe=str(backtest.get("backtest_timeframe") or ""),
        warmup_bars=int(leakage.get("warmup_bars", dataset.get("warmup_bars", 0))),
        purge_bars=int(leakage["purge_bars"]) if leakage.get("purge_bars") is not None else None,
        embargo_bars=int(leakage["embargo_bars"])
        if leakage.get("embargo_bars") is not None
        else None,
        outer_train_months=int(outer.get("train_months", 18)),
        outer_confirmation_months=int(outer.get("confirmation_months", 3)),
        outer_step_months=int(outer.get("step_months", 3)),
        inner_train_months=int(inner.get("train_months", 9)),
        inner_validation_months=int(inner.get("validation_months", 3)),
        inner_step_months=int(inner.get("step_months", 3)),
    )
    _assert_validation_plan_safe(plan)
    return plan


def _assert_validation_plan_safe(plan: dict[str, object]) -> None:
    windows = plan.get("windows", [])
    if not isinstance(windows, list):
        raise ValueError("validation plan windows must be a list")
    inner_by_outer: dict[str, list[dict[str, object]]] = {}
    for row in windows:
        if not isinstance(row, dict):
            raise ValueError("validation plan windows must be objects")
        fold_role = str(row.get("fold_role", ""))
        if fold_role == "confirmation" and bool(row.get("optimizer_visible", True)):
            raise ValueError("confirmation folds must not be optimizer-visible")
        score_start = str(row.get("score_start_ts", ""))
        score_end = str(row.get("score_end_ts", ""))
        purge_start = str(row.get("purge_start_ts", ""))
        purge_end = str(row.get("purge_end_ts", ""))
        embargo_start = str(row.get("embargo_start_ts", ""))
        embargo_end = str(row.get("embargo_end_ts", ""))
        if not (score_start and score_end and score_start < score_end):
            raise ValueError("validation score window must be non-empty")
        if purge_start and purge_end and purge_end > score_start:
            raise ValueError("purge window must end before scoring starts")
        if embargo_start and embargo_end and embargo_start < score_end:
            raise ValueError("embargo window must start after scoring ends")
        if fold_role == "optimization_validation":
            inner_by_outer.setdefault(str(row.get("outer_fold_id", "")), []).append(row)
    for outer_fold_id, outer_rows in inner_by_outer.items():
        previous_score_end = ""
        previous_embargo_end = ""
        for row in sorted(outer_rows, key=lambda item: str(item.get("score_start_ts", ""))):
            score_start = str(row.get("score_start_ts", ""))
            if previous_score_end and score_start < previous_score_end:
                raise ValueError(f"validation score windows overlap in {outer_fold_id}")
            if previous_embargo_end and score_start < previous_embargo_end:
                raise ValueError(
                    f"validation embargo overlaps the next scoring window in {outer_fold_id}"
                )
            previous_score_end = str(row.get("score_end_ts", ""))
            previous_embargo_end = str(row.get("embargo_end_ts", ""))


def _normalize_dataset(*, payload: dict[str, Any]) -> dict[str, Any]:
    timeframes = _sorted_unique_strings(payload["timeframes"], sort_key=_timeframe_sort_key)
    continuous_front_policy = ContinuousFrontPolicy.from_config(
        dict(payload.get("continuous_front_policy") or payload.get("continuous_front") or {})
    ).to_config_dict()
    result = {
        "dataset_version": _normalized_non_empty(payload["dataset_version"]),
        "dataset_name": _normalized_non_empty(payload["dataset_name"]),
        "universe_id": _normalized_non_empty(payload["universe_id"]),
        "series_mode": _normalized_enum(
            payload["series_mode"], {"contract", "continuous_front"}, field="dataset.series_mode"
        ),
        "continuous_front_policy": continuous_front_policy,
        "timeframes": timeframes,
        "base_timeframe": _normalized_non_empty(payload["base_timeframe"]),
        "start_ts": _normalized_optional_string(payload.get("start_ts")),
        "end_ts": _normalized_optional_string(payload.get("end_ts")),
        "warmup_bars": _normalized_non_negative_int(
            payload["warmup_bars"], field="dataset.warmup_bars"
        ),
        "split_method": _normalized_enum(
            payload["split_method"],
            {"full", "holdout", "walk_forward"},
            field="dataset.split_method",
        ),
        "contract_ids": _sorted_unique_strings(payload["contract_ids"]),
        "instrument_ids": _sorted_unique_strings(payload["instrument_ids"]),
    }
    if "calendar_roll_schedule" in payload:
        result["calendar_roll_schedule"] = dict(payload["calendar_roll_schedule"])
    return result


def _normalize_profiles(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "indicator_set_version": _normalized_non_empty(payload["indicator_set_version"]),
        "indicator_profile_version": _normalized_non_empty(payload["indicator_profile_version"]),
        "derived_indicator_set_version": _normalized_non_empty(
            payload["derived_indicator_set_version"]
        ),
        "derived_indicator_profile_version": _normalized_non_empty(
            payload["derived_indicator_profile_version"]
        ),
    }


def _normalize_volume_profile(payload: object, *, repo_root: Path) -> dict[str, Any]:
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise CampaignBlockedError("volume_profile must be an object")
    raw_1m_table_path = (
        _resolved_optional_path(repo_root=repo_root, raw=payload.get("raw_1m_table_path")) or None
    )
    raw_tick_sizes = payload.get("tick_size_by_instrument", {})
    if raw_tick_sizes is None:
        raw_tick_sizes = {}
    if not isinstance(raw_tick_sizes, dict):
        raise CampaignBlockedError("volume_profile.tick_size_by_instrument must be an object")
    tick_size_by_instrument: dict[str, float] = {}
    for raw_instrument_id, raw_tick_size in sorted(
        raw_tick_sizes.items(), key=lambda item: str(item[0])
    ):
        instrument_id = _normalized_non_empty(raw_instrument_id)
        try:
            tick_size = float(raw_tick_size)
        except (TypeError, ValueError) as exc:
            raise CampaignBlockedError(
                "volume_profile.tick_size_by_instrument values must be numeric"
            ) from exc
        if not math.isfinite(tick_size) or tick_size <= 0:
            raise CampaignBlockedError(
                "volume_profile.tick_size_by_instrument values must be finite and > 0"
            )
        tick_size_by_instrument[instrument_id] = tick_size
    return {
        "raw_1m_table_path": raw_1m_table_path,
        "tick_size_by_instrument": tick_size_by_instrument,
    }


def _normalize_validation(
    payload: object,
    *,
    dataset: dict[str, Any],
    backtest: dict[str, Any],
) -> dict[str, Any]:
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise CampaignBlockedError("validation must be an object")

    scheme = _normalized_enum(
        payload.get("scheme", NESTED_WALK_FORWARD_SCHEME),
        {NESTED_WALK_FORWARD_SCHEME},
        field="validation.scheme",
    )
    outer_folds = _optional_dict(payload.get("outer_folds"), field="validation.outer_folds")
    inner_folds = _optional_dict(payload.get("inner_folds"), field="validation.inner_folds")
    leakage_controls = _optional_dict(
        payload.get("leakage_controls"), field="validation.leakage_controls"
    )
    verdicts = _optional_dict(payload.get("verdicts"), field="validation.verdicts")

    normalized = {
        "scheme": scheme,
        "outer_folds": {
            "train_months": _normalized_positive_int(
                outer_folds.get("train_months", 18),
                field="validation.outer_folds.train_months",
            ),
            "confirmation_months": _normalized_positive_int(
                outer_folds.get("confirmation_months", 3),
                field="validation.outer_folds.confirmation_months",
            ),
            "step_months": _normalized_positive_int(
                outer_folds.get("step_months", 3),
                field="validation.outer_folds.step_months",
            ),
        },
        "inner_folds": {
            "train_months": _normalized_positive_int(
                inner_folds.get("train_months", 9),
                field="validation.inner_folds.train_months",
            ),
            "validation_months": _normalized_positive_int(
                inner_folds.get("validation_months", 3),
                field="validation.inner_folds.validation_months",
            ),
            "step_months": _normalized_positive_int(
                inner_folds.get("step_months", 3),
                field="validation.inner_folds.step_months",
            ),
        },
        "leakage_controls": {
            "warmup_bars": _normalized_non_negative_int(
                leakage_controls.get("warmup_bars", dataset["warmup_bars"]),
                field="validation.leakage_controls.warmup_bars",
            ),
            "purge_bars": _normalized_non_negative_int(
                leakage_controls.get("purge_bars"),
                field="validation.leakage_controls.purge_bars",
            ),
            "embargo_bars": _normalized_non_negative_int(
                leakage_controls.get("embargo_bars"),
                field="validation.leakage_controls.embargo_bars",
            ),
        },
        "verdicts": {
            "walk_forward_reoptimization": bool(verdicts.get("walk_forward_reoptimization", True)),
            "latest_frozen_param_confirmation": bool(
                verdicts.get("latest_frozen_param_confirmation", True)
            ),
        },
    }
    try:
        _build_validation_plan_from_parts(
            validation=normalized,
            dataset=dataset,
            backtest=backtest,
        )
    except ValueError as exc:
        raise CampaignBlockedError(str(exc)) from exc
    return normalized


def _optional_dict(value: object, *, field: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise CampaignBlockedError(f"{field} must be an object")
    return {str(key): item for key, item in value.items()}


def _normalize_strategy_space(payload: dict[str, Any]) -> dict[str, Any]:
    retired_fields = sorted(
        field
        for field in (
            "include_instance_ids",
            "exclude_manifest_hashes",
            "materialize_instances",
            "max_instance_count",
        )
        if field in payload
    )
    if retired_fields:
        raise CampaignBlockedError(
            "strategy_space uses retired per-instance fields; "
            "use family/template search fields instead: " + ", ".join(retired_fields)
        )
    search_space_overrides = payload.get("search_space_overrides", {})
    if not isinstance(search_space_overrides, dict):
        raise CampaignBlockedError("strategy_space.search_space_overrides must be an object")
    normalized_overrides: dict[str, dict[str, list[object]]] = {}
    for selector, raw_override in search_space_overrides.items():
        if not isinstance(raw_override, dict):
            raise CampaignBlockedError(
                "strategy_space.search_space_overrides entries must be objects"
            )
        normalized_overrides[str(selector)] = {
            str(param): list(values if isinstance(values, list) else [values])
            for param, values in raw_override.items()
        }
    family_keys = _sorted_unique_strings(payload["family_keys"])
    template_ids = _sorted_unique_strings(payload["template_ids"])
    if not family_keys and not template_ids:
        raise CampaignBlockedError("strategy_space must include family_keys or template_ids")
    normalized = {
        "family_keys": family_keys,
        "template_ids": template_ids,
        "exclude_template_manifest_hashes": _sorted_unique_strings(
            payload["exclude_template_manifest_hashes"]
        ),
        "max_parameter_combinations": _normalized_positive_int(
            payload["max_parameter_combinations"],
            field="strategy_space.max_parameter_combinations",
        ),
        "search_space_overrides": normalized_overrides,
    }
    if "optimizer" in payload:
        optimizer = payload["optimizer"]
        if not isinstance(optimizer, dict):
            raise CampaignBlockedError("strategy_space.optimizer must be an object")
        normalized["optimizer"] = _normalize_strategy_optimizer(
            {str(key): value for key, value in optimizer.items()}
        )
    return normalized


def _normalize_strategy_optimizer(payload: dict[str, Any]) -> dict[str, Any]:
    engine = _normalized_enum(
        payload.get("engine", "grid"), {"grid", "optuna"}, field="strategy_space.optimizer.engine"
    )
    if engine == "grid":
        return {"engine": "grid"}
    normalized = {
        "engine": "optuna",
        "sampler": _normalized_enum(
            payload.get("sampler", "tpe"), {"tpe"}, field="strategy_space.optimizer.sampler"
        ),
        "seed": _normalized_non_negative_int(
            payload.get("seed", 0), field="strategy_space.optimizer.seed"
        ),
        "n_trials": _normalized_positive_int(
            payload.get("n_trials", 0), field="strategy_space.optimizer.n_trials"
        ),
        "objective": _normalized_enum(
            payload.get("objective", "robust_oos_trial_v1"),
            {"robust_oos_trial_v1"},
            field="strategy_space.optimizer.objective",
        ),
        "direction": _normalized_enum(
            payload.get("direction", "maximize"),
            {"maximize"},
            field="strategy_space.optimizer.direction",
        ),
        "top_k": _normalized_positive_int(
            payload.get("top_k", 8), field="strategy_space.optimizer.top_k"
        ),
        "radius": _normalized_non_negative_int(
            payload.get("radius", 1), field="strategy_space.optimizer.radius"
        ),
        "max_neighborhood_trials": _normalized_non_negative_int(
            payload.get("max_neighborhood_trials", 64),
            field="strategy_space.optimizer.max_neighborhood_trials",
        ),
    }
    if "ranking_policy" in payload:
        raw_policy = payload["ranking_policy"]
        if not isinstance(raw_policy, dict):
            raise CampaignBlockedError(
                "`strategy_space.optimizer.ranking_policy` must be an object"
            )
        normalized["ranking_policy"] = _normalize_ranking_policy_core(
            {str(item_key): item for item_key, item in raw_policy.items()},
            field="strategy_space.optimizer.ranking_policy",
        )
    return normalized


def _normalize_backtest(payload: dict[str, Any]) -> dict[str, Any]:
    risk_per_trade_pct = _normalized_ratio(
        payload.get("risk_per_trade_pct", 0.01), field="backtest.risk_per_trade_pct"
    )
    if risk_per_trade_pct <= 0.0:
        raise CampaignBlockedError("backtest.risk_per_trade_pct must be positive")
    raw_max_contracts = payload.get("max_contracts")
    max_contracts = (
        None
        if raw_max_contracts is None
        else _normalized_positive_int(raw_max_contracts, field="backtest.max_contracts")
    )
    raw_max_margin_fraction = payload.get("max_margin_fraction", 1.0)
    max_margin_fraction = (
        None
        if raw_max_margin_fraction is None
        else _normalized_ratio(raw_max_margin_fraction, field="backtest.max_margin_fraction")
    )
    if max_margin_fraction is not None and max_margin_fraction <= 0.0:
        raise CampaignBlockedError("backtest.max_margin_fraction must be positive when provided")
    return {
        "param_batch_size": _normalized_positive_int(
            payload["param_batch_size"], field="backtest.param_batch_size"
        ),
        "series_batch_size": _normalized_positive_int(
            payload["series_batch_size"], field="backtest.series_batch_size"
        ),
        "backtest_timeframe": _normalized_non_empty(payload["backtest_timeframe"]),
        "fees_bps": _normalized_non_negative_number(payload["fees_bps"], field="backtest.fees_bps"),
        "slippage_bps": _normalized_non_negative_number(
            payload["slippage_bps"], field="backtest.slippage_bps"
        ),
        "allow_short": bool(payload["allow_short"]),
        "window_count": _normalized_positive_int(
            payload["window_count"], field="backtest.window_count"
        ),
        # The campaign schema validates the allowed sizing mode before and after defaults.
        "sizing_mode": payload.get("sizing_mode", "risk_per_trade"),
        "risk_per_trade_pct": risk_per_trade_pct,
        "max_contracts": max_contracts,
        "max_margin_fraction": max_margin_fraction,
        "commission_per_contract": _normalized_non_negative_number(
            payload.get("commission_per_contract", 0.0),
            field="backtest.commission_per_contract",
        ),
        "slippage_ticks": _normalized_non_negative_number(
            payload.get("slippage_ticks", 0.0), field="backtest.slippage_ticks"
        ),
    }


def _normalize_ranking_policy_core(payload: dict[str, Any], *, field: str) -> dict[str, Any]:
    metric_order = _unique_strings_preserve_order(payload["metric_order"])
    if not metric_order:
        raise CampaignBlockedError(f"{field}.metric_order must not be empty")
    return {
        "policy_id": _normalized_non_empty(payload["policy_id"]),
        "metric_order": metric_order,
        "require_out_of_sample_pass": bool(payload["require_out_of_sample_pass"]),
        "min_trade_count": _normalized_positive_int(
            payload["min_trade_count"], field=f"{field}.min_trade_count"
        ),
        "min_trade_count_per_fold": _normalized_positive_int(
            payload["min_trade_count_per_fold"],
            field=f"{field}.min_trade_count_per_fold",
        ),
        "min_fold_count": _normalized_positive_int(
            payload["min_fold_count"],
            field=f"{field}.min_fold_count",
        ),
        "max_drawdown_cap": _normalized_non_negative_number(
            payload["max_drawdown_cap"], field=f"{field}.max_drawdown_cap"
        ),
        "min_positive_fold_ratio": _normalized_ratio(
            payload["min_positive_fold_ratio"], field=f"{field}.min_positive_fold_ratio"
        ),
        "stress_slippage_bps": _normalized_non_negative_number(
            payload["stress_slippage_bps"], field=f"{field}.stress_slippage_bps"
        ),
        "min_parameter_stability": _normalized_ratio(
            payload["min_parameter_stability"], field=f"{field}.min_parameter_stability"
        ),
        "min_slippage_score": _normalized_ratio(
            payload["min_slippage_score"], field=f"{field}.min_slippage_score"
        ),
    }


def _normalize_ranking_policy(payload: dict[str, Any]) -> dict[str, Any]:
    return _normalize_ranking_policy_core(payload, field="ranking_policy")


def _normalize_projection_policy(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "selection_policy": _normalized_non_empty(payload["selection_policy"]),
        "max_candidates_per_partition": _normalized_positive_int(
            payload["max_candidates_per_partition"],
            field="projection_policy.max_candidates_per_partition",
        ),
        "min_robust_score": _normalized_ratio(
            payload["min_robust_score"], field="projection_policy.min_robust_score"
        ),
        "decision_lag_bars_max": _normalized_non_negative_int(
            payload["decision_lag_bars_max"],
            field="projection_policy.decision_lag_bars_max",
        ),
    }


def _normalize_execution(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "force_rematerialize": bool(payload["force_rematerialize"]),
        "raise_on_error": bool(payload["raise_on_error"]),
        "continuous_front_indicator_qc_mode": _normalized_enum(
            payload.get("continuous_front_indicator_qc_mode", "hot_path"),
            {"hot_path", "audit"},
            field="execution.continuous_front_indicator_qc_mode",
        ),
        "continuous_front_indicator_sidecar_materialization_mode": _normalized_enum(
            payload.get("continuous_front_indicator_sidecar_materialization_mode", "auto"),
            {"auto", "spark"},
            field="execution.continuous_front_indicator_sidecar_materialization_mode",
        ),
        "spark_master": str(payload.get("spark_master") or ""),
    }


def _expect_dict(payload: dict[str, Any], key: str) -> dict[str, Any]:
    value = payload.get(key)
    if not isinstance(value, dict):
        raise CampaignBlockedError(f"`{key}` must be an object")
    return {str(item_key): item for item_key, item in value.items()}


def _normalized_non_empty(value: object) -> str:
    text = str(value).strip()
    if not text:
        raise CampaignBlockedError("expected non-empty string")
    return text


def _resolved_optional_path(*, repo_root: Path, raw: object) -> str:
    if not isinstance(raw, str) or not raw.strip():
        return ""
    try:
        return resolve_path(repo_root=repo_root, raw=raw.strip()).as_posix()
    except Exception:  # noqa: BLE001
        return raw.strip()


def _normalized_optional_string(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalized_enum(value: object, allowed: set[str], *, field: str) -> str:
    text = _normalized_non_empty(value)
    if text not in allowed:
        raise CampaignBlockedError(f"{field} must be one of: {', '.join(sorted(allowed))}")
    return text


def _normalized_positive_int(value: object, *, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise CampaignBlockedError(f"{field} must be a positive integer")
    return int(value)


def _normalized_non_negative_int(value: object, *, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise CampaignBlockedError(f"{field} must be a non-negative integer")
    return int(value)


def _normalized_non_negative_number(value: object, *, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or float(value) < 0.0:
        raise CampaignBlockedError(f"{field} must be a non-negative number")
    return float(value)


def _normalized_ratio(value: object, *, field: str) -> float:
    normalized = _normalized_non_negative_number(value, field=field)
    if normalized > 1.0:
        raise CampaignBlockedError(f"{field} must be between 0.0 and 1.0")
    return normalized


def _sorted_unique_strings(values: object, *, sort_key: Any = None) -> list[str]:
    if not isinstance(values, list):
        raise CampaignBlockedError("expected list of strings")
    return sorted({str(item).strip() for item in values if str(item).strip()}, key=sort_key)


def _unique_strings_preserve_order(values: object) -> list[str]:
    if not isinstance(values, list):
        raise CampaignBlockedError("expected list of strings")
    result: list[str] = []
    for value in values:
        item = str(value).strip()
        if item and item not in result:
            result.append(item)
    return result


def _timeframe_sort_key(value: str) -> tuple[int, str]:
    if value in TIMEFRAME_ORDER:
        return TIMEFRAME_ORDER[value], value
    return 1_000_000, value


def _stable_hash(payload: object) -> str:
    normalized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16].upper()
