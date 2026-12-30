from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from trading_advisor_3000.product_plane.research.backtests import (
    BacktestBatchRequest,
    run_backtest_batch,
    store,
)
from trading_advisor_3000.product_plane.research.backtests.batch_runner import (
    _loader_timeframe_for_specs,
    _spec_execution_timeframe,
    _spec_required_timeframes,
)
from trading_advisor_3000.product_plane.research.backtests.engine import (
    BacktestEngineConfig,
    StrategyFamilySearchSpec,
    strategy_spec_to_search_spec,
)
from trading_advisor_3000.product_plane.research.backtests.input_requirements import (
    loader_columns_for_search_specs,
)
from trading_advisor_3000.product_plane.research.backtests.publication_money import published_money
from trading_advisor_3000.product_plane.research.io.cache import ResearchFrameCache
from trading_advisor_3000.product_plane.research.io.loaders import (
    ResearchSeriesFrame,
    ResearchSliceRequest,
    load_backtest_frames,
)
from trading_advisor_3000.product_plane.research.market import Market
from trading_advisor_3000.product_plane.research.strategies.registry import build_strategy_registry

BATTLE_SPACES: dict[str, dict[str, tuple[object, ...]]] = {
    "mean-reversion-v1": {
        "entry_distance_atr": (0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 2.0),
        "entry_rsi": (15, 20, 25, 30, 35),
        "exit_rsi": (40, 45, 50, 55, 60),
        "stop_atr_mult": (0.6, 0.9, 1.2, 1.5, 2.0),
        "target_atr_mult": (1.0, 1.5, 2.0, 2.5, 3.0),
    },
    "trend-mtf-pullback-v1": {
        "adx_min": (18, 22, 28),
        "slope_min": (0.0, 0.0005, 0.001),
        "pullback_atr_min": (0.0, 0.3),
        "pullback_atr_max": (0.8, 1.2, 1.8),
        "rsi_reclaim_long": (45, 50, 55),
        "rsi_reclaim_short": (45, 50, 55),
        "stop_atr_mult": (1.5, 2.0, 2.5),
        "trail_atr_mult": (2.0, 2.5, 3.0),
        "max_holding_bars": (24, 48, 96),
    },
}
TEMPLATE_KEYS = {
    "mean-reversion-v1": "mean_reversion_core",
    "trend-mtf-pullback-v1": "trend_mtf_pullback",
}
DEFAULT_RESEARCH_RUNS_ROOT = Path("D:/TA3000-data/trading-advisor-3000-nightly/research/runs")
BENCHMARK_OUTPUT_ROOT = Path("_benchmarks")
BENCHMARK_CAMPAIGN_RUN_ID = "bench_duckdb_hotpath"
BENCHMARK_STRATEGY_SPACE_ID = "bench_space_duckdb_hotpath"
BENCHMARK_ARTIFACT_ROLE = "benchmark_noncanonical"
CANONICAL_CAMPAIGN_ROUTE = "Dagster research_backtest_job with campaign_config_path"


def _safe_slug(value: str) -> str:
    return "".join(char if char.isalnum() else "_" for char in value.strip())


def _default_output_dir(*, dataset_version: str, strategy_label: str, run_stamp: str) -> Path:
    return BENCHMARK_OUTPUT_ROOT / (
        f"{_safe_slug(dataset_version)}_{_safe_slug(strategy_label)}_optuna_owned_{run_stamp}"
    )


def _validate_benchmark_output_dir(output_dir: Path, *, production: Path) -> None:
    destination = output_dir.resolve()
    if destination.is_relative_to(production.resolve()):
        raise ValueError("benchmark output must be outside the production release")
    if destination.is_relative_to(DEFAULT_RESEARCH_RUNS_ROOT.resolve()):
        raise ValueError(
            "benchmark output cannot be written under canonical research/runs; "
            f"use {BENCHMARK_OUTPUT_ROOT.as_posix()} or run {CANONICAL_CAMPAIGN_ROUTE}"
        )


def _load_contract_frames(
    *, market: Market, request: BacktestBatchRequest, cache: ResearchFrameCache
) -> tuple[ResearchSeriesFrame, ...]:
    # Time the loader separately. The batch consumes these exact frames from the cache.
    columns = loader_columns_for_search_specs(request.search_specs)
    frames, _, _ = load_backtest_frames(
        market=market,
        request=ResearchSliceRequest(
            dataset_version=request.dataset_version,
            contour_id=request.contour_id,
            indicator_set_version=request.indicator_set_version,
            derived_indicator_set_version=request.derived_indicator_set_version,
            timeframe=_loader_timeframe_for_specs(request.search_specs, request.timeframe),
            instrument_ids=request.instrument_ids,
            price_columns=columns.price_columns,
            indicator_columns=columns.indicator_columns,
            derived_columns=columns.derived_columns,
        ),
        cache=cache,
    )
    required = _spec_required_timeframes(request.search_specs[0], fallback=request.timeframe)
    selected = tuple(frame for frame in frames if frame.timeframe in required)
    if Counter(frame.timeframe for frame in selected) != Counter(required) or any(
        frame.series_mode != "continuous_front" for frame in selected
    ):
        raise ValueError(f"expected a single continuous front for each clock: {required}")
    return selected


def _input_summary(
    search_spec: StrategyFamilySearchSpec,
    frames: tuple[ResearchSeriesFrame, ...],
    *,
    fallback_timeframe: str,
    contract_group_count: int = 0,
) -> dict[str, object]:
    roles: dict[str, object] = {}
    used_timeframes_by_role: dict[str, str] = {}
    for role, payload in getattr(search_spec, "required_inputs_by_clock", {}).items():
        if not isinstance(payload, dict):
            continue
        counts = {
            "price": len(payload.get("price_inputs") or []),
            "indicators": len(payload.get("materialized_indicators") or []),
            "derived": len(payload.get("materialized_derived") or []),
        }
        total = sum(counts.values())
        timeframe = str(payload.get("timeframe", ""))
        if total:
            used_timeframes_by_role[str(role)] = timeframe
        roles[str(role)] = {
            "timeframe": timeframe,
            **counts,
            "total": total,
            "price_inputs": list(payload.get("price_inputs") or []),
            "materialized_indicators": list(payload.get("materialized_indicators") or []),
            "materialized_derived": list(payload.get("materialized_derived") or []),
        }
    row_counts: Counter[str] = Counter()
    for frame in frames:
        row_counts[frame.timeframe] += len(frame.frame)
    input_columns = loader_columns_for_search_specs((search_spec,))
    required_timeframes = _spec_required_timeframes(search_spec, fallback=fallback_timeframe)
    return {
        "clock_profile": dict(getattr(search_spec, "clock_profile", {}) or {}),
        "execution_timeframe": _spec_execution_timeframe(search_spec, fallback=fallback_timeframe),
        "required_timeframes": list(required_timeframes),
        "used_timeframes_by_role": used_timeframes_by_role,
        "roles": roles,
        "loaded_series_count": len(frames),
        "contract_group_count": contract_group_count,
        "loaded_rows_by_timeframe": dict(sorted(row_counts.items())),
        "projected_columns": {
            "price": list(input_columns.price_columns),
            "indicator": list(input_columns.indicator_columns),
            "derived": list(input_columns.derived_columns),
        },
    }


def _count_rows(report: dict[str, object]) -> dict[str, int]:
    return {
        key: len(value) if isinstance(value, list) else 0
        for key, value in report.items()
        if key.endswith("_rows")
    }


def _coerce_json_object(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return {str(key): item for key, item in value.items()}
    if isinstance(value, str) and value.strip():
        payload = json.loads(value)
        if isinstance(payload, dict):
            return {str(key): item for key, item in payload.items()}
    return {}


def _slim_optimizer_trial(row: dict[str, object]) -> dict[str, object]:
    components = _coerce_json_object(row.get("objective_components_json", {}))
    return {
        "optimizer_trial_id": row.get("optimizer_trial_id", ""),
        "optimizer_study_id": row.get("optimizer_study_id", ""),
        "trial_number": row.get("trial_number", -1),
        "trial_kind": row.get("trial_kind", ""),
        "status": row.get("status", ""),
        "params_hash": row.get("param_hash", ""),
        "value": row.get("value", -1.0),
        "constraints_passed": bool(row.get("constraints_passed", False)),
        "constraint_names": components.get("constraint_names", ()),
        "constraint_values": components.get("constraint_values", ()),
        "selection_owner": components.get("selection_owner", ""),
    }


def _slim_optimizer_study(row: dict[str, object]) -> dict[str, object]:
    return {
        "optimizer_study_id": row.get("optimizer_study_id", ""),
        "status": row.get("status", ""),
        "best_trial_number": row.get("best_trial_number", -1),
        "best_param_hash": row.get("best_param_hash", ""),
        "best_value": row.get("best_value", -1.0),
    }


def _optimizer_selection_summary(
    *,
    optimizer_study_rows: list[dict[str, Any]],
    optimizer_trial_rows: list[dict[str, Any]],
    top_k: int,
) -> dict[str, object]:
    trial_rows = [dict(row) for row in optimizer_trial_rows]
    accepted_rows = [
        row
        for row in trial_rows
        if str(row.get("status", "")) in {"completed", "duplicate"}
        and bool(row.get("constraints_passed", False))
    ]
    top_rows = sorted(
        trial_rows,
        key=lambda row: (
            -int(bool(row.get("constraints_passed", False))),
            -float(row.get("value", -1.0) or -1.0),
            int(row.get("trial_number", 999_999) or 999_999),
        ),
    )[:top_k]
    return {
        "selection_owner": "optuna.study",
        "optimizer_study_count": len(optimizer_study_rows),
        "optimizer_trial_count": len(trial_rows),
        "accepted_candidate_count": len(accepted_rows),
        "rejected_candidate_count": len(trial_rows) - len(accepted_rows),
        "study_status_counts": dict(
            Counter(str(row.get("status", "")) for row in optimizer_study_rows)
        ),
        "trial_status_counts": dict(Counter(str(row.get("status", "")) for row in trial_rows)),
        "detail_source": "duckdb_tables",
        "best_studies": [_slim_optimizer_study(row) for row in optimizer_study_rows[:top_k]],
        "top_trials": [_slim_optimizer_trial(row) for row in top_rows],
    }


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark one TA3000 vectorbt family on one published DuckDB continuous front."
    )
    parser.add_argument("--production", type=Path, required=True)
    parser.add_argument("--dataset-version", default="daily-oi-msk-bf5bc36a")
    parser.add_argument("--indicator-set-version", default="indicators-v1")
    parser.add_argument("--derived-indicator-set-version", default="derived-v1")
    parser.add_argument("--instrument-id", default="FUT_BR")
    parser.add_argument("--timeframe", default="15m", choices=("15m",))
    parser.add_argument("--strategy-label", default="mean-reversion-v1", choices=BATTLE_SPACES)
    parser.add_argument("--trials", type=int, default=128)
    parser.add_argument("--optimizer-top-k", type=int, default=20)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--output-json", type=Path)
    args = parser.parse_args()
    if args.trials < 1 or args.optimizer_top_k < 1:
        parser.error("--trials and --optimizer-top-k must be positive")
    return args


def _batch_request(args: argparse.Namespace) -> BacktestBatchRequest:
    registry = build_strategy_registry()
    base_spec = strategy_spec_to_search_spec(
        registry.get(args.strategy_label),
        template_key=TEMPLATE_KEYS.get(args.strategy_label),
        max_parameter_combinations=250_000,
    )
    search_spec = replace(
        base_spec,
        parameter_space=BATTLE_SPACES[args.strategy_label],
        max_parameter_combinations=250_000,
    )
    optimizer_policy = {
        "engine": "optuna",
        "sampler": "tpe",
        "seed": 20260429,
        "n_trials": args.trials,
        "objective": "robust_oos_trial_v1",
        "direction": "maximize",
        "top_k": 8,
        "radius": 0,
        "max_neighborhood_trials": 0,
        "ranking_policy": {
            "policy_id": "robust_oos_v1",
            "metric_order": ["total_return", "profit_factor", "max_drawdown"],
            "require_out_of_sample_pass": True,
            "min_trade_count": 8,
            "max_drawdown_cap": 0.35,
            "min_positive_fold_ratio": 0.5,
            "stress_slippage_bps": 7.5,
            "min_parameter_stability": 0.35,
            "min_slippage_score": 0.45,
        },
    }

    return BacktestBatchRequest(
        campaign_run_id=BENCHMARK_CAMPAIGN_RUN_ID,
        strategy_space_id=BENCHMARK_STRATEGY_SPACE_ID,
        dataset_version=args.dataset_version,
        contour_id="pit_active_front",
        indicator_set_version=args.indicator_set_version,
        derived_indicator_set_version=args.derived_indicator_set_version,
        search_specs=(search_spec,),
        combination_count=args.trials,
        param_batch_size=args.trials,
        series_batch_size=1,
        timeframe=args.timeframe,
        instrument_ids=(args.instrument_id,),
        optimizer_policy=optimizer_policy,
    )


def main() -> int:
    args = _arguments()
    request = _batch_request(args)
    search_spec = request.search_specs[0]
    total_space = 1
    for values in search_spec.parameter_space.values():
        total_space *= len(values)
    output_dir = args.output_dir or _default_output_dir(
        dataset_version=args.dataset_version,
        strategy_label=args.strategy_label,
        run_stamp=datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%SZ"),
    )
    _validate_benchmark_output_dir(output_dir, production=args.production)
    database = output_dir / "research.duckdb"
    if args.output_json:
        _validate_benchmark_output_dir(args.output_json, production=args.production)
        if args.output_json.resolve() == database.resolve() or args.output_json.exists():
            raise FileExistsError(args.output_json)

    config = BacktestEngineConfig(slippage_bps=5.0, window_count=3)
    cache = ResearchFrameCache()
    output_dir.mkdir(parents=True, exist_ok=False)
    with store.transaction(output_dir) as db:
        with Market(args.production) as market, published_money(market):
            load_started = time.perf_counter()
            frames = _load_contract_frames(market=market, request=request, cache=cache)
            load_total = time.perf_counter() - load_started
            print(
                json.dumps(
                    {
                        "event": "loaded_duckdb_inputs",
                        "artifact_role": BENCHMARK_ARTIFACT_ROLE,
                        "publication": market.identity,
                        "total_parameter_space": total_space,
                        "trials_per_contract": args.trials,
                        "duckdb_load_seconds": load_total,
                        "input_summary": _input_summary(
                            search_spec,
                            frames,
                            fallback_timeframe=args.timeframe,
                            contract_group_count=1,
                        ),
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                flush=True,
            )
            started = time.perf_counter()
            report = run_backtest_batch(
                market=market, request=request, engine_config=config, cache=cache
            )
            batch_seconds = time.perf_counter() - started
            if not report["cache_hit"]:
                raise RuntimeError("batch did not reuse the measured DuckDB inputs")
            store.save_batch(db, report)
            market.check_current()
        db.commit()

    trials = report["optimizer_trial_rows"]
    vectorbt_seconds = report["backtest_batch"]["duration_seconds"]
    optimizer_selection_summary = _optimizer_selection_summary(
        optimizer_study_rows=report["optimizer_study_rows"],
        optimizer_trial_rows=trials,
        top_k=args.optimizer_top_k,
    )
    result = {
        "event": "benchmark_complete",
        "artifact_role": BENCHMARK_ARTIFACT_ROLE,
        "canonical_campaign_route": CANONICAL_CAMPAIGN_ROUTE,
        "strategy_label": args.strategy_label,
        "family_key": search_spec.family_key,
        "instrument_id": args.instrument_id,
        "timeframe": args.timeframe,
        "publication": market.identity,
        "contour_id": request.contour_id,
        "contracts": 1,
        "total_parameter_space": total_space,
        "trials_per_contract": args.trials,
        "total_expected_trials": args.trials,
        "duckdb_load_seconds": load_total,
        "vectorbt_seconds": vectorbt_seconds,
        "batch_seconds": batch_seconds,
        "load_and_batch_seconds": load_total + batch_seconds,
        "trials_per_second_vectorbt": len(trials) / vectorbt_seconds if vectorbt_seconds else 0.0,
        "aggregate_counts": _count_rows(report),
        "aggregate_trial_status_counts": optimizer_selection_summary["trial_status_counts"],
        "output_dir": output_dir.as_posix(),
        "database": database.as_posix(),
        "summary_role": "benchmark_receipt_duckdb",
        "optimizer_selection_summary": optimizer_selection_summary,
    }
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        with args.output_json.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2, sort_keys=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
