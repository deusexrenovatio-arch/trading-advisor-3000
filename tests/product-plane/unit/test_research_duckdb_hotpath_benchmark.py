from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest


def _load_benchmark_module():
    repo_root = Path(__file__).resolve().parents[3]
    script_path = repo_root / "scripts" / "research_duckdb_hotpath_benchmark.py"
    spec = importlib.util.spec_from_file_location("research_duckdb_hotpath_benchmark", script_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_benchmark_default_output_dir_is_noncanonical_benchmark_zone() -> None:
    module = _load_benchmark_module()

    output_dir = module._default_output_dir(
        dataset_version="dataset-v1",
        strategy_label="trend-mtf-pullback-v1",
        run_stamp="20260429T000000Z",
    )

    assert "_benchmarks" in output_dir.parts
    assert output_dir.parent == module.BENCHMARK_OUTPUT_ROOT
    assert output_dir.name == "dataset_v1_trend_mtf_pullback_v1_optuna_owned_20260429T000000Z"


def test_benchmark_rejects_plain_research_runs_output_dir() -> None:
    module = _load_benchmark_module()
    canonical_run_like_dir = module.DEFAULT_RESEARCH_RUNS_ROOT / "trend_mtf_pullback_full_20260429"

    with pytest.raises(ValueError, match="canonical research/runs"):
        module._validate_benchmark_output_dir(canonical_run_like_dir, production=Path("production"))


def test_benchmark_allows_explicit_benchmark_output_dir() -> None:
    module = _load_benchmark_module()
    benchmark_dir = module.BENCHMARK_OUTPUT_ROOT / "trend_mtf_pullback_speed_20260429"

    module._validate_benchmark_output_dir(benchmark_dir, production=Path("production"))


@pytest.mark.parametrize("filename", ["results", "receipt.json"])
def test_benchmark_rejects_output_inside_production(tmp_path, filename) -> None:
    module = _load_benchmark_module()
    with pytest.raises(ValueError, match="outside the production release"):
        module._validate_benchmark_output_dir(tmp_path / filename, production=tmp_path)


@pytest.mark.parametrize(
    ("label", "clocks"),
    [
        ("mean-reversion-v1", {"15m"}),
        ("trend-mtf-pullback-v1", {"15m", "1h", "4h", "1d"}),
    ],
)
def test_benchmark_loads_only_requested_published_clocks(
    tmp_path, monkeypatch, label, clocks
) -> None:
    module = _load_benchmark_module()
    monkeypatch.setattr(
        sys, "argv", ["benchmark", "--production", str(tmp_path), "--strategy-label", label]
    )
    request = module._batch_request(module._arguments())
    assert request.contour_id == "pit_active_front"
    assert request.optimizer_policy["engine"] == "optuna"
    market = module.Market(tmp_path)
    market.identity = {"revision": 20}
    market.pin = "historical-go-v1-" + "0" * 64
    with duckdb.connect() as db:
        market.db = db
        db.execute("""
            CREATE VIEW research_datasets AS
            SELECT 'daily-oi-msk-bf5bc36a' AS dataset_version,
                   'pit_active_front' AS contour_id, 'continuous_front' AS series_mode;
            CREATE VIEW research_bar_views AS
            SELECT *, 'FUT_BR' AS instrument_id, 'BR' AS contract_id,
                   'analysis' AS slice_role, 'front' AS series_id,
                   TIMESTAMPTZ '2026-03-16 09:00:00+00' AS ts, 100.0 AS "close",
                   101.0 AS execution_close, 101.0 AS native_close,
                   0.1 AS execution_min_step, 10 AS execution_step_price_rub
            FROM research_datasets CROSS JOIN (VALUES ('15m'), ('1h'), ('4h'), ('1d')) t(timeframe);
            CREATE VIEW research_indicator_frames AS
            SELECT *, 'indicators-v1' AS indicator_set_version, 50 AS rsi_14
            FROM research_bar_views;
            CREATE VIEW research_derived_indicator_frames AS
            SELECT *, 'derived-v1' AS derived_indicator_set_version, 2 AS distance_to_session_vwap
            FROM research_indicator_frames;
        """)
        cache = module.ResearchFrameCache()
        frames = module._load_contract_frames(market=market, request=request, cache=cache)
        assert {frame.timeframe for frame in frames} == clocks
        assert frames[0].execution_frame["close"].iloc[0] == 101
        assert frames[0].frame["close"].iloc[0] == 100
        assert frames[0].frame["rsi_14"].iloc[0] == 50
        cached = module._load_contract_frames(market=market, request=request, cache=cache)
        assert cached[0] is frames[0]
        market.pin = "historical-go-v1-" + "1" * 64
        changed = module._load_contract_frames(market=market, request=request, cache=cache)
        assert changed[0] is not frames[0]
        missing = replace(request, instrument_ids=("UNKNOWN",))
        with pytest.raises(ValueError, match="single continuous front"):
            module._load_contract_frames(market=market, request=missing, cache=cache)
