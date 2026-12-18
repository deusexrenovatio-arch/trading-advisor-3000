from __future__ import annotations

import json
from pathlib import Path

import pytest
from dagster import Definitions

from trading_advisor_3000.dagster_defs import (
    historical_data_proof_assets as historical_data_proof_assets_module,
)
from trading_advisor_3000.dagster_defs import (
    materialize_historical_data_proof_assets,
    moex_historical_asset_specs,
)
from trading_advisor_3000.product_plane.data_plane import run_sample_backfill
from trading_advisor_3000.product_plane.data_plane.delta_runtime import read_delta_table_rows
from trading_advisor_3000.product_plane.data_plane.moex import economics_cutover

ROOT = Path(__file__).resolve().parents[3]
SOURCE_FIXTURE = (
    ROOT / "tests" / "product-plane" / "fixtures" / "data_plane" / "raw_backfill_sample.jsonl"
)
WHITELIST = {"BR-6.26", "Si-6.26"}
COMPARE_TABLES = (
    "canonical_session_intervals",
    "canonical_bars",
    "canonical_instruments",
    "canonical_contracts",
    "canonical_session_calendar",
    "canonical_roll_map",
)


def test_moex_canonical_refresh_declares_all_supporting_sidecars() -> None:
    specs = {spec.key: spec for spec in moex_historical_asset_specs()}

    assert "canonical_session_intervals.delta" in specs["moex_baseline_update"].outputs
    assert "canonical_session_intervals.delta" in specs["moex_canonical_refresh"].outputs


def test_retained_v6_production_binding_requires_new_calculation_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer = "trading_advisor_3000.spark_jobs.moex_contract_economics_job"
    retained = {
        "buffer_policy_version": "moex_margin_buffer_policy_none_v2",
        "model_version": "moex_contract_economics_v6",
        "sources": {
            "trading_advisor_3000.product_plane.data_plane.moex.economics": (
                "43bb93767c59bad210e44bb259ba54fe9d116de6b35d06d920f9c31f861943b3"
            ),
            "trading_advisor_3000.product_plane.data_plane.moex.native_history_refresh": (
                "cad863ae081bcdec5f8e6d0846dc448fe55c8a701dc97f42c155b0af915bc617"
            ),
            writer: "57b46f51e95d67c3b617daa72ceeb278b11ee5003e33f7556e39683bcdd22035",
        },
    }
    active = economics_cutover.calculation_policy()
    accept = economics_cutover._retained_calculation_policy_matches
    assert not accept(retained)
    assert accept(active)
    policy_name = "trading_advisor_3000.product_plane.common.margin_policy"
    assert policy_name in active["sources"]
    assert not accept({**active, "sources": {**active["sources"], policy_name: "0" * 64}})

    assert not accept(None)
    assert not accept({**retained, "model_version": "foreign"})
    assert not accept({**retained, "buffer_policy_version": "foreign"})
    for module in retained["sources"]:
        changed = {**retained, "sources": {**retained["sources"], module: "0" * 64}}
        assert not accept(changed)

    monkeypatch.setattr(economics_cutover, "calculation_policy", lambda: retained)
    assert accept(retained)
    assert not accept(active)
    unknown_writer = {**active, "sources": {**active["sources"], writer: "0" * 64}}
    monkeypatch.setattr(economics_cutover, "calculation_policy", lambda: unknown_writer)
    assert not accept(retained)


def _sorted_rows(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    return sorted(rows, key=lambda item: json.dumps(item, ensure_ascii=False, sort_keys=True))


def _read_bounded_delta_rows(table_path: Path) -> list[dict[str, object]]:
    return read_delta_table_rows(table_path, limit=10_000)


def test_historical_data_dagster_materialization_executes_and_matches_data_plane_outputs(
    tmp_path: Path,
) -> None:
    dagster_report = materialize_historical_data_proof_assets(
        source_path=SOURCE_FIXTURE,
        output_dir=tmp_path / "dagster",
        whitelist_contracts=WHITELIST,
    )
    python_report = run_sample_backfill(
        source_path=SOURCE_FIXTURE,
        output_dir=tmp_path / "python",
        whitelist_contracts=WHITELIST,
    )

    assert dagster_report["success"] is True
    assert set(dagster_report["selected_assets"]) == set(
        historical_data_proof_assets_module.HISTORICAL_DATA_PROOF_TABLES
    )
    assert set(dagster_report["materialized_assets"]) == set(
        historical_data_proof_assets_module.HISTORICAL_DATA_PROOF_TABLES
    )
    rows_by_table = dict(dagster_report["rows_by_table"])
    assert rows_by_table["raw_market_backfill"] == 2
    assert rows_by_table["canonical_bars"] == 2
    for table_name in COMPARE_TABLES:
        dagster_path = Path(str(dagster_report["output_paths"][table_name]))
        python_path = Path(str(python_report["output_paths"][table_name]))
        assert (dagster_path / "_delta_log").exists()
        assert _sorted_rows(_read_bounded_delta_rows(dagster_path)) == _sorted_rows(
            _read_bounded_delta_rows(python_path)
        )


def test_historical_data_dagster_partial_selection_materializes_only_selected_assets(
    tmp_path: Path,
) -> None:
    dagster_report = materialize_historical_data_proof_assets(
        source_path=SOURCE_FIXTURE,
        output_dir=tmp_path / "dagster-partial",
        whitelist_contracts=WHITELIST,
        selection=("canonical_bars",),
    )
    python_report = run_sample_backfill(
        source_path=SOURCE_FIXTURE,
        output_dir=tmp_path / "python-partial",
        whitelist_contracts=WHITELIST,
    )

    assert dagster_report["success"] is True
    assert dagster_report["selected_assets"] == ["canonical_bars"]
    assert set(dagster_report["materialized_assets"]) == {
        "raw_market_backfill",
        "canonical_session_intervals",
        "canonical_bars",
    }

    rows_by_table = dict(dagster_report["rows_by_table"])
    assert set(rows_by_table) == {
        "raw_market_backfill",
        "canonical_session_intervals",
        "canonical_bars",
    }
    assert rows_by_table["raw_market_backfill"] == 2
    assert rows_by_table["canonical_session_intervals"] == 2
    assert rows_by_table["canonical_bars"] == 2

    bars_path = Path(str(dagster_report["output_paths"]["canonical_bars"]))
    python_bars_path = Path(str(python_report["output_paths"]["canonical_bars"]))
    assert _sorted_rows(_read_bounded_delta_rows(bars_path)) == _sorted_rows(
        _read_bounded_delta_rows(python_bars_path)
    )

    assert (
        Path(str(dagster_report["output_paths"]["raw_market_backfill"])) / "_delta_log"
    ).exists()
    assert (
        Path(str(dagster_report["output_paths"]["canonical_session_intervals"])) / "_delta_log"
    ).exists()
    assert (Path(str(dagster_report["output_paths"]["canonical_bars"])) / "_delta_log").exists()

    for table_name in (
        "canonical_instruments",
        "canonical_contracts",
        "canonical_session_calendar",
        "canonical_roll_map",
    ):
        table_path = Path(str(dagster_report["output_paths"][table_name]))
        assert not (table_path / "_delta_log").exists()


def test_historical_data_dagster_disprover_fails_on_missing_source_fixture(tmp_path: Path) -> None:
    missing_source = tmp_path / "missing.jsonl"
    try:
        materialize_historical_data_proof_assets(
            source_path=missing_source,
            output_dir=tmp_path / "dagster-broken",
            whitelist_contracts=WHITELIST,
        )
    except Exception as exc:
        message = str(exc)
        assert "missing.jsonl" in message
        assert "No such file or directory" in message
    else:
        raise AssertionError("expected Dagster materialization failure for missing source fixture")


def test_historical_data_dagster_disprover_fails_for_metadata_only_definitions(
    monkeypatch, tmp_path: Path
) -> None:
    metadata_only_defs = Definitions(
        assets=[
            historical_data_proof_assets_module.AssetSpec(
                key=table_name,
                description="metadata-only placeholder",
                inputs=tuple(),
                outputs=(f"{table_name}_delta",),
            )
            for table_name in historical_data_proof_assets_module.HISTORICAL_DATA_PROOF_TABLES
        ]
    )
    monkeypatch.setattr(
        historical_data_proof_assets_module, "historical_data_proof_definitions", metadata_only_defs
    )
    try:
        materialize_historical_data_proof_assets(
            source_path=SOURCE_FIXTURE,
            output_dir=tmp_path / "dagster-metadata-only",
            whitelist_contracts=WHITELIST,
        )
    except RuntimeError as exc:
        message = str(exc)
        assert "metadata-only or incomplete" in message
        assert "historical_data_proof_materialization_job" in message
    else:
        raise AssertionError("expected metadata-only Dagster definitions to fail closure proof")
