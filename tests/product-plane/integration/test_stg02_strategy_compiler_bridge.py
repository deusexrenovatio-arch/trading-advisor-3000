from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.strategies.compiler_bridge import (
    REQUIRED_STG02_ADAPTER_KEYS,
    compile_strategy_template_mappings,
    materialize_strategy_template_seed_registry,
    write_strategy_template_seed_report,
)
from trading_advisor_3000.product_plane.research.strategies.families import (
    phase_stg02_family_adapters,
)
from trading_advisor_3000.product_plane.research.strategies.manifests import (
    build_strategy_template_identity,
)
from trading_advisor_3000.product_plane.research.strategies.storage import (
    materialize_strategy_template_manifest,
)


def _rows(root: Path, table: str) -> list[dict[str, object]]:
    with duckdb.connect(str(root / "strategy_registry.duckdb"), read_only=True) as db:
        cursor = db.execute(f"SELECT * FROM {table}")
        columns = [column[0] for column in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def test_stg02_compiler_bridge_emits_template_manifests_for_current_family_adapters() -> None:
    adapters = phase_stg02_family_adapters()
    assert tuple(adapter.adapter_key for adapter in adapters) == REQUIRED_STG02_ADAPTER_KEYS

    mappings = compile_strategy_template_mappings(adapters=adapters)
    assert len(mappings) == len(REQUIRED_STG02_ADAPTER_KEYS)

    for adapter, mapping in zip(adapters, mappings, strict=True):
        expected = build_strategy_template_identity(adapter.template_manifest)
        assert mapping.strategy_template_id == expected.strategy_template_id
        assert mapping.template_manifest_hash == expected.template_manifest_hash
        assert mapping.template_manifest_json == expected.canonical_manifest_json
        assert adapter.template_manifest.author_source == "python_adapter"
        assert adapter.template_manifest.source_ref == mapping.source_ref


def test_stg02_compiler_bridge_rejects_explicit_empty_adapter_inventory() -> None:
    with pytest.raises(ValueError, match="phase STG-02 adapter inventory mismatch"):
        compile_strategy_template_mappings(adapters=())


def test_stg02_compiler_bridge_rejects_filesystem_source_ref_in_adapter_contract() -> None:
    adapter = phase_stg02_family_adapters()[0]
    bad_source_ref = (
        "python_adapter:src/trading_advisor_3000/product_plane/research/"
        "strategies/families/ma_cross.py"
    )
    with pytest.raises(ValueError, match="source_ref must use import-path notation"):
        replace(
            adapter,
            source_ref=bad_source_ref,
            template_manifest=replace(adapter.template_manifest, source_ref=bad_source_ref),
        )


def test_stg02_seed_registry_snapshot_is_deterministic_across_reruns(tmp_path: Path) -> None:
    first = materialize_strategy_template_seed_registry(registry_root=tmp_path)
    second = materialize_strategy_template_seed_registry(registry_root=tmp_path)

    assert first["inventory"]["adapter_count"] == len(REQUIRED_STG02_ADAPTER_KEYS)
    assert first["seed_snapshot"] == second["seed_snapshot"]
    assert first["table_counts"]["research_strategy_families"] == len(REQUIRED_STG02_ADAPTER_KEYS)
    assert first["table_counts"]["research_strategy_templates"] == len(REQUIRED_STG02_ADAPTER_KEYS)
    assert first["table_counts"]["research_strategy_template_modules"] >= len(
        REQUIRED_STG02_ADAPTER_KEYS
    )


def test_stg02_seed_registry_prunes_retired_family_rows(tmp_path: Path) -> None:
    adapter = phase_stg02_family_adapters()[0]
    materialize_strategy_template_manifest(
        registry_root=tmp_path,
        family_manifest=replace(adapter.family_manifest, family_key="retired_alias"),
        template_manifest=replace(
            adapter.template_manifest,
            family_key="retired_alias",
            template_key="retired_alias_core",
        ),
    )
    assert {str(row["family_key"]) for row in _rows(tmp_path, "research_strategy_families")} == {
        "retired_alias"
    }

    report = materialize_strategy_template_seed_registry(registry_root=tmp_path)

    assert report["table_counts"]["research_strategy_families"] == len(REQUIRED_STG02_ADAPTER_KEYS)
    assert "retired_alias" not in {
        str(row["family_key"]) for row in _rows(tmp_path, "research_strategy_families")
    }
    assert "retired_alias" not in {
        str(row["family_key"]) for row in _rows(tmp_path, "research_strategy_templates")
    }
    assert "retired_alias" not in {
        str(row["family_key"]) for row in _rows(tmp_path, "research_strategy_template_modules")
    }


def test_stg02_seed_mapping_report_tracks_adapter_source_to_duckdb_rows(tmp_path: Path) -> None:
    registry_root = tmp_path / "seed-registry"
    report_path = tmp_path / "seed-report.json"
    report = write_strategy_template_seed_report(
        registry_root=registry_root,
        report_path=report_path,
        created_at="2026-04-16T00:00:00Z",
    )
    assert report_path.exists()
    persisted = json.loads(report_path.read_text(encoding="utf-8"))
    assert persisted["inventory"]["adapter_count"] == len(REQUIRED_STG02_ADAPTER_KEYS)
    assert len(persisted["seed_rows"]) == len(REQUIRED_STG02_ADAPTER_KEYS)

    template_rows = _rows(registry_root, "research_strategy_templates")
    rows_by_template_id = {str(row["strategy_template_id"]): row for row in template_rows}

    for mapping in report["seed_rows"]:
        row = rows_by_template_id[mapping["strategy_template_id"]]
        assert str(row["template_manifest_hash"]) == mapping["template_manifest_hash"]
        assert str(row["source_ref"]) == mapping["source_ref"]


def test_stg02_regression_preserves_stg01_template_identity_hash_rules(tmp_path: Path) -> None:
    report = materialize_strategy_template_seed_registry(registry_root=tmp_path)
    template_rows = _rows(tmp_path, "research_strategy_templates")
    rows_by_template_id = {str(row["strategy_template_id"]): row for row in template_rows}

    for mapping in report["seed_rows"]:
        row = rows_by_template_id[mapping["strategy_template_id"]]
        canonical_manifest_json = str(row["template_manifest_json"])
        digest = hashlib.sha256(canonical_manifest_json.encode("utf-8")).hexdigest()
        assert mapping["strategy_template_id"] == f"stpl_{digest}"
        assert mapping["template_manifest_hash"] == f"sha256:{digest}"


def test_stg02_seed_generation_does_not_depend_on_strategy_catalog(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import trading_advisor_3000.product_plane.research.strategies.catalog as catalog_module

    def _fail_if_called() -> object:
        raise AssertionError("default_strategy_catalog must not be called by stg02 seed generation")

    monkeypatch.setattr(catalog_module, "default_strategy_catalog", _fail_if_called)
    report = materialize_strategy_template_seed_registry(registry_root=tmp_path)
    assert report["inventory"]["adapter_count"] == len(REQUIRED_STG02_ADAPTER_KEYS)


def test_stg02_repo_seed_precedence_keeps_single_canonical_template_row(tmp_path: Path) -> None:
    adapter = phase_stg02_family_adapters()[0]
    first = materialize_strategy_template_manifest(
        registry_root=tmp_path,
        family_manifest=adapter.family_manifest,
        template_manifest=adapter.template_manifest,
        created_at="2026-04-16T00:00:00Z",
    )
    repo_seed_manifest = replace(
        adapter.template_manifest,
        author_source="repo_seed",
        source_ref=f"repo_seed:tests/fixtures/{adapter.adapter_key}.yaml",
    )
    second = materialize_strategy_template_manifest(
        registry_root=tmp_path,
        family_manifest=adapter.family_manifest,
        template_manifest=repo_seed_manifest,
        created_at="2026-04-16T00:01:00Z",
    )
    assert first["strategy_template_id"] != second["strategy_template_id"]

    template_rows = _rows(tmp_path, "research_strategy_templates")
    identity_rows = [
        row
        for row in template_rows
        if str(row.get("family_key", "")) == adapter.template_manifest.family_key
        and str(row.get("template_key", "")) == adapter.template_manifest.template_key
        and str(row.get("template_version", "")) == adapter.template_manifest.template_version
    ]
    assert len(identity_rows) == 1
    canonical = identity_rows[0]
    assert str(canonical["author_source"]) == "repo_seed"
    assert str(canonical["source_ref"]) == repo_seed_manifest.source_ref
    assert str(canonical["strategy_template_id"]) == second["strategy_template_id"]

    module_rows = _rows(tmp_path, "research_strategy_template_modules")
    identity_module_rows = [
        row
        for row in module_rows
        if str(row.get("family_key", "")) == adapter.template_manifest.family_key
        and str(row.get("template_key", "")) == adapter.template_manifest.template_key
        and str(row.get("template_version", "")) == adapter.template_manifest.template_version
    ]
    assert len(identity_module_rows) == len(repo_seed_manifest.modules)
    assert {str(row["strategy_template_id"]) for row in identity_module_rows} == {
        second["strategy_template_id"]
    }

    # Subsequent automatic materialization must not displace a repository template.
    again = materialize_strategy_template_manifest(
        registry_root=tmp_path,
        family_manifest=adapter.family_manifest,
        template_manifest=adapter.template_manifest,
    )
    assert again["strategy_template_id"] == second["strategy_template_id"]
    with pytest.raises(ValueError, match="repo_seed"):
        materialize_strategy_template_seed_registry(registry_root=tmp_path)
    assert _rows(tmp_path, "research_strategy_templates") == template_rows


def test_strategy_space_preserves_locked_grid_identity_and_bounds() -> None:
    from trading_advisor_3000.product_plane.research.backtests.engine import (
        StrategyFamilySearchSpec,
        resolve_parameter_rows,
    )
    from trading_advisor_3000.product_plane.research.strategy_space import build_strategy_space

    selection = {
        "family_keys": ["ma_cross"],
        "template_ids": [],
        "exclude_template_manifest_hashes": [],
        "max_parameter_combinations": 2,
        "search_space_overrides": {"ma_cross": {"fast_window": [10], "slow_window": [20, 50]}},
    }
    config = {
        "strategy_space": selection,
        "backtest": {
            "param_batch_size": 500,
            "series_batch_size": 1,
            "backtest_timeframe": "15m",
            "fees_bps": 0.0,
            "slippage_bps": 0.0,
            "allow_short": True,
            "window_count": 1,
            "sizing_mode": "risk_per_trade",
            "risk_per_trade_pct": 0.01,
            "max_contracts": 1,
            "max_margin_fraction": 1.0,
            "commission_per_contract": 0.0,
            "slippage_ticks": 0.0,
        },
    }
    space = build_strategy_space(config)
    assert space.strategy_space_id == "sspace_15f869d7331f4c0d06dc6da6"
    (spec,) = space.search_specs
    assert isinstance(spec, StrategyFamilySearchSpec)
    assert resolve_parameter_rows(spec) == (
        {"fast_window": 10, "slow_window": 20},
        {"fast_window": 10, "slow_window": 50},
    )
    (template,) = (
        row
        for row in space.tables["research_strategy_templates"]
        if row["strategy_template_id"] in space.selected_template_ids
    )
    assert template["family_key"] == spec.family_key == "ma_cross"
    selection["max_parameter_combinations"] = 1
    with pytest.raises(ValueError, match="max_parameter_combinations"):
        build_strategy_space(config)
    selection["exclude_template_manifest_hashes"] = [template["template_manifest_hash"]]
    with pytest.raises(ValueError, match="0 templates"):
        build_strategy_space(config)


def test_strategy_space_resolves_all_supported_templates_without_expanding_grids() -> None:
    from trading_advisor_3000.product_plane.research.strategy_space import build_strategy_space

    mappings = compile_strategy_template_mappings()
    space = build_strategy_space(
        {
            "strategy_space": {
                "template_ids": [item.strategy_template_id for item in mappings],
                "optimizer": {"engine": "optuna", "n_trials": 1},
                "max_parameter_combinations": len(mappings),
            },
            "backtest": {
                "param_batch_size": 1,
                "series_batch_size": 1,
                "backtest_timeframe": "15m",
            },
        }
    )
    assert {spec.family_key for spec in space.search_specs} == set(REQUIRED_STG02_ADAPTER_KEYS)
    assert {
        row["strategy_template_id"] for row in space.tables["research_strategy_template_modules"]
    } == set(space.selected_template_ids)
