from __future__ import annotations

import hashlib
from dataclasses import dataclass, replace
from typing import Any

from trading_advisor_3000.product_plane.research.backtests.engine import (
    StrategyFamilySearchSpec,
    resolve_parameter_rows,
    strategy_spec_to_search_spec,
)
from trading_advisor_3000.product_plane.research.strategies.compiler_bridge import (
    build_strategy_tables,
)
from trading_advisor_3000.product_plane.research.strategies.families import (
    phase_stg02_family_adapters,
)
from trading_advisor_3000.product_plane.research.strategies.manifests import canonical_manifest_json


@dataclass(frozen=True)
class PreparedStrategySpace:
    strategy_space_id: str
    selected_template_ids: tuple[str, ...]
    search_specs: tuple[StrategyFamilySearchSpec, ...]
    tables: dict[str, list[dict[str, object]]]


def build_strategy_space_id(config: dict[str, Any], selected_template_ids: tuple[str, ...]) -> str:
    # The locked policy identifies the space before expansion of any parameter grid.
    execution_policy = dict(config["backtest"])
    backtest_policy = {
        "combination_count": execution_policy.pop("combination_count", 1),
        "param_batch_size": execution_policy.pop("param_batch_size"),
        "series_batch_size": execution_policy.pop("series_batch_size"),
        "backtest_timeframe": execution_policy.pop("backtest_timeframe"),
    }
    payload = {
        "selected_template_ids": sorted(selected_template_ids),
        "strategy_space": config["strategy_space"],
        "backtest_policy": backtest_policy,
        "execution_policy": execution_policy,
    }
    canonical = canonical_manifest_json(payload)
    return "sspace_" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def _selected_template_rows(
    *,
    template_rows: list[dict[str, object]],
    strategy_space: dict[str, Any],
) -> list[dict[str, object]]:
    family_keys = {str(item) for item in strategy_space.get("family_keys", [])}
    template_ids = {str(item) for item in strategy_space.get("template_ids", [])}
    excluded_hashes = {
        str(item) for item in strategy_space.get("exclude_template_manifest_hashes", [])
    }
    if not family_keys and not template_ids:
        raise ValueError(
            "strategy_space must select at least one family_keys or template_ids entry"
        )

    selected = [
        row
        for row in template_rows
        if str(row.get("family_key", "")) in family_keys
        or str(row.get("strategy_template_id", "")) in template_ids
        if str(row.get("template_manifest_hash", "")) not in excluded_hashes
    ]
    if not selected:
        raise ValueError("strategy_space selection resolved to 0 templates")
    return sorted(
        selected,
        key=lambda row: (str(row.get("family_key", "")), str(row.get("strategy_template_id", ""))),
    )


def _override_keys(*, template_row: dict[str, object], version_label: str) -> tuple[str, ...]:
    template_key = str(template_row.get("template_key", ""))
    template_version = str(template_row.get("template_version", ""))
    return (
        str(template_row.get("family_key", "")),
        version_label,
        template_key,
        f"{template_key}:{template_version}",
        str(template_row.get("strategy_template_id", "")),
    )


def _effective_search_space(
    *,
    template_row: dict[str, object],
    strategy_space: dict[str, Any],
    spec: StrategyFamilySearchSpec,
) -> dict[str, tuple[object, ...]]:
    effective = dict(spec.parameter_space)
    overrides = strategy_space.get("search_space_overrides", {})
    for selector_key in _override_keys(
        template_row=template_row, version_label=spec.strategy_version_label
    ):
        override_payload = overrides.get(selector_key)
        if not isinstance(override_payload, dict):
            continue
        for name, values in override_payload.items():
            if isinstance(values, list):
                effective[str(name)] = tuple(values)
            else:
                effective[str(name)] = (values,)
    return effective


def build_strategy_space(config: dict[str, Any]) -> PreparedStrategySpace:
    """Compile the normalized campaign in memory before publishing any run tables."""
    strategy_space = config["strategy_space"]
    retired_fields = sorted(
        field
        for field in (
            "include_instance_ids",
            "exclude_manifest_hashes",
            "materialize_instances",
            "max_instance_count",
        )
        if field in strategy_space
    )
    if retired_fields:
        raise ValueError(
            "strategy_space uses retired per-instance fields; "
            "use family/template search fields instead: " + ", ".join(retired_fields)
        )
    adapters = phase_stg02_family_adapters()
    tables = build_strategy_tables(adapters=adapters)
    selected_template_rows = _selected_template_rows(
        template_rows=tables["research_strategy_templates"], strategy_space=strategy_space
    )
    specs_by_family = {
        adapter.family_manifest.family_key: adapter.strategy_spec for adapter in adapters
    }
    max_parameter_combinations = int(strategy_space.get("max_parameter_combinations", 0) or 0)
    if max_parameter_combinations <= 0:
        raise ValueError("strategy_space.max_parameter_combinations must be positive")
    optimizer = strategy_space.get("optimizer", {})
    if not isinstance(optimizer, dict):
        raise ValueError("strategy_space.optimizer must be an object")
    optimizer_engine = optimizer.get("engine", "grid")
    if optimizer_engine not in ("grid", "optuna"):
        raise ValueError(f"unknown optimizer engine: {optimizer_engine}")

    prospective_count = 0
    search_specs: list[StrategyFamilySearchSpec] = []
    for template_row in selected_template_rows:
        strategy_spec = specs_by_family[str(template_row["family_key"])]
        base_spec = strategy_spec_to_search_spec(
            strategy_spec,
            template_key=str(template_row["template_key"]),
            max_parameter_combinations=max_parameter_combinations,
        )
        effective_search_space = _effective_search_space(
            template_row=template_row,
            strategy_space=strategy_space,
            spec=base_spec,
        )
        search_spec = replace(base_spec, parameter_space=effective_search_space)
        if optimizer_engine == "optuna":
            prospective_count += int(optimizer["n_trials"])
        else:
            prospective_count += len(resolve_parameter_rows(search_spec))
        search_specs.append(search_spec)

    if prospective_count > max_parameter_combinations:
        raise ValueError(
            "strategy_space.max_parameter_combinations exceeded by family search parameter table: "
            f"{prospective_count} > {max_parameter_combinations}"
        )
    selected_template_ids = tuple(
        sorted(str(row["strategy_template_id"]) for row in selected_template_rows)
    )
    return PreparedStrategySpace(
        strategy_space_id=build_strategy_space_id(config, selected_template_ids),
        selected_template_ids=selected_template_ids,
        search_specs=tuple(search_specs),
        tables=tables,
    )
