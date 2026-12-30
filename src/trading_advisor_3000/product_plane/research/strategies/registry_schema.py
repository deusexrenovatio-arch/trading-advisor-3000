"""Typed tables for the campaign-owned DuckDB registry."""

from typing import TypedDict


class StrategyTable(TypedDict):
    format: str
    columns: dict[str, str]
    constraints: list[str]


def phase_stg01_strategy_store_contract() -> dict[str, StrategyTable]:
    return {
        "research_strategy_families": {
            "format": "duckdb",
            "constraints": ["unique(family_id)"],
            "columns": {
                "family_id": "string",
                "family_key": "string",
                "family_version": "string",
                "hypothesis_family": "string",
                "description": "string",
                "default_direction_mode": "string",
                "allowed_execution_modes": "varchar[]",
                "allowed_markets": "varchar[]",
                "allowed_instrument_types": "varchar[]",
                "allowed_signal_tfs": "varchar[]",
                "module_builder_key": "string",
                "source_ref": "string",
                "status": "string",
                "created_at": "timestamptz",
            },
        },
        "research_strategy_templates": {
            "format": "duckdb",
            "constraints": [
                "unique(template_manifest_hash)",
                "unique(family_key, template_key, template_version)",
            ],
            "columns": {
                "strategy_template_id": "string",
                "family_id": "string",
                "family_key": "string",
                "template_key": "string",
                "template_version": "string",
                "title": "string",
                "description": "string",
                "market": "string",
                "venue": "string",
                "instrument_type": "string",
                "universe_id": "string",
                "direction_mode": "string",
                "regime_tf": "string",
                "signal_tf": "string",
                "trigger_tf": "string",
                "execution_tf": "string",
                "bar_type": "string",
                "closed_bars_only": "bool",
                "execution_mode": "string",
                "required_indicator_columns": "varchar[]",
                "search_space_json": "json",
                "template_manifest_json": "string",
                "template_manifest_hash": "string",
                "author_source": "string",
                "source_ref": "string",
                "status": "string",
                "created_at": "timestamptz",
                "deprecated_at": "timestamptz",
            },
        },
        "research_strategy_template_modules": {
            "format": "duckdb",
            "constraints": ["unique(strategy_template_id, module_alias, module_role, order_index)"],
            "columns": {
                "strategy_template_id": "string",
                "family_key": "string",
                "template_key": "string",
                "template_version": "string",
                "module_role": "string",
                "module_alias": "string",
                "module_key": "string",
                "module_version": "string",
                "timeframe_scope": "string",
                "order_index": "int",
                "enabled": "bool",
                "params_json": "json",
                "search_space_json": "json",
                "created_at": "timestamptz",
            },
        },
        "research_strategy_instances": {
            "format": "duckdb",
            "constraints": ["unique(manifest_hash)"],
            "columns": {
                "strategy_instance_id": "string",
                "strategy_template_id": "string",
                "family_id": "string",
                "family_key": "string",
                "template_key": "string",
                "template_version": "string",
                "market": "string",
                "venue": "string",
                "instrument_type": "string",
                "universe_id": "string",
                "direction_mode": "string",
                "regime_tf": "string",
                "signal_tf": "string",
                "trigger_tf": "string",
                "execution_tf": "string",
                "bar_type": "string",
                "closed_bars_only": "bool",
                "execution_mode": "string",
                "parameter_values_json": "json",
                "risk_policy_json": "json",
                "required_indicator_columns": "varchar[]",
                "instance_manifest_json": "string",
                "manifest_hash": "string",
                "generated_by_campaign_id": "string",
                "generated_by_campaign_run_id": "string",
                "status": "string",
                "created_at": "timestamptz",
            },
        },
        "research_strategy_instance_modules": {
            "format": "duckdb",
            "constraints": [
                "unique(strategy_instance_id, module_alias, module_role, "
                "module_key, module_version)"
            ],
            "columns": {
                "strategy_instance_id": "string",
                "family_key": "string",
                "module_role": "string",
                "module_alias": "string",
                "module_key": "string",
                "module_version": "string",
                "timeframe_scope": "string",
                "resolved_params_json": "json",
                "derived_indicator_refs": "varchar[]",
                "created_at": "timestamptz",
            },
        },
    }
