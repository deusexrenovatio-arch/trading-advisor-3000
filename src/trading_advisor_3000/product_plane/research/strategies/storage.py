from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

from .manifests import (
    StrategyFamilyManifest,
    StrategyInstanceManifest,
    StrategyTemplateManifest,
    build_strategy_family_id,
    build_strategy_instance_identity,
    build_strategy_template_identity,
    canonical_manifest_json,
)

if TYPE_CHECKING:
    import duckdb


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


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def build_strategy_template_rows(
    *,
    family_manifest: StrategyFamilyManifest,
    template_manifest: StrategyTemplateManifest,
    created_at: str | None = None,
) -> dict[str, list[dict[str, object]]]:
    if template_manifest.family_key != family_manifest.family_key:
        raise ValueError("template_manifest.family_key must match family_manifest.family_key")
    created_at = created_at or _utc_now_iso()
    family_id = build_strategy_family_id(
        family_key=family_manifest.family_key,
        family_version=family_manifest.family_version,
        hypothesis_family=family_manifest.hypothesis_family,
    )
    family_row = {
        "family_id": family_id,
        **family_manifest.to_manifest_dict(),
        "created_at": created_at,
    }
    identity = build_strategy_template_identity(template_manifest)
    search_space = template_manifest.search_space
    template_row = {
        "strategy_template_id": identity.strategy_template_id,
        "family_id": family_id,
        "family_key": template_manifest.family_key,
        "template_key": template_manifest.template_key,
        "template_version": template_manifest.template_version,
        "title": template_manifest.title,
        "description": template_manifest.description,
        "market": template_manifest.market,
        "venue": template_manifest.venue,
        "instrument_type": template_manifest.instrument_type,
        "universe_id": template_manifest.universe_id,
        "direction_mode": template_manifest.direction_mode,
        "regime_tf": template_manifest.regime_tf,
        "signal_tf": template_manifest.signal_tf,
        "trigger_tf": template_manifest.trigger_tf,
        "execution_tf": template_manifest.execution_tf,
        "bar_type": template_manifest.bar_type,
        "closed_bars_only": template_manifest.closed_bars_only,
        "execution_mode": template_manifest.execution_mode,
        "required_indicator_columns": list(template_manifest.required_indicator_columns),
        "search_space_json": (
            json.dumps(dict(search_space), ensure_ascii=False, sort_keys=True, allow_nan=False)
            if search_space is not None
            else None
        ),
        "template_manifest_json": identity.canonical_manifest_json,
        "template_manifest_hash": identity.template_manifest_hash,
        "author_source": template_manifest.author_source,
        "source_ref": template_manifest.source_ref,
        "status": template_manifest.status,
        "created_at": created_at,
        "deprecated_at": None,
    }
    module_rows = [
        {
            "strategy_template_id": identity.strategy_template_id,
            "family_key": template_manifest.family_key,
            "template_key": template_manifest.template_key,
            "template_version": template_manifest.template_version,
            "module_role": module.role,
            "module_alias": module.alias,
            "module_key": module.module_key,
            "module_version": module.module_version,
            "timeframe_scope": module.timeframe_scope,
            "order_index": module.order_index,
            "enabled": module.enabled,
            "params_json": canonical_manifest_json(dict(module.params)),
            "search_space_json": (
                None
                if module.search_space is None
                else canonical_manifest_json(dict(module.search_space))
            ),
            "created_at": created_at,
        }
        for module in template_manifest.modules
    ]
    return {
        "research_strategy_families": [family_row],
        "research_strategy_templates": [template_row],
        "research_strategy_template_modules": module_rows,
    }


@contextmanager
def _registry_transaction(registry_root: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    import duckdb

    registry_root.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(registry_root / "strategy_registry.duckdb")) as db:
        db.begin()
        for table, spec in phase_stg01_strategy_store_contract().items():
            columns = [f"{name} {kind}" for name, kind in spec["columns"].items()]
            ddl = ", ".join([*columns, *spec["constraints"]])
            db.execute(f"CREATE TABLE IF NOT EXISTS {table} ({ddl})")
        yield db
        db.commit()


def _insert_rows(db: duckdb.DuckDBPyConnection, tables: dict[str, list[dict[str, object]]]) -> None:
    contract = phase_stg01_strategy_store_contract()
    for table, rows in tables.items():
        if rows:
            columns = tuple(contract[table]["columns"])
            parameters = ", ".join("?" for _ in columns)
            db.executemany(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({parameters})",
                [[row[key] for key in columns] for row in rows],
            )


_TEMPLATE_MATCH = "family_key = ? AND template_key = ? AND template_version = ?"


def _template_key(row: dict[str, object]) -> list[object]:
    return [row["family_key"], row["template_key"], row["template_version"]]


def publish_strategy_seed(
    registry_root: Path, tables: dict[str, list[dict[str, object]]]
) -> tuple[Path, dict[str, int]]:
    """Publish the complete supported inventory atomically, retaining unrelated live templates."""
    families = tables["research_strategy_families"]
    keys = [_template_key(template) for template in tables["research_strategy_templates"]]
    active = [row["family_key"] for row in families]
    with _registry_transaction(registry_root) as db:
        existing = db.execute(
            "SELECT family_key, template_key, template_version "
            "FROM research_strategy_templates WHERE author_source = 'repo_seed'"
        ).fetchall()
        if any(list(key) in keys for key in existing):
            raise ValueError("strategy compiler cannot replace a canonical repo_seed template")
        seed_tables = (
            "research_strategy_families",
            "research_strategy_templates",
            "research_strategy_template_modules",
        )
        for table in seed_tables:
            db.execute(f"DELETE FROM {table} WHERE family_key NOT IN (SELECT unnest(?))", [active])
        db.executemany(
            "DELETE FROM research_strategy_families WHERE family_id = ?",
            [[row["family_id"]] for row in families],
        )
        for table in ("research_strategy_templates", "research_strategy_template_modules"):
            db.executemany(f"DELETE FROM {table} WHERE {_TEMPLATE_MATCH}", keys)
        _insert_rows(db, tables)
        counts = {
            name: db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] for name in seed_tables
        }
    return registry_root / "strategy_registry.duckdb", counts


def materialize_strategy_template_manifest(
    *,
    registry_root: Path,
    family_manifest: StrategyFamilyManifest,
    template_manifest: StrategyTemplateManifest,
    created_at: str | None = None,
) -> dict[str, object]:
    tables = build_strategy_template_rows(
        family_manifest=family_manifest, template_manifest=template_manifest, created_at=created_at
    )
    template = tables["research_strategy_templates"][0]
    key = _template_key(template)
    with _registry_transaction(registry_root) as db:
        existing = db.execute(
            "SELECT * FROM research_strategy_templates "
            f"WHERE {_TEMPLATE_MATCH} AND author_source = 'repo_seed'",
            key,
        ).fetchone()
        if existing and template["author_source"] != "repo_seed":
            template = dict(zip([col[0] for col in db.description], existing, strict=True))
        else:
            db.execute(
                "DELETE FROM research_strategy_families WHERE family_id = ?",
                [template["family_id"]],
            )
            db.execute(f"DELETE FROM research_strategy_templates WHERE {_TEMPLATE_MATCH}", key)
            db.execute(
                f"DELETE FROM research_strategy_template_modules WHERE {_TEMPLATE_MATCH}", key
            )
            _insert_rows(db, tables)
        count = db.execute(
            f"SELECT count(*) FROM research_strategy_template_modules WHERE {_TEMPLATE_MATCH}", key
        ).fetchone()[0]
    return {
        "family_id": template["family_id"],
        "strategy_template_id": template["strategy_template_id"],
        "template_manifest_hash": template["template_manifest_hash"],
        "template_manifest_json": template["template_manifest_json"],
        "template_module_count": count,
        "database": (registry_root / "strategy_registry.duckdb").as_posix(),
    }


def materialize_strategy_instance_manifest(
    *,
    registry_root: Path,
    instance_manifest: StrategyInstanceManifest,
    created_at: str | None = None,
) -> dict[str, object]:
    created_at = created_at or _utc_now_iso()
    identity = build_strategy_instance_identity(instance_manifest)
    strategy_instance_id = identity.strategy_instance_id
    instance_row = {
        "strategy_instance_id": strategy_instance_id,
        "strategy_template_id": instance_manifest.strategy_template_id,
        "family_id": instance_manifest.family_id,
        "family_key": instance_manifest.family_key,
        "template_key": instance_manifest.template_key,
        "template_version": instance_manifest.template_version,
        "market": instance_manifest.market,
        "venue": instance_manifest.venue,
        "instrument_type": instance_manifest.instrument_type,
        "universe_id": instance_manifest.universe_id,
        "direction_mode": instance_manifest.direction_mode,
        "regime_tf": instance_manifest.regime_tf,
        "signal_tf": instance_manifest.signal_tf,
        "trigger_tf": instance_manifest.trigger_tf,
        "execution_tf": instance_manifest.execution_tf,
        "bar_type": instance_manifest.bar_type,
        "closed_bars_only": instance_manifest.closed_bars_only,
        "execution_mode": instance_manifest.execution_mode,
        "parameter_values_json": canonical_manifest_json(dict(instance_manifest.parameter_values)),
        "risk_policy_json": canonical_manifest_json(dict(instance_manifest.risk_policy)),
        "required_indicator_columns": list(instance_manifest.required_indicator_columns),
        "instance_manifest_json": identity.canonical_manifest_json,
        "manifest_hash": identity.manifest_hash,
        "generated_by_campaign_id": instance_manifest.generated_by_campaign_id,
        "generated_by_campaign_run_id": instance_manifest.generated_by_campaign_run_id,
        "status": instance_manifest.status,
        "created_at": created_at,
    }
    instance_module_rows = [
        {
            "strategy_instance_id": strategy_instance_id,
            "family_key": instance_manifest.family_key,
            "module_role": module.role,
            "module_alias": module.alias,
            "module_key": module.module_key,
            "module_version": module.module_version,
            "timeframe_scope": module.timeframe_scope,
            "resolved_params_json": canonical_manifest_json(dict(module.resolved_params)),
            "derived_indicator_refs": list(module.derived_indicator_refs),
            "created_at": created_at,
        }
        for module in instance_manifest.resolved_modules
    ]
    with _registry_transaction(registry_root) as db:
        db.execute(
            "DELETE FROM research_strategy_instances WHERE strategy_instance_id = ?",
            [strategy_instance_id],
        )
        db.execute(
            "DELETE FROM research_strategy_instance_modules WHERE strategy_instance_id = ?",
            [strategy_instance_id],
        )
        _insert_rows(
            db,
            {
                "research_strategy_instances": [instance_row],
                "research_strategy_instance_modules": instance_module_rows,
            },
        )
    return {
        "strategy_instance_id": strategy_instance_id,
        "manifest_hash": identity.manifest_hash,
        "instance_manifest_json": identity.canonical_manifest_json,
        "instance_module_count": len(instance_module_rows),
        "database": (registry_root / "strategy_registry.duckdb").as_posix(),
    }


def load_strategy_instance_graph(
    *, registry_root: Path, strategy_instance_id: str
) -> dict[str, object]:
    import duckdb

    path = registry_root / "strategy_registry.duckdb"
    if not path.is_file():
        raise KeyError(f"strategy_instance_id not found: {strategy_instance_id}")
    with duckdb.connect(str(path), read_only=True) as db:
        instance = db.execute(
            "SELECT manifest_hash, instance_manifest_json FROM research_strategy_instances "
            "WHERE strategy_instance_id = ?",
            [strategy_instance_id],
        ).fetchone()
        if instance is None:
            raise KeyError(f"strategy_instance_id not found: {strategy_instance_id}")
        cursor = db.execute(
            "SELECT * FROM research_strategy_instance_modules WHERE strategy_instance_id = ? "
            "ORDER BY module_role, module_alias, module_key, module_version",
            [strategy_instance_id],
        )
        names = [col[0] for col in cursor.description]
        modules = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    return {
        "strategy_instance_id": strategy_instance_id,
        "manifest_hash": instance[0],
        "instance_manifest": json.loads(instance[1]),
        "module_graph": modules,
    }
