"""Recovery and isolation of a strategy campaign. No market data is needed."""

from contextlib import ExitStack
from pathlib import Path

import duckdb
import pytest

from trading_advisor_3000.product_plane.contracts.schema_validation import SchemaValidationError
from trading_advisor_3000.product_plane.research.backtests import store
from trading_advisor_3000.product_plane.research.campaign_config import load_campaign_file
from trading_advisor_3000.product_plane.research.jobs.strategy import Campaign, campaign_config
from trading_advisor_3000.product_plane.research.strategies.compiler_bridge import (
    build_strategy_tables,
)

SAMPLE = (
    Path(__file__).resolve().parents[3] / "product-plane/campaigns/duckdb_br_ng_15m.backtest.yaml"
)


def test_strategy_config_uses_no_materialization_paths():
    raw = load_campaign_file(config_path=SAMPLE)
    cfg = campaign_config({"campaign_config": raw})
    assert not set(cfg).intersection({"canonical_output_dir", "materialized_root", "runs_root"})
    with pytest.raises(SchemaValidationError):
        campaign_config({"campaign_config": dict(raw, target_stage="data_prep")})
    raw["execution"]["force_rematerialize"] = True
    with pytest.raises(ValueError, match="reuse-only"):
        campaign_config({"campaign_config": raw})


def test_operator_refuses_overwrite_or_output_in_production(tmp_path):
    production = tmp_path / "market release"
    production.mkdir()
    with ExitStack() as stack:
        options = dict(
            production=production, output=production / "output", campaign_config_path=SAMPLE
        )
        with pytest.raises(ValueError, match="outside"):
            Campaign(options, "job", stack)
        options["output"] = tmp_path / "new"
        Campaign(options, "job", stack)
        with pytest.raises(FileExistsError):
            Campaign(options, "job", stack)


@pytest.mark.parametrize("crash", [True, False])
def test_uncommitted_catalog_is_empty_on_error_or_teardown(tmp_path, crash):
    with ExitStack() as stack:
        db = stack.enter_context(store.transaction(tmp_path))
        store.write(db, "research_strategy_rankings", [{"ranking_id": "A", "score_total": 0.5}])
        if crash:
            with pytest.raises(duckdb.ConstraintException):
                db.execute("INSERT INTO research_strategy_rankings FROM research_strategy_rankings")
    with duckdb.connect(str(tmp_path / "research.duckdb"), read_only=True) as db:
        assert db.execute("show tables").fetchall() == []


def test_declared_columns_survive_empty_tables_and_nulls(tmp_path):
    with store.transaction(tmp_path) as db:
        store.write(db, "research_trade_records", [])
        store.write(db, "research_strategy_rankings", [{"ranking_id": "A", "score_total": None}])
        db.commit()
    with duckdb.connect(str(tmp_path / "research.duckdb"), read_only=True) as db:
        assert (
            str(db.sql("from research_trade_records select entry_ts").types[0])
            == "TIMESTAMP WITH TIME ZONE"
        )
        assert db.sql("select score_total from research_strategy_rankings").fetchall() == [(None,)]
    with pytest.raises(FileExistsError), store.transaction(tmp_path):
        pass


def test_campaign_registry_preserves_typed_indicator_lists(tmp_path):
    tables = build_strategy_tables()
    with store.transaction(tmp_path) as db:
        for name, rows in tables.items():
            store.write(db, name, rows)
        db.commit()
    with duckdb.connect(str(tmp_path / "research.duckdb"), read_only=True) as db:
        actual = db.sql(
            "select strategy_template_id, required_indicator_columns "
            "from research_strategy_templates"
        )
        assert str(actual.types[1]) == "VARCHAR[]"
        expected = {
            row["strategy_template_id"]: row["required_indicator_columns"]
            for row in tables["research_strategy_templates"]
        }
        assert expected and dict(actual.fetchall()) == expected
