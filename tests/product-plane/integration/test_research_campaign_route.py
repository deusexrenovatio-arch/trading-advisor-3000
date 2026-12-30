from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from dagster import validate_run_config

from trading_advisor_3000.dagster_defs import (
    RESEARCH_BACKTEST_JOB_NAME,
    RESEARCH_DATA_PREP_JOB_NAME,
    build_product_plane_definitions,
    build_research_campaign_run_config,
)
from trading_advisor_3000.product_plane.research.campaign_config import load_campaign_file
from trading_advisor_3000.product_plane.research.jobs.strategy import campaign_config

ROOT = Path(__file__).resolve().parents[3]
CAMPAIGN = Path("product-plane/campaigns/duckdb_br_ng_15m.backtest.yaml")
RUNBOOKS = ROOT / "docs" / "runbooks" / "app"


def test_run_campaign_module_is_removed_operator_route() -> None:
    assert (
        importlib.util.find_spec("trading_advisor_3000.product_plane.research.jobs.run_campaign")
        is None
    )


def test_dagster_backtest_maps_path_and_inline_campaign_to_one_session(tmp_path: Path) -> None:
    repository = build_product_plane_definitions().get_repository_def()
    prep = repository.get_job(RESEARCH_DATA_PREP_JOB_NAME)
    job = repository.get_job(RESEARCH_BACKTEST_JOB_NAME)
    assert "research_campaign_context" in prep.graph.node_dict
    assert "research_datasets" in prep.graph.node_dict
    assert set(job.graph.node_dict) == {
        "research_campaign_context",
        "research_strategy_registry",
        "research_backtest_batches",
        "research_strategy_rankings",
        "research_strategy_evaluation_profiles",
        "research_campaign_backtest_summary",
    }

    production = tmp_path / "production"
    output = tmp_path / "isolated"
    raw = load_campaign_file(config_path=ROOT / CAMPAIGN)
    configs = []
    for source in ({"campaign_config_path": CAMPAIGN}, {"campaign_config": raw}):
        request = build_research_campaign_run_config(
            dagster_job_name=job.name,
            repo_root=ROOT,
            production=production,
            output=output,
            **source,
        )
        assert request["production"] == str(production.resolve())
        assert request["output"] == str(output.resolve())
        if "campaign_config_path" in source:
            assert request["campaign_config_path"] == str((ROOT / CAMPAIGN).resolve())
        session = validate_run_config(job, request)["resources"]["session"]["config"]
        assert session == request
        configs.append(campaign_config(session))

    path_config, inline_config = configs
    assert path_config == inline_config
    assert path_config["target_stage"] == "backtest"
    assert path_config["execution"]["force_rematerialize"] is False
    assert path_config["dataset"]["instrument_ids"] == ["FUT_BR", "FUT_NG"]
    assert {"materialized_root", "canonical_output_dir", "runs_root"}.isdisjoint(path_config)
    assert not output.exists()


@pytest.mark.parametrize("missing", ["production", "output"])
def test_backtest_requires_both_locations(tmp_path: Path, missing: str) -> None:
    locations = {"production": tmp_path / "production", "output": tmp_path / "isolated"}
    del locations[missing]
    with pytest.raises(ValueError, match="requires production and output"):
        build_research_campaign_run_config(
            dagster_job_name=RESEARCH_BACKTEST_JOB_NAME,
            campaign_config_path=CAMPAIGN,
            repo_root=ROOT,
            **locations,
        )


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({}, "exactly one campaign_config"),
        ({"campaign_config": {}, "campaign_config_path": CAMPAIGN}, "exactly one campaign_config"),
        ({"campaign_config_path": CAMPAIGN, "operation": "rebuild"}, "cannot request data"),
        ({"campaign_config_path": CAMPAIGN, "run_id": "external"}, "owns its run"),
    ],
)
def test_backtest_rejects_ambiguous_or_preparation_requests(
    tmp_path: Path, options: dict, error: str
) -> None:
    with pytest.raises(ValueError, match=error):
        build_research_campaign_run_config(
            dagster_job_name=RESEARCH_BACKTEST_JOB_NAME,
            production=tmp_path / "production",
            output=tmp_path / "isolated",
            **options,
        )


def test_backtest_disallows_forced_refresh() -> None:
    raw = load_campaign_file(config_path=ROOT / CAMPAIGN)
    raw["execution"]["force_rematerialize"] = True
    with pytest.raises(ValueError, match="reuse-only historical backtest"):
        campaign_config({"campaign_config": raw})


def test_research_runbooks_publish_dagster_job_route() -> None:
    old_command = "python -m trading_advisor_3000.product_plane.research.jobs.run_campaign"
    route = (RUNBOOKS / "research-campaign-route.md").read_text(encoding="utf-8")
    operations = (RUNBOOKS / "research-plane-operations.md").read_text(encoding="utf-8")
    assert "research_campaign_context" in route
    for text in (route, operations):
        assert old_command not in text
        assert RESEARCH_DATA_PREP_JOB_NAME in text
        assert RESEARCH_BACKTEST_JOB_NAME in text
        assert "dagster_backtest.py" in text
        assert "verify_campaign.py" in text
        assert "research.duckdb" in text
