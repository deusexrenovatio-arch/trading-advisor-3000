"""One Dagster job, one market selection and one DuckDB publication transaction."""

from __future__ import annotations

import json
import re
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter

from dagster import (
    AssetMaterialization,
    Field,
    In,
    Nothing,
    Out,
    Permissive,
    config_mapping,
    op,
    resource,
)

from ..campaign_config import (
    build_config_fingerprint,
    load_campaign_file,
    normalize_campaign_config,
)


def _receipt(path, value):
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), "utf-8")
    pending.replace(path)


def campaign_config(options):
    raw = options.get("campaign_config")
    path = options.get("campaign_config_path")
    if (raw is None) == (path is None):
        raise ValueError("specify one campaign configuration")
    if path is not None:
        raw = load_campaign_file(config_path=Path(path))
    cfg = normalize_campaign_config(repo_root=Path(__file__).resolve().parents[5], raw=raw)
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", cfg["campaign_name"]):
        raise ValueError("invalid campaign name")
    if cfg["target_stage"] != "backtest" or cfg["execution"]["force_rematerialize"]:
        raise ValueError("only a reuse-only historical backtest is supported")
    if len(cfg["dataset"]["instrument_ids"]) != 1:
        cfg["backtest"]["series_batch_size"] = 1
    # Paths in the shared v1 input describe the separate preparation job.
    for field in ("materialized_root", "canonical_output_dir", "runs_root"):
        cfg.pop(field, None)
    cfg["execution"] = {
        "force_rematerialize": False,
        "raise_on_error": cfg["execution"]["raise_on_error"],
    }
    return cfg


def engine_config(backtest):
    from ..backtests import BacktestEngineConfig

    fields = {k: v for k, v in backtest.items() if k in BacktestEngineConfig.__dataclass_fields__}
    for key in ("max_contracts", "max_margin_fraction"):
        if fields.get(key) == 0:
            fields[key] = None
    return BacktestEngineConfig(**fields)


class Campaign:
    def __init__(self, options, run_id, stack):
        self.stack = stack
        self.production = Path(options["production"]).resolve(strict=True)
        self.root = Path(options["output"]).resolve()
        if self.root.is_relative_to(self.production):
            raise ValueError("campaign output must be outside the production release")
        self.cfg = campaign_config(options)
        self.run = self.root / "runs" / self.cfg["campaign_name"] / "run"
        self.root.mkdir(parents=True, exist_ok=False)
        self.run.mkdir(parents=True)
        self.committed = False
        self.started = perf_counter()
        fingerprint = build_config_fingerprint(self.cfg)
        self.info = dict(
            campaign_id="campaign_" + fingerprint,
            campaign_run_id="crun_" + run_id.replace("-", ""),
            campaign_name=self.cfg["campaign_name"],
            run_id="run",
            config_fingerprint=fingerprint,
            target_stage="backtest",
            dagster_job_name="research_backtest_job",
            dagster_run_id=run_id,
            dataset_version=self.cfg["dataset"]["dataset_version"],
        )
        self.assets = []
        self.status("running")

    def status(self, value):
        _receipt(
            self.run / "status.json",
            dict(status=value, run_id="run", campaign_name=self.cfg["campaign_name"]),
        )

    def event(self, context):
        key = context.op_handle.name
        context.log_event(AssetMaterialization(asset_key=key))
        self.assets.append(key)

    def start(self):
        from ..backtests import store
        from ..market import Market
        from ..strategy_admission import admit

        self.inputs = self.stack.enter_context(ExitStack())
        self.market = self.inputs.enter_context(Market(self.production))
        self.info["publication"] = self.market.identity
        self.counts = admit(self.market, self.cfg)
        _receipt(
            self.run / "campaign.lock.json",
            dict(self.info, campaign=self.cfg, reuse_existing_materialization=True),
        )
        self.db = self.stack.enter_context(store.transaction(self.root))

    def finish(self):
        from ..backtests import store

        self.info.update(
            status="success",
            executed_steps=["strategy_registry_refresh", "backtest", "ranking"],
            reused_steps=["research_data_prep"],
            durations={"total_seconds": round(perf_counter() - self.started, 6)},
            result_digest=store.digest(self.db),
            input_rows_by_table=self.counts,
            database="research.duckdb",
            schema="research_duckdb_campaign.v1",
        )
        self.info["rows_by_table"] = store.publish(self.db, self.info, self.cfg)
        self.market.check_current()
        self.inputs.close()
        self.db.commit()
        self.committed = True

    def close(self):
        if not self.committed:
            self.info.update(
                status="failed", error={"stage": len(self.assets) + 1}, rows_by_table={}
            )
            self.info.pop("result_digest", None)
        _receipt(self.run / "run-summary.json", self.info)
        _receipt(
            self.root / "dagster.json",
            dict(
                dagster_run_id=self.info["dagster_run_id"],
                assets=self.assets,
                selection=self.info.get("publication", {}),
            ),
        )
        self.status(self.info["status"])


_SCHEMA = {
    "production": str,
    "output": str,
    "campaign_config": Field(Permissive(), is_required=False),
    "campaign_config_path": Field(str, is_required=False),
}


@config_mapping(config_schema=_SCHEMA)
def campaign_request(config):
    return {"resources": {"session": {"config": config}}}


@resource(config_schema=_SCHEMA)
def session(context):
    with ExitStack() as stack:
        state = Campaign(context.resource_config, context.run.run_id, stack)
        stack.callback(state.close)
        yield state


_STEP = {"required_resource_keys": {"session"}, "out": Out(Nothing)}
_AFTER = {**_STEP, "ins": {"after": In(Nothing)}}


@op(**_STEP)
def research_backtest_context(context):
    state = context.resources.session
    state.start()
    state.event(context)
