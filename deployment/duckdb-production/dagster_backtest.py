"""Run a native historical Dagster campaign from the checked-out strategy sources."""

import argparse
import json
import os
import sys
from pathlib import Path


def run(args):
    root = args.output.resolve()
    if args.duckdb:
        sys.path.insert(0, str(args.duckdb.resolve(strict=True)))
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
    import duckdb

    if duckdb.__version__ != "2.0.0" or (
        args.duckdb and not Path(duckdb.__file__).resolve().is_relative_to(args.duckdb.resolve())
    ):
        raise RuntimeError("expected DuckDB 2.0.0")
    os.environ.setdefault("NUMBA_NUM_THREADS", "2")
    from trading_advisor_3000.product_plane.research.jobs.strategy import research_backtest_job

    result = research_backtest_job.execute_in_process(
        run_config=dict(
            production=str(args.production.resolve(strict=True)),
            output=str(root),
            campaign_config_path=str(args.campaign.resolve(strict=True)),
        ),
        raise_on_error=False,
    )
    if not result.success:
        raise RuntimeError(f"failed Dagster backtest {result.run_id}")
    receipt = json.loads((root / "dagster.json").read_bytes())
    events = [
        event.asset_key.to_user_string() for event in result.get_asset_materialization_events()
    ]
    if (
        result.run_id != receipt["dagster_run_id"]
        or events != receipt["assets"]
        or len(events) != 6
    ):
        raise RuntimeError("Dagster receipt does not match the materialization events")
    print(root / "research.duckdb")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("production", "campaign", "output", "duckdb"):
        parser.add_argument("--" + key, type=Path, required=key != "duckdb")
    run(parser.parse_args())
