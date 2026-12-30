"""Admit an already-normalized campaign against one published DuckDB market."""

from __future__ import annotations

import json
from itertools import product

import duckdb

from .market import Market

INPUTS = (
    "continuous_front_bars",
    "continuous_front_roll_events",
    "continuous_front_adjustment_ladder",
    "continuous_front_qc_report",
    "research_datasets",
    "research_instrument_tree",
    "research_bar_views",
    "research_indicator_frames",
    "research_derived_indicator_frames",
)
_SCOPE = "dataset_version=$dataset AND contour_id='pit_active_front'"


def _dataset(db, data):
    columns = (
        "dataset_name",
        "universe_id",
        "series_mode",
        "base_timeframe",
        "warmup_bars",
        "split_method",
        "start_ts",
        "end_ts",
    )
    rows = db.execute(
        f"""SELECT {",".join(columns)}, continuous_front_policy, timeframes_json
            FROM research_datasets WHERE {_SCOPE} LIMIT 2""",
        {"dataset": data["dataset_version"]},
    ).fetchall()
    if len(rows) != 1:
        raise ValueError("expected one published dataset manifest")
    *values, policy, frames = rows[0]
    for key, value in zip(columns, values, strict=True):
        if value != data[key]:
            raise ValueError(f"published dataset mismatch: {key}")
    if json.loads(policy) != data["continuous_front_policy"]:
        raise ValueError("published continuous-front policy mismatch")
    if sorted(json.loads(frames)) != sorted(data["timeframes"]):
        raise ValueError("published timeframe set mismatch")


def _coverage(db, data, profiles):
    instruments = data["instrument_ids"]
    params = {"dataset": data["dataset_version"]}
    scope = _SCOPE
    if instruments:
        scope += " AND instrument_id IN (SELECT unnest($instruments))"
        params["instruments"] = instruments
    rows = db.execute(
        f"SELECT instrument_id FROM research_instrument_tree WHERE {scope}", params
    ).fetchall()
    present = {row[0] for row in rows}
    if not present or len(present) != len(rows) or instruments and present != set(instruments):
        raise ValueError("unknown, duplicate or empty instrument scope")
    expected = set(product(present, data["timeframes"]))

    # Matching counts alone would admit a missing bar replaced by a duplicate or another contract.
    result = db.execute(
        f"""
        WITH frames AS (
            SELECT instrument_id, timeframe, ts, contract_id, series_mode, 0 AS layer,
                   false AS incompatible
            FROM research_bar_views WHERE {scope}
            UNION ALL
            SELECT instrument_id, timeframe, ts, contract_id, series_mode, 1,
                   indicator_set_version IS DISTINCT FROM $indicator_set_version
                   OR profile_version IS DISTINCT FROM $indicator_profile_version
            FROM research_indicator_frames WHERE {scope}
            UNION ALL
            SELECT instrument_id, timeframe, ts, contract_id, series_mode, 2,
                   indicator_set_version IS DISTINCT FROM $indicator_set_version
                   OR source_indicator_profile_version IS DISTINCT FROM $indicator_profile_version
                   OR derived_indicator_set_version IS DISTINCT FROM $derived_indicator_set_version
                   OR profile_version IS DISTINCT FROM $derived_indicator_profile_version
            FROM research_derived_indicator_frames WHERE {scope}
        ), clocks AS (
            SELECT instrument_id, timeframe, ts, bool_or(incompatible) AS bad_profile,
                   ts IS NULL OR count_if(layer=0)<>1 OR count_if(layer=1)<>1
                   OR count_if(layer=2)<>1 OR count(contract_id)<>3
                   OR min(contract_id)<>max(contract_id)
                   OR bool_or(series_mode IS DISTINCT FROM 'continuous_front') AS bad_clock
            FROM frames GROUP BY instrument_id, timeframe, ts
        )
        SELECT instrument_id, timeframe, bool_or(bad_profile), bool_or(bad_clock)
        FROM clocks GROUP BY instrument_id, timeframe
        """,
        {**params, **profiles},
    ).fetchall()
    if any(row[2] for row in result):
        raise ValueError("incompatible indicator profile_version or set version")
    if {row[:2] for row in result} != expected or any(row[3] for row in result):
        raise ValueError("published bar and indicator coverage mismatch")


def admit(market: Market, config: dict) -> dict[str, int]:
    """Validate selected clocks, then report physical counts across the full publication."""
    market.check_current()
    if (
        market.identity["engine"] != "duckdb"
        or market.pin != market.identity["historical_money_version"]
    ):
        raise ValueError("campaign input publication changed")
    if config["target_stage"] != "backtest" or config["execution"]["force_rematerialize"]:
        raise ValueError("DuckDB campaigns require a reuse-only backtest")
    if config.get("volume_profile") or config.get("validation"):
        raise ValueError("cannot substitute custom inputs or validation windows on published data")
    data = config["dataset"]
    if data["contract_ids"] or data.get("calendar_roll_schedule"):
        raise ValueError("custom contract or calendar selection cannot reuse the published front")
    if data["series_mode"] != "continuous_front":
        raise ValueError("published DuckDB indicators require pit_active_front")
    if len(data["instrument_ids"]) != 1 and config["backtest"]["series_batch_size"] != 1:
        raise ValueError("use one execution clock per instrument for historical campaigns")
    try:
        _dataset(market.db, data)
        _coverage(market.db, data, config["profiles"])
        counts = {
            name: market.db.execute(f"SELECT count(*) FROM {name}").fetchall()[0][0]
            for name in INPUTS
        }
    except duckdb.CatalogException as exc:
        raise ValueError(f"unbound research input: {exc}") from exc
    market.check_current()
    return counts
