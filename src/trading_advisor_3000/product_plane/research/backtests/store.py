"""Transactional storage for one immutable, historical strategy campaign."""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa

from ..strategies.registry_schema import phase_stg01_strategy_store_contract
from .results import backtest_store_contract, results_store_contract

BATCH = {
    "research_strategy_search_specs": "search_spec_rows",
    "research_vbt_search_runs": "search_run_rows",
    "research_optimizer_studies": "optimizer_study_rows",
    "research_optimizer_trials": "optimizer_trial_rows",
    "research_optimizer_selections": "optimizer_selection_rows",
    "research_validation_folds": "validation_fold_rows",
    "research_vbt_param_results": "param_result_rows",
    "research_vbt_param_gate_events": "gate_event_rows",
    "research_vbt_ephemeral_indicator_cache": "ephemeral_indicator_rows",
    "research_strategy_promotion_events": "promotion_event_rows",
    "research_backtest_runs": "run_rows",
    "research_strategy_stats": "stat_rows",
    "research_trade_records": "trade_rows",
    "research_order_records": "order_rows",
    "research_drawdown_records": "drawdown_rows",
}
_KEYS = {
    "research_backtest_batches": "backtest_batch_id",
    "research_vbt_search_runs": "search_run_id",
    "research_backtest_runs": "backtest_run_id",
    "research_strategy_stats": "backtest_run_id",
    "research_trade_records": "trade_id",
    "research_strategy_rankings": "ranking_id",
    "research_strategy_evaluation_profiles": "evaluation_profile_id",
}
_KINDS = {"timestamp": "TIMESTAMPTZ", "int": "BIGINT", "string": "VARCHAR"}
_SCHEMA = {
    **phase_stg01_strategy_store_contract(),
    **backtest_store_contract(),
    **results_store_contract(),
}


def encode(value):
    def scalar(item):
        if isinstance(item, (datetime, date)):
            return item.isoformat()
        if isinstance(item, Decimal):
            return str(item)
        if hasattr(item, "item"):
            return item.item()
        raise TypeError(type(item).__name__)

    return json.dumps(value, default=scalar, ensure_ascii=False, sort_keys=True, allow_nan=False)


@contextmanager
def transaction(root: Path):
    # The caller exclusively created root. Only a successful terminal operation commits.
    path = root / "research.duckdb"
    if path.exists():
        raise FileExistsError(path)
    with duckdb.connect(str(path), config={"threads": 2}) as db:
        db.execute("SET TimeZone='UTC'")
        db.begin()
        # Closing without an explicit commit from the final op rolls back every table.
        yield db


def _value(value, kind):
    if value is None:
        return None
    if kind == "json" and not isinstance(value, str):
        return encode(value)
    if kind in ("timestamp", "timestamptz") and not isinstance(value, str):
        return value.isoformat()
    if kind == "string" and not isinstance(value, str):
        return str(value)
    return value


def write(db, table, rows):
    """Use declared types even for empty tables or columns containing only nulls."""
    spec = _SCHEMA[table]
    columns = spec["columns"]
    ddl = [f'"{key}" {_KINDS.get(kind, kind)}' for key, kind in columns.items()]
    if table in _KEYS:
        ddl.append(f"PRIMARY KEY ({_KEYS[table]})")
    ddl.extend(spec.get("constraints", []))
    db.execute(f"CREATE TABLE {table} ({', '.join(ddl)})")
    if not rows:
        return
    for start in range(0, len(rows), 32768):
        chunk = rows[start : start + 32768]
        data = pa.table(
            {key: [_value(row.get(key), kind) for row in chunk] for key, kind in columns.items()}
        )
        db.register("incoming", data)
        try:
            db.execute(f"INSERT INTO {table} BY NAME SELECT * FROM incoming")
        finally:
            db.unregister("incoming")


def save_batch(db, report):
    """Stage results, retaining only the original collections needed by the ranking op."""
    write(db, "research_backtest_batches", [report["backtest_batch"]])
    for name, key in BATCH.items():
        write(db, name, report[key])
    return dict(
        batch_rows=[report["backtest_batch"]],
        run_rows=report["run_rows"],
        stat_rows=report["stat_rows"],
        trade_rows=report["trade_rows"],
    )


def check_results(db):
    if not db.execute("""
        SELECT count(*)>0 AND bool_and(uses_future_margin AND NOT projection_allowed)
        FROM research_backtest_batches""").fetchall()[0][0]:
        raise ValueError("unbound historical batch")
    errors = db.execute("""
        WITH volume AS (
          SELECT backtest_run_id, count(*) n FROM research_trade_records GROUP BY ALL
        )
        SELECT count(*) FROM research_backtest_runs r
          FULL JOIN research_strategy_stats s
            USING(backtest_run_id, instrument_id, strategy_instance_id)
          FULL JOIN volume USING(backtest_run_id)
        WHERE r.status IS DISTINCT FROM 'success' OR s.status IS DISTINCT FROM 'success'
          OR r.trade_count IS DISTINCT FROM coalesce(n,0)
          OR s.trade_count IS DISTINCT FROM r.trade_count
        """).fetchall()[0][0]
    if errors:
        raise ValueError("inconsistent trade ledger or statistics")
    valid = db.execute("""
        SELECT count(*)>0 AND count(*)=count(*) FILTER (
          WHERE r.ranking_id IS NOT NULL AND p.evaluation_profile_id IS NOT NULL
            AND b.backtest_run_id IS NOT NULL AND isfinite(r.score_total)
            AND r.qualifies_for_projection IS FALSE AND p.qualifies_for_projection IS FALSE
            AND p.paper_signal_ready IS FALSE AND p.paper_trade_ready IS FALSE
            AND p.live_candidate_ready IS FALSE)
        FROM research_strategy_rankings r
          FULL JOIN research_strategy_evaluation_profiles p
            USING(ranking_id, backtest_run_id, strategy_instance_id, instrument_id, campaign_run_id)
          LEFT JOIN research_backtest_runs b
            USING(backtest_run_id, strategy_instance_id, instrument_id, campaign_run_id)
        """).fetchall()[0][0]
    if not valid:
        raise ValueError("unbound rating, evaluation or prohibited promotion")


def digest(db):
    top = (
        db.sql("""
        SELECT ranking_id,instrument_id,contract_id,timeframe,rank,strategy_instance_id,
               family_key,round(score_total,6) AS score_total,
               policy_failure_reasons_json AS policy_failure_reasons
        FROM research_strategy_rankings ORDER BY score_total DESC, ranking_id LIMIT 10
    """)
        .to_arrow_table()
        .to_pylist()
    )
    for row in top:
        row["policy_failure_reasons"] = json.loads(row["policy_failure_reasons"])
    verdicts = dict(
        db.execute("""
       SELECT verdict,count(*) FROM research_strategy_evaluation_profiles GROUP BY verdict
    """).fetchall()
    )
    return dict(
        ranking_top_rows=top,
        strategy_evaluations_by_verdict=verdicts,
        projection_qualified_count=0,
        strategy_evaluation_count=sum(verdicts.values()),
    )


def publish(db, info, campaign):
    check_results(db)
    db.execute("CREATE TABLE research_rankings_index AS FROM research_strategy_rankings")
    db.execute("CREATE TABLE research_run_stats_index AS FROM research_strategy_stats")
    db.execute("""CREATE TABLE research_campaigns(
         campaign_id VARCHAR PRIMARY KEY, campaign_name VARCHAR, config_fingerprint VARCHAR,
         campaign JSON)""")
    db.execute(
        "INSERT INTO research_campaigns VALUES (?, ?, ?, ?)",
        [info["campaign_id"], info["campaign_name"], info["config_fingerprint"], encode(campaign)],
    )
    db.execute("""CREATE TABLE research_campaign_runs(
        campaign_run_id VARCHAR PRIMARY KEY, campaign_id VARCHAR REFERENCES research_campaigns,
        campaign_name VARCHAR, dagster_run_id VARCHAR UNIQUE, config_fingerprint VARCHAR,
        strategy_space_id VARCHAR, status VARCHAR CHECK(status='success'), publication JSON,
        result_digest JSON, durations JSON, published_at TIMESTAMPTZ DEFAULT current_timestamp)""")
    db.execute(
        """INSERT INTO research_campaign_runs VALUES (?,?,?,?,?,?,?,?,?,?,DEFAULT)""",
        [
            info["campaign_run_id"],
            info["campaign_id"],
            info["campaign_name"],
            info["dagster_run_id"],
            info["config_fingerprint"],
            info["strategy_space_id"],
            info["status"],
            encode(info["publication"]),
            encode(info["result_digest"]),
            encode(info["durations"]),
        ],
    )
    return {
        name: db.execute(f"SELECT count(*) FROM {name}").fetchall()[0][0]
        for (name,) in db.execute("SHOW TABLES").fetchall()
    }
