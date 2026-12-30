"""Independently verify one published historical campaign using a read-only DuckDB session."""

import argparse
import hashlib
import json
import math
import re
import sys
from pathlib import Path

ASSETS = [
    "research_campaign_context",
    "research_strategy_registry",
    "research_backtest_batches",
    "research_strategy_rankings",
    "research_strategy_evaluation_profiles",
    "research_campaign_backtest_summary",
]


def require(condition, label):
    if not condition:
        raise ValueError(f"campaign verification failed: {label}")


def read(path):
    return json.loads(path.read_bytes())


def digest(data):
    raw = json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def current(root, pin, input_counts):
    market = root / "market"
    require(not (market / "market-transaction.json").exists(), "publication in progress")
    selected = read(market / "storage-selection.json")
    key = selected["binding_sha256"]
    require(re.fullmatch("[0-9a-f]{64}", key), "binding key")
    raw = (market / "bindings" / f"{key}.json").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == key, "binding digest")
    binding = json.loads(raw)
    require(selected["engine"] == binding["engine"] == "duckdb", "market engine")
    require(binding["data"] == binding["research_data_parent"], "research parent")
    money = root / "money-store" / key
    receipt = read(money / "receipt.json")
    require(receipt.pop("version") == pin == "historical-go-v1-" + digest(receipt), "money pin")
    require(receipt["binding_sha256"] == key, "money binding")
    require(receipt["revision"] == selected["revision"], "money revision")
    require(receipt["research"] == binding["research"]["snapshot_id"], "research snapshot")
    require(receipt["market_sha256"] == binding["catalogs"]["market_current"]["sha256"], "market")
    head = receipt["research"]
    require(re.fullmatch("[0-9a-f]{64}", head), "research identity")
    accepted = read(market / "accepted" / head / "selected.json")
    require(
        accepted == {k: selected[k] for k in ("engine", "revision", "binding_sha256")},
        "accepted selection",
    )
    manifest = read(market / "generations" / f"{head}.json")
    require(digest(manifest) == head, "research manifest")
    require(manifest["data"] == binding["data"]["snapshot_id"], "dataset parent")
    require(manifest["db_sha256"] == receipt["market_sha256"], "market digest")
    require(
        len(input_counts) == 9 and input_counts.items() <= manifest["rows"].items(), "input counts"
    )
    checks = (money / "checks.json").read_bytes()
    require(hashlib.sha256(checks).hexdigest() == receipt["checks_sha256"], "money checks")
    require(json.loads(checks)["session"] == manifest["session"], "market session")
    return dict(
        engine=selected["engine"],
        revision=selected["revision"],
        binding_sha256=key,
        historical_money_version=pin,
        research_snapshot_id=head,
        data_snapshot_id=manifest["data"],
        session=manifest["session"],
        market_sha256=receipt["market_sha256"],
        money_sha256=receipt["db_sha256"],
        money_app_sha256=receipt["app_sha256"],
    )


def verify_tables(db, info, cfg, model):
    cid = info["campaign_run_id"]
    tables = {
        r[0]
        for r in db.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name=current_database() "
            "AND schema_name='main'"
        ).fetchall()
    }
    require("research_signal_candidates" not in tables, "projection output")
    counts = info["rows_by_table"]
    require(set(counts) == tables, "database inventory")
    for table, count in counts.items():
        require(re.fullmatch("research_[a-z0-9_]+", table) and table in tables, table)
        require(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == count, table)

    def check(sql, label, params=()):
        require(db.execute(sql, params).fetchone()[0] is True, label)

    for name in (
        "backtest_batches",
        "backtest_runs",
        "strategy_stats",
        "trade_records",
        "strategy_rankings",
        "strategy_evaluation_profiles",
        "vbt_search_runs",
    ):
        table = "research_" + name
        require(table in tables and counts[table] > 0, table)
        if name == "vbt_search_runs":
            continue
        predicate = "campaign_run_id=?"
        params = [cid]
        if name != "strategy_evaluation_profiles":
            predicate += " AND money_model_version=?"
            params.append(model)
        check(f"SELECT count(*)=count(*) FILTER ({predicate}) FROM {table}", table, params)

    require(counts["research_campaigns"] == counts["research_campaign_runs"] == 1, "campaign count")
    campaign = db.execute(
        "SELECT campaign FROM research_campaigns WHERE campaign_id=? AND campaign_name=? "
        "AND config_fingerprint=?",
        [info["campaign_id"], info["campaign_name"], info["config_fingerprint"]],
    ).fetchone()
    require(campaign and json.loads(campaign[0]) == cfg, "registered configuration")
    fields = "campaign_run_id campaign_id campaign_name dagster_run_id "
    fields += "config_fingerprint status strategy_space_id"
    records = db.execute(
        f"SELECT {','.join(fields.split())}, durations, publication, result_digest "
        "FROM research_campaign_runs WHERE published_at IS NOT NULL"
    ).fetchall()
    require(len(records) == 1, "campaign count")
    row = records[0]
    require(row[:-3] == tuple(info[key] for key in fields.split()), "campaign registry")
    require(json.loads(row[-3]) == info["durations"], "campaign clock")
    require(json.loads(row[-2]) == info["publication"], "registered publication")
    summary = info["result_digest"]
    require(json.loads(row[-1]) == summary, "registered result")
    require(summary["projection_qualified_count"] == 0, "promotion count")

    check(
        """SELECT count(*)=1 AND count(*) FILTER (uses_future_margin IS TRUE
          AND projection_allowed IS FALSE AND strategy_space_id=? AND dataset_version=?)=1
          FROM research_backtest_batches""",
        "historical batch",
        [info["strategy_space_id"], info["dataset_version"]],
    )
    check(
        """SELECT count(*)=count(DISTINCT search_run_id)
          AND count(*)=count(*) FILTER (instrument_count=1)
          FROM research_vbt_search_runs""",
        "one clock per search",
    )
    check(
        """SELECT count(*)=count(DISTINCT r.backtest_run_id)
          AND count(*)=count(*) FILTER (r.status='success' AND r.timeframe=?
            AND r.dataset_version=b.dataset_version AND r.family_key=s.family_key
            AND r.instrument_id=s.universe_key AND s.dataset_id=b.dataset_version)
          FROM research_backtest_runs r
          LEFT JOIN research_backtest_batches b USING(backtest_batch_id)
          LEFT JOIN research_vbt_search_runs s USING(search_run_id)""",
        "backtest references",
        [cfg["backtest"]["backtest_timeframe"]],
    )
    instruments = set(cfg["dataset"]["instrument_ids"])
    actual = {
        r[0]
        for r in db.execute("SELECT DISTINCT instrument_id FROM research_backtest_runs").fetchall()
    }
    require(not instruments or actual == instruments, "campaign instruments")
    keys = "backtest_run_id, strategy_instance_id, instrument_id, contract_id, timeframe"
    columns = keys + ", trade_count, status, family_key"
    check(
        f"""SELECT count(*)=0 FROM research_backtest_runs r FULL JOIN research_strategy_stats s
          USING({columns}) WHERE r.backtest_run_id IS NULL OR s.backtest_run_id IS NULL""",
        "statistics",
    )
    require(
        counts["research_backtest_runs"] == counts["research_strategy_stats"], "statistics count"
    )
    check("SELECT count(*)=count(DISTINCT trade_id) FROM research_trade_records", "trade IDs")
    check(
        f"""WITH t AS (SELECT {keys}, count(*) AS n FROM research_trade_records GROUP BY ALL)
          SELECT count(*)=0 FROM research_backtest_runs r FULL JOIN t USING({keys})
          WHERE r.backtest_run_id IS NULL OR r.trade_count IS DISTINCT FROM coalesce(t.n,0)""",
        "trade counts",
    )
    check(
        """SELECT count(*)=count(DISTINCT ranking_id)
          AND count(*)=count(*) FILTER (qualifies_for_projection IS FALSE AND isfinite(score_total))
          FROM research_strategy_rankings""",
        "rank IDs and projection",
    )
    check(
        """SELECT count(*)=0 FROM (
          SELECT rank, row_number() OVER (PARTITION BY instrument_id, contract_id, timeframe
          ORDER BY rank) AS expected FROM research_strategy_rankings)
          WHERE rank IS DISTINCT FROM expected""",
        "instrument ranks",
    )
    # One rank represents all visible folds of a strategy on one instrument.
    group = "strategy_instance_id, instrument_id, contract_id, timeframe, family_key"
    check(
        f"""WITH expected AS (SELECT {group}, sum(trade_count) AS trade_count_total
          FROM research_strategy_stats WHERE optimizer_visible AND fold_role!='confirmation'
          GROUP BY ALL)
          SELECT count(*)=0 FROM expected e FULL JOIN research_strategy_rankings r
          USING({group}, trade_count_total)
          WHERE e.instrument_id IS NULL OR r.ranking_id IS NULL""",
        "ranked statistics",
    )
    check(
        """SELECT count(*)=count(DISTINCT evaluation_profile_id)
          AND count(*)=count(*) FILTER (paper_signal_ready IS FALSE AND paper_trade_ready IS FALSE
          AND live_candidate_ready IS FALSE AND qualifies_for_projection IS FALSE)
          FROM research_strategy_evaluation_profiles""",
        "historical promotion",
    )
    link = keys + ", family_key, ranking_id"
    check(
        f"""SELECT count(*)=0 FROM research_strategy_rankings r
          FULL JOIN research_strategy_evaluation_profiles p USING({link})
          WHERE r.ranking_id IS NULL OR p.ranking_id IS NULL""",
        "evaluation references",
    )
    n = counts["research_strategy_rankings"]
    require(n == counts["research_strategy_evaluation_profiles"], "profile count")
    for data, index in (
        ("research_strategy_rankings", "research_rankings_index"),
        ("research_strategy_stats", "research_run_stats_index"),
    ):
        require(counts[data] == counts[index], index)
        check(f"SELECT count(*)=0 FROM (FROM {data} EXCEPT ALL FROM {index})", index)
    verdicts = dict(
        db.execute(
            "SELECT verdict, count(*) FROM research_strategy_evaluation_profiles GROUP BY verdict"
        ).fetchall()
    )
    require(
        summary["strategy_evaluation_count"] == n
        and summary["strategy_evaluations_by_verdict"] == verdicts,
        "evaluation summary",
    )

    result = db.execute(f"""SELECT ranking_id, instrument_id, family_key, timeframe, rank,
          score_total AS raw_score, strategy_instance_id, params_json, contract_id,
          trade_count_total, policy_failure_reasons_json, round(score_total,6) AS score_total
          FROM research_strategy_rankings JOIN research_backtest_runs
          USING({keys}, family_key, dataset_version) ORDER BY instrument_id, rank""")
    columns = [field[0] for field in result.description]
    rows = [dict(zip(columns, row, strict=True)) for row in result.fetchall()]
    require(len(rows) == n and {r["instrument_id"] for r in rows} == actual, "ranked searches")
    families = cfg["strategy_space"]["family_keys"]
    require(not families or all(r["family_key"] in families for r in rows), "campaign families")
    top = summary["ranking_top_rows"]
    require(len(top) == min(n, 10), "ranking summary")
    expected = sorted(rows, key=lambda r: (-r["raw_score"], r["ranking_id"]))[:10]
    for item, row in zip(top, expected, strict=True):
        fields = "ranking_id instrument_id family_key timeframe rank score_total "
        fields += "strategy_instance_id contract_id"
        require(all(row[k] == item[k] for k in fields.split()), "summary score")
        require(
            json.loads(row["policy_failure_reasons_json"]) == item["policy_failure_reasons"],
            "summary reasons",
        )
    return [
        dict(
            rank=r["rank"],
            score=r["score_total"],
            instrument=r["instrument_id"],
            parameters=json.loads(r["params_json"]),
            trades=r["trade_count_total"],
        )
        for r in rows[:10]
    ]


def verify(run, production=None):
    import duckdb

    require(duckdb.__version__ == "2.0.0", "DuckDB reader")
    root = run.parents[2]
    info = read(run / "run-summary.json")
    status = read(run / "status.json")
    lock = read(run / "campaign.lock.json")
    receipt = read(root / "dagster.json")
    cfg = lock["campaign"]
    fields = (
        "campaign_id campaign_name campaign_run_id run_id dagster_job_name dagster_run_id "
        "config_fingerprint target_stage dataset_version publication"
    )
    for field in fields.split():
        require(lock[field] == info[field] and info[field], field)
    require(run == root / "runs" / cfg["campaign_name"] / "run", "run root")
    require(
        info["schema"] == "research_duckdb_campaign.v1" and info["database"] == "research.duckdb",
        "campaign storage",
    )
    require(info["status"] == status["status"] == "success" and not info.get("error"), "status")
    require(info["campaign_name"] == status["campaign_name"] == cfg["campaign_name"], "campaign")
    require(info["run_id"] == status["run_id"] == run.name, "run ID")
    require(info["dagster_job_name"] == "research_backtest_job", "job")
    require(info["target_stage"] == cfg["target_stage"] == "backtest", "target")
    require(cfg["dataset"]["dataset_version"] == info["dataset_version"], "dataset")
    require(digest(cfg)[:16].upper() == info["config_fingerprint"], "campaign config")
    require(info["campaign_id"] == "campaign_" + info["config_fingerprint"], "campaign identity")
    require(
        info["campaign_run_id"] == "crun_" + info["dagster_run_id"].replace("-", ""), "run identity"
    )
    require(lock["reuse_existing_materialization"] is True, "materialization reuse")
    require(not cfg["execution"]["force_rematerialize"], "forced refresh")
    require("research_data_prep" in info["reused_steps"], "data prep reuse")
    require(
        set(info["executed_steps"]) == {"strategy_registry_refresh", "backtest", "ranking"}, "steps"
    )
    elapsed = info["durations"]["total_seconds"]
    require(math.isfinite(elapsed) and elapsed > 0, "campaign clock")
    require(receipt["dagster_run_id"] == info["dagster_run_id"], "Dagster run identity")
    require(receipt["assets"] == ASSETS, "Dagster assets and order")
    publication = info["publication"]
    pin = publication["historical_money_version"]
    require(re.fullmatch("historical-go-v1-[0-9a-f]{64}", pin), "historical money")
    identity = {k: publication[k] for k in ("engine", "revision", "binding_sha256")}
    require(
        identity["engine"] == "duckdb" and receipt["selection"] == publication, "Dagster input pin"
    )
    if production:
        require(
            current(production, pin, info["input_rows_by_table"]) == publication, "selected inputs"
        )
    model = "futures_trade_ledger.v4." + pin
    with duckdb.connect(
        str(root / "research.duckdb"), read_only=True, config={"enable_external_access": "false"}
    ) as db:
        ranking = verify_tables(db, info, cfg, model)
    if production:
        require(
            current(production, pin, info["input_rows_by_table"]) == publication,
            "publication changed",
        )
    counts = info["rows_by_table"]
    return dict(
        status="pass",
        campaign_run_id=info["campaign_run_id"],
        money_model_version=model,
        selection=identity,
        runs=counts["research_backtest_runs"],
        trades=counts["research_trade_records"],
        rankings=counts["research_strategy_rankings"],
        profiles=counts["research_strategy_evaluation_profiles"],
        campaign_seconds=elapsed,
        ranking=ranking,
        projection_allowed=False,
        top=info["result_digest"]["ranking_top_rows"][0]["strategy_instance_id"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--production", type=Path)
    parser.add_argument("--duckdb", type=Path, help="Local DuckDB 2.0.0 package directory")
    args = parser.parse_args()
    try:
        if args.duckdb:
            sys.path.insert(0, str(args.duckdb.resolve(strict=True)))
            import duckdb

            require(
                Path(duckdb.__file__).resolve().is_relative_to(args.duckdb.resolve()), "DuckDB path"
            )
        print(json.dumps(verify(args.run.resolve(), args.production), indent=2))
    except Exception as exc:
        print(json.dumps(dict(status="fail", error=str(exc))))
        raise SystemExit(1) from exc
