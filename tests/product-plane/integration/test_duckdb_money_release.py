"""Opt-in replay on a pinned read-only source. No nightly, deployment or catalog writes."""

import ast
import hashlib
import json
import os
import runpy
from pathlib import Path
from zipfile import ZipFile

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_FX_OR_USD_LINKED_ASSETS,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
)

ROOT = Path(__file__).resolve().parents[3]
PIN = "8b43fc84cb108e437f7d2b9c0211adedb69337390042f149b5599431ccedf1c7"
PATCH = runpy.run_path(str(ROOT / "deployment/duckdb-production/prepare_money_overlay.py"))


def replay(db, source, release, policy):
    db.execute("SET TimeZone='UTC'")
    db.execute(
        "ATTACH '"
        + (source / "market/generations/market.duckdb").as_posix().replace("'", "''")
        + "' AS raw (READ_ONLY)"
    )
    for schema in ("prepared", "history_d", "rates"):
        db.execute(f"CREATE SCHEMA {schema}")
    for name in (
        "canonical_fx_rates",
        "canonical_asset_risk_parameters",
        "raw_moex_indicative_fx_rates",
        "raw_moex_rms_limits",
        "raw_moex_rms_staticparams",
    ):
        column = {
            "canonical_fx_rates": "rate_date",
            "canonical_asset_risk_parameters": "risk_session_date",
        }.get(name, "trade_date")
        db.execute(f"""CREATE TABLE rates.{name} AS SELECT * FROM raw.{name}
            WHERE {column} BETWEEN '2026-08-01' AND '2026-08-17'
               OR {column} BETWEEN '2026-12-01' AND '2026-12-14'""")
    db.execute("""CREATE TABLE prepared.canonical_contract_parameters AS
        SELECT * FROM raw.canonical_contract_parameters
        WHERE trade_date IN ('2026-08-13','2026-08-14','2026-08-17','2026-12-09','2026-12-14');
        CREATE TABLE history_d.canonical_session_calendar AS
        SELECT * FROM raw.canonical_session_calendar
        WHERE session_date BETWEEN '2026-08-13' AND '2026-08-18'
          OR session_date BETWEEN '2026-12-09' AND '2026-12-15';
        CREATE TABLE history_d.canonical_contract_economics AS
        SELECT * FROM raw.canonical_contract_economics LIMIT 0;
        SET VARIABLE observed='2026-12-14';
        SET VARIABLE calibration=DATE '2026-08-14';
    """)
    db.execute("SET VARIABLE linked_assets=?", [sorted(MOEX_FX_OR_USD_LINKED_ASSETS)])
    db.execute("SET VARIABLE buffer=?", [MOEX_MARGIN_BUFFER_POLICY_VERSION])
    db.execute(
        "SET VARIABLE model=?",
        [
            "moex_contract_economics_v6"
            if release == source / "release"
            else MOEX_CONTRACT_ECONOMICS_MODEL_VERSION
        ],
    )
    sql = (release / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    db.execute(
        sql.replace("/policy/bounded-parameter-regimes.json", policy.as_posix().replace("'", "''"))
    )
    return db.execute("""SELECT count(*) FROM final_rows
        WHERE margin_calibration_as_of_date>economics_session_date""").fetchone()[0]


def verify_research(db, src, release):
    db.execute("""CREATE SCHEMA target_data;
        CREATE TEMP VIEW canonical_contract_economics AS SELECT * FROM final_rows""")
    for n in ("canonical_bars", "canonical_bar_provenance"):
        db.execute(f"""CREATE TABLE target_data.{n} AS SELECT * FROM raw.{n}
             WHERE timeframe IN ('15m','1h','4h','1d') AND
             ((contract_id='NAZ6@MOEX' AND ts::DATE=DATE '2026-12-15') OR
              (contract_id='RIU6@MOEX' AND ts::DATE=DATE '2026-08-17'))""")
        db.execute(f"CREATE TEMP VIEW {n} AS SELECT * FROM target_data.{n}")
    for n in ("canonical_session_calendar", "canonical_session_intervals", "canonical_roll_map"):
        db.execute(f"""CREATE TEMP TABLE {n} AS SELECT * FROM raw.{n} WHERE
             (instrument_id='FUT_NASD' AND session_date=DATE '2026-12-15') OR
             (instrument_id='FUT_RTS' AND session_date=DATE '2026-08-17')""")
    db.execute("""CREATE TABLE target_data.canonical_session_calendar AS
        FROM temp.main.canonical_session_calendar""")
    # Explicit fixture plan tests exit-clock propagation. No calendar admission claimed.
    plan = [
        dict(
            group_key="FUT_NASD",
            component_key="NAZ6@MOEX",
            active_from="2026-12-15",
            active_to="2026-12-16",
            planned_roll_exit_date="2026-12-15",
        ),
        dict(
            group_key="FUT_RTS",
            component_key="RIU6@MOEX",
            active_from="2026-08-17",
            active_to="2026-08-18",
            planned_roll_exit_date=None,
        ),
    ]
    candidate = PATCH["cf"]((src / PATCH["CF"]).read_text(encoding="utf-8"), plan, bounded=True)
    env = {
        n.targets[0].id: ast.literal_eval(n.value)
        for n in ast.parse(candidate).body
        if isinstance(n, ast.Assign)
    }
    db.execute("""CREATE TEMP TABLE scope_windows AS
        SELECT instrument_id,timeframe,min(ts) cut FROM canonical_bars GROUP BY ALL""")
    db.execute(env["CF_CALENDAR_BOOTSTRAP"].replace("{catalog}", "target_data"))
    db.execute("""CREATE TEMP TABLE frontier_scope AS
        SELECT instrument_id,timeframe,sum(native_bars) series_input_row_count,
           NULL::VARCHAR prior_active_contract_id,NULL::TIMESTAMPTZ prior_bar_ts,
           NULL::DOUBLE prior_close,0 prior_epoch,NULL::VARCHAR prior_event_id,
           NULL::VARCHAR prior_old_contract_id,-1 prior_bars_since_roll
        FROM target_data_days GROUP BY ALL""")
    params = dict(
        min_cut="2026-08-17T00:00:00Z",
        created="2026-12-16T00:00:00Z",
        dataset="sample",
        roll_policy="test",
        adjustment_policy="test",
        reference_policy="test",
        adjustment_mode="test",
        price_space="test",
        run_id="test",
        offset_days=2,
    )

    def run(query):
        for s in db.extract_statements(query):
            db.execute(s, {k: params[k] for k in s.named_parameters})

    for name in ("CF_KEYED", "CF_TIMELINE", "CF_ECONOMICS", "CF_SUFFIX"):
        run(env[name])
    db.execute("CREATE TEMP TABLE expected_cf AS FROM continuous_front_bars")
    run(PATCH["cf"]((src / "sql/cf.sql").read_text(encoding="utf-8"), plan, bounded=False))
    assert (
        db.execute("""SELECT * FROM (
        (FROM expected_cf EXCEPT ALL FROM continuous_front_bars) UNION ALL
        (FROM continuous_front_bars EXCEPT ALL FROM expected_cf)) LIMIT 1""").fetchone()
        is None
    )
    runpy.run_path(str(release / "sql/l0.py"))["run_l0"](db, "sample", params["created"])
    results = db.execute("""SELECT instrument_id,contour_id,timeframe,count_if(execution_roll_exit),
        min(execution_min_step),max(execution_min_step),min(execution_step_price_rub),
        max(execution_step_price_rub),count(execution_margin_required_estimate),
        count(*)-count(execution_fx_rate_to_rub),count(*)-count(execution_last_settle_price)
        FROM research_bar_views GROUP BY ALL""").fetchall()
    assert {(inst, mode, tf) for inst, mode, tf, *_ in results} == {
        (inst, mode, tf)
        for inst in ("FUT_NASD", "FUT_RTS")
        for mode in ("native_tradable", "pit_active_front")
        for tf in ("15m", "1h", "4h", "1d")
    }
    for inst, mode, _, exits, *values in results:
        # MC RTS 84.5449 × 0.2 RUB, NASD 83.4818 × 0.01 RUB per contract.
        step, w = (1, 0.83482) if inst == "FUT_NASD" else (10, 16.90898)
        assert values == [step, step, w, w, 0, 0, 0]
        assert exits == int(inst == "FUT_NASD" and mode == "pit_active_front")


def verify_closed_session(db, candidate):
    sql = (candidate / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    dates = sql[
        sql.index("CREATE TEMP TABLE dates AS") : sql.index("CREATE TEMP TABLE daily_risk AS")
    ]
    db.execute("""
        CREATE SCHEMA prepared;
        CREATE TEMP TABLE calendar AS SELECT 'FUT_NA' instrument_id, day AS session_date,
             day::TIMESTAMPTZ AS open_ts
        FROM (VALUES (DATE '2026-06-19'), (DATE '2026-06-22')) t(day);
        INSERT INTO calendar VALUES ('FUT_OTHER','2026-06-20','2026-06-20');
        CREATE TABLE prepared.canonical_contract_parameters AS
          SELECT 'NA' assetcode, d trade_date
          FROM (VALUES (DATE '2026-06-19'),(DATE '2026-06-20')) t(d);
        CREATE TEMP TABLE supported AS SELECT DATE '2026-06-20' d;
    """)
    db.execute(dates)
    assert db.execute("""
        SELECT trade_date::VARCHAR,effective_session_date::VARCHAR,effective_session_source
        FROM dates ORDER BY trade_date
    """).fetchall() == [("2026-06-19", "2026-06-22", "canonical_session_calendar")]


def verify_risk_capture(db, candidate):
    sql = (candidate / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    risk = sql[
        sql.index("CREATE TEMP TABLE daily_risk AS") : sql.index("CREATE TEMP TABLE linked AS")
    ]
    db.execute("""
        CREATE SCHEMA rates;
        CREATE TABLE rates.canonical_asset_risk_parameters AS SELECT 'NA' assetcode,
           DATE '2026-12-09' risk_session_date,
           'l' source_limits_hash, 's' source_staticparams_hash;
        CREATE TABLE rates.raw_moex_rms_limits AS
          SELECT 'NA' assetcode, DATE '2026-12-09' trade_date,
          'l' source_document_hash, TIMESTAMPTZ '2026-12-09 16:00:00+00' update_time,
          TIMESTAMPTZ '2026-12-09 16:01:00+00' fetched_at_utc;
        CREATE TABLE rates.raw_moex_rms_staticparams AS
          SELECT * REPLACE ('s' AS source_document_hash,
             fetched_at_utc+interval 3 day AS fetched_at_utc)
          FROM rates.raw_moex_rms_limits;
    """)
    db.execute(risk)
    assert db.execute("""
        SELECT available_ts=TIMESTAMPTZ '2026-12-12 16:01:00+00' FROM daily_risk
    """).fetchone() == (True,)


def test_pinned_duckdb_release(tmp_path):
    path = os.getenv("TA3000_MONEY_READONLY_ROOT")
    if not path:
        pytest.skip("set TA3000_MONEY_READONLY_ROOT to the release and market parent")
    duckdb = pytest.importorskip("duckdb")
    source = Path(path).resolve(strict=True)
    src = source / "release"
    policy = src / "policy/bounded-parameter-regimes.json"
    assert hashlib.sha256(policy.read_bytes()).hexdigest() == (
        "6c6df0f55d0c61f229115d30089102ae70cc7dddde04248020bb10007376b812"
    )
    folder = source / "market/generations"
    current = folder / "published_current.json"
    assert json.loads(current.read_bytes())["id"] == PIN
    publication = json.loads((folder / f"{PIN}.json").read_bytes())
    encoded = json.dumps(publication, sort_keys=True, separators=(",", ":")).encode()
    assert hashlib.sha256(encoded).hexdigest() == PIN
    assert publication["db"] == "market.duckdb"
    dbfile = folder / "market.duckdb"
    modified = dbfile.stat().st_mtime_ns
    with dbfile.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == publication["db_sha256"]
    candidate = tmp_path / "candidate"
    PATCH["build"](src, candidate)
    with ZipFile(candidate / "worker.zip") as zipped:
        for path in (candidate / "bench").iterdir():
            assert zipped.read(path.name) == path.read_bytes()
    config = dict(threads=2, memory_limit="750MB")
    with duckdb.connect(config=config) as db:
        assert replay(db, source, src, policy) == 74
    with duckdb.connect(config=config) as db:
        assert replay(db, source, candidate, policy) == 0
        verify_research(db, src, candidate)
    with duckdb.connect(config=config) as db:
        verify_closed_session(db, candidate)
        verify_risk_capture(db, candidate)
    assert json.loads(current.read_bytes())["id"] == PIN
    assert dbfile.stat().st_mtime_ns == modified
