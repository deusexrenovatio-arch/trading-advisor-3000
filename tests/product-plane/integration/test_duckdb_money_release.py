"""Opt-in replay on a pinned read-only source. No nightly, deployment or catalog writes."""

import ast
import hashlib
import inspect
import json
import os
import re
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_FX_OR_USD_LINKED_ASSETS,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
)

ROOT = Path(__file__).resolve().parents[3]
PIN = "8b43fc84cb108e437f7d2b9c0211adedb69337390042f149b5599431ccedf1c7"
PIN_17 = "e49c2647dac4ddc1ca40137726e80c023ee2d607e579b5e4be97ec82e4d29266"
PATCH = runpy.run_path(str(ROOT / "deployment/duckdb-production/prepare_money_overlay.py"))


def replay(db, source, release, policy, fixture=None):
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
    if release != source / "release":
        if fixture:
            # Synthetic capture clocks only on the two in-memory copies.
            db.execute("""
                UPDATE prepared.canonical_contract_parameters
                SET fetched_at_utc=TIMESTAMPTZ '2026-12-15 02:50:00+00'
                WHERE moex_secid='NAZ6' AND trade_date='2026-12-14';
                UPDATE rates.raw_moex_indicative_fx_rates
                SET fetched_at_utc=TIMESTAMPTZ '2026-12-15 02:50:00+00'
                WHERE fx_pair='USD/RUB' AND clearing_type='mc' AND trade_date='2026-12-14'
            """)
        # Exercise the staged driver implementation without starting an external worker.
        driver = (release / "bench/resident_pair_economics.py").read_text(encoding="utf-8")
        assert inspect.getsource(PATCH["install_margin_policy"]) in driver
        PATCH["install_margin_policy"](db, fixture or {})
        if fixture:
            # Use real session intervals on the incremental branch, with a
            # bounded copy of the calendar history for the earlier sessions.
            db.execute("""
                CREATE SCHEMA sessions;
                SET VARIABLE scope_start=DATE '2026-08-14';
                CREATE TABLE sessions.canonical_session_intervals AS
                  SELECT * FROM raw.canonical_session_intervals
                  WHERE session_date IN (
                    SELECT session_date FROM history_d.canonical_session_calendar
                  )
            """)
            assert inspect.getsource(PATCH["scoped_economics"]) in driver
            sql = PATCH["scoped_economics"](sql)
    db.execute(
        sql.replace("/policy/bounded-parameter-regimes.json", policy.as_posix().replace("'", "''"))
    )
    if release != source / "release":
        if fixture:
            assert db.execute("""
                SELECT DISTINCT source_flags_json::JSON->>'effective_session_source'
                FROM final_rows WHERE contract_id='NAZ6' AND economics_session_date='2026-12-14'
            """).fetchall() == [("canonical_session_intervals",)]
            assert db.execute("SELECT min(trade_date)=DATE '2026-08-14' FROM spec").fetchone() == (
                True,
            )
        assert db.execute("""SELECT count(*) FROM final_rows WHERE
            margin_calibration_factor IS NOT NULL OR margin_calibration_rank IS NOT NULL OR
            margin_calibration_source IS NOT NULL OR margin_calibration_as_of_date IS NOT NULL
        """).fetchone() == (0,)
        # August 17 is a Monday. The weekly calendar extends to August 23.
        assert db.execute("""SELECT close_ts=TIMESTAMPTZ '2026-08-17 20:50:00+00'
          FROM calendar WHERE instrument_id='FUT_RTS' AND session_date='2026-08-17'
        """).fetchone() == (True,)
    return db.execute("""SELECT count(*) FROM final_rows
        WHERE margin_calibration_as_of_date>economics_session_date""").fetchone()[0]


def verify_research(db, src, release, *, synthetic=False):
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
        max(execution_step_price_rub),count(*),count(execution_margin_required_estimate),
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
        total = values.pop(4)
        priced = total if synthetic and inst == "FUT_NASD" else 0
        assert values == [step, step, w, w, priced, 0, 0]
        assert exits == int(inst == "FUT_NASD" and mode == "pit_active_front")
    if synthetic:
        # (26497 * 1.08 * exp(0.10 * 3/365) - 26497) * .83482 * 1.15.
        # The second value is not observable until 10:02, despite IMTIME 10:00.
        rows = db.execute("""
            SELECT timeframe,contour_id,
                count_if(least(bar_end_ts,session_close_ts)<TIMESTAMPTZ '2026-12-15 10:02:00+00'),
                count(*),
                max(abs(execution_margin_required_estimate -
                   CASE WHEN least(bar_end_ts,session_close_ts)<TIMESTAMPTZ '2026-12-15 10:02:00+00'
                     THEN 2057.6508430663916 ELSE 2468.0 END))
            FROM research_bar_views WHERE instrument_id='FUT_NASD' GROUP BY ALL
        """).fetchall()
        for tf, _, first, total, delta in rows:
            assert delta < 1e-6
            if tf == "15m":
                assert 0 < first < total
            if tf == "1d":
                assert first == 0


def synthetic_states(path):
    identity = dict(
        contract_id="NAZ6", economics_session_date="2026-12-14", effective_session_date="2026-12-15"
    )
    shared = dict(
        **identity, assetcode="NASD", clearing_type="mc", effective_to="2026-12-15T20:50:00.000001Z"
    )
    scenario = dict(
        **shared,
        kind="scenario",
        effective_from="2026-12-15T03:50:00Z",
        published_at="2026-12-15T03:00:00Z",
        observed_at="2026-12-15T03:01:00Z",
        source_hash="a" * 64,
        maturity_rank=1,
        last_trade_date="2026-12-18",
        normalized_spot=26497.0,
        mr_base=0.08,
        mr_current=0.08,
        center=26497.0,
        ir_up=0.10,
        ir_down=0.10,
        addon_up=0.0,
        addon_down=0.0,
        settle=26497.0,
        min_step=1.0,
        step_price_rub=0.83482,
        radius_pct=15.0,
    )
    official = dict(
        **shared,
        kind="official",
        effective_from="2026-12-15T10:00:00Z",
        published_at="2026-12-15T10:01:00Z",
        observed_at="2026-12-15T10:02:00Z",
        source_hash="b" * 64,
        imtime="2026-12-15T10:00:00Z",
        initial_margin=2468,
    )
    path.write_text(json.dumps({**identity, "states": [scenario, official]}), encoding="utf-8")
    return dict(
        margin_states_path=str(path),
        margin_states_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
    )


def synthetic_policy(policy, path):
    # The real policy ends on 10 October. Extend just the fixture regime,
    # preserving all prices, lots and arithmetic. No December admission claimed.
    rules = json.loads(policy.read_bytes())
    for rule in rules:
        if rule["assetcode"] == "NASD":
            rule["effective_to"] = "2026-12-15"
    path.write_text(json.dumps(rules), encoding="utf-8")
    return path


def verify_timeline_refresh(db, candidate, policy, fixture, monkeypatch):
    """Run only the staged contract worker on isolated copies, including its dirty check."""
    root = candidate.parent
    work = root / "data-calculation"
    out = root / "isolated"
    out.mkdir()
    # Prior generation has exactly the same opening amount and economics.
    # Change only a later timeline observation, keeping even the packet hash fixed.
    db.execute("""
        INSERT INTO history_d.canonical_contract_economics BY NAME
        SELECT * REPLACE (CASE WHEN contract_id='NAZ6' AND economics_session_date='2026-12-14'
           THEN replace(source_flags_json, '2468.0','2470.0') ELSE source_flags_json END
           AS source_flags_json) FROM final_rows;
        CREATE TABLE prepared.diff_canonical_contract_parameters AS
            FROM prepared.canonical_contract_parameters
    """)

    def lit(value):
        return "'" + str(value).replace("'", "''") + "'"

    for schema, file in [
        ("rates", work / "rates/rates.duckdb"),
        ("prepared", work / "prepared/economics.duckdb"),
        ("sessions", work / "sessions/sessions.duckdb"),
        ("history_d", root / "history.duckdb"),
    ]:
        file.parent.mkdir(parents=True, exist_ok=True)
        db.execute(f"ATTACH {lit(file)} AS isolated")
        for (table,) in db.execute(f"SHOW TABLES FROM {schema}").fetchall():
            db.execute(f"CREATE TABLE isolated.{table} AS FROM {schema}.{table}")
        db.execute("DETACH isolated")
    # Redirect the absolute container paths, keeping the driver and SQL logic intact.
    sql = (candidate / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    sql_path = root / "staged.sql"
    sql_path.write_text(
        sql.replace("/policy/bounded-parameter-regimes.json", policy.as_posix().replace("'", "''")),
        encoding="utf-8",
    )
    driver = (candidate / "bench/resident_pair_economics.py").read_text(encoding="utf-8")
    entry = root / "staged.py"
    entry.write_text(
        driver.replace('"/bench/resident_pair_economics.sql"', repr(str(sql_path))).replace(
            "'/spill'", lit((out / "spill").as_posix())
        ),
        encoding="utf-8",
    )
    receipt = {}
    cfg = {"ops": {"moex_baseline_update": {"config": dict(fixture, refresh_window_days=123)}}}
    with monkeypatch.context() as patch:
        patch.setenv("RESIDENT_SESSION", "2026-12-15")
        patch.setenv("PAIR_NATIVE_PARENT", str(root / "history.duckdb"))
        patch.setitem(
            sys.modules,
            "native_append",
            SimpleNamespace(ROOT=root, read=lambda _: cfg, save=lambda _, obj: receipt.update(obj)),
        )
        patch.setitem(sys.modules, "night_paths", SimpleNamespace(local=Path, output=lambda: out))
        patch.setitem(sys.modules, "read_store", SimpleNamespace(ident=lambda k: f'"{k}"', lit=lit))
        patch.setitem(sys.modules, "resident_history", SimpleNamespace(ancestry_sql=lambda: None))
        runpy.run_path(str(entry))
    assert receipt["margin_states_sha256"] == fixture["margin_states_sha256"]
    assert receipt["margin_packet_rows"] == 1
    db.execute(f"ATTACH {lit(out / 'economics.duckdb')} AS readback (READ_ONLY)")
    assert db.execute("""SELECT contract_id,economics_session_date::VARCHAR
        FROM readback.changed""").fetchall() == [("NAZ6", "2026-12-14")]


def verify_risk_revision(db, candidate):
    sql = (candidate / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    linked = sql[sql.index("CREATE TEMP TABLE linked AS") : sql.index("CREATE TEMP TABLE base AS")]
    db.execute("""CREATE TEMP TABLE asof_risk AS FROM daily_risk
        WHERE assetcode<>'NASD' OR risk_session_date<DATE '2026-12-09';
        INSERT INTO asof_risk SELECT * REPLACE (
            0.1 AS mr1, TIMESTAMPTZ '2026-12-09 16:00:00+00' AS available_ts)
         FROM daily_risk WHERE assetcode='NASD' AND risk_session_date='2026-12-09'""")

    def projected(name):
        db.execute(re.sub(r"\blinked\b", name, linked.replace("daily_risk", "asof_risk")))
        return db.execute(f"""SELECT mr1 FROM {name}
            WHERE contract_id='NAZ6' AND trade_date='2026-12-14'""").fetchone()

    assert projected("prior") == (0.1,)
    db.execute("""INSERT INTO asof_risk SELECT * REPLACE (
           0.5 AS mr1, TIMESTAMPTZ '2026-12-16 16:00:00+00' AS available_ts)
         FROM daily_risk WHERE assetcode='NASD' AND risk_session_date='2026-12-14'""")
    assert projected("late") == (0.1,)
    db.execute("""UPDATE asof_risk SET available_ts=TIMESTAMPTZ '2026-12-14 16:00:00+00'
         WHERE assetcode='NASD' AND risk_session_date='2026-12-14'""")
    assert projected("timely") == (0.5,)
    db.execute("""INSERT INTO asof_risk SELECT * REPLACE (0.6 AS mr1)
         FROM asof_risk WHERE assetcode='NASD' AND risk_session_date='2026-12-14'""")
    with pytest.raises(pytest.importorskip("duckdb").Error, match="ambiguous contract economics"):
        projected("conflicting")


def verify_expiry_source(db, candidate):
    # A legacy extraction may have copied MATDATE into last_trade_date.
    # Retain that materialized value while dropping its authority.
    sql = (candidate / "bench/resident_pair_economics.sql").read_text(encoding="utf-8")
    spec = sql[sql.index("CREATE TEMP TABLE spec AS") : sql.index("CREATE TEMP TABLE calendar AS")]
    db.execute("""UPDATE prepared.canonical_contract_parameters
        SET source_id='moex_iss_futures_securities',
            raw_payload_json=json_object('MATDATE',last_trade_date)
        WHERE moex_secid='NAZ6' AND trade_date='2026-12-14'""")
    db.execute(spec.replace("TABLE spec AS", "TABLE copied_matdate AS"))
    assert db.execute("""SELECT last_trade_verified FROM copied_matdate
        WHERE contract_id='NAZ6' AND trade_date='2026-12-14'""").fetchone() == (False,)
    db.execute("""UPDATE prepared.canonical_contract_parameters
        SET raw_payload_json=json_object('LASTTRADEDATE',last_trade_date)
        WHERE moex_secid='NAZ6' AND trade_date='2026-12-14'""")
    db.execute(spec.replace("TABLE spec AS", "TABLE actual_last_trade AS"))
    assert db.execute("""SELECT last_trade_verified FROM actual_last_trade
        WHERE contract_id='NAZ6' AND trade_date='2026-12-14'""").fetchone() == (True,)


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


def test_pinned_duckdb_release(tmp_path, monkeypatch):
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
    pin = json.loads(current.read_bytes())["id"]
    assert pin in (PIN, PIN_17)
    publication = json.loads((folder / f"{pin}.json").read_bytes())
    encoded = json.dumps(publication, sort_keys=True, separators=(",", ":")).encode()
    assert hashlib.sha256(encoded).hexdigest() == pin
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
        verify_risk_revision(db, candidate)
        verify_expiry_source(db, candidate)
    with duckdb.connect(config=config) as db:
        fixture = synthetic_states(tmp_path / "synthetic.jsonl")
        assert replay(db, source, candidate, policy, fixture) == 0
        assert db.execute("""SELECT model_quality,margin_required_estimate FROM final_rows
            WHERE contract_id='NAZ6' AND economics_session_date='2026-12-14'
        """).fetchone() == ("unavailable", None)
    with duckdb.connect(config=config) as db:
        extended = synthetic_policy(policy, tmp_path / "synthetic-policy.json")
        assert replay(db, source, candidate, extended, fixture) == 0
        assert db.execute("""SELECT model_quality,margin_required_estimate FROM final_rows
            WHERE contract_id='NAZ6' AND economics_session_date='2026-12-14'
        """).fetchone() == ("scenario_no_k", pytest.approx(2057.6508430663916))
        verify_research(db, src, candidate, synthetic=True)
        verify_timeline_refresh(db, candidate, extended, fixture, monkeypatch)
    with duckdb.connect(config=config) as db:
        verify_closed_session(db, candidate)
        verify_risk_capture(db, candidate)
    assert json.loads(current.read_bytes())["id"] == pin
    assert dbfile.stat().st_mtime_ns == modified
