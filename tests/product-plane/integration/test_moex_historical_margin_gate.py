from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime

import pytest

from trading_advisor_3000.spark_jobs.canonical_bars_job import _create_spark_session
from trading_advisor_3000.spark_jobs.moex_contract_economics_job import (
    _fail_closed_on_missing_inputs,
    _margin_report,
    _with_margin_policy,
)


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark.sql")
    session = _create_spark_session("explicit-historical-margin-gate", "local[2]")
    yield session
    session.stop()


def _source(spark, *, later_official=False):
    extra = ", ('BR_LATER', '2026-09-01', 'BR', 1, 100D, 9900D)" if later_official else ""
    return spark.sql(
        "SELECT contract_id, CAST(day AS DATE) AS economics_session_date, "
        "assetcode, rank AS maturity_rank, formula AS margin_radius_adjusted, "
        "CAST(day AS TIMESTAMP) + INTERVAL 1 DAY AS effective_from_ts, "
        "CAST(NULL AS TIMESTAMP) AS effective_to_ts, "
        "date_add(CAST(day AS DATE), 1) AS effective_session_date, "
        "CAST(day AS TIMESTAMP) + INTERVAL 19 HOURS AS __contract_available_ts, "
        "CAST(day AS TIMESTAMP) + INTERVAL 19 HOURS AS __fx_capture_ts, "
        "CAST(day AS TIMESTAMP) + INTERVAL 20 HOURS AS __formula_available_ts, "
        "DATE '2026-12-15' AS expiration_date, 'USD' AS quote_currency, "
        "official AS official_initial_margin, 'mc' AS clearing_type, "
        "'canonical_session_calendar' AS effective_session_source, "
        "CAST(day AS TIMESTAMP) + INTERVAL 2 DAYS AS __session_end, "
        "1D AS min_step, 1D AS lot_volume, 1D AS fx_rate_to_rub, "
        "0.18D AS mr1, 100D AS last_settle_price, 1D AS step_price_rub, "
        "CAST(day AS TIMESTAMP) + INTERVAL 19 HOURS AS __fx_available_ts, "
        "TRUE AS __execution_admitted, 15D AS radius_pct, 'source' AS radius_source, "
        "'{}' AS source_flags_json, '{}' AS source_document_hashes_json, "
        "1D AS official_step_price FROM VALUES "
        "('BR_ONE', '2026-08-14', 'BR', 1, 100D, 200D), "
        "('BR_THREE', '2026-08-14', 'BR', 3, 100D, 400D), "
        "('BR_TAIL', '2026-08-14', 'BR', 2, 150D, CAST(NULL AS DOUBLE))"
        + extra
        + " AS input(contract_id, day, assetcode, rank, formula, official)"
    )


def test_raw_or_neighbour_margin_cannot_admit_money(spark):
    frame = _with_margin_policy(_source(spark, later_official=True))
    rows = {r.contract_id: r for r in frame.collect()}
    assert rows["BR_TAIL"].margin_required_estimate is None
    for row in rows.values():
        assert row.margin_calibration_factor is None
        assert row.official_initial_margin is None
        assert row.model_quality == "unavailable"


def _state(kind="scenario", **changes):
    state = {
        "kind": kind,
        "contract_id": "BR_TAIL",
        "assetcode": "BR",
        "clearing_type": "mc",
        "economics_session_date": "2026-08-14",
        "effective_session_date": "2026-08-15",
        "effective_from": "2026-08-15T00:00:00Z",
        "effective_to": "2026-08-15T20:50:00Z",
        "published_at": "2026-08-14T23:59:00Z",
        "observed_at": "2026-08-14T23:59:30Z",
        "source_hash": "a" * 64,
    }
    if kind == "official":
        state.update(initial_margin=201.25, imtime="2026-08-14T23:58:00Z")
    else:
        state.update(
            maturity_rank=2,
            last_trade_date="2026-12-15",
            normalized_spot=100.0,
            mr_current=0.18,
            mr_base=0.18,
            ir_up=0.1,
            ir_down=0.1,
            addon_up=0.011,
            addon_down=0.011,
            settle=100.0,
            center=100.0,
            min_step=1.0,
            step_price_rub=1.0,
            radius_pct=15.0,
        )
    return dict(state, **changes)


def _packets(*states):
    return {("BR_TAIL", "2026-08-14", "2026-08-15"): json.dumps(states)}


def test_intraday_revision_and_later_contract_cannot_change_opening_margin(spark):
    official = _state(
        "official",
        source_hash="b" * 64,
        published_at="2026-08-15T10:00:00Z",
        observed_at="2026-08-15T10:00:20Z",
    )
    receipts = _packets(_state(), official)
    frame = _with_margin_policy(_source(spark, later_official=True), margin_packets=receipts)
    rows = {r.contract_id: r for r in frame.collect()}
    tail = rows["BR_TAIL"]
    expected = (118 * math.exp(0.1 * 122 / 365) - 100 + 1.1) * 1.15
    assert tail.margin_required_estimate == pytest.approx(expected)
    assert tail.margin_required_no_buffer == tail.margin_required_estimate
    assert tail.model_quality == "scenario_no_k"
    assert tail.official_initial_margin is None
    assert tail.margin_calibration_factor is None
    first, second = json.loads(tail.source_flags_json)["margin_timeline"]
    assert first["amount"] == pytest.approx(expected)
    assert first["source_hash"] == "a" * 64
    switch = int(datetime.fromisoformat("2026-08-15T10:00:20+00:00").timestamp() * 1e6)
    assert first["end_us"] == second["start_us"] == switch
    assert second["amount"] == 201.25
    assert second["quality"] == "official_initial_margin"
    assert second["source_hash"] == "b" * 64
    assert (
        json.loads(tail.source_document_hashes_json)["margin_states"]
        == hashlib.sha256(next(iter(receipts.values())).encode()).hexdigest()
    )
    prior = _with_margin_policy(_source(spark), margin_packets=_packets(_state()))
    assert (
        prior.where("contract_id='BR_TAIL'").first().margin_required_estimate
        == tail.margin_required_estimate
    )
    assert all(r.model_quality == "unavailable" for cid, r in rows.items() if cid != "BR_TAIL")
    report = _margin_report(frame)
    assert report["scenario_margin_rows"] == 1
    assert report["unavailable_economics_rows"] == 3


def test_late_official_is_unavailable_at_open_and_still_requires_valid_evidence(spark):
    from pyspark.sql import functions as F

    packet = _packets(_state("official", observed_at="2026-08-15T10:00:20Z"))
    frame = _with_margin_policy(
        _source(spark).where("contract_id='BR_TAIL'"), margin_packets=packet
    )
    report = _margin_report(frame)
    assert report["unavailable_economics_rows"] == report["margin_timeline_rows"] == 1
    assert report["official_margin_rows"] == 0
    with pytest.raises(RuntimeError, match="margin evidence failure"):
        _margin_report(frame.withColumn("source_document_hashes_json", F.lit("{}")))
    flags = json.loads(frame.first().source_flags_json)
    flags["margin_timeline"] *= 2
    with pytest.raises(RuntimeError, match="margin evidence failure"):
        _margin_report(frame.withColumn("source_flags_json", F.lit(json.dumps(flags))))


def test_margin_requires_verified_matching_inputs(spark):
    from pyspark.sql import functions as F

    source = _source(spark).where("contract_id='BR_TAIL'")
    invalid = {
        "unknown_fx": ("__fx_capture_ts", None),
        "late_fx": ("__fx_capture_ts", "2026-08-15 00:01:00"),
        "unpublished_fx": ("__fx_available_ts", "2026-08-14 19:01:00"),
        "not_admitted": ("__execution_admitted", False),
        "late_document": ("__contract_available_ts", "2026-08-15 00:00:01"),
        "unknown_publication": ("__contract_available_ts", None),
        "late_formula": ("__formula_available_ts", "2026-08-15 00:01:00"),
        "expired": ("expiration_date", "2026-08-14"),
        "ended": ("effective_to_ts", "2026-08-15 00:00:00"),
        "stale": ("economics_session_date", "2026-08-13"),
        "clearing": ("clearing_type", "tc"),
        "fallback": ("effective_session_source", "calendar_day_fallback"),
        "gap": ("effective_session_source", "calendar_gap_fallback"),
        "unknown_end": ("__session_end", None),
        "regime": ("min_step", 0.1),
        "unknown_lot": ("lot_volume", None),
        "invalid_rate": ("fx_rate_to_rub", float("nan")),
        "unknown_quote": ("quote_currency", None),
        "unknown_mr": ("mr1", None),
        "maturity": ("maturity_rank", 1),
        "asset": ("assetcode", "OTHER"),
        "default_radius": ("radius_source", "policy_default"),
        "settle": ("last_settle_price", 101.0),
    }
    cases = spark.sql(
        "SELECT * FROM VALUES "
        + ",".join(f"('{case}')" for case in invalid)
        + " AS cases(scenario)"
    )
    frame = source.crossJoin(cases)
    for case, (name, value) in invalid.items():
        frame = frame.withColumn(
            name,
            F.when(
                F.col("scenario") == case, F.lit(value).cast(source.schema[name].dataType)
            ).otherwise(F.col(name)),
        )
    rejected = _with_margin_policy(frame, margin_packets=_packets(_state())).collect()
    assert {row.scenario for row in rejected} == set(invalid)
    for row in rejected:
        assert row.margin_required_estimate is None, row.scenario
        assert row.margin_calibration_factor is None, row.scenario
        assert row.model_quality == "unavailable", row.scenario
        assert json.loads(row.source_flags_json)["margin_timeline"] == [], row.scenario


def test_weekly_calendar_cannot_extend_a_daily_margin_receipt(spark, monkeypatch):
    from trading_advisor_3000.spark_jobs import moex_contract_economics_job as job

    calendar = spark.sql("""
        SELECT 'FUT_BR' AS instrument_id, * FROM VALUES
          ('1d',DATE '2026-08-15',TIMESTAMP '2026-08-15 07:00:00',TIMESTAMP '2026-08-15 20:50:00'),
          ('1w',DATE '2026-08-15',TIMESTAMP '2026-08-11 07:00:00',TIMESTAMP '2026-08-17 20:50:00'),
          ('1d',DATE '2026-08-16',TIMESTAMP '2026-08-16 07:00:00',TIMESTAMP '2026-08-16 20:50:00')
        AS schedule(timeframe,session_date,session_open_ts,session_close_ts)
    """)
    monkeypatch.setattr(job, "read_spark_delta", lambda *_: calendar)
    specs = spark.sql("SELECT 'FUT_BR' AS instrument_id, DATE '2026-08-14' AS trade_date")
    start, end = (
        job._with_effective_sessions(specs, canonical_session_calendar_path="test")
        .selectExpr("CAST(effective_from_ts AS STRING)", "CAST(__session_end AS STRING)")
        .first()
    )
    assert start == "2026-08-15 07:00:00"
    assert end == "2026-08-15 20:50:00.000001"


def test_rejects_receipt_outside_canonical_scope(spark):
    packets = {("BR_TYPO", "2026-08-14", "2026-08-15"): json.dumps([_state("official")])}
    with pytest.raises(ValueError, match="outside canonical"):
        _with_margin_policy(_source(spark), margin_packets=packets)


def test_native_rank_and_margin_ignore_inferred_specs_and_stop_at_close(spark, monkeypatch):
    from trading_advisor_3000.spark_jobs import moex_contract_economics_job as job

    raw = spark.sql("""
        SELECT 'TEST' assetcode, *, CAST(trade_date AS TIMESTAMP) fetched_at_utc,
            DATE '2026-11-01' last_del_date, 1D min_step, 1D lot_volume, 100D last_settle_price,
            'hash' source_document_hash, CAST(NULL AS STRING) quote_currency
        FROM VALUES
        ('OK',DATE '2026-08-13',DATE '2026-12-15','{"CURRENCYID":"RUB"}',1D),
        ('OK',DATE '2026-08-14',DATE '2026-12-15','{"CURRENCYID":"RUB"}',2D),
        ('GUESS',DATE '2026-08-14',DATE '2026-11-01','{}',1D),
        ('DEL',DATE '2026-08-14',NULL,'{"CURRENCYID":"RUB"}',1D),
        ('MAT',DATE '2026-08-14',DATE '2026-11-01','{"CURRENCYID":"RUB","MATDATE":"2026-11-01"}',1D)
        AS specs(moex_secid,trade_date,last_trade_date,raw_payload_json,official_step_price)
    """)
    calendar = spark.sql("""
        SELECT 'FUT_TEST' instrument_id,'1d' timeframe,session_date,
            CAST(session_date AS TIMESTAMP)+INTERVAL 7 HOURS session_open_ts,
            CAST(session_date AS TIMESTAMP)+INTERVAL 20 HOURS session_close_ts
        FROM VALUES (DATE '2026-08-14'),(DATE '2026-08-15') AS cal(session_date)
    """)
    fx = spark.sql("""
        SELECT rate_date, 'mc' clearing_type, 'RUB' base_currency,'RUB/RUB' fx_pair,
            CAST(rate_date AS TIMESTAMP) __fx_available_ts,
            CAST(rate_date AS TIMESTAMP) __fx_capture_ts,1D rate_to_rub,'fx' source_document_hash
        FROM VALUES (DATE '2026-08-13'),(DATE '2026-08-14') AS rates(rate_date)
    """)
    risk = spark.sql("""
        SELECT 'TEST' assetcode, DATE '2026-08-13' risk_session_date, 0.18D mr1,
            0.2D mr2,0.3D mr3,0D radius_pct,'source' radius_source,
            'x' source_limits_hash,'y' source_staticparams_hash,
            TIMESTAMP '2026-08-13 12:00:00' __risk_available_from_ts
    """)
    monkeypatch.setattr(
        job, "read_spark_delta", lambda _, path, **kw: raw if path == "raw" else calendar
    )
    receipts = {}
    for cid, day in [("OK", 14), ("OK", 15), ("GUESS", 15), ("DEL", 15), ("MAT", 15)]:
        origin, session = f"2026-08-{day - 1}", f"2026-08-{day}"
        state = _state(
            "official",
            contract_id=cid,
            assetcode="TEST",
            economics_session_date=origin,
            effective_session_date=session,
            effective_from=session + "T07:00:00Z",
            effective_to=session + "T20:50:00Z",
            imtime=session + "T06:35:00Z",
            published_at=session + "T06:40:00Z",
            observed_at=session + "T06:41:00Z",
        )
        receipts[cid, origin, session] = json.dumps([state])
    frame = job._economics_frame(
        job._contract_specs_frame(spark, "raw"),
        fx,
        risk,
        canonical_session_calendar_path="calendar",
        margin_packets=receipts,
    )
    rows = (
        frame.selectExpr(
            "*",
            "CAST(effective_from_ts AS STRING) AS start",
            "CAST(effective_to_ts AS STRING) AS end",
        )
        .orderBy("contract_id", "effective_from_ts")
        .collect()
    )
    rejected = [r for r in rows if r.contract_id != "OK"]
    assert {r.contract_id for r in rejected} == {"GUESS", "DEL", "MAT"}
    for r in rejected:
        assert r.maturity_rank is None and r.margin_required_estimate is None, r.contract_id
    first, second = [r for r in rows if r.contract_id == "OK"]
    assert first.maturity_rank == second.maturity_rank == 1
    assert first.margin_required_estimate == second.margin_required_estimate == 201.25
    assert first.end == second.start == "2026-08-15 07:00:00"
    flags = json.loads(first.source_flags_json)
    assert flags["margin_session_end"] == "2026-08-14T20:00:00.000001Z"
    assert (
        flags["margin_timeline"][0]["end_us"]
        == int(datetime.fromisoformat("2026-08-14T20:00:00+00:00").timestamp() * 1e6) + 1
    )


def test_official_requires_verified_session_interval(spark):
    from pyspark.sql import functions as F

    cases = spark.sql(
        "SELECT * FROM VALUES "
        "('day', 'calendar_day_fallback', true), "
        "('gap', 'calendar_gap_fallback', true), "
        "('open', 'canonical_session_calendar', false), "
        "('known', 'canonical_session_calendar', true) "
        "AS cases(scenario, provenance, closed)"
    )
    frame = (
        _source(spark)
        .where("contract_id='BR_TAIL'")
        .crossJoin(cases)
        .withColumn("effective_session_source", F.col("provenance"))
        .withColumn("__session_end", F.when(F.col("closed"), F.col("__session_end")))
    )
    result = _with_margin_policy(frame, margin_packets=_packets(_state("official"), _state()))
    rows = {r.scenario: r for r in result.collect()}
    assert rows["known"].official_initial_margin == 201.25
    assert rows["known"].margin_required_estimate == 201.25
    assert rows["known"].effective_to_ts == rows["known"]["__session_end"]
    for case in ("day", "gap", "open"):
        assert rows[case].official_initial_margin is None, case
        assert rows[case].margin_required_estimate is None, case
        assert rows[case].model_quality == "unavailable", case


@pytest.mark.parametrize(
    "column,value",
    [
        ("margin_calibration_factor", 1.0),
        ("margin_required_estimate", float("nan")),
        ("margin_required_estimate", float("inf")),
        ("margin_required_estimate", -1.0),
        ("margin_calibration_source", "unverified_source"),
        ("model_quality", "calibrated_nearest_rank"),
    ],
)
def test_no_calibration_or_unverified_amount_passes_report(spark, column, value):
    from pyspark.sql import functions as F

    frame = _with_margin_policy(_source(spark)).withColumn(column, F.lit(value))
    with pytest.raises(RuntimeError, match="margin evidence failure"):
        _margin_report(frame)


@pytest.mark.parametrize(
    "column,label",
    [
        ("min_step", "MINSTEP"),
        ("lot_volume", "LOTVOLUME"),
        ("fx_rate_to_rub", "FX"),
        ("mr1", "MR1"),
        ("last_settle_price", "LASTSETTLEPRICE"),
        ("step_price_rub", "STEPPRICE"),
    ],
)
def test_margin_unavailability_does_not_relax_other_required_inputs(spark, column, label):
    from pyspark.sql import functions as F

    frame = _with_margin_policy(_source(spark)).withColumn(
        column, F.when(F.col("contract_id") != "BR_TAIL", F.col(column))
    )
    with pytest.raises(RuntimeError, match=f"{label}=1"):
        _fail_closed_on_missing_inputs(frame)
