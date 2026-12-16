"""Independent cases for the DuckDB source overlay, no production inputs."""

import runpy
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
ROOT = Path(__file__).resolve().parents[3] / "deployment/duckdb-production"
overlay = runpy.run_path(str(ROOT / "prepare_money_overlay.py"))
VALUES = (ROOT / "money_values.sql").read_text(encoding="utf-8")


@pytest.fixture()
def db():
    with duckdb.connect() as con:
        con.execute("""
            SET TimeZone='UTC';
            SET VARIABLE calibration=NULL::DATE;
            CREATE SCHEMA rates;
            CREATE TABLE rates.raw_moex_indicative_fx_rates AS SELECT
               DATE '2026-12-09' trade_date, '19:00:00' trade_time,
               TIMESTAMPTZ '2026-12-09 16:01:00+00' fetched_at_utc,
               'USD/RUB' fx_pair,'mc' clearing_type,83.7995::DOUBLE rate,'fx' source_document_hash;
            CREATE TEMP TABLE calendar AS SELECT 'FUT_NA' instrument_id,
                 DATE '2026-12-10' session_date,
                 TIMESTAMPTZ '2026-12-10 04:00:00+00' open_ts,
                 TIMESTAMPTZ '2026-12-10 20:50:00+00' close_ts;
            CREATE TEMP TABLE linked AS
            SELECT id contract_id, 'FUT_NA' instrument_id, r maturity_rank, 'NA' assetcode,
                DATE '2026-12-09' trade_date,DATE '2026-12-10' effective_session_date,
                TIMESTAMPTZ '2026-12-10 04:00:00+00' effective_from_ts,
                TIMESTAMPTZ '2026-12-09 17:00:00+00' contract_observed,
                true contract_admitted,DATE '2026-12-10'+2*r expiration_date,
                'canonical_session_intervals' effective_session_source,
                margin::DOUBLE official_initial_margin,
                1.0::DOUBLE min_step,41.0::DOUBLE lot_volume, 'USD' quote_currency,
                83.7995::DOUBLE fx_rate_to_rub,0.01::DOUBLE tick_value_quote,
                0.82000::DOUBLE official_step_price,'dated_official_tc' validation_method,
                1000.0::DOUBLE last_settle_price,0.10::DOUBLE mr1,0.0::DOUBLE radius_pct,
                'risk' radius_source, trade_date risk_session_date,contract_observed available_ts,
                'USD/RUB' fx_pair,'fx' fx_hash,'rule' rule_id,'doc' rule_doc,
                min_step rule_step,lot_volume rule_lot,'contract' source_document_hash,
                'limits' source_limits_hash,'static' source_staticparams_hash
            FROM (VALUES ('near',1,100),('target',2,NULL),('far',3,300)) x(id,r,margin);
        """)
        yield con


def target(db):
    db.execute(VALUES)
    return db.execute("""
        SELECT step_price_rub,tick_value_currency,margin_calibration_rank,margin_required_no_buffer,
               model_quality FROM valued WHERE contract_id='target'
    """).fetchone()


def test_mc_uses_dated_quote_tick_and_five_place_half_up(db):
    # 83.7995 × 0.01 = 0.837995. TC used another rate. Equal risk formulas and
    # a rank tie select the lower eligible donor, giving 100 RUB.
    assert target(db) == (0.838, 0.01, 1, 100, "calibrated_nearest_rank")
    assert db.execute("""SELECT margin_required_no_buffer,margin_calibration_as_of_date
        FROM valued WHERE contract_id='far'""").fetchone() == (300, None)


@pytest.mark.parametrize(
    "change",
    [
        "SET VARIABLE calibration=DATE '2026-12-11'",
        "UPDATE linked SET contract_observed=effective_from_ts+interval 1 second "
        "WHERE contract_id!='target'",
        "UPDATE calendar SET close_ts=NULL",
        "UPDATE linked SET available_ts=effective_from_ts+interval 1 second",
        "UPDATE linked SET lot_volume=99 WHERE contract_id='target'",
        "UPDATE linked SET expiration_date=trade_date",
        "UPDATE linked SET effective_session_date=DATE '2026-12-11' WHERE contract_id='target'",
    ],
)
def test_unproven_margin_has_no_fallback(db, change):
    db.execute(change)
    assert target(db)[2:] == (None, None, "unavailable")


def test_late_rate_rejected(db):
    db.execute("UPDATE linked SET effective_from_ts=TIMESTAMPTZ '2026-12-09 15:59:59+00'")
    with pytest.raises(duckdb.Error, match="invalid or ambiguous tick"):
        target(db)


def test_no_observed_schedule_fallback(db):
    with pytest.raises(duckdb.Error, match="calendar_roll_schedule"):
        db.execute(overlay["schedule_sql"](None))


def test_guarded_projection_rejects_source_drift():
    with pytest.raises(ValueError, match="source drift"):
        overlay["research"]("SELECT * FROM unknown")


def test_late_contract_cannot_change_rank_or_margin(db):
    db.execute("""INSERT INTO linked
      SELECT * REPLACE ('late' AS contract_id, expiration_date + 1 AS expiration_date,
       effective_from_ts + INTERVAL 1 SECOND AS contract_observed)
      FROM linked WHERE contract_id='near'""")
    assert target(db)[2:] == (1, 100, "calibrated_nearest_rank")
    late = db.execute("SELECT maturity_rank FROM valued WHERE contract_id='late'")
    assert late.fetchone() == (None,)


@pytest.mark.parametrize("with_successor", [True, False])
@pytest.mark.parametrize("contract_id", ["near", "target"])
def test_margin_stops_at_session_boundary(db, with_successor, contract_id):
    target(db)
    db.execute(
        """
        SET VARIABLE model='test';
        CREATE TEMP TABLE combined AS
        SELECT *, trade_date economics_session_date,
         'mc' clearing_type, NULL::TIMESTAMPTZ AS effective_to_ts, 'test' AS model_version
         FROM valued WHERE contract_id=?;
    """,
        [contract_id],
    )
    end = "2026-12-10 20:50:00.000001+00"
    if with_successor:
        end = "2026-12-11 04:00:00+00"
        db.execute(
            """INSERT INTO calendar VALUES
            ('FUT_NA','2026-12-11',?,'2026-12-11 20:50:00+00')""",
            [end],
        )
    db.execute(overlay["FINAL_ROWS"])
    actual = db.execute("SELECT effective_to_ts=?::TIMESTAMPTZ FROM final_rows", [end])
    assert actual.fetchone() == (True,)


def test_old_economics_cannot_be_carried_into_v7(db):
    db.execute("""SET VARIABLE model='v7';
        CREATE TEMP TABLE combined AS SELECT 'v6' model_version;""")
    with pytest.raises(duckdb.Error, match="migration required"):
        db.execute(overlay["FINAL_ROWS"])


@pytest.mark.parametrize(
    "change",
    [
        "UPDATE calendar SET open_ts=NULL",
        "UPDATE calendar SET close_ts=NULL",
        "UPDATE calendar SET close_ts=open_ts",
        "UPDATE linked SET effective_from_ts=effective_from_ts-interval 1 hour",
        "UPDATE linked SET effective_session_source='calendar_gap_fallback'",
    ],
)
def test_official_margin_requires_an_observed_session_window(db, change):
    db.execute(change)
    db.execute(VALUES)
    assert db.execute("""
        SELECT contract_id,official_initial_margin,margin_required_no_buffer,model_quality
        FROM valued ORDER BY contract_id
    """).fetchall() == [(key, None, None, "unavailable") for key in ("far", "near", "target")]


def test_official_margin_does_not_depend_on_risk_publication(db):
    db.execute("UPDATE linked SET available_ts=NULL")
    db.execute(VALUES)
    assert db.execute("""
        SELECT contract_id,margin_required_no_buffer FROM valued ORDER BY contract_id
    """).fetchall() == [("far", 300), ("near", 100), ("target", None)]


@pytest.mark.parametrize("conflict", [True, False])
def test_fx_revision_cannot_reprice_a_past_session(db, conflict):
    db.execute(
        """
        INSERT INTO rates.raw_moex_indicative_fx_rates
        SELECT * REPLACE (fetched_at_utc + ? * INTERVAL 1 DAY AS fetched_at_utc,
                          99.0 AS rate, 'revision' AS source_document_hash)
        FROM rates.raw_moex_indicative_fx_rates
    """,
        [0 if conflict else 2],
    )
    db.execute("UPDATE linked SET fx_rate_to_rub=99, fx_hash='revision'")
    if conflict:
        with pytest.raises(duckdb.Error, match="ambiguous"):
            target(db)
    else:
        assert target(db) == (0.838, 0.01, 1, 100, "calibrated_nearest_rank")
        assert db.execute("SELECT DISTINCT fx_hash,fx_rate_to_rub FROM valued").fetchall() == [
            ("fx", 83.7995)
        ]


@pytest.mark.parametrize(
    "change",
    [
        "fetched_at_utc=NULL",
        "fetched_at_utc=trade_date::TIMESTAMPTZ",
        "trade_time=NULL",
        "trade_time='unknown'",
    ],
)
def test_fixing_requires_a_proven_clock(db, change):
    db.execute(f"UPDATE rates.raw_moex_indicative_fx_rates SET {change}")
    with pytest.raises(duckdb.Error, match="invalid or ambiguous tick"):
        target(db)


def test_replaced_raw_fixing_cannot_fund_or_mark_a_position(db):
    db.execute("""
        UPDATE rates.raw_moex_indicative_fx_rates SET
            rate=99, source_document_hash='revision', fetched_at_utc=fetched_at_utc+interval 3 day;
        UPDATE linked SET fx_hash='revision', fx_rate_to_rub=99;
    """)
    db.execute(VALUES)
    assert db.execute("""
        SELECT count(*) FROM valued WHERE (flags::JSON->>'fx_capture_ts')::TIMESTAMPTZ
           > effective_from_ts AND maturity_rank IS NOT NULL
    """).fetchone() == (3,)

    assert db.execute(
        "SELECT DISTINCT margin_required_no_buffer,model_quality FROM valued"
    ).fetchall() == [(None, "unavailable")]
