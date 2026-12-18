"""Independent cases for the DuckDB source overlay, no production inputs."""

import hashlib
import json
import runpy
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
ROOT = Path(__file__).resolve().parents[3] / "deployment/duckdb-production"
overlay = runpy.run_path(str(ROOT / "prepare_money_overlay.py"))
VALUES = (ROOT / "money_values.sql").read_text(encoding="utf-8")


@pytest.fixture()
def db(request, tmp_path):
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
                true last_trade_verified,NULL::VARCHAR raw_currency,
                DATE '2026-12-31' rule_valid_to,
                'canonical_session_intervals' effective_session_source,
                margin::DOUBLE official_initial_margin,
                1.0::DOUBLE min_step,41.0::DOUBLE lot_volume, 'USD' quote_currency,
                83.7995::DOUBLE fx_rate_to_rub,0.01::DOUBLE tick_value_quote,
                0.82000::DOUBLE official_step_price,'dated_official_tc' validation_method,
                1000.0::DOUBLE last_settle_price,0.10::DOUBLE mr1,0.0::DOUBLE radius_pct,
                'source' radius_source, trade_date risk_session_date,contract_observed available_ts,
                'USD/RUB' fx_pair,'fx' fx_hash,'rule' rule_id,'sha256:'||repeat('b',64) rule_doc,
                min_step rule_step,lot_volume rule_lot,'contract' source_document_hash,
                'limits' source_limits_hash,'static' source_staticparams_hash
            FROM (VALUES ('near',1,100),('target',2,NULL),('far',3,300)) x(id,r,margin);
        """)
        packets = getattr(request, "param", [])
        cfg = {}
        if packets:
            path = tmp_path / "states.jsonl"
            path.write_text(
                "".join(json.dumps(packet) + "\n" for packet in packets), encoding="utf-8"
            )
            cfg["margin_states_path"] = str(path)
            cfg["margin_states_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        overlay["install_margin_policy"](con, cfg)
        yield con


def packet(contract_id, *changes):
    identity = {
        "contract_id": contract_id,
        "economics_session_date": "2026-12-09",
        "effective_session_date": "2026-12-10",
    }
    state = {
        **identity,
        "kind": "official",
        "assetcode": "NA",
        "clearing_type": "mc",
        "effective_from": "2026-12-10T04:00:00Z",
        "effective_to": "2026-12-10T20:50:00Z",
        "imtime": "2026-12-10T03:25:00Z",
        "published_at": "2026-12-10T03:30:00Z",
        "observed_at": "2026-12-10T03:31:00Z",
        "source_hash": "a" * 64,
        "initial_margin": 111.0,
    }
    return {**identity, "states": [{**state, **update} for update in (changes or ({},))]}


def scenario():
    row = packet("target")
    s = row["states"][0]
    del s["imtime"], s["initial_margin"]
    s.update(
        kind="scenario",
        maturity_rank=2,
        last_trade_date="2026-12-14",
        normalized_spot=900.0,
        mr_base=0.1,
        mr_current=0.1,
        center=1000.0,
        ir_up=0.10,
        ir_down=0.10,
        addon_up=0.011,
        addon_down=0.011,
        settle=1000.0,
        min_step=1.0,
        step_price_rub=0.838,
        radius_pct=0.0,
    )
    return row


def target(db):
    db.execute(VALUES)
    return db.execute("""
        SELECT step_price_rub,tick_value_currency,margin_calibration_rank,margin_required_no_buffer,
               model_quality FROM valued WHERE contract_id='target'
    """).fetchone()


def test_mc_uses_dated_quote_tick_and_five_place_half_up(db):
    # 83.7995 × 0.01 = 0.837995. TC used another rate. Neither adjacent
    # series nor undated INITIALMARGIN in the prepared file proves today's margin.
    assert target(db) == (0.838, 0.01, None, None, "unavailable")
    for flags, hashes in db.execute("SELECT flags,hashes FROM valued").fetchall():
        assert json.loads(flags)["margin_timeline"] == []
        assert "margin_states" not in json.loads(hashes)
    assert db.execute("""SELECT DISTINCT official_initial_margin,margin_required_no_buffer,
      margin_calibration_factor,margin_calibration_source,margin_calibration_as_of_date
      FROM valued""").fetchall() == [(None, None, None, None, None)]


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


@pytest.mark.parametrize("db", [[packet("near")]], indirect=True)
def test_late_contract_cannot_change_rank_or_margin(db):
    db.execute("""INSERT INTO linked
      SELECT * REPLACE ('late' AS contract_id, expiration_date + 1 AS expiration_date,
       effective_from_ts + INTERVAL 1 SECOND AS contract_observed)
      FROM linked WHERE contract_id='near'""")
    assert target(db)[2:] == (None, None, "unavailable")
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


def test_old_economics_cannot_be_carried_into_v8(db):
    db.execute("""SET VARIABLE model='v8';
        CREATE TEMP TABLE combined AS SELECT 'v7' model_version;""")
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
        "UPDATE linked SET last_trade_verified=false",
        "UPDATE linked SET rule_valid_to=trade_date-1",
        "UPDATE linked SET raw_currency='USD',rule_valid_to=trade_date-1,official_step_price=NULL",
        "UPDATE linked SET raw_currency='USD',rule_doc=NULL,official_step_price=NULL",
        "UPDATE linked SET raw_currency='RUB'",
        "UPDATE linked SET validation_method=NULL",
        "UPDATE linked SET rule_doc=NULL",
    ],
)
@pytest.mark.parametrize("db", [[packet("near"), scenario()]], indirect=True)
def test_official_margin_requires_an_observed_session_window(db, change):
    db.execute(change)
    db.execute(VALUES)
    assert db.execute("""
        SELECT contract_id,official_initial_margin,margin_required_no_buffer,model_quality
        FROM valued ORDER BY contract_id
    """).fetchall() == [(key, None, None, "unavailable") for key in ("far", "near", "target")]


@pytest.mark.parametrize("db", [[packet("far"), scenario()]], indirect=True)
def test_official_margin_does_not_depend_on_risk_publication(db):
    db.execute("UPDATE linked SET available_ts=NULL")
    db.execute(VALUES)
    assert db.execute("""
        SELECT contract_id,margin_required_no_buffer FROM valued ORDER BY contract_id
    """).fetchall() == [("far", 111), ("near", None), ("target", None)]


@pytest.mark.parametrize(
    "change",
    [
        "available_ts=effective_from_ts+interval 1 microsecond",
        "radius_source='policy_default'",
        "source_staticparams_hash=NULL",
        "source_limits_hash=NULL",
        "expiration_date=trade_date",
        "contract_admitted=false",
        "contract_observed=effective_from_ts+interval 1 microsecond",
    ],
)
@pytest.mark.parametrize("db", [[scenario()]], indirect=True)
def test_scenario_rejects_unproven_evidence(db, change):
    db.execute(f"UPDATE linked SET {change} WHERE contract_id='target'")
    assert target(db)[2:] == (None, None, "unavailable")
    assert at_fill(db, "11:02:00") is None


def test_state_file_requires_matching_pin(tmp_path):
    path = tmp_path / "margin.jsonl"
    path.write_text(json.dumps(scenario()), encoding="utf-8")
    cfg = {"margin_states_path": str(path)}
    with duckdb.connect() as con:
        with pytest.raises(ValueError, match="absolute"):
            overlay["install_margin_policy"](con, {"margin_states_path": path.name})
        with pytest.raises(ValueError, match="supplied together"):
            overlay["install_margin_policy"](con, cfg)
        with pytest.raises(ValueError, match="SHA-256 mismatch"):
            overlay["install_margin_policy"](con, dict(cfg, margin_states_sha256="b" * 64))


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
        assert target(db) == (0.838, 0.01, None, None, "unavailable")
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


@pytest.mark.parametrize("db", [[packet("near"), scenario()]], indirect=True)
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


@pytest.mark.parametrize("db", [[scenario()]], indirect=True)
def test_second_month_uses_ir_and_addon_instead_of_another_contract(db):
    # [(1000 + 0.1 * 900) exp(0.1 * 4/365) - 1000 + .011 * 900] * .838
    assert target(db) == (0.838, 0.01, None, pytest.approx(84.717756917), "scenario_no_k")
    flags, hashes = db.execute("""
        SELECT flags,hashes FROM valued WHERE contract_id='target'
    """).fetchone()
    assert json.loads(flags)["margin_timeline"][0]["quality"] == "scenario_no_k"
    assert json.loads(flags)["margin_session_end"] == "2026-12-10T20:50:00.000001Z"
    assert len(json.loads(hashes)["margin_states"]) == 64


def at_fill(db, end, close="20:50:00"):
    return db.execute(
        f"""SELECT {overlay["MARGIN_AT_FILL"]} FROM (
        SELECT flags source_flags_json, hashes source_document_hashes_json,
          'moex_contract_economics_v8' model_version,session_end effective_to_ts,
          effective_from_ts,effective_session_date,margin_calibration_factor,margin_calibration_rank,
          margin_calibration_as_of_date,margin_calibration_source
        FROM valued WHERE contract_id='target') e
        CROSS JOIN (SELECT ?::TIMESTAMPTZ bar_end_ts) v
        CROSS JOIN (SELECT DATE '2026-12-10' session_date,?::TIMESTAMPTZ session_close_ts) cal""",
        ["2026-12-10 " + end + "+00", "2026-12-10 " + close + "+00"],
    ).fetchone()[0]


@pytest.mark.parametrize(
    "db",
    [
        [
            packet(
                "target",
                {},
                dict(
                    initial_margin=156,
                    imtime="2026-12-10T11:00:00Z",
                    effective_from="2026-12-10T11:00:00Z",
                    published_at="2026-12-10T11:01:00Z",
                    observed_at="2026-12-10T11:02:00Z",
                    source_hash="b" * 64,
                ),
            )
        ]
    ],
    indirect=True,
)
def test_same_daily_amount_does_not_hide_intraday_changes(db):
    assert target(db)[2:] == (None, 111, "official_initial_margin")
    assert at_fill(db, "10:59:59") == 111
    assert at_fill(db, "11:01:59.999999") == 111
    assert at_fill(db, "11:02:00") == 156
    assert at_fill(db, "23:59:59", "10:59:59") == 111
    assert at_fill(db, "20:50:00") is None


@pytest.mark.parametrize("db", [[packet("target")]], indirect=True)
def test_margin_session_cannot_outlast_price_interval_even_for_an_earlier_fill(db):
    target(db)
    assert at_fill(db, "11:02:00") == 111
    db.execute("""UPDATE valued SET flags=json_merge_patch(flags::JSON,
        json_object('margin_session_end','2026-12-10T20:50:00.000002Z'))
        WHERE contract_id='target'""")
    assert at_fill(db, "11:02:00") is None


@pytest.mark.parametrize(
    "db", [[packet("target", dict(observed_at="2026-12-10T09:00:00Z"))]], indirect=True
)
def test_intraday_announcement_is_usable_only_from_capture(db):
    assert target(db)[2:] == (None, None, "unavailable")
    assert at_fill(db, "08:59:59") is None
    assert at_fill(db, "09:00:00") == 111


@pytest.mark.parametrize("db", [[packet("orphan")]], indirect=True)
def test_mismatched_refresh_window_is_not_silently_discarded(db):
    with pytest.raises(duckdb.Error, match="out-of-scope margin packet"):
        target(db)


def test_native_projection_never_clones_opening_margin_or_uses_ambiguous_evidence():
    with duckdb.connect() as con:
        con.execute("""
          CREATE TABLE valued AS SELECT 'target' contract_id,'{}' flags,
            json_object('margin_states',repeat('a',64)) hashes,
            500 margin_required_estimate, DATE '2026-12-10' effective_session_date,
            NULL::DOUBLE margin_calibration_factor,NULL::INTEGER margin_calibration_rank,
            NULL::DATE margin_calibration_as_of_date,NULL::VARCHAR margin_calibration_source,
            TIMESTAMPTZ '2026-12-10 04:00:00+00' effective_from_ts,
            TIMESTAMPTZ '2026-12-10 20:50:00+00' session_end""")
        assert at_fill(con, "11:02:00") is None
        row = dict(
            start_us=1796875200000000,
            end_us=1796935800000000,
            amount=160,
            quality="official_initial_margin",
            source_hash="e" * 64,
        )
        con.execute("UPDATE valued SET flags=?", [json.dumps(dict(margin_timeline=[row]))])
        assert at_fill(con, "11:02:00") is None

        def flags(*items):
            return json.dumps(
                dict(margin_session_end="2026-12-10T20:50:00.000000Z", margin_timeline=items)
            )

        con.execute("UPDATE valued SET flags=?", [flags(row)])
        assert at_fill(con, "11:02:00") == 160
        con.execute("UPDATE valued SET flags=?", [flags(row, row)])
        with pytest.raises(duckdb.Error, match="ambiguous margin"):
            at_fill(con, "11:02:00")
        for bad in [
            dict(row, end_us=row["start_us"]),
            dict(row, amount=0),
            dict(row, start_us=0),
            dict(row, source_hash="foreign"),
        ]:
            con.execute("UPDATE valued SET flags=?", [flags(bad)])
            with pytest.raises(duckdb.Error, match="invalid margin"):
                at_fill(con, "11:02:00")
        con.execute(
            "UPDATE valued SET flags=?,margin_calibration_factor=1",
            [flags(row)],
        )
        assert at_fill(con, "11:02:00") is None
