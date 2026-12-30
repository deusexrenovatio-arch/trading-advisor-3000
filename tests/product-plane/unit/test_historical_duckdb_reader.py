"""Frozen evidence stays independently verifiable after retiring the old strategy runner."""

import hashlib
import json
import runpy
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
MODULE = (
    Path(__file__).resolve().parents[3] / "deployment/duckdb-production/verify_frozen_margin.py"
)
app = runpy.run_path(str(MODULE))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_frozen_inputs_require_the_reviewed_receipt_and_catalog(tmp_path):
    db = tmp_path / "market.duckdb"
    db.write_bytes(b"test-catalog")
    packet = tmp_path / "pack"
    packet.mkdir()
    amounts = packet / "economics.csv"
    amounts.write_text("test")
    receipt = packet / "receipt.json"
    receipt.write_text(
        json.dumps(
            dict(
                mode="historical_reconstruction",
                price_lookahead=False,
                strict_admissible=False,
                outputs={"economics.csv": {"sha256": digest(amounts)}},
                extraction_sha256=digest(db),
                generation="a" * 64,
                output_rows=1,
            )
        )
    )
    check = app["check_inputs"]
    approved = digest(receipt)
    assert check(tmp_path, approved)["generation"] == "a" * 64
    with pytest.raises(ValueError):
        check(tmp_path, "0" * 64)
    for path in (db, amounts, receipt):
        old = path.read_bytes()
        path.write_bytes(old + b" ")
        with pytest.raises(ValueError):
            check(tmp_path, approved)
        path.write_bytes(old)
    (tmp_path / "market.duckdb.wal").touch()
    with pytest.raises(ValueError):
        check(tmp_path, approved)


def test_daily_binding_rejects_late_prices_mixed_units_and_missing_risk():
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE money AS SELECT 'FUT_BR' instrument_id,'BRF7' contract_id,
          DATE '2026-12-17' session_date,DATE '2026-12-16' economics_session_date,
          0.01::DOUBLE min_step,8.37233::DOUBLE step_price_rub,10::DOUBLE lot_volume,
          0.1::DOUBLE tick_value_currency,83.7233::DOUBLE fx_rate_to_rub,
           85.59::DOUBLE last_settle_price,
          15313.23::DOUBLE margin_rub,'historical_iss' quality,repeat('a',64) source_sha256""")
        validate = app["validate_money"]
        validate(db, 1)
        for error in (
            "min_step=NULL",
            "lot_volume=0",
            "fx_rate_to_rub='NaN'",
            "margin_rub='Infinity'",
            "margin_rub=0",
            "step_price_rub=8.33",
            "quality='official_initial_margin'",
            "source_sha256=''",
            "economics_session_date=session_date",
        ):
            db.execute("BEGIN")
            db.execute(f"UPDATE money SET {error}")
            with pytest.raises(ValueError):
                validate(db, 1)
            db.execute("ROLLBACK")
        db.execute("INSERT INTO money SELECT * FROM money")
        with pytest.raises(ValueError):
            validate(db, 2)


def test_weekend_interval_roll_and_liquidity(tmp_path):
    database = tmp_path / "market.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute("""
        CREATE TABLE research_bar_views AS SELECT
            'source' dataset_version,'pit_active_front' contour_id,'FUT_MXI' instrument_id,
            'continuous_front' series_mode,'15m' timeframe,d::DATE session_date,
            d::TIMESTAMP ts, d::TIMESTAMP session_open_ts,
            d::TIMESTAMP+INTERVAL 1 HOUR session_close_ts,
            d::TIMESTAMP+INTERVAL 899 SECOND bar_end_ts, 4 bar_usage_flags, 1 volume,
            c||'@MOEX' contract_id,c||'@MOEX' active_contract_id, epoch_id roll_epoch,
            2500 execution_close, 2500 native_close, 9 execution_step_price_rub,
            9 execution_lot_volume, 9 execution_tick_value_currency,
            9 execution_margin_required_estimate, 9 execution_margin_buffer_pct,
            d::TIMESTAMP economics_effective_from_ts,'v6' economics_model_version
        FROM (VALUES ('2026-03-16','MMH6',1),('2026-03-17','MMM6',2)) t(d,c,epoch_id);
        CREATE TABLE canonical_contract_economics AS SELECT
            instrument_id,split_part(contract_id,'@',1) contract_id,
            DATE '2026-03-13' economics_session_date,
            CASE WHEN roll_epoch=1 THEN DATE '2026-03-14' ELSE DATE '2026-03-17' END
              effective_session_date,
            TIMESTAMP '2026-03-14' effective_from_ts,TIMESTAMP '2026-03-18' effective_to_ts,
            DATE '2026-03-31' expiration_date, 2480 last_settle_price, 0.05 min_step,
            1 lot_volume,'RUB' quote_currency FROM research_bar_views;
        CREATE TABLE money AS SELECT *,effective_session_date session_date, 1 fx_rate_to_rub,
            0.50 step_price_rub,0.50 tick_value_currency,2000 margin_rub,'historical_rms' quality,
            repeat('a',64) source_sha256 FROM canonical_contract_economics;
        CREATE TABLE raw_moex_indicative_fx_rates(
            trade_date DATE, trade_time VARCHAR, fx_pair VARCHAR,clearing_type VARCHAR,rate DOUBLE);
        CREATE TABLE continuous_front_roll_events AS SELECT
            instrument_id,timeframe,dataset_version,active_contract_id old_contract_id,
            ts decision_ts, ts last_old_bar_ts,
            TIMESTAMP '2026-03-17' effective_ts, TIMESTAMP '2026-03-17' first_new_bar_ts,
            'MMM6@MOEX' new_contract_id,
            'calendar_expiry_v1' roll_reason,
            'front_calendar_expiry_t2_session_0900_2350_v1' roll_policy_version
            FROM research_bar_views WHERE roll_epoch=1;
        """)

        def select():
            return app["select_bars"](db, "FUT_MXI", "15m", date(2026, 3, 16), date(2026, 3, 17))

        assert app["select_bars"](db, "FUT_MXI", "15m", date(2026, 3, 16), date(2026, 3, 16)) == (
            "source",
            1,
        )
        assert select() == ("source", 2)
        assert db.sql("""SELECT execution_roll_exit, execution_step_price_rub,
             execution_margin_required_estimate FROM history ORDER BY ts""").fetchall() == [
            (True, 0.5, 2000),
            (False, 0.5, 2000),
        ]
        for statement in (
            "UPDATE money SET min_step=0.5",
            "UPDATE money SET last_settle_price=2481",
            "UPDATE research_bar_views SET volume=0",
            "DELETE FROM continuous_front_roll_events",
            "UPDATE continuous_front_roll_events SET new_contract_id='OTHER'",
            "UPDATE canonical_contract_economics SET effective_to_ts=TIMESTAMP '2026-03-16'",
        ):
            db.execute("BEGIN")
            db.execute(statement)
            with pytest.raises(ValueError, match="unverified slice"):
                select()
            db.execute("ROLLBACK")

        packet = tmp_path / "pack"
        packet.mkdir()
        amounts = packet / "economics.csv"
        db.execute("COPY money TO ? (FORMAT CSV, HEADER)", [str(amounts)])
        db.execute("DROP TABLE money")

    receipt = packet / "receipt.json"
    receipt.write_text(
        json.dumps(
            {
                "mode": "historical_reconstruction",
                "price_lookahead": False,
                "strict_admissible": False,
                "generation": "a" * 64,
                "output_rows": 2,
                "outputs": {"economics.csv": {"sha256": digest(amounts)}},
                "extraction_sha256": digest(database),
            }
        )
    )
    before = {p: digest(p) for p in tmp_path.rglob("*") if p.is_file()}
    command = [
        sys.executable,
        "-E",
        "-P",
        "-B",
        str(MODULE),
        "--duckdb",
        str(Path(duckdb.__file__).resolve().parents[1]),
        "--root",
        str(tmp_path),
        "--receipt-sha256",
        digest(receipt),
        "--instrument",
        "FUT_MXI",
        "--timeframe",
        "15m",
        "--start",
        "2026-03-16",
        "--end",
        "2026-03-17",
    ]
    result = json.loads(subprocess.check_output(command))
    assert result["bars"] == 2 and result["projection_allowed"] is False
    assert result["sessions"][0]["roll_exits"] == 1
    assert result["sessions"][1]["margin_rub"] == 2000
    assert result["receipt_sha256"] == digest(receipt)
    assert {p: digest(p) for p in tmp_path.rglob("*") if p.is_file()} == before
