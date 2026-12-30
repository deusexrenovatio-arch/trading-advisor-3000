"""Validate a frozen DuckDB margin evidence packet and report session checks on stdout."""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from pathlib import Path

CONTOUR = "pit_active_front"
# The frozen moex_bar_usage_v1 evidence encodes exit eligibility in bit 2.
EXIT_ALLOWED = 4
QUALITY = (
    "historical_iss",
    "historical_rms",
    "historical_initial_ir",
    "historical_initial_radius",
    "historical_initial_ir_notice",
)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check_inputs(root: Path, receipt_sha256: str):
    body = (root / "pack/receipt.json").read_bytes()
    if hashlib.sha256(body).hexdigest() != receipt_sha256:
        raise ValueError("unapproved historical receipt")
    receipt = json.loads(body)
    db = root / "market.duckdb"
    if (
        receipt.get("mode") != "historical_reconstruction"
        or receipt.get("strict_admissible") is not False
        or receipt.get("price_lookahead") is not False
        or db.is_symlink()
        or db.stat().st_nlink != 1
        or db.with_suffix(".duckdb.wal").exists()
        or sha(root / "pack/economics.csv") != receipt["outputs"]["economics.csv"]["sha256"]
        or sha(db) != receipt["extraction_sha256"]
    ):
        raise ValueError("changed historical inputs or unsealed catalog")
    return receipt


def validate_money(db, expected: int):
    numbers = (
        "min_step",
        "step_price_rub",
        "lot_volume",
        "tick_value_currency",
        "fx_rate_to_rub",
        "last_settle_price",
        "margin_rub",
    )
    valid = " AND ".join(f"isfinite({k}) AND {k}>0" for k in numbers)
    rows, unique, accepted = db.execute(f"""
        SELECT count(*), count(DISTINCT (instrument_id,contract_id,session_date)),
        count(*) FILTER(WHERE {valid}
          AND abs(step_price_rub - tick_value_currency * fx_rate_to_rub) <= 0.0000050001
          AND quality IN {QUALITY}
          AND regexp_full_match(source_sha256,'[0-9a-f]{{64}}')
          AND length(contract_id)>0 AND length(instrument_id)>0
          AND economics_session_date < session_date)
        FROM money""").fetchall()[0]
    if not (expected > 0 and rows == unique == accepted == expected):
        raise ValueError("invalid or duplicate historical money rows")


def load_money(db, root, receipt):
    import pyarrow as pa
    import pyarrow.csv as csv

    raw = (root / "pack/economics.csv").read_bytes()
    if hashlib.sha256(raw).hexdigest() != receipt["outputs"]["economics.csv"]["sha256"]:
        raise ValueError("changed packet")
    data = csv.read_csv(
        pa.BufferReader(raw),
        convert_options=csv.ConvertOptions(
            column_types={"session_date": pa.date32(), "economics_session_date": pa.date32()}
        ),
    )
    db.register("money", data)
    validate_money(db, receipt["output_rows"])


def select_bars(db, instrument, timeframe, start, end):
    """Validate every requested execution close against the sealed packet."""
    lo, hi = db.execute("SELECT min(session_date),max(session_date) FROM money").fetchall()[0]
    if start < lo or end > hi:
        raise ValueError(f"outside frozen historical range {lo}..{hi}")
    db.execute(
        """CREATE OR REPLACE TEMP TABLE chosen AS
        SELECT dataset_version, instrument_id, contract_id, active_contract_id, series_mode,
               timeframe, ts, session_date, session_open_ts, session_close_ts, bar_end_ts,
               volume, bar_usage_flags, roll_epoch, execution_close, native_close
        FROM research_bar_views
        WHERE contour_id=? AND instrument_id=? AND timeframe=? AND session_date BETWEEN ? AND ?
    """,
        [CONTOUR, instrument, timeframe, start, end],
    )
    count, unique, source, versions = db.execute("""SELECT count(*),count(DISTINCT ts),
                min(dataset_version),count(DISTINCT dataset_version) FROM chosen""").fetchall()[0]
    if not count or count != unique or versions != 1:
        raise ValueError("empty or ambiguous historical series")
    db.execute(
        """CREATE OR REPLACE TEMP TABLE history AS
        SELECT b.ts, b.session_date, b.active_contract_id, b.volume,
           b.bar_usage_flags, b.roll_epoch,
           m.min_step AS execution_min_step, m.step_price_rub AS execution_step_price_rub,
           m.margin_rub AS execution_margin_required_estimate,
           r.decision_ts IS NOT NULL AS execution_roll_exit,
           r.new_contract_id AS scheduled_next, r.first_new_bar_ts AS scheduled_ts,
           m.session_date AS margin_session,m.quality AS margin_quality,
           m.source_sha256 AS margin_evidence,
           (m.margin_rub IS NOT NULL AND b.active_contract_id=b.contract_id
             AND b.series_mode='continuous_front' AND b.execution_close=b.native_close
             AND b.ts<=b.bar_end_ts AND b.session_close_ts>=b.ts AND m.session_date<=b.session_date
             AND b.session_open_ts IS NOT NULL AND m.economics_session_date<e.effective_session_date
             AND e.expiration_date>=b.session_date
             AND e.last_settle_price=m.last_settle_price
             AND e.min_step=m.min_step AND e.lot_volume=m.lot_volume
             AND ((e.quote_currency='RUB' AND m.fx_rate_to_rub=1)
               OR (e.quote_currency='USD' AND fx.rate=m.fx_rate_to_rub
                  AND timezone('Europe/Moscow',fx.trade_date+try_cast(fx.trade_time AS TIME))
                      < e.effective_from_ts))) AS compatible
        FROM chosen b
        LEFT JOIN canonical_contract_economics e ON e.instrument_id=b.instrument_id
            AND e.contract_id || '@MOEX'=b.active_contract_id
            AND e.effective_from_ts<=least(b.bar_end_ts,b.session_close_ts)
            AND least(b.bar_end_ts,b.session_close_ts)<e.effective_to_ts
        LEFT JOIN money m ON m.instrument_id=e.instrument_id AND m.contract_id=e.contract_id
            AND e.economics_session_date=m.economics_session_date
            AND e.effective_session_date=m.session_date
        LEFT JOIN raw_moex_indicative_fx_rates fx ON e.quote_currency='USD'
            AND fx.trade_date=m.economics_session_date AND fx.fx_pair='USD/RUB'
            AND fx.clearing_type='mc'
        LEFT JOIN continuous_front_roll_events r ON r.instrument_id=b.instrument_id
            AND r.timeframe=b.timeframe AND r.dataset_version=b.dataset_version
            AND r.old_contract_id=b.active_contract_id AND r.decision_ts=b.ts
            AND r.last_old_bar_ts=b.ts AND r.first_new_bar_ts>=r.effective_ts
            AND r.effective_ts>least(b.bar_end_ts,b.session_close_ts)
            AND r.roll_reason='calendar_expiry_v1'
            AND r.roll_policy_version='front_calendar_expiry_t2_session_0900_2350_v1'
    """
    )
    seen, invalid, bad_exit = db.execute(
        """
        WITH successor AS (
            SELECT ts,active_contract_id,roll_epoch FROM research_bar_views
            WHERE dataset_version=? AND contour_id=? AND instrument_id=? AND timeframe=?
              AND ts>(SELECT max(ts) FROM history) ORDER BY ts LIMIT 1
        ), timeline AS (
            SELECT ts,active_contract_id,roll_epoch FROM history UNION ALL FROM successor
        ), checks AS (
            SELECT ts,lead(ts) OVER w next_ts,lead(active_contract_id) OVER w next_id,
                lead(roll_epoch) OVER w next_epoch FROM timeline WINDOW w AS (ORDER BY ts)
        )
        SELECT count(*),count(*) FILTER(WHERE compatible IS NOT TRUE),
            count(*) FILTER(WHERE roll_epoch IS NULL OR
              (execution_roll_exit AND
                (volume>0 AND (bar_usage_flags & ?)<>0 AND next_id=scheduled_next
                 AND next_ts=scheduled_ts AND next_epoch<>roll_epoch
                 AND next_id<>active_contract_id) IS NOT TRUE)
              OR (next_ts IS NOT NULL AND NOT execution_roll_exit AND
                  (next_id=active_contract_id AND next_epoch=roll_epoch) IS NOT TRUE))
        FROM history JOIN checks USING(ts)""",
        [source, CONTOUR, instrument, timeframe, EXIT_ALLOWED],
    ).fetchall()[0]
    if seen != count or invalid or bad_exit:
        raise ValueError(
            f"unverified slice: bars={count} joined={seen} unavailable={invalid} roll={bad_exit}"
        )
    return source, count


def verify(
    root: Path, receipt_sha256: str, instrument: str, timeframe: str, start: date, end: date
):
    """Read sealed evidence only. No campaign, publication, strategy execution or output files."""
    import duckdb

    if start > end:
        raise ValueError("invalid historical range")
    root = root.resolve(strict=True)
    receipt = check_inputs(root, receipt_sha256)
    with duckdb.connect(
        str(root / "market.duckdb"),
        read_only=True,
        config={"memory_limit": "1100MB", "threads": 2, "temp_directory": ""},
    ) as db:
        db.execute("SET TimeZone='UTC'; SET enable_external_access=false")
        load_money(db, root, receipt)
        source, count = select_bars(db, instrument, timeframe, start, end)
        sessions = (
            db.sql("""SELECT session_date, active_contract_id, margin_session,
              execution_min_step AS min_step, execution_step_price_rub AS step_price_rub,
              execution_margin_required_estimate AS margin_rub, margin_quality, margin_evidence,
              count(*) AS bars, count_if(execution_roll_exit)::BIGINT AS roll_exits
              FROM history GROUP BY ALL ORDER BY session_date, active_contract_id, margin_session
        """)
            .to_arrow_table()
            .to_pylist()
        )
    check_inputs(root, receipt_sha256)
    return dict(
        mode=receipt["mode"],
        generation=receipt["generation"],
        catalog_sha256=receipt["extraction_sha256"],
        receipt_sha256=receipt_sha256,
        dataset_version=source,
        instrument=instrument,
        timeframe=timeframe,
        first=start.isoformat(),
        last=end.isoformat(),
        bars=count,
        sessions=sessions,
        uses_future_margin=True,
        projection_allowed=False,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, help="Local DuckDB package directory")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--instrument", required=True)
    parser.add_argument("--timeframe", choices=("15m", "1h", "4h", "1d"), required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args = vars(parser.parse_args())
    vendor = args.pop("duckdb")
    if vendor is not None:
        import sys

        sys.path.insert(0, str(vendor.resolve(strict=True)))
        import duckdb

        if not Path(duckdb.__file__).resolve().is_relative_to(vendor.resolve()):
            raise ValueError("unexpected DuckDB package")
    print(json.dumps(verify(**args), default=str, allow_nan=False))
