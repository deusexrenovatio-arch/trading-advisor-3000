"""Bounded historical Research over a frozen one-file DuckDB release. No publisher."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import tempfile
from datetime import date
from pathlib import Path

CONTOUR = "pit_active_front"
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


def select_bars(db, instrument, timeframe, start, end, version):
    """Validate every requested execution close before writing any Research input."""
    from trading_advisor_3000.product_plane.research.datasets.bar_usage import EXIT_ALLOWED

    lo, hi = db.execute("SELECT min(session_date),max(session_date) FROM money").fetchall()[0]
    if start < lo or end > hi:
        raise ValueError(f"outside frozen historical range {lo}..{hi}")
    db.execute(
        """CREATE OR REPLACE TEMP TABLE chosen AS
        SELECT * FROM research_bar_views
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
        SELECT b.* EXCLUDE (execution_step_price_rub,execution_lot_volume,
           execution_tick_value_currency,
           execution_margin_required_estimate,execution_margin_buffer_pct,
           economics_effective_from_ts,
           economics_model_version,dataset_version),
           ? AS dataset_version, ? AS economics_model_version,
           m.min_step AS execution_min_step, m.step_price_rub AS execution_step_price_rub,
           m.lot_volume AS execution_lot_volume,
            m.tick_value_currency AS execution_tick_value_currency,
           m.fx_rate_to_rub AS execution_fx_rate_to_rub,
           m.last_settle_price AS execution_last_settle_price,
           m.margin_rub AS execution_margin_required_estimate,
           NULL::DOUBLE AS execution_margin_buffer_pct,
           e.effective_from_ts AS economics_effective_from_ts,
           e.effective_to_ts AS economics_effective_to_ts,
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
    """,
        [version, version],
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


def write_inputs(db, folder, version, source, count, spec):
    from deltalake import write_deltalake

    from trading_advisor_3000.product_plane.research.backtests.input_requirements import (
        loader_columns_for_search_specs,
    )
    from trading_advisor_3000.product_plane.research.io.loaders import (
        DERIVED_METADATA_COLUMNS,
        INDICATOR_METADATA_COLUMNS,
        KEY_COLUMNS,
    )

    columns = loader_columns_for_search_specs(spec)

    def write(table, data, expected):
        if len(data) != expected:
            raise ValueError(f"{table} has incomplete coverage")
        write_deltalake(str(folder / f"research_{table}.delta"), data)

    manifest = db.sql(
        """SELECT * REPLACE (? AS dataset_version) FROM research_datasets
        WHERE dataset_version=? AND contour_id=?""",
        params=[version, source, CONTOUR],
    ).to_arrow_table()
    write("datasets", manifest, 1)
    bars = db.sql(
        "SELECT * EXCLUDE(compatible,scheduled_next,scheduled_ts) FROM history ORDER BY ts"
    ).to_arrow_table()
    write("bar_views", bars, count)
    for name, payload, metadata in (
        ("indicator_frames", columns.indicator_columns, INDICATOR_METADATA_COLUMNS),
        ("derived_indicator_frames", columns.derived_columns, DERIVED_METADATA_COLUMNS),
    ):
        if not payload:
            continue
        fields = sorted(set((*KEY_COLUMNS, *metadata, *payload)) - {"dataset_version"})
        if not all(key.isidentifier() for key in fields):
            raise ValueError("unrecognized indicator")
        names = ",".join(f'i."{k}"' for k in fields)
        derived = (
            "AND i.derived_indicator_set_version='derived-v1'" if name.startswith("derived") else ""
        )
        frame = db.sql(
            f"""SELECT h.dataset_version,{names}
            FROM history h JOIN research_{name} i
              USING(contour_id,contract_id,instrument_id,timeframe,ts,series_id,series_mode)
            WHERE i.dataset_version=? AND i.indicator_set_version='indicators-v1' {derived}
            ORDER BY i.ts""",
            params=[source],
        ).to_arrow_table()
        if len(set(frame["ts"].to_pylist())) != count:
            raise ValueError(f"unverified {name} time axis")
        write(name, frame, count)


def run(args):
    import duckdb

    from trading_advisor_3000.product_plane.data_plane.delta_runtime import read_delta_table_rows
    from trading_advisor_3000.product_plane.research.backtests import (
        batch_runner,
        engine,
        money,
        ranking,
    )

    if args.start > args.end or not math.isfinite(args.cash) or args.cash <= 0:
        raise ValueError("invalid historical range or budget")
    root = args.root.resolve(strict=True)
    receipt = check_inputs(root, args.receipt_sha256)
    space = batch_runner.build_ephemeral_strategy_space(
        strategy_version_labels=(args.strategy,), instances_per_strategy=args.instances
    )
    tf = space.search_specs[0].clock_profile.get("execution_tf")
    if tf not in {"15m", "1h", "4h", "1d"}:
        raise ValueError("unsupported strategy execution clock")
    config = engine.BacktestEngineConfig(
        initial_cash=args.cash,
        commission_per_contract=args.commission,
        slippage_ticks=args.slippage,
    )
    context = dict(
        mode=receipt["mode"],
        uses_future_margin=True,
        projection_allowed=False,
        research=receipt["generation"],
        catalog=receipt["extraction_sha256"],
        receipt=args.receipt_sha256,
        instrument=args.instrument,
        timeframe=tf,
        first=args.start.isoformat(),
        last=args.end.isoformat(),
        strategy=args.strategy,
        instances=args.instances,
        cash=args.cash,
        commission=args.commission,
        slippage=args.slippage,
        reader=sha(Path(__file__)),
        money=sha(Path(money.__file__)),
        strategy_space=space.strategy_space_id,
        engine=sha(Path(engine.__file__)),
        batch=sha(Path(batch_runner.__file__)),
        ranking_code=sha(Path(ranking.__file__)),
    )
    pin = hashlib.sha256(json.dumps(context, sort_keys=True).encode()).hexdigest()
    version = "historical-go-v1-" + pin
    request = batch_runner.BacktestBatchRequest(
        campaign_run_id=version,
        strategy_space_id=space.strategy_space_id,
        dataset_version=version,
        contour_id=CONTOUR,
        indicator_set_version="indicators-v1",
        search_specs=space.search_specs,
        combination_count=args.instances,
        timeframe=tf,
        instrument_ids=(args.instrument,),
    )
    target = args.output.resolve()
    if target.is_relative_to(root) or target.exists():
        raise ValueError("use a new results directory outside the release")
    target.parent.mkdir(parents=True, exist_ok=True)
    with (
        money.historical_margin_run(version),
        tempfile.TemporaryDirectory(dir=target.parent, prefix=".historical-go-") as work,
    ):
        inputs = Path(work) / "data"
        result = Path(work) / "report"
        with duckdb.connect(
            str(root / "market.duckdb"),
            read_only=True,
            config={"memory_limit": "1100MB", "threads": 2, "temp_directory": ""},
        ) as db:
            db.execute("SET TimeZone='UTC'; SET enable_external_access=false")
            load_money(db, root, receipt)
            source, count = select_bars(db, args.instrument, tf, args.start, args.end, version)
            write_inputs(db, inputs, version, source, count, space.search_specs)
            sessions = db.sql("""SELECT session_date,active_contract_id,margin_session,
                  execution_min_step AS min_step,execution_step_price_rub AS step_price_rub,
                  execution_margin_required_estimate AS margin_rub,margin_quality,margin_evidence,
                  count(*) AS bars,count_if(execution_roll_exit) AS roll_exits
                  FROM history GROUP BY ALL ORDER BY session_date""").to_arrow_table()
        check_inputs(root, args.receipt_sha256)
        batch_runner.run_backtest_batch(
            dataset_output_dir=inputs,
            indicator_output_dir=inputs,
            derived_indicator_output_dir=inputs,
            output_dir=result,
            request=request,
            engine_config=config,
        )
        ranking.rank_backtest_results(backtest_output_dir=result, output_dir=result)

        def read(name):
            return read_delta_table_rows(result / f"research_{name}.delta")

        ranks = read("strategy_rankings")
        trades = read("trade_records")
        ledger = money.current_money_model_version()
        if (
            not ranks
            or any(row["qualifies_for_projection"] for row in ranks)
            or any(row["money_model_version"] != ledger for row in (*ranks, *trades))
        ):
            raise ValueError("historical ledger admission failed")
        import pyarrow.csv as csv

        csv.write_csv(sessions, str(result / "sessions.csv"))
        report = dict(
            **context,
            dataset_version=version,
            money_model_version=ledger,
            bars=count,
            strategy_stats=read("strategy_stats"),
            ranking=ranks,
            trades=trades,
            orders=read("order_records"),
        )
        (result / "report.json").write_text(
            json.dumps(report, indent=2, default=str, allow_nan=False), encoding="utf-8"
        )
        result.rename(target)
    return dict(
        report=str(target / "report.json"),
        dataset=version,
        bars=count,
        trades=len(trades),
        uses_future_margin=True,
        projection_allowed=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--receipt-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--instrument", required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--strategy", default="ma-cross-v1")
    parser.add_argument("--instances", type=int, default=1)
    parser.add_argument("--cash", type=float, default=100000)
    parser.add_argument("--commission", type=float, default=0)
    parser.add_argument("--slippage", type=float, default=0)
    print(json.dumps(run(parser.parse_args())))


if __name__ == "__main__":
    main()
