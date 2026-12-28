"""Run the pinned canonical and L0 owners on weekend source rows only."""

from datetime import datetime, time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from weekend_inputs import MSK, digest, require

COLUMNS = (
    "contour_id",
    "instrument_id",
    "contract_id",
    "timeframe",
    "ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "bar_start_ts",
    "bar_end_ts",
    "session_date",
    "session_interval_id",
    "session_class",
    "bar_usage_profile",
    "bar_usage_flags",
    "bar_usage_policy_id",
)
FILES = ("raw_moex_history", "canonical_bars", "research_bar_views")


def save(db, folder, name, query):
    table = db.sql(query).to_arrow_table()
    require(table.num_rows, f"empty {name}")
    path = folder / (name + ".parquet")
    pq.write_table(table, path)
    return dict(rows=table.num_rows, sha256=digest(path.read_bytes()))


def build(owner, schema_reader, parent, days, bars, folder, version, created):
    """Use only the accepted empty schemas for dependencies deliberately absent in v1."""
    require(bars, "missing weekend candles")
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        columns = dict(zip(owner.BAR_COLUMNS, zip(*bars, strict=True), strict=True))
        db.register("candles", pa.table(columns))
        db.execute(
            """CREATE TEMP TABLE source AS SELECT ? AS instrument_id, ? AS contract_id,
          moex_secid, CASE WHEN source_interval=1 THEN '1m' ELSE '1h' END AS source_timeframe,
          source_interval::INTEGER AS source_interval, ts_open::TIMESTAMPTZ AS ts_open,
          ts_close::TIMESTAMPTZ AS ts_close,open,high,low,close,volume,
          NULL::BIGINT AS open_interest,
          'moex_iss' AS source_provider, ? AS source_run_id, ? AS source_ingest_run_id,
          timezone('Europe/Moscow',ts_open::TIMESTAMPTZ)::DATE AS trade_day,
          timezone('Europe/Moscow',ts_close::TIMESTAMPTZ)::DATE AS end_day FROM candles""",
            [parent.instrument, parent.secid + "@MOEX", version, version],
        )
        coverage = db.sql("""SELECT trade_day,count(distinct source_interval),sum(volume) FILTER
             (WHERE source_interval=1),sum(volume) FILTER (WHERE source_interval=60)
             FROM source GROUP BY trade_day""").fetchall()
        require(
            {d for d, *_ in coverage} == set(days)
            and all(n == 2 and minutes == hours for _, n, minutes, hours in coverage),
            "incomplete minute/hour coverage or volume mismatch",
        )
        db.execute("""CREATE TEMP TABLE intervals(instrument_id VARCHAR,session_date DATE,
           interval_id VARCHAR,expected_open_ts TIMESTAMPTZ,expected_close_ts TIMESTAMPTZ,
           session_class VARCHAR,interval_type VARCHAR)""")
        db.executemany(
            "INSERT INTO intervals VALUES (?,?,?,?,?,'weekend','weekend_session')",
            [
                (
                    parent.instrument,
                    d,
                    f"{parent.instrument}-{d}-01-weekend_session",
                    datetime.combine(d, time(10), MSK),
                    datetime.combine(d, time(19), MSK),
                )
                for d in days
            ],
        )
        db.execute("""CREATE TEMP VIEW incoming AS FROM source;
           CREATE TEMP VIEW old_raw AS SELECT instrument_id AS internal_id,
             contract_id AS finam_symbol,source_timeframe AS timeframe,* FROM source LIMIT 0;
           CREATE TEMP VIEW selected AS SELECT DISTINCT contract_id,instrument_id,
             moex_secid,timeframe,target_minutes,source_interval FROM source JOIN
             (VALUES ('15m',15,1),('1h',60,60),('4h',240,60))
             AS targets(timeframe,target_minutes,source_interval) USING(source_interval);
           CREATE TEMP VIEW closed AS FROM intervals LIMIT 0;
           CREATE TEMP VIEW daily AS SELECT instrument_id,moex_secid,trade_day AS trade_date,
             open_interest FROM source LIMIT 0""")
        # No prior rows, roll observations or daily input can enter the deployed resampler.
        sql = owner.sql[owner.sql.index("CREATE TEMP TABLE chosen AS") :]
        db.execute(sql, {"run_id": version})
        require(
            not db.sql("""SELECT 1 FROM source s ANTI JOIN admitted a USING
            (contract_id,source_interval,ts_open) LIMIT 1""").fetchall(),
            "canonical dropped candle",
        )
        db.execute("""CREATE TEMP VIEW canonical_bars AS SELECT contract_id,instrument_id,
            timeframe,ts,open,high,low,close,volume,open_interest,ts_close_year FROM results;
          CREATE TEMP VIEW canonical_bar_provenance AS FROM results;
          CREATE TEMP VIEW canonical_session_intervals AS FROM intervals;
          CREATE TEMP VIEW canonical_session_calendar AS
            SELECT DISTINCT instrument_id,timeframe,session_date,
              expected_open_ts AS session_open_ts,
              expected_close_ts AS session_close_ts,session_class FROM intervals JOIN selected
              USING(instrument_id);
          CREATE TEMP VIEW canonical_roll_map AS SELECT instrument_id,session_date,
            NULL::VARCHAR AS active_contract_id FROM intervals LIMIT 0""")
        for route in (
            "canonical/economics/canonical_contract_economics.delta",
            "research/gold/current/continuous_front_bars.delta",
        ):
            empty = schema_reader.read_arrow(schema_reader.logical_root / route, limit=0)
            require(not empty.num_rows, "non-empty dependency")
            db.register(Path(route).stem, empty)
        owner.run_l0(db, version, created)
        require(
            not db.sql("""SELECT 1 FROM research_bar_views WHERE
            contour_id!='native_tradable' OR session_class!='weekend'
            OR bar_usage_profile NOT IN ('risk_only','boundary_risk')
            OR open_interest IS NOT NULL OR economics_effective_from_ts IS NOT NULL
            OR execution_step_price_rub IS NOT NULL
            OR execution_margin_required_estimate IS NOT NULL
            OR timeframe NOT IN ('15m','1h','4h')""").fetchall(),
            "unexpected research exposure",
        )
        require(
            db.sql("SELECT count(*) FROM results").fetchall()
            == db.sql("SELECT count(*) FROM research_bar_views").fetchall(),
            "missing L0 keys",
        )
        return {
            FILES[0]: save(db, folder, FILES[0], "FROM source ORDER BY source_interval,ts_open"),
            FILES[1]: save(
                db,
                folder,
                FILES[1],
                "SELECT * EXCLUDE(built_at_utc) FROM results ORDER BY timeframe,ts",
            ),
            FILES[2]: save(
                db,
                folder,
                FILES[2],
                f"SELECT {','.join(COLUMNS)} FROM research_bar_views ORDER BY timeframe,ts",
            ),
        }
