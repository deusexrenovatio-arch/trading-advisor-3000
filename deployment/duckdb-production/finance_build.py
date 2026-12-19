"""Reprice the accepted native inputs, retaining only money and row bindings."""

from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import historical_margin

KEYS = "dataset_version,contour_id,instrument_id,contract_id,timeframe,ts"
DEPENDENCIES = {
    "canonical_contract_economics": "economics_session_date",
    "canonical_asset_risk_parameters": "risk_session_date",
    "raw_moex_contract_securities": "trade_date",
    "raw_moex_indicative_fx_rates": "trade_date",
    "canonical_session_calendar": "session_date",
    "canonical_session_intervals": "session_date",
}
FIELDS = {
    "min_step": "execution_min_step",
    "lot_volume": "execution_lot_volume",
    "step_price_rub": "execution_step_price_rub",
    "tick_value_currency": "execution_tick_value_currency",
    "fx_rate_to_rub": "execution_fx_rate_to_rub",
    "last_settle_price": "execution_last_settle_price",
    "margin_required_estimate": "execution_margin_required_estimate",
    "margin_buffer_pct": "execution_margin_buffer_pct",
    "effective_from_ts": "economics_effective_from_ts",
    "effective_to_ts": "economics_effective_to_ts",
    "model_quality": "margin_quality",
}
KEY_JOIN = f"USING ({KEYS})"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def signature(db, prior):
    db.execute("CREATE TABLE priced.inputs (name VARCHAR, day DATE, digest VARCHAR)")
    for name, day in DEPENDENCIES.items():
        db.execute(f"""INSERT INTO priced.inputs
          SELECT '{name}', day, sha256(string_agg(digest, '' ORDER BY digest))
          FROM (SELECT {day} AS day, sha256(to_json(a)) AS digest FROM main.{name} a)
          GROUP BY day""")
    require(
        not db.execute("SELECT 1 FROM priced.inputs WHERE day IS NULL").fetchone(),
        "undated dependency",
    )
    if not prior:
        return None
    # A revision to a later input can change the previous economic session.
    # An interval moved to another day must also invalidate its old range.
    return db.execute("""
        WITH changes AS (
            SELECT min(day) AS first_day FROM priced.inputs a
            FULL JOIN prior.inputs b USING(name,day)
            WHERE a.digest IS DISTINCT FROM b.digest
        ), days AS (
            SELECT economics_session_date d,
              greatest(effective_session_date, effective_from_ts::DATE, effective_to_ts::DATE) e
              FROM main.canonical_contract_economics
            UNION ALL
            SELECT economics_session_date,
              greatest(effective_session_date, effective_from_ts::DATE, effective_to_ts::DATE)
              FROM prior.economics
        )
        SELECT coalesce(least(min(d) FILTER (WHERE e>=first_day),min(first_day)),DATE '9999-12-31')
        FROM days CROSS JOIN changes""").fetchone()[0]


def reprice(db, sources, since):
    if since is None:
        historical_margin.build(db, sources / "archive.json.gz", sources / "targets.csv")
        db.execute("CREATE TABLE priced.economics AS FROM historical_margin")
    else:
        first, last = db.execute(
            "SELECT min(economics_session_date),max(economics_session_date) "
            "FROM main.canonical_contract_economics"
        ).fetchone()
        require(since > first, "history-wide revision requires explicit rebuild")
        db.execute(
            "CREATE TABLE priced.economics AS FROM prior.economics WHERE economics_session_date<?",
            [since],
        )
        if since <= last:
            historical_margin.build(
                db, sources / "archive.json.gz", sources / "targets.csv", since=since
            )
            db.execute("INSERT INTO priced.economics BY NAME FROM historical_margin")
    verify_economics(db)


def verify_economics(db):
    n, bad = db.execute("""
        WITH intervals AS (
          SELECT *,lead(effective_from_ts) OVER (PARTITION BY instrument_id,contract_id
            ORDER BY effective_from_ts) AS next_start FROM priced.economics)
        SELECT count(*),count_if(
            effective_from_ts IS NULL OR next_start IS DISTINCT FROM effective_to_ts
            OR effective_to_ts<=effective_from_ts
            OR model_version IS DISTINCT FROM 'historical_go_v1'
            OR margin_calibration_factor IS NOT NULL OR margin_calibration_rank IS NOT NULL
            OR margin_calibration_source IS NOT NULL OR margin_calibration_as_of_date IS NOT NULL
            OR (margin_required_estimate IS NOT NULL AND (
                NOT coalesce(margin_required_estimate>0 AND min_step>0 AND lot_volume>0
                AND fx_rate_to_rub>0 AND last_settle_price>0 AND tick_value_currency>0
                AND step_price_rub>0 AND isfinite(margin_required_estimate)
                AND abs(step_price_rub-tick_value_currency*fx_rate_to_rub)<=0.0000050001,
                false)))) FROM intervals""").fetchone()
    require(n > 0 and not bad, f"invalid money intervals or amounts {bad}/{n}")
    diff = db.execute("""SELECT count(*) FROM priced.economics a FULL JOIN
      main.canonical_contract_economics b
      USING(contract_id,economics_session_date,clearing_type,instrument_id,effective_from_ts)
      WHERE a.instrument_id IS NULL OR b.instrument_id IS NULL
      OR a.effective_to_ts IS DISTINCT FROM b.effective_to_ts
      OR a.min_step IS DISTINCT FROM b.min_step""").fetchone()[0]
    require(not diff, "economics keys or specifications changed")


def project(db, since):
    # The native contour has its own contract. Its active OI front is informational.
    db.execute(f"""CREATE TEMP VIEW clocks AS
        SELECT {KEYS},least(bar_end_ts,session_close_ts) AS close_at,
            session_date,series_mode,volume,bar_usage_flags
        FROM main.research_bar_views""")
    db.execute("""CREATE TEMP VIEW rolls AS
        SELECT dataset_version,instrument_id,timeframe,old_contract_id AS contract_id,
          decision_ts AS ts,effective_ts,first_new_bar_ts,new_contract_id,last_old_bar_ts,
          roll_reason,roll_policy_version FROM main.continuous_front_roll_events""")
    db.execute("""CREATE TEMP TABLE priced_intervals AS
        SELECT *,contract_id||'@MOEX' AS native_id FROM priced.economics""")
    cols = ", ".join(
        "coalesce(e.model_quality,'unavailable_no_effective_regime') AS margin_quality"
        if k == "model_quality"
        else f"e.{k} AS {v}"
        for k, v in FIELDS.items()
    )
    if since is not None:
        moved = db.execute(f"""SELECT min(least(b.close_at, p.close_at))::DATE
            FROM clocks b FULL JOIN prior.executions p {KEY_JOIN}
            WHERE b.close_at IS DISTINCT FROM p.close_at""").fetchone()[0]
        if moved:
            first = db.execute("SELECT min(close_at)::DATE FROM clocks").fetchone()[0]
            require(moved > first, "history-wide rebind requires explicit rebuild")
            since = min(since, moved)
    bounds = "WHERE close_at >= $cut" if since is not None else ""
    db.execute(
        f"""CREATE TABLE priced.executions AS
          SELECT {",".join("c." + x for x in KEYS.split(","))},c.close_at,
            {cols},false AS execution_roll_exit
          FROM (SELECT * FROM clocks {bounds}) c
          ASOF LEFT JOIN priced_intervals e ON c.instrument_id=e.instrument_id
            AND c.contract_id=e.native_id AND c.close_at>=e.effective_from_ts
          ORDER BY c.instrument_id,c.contour_id,c.timeframe,c.contract_id,c.ts""",
        {"cut": since} if since is not None else {},
    )
    if since is not None:
        db.execute(
            """INSERT INTO priced.executions
            SELECT * REPLACE(false AS execution_roll_exit)
            FROM prior.executions WHERE close_at<?""",
            [since],
        )
    db.execute("""UPDATE priced.executions x SET execution_roll_exit=true FROM rolls r
        WHERE x.contour_id='pit_active_front' AND r.dataset_version=x.dataset_version
          AND r.instrument_id=x.instrument_id AND r.timeframe=x.timeframe
          AND r.ts=x.ts AND r.contract_id=x.contract_id""")
    verify_map(db)
    return since


def verify_map(db):
    mismatch = db.execute(f"""SELECT count(*) FROM clocks b
        FULL JOIN priced.executions p {KEY_JOIN}
        WHERE b.ts IS NULL OR p.ts IS NULL OR b.close_at IS DISTINCT FROM p.close_at
          OR p.close_at IS NULL OR p.close_at<p.ts
          OR p.economics_effective_from_ts>p.close_at
          OR p.margin_quality IS NULL
          OR ((p.economics_effective_from_ts IS NULL)
            IS DISTINCT FROM (p.margin_quality='unavailable_no_effective_regime'))
          OR p.economics_effective_to_ts<=p.close_at""").fetchone()[0]
    require(not mismatch, f"missing or stale bar clock {mismatch}")
    dup = db.execute(f"""SELECT 1 FROM priced.executions GROUP BY {KEYS}
        HAVING count(*)<>1 LIMIT 1""").fetchone()
    require(not dup, "duplicate execution key")
    missing = db.execute("""WITH steps AS (
        SELECT *,lead(ts) OVER w AS after_ts,lead(contract_id) OVER w AS after_id
        FROM clocks WHERE contour_id='pit_active_front'
        WINDOW w AS (PARTITION BY dataset_version,instrument_id,timeframe ORDER BY ts))
      SELECT count(*) FROM steps s FULL JOIN rolls r
      USING(dataset_version,instrument_id,timeframe,ts,contract_id)
      WHERE s.ts IS NULL OR ((after_id<>s.contract_id AND after_id IS NOT NULL)
            IS DISTINCT FROM (r.ts IS NOT NULL)) OR (r.ts IS NOT NULL AND
          (s.volume>0 AND (s.bar_usage_flags & 4)<>0 AND r.effective_ts>s.close_at
           AND r.first_new_bar_ts>=r.effective_ts AND s.ts=r.last_old_bar_ts
           AND s.after_ts=r.first_new_bar_ts AND s.after_id=r.new_contract_id
           AND r.roll_reason='calendar_expiry_v1'
           AND r.roll_policy_version='front_calendar_expiry_t2_session_0900_2350_v1') IS NOT TRUE)
        """).fetchone()[0]
    require(not missing, f"unresolved contract transition {missing}")


def build(parent: Path, dest: Path, sources: Path, prior: Path | None = None):
    require(not dest.exists() and not Path(str(dest) + ".wal").exists(), "existing child")
    with (
        tempfile.TemporaryDirectory(dir=dest.parent) as tmp,
        duckdb.connect(
            str(parent),
            read_only=True,
            config={"threads": 2, "temp_directory": tmp, "memory_limit": "2800MB"},
        ) as db,
    ):
        db.execute("SET TimeZone='UTC'")
        db.execute("SET preserve_insertion_order=false")
        db.execute("SET enable_progress_bar=false")
        db.execute("ATTACH '" + dest.as_posix().replace("'", "''") + "' AS priced (READ_WRITE)")
        if prior:
            db.execute("ATTACH '" + prior.as_posix().replace("'", "''") + "' AS prior (READ_ONLY)")
        since = signature(db, bool(prior))
        reprice(db, sources, since)
        rebind = project(db, since)
        counts = db.execute("""SELECT contour_id,count(*),count(execution_margin_required_estimate),
            count_if(execution_roll_exit) FROM priced.executions GROUP BY contour_id ORDER BY 1
            """).fetchall()
        quality = db.execute(
            "SELECT model_quality,count(*) FROM priced.economics GROUP BY 1 ORDER BY 1"
        ).fetchall()
        db.execute("CHECKPOINT priced")
        db.execute("DETACH priced")
    return dict(
        rebind=str(rebind) if rebind else None,
        since=str(since) if since else None,
        coverage=counts,
        quality=quality,
    )
