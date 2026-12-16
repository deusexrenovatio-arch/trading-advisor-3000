"""Build a source-only DuckDB money overlay in a *new* staging directory.

Combine with the v7 application and migrated public schema before integration.
The old catalog and its bindings are intentionally incompatible. No deployment,
catalog changes, source downloads, scheduler operations or application copying.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZipFile

APP = "app/src/trading_advisor_3000/product_plane/research/"
CF = APP + "duckdb_cf_sql.py"
STAGE = APP + "duckdb_cf_stage.py"
PINS = {
    "bench/resident_pair_economics.py": (
        "82040c388a0943aa404b17fdcd831e218ff9988e2769266b03ecbc49b4d00152"
    ),
    "bench/resident_pair_economics.sql": (
        "6dbcde7e877695a5c38cd8e32f3d4a6db21c2849918e0f0e67f4a2bec59d0067"
    ),
    "bench/metadata-codec-v1.json": (
        "1455cd9ec781083f716befc30bae7b8a7689da4b82c9e02ad6a331dd5862e347"
    ),
    "bench/resident_shared_metadata.py": (
        "ff5f1dc095888f2c3e707b8583c6f24bb917d5db75f8e3f0ccde1100679fcfe6"
    ),
    "bench/cf_stage.py": "5bccb13dfa9ab59d3fd26f8243754c4c6991d4884897b8dfcbe270f589d12c53",
    "bench/native_owners.py": "b7527fad034f7fd37fa43e95b1f1438b71f8a902c89cca58226d9b379bc91185",
    "sql/cf.sql": "c454a851657f5770013c756eb1a6762737448a2b19764953a5b99a46b454b187",
    "sql/l0.py": "7eda1e03c15e3050c3a1cd5dac4703c0b9bcc15cf368a7332b4aacf2cec8378f",
    "native/proof.sql": "1fcbe7875544975379fd786afcc4bfd79b8a3581dccd5191c81f3551be9fa974",
    "worker.zip": "4281108b3d00ab23eafc9536c31f0592a63e131a95fe734974a7fcd6f4acb752",
    CF: "d1d7d90fd336d217b79316b261a35a44d479915564843ea54240460a45721a01",
    STAGE: "cea7ffcbea5fdc32db155bad2d03c93d8dac4d04220bf07e6c0cf656975496ec",
}
# Canonical SHA of all 34 ordered table layouts, with v7 CF and Research fields.
SCHEMA = "17e6fe1901dd3bc3850e984ebcb9d1fbbc38f9c69226bf043eefdb49b1ced911"
CODEC = "8df8592e7cf630e31206ac8657142de2132d8d900eaf38dd6c254f94f556bb5c"
OLD_CODEC = "d5a07fea408c563d22001a841205b82fa174d585229d12dd6899e0d7e6f4db8d"
ECON = ("min_step", "fx_rate_to_rub", "last_settle_price")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def replace(text, old, new, n=1):
    if text.count(old) != n:
        raise ValueError(f"release source drift at {old!r}")
    return text.replace(old, new)


FINAL_ROWS = """
SELECT CASE WHEN count_if(model_version IS DISTINCT FROM getvariable('model'))>0
 THEN error('canonical economics migration required') ELSE true END FROM combined;
CREATE TEMP TABLE final_rows AS
 SELECT f.* REPLACE(least(
    lead(effective_from_ts) OVER (
      PARTITION BY contract_id,clearing_type ORDER BY effective_from_ts,economics_session_date
    ),
    CASE WHEN margin_required_no_buffer IS NOT NULL THEN
        coalesce(c.next_open,c.close_ts+INTERVAL 1 MICROSECOND,
                 error('missing margin interval'))
    END
 ) AS effective_to_ts)
 FROM combined f LEFT JOIN (
    SELECT *,lead(open_ts) OVER (PARTITION BY instrument_id ORDER BY session_date) AS next_open
    FROM calendar
 ) c
 ON c.instrument_id=f.instrument_id AND c.session_date=f.effective_session_date;
"""


def economics(sql):
    before = sql[: sql.index("CREATE TEMP TABLE base AS")]
    before = replace(
        before,
        "min_step,lot_volume,official_step_price,",
        "fetched_at_utc contract_observed,execution_admissible contract_admitted,"
        "min_step,lot_volume,official_step_price,",
    )
    before = replace(
        before,
        "min(session_open_ts) open_ts",
        "min(session_open_ts) open_ts,max(session_close_ts) close_ts",
    )
    before = replace(
        before,
        "l.update_time IS NOT NULL AND "
        "(r.source_staticparams_hash IS NULL OR s.update_time IS NOT NULL)",
        "l.update_time IS NOT NULL AND l.fetched_at_utc IS NOT NULL "
        "AND (r.source_staticparams_hash IS NULL OR "
        "(s.update_time IS NOT NULL AND s.fetched_at_utc IS NOT NULL))",
    )
    before = replace(
        before,
        "greatest(l.update_time,s.update_time) END available_ts",
        "greatest(l.update_time,l.fetched_at_utc,s.update_time,s.fetched_at_utc) END available_ts",
    )
    # Within known coverage only this instrument's own calendar admits source days.
    start = before.index("sessions AS (SELECT DISTINCT session_date FROM calendar)")
    end = before.index("next AS (SELECT d.*", start)
    before = (
        before[:start]
        + """bounds AS (
      SELECT instrument_id,min(session_date) first_day,max(session_date) last_day
      FROM calendar GROUP BY instrument_id
    ), admitted AS (
      SELECT d.* FROM input d LEFT JOIN supported s ON d.trade_date=s.d
      LEFT JOIN bounds b ON b.instrument_id=d.instrument_id
      LEFT JOIN calendar c ON d.instrument_id=c.instrument_id AND d.trade_date=c.session_date
      WHERE CASE WHEN d.trade_date BETWEEN b.first_day AND b.last_day
        THEN c.session_date IS NOT NULL
        ELSE s.d IS NOT NULL OR dayofweek(d.trade_date) NOT IN (0,6) END
    ),
"""
        + before[end:]
    )
    tail = sql.index("CREATE TEMP TABLE final_rows")
    after = sql[sql.index("CREATE TEMP TABLE proposal AS") : tail]
    after += FINAL_ROWS
    after = replace(
        after,
        "getvariable('calibration')::DATE AS margin_calibration_as_of_date",
        "margin_calibration_as_of_date",
    )
    return before + Path(__file__).with_name("money_values.sql").read_text(encoding="utf-8") + after


def approved_schedule(packet, pin):
    """Compile the same reviewed source facts as Spark, no observed-tail fallback."""
    if packet is None:
        return None
    from trading_advisor_3000.spark_jobs.continuous_front_job import validate_calendar_sources

    data = packet.read_bytes()
    if digest(data) != pin:
        raise ValueError("unverified calendar packet")
    schedule = json.loads(data)
    plans = validate_calendar_sources(packet.parent, schedule, offset=2)
    if not plans or any("planned_roll_exit_date" not in p for p in plans):
        raise ValueError("missing v7 roll plan")
    return plans


def schedule_sql(plans):
    if plans is None:
        # Keep the L0 and contract economics independently testable. No CF
        # materialization until the calendar owner admits the required range.
        return "SELECT error('source-bound calendar_roll_schedule required');\n"
    rows = json.dumps(plans, separators=(",", ":")).replace("'", "''")
    return f"""CREATE OR REPLACE TEMP TABLE roll_plan AS
      SELECT p.group_key instrument_id,p.component_key contract_id,
             p.active_from,p.active_to,p.planned_roll_exit_date
      FROM (SELECT unnest(from_json('{rows}',
        '[{{"group_key":"VARCHAR","component_key":"VARCHAR","active_from":"DATE",
           "active_to":"DATE","planned_roll_exit_date":"DATE"}}]')) p);
"""


def cf(sql, plans, *, bounded):
    """The contract is selected from calendar intervals before looking up its bars."""
    plan = schedule_sql(plans)
    if bounded:
        start = sql.index("CREATE OR REPLACE TEMP TABLE {catalog}_contracts")
        sql = (
            sql[:start]
            + plan
            + """
CREATE OR REPLACE TEMP TABLE {catalog}_selected AS
WITH dates AS (SELECT DISTINCT instrument_id,timeframe,session_date FROM {catalog}_days),
chosen AS (
 SELECT d.*,p.contract_id,p.planned_roll_exit_date
 FROM dates d LEFT JOIN roll_plan p ON d.instrument_id=p.instrument_id
 AND d.session_date>=p.active_from AND d.session_date<p.active_to
)
SELECT s.*,d.native_bars,d.first_ts,d.last_ts
FROM chosen s LEFT JOIN {catalog}_days d USING(instrument_id,timeframe,contract_id,session_date);
SELECT CASE WHEN count_if(contract_id IS NULL)>0
 OR count(*)<>count(DISTINCT (instrument_id,timeframe,session_date))
 THEN error('missing or ambiguous calendar plan') ELSE true END FROM {catalog}_selected;
\"\"\"
"""
        )
        sql = replace(
            sql,
            "CREATE OR REPLACE TEMP TABLE cf_timeline AS",
            """SELECT CASE WHEN EXISTS (
              SELECT 1 FROM target_data_selected d
              JOIN scope_windows w USING(instrument_id,timeframe)
              WHERE d.session_date>=timezone('UTC',w.cut)::DATE AND d.native_bars IS NULL
            ) THEN error('missing active contract bars') ELSE true END;
            CREATE OR REPLACE TEMP TABLE cf_timeline AS""",
        )
        sql = replace(
            sql,
            "SELECT b.*,b.contract_id AS active_contract_id,",
            "SELECT b.*,d.planned_roll_exit_date,b.contract_id AS active_contract_id,",
        )
    else:
        start = sql.index("CREATE OR REPLACE TEMP TABLE cf_timeline")
        stop = sql.index("), previous AS (", start)
        sql = (
            sql[:start]
            + plan
            + """
SELECT CASE WHEN $offset_days<>2 OR EXISTS (
 SELECT d.instrument_id,d.session_date
 FROM (SELECT DISTINCT instrument_id,session_date FROM cf_keyed) d
 LEFT JOIN roll_plan p ON d.instrument_id=p.instrument_id
 AND d.session_date>=p.active_from AND d.session_date<p.active_to
 GROUP BY ALL HAVING count(p.contract_id)<>1)
 OR EXISTS (SELECT 1 FROM (SELECT DISTINCT instrument_id,timeframe,session_date FROM cf_keyed) d
 JOIN roll_plan p ON d.instrument_id=p.instrument_id
 AND d.session_date>=p.active_from AND d.session_date<p.active_to
 WHERE NOT EXISTS (SELECT 1 FROM cf_keyed k WHERE k.instrument_id=d.instrument_id
 AND k.timeframe=d.timeframe AND k.session_date=d.session_date AND k.contract_id=p.contract_id))
 THEN error('missing or ambiguous calendar plan') ELSE true END;
CREATE OR REPLACE TEMP TABLE cf_timeline AS
WITH active AS (
 SELECT b.*,p.planned_roll_exit_date,b.contract_id AS active_contract_id,
        b.contract_id AS candidate_contract_id
 FROM cf_keyed b JOIN roll_plan p USING(instrument_id,contract_id)
 WHERE b.session_date>=p.active_from AND b.session_date<p.active_to
"""
            + sql[stop:]
        )
    names = ",".join("e." + c for c in ECON)
    sql = replace(
        sql,
        "e.step_price_rub,e.lot_volume,",
        names + ",e.effective_to_ts,e.step_price_rub,e.lot_volume,",
        2 if bounded else 1,
    )
    projection = ",".join(c + " AS execution_" + c for c in ECON)
    sql = replace(
        sql,
        "step_price_rub AS execution_step_price_rub,",
        "planned_roll_exit_date," + projection + ",\n step_price_rub AS execution_step_price_rub,",
    )
    sql = replace(
        sql,
        "model_version AS economics_model_version,",
        "effective_to_ts AS economics_effective_to_ts, model_version AS economics_model_version,",
    )
    return by_bar_end(
        sql, "cf_timeline" if bounded else "event_bars", "target_data." if bounded else ""
    )


def by_bar_end(sql, table, prefix):
    join = f"""FROM {table} b LEFT JOIN {prefix}canonical_bar_provenance v
 ON b.contract_id=v.contract_id AND b.instrument_id=v.instrument_id
 AND b.timeframe=v.timeframe AND b.ts=v.ts
 LEFT JOIN {prefix}canonical_session_calendar cal
 ON b.instrument_id=cal.instrument_id AND b.timeframe=cal.timeframe
 AND cal.session_date=CASE WHEN b.timeframe='1d'
 THEN timezone('Europe/Moscow',v.bar_start_ts)::DATE ELSE timezone('UTC',v.bar_start_ts)::DATE END
 LEFT JOIN canonical_contract_economics e"""
    sql = replace(sql, f"FROM {table} b LEFT JOIN canonical_contract_economics e", join)
    sql = replace(
        sql,
        "AND b.ts>=e.effective_from_ts AND (e.effective_to_ts IS NULL OR b.ts<e.effective_to_ts)",
        "AND e.clearing_type='mc' AND v.bar_end_ts IS NOT NULL AND "
        "least(v.bar_end_ts,cal.session_close_ts)>=e.effective_from_ts "
        "AND (e.effective_to_ts IS NULL OR "
        "least(v.bar_end_ts,cal.session_close_ts)<e.effective_to_ts)",
    )
    # A latest-row tiebreaker can silently select a conflicting as-of interval.
    rank = sql.index("ORDER BY e.effective_from_ts DESC NULLS LAST")
    pos = sql.rindex("PARTITION BY", 0, rank)
    keys = sql[pos:rank].strip()
    first = sql.rindex("dense_rank()" if table == "cf_timeline" else "row_number()", 0, pos)
    stop = sql.index(")", rank) + 1
    return (
        sql[:first]
        + "CASE WHEN count(*) OVER ("
        + keys
        + ")>1 THEN error('ambiguous economics') ELSE 1 END"
        + sql[stop:]
    )


def research(sql):
    sql = by_bar_end(sql, "canonical_bars", "")
    projections = ",".join("e." + c + " AS execution_" + c for c in ECON)
    sql = replace(
        sql,
        "SELECT b.*,e.step_price_rub AS",
        "SELECT b.*,"
        + projections
        + ",e.effective_to_ts AS economics_effective_to_ts,e.step_price_rub AS",
    )
    sql = replace(
        sql,
        '"execution_step_price_rub",',
        "".join(f'"execution_{c}",' for c in ECON)
        + '"economics_effective_to_ts","execution_step_price_rub",',
    )
    sql = replace(
        sql,
        "**{key: key for key in economics},",
        '"planned_roll_exit_date":"planned_roll_exit_date" if pit else "NULL::DATE",\n'
        "            **{key: key for key in economics},",
    )
    sql = replace(
        sql, "p.bar_start_ts,p.bar_end_ts,", "p.bar_start_ts,p.bar_end_ts,p.source_interval,"
    )
    return replace(
        sql,
        "SELECT *,CASE bar_usage_profile",
        """SELECT *,
       coalesce(planned_roll_exit_date=session_date AND
         CASE WHEN timeframe='1d' AND source_interval=1440
           THEN bar_end_ts+INTERVAL 1 SECOND=timezone('Europe/Moscow',(session_date+1)::TIMESTAMP)
                AND bar_end_ts+INTERVAL 1 SECOND>=session_close_ts
           WHEN source_interval IN (1,10,60)
           THEN epoch(bar_end_ts)+1=epoch(session_close_ts)
                - epoch(session_close_ts)%(source_interval*60)
         END,false) execution_roll_exit, CASE bar_usage_profile""",
    )


def proof(sql):
    for anchor, field in (
        ("economics_model_version", "economics_effective_to_ts"),
        ("execution_high", "execution_fx_rate_to_rub"),
        ("execution_lot_volume", "execution_last_settle_price"),
        ("execution_open", "execution_min_step"),
        ("execution_step_price_rub", "execution_roll_exit"),
    ):
        expr = f'"{field}"'
        if field.endswith("_ts"):
            expr = f"epoch_us({expr})"
        if field == "execution_roll_exit":
            expr += "::bigint"
        token = f'"{anchor}":='
        sql = replace(sql, token, f'"{field}":={expr},' + token)
    return sql


def pack(original, overlay):
    result = io.BytesIO()
    updates = {k.removeprefix("bench/"): v for k, v in overlay.items() if k.startswith("bench/")}
    with ZipFile(io.BytesIO(original)) as reader, ZipFile(result, "w") as writer:
        for entry in reader.infolist():
            name = entry.filename
            body = reader.read(entry)
            if name in updates:
                if digest(body) != PINS["bench/" + name]:
                    raise ValueError(f"embedded source differs: {name}")
                body = updates.pop(name)
            writer.writestr(entry, body)
    if updates:
        raise ValueError("missing worker sources")
    return result.getvalue()


def build(source, destination, *, calendar=None, calendar_sha256=None):
    if destination.resolve().is_relative_to(source.resolve().parent):
        raise ValueError("staging must be outside the release root")
    raw = {name: (source / name).read_bytes() for name in PINS}
    for name, pin in PINS.items():
        if digest(raw[name]) != pin:
            raise ValueError("source drift: " + name)
    plans = approved_schedule(calendar, calendar_sha256)
    files = {k: b.decode() for k, b in raw.items() if k != "worker.zip"}
    meta = "bench/metadata-codec-v1.json"
    layout = json.loads(files[meta])
    layout["public_schema"]["sha256"] = SCHEMA
    if (
        digest(
            json.dumps(layout, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        )
        != CODEC
    ):
        raise ValueError("unapproved layout")
    files[meta] = json.dumps(layout, indent=2)
    guard = "bench/resident_shared_metadata.py"
    files[guard] = replace(files[guard], OLD_CODEC, CODEC)
    driver = "bench/resident_pair_economics.py"
    files[driver] = replace(
        files[driver],
        'cfg["margin_calibration_as_of_date"]',
        'cfg.get("margin_calibration_as_of_date")',
    )
    files[driver] = replace(
        files[driver],
        '    db.execute("SET VARIABLE model=',
        '    if MOEX_CONTRACT_ECONOMICS_MODEL_VERSION!="moex_contract_economics_v7":\n'
        '        raise ValueError("v7 application required")\n'
        '    db.execute("SET VARIABLE model=',
    )
    files[driver] = replace(files[driver], "p.trade_date=getvariable('calibration') OR ", "")
    files[driver] = replace(files[driver], "Include the calibration only as evidence. ", "")
    for clock in ("session", "expected"):
        files[driver] = replace(
            files[driver],
            f"session_date,{clock}_open_ts FROM",
            f"session_date,{clock}_open_ts,{clock}_close_ts FROM",
        )
    files[driver] = replace(files[driver], '    (out/"executed.sql").write_text(sql)', "")
    files[driver] = replace(
        files[driver],
        '    db.execute("BEGIN")',
        '    (out/"executed.sql").write_text(sql)\n    db.execute("BEGIN")',
    )
    values = "bench/resident_pair_economics.sql"
    files[values] = economics(files[values])
    files[CF] = cf(files[CF], plans, bounded=True)
    files["sql/cf.sql"] = cf(files["sql/cf.sql"], plans, bounded=False)
    files["sql/l0.py"] = research(files["sql/l0.py"])
    # libResidentDuck.so declares the old STRUCT. Never substitute fields
    # or pass a different ABI to that binary.
    files["native/proof.v7.sql"] = proof(files.pop("native/proof.sql"))
    files[STAGE] = replace(
        files[STAGE],
        "            projection = []",
        """            if table == 'continuous_front_bars':
                incoming = db.execute("DESCRIBE temp.main.continuous_front_bars").fetchall()
                if {r[0] for r in schema} != {r[0] for r in incoming}:
                    raise ValueError("CF parent schema migration required")
            projection = []""",
    )
    for path, separator, count in (
        ("bench/cf_stage.py", ", ", 1),
        ("bench/native_owners.py", ",", 2),
    ):
        before = ['"canonical_bars"', '"canonical_contract_economics"']
        extra = ['"canonical_bar_provenance"', '"canonical_session_calendar"']
        files[path] = replace(
            files[path],
            separator.join(before),
            separator.join([before[0], *extra, before[1]]),
            count,
        )
    for name, body in files.items():
        if name.endswith(".py"):
            compile(body, name, "exec")
    overlay = {k: v.encode() for k, v in files.items()}
    overlay["worker.zip"] = pack(raw["worker.zip"], overlay)
    receipt = dict(
        sources=PINS,
        files={k: digest(v) for k, v in overlay.items()},
        calendar_sha256=calendar_sha256 if plans else None,
        public_schema_sha256=SCHEMA,
        codec_sha256=CODEC,
        calendar_required=not bool(plans),
        status="BLOCKED",
        pending=[
            "rebuild resident_proof UDF for native/proof.v7.sql and validate on Linux",
            "review v7 app binding, full calendar coverage and schema migration",
        ],
    )
    destination.mkdir(parents=True, exist_ok=False)
    for name, data in overlay.items():
        (destination / name).parent.mkdir(parents=True, exist_ok=True)
        (destination / name).write_bytes(data)
    (destination / "money-overlay.json").write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--calendar", type=Path)
    parser.add_argument("--calendar-sha256")
    args = parser.parse_args()
    build(**vars(args))
