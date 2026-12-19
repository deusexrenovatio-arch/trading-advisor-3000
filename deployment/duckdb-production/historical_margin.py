"""Offline DuckDB historical GO. Uses dated archival risk, never a calibrated multiplier.

build(connection, archive_path, targets_path, since=...) returns the name of a
session-local table, never writes a persistent table or changes the connection's timezone.
since limits economics_session_date inclusively, not effective_session_date.
All claims of availability are retrospective. Do not feed this to a live broker.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
from bisect import bisect_left
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, localcontext
from decimal import Decimal as D
from functools import lru_cache
from pathlib import Path

RMS_PIN = "831dd72870bf7c72ad40137d8b279c3e513ff2ab13b1ce10bdfde5a2a1cf1c2c"
TARGETS_PIN = "a353a2270a952cba09d4a394b35e80c6db96dd9c3c4be942edad189dc934c776"
MSK = timezone(timedelta(hours=3))
RUB = {"MIX", "MXI", "RGBI", "WHEAT"}
USD = {"BR", "GOLD", "NASD", "NG", "PLD", "PLT", "RTS", "SILV", "SPYF"}
FIRST_IR = "2023-06-13"
FIRST_RADIUS = "2023-06-26"
LAST_IR = "2026-12-18"
NOTICE_ROOT = "https://www.nationalclearingcentre.ru/catalog/0701/"
ADDONS = {
    k: D(v)
    for k, v in dict(
        BR=".011", SPYF=".004", SILV=".006", RTS=".007", MIX=".003", MXI=".003"
    ).items()
}
# Restrict announcements to independently observed stale MR1 intervals.
CORRECTIONS = {
    (day, a): (D(m), url)
    for days, url, values in [
        (
            ("2023-01-10", "2023-01-11"),
            "65522",
            dict(BR=".18", NG=".19", PLD=".17", PLT=".10", SILV=".11"),
        ),
        (("2023-03-21", "2023-03-22"), "66108", dict(MIX=".15", MXI=".15", RTS=".15")),
    ]
    for day in days
    for a, m in values.items()
}


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def _archive(path):
    p = Path(path)
    if p.name == "journals.json":
        if __package__:
            from .freeze_rms import compress
        else:
            from freeze_rms import compress
        compressed = compress(p)
    else:
        compressed = p.read_bytes()
    data = gzip.decompress(compressed)
    if _sha(data) != RMS_PIN:
        raise ValueError("unapproved historical RMS projection")
    return {(x["a"], x["d"]): x for x in json.loads(data)["rows"]}


def _stamp(v):
    dt = v if isinstance(v, datetime) else datetime.fromisoformat(v)
    if dt.tzinfo is None:
        raise ValueError("missing timestamp zone")
    return dt.astimezone(MSK)


def _pos(v):
    if v is None or v == "":
        return None
    d = D(str(v))
    return d if d.is_finite() and d > 0 else None


def _official(c, path, start):
    """Both sources require same-day IMTIME. Do not apply a later day's snapshot."""
    found = {}

    def accept(r):
        if not r["imtime"] or r["board"] != "RFUD":
            return
        t = datetime.fromisoformat(r["imtime"])
        if t.tzinfo is None:
            t = t.replace(tzinfo=MSK)
        day = r["effective_session_date"]
        if _stamp(t).date().isoformat() != day or t > _stamp(r["observed_at"]):
            return
        settle = (
            r["last_settle_price"]
            if r["last_settle_price"] not in (None, "")
            else r["prevsettleprice"]
        )
        key = (r["assetcode"], r["contract_id"], day)
        item = (
            r["expiration_date"],
            _pos(r["min_step"]),
            _pos(r["lot_volume"]),
            _pos(r["official_step_price"]),
            _pos(settle),
            _pos(r["initial_margin"]),
            t,
            r["source_document_hash"],
        )
        if key in found and item != found[key]:
            raise ValueError(f"conflicting same-day ISS evidence: {key}")
        found[key] = item

    if path is not None:
        data = Path(path).read_bytes()
        if _sha(data) != TARGETS_PIN:
            raise ValueError("unapproved historical ISS supplement")
        for r in csv.DictReader(data.decode("utf-8-sig").splitlines()):
            if r["effective_session_date"] >= start.isoformat():
                accept(r)
    rows = c.execute(
        """
  SELECT trade_date,assetcode,moex_secid,source_document_hash,fetched_at_utc,raw_payload_json
  FROM main.raw_moex_contract_securities
  WHERE trade_date>=? AND official_initial_margin>0 AND board='RFUD'
  AND source_id IN ('moex_iss_futures_securities','moex_iss_forts_securities')
  """,
        [start],
    ).fetchall()
    for day, a, contract, h, when, raw in rows:
        if a not in USD | RUB:
            continue
        if _sha(raw.encode()) != h:
            raise ValueError("bad ISS payload hash")
        x = json.loads(raw)
        if (a, contract) != (x["ASSETCODE"], x["SECID"]):
            raise ValueError("bad ISS identity")
        accept(
            dict(
                assetcode=a,
                contract_id=contract,
                effective_session_date=day.isoformat(),
                board=x["BOARDID"],
                expiration_date=x["LASTTRADEDATE"],
                initial_margin=x["INITIALMARGIN"],
                official_step_price=x["STEPPRICE"],
                min_step=x["MINSTEP"],
                lot_volume=x["LOTVOLUME"],
                last_settle_price=x.get("LASTSETTLEPRICE"),
                prevsettleprice=x.get("PREVSETTLEPRICE"),
                imtime=x.get("IMTIME"),
                source_document_hash=h,
                observed_at=when,
            )
        )
    return found


@lru_cache(maxsize=8192)
def _multiplier(ir, d):
    return (ir * d / 365).exp()


def _curve(rms, a, day, d):
    if d == 0:
        return D(0), None, None
    # Backfill only the initial missing history. Carry only the frozen terminal
    # curve after the archive horizon. Never substitute through an interior gap.
    ref = min(max(day, FIRST_IR), LAST_IR)
    row = rms.get((a, ref), {})
    grid = row.get("t", [])
    if not grid or d < grid[0] or d > grid[-1]:
        return None, ref, row.get("ir_hash")
    j = bisect_left(grid, d)
    value = _pos(row["ir"][j])
    if grid[j] != d:
        prior = _pos(row["ir"][j - 1])
        if prior is None or value is None:
            return None, ref, row["ir_hash"]
        value = prior + (value - prior) * (d - grid[j - 1]) / (grid[j] - grid[j - 1])
    return value, ref, row["ir_hash"]


# Windowing happens before the since filter. An incremental run must recover
# the most recent independently dated quote unit even on official-only days.
_INPUTS = """
WITH units AS (
 SELECT assetcode,min_step,lot_volume,quote_currency,economics_session_date AS unit_day,
  min(round(tick_value_currency,9)) AS unit_quote,
  count(distinct round(tick_value_currency,9)) AS unit_count,
  min(json_extract_string(source_document_hashes_json,'$.contract')) AS unit_hash
 FROM main.canonical_contract_economics
 WHERE coalesce(json_extract_string(source_flags_json,'$.source_step_price_source'),
    json_extract_string(source_flags_json,'$.step_price_source'))='contract_parameter_regime'
 GROUP BY 1,2,3,4,5
), intervals AS (
 SELECT instrument_id,session_date,min(expected_open_ts) AS opening,
        max(expected_close_ts) AS closing
 FROM main.canonical_session_intervals GROUP BY 1,2
), base AS (
 SELECT *,coalesce(json_extract_string(source_flags_json,
   '$.source_effective_session_date')::DATE,effective_session_date) AS source_day
 FROM main.canonical_contract_economics
), occupied AS (
 SELECT DISTINCT instrument_id,source_day FROM base
), missing AS (
 SELECT DISTINCT b.instrument_id,b.source_day,b.economics_session_date AS ed,
        b.effective_from_ts AS lo,b.effective_to_ts AS hi
 FROM base b
 ANTI JOIN main.canonical_session_calendar s ON s.instrument_id=b.instrument_id
  AND s.timeframe='15m' AND s.session_date=b.source_day
 ANTI JOIN intervals i ON i.instrument_id=b.instrument_id AND i.session_date=b.source_day
), calendar_hits AS (
 -- Count every overlap before testing containment. A partial second day is ambiguous.
 SELECT m.*,s.session_date AS actual,s.session_open_ts AS opening,s.session_close_ts AS closing,
  count(*) OVER w AS hits, countif(s.session_open_ts=m.lo) OVER w AS exact_hits
 FROM missing m JOIN main.canonical_session_calendar s
  ON s.instrument_id=m.instrument_id AND s.timeframe='15m'
  AND s.session_close_ts>m.lo AND (m.hi IS NULL OR s.session_open_ts<m.hi)
 WINDOW w AS (PARTITION BY m.instrument_id,m.source_day,m.ed,m.lo,m.hi)
), schedules AS (
 SELECT * FROM calendar_hits
 WHERE (opening=lo AND exact_hits=1)
    OR (hits=1 AND opening>lo AND closing<=hi
        AND actual>(lo AT TIME ZONE 'Europe/Moscow')::DATE)
 -- Never mix tenors from another economics window into an existing rank group.
 QUALIFY opening=lo OR count(*) OVER (PARTITION BY instrument_id,actual)=1
), joined AS (
 SELECT e.contract_id AS cid,e.instrument_id,e.assetcode AS a,e.economics_session_date AS ed,
 e.source_day, e.expiration_date AS expiry, e.clearing_type AS clearing,
 nx.actual AS candidate_day,nx.opening AS candidate_open,nx.closing AS candidate_close,
 occ.instrument_id IS NOT NULL AS already_occupied,
 e.effective_from_ts AS valid_from,e.effective_to_ts AS valid_to,
 e.min_step AS step,e.lot_volume AS lot,e.quote_currency AS ccy,e.last_settle_price AS settle,
 e.source_document_hashes_json AS hashes,e.source_flags_json AS flags,
 coalesce(s.session_open_ts,iv.opening) AS opening,
 coalesce(s.session_close_ts,iv.closing) AS closing,
 (s.session_open_ts IS NULL AND iv.opening IS NOT NULL) AS from_interval,
 u.unit_day,u.unit_quote,u.unit_count,u.unit_hash,
 fx.rate AS fx,fx.source_document_hash AS fx_hash,try_cast(fx.trade_time AS TIME) AS fx_time,
 p.mr1,p.radius_pct AS radius,p.radius_source AS rs,p.source_limits_hash AS mr_hash,
 p.source_staticparams_hash AS rad_hash
 FROM base e
 ASOF LEFT JOIN units u ON e.assetcode=u.assetcode AND e.min_step=u.min_step
  AND e.lot_volume=u.lot_volume AND e.quote_currency=u.quote_currency
  AND e.economics_session_date>=u.unit_day
 LEFT JOIN main.canonical_session_calendar s ON s.instrument_id=e.instrument_id
  AND s.session_date=e.source_day AND s.timeframe='15m'
 LEFT JOIN intervals iv ON iv.instrument_id=e.instrument_id
  AND iv.session_date=e.source_day
 LEFT JOIN schedules nx ON nx.instrument_id=e.instrument_id AND nx.source_day=e.source_day
  AND nx.ed=e.economics_session_date AND nx.lo=e.effective_from_ts
  AND nx.hi IS NOT DISTINCT FROM e.effective_to_ts
 LEFT JOIN occupied occ ON occ.instrument_id=e.instrument_id AND occ.source_day=nx.actual
 LEFT JOIN main.raw_moex_indicative_fx_rates fx ON fx.trade_date=e.economics_session_date
  AND fx.fx_pair='USD/RUB' AND fx.clearing_type='mc'
 LEFT JOIN main.canonical_asset_risk_parameters p ON p.assetcode=e.assetcode
  AND p.risk_session_date=e.economics_session_date
 WHERE e.economics_session_date>=? AND e.economics_session_date<?
), candidate AS (
 SELECT *, coalesce(opening IS NULL AND closing IS NULL AND NOT already_occupied
    AND candidate_day>source_day AND candidate_day<=expiry
    AND (candidate_open AT TIME ZONE 'Europe/Moscow')::DATE=candidate_day
    AND candidate_open<candidate_close
    AND (valid_to IS NULL OR candidate_open<valid_to),false) AS recovered
 FROM joined
), dated AS (
 SELECT * EXCLUDE(opening,closing),
  IF(recovered,candidate_day,source_day) AS day,
  IF(recovered,candidate_open,opening) AS opening,IF(recovered,candidate_close,closing) AS closing
 FROM candidate
)
SELECT *,row_number() OVER (PARTITION BY a,day ORDER BY expiry<day,expiry,cid) AS rnk
FROM dated ORDER BY a,day,rnk
"""


def _solve(r, rms, iss, lead):
    a = r["a"]
    ed = r["ed"].isoformat()
    day = r["day"].isoformat()
    flags = json.loads(r["flags"] or "{}")
    hashes = json.loads(r["hashes"] or "{}")
    flags = {
        k: v for k, v in flags.items() if not k.startswith(("risk_", "margin_", "historical_"))
    }
    hashes = {
        k: v
        for k, v in hashes.items()
        if k not in ("fx", "limits", "staticparams", "ir", "historical_iss", "front", "unit")
    }
    d = (r["expiry"] - r["day"]).days if r["expiry"] else None
    rank = r["rnk"] if d is not None and d >= 0 else None
    opening = r["opening"]
    step = _pos(r["step"])
    lot = _pos(r["lot"])
    f = _pos(r["settle"])
    quote = _pos(r["unit_quote"]) if r["unit_count"] == 1 else None
    fx = (
        D(1)
        if r["ccy"] == "RUB" and a in RUB
        else _pos(r["fx"])
        if r["ccy"] == "USD" and a in USD and r["fx_time"]
        else None
    )
    if quote and r["unit_hash"]:
        hashes["unit"] = r["unit_hash"]
    if fx and a in USD:
        hashes["fx"] = r["fx_hash"]
    tick = (quote * fx).quantize(D(".00001"), rounding=ROUND_HALF_UP) if quote and fx else None
    flags.setdefault("source_step_price_source", flags.get("step_price_source"))
    flags.update(
        source_clearing_type=r["clearing"],
        source_effective_session_date=r["source_day"],
        fx_clearing_type="mc" if fx and a in USD else "not_applicable" if a in RUB else None,
        step_price_source="historical_mc"
        if tick and a in USD
        else "historical_rub"
        if tick
        else "unavailable",
    )
    if r["recovered"]:
        flags["historical_session_reassigned"] = True
        flags["historical_session_open"] = opening.isoformat()
        if opening > r["valid_from"]:
            flags["historical_session_close"] = r["closing"].isoformat()
    flags.update(
        historical_reconstruction=True,
        historical_unit_day=r["unit_day"],
        historical_session_source="unique_contained_session"
        if r["recovered"] and opening > r["valid_from"]
        else "unique_calendar_open"
        if r["recovered"]
        else "intervals"
        if r["from_interval"]
        else "calendar"
        if opening
        else None,
        historical_step_price=flags["step_price_source"],
        historical_rms_projection=RMS_PIN,
    )
    # Keep the original step source for re-selecting native units on subsequent runs.
    source = rms.get((a, ed), {})
    mr = _pos(source.get("mr1"))
    mr_source = "archive"
    if mr:
        hashes["limits"] = source["mr1_hash"]
    elif r["mr_hash"]:
        mr = _pos(r["mr1"])
        mr_source = "dated_risk"
        if mr:
            hashes["limits"] = r["mr_hash"]
    if (day, a) in CORRECTIONS and mr:
        mr, ref = CORRECTIONS[day, a]
        flags["historical_mr_notice"] = NOTICE_ROOT + ref
        mr_source = "notice"
    radius = None
    rs = "unavailable"
    rd = None
    if a in RUB and r["ccy"] == "RUB":
        radius = D(0)
        rs = "pure_rub"
    elif a in USD and r["ccy"] == "USD":
        rd = max(FIRST_RADIUS, ed)
        raw = rms.get((a, rd), {})
        radius = _pos(raw.get("radius"))
        if radius:
            hashes["staticparams"] = raw["radius_hash"]
            rs = "initial_backfill" if rd != ed else "archive"
        elif ed == rd and r["rs"] == "source" and r["rad_hash"]:
            radius = _pos(r["radius"])
            if radius:
                hashes["staticparams"] = r["rad_hash"]
                rs = "dated_risk"
    flags.update(
        radius_source=rs,
        risk_session_date=ed if mr else None,
        risk_selection=mr_source if mr else "unavailable",
        historical_radius_day=rd,
        historical_radius_backfill=rs == "initial_backfill",
    )
    flags["historical_price_basis"] = "prior_settlement"
    out = dict(
        cid=r["cid"],
        ed=ed,
        assigned=day,
        cl=r["clearing"],
        quote=quote,
        fx=fx,
        tick=tick,
        mr=mr,
        radius=radius,
        rs=rs,
        days=d,
        rnk=rank,
        official=None,
        official_tick=None,
        base=None,
        adjusted=None,
        amount=None,
        quality="unavailable",
    )

    def finish(reason=None):
        if reason:
            flags["historical_reason"] = reason
        out["flags"] = json.dumps(flags, default=str, separators=(",", ":"), sort_keys=True)
        out["hashes"] = json.dumps(hashes, separators=(",", ":"), sort_keys=True)
        return out

    if d is not None and d < 0:
        out["quality"] = "expired"
        return finish("expired_before_session")
    if day <= ed or not rank:
        return finish("invalid_session_or_expiry")
    if not opening or not r["closing"]:
        return finish("missing_session")
    if (
        _stamp(opening).date() != r["day"]
        or not (r["valid_from"] <= opening < r["closing"])
        or (r["valid_to"] and r["valid_to"] <= opening)
    ):
        return finish("invalid_session_window")
    if not (tick and tick > 0 and step and lot and f and quote and fx):
        return finish("missing_units")
    if a in USD and datetime.combine(r["ed"], r["fx_time"], MSK) >= opening:
        return finish("late_fx")
    if f % step:
        return finish("off_grid_settlement")
    snap = iss.get((a, r["cid"], day))
    if snap:
        expiry, tick_size, volume, price, previous, go, stamp, h = snap
        if (
            (expiry, tick_size, volume, price, previous)
            == (r["expiry"].isoformat(), step, lot, tick, f)
            and go
            and stamp < r["closing"]
        ):
            out.update(amount=go, quality="historical_iss", official=go, official_tick=price)
            hashes["historical_iss"] = h
            flags.update(
                historical_imtime=stamp.isoformat(), historical_iss_after_open=stamp > opening
            )
            return finish()
        flags["historical_iss_rejected"] = True
    if not mr:
        return finish("missing_dated_mr1")
    if radius is None:
        return finish("missing_radius")
    if (
        not lead
        or lead["ed"] != r["ed"]
        or any(lead[k] != r[k] for k in ("ccy", "step", "lot", "unit_quote", "fx", "instrument_id"))
    ):
        return finish("incompatible_front")
    n = _pos(lead["settle"])
    if not n or n % step:
        return finish("invalid_front_settlement")
    hashes["front"] = json.loads(lead["hashes"])["contract"]
    ir, origin, ir_hash = _curve(rms, a, ed, d)
    if ir_hash:
        hashes["ir"] = ir_hash
    flags.update(
        historical_front=lead["cid"],
        historical_ir_day=origin,
        historical_ir=ir,
        historical_ir_backfill=bool(d and ed < FIRST_IR),
        historical_prior_ir=bool(d and ed > LAST_IR),
    )
    if ir is None:
        return finish("ir_outside_curve_or_missing")
    extra = D(0)
    if (
        a in ADDONS
        and (rank == 2 or (a == "RTS" and rank in (3, 4)))
        and opening >= datetime(2025, 8, 11, 19, tzinfo=MSK)
    ):
        extra = ADDONS[a]
        flags["historical_addon_notice"] = NOTICE_ROOT + "91098"
    flags["historical_addon"] = extra
    q = _multiplier(ir, d)
    base = (max((f + n * mr) * q - f, f - (f - n * mr) / q) + n * extra) * tick / step
    adjusted = base * (1 + radius / 100)
    amount = adjusted.quantize(D("0.0000000001"), rounding=ROUND_HALF_UP)
    if not _pos(amount):
        return finish("invalid_scenario")
    quality = "historical_rms"
    if d and ed > LAST_IR:
        quality = "historical_previous_ir"
    if rs == "initial_backfill":
        quality = "historical_initial_radius"
    if d and ed < FIRST_IR:
        quality = "historical_initial_ir"
    if mr_source == "notice":
        quality = "historical_initial_ir_notice" if d else "historical_rms_notice"
    out.update(amount=amount, quality=quality, base=base, adjusted=amount)
    return finish()


_SCHEMA = """cid VARCHAR, ed DATE, assigned DATE, cl VARCHAR, quote DOUBLE, fx DOUBLE,
 tick DOUBLE, mr DOUBLE, radius DOUBLE, rs VARCHAR, days INTEGER,
 rnk INTEGER, official DOUBLE, official_tick DOUBLE, base DOUBLE, adjusted DOUBLE,
 amount DOUBLE, quality VARCHAR, flags VARCHAR, hashes VARCHAR"""
_FIELDS = json.dumps([{s.split()[0]: s.split()[1] for s in _SCHEMA.split(",")}])
_OUTPUT = """
CREATE OR REPLACE TEMP TABLE historical_margin AS
SELECT e.* REPLACE (
 x.assigned AS effective_session_date,
 x.fx AS fx_rate_to_rub, x.quote AS tick_value_currency,x.tick AS step_price_rub,
 x.official_tick AS official_step_price, x.official AS official_initial_margin,
 x.mr AS mr1,x.radius AS radius_pct,x.rs AS radius_source,
 x.base AS margin_formula_base,x.adjusted AS margin_radius_adjusted,
 NULL::DOUBLE AS margin_calibration_factor,NULL::DATE AS margin_calibration_as_of_date,
 NULL::INTEGER AS margin_calibration_rank,NULL::VARCHAR AS margin_calibration_source,
 x.amount AS margin_required_no_buffer,0::DOUBLE AS margin_buffer_pct,
 x.amount AS margin_required_estimate,x.rnk AS maturity_rank,x.days AS days_to_expiry,
 'historical_go_v1' AS model_version,'moex_margin_buffer_policy_none_v2' AS buffer_policy_version,
 x.quality AS model_quality,x.flags AS source_flags_json,x.hashes AS source_document_hashes_json
) FROM main.canonical_contract_economics e
JOIN temp._historical_results x ON e.contract_id=x.cid
 AND e.economics_session_date=x.ed AND e.clearing_type=x.cl
"""


def _insert(c, batch):
    payload = json.dumps(batch, default=str, separators=(",", ":"), allow_nan=False)
    c.execute(
        "INSERT INTO temp._historical_results SELECT "
        "unnest(json_transform_strict(?, ?), recursive:=true)",
        [payload, _FIELDS],
    )
    batch.clear()


def build(connection, archive_path, targets_path, *, since=None):
    """Reconstruct only in TEMP. Pass frozen archive.json.gz or journals.json and targets.csv.
    Newest MR1 and Radius must be available as source-dated canonical risk or an
    approved RMS projection. Past the last verified curve, only IR may be held.
    """
    c = connection
    start = date.fromisoformat(str(since)) if since else date(1900, 1, 1)
    rms = _archive(archive_path)
    iss = _official(c, targets_path, start)
    first, year = (
        c.execute("""SELECT min(year(economics_session_date)),max(year(economics_session_date))
 FROM main.canonical_contract_economics""").fetchone()
    )
    c.execute("CREATE OR REPLACE TEMP TABLE _historical_results (" + _SCHEMA + ")")
    with localcontext() as ctx:
        ctx.prec = 42
        for y in range(max(start.year, first or start.year), (year or 0) + 1):
            cur = c.execute(_INPUTS, [max(start, date(y, 1, 1)), date(y + 1, 1, 1)])
            columns = [col[0] for col in cur.description]
            rows = cur.fetchall()
            batch = []
            lead = None
            for values in rows:
                row = dict(zip(columns, values, strict=True))
                if row["rnk"] == 1:
                    lead = row
                batch.append(_solve(row, rms, iss, lead))
                if len(batch) == 2048:
                    _insert(c, batch)
            if batch:
                _insert(c, batch)
    expected = c.execute(
        """SELECT count(*),count(distinct (contract_id,economics_session_date,clearing_type))
 FROM main.canonical_contract_economics WHERE economics_session_date>=?""",
        [start],
    ).fetchone()
    actual = c.execute(
        "SELECT count(*),count(distinct (cid,ed,cl)) FROM temp._historical_results"
    ).fetchone()
    if expected != actual or actual[0] != actual[1]:
        raise ValueError(f"economics key mismatch {expected}, {actual}")
    c.execute(_OUTPUT)
    c.execute("DROP TABLE temp._historical_results")
    return "historical_margin"
