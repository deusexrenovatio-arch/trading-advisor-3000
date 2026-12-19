"""Offline normal-regime sensitivities. These records are never margin packets."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
from datetime import date
from decimal import Decimal, DecimalException, localcontext
from pathlib import Path

from ...common.margin_policy import _number, scenario_amount
from .economics import MOEX_FX_OR_USD_LINKED_ASSETS, MOEX_USD_LINKED_ASSETS
from .margin_states import _MSK, _instant, _interpolate, _unique
from .rms_archive import iter_rms_archive
from .rms_history import RiskBook

_TERM = "staticparamskeyterm"
_ID = ("assetcode", "contract_id", "economics_session_date", "effective_session_date")
_PRICE = {
    *_ID,
    "session_open",
    "expiration_date",
    "maturity_rank",
    "last_settle_price",
    "front_settle",
    "front_contract_id",
    "front_assetcode",
    "front_maturity_rank",
    "lot_volume",
    "front_lot_volume",
    "front_min_step",
    "front_step_price_mc",
    "front_quote_currency",
    "front_economics_session_date",
    "fx_mc_ts_utc",
    "fx_tc_ts_utc",
    "min_step",
    "step_price_mc",
    "quote_currency",
    "fx_mc",
    "fx_tc",
    "radius_exempt",
    "addon_rate",
    "addon_reference",
}


def _lineage(rows):
    return dict(
        assetcode=rows[0]["assetcode"],
        day=rows[0]["tradedate"],
        journal=rows[0]["journal_sha256"],
        pages=sorted({r["page_sha256"] for r in rows}),
        latest_update=max(_instant(r["updatetime"]) for r in rows).isoformat(),
        captured_utc=max(_instant(r["retrieved_utc"]) for r in rows).isoformat(),
        published_utc=rows[0]["journal_published_utc"],
    )


def _inputs(book, row, report, days):
    asset, day = row["assetcode"], row["economics_session_date"]
    cut = _instant(row["session_open"])
    sources = report["sources"]

    def pick(block, as_of, code=asset):
        if not as_of:
            return ()
        return book.select(code, as_of, block, cut, published=False)

    def candidates():
        yield day
        yield book.previous(asset, day, cut)

    rates = pick("limits", day)
    if not rates or rates[0]["values"]["mr1"] is None:
        raise ValueError("missing_mr1")
    sources["limits"] = _lineage(rates)
    m = _number(rates[0]["values"]["mr1"])
    radius = ir = None
    r_day = i_day = None
    currency = row["quote_currency"]
    if row["radius_exempt"] == "1":
        if currency != "RUB" or asset.upper() in MOEX_FX_OR_USD_LINKED_ASSETS:
            raise ValueError("invalid_radius_exemption")
        static = pick("staticparams", day)
        if static:
            sources["staticparams"] = _lineage(static)
            if static[0]["values"]["radius"] not in (0, None):
                raise ValueError("conflicting_radius_exemption")
        radius = Decimal(0)
        report["radius_basis"] = "assumed_pure_rub"
    elif row["radius_exempt"] == "0":
        for candidate in candidates():
            static = pick("staticparams", candidate)
            if static and static[0]["values"]["radius"] is not None:
                radius = _number(static[0]["values"]["radius"], zero=True)
                sources["staticparams"] = _lineage(static)
                r_day = candidate
                report["radius_basis"] = "static" if day == candidate else "prior_static"
                break
        if radius is None and currency == "USD" and asset in MOEX_USD_LINKED_ASSETS:
            proxy = pick("limits", day, "Si")
            if proxy and proxy[0]["values"]["mr1"] is not None:
                radius = _number(proxy[0]["values"]["mr1"]) * 100
                sources["si_limits"] = _lineage(proxy)
                report["radius_basis"] = "si_mr1_sensitivity"
                r_day = day
    else:
        raise ValueError("invalid_radius_policy")
    if days:
        curve = pick(_TERM, day)
        if curve:
            i_day = day
        else:
            previous = book.previous(asset, day, cut)
            curve = pick(_TERM, previous)
            if curve:
                i_day = previous
        if curve:
            sources[_TERM] = _lineage(curve)
            points = [
                dict(t=r["values"]["t"], ir=_number(r["values"]["ir"], zero=True)) for r in curve
            ]
            terms = [p["t"] for p in points]
            if min(terms) <= days <= max(terms):
                ir = _interpolate(points, days)
    for name, origin in (("ir", i_day), ("radius", r_day)):
        report[name + "_day"] = origin
        report[name + "_age_days"] = (
            (date.fromisoformat(day) - date.fromisoformat(origin)).days if origin else None
        )
    report.update(
        mr1=float(m),
        ir=float(ir) if ir is not None else None,
        radius_pct=float(radius) if radius is not None else None,
    )
    return m, radius, ir


def _profiles(path, pin):
    if path is None and pin is None:
        return ()
    if path is None or hashlib.sha256(raw := path.read_bytes()).hexdigest() != pin:
        raise ValueError("unverified IR profiles")
    data = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique, parse_float=Decimal)
    if not isinstance(data, list) or len(data) < 2:
        raise ValueError("expected two stress curves")
    assets = set()
    for i, p in enumerate(data):
        fields = {"source", "published_on", "effective_on", "points"}
        if i >= 2:
            fields.update(("assetcode", "scope"))
            if (
                not all(isinstance(p.get(k), str) and p[k].strip() for k in ("assetcode", "scope"))
                or p["assetcode"] in assets
            ):
                raise ValueError("one named hypothesis per asset")
            assets.add(p["assetcode"])
        if set(p) != fields or not isinstance(p["source"], str) or not p["source"].strip():
            raise ValueError("missing IR source")
        date.fromisoformat(p["published_on"])
        date.fromisoformat(p["effective_on"])
        if not isinstance(p["points"], list) or not p["points"]:
            raise ValueError("empty IR profile")
        _interpolate(p["points"], p["points"][0]["t"])
    if data[0]["source"] == data[1]["source"]:
        raise ValueError("expected distinct IR sources")
    return data


def _calculate(book, row, result, profiles):
    session = date.fromisoformat(row["effective_session_date"])
    days = (date.fromisoformat(row["expiration_date"]) - session).days
    if not row["session_open"]:
        raise ValueError("missing_session_open")
    opened = _instant(row["session_open"])
    if (
        days < 0
        or date.fromisoformat(row["economics_session_date"]) >= session
        or opened.astimezone(_MSK).date() != session
    ):
        raise ValueError("inconsistent_session")
    f, n, step, tick, mc, tc = (
        _number(row[k])
        for k in (
            "last_settle_price",
            "front_settle",
            "min_step",
            "step_price_mc",
            "fx_mc",
            "fx_tc",
        )
    )
    for field in ("fx_mc_ts_utc", "fx_tc_ts_utc"):
        clock = _instant(row[field])
        if clock > opened or clock.astimezone(_MSK).date() != date.fromisoformat(
            row["economics_session_date"]
        ):
            raise ValueError("inconsistent_fx_clock")
    if (
        not row["front_contract_id"]
        or row["front_assetcode"] != row["assetcode"]
        or row["front_maturity_rank"] != "1"
        or row["front_quote_currency"] != row["quote_currency"]
        or row["front_economics_session_date"] != row["economics_session_date"]
        or any(
            _number(row["front_" + k]) != _number(row[k])
            for k in ("min_step", "step_price_mc", "lot_volume")
        )
    ):
        raise ValueError("incompatible_front_units")
    rank = int(row["maturity_rank"])
    if (rank == 1) != (row["front_contract_id"] == row["contract_id"]) or (rank == 1 and f != n):
        raise ValueError("inconsistent_front_rank")
    if rank < 1 or f % step or n % step or row["quote_currency"] not in ("RUB", "USD"):
        raise ValueError("invalid_spec")
    addon = _number(row["addon_rate"], zero=True)
    if not row["addon_reference"].strip():
        raise ValueError("missing_addon_basis")
    m, radius, ir = _inputs(book, row, result, days)
    market = _number(n * m * tick / step)
    result.update(
        market_rub=float(market),
        tenor_days=days,
        addon_rate=float(addon),
        addon_reference=row["addon_reference"],
    )
    if radius is not None:
        result["market_radius_rub"] = float(_number(market * (1 + radius / 100)))
    if radius is None:
        result.update(status="partial", reason="missing_components")
        return

    def amount(spot, extra, shock):
        return scenario_amount(
            dict(
                effective_session_date=session.isoformat(),
                last_trade_date=row["expiration_date"],
                maturity_rank=rank,
                settle=f,
                center=f,
                normalized_spot=spot,
                mr_base=m,
                mr_current=m,
                min_step=step,
                step_price_rub=tick,
                radius_pct=radius,
                ir_up=shock,
                ir_down=shock,
                addon_up=extra,
                addon_down=extra,
            )
        )

    # Independent reference shocks, even on dates with known curves so the
    # approximation can be evaluated blind. This is not a confidence interval.
    def visible(p):
        return (
            date.fromisoformat(p["published_on"]) < session
            and date.fromisoformat(p["effective_on"])
            <= date.fromisoformat(row["economics_session_date"])
            and min(pt["t"] for pt in p["points"]) <= days <= max(pt["t"] for pt in p["points"])
        )

    def sensitivity(p):
        shock = _interpolate(p["points"], days)
        return dict(source=p["source"], ir=float(shock), rub=amount(n, 0, shock))

    if profiles and days:
        if all(visible(p) for p in profiles[:2]):
            result["stress"] = [sensitivity(p) for p in profiles[:2]]
        for p in profiles[2:]:
            if p["assetcode"] == row["assetcode"] and visible(p):
                age = (
                    date.fromisoformat(row["economics_session_date"])
                    - date.fromisoformat(p["effective_on"])
                ).days
                result["notice_sensitivity"] = dict(sensitivity(p), scope=p["scope"], age_days=age)
    if days and ir is None:
        result.update(status="partial", reason="missing_ir")
        return
    # At expiration the rate enters only through exp(rate * 0).
    shock = Decimal(0) if days == 0 else ir
    status = "normal_scenario"
    if result["ir_age_days"] or result["radius_age_days"]:
        status = "prior_sensitivity"
    if result["radius_basis"] == "si_mr1_sensitivity":
        status = "proxy_sensitivity"
    result.update(
        status=status,
        normal_rub=amount(n, 0, shock),
        addon_rub=amount(n, addon, shock),
        tc_mc_rub=amount(n * tc / mc, addon, shock) if row["quote_currency"] == "USD" else None,
    )


def estimate(book: RiskBook, row: dict, *, profiles=()) -> dict:
    result = {k: row[k] for k in _ID}
    result.update(
        execution_admissible=False,
        model="retrospective_rms_normal_v1",
        status="unavailable",
        sources={},
        market_radius_rub=None,
        normal_rub=None,
    )
    try:
        with localcontext() as ctx:
            ctx.prec = 38
            _calculate(book, row, result, profiles)
    except (ValueError, DecimalException, OverflowError) as exc:
        result.update(status="unavailable", reason=str(exc))
    return result


def reconstruct(
    manifest: Path,
    manifest_sha256: str,
    prices: Path,
    prices_sha256: str,
    output: Path,
    *,
    profiles: Path | None = None,
    profiles_sha256: str | None = None,
) -> str:
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    shocks = _profiles(profiles, profiles_sha256)
    raw = prices.read_bytes()
    if hashlib.sha256(raw).hexdigest() != prices_sha256:
        raise ValueError("prices hash mismatch")
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), strict=True)
    if (
        not reader.fieldnames
        or set(reader.fieldnames) != _PRICE
        or len(reader.fieldnames) != len(_PRICE)
    ):
        raise ValueError("expected the price-only schema")
    rows = list(reader)
    keys = set()
    for row in rows:
        key = tuple(row[k] for k in ("assetcode", "contract_id", "effective_session_date"))
        if None in row or None in row.values() or not all(key) or key in keys:
            raise ValueError("malformed or duplicate price")
        keys.add(key)
    if not rows:
        raise ValueError("empty price history")
    days = [date.fromisoformat(r["economics_session_date"]) for r in rows]
    assets = {r["assetcode"] for r in rows}
    if assets & MOEX_USD_LINKED_ASSETS:
        assets.add("Si")
    book = RiskBook(
        iter_rms_archive(manifest, manifest_sha256, assets=assets, start=min(days), end=max(days))
    )
    digest = hashlib.sha256()
    with output.open("xb") as stream:
        for i, row in enumerate(rows, start=1):
            record = estimate(book, row, profiles=shocks)
            if "stress" in record or "notice_sensitivity" in record:
                record["profiles_sha256"] = profiles_sha256
            record.update(manifest_sha256=manifest_sha256, prices_sha256=prices_sha256, price_row=i)
            line = (
                json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
                + b"\n"
            )
            stream.write(line)
            digest.update(line)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("manifest", "manifest_sha256", "prices", "prices_sha256", "output"):
        parser.add_argument(key, type=str if key.endswith("sha256") else Path)
    parser.add_argument("--profiles", type=Path)
    parser.add_argument("--profiles-sha256")
    print(reconstruct(**vars(parser.parse_args())))


if __name__ == "__main__":
    main()
