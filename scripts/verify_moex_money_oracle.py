"""Audit retained MOEX rows and exercise the futures ledger on independent tick scenarios.

Run with PYTHONPATH pointing at the adapter checkout's src. Requires duckdb.
Inputs are a read-only one-file market root and a reviewed binding SHA-256.
Only stdout is written. Exit 1 means at least one ledger check failed.
The fixed December control uses reported STEPPRICE, not exchange settlement VM.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from itertools import product
from pathlib import Path
from statistics import median, quantiles

import pandas as pd

D = Decimal
CONTROL = date(2026, 12, 15)
ASSETS = set("BR GOLD MIX MXI NASD NG PLD PLT RGBI RTS SILV SPYF WHEAT".split())
BUDGET = D("100000")
TOLERANCE = D("0.0000001")  # float adapter vs exact Decimal, RUB per record


def check(condition, message):
    if not condition:
        raise ValueError(message)


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def verify_pin(root, binding_sha, db):
    selection = json.loads((root / "storage-selection.json").read_bytes())
    check(selection["binding_sha256"] == binding_sha, "selection changed")
    raw = (root / "bindings" / f"{binding_sha}.json").read_bytes()
    check(digest(raw) == binding_sha, "binding hash")
    binding = json.loads(raw)
    sid = binding["research"]["snapshot_id"]
    checked = json.loads((root / "accepted" / sid / "selected.json").read_bytes())
    keys = ("revision", "binding_sha256", "engine")
    check(checked == {key: selection[key] for key in keys}, "acceptance receipt")
    generations = root / "generations"
    check(
        json.loads((generations / "published_current.json").read_bytes())["id"] == sid,
        "generation changed",
    )
    raw = (generations / f"{sid}.json").read_bytes().strip()
    check(digest(raw) == sid == binding["research"]["manifest_sha256"], "manifest hash")
    manifest = json.loads(raw)
    check(
        manifest["data"] == binding["data"]["snapshot_id"] == binding["data"]["manifest_sha256"],
        "data parent",
    )
    check(
        binding["catalogs"]["market_current"]["path"] == "generations/market.duckdb",
        "wrong catalog",
    )
    check(
        manifest["db_sha256"] == binding["catalogs"]["market_current"]["sha256"], "catalog receipt"
    )
    (state,) = db.execute("SELECT payload FROM __market_state").fetchall()
    check(json.loads(state[0]) == manifest["compact"], "transaction mismatch")
    return dict(
        binding=binding_sha,
        data=manifest["data"],
        research=sid,
        source=manifest["compact"]["source"],
        session=manifest["session"],
    )


def payload(text, sha):
    # The historic serializer retained spaces. The current one uses compact JSON.
    data = json.loads(text)
    check(
        any(
            digest(json.dumps(data, ensure_ascii=False, sort_keys=True, separators=sep).encode())
            == sha
            for sep in (None, (",", ":"))
        ),
        "raw payload hash",
    )
    return json.loads(text, parse_float=D, parse_int=D)


def reported_step(quote, fx):
    # Reconstitute each input before multiplying. NAH7 on 9 Dec is an exact half tie.
    exact = D(str(quote)) * D(str(fx))
    return exact.quantize(D("0.00001"), rounding=ROUND_HALF_UP)


def productbook_vm(minimum, rub, ticks):
    """MOEX Productbook 2022 p.169 example only. No assumed 2026 settlement entitlement."""
    unit = (rub / minimum).quantize(D("0.00001"), rounding=ROUND_HALF_UP)
    return (unit * minimum * ticks).quantize(D("0.01"), rounding=ROUND_HALF_UP)


def expected_trade(*, movement, direction, size, closed, step_rub):
    """Integer exchange ticks and per-fill assumptions, independent of price conversion."""
    check(direction in ("long", "short") and size > 0 and int(size) == size, "direction or size")
    check(step_rub.is_finite() and step_rub > 0, "invalid STEPPRICE")
    sign = 1 if direction == "long" else -1
    gross = sign * movement * size * step_rub
    charged = size * (2 if closed else 1)
    fee, slip = D("1.25") * charged, step_rub * charged
    return dict(gross_pnl=gross, commission=fee, slippage=slip, net_pnl=gross - fee - slip)


def check_adapter(adapter, raw, fx, quote):
    # Synthetic fills, identical input for both versions. No use of post-session
    # captures as historical trading signals or forecasts.
    step, rub, entry = raw["MINSTEP"], raw["STEPPRICE"], raw["LASTSETTLEPRICE"]
    index = pd.date_range("2026-12-15 09:00Z", periods=2, freq="15min")
    row = dict(
        execution_min_step=float(step),
        execution_step_price_rub=float(rub),
        execution_lot_volume=float(raw["LOTVOLUME"]),
        execution_fx_rate_to_rub=fx,
        execution_tick_value_currency=quote,
        execution_margin_required_estimate=float(raw["INITIALMARGIN"]),
        economics_model_version="moex_contract_economics_v7",
        economics_effective_from_ts="2026-12-15T03:50:00Z",
        active_contract_id=raw["SECID"],
        roll_epoch=1,
    )
    metadata = pd.DataFrame([row, row], index=index)
    summary = dict(tests=0, failed=0, max_error_rub=D(0), target_tick_rub=rub)
    for direction, movement, qty, closed in product(
        ("long", "short"), (1, -1, 10, -10, 100, -100), (1, 3), (True, False)
    ):
        expected = expected_trade(
            movement=movement, direction=direction, size=qty, closed=closed, step_rub=rub
        )
        record = dict(
            id=0,
            entry_idx=0,
            exit_idx=1,
            entry_price=float(entry),
            exit_price=float(entry + step * movement),
            size=qty,
            direction=int(direction == "short"),
            status=int(closed),
        )
        ledger = adapter.trade_ledger_from_vectorbt_records(
            records=[record],
            run_row={"backtest_run_id": "control", "initial_cash": float(BUDGET)},
            index=index,
            metadata_frame=metadata,
            risk_cash_frame=None,
            risk_per_contract_frame=None,
            margin_required_frame=None,
            commission_per_contract=1.25,
            slippage_ticks=1.0,
        )
        (actual,) = ledger.trade_rows
        error = max(abs(D(str(actual[k])) - v) for k, v in expected.items())
        if summary["tests"] == 0:
            summary["one_tick_rub"] = actual["gross_pnl"]
            summary["observed_min_step"] = actual["tick_size"]
        summary["tests"] += 1
        summary["failed"] += int(error > TOLERANCE or D(str(actual["tick_size"])) != step)
        summary["max_error_rub"] = max(summary["max_error_rub"], error)
    return summary


# Fixed local 09:00 MSK checkpoint: same contract, clearing, settlement and valid interval.
# A late fetch is retained as a retrospective reference only. Never feed this to sizing.
PAIRS = """
WITH quotes AS (
 SELECT trade_date, moex_secid, source_document_hash, raw_payload_json, fetched_at_utc,
        (trade_date + TIME '09:00') AT TIME ZONE 'Europe/Moscow' AS checkpoint
 FROM raw_moex_contract_securities
 WHERE source_id='moex_iss_futures_securities' AND board='RFUD'
   AND trade_date BETWEEN '2026-03-01' AND '2026-12-15'
)
SELECT q.*, c.maturity_rank, c.last_settle_price, c.margin_required_estimate,
       c.margin_calibration_as_of_date, c.step_price_rub, c.fx_rate_to_rub, c.tick_value_currency,
       c.min_step, c.economics_session_date, c.model_quality, c.lot_volume
FROM quotes q LEFT JOIN canonical_contract_economics c
ON c.contract_id=q.moex_secid AND c.effective_session_date=q.trade_date AND c.clearing_type='mc'
AND c.effective_from_ts <= checkpoint
AND (checkpoint < c.effective_to_ts OR c.effective_to_ts IS NULL)
ORDER BY trade_date, moex_secid
"""


def margin_stats(rows):
    if not rows:
        return {"pairs": 0}
    errors = [r["error_pct"] for r in rows]
    pct = quantiles(errors, n=20, method="inclusive") if len(rows) > 1 else errors
    return dict(
        pairs=len(rows),
        sessions=len({r["day"] for r in rows}),
        bias_pct=sum(errors) / len(rows),
        median_pct=median(errors),
        mae_pct=sum(map(abs, errors)) / len(rows),
        p05_pct=pct[0],
        p95_pct=pct[-1],
        worst=min(rows, key=lambda x: x["error_pct"]),
        under=sum(e < 0 for e in errors),
        oversize=sum(r["excess"] > 0 for r in rows),
        undersize=sum(r["excess"] < 0 for r in rows),
        max_extra=max(0, max(r["excess"] for r in rows)),
        fetched_after_checkpoint=sum(r["late"] for r in rows),
    )


def quotes_report(db, adapter):
    keys, matched, controls = set(), [], {}
    for (
        day,
        sec,
        sha,
        text,
        fetched,
        mark,
        rank,
        settle,
        estimated,
        calibration,
        step,
        fx,
        quote,
        minimum,
        source_day,
        quality,
        lot,
    ) in db.execute(PAIRS).fetchall():
        raw = payload(text, sha)
        check((day, sec) not in keys and raw["SECID"] == sec, "duplicate or wrong SECID")
        keys.add((day, sec))
        if (
            rank is None
            or estimated is None
            or settle is None
            or raw.get("LASTSETTLEPRICE") != D(str(settle))
        ):
            continue
        if not (f"{day} 00:00:00" <= raw["IMTIME"] <= f"{day} 09:00:00"):
            continue
        if quality not in ("calibrated_asset_rank", "calibrated_nearest_rank"):
            continue
        check(calibration <= source_day < day, "future calibration in comparison")
        # Match the published five-decimal STEPPRICE even at exact half ties.
        check(
            raw["MINSTEP"] == D(str(minimum))
            and raw["LOTVOLUME"] == D(str(lot))
            and raw["STEPPRICE"] == reported_step(quote, fx),
            f"specification mismatch for {sec}, {day}",
        )
        official, estimate = raw["INITIALMARGIN"], D(str(estimated))
        check(estimate > 0 and official > 0, "invalid margin")
        matched.append(
            dict(
                day=day,
                sec=sec,
                rank=rank,
                calibration_type=quality,
                binary_rounding_error=(
                    D(str(step)).quantize(D("0.00001"), rounding=ROUND_HALF_UP) != raw["STEPPRICE"]
                ),
                sha=sha,
                as_of=calibration,
                imtime=raw["IMTIME"],
                late=fetched > mark,
                estimate=estimate,
                official=official,
                error_pct=(estimate / official - 1) * 100,
                excess=int(BUDGET // estimate - BUDGET // official),
            )
        )
        if day == CONTROL and rank == 1:
            asset = raw["ASSETCODE"]
            check(asset not in controls, "duplicate control asset")
            controls[asset] = dict(
                matched[-1],
                canonical_step_rub=step,
                reported_min_step=raw["MINSTEP"],
                **check_adapter(adapter, raw, fx, quote),
            )
    check(set(controls) == ASSETS, "incomplete control set")
    return dict(
        raw_rows=len(keys),
        controls=controls,
        source="https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
        productbook_2022_example_only_rts_rub={
            n: productbook_vm(
                controls["RTS"]["reported_min_step"], controls["RTS"]["target_tick_rub"], n
            )
            for n in (1, 100)
        },
        margin=dict(
            budget_rub=BUDGET,
            binary_rounding_errors=sum(r["binary_rounding_error"] for r in matched),
            all_ranks=margin_stats(matched),
            front_rank=margin_stats([r for r in matched if r["rank"] == 1]),
            by_calibration={
                name: margin_stats([r for r in matched if r["calibration_type"] == name])
                for name in ("calibrated_asset_rank", "calibrated_nearest_rank")
            },
            checkpoint="09:00 MSK, same settlement, IMTIME same day by cutoff",
            paired_keys_sha256=digest(
                json.dumps([(str(r["day"]), r["sec"], r["sha"]) for r in matched]).encode()
            ),
        ),
    )


def fx_report(db):
    rates = {}
    for day, kind, text, sha in db.execute("""
        SELECT trade_date, clearing_type, raw_payload_json, source_document_hash
        FROM raw_moex_indicative_fx_rates WHERE fx_pair='USD/RUB'
        AND trade_date IN ('2026-08-14','2026-08-17','2026-12-14','2026-12-15')
        ORDER BY trade_date, clearing_type
    """).fetchall():
        raw = payload(text, sha)
        key = f"{day}-{kind}"
        check(
            key not in rates and raw["tradedate"] == str(day) and raw["clearing"] == kind,
            "ambiguous FX",
        )
        rates[key] = dict(time=raw["tradetime"], value=raw["rate"], sha=sha)
    check(len(rates) == 8, "missing USD/RUB date or clearing")
    matched = []
    for sec, step, quote, rule, params_hash, snapshot_hash in db.execute("""
        SELECT c.contract_id, c.official_step_price, c.tick_value_currency,
               c.source_flags_json::JSON->>'step_price_rule_tick_value_quote',
               p.source_document_hash, p.enrichment_provenance_json::JSON->>'snapshot_hash'
        FROM canonical_contract_economics c JOIN canonical_contract_parameters p
        ON p.moex_secid = c.contract_id AND p.trade_date = c.economics_session_date
        AND p.source_document_hash = (c.source_document_hashes_json::JSON->>'contract')
        WHERE c.quote_currency='USD' AND c.effective_session_date='2026-08-17'
        AND c.economics_session_date='2026-08-14' AND c.clearing_type='mc'
        AND c.official_step_price>0 ORDER BY c.contract_id
    """).fetchall():
        matched.append(
            dict(
                sec=sec,
                reported=D(str(step)),
                tc=reported_step(rule, rates["2026-08-14-tc"]["value"]),
                mc=reported_step(rule, rates["2026-08-14-mc"]["value"]),
                quote=quote,
                regime_quote=rule,
                params_hash=params_hash,
                snapshot_hash=snapshot_hash,
            )
        )
    check(matched and len(matched) == len({r["sec"] for r in matched}), "August keys")
    return dict(
        rates=rates,
        august_usd=len(matched),
        tc_matches=sum(r["reported"] == r["tc"] for r in matched),
        mc_matches=sum(r["reported"] == r["mc"] for r in matched),
        rts=next(r for r in matched if r["sec"] == "RIU6"),
        evidence="Enriched contract parameters vs RAW indicative rates",
    )


def main():
    import duckdb

    from trading_advisor_3000.product_plane.research.backtests import money

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", type=Path, required=True)
    parser.add_argument("--binding-sha256", required=True)
    args = parser.parse_args()
    catalog = args.market / "generations" / "market.duckdb"
    with duckdb.connect(
        str(catalog),
        read_only=True,
        config={"threads": 2, "memory_limit": "1GB", "temp_directory": ""},
    ) as db:
        db.execute("SET TimeZone='UTC'")
        pin = verify_pin(args.market, args.binding_sha256, db)
        report = quotes_report(db, money)
        report.update(
            pin=pin,
            fx=fx_report(db),
            adapter=money.MONEY_MODEL_VERSION,
            adapter_sha256=digest(Path(money.__file__).read_bytes().replace(b"\r\n", b"\n")),
            tolerance_rub=TOLERANCE,
            duckdb=duckdb.__version__,
        )
        check(pin == verify_pin(args.market, args.binding_sha256, db), "pointer changed")
    for key in ("tests", "failed"):
        report[key] = sum(r[key] for r in report["controls"].values())
    print(json.dumps(report, indent=2, default=str, allow_nan=False))
    return int(report["failed"] != 0)


if __name__ == "__main__":
    raise SystemExit(main())
