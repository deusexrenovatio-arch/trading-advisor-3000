"""Admit closed FORTS intervals only. This module never requests a dated fixing."""

import hashlib
import json
import re
import runpy
from datetime import date, datetime, time, timedelta
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

MSK = ZoneInfo("Europe/Moscow")
MARKET = {"engine": "futures", "market": "forts"}
CALENDAR = "https://iss.moex.com/iss/apps/calendar/events.json?iss.meta=off&iss.only=off_days&year="
SCHEDULE = "provider/session_schedule_rules.20261207.json"
RELEASE_PIN = "d68191a68f96bf3579df838bf76b3ffb9eda93e09f25204ef2ef4acf2863f47f"
RECOVERY_END = time(18)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def pinned(path, expected):
    data = path.read_bytes()
    require(digest(data) == expected, f"changed input: {path.name}")
    return data


def owners(release, manifest):
    """Match the installed owners before executing the two pure release modules."""
    files = json.loads(pinned(manifest, RELEASE_PIN))["files"]
    admission = "provider/session_admission.py"
    for name in (
        admission,
        "sql/l0.py",
        "bench/canonical.sql",
        SCHEDULE,
        "provider/live_packet.py",
        "provider/moex-root.pem",
    ):
        pinned(release / name, files[name])
    for suffix in (
        "common.storage_selection",
        "data_plane.market_reads",
        "data_plane.moex.iss_client",
        "research.datasets.bar_usage",
        "research.datasets.materialize",
        "research.bar_usage_policy",
        "research.duckdb_cf_sql",
        "research.continuous_front_indicators.rules",
        "research.indicators.materialize",
        "research.indicators.registry",
        "research.indicators.volume_profile",
        "research.derived_indicators.materialize",
        "research.derived_indicators.registry",
    ):
        module = "trading_advisor_3000.product_plane." + suffix
        pinned(
            Path(import_module(module).__file__),
            files["app/src/" + module.replace(".", "/") + ".py"],
        )
    return SimpleNamespace(
        **runpy.run_path(str(release / admission)),
        run_l0=runpy.run_path(str(release / "sql/l0.py"))["run_l0"],
        sql=(release / "bench/canonical.sql").read_text(encoding="utf-8"),
        schedule=json.loads((release / SCHEDULE).read_bytes()),
        transport_pin=files["provider/live_packet.py"],
        ca_pin=files["provider/moex-root.pem"],
    )


def off_day(page, day):
    block = page["off_days"]
    fields = block["columns"]
    rows = block["data"]
    require(
        isinstance(rows, list)
        and len(set(fields)) == len(fields)
        and {"engine", "date", "reason", "is_traded", "trade_session_date"} <= set(fields),
        "invalid calendar",
    )
    if "off_days.cursor" in page:
        cursor = page["off_days.cursor"]
        (item,) = cursor["data"]
        info = dict(zip(cursor["columns"], item, strict=True))
        require(info["INDEX"] == 0 and info["TOTAL"] == len(rows), "partial calendar")
    records = (dict(zip(fields, row, strict=True)) for row in rows)
    found = [row for row in records if row["engine"] == "futures" and row["date"] == str(day)]
    require(len(found) <= 1, "ambiguous futures date")
    if not found:
        return None
    row = found[0]
    flag = row["is_traded"]
    require(type(flag) is int and flag in (0, 1), "invalid traded flag")
    return row


def exceptions(rules, day):
    return [
        x
        for x in rules["calendar_exceptions"]
        if x["applies_to"] == MARKET and str(day) in x["dates"]
    ]


def check_target(rules, target):
    # A holiday Monday can itself belong to Tuesday. Never relabel that window.
    require(
        target.weekday() == 0
        and date(2026, 7, 14) <= target - timedelta(days=3)
        and target.year == (target - timedelta(days=3)).year
        and not exceptions(rules, target),
        "unsupported Monday session",
    )


def closed_dates(page, rules, friday, as_of):
    require(as_of.utcoffset() is not None, "timezone required")
    local = as_of.astimezone(MSK)
    target = local.date()
    check_target(rules, target)
    require(
        target == friday + timedelta(days=3) and local.time() < RECOVERY_END,
        "expected Monday before recovery cutoff on a closed Friday parent",
    )
    (weekend,) = [r for r in rules["rules"] if r["rule_id"] == "moex-forts-weekend-public-2026"]
    require(
        weekend["effective_from"] <= str(friday)
        and (not weekend["effective_to"] or str(target) <= weekend["effective_to"])
        and weekend["weekdays"] == [6, 7]
        and weekend["applies_to"] == MARKET,
        "expired weekend rule",
    )
    result = []
    for offset in (1, 2):
        day = friday + timedelta(days=offset)
        row = off_day(page, day)
        changes = exceptions(rules, day)
        closed = any(item["action"] == "closed" for item in changes)
        if closed or (row and not row["is_traded"]):
            require(
                not (row and row["is_traded"]) and all(x["action"] == "closed" for x in changes),
                "conflicting closure",
            )
            continue
        require(
            row and row["reason"] == "W" and row["trade_session_date"] == str(target),
            "missing or unconfirmed folded session",
        )
        require(
            str(day) not in weekend["excluded_dates"]
            and all(
                x["action"] == "special_open"
                and x["trading_intervals"] == weekend["trading_intervals"]
                for x in changes
            ),
            "unsupported schedule",
        )
        result.append(day)
    if result:
        require(not off_day(page, target), "exceptional target")
    return result


def contract_term(owner, spec, secid, friday):
    require(re.fullmatch(r"[a-zA-Z0-9]+", secid) and spec["SECID"] == secid, "contract mismatch")
    term = owner.terms(spec)
    require(term and term[0] <= friday <= term[1], "contract outside Friday catalog term")
    if term[1] < friday + timedelta(days=3):
        return None
    return [str(d) for d in term]


def candles(owner, exchange, secid, days, *, replay):
    """Revalidate every page including the terminal empty page, even on replay."""
    groups = owner.candle_pages(exchange)
    bars = []
    for interval in (1, 60):
        (((symbol, _, first, last), pages),) = [
            (key, group) for key, group in groups.items() if key[:2] == (secid, interval)
        ]
        require(
            first <= min(days) <= max(days) <= last and (last - first).days <= 3,
            "wrong candle range",
        )
        batch, _ = owner.complete_pages(pages)
        for raw in batch:
            start = datetime.fromisoformat(raw[-2])
            day = start.date()
            if replay and day not in days:
                continue
            row = owner.checked_bar(symbol, interval, raw)
            end = datetime.fromisoformat(raw[-1])
            _, _, _, _, op, hi, lo, cl, vol = row
            require(
                day in days
                and day == end.date()
                and time(9, 59) <= end.time() <= time(19)
                and start.time() >= (time(9) if interval == 60 else time(9, 59))
                and start.second == start.microsecond == 0
                and start.minute % interval == 0
                and end - start <= timedelta(minutes=interval)
                and end.time() != time(10),
                "out of session candle",
            )
            require(lo <= min(op, cl) <= max(op, cl) <= hi and vol >= 0, "invalid OHLCV")
            bars.append(row)
    require(len({row[:3] for row in bars}) == len(bars), "duplicate candle")
    return bars


def fetch(owner, folder, parent, as_of):
    """Use the authenticated installed transport. No ordinary capture/collect side effects."""
    from urllib.request import Request

    import live_packet

    from trading_advisor_3000.product_plane.data_plane.moex.iss_client import MoexISSClient

    pinned(Path(live_packet.__file__), owner.transport_pin)
    pinned(live_packet.HERE / "moex-root.pem", owner.ca_pin)
    exchange = live_packet.IssArchive(folder / "packet", retry_seconds=180)
    url = CALENDAR + str(parent.friday.year)
    with exchange.open(Request(url), timeout=12) as result:
        days = closed_dates(json.load(result), owner.schedule, parent.friday, as_of)
    if days:
        client = MoexISSClient(open_response=exchange.open, max_retries=0)
        for interval in (1, 60):
            for _ in client.iter_candles(
                **MARKET,
                board="RFUD",
                secid=parent.secid,
                interval=interval,
                date_from=min(days),
                date_till=max(days),
            ):
                pass
    return exchange
