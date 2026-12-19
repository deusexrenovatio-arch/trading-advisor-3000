"""Reconcile reviewed NCC price-band changes without authorizing execution.

An exchange snapshot can corroborate an announced boundary. Neither its IMTIME
nor a publication day can establish when a trader learned about the change.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import re
from collections import Counter
from datetime import date
from decimal import ROUND_HALF_UP, Decimal, localcontext
from pathlib import Path

from ...common.margin_policy import scenario_amount
from .margin_states import _MSK, _instant, _number, _unique

_CLOCKS = ("published_at", "effective_from", "observed_at")
_NOTICE = {"day", "asset", "url", "side", "rate", "bounds", *_CLOCKS}
_FIELDS = {
    "day",
    "asset",
    "contract",
    "exchange_series",
    "source_sha256",
    "observed_at",
    "imtime",
    "lowlimit",
    "highlimit",
    "minstep",
}
_EXTRA = {
    "isin",
    "origin",
    "source_id",
    "stepprice",
    "lastsettleprice",
    "lasttradedate",
    "lotvolume",
}
_URL = r"https://www\.nationalclearingcentre\.(?:ru/catalog/0701|com/catalog/5701)/[1-9][0-9]*"


def _pin(path, expected):
    data = path.read_bytes()
    if not data or hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("unverified intraday evidence")
    return data.decode("utf-8-sig")


def _positive(value):
    # Decimal strings preserve source tick precision. Never go through binary floats.
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,18}(?:\.[0-9]{1,16})?", value):
        raise ValueError("invalid decimal observation")
    return _number(Decimal(value))


def _clock(value, *, iss=False):
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:[0-5]\d)?", value
    ):
        raise ValueError("expected full observation clock")
    return _instant(value, iss=iss)


def _identity(day, asset, series):
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError("invalid source day")
    if not isinstance(asset, str) or not re.fullmatch(r"[A-Za-z0-9_]+", asset):
        raise ValueError("invalid asset")
    if not isinstance(series, str) or not re.fullmatch(asset + r"-(?:[1-9]|1[0-2])\.\d{2}", series):
        raise ValueError("expected the exact outright exchange series")
    return day, asset, series


def _notices(payload, cut):
    seen = set()
    for line in payload.splitlines():
        obj = json.loads(line, object_pairs_hook=_unique)
        if not isinstance(obj, dict) or set(obj) != _NOTICE or obj["side"] not in ("up", "down"):
            raise ValueError("invalid risk notice")
        url = obj["url"]
        if not isinstance(url, str) or not re.fullmatch(_URL, url):
            raise ValueError("expected an NCC notice address")
        times = {k: _clock(obj[k]) for k in _CLOCKS if obj[k] is not None}
        if cut is not None and (len(times) < len(_CLOCKS) or max(times.values()) > cut):
            continue
        if url in seen:
            raise ValueError("duplicate intraday notice")
        seen.add(url)
        if (
            "observed_at" in times
            and "published_at" in times
            and times["observed_at"] < times["published_at"]
        ):
            raise ValueError("notice observed before publication")
        if (
            "effective_from" in times
            and times["effective_from"].astimezone(_MSK).date().isoformat() != obj["day"]
        ):
            raise ValueError("notice outside the referenced Moscow day")
        _positive(obj["rate"])
        bounds = obj.pop("bounds")
        if not isinstance(bounds, dict) or not bounds:
            raise ValueError("missing series bounds")
        for series, bound in bounds.items():
            _positive(bound)
            key = _identity(obj["day"], obj["asset"], series)
            yield (
                key,
                dict(
                    obj,
                    exchange_series=series,
                    bound=bound,
                    notice_sha256=hashlib.sha256(line.encode()).hexdigest(),
                ),
            )


def _bands(payload, cut):
    reader = csv.DictReader(io.StringIO(payload), strict=True)
    names = reader.fieldnames or []
    if not _FIELDS <= set(names) <= _FIELDS | _EXTRA or len(set(names)) != len(names):
        raise ValueError("expected the label-free price band projection")
    snapshots = {}
    ids = set()
    for row in reader:
        if None in row or None in row.values():
            raise ValueError("malformed band projection")
        if cut is not None:
            seen = _clock(row["observed_at"])
            if seen > cut or not row["imtime"]:
                continue
            if _clock(row["imtime"], iss=True) > seen:
                continue
        key = _identity(row["day"], row["asset"], row["exchange_series"])
        secid = row["day"], row["contract"]
        if key in snapshots or secid in ids or not row["contract"].strip():
            raise ValueError("expected one snapshot per exchange series and contract per day")
        if not re.fullmatch("[a-f0-9]{64}", row["source_sha256"]):
            raise ValueError("missing ISS digest")
        _positive(row["minstep"])
        snapshots[key] = row
        ids.add(secid)
    return snapshots


def _status(fact, quote):
    if not quote:
        return "no_snapshot"
    level = quote["highlimit" if fact["side"] == "up" else "lowlimit"]
    fact.update(
        contract=quote["contract"],
        source_sha256=quote["source_sha256"],
        imtime=quote["imtime"],
        iss_observed_at=quote["observed_at"],
        confirmed_bound=level,
        minstep=quote["minstep"],
    )
    if not quote["imtime"]:
        return "invalid_clock"
    when = _clock(quote["imtime"], iss=True)
    if (
        when.astimezone(_MSK).date().isoformat() != fact["day"]
        or when > _clock(quote["observed_at"])
        or (fact["effective_from"] and when < _clock(fact["effective_from"]))
    ):
        return "invalid_clock"
    if not level:
        return "missing_bound"
    step, expected, actual = map(_positive, (quote["minstep"], fact["bound"], level))
    with localcontext() as ctx:
        ctx.prec = 50
        if expected % step or actual % step:
            return "off_grid"
    return "matched" if expected == actual else "different_bound"


def link_notices(
    notices: Path,
    notices_sha256: str,
    bands: Path,
    bands_sha256: str,
    output: Path,
    *,
    as_of: str | None = None,
) -> str:
    """Write a pinned diagnostic. A cutoff requires all three notice clocks."""
    cut = _clock(as_of) if as_of is not None else None
    facts = _notices(_pin(notices, notices_sha256), cut)
    observations = []
    quotes = _bands(_pin(bands, bands_sha256), cut)
    matches: Counter[tuple[str, str, str]] = Counter()
    for key, fact in facts:
        fact["status"] = _status(fact, quotes.get(key))
        if fact["status"] == "matched":
            matches[key] += 1
        observations.append(fact)
    for fact in observations:
        if matches[fact["day"], fact["asset"], fact["exchange_series"]] > 1:
            fact["status"] = "ambiguous"
    report = dict(
        schema="ncc_intraday_diagnostic_v1",
        execution_admissible=False,
        as_of=as_of,
        notices_sha256=notices_sha256,
        bands_sha256=bands_sha256,
        observations=observations,
    )
    data = (
        json.dumps(
            report, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
        ).encode()
        + b"\n"
    )
    with output.open("xb") as stream:
        stream.write(data)
    return hashlib.sha256(data).hexdigest()


def shift_sensitivity(state: dict, observations: list[dict]) -> dict:
    """Stress a complete same-side sequence from the base state at the closing snapshot.

    Supply all observations for one series/day. Rate order is a retrospective
    hypothesis. The result cannot be used to time any intermediate change.
    """
    if not observations:
        raise ValueError("missing announced change")
    rows = sorted(observations, key=lambda r: _positive(r["rate"]))
    end = rows[-1]
    if end["status"] != "matched" or any(r["status"] != "different_bound" for r in rows[:-1]):
        raise ValueError("expected a single terminal band match")
    if (state["assetcode"], state["contract_id"], state["effective_session_date"]) != (
        end["asset"],
        end["contract"],
        end["day"],
    ):
        raise ValueError("scenario scope differs from notice")
    with localcontext() as ctx:
        ctx.prec = 50
        step, spot, base, center, shift = (
            _number(Decimal(str(state[k])))
            for k in ("min_step", "normalized_spot", "mr_base", "settle", "futshift")
        )
        if center % step or step != _positive(end["minstep"]):
            raise ValueError("inconsistent tick grid")
        sign = 1 if end["side"] == "up" else -1
        delta = base * shift / 2
        previous = None
        previous_time = None
        for index, row in enumerate(rows, 1):
            if any(
                row[k] != end[k]
                for k in (
                    "day",
                    "asset",
                    "contract",
                    "exchange_series",
                    "side",
                    "source_sha256",
                    "minstep",
                )
            ):
                raise ValueError("mixed intraday sequences")
            if row["effective_from"] is not None:
                effective = _clock(row["effective_from"])
                if previous_time is not None and effective <= previous_time:
                    raise ValueError("inconsistent expansion chronology")
                previous_time = effective
            bound = _positive(row["bound"])
            if previous is not None and sign * (bound - previous) <= 0:
                raise ValueError("nonexpanding boundary")
            rate = base + delta * index
            if _positive(row["rate"]) != rate:
                raise ValueError("missing step or nonstandard risk increment")
            center = ((center + sign * delta * spot) / step).to_integral_value(
                rounding=ROUND_HALF_UP
            ) * step
            previous = bound
        amount = scenario_amount(dict(state, center=center, mr_current=rate))
        return dict(
            execution_admissible=False,
            assumption="same_side_from_base",
            changes=len(rows),
            rate=float(rate),
            center=float(center),
            scenario_rub=amount,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("notices", "notices_sha256", "bands", "bands_sha256", "output"):
        parser.add_argument(key, type=str if key.endswith("sha256") else Path)
    parser.add_argument("--as-of")
    print(link_notices(**vars(parser.parse_args())))
