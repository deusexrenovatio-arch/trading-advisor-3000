"""Time-bounded MOEX single-contract margin for canonical producers.

No bar scans and no estimation from other contracts' published margins. Source
owners supply *complete* captured risk states, including explicit zero add-ons.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal, DecimalException, localcontext
from pathlib import Path
from typing import Any

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MSK = timezone(timedelta(hours=3))
_SCOPE = ("contract_id", "economics_session_date", "effective_session_date")
_COMMON = {
    *_SCOPE,
    "assetcode",
    "clearing_type",
    "kind",
    "effective_from",
    "effective_to",
    "published_at",
    "observed_at",
    "source_hash",
}
_SCENARIO = {
    "normalized_spot",
    "mr_base",
    "mr_current",
    "center",
    "ir_up",
    "ir_down",
    "addon_up",
    "addon_down",
    "settle",
    "min_step",
    "step_price_rub",
    "radius_pct",
    "maturity_rank",
    "last_trade_date",
}
_FIELDS = {"official": {"imtime", "initial_margin"}, "scenario": _SCENARIO, "withdraw": set()}


def _unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate key in MOEX margin evidence")
    return result


def _date(value) -> date:
    return date.fromisoformat(str(value))


def _us(value) -> int:
    if type(value) is int:
        return value
    stamp = datetime.fromisoformat(str(value))
    if stamp.utcoffset() is None:
        raise ValueError("margin clocks require explicit UTC offset")
    return (stamp - _EPOCH) // timedelta(microseconds=1)


def _number(value, *, zero=False) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ValueError("required margin input missing")
    x = Decimal(str(value))
    if (
        not x.is_finite()
        or not math.isfinite(float(x))
        or x < 0
        or (x > 0 and not float(x))
        or (not zero and x == 0)
    ):
        raise ValueError("invalid margin input")
    return x


def _rank(value) -> int:
    if type(value) is not int or value < 1:
        raise ValueError("margin requires an observed positive maturity rank")
    return value


def scenario_amount(state: Mapping[str, Any]) -> float:
    """Pure directional arithmetic. Admission separately requires source evidence."""
    with localcontext() as ctx:
        ctx.prec = 38
        f = _number(state["settle"])
        n = _number(state["normalized_spot"])
        c = _number(state["center"])
        m = _number(state["mr_current"])
        _number(state["mr_base"])
        _rank(state["maturity_rank"])
        step = _number(state["min_step"])
        if c % step:
            raise ValueError("risk center is off the tick grid")
        span = _date(state["last_trade_date"]) - _date(state["effective_session_date"])
        if span.days < 0 or c <= n * m:
            raise ValueError("outside the positive-bound linear futures model")
        t = Decimal(span.days) / 365
        up = (c + n * m) * (_number(state["ir_up"], zero=True) * t).exp() - f
        down = f - (c - n * m) * (-_number(state["ir_down"], zero=True) * t).exp()
        up += n * _number(state["addon_up"], zero=True)
        down += n * _number(state["addon_down"], zero=True)
        unit = _number(state["step_price_rub"]) / step
        total = max(up, down) * unit * (1 + _number(state["radius_pct"], zero=True) / 100)
        return float(_number(total))


def _scope(record):
    cid = record["contract_id"]
    if not isinstance(cid, str) or not cid.strip() or cid.strip() != cid:
        raise ValueError("invalid margin contract")
    origin = _date(record["economics_session_date"])
    session = _date(record["effective_session_date"])
    if origin > session:
        raise ValueError("future source session")
    return cid, origin.isoformat(), session.isoformat()


def _validate(state, key):
    kind = state["kind"]
    if set(state) != _COMMON | _FIELDS[kind] or _scope(state) != key:
        raise ValueError("margin state schema or session mismatch")
    if (
        not state["assetcode"]
        or state["clearing_type"] != "mc"
        or not re.fullmatch("[0-9a-f]{64}", state["source_hash"])
    ):
        raise ValueError("invalid margin authority")
    start, end, pub, seen = (
        _us(state[k]) for k in ("effective_from", "effective_to", "published_at", "observed_at")
    )
    if pub > seen or end <= max(start, seen):
        raise ValueError("invalid margin evidence clocks")
    if kind == "official":
        im = _us(state["imtime"])
        if im > pub or (_EPOCH + timedelta(microseconds=im)).astimezone(_MSK).date() != _date(
            key[2]
        ):
            raise ValueError("official margin IMTIME outside source scope")
        _number(state["initial_margin"])
    elif kind == "scenario":
        scenario_amount(state)
    return start, end, pub, seen


def load_margin_packets(
    path: str | Path | None, sha256: str | None
) -> dict[tuple[str, str, str], str]:
    """Bind the entire input once. An omitted or empty source supplies no authority."""
    if path is None and sha256 is None:
        return {}
    if not path or not sha256:
        raise ValueError("margin_states_path and margin_states_sha256 must be supplied together")
    data = Path(path).read_bytes()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise ValueError("margin states SHA-256 mismatch")
    result = {}
    try:
        for line in data.decode("utf-8-sig").splitlines():
            record = json.loads(line, object_pairs_hook=_unique)
            key = _scope(record)
            if (
                set(record) != {*_SCOPE, "states"}
                or key in result
                or not isinstance(record["states"], list)
            ):
                raise ValueError("duplicate or invalid margin state packet")
            for s in record["states"]:
                _validate(s, key)
            result[key] = json.dumps(
                record["states"], sort_keys=True, separators=(",", ":"), allow_nan=False
            )
    except (KeyError, TypeError, DecimalException, OverflowError, ValueError) as err:
        raise ValueError(f"invalid margin evidence at record {len(result) + 1}: {err}") from err
    return result


def _scenario_matches(row, s):
    if row.get("risk_known") is not True or _rank(row["maturity_rank"]) != s["maturity_rank"]:
        return False
    if _date(s["last_trade_date"]) != _date(row["expiration_date"]):
        return False
    for field, canonical in (
        ("settle", "last_settle_price"),
        ("min_step", "min_step"),
        ("step_price_rub", "step_price_rub"),
        ("mr_base", "mr1"),
        ("radius_pct", "radius_pct"),
    ):
        x = _number(s[field], zero=True)
        y = _number(row[canonical], zero=True)
        if abs(x - y) > Decimal("1e-12") * max(abs(x), abs(y)):
            return False
    return True


def _timeline(row, states):
    key = _scope(row)
    start, end = _us(row["effective_from_ts"]), _us(row["effective_to_ts"])
    if (
        row.get("spec_known") is not True
        or row["clearing_type"] != "mc"
        or end <= start
        or _date(row["expiration_date"]) < _date(key[2])
    ):
        return []
    revisions = []
    boundaries = {start, end}
    for s in states:
        effective, expires, published, seen = _validate(s, key)
        if s["assetcode"] != row["assetcode"]:
            raise ValueError("margin asset mismatch")
        activation = max(effective, seen, start)
        if activation >= end:
            continue
        revisions.append((activation, (effective, published), expires, s))
        boundaries.update((activation, max(start, min(end, expires))))
    times = sorted(boundaries)
    result = []
    for a, b in zip(times, times[1:]):
        known = [x for x in revisions if x[0] <= a]
        if not known:
            continue
        # A new effective risk regime invalidates even a long-lived older official.
        current = max(x[1][0] for x in known)
        known = [x for x in known if x[1][0] == current]
        stop = max((x[1] for x in known if x[3]["kind"] == "withdraw"), default=None)
        for kind in ("official", "scenario"):
            pool = [x for x in known if x[3]["kind"] == kind]
            if not pool:
                continue
            latest = max(x[1] for x in pool)
            if stop is not None and latest <= stop:
                continue
            top = [x for x in pool if x[1] == latest]
            _, _, expiry, s = top[0]
            if any(x[3] != s for x in top[1:]):
                break
            if expiry <= a:
                continue
            if kind == "official":
                amount = float(_number(s["initial_margin"]))
                quality = "official_initial_margin"
            else:
                if not _scenario_matches(row, s):
                    break
                amount = scenario_amount(s)
                quality = "scenario_no_k"
            item = dict(
                start_us=a, end_us=b, amount=amount, quality=quality, source_hash=s["source_hash"]
            )
            if result and result[-1] == dict(item, start_us=result[-1]["start_us"], end_us=a):
                result[-1]["end_us"] = b
            else:
                result.append(item)
            break
    return result


def evaluate_margin(row: Mapping[str, Any], packet: str | None) -> dict[str, Any]:
    """Canonical daily summary plus exact as-of intervals. Missing evidence is not money."""
    digest = hashlib.sha256(packet.encode()).hexdigest() if packet else None
    timeline = []
    opening = {}
    if packet:
        try:
            states = json.loads(packet, object_pairs_hook=_unique)
            if not isinstance(states, list):
                raise ValueError("expected margin state list")
            start = _us(row["effective_from_ts"])
            timeline = _timeline(row, states)
            if timeline and timeline[0]["start_us"] == start:
                opening = timeline[0]
        except (KeyError, TypeError, ValueError, DecimalException, OverflowError):
            timeline = []
    quality = opening.get("quality", "unavailable")
    amount = opening.get("amount")
    return dict(
        model_quality=quality,
        margin_required_no_buffer=amount,
        margin_required_estimate=amount,
        official_initial_margin=amount if quality == "official_initial_margin" else None,
        margin_timeline=timeline,
        margin_states_hash=digest,
    )
