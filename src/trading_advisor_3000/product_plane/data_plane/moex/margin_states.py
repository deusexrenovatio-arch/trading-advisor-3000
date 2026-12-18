"""Compile reviewed, pinned MOEX evidence into session-scoped margin timelines.

Input JSONL has one state per line scoped to contract, asset, MC and source
and effective session dates. Each source role carries a UTF-8 JSON
payload string, its SHA-256, a half-open validity window and publication/capture
times. Only ISS IMTIME may use the exchange's naive Moscow timestamp.
Scenario roles are dated facts extracted from reviewed records. In particular
normalized_spot and rank are supplied explicitly. No FX mode is inferred here.
Run this module with INPUT.jsonl SHA256 OUTPUT.jsonl. Keep the pinned input
to resolve source_hash (the digest of each original line without its newline).
The file pin verifies byte integrity. Availability and authenticity of upstream
facts require separate source review.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, DecimalException, localcontext
from pathlib import Path

from trading_advisor_3000.product_plane.common.margin_policy import scenario_amount

_MSK = timezone(timedelta(hours=3))
_KEY = ("contract_id", "economics_session_date", "effective_session_date")
_TIMES = ("effective_from", "effective_to", "published_at", "observed_at")
_ROLES = {
    "official": {"iss"},
    "scenario": {"spec", "risk", "curve", "spot", "addon", "event"},
    "withdraw": {"notice"},
}
_CONTRACT = {"assetcode", "contract_id"}
_FIELDS = {
    "spec": _CONTRACT
    | {"last_trade_date", "maturity_rank", "settle", "min_step", "step_price_rub"},
    "spot": _CONTRACT | {"normalized_spot"},
    "risk": {"assetcode", "mr1", "radius_pct", "futshift"},
    "curve": {"assetcode", "points"},
    "addon": {"assetcode", "maturity_rank", "addon_up", "addon_down"},
    "notice": _CONTRACT,
}


def _unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate source field")
    return data


def _parse(text):
    return json.loads(text, object_pairs_hook=_unique, parse_float=Decimal)


def _instant(value, *, iss=False):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        if not iss or len(value) < 19:
            raise ValueError("missing timezone or IMTIME clock")
        dt = dt.replace(tzinfo=_MSK)
    return dt.astimezone(UTC)


def _number(value, *, zero=False):
    if type(value) not in (int, Decimal):
        raise ValueError("expected a number")
    n = Decimal(value)
    if (
        not n.is_finite()
        or not math.isfinite(float(n))
        or n < 0
        or (not zero and n == 0)
        or (n > 0 and float(n) == 0)
    ):
        raise ValueError("invalid margin input")
    return n


def _inputs(row):
    sources = row.pop("sources")
    if set(sources) != _ROLES[row["kind"]]:
        raise ValueError("wrong margin source roles")
    times = {key: [] for key in _TIMES}
    data = {}
    for role, record in sources.items():
        raw = record["payload"]
        if hashlib.sha256(raw.encode("utf-8")).hexdigest() != record["sha256"]:
            raise ValueError("source hash mismatch")
        if set(record) != {*_TIMES, "sha256", "payload"}:
            raise ValueError("wrong receipt schema")
        for key in times:
            times[key].append(_instant(record[key]))
        if times["published_at"][-1] > times["observed_at"][-1]:
            raise ValueError("observation predates publication")
        data[role] = doc = _parse(raw)
        if role in _FIELDS and set(doc) - _FIELDS[role]:
            raise ValueError(f"unknown {role} parameters")
        if doc["ASSETCODE" if role == "iss" else "assetcode"] != row["assetcode"]:
            raise ValueError("wrong asset")
        if role in {"spec", "spot", "event", "notice", "iss"}:
            if doc["SECID" if role == "iss" else "contract_id"] != row["contract_id"]:
                raise ValueError("wrong contract")
    start = max(times["effective_from"])
    stop = min(times["effective_to"])
    published = max(times["published_at"])
    captured = max(times["observed_at"])
    if max(captured, start) >= stop:
        raise ValueError("no usable interval")
    row.update(
        effective_from=start.isoformat(),
        effective_to=stop.isoformat(),
        published_at=published.isoformat(),
        observed_at=captured.isoformat(),
    )
    return data


def _interpolate(points, days):
    nodes = {}
    for point in points:
        term = point["t"]
        if set(point) != {"t", "ir"} or type(term) is not int or term < 0 or term in nodes:
            raise ValueError("invalid or duplicate key term")
        nodes[term] = _number(point["ir"], zero=True)
    if days in nodes:
        return nodes[days]
    if not nodes or not min(nodes) <= days <= max(nodes):
        raise ValueError("the observed IR curve does not bracket the maturity")
    left = max(t for t in nodes if t < days)
    right = min(t for t in nodes if t > days)
    return nodes[left] + (nodes[right] - nodes[left]) * (days - left) / (right - left)


def _scenario(data, session):
    spec, risk, addon, event = (data[key] for key in ("spec", "risk", "addon", "event"))
    rank = spec["maturity_rank"]
    if (
        type(rank) is not int
        or rank < 1
        or type(addon["maturity_rank"]) is not int
        or rank != addon["maturity_rank"]
    ):
        raise ValueError("unverified maturity rank")
    last = date.fromisoformat(spec["last_trade_date"])
    ir = _interpolate(data["curve"]["points"], (last - session).days)
    n = _number(data["spot"]["normalized_spot"])
    settle = _number(spec["settle"])
    step = _number(spec["min_step"])
    base = _number(risk["mr1"])
    center, rate = settle, base
    mode = event["mode"]
    allowed = _CONTRACT | {"mode", "ir_up", "ir_down"}
    if mode == "current":
        allowed.update({"mr_current", "center"})
        center, rate = _number(event["center"]), _number(event["mr_current"])
    elif mode in ("first_up", "first_down"):
        delta = base * _number(risk["futshift"]) / 2
        rate += delta
        center += delta * n * (1 if mode == "first_up" else -1)
        center = (center / step).to_integral_value(rounding=ROUND_HALF_UP) * step
    elif mode != "base":
        raise ValueError("unsupported event")
    if set(event) - allowed:
        raise ValueError("unknown or conflicting event parameters")
    if center <= 0 or center % step:
        raise ValueError("invalid risk center")
    return dict(
        maturity_rank=rank,
        last_trade_date=last.isoformat(),
        normalized_spot=float(n),
        mr_base=float(base),
        mr_current=float(rate),
        center=float(center),
        ir_up=float(_number(event.get("ir_up", ir), zero=True)),
        ir_down=float(_number(event.get("ir_down", ir), zero=True)),
        addon_up=float(_number(addon["addon_up"], zero=True)),
        addon_down=float(_number(addon["addon_down"], zero=True)),
        settle=float(settle),
        min_step=float(step),
        step_price_rub=float(_number(spec["step_price_rub"])),
        radius_pct=float(_number(risk["radius_pct"], zero=True)),
    )


def _compile(line):
    row = _parse(line.decode("utf-8"))
    if set(row) != {*_KEY, "kind", "assetcode", "clearing_type", "sources"}:
        raise ValueError("invalid state scope")
    session = date.fromisoformat(row["effective_session_date"])
    if row["clearing_type"] != "mc" or date.fromisoformat(row["economics_session_date"]) > session:
        raise ValueError("wrong date or clearing")
    for field in ("assetcode", "contract_id"):
        if (
            not isinstance(row[field], str)
            or not row[field].strip()
            or row[field].strip() != row[field]
        ):
            raise ValueError("missing identity")
    data = _inputs(row)
    if row["kind"] == "official":
        iss = data["iss"]
        if "BOARDID" in iss and iss["BOARDID"] != "RFUD":
            raise ValueError("wrong ISS board")
        if "LASTTRADEDATE" in iss and date.fromisoformat(iss["LASTTRADEDATE"]) < session:
            raise ValueError("expired ISS contract")
        when = _instant(iss["IMTIME"], iss=True)
        if when.astimezone(_MSK).date() != session or when > _instant(row["published_at"]):
            raise ValueError("stale or future IMTIME")
        row.update(
            imtime=when.isoformat(),
            initial_margin=float(_number(iss["INITIALMARGIN"])),
        )
    elif row["kind"] == "scenario":
        row.update(_scenario(data, session))
        scenario_amount(row)
    row["source_hash"] = hashlib.sha256(line).hexdigest()
    return row


def compile_margin_states(path: Path, sha256: str, output: Path) -> str:
    """Check all records before writing a new immutable candidate and returning its pin."""
    payload = path.read_bytes()
    if not payload or hashlib.sha256(payload).hexdigest() != sha256:
        raise ValueError("missing or unpinned source file")
    groups = {}
    with localcontext() as ctx:
        ctx.prec = 48
        for index, line in enumerate(payload.splitlines(), start=1):
            try:
                state = _compile(line)
                key = tuple(state[k] for k in _KEY)
                groups.setdefault(key, []).append(state)
            except (
                KeyError,
                AttributeError,
                ValueError,
                TypeError,
                DecimalException,
                OverflowError,
            ) as exc:
                raise ValueError(f"invalid margin record {index}: {exc}") from exc
    result = "".join(
        json.dumps(
            dict(zip(_KEY, key, strict=True), states=states),
            sort_keys=True,
            allow_nan=False,
            separators=(",", ":"),
        )
        + "\n"
        for key, states in sorted(groups.items())
    ).encode()
    with output.open("xb") as stream:
        stream.write(result)
    return hashlib.sha256(result).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    print(compile_margin_states(args.input, args.sha256, args.output))
