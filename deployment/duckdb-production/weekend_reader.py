"""Native Calculator/Review read and explicit, read-only reconciliation after close."""

import argparse
import json
import sys
from contextlib import redirect_stdout
from dataclasses import asdict, replace
from datetime import UTC, date, datetime, timedelta
from math import isclose

import weekend_preparation as api
from weekend_context import SeriesRef, WeekendContext
from weekend_inputs import owners, require
from weekend_night import BASE, MARKET, OUTPUT, RELEASE


def snapshot(instrument, contract, monday):
    return api.read_preparation(RELEASE, BASE, MARKET, OUTPUT, instrument, contract, monday)


def view(prepared):
    """Emit the observed context, including gaps, from a single pinned publication."""
    context = WeekendContext(prepared) if prepared.analysis else None
    now = datetime.now(UTC)
    fields = tuple(
        f"L{i}.{key}" for i, layer in enumerate(api.analytics.inventory(), 1) for key in layer
    )
    rows = []
    for bar in prepared.bars.to_pylist():
        if bar["session_date"] >= prepared.trade_session_date:
            continue
        key = SeriesRef(*(bar[name] for name in api.factors.KEY))
        item = {"bar": bar, "factors": None}
        if context:
            result = context.get_analysis_context(key, fields, now, context.snapshot)
            item.update(
                availability=result.availability,
                factors={name: asdict(value) for name, value in result.factors.items()},
            )
        rows.append(item)
    return dict(
        publication=prepared.version,
        session=prepared.trade_session_date,
        snapshot=asdict(context.snapshot) if context else None,
        day_final=prepared.day_final,
        acquired_at=prepared.acquired_at,
        observed_at=now,
        economics=prepared.economics,
        signal_allowed=False,
        sizing_allowed=False,
        rows=rows,
    )


def compare(early, final):
    require(
        not early.day_final
        and not early.replay
        and final.day_final
        and not final.replay
        and early.trade_session_date == final.trade_session_date,
        "incompatible comparison",
    )

    def index(prepared):
        rows = {}
        for row in view(prepared)["rows"]:
            key = tuple(row["bar"][k] for k in api.factors.KEY)
            require(key not in rows, "duplicate comparison key")
            rows[key] = row
        return rows

    before, after = index(early), index(final)
    lost, revised, added = [], [], []
    for key in sorted(before.keys() & after.keys()):
        old, new = before[key], after[key]
        for col in ("open", "high", "low", "close", "volume"):
            if old["bar"][col] != new["bar"][col]:
                revised.append((*key, col))
        a, b = old["factors"] or {}, new["factors"] or {}
        for name in sorted(a.keys() | b.keys()):
            left, right = a.get(name, {}).get("value"), b.get(name, {}).get("value")
            if left is None and right is not None:
                added.append((*key, name))
            elif left is not None and right is None:
                lost.append((*key, name))
            elif left is not None and not isclose(left, right, rel_tol=1e-10, abs_tol=1e-8):
                revised.append((*key, name))
    return dict(
        early=early.version,
        final=final.version,
        matched=len(before.keys() & after.keys()),
        removed_bars=sorted(before.keys() - after.keys()),
        new_bars=sorted(after.keys() - before.keys()),
        lost=lost,
        added=added,
        revised=revised,
    )


def reconcile(final, instrument, contract, monday, early_version):
    """Recover the accepted Friday identity from its own receipt, never from a caller path."""
    from trading_advisor_3000.product_plane.common.storage_selection import StorageSelection

    require(final.day_final, "official close missing")
    with api._selected(MARKET) as (reader, head, _, _):
        require(head == final.version, "selection moved")
        previous, state = api.accepted_session(MARKET, head, monday - timedelta(days=3))
        path = MARKET / "accepted" / previous / "selected.json"
        selection = StorageSelection(**json.loads(path.read_bytes()))
        require(api._identity(MARKET, selection)[0] == previous, "Friday binding changed")
        parent = api._friday(owners(RELEASE, BASE), reader, previous, state, instrument)
        require(parent and parent.secid + "@MOEX" == contract, "different Friday contract")
        original = replace(parent, revision=selection.revision, binding=selection.binding_sha256)
        early = api._read(original, OUTPUT, replay=False)
        require(early and early.version == early_version, "missing or different early version")
        return compare(early, final)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("instrument")
    parser.add_argument("contract")
    parser.add_argument("monday", type=date.fromisoformat)
    parser.add_argument("--compare-to")
    args = parser.parse_args()
    key = args.instrument, args.contract, args.monday
    with redirect_stdout(sys.stderr):
        data = snapshot(*key)
        require(data, "no verified weekend publication")
        result = reconcile(data, *key, args.compare_to) if args.compare_to else view(data)
    print(json.dumps(result, default=str, allow_nan=False, sort_keys=True))
