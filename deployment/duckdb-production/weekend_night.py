"""Optional, serialized continuation of a positively verified calendar NOOP."""

import os
import sys
import traceback
from datetime import date, datetime, time, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import weekend_preparation as api
from weekend_inputs import MSK, RECOVERY_END, digest, encode, owners, require

RELEASE = Path("/release")
MARKET = Path("/market")
OUTPUT = Path("/work/weekend")
BASE = RELEASE / "weekend-base.json"
ROLL = "canonical/moex/baseline-4y-current/canonical_roll_map.delta"


def eligible_days(calendar, friday, session):
    monday = friday + timedelta(days=3)
    result = []
    for offset in (1, 2):
        day = friday + timedelta(days=offset)
        actual = session(calendar, day)
        require(actual in (None, monday), "wrong weekend target")
        if actual:
            result.append(day)
    return result


def instruments(reader, friday):
    rows = reader.read_arrow(
        reader.logical_root / ROLL,
        columns=["instrument_id", "active_contract_id"],
        filters=[("session_date", "=", friday)],
    )
    keys = rows["instrument_id"].to_pylist()
    require(keys and len(keys) == len(set(keys)), "invalid Friday roll scope")
    return sorted(keys)


def publish_all(owner, reader, head, doc, check, days, output):
    results = {}
    for symbol in instruments(reader, date.fromisoformat(doc["session"])):
        check()
        try:
            parent = api._friday(owner, reader, head, doc, symbol)
            if parent is None:
                results[symbol] = {"status": "ineligible_term"}
                continue
            now = datetime.now(MSK)
            require(
                now.date() == parent.friday + timedelta(days=3) and now.time() < RECOVERY_END,
                "recovery window ended",
            )
            p = api._publish(owner, reader, parent, output, now, check, expected=days)
            results[symbol] = dict(
                status="available",
                contract=parent.secid + "@MOEX",
                version=p.version,
                analysis=p.analysis.version,
                acquired_at=p.acquired_at.isoformat(),
                observed_at=datetime.now(MSK).isoformat(),
                bars=p.bars.num_rows,
                keys=p.analysis.indicators.num_rows,
            )
        except api.factors.FrontMismatch:
            results[symbol] = {"status": "ineligible_front"}
        except Exception as exc:
            traceback.print_exc(file=sys.stderr)
            results[symbol] = {"status": "blocked", "error": type(exc).__name__}
        print("weekend", symbol, results[symbol]["status"], file=sys.stderr, flush=True)
    check()
    return results


def store_record(folder, record, name=None):
    folder.mkdir(parents=True, exist_ok=True)
    data = encode(record)
    temp = folder / (uuid4().hex + ".tmp")
    temp.write_bytes(data)
    temp.replace(folder / (name or digest(data) + ".json"))


def prepare(selection, head, doc, calendar, run_id):
    require(str(UUID(run_id)) == run_id, "invalid Dagster run")
    folder = OUTPUT / "runs" / run_id
    try:
        record = _prepare(selection, head, doc, calendar, run_id)
    except Exception as exc:
        store_record(
            folder,
            dict(
                schema="moex.weekend-night.v1",
                run=run_id,
                head=head,
                binding=selection.binding_sha256,
                revision=selection.revision,
                finished=datetime.now(MSK).isoformat(),
                status="failed",
                error=type(exc).__name__,
            ),
        )
        raise
    store_record(folder, record)
    print("weekend.night", run_id, record["status"], file=sys.stderr, flush=True)
    return record


def _prepare(selection, head, doc, calendar, run_id):
    from capture_window import session

    # night.command_lock keeps the exclusive descriptor open across dispatch.
    fd = int(os.environ["NIGHT_LOCK_FD"])
    require(os.path.samestat(os.fstat(fd), (MARKET / ".night.lock").stat()), "missing night lock")
    started = datetime.now(MSK)
    friday = started.date() - timedelta(days=3)
    require(started.weekday() == 0 and doc["session"] == str(friday), "wrong Friday parent")
    require(len(doc["checks"]) == 8 and set(doc["checks"].values()) == {"pass"}, "Friday QC")
    results = {}
    with api._selected(MARKET) as (reader, current, state, check):
        require((selection, head, doc) == (reader.selection, current, state), "parent moved")
        # A newer closure or conflicting assignment must fence a prior success,
        # even if no contract is published on this attempt.
        fold = OUTPUT / "v3/current" / f"{selection.revision}-{selection.binding_sha256}"
        try:
            days = eligible_days(calendar, friday, session)
        except Exception:
            store_record(fold, dict(head=head, run=run_id, days=[]), "calendar.json")
            raise
        store_record(fold, dict(head=head, run=run_id, days=list(map(str, days))), "calendar.json")
        if days and started.time() < RECOVERY_END:
            owner = owners(RELEASE, BASE)
            results = publish_all(owner, reader, head, doc, check, days, OUTPUT)
    end = datetime.now(MSK)
    status = "closed" if not days else "outside_window"
    if results:
        status = (
            "complete" if all(v["status"] == "available" for v in results.values()) else "partial"
        )
    record = dict(
        schema="moex.weekend-night.v1",
        run=run_id,
        head=head,
        binding=selection.binding_sha256,
        revision=selection.revision,
        started=started.isoformat(),
        finished=end.isoformat(),
        pre_auction=end.date() == started.date() and end.time() < time(6, 50),
        days=list(map(str, days)),
        status=status,
        results=results,
    )
    return record
