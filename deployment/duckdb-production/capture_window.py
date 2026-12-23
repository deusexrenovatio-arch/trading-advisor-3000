"""Preserve an expiring ISS close independently of calendar availability, under .night.lock."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from uuid import UUID, uuid4, uuid5

import live_packet as owner
from acquisition import ROOT, read, require, save, sha
from publication import binding
from trading_advisor_3000.product_plane.data_plane.market_reads import _stamp

from trading_advisor_3000.product_plane.data_plane.moex.iss_client import MoexISSClient

APP = Path("/money-app")
STORE = Path("/money-store")
APP_PIN = "406dea1a1ca4e738150963b4501eb5e1cb168e4408d0220aa76657ffc5f68524"
CALENDAR_SECONDS = 900


def event(day, phase, **fields):
    now = time.time_ns()
    remaining = max(0, int(owner.fixing_window(day)[1] - now / 1e9))
    row = dict(day=str(day), phase=phase, at_ns=now, seconds_to_0645_msk=remaining, **fields)
    line = json.dumps(row, sort_keys=True)
    print("night.capture", line, file=sys.stderr, flush=True)
    with (ROOT / "acquisitions" / str(day) / "capture-events.jsonl").open(
        "a", encoding="utf8"
    ) as f:
        f.write(line + "\n")


def archive(day, kind, budget, *, calendar=None):
    folder = ROOT / "acquisitions" / str(day) / uuid4().hex
    folder.mkdir(parents=True)
    exchange = owner.IssArchive(folder / "packet", retry_seconds=budget)
    warned = set()

    def warn(exc, exhausted):
        if calendar and calendar.done() and not calendar.exception() and calendar.result() != day:
            event(day, "probe-stopped", attempt=folder.name)
            raise DifferentSession("calendar closed during optional probe") from exc
        seconds = owner.fixing_window(day)[1] - time.time()
        stage = "exhausted" if exhausted else "urgent" if seconds <= 1800 else "retry"
        if stage not in warned:
            warned.add(stage)
            event(day, stage, source=kind, error=str(exc)[:240], attempt=folder.name)

    exchange.capture_warning = warn
    client = MoexISSClient(open_response=exchange.open, max_retries=0, history_board_max_retries=0)
    return folder, exchange, client


def session(client, day, folder=None):
    """Return None for a closure, the owning session for a fold, or the exact date."""
    row = owner.futures_off_day(client, day)
    notice = owner.announced_closure(day)
    if owner.confirmed_closed(row, notice):
        result = None
    elif row is None:
        result = day
    else:
        require(
            not notice and type(row["is_traded"]) is int and row["is_traded"] == 1,
            f"conflicting futures calendar for {day}",
        )
        value = row.get("trade_session_date")
        result = date.fromisoformat(value) if value else day
        require(
            (value is None or value == result.isoformat())
            and (
                (row.get("reason") == "W" and result > day)
                or (row.get("reason") != "W" and result == day)
            ),
            f"ambiguous trading session for {day}",
        )
    if folder:
        save(folder / "calendar.json", dict(day=str(day), row=row, notice=notice))
    return result


def records(day):
    return sorted((ROOT / "acquisitions" / str(day)).glob("*/dated-snapshot.json"))


def verify_retained(day, receipts):
    """Prove every candidate with the native replay, including copies from earlier attempts."""
    require(receipts, f"dated session {day} must be recovered before advancing")
    original = None
    for path in receipts:
        with TemporaryDirectory() as work:
            folder = Path(work)
            exchange = owner.IssArchive(folder / "packet")
            owner.replay_dated_snapshot(
                path, exchange, folder, day, cutoff=owner.fixing_window(day)[1], exact_session=True
            )
            identity = {
                url: (p["sha256"], p["start_ns"], p["end_ns"]) for url, p in exchange.pages.items()
            }
            require(original is None or original == identity, f"conflicting fixings for {day}")
            original = identity


class DifferentSession(RuntimeError):
    """Keep cancelled probes distinct from ValueError, which the ISS client wraps."""


def fix(day, cutoff, calendar):
    folder, exchange, client = archive(day, "fixing", cutoff - time.time(), calendar=calendar)
    fetch = client.fetch_futures_contract_snapshot

    def exact():
        snapshot = fetch()
        try:
            owner.require_trade_day(snapshot, day)
        except ValueError as exc:
            raise DifferentSession(str(exc)) from exc
        return snapshot

    client.fetch_futures_contract_snapshot = exact
    owner.closed_snapshot(client, exchange, folder, day, cutoff=cutoff, exact_session=True)
    event(day, "retained", attempt=folder.name)


def capture(day):
    opening, cutoff = owner.fixing_window(day)
    base = ROOT / "acquisitions" / str(day)
    base.mkdir(parents=True, exist_ok=True)
    prior = records(day)
    event(day, "start", existing=len(prior))
    try:
        now = time.time()
        live = not prior and opening <= now < cutoff
        budget = min(CALENDAR_SECONDS, cutoff - now) if live else CALENDAR_SECONDS
        folder, _, client = archive(day, "calendar", budget)
        with ThreadPoolExecutor(max_workers=1) as pool:
            lookup = pool.submit(session, client, day, folder)
            mismatch = None
            if live:
                # A timely closure avoids an unnecessary probe. Never wait out a calendar retry.
                done, _ = wait([lookup], timeout=1 if cutoff - now > 60 else 0)
                if not done or lookup.exception() or lookup.result() == day:
                    try:
                        fix(day, cutoff, lookup)
                    except DifferentSession as exc:
                        mismatch = exc
            try:
                actual = lookup.result()
            except owner.SourceTransportError as exc:
                # Both endpoints may have been down. A later successful close proves that
                # connectivity returned after the calendar budget. Never reset Retry-After.
                cause = exc.__cause__
                remaining = cutoff - time.time()
                if (
                    not live
                    or not records(day)
                    or remaining <= 0
                    or time.time() - now < CALENDAR_SECONDS
                    or isinstance(cause, HTTPError)
                    or not owner.transient_transport(cause)
                ):
                    raise
                event(day, "calendar-recheck")
                folder, _, client = archive(day, "calendar", min(CALENDAR_SECONDS, remaining))
                actual = session(client, day, folder)
        if actual == day:
            if mismatch:
                raise mismatch
            require(prior or live, f"fixing window closed without dated snapshot for {day}")
            if prior:
                verify_retained(day, prior)
        else:
            require(not records(day), f"calendar conflicts with exact fixing for {day}")
        event(day, "classified", session=actual.isoformat() if actual else None)
        return client
    except Exception as exc:
        event(day, "blocked", error=str(exc)[:320], retained=bool(records(day)))
        raise


def money_ready(selection, head):
    """Use the mounted r14 pricing verifier, without changing the native worker environment."""
    manifest = APP / "manifest.json"
    require(sha(manifest) == APP_PIN, "money app pin changed")
    files = read(manifest)["files"]
    commands = APP / "commands"
    for name in ("pricing.py", "finance_build.py", "historical_margin.py"):
        require(sha(commands / name) == files["commands/" + name], "money verifier changed")
    sys.path.insert(0, str(commands))
    try:
        import pricing
    finally:
        sys.path.pop(0)
    require(pricing.APP == APP, "unexpected pricing owner")
    # night_money removes its environment before entering the native worker.
    key = "TA3000_MONEY_APP_SHA256"
    require(key not in os.environ, "unexpected money environment")
    os.environ[key] = APP_PIN
    try:
        parent = pricing.identity(selection, binding(selection))
    finally:
        del os.environ[key]
    require(parent["research"] == head, "money parent moved")
    folder = STORE / selection.binding_sha256
    if not os.path.lexists(folder):
        return False
    pricing.verify(parent, folder, _stamp)
    return True


def check_calendar(packet, day, weekends):
    """Compare relevant session assignments, not annual calendar bytes across two runs."""
    source = read(packet / "source.json")
    require(source["day"] == day, "wrong packet day")
    rows = [item["row"] for item in source["session_admission"]["folded"]]
    require(
        [r["date"] for r in rows] == weekends
        and all(
            r["engine"] == "futures"
            and r["reason"] == "W"
            and type(r["is_traded"]) is int
            and r["is_traded"] == 1
            and r["trade_session_date"] == day
            for r in rows
        ),
        "packet weekend assignments differ from current calendar",
    )


def dispatch(client, previous, until, selection, head, run_id, run):
    """Choose one session. Only night_money may finish the invocation after native success."""
    day = date.fromisoformat(previous)
    last = date.fromisoformat(until)
    if not money_ready(selection, head):
        event(last, "repair-money-first", head=head)
        return head
    pending = ROOT / "pending.json"
    admitted = None
    if pending.exists():
        doc = read(pending)
        if doc["selection"] == asdict(selection):
            admitted = date.fromisoformat(doc["chain"]["day"])
            require(day < admitted <= last, "invalid pending day")
    folded = None
    weekends = []
    while day < last:
        day += timedelta(days=1)
        actual = session(client, day)
        if actual != day:
            require(not records(day) and day != admitted, f"conflicting retained session {day}")
            if actual:
                require(folded in (None, actual), "conflicting weekend sessions")
                folded = actual
                weekends.append(str(day))
            continue
        require(folded in (None, day), "wrong weekend target")
        require(admitted in (None, day), "pending out of order")
        receipts = records(day)
        if not receipts:
            event(last, "gap", missing=str(day), parent=previous)
            raise ValueError(f"dated session {day} must be recovered before advancing")
        if day != last:
            verify_retained(day, receipts)
            event(last, "backlog", next_session=str(day), through=until)
        return run(str(day), str(uuid5(UUID(run_id), str(day))), weekends)
    require(folded is None or folded > last, "missing weekend target")
    return head
