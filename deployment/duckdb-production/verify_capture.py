"""Opt-in isolated tests. Read sealed sources only. Never invoke a production writer or network."""

import hashlib
import io
import json
import os
import shutil
import ssl
import subprocess
import sys
import threading
from collections import Counter
from dataclasses import asdict
from datetime import date, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from urllib import error, request
from uuid import uuid4

import pytest

HERE = Path(__file__).resolve().parent
DAY = date(2026, 12, 22)
RUN = "6e49f38c-16ba-48ff-afdd-65a1cb5c758d"
HEAD = "9237a9011832dc9b4c0494992d56da8de15748777f3bed37a8a92aaf424b9ff2"
PARENT = "1248ff2ecd20ba3803f7c053b1b6b7c728a07b56b25e80b67f875564b5603ea3"
PIN = "fbc1072e4a35bfbc444da61cb70ef58bcc9ab4daa9332b9da020ed62330f8376"
FIXING = "/iss/engines/futures/markets/forts/securities.json"
CALENDAR = "/iss/apps/calendar/events.json"


def data(path):
    return json.loads(path.read_bytes())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def response(raw):
    stream = io.BytesIO(raw)
    stream.headers = {"Content-Type": "application/json"}
    stream.status = 200
    return stream


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    base = os.environ.get("TA3000_CAPTURE_SOURCE")
    if not base:
        pytest.skip("set TA3000_CAPTURE_SOURCE to the sealed source root")
    source = Path(base).resolve(strict=True)
    scratch = tmp_path_factory.mktemp("isolated").resolve()
    assert not scratch.is_relative_to(source)
    target = scratch / "build"
    out = subprocess.check_output(
        [sys.executable, "-B", str(HERE / "prepare_capture.py"), str(source), str(target)],
        text=True,
    ).strip()
    guard = data(target / "night-guard-20261219/deployment.json")
    assert out == guard["release"] == digest(target / "release-manifest.json")
    release = target / "release"
    original = data(source / "release-manifest.json")["files"]
    files = data(target / "release-manifest.json")["files"]
    assert {k for k in files if original.get(k) != files[k]} == {
        "commands/night.py",
        "commands/acquisition.py",
        "provider/live_packet.py",
        "commands/capture_window.py",
    }
    assert files == {
        f.relative_to(release).as_posix(): digest(f) for f in release.rglob("*") if f.is_file()
    }
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sys, "dont_write_bytecode", True)
        for directory in ("provider", "bench", "app/src", "commands"):
            patch.syspath_prepend(str(release / directory))
        patch.setenv("TA3000_MARKET_STORAGE_ROOT", str(scratch))
        patch.setenv("TA3000_MOEX_HISTORICAL_DATA_ROOT", str(scratch / "logical"))
        patch.delenv("TA3000_MONEY_APP_SHA256", raising=False)
        if os.name == "nt":
            fcntl = ModuleType("fcntl")
            fcntl.flock = lambda *args: None
            fcntl.LOCK_EX, fcntl.LOCK_NB = 2, 4
            patch.setitem(sys.modules, "fcntl", fcntl)
        import acquisition
        import capture_window as w
        import live_packet as owner
        import night
        import publication

        assert Path(w.__file__).resolve() == release / "commands/capture_window.py"
        assert Path(sys.modules[w.MoexISSClient.__module__].__file__).is_relative_to(release)
        owner.HERE = release / "provider"
        owner.SUPPORT = release / "app"
        w.APP = scratch / "money-app"
        shutil.copytree(source / ("money-app-r14-" + w.APP_PIN[:16]), w.APP)
        w.STORE = source / "money-store"
        yield SimpleNamespace(
            source=source,
            w=w,
            owner=owner,
            night=night,
            publication=publication,
            acquisition=acquisition,
            release=release,
        )


class Clock:
    def __init__(self, value):
        self.now = value

    def time(self):
        return self.now

    monotonic = time

    def time_ns(self):
        return int(self.now * 1e9)

    def sleep(self, seconds):
        self.now += seconds


def calendar(rows):
    return dict(
        off_days=dict(
            columns=["date", "engine", "is_traded", "trade_session_date", "reason"],
            data=rows,
        )
    )


def snapshot(day):
    return dict(
        securities=dict(columns=["SECID"], data=[["BRF7"]]),
        dataversion=dict(
            columns=["trade_date", "trade_session_date", "data_version", "seqnum"],
            data=[[str(day), str(day), 12, 100]],
        ),
    )


@pytest.fixture
def case(bundle, tmp_path, monkeypatch):
    x = SimpleNamespace(**vars(bundle), root=tmp_path, day=DAY, seen=Counter())
    for module, name in [
        (x.w, "ROOT"),
        (x.acquisition, "ROOT"),
        (x.owner, "ROOT"),
        (x.night, "root"),
        (x.publication, "root"),
    ]:
        monkeypatch.setattr(module, name, tmp_path)
    for module in (x.night, x.publication, x.acquisition):
        monkeypatch.setattr(module, "gens", tmp_path / "generations")
    monkeypatch.setattr(x.night, "work", tmp_path / "work")
    x.opening, x.cutoff = x.owner.fixing_window(DAY)
    x.clock = Clock(x.opening + 7200)
    monkeypatch.setattr(x.owner, "time", x.clock)
    monkeypatch.setattr(x.w, "time", x.clock)
    x.rows = []
    x.fixing = snapshot(DAY)
    x.reply = lambda path: calendar(x.rows) if path == CALENDAR else x.fixing

    def serve(_opener, req, timeout):
        path = req.full_url.split("?")[0].removeprefix("https://iss.moex.com")
        assert path in (CALENDAR, FIXING) and 0 < timeout <= 20
        x.seen[path] += 1
        return response(json.dumps(x.reply(path)).encode())

    monkeypatch.setattr(request.OpenerDirector, "open", serve)
    x.capture = x.acquisition.capture
    x.prior = lambda: x.w.records(x.day)
    x.events = lambda: [
        json.loads(line)
        for line in (tmp_path / "acquisitions" / str(x.day) / "capture-events.jsonl")
        .read_text()
        .splitlines()
    ]
    yield x


def select(x, revision):
    market = x.source / "market"
    head = HEAD if revision == 14 else PARENT
    selection = data(market / "accepted" / head / "selected.json")
    assert selection["revision"] == revision
    pin = selection["binding_sha256"]
    for name in (
        f"bindings/{pin}.json",
        f"generations/{head}.json",
        "storage-selection-initialized.json",
    ):
        dest = x.root / name
        dest.parent.mkdir(exist_ok=True)
        shutil.copyfile(market / name, dest)
    x.w.save(
        x.root / "storage-selection.json", dict(selection, schema="market_storage_selection.v1")
    )
    x.w.save(x.root / "generations/published_current.json", dict(id=head))
    return x.night.current_storage_selection(x.root)


def set_day(x, day, monkeypatch):
    x.day = day
    x.fixing = snapshot(day)
    x.opening, x.cutoff = x.owner.fixing_window(day)
    x.clock.now = x.opening + 7200
    monkeypatch.setattr(
        x.night,
        "datetime",
        SimpleNamespace(now=lambda zone: datetime.fromtimestamp(x.clock.now, zone)),
    )


def test_calendar_outage_preserves_fixing_then_late_resume(case, monkeypatch, capsys):
    x = case
    set_day(x, DAY, monkeypatch)
    select(x, 14)
    calls = []
    monkeypatch.setattr(x.night, "run", lambda *args: calls.append(args))
    good = x.reply

    def outage(path):
        if path == CALENDAR:
            raise error.URLError(ssl.SSLEOFError("TLS EOF"))
        return good(path)

    x.reply = outage
    with pytest.raises(x.owner.SourceTransportError, match="exhausted"):
        x.night.nightly(RUN)
    assert 5 < x.seen[CALENDAR] <= 20 and x.seen[FIXING] == 1
    assert x.clock.now <= x.opening + 7200 + 900
    assert not calls and len(x.prior()) == 1
    assert any(e["phase"] == "retry" and e["seconds_to_0645_msk"] > 0 for e in x.events())
    assert x.events()[-1]["phase"] == "blocked" and x.events()[-1]["retained"]
    assert "night.capture" in capsys.readouterr().err
    x.clock.now = x.cutoff + 1
    x.reply = good
    x.night.nightly(RUN)
    assert [a[0] for a in calls] == [str(DAY)]
    assert len(x.prior()) == x.seen[FIXING] == 1


def test_slow_calendar_does_not_hold_fixing(case, monkeypatch):
    x = case
    released = threading.Event()
    real = x.w.fix

    def fix(*args):
        real(*args)
        assert x.prior()
        released.set()

    def slow(path):
        if path == CALENDAR:
            assert released.wait(5), "calendar starved fixing"
            return calendar([])
        return x.fixing

    monkeypatch.setattr(x.w, "fix", fix)
    x.reply = slow
    x.capture(DAY)
    assert len(x.prior()) == 1


@pytest.mark.parametrize("endpoint", [FIXING, CALENDAR])
def test_transport_recovery_after_original_five_errors(case, endpoint):
    x = case
    good = x.reply

    def broken(path):
        if path == endpoint and x.seen[path] <= 5:
            x.clock.sleep(12)
            if x.seen[path] == 5:
                raise error.URLError(TimeoutError("handshake timeout"))
            raise error.URLError(ssl.SSLEOFError("TLS EOF"))
        return good(path)

    x.reply = broken
    x.capture(DAY)
    assert x.seen[endpoint] == 6 and len(x.prior()) == 1
    assert len(data(x.prior()[0])["pages"]) == 1
    assert x.clock.now - x.opening - 7200 > 180
    assert not list(x.root.glob("**/ready.json"))


@pytest.mark.parametrize("result", ["failure", "exact", "other"])
def test_slow_closure_stops_speculative_retry_or_rejects_conflict(case, monkeypatch, result):
    x = case
    ready = threading.Event()
    classified = threading.Event()
    original = x.w.fix

    def observe(day, cutoff, lookup):
        lookup.add_done_callback(lambda future: classified.set())
        ready.set()
        original(day, cutoff, lookup)

    def delayed(path):
        if path == CALENDAR:
            assert ready.wait(5)
            return calendar([[str(DAY), "futures", 0, None, "H"]])
        assert classified.wait(5)
        if result == "failure":
            raise ConnectionResetError("optional probe")
        return x.fixing if result == "exact" else snapshot(DAY - timedelta(days=1))

    monkeypatch.setattr(x.w, "fix", observe)
    x.reply = delayed
    if result == "exact":
        with pytest.raises(ValueError, match="calendar conflicts"):
            x.capture(DAY)
        assert len(x.prior()) == 1
    else:
        x.capture(DAY)
        assert not x.prior()
    assert x.seen[FIXING] == 1 and x.clock.now == x.opening + 7200


def test_exhausted_fixing_warns_and_refuses(case):
    x = case
    x.clock.now = x.cutoff - 1810

    def outage(path):
        if path == FIXING:
            raise ConnectionResetError("lost connection")
        return calendar([])

    x.reply = outage
    with pytest.raises(x.owner.SourceTransportError):
        x.capture(DAY)
    assert not x.prior() and 1 < x.seen[FIXING] < 40 and x.clock.now < x.cutoff
    assert any(e["phase"] == "urgent" and e["seconds_to_0645_msk"] > 0 for e in x.events())


@pytest.mark.parametrize("reason", ["outage", "rate_limit", "certificate"])
def test_long_common_outage_rechecks_calendar_only_on_transport_recovery(case, reason):
    x = case
    recovered = False

    def network(path):
        nonlocal recovered
        if path == FIXING:
            x.clock.sleep(300)
            if x.clock.now - x.opening - 7200 < 1200:
                raise TimeoutError("handshake")
            recovered = True
            return x.fixing
        if recovered:
            return calendar([])
        if reason == "rate_limit":
            raise error.HTTPError(path, 429, "busy", {"Retry-After": "1800"}, None)
        if reason == "certificate":
            raise error.URLError(ssl.SSLCertVerificationError("untrusted"))
        raise error.URLError(ssl.SSLEOFError("TLS EOF"))

    x.reply = network
    if reason == "outage":
        x.capture(DAY)
        assert sum(e["phase"] == "calendar-recheck" for e in x.events()) == 1
    else:
        with pytest.raises(x.owner.SourceTransportError):
            x.capture(DAY)
        assert x.seen[CALENDAR] == 1
    assert len(x.prior()) == 1


@pytest.mark.parametrize("moment", ["early", "late", "boundary"])
def test_window_exclusive(case, moment):
    x = case
    x.clock.now = {"early": x.opening - 1, "late": x.cutoff, "boundary": x.cutoff - 2}[moment]

    def finish_late(path):
        if path == FIXING:
            x.clock.now = x.cutoff
            return x.fixing
        return calendar([])

    x.reply = finish_late
    with pytest.raises((ValueError, x.owner.SourceTransportError)):
        x.capture(DAY)
    assert not x.prior() and x.seen[FIXING] == int(moment == "boundary")


@pytest.mark.parametrize(
    "bad", ["certificate", "redirect", "invalid", "wrong_day", "session", "partial"]
)
def test_no_fallback_on_bad_source(case, bad):
    x = case

    def reject(path):
        if path == CALENDAR:
            return calendar([])
        if bad == "certificate":
            raise error.URLError(ssl.SSLCertVerificationError("untrusted"))
        if bad == "redirect":
            raise x.owner.IssRedirect("unsafe")
        if bad == "invalid":
            return []
        if bad == "partial":
            if x.seen[path] == 1:
                return dict(x.fixing, **{"securities.cursor": {}})
            raise error.URLError(ssl.SSLCertVerificationError("untrusted"))
        if bad == "session":
            x.fixing["dataversion"]["data"][0][1] = None
            return x.fixing
        return snapshot(DAY - timedelta(days=1))

    x.reply = reject
    with pytest.raises((ValueError, RuntimeError)):
        x.capture(DAY)
    assert not x.prior() and x.seen[FIXING] == 1 + int(bad == "partial")


@pytest.mark.parametrize("mode", ["holiday", "fold", "invalid", "conflict", "duplicate"])
def test_calendar_classification(case, mode):
    x = case
    row = [str(DAY), "futures", 1, "2026-12-28", "W"]
    if mode == "holiday":
        row[2:] = [0, None, "H"]
    elif mode == "invalid":
        row[2] = True
    elif mode == "conflict":
        x.capture(DAY)
    x.rows = [row] * (2 if mode == "duplicate" else 1)
    if mode in ("invalid", "conflict", "duplicate"):
        with pytest.raises(ValueError):
            x.capture(DAY)
    else:
        x.capture(DAY)
        assert not x.seen[FIXING] and not x.prior()


@pytest.mark.parametrize("bad", ["content", "late", "conflict", "day"])
def test_retention_revalidated_before_dispatch(case, bad):
    x = case
    x.capture(DAY)
    (record,) = x.prior()
    doc = data(record)
    if bad == "content":
        (record.parent / "packet" / doc["pages"][0]["path"]).write_bytes(b"{}")
    else:
        if bad == "conflict":
            second = record.parent.parent / "second"
            shutil.copytree(record.parent, second)
            record = second / record.name
            doc["pages"][0]["start_ns"] -= 1
        elif bad == "late":
            doc["pages"][0]["end_ns"] = int(x.cutoff * 1e9)
        else:
            doc["day"] = "2026-12-21"
        record.write_text(json.dumps(doc))
    with pytest.raises(
        (ValueError, RuntimeError), match="changed|unproven|different date|conflicting"
    ):
        x.capture(DAY)
    assert x.seen[FIXING] == 1


def test_gap_retains_next_then_one_revision_per_call(case, monkeypatch):
    x = case
    select(x, 14)
    calls = []

    def writer(day, attempt, weekends):
        assert not weekends
        calls.append((day, attempt))
        return "new"

    monkeypatch.setattr(x.night, "run", writer)
    tomorrow = DAY + timedelta(days=1)
    set_day(x, tomorrow, monkeypatch)
    with pytest.raises(ValueError, match="2026-12-22"):
        x.night.nightly(RUN)
    assert len(x.prior()) == 1 and not calls and not (x.root / "pending.json").exists()
    assert x.events()[-1]["phase"] == "gap"
    assert x.night.current_storage_selection(x.root).binding_sha256 == PIN
    # In the isolated simulation only, capture the preceding day on its own clock.
    set_day(x, DAY, monkeypatch)
    x.capture(DAY)
    set_day(x, tomorrow, monkeypatch)
    assert x.night.nightly(RUN) == "new"
    assert [day for day, _ in calls] == [str(DAY)]
    assert x.events()[-1]["phase"] == "backlog"
    # Advance only the simulated selection after acknowledging the first child.
    monkeypatch.setattr(x.night, "generation", lambda _: dict(session=str(DAY)))
    assert x.night.nightly(RUN) == "new"
    assert [day for day, _ in calls] == [str(DAY), str(tomorrow)]
    assert x.seen[FIXING] == 2
    monkeypatch.setattr(x.night, "generation", lambda _: dict(session=str(tomorrow)))
    assert x.night.nightly(RUN) == HEAD and len(calls) == 2


def test_pending_cannot_bypass_calendar_or_earlier_date(case, monkeypatch):
    x = case
    selection = select(x, 14)
    tomorrow = DAY + timedelta(days=1)
    x.capture(DAY)
    set_day(x, tomorrow, monkeypatch)
    x.w.save(
        x.root / "pending.json", dict(selection=asdict(selection), chain={"day": str(tomorrow)})
    )
    monkeypatch.setattr(x.night, "run", lambda *_: pytest.fail("unexpected writer"))
    with pytest.raises(ValueError, match="pending out of order"):
        x.night.nightly(RUN)
    x.rows = [[str(tomorrow), "futures", 0, None, "H"]]
    with pytest.raises(ValueError, match="calendar conflicts"):
        x.night.nightly(RUN)


def test_no_gap_hidden_by_weekend(case, monkeypatch):
    x = case
    select(x, 14)
    sat = date(2026, 12, 26)
    set_day(x, sat, monkeypatch)
    x.rows = [[str(sat), "futures", 1, "2026-12-28", "W"]]
    with pytest.raises(ValueError, match="2026-12-22"):
        x.night.nightly(RUN)
    monkeypatch.setattr(x.night, "generation", lambda _: dict(session="2026-12-25"))
    assert x.night.nightly(RUN) == HEAD and x.seen[FIXING] == 0


def test_money_verification_before_next_native_head(case, monkeypatch):
    x = case
    select(x, 14)
    set_day(x, DAY, monkeypatch)
    monkeypatch.setattr(x.night, "run", lambda *_: pytest.fail("unexpected writer"))
    monkeypatch.setattr(x.w, "STORE", x.root / "empty")
    assert x.night.nightly(RUN) == HEAD
    assert x.events()[-1]["phase"] == "repair-money-first" and len(x.prior()) == 1
    (x.w.STORE / PIN).mkdir(parents=True)
    with pytest.raises(ValueError, match="unexpected money files"):
        x.night.nightly(RUN)
    assert x.seen[FIXING] == 1 and "TA3000_MONEY_APP_SHA256" not in os.environ


def test_real_21_december_packet_to_native_admission_and_resume(case, monkeypatch):
    """Stop at the guard boundary. Use the original pages, parent scope and sealed evidence."""
    import guard_link
    from session_admission import check_session_admission

    x = case
    select(x, 13)
    # Native r13 goes through the special boot predecessor policy, not the current app.
    monkeypatch.setattr(x.w, "money_ready", lambda *_: True)
    set_day(x, date(2026, 12, 21), monkeypatch)
    archive = x.source / "market/acquisitions/2026-12-21/28826df83e6c4befb44c6c12531e19ed"
    manifest = archive / "packet/manifest.json"
    assert digest(manifest) == "aa4df25ca58f1a574092929b7285b843c6f93802cb88c6a6fb0151c0c49bbdd8"
    scope = archive / "selection-scope.json"
    assert digest(scope) == "67267120989f86add3c563d5bf4fcbceb99bfc66413e681dd44f24f34901ba33"
    source = archive / "source.json"
    assert digest(source) == "b8533bf1f010ed2a9dc700586b0903fdca702e783d3d9e8f38e9c6dbd8976a2a"
    pages = {p["url"]: p for p in data(manifest)["pages"]}
    assert len(pages) == 299
    calls = Counter()

    def read_page(_opener, req, timeout):
        entry = pages[req.full_url]
        path = archive / "packet" / entry["path"]
        assert path.name == hashlib.sha256(req.full_url.encode()).hexdigest() + ".json"
        raw = path.read_bytes()
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]
        calls[req.full_url] += 1
        return response(raw)

    monkeypatch.setattr(request.OpenerDirector, "open", read_page)

    def prior_scope(head, day, folder):
        assert head == data(scope)["parent"] == PARENT and day == x.day
        x.w.save(folder / "selection-scope.json", data(scope))
        return data(scope)["scope"]

    monkeypatch.setattr(x.owner, "read_scope", prior_scope)

    class StopBeforeWriter(Exception):
        pass

    attempts = []

    def stop(chain, out, selection):
        attempts.append(chain)
        raise StopBeforeWriter

    monkeypatch.setattr(guard_link, "protected", stop)
    with pytest.raises(StopBeforeWriter):
        x.night.nightly(RUN)
    assert set(calls) == set(pages)
    pending = data(x.root / "pending.json")
    folder = x.root / pending["packet"]
    doc = data(folder / "source.json")
    check_session_admission(folder, doc)
    assert doc["session_admission"] == data(source)["session_admission"]
    assert doc["source_pages"] == data(source)["source_pages"]
    assert doc["rows"] == 72 and doc["parent"] == PARENT
    assert len(doc["session_admission"]["folded"]) == 2
    assert doc["ordered_requests"] == data(source)["ordered_requests"]
    assert doc["retained_file_sha256"] == data(source)["retained_file_sha256"]
    x.clock.now = x.cutoff + 3600
    before = calls.copy()
    with pytest.raises(StopBeforeWriter):
        x.night.nightly(str(uuid4()))
    assert attempts == [pending["chain"]] * 2
    assert data(x.root / "pending.json") == pending
    assert len(x.prior()) == 2  # one original and the native collector's authenticated copy
    again = list((calls - before).elements())
    assert len(again) == 1 and CALENDAR in again[0]
    assert x.night.current_storage_selection(x.root).revision == 13

    # A newly confirmed closure cannot be paired with the old folded weekend bars.
    def changed(_opener, req, timeout):
        assert CALENDAR in req.full_url
        closed = [[f"2026-12-{n}", "futures", 0, None, "H"] for n in (19, 20)]
        return response(json.dumps(calendar(closed)).encode())

    monkeypatch.setattr(request.OpenerDirector, "open", changed)
    with pytest.raises(ValueError, match="weekend assignments differ"):
        x.night.nightly(str(uuid4()))
    assert data(x.root / "pending.json") == pending and len(attempts) == 2
    monkeypatch.setattr(request.OpenerDirector, "open", read_page)
    (folder / "session-bars.json").write_bytes(b"[]")
    with pytest.raises(ValueError, match="changed session admission"):
        x.night.nightly(str(uuid4()))
    assert len(attempts) == 2
