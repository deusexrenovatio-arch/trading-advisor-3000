"""Publish and read an optional weekend preparation beside an unchanged closed market."""

import json
import re
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep

import pyarrow as pa
import pyarrow.parquet as pq
import weekend_analysis as analytics
import weekend_factors as factors
from weekend_fixing import accepted_session, fixing
from weekend_inputs import (
    CALENDAR,
    MSK,
    RELEASE_PIN,
    candles,
    check_target,
    closed_dates,
    contract_term,
    digest,
    encode,
    fetch,
    owners,
    pinned,
    require,
)
from weekend_l0 import COLUMNS, FILES, build

SCHEMA = "moex.weekend-preparation.v3"
L0 = "research/gold/current/research_bar_views.delta"


@dataclass(frozen=True)
class Parent:
    revision: int
    binding: str
    research: str
    data: str
    friday: date
    instrument: str
    secid: str
    term: tuple[str, str]

    def identity(self):
        return dict(asdict(self), friday=str(self.friday), term=list(self.term))

    def location(self, output, replay):
        require(
            re.fullmatch(r"FUT_[A-Z0-9]+", self.instrument)
            and re.fullmatch("[a-f0-9]{64}", self.binding),
            "invalid publication key",
        )
        return (
            output
            / "v3"
            / ("replay" if replay else "current")
            / f"{self.revision}-{self.binding}"
            / self.instrument
        )


@dataclass(frozen=True)
class Preparation:
    version: str
    trade_session_date: date
    day_final: bool
    replay: bool
    bars: pa.Table
    economics: dict
    indicators: pa.Table
    derived: pa.Table
    coverage: pa.Table
    provenance: dict
    analysis: analytics.Analysis | None
    acquired_at: datetime | None = None


def _identity(market, selection):
    key = selection.binding_sha256
    require(
        selection.engine == "duckdb" and re.fullmatch("[a-f0-9]{64}", key), "wrong selected engine"
    )
    doc = json.loads(pinned(market / "bindings" / (key + ".json"), key))
    head = doc["research"]["snapshot_id"]
    require(re.fullmatch("[a-f0-9]{64}", head), "bad head")
    state = json.loads((market / "generations" / (head + ".json")).read_bytes())
    require(
        digest(encode(state)) == head
        and doc["data"] == doc["research_data_parent"]
        and doc["data"]["snapshot_id"] == state["data"]
        and doc["catalogs"]
        == {"market_current": {"path": "generations/market.duckdb", "sha256": state["db_sha256"]}}
        and state["db"] == "market.duckdb",
        "incompatible generation",
    )
    return head, state


@contextmanager
def _selected(market):
    from trading_advisor_3000.product_plane.common.storage_selection import (
        current_storage_selection,
    )
    from trading_advisor_3000.product_plane.data_plane.market_reads import MarketPublication

    selection = current_storage_selection(market)
    require(selection, "no selected market")

    def check():
        require(
            not any(
                (market / path).exists()
                for path in (
                    "market-transaction.json",
                    "maintenance.json",
                    "onefile-install.json",
                    "generations/market.duckdb.wal",
                )
            )
            and current_storage_selection(market) == selection,
            "selection moved",
        )

    check()
    head, state = _identity(market, selection)
    reader = MarketPublication(selection, market, market)
    try:
        check()
        yield reader, head, state, check
        check()
    finally:
        reader.close()


def _friday(owner, reader, head, state, instrument):
    day = date.fromisoformat(state["session"])
    roll = reader.read_arrow(
        reader.logical_root / "canonical/moex/baseline-4y-current/canonical_roll_map.delta",
        columns=["active_contract_id"],
        filters=[("session_date", "=", day), ("instrument_id", "=", instrument)],
    )
    (contract,) = roll.column(0).to_pylist()
    require(contract.endswith("@MOEX"), "unknown contract")
    secid = contract.removesuffix("@MOEX")
    specs = reader.read_arrow(
        reader.logical_root / "raw/economics/raw_moex_contract_securities.delta",
        columns=["raw_payload_json"],
        filters=[("trade_date", "=", day), ("moex_secid", "=", secid), ("board", "=", "RFUD")],
    )
    (spec,) = [r for r in map(json.loads, specs.column(0).to_pylist()) if r.get("FRSTTRADE")]
    term = contract_term(owner, spec, secid, day)
    if term is None:
        return None
    return Parent(
        reader.selection.revision,
        reader.selection.binding_sha256,
        head,
        state["data"],
        day,
        instrument,
        secid,
        tuple(term),
    )


def _producer():
    return {
        name: digest(Path(__file__).with_name(name).read_bytes())
        for name in (
            "weekend_inputs.py",
            "weekend_l0.py",
            "weekend_fixing.py",
            "weekend_factors.py",
            "weekend_analysis.py",
            "weekend_preparation.py",
        )
    }


def _publish(owner, reader, parent, output, as_of, check, *, recorded=None, expected=None):
    """Only historical replay accepts supplied pages. Never overlay a previous attempt."""
    replay = recorded is not None
    target = parent.location(output, replay)
    if target.exists():
        result = _read(parent, output, replay=replay)
        if expected is not None:
            require(set(result.bars["session_date"].to_pylist()) == set(expected), "changed fold")
        check()
        return result
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent, prefix=".w-") as work:
        folder = Path(work)
        exchange = recorded if replay else fetch(owner, folder, parent, as_of)
        url = CALENDAR + str(parent.friday.year)
        calendar = exchange.pages[url]
        require(calendar["path"] == digest(url.encode()) + ".json", "calendar path")
        page = json.loads(pinned(exchange.folder / calendar["path"], calendar["sha256"]))
        days = closed_dates(page, owner.schedule, parent.friday, as_of)
        require(expected is None or expected == days, "calendar dispatch mismatch")
        if not days:
            return None
        bars = candles(owner, exchange, parent.secid, days, replay=replay)
        pages = {
            url: {k: r[k] for k in ("sha256", "start_ns", "end_ns")}
            for url, r in exchange.pages.items()
        }
        acquired = max(x["end_ns"] for x in pages.values())
        if not replay:
            require(
                all(
                    as_of.timestamp() <= x["start_ns"] / 1e9 <= x["end_ns"] / 1e9
                    for x in pages.values()
                ),
                "capture before cutoff",
            )
        reference = fixing(
            owner, reader.logical_root, parent.research, parent.friday, parent.secid, as_of
        )
        require(
            (reference["first_trade"], reference["last_trade"]) == parent.term,
            "fixing term mismatch",
        )
        inputs = dict(
            economics=reference,
            runtime=factors.runtime(),
            schema=SCHEMA,
            parent=parent.identity(),
            release=RELEASE_PIN,
            producer=_producer(),
            replay=replay,
            as_of=as_of.isoformat(),
            days=list(map(str, days)),
            pages=pages,
            acquired_at=datetime.fromtimestamp(acquired / 1e9, UTC).isoformat(),
        )
        tables = build(
            owner, reader, parent, days, bars, folder, digest(encode(inputs)), inputs["acquired_at"]
        )
        inputs["features"] = factors.publish(reader, parent, folder, tables)
        check()
        inputs["analysis"] = analytics.publish(
            reader, parent, folder, tables, reference, inputs["producer"]
        )
        version = digest(encode(dict(inputs=inputs, tables=tables)))
        receipt = encode(dict(inputs=inputs, tables=tables, version=version))
        (folder / f"{digest(receipt)}.receipt.json").write_bytes(receipt)
        # Windows can briefly deny a rename after the last file closed.
        # Retry only that atomic step, retaining every selection and time guard.
        for delay in (0.05, 0.15, 0.4, None):
            check()
            if not replay:
                closed_dates(page, owner.schedule, parent.friday, datetime.now(UTC))
            try:
                folder.rename(target)
                break
            except OSError as error:
                if target.is_dir():
                    break
                if delay is None or getattr(error, "winerror", None) not in (5, 32):
                    raise
                sleep(delay)
        result = _read(parent, output, replay=replay)
        require(result.version == version, "concurrent publication differs")
        check()
        return result


def _read(parent, output, *, replay):
    folder = parent.location(output, replay)
    if not folder.exists():
        return None
    (receipt,) = folder.glob("*.receipt.json")
    doc = json.loads(pinned(receipt, receipt.name.split(".")[0]))
    meta = doc["inputs"]
    require(
        meta["schema"] == SCHEMA
        and meta["parent"] == parent.identity()
        and meta["release"] == RELEASE_PIN
        and meta["replay"] is replay
        and meta["producer"] == _producer()
        and meta["runtime"] == factors.runtime()
        and meta["features"]["modes"] == factors.modes()
        and (replay or meta["features"]["binding"] == parent.binding)
        and digest(encode(dict(inputs=meta, tables=doc["tables"]))) == doc["version"],
        "stale preparation publication",
    )
    if not replay:
        require(datetime.fromisoformat(meta["acquired_at"]) <= datetime.now(UTC), "future capture")
        for url, item in meta["pages"].items():
            pinned(folder / "packet" / (digest(url.encode()) + ".json"), item["sha256"])
    for name in FILES:
        data = pinned(folder / (name + ".parquet"), doc["tables"][name]["sha256"])
    table = pq.read_table(pa.BufferReader(data))
    require(
        tuple(table.column_names) == COLUMNS and table.num_rows == doc["tables"][FILES[-1]]["rows"],
        "invalid L0 projection",
    )
    layers = []
    for name in factors.LAYERS + analytics.FILES:
        pin = doc["tables"][name]
        layer = pq.read_table(pa.BufferReader(pinned(folder / (name + ".parquet"), pin["sha256"])))
        require(layer.num_rows == pin["rows"], "feature count mismatch")
        layers.append(layer)
    return Preparation(
        doc["version"],
        parent.friday + timedelta(days=3),
        False,
        replay,
        table,
        meta["economics"],
        *layers[:2],
        factors.coverage(table, layers[:2], final=False),
        meta["features"],
        analytics.projection(layers[2:], meta["analysis"]),
        datetime.fromisoformat(meta["acquired_at"]),
    )


def after_nightly(release, manifest, market, output, head, instrument):
    """Isolated pre-auction harness. The installed writer is exclusively week.catch_up."""
    require(
        not (release / "weekend-base.json").exists() and market.resolve() != Path("/market"),
        "use the serialized nightly",
    )
    as_of = datetime.now(MSK)
    if as_of.weekday() != 0 or as_of.time() >= time(6, 50):
        return None
    require(
        not any(output.resolve().is_relative_to(root.resolve()) for root in (market, release)),
        "separate preparation root required",
    )
    owner = owners(release, manifest)
    with _selected(market) as (reader, current, state, check):
        require(current == head, "wrong nightly parent")
        if date.fromisoformat(state["session"]) != as_of.date() - timedelta(days=3):
            return None
        parent = _friday(owner, reader, head, state, instrument)
        if parent is None:
            return None
        return _publish(owner, reader, parent, output, as_of, check)


def verify_calendar(folder, head, days):
    record = json.loads((folder / "calendar.json").read_bytes())
    require(record["head"] == head and days and record["days"] == days, "calendar changed")


def read_preparation(release, manifest, market, output, instrument, contract_id, monday):
    """One selected version for the requested native contract. Never append two heads."""
    owner = owners(release, manifest)
    check_target(owner.schedule, monday)
    with _selected(market) as (reader, head, state, _):
        day = date.fromisoformat(state["session"])
        if day >= monday:
            bars = reader.read_arrow(
                reader.logical_root / L0,
                columns=list(COLUMNS),
                filters=[
                    ("contour_id", "=", "native_tradable"),
                    ("instrument_id", "=", instrument),
                    ("contract_id", "=", contract_id),
                    ("session_date", ">=", monday - timedelta(days=2)),
                    ("session_date", "<=", monday),
                ],
                sort=("ts", "ascending"),
            )
            if not bars.num_rows:
                return None
            reference = fixing(
                owner, market, head, monday, contract_id.removesuffix("@MOEX"), datetime.now(UTC)
            )
            layers = factors.official(reader, bars, monday)
            analysis = None
            if any(d < monday for d in bars["session_date"].to_pylist()):
                friday = monday - timedelta(days=3)
                previous, base = accepted_session(market, head, friday)
                parent = _friday(owner, reader, previous, base, instrument)
                if parent and parent.secid + "@MOEX" == contract_id:
                    prior = fixing(owner, market, previous, friday, parent.secid, datetime.now(UTC))
                    analysis = analytics.closed(reader, parent, bars, layers, prior, _producer())
            return Preparation(
                head,
                monday,
                True,
                False,
                bars,
                reference,
                *layers,
                factors.coverage(bars, layers, final=True),
                dict(front="pit_active_front", binding=reader.selection.binding_sha256),
                analysis,
            )
        if day != monday - timedelta(days=3):
            return None
        parent = _friday(owner, reader, head, state, instrument)
        if parent is None or contract_id != parent.secid + "@MOEX":
            return None
        early = _read(parent, output, replay=False)
        if early and (release / "weekend-base.json").exists():
            dates = sorted(set(map(str, early.bars["session_date"].to_pylist())))
            verify_calendar(parent.location(output, False).parent, head, dates)
        return early


def publish_requested(args):
    """Different instruments have independent parents within one pinned selection."""
    blocked = []
    for name in dict.fromkeys(args.instrument):
        try:
            publication = after_nightly(
                args.release, args.manifest, args.market, args.output, args.head, name
            )
        except factors.FrontMismatch:
            blocked.append(name)
            print(name, "BLOCKED_FRONT", flush=True)
            continue
        print(name, publication.version if publication else "NOOP", flush=True)
    if blocked:
        raise factors.FrontMismatch("incompatible Friday front for " + ", ".join(blocked))


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("release", "manifest", "market", "output"):
        parser.add_argument("--" + arg, required=True, type=Path)
    parser.add_argument("--head", required=True)
    parser.add_argument("--instrument", required=True, action="append")
    publish_requested(parser.parse_args())
