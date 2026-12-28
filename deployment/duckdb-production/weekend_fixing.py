"""Replay one accepted RFUD fixing, never an effective margin for trading."""

import io
import json
import math
import re
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from weekend_inputs import MSK, digest, encode, pinned, require

URL = (
    "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json"
    "?iss.meta=off&iss.only=securities%2Cdataversion&start=0"
)


def accepted_session(market, head, day):
    later = date.max
    seen = set()
    while True:
        require(re.fullmatch("[a-f0-9]{64}", head), "invalid market chain")
        require(head not in seen, "cyclic market chain")
        seen.add(head)
        doc = json.loads((market / "generations" / (head + ".json")).read_bytes())
        require(digest(encode(doc)) == head, "changed fixing manifest")
        session = date.fromisoformat(doc["session"])
        # A correction can supersede an accepted generation for the same session.
        # Walking backwards from the selector returns the latest such generation first.
        require(day <= session <= later, "missing accepted session")
        if session == day:
            return head, doc
        later, head = session, doc["previous"]


def _acquisition(owner, market, doc):
    candidates = []
    for path in (market / "acquisitions" / doc["session"]).glob("*/source.json"):
        meta = json.loads(path.read_bytes())
        if meta["input_id"] == doc["input_id"]:
            candidates.append((path.parent, meta))
    ((folder, meta),) = candidates
    proof = meta["session_admission"]
    # The initial one-file transfer retained the previous catalog for the SAME day.
    parent = doc["previous"]
    compact = doc.get("compact", {})
    if compact and compact["source"] == parent:
        parent = compact["undo"]["source"]
    require(
        digest(encode(meta)) == json.loads((folder / "ready.json").read_bytes())["source"]
        and meta["capture"] == "live"
        and meta["day"] == proof["day"] == doc["session"]
        and meta["parent"] == proof["parent"] == parent
        and proof["version"] == 1
        and proof["calendar_sha256"] == owner.CALENDAR_SHA256
        and owner.input_identity(meta) == doc["input_id"],
        "unbound fixing acquisition",
    )
    return folder, meta


def _page(folder, meta, day, as_of):
    receipt = (folder / "dated-snapshot.json").read_bytes()
    record = json.loads(receipt)
    (page,) = record["pages"]
    inventory = json.loads((folder / "packet/manifest.json").read_bytes())
    name = digest(URL.encode()) + ".json"
    request = [URL, page["sha256"]]
    require(
        record["day"] == str(day)
        and digest(encode(inventory)) == meta["manifest"]
        and inventory["pages"][0] == page
        and page["url"] == URL
        and page["path"] == name
        and record["source_pages"] == meta["source_pages"]
        and meta["ordered_requests"][0] == request
        and [p for p in meta["ordered_requests"] if p[0] == URL] == [request],
        "unexpected RFUD source",
    )
    raw = pinned(folder / "packet" / name, page["sha256"])
    require(len(raw) == page["bytes"], "truncated fixing")
    archive = meta["fixing_archive"]
    if archive is not None:
        require(re.fullmatch("retained-fixing|[a-f0-9]{32}", archive), "invalid fixing archive")
        original = folder.parent / archive
        pin = record["original_receipt_sha256"]
        base = json.loads(pinned(original / "dated-snapshot.json", pin))
        (entry,) = base["pages"]
        recovered = dict(entry, recovered_from=archive)
        require(
            original != folder
            and "recovered_from" not in entry
            and record == dict(base, original_receipt_sha256=pin, pages=[recovered])
            and pinned(original / "packet" / name, page["sha256"]) == raw,
            "inconsistent fixing recovery",
        )
    else:
        require(
            "recovered_from" not in page and "original_receipt_sha256" not in record,
            "unexpected fixing recovery",
        )
    start, end = page["start_ns"], page["end_ns"]
    opening = datetime.combine(day + timedelta(days=1), time(), MSK)
    cutoff = opening.replace(hour=6, minute=45)
    require(
        type(start) is int
        and type(end) is int
        and as_of.utcoffset() is not None
        and int(opening.timestamp()) * 10**9 <= start <= end < int(cutoff.timestamp()) * 10**9
        and end <= int(as_of.timestamp()) * 10**9 + as_of.microsecond * 1000,
        "fixing outside closed capture window",
    )
    return raw, end, digest(receipt)


def fixing(owner, market: Path, head: str, day: date, secid: str, as_of: datetime) -> dict:
    from trading_advisor_3000.product_plane.data_plane.moex.iss_client import MoexISSClient

    manifest, doc = accepted_session(market, head, day)
    folder, meta = _acquisition(owner, market, doc)
    raw, end, receipt = _page(folder, meta, day, as_of)

    def replay(req, *, timeout):
        require(req.full_url == URL, "unsupported fixing pagination or calendar")
        return io.BytesIO(raw)

    snap = MoexISSClient(open_response=replay, max_retries=0).fetch_futures_contract_snapshot()
    (page,) = snap.source_pages
    version = page["dataversion"]
    require(
        snap.trade_date == day
        and list(snap.source_pages) == meta["source_pages"]
        and set(version) == {"trade_date", "trade_session_date", "data_version", "seqnum"}
        and version["trade_date"] == version["trade_session_date"] == str(day),
        "RFUD version mismatch",
    )
    (row,) = [s for s in snap.securities if s["SECID"] == secid]
    term = owner.terms(row)
    require(term and term[0] <= day <= term[1], "invalid RFUD lifetime")
    stamp = datetime.strptime(row["IMTIME"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK)
    require(term[0] <= stamp.date() <= day, "invalid RFUD IMTIME")
    if stamp.date() != day:
        rows = [e["row"] for e in meta["session_admission"]["folded"]]
        (r,) = [r for r in rows if r["date"] == str(stamp.date()) and r["engine"] == "futures"]
        require(
            r["trade_session_date"] == str(day)
            and r["reason"] == "W"
            and type(r["is_traded"]) is int
            and r["is_traded"] == 1,
            "wrong folded IMTIME",
        )
    values = dict(
        min_step=row["MINSTEP"],
        lot_volume=row["LOTVOLUME"],
        step_price_rub=row["STEPPRICE"],
        initial_margin=row["INITIALMARGIN"],
        last_settle_price=row["LASTSETTLEPRICE"],
        settle_price_clr=row["SETTLEPRICE_CLR"],
    )
    require(
        all(type(v) in (float, int) and math.isfinite(v) and v > 0 for v in values.values()),
        "invalid RFUD amount",
    )
    return dict(
        status="reference_only",
        sizing_allowed=False,
        source="MOEX ISS RFUD",
        url=URL,
        moex_secid=secid,
        first_trade=str(term[0]),
        last_trade=str(term[1]),
        imtime=stamp.isoformat(),
        observed_at=datetime.fromtimestamp(end / 10**9, UTC).isoformat(),
        observed_at_ns=end,
        input_id=doc["input_id"],
        manifest=manifest,
        page_sha256=digest(raw),
        receipt_sha256=receipt,
        **version,
        **values,
    )
