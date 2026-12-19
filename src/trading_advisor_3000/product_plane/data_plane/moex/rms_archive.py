"""Stream the four dated RMS blocks from pinned Derilab ISS journals.

Read the raw fetch log and bytes in place. A capture clock belongs to the archive
operator, never to the TA3000 process. Neither a source update nor the archive
name establishes the time a trader could have known the parameter.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zipfile import BadZipFile, ZipFile

_MSK = timezone(timedelta(hours=3))
_TEXT_COLUMNS = {"title", "group_title", "code_mcs", "level"}
_URL = re.compile(
    r"https://iss\.moex\.com/iss/rms/engines/futures/objects/([a-z]+)\.json"
    r"\?iss\.meta=off&date=(\d{4}-\d{2}-\d{2})&start=(0|[1-9]\d*)"
)
_BLOCKS = {
    "limits": {"mr1"},
    "rclimits": {"level", "mr1"},
    "staticparams": {"radius", "futshift"},
    "staticparamskeyterm": {"t", "ir"},
}
_RAW = re.compile(r"(?:market/)?raw/(?:n[0-9]{8}_)?rms_[a-z]+_.+\.json")


def _unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate RMS JSON key")
    return result


def _finite_float(literal: str) -> float:
    value = float(literal)
    if not math.isfinite(value) or (value == 0 and Decimal(literal) != 0):
        raise ValueError("unrepresentable RMS float")
    return value


def _json(raw):
    return json.loads(
        raw.decode("utf-8-sig"),
        object_pairs_hook=_unique,
        parse_float=_finite_float,
        parse_constant=_finite_float,
    )


def _utc(text):
    stamp = datetime.fromisoformat(text)
    if stamp.utcoffset() != timedelta(0):
        raise ValueError("expected an explicit UTC archive timestamp")
    return stamp.astimezone(UTC)


def _manifest(path, sha256):
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != sha256:
        raise ValueError("RMS manifest hash mismatch")
    records = _json(payload)
    if not isinstance(records, list) or not records:
        raise ValueError("expected a nonempty RMS manifest")
    seen = set()
    for rec in records:
        release = rec["release"]
        if not re.fullmatch(r"[ld]-\d{4}-\d{2}-\d{2}", release) or release in seen:
            raise ValueError("invalid or duplicate journal release")
        seen.add(release)
        date.fromisoformat(release[2:])
        if rec["file"] != f"journal_{release}.zip":
            raise ValueError("journal path does not match release")
        journal = (path.parent / rec["file"]).resolve(strict=True)
        if journal.parent != path.parent.resolve() or not journal.is_file():
            raise ValueError("journal outside the manifest directory")
        if type(rec["bytes"]) is not int or rec["bytes"] != journal.stat().st_size:
            raise ValueError("unexpected archive size")
        yield journal, rec


def _pages(archive, release, start, end):
    names = set(archive.namelist())
    if len(names) != len(archive.infolist()):
        raise ValueError("duplicate journal entry")
    roots = [release + "/", release + "/market/"]
    logs = [root for root in roots if root + "fetch-log.jsonl" in names]
    if not logs:
        raise ValueError("missing journal fetch log")
    raw = {n for n in names if n.startswith(roots[0]) and _RAW.fullmatch(n[len(roots[0]) :])}
    groups = defaultdict(dict)
    for root in logs:
        with archive.open(root + "fetch-log.jsonl") as stream:
            for line in stream:
                doc = _json(line)
                role = doc.get("role", "")
                url = doc.get("url", "")
                match = _URL.fullmatch(url)
                if not role.startswith("rms_") and not match:
                    continue
                if not match or role != "rms_" + match[1] or doc["status"] != 200:
                    raise ValueError("journal fetch URL, role or status mismatch")
                block, day, first = match.groups()
                when, offset = date.fromisoformat(day), int(first)
                prefix = "n" + release[2:].replace("-", "") + "_" if root == roots[1] else ""
                entry = root + f"raw/{prefix}rms_{block}_{day}_{offset:05}.json"
                if root + doc["path"] != entry or entry not in raw:
                    raise ValueError("missing, duplicate or mismatched journal page")
                raw.remove(entry)
                if block not in _BLOCKS or not start <= when <= end:
                    continue
                group = groups[(day, block)]
                if offset in group:
                    raise ValueError("duplicate page offset")
                group[offset] = entry, doc
    if raw:
        raise ValueError("RMS page missing from the journal fetch log")
    return groups


def _read_page(archive, entry, doc, block, offset):
    if type(doc["bytes"]) is not int or doc["bytes"] != archive.getinfo(entry).file_size:
        raise ValueError("ISS page byte count mismatch")
    payload = archive.read(entry)
    if hashlib.sha256(payload).hexdigest() != doc["sha256"]:
        raise ValueError("ISS page hash mismatch")
    response = _json(payload)
    cursor = response[block + ".cursor"]
    if cursor["columns"] != ["INDEX", "TOTAL", "PAGESIZE"]:
        raise ValueError("invalid RMS cursor")
    (numbers,) = cursor["data"]
    index, total, size = numbers
    table = response[block]
    rows = table["data"]
    if (
        not isinstance(rows, list)
        or not all(type(v) is int for v in numbers)
        or index != offset
        or size <= 0
        or total < index
        or len(rows) != min(size, total - index)
    ):
        raise ValueError("inconsistent RMS pagination")
    columns = [c.lower() for c in table["columns"]]
    required = _BLOCKS[block] | {"tradedate", "assetcode", "updatetime"}
    if not required.issubset(columns) or len(columns) != len(set(columns)):
        raise ValueError("missing or duplicate RMS column")
    return columns, rows, total


def _parse_rows(columns, rows, assets, block, day, fetched, seen):
    date_idx, asset_idx = columns.index("tradedate"), columns.index("assetcode")
    for pos, raw in enumerate(rows):
        if not isinstance(raw, list) or len(columns) != len(raw) or raw[date_idx] != day:
            raise ValueError("malformed RMS row or trade date mismatch")
        if not isinstance(raw[asset_idx], str) or not raw[asset_idx].strip():
            raise ValueError("missing RMS asset")
        if raw[asset_idx] not in assets:
            continue
        row = dict(zip(columns, raw, strict=True))
        asset = row.pop("assetcode")
        row.pop("tradedate")
        clock = row.pop("updatetime")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?", clock):
            raise ValueError("missing Moscow update time")
        updated = datetime.fromisoformat(clock).replace(tzinfo=_MSK)
        if updated > fetched:
            raise ValueError("RMS update later than capture")
        if block == "rclimits" and (not isinstance(row["level"], str) or not row["level"].strip()):
            raise ValueError("missing client level")
        if block == "staticparamskeyterm" and (type(row["t"]) is not int or row["t"] < 0):
            raise ValueError("invalid key term")
        for field, value in row.items():
            if value is None:
                continue  # Preserve explicit gaps, including missing historical radius.
            if field in _TEXT_COLUMNS:
                if not isinstance(value, str):
                    raise ValueError("invalid RMS text field")
            elif type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"invalid numeric risk parameter {field}")
        key = (asset, row.get("level"), row.get("t"), updated)
        if key in seen:
            raise ValueError("duplicate RMS observation within a release")
        seen.add(key)
        yield dict(assetcode=asset, updatetime=updated.isoformat(), values=row, row_index=pos)


def _journal_rows(archive, record, assets, start, end, page_audit):
    published = _utc(record["published_utc"]) if record.get("published_utc") is not None else None
    groups = _pages(archive, record["release"], start, end)
    for (day, block), pages in sorted(groups.items()):
        next_offset, total = 0, None
        seen = set()
        for offset, (entry, doc) in sorted(pages.items()):
            fetched = _utc(doc["retrieved_utc"])
            if published and fetched > published:
                raise ValueError("journal publication predates observation")
            columns, rows, count = _read_page(archive, entry, doc, block, offset)
            if offset != next_offset or (total is not None and (count != total or offset >= total)):
                raise ValueError("missing page or changed total")
            total = count
            next_offset += len(rows)
            meta = dict(
                journal=record["file"],
                journal_sha256=record["sha256"],
                journal_published_utc=published.isoformat() if published else None,
                retrieved_utc=fetched.isoformat(),
                entry=entry,
                page_sha256=doc["sha256"],
                url=doc["url"],
                block=block,
                tradedate=day,
            )
            selected = 0
            for row in _parse_rows(columns, rows, assets, block, day, fetched, seen):
                selected += 1
                yield {**meta, **row}
            if page_audit is not None:
                page_audit(dict(meta, total_rows=len(rows), selected=selected))
        if total != next_offset:
            raise ValueError("incomplete RMS page set")


def iter_rms_archive(
    manifest: Path,
    sha256: str,
    *,
    assets: set[str],
    start: date,
    end: date,
    page_audit: Callable[[dict], None] | None = None,
) -> Iterator[dict]:
    """Read an inclusive date window, preserving all separately captured versions.

    Exhaust the iterator before accepting any output. An invalid later page or
    journal invalidates the batch. The optional callback receives page metadata
    even for pages without matching contracts. Dates with no pages stay absent.
    """
    if type(start) is not date or type(end) is not date or end < start:
        raise ValueError("invalid RMS dates")
    if not isinstance(assets, (set, frozenset)) or not assets:
        raise ValueError("select an explicit set of assets")
    selected = frozenset(assets)
    if any(not isinstance(code, str) or not code.strip() for code in selected):
        raise ValueError("invalid RMS asset filter")
    try:
        for path, record in _manifest(manifest, sha256):
            with path.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != record["sha256"]:
                    raise ValueError(f"journal hash mismatch for {path.name}")
                stream.seek(0)
                with ZipFile(stream) as archive:
                    yield from _journal_rows(archive, record, selected, start, end, page_audit)
    except (
        AttributeError,
        BadZipFile,
        InvalidOperation,
        KeyError,
        TypeError,
        OverflowError,
    ) as exc:
        raise ValueError(f"invalid RMS evidence: {exc}") from exc
