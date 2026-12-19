import hashlib
import json
from datetime import date
from pathlib import Path
from zipfile import ZipFile

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.rms_archive import iter_rms_archive

DAY = date(2026, 11, 23)
BASE = "l-2026-11-23"
DAILY = "d-2026-11-24"
UPDATED = "2026-11-23 09:00:00"


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _page(*rows, block="limits", offset=0, total=None, columns=("mr1",)):
    return {
        block: {
            "columns": ["tradedate", "assetcode", "updatetime", *columns],
            "data": [list(r) for r in rows],
        },
        block + ".cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[offset, total or len(rows), len(rows)]],
        },
    }


def _row(*values, asset="BR", stamp=UPDATED):
    return [DAY.isoformat(), asset, stamp, *values]


def _journal(directory, *pages, release=BASE, amend=lambda log: None, encode=json.dumps):
    daily = release.startswith("d-")
    prefix = release + ("/market/" if daily else "/")
    stem = "n20261124_" if daily else ""
    target = directory / f"journal_{release}.zip"
    with ZipFile(target, "w") as archive:
        log = []
        for page in pages:
            block = next(iter(page))
            offset = page[block + ".cursor"]["data"][0][0]
            key = f"raw/{stem}rms_{block}_{DAY}_{offset:05}.json"
            raw = encode(page).encode()
            archive.writestr(prefix + key, raw)
            log.append(
                dict(
                    path=key,
                    role=f"rms_{block}",
                    status=200,
                    bytes=len(raw),
                    sha256=_sha(raw),
                    url=f"https://iss.moex.com/iss/rms/engines/futures/objects/{block}.json"
                    f"?iss.meta=off&date={DAY}&start={offset}",
                    retrieved_utc="2026-11-25T00:00:00+00:00"
                    if daily
                    else "2026-11-23T12:00:00+00:00",
                )
            )
        amend(log)
        archive.writestr(prefix + "fetch-log.jsonl", "\n".join(map(json.dumps, log)))
    rec = dict(
        release=release,
        file=target.name,
        bytes=target.stat().st_size,
        sha256=_sha(target.read_bytes()),
    )
    if daily:
        rec["published_utc"] = "2026-11-25T00:20:00+00:00"
    return rec


def _read(directory: Path, *records, **kwargs):
    manifest = directory / "journals.json"
    manifest.write_text(json.dumps(records), encoding="utf-8")
    params = dict(assets={"BR"}, start=DAY, end=DAY)
    params.update(kwargs)
    return list(iter_rms_archive(manifest, _sha(manifest.read_bytes()), **params))


def test_keep_captures_and_intraday_revisions_without_choosing_for_the_consumer(tmp_path):
    a = _page(_row(0.10), _row(0.15, stamp="2026-11-23 12:00:00"))
    first = _journal(tmp_path, a)
    later = _journal(tmp_path, _page(_row(0.2)), release=DAILY)
    rows = _read(tmp_path, first, later)
    assert [r["values"]["mr1"] for r in rows] == [0.10, 0.15, 0.2]
    assert [r["row_index"] for r in rows] == [0, 1, 0]
    assert rows[0]["journal_published_utc"] is None
    assert rows[0]["page_sha256"] == _sha(json.dumps(a).encode())
    assert rows[-1]["journal_sha256"] == later["sha256"]
    assert rows[-1]["tradedate"] == DAY.isoformat()
    assert rows[-1]["updatetime"] == "2026-11-23T09:00:00+03:00"
    assert rows[-1]["retrieved_utc"] == "2026-11-25T00:00:00+00:00"
    assert rows[-1]["journal_published_utc"] == "2026-11-25T00:20:00+00:00"
    assert _read(tmp_path, first, later, start=date(2026, 1, 1), end=date(2026, 1, 2)) == []


def test_audit_includes_pages_with_other_assets_and_keeps_null_radius(tmp_path):
    audit = []
    record = _journal(
        tmp_path,
        _page(_row(0.1), offset=1, total=2),
        _page(_row(0.4, asset="RTS"), total=2),
        _page(_row(None, 0.25), block="staticparams", columns=("radius", "futshift")),
        _page(_row(30, 0.02), block="staticparamskeyterm", columns=("t", "ir")),
        _page(_row("H", 0.4), block="rclimits", columns=("level", "mr1")),
    )
    rows = _read(tmp_path, record, page_audit=audit.append)
    assert {r["block"]: r["values"] for r in rows} == {
        "limits": {"mr1": 0.1},
        "staticparams": {"radius": None, "futshift": 0.25},
        "staticparamskeyterm": {"t": 30, "ir": 0.02},
        "rclimits": {"level": "H", "mr1": 0.4},
    }
    assert len(audit) == 5 and sum(r["selected"] for r in audit) == 4
    assert [r["selected"] for r in audit if r["block"] == "limits"] == [0, 1]


@pytest.mark.parametrize(
    "change",
    [
        lambda log: log[0].update(sha256="0" * 64),
        lambda log: log[0].update(status=404),
        lambda log: log[0].update(bytes=8),
        lambda log: log[0].update(role="rms_staticparams"),
        lambda log: log[0].update(path="raw/../bad.json"),
        lambda log: log[0].update(retrieved_utc="2026-11-23T12:00:00"),
        lambda log: log[0].update(retrieved_utc="2026-11-23T05:59:59Z"),
        lambda log: log[0].update(url=log[0]["url"].replace("moex.com", "elsewhere.invalid")),
        lambda log: log[0].update(url=log[0]["url"].replace("start=0", "start=1")),
        lambda log: log.append(log[0]),
        lambda log: log.clear(),
    ],
)
def test_bad_provenance_never_funds_risk(tmp_path, change):
    record = _journal(tmp_path, _page(_row(0.1)), amend=change)
    with pytest.raises(ValueError):
        _read(tmp_path, record)


@pytest.mark.parametrize(
    "pages",
    [
        [_page(_row(0.1), total=2)],
        [_page(_row(0.1), offset=1, total=2)],
        [_page(_row(0.1), total=2), _page(_row(0.15), offset=1, total=2)],
        [_page(_row(0.1), total=2), _page(_row(0.15), offset=1, total=3)],
        [_page(_row(0.1), _row(0.1))],
        [_page(_row(0.1, 0.2), columns=("mr1", "MR1"))],
        [_page(_row("bad"))],
        [_page(_row(float("nan")))],
        [_page(_row(True))],
        [_page(_row(0.1, "bad"), columns=("mr1", "mr2"))],
        [_page(_row(0.1, float("inf")), columns=("mr1", "lk1"))],
        [_page(_row(0.1, {}), columns=("mr1", "title"))],
        [_page(_row(0.1, asset=None))],
        [_page(_row(-1, 0.1), block="staticparamskeyterm", columns=("t", "ir"))],
        [_page(_row("", 0.1), block="rclimits", columns=("level", "mr1"))],
        [_page(_row(0.1, stamp="2026-11-23"))],
        [_page(["2026-11-24", "BR", UPDATED, 0.11])],
        [_page(_row(0.1, 0.2))],
        [_page(_row(0.1), columns=("mr2",))],
    ],
)
def test_reject_ambiguous_malformed_or_partial_pages(tmp_path, pages):
    with pytest.raises(ValueError):
        _read(tmp_path, _journal(tmp_path, *pages))


def test_pins_are_required_at_both_layers(tmp_path):
    record = _journal(tmp_path, _page(_row(0.1)))
    with pytest.raises(ValueError):
        _read(tmp_path, record, record)
    with pytest.raises(ValueError):
        _read(tmp_path, record | dict(file="../journal_l-2026-11-23.zip"))
    with pytest.raises(ValueError):
        _read(tmp_path, record | dict(bytes=1))
    with pytest.raises(ValueError):
        _read(tmp_path, record | dict(sha256="0" * 64))
    with pytest.raises(ValueError):
        list(
            iter_rms_archive(
                tmp_path / "journals.json", "0" * 64, assets={"BR"}, start=DAY, end=DAY
            )
        )
    with pytest.raises(ValueError):
        _read(tmp_path, record, assets=set())


def test_duplicate_zip_member_with_valid_pins_is_rejected(tmp_path):
    record = _journal(tmp_path, _page(_row(0.1)))
    path = tmp_path / record["file"]
    with ZipFile(path, "a") as z, pytest.warns(UserWarning, match="Duplicate name"):
        z.writestr(f"{BASE}/fetch-log.jsonl", b"")
    record.update(sha256=_sha(path.read_bytes()), bytes=path.stat().st_size)
    with pytest.raises(ValueError, match="duplicate journal entry"):
        _read(tmp_path, record)


def test_daily_capture_with_no_rms_is_not_carried_forward(tmp_path):
    base = _journal(tmp_path, _page(_row(0.1)))
    empty = _journal(tmp_path, release=DAILY)
    assert _read(tmp_path, base, empty, start=DAY.replace(day=24), end=DAY.replace(day=24)) == []


def test_journal_published_before_page_capture_is_invalid(tmp_path):
    record = _journal(tmp_path, _page(_row(0.1)), release=DAILY)
    record["published_utc"] = "2026-11-24T23:59:59Z"
    with pytest.raises(ValueError, match="predates"):
        _read(tmp_path, record)


@pytest.mark.parametrize("assets", [{""}, {None}, {"  "}, {"BR", 1}])
def test_invalid_asset_filter_must_not_look_like_missing_history(tmp_path, assets):
    with pytest.raises(ValueError):
        _read(tmp_path, _journal(tmp_path, _page(_row(0.1))), assets=assets)


@pytest.mark.parametrize("literal", ["1e-400", "-1e-400", "1e400", "NaN", "Infinity"])
def test_invalid_float_literal_cannot_become_zero_radius(tmp_path, literal):
    page = _page(_row("RADIUS", 0.25), block="staticparams", columns=("radius", "futshift"))
    record = _journal(tmp_path, page, encode=lambda p: json.dumps(p).replace('"RADIUS"', literal))
    with pytest.raises(ValueError):
        _read(tmp_path, record)


def test_explicit_numeric_zero_stays_zero(tmp_path):
    page = _page(_row(1, 0.0), block="staticparamskeyterm", columns=("t", "ir"))
    (row,) = _read(tmp_path, _journal(tmp_path, page))
    assert row["values"]["ir"] == 0.0
