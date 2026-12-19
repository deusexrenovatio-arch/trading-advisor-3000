"""One-time projection of pinned, local, MOEX RMS journals. No database or network."""

import gzip
import hashlib
import json
import re
from collections import defaultdict
from pathlib import Path
from zipfile import ZipFile

ASSETS = set("BR GOLD MIX MXI NASD NG PLD PLT RGBI RTS SILV SPYF WHEAT".split())
PIN = "07f051840a38c01a081ef5472d7cce0df8c408a9fc6eed66186bb1c8ebcb8a5c"
PAGE = re.compile(
    r"/raw/(?:n[0-9]{8}_)?rms_(limits|staticparams|staticparamskeyterm)_(\d{4}-\d{2}-\d{2})_(\d+)\.json$"
)
FIELDS = {"limits": "mr1", "staticparams": "radius", "staticparamskeyterm": "ir"}


def digest(path):
    with Path(path).open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def compress(manifest):
    path = Path(manifest)
    if digest(path) != PIN:
        raise ValueError("unapproved archive manifest")
    pages = defaultdict(dict)
    groups = defaultdict(dict)
    for release in json.loads(path.read_bytes()):
        sha = release["sha256"]
        archive = path.parent / release["file"]
        if archive.parent != path.parent or digest(archive) != sha:
            raise ValueError("bad RMS journal")
        with ZipFile(archive) as z:
            for item in z.namelist():
                match = PAGE.search(item)
                if not match:
                    continue
                block, day, off = match.groups()
                raw = z.read(item)
                h = hashlib.sha256(raw).hexdigest()
                body = json.loads(raw)
                offset, total, size = body[block + ".cursor"]["data"][0]
                if (
                    offset != int(off)
                    or len(body[block]["data"]) != min(size, total - offset)
                    or offset in pages[day, block]
                ):
                    raise ValueError("incomplete or duplicate RMS page")
                pages[day, block][offset] = (total, size)
                fields = body[block]["columns"]
                a = fields.index("assetcode")
                v = fields.index(FIELDS[block])
                u = fields.index("updatetime")
                d = fields.index("tradedate")
                slot = fields.index("t") if "t" in fields else None
                for row in body[block]["data"]:
                    if row[a] not in ASSETS:
                        continue
                    if row[d] != day:
                        raise ValueError("wrong RMS day")
                    # Intraday corrections on another local date do not replace this dated row.
                    if not row[u] or row[u][:10] > day:
                        continue
                    key = (day, row[a])
                    name = FIELDS[block] if slot is None else int(row[slot])
                    old = groups[key].get(name)
                    if old and row[u] == old[0] and row[v] != old[1]:
                        raise ValueError("ambiguous rate")
                    if not old or row[u] > old[0]:
                        groups[key][name] = (row[u], row[v], h)
    for source in pages.values():
        n, k = source[0]
        if sorted(source) != list(range(0, max(n, 1), k)) or set(source.values()) != {(n, k)}:
            raise ValueError("missing RMS page")
    records = []
    for (day, asset), slots in sorted(groups.items()):
        item = dict(d=day, a=asset)
        for kind in ("mr1", "radius"):
            if kind in slots and slots[kind][1] is not None:
                stamp, val, h = slots[kind]
                item.update({kind: val, kind + "_hash": h, kind + "_ts": stamp})
        points = sorted(k for k in slots if type(k) is int)
        if points:
            item.update(
                t=points,
                ir=[slots[k][1] for k in points],
                ir_ts=max(slots[k][0] for k in points),
                ir_hash=hashlib.sha256(
                    "|".join(sorted({slots[k][2] for k in points})).encode()
                ).hexdigest(),
            )
        if len(item) > 2:
            records.append(item)
    if not records:
        raise ValueError("empty RMS extraction")
    return gzip.compress(
        json.dumps(
            dict(manifest=PIN, rows=records), separators=(",", ":"), sort_keys=True
        ).encode(),
        mtime=0,
    )


if __name__ == "__main__":
    import sys

    out = Path(__file__).with_name("archive.json.gz")
    out.write_bytes(compress(sys.argv[1]))
    print(digest(out), out.stat().st_size)
