"""Compile pinned Derilab journals plus reviewed TA3000 receipts into v8 scenarios.

Templates are margin_states JSONL scenarios with risk and curve omitted from
sources. The root rms maps limits, staticparams and staticparamskeyterm to
effective_from, effective_to, observed_at (zoned), journal_sha256 and page_sha256
(list of all distinct selected pages). observed_at is the audited local receipt
of that archive, never inferred from an upstream clock. Only for a null radius,
staticparams also requires quote_currency="RUB" from the reviewed spec and
radius_policy="not_applicable_pure_rub". Currency-linked assets are ineligible.

Keep OUTPUT.evidence.jsonl and OUTPUT.receipt.json with OUTPUT and both pinned
inputs. Hashes bind the reviewed facts but cannot authenticate their source.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from .economics import MOEX_FX_OR_USD_LINKED_ASSETS
from .margin_states import _instant, _unique, compile_margin_states
from .rms_archive import iter_rms_archive
from .rms_history import RiskBook

_TERM = "staticparamskeyterm"
_BLOCKS = ("limits", "staticparams", _TERM)
_CLOCKS = ("effective_from", "effective_to", "observed_at")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _json(data):
    return json.dumps(data, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _select(book, asset, day, block, pin):
    start, end, seen = (_instant(pin[k]) for k in _CLOCKS)
    if max(start, seen) >= end:
        raise ValueError(f"{block} receipt expired")
    rows = book.select(asset, day, block, seen, published=True)
    if not rows or (block != _TERM and len(rows) != 1):
        raise ValueError(f"missing or ambiguous {block} at local receipt")
    published = max(_instant(r["journal_published_utc"]) for r in rows)
    for row in rows:
        if max(published, _instant(row["retrieved_utc"]), _instant(row["updatetime"])) > seen:
            raise ValueError(f"premature {block} observation")
        if row["journal_sha256"] != pin["journal_sha256"]:
            raise ValueError(f"{block} journal mismatch")
    pages = pin["page_sha256"]
    selected = {r["page_sha256"] for r in rows}
    if not isinstance(pages, list) or len(pages) != len(selected) or set(pages) != selected:
        raise ValueError(f"{block} page set mismatch")
    required = {*_CLOCKS, "journal_sha256", "page_sha256"}
    if block == "staticparams" and rows[0]["values"]["radius"] is None:
        required.update({"radius_policy", "quote_currency"})
        if (
            pin.get("radius_policy") != "not_applicable_pure_rub"
            or pin.get("quote_currency") != "RUB"
            or asset.upper() in MOEX_FX_OR_USD_LINKED_ASSETS
        ):
            raise ValueError("null radius without audited RUB exemption")
    if set(pin) != required:
        raise ValueError(f"invalid {block} receipt fields")
    return rows, (start, end, published, seen)


def _source(data, *windows):
    start, end, published, seen = zip(*windows, strict=True)
    payload = _json(data)
    return dict(
        payload=payload.decode(),
        sha256=_sha(payload),
        effective_from=max(start).isoformat(),
        effective_to=min(end).isoformat(),
        published_at=max(published).isoformat(),
        observed_at=max(seen).isoformat(),
    )


def _bind(book, row):
    asset, day = row["assetcode"], row["economics_session_date"]
    pins, sources = row.pop("rms"), row["sources"]
    if (
        row["kind"] != "scenario"
        or set(pins) != set(_BLOCKS)
        or set(sources) != {"spec", "spot", "addon", "event"}
    ):
        raise ValueError("expected scenario template with three RMS receipts")
    records, windows = {}, {}
    for block in _BLOCKS:
        records[block], windows[block] = _select(book, asset, day, block, pins[block])
    static = records["staticparams"][0]["values"]
    radius = static["radius"]
    risk = dict(
        assetcode=asset,
        mr1=records["limits"][0]["values"]["mr1"],
        radius_pct=0 if radius is None else radius,
        futshift=static["futshift"],
    )
    points = [{k: r["values"][k] for k in ("t", "ir")} for r in records[_TERM]]
    sources["risk"] = _source(risk, windows["limits"], windows["staticparams"])
    sources["curve"] = _source(dict(assetcode=asset, points=points), windows[_TERM])
    return _json(row), records


def _compile_inputs(manifest, pin, payload):
    lines = payload.splitlines()
    templates = [json.loads(line.decode(), object_pairs_hook=_unique) for line in lines]
    days = [date.fromisoformat(r["economics_session_date"]) for r in templates]
    assets = {r["assetcode"] for r in templates}
    book = RiskBook(iter_rms_archive(manifest, pin, assets=assets, start=min(days), end=max(days)))
    audit, evidence = [], []
    for i, (line, row) in enumerate(zip(lines, templates, strict=True), start=1):
        try:
            raw, records = _bind(book, row)
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
            raise ValueError(f"invalid RMS template {i}: {exc}") from exc
        evidence.append(raw + b"\n")
        audit.append(dict(template_sha256=_sha(line), source_hash=_sha(raw), records=records))
    return b"".join(evidence), audit


def compile_archive_margin(
    manifest: Path, manifest_sha256: str, templates: Path, templates_sha256: str, output: Path
) -> str:
    """Verify all bytes and clocks before publishing a new offline candidate."""
    sidecar = output.with_name(output.name + ".evidence.jsonl")
    receipt = output.with_name(output.name + ".receipt.json")
    for path in (output, sidecar, receipt):
        if path.exists() or path.is_symlink():
            raise FileExistsError(path)
    payload = templates.read_bytes()
    if not payload or _sha(payload) != templates_sha256:
        raise ValueError("missing or unpinned RMS templates")
    try:
        evidence, lines = _compile_inputs(manifest, manifest_sha256, payload)
    except (TypeError, KeyError, AttributeError, OverflowError) as exc:
        raise ValueError(f"invalid RMS templates: {exc}") from exc
    with TemporaryDirectory() as tmp:
        source, candidate = Path(tmp) / "source", Path(tmp) / "candidate"
        source.write_bytes(evidence)
        digest = compile_margin_states(source, _sha(evidence), candidate)
        result = candidate.read_bytes()
    proof = dict(
        schema="rms_bridge_v1",
        manifest_sha256=manifest_sha256,
        templates_sha256=templates_sha256,
        evidence_sha256=_sha(evidence),
        margin_states_sha256=digest,
        lines=lines,
    )
    for path, data in ((sidecar, evidence), (receipt, _json(proof) + b"\n"), (output, result)):
        with path.open("xb") as stream:
            stream.write(data)
    return digest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("manifest_sha256")
    parser.add_argument("templates", type=Path)
    parser.add_argument("templates_sha256")
    parser.add_argument("output", type=Path)
    print(compile_archive_margin(**vars(parser.parse_args())))
