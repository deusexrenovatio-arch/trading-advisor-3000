import hashlib
import json
from datetime import datetime
from zipfile import ZipFile

import pytest

from trading_advisor_3000.product_plane.common.margin_policy import (
    evaluate_margin,
    load_margin_packets,
)
from trading_advisor_3000.product_plane.data_plane.moex.rms_bridge import compile_archive_margin

DAY = "2026-06-30"
TERM = "staticparamskeyterm"
SCOPE = dict(contract_id="TESTQ6", assetcode="TEST")
START = "2026-07-01T06:00:00Z"
STOP = "2026-07-01T15:00:00Z"
CAPTURE = "2026-07-01T09:10:00+03:00"
KEY = dict(
    **SCOPE, clearing_type="mc", economics_session_date=DAY, effective_session_date="2026-07-01"
)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _archive(
    root,
    *,
    radius=15,
    published="2026-07-01T05:30:00Z",
    release="l-2026-06-30",
    asset="TEST",
    missing_page=False,
    futshift=0.25,
    last_term=40,
):
    target = root / f"journal_{release}.zip"
    log, rms = [], {}
    tables = {
        "limits": [dict(mr1=0.1)],
        "staticparams": [dict(futshift=futshift, radius=radius)],
        TERM: [dict(t=15, ir=0), dict(t=last_term, ir=0)],
    }
    with ZipFile(target, "w") as archive:
        for block, rows in tables.items():
            pins = []
            for offset, row in enumerate(rows):
                if missing_page and offset:
                    continue
                path = f"raw/rms_{block}_{DAY}_{offset:05}.json"
                page = {
                    block: dict(
                        columns=["tradedate", "assetcode", "updatetime", *row],
                        data=[[DAY, asset, DAY + " 19:45:00", *row.values()]],
                    ),
                    block + ".cursor": dict(
                        columns=["INDEX", "TOTAL", "PAGESIZE"], data=[[offset, len(rows), 1]]
                    ),
                }
                raw = json.dumps(page).encode()
                archive.writestr(f"{release}/{path}", raw)
                log.append(
                    dict(
                        role="rms_" + block,
                        path=path,
                        status=200,
                        bytes=len(raw),
                        sha256=_sha(raw),
                        url=f"https://iss.moex.com/iss/rms/engines/futures/objects/{block}.json"
                        f"?iss.meta=off&date={DAY}&start={offset}",
                        retrieved_utc="2026-07-01T04:30:00Z",
                    )
                )
                pins.append(_sha(raw))
            rms[block] = dict(
                effective_from=START, effective_to=STOP, observed_at=CAPTURE, page_sha256=pins
            )
        archive.writestr(f"{release}/fetch-log.jsonl", "\n".join(map(json.dumps, log)))
    record = dict(
        release=release,
        file=target.name,
        bytes=target.stat().st_size,
        sha256=_sha(target.read_bytes()),
        published_utc=published,
    )
    for pin in rms.values():
        pin["journal_sha256"] = record["sha256"]
    return record, rms


def _receipt(**fields):
    payload = json.dumps(fields)
    return dict(
        payload=payload,
        sha256=_sha(payload.encode()),
        effective_from=START,
        effective_to=STOP,
        published_at="2026-07-01T04:20:00Z",
        observed_at="2026-07-01T04:30:00Z",
    )


def _template(rms, asset="TEST"):
    scope = dict(SCOPE, assetcode=asset)
    sources = dict(
        spec=_receipt(
            **scope,
            maturity_rank=2,
            last_trade_date="2026-08-03",
            settle=100,
            min_step=1,
            step_price_rub=1,
        ),
        spot=_receipt(**scope, normalized_spot=100),
        addon=_receipt(assetcode=asset, maturity_rank=2, addon_up=0, addon_down=0),
        event=_receipt(**scope, mode="base"),
    )
    return dict(KEY, assetcode=asset, kind="scenario", sources=sources, rms=rms)


def _compile(root, records, row, *, pin=None):
    manifest, templates = root / "manifest.json", root / "templates.jsonl"
    manifest.write_bytes(json.dumps(records).encode())
    templates.write_bytes(json.dumps(row).encode())
    return compile_archive_margin(
        manifest,
        _sha(manifest.read_bytes()),
        templates,
        pin or _sha(templates.read_bytes()),
        root / "out",
    )


def _evaluate(root, pin, **kwargs):
    (packet,) = load_margin_packets(root / "out", pin).values()
    canonical = dict(
        **KEY,
        maturity_rank=2,
        expiration_date="2026-08-03",
        last_settle_price=100,
        min_step=1,
        step_price_rub=1,
        mr1=0.1,
        radius_pct=15,
        spec_known=True,
        risk_known=True,
        effective_from_ts=START,
        effective_to_ts=STOP,
    )
    return evaluate_margin(canonical | kwargs, packet)


def test_archive_to_canonical_uses_latest_local_clock_and_earliest_expiry(tmp_path):
    record, rms = _archive(tmp_path)
    rms["staticparams"]["effective_to"] = "2026-07-01T14:00:00Z"
    rms["limits"]["observed_at"] = "2026-07-01T06:13:00Z"
    later, _ = _archive(
        tmp_path, release="l-2026-07-01", published="2026-07-01T06:13:01Z", radius=99
    )
    pin = _compile(tmp_path, [later, record], _template(rms))
    result = _evaluate(tmp_path, pin)
    assert result["margin_required_estimate"] is None
    (interval,) = result["margin_timeline"]
    assert interval["amount"] == 11.5  # 100 * 10% * (1 + 15%), zero IR and zero add-ons
    assert interval["quality"] == "scenario_no_k"
    assert interval["start_us"] == datetime.fromisoformat("2026-07-01T06:13:00Z").timestamp() * 1e6
    assert interval["end_us"] == datetime.fromisoformat("2026-07-01T14:00:00Z").timestamp() * 1e6
    assert not _evaluate(tmp_path, pin, risk_known=False)["margin_timeline"]
    assert not _evaluate(tmp_path, pin, mr1=0.11)["margin_timeline"]
    proof = json.loads((tmp_path / "out.receipt.json").read_bytes())
    raw = (tmp_path / "out.evidence.jsonl").read_bytes()
    assert proof["margin_states_sha256"] == pin == _sha((tmp_path / "out").read_bytes())
    assert proof["evidence_sha256"] == _sha(raw)
    assert proof["templates_sha256"] == _sha((tmp_path / "templates.jsonl").read_bytes())
    assert proof["manifest_sha256"] == _sha((tmp_path / "manifest.json").read_bytes())
    (line,) = proof["lines"]
    assert line["source_hash"] == interval["source_hash"] == _sha(raw.rstrip())
    assert line["template_sha256"] == _sha((tmp_path / "templates.jsonl").read_bytes())
    assert [r["page_sha256"] for r in line["records"][TERM]] == rms[TERM]["page_sha256"]


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r["rms"]["limits"].update(observed_at="2026-07-01T05:29:59Z"),
        lambda r: r["rms"][TERM].update(observed_at="2026-07-01T06:00:00"),
        lambda r: r["rms"][TERM].update(observed_at=STOP),
        lambda r: r["rms"][TERM].pop("effective_to"),
        lambda r: r["rms"].pop("limits"),
        lambda r: r["rms"][TERM]["page_sha256"].pop(),
        lambda r: r["rms"][TERM]["page_sha256"].append("c" * 64),
        lambda r: r["rms"][TERM].update(page_sha256=["c" * 64, "d" * 64]),
        lambda r: r["rms"][TERM].update(effective_from=STOP, effective_to="2026-07-01T16:00:00Z"),
        lambda r: r["rms"]["limits"].update(journal_sha256="b" * 64),
        lambda r: r["rms"]["staticparams"].update(radius_policy="not_applicable_pure_rub"),
        lambda r: r["sources"].update(risk={}),
        lambda r: r["sources"]["spec"].update(sha256="0" * 64),
        lambda r: r.update(economics_session_date="2026-06-29"),
    ],
)
def test_invalid_or_injected_evidence_never_publishes(tmp_path, change):
    record, rms = _archive(tmp_path)
    row = _template(rms)
    change(row)
    with pytest.raises(ValueError):
        _compile(tmp_path, [record], row)
    assert not list(tmp_path.glob("out*"))


def test_null_radius_needs_audited_exemption_and_consistent_canonical(tmp_path):
    record, rms = _archive(tmp_path, radius=None)
    with pytest.raises(ValueError):
        _compile(tmp_path, [record], _template(rms))
    rms["staticparams"]["radius_policy"] = "not_applicable_pure_rub"
    with pytest.raises(ValueError):
        _compile(tmp_path, [record], _template(rms))
    rms["staticparams"]["quote_currency"] = "RUB"
    pin = _compile(tmp_path, [record], _template(rms))
    assert not _evaluate(tmp_path, pin)["margin_timeline"]
    assert _evaluate(tmp_path, pin, radius_pct=0)["margin_timeline"][0]["amount"] == 10


@pytest.mark.parametrize("asset,currency", [("BR", "RUB"), ("SI", "RUB"), ("TEST", "USD")])
def test_currency_linked_asset_cannot_claim_rub_exemption(tmp_path, asset, currency):
    record, rms = _archive(tmp_path, radius=None, asset=asset)
    rms["staticparams"].update(radius_policy="not_applicable_pure_rub", quote_currency=currency)
    with pytest.raises(ValueError, match="RUB exemption"):
        _compile(tmp_path, [record], _template(rms, asset))


@pytest.mark.parametrize("params", [{"missing_page": True}, {"last_term": 30}])
def test_event_cannot_override_missing_page_or_unbracketed_curve(tmp_path, params):
    record, rms = _archive(tmp_path, **params)
    row = _template(rms)
    row["sources"]["event"] = _receipt(**SCOPE, mode="base", ir_up=0, ir_down=0)
    with pytest.raises(ValueError, match="incomplete RMS page set|does not bracket"):
        _compile(tmp_path, [record], row)
    assert not list(tmp_path.glob("out*"))


def test_missing_futshift_blocks_only_shift_dependent_events(tmp_path):
    record, rms = _archive(tmp_path, futshift=None)
    row = _template(rms)
    for mode in ("first_up", "first_down"):
        row["sources"]["event"] = _receipt(**SCOPE, mode=mode)
        with pytest.raises(ValueError):
            _compile(tmp_path, [record], row)
    pin = _compile(tmp_path, [record], _template(rms))
    assert _evaluate(tmp_path, pin)["margin_timeline"][0]["amount"] == 11.5


def test_published_inclusive_and_first_shift_uses_raw_staticparams(tmp_path):
    record, rms = _archive(tmp_path)
    for role in rms.values():
        role["observed_at"] = record["published_utc"]
    row = _template(rms)
    row["sources"]["event"] = _receipt(**SCOPE, mode="first_up")
    pin = _compile(tmp_path, [record], row)
    result = _evaluate(tmp_path, pin)
    # 10% + 10% * .25 / 2 = 11.25%. Rounded center = 101.
    # Max directional change = (101 + 11.25) - 100, then add 15%.
    assert result["margin_required_estimate"] == 14.0875
    assert result["official_initial_margin"] is None


def test_pin_absent_publication_stale_revision_and_late_archive_corruption(tmp_path):
    record, rms = _archive(tmp_path)
    row = _template(rms)
    latest, _ = _archive(
        tmp_path, release="l-2026-07-01", published="2026-07-01T05:35:00Z", radius=99
    )
    with pytest.raises(ValueError):
        _compile(tmp_path, [record], row, pin="a" * 64)
    with pytest.raises(ValueError):
        _compile(tmp_path, [dict(record, published_utc=None)], row)
    with pytest.raises(ValueError):
        _compile(tmp_path, [record, latest], row)
    with pytest.raises(ValueError, match="journal hash mismatch"):
        _compile(tmp_path, [record, dict(latest, sha256="f" * 64)], row)
    assert not list(tmp_path.glob("out*"))


@pytest.mark.parametrize("name", ["out", "out.receipt.json", "out.evidence.jsonl"])
def test_any_existing_artifact_protected(tmp_path, name):
    record, rms = _archive(tmp_path)
    existing = tmp_path / name
    existing.write_bytes(b"old")
    with pytest.raises(FileExistsError):
        _compile(tmp_path, [record], _template(rms))
    assert existing.read_bytes() == b"old"
    assert list(tmp_path.glob("out*")) == [existing]
