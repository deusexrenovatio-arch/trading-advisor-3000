import hashlib
import json

import pytest

from trading_advisor_3000.product_plane.common.margin_policy import (
    evaluate_margin,
    load_margin_packets,
)
from trading_advisor_3000.product_plane.data_plane.moex.margin_states import compile_margin_states


def _receipt(**fields):
    payload = json.dumps(fields)
    return {
        "payload": payload,
        "sha256": hashlib.sha256(payload.encode()).hexdigest(),
        "effective_from": "2026-07-01T09:00:00+03:00",
        "effective_to": "2026-07-01T23:50:00+03:00",
        "published_at": "2026-07-01T08:53:00+03:00",
        "observed_at": "2026-07-01T08:58:00+03:00",
    }


def _row(kind="scenario"):
    scope = dict(contract_id="BRQ6", assetcode="BR")
    if kind == "official":
        sources = {
            "iss": _receipt(
                SECID="BRQ6",
                ASSETCODE="BR",
                BOARDID="RFUD",
                LASTTRADEDATE="2026-08-03",
                IMTIME="2026-07-01 09:00:06",
                INITIALMARGIN=13184.64,
            )
            | {
                "published_at": "2026-07-01T09:01:00+03:00",
                "observed_at": "2026-07-01T09:01:03+03:00",
            },
        }
    else:
        sources = {
            "spec": _receipt(
                **scope,
                maturity_rank=2,
                last_trade_date="2026-08-03",
                settle=73.84,
                min_step=0.01,
                step_price_rub=7.82696,
            ),
            "risk": _receipt(assetcode="BR", mr1=0.18, radius_pct=15, futshift=0.25),
            "spot": _receipt(**scope, normalized_spot=72.558757),
            "curve": _receipt(assetcode="BR", points=[dict(t=30, ir=0.11), dict(t=60, ir=0.01)]),
            "addon": _receipt(assetcode="BR", maturity_rank=2, addon_up=0.011, addon_down=0.011),
            "event": _receipt(**scope, mode="base"),
        }
    return dict(
        **scope,
        kind=kind,
        clearing_type="mc",
        economics_session_date="2026-06-30",
        effective_session_date="2026-07-01",
        sources=sources,
    )


def _compile(tmp_path, *rows):
    payload = "\n".join(json.dumps(row) for row in rows).encode()
    src, dst = tmp_path / "input.jsonl", tmp_path / "out.jsonl"
    src.write_bytes(payload)
    digest = compile_margin_states(src, hashlib.sha256(payload).hexdigest(), dst)
    assert hashlib.sha256(dst.read_bytes()).hexdigest() == digest
    return json.loads(dst.read_bytes())["states"]


def test_compiler_preserves_session_and_latest_observation(tmp_path):
    changed = _row()
    changed["sources"]["event"] = _receipt(
        assetcode="BR", contract_id="BRQ6", mode="first_down", ir_up=0.145
    ) | {
        "effective_from": "2026-07-01T13:00:00+03:00",
        "published_at": "2026-07-01T13:01:00+03:00",
        "observed_at": "2026-07-01T10:01:10Z",
    }
    states = _compile(tmp_path, _row(), _row("official"), changed)
    assert len({v["source_hash"] for v in states}) == 3
    base, official, update = states
    assert (base["ir_up"], base["ir_down"], base["center"]) == (0.1, 0.1, 73.84)
    assert base["addon_up"] == base["addon_down"] == 0.011
    assert official["initial_margin"] == 13184.64
    assert update["published_at"] == "2026-07-01T10:01:00+00:00"
    assert update["observed_at"] == "2026-07-01T10:01:10+00:00"
    assert update["effective_from"] == "2026-07-01T10:00:00+00:00"
    assert (update["ir_up"], update["ir_down"], update["center"]) == (0.145, 0.1, 72.21)
    assert update["mr_current"] == 0.2025


@pytest.mark.parametrize(
    "change",
    [
        lambda s: s.pop("addon"),
        lambda s: s["spec"].pop("published_at"),
        lambda s: s["spot"].update(payload="{}"),
        lambda s: s["curve"].update(observed_at="2026-07-02T03:00:00+03:00"),
        lambda s: s["risk"].update(published_at="2026-07-01 08:53:00"),
        lambda s: s.update(
            addon=_receipt(assetcode="BR", maturity_rank=1, addon_up=0, addon_down=0)
        ),
        lambda s: s.update(spot=_receipt(assetcode="RTS", contract_id="BRQ6", normalized_spot=12)),
        lambda s: s.update(curve=_receipt(assetcode="BR", points=[dict(t=30, ir=0.09)])),
        lambda s: s.update(curve=_receipt(assetcode="BR", points=[dict(t=33, ir=0.1, x=1)])),
        lambda s: _inject(s, "spec", clearing_type="tc"),
        lambda s: _inject(s, "risk", tradedate="2027-01-01"),
        lambda s: _inject(s, "addon", contract_id="BRZ7"),
        lambda s: _inject(s, "spot", updatetime="2027-01-01"),
    ],
)
def test_incomplete_or_misaligned_sources_fail_before_write(tmp_path, change):
    row = _row()
    change(row["sources"])
    with pytest.raises(ValueError):
        _compile(tmp_path, _row(), row)
    assert not (tmp_path / "out.jsonl").exists()


def _inject(sources, role, **extra):
    sources[role] = _receipt(**(json.loads(sources[role]["payload"]) | extra))


@pytest.mark.parametrize(
    "change",
    [
        {"SECID": "BRU6"},
        {"BOARDID": "FQBR"},
        {"LASTTRADEDATE": "2026-06-30"},
        {"IMTIME": "2026-07-02 09:00:00"},
        {"IMTIME": "2026-06-30 23:59:59"},
        {"IMTIME": "2026-07-01 09:20:00"},
        {"IMTIME": None},
        {"INITIALMARGIN": False},
    ],
)
def test_iss_scope_and_time(tmp_path, change):
    row = _row("official")
    raw = row["sources"]["iss"]
    raw.update(_receipt(**(json.loads(raw["payload"]) | change)))
    raw.update(published_at="2026-07-01T09:01:00+03:00", observed_at="2026-07-01T09:01:03+03:00")
    with pytest.raises(ValueError):
        _compile(tmp_path, row)


def test_packet_roundtrip_uses_issuance_time_and_explicit_withdrawal(tmp_path):
    withdraw = _row()
    withdraw.update(
        kind="withdraw",
        sources={
            "notice": _receipt(assetcode="BR", contract_id="BRQ6")
            | {
                "effective_from": "2026-07-01T10:00:00+03:00",
                "published_at": "2026-07-01T09:30:00+03:00",
                "observed_at": "2026-07-01T09:30:00+03:00",
            }
        },
    )
    _compile(tmp_path, _row(), _row("official"), withdraw)
    path = tmp_path / "out.jsonl"
    packets = load_margin_packets(path, hashlib.sha256(path.read_bytes()).hexdigest())
    record = _row()
    record.pop("sources")
    record.update(
        spec_known=True,
        risk_known=True,
        maturity_rank=2,
        expiration_date="2026-08-03",
        mr1=0.18,
        last_settle_price=73.84,
        min_step=0.01,
        step_price_rub=7.82696,
        radius_pct=15,
        effective_from_ts="2026-07-01T06:00:00Z",
        effective_to_ts="2026-07-01T20:50:00Z",
    )
    packet = packets["BRQ6", "2026-06-30", "2026-07-01"]
    early, late = evaluate_margin(record, packet)["margin_timeline"]
    assert early["quality"] == "scenario_no_k"
    assert early["amount"] == pytest.approx(13184.636, abs=0.001)
    assert early["end_us"] == late["start_us"] == 1782885663000000
    assert late["quality"] == "official_initial_margin" and late["amount"] == 13184.64
    assert late["end_us"] == 1782889200000000


def test_reject_stale_hash_no_clobber(tmp_path):
    _compile(tmp_path, _row())
    src, dst = tmp_path / "input.jsonl", tmp_path / "out.jsonl"
    pinned = dst.read_bytes()
    with pytest.raises(ValueError):
        compile_margin_states(src, "0" * 64, tmp_path / "wrong.jsonl")
    with pytest.raises(FileExistsError):
        compile_margin_states(src, hashlib.sha256(src.read_bytes()).hexdigest(), dst)
    assert dst.read_bytes() == pinned


def test_reported_center_and_explicit_zero_addon(tmp_path):
    row = _row()
    row["sources"].update(
        event=_receipt(
            assetcode="BR",
            contract_id="BRQ6",
            mode="current",
            center=72.42,
            mr_current=0.21,
            ir_down=0.28,
        ),
        addon=_receipt(assetcode="BR", maturity_rank=2, addon_up=0, addon_down=0),
    )
    (state,) = _compile(tmp_path, row)
    assert (state["center"], state["ir_down"], state["mr_current"]) == (72.42, 0.28, 0.21)
    assert state["addon_up"] == state["addon_down"] == 0
