from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_update_script():
    script_path = Path(__file__).parents[3] / "scripts" / "run_moex_contract_economics_update.py"
    spec = importlib.util.spec_from_file_location("run_moex_contract_economics_update", script_path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_money_math_update_date_window_is_inclusive() -> None:
    module = _load_update_script()

    assert [
        item.isoformat()
        for item in module._date_window(  # type: ignore[attr-defined]
            trade_date="2026-06-10",
            date_from="2026-06-10",
            date_till="2026-06-12",
        )
    ] == ["2026-06-10", "2026-06-11", "2026-06-12"]


def test_money_math_update_exposes_moex_request_policy() -> None:
    module = _load_update_script()

    assert module._moex_client_kwargs(  # type: ignore[attr-defined]
        SimpleNamespace(
            moex_timeout_seconds=45.0,
            moex_max_retries=5,
            moex_retry_backoff_seconds=1.25,
            moex_retry_jitter_ratio=0.2,
        )
    ) == {
        "timeout_seconds": 45.0,
        "max_retries": 5,
        "retry_backoff_seconds": 1.25,
        "retry_jitter_ratio": 0.2,
    }


def test_money_math_update_rejects_invalid_moex_request_policy() -> None:
    module = _load_update_script()

    with pytest.raises(SystemExit, match="--moex-timeout-seconds must be > 0"):
        module._moex_client_kwargs(  # type: ignore[attr-defined]
            SimpleNamespace(
                moex_timeout_seconds=0,
                moex_max_retries=2,
                moex_retry_backoff_seconds=0.8,
                moex_retry_jitter_ratio=0.0,
            )
        )


def test_money_math_update_persists_moex_request_events(tmp_path: Path) -> None:
    module = _load_update_script()
    jsonl_path = tmp_path / "evidence" / "moex-request-log.jsonl"
    latest_path = tmp_path / "evidence" / "moex-request.latest.json"

    module._append_request_event(  # type: ignore[attr-defined]
        jsonl_path=jsonl_path,
        latest_path=latest_path,
        payload={
            "event": "moex_http",
            "status": "fail",
            "operation": "futures_contract_securities",
            "attempt": 6,
        },
    )

    lines = jsonl_path.read_text(encoding="utf-8").splitlines()
    latest = json.loads(latest_path.read_text(encoding="utf-8"))
    assert len(lines) == 1
    assert json.loads(lines[0])["status"] == "fail"
    assert latest["operation"] == "futures_contract_securities"
    assert latest["attempt"] == 6
    assert latest["emitted_at_utc"]


def test_money_math_update_rejects_multi_day_current_contract_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_update_script()
    external_root = Path(tempfile.gettempdir()) / "ta3000-money-math-script-guard"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run_moex_contract_economics_update.py",
            "--mode",
            "update",
            "--date-from",
            "2026-06-10",
            "--date-till",
            "2026-06-11",
            "--raw-economics-root",
            str(external_root / "raw" / "economics"),
            "--canonical-economics-root",
            str(external_root / "canonical" / "economics"),
            "--evidence-root",
            str(external_root / "evidence"),
        ],
    )

    with pytest.raises(SystemExit, match="current-snapshot endpoint"):
        module.main()


def test_money_math_update_filters_historical_contract_jsonl_by_trade_date() -> None:
    module = _load_update_script()
    payloads = [
        {"trade_date": "2026-06-10", "SECID": "BRM6", "ASSETCODE": "BR", "MATDATE": "2026-06-16"},
        {
            "trade_date": "2026-06-11",
            "SECID": "BRN6",
            "ASSETCODE": "BR",
            "MATDATE": "2026-07-16",
            "LASTTRADEDATE": "2026-07-14",
            "LASTDELDATE": "2026-07-15",
        },
    ]

    rows = []
    for trade_date in module._date_window(  # type: ignore[attr-defined]
        trade_date="2026-06-10",
        date_from="2026-06-10",
        date_till="2026-06-11",
    ):
        rows.extend(
            module._raw_contract_rows(  # type: ignore[attr-defined]
                payload_rows=module._payloads_for_trade_date(  # type: ignore[attr-defined]
                    payloads,
                    trade_date=trade_date,
                    source_label="contracts",
                    allow_undated_single_day=False,
                ),
                trade_date=trade_date,
                fetched_at_utc="2026-06-11T00:00:00Z",
            )
        )

    assert [(row["trade_date"], row["moex_secid"]) for row in rows] == [
        ("2026-06-10", "BRM6"),
        ("2026-06-11", "BRN6"),
    ]
    assert [(row["last_trade_date"], row["last_del_date"]) for row in rows] == [
        (None, None),
        ("2026-07-14", "2026-07-15"),
    ]
    assert json.loads(rows[0]["raw_payload_json"])["MATDATE"] == "2026-06-16"


def test_money_math_update_filters_historical_fx_jsonl_by_trade_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_update_script()

    def _write_jsonl(path: Path, rows: list[dict[str, object]]) -> None:
        path.write_text(
            "\n".join(json.dumps(row, sort_keys=True) for row in rows) + "\n",
            encoding="utf-8",
        )

    contracts_jsonl = tmp_path / "contracts.jsonl"
    fx_jsonl = tmp_path / "fx.jsonl"
    limits_jsonl = tmp_path / "limits.jsonl"
    staticparams_jsonl = tmp_path / "staticparams.jsonl"
    _write_jsonl(
        contracts_jsonl,
        [
            {"trade_date": "2026-06-10", "SECID": "BRM6", "ASSETCODE": "BR"},
            {"trade_date": "2026-06-11", "SECID": "BRN6", "ASSETCODE": "BR"},
        ],
    )
    _write_jsonl(
        fx_jsonl,
        [
            {"tradedate": "2026-06-09", "secid": "USD/RUB", "clearing": "tc", "rate": 70.0},
            {"tradedate": "2026-06-10", "secid": "USD/RUB", "clearing": "tc", "rate": 71.0},
            {"tradedate": "2026-06-11", "secid": "USD/RUB", "clearing": "tc", "rate": 72.0},
            {"tradedate": "2026-06-12", "secid": "USD/RUB", "clearing": "tc", "rate": 73.0},
        ],
    )
    _write_jsonl(
        limits_jsonl,
        [
            {"trade_date": "2026-06-10", "assetcode": "BR", "mr1": 0.12},
            {"trade_date": "2026-06-11", "assetcode": "BR", "mr1": 0.13},
        ],
    )
    _write_jsonl(
        staticparams_jsonl,
        [
            {"trade_date": "2026-06-10", "assetcode": "BR", "radius_pct": 15.0},
            {"trade_date": "2026-06-11", "assetcode": "BR", "radius_pct": 16.0},
        ],
    )
    captured_rows: dict[str, list[dict[str, object]]] = {}

    def _fake_write_raw_table_for_mode(**kwargs: object) -> str:
        table_name = str(kwargs["table_name"])
        captured_rows[table_name] = list(kwargs["rows"])  # type: ignore[arg-type]
        return "captured"

    def _fake_spark_job(**_kwargs: object) -> dict[str, object]:
        return {"status": "PASS"}

    monkeypatch.setattr(module, "_write_raw_table_for_mode", _fake_write_raw_table_for_mode)
    monkeypatch.setattr(module, "run_moex_contract_economics_spark_job", _fake_spark_job)
    external_root = Path(tempfile.gettempdir()) / f"ta3000-money-math-fx-jsonl-{tmp_path.name}"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "run_moex_contract_economics_update.py",
            "--mode",
            "update",
            "--date-from",
            "2026-06-10",
            "--date-till",
            "2026-06-11",
            "--contracts-jsonl",
            str(contracts_jsonl),
            "--fx-jsonl",
            str(fx_jsonl),
            "--rms-source",
            "jsonl",
            "--rms-limits-jsonl",
            str(limits_jsonl),
            "--rms-staticparams-jsonl",
            str(staticparams_jsonl),
            "--raw-economics-root",
            str(external_root / "raw" / "economics"),
            "--canonical-economics-root",
            str(external_root / "canonical" / "economics"),
            "--evidence-root",
            str(external_root / "evidence"),
        ],
    )

    module.main()

    assert [row["trade_date"] for row in captured_rows["raw_moex_indicative_fx_rates"]] == [
        "2026-06-10",
        "2026-06-11",
    ]


@pytest.mark.parametrize(("pinned", "tamper"), [(False, False), (True, False), (True, True)])
def test_money_math_update_forwards_only_pinned_margin_states(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pinned: bool, tamper: bool
) -> None:
    import hashlib

    module = _load_update_script()
    captured: dict[str, object] = {}
    writes: list[str] = []
    monkeypatch.setattr(module, "MoexISSClient", lambda **_kwargs: SimpleNamespace())
    monkeypatch.setattr(module, "_read_jsonl", lambda _path: [{"trade_date": "2026-10-05"}])
    monkeypatch.setattr(module, "resolve_external_root", lambda value, **_kwargs: Path(value))
    for name in ("_raw_contract_rows", "_raw_fx_rows", "_risk_rows_from_jsonl"):
        monkeypatch.setattr(module, name, lambda **_kwargs: [])

    def capture_raw(**kwargs: object) -> str:
        writes.append(str(kwargs["table_name"]))
        if tamper and len(writes) == 1:
            packet.write_bytes(b"")
        return "captured"

    monkeypatch.setattr(module, "_write_raw_table_for_mode", capture_raw)

    def capture_runner(**kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {"status": "PASS"}

    arguments = [
        "run_moex_contract_economics_update.py",
        "--trade-date",
        "2026-10-05",
        "--contracts-jsonl",
        "contracts.jsonl",
        "--fx-jsonl",
        "fx.jsonl",
        "--rms-source",
        "jsonl",
        "--rms-limits-jsonl",
        "limits.jsonl",
        "--rms-staticparams-jsonl",
        "staticparams.jsonl",
        "--raw-economics-root",
        str(tmp_path / "raw"),
        "--canonical-economics-root",
        str(tmp_path / "canonical"),
        "--evidence-root",
        str(tmp_path / "evidence"),
    ]
    if pinned:
        packet = tmp_path / "states.jsonl"
        packet.write_text(
            '{"contract_id":"BRX6","economics_session_date":"2026-10-05",'
            '"effective_session_date":"2026-10-06","states":[]}',
            encoding="utf-8",
        )
        digest = hashlib.sha256(packet.read_bytes()).hexdigest()
        arguments += ["--margin-states-path", str(packet), "--margin-states-sha256", digest]
    monkeypatch.setattr(sys, "argv", arguments)
    if tamper:
        # Keep the real Spark entry point. The file changed after CLI preflight.
        with pytest.raises(ValueError, match="margin states SHA-256 mismatch"):
            module.main()
        assert len(writes) == 4
        return

    monkeypatch.setattr(module, "run_moex_contract_economics_spark_job", capture_runner)
    module.main()

    assert len(writes) == 4
    assert "allow_calibrated_latest_margin" not in captured
    assert "margin_calibration_as_of_date" not in captured
    assert captured.get("margin_states_path") == (packet if pinned else None)
    assert captured.get("margin_states_sha256") == (digest if pinned else None)


@pytest.mark.parametrize(
    "arguments",
    [
        ["--allow-calibrated-latest-margin"],
        ["--margin-calibration-as-of-date", "2026-08-14"],
        ["--allow-calibrated-latest-margin", "--margin-calibration-as-of-date", "2026-08-14"],
        ["--margin-states-path", "events.jsonl"],
        ["--margin-states-sha256", "0" * 64],
        ["--margin-states-path", "events.jsonl", "--margin-states-sha256", "0" * 64],
    ],
)
def test_money_math_update_rejects_bad_pin_before_acquisition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    arguments: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    module = _load_update_script()

    def forbidden_acquisition(*args, **kwargs):
        pytest.fail("invalid margin configuration reached acquisition/write")

    (tmp_path / "events.jsonl").write_text("{}", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(module, "MoexISSClient", forbidden_acquisition)
    monkeypatch.setattr(module, "_write_raw_table_for_mode", forbidden_acquisition)
    monkeypatch.setattr(sys, "argv", ["run_moex_contract_economics_update.py", *arguments])
    with pytest.raises(SystemExit, match="2"):
        module.main()
    assert "margin" in capsys.readouterr().err.lower()


@pytest.mark.parametrize(
    "legacy",
    [
        {"allow_calibrated_latest_margin": True},
        {"margin_calibration_as_of_date": "2026-08-14"},
        {"allow_calibrated_latest_margin": True, "margin_calibration_as_of_date": "2026-08-14"},
    ],
)
def test_economics_direct_run_rejects_deprecated_calibration_before_spark(tmp_path, legacy):
    from trading_advisor_3000.spark_jobs.moex_contract_economics_job import (
        run_moex_contract_economics_spark_job,
    )

    output = tmp_path / "canonical"
    with pytest.raises(ValueError, match="calibrat"):
        run_moex_contract_economics_spark_job(
            raw_contract_specs_path=tmp_path / "contracts",
            raw_fx_rates_path=tmp_path / "fx",
            raw_rms_limits_path=tmp_path / "limits",
            raw_rms_staticparams_path=tmp_path / "staticparams",
            output_dir=output,
            spark_session_factory=lambda *args: pytest.fail("legacy calibration reached Spark"),
            **legacy,
        )
    assert not output.exists()


@pytest.mark.parametrize(
    ("marker", "owned_family"),
    [
        ("canonical_contract_parameters.delta", "canonical"),
        ("accepted-production-baseline.json", "canonical"),
        (".production-cutover/plan.json", "canonical"),
        (".production-cutover/plan.json", "raw"),
        ("locked", "raw"),
    ],
)
def test_standalone_update_cannot_bypass_owned_canonical_migration(
    tmp_path, monkeypatch, marker, owned_family
):
    from contextlib import nullcontext

    module = _load_update_script()
    raw = tmp_path / "working/raw/economics"
    canonical = tmp_path / "output/canonical/economics"
    owned = canonical if owned_family == "canonical" else raw.parent.parent / "canonical/economics"
    if marker != "locked":
        target = owned / marker
        target.parent.mkdir(parents=True, exist_ok=True)
        target.touch()
    monkeypatch.setattr(
        module,
        "resolve_external_root",
        lambda value, **kw: (
            raw
            if kw["default_subdir"] == "raw/economics"
            else canonical
            if kw["default_subdir"] == "canonical/economics"
            else tmp_path / "evidence"
        ),
    )
    monkeypatch.setattr(
        module,
        "MoexISSClient",
        lambda **kw: pytest.fail("acquisition preceded canonical ownership refusal"),
    )
    monkeypatch.setattr(sys, "argv", ["tool", "--mode", "update"])
    with module.economics_writer_lock(owned) if marker == "locked" else nullcontext():
        with pytest.raises(
            ValueError if marker == "locked" else SystemExit,
            match="another economics writer" if marker == "locked" else "Dagster baseline updater",
        ):
            module.main()
    assert not (tmp_path / "evidence").exists()
    assert not raw.exists()
