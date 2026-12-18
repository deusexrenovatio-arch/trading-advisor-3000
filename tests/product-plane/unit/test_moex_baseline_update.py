from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    delta_table_version,
    read_delta_table_rows,
    write_delta_table_rows,
)
from trading_advisor_3000.product_plane.data_plane.moex import baseline_update as baseline_module
from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
    moex_economics_store_contract,
)
from trading_advisor_3000.product_plane.data_plane.moex.foundation import (
    RAW_COLUMNS,
    DiscoveryRecord,
    MappingRecord,
    UniverseSymbol,
    ingest_moex_baseline_window,
    ingest_moex_bootstrap_window,
)
from trading_advisor_3000.product_plane.data_plane.moex.historical_canonical_route import (
    CANONICAL_BAR_COLUMNS,
    CANONICAL_MERGE_SCOPED_DELETE_INSERT,
    PROVENANCE_COLUMNS,
)
from trading_advisor_3000.product_plane.data_plane.moex.historical_route_contracts import (
    build_parity_manifest_v1,
    changed_windows_hash_sha256,
)
from trading_advisor_3000.product_plane.data_plane.moex.iss_client import MoexCandle
from trading_advisor_3000.product_plane.data_plane.schemas import (
    historical_data_delta_schema_manifest,
)


def test_baseline_update_timeframes_accepts_comma_delimited_string() -> None:
    assert baseline_module._baseline_update_timeframes("5m,15m,1d") == {"5m", "15m", "1d"}
    with pytest.raises(ValueError, match="unsupported baseline update timeframes: 1"):
        baseline_module._baseline_update_timeframes("1d,1")


def _write_empty_baseline(tmp_path: Path) -> tuple[Path, Path, Path]:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    canonical_bars_path = (
        tmp_path / "canonical" / "moex" / "baseline-4y-current" / "canonical_bars.delta"
    )
    canonical_provenance_path = (
        tmp_path / "canonical" / "moex" / "baseline-4y-current" / "canonical_bar_provenance.delta"
    )
    write_delta_table_rows(table_path=raw_table_path, rows=[], columns=RAW_COLUMNS)
    write_delta_table_rows(table_path=canonical_bars_path, rows=[], columns=CANONICAL_BAR_COLUMNS)
    write_delta_table_rows(
        table_path=canonical_provenance_path, rows=[], columns=PROVENANCE_COLUMNS
    )
    # Existing mocked canonical jobs still need physical output references for CAS.
    manifest = historical_data_delta_schema_manifest()
    for name in (
        "canonical_session_intervals",
        "canonical_closed_session_dates",
        "canonical_session_calendar",
        "canonical_roll_map",
    ):
        write_delta_table_rows(
            table_path=canonical_bars_path.parent / f"{name}.delta",
            rows=[],
            columns=dict(manifest[name]["columns"]),
        )
    return raw_table_path, canonical_bars_path, canonical_provenance_path


def _contract_economics_row(
    contract_id: str,
    *,
    economics_session_date: str = "2026-07-10",
    effective_session_date: str = "2026-07-11",
    effective_from_ts: str = "2026-07-11T06:00:00Z",
    effective_to_ts: str | None = "2026-07-13T06:00:00Z",
    fx_rate_to_rub: float = 1.0,
) -> dict[str, object]:
    close = effective_session_date + "T20:50:00.000001Z"
    return {
        "contract_id": contract_id,
        "instrument_id": f"FUT_{contract_id}",
        "moex_secid": contract_id,
        "assetcode": contract_id[:2],
        "economics_session_date": economics_session_date,
        "effective_session_date": effective_session_date,
        "clearing_type": "mc",
        "effective_from_ts": effective_from_ts,
        "effective_to_ts": effective_to_ts,
        "min_step": 1.0,
        "lot_volume": 1.0,
        "quote_currency": "RUB",
        "fx_rate_to_rub": fx_rate_to_rub,
        "tick_value_currency": 1.0,
        "step_price_rub": 1.0,
        "official_step_price": 1.0,
        "official_initial_margin": 1_000.0,
        "expiration_date": "2026-07-17",
        "source_flags_json": json.dumps(
            dict.fromkeys(
                ("contract_available_ts", "fx_available_ts", "risk_available_from_ts"),
                economics_session_date + "T18:00:00Z",
            )
            | {
                "effective_session_source": "canonical_session_calendar",
                "margin_session_end": close,
                "margin_timeline": [
                    {
                        "start_us": int(
                            datetime.fromisoformat(effective_from_ts).timestamp() * 1_000_000
                        ),
                        "end_us": int(datetime.fromisoformat(close).timestamp() * 1_000_000),
                        "amount": 1_000.0,
                        "quality": "official_initial_margin",
                        "source_hash": "a" * 64,
                    }
                ],
            }
        ),
        "maturity_rank": 1,
        "radius_source": "source",
        "margin_required_no_buffer": 1_000.0,
        "source_document_hashes_json": json.dumps({"margin_states": "b" * 64}),
        "last_settle_price": 100.0,
        "mr1": 0.1,
        "radius_pct": 15.0,
        "margin_required_estimate": 1_000.0,
        "model_quality": "official_initial_margin",
        "model_version": MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
        "buffer_policy_version": MOEX_MARGIN_BUFFER_POLICY_VERSION,
        "created_at": "2026-07-10T23:10:24Z",
    }


def _write_contract_economics_table(
    table_path: Path,
    *,
    contract_ids: tuple[str, ...],
    economics_session_date: str = "2026-07-10",
    effective_session_date: str = "2026-07-11",
    effective_from_ts: str = "2026-07-11T06:00:00Z",
    effective_to_ts: str | None = "2026-07-13T06:00:00Z",
    invalid_contract_id: str | None = None,
    additional_rows: tuple[dict[str, object], ...] = (),
) -> None:
    rows = [
        _contract_economics_row(
            contract_id,
            economics_session_date=economics_session_date,
            effective_session_date=effective_session_date,
            effective_from_ts=effective_from_ts,
            effective_to_ts=effective_to_ts,
            fx_rate_to_rub=0.0 if contract_id == invalid_contract_id else 1.0,
        )
        for contract_id in contract_ids
    ]
    rows.extend(additional_rows)
    write_delta_table_rows(
        table_path=table_path,
        rows=rows,
        columns=moex_economics_store_contract()["canonical_contract_economics"]["columns"],
    )


def _patch_common_inputs(
    monkeypatch: pytest.MonkeyPatch, changed_windows: list[dict[str, object]]
) -> None:
    universe = [
        UniverseSymbol(
            internal_id="FUT_BR",
            asset_class="futures",
            asset_group="energy",
            status="active",
            finam_symbol="BR",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRM6",
            moex_asset_codes=("BR",),
        )
    ]
    mappings = [
        MappingRecord(
            internal_id="FUT_BR",
            finam_symbol="BR",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRM6",
            asset_class="futures",
            asset_group="energy",
            mapping_version=1,
            is_active=True,
            activated_at_utc="2026-01-01T00:00:00Z",
            deactivated_at_utc=None,
            change_reason="test",
        )
    ]
    monkeypatch.setattr(baseline_module, "load_universe", lambda _path: universe)
    monkeypatch.setattr(baseline_module, "load_mapping_registry", lambda _path: mappings)
    monkeypatch.setattr(baseline_module, "validate_mapping_registry", lambda _mappings: None)
    monkeypatch.setattr(
        baseline_module, "validate_universe_mapping_alignment", lambda _universe, _mappings: None
    )

    def _discover_current_coverage(**kwargs):
        ingest_till_utc = kwargs["ingest_till_utc"]
        source_by_target = {
            "1m": (1, "1m"),
            "5m": (1, "1m"),
            "15m": (1, "1m"),
            "1h": (60, "1h"),
            "4h": (60, "1h"),
            "1d": (24, "1d"),
            "1w": (7, "1w"),
        }
        target_timeframes_by_interval: dict[int, list[str]] = {}
        source_labels: dict[int, str] = {}
        for target_timeframe in sorted(kwargs["timeframes"]):
            source_interval, source_label = source_by_target[target_timeframe]
            target_timeframes_by_interval.setdefault(source_interval, []).append(target_timeframe)
            source_labels[source_interval] = source_label
        return [
            DiscoveryRecord(
                internal_id="FUT_BR",
                finam_symbol="BRM6@MOEX",
                moex_engine="futures",
                moex_market="forts",
                moex_board="RFUD",
                moex_secid="BRM6",
                asset_group="energy",
                requested_target_timeframes=",".join(target_timeframes),
                source_interval=source_interval,
                source_timeframe=source_labels[source_interval],
                coverage_begin_utc="2026-01-01T00:00:00Z",
                coverage_end_utc=ingest_till_utc,
                discovered_at_utc=kwargs["discovered_at_utc"],
                discovery_url="https://iss.moex.com/BRM6/candleborders.json",
            )
            for source_interval, target_timeframes in sorted(target_timeframes_by_interval.items())
        ]

    monkeypatch.setattr(baseline_module, "discover_coverage", _discover_current_coverage)
    monkeypatch.setattr(
        baseline_module,
        "ingest_moex_baseline_window",
        lambda **kwargs: {
            "contract_version": "raw_ingest_run_report.v2",
            "run_id": kwargs["run_id"],
            "status": "PASS" if changed_windows else "PASS-NOOP",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": 12,
            "incremental_rows": sum(int(item["incremental_rows"]) for item in changed_windows),
            "deduplicated_rows": 0,
            "stale_rows": 0,
            "watermark_by_key": {},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": changed_windows,
            "changed_windows_hash_sha256": changed_windows_hash_sha256(changed_windows),
        },
    )
    monkeypatch.setattr(
        baseline_module,
        "materialize_reconstructed_session_schedule_for_changed_windows",
        lambda **kwargs: {
            "status": "PASS" if kwargs["changed_windows"] else "PASS-NOOP",
            "mode": "static_reconstructed",
            "raw_schedule_path": kwargs["raw_schedule_path"].as_posix(),
            "canonical_session_intervals_path": kwargs[
                "canonical_session_intervals_path"
            ].as_posix(),
            "raw_schedule_rows": len(kwargs["changed_windows"]),
            "canonical_session_interval_rows": len(kwargs["changed_windows"]),
        },
        raising=False,
    )


def test_baseline_raw_report_for_canonical_rehashes_merged_changed_windows() -> None:
    pending_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1d",
            "source_interval": 24,
            "moex_secid": "BRN6",
            "window_start_utc": "2026-06-10T21:00:00Z",
            "window_end_utc": "2026-06-11T21:00:00Z",
            "incremental_rows": 1,
        }
    ]
    current_windows = [
        {
            "internal_id": "FUT_WHEAT",
            "source_timeframe": "1d",
            "source_interval": 24,
            "moex_secid": "W4U6",
            "window_start_utc": "2026-06-11T21:00:00Z",
            "window_end_utc": "2026-06-12T21:00:00Z",
            "incremental_rows": 1,
        }
    ]
    raw_report = {
        "status": "PASS-NOOP",
        "changed_windows": [],
        "changed_windows_hash_sha256": changed_windows_hash_sha256([]),
    }

    merged = baseline_module._merge_changed_windows(
        pending=pending_windows, current=current_windows
    )
    canonical_report = baseline_module._baseline_raw_report_for_canonical(
        raw_report=raw_report,
        merged_changed_windows=merged,
    )

    assert canonical_report["status"] == "PASS"
    assert canonical_report["changed_windows"] == merged
    assert canonical_report["changed_windows_hash_sha256"] == changed_windows_hash_sha256(merged)
    assert (
        canonical_report["changed_windows_hash_sha256"] != raw_report["changed_windows_hash_sha256"]
    )


@pytest.mark.parametrize("explicit_closed", [False, True])
def test_baseline_update_writes_to_stable_paths_and_scoped_canonical_refresh(
    tmp_path: Path,
    explicit_closed: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    closed = (
        tmp_path / "selected_closed.delta"
        if explicit_closed
        else canonical_bars_path.parent / "canonical_closed_session_dates.delta"
    )
    if explicit_closed:
        write_delta_table_rows(
            table_path=closed,
            rows=[],
            columns=historical_data_delta_schema_manifest()["canonical_closed_session_dates"][
                "columns"
            ],
        )
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    captured: dict[str, object] = {}
    stage_order: list[str] = []

    def _fake_session_schedule(**kwargs):
        stage_order.append("session_schedule")
        captured["session_schedule"] = kwargs
        return {
            "status": "PASS",
            "mode": "static_reconstructed",
            "raw_schedule_path": kwargs["raw_schedule_path"].as_posix(),
            "canonical_session_intervals_path": kwargs[
                "canonical_session_intervals_path"
            ].as_posix(),
            "raw_schedule_rows": 1,
            "canonical_session_interval_rows": 1,
        }

    def _fake_canonical(**kwargs):
        stage_order.append("canonical")
        captured.update(kwargs)
        return {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 12,
            "scoped_canonical_rows": 4,
            "canonical_rows": 4,
            "mutation_applied": True,
        }

    monkeypatch.setattr(
        baseline_module,
        "materialize_reconstructed_session_schedule_for_changed_windows",
        _fake_session_schedule,
    )
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _fake_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        canonical_closed_session_dates_path=closed if explicit_closed else None,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-daily",
        timeframes={"5m", "15m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )

    assert report["status"] == "PASS"
    assert captured["canonical_closed_session_dates_path"] == closed
    assert captured["session_schedule"]["canonical_closed_session_dates_path"] == closed
    assert report["canonical_closed_session_dates_path"] == closed.as_posix()
    assert report["windowed_input_references"][closed.stem]["table_path"] == closed.as_posix()
    assert stage_order == ["session_schedule", "canonical"]
    assert captured["raw_table_path"] == raw_table_path
    assert captured["canonical_bars_path"] == canonical_bars_path
    assert captured["canonical_provenance_path"] == canonical_provenance_path
    assert (
        captured["canonical_session_calendar_path"]
        == canonical_bars_path.parent / "canonical_session_calendar.delta"
    )
    assert (
        captured["canonical_session_intervals_path"]
        == canonical_bars_path.parent / "canonical_session_intervals.delta"
    )
    assert (
        captured["canonical_roll_map_path"]
        == canonical_bars_path.parent / "canonical_roll_map.delta"
    )
    assert captured["canonical_merge_strategy"] == CANONICAL_MERGE_SCOPED_DELETE_INSERT
    assert captured["max_changed_window_days"] == 10
    assert captured["target_timeframes"] == {"5m", "15m"}
    assert (
        report["canonical_session_calendar_path"]
        == (canonical_bars_path.parent / "canonical_session_calendar.delta").as_posix()
    )
    assert report["session_schedule_mode"] == "auto_reconstructed"
    assert report["session_schedule_required"] is True
    assert (
        report["canonical_session_intervals_path"]
        == (canonical_bars_path.parent / "canonical_session_intervals.delta").as_posix()
    )
    assert (
        report["raw_session_schedule_path"]
        == (raw_table_path.parent / "raw_moex_session_schedule.delta").as_posix()
    )
    assert (
        report["artifact_paths"]["session_schedule_report"]
        == (tmp_path / "evidence" / "baseline-daily" / "session-schedule-report.json").as_posix()
    )
    assert report["artifact_paths"]["official_session_schedule_report"] == ""
    assert (
        captured["session_schedule"]["changed_windows"]
        == captured["raw_ingest_run_report"]["changed_windows"]
    )
    assert (
        report["canonical_roll_map_path"]
        == (canonical_bars_path.parent / "canonical_roll_map.delta").as_posix()
    )
    assert report["effective_changed_windows"] == 1
    cf_catch_up = report["cf_catch_up"]
    assert cf_catch_up["status"] == "READY"
    assert cf_catch_up["overlap_minutes"] == 180
    assert cf_catch_up["target_timeframes"] == ["15m", "1h", "4h", "1d"]
    assert len(cf_catch_up["windows"]) == 4
    cf_15m_window = next(
        window for window in cf_catch_up["windows"] if window["timeframe"] == "15m"
    )
    assert cf_15m_window["instrument_id"] == "FUT_BR"
    assert cf_15m_window["start_ts"] == "2026-04-20T21:00:00Z"
    assert cf_15m_window["end_ts"] == "2026-04-22T00:00:00Z"
    assert cf_15m_window["source_window_start_utc"] == "2026-04-21T00:00:00Z"
    assert cf_15m_window["source_window_end_utc"] == "2026-04-22T00:00:00Z"
    assert cf_15m_window["source_changed_window_count"] == 1
    assert cf_15m_window["window_hash_sha256"]
    assert report["runtime_boundary"] == {
        "orchestrator": "dagster",
        "hot_table_runtime": "spark_delta_raw_tail+spark_delta_canonical",
        "python_role": "source_adapter_config_and_evidence",
    }
    assert not (tmp_path / "evidence" / "pending-changed-windows.json").exists()


def test_baseline_update_can_refresh_money_math_side_tables_before_canonical_route(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1d",
            "source_interval": 24,
            "moex_secid": "BRN6",
            "window_start_utc": "2026-06-11T00:00:00Z",
            "window_end_utc": "2026-06-12T00:00:00Z",
            "incremental_rows": 2,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    stage_order: list[str] = []

    def _fake_economics(**kwargs):
        stage_order.append("economics")
        assert kwargs["raw_economics_root"] == tmp_path / "raw" / "economics"
        assert kwargs["canonical_economics_root"] == tmp_path / "canonical" / "economics"
        assert kwargs["changed_windows"] == changed_windows
        return {
            "status": "PASS",
            "mode": "baseline_update_economics_refresh",
            "row_counts": {
                "canonical_fx_rates": 2,
                "canonical_asset_risk_parameters": 1,
                "canonical_contract_economics": 1,
            },
            "missing_economics_rows": 0,
            "defaulted_radius_rows": 1,
            "official_margin_dominates_rows": 1,
            "formula_margin_dominates_rows": 0,
            "affected_downstream_partitions": [{"instrument_id": "FUT_BR", "timeframe": "1d"}],
        }

    def _fake_canonical(**_kwargs):
        stage_order.append("canonical")
        return {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 2,
            "scoped_canonical_rows": 2,
            "canonical_rows": 2,
            "mutation_applied": True,
        }

    monkeypatch.setattr(baseline_module, "refresh_moex_contract_economics", _fake_economics)
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _fake_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-money-math",
        timeframes={"1d"},
        ingest_till_utc="2026-06-12T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
        economics_mode="refresh",
        raw_economics_root=tmp_path / "raw" / "economics",
        canonical_economics_root=tmp_path / "canonical" / "economics",
    )

    assert stage_order == ["economics", "canonical"]
    assert report["economics_refresh"]["status"] == "PASS"
    assert report["economics_refresh"]["row_counts"]["canonical_contract_economics"] == 1
    assert report["economics_refresh"]["defaulted_radius_rows"] == 1
    assert (
        report["artifact_paths"]["moex_request_log"]
        == (tmp_path / "evidence" / "baseline-money-math" / "moex-request-log.jsonl").as_posix()
    )
    assert (
        report["artifact_paths"]["moex_request_latest"]
        == (tmp_path / "evidence" / "baseline-money-math" / "moex-request.latest.json").as_posix()
    )


@pytest.mark.parametrize(
    ("economics_history_refresh", "canonical_route"), [(False, False), (True, False), (True, True)]
)
@pytest.mark.parametrize("target_session_date", ["2026-07-11", "2026-07-12"])
def test_baseline_update_reuses_covered_published_economics_when_source_is_temporarily_empty(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target_session_date: str,
    economics_history_refresh: bool,
    canonical_route: bool,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1d",
            "source_interval": 24,
            "moex_secid": "BRM6",
            "window_start_utc": "2026-07-10T00:00:00Z",
            "window_end_utc": "2026-07-10T21:00:00Z",
            "incremental_rows": 1,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    canonical_economics_root = tmp_path / "canonical" / "economics"
    economics_table_path = canonical_economics_root / "canonical_contract_economics.delta"
    older_invalid_rows = (
        (
            _contract_economics_row(
                "BRM6",
                economics_session_date="2026-07-09",
                effective_session_date="2026-07-10",
                effective_from_ts="2026-07-10T06:00:00Z",
                effective_to_ts="2026-07-11T12:00:00Z",
                fx_rate_to_rub=0.0,
            ),
        )
        if target_session_date == "2026-07-11"
        else ()
    )
    _write_contract_economics_table(
        economics_table_path,
        contract_ids=("BRM6",),
        effective_session_date=target_session_date,
        effective_from_ts=f"{target_session_date}T06:00:00Z",
        additional_rows=older_invalid_rows,
    )
    version_before = delta_table_version(economics_table_path)
    stage_order: list[str] = []
    oi_path = tmp_path / "raw" / "daily_oi.delta"
    write_delta_table_rows(table_path=oi_path, rows=[{"count": 1}], columns={"count": "long"})
    write_delta_table_rows(table_path=oi_path, rows=[{"count": 2}], columns={"count": "long"})
    renewed_oi = baseline_module.capture_table(oi_path)
    prepared_path = (
        canonical_economics_root / "canonical_contract_parameters.delta"
        if canonical_route
        else tmp_path / "prepared" / "raw_moex_contract_securities.delta"
    )
    write_delta_table_rows(table_path=prepared_path, rows=[{"count": 1}], columns={"count": "long"})
    if canonical_route:
        from trading_advisor_3000.product_plane.common.data_snapshots import (
            create_snapshot,
            publish_snapshot,
            save_snapshot,
        )

        previous_tables = {
            "canonical_contract_parameters": baseline_module.capture_table(prepared_path),
            "canonical_contract_economics": baseline_module.capture_table(economics_table_path),
        }
        previous = create_snapshot(
            tables=previous_tables,
            required_tables=list(previous_tables),
            dataset_version="fixture",
            run_id="previous",
            code_version="fixture",
            quality_checks={"fixture": "PASS"},
        )
        snapshot_root = canonical_bars_path.parent / ".data_snapshots"
        publish_snapshot(
            snapshot_root, save_snapshot(snapshot_root, previous), expected_current_id=None
        )
        write_delta_table_rows(
            table_path=prepared_path, rows=[{"count": 2}], columns={"count": "long"}
        )
    prepared_reference = baseline_module.capture_table(prepared_path)
    renewal = {
        "tables": {
            "raw": baseline_module.capture_table(raw_table_path),
            "prepared": prepared_reference,
            "oi": renewed_oi,
        }
    }
    if economics_history_refresh:
        monkeypatch.setattr(
            baseline_module, "validate_contract_parameter_evidence", lambda *a: {"accepted": True}
        )

    def _source_unavailable(**_kwargs):
        stage_order.append("economics")
        error = baseline_module.EconomicsSourceUnavailable(
            target_session_date=target_session_date,
            required_contract_ids=("BRM6",),
            missing_sources=("indicative_fx", "rms_limits", "rms_staticparams"),
        )
        if economics_history_refresh:
            error.native_history_renewal = renewal
        raise error

    def _fake_canonical(**_kwargs):
        stage_order.append("canonical")
        if economics_history_refresh:
            assert _kwargs["daily_open_interest_version"] == renewed_oi["delta_version"]
        return {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 1,
            "scoped_canonical_rows": 1,
            "canonical_rows": 1,
            "mutation_applied": True,
        }

    monkeypatch.setattr(
        baseline_module,
        "refresh_moex_contract_economics",
        _source_unavailable,
    )
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _fake_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=tmp_path / "evidence",
        run_id=f"baseline-weekend-economics-reuse-{target_session_date}",
        timeframes={"1d"},
        ingest_till_utc="2026-07-10T21:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
        economics_mode="refresh",
        raw_economics_root=tmp_path / "raw" / "economics",
        canonical_economics_root=canonical_economics_root,
        economics_history_refresh=economics_history_refresh,
        daily_open_interest_path=oi_path if economics_history_refresh else None,
        daily_open_interest_version=0 if economics_history_refresh else None,
        economics_source_paths={"raw_contract_specs_path": prepared_path}
        if economics_history_refresh
        else None,
    )

    assert stage_order == ["economics", "canonical"]
    if economics_history_refresh:
        assert report["economics_refresh"]["native_history_renewal"] == renewal
        assert (
            report["economics_refresh"]["snapshot_inputs"][
                "canonical_contract_parameters"
                if canonical_route
                else "prepared_raw_moex_contract_securities"
            ]
            == prepared_reference
        )
        published = baseline_module.current_snapshot(canonical_bars_path.parent / ".data_snapshots")
        assert (
            published["tables"][
                "canonical_contract_parameters"
                if canonical_route
                else "prepared_raw_moex_contract_securities"
            ]
            == prepared_reference
        )
    assert report["status"] == "PASS"
    assert report["economics_refresh"]["status"] == "PASS-NOOP"
    assert report["economics_refresh"]["refresh_status"] == "DEFERRED"
    assert report["economics_refresh"]["skipped_reason"] == "published_economics_covers_target"
    assert report["economics_refresh"]["published_coverage"]["covered_contracts"] == 1
    assert (
        report["economics_refresh"]["published_coverage"]["target_session_date"]
        == target_session_date
    )
    assert report["economics_refresh"]["published_coverage"]["effective_session_dates"] == [
        target_session_date
    ]
    assert report["economics_refresh"]["published_coverage"]["economics_session_dates"] == [
        "2026-07-10"
    ]
    assert report["economics_refresh"]["published_coverage"]["delta_version"] == version_before
    assert delta_table_version(economics_table_path) == version_before
    assert not (tmp_path / "evidence" / "pending-changed-windows.json").exists()


@pytest.mark.parametrize(
    (
        "required_contract_ids",
        "invalid_contract_id",
        "expected_missing_contract_ids",
        "expected_invalid_contracts",
        "error_match",
        "target_session_date",
        "effective_to_ts",
    ),
    [
        (("BRM6", "SiU6"), None, ["SiU6"], {}, "SiU6", "2026-07-11", "2026-07-13T06:00:00Z"),
        (
            ("BRM6",),
            "BRM6",
            [],
            {"BRM6": ["fx_rate_to_rub"]},
            "BRM6",
            "2026-07-11",
            "2026-07-13T06:00:00Z",
        ),
        (
            ("BRM6",),
            None,
            ["BRM6"],
            {},
            "BRM6",
            "2026-07-12",
            "2026-07-12T12:00:00Z",
        ),
    ],
)
def test_baseline_update_fails_closed_when_published_economics_coverage_is_incomplete_or_invalid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    required_contract_ids: tuple[str, ...],
    invalid_contract_id: str | None,
    expected_missing_contract_ids: list[str],
    expected_invalid_contracts: dict[str, list[str]],
    error_match: str,
    target_session_date: str,
    effective_to_ts: str | None,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1d",
            "source_interval": 24,
            "moex_secid": "BRM6",
            "window_start_utc": "2026-07-10T00:00:00Z",
            "window_end_utc": "2026-07-10T21:00:00Z",
            "incremental_rows": 1,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    canonical_economics_root = tmp_path / "canonical" / "economics"
    economics_table_path = canonical_economics_root / "canonical_contract_economics.delta"
    _write_contract_economics_table(
        economics_table_path,
        contract_ids=("BRM6",),
        invalid_contract_id=invalid_contract_id,
        effective_to_ts=effective_to_ts,
    )
    version_before = delta_table_version(economics_table_path)

    def _source_unavailable(**_kwargs):
        raise baseline_module.EconomicsSourceUnavailable(
            target_session_date=target_session_date,
            required_contract_ids=required_contract_ids,
            missing_sources=("indicative_fx",),
        )

    def _unexpected_canonical(**_kwargs):
        raise AssertionError("canonical route must not run after economics coverage failure")

    monkeypatch.setattr(
        baseline_module,
        "refresh_moex_contract_economics",
        _source_unavailable,
    )
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _unexpected_canonical)

    with pytest.raises(
        RuntimeError,
        match=f"published economics coverage failed.*{error_match}",
    ):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-weekend-economics-gap",
            timeframes={"1d"},
            ingest_till_utc="2026-07-10T21:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
            economics_mode="refresh",
            raw_economics_root=tmp_path / "raw" / "economics",
            canonical_economics_root=canonical_economics_root,
        )

    assert delta_table_version(economics_table_path) == version_before
    pending = json.loads(
        (tmp_path / "evidence" / "pending-changed-windows.json").read_text(encoding="utf-8")
    )
    assert pending["reason"] == "economics_refresh_failed"
    blocked_report = json.loads(
        (
            tmp_path
            / "evidence"
            / "baseline-weekend-economics-gap"
            / "economics-refresh"
            / "contract-economics-report.json"
        ).read_text(encoding="utf-8")
    )
    assert blocked_report["status"] == "BLOCKED"
    assert (
        blocked_report["published_coverage"]["missing_contract_ids"]
        == expected_missing_contract_ids
    )
    assert blocked_report["published_coverage"]["invalid_contracts"] == expected_invalid_contracts


@pytest.mark.parametrize(
    "dates", [{}, {"LASTTRADEDATE": "2026-07-13", "LASTDELDATE": "2026-07-14"}]
)
def test_contract_economics_refresh_writes_iss_raw_side_tables(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    dates: dict[str, str],
) -> None:
    class _Client:
        def fetch_futures_contract_securities(self) -> list[dict[str, object]]:
            return [
                {
                    "SECID": "BRN6",
                    "ASSETCODE": "BR",
                    "MINSTEP": 0.01,
                    "LOTVOLUME": 10,
                    "STEPPRICE": 7.19077,
                    "INITIALMARGIN": 17_721.61,
                    "LASTSETTLEPRICE": 93.99,
                    "MATDATE": "2026-07-15",
                    **dates,
                }
            ]

        def fetch_futures_indicative_rates(self, **_kwargs) -> list[dict[str, object]]:
            return [
                {
                    "tradedate": "2026-06-11",
                    "tradetime": "19:00:00",
                    "secid": "USD/RUB",
                    "rate": 71.9077,
                    "clearing": "mc",
                },
                {
                    "tradedate": "2026-06-11",
                    "tradetime": "19:00:00",
                    "secid": "USD/RUB",
                    "rate": 71.9077,
                    "clearing": "mc",
                },
            ]

        def fetch_futures_rms_limits(self, **_kwargs) -> list[dict[str, object]]:
            return [
                {
                    "tradedate": "2026-06-11",
                    "assetcode": "BR",
                    "mr1": 0.12,
                    "mr2": 0.0,
                    "mr3": 0.0,
                    "lk1": 0,
                    "lk2": 0,
                    "title": "Brent",
                    "group_title": "Oil",
                    "updatetime": "2026-06-11 19:00:00",
                }
            ]

        def fetch_futures_rms_staticparams(self, **_kwargs) -> list[dict[str, object]]:
            return [
                {
                    "tradedate": "2026-06-11",
                    "assetcode": "BR",
                    "radius": 15.0,
                    "updatetime": "2026-06-11 19:00:00",
                }
            ]

    import hashlib

    from trading_advisor_3000.dagster_defs import moex_historical_assets as assets

    packet = tmp_path / "states.jsonl"
    packet.write_text(
        '{"contract_id":"BRN6","economics_session_date":"2026-06-11",'
        '"effective_session_date":"2026-06-12","states":[]}',
        encoding="utf-8",
    )
    pin = hashlib.sha256(packet.read_bytes()).hexdigest()
    config = assets.build_moex_baseline_update_run_config(
        baseline_root=tmp_path,
        run_id="pinned-margin",
        margin_states_path=packet,
        margin_states_sha256=pin,
    )["ops"]["moex_baseline_update"]["config"]
    assert config["margin_states_path"] == packet.as_posix()
    assert config["margin_states_sha256"] == pin
    assert "allow_calibrated_latest_margin" not in config
    assert "margin_calibration_as_of_date" not in config

    def _fake_job(**kwargs):
        assert kwargs["margin_states_path"] == packet
        assert kwargs["margin_states_sha256"] == pin
        assert "allow_calibrated_latest_margin" not in kwargs
        assert "margin_calibration_as_of_date" not in kwargs
        contract_rows = read_delta_table_rows(kwargs["raw_contract_specs_path"], limit=10)
        fx_rows = read_delta_table_rows(kwargs["raw_fx_rates_path"], limit=10)
        limits_rows = read_delta_table_rows(kwargs["raw_rms_limits_path"], limit=10)
        static_rows = read_delta_table_rows(kwargs["raw_rms_staticparams_path"], limit=10)
        contract_dates = {str(row["trade_date"]) for row in contract_rows}
        assert contract_dates == {"2026-06-10", "2026-06-11"}
        current_contract = next(row for row in contract_rows if row["trade_date"] == "2026-06-11")
        assert current_contract["moex_secid"] == "BRN6"
        assert current_contract["last_trade_date"] == dates.get("LASTTRADEDATE")
        assert current_contract["last_del_date"] == dates.get("LASTDELDATE")
        assert json.loads(str(current_contract["raw_payload_json"]))["SECID"] == "BRN6"
        assert len(fx_rows) == 1
        assert fx_rows[0]["fx_pair"] == "USD/RUB"
        assert json.loads(str(fx_rows[0]["raw_payload_json"]))["secid"] == "USD/RUB"
        assert limits_rows[0]["assetcode"] == "BR"
        assert limits_rows[0]["mr1"] == pytest.approx(0.12)
        assert json.loads(str(limits_rows[0]["raw_payload_json"]))["assetcode"] == "BR"
        assert static_rows[0]["assetcode"] == "BR"
        assert static_rows[0]["radius_pct"] == pytest.approx(15.0)
        assert json.loads(str(static_rows[0]["raw_payload_json"]))["assetcode"] == "BR"
        return {
            "status": "PASS",
            "row_counts": {
                "canonical_fx_rates": 2,
                "canonical_asset_risk_parameters": 1,
                "canonical_contract_economics": 1,
            },
        }

    monkeypatch.setattr(
        "trading_advisor_3000.spark_jobs.moex_contract_economics_job.run_moex_contract_economics_spark_job",
        _fake_job,
    )

    raw_root = tmp_path / "raw" / "economics"
    write_delta_table_rows(
        table_path=raw_root / "raw_moex_contract_securities.delta",
        rows=[
            {
                "source_id": "moex_iss_forts_securities",
                "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
                "source_document_id": "BRM6-2026-06-10",
                "source_document_hash": "old-contract-hash",
                "fetched_at_utc": "2026-06-10T19:30:00Z",
                "engine": "futures",
                "market": "forts",
                "board": "RFUD",
                "moex_secid": "BRM6",
                "trade_date": "2026-06-10",
                "assetcode": "BR",
                "raw_payload_json": json.dumps({"SECID": "BRM6"}),
            }
        ],
        columns=baseline_module._economics_columns("raw_moex_contract_securities"),
    )

    report = baseline_module.refresh_moex_contract_economics(
        client=_Client(),
        universe=[],
        mappings=[],
        raw_economics_root=raw_root,
        canonical_economics_root=tmp_path / "canonical" / "economics",
        evidence_dir=tmp_path / "evidence",
        run_id="money-math-refresh",
        economics_calculation_options=assets._baseline_economics_options(config),
        ingest_till_utc="2026-06-11T19:30:00Z",
        changed_windows=[],
        refresh_window_days=7,
    )

    assert report["status"] == "PASS"
    assert report["raw_refresh"]["raw_written_rows"] == {
        "raw_moex_contract_securities": 1,
        "raw_moex_indicative_fx_rates": 1,
        "raw_moex_rms_limits": 1,
        "raw_moex_rms_staticparams": 1,
    }
    assert report["raw_refresh"]["raw_write_mode"] == "scoped_replace_by_trade_date"


def test_contract_economics_raw_refresh_refuses_partial_write_without_fx(
    tmp_path: Path,
) -> None:
    class _Client:
        def fetch_futures_contract_securities(self) -> list[dict[str, object]]:
            return [
                {
                    "SECID": "BRM6",
                    "ASSETCODE": "BR",
                    "SHORTNAME": "BR-6.26",
                    "MATDATE": "2026-06-15",
                    "MINSTEP": 0.01,
                    "LOTVOLUME": 10,
                    "STEPPRICE": 1,
                    "INITIALMARGIN": 1000,
                    "LASTSETTLEPRICE": 70,
                }
            ]

        def fetch_futures_indicative_rates(self, **_kwargs) -> list[dict[str, object]]:
            return []

        def fetch_futures_rms_limits(self, **_kwargs) -> list[dict[str, object]]:
            return [{"assetcode": "BR", "tradedate": "2026-06-19", "mr1": 0.1}]

        def fetch_futures_rms_staticparams(self, **_kwargs) -> list[dict[str, object]]:
            return [{"assetcode": "BR", "tradedate": "2026-06-19", "radius": 10}]

    raw_root = tmp_path / "raw" / "economics"

    with pytest.raises(
        baseline_module.EconomicsSourceUnavailable,
        match="no indicative FX rows",
    ) as exc_info:
        baseline_module._write_iss_economics_raw_tables(
            client=_Client(),
            raw_economics_root=raw_root,
            ingest_till_utc="2026-06-19T07:00:00Z",
        )

    assert exc_info.value.target_session_date == "2026-06-19"
    assert exc_info.value.required_contract_ids == ("BRM6",)
    assert exc_info.value.missing_sources == ("indicative_fx",)

    for table_name in (
        "raw_moex_contract_securities.delta",
        "raw_moex_indicative_fx_rates.delta",
        "raw_moex_rms_limits.delta",
        "raw_moex_rms_staticparams.delta",
    ):
        assert not (raw_root / table_name / "_delta_log").exists()


def test_contract_economics_raw_refresh_uses_payload_trade_date_for_weekend_run(
    tmp_path: Path,
) -> None:
    captured: dict[str, list[str]] = {"fx": [], "limits": [], "staticparams": []}

    class _Client:
        def fetch_futures_contract_securities(self) -> list[dict[str, object]]:
            return [
                {
                    "SECID": "BRM6",
                    "ASSETCODE": "BR",
                    "SHORTNAME": "BR-6.26",
                    "IMTIME": "2026-06-19 09:00:01",
                    "MATDATE": "2026-06-15",
                    "MINSTEP": 0.01,
                    "LOTVOLUME": 10,
                    "STEPPRICE": 1,
                    "INITIALMARGIN": 1000,
                    "LASTSETTLEPRICE": 70,
                }
            ]

        def fetch_futures_indicative_rates(self, **kwargs) -> list[dict[str, object]]:
            captured["fx"].append(str(kwargs["date_from"]))
            return [
                {
                    "tradedate": "2026-06-19",
                    "tradetime": "19:00:00",
                    "secid": "USD/RUB",
                    "rate": 78.5,
                    "clearing": "mc",
                }
            ]

        def fetch_futures_rms_limits(self, **kwargs) -> list[dict[str, object]]:
            captured["limits"].append(str(kwargs["trade_date"]))
            return [{"assetcode": "BR", "tradedate": "2026-06-19", "mr1": 0.1}]

        def fetch_futures_rms_staticparams(self, **kwargs) -> list[dict[str, object]]:
            captured["staticparams"].append(str(kwargs["trade_date"]))
            return [{"assetcode": "BR", "tradedate": "2026-06-19", "radius": 10}]

    raw_root = tmp_path / "raw" / "economics"

    report = baseline_module._write_iss_economics_raw_tables(
        client=_Client(),
        raw_economics_root=raw_root,
        ingest_till_utc="2026-06-21T07:00:00Z",
    )

    contract_rows = read_delta_table_rows(
        raw_root / "raw_moex_contract_securities.delta",
        limit=10,
    )
    assert {str(row["trade_date"]) for row in contract_rows} == {"2026-06-19"}
    assert report["economics_source_dates"] == ["2026-06-19"]
    assert captured == {
        "fx": ["2026-06-19"],
        "limits": ["2026-06-19"],
        "staticparams": ["2026-06-19"],
    }


def test_contract_economics_raw_refresh_uses_one_snapshot_date_for_contract_imtime(
    tmp_path: Path,
) -> None:
    captured: dict[str, list[str]] = {"fx": [], "limits": [], "staticparams": []}

    class _Client:
        def fetch_futures_contract_securities(self) -> list[dict[str, object]]:
            return [
                {
                    "SECID": "OLD6",
                    "ASSETCODE": "OLD",
                    "IMTIME": "2026-06-02 09:00:01",
                    "MATDATE": "2026-07-15",
                    "MINSTEP": 0.01,
                    "LOTVOLUME": 10,
                    "STEPPRICE": 1,
                    "INITIALMARGIN": 1000,
                    "LASTSETTLEPRICE": 70,
                },
                {
                    "SECID": "BRQ6",
                    "ASSETCODE": "BR",
                    "IMTIME": "2026-06-26 19:00:01",
                    "MATDATE": "2026-07-15",
                    "MINSTEP": 0.01,
                    "LOTVOLUME": 10,
                    "STEPPRICE": 1,
                    "INITIALMARGIN": 1000,
                    "LASTSETTLEPRICE": 70,
                },
            ]

        def fetch_futures_indicative_rates(self, **kwargs) -> list[dict[str, object]]:
            captured["fx"].append(str(kwargs["date_from"]))
            return [
                {
                    "tradedate": "2026-06-26",
                    "tradetime": "19:00:00",
                    "secid": "USD/RUB",
                    "rate": 78.5,
                    "clearing": "mc",
                }
            ]

        def fetch_futures_rms_limits(self, **kwargs) -> list[dict[str, object]]:
            captured["limits"].append(str(kwargs["trade_date"]))
            return [{"assetcode": "BR", "tradedate": "2026-06-26", "mr1": 0.1}]

        def fetch_futures_rms_staticparams(self, **kwargs) -> list[dict[str, object]]:
            captured["staticparams"].append(str(kwargs["trade_date"]))
            return [{"assetcode": "BR", "tradedate": "2026-06-26", "radius": 10}]

    raw_root = tmp_path / "raw" / "economics"

    report = baseline_module._write_iss_economics_raw_tables(
        client=_Client(),
        raw_economics_root=raw_root,
        ingest_till_utc="2026-06-26T23:00:00Z",
    )

    contract_rows = read_delta_table_rows(
        raw_root / "raw_moex_contract_securities.delta",
        limit=10,
    )
    assert {str(row["trade_date"]) for row in contract_rows} == {"2026-06-26"}
    assert report["economics_source_dates"] == ["2026-06-26"]
    assert captured == {
        "fx": ["2026-06-26"],
        "limits": ["2026-06-26"],
        "staticparams": ["2026-06-26"],
    }


def test_baseline_update_heartbeats_during_canonical_refresh(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    heartbeat_path = (
        tmp_path / "evidence" / "baseline-heartbeat" / "canonical-refresh-heartbeat.json"
    )

    def _fake_canonical(**_kwargs):
        payload = json.loads(heartbeat_path.read_text(encoding="utf-8"))
        assert payload["status"] == "RUNNING"
        assert payload["step"] == "canonical_refresh"
        assert payload["run_id"] == "baseline-heartbeat"
        return {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 12,
            "scoped_canonical_rows": 4,
            "canonical_rows": 4,
            "mutation_applied": True,
        }

    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _fake_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-heartbeat",
        timeframes={"5m", "15m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )

    assert report["status"] == "PASS"
    heartbeat_payload = json.loads(heartbeat_path.read_text(encoding="utf-8"))
    assert heartbeat_payload["status"] == "COMPLETED"
    assert heartbeat_payload["publish_decision"] == "publish"
    assert heartbeat_payload["completed_at_utc"]


def test_baseline_update_skips_canonical_when_raw_and_pending_are_noop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    _patch_common_inputs(monkeypatch, [])

    def _unexpected_canonical(**_kwargs):
        raise AssertionError("canonical route must not run when raw and pending are noop")

    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _unexpected_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-daily-noop",
        timeframes={"5m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )

    assert report["status"] == "PASS"
    assert report["source_rows"] == 12
    assert report["incremental_rows"] == 0
    assert report["current_changed_windows"] == 0
    assert report["effective_changed_windows"] == 0
    assert report["cf_catch_up"]["status"] == "NOOP"
    assert report["cf_catch_up"]["windows"] == []
    assert report["canonical_report"] == {
        "publish_protocol": {},
        "status": "PASS-NOOP",
        "publish_decision": "publish",
        "scoped_source_rows": 0,
        "scoped_canonical_rows": 0,
        "canonical_rows": 0,
        "sidecar_refresh": "skipped",
        "mutation_applied": False,
        "skipped_reason": "no_raw_or_pending_changed_windows",
    }
    assert report["artifact_paths"]["canonical_refresh_report"] == ""
    assert not (tmp_path / "evidence" / "pending-changed-windows.json").exists()
    assert not (tmp_path / "evidence" / "baseline-daily-noop" / "canonical-refresh").exists()


def test_baseline_update_persists_pending_windows_when_canonical_refresh_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)

    def _failing_canonical(**_kwargs):
        raise RuntimeError("spark failed")

    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _failing_canonical)

    with pytest.raises(RuntimeError, match="spark failed"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-daily-failed",
            timeframes={"5m"},
            ingest_till_utc="2026-04-22T00:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
        )

    pending_path = tmp_path / "evidence" / "pending-changed-windows.json"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["status"] == "PENDING"
    assert len(pending["changed_windows"]) == 1
    heartbeat_path = (
        tmp_path / "evidence" / "baseline-daily-failed" / "canonical-refresh-heartbeat.json"
    )
    heartbeat = json.loads(heartbeat_path.read_text(encoding="utf-8"))
    assert heartbeat["status"] == "FAILED"
    assert heartbeat["error_type"] == "RuntimeError"
    assert heartbeat["completed_at_utc"]


def test_baseline_update_persists_pending_windows_when_session_schedule_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)

    def _failing_session_schedule(**_kwargs):
        raise RuntimeError("session schedule failed")

    def _unexpected_canonical(**_kwargs):
        raise AssertionError("canonical route must not run after session schedule failure")

    monkeypatch.setattr(
        baseline_module,
        "materialize_reconstructed_session_schedule_for_changed_windows",
        _failing_session_schedule,
    )
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _unexpected_canonical)

    with pytest.raises(RuntimeError, match="session schedule failed"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-session-schedule-failed",
            timeframes={"5m"},
            ingest_till_utc="2026-04-22T00:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
        )

    pending_path = tmp_path / "evidence" / "pending-changed-windows.json"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert pending["status"] == "PENDING"
    assert pending["reason"] == "session_schedule_refresh_failed"
    assert pending["changed_windows"] == changed_windows
    assert not (
        tmp_path / "evidence" / "baseline-session-schedule-failed" / "canonical-refresh"
    ).exists()


@pytest.mark.parametrize("pinned", [False, True])
def test_baseline_update_persists_pending_windows_when_economics_refresh_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    pinned: bool,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    changed_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    _patch_common_inputs(monkeypatch, changed_windows)
    stage_order: list[str] = []

    def _failing_economics(**kwargs):
        stage_order.append("economics")
        assert kwargs["changed_windows"] == changed_windows
        if pinned:
            raise baseline_module.EconomicsSourceUnavailable(
                target_session_date="2026-04-22",
                required_contract_ids=("BRM6",),
                missing_sources=("indicative_fx",),
            )
        raise RuntimeError("economics inputs missing")

    def _unexpected_canonical(**_kwargs):
        raise AssertionError("canonical route must not run after economics refresh failure")

    monkeypatch.setattr(baseline_module, "refresh_moex_contract_economics", _failing_economics)
    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _unexpected_canonical)

    options = {}
    if pinned:
        import hashlib

        packet = tmp_path / "states.jsonl"
        packet.write_text(
            '{"contract_id":"BRM6","economics_session_date":"2026-04-21",'
            '"effective_session_date":"2026-04-22","states":[]}',
            encoding="utf-8",
        )
        options = {
            "margin_states_path": packet,
            "margin_states_sha256": hashlib.sha256(packet.read_bytes()).hexdigest(),
        }
        monkeypatch.setattr(
            baseline_module,
            "reuse_published_economics_after_source_unavailable",
            lambda **_: pytest.fail("unverified old packet was reused"),
        )
    with pytest.raises(
        RuntimeError, match="indicative FX" if pinned else "economics inputs missing"
    ):
        baseline_module.run_moex_baseline_update(
            economics_calculation_options=options,
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-economics-failed",
            timeframes={"5m"},
            ingest_till_utc="2026-04-22T00:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
            economics_mode="refresh",
            raw_economics_root=tmp_path / "raw" / "economics",
            canonical_economics_root=tmp_path / "canonical" / "economics",
        )

    pending_path = tmp_path / "evidence" / "pending-changed-windows.json"
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    assert stage_order == ["economics"]
    assert pending["status"] == "PENDING"
    assert pending["reason"] == "economics_refresh_failed"
    assert pending["changed_windows"] == changed_windows
    assert not (tmp_path / "evidence" / "baseline-economics-failed" / "canonical-refresh").exists()


def test_baseline_update_rehashes_pending_windows_for_canonical_after_raw_noop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    pending_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 12,
        }
    ]
    evidence_dir = tmp_path / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "pending-changed-windows.json").write_text(
        json.dumps(
            {
                "status": "PENDING",
                "run_id": "previous-run",
                "reason": "canonical_refresh_failed",
                "changed_windows": pending_windows,
            }
        ),
        encoding="utf-8",
    )
    _patch_common_inputs(monkeypatch, [])
    captured: dict[str, object] = {}

    def _fake_canonical(**kwargs):
        captured.update(kwargs)
        return {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 12,
            "scoped_canonical_rows": 4,
            "canonical_rows": 4,
            "mutation_applied": True,
        }

    monkeypatch.setattr(baseline_module, "run_historical_canonical_route", _fake_canonical)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=evidence_dir,
        run_id="baseline-daily-retry",
        timeframes={"5m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )

    canonical_raw_report = captured["raw_ingest_run_report"]
    assert report["pending_changed_windows_in"] == 1
    assert report["current_changed_windows"] == 0
    assert report["effective_changed_windows"] == 1
    assert canonical_raw_report["status"] == "PASS"
    assert canonical_raw_report["changed_windows"] == pending_windows
    assert canonical_raw_report["changed_windows_hash_sha256"] == (
        changed_windows_hash_sha256(pending_windows)
    )
    parity_manifest = build_parity_manifest_v1(
        run_id="baseline-daily-retry",
        raw_ingest_run_report=canonical_raw_report,
    )
    assert parity_manifest["window_count"] == 1
    assert not (evidence_dir / "pending-changed-windows.json").exists()


def test_baseline_update_projects_pending_and_current_windows_into_merged_cf_catch_up(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    pending_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T00:00:00Z",
            "window_end_utc": "2026-04-21T00:30:00Z",
            "incremental_rows": 12,
        }
    ]
    current_windows = [
        {
            "internal_id": "FUT_BR",
            "source_timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRM6@MOEX",
            "window_start_utc": "2026-04-21T02:00:00Z",
            "window_end_utc": "2026-04-22T00:00:00Z",
            "incremental_rows": 18,
        }
    ]
    evidence_dir = tmp_path / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / "pending-changed-windows.json").write_text(
        json.dumps(
            {
                "status": "PENDING",
                "run_id": "previous-run",
                "reason": "canonical_refresh_failed",
                "changed_windows": pending_windows,
            }
        ),
        encoding="utf-8",
    )
    _patch_common_inputs(monkeypatch, current_windows)

    monkeypatch.setattr(
        baseline_module,
        "run_historical_canonical_route",
        lambda **_kwargs: {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 30,
            "scoped_canonical_rows": 8,
            "canonical_rows": 8,
            "mutation_applied": True,
        },
    )

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=evidence_dir,
        run_id="baseline-daily-pending-current",
        timeframes={"5m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
        cf_catch_up_timeframes=("15m",),
    )

    assert report["pending_changed_windows_in"] == 1
    assert report["current_changed_windows"] == 1
    assert report["effective_changed_windows"] == 2
    cf_catch_up = report["cf_catch_up"]
    assert cf_catch_up["status"] == "READY"
    assert len(cf_catch_up["windows"]) == 1
    window = cf_catch_up["windows"][0]
    assert window["instrument_id"] == "FUT_BR"
    assert window["timeframe"] == "15m"
    assert window["start_ts"] == "2026-04-20T21:00:00Z"
    assert window["end_ts"] == "2026-04-22T00:00:00Z"
    assert window["source_window_start_utc"] == "2026-04-21T00:00:00Z"
    assert window["source_window_end_utc"] == "2026-04-22T00:00:00Z"
    assert window["source_changed_window_count"] == 2


def test_baseline_update_blocks_duplicate_completed_run_id_before_discovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    run_dir = tmp_path / "evidence" / "baseline-daily"
    run_dir.mkdir(parents=True)
    (run_dir / baseline_module.BASELINE_UPDATE_REPORT_FILENAME).write_text(
        json.dumps({"run_id": "baseline-daily", "status": "PASS"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        baseline_module,
        "discover_coverage",
        lambda **_kwargs: pytest.fail("duplicate run id must stop before discovery"),
    )

    with pytest.raises(RuntimeError, match="already has a completed baseline update report"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-daily",
            timeframes={"5m"},
            ingest_till_utc="2026-04-22T00:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
        )


def test_baseline_update_uses_fresh_roll_map_tail_without_live_discovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    canonical_roll_map_path = canonical_bars_path.parent / "canonical_roll_map.delta"
    write_delta_table_rows(
        table_path=canonical_roll_map_path,
        rows=[
            {
                "instrument_id": "FUT_BR",
                "session_date": "2026-04-22",
                "active_contract_id": "BRM6@MOEX",
                "reason": "fresh-front",
            }
        ],
        columns={
            "instrument_id": "string",
            "session_date": "date",
            "active_contract_id": "string",
            "reason": "string",
        },
    )
    universe = [
        UniverseSymbol(
            internal_id="FUT_BR",
            asset_class="futures",
            asset_group="energy",
            status="active",
            finam_symbol="BR",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRM6",
            moex_asset_codes=("BR",),
        )
    ]
    mappings = [
        MappingRecord(
            internal_id="FUT_BR",
            finam_symbol="BR",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRM6",
            asset_class="futures",
            asset_group="energy",
            mapping_version=1,
            is_active=True,
            activated_at_utc="2026-01-01T00:00:00Z",
            deactivated_at_utc=None,
            change_reason="test",
        )
    ]
    captured: dict[str, object] = {}

    monkeypatch.setattr(baseline_module, "load_universe", lambda _path: universe)
    monkeypatch.setattr(baseline_module, "load_mapping_registry", lambda _path: mappings)
    monkeypatch.setattr(baseline_module, "validate_mapping_registry", lambda _mappings: None)
    monkeypatch.setattr(
        baseline_module, "validate_universe_mapping_alignment", lambda _universe, _mappings: None
    )
    monkeypatch.setattr(
        baseline_module,
        "discover_coverage",
        lambda **_kwargs: pytest.fail("tail update must not call live MOEX discovery"),
    )

    class _CapturedMoexClient:
        def __init__(self, **kwargs):
            captured["client_kwargs"] = kwargs

    monkeypatch.setattr(baseline_module, "MoexISSClient", _CapturedMoexClient)

    def _fake_ingest(**kwargs):
        captured["coverage"] = kwargs["coverage"]
        return {
            "run_id": kwargs["run_id"],
            "status": "PASS-NOOP",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": 0,
            "incremental_rows": 0,
            "deduplicated_rows": 0,
            "stale_rows": 0,
            "watermark_by_key": {},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": [],
        }

    monkeypatch.setattr(baseline_module, "ingest_moex_baseline_window", _fake_ingest)
    monkeypatch.setattr(
        baseline_module,
        "run_historical_canonical_route",
        lambda **_kwargs: {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 0,
            "scoped_canonical_rows": 0,
            "canonical_rows": 0,
            "mutation_applied": False,
        },
    )

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        canonical_roll_map_path=canonical_roll_map_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-tail",
        timeframes={"5m", "15m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=1,
        contract_discovery_lookback_days=45,
        max_changed_window_days=2,
    )

    coverage = captured["coverage"]
    assert report["coverage_mode"] == "local_tail"
    assert len(coverage) == 1
    item = coverage[0]
    assert item.internal_id == "FUT_BR"
    assert item.moex_secid == "BRM6"
    assert item.source_interval == 1
    assert item.requested_target_timeframes == "5m,15m"
    assert item.coverage_end_utc == "2026-04-22T00:00:00Z"
    assert item.discovery_url == "local-tail://canonical-roll-map/FUT_BR/1/BRM6/2026-04-22"
    assert captured["client_kwargs"]["timeout_seconds"] == 6.0
    assert captured["client_kwargs"]["max_retries"] == 1
    assert captured["client_kwargs"]["retry_backoff_seconds"] == 0.5
    assert captured["client_kwargs"]["retry_jitter_ratio"] == 0.0


def test_baseline_update_live_discovery_keeps_default_request_policy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    _patch_common_inputs(monkeypatch, [])
    captured: dict[str, object] = {}

    class _CapturedMoexClient:
        def __init__(self, **kwargs):
            captured["client_kwargs"] = kwargs

    monkeypatch.setattr(baseline_module, "MoexISSClient", _CapturedMoexClient)
    monkeypatch.setattr(
        baseline_module,
        "discover_coverage",
        lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        baseline_module,
        "run_historical_canonical_route",
        lambda **_kwargs: pytest.fail("empty raw/pending should skip canonical"),
    )

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-live-discovery",
        timeframes={"5m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=1,
        contract_discovery_lookback_days=45,
        max_changed_window_days=2,
        coverage_mode=baseline_module.BASELINE_COVERAGE_MODE_LIVE_DISCOVERY,
    )

    assert report["coverage_mode"] == baseline_module.BASELINE_COVERAGE_MODE_LIVE_DISCOVERY
    assert "timeout_seconds" not in captured["client_kwargs"]
    assert "max_retries" not in captured["client_kwargs"]
    assert "retry_backoff_seconds" not in captured["client_kwargs"]
    assert "retry_jitter_ratio" not in captured["client_kwargs"]


def test_baseline_update_local_tail_uses_latest_roll_map_contract_over_stale_mapping(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    canonical_roll_map_path = canonical_bars_path.parent / "canonical_roll_map.delta"
    write_delta_table_rows(
        table_path=canonical_roll_map_path,
        rows=[
            {
                "instrument_id": "FUT_BR",
                "session_date": "2026-06-08",
                "active_contract_id": "BRQ6@MOEX",
                "reason": "test-latest-roll",
            }
        ],
        columns={
            "instrument_id": "string",
            "session_date": "date",
            "active_contract_id": "string",
            "reason": "string",
        },
    )
    universe = [
        UniverseSymbol(
            internal_id="FUT_BR",
            asset_class="futures",
            asset_group="energy",
            status="active",
            finam_symbol="BR",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRK6",
            moex_asset_codes=("BR",),
        )
    ]
    mappings = [
        MappingRecord(
            internal_id="FUT_BR",
            finam_symbol="BRK6@MOEX",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRK6",
            asset_class="futures",
            asset_group="energy",
            mapping_version=1,
            is_active=True,
            activated_at_utc="2026-04-01T00:00:00Z",
            deactivated_at_utc=None,
            change_reason="stale-test",
        )
    ]
    captured: dict[str, object] = {}

    monkeypatch.setattr(baseline_module, "load_universe", lambda _path: universe)
    monkeypatch.setattr(baseline_module, "load_mapping_registry", lambda _path: mappings)
    monkeypatch.setattr(baseline_module, "validate_mapping_registry", lambda _mappings: None)
    monkeypatch.setattr(
        baseline_module, "validate_universe_mapping_alignment", lambda _universe, _mappings: None
    )
    monkeypatch.setattr(
        baseline_module,
        "discover_coverage",
        lambda **_kwargs: pytest.fail("roll-map local tail must not call live discovery"),
    )

    def _fake_ingest(**kwargs):
        captured["coverage"] = kwargs["coverage"]
        return {
            "run_id": kwargs["run_id"],
            "status": "PASS-NOOP",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": 0,
            "incremental_rows": 0,
            "deduplicated_rows": 0,
            "stale_rows": 0,
            "watermark_by_key": {},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": [],
        }

    monkeypatch.setattr(baseline_module, "ingest_moex_baseline_window", _fake_ingest)
    monkeypatch.setattr(
        baseline_module,
        "run_historical_canonical_route",
        lambda **_kwargs: {
            "status": "PASS",
            "publish_decision": "publish",
            "scoped_source_rows": 0,
            "scoped_canonical_rows": 0,
            "canonical_rows": 0,
            "mutation_applied": False,
        },
    )

    baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        canonical_roll_map_path=canonical_roll_map_path,
        evidence_dir=tmp_path / "evidence",
        run_id="baseline-roll-map-tail",
        timeframes={"5m"},
        ingest_till_utc="2026-06-10T00:00:00Z",
        refresh_window_days=1,
        contract_discovery_lookback_days=1,
        max_changed_window_days=2,
    )

    coverage = captured["coverage"]
    assert len(coverage) == 1
    item = coverage[0]
    assert item.moex_secid == "BRQ6"
    assert item.finam_symbol == "BRQ6@MOEX"
    assert item.discovery_url == "local-tail://canonical-roll-map/FUT_BR/1/BRQ6/2026-06-08"


def _pld_local_tail_inputs() -> tuple[list[UniverseSymbol], list[MappingRecord]]:
    return (
        [
            UniverseSymbol(
                internal_id="FUT_PLD",
                asset_class="futures",
                asset_group="commodity",
                status="active",
                finam_symbol="PDM6@MOEX",
                moex_engine="futures",
                moex_market="forts",
                moex_board="RFUD",
                moex_secid="PDM6",
                moex_asset_codes=("PLD",),
            )
        ],
        [
            MappingRecord(
                internal_id="FUT_PLD",
                finam_symbol="PDM6@MOEX",
                moex_engine="futures",
                moex_market="forts",
                moex_board="RFUD",
                moex_secid="PDM6",
                asset_class="futures",
                asset_group="commodity",
                mapping_version=1,
                is_active=True,
                activated_at_utc="2026-04-01T00:00:00Z",
                deactivated_at_utc=None,
                change_reason="stale-front",
            )
        ],
    )


def _write_pld_roll_map(path: Path, *, session_date: str) -> None:
    write_delta_table_rows(
        table_path=path,
        rows=[
            {
                "instrument_id": "FUT_PLD",
                "session_date": session_date,
                "active_contract_id": "PDM6@MOEX",
                "reason": "expired-front",
            }
        ],
        columns={
            "instrument_id": "string",
            "session_date": "date",
            "active_contract_id": "string",
            "reason": "string",
        },
    )


def _prepare_pld_baseline_case(
    *,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    roll_session_date: str | None,
) -> tuple[Path, Path, Path, Path]:
    raw_table_path, canonical_bars_path, canonical_provenance_path = _write_empty_baseline(tmp_path)
    canonical_roll_map_path = canonical_bars_path.parent / "canonical_roll_map.delta"
    if roll_session_date is not None:
        _write_pld_roll_map(canonical_roll_map_path, session_date=roll_session_date)
    universe, mappings = _pld_local_tail_inputs()
    _patch_common_inputs(monkeypatch, [])
    monkeypatch.setattr(baseline_module, "load_universe", lambda _path: universe)
    monkeypatch.setattr(baseline_module, "load_mapping_registry", lambda _path: mappings)
    return (
        raw_table_path,
        canonical_bars_path,
        canonical_provenance_path,
        canonical_roll_map_path,
    )


@pytest.mark.parametrize(
    ("case_name", "roll_session_date", "refresh_window_days"),
    [
        ("stale-roll-map", "2026-06-19", 7),
        ("missing-roll-map", None, 7),
        ("wide-refresh-window", "2026-06-26", 45),
    ],
)
def test_baseline_update_local_tail_recovers_invalid_roll_state_with_live_discovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case_name: str,
    roll_session_date: str | None,
    refresh_window_days: int,
) -> None:
    (
        raw_table_path,
        canonical_bars_path,
        canonical_provenance_path,
        canonical_roll_map_path,
    ) = _prepare_pld_baseline_case(
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        roll_session_date=roll_session_date,
    )
    captured: dict[str, object] = {}

    def _discover_replacement(**kwargs):
        captured["discovery_internal_ids"] = {
            item.internal_id for item in kwargs["universe"] if item.is_active
        }
        return [
            DiscoveryRecord(
                internal_id="FUT_PLD",
                finam_symbol="PDU6@MOEX",
                moex_engine="futures",
                moex_market="forts",
                moex_board="RFUD",
                moex_secid="PDU6",
                asset_group="commodity",
                requested_target_timeframes="5m,15m",
                source_interval=1,
                source_timeframe="1m",
                coverage_begin_utc="2025-09-22T09:32:00Z",
                coverage_end_utc="2026-07-26T15:59:59Z",
                discovered_at_utc="2026-07-26T20:40:00Z",
                discovery_url="https://iss.moex.com/PDU6/candleborders.json",
            )
        ]

    monkeypatch.setattr(baseline_module, "discover_coverage", _discover_replacement)

    def _fake_ingest(**kwargs):
        captured["coverage"] = kwargs["coverage"]
        return {
            "run_id": kwargs["run_id"],
            "status": "PASS-NOOP",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": 0,
            "incremental_rows": 0,
            "deduplicated_rows": 0,
            "stale_rows": 0,
            "watermark_by_key": {},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": [],
        }

    monkeypatch.setattr(baseline_module, "ingest_moex_baseline_window", _fake_ingest)

    report = baseline_module.run_moex_baseline_update(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw_table_path,
        canonical_bars_path=canonical_bars_path,
        canonical_provenance_path=canonical_provenance_path,
        canonical_roll_map_path=canonical_roll_map_path,
        evidence_dir=tmp_path / "evidence",
        run_id=f"baseline-{case_name}-recovery",
        timeframes={"5m", "15m"},
        ingest_till_utc="2026-07-26T20:40:00Z",
        refresh_window_days=refresh_window_days,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )

    coverage = captured["coverage"]
    assert {item.moex_secid for item in coverage} == {"PDU6"}
    assert captured["discovery_internal_ids"] == {"FUT_PLD"}
    assert report["coverage_recovery"] == {
        "status": "RECOVERED",
        "stale_internal_ids": ["FUT_PLD"],
        "recovered_internal_ids": ["FUT_PLD"],
        "unresolved_internal_ids": [],
    }


def test_local_tail_recovery_blocks_and_reports_non_current_required_interval(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (
        raw_table_path,
        canonical_bars_path,
        canonical_provenance_path,
        canonical_roll_map_path,
    ) = _prepare_pld_baseline_case(
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        roll_session_date="2026-06-19",
    )

    def _discover_partial_tail(**kwargs):
        common = {
            "internal_id": "FUT_PLD",
            "finam_symbol": "PDU6@MOEX",
            "moex_engine": "futures",
            "moex_market": "forts",
            "moex_board": "RFUD",
            "moex_secid": "PDU6",
            "asset_group": "commodity",
            "coverage_begin_utc": "2025-09-22T09:32:00Z",
            "discovered_at_utc": kwargs["discovered_at_utc"],
            "discovery_url": "https://iss.moex.com/PDU6/candleborders.json",
        }
        return [
            DiscoveryRecord(
                **common,
                requested_target_timeframes="5m",
                source_interval=1,
                source_timeframe="1m",
                coverage_end_utc="2026-07-26T15:59:59Z",
            ),
            DiscoveryRecord(
                **common,
                requested_target_timeframes="1h",
                source_interval=60,
                source_timeframe="1h",
                coverage_end_utc="2026-07-20T15:59:59Z",
            ),
        ]

    monkeypatch.setattr(baseline_module, "discover_coverage", _discover_partial_tail)

    with pytest.raises(RuntimeError, match="FUT_PLD"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            canonical_roll_map_path=canonical_roll_map_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-incomplete-tail-recovery",
            timeframes={"5m", "1h"},
            ingest_till_utc="2026-07-26T20:40:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
        )

    report = json.loads(
        (
            tmp_path
            / "evidence"
            / "baseline-incomplete-tail-recovery"
            / baseline_module.BASELINE_UPDATE_REPORT_FILENAME
        ).read_text(encoding="utf-8")
    )
    assert report["status"] == "BLOCKED"
    assert report["coverage_recovery"] == {
        "status": "BLOCKED",
        "stale_internal_ids": ["FUT_PLD"],
        "recovered_internal_ids": [],
        "unresolved_internal_ids": ["FUT_PLD"],
    }


def test_local_tail_recovery_reports_live_discovery_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (
        raw_table_path,
        canonical_bars_path,
        canonical_provenance_path,
        canonical_roll_map_path,
    ) = _prepare_pld_baseline_case(
        tmp_path=tmp_path,
        monkeypatch=monkeypatch,
        roll_session_date="2026-06-19",
    )

    def _failed_discovery(**_kwargs):
        raise RuntimeError("ISS unavailable")

    monkeypatch.setattr(baseline_module, "discover_coverage", _failed_discovery)

    with pytest.raises(RuntimeError, match="ISS unavailable"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=raw_table_path,
            canonical_bars_path=canonical_bars_path,
            canonical_provenance_path=canonical_provenance_path,
            canonical_roll_map_path=canonical_roll_map_path,
            evidence_dir=tmp_path / "evidence",
            run_id="baseline-discovery-failure",
            timeframes={"5m"},
            ingest_till_utc="2026-07-26T20:40:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
        )

    report = json.loads(
        (
            tmp_path
            / "evidence"
            / "baseline-discovery-failure"
            / baseline_module.BASELINE_UPDATE_REPORT_FILENAME
        ).read_text(encoding="utf-8")
    )
    assert report["status"] == "BLOCKED"
    assert report["error_type"] == "RuntimeError"
    assert report["coverage_recovery"] == {
        "status": "BLOCKED",
        "stale_internal_ids": ["FUT_PLD"],
        "recovered_internal_ids": [],
        "unresolved_internal_ids": ["FUT_PLD"],
    }


class _BaselineWindowClient:
    def iter_candles(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from,
        date_till,
    ):
        del engine, market, board, secid, interval, date_from, date_till
        yield MoexCandle(
            open=100.0,
            high=102.0,
            low=98.0,
            close=99.75,
            volume=50,
            begin="2026-04-01 10:00:00",
            end="2026-04-01 10:09:59",
        )
        yield MoexCandle(
            open=100.5,
            high=101.5,
            low=100.4,
            close=101.2,
            volume=75,
            begin="2026-04-01 10:10:00",
            end="2026-04-01 10:19:59",
        )
        yield MoexCandle(
            open=101.2,
            high=102.0,
            low=101.0,
            close=101.8,
            volume=80,
            begin="2026-04-01 10:20:00",
            end="2026-04-01 10:29:59",
        )


def _raw_row(
    *, ts_open: str, ts_close: str, close: float, run_id: str = "seed"
) -> dict[str, object]:
    return {
        "internal_id": "FUT_BR",
        "finam_symbol": "BRQ6",
        "moex_engine": "futures",
        "moex_market": "forts",
        "moex_board": "RFUD",
        "moex_secid": "BRQ6",
        "asset_group": "commodity",
        "timeframe": "1m",
        "source_interval": 1,
        "ts_open": ts_open,
        "ts_close": ts_close,
        "open": 100.0 if close < 101 else 100.5,
        "high": 101.0 if close < 101 else 101.5,
        "low": 99.5 if close < 101 else 100.4,
        "close": close,
        "volume": 50 if close < 101 else 75,
        "open_interest": None,
        "ingest_run_id": run_id,
        "ingested_at_utc": "2026-04-01T07:20:00Z",
        "provenance_json": {"source_provider": "moex_iss", "run_id": run_id},
    }


def test_raw_watermark_delegates_to_spark_job_with_three_part_keys(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module
    import trading_advisor_3000.spark_jobs.moex_raw_ingest_job as spark_raw_module

    captured: dict[str, object] = {}

    def _fake_compute_raw_watermarks_spark_delta(**kwargs):
        captured.update(kwargs)
        return {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"}

    monkeypatch.setattr(
        spark_raw_module,
        "compute_raw_watermarks_spark_delta",
        _fake_compute_raw_watermarks_spark_delta,
    )

    watermarks = foundation_module.compute_raw_watermarks_spark_delta(
        table_path=raw_table_path,
        keys={("FUT_BR", "1m", "BRQ6")},
        min_ts_close_utc="2026-04-01T00:00:00Z",
    )

    assert captured == {
        "table_path": raw_table_path,
        "keys": {("FUT_BR", "1m", "BRQ6")},
        "min_ts_close_utc": "2026-04-01T00:00:00Z",
    }
    assert watermarks == {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"}


def test_raw_watermark_wrapper_does_not_use_legacy_delta_rs_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module
    import trading_advisor_3000.spark_jobs.moex_raw_ingest_job as spark_raw_module

    assert not hasattr(foundation_module, "_compute_raw_watermarks_delta_rs")
    monkeypatch.setattr(
        spark_raw_module,
        "compute_raw_watermarks_spark_delta",
        lambda **_kwargs: {},
    )

    assert (
        foundation_module.compute_raw_watermarks_spark_delta(
            table_path=tmp_path / "raw_moex_history.delta",
            keys={("FUT_BR", "1m", "BRQ6")},
        )
        == {}
    )


def test_watermark_key_for_discovery_excludes_source_interval() -> None:
    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    record = DiscoveryRecord(
        internal_id="FUT_BR",
        finam_symbol="BRQ6",
        moex_engine="futures",
        moex_market="forts",
        moex_board="RFUD",
        moex_secid="BRQ6",
        asset_group="commodity",
        requested_target_timeframes="5m,15m",
        source_interval=1,
        source_timeframe="1m",
        coverage_begin_utc="2026-04-01T00:00:00Z",
        coverage_end_utc="2026-04-01T07:29:59Z",
        discovered_at_utc="2026-04-01T07:29:59Z",
        discovery_url="local-tail://mapping-registry/FUT_BR/1/BRQ6",
    )

    assert foundation_module._watermark_key_for_discovery(record) == ("FUT_BR", "1m", "BRQ6")


def test_baseline_raw_tail_ingest_delegates_staged_rows_to_spark_job(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T07:29:59Z",
            discovered_at_utc="2026-04-01T07:29:59Z",
            discovery_url="local-tail://mapping-registry/FUT_BR/1/BRQ6",
        )
    ]

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    captured: dict[str, object] = {}

    def _fake_compute_raw_watermarks_spark_delta(**kwargs):
        assert kwargs["keys"] == {("FUT_BR", "1m", "BRQ6")}
        return {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:09:59Z"}

    def _fake_run_moex_raw_ingest_spark_delta_job(**kwargs):
        captured.update(kwargs)
        source_rows_path = kwargs["source_rows_path"]
        source_rows = [
            line
            for line in source_rows_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        return {
            "status": "PASS",
            "source_rows": len(source_rows),
            "incremental_rows": len(source_rows),
            "deduplicated_rows": 0,
            "stale_rows": 0,
            "watermark_by_key": {"FUT_BR|1m|BRQ6": "2026-04-01T07:29:59Z"},
            "changed_windows": [],
        }

    monkeypatch.setattr(
        foundation_module,
        "compute_raw_watermarks_spark_delta",
        _fake_compute_raw_watermarks_spark_delta,
    )
    monkeypatch.setattr(
        foundation_module,
        "run_moex_raw_ingest_spark_delta_job",
        _fake_run_moex_raw_ingest_spark_delta_job,
    )

    report = ingest_moex_baseline_window(
        client=_BaselineWindowClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-spark-tail",
        ingest_till_utc="2026-04-01T07:29:59Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
    )

    assert report["status"] == "PASS"
    assert report["source_rows"] == 3
    assert captured["table_path"] == raw_table_path
    assert captured["initial_watermarks"] == {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:09:59Z"}
    assert captured["refresh_overlap_minutes"] == 20
    assert captured["window_scopes"] == [
        {
            "internal_id": "FUT_BR",
            "timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRQ6",
            "window_start_utc": "2026-04-01T06:49:59Z",
            "window_end_utc": "2026-04-01T07:29:59Z",
            "watermark_utc": "2026-04-01T07:09:59Z",
        }
    ]


def test_baseline_raw_tail_noop_skips_fetch_and_reconcile(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(
                ts_open="2026-04-01T07:10:00Z",
                ts_close="2026-04-01T07:19:59Z",
                close=101.2,
            ),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T07:19:59Z",
            discovered_at_utc="2026-04-01T07:19:59Z",
            discovery_url="local-tail://mapping-registry/FUT_BR/1/BRQ6",
        )
    ]

    class _UnexpectedClient:
        def iter_candles(self, **_kwargs):
            pytest.fail("noop tail must not fetch MOEX candles")

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    monkeypatch.setattr(
        foundation_module,
        "compute_raw_watermarks_spark_delta",
        lambda **_kwargs: {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"},
    )
    monkeypatch.setattr(
        foundation_module,
        "run_moex_raw_ingest_spark_delta_job",
        lambda **_kwargs: pytest.fail("noop tail must not enter raw reconcile"),
    )

    progress_path = tmp_path / "raw-ingest-progress.jsonl"
    report = ingest_moex_baseline_window(
        client=_UnexpectedClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-spark-noop-fast",
        ingest_till_utc="2026-04-01T07:19:59Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
        progress_path=progress_path,
        progress_latest_path=tmp_path / "raw-ingest-progress.latest.json",
        error_path=tmp_path / "raw-ingest-errors.jsonl",
        error_latest_path=tmp_path / "raw-ingest-error.latest.json",
    )

    assert report["status"] == "PASS-NOOP"
    assert report["source_rows"] == 0
    assert report["incremental_rows"] == 0
    assert report["changed_windows"] == []
    assert report["watermark_by_key"] == {"FUT_BR|1m|BRQ6": "2026-04-01T07:19:59Z"}
    assert "noop_reason" in progress_path.read_text(encoding="utf-8")


def test_baseline_raw_tail_skips_single_missing_source_interval_gap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(
                ts_open="2026-04-01T07:19:00Z",
                ts_close="2026-04-01T07:19:59Z",
                close=101.2,
            ),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T07:20:59Z",
            discovered_at_utc="2026-04-01T07:20:59Z",
            discovery_url="local-tail://mapping-registry/FUT_BR/1/BRQ6",
        )
    ]

    class _UnexpectedClient:
        def iter_candles(self, **_kwargs):
            pytest.fail("single missing source interval gap must not fetch MOEX candles")

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    monkeypatch.setattr(
        foundation_module,
        "compute_raw_watermarks_spark_delta",
        lambda **_kwargs: {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"},
    )
    monkeypatch.setattr(
        foundation_module,
        "run_moex_raw_ingest_spark_delta_job",
        lambda **_kwargs: pytest.fail("single interval gap must not enter raw reconcile"),
    )

    report = ingest_moex_baseline_window(
        client=_UnexpectedClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-single-interval-gap",
        ingest_till_utc="2026-04-01T07:20:59Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
        progress_path=tmp_path / "raw-ingest-progress.jsonl",
        progress_latest_path=tmp_path / "raw-ingest-progress.latest.json",
        error_path=tmp_path / "raw-ingest-errors.jsonl",
        error_latest_path=tmp_path / "raw-ingest-error.latest.json",
    )

    assert report["status"] == "PASS-NOOP"
    assert report["source_rows"] == 0
    assert report["incremental_rows"] == 0
    assert report["changed_windows"] == []


def test_baseline_raw_tail_skips_short_sparse_trade_gap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(
                ts_open="2026-04-01T07:19:00Z",
                ts_close="2026-04-01T07:19:59Z",
                close=101.2,
            ),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T07:23:59Z",
            discovered_at_utc="2026-04-01T07:23:59Z",
            discovery_url="local-tail://mapping-registry/FUT_BR/1/BRQ6",
        )
    ]

    class _UnexpectedClient:
        def iter_candles(self, **_kwargs):
            pytest.fail("short sparse tail gap must not fetch MOEX candles")

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    monkeypatch.setattr(
        foundation_module,
        "compute_raw_watermarks_spark_delta",
        lambda **_kwargs: {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"},
    )
    monkeypatch.setattr(
        foundation_module,
        "run_moex_raw_ingest_spark_delta_job",
        lambda **_kwargs: pytest.fail("short sparse tail gap must not enter raw reconcile"),
    )

    report = ingest_moex_baseline_window(
        client=_UnexpectedClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-short-sparse-gap",
        ingest_till_utc="2026-04-01T07:23:59Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
        progress_path=tmp_path / "raw-ingest-progress.jsonl",
        progress_latest_path=tmp_path / "raw-ingest-progress.latest.json",
        error_path=tmp_path / "raw-ingest-errors.jsonl",
        error_latest_path=tmp_path / "raw-ingest-error.latest.json",
    )

    assert report["status"] == "PASS-NOOP"
    assert report["source_rows"] == 0
    assert report["incremental_rows"] == 0
    assert report["changed_windows"] == []


def test_baseline_raw_window_updates_only_scoped_rows_without_full_table_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(ts_open="2026-04-01T07:00:00Z", ts_close="2026-04-01T07:09:59Z", close=100.5),
            _raw_row(ts_open="2026-04-01T07:10:00Z", ts_close="2026-04-01T07:19:59Z", close=101.2),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T08:00:00Z",
            discovered_at_utc="2026-04-01T08:00:00Z",
            discovery_url="https://iss.moex.com/example",
        )
    ]

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    captured: dict[str, object] = {}

    def _spark_watermarks(**kwargs):
        captured["watermark_kwargs"] = kwargs
        return {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"}

    def _spark_raw_ingest(**kwargs):
        captured["spark_ingest_kwargs"] = kwargs
        assert "source_rows_path" in kwargs
        assert kwargs.get("source_rows", []) == []
        staged_rows = [
            line
            for line in kwargs["source_rows_path"].read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        return {
            "run_id": kwargs["run_id"],
            "status": "PASS",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": len(staged_rows),
            "incremental_rows": 2,
            "deduplicated_rows": 1,
            "stale_rows": 0,
            "watermark_by_key": {"FUT_BR|1m|BRQ6": "2026-04-01T07:29:59Z"},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": [
                {
                    "internal_id": "FUT_BR",
                    "source_timeframe": "1m",
                    "source_interval": 1,
                    "moex_secid": "BRQ6",
                    "window_start_utc": "2026-04-01T06:59:59Z",
                    "window_end_utc": "2026-04-01T08:00:00Z",
                    "incremental_rows": 2,
                }
            ],
        }

    def _forbidden_hot_python_delta_operation(*_args, **_kwargs):
        pytest.fail("raw refresh hot-table read/diff/mutation must be Spark/Delta-owned")

    monkeypatch.setattr(foundation_module, "compute_raw_watermarks_spark_delta", _spark_watermarks)
    monkeypatch.setattr(foundation_module, "run_moex_raw_ingest_spark_delta_job", _spark_raw_ingest)
    monkeypatch.setattr(
        foundation_module,
        "read_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "append_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "delete_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "iter_delta_table_row_batches",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )

    report = ingest_moex_baseline_window(
        client=_BaselineWindowClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-scoped",
        ingest_till_utc="2026-04-01T08:00:00Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
    )

    assert report["incremental_rows"] == 2
    assert report["deduplicated_rows"] == 1
    assert captured["watermark_kwargs"]["keys"] == {("FUT_BR", "1m", "BRQ6")}
    spark_kwargs = captured["spark_ingest_kwargs"]
    assert spark_kwargs["table_path"] == raw_table_path
    assert spark_kwargs["source_rows_path"].name == "baseline-scoped-source-rows.jsonl"
    assert len(spark_kwargs["source_rows_path"].read_text(encoding="utf-8").splitlines()) == 3
    assert spark_kwargs["window_scopes"] == [
        {
            "internal_id": "FUT_BR",
            "timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRQ6",
            "window_start_utc": "2026-04-01T06:59:59Z",
            "window_end_utc": "2026-04-01T08:00:00Z",
            "watermark_utc": "2026-04-01T07:19:59Z",
        }
    ]


def test_baseline_raw_window_skips_completed_watermark_even_with_overlap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "baseline-4y-current" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(ts_open="2026-04-01T07:50:00Z", ts_close="2026-04-01T07:59:59Z", close=101.2),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T08:00:00Z",
            discovered_at_utc="2026-04-01T08:00:00Z",
            discovery_url="https://iss.moex.com/example",
        )
    ]

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    class _ForbiddenClient:
        def iter_candles(self, **_kwargs):
            pytest.fail("completed raw watermark must not refetch overlap")

    monkeypatch.setattr(
        foundation_module,
        "compute_raw_watermarks_spark_delta",
        lambda **_kwargs: {("FUT_BR", "1m", "BRQ6"): "2026-04-01T08:00:00Z"},
    )

    monkeypatch.setattr(
        foundation_module,
        "run_moex_raw_ingest_spark_delta_job",
        lambda **_kwargs: pytest.fail("completed raw watermark must not enter raw reconcile"),
    )

    report = ingest_moex_baseline_window(
        client=_ForbiddenClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="baseline-completed",
        ingest_till_utc="2026-04-01T08:00:00Z",
        refresh_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=180,
    )

    assert report["incremental_rows"] == 0
    assert report["source_rows"] == 0
    assert report["changed_windows"] == []


def test_bootstrap_raw_window_uses_spark_delta_hot_table_runtime(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw_table_path = tmp_path / "raw" / "moex" / "bootstrap" / "raw_moex_history.delta"
    write_delta_table_rows(
        table_path=raw_table_path,
        rows=[
            _raw_row(ts_open="2026-04-01T07:00:00Z", ts_close="2026-04-01T07:09:59Z", close=100.5),
            _raw_row(ts_open="2026-04-01T07:10:00Z", ts_close="2026-04-01T07:19:59Z", close=101.2),
        ],
        columns=RAW_COLUMNS,
    )
    coverage = [
        DiscoveryRecord(
            internal_id="FUT_BR",
            finam_symbol="BRQ6",
            moex_engine="futures",
            moex_market="forts",
            moex_board="RFUD",
            moex_secid="BRQ6",
            asset_group="commodity",
            requested_target_timeframes="5m,15m",
            source_interval=1,
            source_timeframe="1m",
            coverage_begin_utc="2026-04-01T00:00:00Z",
            coverage_end_utc="2026-04-01T08:00:00Z",
            discovered_at_utc="2026-04-01T08:00:00Z",
            discovery_url="https://iss.moex.com/example",
        )
    ]

    import trading_advisor_3000.product_plane.data_plane.moex.foundation as foundation_module

    captured: dict[str, object] = {}

    def _spark_watermarks(**kwargs):
        captured["watermark_kwargs"] = kwargs
        return {("FUT_BR", "1m", "BRQ6"): "2026-04-01T07:19:59Z"}

    def _spark_raw_ingest(**kwargs):
        captured["spark_ingest_kwargs"] = kwargs
        assert "source_rows_path" in kwargs
        assert kwargs.get("source_rows", []) == []
        staged_rows = [
            line
            for line in kwargs["source_rows_path"].read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        return {
            "run_id": kwargs["run_id"],
            "status": "PASS",
            "ingest_till_utc": kwargs["ingest_till_utc"],
            "source_rows": len(staged_rows),
            "incremental_rows": 2,
            "deduplicated_rows": 1,
            "stale_rows": 0,
            "watermark_by_key": {"FUT_BR|1m|BRQ6": "2026-04-01T07:29:59Z"},
            "raw_table_path": kwargs["table_path"].as_posix(),
            "raw_ingest_progress_path": kwargs["progress_path"].as_posix(),
            "raw_ingest_error_path": kwargs["error_path"].as_posix(),
            "raw_ingest_error_latest_path": kwargs["error_latest_path"].as_posix(),
            "changed_windows": [
                {
                    "internal_id": "FUT_BR",
                    "source_timeframe": "1m",
                    "source_interval": 1,
                    "moex_secid": "BRQ6",
                    "window_start_utc": "2026-04-01T06:59:59Z",
                    "window_end_utc": "2026-04-01T08:00:00Z",
                    "incremental_rows": 2,
                }
            ],
        }

    def _forbidden_hot_python_delta_operation(*_args, **_kwargs):
        pytest.fail("bootstrap raw hot-table read/diff/mutation must be Spark/Delta-owned")

    monkeypatch.setattr(foundation_module, "compute_raw_watermarks_spark_delta", _spark_watermarks)
    monkeypatch.setattr(foundation_module, "run_moex_raw_ingest_spark_delta_job", _spark_raw_ingest)
    monkeypatch.setattr(
        foundation_module,
        "read_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "write_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "append_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )
    monkeypatch.setattr(
        foundation_module,
        "delete_delta_table_rows",
        _forbidden_hot_python_delta_operation,
        raising=False,
    )

    report = ingest_moex_bootstrap_window(
        client=_BaselineWindowClient(),
        coverage=coverage,
        table_path=raw_table_path,
        run_id="bootstrap-scoped",
        ingest_till_utc="2026-04-01T08:00:00Z",
        bootstrap_window_days=1,
        stability_lag_minutes=0,
        refresh_overlap_minutes=20,
    )

    assert report["incremental_rows"] == 2
    assert report["deduplicated_rows"] == 1
    assert captured["watermark_kwargs"]["keys"] == {("FUT_BR", "1m", "BRQ6")}
    spark_kwargs = captured["spark_ingest_kwargs"]
    assert spark_kwargs["table_path"] == raw_table_path
    assert spark_kwargs["source_rows_path"].name == "bootstrap-scoped-source-rows.jsonl"
    assert len(spark_kwargs["source_rows_path"].read_text(encoding="utf-8").splitlines()) == 3
    assert spark_kwargs["window_scopes"] == [
        {
            "internal_id": "FUT_BR",
            "timeframe": "1m",
            "source_interval": 1,
            "moex_secid": "BRQ6",
            "window_start_utc": "2026-04-01T06:59:59Z",
            "window_end_utc": "2026-04-01T08:00:00Z",
            "watermark_utc": "2026-04-01T07:19:59Z",
        }
    ]


@pytest.mark.parametrize(
    "options",
    [
        {"allow_calibrated_latest_margin": True},
        {"margin_calibration_as_of_date": "2026-08-14"},
        {"allow_calibrated_latest_margin": 1},
        {
            "allow_calibrated_latest_margin": True,
            "margin_calibration_as_of_date": date(2026, 8, 14),
        },
        {"margin_states_path": Path("states.jsonl")},
        {"margin_states_sha256": "0" * 64},
        {"margin_states_path": Path("states.jsonl"), "margin_states_sha256": "0" * 64},
    ],
)
def test_baseline_calibration_guard_precedes_source_and_output_writes(
    tmp_path, monkeypatch, options
):
    def unexpected(*args, **kwargs):
        raise AssertionError("source acquisition must not run for invalid calibration config")

    monkeypatch.setattr(baseline_module, "MoexISSClient", unexpected)
    evidence = tmp_path / "evidence"
    with pytest.raises((TypeError, ValueError), match="margin|calibrat"):
        baseline_module.run_moex_baseline_update(
            mapping_registry_path=tmp_path / "mapping.yaml",
            universe_path=tmp_path / "universe.yaml",
            raw_table_path=tmp_path / "raw.delta",
            canonical_bars_path=tmp_path / "bars.delta",
            canonical_provenance_path=tmp_path / "provenance.delta",
            evidence_dir=evidence,
            run_id="bad-calibration",
            timeframes="1d",
            ingest_till_utc="2026-10-10T00:00:00Z",
            refresh_window_days=7,
            contract_discovery_lookback_days=45,
            max_changed_window_days=10,
            economics_calculation_options=options,
        )
    assert not evidence.exists()


@pytest.mark.parametrize(
    ("timeframe", "expected_overlap", "expected_start"),
    [
        ("15m", 180, "2026-10-11T09:59:59Z"),
        ("1h", 180, "2026-10-11T09:59:59Z"),
        ("4h", 240, "2026-10-11T08:59:59Z"),
        ("1d", 1440, "2026-10-10T12:59:59Z"),
        ("1w", 10080, "2026-10-04T12:59:59Z"),
    ],
)
def test_cf_catch_up_covers_canonical_target_bar_deletion_scope(
    timeframe: str, expected_overlap: int, expected_start: str
) -> None:
    report = baseline_module._build_cf_catch_up_report(
        changed_windows=[
            {
                "internal_id": "FUT_GOLD",
                "source_timeframe": "1m",
                "source_interval": 1,
                "moex_secid": "GDZ6",
                "window_start_utc": "2026-10-11T12:59:59Z",
                "window_end_utc": "2026-10-12T20:40:00Z",
                "incremental_rows": 992,
            }
        ],
        refresh_overlap_minutes=180,
        cf_catch_up_overlap_minutes=180,
        cf_catch_up_timeframes=(timeframe,),
    )
    window = report["windows"][0]
    assert window["start_ts"] == expected_start
    assert window["end_ts"] == "2026-10-12T20:40:00Z"
    assert window["overlap_minutes"] == expected_overlap
    assert report["overlap_minutes"] == 180
    assert window["window_hash_sha256"] == baseline_module._cf_catch_up_window_hash(window)


@pytest.mark.parametrize("outside_asset", ["SR", "BRANCH"])
def test_economics_source_failure_limits_required_contracts_to_configured_assets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    outside_asset: str,
) -> None:
    _patch_common_inputs(monkeypatch, [])

    class Client:
        def fetch_futures_contract_securities(self):
            return [
                {"SECID": "BRM6", "ASSETCODE": "BR", "IMTIME": "2026-07-11 09:00:00"},
                {"SECID": "BRU6", "ASSETCODE": "BR", "IMTIME": "2026-07-11 09:00:00"},
                {"SECID": "UNRELATED", "ASSETCODE": outside_asset, "IMTIME": "2026-07-11 09:00:00"},
            ]

        def fetch_futures_indicative_rates(self, **kwargs):
            return [{"secid": "USD/RUB", "tradedate": "2026-07-10", "rate": 80}]

        def fetch_futures_rms_limits(self, **kwargs):
            return []

        def fetch_futures_rms_staticparams(self, **kwargs):
            return []

    with pytest.raises(baseline_module.EconomicsSourceUnavailable) as captured:
        baseline_module.refresh_moex_contract_economics(
            client=Client(),
            universe=baseline_module.load_universe(tmp_path / "u"),
            mappings=baseline_module.load_mapping_registry(tmp_path / "m"),
            raw_economics_root=tmp_path / "raw",
            canonical_economics_root=tmp_path / "canonical",
            evidence_dir=tmp_path / "evidence",
            run_id="scope",
            ingest_till_utc="2026-07-10T21:00:00Z",
            changed_windows=[],
            refresh_window_days=7,
        )
    assert captured.value.required_contract_ids == ("BRM6", "BRU6")
    # IMTIME provenance remains the actual source date, including a weekend.
    assert captured.value.target_session_date == "2026-07-11"
    assert not (tmp_path / "raw").exists()


@pytest.mark.parametrize("problem", ["missing_asset", "missing_mapping", "inactive_scope"])
def test_economics_scope_rejects_incomplete_configured_inputs(tmp_path, monkeypatch, problem):
    from dataclasses import replace

    _patch_common_inputs(monkeypatch, [])
    universe = baseline_module.load_universe(tmp_path / "u")
    mappings = baseline_module.load_mapping_registry(tmp_path / "m")
    payloads = [{"SECID": "BRM6", "ASSETCODE": "BR"}]
    if problem == "missing_asset":
        payloads = [{"SECID": "SRM6", "ASSETCODE": "SR"}]
    elif problem == "missing_mapping":
        mappings = []
    else:
        universe = [replace(universe[0], status="inactive")]
    with pytest.raises(ValueError, match="economics .*scope|missing configured instruments"):
        baseline_module._required_economics_contract_ids(
            universe=universe, mappings=mappings, contract_payloads=payloads
        )


def test_economics_scope_uses_exact_aliases_and_excludes_inactive_assets(tmp_path, monkeypatch):
    from dataclasses import replace

    _patch_common_inputs(monkeypatch, [])
    symbol = baseline_module.load_universe(tmp_path / "u")[0]
    mapping = baseline_module.load_mapping_registry(tmp_path / "m")[0]
    universe = [
        replace(symbol, moex_asset_codes=("BR", "BRENT")),
        replace(symbol, internal_id="FUT_SR", status="inactive", moex_asset_codes=("SR",)),
    ]
    mappings = [mapping, replace(mapping, internal_id="FUT_SR", moex_secid="SRM6")]
    payloads = [
        {"SECID": "BRM6", "ASSETCODE": "BR"},
        {"SECID": "BRU6", "ASSETCODE": "BRENT"},
        {"SECID": "SRM6", "ASSETCODE": "SR"},
        {"SECID": "OTHER", "ASSETCODE": "BRANCH"},
    ]
    assert baseline_module._required_economics_contract_ids(
        universe=universe, mappings=mappings, contract_payloads=payloads
    ) == ("BRM6", "BRU6")
    assert baseline_module._required_economics_contract_ids(
        universe=[replace(symbol, moex_asset_codes=())],
        mappings=[mapping],
        contract_payloads=payloads,
    ) == ("BRM6",)


@pytest.mark.parametrize("advanced", ["raw", "prepared", "oi"])
def test_economics_fallback_rejects_advanced_renewal_input(tmp_path, advanced):
    from trading_advisor_3000.product_plane.common.data_snapshots import SnapshotUnavailableError
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        reuse_published_economics_after_source_unavailable,
    )

    tables = {}
    for name in ("raw", "prepared", "oi"):
        path = tmp_path / f"{name}.delta"
        write_delta_table_rows(table_path=path, rows=[{"value": 1}], columns={"value": "long"})
        tables[name] = baseline_module.capture_table(path)
    error = baseline_module.EconomicsSourceUnavailable(
        target_session_date="2026-07-11",
        required_contract_ids=("BRM6",),
        missing_sources=("rms_limits",),
    )
    error.native_history_renewal = {"tables": tables}
    write_delta_table_rows(
        table_path=tmp_path / f"{advanced}.delta", rows=[{"value": 2}], columns={"value": "long"}
    )
    with pytest.raises(SnapshotUnavailableError, match="input changed"):
        reuse_published_economics_after_source_unavailable(
            canonical_economics_root=tmp_path / "economics",
            evidence_dir=tmp_path / "evidence",
            run_id="drift",
            source_error=error,
        )
    assert not (tmp_path / "evidence" / "contract-economics-report.json").exists()


@pytest.mark.parametrize(
    "model,calibrated_as_of,target,accepted",
    [
        ("moex_contract_economics_v6", None, "2026-07-11", False),
        ("moex_contract_economics_v7", None, "2026-07-11", False),
        (MOEX_CONTRACT_ECONOMICS_MODEL_VERSION, None, "2026-07-11", True),
        (MOEX_CONTRACT_ECONOMICS_MODEL_VERSION, "2026-08-14", "2026-07-11", False),
        (MOEX_CONTRACT_ECONOMICS_MODEL_VERSION, "2026-07-10", "2026-07-12", False),
        (MOEX_CONTRACT_ECONOMICS_MODEL_VERSION, "2026-07-10", "2026-07-11", False),
    ],
)
def test_reuse_rejects_old_models_and_out_of_session_calibration(
    tmp_path, model, calibrated_as_of, target, accepted
):
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        _published_contract_economics_coverage,
    )

    row = _contract_economics_row("BRM6")
    row["model_version"] = model
    if calibrated_as_of:
        row.update(
            official_initial_margin=None,
            model_quality="calibrated_asset_rank",
            margin_calibration_factor=2.0,
            margin_calibration_as_of_date=calibrated_as_of,
            margin_calibration_source="latest_official_asset_rank",
            maturity_rank=1,
            margin_calibration_rank=1,
            margin_radius_adjusted=500.0,
        )
    _write_contract_economics_table(
        tmp_path / "canonical_contract_economics.delta", contract_ids=(), additional_rows=(row,)
    )
    coverage = _published_contract_economics_coverage(
        canonical_economics_root=tmp_path,
        source_error=baseline_module.EconomicsSourceUnavailable(
            target_session_date=target,
            required_contract_ids=("BRM6",),
            missing_sources=("rms_limits",),
        ),
    )
    assert (coverage["status"] == "PASS") is accepted


@pytest.mark.parametrize(
    "source,end,expected",
    [
        ("calendar_day_fallback", "2026-07-13T06:00:00Z", "effective_session_source"),
        ("calendar_gap_fallback", "2026-07-13T06:00:00Z", "effective_session_source"),
        (None, "2026-07-13T06:00:00Z", "effective_session_source"),
        ("canonical_session_calendar", None, "effective_to_ts"),
    ],
)
def test_official_margin_reuse_requires_verified_calendar(tmp_path, source, end, expected):
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        _published_contract_economics_coverage,
    )

    row = _contract_economics_row("BRM6", effective_to_ts=end)
    flags = json.loads(row["source_flags_json"])
    flags["effective_session_source"] = source
    row["source_flags_json"] = json.dumps(flags)
    _write_contract_economics_table(
        tmp_path / "canonical_contract_economics.delta", contract_ids=(), additional_rows=(row,)
    )
    coverage = _published_contract_economics_coverage(
        canonical_economics_root=tmp_path,
        source_error=baseline_module.EconomicsSourceUnavailable(
            target_session_date="2026-07-11",
            required_contract_ids=("BRM6",),
            missing_sources=("rms_limits",),
        ),
    )
    assert coverage["status"] != "PASS"
    assert coverage["invalid_contracts"]["BRM6"] == [expected]


@pytest.mark.parametrize(
    "published,received,accepted",
    [
        ("2026-07-10T18:00:00Z", "2026-07-11T06:00:00Z", True),
        ("2026-07-10T18:00:00Z", "2026-07-11T06:00:01Z", False),
        ("2026-07-10T18:00:00Z", "2026-07-10T17:59:59Z", False),
        ("2026-07-10T18:00:00Z", None, False),
        (None, "2026-07-10T18:00:01Z", False),
    ],
)
@pytest.mark.parametrize("scenario", [False, True])
def test_reuse_requires_timely_fx_capture(tmp_path, published, received, accepted, scenario):
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        _published_contract_economics_coverage,
    )

    row = _contract_economics_row("BRM6", fx_rate_to_rub=90.0)
    row["quote_currency"] = "USD"
    flags = json.loads(row["source_flags_json"])
    if scenario:
        row.update(official_initial_margin=None, model_quality="scenario_no_k")
        flags["margin_timeline"][0]["quality"] = "scenario_no_k"
    flags.update(fx_available_ts=published, fx_capture_ts=received)
    row["source_flags_json"] = json.dumps(flags)
    _write_contract_economics_table(
        tmp_path / "canonical_contract_economics.delta", contract_ids=(), additional_rows=(row,)
    )
    coverage = _published_contract_economics_coverage(
        canonical_economics_root=tmp_path,
        source_error=baseline_module.EconomicsSourceUnavailable(
            target_session_date="2026-07-11",
            required_contract_ids=("BRM6",),
            missing_sources=("indicative_fx",),
        ),
    )
    assert (coverage["status"] == "PASS") is accepted


@pytest.mark.parametrize(
    "defect",
    [
        "gap",
        "short",
        "overlap",
        "legacy",
        "source",
        "hash",
        "amount",
        "official",
        "carry",
        "blocked",
        "no_close",
        "overnight",
        "wrong_day",
        "valid",
    ],
)
def test_reuse_requires_complete_no_k_timeline(tmp_path, defect):
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        _published_contract_economics_coverage,
    )

    row = _contract_economics_row("BRM6")
    flags = json.loads(row["source_flags_json"])
    a = flags["margin_timeline"][0]
    b = dict(a, start_us=a["start_us"] + 3_600_000_000, amount=1500.0, source_hash="c" * 64)
    a["end_us"] = b["start_us"]
    flags["margin_timeline"].append(b)
    if defect == "gap":
        b["start_us"] += 1
    if defect == "overlap":
        b["start_us"] -= 1
    if defect == "short":
        b["end_us"] -= 1
    if defect == "legacy":
        row["margin_calibration_factor"] = 1.0
    if defect == "source":
        b.pop("source_hash")
    if defect == "hash":
        row.pop("source_document_hashes_json")
    if defect == "amount":
        a["amount"] = 999.0
    if defect == "official":
        row["official_initial_margin"] = 999.0
    if defect == "blocked":
        flags["execution_admissible"] = False
    if defect == "no_close":
        flags.pop("margin_session_end")
    if defect in ("overnight", "wrong_day"):
        b["end_us"] += 86_400_000_000
    if defect == "wrong_day":
        flags["margin_session_end"] = "2026-07-12T20:50:00.000001Z"
    row["source_flags_json"] = json.dumps(flags)
    _write_contract_economics_table(
        tmp_path / "canonical_contract_economics.delta", contract_ids=(), additional_rows=(row,)
    )
    coverage = _published_contract_economics_coverage(
        canonical_economics_root=tmp_path,
        source_error=baseline_module.EconomicsSourceUnavailable(
            target_session_date="2026-07-12" if defect == "carry" else "2026-07-11",
            required_contract_ids=("BRM6",),
            missing_sources=("rms_limits",),
        ),
    )
    assert (coverage["status"] == "PASS") is (defect == "valid")


@pytest.mark.parametrize("problem", ["stale", "ambiguous"])
def test_economics_scoped_reuse_retains_quality_rejection(tmp_path, problem):
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        reuse_published_economics_after_source_unavailable,
    )

    root = tmp_path / "economics"
    extra = (
        (_contract_economics_row("BRM6", effective_from_ts="2026-07-11T07:00:00Z"),)
        if problem == "ambiguous"
        else ()
    )
    _write_contract_economics_table(
        root / "canonical_contract_economics.delta",
        contract_ids=("BRM6",),
        effective_session_date="2026-07-15" if problem == "stale" else "2026-07-11",
        effective_from_ts="2026-07-15T06:00:00Z" if problem == "stale" else "2026-07-11T06:00:00Z",
        effective_to_ts="2026-07-16T06:00:00Z",
        additional_rows=extra,
    )
    error = baseline_module.EconomicsSourceUnavailable(
        target_session_date="2026-07-15" if problem == "stale" else "2026-07-11",
        required_contract_ids=("BRM6",),
        missing_sources=("rms_limits",),
    )
    with pytest.raises(RuntimeError, match="published economics coverage failed"):
        reuse_published_economics_after_source_unavailable(
            canonical_economics_root=root,
            evidence_dir=tmp_path / "evidence",
            run_id="invalid",
            source_error=error,
        )
    report = json.loads((tmp_path / "evidence" / "contract-economics-report.json").read_text())
    invalid = report["published_coverage"]["invalid_contracts"]["BRM6"]
    assert invalid == (
        ["source_age_days=5"] if problem == "stale" else ["ambiguous_active_intervals=2"]
    )


@pytest.mark.parametrize("source_day", [date(2026, 7, 11), date(2026, 7, 13)])
def test_native_history_source_failure_preserves_real_fixture_renewal(
    tmp_path, monkeypatch, source_day
):
    from types import SimpleNamespace

    _patch_common_inputs(monkeypatch, [])
    paths = {name: tmp_path / f"{name}.delta" for name in ("raw", "prepared", "oi")}
    observed, forwarded = {}, {}

    def renew(**kwargs):
        forwarded.update(kwargs)
        refs = {}
        from trading_advisor_3000.product_plane.data_plane.moex.native_history_refresh import (
            write_changed_support_rows,
        )

        row = {
            "source_id": "moex-history",
            "board": "RFUD",
            "moex_secid": "BRM6",
            "trade_date": "2026-07-10",
            "source_document_hash": "official-row",
            "fetched_at_utc": "2026-07-11T10:00:00Z",
            "last_settle_price": 100.0,
        }
        columns = {key: "string" for key in row}
        columns.update(trade_date="date", fetched_at_utc="timestamp", last_settle_price="double")
        for name, path in paths.items():
            refs[name] = write_changed_support_rows(path, [row], columns=columns)
            assert set(refs[name]) == {
                "table_path",
                "table_id",
                "delta_version",
                "changed_rows",
                "previous_delta_version",
                "changed_keys",
            }
        observed.update(refs)
        return SimpleNamespace(
            observed_date_start="2026-07-10",
            observed_date_end="2026-07-10",
            admitted_date_end="2026-07-10",
            tables=refs,
            source_hash="fixture-history",
            current_crosscheck={},
        )

    monkeypatch.setattr(baseline_module, "refresh_native_history_support", renew)
    monkeypatch.setattr(
        baseline_module,
        "validate_contract_parameter_evidence",
        lambda *args: {"prepared_input_version": 0},
    )
    monkeypatch.setattr(baseline_module, "bind_contract_parameter_input", lambda *args: None)
    monkeypatch.setattr(
        baseline_module, "renew_contract_parameter_evidence", lambda value: ((), {})
    )
    write_raw = baseline_module._write_iss_economics_raw_tables

    def capture_raw(**kwargs):
        forwarded["persisted_fx"] = list(kwargs["fx_payloads"])
        return write_raw(**kwargs)

    monkeypatch.setattr(baseline_module, "_write_iss_economics_raw_tables", capture_raw)

    class Client:
        def fetch_futures_contract_snapshot(self):
            from trading_advisor_3000.product_plane.data_plane.moex.iss_client import (
                FuturesContractSnapshot,
            )

            return FuturesContractSnapshot(
                ({"SECID": "BRM6", "ASSETCODE": "BR", "IMTIME": "2026-07-11 10:00:00"},),
                source_day,
                (),
            )

        def fetch_futures_indicative_rates(self, **kwargs):
            return [{"secid": "USD/RUB", "tradedate": kwargs["date_till"].isoformat(), "rate": 80}]

        def fetch_futures_rms_limits(self, **kwargs):
            return []

        def fetch_futures_rms_staticparams(self, **kwargs):
            return []

    with pytest.raises(baseline_module.EconomicsSourceUnavailable) as captured:
        baseline_module.refresh_moex_contract_economics(
            client=Client(),
            universe=baseline_module.load_universe(tmp_path / "u"),
            mappings=baseline_module.load_mapping_registry(tmp_path / "m"),
            raw_economics_root=tmp_path / "raw-economics",
            canonical_economics_root=tmp_path / "economics",
            evidence_dir=tmp_path / "evidence",
            run_id="native-source-failure",
            ingest_till_utc="2026-07-10T21:00:00Z",
            changed_windows=[],
            refresh_window_days=7,
            economics_history_refresh=True,
            daily_open_interest_path=paths["oi"],
            economics_source_paths={"raw_contract_specs_path": paths["prepared"]},
            economics_calculation_options={
                "additional_contract_parameter_regimes": (),
                "contract_parameter_evidence": {},
            },
        )
    renewal = captured.value.native_history_renewal
    assert renewal["tables"] == observed
    assert forwarded["current_snapshot"].trade_date == source_day
    assert forwarded["persisted_fx"] == forwarded["dated_fx_rows"]
    assert max(row["tradedate"] for row in forwarded["persisted_fx"]) == "2026-07-10"
    assert (
        max(row["tradedate"] for row in forwarded["current_fx_rows"])
        == (source_day - timedelta(days=1)).isoformat()
    )
    assert renewal["source_hash"] == "fixture-history"
    assert renewal["tables"]["oi"]["delta_version"] == delta_table_version(paths["oi"])
    _write_contract_economics_table(
        tmp_path / "economics" / "canonical_contract_economics.delta", contract_ids=("BRM6",)
    )
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        reuse_published_economics_after_source_unavailable,
    )

    report = reuse_published_economics_after_source_unavailable(
        canonical_economics_root=tmp_path / "economics",
        evidence_dir=tmp_path / "evidence",
        run_id="native-source-failure",
        source_error=captured.value,
    )
    assert report["status"] == "PASS-NOOP"
    assert report["native_history_renewal"]["tables"] == observed


@pytest.mark.parametrize("mutated", ["raw", "canonical"])
def test_unreported_native_commit_cannot_be_certified_by_next_raw_noop(
    tmp_path, monkeypatch, mutated
):
    from deltalake import DeltaTable, write_deltalake

    from trading_advisor_3000.product_plane.common import data_snapshots as storage
    from trading_advisor_3000.product_plane.research.data_snapshots import snapshot_registry
    from trading_advisor_3000.product_plane.research.refresh_scope import resolve_refresh_scope

    raw, canonical, provenance = _write_empty_baseline(tmp_path)
    _patch_common_inputs(monkeypatch, [])
    options = dict(
        mapping_registry_path=tmp_path / "mapping.yaml",
        universe_path=tmp_path / "universe.yaml",
        raw_table_path=raw,
        canonical_bars_path=canonical,
        canonical_provenance_path=provenance,
        evidence_dir=tmp_path / "evidence",
        timeframes={"5m"},
        ingest_till_utc="2026-04-22T00:00:00Z",
        refresh_window_days=7,
        contract_discovery_lookback_days=45,
        max_changed_window_days=10,
    )
    baseline_module.run_moex_baseline_update(**options, run_id="accepted")
    accepted = storage.current_snapshot(canonical.parent / ".data_snapshots")
    research_root = tmp_path / "research"
    registry = snapshot_registry(research_root, "nightly", "pit_active_front")
    research = storage.create_snapshot(
        tables=accepted["tables"],
        required_tables=list(accepted["tables"]),
        dataset_version="nightly",
        run_id="research",
        code_version="fixture",
        quality_checks={"fixture": "PASS"},
        parameters={"refresh_scope_version": 1, "timeframes": ["5m"]},
        parents=[accepted["snapshot_id"]],
    )
    storage.publish_snapshot(
        registry, storage.save_snapshot(registry, research), expected_current_id=None
    )
    target = raw if mutated == "raw" else canonical
    old = DeltaTable(str(target))
    write_deltalake(str(target), old.to_pyarrow_table(), mode="overwrite")
    assert DeltaTable(str(target)).version() > old.version()
    report = baseline_module.run_moex_baseline_update(**options, run_id="retry-after-lost-report")
    assert report["status"] == "PASS"  # Data can advance; Research must block.
    assert target.stem in report["unproven_starting_references"]
    current = storage.current_snapshot(canonical.parent / ".data_snapshots")
    assert current["parameters"]["downstream_scope"]["full_refresh"] is True
    scope = resolve_refresh_scope(
        data_manifest_path=Path(report["data_snapshot"]["snapshot_manifest_path"]),
        materialized_output_dir=research_root,
        dataset_version="nightly",
        timeframes=("5m",),
    )
    assert scope["outcome"] == "BLOCKED" and scope["reason"] == "unbounded_data_scope"
    assert storage.current_snapshot(registry)["snapshot_id"] == research["snapshot_id"]


def test_reuse_refuses_unpublished_economics_even_when_physical_coverage_is_valid(tmp_path):
    from trading_advisor_3000.product_plane.common.data_snapshots import (
        SnapshotUnavailableError,
        capture_table,
        create_snapshot,
        publish_snapshot,
        save_snapshot,
    )
    from trading_advisor_3000.product_plane.data_plane.moex.economics_reuse import (
        EconomicsSourceUnavailable,
        reuse_published_economics_after_source_unavailable,
    )

    root = tmp_path / "canonical/economics"
    table = root / "canonical_contract_economics.delta"
    _write_contract_economics_table(table, contract_ids=("BRM6",))
    reference = capture_table(table)
    manifest = create_snapshot(
        tables={"canonical_contract_economics": reference},
        required_tables=["canonical_contract_economics"],
        dataset_version="fixture",
        run_id="published",
        code_version="fixture",
        quality_checks={"fixture": "PASS"},
    )
    registry = root.parent / "moex/baseline-4y-current/.data_snapshots"
    publish_snapshot(registry, save_snapshot(registry, manifest), expected_current_id=None)
    _write_contract_economics_table(table, contract_ids=("BRM6",))
    with pytest.raises(SnapshotUnavailableError, match="selected publication"):
        reuse_published_economics_after_source_unavailable(
            canonical_economics_root=root,
            evidence_dir=tmp_path / "evidence",
            run_id="reuse",
            source_error=EconomicsSourceUnavailable(
                target_session_date="2026-07-11",
                required_contract_ids=("BRM6",),
                missing_sources=("rms_limits",),
            ),
        )


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "already_trading",
        "duplicate",
        "wrong_board",
        "wrong_flag",
        "wrong_page",
        "history",
        "missing_active",
        "no_publication",
        "wrong_cutoff",
        "no_weekend",
    ],
)
@pytest.mark.parametrize("delayed", [False, True])
def test_closed_weekend_economics_uses_accepted_pin_before_first_trade(tmp_path, fault, delayed):
    _check_closed_weekend_economics(tmp_path, fault, delayed)


@pytest.mark.parametrize(
    "fault",
    [
        "closed_catalog_absent",
        "closed_catalog_short",
        "disappeared_active",
        "closed_calendar_conflict",
        "observed_card_conflict",
        "source_before_target",
    ],
)
def test_delayed_weekend_requires_the_original_contract_catalog(tmp_path, fault):
    _check_closed_weekend_economics(tmp_path, fault, True)


def _check_closed_weekend_economics(tmp_path, fault, delayed):
    import hashlib

    from trading_advisor_3000.product_plane.common import data_snapshots as snapshots
    from trading_advisor_3000.product_plane.data_plane.delta_runtime import write_delta_table_rows
    from trading_advisor_3000.product_plane.data_plane.moex import economics_reuse as reuse

    root = tmp_path / "canonical/economics"
    money = root / "canonical_contract_economics.delta"
    _write_contract_economics_table(money, contract_ids=("BRM6",))
    pin = snapshots.capture_table(money)
    registry = root.parent / "moex/baseline-4y-current/.data_snapshots"
    if fault != "no_publication":
        parent = snapshots.create_snapshot(
            tables={"canonical_contract_economics": pin},
            required_tables=["canonical_contract_economics"],
            dataset_version="fixture",
            run_id="published",
            code_version="fixture",
            quality_checks={"fixture": "PASS"},
        )
        snapshots.publish_snapshot(
            registry, snapshots.save_snapshot(registry, parent), expected_current_id=None
        )
    day, first = "2026-07-11", "2026-07-13"
    pages = [
        {
            "page_start": 0,
            "securities_sha256": "b" * 64,
            "dataversion": {
                "trade_date": day,
                "trade_session_date": first,
                "seqnum": 3,
                "data_version": 1,
            },
            "session_calendar": {
                "id": 1,
                "engine": "futures",
                "reason": "W",
                "is_traded": 1,
                "date": day,
                "trade_session_date": first,
            },
        }
    ]
    if fault == "no_weekend":
        pages[0].pop("session_calendar")
    card = {"SECID": "BRN6", "BOARDID": "RFUD", "NEW_INSTRUMENT": 1, "FRSTTRADE": first}
    if fault == "wrong_flag":
        card["NEW_INSTRUMENT"] = True
    if fault == "already_trading":
        card["FRSTTRADE"] = day
    if fault == "wrong_board":
        card["BOARDID"] = "OTHER"
    card_json = json.dumps(card, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(card_json.encode("utf-8")).hexdigest()
    row = dict(
        moex_secid="BRN6",
        board="RFUD",
        source_id="moex_iss_futures_securities",
        trade_date=day,
        source_document_id=f"snapshot:BRN6:{day}",
        source_document_hash=digest,
        raw_payload_json=card_json,
        snapshot_metadata_json=json.dumps([] if fault == "wrong_page" else pages),
    )
    rows = [row]
    if fault == "history":
        rows.append(
            {
                **row,
                "trade_date": "2026-07-10",
                "source_id": "moex_iss_history_forts_securities_unmodified",
            }
        )
    if fault == "duplicate":
        rows.append(dict(row))
    refs = {}
    for name in ("raw", "prepared", "oi"):
        path = tmp_path / (name + ".delta")
        write_delta_table_rows(
            table_path=path,
            rows=rows,
            columns={**dict.fromkeys(row, "string"), "trade_date": "date"},
        )
        refs[name] = snapshots.capture_table(path)
    if delayed:
        from copy import deepcopy

        observation = "2026-07-10" if fault == "source_before_target" else "2026-07-12"
        observed_pages = deepcopy(pages)
        observed_pages[0]["dataversion"]["trade_date"] = observation
        if "session_calendar" in observed_pages[0]:
            observed_pages[0]["session_calendar"]["date"] = observation
        # The closed-day catalog must still contain every independently checked contract.
        active_card = {"SECID": "BRM6", "BOARDID": "RFUD", "FRSTTRADE": "2026-06-01"}
        active_json = json.dumps(active_card, sort_keys=True, separators=(",", ":"))
        active = {
            **row,
            "moex_secid": "BRM6",
            "source_document_id": f"snapshot:BRM6:{day}",
            "source_document_hash": hashlib.sha256(active_json.encode()).hexdigest(),
            "raw_payload_json": active_json,
        }
        rows.append(active)
        rows.extend(
            {
                **record,
                "trade_date": observation,
                "source_document_id": f"snapshot:{record['moex_secid']}:{observation}",
                "snapshot_metadata_json": json.dumps(observed_pages),
            }
            for record in (row, active)
        )
        if fault == "closed_catalog_absent":
            rows = [r for r in rows if r["trade_date"] != day]
        if fault == "closed_catalog_short":
            rows = [r for r in rows if r["trade_date"] != day or r["moex_secid"] != "BRM6"]
        if fault == "disappeared_active":
            old_card = {**active_card, "SECID": "BRU6"}
            old_json = json.dumps(old_card, sort_keys=True, separators=(",", ":"))
            rows.append(
                {
                    **active,
                    "moex_secid": "BRU6",
                    "source_document_id": f"snapshot:BRU6:{day}",
                    "raw_payload_json": old_json,
                    "source_document_hash": hashlib.sha256(old_json.encode()).hexdigest(),
                }
            )
        if fault == "closed_calendar_conflict":
            bad_pages = deepcopy(pages)
            bad_pages[0]["session_calendar"]["trade_session_date"] = "2026-07-14"
            for r in rows:
                if r["trade_date"] == day:
                    r["snapshot_metadata_json"] = json.dumps(bad_pages)
        if fault == "observed_card_conflict":
            bad_json = json.dumps(
                {**card, "FRSTTRADE": "2026-07-14"}, sort_keys=True, separators=(",", ":")
            )
            for r in rows:
                if r["trade_date"] == observation and r["moex_secid"] == "BRN6":
                    r.update(
                        raw_payload_json=bad_json,
                        source_document_hash=hashlib.sha256(bad_json.encode()).hexdigest(),
                    )
        for name in ("raw", "prepared", "oi"):
            path = tmp_path / (name + ".delta")
            write_delta_table_rows(
                table_path=path,
                rows=rows,
                columns={**dict.fromkeys(row, "string"), "trade_date": "date"},
            )
            refs[name] = snapshots.capture_table(path)
    required = ["BRM6", "BRN6"]
    if fault == "missing_active":
        required.append("BRU6")
    exc = reuse.EconomicsSourceUnavailable(
        target_session_date=day,
        required_contract_ids=required,
        missing_sources=["rms_limits", "rms_staticparams"],
    )
    exc.native_history_renewal = {
        "tables": refs,
        "current_crosscheck": {
            "status": "PASS",
            "source_trade_date": observation if delayed else day,
            "source_audit": {"pages": observed_pages if delayed else pages},
            "contracts": [{"secid": s} for s in required],
        },
    }

    def update():
        return reuse.reuse_published_economics_after_source_unavailable(
            canonical_economics_root=root,
            evidence_dir=tmp_path / "report",
            run_id="fixture",
            source_error=exc,
            ingest_till_utc="2026-07-12T21:00:00Z"
            if fault == "wrong_cutoff"
            else day + "T21:00:00Z",
        )

    if fault:
        with pytest.raises(RuntimeError, match="BRU6" if fault == "missing_active" else "BRN6"):
            update()
    else:
        for _ in range(2):
            report = update()
            coverage = report["published_coverage"]
            assert report["status"] == "PASS-NOOP"
            assert (
                coverage["catalog_contracts"],
                coverage["required_contracts"],
                coverage["covered_contracts"],
            ) == (2, 1, 1)
            assert coverage["deferred_prelistings"]["BRN6"]["source_document_hash"] == digest
            listing = coverage["deferred_prelistings"]["BRN6"]
            assert listing["closed_date"] == day
            assert listing["observation_date"] == (observation if delayed else day)
            assert listing["closed_session_calendar"] == pages[0]["session_calendar"]
            assert coverage["published_snapshot_id"] == parent["snapshot_id"]
            assert coverage["table_reference"] == pin
    assert snapshots.capture_table(money) == pin
