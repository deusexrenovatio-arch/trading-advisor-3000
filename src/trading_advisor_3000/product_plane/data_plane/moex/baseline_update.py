from __future__ import annotations

# ruff: noqa: E501
import hashlib
import json
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from trading_advisor_3000.product_plane.common.data_snapshots import (
    assert_tables_unchanged,
    capture_table,
    current_snapshot,
    materialization_snapshot_scope,
    runtime_provenance,
)
from trading_advisor_3000.product_plane.contracts import Timeframe
from trading_advisor_3000.product_plane.data_plane.data_snapshots import (
    accepted_data_snapshot_id,
    capture_data_inputs,
    data_input_snapshot,
    publish_data_snapshot,
)
from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    has_delta_log,
    read_filtered_delta_table_rows,
    replace_delta_table_rows,
)
from trading_advisor_3000.product_plane.data_plane.moex.contract_parameter_continuation import (
    bind_contract_parameter_input,
    renew_contract_parameter_evidence,
    validate_contract_parameter_evidence,
)
from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    moex_economics_store_contract,
)

from .economics_cutover import serialize_economics_refresh
from .economics_reuse import (
    EconomicsSourceUnavailable,
    reuse_published_economics_after_source_unavailable,
)
from .foundation import (
    DEFAULT_CONTRACT_DISCOVERY_STEP_DAYS,
    DEFAULT_REFRESH_OVERLAP_MINUTES,
    SOURCE_INTERVAL_BY_TARGET_TIMEFRAME,
    DiscoveryRecord,
    _append_progress_event,
    _select_active_mappings_for_universe,
    _sorted_target_timeframes,
    _source_timeframe_label,
    _write_coverage_artifacts,
    discover_coverage,
    ingest_moex_baseline_window,
    load_mapping_registry,
    load_universe,
    validate_mapping_registry,
    validate_universe_mapping_alignment,
)
from .historical_canonical_route import (
    CANONICAL_MERGE_SCOPED_DELETE_INSERT,
    TARGET_MINUTES_BY_TIMEFRAME,
    run_historical_canonical_route,
)
from .historical_route_contracts import (
    STATUS_PASS,
    STATUS_PASS_NOOP,
    changed_windows_hash_sha256,
    normalize_changed_windows,
)
from .iss_client import MoexISSClient
from .native_history_refresh import refresh_native_history_support
from .session_schedule import (
    DEFAULT_PUBLIC_RULE_CATALOG_PATH,
    materialize_reconstructed_session_schedule_for_changed_windows,
)
from .storage_roots import CANONICAL_BASELINE_SESSION_INTERVALS_FILENAME

BASELINE_UPDATE_REPORT_FILENAME = "baseline-update-report.json"
PENDING_CHANGED_WINDOWS_FILENAME = "pending-changed-windows.json"
CANONICAL_REFRESH_HEARTBEAT_FILENAME = "canonical-refresh-heartbeat.json"
CANONICAL_REFRESH_HEARTBEAT_INTERVAL_SECONDS = 30.0
RAW_SESSION_SCHEDULE_FILENAME = "raw_moex_session_schedule.delta"
SESSION_SCHEDULE_MODE_AUTO_RECONSTRUCTED = "auto_reconstructed"
BASELINE_COVERAGE_MODE_LOCAL_TAIL = "local_tail"
BASELINE_COVERAGE_MODE_LIVE_DISCOVERY = "live_discovery"
BASELINE_COVERAGE_MODES = {
    BASELINE_COVERAGE_MODE_LOCAL_TAIL,
    BASELINE_COVERAGE_MODE_LIVE_DISCOVERY,
}
BASELINE_UPDATE_HOT_TABLE_RUNTIME = "spark_delta_raw_tail+spark_delta_canonical"
ECONOMICS_REFRESH_MODE_SKIP = "skip"
ECONOMICS_REFRESH_MODE_REFRESH = "refresh"
ECONOMICS_REFRESH_MODES = {
    ECONOMICS_REFRESH_MODE_SKIP,
    ECONOMICS_REFRESH_MODE_REFRESH,
}
LOCAL_TAIL_ROLL_MAP_LOOKBACK_DAYS = 45
LOCAL_TAIL_MAX_ROLL_MAP_AGE_DAYS = 7
LOCAL_TAIL_MAX_COVERAGE_AGE_DAYS = 3
BASELINE_TAIL_REQUEST_TIMEOUT_SECONDS = 6.0
BASELINE_TAIL_REQUEST_MAX_RETRIES = 1
BASELINE_TAIL_REQUEST_RETRY_BACKOFF_SECONDS = 0.5
BASELINE_TAIL_REQUEST_RETRY_JITTER_RATIO = 0.0
DEFAULT_CF_CATCH_UP_TIMEFRAMES = ("15m", "1h", "4h", "1d")
DEFAULT_CF_CATCH_UP_OVERLAP_MINUTES = DEFAULT_REFRESH_OVERLAP_MINUTES


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _read_json_object(path: Path) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"json payload must be object: {path.as_posix()}")
    return payload


def _write_json(path: Path, payload: dict[str, object] | list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _start_canonical_refresh_heartbeat(
    *,
    heartbeat_path: Path,
    run_id: str,
    interval_seconds: float = CANONICAL_REFRESH_HEARTBEAT_INTERVAL_SECONDS,
) -> Callable[[str, Mapping[str, object] | None], None]:
    started_at_utc = _utc_now_iso()
    stop_event = threading.Event()
    lock = threading.Lock()
    heartbeat_count = 0

    def _write(status: str, extra: Mapping[str, object] | None = None) -> None:
        nonlocal heartbeat_count
        with lock:
            heartbeat_count += 1
            payload: dict[str, object] = {
                "step": "canonical_refresh",
                "run_id": run_id,
                "status": status,
                "started_at_utc": started_at_utc,
                "heartbeat_at_utc": _utc_now_iso(),
                "heartbeat_count": heartbeat_count,
            }
            payload.update(dict(extra or {}))
            _write_json(heartbeat_path, payload)

    _write("RUNNING")

    def _loop() -> None:
        while not stop_event.wait(interval_seconds):
            _write("RUNNING")

    thread = threading.Thread(
        target=_loop,
        name=f"ta3000-canonical-refresh-heartbeat-{run_id}",
        daemon=True,
    )
    thread.start()

    def _stop(status: str, extra: Mapping[str, object] | None = None) -> None:
        stop_event.set()
        thread.join(timeout=max(1.0, interval_seconds))
        final_payload = dict(extra or {})
        final_payload["completed_at_utc"] = _utc_now_iso()
        _write(status, final_payload)

    return _stop


def _block_completed_run_id_unless_retry(
    *, run_dir: Path, run_id: str, allow_run_id_retry: bool
) -> None:
    if allow_run_id_retry:
        return
    completed_report_path = run_dir / BASELINE_UPDATE_REPORT_FILENAME
    if completed_report_path.exists():
        raise RuntimeError(
            f"run_id `{run_id}` already has a completed baseline update report: "
            f"{completed_report_path.as_posix()}; use an explicit retry run_id"
        )


def _load_pending_changed_windows(path: Path) -> list[dict[str, object]]:
    if not path.exists():
        return []
    payload = _read_json_object(path)
    raw = payload.get("changed_windows", [])
    if not isinstance(raw, list):
        raise ValueError(
            f"pending changed windows payload must contain list `changed_windows`: {path.as_posix()}"
        )
    return normalize_changed_windows(raw)


def _write_pending_changed_windows(
    *,
    path: Path,
    run_id: str,
    changed_windows: list[dict[str, object]],
    reason: str,
) -> None:
    normalized = normalize_changed_windows(changed_windows)
    existing = _read_json_object(path) if path.exists() else {}
    if not normalized and not existing.get("support_changed_keys"):
        path.unlink(missing_ok=True)
        return
    _write_json(
        path,
        {
            **existing,
            "status": "PENDING",
            "run_id": run_id,
            "reason": reason,
            "changed_windows": normalized,
            "updated_at_utc": _utc_now_iso(),
        },
    )


def _merge_changed_windows(
    *,
    pending: list[dict[str, object]],
    current: list[dict[str, object]],
) -> list[dict[str, object]]:
    return normalize_changed_windows([*pending, *current])


def _parse_utc_timestamp(value: object, *, field_name: str) -> datetime:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{field_name} must be non-empty")
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _utc_iso(value: datetime) -> str:
    return value.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _sha256_json(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _cf_catch_up_timeframes(timeframes: Sequence[str] | None) -> tuple[str, ...]:
    normalized = tuple(
        dict.fromkeys(str(item).strip() for item in (timeframes or ()) if str(item).strip())
    )
    return normalized or DEFAULT_CF_CATCH_UP_TIMEFRAMES


def _baseline_update_timeframes(timeframes: Sequence[str] | set[str] | str) -> set[str]:
    raw_items = timeframes.split(",") if isinstance(timeframes, str) else timeframes
    normalized = {str(item).strip() for item in raw_items if str(item).strip()}
    if not normalized:
        raise ValueError("timeframes must not be empty")
    unknown = sorted(item for item in normalized if item not in SOURCE_INTERVAL_BY_TARGET_TIMEFRAME)
    if unknown:
        joined = ", ".join(unknown)
        raise ValueError(f"unsupported baseline update timeframes: {joined}")
    return normalized


def _cf_catch_up_window_hash(window: dict[str, object]) -> str:
    return _sha256_json(
        {
            "instrument_id": window["instrument_id"],
            "timeframe": window["timeframe"],
            "start_ts": window["start_ts"],
            "end_ts": window["end_ts"],
            "overlap_minutes": window["overlap_minutes"],
            "source_changed_windows": window["source_changed_windows"],
        }
    )


def _build_cf_catch_up_report(
    *,
    changed_windows: list[dict[str, object]],
    refresh_overlap_minutes: int,
    cf_catch_up_overlap_minutes: int | None,
    cf_catch_up_timeframes: Sequence[str] | None,
) -> dict[str, object]:
    if refresh_overlap_minutes < 0:
        return {
            "status": "BLOCKED",
            "blocked_reason": "refresh_overlap_minutes_must_be_non_negative",
            "overlap_minutes": refresh_overlap_minutes,
            "target_timeframes": list(_cf_catch_up_timeframes(cf_catch_up_timeframes)),
            "windows": [],
            "windows_hash_sha256": _sha256_json([]),
        }

    requested_overlap = (
        DEFAULT_CF_CATCH_UP_OVERLAP_MINUTES
        if cf_catch_up_overlap_minutes is None
        else int(cf_catch_up_overlap_minutes)
    )
    if requested_overlap < 0:
        return {
            "status": "BLOCKED",
            "blocked_reason": "cf_catch_up_overlap_minutes_must_be_non_negative",
            "overlap_minutes": requested_overlap,
            "target_timeframes": list(_cf_catch_up_timeframes(cf_catch_up_timeframes)),
            "windows": [],
            "windows_hash_sha256": _sha256_json([]),
        }

    target_timeframes = _cf_catch_up_timeframes(cf_catch_up_timeframes)
    overlap_minutes = max(refresh_overlap_minutes, requested_overlap)
    normalized_source_windows = normalize_changed_windows(changed_windows)
    if not normalized_source_windows:
        return {
            "status": "NOOP",
            "overlap_minutes": overlap_minutes,
            "target_timeframes": list(target_timeframes),
            "windows": [],
            "source_changed_windows": [],
            "source_changed_windows_hash_sha256": changed_windows_hash_sha256([]),
            "windows_hash_sha256": _sha256_json([]),
        }

    candidates: list[dict[str, object]] = []
    for source_window in normalized_source_windows:
        source_start = _parse_utc_timestamp(
            source_window["window_start_utc"],
            field_name="changed_window.window_start_utc",
        )
        source_end = _parse_utc_timestamp(
            source_window["window_end_utc"],
            field_name="changed_window.window_end_utc",
        )
        end_ts = _utc_iso(source_end)
        for timeframe in target_timeframes:
            # Canonical publication deletes target keys as far back as one
            # target bar before the source window. CF must replace that scope
            # too, including old bars that no longer exist in canonical.
            target_overlap = max(overlap_minutes, TARGET_MINUTES_BY_TIMEFRAME[Timeframe(timeframe)])
            start_ts = _utc_iso(source_start - timedelta(minutes=target_overlap))
            candidates.append(
                {
                    "instrument_id": str(source_window["internal_id"]),
                    "timeframe": timeframe,
                    "start_ts": start_ts,
                    "end_ts": end_ts,
                    "overlap_minutes": target_overlap,
                    "source_window_start_utc": source_window["window_start_utc"],
                    "source_window_end_utc": source_window["window_end_utc"],
                    "source_changed_windows": [dict(source_window)],
                }
            )

    merged: list[dict[str, object]] = []
    for candidate in sorted(
        candidates,
        key=lambda item: (
            str(item["instrument_id"]),
            str(item["timeframe"]),
            str(item["start_ts"]),
            str(item["end_ts"]),
        ),
    ):
        current = merged[-1] if merged else None
        same_scope = (
            current is not None
            and current["instrument_id"] == candidate["instrument_id"]
            and current["timeframe"] == candidate["timeframe"]
        )
        overlaps = bool(
            same_scope
            and _parse_utc_timestamp(candidate["start_ts"], field_name="cf_catch_up.start_ts")
            <= _parse_utc_timestamp(current["end_ts"], field_name="cf_catch_up.end_ts")
        )
        if not overlaps:
            merged.append(dict(candidate))
            continue

        if str(candidate["end_ts"]) > str(current["end_ts"]):
            current["end_ts"] = candidate["end_ts"]
        if str(candidate["source_window_start_utc"]) < str(current["source_window_start_utc"]):
            current["source_window_start_utc"] = candidate["source_window_start_utc"]
        if str(candidate["source_window_end_utc"]) > str(current["source_window_end_utc"]):
            current["source_window_end_utc"] = candidate["source_window_end_utc"]
        current["source_changed_windows"] = normalize_changed_windows(
            [
                *list(current["source_changed_windows"]),
                *list(candidate["source_changed_windows"]),
            ]
        )

    for window in merged:
        window["source_changed_window_count"] = len(list(window["source_changed_windows"]))
        window["window_hash_sha256"] = _cf_catch_up_window_hash(window)

    return {
        "status": "READY",
        "overlap_minutes": overlap_minutes,
        "target_timeframes": list(target_timeframes),
        "windows": merged,
        "source_changed_windows": normalized_source_windows,
        "source_changed_windows_hash_sha256": changed_windows_hash_sha256(
            normalized_source_windows
        ),
        "windows_hash_sha256": _sha256_json(merged),
    }


def _baseline_raw_report_for_canonical(
    *,
    raw_report: dict[str, object],
    merged_changed_windows: list[dict[str, object]],
) -> dict[str, object]:
    payload = dict(raw_report)
    normalized_windows = normalize_changed_windows(merged_changed_windows)
    payload["changed_windows"] = normalized_windows
    payload["changed_windows_hash_sha256"] = changed_windows_hash_sha256(normalized_windows)
    if normalized_windows and str(payload.get("status", "")).strip() == STATUS_PASS_NOOP:
        payload["status"] = STATUS_PASS
    return payload


def _materialize_baseline_session_schedule(
    *,
    run_dir: Path,
    run_id: str,
    raw_table_path: Path,
    canonical_session_intervals_path: Path,
    canonical_closed_session_dates_path: Path,
    mappings: Sequence[object],
    changed_windows: list[dict[str, object]],
) -> dict[str, object]:
    raw_schedule_path = raw_table_path.parent / RAW_SESSION_SCHEDULE_FILENAME
    report_path = run_dir / "session-schedule-report.json"
    report = dict(
        materialize_reconstructed_session_schedule_for_changed_windows(
            changed_windows=changed_windows,
            mappings=mappings,
            raw_table_path=raw_table_path,
            raw_schedule_path=raw_schedule_path,
            canonical_session_intervals_path=canonical_session_intervals_path,
            canonical_closed_session_dates_path=canonical_closed_session_dates_path,
            rule_catalog_path=DEFAULT_PUBLIC_RULE_CATALOG_PATH,
            allow_candle_inference=True,
        )
    )
    report["run_id"] = run_id
    report["step"] = "moex_baseline_session_schedule"
    report.setdefault("raw_schedule_path", raw_schedule_path.as_posix())
    report.setdefault(
        "canonical_session_intervals_path",
        canonical_session_intervals_path.as_posix(),
    )
    report["report_path"] = report_path.as_posix()
    _write_json(report_path, report)
    return report


def _economics_columns(table_name: str) -> dict[str, str]:
    return dict(moex_economics_store_contract()[table_name]["columns"])


def _economics_trade_date(ingest_till_utc: str) -> datetime:
    return datetime.fromisoformat(ingest_till_utc.replace("Z", "+00:00")).astimezone(UTC)


def _economics_payload_trade_date(
    payload: Mapping[str, object],
    *,
    fallback_trade_date: date,
    include_imtime: bool = False,
) -> date:
    keys = ["tradedate", "TRADEDATE", "trade_date"]
    if include_imtime:
        keys.extend(("IMTIME", "imtime"))
    for key in keys:
        value = payload.get(key)
        if value is None or value == "":
            continue
        if isinstance(value, datetime):
            return value.astimezone(UTC).date() if value.tzinfo else value.date()
        if isinstance(value, date):
            return value
        try:
            return date.fromisoformat(str(value).strip()[:10])
        except ValueError:
            continue
    return fallback_trade_date


def _contract_snapshot_trade_date(
    payloads: Sequence[Mapping[str, object]],
    *,
    fallback_trade_date: date,
) -> date:
    explicit_dates = [
        _economics_payload_trade_date(payload, fallback_trade_date=fallback_trade_date)
        for payload in payloads
        if any(
            payload.get(key) not in (None, "") for key in ("tradedate", "TRADEDATE", "trade_date")
        )
    ]
    if explicit_dates:
        return max(explicit_dates)

    imtime_dates = [
        _economics_payload_trade_date(
            payload,
            fallback_trade_date=fallback_trade_date,
            include_imtime=True,
        )
        for payload in payloads
        if any(payload.get(key) not in (None, "") for key in ("IMTIME", "imtime"))
    ]
    if imtime_dates:
        return max(imtime_dates)
    return fallback_trade_date


def _payload_value(payload: Mapping[str, object], *keys: str) -> object:
    for key in keys:
        value = payload.get(key)
        if value is not None and value != "":
            return value
    return None


def _raw_payload_json(payload: Mapping[str, object]) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def _delta_string_literal(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _trade_date_replace_predicate(
    rows: Sequence[Mapping[str, object]], *, fallback_trade_date: date
) -> str:
    trade_dates = sorted(
        {
            str(row.get("trade_date") or fallback_trade_date.isoformat()).strip()[:10]
            for row in rows
            if str(row.get("trade_date") or fallback_trade_date.isoformat()).strip()
        }
    )
    if not trade_dates:
        trade_dates = [fallback_trade_date.isoformat()]
    if len(trade_dates) == 1:
        return f"trade_date = {_delta_string_literal(trade_dates[0])}"
    joined = ", ".join(_delta_string_literal(item) for item in trade_dates)
    return f"trade_date IN ({joined})"


def _deduplicate_rows_by_key(
    rows: list[dict[str, object]], *, key_columns: tuple[str, ...]
) -> list[dict[str, object]]:
    seen: set[tuple[object, ...]] = set()
    deduplicated: list[dict[str, object]] = []
    for row in rows:
        key = tuple(row.get(column_name) for column_name in key_columns)
        if key in seen:
            continue
        seen.add(key)
        deduplicated.append(row)
    return deduplicated


def _required_economics_contract_ids(
    *,
    universe: Sequence[object],
    mappings: Sequence[object],
    contract_payloads: Sequence[Mapping[str, object]],
) -> tuple[str, ...] | None:
    # Legacy unscoped callers retain full-catalog admission.
    if not universe and not mappings:
        return None
    symbols = {symbol.internal_id: symbol for symbol in universe if symbol.is_active}
    selected = _select_active_mappings_for_universe(list(universe), list(mappings))
    if not symbols or {mapping.internal_id for mapping in selected} != set(symbols):
        raise ValueError("economics refresh requires a complete active universe/mapping scope")
    required = set()
    missing = []
    for mapping in selected:
        symbol = symbols[mapping.internal_id]
        assets = {str(code).strip().upper() for code in symbol.moex_asset_codes}
        matches = {
            str(payload.get("SECID") or payload.get("secid") or "").strip()
            for payload in contract_payloads
            if (
                str(payload.get("ASSETCODE") or payload.get("assetcode") or "").strip().upper()
                in assets
                if assets
                else str(payload.get("SECID") or payload.get("secid") or "").strip()
                == mapping.moex_secid
            )
        } - {""}
        if not matches:
            missing.append(mapping.internal_id)
        required.update(matches)
    if missing:
        raise ValueError(
            f"economics current securities missing configured instruments: {', '.join(missing)}"
        )
    return tuple(sorted(required))


def _write_iss_economics_raw_tables(
    *,
    client: MoexISSClient,
    raw_economics_root: Path,
    ingest_till_utc: str,
    contract_payloads: Sequence[Mapping[str, object]] | None = None,
    fx_payloads: Sequence[Mapping[str, object]] | None = None,
    write_contract_snapshot: bool = True,
    required_contract_ids: Sequence[str] | None = None,
) -> dict[str, object]:
    trade_datetime = _economics_trade_date(ingest_till_utc)
    trade_date = trade_datetime.date()
    fetched_at_utc = _utc_now_iso()
    contract_payloads = (
        client.fetch_futures_contract_securities()
        if contract_payloads is None
        else list(contract_payloads)
    )
    contract_snapshot_trade_date = _contract_snapshot_trade_date(
        contract_payloads,
        fallback_trade_date=trade_date,
    )
    contract_payload_rows = [
        (
            payload,
            contract_snapshot_trade_date,
        )
        for payload in contract_payloads
    ]
    economics_source_dates = sorted({row_trade_date for _, row_trade_date in contract_payload_rows})
    if not economics_source_dates:
        economics_source_dates = [trade_date]
    fetch_fx = fx_payloads is None
    fx_payloads = list(fx_payloads or [])
    rms_limits_payloads: list[dict[str, object]] = []
    rms_staticparams_payloads: list[dict[str, object]] = []
    for source_trade_date in economics_source_dates:
        if fetch_fx:
            fx_payloads.extend(
                client.fetch_futures_indicative_rates(
                    date_from=source_trade_date,
                    date_till=source_trade_date,
                )
            )
        rms_limits_payloads.extend(client.fetch_futures_rms_limits(trade_date=source_trade_date))
        rms_staticparams_payloads.extend(
            client.fetch_futures_rms_staticparams(trade_date=source_trade_date)
        )
    contract_rows = []
    for payload, row_trade_date in contract_payload_rows:
        secid = str(payload.get("SECID") or payload.get("secid") or "").strip()
        if not secid:
            continue
        contract_rows.append(
            {
                "source_id": "moex_iss_forts_securities",
                "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
                "source_document_id": f"{secid}-{row_trade_date.isoformat()}",
                "source_document_hash": _sha256_json(payload),
                "fetched_at_utc": fetched_at_utc,
                "engine": "futures",
                "market": "forts",
                "board": str(payload.get("BOARDID") or "RFUD"),
                "moex_secid": secid,
                "trade_date": row_trade_date.isoformat(),
                "assetcode": str(payload.get("ASSETCODE") or payload.get("assetcode") or ""),
                "contract_shortname": str(payload.get("SHORTNAME") or ""),
                "last_trade_date": payload.get("LASTTRADEDATE"),
                "last_del_date": payload.get("LASTDELDATE"),
                "min_step": payload.get("MINSTEP"),
                "lot_volume": payload.get("LOTVOLUME"),
                "official_step_price": payload.get("STEPPRICE"),
                "official_initial_margin": payload.get("INITIALMARGIN"),
                "last_settle_price": payload.get("LASTSETTLEPRICE"),
                "raw_payload_json": _raw_payload_json(payload),
            }
        )
    contract_rows = _deduplicate_rows_by_key(
        contract_rows,
        key_columns=("source_document_id", "source_document_hash"),
    )
    fx_rows = []
    for payload in fx_payloads:
        fx_pair = str(payload.get("secid") or payload.get("SECID") or "").strip()
        if not fx_pair:
            continue
        row_trade_date = str(payload.get("tradedate") or trade_date.isoformat())[:10]
        clearing_type = str(payload.get("clearing") or payload.get("clearing_type") or "mc").lower()
        fx_rows.append(
            {
                "source_id": "moex_iss_indicative_rates",
                "source_url": (
                    "https://iss.moex.com/iss/statistics/engines/futures/markets/"
                    "indicativerates/securities.json"
                ),
                "source_document_id": f"{fx_pair}-{row_trade_date}-{clearing_type}",
                "source_document_hash": _sha256_json(payload),
                "fetched_at_utc": fetched_at_utc,
                "trade_date": row_trade_date,
                "trade_time": str(payload.get("tradetime") or ""),
                "fx_pair": fx_pair.upper(),
                "clearing_type": clearing_type,
                "rate": payload.get("rate") or payload.get("RATE"),
                "raw_payload_json": _raw_payload_json(payload),
            }
        )
    fx_rows = _deduplicate_rows_by_key(
        fx_rows,
        key_columns=("source_document_id", "source_document_hash"),
    )
    limits_rows = []
    for payload in rms_limits_payloads:
        assetcode = str(payload.get("assetcode") or payload.get("ASSETCODE") or "").strip()
        if not assetcode:
            raise ValueError("MOEX RMS limits row is missing assetcode")
        row_trade_date = str(payload.get("tradedate") or trade_date.isoformat())[:10]
        limits_rows.append(
            {
                "source_id": "moex_iss_rms_limits",
                "source_url": "https://iss.moex.com/iss/rms/engines/futures/objects/limits.json",
                "source_document_id": f"{assetcode}-{row_trade_date}-limits",
                "source_document_hash": _sha256_json(payload),
                "fetched_at_utc": fetched_at_utc,
                "trade_date": row_trade_date,
                "assetcode": assetcode.upper(),
                "mr1": _payload_value(payload, "mr1", "MR1"),
                "mr2": _payload_value(payload, "mr2", "MR2"),
                "mr3": _payload_value(payload, "mr3", "MR3"),
                "lk1": _payload_value(payload, "lk1", "LK1"),
                "lk2": _payload_value(payload, "lk2", "LK2"),
                "title": str(payload.get("title") or payload.get("TITLE") or ""),
                "group_title": str(payload.get("group_title") or payload.get("GROUP_TITLE") or ""),
                "update_time": payload.get("updatetime") or payload.get("update_time"),
                "raw_payload_json": _raw_payload_json(payload),
            }
        )
    limits_rows = _deduplicate_rows_by_key(
        limits_rows,
        key_columns=("source_document_id", "source_document_hash"),
    )
    staticparams_rows = []
    for payload in rms_staticparams_payloads:
        assetcode = str(payload.get("assetcode") or payload.get("ASSETCODE") or "").strip()
        if not assetcode:
            raise ValueError("MOEX RMS staticparams row is missing assetcode")
        row_trade_date = str(payload.get("tradedate") or trade_date.isoformat())[:10]
        staticparams_rows.append(
            {
                "source_id": "moex_iss_rms_staticparams",
                "source_url": (
                    "https://iss.moex.com/iss/rms/engines/futures/objects/staticparams.json"
                ),
                "source_document_id": f"{assetcode}-{row_trade_date}-staticparams",
                "source_document_hash": _sha256_json(payload),
                "fetched_at_utc": fetched_at_utc,
                "trade_date": row_trade_date,
                "assetcode": assetcode.upper(),
                "radius_pct": _payload_value(payload, "radius_pct", "radius", "RADIUS"),
                "update_time": payload.get("updatetime") or payload.get("update_time"),
                "raw_payload_json": _raw_payload_json(payload),
            }
        )
    staticparams_rows = _deduplicate_rows_by_key(
        staticparams_rows,
        key_columns=("source_document_id", "source_document_hash"),
    )

    missing_sources: list[str] = []
    if contract_rows:
        if not fx_rows:
            missing_sources.append("indicative_fx")
        if not limits_rows:
            missing_sources.append("rms_limits")
        if not staticparams_rows:
            missing_sources.append("rms_staticparams")
    if missing_sources:
        raise EconomicsSourceUnavailable(
            target_session_date=contract_snapshot_trade_date.isoformat(),
            required_contract_ids=(
                required_contract_ids
                if required_contract_ids is not None
                else tuple(str(row["moex_secid"]) for row in contract_rows if row.get("moex_secid"))
            ),
            missing_sources=missing_sources,
        )

    raw_economics_root.mkdir(parents=True, exist_ok=True)
    contract_table_path = raw_economics_root / "raw_moex_contract_securities.delta"
    fx_table_path = raw_economics_root / "raw_moex_indicative_fx_rates.delta"
    limits_table_path = raw_economics_root / "raw_moex_rms_limits.delta"
    staticparams_table_path = raw_economics_root / "raw_moex_rms_staticparams.delta"
    raw_replace_predicates = {
        "raw_moex_contract_securities": _trade_date_replace_predicate(
            contract_rows, fallback_trade_date=trade_date
        ),
        "raw_moex_indicative_fx_rates": _trade_date_replace_predicate(
            fx_rows, fallback_trade_date=trade_date
        ),
        "raw_moex_rms_limits": _trade_date_replace_predicate(
            limits_rows, fallback_trade_date=trade_date
        ),
        "raw_moex_rms_staticparams": _trade_date_replace_predicate(
            staticparams_rows, fallback_trade_date=trade_date
        ),
    }
    if write_contract_snapshot:
        replace_delta_table_rows(
            table_path=contract_table_path,
            rows=contract_rows,
            columns=_economics_columns("raw_moex_contract_securities"),
            predicate=raw_replace_predicates["raw_moex_contract_securities"],
        )
    replace_delta_table_rows(
        table_path=fx_table_path,
        rows=fx_rows,
        columns=_economics_columns("raw_moex_indicative_fx_rates"),
        predicate=raw_replace_predicates["raw_moex_indicative_fx_rates"],
    )
    replace_delta_table_rows(
        table_path=limits_table_path,
        rows=limits_rows,
        columns=_economics_columns("raw_moex_rms_limits"),
        predicate=raw_replace_predicates["raw_moex_rms_limits"],
    )
    replace_delta_table_rows(
        table_path=staticparams_table_path,
        rows=staticparams_rows,
        columns=_economics_columns("raw_moex_rms_staticparams"),
        predicate=raw_replace_predicates["raw_moex_rms_staticparams"],
    )
    return {
        "trade_date": trade_date.isoformat(),
        "economics_source_dates": [
            source_trade_date.isoformat() for source_trade_date in economics_source_dates
        ],
        "fetched_at_utc": fetched_at_utc,
        "raw_write_mode": "scoped_replace_by_trade_date",
        "raw_replace_predicates": raw_replace_predicates,
        "raw_written_paths": {
            "raw_moex_contract_securities": contract_table_path.as_posix(),
            "raw_moex_indicative_fx_rates": fx_table_path.as_posix(),
            "raw_moex_rms_limits": limits_table_path.as_posix(),
            "raw_moex_rms_staticparams": staticparams_table_path.as_posix(),
        },
        "raw_written_rows": {
            "raw_moex_contract_securities": len(contract_rows) if write_contract_snapshot else 0,
            "raw_moex_indicative_fx_rates": len(fx_rows),
            "raw_moex_rms_limits": len(limits_rows),
            "raw_moex_rms_staticparams": len(staticparams_rows),
        },
        "rms_tables_source": "moex_iss_rms",
    }


def margin_state_options(
    path: object, sha256: object, *, preflight: bool = False
) -> dict[str, object]:
    """Bind an optional immutable input before acquiring or updating raw data."""
    if path is None and sha256 is None:
        return {}
    if not isinstance(path, Path) or not path.is_absolute():
        raise ValueError("margin_states_path must be absolute and paired with margin_states_sha256")
    if not isinstance(sha256, str) or len(sha256) != 64 or set(sha256) - set("0123456789abcdef"):
        raise ValueError("margin_states_sha256 must be the pinned lowercase SHA-256")
    if preflight:
        from trading_advisor_3000.product_plane.common.margin_policy import load_margin_packets

        load_margin_packets(path, sha256)
    return {"margin_states_path": path, "margin_states_sha256": sha256}


def _validate_economics_options(options: Mapping[str, object]) -> None:
    allowed = {
        "margin_states_path",
        "margin_states_sha256",
        "additional_contract_parameter_regimes",
        "contract_parameter_evidence",
    }
    if set(options) - allowed:
        raise ValueError(
            "unsupported baseline economics calculation options, margin calibration retired"
        )
    margin_state_options(
        options.get("margin_states_path"), options.get("margin_states_sha256"), preflight=True
    )
    validate_contract_parameter_evidence(
        options.get("additional_contract_parameter_regimes", ()),
        options.get("contract_parameter_evidence"),
    )


@serialize_economics_refresh
def refresh_moex_contract_economics(
    *,
    client: MoexISSClient,
    universe: Sequence[object],
    mappings: Sequence[object],
    raw_economics_root: Path,
    canonical_economics_root: Path,
    canonical_session_calendar_path: Path | None = None,
    evidence_dir: Path,
    run_id: str,
    ingest_till_utc: str,
    changed_windows: Sequence[Mapping[str, object]],
    refresh_window_days: int,
    economics_source_paths: Mapping[str, Path] | None = None,
    economics_calculation_options: Mapping[str, object] | None = None,
    economics_history_refresh: bool = False,
    daily_open_interest_path: Path | None = None,
    previous_economics_reference: Mapping[str, object] | None = None,
    canonical_bars_path: Path | None = None,
    pending_scope_path: Path | None = None,
) -> dict[str, object]:
    del changed_windows

    from trading_advisor_3000.spark_jobs.moex_contract_economics_job import (
        run_moex_contract_economics_spark_job,
    )

    options = dict(economics_calculation_options or {})
    _validate_economics_options(options)
    if type(economics_history_refresh) is not bool:
        raise TypeError("economics_history_refresh must be bool")
    if economics_history_refresh and (
        not 1 <= refresh_window_days <= 32
        or daily_open_interest_path is None
        or not daily_open_interest_path.is_absolute()
    ):
        raise ValueError(
            "native history refresh needs absolute daily OI input and a 1-32 day window"
        )
    sources = {
        "raw_contract_specs_path": raw_economics_root / "raw_moex_contract_securities.delta",
        "raw_fx_rates_path": raw_economics_root / "raw_moex_indicative_fx_rates.delta",
        "raw_rms_limits_path": raw_economics_root / "raw_moex_rms_limits.delta",
        "raw_rms_staticparams_path": raw_economics_root / "raw_moex_rms_staticparams.delta",
    }
    if set(economics_source_paths or {}) - set(sources):
        raise ValueError("unsupported baseline economics source path")
    for key, path in (economics_source_paths or {}).items():
        if not path.is_absolute():
            raise ValueError("baseline economics source paths must be absolute")
        sources[key] = path
    canonical_parameters = canonical_economics_root / "canonical_contract_parameters.delta"
    if canonical_parameters.exists():
        from .native_history_refresh import registered_history_refresh_kwargs

        active = registered_history_refresh_kwargs(canonical_economics_root.parent.parent)
        expected = active.get("economics_source_paths", {}).get("raw_contract_specs_path")
        if (
            expected is not None
            and sources["raw_contract_specs_path"].resolve() != expected.resolve()
        ):
            raise ValueError(
                "stale economics source route; reload registered updater configuration"
            )
    verified = validate_contract_parameter_evidence(
        options.get("additional_contract_parameter_regimes", ()),
        options.get("contract_parameter_evidence"),
    )
    if verified is not None:
        bind_contract_parameter_input(sources["raw_contract_specs_path"], verified)
    renewal_report = None
    parameter_input_reference = (
        capture_table(sources["raw_contract_specs_path"])
        if economics_history_refresh
        and sources["raw_contract_specs_path"].stem == "canonical_contract_parameters"
        else None
    )
    if economics_history_refresh:
        current_snapshot = client.fetch_futures_contract_snapshot()
        current_securities = list(current_snapshot.securities)
    else:
        current_securities = client.fetch_futures_contract_securities()
    required_contract_ids = _required_economics_contract_ids(
        universe=universe, mappings=mappings, contract_payloads=current_securities
    )
    if economics_history_refresh:
        if verified is None:
            raise ValueError("native history refresh requires the existing admitted base evidence")
        end = _economics_trade_date(ingest_till_utc).date()
        trade_dates = [
            end - timedelta(days=offset) for offset in range(refresh_window_days - 1, -1, -1)
        ]
        dated_fx_rows = client.fetch_futures_indicative_rates(
            date_from=trade_dates[0], date_till=end
        )
        current_fx_rows = list(dated_fx_rows)
        current_end = current_snapshot.trade_date - timedelta(days=1)
        if current_end > end:
            if (current_end - end).days > 32:
                raise ValueError(
                    "current source session FX gap exceeds the bounded 32-day acquisition"
                )
            current_fx_rows.extend(
                client.fetch_futures_indicative_rates(
                    date_from=end + timedelta(days=1), date_till=current_end
                )
            )
        renewal = refresh_native_history_support(
            client=client,
            raw_contract_specs_path=raw_economics_root / "raw_moex_contract_securities.delta",
            prepared_path=sources["raw_contract_specs_path"],
            daily_open_interest_path=daily_open_interest_path,
            pending_scope_path=pending_scope_path,
            trade_dates=trade_dates,
            base_rules=options["additional_contract_parameter_regimes"],
            base_evidence=options["contract_parameter_evidence"],
            current_snapshot=current_snapshot,
            dated_fx_rows=dated_fx_rows,
            current_fx_rows=current_fx_rows,
            run_id=run_id,
        )
        rules, evidence = renew_contract_parameter_evidence(renewal)
        options.update(
            additional_contract_parameter_regimes=rules, contract_parameter_evidence=evidence
        )
        verified = validate_contract_parameter_evidence(rules, evidence)
        bind_contract_parameter_input(sources["raw_contract_specs_path"], verified)
        renewal_report = {
            "observed_date_start": renewal.observed_date_start,
            "observed_date_end": renewal.observed_date_end,
            "admitted_date_end": renewal.admitted_date_end,
            "tables": renewal.tables,
            "source_hash": renewal.source_hash,
            "current_crosscheck": renewal.current_crosscheck,
        }
        if parameter_input_reference is not None:
            renewal_report["parameter_input_reference"] = parameter_input_reference
    try:
        raw_refresh_report = _write_iss_economics_raw_tables(
            client=client,
            raw_economics_root=raw_economics_root,
            ingest_till_utc=ingest_till_utc,
            contract_payloads=current_securities,
            fx_payloads=dated_fx_rows if economics_history_refresh else None,
            write_contract_snapshot=not economics_history_refresh,
            required_contract_ids=required_contract_ids,
        )
    except EconomicsSourceUnavailable as exc:
        exc.native_history_renewal = renewal_report
        raise
    inputs = {
        (
            "prepared_raw_moex_contract_securities"
            if key == "raw_contract_specs_path"
            and verified
            and path.stem != "canonical_contract_parameters"
            else path.stem
        ): capture_table(
            path,
            version=int(verified["prepared_input_version"])
            if key == "raw_contract_specs_path" and verified
            else None,
        )
        for key, path in sources.items()
    }
    if canonical_session_calendar_path is not None and has_delta_log(
        canonical_session_calendar_path
    ):
        inputs[canonical_session_calendar_path.stem] = capture_table(
            canonical_session_calendar_path
        )
    if canonical_bars_path is not None and has_delta_log(canonical_bars_path):
        inputs[canonical_bars_path.stem] = capture_table(canonical_bars_path)
    with materialization_snapshot_scope(
        data_input_snapshot(tables=inputs, run_id=run_id),
        writable_paths=[
            canonical_economics_root / f"{name}.delta" for name in moex_economics_store_contract()
        ],
    ):
        report = run_moex_contract_economics_spark_job(
            raw_contract_specs_path=sources["raw_contract_specs_path"],
            raw_fx_rates_path=sources["raw_fx_rates_path"],
            raw_rms_limits_path=sources["raw_rms_limits_path"],
            raw_rms_staticparams_path=sources["raw_rms_staticparams_path"],
            output_dir=canonical_economics_root,
            canonical_session_calendar_path=canonical_session_calendar_path
            if canonical_session_calendar_path is not None
            and has_delta_log(canonical_session_calendar_path)
            else None,
            run_id=run_id,
            report_path=evidence_dir / "contract-economics-report.json",
            previous_economics_reference=previous_economics_reference,
            canonical_bars_path=canonical_bars_path,
            **options,
        )
    assert_tables_unchanged(inputs)
    output_references = {}
    for name, reference in report.get("output_delta_versions", {}).items():
        output = capture_table(
            canonical_economics_root / f"{name}.delta", version=reference["delta_version"]
        )
        if output["table_id"] != reference["table_id"]:
            raise ValueError(f"Economics output identity changed: {name}")
        output_references[name] = output
    assert_tables_unchanged(output_references)
    report["output_references"] = output_references
    report["snapshot_inputs"] = inputs
    report["raw_refresh"] = raw_refresh_report
    if renewal_report is not None:
        report["native_history_renewal"] = renewal_report
    return report


def _moex_secid_from_contract_id(contract_id: object) -> str:
    text = str(contract_id or "").strip()
    if not text:
        return ""
    return text.split("@", 1)[0].strip()


def _latest_roll_map_contracts(
    *,
    canonical_roll_map_path: Path,
    ingest_till_utc: str,
    lookback_days: int,
) -> dict[str, dict[str, str]]:
    if lookback_days <= 0 or not has_delta_log(canonical_roll_map_path):
        return {}
    ingest_till = datetime.fromisoformat(ingest_till_utc.replace("Z", "+00:00")).astimezone(UTC)
    session_date_from = (ingest_till - timedelta(days=lookback_days)).date().isoformat()
    rows = read_filtered_delta_table_rows(
        canonical_roll_map_path,
        filters=[("session_date", ">=", session_date_from)],
        columns=["instrument_id", "session_date", "active_contract_id"],
    )
    latest: dict[str, dict[str, str]] = {}
    for row in rows:
        instrument_id = str(row.get("instrument_id", "")).strip()
        session_date = str(row.get("session_date", "")).strip()
        secid = _moex_secid_from_contract_id(row.get("active_contract_id"))
        if not instrument_id or not session_date or not secid:
            continue
        current = latest.get(instrument_id)
        if current is None or session_date > current["session_date"]:
            latest[instrument_id] = {"session_date": session_date, "moex_secid": secid}
    return latest


def _local_tail_coverage(
    *,
    universe: list[object],
    mappings: list[object],
    timeframes: set[str],
    discovered_at_utc: str,
    ingest_till_utc: str,
    refresh_window_days: int,
    canonical_roll_map_path: Path | None = None,
    roll_map_lookback_days: int = LOCAL_TAIL_ROLL_MAP_LOOKBACK_DAYS,
) -> tuple[list[DiscoveryRecord], tuple[str, ...]]:
    ordered_timeframes = _sorted_target_timeframes(timeframes)
    target_timeframes_by_interval: dict[int, list[str]] = {}
    for target_timeframe in ordered_timeframes:
        source_interval = SOURCE_INTERVAL_BY_TARGET_TIMEFRAME[target_timeframe]
        target_timeframes_by_interval.setdefault(source_interval, []).append(target_timeframe)

    active_mappings = _select_active_mappings_for_universe(universe, mappings)
    if not active_mappings:
        raise ValueError("local tail coverage requires at least one active mapping")
    latest_roll_contracts = (
        _latest_roll_map_contracts(
            canonical_roll_map_path=canonical_roll_map_path,
            ingest_till_utc=ingest_till_utc,
            lookback_days=max(roll_map_lookback_days, refresh_window_days),
        )
        if canonical_roll_map_path is not None
        else {}
    )

    ingest_till = datetime.fromisoformat(ingest_till_utc.replace("Z", "+00:00"))
    roll_map_available = canonical_roll_map_path is not None and has_delta_log(
        canonical_roll_map_path
    )
    stale_cutoff = (ingest_till - timedelta(days=LOCAL_TAIL_MAX_ROLL_MAP_AGE_DAYS)).date()
    stale_internal_ids = tuple(
        sorted(
            mapping.internal_id
            for mapping in active_mappings
            if not roll_map_available
            or (
                latest_roll_contracts.get(mapping.internal_id) is None
                or date.fromisoformat(latest_roll_contracts[mapping.internal_id]["session_date"])
                < stale_cutoff
            )
        )
    )
    coverage_begin = ingest_till - timedelta(days=refresh_window_days)
    coverage_begin_utc = (
        coverage_begin.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )
    coverage_end_utc = (
        ingest_till.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )
    records: list[DiscoveryRecord] = []
    for mapping in active_mappings:
        roll_contract = latest_roll_contracts.get(mapping.internal_id)
        moex_secid = (
            str(roll_contract["moex_secid"]) if roll_contract is not None else mapping.moex_secid
        )
        finam_symbol = f"{moex_secid}@MOEX" if roll_contract is not None else mapping.finam_symbol
        discovery_source = (
            f"canonical-roll-map/{mapping.internal_id}/{{source_interval}}/{moex_secid}/"
            f"{roll_contract['session_date']}"
            if roll_contract is not None
            else f"mapping-registry/{mapping.internal_id}/{{source_interval}}/{moex_secid}"
        )
        for source_interval, target_timeframes in sorted(target_timeframes_by_interval.items()):
            records.append(
                DiscoveryRecord(
                    internal_id=mapping.internal_id,
                    finam_symbol=finam_symbol,
                    moex_engine=mapping.moex_engine,
                    moex_market=mapping.moex_market,
                    moex_board=mapping.moex_board,
                    moex_secid=moex_secid,
                    asset_group=mapping.asset_group,
                    requested_target_timeframes=",".join(target_timeframes),
                    source_interval=source_interval,
                    source_timeframe=_source_timeframe_label(source_interval),
                    coverage_begin_utc=coverage_begin_utc,
                    coverage_end_utc=coverage_end_utc,
                    discovered_at_utc=discovered_at_utc,
                    discovery_url=(
                        "local-tail://" + discovery_source.format(source_interval=source_interval)
                    ),
                )
            )
    return (
        sorted(records, key=_coverage_sort_key),
        stale_internal_ids,
    )


def _coverage_sort_key(row: DiscoveryRecord) -> tuple[str, int, str, str, str]:
    return (
        row.internal_id,
        row.source_interval,
        row.coverage_begin_utc,
        row.coverage_end_utc,
        row.moex_secid,
    )


def _write_coverage_recovery_failure_report(
    *,
    run_dir: Path,
    run_id: str,
    coverage_mode: str,
    discovered_at_utc: str,
    ingest_till_utc: str,
    coverage_recovery: dict[str, object],
    error: Exception,
) -> None:
    _write_json(
        run_dir / BASELINE_UPDATE_REPORT_FILENAME,
        {
            "run_id": run_id,
            "status": "BLOCKED",
            "failure_stage": "coverage_recovery",
            "error_type": type(error).__name__,
            "error": str(error),
            "coverage_mode": coverage_mode,
            "discovered_at_utc": discovered_at_utc,
            "ingest_till_utc": ingest_till_utc,
            "coverage_recovery": coverage_recovery,
        },
    )


def run_moex_baseline_update(
    *,
    mapping_registry_path: Path,
    universe_path: Path,
    raw_table_path: Path,
    canonical_bars_path: Path,
    canonical_provenance_path: Path,
    canonical_session_intervals_path: Path | None = None,
    canonical_session_calendar_path: Path | None = None,
    canonical_roll_map_path: Path | None = None,
    evidence_dir: Path,
    run_id: str,
    timeframes: Sequence[str] | set[str] | str,
    ingest_till_utc: str,
    refresh_window_days: int,
    contract_discovery_lookback_days: int,
    max_changed_window_days: int,
    stability_lag_minutes: int = 20,
    refresh_overlap_minutes: int = DEFAULT_REFRESH_OVERLAP_MINUTES,
    cf_catch_up_timeframes: Sequence[str] | None = None,
    cf_catch_up_overlap_minutes: int | None = None,
    contract_discovery_step_days: int = DEFAULT_CONTRACT_DISCOVERY_STEP_DAYS,
    expand_contract_chain: bool = True,
    coverage_mode: str = BASELINE_COVERAGE_MODE_LOCAL_TAIL,
    repo_root: Path | None = None,
    allow_run_id_retry: bool = False,
    economics_mode: str = ECONOMICS_REFRESH_MODE_SKIP,
    raw_economics_root: Path | None = None,
    canonical_economics_root: Path | None = None,
    economics_source_paths: Mapping[str, Path] | None = None,
    economics_calculation_options: Mapping[str, object] | None = None,
    daily_open_interest_path: Path | None = None,
    daily_open_interest_version: int | None = None,
    canonical_closed_session_dates_path: Path | None = None,
    economics_history_refresh: bool = False,
) -> dict[str, object]:
    if type(economics_history_refresh) is not bool:
        raise TypeError("economics_history_refresh must be bool")
    _validate_economics_options(dict(economics_calculation_options or {}))
    if (daily_open_interest_path is None) != (daily_open_interest_version is None):
        raise ValueError("daily OI path/version must be supplied together")
    allowed_sources = {
        "raw_contract_specs_path",
        "raw_fx_rates_path",
        "raw_rms_limits_path",
        "raw_rms_staticparams_path",
    }
    if set(economics_source_paths or {}) - allowed_sources:
        raise ValueError("unsupported baseline economics source path")
    if any(not path.is_absolute() for path in (economics_source_paths or {}).values()):
        raise ValueError("baseline economics source paths must be absolute")
    if daily_open_interest_version is not None and (
        type(daily_open_interest_version) is not int or daily_open_interest_version < 0
    ):
        raise ValueError("daily OI version must be a nonnegative integer")
    if refresh_window_days <= 0:
        raise ValueError("refresh_window_days must be > 0")
    if contract_discovery_lookback_days <= 0:
        raise ValueError("contract_discovery_lookback_days must be > 0")
    if max_changed_window_days <= 0:
        raise ValueError("max_changed_window_days must be > 0")
    resolved_timeframes = _baseline_update_timeframes(timeframes)
    if coverage_mode not in BASELINE_COVERAGE_MODES:
        joined = ", ".join(sorted(BASELINE_COVERAGE_MODES))
        raise ValueError(f"coverage_mode must be one of: {joined}")
    resolved_economics_mode = str(economics_mode).strip() or ECONOMICS_REFRESH_MODE_SKIP
    if resolved_economics_mode not in ECONOMICS_REFRESH_MODES:
        joined = ", ".join(sorted(ECONOMICS_REFRESH_MODES))
        raise ValueError(f"economics_mode must be one of: {joined}")

    if (economics_calculation_options or {}).get("margin_states_path") is not None and (
        resolved_economics_mode != ECONOMICS_REFRESH_MODE_REFRESH
    ):
        raise ValueError("margin states require refresh economics")
    if economics_history_refresh and (
        resolved_economics_mode != ECONOMICS_REFRESH_MODE_REFRESH
        or daily_open_interest_path is None
        or not daily_open_interest_path.is_absolute()
        or not 1 <= refresh_window_days <= 32
        or not (economics_source_paths or {}).get("raw_contract_specs_path")
    ):
        raise ValueError(
            "native history refresh needs refresh economics, absolute daily OI/prepared paths and a 1-32 day window"
        )
    if (
        economics_history_refresh
        and validate_contract_parameter_evidence(
            (economics_calculation_options or {}).get("additional_contract_parameter_regimes", ()),
            (economics_calculation_options or {}).get("contract_parameter_evidence"),
        )
        is None
    ):
        raise ValueError("native history refresh requires the existing admitted base evidence")

    raw_table_path = raw_table_path.resolve()
    canonical_bars_path = canonical_bars_path.resolve()
    canonical_provenance_path = canonical_provenance_path.resolve()
    canonical_session_calendar_path = (
        canonical_session_calendar_path
        or (canonical_bars_path.parent / "canonical_session_calendar.delta")
    ).resolve()
    canonical_session_intervals_path = (
        canonical_session_intervals_path
        or (canonical_bars_path.parent / CANONICAL_BASELINE_SESSION_INTERVALS_FILENAME)
    ).resolve()
    canonical_closed_session_dates_path = (
        canonical_closed_session_dates_path
        or canonical_session_intervals_path.with_name("canonical_closed_session_dates.delta")
    ).resolve()
    canonical_roll_map_path = (
        canonical_roll_map_path or (canonical_bars_path.parent / "canonical_roll_map.delta")
    ).resolve()
    raw_economics_root = (raw_economics_root or raw_table_path.parent).resolve()
    canonical_economics_root = (canonical_economics_root or canonical_bars_path.parent).resolve()
    expected_snapshot_id = accepted_data_snapshot_id(canonical_bars_path.parent)
    previous_data = current_snapshot(canonical_bars_path.parent / ".data_snapshots")
    if (previous_data["snapshot_id"] if previous_data else None) != expected_snapshot_id:
        raise ValueError("accepted Data changed before nightly economics refresh")
    snapshot_provenance = runtime_provenance()
    if not has_delta_log(raw_table_path):
        raise FileNotFoundError(
            f"baseline raw table is missing `_delta_log`: {raw_table_path.as_posix()}"
        )
    if not has_delta_log(canonical_bars_path):
        raise FileNotFoundError(
            f"baseline canonical bars table is missing `_delta_log`: {canonical_bars_path.as_posix()}"
        )
    if not has_delta_log(canonical_provenance_path):
        raise FileNotFoundError(
            "baseline canonical provenance table is missing `_delta_log`: "
            f"{canonical_provenance_path.as_posix()}"
        )

    run_dir = evidence_dir.resolve() / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    _block_completed_run_id_unless_retry(
        run_dir=run_dir,
        run_id=run_id,
        allow_run_id_retry=allow_run_id_retry,
    )
    pending_changed_windows_path = evidence_dir.resolve() / PENDING_CHANGED_WINDOWS_FILENAME

    # An unpublished prior native commit cannot be certified by this run's
    # later dirty windows. Keep Data publication possible, but mark its ancestry
    # unbounded for Research unless the existing support write-ahead proves it.
    starting_drift = []
    support_start = (
        _read_json_object(pending_changed_windows_path)
        if pending_changed_windows_path.exists()
        else {}
    )
    for name, reference in (previous_data or {}).get("tables", {}).items():
        try:
            actual = capture_table(Path(reference["table_path"]))
            if all(
                actual[key] == reference[key] for key in ("table_path", "table_id", "delta_version")
            ):
                continue
        except (ValueError, OSError, RuntimeError):
            actual = {}
        original, final = (
            support_start.get("support_input_reference") or {},
            support_start.get("support_output_reference") or {},
        )
        if (
            not support_start.get("support_scope_unproven")
            and support_start.get("support_changed_keys")
            and all(
                original.get(key) == reference.get(key)
                for key in ("table_path", "table_id", "delta_version")
            )
            and actual
            and all(
                final.get(key) == actual.get(key)
                for key in ("table_path", "table_id", "delta_version")
            )
        ):
            continue
        starting_drift.append(name)

    universe = load_universe(universe_path)
    mappings = load_mapping_registry(mapping_registry_path)
    validate_mapping_registry(mappings)
    validate_universe_mapping_alignment(universe, mappings)

    request_log_path = run_dir / "moex-request-log.jsonl"
    request_latest_path = run_dir / "moex-request.latest.json"
    client_kwargs: dict[str, object] = {}
    if coverage_mode == BASELINE_COVERAGE_MODE_LOCAL_TAIL:
        client_kwargs.update(
            {
                "timeout_seconds": BASELINE_TAIL_REQUEST_TIMEOUT_SECONDS,
                "max_retries": BASELINE_TAIL_REQUEST_MAX_RETRIES,
                "retry_backoff_seconds": BASELINE_TAIL_REQUEST_RETRY_BACKOFF_SECONDS,
                "retry_jitter_ratio": BASELINE_TAIL_REQUEST_RETRY_JITTER_RATIO,
            }
        )
    client = MoexISSClient(
        **client_kwargs,
        request_event_hook=lambda payload: _append_progress_event(
            jsonl_path=request_log_path,
            latest_path=request_latest_path,
            payload=payload,
        ),
    )
    discovered_at_utc = _utc_now_iso()
    coverage_recovery: dict[str, object] = {
        "status": "NOT_APPLICABLE",
        "stale_internal_ids": [],
        "recovered_internal_ids": [],
        "unresolved_internal_ids": [],
    }
    if coverage_mode == BASELINE_COVERAGE_MODE_LIVE_DISCOVERY:
        coverage = discover_coverage(
            client=client,
            universe=universe,
            mappings=mappings,
            timeframes=resolved_timeframes,
            discovered_at_utc=discovered_at_utc,
            ingest_till_utc=ingest_till_utc,
            bootstrap_window_days=refresh_window_days,
            expand_contract_chain=expand_contract_chain,
            contract_discovery_step_days=contract_discovery_step_days,
            contract_discovery_lookback_days=contract_discovery_lookback_days,
        )
    else:
        coverage, stale_internal_ids = _local_tail_coverage(
            universe=universe,
            mappings=mappings,
            timeframes=resolved_timeframes,
            discovered_at_utc=discovered_at_utc,
            ingest_till_utc=ingest_till_utc,
            refresh_window_days=refresh_window_days,
            canonical_roll_map_path=canonical_roll_map_path,
            roll_map_lookback_days=max(
                LOCAL_TAIL_ROLL_MAP_LOOKBACK_DAYS,
                contract_discovery_lookback_days,
            ),
        )
        coverage_recovery["status"] = "NOT_REQUIRED"
        coverage_recovery["stale_internal_ids"] = list(stale_internal_ids)
        if stale_internal_ids:
            stale_set = set(stale_internal_ids)
            recovery_tail_cutoff = (
                datetime.fromisoformat(ingest_till_utc.replace("Z", "+00:00")).astimezone(UTC)
                - timedelta(days=LOCAL_TAIL_MAX_COVERAGE_AGE_DAYS)
            ).date()
            try:
                recovered_coverage = [
                    item
                    for item in discover_coverage(
                        client=client,
                        universe=[
                            item
                            for item in universe
                            if getattr(item, "internal_id", None) in stale_set
                        ],
                        mappings=[
                            item
                            for item in mappings
                            if getattr(item, "internal_id", None) in stale_set
                        ],
                        timeframes=resolved_timeframes,
                        discovered_at_utc=discovered_at_utc,
                        ingest_till_utc=ingest_till_utc,
                        bootstrap_window_days=refresh_window_days,
                        expand_contract_chain=True,
                        contract_discovery_step_days=contract_discovery_step_days,
                        contract_discovery_lookback_days=contract_discovery_lookback_days,
                    )
                    if _parse_utc_timestamp(
                        item.coverage_end_utc,
                        field_name="coverage_end_utc",
                    ).date()
                    >= recovery_tail_cutoff
                ]
            except Exception as error:
                coverage_recovery = {
                    "status": "BLOCKED",
                    "stale_internal_ids": list(stale_internal_ids),
                    "recovered_internal_ids": [],
                    "unresolved_internal_ids": list(stale_internal_ids),
                }
                _write_coverage_recovery_failure_report(
                    run_dir=run_dir,
                    run_id=run_id,
                    coverage_mode=coverage_mode,
                    discovered_at_utc=discovered_at_utc,
                    ingest_till_utc=ingest_till_utc,
                    coverage_recovery=coverage_recovery,
                    error=error,
                )
                raise
            required_keys = {
                (item.internal_id, item.source_interval)
                for item in coverage
                if item.internal_id in stale_set
            }
            recovered_keys = {
                (item.internal_id, item.source_interval) for item in recovered_coverage
            }
            unresolved_internal_ids = sorted(
                internal_id
                for internal_id in stale_internal_ids
                if any(
                    required_internal_id == internal_id
                    and (required_internal_id, source_interval) not in recovered_keys
                    for required_internal_id, source_interval in required_keys
                )
            )
            recovered_internal_ids = sorted(stale_set - set(unresolved_internal_ids))
            coverage_recovery = {
                "status": "RECOVERED" if not unresolved_internal_ids else "BLOCKED",
                "stale_internal_ids": list(stale_internal_ids),
                "recovered_internal_ids": recovered_internal_ids,
                "unresolved_internal_ids": unresolved_internal_ids,
            }
            if unresolved_internal_ids:
                error = RuntimeError(
                    "local tail coverage recovery could not resolve active instruments: "
                    + ",".join(unresolved_internal_ids)
                )
                _write_coverage_recovery_failure_report(
                    run_dir=run_dir,
                    run_id=run_id,
                    coverage_mode=coverage_mode,
                    discovered_at_utc=discovered_at_utc,
                    ingest_till_utc=ingest_till_utc,
                    coverage_recovery=coverage_recovery,
                    error=error,
                )
                raise error
            coverage = [
                item for item in coverage if item.internal_id not in stale_set
            ] + recovered_coverage
            coverage.sort(key=_coverage_sort_key)
    coverage_json, coverage_csv = _write_coverage_artifacts(coverage, output_dir=run_dir)

    raw_report = ingest_moex_baseline_window(
        client=client,
        coverage=coverage,
        table_path=raw_table_path,
        run_id=run_id,
        ingest_till_utc=ingest_till_utc,
        refresh_window_days=refresh_window_days,
        stability_lag_minutes=stability_lag_minutes,
        refresh_overlap_minutes=refresh_overlap_minutes,
        progress_path=run_dir / "raw-ingest-progress.jsonl",
        progress_latest_path=run_dir / "raw-ingest-progress.latest.json",
        error_path=run_dir / "raw-ingest-errors.jsonl",
        error_latest_path=run_dir / "raw-ingest-error.latest.json",
    )
    raw_report_path = run_dir / "raw-ingest-report.json"
    _write_json(raw_report_path, raw_report)

    pending_changed_windows = _load_pending_changed_windows(pending_changed_windows_path)
    current_changed_windows_raw = raw_report.get("changed_windows", [])
    if not isinstance(current_changed_windows_raw, list):
        raise ValueError("raw ingest report must contain list `changed_windows`")
    current_changed_windows = normalize_changed_windows(current_changed_windows_raw)
    merged_changed_windows = _merge_changed_windows(
        pending=pending_changed_windows,
        current=current_changed_windows,
    )
    canonical_raw_report = _baseline_raw_report_for_canonical(
        raw_report=raw_report,
        merged_changed_windows=merged_changed_windows,
    )
    canonical_input_report_path = run_dir / "canonical-input-raw-ingest-report.json"
    _write_json(canonical_input_report_path, canonical_raw_report)

    try:
        session_schedule_report = _materialize_baseline_session_schedule(
            run_dir=run_dir,
            run_id=run_id,
            raw_table_path=raw_table_path,
            canonical_session_intervals_path=canonical_session_intervals_path,
            canonical_closed_session_dates_path=canonical_closed_session_dates_path,
            mappings=mappings,
            changed_windows=merged_changed_windows,
        )
    except Exception:
        _write_pending_changed_windows(
            path=pending_changed_windows_path,
            run_id=run_id,
            changed_windows=merged_changed_windows,
            reason="session_schedule_refresh_failed",
        )
        raise

    if resolved_economics_mode == ECONOMICS_REFRESH_MODE_REFRESH:
        try:
            try:
                economics_report = refresh_moex_contract_economics(
                    client=client,
                    universe=universe,
                    mappings=mappings,
                    raw_economics_root=raw_economics_root,
                    canonical_economics_root=canonical_economics_root,
                    canonical_session_calendar_path=canonical_session_calendar_path,
                    evidence_dir=run_dir / "economics-refresh",
                    run_id=run_id,
                    ingest_till_utc=ingest_till_utc,
                    changed_windows=merged_changed_windows,
                    refresh_window_days=refresh_window_days,
                    economics_source_paths=economics_source_paths,
                    economics_calculation_options=economics_calculation_options,
                    economics_history_refresh=economics_history_refresh,
                    daily_open_interest_path=daily_open_interest_path,
                    previous_economics_reference=(previous_data or {})
                    .get("tables", {})
                    .get("canonical_contract_economics"),
                    canonical_bars_path=canonical_bars_path,
                    pending_scope_path=pending_changed_windows_path,
                )
            except EconomicsSourceUnavailable as exc:
                # A published snapshot cannot prove it used this specific state packet.
                if (economics_calculation_options or {}).get("margin_states_path") is not None:
                    raise
                economics_report = reuse_published_economics_after_source_unavailable(
                    canonical_economics_root=canonical_economics_root,
                    evidence_dir=run_dir / "economics-refresh",
                    run_id=run_id,
                    source_error=exc,
                    ingest_till_utc=ingest_till_utc,
                )
            if economics_history_refresh:
                oi_ref = economics_report["native_history_renewal"]["tables"]["oi"]
                if Path(str(oi_ref["table_path"])).resolve() != daily_open_interest_path.resolve():
                    raise ValueError("renewed daily OI output differs from configured input")
                daily_open_interest_version = int(oi_ref["delta_version"])
        except Exception:
            _write_pending_changed_windows(
                path=pending_changed_windows_path,
                run_id=run_id,
                changed_windows=merged_changed_windows,
                reason="economics_refresh_failed",
            )
            raise
    else:
        economics_report = {
            "status": "PASS-NOOP",
            "mode": "economics_refresh_skipped",
            "skipped_reason": "economics_mode_skip",
            "row_counts": {},
            "missing_economics_rows": 0,
            "defaulted_radius_rows": 0,
            "official_margin_dominates_rows": 0,
            "formula_margin_dominates_rows": 0,
            "affected_downstream_partitions": [],
        }

    # OI changes must enter canonical before its raw-NOOP branch. Write-ahead
    # keys survive an economics/canonical failure in the existing pending file.
    support_pending = (
        _read_json_object(pending_changed_windows_path)
        if pending_changed_windows_path.exists()
        else {}
    )
    support_keys = support_pending.get("support_changed_keys", [])
    current_oi = (
        dict(economics_report.get("native_history_renewal") or {}).get("tables", {}).get("oi", {})
    )
    support_keys = list(
        {
            _sha256_json(key): key for key in [*support_keys, *current_oi.get("changed_keys", [])]
        }.values()
    )
    support_windows = []
    if support_keys:
        from zoneinfo import ZoneInfo

        from .foundation import (
            SOURCE_INTERVAL_BY_TARGET_TIMEFRAME,
            SOURCE_TIMEFRAME_LABEL_BY_INTERVAL,
        )

        for key in support_keys:
            start = (
                datetime.fromisoformat(key["trade_date"])
                .replace(tzinfo=ZoneInfo("Europe/Moscow"))
                .astimezone(UTC)
            )
            for interval in sorted(set(SOURCE_INTERVAL_BY_TARGET_TIMEFRAME.values())):
                support_windows.append(
                    dict(
                        internal_id=key["internal_id"],
                        moex_secid=key["moex_secid"],
                        source_timeframe=SOURCE_TIMEFRAME_LABEL_BY_INTERVAL[interval],
                        source_interval=interval,
                        window_start_utc=_utc_iso(start),
                        window_end_utc=_utc_iso(
                            start + timedelta(days=1) - timedelta(microseconds=1)
                        ),
                        incremental_rows=1,
                    )
                )
        merged_changed_windows = _merge_changed_windows(
            pending=merged_changed_windows, current=support_windows
        )
        canonical_raw_report = _baseline_raw_report_for_canonical(
            raw_report=raw_report, merged_changed_windows=merged_changed_windows
        )
        canonical_raw_report["dependency_scope_origin"] = "raw_and_daily_oi_old_new_keys"
        _write_json(canonical_input_report_path, canonical_raw_report)
        _write_pending_changed_windows(
            path=pending_changed_windows_path,
            run_id=run_id,
            changed_windows=merged_changed_windows,
            reason="support_scope_pending_canonical",
        )
        session_schedule_report = _materialize_baseline_session_schedule(
            run_dir=run_dir,
            run_id=run_id,
            raw_table_path=raw_table_path,
            canonical_session_intervals_path=canonical_session_intervals_path,
            canonical_closed_session_dates_path=canonical_closed_session_dates_path,
            mappings=mappings,
            changed_windows=merged_changed_windows,
        )

    snapshot_inputs = capture_data_inputs(
        [
            raw_table_path,
            canonical_session_intervals_path,
            Path(str(session_schedule_report.get("raw_schedule_path", ""))),
        ],
        [raw_table_path.parent, raw_economics_root],
    )
    canonical_output_paths = {
        path.resolve()
        for path in (
            canonical_bars_path,
            canonical_provenance_path,
            canonical_session_calendar_path,
            canonical_roll_map_path,
        )
    }
    # Stage inputs retain their pre-calculation pins in the economics report.
    # Owned canonical outputs are captured after publication, not asserted unchanged.
    snapshot_inputs.update(
        {
            name: ref
            for name, ref in dict(economics_report.get("snapshot_inputs") or {}).items()
            if Path(str(ref["table_path"])).resolve() not in canonical_output_paths
        }
    )
    for path in (daily_open_interest_path, canonical_closed_session_dates_path):
        if path is not None:
            version = daily_open_interest_version if path == daily_open_interest_path else None
            snapshot_inputs[path.stem] = capture_table(path, version=version)
    canonical_input_snapshot = data_input_snapshot(tables=snapshot_inputs, run_id=run_id)
    canonical_refresh_report_path: Path | None = (
        run_dir / "canonical-refresh" / ("canonical-refresh-report.json")
    )
    if not merged_changed_windows:
        canonical_refresh_report_path = None
        canonical_report = {
            "status": "PASS-NOOP",
            "publish_decision": "publish",
            "scoped_source_rows": 0,
            "scoped_canonical_rows": 0,
            "canonical_rows": 0,
            "sidecar_refresh": "skipped",
            "mutation_applied": False,
            "skipped_reason": "no_raw_or_pending_changed_windows",
        }
        # Pending work is retired only after accepted Data publication.
    else:
        stop_canonical_heartbeat = _start_canonical_refresh_heartbeat(
            heartbeat_path=run_dir / CANONICAL_REFRESH_HEARTBEAT_FILENAME,
            run_id=run_id,
        )
        try:
            with materialization_snapshot_scope(
                canonical_input_snapshot,
                writable_paths=[
                    canonical_bars_path,
                    canonical_provenance_path,
                    canonical_session_calendar_path,
                    canonical_roll_map_path,
                ],
            ):
                canonical_report = run_historical_canonical_route(
                    raw_table_path=raw_table_path,
                    output_dir=run_dir / "canonical-refresh",
                    run_id=run_id,
                    raw_ingest_run_report=canonical_raw_report,
                    repo_root=repo_root,
                    canonical_bars_path=canonical_bars_path,
                    canonical_provenance_path=canonical_provenance_path,
                    canonical_session_intervals_path=canonical_session_intervals_path,
                    canonical_closed_session_dates_path=canonical_closed_session_dates_path,
                    daily_open_interest_path=daily_open_interest_path,
                    daily_open_interest_version=daily_open_interest_version,
                    canonical_session_calendar_path=canonical_session_calendar_path,
                    canonical_roll_map_path=canonical_roll_map_path,
                    canonical_merge_strategy=CANONICAL_MERGE_SCOPED_DELETE_INSERT,
                    max_changed_window_days=max_changed_window_days,
                    target_timeframes=timeframes,
                )
        except Exception as exc:
            stop_canonical_heartbeat(
                "FAILED",
                {
                    "error_type": type(exc).__name__,
                    "error_message": str(exc),
                },
            )
            _write_pending_changed_windows(
                path=pending_changed_windows_path,
                run_id=run_id,
                changed_windows=merged_changed_windows,
                reason="canonical_refresh_failed",
            )
            raise
        else:
            stop_canonical_heartbeat(
                "COMPLETED",
                {
                    "publish_decision": str(canonical_report.get("publish_decision", "")).strip(),
                    "canonical_status": str(canonical_report.get("status", "")).strip(),
                },
            )

        if str(canonical_report.get("publish_decision", "")).strip() != "publish":
            _write_pending_changed_windows(
                path=pending_changed_windows_path,
                run_id=run_id,
                changed_windows=merged_changed_windows,
                reason="canonical_refresh_blocked",
            )

    status = (
        "PASS"
        if str(canonical_report.get("publish_decision", "")).strip() == "publish"
        else "BLOCKED"
    )
    if status == "PASS":
        cf_catch_up_report = _build_cf_catch_up_report(
            changed_windows=merged_changed_windows,
            refresh_overlap_minutes=refresh_overlap_minutes,
            cf_catch_up_overlap_minutes=cf_catch_up_overlap_minutes,
            cf_catch_up_timeframes=cf_catch_up_timeframes,
        )
    else:
        target_timeframes = _cf_catch_up_timeframes(cf_catch_up_timeframes)
        overlap_minutes = max(
            refresh_overlap_minutes,
            DEFAULT_CF_CATCH_UP_OVERLAP_MINUTES
            if cf_catch_up_overlap_minutes is None
            else int(cf_catch_up_overlap_minutes),
        )
        cf_catch_up_report = {
            "status": "BLOCKED",
            "blocked_reason": "canonical_refresh_not_published",
            "overlap_minutes": overlap_minutes,
            "target_timeframes": list(target_timeframes),
            "windows": [],
            "source_changed_windows": normalize_changed_windows(merged_changed_windows),
            "source_changed_windows_hash_sha256": changed_windows_hash_sha256(
                merged_changed_windows
            ),
            "windows_hash_sha256": _sha256_json([]),
        }
    report = {
        "run_id": run_id,
        "status": status,
        "publish_decision": "publish" if status == "PASS" else "blocked",
        "mode": "baseline_update",
        "coverage_mode": coverage_mode,
        "coverage_recovery": coverage_recovery,
        "economics_mode": resolved_economics_mode,
        "runtime_boundary": {
            "orchestrator": "dagster",
            "hot_table_runtime": BASELINE_UPDATE_HOT_TABLE_RUNTIME,
            "python_role": "source_adapter_config_and_evidence",
        },
        "refresh_window_days": refresh_window_days,
        "contract_discovery_lookback_days": contract_discovery_lookback_days,
        "max_changed_window_days": max_changed_window_days,
        "refresh_overlap_minutes": refresh_overlap_minutes,
        "raw_table_path": raw_table_path.as_posix(),
        "canonical_bars_path": canonical_bars_path.as_posix(),
        "canonical_provenance_path": canonical_provenance_path.as_posix(),
        "session_schedule_mode": SESSION_SCHEDULE_MODE_AUTO_RECONSTRUCTED,
        "session_schedule_required": True,
        "raw_session_schedule_path": str(session_schedule_report.get("raw_schedule_path", "")),
        "canonical_session_intervals_path": canonical_session_intervals_path.as_posix(),
        "canonical_closed_session_dates_path": canonical_closed_session_dates_path.as_posix(),
        "canonical_session_calendar_path": canonical_session_calendar_path.as_posix(),
        "canonical_roll_map_path": canonical_roll_map_path.as_posix(),
        "raw_economics_root": raw_economics_root.as_posix(),
        "canonical_economics_root": canonical_economics_root.as_posix(),
        "source_rows": raw_report.get("source_rows", 0),
        "incremental_rows": raw_report.get("incremental_rows", 0),
        "deduplicated_rows": raw_report.get("deduplicated_rows", 0),
        "stale_rows": raw_report.get("stale_rows", 0),
        "pending_changed_windows_in": len(pending_changed_windows),
        "raw_ingest_scope": raw_report.get("native_change_scope", {}),
        "unproven_starting_references": starting_drift,
        "oi_support_scope": {
            "version": 1,
            "changed_keys": support_keys,
            "windows": support_windows,
            "input_reference": support_pending.get("support_input_reference"),
            "scope_proven": not support_pending.get("support_scope_unproven", False),
            "output_reference": support_pending.get("support_output_reference") or current_oi,
        },
        "current_changed_windows": len(current_changed_windows),
        "effective_changed_windows": len(merged_changed_windows),
        "cf_catch_up": cf_catch_up_report,
        "windowed_input_references": {
            path.stem: snapshot_inputs[path.stem]
            for path in (
                raw_table_path,
                canonical_session_intervals_path,
                canonical_closed_session_dates_path,
            )
            if path.stem in snapshot_inputs and merged_changed_windows
        },
        "economics_refresh": economics_report,
        "canonical_report": {
            "publish_protocol": canonical_report.get("publish_protocol", {}),
            "status": canonical_report.get("status"),
            "publish_decision": canonical_report.get("publish_decision"),
            "scoped_source_rows": canonical_report.get("scoped_source_rows"),
            "scoped_canonical_rows": canonical_report.get("scoped_canonical_rows"),
            "canonical_rows": canonical_report.get("canonical_rows"),
            "sidecar_refresh": canonical_report.get("sidecar_refresh"),
            "mutation_applied": canonical_report.get("mutation_applied"),
            "skipped_reason": canonical_report.get("skipped_reason"),
        },
        "artifact_paths": {
            "coverage_report": coverage_json.as_posix(),
            "coverage_table": coverage_csv.as_posix(),
            "raw_ingest_report": raw_report_path.as_posix(),
            "canonical_input_raw_ingest_report": canonical_input_report_path.as_posix(),
            "moex_request_log": request_log_path.as_posix(),
            "moex_request_latest": request_latest_path.as_posix(),
            "economics_refresh_report": str(
                economics_report.get(
                    "report_path",
                    (run_dir / "economics-refresh" / "contract-economics-report.json").as_posix()
                    if resolved_economics_mode == ECONOMICS_REFRESH_MODE_REFRESH
                    else "",
                )
            ),
            "session_schedule_report": str(session_schedule_report.get("report_path", "")),
            "official_session_schedule_report": "",
            "canonical_refresh_report": (
                canonical_refresh_report_path.as_posix()
                if canonical_refresh_report_path is not None
                else ""
            ),
            "pending_changed_windows": (
                pending_changed_windows_path.as_posix()
                if pending_changed_windows_path.exists()
                else ""
            ),
        },
        "generated_at_utc": _utc_now_iso(),
    }
    if status == "PASS":
        try:
            report["data_snapshot"] = publish_data_snapshot(
                inputs=snapshot_inputs,
                canonical_paths=[
                    canonical_bars_path,
                    canonical_provenance_path,
                    canonical_session_intervals_path,
                    canonical_session_calendar_path,
                    canonical_roll_map_path,
                ],
                canonical_roots=[canonical_bars_path.parent, canonical_economics_root],
                report=report,
                expected_current_id=expected_snapshot_id,
                provenance=snapshot_provenance,
            )
            pending_changed_windows_path.unlink(missing_ok=True)
        except Exception as exc:
            report["status"] = "BLOCKED"
            report["publish_decision"] = "blocked"
            report["snapshot_error"] = {"type": type(exc).__name__, "message": str(exc)}
            _write_pending_changed_windows(
                path=pending_changed_windows_path,
                run_id=run_id,
                changed_windows=merged_changed_windows,
                reason="snapshot_publication_failed",
            )
            _write_json(run_dir / BASELINE_UPDATE_REPORT_FILENAME, report)
            raise
    _write_json(run_dir / BASELINE_UPDATE_REPORT_FILENAME, report)
    return report
