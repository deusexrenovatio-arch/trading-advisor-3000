from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from trading_advisor_3000.product_plane.common.data_snapshots import (
    SnapshotUnavailableError,
    assert_tables_unchanged,
    capture_table,
    current_snapshot,
    open_pinned_table,
)
from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    has_delta_log,
    read_filtered_delta_table_rows,
)

from .economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
    _margin_end,
    _observed_at,
)

PUBLISHED_REUSE_MAX_SOURCE_AGE_DAYS = 3
REQUIRED_POSITIVE_FIELDS = (
    "min_step",
    "lot_volume",
    "fx_rate_to_rub",
    "mr1",
    "last_settle_price",
    "step_price_rub",
    "tick_value_currency",
    "margin_required_estimate",
)


class EconomicsSourceUnavailable(RuntimeError):
    def __init__(
        self,
        *,
        target_session_date: str,
        required_contract_ids: Sequence[str],
        missing_sources: Sequence[str],
    ) -> None:
        self.native_history_renewal: dict[str, object] | None = None
        self.target_session_date = date.fromisoformat(str(target_session_date)[:10]).isoformat()
        self.required_contract_ids = tuple(
            sorted(
                {
                    str(contract_id).strip()
                    for contract_id in required_contract_ids
                    if str(contract_id).strip()
                }
            )
        )
        self.missing_sources = tuple(
            dict.fromkeys(str(source).strip() for source in missing_sources if str(source).strip())
        )
        source_labels = {
            "indicative_fx": "no indicative FX rows",
            "rms_limits": "no RMS limits rows",
            "rms_staticparams": "no RMS staticparams rows",
        }
        missing_text = ", ".join(
            source_labels.get(source, source) for source in self.missing_sources
        )
        super().__init__(
            "MOEX economics raw refresh produced "
            f"{missing_text} for {self.target_session_date}; "
            "refusing to write partial economics raw tables"
        )


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _try_parse_utc_timestamp(value: object) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime(value.year, value.month, value.day, tzinfo=UTC)
    else:
        try:
            parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _is_positive_finite_number(value: object) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return False
    return math.isfinite(number) and number > 0


def _valid_digest(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def _complete_margin_window(flags, session, start, price_end, amount, quality):
    """Require coverage through the confirmed session close, excluding overnight."""
    end = _margin_end(flags, session, price_end)
    timeline = flags.get("margin_timeline")
    if not end or not isinstance(timeline, list) or not timeline:
        return False
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    cursor = (start - epoch) // timedelta(microseconds=1)
    for event in timeline:
        if not (
            isinstance(event, dict)
            and type(event.get("start_us")) is int
            and type(event.get("end_us")) is int
            and event["start_us"] == cursor < event["end_us"]
            and type(event.get("amount")) in (float, int)
            and _is_positive_finite_number(event["amount"])
            and event.get("quality") in ("scenario_no_k", "official_initial_margin")
            and _valid_digest(event.get("source_hash"))
        ):
            return False
        cursor = event["end_us"]
    return (
        cursor == (end - epoch) // timedelta(microseconds=1)
        and timeline[0]["amount"] == amount
        and timeline[0]["quality"] == quality
    )


def _reuse_margin_errors(row, session):
    errors = []
    if row["model_version"] != MOEX_CONTRACT_ECONOMICS_MODEL_VERSION:
        errors.append("model_version")
    if row["buffer_policy_version"] != MOEX_MARGIN_BUFFER_POLICY_VERSION:
        errors.append("buffer_policy_version")
    if str(row["expiration_date"] or "")[:10] < session.isoformat():
        errors.append("expiration_date")
    try:
        flags = json.loads(row["source_flags_json"] or "{}")
        hashes = json.loads(row["source_document_hashes_json"] or "{}")
    except (ValueError, TypeError):
        return [*errors, "margin_provenance"]
    if not isinstance(hashes, dict) or not _valid_digest(hashes.get("margin_states")):
        errors.append("margin_states")
    cutoff = _try_parse_utc_timestamp(row["effective_from_ts"])
    quality = row["model_quality"]
    if not isinstance(flags, dict):
        flags = {}
    required = ["contract_available_ts"]
    currency = str(row["quote_currency"] or "").strip().upper()
    if not currency:
        errors.append("quote_currency")
    elif currency != "RUB":
        fixing = _observed_at(flags.get("fx_available_ts"))
        captured = _observed_at(flags.get("fx_capture_ts"))
        if not (fixing and captured and cutoff and fixing <= captured <= cutoff):
            errors.append("fx_capture_ts")
    if flags.get("execution_admissible", True) is not True:
        errors.append("execution_admissible")
    calendar = flags.get("effective_session_source")
    if calendar != "canonical_session_calendar":
        errors.append("effective_session_source")
    if row["clearing_type"] != "mc":
        errors.append("clearing_type")
    if any(
        row["margin_calibration_" + name] is not None
        for name in ("factor", "as_of_date", "rank", "source")
    ):
        errors.append("margin_calibration")
    if row["margin_required_no_buffer"] != row["margin_required_estimate"]:
        errors.append("margin_required_no_buffer")
    official = row["margin_required_estimate"] if quality == "official_initial_margin" else None
    if row["official_initial_margin"] != official:
        errors.append("official_initial_margin")
    timeline = flags.get("margin_timeline")
    end = _try_parse_utc_timestamp(row["effective_to_ts"])
    if not end:
        errors.append("effective_to_ts")
    elif not cutoff or not _complete_margin_window(
        flags, session, cutoff, end, row["margin_required_estimate"], quality
    ):
        errors.append("margin_timeline")
    elif any(event["quality"] == "scenario_no_k" for event in timeline):
        required.append("risk_available_from_ts")
        if not row["maturity_rank"] or row["maturity_rank"] < 1:
            errors.append("maturity_rank")
        if row["radius_source"] not in ("source", "not_applicable_pure_rub"):
            errors.append("radius_source")
    for key in required:
        published = _observed_at(flags.get(key))
        if not published or not cutoff or published > cutoff:
            errors.append(key)
    return errors


def _published_contract_economics_coverage(
    *,
    canonical_economics_root: Path,
    source_error: EconomicsSourceUnavailable,
) -> dict[str, object]:
    table_path = canonical_economics_root / "canonical_contract_economics.delta"
    required_contract_ids = source_error.required_contract_ids
    target_session_date = date.fromisoformat(source_error.target_session_date)
    base_report: dict[str, object] = {
        "target_session_date": target_session_date.isoformat(),
        "required_contracts": len(required_contract_ids),
        "covered_contracts": 0,
        "missing_contract_ids": list(required_contract_ids),
        "invalid_contracts": {},
        "table_path": table_path.as_posix(),
        "delta_version": None,
        "max_source_age_days": PUBLISHED_REUSE_MAX_SOURCE_AGE_DAYS,
        "economics_session_dates": [],
        "effective_session_dates": [],
    }
    if not required_contract_ids:
        return {**base_report, "status": "BLOCKED", "blocked_reason": "no_required_contracts"}
    if not has_delta_log(table_path):
        return {
            **base_report,
            "status": "BLOCKED",
            "blocked_reason": "canonical_contract_economics_missing",
        }

    reference = capture_table(table_path)
    published = current_snapshot(
        canonical_economics_root.parent / "moex/baseline-4y-current/.data_snapshots"
    )
    if (
        published is not None
        and published["tables"].get("canonical_contract_economics") != reference
    ):
        raise SnapshotUnavailableError("reused economics differs from its selected publication")

    rows = read_filtered_delta_table_rows(
        table_path,
        filters=[
            ("contract_id", "in", list(required_contract_ids)),
            ("effective_session_date", "=", target_session_date.isoformat()),
        ],
        columns=[
            "contract_id",
            "economics_session_date",
            "effective_session_date",
            "effective_from_ts",
            "effective_to_ts",
            *REQUIRED_POSITIVE_FIELDS,
            "quote_currency",
            "model_quality",
            "model_version",
            "buffer_policy_version",
            "official_initial_margin",
            "margin_calibration_as_of_date",
            "clearing_type",
            "margin_calibration_factor",
            "margin_calibration_rank",
            "maturity_rank",
            "radius_source",
            "margin_required_no_buffer",
            "margin_calibration_source",
            "expiration_date",
            "source_flags_json",
            "source_document_hashes_json",
        ],
    )
    target_day_start_utc = datetime(
        target_session_date.year,
        target_session_date.month,
        target_session_date.day,
        tzinfo=UTC,
    )
    target_day_end_utc = target_day_start_utc + timedelta(days=1)
    rows_by_contract: dict[str, list[dict[str, object]]] = {
        contract_id: [] for contract_id in required_contract_ids
    }
    for row in rows:
        contract_id = str(row.get("contract_id") or "").strip()
        if contract_id not in rows_by_contract:
            continue
        rows_by_contract[contract_id].append(row)

    missing_contract_ids: list[str] = []
    invalid_contracts: dict[str, list[str]] = {}
    covered_rows: list[dict[str, object]] = []
    source_age_days: list[int] = []
    for contract_id in required_contract_ids:
        candidates: list[dict[str, object]] = []
        for row in rows_by_contract[contract_id]:
            # Mere wall-clock overlap cannot prove this is the same trading session.
            if str(row["effective_session_date"])[:10] != target_session_date.isoformat():
                continue
            effective_from = _try_parse_utc_timestamp(row.get("effective_from_ts"))
            effective_to = _try_parse_utc_timestamp(row.get("effective_to_ts"))
            if effective_from is None or effective_from >= target_day_end_utc:
                continue
            if effective_to is not None and (
                effective_to <= effective_from or effective_to <= target_day_start_utc
            ):
                continue
            candidates.append(row)
        if not candidates:
            missing_contract_ids.append(contract_id)
            continue
        if len(candidates) != 1:
            invalid_contracts[contract_id] = [f"ambiguous_active_intervals={len(candidates)}"]
            continue
        row = candidates[0]
        invalid_fields = [
            field_name
            for field_name in REQUIRED_POSITIVE_FIELDS
            if not _is_positive_finite_number(row.get(field_name))
        ]
        invalid_fields.extend(_reuse_margin_errors(row, target_session_date))
        try:
            economics_session_date = date.fromisoformat(
                str(row.get("economics_session_date") or "")[:10]
            )
        except ValueError:
            invalid_fields.append("economics_session_date")
        else:
            source_age = (target_session_date - economics_session_date).days
            if source_age < 0 or source_age > PUBLISHED_REUSE_MAX_SOURCE_AGE_DAYS:
                invalid_fields.append(f"source_age_days={source_age}")
            else:
                source_age_days.append(source_age)
        if invalid_fields:
            invalid_contracts[contract_id] = sorted(set(invalid_fields))
            continue
        covered_rows.append(row)

    assert_tables_unchanged({"reused_economics": reference})
    coverage_status = "PASS" if not missing_contract_ids and not invalid_contracts else "BLOCKED"
    return {
        **base_report,
        "status": coverage_status,
        "blocked_reason": "" if coverage_status == "PASS" else "coverage_gap",
        "covered_contracts": len(covered_rows),
        "missing_contract_ids": missing_contract_ids,
        "invalid_contracts": invalid_contracts,
        "delta_version": reference["delta_version"],
        "table_reference": reference,
        "published_snapshot_id": published["snapshot_id"] if published else None,
        "economics_session_dates": sorted(
            {str(row.get("economics_session_date") or "")[:10] for row in covered_rows}
        ),
        "effective_session_dates": sorted(
            {str(row.get("effective_session_date") or "")[:10] for row in covered_rows}
        ),
        "source_age_days_max": max(source_age_days) if source_age_days else None,
    }


def _snapshot_card(row, day, pages):
    card = json.loads(row["raw_payload_json"])
    if (
        row["source_document_id"] == f"snapshot:{row['moex_secid']}:{day}"
        and row["board"] == "RFUD"
        and row["source_document_hash"]
        == hashlib.sha256(row["raw_payload_json"].encode("utf-8")).hexdigest()
        and row["snapshot_metadata_json"]
        and json.loads(row["snapshot_metadata_json"]) == pages
        and card.get("SECID") == row["moex_secid"]
        and card.get("BOARDID") == "RFUD"
    ):
        return card
    return {}


def _weekend_prelistings(coverage, source_error, raw_reference, ingest_till_utc):
    """MOEX SPECTRA В§2.12.3: new instruments start after the additional session."""
    renewal = source_error.native_history_renewal or {}
    check = renewal.get("current_crosscheck", {})
    observed_pages = check.get("source_audit", {}).get("pages", [])
    missing = coverage["missing_contract_ids"]
    day = date.fromisoformat(source_error.target_session_date)
    close = datetime.combine(
        day + timedelta(days=1), datetime.min.time(), ZoneInfo("Europe/Moscow")
    )
    if (
        not missing
        or not raw_reference
        or not coverage.get("published_snapshot_id")
        or set(source_error.missing_sources) != {"rms_limits", "rms_staticparams"}
        or check.get("status") != "PASS"
        or not check.get("source_trade_date")
        or not observed_pages
        or _try_parse_utc_timestamp(ingest_till_utc) != close
    ):
        return {}
    observed_day = date.fromisoformat(check["source_trade_date"])
    if observed_day < day:
        return {}
    checked = {row["secid"] for row in check["contracts"]}
    table = open_pinned_table(raw_reference)
    rows = table.to_pyarrow_table(
        filters=[
            [("moex_secid", "in", missing), ("trade_date", "<=", observed_day)],
            [("source_id", "=", "moex_iss_futures_securities"), ("trade_date", "=", day)],
        ],
        columns=[
            "moex_secid",
            "trade_date",
            "source_id",
            "source_document_id",
            "source_document_hash",
            "board",
            "raw_payload_json",
            "snapshot_metadata_json",
        ],
    ).to_pylist()
    target_pages = observed_pages
    if observed_day > day:
        catalog = [
            r
            for r in rows
            if r["trade_date"] == day and r["source_id"] == "moex_iss_futures_securities"
        ]
        if len(catalog) != len(checked) or {r["moex_secid"] for r in catalog} != checked:
            return {}
        target_pages = json.loads(catalog[0]["snapshot_metadata_json"] or "[]")
        if not target_pages or not all(_snapshot_card(r, day, target_pages) for r in catalog):
            return {}
    session = (observed_pages[0].get("session_calendar") or {}).get("trade_session_date")
    if not session or observed_day >= date.fromisoformat(session):
        return {}
    # Each actual date needs its own issuer receipt, including a delayed retry's closed day.
    for receipt_day, pages in ((day, target_pages), (observed_day, observed_pages)):
        calendar = pages[0].get("session_calendar") or {}
        if (
            calendar.get("reason") != "W"
            or calendar.get("engine") != "futures"
            or type(calendar.get("is_traded")) is not int
            or calendar["is_traded"] != 1
            or calendar.get("date") != receipt_day.isoformat()
            or calendar.get("trade_session_date") != session
            or any(
                page.get("session_calendar") != calendar
                or page["dataversion"].get("trade_date") != receipt_day.isoformat()
                or page["dataversion"].get("trade_session_date") != session
                for page in pages
            )
        ):
            return {}
    deferred = {}
    for secid in sorted(checked.intersection(missing)):
        records = [r for r in rows if r["moex_secid"] == secid]
        if any(r["source_id"] != "moex_iss_futures_securities" for r in records):
            continue
        cards = []
        for card_day, pages in ((day, target_pages), (observed_day, observed_pages)):
            candidates = [r for r in records if r["trade_date"] == card_day]
            card = _snapshot_card(candidates[0], card_day, pages) if len(candidates) == 1 else {}
            cards.append(card)
        if all(
            type(c.get("NEW_INSTRUMENT")) is int
            and c["NEW_INSTRUMENT"] == 1
            and c.get("FRSTTRADE") == session
            for c in cards
        ):
            row = next(r for r in records if r["trade_date"] == day)
            deferred[secid] = {
                "first_trade_date": session,
                "source_document_hash": row["source_document_hash"],
                "source_document_id": row["source_document_id"],
                "closed_date": day.isoformat(),
                "observation_date": observed_day.isoformat(),
                "closed_session_calendar": target_pages[0]["session_calendar"],
            }
    return deferred


def reuse_published_economics_after_source_unavailable(
    *,
    canonical_economics_root: Path,
    evidence_dir: Path,
    run_id: str,
    source_error: EconomicsSourceUnavailable,
    ingest_till_utc: str | None = None,
) -> dict[str, object]:
    renewal = source_error.native_history_renewal
    renewal_references = dict(renewal["tables"]) if renewal is not None else {}
    if renewal is not None and set(renewal_references) != {"raw", "prepared", "oi"}:
        raise ValueError("native history fallback requires exact raw/prepared/oi references")
    # The native renewal owner returns table identity/version refs, not snapshot refs.
    # Build validation refs separately; retain the producer's exact report payload.
    renewal_tables = {}
    for name, reference in renewal_references.items():
        pinned = capture_table(
            Path(str(reference["table_path"])), version=reference["delta_version"]
        )
        if pinned["table_id"] != reference["table_id"]:
            raise SnapshotUnavailableError(f"native history renewal table identity changed: {name}")
        renewal_tables[name] = pinned
    assert_tables_unchanged(renewal_tables)
    coverage = _published_contract_economics_coverage(
        canonical_economics_root=canonical_economics_root,
        source_error=source_error,
    )
    deferred = _weekend_prelistings(
        coverage, source_error, renewal_tables.get("raw"), ingest_till_utc
    )
    if deferred:
        coverage["catalog_contracts"] = coverage["required_contracts"]
        coverage["deferred_prelistings"] = deferred
        coverage["required_contracts"] -= len(deferred)
        coverage["missing_contract_ids"] = sorted(
            set(coverage["missing_contract_ids"]) - deferred.keys()
        )
        if (
            coverage["required_contracts"] > 0
            and coverage["covered_contracts"] == coverage["required_contracts"]
        ):
            coverage.update(status="PASS", blocked_reason="")
    assert_tables_unchanged(renewal_tables)
    coverage_passed = coverage["status"] == "PASS"
    report_path = evidence_dir / "contract-economics-report.json"
    report: dict[str, object] = {
        "status": "PASS-NOOP" if coverage_passed else "BLOCKED",
        "mode": "baseline_update_economics_refresh",
        "run_id": run_id,
        "refresh_status": "DEFERRED",
        "skipped_reason": "published_economics_covers_target" if coverage_passed else "",
        "blocked_reason": "" if coverage_passed else "published_economics_coverage_failed",
        "source_unavailable": {
            "error_type": type(source_error).__name__,
            "error_message": str(source_error),
            "target_session_date": source_error.target_session_date,
            "missing_sources": list(source_error.missing_sources),
            "required_contract_ids": list(source_error.required_contract_ids),
        },
        "published_coverage": coverage,
        "row_counts": {
            "canonical_contract_economics": int(coverage["covered_contracts"]),
        },
        "missing_economics_rows": 0
        if coverage_passed
        else (len(coverage["missing_contract_ids"]) + len(coverage["invalid_contracts"])),
        "defaulted_radius_rows": 0,
        "official_margin_dominates_rows": 0,
        "formula_margin_dominates_rows": 0,
        "affected_downstream_partitions": [],
        "report_path": report_path.as_posix(),
        "generated_at_utc": _utc_now_iso(),
    }
    if renewal is not None:
        report["native_history_renewal"] = renewal
        report["snapshot_inputs"] = {
            (
                "canonical_contract_parameters"
                if Path(renewal_tables["prepared"]["table_path"]).stem
                == "canonical_contract_parameters"
                else "prepared_raw_moex_contract_securities"
            ): renewal_tables["prepared"]
        }
    _write_json(report_path, report)
    if not coverage_passed:
        missing = ",".join(str(item) for item in coverage["missing_contract_ids"])
        invalid = ",".join(str(item) for item in coverage["invalid_contracts"])
        details = "; ".join(
            item
            for item in (
                f"missing={missing}" if missing else "",
                f"invalid={invalid}" if invalid else "",
                f"reason={coverage['blocked_reason']}",
            )
            if item
        )
        raise RuntimeError(
            f"{source_error}; published economics coverage failed: {details}"
        ) from source_error
    return report
