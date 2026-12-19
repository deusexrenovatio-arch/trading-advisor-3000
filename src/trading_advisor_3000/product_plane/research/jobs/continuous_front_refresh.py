from __future__ import annotations

import argparse
import json
from pathlib import Path

from trading_advisor_3000.product_plane.research.datasets import ContinuousFrontPolicy
from trading_advisor_3000.spark_jobs import DEFAULT_SPARK_MASTER, run_continuous_front_spark_job


def _csv(value: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in value.split(",") if item.strip())


def _jsonable(value: object) -> object:
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    if hasattr(value, "to_dict") and callable(value.to_dict):
        return _jsonable(value.to_dict())
    return value


def _print_summary(report: dict[str, object]) -> None:
    print(json.dumps(_jsonable(report), ensure_ascii=False))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the continuous_front_refresh Spark contour.")
    parser.add_argument(
        "--canonical-output-dir", required=True, help="Directory containing canonical Delta tables."
    )
    parser.add_argument(
        "--output-dir", required=True, help="Directory for continuous_front Delta outputs."
    )
    parser.add_argument("--dataset-version", required=True)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--operation", choices=["rebuild"])
    selection.add_argument(
        "--admission-path", help="Frozen daily admission JSON issued by Research."
    )
    parser.add_argument("--run-id", default="continuous_front_refresh")
    parser.add_argument(
        "--instruments", default="", help="Optional comma-separated instrument ids."
    )
    parser.add_argument("--timeframes", default="", help="Optional comma-separated timeframes.")
    parser.add_argument("--start-ts", default="", help="Optional inclusive UTC start timestamp.")
    parser.add_argument("--end-ts", default="", help="Optional inclusive UTC end timestamp.")
    parser.add_argument(
        "--canonical-contract-economics-path",
        default="",
        help="Optional canonical_contract_economics Delta table.",
    )
    parser.add_argument(
        "--calendar-roll-schedule",
        default="",
        help="Pinned source-calendar metadata JSON; facts relative to output-dir.",
    )
    parser.add_argument("--spark-master", default=DEFAULT_SPARK_MASTER)
    parser.add_argument(
        "--roll-policy-version", default="front_calendar_expiry_t2_session_0900_2350_v1"
    )
    parser.add_argument("--roll-policy-mode", default="calendar_expiry_v1")
    parser.add_argument("--primary-metric", default="volume")
    parser.add_argument("--secondary-metric", default="open_interest")
    parser.add_argument("--confirmation-bars", type=int, default=1)
    parser.add_argument("--candidate-share-min", type=float, default=0.0)
    parser.add_argument("--advantage-ratio-min", type=float, default=1.0)
    parser.add_argument("--switch-timing", default="first_active_bar_on_or_after_roll_session")
    parser.add_argument("--tie-breaker", default="maturity_order_then_contract_id")
    parser.add_argument(
        "--reference-price-policy", default="last_old_active_close_to_first_new_active_close"
    )
    parser.add_argument("--session-policy", default="research_regular_0900_2350")
    parser.add_argument("--session-timezone", default="Europe/Moscow")
    parser.add_argument("--session-start-time", default="09:00")
    parser.add_argument("--session-end-time", default="23:50")
    parser.add_argument("--expected-timeline-mode", default="active_contract_bars")
    parser.add_argument("--calendar-roll-offset-trading-days", type=int, default=2)
    return parser


def run_continuous_front_refresh_job(
    *,
    canonical_output_dir: Path,
    output_dir: Path,
    dataset_version: str,
    operation: str | None = None,
    refresh_admission: dict | None = None,
    run_id: str = "continuous_front_refresh",
    instruments: tuple[str, ...] = (),
    timeframes: tuple[str, ...] = (),
    start_ts: str = "",
    end_ts: str = "",
    canonical_contract_economics_path: Path | None = None,
    spark_master: str = DEFAULT_SPARK_MASTER,
    policy: ContinuousFrontPolicy | None = None,
    calendar_roll_schedule=None,
) -> dict[str, object]:
    return run_continuous_front_spark_job(
        operation=operation,
        refresh_admission=refresh_admission,
        refresh_windows=(refresh_admission or {}).get("effective_windows"),
        canonical_bars_path=canonical_output_dir / "canonical_bars.delta",
        canonical_bar_provenance_path=canonical_output_dir / "canonical_bar_provenance.delta"
        if canonical_contract_economics_path is not None
        else None,
        canonical_session_calendar_path=canonical_output_dir / "canonical_session_calendar.delta",
        canonical_roll_map_path=canonical_output_dir / "canonical_roll_map.delta",
        output_dir=output_dir,
        dataset_version=dataset_version,
        policy=policy,
        run_id=run_id,
        instrument_ids=instruments,
        timeframes=timeframes,
        start_ts=start_ts or None,
        end_ts=end_ts or None,
        canonical_contract_economics_path=canonical_contract_economics_path,
        spark_master=spark_master,
        calendar_roll_schedule=calendar_roll_schedule,
    )


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.admission_path:
        raise ValueError(
            "daily refresh requires the canonical Dagster data-prep job; "
            "direct native CLI is rebuild-only"
        )
    policy = ContinuousFrontPolicy.from_config(
        {
            "roll_policy_version": args.roll_policy_version,
            "roll_policy_mode": args.roll_policy_mode,
            "primary_metric": args.primary_metric,
            "secondary_metric": args.secondary_metric,
            "confirmation_bars": args.confirmation_bars,
            "candidate_share_min": args.candidate_share_min,
            "advantage_ratio_min": args.advantage_ratio_min,
            "switch_timing": args.switch_timing,
            "tie_breaker": args.tie_breaker,
            "reference_price_policy": args.reference_price_policy,
            "session_policy": args.session_policy,
            "session_timezone": args.session_timezone,
            "session_start_time": args.session_start_time,
            "session_end_time": args.session_end_time,
            "expected_timeline_mode": args.expected_timeline_mode,
            "calendar_roll_offset_trading_days": args.calendar_roll_offset_trading_days,
        }
    )
    payload = run_continuous_front_refresh_job(
        operation=args.operation,
        calendar_roll_schedule=json.loads(
            Path(args.calendar_roll_schedule).read_text(encoding="utf-8")
        )
        if args.calendar_roll_schedule
        else None,
        refresh_admission=json.loads(Path(args.admission_path).read_text(encoding="utf-8"))
        if args.admission_path
        else None,
        canonical_output_dir=Path(args.canonical_output_dir),
        output_dir=Path(args.output_dir),
        dataset_version=args.dataset_version,
        run_id=args.run_id,
        instruments=_csv(args.instruments),
        timeframes=_csv(args.timeframes),
        start_ts=args.start_ts,
        end_ts=args.end_ts,
        canonical_contract_economics_path=(
            Path(args.canonical_contract_economics_path)
            if args.canonical_contract_economics_path.strip()
            else None
        ),
        spark_master=args.spark_master,
        policy=policy,
    )
    _print_summary(payload)
    return 0 if payload["status"] in {"PASS", "SKIP"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
