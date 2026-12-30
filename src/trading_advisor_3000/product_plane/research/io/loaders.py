from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd

from trading_advisor_3000.product_plane.data_plane.delta_runtime import read_delta_table_frame

from .cache import ResearchCacheKey, ResearchFrameCache

if TYPE_CHECKING:
    from ..market import Market

KEY_COLUMNS = ("contour_id", "contract_id", "instrument_id", "timeframe", "ts")
MANIFEST_METADATA_COLUMNS = ("dataset_version", "contour_id", "series_mode")
BAR_METADATA_COLUMNS = (
    "dataset_version",
    "contour_id",
    "session_date",
    "session_open_ts",
    "session_close_ts",
    "bar_start_ts",
    "bar_end_ts",
    "active_contract_id",
    "series_id",
    "series_mode",
    "roll_epoch",
    "roll_event_id",
    "is_roll_bar",
    "is_first_bar_after_roll",
    "bars_since_roll",
    "price_space",
    "native_open",
    "native_high",
    "native_low",
    "native_close",
    "continuous_open",
    "continuous_high",
    "continuous_low",
    "continuous_close",
    "execution_open",
    "execution_high",
    "execution_low",
    "execution_close",
    "volume",
    "bar_usage_flags",
    "execution_roll_exit",
    "execution_min_step",
    "execution_fx_rate_to_rub",
    "execution_last_settle_price",
    "economics_effective_to_ts",
    "execution_step_price_rub",
    "execution_lot_volume",
    "execution_tick_value_currency",
    "execution_margin_required_estimate",
    "execution_margin_buffer_pct",
    "economics_effective_from_ts",
    "economics_model_version",
    "bar_index",
)
INDICATOR_METADATA_COLUMNS = (
    "dataset_version",
    "contour_id",
    "series_mode",
    "series_id",
    "indicator_set_version",
)
DERIVED_METADATA_COLUMNS = (
    "dataset_version",
    "contour_id",
    "series_mode",
    "series_id",
    "indicator_set_version",
    "derived_indicator_set_version",
)


@dataclass(frozen=True)
class ResearchSliceRequest:
    dataset_version: str
    indicator_set_version: str
    contour_id: str = "native_tradable"
    derived_indicator_set_version: str = "derived-v1"
    timeframe: str = ""
    contract_ids: tuple[str, ...] = ()
    instrument_ids: tuple[str, ...] = ()
    series_ids: tuple[str, ...] = ()
    analysis_only: bool = True
    warmup_bars: int = 0
    price_columns: tuple[str, ...] = ()
    indicator_columns: tuple[str, ...] = ()
    derived_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResearchSeriesFrame:
    contract_id: str
    instrument_id: str
    timeframe: str
    frame: pd.DataFrame
    series_id: str = ""
    series_mode: str = "contract"
    signal_frame: pd.DataFrame | None = None
    execution_frame: pd.DataFrame | None = None


def _read_frame(
    market: Market,
    table: str,
    request: ResearchSliceRequest,
    *,
    metadata: tuple[str, ...],
    payload: tuple[str, ...],
) -> pd.DataFrame:
    predicates = ["dataset_version = ?", "contour_id = ?"]
    params: list[object] = [request.dataset_version, request.contour_id]
    if table == "research_bar_views":
        if request.analysis_only:
            predicates.append("slice_role = 'analysis'")
    else:
        predicates.append("indicator_set_version = ?")
        params.append(request.indicator_set_version)
        if table == "research_derived_indicator_frames":
            predicates.append("derived_indicator_set_version = ?")
            params.append(request.derived_indicator_set_version)
    if request.timeframe:
        predicates.append("timeframe = ?")
        params.append(request.timeframe)
    for column, ids in (
        ("contract_id", request.contract_ids),
        ("instrument_id", request.instrument_ids),
        ("series_id", request.series_ids),
    ):
        if ids:
            predicates.append(f"{column} IN ({', '.join('?' for _ in ids)})")
            params.extend(ids)

    projection = "*"
    if payload:
        # Optional indicator aliases may be computed by the strategy itself.
        available = set(market.db.table(table).columns)
        columns = dict.fromkeys((*metadata, *KEY_COLUMNS, *payload))
        projection = ", ".join(
            '"' + name.replace('"', '""') + '"' for name in columns if name in available
        )
    query = f"SELECT {projection} FROM {table} WHERE {' AND '.join(predicates)}"
    return market.db.sql(query, params=params).to_arrow_table().to_pandas()


def _dedupe(values: tuple[str, ...] | list[str]) -> list[str]:
    result: list[str] = []
    for value in values:
        text = str(value).strip()
        if text and text not in result:
            result.append(text)
    return result


def _delta_filters(
    request: ResearchSliceRequest,
    *,
    include_indicator_version: bool = False,
    include_derived_version: bool = False,
) -> list[tuple[str, str, object]]:
    filters: list[tuple[str, str, object]] = [("dataset_version", "=", request.dataset_version)]
    filters.append(("contour_id", "=", request.contour_id))
    if request.analysis_only and not include_indicator_version and not include_derived_version:
        filters.append(("slice_role", "=", "analysis"))
    if request.timeframe:
        filters.append(("timeframe", "=", request.timeframe))
    if request.contract_ids:
        values = sorted(set(request.contract_ids))
        filters.append(
            ("contract_id", "=", values[0]) if len(values) == 1 else ("contract_id", "in", values)
        )
    if request.instrument_ids:
        values = sorted(set(request.instrument_ids))
        filters.append(
            ("instrument_id", "=", values[0])
            if len(values) == 1
            else ("instrument_id", "in", values)
        )
    if request.series_ids:
        values = sorted(set(request.series_ids))
        filters.append(
            ("series_id", "=", values[0]) if len(values) == 1 else ("series_id", "in", values)
        )
    if include_indicator_version:
        filters.append(("indicator_set_version", "=", request.indicator_set_version))
    if include_derived_version:
        filters.append(
            ("derived_indicator_set_version", "=", request.derived_indicator_set_version)
        )
    return filters


def _projected_columns(
    *,
    metadata_columns: tuple[str, ...],
    payload_columns: tuple[str, ...],
    filter_columns: tuple[str, ...] = (),
) -> list[str] | None:
    if not payload_columns:
        return None
    return _dedupe([*metadata_columns, *KEY_COLUMNS, *filter_columns, *payload_columns])


def _indicator_payload_columns(frame: pd.DataFrame) -> list[str]:
    reserved = {
        "dataset_version",
        "contour_id",
        "series_mode",
        "series_id",
        "indicator_set_version",
        "profile_version",
        "contract_id",
        "instrument_id",
        "timeframe",
        "ts",
        "source_bars_hash",
        "source_dataset_bars_hash",
        "row_count",
        "warmup_span",
        "null_warmup_span",
        "created_at",
        "output_columns_hash",
    }
    return [column for column in frame.columns if not _is_reserved_column(column, reserved)]


def _is_reserved_column(column: str, reserved: set[str]) -> bool:
    if column in reserved:
        return True
    for suffix in ("_x", "_y"):
        if column.endswith(suffix) and column[: -len(suffix)] in reserved:
            return True
    return False


def _derived_payload_columns(frame: pd.DataFrame, *, existing: set[str]) -> list[str]:
    reserved = {
        "dataset_version",
        "contour_id",
        "series_mode",
        "series_id",
        "indicator_set_version",
        "derived_indicator_set_version",
        "profile_version",
        "contract_id",
        "instrument_id",
        "timeframe",
        "ts",
        "source_bars_hash",
        "source_dataset_bars_hash",
        "source_indicators_hash",
        "source_inputs_hash",
        "source_mtf_hash",
        "mtf_source_family_hash",
        "source_indicator_profile_version",
        "source_indicator_output_columns_hash",
        "row_count",
        "warmup_span",
        "null_warmup_span",
        "created_at",
        "output_columns_hash",
    }
    return [
        column
        for column in frame.columns
        if not _is_reserved_column(column, reserved)
        and not column.startswith("mtf_")
        and column not in existing
    ]


def _dataset_series_mode(dataset_manifest: dict[str, object]) -> str:
    return str(dataset_manifest.get("series_mode") or "contract")


def _series_group_columns(bar_frame: pd.DataFrame, *, series_mode: str) -> list[str]:
    if series_mode == "continuous_front":
        if "series_id" not in bar_frame.columns:
            bar_frame["series_id"] = (
                bar_frame["instrument_id"].astype(str)
                + "|"
                + bar_frame["timeframe"].astype(str)
                + "|continuous_front"
            )
        return ["series_id", "instrument_id", "timeframe"]
    return ["contract_id", "instrument_id", "timeframe"]


def _local_rows_for_series(
    frame: pd.DataFrame,
    *,
    series_mode: str,
    contract_id: str,
    instrument_id: str,
    timeframe: str,
) -> pd.DataFrame:
    if frame.empty:
        return frame
    mask = (frame["instrument_id"] == instrument_id) & (frame["timeframe"] == timeframe)
    if series_mode != "continuous_front":
        mask = mask & (frame["contract_id"] == contract_id)
    return frame[mask]


def _merge_keys(*, series_mode: str) -> list[str]:
    if series_mode == "continuous_front":
        return ["instrument_id", "timeframe", "ts"]
    return ["contract_id", "instrument_id", "timeframe", "ts"]


def _frame_unique_key_columns(*, table_name: str, series_mode: str) -> tuple[str, ...]:
    if table_name == "research_bar_views":
        if series_mode == "continuous_front":
            return ("dataset_version", "contour_id", "series_mode", "series_id", "timeframe", "ts")
        return (
            "dataset_version",
            "contour_id",
            "contract_id",
            "instrument_id",
            "timeframe",
            "ts",
        )
    if table_name == "research_indicator_frames":
        return (
            "dataset_version",
            "contour_id",
            "series_mode",
            "series_id",
            "indicator_set_version",
            "timeframe",
            "ts",
        )
    if table_name == "research_derived_indicator_frames":
        return (
            "dataset_version",
            "contour_id",
            "series_mode",
            "series_id",
            "indicator_set_version",
            "derived_indicator_set_version",
            "timeframe",
            "ts",
        )
    raise ValueError(f"unsupported research frame table for uniqueness QC: {table_name}")


def _assert_unique_frame_key(
    frame: pd.DataFrame,
    *,
    table_name: str,
    key_columns: tuple[str, ...],
) -> None:
    if frame.empty:
        return
    missing = [column for column in key_columns if column not in frame.columns]
    if missing:
        raise ValueError(
            f"missing key columns for `{table_name}` uniqueness QC: {', '.join(missing)}"
        )
    counts = (
        frame.groupby(list(key_columns), dropna=False)
        .size()
        .reset_index(name="duplicate_row_count")
    )
    duplicates = counts[counts["duplicate_row_count"] > 1]
    if duplicates.empty:
        return
    duplicate_key_count = int(len(duplicates))
    duplicate_row_count = int(duplicates["duplicate_row_count"].sum())
    sample = duplicates.head(5).to_dict("records")
    raise ValueError(
        f"{table_name} violates unique({', '.join(key_columns)}): "
        f"duplicate_key_count={duplicate_key_count}; "
        f"duplicate_row_count={duplicate_row_count}; "
        f"sample={sample}"
    )


def _build_execution_frame(signal_frame: pd.DataFrame, *, series_mode: str) -> pd.DataFrame:
    execution = signal_frame.copy()
    if series_mode != "continuous_front":
        return execution
    for source, target in (
        ("execution_open", "open"),
        ("execution_high", "high"),
        ("execution_low", "low"),
        ("execution_close", "close"),
    ):
        if source in execution.columns:
            execution[target] = pd.to_numeric(execution[source], errors="coerce")
        elif target in execution.columns:
            execution[target] = float("nan")
    return execution


def load_backtest_frames(
    *,
    dataset_output_dir: Path,
    indicator_output_dir: Path,
    derived_indicator_output_dir: Path,
    request: ResearchSliceRequest,
    cache: ResearchFrameCache | None = None,
) -> tuple[tuple[ResearchSeriesFrame, ...], str, bool]:
    filter_tokens = (
        *sorted(request.contract_ids),
        *sorted(request.instrument_ids),
        *sorted(request.series_ids),
        request.dataset_version,
        request.contour_id,
        request.indicator_set_version,
        request.derived_indicator_set_version,
        "analysis" if request.analysis_only else "all",
        str(request.warmup_bars),
        "price:" + ",".join(sorted(request.price_columns)),
        "indicator:" + ",".join(sorted(request.indicator_columns)),
        "derived:" + ",".join(sorted(request.derived_columns)),
    )
    cache_key = ResearchCacheKey(
        scope="stage5-backtest-explicit-economics-v2",
        version_keys=filter_tokens,
        timeframe=request.timeframe or "all",
    )
    cache_id = cache_key.cache_id()
    if cache is not None:
        cached = cache.get(cache_key)
        if cached is not None:
            return cached, cache_id, True

    manifest_frame = read_delta_table_frame(
        dataset_output_dir / "research_datasets.delta",
        columns=list(MANIFEST_METADATA_COLUMNS),
        filters=[
            ("dataset_version", "=", request.dataset_version),
            ("contour_id", "=", request.contour_id),
        ],
    )
    series_mode = (
        _dataset_series_mode(dict(manifest_frame.iloc[0]))
        if not manifest_frame.empty
        else "contract"
    )
    bar_frame = read_delta_table_frame(
        dataset_output_dir / "research_bar_views.delta",
        columns=_projected_columns(
            metadata_columns=BAR_METADATA_COLUMNS,
            payload_columns=request.price_columns,
        ),
        filters=_delta_filters(request),
    )
    indicator_frame = (
        read_delta_table_frame(
            indicator_output_dir / "research_indicator_frames.delta",
            columns=_projected_columns(
                metadata_columns=INDICATOR_METADATA_COLUMNS,
                payload_columns=request.indicator_columns,
            ),
            filters=_delta_filters(request, include_indicator_version=True),
        )
        if request.indicator_columns
        else pd.DataFrame()
    )
    derived_frame = (
        read_delta_table_frame(
            derived_indicator_output_dir / "research_derived_indicator_frames.delta",
            columns=_projected_columns(
                metadata_columns=DERIVED_METADATA_COLUMNS,
                payload_columns=request.derived_columns,
            ),
            filters=_delta_filters(
                request,
                include_indicator_version=True,
                include_derived_version=True,
            ),
        )
        if request.derived_columns
        else pd.DataFrame()
    )
    if bar_frame.empty:
        return tuple(), cache_id, False

    _assert_unique_frame_key(
        bar_frame,
        table_name="research_bar_views",
        key_columns=_frame_unique_key_columns(
            table_name="research_bar_views", series_mode=series_mode
        ),
    )
    if not indicator_frame.empty:
        _assert_unique_frame_key(
            indicator_frame,
            table_name="research_indicator_frames",
            key_columns=_frame_unique_key_columns(
                table_name="research_indicator_frames", series_mode=series_mode
            ),
        )
    if not derived_frame.empty:
        _assert_unique_frame_key(
            derived_frame,
            table_name="research_derived_indicator_frames",
            key_columns=_frame_unique_key_columns(
                table_name="research_derived_indicator_frames", series_mode=series_mode
            ),
        )

    slices: list[ResearchSeriesFrame] = []
    group_columns = _series_group_columns(bar_frame, series_mode=series_mode)
    for group_key, base_frame in bar_frame.groupby(group_columns, sort=True):
        if series_mode == "continuous_front":
            series_id, instrument_id, timeframe = group_key
            contract_id = "continuous-front"
        else:
            contract_id, instrument_id, timeframe = group_key
            series_id = str(contract_id)
        series = base_frame.sort_values("ts").reset_index(drop=True)
        merged = series.copy()
        if not indicator_frame.empty:
            local_indicators = _local_rows_for_series(
                indicator_frame,
                series_mode=series_mode,
                contract_id=str(contract_id),
                instrument_id=str(instrument_id),
                timeframe=str(timeframe),
            )
            if not local_indicators.empty:
                indicator_columns = _indicator_payload_columns(local_indicators)
                merged = merged.merge(
                    local_indicators[[*_merge_keys(series_mode=series_mode), *indicator_columns]],
                    on=_merge_keys(series_mode=series_mode),
                    how="left",
                    validate="one_to_one",
                )
        if not derived_frame.empty:
            local_derived = _local_rows_for_series(
                derived_frame,
                series_mode=series_mode,
                contract_id=str(contract_id),
                instrument_id=str(instrument_id),
                timeframe=str(timeframe),
            )
            if not local_derived.empty:
                derived_columns = _derived_payload_columns(
                    local_derived, existing=set(merged.columns)
                )
                merged = merged.merge(
                    local_derived[[*_merge_keys(series_mode=series_mode), *derived_columns]],
                    on=_merge_keys(series_mode=series_mode),
                    how="left",
                    validate="one_to_one",
                )
        merged.index = pd.to_datetime(merged["ts"], utc=True)
        execution_frame = _build_execution_frame(merged, series_mode=series_mode)
        # A future interval endpoint is evidence for validating the next
        # settlement. It must never become a feature of an earlier signal.
        execution_only = ["economics_effective_to_ts", "execution_roll_exit"]
        if request.price_columns and "volume" not in request.price_columns:
            execution_only.append("volume")
        merged = merged.drop(columns=execution_only, errors="ignore")
        slices.append(
            ResearchSeriesFrame(
                contract_id=str(contract_id),
                instrument_id=str(instrument_id),
                timeframe=str(timeframe),
                frame=merged,
                series_id=str(series_id),
                series_mode=series_mode,
                signal_frame=merged,
                execution_frame=execution_frame,
            )
        )

    result = tuple(slices)
    if cache is not None:
        cache.set(cache_key, result)
    return result, cache_id, False
