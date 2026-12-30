from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Callable, Mapping

from trading_advisor_3000.product_plane.common.data_snapshots import (
    open_pinned_table,
    read_spark_delta,
    snapshot_table_reference,
)
from trading_advisor_3000.product_plane.common.table_layout import (
    YEAR_PARTITION_COLUMN,
    compact_spark_table,
    with_spark_close_year,
)
from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    count_delta_table_rows,
    delta_table_columns,
    has_delta_log,
)
from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
)
from trading_advisor_3000.product_plane.research.admission import admitted_compute
from trading_advisor_3000.product_plane.research.datasets import (
    ContinuousFrontPolicy,
    ResearchDatasetManifest,
    materialize_research_dataset,
)
from trading_advisor_3000.product_plane.research.datasets.bar_usage import (
    BAR_USAGE_POLICY_ID,
    BAR_USAGE_PROFILE_FLAGS,
    SPECIAL_SESSION_CLASSES,
)
from trading_advisor_3000.product_plane.research.datasets.materialize import (
    research_dataset_store_contract,
)
from trading_advisor_3000.product_plane.runtime.stage_timings import (
    StageTimings,
    record_skipped_stage,
    record_stage_timing,
    stage_timer,
)

from .canonical_bars_job import DEFAULT_SPARK_MASTER, _create_spark_session
from .moex_canonicalization_job import MOEX_SESSION_TIMEZONE

RESEARCH_L0_CONTOURS = ("native_tradable", "pit_active_front")
DAILY_TIMEFRAMES = ("1d", "d", "daily")
WEEKLY_TIMEFRAMES = ("1w", "1wk", "w", "weekly")


@dataclass(frozen=True)
class ResearchBarViewsSparkJobSpec:
    app_name: str = "ta3000-research-bar-views-l0"
    delta_reader: str = "spark"
    delta_writer: str = "spark"


@dataclass(frozen=True)
class BarUsageContextFrames:
    intervals: object
    day_meta: object
    expected_weekly: object
    actual_daily: object

    def unpersist(self) -> None:
        for frame in (self.intervals, self.day_meta, self.expected_weekly, self.actual_daily):
            unpersist = getattr(frame, "unpersist", None)
            if callable(unpersist):
                unpersist()


def build_research_l0_sql_plan() -> str:
    return """
    native_tradable:
      canonical_bars + canonical_bar_provenance + canonical_session_intervals
      + canonical_session_calendar + canonical_roll_map
      -> research_bar_views(contour_id='native_tradable', series_mode='contract')
    pit_active_front:
      continuous_front_bars + canonical_bar_provenance + canonical_session_intervals
      + canonical_session_calendar
      -> research_bar_views(contour_id='pit_active_front', series_mode='continuous_front')
    write:
      Delta scoped replace of research_bar_views and research_instrument_tree
      keyed by dataset_version + contour_id + series_mode + series_id + timeframe + ts
    """.strip()


def _utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _latest_delta_version(table_path: Path) -> int | None:
    reference = snapshot_table_reference(table_path)
    if reference is not None:
        return open_pinned_table(reference).version()
    log_dir = table_path / "_delta_log"
    if not log_dir.exists():
        return None
    versions: list[int] = []
    for item in log_dir.glob("*.json"):
        try:
            versions.append(int(item.stem))
        except ValueError:
            continue
    return max(versions) if versions else None


def _delta_log_hash(table_path: Path) -> str:
    reference = snapshot_table_reference(table_path)
    version = open_pinned_table(reference).version() if reference is not None else None
    log_dir = table_path / "_delta_log"
    digest = hashlib.sha256()
    if not log_dir.exists():
        return ""
    for item in sorted(log_dir.glob("*.json")):
        if version is not None:
            commit = item.name.split(".", 1)[0]
            if len(commit) != 20 or not commit.isdigit():
                raise ValueError(f"unversioned Delta log metadata: {item}")
            if int(commit) > version:
                continue
        digest.update(item.name.encode("utf-8"))
        digest.update(str(item.stat().st_size).encode("utf-8"))
    return digest.hexdigest()[:16].upper()


def _delta_table_partition_columns(spark: object, table_path: Path) -> tuple[str, ...] | None:
    if not has_delta_log(table_path):
        return None
    from delta.tables import DeltaTable  # type: ignore[import-not-found]

    rows = DeltaTable.forPath(spark, str(table_path)).detail().select("partitionColumns").collect()
    if not rows:
        return ()
    return tuple(str(item) for item in (rows[0]["partitionColumns"] or []))


def _delta_table_layout_matches_contract(
    *, spark: object, table_path: Path, table_name: str
) -> bool:
    actual = _delta_table_partition_columns(spark, table_path)
    if actual is None:
        return False
    contract = research_dataset_store_contract()[table_name]
    expected = tuple(str(item) for item in list(contract.get("partition_by") or []))
    return actual == expected


def _combined_source_hash(source_hashes: dict[str, str], keys: tuple[str, ...]) -> str:
    digest = hashlib.sha256()
    for key in keys:
        digest.update(key.encode("utf-8"))
        digest.update(b":")
        digest.update(source_hashes.get(key, "").encode("utf-8"))
        digest.update(b"|")
    return digest.hexdigest()[:16].upper()


def _schema_from_contract(table_name: str) -> str:
    table = research_dataset_store_contract()[table_name]
    contract = {**table["columns"], **table.get("physical_columns", {})}
    spark_types = {
        "string": "STRING",
        "timestamp": "TIMESTAMP",
        "date": "DATE",
        "int": "INT",
        "bigint": "BIGINT",
        "double": "DOUBLE",
        "boolean": "BOOLEAN",
        "json": "STRING",
    }
    return ",".join(f"{name} {spark_types[kind]}" for name, kind in contract.items())


def _empty_dataframe(spark: object, table_name: str):
    return spark.createDataFrame([], _schema_from_contract(table_name))


def _cast_to_contract(dataframe, table_name: str):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    contract = research_dataset_store_contract()[table_name]
    columns = contract["columns"]
    close_column = contract.get("partition_close_column")
    if close_column in dataframe.columns:
        if dataframe.schema[close_column].dataType.simpleString() == "timestamp_ntz":
            raise ValueError("research physical close timestamps require LTZ instants")
    casted = dataframe
    for column, kind in columns.items():
        if column not in casted.columns:
            casted = casted.withColumn(column, F.lit(None))
        if kind == "json":
            casted = casted.withColumn(column, F.to_json(F.col(column)))
        elif kind == "timestamp":
            casted = casted.withColumn(column, F.col(column).cast("timestamp"))
        elif kind == "date":
            casted = casted.withColumn(column, F.col(column).cast("date"))
        elif kind == "bigint":
            casted = casted.withColumn(column, F.col(column).cast("long"))
        else:
            casted = casted.withColumn(column, F.col(column).cast(kind))
    casted = casted.select(*columns.keys())
    if YEAR_PARTITION_COLUMN in contract.get("physical_columns", {}):
        # bar_end_ts is the existing authoritative provenance close for both
        # native and CF views. Do not derive a close from the bar-open key ts.
        casted = with_spark_close_year(
            casted.withColumn("ts_close", F.col(str(close_column))), functions=F
        ).drop("ts_close")
    return casted


def _apply_filters(dataframe, *, instrument_ids: tuple[str, ...], timeframes: tuple[str, ...]):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    filtered = dataframe
    if instrument_ids:
        filtered = filtered.where(F.col("instrument_id").isin([*instrument_ids]))
    if timeframes:
        filtered = filtered.where(F.col("timeframe").isin([*timeframes]))
    return filtered


def _optional_casted_column(dataframe, names: tuple[str, ...], spark_type: str):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    for name in names:
        if name in dataframe.columns:
            return F.col(name).cast(spark_type)
    return F.lit(None).cast(spark_type)


def _optional_bool_column(dataframe, names: tuple[str, ...]):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    for name in names:
        if name in dataframe.columns:
            return F.coalesce(F.col(name).cast("boolean"), F.lit(False))
    return F.lit(False)


def _require_columns(dataframe, *, table_name: str, columns: tuple[str, ...]) -> None:
    missing = [column for column in columns if column not in dataframe.columns]
    if missing:
        raise RuntimeError(f"missing required {table_name} columns: {', '.join(sorted(missing))}")


def _json_safe_value(value: object) -> object:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _assert_unique_by_key(
    dataframe,
    *,
    table_name: str,
    key_columns: tuple[str, ...],
    frame_role: str,
) -> None:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    _require_columns(dataframe, table_name=table_name, columns=key_columns)
    duplicate_count_column = "__duplicate_key_count"
    duplicates = (
        dataframe.groupBy(*[F.col(column_name) for column_name in key_columns])
        .count()
        .withColumnRenamed("count", duplicate_count_column)
        .where(F.col(duplicate_count_column) > F.lit(1))
        .orderBy(*[F.col(column_name).asc_nulls_first() for column_name in key_columns])
        .limit(5)
        .collect()
    )
    if not duplicates:
        return

    samples = []
    for row in duplicates:
        payload = row.asDict()
        samples.append(
            {column_name: _json_safe_value(payload.get(column_name)) for column_name in key_columns}
            | {"count": int(payload[duplicate_count_column])}
        )
    raise RuntimeError(
        f"{table_name} {frame_role} violates key uniqueness on "
        f"{', '.join(key_columns)}; duplicate key samples: "
        f"{json.dumps(samples, ensure_ascii=False, sort_keys=True)}"
    )


def _canonical_provenance_frame(spark: object, table_path: Path):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    provenance = read_spark_delta(spark, str(table_path))
    _require_columns(
        provenance,
        table_name="canonical_bar_provenance",
        columns=(
            "contract_id",
            "timeframe",
            "ts",
            "bar_start_ts",
            "bar_end_ts",
            "session_interval_id",
        ),
    )
    return provenance.select(
        F.col("contract_id").alias("prov_contract_id"),
        F.col("timeframe").alias("prov_timeframe"),
        F.col("ts").alias("prov_ts"),
        F.col("bar_start_ts").cast("timestamp").alias("bar_start_ts"),
        F.col("bar_end_ts").cast("timestamp").alias("bar_end_ts"),
        _optional_casted_column(provenance, ("source_interval",), "int").alias("source_interval"),
        F.col("session_interval_id").cast("string").alias("provenance_session_interval_id"),
        _optional_bool_column(
            provenance, ("is_boundary_bar", "boundary_bar", "boundary_marker")
        ).alias("provenance_boundary_bar"),
        _optional_bool_column(
            provenance, ("is_shortened_bar", "shortened_bar", "shortened_marker")
        ).alias("provenance_shortened_bar"),
    )


def _session_calendar_frame(
    spark: object,
    table_path: Path,
    *,
    instrument_ids: tuple[str, ...] = (),
    timeframes: tuple[str, ...] = (),
    start_ts: str | None = None,
    end_ts: str | None = None,
):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    calendar = read_spark_delta(spark, str(table_path))
    if instrument_ids:
        calendar = calendar.where(F.col("instrument_id").isin([*instrument_ids]))
    if timeframes:
        calendar = calendar.where(F.col("timeframe").isin([*timeframes]))
    if start_ts:
        calendar = calendar.where(
            F.col("session_date") >= F.date_sub(F.to_date(F.lit(start_ts)), 7)
        )
    if end_ts:
        calendar = calendar.where(F.col("session_date") <= F.date_add(F.to_date(F.lit(end_ts)), 7))
    _require_columns(
        calendar,
        table_name="canonical_session_calendar",
        columns=(
            "instrument_id",
            "timeframe",
            "session_date",
            "session_open_ts",
            "session_close_ts",
            "session_class",
        ),
    )
    return calendar.select(
        F.col("instrument_id").alias("cal_instrument_id"),
        F.col("timeframe").alias("cal_timeframe"),
        F.col("session_date").alias("cal_session_date"),
        F.col("session_open_ts"),
        F.col("session_close_ts"),
        F.col("session_class").cast("string").alias("calendar_session_class"),
    )


def _session_intervals_frame(spark: object, table_path: Path):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    intervals = read_spark_delta(spark, str(table_path))
    interval_type = _optional_casted_column(intervals, ("interval_type",), "string")
    return intervals.select(
        F.col("instrument_id").alias("interval_instrument_id"),
        F.col("session_date").alias("interval_session_date"),
        _optional_casted_column(intervals, ("interval_id", "session_interval_id"), "string").alias(
            "interval_id"
        ),
        _optional_casted_column(intervals, ("interval_seq",), "int").alias("interval_seq"),
        F.col("expected_open_ts").alias("interval_open_ts"),
        F.col("expected_close_ts").alias("interval_close_ts"),
        _optional_casted_column(intervals, ("session_class",), "string").alias(
            "interval_session_class"
        ),
        interval_type.alias("interval_type"),
        (
            _optional_bool_column(intervals, ("is_shortened_bar", "shortened_bar"))
            | F.lower(F.coalesce(interval_type, F.lit(""))).contains("shortened")
        ).alias("interval_shortened_bar"),
    )


def _bar_usage_flags_expression(profile_column):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    entries = []
    for profile, flags in BAR_USAGE_PROFILE_FLAGS.items():
        entries.extend((F.lit(profile), F.lit(flags)))
    return F.create_map(*entries)[profile_column]


def _bar_usage_context_frames(
    *,
    spark: object,
    canonical_bars_path: Path,
    canonical_session_intervals_path: Path,
    instrument_ids: tuple[str, ...] = (),
    start_ts: str | None = None,
    end_ts: str | None = None,
    warmup_bars: int = 0,
) -> BarUsageContextFrames:
    from pyspark import StorageLevel  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    scoped_start_ts = start_ts if warmup_bars <= 0 else None
    intervals = _session_intervals_frame(spark, canonical_session_intervals_path)
    if instrument_ids:
        intervals = intervals.where(F.col("interval_instrument_id").isin([*instrument_ids]))
    if scoped_start_ts:
        intervals = intervals.where(
            F.col("interval_session_date") >= F.date_sub(F.to_date(F.lit(scoped_start_ts)), 7)
        )
    if end_ts:
        intervals = intervals.where(
            F.col("interval_session_date") <= F.date_add(F.to_date(F.lit(end_ts)), 7)
        )
    intervals = intervals.persist(StorageLevel.MEMORY_AND_DISK)
    day_meta = (
        intervals.groupBy("interval_instrument_id", "interval_session_date")
        .agg(
            F.max(
                F.when(
                    F.col("interval_session_class") == F.lit("partial_or_gap"),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias("day_partial"),
            F.max(
                F.when(
                    F.col("interval_session_class").isin([*SPECIAL_SESSION_CLASSES]),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias("day_special"),
            F.max(
                F.when(
                    F.col("interval_session_class").isin([*SPECIAL_SESSION_CLASSES]),
                    F.col("interval_session_class"),
                )
            ).alias("day_special_class"),
            F.max(F.col("interval_shortened_bar").cast("int")).alias("day_shortened"),
        )
        .withColumn(
            "day_session_class",
            F.when(F.col("day_partial") > F.lit(0), F.lit("partial_or_gap"))
            .when(
                F.col("day_special") > F.lit(0),
                F.coalesce(F.col("day_special_class"), F.lit("short")),
            )
            .otherwise(F.lit("regular")),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    expected_weekly = (
        day_meta.withColumn(
            "week_start",
            F.to_date(
                F.date_trunc("week", F.to_timestamp(F.col("interval_session_date").cast("string")))
            ),
        )
        .groupBy("interval_instrument_id", "week_start")
        .agg(
            F.count(F.lit(1)).alias("expected_traded_sessions"),
            F.sum("day_partial").alias("weekly_partial_count"),
            F.sum("day_special").alias("weekly_special_count"),
            F.sum("day_shortened").alias("weekly_shortened_count"),
        )
        .withColumnRenamed("interval_instrument_id", "weekly_expected_instrument_id")
        .withColumnRenamed("week_start", "weekly_expected_week_start")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    day_meta = day_meta.withColumnRenamed(
        "interval_instrument_id", "day_instrument_id"
    ).withColumnRenamed("interval_session_date", "day_session_date")
    actual_daily = read_spark_delta(spark, str(canonical_bars_path)).where(
        F.lower(F.col("timeframe")).isin([*DAILY_TIMEFRAMES])
    )
    if instrument_ids:
        actual_daily = actual_daily.where(F.col("instrument_id").isin([*instrument_ids]))
    if scoped_start_ts:
        actual_daily = actual_daily.where(
            F.to_date("ts") >= F.date_sub(F.to_date(F.lit(scoped_start_ts)), 7)
        )
    if end_ts:
        actual_daily = actual_daily.where(
            F.to_date("ts") <= F.date_add(F.to_date(F.lit(end_ts)), 7)
        )
    actual_daily = (
        actual_daily.select(
            F.col("contract_id").alias("daily_contract_id"),
            F.col("instrument_id").alias("daily_instrument_id"),
            F.to_date(F.date_trunc("week", F.col("ts"))).alias("week_start"),
            F.to_date("ts").alias("daily_session_date"),
        )
        .distinct()
        .groupBy("daily_contract_id", "daily_instrument_id", "week_start")
        .agg(F.count(F.lit(1)).alias("actual_daily_sessions"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    return BarUsageContextFrames(
        intervals=intervals,
        day_meta=day_meta,
        expected_weekly=expected_weekly,
        actual_daily=actual_daily,
    )


def _with_bar_usage_contract(
    *,
    spark: object,
    dataframe,
    canonical_bars_path: Path,
    canonical_session_intervals_path: Path,
    usage_context: BarUsageContextFrames | None = None,
):
    from pyspark import StorageLevel  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    context = usage_context or _bar_usage_context_frames(
        spark=spark,
        canonical_bars_path=canonical_bars_path,
        canonical_session_intervals_path=canonical_session_intervals_path,
    )
    intervals = context.intervals
    day_meta = context.day_meta
    expected_weekly = context.expected_weekly
    actual_daily = context.actual_daily

    bar = (
        dataframe.withColumn("_timeframe_lc", F.lower(F.col("timeframe")))
        .withColumn("_is_daily", F.col("_timeframe_lc").isin([*DAILY_TIMEFRAMES]))
        .withColumn("_is_weekly", F.col("_timeframe_lc").isin([*WEEKLY_TIMEFRAMES]))
        .withColumn(
            "_is_intraday",
            ~(F.col("_is_daily") | F.col("_is_weekly")),
        )
        .withColumn("_bar_session_interval_id", F.col("session_interval_id"))
        .withColumn(
            "_week_start",
            F.to_date(F.date_trunc("week", F.to_timestamp(F.col("ts")))),
        )
    )
    joined = (
        bar.alias("bar")
        .join(
            F.broadcast(intervals).alias("intervals"),
            (F.col("bar._is_intraday"))
            & (F.col("bar.instrument_id") == F.col("intervals.interval_instrument_id"))
            & (F.col("bar.session_date") == F.col("intervals.interval_session_date"))
            & (F.col("bar._bar_session_interval_id") == F.col("intervals.interval_id")),
            "left",
        )
        .join(
            F.broadcast(day_meta).alias("day"),
            (F.col("bar.instrument_id") == F.col("day.day_instrument_id"))
            & (F.col("bar.session_date") == F.col("day.day_session_date")),
            "left",
        )
        .join(
            F.broadcast(expected_weekly).alias("weekly_expected"),
            (F.col("bar.instrument_id") == F.col("weekly_expected.weekly_expected_instrument_id"))
            & (F.col("bar._week_start") == F.col("weekly_expected.weekly_expected_week_start")),
            "left",
        )
        .join(
            F.broadcast(actual_daily).alias("weekly_actual"),
            (F.col("bar.contract_id") == F.col("weekly_actual.daily_contract_id"))
            & (F.col("bar.instrument_id") == F.col("weekly_actual.daily_instrument_id"))
            & (F.col("bar._week_start") == F.col("weekly_actual.week_start")),
            "left",
        )
    )
    actual_daily_sessions = F.coalesce(F.col("actual_daily_sessions"), F.lit(0))
    weekly_incomplete = (actual_daily_sessions < F.col("expected_traded_sessions")) | (
        F.col("weekly_partial_count") > F.lit(0)
    )
    weekly_special = F.col("weekly_special_count") > F.lit(0)
    weekly_shortened = F.col("weekly_shortened_count") > F.lit(0)
    weekly_session_class = (
        F.when(F.col("expected_traded_sessions").isNull(), F.lit(None).cast("string"))
        .when(weekly_incomplete, F.lit("partial_or_gap"))
        .when(weekly_special, F.lit("short"))
        .otherwise(F.lit("regular"))
    )
    joined = joined.withColumn(
        "session_interval_id",
        F.when(
            F.col("_is_intraday"),
            F.col("_bar_session_interval_id"),
        ).otherwise(F.lit(None).cast("string")),
    ).withColumn(
        "session_class",
        F.when(F.col("_is_weekly"), weekly_session_class)
        .when(
            F.col("_is_daily"),
            F.coalesce(F.col("calendar_session_class"), F.col("day_session_class")),
        )
        .otherwise(F.col("interval_session_class")),
    )

    intraday_seconds = F.create_map(
        F.lit("1m"),
        F.lit(60),
        F.lit("5m"),
        F.lit(300),
        F.lit("15m"),
        F.lit(900),
        F.lit("1h"),
        F.lit(3600),
        F.lit("4h"),
        F.lit(14400),
    )[F.col("_timeframe_lc")]
    boundary_bar = F.coalesce(F.col("provenance_boundary_bar"), F.lit(False)) | (
        F.col("_is_intraday")
        & (
            (F.col("bar_start_ts") <= F.col("interval_open_ts"))
            | (F.col("ts") < F.col("interval_open_ts"))
            | (
                F.unix_timestamp(F.col("ts")) + intraday_seconds
                > F.unix_timestamp(F.col("interval_close_ts"))
            )
            | (F.col("bar_end_ts") >= F.col("interval_close_ts"))
            | (
                F.unix_timestamp(F.col("bar_end_ts")) + F.lit(1)
                == F.unix_timestamp(F.col("interval_open_ts"))
            )
        )
    )
    shortened_bar = (
        F.coalesce(F.col("provenance_shortened_bar"), F.lit(False))
        | F.coalesce(F.col("interval_shortened_bar"), F.lit(False))
        | (F.coalesce(weekly_shortened, F.lit(False)) & F.col("_is_weekly"))
    )
    incomplete_bar = (F.col("session_class") == F.lit("partial_or_gap")) | (
        F.coalesce(weekly_incomplete, F.lit(False)) & F.col("_is_weekly")
    )
    special_bar = F.col("session_class").isin([*SPECIAL_SESSION_CLASSES]) | (
        F.coalesce(weekly_special, F.lit(False)) & F.col("_is_weekly")
    )
    with_profile = joined.withColumn(
        "bar_usage_profile",
        F.when(shortened_bar, F.lit("shortened_risk"))
        .when(boundary_bar, F.lit("boundary_risk"))
        .when(incomplete_bar, F.lit("incomplete"))
        .when(special_bar, F.lit("risk_only"))
        .otherwise(F.lit("regular_trading")),
    )
    with_flags = with_profile.withColumn(
        "bar_usage_flags", _bar_usage_flags_expression(F.col("bar_usage_profile"))
    ).withColumn("bar_usage_policy_id", F.lit(BAR_USAGE_POLICY_ID))
    cached = with_flags.persist(StorageLevel.MEMORY_AND_DISK)
    validation_row = cached.agg(
        F.max(
            F.when(
                F.col("bar_start_ts").isNull() | F.col("bar_end_ts").isNull(),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("missing_boundary_metadata"),
        F.max(
            F.when(
                F.col("_is_intraday")
                & (F.col("session_interval_id").isNull() | F.col("session_class").isNull()),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("missing_intraday_metadata"),
        F.max(
            F.when(
                (F.col("_is_daily") | F.col("_is_weekly")) & F.col("session_class").isNull(),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("missing_daily_weekly_metadata"),
        F.max(F.when(F.col("bar_usage_flags").isNull(), F.lit(1)).otherwise(F.lit(0))).alias(
            "missing_usage_flags"
        ),
    ).collect()[0]
    validation = validation_row.asDict()
    if validation.get("missing_boundary_metadata"):
        cached.unpersist()
        raise RuntimeError("missing required canonical provenance bar boundary metadata")
    if validation.get("missing_intraday_metadata"):
        cached.unpersist()
        raise RuntimeError("missing required canonical session interval metadata for intraday bars")
    if validation.get("missing_daily_weekly_metadata"):
        cached.unpersist()
        raise RuntimeError(
            "missing required canonical session class metadata for daily/weekly bars"
        )
    if validation.get("missing_usage_flags"):
        cached.unpersist()
        raise RuntimeError("bar usage profile/flags registry validation failed")
    return cached


def _with_l0_metrics(
    dataframe, *, series_columns: tuple[str, ...], start_ts: str | None, warmup_bars: int
):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F

    series_order = Window.partitionBy(*series_columns).orderBy("ts")
    prev_close = F.lag("close").over(series_order)
    base = (
        dataframe.withColumn("prev_close", prev_close)
        .withColumn(
            "ret_1",
            F.when(prev_close.isNull() | (prev_close == 0), F.lit(None)).otherwise(
                F.col("close") / prev_close - F.lit(1.0)
            ),
        )
        .withColumn(
            "log_ret_1",
            F.when(prev_close.isNull() | (prev_close == 0), F.lit(None)).otherwise(
                F.log(F.col("close") / prev_close)
            ),
        )
        .withColumn(
            "true_range",
            F.greatest(
                F.col("high") - F.col("low"),
                F.when(prev_close.isNull(), F.col("high") - F.col("low")).otherwise(
                    F.abs(F.col("high") - prev_close)
                ),
                F.when(prev_close.isNull(), F.col("high") - F.col("low")).otherwise(
                    F.abs(F.col("low") - prev_close)
                ),
            ),
        )
        .withColumn("hl_range", F.col("high") - F.col("low"))
        .withColumn("oc_range", F.abs(F.col("close") - F.col("open")))
        .withColumn("bar_index", F.row_number().over(series_order) - F.lit(1))
    )
    if start_ts:
        analysis_rank = F.min(F.when(F.col("ts") >= F.lit(start_ts), F.col("bar_index"))).over(
            Window.partitionBy(*series_columns)
        )
        base = base.withColumn("analysis_start_index", analysis_rank).where(
            F.col("analysis_start_index").isNotNull()
            & (
                F.col("bar_index")
                >= F.greatest(F.lit(0), F.col("analysis_start_index") - F.lit(warmup_bars))
            )
        )
        return base.withColumn(
            "slice_role",
            F.when(F.col("bar_index") < F.col("analysis_start_index"), F.lit("warmup")).otherwise(
                F.lit("analysis")
            ),
        )
    return base.withColumn("slice_role", F.lit("analysis"))


def _margin_timeline(source):
    """Parse once on the canonical side, never from a cached bar scalar."""
    from pyspark.sql import functions as F

    strict = {"allowNonNumericNumbers": "false", "allowSingleQuotes": "false"}
    hashes = F.from_json(
        _optional_casted_column(source, ("source_document_hashes_json",), "string"),
        "struct<margin_states:string,_corrupt_record:string>",
        strict,
    )
    flags = F.from_json(
        _optional_casted_column(source, ("source_flags_json",), "string"),
        "struct<margin_session_end:string,margin_timeline:array<"
        "struct<start_us:bigint,end_us:bigint,"
        "amount:double,quality:string,source_hash:string>>,_corrupt_record:string>",
        strict,
    )
    session_end = F.try_to_timestamp(flags.margin_session_end)
    valid = (
        hashes._corrupt_record.isNull()
        & hashes.margin_states.rlike(r"^[0-9a-f]{64}\z")
        & flags._corrupt_record.isNull()
        & flags.margin_session_end.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z\z")
        & (session_end <= F.col("effective_to_ts"))
    )
    for field in ("factor", "as_of_date", "rank", "source"):
        name = f"margin_calibration_{field}"
        if name in source.columns:
            valid = valid & F.col(name).isNull()
    return F.when(
        valid,
        F.struct(flags.margin_timeline.alias("spans"), F.unix_micros(session_end).alias("end_us")),
    )


def _fill_margin(dataframe):
    """Evaluate the half-open timeline on the same UTC clock as the native fill."""
    from pyspark.sql import functions as F

    if not {"session_date", "session_close_ts"}.issubset(dataframe.columns):
        return F.lit(None).cast("double")
    instant = F.unix_micros(F.col("bar.__economics_join_ts"))
    timeline = F.col("econ.__margin_timeline.spans")
    hits = F.filter(timeline, lambda x: (x.start_us <= instant) & (instant < x.end_us))
    # Count before validating amounts. An invalid overlapping state must not
    # silently select the other observation.
    state = F.get(hits, 0)
    return F.when(
        (F.col("econ.economics_model_version") == MOEX_CONTRACT_ECONOMICS_MODEL_VERSION)
        & F.col("bar.session_close_ts").isNotNull()
        & F.col("econ.__effective_session_date").isNotNull()
        & (
            F.col("bar.timeframe").isin(*WEEKLY_TIMEFRAMES)
            | (F.col("bar.session_date") == F.col("econ.__effective_session_date"))
        )
        & F.forall(timeline, lambda x: x.start_us < x.end_us)
        & (F.size(hits) == 1)
        & (state.start_us >= F.unix_micros(F.col("econ.econ_effective_from_ts")))
        & (state.end_us <= F.col("econ.__margin_timeline.end_us"))
        & state.quality.isin("official_initial_margin", "scenario_no_k")
        & state.source_hash.rlike(r"^[0-9a-f]{64}\z")
        & (state.amount > 0)
        & (state.amount < float("inf")),
        state.amount,
    )


def _with_execution_economics(
    *,
    spark: object,
    dataframe,
    canonical_contract_economics_path: Path | None,
    contract_column: str,
):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    if canonical_contract_economics_path is None:
        return (
            dataframe.withColumn("execution_min_step", F.lit(None).cast("double"))
            .withColumn("execution_fx_rate_to_rub", F.lit(None).cast("double"))
            .withColumn("execution_last_settle_price", F.lit(None).cast("double"))
            .withColumn("execution_step_price_rub", F.lit(None).cast("double"))
            .withColumn("execution_lot_volume", F.lit(None).cast("double"))
            .withColumn("execution_tick_value_currency", F.lit(None).cast("double"))
            .withColumn("execution_margin_required_estimate", F.lit(None).cast("double"))
            .withColumn("execution_margin_buffer_pct", F.lit(None).cast("double"))
            .withColumn("economics_effective_from_ts", F.lit(None).cast("timestamp"))
            .withColumn("economics_effective_to_ts", F.lit(None).cast("timestamp"))
            .withColumn("economics_model_version", F.lit(None).cast("string"))
        )

    source = read_spark_delta(spark, str(canonical_contract_economics_path))
    current_model = F.lit(MOEX_CONTRACT_ECONOMICS_MODEL_VERSION)
    economics = source.where(
        (F.col("model_version") != current_model) | (F.col("clearing_type") == "mc")
    ).select(
        F.col("contract_id").alias("econ_contract_id"),
        F.regexp_replace(F.col("contract_id").cast("string"), "@MOEX$", "").alias(
            "econ_contract_join_key"
        ),
        F.col("effective_from_ts").alias("econ_effective_from_ts"),
        F.col("effective_to_ts").alias("econ_effective_to_ts"),
        F.col("min_step").alias("execution_min_step"),
        F.col("fx_rate_to_rub").alias("execution_fx_rate_to_rub"),
        F.col("last_settle_price").alias("execution_last_settle_price"),
        F.col("step_price_rub").alias("execution_step_price_rub"),
        F.col("lot_volume").alias("execution_lot_volume"),
        F.col("tick_value_currency").alias("execution_tick_value_currency"),
        _optional_casted_column(source, ("effective_session_date",), "date").alias(
            "__effective_session_date"
        ),
        _margin_timeline(source).alias("__margin_timeline"),
        F.col("margin_buffer_pct").alias("execution_margin_buffer_pct"),
        F.col("effective_from_ts").alias("economics_effective_from_ts"),
        F.col("effective_to_ts").alias("economics_effective_to_ts"),
        F.col("model_version").alias("economics_model_version"),
    )
    # Fills use the closed bar. Daily ISS labels extend beyond the end of
    # trading, while the session attached to a weekly label is its first day.
    join_ts = F.col("bar_end_ts")
    if "session_close_ts" in dataframe.columns:
        join_ts = F.when(
            ~F.col("timeframe").isin(*WEEKLY_TIMEFRAMES) & (F.col("session_close_ts") < join_ts),
            F.col("session_close_ts"),
        ).otherwise(join_ts)
    matches = Window.partitionBy(F.col("bar.__economics_bar_row_id"))
    # Preserve the historical projection only for signal-only replay. A
    # monetary interval may never be selected by arbitrary tie-breaking.
    ambiguous = (F.count("*").over(matches) > 1) & F.max(
        F.col("econ.economics_model_version") == current_model
    ).over(matches)
    bar_frame = dataframe.withColumn("__economics_join_ts", join_ts).withColumn(
        "__economics_bar_row_id", F.monotonically_increasing_id()
    )
    return (
        bar_frame.alias("bar")
        .join(
            economics.alias("econ"),
            (
                F.regexp_replace(F.col(f"bar.{contract_column}").cast("string"), "@MOEX$", "")
                == F.col("econ.econ_contract_join_key")
            )
            & (F.col("bar.__economics_join_ts") >= F.col("econ.econ_effective_from_ts"))
            & (
                F.col("econ.econ_effective_to_ts").isNull()
                | (F.col("bar.__economics_join_ts") < F.col("econ.econ_effective_to_ts"))
            ),
            "left",
        )
        .withColumn(
            "__economics_asof_rank",
            F.when(ambiguous, F.raise_error("ambiguous execution economics")).otherwise(
                F.row_number().over(
                    matches.orderBy(F.col("econ.econ_effective_from_ts").desc_nulls_last())
                )
            ),
        )
        .where(F.col("__economics_asof_rank") == F.lit(1))
        .select(
            F.col("bar.*"),
            F.col("econ.execution_min_step"),
            F.col("econ.execution_fx_rate_to_rub"),
            F.col("econ.execution_last_settle_price"),
            F.col("econ.execution_step_price_rub"),
            F.col("econ.execution_lot_volume"),
            F.col("econ.execution_tick_value_currency"),
            _fill_margin(dataframe).alias("execution_margin_required_estimate"),
            F.col("econ.execution_margin_buffer_pct"),
            F.col("econ.economics_effective_from_ts"),
            F.col("econ.economics_effective_to_ts"),
            F.col("econ.economics_model_version"),
        )
        .drop("__economics_bar_row_id", "__economics_join_ts")
    )


def _scheduled_roll_exit(bars):
    """Match the planned last eligible source bucket, never the last observed bar."""
    from pyspark.sql import functions as F

    planned = _optional_casted_column(bars, ("planned_roll_exit_date",), "date")
    width = F.col("source_interval") * 60
    close = F.col("session_close_ts").cast("long")
    end = F.col("bar_end_ts").cast("long") + 1  # inclusive ISS END
    # Intraday canonicalization admits only complete source buckets ending
    # inside the session. A native daily ISS label ends at Moscow midnight.
    intraday = F.when(F.col("source_interval").isin(1, 10, 60), end == close - F.pmod(close, width))
    midnight = F.to_utc_timestamp(
        F.date_add(F.col("session_date"), 1).cast("timestamp"), MOEX_SESSION_TIMEZONE
    ).cast("long")
    daily = (F.col("timeframe") == "1d") & (F.col("source_interval") == 1440)
    return F.coalesce(
        (F.col("session_date") == planned)
        & F.when(daily, (end == midnight) & (end >= close)).otherwise(intraday),
        F.lit(False),
    )


def _bar_session_date():
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    bar_start = F.coalesce(F.col("bar_start_ts"), F.col("ts"))
    aggregate_bar = F.lower(F.col("timeframe")).isin([*DAILY_TIMEFRAMES, *WEEKLY_TIMEFRAMES])
    return F.to_date(
        F.when(aggregate_bar, F.from_utc_timestamp(bar_start, MOEX_SESSION_TIMEZONE)).otherwise(
            bar_start
        )
    )


def _native_bar_views(
    *,
    spark: object,
    canonical_bars_path: Path,
    canonical_bar_provenance_path: Path,
    canonical_session_intervals_path: Path,
    canonical_session_calendar_path: Path,
    canonical_roll_map_path: Path,
    dataset_version: str,
    instrument_ids: tuple[str, ...],
    contract_ids: tuple[str, ...],
    timeframes: tuple[str, ...],
    start_ts: str | None,
    end_ts: str | None,
    warmup_bars: int,
    canonical_contract_economics_path: Path | None = None,
    usage_context: BarUsageContextFrames | None = None,
    refresh_windows: tuple[Mapping[str, object], ...] = (),
):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    bars = read_spark_delta(spark, str(canonical_bars_path))
    bars = _apply_filters(bars, instrument_ids=instrument_ids, timeframes=timeframes)
    if refresh_windows:
        bars = bars.where(_l0_window_condition(refresh_windows, mode="pair"))
    if contract_ids:
        bars = bars.where(F.col("contract_id").isin([*contract_ids]))
    if end_ts:
        bars = bars.where(F.col("ts") <= F.lit(end_ts))

    provenance = _canonical_provenance_frame(spark, canonical_bar_provenance_path)
    _assert_unique_by_key(
        provenance,
        table_name="canonical_bar_provenance",
        key_columns=("prov_contract_id", "prov_timeframe", "prov_ts"),
        frame_role="research L0 join source",
    )
    scoped_start_ts = start_ts if warmup_bars <= 0 else None
    calendar = _session_calendar_frame(
        spark,
        canonical_session_calendar_path,
        instrument_ids=instrument_ids,
        timeframes=timeframes,
        start_ts=scoped_start_ts,
        end_ts=end_ts,
    )
    _assert_unique_by_key(
        calendar,
        table_name="canonical_session_calendar",
        key_columns=("cal_instrument_id", "cal_timeframe", "cal_session_date"),
        frame_role="research L0 join source",
    )
    roll_map = read_spark_delta(spark, str(canonical_roll_map_path)).select(
        F.col("instrument_id").alias("roll_instrument_id"),
        F.col("session_date").alias("roll_session_date"),
        F.col("active_contract_id").alias("roll_active_contract_id"),
    )
    if instrument_ids:
        roll_map = roll_map.where(F.col("roll_instrument_id").isin([*instrument_ids]))
    if scoped_start_ts:
        roll_map = roll_map.where(
            F.col("roll_session_date") >= F.date_sub(F.to_date(F.lit(scoped_start_ts)), 7)
        )
    if end_ts:
        roll_map = roll_map.where(
            F.col("roll_session_date") <= F.date_add(F.to_date(F.lit(end_ts)), 7)
        )
    roll_map = roll_map.groupBy("roll_instrument_id", "roll_session_date").agg(
        F.countDistinct("roll_active_contract_id").alias("roll_active_contract_count"),
        F.first("roll_active_contract_id", ignorenulls=True).alias("roll_active_contract_id"),
    )
    _assert_unique_by_key(
        roll_map,
        table_name="canonical_roll_map",
        key_columns=("roll_instrument_id", "roll_session_date"),
        frame_role="research L0 normalized join source",
    )
    with_session = (
        bars.join(
            provenance,
            (F.col("contract_id") == F.col("prov_contract_id"))
            & (F.col("timeframe") == F.col("prov_timeframe"))
            & (F.col("ts") == F.col("prov_ts")),
            "left",
        )
        .withColumn("session_date", _bar_session_date())
        .join(
            F.broadcast(calendar),
            (F.col("instrument_id") == F.col("cal_instrument_id"))
            & (F.col("timeframe") == F.col("cal_timeframe"))
            & (F.col("session_date") == F.col("cal_session_date")),
            "left",
        )
        .join(
            F.broadcast(roll_map),
            (F.col("instrument_id") == F.col("roll_instrument_id"))
            & (F.col("session_date") == F.col("roll_session_date")),
            "left",
        )
    )
    with_execution = _with_execution_economics(
        spark=spark,
        dataframe=with_session,
        canonical_contract_economics_path=canonical_contract_economics_path,
        contract_column="contract_id",
    )
    base = with_execution.select(
        F.lit(dataset_version).alias("dataset_version"),
        F.lit("native_tradable").alias("contour_id"),
        "contract_id",
        "instrument_id",
        "timeframe",
        "ts",
        "open",
        "high",
        "low",
        "close",
        F.col("volume").cast("long").alias("volume"),
        F.col("open_interest").cast("long").alias("open_interest"),
        "session_date",
        "session_open_ts",
        "session_close_ts",
        "bar_start_ts",
        "bar_end_ts",
        F.col("provenance_session_interval_id").alias("session_interval_id"),
        F.lit(None).cast("string").alias("session_class"),
        "calendar_session_class",
        "provenance_boundary_bar",
        "provenance_shortened_bar",
        F.coalesce(F.col("roll_active_contract_id"), F.col("contract_id")).alias(
            "active_contract_id"
        ),
        F.coalesce(F.col("roll_active_contract_count"), F.lit(0)).alias(
            "roll_active_contract_count"
        ),
        F.col("contract_id").alias("series_id"),
        F.lit("contract").alias("series_mode"),
        F.lit(0).alias("roll_epoch"),
        F.lit(None).cast("string").alias("roll_event_id"),
        F.lit(False).alias("is_roll_bar"),
        F.lit(False).alias("is_first_bar_after_roll"),
        F.lit(0).alias("bars_since_roll"),
        F.lit("native").alias("price_space"),
        F.col("open").alias("native_open"),
        F.col("high").alias("native_high"),
        F.col("low").alias("native_low"),
        F.col("close").alias("native_close"),
        F.col("open").alias("continuous_open"),
        F.col("high").alias("continuous_high"),
        F.col("low").alias("continuous_low"),
        F.col("close").alias("continuous_close"),
        F.col("open").alias("execution_open"),
        F.col("high").alias("execution_high"),
        F.col("low").alias("execution_low"),
        F.col("close").alias("execution_close"),
        F.lit(None).cast("string").alias("previous_contract_id"),
        F.lit(None).cast("string").alias("candidate_contract_id"),
        F.lit("").alias("adjustment_mode"),
        F.lit(0.0).alias("cumulative_additive_offset"),
        F.lit(None).cast("double").alias("ratio_factor"),
        F.lit(False).alias("execution_roll_exit"),
        "execution_min_step",
        "execution_fx_rate_to_rub",
        "execution_last_settle_price",
        "execution_step_price_rub",
        "execution_lot_volume",
        "execution_tick_value_currency",
        "execution_margin_required_estimate",
        "execution_margin_buffer_pct",
        "economics_effective_from_ts",
        "economics_effective_to_ts",
        "economics_model_version",
    )
    base = _with_l0_metrics(
        base,
        series_columns=("contract_id", "instrument_id", "timeframe"),
        start_ts=start_ts,
        warmup_bars=warmup_bars,
    )
    if base.where(F.col("roll_active_contract_count") > F.lit(1)).limit(1).count():
        raise RuntimeError("conflicting canonical roll map active contracts for research bar views")
    base = base.drop("roll_active_contract_count")
    return _with_bar_usage_contract(
        spark=spark,
        dataframe=base,
        canonical_bars_path=canonical_bars_path,
        canonical_session_intervals_path=canonical_session_intervals_path,
        usage_context=usage_context,
    )


def _pit_active_front_bar_views(
    *,
    spark: object,
    continuous_front_bars_path: Path,
    canonical_bar_provenance_path: Path,
    canonical_session_intervals_path: Path,
    canonical_session_calendar_path: Path,
    canonical_bars_path: Path,
    dataset_version: str,
    instrument_ids: tuple[str, ...],
    timeframes: tuple[str, ...],
    start_ts: str | None,
    end_ts: str | None,
    warmup_bars: int,
    canonical_contract_economics_path: Path | None = None,
    usage_context: BarUsageContextFrames | None = None,
    refresh_windows: tuple[Mapping[str, object], ...] = (),
):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    bars = read_spark_delta(spark, str(continuous_front_bars_path))
    bars = bars.where(F.col("dataset_version") == F.lit(dataset_version))
    bars = _apply_filters(bars, instrument_ids=instrument_ids, timeframes=timeframes)
    if refresh_windows:
        bars = bars.where(_l0_window_condition(refresh_windows, mode="pair"))
    if end_ts:
        bars = bars.where(F.col("ts") <= F.lit(end_ts))

    provenance = _canonical_provenance_frame(spark, canonical_bar_provenance_path)
    _assert_unique_by_key(
        provenance,
        table_name="canonical_bar_provenance",
        key_columns=("prov_contract_id", "prov_timeframe", "prov_ts"),
        frame_role="research L0 join source",
    )
    scoped_start_ts = start_ts if warmup_bars <= 0 else None
    calendar = _session_calendar_frame(
        spark,
        canonical_session_calendar_path,
        instrument_ids=instrument_ids,
        timeframes=timeframes,
        start_ts=scoped_start_ts,
        end_ts=end_ts,
    )
    _assert_unique_by_key(
        calendar,
        table_name="canonical_session_calendar",
        key_columns=("cal_instrument_id", "cal_timeframe", "cal_session_date"),
        frame_role="research L0 join source",
    )
    with_session = (
        bars.join(
            provenance,
            (F.col("active_contract_id") == F.col("prov_contract_id"))
            & (F.col("timeframe") == F.col("prov_timeframe"))
            & (F.col("ts") == F.col("prov_ts")),
            "left",
        )
        .withColumn("session_date", _bar_session_date())
        .join(
            F.broadcast(calendar),
            (F.col("instrument_id") == F.col("cal_instrument_id"))
            & (F.col("timeframe") == F.col("cal_timeframe"))
            & (F.col("session_date") == F.col("cal_session_date")),
            "left",
        )
    )
    base = with_session.select(
        F.lit(dataset_version).alias("dataset_version"),
        F.lit("pit_active_front").alias("contour_id"),
        F.col("active_contract_id").alias("contract_id"),
        "instrument_id",
        "timeframe",
        "ts",
        F.col("continuous_open").alias("open"),
        F.col("continuous_high").alias("high"),
        F.col("continuous_low").alias("low"),
        F.col("continuous_close").alias("close"),
        F.col("native_volume").cast("long").alias("volume"),
        F.col("native_open_interest").cast("long").alias("open_interest"),
        "session_date",
        "session_open_ts",
        "session_close_ts",
        "bar_start_ts",
        "bar_end_ts",
        F.col("provenance_session_interval_id").alias("session_interval_id"),
        F.lit(None).cast("string").alias("session_class"),
        "calendar_session_class",
        "provenance_boundary_bar",
        "provenance_shortened_bar",
        "active_contract_id",
        F.col("instrument_id").alias("series_id"),
        F.lit("continuous_front").alias("series_mode"),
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
        F.col("native_open").alias("execution_open"),
        F.col("native_high").alias("execution_high"),
        F.col("native_low").alias("execution_low"),
        F.col("native_close").alias("execution_close"),
        "previous_contract_id",
        "candidate_contract_id",
        "adjustment_mode",
        "cumulative_additive_offset",
        "ratio_factor",
        _scheduled_roll_exit(bars).alias("execution_roll_exit"),
    )
    # PIT can outlive the source publication that produced its cached CF
    # scalars. Resolve against the pinned economics and actual fill just as
    # native bars do. Absence of that source permits signal-only replay.
    base = _with_execution_economics(
        spark=spark,
        dataframe=base,
        canonical_contract_economics_path=canonical_contract_economics_path,
        contract_column="active_contract_id",
    )
    base = _with_l0_metrics(
        base,
        series_columns=("series_id", "instrument_id", "timeframe"),
        start_ts=start_ts,
        warmup_bars=warmup_bars,
    )
    return _with_bar_usage_contract(
        spark=spark,
        dataframe=base,
        canonical_bars_path=canonical_bars_path,
        canonical_session_intervals_path=canonical_session_intervals_path,
        usage_context=usage_context,
    )


def _instrument_tree_from_bar_views(bar_views, *, universe_id: str):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    normalized_instrument = F.upper(F.trim(F.col("instrument_id")))
    bare_instrument = F.when(
        F.substring(normalized_instrument, 1, 4) == F.lit("FUT_"),
        F.substring(normalized_instrument, 5, 1024),
    ).otherwise(normalized_instrument)
    asset_group = (
        F.when(
            bare_instrument.isin("BR", "NG", "GOLD", "SILV", "PLD", "PLT", "WHEAT"),
            F.lit("commodity"),
        )
        .when(bare_instrument.isin("RTS", "MIX", "MXI", "NASD", "SPYF", "RGBI"), F.lit("index"))
        .otherwise(F.lit("unknown"))
    )
    internal_id = F.when(
        F.substring(normalized_instrument, 1, 4) == F.lit("FUT_"),
        normalized_instrument,
    ).otherwise(F.concat(F.lit("FUT_"), bare_instrument))
    row_hash = F.concat_ws(
        "|",
        F.col("contour_id"),
        F.col("series_id"),
        F.col("contract_id"),
        F.col("timeframe"),
        F.col("ts").cast("string"),
        F.col("close").cast("string"),
    )
    aggregated = (
        bar_views.withColumn("row_hash_input", row_hash)
        .withColumn("normalized_internal_id", internal_id)
        .withColumn("normalized_asset_group", asset_group)
        .groupBy("dataset_version", "contour_id", "instrument_id")
        .agg(
            F.lit("futures").alias("asset_class"),
            F.first("normalized_asset_group").alias("asset_group"),
            F.first("normalized_internal_id").alias("internal_id"),
            F.first("instrument_id").alias("source_instrument_id"),
            F.sort_array(F.collect_set("contract_id")).alias("contract_ids_json"),
            F.sort_array(F.collect_set("active_contract_id")).alias("active_contract_ids_json"),
            F.sort_array(F.collect_set("timeframe")).alias("timeframes_json"),
            F.count(F.lit(1)).cast("long").alias("row_count"),
            F.min("ts").alias("first_ts"),
            F.max("ts").alias("last_ts"),
            F.sha2(F.concat_ws("|", F.sort_array(F.collect_list("row_hash_input"))), 256).alias(
                "source_bars_hash"
            ),
            F.lit(_utc_now_iso()).alias("created_at"),
        )
    )
    return aggregated.withColumn(
        "lineage_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.col("dataset_version"),
                F.col("contour_id"),
                F.col("internal_id"),
                F.concat_ws(",", F.col("contract_ids_json")),
                F.concat_ws(",", F.col("timeframes_json")),
            ),
            256,
        ),
    ).withColumn("universe_id", F.lit(universe_id))


def _spark_sql_literal(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    text = str(value).replace("'", "''")
    return f"'{text}'"


def _scoped_delete_condition(
    scope: list[tuple[str, str, object]], *, include_legacy_null_contour: bool = False
) -> str:
    def condition_from_scope(items: list[tuple[str, str, object]]) -> str:
        clauses: list[str] = []
        for column, operator, value in items:
            normalized_operator = str(operator).strip().lower()
            if value is None:
                continue
            if normalized_operator in {"in", "not in"}:
                scoped_values = (
                    tuple(item for item in value if item is not None)
                    if isinstance(value, (list, tuple, set))
                    else ()
                )
                if not scoped_values:
                    continue
                literals = ", ".join(_spark_sql_literal(item) for item in scoped_values)
                sql_operator = "IN" if normalized_operator == "in" else "NOT IN"
                clauses.append(f"{column} {sql_operator} ({literals})")
                continue
            if normalized_operator not in {"=", ">=", "<=", ">", "<"}:
                raise ValueError(f"unsupported scoped Delta delete operator: {operator}")
            clauses.append(f"{column} {normalized_operator} {_spark_sql_literal(value)}")
        if not clauses:
            raise ValueError("scoped Delta delete requires at least one scope value")
        return " AND ".join(clauses)

    base_condition = condition_from_scope(scope)
    if not include_legacy_null_contour:
        return base_condition

    has_dataset_scope = any(
        column == "dataset_version" and value is not None for column, _, value in scope
    )
    has_contour_scope = any(
        column == "contour_id" and value is not None for column, _, value in scope
    )
    if not has_dataset_scope or not has_contour_scope:
        return base_condition

    legacy_scope = [item for item in scope if item[0] != "contour_id"]
    legacy_condition = condition_from_scope(legacy_scope)
    return f"({base_condition}) OR ({legacy_condition} AND contour_id IS NULL)"


def _normalize_l0_refresh_windows(
    windows: tuple[Mapping[str, object], ...],
    *,
    instrument_ids: tuple[str, ...],
    timeframes: tuple[str, ...],
) -> tuple[dict[str, object], ...]:
    grouped = {}
    for window in windows:
        instrument, timeframe = str(window["instrument_id"]), str(window["timeframe"])
        if (instrument_ids and instrument not in instrument_ids) or (
            timeframes and timeframe not in timeframes
        ):
            raise ValueError("L0 refresh window escapes requested dataset domain")
        start = datetime.fromisoformat(str(window["start_ts"]).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(window["end_ts"]).replace("Z", "+00:00"))
        start = start.replace(tzinfo=UTC) if start.tzinfo is None else start.astimezone(UTC)
        end = end.replace(tzinfo=UTC) if end.tzinfo is None else end.astimezone(UTC)
        if not instrument or not timeframe or start > end:
            raise ValueError("Invalid L0 refresh window")
        key = instrument, timeframe
        grouped[key] = min(grouped.get(key, start), start)
    return tuple(
        {
            "instrument_id": instrument,
            "timeframe": timeframe,
            "start_ts": start.isoformat().replace("+00:00", "Z"),
        }
        for (instrument, timeframe), start in sorted(grouped.items())
    )


def _l0_window_condition(windows: tuple[Mapping[str, object], ...], *, mode: str = "tail") -> str:
    clauses = []
    for window in windows:
        pair = " AND ".join(
            f"{column} = {_spark_sql_literal(window[column])}"
            for column in ("instrument_id", "timeframe")
        )
        if mode != "pair" and window.get("start_ts") is not None:
            operator = "<" if mode == "prefix" else ">="
            pair += f" AND ts {operator} {_spark_sql_literal(window['start_ts'])}"
        clauses.append(f"({pair})")
    return " OR ".join(clauses) or "false"


def _l0_persistence_windows(
    *,
    dataframe,
    table_path: Path,
    dataset_version: str,
    contours: tuple[str, ...],
    windows: tuple[Mapping[str, object], ...],
    start_ts: str | None,
    end_ts: str | None,
    contract_ids: tuple[str, ...] = (),
) -> tuple[dict[str, object], ...]:
    """Compare complete native values; retain only proven unchanged prefixes.

    EXCEPT ALL includes values, logical series, NULLs, warmup roles and physical
    close year. New contracts/contours and deleted warmup members cannot hide
    behind an existing instrument/timeframe key.
    """
    from pyspark.sql import functions as F

    full = _cast_to_contract(dataframe, "research_bar_views")
    stored = read_spark_delta(dataframe.sparkSession, str(table_path)).where(
        (F.col("dataset_version") == dataset_version) & F.col("contour_id").isin(list(contours))
    )
    if contract_ids:
        stored = stored.where(F.col("contract_id").isin(list(contract_ids)))
    for field in full.schema.fields:
        if field.name not in stored.columns:
            stored = stored.withColumn(field.name, F.lit(None).cast(field.dataType))
    pairs = _l0_window_condition(windows, mode="pair")
    old = stored.where(pairs).select(*full.columns)
    new = full.where(pairs).select(*full.columns)
    changed_pairs = {
        (row["instrument_id"], row["timeframe"]): row["first_second"]
        for row in old.exceptAll(new)
        .unionByName(new.exceptAll(old))
        .groupBy("instrument_id", "timeframe")
        .agg(F.min(F.col("ts").cast("long")).alias("first_second"))
        .collect()
    }
    result = []
    for window in windows:
        key = window["instrument_id"], window["timeframe"]
        if key not in changed_pairs:
            continue
        first = changed_pairs[key]
        first_ts = datetime.fromtimestamp(first, UTC) if first is not None else None
        declared_start = datetime.fromisoformat(str(window["start_ts"]).replace("Z", "+00:00"))
        result.append(
            {
                **window,
                "start_ts": (
                    first_ts.isoformat().replace("+00:00", "Z")
                    if first_ts is not None
                    and not (start_ts or end_ts)
                    and first_ts >= declared_start
                    else None
                ),
            }
        )
    return tuple(result)


def _research_l0_replace_filters(
    *,
    dataset_version: str,
    contours: tuple[str, ...],
    instrument_ids: tuple[str, ...],
    contract_ids: tuple[str, ...],
    timeframes: tuple[str, ...],
    start_ts: str | None,
    end_ts: str | None,
) -> list[tuple[str, str, object]]:
    if contract_ids and "pit_active_front" in contours:
        raise ValueError("contract_ids filter is only supported for the native_tradable contour")
    filters: list[tuple[str, str, object]] = [
        ("dataset_version", "=", dataset_version),
        ("contour_id", "in", [*contours]),
    ]
    if instrument_ids:
        filters.append(("instrument_id", "in", [*instrument_ids]))
    if contract_ids:
        filters.append(("contract_id", "in", [*contract_ids]))
    if timeframes:
        filters.append(("timeframe", "in", [*timeframes]))
    if start_ts:
        filters.append(("ts", ">=", start_ts))
    if end_ts:
        filters.append(("ts", "<=", end_ts))
    return filters


def _research_instrument_tree_replace_filters(
    *,
    dataset_version: str,
    contours: tuple[str, ...],
    instrument_ids: tuple[str, ...],
) -> list[tuple[str, str, object]]:
    filters: list[tuple[str, str, object]] = [
        ("dataset_version", "=", dataset_version),
        ("contour_id", "in", [*contours]),
    ]
    if instrument_ids:
        filters.append(("instrument_id", "in", [*instrument_ids]))
    return filters


def _write_spark_delta_table(
    *,
    dataframe,
    table_path: Path,
    table_name: str,
    replace_scope: list[tuple[str, str, object]],
    refresh_windows: tuple[Mapping[str, object], ...] = (),
) -> None:
    contract = research_dataset_store_contract()[table_name]
    exists = has_delta_log(table_path)
    if exists and not _delta_table_layout_matches_contract(
        spark=dataframe.sparkSession, table_path=table_path, table_name=table_name
    ):
        raise ValueError(
            f"{table_name} requires an isolated layout migration; existing Delta identity retained"
        )
    table_path.parent.mkdir(parents=True, exist_ok=True)
    casted = _cast_to_contract(dataframe, table_name)
    partition_by = list(contract.get("partition_by") or [])
    key_columns_by_table = {
        "research_bar_views": (
            "dataset_version",
            "contour_id",
            "series_mode",
            "series_id",
            "timeframe",
            "ts",
        ),
        "research_instrument_tree": (
            "dataset_version",
            "contour_id",
            "instrument_id",
            "internal_id",
        ),
    }
    key_columns = key_columns_by_table[table_name]
    _assert_unique_by_key(
        casted,
        table_name=table_name,
        key_columns=key_columns,
        frame_role="write source",
    )
    if not exists:
        writer = casted.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(str(table_path))
        if table_name == "research_bar_views":
            compact_spark_table(dataframe.sparkSession, table_path, family=table_name)
        return

    empty = _empty_dataframe(dataframe.sparkSession, table_name)
    if table_name == "research_bar_views":
        from pyspark.sql import functions as F  # type: ignore[import-not-found]

        carrier_type = (
            read_spark_delta(dataframe.sparkSession, str(table_path))
            .schema[YEAR_PARTITION_COLUMN]
            .dataType
        )
        if carrier_type.simpleString() not in {"int", "bigint"}:
            raise ValueError("research physical year carrier requires an integer storage type")
        # Preserve the copied table's physical INT/BIGINT carrier type and pins.
        casted = casted.withColumn(
            YEAR_PARTITION_COLUMN, F.col(YEAR_PARTITION_COLUMN).cast(carrier_type)
        )
        empty = empty.withColumn(
            YEAR_PARTITION_COLUMN, F.col(YEAR_PARTITION_COLUMN).cast(carrier_type)
        )
    target_schema = read_spark_delta(dataframe.sparkSession, str(table_path)).schema
    if any(
        field.name not in target_schema.names
        or field.dataType != target_schema[field.name].dataType
        for field in casted.schema.fields
    ):
        empty.write.format("delta").mode("append").option("mergeSchema", "true").save(
            str(table_path)
        )

    from delta.tables import DeltaTable  # type: ignore[import-not-found]

    delete_condition = _scoped_delete_condition(
        replace_scope,
        include_legacy_null_contour=table_name
        in {"research_bar_views", "research_instrument_tree"},
    )
    if refresh_windows:
        delete_condition = f"({delete_condition}) AND ({_l0_window_condition(refresh_windows)})"
    existing_target = read_spark_delta(dataframe.sparkSession, str(table_path))
    _assert_unique_by_key(
        existing_target,
        table_name=table_name,
        key_columns=key_columns,
        frame_role="write target",
    )
    if table_name == "research_instrument_tree":
        semantic_columns = [column for column in casted.columns if column != "created_at"]
        scoped = existing_target.where(delete_condition).select(*semantic_columns)
        replacement = casted.select(*semantic_columns)
        if (
            scoped.exceptAll(replacement)
            .unionByName(replacement.exceptAll(scoped))
            .limit(1)
            .count()
            == 0
        ):
            return
    delta_table = DeltaTable.forPath(dataframe.sparkSession, str(table_path))
    delta_table.delete(delete_condition)

    merge_condition = " AND ".join(f"target.{column} = source.{column}" for column in key_columns)
    (
        delta_table.alias("target")
        .merge(casted.alias("source"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    if table_name == "research_bar_views":
        compact_spark_table(dataframe.sparkSession, table_path, family=table_name)


def _validate_tables(output_paths: dict[str, str]) -> list[str]:
    errors: list[str] = []
    contract = research_dataset_store_contract()
    for table_name, table_path_text in output_paths.items():
        if table_name == "research_datasets":
            continue
        table_path = Path(table_path_text)
        if not has_delta_log(table_path):
            errors.append(f"missing `_delta_log` for `{table_name}` at {table_path.as_posix()}")
            continue
        expected_columns = list(
            {**contract[table_name]["columns"], **contract[table_name].get("physical_columns", {})}
        )
        actual_columns = list(delta_table_columns(table_path))
        missing = [column for column in expected_columns if column not in actual_columns]
        extra = [column for column in actual_columns if column not in expected_columns]
        if missing or extra:
            errors.append(
                f"schema mismatch for `{table_name}` "
                f"(missing={','.join(missing) or '-'}; extra={','.join(extra) or '-'})"
            )
    return errors


@admitted_compute(
    output="output_dir",
    sources=(
        "canonical_bars_path",
        "canonical_bar_provenance_path",
        "canonical_session_intervals_path",
        "canonical_session_calendar_path",
        "canonical_roll_map_path",
        "continuous_front_bars_path",
        "canonical_contract_economics_path",
    ),
    input_roots=(),
    windows="refresh_windows",
)
def run_research_bar_views_spark_job(
    *,
    canonical_bars_path: Path,
    canonical_bar_provenance_path: Path,
    canonical_session_intervals_path: Path,
    canonical_session_calendar_path: Path,
    canonical_roll_map_path: Path,
    continuous_front_bars_path: Path,
    output_dir: Path,
    dataset_version: str,
    dataset_name: str = "research-materialized",
    universe_id: str = "moex-futures",
    run_id: str = "research_l0",
    instrument_ids: tuple[str, ...] = (),
    contract_ids: tuple[str, ...] = (),
    timeframes: tuple[str, ...] = (),
    start_ts: str | None = None,
    end_ts: str | None = None,
    warmup_bars: int = 0,
    split_method: str = "full",
    split_params: Mapping[str, object] | None = None,
    policy: ContinuousFrontPolicy | None = None,
    contours: tuple[str, ...] = RESEARCH_L0_CONTOURS,
    canonical_contract_economics_path: Path | None = None,
    execution_economics_required: bool = False,
    spark_master: str = DEFAULT_SPARK_MASTER,
    spark_session_factory: Callable[[str, str], object] | None = None,
    refresh_windows: tuple[Mapping[str, object], ...] = (),
) -> dict[str, object]:
    stage_timings: StageTimings = {}
    stage_started = stage_timer()
    if not contours:
        raise ValueError("research L0 contours cannot be empty")
    invalid = sorted(set(contours) - set(RESEARCH_L0_CONTOURS))
    if invalid:
        raise ValueError(f"unsupported research L0 contours: {', '.join(invalid)}")
    if execution_economics_required and canonical_contract_economics_path is None:
        raise RuntimeError(
            "canonical_contract_economics_path is required when execution_economics_required=True"
        )
    for table_path in (
        canonical_bars_path,
        canonical_bar_provenance_path,
        canonical_session_intervals_path,
        canonical_session_calendar_path,
        canonical_roll_map_path,
    ):
        if not has_delta_log(table_path):
            raise RuntimeError(f"missing canonical delta table: {table_path.as_posix()}")
    if "pit_active_front" in contours and not has_delta_log(continuous_front_bars_path):
        raise RuntimeError(
            f"missing continuous-front delta table: {continuous_front_bars_path.as_posix()}"
        )
    if canonical_contract_economics_path is not None and not has_delta_log(
        canonical_contract_economics_path
    ):
        raise RuntimeError(
            "missing canonical contract economics delta table: "
            f"{canonical_contract_economics_path.as_posix()}"
        )
    record_stage_timing(
        stage_timings,
        "validate_inputs",
        stage_started,
        contour_count=len(contours),
    )

    scoped_windows = _normalize_l0_refresh_windows(
        tuple(refresh_windows), instrument_ids=instrument_ids, timeframes=timeframes
    )
    if not all(
        has_delta_log(output_dir / f"{name}.delta")
        for name in ("research_bar_views", "research_instrument_tree", "research_datasets")
    ):
        from trading_advisor_3000.product_plane.research.admission import admitted_pairs

        if admitted_pairs() is not None:
            raise ValueError("daily refresh admission BLOCKED: missing L0 outputs")
        scoped_windows = ()
    compute_instrument_ids = (
        tuple(sorted({str(window["instrument_id"]) for window in scoped_windows}))
        if scoped_windows
        else instrument_ids
    )
    spec = ResearchBarViewsSparkJobSpec()
    spark_factory = spark_session_factory or _create_spark_session
    stage_started = stage_timer()
    spark = spark_factory(spec.app_name, spark_master)
    record_stage_timing(stage_timings, "start_spark", stage_started, master=spark_master)
    try:
        # Equality reuse cannot bypass the same layout admission as a write.
        for name in ("research_bar_views", "research_instrument_tree"):
            path = output_dir / f"{name}.delta"
            if has_delta_log(path) and not _delta_table_layout_matches_contract(
                spark=spark, table_path=path, table_name=name
            ):
                raise ValueError(
                    f"{name} requires an isolated layout migration; "
                    "existing Delta identity retained"
                )
            if has_delta_log(path) and name == "research_bar_views":
                carrier = read_spark_delta(spark, str(path)).schema[YEAR_PARTITION_COLUMN].dataType
                if carrier.simpleString() not in {"int", "bigint"}:
                    raise ValueError(
                        "research physical year carrier requires an integer storage type"
                    )
        stage_started = stage_timer()
        usage_context = _bar_usage_context_frames(
            spark=spark,
            canonical_bars_path=canonical_bars_path,
            canonical_session_intervals_path=canonical_session_intervals_path,
            instrument_ids=compute_instrument_ids,
            start_ts=start_ts,
            end_ts=end_ts,
            warmup_bars=warmup_bars,
        )
        record_stage_timing(stage_timings, "build_usage_context", stage_started)

        contour_frames = []
        if "native_tradable" in contours:
            stage_started = stage_timer()
            contour_frames.append(
                _native_bar_views(
                    spark=spark,
                    canonical_bars_path=canonical_bars_path,
                    canonical_bar_provenance_path=canonical_bar_provenance_path,
                    canonical_session_intervals_path=canonical_session_intervals_path,
                    canonical_session_calendar_path=canonical_session_calendar_path,
                    canonical_roll_map_path=canonical_roll_map_path,
                    dataset_version=dataset_version,
                    instrument_ids=instrument_ids,
                    contract_ids=contract_ids,
                    timeframes=timeframes,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    warmup_bars=warmup_bars,
                    canonical_contract_economics_path=canonical_contract_economics_path,
                    usage_context=usage_context,
                    refresh_windows=scoped_windows,
                )
            )
            record_stage_timing(stage_timings, "build_native_bar_views", stage_started)
        else:
            record_skipped_stage(
                stage_timings,
                "build_native_bar_views",
                reason="native_tradable contour not requested",
            )
        if "pit_active_front" in contours:
            stage_started = stage_timer()
            contour_frames.append(
                _pit_active_front_bar_views(
                    spark=spark,
                    continuous_front_bars_path=continuous_front_bars_path,
                    canonical_contract_economics_path=canonical_contract_economics_path,
                    canonical_bar_provenance_path=canonical_bar_provenance_path,
                    canonical_session_intervals_path=canonical_session_intervals_path,
                    canonical_session_calendar_path=canonical_session_calendar_path,
                    canonical_bars_path=canonical_bars_path,
                    dataset_version=dataset_version,
                    instrument_ids=instrument_ids,
                    timeframes=timeframes,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    warmup_bars=warmup_bars,
                    usage_context=usage_context,
                    refresh_windows=scoped_windows,
                )
            )
            record_stage_timing(stage_timings, "build_pit_active_front_bar_views", stage_started)
        else:
            record_skipped_stage(
                stage_timings,
                "build_pit_active_front_bar_views",
                reason="pit_active_front contour not requested",
            )
        stage_started = stage_timer()
        bar_views = (
            contour_frames[0] if contour_frames else _empty_dataframe(spark, "research_bar_views")
        )
        for frame in contour_frames[1:]:
            bar_views = bar_views.unionByName(frame, allowMissingColumns=True)
        record_stage_timing(
            stage_timings,
            "union_bar_views",
            stage_started,
            contour_frame_count=len(contour_frames),
        )

        output_dir.mkdir(parents=True, exist_ok=True)
        output_paths = {
            "research_bar_views": (output_dir / "research_bar_views.delta").as_posix(),
            "research_instrument_tree": (output_dir / "research_instrument_tree.delta").as_posix(),
            "research_datasets": (output_dir / "research_datasets.delta").as_posix(),
        }
        stage_started = stage_timer()
        persistence_windows = (
            _l0_persistence_windows(
                dataframe=bar_views,
                table_path=Path(output_paths["research_bar_views"]),
                dataset_version=dataset_version,
                contours=contours,
                windows=scoped_windows,
                start_ts=start_ts,
                end_ts=end_ts,
                contract_ids=contract_ids,
            )
            if scoped_windows
            else ()
        )
        write_required = not scoped_windows or bool(persistence_windows)
        if write_required:
            _write_spark_delta_table(
                dataframe=bar_views.where(_l0_window_condition(persistence_windows))
                if persistence_windows
                else bar_views,
                table_path=Path(output_paths["research_bar_views"]),
                table_name="research_bar_views",
                replace_scope=_research_l0_replace_filters(
                    dataset_version=dataset_version,
                    contours=contours,
                    instrument_ids=instrument_ids,
                    contract_ids=contract_ids,
                    timeframes=timeframes,
                    start_ts=None if scoped_windows else start_ts,
                    end_ts=None if scoped_windows else end_ts,
                ),
                refresh_windows=persistence_windows,
            )
        else:
            _assert_unique_by_key(
                read_spark_delta(spark, output_paths["research_bar_views"]),
                table_name="research_bar_views",
                frame_role="write target",
                key_columns=(
                    "dataset_version",
                    "contour_id",
                    "series_mode",
                    "series_id",
                    "timeframe",
                    "ts",
                ),
            )
        record_stage_timing(
            stage_timings,
            "write_research_bar_views",
            stage_started,
            refresh_window_count=len(persistence_windows),
            reused_equal_rows=not write_required,
        )
        for frame in contour_frames:
            frame.unpersist()
        usage_context.unpersist()
        from pyspark.sql import functions as F  # type: ignore[import-not-found]

        stage_started = stage_timer()
        tree_source = read_spark_delta(spark, output_paths["research_bar_views"]).where(
            (F.col("dataset_version") == F.lit(dataset_version))
            & (F.col("contour_id").isin([*contours]))
        )
        if compute_instrument_ids:
            tree_source = tree_source.where(F.col("instrument_id").isin([*compute_instrument_ids]))
        instrument_tree = _instrument_tree_from_bar_views(tree_source, universe_id=universe_id)
        record_stage_timing(stage_timings, "build_instrument_tree", stage_started)

        stage_started = stage_timer()
        _write_spark_delta_table(
            dataframe=instrument_tree,
            table_path=Path(output_paths["research_instrument_tree"]),
            table_name="research_instrument_tree",
            replace_scope=_research_instrument_tree_replace_filters(
                dataset_version=dataset_version,
                contours=contours,
                instrument_ids=compute_instrument_ids,
            ),
        )
        record_stage_timing(stage_timings, "write_instrument_tree", stage_started)

        stage_started = stage_timer()
        contract_errors = _validate_tables(output_paths)
        if contract_errors:
            raise RuntimeError(
                "research bar views Spark contract validation failed: " + "; ".join(contract_errors)
            )
        record_stage_timing(
            stage_timings,
            "contract_validation",
            stage_started,
            error_count=len(contract_errors),
        )

        stage_started = stage_timer()
        source_delta_versions = {
            "canonical_bars": _latest_delta_version(canonical_bars_path),
            "canonical_bar_provenance": _latest_delta_version(canonical_bar_provenance_path),
            "canonical_session_intervals": _latest_delta_version(canonical_session_intervals_path),
            "canonical_session_calendar": _latest_delta_version(canonical_session_calendar_path),
            "canonical_roll_map": _latest_delta_version(canonical_roll_map_path),
            "continuous_front_bars": _latest_delta_version(continuous_front_bars_path)
            if has_delta_log(continuous_front_bars_path)
            else None,
        }
        source_delta_hashes = {
            "canonical_bars": _delta_log_hash(canonical_bars_path),
            "canonical_bar_provenance": _delta_log_hash(canonical_bar_provenance_path),
            "canonical_session_intervals": _delta_log_hash(canonical_session_intervals_path),
            "canonical_session_calendar": _delta_log_hash(canonical_session_calendar_path),
            "canonical_roll_map": _delta_log_hash(canonical_roll_map_path),
            "continuous_front_bars": _delta_log_hash(continuous_front_bars_path)
            if has_delta_log(continuous_front_bars_path)
            else "",
        }
        economics_source_tables: tuple[str, ...] = ()
        if canonical_contract_economics_path is not None:
            source_delta_versions["canonical_contract_economics"] = _latest_delta_version(
                canonical_contract_economics_path
            )
            source_delta_hashes["canonical_contract_economics"] = _delta_log_hash(
                canonical_contract_economics_path
            )
            economics_source_tables = ("canonical_contract_economics",)
        record_stage_timing(
            stage_timings,
            "source_fingerprint",
            stage_started,
            source_count=len(source_delta_versions),
        )

        contour_reports: dict[str, dict[str, object]] = {}
        stage_started = stage_timer()
        for contour_id in contours:
            bar_count = count_delta_table_rows(
                Path(output_paths["research_bar_views"]),
                filters=[
                    ("dataset_version", "=", dataset_version),
                    ("contour_id", "=", contour_id),
                ],
            )
            tree_count = count_delta_table_rows(
                Path(output_paths["research_instrument_tree"]),
                filters=[
                    ("dataset_version", "=", dataset_version),
                    ("contour_id", "=", contour_id),
                ],
            )
            split_payload = dict(split_params or {})
            manifest = ResearchDatasetManifest(
                dataset_version=dataset_version,
                contour_id=contour_id,  # type: ignore[arg-type]
                dataset_name=dataset_name,
                source_table="continuous_front_bars"
                if contour_id == "pit_active_front"
                else "canonical_bars",
                universe_id=universe_id,
                timeframes=timeframes or tuple(),
                base_timeframe=timeframes[0] if timeframes else None,
                start_ts=start_ts,
                end_ts=end_ts,
                series_mode="continuous_front" if contour_id == "pit_active_front" else "contract",
                split_method=split_method if split_payload else "full",
                split_params=split_payload,
                warmup_bars=warmup_bars,
                source_tables=(
                    "continuous_front_bars",
                    "canonical_bar_provenance",
                    "canonical_session_intervals",
                    "canonical_session_calendar",
                    *economics_source_tables,
                )
                if contour_id == "pit_active_front"
                else (
                    "canonical_bars",
                    "canonical_bar_provenance",
                    "canonical_session_intervals",
                    "canonical_session_calendar",
                    "canonical_roll_map",
                    *economics_source_tables,
                ),
                bars_hash=_combined_source_hash(
                    source_delta_hashes,
                    (
                        "continuous_front_bars",
                        "canonical_bar_provenance",
                        "canonical_session_intervals",
                        "canonical_session_calendar",
                        *economics_source_tables,
                    )
                    if contour_id == "pit_active_front"
                    else (
                        "canonical_bars",
                        "canonical_bar_provenance",
                        "canonical_session_intervals",
                        "canonical_session_calendar",
                        "canonical_roll_map",
                        *economics_source_tables,
                    ),
                ),
                run_id=run_id,
                as_of_ts=_utc_now_iso(),
                source_delta_versions=source_delta_versions,
                source_delta_hashes=source_delta_hashes,
                continuous_front_policy=(policy or ContinuousFrontPolicy())
                if contour_id == "pit_active_front"
                else None,
                code_version="research-bar-views-spark",
                notes={"contours": [*contours], "spark_plan": build_research_l0_sql_plan()},
            )
            contour_reports[contour_id] = materialize_research_dataset(
                manifest_seed=manifest,
                output_dir=output_dir,
                bar_view_count=bar_count,
                instrument_tree_count=tree_count,
                output_paths=output_paths,
            )
        record_stage_timing(
            stage_timings,
            "materialize_dataset_manifests",
            stage_started,
            contour_count=len(contour_reports),
        )

        primary_contour = contours[0] if contours else "native_tradable"
        scoped_filters = [
            ("dataset_version", "=", dataset_version),
            ("contour_id", "=", primary_contour),
        ]
        stage_started = stage_timer()
        rows_by_table = {
            "research_bar_views": count_delta_table_rows(
                Path(output_paths["research_bar_views"]), filters=scoped_filters
            ),
            "research_instrument_tree": count_delta_table_rows(
                Path(output_paths["research_instrument_tree"]), filters=scoped_filters
            ),
            "research_datasets": count_delta_table_rows(
                Path(output_paths["research_datasets"]), filters=scoped_filters
            ),
        }
        total_rows_by_table = {
            "research_bar_views": count_delta_table_rows(Path(output_paths["research_bar_views"])),
            "research_instrument_tree": count_delta_table_rows(
                Path(output_paths["research_instrument_tree"])
            ),
            "research_datasets": count_delta_table_rows(Path(output_paths["research_datasets"])),
        }
        record_stage_timing(
            stage_timings,
            "row_counts",
            stage_started,
            primary_row_count=sum(rows_by_table.values()),
            total_row_count=sum(total_rows_by_table.values()),
        )
        primary_report = contour_reports[primary_contour]
        return {
            **primary_report,
            "success": True,
            "status": "PASS",
            "run_id": run_id,
            "dataset_version": dataset_version,
            "contours": [*contours],
            "contour_reports": contour_reports,
            "rows_by_table": rows_by_table,
            "total_rows_by_table": total_rows_by_table,
            "contract_check_errors": contract_errors,
            "stage_timings": stage_timings,
            "spark_profile": {
                "app_name": spec.app_name,
                "master": spark_master,
                "delta_reader": spec.delta_reader,
                "delta_writer": spec.delta_writer,
                "sql_plan": build_research_l0_sql_plan(),
            },
        }
    finally:
        stop = getattr(spark, "stop", None)
        if callable(stop):
            stop()
