from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from trading_advisor_3000.product_plane.common.data_snapshots import (
    SnapshotUnavailableError,
    open_pinned_table,
    read_spark_delta,
)
from trading_advisor_3000.product_plane.data_plane.delta_runtime import (
    count_delta_table_rows,
    has_delta_log,
)
from trading_advisor_3000.product_plane.data_plane.moex.contract_parameter_continuation import (
    MoexContractParameterEvidence,
    bind_contract_parameter_input,
    validate_contract_parameter_evidence,
)
from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    MOEX_DEFAULT_RADIUS_PCT,
    MOEX_FX_OR_USD_LINKED_ASSETS,
    MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES,
    MOEX_MARGIN_BUFFER_POLICY_VERSION,
    MoexContractParameterRegime,
    moex_economics_store_contract,
    validate_contract_parameter_regimes,
)

from .canonical_bars_job import DEFAULT_SPARK_MASTER, _create_spark_session


@dataclass(frozen=True)
class MoexContractEconomicsSparkJobSpec:
    app_name: str = "ta3000-moex-contract-economics"
    delta_reader: str = "spark_delta"
    delta_writer: str = "spark_delta"
    model_version: str = MOEX_CONTRACT_ECONOMICS_MODEL_VERSION
    buffer_policy_version: str = MOEX_MARGIN_BUFFER_POLICY_VERSION


MOEX_STEP_PRICE_RULE_VALIDATION_P95_LIMIT = 0.001


_CANONICAL_MERGE_KEYS = {
    "canonical_fx_rates": ("rate_date", "fx_pair", "clearing_type"),
    "canonical_asset_risk_parameters": ("assetcode", "risk_session_date"),
    "canonical_contract_economics": ("contract_id", "economics_session_date", "clearing_type"),
}

# This is the ordered JSON shape emitted by _economics_frame. The exact
# round trip limits equivalence to complete, unambiguous producer flags.
_MARGIN_TIMELINE_SCHEMA = (
    "array<struct<start_us:bigint,end_us:bigint,amount:double,quality:string,source_hash:string>>"
)
_ECONOMICS_FLAGS_SCHEMA = (
    "radius_source STRING, risk_session_date STRING, risk_available_from_ts STRING, "
    "risk_selection STRING, fx_pair STRING, step_price_source STRING, "
    "step_price_rule_id STRING, step_price_rule_validation_method STRING, "
    "step_price_rule_source_document_id STRING, step_price_rule_min_step DOUBLE, "
    "step_price_rule_lot_volume DOUBLE, step_price_rule_tick_value_quote DOUBLE, "
    "effective_session_source STRING, contract_available_ts STRING, fx_available_ts STRING, "
    "fx_capture_ts STRING, margin_session_end STRING, margin_timeline " + _MARGIN_TIMELINE_SCHEMA
)
_NATIVE_RULE_ID = r"\A([A-Za-z0-9._]+)-native-history-([0-9]{4}-[0-9]{2}-[0-9]{2})\z"


def native_step_price_renewal_flags(flags, assetcode, economics_session_date):
    """Project only a validated generated renewal date for comparison."""
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    encoding = {"ignoreNullFields": "true"}
    parsed = F.from_json(flags, _ECONOMICS_FLAGS_SCHEMA, {"allowSingleQuotes": "false"})
    rule_id = parsed.getField("step_price_rule_id")
    renewal_text = F.regexp_extract(rule_id, _NATIVE_RULE_ID, 2)
    renewal_date = F.try_to_timestamp(renewal_text, F.lit("yyyy-MM-dd")).cast("date")
    valid = (
        (F.to_json(parsed, encoding) == flags)
        & (parsed.getField("step_price_rule_validation_method") == "dated_official_tc")
        & (F.length(F.trim(parsed.getField("step_price_rule_source_document_id"))) > 0)
        & rule_id.rlike(_NATIVE_RULE_ID)
        & (F.regexp_extract(rule_id, _NATIVE_RULE_ID, 1) == assetcode)
        & (F.date_format(renewal_date, "yyyy-MM-dd") == renewal_text)
        & (economics_session_date <= renewal_date)
    )
    normalized_id = F.concat(assetcode, F.lit("-native-history"))
    return F.when(valid, F.to_json(parsed.withField("step_price_rule_id", normalized_id), encoding))


def _spark_sql_type(type_name: str) -> str:
    normalized = type_name.strip().lower()
    if normalized in {"string", "json"}:
        return "STRING"
    if normalized == "timestamp":
        return "TIMESTAMP"
    if normalized == "date":
        return "DATE"
    if normalized == "int":
        return "INT"
    if normalized == "bigint":
        return "BIGINT"
    if normalized == "double":
        return "DOUBLE"
    if normalized == "boolean":
        return "BOOLEAN"
    raise ValueError(f"unsupported economics contract type: {type_name}")


def _column_or_json(dataframe, column_name: str, *json_names: str):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    candidates = []
    if column_name in dataframe.columns:
        candidates.append(F.col(column_name).cast("string"))
    raw_payload_json = (
        F.col("raw_payload_json") if "raw_payload_json" in dataframe.columns else F.lit("{}")
    )
    for json_name in (column_name, *json_names):
        candidates.append(F.get_json_object(raw_payload_json, f"$.{json_name}"))
    return F.coalesce(*candidates)


def _optional_column(dataframe, column_name: str, spark_type: str = "string"):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    if column_name in dataframe.columns:
        return F.col(column_name).cast(spark_type)
    return F.lit(None).cast(spark_type)


def _cast_to_contract(dataframe, table_name: str):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    selected = []
    for column_name, type_name in moex_economics_store_contract()[table_name]["columns"].items():
        spark_type = _spark_sql_type(str(type_name))
        if column_name in dataframe.columns:
            selected.append(F.col(column_name).cast(spark_type).alias(column_name))
        else:
            selected.append(F.lit(None).cast(spark_type).alias(column_name))
    return dataframe.select(*selected)


def _latest_snapshot_by_key(dataframe, *, key_columns: tuple[str, ...]):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    order_columns = [
        column_name
        for column_name in ("update_time", "fetched_at_utc", "source_document_hash")
        if column_name in dataframe.columns
    ]
    row_fingerprint = F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.col(column_name).cast("string").alias(column_name)
                    for column_name in sorted(dataframe.columns)
                ]
            )
        ),
        256,
    )
    order_by = [F.col(column_name).desc_nulls_last() for column_name in order_columns]
    order_by.append(F.col("__snapshot_row_fingerprint").desc_nulls_last())
    snapshot_window = Window.partitionBy(*key_columns).orderBy(*order_by)
    return (
        dataframe.withColumn("__snapshot_row_fingerprint", row_fingerprint)
        .withColumn("__snapshot_rank", F.row_number().over(snapshot_window))
        .where(F.col("__snapshot_rank") == F.lit(1))
        .drop("__snapshot_rank", "__snapshot_row_fingerprint")
    )


def _assert_unique_by_key(
    dataframe,
    *,
    table_name: str,
    key_columns: tuple[str, ...],
    frame_role: str,
) -> None:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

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
        "MOEX economics "
        f"{frame_role} for {table_name} violates merge-key uniqueness "
        f"on {', '.join(key_columns)}; duplicate key samples: "
        f"{json.dumps(samples, ensure_ascii=False, sort_keys=True)}"
    )


def _replace_obsolete_contract_economics_model(
    dataframe,
    *,
    table_path: Path,
    partition_by: list[str],
) -> int:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    target = dataframe.sparkSession.read.format("delta").load(str(table_path))
    if "model_version" not in target.columns:
        obsolete = target
    else:
        obsolete = target.where(
            F.col("model_version").isNull()
            | (F.col("model_version") != F.lit(MOEX_CONTRACT_ECONOMICS_MODEL_VERSION))
        )
    obsolete_rows = int(obsolete.count())
    if obsolete_rows == 0:
        return 0

    identity_columns = ("contract_id", "economics_session_date")
    uncovered = (
        target.select(*identity_columns)
        .distinct()
        .join(dataframe.select(*identity_columns).distinct(), list(identity_columns), "left_anti")
        .orderBy(*identity_columns)
        .limit(5)
        .collect()
    )
    if uncovered:
        samples = [
            {key: _json_safe_value(value) for key, value in row.asDict().items()}
            for row in uncovered
        ]
        raise RuntimeError(
            "MOEX canonical contract economics model migration does not cover existing "
            "contract/date identities; refusing replacement; samples: "
            + json.dumps(samples, ensure_ascii=False, sort_keys=True)
        )

    writer = dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(table_path))
    return obsolete_rows


def _write_spark_delta_table(dataframe, *, table_path: Path, table_name: str) -> int:
    contract = moex_economics_store_contract()[table_name]
    casted = _cast_to_contract(dataframe, table_name)
    table_path.parent.mkdir(parents=True, exist_ok=True)
    partition_by = list(contract.get("partition_by") or [])
    key_columns = _CANONICAL_MERGE_KEYS[table_name]
    _assert_unique_by_key(
        casted,
        table_name=table_name,
        key_columns=key_columns,
        frame_role="source",
    )
    if not has_delta_log(table_path):
        writer = casted.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(str(table_path))
        return 0

    casted = casted.cache()
    changed = None
    try:
        if casted.limit(1).count() == 0:
            return 0

        from delta.tables import DeltaTable  # type: ignore[import-not-found]

        target = casted.sparkSession.read.format("delta").load(str(table_path))
        _assert_unique_by_key(
            target,
            table_name=table_name,
            key_columns=key_columns,
            frame_role="target",
        )
        if table_name == "canonical_contract_economics":
            obsolete_rows = _replace_obsolete_contract_economics_model(
                casted,
                table_path=table_path,
                partition_by=partition_by,
            )
            if obsolete_rows:
                return obsolete_rows
        if set(casted.columns) <= set(target.columns):
            from pyspark import StorageLevel  # type: ignore[import-not-found]
            from pyspark.sql import functions as F  # type: ignore[import-not-found]

            same = F.lit(True)
            for column in casted.columns:
                if column == "created_at":
                    continue
                source_value, target_value = F.col(f"source.{column}"), F.col(f"target.{column}")
                equal = source_value.eqNullSafe(target_value)
                if table_name == "canonical_contract_economics" and column == "source_flags_json":
                    source_flags = native_step_price_renewal_flags(
                        source_value,
                        F.col("source.assetcode"),
                        F.col("source.economics_session_date"),
                    )
                    target_flags = native_step_price_renewal_flags(
                        target_value,
                        F.col("target.assetcode"),
                        F.col("target.economics_session_date"),
                    )
                    equal = equal | (
                        source_flags.isNotNull() & source_flags.eqNullSafe(target_flags)
                    )
                same = same & equal
            changed = (
                casted.alias("source")
                .join(target.alias("target"), same, "left_anti")
                .persist(StorageLevel.DISK_ONLY)
            )
            if changed.count() == 0:
                return 0
            source = changed
        else:
            # Existing schema/model migrations retain their complete repair path.
            source = casted
        condition = " AND ".join(f"target.{column} <=> source.{column}" for column in key_columns)
        (
            DeltaTable.forPath(casted.sparkSession, str(table_path))
            .alias("target")
            .merge(source.alias("source"), condition)
            .withSchemaEvolution()
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return 0
    finally:
        if changed is not None:
            changed.unpersist()
        casted.unpersist()


def _economics_downstream_scope(
    *,
    spark,
    table_path: Path,
    previous_reference: Mapping[str, object] | None,
    canonical_bars_path: Path | None,
    output_reference: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Union accepted/current effective ranges, including retained output rows.

    Comparing the actual merged output avoids inventing deletions from partial
    source responses and survives a previous failed Data publication.
    """
    from deltalake import DeltaTable
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    full = {"version": 1, "full_refresh": True, "windows": []}
    if previous_reference is None:
        return {**full, "reason": "missing_accepted_economics"}
    if Path(str(previous_reference["table_path"])).resolve() != table_path.resolve():
        return {**full, "reason": "economics_owner_root_changed"}
    try:
        previous = open_pinned_table(previous_reference)
    except SnapshotUnavailableError:
        return {**full, "reason": "accepted_economics_pin_unavailable"}
    current = DeltaTable(str(table_path))
    if output_reference is not None and (
        current.metadata().id != output_reference["table_id"]
        or current.version() != output_reference["delta_version"]
    ):
        raise ValueError("Economics output changed before scope calculation")
    if (previous.metadata().id, previous.version()) == (current.metadata().id, current.version()):
        return {"version": 1, "full_refresh": False, "windows": []}
    if canonical_bars_path is None or not has_delta_log(canonical_bars_path):
        return {**full, "reason": "canonical_bar_scope_unavailable"}
    old = _cast_to_contract(
        read_spark_delta(spark, str(previous_reference["table_path"]), version=previous.version()),
        "canonical_contract_economics",
    )
    new = _cast_to_contract(
        read_spark_delta(spark, str(table_path), version=current.version()),
        "canonical_contract_economics",
    )
    columns = [column for column in new.columns if column != "created_at"]
    old, new = old.select(*columns), new.select(*columns)
    dirty = (
        old.exceptAll(new)
        .unionByName(new.exceptAll(old))
        .select("contract_id", "instrument_id", "effective_from_ts", "effective_to_ts")
        .distinct()
        .cache()
    )
    try:
        if dirty.limit(1).count() == 0:
            return {"version": 1, "full_refresh": False, "windows": []}
        if dirty.where(F.col("effective_from_ts").isNull()).limit(1).count():
            return {**full, "reason": "unbounded_accepted_effective_start"}
        # Retain the complete old/new interval envelope even when current bars
        # have no coverage. Research also owns historical rows absent upstream.
        intervals = (
            dirty.groupBy("contract_id", "instrument_id")
            .agg(
                F.min("effective_from_ts").alias("effective_from_ts"),
                F.when(
                    F.max(F.col("effective_to_ts").isNull().cast("int")) == 0,
                    F.max("effective_to_ts"),
                ).alias("effective_to_ts"),
            )
            .select(
                "contract_id",
                "instrument_id",
                F.date_format("effective_from_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(
                    "effective_from_ts"
                ),
                F.date_format("effective_to_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(
                    "effective_to_ts"
                ),
            )
            .orderBy("contract_id", "instrument_id")
        )
        effective_intervals = [row.asDict() for row in intervals.collect()]
        bars = read_spark_delta(spark, str(canonical_bars_path)).select(
            F.regexp_replace(F.col("contract_id"), "@MOEX$", "").alias("contract_id"),
            "instrument_id",
            "timeframe",
            F.col("ts").cast("timestamp").alias("ts"),
        )
        coverage = bars.groupBy("contract_id", "instrument_id", "timeframe").agg(
            F.min("ts").alias("first_ts"),
            F.max("ts").alias("last_ts"),
        )
        units = F.create_map(
            *[
                F.lit(value)
                for pair in (("m", 60), ("h", 3600), ("d", 86400), ("w", 604800))
                for value in pair
            ]
        )
        duration = F.regexp_extract("timeframe", r"^(\d+)[mhdw]$", 1).cast("long") * F.element_at(
            units, F.regexp_extract("timeframe", r"^\d+([mhdw])$", 1)
        )
        coverage = coverage.withColumn("duration_seconds", duration)
        if coverage.where(F.col("duration_seconds").isNull()).limit(1).count():
            return {**full, "reason": "unknown_bar_period"}
        # Consumers join normalized contract identity. Use the actual bar
        # instrument identity even for legacy economics instrument labels.
        changed_intervals = dirty.drop("instrument_id").withColumn(
            "contract_id", F.regexp_replace(F.col("contract_id"), "@MOEX$", "")
        )
        joined = coverage.join(changed_intervals, ["contract_id"], "inner")
        start = F.greatest(
            "first_ts",
            F.timestamp_seconds(
                F.col("effective_from_ts").cast("double") - F.col("duration_seconds")
            ),
        )
        last_close = F.timestamp_seconds(
            F.col("last_ts").cast("double") + F.col("duration_seconds")
        )
        windows = (
            joined.where(
                (F.col("effective_from_ts") <= last_close)
                & (
                    F.col("effective_to_ts").isNull()
                    | (F.col("effective_to_ts") > F.col("first_ts"))
                )
            )
            .groupBy("contract_id", "instrument_id", "timeframe")
            .agg(
                F.min(start).alias("start_ts"),
                F.max("last_ts").alias("end_ts"),
            )
            .select(
                "contract_id",
                "instrument_id",
                "timeframe",
                F.date_format("start_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("start_ts"),
                F.date_format("end_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("end_ts"),
            )
            .orderBy("instrument_id", "timeframe", "contract_id", "start_ts")
        )
        return {
            "version": 1,
            "full_refresh": False,
            "windows": [row.asDict() for row in windows.collect()],
            "effective_intervals": effective_intervals,
        }
    finally:
        dirty.unpersist()


def _json_safe_value(value: object) -> object:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {key: _json_safe_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe_value(item) for item in value]
    return value


def _contract_specs_frame(spark: object, table_path: Path, *, source_version: int | None = None):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    raw = read_spark_delta(spark, table_path, version=source_version)
    assetcode = F.upper(_column_or_json(raw, "assetcode", "asset_code", "ASSETCODE"))
    raw_currency = F.upper(
        F.trim(_column_or_json(raw, "quote_currency", "CURRENCYID", "currencyid"))
    )
    matdate = F.to_date(_column_or_json(raw, "MATDATE", "matdate"))
    trade = F.to_date(_optional_column(raw, "last_trade_date"))
    # Old baseline rows copied MATDATE into last_trade_date. Recover actual
    # last trading dates only from an explicit field or unambiguous source.
    actual_last_trade = F.coalesce(
        F.to_date(
            _column_or_json(
                raw,
                "LASTTRADEDATE",
                "lasttradedate",
                "description.LASTTRADEDATE",
                "last_trade_date",
            )
        ),
        F.when(matdate.isNull() | (trade != matdate), trade),
    )
    base = (
        raw.withColumn("contract_id", _column_or_json(raw, "moex_secid", "SECID", "secid"))
        .withColumn("moex_secid", F.col("contract_id"))
        .withColumn("assetcode", assetcode)
        .withColumn("instrument_id", F.concat(F.lit("FUT_"), F.col("assetcode")))
        .withColumn(
            "trade_date",
            F.to_date(
                F.coalesce(
                    _optional_column(raw, "trade_date"),
                    _column_or_json(raw, "tradedate"),
                )
            ),
        )
        .withColumn(
            "min_step",
            _column_or_json(raw, "min_step", "MINSTEP", "minstep").cast("double"),
        )
        .withColumn(
            "lot_volume",
            _column_or_json(raw, "lot_volume", "LOTVOLUME", "lotvolume").cast("double"),
        )
        .withColumn(
            "history_value_rub",
            F.coalesce(
                F.get_json_object(F.col("raw_payload_json"), "$.history.VALUE"),
                F.get_json_object(F.col("raw_payload_json"), "$.VALUE"),
            ).cast("double"),
        )
        .withColumn(
            "history_volume",
            F.coalesce(
                F.get_json_object(F.col("raw_payload_json"), "$.history.VOLUME"),
                F.get_json_object(F.col("raw_payload_json"), "$.VOLUME"),
            ).cast("double"),
        )
        .withColumn(
            "history_waprice",
            F.coalesce(
                F.get_json_object(F.col("raw_payload_json"), "$.history.WAPRICE"),
                F.get_json_object(F.col("raw_payload_json"), "$.WAPRICE"),
            ).cast("double"),
        )
        .withColumn(
            "official_step_price",
            _column_or_json(raw, "official_step_price", "STEPPRICE", "stepprice").cast("double"),
        )
        .withColumn(
            "official_initial_margin",
            _column_or_json(raw, "official_initial_margin", "INITIALMARGIN", "initialmargin").cast(
                "double"
            ),
        )
        .withColumn(
            "last_settle_price",
            _column_or_json(raw, "last_settle_price", "LASTSETTLEPRICE", "lastsettleprice").cast(
                "double"
            ),
        )
        .withColumn("__raw_currency", raw_currency)
        .withColumn(
            "quote_currency",
            F.upper(
                F.coalesce(
                    raw_currency,
                    F.when(
                        F.col("assetcode").isin(sorted(MOEX_FX_OR_USD_LINKED_ASSETS)),
                        F.lit("USD"),
                    ).otherwise(F.lit("RUB")),
                )
            ),
        )
        .withColumn("__actual_last_trade", actual_last_trade)
        .withColumn(
            "expiration_date",
            F.coalesce(
                F.col("__actual_last_trade"),
                F.to_date(_optional_column(raw, "last_del_date")),
                matdate,
            ),
        )
        .withColumn("contract_source_hash", F.col("source_document_hash"))
        .withColumn(
            "__execution_admitted",
            F.col("execution_admissible").cast("boolean")
            if "execution_admissible" in raw.columns
            else F.lit(True),
        )
        .withColumn("__contract_available_ts", _optional_column(raw, "fetched_at_utc", "timestamp"))
        .where(
            F.col("contract_id").isNotNull()
            & F.col("assetcode").isNotNull()
            & F.col("trade_date").isNotNull()
        )
    )
    return base


def _contract_parameter_regimes_frame(
    spark: object, additional_regimes: tuple[MoexContractParameterRegime, ...] = ()
):
    regimes = validate_contract_parameter_regimes(
        additional_regimes, registered=MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES
    )
    return spark.createDataFrame(
        [
            (
                rule.rule_id,
                rule.assetcode,
                date.fromisoformat(rule.effective_from),
                date.fromisoformat(rule.effective_to),
                float(rule.min_step),
                float(rule.lot_volume),
                rule.quote_currency,
                float(rule.tick_value_quote),
                rule.source_document_id,
                rule.validation_method,
            )
            for rule in regimes
        ],
        schema=(
            "rule_id STRING, rule_assetcode STRING, rule_effective_from DATE, "
            "rule_effective_to DATE, rule_min_step DOUBLE, rule_lot_volume DOUBLE, "
            "rule_quote_currency STRING, rule_tick_value_quote DOUBLE, "
            "rule_source_document_id STRING, rule_validation_method STRING"
        ),
    )


def _fx_rates_frame(spark: object, table_path: Path):
    from pyspark.sql import Window
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    raw = read_spark_delta(spark, str(table_path))
    parsed_source = (
        raw.withColumn("fx_pair", F.upper(_column_or_json(raw, "fx_pair", "secid", "SECID")))
        .withColumn(
            "rate_date",
            F.to_date(
                F.coalesce(
                    _optional_column(raw, "trade_date"),
                    _column_or_json(raw, "tradedate", "TRADEDATE"),
                )
            ),
        )
        .withColumn(
            "clearing_type",
            F.lower(_column_or_json(raw, "clearing_type", "clearing")),
        )
        .withColumn("rate_to_rub", _column_or_json(raw, "rate", "RATE").cast("double"))
        .withColumn(
            "__fx_available_ts",
            F.to_utc_timestamp(
                F.try_to_timestamp(
                    F.concat(
                        F.col("rate_date").cast("string"),
                        F.lit(" "),
                        _column_or_json(raw, "trade_time", "tradetime", "TRADETIME"),
                    ),
                    F.lit("yyyy-MM-dd HH:mm:ss"),
                ),
                "Europe/Moscow",
            ),
        )
        .withColumn("base_currency", F.split(F.col("fx_pair"), "/").getItem(0))
        .withColumn("quote_currency", F.split(F.col("fx_pair"), "/").getItem(1))
        .withColumn("source_id", F.col("source_id"))
        .withColumn("source_document_id", F.col("source_document_id"))
        .withColumn("source_document_hash", F.col("source_document_hash"))
        .withColumn("fetched_at_utc", _optional_column(raw, "fetched_at_utc", "timestamp"))
        .where(
            F.col("base_currency").isNotNull()
            & F.col("rate_date").isNotNull()
            & F.col("rate_to_rub").isNotNull()
        )
        .where(F.col("fx_pair").rlike("^[A-Z]{3}/RUB$") & (F.col("fx_pair") != "RUB/RUB"))
    )
    # ISS tradetime dates a fixing, not later revisions of that fixing.
    # Only the first retained observation can represent that historical event.
    keys = ("rate_date", "fx_pair", "clearing_type")
    fixing = Window.partitionBy(*keys)
    first = (
        parsed_source.where(F.col("clearing_type").isin("mc", "tc"))
        .withColumn(
            "__capture_order",
            F.dense_rank().over(fixing.orderBy(F.col("fetched_at_utc").asc_nulls_first())),
        )
        .where(F.col("__capture_order") == 1)
        .withColumn(
            "__observations",
            F.collect_set(F.struct("rate_to_rub", "__fx_available_ts")).over(fixing),
        )
        .where(
            (F.size("__observations") == 1)
            & (F.col("__fx_available_ts") <= F.col("fetched_at_utc"))
        )
        .drop("__capture_order", "__observations")
    )
    parsed = _latest_snapshot_by_key(first, key_columns=keys)
    rub_rates = (
        parsed.select("rate_date", "clearing_type")
        .distinct()
        .withColumn("fx_pair", F.lit("RUB/RUB"))
        .withColumn("base_currency", F.lit("RUB"))
        .withColumn("quote_currency", F.lit("RUB"))
        .withColumn("rate_to_rub", F.lit(1.0))
        .withColumn("source_id", F.lit("policy_identity_rate"))
        .withColumn("__fx_available_ts", F.col("rate_date").cast("timestamp"))
        .withColumn("__fx_capture_ts", F.col("__fx_available_ts"))
        .withColumn("source_document_hash", F.lit("policy_identity_rate"))
    )
    return (
        parsed.select(
            "rate_date",
            "fx_pair",
            "base_currency",
            "quote_currency",
            "clearing_type",
            "rate_to_rub",
            "__fx_available_ts",
            F.col("fetched_at_utc").alias("__fx_capture_ts"),
            "source_id",
            "source_document_hash",
        )
        .unionByName(rub_rates)
        .withColumn("model_version", F.lit(MOEX_CONTRACT_ECONOMICS_MODEL_VERSION))
        .withColumn("created_at", F.current_timestamp())
    )


def _asset_risk_parameters_frame(spark: object, limits_path: Path, staticparams_path: Path):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    def _source_update_text(dataframe):
        return F.coalesce(
            _optional_column(dataframe, "update_time"),
            _column_or_json(dataframe, "updatetime", "UPDATETIME", "update_time", "UPDATE_TIME"),
        )

    def _source_publication_ts(dataframe):
        # Normalized timestamps are UTC; native ISS updatetime is Moscow local.
        return F.coalesce(
            F.to_timestamp(_optional_column(dataframe, "update_time")),
            F.to_utc_timestamp(
                F.to_timestamp(_column_or_json(dataframe, "updatetime", "UPDATETIME")),
                "Europe/Moscow",
            ),
        )

    def _source_available_ts(dataframe):
        # A late backfill cannot retroactively establish availability.
        published = F.col("__source_update_ts")
        received = _optional_column(dataframe, "fetched_at_utc", "timestamp")
        return F.when(published.isNotNull() & received.isNotNull(), F.greatest(published, received))

    def _latest_snapshot(frame, source_hash_column: str, history_column: str, history_fields):
        snapshot_window = Window.partitionBy("assetcode", "risk_session_date").orderBy(
            F.col("__source_update_ts").desc_nulls_last(),
            F.col("__source_update_text").desc_nulls_last(),
            F.col(source_hash_column).desc_nulls_last(),
        )
        return (
            frame.withColumn(
                history_column,
                F.collect_list(F.struct(*history_fields)).over(
                    Window.partitionBy("assetcode", "risk_session_date")
                ),
            )
            .withColumn("__source_row_rank", F.row_number().over(snapshot_window))
            .where(F.col("__source_row_rank") == F.lit(1))
            .drop("__source_update_text", "__source_update_ts", "__source_row_rank")
        )

    limits_raw = read_spark_delta(spark, str(limits_path))
    static_raw = read_spark_delta(spark, str(staticparams_path))
    limits = _latest_snapshot(
        limits_raw.withColumn(
            "assetcode",
            F.upper(_column_or_json(limits_raw, "assetcode", "ASSETCODE")),
        )
        .withColumn(
            "risk_session_date",
            F.to_date(
                F.coalesce(
                    _optional_column(limits_raw, "trade_date"),
                    _column_or_json(limits_raw, "tradedate", "TRADEDATE"),
                )
            ),
        )
        .withColumn("mr1", _column_or_json(limits_raw, "mr1", "MR1").cast("double"))
        .withColumn("mr2", _column_or_json(limits_raw, "mr2", "MR2").cast("double"))
        .withColumn("mr3", _column_or_json(limits_raw, "mr3", "MR3").cast("double"))
        .withColumn("source_limits_hash", F.col("source_document_hash"))
        .withColumn("__source_update_text", _source_update_text(limits_raw))
        .withColumn("__source_update_ts", _source_publication_ts(limits_raw))
        .withColumn("__limits_available_ts", _source_available_ts(limits_raw))
        .where(F.col("assetcode").isNotNull() & F.col("risk_session_date").isNotNull()),
        "source_limits_hash",
        "__limits_history",
        [
            F.col("__source_update_ts").alias("published_at"),
            F.col("__limits_available_ts").alias("available_from_ts"),
            F.col("source_limits_hash").alias("source_hash"),
            F.col("mr1"),
            F.col("mr2"),
            F.col("mr3"),
        ],
    )
    static = _latest_snapshot(
        static_raw.withColumn(
            "assetcode",
            F.upper(_column_or_json(static_raw, "assetcode", "ASSETCODE")),
        )
        .withColumn(
            "risk_session_date",
            F.to_date(
                F.coalesce(
                    _optional_column(static_raw, "trade_date"),
                    _column_or_json(static_raw, "tradedate", "TRADEDATE"),
                )
            ),
        )
        .withColumn(
            "source_radius_pct",
            _column_or_json(static_raw, "radius_pct", "radius", "RADIUS").cast("double"),
        )
        .withColumn("source_staticparams_hash", F.col("source_document_hash"))
        .withColumn("__source_update_text", _source_update_text(static_raw))
        .withColumn("__source_update_ts", _source_publication_ts(static_raw))
        .withColumn("__static_available_ts", _source_available_ts(static_raw))
        .where(F.col("assetcode").isNotNull() & F.col("risk_session_date").isNotNull()),
        "source_staticparams_hash",
        "__static_history",
        [
            F.col("__source_update_ts").alias("published_at"),
            F.col("__static_available_ts").alias("available_from_ts"),
            F.col("source_staticparams_hash").alias("source_hash"),
            F.col("source_radius_pct").alias("radius_pct"),
        ],
    )
    joined = limits.alias("limits").join(
        static.alias("static"),
        (F.col("limits.assetcode") == F.col("static.assetcode"))
        & (F.col("limits.risk_session_date") == F.col("static.risk_session_date")),
        "full",
    )
    return joined.select(
        F.coalesce(F.col("limits.assetcode"), F.col("static.assetcode")).alias("assetcode"),
        F.coalesce(F.col("limits.risk_session_date"), F.col("static.risk_session_date")).alias(
            "risk_session_date"
        ),
        F.col("limits.mr1").alias("mr1"),
        F.col("limits.mr2").alias("mr2"),
        F.col("limits.mr3").alias("mr3"),
        F.coalesce(F.col("static.source_radius_pct"), F.lit(MOEX_DEFAULT_RADIUS_PCT)).alias(
            "radius_pct"
        ),
        F.when(F.col("static.source_radius_pct").isNull(), F.lit("policy_default"))
        .otherwise(F.lit("source"))
        .alias("radius_source"),
        F.col("limits.source_limits_hash").alias("source_limits_hash"),
        F.col("static.source_staticparams_hash").alias("source_staticparams_hash"),
        F.when(
            F.col("limits.__limits_available_ts").isNotNull()
            & (
                F.col("static.source_staticparams_hash").isNull()
                | F.col("static.__static_available_ts").isNotNull()
            ),
            F.greatest("limits.__limits_available_ts", "static.__static_available_ts"),
        ).alias("__risk_available_from_ts"),
        F.col("limits.__limits_history").alias("__limits_history"),
        F.col("static.__static_history").alias("__static_history"),
        F.lit(MOEX_CONTRACT_ECONOMICS_MODEL_VERSION).alias("model_version"),
        F.current_timestamp().alias("created_at"),
    )


def _daily_calendar(spark, path):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    calendar = read_spark_delta(spark, str(path))
    if "timeframe" in calendar.columns:
        # Weekly aggregates can start before or end after a clearing session.
        calendar = calendar.where(F.col("timeframe").rlike(r"^(?:[1-9]\d*[mh]|1d)$"))
    return calendar


def _with_effective_sessions(contract_specs, *, canonical_session_calendar_path: Path | None):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    fallback_session_date = F.date_add(F.col("trade_date"), 1)
    if canonical_session_calendar_path is None:
        return (
            contract_specs.withColumn("effective_session_date", fallback_session_date)
            .withColumn(
                "effective_from_ts",
                F.to_timestamp(
                    F.concat(F.col("effective_session_date").cast("string"), F.lit(" 00:00:00"))
                ),
            )
            .withColumn("effective_session_source", F.lit("calendar_day_fallback"))
            .withColumn("__session_end", F.lit(None).cast("timestamp"))
            .withColumn("__price_end", F.lit(None).cast("timestamp"))
        )

    spark = contract_specs.sparkSession
    calendar = (
        _daily_calendar(spark, canonical_session_calendar_path)
        .select(
            F.col("instrument_id").alias("calendar_instrument_id"),
            F.col("session_date").alias("calendar_session_date"),
            F.col("session_open_ts").alias("calendar_session_open_ts"),
            F.col("session_close_ts").alias("calendar_session_close_ts"),
        )
        .groupBy("calendar_instrument_id", "calendar_session_date")
        .agg(
            F.min("calendar_session_open_ts").alias("calendar_session_open_ts"),
            F.max("calendar_session_close_ts").alias("calendar_session_close_ts"),
        )
        .withColumn(
            "__next_open",
            F.lead("calendar_session_open_ts").over(
                Window.partitionBy("calendar_instrument_id").orderBy("calendar_session_date")
            ),
        )
    )
    source_dates = contract_specs.select("instrument_id", "trade_date").distinct()
    session_window = Window.partitionBy(
        "instrument_id",
        "trade_date",
    ).orderBy(F.col("calendar_session_date").asc())
    next_sessions = (
        source_dates.join(
            calendar,
            (F.col("instrument_id") == F.col("calendar_instrument_id"))
            & (F.col("calendar_session_date") > F.col("trade_date")),
            "left",
        )
        .withColumn("__session_rank", F.row_number().over(session_window))
        .where(F.col("__session_rank") == F.lit(1))
        .select(
            F.col("instrument_id").alias("__session_instrument_id"),
            F.col("trade_date").alias("__source_trade_date"),
            F.col("calendar_session_date").alias("__effective_session_date"),
            F.col("calendar_session_open_ts").alias("__effective_from_ts"),
            F.col("calendar_session_close_ts").alias("__session_close"),
            "__next_open",
        )
        .withColumn(
            "__effective_session_candidate_count",
            F.count(F.lit(1)).over(
                Window.partitionBy(
                    "__session_instrument_id",
                    "__effective_session_date",
                )
            ),
        )
    )
    joined = contract_specs.join(
        next_sessions,
        (F.col("instrument_id") == F.col("__session_instrument_id"))
        & (F.col("trade_date") == F.col("__source_trade_date")),
        "left",
    )
    calendar_gap_fallback = F.col("__effective_session_date").isNotNull() & (
        F.col("__effective_session_candidate_count") > F.lit(1)
    )
    return (
        joined.withColumn(
            "effective_session_date",
            F.when(calendar_gap_fallback, fallback_session_date).otherwise(
                F.coalesce(F.col("__effective_session_date"), fallback_session_date)
            ),
        )
        .withColumn(
            "effective_from_ts",
            F.when(
                calendar_gap_fallback,
                F.to_timestamp(
                    F.concat(F.col("effective_session_date").cast("string"), F.lit(" 00:00:00"))
                ),
            ).otherwise(
                F.coalesce(
                    F.col("__effective_from_ts"),
                    F.to_timestamp(
                        F.concat(
                            F.col("effective_session_date").cast("string"),
                            F.lit(" 00:00:00"),
                        )
                    ),
                )
            ),
        )
        .withColumn(
            "effective_session_source",
            F.when(calendar_gap_fallback, F.lit("calendar_gap_fallback"))
            .when(
                F.col("__effective_session_date").isNotNull(), F.lit("canonical_session_calendar")
            )
            .otherwise(F.lit("calendar_day_fallback")),
        )
        # Intervals are right-open, while a bar ending exactly at the
        # published close still belongs to this clearing session.
        .withColumn(
            "__session_end",
            F.when(
                ~calendar_gap_fallback & (F.col("__effective_from_ts") < F.col("__session_close")),
                F.least("__next_open", F.col("__session_close") + F.expr("INTERVAL 1 MICROSECOND")),
            ),
        )
        # A holding's price regime remains continuous through the overnight
        # break. The separate margin receipt ends at this session's close.
        .withColumn(
            "__price_end",
            F.when(F.col("__session_end").isNotNull(), F.coalesce("__next_open", "__session_end")),
        )
        .drop(
            "__session_close",
            "__next_open",
            "__session_instrument_id",
            "__source_trade_date",
            "__effective_session_date",
            "__effective_from_ts",
            "__effective_session_candidate_count",
        )
    )


_MARGIN_RESULT_SCHEMA = (
    "struct<official_initial_margin:double,margin_required_no_buffer:double,"
    "model_quality:string,margin_timeline:" + _MARGIN_TIMELINE_SCHEMA + ">"
)


def _with_margin_policy(economics, *, margin_packets=None):
    """Value each contract independently. Raw INITIALMARGIN is never a receipt."""
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    start = F.col("effective_from_ts")
    end = F.least("effective_to_ts", "__session_end")
    fx_known = (F.col("quote_currency") == "RUB") | (
        (F.col("__fx_available_ts") <= F.col("__fx_capture_ts"))
        & (F.col("__fx_capture_ts") <= start)
    )
    spec_known = (
        (F.col("__contract_available_ts") <= start)
        & F.col("__execution_admitted")
        & fx_known
        & (F.col("effective_session_source") == "canonical_session_calendar")
        & (F.col("__session_end") > start)
        & (end > start)
        & (F.col("expiration_date") >= F.col("effective_session_date"))
        & (F.col("economics_session_date") <= F.col("effective_session_date"))
        & (F.col("clearing_type") == "mc")
        & (F.length(F.trim("quote_currency")) > 0)
    )
    for name in ("lot_volume", "min_step", "step_price_rub", "fx_rate_to_rub"):
        spec_known = spec_known & (F.col(name) > 0) & (F.col(name) < float("inf"))
    risk_known = (F.col("__formula_available_ts") <= start) & F.col("radius_source").isin(
        "source", "not_applicable_pure_rub"
    )
    frame = economics.withColumn("effective_to_ts", F.coalesce("effective_to_ts", "__session_end"))
    if margin_packets:
        # Join on source and effective sessions. Send only the matching receipt
        # and a compact daily row to workers, never the history of bars.
        keys = ["contract_id", "economics_session_date", "effective_session_date"]
        packets = economics.sparkSession.createDataFrame(
            [
                (cid, date.fromisoformat(d), date.fromisoformat(e), value)
                for (cid, d, e), value in margin_packets.items()
            ],
            "contract_id string, economics_session_date date, "
            "effective_session_date date, __margin_packet string",
        )
        if packets.join(frame.select(*keys), keys, "left_anti").limit(1).count():
            raise ValueError("MOEX margin states outside canonical contract/session scope")
        frame = frame.join(packets, keys, "left")

        @F.udf(_MARGIN_RESULT_SCHEMA)
        def resolve(row, packet):
            from trading_advisor_3000.product_plane.common.margin_policy import evaluate_margin

            if packet is not None:
                return evaluate_margin(row.asDict(), packet)
            return None

        context = F.struct(
            *keys,
            "assetcode",
            "clearing_type",
            "maturity_rank",
            "min_step",
            "step_price_rub",
            "last_settle_price",
            "quote_currency",
            "expiration_date",
            "mr1",
            "radius_pct",
            F.unix_micros(start).alias("effective_from_ts"),
            F.unix_micros(end).alias("effective_to_ts"),
            F.coalesce(spec_known, F.lit(False)).alias("spec_known"),
            F.coalesce(risk_known, F.lit(False)).alias("risk_known"),
        )
        frame = frame.withColumn("__margin", resolve(context, "__margin_packet"))
    else:
        frame = frame.withColumn("__margin_packet", F.lit(None).cast("string")).withColumn(
            "__margin", F.lit(None).cast(_MARGIN_RESULT_SCHEMA)
        )

    flags = F.from_json("source_flags_json", _ECONOMICS_FLAGS_SCHEMA)
    if "__session_end" in economics.columns:
        flags = flags.withField(
            "margin_session_end",
            F.when(
                F.col("__session_end").isNotNull(),
                F.date_format(end, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
            ),
        )
    hashes = F.from_json(
        "source_document_hashes_json",
        "contract STRING, fx STRING, limits STRING, staticparams STRING",
    )
    spans = F.coalesce(F.col("__margin.margin_timeline"), F.array().cast(_MARGIN_TIMELINE_SCHEMA))
    return frame.withColumns(
        {
            "margin_required_estimate": F.col("__margin.margin_required_no_buffer"),
            "margin_required_no_buffer": F.col("__margin.margin_required_no_buffer"),
            "margin_buffer_pct": F.lit(0.0),
            "margin_calibration_factor": F.lit(None).cast("double"),
            "margin_calibration_rank": F.lit(None).cast("int"),
            "margin_calibration_as_of_date": F.lit(None).cast("date"),
            "margin_calibration_source": F.lit(None).cast("string"),
            "model_quality": F.coalesce(F.col("__margin.model_quality"), F.lit("unavailable")),
            "official_initial_margin": F.col("__margin.official_initial_margin"),
            "source_flags_json": F.to_json(flags.withField("margin_timeline", spans)),
            "source_document_hashes_json": F.to_json(
                hashes.withField("margin_states", F.sha2("__margin_packet", 256))
            ),
        }
    ).drop("__margin", "__margin_packet")


def _filter_non_session_contract_specs(
    contract_specs,
    fx_rates,
    risk_parameters,
    *,
    canonical_session_calendar_path: Path | None,
):
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    fx_dates = (
        fx_rates.where(F.col("rate_to_rub").isNotNull() & (F.col("rate_to_rub") > 0))
        .select(F.col("rate_date").alias("__fx_support_date"))
        .distinct()
    )
    risk_dates = (
        risk_parameters.where(F.col("mr1").isNotNull() & (F.col("mr1") > 0))
        .select(F.col("risk_session_date").alias("__risk_support_date"))
        .distinct()
    )
    support_dates = (
        fx_dates.join(
            risk_dates,
            F.col("__fx_support_date") == F.col("__risk_support_date"),
            "inner",
        )
        .select(F.col("__fx_support_date").alias("__economics_support_date"))
        .distinct()
    )
    filtered = contract_specs.join(
        support_dates,
        F.col("trade_date") == F.col("__economics_support_date"),
        "left",
    )

    if canonical_session_calendar_path is not None:
        spark = contract_specs.sparkSession
        session_dates = (
            _daily_calendar(spark, canonical_session_calendar_path)
            .select("instrument_id", F.col("session_date").alias("trade_date"))
            .where(F.col("trade_date").isNotNull())
            .distinct()
        )
        session_bounds = session_dates.groupBy("instrument_id").agg(
            F.min("trade_date").alias("__min_calendar_session_date"),
            F.max("trade_date").alias("__max_calendar_session_date"),
        )
        filtered = filtered.join(
            session_dates.withColumn("__calendar_session_date", F.col("trade_date")),
            ["instrument_id", "trade_date"],
            "left",
        ).join(session_bounds, "instrument_id", "left")
    else:
        filtered = (
            filtered.withColumn("__calendar_session_date", F.lit(None).cast("date"))
            .withColumn("__min_calendar_session_date", F.lit(None).cast("date"))
            .withColumn("__max_calendar_session_date", F.lit(None).cast("date"))
        )

    weekend_without_support = F.col("__economics_support_date").isNull() & F.dayofweek(
        F.col("trade_date")
    ).isin(1, 7)
    # Inside its coverage, the instrument calendar alone determines whether
    # a Saturday is tradable. Neither another instrument nor RMS can change it.
    covered = F.col("trade_date").between(
        F.col("__min_calendar_session_date"), F.col("__max_calendar_session_date")
    )
    excluded = F.when(covered, F.col("__calendar_session_date").isNull()).otherwise(
        weekend_without_support
    )
    return filtered.where(~excluded).drop(
        "__economics_support_date",
        "__calendar_session_date",
        "__min_calendar_session_date",
        "__max_calendar_session_date",
    )


def _economics_frame(
    contract_specs,
    fx_rates,
    risk_parameters,
    *,
    canonical_session_calendar_path: Path | None = None,
    margin_packets: Mapping[tuple[str, str, str], str] | None = None,
    additional_contract_parameter_regimes: tuple[MoexContractParameterRegime, ...] = (),
):
    from pyspark.sql import Window  # type: ignore[import-not-found]
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    contract_specs = _filter_non_session_contract_specs(
        contract_specs,
        fx_rates,
        risk_parameters,
        canonical_session_calendar_path=canonical_session_calendar_path,
    )
    contract_specs = _with_effective_sessions(
        contract_specs,
        canonical_session_calendar_path=canonical_session_calendar_path,
    )
    fx_priority = (
        F.when(F.col("clearing_type") == F.lit("tc"), F.lit(1))
        .when(F.col("clearing_type") == F.lit("mc"), F.lit(2))
        .otherwise(F.lit(3))
    )
    fx_for_economics = (
        fx_rates.withColumn("__fx_priority", fx_priority)
        .withColumn(
            "__fx_rank",
            F.row_number().over(
                Window.partitionBy("base_currency", "rate_date").orderBy(
                    F.col("__fx_priority").asc(), F.col("clearing_type").asc()
                )
            ),
        )
        .where(F.col("__fx_rank") == F.lit(1))
        .drop("__fx_priority", "__fx_rank")
    )
    risk_parameters = risk_parameters.withColumn(
        "__risk_available_from_ts",
        _optional_column(risk_parameters, "__risk_available_from_ts").cast("timestamp"),
    )
    prior_risk = F.col("risk.risk_session_date") <= F.col("spec_risk.trade_date")
    risk_candidates = (
        contract_specs.select(
            "contract_id", "trade_date", "assetcode", "effective_session_date", "effective_from_ts"
        )
        .distinct()
        .alias("spec_risk")
        .join(
            risk_parameters.alias("risk"),
            (F.col("spec_risk.assetcode") == F.col("risk.assetcode"))
            & (
                prior_risk
                | (F.col("risk.risk_session_date") <= F.col("spec_risk.effective_session_date"))
            ),
            "left",
        )
    )
    risk_available_ts = F.col("risk.__risk_available_from_ts")
    risk_values = {
        name: F.col(f"risk.{name}")
        for name in (
            "mr1",
            "mr2",
            "mr3",
            "radius_pct",
            "radius_source",
            "source_limits_hash",
            "source_staticparams_hash",
        )
    }
    risk_eligible = (risk_available_ts <= F.col("spec_risk.effective_from_ts")) & (
        F.col("risk.mr1") > F.lit(0.0)
    )
    if {"__limits_history", "__static_history"}.issubset(risk_parameters.columns):
        # Revisions can arrive late even on a prior risk date. Apply the
        # publication cutoff before choosing every daily snapshot.
        cutoff = F.col("spec_risk.effective_from_ts")
        risk_candidates = risk_candidates.withColumn(
            "__published_limits_snapshot",
            F.element_at(
                F.sort_array(
                    F.filter(
                        F.col("risk.__limits_history"),
                        lambda snapshot: (
                            (snapshot.available_from_ts <= cutoff) & (snapshot.mr1 > F.lit(0.0))
                        ),
                    )
                ),
                -1,
            ),
        ).withColumn(
            "__published_static_snapshot",
            F.element_at(
                F.sort_array(
                    F.filter(
                        F.col("risk.__static_history"),
                        lambda snapshot: snapshot.available_from_ts <= cutoff,
                    )
                ),
                -1,
            ),
        )
        limits_snapshot = F.col("__published_limits_snapshot")
        static_snapshot = F.col("__published_static_snapshot")
        risk_available_ts = F.greatest(
            limits_snapshot.available_from_ts, static_snapshot.available_from_ts
        )
        # A dated future publication cannot disable the default radius.
        # An undated observation cannot justify the default on its own.
        undated_static = F.exists(
            F.col("risk.__static_history"), lambda snapshot: snapshot.available_from_ts.isNull()
        )
        risk_eligible = limits_snapshot.isNotNull() & (
            static_snapshot.isNotNull() | ~F.coalesce(undated_static, F.lit(False))
        )
        risk_values = {
            "mr1": limits_snapshot.mr1,
            "mr2": limits_snapshot.mr2,
            "mr3": limits_snapshot.mr3,
            "radius_pct": F.coalesce(static_snapshot.radius_pct, F.lit(MOEX_DEFAULT_RADIUS_PCT)),
            "radius_source": F.when(
                static_snapshot.radius_pct.isNull(), F.lit("policy_default")
            ).otherwise(F.lit("source")),
            "source_limits_hash": limits_snapshot.source_hash,
            "source_staticparams_hash": static_snapshot.source_hash,
        }
    for name, risk_value in risk_values.items():
        risk_candidates = risk_candidates.withColumn(f"__selected_{name}", risk_value)
    risk_candidates = risk_candidates.withColumn(
        "__selected_available_from_ts",
        risk_available_ts,
    )
    risk_for_economics = (
        risk_candidates.where(F.col("risk.assetcode").isNull() | risk_eligible)
        .withColumn(
            "__risk_rank",
            F.row_number().over(
                Window.partitionBy(
                    F.col("spec_risk.contract_id"),
                    F.col("spec_risk.trade_date"),
                    F.col("spec_risk.assetcode"),
                ).orderBy(
                    F.when(prior_risk, 0).otherwise(1),
                    F.col("risk.risk_session_date").desc_nulls_last(),
                    F.col("__selected_available_from_ts").desc_nulls_last(),
                    F.col("__selected_source_limits_hash").desc_nulls_last(),
                    F.col("__selected_source_staticparams_hash").desc_nulls_last(),
                )
            ),
        )
        .where(F.col("__risk_rank") == F.lit(1))
        .select(
            F.col("spec_risk.contract_id").alias("__risk_contract_id"),
            F.col("spec_risk.trade_date").alias("__risk_contract_trade_date"),
            F.col("spec_risk.assetcode").alias("__risk_contract_assetcode"),
            F.col("risk.assetcode").alias("assetcode"),
            F.col("risk.risk_session_date").alias("risk_session_date"),
            *[F.col(f"__selected_{name}").alias(name) for name in risk_values],
            F.col("__selected_available_from_ts").alias("__risk_available_from_ts"),
            F.when(
                F.col("risk.risk_session_date") > F.col("spec_risk.trade_date"),
                F.lit("first_published_before_effective_session"),
            )
            .when(F.col("risk.risk_session_date").isNotNull(), F.lit("latest_prior_source_date"))
            .otherwise(F.lit("unavailable"))
            .alias("__risk_selection"),
        )
    )
    contract_parameter_regimes = _contract_parameter_regimes_frame(
        contract_specs.sparkSession, additional_contract_parameter_regimes
    )
    main_clearing_fx = fx_rates.where(F.col("clearing_type") == F.lit("mc"))
    dated_tc_fx = fx_rates.where(F.col("clearing_type") == F.lit("tc"))
    joined = (
        contract_specs.alias("spec")
        .join(
            risk_for_economics.alias("risk"),
            (F.col("spec.contract_id") == F.col("risk.__risk_contract_id"))
            & (F.col("spec.trade_date") == F.col("risk.__risk_contract_trade_date"))
            & (F.col("spec.assetcode") == F.col("risk.__risk_contract_assetcode")),
            "left",
        )
        .join(
            fx_for_economics.alias("fx"),
            (F.col("spec.quote_currency") == F.col("fx.base_currency"))
            & (F.col("spec.trade_date") == F.col("fx.rate_date")),
            "left",
        )
        .join(
            contract_parameter_regimes.alias("rule"),
            (F.col("spec.assetcode") == F.col("rule.rule_assetcode"))
            & (F.col("spec.trade_date") >= F.col("rule.rule_effective_from"))
            & (F.col("spec.trade_date") <= F.col("rule.rule_effective_to")),
            "left",
        )
        .join(
            main_clearing_fx.alias("step_fx"),
            (F.col("rule.rule_quote_currency") == F.col("step_fx.base_currency"))
            & (F.col("spec.trade_date") == F.col("step_fx.rate_date")),
            "left",
        )
        .join(
            dated_tc_fx.alias("validation_fx"),
            (F.col("rule.rule_quote_currency") == F.col("validation_fx.base_currency"))
            & (F.col("spec.trade_date") == F.col("validation_fx.rate_date")),
            "left",
        )
    )
    resolved_quote_currency = F.coalesce(
        F.col("rule.rule_quote_currency"), F.col("spec.quote_currency")
    )
    uses_rule = F.col("rule.rule_id").isNotNull()
    fx_available = F.when(uses_rule, F.col("step_fx.__fx_available_ts")).otherwise(
        F.col("fx.__fx_available_ts")
    )
    fx_capture = F.when(uses_rule, F.col("step_fx.__fx_capture_ts")).otherwise(
        F.col("fx.__fx_capture_ts")
    )
    resolved_fx_rate = F.when(
        fx_available <= F.col("spec.effective_from_ts"),
        F.when(uses_rule, F.col("step_fx.rate_to_rub")).otherwise(F.col("fx.rate_to_rub")),
    )
    rule_min_step_matches = F.col("spec.min_step").isNotNull() & (
        F.abs(F.col("spec.min_step") - F.col("rule.rule_min_step")) <= F.lit(1e-12)
    )
    rule_lot_volume_matches = F.col("spec.lot_volume").isNotNull() & (
        F.abs(F.col("spec.lot_volume") - F.col("rule.rule_lot_volume")) <= F.lit(1e-12)
    )
    rule_parameters_match = rule_min_step_matches & rule_lot_volume_matches
    # Rank only known, unexpired contracts. Guessed currencies and delivery
    # dates remain diagnostic and cannot create eligibility for a sibling.
    timely = (
        F.col("spec.__execution_admitted")
        & (F.col("spec.__contract_available_ts") <= F.col("spec.effective_from_ts"))
        & (F.col("spec.__actual_last_trade") >= F.col("spec.effective_session_date"))
        & F.when(
            uses_rule,
            rule_parameters_match
            & (F.col("spec.effective_session_date") <= F.col("rule.rule_effective_to"))
            & (
                F.col("spec.__raw_currency").isNull()
                | (F.col("spec.__raw_currency") == F.col("rule.rule_quote_currency"))
            ),
        ).otherwise(F.col("spec.__raw_currency").rlike(r"^[A-Z]{3}\z"))
    )
    rank_window = Window.partitionBy("spec.assetcode", "spec.trade_date").orderBy(
        timely.desc_nulls_last(), "spec.__actual_last_trade", "spec.contract_id"
    )
    joined = joined.withColumn("maturity_rank", F.when(timely, F.dense_rank().over(rank_window)))
    # MOEX STEPPRICE and step_price_clr have scale 5. Decimal multiplication
    # avoids binary tie drift, e.g. 0.01 * 83.7995 rounds up to 0.83800.
    rule_step_price_rub = F.when(
        rule_parameters_match,
        F.round(
            F.col("rule.rule_tick_value_quote").cast("decimal(18,9)")
            * resolved_fx_rate.cast("decimal(18,9)"),
            5,
        ).cast("double"),
    )
    # The dated official reference is a TC observation. A validated quote
    # tick and MC FX determine the next-session value. Keep the TC reference
    # and its separate validation in the canonical record.
    official = F.col("spec.official_step_price")
    dated_tc = (F.col("rule.rule_validation_method") == "dated_official_tc") & (
        resolved_quote_currency != "RUB"
    )
    official_valid = (
        (official > 0)
        & (official < float("inf"))
        & (F.col("spec.__contract_available_ts") <= F.col("spec.effective_from_ts"))
        & (
            ~F.coalesce(dated_tc, F.lit(False))
            | (official.cast("decimal(24,12)") == rule_step_price_rub.cast("decimal(24,12)"))
        )
    )
    step_price_rub = F.when(official_valid, official).otherwise(rule_step_price_rub)
    step_price_source = (
        F.when(official_valid, F.lit("moex_stepprice"))
        .when(rule_step_price_rub > F.lit(0.0), F.lit("contract_parameter_regime"))
        .otherwise(F.lit("unavailable"))
    )
    turnover_implied_step_price_rub = F.when(
        (F.col("spec.history_value_rub") > F.lit(0.0))
        & (F.col("spec.history_volume") > F.lit(0.0))
        & (F.col("spec.history_waprice") > F.lit(0.0)),
        (
            F.col("spec.history_value_rub")
            / (F.col("spec.history_volume") * F.col("spec.history_waprice"))
            * F.col("spec.min_step")
        ),
    ).otherwise(F.lit(None).cast("double"))
    dated_validation_rate = F.when(
        F.col("rule.rule_quote_currency") == F.lit("RUB"), F.lit(1.0)
    ).otherwise(F.col("validation_fx.rate_to_rub"))
    rule_validation_relative_error = (
        F.when(
            F.col("rule.rule_validation_method") == F.lit("dated_official_tc"),
            F.when(
                (F.col("spec.official_step_price") > F.lit(0.0))
                & (F.col("spec.official_step_price") < F.lit(float("inf")))
                & (
                    (F.col("validation_fx.clearing_type") == F.lit("tc"))
                    | (F.col("rule.rule_quote_currency") == F.lit("RUB"))
                )
                & (dated_validation_rate > F.lit(0.0))
                & (dated_validation_rate < F.lit(float("inf"))),
                F.abs(
                    F.col("spec.official_step_price")
                    / (F.col("rule.rule_tick_value_quote") * dated_validation_rate)
                    - F.lit(1.0)
                ),
            ),
        )
        .when(
            (rule_step_price_rub > F.lit(0.0)) & turnover_implied_step_price_rub.isNotNull(),
            F.abs(turnover_implied_step_price_rub / rule_step_price_rub - F.lit(1.0)),
        )
        .otherwise(F.lit(None).cast("double"))
    )
    tick_value_currency = (
        F.when(
            rule_parameters_match & step_price_rub.isNotNull(), F.col("rule.rule_tick_value_quote")
        )
        .when(F.upper(resolved_quote_currency) == F.lit("RUB"), step_price_rub)
        .otherwise(step_price_rub / resolved_fx_rate)
    )
    linked_assetcodes = sorted(MOEX_FX_OR_USD_LINKED_ASSETS)
    currency_radius_applies = (F.upper(resolved_quote_currency) != F.lit("RUB")) | F.upper(
        F.col("spec.assetcode")
    ).isin(linked_assetcodes)
    applied_radius_pct = F.when(currency_radius_applies, F.col("risk.radius_pct")).otherwise(
        F.lit(0.0)
    )
    applied_radius_source = F.when(
        currency_radius_applies,
        F.col("risk.radius_source"),
    ).otherwise(F.lit("not_applicable_pure_rub"))
    margin_formula_base = (
        F.col("spec.last_settle_price")
        * (step_price_rub / F.col("spec.min_step"))
        * F.col("risk.mr1")
    )
    margin_radius_adjusted = margin_formula_base * (F.lit(1.0) + applied_radius_pct / F.lit(100.0))
    margin_required_no_buffer = F.lit(None).cast("double")
    days_to_expiry = F.datediff(F.col("spec.expiration_date"), F.col("spec.trade_date"))
    margin_buffer_pct = F.lit(0.0).cast("double")
    base = (
        joined.withColumn("tick_value_currency", tick_value_currency)
        .withColumn("step_price_rub", step_price_rub)
        .withColumn("margin_formula_base", margin_formula_base)
        .withColumn("margin_radius_adjusted", margin_radius_adjusted)
        .withColumn("margin_required_no_buffer", margin_required_no_buffer)
        .withColumn("margin_buffer_pct", margin_buffer_pct)
        .withColumn("days_to_expiry", days_to_expiry.cast("int"))
        .withColumn(
            "source_flags_json",
            F.to_json(
                F.struct(
                    applied_radius_source.alias("radius_source"),
                    F.col("risk.risk_session_date").cast("string").alias("risk_session_date"),
                    F.col("risk.__risk_available_from_ts").alias("risk_available_from_ts"),
                    F.coalesce(F.col("risk.__risk_selection"), F.lit("unavailable")).alias(
                        "risk_selection"
                    ),
                    F.coalesce(F.col("step_fx.fx_pair"), F.col("fx.fx_pair")).alias("fx_pair"),
                    step_price_source.alias("step_price_source"),
                    F.col("rule.rule_id").alias("step_price_rule_id"),
                    F.col("rule.rule_validation_method").alias("step_price_rule_validation_method"),
                    F.col("rule.rule_source_document_id").alias(
                        "step_price_rule_source_document_id"
                    ),
                    F.col("rule.rule_min_step").alias("step_price_rule_min_step"),
                    F.col("rule.rule_lot_volume").alias("step_price_rule_lot_volume"),
                    F.col("rule.rule_tick_value_quote").alias("step_price_rule_tick_value_quote"),
                    F.col("spec.effective_session_source").alias("effective_session_source"),
                    F.col("spec.__contract_available_ts").alias("contract_available_ts"),
                    fx_available.alias("fx_available_ts"),
                    fx_capture.alias("fx_capture_ts"),
                )
            ),
        )
        .withColumn(
            "source_document_hashes_json",
            F.to_json(
                F.struct(
                    F.col("spec.contract_source_hash").alias("contract"),
                    F.coalesce(
                        F.col("step_fx.source_document_hash"),
                        F.col("fx.source_document_hash"),
                    ).alias("fx"),
                    F.col("risk.source_limits_hash").alias("limits"),
                    F.col("risk.source_staticparams_hash").alias("staticparams"),
                )
            ),
        )
        .withColumn("__contract_id_for_interval", F.col("spec.contract_id"))
        .withColumn("__trade_date_for_interval", F.col("spec.trade_date"))
    )
    interval_window = Window.partitionBy("__contract_id_for_interval").orderBy(
        F.col("effective_from_ts").asc(), F.col("__trade_date_for_interval").asc()
    )
    uncalibrated = base.withColumn(
        "effective_to_ts", F.lead("effective_from_ts").over(interval_window)
    ).select(
        F.col("spec.contract_id").alias("contract_id"),
        F.col("spec.instrument_id").alias("instrument_id"),
        F.col("spec.moex_secid").alias("moex_secid"),
        F.col("spec.assetcode").alias("assetcode"),
        F.col("spec.trade_date").alias("economics_session_date"),
        F.col("spec.effective_session_date").alias("effective_session_date"),
        F.when(F.col("rule.rule_id").isNotNull(), F.lit("mc"))
        .otherwise(F.coalesce(F.col("fx.clearing_type"), F.lit("mc")))
        .alias("clearing_type"),
        "effective_from_ts",
        F.least("effective_to_ts", "spec.__price_end").alias("effective_to_ts"),
        F.col("spec.min_step").alias("min_step"),
        F.col("spec.lot_volume").alias("lot_volume"),
        resolved_quote_currency.alias("quote_currency"),
        resolved_fx_rate.alias("fx_rate_to_rub"),
        "tick_value_currency",
        "step_price_rub",
        F.col("spec.official_step_price").alias("official_step_price"),
        F.col("spec.official_initial_margin").alias("official_initial_margin"),
        F.col("spec.last_settle_price").alias("last_settle_price"),
        F.col("risk.mr1").alias("mr1"),
        applied_radius_pct.alias("radius_pct"),
        applied_radius_source.alias("radius_source"),
        "margin_formula_base",
        "margin_radius_adjusted",
        "margin_required_no_buffer",
        "margin_buffer_pct",
        F.col("margin_required_no_buffer").alias("margin_required_estimate"),
        F.col("spec.__session_end").alias("__session_end"),
        F.col("spec.effective_session_source").alias("effective_session_source"),
        F.col("spec.__contract_available_ts").alias("__contract_available_ts"),
        fx_capture.alias("__fx_capture_ts"),
        fx_available.alias("__fx_available_ts"),
        timely.alias("__execution_admitted"),
        F.when(
            fx_available.isNotNull() & F.col("risk.__risk_available_from_ts").isNotNull(),
            F.greatest(
                fx_available,
                F.col("risk.__risk_available_from_ts"),
                F.col("spec.__contract_available_ts"),
            ),
        ).alias("__formula_available_ts"),
        F.col("maturity_rank").cast("int").alias("maturity_rank"),
        F.col("days_to_expiry").alias("days_to_expiry"),
        F.col("spec.expiration_date").alias("expiration_date"),
        F.lit(MOEX_CONTRACT_ECONOMICS_MODEL_VERSION).alias("model_version"),
        F.lit(MOEX_MARGIN_BUFFER_POLICY_VERSION).alias("buffer_policy_version"),
        F.lit("unavailable").alias("model_quality"),
        "source_flags_json",
        "source_document_hashes_json",
        step_price_source.alias("__step_price_source"),
        F.col("rule.rule_id").alias("__step_price_rule_id"),
        F.col("rule.rule_validation_method").alias("__step_price_rule_validation_method"),
        F.col("rule.rule_assetcode").alias("__step_price_rule_assetcode"),
        F.col("rule.rule_quote_currency").alias("__step_price_rule_quote_currency"),
        F.col("rule.rule_min_step").alias("__step_price_rule_min_step"),
        F.col("rule.rule_lot_volume").alias("__step_price_rule_lot_volume"),
        F.col("rule.rule_tick_value_quote").alias("__step_price_rule_tick_value_quote"),
        rule_min_step_matches.alias("__step_price_rule_min_step_matches"),
        rule_lot_volume_matches.alias("__step_price_rule_lot_volume_matches"),
        rule_validation_relative_error.alias("__step_price_rule_validation_relative_error"),
        F.current_timestamp().alias("created_at"),
    )
    return _with_margin_policy(uncalibrated, margin_packets=margin_packets)


def _missing_input_counts(economics) -> dict[str, int]:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    fields = {
        "MINSTEP": "min_step",
        "LOTVOLUME": "lot_volume",
        "FX": "fx_rate_to_rub",
        "MR1": "mr1",
        "LASTSETTLEPRICE": "last_settle_price",
        "STEPPRICE": "step_price_rub",
        "OFFICIAL_STEPPRICE": "official_step_price",
        "INITIALMARGIN": "official_initial_margin",
    }
    missing = economics.agg(
        *(
            F.sum(
                F.when(
                    F.col(column_name).isNull()
                    | (F.col(column_name) <= F.lit(0))
                    | (F.col(column_name) >= F.lit(float("inf"))),
                    1,
                ).otherwise(0)
            ).alias(field_name)
            for field_name, column_name in fields.items()
        )
    ).collect()[0]
    return {key: int(missing[key] or 0) for key in missing.asDict()}


def _fail_closed_on_missing_inputs(economics) -> tuple[dict[str, int], dict[str, int]]:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    historical_missing_counts = _missing_input_counts(economics)
    latest_session_date = economics.agg(F.max("economics_session_date").alias("latest")).collect()[
        0
    ]["latest"]
    if latest_session_date is None:
        raise RuntimeError("MOEX contract economics has no source rows")
    latest_missing_counts = _missing_input_counts(
        economics.where(F.col("economics_session_date") == F.lit(latest_session_date))
    )
    offenders = [
        f"{key}={value}"
        for key, value in latest_missing_counts.items()
        if value and key not in {"OFFICIAL_STEPPRICE", "INITIALMARGIN"}
    ]
    if offenders:
        raise RuntimeError(
            "MOEX contract economics latest session missing required inputs: "
            + ", ".join(offenders)
        )
    return latest_missing_counts, historical_missing_counts


def _fail_closed_on_contract_parameter_regime_mismatches(economics) -> int:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    mismatches = economics.where(
        F.col("__step_price_rule_id").isNotNull()
        & (
            ~F.coalesce(F.col("__step_price_rule_min_step_matches"), F.lit(False))
            | ~F.coalesce(F.col("__step_price_rule_lot_volume_matches"), F.lit(False))
        )
    )
    mismatch_count = int(mismatches.count())
    if mismatch_count == 0:
        return 0

    def _number_text(value: object) -> str:
        return "null" if value is None else str(float(value))

    details: list[str] = []
    for row in (
        mismatches.select(
            "__step_price_rule_id",
            "__step_price_rule_min_step",
            "__step_price_rule_lot_volume",
            "__step_price_rule_min_step_matches",
            "__step_price_rule_lot_volume_matches",
            "min_step",
            "lot_volume",
        )
        .limit(20)
        .collect()
    ):
        fields: list[str] = []
        if not bool(row["__step_price_rule_min_step_matches"]):
            fields.append(
                "MINSTEP expected="
                f"{_number_text(row['__step_price_rule_min_step'])} "
                f"observed={_number_text(row['min_step'])}"
            )
        if not bool(row["__step_price_rule_lot_volume_matches"]):
            fields.append(
                "LOTVOLUME expected="
                f"{_number_text(row['__step_price_rule_lot_volume'])} "
                f"observed={_number_text(row['lot_volume'])}"
            )
        details.append(f"{row['__step_price_rule_id']}: " + ", ".join(fields))
    raise RuntimeError(
        f"MOEX contract parameter regime mismatch rows={mismatch_count}: " + "; ".join(details)
    )


def _fail_closed_on_step_price_rule_validation(
    economics, *, additional_regimes: tuple[MoexContractParameterRegime, ...] = ()
) -> list[dict[str, object]]:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    raw_profiles = [
        row.asDict()
        for row in economics.where(
            F.col("__step_price_rule_id").isNotNull()
            & (
                (F.col("__step_price_source") == F.lit("contract_parameter_regime"))
                | (F.col("__step_price_rule_validation_method") == F.lit("dated_official_tc"))
            )
        )
        .groupBy(
            "__step_price_rule_id",
            "__step_price_rule_validation_method",
            "__step_price_rule_assetcode",
            "__step_price_rule_quote_currency",
            "__step_price_rule_min_step",
            "__step_price_rule_lot_volume",
            "__step_price_rule_tick_value_quote",
        )
        .agg(
            F.count(F.lit(1)).alias("rule_rows"),
            F.count("__step_price_rule_validation_relative_error").alias("validation_rows"),
            F.percentile_approx(
                "__step_price_rule_validation_relative_error",
                0.95,
                10_000,
            ).alias("validation_p95_relative_error"),
            F.max("__step_price_rule_validation_relative_error").alias(
                "validation_max_relative_error"
            ),
        )
        .orderBy("__step_price_rule_id")
        .collect()
    ]
    profiles = [
        {
            "rule_id": raw["__step_price_rule_id"],
            **(
                {"validation_method": "dated_official_tc"}
                if raw["__step_price_rule_validation_method"] == "dated_official_tc"
                else {}
            ),
            "assetcode": raw["__step_price_rule_assetcode"],
            "quote_currency": raw["__step_price_rule_quote_currency"],
            "min_step": _json_safe_value(raw["__step_price_rule_min_step"]),
            "lot_volume": _json_safe_value(raw["__step_price_rule_lot_volume"]),
            "tick_value_quote": _json_safe_value(raw["__step_price_rule_tick_value_quote"]),
            "rule_rows": int(raw["rule_rows"]),
            "validation_rows": int(raw["validation_rows"]),
            "validation_p95_relative_error": _json_safe_value(raw["validation_p95_relative_error"]),
            "validation_max_relative_error": _json_safe_value(raw["validation_max_relative_error"]),
        }
        for raw in raw_profiles
    ]
    offenders = [
        str(profile["rule_id"])
        for profile in profiles
        if int(profile["validation_rows"] or 0) == 0
        or float(profile["validation_p95_relative_error"] or 0.0)
        > MOEX_STEP_PRICE_RULE_VALIDATION_P95_LIMIT
    ]
    observed_ids = {profile["rule_id"] for profile in profiles}
    offenders.extend(
        rule.rule_id
        for rule in additional_regimes
        if rule.validation_method == "dated_official_tc" and rule.rule_id not in observed_ids
    )
    if offenders:
        raise RuntimeError("MOEX step-price rule validation failed: " + ", ".join(offenders))
    return profiles


def _fail_closed_on_invalid_intervals(economics) -> dict[str, int]:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    zero_or_negative = int(
        economics.where(
            F.col("effective_to_ts").isNotNull()
            & (F.col("effective_to_ts") <= F.col("effective_from_ts"))
        ).count()
    )
    duplicate_rows = int(
        economics.groupBy("contract_id", "effective_from_ts")
        .count()
        .where(F.col("count") > F.lit(1))
        .agg(F.coalesce(F.sum("count"), F.lit(0)).alias("rows"))
        .collect()[0]["rows"]
    )
    interval_counts = {
        "zero_or_negative_effective_intervals": zero_or_negative,
        "duplicate_effective_from_rows": duplicate_rows,
    }
    offenders = [f"{key}={value}" for key, value in interval_counts.items() if value]
    if offenders:
        raise RuntimeError("MOEX contract economics invalid intervals: " + ", ".join(offenders))
    return interval_counts


def _margin_report(economics) -> dict[str, int]:
    """Unavailable is a valid, non-tradable interval. Calibration is never valid."""
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    quality = F.col("model_quality")
    amount = F.col("margin_required_estimate")
    official = F.col("official_initial_margin")
    timeline = F.from_json("source_flags_json", _ECONOMICS_FLAGS_SCHEMA).margin_timeline
    first = F.get(timeline, 0)
    start = F.unix_micros(F.col("effective_from_ts"))
    opening = (first.start_us == start) & (first.end_us > start)
    end = F.unix_micros(F.least("effective_to_ts", "__session_end"))
    packet_hash = F.get_json_object("source_document_hashes_json", "$.margin_states")
    # The opening can be unavailable while a later receipt admits trading.
    # Validate that part of the day too, allowing gaps but never overlaps.
    span_checks = F.transform(
        timeline,
        lambda s, idx: (
            (s.start_us >= start)
            & (s.end_us <= end)
            & (s.start_us < s.end_us)
            & ((idx == 0) | (F.get(timeline, idx - 1).end_us <= s.start_us))
            & (s.amount > 0)
            & (s.amount < float("inf"))
            & s.quality.isin("official_initial_margin", "scenario_no_k")
            & s.source_hash.rlike(r"^[0-9a-f]{64}\z")
        ),
    )
    valid = (
        F.col("margin_calibration_as_of_date").isNull()
        & F.col("margin_calibration_rank").isNull()
        & F.col("margin_calibration_factor").isNull()
        & F.col("margin_calibration_source").isNull()
        & (F.col("margin_buffer_pct") == 0)
        & F.col("margin_required_no_buffer").eqNullSafe(amount)
        & timeline.isNotNull()
        & ((F.size(timeline) == 0) | packet_hash.rlike(r"^[0-9a-f]{64}\z"))
        & F.forall(span_checks, lambda ok: ok)
        & (
            (
                (quality == "unavailable")
                & amount.isNull()
                & official.isNull()
                & ((F.size(timeline) == 0) | (first.start_us > start))
            )
            | (
                opening
                & (quality == first.quality)
                & (first.amount == amount)
                & (amount > 0)
                & (amount < float("inf"))
                & (
                    ((quality == "official_initial_margin") & (official == amount))
                    | ((quality == "scenario_no_k") & official.isNull())
                )
            )
        )
    )
    counts = (
        economics.agg(
            F.count(F.when(quality == "official_initial_margin", 1)).alias("official_margin_rows"),
            F.count(F.when(quality == "scenario_no_k", 1)).alias("scenario_margin_rows"),
            F.count(F.when(F.size(timeline) > 0, 1)).alias("margin_timeline_rows"),
            F.count(F.when(quality == "unavailable", 1)).alias("unavailable_economics_rows"),
            F.count(F.when(~F.coalesce(valid, F.lit(False)), 1)).alias("invalid_margin_rows"),
        )
        .first()
        .asDict()
    )
    if counts["invalid_margin_rows"]:
        raise RuntimeError(
            f"MOEX margin evidence failure: {counts['invalid_margin_rows']} invalid rows"
        )
    return counts


def run_moex_contract_economics_spark_job(
    *,
    raw_contract_specs_path: Path,
    raw_fx_rates_path: Path,
    raw_rms_limits_path: Path | None = None,
    raw_rms_staticparams_path: Path | None = None,
    raw_asset_risk_parameters_path: Path | None = None,
    output_dir: Path,
    canonical_session_calendar_path: Path | None = None,
    margin_states_path: Path | None = None,
    margin_states_sha256: str | None = None,
    allow_calibrated_latest_margin: bool = False,
    margin_calibration_as_of_date: date | None = None,
    additional_contract_parameter_regimes: tuple[MoexContractParameterRegime, ...] = (),
    contract_parameter_evidence: MoexContractParameterEvidence | None = None,
    run_id: str = "contract-economics",
    report_path: Path | None = None,
    spark_master: str = DEFAULT_SPARK_MASTER,
    spark_session_factory: Callable[[str, str], object] | None = None,
    previous_economics_reference: Mapping[str, object] | None = None,
    canonical_bars_path: Path | None = None,
) -> dict[str, object]:
    from trading_advisor_3000.product_plane.common.margin_policy import load_margin_packets

    if allow_calibrated_latest_margin is not False or margin_calibration_as_of_date is not None:
        raise ValueError("MOEX margin calibration removed; use pinned margin states")
    margin_packets = load_margin_packets(margin_states_path, margin_states_sha256)
    verified_parameter_evidence = validate_contract_parameter_evidence(
        additional_contract_parameter_regimes, contract_parameter_evidence
    )
    prepared_source_version = (
        bind_contract_parameter_input(raw_contract_specs_path, verified_parameter_evidence)
        if verified_parameter_evidence is not None
        else None
    )
    if raw_asset_risk_parameters_path is not None and (
        raw_rms_limits_path is None or raw_rms_staticparams_path is None
    ):
        raw_rms_limits_path = raw_asset_risk_parameters_path
        raw_rms_staticparams_path = raw_asset_risk_parameters_path
    if raw_rms_limits_path is None or raw_rms_staticparams_path is None:
        raise ValueError(
            "MOEX contract economics Spark job requires raw_rms_limits_path and "
            "raw_rms_staticparams_path"
        )
    for table_path in (
        raw_contract_specs_path,
        raw_fx_rates_path,
        raw_rms_limits_path,
        raw_rms_staticparams_path,
    ):
        if not has_delta_log(table_path):
            raise RuntimeError(f"missing MOEX economics raw Delta table: {table_path.as_posix()}")
    if canonical_session_calendar_path is not None and not has_delta_log(
        canonical_session_calendar_path
    ):
        raise RuntimeError(
            "missing canonical session calendar Delta table: "
            f"{canonical_session_calendar_path.as_posix()}"
        )

    spec = MoexContractEconomicsSparkJobSpec()
    spark_factory = spark_session_factory or _create_spark_session
    spark = spark_factory(spec.app_name, spark_master)
    try:
        contract_specs = _contract_specs_frame(
            spark, raw_contract_specs_path, source_version=prepared_source_version
        )
        fx_rates = _fx_rates_frame(spark, raw_fx_rates_path)
        risk_parameters = _asset_risk_parameters_frame(
            spark,
            raw_rms_limits_path,
            raw_rms_staticparams_path,
        )
        economics = _economics_frame(
            contract_specs,
            fx_rates,
            risk_parameters,
            canonical_session_calendar_path=canonical_session_calendar_path,
            margin_packets=margin_packets,
            additional_contract_parameter_regimes=additional_contract_parameter_regimes,
        ).cache()
        contract_parameter_regime_mismatch_rows = (
            _fail_closed_on_contract_parameter_regime_mismatches(economics)
        )
        missing_counts, historical_missing_counts = _fail_closed_on_missing_inputs(economics)
        step_price_rule_profiles = _fail_closed_on_step_price_rule_validation(
            economics, additional_regimes=additional_contract_parameter_regimes
        )
        interval_counts = _fail_closed_on_invalid_intervals(economics)
        margin_report = _margin_report(economics)

        output_dir.mkdir(parents=True, exist_ok=True)
        output_paths = {
            "canonical_fx_rates": output_dir / "canonical_fx_rates.delta",
            "canonical_asset_risk_parameters": output_dir / "canonical_asset_risk_parameters.delta",
            "canonical_contract_economics": output_dir / "canonical_contract_economics.delta",
        }
        from deltalake import DeltaTable

        output_versions = {}

        def bind_output(name):
            table = DeltaTable(str(output_paths[name]))
            output_versions[name] = {
                "table_id": table.metadata().id,
                "delta_version": table.version(),
            }

        _write_spark_delta_table(
            fx_rates,
            table_path=output_paths["canonical_fx_rates"],
            table_name="canonical_fx_rates",
        )
        bind_output("canonical_fx_rates")
        _write_spark_delta_table(
            risk_parameters,
            table_path=output_paths["canonical_asset_risk_parameters"],
            table_name="canonical_asset_risk_parameters",
        )
        bind_output("canonical_asset_risk_parameters")
        obsolete_model_rows_replaced = _write_spark_delta_table(
            economics,
            table_path=output_paths["canonical_contract_economics"],
            table_name="canonical_contract_economics",
        )
        bind_output("canonical_contract_economics")
        downstream_scope = _economics_downstream_scope(
            spark=spark,
            table_path=output_paths["canonical_contract_economics"],
            previous_reference=previous_economics_reference,
            canonical_bars_path=canonical_bars_path,
            output_reference=output_versions["canonical_contract_economics"],
        )

        from pyspark.sql import functions as F  # type: ignore[import-not-found]

        row_counts = {
            table_name: count_delta_table_rows(table_path)
            for table_name, table_path in output_paths.items()
        }
        defaulted_radius_rows = int(
            economics.where(F.col("radius_source") == "policy_default").count()
        )
        unavailable_economics_rows = int(margin_report["unavailable_economics_rows"])
        step_price_unavailable_rows = int(economics.where(F.col("step_price_rub").isNull()).count())
        affected_rows = [
            {key: _json_safe_value(value) for key, value in row.asDict().items()}
            for row in economics.select("instrument_id", "economics_session_date")
            .distinct()
            .orderBy("instrument_id", "economics_session_date")
            .collect()
        ]
        report = {
            "status": "PASS",
            "mode": "moex_contract_economics_spark_job",
            "run_id": run_id,
            "margin_states_sha256": margin_states_sha256,
            "additional_contract_parameter_regimes": [
                asdict(rule) for rule in additional_contract_parameter_regimes
            ],
            "contract_parameter_evidence": verified_parameter_evidence,
            "row_counts": row_counts,
            "obsolete_model_rows_replaced": obsolete_model_rows_replaced,
            "missing_economics_rows": unavailable_economics_rows,
            "missing_required_input_counts": missing_counts,
            "historical_missing_input_counts": historical_missing_counts,
            "step_price_unavailable_rows": step_price_unavailable_rows,
            "step_price_rule_profiles": step_price_rule_profiles,
            "contract_parameter_regime_mismatch_rows": (contract_parameter_regime_mismatch_rows),
            "step_price_rule_validation_p95_limit": (MOEX_STEP_PRICE_RULE_VALIDATION_P95_LIMIT),
            **interval_counts,
            "defaulted_radius_rows": defaulted_radius_rows,
            "official_margin_dominates_rows": margin_report["official_margin_rows"],
            "formula_margin_dominates_rows": margin_report["scenario_margin_rows"],
            # Historical report readers expect these zero-valued counters.
            "nonzero_margin_buffer_rows": 0,
            "calibrated_margin_rows": 0,
            "margin_calibration_as_of_date": None,
            **margin_report,
            "affected_downstream_partitions": affected_rows,
            "downstream_scope": downstream_scope,
            "output_delta_versions": output_versions,
            "canonical_session_calendar_path": canonical_session_calendar_path.as_posix()
            if canonical_session_calendar_path is not None
            else "",
            "output_paths": {
                table_name: table_path.as_posix() for table_name, table_path in output_paths.items()
            },
            "runtime_profile": {
                "app_name": spec.app_name,
                "master": spark_master,
                "transform_runtime": "spark_sql_delta",
                "delta_reader": spec.delta_reader,
                "delta_writer": spec.delta_writer,
                "model_version": spec.model_version,
                "buffer_policy_version": spec.buffer_policy_version,
            },
        }
        for name, reference in output_versions.items():
            table = DeltaTable(str(output_paths[name]))
            if (table.metadata().id, table.version()) != (
                reference["table_id"],
                reference["delta_version"],
            ):
                raise ValueError(f"Economics output changed during calculation: {name}")
        if report_path is not None:
            report["report_path"] = report_path.as_posix()
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(
                json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
        return report
    finally:
        stop = getattr(spark, "stop", None)
        if callable(stop):
            stop()
