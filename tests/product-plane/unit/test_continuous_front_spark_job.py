from __future__ import annotations

# ruff: noqa: E501
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from trading_advisor_3000.product_plane.data_plane.delta_runtime import write_delta_table_rows
from trading_advisor_3000.product_plane.data_plane.moex.economics import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
    moex_economics_store_contract,
)
from trading_advisor_3000.product_plane.research.continuous_front import (
    CONTINUOUS_FRONT_TABLES,
    continuous_front_store_contract,
)
from trading_advisor_3000.product_plane.research.datasets import ContinuousFrontPolicy
from trading_advisor_3000.spark_jobs import continuous_front_job as job


def _synthetic_br_calendar():
    """Explicit test dates/order, not retained exchange-calendar evidence."""
    import copy
    from datetime import date, timedelta

    seed = json.loads(
        (Path(__file__).parents[1] / "fixtures/contracts/native_cf_inputs.v1.json").read_text(
            encoding="utf-8"
        )
    )["calendar_roll_schedule"]
    rule = seed["governing_rules"][0]
    rule["effective_from"] = "2025-01-01"
    group = seed["groups"][0]
    group.update(group_key="FUT_BR", coverage_from="2025-09-23", coverage_to="2025-10-21")
    original = group["components"][0]
    group["components"] = []
    for order, (symbol, last) in enumerate(
        [("BRU5", "2025-09-26"), ("BRV5", "2025-10-20"), ("BRX5", "2025-11-20")]
    ):
        component = copy.deepcopy(original)
        component.update(
            component_key=symbol + "@MOEX",
            source_symbol=symbol,
            source_order=order,
            last_trade_date=last,
        )
        group["components"].append(component)
    begin, end = date(2025, 9, 23), date(2025, 10, 21)
    group["planned_dates"] = [
        {
            "source_date": (begin + timedelta(days=i)).isoformat(),
            "state": "open" if (begin + timedelta(days=i)).weekday() < 5 else "closed",
            "governing_rule_ids": [rule["rule_id"]],
        }
        for i in range((end - begin).days)
    ]
    return seed


class _FakeDataFrame:
    def __init__(self, rows: list[dict[str, object]] | None = None) -> None:
        self.rows = rows or []
        self.persisted = False
        self.released = False

    def persist(self, storage_level):
        assert storage_level.useDisk is True
        assert storage_level.useMemory is False
        self.persisted = True
        return self

    def unpersist(self):
        self.released = True
        return self

    def select(self, *_columns: object) -> "_FakeDataFrame":
        return self

    def count(self) -> int:
        return len(self.rows) or 1

    def toLocalIterator(self):
        class _Row(dict):
            def asDict(self, recursive: bool = True):  # noqa: ARG002
                return dict(self)

        return iter(_Row(row) for row in self.rows)


class _FakeReader:
    def __init__(self) -> None:
        self.loaded_paths: list[str] = []

    def format(self, _format: str) -> "_FakeReader":
        return self

    def load(self, path: str) -> _FakeDataFrame:
        self.loaded_paths.append(path)
        return _FakeDataFrame()


class _FakeSpark:
    def __init__(self) -> None:
        self.read = _FakeReader()
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True


def _contract_economics_row(
    *,
    contract_id: str,
    step_price_rub: float,
    margin_required_estimate: float,
) -> dict[str, object]:
    start = "2022-03-20T19:00:00Z"
    stop = "2022-03-21T20:50:00Z"
    timing = dict(
        start_us=int(datetime.fromisoformat(start).timestamp()) * 1_000_000,
        end_us=int(datetime.fromisoformat(stop).timestamp()) * 1_000_000,
        amount=margin_required_estimate,
        quality="scenario_no_k",
        source_hash="a" * 64,
    )
    return {
        "contract_id": contract_id,
        "instrument_id": "BR",
        "moex_secid": contract_id.replace("@MOEX", ""),
        "assetcode": "BR",
        "economics_session_date": "2022-03-20",
        "effective_session_date": "2022-03-21",
        "clearing_type": "mc",
        "effective_from_ts": start,
        "effective_to_ts": stop,
        "min_step": 0.01,
        "lot_volume": 10.0,
        "quote_currency": "USD",
        "fx_rate_to_rub": 95.0,
        "tick_value_currency": 0.1,
        "step_price_rub": step_price_rub,
        "official_step_price": step_price_rub,
        "official_initial_margin": None,
        "last_settle_price": 100.0,
        "mr1": 0.12,
        "radius_pct": 15.0,
        "radius_source": "source",
        "margin_formula_base": 10_000.0,
        "margin_radius_adjusted": 11_500.0,
        "margin_required_no_buffer": margin_required_estimate,
        "margin_buffer_pct": 0.0,
        "margin_required_estimate": margin_required_estimate,
        "maturity_rank": 1,
        "days_to_expiry": 30,
        "expiration_date": "2022-04-15",
        "model_version": MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
        "buffer_policy_version": "buffer-v1",
        "model_quality": "scenario_no_k",
        "source_flags_json": json.dumps(
            {"margin_timeline": [timing], "margin_session_end": "2022-03-21T20:50:00.000000Z"}
        ),
        "source_document_hashes_json": json.dumps({"margin_states": "b" * 64}),
        "created_at": "2022-03-20T19:05:00Z",
    }


def test_continuous_front_spark_job_reports_native_spark_wiring_contract(
    tmp_path: Path,
    monkeypatch,
) -> None:
    # This test isolates wiring/finally behavior; source admission has separate real-pin guards.
    monkeypatch.setattr(job, "validate_calendar_sources", lambda *_a, **_k: None)

    canonical_bars_path = tmp_path / "canonical_bars.delta"
    calendar_path = tmp_path / "canonical_session_calendar.delta"
    roll_map_path = tmp_path / "canonical_roll_map.delta"
    for table_path in (canonical_bars_path, calendar_path, roll_map_path):
        write_deltalake(str(table_path), pa.table({"fixture": [1]}))

    fake_spark = _FakeSpark()
    written_roots: list[Path] = []
    native_builder_calls: list[str] = []
    qc_rows = [
        {
            "instrument_id": "FUT_BR",
            "timeframe": "15m",
            "status": "PASS",
            "blocked_reason": None,
        }
    ]
    fake_tables = {
        table_name: _FakeDataFrame(qc_rows if table_name == "continuous_front_qc_report" else [])
        for table_name in CONTINUOUS_FRONT_TABLES
    }

    def _native_builder(**kwargs: object) -> dict[str, _FakeDataFrame]:
        native_builder_calls.append(str(kwargs["dataset_version"]))
        return fake_tables

    def _write_tables(**kwargs: object) -> dict[str, str]:
        output_dir = Path(str(kwargs["output_dir"]))
        written_roots.append(output_dir)
        return {
            table_name: (output_dir / f"{table_name}.delta").as_posix()
            for table_name in CONTINUOUS_FRONT_TABLES
        }

    monkeypatch.setattr(job, "_build_spark_native_tables", _native_builder)
    monkeypatch.setattr(job, "_write_spark_dataframe_tables", _write_tables)
    monkeypatch.setattr(job, "_validate_spark_promoted_contracts", lambda _paths: [])
    monkeypatch.setattr(job, "count_delta_table_rows", lambda _path, **_kwargs: 1)

    report = job.run_continuous_front_spark_job(
        operation="rebuild",
        canonical_bars_path=canonical_bars_path,
        canonical_session_calendar_path=calendar_path,
        canonical_roll_map_path=roll_map_path,
        output_dir=tmp_path / "continuous-front",
        dataset_version="spark-cf-v1",
        run_id="spark-run",
        spark_session_factory=lambda _app_name, _master: fake_spark,
    )

    assert native_builder_calls == ["spark-cf-v1"]
    assert report["status"] == "PASS"
    assert report["spark_profile"]["delta_reader"] == "spark"
    assert report["spark_profile"]["delta_writer"] == "spark"
    assert report["spark_profile"]["causal_roll_engine"] == "spark-native-window-batch"
    assert set(report["stage_timings"]) >= {
        "validate_inputs",
        "source_sidecar_counts",
        "build_spark_native_tables",
        "write_staging_tables",
        "qc",
        "write_output_tables",
        "contract_validation",
        "row_counts",
    }
    assert "calendar_contract_windows" not in str(report["spark_profile"]["sql_plan"])
    assert set(report["spark_profile"]) == {
        "app_name",
        "master",
        "delta_reader",
        "delta_writer",
        "causal_roll_engine",
        "refresh_window_count",
        "sql_plan",
    }
    assert any(path.name == "spark-run" for path in written_roots)
    assert (tmp_path / "continuous-front") in written_roots
    assert str(calendar_path) in fake_spark.read.loaded_paths
    assert str(roll_map_path) in fake_spark.read.loaded_paths
    assert fake_spark.stopped is True
    assert all(frame.persisted and frame.released for frame in fake_tables.values())


def test_continuous_front_releases_cached_plans_after_write_failure(tmp_path, monkeypatch):
    # This test isolates wiring/finally behavior; source admission has separate real-pin guards.
    monkeypatch.setattr(job, "validate_calendar_sources", lambda *_a, **_k: None)
    paths = [tmp_path / f"{name}.delta" for name in ("bars", "calendar", "roll_map")]
    for path in paths:
        write_deltalake(str(path), pa.table({"fixture": [1]}))
    spark = _FakeSpark()
    tables = {name: _FakeDataFrame() for name in CONTINUOUS_FRONT_TABLES}
    monkeypatch.setattr(job, "_build_spark_native_tables", lambda **_: tables)

    def fail_write(**_):
        assert all(frame.persisted for frame in tables.values())
        raise RuntimeError("injected staging failure")

    monkeypatch.setattr(job, "_write_spark_dataframe_tables", fail_write)
    with pytest.raises(RuntimeError, match="injected staging failure"):
        job.run_continuous_front_spark_job(
            operation="rebuild",
            canonical_bars_path=paths[0],
            canonical_session_calendar_path=paths[1],
            canonical_roll_map_path=paths[2],
            output_dir=tmp_path / "output",
            dataset_version="failed-cache",
            spark_session_factory=lambda *_: spark,
        )
    assert all(frame.released for frame in tables.values())
    assert spark.stopped


def test_continuous_front_bars_contract_carries_active_contract_economics() -> None:

    columns = continuous_front_store_contract()["continuous_front_bars"]["columns"]

    assert columns["execution_min_step"] == "double"
    assert columns["execution_fx_rate_to_rub"] == "double"
    assert columns["execution_last_settle_price"] == "double"
    assert columns["execution_step_price_rub"] == "double"
    assert columns["execution_lot_volume"] == "double"
    assert columns["execution_tick_value_currency"] == "double"
    assert columns["execution_margin_required_estimate"] == "double"
    assert columns["execution_margin_buffer_pct"] == "double"
    assert columns["economics_effective_from_ts"] == "timestamp"
    assert columns["economics_model_version"] == "string"


def test_continuous_front_partial_replace_scope_tracks_request_filters() -> None:
    filters = job._continuous_front_replace_filters(  # type: ignore[attr-defined]
        table_name="continuous_front_bars",
        dataset_version="dataset-v1",
        instrument_ids=("FUT_BR",),
        timeframes=("15m",),
        start_ts="2026-05-12T00:00:00Z",
        end_ts="2026-05-12T23:59:59Z",
    )

    condition = job._scoped_delete_condition(filters)  # type: ignore[attr-defined]

    assert condition == (
        "dataset_version = 'dataset-v1' AND instrument_id IN ('FUT_BR') "
        "AND timeframe IN ('15m') AND ts >= '2026-05-12T00:00:00Z' "
        "AND ts <= '2026-05-12T23:59:59Z'"
    )


def test_continuous_front_qc_replace_scope_uses_available_dimensions_only() -> None:
    filters = job._continuous_front_replace_filters(  # type: ignore[attr-defined]
        table_name="continuous_front_qc_report",
        dataset_version="dataset-v1",
        instrument_ids=("FUT_BR",),
        timeframes=("15m",),
        start_ts="2026-05-12T00:00:00Z",
        end_ts="2026-05-12T23:59:59Z",
    )

    condition = job._scoped_delete_condition(filters)  # type: ignore[attr-defined]

    assert condition == (
        "dataset_version = 'dataset-v1' AND instrument_id IN ('FUT_BR') AND timeframe IN ('15m')"
    )
    assert "ts" not in condition


def test_continuous_front_batch_replace_scope_keeps_per_window_time_bounds() -> None:
    refresh_windows = job._normalize_refresh_windows(  # type: ignore[attr-defined]
        (
            {
                "instrument_id": "FUT_BR",
                "timeframe": "15m",
                "start_ts": "2026-05-12T00:00:00Z",
                "end_ts": "2026-05-12T23:59:59Z",
            },
            {
                "instrument_id": "FUT_GOLD",
                "timeframe": "1h",
                "start_ts": "2026-05-13T00:00:00Z",
                "end_ts": "2026-05-13T23:59:59Z",
            },
        )
    )
    filter_groups = job._continuous_front_replace_filter_groups(  # type: ignore[attr-defined]
        table_name="continuous_front_bars",
        dataset_version="dataset-v1",
        instrument_ids=(),
        timeframes=(),
        start_ts=None,
        end_ts=None,
        refresh_windows=refresh_windows,
    )

    condition = job._scoped_delete_disjunction(filter_groups)  # type: ignore[attr-defined]

    assert condition == (
        "(dataset_version = 'dataset-v1' AND instrument_id IN ('FUT_BR') "
        "AND timeframe IN ('15m') AND ts >= '2026-05-12T00:00:00Z' "
        "AND ts <= '2026-05-12T23:59:59Z') OR "
        "(dataset_version = 'dataset-v1' AND instrument_id IN ('FUT_GOLD') "
        "AND timeframe IN ('1h') AND ts >= '2026-05-13T00:00:00Z' "
        "AND ts <= '2026-05-13T23:59:59Z')"
    )


def test_continuous_front_spark_job_rejects_unsupported_policy(
    tmp_path: Path,
) -> None:
    with pytest.raises(RuntimeError, match="does not support"):
        job.run_continuous_front_spark_job(
            operation="rebuild",
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_session_calendar_path=tmp_path / "canonical_session_calendar.delta",
            canonical_roll_map_path=tmp_path / "canonical_roll_map.delta",
            output_dir=tmp_path / "continuous-front",
            dataset_version="spark-cf-v1",
            policy=ContinuousFrontPolicy(switch_timing="same_bar_after_decision"),
            spark_session_factory=lambda _app_name, _master: _FakeSpark(),
        )


def test_continuous_front_spark_job_requires_execution_economics_when_flag_is_set(
    tmp_path: Path,
) -> None:
    with pytest.raises(RuntimeError, match="canonical_contract_economics_path is required"):
        job.run_continuous_front_spark_job(
            operation="rebuild",
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_session_calendar_path=tmp_path / "canonical_session_calendar.delta",
            canonical_roll_map_path=tmp_path / "canonical_roll_map.delta",
            output_dir=tmp_path / "continuous-front",
            dataset_version="spark-cf-v1",
            execution_economics_required=True,
            spark_session_factory=lambda _app_name, _master: _FakeSpark(),
        )


def test_continuous_front_economics_requires_pinned_bar_clock(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="canonical_bar_provenance_path"):
        job.run_continuous_front_spark_job(
            operation="rebuild",
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_session_calendar_path=tmp_path / "canonical_session_calendar.delta",
            canonical_roll_map_path=tmp_path / "canonical_roll_map.delta",
            canonical_contract_economics_path=tmp_path / "canonical_contract_economics.delta",
            output_dir=tmp_path / "out",
            dataset_version="missing-clock",
            execution_economics_required=True,
        )


def test_continuous_front_spark_job_rejects_calendar_expiry_policy_variant(
    tmp_path: Path,
) -> None:
    with pytest.raises(
        RuntimeError, match=r"calendar_expiry_v1\.calendar_roll_offset_trading_days=3"
    ):
        job.run_continuous_front_spark_job(
            operation="rebuild",
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_session_calendar_path=tmp_path / "canonical_session_calendar.delta",
            canonical_roll_map_path=tmp_path / "canonical_roll_map.delta",
            output_dir=tmp_path / "continuous-front",
            dataset_version="spark-cf-v1",
            policy=ContinuousFrontPolicy(calendar_roll_offset_trading_days=3),
            spark_session_factory=lambda _app_name, _master: _FakeSpark(),
        )


def test_margin_requires_a_unique_v8_interval_at_actual_fill(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("pyspark.sql")
    from trading_advisor_3000.spark_jobs import research_bar_views_job as views

    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    spark = job._create_spark_session("execution-margin-timeline", "local[1]")
    try:
        # Absolute micros, intentionally not derived from the reader's clock logic.
        early = dict(
            start_us=1_000_000,
            end_us=2_000_000,
            amount=100.25,
            quality="scenario_no_k",
            source_hash="a" * 64,
        )
        late = dict(
            early,
            start_us=2_000_000,
            end_us=3_000_000,
            amount=150.5,
            quality="official_initial_margin",
        )
        cases = {
            "BR": [early, late],
            "TAIL": [early, dict(late, amount=9000.5)],
            "OVERLAP": [early, early],
            "BAD": [dict(early, amount=-20)],
            "OUTSIDE": [dict(early, start_us=999_999)],
            "REVERSED": [dict(early, end_us=1_000_000)],
            "NONFINITE": [dict(early, amount="Infinity")],
            "NOPACKET": [early],
            "NOCLOSE": [early],
            "KFIELD": [early],
            "BADDATE": [early],
            "BADHASH": [dict(early, source_hash="")],
            "K": [dict(early, quality="calibrated_nearest_rank")],
            "STALE": [early],
            "EMPTY": [],
            "UNBOUNDED": [early],
            "MALFORMED": [],
        }
        ends = {
            "MISSING": None,
            "NOPRECISION": "1970-01-01T00:00:03Z",
            "BADTIME": "1970-02-31T00:00:03.000000Z",
            "OVERRUN": "1970-01-01T00:00:01.999999Z",
            "AFTERPRICE": "1970-01-01T00:00:04.000001Z",
        }
        cases.update(dict.fromkeys(ends, [early]))
        flags = []
        for key, value in cases.items():
            payload = {"margin_timeline": value}
            if end := ends.get(key, "1970-01-01T00:00:03.000000Z"):
                payload["margin_session_end"] = end
            flags.append((key, json.dumps(payload) if key != "MALFORMED" else "not-json"))
        source = spark.sql(f"""
            SELECT key contract_id, CASE key WHEN 'STALE' THEN 'moex_contract_economics_v7'
                ELSE 'moex_contract_economics_v8' END model_version, 'mc' clearing_type,
                timestamp_micros(1000000) effective_from_ts,
                CASE WHEN key <> 'UNBOUNDED' THEN timestamp_micros(4000000) END effective_to_ts,
                1D min_step, 1D fx_rate_to_rub, 1D last_settle_price, 1D step_price_rub,
                1D lot_volume, 1D tick_value_currency, 999D margin_required_estimate,
                0D margin_buffer_pct, flags source_flags_json,
                CASE WHEN key <> 'NOPACKET' THEN to_json(named_struct(
                    'margin_states', repeat('b', 64))) END source_document_hashes_json,
                CASE WHEN key = 'KFIELD' THEN 1.01D END margin_calibration_factor,
                CASE WHEN key = 'BADDATE' THEN DATE '1970-01-02'
                    ELSE DATE '1970-01-01' END effective_session_date
            FROM VALUES {", ".join(f"('{key}', '{raw}')" for key, raw in flags)} AS t(key,flags)
        """)
        monkeypatch.setattr(views, "read_spark_delta", lambda *_: source)
        bars = spark.sql(f"""
            SELECT key contract_id, timeframe, timestamp_micros(fill) bar_end_ts,
                CASE WHEN key <> 'NOCLOSE' THEN timestamp_micros(cap) END session_close_ts,
                DATE '1970-01-01' session_date
            FROM VALUES
                {", ".join(f"('{key}', '15m', 1999999, 3500000)" for key in cases)},
                ('BR', '1m', 2000000, 3500000), ('BR', '4h', 3000000, 3500000),
                ('BR', '1d', 2500000, 1999999), ('BR', '1w', 2500000, 1999999)
                AS t(key,timeframe,fill,cap)
        """)
        result = views._with_execution_economics(
            spark=spark,
            dataframe=bars,
            canonical_contract_economics_path=Path("economics.delta"),
            contract_column="contract_id",
        ).collect()
        got = {(r.contract_id, r.timeframe): r.execution_margin_required_estimate for r in result}
        assert len(got) == len(result) == len(cases) + 4
        assert got["BR", "15m"] == got["TAIL", "15m"] == 100.25
        assert got["BR", "1m"] == got["BR", "1w"] == 150.5
        assert got["BR", "1d"] == 100.25
        assert got["BR", "4h"] is None
        invalid = cases.keys() - {"BR", "TAIL"}
        assert {k: got[k, "15m"] for k in invalid} == dict.fromkeys(invalid)
    finally:
        spark.stop()


def test_current_money_requires_unique_main_clearing_intervals(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("pyspark.sql")
    from py4j.protocol import Py4JJavaError

    from trading_advisor_3000.spark_jobs import research_bar_views_job as views

    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    economics_path = tmp_path / "economics.delta"
    base = {
        **_contract_economics_row(
            contract_id="BRK2", step_price_rub=9.5, margin_required_estimate=1000.0
        ),
        "model_version": MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
        "clearing_type": "mc",
    }
    write_delta_table_rows(
        table_path=economics_path,
        columns=dict(moex_economics_store_contract()["canonical_contract_economics"]["columns"]),
        rows=[
            base,
            {**base, "economics_session_date": "2022-03-21", "min_step": 0.05},
            {**base, "contract_id": "BRM2", "clearing_type": "tc"},
        ],
    )
    spark = job._create_spark_session("money-admission", "local[2]")
    try:

        def resolve(symbol):
            return views._with_execution_economics(
                spark=spark,
                dataframe=spark.sql(f"""
                    SELECT '{symbol}' AS contract_id, '15m' AS timeframe,
                           DATE '2022-03-21' AS session_date,
                           TIMESTAMP '2022-03-21 10:14:59' AS bar_end_ts
                """),
                canonical_contract_economics_path=economics_path,
                contract_column="contract_id",
            ).collect()

        assert resolve("BRM2")[0]["execution_min_step"] is None
        with pytest.raises(Py4JJavaError, match="ambiguous execution economics"):
            resolve("BRK2")
    finally:
        spark.stop()


def test_scheduled_exit_only_marks_the_planned_last_bar(tmp_path: Path, monkeypatch) -> None:
    pytest.importorskip("pyspark.sql")
    from trading_advisor_3000.spark_jobs import research_bar_views_job as views

    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    spark = job._create_spark_session("scheduled-roll-exit-test", "local[2]")
    try:
        # The switch is 24 Sep. No successor bars enter the decision.
        intervals = job.calendar_active_intervals(_synthetic_br_calendar())
        assert intervals[0]["planned_roll_exit_date"] == "2025-09-23"
        assert intervals[-1]["planned_roll_exit_date"] is None
        bars = spark.sql("""
            SELECT id, timeframe, source_interval,
                DATE '2025-09-23' AS planned_roll_exit_date, CAST(day AS DATE) AS session_date,
                CAST(concat(day, ' ', end_time) AS TIMESTAMP) AS bar_end_ts,
                CAST(concat(day, ' 20:50:00') AS TIMESTAMP) AS session_close_ts
            FROM VALUES
                (1, '15m', 1, '2025-09-23', '20:49:59'),
                (2, '15m', 1, '2025-09-22', '20:49:59'),
                (3, '15m', 1, '2025-09-23', '20:44:59'),
                (4, '1h', 60, '2025-09-23', '19:59:59'),
                (5, '4h', 60, '2025-09-23', '19:59:59'),
                (6, '4h', 60, '2025-09-23', '15:59:59'),
                (7, '1d', 1440, '2025-09-23', '20:59:59'),
                (8, '1d', 1440, '2025-09-23', '17:59:59'),
                (9, '4h', 1, '2025-09-23', '19:59:59')
            AS t(id, timeframe, source_interval, day, end_time)
        """)
        exits = bars.where(views._scheduled_roll_exit(bars)).select("id").collect()
        assert {r.id for r in exits} == {1, 4, 5, 7}
    finally:
        spark.stop()


def test_spark_native_adjustment_uses_backward_current_anchor(
    tmp_path: Path,
    monkeypatch,
) -> None:
    pytest.importorskip("pyspark.sql")
    monkeypatch.setenv("HADOOP_HOME", (Path.cwd() / ".tmp" / "hadoop-winutils").as_posix())
    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    spark = job._create_spark_session(  # type: ignore[attr-defined]
        "ta3000-continuous-front-current-anchor-test",
        "local[2]",
    )
    try:
        bars = spark.sql(
            """
            SELECT
              contract_id,
              instrument_id,
              timeframe,
              CAST(ts AS TIMESTAMP) AS ts,
              CAST(open_price AS DOUBLE) AS open,
              CAST(high_price AS DOUBLE) AS high,
              CAST(low_price AS DOUBLE) AS low,
              CAST(close_price AS DOUBLE) AS close,
              CAST(volume AS BIGINT) AS volume,
              CAST(open_interest AS BIGINT) AS open_interest
            FROM VALUES
              ('BRK2@MOEX', 'BR', '15m', '2022-03-21 10:00:00', 99.0, 101.0, 98.0, 100.0, 1000, 300),
              ('BRM2@MOEX', 'BR', '15m', '2022-03-21 10:00:00', 109.0, 111.0, 108.0, 110.0, 1000, 100),
              ('BRK2@MOEX', 'BR', '15m', '2022-03-21 10:15:00', 100.0, 102.0, 99.0, 101.0, 1000, 120),
              ('BRM2@MOEX', 'BR', '15m', '2022-03-21 10:15:00', 110.0, 112.0, 109.0, 111.0, 1000, 420),
              ('BRK2@MOEX', 'BR', '15m', '2022-03-21 10:30:00', 101.0, 103.0, 100.0, 102.0, 1000, 100),
              ('BRM2@MOEX', 'BR', '15m', '2022-03-21 10:30:00', 111.0, 113.0, 110.0, 112.0, 1000, 430),
              ('BRM2@MOEX', 'BR', '15m', '2022-03-21 10:45:00', 112.0, 114.0, 111.0, 113.0, 1000, 440)
            AS t(
              contract_id,
              instrument_id,
              timeframe,
              ts,
              open_price,
              high_price,
              low_price,
              close_price,
              volume,
              open_interest
            )
            """
        )
        monkeypatch.setattr(job, "_load_filtered_bars", lambda **_kwargs: bars)
        provenance_path = tmp_path / "canonical_bar_provenance.delta"
        calendar_path = tmp_path / "canonical_session_calendar.delta"
        bars.selectExpr(
            "contract_id",
            "instrument_id",
            "timeframe",
            "ts",
            "ts AS bar_start_ts",
            "ts + INTERVAL 899 SECONDS AS bar_end_ts",
            "'core' AS session_interval_id",
            "1 AS source_interval",
        ).write.format("delta").save(str(provenance_path))
        spark.sql("""
            SELECT 'BR' AS instrument_id, '15m' AS timeframe, DATE '2022-03-21' AS session_date,
            TIMESTAMP '2022-03-21 06:50:00' AS session_open_ts, 'regular' AS session_class,
            TIMESTAMP '2022-03-21 20:50:00' AS session_close_ts
        """).write.format("delta").save(str(calendar_path))
        economics_path = tmp_path / "canonical_contract_economics.delta"
        write_delta_table_rows(
            table_path=economics_path,
            columns=dict(
                moex_economics_store_contract()["canonical_contract_economics"]["columns"]
            ),
            rows=[
                _contract_economics_row(
                    contract_id="BRK2",
                    step_price_rub=9.5,
                    margin_required_estimate=21_000.0,
                ),
                {
                    **_contract_economics_row(
                        contract_id="BRM2",
                        step_price_rub=10.25,
                        margin_required_estimate=23_500.0,
                    ),
                    "min_step": 0.05,
                    "fx_rate_to_rub": 102.5,
                    "last_settle_price": 109.0,
                },
            ],
        )

        tables = job._build_spark_native_tables(  # type: ignore[attr-defined]
            spark=spark,
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_bar_provenance_path=provenance_path,
            canonical_session_calendar_path=calendar_path,
            canonical_contract_economics_path=economics_path,
            dataset_version="spark-current-anchor-v1",
            policy=ContinuousFrontPolicy(
                roll_policy_version="front_liquidity_oi_v1",
                roll_policy_mode="liquidity_oi_v1",
                primary_metric="open_interest",
                secondary_metric="volume",
                confirmation_bars=1,
                switch_timing="next_tradable_bar_after_decision_watermark",
                tie_breaker="higher_open_interest_then_volume_then_contract_id",
                reference_price_policy="decision_bar_close",
            ),
            run_id="spark-current-anchor",
            instrument_ids=(),
            timeframes=("15m",),
            start_ts=None,
            end_ts=None,
        )

        front = [
            row.asDict(recursive=True)
            for row in tables["continuous_front_bars"].orderBy("ts").toLocalIterator()
        ]
        event = next(tables["continuous_front_roll_events"].toLocalIterator()).asDict(
            recursive=True
        )
        ladder = next(tables["continuous_front_adjustment_ladder"].toLocalIterator()).asDict(
            recursive=True
        )

        assert [row["active_contract_id"] for row in front] == [
            "BRK2@MOEX",
            "BRK2@MOEX",
            "BRM2@MOEX",
            "BRM2@MOEX",
        ]
        assert [row["continuous_close"] for row in front] == pytest.approx(
            [100.0, 101.0, 112.0, 113.0]
        )
        assert [row["native_close"] for row in front] == pytest.approx([100.0, 101.0, 112.0, 113.0])
        assert [row["execution_min_step"] for row in front] == [0.01, 0.01, 0.05, 0.05]
        assert [row["execution_fx_rate_to_rub"] for row in front] == [95, 95, 102.5, 102.5]
        assert [row["execution_last_settle_price"] for row in front] == [100, 100, 109, 109]
        assert [row["execution_step_price_rub"] for row in front] == pytest.approx(
            [9.5, 9.5, 10.25, 10.25]
        )
        assert [row["execution_margin_required_estimate"] for row in front] == pytest.approx(
            [21_000.0, 21_000.0, 23_500.0, 23_500.0]
        )
        assert [row["cumulative_additive_offset"] for row in front] == pytest.approx(
            [0.0, 0.0, 0.0, 0.0]
        )
        assert event["old_reference_price"] == pytest.approx(101.0)
        assert event["new_reference_price"] == pytest.approx(111.0)
        assert event["additive_gap"] == pytest.approx(10.0)
        assert ladder["cumulative_offset_before"] == pytest.approx(10.0)
        assert ladder["cumulative_offset_after"] == pytest.approx(0.0)

        from pyspark.sql import functions as F

        from trading_advisor_3000.spark_jobs import research_bar_views_job as views

        # A stale CF cache is never a substitute for the pinned canonical timeline.
        stale = tmp_path / "front.delta"
        tables["continuous_front_bars"].withColumn(
            "execution_margin_required_estimate", F.lit(999.0)
        ).write.format("delta").save(str(stale))
        monkeypatch.setattr(views, "_with_bar_usage_contract", lambda **kw: kw["dataframe"])

        def pit_margins(path):
            pit = views._pit_active_front_bar_views(
                spark=spark,
                continuous_front_bars_path=stale,
                canonical_bar_provenance_path=provenance_path,
                canonical_session_intervals_path=tmp_path / "intervals.delta",
                canonical_session_calendar_path=calendar_path,
                canonical_contract_economics_path=path,
                canonical_bars_path=tmp_path / "canonical_bars.delta",
                dataset_version="spark-current-anchor-v1",
                instrument_ids=(),
                timeframes=("15m",),
                start_ts=None,
                end_ts=None,
                warmup_bars=0,
            )
            return [r.execution_margin_required_estimate for r in pit.orderBy("ts").collect()]

        assert pit_margins(economics_path) == [21_000.0, 21_000.0, 23_500.0, 23_500.0]
        assert pit_margins(None) == [None] * 4

        # A narrow correction window must retain the causal prefix and also
        # refresh later rows whose roll state depends on that correction.
        mixed_bars = bars.unionByName(
            bars.withColumn("instrument_id", F.lit("RI")).withColumn("timeframe", F.lit("1h"))
        ).unionByName(
            bars.withColumn("timeframe", F.lit("1h")).withColumn("volume", F.lit(-1).cast("long"))
        )
        monkeypatch.setattr(
            job,
            "_load_filtered_bars",
            lambda **kwargs: job._filter_to_refresh_windows(
                mixed_bars, kwargs.get("refresh_windows", ())
            ),
        )
        scoped = job._build_spark_native_tables(
            spark=spark,
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            canonical_bar_provenance_path=provenance_path,
            canonical_session_calendar_path=calendar_path,
            canonical_contract_economics_path=economics_path,
            dataset_version="spark-current-anchor-v1",
            policy=ContinuousFrontPolicy(
                roll_policy_version="front_liquidity_oi_v1",
                roll_policy_mode="liquidity_oi_v1",
                primary_metric="open_interest",
                secondary_metric="volume",
                confirmation_bars=1,
                switch_timing="next_tradable_bar_after_decision_watermark",
                tie_breaker="higher_open_interest_then_volume_then_contract_id",
                reference_price_policy="decision_bar_close",
            ),
            run_id="spark-current-anchor",
            instrument_ids=(),
            timeframes=("15m",),
            start_ts=None,
            end_ts=None,
            refresh_windows=(
                job.ContinuousFrontRefreshWindow(
                    "BR",
                    "15m",
                    "2022-03-21T10:30:00Z",
                    "2022-03-21T10:30:00Z",
                ),
                job.ContinuousFrontRefreshWindow(
                    "RI", "1h", "2022-03-21T10:30:00Z", "2022-03-21T10:30:00Z"
                ),
            ),
        )
        actual = [
            row.asDict()
            for row in scoped["continuous_front_bars"]
            .where("instrument_id = 'BR'")
            .orderBy("ts")
            .collect()
        ]
        state_columns = (
            "ts",
            "active_contract_id",
            "previous_contract_id",
            "roll_epoch",
            "roll_event_id",
            "bars_since_roll",
            "native_close",
        )
        assert [{key: row[key] for key in state_columns} for row in actual] == [
            {key: row[key] for key in state_columns} for row in front[2:]
        ]
        qc = scoped["continuous_front_qc_report"].collect()
        assert {(row.instrument_id, row.timeframe) for row in qc} == {("BR", "15m"), ("RI", "1h")}
        assert all(row.status == "PASS" for row in qc)
    finally:
        spark.stop()


def test_calendar_expiry_spark_policy_uses_unbounded_contract_windows_for_partial_refresh(
    tmp_path: Path,
    monkeypatch,
) -> None:
    pytest.importorskip("pyspark.sql")
    monkeypatch.setenv("HADOOP_HOME", (Path.cwd() / ".tmp" / "hadoop-winutils").as_posix())
    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    spark = job._create_spark_session(  # type: ignore[attr-defined]
        "ta3000-continuous-front-calendar-partial-refresh-test",
        "local[2]",
    )
    try:
        full_bars = spark.sql(
            """
            SELECT
              contract_id,
              instrument_id,
              timeframe,
              CAST(ts AS TIMESTAMP) AS ts,
              CAST(open_price AS DOUBLE) AS open,
              CAST(high_price AS DOUBLE) AS high,
              CAST(low_price AS DOUBLE) AS low,
              CAST(close_price AS DOUBLE) AS close,
              CAST(volume AS BIGINT) AS volume,
              CAST(open_interest AS BIGINT) AS open_interest
            FROM VALUES
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-23 06:00:00', 99.0, 101.0, 98.0, 100.0, 100, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 100.0, 102.0, 99.0, 101.0, 100, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 110.0, 112.0, 109.0, 111.0, 600, 0),
              ('BRX5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 210.0, 212.0, 209.0, 211.0, 800, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 101.0, 103.0, 100.0, 102.0, 100, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 111.0, 113.0, 110.0, 112.0, 650, 0),
              ('BRX5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 211.0, 213.0, 210.0, 212.0, 850, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-26 06:00:00', 102.0, 104.0, 101.0, 103.0, 100, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-26 06:00:00', 112.0, 114.0, 111.0, 113.0, 700, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-10-01 06:00:00', 113.0, 115.0, 112.0, 114.0, 710, 0)
            AS t(
              contract_id,
              instrument_id,
              timeframe,
              ts,
              open_price,
              high_price,
              low_price,
              close_price,
              volume,
              open_interest
            )
            """
        )
        partial_bars = full_bars.where(
            "ts >= TIMESTAMP '2025-09-25 00:00:00' AND ts <= TIMESTAMP '2025-09-26 23:59:59'"
        )

        def _load_bars(**kwargs):
            if kwargs.get("start_ts") is None and kwargs.get("end_ts") is None:
                return full_bars
            return partial_bars

        monkeypatch.setattr(job, "_load_filtered_bars", _load_bars)

        tables = job._build_spark_native_tables(  # type: ignore[attr-defined]
            spark=spark,
            calendar_roll_schedule=_synthetic_br_calendar(),
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            dataset_version="spark-calendar-partial-v1",
            policy=ContinuousFrontPolicy(calendar_roll_offset_trading_days=2),
            run_id="spark-calendar-partial",
            instrument_ids=(),
            timeframes=("15m",),
            start_ts="2025-09-25T00:00:00Z",
            end_ts="2025-09-26T23:59:59Z",
        )

        front = [
            row.asDict(recursive=True)
            for row in tables["continuous_front_bars"].orderBy("ts").toLocalIterator()
        ]

        assert [row["active_contract_id"] for row in front] == ["BRV5@MOEX", "BRV5@MOEX"]
        assert [row["native_close"] for row in front] == pytest.approx([112.0, 113.0])
    finally:
        spark.stop()


def test_calendar_expiry_spark_policy_uses_active_contract_session_bars(
    tmp_path: Path,
    monkeypatch,
) -> None:
    pytest.importorskip("pyspark.sql")
    monkeypatch.setenv("HADOOP_HOME", (Path.cwd() / ".tmp" / "hadoop-winutils").as_posix())
    monkeypatch.setenv("TA3000_SPARK_RUNTIME_ROOT", (tmp_path / "spark-runtime").as_posix())
    spark = job._create_spark_session(  # type: ignore[attr-defined]
        "ta3000-continuous-front-calendar-session-test",
        "local[2]",
    )
    try:
        bars = spark.sql(
            """
            SELECT
              contract_id,
              instrument_id,
              timeframe,
              CAST(ts AS TIMESTAMP) AS ts,
              CAST(open_price AS DOUBLE) AS open,
              CAST(high_price AS DOUBLE) AS high,
              CAST(low_price AS DOUBLE) AS low,
              CAST(close_price AS DOUBLE) AS close,
              CAST(volume AS BIGINT) AS volume,
              CAST(open_interest AS BIGINT) AS open_interest
            FROM VALUES
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-23 06:00:00', 99.0, 101.0, 98.0, 100.0, 100, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-24 05:45:00', 100.0, 102.0, 99.0, 101.0, 15, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 101.0, 103.0, 100.0, 102.0, 20, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 110.0, 112.0, 109.0, 111.0, 600, 0),
              ('BRX5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:00:00', 210.0, 212.0, 209.0, 211.0, 800, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:15:00', 111.0, 113.0, 110.0, 112.0, 650, 0),
              ('BRX5@MOEX', 'FUT_BR', '15m', '2025-09-24 06:15:00', 211.0, 213.0, 210.0, 212.0, 850, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 102.0, 104.0, 101.0, 103.0, 30, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 112.0, 114.0, 111.0, 113.0, 700, 0),
              ('BRX5@MOEX', 'FUT_BR', '15m', '2025-09-25 06:00:00', 212.0, 214.0, 211.0, 213.0, 900, 0),
              ('BRU5@MOEX', 'FUT_BR', '15m', '2025-09-26 06:00:00', 103.0, 105.0, 102.0, 104.0, 25, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-09-26 06:00:00', 113.0, 115.0, 112.0, 114.0, 750, 0),
              ('BRV5@MOEX', 'FUT_BR', '15m', '2025-10-01 06:00:00', 114.0, 116.0, 113.0, 115.0, 760, 0)
            AS t(
              contract_id,
              instrument_id,
              timeframe,
              ts,
              open_price,
              high_price,
              low_price,
              close_price,
              volume,
              open_interest
            )
            """
        )
        monkeypatch.setattr(job, "_load_filtered_bars", lambda **_kwargs: bars)

        tables = job._build_spark_native_tables(  # type: ignore[attr-defined]
            spark=spark,
            calendar_roll_schedule=_synthetic_br_calendar(),
            canonical_bars_path=tmp_path / "canonical_bars.delta",
            dataset_version="spark-calendar-session-v1",
            policy=ContinuousFrontPolicy(
                roll_policy_version="front_calendar_expiry_t2_session_0900_2350_v1",
                roll_policy_mode="calendar_expiry_v1",
                primary_metric="volume",
                secondary_metric="open_interest",
                switch_timing="first_active_bar_on_or_after_roll_session",
                tie_breaker="maturity_order_then_contract_id",
                reference_price_policy="last_old_active_close_to_first_new_active_close",
                calendar_roll_offset_trading_days=2,
            ),
            run_id="spark-calendar-session",
            instrument_ids=(),
            timeframes=("15m",),
            start_ts=None,
            end_ts=None,
        )

        front = [
            row.asDict(recursive=True)
            for row in tables["continuous_front_bars"].orderBy("ts").toLocalIterator()
        ]
        events = [
            row.asDict(recursive=True)
            for row in tables["continuous_front_roll_events"]
            .orderBy("effective_ts")
            .toLocalIterator()
        ]
        qc = next(tables["continuous_front_qc_report"].toLocalIterator()).asDict(recursive=True)

        assert [row["active_contract_id"] for row in front] == [
            "BRU5@MOEX",
            "BRV5@MOEX",
            "BRV5@MOEX",
            "BRV5@MOEX",
            "BRV5@MOEX",
            "BRV5@MOEX",
        ]
        assert [row["native_close"] for row in front] == pytest.approx(
            [100.0, 111.0, 112.0, 113.0, 114.0, 115.0]
        )
        assert len({(row["timeframe"], row["ts"]) for row in front}) == len(front)
        assert all(str(row["ts"]) != "2025-09-24 05:45:00" for row in front)
        assert len(events) == 1
        assert events[0]["old_contract_id"] == "BRU5@MOEX"
        assert events[0]["new_contract_id"] == "BRV5@MOEX"
        assert events[0]["old_reference_price"] == pytest.approx(100.0)
        assert events[0]["new_reference_price"] == pytest.approx(111.0)
        assert events[0]["additive_gap"] == pytest.approx(11.0)
        assert qc["status"] == "PASS"
        assert qc["missing_active_bar_count"] == 0
        assert qc["missing_reference_price_count"] == 0
    finally:
        spark.stop()


def test_calendar_t2_uses_sourced_last_trade_calendar_not_observed_tail():
    """Literal source-date oracle: last trade17, planned14..17, T-2=15."""
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("calendar-source-regression")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        bars = spark.sql("""SELECT 'SBRF' instrument_id, '1d' timeframe, contract_id, CAST(label AS TIMESTAMP) ts FROM VALUES
            ('SRU6','2026-09-14 09:00:00'),('SRZ6','2026-09-14 09:00:00'),
            ('SRU6','2026-09-15 09:00:00'),('SRZ6','2026-09-15 09:00:00') AS t(contract_id,label)""")

        fixture = Path(__file__).parents[1] / "fixtures/contracts/native_cf_inputs.v1.json"
        schedule = json.loads(fixture.read_text(encoding="utf-8"))["calendar_roll_schedule"]
        schedule["groups"][0]["group_key"] = "SBRF"
        for component in schedule["groups"][0]["components"]:
            component["component_key"] = component["source_symbol"]
        policy = ContinuousFrontPolicy()
        actual = [
            r.active_contract_id
            for r in job._active_timeline(bars=bars, policy=policy, calendar_roll_schedule=schedule)
            .orderBy("ts")
            .collect()
        ]
        assert actual == ["SRU6", "SRZ6"]
    finally:
        spark.stop()
