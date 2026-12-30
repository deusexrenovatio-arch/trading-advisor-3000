from dataclasses import replace

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.io import (
    ResearchFrameCache,
    ResearchSliceRequest,
    load_backtest_frames,
)
from trading_advisor_3000.product_plane.research.market import Market

SLICE = ResearchSliceRequest(
    dataset_version="ds",
    contour_id="pit_active_front",
    indicator_set_version="iv",
    derived_indicator_set_version="dv",
    timeframe="15m",
    instrument_ids=("FUT_BR",),
    price_columns=("close",),
    indicator_columns=("rsi_14",),
    derived_columns=("distance_to_session_vwap",),
)


@pytest.fixture
def market(tmp_path):
    source = Market(tmp_path)
    source.identity = {"revision": 20}
    source.pin = "historical-go-v1-" + "0" * 64
    with duckdb.connect() as db:
        source.db = db
        db.execute("""
            CREATE TABLE research_datasets AS
            SELECT 'ds' dataset_version, 'pit_active_front' contour_id,
                   'continuous_front' series_mode;
            CREATE TABLE research_bar_views AS
            SELECT d.*, i bar_index, x instrument_id, x || '-cf' series_id,
                   '15m' timeframe, TIMESTAMPTZ '2026-03-16 07:00:00+00' + i * INTERVAL '15m' ts,
                   IF(i < 2, 'F1', 'F2') contract_id, IF(i = 0, 'warmup', 'analysis') slice_role,
                   i + 100 close, i + 120 native_close, native_close::VARCHAR execution_close,
                   10 volume, i = 1 execution_roll_exit, '0.01' execution_min_step,
                   '0.2' execution_step_price_rub, 2000 execution_margin_required_estimate,
                   ts + INTERVAL '1 day' economics_effective_to_ts
            FROM research_datasets d, range(4) t(i), (VALUES ('FUT_BR'), ('FUT_X')) k(x)
            ORDER BY i DESC;
            CREATE TABLE research_indicator_frames AS
            SELECT b.*, 'iv' indicator_set_version, 42 rsi_14, 33 ema_10 FROM research_bar_views b;
            CREATE TABLE research_derived_indicator_frames AS
            SELECT i.*, 'dv' derived_indicator_set_version, 0.25 distance_to_session_vwap
            FROM research_indicator_frames i;
        """)
        yield source


def test_front_roll_and_money_stay_in_execution_frame(market):
    (series,), _, hit = load_backtest_frames(market=market, request=SLICE)
    assert not hit and series.series_mode == "continuous_front"
    signal, execution = series.signal_frame, series.execution_frame
    assert signal.close.tolist() == [101, 102, 103]
    assert signal.rsi_14.tolist() == [42] * 3
    assert signal.distance_to_session_vwap.tolist() == [0.25] * 3
    assert not {"ema_10", "volume"}.intersection(signal)
    assert not any(name.startswith(("execution_", "economics_")) for name in signal)
    assert execution.close.tolist() == [121, 122, 123]
    assert execution.execution_roll_exit.tolist() == [True, False, False]
    assert execution.execution_min_step.tolist() == [0.01] * 3
    assert execution.volume.tolist() == [10] * 3


def test_native_contracts_remain_separate(market):
    market.db.execute("""
        UPDATE research_datasets SET series_mode='contract', contour_id='native_tradable';
        UPDATE research_bar_views SET series_mode='contract', contour_id='native_tradable',
            series_id=contract_id, native_close=close, execution_close=close;
    """)
    native = replace(SLICE, contour_id="native_tradable", indicator_columns=(), derived_columns=())
    frames, _, _ = load_backtest_frames(market=market, request=native)
    assert [(s.contract_id, s.frame.close.tolist()) for s in frames] == [
        ("F1", [101]),
        ("F2", [102, 103]),
    ]


def test_filters_and_publication_are_part_of_cache_identity(market):
    cache = ResearchFrameCache()

    def read(**filters):
        return load_backtest_frames(market=market, request=replace(SLICE, **filters), cache=cache)

    _, key, hit = read()
    assert not hit
    assert read()[1:] == (key, True)
    market.identity["revision"] += 1
    assert read()[1] != key
    market.pin = "historical-go-v1-" + "1" * 64
    assert read()[2] is False
    assert read(instrument_ids=("FUT_BR' OR 1=1 --",))[0] == ()
    frames, _, hit = read(instrument_ids=("FUT_BR", "FUT_X"), analysis_only=False)
    assert not hit and [len(s.frame) for s in frames] == [4, 4]


@pytest.mark.parametrize(
    "table",
    ["research_bar_views", "research_indicator_frames", "research_derived_indicator_frames"],
)
def test_duplicate_time_keys_rejected_before_merging(market, table):
    market.db.execute(f"INSERT INTO {table} SELECT * FROM {table} WHERE bar_index = 1")
    with pytest.raises(ValueError, match=f"{table} violates unique"):
        load_backtest_frames(market=market, request=SLICE)


def test_ambiguous_series_mode_cannot_default_to_contract_prices(market):
    market.db.execute("INSERT INTO research_datasets VALUES ('ds', 'pit_active_front', 'contract')")
    with pytest.raises(ValueError, match="ambiguous series mode"):
        load_backtest_frames(market=market, request=SLICE)
