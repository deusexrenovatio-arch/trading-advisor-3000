"""Use real in-memory DuckDB relations for strategy campaign admission."""

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.market import Market
from trading_advisor_3000.product_plane.research.strategy_admission import admit


@pytest.fixture
def market(tmp_path):
    reader = Market(tmp_path)
    reader.pin = "historical-go-v1-" + "0" * 64
    reader.identity = dict(engine="duckdb", historical_money_version=reader.pin)
    with duckdb.connect() as db:
        reader.db = db
        db.execute("""
            CREATE TABLE research_datasets AS
            SELECT 'version' AS dataset_version, 'pit_active_front' AS contour_id,
                   'continuous_front' AS series_mode, '15m' AS base_timeframe,
                   'fut' AS universe_id, 'futures' AS dataset_name, 300 AS warmup_bars,
                   NULL AS start_ts, NULL AS end_ts, 'full' AS split_method,
                   '["15m","1h"]' AS timeframes_json,
                   '{"roll":"calendar"}' AS continuous_front_policy;
            CREATE TABLE research_instrument_tree AS
            SELECT dataset_version, contour_id, instrument_id FROM research_datasets
            CROSS JOIN (VALUES ('FUT_BR'), ('FUT_NG')) AS t(instrument_id);
            CREATE TABLE research_bar_views AS
            SELECT t.*, timeframe, 1 AS ts, instrument_id || 'Z6' AS contract_id,
                   'continuous_front' AS series_mode
            FROM research_instrument_tree t CROSS JOIN (VALUES ('15m'), ('1h')) AS f(timeframe);
            CREATE TABLE research_indicator_frames AS
            SELECT *, 'v1' AS indicator_set_version, 'core' AS profile_version
            FROM research_bar_views;
            CREATE TABLE research_derived_indicator_frames AS
            SELECT *, 'core' AS source_indicator_profile_version,
                   'v2' AS derived_indicator_set_version
            FROM research_indicator_frames;
            CREATE TABLE continuous_front_bars AS FROM research_bar_views;
            CREATE TABLE continuous_front_roll_events AS FROM research_bar_views LIMIT 0;
            CREATE TABLE continuous_front_adjustment_ladder AS FROM research_bar_views LIMIT 0;
            CREATE TABLE continuous_front_qc_report AS
            SELECT *, 'PASS' AS status FROM research_bar_views;
        """)
        yield reader


@pytest.fixture
def config():
    return {
        "target_stage": "backtest",
        "execution": {"force_rematerialize": False},
        "backtest": {"series_batch_size": 1, "backtest_timeframe": "15m"},
        "dataset": {
            "dataset_version": "version",
            "dataset_name": "futures",
            "timeframes": ["1h", "15m"],
            "instrument_ids": ["FUT_BR"],
            "contract_ids": [],
            "continuous_front_policy": {"roll": "calendar"},
            "series_mode": "continuous_front",
            "base_timeframe": "15m",
            "universe_id": "fut",
            "warmup_bars": 300,
            "start_ts": None,
            "end_ts": None,
            "split_method": "full",
        },
        "profiles": {
            "indicator_set_version": "v1",
            "indicator_profile_version": "core",
            "derived_indicator_set_version": "v2",
            "derived_indicator_profile_version": "core",
        },
    }


def test_scoped_admission_counts_entire_publication(market, config):
    market.db.execute("UPDATE research_indicator_frames SET ts=7 WHERE instrument_id='FUT_NG'")
    assert admit(market, config) == {
        "research_datasets": 1,
        "research_instrument_tree": 2,
        "research_bar_views": 4,
        "research_indicator_frames": 4,
        "research_derived_indicator_frames": 4,
        "continuous_front_bars": 4,
        "continuous_front_roll_events": 0,
        "continuous_front_adjustment_ladder": 0,
        "continuous_front_qc_report": 4,
    }
    # The next operation is the relational API used by the strategy input loader.
    assert market.db.sql("SELECT count(*) FROM research_datasets").fetchall() == [(1,)]
    config["dataset"]["instrument_ids"] = []
    with pytest.raises(ValueError, match="coverage"):
        admit(market, config)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("dataset_version", "missing"),
        ("start_ts", "2020-01-01"),
        ("split_method", "holdout"),
        ("warmup_bars", 30),
        ("instrument_ids", ["FUT_BR", "FUT_OTHER"]),
        ("timeframes", ["1d"]),
        ("continuous_front_policy", {}),
        ("series_mode", "contract"),
        ("contract_ids", ["BRZ6"]),
        ("calendar_roll_schedule", {"FUT_BR": "changed"}),
    ],
)
def test_incompatible_inputs_are_not_reused(market, config, key, value):
    config["dataset"][key] = value
    with pytest.raises(ValueError):
        admit(market, config)


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("DROP TABLE continuous_front_adjustment_ladder", "unbound"),
        ("UPDATE research_derived_indicator_frames SET profile_version=NULL", "profile"),
        ("UPDATE research_instrument_tree SET contour_id='other'", "instrument"),
        ("DELETE FROM research_indicator_frames WHERE timeframe='1h'", "coverage"),
        ("UPDATE research_bar_views SET ts=9", "coverage"),
        ("UPDATE research_derived_indicator_frames SET contract_id='wrong'", "coverage"),
        ("INSERT INTO research_bar_views FROM research_bar_views", "coverage"),
        ("INSERT INTO research_instrument_tree FROM research_instrument_tree", "instrument"),
        ("INSERT INTO research_datasets FROM research_datasets", "dataset"),
    ],
)
def test_unbound_or_misaligned_inputs(market, config, mutation, message):
    market.db.execute(mutation)
    with pytest.raises(ValueError, match=message):
        admit(market, config)


def test_neither_refresh_nor_projection(market, config):
    config["execution"]["force_rematerialize"] = True
    with pytest.raises(ValueError, match="reuse-only"):
        admit(market, config)
    config["execution"]["force_rematerialize"] = False
    config["target_stage"] = "projection"
    with pytest.raises(ValueError, match="reuse-only"):
        admit(market, config)


@pytest.mark.parametrize("instruments", [[], ["FUT_BR", "FUT_NG"]])
def test_campaign_isolates_instrument_clocks_before_admission(market, config, instruments):
    config["dataset"]["instrument_ids"] = instruments
    config["backtest"]["series_batch_size"] = 4
    with pytest.raises(ValueError, match="execution clock"):
        admit(market, config)
    config["backtest"]["series_batch_size"] = 1
    assert len(admit(market, config)) == 9


def test_pin_and_scope_cannot_drift(market, config):
    config["profiles"]["indicator_profile_version"] = "other"
    with pytest.raises(ValueError, match="profile"):
        admit(market, config)
    config["profiles"]["indicator_profile_version"] = "core"
    market.pin = "different"
    with pytest.raises(ValueError, match="publication"):
        admit(market, config)
