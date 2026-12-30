import hashlib
import json
from datetime import datetime, timezone

import duckdb
import pytest

from trading_advisor_3000.product_plane.research.market import Market


def test_market_requires_unambiguous_duckdb_selection(tmp_path):
    root = tmp_path / "market"
    root.mkdir()
    selector = root / "storage-selection.json"
    for engine in ('"other"', '"other","engine":"duckdb"'):
        selector.write_text(
            '{"schema":"market_storage_selection.v1","engine":'
            + engine
            + ',"revision":20,"binding_sha256":"'
            + "0" * 64
            + '"}'
        )
        with pytest.raises(ValueError):
            with Market(tmp_path):
                pytest.fail("invalid selector admitted")
    assert list(root.iterdir()) == [selector]


def test_market_refuses_replaced_publication_and_pending_writes(tmp_path):
    reader = Market(tmp_path)
    reader.root.mkdir()
    selector = reader.root / "storage-selection.json"
    selector.write_text('{"revision":20}')
    reader._read(selector)
    reader.check_current()
    journal = reader.root / "market-transaction.json"
    journal.write_text("{}")
    with pytest.raises(ValueError, match="publication in progress"):
        reader.check_current()
    journal.replace(selector)
    with pytest.raises(ValueError, match="publication changed"):
        reader.check_current()


def test_market_rejects_replaced_binding_before_catalog_open(tmp_path):
    root = tmp_path / "market"
    bindings = root / "bindings"
    bindings.mkdir(parents=True)
    key = hashlib.sha256(b'{"engine":"duckdb"}').hexdigest()
    (root / "storage-selection.json").write_text(
        json.dumps(
            {
                "schema": "market_storage_selection.v1",
                "engine": "duckdb",
                "revision": 20,
                "binding_sha256": key,
            }
        )
    )
    (bindings / f"{key}.json").write_text('{"engine":"duckdb","revision":19}')
    with pytest.raises(ValueError, match="file hash mismatch"):
        with Market(tmp_path):
            pytest.fail("changed binding admitted")


def test_settlements_fill_only_gap_for_pinned_contract(tmp_path):
    market = Market(tmp_path)
    market.pin = "historical-go-v1-" + "0" * 64
    with duckdb.connect() as db:
        market.db = db
        db.execute("SET TimeZone='UTC'")
        db.execute("ATTACH ':memory:' AS money")
        db.execute("""
            CREATE TABLE money.economics AS
            SELECT 'FUT_BR' instrument_id, contract_id, ts AS effective_from_ts,
                   ts + INTERVAL 1 DAY AS effective_to_ts, day(ts) AS last_settle_price,
                   1 AS min_step, 1 AS lot_volume, 1 AS step_price_rub,
                   'RUB' AS tick_value_currency, 1 AS fx_rate_to_rub,
                   42 AS margin_required_estimate, 0 AS margin_buffer_pct,
                   'historical_rms' AS model_quality
            FROM (VALUES ('BRZ6'), ('BRF7')) AS c(contract_id)
            CROSS JOIN range(TIMESTAMPTZ '2026-12-01 00:00:00+00',
                             TIMESTAMPTZ '2026-12-05 00:00:00+00', INTERVAL 1 DAY) AS x(ts)
            ORDER BY ts DESC
        """)
        prior = dict(
            instrument_id="FUT_BR",
            contract_id="BRZ6@MOEX",
            economics_effective_from_ts=datetime(2026, 12, 1, tzinfo=timezone.utc),
            economics_effective_to_ts=datetime(2026, 12, 2, tzinfo=timezone.utc),
        )
        row = dict(prior, economics_effective_from_ts=datetime(2026, 12, 4, tzinfo=timezone.utc))
        events = list(market.settlements(prior, row, market.pin))
        assert [x["execution_last_settle_price"] for x in events[:-1]] == [2, 3]
        assert events[0]["economics_model_version"] == market.pin
        assert events[-1] is row
        assert list(market.settlements(prior, prior, market.pin)) == [prior]
        with pytest.raises(ValueError, match="settlement"):
            list(market.settlements(prior, row, "different"))
        with pytest.raises(ValueError, match="settlement"):
            list(market.settlements(prior, dict(row, contract_id="BRF7@MOEX"), market.pin))
