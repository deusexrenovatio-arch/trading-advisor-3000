"""Calculator and Review have a single pinned, non-trading lookup."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest


def test_analysis_clock_and_signal_separation(monkeypatch):
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[3] / "deployment/duckdb-production")
    )
    from weekend_context import SeriesRef, WeekendContext

    start = datetime(2026, 12, 12, 7, tzinfo=UTC)
    end = start + timedelta(minutes=15)
    key = SeriesRef("FUT_BR", "BRF7@MOEX", "15m", start)

    def table(**values):
        return pa.Table.from_pylist([dict(vars(key), **values)])

    analysis = SimpleNamespace(
        signal_allowed=False,
        version="a",
        profile="weekend_analysis_v1",
        provenance=dict(binding="b"),
        indicators=table(vp_quality_code=2, vp_poc_price=None),
        derived=table(cross_close_session_vwap_code=1, opening_range_low=None),
    )
    preparation = SimpleNamespace(
        bars=table(bar_end_ts=end),
        analysis=analysis,
        replay=True,
        provenance=dict(binding="b", front="fixed_friday_contract"),
        version="p",
        acquired_at=end + timedelta(days=3),
    )
    ctx = WeekendContext(preparation)
    names = (
        "L2.cross_close_session_vwap_code",
        "L1.vp_quality_code",
        "L1.vp_poc_price",
        "L2.opening_range_low",
        "L1.oi_change_1",
    )
    read = ctx.get_analysis_context
    with pytest.raises(ValueError, match="wrong analytical version"):
        read(key, names, end, replace(ctx.snapshot, binding="new"))
    with pytest.raises(ValueError, match="timezone"):
        read(key, names, start.replace(tzinfo=None), ctx.snapshot)
    assert (
        read(key, names, start, ctx.snapshot, retrospective=True).factors[names[0]].status
        == "not_closed"
    )
    assert read(key, names, end, ctx.snapshot).factors[names[0]].status == "not_available_as_of"
    result = read(key, names, end, ctx.snapshot, retrospective=True)
    assert (
        result.availability == "source_late"
        and not result.signal_allowed
        and not result.sizing_allowed
    )
    assert [v.status for v in result.factors.values()] == [
        "available",
        "available",
        "vp_quality_failed",
        "missing",
        "outside_profile",
    ]
    assert result.factors[names[0]].value == 1
    assert (
        read(replace(key, timeframe="1h"), names, end, ctx.snapshot).factors[names[0]].status
        == "missing_bar"
    )
    current = WeekendContext(
        SimpleNamespace(**dict(vars(preparation), replay=False, acquired_at=None))
    )
    assert read(key, names, datetime.now(UTC), ctx.snapshot).availability == "replay"
    assert (
        current.get_analysis_context(key, names, end, current.snapshot).availability
        == "historical_unverified"
    )
    assert (
        current.get_analysis_context(key, names, datetime.now(UTC), current.snapshot)
        .factors[names[0]]
        .value
        == 1
    )
