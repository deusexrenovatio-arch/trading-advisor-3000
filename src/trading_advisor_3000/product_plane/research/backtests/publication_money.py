"""Bind calculation and ranking to the same selected DuckDB publication."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from typing import TYPE_CHECKING

import pandas as pd

from ..datasets.bar_usage import EXIT_ALLOWED
from .money import _history, _published, historical_margin_run, is_historical_margin_run

if TYPE_CHECKING:
    from ..io.loaders import ResearchSeriesFrame
    from ..market import Market

HISTORY_START = "2022-12-16T00:00:00+03:00"


@contextmanager
def published_money(market: Market) -> Iterator[None]:
    """Use one money pin and settlement owner for the complete operation."""
    if is_historical_margin_run():
        raise ValueError("unexpected historical margin context")
    with historical_margin_run(market.pin):
        token = _published.set(market)
        try:
            yield
        finally:
            _published.reset(token)


def historical_window(series_frames: Sequence[ResearchSeriesFrame]) -> list[ResearchSeriesFrame]:
    start = pd.Timestamp(HISTORY_START)

    def window(frame: pd.DataFrame | None) -> pd.DataFrame | None:
        return None if frame is None else frame.loc[frame.index >= start]

    retained = []
    for series in series_frames:
        signal = window(series.frame)
        if signal is not None and not signal.empty:
            retained.append(
                replace(
                    series,
                    frame=signal,
                    signal_frame=window(series.signal_frame),
                    execution_frame=window(series.execution_frame),
                )
            )
    return retained


def verify_execution(
    market: Market, series_frames: Sequence[ResearchSeriesFrame], dataset_version: str
) -> None:
    if _published.get() is not market or _history.get() != market.pin:
        raise ValueError("backtest requires the selected money publication")

    for series in series_frames:
        bars = series.execution_frame
        if bars is None or bars.empty:
            raise ValueError("missing execution frame")
        for field, expected in (
            ("dataset_version", dataset_version),
            ("economics_model_version", market.pin),
            ("series_mode", series.series_mode),
        ):
            if not bars[field].eq(expected).fillna(False).all():
                raise ValueError(f"unverified {field}")
        scheduled = bars["execution_roll_exit"]
        flags = bars["bar_usage_flags"]
        valid = (
            bars["execution_close"].eq(bars["native_close"])
            & bars["session_open_ts"].notna()
            & bars["bar_end_ts"].ge(bars["ts"])
            & bars["session_close_ts"].ge(bars["ts"])
            & scheduled.notna()
            & bars["is_roll_bar"].notna()
        )
        if scheduled.dtype.kind != "b" or not valid.fillna(False).all():
            raise ValueError("unverified native execution metadata")
        if series.series_mode == "contract":
            fixed = bars["contract_id"].eq(series.contract_id) & bars["price_space"].eq("native")
            if scheduled.any() or not fixed.fillna(False).all():
                raise ValueError("unverified fixed contract")
            continue
        if series.series_mode != "continuous_front":
            raise ValueError("unsupported reconstructed series")
        active = bars["active_contract_id"]
        epoch = bars["roll_epoch"]
        bound = active.notna() & active.ne("") & active.eq(bars["contract_id"]) & epoch.notna()
        if not bound.fillna(False).all():
            raise ValueError("unverified active contract")
        executable = bars["volume"].gt(0) & ((flags.fillna(0).astype(int) & EXIT_ALLOWED) != 0)
        if (scheduled & ~executable.fillna(False)).any():
            raise ValueError("scheduled exit is not executable")
        for identifiers in (active, epoch):
            change = identifiers.ne(identifiers.shift(-1))
            if not change.iloc[:-1].eq(scheduled.iloc[:-1]).fillna(False).all():
                raise ValueError("contract transition disagrees with scheduled exit")
