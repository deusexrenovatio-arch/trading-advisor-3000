"""Shared in-memory analysis lookup for Calculator and Review. No storage access."""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from weekend_preparation import Preparation


@dataclass(frozen=True)
class SnapshotRef:
    publication: str
    analysis: str
    profile: str
    binding: str
    front: str


@dataclass(frozen=True)
class SeriesRef:
    instrument_id: str
    contract_id: str
    timeframe: str
    ts: datetime


@dataclass(frozen=True)
class Factor:
    status: str
    value: float | int | None = None


@dataclass(frozen=True)
class AnalysisContext:
    snapshot: SnapshotRef
    series: SeriesRef
    as_of: datetime
    bar_end_ts: datetime | None
    availability: str
    source_acquired_at: datetime | None
    factors: dict[str, Factor]
    signal_allowed: bool = field(init=False, default=False)
    sizing_allowed: bool = field(init=False, default=False)


class WeekendContext:
    """Bound to a verified Preparation. Never resolve a newer selection on a miss."""

    def __init__(self, preparation: "Preparation"):
        self._data = preparation
        analysis = preparation.analysis
        if analysis is None or analysis.signal_allowed:
            raise ValueError("weekend analysis unavailable")
        if analysis.provenance["binding"] != preparation.provenance["binding"]:
            raise ValueError("different source bindings")
        self._snapshot = SnapshotRef(
            preparation.version,
            analysis.version,
            analysis.profile,
            analysis.provenance["binding"],
            preparation.provenance["front"],
        )
        # Observation bounds availability from above. Never infer publication time from a bar.
        self._observed = datetime.now(UTC)
        self._ends = self._index(
            preparation.bars.select(
                ["instrument_id", "contract_id", "timeframe", "ts", "bar_end_ts"]
            )
        )
        self._layers = [self._index(t) for t in (analysis.indicators, analysis.derived)]

    @staticmethod
    def _index(table):
        rows = {}
        for row in table.to_pylist():
            key = SeriesRef(
                *(row.pop(k) for k in ("instrument_id", "contract_id", "timeframe", "ts"))
            )
            if key in rows:
                raise ValueError("duplicate analytical key")
            rows[key] = row
        return rows

    @property
    def snapshot(self):
        return self._snapshot

    def get_analysis_context(
        self,
        series_ref: SeriesRef,
        factor_request: tuple[str, ...],
        as_of: datetime,
        snapshot_ref: SnapshotRef,
        *,
        retrospective: bool = False,
    ) -> AnalysisContext:
        if snapshot_ref != self._snapshot:
            raise ValueError("wrong analytical version")
        if series_ref.ts.utcoffset() != timedelta(0) or as_of.utcoffset() is None:
            raise ValueError("UTC bar key and timezone-aware cutoff required")
        p = self._data
        if p.acquired_at and p.acquired_at > as_of:
            availability = "source_late"
        elif p.replay:
            availability = "replay"
        elif as_of < self._observed:
            availability = "historical_unverified"
        else:
            availability = "observed"
        end = self._ends.get(series_ref, {}).get("bar_end_ts")
        left, right = (layer.get(series_ref) for layer in self._layers)

        def resolve(name):
            if end is None:
                return Factor("missing_bar")
            if as_of < end:
                return Factor("not_closed")
            if not retrospective and availability != "observed":
                return Factor("not_available_as_of")
            if left is None or right is None:
                return Factor("outside_analysis")
            layer, _, key = name.partition(".")
            values = {"L1": left, "L2": right}.get(layer, {})
            if key not in values:
                return Factor("outside_profile")
            if (
                key.startswith("vp_")
                and key
                not in (
                    "vp_quality_code",
                    "vp_source_1m_coverage_ratio",
                    "vp_volume_conservation_ratio",
                )
                and left["vp_quality_code"] != 0
            ):
                return Factor("vp_quality_failed")
            value = values[key]
            return Factor("missing" if value is None else "available", value)

        return AnalysisContext(
            snapshot_ref,
            series_ref,
            as_of,
            end,
            availability,
            p.acquired_at,
            {name: resolve(name) for name in factor_request},
        )
