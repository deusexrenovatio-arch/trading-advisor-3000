"""Select one visible RMS revision per asset, block and source session."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime

from .margin_states import _instant

_FIELDS = {
    "limits": ("mr1",),
    "staticparams": ("radius", "futshift"),
    "staticparamskeyterm": ("t", "ir"),
}


class RiskBook:
    def __init__(self, records: Iterable[dict]):
        self._data = defaultdict(list)
        sessions = defaultdict(set)
        for row in records:
            block = row["block"]
            if block in _FIELDS:
                self._data[row["assetcode"], row["tradedate"], block].append(row)

            if block == "limits":
                sessions[row["assetcode"]].add(row["tradedate"])
        self._previous = {}
        for asset, dates in sessions.items():
            ordered = sorted(dates)
            self._previous.update({(asset, day): prev for prev, day in zip(ordered, ordered[1:])})

    def previous(self, asset: str, day: str, cutoff: datetime) -> str | None:
        """Previous archived limits date for sensitivity tests, never a validity period."""
        cursor = self._previous.get((asset, day))
        while cursor:
            if self.select(asset, cursor, "limits", cutoff, published=False):
                return cursor
            cursor = self._previous.get((asset, cursor))
        return None

    def select(
        self, asset: str, day: str, block: str, cutoff: datetime, *, published: bool = True
    ) -> tuple[dict, ...]:
        """Resolve simultaneous updates without mixing issuances.

        published=False is solely for offline reconstruction by exchange
        clock. It does not assert release, observation or applicability.
        """
        if cutoff.utcoffset() is None or block not in _FIELDS:
            raise ValueError("a zoned cutoff and known RMS block are required")
        revisions = defaultdict(list)
        for row in self._data.get((asset, day, block), ()):
            release = row["journal_published_utc"]
            if published and (
                not release or max(_instant(release), _instant(row["retrieved_utc"])) > cutoff
            ):
                continue
            update = _instant(row["updatetime"])
            if update <= cutoff:
                revisions[(_instant(release) if published else None, row["journal_sha256"])].append(
                    (update, row)
                )
        if not revisions:
            return ()
        if published:
            latest = max(clock for clock, _ in revisions if clock is not None)
            for key in list(revisions):
                if key[0] != latest:
                    del revisions[key]
        if len(revisions) != 1:
            raise ValueError("ambiguous RMS revision")
        nodes = defaultdict(list)
        for update, row in next(iter(revisions.values())):
            t = row["values"]["t"] if block == "staticparamskeyterm" else 0
            nodes[t].append((update, row))
        result = []
        for term in sorted(nodes):
            latest = max(update for update, _ in nodes[term])
            ties = [r for update, r in nodes[term] if update == latest]
            if len({tuple(r["values"][k] for k in _FIELDS[block]) for r in ties}) != 1:
                raise ValueError("conflicting RMS observations")
            result.append(min(ties, key=lambda r: (r["page_sha256"], r.get("row_index", 0))))
        return tuple(result)
