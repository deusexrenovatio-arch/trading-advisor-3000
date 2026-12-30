from __future__ import annotations

from typing import Any

from .continuous import CALENDAR_EXPIRY_CONTINUOUS_FRONT_POLICY, ContinuousFrontPolicy
from .manifest import ResearchDatasetManifest
from .resample import ResamplePlan
from .splitters import (
    DatasetWindow,
    HoldoutSplitConfig,
    WalkForwardSplitConfig,
    build_holdout_window,
    build_walk_forward_windows,
)
from .store import ResearchDatasetPartitionKey
from .views import ResearchBarView


def __getattr__(name: str) -> Any:
    if name in {
        "build_research_dataset_manifest",
        "build_research_instrument_tree",
        "load_materialized_research_dataset",
        "materialize_research_dataset",
        "research_dataset_store_contract",
    }:
        from . import materialize

        return getattr(materialize, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "ContinuousFrontPolicy",
    "CALENDAR_EXPIRY_CONTINUOUS_FRONT_POLICY",
    "DatasetWindow",
    "HoldoutSplitConfig",
    "ResearchBarView",
    "ResearchDatasetManifest",
    "ResearchDatasetPartitionKey",
    "ResamplePlan",
    "WalkForwardSplitConfig",
    "build_holdout_window",
    "build_research_instrument_tree",
    "build_research_dataset_manifest",
    "build_walk_forward_windows",
    "load_materialized_research_dataset",
    "materialize_research_dataset",
    "research_dataset_store_contract",
]
