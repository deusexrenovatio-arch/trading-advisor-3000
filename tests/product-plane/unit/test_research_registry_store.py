from __future__ import annotations

from pathlib import Path

from trading_advisor_3000.product_plane.research.jobs.preparation_registry import (
    read_registry_table,
    research_registry_root,
    write_strategy_note,
)


def test_research_registry_root_lives_under_research_namespace(tmp_path: Path) -> None:
    data_root = tmp_path / "trading-advisor-3000-nightly"
    canonical_root = data_root / "canonical" / "moex" / "baseline-4y-current"
    gold_root = data_root / "research" / "gold" / "current"

    assert (
        research_registry_root(canonical_output_dir=canonical_root)
        == (data_root / "research" / "registry" / "current").resolve()
    )
    assert (
        research_registry_root(materialized_root=gold_root)
        == (data_root / "research" / "registry" / "current").resolve()
    )


def test_registry_notes_append_without_rewriting_existing_note_ids(tmp_path: Path) -> None:
    registry_root = tmp_path / "research-registry"

    write_strategy_note(
        registry_root=registry_root,
        entity_type="campaign_run",
        entity_id="crun_001",
        note_kind="finding",
        summary="first finding",
        created_at="2026-04-22T00:00:00Z",
    )
    write_strategy_note(
        registry_root=registry_root,
        entity_type="campaign_run",
        entity_id="crun_001",
        note_kind="finding",
        summary="first finding",
        severity="critical",
        created_at="2026-04-22T00:00:00Z",
    )

    rows = read_registry_table(registry_root=registry_root, table_name="research_strategy_notes")
    assert len(rows) == 2
    assert {row["severity"] for row in rows} == {None, "critical"}
