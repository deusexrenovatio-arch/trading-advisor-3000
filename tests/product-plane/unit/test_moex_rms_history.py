from datetime import UTC, datetime

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.rms_history import RiskBook

CUT = datetime(2026, 12, 16, 5, tzinfo=UTC)
DAY = "2026-12-15"
TERM = "staticparamskeyterm"


def node(
    t,
    ir,
    *,
    update="2026-12-15T19:00:00+03:00",
    published="2026-12-16T01:00:00Z",
    journal="a",
    asset="BR",
    day=DAY,
):
    return dict(
        block=TERM,
        assetcode=asset,
        tradedate=day,
        values={"t": t, "ir": ir},
        journal_sha256=journal * 64,
        page_sha256="b" * 64,
        updatetime=update,
        retrieved_utc="2026-12-16T00:00:00Z",
        journal_published_utc=published,
    )


def test_select_clocks_first_and_keep_sibling_nodes():
    old = node(30, 0.1)
    first = node(10, 0.12)
    last = node(30, 0.15, update="2026-12-15T20:01:00+03:00")
    future = node(30, 0.22, published="2026-12-17T01:00:00Z", journal="c")
    book = RiskBook(
        [old, future, node(10, 0.3, asset="NG"), last, first, node(1, 0.3, day="2026-12-14")]
    )
    assert book.select("BR", DAY, TERM, CUT) == (first, last)
    assert book.select("BR", DAY, TERM, CUT.replace(day=17)) == (future,)
    assert book.select("BR", DAY, TERM, CUT.replace(hour=0)) == ()
    assert book.select("BR", DAY, TERM, CUT.replace(hour=1)) == (first, last)


def test_conflicting_visible_nodes_block_selection():
    with pytest.raises(ValueError):
        RiskBook([node(10, 0.13), node(10, 0.2)]).select("BR", DAY, TERM, CUT)
    with pytest.raises(ValueError):
        RiskBook([node(10, 0.13), node(30, 0.1, journal="c")]).select("BR", DAY, TERM, CUT)


def test_unsourced_release_can_only_reconstruct():
    row = node(10, 0.13, published=None)
    book = RiskBook([row])
    assert not book.select("BR", DAY, TERM, CUT)
    assert book.select("BR", DAY, TERM, CUT, published=False) == (row,)
    assert not book.select("BR", DAY, TERM, CUT.replace(day=15), published=False)
    with pytest.raises(ValueError):
        book.select("BR", DAY, TERM, CUT.replace(tzinfo=None))
