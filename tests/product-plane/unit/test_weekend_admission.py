"""The Monday preparation route cannot reinterpret an unconfirmed holiday."""

import runpy
from datetime import date, datetime
from pathlib import Path

import pytest

api = runpy.run_path(
    str(Path(__file__).resolve().parents[3] / "deployment/duckdb-production/weekend_inputs.py")
)
days = api["closed_dates"]
monday = datetime.fromisoformat("2026-12-21T02:00:00+03:00")
friday = date(2026, 12, 18)
rules = {
    "rules": [
        dict(
            rule_id="moex-forts-weekend-public-2026",
            excluded_dates=[],
            effective_from="2026-01-01",
            effective_to=None,
            weekdays=[6, 7],
            applies_to=api["MARKET"],
        )
    ],
    "calendar_exceptions": [],
}


def calendar():
    return {
        "off_days": {
            "columns": ["engine", "date", "reason", "is_traded", "trade_session_date"],
            "data": [["futures", f"2026-12-{day}", "W", 1, "2026-12-21"] for day in (19, 20)],
        }
    }


def test_only_confirmed_closed_intervals():
    page = calendar()
    assert days(page, rules, friday, monday) == [date(2026, 12, 19), date(2026, 12, 20)]
    page["off_days"]["data"][0][2:] = ["H", 0, None]
    assert days(page, rules, friday, monday) == [date(2026, 12, 20)]
    page["off_days"]["data"][1][2:] = ["H", 0, None]
    assert days(page, rules, friday, monday) == []


@pytest.mark.parametrize("value", [True, "1", None, 2])
def test_bad_flags(value):
    page = calendar()
    page["off_days"]["data"][0][3] = value
    with pytest.raises(ValueError):
        days(page, rules, friday, monday)


@pytest.mark.parametrize(
    "clock",
    [
        "2026-12-20T18:59:59+03:00",
        "2026-12-21T18:00:00+03:00",
        "2026-12-21T02:00:00",
        "2026-12-22T02:00:00+03:00",
    ],
)
def test_cutoff(clock):
    with pytest.raises(ValueError):
        days(calendar(), rules, friday, datetime.fromisoformat(clock))


def test_late_recovery_does_not_change_the_fold():
    assert days(calendar(), rules, friday, monday.replace(hour=13)) == days(
        calendar(), rules, friday, monday
    )


def test_incomplete_or_conflicting():
    for mutation in ("duplicate", "partial", "absent", "wrong", "closed", "scope"):
        page = calendar()
        rows = page["off_days"]["data"]
        schedule = rules.copy()
        if mutation == "duplicate":
            rows.append(rows[0])
        if mutation == "partial":
            page["off_days.cursor"] = {"columns": ["INDEX", "TOTAL"], "data": [[0, 3]]}
        if mutation == "absent":
            rows.pop()
        if mutation == "wrong":
            rows[1][-1] = "2026-12-22"
        if mutation == "closed":
            schedule["calendar_exceptions"] = [
                dict(
                    dates=["2026-12-19"],
                    action="closed",
                    applies_to={"engine": "futures", "market": "forts"},
                )
            ]
        if mutation == "scope":
            rows[1][0] = "stock"
        with pytest.raises(ValueError):
            days(page, schedule, friday, monday)
