"""Run in the offline production image with the built candidate on the native path."""

import json
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
import week
import weekend_night as route
from night import command_lock
from weekend_inputs import MSK

SUNDAY = date(2026, 12, 27)
FRIDAY = date(2026, 12, 25)
MONDAY = date(2026, 12, 28)
SELECTED = SimpleNamespace(binding_sha256="b" * 64, revision=19)
STATE = dict(session=str(FRIDAY), checks={str(i): "pass" for i in range(8)})
HEAD = "a" * 64


def dispatch(monkeypatch, until, prepare, paid=True):
    monkeypatch.setattr(route, "prepare", prepare)
    return week.catch_up(
        until,
        str(uuid4()),
        locked=nullcontext,
        current=lambda: (SELECTED, HEAD, STATE),
        capture=lambda day: object(),
        dispatch=lambda *a: HEAD,
        money_ready=lambda *a: paid,
        run=Mock(side_effect=AssertionError),
        pay=Mock(side_effect=AssertionError),
    )


def test_closed_horizon_or_saturday_does_not_prepare(monkeypatch):
    action = Mock()
    assert dispatch(monkeypatch, FRIDAY, action) == HEAD
    assert dispatch(monkeypatch, FRIDAY + timedelta(days=1), action) == HEAD
    action.assert_not_called()


def test_noop_hook_keeps_head_and_stdout_on_failure(monkeypatch, capsys):
    def action(*args):
        print("library diagnostic")
        raise ValueError("isolated failure")

    invoke = Mock(side_effect=action)
    assert dispatch(monkeypatch, SUNDAY, invoke) == HEAD
    invoke.assert_called_once()
    assert invoke.call_args.args[:3] == (SELECTED, HEAD, STATE)
    out, err = capsys.readouterr()
    assert not out and "isolated failure" in err and "library diagnostic" in err


def test_money_repair_must_finish_first(monkeypatch):
    action = Mock()
    with pytest.raises(AssertionError):
        dispatch(monkeypatch, SUNDAY, action, paid=False)
    action.assert_not_called()


def test_fold_target_and_closures():
    assert not route.eligible_days(None, FRIDAY, lambda *a: None)
    assert route.eligible_days(None, FRIDAY, lambda _, d: MONDAY if d == SUNDAY else None) == [
        SUNDAY
    ]
    with pytest.raises(ValueError, match="wrong weekend target"):
        route.eligible_days(None, FRIDAY, lambda *a: MONDAY + timedelta(days=1))


def test_wrong_lock_records_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(route, "OUTPUT", tmp_path)
    monkeypatch.setattr(route, "MARKET", tmp_path)
    uid = str(uuid4())
    (tmp_path / ".night.lock").touch()
    with (
        command_lock(tmp_path / ".other.lock"),
        pytest.raises(ValueError, match="missing night lock"),
    ):
        route.prepare(SELECTED, HEAD, STATE, None, uid)
    (receipt,) = (tmp_path / "runs" / uid).glob("*.json")
    assert json.loads(receipt.read_bytes())["status"] == "failed"


def test_repeat_after_calendar_retraction(tmp_path, monkeypatch):
    import capture_window

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 28, 2, tzinfo=MSK)

    @contextmanager
    def selected(market):
        yield SimpleNamespace(selection=SELECTED), HEAD, STATE, lambda: None

    monkeypatch.setattr(route, "MARKET", tmp_path)
    monkeypatch.setattr(route, "OUTPUT", tmp_path / "output")
    monkeypatch.setattr(route, "datetime", Clock)
    monkeypatch.setattr(route.api, "_selected", selected)
    monkeypatch.setattr(route, "owners", Mock())
    stub = Mock(return_value={"FUT_BR": {"status": "available"}})
    monkeypatch.setattr(route, "publish_all", stub)
    monkeypatch.setattr(capture_window, "session", lambda answer, day: answer)
    with command_lock(tmp_path / ".night.lock"):

        def run(answer):
            return route.prepare(SELECTED, HEAD, STATE, answer, str(uuid4()))

        assert run(MONDAY)["status"] == "complete"
        parent = route.OUTPUT / "v3/current" / ("19-" + SELECTED.binding_sha256)
        days = ["2026-12-26", "2026-12-27"]
        route.api.verify_calendar(parent, HEAD, days)
        assert run(None)["status"] == "closed"
        with pytest.raises(ValueError, match="calendar"):
            route.api.verify_calendar(parent, HEAD, days)
        with pytest.raises(ValueError, match="wrong weekend target"):
            run(SUNDAY)
        with pytest.raises(ValueError, match="calendar"):
            route.api.verify_calendar(parent, HEAD, days)
    stub.assert_called_once()
