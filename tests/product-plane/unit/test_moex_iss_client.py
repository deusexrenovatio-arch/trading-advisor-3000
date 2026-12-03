from __future__ import annotations

import json
from datetime import date
from urllib import parse
from urllib.error import URLError

import pytest

from trading_advisor_3000.product_plane.data_plane.moex.iss_client import (
    MoexISSClient,
    MoexRequestError,
)


class _AdaptiveSplitClient(MoexISSClient):
    def __init__(self, events: list[dict[str, object]]) -> None:
        super().__init__(request_event_hook=events.append)
        self.requests: list[dict[str, str]] = []

    def _get_json(  # type: ignore[override]
        self,
        path: str,
        *,
        params: dict[str, str],
        event_context: dict[str, object] | None = None,
    ) -> dict[str, object]:
        del path, event_context
        self.requests.append(dict(params))
        if params["from"] == "2026-04-01" and params["till"] == "2026-04-04":
            raise MoexRequestError(
                url="https://iss.moex.com/example",
                params=params,
                attempts=3,
                last_error=TimeoutError("timed out"),
            )
        if params["start"] != "0":
            return {
                "candles": {
                    "columns": ["open", "close", "high", "low", "volume", "begin", "end"],
                    "data": [],
                }
            }
        return {
            "candles": {
                "columns": ["open", "close", "high", "low", "volume", "begin", "end"],
                "data": [
                    [
                        100.0,
                        101.0,
                        101.5,
                        99.5,
                        10,
                        f"{params['from']} 10:00:00",
                        f"{params['till']} 10:09:59",
                    ],
                ],
            }
        }


class _FailingTwoDayClient(MoexISSClient):
    def __init__(self, events: list[dict[str, object]]) -> None:
        super().__init__(request_event_hook=events.append)
        self.requests: list[dict[str, str]] = []

    def _get_json(  # type: ignore[override]
        self,
        path: str,
        *,
        params: dict[str, str],
        event_context: dict[str, object] | None = None,
    ) -> dict[str, object]:
        del path, event_context
        self.requests.append(dict(params))
        raise MoexRequestError(
            url="https://iss.moex.com/example",
            params=params,
            attempts=3,
            last_error=TimeoutError("timed out"),
        )


class _PagedEconomicsClient(MoexISSClient):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[str, dict[str, str], dict[str, object] | None]] = []

    def _get_json(  # type: ignore[override]
        self,
        path: str,
        *,
        params: dict[str, str],
        event_context: dict[str, object] | None = None,
    ) -> dict[str, object]:
        self.calls.append((path, dict(params), dict(event_context or {})))
        if path.endswith("/forts/securities.json"):
            data = (
                [["BRN6", "BR", 0.01, 10, 7.19077, 17721.61, "2026-07-15"]]
                if params["start"] == "0"
                else []
            )
            return {
                "securities": {
                    "columns": [
                        "SECID",
                        "ASSETCODE",
                        "MINSTEP",
                        "LOTVOLUME",
                        "STEPPRICE",
                        "INITIALMARGIN",
                        "MATDATE",
                    ],
                    "data": data,
                }
            }
        if path.endswith("/indicativerates/securities.json"):
            trade_date = params["date"]
            return {
                "securities": {
                    "columns": ["tradedate", "tradetime", "secid", "rate", "clearing"],
                    "data": [[trade_date, "19:00:00", "USD/RUB", 71.9077, "mc"]],
                }
            }
        raise AssertionError(path)


def test_iter_candles_splits_failing_window_and_recovers() -> None:
    events: list[dict[str, object]] = []
    client = _AdaptiveSplitClient(events)

    candles = list(
        client.iter_candles(
            engine="futures",
            market="forts",
            board="RFUD",
            secid="BRQ6",
            interval=1,
            date_from=date(2026, 4, 1),
            date_till=date(2026, 4, 4),
        )
    )

    assert len(candles) == 2
    requested_windows = {
        (row["from"], row["till"]) for row in client.requests if row["start"] == "0"
    }
    assert ("2026-04-01", "2026-04-04") in requested_windows
    assert ("2026-04-01", "2026-04-02") in requested_windows
    assert ("2026-04-03", "2026-04-04") in requested_windows
    assert any(event.get("event") == "moex_candles_chunk_split" for event in events)


def test_iter_candles_does_not_split_small_tail_window_after_transport_failure() -> None:
    events: list[dict[str, object]] = []
    client = _FailingTwoDayClient(events)

    with pytest.raises(MoexRequestError):
        list(
            client.iter_candles(
                engine="futures",
                market="forts",
                board="RFUD",
                secid="BRQ6",
                interval=1,
                date_from=date(2026, 6, 9),
                date_till=date(2026, 6, 10),
            )
        )

    requested_windows = [
        (row["from"], row["till"]) for row in client.requests if row["start"] == "0"
    ]
    assert requested_windows == [("2026-06-09", "2026-06-10")]
    assert not any(event.get("event") == "moex_candles_chunk_split" for event in events)
    assert events[-1]["event"] == "moex_candles_chunk"
    assert events[-1]["status"] == "fail"


def test_fetch_futures_contract_securities_pages_forts_endpoint() -> None:
    client = _PagedEconomicsClient()

    rows = client.fetch_futures_contract_securities()

    assert rows == [
        {
            "SECID": "BRN6",
            "ASSETCODE": "BR",
            "MINSTEP": 0.01,
            "LOTVOLUME": 10,
            "STEPPRICE": 7.19077,
            "INITIALMARGIN": 17721.61,
            "MATDATE": "2026-07-15",
        }
    ]
    first_path, first_params, first_context = client.calls[0]
    assert first_path == "/iss/engines/futures/markets/forts/securities.json"
    assert first_params["iss.only"] == "securities"
    assert first_context["operation"] == "futures_contract_securities"
    assert len(client.calls) == 1


def _snapshot_page(*, day="2026-10-30", version=7, seqnum=10, rows=None):
    return {
        "securities": {
            "columns": ["SECID", "STEPPRICE", "IMTIME", "UNKNOWN"],
            "data": rows
            if rows is not None
            else [["NAZ6", 0.80676, "2026-10-30 21:21:03", "retained"]],
        },
        "dataversion": {
            "columns": ["trade_date", "trade_session_date", "data_version", "seqnum"],
            "data": [[day, day, version, seqnum]],
        },
    }


def test_current_snapshot_retains_same_page_source_session_and_unmodified_rows(monkeypatch):
    client = MoexISSClient()
    page = _snapshot_page()
    calls = []

    def get(path, *, params, **kwargs):
        calls.append((path, params))
        return page

    monkeypatch.setattr(client, "_get_json", get)
    snapshot = client.fetch_futures_contract_snapshot()
    assert snapshot.trade_date == date(2026, 10, 30)
    assert snapshot.securities == (
        {
            "SECID": "NAZ6",
            "STEPPRICE": 0.80676,
            "IMTIME": "2026-10-30 21:21:03",
            "UNKNOWN": "retained",
        },
    )
    assert snapshot.source_pages[0]["dataversion"] == dict(
        trade_date="2026-10-30", trade_session_date="2026-10-30", data_version=7, seqnum=10
    )
    assert calls[0][1]["iss.only"] == "securities,dataversion"


@pytest.mark.parametrize(
    "fault", [None, "wrong_market", "wrong_session", "closed", "duplicate", "changed_page"]
)
def test_weekend_snapshot_requires_the_matching_exchange_session(monkeypatch, fault):
    client = MoexISSClient()
    day, session = "2026-11-21", "2026-11-23"
    calendar = dict(date=day, engine="futures", is_traded=1, trade_session_date=session, reason="W")
    if fault == "wrong_market":
        calendar["engine"] = "stock"
    if fault == "wrong_session":
        calendar["trade_session_date"] = "2026-11-24"
    if fault == "closed":
        calendar["is_traded"] = 0
    calls = []

    def get(path, *, params, **kwargs):
        if path == "/iss/apps/calendar/events.json":
            calls.append(params)
            return {
                "off_days": {
                    "columns": list(calendar),
                    "data": [list(calendar.values())] * (2 if fault == "duplicate" else 1),
                }
            }
        last = params["start"] != "0"
        page = _snapshot_page(day=day, rows=[] if last else None)
        page["dataversion"]["data"][0][1] = day if last and fault == "changed_page" else session
        page["securities.cursor"] = {}
        return page

    monkeypatch.setattr(client, "_get_json", get)
    if fault:
        with pytest.raises(ValueError, match="source session"):
            client.fetch_futures_contract_snapshot()
    else:
        snapshot = client.fetch_futures_contract_snapshot()
        assert snapshot.trade_date == date(2026, 11, 21)
        assert snapshot.source_pages[0]["session_calendar"] == calendar
        assert snapshot.source_pages[1]["dataversion"]["trade_session_date"] == session
        assert len(calls) == 1


@pytest.mark.parametrize(
    "fault",
    ["missing", "multiple", "bad_date", "conflicting_date", "bool_version", "missing_seqnum"],
)
def test_current_snapshot_rejects_unbound_or_conflicting_source_metadata(monkeypatch, fault):
    page = _snapshot_page()
    if fault == "missing":
        del page["dataversion"]
    elif fault == "multiple":
        page["dataversion"]["data"] *= 2
    elif fault == "bad_date":
        page["dataversion"]["data"][0][0] = "20261030"
    elif fault == "conflicting_date":
        page["dataversion"]["data"][0][1] = "2026-11-02"
    elif fault == "bool_version":
        page["dataversion"]["data"][0][2] = True
    else:
        page["dataversion"]["data"][0][3] = None
    client = MoexISSClient()
    monkeypatch.setattr(client, "_get_json", lambda *a, **k: page)
    with pytest.raises(ValueError, match="source session"):
        client.fetch_futures_contract_snapshot()


@pytest.mark.parametrize("table", ["dataversion", "off_days"])
@pytest.mark.parametrize("fault", ["duplicate_field", "short_row"])
def test_current_snapshot_rejects_ambiguous_session_table(monkeypatch, table, fault):
    client = MoexISSClient()
    page = _snapshot_page(day="2026-11-21")
    page["dataversion"]["data"][0][1] = "2026-11-23"
    calendar = {
        "off_days": {
            "columns": ["date", "engine", "is_traded", "trade_session_date", "reason"],
            "data": [["2026-11-21", "futures", 1, "2026-11-23", "W"]],
        }
    }
    block = page[table] if table == "dataversion" else calendar[table]
    if fault == "duplicate_field":
        block["columns"].insert(0, block["columns"][0])
        block["data"][0].insert(0, "conflicting")
    else:
        block["data"][0].pop()
    monkeypatch.setattr(
        client, "_get_json", lambda path, **kwargs: calendar if "calendar" in path else page
    )
    with pytest.raises(ValueError, match="source session"):
        client.fetch_futures_contract_snapshot()


@pytest.mark.parametrize("fault", ["date", "version", "sequence", None])
def test_current_snapshot_checks_terminal_page_context(monkeypatch, fault):
    first = _snapshot_page()
    first["securities.cursor"] = {}
    last = _snapshot_page(
        day="2026-11-02" if fault == "date" else "2026-10-30",
        version=8 if fault == "version" else 7,
        seqnum=9 if fault == "sequence" else 11,
        rows=[],
    )
    pages = iter([first, last])
    client = MoexISSClient()
    monkeypatch.setattr(client, "_get_json", lambda *a, **k: next(pages))
    if fault:
        with pytest.raises(ValueError, match="source session"):
            client.fetch_futures_contract_snapshot()
    else:
        snapshot = client.fetch_futures_contract_snapshot()
        assert len(snapshot.securities) == 1
        assert len(snapshot.source_pages) == 2


def test_fetch_futures_indicative_rates_reads_securities_block() -> None:
    client = _PagedEconomicsClient()

    rows = client.fetch_futures_indicative_rates(
        date_from=date(2026, 6, 11),
        date_till=date(2026, 6, 11),
    )

    assert rows == [
        {
            "tradedate": "2026-06-11",
            "tradetime": "19:00:00",
            "secid": "USD/RUB",
            "rate": 71.9077,
            "clearing": "mc",
        }
    ]
    path, params, context = client.calls[0]
    assert path == "/iss/statistics/engines/futures/markets/indicativerates/securities.json"
    assert params["date"] == "2026-06-11"
    assert context["operation"] == "futures_indicative_rates"


def test_fetch_futures_indicative_rates_queries_each_trade_date() -> None:
    client = _PagedEconomicsClient()

    rows = client.fetch_futures_indicative_rates(
        date_from=date(2026, 6, 10),
        date_till=date(2026, 6, 12),
    )

    assert [row["tradedate"] for row in rows] == [
        "2026-06-10",
        "2026-06-11",
        "2026-06-12",
    ]
    requested_dates = [
        params["date"]
        for path, params, _context in client.calls
        if path.endswith("/indicativerates/securities.json")
    ]
    assert requested_dates == ["2026-06-10", "2026-06-11", "2026-06-12"]


class _JsonResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = json.dumps(payload).encode("utf-8")
        self.headers = {"Content-Type": "application/json; charset=utf-8"}

    def __enter__(self) -> "_JsonResponse":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        del exc_type, exc, tb
        return False

    def read(self, *_args, **_kwargs) -> bytes:
        return self._payload


class _TextResponse:
    def __init__(self, body: str, *, content_type: str) -> None:
        self._body = body.encode("utf-8")
        self.headers = {"Content-Type": content_type}

    def __enter__(self) -> "_TextResponse":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        del exc_type, exc, tb
        return False

    def read(self, *_args, **_kwargs) -> bytes:
        return self._body


def test_futures_session_schedule_fails_closed_on_subscription_html(monkeypatch) -> None:
    events: list[dict[str, object]] = []
    client = MoexISSClient(max_retries=0, request_event_hook=events.append)

    def _fake_urlopen(_req, timeout: float):  # noqa: ANN001 - urllib signature
        del timeout
        return _TextResponse(
            "<html><body>Информация доступна только подписчикам.</body></html>",
            content_type="text/html",
        )

    monkeypatch.setattr(
        "trading_advisor_3000.product_plane.data_plane.moex.iss_client.open_iss_request",
        _fake_urlopen,
    )

    with pytest.raises(MoexRequestError) as exc_info:
        client.fetch_futures_session_schedule(
            date_from=date(2026, 5, 18),
            date_till=date(2026, 5, 18),
        )

    assert "subscription-only HTML" in exc_info.value.last_error_message
    assert exc_info.value.url.startswith("https://iss.moex.com/iss/calendars/futures/session.json")
    assert events[-1]["status"] == "fail"


def test_history_board_securities_uses_stronger_retry_budget(monkeypatch) -> None:
    events: list[dict[str, object]] = []
    client = MoexISSClient(
        max_retries=1,
        retry_backoff_seconds=0.0,
        history_board_max_retries=4,
        history_board_retry_backoff_seconds=0.0,
        request_event_hook=events.append,
    )
    calls: list[tuple[str, str, str]] = []

    def _fake_urlopen(req, timeout: float):  # noqa: ANN001 - urllib signature
        url = getattr(req, "full_url", str(req))
        params = parse.parse_qs(parse.urlparse(url).query)
        start = params.get("start", ["0"])[0]
        calls.append((start, params["date"][0], str(timeout)))
        if start == "1" and sum(item[0] == "1" for item in calls) <= 4:
            raise URLError("flaky history page")
        payload = {
            "history": {
                "columns": [
                    "BOARDID",
                    "TRADEDATE",
                    "SECID",
                    "SHORTNAME",
                    "ASSETCODE",
                    "VOLUME",
                    "NUMTRADES",
                ],
                "data": {
                    "0": [["RFUD", "2026-04-01", "BRQ6", "Brent", "BR", 10, 1]],
                    "1": [["RFUD", "2026-04-01", "BRU6", "Brent", "BR", 12, 1]],
                }.get(start, []),
            }
        }
        return _JsonResponse(payload)

    monkeypatch.setattr(
        "trading_advisor_3000.product_plane.data_plane.moex.iss_client.open_iss_request",
        _fake_urlopen,
    )
    monkeypatch.setattr(
        "trading_advisor_3000.product_plane.data_plane.moex.iss_client.time.sleep",
        lambda _seconds: None,
    )

    rows = client.fetch_history_board_securities(
        engine="futures",
        market="forts",
        board="RFUD",
        trade_date=date(2026, 4, 1),
    )

    assert [row.secid for row in rows] == ["BRQ6", "BRU6"]
    assert [start for start, _, _ in calls] == ["0", *(["1"] * 5), "2"]
    assert {day for _, day, _ in calls} == {"2026-04-01"}
    assert any(event.get("event") == "moex_history_page" for event in events)
    retry_events = [
        event
        for event in events
        if event.get("event") == "moex_http"
        and event.get("operation") == "history_board_securities"
    ]
    assert retry_events
    assert max(int(event.get("attempt_limit", 0)) for event in retry_events) == 5


def test_current_snapshot_rejects_conflicting_first_trade_before_card_hash(monkeypatch):
    page = _snapshot_page()
    page["securities"] = {
        "columns": ["SECID", "FRSTTRADE", "FRSTTRADE", "NEW_INSTRUMENT"],
        "data": [["BRN7", "2026-11-21", "2026-11-23", 1]],
    }
    client = MoexISSClient()
    monkeypatch.setattr(client, "_get_json", lambda *a, **kw: page)
    with pytest.raises(ValueError, match="ambiguous"):
        client.fetch_futures_contract_snapshot()


@pytest.mark.parametrize("block,field", [("limits", "mr1"), ("staticparams", "radius")])
@pytest.mark.parametrize("fault", [None, "malformed", "wrong_schema"])
def test_dated_rms_empty_requires_valid_issuer_block(monkeypatch, block, field, fault):
    data = {"columns": ["assetcode", "tradedate", field], "data": []}
    if fault == "malformed":
        data["data"] = "bad"
    if fault == "wrong_schema":
        data["columns"].remove("assetcode")
    client = MoexISSClient()
    monkeypatch.setattr(client, "_get_json", lambda *a, **kw: {block: data})
    fetch = getattr(client, "fetch_futures_rms_" + block)
    if fault:
        with pytest.raises(ValueError):
            fetch(trade_date=date(2026, 11, 21))
    else:
        assert fetch(trade_date=date(2026, 11, 21)) == []
