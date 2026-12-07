from __future__ import annotations

import hashlib
import json
import random
import time

# ruff: noqa: E501
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib import parse, request
from urllib.error import HTTPError, URLError

from .iss_tls import open_iss_request

DEFAULT_CANDLE_CHUNK_DAYS_BY_INTERVAL: dict[int, int] = {
    1: 7,
    60: 120,
    24: 365,
    7: 1461,
}
DEFAULT_HISTORY_BOARD_TIMEOUT_SECONDS = 45.0
DEFAULT_HISTORY_BOARD_MAX_RETRIES = 4
DEFAULT_HISTORY_BOARD_RETRY_BACKOFF_SECONDS = 1.5
DEFAULT_RETRY_JITTER_RATIO = 0.25
DEFAULT_MIN_CANDLE_SPLIT_SPAN_DAYS = 3


@dataclass(frozen=True)
class CandleBorder:
    interval: int
    begin: str
    end: str


@dataclass(frozen=True)
class MoexCandle:
    open: float
    close: float
    high: float
    low: float
    volume: int
    begin: str
    end: str


@dataclass(frozen=True)
class HistorySecurity:
    boardid: str
    tradedate: str
    secid: str
    shortname: str
    assetcode: str
    volume: int
    numtrades: int
    payload: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)


@dataclass(frozen=True)
class FuturesContractSnapshot:
    securities: tuple[dict[str, Any], ...]
    trade_date: date
    source_pages: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class FuturesSessionScheduleRow:
    tradedate: str
    secid: str
    boardid: str
    session_type: str
    time_from: str
    time_till: str
    updatetime: str
    payload: dict[str, Any]


class MoexRequestError(RuntimeError):
    def __init__(
        self,
        *,
        url: str,
        params: dict[str, str],
        attempts: int,
        last_error: Exception,
    ) -> None:
        self.url = url
        self.params = dict(params)
        self.attempts = attempts
        self.last_error = last_error
        self.last_error_type = type(last_error).__name__
        self.last_error_message = str(last_error)
        super().__init__(f"MOEX request failed after retries: {url} ({last_error})")


class MoexCaptureError(RuntimeError):
    """Source evidence could not be retained; retrying must not hide this failure."""


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _iter_date_windows(
    date_from: date, date_till: date, *, chunk_days: int
) -> Iterator[tuple[date, date]]:
    if chunk_days <= 0:
        raise ValueError("chunk_days must be > 0")
    current = date_from
    while current <= date_till:
        window_till = min(date_till, current + timedelta(days=chunk_days - 1))
        yield current, window_till
        current = window_till + timedelta(days=1)


def _source_session_rows(block: dict[str, Any]) -> list[dict[str, Any]]:
    columns, rows = block.get("columns"), block.get("data")
    if (
        not isinstance(columns, list)
        or not columns
        or not all(isinstance(column, str) and column for column in columns)
        or len(set(columns)) != len(columns)
        or not isinstance(rows, list)
        or any(not isinstance(row, list) or len(row) != len(columns) for row in rows)
    ):
        raise ValueError("current source session has ambiguous or malformed ISS fields")
    return [dict(zip(columns, row, strict=True)) for row in rows]


def _rows_to_dicts(block: dict[str, Any]) -> list[dict[str, Any]]:
    columns = block.get("columns")
    rows = block.get("data")
    if not isinstance(columns, list) or not isinstance(rows, list):
        return []
    result: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, list):
            continue
        payload: dict[str, Any] = {}
        for idx, name in enumerate(columns):
            if isinstance(name, str) and idx < len(row):
                payload[name] = row[idx]
        result.append(payload)
    return result


def select_interval_borders(
    payload: dict[str, Any], required_intervals: set[int]
) -> dict[int, CandleBorder]:
    borders_block = payload.get("borders")
    if not isinstance(borders_block, dict):
        raise ValueError("MOEX candleborders payload is missing `borders` block")
    interval_map: dict[int, CandleBorder] = {}
    for row in _rows_to_dicts(borders_block):
        raw_interval = row.get("interval")
        raw_begin = row.get("begin")
        raw_end = row.get("end")
        if (
            isinstance(raw_interval, int)
            and isinstance(raw_begin, str)
            and isinstance(raw_end, str)
        ):
            interval_map[raw_interval] = CandleBorder(
                interval=raw_interval, begin=raw_begin, end=raw_end
            )

    missing = sorted(required_intervals - set(interval_map))
    if missing:
        missing_text = ", ".join(str(item) for item in missing)
        raise ValueError(
            f"MOEX candleborders payload is missing required intervals: {missing_text}"
        )
    return {interval: interval_map[interval] for interval in sorted(required_intervals)}


class MoexISSClient:
    def __init__(
        self,
        *,
        base_url: str = "https://iss.moex.com",
        timeout_seconds: float = 20.0,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.8,
        history_board_timeout_seconds: float | None = None,
        history_board_max_retries: int | None = None,
        history_board_retry_backoff_seconds: float | None = None,
        retry_jitter_ratio: float = DEFAULT_RETRY_JITTER_RATIO,
        user_agent: str = "trading-advisor-3000/moex-raw-ingest",
        candle_chunk_days_by_interval: dict[int, int] | None = None,
        min_candle_split_span_days: int = DEFAULT_MIN_CANDLE_SPLIT_SPAN_DAYS,
        request_event_hook: Callable[[dict[str, Any]], None] | None = None,
        response_capture: Callable[[dict[str, Any], bytes], None] | None = None,
        max_response_bytes: int | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.history_board_timeout_seconds = max(
            timeout_seconds,
            float(
                DEFAULT_HISTORY_BOARD_TIMEOUT_SECONDS
                if history_board_timeout_seconds is None
                else history_board_timeout_seconds
            ),
        )
        self.history_board_max_retries = max(
            max_retries,
            int(
                DEFAULT_HISTORY_BOARD_MAX_RETRIES
                if history_board_max_retries is None
                else history_board_max_retries
            ),
        )
        self.history_board_retry_backoff_seconds = max(
            retry_backoff_seconds,
            float(
                DEFAULT_HISTORY_BOARD_RETRY_BACKOFF_SECONDS
                if history_board_retry_backoff_seconds is None
                else history_board_retry_backoff_seconds
            ),
        )
        if retry_jitter_ratio < 0:
            raise ValueError("retry_jitter_ratio must be >= 0")
        if min_candle_split_span_days < 2:
            raise ValueError("min_candle_split_span_days must be >= 2")
        self.retry_jitter_ratio = float(retry_jitter_ratio)
        self.min_candle_split_span_days = int(min_candle_split_span_days)
        self.user_agent = user_agent
        self.request_event_hook = request_event_hook
        if max_response_bytes is not None and (
            type(max_response_bytes) is not int or max_response_bytes <= 0
        ):
            raise ValueError("max_response_bytes must be a positive integer")
        self.response_capture = response_capture
        self.max_response_bytes = max_response_bytes
        merged_chunk_days = dict(DEFAULT_CANDLE_CHUNK_DAYS_BY_INTERVAL)
        if candle_chunk_days_by_interval:
            for interval, chunk_days in candle_chunk_days_by_interval.items():
                normalized_interval = int(interval)
                normalized_chunk_days = int(chunk_days)
                if normalized_chunk_days <= 0:
                    raise ValueError("candle_chunk_days_by_interval values must be > 0")
                merged_chunk_days[normalized_interval] = normalized_chunk_days
        self.candle_chunk_days_by_interval = merged_chunk_days

    def _emit_request_event(self, payload: dict[str, Any]) -> None:
        if self.request_event_hook is None:
            return
        event_payload = dict(payload)
        event_payload.setdefault("emitted_at_utc", _utc_now_iso())
        try:
            self.request_event_hook(event_payload)
        except Exception:
            return

    def _request_policy(
        self, *, operation: str, context: dict[str, Any]
    ) -> tuple[float, int, float]:
        timeout_seconds = float(self.timeout_seconds)
        max_retries = int(self.max_retries)
        retry_backoff_seconds = float(self.retry_backoff_seconds)
        if operation == "history_board_securities":
            timeout_seconds = float(self.history_board_timeout_seconds)
            page_start_raw = context.get("page_start", 0)
            try:
                page_start = int(page_start_raw)
            except (TypeError, ValueError):
                page_start = 0
            if page_start >= 400:
                timeout_seconds = max(timeout_seconds, self.history_board_timeout_seconds * 1.25)
            max_retries = int(self.history_board_max_retries)
            retry_backoff_seconds = float(self.history_board_retry_backoff_seconds)
        return timeout_seconds, max_retries, retry_backoff_seconds

    def _retry_sleep_seconds(self, *, retry_backoff_seconds: float, attempt: int) -> float:
        if retry_backoff_seconds <= 0:
            return 0.0
        base = retry_backoff_seconds * (2**attempt)
        jitter = (
            random.uniform(0.0, base * self.retry_jitter_ratio) if self.retry_jitter_ratio else 0.0
        )
        return base + jitter

    def _capture_response(self, response: Any, *, url: str, started_at: str, body: bytes) -> None:
        if self.response_capture is None:
            return
        try:
            headers = response.headers
            pairs = headers.raw_items() if hasattr(headers, "raw_items") else headers.items()
            self.response_capture(
                {
                    "request_url": url,
                    "final_url": response.geturl(),
                    "status": int(response.status),
                    "headers": list(pairs),
                    "request_started_at_utc": started_at,
                    "received_at_utc": _utc_now_iso(),
                },
                body,
            )
        except Exception as exc:
            raise MoexCaptureError("strict MOEX source capture failed") from exc

    def _read_response_bytes(self, response: Any) -> bytes:
        body = (
            response.read()
            if self.max_response_bytes is None
            else response.read(self.max_response_bytes + 1)
        )
        if self.max_response_bytes is not None and len(body) > self.max_response_bytes:
            raise MoexCaptureError("MOEX response exceeds the explicit byte budget")
        return body

    def _get_json(
        self,
        path: str,
        *,
        params: dict[str, str],
        event_context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        query = parse.urlencode(params)
        url = f"{self.base_url}{path}"
        if query:
            url = f"{url}?{query}"
        last_error: Exception | None = None
        context = dict(event_context or {})
        operation = str(context.get("operation", "http")).strip() or "http"
        timeout_seconds, max_retries, retry_backoff_seconds = self._request_policy(
            operation=operation,
            context=context,
        )
        for attempt in range(max_retries + 1):
            req = request.Request(url, headers={"User-Agent": self.user_agent})
            started = time.perf_counter()
            started_at = _utc_now_iso()
            try:
                with open_iss_request(req, timeout=timeout_seconds) as response:
                    content_type = str(
                        getattr(response, "headers", {}).get("Content-Type", "") or ""
                    ).strip()
                    raw_body = self._read_response_bytes(response)
                    self._capture_response(response, url=url, started_at=started_at, body=raw_body)
                body_text = (
                    raw_body.decode("utf-8", errors="replace")
                    if isinstance(raw_body, bytes)
                    else str(raw_body)
                )
                if content_type and "json" not in content_type.lower():
                    body_prefix = " ".join(body_text[:240].split())
                    if (
                        "Информация доступна только" in body_text
                        or "available only to" in body_text
                    ):
                        raise ValueError(
                            "MOEX ISS endpoint returned subscription-only HTML instead of JSON; "
                            f"content_type={content_type}; url={url}; body_prefix={body_prefix}"
                        )
                    raise ValueError(
                        "MOEX ISS endpoint returned non-JSON response; "
                        f"content_type={content_type}; url={url}; body_prefix={body_prefix}"
                    )
                payload = json.loads(body_text)
                if not isinstance(payload, dict):
                    raise ValueError(f"MOEX response must be JSON object: {url}")
                self._emit_request_event(
                    {
                        **context,
                        "event": "moex_http",
                        "status": "success",
                        "url": url,
                        "path": path,
                        "params": dict(params),
                        "attempt": attempt + 1,
                        "attempt_limit": max_retries + 1,
                        "timeout_seconds": timeout_seconds,
                        "retry_backoff_seconds": retry_backoff_seconds,
                        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                    }
                )
                return payload
            except (
                HTTPError,
                URLError,
                TimeoutError,
                OSError,
                json.JSONDecodeError,
                ValueError,
            ) as exc:
                if isinstance(exc, HTTPError) and self.response_capture is not None:
                    self._capture_response(
                        exc,
                        url=url,
                        started_at=started_at,
                        body=self._read_response_bytes(exc),
                    )
                last_error = exc
                will_retry = attempt < max_retries
                retry_sleep_seconds = (
                    self._retry_sleep_seconds(
                        retry_backoff_seconds=retry_backoff_seconds,
                        attempt=attempt,
                    )
                    if will_retry
                    else 0.0
                )
                self._emit_request_event(
                    {
                        **context,
                        "event": "moex_http",
                        "status": "retry" if will_retry else "fail",
                        "url": url,
                        "path": path,
                        "params": dict(params),
                        "attempt": attempt + 1,
                        "attempt_limit": max_retries + 1,
                        "timeout_seconds": timeout_seconds,
                        "retry_backoff_seconds": retry_backoff_seconds,
                        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                        "retry_sleep_seconds": retry_sleep_seconds,
                    }
                )
                if attempt >= max_retries:
                    break
                time.sleep(retry_sleep_seconds)
        assert last_error is not None
        raise MoexRequestError(
            url=url, params=params, attempts=max_retries + 1, last_error=last_error
        ) from last_error

    def fetch_candleborders(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        required_intervals: set[int],
    ) -> dict[int, CandleBorder]:
        path = f"/iss/engines/{engine}/markets/{market}/boards/{board}/securities/{secid}/candleborders.json"
        payload = self._get_json(
            path,
            params={"iss.meta": "off"},
            event_context={
                "operation": "candleborders",
                "engine": engine,
                "market": market,
                "board": board,
                "secid": secid,
                "required_intervals": sorted(required_intervals),
            },
        )
        return select_interval_borders(payload, required_intervals=required_intervals)

    def _fetch_candles_page(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
        start: int,
    ) -> list[MoexCandle]:
        path = (
            f"/iss/engines/{engine}/markets/{market}/boards/{board}/securities/{secid}/candles.json"
        )
        params = {
            "iss.meta": "off",
            "interval": str(interval),
            "from": date_from.isoformat(),
            "till": date_till.isoformat(),
            "start": str(start),
        }
        payload = self._get_json(
            path,
            params=params,
            event_context={
                "operation": "candles_page",
                "engine": engine,
                "market": market,
                "board": board,
                "secid": secid,
                "interval": interval,
                "window_from": date_from.isoformat(),
                "window_till": date_till.isoformat(),
                "page_start": start,
            },
        )
        block = payload.get("candles")
        if not isinstance(block, dict):
            raise ValueError(f"MOEX candles payload is missing `candles` block for {secid}")

        page: list[MoexCandle] = []
        for row in _rows_to_dicts(block):
            raw_open = row.get("open")
            raw_close = row.get("close")
            raw_high = row.get("high")
            raw_low = row.get("low")
            raw_volume = row.get("volume")
            raw_begin = row.get("begin")
            raw_end = row.get("end")
            if not isinstance(raw_begin, str) or not isinstance(raw_end, str):
                continue
            if not all(
                isinstance(value, (int, float))
                for value in (raw_open, raw_close, raw_high, raw_low)
            ):
                continue
            if not isinstance(raw_volume, int):
                continue
            page.append(
                MoexCandle(
                    open=float(raw_open),
                    close=float(raw_close),
                    high=float(raw_high),
                    low=float(raw_low),
                    volume=int(raw_volume),
                    begin=raw_begin,
                    end=raw_end,
                )
            )
        self._emit_request_event(
            {
                "event": "moex_candles_page",
                "status": "parsed",
                "engine": engine,
                "market": market,
                "board": board,
                "secid": secid,
                "interval": interval,
                "window_from": date_from.isoformat(),
                "window_till": date_till.isoformat(),
                "page_start": start,
                "row_count": len(page),
            }
        )
        return page

    def _iter_candles_chunk(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
    ) -> Iterator[MoexCandle]:
        start = 0
        while True:
            page = self._fetch_candles_page(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=date_from,
                date_till=date_till,
                start=start,
            )
            if not page:
                break
            for candle in page:
                yield candle
            start += len(page)

    def _iter_candles_chunk_resilient(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
    ) -> Iterator[MoexCandle]:
        try:
            yield from self._iter_candles_chunk(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=date_from,
                date_till=date_till,
            )
            return
        except MoexRequestError as exc:
            span_days = (date_till - date_from).days + 1
            if date_from >= date_till or span_days < self.min_candle_split_span_days:
                self._emit_request_event(
                    {
                        "event": "moex_candles_chunk",
                        "status": "fail",
                        "engine": engine,
                        "market": market,
                        "board": board,
                        "secid": secid,
                        "interval": interval,
                        "window_from": date_from.isoformat(),
                        "window_till": date_till.isoformat(),
                        "error_type": exc.last_error_type,
                        "error": exc.last_error_message,
                    }
                )
                raise

            left_span_days = max(span_days // 2, 1)
            left_till = min(date_till, date_from + timedelta(days=left_span_days - 1))
            right_from = left_till + timedelta(days=1)
            if right_from > date_till:
                raise
            self._emit_request_event(
                {
                    "event": "moex_candles_chunk_split",
                    "status": "split",
                    "reason": "request_failure",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "secid": secid,
                    "interval": interval,
                    "window_from": date_from.isoformat(),
                    "window_till": date_till.isoformat(),
                    "split_left_till": left_till.isoformat(),
                    "split_right_from": right_from.isoformat(),
                    "span_days": span_days,
                    "error_type": exc.last_error_type,
                    "error": exc.last_error_message,
                }
            )
            yield from self._iter_candles_chunk_resilient(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=date_from,
                date_till=left_till,
            )
            yield from self._iter_candles_chunk_resilient(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=right_from,
                date_till=date_till,
            )

    def iter_candles(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
    ) -> Iterator[MoexCandle]:
        chunk_days = self.candle_chunk_days_by_interval.get(interval)
        if chunk_days is None:
            chunk_days = max((date_till - date_from).days + 1, 1)
        for window_from, window_till in _iter_date_windows(
            date_from, date_till, chunk_days=chunk_days
        ):
            self._emit_request_event(
                {
                    "event": "moex_candles_chunk",
                    "status": "scheduled",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "secid": secid,
                    "interval": interval,
                    "window_from": window_from.isoformat(),
                    "window_till": window_till.isoformat(),
                    "chunk_days": chunk_days,
                }
            )
            yield from self._iter_candles_chunk_resilient(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=window_from,
                date_till=window_till,
            )

    def fetch_candles(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
    ) -> list[MoexCandle]:
        return list(
            self.iter_candles(
                engine=engine,
                market=market,
                board=board,
                secid=secid,
                interval=interval,
                date_from=date_from,
                date_till=date_till,
            )
        )

    def iter_candle_source_rows(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
        interval: int,
        date_from: date,
        date_till: date,
        max_pages: int = 100,
    ) -> Iterator[dict[str, Any]]:
        """Yield lossless source rows, including null/fractional volume and ISS value.

        The source row count owns pagination. Invalid block shapes, repeated pages,
        and an exhausted request budget fail explicitly instead of truncating data.
        Legacy typed futures candle parsing remains a separate, unchanged API.
        """
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages <= 0:
            raise ValueError("max_pages must be a positive integer")
        if date_from > date_till:
            raise ValueError("date_from must not follow date_till")
        if isinstance(interval, bool) or not isinstance(interval, int) or interval <= 0:
            raise ValueError("interval must be a positive integer")
        path = (
            f"/iss/engines/{engine}/markets/{market}/boards/{board}/securities/{secid}/candles.json"
        )
        seen_pages: set[str] = set()
        start = 0
        for _ in range(max_pages):
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "interval": str(interval),
                    "from": date_from.isoformat(),
                    "till": date_till.isoformat(),
                    "start": str(start),
                },
                event_context={
                    "operation": "candle_source_rows",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "secid": secid,
                    "interval": interval,
                    "page_start": start,
                },
            )
            block = payload.get("candles")
            if not isinstance(block, dict):
                raise ValueError(f"MOEX candles block missing for {secid}")
            columns, data = block.get("columns"), block.get("data")
            if (
                not isinstance(columns, list)
                or not columns
                or any(not isinstance(name, str) or not name for name in columns)
                or len(set(columns)) != len(columns)
                or not isinstance(data, list)
            ):
                raise ValueError(f"MOEX candles columns/data shape invalid for {secid}")
            if any(not isinstance(row, list) or len(row) != len(columns) for row in data):
                raise ValueError(f"MOEX candles row shape invalid for {secid}")
            if not data:
                return
            fingerprint = hashlib.sha256(
                json.dumps([columns, data], sort_keys=True, ensure_ascii=True).encode("utf-8")
            ).hexdigest()
            if fingerprint in seen_pages:
                raise ValueError(f"MOEX candles repeated page for {secid} at start={start}")
            seen_pages.add(fingerprint)
            self._emit_request_event(
                {
                    "event": "moex_candle_source_rows_page",
                    "status": "parsed",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "secid": secid,
                    "interval": interval,
                    "page_start": start,
                    "row_count": len(data),
                }
            )
            for row in data:
                yield dict(zip(columns, row, strict=True))
            start += len(data)
        raise ValueError(f"MOEX candles max_pages={max_pages} exhausted for {secid}")

    def fetch_history_board_securities(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        trade_date: date,
    ) -> list[HistorySecurity]:
        path = f"/iss/history/engines/{engine}/markets/{market}/boards/{board}/securities.json"
        start = 0
        securities: list[HistorySecurity] = []
        while True:
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "date": trade_date.isoformat(),
                    "start": str(start),
                },
                event_context={
                    "operation": "history_board_securities",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "trade_date": trade_date.isoformat(),
                    "page_start": start,
                },
            )
            block = payload.get("history")
            if not isinstance(block, dict):
                raise ValueError(
                    f"MOEX history payload is missing `history` block for {board} {trade_date.isoformat()}"
                )

            page: list[HistorySecurity] = []
            for row in _rows_to_dicts(block):
                secid = str(row.get("SECID", "")).strip()
                boardid = str(row.get("BOARDID", "")).strip()
                tradedate = str(row.get("TRADEDATE", "")).strip()
                if not secid or not boardid or not tradedate:
                    continue
                shortname = str(row.get("SHORTNAME", "")).strip()
                assetcode = str(row.get("ASSETCODE", "")).strip()
                raw_volume = row.get("VOLUME")
                raw_numtrades = row.get("NUMTRADES")
                volume = (
                    int(raw_volume)
                    if isinstance(raw_volume, (int, float)) and not isinstance(raw_volume, bool)
                    else 0
                )
                numtrades = (
                    int(raw_numtrades)
                    if isinstance(raw_numtrades, (int, float))
                    and not isinstance(raw_numtrades, bool)
                    else 0
                )
                page.append(
                    HistorySecurity(
                        boardid=boardid,
                        tradedate=tradedate,
                        secid=secid,
                        shortname=shortname,
                        assetcode=assetcode,
                        volume=max(0, volume),
                        numtrades=max(0, numtrades),
                        payload=dict(row),
                    )
                )

            if not page:
                break
            self._emit_request_event(
                {
                    "event": "moex_history_page",
                    "status": "parsed",
                    "engine": engine,
                    "market": market,
                    "board": board,
                    "trade_date": trade_date.isoformat(),
                    "page_start": start,
                    "row_count": len(page),
                }
            )
            securities.extend(page)
            start += len(page)
        return securities

    def fetch_security_snapshot(
        self,
        *,
        engine: str,
        market: str,
        board: str,
        secid: str,
    ) -> dict[str, Any]:
        path = f"/iss/engines/{engine}/markets/{market}/boards/{board}/securities/{secid}.json"
        payload = self._get_json(
            path,
            params={"iss.meta": "off"},
            event_context={
                "operation": "security_snapshot",
                "engine": engine,
                "market": market,
                "board": board,
                "secid": secid,
            },
        )
        block = payload.get("securities")
        if not isinstance(block, dict):
            raise ValueError(f"MOEX securities payload is missing `securities` block for {secid}")
        rows = _rows_to_dicts(block)
        if not rows:
            raise ValueError(f"MOEX securities payload has no rows for {secid}")
        return rows[0]

    def fetch_futures_contract_securities(self) -> list[dict[str, Any]]:
        path = "/iss/engines/futures/markets/forts/securities.json"
        start = 0
        rows: list[dict[str, Any]] = []
        while True:
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "iss.only": "securities",
                    "start": str(start),
                },
                event_context={
                    "operation": "futures_contract_securities",
                    "page_start": start,
                },
            )
            block = payload.get("securities")
            if not isinstance(block, dict):
                raise ValueError("MOEX futures securities payload is missing `securities` block")
            page = _rows_to_dicts(block)
            if not page:
                break
            rows.extend(page)
            self._emit_request_event(
                {
                    "event": "moex_futures_contract_securities_page",
                    "status": "parsed",
                    "page_start": start,
                    "row_count": len(page),
                }
            )
            cursor_block = payload.get("securities.cursor")
            if not isinstance(cursor_block, dict):
                break
            start += len(page)
        return rows

    def fetch_futures_contract_snapshot(self) -> FuturesContractSnapshot:
        """Keep current parameters bound to the trading day supplied on their ISS pages."""
        path = "/iss/engines/futures/markets/forts/securities.json"
        rows, pages = [], []
        session = None
        calendar = None
        start = 0
        while True:
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "iss.only": "securities,dataversion",
                    "start": str(start),
                },
                event_context={"operation": "futures_contract_snapshot", "page_start": start},
            )
            block, version = payload.get("securities"), payload.get("dataversion")
            if not isinstance(block, dict) or not isinstance(version, dict):
                raise ValueError("current source session requires securities and dataversion")
            contexts = _source_session_rows(version)
            if len(contexts) != 1:
                raise ValueError("current source session requires exactly one dataversion row")
            context = contexts[0]
            value = context.get("trade_date")
            session_value = context.get("trade_session_date", value)
            try:
                trade_date = date.fromisoformat(value)
                session_date = date.fromisoformat(session_value)
            except (TypeError, ValueError) as exc:
                raise ValueError("current source session requires a canonical trade_date") from exc
            if value != trade_date.isoformat() or session_value != session_date.isoformat():
                raise ValueError("current source session dates conflict or are not canonical")
            data_version, seqnum = context.get("data_version"), context.get("seqnum")
            if (
                type(data_version) is not int
                or data_version < 0
                or type(seqnum) is not int
                or seqnum < 0
            ):
                raise ValueError("current source session requires actual data_version and seqnum")
            key = (trade_date, data_version, session_date)
            if session is not None and key != session:
                raise ValueError("current source session changed across securities pages")
            if pages and seqnum < pages[-1]["dataversion"]["seqnum"]:
                raise ValueError("current source session sequence moved backwards")
            if session is None and trade_date != session_date:
                calendar = self._weekend_session(trade_date, session_date)
            session = key
            pages.append(
                {
                    "page_start": start,
                    "dataversion": dict(context),
                    **({"session_calendar": calendar} if calendar is not None else {}),
                    "securities_sha256": hashlib.sha256(
                        json.dumps(
                            block,
                            sort_keys=True,
                            ensure_ascii=False,
                            separators=(",", ":"),
                            allow_nan=False,
                        ).encode()
                    ).hexdigest(),
                }
            )
            page = _source_session_rows(block)
            rows.extend(page)
            if not page or not isinstance(payload.get("securities.cursor"), dict):
                break
            start += len(page)
        return FuturesContractSnapshot(tuple(rows), session[0], tuple(pages))

    def _weekend_session(self, trade_date: date, session_date: date) -> dict[str, Any]:
        payload = self._get_json(
            "/iss/apps/calendar/events.json",
            params={"iss.meta": "off", "iss.only": "off_days", "year": str(trade_date.year)},
            event_context={
                "operation": "futures_weekend_session",
                "trade_date": trade_date.isoformat(),
            },
        )
        records = [
            row
            for row in _source_session_rows(payload.get("off_days") or {})
            if row.get("date") == trade_date.isoformat() and row.get("engine") == "futures"
        ]
        if len(records) == 1:
            row = records[0]
            if (
                row.get("reason") == "W"
                and type(row.get("is_traded")) is int
                and row["is_traded"] == 1
                and session_date > trade_date
                and row.get("trade_session_date") == session_date.isoformat()
            ):
                return row
        raise ValueError(
            f"current source session lacks an open futures calendar match: {trade_date} -> {session_date}"
        )

    def fetch_futures_indicative_rates(
        self,
        *,
        date_from: date,
        date_till: date,
    ) -> list[dict[str, Any]]:
        path = "/iss/statistics/engines/futures/markets/indicativerates/securities.json"
        rows: list[dict[str, Any]] = []
        current = date_from
        while current <= date_till:
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "date": current.isoformat(),
                },
                event_context={
                    "operation": "futures_indicative_rates",
                    "trade_date": current.isoformat(),
                    "date_from": date_from.isoformat(),
                    "date_till": date_till.isoformat(),
                },
            )
            block = payload.get("securities")
            if not isinstance(block, dict):
                raise ValueError("MOEX indicative rates payload is missing `securities` block")
            rows.extend(_rows_to_dicts(block))
            current += timedelta(days=1)
        return rows

    def fetch_futures_rms_limits(self, *, trade_date: date) -> list[dict[str, Any]]:
        path = "/iss/rms/engines/futures/objects/limits.json"
        payload = self._get_json(
            path,
            params={
                "iss.meta": "off",
                "date": trade_date.isoformat(),
                "lang": "en",
            },
            event_context={
                "operation": "futures_rms_limits",
                "trade_date": trade_date.isoformat(),
            },
        )
        block = payload.get("limits")
        if not isinstance(block, dict):
            raise ValueError("MOEX RMS limits payload is missing `limits` block")
        rows = _source_session_rows(block)
        if not {"assetcode", "tradedate", "mr1"} <= set(block["columns"]):
            raise ValueError("MOEX RMS limits payload has missing source columns")
        return rows

    def fetch_futures_rms_staticparams(self, *, trade_date: date) -> list[dict[str, Any]]:
        path = "/iss/rms/engines/futures/objects/staticparams.json"
        payload = self._get_json(
            path,
            params={
                "iss.meta": "off",
                "date": trade_date.isoformat(),
                "lang": "en",
            },
            event_context={
                "operation": "futures_rms_staticparams",
                "trade_date": trade_date.isoformat(),
            },
        )
        block = payload.get("staticparams")
        if not isinstance(block, dict):
            raise ValueError("MOEX RMS staticparams payload is missing `staticparams` block")
        rows = _source_session_rows(block)
        if not {"assetcode", "tradedate", "radius"} <= set(block["columns"]):
            raise ValueError("MOEX RMS staticparams payload has missing source columns")
        return rows

    def fetch_futures_session_schedule(
        self,
        *,
        date_from: date,
        date_till: date,
    ) -> list[FuturesSessionScheduleRow]:
        path = "/iss/calendars/futures/session.json"
        start = 0
        rows: list[FuturesSessionScheduleRow] = []
        while True:
            payload = self._get_json(
                path,
                params={
                    "iss.meta": "off",
                    "iss.only": "session_schedule",
                    "from": date_from.isoformat(),
                    "till": date_till.isoformat(),
                    "start": str(start),
                },
                event_context={
                    "operation": "futures_session_schedule",
                    "date_from": date_from.isoformat(),
                    "date_till": date_till.isoformat(),
                    "page_start": start,
                },
            )
            block = payload.get("session_schedule")
            if not isinstance(block, dict):
                raise ValueError(
                    "MOEX futures calendar payload is missing `session_schedule` block"
                )

            page: list[FuturesSessionScheduleRow] = []
            for row in _rows_to_dicts(block):
                tradedate = str(row.get("tradedate") or row.get("TRADEDATE") or "").strip()
                session_type = str(row.get("type") or row.get("TYPE") or "").strip()
                time_from = str(row.get("time_from") or row.get("TIME_FROM") or "").strip()
                time_till = str(row.get("time_till") or row.get("TIME_TILL") or "").strip()
                if not tradedate or not session_type or not time_from or not time_till:
                    continue
                page.append(
                    FuturesSessionScheduleRow(
                        tradedate=tradedate,
                        secid=str(row.get("secid") or row.get("SECID") or "-").strip() or "-",
                        boardid=str(row.get("boardid") or row.get("BOARDID") or "-").strip() or "-",
                        session_type=session_type,
                        time_from=time_from,
                        time_till=time_till,
                        updatetime=str(
                            row.get("updatetime") or row.get("UPDATETIME") or ""
                        ).strip(),
                        payload=dict(row),
                    )
                )

            if not page:
                break
            self._emit_request_event(
                {
                    "event": "moex_futures_session_schedule_page",
                    "status": "parsed",
                    "date_from": date_from.isoformat(),
                    "date_till": date_till.isoformat(),
                    "page_start": start,
                    "row_count": len(page),
                }
            )
            rows.extend(page)
            start += len(page)
        return rows
