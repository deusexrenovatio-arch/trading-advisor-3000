from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from decimal import Decimal
from itertools import accumulate
from math import floor, isfinite
from typing import TYPE_CHECKING, Mapping, Sequence, TypedDict

import pandas as pd

from trading_advisor_3000.product_plane.common.economics_contract import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
)

if TYPE_CHECKING:
    from ..market import Market

MONEY_MODEL_VERSION = "futures_trade_ledger.v4"
MONEY_SOURCE = "research_bar_views.execution_economics<-canonical_contract_economics"
MONEY_DATA_CONNECTORS: dict[str, str] = {
    "execution_bar_view": "research_bar_views",
    "contract_economics": "canonical_contract_economics",
}
MONEY_EQUITY_MODE = "trade_exit_and_open_mark"
SIZING_MODE_RISK_PER_TRADE = "risk_per_trade"
_HISTORY_PREFIX = "historical-go-v1-"
_published: ContextVar[Market | None] = ContextVar("published_market", default=None)
_history: ContextVar[str | None] = ContextVar("historical_margin_dataset", default=None)


@contextmanager
def historical_margin_run(dataset_version: str) -> Iterator[None]:
    """Scope offline money and artifact identities to one verified dataset pin."""
    if not isinstance(dataset_version, str) or not re.fullmatch(
        _HISTORY_PREFIX + r"[0-9a-f]{64}", dataset_version
    ):
        raise ValueError("invalid historical dataset_version")
    token = _history.set(dataset_version)
    try:
        yield
    finally:
        _history.reset(token)


def is_historical_margin_run() -> bool:
    return _history.get() is not None


def require_margin_dataset(dataset_version: str) -> None:
    pinned = _history.get()
    if pinned is not None:
        expected = "daily-oi-msk-bf5bc36a" if _published.get() is not None else pinned
        if dataset_version != expected:
            raise ValueError("dataset_version differs from historical margin pin")
    elif isinstance(dataset_version, str) and dataset_version.strip().lower().startswith(
        _HISTORY_PREFIX
    ):
        raise ValueError("historical dataset_version requires an offline margin run")


def current_money_model_version() -> str:
    pin = _history.get()
    return f"{MONEY_MODEL_VERSION}.{pin}" if pin else MONEY_MODEL_VERSION


def current_money_source() -> str:
    pin = _history.get()
    return f"research_bar_views.execution_economics<-{pin}" if pin else MONEY_SOURCE


class MoneyModelError(ValueError):
    def __init__(self, failure_code: str, message: str) -> None:
        super().__init__(f"{failure_code}: {message}")
        self.failure_code = failure_code


class EntryMarginExceeded(MoneyModelError):
    """Only the initiating order can be resubmitted at a smaller quantity."""

    def __init__(self, column: int | None, bar: int, limit: int, margin: float) -> None:
        super().__init__("MONEY_MARGIN_BREACH", "entry exceeds realized margin capacity")
        self.column = column
        self.bar = bar
        self.limit = limit
        self.margin = margin

    def rejection(self, column: object, ts: object) -> dict[str, object]:
        return _rejection_event(
            column,
            ts=ts,
            failure_code="MONEY_SIZE_REJECTED",
            reason="realized balance cannot fund one contract at entry",
        )


@dataclass(frozen=True)
class ExecutionEconomics:
    tick_size: float
    tick_value: float
    tick_value_currency: float
    fx_rate_to_rub: float
    lot_size: float
    initial_margin: float
    notional_value: float
    currency: str = "RUB"
    commission_per_contract: float = 0.0
    slippage_ticks: float = 0.0
    money_model_version: str = field(default_factory=current_money_model_version)
    money_source: str = field(default_factory=current_money_source)
    source_model_version: str = ""


@dataclass(frozen=True)
class MoneySizingConfig:
    risk_per_trade_pct: float = 0.01
    max_contracts: int | None = None
    max_margin_fraction: float | None = 1.0

    def __post_init__(self) -> None:
        if not isfinite(self.risk_per_trade_pct) or self.risk_per_trade_pct <= 0:
            raise ValueError("risk_per_trade_pct must be positive")
        if self.max_contracts is not None and (
            type(self.max_contracts) is not int or self.max_contracts <= 0
        ):
            raise ValueError("max_contracts must be positive when provided")
        if self.max_margin_fraction is not None and (
            not isfinite(self.max_margin_fraction) or self.max_margin_fraction <= 0
        ):
            raise ValueError("max_margin_fraction must be positive when provided")


@dataclass(frozen=True)
class MoneyPreparedSurface:
    entries: pd.DataFrame
    short_entries: pd.DataFrame
    size: pd.DataFrame
    risk_cash: pd.DataFrame
    risk_per_contract: pd.DataFrame
    margin_required: pd.DataFrame
    rejection_events: tuple[dict[str, object], ...] = field(default_factory=tuple)


class MoneyMetrics(TypedDict):
    net_pnl: float
    fees_paid: float
    slippage_paid: float
    profit_factor: float | None
    win_rate: float
    avg_trade: float
    total_return: float
    max_drawdown: float
    max_drawdown_cash: float
    trade_count: int
    money_model_version: str
    money_source: str
    sizing_mode: str
    equity_mode: str


@dataclass(frozen=True)
class MoneyTradeLedger:
    trade_rows: tuple[dict[str, object], ...]
    aggregate_metrics: MoneyMetrics
    equity_points: tuple[tuple[int, float], ...] = ()


def execution_economics_from_row(
    row: Mapping[str, object],
    *,
    entry_price: float,
    commission_per_contract: float,
    slippage_ticks: float,
) -> ExecutionEconomics:
    step_price_rub = _positive(row.get("execution_step_price_rub"), "execution_step_price_rub")
    lot_size = _positive(row.get("execution_lot_volume"), "execution_lot_volume")
    tick_value_currency = _positive(
        row.get("execution_tick_value_currency"), "execution_tick_value_currency"
    )
    initial_margin = _positive(
        row.get("execution_margin_required_estimate"),
        "execution_margin_required_estimate",
    )
    tick_size = _positive(row.get("execution_min_step"), "execution_min_step")
    fx_rate = _positive(row.get("execution_fx_rate_to_rub"), "execution_fx_rate_to_rub")
    expected = _history.get() or MOEX_CONTRACT_ECONOMICS_MODEL_VERSION
    if str(row.get("economics_model_version")) != expected:
        raise MoneyModelError("MONEY_MODEL_MISMATCH", "unsupported economics_model_version")
    notional_value = _positive(entry_price, "entry_price") * (step_price_rub / tick_size)
    return ExecutionEconomics(
        tick_size=tick_size,
        tick_value=step_price_rub,
        tick_value_currency=tick_value_currency,
        fx_rate_to_rub=fx_rate,
        lot_size=lot_size,
        initial_margin=initial_margin,
        notional_value=_positive(notional_value, "notional_value"),
        commission_per_contract=_number(
            commission_per_contract, "commission_per_contract", allow_zero=True
        ),
        slippage_ticks=_number(slippage_ticks, "slippage_ticks", allow_zero=True),
        source_model_version=expected,
    )


def prepare_money_surface(
    *,
    entries: pd.DataFrame,
    short_entries: pd.DataFrame,
    close: pd.DataFrame,
    sl_stop: pd.DataFrame,
    metadata_by_instrument: Mapping[str, pd.DataFrame],
    initial_cash: float,
    sizing_config: MoneySizingConfig,
    commission_per_contract: float,
    slippage_ticks: float,
    default_size: float,
) -> MoneyPreparedSurface:
    cleaned_entries = entries.copy()
    cleaned_short_entries = short_entries.copy()
    size = pd.DataFrame(default_size, index=entries.index, columns=entries.columns, dtype=float)
    risk_cash_frame = pd.DataFrame(0.0, index=entries.index, columns=entries.columns, dtype=float)
    risk_per_contract_frame = pd.DataFrame(
        0.0, index=entries.index, columns=entries.columns, dtype=float
    )
    margin_required_frame = pd.DataFrame(
        0.0, index=entries.index, columns=entries.columns, dtype=float
    )
    rejection_events: list[dict[str, object]] = []
    capital = Decimal(str(_positive(initial_cash, "initial_cash")))
    budget = capital * Decimal(str(sizing_config.risk_per_trade_pct))
    risk_cash = _positive(float(budget), "risk_cash")

    for column in entries.columns:
        instrument_id = _column_instrument_id(column)
        metadata = metadata_by_instrument.get(instrument_id)
        for bar_index, is_entry in enumerate(
            (entries[column].astype(bool) | short_entries[column].astype(bool)).to_numpy()
        ):
            if not bool(is_entry):
                continue
            ts = entries.index[bar_index]
            try:
                entry_price = _positive(close[column].iloc[bar_index], "entry_price")
                stop_pct = _positive(sl_stop[column].iloc[bar_index], "sl_stop")
                economics = execution_economics_from_row(
                    _metadata_at(metadata, bar_index, ts),
                    entry_price=entry_price,
                    commission_per_contract=commission_per_contract,
                    slippage_ticks=slippage_ticks,
                )
                # Preserve exact decimal budget boundaries before taking the integer floor.
                risk = (
                    Decimal(str(entry_price))
                    * Decimal(str(stop_pct))
                    * Decimal(str(economics.tick_value))
                    / Decimal(str(economics.tick_size))
                )
                risk_per_contract = float(risk)
                if risk_per_contract <= 0 or not isfinite(risk_per_contract):
                    raise MoneyModelError(
                        "MONEY_INVALID_RISK_PER_CONTRACT",
                        "risk_per_contract must be positive",
                    )
                qty = floor(budget / risk)
                if sizing_config.max_contracts is not None:
                    qty = min(qty, sizing_config.max_contracts)
                if sizing_config.max_margin_fraction is not None:
                    margin_cap = capital * Decimal(str(sizing_config.max_margin_fraction))
                    qty = min(qty, floor(margin_cap / Decimal(str(economics.initial_margin))))
                if qty < 1:
                    raise MoneyModelError("MONEY_SIZE_REJECTED", "resolved qty is below 1")
            except MoneyModelError as exc:
                cleaned_entries.at[ts, column] = False
                cleaned_short_entries.at[ts, column] = False
                rejection_events.append(
                    _rejection_event(column, ts=ts, failure_code=exc.failure_code, reason=str(exc))
                )
                continue

            size.at[ts, column] = float(qty)
            risk_cash_frame.at[ts, column] = risk_cash
            risk_per_contract_frame.at[ts, column] = risk_per_contract
            margin_required_frame.at[ts, column] = float(qty) * economics.initial_margin

    return MoneyPreparedSurface(
        entries=cleaned_entries.astype(bool),
        short_entries=cleaned_short_entries.astype(bool),
        size=size,
        risk_cash=risk_cash_frame,
        risk_per_contract=risk_per_contract_frame,
        margin_required=margin_required_frame,
        rejection_events=tuple(rejection_events),
    )


def execution_costs(
    economics: ExecutionEconomics,
    *,
    price: float,
    qty: float,
    fees_bps: float,
    slippage_bps: float,
) -> tuple[float, float]:
    """Ruble costs for one executed side at its native fill and effective tick."""
    fee = _number(fees_bps, "fees_bps", allow_zero=True)
    slip = _number(slippage_bps, "slippage_bps", allow_zero=True)
    if (fee and economics.commission_per_contract) or (slip and economics.slippage_ticks):
        raise MoneyModelError("MONEY_COST_CONFLICT", "multiple units for the same cost")
    notional = _positive(price, "price") * economics.tick_value / economics.tick_size
    qty = _positive(qty, "qty")
    return (
        qty * (notional * fee / 10_000 if fee else economics.commission_per_contract),
        qty
        * (notional * slip / 10_000 if slip else economics.slippage_ticks * economics.tick_value),
    )


def trade_ledger_from_vectorbt_records(
    *,
    records: Sequence[Mapping[str, object]],
    run_row: Mapping[str, object],
    index: Sequence[object],
    metadata_frame: pd.DataFrame | None,
    risk_cash_frame: pd.Series | None,
    risk_per_contract_frame: pd.Series | None,
    margin_required_frame: pd.Series | None,
    commission_per_contract: float,
    slippage_ticks: float,
    fees_bps: float = 0.0,
    slippage_bps: float = 0.0,
) -> MoneyTradeLedger:
    rows: list[dict[str, object]] = []
    cash_by_exit: dict[int, float] = {}
    equity_points: list[tuple[int, float]] = []
    cumulative = 0.0
    initial_cash = _positive(run_row["initial_cash"], "initial_cash")
    # Vectorbt reports separate exit records for pieces of one position.
    # Track the total still held up to each partial exit against the same
    # initial-capital basis as sizing. No synthetic liquidation or margin loan.
    remaining: dict[int, float] = {}
    for record in records:
        key = _index(record, "entry_idx")
        remaining[key] = remaining.get(key, 0.0) + _positive(record.get("size"), "size")
    balance = capital_limit = Decimal(str(initial_cash))
    last_exit = -1
    current_entry = -1
    for record in sorted(
        records,
        key=lambda fill: (
            _index(fill, "exit_idx"),
            _index(fill, "entry_idx"),
            fill.get("status") != 1,
        ),
    ):
        entry_idx = _index(record, "entry_idx")
        exit_idx = _index(record, "exit_idx")
        if not 0 <= entry_idx <= exit_idx < len(index):
            raise MoneyModelError("MONEY_INVALID_FILL", "out-of-range trade indices")
        if record.get("direction") not in (0, 1) or record.get("status") not in (0, 1):
            raise MoneyModelError("MONEY_INVALID_FILL", "unknown trade direction or status")
        direction = "long" if record["direction"] == 0 else "short"
        status = "closed" if record["status"] == 1 else "open"
        qty = _positive(record.get("size"), "size")
        if not qty.is_integer():
            raise MoneyModelError("MONEY_INVALID_FILL", "quantity must be whole contracts")
        entry_price = _positive(record.get("entry_price"), "entry_price")
        exit_price = _positive(record.get("exit_price"), "exit_price")
        # One non-accumulating column. Reversals can close and enter at the same bar.
        partial = entry_idx == current_entry
        if not partial and entry_idx < last_exit:
            raise MoneyModelError("MONEY_INVALID_FILL", "overlapping positions")
        # A partial close changes the available balance for what remains from
        # that bar on. Test simultaneous closes as a group before an open mark.
        same_close = partial and last_exit == exit_idx and status == "closed"
        current_entry = entry_idx
        # Size from the entry regime and earlier realized cash only. The later
        # holding peak can invalidate a trade but must never resize its entry.
        initial_row = _metadata_at(metadata_frame, entry_idx, index[entry_idx])
        initial = execution_economics_from_row(
            initial_row,
            entry_price=entry_price,
            commission_per_contract=commission_per_contract,
            slippage_ticks=slippage_ticks,
        )
        if not partial:
            capacity = max(Decimal(0), min(balance, capital_limit))
            margin = Decimal(str(initial.initial_margin))
            if margin * Decimal(str(remaining[entry_idx])) > capacity:
                raise EntryMarginExceeded(
                    _index(record, "col") if "col" in record else None,
                    entry_idx,
                    int(capacity // margin),
                    initial.initial_margin,
                )
        economics, end, movement, peak, held_peak, method = _value_native_leg(
            metadata_frame,
            index,
            entry_idx,
            exit_idx,
            entry_price,
            exit_price,
            commission_per_contract,
            slippage_ticks,
            run_row,
            initial_row=initial_row,
            initial=initial,
            margin_start=last_exit if partial else entry_idx,
        )
        required = Decimal(str(held_peak)) * int(remaining[entry_idx])
        if not same_close and required > min(balance, capital_limit):
            raise MoneyModelError(
                "MONEY_MARGIN_BREACH", "observed position margin exceeds available capital"
            )
        remaining[entry_idx] -= qty
        gross_pnl = movement * (qty if direction == "long" else -qty)
        commission, slippage = execution_costs(
            economics, price=entry_price, qty=qty, fees_bps=fees_bps, slippage_bps=slippage_bps
        )
        if status == "closed":
            exit_fee, exit_slip = execution_costs(
                end, price=exit_price, qty=qty, fees_bps=fees_bps, slippage_bps=slippage_bps
            )
            commission += exit_fee
            slippage += exit_slip
        net_pnl = gross_pnl - commission - slippage
        last_exit = exit_idx
        if status == "closed":
            balance += Decimal(str(net_pnl))
        # A partial exit owns its own filled quantity, not the full planned position.
        margin_required = qty * economics.initial_margin
        risk_cash = _series_value(risk_cash_frame, entry_idx)
        risk_per_contract = _series_value(risk_per_contract_frame, entry_idx)
        return_on_margin = net_pnl / margin_required
        cash_by_exit[exit_idx] = cash_by_exit.get(exit_idx, 0.0) + net_pnl
        rows.append(
            {
                "trade_id": f"{run_row['backtest_run_id']}-TRD-{_index(record, 'id'):04d}",
                "side": direction,
                "status": status,
                "entry_price": entry_price,
                "exit_price": exit_price,
                "qty": qty,
                "gross_pnl": gross_pnl,
                "net_pnl": net_pnl,
                "commission": commission,
                "slippage": slippage,
                "risk_cash": risk_cash,
                "risk_per_contract": risk_per_contract,
                "risk_per_trade_pct": risk_cash / initial_cash if risk_cash is not None else None,
                "margin_required": margin_required,
                "return_on_margin": return_on_margin,
                "tick_size": economics.tick_size,
                "tick_value": economics.tick_value,
                "tick_value_currency": economics.tick_value_currency,
                "fx_rate_to_rub": economics.fx_rate_to_rub,
                "valuation_method": method,
                "exit_tick_value": end.tick_value,
                "exit_tick_size": end.tick_size,
                "peak_margin_required": peak * qty,
                "lot_size": economics.lot_size,
                "initial_margin": economics.initial_margin,
                "notional_value": economics.notional_value,
                "currency": economics.currency,
                "money_model_version": economics.money_model_version,
                "money_source": economics.money_source,
                "sizing_mode": SIZING_MODE_RISK_PER_TRADE,
                "equity_mode": MONEY_EQUITY_MODE,
                "source_model_version": economics.source_model_version,
            }
        )
    for bar, amount in sorted(cash_by_exit.items()):
        cumulative += amount
        equity_points.append((bar, cumulative))
    return MoneyTradeLedger(
        trade_rows=tuple(rows),
        equity_points=tuple(equity_points),
        aggregate_metrics=money_aggregate_metrics(
            rows,
            initial_cash=initial_cash,
            equity_points=equity_points,
        ),
    )


def money_aggregate_metrics(
    trade_rows: Sequence[Mapping[str, object]],
    *,
    initial_cash: float,
    equity_points: Sequence[tuple[int, float]] = (),
) -> MoneyMetrics:
    initial_cash = _positive(initial_cash, "initial_cash")
    net_values = [
        _number(row.get("net_pnl"), "net_pnl", allow_zero=True, signed=True) for row in trade_rows
    ]
    positive = [value for value in net_values if value > 0]
    negative = [value for value in net_values if value < 0]
    fees = sum(_number(row.get("commission"), "commission", allow_zero=True) for row in trade_rows)
    slippage = sum(_number(row.get("slippage"), "slippage", allow_zero=True) for row in trade_rows)
    net_pnl = sum(net_values)
    loss_abs = abs(sum(negative))
    profit_factor = sum(positive) / loss_abs if loss_abs > 0 else None
    trade_count = len(trade_rows)
    points = equity_points or tuple(enumerate(accumulate(net_values)))
    max_drawdown_cash, max_drawdown = _drawdowns(points, initial_cash)
    return {
        "net_pnl": net_pnl,
        "fees_paid": fees,
        "slippage_paid": slippage,
        "profit_factor": profit_factor,
        "win_rate": len(positive) / trade_count if trade_count else 0.0,
        "avg_trade": net_pnl / trade_count if trade_count else 0.0,
        "total_return": net_pnl / initial_cash,
        "max_drawdown": max_drawdown,
        "max_drawdown_cash": max_drawdown_cash,
        "trade_count": trade_count,
        "money_model_version": current_money_model_version(),
        "money_source": current_money_source(),
        "sizing_mode": SIZING_MODE_RISK_PER_TRADE,
        "equity_mode": MONEY_EQUITY_MODE,
    }


def _drawdowns(
    equity_points: Sequence[tuple[int, float]], initial_cash: float
) -> tuple[float, float]:
    peak = initial_cash
    largest_loss = largest_fraction = 0.0
    for _, cumulative in sorted(equity_points, key=lambda item: item[0]):
        balance = initial_cash + cumulative
        peak = max(peak, balance)
        loss = peak - balance
        largest_loss = max(largest_loss, loss)
        largest_fraction = max(largest_fraction, loss / peak)
    return largest_loss, largest_fraction


def _positive(value: object, field_name: str) -> float:
    return _number(value, field_name, allow_zero=False)


def _number(value: object, field_name: str, *, allow_zero: bool, signed: bool = False) -> float:
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError) as exc:
        raise MoneyModelError("MONEY_ECONOMICS_MISSING", f"{field_name} is required") from exc
    if (
        isinstance(value, bool)
        or not isfinite(number)
        or (not signed and number < 0)
        or (not allow_zero and number == 0)
    ):
        raise MoneyModelError("MONEY_ECONOMICS_MISSING", f"{field_name} is invalid")
    return number


def _index(record: Mapping[str, object], name: str) -> int:
    number = _number(record.get(name), name, allow_zero=True)
    if not number.is_integer():
        raise MoneyModelError("MONEY_INVALID_FILL", f"{name} must be an integer")
    return int(number)


def _timestamp(value: object, name: str) -> pd.Timestamp:
    try:
        stamp = pd.Timestamp(value)
        if pd.isna(stamp):
            raise ValueError("missing timestamp")
        return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
    except (ValueError, TypeError, OverflowError) as exc:
        raise MoneyModelError("MONEY_INVALID_INTERVAL", f"missing or invalid {name}") from exc


def execution_as_of_ts(row: Mapping[str, object], ts: object) -> pd.Timestamp:
    """Match the Research as-of join, including shortened sessions."""
    start = _timestamp(ts, "bar timestamp")
    if pd.isna(row.get("bar_end_ts")):
        return start
    end = _timestamp(row["bar_end_ts"], "bar_end_ts")
    if row.get("timeframe") != "1w" and pd.notna(row.get("session_close_ts")):
        end = min(end, _timestamp(row["session_close_ts"], "session_close_ts"))
    if end < start:
        raise MoneyModelError("MONEY_INVALID_INTERVAL", "execution close precedes bar timestamp")
    return end


def _metadata_at(frame: pd.DataFrame | None, bar: int, ts: object) -> Mapping[str, object]:
    if frame is None or frame.empty or not 0 <= bar < len(frame):
        raise MoneyModelError("MONEY_ECONOMICS_MISSING", "missing execution metadata")
    row = frame.iloc[bar].to_dict()
    start = _timestamp(row.get("economics_effective_from_ts"), "economics_effective_from_ts")
    end = row.get("economics_effective_to_ts")
    as_of = execution_as_of_ts(row, ts)
    if start > as_of or (pd.notna(end) and _timestamp(end, "economics_effective_to_ts") <= as_of):
        raise MoneyModelError("MONEY_INVALID_INTERVAL", "outside economics_effective_from_ts/to_ts")
    row["economics_effective_from_ts"] = start
    return row


def _series_value(series: pd.Series | None, bar_index: int) -> float | None:
    if series is None:
        return None
    if not 0 <= bar_index < len(series):
        raise MoneyModelError("MONEY_INVALID_FILL", "missing sizing metadata")
    return _positive(series.iloc[bar_index], "risk")


def _movement(start: float, end: float, economics: ExecutionEconomics) -> Decimal:
    # Unrounded Research sensitivity. Exchange VM can round the rate and payment separately.
    ticks = (Decimal(str(end)) - Decimal(str(start))) / Decimal(str(economics.tick_size))
    return ticks * Decimal(str(economics.tick_value))


def _value_native_leg(
    frame: pd.DataFrame | None,
    index: Sequence[object],
    first: int,
    last: int,
    entry: float,
    exit_price: float,
    fee: float,
    slip: float,
    run_row: Mapping[str, object],
    *,
    initial_row: Mapping[str, object],
    initial: ExecutionEconomics,
    margin_start: int,
) -> tuple[ExecutionEconomics, ExecutionEconomics, float, float, float, str]:
    prior, previous = initial_row, initial
    anchor, total, peak = entry, Decimal(0), initial.initial_margin
    held_peak = peak if margin_start == first else 0.0
    method = "constant_tick"
    market = _published.get()
    pin = _history.get()
    native = run_row.get("series_mode") == "contract"
    continuous = run_row.get("series_mode") == "continuous_front"
    # In a fixed contract series the OI front is informational. In a CF
    # series the active contract is the instrument that was actually traded.
    keys = ("contract_id",) if native else ("active_contract_id", "roll_epoch")
    for bar in range(first, last + 1):
        row = initial_row if bar == first else _metadata_at(frame, bar, index[bar])
        for key in keys:
            if key in initial_row or native or (continuous and key == "active_contract_id"):
                expected = run_row.get(key) if native else initial_row.get(key)
                actual = row.get(key, expected) if native else row.get(key)
                if (
                    pd.isna(expected)
                    or pd.isna(actual)
                    or not str(actual).strip()
                    or actual != expected
                ):
                    raise MoneyModelError("MONEY_CROSS_CONTRACT_TRADE", f"missing or changed {key}")
        if bar == first:
            continue
        points = market.settlements(prior, row, pin) if market is not None else (row,)
        for row in points:
            current = execution_economics_from_row(
                row,
                entry_price=entry,
                commission_per_contract=fee,
                slippage_ticks=slip,
            )
            peak = max(peak, current.initial_margin)
            if bar >= margin_start:
                held_peak = max(held_peak, current.initial_margin)
            boundary = row["economics_effective_from_ts"]
            changed = (previous.tick_size, previous.tick_value) != (
                current.tick_size,
                current.tick_value,
            )
            if changed or boundary != prior["economics_effective_from_ts"]:
                if boundary != _timestamp(
                    prior.get("economics_effective_to_ts"), "economics_effective_to_ts"
                ):
                    raise MoneyModelError(
                        "MONEY_INVALID_INTERVAL", "nonadjacent economics_effective_to_ts"
                    )
            if changed:
                # Research marks each period at its own effective rate, not the
                # eventual clearing W. The next observed settlement partitions the
                # movement; bar quotes cannot stand in for a missing boundary.
                settlement = _positive(
                    row.get("execution_last_settle_price"), "execution_last_settle_price"
                )
                total += _movement(anchor, settlement, previous)
                anchor, method = settlement, "effective_interval_estimate"
            prior, previous = row, current
    total += _movement(anchor, exit_price, previous)
    return initial, previous, float(total), peak, held_peak, method


def _column_instrument_id(column: object) -> str:
    if isinstance(column, tuple) and len(column) >= 5:
        return str(column[4])
    return str(column)


def _rejection_event(
    column: object, *, ts: object, failure_code: str, reason: str
) -> dict[str, object]:
    param_hash = str(column[3]) if isinstance(column, tuple) and len(column) >= 4 else ""
    instrument_id = _column_instrument_id(column)
    return {
        "ts": pd.Timestamp(ts).isoformat().replace("+00:00", "Z"),
        "param_hash": param_hash,
        "instrument_id": instrument_id,
        "failure_code": failure_code,
        "failure_reason": reason,
        "money_source": current_money_source(),
    }
