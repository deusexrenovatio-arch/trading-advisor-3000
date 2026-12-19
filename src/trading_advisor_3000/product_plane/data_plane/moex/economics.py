from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from numbers import Real
from typing import Any

from trading_advisor_3000.product_plane.common.economics_contract import (
    MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
)
from trading_advisor_3000.product_plane.data_plane.schemas.delta import (
    historical_data_delta_schema_manifest,
)

MOEX_MARGIN_BUFFER_POLICY_VERSION = "moex_margin_buffer_policy_none_v2"
MOEX_DEFAULT_RADIUS_PCT = 15.0

MOEX_ECONOMICS_RAW_TABLES = (
    "raw_moex_contract_securities",
    "raw_moex_indicative_fx_rates",
    "raw_moex_rms_limits",
    "raw_moex_rms_staticparams",
)
MOEX_ECONOMICS_CANONICAL_TABLES = (
    "canonical_fx_rates",
    "canonical_asset_risk_parameters",
    "canonical_contract_economics",
)

MOEX_USD_LINKED_ASSETS = frozenset(
    {
        "BR",
        "BRM",
        "GOLD",
        "GOLDM",
        "GL",
        "SILV",
        "SILVM",
        "NG",
        "NGM",
        "PLD",
        "PLT",
        "RTS",
        "RTSM",
        "SPYF",
        "NASD",
    }
)
MOEX_FX_LINKED_ASSETS = frozenset(
    {
        "SI",
        "USDRUBF",
        "ED",
        "EU",
        "EURRUBF",
        "CNY",
        "UCNY",
        "TRY",
        "GBPU",
        "AUDU",
        "UJPY",
    }
)
MOEX_FX_OR_USD_LINKED_ASSETS = frozenset(sorted(MOEX_USD_LINKED_ASSETS | MOEX_FX_LINKED_ASSETS))


@dataclass(frozen=True)
class MoexContractParameterRegime:
    rule_id: str
    assetcode: str
    effective_from: str
    effective_to: str
    min_step: float
    lot_volume: float
    quote_currency: str
    tick_value_quote: float
    source_document_id: str
    validation_method: str = "turnover"


_MOEX_2022_CONTRACT_PARAMETER_REGIMES = (
    MoexContractParameterRegime(
        "BR-2022-2026-v1",
        "BR",
        "2022-06-17",
        "2026-06-16",
        0.01,
        10.0,
        "USD",
        0.1,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "GOLD-2022-2026-v1",
        "GOLD",
        "2022-06-17",
        "2026-06-16",
        0.1,
        1.0,
        "USD",
        0.1,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "SILV-2022-2026-v1",
        "SILV",
        "2022-06-17",
        "2026-06-16",
        0.01,
        10.0,
        "USD",
        0.1,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "PLD-2022-2026-v1",
        "PLD",
        "2022-06-17",
        "2026-06-16",
        0.01,
        1.0,
        "USD",
        0.01,
        "moex-precious-metals-parameters",
    ),
    MoexContractParameterRegime(
        "PLT-2022-2026-v1",
        "PLT",
        "2022-06-17",
        "2026-06-16",
        0.1,
        1.0,
        "USD",
        0.1,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "NG-2022-2026-v1",
        "NG",
        "2022-06-17",
        "2026-06-16",
        0.001,
        100.0,
        "USD",
        0.1,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "SPYF-2022-2026-v1",
        "SPYF",
        "2022-06-17",
        "2026-06-16",
        0.01,
        1.0,
        "USD",
        0.01,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "NASD-2022-2026-v1",
        "NASD",
        "2022-06-17",
        "2026-06-16",
        1.0,
        41.0,
        "USD",
        0.01,
        "moex-n51134",
    ),
    MoexContractParameterRegime(
        "RTS-2022-2026-v1",
        "RTS",
        "2022-06-17",
        "2026-06-16",
        10.0,
        1.0,
        "USD",
        0.2,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "MIX-2022-2026-v1",
        "MIX",
        "2022-06-17",
        "2026-06-16",
        25.0,
        1.0,
        "RUB",
        25.0,
        "moex-productbook-2022",
    ),
    MoexContractParameterRegime(
        "MXI-2022-2026-v1",
        "MXI",
        "2022-06-17",
        "2026-06-16",
        0.05,
        1.0,
        "RUB",
        0.5,
        "moex-documents-10061",
    ),
    MoexContractParameterRegime(
        "RGBI-2022-2026-v1",
        "RGBI",
        "2022-06-17",
        "2026-06-16",
        1.0,
        1.0,
        "RUB",
        1.0,
        "moex-n41302",
    ),
    MoexContractParameterRegime(
        "WHEAT-2022-2026-v1",
        "WHEAT",
        "2022-06-17",
        "2026-06-16",
        10.0,
        1.0,
        "RUB",
        10.0,
        "moex-documents-24522",
    ),
)


# Bounded extension backed by archived specifications and the full turnover audit
# in docs/research/moex-futures-contract-parameter-history.md.
_MOEX_EARLY_PARAMETER_STARTS = {
    "BR": "2020-01-27",
    "GOLD": "2020-01-27",
    "SILV": "2020-01-27",
    "PLD": "2020-01-27",
    "PLT": "2020-01-27",
    "NG": "2020-02-03",
    "SPYF": "2021-05-25",
    "RTS": "2020-01-27",
    "MIX": "2020-01-27",
    "MXI": "2020-01-27",
    "RGBI": "2022-02-28",
}
MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES = _MOEX_2022_CONTRACT_PARAMETER_REGIMES + tuple(
    replace(
        rule,
        rule_id=f"{rule.assetcode}-pre2022-v1",
        effective_from=_MOEX_EARLY_PARAMETER_STARTS[rule.assetcode],
        effective_to="2022-06-16",
        source_document_id=f"{rule.source_document_id}+ta3000-parameter-audit-20260929",
    )
    for rule in _MOEX_2022_CONTRACT_PARAMETER_REGIMES
    if rule.assetcode in _MOEX_EARLY_PARAMETER_STARTS
)

# Separate audited intervals preserve the original 2020+ regime IDs and evidence.
_MOEX_PRE2020_PARAMETER_STARTS = {
    "BR": "2018-06-26",
    "GOLD": "2019-03-07",
    "SILV": "2019-03-07",
    "PLD": "2019-06-07",
    "PLT": "2019-06-07",
    "RTS": "2018-01-10",
    "MIX": "2019-03-07",
    "MXI": "2019-03-07",
}
MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES += tuple(
    replace(
        rule,
        rule_id=f"{rule.assetcode}-pre2020-v1",
        effective_from=_MOEX_PRE2020_PARAMETER_STARTS[rule.assetcode],
        effective_to="2020-01-26",
        source_document_id=f"{rule.source_document_id}+ta3000-early-audit-17ab91c2",
    )
    for rule in _MOEX_2022_CONTRACT_PARAMETER_REGIMES
    if rule.assetcode in _MOEX_PRE2020_PARAMETER_STARTS
)


def validate_contract_parameter_regimes(
    additional: tuple[MoexContractParameterRegime, ...] = (),
    *,
    registered: tuple[MoexContractParameterRegime, ...] | None = None,
) -> tuple[MoexContractParameterRegime, ...]:
    """Validate small configuration only, before native runtime acquisition."""
    if type(additional) is not tuple:
        raise TypeError("additional_contract_parameter_regimes must be tuple")
    baseline = MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES if registered is None else registered
    if type(baseline) is not tuple:
        raise TypeError("registered contract parameter regimes must be tuple")
    known_assets = {rule.assetcode for rule in MOEX_HISTORICAL_CONTRACT_PARAMETER_REGIMES}
    regimes = (*baseline, *additional)
    ids: set[str] = set()
    intervals: dict[str, list[tuple[date, date, str]]] = {}
    for rule in regimes:
        if type(rule) is not MoexContractParameterRegime:
            raise TypeError("contract parameter regime must be MoexContractParameterRegime")
        for name in (
            "rule_id",
            "assetcode",
            "quote_currency",
            "source_document_id",
            "validation_method",
        ):
            text = getattr(rule, name)
            if (
                type(text) is not str
                or not text
                or text != text.strip()
                or any(ord(char) < 32 or ord(char) == 127 for char in text)
            ):
                raise ValueError(f"{name} must be nonblank canonical text")
        if rule.assetcode != rule.assetcode.upper() or rule.assetcode not in known_assets:
            raise ValueError("assetcode must be canonical uppercase registered asset")
        if rule.quote_currency not in {"USD", "RUB"}:
            raise ValueError("unknown parameter quote_currency")
        if rule.validation_method not in {"turnover", "dated_official_tc"}:
            raise ValueError("unknown parameter validation_method")
        if rule.rule_id in ids:
            raise ValueError(f"duplicate parameter rule_id: {rule.rule_id}")
        ids.add(rule.rule_id)
        dates = []
        for name in ("effective_from", "effective_to"):
            text = getattr(rule, name)
            try:
                parsed = date.fromisoformat(text) if type(text) is str else None
            except ValueError:
                parsed = None
            if parsed is None or parsed.isoformat() != text:
                raise ValueError(f"{name} must be canonical YYYY-MM-DD")
            dates.append(parsed)
        start, end = dates
        if start > end:
            raise ValueError(f"reversed parameter interval: {rule.rule_id}")
        for name in ("min_step", "lot_volume", "tick_value_quote"):
            value = getattr(rule, name)
            if isinstance(value, bool) or not isinstance(value, Real):
                raise ValueError(f"{name} must be finite positive real, excluding bool")
            try:
                valid = math.isfinite(value) and value > 0
            except (OverflowError, TypeError, ValueError):
                valid = False
            if not valid:
                raise ValueError(f"{name} must be finite positive real")
        intervals.setdefault(rule.assetcode, []).append((start, end, rule.rule_id))
    for asset, entries in intervals.items():
        ordered = sorted(entries)
        for prior, following in zip(ordered, ordered[1:]):
            if following[0] <= prior[1]:
                raise ValueError(f"overlapping parameter regimes: {asset}/{following[2]}")
    return regimes


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _as_float(value: object, *, field_name: str, required: bool = True) -> float | None:
    if value is None or value == "":
        if required:
            raise ValueError(f"{field_name} is required for MOEX contract economics")
        return None
    try:
        resolved = float(Decimal(str(value).replace(",", ".")))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field_name} must be numeric for MOEX contract economics") from exc
    if not math.isfinite(resolved):
        raise ValueError(f"{field_name} must be finite for MOEX contract economics")
    return resolved


def _as_positive_float(value: object, *, field_name: str) -> float:
    resolved = _as_float(value, field_name=field_name, required=True)
    assert resolved is not None
    if resolved <= 0:
        raise ValueError(f"{field_name} must be > 0 for MOEX contract economics")
    return resolved


def _normalized_assetcode(instrument_id: str, assetcode: str | None = None) -> str:
    if assetcode:
        return assetcode.strip().upper()
    normalized = instrument_id.strip().upper()
    if normalized.startswith("FUT_"):
        normalized = normalized[4:]
    return normalized


def margin_buffer_pct(
    *,
    instrument_id: str,
    quote_currency: str | None,
    maturity_rank: int | None,
    days_to_expiry: int | None,
    assetcode: str | None = None,
) -> float:
    del instrument_id, quote_currency, maturity_rank, days_to_expiry, assetcode
    return 0.0


def compute_contract_economics(
    *,
    contract_id: str,
    instrument_id: str,
    economics_session_date: str | date,
    min_step: object,
    lot_volume: object,
    fx_rate_to_rub: object,
    last_settle_price: object,
    mr1: object,
    official_initial_margin: object | None,
    radius_pct: object | None,
    maturity_rank: int | None,
    days_to_expiry: int | None,
    quote_currency: str | None = "RUB",
    clearing_type: str = "mc",
    assetcode: str | None = None,
    moex_secid: str | None = None,
    official_step_price: object | None = None,
    contract_parameter_regime: MoexContractParameterRegime | None = None,
    official_margin_available_ts: str | None = None,
    margin_calibration_available_ts: str | None = None,
    margin_calibration_assetcode: str | None = None,
    margin_calibration_clearing_type: str | None = None,
    margin_calibration_factor: object | None = None,
    margin_calibration_as_of_date: str | date | None = None,
    margin_calibration_rank: int | None = None,
    margin_calibration_source: str | None = None,
    expiration_date: str | date | None = None,
    effective_session_date: str | date | None = None,
    effective_from_ts: str | None = None,
    effective_to_ts: str | None = None,
    source_flags: Mapping[str, object] | None = None,
    source_document_hashes: Mapping[str, object] | None = None,
) -> dict[str, object]:
    resolved_contract_id = contract_id.strip()
    resolved_instrument_id = instrument_id.strip()
    if not resolved_contract_id:
        raise ValueError("contract_id is required for MOEX contract economics")
    if not resolved_instrument_id:
        raise ValueError("instrument_id is required for MOEX contract economics")

    min_step_value = _as_positive_float(min_step, field_name="MINSTEP")
    lot_volume_value = _as_positive_float(lot_volume, field_name="LOTVOLUME")
    fx_rate_value = _as_positive_float(fx_rate_to_rub, field_name="FX rate")
    settle_value = _as_positive_float(last_settle_price, field_name="LASTSETTLEPRICE")
    mr1_value = _as_positive_float(mr1, field_name="MR1")
    official_margin = _as_float(official_initial_margin, field_name="INITIALMARGIN", required=False)
    official_step = _as_positive_float(official_step_price, field_name="STEPPRICE")
    resolved_assetcode = _normalized_assetcode(resolved_instrument_id, assetcode)
    resolved_quote_currency = (quote_currency or "RUB").strip().upper() or "RUB"
    currency_radius_applies = (
        resolved_quote_currency != "RUB" or resolved_assetcode in MOEX_FX_OR_USD_LINKED_ASSETS
    )
    if radius_pct is None or radius_pct == "":
        radius_value = MOEX_DEFAULT_RADIUS_PCT
        radius_source = "policy_default"
    else:
        radius_value = _as_float(radius_pct, field_name="RADIUS", required=True)
        assert radius_value is not None
        if radius_value < 0:
            raise ValueError("RADIUS must be >= 0 for MOEX contract economics")
        radius_source = "source"
    if not currency_radius_applies:
        radius_value = 0.0
        radius_source = "not_applicable_pure_rub"

    step_price_rub = official_step
    tick_value_currency = (
        step_price_rub
        if (quote_currency or "RUB").strip().upper() == "RUB"
        else step_price_rub / fx_rate_value
    )
    if contract_parameter_regime is not None:
        (rule,) = validate_contract_parameter_regimes((contract_parameter_regime,), registered=())
        day = date.fromisoformat(str(economics_session_date))
        if not (
            date.fromisoformat(rule.effective_from) <= day <= date.fromisoformat(rule.effective_to)
            and rule.assetcode == resolved_assetcode
            and rule.quote_currency == resolved_quote_currency
            and rule.min_step == min_step_value
            and rule.lot_volume == lot_volume_value
        ):
            raise ValueError("inapplicable contract parameter regime")
        # d16.5 ruble ticks cannot in general be inverted to recover a
        # quote tick. Verify the supplied clearing price in the forward direction.
        rate = Decimal(1) if resolved_quote_currency == "RUB" else Decimal(str(fx_rate_value))
        expected_step = (Decimal(str(rule.tick_value_quote)) * rate).quantize(
            Decimal("0.00001"), rounding=ROUND_HALF_UP
        )
        if Decimal(str(step_price_rub)) != expected_step:
            raise ValueError("STEPPRICE disagrees with the dated quote tick and clearing FX")
        tick_value_currency = rule.tick_value_quote
    margin_formula_base = settle_value * (step_price_rub / min_step_value) * mr1_value
    margin_radius_adjusted = margin_formula_base * (1.0 + radius_value / 100.0)
    calibration_factor = _as_float(
        margin_calibration_factor,
        field_name="margin_calibration_factor",
        required=False,
    )
    if calibration_factor is not None and calibration_factor <= 0:
        raise ValueError("margin_calibration_factor must be > 0 for MOEX contract economics")
    session_date_text = (
        economics_session_date.isoformat()
        if isinstance(economics_session_date, date)
        else str(economics_session_date)
    )
    effective_session_text = (
        effective_session_date.isoformat()
        if isinstance(effective_session_date, date)
        else str(effective_session_date or session_date_text)
    )
    expiration_date_text = (
        expiration_date.isoformat()
        if isinstance(expiration_date, date)
        else (str(expiration_date) if expiration_date else None)
    )
    calibration_as_of_text = (
        margin_calibration_as_of_date.isoformat()
        if isinstance(margin_calibration_as_of_date, date)
        else str(margin_calibration_as_of_date)
        if margin_calibration_as_of_date
        else None
    )
    effective_from = effective_from_ts

    def instant(stamp: str) -> datetime:
        dt = datetime.fromisoformat(stamp)
        if dt.tzinfo is None:
            raise ValueError("MOEX margin publication and effective times require UTC offsets")
        return dt.astimezone(UTC)

    cutoff = instant(effective_from) if effective_from else None
    session = date.fromisoformat(session_date_text)
    active = date.fromisoformat(effective_session_text)
    valid = (
        cutoff is not None
        and (not effective_to_ts or cutoff < instant(effective_to_ts))
        and session <= active
        and (
            active <= date.fromisoformat(expiration_date_text)
            if expiration_date_text
            else days_to_expiry is not None and (active - session).days <= days_to_expiry
        )
        and bool(clearing_type.strip())
    )
    if not (
        valid
        and official_margin is not None
        and official_margin > 0
        and official_margin_available_ts
        and instant(official_margin_available_ts) <= cutoff
    ):
        official_margin = None
    # The helper accepts a preselected donor only. Spark owns matching the
    # complete dated regime and proving that no better eligible rank exists.
    expected_source = (
        "latest_official_asset_rank"
        if maturity_rank == margin_calibration_rank
        else "latest_official_nearest_rank"
    )
    if not (
        valid
        and official_margin is None
        and calibration_factor is not None
        and calibration_as_of_text == session_date_text
        and margin_calibration_available_ts
        and instant(margin_calibration_available_ts) <= cutoff
        and (margin_calibration_assetcode or "").strip().upper() == resolved_assetcode
        and (margin_calibration_clearing_type or "").strip().lower()
        == clearing_type.strip().lower()
        and maturity_rank is not None
        and maturity_rank > 0
        and margin_calibration_rank is not None
        and margin_calibration_rank > 0
        and margin_calibration_source == expected_source
        and 0 < margin_radius_adjusted * calibration_factor < math.inf
    ):
        calibration_factor = None
        calibration_as_of_text = None
        margin_calibration_rank = None
        margin_calibration_source = None
    if official_margin is not None:
        margin_required_no_buffer = official_margin
        model_quality = "official_initial_margin"
    elif calibration_factor is not None:
        margin_required_no_buffer = margin_radius_adjusted * calibration_factor
        model_quality = (
            "calibrated_nearest_rank"
            if margin_calibration_source == "latest_official_nearest_rank"
            else "calibrated_asset_rank"
        )
    else:
        margin_required_no_buffer = None
        model_quality = "unavailable"
    buffer_pct = margin_buffer_pct(
        instrument_id=resolved_instrument_id,
        quote_currency=quote_currency,
        maturity_rank=maturity_rank,
        days_to_expiry=days_to_expiry,
        assetcode=assetcode,
    )
    resolved_source_flags = dict(source_flags or {})
    if contract_parameter_regime is not None:
        resolved_source_flags["step_price_rule_id"] = contract_parameter_regime.rule_id
        resolved_source_flags["step_price_rule_source_document_id"] = (
            contract_parameter_regime.source_document_id
        )
    if official_margin is not None:
        resolved_source_flags["official_margin_available_ts"] = official_margin_available_ts
    if calibration_factor is not None:
        resolved_source_flags["margin_calibration_available_ts"] = margin_calibration_available_ts
    resolved_source_flags.setdefault("radius_source", radius_source)
    resolved_source_flags.setdefault("step_price_source", "moex_stepprice")
    return {
        "contract_id": resolved_contract_id,
        "instrument_id": resolved_instrument_id,
        "moex_secid": (moex_secid or resolved_contract_id).strip(),
        "assetcode": resolved_assetcode,
        "economics_session_date": session_date_text,
        "effective_session_date": effective_session_text,
        "clearing_type": clearing_type.strip().lower() or "mc",
        "effective_from_ts": effective_from,
        "effective_to_ts": effective_to_ts,
        "min_step": min_step_value,
        "lot_volume": lot_volume_value,
        "quote_currency": resolved_quote_currency,
        "fx_rate_to_rub": fx_rate_value,
        "tick_value_currency": tick_value_currency,
        "step_price_rub": step_price_rub,
        "official_step_price": official_step,
        "official_initial_margin": official_margin,
        "last_settle_price": settle_value,
        "mr1": mr1_value,
        "radius_pct": radius_value,
        "radius_source": radius_source,
        "margin_formula_base": margin_formula_base,
        "margin_radius_adjusted": margin_radius_adjusted,
        "margin_calibration_factor": calibration_factor,
        "margin_calibration_as_of_date": calibration_as_of_text,
        "margin_calibration_rank": margin_calibration_rank,
        "margin_calibration_source": margin_calibration_source,
        "margin_required_no_buffer": margin_required_no_buffer,
        "margin_buffer_pct": buffer_pct,
        "margin_required_estimate": margin_required_no_buffer,
        "maturity_rank": maturity_rank,
        "days_to_expiry": days_to_expiry,
        "expiration_date": expiration_date_text,
        "model_version": MOEX_CONTRACT_ECONOMICS_MODEL_VERSION,
        "buffer_policy_version": MOEX_MARGIN_BUFFER_POLICY_VERSION,
        "model_quality": model_quality,
        "source_flags_json": resolved_source_flags,
        "source_document_hashes_json": dict(source_document_hashes or {}),
        "created_at": _utc_now_iso(),
    }


def moex_economics_store_contract() -> dict[str, dict[str, Any]]:
    manifest = historical_data_delta_schema_manifest()
    names = (*MOEX_ECONOMICS_RAW_TABLES, *MOEX_ECONOMICS_CANONICAL_TABLES)
    return {name: dict(manifest[name]) for name in names}
