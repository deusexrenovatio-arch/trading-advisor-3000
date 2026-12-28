"""Weekend-only Calculator / Review outputs. This module has no signal writer."""

from dataclasses import dataclass, field
from datetime import datetime, time, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import weekend_factors as f
from weekend_inputs import MSK, digest, encode, pinned, require

from trading_advisor_3000.product_plane.research.indicators.volume_profile import (
    VOLUME_PROFILE_INDICATOR_COLUMNS,
    VP_QUALITY_OK,
    compute_volume_profile_features,
)

PROFILE = "weekend_analysis_v1"
FILES = ("analysis_l1", "analysis_l2")
CANONICAL = "canonical/moex/baseline-4y-current/canonical_bars.delta"
DIAGNOSTICS = ("vp_quality_code", "vp_source_1m_coverage_ratio", "vp_volume_conservation_ratio")
MINUTES = ["instrument_id", "contract_id", "ts", "low", "high", "volume"]


@dataclass(frozen=True)
class Analysis:
    version: str
    indicators: pa.Table
    derived: pa.Table
    provenance: dict
    profile: str = field(default=PROFILE, init=False)
    signal_allowed: bool = field(default=False, init=False)


def inventory():
    base, derived = f.profiles()
    groups = (
        f.l1.indicator_bar_usage_groups_for_outputs(base.expected_output_columns()),
        f.l2.derived_bar_usage_groups_for_outputs(derived.output_columns),
    )
    fields = tuple(
        [k for rule, keys in layer if not rule.required_flags & f.policy.OI_UPDATE for k in keys]
        for layer in groups
    )
    require([len(set(cols)) for cols in fields] == [98, 87], "analysis profile drift")
    return fields


def _volume_profile(bars, minutes, step):
    output = []
    require(
        minutes.ts.is_unique and (minutes.ts.dt.floor("min") == minutes.ts).all(),
        "invalid minute keys",
    )
    for row in bars.itertuples():
        window = minutes[(minutes.ts >= row.ts) & (minutes.ts < row.bar_end_ts)]
        if "ts_close" in window:
            require((window.ts_close <= row.bar_end_ts).all(), "open minute in closed bar")
        values = compute_volume_profile_features(
            window[["low", "high", "volume"]].to_dict("records"),
            tick_size=step,
            target_volume=row.volume,
            expected_source_bars=f.l1._expected_1m_source_bars(row),
        )
        if values["vp_quality_code"] != VP_QUALITY_OK:
            values = {k: v if k in DIAGNOSTICS else None for k, v in values.items()}
        output.append(values)
    return pd.DataFrame(output)


def _additional_base(frame, ladder, accepted, n, fields):
    """Pointwise adjustments use the Friday ladder. Only pass closed prefixes to TA."""
    profile = f.profiles()[0]
    gaps = {r["roll_sequence"]: r["additive_gap"] for r in ladder}
    zero = f.l1._zero_anchor_price_frame(frame, gap_by_sequence=gaps)
    adjusted = f.l1._asof_adjusted_price_frame(frame, target_epoch=len(gaps), gap_by_sequence=gaps)
    native = f.l1._native_price_frame(frame)
    rules = {rule.output_column: rule for rule in f.l1.rules_for_indicator_profile(profile)}
    columns = {}
    for spec in f.l1._specs_for_columns(profile, set(fields)):
        for group, outputs in f.l1._output_groups_for_spec(spec, rules).items():
            inputs = f.l1._frame_for_calculation_group(
                group, zero_anchor_frame=zero, target_anchor_frame=adjusted, native_frame=native
            )
            # Same reset operations as _enforce_continuous_front_native_boundaries.
            if spec.operation_key in {"obv", "ad", "adosc", "pvt", "pvo"}:
                inputs = adjusted[adjusted.roll_epoch == len(gaps)].reset_index(drop=True)
            start = len(inputs) - n
            require(start > 0 and set(outputs) <= set(fields), "unproved analytical window")
            for k in outputs:
                columns[k] = []
            # Some library kernels test for zero ranges over their whole input.
            # Even tiny changes to prior values are avoided by cutting each call.
            for end in range(start, len(inputs) + 1):
                prefix = inputs.iloc[:end]
                result = f.l1._compute_spec(prefix, spec)
                for k in outputs:
                    series = result[k]
                    value = series.iloc[-1]
                    if group == "price_level_post_transform":
                        value += sum(gaps.values())
                    if not rules[k].group.allow_cross_contract_window and (
                        end < spec.warmup_bars
                        or prefix.roll_epoch.iloc[-spec.warmup_bars] != len(gaps)
                    ):
                        value = np.nan
                    prior = accepted[k].iloc[-1]
                    if k in ("obv", "ad", "pvt"):
                        # Truncation loses the integral's origin. Verify earlier admitted levels.
                        if end == start:
                            recent = prefix.ts.tail(3)
                            reference = accepted.set_index("ts").loc[recent, k]
                            require(
                                pd.notna(prior)
                                and np.allclose(
                                    series.tail(len(recent)).to_numpy(float) - value + prior,
                                    reference.to_numpy(float),
                                    equal_nan=True,
                                    atol=1e-8,
                                    rtol=1e-10,
                                ),
                                "cumulative anchor mismatch",
                            )
                        value = prior + (value - series.iloc[start - 1])
                    if end == start:
                        require(
                            (pd.isna(value) and pd.isna(prior))
                            or (
                                pd.notna(value)
                                and pd.notna(prior)
                                and np.isclose(value, prior, atol=1e-8, rtol=1e-10)
                            ),
                            f"analysis checkpoint {k}",
                        )
                    else:
                        columns[k].append(value)
    require(set(columns) == set(fields), "missing analytical output")
    return pd.DataFrame(columns).apply(pd.to_numeric)


def _additional_derived(frame, ladder, accepted, one, fields):
    prior = frame.iloc[: -len(one)]
    history = accepted.set_index("ts")[one.columns].reindex(prior.ts)
    inputs = pd.concat([history.reset_index(drop=True), one], ignore_index=True)
    full = f.l2._with_continuous_front_projection(
        pd.concat([frame, inputs], axis=1), adjustment_ladder_rows=tuple(ladder)
    )
    profile = f.l2._profile_for_output_columns(f.profiles()[1], set(fields))
    start = max(0, len(prior) - len(accepted))
    require(
        not start
        or full.ts.iloc[start - 1].isocalendar()[:2] != full.ts.iloc[-1].isocalendar()[:2],
        "truncated analysis week",
    )
    output = []
    for end in range(len(prior) + 1, len(frame) + 1):
        block = full.iloc[start:end].reset_index(drop=True)
        values = f.l2._compute_derived_frame_unmasked(base_frame=block, profile=profile)
        output.append(values[fields].iloc[-1].to_dict())
    return pd.DataFrame(output).apply(pd.to_numeric)


def _compute(reader, parent, tf, bars, layers, minutes, step):
    history, ladder, accepted, pins = f.history(reader, parent, tf, f.PREFIX)
    mask = (history.bar_usage_flags & f.policy.RANGE_UPDATE) != 0
    require(
        all(
            mask.equals((history.bar_usage_flags & flag) != 0)
            for flag in (f.policy.VOLUME_UPDATE, f.policy.SESSION_UPDATE)
        ),
        "inconsistent admitted history",
    )
    prev = history[mask]
    require(not prev.empty and prev.roll_epoch.iloc[-1] == pins["epoch"], "unseeded front")
    tail = bars.assign(roll_epoch=pins["epoch"])
    for k in f.PRICES:
        tail["native_" + k] = tail[k]
    # Explicit analytical input. The original L0 flags never change.
    fields = [*f.KEY, "volume", "session_date", "roll_epoch", *("native_" + k for k in f.PRICES)]
    frame = pd.concat([prev[fields], tail[fields]], ignore_index=True)
    require(frame.ts.is_unique and frame.ts.is_monotonic_increasing, "duplicate analytical keys")
    approved = []
    for layer, modes in zip(layers, f.modes(), strict=True):
        prices = layer.select(f.KEY + f.eligible(modes)).to_pandas().set_index(f.KEY)
        keys = pd.MultiIndex.from_frame(bars[f.KEY])
        require(
            prices.index.is_unique and keys.isin(prices.index).all(), "missing analytical price key"
        )
        approved.append(prices.loc[keys].reset_index(drop=True))
    extra = [
        [k for k in cols if k not in values and k not in VOLUME_PROFILE_INDICATOR_COLUMNS]
        for cols, values in zip(inventory(), approved, strict=True)
    ]
    require(list(map(len, extra)) == [44, 57], "unexpected calculation group")
    anchor = accepted[0].to_pandas()
    one = _additional_base(frame, ladder, anchor, len(bars), extra[0])
    two = _additional_derived(
        frame, ladder, anchor, one.assign(atr_14=approved[0].atr_14), extra[1]
    )
    profile = _volume_profile(bars.assign(session_close_ts=None), minutes, step)
    outputs = []
    for cols, layer, prices, added in zip(
        inventory(), layers, approved, (pd.concat([one, profile], axis=1), two), strict=True
    ):
        values = pd.concat([bars[f.KEY], prices, added], axis=1)
        schema = layer.select(f.KEY + cols).schema
        outputs.append(pa.Table.from_pandas(values, schema=schema, preserve_index=False))
    return outputs, pins


def projection(tables, source):
    require(source["profile"] == PROFILE and len(tables) == 2, "wrong analytical profile")
    for table, cols in zip(tables, inventory(), strict=True):
        require(table.column_names == f.KEY + cols and table.num_rows, "incomplete analysis")
    require(tables[0].select(f.KEY).equals(tables[1].select(f.KEY)), "analysis keys differ")
    return Analysis(digest(encode(source)), *tables, source)


def build(reader, parent, bars, layers, reference, minutes, producer):
    data = bars.to_pandas()
    days = [parent.friday + timedelta(days=i) for i in (1, 2)]
    data = data[data.session_date.isin(days) & f.front_clock(data.ts)]
    if data.empty:
        return None
    require(
        data.timeframe.isin(f.FRAMES).all()
        and (data.session_class == "weekend").all()
        and (data.ts.dt.tz_convert(MSK).dt.date == data.session_date).all()
        and (data.bar_usage_policy_id == f.BAR_USAGE_POLICY_ID).all()
        and data.bar_usage_profile.isin(["risk_only", "boundary_risk"]).all()
        and (data.bar_usage_profile.map(f.BAR_USAGE_PROFILE_FLAGS) == data.bar_usage_flags).all()
        and (data.instrument_id == parent.instrument).all()
        and (data.contract_id == parent.secid + "@MOEX").all(),
        "invalid analytical input",
    )
    require(
        reference["trade_date"] == str(parent.friday)
        and reference["moex_secid"] == parent.secid
        and datetime.fromisoformat(reference["observed_at"]) < data.bar_start_ts.min()
        and str(max(days)) < reference["last_trade"],
        "invalid analysis fixing",
    )
    minutes = minutes.sort_by([("ts", "ascending")])
    source = dict(
        profile=PROFILE,
        producer=producer,
        runtime=f.runtime(),
        binding=reader.selection.binding_sha256,
        fixing=reference["page_sha256"],
        minutes=f.signature(minutes),
        seeds={},
    )
    minute_frame = minutes.to_pandas()
    require(
        (minute_frame.instrument_id == parent.instrument).all()
        and (minute_frame.contract_id == parent.secid + "@MOEX").all()
        and minute_frame.ts.dt.tz_convert(MSK).dt.date.isin(days).all(),
        "foreign minute",
    )
    parts = [[], []]
    for tf in f.FRAMES:
        block = data[data.timeframe == tf].sort_values("ts").reset_index(drop=True)
        if block.empty:
            continue
        output, source["seeds"][tf] = _compute(
            reader, parent, tf, block, layers, minute_frame, reference["min_step"]
        )
        for layer, table in zip(parts, output, strict=True):
            layer.append(table)
    tables = [pa.concat_tables(part) for part in parts]
    source["outputs"] = [f.signature(table) for table in tables]
    return projection(tables, source)


def publish(reader, parent, folder, receipt, reference, producer):
    def load(name):
        pin = receipt[name]["sha256"]
        return pq.read_table(pa.BufferReader(pinned(folder / (name + ".parquet"), pin)))

    raw = load("raw_moex_history")
    minutes = (
        raw.filter(pa.compute.equal(raw["source_interval"], 1))
        .select([*MINUTES[:2], "ts_open", *MINUTES[3:], "ts_close"])
        .rename_columns(MINUTES + ["ts_close"])
    )
    result = build(
        reader,
        parent,
        load("research_bar_views"),
        [load(k) for k in f.LAYERS],
        reference,
        minutes,
        producer,
    )
    require(result is not None, "missing weekend analysis")
    for key, table in zip(FILES, (result.indicators, result.derived), strict=True):
        path = folder / (key + ".parquet")
        pq.write_table(table, path)
        receipt[key] = dict(rows=table.num_rows, sha256=digest(path.read_bytes()))
    return result.provenance


def closed(reader, parent, bars, layers, reference, producer):
    def midnight(offset):
        return datetime.combine(parent.friday + timedelta(days=offset), time(), MSK)

    minutes = reader.read_arrow(
        reader.logical_root / CANONICAL,
        columns=MINUTES,
        filters=[
            ("instrument_id", "=", parent.instrument),
            ("contract_id", "=", parent.secid + "@MOEX"),
            ("timeframe", "=", "1m"),
            ("ts", ">=", midnight(1)),
            ("ts", "<", midnight(3)),
        ],
    )
    return build(reader, parent, bars, layers, reference, minutes, producer)
