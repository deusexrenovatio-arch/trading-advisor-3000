"""Continue Friday's selected front without predicting the next roll or daily inputs."""

from datetime import datetime, time, timedelta

import duckdb
import numpy as np
import pandas as pd
import pandas_ta_classic as ta
import pyarrow as pa
import pyarrow.parquet as pq
from weekend_inputs import MSK, digest, require

from trading_advisor_3000.product_plane.research import bar_usage_policy as policy
from trading_advisor_3000.product_plane.research.datasets.bar_usage import (
    BAR_USAGE_POLICY_ID,
    BAR_USAGE_PROFILE_FLAGS,
)
from trading_advisor_3000.product_plane.research.derived_indicators import materialize as l2
from trading_advisor_3000.product_plane.research.indicators import materialize as l1

FRAMES = ("15m", "1h", "4h")
PREFIX = 3072
EXTENDED = 16384
GOLD = "research/gold/current"
LAYERS = ("research_indicator_frames", "research_derived_indicator_frames")
KEY = ["instrument_id", "contract_id", "timeframe", "ts"]
PRICES = ["open", "high", "low", "close"]
VERSIONS = {"indicator_set_version": "indicators-v1", "derived_indicator_set_version": "derived-v1"}


def runtime():
    versions = dict(
        pandas=pd.__version__,
        numpy=np.__version__,
        ta=ta.version,
        duckdb=duckdb.__version__,
        arrow=pa.__version__,
    )
    require(
        versions
        in (
            dict(pandas="2.3.3", numpy="2.4.4", ta="0.4.47", duckdb="2.0.1", arrow="21.0.0"),
            dict(pandas="2.3.3", numpy="2.5.4", ta="0.4.47", duckdb="2.0.0", arrow="21.0.0"),
        ),
        "unsupported feature runtime",
    )
    return dict(versions=versions, profiles=VERSIONS, policy=policy.INDICATOR_USAGE_POLICY_ID)


def profiles():
    base = l1.default_indicator_profile()
    derived = l2.current_derived_indicator_profile()
    require(
        base.version == derived.version == "core_v1" and not ta.Imports["talib"],
        "unsupported kernels",
    )
    return base, derived


def modes():
    base, derived = profiles()
    groups = (
        l1.indicator_bar_usage_groups_for_outputs(base.expected_output_columns()),
        l2.derived_bar_usage_groups_for_outputs(derived.output_columns),
    )
    output = []
    for group in groups:
        layer = {}
        for rule, names in group:
            if rule.required_flags == policy.PRICE_RISK:
                mode = "updated"
            elif rule.mode == policy.STATE_UPDATE_HOLD:
                mode = "held"
            elif rule.mode == policy.STATE_UPDATE_RESET_SCOPE:
                mode = "held_week" if rule.scope_id == "week" else "reset_session"
            elif rule.mode == policy.EVENT_UPDATE_ZERO:
                mode = "suppressed"
            else:
                require(rule.mode == policy.POINT_UPDATE_NULL, "unknown projection")
                mode = "unavailable"
            layer.update(dict.fromkeys(names, mode))
        output.append(layer)
    require([len(x) for x in output] == [103, 94], "profile changed")
    return output


def read(reader, name, columns, filters, limit=None):
    rows = reader.read_arrow(
        reader.logical_root / GOLD / (name + ".delta"),
        columns=columns,
        filters=filters,
        sort=("ts", "descending") if limit else None,
        limit=limit,
    )
    require(rows.column_names == columns, "missing feature input")
    return rows


def signature(table):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table.combine_chunks())
    return digest(sink.getvalue().to_pybytes())


class FrontMismatch(ValueError):
    """The selected Friday trade contract differs from the accepted analysis front."""


def history(reader, parent, tf, size):
    until = datetime.combine(parent.friday + timedelta(days=1), time(), MSK)
    scope = [("instrument_id", "=", parent.instrument), ("timeframe", "=", tf)]
    price = read(
        reader,
        "research_bar_views",
        KEY
        + [
            "dataset_version",
            "roll_epoch",
            "bar_usage_flags",
            "session_date",
            "bar_end_ts",
            "volume",
        ]
        + ["native_" + k for k in PRICES],
        scope
        + [
            ("contour_id", "=", "pit_active_front"),
            ("ts", "<", until),
            ("bar_end_ts", "<", until),
            ("session_date", "<=", parent.friday),
        ],
        size,
    )
    frame = price.to_pandas().iloc[::-1].reset_index(drop=True)
    require(
        len(frame) == size
        and frame.ts.is_unique
        and frame.roll_epoch.is_monotonic_increasing
        and frame.dataset_version.nunique() == 1
        and frame.session_date.iloc[-1] == parent.friday
        and frame.bar_usage_flags.map(lambda f: policy.has_required_bar_usage_flags(f, 1)).all(),
        "incomplete or incompatible Friday history",
    )
    if frame.contract_id.iloc[-1] != parent.secid + "@MOEX":
        raise FrontMismatch(f"incompatible Friday front for {parent.instrument} {tf}")
    dataset = frame.dataset_version.iloc[-1]
    scope.append(("dataset_version", "=", dataset))
    ladder = read(
        reader,
        "continuous_front_adjustment_ladder",
        ["instrument_id", "timeframe", "roll_sequence", "effective_ts", "additive_gap"],
        scope + [("effective_ts", "<", until)],
    )
    records = sorted(ladder.to_pylist(), key=lambda x: x["roll_sequence"])
    epoch = int(frame.roll_epoch.iloc[-1])
    require(
        [r["roll_sequence"] for r in records] == list(range(1, epoch + 1))
        and all(
            r["effective_ts"] <= frame.ts.iloc[-1] and np.isfinite(r["additive_gap"])
            for r in records
        ),
        "unverified adjustment ladder",
    )
    anchors = []
    pins = dict(
        prices=signature(price),
        ladder=signature(ladder.sort_by([("roll_sequence", "ascending")])),
        epoch=epoch,
        prefix=size,
        basis=frame.ts.iloc[-1].isoformat(),
        dataset=dataset,
    )
    for i, (name, columns) in enumerate(zip(LAYERS, modes(), strict=True)):
        count = profiles()[1].warmup_bars if i == 0 else 1
        anchor = read(
            reader,
            name,
            KEY + list(columns),
            scope
            + [
                ("ts", ">=", frame.ts.iloc[-count].to_pydatetime()),
                ("ts", "<=", frame.ts.iloc[-1].to_pydatetime()),
                ("contour_id", "=", "pit_active_front"),
            ]
            + [(k, "=", v) for k, v in list(VERSIONS.items())[: i + 1]],
        )
        anchor = anchor.sort_by([("ts", "ascending")])
        require(
            anchor.select(KEY).equals(
                price.slice(0, count).select(KEY).sort_by([("ts", "ascending")])
            ),
            "missing Friday checkpoint",
        )
        anchors.append(anchor)
        pins[name] = signature(anchor)
    return frame, records, anchors, pins


def eligible(outputs):
    return [k for k, v in outputs.items() if v == "updated"]


def calculate(frame, ladder, size, accepted):
    """Reuse the CF owner's dispatch for the final epoch only, including its Friday anchor."""
    base, derived = profiles()
    first, second = modes()
    gaps = {r["roll_sequence"]: r["additive_gap"] for r in ladder}
    zero = l1._zero_anchor_price_frame(frame, gap_by_sequence=gaps)
    adjusted = l1._asof_adjusted_price_frame(frame, target_epoch=len(gaps), gap_by_sequence=gaps)
    rules = {x.output_column: x for x in l1.rules_for_indicator_profile(base)}
    values = {}
    for spec in l1._specs_for_columns(base, set(eligible(first))):
        for group, outputs in l1._output_groups_for_spec(spec, rules).items():
            require(all(rules[k].group.allow_cross_contract_window for k in outputs), "roll reset")
            inputs = l1._frame_for_calculation_group(
                group, zero_anchor_frame=zero, target_anchor_frame=adjusted, native_frame=frame
            )
            result = l1._compute_spec(inputs, spec)
            for column in outputs:
                value = result[column]
                values[column] = (
                    value + sum(gaps.values()) if group == "price_level_post_transform" else value
                )
    require(set(values) == set(eligible(first)), "missing L1")
    one = pd.DataFrame(values)
    # Each historical L1 row belongs to its own as-of roll epoch. Re-anchoring
    # pre-roll levels to Friday changes L2 slopes and divergence after expiry.
    count = derived.warmup_bars
    prior = accepted.select(eligible(first)).to_pandas()
    require(len(prior) == count, "incomplete L2 prefix")
    history_and_tail = pd.concat([prior, one.iloc[size:]], ignore_index=True)
    merged = pd.concat(
        [frame.iloc[size - count :].reset_index(drop=True), history_and_tail], axis=1
    )
    projected = l2._with_continuous_front_projection(merged, adjustment_ladder_rows=tuple(ladder))
    two = l2._compute_derived_frame(
        base_frame=projected, profile=l2._profile_for_output_columns(derived, set(eligible(second)))
    )
    return one, two[eligible(second)]


class KstSeedMismatch(ValueError):
    """Cancellation at old near-zero adjusted prices can survive the short rolling window."""


def continuation(reader, parent, tf, prices):
    try:
        return _extend(reader, parent, tf, prices, PREFIX)
    except KstSeedMismatch:
        if tf != "15m":
            raise
        return _extend(reader, parent, tf, prices, EXTENDED)


def _extend(reader, parent, tf, prices, size):
    prefix, ladder, anchors, pins = history(reader, parent, tf, size)
    tail = prices[prices.timeframe == tf].sort_values("ts").reset_index(drop=True)
    require(
        not tail.empty
        and tail.ts.is_unique
        and tail.ts.min() > prefix.ts.max()
        and (tail.bar_usage_policy_id == BAR_USAGE_POLICY_ID).all()
        and tail.bar_usage_profile.isin(["risk_only", "boundary_risk"]).all()
        and (tail.bar_usage_profile.map(BAR_USAGE_PROFILE_FLAGS) == tail.bar_usage_flags).all()
        and tail.session_date.isin([parent.friday + timedelta(days=i) for i in (1, 2)]).all()
        and (tail.ts.dt.tz_convert(MSK).dt.date == tail.session_date).all()
        and (tail.instrument_id == parent.instrument).all()
        and (tail.contract_id == parent.secid + "@MOEX").all(),
        "invalid weekend feature keys",
    )
    tail = tail.assign(roll_epoch=pins["epoch"])
    for k in PRICES:
        tail["native_" + k] = tail[k]
    frame = pd.concat([prefix, tail[prefix.columns.drop("dataset_version")]], ignore_index=True)
    calculated = calculate(frame, ladder, size, anchors[0])
    layers = []
    for fields, anchor, values in zip(modes(), anchors, calculated, strict=True):
        prior = anchor.slice(anchor.num_rows - 1).to_pylist()[0]
        columns = {}
        for name, mode in fields.items():
            if mode == "updated":
                checkpoint = values[name].iloc[-len(tail) - 1]
                known = prior[name]
                if not (
                    (pd.isna(checkpoint) and known is None)
                    or (
                        known is not None
                        and pd.notna(checkpoint)
                        and np.isclose(checkpoint, known, rtol=1e-10, atol=1e-8)
                    )
                ):
                    exc = KstSeedMismatch if name.startswith("kst_") else ValueError
                    raise exc(f"Friday checkpoint {tf} {name}: {checkpoint} vs {known}")
                columns[name] = values[name].tail(len(tail)).reset_index(drop=True)
            elif mode.startswith("held"):
                columns[name] = prior[name]
            else:
                columns[name] = 0 if mode == "suppressed" else None
        out = pd.concat([tail[KEY], pd.DataFrame(columns, index=tail.index)], axis=1)
        layers.append(pa.Table.from_pandas(out, schema=anchor.schema, preserve_index=False))
    return layers, pins


def front_clock(stamps):
    # Deployed CF_KEYED admits intraday buckets by label, including the opening auction.
    local = stamps.dt.tz_convert(MSK).dt.time
    return (local >= time(9)) & (local < time(23, 50))


def publish(reader, parent, folder, tables):
    bars = pq.read_table(
        pa.BufferReader((folder / "research_bar_views.parquet").read_bytes())
    ).to_pandas()
    prices = bars[front_clock(bars.ts)]
    output = {name: [] for name in LAYERS}
    seeds = {}
    for tf in FRAMES:
        layers, seeds[tf] = continuation(reader, parent, tf, prices)
        for name, value in zip(LAYERS, layers, strict=True):
            output[name].append(value)
    for name, parts in output.items():
        path = folder / (name + ".parquet")
        table = pa.concat_tables(parts)
        pq.write_table(table, path)
        tables[name] = dict(rows=table.num_rows, sha256=digest(path.read_bytes()))
    return dict(
        front="fixed_friday_contract",
        binding=reader.selection.binding_sha256,
        modes=modes(),
        seeds=seeds,
    )


def coverage(bars, layers, *, final):
    keys = bars.select(KEY).to_pandas()
    index = pd.MultiIndex.from_frame(keys)
    require(index.is_unique, "duplicate native prices")
    valid = front_clock(keys.ts) | (keys.timeframe == "1d")
    observed = {}
    for name, values, fields in zip(LAYERS, layers, modes(), strict=True):
        require(values.column_names == KEY + list(fields), "invalid feature projection")
        actual = pd.MultiIndex.from_frame(values.select(KEY).to_pandas())
        require(actual.is_unique and actual.isin(index).all(), "duplicate or detached features")
        present = index.isin(actual)
        if not final:
            require((present == valid).all(), "incomplete weekend coverage")
        observed[name] = np.where(
            present,
            "official" if final else "scenario",
            np.where(valid, "missing_front_key", "outside_front_clock"),
        )
    return pa.Table.from_pandas(keys.assign(**observed), preserve_index=False)


def official(reader, bars, monday):
    instrument, contract = (bars[k][0].as_py() for k in KEY[:2])
    scope = [
        ("instrument_id", "=", instrument),
        ("contract_id", "=", contract),
        ("contour_id", "=", "pit_active_front"),
        ("ts", ">=", datetime.combine(monday - timedelta(days=2), time(), MSK)),
        ("ts", "<", datetime.combine(monday + timedelta(days=1), time(), MSK)),
    ]
    wanted = pd.MultiIndex.from_frame(bars.select(KEY).to_pandas())
    layers = []
    for i, (name, columns) in enumerate(zip(LAYERS, modes(), strict=True)):
        table = read(
            reader,
            name,
            KEY + list(columns),
            scope + [(k, "=", v) for k, v in list(VERSIONS.items())[: i + 1]],
        )
        index = pd.MultiIndex.from_frame(table.select(KEY).to_pandas())
        layers.append(table.filter(pa.array(index.isin(wanted))).sort_by([("ts", "ascending")]))
    return layers
