"""Opt-in real release replay. Never launch the scheduler, writer, or a full refresh."""

import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[3]
PACKET = "acquisitions/2026-12-14/6ea02a85d7604e349e9f55047ef886e2"
FRIDAY = "3a4b06946a0e474a843e8689c093aab5acd0659219ef6bd718df61485426b619"
MONDAY = "f46c362f6f0151a7d115b19d20a52c3a46e3421e8f6349b889b3a7142dfcaf24"
EXPIRY = "1248ff2ecd20ba3803f7c053b1b6b7c728a07b56b25e80b67f875564b5603ea3"
FINAL = "3dd62f66de1bfaa35e6cf6f4c9bfd4d4f412bd59f526afdf464d91453bd0a9ee"
SCOPE = "3099c2a59bd4f305738dfda1d01ea2b740e6108757c54e6a2baca609a9b54736"
INPUT = "a638fadaed60f2f9c742e4f20e6a10b8217e3f1de934821c0befb6089c8c33cb"
CAL = "4e21943013324db63375a54fa581d52321b558a951aeb8cc6c32f5c866dc323d"
TERMS = "115f04d8a58239960e793010e44d816ca90fa44e740cb45df577b36d61d69d2d"


def archive(api, market, owner):
    from trading_advisor_3000.product_plane.common.storage_selection import StorageSelection

    def generation(key, revision):
        receipt = market / "accepted" / key / "selected.json"
        selected = StorageSelection(**json.loads(receipt.read_bytes()))
        assert selected.revision == revision
        head, doc = api._identity(market, selected)
        assert head == key
        return selected, doc

    friday, base = generation(FRIDAY, 8)
    _, accepted = generation(MONDAY, 9)
    folder = market / PACKET
    scope = json.loads(api.pinned(folder / "selection-scope.json", SCOPE))
    source = json.loads(api.pinned(folder / "source.json", INPUT))
    owner.check_session_admission(folder, source)
    assert source["parent"] == scope["parent"] == FRIDAY
    assert source["input_id"] == accepted["input_id"]
    assert accepted["session"] == "2026-12-14" and base["session"] == "2026-12-11"
    inventory = market / "acquisitions/2026-12-11/a5c145016b48496f9a65ef2834e832cf/retained.json"
    catalog = json.loads(api.pinned(inventory, TERMS))
    assert catalog["trade_date"] == base["session"]
    orders = dict(source["ordered_requests"])
    pages = {}
    for line in (folder / "http.jsonl").read_text().splitlines():
        p = json.loads(line)
        assert orders[p["url"]] == p["sha256"]
        assert p["path"] == api.digest(p["url"].encode()) + ".json"
        pages[p["url"]] = p
    return friday, base, scope["scope"]["contracts"], catalog["securities"], pages


def recording(pages, folder, secid):
    keep = {}
    for url, page in pages.items():
        parsed = urlsplit(url)
        if parsed.path.endswith(f"/{secid}/candles.json") and parse_qs(parsed.query)[
            "interval"
        ] in (["1"], ["60"]):
            keep[url] = page
        if parsed.path == "/iss/apps/calendar/events.json":
            keep[url] = page
    return SimpleNamespace(folder=folder, pages=keep)


def stage_fixing(api, reader, sandbox, day, generation):
    """Only copy the pinned RFUD page and its admission evidence to the private catalog."""
    import shutil

    import weekend_fixing as wf

    market = reader.logical_root
    doc = json.loads((market / "generations" / (generation + ".json")).read_bytes())
    (source,) = [
        path
        for path in (market / "acquisitions" / str(day)).glob("*/source.json")
        if json.loads(path.read_bytes())["input_id"] == doc["input_id"]
    ]
    meta = json.loads(source.read_bytes())
    packet = "packet/" + api.digest(wf.URL.encode()) + ".json"

    def copy(folder, names):
        for name in names:
            dest = sandbox / folder.relative_to(market) / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(folder / name, dest)

    copy(
        source.parent,
        ["source.json", "ready.json", "dated-snapshot.json", "packet/manifest.json", packet],
    )
    if meta["fixing_archive"]:
        copy(source.parent.parent / meta["fixing_archive"], ["dated-snapshot.json", packet])
    return {k: doc[k] for k in ("input_id", "previous", "compact") if k in doc}


def simulated_monday(api, owner, root, reader, exchange, expected):
    """Test the public calls in a temporary catalog. Simulated transport and clock."""
    from tempfile import TemporaryDirectory
    from unittest.mock import patch

    import duckdb
    import live_packet
    import weekend_inputs as wi

    release = root / "release"
    manifest = root / "release-manifest.json"
    monday = date(2026, 12, 14)
    friday = date(2026, 12, 11)
    now = datetime(2026, 12, 14, 2, tzinfo=api.MSK)
    ns = int(now.timestamp()) * 10**9

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    def serve(_archive, req, timeout):
        url = req.full_url
        if url == wi.CALENDAR + "2026":
            payload = api.pinned(exchange.folder / exchange.pages[url]["path"], CAL)
        else:
            query = parse_qs(urlsplit(url).query)
            assert query["from"] == ["2026-12-12"] and query["till"] == ["2026-12-13"]
            interval = int(query["interval"][0])
            assert interval in (1, 60)
            (group,) = [v for k, v in owner.candle_pages(exchange).items() if k[1] == interval]
            rows = [
                row
                for row in owner.complete_pages(group)[0]
                if row[-2][:10] in ("2026-12-12", "2026-12-13")
            ]
            start = int(query["start"][0])
            payload = api.encode(
                {"candles": {"columns": owner.ISS_COLUMNS, "data": rows[start : start + 500]}}
            )
        return payload, {"Content-Type": "application/json"}, ns

    with TemporaryDirectory(dir=ROOT / ".tmp") as temp:
        sandbox = Path(temp) / "market"
        sandbox.mkdir()
        selection = sandbox / "storage-selection.json"
        out = Path(temp) / "prices"
        for name in ("generations", "bindings"):
            (sandbox / name).mkdir()
        schema = "market_storage_selection.v1"
        (sandbox / "storage-selection-initialized.json").write_bytes(
            api.encode(dict(schema=schema))
        )
        routes = {
            "canonical/moex/baseline-4y-current/canonical_roll_map.delta": [
                ("session_date", "=", friday),
                ("instrument_id", "=", "FUT_BR"),
            ],
            "raw/economics/raw_moex_contract_securities.delta": [
                ("trade_date", "=", friday),
                ("moex_secid", "=", "BRF7"),
            ],
            "research/gold/current/continuous_front_bars.delta": [],
            "canonical/economics/canonical_contract_economics.delta": [],
            api.L0: [
                ("session_date", ">=", date(2026, 12, 12)),
                ("session_date", "<=", monday),
                ("contract_id", "=", "BRF7@MOEX"),
                ("contour_id", "=", "native_tradable"),
            ],
        }

        f = api.factors
        scope = [("instrument_id", "=", "FUT_BR")]
        end = datetime(2026, 12, 12, tzinfo=api.MSK)
        routes[f.GOLD + "/continuous_front_adjustment_ladder.delta"] = scope + [
            ("effective_ts", "<", end)
        ]

        def select(day, revision):
            upper = end if day == friday else datetime(2026, 12, 15, tzinfo=api.MSK)
            if day == monday:
                routes[api.analytics.CANONICAL] = scope + [
                    ("contract_id", "=", "BRF7@MOEX"),
                    ("timeframe", "=", "1m"),
                    ("ts", ">=", end),
                    ("ts", "<", datetime(2026, 12, 14, tzinfo=api.MSK)),
                ]
                path = Path("generations") / (FRIDAY + ".json")
                (sandbox / path).write_bytes((reader.logical_root / path).read_bytes())
            for name in f.LAYERS:
                routes[f.GOLD + "/" + name + ".delta"] = scope + [
                    ("contour_id", "=", "pit_active_front"),
                    (
                        "ts",
                        ">=",
                        end if name == f.LAYERS[0] else datetime(2026, 12, 11, tzinfo=api.MSK),
                    ),
                    ("ts", "<", upper),
                ]
            catalog = sandbox / "generations/market.duckdb"
            with duckdb.connect(str(catalog)) as db:
                for route, filters in routes.items():
                    seed_route = f.GOLD + "/" + f.LAYERS[0] + ".delta"
                    limit = (
                        0
                        if not filters or (route in (api.L0, seed_route) and day == friday)
                        else None
                    )
                    table = reader.read_arrow(
                        reader.logical_root / route, filters=filters or None, limit=limit
                    )
                    db.register("bounded", table)
                    db.execute(f"CREATE OR REPLACE TABLE {Path(route).stem} AS FROM bounded")
                for tf in f.FRAMES:
                    seed = reader.read_arrow(
                        reader.logical_root / seed_route,
                        filters=scope
                        + [
                            ("timeframe", "=", tf),
                            ("contour_id", "=", "pit_active_front"),
                            ("ts", "<", end),
                        ],
                        sort=("ts", "descending"),
                        limit=f.profiles()[1].warmup_bars,
                    )
                    db.register("accepted_seed", seed)
                    db.execute("INSERT INTO research_indicator_frames BY NAME FROM accepted_seed")
                    table = reader.read_arrow(
                        reader.logical_root / api.L0,
                        filters=scope
                        + [
                            ("timeframe", "=", tf),
                            ("contour_id", "=", "pit_active_front"),
                            ("ts", "<", end),
                            ("bar_end_ts", "<", end),
                        ],
                        sort=("ts", "descending"),
                        limit=f.PREFIX,
                    )
                    db.register("prefix_rows", table)
                    db.execute("INSERT INTO research_bar_views BY NAME FROM prefix_rows")
                if day == monday:
                    # An ordinary final source can remove and correct earlier bars.
                    db.execute("""DELETE FROM research_bar_views WHERE timeframe='4h'
                        AND session_date='2026-12-13';
                        UPDATE research_bar_views SET volume=volume+1 WHERE timeframe='15m'
                        AND session_date='2026-12-12'""")
            sha = api.digest(catalog.read_bytes())
            identity = stage_fixing(api, reader, sandbox, day, FRIDAY if day == friday else MONDAY)
            state = api.encode(
                dict(session=str(day), db=catalog.name, db_sha256=sha, data=sha, **identity)
            )
            head = api.digest(state)
            (catalog.parent / (head + ".json")).write_bytes(state)
            data = dict(snapshot_id=sha, manifest_sha256=sha)
            binding = api.encode(
                dict(
                    schema="market_read_binding.v1",
                    engine="duckdb",
                    data=data,
                    research_data_parent=data,
                    research=dict(snapshot_id=head, manifest_sha256=head),
                    catalog_owners=dict(data="market_current", research="market_current"),
                    catalogs=dict(
                        market_current=dict(path="generations/market.duckdb", sha256=sha)
                    ),
                    tables={r: "research" if r.startswith("research/") else "data" for r in routes},
                )
            )
            key = api.digest(binding)
            (sandbox / "bindings" / (key + ".json")).write_bytes(binding)
            selection.write_bytes(
                api.encode(
                    dict(schema=schema, engine="duckdb", revision=revision, binding_sha256=key)
                )
            )
            return head

        head = select(friday, 1)
        args = release, manifest, sandbox, out

        def read():
            return api.read_preparation(*args, "FUT_BR", "BRF7@MOEX", monday)

        with (
            patch.object(api, "datetime", Clock),
            patch.object(live_packet, "HERE", release / "provider"),
            patch.object(live_packet.time, "time_ns", return_value=ns),
            patch.object(live_packet.IssArchive, "receive", serve),
        ):
            assert read() is None
            with pytest.raises(ValueError, match="wrong nightly parent"):
                api.after_nightly(*args, FINAL, "FUT_BR")
            with pytest.raises(ValueError, match="outside closed"):
                api.fixing(owner, sandbox, head, friday, "BRF7", end)
            import weekend_fixing as wf

            target = (
                next((sandbox / "acquisitions" / str(friday)).glob("*/source.json")).parent
                / "packet"
                / (api.digest(wf.URL.encode()) + ".json")
            )
            original = target.read_bytes()
            target.write_bytes(b"damaged")
            with pytest.raises(ValueError, match="changed input"):
                api.after_nightly(*args, head, "FUT_BR")
            assert read() is None
            target.write_bytes(original)
            original_rename = Path.rename
            attempts = []

            def transient_busy(folder, destination):
                attempts.append(destination)
                if len(attempts) == 1:
                    error = PermissionError("busy")
                    error.winerror = 5
                    raise error
                return original_rename(folder, destination)

            with patch.object(Path, "rename", transient_busy):
                issued = api.after_nightly(*args, head, "FUT_BR")
            assert len(attempts) >= 2 and len(set(attempts)) == 1
            first = read()
            assert not issued.day_final and first.bars.equals(expected.bars)
            assert first.indicators.equals(expected.indicators) and first.derived.equals(
                expected.derived
            )
            assert (
                first.economics["initial_margin"] == 16039
                and first.economics["step_price_rub"] == 8.27717
            )
            assert not first.economics["sizing_allowed"] and first.economics["manifest"] == head
            assert first.provenance["modes"] == expected.provenance["modes"]
            assert first.analysis.indicators.equals(expected.analysis.indicators)
            assert first.analysis.derived.equals(expected.analysis.derived)
            assert not first.analysis.signal_allowed
            (analytical,) = out.rglob("analysis_l1.parquet")
            saved = analytical.read_bytes()
            analytical.write_bytes(b"damaged")
            with pytest.raises(ValueError, match="changed input"):
                read()
            analytical.write_bytes(saved)
            assert api.after_nightly(*args, head, "FUT_BR").version == issued.version
            (features,) = out.rglob("research_derived_indicator_frames.parquet")
            saved = features.read_bytes()
            features.write_bytes(b"damaged")
            with pytest.raises(ValueError, match="changed input"):
                read()
            features.write_bytes(saved)
            (parquet,) = out.rglob("research_bar_views.parquet")
            parquet.write_bytes(b"damaged")
            with pytest.raises(ValueError, match="changed input"):
                read()
            final_head = select(monday, 2)
            now = datetime(2026, 12, 15, 3, tzinfo=api.MSK)
            result = read()
            assert result.economics["manifest"] == final_head
            assert not result.analysis.signal_allowed
            changed = result.analysis.indicators.to_pandas()
            assert len(changed) == 96
            assert not (
                (changed.timeframe == "4h") & (changed.ts.dt.tz_convert(api.MSK).dt.day == 13)
            ).any()
            assert changed.vwma_20.iloc[1] != first.analysis.indicators["vwma_20"][1].as_py()
            assert "1d" not in set(changed.timeframe)
            assert (
                result.economics["initial_margin"] == 15163.05
                and result.economics["step_price_rub"] == 8.27937
            )
            assert "1d" in result.indicators["timeframe"].to_pylist()
            assert result.day_final and result.version == final_head and result.bars.num_rows == 190
            from weekend_reader import compare

            differences = compare(first, result)
            assert differences["matched"] == 97 and len(differences["removed_bars"]) == 3
            assert sum(k[-1] == "volume" for k in differences["revised"]) == 37
            assert (
                sum(
                    r["volume"]
                    for r in result.bars.to_pylist()
                    if r["timeframe"] == "15m" and r["session_date"] == date(2026, 12, 12)
                )
                == 4741 + 37
            )


def rejected_inputs(api, owner, reader, parent, exchange, cutoff):
    from tempfile import TemporaryDirectory

    with TemporaryDirectory(dir=ROOT / ".tmp") as temp:
        output = Path(temp)

        def moved():
            raise ValueError("selection moved")

        with pytest.raises(ValueError, match="selection moved"):
            api._publish(owner, reader, parent, output, cutoff, moved, recorded=exchange)
        pages = exchange.pages.copy()
        del pages[next(k for k in pages if "interval=1&" in k and "start=500" in k)]
        with pytest.raises(ValueError, match="pagination"):
            api._publish(
                owner,
                reader,
                parent,
                output,
                cutoff,
                moved,
                recorded=SimpleNamespace(folder=exchange.folder, pages=pages),
            )
        assert not parent.location(output, True).exists()
        assert not list(output.rglob("*.parquet"))


def prefix_invariance(api, reader, parent, result):
    """No Sunday input can change Saturday's answers. Replay all output columns."""
    from unittest.mock import patch

    import pyarrow as pa

    f = api.factors
    prices = result.bars.to_pandas()
    saturday = prices[f.front_clock(prices.ts) & (prices.session_date == date(2026, 12, 12))]
    for tf in f.FRAMES:
        outputs, pins = f.continuation(reader, parent, tf, saturday)
        assert pins == result.provenance["seeds"][tf]
        for table, all_rows in zip(outputs, (result.indicators, result.derived), strict=True):
            known = all_rows.select(f.KEY).to_pandas()
            mask = (known.timeframe == tf) & (known.ts.dt.tz_convert(api.MSK).dt.day == 12)
            assert table.equals(all_rows.filter(pa.array(mask))), (parent.instrument, tf)
    if parent.instrument == "FUT_BR":
        frame, ladder, anchors, pins = f.history(reader, parent, "15m", f.PREFIX)
        with patch.object(f, "history", return_value=(frame, ladder, anchors, pins)):
            with pytest.raises(ValueError, match="invalid weekend"):
                f.continuation(reader, parent, "15m", saturday.assign(bar_usage_flags=127))
            i = anchors[0].schema.get_field_index("sma_20")
            anchors[0] = anchors[0].set_column(i, "sma_20", pa.array([0.0] * anchors[0].num_rows))
            with pytest.raises(ValueError, match="Friday checkpoint"):
                f.continuation(reader, parent, "15m", saturday)


def confirm_analysis(api, early, closed, output, instrument):
    from collections import Counter

    import numpy as np
    import pyarrow.parquet as pq

    f = api.factors
    before = early.analysis
    after = closed.analysis
    assert not before.signal_allowed and not after.signal_allowed
    assert before.profile == after.profile == "weekend_analysis_v1"
    assert before.version != after.version
    counts = Counter()
    folder = output / "closed" / instrument
    folder.mkdir(parents=True, exist_ok=True)
    for i, (left, right, signal, width) in enumerate(
        zip(
            (before.indicators, before.derived),
            (after.indicators, after.derived),
            (early.indicators, early.derived),
            (98, 87),
            strict=True,
        )
    ):

        def index(table):
            frame = table.to_pandas().set_index(f.KEY).sort_index()
            assert frame.index.is_unique
            return frame

        a, b, official = map(index, (left, right, signal))
        assert a.index.equals(b.index) and a.index.equals(official.index)
        assert len(a.columns) == width and a.columns.equals(b.columns)
        assert all("oi_" not in k for k in a)
        assert a.isna().equals(b.isna())
        np.testing.assert_allclose(
            a.to_numpy(float), b.to_numpy(float), atol=1e-8, rtol=1e-10, equal_nan=True
        )
        assert a[f.eligible(f.modes()[i])].equals(official[f.eligible(f.modes()[i])])
        if i == 0:
            failed = a.vp_quality_code != 0
            counts["vp_ok"] = int((~failed).sum())
            levels = [
                k
                for k in a
                if k.startswith("vp_")
                and k
                not in (
                    "vp_quality_code",
                    "vp_source_1m_coverage_ratio",
                    "vp_volume_conservation_ratio",
                )
            ]
            assert a.loc[failed, levels].isna().all().all()
            assert a.loc[~failed, "vp_poc_price"].notna().all()
        else:
            assert (
                a.loc[a.index.get_level_values("timeframe") == "4h", "opening_range_high"]
                .isna()
                .all()
            )
            assert a.session_vwap.notna().all() and official.session_vwap.isna().all()
            counts["crosses"] = int((a.cross_close_session_vwap_code != 0).sum())
            assert (official.cross_close_session_vwap_code == 0).all()
        counts["cells"] += a.size
        counts["defined"] += int(a.notna().sum().sum())
        pq.write_table(right, folder / f"analysis_l{i + 1}.parquet")
    return dict(counts, early=before.version, closed=after.version)


def confirm_factors(api, result, final):
    from collections import Counter

    import numpy as np

    f = api.factors
    prior = result.economics
    accepted = final.economics
    assert prior["manifest"] == FRIDAY and accepted["manifest"] == MONDAY
    assert (prior["data_version"], accepted["data_version"]) == (13478, 13484)
    for econ in (prior, accepted):
        assert econ["status"] == "reference_only" and not econ["sizing_allowed"]
    assert datetime.fromisoformat(prior["observed_at"]) < min(
        result.bars["bar_start_ts"].to_pylist()
    )
    assert result.provenance["front"] == "fixed_friday_contract"
    assert final.provenance["front"] == "pit_active_front"
    counts = Counter(x for fields in result.provenance["modes"] for x in fields.values())
    assert counts == dict(
        updated=65, held=83, held_week=5, reset_session=9, unavailable=14, suppressed=21
    )
    missing = result.coverage.to_pandas()
    missing = missing[missing[f.LAYERS[0]] == "outside_front_clock"]
    assert len(missing) == 2 and (missing.timeframe == "4h").all()
    assert (missing.ts.dt.tz_convert(api.MSK).dt.hour == 8).all()
    nulls = 0
    for early, complete, fields in zip(
        (result.indicators, result.derived),
        (final.indicators, final.derived),
        f.modes(),
        strict=True,
    ):
        a = early.to_pandas().set_index(f.KEY).sort_index()
        b = complete.to_pandas()
        b = (
            b[b.ts.dt.tz_convert(api.MSK).dt.date < result.trade_session_date]
            .set_index(f.KEY)
            .sort_index()
        )
        assert a.index.equals(b.index) and a.index.is_unique and len(a) == result.bars.num_rows - 2
        assert list(a.columns) == list(b.columns) == list(fields)
        assert a.isna().equals(b.isna())
        np.testing.assert_allclose(
            a.to_numpy(float), b.to_numpy(float), rtol=1e-10, atol=1e-8, equal_nan=True
        )
        for k, mode in fields.items():
            if mode == "suppressed":
                assert (a[k] == 0).all()
            elif mode in ("reset_session", "unavailable"):
                assert a[k].isna().all()
        nulls += int(a.isna().sum().sum())
    return nulls


def check_expiry_week(api, owner, reader, head, state):
    """The next Friday includes a recent roll as well as incompatible selections."""
    import numpy as np

    f = api.factors
    from unittest.mock import patch

    args = SimpleNamespace(
        instrument=["FUT_NASD", "FUT_BR", "FUT_BR"],
        release=None,
        manifest=None,
        market=None,
        output=None,
        head=head,
    )
    with patch.object(
        api, "after_nightly", side_effect=[f.FrontMismatch(), SimpleNamespace(version="accepted")]
    ) as issue:
        with pytest.raises(f.FrontMismatch, match="FUT_NASD"):
            api.publish_requested(args)
        assert [call.args[-1] for call in issue.call_args_list] == ["FUT_NASD", "FUT_BR"]
    for name in ("FUT_NASD", "FUT_PLD"):
        parent = api._friday(owner, reader, head, state, name)
        with pytest.raises(f.FrontMismatch, match="incompatible Friday"):
            f.history(reader, parent, "15m", f.PREFIX)
    parent = api._friday(owner, reader, head, state, "FUT_MIX")
    frame, ladder, accepted, _ = f.history(reader, parent, "4h", f.PREFIX)
    assert (frame.roll_epoch == frame.roll_epoch.iloc[-1]).sum() == 3
    _, derived = f.calculate(frame, ladder, len(frame), accepted[0])
    for key in (
        "sma_20_slope_5",
        "ema_20_slope_5",
        "divergence_price_ppo_hist_12_26_9_score",
        "divergence_price_roc_10_score",
    ):
        np.testing.assert_allclose(
            derived[key].iloc[-1], accepted[1][key][-1].as_py(), rtol=1e-10, atol=1e-8
        )


def exercise(root, out):
    import pyarrow.parquet as pq
    import weekend_inputs as wi
    import weekend_preparation as api

    (ROOT / ".tmp").mkdir(exist_ok=True)
    release = root / "release"
    manifest = root / "release-manifest.json"
    market = root / "market"
    owner = api.owners(release, manifest)
    friday, base, contracts, catalog, pages = archive(api, market, owner)
    monday = date(2026, 12, 14)
    cutoff = datetime(2026, 12, 14, 2, tzinfo=api.MSK)
    folder = market / PACKET / "packet"
    calendar = json.loads(api.pinned(folder / pages[wi.CALENDAR + "2026"]["path"], CAL))
    assert wi.off_day(calendar, date(2026, 12, 31))["is_traded"] == 0
    for day in (21, 22, 23):
        assert wi.off_day(calendar, date(2026, 2, day))["trade_session_date"] == "2026-02-24"
    with pytest.raises(ValueError, match="unsupported Monday"):
        api.read_preparation(
            release, manifest, market, out, "FUT_BR", "BRH6@MOEX", date(2026, 2, 23)
        )
    assert (
        wi.closed_dates(
            calendar, owner.schedule, date(2026, 11, 27), datetime(2026, 11, 30, 2, tzinfo=api.MSK)
        )
        == []
    )
    assert wi.closed_dates(
        calendar, owner.schedule, date(2026, 12, 18), datetime(2026, 12, 21, 2, tzinfo=api.MSK)
    ) == [date(2026, 12, 19), date(2026, 12, 20)]
    summary = {}
    with api._selected(market) as (reader, head, state, check):
        assert head == FINAL
        previous, expiry = api.accepted_session(market, head, date(2026, 12, 18))
        assert previous == EXPIRY
        check_expiry_week(api, owner, reader, previous, expiry)
        assert api._friday(owner, reader, previous, expiry, "FUT_SPYF") is None
        assert (
            api.read_preparation(
                release, manifest, market, out, "FUT_SPYF", "SFZ6@MOEX", date(2026, 12, 21)
            )
            is None
        )
        current = api._friday(owner, reader, head, state, "FUT_BR")
        assert current.secid == "BRF7" and current.revision == 19
        for instrument, contract in contracts.items():
            secid = contract["moex_secid"]
            assert contract["session_date"] == base["session"]
            (spec,) = [r for r in catalog if r["SECID"] == secid]
            term = wi.contract_term(owner, spec, secid, date.fromisoformat(base["session"]))
            parent = api.Parent(
                friday.revision,
                friday.binding_sha256,
                FRIDAY,
                base["data"],
                date.fromisoformat(base["session"]),
                instrument,
                secid,
                tuple(term),
            )
            exchange = recording(pages, folder, secid)
            result = api._publish(owner, reader, parent, out, cutoff, check, recorded=exchange)
            assert result.replay and not result.day_final
            assert result.trade_session_date == monday
            assert api._read(parent, out, replay=False) is None
            again = api._publish(owner, reader, parent, out, cutoff, check, recorded=exchange)
            assert again.version == result.version and result.bars.equals(again.bars)
            assert api._read(current, out, replay=True) is None
            table = result.bars
            assert {
                "open_interest",
                "economics_effective_from_ts",
                "execution_step_price_rub",
                "execution_margin_required_estimate",
                "oi_change_1",
                "sma_20",
            }.isdisjoint(table.column_names)
            assert set(table["timeframe"].to_pylist()) == {"15m", "1h", "4h"}
            directory = parent.location(out, True)
            raw = pq.read_table(directory / "raw_moex_history.parquet")
            canonical = pq.read_table(directory / "canonical_bars.parquet")
            assert canonical.num_rows == table.num_rows
            assert raw["open_interest"].null_count == raw.num_rows
            assert canonical["open_interest"].null_count == table.num_rows
            assert set(canonical["open_interest_availability_status"].to_pylist()) == {
                "MISSING_OBSERVATION"
            }
            final = api.read_preparation(
                release, manifest, market, out, instrument, secid + "@MOEX", monday
            )
            assert final.day_final and final.version == FINAL and not final.replay
            nulls = confirm_factors(api, result, final)
            analysis = confirm_analysis(api, result, final, out, instrument)
            prefix_invariance(api, reader, parent, result)
            keys = ["contour_id", "contract_id", "timeframe", "ts"]

            def index(t):
                rows = t.to_pylist()
                indexed = {tuple(row[k] for k in keys): row for row in rows}
                assert len(indexed) == len(rows)
                return indexed

            prior = index(table)
            complete = index(final.bars)
            weekend = {k: r for k, r in complete.items() if r["session_date"] < monday}
            assert prior == weekend, (instrument, len(prior), len(weekend))
            daily = [r for r in complete.values() if r["timeframe"] == "1d"]
            assert len(daily) == 1 and daily[0]["session_date"] == monday
            assert len(complete) > len(prior) + 1
            if instrument == "FUT_BR":
                rejected_inputs(api, owner, reader, parent, exchange, cutoff)
                simulated_monday(api, owner, root, reader, exchange, result)
                # r19 also retains the proved Monday 23:00 partial hour.
                late = [
                    r
                    for r in complete.values()
                    if r["timeframe"] == "1h" and r["ts"].astimezone(api.MSK).hour == 23
                ]
                assert [r["volume"] for r in late] == [9183]
                assert (raw.num_rows, len(prior), len(complete)) == (705, 100, 193)
                assert daily[0]["volume"] == 346507
                assert min(table["bar_start_ts"].to_pylist()).astimezone(api.MSK).hour == 9
                assert any(
                    r["bar_start_ts"].astimezone(api.MSK).strftime("%H:%M") == "09:59"
                    for r in prior.values()
                )
            summary[instrument] = dict(
                version=result.version,
                raw=raw.num_rows,
                early=len(prior),
                final=len(complete),
                features=result.indicators.num_rows,
                analysis=analysis,
                cells=result.indicators.num_rows * 197,
                nulls=nulls,
                prefix={k: v["prefix"] for k, v in result.provenance["seeds"].items()},
                fixing=result.economics["page_sha256"],
                step_rub=result.economics["step_price_rub"],
                margin=result.economics["initial_margin"],
            )
            print(instrument, summary[instrument], flush=True)
    # r19 includes repaired history. At the 13 December single-price opening
    # SVZ6 now equals VWAP exactly. The next hourly close crosses above it.
    assert summary["FUT_SILV"]["analysis"]["crosses"] == 21
    for k, total in dict(cells=208495, defined=190512, vp_ok=53, crosses=253).items():
        assert sum(r["analysis"][k] for r in summary.values()) == total
    (out / "readback.json").write_text(
        json.dumps(
            dict(parent=FRIDAY, closed=MONDAY, selected=FINAL, calendar=CAL, results=summary),
            indent=2,
        )
    )


def test_recorded_weekend(tmp_path):
    source = os.getenv("TA3000_WEEKEND_SOURCE")
    if not source:
        pytest.skip("requires the pinned December one-file release")
    root = Path(source)
    release = root / "release"
    paths = [
        str(ROOT / "deployment/duckdb-production"),
        str(release / "app/src"),
        str(release / "commands"),
        str(release / "provider"),
        str(release / "bench"),
        os.environ.get("PYTHONPATH", ""),
    ]
    subprocess.run(
        [sys.executable, "-B", "-P", __file__, source, str(tmp_path)],
        check=True,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(paths),
            "TA3000_MARKET_STORAGE_ROOT": str(root / "market"),
            "TA3000_MOEX_HISTORICAL_DATA_ROOT": str(root / "historical-research"),
        },
    )


if __name__ == "__main__":
    exercise(Path(sys.argv[1]), Path(sys.argv[2]))
