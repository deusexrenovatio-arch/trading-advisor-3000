"""Build a source-only ledger v4 overlay for the pinned accelerated DuckDB release."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

BASE = "b26beca6f87758a53499bcd84a7d2805c6bfa5362265f02e66590946a7fd339a"
MAIN = "5df70e1b3960939d8e040c1b1e87a782f998681e"
ROOT = "src/trading_advisor_3000/product_plane/"
BT = "research/backtests/"
IO = "research/io/loaders.py"
MODULES = "money engine results batch_runner ranking projection evaluation".split()
FILES = ("common/economics_contract.py", IO, *(BT + name + ".py" for name in MODULES))

# The regular market loader keeps the original dataset key. Only the authenticated
# binding can enable this scope. The stand-alone offline reader still uses its own key.
ADAPTER = '''"""Bind a complete public operation to the selected Research money identity."""
from functools import wraps

from trading_advisor_3000.product_plane.data_plane.market_reads import (
    active_market_reader,
    market_read_scope,
)
from trading_advisor_3000.product_plane.research.datasets.bar_usage import EXIT_ALLOWED

from .money import _published, historical_margin_run, is_historical_margin_run


def published_money(operation):
    @wraps(operation)
    def run(**kwargs):
        with market_read_scope() as selected:
            data = kwargs.get("dataset_output_dir")
            reader = (
                active_market_reader(data / "research_datasets.delta")
                if data is not None else selected
            )
            pin = getattr(reader, "historical_money_version", None)
            offline = data is None and is_historical_margin_run() and not _published.get()
            if pin is None or offline:
                return operation(**kwargs)
            if reader.selection.engine != "duckdb" or is_historical_margin_run():
                raise ValueError("unexpected historical margin context")
            with historical_margin_run(pin):
                token = _published.set(True)
                try:
                    for key in ("output_dir", "backtest_output_dir"):
                        path = kwargs.get(key)
                        if path is not None and path.name != pin:
                            kwargs[key] = path / pin
                    return operation(**kwargs)
                finally:
                    _published.reset(token)
    return run


HISTORY_START = "2022-12-16T00:00:00+03:00"


def historical_window(series_frames):
    from dataclasses import replace
    import pandas as pd

    retained = []
    for series in series_frames:
        def window(frame):
            if frame is not None:
                return frame.loc[frame.index >= pd.Timestamp(HISTORY_START)]
        signal = window(series.frame)
        if not signal.empty:
            retained.append(replace(series, frame=signal, signal_frame=window(series.signal_frame),
                                    execution_frame=window(series.execution_frame)))
    return retained


def verify_execution(series_frames, dataset_version):
    if not _published.get():
        return
    from .money import _history

    for series in series_frames:
        bars = series.execution_frame
        if bars is None or bars.empty:
            raise ValueError("missing execution frame")
        for field, expected in (
            ("dataset_version", dataset_version),
            ("economics_model_version", _history.get()),
            ("series_mode", series.series_mode),
        ):
            if not bars[field].eq(expected).fillna(False).all():
                raise ValueError(f"unverified {field}")
        scheduled = bars["execution_roll_exit"]
        flags = bars["bar_usage_flags"]
        valid = (
            bars["execution_close"].eq(bars["native_close"])
            & bars["session_open_ts"].notna()
            & bars["bar_end_ts"].ge(bars["ts"]) & bars["session_close_ts"].ge(bars["ts"])
            & scheduled.notna() & bars["is_roll_bar"].notna()
        )
        if scheduled.dtype.kind != "b" or not valid.fillna(False).all():
            raise ValueError("unverified native execution metadata")
        if series.series_mode == "contract":
            fixed = bars["contract_id"].eq(series.contract_id) & bars["price_space"].eq("native")
            if scheduled.any() or not fixed.fillna(False).all():
                raise ValueError("unverified fixed contract")
            continue
        if series.series_mode != "continuous_front":
            raise ValueError("unsupported reconstructed series")
        active = bars["active_contract_id"]
        epoch = bars["roll_epoch"]
        bound = active.notna() & active.ne("") & active.eq(bars["contract_id"]) & epoch.notna()
        if not bound.fillna(False).all():
            raise ValueError("unverified active contract")
        executable = bars["volume"].gt(0) & ((flags.fillna(0).astype(int) & EXIT_ALLOWED) != 0)
        if (scheduled & ~executable.fillna(False)).any():
            raise ValueError("scheduled exit is not executable")
        for identifiers in (active, epoch):
            change = identifiers.ne(identifiers.shift(-1))
            if not change.iloc[:-1].eq(scheduled.iloc[:-1]).fillna(False).all():
                raise ValueError("contract transition disagrees with scheduled exit")
'''


def _replace(source, marker, replacement):
    if source.count(marker) != 1:
        raise ValueError(f"unexpected source near {marker!r}")
    return source.replace(marker, replacement)


def _loader(main, deployed):
    start = deployed.index("    manifest_path = dataset_output_dir")
    stop = deployed.index("    filter_tokens =", start)
    imports = deployed[deployed.index("from trading_advisor_3000") : deployed.index("from .cache")]
    text = (
        main[: main.index("from trading_advisor_3000")]
        + imports
        + main[main.index("from .cache") :]
    )
    text = _replace(
        text, "def load_backtest_frames(", "@market_read_scope()\ndef load_backtest_frames("
    )
    text = _replace(
        text,
        "    filter_tokens = (",
        deployed[start:stop]
        + """    from ..backtests.money import current_money_model_version

    pin = getattr(reader, "historical_money_version", None)
    filter_tokens = (
        *publication_tokens,
        current_money_model_version(),
        pin or "strict",""",
    )
    text = _replace(
        text,
        '        merged = merged.drop(columns=execution_only, errors="ignore")',
        """        if pin is not None:
            for name in ("execution_close", "native_close", "execution_min_step",
                         "execution_step_price_rub"):
                execution_frame[name] = pd.to_numeric(execution_frame[name], errors="raise")
            execution_only.extend(
                name for name in merged if name.startswith(("economics_", "execution_"))
            )
        merged = merged.drop(columns=execution_only, errors="ignore")""",
    )
    return text.replace("read_delta_table_frame(", "market_read_frame(")


def _adapt(files, loader):
    files[IO] = _loader(files[IO], loader)
    files[BT + "publication_money.py"] = ADAPTER
    for module, public in (
        ("batch_runner", "run_backtest_batch"),
        ("projection", "project_runtime_candidates"),
        ("ranking", "rank_backtest_results"),
    ):
        path = BT + module + ".py"
        extra = ", verify_execution" if module == "batch_runner" else ""
        files[path] = _replace(
            _replace(
                files[path],
                "from .money import",
                f"from .publication_money import published_money{extra}\nfrom .money import",
            ),
            f"def {public}(",
            f"@published_money\ndef {public}(",
        )
    for path in (BT + "batch_runner.py", BT + "results.py"):
        marker = "from .money import current_money_model_version"
        files[path] = _replace(
            files[path], marker, marker.replace("import ", "import _published, ")
        )
    money = BT + "money.py"
    files[money] = _replace(
        _replace(
            files[money],
            "_history: ContextVar",
            '_published = ContextVar("published_margin", default=False)\n_history: ContextVar',
        ),
        "        if dataset_version != pinned:",
        """        expected = "daily-oi-msk-bf5bc36a" if _published.get() else pinned
        if dataset_version != expected:""",
    )
    # Preserve the ledger's adjacency, margin and cash checks for every settlement.
    from textwrap import indent

    text = files[money]
    start = text.index(
        "        current = execution_economics_from_row(", text.index("def _value_native_leg(")
    )
    end = text.index("        prior, previous = row, current", start)
    end = text.index("\n", end)
    files[money] = _replace(
        text,
        text[start:end],
        """        points = (row,)
        if _published.get():
            from pricing import settlements
            points = settlements(prior, row, _history.get())
        for row in points:
"""
        + indent(text[start:end], "    "),
    )
    engine = BT + "engine.py"
    files[engine] = _replace(
        files[engine],
        "    execution_metadata_columns = (",
        '    execution_metadata_columns = (\n        "instrument_id",\n        "contract_id",',
    )
    batch = BT + "batch_runner.py"
    text = _replace(
        files[batch],
        "data_plane.delta_runtime import read_delta_table_rows",
        "data_plane.market_reads import market_read_rows",
    )
    text = _replace(text, "read_delta_table_rows(", "market_read_rows(")
    text = _replace(
        text,
        "    selected_series = list(series_frames)",
        """    if _published.get():
        from .publication_money import historical_window
        series_frames = historical_window(series_frames)
    verify_execution(series_frames, request.dataset_version)
    selected_series = list(series_frames)""",
    )
    files[batch] = _replace(
        text,
        "    output_paths = write_backtest_artifacts(",
        """    if _published.get():
        from .publication_money import HISTORY_START
        batch_row.update(money_model_version=current_money_model_version(),
                         money_history_start=HISTORY_START,
                         uses_future_margin=True, projection_allowed=False)
    output_paths = write_backtest_artifacts(""",
    )
    results = BT + "results.py"
    files[results] = _replace(
        files[results],
        '                "cache_hit": "int",',
        """                "cache_hit": "int",
                **({"money_model_version": "string", "uses_future_margin": "boolean",
                    "money_history_start": "string",
                    "projection_allowed": "boolean"} if _published.get() else {}),""",
    )


OWNER = "app/src/trading_advisor_3000/dagster_defs/research_assets.py"
PATHS = """@market_read_scope()
def _result_root(data, results, *, projection=False):
    from trading_advisor_3000.product_plane.research.backtests.money import historical_margin_run

    root = Path(results).resolve()
    reader = active_market_reader(Path(data) / "research_datasets.delta")
    pin = getattr(reader, "historical_money_version", None)
    if root.name.startswith("historical-go-v1-") and root.name != pin:
        raise ValueError("campaign money pin changed")
    if pin is None:
        return root
    with historical_margin_run(pin):
        if projection:
            raise ValueError("historical margin results cannot be projected")
        return root if root.name == pin else root / pin


def _verify_parent(root, parent, table):
    if root.name.startswith("historical-go-v1-"):
        if Path(parent["table_path"]).resolve() != root / (table + ".delta"):
            raise ValueError("campaign parent belongs to a different money pin")


def _bound_campaign(ctx, profile=None):
    root = _result_root(ctx["materialized_root"], ctx["results_output_dir"])
    if not root.name.startswith("historical-go-v1-"):
        return ctx
    if profile is not None:
        _verify_parent(root, profile, "research_strategy_evaluation_profiles")
    paths = dict(ctx["output_paths"])
    for name in (*RESEARCH_BACKTEST_ASSETS, *RESEARCH_PROJECTION_ASSETS, "research_run_findings"):
        paths[name] = (root / f"{name}.delta").as_posix()
    if profile is not None:
        for name in RESEARCH_BACKTEST_ASSETS:
            if not has_delta_log(Path(paths[name])):
                raise ValueError(f"missing historical campaign result {name}")
    rows = read_delta_table_rows(Path(paths["research_backtest_batches"]))
    config = dict(ctx["research_config"], results_output_dir=root.as_posix())
    if (
        len(rows) != 1
        or rows[0]["campaign_run_id"] != ctx["campaign_run_id"]
        or rows[0]["dataset_version"] != config["dataset_version"]
        or rows[0]["strategy_space_id"] != config["strategy_space_id"]
        or rows[0]["money_model_version"] != "futures_trade_ledger.v4." + root.name
        or rows[0]["projection_allowed"] is not False
        or rows[0]["uses_future_margin"] is not True
    ):
        raise ValueError("unverified historical campaign batch")
    return dict(ctx, output_paths=paths, results_output_dir=root.as_posix(), research_config=config)


"""


def _campaign(source):
    text = _replace(source, "def _research_output_paths(", PATHS + "def _research_output_paths(")
    text = _replace(
        text,
        'final_results_root = run_root / "results"',
        'final_results_root = _result_root(materialized_root, run_root / "results")',
    )
    text = _replace(
        text,
        "resolved_results = results_output_dir.resolve()",
        "resolved_results = _result_root(resolved_materialized, results_output_dir)",
    )
    text = _replace(
        text,
        'return Path(str(_config_value(config, "results_output_dir"))).resolve()',
        'return _result_root(_materialized_output_dir(config), config["results_output_dir"])',
    )
    start = text.index("    del research_backtest_runs\n")
    end = text.index("    report = rank_backtest_results(", start)
    text = (
        text[:start]
        + """    results_output_dir = _results_output_dir(research_datasets)
    _verify_parent(results_output_dir, research_backtest_runs, "research_backtest_runs")
    _verify_parent(results_output_dir, research_strategy_stats, "research_strategy_stats")
    _verify_parent(results_output_dir, research_trade_records, "research_trade_records")
"""
        + text[end:]
    )
    start = text.index("    del research_strategy_rankings\n")
    end = text.index("    return {", start)
    text = (
        text[:start]
        + """    root = _results_output_dir(research_datasets)
    _verify_parent(root, research_strategy_rankings, "research_strategy_rankings")
    table_path = root / "research_strategy_evaluation_profiles.delta"
    if root.name.startswith("historical-go-v1-") and not has_delta_log(table_path):
        raise ValueError("missing historical campaign profiles")
"""
        + text[end:]
    )
    start = text.index("    research_datasets =", text.index("def research_signal_candidates("))
    text = (
        text[:start]
        + """    _result_root(
        _materialized_output_dir(config), config["results_output_dir"], projection=True
    )
"""
        + text[start:]
    )
    text = _replace(
        text,
        "    del research_strategy_evaluation_profiles",
        """    research_campaign_context = _bound_campaign(
        research_campaign_context, research_strategy_evaluation_profiles
    )""",
    )
    return _replace(
        text,
        '    output_paths = dict(campaign_context["output_paths"])',
        """    if set(materialized_assets).intersection(RESEARCH_BACKTEST_ASSETS):
        campaign_context = _bound_campaign(campaign_context)
    output_paths = dict(campaign_context["output_paths"])""",
    )


def _write(release: Path, output: Path, checkout: Path, *, copied: bool) -> dict:
    manifest = (release.parent / "release-manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != BASE:
        raise ValueError("unexpected base release manifest")
    pins = json.loads(manifest)["files"]
    if output.resolve().is_relative_to(release.resolve()):
        raise ValueError("destination inside source release")
    files = {}
    base = {}
    for name in (*FILES, BT + "publication_money.py"):
        deployed = "app/" + ROOT + name
        path = release / deployed
        if deployed in pins:
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != pins[deployed]:
                raise ValueError(f"source hash mismatch for {name}")
            base[name] = data.decode()
        elif path.exists():
            raise ValueError(f"unexpected source file {name}")
        if name in FILES:
            files[name] = subprocess.check_output(
                ["git", "--no-replace-objects", "-C", str(checkout), "show", f"{MAIN}:{ROOT}{name}"]
            ).decode()
    _adapt(files, base[IO])
    owner = (release / OWNER).read_bytes()
    if hashlib.sha256(owner).hexdigest() != pins[OWNER]:
        raise ValueError("unverified campaign owner")
    adapted = _campaign(owner.decode())
    compile(adapted, OWNER, "exec")
    written = {OWNER: adapted.encode()}
    for name, source in files.items():
        compile(source, name, "exec")
        written["app/" + ROOT + name] = source.encode()
    if copied:
        for name in written:
            dest = output / name
            if dest.resolve() != output.resolve() / name:
                raise ValueError(f"unverified target location {name}")
            if name in pins:
                if (
                    dest.stat().st_nlink != 1
                    or hashlib.sha256(dest.read_bytes()).hexdigest() != pins[name]
                ):
                    raise ValueError(f"expected independent unmodified copy of {name}")
            elif dest.exists():
                raise FileExistsError(dest)
    else:
        output.mkdir(parents=True, exist_ok=False)
    for name, content in written.items():
        dest = output / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("wb" if copied and name in pins else "xb") as target:
            target.write(content)
    return dict(
        base=BASE,
        main=MAIN,
        files={name: hashlib.sha256(data).hexdigest() for name, data in written.items()},
    )


def build(release: Path, output: Path, checkout: Path) -> dict:
    """Write a new overlay containing only the changed app/src files."""
    return _write(release, output, checkout, copied=False)


def apply_overlay(release: Path, output: Path, checkout: Path) -> dict:
    """Update an isolated copy with independently verified destinations."""
    return _write(release, output, checkout, copied=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    for argument in ("release", "output", "checkout"):
        parser.add_argument(argument, type=Path)
    args = parser.parse_args()
    operation = apply_overlay if args.apply else build
    print(json.dumps(operation(args.release, args.output, args.checkout), indent=2))
