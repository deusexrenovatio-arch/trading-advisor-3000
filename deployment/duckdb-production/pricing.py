"""Bind application reads to exactly one historical valuation of a native head."""

import hashlib
import json
import os
import re
from functools import lru_cache
from pathlib import Path

from finance_build import FIELDS, KEYS, require

APP = Path(__file__).resolve().parents[1]
TABLES = {
    "canonical_contract_economics",
    "research_bar_views",
    "research_derived_source_frames",
    "continuous_front_bars",
}
PREFIX = "historical-go-v1-"


def plain(path):
    require(not path.is_symlink() and path.is_file() and path.stat().st_nlink == 1, str(path))
    return path


def digest(path):
    with plain(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def read(path):
    return json.loads(plain(path).read_bytes())


def encode(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def token(obj):
    return hashlib.sha256(encode(obj)).hexdigest()


def inventory(app):
    files = {}
    for p in app.rglob("*"):
        require(not p.is_symlink(), str(p))
        if p.is_file() and p != app / "manifest.json":
            files[p.relative_to(app).as_posix()] = digest(p)
    return files


@lru_cache(maxsize=1)
def verify_app(expected):
    path = APP / "manifest.json"
    require(digest(path) == expected and inventory(APP) == read(path)["files"], "money release")
    return expected


def app_pin():
    return verify_app(os.environ["TA3000_MONEY_APP_SHA256"])


def identity(selection, document):
    market = document["catalogs"]["market_current"]
    require(
        selection.engine == document["engine"] == "duckdb"
        and document["data"] == document["research_data_parent"]
        and market["path"] == "generations/market.duckdb"
        and set(document["catalog_owners"].values()) == {"market_current"}
        and len(document["catalogs"]) == 1,
        "money parent",
    )
    return dict(
        binding_sha256=selection.binding_sha256,
        revision=selection.revision,
        market_sha256=market["sha256"],
        research=document["research"]["snapshot_id"],
        app_sha256=app_pin(),
    )


def receipt(parent, folder):
    pin = dict(
        parent,
        db_sha256=digest(folder / "money.duckdb"),
        checks_sha256=digest(folder / "checks.json"),
    )
    return dict(pin, version=PREFIX + token(pin))


@lru_cache(maxsize=32)
def _verified(path, stamp):
    return digest(path)


def verify(parent, folder, stamp):
    require(folder.is_dir() and not folder.is_symlink(), "money generation missing")
    names = {p.name for p in folder.iterdir()}
    require(names == {"money.duckdb", "receipt.json", "checks.json"}, "unexpected money files")
    path = plain(folder / "money.duckdb")
    before = stamp(path)
    pin = dict(
        parent, db_sha256=_verified(path, before), checks_sha256=digest(folder / "checks.json")
    )
    version = PREFIX + token(pin)
    require(
        before == stamp(path) and read(folder / "receipt.json") == dict(pin, version=version),
        "historical valuation differs from its parent or receipt",
    )
    return (path, before), version


def bind(reader, document, stamp):
    parent = identity(reader.selection, document)
    folder = Path(os.environ["TA3000_MONEY_ROOT"]) / parent["binding_sha256"]
    catalog, version = verify(parent, folder, stamp)
    reader._catalogs["money"] = catalog
    reader.historical_money_version = version


def views(db, version):
    require(re.fullmatch(PREFIX + "[a-f0-9]{64}", version), "invalid historical pin")
    db.execute("CREATE TEMP VIEW money_canonical_contract_economics AS FROM money.main.economics")
    fields = ",".join("p." + v for v in [*FIELDS.values(), "execution_roll_exit"])
    for table in sorted(TABLES - {"canonical_contract_economics"}):
        join = " AND ".join(f"b.{k}=p.{k}" for k in KEYS.split(","))
        if table == "continuous_front_bars":
            join = join.replace("b.contour_id=", "'pit_active_front'=").replace(
                "b.contract_id=", "b.active_contract_id="
            )
        else:
            join += " AND p.close_at=least(b.bar_end_ts,b.session_close_ts)"
        db.execute(f"""CREATE TEMP VIEW money_{table} AS
            SELECT b.* EXCLUDE(execution_step_price_rub,execution_lot_volume,
                execution_tick_value_currency,execution_margin_required_estimate,
                execution_margin_buffer_pct,economics_effective_from_ts,economics_model_version),
                {fields}, '{version}' AS economics_model_version
            FROM market_current.main.{table} b LEFT JOIN money.main.executions p ON {join}""")


def settlements(prior, row, pin):
    """Supply every intervening settlement, never a synthetic execution or indicator bar."""
    start = prior["economics_effective_to_ts"]
    stop = row["economics_effective_from_ts"]
    if prior["economics_effective_from_ts"] != stop and start != stop:
        from trading_advisor_3000.product_plane.data_plane.market_reads import market_read_scope

        with market_read_scope() as reader:
            require(reader.historical_money_version == pin, "different settlement publication")
            contract = row["contract_id"]
            require(contract == prior["contract_id"] and contract.endswith("@MOEX"), "settlement")
            table = reader.logical_root / "canonical/economics/canonical_contract_economics.delta"
            rows = reader.read_arrow(
                table,
                columns=list(FIELDS),
                filters=[
                    ("instrument_id", "=", row["instrument_id"]),
                    ("contract_id", "=", contract.removesuffix("@MOEX")),
                    ("effective_from_ts", ">=", start.to_pydatetime()),
                    ("effective_from_ts", "<", stop.to_pydatetime()),
                ],
                sort=("effective_from_ts", "ascending"),
            )
            for point in rows.to_pylist():
                yield dict(
                    {dest: point[src] for src, dest in FIELDS.items()}, economics_model_version=pin
                )
    yield row
