"""Read a selected DuckDB publication and its historical valuation together."""

from __future__ import annotations

import hashlib
import json
import re
from functools import lru_cache
from pathlib import Path

import duckdb

from trading_advisor_3000.product_plane.common.immutable_files import canonical_bytes

_PLAIN = (
    "research_datasets",
    "research_instrument_tree",
    "research_indicator_frames",
    "research_derived_indicator_frames",
    "continuous_front_roll_events",
    "continuous_front_adjustment_ladder",
    "continuous_front_qc_report",
)
_PRICED = ("research_bar_views", "continuous_front_bars", "research_derived_source_frames")
_FIELDS = {
    "min_step": "execution_min_step",
    "lot_volume": "execution_lot_volume",
    "step_price_rub": "execution_step_price_rub",
    "tick_value_currency": "execution_tick_value_currency",
    "fx_rate_to_rub": "execution_fx_rate_to_rub",
    "last_settle_price": "execution_last_settle_price",
    "margin_required_estimate": "execution_margin_required_estimate",
    "margin_buffer_pct": "execution_margin_buffer_pct",
    "effective_from_ts": "economics_effective_from_ts",
    "effective_to_ts": "economics_effective_to_ts",
    "model_quality": "margin_quality",
}


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _sha(value):
    _require(isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value), "invalid digest")
    return value


def _token(obj):
    return hashlib.sha256(canonical_bytes(obj)).hexdigest()


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs), "duplicate publication key")
    return obj


def _stamp(path):
    stat = path.stat()
    _require(not path.is_symlink() and stat.st_nlink == 1, f"invalid publication file: {path}")
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@lru_cache(maxsize=8)
def _digest(path, stamp):
    # A worker may run many strategies. Reuse a full-file verification only for the same file.
    with path.open("rb") as stream:
        value = hashlib.file_digest(stream, "sha256").hexdigest()
    _require(_stamp(path) == stamp, "catalog changed while verifying")
    return value


def _views(db, pin):
    for table in _PLAIN:
        db.execute(f"CREATE TEMP VIEW {table} AS FROM market_current.main.{table}")
    db.execute("CREATE TEMP VIEW canonical_contract_economics AS FROM money.main.economics")
    fields = ", ".join(f"p.{name}" for name in (*_FIELDS.values(), "execution_roll_exit"))
    for table in _PRICED:
        if table == "continuous_front_bars":
            extra = "p.contour_id='pit_active_front' AND p.contract_id=b.active_contract_id"
        else:
            extra = """p.contour_id=b.contour_id AND p.contract_id=b.contract_id
                       AND p.close_at=least(b.bar_end_ts,b.session_close_ts)"""
        db.execute(f"""
            CREATE TEMP VIEW {table} AS
            SELECT b.* EXCLUDE(execution_step_price_rub,execution_lot_volume,
                execution_tick_value_currency,execution_margin_required_estimate,
                execution_margin_buffer_pct,economics_effective_from_ts,economics_model_version),
                {fields}, '{pin}' AS economics_model_version
            FROM market_current.main.{table} b LEFT JOIN money.main.executions p
              ON p.dataset_version=b.dataset_version AND p.instrument_id=b.instrument_id
             AND p.timeframe=b.timeframe AND p.ts=b.ts AND {extra}
        """)


class Market:
    """Keep both catalogs read-only and refuse a selection change before returning results."""

    def __init__(self, production: Path):
        self.production = Path(production).resolve()
        self.root = self.production / "market"
        self._files: dict[Path, tuple] = {}
        self.db: duckdb.DuckDBPyConnection

    def _track(self, path):
        _require(path.resolve() == path, f"redirected publication path: {path}")
        return self._files.setdefault(path, _stamp(path))

    def _read(self, path, *, token=None, digest=None):
        self._track(path)
        raw = path.read_bytes()
        if digest:
            _require(hashlib.sha256(raw).hexdigest() == digest, f"file hash mismatch: {path}")
        doc = json.loads(raw, object_pairs_hook=_unique)
        if token:
            _require(_token(doc) == token, f"manifest hash mismatch: {path}")
        return doc

    def _publication(self):
        selector = self._read(self.root / "storage-selection.json")
        revision = selector["revision"]
        _require(
            selector["schema"] == "market_storage_selection.v1"
            and selector["engine"] == "duckdb"
            and type(revision) is int
            and revision > 0,
            "expected a DuckDB market selection",
        )
        key = _sha(selector["binding_sha256"])
        binding = self._read(self.root / "bindings" / f"{key}.json", digest=key)
        head = _sha(binding["research"]["snapshot_id"])
        data = _sha(binding["data"]["snapshot_id"])
        db_sha = _sha(binding["catalogs"]["market_current"]["sha256"])
        _require(
            binding["schema"] == "market_read_binding.v1"
            and binding["engine"] == "duckdb"
            and binding["research"]["manifest_sha256"] == head
            and binding["data"]["manifest_sha256"] == data
            and binding["data"] == binding["research_data_parent"]
            and binding["catalog_owners"] == dict(data="market_current", research="market_current")
            and binding["catalogs"]
            == {"market_current": {"path": "generations/market.duckdb", "sha256": db_sha}},
            "inconsistent market binding",
        )
        generations = self.root / "generations"
        accepted = self.root / "accepted" / head
        selection = dict(engine="duckdb", revision=revision, binding_sha256=key)
        _require(
            self._read(generations / "published_current.json")["id"] == head
            and self._read(accepted / "selected.json") == selection,
            "market selection is not the accepted head",
        )
        manifest = self._read(generations / f"{head}.json", token=head)
        source = _sha(manifest["compact"]["source"])
        original = self._read(generations / f"{source}.json", token=source)
        parent = self._read(
            self.root / "accepted" / source / "native-data-manifest.json", token=data
        )
        _require(
            manifest["db"] == "market.duckdb"
            and manifest["db_sha256"] == db_sha
            and manifest["data"] == data
            and parent["packet"] == manifest["input_id"]
            and all(manifest[k] == original[k] for k in ("data", "versions", "session", "rows"))
            and all(manifest["versions"][k]["id"] == v for k, v in parent["versions"].items())
            and manifest["checks"]
            and set(manifest["checks"].values()) == {"pass"}
            and all(k in manifest["versions"] for k in (*_PLAIN, *_PRICED)),
            "inconsistent published market manifests",
        )
        return dict(
            **selection,
            research_snapshot_id=head,
            data_snapshot_id=data,
            session=manifest["session"],
            market_sha256=db_sha,
        ), manifest["rows"]

    def _money(self, identity, rows):
        folder = self.production / "money-store" / identity["binding_sha256"]
        receipt = self._read(folder / "receipt.json")
        app = _sha(receipt["app_sha256"])
        manifests = list(self.production.glob(f"money-app-r*-{app[:16]}/manifest.json"))
        _require(len(manifests) == 1, "missing or ambiguous money release")
        self._read(manifests[0], digest=app)
        checks = self._read(folder / "checks.json", digest=_sha(receipt["checks_sha256"]))
        pin = dict(
            binding_sha256=identity["binding_sha256"],
            revision=identity["revision"],
            market_sha256=identity["market_sha256"],
            research=identity["research_snapshot_id"],
            app_sha256=app,
            db_sha256=_sha(receipt["db_sha256"]),
            checks_sha256=receipt["checks_sha256"],
        )
        version = "historical-go-v1-" + _token(pin)
        _require(
            receipt == dict(pin, version=version)
            and checks["session"] == identity["session"]
            and checks["routes"]
            == {k: rows[k] for k in (*_PRICED, "canonical_contract_economics")},
            "historical money receipt differs from selected publication",
        )
        identity.update(
            historical_money_version=version, money_sha256=pin["db_sha256"], money_app_sha256=app
        )
        return folder / "money.duckdb"

    def check_current(self):
        for path, stamp in self._files.items():
            _require(_stamp(path) == stamp, f"publication changed: {path}")
        for name in ("market-transaction.json", "maintenance.json", "onefile-install.json"):
            _require(not (self.root / name).exists(), "market publication in progress")
        for path in self._files:
            if path.suffix == ".duckdb":
                _require(not path.with_suffix(".duckdb.wal").exists(), "catalog has pending writes")

    def __enter__(self):
        self.identity, rows = self._publication()
        money = self._money(self.identity, rows)
        self.pin = self.identity["historical_money_version"]
        market = self.root / "generations" / "market.duckdb"
        for path, name in ((market, "market_sha256"), (money, "money_sha256")):
            _require(_digest(path, self._track(path)) == self.identity[name], f"bad seal: {path}")
        self.check_current()
        self.db = duckdb.connect(config={"threads": 2, "memory_limit": "2800MB"})
        try:
            self.db.execute("SET TimeZone='UTC'")
            self.db.execute("SET enable_progress_bar=false")
            for path, alias in ((market, "market_current"), (money, "money")):
                literal = path.as_posix().replace("'", "''")
                self.db.execute(f"ATTACH '{literal}' AS {alias} (READ_ONLY)")
            _views(self.db, self.pin)
            self.check_current()
            return self
        except BaseException:
            self.db.close()
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        self.db.close()
        if exc_type is None:
            self.check_current()

    def settlements(self, prior, row, pin):
        """Yield intervening clearing regimes in order before the actual bar."""
        _require(pin == self.pin, "different settlement publication")
        start = prior["economics_effective_to_ts"]
        stop = row["economics_effective_from_ts"]
        if prior["economics_effective_from_ts"] != stop and start != stop:
            contract = row["contract_id"]
            _require(contract == prior["contract_id"] and contract.endswith("@MOEX"), "settlement")
            points = self.db.execute(
                f"""
                SELECT {",".join(_FIELDS)} FROM money.main.economics
                WHERE instrument_id=? AND contract_id=?
                  AND effective_from_ts>=? AND effective_from_ts<?
                ORDER BY effective_from_ts
            """,
                [row["instrument_id"], contract.removesuffix("@MOEX"), start, stop],
            ).fetchall()
            for point in points:
                yield dict(zip(_FIELDS.values(), point, strict=True), economics_model_version=pin)
        yield row
