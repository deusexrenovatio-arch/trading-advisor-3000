"""Publish historical prices as the mandatory last step of the existing job."""

import fcntl
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
from finance_build import build, require
from guard_proof import guard_proof, predecessor
from pricing import (
    APP,
    PREFIX,
    TABLES,
    digest,
    encode,
    identity,
    read,
    receipt,
    token,
    verify,
    views,
)
from trading_advisor_3000.product_plane.common.storage_selection import (
    StorageSelection,
    current_storage_selection,
    storage_publication_fence,
)
from trading_advisor_3000.product_plane.data_plane.market_reads import _stamp

ROOT = Path(os.environ["TA3000_MARKET_STORAGE_ROOT"])
STORE = Path(os.environ["TA3000_MONEY_ROOT"])
MARKET = ROOT / "generations/market.duckdb"
NATIVE_PATH = "/release/commands:/workspace/src:/release/vendor:/release/bench:/release/provider"


def binding(selection):
    path = ROOT / "bindings" / (selection.binding_sha256 + ".json")
    require(digest(path) == selection.binding_sha256, "binding changed")
    return identity(selection, read(path))


def generation(head):
    require(len(head) == 64 and all(x in "0123456789abcdef" for x in head), "head")
    doc = read(ROOT / "generations" / (head + ".json"))
    require(token(doc) == head, "generation changed")
    return doc


def admitted(selection, head):
    for name in (
        "market-transaction.json",
        "maintenance.json",
        "onefile-install.json",
        "generations/market.duckdb.wal",
    ):
        require(not os.path.lexists(ROOT / name), "market busy")
    require(read(ROOT / "generations/published_current.json")["id"] == head, "prepared head")
    if (ROOT / "pending.json").exists():
        require(read(ROOT / "pending.json").get("published") == head, "pending publication")
    parent = binding(selection)
    require(parent["research"] == head, "selection moved")
    return parent, approved_generation(selection, head)


def approved_generation(selection, head):
    m = generation(head)
    document = read(ROOT / "bindings" / (selection.binding_sha256 + ".json"))
    guard_proof(ROOT, Path("/work"), selection, head, m, document)
    return m


def previous(m, revision):
    while revision > 1:
        key = m["previous"]
        s = StorageSelection(**read(ROOT / "accepted" / key / "selected.json"))
        parent = binding(s)
        require(s.revision == revision - 1 and parent["research"] == key, "broken ancestry")
        folder = STORE / s.binding_sha256
        if os.path.lexists(folder):
            return predecessor(parent, folder, APP, _stamp)
        revision, m = s.revision, approved_generation(s, key)
    raise ValueError("certified predecessor missing")


def readback(path):
    counts = {}
    with duckdb.connect(config={"threads": 2, "memory_limit": "2400MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("SET enable_progress_bar=false")
        for p, alias in ((MARKET, "market_current"), (path, "money")):
            db.execute(
                "ATTACH '" + p.as_posix().replace("'", "''") + "' AS " + alias + " (READ_ONLY)"
            )
        views(db, PREFIX + "0" * 64)
        for t in sorted(TABLES):
            n = db.execute(f"SELECT count(*) FROM market_current.main.{t}").fetchone()[0]
            key = "margin_quality" if t != "canonical_contract_economics" else "model_quality"
            rows, bound = db.execute(f"SELECT count(*),count({key}) FROM money_{t}").fetchone()
            require(n == rows == bound and n > 0, f"unbound {t}: {n}/{rows}/{bound}")
            counts[t] = n
    return counts


def write(folder, name, obj):
    with (folder / name).open("xb") as f:
        f.write(encode(obj))
        f.flush()
        os.fsync(f.fileno())


def publish(head, *, bootstrap=False):
    with (ROOT / ".night.lock").open("ab") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        selection = current_storage_selection(ROOT)
        parent, m = admitted(selection, head)
        before = _stamp(MARKET)
        require(digest(MARKET) == parent["market_sha256"], "parent bytes")
        folder = STORE / selection.binding_sha256
        candidate = None
        if os.path.lexists(folder):
            version = verify(parent, folder, _stamp)[1]
            require(
                readback(folder / "money.duckdb") == read(folder / "checks.json")["routes"],
                "readback",
            )
        else:
            if bootstrap:
                require(not any(STORE.iterdir()), "bootstrap requires empty store")
            prior = None if bootstrap else previous(m, selection.revision)
            candidate = Path(tempfile.mkdtemp(dir=STORE, prefix=".building-"))
            path = candidate / "money.duckdb"
            checks = build(MARKET, path, APP / "sources", prior)
            checks.update(
                child_bytes=path.stat().st_size, store_free_bytes=shutil.disk_usage(STORE).free
            )
            checks.update(
                routes=readback(path),
                session=m["session"],
                prior=prior.parent.name if prior else None,
            )
            write(candidate, "checks.json", checks)
            write(candidate, "receipt.json", receipt(parent, candidate))
            version = verify(parent, candidate, _stamp)[1]
        with storage_publication_fence(ROOT, selection):
            require(
                admitted(selection, head)[0] == parent and _stamp(MARKET) == before,
                "parent changed",
            )
            if candidate is not None:
                require(not os.path.lexists(folder), "publication exists")
                candidate.rename(folder)
            require(verify(parent, folder, _stamp)[1] == version, "different publication")
        print("historical valuation", head, version, flush=True)
        return version


def run(run_id):
    # The sealed native writer and its checks retain the native ABI and dependencies.
    env = {k: v for k, v in os.environ.items() if not k.startswith("TA3000_MONEY_")}
    env["PYTHONPATH"] = NATIVE_PATH
    command = [sys.executable, "-B", "-u", "/release/commands/night.py", run_id]
    head = ""
    with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, text=True) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            if line.strip():
                head = line.strip()
    if proc.returncode:
        raise subprocess.CalledProcessError(proc.returncode, command)
    publish(head)
