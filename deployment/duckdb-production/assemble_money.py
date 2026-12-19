"""Assemble a new, application-only overlay. Never write into a native release."""

import argparse
import shutil
from pathlib import Path

from prepare_ledger_overlay import BASE, MAIN, apply_overlay
from pricing import digest, encode, inventory, read, require

HERE = Path(__file__).resolve().parent
READER = "app/src/trading_advisor_3000/product_plane/data_plane/market_reads.py"
SOURCES = {
    "archive.json.gz": "73a196269baeaa0cec7d2a8fb54391fd11bf42f936307675fdd208da69dfbba0",
    "targets.csv": "a353a2270a952cba09d4a394b35e80c6db96dd9c3c4be942edad189dc934c776",
}


def patch(path, before, after):
    s = path.read_text("utf8")
    require(s.count(before) == 1, "unexpected layout")
    s = s.replace(before, after)
    compile(s, str(path), "exec")
    path.write_bytes(s.encode())


def adapt(app):
    reader = app / READER
    patch(
        reader,
        '        if not isinstance(document["tables"], dict)',
        """            import pricing
            pricing.bind(self, document, _stamp)

        if not isinstance(document["tables"], dict)""",
    )
    patch(
        reader,
        '{self.selection.binding_sha256}"',
        """{self.selection.binding_sha256}" + getattr(self, "historical_money_version", "")""",
    )
    patch(
        reader,
        '            db.execute("SET enable_external_access=false")',
        """            import pricing
            pricing.views(db, self.historical_money_version)
            db.execute("SET enable_external_access=false")""",
    )
    patch(
        reader,
        "        alias = self._catalog_owners[self._owner(path)]",
        """        import pricing
        alias = self._catalog_owners[self._owner(path)]
        if path.stem in pricing.TABLES:
            return _identifier("money_" + path.stem)""",
    )
    live = app / "commands/live_defs.py"
    patch(live, "import subprocess\nimport sys", "import night_money")
    patch(
        live,
        """    subprocess.run(
        [sys.executable, "-B", "-u", "/release/commands/night.py", context.run_id], check=True
    )""",
        "    night_money.run(context.run_id)",
    )


def assemble(release, sources, output):
    manifest = release.parent / "release-manifest.json"
    require(
        digest(manifest) == BASE and inventory(release) == read(manifest)["files"], "release drift"
    )
    require(not output.resolve().is_relative_to(release.resolve()), "release is immutable")
    output.mkdir()
    (output / "shim").mkdir()
    (output / "shim/README.txt").write_bytes(
        b"Mask the checkout package shim so PYTHONPATH selects each application.\n"
    )
    shutil.copytree(release / "app/src", output / "app/src")
    apply_overlay(release, output, HERE)
    commands = output / "commands"
    commands.mkdir()
    shutil.copyfile(release / "commands/live_defs.py", commands / "live_defs.py")
    adapt(output)
    for module in ("pricing", "night_money", "finance_build", "historical_margin", "guard_proof"):
        shutil.copyfile(HERE / (module + ".py"), commands / (module + ".py"))
    (output / "sources").mkdir()
    for name, pin in SOURCES.items():
        dest = output / "sources" / name
        shutil.copyfile(sources / name, dest)
        require(digest(dest) == pin, "source archive changed")
    result = output / "manifest.json"
    result.write_bytes(encode(dict(release=BASE, main=MAIN, files=inventory(output))))
    return digest(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("release", "sources", "output"):
        parser.add_argument(name, type=Path)
    print(assemble(**vars(parser.parse_args())))
