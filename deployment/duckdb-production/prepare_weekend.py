"""Build a weekend candidate from the sealed r19 deployment without activating it."""

import argparse
import shutil
from pathlib import Path

from pricing import digest, encode, inventory, plain, read, require

HERE = Path(__file__).resolve().parent
BASE = "d68191a68f96bf3579df838bf76b3ffb9eda93e09f25204ef2ef4acf2863f47f"
APP = "fa176d7e0f0b49163bce4109955f1e564ecd62dafe24cad76bf1db1791619e0c"
GUARD = "night-guard-20261219/deployment.json"
GUARD_SHA = "2dea7f03b60ab211b494b93c73abf8594e10bdbf9ea547743a79a2fc9b92dba9"
COMPOSE = "bb53cf4d9bc09e95d28a4a290eed57805641cf88a09529dcaf8764daadff06b1"
SELECTION = "9ca589644299b0122190a1fb9844d59f5b6d2f741873e0c234477dfaff0998c4"
WEEK = "commands/week.py"
MANIFEST = "weekend-base.json"
MODULES = tuple(
    f"commands/weekend_{name}.py"
    for name in "inputs preparation l0 analysis context fixing factors night reader".split()
)

ANCHOR = """                    return head  # only closed or folded calendar dates remain
"""
HOOK = """                    if (until.weekday() == 6
                            and doc["session"] == str(until - timedelta(days=2))):
                        try:
                            from contextlib import redirect_stdout

                            # The money wrapper consumes the final line of native stdout.
                            with redirect_stdout(sys.stderr):
                                import weekend_night

                                weekend_night.prepare(selection, head, doc, calendar, run_id)
                        except Exception:
                            import traceback

                            print("weekend preparation failed", run_id, file=sys.stderr, flush=True)
                            traceback.print_exc(file=sys.stderr)
"""


def checked_source(source):
    base = source / "release-manifest.json"
    app = source / ("money-app-r17-" + APP[:16])
    require(digest(base) == BASE and digest(source / GUARD) == GUARD_SHA, "wrong release")
    require(digest(source / "duckdb-compose.yml") == COMPOSE, "wrong mounts")
    require(digest(source / "market/storage-selection.json") == SELECTION, "expected r19")
    require(
        digest(app / "manifest.json") == APP
        and inventory(app) == read(app / "manifest.json")["files"],
        "wrong money app",
    )
    manifest = read(base)
    guard = read(source / GUARD)
    require(guard["release"] == BASE and guard["image"] == manifest["image"], "guard drift")
    release = source / "release"
    require(
        not (release / "manifest.json").exists() and inventory(release) == manifest["files"],
        "release drift",
    )
    return manifest


def build(source, output):
    source, output = source.resolve(strict=True), output.resolve()
    require(not output.is_relative_to(source), "destination overlaps input")
    manifest = checked_source(source)
    output.mkdir()
    target = output / "release"
    shutil.copytree(source / "release", target)
    require(inventory(target) == manifest["files"], "release changed during copy")

    week = (target / WEEK).read_text("utf8")
    require(week.count(ANCHOR) == 1, "unexpected folded calendar branch")
    patched = week.replace(ANCHOR, HOOK + ANCHOR)
    compile(patched, WEEK, "exec")
    (target / WEEK).write_bytes(patched.encode())
    for name in MODULES:
        # Match git archive even in an autocrlf checkout.
        module = plain(HERE / Path(name).name).read_text("utf8")
        compile(module, name, "exec")
        with (target / name).open("xb") as stream:
            stream.write(module.encode())
    shutil.copyfile(source / "release-manifest.json", target / MANIFEST)
    require(digest(target / MANIFEST) == BASE, "base changed during copy")
    files = inventory(target)
    changed = {k for k in files if files[k] != manifest["files"].get(k)}
    require(changed == {WEEK, MANIFEST, *MODULES}, "unexpected release changes")
    require(files.keys() == manifest["files"].keys() | {MANIFEST, *MODULES}, "release inventory")

    guard = read(source / GUARD)
    require(checked_source(source) == manifest, "source changed during build")
    sealed = output / "release-manifest.json"
    sealed.write_bytes(encode(dict(manifest, files=files)))
    guard_path = output / GUARD
    guard_path.parent.mkdir()
    guard_path.write_bytes(encode(dict(guard, release=digest(sealed))))
    return digest(sealed)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    print(build(**vars(parser.parse_args())))
