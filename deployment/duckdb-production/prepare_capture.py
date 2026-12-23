"""Build an offline candidate against the sealed release. No activation or market writes."""

import argparse
import shutil
from pathlib import Path

from prepare_ledger_overlay import BASE
from pricing import digest, encode, inventory, read, require

HERE = Path(__file__).resolve().parent
APP = "406dea1a1ca4e738150963b4501eb5e1cb168e4408d0220aa76657ffc5f68524"
GUARD = "night-guard-20261219/deployment.json"
GUARD_SHA = "b94816a6836c68dbe12aa018522d97c6d989ee068753e7b7207fae85985f9d4b"
COMPOSE = "e608b47f4976148df90922a721ad05e6e182c94c2456840e35223800f46da766"
NIGHT = "commands/night.py"
ACQUIRE = "commands/acquisition.py"
PROVIDER = "provider/live_packet.py"
WINDOW = "commands/capture_window.py"


def checked_source(source):
    base = source / "release-manifest.json"
    app = source / ("money-app-r14-" + APP[:16])
    require(digest(base) == BASE and digest(source / GUARD) == GUARD_SHA, "wrong release")
    require(digest(source / "duckdb-compose.yml") == COMPOSE, "wrong mounts")
    require(
        digest(app / "manifest.json") == APP
        and inventory(app) == read(app / "manifest.json")["files"],
        "wrong money app",
    )
    manifest = read(base)
    require(inventory(source / "release") == manifest["files"], "release drift")
    return manifest


def rewrite(path, start, end, replacement):
    text = path.read_text("utf8")
    require(text.count(start) == 1, "unexpected source")
    first = text.index(start)
    last = text.index(end, first) if end else len(text)
    result = text[:first] + replacement + text[last:]
    compile(result, str(path), "exec")
    path.write_bytes(result.encode())


def build(source, output):
    source, output = source.resolve(strict=True), output.resolve()
    require(not output.is_relative_to(source), "destination overlaps input")
    manifest = checked_source(source)
    guard = read(source / GUARD)
    require(guard["release"] == BASE and guard["image"] == manifest["image"], "guard drift")
    output.mkdir()
    target = output / "release"
    shutil.copytree(source / "release", target)
    require(inventory(target) == manifest["files"], "release changed during copy")

    # Keep capture's public entry point and the native writer and admission checks.
    rewrite(
        target / ACQUIRE,
        "def capture(day):",
        None,
        "def capture(day):\n    from capture_window import capture as collect\n\n"
        "    return collect(day)\n",
    )
    rewrite(
        target / NIGHT,
        "        # The dated fixing",
        'if __name__ == "__main__":',
        """        from datetime import date

        from acquisition import capture
        from capture_window import dispatch

        calendar = capture(date.fromisoformat(until))
        return dispatch(calendar, session, until, selection, head, run_id, run)


""",
    )
    rewrite(
        target / NIGHT,
        "def run(day, run_id):",
        "    from resident_publish_contract",
        "def run(day, run_id, weekends):\n    from capture_window import check_calendar\n",
    )
    rewrite(
        target / NIGHT,
        "        packet = acquire(head, day)",
        "        chain = dict(",
        """        packet = acquire(head, day)
    require(
        packet.resolve().is_relative_to((root / "acquisitions").resolve()), "packet is not local"
    )
    check_calendar(packet, day, weekends)
    if not previous:
""",
    )
    # Observe transient errors after the existing log write and before its retry sleep.
    rewrite(
        target / PROVIDER,
        "                if exhausted:\n",
        '                    raise SourceTransportError(f"ISS retries exhausted',
        """                if hasattr(self, "capture_warning"):
                    self.capture_warning(exc, exhausted)
                if exhausted:
""",
    )
    module = (HERE / "capture_window.py").read_text("utf8")
    require(module.count(APP) == 1, "money pin drift")
    compile(module, WINDOW, "exec")
    (target / WINDOW).write_bytes(module.encode())
    files = inventory(target)
    changed = {k for k in files if files[k] != manifest["files"].get(k)}
    require(changed == {NIGHT, ACQUIRE, PROVIDER, WINDOW}, "unexpected release changes")
    require(files.keys() == manifest["files"].keys() | {WINDOW}, "unexpected release inventory")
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
