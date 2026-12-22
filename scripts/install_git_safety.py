"""Opt-in Git protection for one common object store, independent of checkout age."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
SETTINGS = {
    "maintenance.auto": "false",
    "gc.auto": "0",
    "pack.threads": "1",
    "pack.windowMemory": "64m",
    "pack.deltaCacheSize": "32m",
    "core.bigFileThreshold": "16m",
}
START = "# TA3000 generated data start"
END = "# TA3000 generated data end"


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "--no-optional-locks", "-C", str(root), *args],
        capture_output=True,
        encoding="utf-8",
        check=True,
        timeout=30,
    ).stdout.strip()


def check_path(path: Path) -> None:
    if (
        path.is_symlink()
        or path.resolve() != path
        or (
            path.exists()
            and getattr(path.lstat(), "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        )
    ):
        raise RuntimeError(f"Unexpected redirected path: {path}")


def common_store(root: Path) -> Path:
    for key in (
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_CONFIG",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
    ):
        if os.environ.get(key):
            raise RuntimeError(f"Unset {key} before installation")
    for i in range(int(os.environ.get("GIT_CONFIG_COUNT", "0"))):
        key = os.environ.get(f"GIT_CONFIG_KEY_{i}", "").lower()
        if key in {k.lower() for k in SETTINGS}:
            raise RuntimeError(f"Unset the process override for {key} before installation")
    if Path(git(root, "rev-parse", "--show-toplevel")).resolve() != root:
        raise RuntimeError("Pass a checkout root, including for a linked worktree")
    store = Path(git(root, "rev-parse", "--path-format=absolute", "--git-common-dir"))
    check_path(store)
    if store.name != ".git" or not (store / "objects").is_dir():
        raise RuntimeError("Expected a non-bare Git checkout with a common .git directory")
    return store


def exclusions(existing: bytes) -> bytes:
    source = (HERE.parent / ".gitignore").read_text(encoding="utf-8-sig")
    if source.count(START) != 1 or source.count(END) != 1:
        raise RuntimeError("Missing or repeated generated-data rules")
    rules = source.split(START, 1)[1].split(END, 1)[0].strip().splitlines()
    if not rules or any(not rule.startswith("/artifacts/") for rule in rules):
        raise RuntimeError("Invalid generated-data rules")
    missing = [line.encode() for line in rules if line.encode() not in existing.splitlines()]
    if not missing:
        return existing
    return existing + b"\n" + b"\n".join([START.encode(), *missing, END.encode(), b""])


def settings(root: Path, *scope: str) -> dict[str, str]:
    keys = {k.lower(): k for k in SETTINGS}
    data = git(root, "config", *scope, "--null", "--list")
    return {
        keys[key]: value
        for line in data.split("\0")
        for key, _, value in [line.partition("\n")]
        if key in keys
    }


def replace_file(path: Path, data: bytes) -> None:
    tmp = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with tmp:
            tmp.write(data)
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def install(root: Path, apply: bool) -> None:
    common = common_store(root)
    config, lock = common / "config", common / "config.lock"
    exclude = common / "info/exclude"
    target = common / "ta3000"
    launcher = target / "bounded_repack.py"
    receipt = target / "installation.json"
    for path in (config, lock, exclude.parent, exclude, target, launcher, receipt):
        check_path(path)
    if lock.exists() or (common / "gc.pid").exists() or (common / "index.lock").exists():
        raise RuntimeError("Git busy")
    prior_config = config.read_bytes()
    local = settings(root, "--local")
    for work_config in (common / "config.worktree", *common.glob("worktrees/*/config.worktree")):
        if work_config.exists():
            check_path(work_config)
            override = settings(root, "--file", str(work_config), "--includes")
            if any(value != SETTINGS[key] for key, value in override.items()):
                raise RuntimeError(f"Conflicting worktree settings in {work_config}")
    conflicts = [key for key, value in local.items() if value != SETTINGS[key]]
    if conflicts:
        raise RuntimeError(f"Review conflicting local values first: {conflicts}")
    operator = (HERE / launcher.name).read_bytes()
    old = {p: p.read_bytes() if p.exists() else None for p in (exclude, launcher, receipt)}
    prior_receipt, prior_operator = old[receipt], old[launcher]
    previous = json.loads(prior_receipt) if prior_receipt else {}
    if prior_operator is not None and prior_operator != operator:
        if previous.get("sha256") != hashlib.sha256(prior_operator).hexdigest():
            raise RuntimeError("Refusing to overwrite an unmanaged or locally modified launcher")
    new_exclude = exclusions(old[exclude] or b"")
    state = {
        "sha256": hashlib.sha256(operator).hexdigest(),
        "added_settings": previous.get("added_settings", sorted(SETTINGS.keys() - local.keys())),
        "prior_exclude_bytes": previous.get("prior_exclude_bytes", len(old[exclude] or b"")),
        "exclude_sha256": hashlib.sha256(new_exclude).hexdigest(),
    }
    new = {
        exclude: new_exclude,
        launcher: operator,
        receipt: (json.dumps(state, sort_keys=True, indent=2) + "\n").encode(),
    }
    changes = {p: data for p, data in new.items() if data != old[p]}
    print(
        common,
        "apply" if apply else "preview",
        sorted(SETTINGS.keys() - local.keys()),
        [p.name for p in changes],
    )
    if not apply:
        return
    if local == SETTINGS and not changes:
        if settings(root) != SETTINGS:
            raise RuntimeError("Effective worktree settings override local protection")
        return

    # Serialize with Git's config writer. Keep unrelated configuration byte-for-byte.
    updated: list[Path] = []
    stream = lock.open("xb")
    owned = True
    try:
        with stream:
            stream.write(prior_config)
        if config.read_bytes() != prior_config:
            raise RuntimeError("Config changed during installation")
        for key in sorted(SETTINGS.keys() - local.keys()):
            git(root, "config", "--file", str(lock), key, SETTINGS[key])
        if settings(root, "--file", str(lock)) != SETTINGS:
            raise RuntimeError("Staged Git config could not be verified")
        for path, data in changes.items():
            path.parent.mkdir(exist_ok=True)
            if (path.read_bytes() if path.exists() else None) != old[path]:
                raise RuntimeError(f"Concurrent change to {path}")
            replace_file(path, data)
            updated.append(path)
        if local != SETTINGS:
            os.replace(lock, config)
            owned = False
    except BaseException:
        for path in reversed(updated):
            if path.read_bytes() == new[path]:
                original = old[path]
                if original is None:
                    path.unlink()
                else:
                    replace_file(path, original)
        raise
    finally:
        if owned:
            lock.unlink(missing_ok=True)
    if settings(root) != SETTINGS:
        raise RuntimeError("Effective settings changed. Inspect the store before scheduling.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=HERE.parent)
    parser.add_argument("--apply", action="store_true", help="Apply to this common Git store")
    args = parser.parse_args()
    try:
        install(args.repo_root.resolve(strict=True), args.apply)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        print(f"Installation stopped: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
