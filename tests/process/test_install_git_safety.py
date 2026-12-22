"""Isolated Git stores only. No system config or real scheduled tasks."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
INSTALLER = ROOT / "scripts/install_git_safety.py"


def call(root, *args, ok=True, overrides=None):
    # A Git config value can legitimately be empty. Windows drops empty entries
    # when restoring the process environment, so change only the child's copy.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    env.update(overrides or {})
    result = subprocess.run(
        args, cwd=root, text=True, capture_output=True, check=False, timeout=30, env=env
    )
    assert (result.returncode == 0) is ok, result.stderr + result.stdout
    return result.stdout.strip()


def install(root, *args, ok=True, overrides=None):
    return call(
        root,
        sys.executable,
        "-I",
        "-B",
        str(INSTALLER),
        "--repo-root",
        str(root),
        *args,
        ok=ok,
        overrides=overrides,
    )


@pytest.fixture
def repo(tmp_path):
    base = tmp_path / "store with spaces"
    base.mkdir()
    call(base, "git", "init", "--quiet")
    call(base, "git", "config", "user.email", "test@example.invalid")
    call(base, "git", "config", "user.name", "Test")
    call(base, "git", "config", "core.hooksPath", "custom")
    call(base, "git", "commit", "-q", "--allow-empty", "-m", "root")
    return base


def test_shared_rules_exclude_data_without_hiding_reports(repo):
    (repo / ".gitignore").write_bytes((ROOT / ".gitignore").read_bytes())
    for name in (
        "new/run.delta/part",
        "new/part.parquet",
        "new/sample.arrow",
        "db.sqlite",
        "live.duckdb.wal",
        "cache.duckdb",
    ):
        call(repo, "git", "check-ignore", "-q", "artifacts/" + name)
    for name in ("artifacts/notes.md", "artifacts/a/report.json", "tests/data/part.parquet"):
        call(repo, "git", "check-ignore", "-q", name, ok=False)


def test_dry_run_worktrees_and_repeat_install(repo, tmp_path):
    other = tmp_path / "linked"
    call(repo, "git", "worktree", "add", "-q", "--detach", str(other))
    common = repo / ".git"
    config = common / "config"
    exclude = common / "info/exclude"
    original = config.read_bytes(), exclude.read_bytes()
    install(other)
    assert (config.read_bytes(), exclude.read_bytes()) == original
    assert not (common / "ta3000").exists()
    install(other, "--apply")
    assert exclude.read_bytes().startswith(original[1])
    for wd in (repo, other):
        for key, value in (
            ("gc.auto", "0"),
            ("maintenance.auto", "false"),
            ("pack.threads", "1"),
            ("pack.windowMemory", "64m"),
            ("pack.deltaCacheSize", "32m"),
            ("core.bigFileThreshold", "16m"),
            ("core.hooksPath", "custom"),
        ):
            assert call(wd, "git", "config", "--get", key) == value
        call(wd, "git", "check-ignore", "-q", "artifacts/test.parquet")
    operator = common / "ta3000/bounded_repack.py"
    assert operator.read_bytes() == (ROOT / "scripts/bounded_repack.py").read_bytes()
    old = [p.stat().st_mtime_ns for p in (config, exclude, operator)]
    install(repo, "--apply")
    assert old == [p.stat().st_mtime_ns for p in (config, exclude, operator)]


def test_settings_conflict_and_busy_store_leave_no_changes(repo):
    config = repo / ".git/config"
    call(repo, "git", "config", "pack.threads", "2")
    old = config.read_bytes()
    install(repo, "--apply", ok=False)
    assert config.read_bytes() == old
    assert not (repo / ".git/ta3000").exists()
    call(repo, "git", "config", "--unset", "pack.threads")
    lock = repo / ".git/config.lock"
    lock.write_bytes(b"busy")
    old = config.read_bytes()
    install(repo, "--apply", ok=False)
    assert config.read_bytes() == old and lock.read_bytes() == b"busy"
    assert not (repo / ".git/ta3000").exists()


def test_refuse_subdirectory_and_injected_git_dir(repo):
    sub = repo / "sub"
    sub.mkdir()
    install(sub, "--apply", ok=False)
    install(repo, "--apply", ok=False, overrides={"GIT_DIR": str(repo / ".git")})
    assert not (repo / ".git/ta3000").exists()


def test_worktree_override_is_not_overwritten(repo, tmp_path):
    other = tmp_path / "conflicting"
    call(repo, "git", "config", "extensions.worktreeConfig", "true")
    call(repo, "git", "worktree", "add", "-q", "--detach", str(other))
    call(other, "git", "config", "--worktree", "maintenance.auto", "true")
    config = repo / ".git/config"
    old = config.read_bytes()
    install(repo, "--apply", ok=False)
    assert config.read_bytes() == old
    assert not (repo / ".git/ta3000").exists()


def test_refuse_modified_operator(repo):
    install(repo, "--apply")
    launcher = repo / ".git/ta3000/bounded_repack.py"
    launcher.write_bytes(b"custom")
    install(repo, "--apply", ok=False)
    assert launcher.read_bytes() == b"custom"
