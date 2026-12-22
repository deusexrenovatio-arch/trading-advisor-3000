from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pytest

from scripts import bounded_repack as op

windows = pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Objects")


@pytest.mark.parametrize(
    ("key", "value", "reason"),
    [
        ("msk_minute", 539, "outside_window"),
        ("msk_minute", 1230, "outside_window"),
        ("busy", "git.exe", "git_busy"),
        ("cpu_percent", 40.1, "cpu_busy"),
        ("available_bytes", 0, "low_ram"),
        ("commit_margin_bytes", 0, "low_commit_margin"),
        ("disk_free_bytes", 0, "low_disk"),
        ("packs", 80, "too_many_packs"),
        ("loose_bytes", 512 * 1024**2 + 1, "too_many_loose_bytes"),
        ("loose_objects", 255, "few_loose_objects"),
    ],
)
def test_load_limits(key, value, reason):
    metrics = dict(
        msk_minute=540,
        busy=None,
        cpu_percent=40,
        available_bytes=8 * op.GIB,
        commit_margin_bytes=8 * op.GIB,
        disk_free_bytes=8 * op.GIB,
        packs=79,
        loose_bytes=512 * 1024**2,
        loose_objects=256,
    )
    assert op.blockers(metrics) == []
    assert op.blockers({**metrics, key: value}) == [reason]


def test_scope_and_arguments(capsys):
    with pytest.raises(RuntimeError, match="installed copy"):
        op.checkout(Path(op.__file__))
    for args in (["--ru"], ["--scheduled", "-d"], ["--run", "--run"]):
        assert op.main(args) == 1
        assert json.loads(capsys.readouterr().out)["status"] == "error"
    assert op.REPACK == (*op.GIT, "repack", "-n", "-l", "--no-write-bitmap-index")
    assert "--unpacked" in op.COUNT


@windows
@pytest.mark.parametrize("name", ["worktrees/w1/index.lock", "refs/heads/codex/fix.lock"])
def test_nested_locks_block_work(tmp_path, name):
    git = tmp_path / ".git"
    (git / "objects/pack").mkdir(parents=True)
    lock = git / name
    lock.parent.mkdir(parents=True)
    lock.touch()
    assert op.busy(tmp_path) == str(lock)


@windows
def test_real_job_contains_child_and_grandchild():
    metrics = {}
    op.bounded(Path.cwd(), op.PROBE, time.monotonic() + 30, metrics)
    assert metrics["probe_processes"] >= 2
    assert 0 < metrics["peak_job_bytes"] <= metrics["job_limit_bytes"] == 4 * op.GIB


@windows
@pytest.mark.parametrize(
    ("argv", "count", "checks", "reason"),
    [
        ([], 256, [[]], "checked"),
        (["--check"], 256, [["git_busy"]], "git_busy"),
        (["--scheduled"], 256, [["too_many_loose_bytes"]], "too_many_loose_bytes"),
        (["--scheduled"], 255, [[]], "few_reachable_unpacked"),
        (["--run"], 256, [[], ["git_busy"]], "git_busy"),
        (["--scheduled"], 256, [[], []], "repacked"),
    ],
)
def test_only_new_reachable_objects_trigger_repack(
    monkeypatch, capsys, argv, count, checks, reason
):
    calls, saved = [], []
    mutex = op.create_mutex
    monkeypatch.setattr(op, "create_mutex", lambda *args: mutex(None, False, None))
    monkeypatch.setattr(op, "checkout", lambda path: Path.cwd())
    monkeypatch.setattr(op, "inspect_load", lambda *args: checks.pop(0))
    monkeypatch.setattr(op, "save_report", lambda path, report: saved.append(report))

    def fake_job(root, command, deadline, metrics):
        calls.append(command)
        return count

    monkeypatch.setattr(op, "bounded", fake_job)
    assert op.main(argv) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["reason"] == reason
    assert report["status"] == ("ok" if reason in {"checked", "repacked"} else "skip")
    assert saved == ([report] if argv == ["--scheduled"] else [])
    assert calls[0] == op.PROBE
    assert (op.REPACK in calls) == (reason == "repacked")
    if not argv or argv == ["--check"]:
        assert calls == [op.PROBE]
