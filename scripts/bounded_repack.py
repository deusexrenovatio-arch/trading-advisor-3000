"""Installed Windows operator. --check is read-only. --run and --scheduled can repack."""

from __future__ import annotations

import ctypes as c
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from ctypes import wintypes as w
from datetime import datetime, timedelta, timezone
from pathlib import Path

GIB = 1024**3
JOB_LIMIT = 4 * GIB
MIN_OBJECTS = 256
MSK = timezone(timedelta(hours=3))
GIT_EXE = Path(r"C:\Program Files\Git\cmd\git.exe")
GIT = (
    str(GIT_EXE),
    "--no-optional-locks",
    "-c",
    "maintenance.auto=false",
    "-c",
    "gc.auto=0",
    "-c",
    "pack.threads=1",
    "-c",
    "pack.windowMemory=64m",
    "-c",
    "pack.deltaCacheSize=32m",
    "-c",
    "core.bigFileThreshold=16m",
)
REPACK = (*GIT, "repack", "-n", "-l", "--no-write-bitmap-index")
PYTHON = (sys.executable, "-I", "-B", "-S", "-c")
PROBE = (*PYTHON, "import subprocess,sys; sys.exit(subprocess.call(sys.argv[1:]))", *PYTHON, "pass")
# The counter and its Git child run inside the same bounded job. Return the capped
# count as a Win32 exit code in a reserved range, distinct from Python errors.
COUNT = (
    *PYTHON,
    "import subprocess,sys\n"
    "with subprocess.Popen(sys.argv[1:],stdout=subprocess.PIPE) as p:\n"
    "    n=sum(1 for line in p.stdout)\n"
    f"sys.exit(1 if p.returncode else 1000+min(n,{MIN_OBJECTS}))",
    *GIT,
    "rev-list",
    "--objects",
    "--unpacked",
    "--all",
    "--no-object-names",
)


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def plain(path, directory=False):
    info = path.stat(follow_symlinks=False)
    test = stat.S_ISDIR if directory else stat.S_ISREG
    require(
        test(info.st_mode) and not info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT,
        f"Unexpected path type or reparse point: {path}",
    )
    return info


def checkout(script):
    script = script.absolute()
    git = script.parents[1]
    require(
        script == git / "ta3000" / "bounded_repack.py" and git.name == ".git",
        "Run the installed copy in .git/ta3000",
    )
    for folder in script.parents:
        plain(folder, directory=True)
    for path in (script, git / "HEAD", git / "config", GIT_EXE):
        plain(path)
    require(not (git / "commondir").exists(), "Expected an independent checkout")
    for path in (git / "objects", git / "objects/pack", git / "objects/info", git / "refs"):
        plain(path, directory=True)
    return git.parent


def inventory(root):
    objects = root / ".git/objects"
    count = size = 0
    for folder in objects.iterdir():
        if folder.name in ("info", "pack"):
            continue
        require(re.fullmatch("[0-9a-f]{2}", folder.name), f"Unexpected entry: {folder}")
        plain(folder, directory=True)
        for obj in folder.iterdir():
            require(re.fullmatch("[0-9a-f]{38}", obj.name), f"Unexpected object: {obj}")
            size += plain(obj).st_size
            count += 1
    return dict(
        loose_bytes=size,
        loose_objects=count,
        packs=sum(1 for _ in (objects / "pack").glob("*.pack")),
    )


# Win32 JOBOBJECT structures. Sizes and affinity are pointer-sized on x64.
class BasicLimits(c.Structure):
    _fields_ = [
        ("user_times", c.c_longlong * 2),
        ("flags", w.DWORD),
        ("working_sets", c.c_size_t * 2),
        ("process_count", w.DWORD),
        ("affinity", c.c_size_t),
        ("priority", w.DWORD),
        ("scheduling", w.DWORD),
    ]


class ExtendedLimits(c.Structure):
    _fields_ = [
        ("basic", BasicLimits),
        ("io_counters", c.c_ulonglong * 6),
        ("process_memory", c.c_size_t),
        ("job_memory", c.c_size_t),
        ("peak_process", c.c_size_t),
        ("peak_job", c.c_size_t),
    ]


class Accounting(c.Structure):
    _fields_ = [
        ("times", c.c_longlong * 4),
        ("faults", w.DWORD),
        ("total", w.DWORD),
        ("active", w.DWORD),
        ("terminated", w.DWORD),
    ]


JOB_ACCOUNTING = 1
JOB_EXTENDED_LIMITS = 9
JOB_FLAGS = 0x200 | 0x2000  # JOB_MEMORY and KILL_ON_JOB_CLOSE. No breakaway.
CREATE_SUSPENDED = 0x4


def bind(name, result, *args):
    fn = getattr(kernel, name)
    fn.argtypes, fn.restype = args, result
    return fn


if sys.platform == "win32":
    import _winapi

    kernel = c.WinDLL("kernel32", use_last_error=True)
    create_mutex = bind("CreateMutexW", w.HANDLE, w.LPVOID, w.BOOL, w.LPCWSTR)
    create_job = bind("CreateJobObjectW", w.HANDLE, w.LPVOID, w.LPCWSTR)
    set_info = bind("SetInformationJobObject", w.BOOL, w.HANDLE, c.c_int, w.LPVOID, w.DWORD)
    get_info = bind(
        "QueryInformationJobObject", w.BOOL, w.HANDLE, c.c_int, w.LPVOID, w.DWORD, w.LPVOID
    )
    assign = bind("AssignProcessToJobObject", w.BOOL, w.HANDLE, w.HANDLE)
    member = bind("IsProcessInJob", w.BOOL, w.HANDLE, w.HANDLE, c.POINTER(w.BOOL))
    resume = bind("ResumeThread", w.DWORD, w.HANDLE)


def checked(result):
    if not result:
        raise c.WinError(c.get_last_error())
    return result


def query(job, kind, struct):
    info = struct()
    checked(get_info(job, kind, c.byref(info), c.sizeof(info), None))
    return info


def bounded(root, args, deadline, metrics):
    require(args in (PROBE, COUNT, REPACK), "Unexpected command")
    require(time.monotonic() < deadline, "Job timed out")
    with ExitStack() as stack:
        job = checked(create_job(None, None))
        stack.callback(_winapi.CloseHandle, job)
        limits = ExtendedLimits()
        limits.basic.flags = JOB_FLAGS
        limits.job_memory = JOB_LIMIT
        checked(set_info(job, JOB_EXTENDED_LIMITS, c.byref(limits), c.sizeof(limits)))
        actual = query(job, JOB_EXTENDED_LIMITS, ExtendedLimits)
        require(
            actual.job_memory == JOB_LIMIT and actual.basic.flags == JOB_FLAGS,
            "Could not verify the 4 GiB job limit",
        )

        # Never pass caller-supplied arguments, alternate object paths or Git overrides.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("GIT_")}
        env.update(GIT_NO_LAZY_FETCH="1", GIT_DIR=str(root / ".git"), GIT_WORK_TREE=str(root))
        process, thread, _, _ = _winapi.CreateProcess(
            args[0],
            subprocess.list2cmdline(args),
            None,
            None,
            False,
            CREATE_SUSPENDED | (0 if args == PROBE else subprocess.BELOW_NORMAL_PRIORITY_CLASS),
            env,
            str(root),
            subprocess.STARTUPINFO(),
        )
        stack.callback(_winapi.CloseHandle, process)
        stack.callback(_winapi.CloseHandle, thread)
        try:
            checked(assign(job, process))
            inside = w.BOOL()
            checked(member(process, job, c.byref(inside)))
            require(inside.value, "Child outside the bounded job")
            require(resume(thread) == 1, "Could not resume the suspended child")
        except BaseException:
            # Assignment may have failed. In that case closing the job alone is insufficient.
            _winapi.TerminateProcess(process, 1)
            raise

        while _winapi.WaitForSingleObject(process, 250) == _winapi.WAIT_TIMEOUT:
            require(time.monotonic() < deadline, "Job timed out")
        result = _winapi.GetExitCodeProcess(process)
        counts = query(job, JOB_ACCOUNTING, Accounting)
        peak = query(job, JOB_EXTENDED_LIMITS, ExtendedLimits).peak_job
        metrics["peak_job_bytes"] = max(metrics.get("peak_job_bytes", 0), peak)
        metrics["job_limit_bytes"] = actual.job_memory
        if args == PROBE:
            metrics["probe_processes"] = counts.total
            require(counts.total >= 2, "Job inheritance not demonstrated")
        if args == COUNT:
            require(1000 <= result <= 1000 + MIN_OBJECTS, f"Object counter failed ({result})")
            return result - 1000
        require(result == 0, f"Bounded command failed ({result})")


class Performance(c.Structure):
    _fields_ = [
        ("size", w.DWORD),
        ("commit", c.c_size_t),
        ("limit", c.c_size_t),
        ("peak", c.c_size_t),
        ("ram", c.c_size_t),
        ("available", c.c_size_t),
        ("cache_and_kernel", c.c_size_t * 4),
        ("page", c.c_size_t),
        ("counts", w.DWORD * 3),
    ]


def resources(root):
    def ticks():
        idle, system, user = c.c_ulonglong(), c.c_ulonglong(), c.c_ulonglong()
        checked(kernel.GetSystemTimes(c.byref(idle), c.byref(system), c.byref(user)))
        return idle.value, system.value + user.value

    idle, total = ticks()
    time.sleep(1)
    idle2, total2 = ticks()
    require(0 <= idle2 - idle <= total2 - total and total2 > total, "Invalid CPU sample")
    perf = Performance()
    checked(kernel.K32GetPerformanceInfo(c.byref(perf), c.sizeof(perf)))
    return dict(
        cpu_percent=100 * (1 - (idle2 - idle) / (total2 - total)),
        available_bytes=perf.available * perf.page,
        commit_margin_bytes=(perf.limit - perf.commit) * perf.page,
        disk_free_bytes=shutil.disk_usage(root).free,
    )


class ProcessEntry(c.Structure):
    _fields_ = [
        ("size", w.DWORD),
        ("usage", w.DWORD),
        ("pid", w.DWORD),
        ("heap", c.c_size_t),
        ("details", w.DWORD * 5),
        ("exe", w.WCHAR * 260),
    ]


def git_process():
    snapshot = bind("CreateToolhelp32Snapshot", w.HANDLE, w.DWORD, w.DWORD)(2, 0)
    if snapshot == w.HANDLE(-1).value:
        raise c.WinError(c.get_last_error())
    try:
        entry = ProcessEntry()
        entry.size = c.sizeof(entry)
        first = bind("Process32FirstW", w.BOOL, w.HANDLE, c.POINTER(ProcessEntry))
        following = bind("Process32NextW", w.BOOL, w.HANDLE, c.POINTER(ProcessEntry))
        checked(first(snapshot, c.byref(entry)))
        while True:
            name = entry.exe.lower()
            if name == "git.exe" or name.startswith("git-"):
                return name
            if not following(snapshot, c.byref(entry)):
                require(c.get_last_error() == 18, "Incomplete process snapshot")
                return None
    finally:
        _winapi.CloseHandle(snapshot)


def lock_file(git):
    # Do not walk loose object fanouts, worktree checkout paths or reparse targets.
    pending = [git, git / "objects", git / "objects/pack"]
    while pending:
        folder = pending.pop()
        plain(folder, directory=True)
        for path in folder.iterdir():
            if (
                path.name.endswith(".lock")
                or path.name == "gc.pid"
                or path.name.startswith(("tmp_", ".tmp-"))
            ):
                return str(path)
            if folder == git and path.name in ("refs", "worktrees"):
                pending.append(path)
            elif folder.is_relative_to(git / "refs") or folder.is_relative_to(git / "worktrees"):
                info = path.stat(follow_symlinks=False)
                require(
                    not info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT,
                    f"Unexpected reparse point: {path}",
                )
                if stat.S_ISDIR(info.st_mode):
                    pending.append(path)
    return None


def busy(root):
    lock = lock_file(root / ".git")
    if lock:
        return lock
    return git_process()


def blockers(m):
    return [
        reason
        for blocked, reason in (
            (not 540 <= m["msk_minute"] < 1230, "outside_window"),
            (m["busy"], "git_busy"),
            (m["cpu_percent"] > 40, "cpu_busy"),
            (m["available_bytes"] < 8 * GIB, "low_ram"),
            (m["commit_margin_bytes"] < 8 * GIB, "low_commit_margin"),
            (m["disk_free_bytes"] < 8 * GIB, "low_disk"),
            (m["packs"] >= 80, "too_many_packs"),
            (m["loose_bytes"] > GIB // 2, "too_many_loose_bytes"),
            (m["loose_objects"] < MIN_OBJECTS, "few_loose_objects"),
        )
        if blocked
    ]


def inspect_load(root, metrics):
    metrics.update(resources(root))
    metrics["busy"] = busy(root)
    metrics.update(inventory(root))
    now = datetime.now(MSK)
    metrics["msk_minute"] = now.hour * 60 + now.minute
    return blockers(metrics)


def operate(root, mode, metrics):
    deadline = time.monotonic() + 600
    c.set_last_error(0)
    mutex = checked(create_mutex(None, False, r"Global\TA3000-BoundedRepack"))
    try:
        taken = c.get_last_error() == 183
        bounded(root, PROBE, time.monotonic() + 30, metrics)
        reasons = inspect_load(root, metrics)
        if taken:
            reasons.append("mutex_busy")
        if reasons:
            return "skip", ",".join(reasons)
        if mode == "--check":
            return "ok", "checked"
        count = bounded(root, COUNT, min(deadline, time.monotonic() + 90), metrics)
        metrics["reachable_unpacked_capped"] = count
        if count < MIN_OBJECTS:
            return "skip", "few_reachable_unpacked"
        reasons = inspect_load(root, metrics)
        if reasons:
            return "skip", ",".join(reasons)
        bounded(root, REPACK, deadline, metrics)
        return "ok", "repacked"
    finally:
        _winapi.CloseHandle(mutex)


def save_report(directory, report):
    f = tempfile.NamedTemporaryFile(dir=directory, delete=False, mode="w", encoding="utf-8")
    try:
        with f:
            json.dump(report, f)
        os.replace(f.name, directory / "last-scheduled.json")
    finally:
        Path(f.name).unlink(missing_ok=True)


def main(argv):
    mode = argv[0] if argv else "--check"
    report = {"mode": mode, "metrics": {}, "utc": datetime.now(timezone.utc).isoformat()}
    root = None
    try:
        require(len(argv) <= 1 and mode in ("--check", "--run", "--scheduled"), "Invalid mode")
        require(sys.platform == "win32" and c.sizeof(c.c_size_t) == 8, "Requires 64-bit Windows")
        root = checkout(Path(__file__))
        report["root"] = str(root)
        report["status"], report["reason"] = operate(root, mode, report["metrics"])
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        report.update(status="error", reason=str(error))
    if mode == "--scheduled" and root is not None:
        try:
            save_report(root / ".git/ta3000", report)
        except OSError as error:
            report.update(status="error", reason=f"Cannot store result: {error}")
    print(json.dumps(report))
    return int(report["status"] == "error")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
