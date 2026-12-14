"""The worktree GC predicate is a conjunction, and every conjunct retains alone.

Audit 2026-08-27: a merged-only sweep would have deleted four ACTIVE workers'
trees, because a worktree whose branch EQUALS main (the worker has not
committed yet) reads as "merged". The removal predicate here is a conjunction
of four independently load-bearing conditions — merged, clean, unowned by a
non-terminal dispatch, not the current checkout — and each test below pins one
condition by building a tree that ONLY that condition protects: revert the
condition and the test goes red.

Every precondition is built for real (b-235): real temp git repos, real
worktrees, a real ledger file under the isolated GOALFLIGHT_STATE_DIR. No
predicate answers are stubbed. Program exit codes are asserted on every run.
"""

from __future__ import annotations

import builtins
import contextlib
import datetime as dt
import fcntl
import fnmatch
import json
import os
from pathlib import Path
import random
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import threading
import time
import uuid
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import goalflight_compat  # noqa: E402
import goalflight_dispatch  # noqa: E402
import goalflight_dispatch_paths  # noqa: E402
import goalflight_journal  # noqa: E402
import goalflight_ledger  # noqa: E402
import goalflight_seat_dedupe  # noqa: E402
import goalflight_subprocess  # noqa: E402
import goalflight_watch  # noqa: E402
import goalflight_worktree_gc  # noqa: E402
import goalflight_worktree_pool  # noqa: E402
import goalflight_wake  # noqa: E402

SCRIPT = SCRIPTS / "goalflight_worktree_gc.py"


@pytest.fixture(autouse=True)
def _clear_native_seat_census(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if sys.platform != "darwin":
        return
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(cwd), *args],
        check=True, capture_output=True, text=True,
    )


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    """A real git repo with one commit on main — worktrees branch from it."""
    root = tmp_path / "main-repo"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "test@example.invalid")
    _git(root, "config", "user.name", "Test")
    (root / "a.txt").write_text("hello\n")
    _git(root, "add", "a.txt")
    _git(root, "commit", "-qm", "init")
    return root


def _add_worktree(repo: Path, tmp_path: Path, name: str) -> Path:
    path = tmp_path / name
    _git(repo, "worktree", "add", "-q", "-b", name, str(path))
    return path


def _add_pool_seat(repo: Path, dispatch_id: str) -> Path:
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    path = lease.path
    lease.release()
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    dead_pid = 2**30
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, path.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=dead_pid, start_token="exited-test-worker")
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()
    _write_ledger(
        dispatch_id,
        "complete",
        path,
        project_root=str(repo),
        terminal_state="complete",
        worker_pid=dead_pid,
        worker_identity={"pid": dead_pid, "start_token": "exited-test-worker"},
    )
    return path


def _add_pool_seats(repo: Path, prefix: str, count: int) -> list[Path]:
    leases = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"{prefix}-{index}")
        for index in range(count)
    ]
    for index in range(count):
        _git(repo, "commit", "--allow-empty", "-qm", f"advance integration tip {index}")
    for lease in leases:
        lease.release()
    paths = [lease.path for lease in leases]
    assert len(set(paths)) == count
    for index, path in enumerate(paths):
        dispatch_id = f"{prefix}-{index}"
        lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, path.name)
        with lock_path.open("r+", encoding="utf-8") as lock_file:
            metadata = goalflight_worktree_pool._lock_metadata(lock_file)
            metadata.update(pid=2**30, start_token=f"exited-{dispatch_id}")
            lock_file.seek(0)
            lock_file.truncate()
            json.dump(metadata, lock_file, sort_keys=True)
            lock_file.write("\n")
        _write_ledger(
            dispatch_id,
            "complete",
            path,
            project_root=str(repo),
            terminal_state="complete",
            worker_pid=2**30,
            worker_identity={"pid": 2**30, "start_token": f"exited-{dispatch_id}"},
        )
    return paths


def _commit_in(worktree: Path, filename: str = "work.txt") -> None:
    (worktree / filename).write_text("progress\n")
    _git(worktree, "add", filename)
    _git(worktree, "commit", "-qm", "worker progress")


def _merge_into_main(repo: Path, branch: str) -> None:
    _git(repo, "merge", "-q", "--no-ff", "--no-edit", branch)
    # A merged seat should be behind the integration tip. GC must retain any
    # checkout that still names the integration commit itself.
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")


def _add_read_only_checkout(repo: Path, index: int) -> Path:
    _commit_in(repo, f"read-only-base-{index}.txt")
    base = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.strip()
    path, _ = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    os.utime(path, (1, 1))
    return path


def _add_unregistered_read_only_checkout(repo: Path, name: str) -> Path:
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    path = root / name
    path.mkdir()
    _git(path, "init", "-q", "-b", "main")
    _git(path, "config", "user.email", "test@example.invalid")
    _git(path, "config", "user.name", "Test")
    (path / "tracked.txt").write_text("committed\n", encoding="utf-8")
    _git(path, "add", "tracked.txt")
    _git(path, "commit", "-qm", "initial")
    return path


def _write_ledger(dispatch_id: str, state: str, worker_cwd: Path | None, **extra: object) -> None:
    runs = goalflight_ledger.runs_dir(create=True)
    record = {
        "dispatch_id": dispatch_id,
        "state": state,
    }
    if (
        worker_cwd is not None
        and state in {"complete", "failed", "error", "cancelled", "idle_timeout"}
        and "worker_pid" not in extra
        and "worker_identity" not in extra
    ):
        dead_pid = 2**30
        record.update(
            worker_pid=dead_pid,
            worker_identity={"pid": dead_pid, "start_token": "exited-test-worker"},
        )
    if worker_cwd is not None:
        record["worker_cwd"] = str(worker_cwd)
        record["project_root"] = str(worker_cwd)
    record.update(extra)
    name = goalflight_compat.safe_dispatch_filename(dispatch_id)
    (runs / f"{name}.json").write_text(json.dumps(record), encoding="utf-8")


def _run(
    repo_arg: Path, *extra: str, seed_terminal: bool = True
) -> tuple[subprocess.CompletedProcess[str], dict]:
    if seed_terminal and not goalflight_ledger.runs_dir(create=False).exists():
        _write_ledger("test-terminal-ledger-row", "complete", None)
    if sys.platform == "darwin":
        bootstrap = """
import runpy
import sys
from pathlib import Path

script = sys.argv[1]
arguments = sys.argv[2:]
sys.path.insert(0, str(Path(script).parent))
import goalflight_worktree_pool
import goalflight_seat_dedupe
goalflight_worktree_pool._seat_cwd_snapshot = lambda *_args, **_kwargs: []
goalflight_seat_dedupe._seat_has_open_handles = lambda *_args, **_kwargs: False
sys.argv = [script, *arguments]
runpy.run_path(script, run_name="__main__")
"""
        command = [
            sys.executable, "-c", bootstrap, str(SCRIPT),
            str(repo_arg), "--json", *extra,
        ]
    else:
        command = [sys.executable, str(SCRIPT), str(repo_arg), "--json", *extra]
    done = subprocess.run(
        command,
        capture_output=True, text=True,
    )
    assert done.returncode == 0, f"exit {done.returncode}: {done.stderr}"
    return done, json.loads(done.stdout)


def _entry(report: dict, path: Path) -> dict:
    wanted = os.path.realpath(path)
    for entry in report["entries"]:
        if os.path.realpath(entry["path"]) == wanted:
            return entry
    raise AssertionError(f"no entry for {path} in {report['entries']}")


def _isolate_dispatch_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = tmp_path / "machine-state"
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "codex-state"))
    monkeypatch.setenv(
        "GOALFLIGHT_SEAT_ARCHIVE_DIR",
        str(tmp_path / "goal-flight-home" / ".goal-flight" / "seat-archive"),
    )
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(state / "dispatch"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_WAIT_S", "0")
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    monkeypatch.setenv("GOALFLIGHT_WAKE_LEDGER", str(tmp_path / "wake-ledger"))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE", str(tmp_path / "task-store"))


def _disk_floor_wait_inputs(
    samples: list[int],
) -> tuple[object, object, object, list[float]]:
    now = [0.0]
    sleeps: list[float] = []

    def free_space_reader(_path: Path) -> SimpleNamespace:
        sample_index = min(len(sleeps), len(samples) - 1)
        return SimpleNamespace(free=samples[sample_index])

    def clock() -> float:
        return now[0]

    def sleeper(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    return free_space_reader, clock, sleeper, sleeps


def _inject_disk_floor_wait(
    monkeypatch: pytest.MonkeyPatch,
    samples: list[int],
) -> list[float]:
    reader, clock, sleeper, sleeps = _disk_floor_wait_inputs(samples)
    admit = goalflight_dispatch._admit_dispatch_disk_floor
    monkeypatch.setattr(
        goalflight_dispatch,
        "_admit_dispatch_disk_floor",
        lambda: admit(clock=clock, sleeper=sleeper, free_space_reader=reader),
    )
    return sleeps


def _dead_synthetic_owner_identities(
    monkeypatch: pytest.MonkeyPatch, *tokens: str
) -> None:
    """Keep fake dead-PID fixtures deterministic when host process probes are slow."""
    dead_tokens = set(tokens)
    real_identity_match = goalflight_compat.process_identity_matches
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: False
        if token in dead_tokens
        else real_identity_match(pid, token),
    )
    real_lock_liveness = goalflight_worktree_pool._lock_identity_liveness
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_lock_identity_liveness",
        lambda metadata: False
        if metadata.get("pid") == 2**30
        and metadata.get("start_token") in dead_tokens
        else real_lock_liveness(metadata),
    )


def _worktree_paths(repo: Path) -> set[str]:
    done = subprocess.run(
        ["git", "-C", str(repo), "worktree", "list", "--porcelain"],
        check=True, capture_output=True, text=True,
    )
    return {
        os.path.realpath(line.split(" ", 1)[1])
        for line in done.stdout.splitlines()
        if line.startswith("worktree ")
    }


def test_terminal_outcome_is_emitted_without_terminal_gc(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(repo)
    dispatch_id = "terminal-outcome-order"
    events: list[str] = []
    real_print = builtins.print

    def record_print(*args: object, **kwargs: object) -> None:
        if args and isinstance(args[0], str) and args[0].startswith("DISPATCH-END "):
            events.append("outcome")
        real_print(*args, **kwargs)

    monkeypatch.setattr(builtins, "print", record_print)
    result = goalflight_dispatch.main(
        [
            "--unregistered-forced",
            "--in-place",
            "--agent",
            "test-dispatch",
            "--dispatch-id",
            dispatch_id,
            "--tail",
            str(tmp_path / f"{dispatch_id}.tail"),
            "--status-json",
            str(tmp_path / f"{dispatch_id}.status.json"),
            "--poll-secs",
            "0.02",
            "--max-idle-secs",
            "5",
            "--foreground",
            "--",
            sys.executable,
            "-c",
            f"print('COMPLETE: {dispatch_id} — ok', flush=True)",
        ]
    )

    assert result == 0
    assert events == ["outcome"]


def test_disk_floor_zero_wait_refuses_before_worker_spawn(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(repo)
    _isolate_dispatch_state(tmp_path, monkeypatch)
    assert goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES == 10_000_000_000
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", "0")
    sleeps = _inject_disk_floor_wait(
        monkeypatch,
        [goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES - 1_000_000_000],
    )
    marker = tmp_path / "must-not-spawn"
    before = _worktree_paths(repo)
    waited = []
    seat_calls = []
    real_seat_acquire = goalflight_worktree_pool.acquire_worktree_seat

    def track_capacity_wait(*_args, **_kwargs):
        waited.append(True)
        return "unexpected-lease"

    def track_seat(*args, **kwargs):
        seat_calls.append(True)
        return real_seat_acquire(*args, **kwargs)

    monkeypatch.setattr(goalflight_dispatch, "_acquire_capacity", track_capacity_wait)
    monkeypatch.setattr(goalflight_worktree_pool, "acquire_worktree_seat", track_seat)

    result = goalflight_dispatch.main(
        [
            "--unregistered-forced", "--worktree", "HEAD", "--agent", "test-dispatch",
            "--dispatch-id", "disk-floor-low", "--tail", str(tmp_path / "low.tail"),
            "--status-json", str(tmp_path / "low.status.json"), "--foreground", "--",
            sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).touch()",
        ]
    )

    assert result == 75
    assert not waited
    assert not seat_calls
    assert sleeps == []
    assert not marker.exists()
    assert _worktree_paths(repo) == before
    error = capsys.readouterr().err
    assert "waiting for free space" not in error
    assert "9.0 GB" in error
    assert "10 GB floor" in error
    assert error.startswith(
        "goalflight_dispatch: refusing worker launch before seat allocation: "
    )


def test_disk_floor_is_not_rechecked_when_free_space_drops_during_seat_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    free = [goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES + 1]
    binds = []

    def busy(_args):
        binds.append(True)
        if len(binds) == 1:
            free[0] = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES - 1
            raise goalflight_worktree_pool.WorktreeSeatUnavailable("seat busy")
        return None

    def floor_was_rechecked():
        raise AssertionError("disk floor was checked again during seat admission")

    monkeypatch.setattr(goalflight_dispatch, "_check_dispatch_disk_floor", floor_was_rechecked)
    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", busy)
    monkeypatch.setattr(goalflight_dispatch, "_pinned_worktree_seat_name", lambda _args: None)
    monkeypatch.setattr(goalflight_dispatch.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(goalflight_dispatch, "_project_root", lambda _args: tmp_path)
    monkeypatch.setattr(goalflight_dispatch, "_worker_cwd", lambda _args: tmp_path)
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_worktree_occupancy", lambda *_args: None)
    args = SimpleNamespace(
        capacity_wait_s=1,
        from_queue=False,
        _worktree_wait_notified=True,
        _worktree_capacity_lease_active=False,
        in_place=True,
        cwd=str(tmp_path),
        read_only=False,
    )

    assert goalflight_dispatch._admit_dispatch_worktree(args) is None

    assert len(binds) == 2
    assert args._worktree_capacity_lease_active is False


def test_disk_floor_refuses_on_low_sample_even_when_another_path_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    paths = iter([tmp_path / "home", tmp_path / "state", tmp_path / "codex"])
    monkeypatch.setattr(goalflight_dispatch.Path, "home", classmethod(lambda _cls: next(paths)))
    monkeypatch.setattr(goalflight_compat, "resolve_state_dir", lambda: next(paths))
    monkeypatch.setattr(goalflight_compat, "nearest_existing_path", lambda path: path)

    def disk_usage(path):
        if path.name == "home":
            return SimpleNamespace(free=floor - 1)
        raise PermissionError("space query unavailable")

    monkeypatch.setattr(goalflight_dispatch.shutil, "disk_usage", disk_usage)

    allowed, detail = goalflight_dispatch._check_dispatch_disk_floor()

    assert not allowed
    assert "home=10.0 GB" in detail
    assert "below the 10 GB floor" in detail
    assert "PermissionError" in detail


def test_home_path_measurement_error_is_one_allow_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        goalflight_dispatch.Path,
        "home",
        classmethod(lambda _cls: (_ for _ in ()).throw(OSError("HOME unavailable"))),
    )
    monkeypatch.setattr(goalflight_compat, "resolve_state_dir", lambda: tmp_path)
    monkeypatch.setattr(goalflight_compat, "nearest_existing_path", lambda path: path)
    monkeypatch.setattr(
        goalflight_dispatch.shutil,
        "disk_usage",
        lambda _path: SimpleNamespace(
            free=goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES + 1
        ),
    )

    allowed, detail = goalflight_dispatch._check_dispatch_disk_floor()

    assert allowed
    assert detail.startswith("warning: could not measure free space")
    assert "home: OSError: HOME unavailable" in detail
    assert "10.0 GB" in detail


def test_disk_floor_waits_for_recovery_before_running_worker(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(repo)
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", "90")
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    sleeps = _inject_disk_floor_wait(
        monkeypatch,
        [floor - 1, floor + 2_000_000_000],
    )
    marker = tmp_path / "spawned"
    dispatch_id = "disk-floor-high"

    result = goalflight_dispatch.main(
        [
            "--unregistered-forced", "--in-place", "--agent", "test-dispatch",
            "--dispatch-id", dispatch_id, "--tail", str(tmp_path / f"{dispatch_id}.tail"),
            "--status-json", str(tmp_path / f"{dispatch_id}.status.json"),
            "--poll-secs", "0.02", "--max-idle-secs", "5", "--foreground", "--",
            sys.executable, "-c",
            f"from pathlib import Path; Path({str(marker)!r}).touch(); "
            f"print('COMPLETE: {dispatch_id} — ok', flush=True)",
        ]
    )

    assert result == 0
    assert sleeps == [30]
    assert marker.is_file()
    error = capsys.readouterr().err
    assert "waiting for free space" in error
    assert "floor 10 GB, resume at 12 GB, up to 90 s" in error


def test_disk_floor_timeout_refuses_with_existing_prefix(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(repo)
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", "645")
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    sleeps = _inject_disk_floor_wait(monkeypatch, [floor - 1, floor + 1_000_000_000])
    marker = tmp_path / "must-not-spawn-after-timeout"

    result = goalflight_dispatch.main(
        [
            "--unregistered-forced", "--in-place", "--agent", "test-dispatch",
            "--dispatch-id", "disk-floor-timeout", "--tail", str(tmp_path / "timeout.tail"),
            "--status-json", str(tmp_path / "timeout.status.json"), "--foreground", "--",
            sys.executable, "-c", f"from pathlib import Path; Path({str(marker)!r}).touch()",
        ]
    )

    assert result == 75
    assert sleeps == [30] * 21 + [15]
    assert not marker.exists()
    error = capsys.readouterr().err
    assert "waiting for free space" in error
    assert error.count("still waiting for free space") == 2
    assert error.endswith(
        "goalflight_dispatch: refusing worker launch before seat allocation: "
        "free space home=11.0 GB, state=11.0 GB, codex state=11.0 GB is below "
        "the 12 GB resume threshold (10 GB floor)\n"
    )


def test_disk_floor_hysteresis_waits_for_floor_plus_two_gb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", "90")
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    reader, clock, sleeper, sleeps = _disk_floor_wait_inputs(
        [floor - 1, floor + 1_000_000_000, floor + 2_000_000_000]
    )

    assert goalflight_dispatch._admit_dispatch_disk_floor(
        clock=clock,
        sleeper=sleeper,
        free_space_reader=reader,
    )

    assert sleeps == [30, 30]


@pytest.mark.parametrize("wait_value, expected_wait", [
    ("broken", 1800), ("-1", 0), ("nan", 1800), ("inf", 1800), ("-inf", 1800),
])
def test_disk_floor_wait_budget_invalid_values(monkeypatch, wait_value, expected_wait):
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", wait_value)
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    reader, clock, sleeper, sleeps = _disk_floor_wait_inputs([floor - 1])
    assert not goalflight_dispatch._admit_dispatch_disk_floor(
        clock=clock, sleeper=sleeper, free_space_reader=reader,
    )
    assert sum(sleeps) == expected_wait


def test_disk_floor_first_sample_above_floor_launches_immediately(monkeypatch):
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    reader, clock, sleeper, sleeps = _disk_floor_wait_inputs([floor + 1_000_000_000])
    assert goalflight_dispatch._admit_dispatch_disk_floor(
        clock=clock, sleeper=sleeper, free_space_reader=reader,
    )
    assert sleeps == []


def test_disk_floor_warning_during_recovery_allows_and_logs(monkeypatch, capsys):
    floor = goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    reader, clock, sleeper, sleeps = _disk_floor_wait_inputs([floor - 1, floor + 1_000_000_000])
    calls = [0]

    def read_space(path):
        calls[0] += 1
        if sleeps and calls[0] % 3 == 0:
            raise PermissionError("measurement unavailable")
        return reader(path)

    assert goalflight_dispatch._admit_dispatch_disk_floor(
        clock=clock, sleeper=sleeper, free_space_reader=read_space,
    )
    assert sleeps == [30]
    assert "warning: could not measure free space" in capsys.readouterr().err


def test_acp_floor_refuses_before_seat_or_codex_home(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import goalflight_acp_run

    monkeypatch.chdir(repo)
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS", "0")
    dispatch_id = "acp-disk-floor-low"
    home = Path(os.environ["GOALFLIGHT_CODEX_STATE_DIR"]) / "dispatch-homes" / dispatch_id
    before = _worktree_paths(repo)
    bind_calls = []
    home_calls = []

    def refuse_bind(_args):
        bind_calls.append(True)
        raise AssertionError("disk refusal must happen before worktree binding")

    def create_home(_root, _account, candidate_id, **_kwargs):
        home_calls.append(candidate_id)
        home.mkdir(parents=True)
        return str(home), "seat-a"

    monkeypatch.setattr(
        goalflight_dispatch,
        "_check_dispatch_disk_floor",
        lambda **_kwargs: (False, "free space 9.0 GB is below the 10 GB floor"),
    )
    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", refuse_bind)
    monkeypatch.setattr(goalflight_dispatch, "_codex_seat_api", lambda: object())
    monkeypatch.setattr(goalflight_dispatch, "select_codex_account", lambda **_kw: ("seat-a", []))
    monkeypatch.setattr(goalflight_dispatch, "resolve_codex_home", create_home)
    monkeypatch.setattr(goalflight_dispatch, "_stamp_controller_session", lambda *_args, allow_claim=True: {})
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_args: None)
    monkeypatch.setattr(goalflight_acp_run, "agent_command", lambda *_args, **_kw: (sys.executable, []))
    monkeypatch.setattr(goalflight_acp_run, "validate_acp_dispatch_readiness", lambda *_args: None)
    prompt = tmp_path / "acp-prompt.md"
    prompt.write_text("test", encoding="utf-8")

    result = goalflight_dispatch.main(
        [
            "--unregistered-forced", "--agent", "codex", "--shape", "acp",
            "--account", "seat-a", "--worktree", "create", "--dispatch-id", dispatch_id,
            "--prompt-file", str(prompt), "--capacity-wait-s", "0", "--foreground",
        ]
    )

    assert result == 75
    assert bind_calls == []
    assert home_calls == []
    assert not home.exists()
    assert _worktree_paths(repo) == before
    assert "9.0 GB" in capsys.readouterr().err


def test_disk_space_measurement_error_warns_and_allows_worker(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(repo)
    _isolate_dispatch_state(tmp_path, monkeypatch)

    def unreadable(_path):
        raise PermissionError("space query unavailable")

    monkeypatch.setattr(goalflight_dispatch.shutil, "disk_usage", unreadable)
    marker = tmp_path / "spawned-with-unknown-space"
    dispatch_id = "disk-floor-unknown"

    result = goalflight_dispatch.main(
        [
            "--unregistered-forced", "--in-place", "--agent", "test-dispatch",
            "--dispatch-id", dispatch_id, "--tail", str(tmp_path / f"{dispatch_id}.tail"),
            "--status-json", str(tmp_path / f"{dispatch_id}.status.json"),
            "--poll-secs", "0.02", "--max-idle-secs", "5", "--foreground", "--",
            sys.executable, "-c",
            f"from pathlib import Path; Path({str(marker)!r}).touch(); "
            f"print('COMPLETE: {dispatch_id} — ok', flush=True)",
        ]
    )

    assert result == 0
    assert marker.is_file()
    warnings = [line for line in capsys.readouterr().err.splitlines() if "warning: could not measure free space" in line]
    assert len(warnings) == 1


def test_gc_apply_honors_shared_deadline(repo: Path) -> None:
    entry = {"decision": "remove", "path": str(repo / "missing-worktree")}

    goalflight_worktree_gc.apply_removals(
        repo,
        [entry],
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=None,
        current_error=None,
        deadline=0.0,
    )

    assert entry["outcome"] == "retained", entry
    assert "deadline expired" in entry["reason"], entry


# --------------------------------------------------------------------------
# The incident, named after it.


def test_near_miss_2026_08_27_branch_equal_to_main_uncommitted_worker_is_retained(
    tmp_path: Path, repo: Path
) -> None:
    """Branch == main because the worker has not committed; dispatch owns it.

    This is the 2026-08-27 near-miss: condition (1) reports the tree as merged
    (it IS — the branch equals main), so a merged-only sweep deletes a live
    worker's tree. Only condition (3), the ledger claim, protects it. If the
    ownership check is dropped or treats unknown as a green light, this test
    goes red.
    """
    live = _add_worktree(repo, tmp_path, "t353-live")
    _write_ledger("t353-live-w1", "running", live)

    _done, report = _run(repo)
    entry = _entry(report, live)
    assert entry["decision"] == "retain", entry
    # The trap must be visible in the report: merged really does say yes.
    assert entry["conditions"]["merged"]["verdict"] == "yes", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "t353-live-w1" in entry["conditions"]["unowned"]["reason"]
    assert live.is_dir(), "report-only mode must never touch the tree"


# --------------------------------------------------------------------------
# One case per condition: dropping it alone deletes something it must not.


def test_drop_merged_condition_would_delete_unmerged_work(tmp_path: Path, repo: Path) -> None:
    """Condition (1) alone protects this tree: clean, unowned, not current."""
    wt = _add_worktree(repo, tmp_path, "unmerged")
    _commit_in(wt)  # not merged into main

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["merged"]["verdict"] == "no"
    assert entry["conditions"]["clean"]["verdict"] == "unknown"
    assert entry["conditions"]["unowned"]["verdict"] == "yes"
    assert entry["conditions"]["not_current"]["verdict"] == "yes"


def test_cherry_picked_branch_counts_as_merged(tmp_path: Path, repo: Path) -> None:
    """Work already in main by patch-id frees its tree, even without ancestry.

    Ancestry answers "is this branch an ancestor of main?" but the question is
    "is this branch's work in main?". Every branch that lands by rebase,
    squash, or cherry-pick fails ancestry forever, so before this its worktree
    could never be reclaimed -- the mechanism behind dozens of immortal trees
    holding already-shipped work.
    """
    wt = _add_worktree(repo, tmp_path, "picked")
    _commit_in(wt)
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=wt, capture_output=True, text=True, check=True
    ).stdout.strip()
    # Advance main first. Without this the cherry-pick reproduces an identical
    # sha (same tree, parent, message, and same-second timestamps), which would
    # make the branch a genuine ancestor and prove nothing.
    _commit_in(repo, "on-main.txt")
    # Cherry-pick, deliberately NOT merge: main gains the patch, not the commit.
    _git(repo, "cherry-pick", sha)

    ancestry = subprocess.run(
        ["git", "merge-base", "--is-ancestor", "picked", "main"],
        cwd=repo, capture_output=True, text=True, check=False,
    )
    assert ancestry.returncode == 1, "fixture must not be an ancestor, or it proves nothing"

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["conditions"]["merged"]["verdict"] == "yes", entry
    assert "patch-id equivalent" in entry["conditions"]["merged"]["reason"], entry
    assert entry["decision"] == "remove", entry["reason"]


def test_unmerged_branch_with_one_unique_commit_is_still_retained(
    tmp_path: Path, repo: Path
) -> None:
    """The patch-id path must not become a blanket yes.

    A branch whose work is only partly upstream still holds unique commits and
    must stay protected; otherwise the equivalence check would delete real work.
    """
    wt = _add_worktree(repo, tmp_path, "partly")
    _commit_in(wt, "shared.txt")
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=wt, capture_output=True, text=True, check=True
    ).stdout.strip()
    _git(repo, "cherry-pick", sha)
    _commit_in(wt, "unique.txt")  # this one never reaches main

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["conditions"]["merged"]["verdict"] == "no", entry
    assert entry["decision"] == "retain", entry


def test_drop_clean_condition_would_delete_dirty_worktree(tmp_path: Path, repo: Path) -> None:
    """Condition (2) alone protects this tree: merged, unowned, not current."""
    wt = _add_worktree(repo, tmp_path, "dirty")
    _commit_in(wt)
    _merge_into_main(repo, "dirty")
    (wt / "scratch.txt").write_text("uncommitted\n")

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["merged"]["verdict"] == "yes"
    assert entry["conditions"]["clean"]["verdict"] == "no"
    assert entry["conditions"]["unowned"]["verdict"] == "yes"
    assert entry["conditions"]["not_current"]["verdict"] == "yes"


def test_drop_unowned_condition_would_delete_owned_worktree(tmp_path: Path, repo: Path) -> None:
    """Condition (3) alone protects this tree: genuinely merged, clean."""
    wt = _add_worktree(repo, tmp_path, "owned")
    _commit_in(wt)
    _merge_into_main(repo, "owned")
    _write_ledger("t999-w1", "running", wt)

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["merged"]["verdict"] == "yes"
    assert entry["conditions"]["clean"]["verdict"] == "unknown"
    assert entry["conditions"]["unowned"]["verdict"] == "no"
    assert entry["conditions"]["not_current"]["verdict"] == "yes"


def test_ledger_path_index_matches_previous_symlink_and_missing_path_classification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.name == "nt":
        pytest.skip("symlink classification test requires POSIX links")
    project = tmp_path / "project"
    project.mkdir()
    worktree = project / "worktree"
    (worktree / "child").mkdir(parents=True)
    worktree_link = tmp_path / "worktree-link"
    worktree_link.symlink_to(worktree, target_is_directory=True)
    missing = worktree / "missing" / "nested"
    dangling_link = tmp_path / "dangling-worktree-link"
    dangling_link.symlink_to(missing, target_is_directory=True)
    sibling = project / "worktree-near"
    sibling.mkdir()
    records = [
        {
            "dispatch_id": "symlink-owner",
            "state": "running",
            "worker_cwd": str(worktree_link / "child"),
        },
        {"dispatch_id": "missing-owner", "state": "running", "worker_cwd": str(missing)},
        {"dispatch_id": "dangling-owner", "state": "running", "worker_cwd": str(dangling_link)},
    ]
    ledger_index = goalflight_worktree_gc.LedgerIndex(records, [])

    def previous_match(
        record: dict, path: str, *, ledger_index=None,
    ) -> bool:
        target = goalflight_worktree_gc._resolve(path)
        candidates = ledger_index.cwd_paths(record)
        return any(
            goalflight_worktree_gc._same_path(candidate, target)
            or candidate == target
            or candidate.startswith(target + os.sep)
            for candidate in candidates
        )

    for path, expected in (
        (worktree, "no"),
        (worktree_link, "no"),
        (missing, "no"),
        (sibling, "unknown"),
    ):
        for record in records:
            assert goalflight_worktree_gc._record_cwd_matches(
                record, str(path), ledger_index=ledger_index,
            ) == previous_match(record, str(path), ledger_index=ledger_index)
        indexed = goalflight_worktree_gc.check_unowned(
            str(path), tmp_path / "ledger", ledger_index=ledger_index,
        )
        with monkeypatch.context() as reference:
            reference.setattr(goalflight_worktree_gc, "_record_cwd_matches", previous_match)
            previous = goalflight_worktree_gc.check_unowned(
                str(path), tmp_path / "ledger", ledger_index=ledger_index,
            )
        assert indexed == previous
        assert indexed["verdict"] == expected


def test_ledger_path_index_realpath_calls_scale_with_records_and_worktrees(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    record_count = 80
    worktree_count = 24
    records = [
        {
            "dispatch_id": f"terminal-{index}",
            "state": "complete",
            "worker_cwd": str(tmp_path / "records" / str(index) / "checkout"),
        }
        for index in range(record_count)
    ]
    realpath = goalflight_worktree_gc.os.path.realpath
    realpath_calls = 0

    def counted_realpath(path):
        nonlocal realpath_calls
        realpath_calls += 1
        return realpath(path)

    monkeypatch.setattr(goalflight_worktree_gc.os.path, "realpath", counted_realpath)
    ledger_index = goalflight_worktree_gc.LedgerIndex(records, [])
    verdicts = [
        goalflight_worktree_gc.check_unowned(
            str(tmp_path / "worktrees" / str(index)),
            tmp_path / "ledger",
            ledger_index=ledger_index,
        )
        for index in range(worktree_count)
    ]

    assert all(verdict["verdict"] == "yes" for verdict in verdicts)
    assert realpath_calls <= 2 * (record_count + worktree_count)
    assert realpath_calls < record_count * worktree_count


def test_clean_check_is_skipped_for_unmerged_and_owned_worktrees(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    unmerged = _add_worktree(repo, tmp_path, "unmerged-no-status")
    _commit_in(unmerged, "unmerged.txt")
    owned = _add_worktree(repo, tmp_path, "owned-no-status")
    _commit_in(owned)
    _merge_into_main(repo, "owned-no-status")
    _write_ledger("owned-no-status-worker", "running", owned)

    status_paths: list[str] = []
    original_git = goalflight_worktree_gc._git

    def record_status(repo_arg: Path, *args: str, **kwargs: object):
        if args[:1] == ("status",):
            status_paths.append(str(repo_arg))
        return original_git(repo_arg, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_git", record_status)
    assert goalflight_worktree_gc.main([str(repo), "--json"]) == 0
    report = json.loads(capsys.readouterr().out)

    for path in (unmerged, owned):
        entry = _entry(report, path)
        assert entry["decision"] == "retain", entry
        assert entry["conditions"]["clean"]["verdict"] == "unknown", entry
    assert status_paths == []


def test_json_output_stays_single_document_when_upstream_diverged(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    initial = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    _git(repo, "branch", "upstream", initial)
    _commit_in(repo, "main-side.txt")
    _git(repo, "checkout", "-q", "upstream")
    _commit_in(repo, "upstream-side.txt")
    _git(repo, "checkout", "-q", "main")
    _git(repo, "config", "branch.main.remote", ".")
    _git(repo, "config", "branch.main.merge", "refs/heads/upstream")

    assert goalflight_worktree_gc.main([str(repo), "--json"]) == 0
    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert report["repo"] == str(repo)
    assert "diverged from upstream" in captured.err


def test_drop_current_condition_would_delete_the_checkout(tmp_path: Path, repo: Path) -> None:
    """Condition (4) alone protects the tree we are standing in.

    Pointing the tool AT a linked worktree makes that worktree the current
    checkout; the main worktree is separately protected by the main-worktree
    guard, so only condition (4) keeps this tree.
    """
    wt = _add_worktree(repo, tmp_path, "current")
    _commit_in(wt)
    _merge_into_main(repo, "current")

    _done, report = _run(wt)  # repo argument is the linked worktree itself
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["merged"]["verdict"] == "yes"
    assert entry["conditions"]["clean"]["verdict"] == "unknown"
    assert entry["conditions"]["unowned"]["verdict"] == "yes"
    assert entry["conditions"]["not_current"]["verdict"] == "no"


# --------------------------------------------------------------------------
# Three-state discipline.


def test_unlistable_ledger_dir_retains_as_unknown_not_as_unowned(
    tmp_path: Path, repo: Path
) -> None:
    """C1: glob-swallowed PermissionError on the ledger dir is UNKNOWN, not unowned.

    Corrupt-but-listable JSON (the sibling test) cannot catch this: glob
    yields [] without raising, so unreadable stays empty and check_unowned
    used to return yes.
    """
    wt = _add_worktree(repo, tmp_path, "unlistable-ledger")
    _commit_in(wt)
    _merge_into_main(repo, "unlistable-ledger")
    _write_ledger("live-owner", "running", wt)
    runs = goalflight_ledger.runs_dir(create=False)
    os.chmod(runs, 0o000)
    try:
        _done, report = _run(repo)
    finally:
        os.chmod(runs, 0o700)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    unowned = entry["conditions"]["unowned"]
    assert unowned["verdict"] == "unknown", entry
    assert "unreadable" in unowned["reason"]


def test_unreadable_ledger_retains_as_unknown_not_as_unowned(
    tmp_path: Path, repo: Path
) -> None:
    """An unreadable ledger is UNKNOWN — retained, and visibly distinct from owned.

    Collapsing "could not read the ledger" into "no dispatch owns it" is the
    exact failure the conjunction exists to prevent.
    """
    wt = _add_worktree(repo, tmp_path, "orphan-looking")
    _commit_in(wt)
    _merge_into_main(repo, "orphan-looking")
    _git(wt, "branch", "-m", "worktree/corrupt")
    runs = goalflight_ledger.runs_dir(create=True)
    (runs / "corrupt.json").write_bytes(b"{not json")

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    unowned = entry["conditions"]["unowned"]
    assert unowned["verdict"] == "unknown", entry
    assert "unreadable" in unowned["reason"]
    # Distinct from retained-because-owned: no dispatch is claimed as owner.
    assert "non-terminal dispatch" not in unowned["reason"]


def test_unrelated_ledger_churn_does_not_freeze_check_unowned(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_worktree(repo, tmp_path, "ordinary-churn")
    _commit_in(seat)
    _merge_into_main(repo, "ordinary-churn")
    _write_ledger("churn-control", "complete", None, project_root=str(repo))
    runs = goalflight_ledger.runs_dir(create=False)
    started = threading.Event()

    def churn() -> None:
        started.set()
        for index in range(150):
            temporary = runs / f"unrelated-{index}.tmp"
            target = runs / f"unrelated-{index}.json"
            temporary.write_text(json.dumps({"dispatch_id": f"unrelated-{index}", "state": "complete"}))
            os.replace(temporary, target)
            target.unlink(missing_ok=True)

    worker = threading.Thread(target=churn)
    worker.start()
    assert started.wait(2)
    verdicts = [
        goalflight_worktree_gc.check_unowned(
            str(seat), runs, project_root=repo,
            ledger_index=goalflight_worktree_gc.ledger_index_for_dir(runs),
        )["verdict"]
        for _ in range(8)
    ]
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert set(verdicts) == {goalflight_worktree_gc.YES}


def test_vanished_unarchived_owner_record_keeps_unowned_verdict_unknown(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_worktree(repo, tmp_path, "vanishing-owner")
    assert _git(seat, "branch", "-m", "worktree/vanishing-owner") is None
    _write_ledger("vanishing-owner", "running", seat, project_root=str(repo))
    runs = goalflight_ledger.runs_dir(create=False)
    row_path = goalflight_ledger.record_path("vanishing-owner", create=False)
    real_read = Path.read_text

    def delete_before_read(path: Path, *args, **kwargs):
        if path == row_path:
            path.unlink(missing_ok=True)
            raise FileNotFoundError(path)
        return real_read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", delete_before_read)
    index = goalflight_worktree_gc.ledger_index_for_dir(runs)
    assert any(row.get("vanished_unarchived") for row in index.records)
    verdict = goalflight_worktree_gc.check_unowned(
        str(seat), runs, project_root=repo, ledger_index=index,
        process_cwd_census=_clear_cwd_census,
    )
    assert verdict["verdict"] == goalflight_worktree_gc.UNKNOWN


def test_archived_terminal_record_during_scan_does_not_freeze_unowned(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_worktree(repo, tmp_path, "archiving-owner")
    _write_ledger(
        "archiving-owner", "complete", seat, project_root=str(repo),
        terminal_state="complete", terminal_at="2020-01-01T00:00:00+00:00",
    )
    runs = goalflight_ledger.runs_dir(create=False)
    row_path = goalflight_ledger.record_path("archiving-owner", create=False)
    archive_dir = goalflight_ledger.runs_archive_dir(create=True) / "2020-01"
    archive_dir.mkdir(parents=True, exist_ok=True)
    archive_path = archive_dir / row_path.name
    real_read = Path.read_text

    def archive_before_read(path: Path, *args, **kwargs):
        if path == row_path:
            os.replace(row_path, archive_path)
            raise FileNotFoundError(path)
        return real_read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", archive_before_read)
    index = goalflight_worktree_gc.ledger_index_for_dir(runs)
    assert not any(row.get("vanished_unarchived") for row in index.records)
    assert any(row.get("dispatch_id") == "archiving-owner" for row in index.records)
    verdict = goalflight_worktree_gc.check_unowned(
        str(seat), runs, project_root=repo, ledger_index=index,
        process_cwd_census=_clear_cwd_census,
    )
    assert verdict["verdict"] == goalflight_worktree_gc.YES


def test_unrelated_ledger_churn_does_not_freeze_adoption_but_own_corruption_keeps(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    eligible = _unknown_owner_adoption_seat(repo, "adopt-ledger-churn", "current")
    corrupt = _unknown_owner_adoption_seat(repo, "adopt-corrupt-current", "current")
    assert _git(corrupt, "branch", "-m", "worktree/corrupt-owner") is None
    runs = goalflight_ledger.runs_dir(create=False)
    (runs / "corrupt-owner.json").write_bytes(b"{not json")
    _retirement_journal(repo, "current", active=True)
    def churn() -> None:
        for index in range(150):
            temporary = runs / f"noise-{index}.tmp"
            target = runs / f"noise-{index}.json"
            temporary.write_text(json.dumps({"dispatch_id": f"noise-{index}", "state": "complete"}))
            os.replace(temporary, target)
            target.unlink(missing_ok=True)
            index += 1

    worker = threading.Thread(target=churn)
    worker.start()
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    worker.join(timeout=5)
    assert not worker.is_alive()
    eligible_entry = _entry(json.loads(capsys.readouterr().out), eligible)
    assert eligible_entry["outcome"] == "removed"
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    corrupt_entry = _entry(json.loads(capsys.readouterr().out), corrupt)
    assert corrupt_entry.get("outcome", corrupt_entry["decision"]) == "retained"
    assert "unreadable" in corrupt_entry["reason"]
    assert corrupt.exists()


@pytest.mark.parametrize(
    "archive_problem", ["month-is-file", "row-is-not-object", "row-invalid-utf8"]
)
def test_unusable_archived_ledger_entry_retains_every_seat_as_unknown(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    archive_problem: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_worktree(repo, tmp_path, f"archive-{archive_problem}")
    _commit_in(seat)
    _merge_into_main(repo, f"archive-{archive_problem}")
    _write_ledger("archive-corruption-control", "complete", None)

    archive_root = goalflight_ledger.runs_archive_dir(create=True)
    month = archive_root / "2026-11"
    if archive_problem == "month-is-file":
        month.write_text("not a month directory", encoding="utf-8")
    elif archive_problem == "row-invalid-utf8":
        month.mkdir()
        (month / "invalid-utf8.json").write_bytes(b"\xff\xfe")
    else:
        month.mkdir()
        (month / "non-object.json").write_text("[]", encoding="utf-8")

    _done, report = _run(repo)

    entry = _entry(report, seat)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry
    assert "unreadable" in entry["conditions"]["unowned"]["reason"]
    assert seat.is_dir()


@pytest.mark.parametrize("ledger_state", ["absent", "empty"])
def test_missing_or_empty_ledger_retains_as_unknown(
    repo: Path, ledger_state: str
) -> None:
    wt = _add_read_only_checkout(repo, 7)
    runs = goalflight_ledger.runs_dir(create=False)
    if ledger_state == "empty":
        runs.mkdir(parents=True)

    _done, report = _run(repo, seed_terminal=False)

    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    unowned = entry["conditions"]["unowned"]
    assert unowned["verdict"] == "unknown", entry
    assert "unreadable or empty" in unowned["reason"]


def test_detached_head_is_unknown_and_retained(tmp_path: Path, repo: Path) -> None:
    """Detached HEAD: merge state cannot be evaluated, and unknown retains."""
    wt = tmp_path / "detached"
    _git(repo, "worktree", "add", "-q", "--detach", str(wt))

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["merged"]["verdict"] == "unknown"


def test_read_only_checkout_is_gc_candidate_without_merge_condition(
    tmp_path: Path, repo: Path
) -> None:
    wt = _add_read_only_checkout(repo, 1)

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["read_only"] is True, entry
    assert entry["decision"] == "remove", entry["reason"]
    assert "merged" not in entry["conditions"], entry

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()
    assert os.path.realpath(wt) not in _worktree_paths(repo)


def test_manual_gc_still_removes_merged_non_pool_worktree(
    tmp_path: Path, repo: Path
) -> None:
    wt = _add_worktree(repo, tmp_path, "operator-owned")
    _commit_in(wt)
    _merge_into_main(repo, "operator-owned")

    done, report = _run(repo, "--apply")

    assert done.returncode == 0
    assert _entry(report, wt)["outcome"] == "removed"
    assert not wt.exists()


def test_gc_final_apply_rechecks_untracked_files(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys,
) -> None:
    checkout = _add_worktree(repo, tmp_path, "late-untracked")
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    _write_ledger("closed-fixture-dispatch", "complete", None)
    late_file = checkout / "late.txt"
    git = goalflight_worktree_gc._git

    def add_file_before_untracked_listing(repo_arg, *args, **kwargs):
        if (
            repo_arg.resolve() == checkout.resolve()
            and args == ("ls-files", "--others", "--exclude-standard", "-z")
        ):
            late_file.write_text("keep this edit\n", encoding="utf-8")
        return git(repo_arg, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_git", add_file_before_untracked_listing)
    assert goalflight_worktree_gc.main([str(repo), "--apply", "--json"]) == 0
    entry = _entry(json.loads(capsys.readouterr().out), checkout)
    assert entry["outcome"] == "retained", entry
    assert "no untracked files" in entry["reason"], entry
    assert late_file.read_text(encoding="utf-8") == "keep this edit\n"


def test_gc_only_evaluates_and_removes_named_worktrees(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    first = _add_worktree(repo, tmp_path, "selected-first")
    second = _add_worktree(repo, tmp_path, "selected-second")
    excluded = _add_worktree(repo, tmp_path, "excluded")
    unregistered = _add_unregistered_read_only_checkout(repo, "excluded-read-only")
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    _write_ledger("closed-fixture-dispatch", "complete", None)

    alias = tmp_path / "alias with spaces"
    alias.symlink_to(first, target_is_directory=True)
    missing = tmp_path / "not-a-worktree"
    path_file = tmp_path / "paths.tsv"
    path_file.write_text(
        f"# paths to sweep\n\n{first}\n1.59\trepo-worktree\t{second}\n",
        encoding="utf-8",
    )
    args = ["--only", str(alias), "--only", str(missing), "--only-file", str(path_file)]
    evaluated = []
    evaluate = goalflight_worktree_gc.evaluate_seat

    def record_evaluation(repo_arg, candidate, **kwargs):
        evaluated.append(os.path.realpath(candidate["path"]))
        return evaluate(repo_arg, candidate, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "evaluate_seat", record_evaluation)
    assert goalflight_worktree_gc.main([str(repo), "--json", *args]) == 0
    captured = capsys.readouterr()
    expected = {os.path.realpath(first), os.path.realpath(second)}
    assert set(evaluated) == expected
    assert len(evaluated) == len(expected)
    report = json.loads(captured.out)
    assert {os.path.realpath(entry["path"]) for entry in report["entries"]} == expected
    assert f"skipping {os.path.realpath(missing)}: not a worktree" in captured.err

    done, report = _run(repo, "--apply", *args)
    assert f"skipping {os.path.realpath(missing)}: not a worktree" in done.stderr
    assert {os.path.realpath(entry["path"]) for entry in report["entries"]} == expected
    for path in (first, second):
        assert _entry(report, path)["outcome"] == "removed"
        assert not path.exists()
    assert excluded.is_dir()
    assert os.path.realpath(excluded) in _worktree_paths(repo)
    assert unregistered.is_dir()


def test_gc_sweep_matches_individual_classification(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    merged = _add_worktree(repo, tmp_path, "merged")
    dirty = _add_worktree(repo, tmp_path, "dirty")
    owned = _add_worktree(repo, tmp_path, "owned")
    unmerged = _add_worktree(repo, tmp_path, "unmerged")
    _commit_in(unmerged)
    (dirty / "untracked.txt").write_text("keep this\n", encoding="utf-8")
    _write_ledger("live-fixture-dispatch", "running", owned)
    read_only = _add_read_only_checkout(repo, 1)

    gc = goalflight_worktree_gc
    repo = repo.resolve()
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    ledger_index = gc.ledger_index_for_dir(ledger_dir)
    listed, error = gc.list_worktrees(repo)
    assert error is None
    main_path = gc.main_worktree_path(repo)
    current, current_error = gc.current_checkout_path(repo)
    individual = [
        gc.evaluate_seat(
            repo, item, into="main", ledger_dir=ledger_dir,
            main_path=main_path, current_checkout=current,
            current_error=current_error, ledger_index=ledger_index,
            keep_ref_batch=None, deadline=None,
        )[0]
        for item in listed
    ]

    pending_reads = []
    status_paths = []
    pending_intents = gc._pending_adoption_intents
    git = gc._git

    def record_pending_read(repo_arg):
        pending_reads.append(repo_arg)
        return pending_intents(repo_arg)

    def record_status(repo_arg, *args, **kwargs):
        if "status" in args:
            status_paths.append(os.path.realpath(repo_arg))
        return git(repo_arg, *args, **kwargs)

    monkeypatch.setattr(gc, "_pending_adoption_intents", record_pending_read)
    monkeypatch.setattr(gc, "_git", record_status)
    assert gc.main([str(repo), "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["entries"] == individual
    assert pending_reads == [repo]
    expected_status_paths = sorted(os.path.realpath(path) for path in (merged, dirty, read_only))
    assert sorted(status_paths) == expected_status_paths
    assert _entry(report, merged)["decision"] == "remove"
    assert _entry(report, unmerged)["conditions"]["merged"]["verdict"] == "no"
    assert _entry(report, dirty)["conditions"]["clean"]["verdict"] == "no"
    assert _entry(report, owned)["conditions"]["unowned"]["verdict"] == "no"
    assert _entry(report, read_only)["read_only"] is True
    assert _entry(report, read_only)["decision"] == "remove"


def test_ordinary_gc_verifies_payload_after_quarantine_census(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text("late.cache\n", encoding="utf-8")
    seat = _add_pool_seat(repo, "ordinary-final-census-payload")
    late = "must remain reachable\n"
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    injected = False

    def create_during_final_census(path: str, **kwargs):
        nonlocal injected
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not injected:
            (Path(path) / "late.cache").write_text(late, encoding="utf-8")
            injected = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc, "_adoption_seat_census_clear", create_during_final_census
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
    )
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert result == 0
    assert injected
    assert entry["decision"] == "retain", entry
    assert entry["outcome"] == "retained", entry
    assert (seat / "late.cache").read_text(encoding="utf-8") == late
    assert seat.exists()


def test_read_only_gc_retains_checkout_inside_grace_window(repo: Path) -> None:
    base = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.strip()
    wt, _ = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["grace"]["verdict"] == "no", entry

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert wt.is_dir()


def test_read_only_gc_uses_recorded_worktree_path_for_ownership(
    tmp_path: Path, repo: Path
) -> None:
    wt = _add_read_only_checkout(repo, 2)
    _write_ledger(
        "readonly-worktree-path-owner",
        "running",
        None,
        worktree_path=str(wt),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "readonly-worktree-path-owner" in entry["conditions"]["unowned"]["reason"]


def test_terminal_read_only_owner_with_unknown_time_keeps_resume_hold(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 21)
    _write_ledger(
        "readonly-terminal-owner",
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        read_only=True,
        resume_mode="resume",
        worktree_base="base",
        worktree_head="head",
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "terminal time unknown" in entry["conditions"]["unowned"]["reason"]


def test_terminal_read_only_owner_with_live_identity_still_pins_checkout(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 22)
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity and identity.get("start_token"), identity
    _write_ledger(
        "readonly-terminal-live-owner",
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        read_only=True,
        worker_pid=os.getpid(),
        worker_identity=identity,
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry


def test_terminal_read_only_owner_with_unknown_identity_still_pins_checkout(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 23)
    _write_ledger(
        "readonly-terminal-unknown-owner",
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        read_only=True,
        worker_pid=2**30,
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "identity-unknown" in entry["conditions"]["unowned"]["reason"]


def test_gc_reports_unregistered_read_only_directory(repo: Path) -> None:
    orphan = _add_unregistered_read_only_checkout(repo, "unregistered-clean")

    _done, report = _run(repo)
    entry = _entry(report, orphan)
    assert entry["kind"] == "unregistered-read-only", entry
    assert entry["decision"] == "retain", entry
    assert entry["size_bytes"] > 0
    assert "absent from git worktree list" in entry["reason"]


def test_gc_apply_never_removes_unregistered_read_only_directory(repo: Path) -> None:
    orphan = _add_unregistered_read_only_checkout(repo, "unregistered-retained")
    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, orphan)
    assert entry["decision"] == "retain", entry
    assert "absent from git worktree list" in entry["reason"]
    assert orphan.exists()


def test_gc_apply_retains_dirty_unregistered_read_only_directory(repo: Path) -> None:
    orphan = _add_unregistered_read_only_checkout(repo, "unregistered-dirty")
    (orphan / "untracked.txt").write_text("keep me\n", encoding="utf-8")

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, orphan)
    assert entry["decision"] == "retain", entry
    assert (orphan / "untracked.txt").exists()


def test_gc_apply_never_removes_invalid_unregistered_read_only_directories(
    repo: Path,
) -> None:
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    empty = root / "invalid-empty"
    empty.mkdir()
    nonempty = root / "invalid-nonempty"
    nonempty.mkdir()
    (nonempty / "unknown.txt").write_text("keep me\n", encoding="utf-8")

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    empty_entry = _entry(report, empty)
    nonempty_entry = _entry(report, nonempty)
    assert empty_entry["decision"] == "retain", empty_entry
    assert empty.exists()
    assert nonempty_entry["decision"] == "retain", nonempty_entry
    assert (nonempty / "unknown.txt").exists()


def test_gc_apply_retains_live_owner_of_unregistered_read_only_directory(
    repo: Path,
) -> None:
    orphan = _add_unregistered_read_only_checkout(repo, "unregistered-live-owner")
    _write_ledger(
        "unregistered-read-only-live-owner",
        "running",
        orphan,
        project_root=str(repo),
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, orphan)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert orphan.exists()


def test_gc_apply_retains_unregistered_directory_when_owner_is_unknown(repo: Path) -> None:
    orphan = _add_unregistered_read_only_checkout(repo, "unregistered-unknown-owner")
    _write_ledger(
        "unregistered-read-only-unknown-owner",
        "waiting_capacity",
        None,
        project_root=str(repo),
        worktree_seat=orphan.name,
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, orphan)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry
    assert orphan.exists()


def test_gc_apply_retains_read_only_payload_without_dispatch_link(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_read_only_checkout(repo, 24)
    (repo / ".git" / "info" / "exclude").write_text("payload/\n", encoding="utf-8")
    nested = wt / "payload" / "nested-repo"
    nested.mkdir(parents=True)
    _git(nested, "init", "-q", "-b", "main")
    _git(nested, "config", "user.email", "test@example.invalid")
    _git(nested, "config", "user.name", "Test")
    (nested / "only-copy.txt").write_text("preserve me\n", encoding="utf-8")
    _git(nested, "add", "only-copy.txt")
    _git(nested, "commit", "-qm", "nested history")
    os.utime(wt, (1, 1))
    archive_dir = tmp_path / "seat-archive"
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    _write_ledger(
        "read-only-archive-owner", "complete", wt, project_root=str(repo),
        terminal_state="complete", read_only=True,
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0, done.stderr
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["reason"] == "ignored payload archive has no dispatch record to link"
    assert wt.exists()
    archives = list(archive_dir.glob("*.tar.gz"))
    assert not archives


def test_gc_apply_retains_read_only_checkout_with_assume_unchanged_edit(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 25)
    original = wt / "a.txt"
    original.write_text("hidden edit\n", encoding="utf-8")
    _git(wt, "update-index", "--assume-unchanged", "a.txt")
    _write_ledger(
        "read-only-hidden-edit-owner", "complete", wt, project_root=str(repo),
        terminal_state="complete", read_only=True,
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0, done.stderr
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "hidden local modification" in entry["conditions"]["clean"]["reason"]
    assert original.read_text(encoding="utf-8") == "hidden edit\n"
    assert wt.exists()


def test_partial_read_only_checkout_is_removed_but_writable_deletion_is_dirty(
    tmp_path: Path, repo: Path
) -> None:
    read_only = _add_read_only_checkout(repo, 41)
    for name in ("a.txt", "read-only-base-41.txt"):
        (read_only / name).unlink()
    os.utime(read_only, (1, 1))

    _done, report = _run(repo)

    entry = _entry(report, read_only)
    expected_reason = "partially populated read-only checkout (2 tracked files missing)"
    assert entry["decision"] == "remove", entry["reason"]
    assert entry["reason"] == expected_reason, entry
    assert entry["conditions"]["clean"]["reason"] == expected_reason, entry

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    assert _entry(report, read_only)["outcome"] == "removed"
    assert not read_only.exists()

    writable = _add_worktree(repo, tmp_path, "writable-partial-checkout")
    (writable / "a.txt").unlink()
    cleanliness = goalflight_worktree_gc.check_clean(
        str(writable), directory_state="present"
    )
    assert cleanliness["verdict"] == "no", cleanliness
    assert "uncommitted or untracked" in cleanliness["reason"]


def test_read_only_reaper_keeps_four_and_removes_oldest_through_git(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = [_add_read_only_checkout(repo, 30 + index) for index in range(8)]
    for index, path in enumerate(paths):
        os.utime(path, (index + 1, index + 1))
        identity = (
            goalflight_compat.process_start_identity(os.getpid())
            if index == 2 else None
        )
        if index == 2:
            assert identity and identity.get("start_token"), identity
        ledger_fields = {
            "project_root": str(repo),
            "terminal_state": "complete",
            "read_only": True,
        }
        if index == 2:
            ledger_fields.update(worker_pid=os.getpid(), worker_identity=identity)
        elif index == 3:
            ledger_fields["worker_pid"] = 2**30
        _write_ledger(
            f"read-only-keep-owner-{index}", "complete", path, **ledger_fields
        )
    (repo / ".git" / "info" / "exclude").write_text("payload/\n", encoding="utf-8")
    nested = paths[0] / "payload" / "nested-repo"
    nested.mkdir(parents=True)
    _git(nested, "init", "-q", "-b", "main")
    _git(nested, "config", "user.email", "test@example.invalid")
    _git(nested, "config", "user.name", "Test")
    (nested / "only-copy.txt").write_text("preserve me\n", encoding="utf-8")
    _git(nested, "add", "only-copy.txt")
    _git(nested, "commit", "-qm", "nested history")
    hidden_edit = paths[1] / "a.txt"
    hidden_edit.write_text("hidden edit\n", encoding="utf-8")
    _git(paths[1], "update-index", "--assume-unchanged", "a.txt")
    for index, path in enumerate(paths):
        os.utime(path, (index + 1, index + 1))
    archive_dir = tmp_path / "pool-seat-archive"
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    lock = goalflight_ledger.StateLock.try_acquire(time.monotonic() + 10)
    assert lock is not None
    try:
        ledger_index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
        ledger_stamp = goalflight_worktree_pool._ledger_directory_stamp(ledger_dir)
    finally:
        lock.release()

    goalflight_worktree_pool._reap_read_only_worktrees(
        repo,
        root=root,
        requested_path=None,
        deadline=time.monotonic() + 30,
        ledger_index=ledger_index,
        ledger_stamp=ledger_stamp,
    )

    assert not paths[0].exists()
    assert all(path.exists() for path in paths[1:])
    assert hidden_edit.read_text(encoding="utf-8") == "hidden edit\n"
    archives = list(archive_dir.glob("*.tar.gz"))
    assert len(archives) == 1
    listing = subprocess.run(
        ["tar", "-tzf", str(archives[0])], capture_output=True, text=True, check=True
    ).stdout
    assert "payload/nested-repo/only-copy.txt" in listing
    assert "payload/nested-repo/.git/objects/" in listing


def test_read_only_reaper_rechecks_cwd_after_ignored_payload_archive(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_read_only_checkout(repo, 88)
    _write_ledger(
        "read-only-cwd-entered-during-archive",
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        read_only=True,
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
    )
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
    (repo / ".git" / "info" / "exclude").write_text(
        "payload/\n", encoding="utf-8"
    )
    ignored = wt / "payload"
    ignored.mkdir()
    (ignored / "preserve.txt").write_text("archived\n", encoding="utf-8")
    os.utime(wt, (1, 1))
    archive_dir = tmp_path / "read-only-archive"
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))

    original_archive = goalflight_worktree_gc._archive_ignored_payload
    child: subprocess.Popen | None = None
    ready_read: int | None = None
    fresh_scans = 0

    def archive_then_enter_checkout(path: Path, *, deadline: float):
        nonlocal child, ready_read
        result = original_archive(path, deadline=deadline)
        if path == wt and result[1] is None:
            ready_read, ready_write = os.pipe()
            child = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    "import os, time; os.write(int(os.environ['READY_FD']), b'ready'); time.sleep(60)",
                ],
                cwd=wt,
                env={**os.environ, "READY_FD": str(ready_write)},
                pass_fds=(ready_write,),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            os.close(ready_write)
            assert os.read(ready_read, 5) == b"ready"
            os.close(ready_read)
            ready_read = None
        return result

    def fresh_census():
        nonlocal fresh_scans
        fresh_scans += 1
        return goalflight_worktree_pool._process_cwd_snapshot(timeout_s=10.0)

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        archive_then_enter_checkout,
    )
    try:
        goalflight_worktree_pool._reap_read_only_worktrees(
            repo,
            root=goalflight_worktree_pool.read_only_worktree_root(repo),
            requested_path=None,
            fresh_process_cwd_census=fresh_census,
        )
    finally:
        if ready_read is not None:
            os.close(ready_read)
        if child is not None:
            child.terminate()
            child.wait(timeout=10)

    assert fresh_scans == 2
    assert wt.is_dir()
    assert list(archive_dir.glob("*.tar.gz"))


@pytest.mark.parametrize(
    ("worker_cwd", "updated_at", "orphan"),
    [
        (None, "2020-01-01T00:00:00Z", True),
        (Path("relative/missing"), "2020-01-01T00:00:00Z", True),
        (None, None, False),
    ],
)
def test_read_only_gc_requires_staleness_for_identityless_orphan(
    repo: Path, worker_cwd: Path | None, updated_at: str | None, orphan: bool,
) -> None:
    wt = _add_read_only_checkout(repo, 3)
    _write_ledger(
        "readonly-incomplete-owner", "running", worker_cwd,
        updated_at=updated_at,
    )

    done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == ("remove" if orphan else "retain"), entry
    assert entry["conditions"]["unowned"]["verdict"] == ("yes" if orphan else "unknown"), entry
    assert done.stderr.count("orphan non-terminal dispatch row readonly-incomplete-owner") == int(orphan)


def test_unowned_holds_pathless_nonterminal_until_closed(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    wt = _add_read_only_checkout(repo, 9)
    authority = goalflight_journal.Journal.create(repo)
    attempt = authority.prepare_attempt("pathless-never-launched")
    assert attempt.committed
    _write_ledger(
        "pathless-never-launched",
        "waiting_capacity",
        None,
        project_root=str(repo),
        started_at="2020-01-01T00:00:00Z",
        updated_at="2020-01-01T00:00:00Z",
        attempt_id=attempt.value.attempt_id,
        launch_token=attempt.value.launch_token,
        launch_epoch=0,
        agent="codex",
        engine="codex",
        account="default",
        transport="dispatch",
        hostname="fixture-host",
        logical_session_id="pathless-never-launched",
        stdout_path=str(tmp_path / "pathless-never-launched.tail"),
        status_path=str(tmp_path / "pathless-never-launched.status.json"),
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)

    unowned = goalflight_worktree_gc.check_unowned(
        str(wt), ledger_dir, project_root=repo, ledger_index=index
    )
    assert unowned["verdict"] == "unknown", unowned
    assert "no usable worker_cwd" in unowned["reason"], unowned
    done, report = _run(repo, seed_terminal=False)
    assert _entry(report, wt)["decision"] == "remove", _entry(report, wt)
    assert "orphan non-terminal dispatch row pathless-never-launched" in done.stderr

    record = json.loads(
        goalflight_ledger.record_path("pathless-never-launched").read_text(
            encoding="utf-8"
        )
    )
    goalflight_dispatch._commit_abandoned_dispatch(
        record,
        evaluation={"reason": "never_launched_no_final", "progress_age_s": 7200},
        state="inconclusive_no_final",
        reason="abandoned_without_verdict",
        marker=None,
    )
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    closed = goalflight_worktree_gc.check_unowned(
        str(wt), ledger_dir, project_root=repo, ledger_index=index
    )
    assert closed["verdict"] == "yes", closed
    _done, report = _run(repo, seed_terminal=False)
    assert _entry(report, wt)["decision"] == "remove", _entry(report, wt)

    _write_ledger(
        "path-recorded-never-launched",
        "running",
        wt,
        project_root=str(repo),
    )
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    retained = goalflight_worktree_gc.check_unowned(
        str(wt), ledger_dir, project_root=repo, ledger_index=index
    )
    assert retained["verdict"] == "no", retained
    assert "records this path as worker_cwd" in retained["reason"], retained


def test_resume_unowned_gate_only_blocks_pathless_rows_naming_the_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "resume-seat-owner")
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    _write_ledger(
        "current-resume",
        "running",
        None,
        project_root=str(repo),
        parent_dispatch_id="lineage-parent",
        codex_home_owner_dispatch_id="account-seat-owner",
    )

    _write_ledger(
        "foreign-controller-row",
        "running",
        None,
        project_root=str(repo),
    )
    assert goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )

    _write_ledger(
        "resume-seat-owner",
        "running",
        None,
        project_root=str(repo),
    )
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )
    _write_ledger(
        "resume-seat-owner", "complete", None, project_root=str(repo)
    )

    _write_ledger(
        "lineage-parent",
        "running",
        None,
        project_root=str(repo),
        parent_dispatch_id="lineage-grandparent",
    )
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )
    _write_ledger(
        "lineage-parent",
        "complete",
        None,
        project_root=str(repo),
        parent_dispatch_id="lineage-grandparent",
    )

    _write_ledger("lineage-grandparent", "running", None, project_root=str(repo))
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )
    _write_ledger(
        "lineage-grandparent", "complete", None, project_root=str(repo)
    )

    _write_ledger(
        "account-seat-conflict",
        "running",
        None,
        project_root=str(repo),
        codex_home_owner_dispatch_id="account-seat-owner",
    )
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )


def test_resume_unowned_gate_does_not_filter_unreadable_row(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "resume-seat-owner")
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    _write_ledger(
        "current-resume",
        "running",
        None,
        project_root=str(repo),
        parent_dispatch_id="lineage-parent",
    )
    _write_ledger(
        "unrelated-pathless-row",
        "complete",
        None,
        project_root=str(repo),
    )
    goalflight_ledger.write_record({"dispatch_id": "unreadable-potential-owner"})

    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )


def test_resume_lineage_depth_limit_fails_closed(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "resume-depth-seat")
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    _write_ledger(
        "current-resume",
        "running",
        None,
        project_root=str(repo),
        parent_dispatch_id="lineage-0",
    )
    for index in range(65):
        _write_ledger(
            f"lineage-{index}",
            "complete",
            None,
            project_root=str(repo),
            parent_dispatch_id=(f"lineage-{index + 1}" if index < 64 else None),
        )

    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        seat,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        deadline=time.monotonic() + 10,
        dispatch_id="current-resume",
        cwd_snapshot=[],
    )


@pytest.mark.parametrize(
    ("claimant_state", "current_token", "expected_verdict"),
    [
        ("dead", None, "yes"),
        ("live", "claimant-generation", "unknown"),
        ("reused", "different-generation", "yes"),
        ("unverifiable", None, "unknown"),
    ],
)
def test_unowned_pathless_prelaunch_claimant_requires_proven_death(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    claimant_state: str,
    current_token: str | None,
    expected_verdict: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    wt = _add_read_only_checkout(repo, 91)
    dispatch_id = f"pathless-prelaunch-{claimant_state}"
    attempt = goalflight_journal.Journal.create(repo).prepare_attempt(dispatch_id)
    assert attempt.committed and attempt.value is not None
    claimant_pid = 424242
    _write_ledger(
        dispatch_id,
        "waiting_capacity",
        None,
        project_root=str(repo),
        terminal_state="unknown",
        attempt_id=attempt.value.attempt_id,
        launch_token=attempt.value.launch_token,
        launch_epoch=0,
        agent="codex",
        engine="codex",
        transport="dispatch",
        hostname="fixture-host",
        logical_session_id=dispatch_id,
        stdout_path=str(tmp_path / f"{dispatch_id}.tail"),
        status_path=str(tmp_path / f"{dispatch_id}.status.json"),
        claimant_pid=claimant_pid,
        claimant_identity={"pid": claimant_pid, "start_token": "claimant-generation"},
    )
    capacity = goalflight_dispatch.goalflight_capacity
    probe_result = {
        "dead": False,
        "live": True,
        "reused": True,
        "unverifiable": None,
    }[claimant_state]
    monkeypatch.setattr(capacity, "_probe_pid_liveness", lambda _pid: probe_result)
    monkeypatch.setattr(
        capacity,
        "_process_start_identity",
        lambda pid: (
            {"pid": pid, "start_token": current_token}
            if current_token is not None
            else None
        ),
    )

    ledger_dir = goalflight_ledger.runs_dir(create=False)
    verdict = goalflight_worktree_pool.read_only_worktree_usage(
        wt,
        ledger_dir=ledger_dir,
        project_root=repo,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [],
        check_open_files=False,
    )

    assert verdict["verdict"] == expected_verdict, verdict
    if expected_verdict == "yes":
        assert "skipped proven-dead prelaunch rows" in verdict["reason"], verdict
        assert dispatch_id in verdict["reason"]
    else:
        assert dispatch_id in verdict["reason"]
        if claimant_state == "live":
            assert "claimant identity is live" in verdict["reason"]
        else:
            assert "claimant identity is unverifiable" in verdict["reason"]


def test_pathless_dispatch_does_not_block_registered_seat_with_held_lock(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "pathless-seat-owner")
    _write_ledger(
        "pathless-same-project",
        "waiting_capacity",
        None,
        project_root=str(repo),
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)

    blocked = goalflight_worktree_gc.check_unowned(
        str(seat), ledger_dir, project_root=repo, ledger_index=index
    )
    assert blocked["verdict"] == "unknown", blocked
    unblocked = goalflight_worktree_gc.check_unowned(
        str(seat),
        ledger_dir,
        project_root=repo,
        ledger_index=index,
        registered_seat_lock_held=True,
    )
    assert unblocked["verdict"] == "yes", unblocked


def test_apply_stale_identityless_dispatch_does_not_block_registered_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "pathless-apply-seat")
    label = "pathless-apply-controller"
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata["controller_label"] = label
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    authority, _lease = _retirement_journal(repo, label)
    attempt = authority.prepare_attempt(
        "pathless-apply-seat", owner_controller_label=label
    )
    assert attempt.committed
    started = authority.start_attempt(
        attempt.value.attempt_id, attempt.value.launch_token
    )
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id,
        attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "exited-test-worker"},
    )
    assert running.committed
    assert authority.commit_terminal(
        attempt.value.attempt_id, terminal_state="complete"
    ).committed

    _write_ledger(
        "pathless-apply-blocker",
        "waiting_capacity",
        None,
        project_root=str(repo),
        updated_at="2020-01-01T00:00:00Z",
    )

    _done, report = _run(repo, "--apply", seed_terminal=False)

    entry = _entry(report, seat)
    assert entry.get("outcome") == "removed", json.dumps(entry, indent=2)
    assert not seat.exists()


def test_read_only_gc_ignores_pathless_nonterminal_row_from_other_repository(
    tmp_path: Path, repo: Path
) -> None:
    other_repo = tmp_path / "other-repo"
    other_repo.mkdir()
    _git(other_repo, "init", "-q", "-b", "main")
    wt = _add_read_only_checkout(repo, 8)
    _write_ledger(
        "foreign-project-waiting",
        "waiting_capacity",
        None,
        project_root=str(other_repo),
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["conditions"]["unowned"]["verdict"] == "yes", entry
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()


def test_read_only_gc_honors_argv_only_cwd_from_foreign_repository(
    tmp_path: Path, repo: Path
) -> None:
    other_repo = tmp_path / "other-repo-argv"
    other_repo.mkdir()
    _git(other_repo, "init", "-q", "-b", "main")
    wt = _add_read_only_checkout(repo, 81)
    _write_ledger(
        "foreign-project-argv-cwd",
        "waiting_capacity",
        None,
        project_root=str(other_repo),
        dispatch_argv=["--cwd", str(wt)],
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "foreign-project-argv-cwd" in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_foreign_project_identity_failure_is_fail_closed(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    wt = _add_read_only_checkout(repo, 82)
    foreign_root = tmp_path / "not-a-git-repository"
    foreign_root.mkdir()
    _write_ledger(
        "foreign-project-unresolvable",
        "waiting_capacity",
        None,
        project_root=str(foreign_root),
        worktree_seat=wt.name,
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry

    wt2 = _add_read_only_checkout(repo, 83)
    _write_ledger(
        "foreign-project-timeout",
        "waiting_capacity",
        None,
        project_root=str(foreign_root),
        worktree_seat=wt2.name,
    )
    original_common_dir = goalflight_worktree_pool._git_common_dir
    foreign_probes = []

    def timeout_common_dir(
        path: Path, *, timeout: float | None = None, deadline: float | None = None
    ) -> Path:
        if path == foreign_root.resolve():
            assert timeout is not None
            foreign_probes.append(path)
            raise goalflight_worktree_pool.WorktreeSeatError("git command timed out")
        return original_common_dir(path, timeout=timeout, deadline=deadline)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_git_common_dir", timeout_common_dir
    )
    assert goalflight_worktree_gc.main([str(repo), "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert foreign_probes
    entry = _entry(report, wt2)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry


def test_case_variant_repository_identities_never_alias_on_case_sensitive_fs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Distinct case-variant Git common dirs must not collide in the cache."""
    upper = tmp_path / "Repo"
    lower = tmp_path / "repo"
    upper.mkdir()
    if lower.exists():
        pytest.skip("case-insensitive filesystem cannot represent case-variant roots")
    for root in (upper, lower):
        if root != upper:
            root.mkdir()
        _git(root, "init", "-q", "-b", "main")
        _git(root, "config", "user.email", "test@example.invalid")
        _git(root, "config", "user.name", "Test")
        (root / "a.txt").write_text("hello\n")
        _git(root, "add", "a.txt")
        _git(root, "commit", "-qm", "init")

    cache: dict[str, object] = {}
    foreign = {"project_root": str(upper)}
    assert goalflight_worktree_gc._record_project_root_matches(
        foreign, lower, identity_cache=cache
    ) is False


def test_read_only_gc_pin_does_not_hold_ledger_lock(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_read_only_checkout(repo, 851)
    _done, report = _run(repo)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    pin_started = threading.Event()
    release_pin = threading.Event()
    writer_done = threading.Event()

    def writer() -> None:
        lock = goalflight_ledger.StateLock.try_acquire(time.monotonic() + 0.5)
        if lock is None:
            return
        try:
            _write_ledger("ledger-writer-during-pin", "running", wt, project_root=str(repo))
            writer_done.set()
        finally:
            lock.release()

    def pin(_repo: Path, _path: str, **_kwargs: object) -> tuple[str, None]:
        pin_started.set()
        assert release_pin.wait(1.0)
        return "refs/goalflight/keep/ledger-race", None

    monkeypatch.setattr(goalflight_worktree_gc, "_pin_before_remove", pin)
    worker = threading.Thread(target=writer)
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_quarantine_remove",
        lambda *_args, **_kwargs: (False, "test removal paused", False),
    )
    apply_thread = threading.Thread(
        target=goalflight_worktree_gc.apply_removals,
        args=(repo, report["entries"]),
        kwargs={
            "into": "main",
            "ledger_dir": goalflight_ledger.runs_dir(create=False),
            "main_path": goalflight_worktree_gc.main_worktree_path(repo),
            "current_checkout": current_checkout,
            "current_error": current_error,
        },
    )
    apply_thread.start()
    assert pin_started.wait(1.0)
    worker.start()
    try:
        assert writer_done.wait(0.5), "pinning must not block the global ledger writer"
    finally:
        release_pin.set()
        apply_thread.join(2.0)
        worker.join(2.0)
    assert not apply_thread.is_alive()
    assert not worker.is_alive()
    assert _entry(report, wt)["outcome"] == "retained"
    assert wt.exists()


def test_resume_read_only_reservation_blocks_gc_until_child_row_exists(
    repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    wt = _add_read_only_checkout(repo, 852)
    base = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=wt, capture_output=True, text=True, check=True
    ).stdout.strip()
    os.utime(wt, (1, 1))
    monkeypatch.setattr(
        goalflight_dispatch, "_prepare_read_only_admission", lambda *_args: None
    )
    args = type("Args", (), {})()
    args.parent_dispatch_id = "readonly-resume-parent-race"
    args.dispatch_id = "readonly-resume-child-race"
    args.agent = "codex"
    args.shape = "bash"
    args.read_only = True
    args.cwd = str(wt)
    args._worktree_base_commit = base

    goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
    try:
        os.utime(wt, (1, 1))
        assert goalflight_worktree_gc.main(
            [str(repo), "--json"],
            _process_cwd_census=_clear_cwd_census,
            _fresh_process_cwd_census=_clear_cwd_census,
            _open_file_census=lambda _path: False,
        ) == 0
        report = json.loads(capsys.readouterr().out)
        current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
        goalflight_worktree_gc.apply_removals(
            repo,
            report["entries"],
            into="main",
            ledger_dir=goalflight_ledger.runs_dir(create=False),
            main_path=goalflight_worktree_gc.main_worktree_path(repo),
            current_checkout=current_checkout,
            current_error=current_error,
        )
        entry = _entry(report, wt)
        assert entry["decision"] == "retain", entry
        assert wt.exists()
    finally:
        goalflight_dispatch._release_read_only_resume_reservation(args)


def _git_head(repo: Path) -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def test_quota_exhausted_resumable_terminal_row_keeps_read_only_checkout(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 853)
    _write_ledger(
        "quota-exhausted-resumable",
        "quota_exhausted",
        wt,
        project_root=str(repo),
        terminal_state="quota_exhausted",
        updated_at=goalflight_ledger.utc_now(),
    )
    os.utime(wt, (1, 1))

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "resumable" in entry["conditions"]["unowned"]["reason"]
    assert wt.exists()


def test_tilde_unknown_user_project_root_is_unknown(repo: Path) -> None:
    wt = _add_read_only_checkout(repo, 84)
    _write_ledger(
        "unknown-user-project-root",
        "waiting_capacity",
        None,
        project_root="~goalflight-user-that-does-not-exist-91638",
        worktree_seat=wt.name,
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry


def test_read_only_gc_serializes_ledger_writer_with_final_remove(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_read_only_checkout(repo, 85)
    _done, report = _run(repo)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    writer_started = threading.Event()
    writer_before_remove = {"value": False}
    removal_done = threading.Event()
    writer_thread: list[threading.Thread] = []

    def writer() -> None:
        writer_started.set()
        lock = goalflight_ledger.StateLock.try_acquire(time.monotonic() + 0.2)
        if lock is None:
            return
        try:
            _write_ledger(
                "ledger-writer-race",
                "running",
                wt,
                project_root=str(repo),
            )
            writer_before_remove["value"] = not removal_done.is_set()
        finally:
            lock.release()

    def pin(_repo: Path, _path: str, **_kwargs: object) -> tuple[str, None]:
        thread = threading.Thread(target=writer)
        writer_thread.append(thread)
        thread.start()
        assert writer_started.wait(1.0)
        thread.join(1.0)
        assert not thread.is_alive()
        return "refs/goalflight/keep/ledger-race", None

    original_remove = goalflight_worktree_gc._quarantine_remove

    def remove(*args: object, **kwargs: object) -> tuple[bool, str, bool]:
        result = original_remove(*args, **kwargs)
        removal_done.set()
        return result

    monkeypatch.setattr(goalflight_worktree_gc, "_pin_before_remove", pin)
    monkeypatch.setattr(goalflight_worktree_gc, "_quarantine_remove", remove)
    goalflight_worktree_gc.apply_removals(
        repo,
        report["entries"],
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )
    for thread in writer_thread:
        thread.join(1.0)
    entry = _entry(report, wt)
    assert entry["outcome"] == "retained", entry
    assert writer_before_remove["value"] is True
    assert not removal_done.is_set()


def test_read_only_gc_reports_orphan_pathless_nonterminal_row_without_project_root(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 9)
    _write_ledger(
        "missing-project-root-waiting", "waiting_capacity", None,
        updated_at="2020-01-01T00:00:00Z",
    )

    done, report = _run(repo, seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["unowned"]["verdict"] == "yes", entry
    assert "orphan non-terminal dispatch row missing-project-root-waiting" in done.stderr


def test_read_only_gc_reports_orphan_with_repo_root_request_cwd(repo: Path) -> None:
    wt = _add_read_only_checkout(repo, 86)
    _write_ledger(
        "metadata-only-request-cwd",
        "waiting_capacity",
        None,
        request={"cwd": str(repo)},
        updated_at="2020-01-01T00:00:00Z",
    )

    done, report = _run(repo, seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["unowned"]["verdict"] == "yes", entry
    assert "orphan non-terminal dispatch row metadata-only-request-cwd" in done.stderr


def test_read_only_gc_retains_pathless_rows_that_name_its_seat_and_summarizes_ids(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 10)
    row_ids = [f"same-project-waiting-{index}" for index in range(4)]
    for dispatch_id in row_ids:
        _write_ledger(
            dispatch_id,
            "waiting_capacity",
            None,
            project_root=str(repo),
            worktree_seat=wt.name,
        )

    done, report = _run(repo, seed_terminal=False)
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    reason = entry["conditions"]["unowned"]["reason"]
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry
    assert "count=4" in reason
    assert all(dispatch_id in reason for dispatch_id in row_ids[:3])
    assert row_ids[3] not in reason
    assert row_ids[0] in json.dumps(report)
    assert "orphan non-terminal dispatch row" not in done.stderr


def test_gc_pathless_rows_retain_only_the_worktrees_they_name(
    tmp_path: Path, repo: Path
) -> None:
    by_branch = _add_worktree(repo, tmp_path, "branch-named-in-ledger")
    by_id = tmp_path / "dispatch-checkout"
    _git(repo, "worktree", "add", "-q", "-b", "worktree/pathless-dispatch-id", str(by_id))
    unrelated = _add_worktree(repo, tmp_path, "unrelated")
    read_only = _add_read_only_checkout(repo, 90)
    _write_ledger(
        "pathless-branch-owner", "running", None,
        project_root=str(repo), worktree_branch="refs/heads/branch-named-in-ledger",
        updated_at="2020-01-01T00:00:00Z",
    )
    _write_ledger(
        "pathless-dispatch-id", "running", None, project_root=str(repo),
        updated_at="2020-01-01T00:00:00Z",
    )
    _write_ledger(
        "pathless-read-only-owner", "running", None,
        project_root=str(repo), worktree_id=read_only.name,
        updated_at="2020-01-01T00:00:00Z",
    )
    _write_ledger(
        "pathless-orphan", "waiting_capacity", None, project_root=str(repo),
        updated_at="2020-01-01T00:00:00Z",
    )

    done, report = _run(repo, "--apply", seed_terminal=False)
    for checkout in (by_branch, by_id, read_only):
        entry = _entry(report, checkout)
        assert entry["outcome"] == "retained", entry
        assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry
        assert checkout.is_dir()
    assert _entry(report, unrelated)["outcome"] == "removed"
    assert not unrelated.exists()
    warnings = [line for line in done.stderr.splitlines() if "orphan non-terminal" in line]
    assert warnings == [
        f"orphan non-terminal dispatch row pathless-orphan: no worktree match in {repo.resolve()}"
    ]


@pytest.mark.parametrize(
    ("live", "lineage_key", "branch_prefix", "expected"),
    [
        (True, "parent_dispatch_id", "worktree", "retained"),
        (True, "codex_home_owner_dispatch_id", "seat", "retained"),
        (True, None, "worktree", "retained"),
        (None, None, "worktree", "retained"),
        (False, None, "worktree", "removed"),
    ],
)
def test_gc_pathless_resume_checks_identity_before_removal(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys,
    live: bool | None, lineage_key: str | None, branch_prefix: str, expected: str,
) -> None:
    gc = goalflight_worktree_gc
    checkout = tmp_path / "seat-slug"
    branch = f"{branch_prefix}/source-dispatch"
    _git(repo, "worktree", "add", "-q", "-b", branch, str(checkout))
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    _write_ledger(
        "resumed-child", "running", None,
        project_root=str(repo), worker_pid=23456,
        worker_identity={"start_token": "resume-test-generation"},
        updated_at="2020-01-01T00:00:00Z",
        **({lineage_key: "source-dispatch"} if lineage_key else {}),
    )
    if lineage_key:
        record = goalflight_ledger.read_record("resumed-child")
        assert gc._pathless_record_names_worktree(record, str(checkout), branch)
    probe = goalflight_compat.process_identity_matches
    probed = []

    def recorded_identity(pid: int, token: str) -> bool | None:
        if (pid, token) == (23456, "resume-test-generation"):
            probed.append((pid, token))
            return live
        return probe(pid, token)

    monkeypatch.setattr(goalflight_compat, "process_identity_matches", recorded_identity)
    assert gc.main([str(repo), "--apply", "--json"]) == 0
    captured = capsys.readouterr()
    entry = _entry(json.loads(captured.out), checkout)
    assert entry["outcome"] == expected, entry
    assert checkout.exists() == (expected == "retained")
    assert ("orphan non-terminal dispatch row resumed-child" in captured.err) == (live is False)
    if lineage_key is None:
        assert probed


def test_read_only_gc_matches_case_variant_ledger_path(
    tmp_path: Path, repo: Path
) -> None:
    wt = _add_read_only_checkout(repo, 4)
    _write_ledger(
        "readonly-case-owner",
        "running",
        Path(str(wt).swapcase()),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry


def test_read_only_gc_retains_conflicting_nonterminal_ledger_state(
    repo: Path,
) -> None:
    wt = _add_read_only_checkout(repo, 6)
    _write_ledger(
        "readonly-conflicting-state",
        "running",
        None,
        terminal_state="complete",
        worktree_seat=wt.name,
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "unknown", entry


def test_read_only_gc_holds_allocator_lock_across_remove_recheck(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_read_only_checkout(repo, 5)
    _done, report = _run(repo)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    observed: dict[str, bool] = {}

    def remove_without_touching_tree(*_args: object, **_kwargs: object) -> tuple[bool, str, bool]:
        lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        handle = os.fdopen(fd, "r+", encoding="utf-8")
        try:
            import fcntl

            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                observed["held"] = True
            else:
                observed["held"] = False
        finally:
            handle.close()
        return False, "test removal paused", False

    monkeypatch.setattr(goalflight_worktree_gc, "_quarantine_remove", remove_without_touching_tree)
    goalflight_worktree_gc.apply_removals(
        repo,
        report["entries"],
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )
    assert observed == {"held": True}
    assert wt.is_dir()


def test_read_only_gc_rejects_replaced_allocation_lock_identity(
    repo: Path
) -> None:
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    parent = lock_path.parent
    backup = parent.with_name(parent.name + ".real")
    parent.rename(backup)
    parent.mkdir()
    (parent / lock_path.name).touch()
    try:
        handle, error = goalflight_worktree_gc._acquire_read_only_action_lock(repo)
        if handle is not None:
            handle.close()
        assert handle is None
        assert error and "identity" in error
    finally:
        (parent / lock_path.name).unlink()
        parent.rmdir()
        backup.rename(parent)


def test_read_only_gc_retains_on_common_dir_timeout(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def timed_out(
        _repo: Path, *, timeout: float | None = None, deadline: float | None = None
    ) -> Path:
        assert timeout is not None
        raise goalflight_worktree_pool.WorktreeSeatError(
            "git rev-parse timed out"
        )

    monkeypatch.setattr(goalflight_worktree_pool, "_git_common_dir", timed_out)
    handle, error = goalflight_worktree_gc._acquire_read_only_action_lock(
        repo, deadline=time.monotonic() + 1.0
    )
    if handle is not None:
        handle.close()
    assert handle is None
    assert error and "deadline expired" in error


def test_read_only_gc_rejects_replaced_unregistered_allocation_lock(
    repo: Path,
) -> None:
    import fcntl

    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    parent = lock_path.parent
    parent.mkdir(parents=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    held = os.fdopen(fd, "r+", encoding="utf-8")
    fcntl.flock(held.fileno(), fcntl.LOCK_EX)
    # The allocator adopts the original pre-registry inode while holding it.
    # GC must then reject the replacement rather than trust the new path leaf.
    goalflight_worktree_pool._adopt_exclusive_lock(
        lock_path,
        held.fileno(),
        registry_root=goalflight_worktree_pool._git_common_dir(repo),
    )
    backup = parent.with_name(parent.name + ".real")
    parent.rename(backup)
    parent.mkdir()
    lock_path.touch()
    try:
        handle, error = goalflight_worktree_gc._acquire_read_only_action_lock(repo)
        if handle is not None:
            handle.close()
        assert handle is None
        assert error and "registered" in error
    finally:
        lock_path.unlink()
        parent.rmdir()
        backup.rename(parent)
        held.close()


def test_read_only_gc_adopts_pre_registry_lock_on_first_run(repo: Path) -> None:
    root = repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
    candidate = root / "host-state"
    root.mkdir(parents=True)
    _git(repo, "worktree", "add", "-q", "--detach", str(candidate), "HEAD")
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    os.utime(candidate, (1, 1))

    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    registry_path = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    if registry_path.exists():
        registry_path.unlink()

    _done, report = _run(repo, "--apply")
    entry = _entry(report, candidate)
    assert entry["outcome"] == "removed", entry
    assert "changed_before_remove" not in json.dumps(entry)
    assert not candidate.exists()
    assert registry_path.exists()


def test_exclusive_open_adopts_pre_registry_lock_and_reuses_identity(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True)
    lock_path.touch()
    registry_path = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    if registry_path.exists():
        registry_path.unlink()

    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        payload = json.loads(registry_path.read_text(encoding="utf-8"))
        record = payload["locks"][goalflight_worktree_pool._lock_registry_key(lock_path)]
        identity = os.stat(lock_path)
        assert record["st_dev"] == identity.st_dev
        assert record["st_ino"] == identity.st_ino
        assert len(record["identity_token"]) == 64

    def compatibility_path_must_not_run(_path: Path):
        pytest.fail("second open used the unregistered compatibility path")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_path_identity", compatibility_path_must_not_run
    )
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass


def test_read_only_root_symlink_cannot_reap_pool_seat(
    tmp_path: Path, repo: Path
) -> None:
    if os.name == "nt":
        pytest.skip("symlink safety test requires POSIX links")
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "symlink-seat")
    seat = lease.path
    lease.release()
    root = repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
    root.symlink_to(repo / "worktrees", target_is_directory=True)

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.shared_read_only_worktree(repo)
    goalflight_worktree_pool._reap_read_only_worktrees(
        repo, root=root, requested_path=root / "requested"
    )
    assert seat.is_dir()


# --------------------------------------------------------------------------
# Removal, prune, and reporting.


def test_merged_clean_terminal_owned_worktree_is_removed_with_apply(
    tmp_path: Path, repo: Path
) -> None:
    """The happy path: all four pass; a TERMINAL dispatch record does not retain."""
    wt = _add_worktree(repo, tmp_path, "done")
    _commit_in(wt)
    _merge_into_main(repo, "done")
    _write_ledger(
        "t111-w1",
        "complete",
        wt,
        terminal_state="complete",
        worker_pid=2147483647,
        worker_identity={"pid": 2147483647, "start_token": "exited-test-worker"},
        lock_holder="native",
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert wt.is_dir(), "report mode must not remove"

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()
    assert os.path.realpath(wt) not in _worktree_paths(repo)


def test_nonterminal_unknown_identity_retains_worktree(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unknown owner without terminal or dead-process evidence stays held."""
    wt = _add_worktree(repo, tmp_path, "terminal-unknown")
    _commit_in(wt)
    _merge_into_main(repo, "terminal-unknown")
    _write_ledger(
        "terminal-unknown-w1",
        "running",
        wt,
        worker_pid=os.getpid(),
        worker_identity={"pid": os.getpid(), "start_token": "generation"},
    )
    monkeypatch.setattr(goalflight_worktree_gc, "_identity_live", lambda record: None)

    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": "terminal-unknown", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "non-terminal dispatch" in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_terminal_missing_pid_retains_when_cwd_census_is_unknown(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_pool_seat(repo, "terminal-missing-pid")
    _write_ledger(
        "terminal-missing-pid",
        "complete",
        wt,
        terminal_state="complete",
        worker_pid=None,
        worker_identity=None,
        lock_holder="native",
    )
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, wt.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=None, start_token=None)
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()
    census_calls: list[bool] = []

    def fail_census(*, timeout_s: float, deadline: float | None = None):
        census_calls.append(True)
        return None

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", fail_census)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": "terminal-missing-pid", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )

    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "identity_unknown" in entry["conditions"]["unowned"]["reason"]
    assert not census_calls
    assert wt.is_dir()


@pytest.mark.parametrize("lock_identity", ["live", "unknown"])
def test_gc_resolves_pool_lock_identity_against_dispatch_evidence(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_identity: str,
) -> None:
    dispatch_id = f"gc-lock-{lock_identity}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    dead_pid = 2**30
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        worker_pid=dead_pid,
        worker_identity={"pid": dead_pid, "start_token": "exited-test-worker"},
    )

    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, wt.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        if lock_identity == "live":
            identity = goalflight_ledger.process_identity(os.getpid())
            assert identity is not None
            metadata.update(pid=os.getpid(), start_token=identity["start_token"])
        else:
            metadata.update(pid=None, start_token=None)
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()

    census_calls: list[float] = []

    def clear_census(*, timeout_s: float, deadline: float | None = None):
        census_calls.append(timeout_s)
        return []

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", clear_census
    )
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": f"worktree/{dispatch_id}", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )

    assert entry["decision"] == ("retain" if lock_identity == "live" else "remove"), entry
    if lock_identity == "live":
        assert entry["conditions"]["unowned"]["verdict"] == "no", entry
        assert "identity_live" in entry["conditions"]["unowned"]["reason"], entry
    else:
        assert entry["conditions"]["unowned"]["verdict"] == "yes", entry
    assert census_calls
    assert wt.is_dir()


def test_gc_retains_when_pool_branch_probe_times_out_within_budget(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "gc-stalled-branch-probe"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        worktree_branch=f"worktree/{dispatch_id}",
        worktree_head=head,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s, deadline=None: _clear_cwd_census(),
    )
    budget = 1.0
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    original_bounded_run = goalflight_subprocess.run_with_deadline
    probe_timeouts: list[float | None] = []
    deadline = time.monotonic() + budget

    def stall_branch_probe(args, **kwargs):
        if (
            kwargs.get("cwd") == str(wt)
            and args == ["git", "rev-parse", "--abbrev-ref", "HEAD"]
        ):
            timeout = kwargs.get("timeout")
            probe_timeouts.append(timeout)
            assert timeout is not None and 0 < timeout <= budget
            return original_bounded_run(
                [sys.executable, "-c", "import time; time.sleep(3)"],
                **kwargs,
            )
        return original_bounded_run(args, **kwargs)

    monkeypatch.setattr(
        goalflight_subprocess, "run_with_deadline", stall_branch_probe
    )
    started = time.monotonic()
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": f"worktree/{dispatch_id}", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
        deadline=deadline,
    )
    elapsed = time.monotonic() - started

    assert probe_timeouts and probe_timeouts[0] is not None
    assert elapsed < budget + 0.25
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "branch_probe_timeout" in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_terminal_native_dead_identity_without_census_is_retained(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_pool_seat(repo, "terminal-native-no-census")
    _write_ledger(
        "terminal-native-no-census-w1",
        "complete",
        wt,
        terminal_state="complete",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "missing:generation"},
        lock_holder="native",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: None,
    )
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": "terminal-native-no-census", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )

    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "worker_cwd_unknown" in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_running_prelaunch_gc_row_retains_without_census(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wt = _add_pool_seat(repo, "running-prelaunch-gc")
    _write_ledger(
        "running-prelaunch-gc-w1",
        "running",
        wt,
        terminal_state="unknown",
        prelaunch_failure=True,
        worker_pid=None,
        worker_identity=None,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: pytest.fail("nonterminal row should not run cwd census"),
    )

    retained = goalflight_worktree_gc._record_owns_path(
        goalflight_ledger.read_record("running-prelaunch-gc-w1"), str(wt)
    )

    assert retained is True
    assert wt.is_dir()


def test_missing_directory_is_pruned_not_removed(tmp_path: Path, repo: Path) -> None:
    """Directory gone, admin entry left: pruned is a distinct outcome."""
    wt = _add_worktree(repo, tmp_path, "ghost")
    _commit_in(wt)
    _merge_into_main(repo, "ghost")
    shutil.rmtree(wt)

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "prune", entry
    assert entry["missing_on_disk"] is True

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "pruned", entry
    assert os.path.realpath(wt) not in _worktree_paths(repo)


def test_apply_removes_only_the_named_admin_dir(tmp_path: Path, repo: Path) -> None:
    """GC --apply removes the admin dir of the worktree it prunes, and nothing else.

    A lock-only directory under .git/worktrees is not in the worktree list.
    ``git worktree prune`` would delete it along with the ghost entry.
    """
    ghost = _add_worktree(repo, tmp_path, "ghost-named")
    _commit_in(ghost)
    _merge_into_main(repo, "ghost-named")
    shutil.rmtree(ghost)
    common = goalflight_worktree_pool._git_common_dir(repo)
    lock_only = common / "worktrees" / "lock-only"
    lock_only.mkdir()
    kept = lock_only / goalflight_worktree_pool.OCCUPANCY_LOCK_NAME
    kept.write_text("keep\n", encoding="utf-8")

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, ghost)
    assert entry["outcome"] == "pruned", entry
    assert os.path.realpath(ghost) not in _worktree_paths(repo)
    assert kept.is_file()
    assert lock_only.is_dir()


def test_report_only_is_default_and_prints_retention_reasons(
    tmp_path: Path, repo: Path
) -> None:
    """No --apply: nothing is touched, survivors say WHY, exit code is 0."""
    removable = _add_worktree(repo, tmp_path, "sweepable")
    _commit_in(removable)
    _merge_into_main(repo, "sweepable")
    kept = _add_worktree(repo, tmp_path, "kept")
    _commit_in(kept, "other.txt")  # unmerged
    _write_ledger("test-terminal-ledger-row", "complete", None)

    done = subprocess.run(
        [sys.executable, str(SCRIPT), str(repo)],
        capture_output=True, text=True,
    )
    assert done.returncode == 0, done.stderr
    assert "would_remove" in done.stdout
    assert "why=" in done.stdout
    assert "commit(s) not in" in done.stdout
    assert "report only" in done.stdout
    assert removable.is_dir() and kept.is_dir()


def test_non_repository_exits_nonzero(tmp_path: Path) -> None:
    plain = tmp_path / "not-a-repo"
    plain.mkdir()
    done = subprocess.run(
        [sys.executable, str(SCRIPT), str(plain)],
        capture_output=True, text=True,
    )
    assert done.returncode == 1
    assert "cannot list worktrees" in done.stderr


def test_registered_pool_worktree_is_reclaimed_only_after_full_gate(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A registered worktree still passes through the same four-part gate."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_pool_seat(repo, "register-seat")
    assert wt.name == "s-1"

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert "pool seat is clean" in entry["reason"]
    assert entry.get("pool_seat", {}).get("verdict") == "yes", entry
    assert wt.is_dir()

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry.get("outcome") == "removed", entry
    assert entry.get("keep_ref", "").startswith("refs/goalflight/keep/")
    assert not wt.is_dir()
    assert os.path.realpath(wt) not in _worktree_paths(repo)


def test_gc_shares_one_cwd_snapshot_across_many_large_reclaimable_seats(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "12")
    (repo / ".gitignore").write_text(".gc-large/\n", encoding="utf-8")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore large GC test payloads")
    seats = _add_pool_seats(repo, "large-gc", 8)
    for seat in seats:
        payload = seat / ".gc-large"
        payload.mkdir()
        for index in range(64):
            (payload / f"entry-{index:03d}").write_text("payload\n", encoding="utf-8")

    snapshot_calls = 0

    def one_global_snapshot() -> list[tuple[int, str]] | None:
        nonlocal snapshot_calls
        snapshot_calls += 1
        if snapshot_calls > 1:
            return None
        return [(os.getpid(), str(Path.cwd()))]

    deadline = time.monotonic() + 60.0
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--json"],
        deadline=deadline,
        _process_cwd_census=one_global_snapshot,
        _fresh_process_cwd_census=one_global_snapshot,
        _open_file_census=lambda _path: False,
    )
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert snapshot_calls == 1
    assert time.monotonic() < deadline
    assert all(_entry(report, seat).get("outcome") == "removed" for seat in seats)
    assert all(not seat.exists() for seat in seats)


def test_gc_shared_cwd_snapshot_still_refuses_a_seat_holder(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "8")
    seats = _add_pool_seats(repo, "cwd-holder", 4)
    holder = seats[2]
    alias = tmp_path / "cwd-holder-alias"
    alias.symlink_to(holder, target_is_directory=True)
    snapshot_calls = 0

    def holder_snapshot() -> list[tuple[int, str]]:
        nonlocal snapshot_calls
        snapshot_calls += 1
        return [(os.getpid(), str(alias))]

    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--json"],
        _process_cwd_census=holder_snapshot,
        _fresh_process_cwd_census=holder_snapshot,
        _open_file_census=lambda _path: False,
    )
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert snapshot_calls == 1
    held_entry = _entry(report, holder)
    assert held_entry["decision"] == "retain", held_entry
    assert "worker_cwd_live" in held_entry["reason"]
    assert holder.is_dir()
    assert all(not seat.exists() for seat in seats if seat != holder)


def test_gc_failed_shared_cwd_snapshot_retains_every_candidate(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "8")
    seats = _add_pool_seats(repo, "cwd-unknown", 4)
    snapshot_calls = 0

    def failed_then_clear_snapshot() -> list[tuple[int, str]] | None:
        nonlocal snapshot_calls
        snapshot_calls += 1
        if snapshot_calls == 1:
            return None
        return [(os.getpid(), str(Path.cwd()))]

    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--json"],
        _process_cwd_census=failed_then_clear_snapshot,
        _fresh_process_cwd_census=failed_then_clear_snapshot,
        _open_file_census=lambda _path: False,
    )
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert snapshot_calls == 1
    for seat in seats:
        entry = _entry(report, seat)
        assert entry["decision"] == "retain", entry
        assert "worker_cwd_unknown" in entry["reason"] or "process cwd census" in entry["reason"]
        assert seat.is_dir()


def test_gc_apply_defers_open_file_census_until_quarantine_for_survivors(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "48")
    seats = _add_pool_seats(repo, "deferred-open-file", 40)
    large_seat = seats[32]
    for seat in seats[:32]:
        (seat / "keep-dirty.txt").write_text("retain\n", encoding="utf-8")
    large_payload = repo / ".gc-large"
    large_payload.mkdir()
    for index in range(51_000):
        (large_payload / f"entry-{index:05d}").write_text("payload\n", encoding="utf-8")
    _git(repo, "add", ".gc-large")
    _git(repo, "commit", "-qm", "add large GC test payload")
    _git(large_seat, "reset", "--hard", "main")
    status = subprocess.run(
        ["git", "-C", str(large_seat), "status", "--porcelain"],
        check=True, capture_output=True, text=True,
    ).stdout
    assert not status.strip()

    open_file_paths: list[Path] = []
    large_census_paths: list[Path] = []
    real_open_file_census = goalflight_seat_dedupe._seat_has_open_handles

    def measure_open_files(path: Path, *args, **kwargs) -> bool | None:
        open_file_paths.append(path)
        if (path / ".gc-large").is_dir():
            large_census_paths.append(path)
        return real_open_file_census(path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", measure_open_files
    )
    clear_cwd = lambda: [(os.getpid(), str(tmp_path))]
    deadline = time.monotonic() + 120.0
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--json"],
        deadline=deadline,
        _process_cwd_census=clear_cwd,
        _fresh_process_cwd_census=clear_cwd,
    )

    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert time.monotonic() < deadline
    assert 1 <= len(open_file_paths) <= 8
    assert all(path.name.startswith(".retiring-") for path in open_file_paths)
    assert large_census_paths, (
        large_seat.name,
        _entry(report, large_seat).get("decision"),
        _entry(report, large_seat).get("reason"),
    )
    assert all(_entry(report, seat).get("outcome") == "removed" for seat in seats[32:])
    assert all(not seat.exists() for seat in seats[32:])
    assert all(_entry(report, seat)["decision"] == "retain" for seat in seats[:32])
    assert all(seat.is_dir() for seat in seats[:32])


def test_gc_unknown_quarantine_open_file_census_refuses_removal(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seats(repo, "open-file-census-error", 1)[0]
    census_paths: list[Path] = []

    def timed_out(path: Path, *_args, **_kwargs):
        census_paths.append(path)
        raise subprocess.TimeoutExpired(["lsof", "-a", "+D", str(seat)], timeout=1)

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", timed_out
    )
    clear_cwd = lambda: [(os.getpid(), str(tmp_path))]
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--json"],
        _process_cwd_census=clear_cwd,
        _fresh_process_cwd_census=clear_cwd,
    )

    assert result == 0
    report = json.loads(capsys.readouterr().out)
    entry = _entry(report, seat)
    assert len(census_paths) == 1
    assert census_paths[0].name.startswith(".retiring-")
    assert seat.is_dir()
    assert entry.get("outcome") != "removed"
    assert "unknown" in entry["reason"]
    assert not list((repo / "worktrees").glob(".retiring-*"))


def test_ordinary_gc_retains_clean_seat_with_held_occupancy_lock(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    seat = _add_worktree(repo, tmp_path, "ordinary-held-occupancy")
    _commit_in(seat)
    _merge_into_main(repo, "ordinary-held-occupancy")
    occupancy = goalflight_worktree_pool.worktree_path_lock_path(seat)
    common = goalflight_worktree_pool._git_common_dir(repo)
    fd = os.open(occupancy, os.O_RDWR | os.O_CREAT, 0o600)
    goalflight_worktree_pool._adopt_exclusive_lock(
        occupancy, fd, registry_root=common
    )
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        done, report = _run(repo, "--apply")
    finally:
        os.close(fd)
    entry = _entry(report, seat)
    assert entry["decision"] == "retain", entry
    assert done.returncode == 0
    assert "occupancy lock is held" in entry["reason"]
    assert seat.is_dir()


def test_dry_run_releases_pool_probe_before_holder_validation(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    seat = _add_pool_seat(repo, "dry-run-pool-probe-lock")
    real_validate = goalflight_worktree_pool._validate_holder
    writer_acquired: list[bool] = []

    def validate_while_writer_probes(*args, **kwargs):
        occupancy = goalflight_worktree_pool.worktree_path_lock_path(seat)
        fd = os.open(occupancy, os.O_RDWR)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                writer_acquired.append(False)
            else:
                writer_acquired.append(True)
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        return real_validate(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_validate_holder", validate_while_writer_probes
    )
    assert goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--json"],
        _process_cwd_census=_clear_cwd_census,
    ) == 0
    capsys.readouterr()
    assert writer_acquired and all(writer_acquired)


def test_dry_run_releases_pool_probe_before_holder_validation(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    seat = _add_pool_seat(repo, "dry-run-pool-probe-lock")
    real_validate = goalflight_worktree_pool._validate_holder
    writer_acquired: list[bool] = []

    def validate_while_writer_probes(*args, **kwargs):
        occupancy = goalflight_worktree_pool.worktree_path_lock_path(seat)
        fd = os.open(occupancy, os.O_RDWR)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                writer_acquired.append(False)
            else:
                writer_acquired.append(True)
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        return real_validate(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_validate_holder", validate_while_writer_probes
    )
    assert goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--json"],
        _process_cwd_census=_clear_cwd_census,
    ) == 0
    capsys.readouterr()
    assert writer_acquired and all(writer_acquired)


def test_pool_gc_removal_does_not_hold_allocation_lock(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_pool_seat(repo, "gc-lock-duration")
    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry

    entered_remove = threading.Event()
    release_remove = threading.Event()
    errors: list[BaseException] = []

    def pause_remove(*_args: object, **_kwargs: object) -> tuple[bool, str, bool]:
        entered_remove.set()
        if not release_remove.wait(timeout=10):
            return False, "test removal pause expired", False
        return False, "test removal paused", False

    monkeypatch.setattr(goalflight_worktree_gc, "_quarantine_remove", pause_remove)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)

    def apply() -> None:
        try:
            goalflight_worktree_gc.apply_removals(
                repo,
                [entry],
                into="main",
                ledger_dir=goalflight_ledger.runs_dir(create=False),
                main_path=goalflight_worktree_gc.main_worktree_path(repo),
                current_checkout=current_checkout,
                current_error=current_error,
            )
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=apply)
    worker.start()
    allocation_available = False
    try:
        assert entered_remove.wait(timeout=15), f"GC did not reach worktree removal: {entry!r}"
        allocation_path = goalflight_worktree_pool._seat_lock_root(repo) / "allocation.lock"
        with allocation_path.open("r+", encoding="utf-8") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                allocation_available = False
            else:
                allocation_available = True
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        assert allocation_available, "slow GC removal still holds allocation.lock"
    finally:
        release_remove.set()
        worker.join(timeout=15)
    assert not worker.is_alive(), "GC removal did not finish after release"
    assert not errors, errors


@pytest.mark.parametrize(
    "keep_ref",
    ["refs/goalflight/keep/{dispatch_id}/head", "refs/keep/{dispatch_id}/head"],
)
def test_clean_unmerged_pool_seat_with_keep_ref_is_reclaimed(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    keep_ref: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "kept-unmerged"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    ref = keep_ref.format(dispatch_id=dispatch_id)
    _git(repo, "update-ref", ref, head)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_head=head,
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert "merged" not in entry["conditions"], entry
    assert entry["conditions"]["preserved"]["keep_ref"] == ref

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert entry["keep_ref"] == ref
    assert not wt.exists()


def test_keep_ref_reachability_batches_many_refs_within_deadline(
    repo: Path, tmp_path: Path,
) -> None:
    head = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    tree = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD^{tree}"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    seat_commit = subprocess.run(
        ["git", "-C", str(repo), "commit-tree", tree, "-m", "independent seat commit"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    seat = tmp_path / "single-ref-seat"
    _git(repo, "worktree", "add", "--detach", "-q", str(seat), seat_commit)
    only_ref = "refs/goalflight/keep/only-seat-ref"
    _git(repo, "update-ref", only_ref, seat_commit)
    for index in range(499):
        _git(repo, "update-ref", f"refs/goalflight/keep/ref-heavy-{index}", head)
    containing = subprocess.run(
        ["git", "-C", str(repo), "for-each-ref", "--contains", seat_commit,
         "--format=%(refname)", "refs/goalflight/keep"],
        check=True, capture_output=True, text=True,
    ).stdout.splitlines()
    assert containing == [only_ref]
    started = time.monotonic()
    batch = goalflight_worktree_gc._keep_ref_reachability_batch(
        repo, {head, seat_commit}, deadline=started + 10.0
    )
    elapsed = time.monotonic() - started
    assert batch["error"] is None, batch
    assert head not in batch["unreachable"]
    assert seat_commit not in batch["unreachable"]
    assert elapsed < 10.0


def test_fresh_cwd_census_retains_seat_entered_after_screening(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "fresh-cwd-before-remove"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_head=head,
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )

    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(wt), "branch": f"worktree/{dispatch_id}", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
        process_cwd_census=_clear_cwd_census,
    )
    assert entry["decision"] == "remove", entry
    screening_scans = 0
    fresh_scans = 0

    def cached_census():
        nonlocal screening_scans
        screening_scans += 1
        return []

    ready_read, ready_write = os.pipe()
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, time; os.write(int(os.environ['READY_FD']), b'ready'); time.sleep(60)",
        ],
        cwd=wt,
        env={**os.environ, "READY_FD": str(ready_write)},
        pass_fds=(ready_write,),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    os.close(ready_write)
    try:
        assert os.read(ready_read, 5) == b"ready"
        snapshot = goalflight_worktree_pool._process_cwd_snapshot(timeout_s=10.0)
        assert goalflight_worktree_pool._process_cwd_under_seat(snapshot, wt) is True

        def fresh_census():
            nonlocal fresh_scans
            fresh_scans += 1
            return goalflight_worktree_pool._process_cwd_snapshot(timeout_s=10.0)

        current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
        goalflight_worktree_gc.apply_removals(
            repo,
            [entry],
            into="main",
            ledger_dir=goalflight_ledger.runs_dir(create=False),
            main_path=goalflight_worktree_gc.main_worktree_path(repo),
            current_checkout=current_checkout,
            current_error=current_error,
            process_cwd_census=cached_census,
            fresh_process_cwd_census=fresh_census,
        )
    finally:
        os.close(ready_read)
        child.terminate()
        child.wait(timeout=10)

    assert screening_scans >= 1
    assert fresh_scans == 1, entry
    assert entry["outcome"] == "retained", entry
    assert "fresh process cwd census is occupied" in entry["reason"], entry
    assert wt.is_dir()


def test_dirty_unmerged_pool_seat_with_keep_ref_is_retained(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "dirty-unmerged"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    ref = f"refs/goalflight/keep/{dispatch_id}/head"
    _git(repo, "update-ref", ref, head)
    (wt / "untracked-work.txt").write_text("keep me\n", encoding="utf-8")
    _write_ledger(dispatch_id, "complete", wt, project_root=str(repo))

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["clean"]["verdict"] == "no", entry
    assert wt.is_dir()


def test_dirty_pool_seat_with_preboot_holder_is_retained_for_cleanliness(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "dirty-preboot-holder"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    (wt / "untracked-work.txt").write_text("keep me\n", encoding="utf-8")

    if sys.platform == "darwin":
        start_token = "darwin:1:0"
    else:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="utf-8").strip()
        prior_boot_id = ("0" if boot_id[0] != "0" else "1") + boot_id[1:]
        start_token = f"linux:{prior_boot_id}:123"
    preboot_identity = {
        "pid": 2**30,
        "start_token": start_token,
    }
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, wt.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(preboot_identity)
        metadata["acquired_at"] = "1970-01-01T00:00:01Z"
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    os.utime(lock_path, (1, 1))
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        started_at="1970-01-01T00:00:01Z",
        updated_at="1970-01-01T00:00:01Z",
        ended_at="1970-01-01T00:00:01Z",
        worker_pid=preboot_identity["pid"],
        worker_identity=preboot_identity,
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["conditions"]["clean"]["verdict"] == "no", entry
    assert entry["decision"] == "retain", entry
    assert wt.is_dir()
    assert (wt / "untracked-work.txt").read_text(encoding="utf-8") == "keep me\n"


def test_pool_seat_with_hidden_untracked_file_is_retained(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "hidden-untracked"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    _git(repo, "config", "status.showUntrackedFiles", "no")
    hidden = wt / "hidden-untracked.txt"
    hidden.write_text("preserve me\n", encoding="utf-8")
    _write_ledger(dispatch_id, "complete", wt, project_root=str(repo))

    _done, report = _run(repo, "--apply")
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["clean"]["verdict"] == "no", entry
    assert hidden.read_text(encoding="utf-8") == "preserve me\n"


@pytest.mark.parametrize(
    "index_flag", ["--assume-unchanged", "--skip-worktree"]
)
def test_pool_seat_with_hidden_index_modification_is_retained(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    index_flag: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = f"hidden-index-{index_flag[2:]}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    tracked = wt / "a.txt"
    _git(wt, "update-index", index_flag, "a.txt")
    tracked.write_text("preserve changed content\n", encoding="utf-8")
    _write_ledger(dispatch_id, "complete", wt, project_root=str(repo))

    _done, report = _run(repo, "--apply")
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["clean"]["verdict"] == "no", entry
    assert "hidden local modification" in entry["conditions"]["clean"]["reason"]
    assert tracked.read_text(encoding="utf-8") == "preserve changed content\n"


@pytest.mark.parametrize("index_flag", ["--assume-unchanged", "--skip-worktree"])
def test_pool_seat_with_matching_index_flagged_file_is_clean(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    index_flag: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = f"matching-index-{index_flag[2:]}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    _git(wt, "update-index", index_flag, "a.txt")
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_head=head,
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )

    _done, report = _run(repo)

    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["clean"]["verdict"] == "yes", entry


def test_sparse_pool_seat_with_absent_skip_worktree_paths_is_removable(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "sparse-absent-index-path"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    _git(
        wt,
        "sparse-checkout",
        "set",
        "--no-cone",
        "--skip-checks",
        "/*",
        "!/a.txt",
    )
    _git(wt, "update-index", "--skip-worktree", "a.txt")
    (wt / "a.txt").unlink(missing_ok=True)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_head=head,
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )

    _done, report = _run(repo)

    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["clean"]["verdict"] == "yes", entry
    assert entry["conditions"]["preserved"]["verdict"] == "yes", entry


def _sparse_skip_worktree_seat(
    repo: Path, dispatch_id: str, *, included: bool
) -> Path:
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    patterns = ["/*"] if included else ["/*", "!/a.txt"]
    _git(
        wt,
        "sparse-checkout",
        "set",
        "--no-cone",
        "--skip-checks",
        *patterns,
    )
    _git(wt, "update-index", "--skip-worktree", "a.txt")
    (wt / "a.txt").unlink(missing_ok=True)
    _git(repo, "update-ref", f"refs/goalflight/keep/{dispatch_id}/head", head)
    ended_at = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)
    ).isoformat()
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_head=head,
        ended_at=ended_at,
    )
    return wt


def test_sparse_included_missing_skip_worktree_path_is_hidden_deletion(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _sparse_skip_worktree_seat(repo, "sparse-included-delete", included=True)

    condition = goalflight_worktree_gc.check_clean(str(wt), directory_state="present")

    assert condition["verdict"] == "no", condition
    assert "sparse-included skip-worktree path is missing" in condition["reason"]


def test_sparse_check_rules_failure_keeps_missing_skip_worktree_path(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _sparse_skip_worktree_seat(repo, "sparse-rules-failure", included=False)
    original_git = goalflight_worktree_gc._git

    def fail_check_rules(cwd: Path, *args: str, **kwargs: object):
        if args[:2] == ("sparse-checkout", "check-rules"):
            return subprocess.CompletedProcess(
                ["git", *args], 1, b"", b"forced check-rules failure"
            )
        return original_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_git", fail_check_rules)
    condition = goalflight_worktree_gc.check_clean(str(wt), directory_state="present")

    assert condition["verdict"] == "unknown", condition
    assert "sparse-checkout rules could not be checked" in condition["reason"]


def test_non_utf8_skip_worktree_path_is_unknown(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_pool_seat(repo, "non-utf8-skip-path")
    original_git = goalflight_worktree_gc._git

    def list_non_utf8_skip_path(cwd: Path, *args: str, **kwargs: object):
        if args == ("ls-files", "-v", "-z"):
            return subprocess.CompletedProcess(
                ["git", *args], 0, b"S non-utf8-\xff.txt\0", b""
            )
        return original_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_git", list_non_utf8_skip_path)

    condition = goalflight_worktree_gc.check_clean(str(wt), directory_state="present")

    assert condition["verdict"] == "unknown", condition
    assert "skip-worktree path is not valid UTF-8" in condition["reason"]


@pytest.mark.parametrize("index_flag", ["--assume-unchanged", "--skip-worktree"])
def test_index_flagged_exec_mode_change_is_hidden_modification(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    index_flag: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_pool_seat(repo, f"flagged-exec-mode-{index_flag[2:]}")
    _git(wt, "update-index", index_flag, "a.txt")
    (wt / "a.txt").chmod(0o755)

    condition = goalflight_worktree_gc.check_clean(str(wt), directory_state="present")

    assert condition["verdict"] == "no", condition
    assert "hidden local modification" in condition["reason"]


def test_index_flagged_regular_file_replaced_by_symlink_is_hidden_modification(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_pool_seat(repo, "flagged-symlink-swap")
    target = tmp_path / "same-blob-content.txt"
    target.write_text("hello\n", encoding="utf-8")
    _git(wt, "update-index", "--assume-unchanged", "a.txt")
    tracked = wt / "a.txt"
    tracked.unlink()
    tracked.symlink_to(target)

    condition = goalflight_worktree_gc.check_clean(str(wt), directory_state="present")

    assert condition["verdict"] == "no", condition
    assert "hidden local modification" in condition["reason"]


def test_unpinned_pool_seat_is_pinned_to_dispatch_head_before_reclaim(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "pin-before-remove"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _write_ledger(dispatch_id, "complete", wt, project_root=str(repo))

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["preserved"]["pin_required"] == "yes", entry

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    expected_ref = entry["keep_ref"]
    keep_prefix = f"refs/goalflight/keep/{dispatch_id}/head-"
    assert expected_ref.startswith(keep_prefix), entry
    stamp = expected_ref[len(keep_prefix):].split("-", 1)[0]
    assert stamp.isdecimal(), entry
    assert goalflight_worktree_pool._git(repo, "rev-parse", expected_ref) == head
    assert not wt.exists()


def test_conflicting_keep_ref_is_not_overwritten_and_recovery_discovers_pin(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "conflicting-keep-ref"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    original = _git_head(repo)
    existing_ref = f"refs/goalflight/keep/{dispatch_id}/head"
    _git(repo, "update-ref", existing_ref, original)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        worktree_branch=f"worktree/{dispatch_id}",
        worktree_head=head,
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert entry["keep_ref"] != existing_ref
    assert goalflight_worktree_pool._git(repo, "rev-parse", existing_ref) == original
    assert goalflight_worktree_pool._git(repo, "rev-parse", entry["keep_ref"]) == head
    recovery_refs = goalflight_dispatch._resume_recovery_refs_for_parent(
        repo, dispatch_id
    )
    assert recovery_refs[0] == entry["keep_ref"]
    branch, branch_tip, keep_ref, quarantine_ref = (
        goalflight_dispatch._resume_worktree_branch_spec(
            repo,
            dispatch_id,
            {
                "worktree_branch": f"worktree/{dispatch_id}",
                "worktree_head": head,
            },
            recovery_refs=recovery_refs,
        )
    )
    assert branch == f"worktree/{dispatch_id}"
    assert branch_tip == head
    assert keep_ref == entry["keep_ref"]
    assert quarantine_ref is None


@pytest.mark.parametrize("state", ["running", "indeterminate"])
def test_live_or_indeterminate_pool_dispatch_is_retained(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = f"live-{state}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    record_state = "running" if state == "running" else "complete"
    extra: dict[str, object] = {"project_root": str(repo)}
    if state == "indeterminate":
        identity = goalflight_ledger.process_identity(os.getpid())
        assert identity is not None
        extra.update(
            terminal_state="complete",
            worker_pid=os.getpid(),
            worker_identity={"pid": os.getpid(), "start_token": identity["start_token"]},
        )
    _write_ledger(dispatch_id, record_state, wt, **extra)

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert wt.is_dir()


def test_terminal_read_only_pool_seat_without_resume_hold_needs_report(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "readonly-terminal"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    tail = tmp_path / f"{dispatch_id}.tail"
    tail.write_text(f"!COMPLETE: {dispatch_id} — review report\n", encoding="utf-8")
    started_at = goalflight_ledger.utc_now()
    os.utime(tail, (time.time() + 1, time.time() + 1))
    attempt_id = "readonly-review-attempt"
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        started_at=started_at,
        resume_mode="resume",
        worktree_base=head,
        worktree_head=head,
        updated_at=goalflight_ledger.utc_now(),
        agent="codex",
        shape="bash",
        attempt_id=attempt_id,
        terminal_marker={
            "kind": "COMPLETE",
            "dispatch_id": dispatch_id,
            "text": f"{dispatch_id} — review report",
            "attempt_id": attempt_id,
        },
        os_sandbox={
            "requested_profile": "read-only",
            "enforced_profile": "read-only",
        },
        stdout_path=str(tail),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["unowned"]["verdict"] == "yes", entry

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()


def test_terminal_read_only_pool_seat_without_report_keeps_resume_hold(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "readonly-no-report"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        resume_mode="resume",
        worktree_base=head,
        worktree_head=head,
        updated_at=goalflight_ledger.utc_now(),
        agent="codex",
        shape="bash",
        os_sandbox={
            "requested_profile": "read-only",
            "enforced_profile": "read-only",
        },
        stdout_path=str(tmp_path / "missing.tail"),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "resumable terminal dispatch retains checkout" in entry["conditions"]["unowned"]["reason"]


@pytest.mark.parametrize(
    "evidence",
    [
        "partial-result",
        "foreign-tail",
        "stale-attempt",
        "stale-attempt-tail",
        "unattributed-marker",
        "stale-tail-only",
        "tail-only-current-attempt",
        "missing-attempt-identities",
    ],
)
def test_read_only_resume_hold_requires_final_report_for_current_attempt(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    evidence: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = f"report-proof-{evidence}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    tail = tmp_path / f"{dispatch_id}.tail"
    extra: dict[str, object] = {}
    if evidence == "partial-result":
        extra["result_summary"] = "partial output, not a final report"
    elif evidence == "foreign-tail":
        tail.write_text("!COMPLETE: another-dispatch — unrelated\n", encoding="utf-8")
    elif evidence in {"stale-attempt", "stale-attempt-tail"}:
        extra.update(
            attempt_id="current-attempt",
            started_at=goalflight_ledger.utc_now(),
            terminal_marker={
                "kind": "COMPLETE",
                "text": f"{dispatch_id} — stale report",
                "attempt_id": "earlier-attempt",
            },
            result_summary="stale report text",
        )
        if evidence == "stale-attempt-tail":
            tail.write_text(
                f"!COMPLETE: {dispatch_id} — earlier attempt\n", encoding="utf-8"
            )
            os.utime(tail, (time.time() - 5, time.time() - 5))
    elif evidence == "unattributed-marker":
        extra.update(
            attempt_id="current-attempt",
            started_at=goalflight_ledger.utc_now(),
            terminal_marker={
                "kind": "COMPLETE",
                "text": f"{dispatch_id} — missing attempt id",
            },
        )
    elif evidence == "missing-attempt-identities":
        extra["terminal_marker"] = {
            "kind": "COMPLETE",
            "dispatch_id": dispatch_id,
            "text": f"{dispatch_id} — unattributed report",
        }
    elif evidence == "tail-only-current-attempt":
        tail.write_text(
            f"!COMPLETE: {dispatch_id} — earlier attempt\n", encoding="utf-8"
        )
        extra.update(
            attempt_id="current-attempt",
            started_at=goalflight_ledger.utc_now(),
        )
        os.utime(tail, (time.time() + 1, time.time() + 1))
    else:
        tail.write_text(
            f"!COMPLETE: {dispatch_id} — earlier attempt\n", encoding="utf-8"
        )
        extra.update(
            attempt_id="current-attempt",
            started_at=goalflight_ledger.utc_now(),
        )
        os.utime(tail, (time.time() - 5, time.time() - 5))
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        resume_mode="resume",
        worktree_base=head,
        worktree_head=head,
        updated_at=goalflight_ledger.utc_now(),
        agent="codex",
        shape="bash",
        os_sandbox={
            "requested_profile": "read-only",
            "enforced_profile": "read-only",
        },
        stdout_path=str(tail),
        **extra,
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "resumable terminal dispatch retains checkout" in entry["conditions"]["unowned"]["reason"]


def test_ignored_pool_seat_payload_is_archived_and_verified_before_removal(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.delenv("GOALFLIGHT_SEAT_ARCHIVE_DIR")
    durable_home = tmp_path / "durable-home"
    durable_home.mkdir()
    monkeypatch.setenv("HOME", str(durable_home))
    exclude = repo / ".git" / "info" / "exclude"
    exclude.write_text(
        ".goal-flight/\ndocs-private/\nignored.db\nvendor/\n"
        "node_modules\n.pytest_cache/\n*.pyc\n.DS_Store\n",
        encoding="utf-8",
    )
    dispatch_id = "ignored-payload-archive"
    wt = _add_pool_seat(repo, dispatch_id)
    (wt / ".goal-flight" / "seat").mkdir(parents=True)
    (wt / ".goal-flight" / "seat" / "note.md").write_text("keep this\n")
    (wt / "docs-private").mkdir()
    (wt / "docs-private" / "only-copy.md").write_text("private result\n")
    (wt / "ignored.db").write_bytes(b"database\0payload")
    (wt / "node_modules").write_text("not a cache directory\n")
    (wt / ".pytest_cache").mkdir()
    (wt / ".pytest_cache" / "cache.bin").write_bytes(b"regenerable")
    (wt / "scratch.pyc").write_bytes(b"regenerable")
    (wt / ".DS_Store").write_bytes(b"regenerable")
    nested = wt / "vendor" / "nested"
    nested.mkdir(parents=True)
    _git(nested, "init", "-q", "-b", "main")
    _git(nested, "config", "user.email", "nested@example.invalid")
    _git(nested, "config", "user.name", "Nested")
    (nested / "only-copy.txt").write_text("nested commit\n")
    _git(nested, "add", "only-copy.txt")
    _git(nested, "commit", "-qm", "nested work")
    for ignored in (
        ".goal-flight/seat/note.md",
        "docs-private/only-copy.md",
        "ignored.db",
        "node_modules",
        "vendor/nested/",
        ".pytest_cache/cache.bin",
        "scratch.pyc",
        ".DS_Store",
    ):
        _git(wt, "check-ignore", "-q", ignored)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )

    roots, roots_error = goalflight_worktree_gc._ignored_payload_roots(
        wt, deadline=None
    )
    assert roots_error is None and roots is not None
    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    verified: list[tuple[list[str], tuple[tuple[object, ...], ...]]] = []

    def verify(path: Path, **kwargs):
        if Path(path).name.startswith(".retiring-"):
            verified.append((kwargs["ignored_roots"], kwargs["ignored_manifest"]))
        return real_verify(path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_verify_quarantine_payload", verify)

    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
        _open_file_census=lambda _path: False,
    )
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()
    assert entry["conditions"]["preserved"]["reason"] == (
        "ignored payload will be archived and verified before removal"
    )
    archive_path = Path(entry["ignored_archive"])
    with tarfile.open(archive_path, "r:gz") as archive:
        assert archive.extractfile("docs-private/only-copy.md").read() == b"private result\n"
        assert archive.extractfile("ignored.db").read() == b"database\0payload"
        assert archive.extractfile(".goal-flight/seat/note.md").read() == b"keep this\n"
        assert archive.extractfile("vendor/nested/only-copy.txt").read() == b"nested commit\n"
    assert len(verified) == 1
    assert verified[0][0] == roots
    assert verified[0][1]


def test_large_venv_is_ignored_when_reclaiming_pool_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text(
        ".venv/\n", encoding="utf-8"
    )
    wt = _add_pool_seat(repo, "large-venv-payload")
    large_file = wt / ".venv" / "large-sparse-file"
    large_file.parent.mkdir()
    with large_file.open("wb") as stream:
        stream.truncate(goalflight_worktree_gc._MAX_IGNORED_ARCHIVE_BYTES + 1)

    _done, report = _run(repo, "--apply", seed_terminal=False)

    entry = _entry(report, wt)
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()


@pytest.mark.parametrize("missing_link", ["dispatch-id", "ledger-row"])
def test_ignored_payload_without_dispatch_record_link_retains_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    missing_link: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.delenv("GOALFLIGHT_SEAT_ARCHIVE_DIR")
    durable_home = tmp_path / "durable-home"
    durable_home.mkdir()
    monkeypatch.setenv("HOME", str(durable_home))
    (repo / ".git" / "info" / "exclude").write_text("ignored.db\n", encoding="utf-8")

    dispatch_id = f"ignored-unlinked-{missing_link}"
    seat = tmp_path / f"ignored-unlinked-{missing_link}"
    branch = f"worktree/{dispatch_id}"
    _git(repo, "worktree", "add", "-q", "-b", branch, str(seat))
    _commit_in(seat)
    _merge_into_main(repo, branch)
    (seat / "ignored.db").write_bytes(b"must remain reachable")
    if missing_link == "dispatch-id":
        _write_ledger(dispatch_id, "complete", seat)
        _git(seat, "branch", "-m", "unrelated-branch")
    else:
        _write_ledger("unrelated-control-row", "complete", None)

    _done, report = _run(repo, "--apply", seed_terminal=False)

    entry = _entry(report, seat)
    assert entry.get("outcome") == "retained", entry
    assert entry["reason"] == "ignored payload archive has no dispatch record to link"
    assert seat.is_dir()
    assert (seat / "ignored.db").read_bytes() == b"must remain reachable"


def test_ignored_payload_roots_match_previous_selection_for_nested_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worktree = tmp_path / "ignored-paths"
    worktree.mkdir()
    rng = random.Random(821)
    ignored = {
        "payload/",
        "payload/direct.txt",
        "a/b/",
        "a/b/child.txt",
        "a/bc/",
        "a/bc/child.txt",
        ".pytest_cache/",
        ".pytest_cache/cache.bin",
        "node_modules/",
        "node_modules/package.json",
        "vendor/cache.pyc",
        "folder.pyc/",
        ".DS_Store",
    }
    directory_names = (
        "src",
        "cache",
        "__pycache__",
        ".pytest_cache",
        "node_modules",
        "a",
        "b",
        "bc",
        "cache-neighbor",
    )
    for index in range(180):
        depth = rng.randint(1, 4)
        directories = [rng.choice(directory_names) for _ in range(depth)]
        leaf = rng.choice(
            (f"item-{index}.txt", f"item-{index}.pyc", ".DS_Store")
        )
        ignored.add("/".join((*directories, leaf)))

    for raw_item in ignored:
        item_path = worktree / raw_item.rstrip("/")
        if raw_item.endswith("/"):
            item_path.mkdir(parents=True, exist_ok=True)
        else:
            item_path.parent.mkdir(parents=True, exist_ok=True)
            item_path.write_bytes(b"payload")

    def old_roots() -> list[str]:
        protected: list[str] = []
        for raw_item in sorted(
            ignored, key=lambda value: (value.count("/"), value)
        ):
            item = raw_item.rstrip("/")
            parts = item.split("/")
            if item.startswith("/") or any(part == ".." for part in parts):
                raise AssertionError(f"unsafe test path: {item!r}")
            item_is_directory = False
            under_regenerable_directory = False
            for index, part in enumerate(parts):
                candidate = worktree.joinpath(*parts[: index + 1])
                is_directory = stat.S_ISDIR(candidate.lstat().st_mode)
                if (
                    is_directory
                    and part
                    in goalflight_worktree_gc._REGENERABLE_IGNORED_PATTERNS[
                        "directories"
                    ]
                ):
                    under_regenerable_directory = True
                    break
                if index == len(parts) - 1:
                    item_is_directory = is_directory
            if under_regenerable_directory:
                continue
            if not item_is_directory and any(
                fnmatch.fnmatchcase(
                    parts[-1], pattern
                )
                for pattern in goalflight_worktree_gc._REGENERABLE_IGNORED_PATTERNS[
                    "files"
                ]
            ):
                continue
            if not any(
                item == parent or item.startswith(parent + "/")
                for parent in protected
            ):
                protected.append(item)
        return protected

    def fake_git(_cwd: Path, *_args: str, **_kwargs: object) -> SimpleNamespace:
        return SimpleNamespace(
            returncode=0, stdout="\0".join(ignored) + "\0", stderr=""
        )

    monkeypatch.setattr(goalflight_worktree_gc, "_git", fake_git)
    actual, error = goalflight_worktree_gc._ignored_payload_roots(
        worktree, deadline=None
    )

    assert error is None
    assert actual == old_roots()
    assert "a/b" in actual and "a/bc" in actual
    assert "payload" in actual and "payload/direct.txt" not in actual
    assert not any(path.startswith(".pytest_cache/") for path in actual)
    assert ".DS_Store" not in actual and "vendor/cache.pyc" not in actual


def test_ignored_path_protection_lookups_scale_with_path_depth() -> None:
    class CountingSet(set[str]):
        lookups = 0

        def __contains__(self, item: object) -> bool:
            self.lookups += 1
            return super().__contains__(item)

    protected = CountingSet()
    path_count = 200_000
    for index in range(path_count):
        item = f"payload/group-{index // 1000}/item-{index}.dat"
        assert not goalflight_worktree_gc._ignored_path_has_protected_ancestor(
            item, protected
        )
        protected.add(item)

    # Each two-level path checks itself and its two slash-delimited ancestors.
    assert protected.lookups == path_count * 3


@pytest.mark.parametrize("failure", ["size-limit", "archive-directory"])
def test_ignored_pool_seat_archive_failure_retains_checkout(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text("precious.bin\n", encoding="utf-8")
    dispatch_id = f"ignored-payload-{failure}"
    wt = _add_pool_seat(repo, dispatch_id)
    payload = wt / "precious.bin"
    if failure == "size-limit":
        with payload.open("wb") as stream:
            stream.truncate(256 * 1024 * 1024 + 1)
    else:
        payload.write_bytes(b"precious")
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )
    if failure == "archive-directory":
        blocked_archive_dir = Path(os.environ["GOALFLIGHT_SEAT_ARCHIVE_DIR"])
        blocked_archive_dir.parent.mkdir(parents=True)
        blocked_archive_dir.write_text("not a directory\n", encoding="utf-8")

    _done, report = _run(repo, "--apply", seed_terminal=False)
    entry = _entry(report, wt)
    if failure == "size-limit":
        assert entry["decision"] == "retain", entry
        assert "ignored payload exceeds 256 MiB" in entry["reason"]
    else:
        assert entry["decision"] == "retain", entry
        assert entry["outcome"] == "retained", entry
        assert "archive path is not a directory" in entry["reason"]
    assert wt.is_dir()


@pytest.mark.parametrize("overlap", ["archive-inside-seat", "seat-inside-archive"])
def test_ignored_payload_archive_overlap_retains_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    overlap: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text(
        "precious.bin\n", encoding="utf-8"
    )
    dispatch_id = f"archive-overlap-{overlap}"
    wt = _add_pool_seat(repo, dispatch_id)
    (wt / "precious.bin").write_bytes(b"only copy")
    archive_dir = (
        wt / "nested-archive"
        if overlap == "archive-inside-seat"
        else repo / "worktrees"
    )
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )

    _done, report = _run(repo, "--apply", seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["outcome"] == "retained", entry
    assert "archive path overlaps worktree" in entry["reason"]
    assert wt.is_dir()
    assert (wt / "precious.bin").read_bytes() == b"only copy"


def test_case_variant_ignored_payload_archive_overlap_retains_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text(
        "precious.bin\n", encoding="utf-8"
    )
    dispatch_id = "archive-overlap-case-variant"
    wt = _add_pool_seat(repo, dispatch_id)
    payload = wt / "precious.bin"
    payload.write_bytes(b"only copy")
    _git(wt, "check-ignore", "-q", "precious.bin")
    case_variant = wt.parent / wt.name.swapcase()
    try:
        same_directory = os.path.samefile(wt, case_variant)
    except OSError:
        same_directory = False
    if not same_directory:
        pytest.skip("test volume is case-sensitive")

    archive_dir = case_variant / "nested-archive"
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    archive, error = goalflight_worktree_gc._archive_ignored_payload(wt, deadline=None)
    assert archive is None
    assert error is not None and "archive path overlaps worktree" in error
    assert wt.is_dir()
    assert payload.read_bytes() == b"only copy"


def test_ignored_payload_archive_publish_is_create_only(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    (repo / ".git" / "info" / "exclude").write_text(
        "precious.bin\n", encoding="utf-8"
    )
    wt = _add_pool_seat(repo, "archive-publish-race")
    (wt / "precious.bin").write_bytes(b"only copy")
    real_link = os.link
    raced_archives: list[Path] = []

    def create_existing_name_then_link(source, destination, *args, **kwargs):
        target = Path(destination)
        target.write_bytes(b"existing archive")
        raced_archives.append(target)
        return real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc.os, "link", create_existing_name_then_link)
    archive, error = goalflight_worktree_gc._archive_ignored_payload(wt, deadline=None)

    assert archive is None
    assert error and "already exists" in error
    assert raced_archives and raced_archives[0].read_bytes() == b"existing archive"
    assert (wt / "precious.bin").read_bytes() == b"only copy"


def test_ignored_cache_name_regular_file_is_archived(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    (repo / ".git" / "info" / "exclude").write_text(
        "node_modules\n", encoding="utf-8"
    )
    wt = _add_pool_seat(repo, "ignored-cache-name-file")
    (wt / "node_modules").write_text("preserve file", encoding="utf-8")

    archive, error = goalflight_worktree_gc._archive_ignored_payload(wt, deadline=None)

    assert error is None
    assert archive is not None
    import tarfile

    with tarfile.open(archive, "r:gz") as packed:
        assert packed.extractfile("node_modules").read() == b"preserve file"


def test_ignored_cache_name_symlink_is_archived_and_verified_before_removal(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".git" / "info" / "exclude").write_text(
        "node_modules\n", encoding="utf-8"
    )
    dispatch_id = "ignored-cache-name-symlink"
    wt = _add_pool_seat(repo, dispatch_id)
    target = tmp_path / "outside-target"
    target.write_text("preserve link", encoding="utf-8")
    (wt / "node_modules").symlink_to(target)
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )

    _done, report = _run(repo, "--apply", seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["outcome"] == "removed", entry
    assert not wt.exists()
    assert target.read_text() == "preserve link"
    with tarfile.open(entry["ignored_archive"], "r:gz") as archive:
        symlink = archive.getmember("node_modules")
        assert symlink.issym()
        assert symlink.linkname == str(target)


def test_pool_seat_with_paused_rebase_is_retained(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    dispatch_id = "paused-rebase"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt, "first.txt")
    _commit_in(wt, "second.txt")
    editor = tmp_path / "sequence-editor.py"
    editor.write_text(
        "#!/usr/bin/env python3\n"
        "import pathlib, sys\n"
        "todo = pathlib.Path(sys.argv[1])\n"
        "todo.write_text(todo.read_text().replace('pick ', 'edit ', 1))\n",
        encoding="utf-8",
    )
    editor.chmod(0o755)
    env = os.environ.copy()
    env["GIT_SEQUENCE_EDITOR"] = str(editor)
    rebase = subprocess.run(
        ["git", "-C", str(wt), "rebase", "-i", "HEAD~2"],
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    assert rebase.returncode == 0, rebase.stderr
    git_dir_result = subprocess.run(
        ["git", "-C", str(wt), "rev-parse", "--git-dir"],
        check=True,
        capture_output=True,
        text=True,
    )
    git_dir = Path(git_dir_result.stdout.strip())
    if not git_dir.is_absolute():
        git_dir = wt / git_dir
    assert (git_dir / "rebase-merge").is_dir()
    status = subprocess.run(
        ["git", "-C", str(wt), "status", "--porcelain", "--untracked-files=all"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert status.stdout.strip() == ""
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "unfinished Git operation (rebase-merge)" in entry["reason"]
    assert wt.is_dir()


def test_pool_seat_with_clean_submodule_gitlink_is_explicitly_retained(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    subrepo = tmp_path / "subrepo"
    subrepo.mkdir()
    _git(subrepo, "init", "-q", "-b", "main")
    _git(subrepo, "config", "user.email", "submodule@example.invalid")
    _git(subrepo, "config", "user.name", "Submodule")
    (subrepo / "tracked.txt").write_text("submodule\n")
    _git(subrepo, "add", "tracked.txt")
    _git(subrepo, "commit", "-qm", "submodule base")
    _git(repo, "-c", "protocol.file.allow=always", "submodule", "add", str(subrepo), "modules/sub")
    _git(repo, "commit", "-qm", "add submodule")

    dispatch_id = "clean-submodule-gitlink"
    wt = _add_pool_seat(repo, dispatch_id)
    _git(wt, "-c", "protocol.file.allow=always", "submodule", "update", "--init")
    status = subprocess.run(
        ["git", "-C", str(wt), "status", "--porcelain", "--ignore-submodules=none"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert status.stdout.strip() == ""
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
    )

    _done, report = _run(repo, seed_terminal=False)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "submodule gitlink" in entry["reason"]
    assert wt.is_dir()


@pytest.mark.parametrize(
    "agent,shape,argv_source,dispatch_argv,posture",
    [
        (
            "codex",
            "bash",
            "dispatch_argv",
            ["--agent", "codex", "--read-only", "--", "python", "-c", "write()"],
            {
                "requested_profile": "read-only",
                "enforced_profile": "read-only",
            },
        ),
        (
            "cursor",
            "acp",
            "dispatch_argv",
            ["--agent", "cursor", "--os-sandbox", "read-only"],
            {"requested_profile": "read-only"},
        ),
        (
            "codex",
            "bash",
            "request.dispatch_argv",
            ["--agent", "codex", "--read-only", "--", "python", "-c", "write()"],
            {
                "requested_profile": "read-only",
                "enforced_profile": "read-only",
            },
        ),
    ],
    ids=["raw-worker-command", "non-enforcing-agent", "nested-request-worker-command"],
)
def test_read_only_declaration_that_can_write_keeps_resume_hold(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
    shape: str,
    argv_source: str,
    dispatch_argv: list[str],
    posture: dict[str, str],
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = f"writer-declaration-{agent}-{shape}"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    tail = tmp_path / f"{dispatch_id}.tail"
    tail.write_text(f"!COMPLETE: {dispatch_id} — writer report\n", encoding="utf-8")
    started_at = goalflight_ledger.utc_now()
    os.utime(tail, (time.time() + 1, time.time() + 1))
    argv_record = (
        {"request": {"dispatch_argv": dispatch_argv}}
        if argv_source == "request.dispatch_argv"
        else {"dispatch_argv": dispatch_argv}
    )
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        resume_mode="resume",
        worktree_base=head,
        worktree_head=head,
        updated_at=goalflight_ledger.utc_now(),
        started_at=started_at,
        agent=agent,
        shape=shape,
        read_only=True,
        os_sandbox=posture,
        stdout_path=str(tail),
        **argv_record,
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "resumable terminal dispatch retains checkout" in entry["conditions"]["unowned"]["reason"]


def test_terminal_writer_pool_seat_inside_resume_window_is_retained(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "writer-terminal"
    wt = _add_pool_seat(repo, dispatch_id)
    _commit_in(wt)
    head = _git_head(wt)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    tail = tmp_path / f"{dispatch_id}.tail"
    tail.write_text(f"!COMPLETE: {dispatch_id} — writer report\n", encoding="utf-8")
    _write_ledger(
        dispatch_id,
        "complete",
        wt,
        project_root=str(repo),
        terminal_state="complete",
        resume_mode="resume",
        worktree_base=head,
        worktree_head=head,
        updated_at=goalflight_ledger.utc_now(),
        os_sandbox={"requested_profile": "workspace-write"},
        stdout_path=str(tail),
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "resumable terminal dispatch retains checkout" in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_gc_revalidates_held_pool_lock_identity(
    tmp_path: Path, repo: Path
) -> None:
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "held-lock-owner")
    seat = lease.path
    lease.release()
    held, error = goalflight_worktree_gc._acquire_pool_action_lock(repo, str(seat))
    assert held is not None, error
    lock_path = goalflight_worktree_pool.worktree_lock_path_for_path(repo, seat)
    parent = lock_path.parent
    backup = parent.with_name(parent.name + ".real")
    parent.rename(backup)
    parent.mkdir()
    (parent / lock_path.name).touch()
    try:
        result = goalflight_worktree_gc.check_pool_unlocked(
            repo, str(seat), held_lock=held
        )
        assert result["verdict"] == goalflight_worktree_gc.UNKNOWN, result
    finally:
        held.close()
        (parent / lock_path.name).unlink()
        parent.rmdir()
        backup.rename(parent)


def test_gc_unregistered_pool_lock_requires_action_exclusion(
    repo: Path,
) -> None:
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "unregistered-gc")
    seat = lease.path
    lease.release()
    lock_path = goalflight_worktree_pool.worktree_lock_path_for_path(repo, seat)
    registry_path = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    registry["locks"].pop(
        goalflight_worktree_pool._lock_registry_key(lock_path), None
    )
    registry_path.write_text(json.dumps(registry), encoding="utf-8")

    handle, error = goalflight_worktree_gc._acquire_pool_action_lock(
        repo, str(seat)
    )
    if handle is not None:
        handle.close()
    assert handle is None
    assert error and "action lock unavailable" in error


def test_adhoc_worktree_named_wt_n_is_reclaimable(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Basename wt-9 without a seat lock is litter, not an immortal pool seat."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    wt = _add_worktree(repo, tmp_path, "wt-9")
    _commit_in(wt)
    _merge_into_main(repo, "wt-9")

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert "pool seat" not in entry["reason"]

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry.get("outcome") == "removed", entry
    assert not wt.is_dir()
    assert os.path.realpath(wt) not in _worktree_paths(repo)


def test_unknown_pool_seat_registration_retains(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the pool cannot say whether a managed-looking path is registered, retain."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "not-a-number")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    managed = repo / "worktrees"
    managed.mkdir()
    wt = managed / "wt-1"
    _git(repo, "worktree", "add", "-q", "-b", "unknown-reg-wt1", str(wt))
    _commit_in(wt)
    _merge_into_main(repo, "unknown-reg-wt1")

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert "registration unknown" in entry["reason"]
    assert entry.get("pool_seat", {}).get("verdict") == "unknown", entry
    assert wt.is_dir()

    done, report = _run(repo, "--apply")
    assert done.returncode == 0
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert wt.is_dir()
    assert os.path.realpath(wt) in _worktree_paths(repo)


def test_idle_timeout_identity_live_worker_is_not_reclaimed(
    tmp_path: Path, repo: Path
) -> None:
    """idle_timeout is a liveness verdict, not proof the process is gone."""
    wt = _add_worktree(repo, tmp_path, "idle-live")
    _commit_in(wt)
    _merge_into_main(repo, "idle-live")
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity and identity.get("start_token"), identity
    _write_ledger(
        "idle-live-w1",
        "idle_timeout",
        wt,
        terminal_state="idle_timeout",
        worker_pid=os.getpid(),
        worker_identity=identity,
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "idle-live-w1" in entry["conditions"]["unowned"]["reason"]
    assert "identity-live" in entry["conditions"]["unowned"]["reason"]
    assert "non-terminal" not in entry["conditions"]["unowned"]["reason"]
    assert wt.is_dir()


def test_idle_timeout_dead_identity_does_not_own_the_tree(
    tmp_path: Path, repo: Path
) -> None:
    """Once pid+start_token prove the generation is gone, idle_timeout does not retain."""
    wt = _add_worktree(repo, tmp_path, "idle-dead")
    _commit_in(wt)
    _merge_into_main(repo, "idle-dead")
    _write_ledger(
        "idle-dead-w1",
        "idle_timeout",
        wt,
        terminal_state="idle_timeout",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "missing:generation"},
    )

    _done, report = _run(repo)
    entry = _entry(report, wt)
    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["unowned"]["verdict"] == "yes", entry


def test_prelaunch_child_session_handles_do_not_keep_parent_checkout(
    repo: Path,
) -> None:
    seat = _add_pool_seat(repo, "prelaunch-parent")
    parent = {
        "dispatch_id": "prelaunch-parent",
        "project_root": str(repo),
        "state": "failed",
        "terminal_state": "failed",
        "worker_pid": None,
        "worker_cwd": str(seat),
        "worktree_path": str(seat),
    }
    child = {
        "dispatch_id": "prelaunch-child",
        "project_root": str(repo),
        "parent_dispatch_id": parent["dispatch_id"],
        "state": "failed",
        "terminal_state": "error",
        "prelaunch_failure": True,
        "worker_pid": None,
        "worker_identity": None,
        "codex_session_id": "inherited-parent-session",
        "engine_session_id": "inherited-parent-session",
        "dispatch_argv": ["--cwd", str(seat)],
        "ended_at": goalflight_ledger.utc_now(),
    }
    index = goalflight_worktree_gc.LedgerIndex([parent, child], [])

    assert goalflight_worktree_gc._record_cwd_matches(
        child, str(seat), ledger_index=index
    )
    assert not goalflight_worktree_gc._record_owns_path(
        child, str(seat), ledger_index=index
    )


def test_integration_tip_checkout_is_never_removable(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    integration = tmp_path / "integration-seat"
    sibling = tmp_path / "same-tip-seat"
    _git(repo, "worktree", "add", "-q", "-b", "species-tip", str(integration), "main")
    _git(repo, "worktree", "add", "-q", "-b", "sibling-tip", str(sibling), "main")
    read_only, _base = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=_git_head(repo)
    )

    _done, report = _run(repo, "--into", "species-tip")

    for path in (integration, sibling, read_only):
        entry = _entry(report, path)
        assert entry["decision"] == "retain", entry
        assert "integration-tip checkout" in entry["reason"]


def test_gc_warns_when_into_branch_diverged_from_upstream(
    repo: Path,
) -> None:
    base = _git_head(repo)
    _git(repo, "update-ref", "refs/remotes/origin/main", base)
    _git(
        repo,
        "config",
        "remote.origin.fetch",
        "+refs/heads/*:refs/remotes/origin/*",
    )
    _git(repo, "config", "branch.main.remote", "origin")
    _git(repo, "config", "branch.main.merge", "refs/heads/main")
    _git(repo, "commit", "--allow-empty", "-qm", "local divergence")
    upstream = subprocess.run(
        [
            "git", "-C", str(repo), "commit-tree", f"{base}^{{tree}}", "-p", base,
            "-m", "upstream divergence",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    _git(repo, "update-ref", "refs/remotes/origin/main", upstream)

    done, report = _run(repo)

    assert report["into"] == "main"
    assert "upstream 'origin/main'" in done.stderr


def test_detached_registered_pool_seat_at_integration_tip_is_retained(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "detached-integration-tip"
    seat = _add_pool_seat(repo, dispatch_id)
    _git(seat, "checkout", "--detach", "main")

    _done, report = _run(repo, "--into", "main")

    entry = _entry(report, seat)
    assert entry["branch"] is None, entry
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["integration_tip"]["verdict"] == "no", entry
    assert "integration-tip checkout" in entry["conditions"]["integration_tip"]["reason"]


def test_dead_identity_does_not_release_nonterminal_pool_owner(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "dead-nonterminal-owner"
    seat = _add_pool_seat(repo, dispatch_id)
    _commit_in(seat)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    dead_pid = 2**30
    _write_ledger(
        dispatch_id,
        "running",
        seat,
        project_root=str(repo),
        worker_pid=dead_pid,
        worker_identity={"pid": dead_pid, "start_token": "exited-test-worker"},
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s, deadline=None: _clear_cwd_census(),
    )
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )

    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(seat), "branch": f"worktree/{dispatch_id}", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )

    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "state_not_terminal" in entry["conditions"]["unowned"]["reason"], entry


def test_pool_owner_with_no_terminal_or_process_identity_evidence_is_kept(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "unknown-no-evidence"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    lease.release()
    # Move the integration ref beyond the seat's base so integration-tip
    # protection does not obscure the owner-evidence assertion.
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=None, start_token=None)
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s, deadline=None: _clear_cwd_census(),
    )

    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(seat), "branch": f"worktree/{dispatch_id}", "detached": False},
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout,
        current_error=current_error,
    )

    assert entry["decision"] == "retain", entry
    assert "state_not_terminal" in entry["conditions"]["unowned"]["reason"], entry


def test_terminal_owner_with_unknown_identity_is_kept_without_cwd_census(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    record = {
        "dispatch_id": "terminal-unknown-identity",
        "state": "complete",
        "terminal_state": "complete",
        "worker_pid": None,
        "worker_identity": None,
    }
    census_calls: list[bool] = []

    reason = goalflight_worktree_pool._holder_validation_reason(
        tmp_path / "seat",
        record,
        None,
        process_cwd_census=lambda: (census_calls.append(True) or _clear_cwd_census()),
    )

    assert reason == "identity_unknown"
    assert census_calls == []


def _unknown_owner_retirement_seat(repo: Path, dispatch_id: str, label: str) -> Path:
    seat = _add_pool_seat(repo, dispatch_id)
    _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(
            pid=2**30,
            start_token="old-process-generation",
            controller_label=label,
        )
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    _write_ledger(
        dispatch_id,
        "complete",
        seat,
        project_root=str(repo),
        terminal_state="complete",
        worker_pid=None,
        worker_identity=None,
        controller_label=label,
    )
    authority, _lease = _retirement_journal(repo, label)
    attempt = authority.prepare_attempt(dispatch_id, owner_controller_label=label)
    assert attempt.committed
    started = authority.start_attempt(
        attempt.value.attempt_id, attempt.value.launch_token
    )
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id,
        attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "old-process-generation"},
    )
    assert running.committed
    assert authority.commit_terminal(
        attempt.value.attempt_id, terminal_state="complete"
    ).committed
    return seat


def _nested_unknown_owner_seat(repo: Path, tmp_path: Path, ring: str, dispatch_id: str) -> Path:
    seat = repo / "worktrees" / ring / "s-1"
    seat.parent.mkdir(parents=True, exist_ok=True)
    _git(repo, "worktree", "add", "-q", "-b", f"worktree/{dispatch_id}", str(seat))
    _git(repo, "commit", "--allow-empty", "-qm", f"advance after {dispatch_id}")
    common = goalflight_worktree_pool._git_common_dir(repo)
    lock_root = common / "goalflight-worktree-seat-locks" / ring
    lock_root.mkdir(parents=True, exist_ok=True)
    lock_path = lock_root / "s-1.lock"
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        goalflight_worktree_pool._adopt_exclusive_lock(
            lock_path, fd, registry_root=common
        )
    finally:
        os.close(fd)
    lock_path.write_text(
        json.dumps({
            "dispatch_id": dispatch_id,
            "pid": 2**30,
            "start_token": "old-process-generation",
            "controller_label": "dead-controller",
        }),
        encoding="utf-8",
    )
    _write_ledger(
        dispatch_id, "complete", seat, project_root=str(repo),
        terminal_state="complete", worker_pid=None, worker_identity=None,
        controller_label="dead-controller",
    )
    authority, _lease = _retirement_journal(repo, "dead-controller")
    attempt = authority.prepare_attempt(
        dispatch_id, owner_controller_label="dead-controller"
    )
    assert attempt.committed
    started = authority.start_attempt(
        attempt.value.attempt_id, attempt.value.launch_token
    )
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id,
        attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "old-process-generation"},
    )
    assert running.committed
    assert authority.commit_terminal(
        attempt.value.attempt_id, terminal_state="complete"
    ).committed
    return seat


def _retirement_journal(
    repo: Path, label: str, *, active: bool = False,
    principal: dict[str, object] | None = None,
):
    path = goalflight_journal.resolve_journal_path(repo)
    authority = (
        goalflight_journal.Journal(repo)
        if path.exists()
        else goalflight_journal.Journal.create(repo)
    )
    if principal is None:
        if active:
            identity = goalflight_compat.process_start_identity(os.getpid())
            assert identity is not None
            principal = {"pid": os.getpid(), "start_token": str(identity["start_token"])}
        else:
            principal = {"pid": 2**30, "start_token": "retired-controller-generation"}
    claim = authority.claim_or_renew_lease(label, principal=principal)
    assert claim.committed and claim.value is not None
    if not active:
        assert authority.release_lease(label, nonce=claim.value.nonce).committed
    return authority, claim.value


def _keep_journal_wal_open(repo: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(goalflight_journal.resolve_journal_path(repo))
    assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    connection.execute(
        "UPDATE journal_epochs SET registry_epoch = registry_epoch WHERE singleton = 1"
    )
    connection.commit()
    assert Path(f"{connection.execute('PRAGMA database_list').fetchone()[2]}-wal").exists()
    return connection


def _retirement_journal_with_live_listener(repo: Path, label: str) -> None:
    authority, lease = _retirement_journal(repo, label, active=True)
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity is not None
    armed = authority.arm_listener(
        label,
        nonce=lease.nonce,
        pid=os.getpid(),
        start_token=str(identity["start_token"]),
        parent_pid=os.getppid() or os.getpid(),
    )
    assert armed.committed
    assert authority.release_lease(label, nonce=lease.nonce).committed


def _retire_main(
    repo: Path, label: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    cwd_snapshot, open_file_census=None,
) -> int:
    _retirement_journal(repo, label)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "retired-controller-generation"
    )
    # These fixtures have no supervise process; answer the documented fallback
    # probe deterministically while slot and listener records remain real.
    monkeypatch.setattr(
        goalflight_worktree_gc.goalflight_wake,
        "supervisor_generation_state",
        lambda *_args, **_kwargs: goalflight_worktree_gc.goalflight_wake.SUPERVISOR_ABSENT,
    )
    return goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--retire-project", "--dead-controller", label, "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=cwd_snapshot,
        **({"_open_file_census": open_file_census} if open_file_census is not None else {}),
    )


def _interrupt_retirement(
    repo: Path, seat: Path, dispatch_id: str, *, label: str = "dead-controller",
    move_to_quarantine: bool,
    verify_before_crash: bool = False,
) -> Path:
    """Leave the durable, locked retirement state reached at a crash point."""
    index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )
    ownership = goalflight_worktree_gc._retirement_owner_snapshot(
        repo, str(seat), dispatch_id, index
    )
    roots, roots_error = goalflight_worktree_gc._ignored_payload_roots(seat, deadline=None)
    assert roots_error is None and roots is not None
    admin_id, _admin = goalflight_worktree_gc._worktree_admin_entry(repo, seat)
    head = _git_head(seat)
    manifest = goalflight_worktree_gc._ignored_manifest_from_worktree(seat, roots)
    activity = goalflight_worktree_gc._worktree_activity_snapshot(str(seat))
    retired = seat.with_name(f".retiring-{seat.name}-{uuid.uuid4().hex}")
    occupancy = goalflight_worktree_gc._occupancy_lock_path(repo, str(seat))
    keepalive = goalflight_worktree_gc._drop_occupancy_registration_before_removal(
        repo, occupancy, deadline=None
    )
    if keepalive is not None:
        os.close(keepalive)
    goalflight_worktree_gc._append_adoption_audit(
        Path.home() / ".goal-flight" / "dispatch-retention.log",
        record_type="retirement_intent",
        fields={
            "repo": str(repo.resolve()), "label": label,
            "seat": str(seat), "dispatch_id": dispatch_id,
            "pid": ownership["lock_pid"], "start_token": ownership["lock_start_token"],
            "ownership": ownership, "retirement_path": str(retired),
            "recovery": {
                "admin_id": admin_id, "expected_commit": head,
                "ignored_roots": roots,
                "ignored_manifest": [list(row) for row in manifest],
                "sparse_checkout_enabled": False,
                "activity_snapshot": activity,
            },
        },
    )
    _git(repo, "worktree", "lock", "--reason", "goalflight-retiring", str(seat))
    if move_to_quarantine:
        goalflight_worktree_gc._rename_exclusive(seat, retired)
        if verify_before_crash:
            verified, reason = goalflight_worktree_gc._verify_quarantine_payload(
                retired,
                expected_commit=head,
                ignored_roots=roots,
                ignored_manifest=manifest,
                sparse_checkout_enabled=False,
            )
            assert verified, reason
    return retired


def _retirement_no_supervisor_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        goalflight_worktree_gc.goalflight_wake,
        "supervisor_generation_state",
        lambda *_args, **_kwargs: goalflight_worktree_gc.goalflight_wake.SUPERVISOR_ABSENT,
    )


def _unknown_owner_adoption_seat(repo: Path, dispatch_id: str, label: str) -> Path:
    seat = _unknown_owner_retirement_seat(repo, dispatch_id, label)
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=2**30, start_token="adoption-dead-generation", controller_label=None)
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    _age_adoption_seat(seat)
    return seat


def _age_adoption_seat(seat: Path) -> None:
    aged = time.time() - goalflight_worktree_gc.RESUMABLE_TERMINAL_HORIZON_S - 60
    index = Path(goalflight_worktree_pool._git(seat, "rev-parse", "--git-path", "index"))
    if not index.is_absolute():
        index = seat / index
    ref = goalflight_worktree_pool._git(seat, "symbolic-ref", "-q", "HEAD")
    head_ref = Path(goalflight_worktree_pool._git(seat, "rev-parse", "--git-path", ref or "HEAD"))
    if not head_ref.is_absolute():
        head_ref = seat / head_ref
    git_head = Path(goalflight_worktree_pool._git(seat, "rev-parse", "--git-path", "HEAD"))
    if not git_head.is_absolute():
        git_head = seat / git_head
    for path in {seat, index, git_head, head_ref}:
        os.utime(path, (aged, aged))


def _clear_cwd_census() -> list[tuple[int, str]]:
    """Model a successful host census with no process using the test seat."""
    return [(os.getpid(), str(Path.cwd()))]


def test_adoption_idle_reads_packed_head_ref_age(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seat = tmp_path / "seat"
    seat.mkdir()
    index = tmp_path / "index"
    head = tmp_path / "HEAD"
    packed_refs = tmp_path / "packed-refs"
    index.touch()
    head.write_text("ref: refs/heads/packed\n")
    packed_refs.write_text("# pack-refs with: peeled fully-peeled\n" + "a" * 40 + " refs/heads/packed\n")
    old = time.time() - goalflight_worktree_gc.RESUMABLE_TERMINAL_HORIZON_S - 60
    for path in (seat, index, head, packed_refs):
        os.utime(path, (old, old))

    def git_path(_path, *args, **_kwargs):
        values = {
            ("rev-parse", "--git-path", "index"): str(index),
            ("symbolic-ref", "-q", "HEAD"): "refs/heads/packed",
            ("rev-parse", "--git-path", "HEAD"): str(head),
            ("rev-parse", "--git-path", "refs/heads/packed"): str(tmp_path / "missing-ref"),
            ("rev-parse", "--git-path", "packed-refs"): str(packed_refs),
        }
        return subprocess.CompletedProcess(
            ["git"], 0, values[args], ""
        )

    monkeypatch.setattr(goalflight_worktree_gc, "_adoption_idle_git", git_path)
    assert goalflight_worktree_gc._adoption_idle(str(seat)) == (
        True, "seat has been idle for the 1-day hold"
    )


def test_adoption_idle_retries_git_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    def git(_command, **_kwargs):
        nonlocal calls
        calls += 1
        return subprocess.CompletedProcess(
            ["git"], 124 if calls < 3 else 0, "index", ""
        )

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", git)
    result = goalflight_worktree_gc._adoption_idle_git("/seat", "rev-parse", "--git-path", "index")
    assert result.returncode == 0 and calls == 3


def _adopt_main(
    repo: Path, label: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    cwd_snapshot=_clear_cwd_census,
) -> int:
    _retirement_journal(repo, label, active=True)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    return goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--adopt-for", label, "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=cwd_snapshot,
    )


def test_adopt_for_refuses_another_active_controller(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-other-active", "current")
    _retirement_journal(repo, "other", active=True)
    result = goalflight_worktree_gc.main([str(repo), "--apply", "--adopt-for", "current"])
    assert result == 1
    assert "sole live ACTIVE controller" in capsys.readouterr().err
    assert seat.exists()


def test_adoption_dry_run_matches_apply_when_archive_cannot_link(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-no-archive-row", "current")
    (seat / ".gitignore").write_text("*.local\n", encoding="utf-8")
    _git(seat, "add", ".gitignore")
    _git(seat, "commit", "-qm", "ignore local payload")
    (seat / "user.local").write_text("keep me\n", encoding="utf-8")
    _age_adoption_seat(seat)
    goalflight_ledger.record_path("adopt-no-archive-row", create=False).unlink()
    _write_ledger("unrelated-terminal-row", "complete", None)
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )

    decisions = []
    for applying in (False, True):
        args = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
        if applying:
            args.append("--apply")
        result = goalflight_worktree_gc.main(
            args,
            _process_cwd_census=_clear_cwd_census,
            _fresh_process_cwd_census=_clear_cwd_census,
            _open_file_census=lambda _path: False,
        )
        assert result == 0
        report = json.loads(capsys.readouterr().out)
        entry = _entry(report, seat)
        decisions.append(entry["decision"])
        assert entry["decision"] == "retain", entry
        assert "ignored payload archive has no dispatch record to link" in entry["reason"]
    assert decisions[0] == decisions[1]


def test_main_dry_run_and_apply_share_read_only_seat_decisions(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    clean = _unknown_owner_adoption_seat(repo, "adopt-parity-clean", "current")
    dirty = _unknown_owner_adoption_seat(repo, "adopt-parity-dirty", "current")
    ignored = _unknown_owner_adoption_seat(repo, "adopt-parity-ignored", "current")
    (dirty / "new.txt").write_text("keep this payload\n", encoding="utf-8")
    exclude = subprocess.run(
        ["git", "-C", str(ignored), "rev-parse", "--git-path", "info/exclude"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    exclude_path = Path(exclude)
    if not exclude_path.is_absolute():
        exclude_path = ignored / exclude_path
    exclude_path.parent.mkdir(parents=True, exist_ok=True)
    exclude_path.write_text("payload.gc-private\n", encoding="utf-8")
    (ignored / "payload.gc-private").write_text(
        "archive this ignored payload\n", encoding="utf-8"
    )
    _age_adoption_seat(dirty)
    _age_adoption_seat(ignored)
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )

    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    verified_quarantines: list[
        tuple[Path, list[str], tuple[tuple[object, ...], ...], tuple[tuple[object, ...], ...]]
    ] = []

    def verify_quarantine(path: Path, **kwargs):
        verified_quarantines.append(
            (
                path, list(kwargs["ignored_roots"]), kwargs["ignored_manifest"],
                goalflight_worktree_gc._ignored_manifest_from_worktree(
                    path, kwargs["ignored_roots"]
                ),
            )
        )
        return real_verify(path, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_gc, "_verify_quarantine_payload", verify_quarantine
    )

    def tree_bytes(root: Path) -> dict[str, bytes]:
        contents: dict[str, bytes] = {}
        if not root.exists():
            return contents
        for parent, _directories, files in os.walk(root):
            for filename in files:
                path = Path(parent) / filename
                if path.is_file():
                    contents[str(path.relative_to(root))] = path.read_bytes()
        return contents

    common = goalflight_worktree_pool._git_common_dir(repo)
    refs_before = subprocess.run(
        ["git", "-C", str(repo), "for-each-ref", "--format=%(refname) %(objectname)"],
        check=True, capture_output=True, text=True,
    ).stdout
    indexes = []
    for worktree in (repo, clean, dirty, ignored):
        output = goalflight_worktree_gc._git(
            worktree, "rev-parse", "--git-path", "index"
        )
        assert output.returncode == 0, output.stderr
        index = Path(output.stdout.strip())
        indexes.append(index if index.is_absolute() else worktree / index)
    journal_path = goalflight_journal.resolve_journal_path(repo)
    state_before = {
        "objects": tree_bytes(common / "objects"),
        "refs": tree_bytes(common / "refs"),
        "packed_refs": (common / "packed-refs").read_bytes()
        if (common / "packed-refs").exists() else None,
        "indexes": [path.read_bytes() for path in indexes],
        "ledger": tree_bytes(goalflight_ledger.runs_dir(create=False)),
        "ledger_archive": tree_bytes(goalflight_ledger.runs_archive_dir(create=False)),
        "journal": {
            suffix: path.read_bytes() if path.exists() else None
            for suffix, path in (
                ("db", journal_path),
                ("wal", Path(str(journal_path) + "-wal")),
                ("shm", Path(str(journal_path) + "-shm")),
            )
        },
        "ref_listing": refs_before,
    }

    args = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
    common_kwargs = {
        "_process_cwd_census": _clear_cwd_census,
        "_fresh_process_cwd_census": _clear_cwd_census,
        "_open_file_census": lambda _path: False,
    }
    assert goalflight_worktree_gc.main(args, **common_kwargs) == 0
    dry_report = json.loads(capsys.readouterr().out)
    state_after = {
        "objects": tree_bytes(common / "objects"),
        "refs": tree_bytes(common / "refs"),
        "packed_refs": (common / "packed-refs").read_bytes()
        if (common / "packed-refs").exists() else None,
        "indexes": [path.read_bytes() for path in indexes],
        "ledger": tree_bytes(goalflight_ledger.runs_dir(create=False)),
        "ledger_archive": tree_bytes(goalflight_ledger.runs_archive_dir(create=False)),
        "journal": {
            suffix: path.read_bytes() if path.exists() else None
            for suffix, path in (
                ("db", journal_path),
                ("wal", Path(str(journal_path) + "-wal")),
                ("shm", Path(str(journal_path) + "-shm")),
            )
        },
        "ref_listing": subprocess.run(
            ["git", "-C", str(repo), "for-each-ref", "--format=%(refname) %(objectname)"],
            check=True, capture_output=True, text=True,
        ).stdout,
    }
    assert state_after == state_before

    assert goalflight_worktree_gc.main([*args, "--apply"], **common_kwargs) == 0
    apply_report = json.loads(capsys.readouterr().out)
    dispatches = {
        "adopt-parity-clean", "adopt-parity-dirty", "adopt-parity-ignored"
    }
    decisions = [
        {
            str(entry.get("branch") or "").removeprefix("worktree/"): entry["decision"]
            for entry in report["entries"]
            if str(entry.get("branch") or "").removeprefix("worktree/") in dispatches
        }
        for report in (dry_report, apply_report)
    ]
    removed = {
        str(entry.get("branch") or "").removeprefix("worktree/")
        for entry in apply_report["entries"]
        if entry.get("outcome") == "removed"
        and str(entry.get("branch") or "").removeprefix("worktree/") in dispatches
    }
    expected = {
        "adopt-parity-clean": "remove",
        "adopt-parity-dirty": "retain",
        "adopt-parity-ignored": "remove",
    }
    assert decisions[0] == decisions[1] == expected, (
        f"dry={decisions[0]!r} apply={decisions[1]!r} expected={expected!r}; "
        f"entries={[(entry.get('branch'), entry.get('decision'), entry.get('reason')) for entry in apply_report['entries'] if str(entry.get('branch') or '').removeprefix('worktree/') in dispatches]!r}"
        f"; verified={verified_quarantines!r}"
    )
    assert removed == {"adopt-parity-clean", "adopt-parity-ignored"}
    assert not clean.exists() and dirty.exists() and not ignored.exists()
    ignored_entry = next(
        entry for entry in apply_report["entries"]
        if entry["path"] == str(ignored)
    )
    assert ignored_entry["conditions"]["preserved"]["reason"] == (
        "ignored payload will be archived and verified before removal"
    )
    archive_path = Path(ignored_entry["ignored_archive"])
    with tarfile.open(archive_path, "r:gz") as archive:
        assert archive.extractfile("payload.gc-private").read() == b"archive this ignored payload\n"
    _record_path, ledger_record, archive_error = goalflight_worktree_gc._ignored_archive_record(
        "adopt-parity-ignored", ledger_dir=goalflight_ledger.runs_dir(create=False)
    )
    assert archive_error is None and ledger_record is not None
    assert ledger_record["worktree_ignored_archive"] == str(archive_path)
    ignored_verify = next(
        item for item in verified_quarantines
        if item[0].name.startswith(f".retiring-{ignored.name}-")
    )
    assert ignored_verify[1] == ["payload.gc-private"]
    assert ignored_verify[2] == ignored_verify[3]


@pytest.mark.parametrize("fail_at", [1, 2], ids=["file", "directory"])
def test_adopt_for_retains_ignored_payload_when_archive_fsync_fails(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fail_at: int,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-archive-failure", "current")
    exclude = subprocess.run(
        ["git", "-C", str(seat), "rev-parse", "--git-path", "info/exclude"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    exclude_path = Path(exclude)
    if not exclude_path.is_absolute():
        exclude_path = seat / exclude_path
    exclude_path.write_text("payload.gc-private\n", encoding="utf-8")
    (seat / "payload.gc-private").write_text("must be retained\n", encoding="utf-8")
    _age_adoption_seat(seat)
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    archive_payload = goalflight_worktree_gc._archive_ignored_payload
    real_fsync = os.fsync

    def archive_with_injected_fsync_failure(*args, **kwargs):
        calls = 0

        def fail_selected_fsync(fd):
            nonlocal calls
            calls += 1
            if calls == fail_at:
                raise OSError("injected archive fsync failure")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", fail_selected_fsync)
        try:
            return archive_payload(*args, **kwargs)
        finally:
            monkeypatch.setattr(os, "fsync", real_fsync)

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        archive_with_injected_fsync_failure,
    )

    assert goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
        _open_file_census=lambda _path: False,
    ) == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain", entry
    assert entry["outcome"] == "retained", entry
    assert "injected archive fsync failure" in entry["reason"]
    assert seat.exists()


@pytest.mark.parametrize("apply", [False, True], ids=["dry-run", "apply"])
@pytest.mark.parametrize("destination", ["file", "symlink"])
def test_adopt_for_invalid_archive_destination_is_same_in_report_and_apply(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    apply: bool,
    destination: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(
        repo, f"adopt-archive-overlap-{apply}", "current"
    )
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    monkeypatch.setenv("HOME", str(tmp_path))
    archive_dir = tmp_path / "archive-destination"
    if destination == "file":
        archive_dir.write_text("not a directory\n", encoding="utf-8")
    else:
        archive_target = tmp_path / "archive-target"
        archive_target.mkdir()
        archive_dir.symlink_to(archive_target, target_is_directory=True)
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    argv = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
    if apply:
        argv.insert(1, "--apply")

    result = goalflight_worktree_gc.main(
        argv,
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "retain", entry
    expected = "archive path is a symlink" if destination == "symlink" else "archive path is not a directory"
    assert expected in entry["reason"]
    assert seat.is_dir()


def test_adoption_dry_run_retains_when_keep_ref_evidence_is_unknown(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-keep-ref-unknown", "current")
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_keep_ref_reachability_batch",
        lambda _repo, commits, **_kwargs: {
            "candidates": set(commits),
            "unreachable": set(),
            "only_ref": None,
            "error": "keep-ref check deadline expired; retaining checkout",
        },
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_pin_before_remove",
        lambda *_args, **_kwargs: (None, "injected keep pin failure"),
    )

    decisions = []
    for applying in (False, True):
        args = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
        if applying:
            args.append("--apply")
        result = goalflight_worktree_gc.main(
            args,
            _process_cwd_census=_clear_cwd_census,
            _fresh_process_cwd_census=_clear_cwd_census,
            _open_file_census=lambda _path: False,
        )
        assert result == 0
        entry = _entry(json.loads(capsys.readouterr().out), seat)
        decisions.append(entry["decision"])
        assert entry["decision"] == "retain", entry
        if not applying:
            assert "keep-ref check deadline expired" in entry["reason"]
    assert decisions[0] == decisions[1]


def test_every_retained_gc_entry_has_a_reason_in_json_and_human_output(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _write_ledger("reason-seed", "complete", None)
    seat = _add_worktree(repo, tmp_path, "unmerged-reason-seat")
    result = goalflight_worktree_gc.main([str(repo), "--json"])
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    retained = [entry for entry in report["entries"] if entry["decision"] == "retain"]
    assert retained
    assert all(isinstance(entry.get("reason"), str) and entry["reason"].strip() for entry in retained)
    human = goalflight_worktree_gc.format_human(
        repo, "main", report["entries"], applied=False
    )
    assert human.count("        why=") == len(retained)
    assert _entry(report, seat)["decision"] == "retain"


def test_adopt_for_refuses_label_that_is_not_active(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-inactive", "current")
    _retirement_journal(repo, "current")
    result = goalflight_worktree_gc.main([str(repo), "--apply", "--adopt-for", "current"])
    assert result == 1
    assert "sole live ACTIVE controller" in capsys.readouterr().err
    assert seat.exists()


@pytest.mark.parametrize("identity_result", [True, None], ids=["live", "unknown"])
def test_adopt_for_refuses_live_or_unknown_lock_identity(
    identity_result: bool | None, tmp_path: Path, repo: Path,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, f"adopt-pid-{identity_result}", "current")
    _retirement_journal(repo, "current", active=True)
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda _pid, token: identity_result
        if token == "adoption-dead-generation"
        else True,
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert _entry(report, seat)["decision"] == "retain"
    assert seat.exists()


def test_adopt_for_refuses_live_ledger_owner(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-live-ledger", "current")
    _retirement_journal(repo, "current", active=True)
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity is not None
    _write_ledger(
        "adopt-new-live-owner", "running", seat, project_root=str(repo),
        worker_pid=os.getpid(),
        worker_identity={"pid": os.getpid(), "start_token": str(identity["start_token"])},
        controller_label="other",
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    assert _entry(json.loads(capsys.readouterr().out), seat)["decision"] == "retain"
    assert seat.exists()


def test_adopt_for_refuses_recent_seat_modification(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-recent", "current")
    _retirement_journal(repo, "current", active=True)
    os.utime(seat, None)
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain"
    assert "1-day hold" in entry["reason"]
    assert seat.exists()


def test_adopt_for_read_only_decision_retains_dirty_tree(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-dirty", "current")
    (seat / "a.txt").write_text("tracked dirty\n")
    (seat / "new.txt").write_text("untracked dirty\n")
    _age_adoption_seat(seat)
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
        _open_file_census=lambda _path: False,
    )
    assert result == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain", entry
    assert "dirty payload cannot be proven preserved by read-only Git checks" in entry["reason"]
    assert seat.exists()


def test_adopt_for_dry_run_tolerates_concurrent_lease_renewals(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-renewal-retry", "current")
    _age_adoption_seat(seat)
    authority, lease = _retirement_journal(repo, "current", active=True)
    wal_keeper = _keep_journal_wal_open(repo)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    args = [str(repo), "--adopt-for", "current", "--json"]
    kwargs = {
        "_process_cwd_census": _clear_cwd_census,
        "_fresh_process_cwd_census": _clear_cwd_census,
        "_open_file_census": lambda _path: False,
    }

    assert goalflight_worktree_gc.main(args, **kwargs) == 0
    baseline = json.loads(capsys.readouterr().out)
    baseline_decisions = {
        entry["path"]: entry["decision"] for entry in baseline["entries"]
    }

    read_attempt = goalflight_worktree_gc._adoption_journal_attempt_evidence
    renewed = False

    def renew_between_lease_and_attempt(*read_args, **read_kwargs):
        nonlocal renewed
        if not renewed:
            renewal = authority.renew_active_lease(
                "current", nonce=lease.nonce, generation=lease.generation
            )
            assert renewal.committed
            renewed = True
        return read_attempt(*read_args, **read_kwargs)

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_adoption_journal_attempt_evidence",
        renew_between_lease_and_attempt,
    )
    assert goalflight_worktree_gc.main(args, **kwargs) == 0
    retried = json.loads(capsys.readouterr().out)
    assert renewed
    retried_decisions = {
        entry["path"]: (entry["decision"], entry["reason"])
        for entry in retried["entries"]
    }
    assert {
        entry["path"]: entry["decision"] for entry in retried["entries"]
    } == baseline_decisions, retried_decisions
    wal_keeper.close()


def test_readonly_journal_epoch_and_query_share_transaction(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _retirement_journal(repo, "epoch-snapshot")
    journal_path = goalflight_journal.resolve_journal_path(repo)
    writer = sqlite3.connect(journal_path, timeout=1)
    writer.execute(
        "UPDATE journal_epochs SET registry_epoch = registry_epoch WHERE singleton = 1"
    )
    writer.commit()
    assert Path(f"{journal_path}-wal").exists()
    reader_fence = goalflight_journal.Journal._assert_epoch_fence
    committed_epochs: list[int] = []

    def commit_epoch_after_fence(reader, connection, *, for_write: bool):
        result = reader_fence(reader, connection, for_write=for_write)
        writer.execute(
            "UPDATE journal_epochs SET registry_epoch = registry_epoch + 1 "
            "WHERE singleton = 1"
        )
        writer.commit()
        committed_epochs.append(
            writer.execute(
                "SELECT registry_epoch FROM journal_epochs WHERE singleton = 1"
            ).fetchone()[0]
        )
        return result

    monkeypatch.setattr(
        goalflight_journal.Journal,
        "_assert_epoch_fence",
        commit_epoch_after_fence,
    )
    try:
        rows = goalflight_worktree_gc._read_journal_rows_readonly(
            repo,
            "SELECT registry_epoch FROM journal_epochs WHERE singleton = 1",
            (),
        )
    finally:
        writer.close()
    assert committed_epochs
    assert rows[0]["registry_epoch"] == committed_epochs[0] - 1


def test_readonly_immutable_snapshot_detects_wal_creation(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _retirement_journal(repo, "immutable-snapshot")
    journal_path = goalflight_journal.resolve_journal_path(repo)
    for suffix in ("-wal", "-shm"):
        Path(f"{journal_path}{suffix}").unlink(missing_ok=True)
    assert not Path(f"{journal_path}-wal").exists()
    writer_fence = goalflight_journal.Journal._assert_epoch_fence
    writer = sqlite3.connect(journal_path, timeout=1)
    wrote_wal = False

    def create_wal_after_fence(reader, connection, *, for_write: bool):
        nonlocal wrote_wal
        result = writer_fence(reader, connection, for_write=for_write)
        writer.execute(
            "UPDATE journal_epochs SET registry_epoch = registry_epoch + 1 "
            "WHERE singleton = 1"
        )
        writer.commit()
        wrote_wal = Path(f"{journal_path}-wal").exists()
        return result

    monkeypatch.setattr(
        goalflight_journal.Journal,
        "_assert_epoch_fence",
        create_wal_after_fence,
    )
    try:
        with pytest.raises(
            OSError, match="project journal changed during read-only snapshot"
        ):
            goalflight_worktree_gc._read_journal_rows_readonly(
                repo,
                "SELECT registry_epoch FROM journal_epochs WHERE singleton = 1",
                (),
            )
    finally:
        writer.close()
    assert wrote_wal


def test_adopt_for_dry_run_refuses_after_persistent_journal_churn(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _retirement_journal(repo, "current", active=True)
    calls = 0

    def changing_snapshot(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        raise OSError("project journal changed during read-only snapshot")

    monkeypatch.setattr(
        goalflight_worktree_gc, "_read_journal_rows_readonly", changing_snapshot
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--adopt-for", "current", "--json"]
    )
    assert result == 1
    assert calls == 3
    assert "project journal changed during read-only snapshot" in capsys.readouterr().err


def test_readonly_journal_snapshot_refuses_if_main_file_is_replaced(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _retirement_journal(repo, "snapshot-identity")
    journal_path = goalflight_journal.resolve_journal_path(repo)
    open_reader = goalflight_journal.Journal._open_reader_for_resolved_root
    replaced = False

    def replace_before_query(root: Path):
        nonlocal replaced
        if not replaced:
            replacement = journal_path.with_name("journal-replacement.sqlite")
            shutil.copy2(journal_path, replacement)
            os.replace(replacement, journal_path)
            replaced = True
        return open_reader(root)

    monkeypatch.setattr(
        goalflight_journal.Journal,
        "_open_reader_for_resolved_root",
        staticmethod(replace_before_query),
    )
    with pytest.raises(OSError, match="project journal changed during read-only snapshot"):
        goalflight_worktree_gc._read_journal_rows_readonly(
            repo,
            "SELECT label FROM controller_leases WHERE project_root = ?",
            (str(repo),),
        )
    assert replaced


def test_adopt_for_removes_clean_null_label_seat_and_pins_head(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-clean", "current")
    goalflight_ledger.record_path("adopt-clean", create=False).unlink()
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity is not None
    _write_ledger(
        "unrelated-live-owner", "running", repo, project_root=str(repo),
        worker_pid=os.getpid(), worker_identity={
            "pid": os.getpid(), "start_token": str(identity["start_token"]),
        }, controller_label="unrelated",
    )
    head = _git(seat, "rev-parse", "HEAD")
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    assert not seat.exists()
    keep_ref = f"refs/keep/{repo.name}-retire/worktrees/{seat.name}"
    assert _git(repo, "rev-parse", f"{keep_ref}^{{commit}}") == head
    audit = capsys.readouterr().err
    assert "dispatch_id=adopt-clean" in audit and "pid_dead=true" in audit


def _record_git_commands_from_seat(
    monkeypatch: pytest.MonkeyPatch, seat: Path
) -> list[tuple[str, ...]]:
    seat_git_commands: list[tuple[str, ...]] = []
    real_run = goalflight_subprocess.run_with_deadline

    def record_seat_git(command, *args, **kwargs):
        argv = [str(part) for part in command]
        git_c_seat = (
            len(argv) >= 4
            and Path(argv[0]).name == "git"
            and argv[1] == "-C"
            and os.path.realpath(argv[2]) == os.path.realpath(seat)
        )
        cwd_seat = (
            kwargs.get("cwd") is not None
            and os.path.realpath(kwargs["cwd"]) == os.path.realpath(seat)
        )
        if git_c_seat or cwd_seat:
            git_args = argv[3:] if git_c_seat else argv[1:]
            seat_git_commands.append(tuple(git_args))
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", record_seat_git)
    return seat_git_commands


def test_adopt_for_removes_hollow_seat_without_running_git_from_seat(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-hollow-seat", "current")
    (seat / "a.txt").unlink()
    (seat / ".git").unlink()
    for name in (
        "CLAUDE.md",
        "QUICK_START.md",
        f".{goalflight_worktree_pool.OCCUPANCY_LOCK_NAME}",
    ):
        (seat / name).write_text("expected hollow-seat file\n", encoding="utf-8")

    seat_git_commands = _record_git_commands_from_seat(monkeypatch, seat)

    result = _adopt_main(repo, "current", monkeypatch, tmp_path)

    assert result == 0
    assert not seat_git_commands, f"Git ran from hollow seat: {seat_git_commands!r}"
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["hollow_seat"] is True
    assert entry["outcome"] == "removed", entry
    assert not seat.exists()


@pytest.mark.parametrize(
    "metadata_state", ["rejected", "missing-gitdir", "unreadable"]
)
def test_adopt_for_retains_present_git_metadata_without_seat_git(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    metadata_state: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(
        repo, f"adopt-present-git-{metadata_state}", "current"
    )
    git_entry = seat / ".git"
    if metadata_state == "rejected":
        git_entry.unlink()
        git_entry.mkdir()
    elif metadata_state == "missing-gitdir":
        git_entry.write_text(
            f"gitdir: {seat / 'missing-admin-dir'}\n", encoding="utf-8"
        )
    else:
        git_entry.chmod(0)

    seat_git_commands = _record_git_commands_from_seat(monkeypatch, seat)
    try:
        assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    finally:
        if metadata_state == "unreadable":
            git_entry.chmod(0o600)

    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert not seat_git_commands, f"Git ran from seat: {seat_git_commands!r}"
    assert entry.get("outcome", entry["decision"]) == "retained", entry
    assert ".git" in entry["reason"] or "gitdir" in entry["reason"].lower(), entry
    assert seat.exists()


def test_adopt_for_unreadable_ledger_row_keeps_hollow_seat_without_git(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "corrupt-owner", "current")
    _git(repo, "branch", "-m", "seat/corrupt-owner")
    _git(repo, "branch", "main")
    (seat / ".git").unlink()
    runs = goalflight_ledger.runs_dir(create=True)
    (runs / "corrupt-owner.json").write_bytes(b"{not json")
    seat_git_commands = _record_git_commands_from_seat(monkeypatch, seat)

    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0

    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert not seat_git_commands, f"Git ran from hollow seat: {seat_git_commands!r}"
    assert entry.get("outcome", entry["decision"]) == "retained", entry
    assert "unreadable" in entry["reason"], entry
    assert seat.exists()


def test_adopt_for_selects_seat_without_journal_attempt(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-no-attempt", "current")
    journal_path = goalflight_journal.resolve_journal_path(repo)
    with sqlite3.connect(journal_path) as connection:
        connection.execute(
            "DELETE FROM dispatch_attempts WHERE dispatch_id=?", ("adopt-no-attempt",)
        )
    _retirement_journal(repo, "current", active=True)
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    assert not seat.exists()
    assert "dispatch_id=adopt-no-attempt" in capsys.readouterr().err


def test_adopt_for_slow_census_runs_after_snapshot_transaction_closes(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-slow-census", "current")
    with sqlite3.connect(goalflight_journal.resolve_journal_path(repo)) as connection:
        connection.execute(
            "DELETE FROM dispatch_attempts WHERE dispatch_id=?",
            ("adopt-slow-census",),
        )
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )

    opened: list[sqlite3.Connection] = []
    real_snapshot = goalflight_worktree_gc._journal_read_snapshot

    @contextlib.contextmanager
    def track_snapshot(root: Path, **kwargs):
        with real_snapshot(root, **kwargs) as connection:
            opened.append(connection)
            yield connection

    census_calls = 0

    def slow_clear_census(*_args, **_kwargs):
        nonlocal census_calls
        census_calls += 1
        for connection in opened:
            with pytest.raises(sqlite3.ProgrammingError):
                connection.execute("SELECT 1")
        if census_calls == 1:
            time.sleep(2)
        return True, "clear after slow census"

    monkeypatch.setattr(goalflight_worktree_gc, "_journal_read_snapshot", track_snapshot)
    monkeypatch.setattr(
        goalflight_worktree_gc, "_adoption_seat_census_clear", slow_clear_census
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
        _open_file_census=lambda _path: False,
    )
    assert result == 0 and census_calls > 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "remove", entry


@pytest.mark.parametrize("census", ["live-cwd", "unknown-cwd", "open-file", "unknown-open-file"])
def test_adopt_for_retains_missing_attempt_when_process_census_is_not_clear(
    census: str,
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, f"adopt-no-attempt-{census}", "current")
    with sqlite3.connect(goalflight_journal.resolve_journal_path(repo)) as connection:
        connection.execute(
            "DELETE FROM dispatch_attempts WHERE dispatch_id=?",
            (f"adopt-no-attempt-{census}",),
        )
    _retirement_journal(repo, "current", active=True)
    cwd_snapshot = (
        (lambda: [(os.getpid(), str(seat))]) if census == "live-cwd"
        else (lambda: None) if census == "unknown-cwd"
        else _clear_cwd_census
    )
    open_files = (
        (lambda _path: True) if census == "open-file"
        else (lambda _path: (_ for _ in ()).throw(OSError("census failed")))
        if census == "unknown-open-file" else (lambda _path: False)
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=cwd_snapshot,
        _fresh_process_cwd_census=cwd_snapshot,
        _open_file_census=open_files,
    )
    assert result == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain"
    assert seat.exists()


def test_apply_restores_interrupted_retiring_checkout(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-interrupted-move", "current")
    retired = _interrupt_retirement(
        repo, seat, "adopt-interrupted-move", label="current", move_to_quarantine=True
    )
    intent = goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat)
    assert intent is not None, (tmp_path / ".goal-flight" / "dispatch-retention.log").read_text()
    assert goalflight_worktree_gc._same_path(intent.get("retirement_path", ""), str(retired)), intent
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )
    report_result = goalflight_worktree_gc.main([str(repo), "--into", "main", "--json"])
    assert report_result == 0
    report = json.loads(capsys.readouterr().out)
    entry = _entry(report, seat)
    assert entry["decision"] == "recovery_pending", entry
    assert entry["outcome"] == "recovery_pending", entry
    assert "apply will attempt recovery first" in entry["reason"]

    result = _retire_main(repo, "current", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr()
    applied_report = json.JSONDecoder().raw_decode(output.out)[0]
    assert "restored interrupted retirement" in output.err
    assert goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat) is None
    assert "pending recovery intent" not in _entry(applied_report, seat).get("reason", "")


def _write_adoption_intent_audit(
    repo: Path, seat: Path, quarantine: Path, dispatch_id: str, *, outcome: str | None
) -> None:
    log_path = Path.home() / ".goal-flight" / "dispatch-retention.log"
    goalflight_worktree_gc._append_adoption_audit(
        log_path,
        record_type="intent",
        fields={
            "repo": str(repo.resolve()), "label": "current", "seat": str(seat),
            "dispatch_id": dispatch_id, "pid": "-", "start_token": "-",
            "head": "-", "retirement_path": str(quarantine), "recovery": {},
        },
    )
    if outcome is not None:
        goalflight_worktree_gc._append_adoption_audit(
            log_path,
            record_type="outcome",
            fields={
                "repo": str(repo.resolve()), "seat": str(seat),
                "dispatch_id": dispatch_id, "result": outcome,
            },
        )


@pytest.mark.parametrize("apply", [False, True], ids=["report", "apply"])
def test_retained_adoption_outcome_closes_intent_and_is_adoptable(
    apply: bool, tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, f"retained-in-place-{apply}", "current")
    quarantine = seat.with_name(f".retiring-{seat.name}-test")
    _write_adoption_intent_audit(
        repo, seat, quarantine, f"retained-in-place-{apply}", outcome="retained"
    )
    _retirement_journal(repo, "current", active=True)

    argv = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
    if apply:
        argv.append("--apply")
    result = goalflight_worktree_gc.main(argv)

    assert result == 0
    report = json.loads(capsys.readouterr().out)
    entry = _entry(report, seat)
    assert entry["decision"] in {"remove", "prune"}
    assert goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat) is None


@pytest.mark.parametrize("apply", [False, True], ids=["report", "apply"])
def test_adoption_intent_without_outcome_stays_pending_in_both_modes(
    apply: bool, tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, f"pending-without-outcome-{apply}", "current")
    quarantine = seat.with_name(f".retiring-{seat.name}-test")
    _write_adoption_intent_audit(
        repo, seat, quarantine, f"pending-without-outcome-{apply}", outcome=None
    )
    _retirement_journal(repo, "current", active=True)

    argv = [str(repo), "--into", "main", "--adopt-for", "current", "--json"]
    if apply:
        argv.append("--apply")
    result = goalflight_worktree_gc.main(argv)

    assert result == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    if apply:
        assert entry["decision"] == "retain"
        assert entry["reason"] == "pending recovery intent; retaining checkout for recovery"
    else:
        assert entry["decision"] == "recovery_pending"
        assert entry["outcome"] == "recovery_pending"
        assert "apply will attempt recovery first" in entry["reason"]


def test_retained_adoption_outcome_stays_pending_while_checkout_is_quarantined(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "retained-in-quarantine", "current")
    quarantine = seat.with_name(f".retiring-{seat.name}-test")
    _write_adoption_intent_audit(
        repo, seat, quarantine, "retained-in-quarantine", outcome="retained"
    )
    seat.rename(quarantine)

    pending = goalflight_worktree_gc._pending_adoption_intents(repo.resolve())

    assert any(item["seat"] == str(seat) for item in pending)


def test_retained_outcome_with_malformed_quarantine_path_stays_pending(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "retained-malformed-path", "current")
    _write_adoption_intent_audit(
        repo, seat, Path("-"), "retained-malformed-path", outcome="retained"
    )

    pending = goalflight_worktree_gc._pending_adoption_intents(repo.resolve())

    assert any(item["seat"] == str(seat) for item in pending)


def test_interrupted_retirement_registration_failure_rolls_back_and_keeps_git_lock(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(monkeypatch, "old-process-generation")
    seat = _unknown_owner_retirement_seat(repo, "retire-recovery-register-fail", "current")
    retired = _interrupt_retirement(
        repo, seat, "retire-recovery-register-fail", label="current",
        move_to_quarantine=True,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )
    monkeypatch.setattr(goalflight_worktree_gc, "_recovery_ownership_matches", lambda *_a, **_k: True)
    real_adopt = goalflight_worktree_pool._adopt_exclusive_lock

    def fail_registration(lock_path: Path, fd: int, **kwargs):
        if Path(lock_path) == goalflight_worktree_gc._occupancy_lock_path(repo, str(seat)):
            raise OSError("injected recovery registration failure")
        return real_adopt(lock_path, fd, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_adopt_exclusive_lock", fail_registration)
    recovered = goalflight_worktree_gc._restore_interrupted_retirements(repo)
    assert any("occupancy registration failed" in item for item in recovered), recovered
    assert retired.is_dir() and not seat.exists()
    assert goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat) is not None
    _admin_id, admin = goalflight_worktree_gc._worktree_admin_entry(repo, retired)
    assert (admin / "locked").read_text(encoding="utf-8").strip() == "goalflight-retiring"


@pytest.mark.parametrize("crash_stage", ["after_lock", "after_rename", "mid_verify"])
def test_retirement_crash_stages_recover_from_durable_paths(
    crash_stage: str,
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    dispatch_id = f"retirement-crash-{crash_stage}"
    seat = _unknown_owner_retirement_seat(repo, dispatch_id, "dead-controller")
    retired = _interrupt_retirement(
        repo,
        seat,
        dispatch_id,
        move_to_quarantine=crash_stage != "after_lock",
        verify_before_crash=crash_stage == "mid_verify",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )

    recovered = goalflight_worktree_gc._restore_interrupted_retirements(repo)

    assert any("restored interrupted retirement" in item for item in recovered), recovered
    assert seat.is_dir() and not retired.exists()
    verdict, _reason, _path, _stat = goalflight_worktree_pool._registered_pool_seat_lock_info(
        seat, project_root=repo
    )
    assert verdict == goalflight_worktree_gc.YES


@pytest.mark.parametrize("ownership_read_raises", [False, True])
def test_recovery_rollback_failure_records_block_and_keeps_registration(
    ownership_read_raises: bool,
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_retirement_seat(repo, "retire-recovery-rollback", "dead-controller")
    retired = _interrupt_retirement(
        repo, seat, "retire-recovery-rollback", move_to_quarantine=True
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )
    def reject_ownership(*_args, **_kwargs):
        if ownership_read_raises:
            raise OSError("injected ownership evidence read failure")
        return False

    monkeypatch.setattr(goalflight_worktree_gc, "_recovery_ownership_matches", reject_ownership)
    real_rename = goalflight_worktree_gc._rename_exclusive

    def fail_rollback(source: Path, destination: Path):
        if Path(source) == seat and Path(destination) == retired:
            raise OSError("injected recovery rollback failure")
        return real_rename(source, destination)

    monkeypatch.setattr(goalflight_worktree_gc, "_rename_exclusive", fail_rollback)
    recovered = goalflight_worktree_gc._restore_interrupted_retirements(
        repo, deadline=time.monotonic() + 30
    )

    assert any("restore_blocked" in item and "rollback failed" in item for item in recovered), recovered
    assert seat.is_dir() and not retired.exists()
    verdict, _reason, _path, _stat = goalflight_worktree_pool._registered_pool_seat_lock_info(
        seat, project_root=repo
    )
    assert verdict == goalflight_worktree_gc.YES
    _admin_id, admin = goalflight_worktree_gc._worktree_admin_entry(repo, seat)
    assert (admin / "locked").read_text().strip() == "goalflight-retiring"


def test_same_command_does_not_apply_after_recovery_restore_blocked(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation"
    )
    seat = _unknown_owner_adoption_seat(repo, "retire-same-pass-recovery", "current")
    _retirement_journal(repo, "current", active=True)
    retired = _interrupt_retirement(
        repo, seat, "retire-same-pass-recovery", label="current", move_to_quarantine=True
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )
    monkeypatch.setattr(goalflight_worktree_gc, "_recovery_ownership_matches", lambda *_a, **_k: False)
    real_rename = goalflight_worktree_gc._rename_exclusive

    def fail_rollback(source: Path, destination: Path):
        if Path(source) == seat and Path(destination) == retired:
            raise OSError("injected same-pass rollback failure")
        return real_rename(source, destination)

    monkeypatch.setattr(goalflight_worktree_gc, "_rename_exclusive", fail_rollback)
    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
        _open_file_census=lambda _path: False,
    )

    assert result == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain" and "pending recovery intent" in entry["reason"]
    assert seat.is_dir() and not retired.exists()
    lock_path = goalflight_worktree_gc._occupancy_lock_path(repo, str(seat))
    common_dir = goalflight_worktree_pool._git_common_dir(repo)
    assert lock_path is not None
    assert goalflight_worktree_pool._occupancy_registry_keys(
        goalflight_worktree_pool._read_lock_registry(common_dir), lock_path
    )
    _admin_id, admin = goalflight_worktree_gc._worktree_admin_entry(repo, seat)
    assert (admin / "locked").read_text().strip() == "goalflight-retiring"
    assert goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat) is not None


def test_retirement_restore_collision_keeps_checkout_quarantined(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-restore-collision", "dead-controller")
    collision_created = False

    def create_collision_during_open_file_census(_path: Path) -> bool:
        nonlocal collision_created
        quarantines = list((repo / "worktrees").glob(".retiring-*"))
        if quarantines and not collision_created:
            seat.mkdir()
            collision_created = True
            return True
        return False

    result = _retire_main(
        repo,
        "dead-controller",
        monkeypatch,
        tmp_path,
        _clear_cwd_census,
        open_file_census=create_collision_during_open_file_census,
    )
    assert result == 1
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    quarantine = Path(entry["retirement_path"])
    assert collision_created and quarantine.is_dir()
    assert seat.is_dir() and list(seat.iterdir()) == []
    assert list(quarantine.glob("*.txt"))
    audit = (tmp_path / ".goal-flight" / "dispatch-retention.log").read_text()
    assert "retirement_restore_blocked" in audit
    assert entry["outcome"] == "failed"


def test_git_worktree_prune_preserves_locked_quarantine_admin_entry(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-prune-fence", "dead-controller")
    admin_id, admin = goalflight_worktree_gc._worktree_admin_entry(repo, seat)
    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    saw_locked_entry = False

    def prune_during_verification(path: Path, **kwargs):
        nonlocal saw_locked_entry
        if path.name.startswith(".retiring-"):
            result = subprocess.run(
                ["git", "-C", str(repo), "worktree", "prune"],
                capture_output=True, text=True, check=False,
            )
            assert result.returncode == 0, result.stderr
            saw_locked_entry = admin.exists() and admin_id == admin.name
        return real_verify(path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_verify_quarantine_payload", prune_during_verification)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert saw_locked_entry
    assert entry["outcome"] == "removed"
    assert not seat.exists() and not admin.exists()


def test_apply_reregisters_original_seat_after_interrupted_adoption(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(monkeypatch, "adoption-dead-generation")
    seat = _unknown_owner_adoption_seat(repo, "adopt-interrupted-drop", "current")
    _retirement_journal(repo, "current", active=True)
    lock_path = goalflight_worktree_gc._occupancy_lock_path(repo, str(seat))
    common = goalflight_worktree_pool._git_common_dir(repo)
    owner = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
        open_file_census=lambda _path: False,
    )[0]
    assert owner is not None
    goalflight_worktree_gc._append_adoption_audit(
        tmp_path / ".goal-flight" / "dispatch-retention.log",
        record_type="intent",
        fields={
            "repo": str(repo.resolve()), "label": "current", "seat": str(seat),
            "dispatch_id": "adopt-interrupted-drop", "pid": owner[1],
            "start_token": owner[2], "ownership": owner[3],
        },
    )
    keepalive = goalflight_worktree_gc._drop_occupancy_registration_before_removal(
        repo, lock_path, deadline=None
    )
    assert keepalive is not None
    os.close(keepalive)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: _clear_cwd_census(),
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    recovered = goalflight_worktree_gc._restore_interrupted_retirements(repo)
    assert any(
        "restored interrupted adoption registration" in item
        for item in recovered
    ), recovered
    registry = goalflight_worktree_pool._read_lock_registry(common)
    assert goalflight_worktree_pool._occupancy_registry_keys(registry, lock_path)
    assert goalflight_worktree_gc._unresolved_adoption_intent(repo.resolve(), seat) is None
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    report = json.JSONDecoder().raw_decode(capsys.readouterr().out)[0]
    assert _entry(report, seat)["outcome"] == "removed"


def test_apply_does_not_reregister_interrupted_seat_with_live_lock_pid(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-interrupted-live-lock", "current")
    _retirement_journal(repo, "current", active=True)
    occupancy_lock = goalflight_worktree_gc._occupancy_lock_path(repo, str(seat))
    seat_lock = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    owner = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
        open_file_census=lambda _path: False,
    )[0]
    assert owner is not None
    metadata = json.loads(seat_lock.read_text(encoding="utf-8"))
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity is not None
    metadata.update(pid=os.getpid(), start_token=str(identity["start_token"]))
    seat_lock.write_text(json.dumps(metadata), encoding="utf-8")
    goalflight_worktree_gc._append_adoption_audit(
        tmp_path / ".goal-flight" / "dispatch-retention.log",
        record_type="intent",
        fields={
            "repo": str(repo.resolve()), "label": "current", "seat": str(seat),
            "dispatch_id": "adopt-interrupted-live-lock", "pid": owner[1],
            "start_token": owner[2], "ownership": owner[3],
        },
    )
    keepalive = goalflight_worktree_gc._drop_occupancy_registration_before_removal(
        repo, occupancy_lock, deadline=None
    )
    if keepalive is not None:
        os.close(keepalive)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(tmp_path))],
    )
    recovered = goalflight_worktree_gc._restore_interrupted_retirements(repo)
    assert any("lock identity differs from intent" in item for item in recovered)
    common = goalflight_worktree_pool._git_common_dir(repo)
    registry = goalflight_worktree_pool._read_lock_registry(common)
    assert not goalflight_worktree_pool._occupancy_registry_keys(registry, occupancy_lock)


def test_adopt_for_retains_terminal_attempt_with_unknown_worker_identity(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-unknown-worker", "current")
    _retirement_journal(repo, "current", active=True)
    journal_path = goalflight_journal.resolve_journal_path(repo)
    with sqlite3.connect(journal_path) as connection:
        connection.execute(
            "UPDATE dispatch_attempts SET worker_instance_json=? WHERE dispatch_id=?",
            (json.dumps({"pid": 2**30}), "adopt-unknown-worker"),
        )
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["decision"] == "retain"
    assert "unknown worker identity" in entry["reason"]
    assert seat.exists()


def test_adopt_for_refuses_dead_controller_lease(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, "adopt-dead-controller", "current")
    _retirement_journal(
        repo, "current", active=True,
        principal={"pid": 2**30, "start_token": "dead-controller-generation"},
    )
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--adopt-for", "current", "--json"]
    )
    assert result == 1
    assert "sole live ACTIVE controller" in capsys.readouterr().err
    assert seat.exists()


def test_adopt_for_retains_nonterminal_attempt_with_dead_worker(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-nonterminal", "current")
    journal_path = goalflight_journal.resolve_journal_path(repo)
    with sqlite3.connect(journal_path) as connection:
        connection.execute(
            "UPDATE dispatch_attempts SET lifecycle_state=?, terminal_transition_id=NULL, "
            "terminal_state=NULL, terminal_outcome_json=NULL, terminal_at=NULL WHERE dispatch_id=?",
            (goalflight_journal.ATTEMPT_RUNNING, "adopt-nonterminal"),
        )
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    assert _entry(json.loads(capsys.readouterr().out), seat)["decision"] == "retain"
    assert seat.exists()


def test_owner_unknown_verdict_does_not_override_unknown() -> None:
    assert not goalflight_worktree_gc._owner_unknown_verdict(
        {"verdict": goalflight_worktree_gc.UNKNOWN, "reason": "identity_unknown"}
    )


def test_adoption_accepts_branch_owner_alias_only_when_each_owner_is_proven_dead(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation",
        "exited-test-worker",
    )
    seat = _unknown_owner_adoption_seat(repo, "resume-child", "current")
    assert _git(seat, "branch", "-m", "worktree/original") is None
    _write_ledger(
        "resume-child", "complete", None,
        project_root=str(repo), parent_dispatch_id="original",
    )
    _write_ledger(
        "original", "complete", seat,
        project_root=str(repo), terminal_state="complete",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
        controller_label="current",
    )
    authority, _lease = _retirement_journal(repo, "current", active=True)
    attempt = authority.prepare_attempt("original", owner_controller_label="current")
    assert attempt.committed
    started = authority.start_attempt(attempt.value.attempt_id, attempt.value.launch_token)
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id, attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "exited-test-worker"},
    )
    assert running.committed
    assert authority.commit_terminal(attempt.value.attempt_id, terminal_state="complete").committed

    owner, reason = goalflight_worktree_gc._adoption_unknown_owner(
        repo,
        str(seat),
        "current",
        goalflight_worktree_gc.ledger_index_for_dir(
            goalflight_ledger.runs_dir(create=False)
        ),
    )
    assert owner is not None, reason
    assert owner[0] == "resume-child"


def test_adopt_for_removes_terminal_resume_lineage_seat(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation",
        "resume-lineage-worker",
    )
    seat = _unknown_owner_adoption_seat(repo, "resume-child", "current")
    assert _git(seat, "branch", "-m", "worktree/resume-root") is None
    _age_adoption_seat(seat)
    _write_ledger(
        "resume-child", "complete", seat, project_root=str(repo),
        parent_dispatch_id="resume-root",
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )
    _write_ledger(
        "resume-root", "complete", seat, project_root=str(repo),
        terminal_state="complete", worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "resume-lineage-worker"},
        controller_label="current",
        ended_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)).isoformat(),
    )
    authority, _lease = _retirement_journal(repo, "current", active=True)
    attempt = authority.prepare_attempt("resume-root", owner_controller_label="current")
    assert attempt.committed
    started = authority.start_attempt(attempt.value.attempt_id, attempt.value.launch_token)
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id, attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "resume-lineage-worker"},
    )
    assert running.committed
    assert authority.commit_terminal(
        attempt.value.attempt_id, terminal_state="complete"
    ).committed

    records = [
        record for record in goalflight_worktree_gc.read_ledger_records(
            goalflight_ledger.runs_dir(create=False)
        )[0]
        if goalflight_worktree_gc._record_cwd_matches(record, str(seat))
    ]
    assert {record["dispatch_id"] for record in records} == {"resume-root", "resume-child"}
    records_by_id = {record["dispatch_id"]: record for record in records}
    root_then_child = goalflight_worktree_gc.LedgerIndex(
        [records_by_id["resume-root"], records_by_id["resume-child"]], []
    )
    child_then_root = goalflight_worktree_gc.LedgerIndex(
        [records_by_id["resume-child"], records_by_id["resume-root"]], []
    )
    owner_root_child, reason = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current", root_then_child,
        process_cwd_census=_clear_cwd_census, open_file_census=lambda _path: False,
    )
    assert owner_root_child is not None, reason
    owner_child_root, reason = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current", child_then_root,
        process_cwd_census=_clear_cwd_census, open_file_census=lambda _path: False,
    )
    assert owner_child_root is not None, reason
    assert owner_root_child[3]["ledger_owners"] == owner_child_root[3]["ledger_owners"]
    changed_owner_evidence = json.loads(json.dumps(owner_child_root[3]))
    changed_owner_evidence["ledger_owners"][0]["states"].append("changed")
    assert owner_root_child[3] != changed_owner_evidence

    dry_result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert dry_result == 0
    dry_entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert dry_entry["decision"] == "remove", (
        dry_entry.get("reason"), dry_entry.get("conditions")
    )

    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["outcome"] == "removed"
    assert not seat.exists()


def test_adoption_rejects_live_branch_owner_even_when_lock_owner_is_dead(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "resume-child-live", "current")
    assert _git(seat, "branch", "-m", "worktree/original-live") is None
    _write_ledger(
        "original-live", "running", seat, project_root=str(repo),
        worker_pid=os.getpid(),
        worker_identity={"pid": os.getpid(), "start_token": str(
            goalflight_compat.process_start_identity(os.getpid())["start_token"]
        )},
        controller_label="current",
    )
    _retirement_journal(repo, "current", active=True)
    owner, reason = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
    )
    assert owner is None
    assert "live or unknown" in str(reason)


def test_adoption_accepts_different_candidate_ledger_owner_only_when_dead(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _dead_synthetic_owner_identities(
        monkeypatch, "old-process-generation", "adoption-dead-generation",
        "exited-candidate-worker",
    )
    seat = _unknown_owner_adoption_seat(repo, "resume-child-ledger", "current")
    _write_ledger(
        "candidate-ledger-owner", "complete", seat,
        project_root=str(repo), terminal_state="complete", worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-candidate-worker"},
        controller_label="current",
    )
    authority, _lease = _retirement_journal(repo, "current", active=True)
    attempt = authority.prepare_attempt(
        "candidate-ledger-owner", owner_controller_label="current"
    )
    assert attempt.committed
    started = authority.start_attempt(attempt.value.attempt_id, attempt.value.launch_token)
    assert started.committed
    running = authority.mark_attempt_running(
        attempt.value.attempt_id, attempt.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 2**30, "start_token": "exited-candidate-worker"},
    )
    assert running.committed
    assert authority.commit_terminal(attempt.value.attempt_id, terminal_state="complete").committed
    owner, reason = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
    )
    assert owner is not None, reason
    assert owner[0] == "resume-child-ledger"


def test_adopt_for_rereads_journal_after_final_process_census(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-census-journal-race", "current")
    _retirement_journal(repo, "current", active=True)
    changed = False

    def activate_worker_after_census(boundary: str) -> None:
        nonlocal changed
        if boundary == "after_census" and not changed:
            changed = True
            with sqlite3.connect(goalflight_journal.resolve_journal_path(repo)) as connection:
                connection.execute(
                    "UPDATE dispatch_attempts SET lifecycle_state=?, terminal_transition_id=NULL, "
                    "terminal_state=NULL, terminal_outcome_json=NULL, terminal_at=NULL WHERE dispatch_id=?",
                    (goalflight_journal.ATTEMPT_RUNNING, "adopt-census-journal-race"),
                )

    real_gate = goalflight_worktree_gc._final_removal_gate

    def gate(*args, **kwargs):
        kwargs["phase_boundary"] = activate_worker_after_census
        return real_gate(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_final_removal_gate", gate)
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert changed and entry["outcome"] == "retained"
    assert seat.exists()


@pytest.mark.parametrize(
    "boundary",
    [
        "after_census", "after_repo_guard", "after_project_root",
        "between_phase_b_and_c",
    ],
)
def test_final_gate_rechecks_evidence_at_phase_boundaries(
    boundary: str, tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = f"adopt-phase-a-{boundary.replace('_', '-')}"
    seat = _unknown_owner_adoption_seat(repo, dispatch_id, "current")
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "adoption-dead-generation", "old-process-generation"
    )
    controller_identity = goalflight_compat.process_start_identity(os.getpid())
    assert controller_identity is not None
    real_identity_matches = goalflight_compat.process_identity_matches
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: True
        if pid == os.getpid() and token == str(controller_identity["start_token"])
        else real_identity_matches(pid, token),
    )
    owner = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
        open_file_census=lambda _path: False,
    )[0]
    assert owner is not None
    held_lock, lock_error = goalflight_worktree_gc._acquire_pool_action_lock(repo, str(seat))
    assert held_lock is not None, lock_error
    changed = False
    removed = False
    attestation = {
        "kind": "adopted", "label": "current", "dispatch_id": dispatch_id,
        "ownership": owner[3],
    }

    def inject(name: str) -> None:
        nonlocal changed
        if name != boundary:
            return
        changed = True
        if boundary in {"after_census", "after_repo_guard", "after_project_root"}:
            with sqlite3.connect(goalflight_journal.resolve_journal_path(repo)) as connection:
                connection.execute(
                    "UPDATE dispatch_attempts SET lifecycle_state=?, terminal_transition_id=NULL, "
                    "terminal_state=NULL, terminal_outcome_json=NULL, terminal_at=NULL "
                    "WHERE dispatch_id=?",
                    (goalflight_journal.ATTEMPT_RUNNING, dispatch_id),
                )
        elif boundary == "between_phase_b_and_c":
            attestation["ownership"]["lock_start_token"] = "changed-after-phase-b"

    try:
        ok, _reason, removed, _detail = goalflight_worktree_gc._final_removal_gate(
            repo, str(seat), ["worktree", "remove", str(seat)],
            attestation,
            held_lock=held_lock,
            deadline=time.monotonic() + 60,
            idle_path=str(seat),
            owner_path=str(seat),
            process_cwd_census=_clear_cwd_census,
            open_file_census=lambda _path: False,
            remove_callback=lambda: pytest.fail("a changed owner snapshot must retain the seat"),
            phase_boundary=inject,
        )
    finally:
        held_lock.close()
    assert changed and not ok and not removed
    assert seat.exists()


def test_final_gate_fences_journal_mutation_between_owner_read_and_remove(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "adopt-final-owner-fence"
    seat = _unknown_owner_adoption_seat(repo, dispatch_id, "current")
    _retirement_journal(repo, "current", active=True)
    _dead_synthetic_owner_identities(
        monkeypatch, "adoption-dead-generation", "old-process-generation"
    )
    owner = goalflight_worktree_gc._adoption_unknown_owner(
        repo, str(seat), "current",
        goalflight_worktree_gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False)),
        process_cwd_census=_clear_cwd_census,
        open_file_census=lambda _path: False,
    )[0]
    assert owner is not None
    held_lock, lock_error = goalflight_worktree_gc._acquire_pool_action_lock(repo, str(seat))
    assert held_lock is not None, lock_error
    write_blocked: list[bool] = []

    def boundary_mutation(name: str) -> None:
        if name != "after_journal_reservation":
            return
        connection = sqlite3.connect(
            goalflight_journal.resolve_journal_path(repo), timeout=0.01
        )
        try:
            connection.execute("BEGIN IMMEDIATE")
            write_blocked.append(False)
        except sqlite3.OperationalError:
            write_blocked.append(True)
        finally:
            connection.close()

    def try_mutate_during_remove():
        connection = sqlite3.connect(
            goalflight_journal.resolve_journal_path(repo), timeout=0.01
        )
        try:
            connection.execute("BEGIN IMMEDIATE")
            write_blocked.append(False)
        except sqlite3.OperationalError:
            write_blocked.append(True)
        finally:
            connection.close()
        return True, "removed"

    try:
        ok, _reason, removed, _detail = goalflight_worktree_gc._final_removal_gate(
            repo, str(seat), ["worktree", "remove", str(seat)],
            {"kind": "adopted", "label": "current", "dispatch_id": dispatch_id, "ownership": owner[3]},
            held_lock=held_lock,
            deadline=time.monotonic() + 60,
            idle_path=str(seat),
            owner_path=str(seat),
            process_cwd_census=_clear_cwd_census,
            open_file_census=lambda _path: False,
            remove_callback=try_mutate_during_remove,
            phase_boundary=boundary_mutation,
        )
    finally:
        held_lock.close()
    assert write_blocked == [True, True]
    assert ok and removed
    assert seat.exists()


def test_adopt_for_rereads_ledger_after_final_process_census(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-census-ledger-race", "current")
    _retirement_journal(repo, "current", active=True)
    changed = False

    def add_owner_after_census(boundary: str) -> None:
        nonlocal changed
        if boundary == "after_census" and not changed:
            changed = True
            identity = goalflight_compat.process_start_identity(os.getpid())
            assert identity is not None
            _write_ledger(
                "adopt-census-ledger-race", "running", seat,
                project_root=str(repo), worker_pid=os.getpid(),
                worker_identity={
                    "pid": os.getpid(), "start_token": str(identity["start_token"]),
                },
                controller_label="current",
            )

    real_gate = goalflight_worktree_gc._final_removal_gate

    def gate(*args, **kwargs):
        kwargs["phase_boundary"] = add_owner_after_census
        return real_gate(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_final_removal_gate", gate)
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert changed and entry["outcome"] == "retained"
    assert seat.exists()


def test_adoption_final_gate_follows_remove_guard_and_holds_seat_lock(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-final-order", "current")
    _dead_synthetic_owner_identities(
        monkeypatch, "adoption-dead-generation", "old-process-generation"
    )
    lock_path = goalflight_worktree_gc._occupancy_lock_path(repo, str(seat))
    events: list[str] = []
    real_guard = goalflight_worktree_pool.guard_worktree_mutation
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    real_rmtree = goalflight_worktree_gc.shutil.rmtree

    def guard(project, *args, **kwargs):
        result = real_guard(project, *args, **kwargs)
        if args[:2] == ("worktree", "remove"):
            events.append("guard")
        return result

    def census(*args, **kwargs):
        result = real_census(*args, **kwargs)
        events.append("census")
        return result

    def verify(path, **kwargs):
        result = real_verify(path, **kwargs)
        if Path(path).name.startswith(".retiring-"):
            events.append("verify")
        return result

    def rmtree(path, *args, **kwargs):
        candidate = Path(path)
        if candidate.name.startswith(".retiring-"):
            fd = os.open(lock_path, os.O_RDWR)
            try:
                import fcntl

                with pytest.raises(BlockingIOError):
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(fd)
            events.append("rmtree")
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "guard_worktree_mutation", guard)
    monkeypatch.setattr(goalflight_worktree_gc, "_adoption_seat_census_clear", census)
    monkeypatch.setattr(goalflight_worktree_gc, "_verify_quarantine_payload", verify)
    monkeypatch.setattr(goalflight_worktree_gc.shutil, "rmtree", rmtree)
    assert _adopt_main(repo, "current", monkeypatch, tmp_path) == 0
    assert "guard" in events
    guard_index = events.index("guard")
    assert guard_index < events.index("census", guard_index)
    assert events[-3:] == ["census", "verify", "rmtree"]
    assert not seat.exists()


def test_proven_dead_owner_needs_clear_census_for_missing_attempt() -> None:
    evidence = {
        "dispatch_id": "missing-attempt",
        "lock_dispatch_id": "missing-attempt",
        "journal_dispatch_id": "missing-attempt",
        "lock_identity_live": False,
        "journal_state": "missing",
        "worker_identity_live": False,
        "lock_label": None,
        "journal_label": "controller",
    }
    assert not goalflight_worktree_pool.proven_dead_owner(**evidence)
    assert goalflight_worktree_pool.proven_dead_owner(
        **evidence, journal_absent_with_clear_census=True
    )
    assert not goalflight_worktree_pool.proven_dead_owner(
        **{**evidence, "worker_identity_live": None},
        journal_absent_with_clear_census=True,
    )


def test_adopt_for_rechecks_attestation_after_classification(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_adoption_seat(repo, "adopt-race", "current")
    _retirement_journal(repo, "current", active=True)
    wal_keeper = _keep_journal_wal_open(repo)
    real_owner = goalflight_worktree_gc._adoption_unknown_owner
    calls = 0

    def change_sole_controller_before_final_check(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            _retirement_journal(repo, "other", active=True)
        return real_owner(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_adoption_unknown_owner", change_sole_controller_before_final_check)
    result = _adopt_main(repo, "current", monkeypatch, tmp_path)
    assert result == 0 and calls >= 2
    entry = _entry(json.loads(capsys.readouterr().out), seat)
    assert entry["outcome"] == "retained"
    assert "attestation recheck" in entry["reason"] or "owner records" in entry["reason"]
    assert seat.exists()
    wal_keeper.close()


@pytest.mark.parametrize(
    "change",
    [
        "new-owner", "head", "same-tree-reset", "ref-touch", "index-touch",
        "lock", "lock-identity", "controller-generation", "owner-evidence",
    ],
)
def test_adopt_for_apply_rechecks_seat_state_races(
    change: str, tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    seat = _unknown_owner_adoption_seat(repo, f"adopt-race-{change}", "current")
    _retirement_journal(repo, "current", active=True)
    real_action_lock = goalflight_worktree_gc._acquire_pool_action_lock
    changed = False

    def mutate_before_final_check(*args, **kwargs):
        nonlocal changed
        if not changed:
            changed = True
            if change == "new-owner":
                identity = goalflight_compat.process_start_identity(os.getpid())
                assert identity is not None
                _write_ledger(
                    f"new-owner-{change}", "running", seat, project_root=str(repo),
                    worker_pid=os.getpid(), worker_identity={
                        "pid": os.getpid(), "start_token": str(identity["start_token"]),
                    }, controller_label="current",
                )
            elif change == "owner-evidence":
                record_path = goalflight_ledger.record_path(f"adopt-race-{change}")
                record = json.loads(record_path.read_text(encoding="utf-8"))
                record["terminal_state"] = "failed"
                record_path.write_text(json.dumps(record), encoding="utf-8")
            elif change == "head":
                _git(seat, "commit", "--allow-empty", "-qm", "advance HEAD")
            elif change == "same-tree-reset":
                initial_head = goalflight_worktree_pool._git(seat, "rev-parse", "HEAD")
                _git(repo, "update-ref", f"refs/goalflight/keep/{seat.name}-ancestor", initial_head)
                _git(seat, "commit", "--allow-empty", "-qm", "temporary descendant")
                _git(seat, "reset", "--hard", initial_head)
            elif change == "ref-touch":
                ref = goalflight_worktree_pool._git(seat, "symbolic-ref", "-q", "HEAD")
                ref_path = Path(goalflight_worktree_pool._git(seat, "rev-parse", "--git-path", ref))
                if not ref_path.is_absolute():
                    ref_path = seat / ref_path
                os.utime(ref_path, None)
            elif change == "index-touch":
                index = Path(goalflight_worktree_pool._git(seat, "rev-parse", "--git-path", "index"))
                if not index.is_absolute():
                    index = seat / index
                os.utime(index, None)
            elif change == "controller-generation":
                authority = goalflight_journal.Journal(repo)
                active = next(
                    row for row in authority.lease_records(include_ended=True)
                    if row.get("label") == "current" and row.get("state") == goalflight_journal.LEASE_ACTIVE
                )
                assert authority.release_lease("current", nonce=str(active["nonce"])).committed
                identity = goalflight_compat.process_start_identity(os.getpid())
                assert identity is not None
                claim = authority.claim_or_renew_lease(
                    "current", principal={"pid": os.getpid(), "start_token": str(identity["start_token"])}
                )
                assert claim.committed
            else:
                lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
                metadata = json.loads(lock_path.read_text(encoding="utf-8"))
                if change == "lock-identity":
                    metadata["start_token"] = "replacement-dead-generation"
                    lock_path.write_text(json.dumps(metadata), encoding="utf-8")
                else:
                    replacement = lock_path.with_suffix(".replacement")
                    replacement.write_text(json.dumps(metadata), encoding="utf-8")
                    os.replace(replacement, lock_path)
        return real_action_lock(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_acquire_pool_action_lock", mutate_before_final_check)
    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--adopt-for", "current", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    report = json.loads(capsys.readouterr().out)
    assert _entry(report, seat).get("outcome", _entry(report, seat)["decision"]) in {
        "retain", "retained",
    }
    assert seat.exists()


def test_retire_project_refuses_active_controller_lease(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-active", "dead-controller")
    authority, _lease = _retirement_journal(repo, "dead-controller", active=True)
    result = goalflight_worktree_gc.main([str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"])
    assert result == 1
    assert "ACTIVE lease" in capsys.readouterr().err
    assert seat.exists()


@pytest.mark.parametrize("requested_label", ["typo-controller", "no-history-controller"])
def test_retire_project_refuses_label_without_history(
    requested_label: str,
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-no-history", "real-controller")
    _retirement_journal(repo, "real-controller")
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", requested_label]
    )
    assert result == 1
    assert "no lease history" in capsys.readouterr().err
    assert seat.exists()


def test_retire_project_refuses_live_historical_listener(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-live-listener", "dead-controller")
    _retirement_journal_with_live_listener(repo, "dead-controller")
    _retirement_no_supervisor_process(monkeypatch)
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
    )
    assert result == 1
    assert "listener" in capsys.readouterr().err
    assert seat.exists()


def test_retire_project_refuses_unreadable_journal(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _unknown_owner_retirement_seat(repo, "retire-unreadable-journal", "dead-controller")
    _retirement_journal(repo, "dead-controller")
    goalflight_journal.resolve_journal_path(repo).write_bytes(b"not a sqlite journal")
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
    )
    assert result == 1
    assert "journal could not be verified" in capsys.readouterr().err


def test_retire_project_refuses_live_supervisor_slot(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-live-supervisor", "dead-controller")
    authority, lease = _retirement_journal(repo, "dead-controller", active=True)
    registration = goalflight_wake.register_supervisor_waiter(
        repo, controller_label="dead-controller", generation_key=lease.nonce
    )
    try:
        assert authority.release_lease("dead-controller", nonce=lease.nonce).committed
        result = goalflight_worktree_gc.main(
            [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
        )
        assert result == 1
        assert "supervisor slot" in capsys.readouterr().err
        assert seat.exists()
    finally:
        registration.close()


def test_retire_project_refuses_null_historical_lease_identity(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-null-lease-identity", "dead-controller")
    authority, _lease = _retirement_journal(repo, "dead-controller")
    with sqlite3.connect(goalflight_journal.resolve_journal_path(repo)) as connection:
        connection.execute(
            "UPDATE controller_leases SET pid=NULL, start_token=NULL WHERE label=?",
            ("dead-controller",),
        )
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
    )
    assert result == 1
    assert "supervisor is live or its identity is unknown" in capsys.readouterr().err
    assert seat.exists()


def test_retire_project_refuses_indeterminate_process_identity(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-none-process-probe", "dead-controller")
    _retirement_journal(repo, "dead-controller")
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda _pid, _token: None)
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
    )
    assert result == 1
    assert "identity is unknown" in capsys.readouterr().err
    assert seat.exists()


def test_retire_project_resolves_coverage_from_noncanonical_worktree(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-noncanonical", "dead-controller")
    _retirement_journal_with_live_listener(repo, "dead-controller")
    secondary = tmp_path / "secondary-checkout"
    _git(repo, "worktree", "add", "-q", "-b", "gc-noncanonical", str(secondary))
    _retirement_no_supervisor_process(monkeypatch)
    result = goalflight_worktree_gc.main(
        [str(secondary), "--apply", "--retire-project", "--dead-controller", "dead-controller"]
    )
    assert result == 1
    assert "listener or supervisor coverage" in capsys.readouterr().err
    assert seat.exists()


def test_retire_project_retains_seat_with_live_cwd(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-live-cwd", "dead-controller")
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda _snapshot, _path: True)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, lambda: [(12345, str(seat))])
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "retain"
    assert "cwd census" in entry["reason"]
    assert seat.exists()


def test_retirement_refuses_branch_owner_that_differs_from_lock(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "retire-branch-owner"
    seat = _unknown_owner_retirement_seat(repo, dispatch_id, "dead-controller")
    _retirement_journal(repo, "dead-controller")
    _git(seat, "branch", "-m", "worktree/different-owner")
    ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )

    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", ledger_index
    ) is None


def test_retire_project_uses_durable_lock_and_journal_when_ledger_row_expired(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(
        repo, "retire-expired-ledger-row", "dead-controller"
    )
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=2**30, start_token="old-process-generation")
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    goalflight_ledger.record_path("retire-expired-ledger-row").unlink()
    _write_ledger(
        "unrelated-terminal-row",
        "complete",
        None,
        project_root=str(tmp_path / "other-project"),
    )
    ledger_index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_lock_identity_liveness",
        lambda _metadata: False,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_state",
        lambda _repo, _dispatch_id: goalflight_journal.ATTEMPT_TERMINAL,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_evidence",
        lambda _repo, _dispatch_id, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL,
            "dead-controller",
            False,
        ),
    )

    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", ledger_index
    ) == "retire-expired-ledger-row"

    resumed = {
        "dispatch_id": "pathless-resume",
        "state": "running",
        "project_root": str(repo),
        "worker_pid": 23456,
        "worker_identity": {"start_token": "resume-test-generation"},
    }
    for live, expected in ((None, None), (False, "retire-expired-ledger-row")):
        monkeypatch.setattr(
            goalflight_compat, "process_identity_matches", lambda _pid, _token: live,
        )
        index = goalflight_worktree_gc.LedgerIndex([*ledger_index.records, resumed], [])
        assert goalflight_worktree_gc._retirement_unknown_owners(
            repo, str(seat), "dead-controller", index
        ) == expected

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_evidence",
        lambda _repo, _dispatch_id, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL,
            "dead-controller",
            None,
        ),
    )
    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", ledger_index
    ) is None
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_state",
        lambda _repo, _dispatch_id: "unreadable",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_evidence",
        lambda _repo, _dispatch_id, **_kwargs: ("unreadable", None, None),
    )
    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", ledger_index
    ) is None
    assert seat.exists()


def test_expired_ledger_holder_uses_terminal_journal_and_dead_lock_identity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dispatch_id = "expired-ledger-normal-gc"
    monkeypatch.setattr(goalflight_ledger, "read_record", lambda _dispatch: None)
    monkeypatch.setattr(
        goalflight_dispatch_paths,
        "dispatch_base_dir",
        lambda: tmp_path / "dispatch",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_state",
        lambda _repo, _dispatch: goalflight_journal.ATTEMPT_TERMINAL,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_evidence",
        lambda _repo, _dispatch, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL,
            "dead-controller",
            False,
        ),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_identity_liveness", lambda _metadata: False
    )
    metadata = {
        "dispatch_id": dispatch_id,
        "controller_label": "dead-controller",
        "pid": 2**30,
        "start_token": "old-process-generation",
    }

    record, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=tmp_path,
        lock_metadata=metadata,
    )

    assert record["_holder_source"] == "journal"
    assert record["controller_label"] == "dead-controller"
    assert record["journal_state"] == goalflight_journal.ATTEMPT_TERMINAL
    assert live is False
    assert goalflight_worktree_pool._holder_validation_reason(
        tmp_path / "seat", record, live, process_cwd_census=_clear_cwd_census
    ) is None


def test_expired_ledger_holder_uses_project_journal_owner_for_null_label_lock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dispatch_id = "expired-ledger-null-label"
    monkeypatch.setattr(goalflight_ledger, "read_record", lambda _dispatch: None)
    monkeypatch.setattr(
        goalflight_dispatch_paths,
        "dispatch_base_dir",
        lambda: tmp_path / "dispatch",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_state",
        lambda _repo, _dispatch: goalflight_journal.ATTEMPT_TERMINAL,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_bounded_journal_attempt_evidence",
        lambda _repo, _dispatch, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL,
            "dead-controller",
            False,
        ),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_identity_liveness", lambda _metadata: False
    )

    record, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=tmp_path,
        lock_metadata={
            "dispatch_id": dispatch_id,
            "controller_label": None,
            "pid": 2**30,
            "start_token": "old-process-generation",
        },
    )

    assert record["controller_label"] == "dead-controller"
    assert record["journal_state"] == goalflight_journal.ATTEMPT_TERMINAL
    assert live is False


@pytest.mark.parametrize("evidence_case", ["missing", "label_conflict", "running", "unreadable"])
def test_dead_pool_lock_without_terminal_project_journal_proof_is_retained(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    evidence_case: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = f"gc-unproven-{evidence_case}"
    seat = _add_pool_seat(repo, dispatch_id)
    goalflight_ledger.record_path(dispatch_id).unlink()

    label = "journal-owner"
    authority, _lease = _retirement_journal(repo, label)
    if evidence_case != "missing":
        attempt = authority.prepare_attempt(
            dispatch_id, owner_controller_label=label
        )
        assert attempt.committed
        if evidence_case == "running":
            started = authority.start_attempt(
                attempt.value.attempt_id, attempt.value.launch_token
            )
            assert started.committed
            running = authority.mark_attempt_running(
                attempt.value.attempt_id,
                attempt.value.launch_token,
                launch_epoch=started.value.launch_epoch,
                worker_instance={"pid": 2**30},
            )
            assert running.committed
        elif evidence_case == "unreadable":
            goalflight_journal.resolve_journal_path(repo).write_bytes(b"not a journal")

    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(
            pid=2**30,
            start_token="old-process-generation",
            controller_label=("lock-owner" if evidence_case == "label_conflict" else label),
        )
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")

    record, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=repo,
        lock_metadata=metadata,
    )
    assert live is None, (evidence_case, record, live)
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool._validate_holder(
            seat,
            dispatch_id,
            project_root=repo,
            lock_metadata=metadata,
            process_cwd_census=_clear_cwd_census,
        )


def test_retirement_keeps_ledger_owner_when_lock_identity_is_unknown(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(
        repo, "retire-ledger-unknown-lock-identity", "dead-controller"
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_lock_identity_liveness",
        lambda _metadata: None,
    )
    index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )

    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", index
    ) is None


def test_retire_project_pins_clean_unknown_owner_before_removal(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-clean", "dead-controller")
    head = subprocess.run(["git", "-C", str(seat), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    assert not seat.exists()
    ref = f"refs/keep/{repo.name}-retire/worktrees/{seat.name}"
    assert goalflight_worktree_pool._git(repo, "rev-parse", f"{ref}^{{commit}}") == head
    captured = capsys.readouterr()
    assert json.loads(captured.out)["mode"] == "apply"
    assert f"head_keep_ref={ref}" in captured.err


def test_gc_unmarked_hollow_seat_checks_only_its_filesystem_payload(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-unmarked-hollow")
    (seat / "a.txt").unlink()
    (seat / ".git").unlink()
    for name in (
        "CLAUDE.md",
        "QUICK_START.md",
        f".{goalflight_worktree_pool.OCCUPANCY_LOCK_NAME}",
    ):
        (seat / name).write_text("expected hollow-seat file\n", encoding="utf-8")
    payload = seat / "untracked-work.txt"
    payload.write_text("retain this work\n", encoding="utf-8")
    parent_status = subprocess.run(
        ["git", "-C", str(repo), "status", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert parent_status.stdout == ""

    seat_git_commands: list[tuple[str, ...]] = []
    real_run = goalflight_subprocess.run_with_deadline

    def record_seat_git(command, *args, **kwargs):
        argv = [str(part) for part in command]
        if (
            len(argv) >= 4
            and argv[:2] == ["git", "-C"]
            and os.path.realpath(argv[2]) == os.path.realpath(seat)
        ):
            git_args = tuple(argv[3:])
            seat_git_commands.append(git_args)
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", record_seat_git)

    def run_gc() -> int:
        return goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"],
            _process_cwd_census=_clear_cwd_census,
            _fresh_process_cwd_census=_clear_cwd_census,
        )

    result = run_gc()
    assert result == 0
    report = json.JSONDecoder().raw_decode(capsys.readouterr().out)[0]
    entry = _entry(report, seat)
    assert entry["hollow_seat"] is True
    assert entry["decision"] == "retain", entry
    assert entry["outcome"] == "retained", entry
    assert str(payload) in entry["reason"], entry
    assert payload.read_text(encoding="utf-8") == "retain this work\n"

    payload.unlink()
    result = run_gc()
    assert result == 0
    report = json.JSONDecoder().raw_decode(capsys.readouterr().out)[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "removed", entry
    assert not seat.exists()
    assert not seat_git_commands


def test_retire_project_quarantines_tracked_and_untracked_changes(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-dirty", "dead-controller")
    (seat / "a.txt").write_text("tracked dirty\n")
    (seat / "new.txt").write_text("untracked dirty\n")
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    report = json.JSONDecoder().raw_decode(capsys.readouterr().out)[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "retain", entry
    assert "worktree has uncommitted or untracked files" in entry["reason"]
    assert (seat / "a.txt").read_text() == "tracked dirty\n"
    assert (seat / "new.txt").read_text() == "untracked dirty\n"


def test_retire_project_retains_when_second_owner_is_live(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-multiple-owners", "dead-controller")
    live_identity = goalflight_compat.process_start_identity(os.getpid())
    assert live_identity is not None
    _write_ledger(
        "second-live-owner", "running", seat, project_root=str(repo),
        worker_pid=os.getpid(),
        worker_identity={"pid": os.getpid(), "start_token": str(live_identity["start_token"])},
        controller_label="other-controller",
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "retain"
    assert "another, live" in entry["reason"] or "identity_unknown" in entry["reason"]
    assert seat.exists()


def test_gc_empty_preboot_pool_lock_is_reclaimable_only_with_clear_evidence(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-empty-preboot")
    (goalflight_ledger.runs_dir(create=False) / f"{goalflight_compat.safe_dispatch_filename('gc-empty-preboot')}.json").unlink()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text("", encoding="utf-8")
    os.utime(lock_path, (900, 900))
    _write_ledger("unrelated-terminal", "complete", None, started_at="1970-01-01T00:00:01Z")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.YES, result


def test_gc_empty_postboot_pool_lock_stays_unknown(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-empty-postboot")
    (goalflight_ledger.runs_dir(create=False) / f"{goalflight_compat.safe_dispatch_filename('gc-empty-postboot')}.json").unlink()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text("", encoding="utf-8")
    os.utime(lock_path, (1100, 1100))
    _write_ledger("unrelated-terminal", "complete", None, started_at="1970-01-01T00:00:01Z")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.UNKNOWN, result


def test_gc_empty_old_pool_lock_stays_unknown_without_kernel_boot_time(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-empty-unknown-boot")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text("", encoding="utf-8")
    os.utime(lock_path, (900, 900))
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: None)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.UNKNOWN, result


def test_gc_live_lock_identity_is_not_overridden_by_boot_time(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-live-old-token")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text(
        json.dumps({
            "dispatch_id": "live-old-token",
            "pid": 4242,
            "start_token": "darwin:900:0",
            "acquired_at": "1970-01-01T00:00:01Z",
        }) + "\n",
        encoding="utf-8",
    )
    os.utime(lock_path, (900, 900))
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: pid == 4242 and token == "darwin:900:0",
    )
    monkeypatch.setattr(
        goalflight_compat,
        "timestamp_predates_current_boot",
        lambda *_args: pytest.fail("boot comparison used for a process identity"),
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.NO, result
    assert "identity_live" in result["reason"]


def test_gc_nonempty_tokenless_old_pool_lock_stays_retained(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-stale-lock-metadata")
    (goalflight_ledger.runs_dir(create=False) / f"{goalflight_compat.safe_dispatch_filename('gc-stale-lock-metadata')}.json").unlink()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.pop("pid", None)
        metadata.pop("start_token", None)
        metadata["acquired_at"] = "1970-01-01T00:00:01Z"
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file)
        lock_file.write("\n")
        lock_file.flush()
    os.utime(lock_path, (900, 900))
    _write_ledger("unrelated-terminal", "complete", None, started_at="1970-01-01T00:00:01Z")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] != goalflight_worktree_gc.YES, result


def test_gc_dead_identity_with_missing_dispatch_record_is_reclaimable(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "gc-dead-identity-missing-record"
    seat = _add_pool_seat(repo, dispatch_id)
    goalflight_ledger.record_path(dispatch_id).unlink()
    _write_ledger("unrelated-terminal", "complete", None)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_identity_liveness", lambda _metadata: False
    )
    monkeypatch.setattr(
        goalflight_compat,
        "timestamp_predates_current_boot",
        lambda *_args: pytest.fail("boot comparison used for an identity-bearing lock"),
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.YES, result


def test_gc_identity_probe_error_with_missing_record_stays_unknown(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "gc-unknown-identity-missing-record"
    seat = _add_pool_seat(repo, dispatch_id)
    goalflight_ledger.record_path(dispatch_id).unlink()
    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_identity_liveness", lambda _metadata: None
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.UNKNOWN, result


def test_gc_dead_identity_rechecks_live_ledger_row_before_reclaim(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "gc-dead-identity-new-live-row"
    seat = _add_pool_seat(repo, dispatch_id)
    goalflight_ledger.record_path(dispatch_id).unlink()
    _write_ledger("unrelated-terminal", "complete", None)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_lock_identity_liveness", lambda _metadata: False
    )
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    # Model a row published after the sweep snapshot: the fresh read in the
    # proof must still block reclaim when it names this dispatch as active.
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    _write_ledger(dispatch_id, "running", None)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir, ledger_index=index,
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.NO, result


def test_gc_empty_preboot_lock_rejects_postboot_ledger_owner(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-empty-ledger-owner")
    (goalflight_ledger.runs_dir(create=False) / f"{goalflight_compat.safe_dispatch_filename('gc-empty-ledger-owner')}.json").unlink()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text("", encoding="utf-8")
    os.utime(lock_path, (900, 900))
    _write_ledger("postboot-seat-owner", "running", seat,
                  project_root=str(repo), started_at="1970-01-01T00:18:21Z")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    result = goalflight_worktree_gc.check_pool_unlocked(
        repo, str(seat), ledger_dir=ledger_dir,
        ledger_index=goalflight_worktree_gc.ledger_index_for_dir(ledger_dir),
        process_cwd_census=lambda: [], open_file_census=lambda _path: False,
    )

    assert result["verdict"] == goalflight_worktree_gc.NO, result
    assert "post-boot live ledger row" in result["reason"]


def test_gc_dirty_preboot_empty_lock_still_fails_cleanliness(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _add_pool_seat(repo, "gc-empty-preboot-dirty")
    _merge_into_main(repo, "worktree/gc-empty-preboot-dirty")
    (goalflight_ledger.runs_dir(create=False) / f"{goalflight_compat.safe_dispatch_filename('gc-empty-preboot-dirty')}.json").unlink()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_path.write_text("", encoding="utf-8")
    os.utime(lock_path, (900, 900))
    (seat / "a.txt").write_text("dirty\n", encoding="utf-8")
    _write_ledger("unrelated-terminal", "complete", None, started_at="1970-01-01T00:00:01Z")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)

    entry = goalflight_worktree_gc.classify(
        repo,
        {"path": str(seat), "branch": "worktree/gc-empty-preboot-dirty", "detached": False},
        into="main", ledger_dir=ledger_dir,
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=current_checkout, current_error=current_error,
        ledger_index=index, process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
    )

    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["clean"]["verdict"] == goalflight_worktree_gc.NO


def test_retire_project_rechecks_new_ledger_blocker_with_reclaimable_pool_lock(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-new-ledger-owner", "dead-controller")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_lock_identity_liveness",
        lambda _metadata: False,
    )
    real_index = goalflight_worktree_gc.ledger_index_for_dir
    real_unowned = goalflight_worktree_gc.check_pool_unlocked
    real_classify = goalflight_worktree_gc.classify
    final_index = None
    inserted = False

    def discover_live_owner(*args, **kwargs):
        nonlocal final_index, inserted
        if Path(str(args[1]["path"])).resolve() == seat.resolve() and kwargs.get("pool_lock") is not None and not inserted:
            identity = goalflight_compat.process_start_identity(os.getpid())
            assert identity is not None
            _write_ledger(
                "new-live-owner", "running", seat, project_root=str(repo),
                worker_pid=os.getpid(),
                worker_identity={"pid": os.getpid(), "start_token": str(identity["start_token"])},
                controller_label="other-controller",
            )
            inserted = True
            ledger_dir = kwargs["ledger_dir"]
            kwargs["ledger_index"] = real_index(ledger_dir, deadline=kwargs.get("deadline"))
            final_index = kwargs["ledger_index"]
        return real_classify(*args, **kwargs)

    def reclaim_pool_lock(project: Path, path: str, *, held_lock=None, **kwargs):
        if Path(path).resolve() == seat.resolve() and held_lock is not None:
            return goalflight_worktree_gc._condition(
                goalflight_worktree_gc.YES, "registered pool worktree lock owner is reclaimable"
            )
        return real_unowned(project, path, held_lock=held_lock, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "classify", discover_live_owner)
    monkeypatch.setattr(goalflight_worktree_gc, "check_pool_unlocked", reclaim_pool_lock)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "retain"
    assert "owner records include another, live, unexpired, or unreadable owner" in entry["reason"]
    assert inserted and final_index is not None
    assert goalflight_worktree_gc._retirement_unknown_owners(
        repo, str(seat), "dead-controller", final_index
    ) is None
    assert seat.exists()


def test_retire_project_retains_edit_after_quarantine(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-post-quarantine-edit", "dead-controller")
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    edited = False

    def edit_after_quarantine_census(path, **kwargs):
        nonlocal edited
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not edited:
            (Path(path) / "dirty.txt").write_text("later edit\n")
            edited = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc, "_adoption_seat_census_clear", edit_after_quarantine_census
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert edited
    assert entry["decision"] == "retain"
    assert "exact quarantine snapshot" in entry["reason"]
    assert seat.exists()
    assert goalflight_worktree_pool._registered_pool_seat_lock_info(
        str(seat), project_root=repo
    )[0] == goalflight_worktree_gc.YES


def test_retire_apply_quarantine_blocks_writes_through_old_path(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-payload-final-race", "dead-controller")
    original_path_available_after_move: list[bool] = []
    real_verify = goalflight_worktree_gc._verify_quarantine_payload

    def try_write_after_payload_check(path: Path, **kwargs):
        result = real_verify(path, **kwargs)
        if Path(path).name.startswith(".retiring-"):
            try:
                (seat / "late-write.txt").write_text("must remain reachable\n")
            except FileNotFoundError:
                original_path_available_after_move.append(False)
            else:
                original_path_available_after_move.append(True)
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_verify_quarantine_payload",
        try_write_after_payload_check,
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert original_path_available_after_move == [False]
    assert entry["outcome"] == "removed"
    assert not seat.exists()


def test_retire_apply_restores_quarantine_when_open_writer_is_detected(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-open-fd-quarantine", "dead-controller")
    writer_fd: int | None = None
    real_gate = goalflight_worktree_gc._final_removal_gate

    def open_writer_after_phase_a(*args, **kwargs):
        nonlocal writer_fd
        boundary = kwargs.get("phase_boundary")

        def inject(name: str) -> None:
            nonlocal writer_fd
            if name == "after_census":
                writer_fd = os.open(seat / "writer.txt", os.O_CREAT | os.O_RDWR, 0o600)
            if boundary is not None:
                boundary(name)

        kwargs["phase_boundary"] = inject
        return real_gate(*args, **kwargs)

    def open_file_census(_path: Path) -> bool:
        return writer_fd is not None

    monkeypatch.setattr(goalflight_worktree_gc, "_final_removal_gate", open_writer_after_phase_a)
    try:
        result = _retire_main(
            repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census,
            open_file_census,
        )
    finally:
        if writer_fd is not None:
            os.close(writer_fd)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "retained"
    assert "quarantined checkout is in use" in entry["reason"]
    assert seat.exists() and (seat / "writer.txt").exists()


def test_retire_project_rechecks_dirty_tree_after_pre_removal_census(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-final-tree-race", "dead-controller")
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    wrote = False

    def write_after_census(path: str, **kwargs):
        nonlocal wrote
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not wrote:
            (Path(path) / "after-census.txt").write_text("must be retained\n")
            wrote = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc, "_adoption_seat_census_clear", write_after_census
    )
    old_path_checked = False
    real_tree_snapshot = goalflight_worktree_gc._retirement_worktree_tree

    def prove_old_path_is_separate(path: Path, *, sparse_checkout_enabled: bool):
        nonlocal old_path_checked
        if path.name.startswith(".retiring-"):
            old_path_write = seat / "old-path-write.txt"
            with pytest.raises(FileNotFoundError):
                old_path_write.write_text("old path cannot reach moved content\n")
            assert not (path / "old-path-write.txt").exists()
            old_path_checked = True
        return real_tree_snapshot(path, sparse_checkout_enabled=sparse_checkout_enabled)

    monkeypatch.setattr(goalflight_worktree_gc, "_retirement_worktree_tree", prove_old_path_is_separate)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "retained"
    assert old_path_checked, (entry["decision"], entry.get("reason"), entry.get("error"))
    assert "exact quarantine snapshot" in entry["reason"]
    assert (seat / "after-census.txt").read_text() == "must be retained\n"
    assert seat.exists()
    assert goalflight_worktree_pool._registered_pool_seat_lock_info(
        str(seat), project_root=repo
    )[0] == goalflight_worktree_gc.YES


def test_retire_project_rechecks_ignored_payload_after_archive(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _git(repo, "config", "user.email", "gc@example.invalid")
    _git(repo, "config", "user.name", "GC Test")
    (repo / ".gitignore").write_text("*.cache\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore cache files")
    seat = _unknown_owner_retirement_seat(repo, "retire-ignored-race", "dead-controller")
    ignored = seat / "existing.cache"
    ignored.write_text("archived content\n")
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    edited = False

    def edit_ignored_after_quarantine_census(path: str, **kwargs):
        nonlocal edited
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not edited:
            (Path(path) / "existing.cache").write_text("new content after archive\n")
            edited = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_adoption_seat_census_clear",
        edit_ignored_after_quarantine_census,
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "retained"
    assert "ignored payload content differs" in entry["reason"]
    assert ignored.read_text() == "new content after archive\n"
    assert seat.exists()
    assert goalflight_worktree_pool._registered_pool_seat_lock_info(
        str(seat), project_root=repo
    )[0] == goalflight_worktree_gc.YES


@pytest.mark.parametrize(
    ("ignore_rule", "late_relative"),
    [("*.cache", "late.cache"), ("tracked/*.cache", "tracked/late.cache")],
)
def test_retire_project_retains_new_ignored_payload_after_archive(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    ignore_rule: str,
    late_relative: str,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _git(repo, "config", "user.email", "gc@example.invalid")
    _git(repo, "config", "user.name", "GC Test")
    (repo / ".gitignore").write_text(ignore_rule + "\n")
    if late_relative.startswith("tracked/"):
        (repo / "tracked").mkdir()
        (repo / "tracked" / "version.txt").write_text("tracked directory\n")
        _git(repo, "add", ".gitignore", "tracked/version.txt")
    else:
        _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore late cache files")
    seat = _unknown_owner_retirement_seat(
        repo, f"retire-late-ignored-{late_relative.replace('/', '-')}", "dead-controller"
    )
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    created = False

    def create_ignored_after_quarantine_census(path: str, **kwargs):
        nonlocal created
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not created:
            late_path = Path(path) / late_relative
            late_path.parent.mkdir(parents=True, exist_ok=True)
            late_path.write_text("must remain reachable\n")
            created = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_adoption_seat_census_clear",
        create_ignored_after_quarantine_census,
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert created
    assert entry["outcome"] == "retained"
    assert "ignored payload paths differ" in entry["reason"]
    assert (seat / late_relative).read_text() == "must remain reachable\n"
    assert goalflight_worktree_pool._registered_pool_seat_lock_info(
        str(seat), project_root=repo
    )[0] == goalflight_worktree_gc.YES


def test_retire_project_sparse_snapshot_catches_write_outside_cone(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _git(repo, "config", "user.email", "gc@example.invalid")
    _git(repo, "config", "user.name", "GC Test")
    (repo / "inside").mkdir()
    (repo / "inside" / "tracked.txt").write_text("inside\n")
    (repo / "outside").mkdir()
    (repo / "outside" / "tracked.txt").write_text("outside\n")
    _git(repo, "add", "inside/tracked.txt", "outside/tracked.txt")
    _git(repo, "commit", "-qm", "sparse test files")
    seat = _unknown_owner_retirement_seat(repo, "retire-sparse-race", "dead-controller")
    _git(seat, "sparse-checkout", "init", "--cone")
    _git(seat, "sparse-checkout", "set", "inside")
    real_census = goalflight_worktree_gc._adoption_seat_census_clear
    wrote = False

    def write_outside_cone(path: str, **kwargs):
        nonlocal wrote
        result = real_census(path, **kwargs)
        if Path(path).name.startswith(".retiring-") and not wrote:
            (Path(path) / "outside").mkdir(exist_ok=True)
            (Path(path) / "outside" / "tracked.txt").write_text("late outside-cone edit\n")
            wrote = True
        return result

    monkeypatch.setattr(
        goalflight_worktree_gc, "_adoption_seat_census_clear", write_outside_cone
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert wrote
    assert entry["outcome"] == "retained"
    assert "exact quarantine snapshot" in entry["reason"]
    assert (seat / "outside" / "tracked.txt").read_text() == "late outside-cone edit\n"


def test_retire_project_failed_restore_leaves_checkout_in_quarantine(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-failed-restore", "dead-controller")
    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    real_rename = goalflight_worktree_gc._rename_exclusive
    quarantine_paths: list[Path] = []

    def edit_before_quarantine_verify(path: Path, **kwargs):
        if Path(path).name.startswith(".retiring-"):
            (path / "after-archive.txt").write_text("force mismatch\n")
        return real_verify(path, **kwargs)

    def fail_restore(source: Path, destination: Path):
        if ".retiring-" in str(source) and Path(destination) == seat:
            quarantine_paths.append(Path(source))
            raise OSError("injected exclusive restore failure")
        return real_rename(source, destination)

    monkeypatch.setattr(
        goalflight_worktree_gc, "_verify_quarantine_payload", edit_before_quarantine_verify
    )
    monkeypatch.setattr(goalflight_worktree_gc, "_rename_exclusive", fail_restore)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 1
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "failed"
    assert ".retiring-" in entry["error"]
    assert "quarantine path" in entry["error"]
    assert "restore_blocked" in entry["error"]
    assert len(quarantine_paths) == 1 and quarantine_paths[0].exists()
    assert not seat.exists()

    # The legacy result=failed line must not close the structured intent: a
    # later pass should still discover and recover its named quarantine path.
    monkeypatch.setattr(goalflight_worktree_gc, "_rename_exclusive", real_rename)
    (quarantine_paths[0] / "after-archive.txt").unlink()
    recovered = goalflight_worktree_gc._restore_interrupted_retirements(
        repo, deadline=time.monotonic() + 30
    )
    assert any("interrupted retirement" in item for item in recovered), recovered
    assert any("worktree differs from exact quarantine snapshot" in item for item in recovered), recovered
    assert not seat.exists()
    assert quarantine_paths[0].exists()


def test_retire_project_rmtree_failure_keeps_locked_quarantine_for_recovery(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-quarantine-rmtree-fail", "dead-controller")
    _, admin_dir = goalflight_worktree_gc._worktree_admin_entry(repo, seat)
    real_rmtree = goalflight_worktree_gc.shutil.rmtree
    quarantine_paths: list[Path] = []

    def fail_quarantine_rmtree(path, *args, **kwargs):
        candidate = Path(path)
        if ".retiring-" in candidate.name:
            quarantine_paths.append(candidate)
            raise OSError("injected quarantine rmtree failure")
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc.shutil, "rmtree", fail_quarantine_rmtree)
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 1
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "failed"
    assert "quarantine removal failed after rmtree began" in entry["error"]
    quarantine_path = Path(entry["retirement_path"])
    assert quarantine_paths == [quarantine_path]
    assert quarantine_path.exists()
    assert not seat.exists()
    assert (admin_dir / "locked").read_text().strip() == "goalflight-retiring"


def test_retire_project_appends_registration_failure_after_exclusive_restore(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-restore-register-fail", "dead-controller")
    real_verify = goalflight_worktree_gc._verify_quarantine_payload

    def edit_before_quarantine_verify(path: Path, **kwargs):
        if Path(path).name.startswith(".retiring-"):
            (path / "after-archive.txt").write_text("force mismatch\n")
        return real_verify(path, **kwargs)

    real_adopt = goalflight_worktree_pool._adopt_exclusive_lock

    def fail_seat_registration(lock_path: Path, fd: int, **kwargs):
        if Path(lock_path) == goalflight_worktree_pool.worktree_path_lock_path(seat):
            raise OSError("injected registration failure")
        return real_adopt(lock_path, fd, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_gc, "_verify_quarantine_payload", edit_before_quarantine_verify
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_adopt_exclusive_lock",
        fail_seat_registration,
    )
    result = _retire_main(repo, "dead-controller", monkeypatch, tmp_path, _clear_cwd_census)
    assert result == 1
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["outcome"] == "failed"
    assert seat.exists()
    assert "registration dropped" in entry.get("error", ""), entry
    log = (tmp_path / ".goal-flight" / "dispatch-retention.log").read_text()
    assert "registration dropped" in log


def test_retire_project_distinguishes_same_basename_captive_seats(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    first = _nested_unknown_owner_seat(repo, tmp_path, "ring-a", "nested-retire-a")
    second = _nested_unknown_owner_seat(repo, tmp_path, "ring-b", "nested-retire-b")
    _retirement_journal(repo, "dead-controller")
    _retirement_no_supervisor_process(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    assert not first.exists() and not second.exists()
    refs = [
        f"refs/keep/{repo.name}-retire/worktrees/ring-a/s-1",
        f"refs/keep/{repo.name}-retire/worktrees/ring-b/s-1",
    ]
    heads = [goalflight_worktree_pool._git(repo, "rev-parse", f"{ref}^{{commit}}") for ref in refs]
    assert heads[0] != heads[1]
    for ref, head in zip(refs, heads, strict=True):
        assert goalflight_worktree_pool._git(repo, "rev-parse", f"{ref}^{{commit}}") == head


def test_retirement_keep_refs_encode_path_components_without_delimiter_collisions(
    repo: Path,
) -> None:
    nested = goalflight_worktree_gc._retirement_head_keep_ref(
        repo, repo / "worktrees" / "ring-a" / "s-1"
    )
    flat = goalflight_worktree_gc._retirement_head_keep_ref(
        repo, repo / "worktrees" / "ring-a__s-1"
    )
    assert nested == f"refs/keep/{repo.name}-retire/worktrees/ring-a/s-1"
    assert flat == f"refs/keep/{repo.name}-retire/worktrees/ring-a__s-1"
    assert nested != flat
    escaped_tilde = goalflight_worktree_gc._retirement_head_keep_ref(
        repo, repo / "worktrees" / "ring~a" / "s-1"
    )
    assert escaped_tilde == f"refs/keep/{repo.name}-retire/worktrees/ring%7Ea/s-1"
    _git(repo, "update-ref", escaped_tilde, _git_head(repo))


def test_retire_project_refuses_removal_when_intent_log_is_unwritable(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    seat = _unknown_owner_retirement_seat(repo, "retire-log-failure", "dead-controller")
    _retirement_journal(repo, "dead-controller")
    _retirement_no_supervisor_process(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    log_path = tmp_path / ".goal-flight" / "dispatch-retention.log"
    log_path.parent.mkdir(parents=True)
    log_path.mkdir()
    result = goalflight_worktree_gc.main(
        [str(repo), "--apply", "--retire-project", "--dead-controller", "dead-controller", "--json"],
        _process_cwd_census=_clear_cwd_census, _fresh_process_cwd_census=_clear_cwd_census,
    )
    captured = capsys.readouterr()
    assert result == 1
    assert captured.out.lstrip().startswith("{")
    assert "retirement log write failed" in captured.err
    entry = _entry(json.loads(captured.out), seat)
    assert entry["outcome"] == "retained", entry
    assert "quarantine verification failed" in entry["reason"], entry
    assert seat.exists()


@pytest.mark.parametrize("fail_parent_fsync", [False, True])
def test_ordinary_gc_durably_creates_archive_ancestors_before_removal(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fail_parent_fsync: bool,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    (repo / ".gitignore").write_text("ordinary.cache\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore ordinary payload")
    dispatch_id = f"ordinary-archive-ancestors-{fail_parent_fsync}"
    seat = _add_pool_seat(repo, dispatch_id)
    (seat / "ordinary.cache").write_text("preserve me\n")
    _commit_in(seat)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    _write_ledger(
        dispatch_id,
        "complete",
        seat,
        project_root=str(repo),
        terminal_state="complete",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
    )
    archive_dir = tmp_path / "archive-created" / "nested" / "root"
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))
    real_fsync = os.fsync
    synced: list[tuple[int, int]] = []

    def capture_fsync(fd: int) -> None:
        info = os.fstat(fd)
        synced.append((info.st_dev, info.st_ino))
        if fail_parent_fsync and len(synced) == 1:
            raise OSError("injected archive parent fsync failure")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", capture_fsync)
    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
    )
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert result == 0
    if fail_parent_fsync:
        assert entry["outcome"] == "retained", entry
        assert "injected archive parent fsync failure" in entry["reason"]
        assert seat.is_dir()
    else:
        assert entry["outcome"] == "removed", entry
        assert not seat.exists()
        for parent in (
            tmp_path / "archive-created",
            tmp_path / "archive-created" / "nested",
            tmp_path / "archive-created" / "nested" / "root",
        ):
            info = parent.stat()
            assert (info.st_dev, info.st_ino) in synced, parent


def test_ordinary_gc_archives_and_verifies_ignored_payload_without_retire_flag(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    dispatch_id = "ordinary-no-retire-manifest"
    (repo / ".gitignore").write_text("ordinary.cache\n")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore ordinary payload")
    seat = _add_pool_seat(repo, dispatch_id)
    (seat / "ordinary.cache").write_text("ignored payload is archived\n")
    _commit_in(seat)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    _write_ledger(
        dispatch_id,
        "complete",
        seat,
        project_root=str(repo),
        terminal_state="complete",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
    )
    real_verify = goalflight_worktree_gc._verify_quarantine_payload
    verified: list[tuple[list[str], tuple[tuple[object, ...], ...]]] = []

    def verify(path: Path, **kwargs):
        if Path(path).name.startswith(".retiring-"):
            verified.append((kwargs["ignored_roots"], kwargs["ignored_manifest"]))
        return real_verify(path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_gc, "_verify_quarantine_payload", verify)
    result = goalflight_worktree_gc.main(
        [str(repo), "--into", "main", "--apply", "--json"],
        _process_cwd_census=_clear_cwd_census,
        _fresh_process_cwd_census=_clear_cwd_census,
    )
    assert result == 0
    output = capsys.readouterr().out
    report = json.JSONDecoder().raw_decode(output[output.index("{"):])[0]
    entry = _entry(report, seat)
    assert entry["decision"] == "remove", entry
    assert entry["outcome"] == "removed", entry
    assert not seat.exists()
    archive_path = Path(entry["ignored_archive"])
    with tarfile.open(archive_path, "r:gz") as archive:
        assert archive.extractfile("ordinary.cache").read() == b"ignored payload is archived\n"
    assert len(verified) == 1
    assert verified[0][0] == ["ordinary.cache"]
    assert verified[0][1]


def test_archived_dispatch_record_still_owns_its_recorded_checkout(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    _write_ledger("active-ledger-row", "complete", None)
    seat = tmp_path / "archived-seat"
    seat.mkdir()
    archived = {
        "dispatch_id": "archived-seat-owner",
        "state": "running",
        "project_root": str(repo),
        "worker_cwd": str(seat),
    }
    archive_month = goalflight_ledger.runs_archive_dir(create=True) / "2026-11"
    archive_month.mkdir(parents=True)
    archived_path = archive_month / (
        f"{goalflight_compat.safe_dispatch_filename(archived['dispatch_id'])}.json"
    )
    archived_path.write_text(json.dumps(archived), encoding="utf-8")

    ledger_dir = goalflight_ledger.runs_dir(create=False)
    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    condition = goalflight_worktree_gc.check_unowned(
        str(seat), ledger_dir, project_root=repo, ledger_index=index
    )

    assert condition["verdict"] == goalflight_worktree_gc.NO
    assert "archived-seat-owner" in condition["reason"]


def test_terminal_pool_seat_outside_one_day_resume_window_is_reclaimable(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "expired-terminal-seat"
    seat = _add_pool_seat(repo, dispatch_id)
    _commit_in(seat)
    head = _git_head(seat)
    ended_at = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1, hours=1)
    ).isoformat()
    _write_ledger(
        dispatch_id,
        "blocked",
        seat,
        terminal_state="blocked",
        project_root=str(repo),
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
        worktree_branch=f"worktree/{dispatch_id}",
        worktree_head=head,
        resume_mode="resume",
        ended_at=ended_at,
        updated_at=ended_at,
    )

    _done, report = _run(repo)
    entry = _entry(report, seat)

    assert entry["decision"] == "remove", entry
    assert entry["conditions"]["preserved"]["verdict"] == "yes", entry
    assert seat.is_dir(), "report mode must not remove"


def test_terminal_resume_seat_with_unknown_terminal_time_is_retained(
    tmp_path: Path, repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "terminal-time-unknown"
    seat = _add_pool_seat(repo, dispatch_id)
    _commit_in(seat)
    _merge_into_main(repo, f"worktree/{dispatch_id}")
    _write_ledger(
        dispatch_id,
        "complete",
        seat,
        terminal_state="complete",
        worker_pid=2**30,
        worker_identity={"pid": 2**30, "start_token": "exited-test-worker"},
        resume_mode="resume",
        worktree_head=_git_head(seat),
    )

    _done, report = _run(repo)

    entry = _entry(report, seat)
    assert entry["decision"] == "retain", entry
    assert entry["conditions"]["unowned"]["verdict"] == "no", entry
    assert "terminal time unknown" in entry["conditions"]["unowned"]["reason"]


def test_apply_fills_reason_when_candidate_has_no_removal_reason(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    wt = _add_worktree(repo, tmp_path, "apply-missing-reason")
    _commit_in(wt)
    _merge_into_main(repo, "apply-missing-reason")
    _write_ledger(
        "unrelated-terminal-for-apply",
        "complete",
        None,
        project_root=str(tmp_path / "other-project"),
    )

    def apply_without_reason(_repo, entries, **_kwargs):
        entry = _entry({"entries": entries}, wt)
        assert entry["decision"] in {"remove", "prune"}, entry
        entry["outcome"] = "retained"
        entry.pop("reason", None)

    monkeypatch.setattr(goalflight_worktree_gc, "apply_removals", apply_without_reason)
    assert goalflight_worktree_gc.main([str(repo), "--apply", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    entry = _entry(report, wt)
    assert entry["outcome"] == "retained"
    assert entry["reason"] == "apply pass did not remove this seat"


def test_apply_recheck_retention_is_counted_and_explained(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class DummyLock:
        def close(self) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    seat = _add_worktree(repo, Path(repo.parent), "apply-recheck")
    listed = {
        "path": str(seat),
        "branch": "apply-recheck",
        "detached": False,
        "prunable": False,
        "bare": False,
    }
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "list_worktrees",
        lambda *_args, **_kwargs: ([listed], None),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "read_only_worktree_path_verdict",
        lambda *_args, **_kwargs: (goalflight_worktree_gc.NO, "not read only"),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_acquire_pool_action_lock",
        lambda *_args, **_kwargs: (DummyLock(), None),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc, "_pin_before_remove", lambda *_args, **_kwargs: (None, None)
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        lambda *_args, **_kwargs: (None, None),
    )
    monkeypatch.setattr(
        goalflight_ledger.StateLock,
        "try_acquire",
        lambda *_args, **_kwargs: DummyLock(),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "ledger_index_for_dir",
        lambda *_args, **_kwargs: goalflight_worktree_gc.LedgerIndex([], []),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc, "current_checkout_path", lambda *_args, **_kwargs: (None, None)
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "classify",
        lambda *_args, **_kwargs: {"decision": "retain", "reason": "now owned"},
    )
    entry = {**listed, "decision": "remove", "reason": "initially removable"}

    goalflight_worktree_gc.apply_removals(
        repo,
        [entry],
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=goalflight_worktree_gc.main_worktree_path(repo),
        current_checkout=None,
        current_error=None,
        process_cwd_census=_clear_cwd_census,
        fresh_process_cwd_census=_clear_cwd_census,
    )

    assert entry["decision"] == "retain", entry
    assert entry["outcome"] == "retained", entry
    assert "changed_before_remove: now owned" in entry["reason"]
    assert goalflight_worktree_gc._counts([entry])["retained"] == 1
    assert "why=changed_before_remove: now owned" in goalflight_worktree_gc.format_human(
        repo, "main", [entry], applied=True
    )


@pytest.mark.parametrize("failure", ("deadline", "listing", "lock"))
def test_apply_early_retention_is_counted_and_explained(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    path = str(repo.parent / "early-apply")
    listed = {
        "path": path,
        "branch": "early-apply",
        "detached": False,
        "prunable": False,
        "bare": False,
    }
    entry = {**listed, "decision": "remove", "reason": "initially removable"}
    deadline = None
    if failure == "deadline":
        deadline = time.monotonic() - 1
    elif failure == "listing":
        monkeypatch.setattr(
            goalflight_worktree_gc,
            "list_worktrees",
            lambda *_args, **_kwargs: ([], "forced listing failure"),
        )
    else:
        monkeypatch.setattr(
            goalflight_worktree_gc,
            "list_worktrees",
            lambda *_args, **_kwargs: ([listed], None),
        )
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "read_only_worktree_path_verdict",
            lambda *_args, **_kwargs: (goalflight_worktree_gc.NO, "not read only"),
        )
        monkeypatch.setattr(
            goalflight_worktree_gc,
            "_acquire_pool_action_lock",
            lambda *_args, **_kwargs: (None, "forced pool lock failure"),
        )

    goalflight_worktree_gc.apply_removals(
        repo,
        [entry],
        into="main",
        ledger_dir=goalflight_ledger.runs_dir(create=False),
        main_path=None,
        current_checkout=None,
        current_error=None,
        deadline=deadline,
    )

    assert entry["decision"] == "retain", entry
    assert entry["outcome"] == "retained", entry
    assert goalflight_worktree_gc._counts([entry])["removable"] == 0
    assert goalflight_worktree_gc._counts([entry])["retained"] == 1
    human = goalflight_worktree_gc.format_human(repo, "main", [entry], applied=True)
    assert "retained" in human
    assert "forced" in human or failure == "deadline"


def test_drop_stale_canonical_root_lock_requires_free_flock_and_terminal_record(
    repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Canonical-root removal requires a free flock and terminal ledger proof."""
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, "canonical-stale")
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()

    def set_holder(payload: dict) -> None:
        lock_path.write_text(json.dumps(payload) + "\n", encoding="utf-8")

    set_holder({
        "dispatch_id": "canonical-terminal",
        "pid": 2**30,
        "start_token": "dead-test-generation",
    })
    _write_journal_proven_never_launched(repo, "canonical-terminal", "complete")
    detail = goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
    assert "dropped stale canonical lock" in detail
    assert not lock_path.exists()

    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, "canonical-withdrawn")
    lock.release()
    set_holder({"dispatch_id": "canonical-withdrawn", "pid": 2**30, "start_token": "dead-test-generation"})
    _write_journal_proven_never_launched(repo, "canonical-withdrawn", "withdrawn")
    assert "dropped stale canonical lock" in goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, "canonical-live")
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity and identity.get("start_token"), identity
    set_holder({
        "dispatch_id": "canonical-live",
        "pid": os.getpid(),
        "start_token": identity["start_token"],
    })
    goalflight_ledger.write_record({"dispatch_id": "canonical-live", "state": "complete", "worker_still_alive": False})
    with pytest.raises(OSError, match="live or unknown"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
    lock.release()

    for dispatch_id, state in (
        ("canonical-watcher", "watcher_stopped"),
        ("canonical-salvage", "salvage_needed"),
        ("canonical-stalled", "stalled"),
        ("canonical-idle-timeout", "idle_timeout"),
        ("canonical-controller-dead", "controller_dead"),
    ):
        set_holder({"dispatch_id": dispatch_id, "pid": 2**30, "start_token": "dead-test-generation"})
        goalflight_ledger.write_record({"dispatch_id": dispatch_id, "state": state, "worker_still_alive": False})
        with pytest.raises(OSError, match="not proven final and stopped"):
            goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    set_holder({"dispatch_id": "canonical-alive", "pid": 2**30, "start_token": "dead-test-generation"})
    goalflight_ledger.write_record({"dispatch_id": "canonical-alive", "state": "complete", "worker_alive": True, "worker_still_alive": False})
    with pytest.raises(OSError, match="not proven final and stopped"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    goalflight_ledger.write_record({"dispatch_id": "canonical-live-unknown", "state": "complete"})
    set_holder({"dispatch_id": "canonical-live-unknown", "pid": 2**30, "start_token": "dead-test-generation"})
    with pytest.raises(OSError, match="not proven final and stopped"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    set_holder({"dispatch_id": "canonical-absent", "pid": 2**30, "start_token": "dead-test-generation"})
    goalflight_ledger.record_path("canonical-absent", create=True).unlink(missing_ok=True)
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda *_args: None
    )
    with pytest.raises(OSError, match="absent"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    set_holder({"dispatch_id": "canonical-unreadable", "pid": 2**30, "start_token": "dead-test-generation"})
    goalflight_ledger.record_path("canonical-unreadable", create=True).write_text("{", encoding="utf-8")
    with pytest.raises(OSError, match="unreadable or absent"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


def test_drop_stale_canonical_root_uses_dead_pid_token_without_ledger_record(
    repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "canonical-preboot-no-record"
    )
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()
    if sys.platform == "darwin":
        monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
        start_token = "darwin:1:0"
    else:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(
            encoding="utf-8"
        ).strip()
        prior_boot_id = ("0" if boot_id[0] != "0" else "1") + boot_id[1:]
        start_token = f"linux:{prior_boot_id}:123"
    lock_path.write_text(
        json.dumps({
            "dispatch_id": "canonical-preboot-no-record",
            "pid": 2**30,
            "start_token": start_token,
        }) + "\n",
        encoding="utf-8",
    )
    assert goalflight_ledger.read_record("canonical-preboot-no-record") is None
    monkeypatch.setattr(
        goalflight_compat,
        "timestamp_predates_current_boot",
        lambda *_args: pytest.fail("dead pid/token should prove the missing owner record"),
    )

    detail = goalflight_worktree_pool.drop_one_stale_worktree_item(
        repo, str(lock_path)
    )

    assert "dropped stale canonical lock" in detail
    assert not lock_path.exists()


def test_drop_stale_cli_returns_nonzero_on_canonical_refusal(
    repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "canonical-no-record-refusal"
    )
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()
    lock_path.write_text(
        json.dumps({
            "dispatch_id": "canonical-no-record-refusal",
            "pid": 2**30,
            "start_token": "unparseable-start-token",
        }) + "\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda *_args: None
    )

    exit_code = goalflight_worktree_gc.main(
        [str(repo), "--drop-stale", str(lock_path), "--json"]
    )

    assert exit_code != 0
    captured = capsys.readouterr()
    assert "canonical lock dispatch record is unreadable or absent" in captured.err


@pytest.mark.parametrize("cwd_name", (".", "canonical-subdir"))
def test_drop_stale_canonical_root_allows_non_dispatch_canonical_cwd(
    repo: Path, cwd_name: str
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-cwd")
    cwd = repo if cwd_name == "." else repo / cwd_name
    cwd.mkdir(exist_ok=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=cwd
    )
    try:
        detail = goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
        assert "dropped stale canonical lock" in detail
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_drop_stale_keeps_exclusive_lock_through_unlink_and_registry_pop(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, "canonical-race")
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    common = goalflight_worktree_pool._git_common_dir(repo)
    lock.release()
    lock_path.write_text(json.dumps({
        "dispatch_id": "canonical-race",
        "pid": 2**30,
        "start_token": "dead-test-generation",
    }) + "\n", encoding="utf-8")
    goalflight_ledger.write_record({"dispatch_id": "canonical-race", "state": "complete", "worker_still_alive": False})
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    racer_ready = threading.Event()
    racer_result: list[str] = []

    def race_during_ledger_check():
        if not racer_ready.is_set():
            def racer() -> None:
                fd = os.open(lock_path, os.O_RDWR)
                racer_ready.set()
                fcntl.flock(fd, fcntl.LOCK_EX)
                try:
                    goalflight_worktree_pool._adopt_exclusive_lock(
                        lock_path, fd, registry_root=common
                    )
                except OSError:
                    racer_result.append("refused")
                else:
                    racer_result.append("adopted")
                finally:
                    os.close(fd)
            threading.Thread(target=racer, daemon=True).start()
            assert racer_ready.wait(timeout=5)
            time.sleep(0.05)
        return []

    def check_ledger_with_race(*_args, **_kwargs):
        race_during_ledger_check()
        return []

    monkeypatch.setattr(
        goalflight_worktree_pool, "_canonical_checkout_ledger_blockers",
        check_ledger_with_race,
    )
    assert "dropped stale canonical lock" in goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
    deadline = time.monotonic() + 5
    while not racer_result and time.monotonic() < deadline:
        time.sleep(0.01)
    assert racer_result == ["refused"]


def test_watcher_releases_crash_reaped_canonical_registration(
    tmp_path: Path,
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _isolate_dispatch_state(tmp_path, monkeypatch)
    dispatch_id = "crash-reaped-canonical"
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, dispatch_id)
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()
    lock_path.write_text(json.dumps({
        "dispatch_id": dispatch_id,
        "pid": 2**30,
        "start_token": "dead-crash-reaped-worker",
    }) + "\n", encoding="utf-8")
    record = {
        "dispatch_id": dispatch_id,
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "worker_pid": 2**30,
        "worker_identity": {
            "pid": 2**30,
            "start_token": "dead-crash-reaped-worker",
        },
        "state": "worker_dead",
        "worker_alive": False,
        "worker_still_alive": False,
    }
    goalflight_ledger.write_record(record)
    real_identity_matches = goalflight_compat.process_identity_matches
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: False
        if pid == 2**30 and token == "dead-crash-reaped-worker"
        else real_identity_matches(pid, token),
    )
    monkeypatch.setattr(goalflight_ledger, "cmd_finish", lambda _args: 0)

    result = goalflight_watch._finish_existing_ledger(
        dispatch_id,
        "worker_dead",
        "crash reaped",
        worker_still_alive=False,
        dispatch_record=record,
    )

    assert result is None
    assert not lock_path.exists()
    assert goalflight_worktree_pool._registered_lock_identity(
        lock_path,
        registry_root=goalflight_worktree_pool._git_common_dir(repo),
    ) is None


def _prepare_stale_canonical_lock(repo: Path, dispatch_id: str) -> Path:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, dispatch_id)
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()
    lock_path.write_text(json.dumps({
        "dispatch_id": dispatch_id,
        "pid": 2**30,
        "start_token": "dead-test-generation",
    }) + "\n", encoding="utf-8")
    _write_journal_proven_never_launched(repo, dispatch_id, "complete")
    return lock_path


def _write_journal_proven_never_launched(
    repo: Path, dispatch_id: str, terminal_state: str
) -> None:
    journal_path = goalflight_journal.resolve_journal_path(repo)
    journal = (
        goalflight_journal.Journal(repo)
        if journal_path.exists()
        else goalflight_journal.Journal.create(repo)
    )
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state=terminal_state,
        observation={"terminal_state": terminal_state},
    )
    assert terminal.committed
    goalflight_ledger.write_record({
        "dispatch_id": dispatch_id,
        "state": terminal_state,
        "project_root": str(repo),
        "worker_still_alive": False,
    })


def test_drop_stale_deleted_canonical_lock_clears_registration(repo: Path) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-missing-lock")
    lock_path.unlink()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)

    detail = goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))

    assert detail == f"dropped registry entry {key}"
    assert key not in goalflight_worktree_pool._read_lock_registry(registry_root)["locks"]


def test_drop_stale_canonical_root_ignores_registered_seat_cwd(
    repo: Path,
) -> None:
    seat = repo / "worktrees" / "wt-1"
    seat.parent.mkdir()
    _git(repo, "worktree", "add", "-q", "-b", "wt-1", str(seat))
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-seat")
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=seat
    )
    try:
        assert "dropped stale canonical lock" in goalflight_worktree_pool.drop_one_stale_worktree_item(
            repo, str(lock_path)
        )
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_drop_stale_canonical_root_ignores_calling_process_cwd(
    repo: Path,
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-caller")
    code = (
        "import sys; from pathlib import Path; "
        f"sys.path.insert(0, {str(SCRIPTS)!r}); "
        "import goalflight_worktree_pool as pool; "
        f"print(pool.drop_one_stale_worktree_item(Path({str(repo)!r}), {str(lock_path)!r}))"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=repo, capture_output=True, text=True, timeout=20
    )
    assert result.returncode == 0, result.stderr
    assert "dropped stale canonical lock" in result.stdout


def test_drop_stale_canonical_root_refuses_live_in_place_ledger_worker(
    repo: Path,
) -> None:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(repo, "in-place-live-worker")
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock_fd = lock.fileno()
    proc = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os,sys,time; os.close(int(sys.argv[1])); print('ready',flush=True); time.sleep(30)",
            str(lock_fd),
        ],
        cwd=repo,
        pass_fds=(lock_fd,),
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        assert proc.stdout.readline().strip() == "ready"
        lock.release()
        lock_path.write_text(json.dumps({
            "dispatch_id": "canonical-live-worker",
            "pid": 2**30,
            "start_token": "dead-test-generation",
        }) + "\n", encoding="utf-8")
        goalflight_ledger.write_record({
            "dispatch_id": "canonical-live-worker",
            "state": "complete",
            "worker_still_alive": False,
        })
        identity = goalflight_compat.process_start_identity(proc.pid)
        assert identity and identity.get("start_token"), identity
        goalflight_ledger.write_record({
            "dispatch_id": "in-place-live-worker",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": proc.pid,
            "worker_identity": identity,
        })
        with pytest.raises(OSError, match="live or unknown ledger worker"):
            goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)
        if not getattr(lock, "_released", False):
            lock.release()


def test_drop_stale_canonical_root_refuses_unknown_ledger_liveness(
    repo: Path,
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-unknown-worker")
    goalflight_ledger.write_record({
        "dispatch_id": "in-place-unknown-worker",
        "state": "running",
        "project_root": str(repo),
        "worker_cwd": str(repo),
    })
    with pytest.raises(OSError, match="live or unknown ledger worker"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


def test_drop_stale_canonical_root_refuses_identity_probe_unknown(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-probe-unknown")
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: None)
    with pytest.raises(OSError, match="live or unknown"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


def test_drop_stale_canonical_root_treats_absent_worker_pid_as_dead(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    absent_worker_pid = proc.pid
    worker_identity = goalflight_compat.process_start_identity(absent_worker_pid)
    assert worker_identity is not None
    proc.terminate()
    assert proc.wait(timeout=10) != 0
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "dead-worker-missing-token",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": absent_worker_pid,
            "worker_identity": worker_identity,
            "worker_alive": True,
            "worker_still_alive": True,
        }],
    )
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []


def test_drop_stale_canonical_root_no_worker_pid_with_dead_controller_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_controller_pid = proc.pid
    assert proc.wait(timeout=10) == 0
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "starting-without-worker",
            "state": "starting",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "controller_pid": dead_controller_pid,
            "controller_identity": {"pid": dead_controller_pid, "start_token": "old-controller"},
            "worker_still_alive": False,
        }],
    )
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"
    assert blockers[0]["reason"] == "no_worker_pid"


def test_canonical_stale_drop_excludes_only_same_waiting_attempt_claimant(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    claimant = {"pid": 123, "start_token": "current-claimant"}
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [
            {
                "dispatch_id": "same-retry-id",
                "state": "waiting_capacity",
                "project_root": str(repo),
                "claimant_identity": claimant,
            },
            {
                "dispatch_id": "same-retry-id",
                "state": "waiting_capacity",
                "project_root": str(repo),
                "claimant_identity": {"pid": 124, "start_token": "other-claimant"},
            },
        ],
    )
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo,
        goalflight_worktree_pool._git_common_dir(repo),
        exclude_dispatch_id="same-retry-id",
        exclude_claimant_identity=claimant,
    )
    assert len(blockers) == 1
    assert blockers[0]["dispatch_id"] == "same-retry-id"
    assert blockers[0]["reason"] == "no_worker_pid"


def test_drop_stale_canonical_root_missing_worker_identity_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "worker-without-identity",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": os.getpid(),
            "controller_identity": {"pid": os.getpid(), "start_token": "not-worker-token"},
        }],
    )
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"


def test_drop_stale_canonical_root_reused_worker_pid_uses_worker_identity(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_pid = os.getpid()
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "worker-pid-reused",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": worker_pid,
            "worker_identity": {"pid": worker_pid, "start_token": "different-worker-generation"},
            "controller_identity": {"pid": worker_pid, "start_token": "other-generation"},
        }],
    )
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []


def test_drop_stale_canonical_root_lstart_mismatch_without_current_token_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_pid = os.getpid()
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "worker-lstart-only-mismatch",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": worker_pid,
            "worker_identity": {
                "pid": worker_pid,
                "start_token": "recorded-worker-token",
                "lstart": "Mon Jan 1 00:00:00 2001",
            },
        }],
    )
    monkeypatch.setattr(
        goalflight_ledger,
        "process_identity",
        lambda _pid: {"pid": worker_pid, "lstart": "Tue Jan 2 00:00:00 2002"},
    )
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: True)
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"


def test_drop_stale_canonical_root_worker_pid_permission_probe_unknown_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_pid = os.getpid()
    worker_identity = goalflight_compat.process_start_identity(worker_pid)
    assert worker_identity and worker_identity.get("start_token")
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "worker-pid-permission-denied",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": worker_pid,
            "worker_identity": worker_identity,
        }],
    )
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: None)
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"
    assert blockers[0]["reason"] == "pid_probe_unknown"


def test_drop_stale_canonical_root_stamped_alive_without_pid_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "nameless-stamped-live",
            "state": "running",
            "worker_alive": True,
            "worker_still_alive": True,
        }],
    )
    monkeypatch.setattr(
        goalflight_ledger,
        "worker_identity_liveness",
        lambda *_args, **_kwargs: ("unknown", "no_pid"),
    )
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )[0]["liveness"] == "unknown"


@pytest.mark.parametrize("pid_probe", [True, None])
def test_drop_stale_canonical_root_existing_pid_identity_unknown_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch, pid_probe: bool | None
) -> None:
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": "existing-worker-unknown-identity",
            "state": "running",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": 123,
            "worker_still_alive": True,
        }],
    )
    monkeypatch.setattr(
        goalflight_ledger,
        "worker_identity_liveness",
        lambda *_args, **_kwargs: ("unknown", "identity_indeterminate"),
    )
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: pid_probe)
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )[0]["liveness"] == "unknown"


def test_drop_stale_canonical_root_refuses_non_object_ledger_row(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-non-object")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [None])
    with pytest.raises(OSError, match="live or unknown ledger worker"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


@pytest.mark.parametrize(
    "state",
    [
        "failed_worktree",
        "blocked_os_sandbox",
    ],
)
def test_drop_stale_canonical_root_ignores_journal_proven_never_launched_row(
    repo: Path, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(repo.parent / "dispatch"))
    dispatch_id = f"{state}-before-spawn"
    terminal_state = "blocked" if state == "blocked_os_sandbox" else "failed"
    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state=terminal_state,
        observation={"terminal_state": terminal_state},
    )
    assert terminal.committed
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-never-launched")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": dispatch_id,
        "state": state,
        "project_root": str(repo),
        "terminal_state": terminal_state,
        "launch_epoch": 0,
        "prelaunch_failure": True,
        "worker_still_alive": False,
        "worker_pid": None,
        "worker_identity": None,
        "spawn_state": "none",
        "preworker_discard_identity": "discard-before-spawn",
    }])
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []
    assert "dropped stale canonical lock" in goalflight_worktree_pool.drop_one_stale_worktree_item(
        repo, str(lock_path)
    )


def test_drop_stale_canonical_root_ignores_sixteen_real_shaped_ex2_rows(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_dir = tmp_path / "dispatch"
    dispatch_dir.mkdir()
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-ex2-prelaunch-rows")
    fixture_dir = Path(__file__).resolve().parents[1] / "fixtures" / "never_launched"
    ledger_template = json.loads(
        (fixture_dir / "pm2_failed_worktree_ledger.json").read_text(encoding="utf-8")
    )
    status_template = json.loads(
        (fixture_dir / "pm2_failed_worktree_status.json").read_text(encoding="utf-8")
    )
    journal = goalflight_journal.Journal(repo)
    records = []
    for index in range(16):
        dispatch_id = f"ex2-prelaunch-{index}"
        prepared = journal.prepare_attempt(dispatch_id)
        assert prepared.committed and prepared.value is not None
        terminal = journal.commit_terminal(
            prepared.value.attempt_id,
            terminal_state="failed",
            observation={"terminal_state": "failed"},
        )
        assert terminal.committed
        record = dict(ledger_template)
        record.update(
            dispatch_id=dispatch_id,
            attempt_id=prepared.value.attempt_id,
            launch_token=prepared.value.launch_token,
            logical_session_id=dispatch_id,
            project_root=str(repo),
            hostname=goalflight_dispatch.socket.gethostname(),
            status_path=str(dispatch_dir / f"{dispatch_id}.status.json"),
            stdout_path=str(tmp_path / f"{dispatch_id}.out"),
            stderr_path=None,
        )
        status_record = dict(status_template)
        status_record.update(
            dispatch_id=dispatch_id,
            project_root=None,
            status_path=record["status_path"],
            tail_path=str(tmp_path / f"{dispatch_id}.tail"),
        )
        Path(record["status_path"]).write_text(
            json.dumps(status_record), encoding="utf-8"
        )
        records.append(record)
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: records)

    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []
    assert "dropped stale canonical lock" in goalflight_worktree_pool.drop_one_stale_worktree_item(
        repo, str(lock_path)
    )


def test_drop_stale_canonical_root_still_blocks_live_worker_identity(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-live-worker")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": "live-canonical-worker",
        "state": "running",
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "worker_pid": os.getpid(),
        "worker_identity": goalflight_compat.process_start_identity(os.getpid()),
        "worker_still_alive": True,
    }])
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers and blockers[0]["liveness"] == "live"
    with pytest.raises(OSError, match="live or unknown ledger worker"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


def test_drop_stale_canonical_root_spawn_attempt_without_worker_pid_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": "failed-after-spawn-attempt",
        "state": "prelaunch_failed",
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "worker_pid": None,
        "worker_spawn_attempted": True,
        "spawn_state": "none",
        "prelaunch_failure": True,
        "worker_still_alive": False,
    }])
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"


@pytest.mark.parametrize("sidecar", [False, True])
def test_drop_stale_canonical_pre_spawn_unknown_spawn_state_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch, sidecar: bool
) -> None:
    dispatch_id = "unknown-spawn-state-sidecar" if sidecar else "unknown-spawn-state-ledger"
    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="failed",
        observation={"terminal_state": "failed"},
    )
    assert terminal.committed
    record = {
        "dispatch_id": dispatch_id,
        "state": "failed",
        "terminal_state": "failed",
        "project_root": str(repo),
    }
    if not sidecar:
        record["spawn_state"] = "unknown"
    else:
        dispatch_dir = repo.parent / "dispatch"
        dispatch_dir.mkdir()
        (dispatch_dir / f"{dispatch_id}.status.json").write_text(
            json.dumps({
                "dispatch_id": dispatch_id,
                "project_root": str(repo),
                "state": "failed",
                "spawn_state": "unknown",
            }),
            encoding="utf-8",
        )
        monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [record])
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers and blockers[0]["liveness"] == "unknown"


def test_drop_stale_json_reports_canonical_ledger_blockers(
    repo: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    blockers = [{
        "dispatch_id": f"worker-{index}",
        "state": "running",
        "liveness": "live",
        "reason": "identity matches",
        "matched_by": "worker_cwd",
    } for index in range(13)]

    def refuse(*_args):
        exc = OSError("canonical checkout has 1 live or unknown ledger worker blocker(s)")
        exc.blockers = blockers
        raise exc

    monkeypatch.setattr(goalflight_worktree_pool, "drop_one_stale_worktree_item", refuse)
    assert goalflight_worktree_gc.main(
        [str(repo), "--drop-stale", str(repo / ".git" / "goalflight-worktree.lock"), "--json"]
    ) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["blocker_count"] == 13
    assert payload["blockers"] == blockers


def test_drop_stale_canonical_root_eperm_worker_pid_probe_stays_unknown(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_pid = os.getpid()
    worker_identity = goalflight_compat.process_start_identity(worker_pid)
    assert worker_identity and worker_identity.get("start_token")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": "worker-pid-eperm",
        "state": "running",
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "worker_pid": worker_pid,
        "worker_identity": worker_identity,
    }])

    def eperm(_pid: int) -> None:
        raise PermissionError("Operation not permitted")

    monkeypatch.setattr(goalflight_compat, "pid_liveness", eperm)
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers[0]["liveness"] == "unknown"
    assert blockers[0]["reason"] == "pid_probe_unknown"


def test_drop_stale_canonical_root_eperm_with_reused_worker_pid_is_dead(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_pid = os.getpid()
    monkeypatch.setattr(
        goalflight_ledger, "read_records", lambda **_kwargs: [{
            "dispatch_id": "worker-pid-eperm-reused",
            "state": "complete",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": worker_pid,
            "worker_identity": {
                "pid": worker_pid,
                "start_token": "different-recorded-worker-generation",
            },
            "worker_still_alive": False,
        }]
    )
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: None)
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []


@pytest.mark.skipif(sys.platform != "darwin", reason="requires Darwin proc_pidinfo")
def test_drop_stale_canonical_root_different_uid_worker_pid_is_dead(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # PID 1 is launchd (root-owned); proc_pidinfo may hide its record from the
    # SSH gate account, so supply the native probe's proven UID result here.
    if os.getuid() == 0:
        pytest.skip("test process already runs as launchd's UID")
    monkeypatch.setattr(goalflight_compat, "process_owner_uid", lambda _pid: 0)
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: None)
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": "root-owned-worker-pid-reused",
        "state": "complete",
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "worker_pid": 1,
        "worker_identity": {"pid": 1, "start_token": "original-worker-token"},
        "worker_still_alive": False,
    }])
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []


def test_drop_stale_canonical_pre_spawn_clean_existing_sidecar_does_not_block(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "clean-existing-sidecar"
    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="failed",
        observation={"terminal_state": "failed"},
    )
    assert terminal.committed
    dispatch_dir = repo.parent / "dispatch"
    dispatch_dir.mkdir()
    (dispatch_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps({
            "dispatch_id": dispatch_id,
            "project_root": str(repo),
            "state": "failed_worktree",
            "elapsed_s": 0.0,
            "account": "test-account",
            "claimant_identity": {"pid": 123, "start_token": "controller-generation"},
            "claimant_pid": 123,
            "controller_identity": {"pid": 124, "start_token": "controller-generation"},
            "controller_pid": 124,
            "dispatch_argv": ["--dispatch-id", dispatch_id],
            "engine": "codex",
            "hostname": "test-host",
            "launch_epoch": 0,
            "launch_token": "prepared-launch-token",
            "logical_session_id": dispatch_id,
            "model": "test-model",
            "os_sandbox": {"requested_profile": "workspace-write"},
            "prompt_path": "prompt.md",
            "prompt_sha256": "0" * 64,
            "worker_pid": None,
            "worker_alive": False,
            "worker_still_alive": False,
            "prelaunch_failure": True,
            "spawn_state": "none",
            "dispatcher_file": "/opt/goal-flight/goalflight_dispatch.py",
            "python_executable": "/usr/bin/python3",
            "error": "worker account unavailable before launch",
        }),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    monkeypatch.setattr(
        goalflight_ledger,
        "read_records",
        lambda **_kwargs: [{
            "dispatch_id": dispatch_id,
            "state": "failed_worktree",
            "terminal_state": "failed",
            "project_root": str(repo),
            "elapsed_s": 0.0,
            "account": "test-account",
            "claimant_identity": {"pid": 123, "start_token": "controller-generation"},
            "claimant_pid": 123,
            "controller_identity": {"pid": 124, "start_token": "controller-generation"},
            "controller_pid": 124,
            "dispatch_argv": ["--dispatch-id", dispatch_id],
            "engine": "codex",
            "hostname": "test-host",
            "launch_epoch": 0,
            "launch_token": "prepared-launch-token",
            "logical_session_id": dispatch_id,
            "model": "test-model",
            "os_sandbox": {"requested_profile": "workspace-write"},
            "prompt_path": "prompt.md",
            "prompt_sha256": "0" * 64,
            "worker_still_alive": False,
            "prelaunch_failure": True,
            "parent_dispatch_id": "parent-review",
            "codex_home_owner_dispatch_id": "parent-review",
        }],
    )
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []


def test_drop_stale_canonical_pre_spawn_sidecar_session_handle_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "pre-spawn-session-handle"
    _write_journal_proven_never_launched(repo, dispatch_id, "failed")
    dispatch_dir = repo.parent / "dispatch"
    dispatch_dir.mkdir()
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{
        "dispatch_id": dispatch_id,
        "state": "failed",
        "terminal_state": "failed",
        "project_root": str(repo),
        "worker_still_alive": False,
    }])
    (dispatch_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps({
            "dispatch_id": dispatch_id,
            "state": "failed",
            "project_root": str(repo),
            "spawn_state": "none",
            "engine_session_id": "ambiguous-session-handle",
        }),
        encoding="utf-8",
    )
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers and blockers[0]["reason"] == "no_worker_pid"


@pytest.mark.parametrize("session_field", ["codex_session_id", "engine_session_id"])
def test_never_launched_resume_accepts_only_matching_inherited_session_handle(
    repo: Path, monkeypatch: pytest.MonkeyPatch, session_field: str
) -> None:
    parent_id = "terminal-resume-parent"
    child_id = "never-launched-resume-child"
    session_id = "12345678-1234-4abc-8def-1234567890ab"
    goalflight_ledger.write_record({
        "dispatch_id": parent_id,
        "project_root": str(repo),
        "agent": "codex",
        "engine": "codex",
        "codex_session_id": session_id,
        "engine_session_id": session_id,
        "state": "complete",
    })
    _write_journal_proven_never_launched(repo, child_id, "failed")
    dispatch_dir = repo.parent / "resume-dispatch"
    dispatch_dir.mkdir()
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    child = {
        "dispatch_id": child_id,
        "parent_dispatch_id": parent_id,
        "project_root": str(repo),
        "state": "failed",
        "terminal_state": "failed",
        "worker_still_alive": False,
    }
    goalflight_ledger.write_record(child)
    (dispatch_dir / f"{child_id}.status.json").write_text(
        json.dumps({**child, "spawn_state": "none", session_field: session_id}),
        encoding="utf-8",
    )

    assert goalflight_dispatch._record_proves_never_launched(child, []) is True

    mismatch_id = f"{child_id}-mismatch"
    mismatched = {**child, "dispatch_id": mismatch_id}
    _write_journal_proven_never_launched(repo, mismatch_id, "failed")
    goalflight_ledger.write_record(mismatched)
    (dispatch_dir / f"{mismatch_id}.status.json").write_text(
        json.dumps({
            **mismatched,
            "spawn_state": "none",
            session_field: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        }),
        encoding="utf-8",
    )
    assert goalflight_dispatch._record_proves_never_launched(mismatched, []) is False


def test_drop_stale_canonical_failed_row_sidecar_worker_pid_blocks(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "failed-row-sidecar-worker"
    dispatch_dir = repo.parent / "dispatch"
    dispatch_dir.mkdir()
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch_dir))
    record = {
        "dispatch_id": dispatch_id,
        "state": "failed",
        "terminal_state": "failed",
        "project_root": str(repo),
    }
    _write_journal_proven_never_launched(repo, dispatch_id, "failed")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [record])
    assert goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    ) == []

    (dispatch_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps({
            "dispatch_id": dispatch_id,
            "project_root": str(repo),
            "state": "failed",
            "worker_pid": os.getpid(),
        }),
        encoding="utf-8",
    )
    blockers = goalflight_worktree_pool._canonical_checkout_ledger_blockers(
        repo, goalflight_worktree_pool._git_common_dir(repo)
    )
    assert blockers and blockers[0]["liveness"] == "unknown"


def test_drop_stale_canonical_lock_with_only_never_launched_extra_row_succeeds(
    repo: Path,
) -> None:
    dispatch_id = "never-launched-extra-row"
    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="failed",
        observation={"terminal_state": "failed"},
    )
    assert terminal.committed
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-holder")
    goalflight_ledger.write_record({
        "dispatch_id": dispatch_id,
        "state": "failed",
        "terminal_state": "failed",
        "project_root": str(repo),
    })
    detail = goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
    assert "dropped stale canonical lock" in detail
    assert not lock_path.exists()


@pytest.mark.skipif(sys.platform != "darwin", reason="requires Darwin proc_pidinfo")
def test_process_owner_uid_reads_current_process_owner() -> None:
    assert goalflight_compat.process_owner_uid(os.getpid()) == os.getuid()


@pytest.mark.skipif(sys.platform != "darwin", reason="requires Darwin proc_pidinfo")
def test_process_owner_uid_reads_root_owned_pid_when_permitted() -> None:
    owner_uid = goalflight_compat.process_owner_uid(1)
    if owner_uid is None:
        pytest.skip("proc_pidinfo could not read launchd's owner UID")
    assert owner_uid == 0
    assert owner_uid != os.getuid()


def test_drop_stale_canonical_root_refuses_live_nameless_ledger_row(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-nameless")
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [{"state": "running"}])
    monkeypatch.setattr(
        goalflight_ledger, "worker_identity_liveness", lambda *_args, **_kwargs: ("live", "test")
    )
    with pytest.raises(OSError, match="live or unknown ledger worker"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))


@pytest.mark.parametrize(
    "row,liveness",
    [
        ({"state": "complete", "project_root": "{repo}", "worker_cwd": "{repo}", "worker_still_alive": None}, ("dead", "test")),
        ({"state": "complete", "project_root": "{repo}", "worker_cwd": "{repo}", "worker_still_alive": False, "worker_pid": 123, "worker_identity": {"start_token": "old"}}, ("unknown", "test")),
    ],
)
def test_drop_stale_canonical_root_refuses_terminal_worker_unknowns(
    repo: Path,
    monkeypatch: pytest.MonkeyPatch,
    row: dict,
    liveness: tuple[str, str],
) -> None:
    lock_path = _prepare_stale_canonical_lock(repo, "canonical-terminal-unknown")
    record = {key: value.replace("{repo}", str(repo)) if isinstance(value, str) else value for key, value in row.items()}
    monkeypatch.setattr(goalflight_ledger, "read_records", lambda **_kwargs: [record])
    monkeypatch.setattr(
        goalflight_ledger, "worker_identity_liveness", lambda *_args, **_kwargs: liveness
    )
    monkeypatch.setattr(goalflight_compat, "pid_liveness", lambda _pid: True)
    with pytest.raises(OSError, match="live or unknown ledger worker"):
        goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
