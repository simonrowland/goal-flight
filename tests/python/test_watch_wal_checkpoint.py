from __future__ import annotations

import ctypes
import os
import signal
import sqlite3
from pathlib import Path
import struct
import subprocess
import sys
import time

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_watch as watch

_REAL_POPEN = subprocess.Popen


@pytest.fixture
def dispatch_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    state = tmp_path / "codex-state"
    home = state / "dispatch-homes" / "wal-test"
    home.mkdir(parents=True)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(state))
    record = tmp_path / "ledger-record.json"
    record.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        watch.goalflight_ledger,
        "record_path",
        lambda _dispatch_id, create=False: record,
    )
    monkeypatch.setattr(watch.goalflight_ledger, "cmd_finish", lambda _args: 0)
    monkeypatch.setattr(
        watch,
        "_release_terminal_canonical_occupancy_registration",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        watch, "_cleanup_codex_dispatch_home", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        watch.goalflight_cursor, "cleanup_dispatch_data", lambda *_args: None
    )
    monkeypatch.setattr(watch, "_native_process_rows", lambda: [])
    monkeypatch.setattr(
        watch.goalflight_compat,
        "darwin_process_snapshot",
        lambda *, require_complete=False: [],
    )
    monkeypatch.setattr(watch.subprocess, "Popen", lambda *args, **kwargs: None)
    return home


def _wal_database(home: Path) -> tuple[Path, sqlite3.Connection]:
    database = home / "state.sqlite"
    connection = sqlite3.connect(database)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA wal_autocheckpoint=0")
    connection.execute("CREATE TABLE sample (value TEXT)")
    connection.executemany(
        "INSERT INTO sample VALUES (?)", [(str(i),) for i in range(20)]
    )
    connection.commit()
    wal = Path(f"{database}-wal")
    assert wal.is_file() and wal.stat().st_size > 0
    return database, connection


def _finish(home: Path, *, worker_still_alive: bool = False) -> dict | None:
    return watch._finish_existing_ledger(
        "wal-test",
        "complete",
        "finished",
        worker_still_alive=worker_still_alive,
        agent="codex",
        codex_dispatch_home_resolved=True,
        codex_dispatch_home=str(home),
    )


def _checkpoint(home: Path, *, worker_still_alive: bool = False) -> None:
    watch._checkpoint_codex_dispatch_home_wals(
        home,
        dispatch_home_resolved=True,
        agent="codex",
        dispatch_state="complete",
        worker_still_alive=worker_still_alive,
    )


def test_terminal_finalization_schedules_checkpoint_after_ledger_commit(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    finalized = []
    connect_attempts = []
    spawn_calls = []
    real_connect = sqlite3.connect

    def finish(_args):
        finalized.append(True)
        return 0

    def record_connect(*args, **kwargs):
        connect_attempts.append((args, kwargs))
        return real_connect(*args, **kwargs)

    def record_spawn(*args, **kwargs):
        assert finalized
        spawn_calls.append((args, kwargs))

    monkeypatch.setattr(watch.goalflight_ledger, "cmd_finish", finish)
    monkeypatch.setattr(watch.sqlite3, "connect", record_connect)
    monkeypatch.setattr(watch.subprocess, "Popen", record_spawn)

    assert _finish(dispatch_home) is None
    assert finalized == [True]
    assert connect_attempts == []
    assert len(spawn_calls) == 1
    args, kwargs = spawn_calls[0]
    assert args[0][1] == "-c"
    assert str(watch.CHECKPOINT_WALL_TIMEOUT_S) in args[0][2]
    assert kwargs["start_new_session"] is True
    connection.close()


def test_checkpoint_worker_truncates_home_wal(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    monkeypatch.setattr(watch.sys, "platform", "darwin")
    monkeypatch.setattr(watch, "_checkpoint_native_process_rows", lambda: [])
    _checkpoint(dispatch_home)
    wal = dispatch_home / "state.sqlite-wal"
    assert not wal.exists() or wal.stat().st_size == 0
    connection.close()


def test_busy_home_database_is_skipped(dispatch_home: Path) -> None:
    _database, connection = _wal_database(dispatch_home)
    connection.execute("BEGIN IMMEDIATE")
    connection.execute("INSERT INTO sample VALUES ('held')")
    wal = dispatch_home / "state.sqlite-wal"
    before = wal.stat().st_size

    _checkpoint(dispatch_home)
    assert wal.stat().st_size == before
    connection.rollback()
    connection.close()


def test_live_home_does_not_spawn_checkpoint(dispatch_home: Path, monkeypatch) -> None:
    _database, connection = _wal_database(dispatch_home)
    wal = dispatch_home / "state.sqlite-wal"
    before = wal.stat().st_size
    spawn_attempts = []
    monkeypatch.setattr(
        watch.subprocess,
        "Popen",
        lambda *args, **kwargs: spawn_attempts.append((args, kwargs)),
    )

    assert _finish(dispatch_home, worker_still_alive=True) is None
    assert spawn_attempts == []
    assert wal.stat().st_size == before
    connection.close()


def test_checkpoint_helper_live_worker_guard_makes_no_connect_attempts(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    connect_attempts = []
    real_connect = sqlite3.connect

    def record_connect(*args, **kwargs):
        connect_attempts.append((args, kwargs))
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(watch.sqlite3, "connect", record_connect)
    _checkpoint(dispatch_home, worker_still_alive=True)

    assert connect_attempts == []
    connection.close()


def test_codex_process_with_home_database_open_skips_checkpoint(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    wal = dispatch_home / "state.sqlite-wal"
    before = wal.stat().st_size
    monkeypatch.setattr(
        watch, "_checkpoint_native_process_rows", lambda: [(123, 1, "S")]
    )
    monkeypatch.setattr(
        watch.goalflight_compat,
        "process_argv",
        lambda _pid: ["codex", "exec"],
    )
    monkeypatch.setattr(
        watch,
        "_native_open_file_paths",
        lambda _pid: [dispatch_home / "state.sqlite"],
    )

    _checkpoint(dispatch_home)
    assert wal.stat().st_size == before
    connection.close()


def test_checkpoint_error_does_not_change_finalization(
    dispatch_home: Path, monkeypatch
) -> None:
    finalized = []
    spawn_calls = []

    def finish(_args):
        finalized.append(True)
        return 0

    def fail_spawn(*_args, **_kwargs):
        spawn_calls.append(True)
        raise OSError("cannot launch checkpoint worker")

    monkeypatch.setattr(watch.goalflight_ledger, "cmd_finish", finish)
    monkeypatch.setattr(watch.subprocess, "Popen", fail_spawn)

    assert _finish(dispatch_home) is None
    assert finalized == [True]
    assert spawn_calls == [True]


def test_unknown_process_inspection_skips_checkpoint(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    wal = dispatch_home / "state.sqlite-wal"
    before = wal.stat().st_size
    monkeypatch.setattr(
        watch, "_checkpoint_native_process_rows", lambda: [(123, 1, "S")]
    )
    monkeypatch.setattr(watch.goalflight_compat, "process_argv", lambda _pid: None)
    monkeypatch.setattr(watch, "_native_open_file_paths", lambda _pid: None)

    _checkpoint(dispatch_home)

    assert wal.stat().st_size == before
    connection.close()


def test_darwin_incomplete_process_snapshot_skips_checkpoint(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    wal = dispatch_home / "state.sqlite-wal"
    before = wal.stat().st_size
    monkeypatch.setattr(watch.sys, "platform", "darwin")

    strict_calls = []

    def incomplete_snapshot(*, require_complete=False):
        strict_calls.append(require_complete)
        return None

    monkeypatch.setattr(
        watch.goalflight_compat,
        "darwin_process_snapshot",
        incomplete_snapshot,
    )

    _checkpoint(dispatch_home)

    assert strict_calls == [True]
    assert wal.stat().st_size == before
    connection.close()


@pytest.mark.parametrize("byte_count", [0, ctypes.sizeof(ctypes.c_int)])
def test_strict_darwin_snapshot_rejects_failed_or_empty_enumeration(
    monkeypatch, byte_count: int
) -> None:
    class ProcFn:
        argtypes = None
        restype = None

        def __init__(self, impl):
            self.impl = impl

        def __call__(self, *args):
            return self.impl(*args)

    list_calls = []

    def listpids(_process_type, _process_info, _buffer, _size):
        list_calls.append(True)
        return byte_count

    def unexpected_pidinfo(*_args):
        pytest.fail("empty census has no pid")

    libproc = type(
        "Libproc",
        (),
        {
            "proc_listpids": ProcFn(listpids),
            "proc_pidinfo": ProcFn(unexpected_pidinfo),
        },
    )()
    monkeypatch.setattr(watch.goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(watch.ctypes, "CDLL", lambda _path: libproc)

    assert (
        watch.goalflight_compat.darwin_process_snapshot(require_complete=True)
        is None
    )
    assert list_calls == [True]


def test_strict_darwin_snapshot_requires_checkpoint_process_in_census(
    monkeypatch,
) -> None:
    class ProcFn:
        argtypes = None
        restype = None

        def __init__(self, impl):
            self.impl = impl

        def __call__(self, *args):
            return self.impl(*args)

    listed_pid = os.getpid() + 100_000

    def listpids(_process_type, _process_info, buffer, _size):
        buffer[0] = listed_pid
        return ctypes.sizeof(ctypes.c_int)

    def pidinfo(pid, _flavor, _arg, output, size):
        raw = bytearray(size)
        struct.pack_into("=I", raw, 12, pid)
        ctypes.memmove(output, bytes(raw), size)
        return size

    libproc = type(
        "Libproc",
        (),
        {
            "proc_listpids": ProcFn(listpids),
            "proc_pidinfo": ProcFn(pidinfo),
        },
    )()
    monkeypatch.setattr(watch.goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(watch.ctypes, "CDLL", lambda _path: libproc)

    assert (
        watch.goalflight_compat.darwin_process_snapshot(require_complete=True)
        is None
    )


def test_non_darwin_checkpoint_skips_native_process_census(
    dispatch_home: Path, monkeypatch
) -> None:
    _database, connection = _wal_database(dispatch_home)
    connect_attempts = []
    real_connect = sqlite3.connect

    def record_connect(*args, **kwargs):
        connect_attempts.append((args, kwargs))
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(watch.sys, "platform", "linux")
    monkeypatch.setattr(
        watch, "_native_process_rows", lambda: pytest.fail("must not census Linux")
    )
    monkeypatch.setattr(watch.sqlite3, "connect", record_connect)

    _checkpoint(dispatch_home)

    assert connect_attempts == []
    connection.close()


def test_generated_checkpoint_worker_is_killed_at_wall_deadline(
    dispatch_home: Path, monkeypatch, tmp_path: Path
) -> None:
    timeout_s = 3.0
    marker = tmp_path / "checkpoint-stalled"
    processes = []
    spawn_attempts = []
    spawn_errors = []
    monkeypatch.setattr(watch, "CHECKPOINT_WALL_TIMEOUT_S", timeout_s)

    def launch_stalled_worker(command, **kwargs):
        spawn_attempts.append((command, kwargs))
        try:
            command = list(command)
            code = command[2]
            checkpoint_call = "    goalflight_watch._checkpoint_codex_dispatch_home_wals("
            assert checkpoint_call in code
            code = code.replace(
                "import os, signal, sys, threading",
                "import os, signal, sys, threading, time",
            ).replace(
                checkpoint_call,
                f"    open({str(marker)!r}, 'w').close()\n"
                "    time.sleep(10)\n"
                + checkpoint_call,
            )
            command[2] = code
            process = _REAL_POPEN(command, **kwargs)
        except Exception as exc:
            spawn_errors.append(f"{type(exc).__name__}: {exc}")
            raise
        processes.append(process)
        return process

    monkeypatch.setattr(watch.subprocess, "Popen", launch_stalled_worker)
    started = time.monotonic()
    watch._schedule_codex_dispatch_home_wal_checkpoint(
        dispatch_home,
        dispatch_home_resolved=True,
        agent="codex",
        dispatch_state="complete",
        worker_still_alive=False,
    )

    assert len(spawn_attempts) == 1, spawn_errors
    assert len(processes) == 1, spawn_errors
    process = processes[0]
    marker_deadline = started + timeout_s
    while (
        not marker.exists()
        and process.poll() is None
        and time.monotonic() < marker_deadline
    ):
        time.sleep(0.01)
    assert marker.exists(), "worker must reach the deliberately stalled checkpoint"
    assert process.wait(timeout=timeout_s + 0.5) == -signal.SIGKILL
    assert time.monotonic() - started <= timeout_s + 0.5
