#!/usr/bin/env python3
"""Regression tests for file:// dashboard data exports."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("dashboard dispatch refresh test launches POSIX workers")

import contextlib
import datetime as dt
import gzip
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
import pytest


@pytest.fixture(autouse=True)
def enable_dashboard_export(monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_DASHBOARD_EXPORT_ENABLED", "1")

ROOT = Path(__file__).resolve().parents[2]
DISPATCH = ROOT / "scripts" / "goalflight_dispatch.py"
STATUS = ROOT / "scripts" / "goalflight_status.py"
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_ledger  # noqa: E402
import goalflight_dispatch as D  # noqa: E402
import goalflight_journal  # noqa: E402
import goalflight_status as S  # noqa: E402
import goalflight_wake  # noqa: E402


@contextlib.contextmanager
def _isolated_env(tmp: Path):
    old_env = os.environ.copy()
    old_disable_flag = D._DASHBOARD_REFRESH_DISABLE_FLAG
    env = old_env.copy()
    for name in (
        "GOALFLIGHT_DISPATCH_ID",
        "GOALFLIGHT_DISPATCH_SCRIPT",
        "GOALFLIGHT_ISOLATED_TEST_FILE",
        "GOALFLIGHT_PROJECT_ROOT",
        "GOALFLIGHT_PROMPT_FILE",
        "GOALFLIGHT_STEER_FILE",
        "GOALFLIGHT_ALLOW_EXTERNAL_STEER_FILE",
        "GOALFLIGHT_CONTROLLER_SESSION_ID",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
        "GOALFLIGHT_CONTROLLER_PID",
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_PROCESS_ROLE",
        "GOALFLIGHT_LISTENER_SLOTS",
        "GOALFLIGHT_LISTENER_LOW_WATER",
        "GOALFLIGHT_PERSISTENT_BACKUP_SLOTS",
        "GOALFLIGHT_WORKTREE_LOCK_FD",
        "GOALFLIGHT_OCCUPANCY_LOCK_FD",
        "GOALFLIGHT_DISPATCH_DIR",
        "GOALFLIGHT_WAKE_LEDGER",
        "GOALFLIGHT_WAKE_WEBHOOK_URL",
        "GOALFLIGHT_WAKE_WEBHOOK_SECRET",
        "GOALFLIGHT_WAKE_WEBHOOK_AUTH",
        "GOALFLIGHT_WAKE_WEBHOOK_TIMEOUT_S",
    ):
        env.pop(name, None)
    env["GOALFLIGHT_STATE_DIR"] = str(tmp / "state")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOALFLIGHT_CAPACITY_WAIT_S"] = "0"
    env["GOALFLIGHT_CAPACITY_CONF"] = "/dev/null"
    os.environ.clear()
    os.environ.update(env)
    D._DASHBOARD_REFRESH_DISABLE_FLAG = tmp / "dashboard-refresh.disabled"
    try:
        yield env
    finally:
        D._DASHBOARD_REFRESH_DISABLE_FLAG = old_disable_flag
        os.environ.clear()
        os.environ.update(old_env)


def _payload_from_status_js(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    raw = text.split("window.GF_STATUS = ", 1)[1].rsplit(";\n", 1)[0]
    return json.loads(raw)


def _write_ledger_record(
    *,
    project: Path,
    dispatch_id: str,
    status_path: Path,
    tail: Path,
    state: str,
    terminal_state: str,
    task_ids: list[str],
    worker_pid: int | None,
) -> None:
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "test-dispatch",
        "engine": "test-dispatch",
        "shape": "bash",
        "transport": "dispatch",
        "project_root": str(project.resolve()),
        "worker_pid": worker_pid,
        "worker_identity": goalflight_ledger.process_identity(worker_pid),
        "stdout_path": str(tail),
        "status_path": str(status_path),
        "state": state,
        "terminal_state": terminal_state,
        "task_ids": task_ids,
        "started_at": "2026-07-07T00:00:00+00:00",
    }
    if terminal_state != "unknown":
        record["ended_at"] = "2026-07-07T00:01:00+00:00"
    goalflight_ledger.write_record(record)


def _write_raw_ledger_record(record: dict) -> None:
    path = goalflight_ledger.record_path(str(record["dispatch_id"]))
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def test_export_dashboard_writes_schema_valid_running_and_terminal_dispatches() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        (project / "dashboard").mkdir(parents=True)
        with _isolated_env(tmp):
            running_tail = tmp / "running.tail"
            running_tail.write_text("STATUS: running\n" + ("x" * 250) + "\n", encoding="utf-8")
            old_activity = time.time() - 42.0
            os.utime(running_tail, (old_activity, old_activity))
            running_status = tmp / "running.status.json"
            running_status.write_text(
                json.dumps(
                    {
                        "schema": "goalflight.status.v1",
                        "dispatch_id": "running-one",
                        "agent": "test-dispatch",
                        "state": "running",
                        "worker_pid": os.getpid(),
                        "worker_alive": True,
                        "seconds_since_event": 4.25,
                        "tail_path": str(running_tail),
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            _write_ledger_record(
                project=project,
                dispatch_id="running-one",
                status_path=running_status,
                tail=running_tail,
                state="running",
                terminal_state="unknown",
                task_ids=["t-001", "b-001"],
                worker_pid=os.getpid(),
            )

            done_tail = tmp / "done.tail"
            done_tail.write_text(
                "COMPLETE: done-one — finished fixture\n",
                encoding="utf-8",
            )
            done_status = tmp / "done.status.json"
            done_status.write_text(
                json.dumps(
                    {
                        "schema": "goalflight.status.v1",
                        "dispatch_id": "done-one",
                        "agent": "test-dispatch",
                        "state": "complete",
                        "terminal_marker": {
                            "kind": "COMPLETE",
                            "text": "done-one — finished fixture",
                        },
                        "tail_path": str(done_tail),
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            _write_ledger_record(
                project=project,
                dispatch_id="done-one",
                status_path=done_status,
                tail=done_tail,
                state="complete",
                terminal_state="complete",
                task_ids=["t-002"],
                worker_pid=None,
            )

            exported = S.export_dashboard_status(project)
            assert exported == (project / "dashboard" / "status-data.js").resolve()
            payload = _payload_from_status_js(exported)

        assert payload["schema"] == 1
        assert payload["project_root"] == str(project.resolve())
        assert set(payload["counts"]) == {"running", "worker_finished", "worker_failed", "worker_dead", "stalled"}
        assert payload["counts"]["running"] == 1
        assert payload["counts"]["worker_finished"] == 1
        by_id = {row["dispatch_id"]: row for row in payload["dispatches"]}
        assert by_id["running-one"]["task_ids"] == ["t-001", "b-001"]
        assert 40.0 <= by_id["running-one"]["idle_s"] <= 45.0
        assert len(by_id["running-one"]["tail_last_line"]) == 200
        assert by_id["done-one"]["marker"] == {
            "kind": "COMPLETE",
            "text": "done-one — finished fixture",
        }
        # Reconciled liveness verdict for the live-workers lane: running rows
        # are in flight, terminal rows are not (raw state must not decide).
        assert by_id["running-one"]["live"] is True
        assert by_id["done-one"]["live"] is False


def test_export_dashboard_absent_dashboard_dir_is_noop() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        project.mkdir()
        with _isolated_env(tmp) as env:
            proc = subprocess.run(
                [sys.executable, str(STATUS), "--project", str(project), "--export-dashboard"],
                cwd=ROOT,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=30,
            )
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout == ""
        assert not (project / "dashboard" / "status-data.js").exists()


def test_status_data_write_is_atomic_on_replace_failure() -> None:
    with tempfile.TemporaryDirectory() as td:
        dashboard = Path(td)
        target = dashboard / "status-data.js"
        target.write_text("old stable file\n", encoding="utf-8")
        old_replace = S.os.replace

        def fail_replace(_src, _dst):
            raise OSError("synthetic replace failure")

        S.os.replace = fail_replace
        try:
            try:
                S._write_status_data_js(target, {"schema": 1})
            except OSError:
                pass
            else:
                raise AssertionError("expected synthetic replace failure")
        finally:
            S.os.replace = old_replace

        assert target.read_text(encoding="utf-8") == "old stable file\n"
        assert list(dashboard.glob(".status-data.js.*")) == []


def test_dashboard_export_filters_project_before_reconcile_and_reads_ledger_once(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        other = (tmp / "other").resolve()
        calls = {"read_records": 0, "recent_window_days": None}
        reconciled: list[str] = []

        def fake_read_records(*, recent_window_days: int) -> list[dict]:
            calls["read_records"] += 1
            calls["recent_window_days"] = recent_window_days
            return [
                {
                    "schema": goalflight_ledger.SCHEMA,
                    "dispatch_id": "in-project",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(project),
                    "started_at": "2026-07-07T00:00:00+00:00",
                    "task_ids": ["t-001"],
                },
                {
                    "schema": goalflight_ledger.SCHEMA,
                    "dispatch_id": "out-of-project",
                    "agent": "test-dispatch",
                    "state": "worker_dead",
                    "terminal_state": "worker_dead",
                    "project_root": str(other),
                    "started_at": "2026-07-07T00:00:00+00:00",
                    "stdout_path": str(tmp / "other.tail"),
                },
            ]

        def fake_reconcile(record: dict) -> dict:
            reconciled.append(str(record.get("dispatch_id")))
            return record

        monkeypatch.setattr(S.goalflight_ledger, "read_records", fake_read_records)
        monkeypatch.setattr(S, "_reconcile_output_tail_record", fake_reconcile)

        payload = S.dashboard_status_payload(project)

    assert calls["read_records"] == 1
    assert calls["recent_window_days"] == goalflight_ledger.STATUS_RECENT_WINDOW_DAYS
    assert reconciled == ["in-project"]
    assert [row["dispatch_id"] for row in payload["dispatches"]] == ["in-project"]
    assert payload["dispatches"][0]["task_ids"] == ["t-001"]


def test_export_dashboard_parent_deleted_after_precheck_is_noop(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        (project / "dashboard").mkdir(parents=True)
        original_write = S._write_status_data_js

        def delete_parent_then_write(path: Path, payload: dict) -> None:
            shutil.rmtree(path.parent)
            original_write(path, payload)

        with _isolated_env(tmp):
            monkeypatch.setattr(S, "_write_status_data_js", delete_parent_then_write)
            assert S.export_dashboard_status(project) is None
            assert not (project / "dashboard").exists()


def test_last_nonempty_tail_line_multibyte_boundary_drops_leading_replacement() -> None:
    with tempfile.TemporaryDirectory() as td:
        tail = Path(td) / "tail.log"
        tail.write_text("é" * 40000 + "\n", encoding="utf-8")

        line = S._last_nonempty_tail_line(str(tail))

    assert line
    assert not line.startswith("\ufffd")
    assert line.startswith("é")


def test_last_nonempty_tail_line_reads_compressed_tail() -> None:
    with tempfile.TemporaryDirectory() as td:
        tail = Path(td) / "worker.tail"
        with gzip.open(Path(str(tail) + ".gz"), "wb") as stream:
            stream.write(b"older output\nfinal answer\n")

        line = S._last_nonempty_tail_line(str(tail))

    assert line == "final answer"


def test_dashboard_refresh_start_is_singleton_under_concurrent_callers(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        spawned: list[int] = []
        spawn_lock = threading.Lock()

        def identity(pid: int) -> dict | None:
            if int(pid) not in spawned:
                return None
            return {
                "pid": int(pid),
                "lstart": f"started-{pid}",
                "comm": "python3",
                "args": f"{sys.executable} {DISPATCH} dashboard-refresh --project-root {project}",
            }

        class FakePopen:
            def __init__(self, _argv, **_kwargs):
                D.time.sleep(0.02)
                with spawn_lock:
                    self.pid = 9000 + len(spawned) + 1
                    spawned.append(self.pid)

        with _isolated_env(tmp):
            monkeypatch.setattr(D.subprocess, "Popen", FakePopen)
            monkeypatch.setattr(D.goalflight_compat, "pid_alive", lambda pid: int(pid) in spawned)
            monkeypatch.setattr(D.goalflight_ledger, "process_identity", identity)
            errors: list[BaseException] = []

            def start() -> None:
                try:
                    D._start_dashboard_refresh_for_project(project)
                except BaseException as exc:  # pragma: no cover - test failure path
                    errors.append(exc)

            threads = [threading.Thread(target=start) for _ in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=5)

            pidfile, _log = D._dashboard_refresh_paths(project)
            payload = json.loads(pidfile.read_text(encoding="utf-8"))

    assert errors == []
    assert spawned == [9001]
    assert payload["pid"] == 9001
    assert payload["marker"] == D._DASHBOARD_REFRESH_MARKER


def test_dashboard_refresh_wrong_identity_pidfile_is_stale(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        spawned: list[int] = []
        current_pid = os.getpid()
        args = f"{sys.executable} {DISPATCH} dashboard-refresh --project-root {project}"

        def identity(pid: int) -> dict | None:
            pid = int(pid)
            if pid == current_pid:
                return {"pid": pid, "lstart": "current-start", "comm": "python3", "args": args}
            if pid in spawned:
                return {"pid": pid, "lstart": f"spawned-{pid}", "comm": "python3", "args": args}
            return None

        class FakePopen:
            def __init__(self, _argv, **_kwargs):
                self.pid = 9100
                spawned.append(self.pid)

        with _isolated_env(tmp):
            pidfile, _log = D._dashboard_refresh_paths(project)
            pidfile.parent.mkdir(parents=True, exist_ok=True)
            pidfile.write_text(
                json.dumps(
                    {
                        "schema": 1,
                        "marker": D._DASHBOARD_REFRESH_MARKER,
                        "subcommand": D._DASHBOARD_REFRESH_SUBCOMMAND,
                        "pid": current_pid,
                        "identity": {
                            "pid": current_pid,
                            "lstart": "old-reused-start",
                            "comm": "python3",
                            "args": args,
                        },
                        "project_root": str(project),
                        "project_key": D._dashboard_refresh_key(project),
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            monkeypatch.setattr(D.subprocess, "Popen", FakePopen)
            monkeypatch.setattr(D.goalflight_compat, "pid_alive", lambda pid: int(pid) == current_pid or int(pid) in spawned)
            monkeypatch.setattr(D.goalflight_ledger, "process_identity", identity)

            D._start_dashboard_refresh_for_project(project)
            payload = json.loads(pidfile.read_text(encoding="utf-8"))

    assert spawned == [9100]
    assert payload["pid"] == 9100


def test_dashboard_refresh_liveness_ignores_stale_queued_rows_but_display_count_stays() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        old = (
            dt.datetime.now(dt.timezone.utc)
            - dt.timedelta(seconds=D._DASHBOARD_REFRESH_QUEUED_GRACE_S + 60)
        ).isoformat(timespec="seconds")
        with _isolated_env(tmp):
            _write_raw_ledger_record(
                {
                    "schema": goalflight_ledger.SCHEMA,
                    "dispatch_id": "stale-queued",
                    "agent": "test-dispatch",
                    "engine": "test-dispatch",
                    "shape": "bash",
                    "transport": "dispatch",
                    "project_root": str(project),
                    "state": "queued",
                    "terminal_state": "unknown",
                    "started_at": old,
                    "updated_at": old,
                }
            )
            payload = S.dashboard_status_payload(project)
            live = D._dashboard_project_has_live_dispatch(project)

    assert payload["counts"]["running"] == 1
    assert live is False


def test_dashboard_project_liveness_reads_recent_window(monkeypatch, tmp_path: Path) -> None:
    project = (tmp_path / "project").resolve()
    project.mkdir()
    calls: list[int] = []
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

    def bounded_read_records(*, recent_window_days: int) -> list[dict]:
        calls.append(recent_window_days)
        return [
            {
                "schema": goalflight_ledger.SCHEMA,
                "dispatch_id": "recent-queued",
                "project_root": str(project),
                "state": "queued",
                "terminal_state": "unknown",
                "started_at": now,
            }
        ]

    monkeypatch.setattr(D.goalflight_ledger, "read_records", bounded_read_records)

    assert D._dashboard_project_has_live_dispatch(project) is True
    assert calls == [goalflight_ledger.STATUS_RECENT_WINDOW_DAYS]


def test_dashboard_refresh_liveness_is_unknown_without_queued_timestamp() -> None:
    for started_at in (None, "not-a-timestamp"):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            project = (tmp / "project").resolve()
            record = {
                "schema": goalflight_ledger.SCHEMA,
                "dispatch_id": "queued-without-time",
                "project_root": str(project),
                "state": "queued",
                "terminal_state": "unknown",
            }
            if started_at is not None:
                record["started_at"] = started_at

            with _isolated_env(tmp):
                _write_raw_ledger_record(record)
                assert D._dashboard_project_has_live_dispatch(project) is None


def test_dashboard_refresh_loop_honors_absolute_lifetime(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        project = (Path(td) / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        exports: list[Path] = []
        ticks = iter([0.0, 11.0])

        monkeypatch.setattr(D, "_dashboard_refresh_disabled", lambda: False)
        monkeypatch.setattr(D, "_export_dashboard_status_for_project", lambda root: exports.append(root))
        monkeypatch.setattr(D, "_dashboard_project_has_live_dispatch", lambda _root: True)
        monkeypatch.setattr(D.time, "monotonic", lambda: next(ticks))
        monkeypatch.setattr(
            D.time,
            "sleep",
            lambda _seconds: (_ for _ in ()).throw(AssertionError("sleep should not run after lifetime expiry")),
        )

        assert D._dashboard_refresh_loop(project, interval_s=1, max_lifetime_s=10) == 0

    assert exports == [project]


def test_dashboard_refresh_loop_retries_one_failed_ledger_read(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        record = {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "refresh-read-retry",
            "agent": "test-dispatch",
            "engine": "test-dispatch",
            "shape": "bash",
            "transport": "dispatch",
            "project_root": str(project),
            "state": "running",
            "terminal_state": "unknown",
            "started_at": now,
            "updated_at": now,
        }
        exports: list[Path] = []
        sleeps: list[float] = []

        with _isolated_env(tmp):
            _write_raw_ledger_record(record)
            real_read_records = goalflight_ledger.read_records
            reads = 0

            def flaky_read(*args: object, **kwargs: object) -> list[dict]:
                nonlocal reads
                reads += 1
                if reads == 1:
                    raise OSError("ledger busy")
                return real_read_records(*args, **kwargs)

            def finish_during_retry(seconds: float) -> None:
                sleeps.append(seconds)
                record.update(
                    {
                        "state": "complete",
                        "terminal_state": "complete",
                        "ended_at": goalflight_ledger.utc_now(),
                        "updated_at": goalflight_ledger.utc_now(),
                    }
                )
                _write_raw_ledger_record(record)

            monkeypatch.setattr(D, "_dashboard_refresh_disabled", lambda: False)
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", exports.append)
            monkeypatch.setattr(goalflight_ledger, "read_records", flaky_read)
            monkeypatch.setattr(D.time, "sleep", finish_during_retry)

            assert D._dashboard_refresh_loop(
                project, interval_s=1, max_lifetime_s=10
            ) == 0

    assert reads == 2
    assert sleeps == [1.0]
    assert exports == [project, project]


def test_dashboard_refresh_loop_exits_after_readable_no_live_scan(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()
        (project / "dashboard").mkdir(parents=True)
        exports: list[Path] = []

        with _isolated_env(tmp):
            monkeypatch.setattr(D, "_dashboard_refresh_disabled", lambda: False)
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", exports.append)
            monkeypatch.setattr(
                D.time,
                "sleep",
                lambda _seconds: (_ for _ in ()).throw(
                    AssertionError("readable no-live scan must exit without sleeping")
                ),
            )

            assert D._dashboard_refresh_loop(
                project, interval_s=1, max_lifetime_s=10
            ) == 0

    assert exports == [project]


def test_dashboard_project_liveness_is_unknown_for_unreadable_row() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()

        with _isolated_env(tmp):
            path = goalflight_ledger.record_path("unreadable-row", create=True)
            path.write_text("{", encoding="utf-8")

            assert D._dashboard_project_has_live_dispatch(project) is None


def test_dashboard_project_liveness_is_unknown_for_ambiguous_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = (tmp / "project").resolve()

        with _isolated_env(tmp):
            _write_raw_ledger_record(
                {
                    "schema": goalflight_ledger.SCHEMA,
                    "dispatch_id": "ambiguous-row",
                    "project_root": str(project),
                    "state": "running",
                    "terminal_state": "unknown",
                }
            )

            assert D._dashboard_project_has_live_dispatch(project) is None


def test_dashboard_project_liveness_live_wins_over_invalid_row() -> None:
    for invalid_id, live_id in (
        ("a-invalid", "z-live"),
        ("z-invalid", "a-live"),
    ):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            project = (tmp / "project").resolve()

            with _isolated_env(tmp):
                _write_raw_ledger_record(
                    {
                        "schema": goalflight_ledger.SCHEMA,
                        "dispatch_id": invalid_id,
                        "project_root": str(project),
                        "state": [],
                    }
                )
                assert D._dashboard_project_has_live_dispatch(project) is None

                _write_raw_ledger_record(
                    {
                        "schema": goalflight_ledger.SCHEMA,
                        "dispatch_id": live_id,
                        "project_root": str(project),
                        "state": "running",
                        "terminal_state": "unknown",
                        "worker_pid": os.getpid(),
                        "worker_identity": goalflight_ledger.process_identity(
                            os.getpid()
                        ),
                    }
                )
                assert D._dashboard_project_has_live_dispatch(project) is True


def test_dashboard_project_liveness_handles_unscoped_records_conservatively() -> None:
    worker_pid = os.getpid()
    worker_identity = goalflight_ledger.process_identity(worker_pid)

    for dispatch_id, fields, expected in (
        (
            "unscoped-live",
            {
                "state": "running",
                "worker_pid": worker_pid,
                "worker_identity": worker_identity,
            },
            None,
        ),
        ("unscoped-ambiguous", {"state": "running"}, None),
        ("unscoped-terminal", {"state": "complete"}, False),
        (
            "other-project-live",
            {
                "state": "running",
                "project_root": "/different/project",
                "worker_pid": worker_pid,
                "worker_identity": worker_identity,
            },
            False,
        ),
    ):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            project = (tmp / "project").resolve()
            record = {
                "schema": goalflight_ledger.SCHEMA,
                "dispatch_id": dispatch_id,
                "terminal_state": "unknown",
                **fields,
            }

            with _isolated_env(tmp):
                _write_raw_ledger_record(record)
                assert D._dashboard_project_has_live_dispatch(project) is expected


def test_foreground_dispatch_refreshes_dashboard_status_data() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        (project / "dashboard").mkdir(parents=True)
        subprocess.run(["git", "init", "--quiet"], cwd=project, check=True)
        subprocess.run(
            ["git", "config", "user.name", "Goal Flight Test"],
            cwd=project,
            check=True,
        )
        subprocess.run(
            ["git", "config", "user.email", "goalflight-test@example.invalid"],
            cwd=project,
            check=True,
        )
        with _isolated_env(tmp) as env:
            label = "dashboard-export-test"
            authority = goalflight_journal.open_or_create_journal(project)
            principal = goalflight_ledger.process_identity(os.getpid())
            assert principal is not None
            claim = authority.claim_or_renew_lease(label, principal=principal)
            assert claim.committed and claim.value is not None
            holder = goalflight_wake.register_lease_holder(
                project,
                controller_label=label,
                lease_nonce=claim.value.nonce,
            )
            env.update(
                {
                    "GOALFLIGHT_CONTROLLER_LABEL": label,
                    "GOALFLIGHT_CONTROLLER_PID": str(os.getpid()),
                    "GOALFLIGHT_CONTROLLER_LEASE_NONCE": claim.value.nonce,
                }
            )
            worker_code = (
                "import time; "
                "print('STATUS: dashboard worker running', flush=True); "
                "time.sleep(0.3); "
                "print('COMPLETE: dashboard-watch — dashboard worker done', flush=True)"
            )
            try:
                proc = subprocess.run(
                    [
                        sys.executable,
                        str(DISPATCH),
                        "--agent",
                        "test-dispatch",
                        "--unregistered-forced",
                        "--dispatch-id",
                        "dashboard-watch",
                        "--cwd",
                        str(project),
                        "--in-place",
                        "--tail",
                        str(tmp / "dashboard-watch.tail"),
                        "--status-json",
                        str(tmp / "dashboard-watch.status.json"),
                        "--poll-secs",
                        "0.1",
                        "--max-idle-secs",
                        "5",
                        "--foreground",
                        "--",
                        sys.executable,
                        "-c",
                        worker_code,
                    ],
                    cwd=ROOT,
                    env=env,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=30,
                )
            finally:
                holder.close()
            assert proc.returncode == 0, (proc.stdout, proc.stderr)
            projects_index = tmp / "task-store" / "projects.json"
            assert not projects_index.exists(), "temporary checkout must not be registered"
            payload = _payload_from_status_js(project / "dashboard" / "status-data.js")

        row = next(row for row in payload["dispatches"] if row["dispatch_id"] == "dashboard-watch")
        assert row["task_ids"] == []
        assert row["tail_last_line"] == "COMPLETE: dashboard-watch — dashboard worker done"
        assert payload["counts"]["worker_finished"] == 1


def test_kill_switch_stops_spawning_and_drains_running_refreshers(
    tmp_path, monkeypatch
) -> None:
    """The operator kill switch must both prevent spawn and end a live loop.

    Killing the daemons by pid is not enough on its own: any controller that
    dispatches next respawns one. The flag is checked in both places so an
    already-running refresher exits at its next cycle without being hunted.
    """
    project_root = tmp_path / "proj"
    (project_root / "dashboard").mkdir(parents=True)
    flag = tmp_path / "disabled"
    monkeypatch.setattr(D, "_DASHBOARD_REFRESH_DISABLE_FLAG", flag)

    spawned: list[list[str]] = []
    real_popen = D.subprocess.Popen

    class _FakeProc:
        pid = 424242

    def _fake_popen(argv, *a, **k):
        # Intercept only the refresher spawn. Other Popen users run underneath
        # this code path (process_identity shells out to ps), and swallowing
        # those would make the test pass for the wrong reason.
        if list(argv)[2:3] == [D._DASHBOARD_REFRESH_SUBCOMMAND]:
            spawned.append(list(argv))
            return _FakeProc()
        return real_popen(argv, *a, **k)

    monkeypatch.setattr(D.subprocess, "Popen", _fake_popen)

    # Absent flag: the spawn path is reached (it gets as far as Popen).
    D._start_dashboard_refresh_for_project(project_root)
    assert spawned, "expected a refresher spawn attempt while the flag is absent"

    # Present flag: no new refresher is started.
    spawned.clear()
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text("off\n", encoding="utf-8")
    D._start_dashboard_refresh_for_project(project_root)
    assert spawned == [], "kill switch must prevent a refresher spawn"

    # Present flag: a loop that is already running returns instead of working.
    exported: list[Path] = []
    monkeypatch.setattr(
        D, "_export_dashboard_status_for_project", lambda root: exported.append(root)
    )
    rc = D._dashboard_refresh_loop(project_root, interval_s=15.0)
    assert rc == 0
    assert exported == [], "a running refresher must drain without another export"

    # Removing the flag restores the loop's normal work.
    flag.unlink()
    monkeypatch.setattr(D, "_dashboard_project_has_live_dispatch", lambda root: False)
    assert D._dashboard_refresh_loop(project_root, interval_s=15.0) == 0
    assert exported == [project_root], "clearing the flag must restore exports"
