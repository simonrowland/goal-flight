#!/usr/bin/env python3
"""Regression tests for draining the pre-existing dispatch backlog."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("dispatch queue tests launch POSIX bash workers")

import argparse
import contextlib
import datetime as dt
import io
import json
import os
import shlex
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DISPATCH = ROOT / "scripts" / "goalflight_dispatch.py"
STATUS = ROOT / "scripts" / "goalflight_status.py"
CAPACITY = ROOT / "scripts" / "goalflight_capacity.py"
FAKE_ACP_AGENT = ROOT / "tests" / "fixtures" / "acp_fake_agent.py"
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_adapter_readiness as adapter_readiness  # noqa: E402
import goalflight_dispatch as D  # noqa: E402
import goalflight_journal as journal  # noqa: E402
import goalflight_ledger as ledger  # noqa: E402
import goalflight_wake as wake  # noqa: E402


def _env(tmp: Path) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_0": "user.name",
            "GIT_CONFIG_VALUE_0": "Dispatch Queue Test",
            "GIT_CONFIG_KEY_1": "user.email",
            "GIT_CONFIG_VALUE_1": "dispatch-queue-test@example.invalid",
        }
    )
    state = tmp / "state"
    env["GOALFLIGHT_STATE_DIR"] = str(state)
    # Autouse isolation pins GOALFLIGHT_DISPATCH_DIR to pytest's tmp_path.
    # Tests here own a separate TemporaryDirectory; without this override the
    # watcher writes pytest's tree and shutdown waits on an empty file.
    env["GOALFLIGHT_DISPATCH_DIR"] = str(state / "dispatch")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal-state")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOALFLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOALFLIGHT_CAPACITY_CONF"] = "/dev/null"
    env["GOALFLIGHT_CAPACITY_WAIT_S"] = "0"
    env.pop("GOALFLIGHT_WORKTREE_LOCK_FD", None)
    env.pop("GOALFLIGHT_OCCUPANCY_LOCK_FD", None)
    return env


def _run(cmd: list[str], env: dict[str, str], *, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=Path(env["GOALFLIGHT_STATE_DIR"]).parent,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )


_ASYNC_WAIT_TIMEOUT_S = 30.0


def _wait_for(predicate, *, timeout: float = _ASYNC_WAIT_TIMEOUT_S) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.1)
    return bool(predicate())


def _wait_for_dispatch_shutdown(
    env: dict[str, str],
    dispatch_id: str,
    status_path: Path,
    *,
    watcher: bool = True,
    timeout: float = _ASYNC_WAIT_TIMEOUT_S,
) -> None:
    """Wait until a detached test dispatch has no writers left under its tmp tree."""
    deadline = time.monotonic() + timeout
    last_status: dict = {}

    def remaining() -> float:
        return max(0.0, deadline - time.monotonic())

    def status_with_worker() -> bool:
        nonlocal last_status
        try:
            payload = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        if not isinstance(payload, dict) or not payload.get("worker_pid"):
            return False
        last_status = payload
        return True

    assert _wait_for(status_with_worker, timeout=remaining()), (
        f"{dispatch_id} never recorded its worker pid; last_status={last_status!r}"
    )
    worker_pid = int(last_status["worker_pid"])
    assert _wait_for(
        lambda: not D.goalflight_compat.pid_alive(worker_pid),
        timeout=remaining(),
    ), f"{dispatch_id} worker pid {worker_pid} outlived the test timeout"

    def terminal_status() -> bool:
        nonlocal last_status
        try:
            payload = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        if not isinstance(payload, dict):
            return False
        last_status = payload
        return payload.get("state") == "complete" and payload.get("worker_alive") is not True

    assert _wait_for(terminal_status, timeout=remaining()), (
        f"{dispatch_id} did not reach terminal status after worker exit; "
        f"last_status={last_status!r}"
    )
    if not watcher:
        return

    dispatch_dir = (env.get("GOALFLIGHT_DISPATCH_DIR") or "").strip()
    watcher_log = (
        Path(dispatch_dir) if dispatch_dir else Path(env["GOALFLIGHT_STATE_DIR"]) / "dispatch"
    ) / f"{dispatch_id}.watcher.log"
    last_watcher: dict = {}

    def watcher_finished() -> bool:
        nonlocal last_watcher
        try:
            lines = watcher_log.read_text(encoding="utf-8").splitlines()
            payload = json.loads(lines[-1])
        except (OSError, IndexError, json.JSONDecodeError):
            return False
        if not isinstance(payload, dict):
            return False
        last_watcher = payload
        return payload.get("state") == "complete"

    assert _wait_for(watcher_finished, timeout=remaining()), (
        f"{dispatch_id} watcher did not finish its terminal write; "
        f"last_watcher={last_watcher!r}"
    )


def _status(env: dict[str, str]) -> dict:
    proc = _run([sys.executable, str(STATUS), "--json"], env)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def _record(payload: dict, dispatch_id: str) -> dict | None:
    for row in payload["dispatch"].get("records", []):
        if row.get("dispatch_id") == dispatch_id:
            return row
    return None


def _write_fake_codex_acp(tmp: Path) -> Path:
    wrapper = tmp / "codex-acp"
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        f"exec {shlex.quote(sys.executable)} {shlex.quote(str(FAKE_ACP_AGENT))}\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return wrapper


def _drain_args(queue: Path, *, limit: int = 0) -> argparse.Namespace:
    return argparse.Namespace(
        queue_dir=str(queue),
        capacity_wait_s=0.0,
        claim_stale_s=D.QUEUE_CLAIM_STALE_S,
        limit=limit,
    )


def _dead_producer_fields(*, at: str | None = None) -> dict:
    stamp = at or D.goalflight_ledger.utc_now()
    pid = 99_999_991
    return {
        "queue_worker_pid": pid,
        "queue_worker_identity": {"pid": pid},
        "queue_worker_pgid": pid,
        "queue_worker_group_leader_identity": {"pid": pid},
        "queue_worker_identity_snapshot_at": stamp,
        "queue_producer_group_contract": True,
        "queue_producer_group_contract_enforced": True,
        "queue_tail_flock_contract": True,
    }


@contextlib.contextmanager
def _process_snapshot(rows: list[dict] | None):
    original = D._process_snapshot
    D._process_snapshot = lambda: rows
    try:
        yield
    finally:
        D._process_snapshot = original


@contextlib.contextmanager
def _sleeping_worker():
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    original_identity_matches = D.goalflight_ledger.identity_matches

    def identity_matches(record: dict) -> tuple[bool, str]:
        pid = record.get("worker_pid") or record.get("controller_pid")
        if str(pid or "") == str(proc.pid) and proc.poll() is None:
            return True, "fixture_live_worker"
        return original_identity_matches(record)

    D.goalflight_ledger.identity_matches = identity_matches
    try:
        yield proc
    finally:
        D.goalflight_ledger.identity_matches = original_identity_matches
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)


def _write_queue_entry(
    queue: Path,
    dispatch_id: str,
    *,
    filename: str,
    priority: str | None = "normal",
    created_at: str = "2026-01-01T00:00:00+00:00",
) -> Path:
    project_root = queue.parent.parent
    request = {
        "agent": "test-dispatch",
        "priority": priority,
        "cwd": str(project_root),
        "tail": str(queue.parent.parent / f"{dispatch_id}.tail"),
        "status_json": str(queue.parent.parent / f"{dispatch_id}.status.json"),
    }
    if priority is None:
        request.pop("priority")
    path = queue / f"{filename}.json"
    D._write_json_atomic(
        path,
        {
            "schema": D.DISPATCH_QUEUE_SCHEMA,
            "state": "queued",
            "dispatch_id": dispatch_id,
            "agent": "test-dispatch",
            "shape": "bash",
            "project_root": str(project_root),
            "process_cwd": str(project_root),
            "created_at": created_at,
            "updated_at": created_at,
            "queue_path": str(path),
            "dispatch_argv": [
                "--agent",
                "test-dispatch",
                "--dispatch-id",
                dispatch_id,
                "--tail",
                str(queue.parent.parent / f"{dispatch_id}.tail"),
                "--status-json",
                str(queue.parent.parent / f"{dispatch_id}.status.json"),
                "--cwd",
                str(project_root),
                "--",
                sys.executable,
                "-c",
                f"print('COMPLETE: {dispatch_id} — queued test')",
            ],
            "request": request,
        },
    )
    return path


@contextlib.contextmanager
def _record_drain_launch_order(order: list[str]):
    old_run = D.subprocess.run

    def fake_run(argv, **_kwargs):
        argv = list(argv)
        try:
            dispatch_id = argv[argv.index("--dispatch-id") + 1]
            queue_launch_token = argv[argv.index("--queue-launch-token") + 1]
            project_root = argv[argv.index("--cwd") + 1]
        except (ValueError, IndexError):
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
        order.append(dispatch_id)
        D.goalflight_ledger.write_record(
            {
                "schema": D.goalflight_ledger.SCHEMA,
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "engine": "test-dispatch",
                "shape": "bash",
                "transport": "dispatch",
                "project_root": project_root,
                "worker_pid": os.getpid(),
                "worker_identity": D.goalflight_ledger.process_identity(os.getpid()),
                "stdout_path": str(ROOT / "test.tail"),
                "status_path": str(ROOT / "test.status.json"),
                "state": "running",
                "terminal_state": "unknown",
                "queue_launch_token": queue_launch_token,
                "started_at": D.goalflight_ledger.utc_now(),
            }
        )
        return subprocess.CompletedProcess(argv, 0, stdout=f"DISPATCH-LAUNCHED {dispatch_id}\n", stderr="")

    D.subprocess.run = fake_run
    try:
        yield
    finally:
        D.subprocess.run = old_run


@contextlib.contextmanager
def _isolated_completion_authority(tmp: Path):
    old_env = os.environ.copy()
    try:
        os.environ.clear()
        os.environ.update(_env(tmp))
        yield
    finally:
        os.environ.clear()
        os.environ.update(old_env)


def _linked_task_entry(tmp: Path, dispatch_id: str, *, created_at: str) -> dict:
    return {
        "schema": D.DISPATCH_QUEUE_SCHEMA,
        "state": "queued",
        "dispatch_id": dispatch_id,
        "agent": "test-dispatch",
        "shape": "bash",
        "project_root": str(tmp),
        "created_at": created_at,
        "task_ids": ["t-b212"],
        "request": {"cwd": str(tmp), "task_ids": ["t-b212"]},
    }


def _write_completed_task(tmp: Path, *, done_at: str) -> None:
    import goalflight_task

    store = goalflight_task.TaskStore(tmp)
    store.docs_dir.mkdir(parents=True, exist_ok=True)
    store.tasks_path.write_text(
        json.dumps(
            {
                "id": "t-b212",
                "kind": "task",
                "title": "completion ordering fixture",
                "blocked_by": [],
                "links": [],
                "tags": [],
                "done": True,
                "created_at": "2025-01-01T00:00:00+00:00",
                "created_by": "test",
                "done_at": done_at,
                "closed_at": done_at,
            }
        )
        + "\n",
        encoding="utf-8",
    )


def test_terminal_ended_at_uses_first_journal_commit_and_is_write_once() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            dispatch_id = "terminal-time-authority"
            status_path = tmp / "terminal-time.status.json"
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "agent": "test-dispatch",
                    "state": "running",
                    "terminal_state": "unknown",
                    "project_root": str(tmp),
                    "status_path": str(status_path),
                    "started_at": "2026-01-01T00:00:00+00:00",
                }
            )
            first = D.goalflight_ledger.commit_terminal_authority(
                {
                    "dispatch_id": dispatch_id,
                    "project_root": str(tmp),
                },
                state="complete",
                reason=None,
                worker_still_alive=False,
            )
            assert first.committed and first.value is not None
            first_terminal_at = first.value.terminal_at
            status_path.write_text(
                json.dumps(
                    {
                        "dispatch_id": dispatch_id,
                        "state": "complete",
                        "terminal_state": "complete",
                    }
                ),
                encoding="utf-8",
            )

            original_utc_now = D.goalflight_ledger.utc_now
            D.goalflight_ledger.utc_now = lambda: "2099-01-01T00:00:00+00:00"
            try:
                reconciled = D.goalflight_ledger.reconcile_terminal_outbox(
                    tmp,
                    messages_dir=tmp / "messages",
                )
            finally:
                D.goalflight_ledger.utc_now = original_utc_now

            assert reconciled["already_terminal"] == 1, reconciled
            record_path = D.goalflight_ledger.record_path(dispatch_id)
            projected = json.loads(record_path.read_text(encoding="utf-8"))
            assert projected["ended_at"] == first_terminal_at, projected

            attempted_rewrite = dict(projected)
            attempted_rewrite["ended_at"] = "2100-01-01T00:00:00+00:00"
            D.goalflight_ledger.write_record(attempted_rewrite)
            preserved = json.loads(record_path.read_text(encoding="utf-8"))
            assert preserved["ended_at"] == first_terminal_at, preserved


def test_prior_ledger_completion_does_not_supersede_deliberate_follow_up() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "earlier-round",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp),
                    "task_ids": ["t-b212"],
                    "started_at": "2026-01-01T00:00:00+00:00",
                    "ended_at": "2026-01-01T01:00:00+00:00",
                }
            )
            entry = _linked_task_entry(
                tmp,
                "deliberate-follow-up",
                created_at="2026-01-02T00:00:00+00:00",
            )

            assert D._entry_completion_authority(entry, {}) is None


def test_same_time_ledger_completion_defers_ambiguous_ordering() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "winning-round",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp),
                    "task_ids": ["t-b212"],
                    "started_at": "2026-01-02T00:00:00+00:00",
                    "ended_at": "2026-01-02T01:00:00+00:00",
                }
            )
            entry = _linked_task_entry(
                tmp,
                "queued-duplicate",
                created_at="2026-01-02T01:00:00+00:00",
            )

            decision = D._entry_completion_authority(entry, {})

            assert decision is not None
            assert decision["state"] == "deferred"
            assert decision["reason"] == "completion_authority_indeterminate"


def test_same_time_completion_deferral_is_bounded_then_restores_for_launch() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            completed_at = "2026-01-02T01:00:00+00:00"
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "same-time-prior-completion",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp),
                    "task_ids": ["t-b212"],
                    "started_at": "2026-01-02T00:00:00+00:00",
                    "ended_at": completed_at,
                }
            )
            entry = {
                **_linked_task_entry(
                    tmp,
                    "same-time-bounded-deferral",
                    created_at=completed_at,
                ),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "queue_launch_token": "same-time-token",
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / "same-time.tail"),
                    "task_ids": ["t-b212"],
                },
            }
            claim = queue / f"{entry['dispatch_id']}.json.claimed-1"
            claim.write_text(json.dumps(entry), encoding="utf-8")

            first = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert first["pending_launch"] == 1, first
            deferred = json.loads(claim.read_text(encoding="utf-8"))
            assert deferred["completion_authority_deferral_count"] == 1, deferred
            assert not (queue / f"{entry['dispatch_id']}.json").exists()

            second = D._recover_claimed_queue_entries(queue, stale_s=0)
            restored_path = queue / f"{entry['dispatch_id']}.json"
            assert second["restored"] == 1, second
            assert restored_path.exists()
            restored = json.loads(restored_path.read_text(encoding="utf-8"))
            assert restored["state"] == "queued", restored
            assert restored["completion_authority_deferral_count"] == 1, restored
            assert restored["claim_recovery_count"] == 1, restored
            assert not claim.exists()


def test_authority_read_failure_never_uses_equality_escape_and_surfaces() -> None:
    import goalflight_task

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            entry = {
                **_linked_task_entry(
                    tmp,
                    "permanently-unreadable-authority",
                    created_at="2026-01-02T01:00:00+00:00",
                ),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "queue_launch_token": "unreadable-authority-token",
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / "unreadable-authority.tail"),
                    "task_ids": ["t-b212"],
                },
            }
            claim = queue / f"{entry['dispatch_id']}.json.claimed-1"
            claim.write_text(json.dumps(entry), encoding="utf-8")
            original_load = goalflight_task.TaskStore.load_items
            goalflight_task.TaskStore.load_items = lambda *_args, **_kwargs: (
                _ for _ in ()
            ).throw(OSError("injected permanent task-store failure"))
            try:
                for _attempt in range(D.MAX_COMPLETION_AUTHORITY_DEFERRALS + 2):
                    result = D._recover_claimed_queue_entries(queue, stale_s=0)
                    assert result["restored"] == 0, result
                    assert result["pending_launch"] == 1, result
                    assert any(
                        detail.get("reason") == "completion_authority_unavailable"
                        for detail in result["pending_reasons"]
                    ), result
                    parked = json.loads(claim.read_text(encoding="utf-8"))
                    assert "completion_authority_deferral_count" not in parked, parked
                    assert not (queue / f"{entry['dispatch_id']}.json").exists()
            finally:
                goalflight_task.TaskStore.load_items = original_load


def test_authority_park_visible_on_claim_status_drain_and_unparks() -> None:
    """A dead store must park out loud, and restore must not invent a race.

    Round 4 parked on `completion_authority_unavailable` but left the reason in
    a recover return value. Claim files, status.json, and drain `details` were
    silent, so a parked entry looked stuck. Restore-after-capacity then labeled
    that park a race it never observed.
    """
    import goalflight_task

    def _unreadable_load(*_args, **_kwargs):
        raise OSError("injected permanent task-store failure")

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            status_path = tmp / "parked-recover.status.json"
            status_path.write_text(
                json.dumps({"state": "queued", "reason": "dispatch_queue"}),
                encoding="utf-8",
            )
            recover_id = "park-visible-recover"
            recover_entry = {
                **_linked_task_entry(
                    tmp,
                    recover_id,
                    created_at="2026-01-02T01:00:00+00:00",
                ),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "queue_launch_token": "park-visible-recover-token",
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{recover_id}.tail"),
                    "status_json": str(status_path),
                    "task_ids": ["t-b212"],
                },
            }
            recover_claim = queue / f"{recover_id}.json.claimed-1"
            recover_claim.write_text(json.dumps(recover_entry), encoding="utf-8")

            drain_id = "park-visible-drain"
            drain_path = _write_queue_entry(queue, drain_id, filename=drain_id)
            drain_entry = json.loads(drain_path.read_text(encoding="utf-8"))
            drain_entry["project_root"] = str(tmp)
            drain_entry["task_ids"] = ["t-b212"]
            drain_entry["request"]["cwd"] = str(tmp)
            drain_entry["request"]["task_ids"] = ["t-b212"]
            D._write_json_atomic(drain_path, drain_entry)

            original_load = goalflight_task.TaskStore.load_items
            original_run = D.subprocess.run
            original_release = D._release_stale_capacity_for_drain
            original_hook = D._run_drain_prelaunch_hook
            goalflight_task.TaskStore.load_items = _unreadable_load
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            def refuse_dispatch_only(argv, **kwargs):
                if any(Path(str(arg)).name == "goalflight_dispatch.py" for arg in argv):
                    return subprocess.CompletedProcess(
                        argv,
                        2,
                        stdout="blocked_capacity\n",
                        stderr="",
                    )
                return original_run(argv, **kwargs)

            D.subprocess.run = refuse_dispatch_only
            try:
                recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
                assert recovered["restored"] == 0, recovered
                assert recovered["pending_launch"] >= 1, recovered
                parked = json.loads(recover_claim.read_text(encoding="utf-8"))
                assert parked.get("reason") == "completion_authority_unavailable", parked
                assert parked.get("unpark_event") == "completion_authority_readable", parked
                assert "completion_authority_deferral_count" not in parked, parked
                status = json.loads(status_path.read_text(encoding="utf-8"))
                assert status.get("reason") == "completion_authority_unavailable", status
                assert status.get("unpark_event") == "completion_authority_readable", status

                args = _drain_args(queue)
                args.claim_stale_s = 0
                payload = D._drain_queue_once(args)
            finally:
                D.subprocess.run = original_run
                D._release_stale_capacity_for_drain = original_release
                D._run_drain_prelaunch_hook = original_hook
                goalflight_task.TaskStore.load_items = original_load

            details = payload.get("details") or []
            reasons = [str(row.get("reason") or "") for row in details]
            assert "completion_authority_unavailable" in reasons, payload
            assert all("raced" not in reason for reason in reasons), payload
            by_id = {str(row.get("dispatch_id")): row for row in details}
            recover_row = by_id.get(recover_id)
            drain_row = by_id.get(drain_id)
            assert recover_row is not None, payload
            assert recover_row["reason"] == "completion_authority_unavailable", recover_row
            assert recover_row.get("unpark_event") == "completion_authority_readable", recover_row
            assert drain_row is not None, payload
            assert drain_row["reason"] == "completion_authority_unavailable", drain_row
            assert drain_row.get("unpark_event") == "completion_authority_readable", drain_row
            assert drain_row["reason"] != "capacity_restore_raced", drain_row

            drain_claims = list(queue.glob(f"{drain_id}.json.claimed-*"))
            assert len(drain_claims) == 1, drain_claims
            drain_parked = json.loads(drain_claims[0].read_text(encoding="utf-8"))
            assert drain_parked.get("reason") == "completion_authority_unavailable", drain_parked
            assert drain_parked.get("unpark_event") == "completion_authority_readable", drain_parked
            drain_status = json.loads(
                Path(drain_entry["request"]["status_json"]).read_text(encoding="utf-8")
            )
            assert drain_status.get("reason") == "completion_authority_unavailable", drain_status
            assert drain_status.get("unpark_event") == "completion_authority_readable", drain_status

            unpark = D._recover_claimed_queue_entries(queue, stale_s=0)
            restored_path = queue / f"{recover_id}.json"
            assert unpark["restored"] >= 1, unpark
            assert restored_path.exists(), unpark
            restored = json.loads(restored_path.read_text(encoding="utf-8"))
            assert restored["state"] == "queued", restored
            assert restored.get("reason") != "completion_authority_unavailable", restored
            assert "unpark_event" not in restored, restored


def test_prior_store_completion_does_not_supersede_deliberate_follow_up() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            _write_completed_task(tmp, done_at="2026-01-01T01:00:00+00:00")
            entry = _linked_task_entry(
                tmp,
                "store-follow-up",
                created_at="2026-01-02T00:00:00+00:00",
            )

            assert D._entry_completion_authority(entry, {}) is None


def test_later_store_completion_still_supersedes_queued_duplicate() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            _write_completed_task(tmp, done_at="2026-01-02T01:00:00+00:00")
            entry = _linked_task_entry(
                tmp,
                "store-duplicate",
                created_at="2026-01-01T00:00:00+00:00",
            )

            decision = D._entry_completion_authority(entry, {})

            assert decision is not None
            assert decision["state"] == "superseded"
            assert decision["reason"] == "task_store:all_complete"


def test_missing_ledger_completion_time_defers_supersession() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "completion-without-time",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp),
                    "task_ids": ["t-b212"],
                    "started_at": "2026-01-01T00:00:00+00:00",
                }
            )
            entry = _linked_task_entry(
                tmp,
                "unknown-order",
                created_at="2026-01-02T00:00:00+00:00",
            )

            decision = D._entry_completion_authority(entry, {})

            assert decision is not None
            assert decision["state"] == "deferred"
            assert decision["reason"] == "completion_authority_timestamp_unreadable"
            assert decision["bounded_deferral"] is False
            assert decision["reason"] != "completion_authority_indeterminate"


def test_missing_entry_creation_time_defers_supersession() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            _write_completed_task(tmp, done_at="2026-01-02T01:00:00+00:00")
            entry = _linked_task_entry(
                tmp,
                "unknown-submission-time",
                created_at="not-a-timestamp",
            )

            decision = D._entry_completion_authority(entry, {})

            assert decision is not None
            assert decision["state"] == "deferred"
            assert decision["reason"] == "completion_authority_timestamp_unreadable"
            assert decision["bounded_deferral"] is False
            assert decision["reason"] != "completion_authority_indeterminate"


def _write_corrupt_ledger_json(dispatch_id: str) -> Path:
    """Write genuinely unparseable bytes through the real runs.d path."""
    path = D.goalflight_ledger.record_path(dispatch_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{this is not json\n", encoding="utf-8")
    return path


def _assert_real_unreadable_placeholder(dispatch_id: str) -> dict:
    """The production read_records path must itself produce the placeholder."""
    records = D.goalflight_ledger.read_records()
    matches = [
        row
        for row in records
        if isinstance(row, dict) and row.get("dispatch_id") == dispatch_id
    ]
    assert matches, records
    placeholder = matches[0]
    assert placeholder.get("state") == "unreadable", placeholder
    assert D._dispatch_record_is_terminal(placeholder) is False, placeholder
    assert D.goalflight_ledger.terminal_state_for("unreadable") == "unknown"
    return placeholder


def _claimed_linked_entry(tmp: Path, queue: Path, dispatch_id: str, *, created_at: str) -> tuple[Path, dict]:
    entry = {
        **_linked_task_entry(tmp, dispatch_id, created_at=created_at),
        "dispatch_argv": ["--agent", "test-dispatch"],
        "queue_launch_token": f"{dispatch_id}-token",
        "request": {
            "cwd": str(tmp),
            "tail": str(tmp / f"{dispatch_id}.tail"),
            "status_json": str(tmp / f"{dispatch_id}.status.json"),
            "task_ids": ["t-b212"],
        },
    }
    claim = queue / f"{dispatch_id}.json.claimed-1"
    claim.write_text(json.dumps(entry), encoding="utf-8")
    return claim, entry


def test_corrupt_self_ledger_json_parks_and_keeps_claim() -> None:
    """Production-shaped Failure A: corrupt runs/<self>.json must not unlink the claim."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "corrupt-self-ledger"
            claim, _entry = _claimed_linked_entry(
                tmp,
                queue,
                dispatch_id,
                created_at="2026-01-02T01:00:00+00:00",
            )
            corrupt = _write_corrupt_ledger_json(dispatch_id)
            placeholder = _assert_real_unreadable_placeholder(dispatch_id)
            assert placeholder.get("path") == str(corrupt), placeholder

            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)

            assert recovered["cleared"] == 0, recovered
            assert recovered["restored"] == 0, recovered
            assert claim.exists(), "unreadable self ledger must not unlink the claim"
            assert not (queue / f"{dispatch_id}.json").exists()
            parked = json.loads(claim.read_text(encoding="utf-8"))
            assert parked.get("reason") == "completion_authority_unavailable", parked
            assert parked.get("unpark_event") == "completion_authority_readable", parked
            assert any(
                detail.get("reason") == "completion_authority_unavailable"
                for detail in recovered["pending_reasons"]
            ), recovered


def test_corrupt_prior_ledger_json_is_unavailable_not_launchable() -> None:
    """Production-shaped Failure B: corrupt prior-round.json must not look like 'none'."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_corrupt_ledger_json("prior-round")
            _assert_real_unreadable_placeholder("prior-round")
            entry = _linked_task_entry(
                tmp,
                "queued-after-corrupt-prior",
                created_at="2026-01-02T00:00:00+00:00",
            )

            decision = D._entry_completion_authority(entry, {})

            assert decision is not None, "unreadable prior must not return launchable None"
            assert decision["state"] == "deferred", decision
            assert decision["reason"] == "completion_authority_unavailable", decision
            assert decision["bounded_deferral"] is False, decision

            claim, _claimed = _claimed_linked_entry(
                tmp,
                queue,
                "claimed-after-corrupt-prior",
                created_at="2026-01-02T00:00:00+00:00",
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert recovered["restored"] == 0, recovered
            assert recovered["cleared"] == 0, recovered
            assert claim.exists()
            parked = json.loads(claim.read_text(encoding="utf-8"))
            assert parked.get("reason") == "completion_authority_unavailable", parked


def test_timestamp_unreadable_parks_then_terminalizes() -> None:
    """Missing ended_at parks with a distinct reason, then exits as blocked."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "completion-without-time",
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp),
                    "task_ids": ["t-b212"],
                    "started_at": "2026-01-01T00:00:00+00:00",
                }
            )
            claim, entry = _claimed_linked_entry(
                tmp,
                queue,
                "missing-time-exit",
                created_at="2026-01-02T00:00:00+00:00",
            )

            first = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert first["restored"] == 0, first
            assert first["cleared"] == 0, first
            assert claim.exists()
            parked = json.loads(claim.read_text(encoding="utf-8"))
            assert parked.get("reason") == "completion_authority_timestamp_unreadable", parked
            assert parked.get("park_exit_state") == "blocked_completion_authority", parked
            assert "completion_authority_deferral_count" not in parked, parked
            assert any(
                detail.get("reason") == "completion_authority_timestamp_unreadable"
                for detail in first["pending_reasons"]
            ), first

            second = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert second["cleared"] == 1, second
            assert not claim.exists(), second
            record = D._find_dispatch_record(entry["dispatch_id"])
            assert record is not None, record
            assert record.get("state") == "blocked_completion_authority", record
            assert record.get("reason") == "completion_authority_timestamp_unreadable" or (
                isinstance(record.get("reason"), str)
                and "completion_authority_timestamp_unreadable" in str(record.get("reason"))
            ), record


def test_journal_null_terminal_at_is_not_the_string_none() -> None:
    assert journal.journal_terminal_at(None) == ""
    assert journal.journal_terminal_at("None") == ""
    assert journal.journal_terminal_at("null") == ""
    stamp = "2026-01-01T00:00:00+00:00"
    assert journal.journal_terminal_at(stamp) == stamp


def test_poisoned_ended_at_none_string_can_backfill_from_journal() -> None:
    record = {"ended_at": "None"}
    filled = D.goalflight_ledger.preserve_first_terminal_time(
        record, "2026-01-02T00:00:00+00:00"
    )
    assert filled == "2026-01-02T00:00:00+00:00", record
    assert record["ended_at"] == "2026-01-02T00:00:00+00:00"
    frozen = {"ended_at": "2026-01-01T00:00:00+00:00"}
    assert (
        D.goalflight_ledger.preserve_first_terminal_time(
            frozen, "2099-01-01T00:00:00+00:00"
        )
        == "2026-01-01T00:00:00+00:00"
    )
    assert frozen["ended_at"] == "2026-01-01T00:00:00+00:00"


def test_corrupt_task_store_row_does_not_abort_recover_or_drain() -> None:
    """One bad tasks.jsonl line must not abort the rest of the drain pass."""
    import goalflight_task

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            store = goalflight_task.TaskStore(tmp)
            store.docs_dir.mkdir(parents=True, exist_ok=True)
            store.tasks_path.write_text("{not-a-task-row\n", encoding="utf-8")
            first_claim, _first = _claimed_linked_entry(
                tmp, queue, "store-row-a", created_at="2026-01-02T00:00:00+00:00"
            )
            second_claim, _second = _claimed_linked_entry(
                tmp, queue, "store-row-b", created_at="2026-01-02T00:00:00+00:00"
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert recovered["restored"] == 0, recovered
            assert first_claim.exists() and second_claim.exists()
            reasons = [str(row.get("reason") or "") for row in recovered["pending_reasons"]]
            assert any("completion_authority_unavailable" in reason or reason.startswith("reconcile_fault:") for reason in reasons), recovered

            original_run = D.subprocess.run
            original_release = D._release_stale_capacity_for_drain
            original_hook = D._run_drain_prelaunch_hook
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            D.subprocess.run = lambda argv, **kwargs: subprocess.CompletedProcess(
                argv, 2, stdout="blocked_capacity\n", stderr=""
            )
            try:
                payload = D._drain_queue_once(_drain_args(queue))
            finally:
                D.subprocess.run = original_run
                D._release_stale_capacity_for_drain = original_release
                D._run_drain_prelaunch_hook = original_hook
            assert isinstance(payload, dict), payload
            assert payload.get("failed") is not None


def test_parked_status_write_failure_is_visible_on_claim() -> None:
    original_lock = D.status_write_lock

    def fail_status_lock(_path):
        raise OSError("injected status sidecar failure")

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_corrupt_ledger_json("prior-round")
            claim, _entry = _claimed_linked_entry(
                tmp,
                queue,
                "status-write-visible",
                created_at="2026-01-02T00:00:00+00:00",
            )
            D.status_write_lock = fail_status_lock
            try:
                recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            finally:
                D.status_write_lock = original_lock
            assert recovered["cleared"] == 0, recovered
            parked = json.loads(claim.read_text(encoding="utf-8"))
            assert parked.get("reason") == "completion_authority_unavailable", parked
            assert parked.get("status_write_failed") is True, parked
            assert any(row.get("status_write_failed") for row in recovered["pending_reasons"]), recovered


def test_drain_launches_queued_request_once_and_exits() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        subprocess.run(["git", "init", "--quiet", str(tmp)], check=True)
        env = _env(tmp)
        marker = tmp / "launch-count.txt"
        worker_code = (
            "from pathlib import Path\n"
            f"p=Path({str(marker)!r})\n"
            "p.write_text((p.read_text() if p.exists() else '') + 'x')\n"
            "print('COMPLETE: drain-launch — queued launch done', flush=True)\n"
        )
        queue = tmp / "state" / "dispatch-queue"
        queue.mkdir(parents=True)
        queue_path = _write_queue_entry(queue, "drain-launch", filename="drain-launch")
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["dispatch_argv"] = [
            "--agent",
            "test-dispatch",
            "--unregistered-forced",
            "--dispatch-id",
            "drain-launch",
            "--tail",
            str(tmp / "drain.tail"),
            "--status-json",
            str(tmp / "drain.status.json"),
            "--poll-secs",
            "0.1",
            "--cwd",
            str(tmp),
            "--in-place",
            "--",
            sys.executable,
            "-c",
            worker_code,
        ]
        D._write_json_atomic(queue_path, entry)
        drain = _run(
            [sys.executable, str(DISPATCH), "drain", "--capacity-wait-s", "0", "--json"],
            env,
            timeout=90,
        )
        assert drain.returncode == 0, (drain.stdout, drain.stderr)
        payload = json.loads(drain.stdout)
        assert payload["launched"] == 1, payload
        assert not (tmp / "state" / "dispatch-queue" / "drain-launch.json").exists()
        assert _wait_for(lambda: marker.exists() and marker.read_text() == "x"), "worker did not run once"

        second = _run(
            [sys.executable, str(DISPATCH), "drain", "--capacity-wait-s", "0", "--json"],
            env,
            timeout=90,
        )
        assert second.returncode == 0, (second.stdout, second.stderr)
        assert json.loads(second.stdout)["launched"] == 0, second.stdout
        _wait_for_dispatch_shutdown(env, "drain-launch", tmp / "drain.status.json")
        assert marker.read_text() == "x", "second drain double-launched the request"


def test_deferred_bash_admission_restores_claim_and_retries() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        subprocess.run(["git", "init", "--quiet", str(tmp)], check=True)
        env = _env(tmp)
        marker = tmp / "deferred-launch-count.txt"
        queue = tmp / "state" / "dispatch-queue"
        queue.mkdir(parents=True)
        queue_path = _write_queue_entry(queue, "deferred-admission", filename="deferred-admission")
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["dispatch_argv"] = [
            "--agent",
            "test-dispatch",
            "--unregistered-forced",
            "--dispatch-id",
            "deferred-admission",
            "--tail",
            str(tmp / "deferred.tail"),
            "--status-json",
            str(tmp / "deferred.status.json"),
            "--poll-secs",
            "0.1",
            "--cwd",
            str(tmp),
            "--in-place",
            "--",
            sys.executable,
            "-c",
            f"from pathlib import Path; p=Path({str(marker)!r}); p.write_text('x'); print('COMPLETE: deferred-admission — retried')",
        ]
        entry["request"]["status_json"] = str(tmp / "deferred.status.json")
        D._write_json_atomic(queue_path, entry)
        status_path = tmp / "deferred.status.json"
        D.write_status(status_path, {"state": "queued", "worker_alive": False})
        ready = tmp / "admission-ready"
        release = tmp / "admission-release"
        env.update(
            {
                "GOALFLIGHT_TEST_MODE": "1",
                "GOALFLIGHT_TEST_BASH_ADMISSION_READY_FILE": str(ready),
                "GOALFLIGHT_TEST_BASH_ADMISSION_RELEASE_FILE": str(release),
            }
        )
        with D.status_write_lock(status_path):
            proc = subprocess.Popen(
                [
                    sys.executable,
                    str(DISPATCH),
                    "drain",
                    "--capacity-wait-s",
                    "0",
                    "--json",
                ],
                cwd=tmp,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            try:
                reached_admission = _wait_for(ready.exists, timeout=30)
            finally:
                release.write_text("release\n", encoding="utf-8")
            stdout, stderr = proc.communicate(timeout=90)
        first = subprocess.CompletedProcess(
            proc.args, proc.returncode, stdout=stdout, stderr=stderr
        )
        first_payload = json.loads(first.stdout)

        assert reached_admission, (
            "bash launch did not reach status admission",
            first_payload.get("details"),
            first_payload.get("failed"),
            first_payload.get("launched"),
            first.stderr,
        )
        assert first.returncode == 0, (first.stdout, first.stderr)
        assert queue_path.exists(), "deferred admission stranded its claim"
        assert not list(queue.glob("*.json.claimed-*")), list(queue.glob("*"))
        restored = json.loads(queue_path.read_text(encoding="utf-8"))
        assert not D._queue_claim_worker_spawn_intent(restored), restored
        restored["launch_backoff_until"] = "2000-01-01T00:00:00+00:00"
        D._write_json_atomic(queue_path, restored)

        env.pop("GOALFLIGHT_TEST_MODE", None)
        env.pop("GOALFLIGHT_TEST_BASH_ADMISSION_READY_FILE", None)
        env.pop("GOALFLIGHT_TEST_BASH_ADMISSION_RELEASE_FILE", None)
        retry = _run(
            [sys.executable, str(DISPATCH), "drain", "--capacity-wait-s", "0", "--json"],
            env,
            timeout=90,
        )
        assert retry.returncode == 0, (retry.stdout, retry.stderr)
        assert json.loads(retry.stdout)["launched"] == 1, (
            retry.stdout,
            retry.stderr,
            json.loads(status_path.read_text(encoding="utf-8")),
        )
        assert _wait_for(lambda: marker.exists()), "restored claim did not launch on retry"
        _wait_for_dispatch_shutdown(env, "deferred-admission", tmp / "deferred.status.json")


def test_registered_queue_refusal_after_controller_replacement_terminalizes() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        subprocess.run(["git", "init", "--quiet", str(tmp)], check=True)
        env = _env(tmp)
        old_env = os.environ.copy()
        marker = tmp / "expired-controller-worker-ran"
        dispatch_id = "expired-controller-queue"
        queue_path = tmp / "state" / "dispatch-queue" / f"{dispatch_id}.json"
        replacement = None
        replacement_holder = None
        try:
            os.environ.clear()
            os.environ.update(env)
            authority = journal.open_or_create_journal(tmp)
            controller = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            principal = ledger.process_identity(controller.pid)
            controller.kill()
            controller.wait(timeout=5)
            assert principal is not None
            assert D.goalflight_compat.pid_liveness(controller.pid) is False
            claimed = authority.claim_or_renew_lease(
                "queue-controller",
                principal=principal,
            )
            assert claimed.committed and claimed.value is not None
            holder = wake.register_lease_holder(
                tmp,
                controller_label="queue-controller",
                lease_nonce=claimed.value.nonce,
            )
            try:
                queue_path.parent.mkdir(parents=True)
                _write_queue_entry(queue_path.parent, dispatch_id, filename=dispatch_id)
                entry = json.loads(queue_path.read_text(encoding="utf-8"))
                entry["dispatch_argv"] = [
                    "--agent",
                    "test-dispatch",
                    "--dispatch-id",
                    dispatch_id,
                    "--cwd",
                    str(tmp),
                    "--in-place",
                    "--controller-label",
                    "queue-controller",
                    "--controller-beacon-pid",
                    str(principal["pid"]),
                    "--controller-session-id",
                    claimed.value.nonce,
                    "--",
                    sys.executable,
                    "-c",
                    (
                        "from pathlib import Path; "
                        f"Path({str(marker)!r}).write_text('ran'); "
                        f"print('COMPLETE: {dispatch_id} — ran')"
                    ),
                ]
                D._write_json_atomic(queue_path, entry)
            finally:
                holder.close()

            replacement = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            replacement_principal = ledger.process_identity(replacement.pid)
            assert replacement_principal is not None
            replacement_claim = authority.claim_or_renew_lease(
                "queue-controller",
                principal=replacement_principal,
            )
            assert replacement_claim.committed and replacement_claim.value is not None
            assert replacement_claim.value.nonce != claimed.value.nonce
            replacement_holder = wake.register_lease_holder(
                tmp,
                controller_label="queue-controller",
                lease_nonce=replacement_claim.value.nonce,
            )
            try:
                assert queue_path.is_file()
                recorded_entry = json.loads(queue_path.read_text(encoding="utf-8"))
                assert D._queued_controller_generation_state(recorded_entry) == "dead"
                for failure_count in range(1, D.MAX_DRAIN_PRE_WORKER_FAILURES + 1):
                    if failure_count > 1:
                        entry = json.loads(queue_path.read_text(encoding="utf-8"))
                        entry["launch_backoff_until"] = "2000-01-01T00:00:00+00:00"
                        D._write_json_atomic(queue_path, entry)
                    drain = _run(
                        [
                            sys.executable,
                            str(DISPATCH),
                            "drain",
                            "--capacity-wait-s",
                            "0",
                            "--json",
                        ],
                        env,
                    )
                    payload = json.loads(drain.stdout)
                    expected_returncode = (
                        0
                        if failure_count < D.MAX_DRAIN_PRE_WORKER_FAILURES
                        else 1
                    )
                    assert drain.returncode == expected_returncode, (
                        drain.stdout,
                        drain.stderr,
                    )
                    assert payload["launched"] == 0, payload
                    assert payload["pending_claims"] == 0, payload
                    assert not marker.exists(), "refused queued worker still launched"
                    remaining_claims = list(
                        queue_path.parent.glob(f"{dispatch_id}.json.claimed-*")
                    )
                    record = json.loads(
                        ledger.record_path(dispatch_id).read_text(encoding="utf-8")
                    )
                    if failure_count < D.MAX_DRAIN_PRE_WORKER_FAILURES:
                        assert remaining_claims == [], remaining_claims
                        assert payload["left_queued"] == 1, payload
                        assert len(payload["details"]) == 1, payload
                        detail = payload["details"][0]
                        assert detail["dispatch_id"] == dispatch_id, detail
                        assert detail["state"] == "queued", detail
                        assert queue_path.is_file(), payload
                        assert record["state"] == "queued", record
                        assert record["launch_pre_worker_failure_count"] == failure_count, record
                    else:
                        assert remaining_claims and all(
                            path.name.endswith(".failed") for path in remaining_claims
                        ), remaining_claims
                        assert payload["failed"] == 1, payload
                        assert payload["left_queued"] == 0, payload
                        assert payload["details"][0]["state"] == "failed", payload
                        assert payload["details"][0]["launch_pre_worker_failure_count"] == failure_count, payload
                        assert not queue_path.exists(), "dead controller generation stayed queued"
                        assert record["state"] == "failed", record
                        assert record["launch_pre_worker_failure_count"] == failure_count, record
            finally:
                replacement_holder.close()
                replacement_holder = None
        finally:
            if replacement_holder is not None:
                replacement_holder.close()
            if replacement is not None and replacement.poll() is None:
                replacement.terminate()
                replacement.wait(timeout=5)
            os.environ.clear()
            os.environ.update(old_env)


def test_controller_refusal_with_unknown_liveness_remains_retryable() -> None:
    with tempfile.TemporaryDirectory() as td:
        entry = {
            "project_root": td,
            "dispatch_argv": [
                "--controller-label", "queue-controller",
                "--controller-beacon-pid", "12345",
                "--controller-session-id", "recorded-generation",
            ],
        }
        proc = subprocess.CompletedProcess(
            ["goalflight_dispatch.py"],
            64,
            stdout="",
            stderr=(
                "goalflight_dispatch: controller not connected; reconnect as: "
                "python3 goalflight_session_status.py"
            ),
        )
        original_lookup = D._kernel_live_controller_sessions
        D._kernel_live_controller_sessions = lambda _root: D._ControllerSessionLookup(
            sessions=None, unreadable_reason="journal busy"
        )
        try:
            assert D._classify_local_pre_spawn_attempt(proc, entry) == (
                D.LAUNCH_ATTEMPT_CLASS_PROVEN_TRANSIENT
            )
        finally:
            D._kernel_live_controller_sessions = original_lookup


def test_drain_write_error_is_json_error_without_traceback() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        state = tmp / "state"
        state.mkdir()
        state.chmod(0o500)
        try:
            proc = _run([sys.executable, str(DISPATCH), "drain", "--json"], env)
            assert proc.returncode != 0, (proc.stdout, proc.stderr)
            assert "Traceback" not in proc.stdout + proc.stderr
            payload = json.loads(proc.stdout)
            assert payload["failed"] == 1, payload
            assert payload["error"].startswith("PermissionError:"), payload
        finally:
            state.chmod(0o700)


def test_acp_drain_replays_preexisting_queue_entry() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        _write_fake_codex_acp(tmp)
        env = _env(tmp)
        env.pop("GOALFLIGHT_STEER_FILE", None)
        env["PATH"] = f"{tmp}{os.pathsep}{env.get('PATH', '')}"
        marker = tmp / "acp-test-complete.txt"
        release = tmp / "acp-test-release.txt"
        status_path = tmp / "acp.status.json"
        env["GOALFLIGHT_TEST_MODE"] = "1"
        env["GOALFLIGHT_TEST_ACP_DISPATCH_COMPLETE_FILE"] = str(marker)
        env["GOALFLIGHT_TEST_ACP_DISPATCH_RELEASE_FILE"] = str(release)
        env["GOALFLIGHT_FAKE_ACP_SCENARIO"] = "blocked_none"
        env["GOALFLIGHT_FAKE_ACP_INTERVAL"] = "0.01"
        env["GOALFLIGHT_ACP_PYTHON"] = sys.executable
        queue = tmp / "state" / "dispatch-queue"
        queue.mkdir(parents=True)
        queue_path = _write_queue_entry(queue, "acp-drain", filename="acp-drain")
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["agent"] = "codex-acp"
        entry["shape"] = "acp"
        entry["dispatch_argv"] = [
            "--agent",
            "codex-acp",
            "--shape",
            "acp",
            "--unregistered-forced",
            "--dispatch-id",
            "acp-drain",
            "--prompt",
            "hello",
            "--tail",
            str(tmp / "acp.tail"),
            "--status-json",
            str(status_path),
            "--cwd",
            str(tmp),
            "--max-idle-secs",
            "5",
            "--poll-secs",
            "0.1",
        ]
        entry["request"].update(
            {
                "agent": "codex-acp",
                "prompt": "hello",
                "tail": str(tmp / "acp.tail"),
                "status_json": str(status_path),
            }
        )
        D._write_json_atomic(queue_path, entry)
        launched = False
        last_status: dict = {}
        try:
            drain = _run(
                [sys.executable, str(DISPATCH), "drain", "--capacity-wait-s", "0", "--json"],
                env,
                timeout=45.0,
            )
            assert drain.returncode == 0, (drain.stdout, drain.stderr)
            payload = json.loads(drain.stdout)
            launched = payload["launched"] == 1
            assert launched, payload
            assert payload["remaining"] == 0, payload
            assert payload["pending_claims"] == 0, payload
            assert not queue_path.exists()

            def acp_started() -> bool:
                nonlocal last_status
                try:
                    marker_pid = int(marker.read_text(encoding="utf-8"))
                    current = json.loads(status_path.read_text(encoding="utf-8"))
                except (OSError, ValueError, json.JSONDecodeError):
                    return False
                if not isinstance(current, dict):
                    return False
                last_status = current
                return (
                    current.get("state") == "running"
                    and current.get("worker_alive") is True
                    and current.get("worker_pid") == marker_pid
                    and D.goalflight_compat.pid_alive(marker_pid)
                )

            assert _wait_for(acp_started), (
                "ACP worker never reached its running launch hook; "
                f"marker_exists={marker.exists()} last_status={last_status!r}"
            )
        finally:
            release.write_text("release", encoding="utf-8")
            if launched:
                _wait_for_dispatch_shutdown(
                    env,
                    "acp-drain",
                    status_path,
                    watcher=False,
                )


def test_deferred_acp_admission_retries_prepared_attempt_with_same_token() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "deferred-acp-admission"
            status_path = tmp / "deferred-acp.status.json"
            queue_path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
            entry = json.loads(queue_path.read_text(encoding="utf-8"))
            entry["agent"] = "codex-acp"
            entry["shape"] = "acp"
            entry["project_root"] = str(tmp)
            entry["process_cwd"] = str(tmp)
            entry["dispatch_argv"] = [
                "--agent",
                "codex-acp",
                "--shape",
                "acp",
                "--in-place",
                "--unregistered-forced",
                "--dispatch-id",
                dispatch_id,
                "--prompt",
                "hello",
                "--tail",
                str(tmp / "deferred-acp.tail"),
                "--status-json",
                str(status_path),
                "--cwd",
                str(tmp),
                "--max-idle-secs",
                "5",
                "--poll-secs",
                "0.1",
            ]
            entry["request"].update(
                {
                    "agent": "codex-acp",
                    "cwd": str(tmp),
                    "prompt": "hello",
                    "tail": str(tmp / "deferred-acp.tail"),
                    "status_json": str(status_path),
                }
            )
            D._write_json_atomic(queue_path, entry)
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": dispatch_id,
                    "state": "queued",
                    "worker_alive": False,
                },
            )

            launch_token = "prepared-acp-launch-token"
            prepared = journal.Journal.create(tmp).prepare_attempt(
                dispatch_id,
                launch_token=launch_token,
            )
            assert prepared.committed and prepared.value is not None, prepared
            with ledger.StateLock():
                ledger.write_record(
                    {
                        "schema": ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "agent": "codex-acp",
                        "engine": "codex",
                        "shape": "acp",
                        "transport": "dispatch",
                        "project_root": str(tmp),
                        "worker_pid": None,
                        "state": "queued",
                        "terminal_state": "unknown",
                        "queue_launch_token": launch_token,
                        "status_path": str(status_path),
                        "stdout_path": str(tmp / "deferred-acp.tail"),
                        "started_at": ledger.utc_now(),
                    }
                )

            launch_tokens: list[str] = []
            original_run = D.subprocess.run

            def fake_dispatch_run(argv, **_kwargs):
                argv = list(argv)
                if "--queue-launch-token" not in argv:
                    return original_run(argv, **_kwargs)
                token = argv[argv.index("--queue-launch-token") + 1]
                launch_tokens.append(token)
                if len(launch_tokens) == 1:
                    # The ACP child prepared the attempt and refused before
                    # STARTING because status admission was deferred.
                    return subprocess.CompletedProcess(
                        argv,
                        1,
                        stdout="",
                        stderr="StatusLaunchAdmissionDeferred: wait for a status lock",
                    )
                with ledger.StateLock():
                    ledger.write_record(
                        {
                            "schema": ledger.SCHEMA,
                            "dispatch_id": dispatch_id,
                            "agent": "codex-acp",
                            "engine": "codex",
                            "shape": "acp",
                            "transport": "dispatch",
                            "project_root": str(tmp),
                            "worker_pid": os.getpid(),
                            "worker_identity": ledger.process_identity(os.getpid()),
                            "state": "running",
                            "terminal_state": "unknown",
                            "queue_launch_token": token,
                            "status_path": str(status_path),
                            "stdout_path": str(tmp / "deferred-acp.tail"),
                            "started_at": ledger.utc_now(),
                        }
                    )
                return subprocess.CompletedProcess(
                    argv,
                    0,
                    stdout=f"DISPATCH-LAUNCHED {dispatch_id}\n",
                    stderr="",
                )

            D.subprocess.run = fake_dispatch_run
            try:
                first = D._drain_queue_once(_drain_args(queue))
                assert queue_path.exists(), "deferred ACP claim was not restored"
                attempt = journal.Journal.open_reader(tmp).attempt_for_dispatch(dispatch_id)
                assert attempt is not None
                assert attempt.lifecycle_state == journal.ATTEMPT_PREPARED, attempt
                assert attempt.launch_token == launch_token, attempt

                restored = json.loads(queue_path.read_text(encoding="utf-8"))
                restored["launch_backoff_until"] = "2000-01-01T00:00:00+00:00"
                D._write_json_atomic(queue_path, restored)
                retry = D._drain_queue_once(_drain_args(queue))
            finally:
                D.subprocess.run = original_run

            assert first["left_queued"] == 1, first
            assert retry["launched"] == 1, retry
            assert launch_tokens == [launch_token, launch_token], launch_tokens
            assert not queue_path.exists(), "successful ACP retry left its queue entry"
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def _write_grok_os_sandbox_manifest(
    adapters: Path,
    *,
    supported_profiles: list[str],
) -> Path:
    adapters.mkdir(parents=True, exist_ok=True)
    path = adapters / "grok.json"
    path.write_text(
        json.dumps(
            {
                "agent_id": "grok",
                "permission_surface": {
                    "os_sandbox": {
                        "supported_profiles": supported_profiles,
                        "default_profile": "off",
                        "implementation": "runner:sandbox-exec",
                        "platform_supported_profiles": {
                            "darwin": supported_profiles,
                            "linux": ["off"],
                            "wsl": ["off"],
                            "windows": ["off"],
                        },
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return path


def _queue_acp_os_sandbox_row(
    tmp: Path,
    *,
    dispatch_id: str,
) -> Path:
    prompt = tmp / "prompt.md"
    prompt.write_text("Review the change.\n", encoding="utf-8")
    queue = D._dispatch_queue_dir()
    queue.mkdir(parents=True, exist_ok=True)
    queue_path = queue / f"{dispatch_id}.json"
    argv = [
        "--agent",
        "grok-acp",
        "--shape",
        "acp",
        "--os-sandbox",
        "read-only",
        "--prompt-file",
        str(prompt),
        "--dispatch-id",
        dispatch_id,
        "--cwd",
        str(tmp),
        "--unregistered-forced",
        "--no-orientation",
        "--ignore-git-warn",
        "--tail",
        str(tmp / f"{dispatch_id}.tail"),
        "--status-json",
        str(tmp / f"{dispatch_id}.status.json"),
    ]
    D._write_json_atomic(
        queue_path,
        {
            "schema": D.DISPATCH_QUEUE_SCHEMA,
            "state": "queued",
            "dispatch_id": dispatch_id,
            "agent": "grok-acp",
            "shape": "acp",
            "project_root": str(tmp),
            "process_cwd": str(tmp),
            "created_at": "2026-01-01T00:00:00+00:00",
            "updated_at": "2026-01-01T00:00:00+00:00",
            "queue_path": str(queue_path),
            "dispatch_argv": argv,
            "request": {
                "agent": "grok-acp",
                "cwd": str(tmp),
                "os_sandbox": "read-only",
                "prompt_file": str(prompt),
                "tail": str(tmp / f"{dispatch_id}.tail"),
                "status_json": str(tmp / f"{dispatch_id}.status.json"),
            },
        },
    )
    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "grok-acp",
            "engine": "grok",
            "shape": "acp",
            "transport": "dispatch",
            "project_root": str(tmp),
            "state": "queued",
            "started_at": ledger.utc_now(),
            "dispatch_argv": argv,
        }
    )
    return queue_path


def test_unreadable_adapter_manifest_does_not_terminalize_queued_os_sandbox() -> None:
    """A chmod-000 manifest is undetermined, not inert. Drain must keep the row."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        adapters = tmp / "adapters"
        manifest = _write_grok_os_sandbox_manifest(
            adapters,
            supported_profiles=["off", "read-only", "workspace-write"],
        )
        manifest.chmod(0)
        env["GOALFLIGHT_ADAPTERS_DIR"] = str(adapters)
        env["GOALFLIGHT_ALLOW_ADAPTERS_DIR_OVERRIDE"] = "1"
        old_env = os.environ.copy()
        old_adapters_dir = adapter_readiness.ADAPTERS_DIR
        dispatch_id = "unreadable-manifest-queued"
        try:
            os.environ.clear()
            os.environ.update(env)
            adapter_readiness.ADAPTERS_DIR = adapters
            loaded, reason = adapter_readiness.load_manifest_with_reason("grok-acp")
            assert loaded is None, loaded
            assert reason == "adapter_manifest_unreadable", reason
            gate = adapter_readiness.validate_os_sandbox_request("grok-acp", "read-only")
            assert gate is not None
            assert gate["reason"] == "adapter_manifest_unreadable", gate
            assert gate["retryable"] is True, gate

            queue_path = _queue_acp_os_sandbox_row(tmp, dispatch_id=dispatch_id)
            payload = D._drain_queue_once(_drain_args(queue_path.parent))
            detail = next(
                row
                for row in payload["details"]
                if row.get("dispatch_id") == dispatch_id
            )
            assert detail["state"] == "queued", (detail, payload)
            assert str(detail.get("reason") or "").startswith(
                "launch_refused_pre_spawn:"
            ), detail
            assert payload["failed"] == 0, payload
            assert payload["left_queued"] >= 1, payload
            assert queue_path.exists(), (
                "unreadable adapter manifest terminalized a valid queued row"
            )
            assert list(queue_path.parent.glob(f"{dispatch_id}.json.claimed-*.failed")) == []
            record = json.loads(ledger.record_path(dispatch_id).read_text(encoding="utf-8"))
            assert record.get("state") != "blocked_os_sandbox", record
        finally:
            adapter_readiness.ADAPTERS_DIR = old_adapters_dir
            with contextlib.suppress(OSError):
                manifest.chmod(0o644)
            os.environ.clear()
            os.environ.update(old_env)


def test_absent_os_sandbox_capability_still_terminalizes_queued_row() -> None:
    """A readable manifest that does not honour the profile stays permanent."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        adapters = tmp / "adapters"
        _write_grok_os_sandbox_manifest(adapters, supported_profiles=["off"])
        env["GOALFLIGHT_ADAPTERS_DIR"] = str(adapters)
        env["GOALFLIGHT_ALLOW_ADAPTERS_DIR_OVERRIDE"] = "1"
        old_env = os.environ.copy()
        old_adapters_dir = adapter_readiness.ADAPTERS_DIR
        dispatch_id = "absent-capability-queued"
        try:
            os.environ.clear()
            os.environ.update(env)
            adapter_readiness.ADAPTERS_DIR = adapters
            gate = adapter_readiness.validate_os_sandbox_request("grok-acp", "read-only")
            assert gate is not None
            assert gate["reason"] == "os_sandbox_unsupported", gate
            assert gate["retryable"] is False, gate

            queue_path = _queue_acp_os_sandbox_row(tmp, dispatch_id=dispatch_id)
            payload = D._drain_queue_once(_drain_args(queue_path.parent))
            detail = next(
                row
                for row in payload["details"]
                if row.get("dispatch_id") == dispatch_id
            )
            assert detail["state"] != "queued", detail
            assert not str(detail.get("reason") or "").startswith(
                "launch_refused_pre_spawn:"
            ), detail
            assert "os_sandbox_unsupported" in str(detail.get("reason") or ""), detail
            assert payload["left_queued"] == 0, payload
            assert queue_path.exists() is False, "capability-absent row restored"
            failed_records = list(
                queue_path.parent.glob(f"{dispatch_id}.json.claimed-*.failed")
            )
            assert failed_records, (payload, list(queue_path.parent.iterdir()))
            failed = json.loads(failed_records[0].read_text(encoding="utf-8"))
            assert failed["state"] == "failed", failed
            assert "os_sandbox_unsupported" in str(failed.get("reason") or ""), failed
            record = json.loads(ledger.record_path(dispatch_id).read_text(encoding="utf-8"))
            assert record.get("state") == "blocked_os_sandbox", record
        finally:
            adapter_readiness.ADAPTERS_DIR = old_adapters_dir
            os.environ.clear()
            os.environ.update(old_env)


def test_drain_leaves_request_queued_when_capacity_full() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        env["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = "1"
        held = _run(
            [
                sys.executable,
                str(CAPACITY),
                "acquire",
                "--agent",
                "test-dispatch",
                "--dispatch-id",
                "held-capacity",
                "--project-root",
                str(tmp),
                "--controller-pid",
                str(os.getpid()),
                "--ttl-s",
                "60",
            ],
            env,
        )
        assert held.returncode == 0, held.stderr
        marker = tmp / "should-not-run"
        queue_dir = tmp / "state" / "dispatch-queue"
        queue_dir.mkdir(parents=True)
        queue_path = _write_queue_entry(
            queue_dir,
            "drain-no-capacity",
            filename="drain-no-capacity",
        )
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["dispatch_argv"].insert(2, "--unregistered-forced")
        entry["dispatch_argv"][-1] = (
            f"from pathlib import Path; Path({str(marker)!r}).write_text('ran')"
        )
        D._write_json_atomic(queue_path, entry)
        old_env = os.environ.copy()
        original_release = D._release_stale_capacity_for_drain
        original_hook = D._run_drain_prelaunch_hook
        try:
            os.environ.clear()
            os.environ.update(env)
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            payload = D._drain_queue_once(_drain_args(queue_dir))
        finally:
            D._release_stale_capacity_for_drain = original_release
            D._run_drain_prelaunch_hook = original_hook
            os.environ.clear()
            os.environ.update(old_env)
        assert payload["launched"] == 0, payload
        assert payload["remaining"] == 1, payload
        assert queue_path.exists()
        assert not marker.exists(), "worker launched despite full capacity"
        status = json.loads((tmp / "drain-no-capacity.status.json").read_text(encoding="utf-8"))
        assert status["state"] == "queued", status
        row = _record(_status(env), "drain-no-capacity")
        assert row and row.get("classification") == "queued_capacity", row


def test_capacity_blocked_drain_claim_is_released_and_entry_stays_queued() -> None:
    """Claim is taken, capacity refuses, entry returns to QUEUED — not stranded.

    Absence of ``*.json.claimed-*`` is only asserted after proving a claim
    existed; the glob is the drain's real carrier pattern, not ``*.claimed.*``.
    """
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        env["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = "1"
        held = _run(
            [
                sys.executable,
                str(CAPACITY),
                "acquire",
                "--agent",
                "test-dispatch",
                "--dispatch-id",
                "held-capacity-claim",
                "--project-root",
                str(tmp),
                "--controller-pid",
                str(os.getpid()),
                "--ttl-s",
                "60",
            ],
            env,
        )
        assert held.returncode == 0, held.stderr
        dispatch_id = "capacity-claim-release"
        queue_dir = tmp / "state" / "dispatch-queue"
        queue_dir.mkdir(parents=True)
        queue_path = _write_queue_entry(queue_dir, dispatch_id, filename=dispatch_id)
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["dispatch_argv"].insert(2, "--unregistered-forced")
        entry["dispatch_argv"][-1] = "raise SystemExit('must not run')"
        D._write_json_atomic(queue_path, entry)
        assert queue_path.exists(), "precondition: durable queue entry must exist before drain"

        claimed_paths: list[str] = []
        original_claim = D._claim_queue_entry

        def spy_claim(path: Path):
            claimed = original_claim(path)
            if claimed is not None:
                claimed_paths.append(str(claimed))
            return claimed

        old_env = os.environ.copy()
        original_release = D._release_stale_capacity_for_drain
        original_hook = D._run_drain_prelaunch_hook
        try:
            os.environ.clear()
            os.environ.update(env)
            D._claim_queue_entry = spy_claim
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            payload = D._drain_queue_once(_drain_args(queue_dir, limit=0))
        finally:
            D._claim_queue_entry = original_claim
            D._release_stale_capacity_for_drain = original_release
            D._run_drain_prelaunch_hook = original_hook
            os.environ.clear()
            os.environ.update(old_env)

        assert claimed_paths, "precondition: drain never took a claim, so 'no claim' is inherited"
        assert payload["launched"] == 0, payload
        assert payload["left_queued"] == 1, payload
        assert payload["pending_claims"] == 0, payload
        by_id = {str(row.get("dispatch_id")): row for row in payload.get("details") or []}
        assert by_id.get(dispatch_id, {}).get("state") == "queued", payload
        assert by_id[dispatch_id]["reason"] == "capacity_unavailable", by_id[dispatch_id]
        assert queue_path.exists(), "capacity refusal lost the queued envelope"
        assert list(queue_dir.glob("*.json.claimed-*")) == [], list(queue_dir.glob("*"))
        queued = json.loads(queue_path.read_text(encoding="utf-8"))
        assert queued.get("state") == "queued", queued
        record = json.loads((tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8"))
        assert record.get("state") == "queued", record
        assert record.get("terminal_state") in {None, "unknown"}, record
        assert not D.goalflight_dispatch_states.is_terminal_state(record.get("state"))


def test_drain_timeout_of_pre_worker_claim_restores_to_queued() -> None:
    """TimeoutExpired used to leave the claim held; finally must restore it."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        original_run = D.subprocess.run
        original_release = D._release_stale_capacity_for_drain
        original_hook = D._run_drain_prelaunch_hook
        dispatch_id = "timeout-pre-worker"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)

            def timeout_after_launch_stamp(argv, **kwargs):
                argv = list(argv)
                if "--queue-claim-path" not in argv:
                    return original_run(argv, **kwargs)
                claim = Path(argv[argv.index("--queue-claim-path") + 1])
                payload = json.loads(claim.read_text(encoding="utf-8"))
                payload["queue_launch_started"] = True
                payload["queue_launch_started_at"] = D.goalflight_ledger.utc_now()
                payload["queue_launcher_pid"] = 99_999_994
                D._write_json_atomic(claim, payload)
                raise subprocess.TimeoutExpired(argv, 1)

            D.subprocess.run = timeout_after_launch_stamp
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            payload = D._drain_queue_once(_drain_args(queue))
        finally:
            D.subprocess.run = original_run
            D._release_stale_capacity_for_drain = original_release
            D._run_drain_prelaunch_hook = original_hook
            os.environ.clear()
            os.environ.update(old_env)
        assert payload["left_queued"] == 1, payload
        assert payload["pending_claims"] == 0, payload
        assert path.exists(), payload
        assert list(path.parent.glob("*.json.claimed-*")) == [], list(path.parent.glob("*"))
        queued = json.loads(path.read_text(encoding="utf-8"))
        assert queued.get("state") == "queued", queued
        assert not queued.get("queue_launch_started"), queued


def test_launch_started_capacity_claim_recovers_to_queued() -> None:
    """UNLINKED launch-started capacity claim must become QUEUED, not pending forever."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "unlinked-capacity-recover"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            now = D.goalflight_ledger.utc_now()
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "created_at": now,
                "dispatch_argv": ["--agent", "test-dispatch", "--dispatch-id", dispatch_id],
                "queue_launch_token": "unlinked-capacity-token",
                "queue_launch_started": True,
                "queue_launch_started_at": now,
                "queue_launcher_pid": 99_999_995,
                "queue_launcher_identity": {"pid": 99_999_995},
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{dispatch_id}.tail"),
                    "status_json": str(tmp / f"{dispatch_id}.status.json"),
                    "agent": "test-dispatch",
                },
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "waiting_capacity",
                    "terminal_state": "unknown",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "queue_launch_token": "unlinked-capacity-token",
                    "dispatch_argv": list(entry["dispatch_argv"]),
                    "started_at": now,
                }
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            queued_path = queue / f"{dispatch_id}.json"
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] == 1, recovered
        assert recovered.get("pending_launch", 0) == 0, recovered
        assert not claim.exists(), "launch-started capacity claim stayed stranded"
        assert queued_path.exists(), recovered
        queued = json.loads(queued_path.read_text(encoding="utf-8"))
        assert queued.get("state") == "queued", queued
        assert record.get("state") == "queued", record
        assert record.get("terminal_state") in {None, "unknown"}, record


def test_linked_launch_started_capacity_claim_recovers_to_queued() -> None:
    """Linked launch-started capacity claims must restore, not terminalize worker_dead."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "linked-capacity-recover"
        task_id = "t-b215-capacity"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            now = D.goalflight_ledger.utc_now()
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "created_at": now,
                "task_ids": [task_id],
                "dispatch_argv": ["--agent", "test-dispatch", "--dispatch-id", dispatch_id],
                "queue_launch_token": "linked-capacity-token",
                "queue_launch_started": True,
                "queue_launch_started_at": now,
                "queue_launcher_pid": 99_999_996,
                "queue_launcher_identity": {"pid": 99_999_996},
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{dispatch_id}.tail"),
                    "status_json": str(tmp / f"{dispatch_id}.status.json"),
                    "agent": "test-dispatch",
                    "task_ids": [task_id],
                },
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "waiting_capacity",
                    "terminal_state": "unknown",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "task_ids": [task_id],
                    "queue_launch_token": "linked-capacity-token",
                    "dispatch_argv": list(entry["dispatch_argv"]),
                    "started_at": now,
                }
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            queued_path = queue / f"{dispatch_id}.json"
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] == 1, recovered
        assert recovered.get("cleared", 0) == 0, recovered
        assert not claim.exists()
        assert queued_path.exists()
        assert record.get("state") == "queued", record
        assert record.get("state") != "worker_dead", record


def test_unlinked_waiting_capacity_missing_carrier_republishes_queue() -> None:
    """A carrier-less waiting_capacity row must become a QUEUED envelope again."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "missing-carrier-capacity"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            now = D.goalflight_ledger.utc_now()
            argv = ["--agent", "test-dispatch", "--dispatch-id", dispatch_id]
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "waiting_capacity",
                    "terminal_state": "unknown",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "dispatch_argv": argv,
                    "started_at": now,
                    "status_path": str(tmp / f"{dispatch_id}.status.json"),
                    "stdout_path": str(tmp / f"{dispatch_id}.tail"),
                }
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            queued_path = queue / f"{dispatch_id}.json"
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] == 1, recovered
        assert queued_path.exists(), recovered
        queued = json.loads(queued_path.read_text(encoding="utf-8"))
        assert queued.get("state") == "queued", queued
        assert list(queued.get("dispatch_argv") or []) == argv
        assert int(queued.get("claim_recovery_count") or 0) == 0, queued
        assert record.get("state") == "queued", record
        assert record.get("terminal_state") in {None, "unknown"}, record


def test_spawn_intent_timeout_does_not_restore_claim() -> None:
    """A timeout after spawn-intent must leave the claim pending, not replay."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        original_run = D.subprocess.run
        original_release = D._release_stale_capacity_for_drain
        original_hook = D._run_drain_prelaunch_hook
        dispatch_id = "timeout-spawn-intent"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
            claimed: list[Path] = []

            def timeout_after_spawn_intent(argv, **kwargs):
                argv = list(argv)
                if "--queue-claim-path" not in argv:
                    return original_run(argv, **kwargs)
                claim = Path(argv[argv.index("--queue-claim-path") + 1])
                claimed.append(claim)
                payload = json.loads(claim.read_text(encoding="utf-8"))
                payload["queue_launch_started"] = True
                payload["queue_worker_spawn_intent"] = True
                payload["queue_worker_spawn_intent_at"] = D.goalflight_ledger.utc_now()
                D._write_json_atomic(claim, payload)
                raise subprocess.TimeoutExpired(argv, 1)

            D.subprocess.run = timeout_after_spawn_intent
            D._release_stale_capacity_for_drain = lambda: None
            D._run_drain_prelaunch_hook = lambda _agents: None
            payload = D._drain_queue_once(_drain_args(queue))
        finally:
            D.subprocess.run = original_run
            D._release_stale_capacity_for_drain = original_release
            D._run_drain_prelaunch_hook = original_hook
            os.environ.clear()
            os.environ.update(old_env)
        assert claimed, "precondition: drain never took a claim"
        assert payload["left_queued"] == 0, payload
        assert payload["pending_claims"] == 1, payload
        assert not path.exists(), payload
        assert claimed[0].exists(), "spawn-intent timeout released the in-flight claim"
        parked = json.loads(claimed[0].read_text(encoding="utf-8"))
        assert parked.get("queue_worker_spawn_intent") is True, parked


def test_launch_started_queued_ledger_is_not_restored() -> None:
    """Launch-started + queued ledger is the crash guard, not a capacity refusal."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "launch-started-queued-guard"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            now = D.goalflight_ledger.utc_now()
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "created_at": now,
                "dispatch_argv": ["--agent", "test-dispatch", "--dispatch-id", dispatch_id],
                "queue_launch_token": "queued-guard-token",
                "queue_launch_started": True,
                "queue_launch_started_at": now,
                "queue_launcher_pid": 99_999_997,
                "queue_launcher_identity": {"pid": 99_999_997},
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{dispatch_id}.tail"),
                    "status_json": str(tmp / f"{dispatch_id}.status.json"),
                    "agent": "test-dispatch",
                },
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "queued",
                    "terminal_state": "unknown",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "queue_launch_token": "queued-guard-token",
                    "dispatch_argv": list(entry["dispatch_argv"]),
                    "started_at": now,
                }
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] == 0, recovered
        assert claim.exists(), "crash-guard claim was restored while launch may be in flight"
        assert not (queue / f"{dispatch_id}.json").exists()


def test_tokenless_queued_ledger_does_not_bind_a_later_abandoned_claim() -> None:
    """Live b-208 shape: queued ledger stripped of the launch token.

    Restore writes ``queue_launch_token: None`` onto the ledger row. A later
    drain claims again, then the claimant dies. The leftover carrier has a
    new token; the row does not. That row is a different attempt, not
    non-terminal evidence about this claim. First recover stamps the orphan
    clock; the next recover with a closed stale window parks the carrier and
    republishes the queued envelope from the ledger.

    Staleness and death are not stubbed: created_at is 400s in the past, and
    the filename pid is probed with ``os.kill(pid, 0)`` and must be gone.
    """
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "b208-tokenless-queued"
        dead_pid = 99_999_991
        try:
            os.kill(dead_pid, 0)
        except ProcessLookupError:
            pass
        except PermissionError as exc:
            raise AssertionError(
                f"precondition: pid {dead_pid} must be absent, not live-other-user"
            ) from exc
        else:
            raise AssertionError(f"precondition: pid {dead_pid} is live")
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            created = (
                dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=400)
            ).isoformat()
            claim = queue / f"{dispatch_id}.json.claimed-{dead_pid}-1000"
            argv = ["--agent", "test-dispatch", "--dispatch-id", dispatch_id]
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "created_at": created,
                "dispatch_argv": argv,
                "claim_recovery_count": 1,
                "queue_launch_token": "later-abandoned-token",
                "request": {
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{dispatch_id}.tail"),
                    "status_json": str(tmp / f"{dispatch_id}.status.json"),
                    "agent": "test-dispatch",
                },
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "queued",
                    "terminal_state": "unknown",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "dispatch_argv": argv,
                    "started_at": created,
                    "claim_recovery_count": 1,
                    "status_path": str(tmp / f"{dispatch_id}.status.json"),
                    "stdout_path": str(tmp / f"{dispatch_id}.tail"),
                }
            )
            first = D._recover_claimed_queue_entries(queue, stale_s=0)
            first_claim_present = claim.exists()
            stamped = json.loads(claim.read_text(encoding="utf-8")) if first_claim_present else {}
            second = D._recover_claimed_queue_entries(queue, stale_s=0)
            queued_path = queue / f"{dispatch_id}.json"
            qfiles = list((queue / "quarantine").glob("*.quarantined*"))
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            second_claim_present = claim.exists()
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert first["restored"] == 0, first
        assert first["pending_launch"] >= 1, first
        assert any(
            row.get("reason") == "unlinked_quarantine_deferred"
            for row in first.get("pending_reasons") or []
        ), first
        assert first_claim_present, first
        assert stamped.get("orphan_first_seen_at"), stamped
        assert not second_claim_present, second
        assert qfiles, second
        assert second.get("quarantined", 0) == 1, second
        assert second.get("restored", 0) == 1, second
        assert queued_path.exists(), second
        queued = json.loads(queued_path.read_text(encoding="utf-8"))
        assert queued.get("state") == "queued", queued
        assert list(queued.get("dispatch_argv") or []) == argv
        assert record.get("state") == "queued", record


def test_blocked_capacity_missing_carrier_republishes_or_surfaces() -> None:
    """Carrier-less blocked_capacity must not vanish from pending_reasons."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        dispatch_id = "blocked-capacity-missing"
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            now = D.goalflight_ledger.utc_now()
            argv = ["--agent", "test-dispatch", "--dispatch-id", dispatch_id]
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "blocked_capacity",
                    "terminal_state": "blocked_capacity",
                    "agent": "test-dispatch",
                    "project_root": str(tmp),
                    "dispatch_argv": argv,
                    "started_at": now,
                    "status_path": str(tmp / f"{dispatch_id}.status.json"),
                    "stdout_path": str(tmp / f"{dispatch_id}.tail"),
                }
            )
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            queued_path = queue / f"{dispatch_id}.json"
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] + recovered.get("pending_launch", 0) >= 1, recovered
        if queued_path.exists():
            queued = json.loads(queued_path.read_text(encoding="utf-8"))
            assert queued.get("state") == "queued", queued
            assert record.get("state") == "queued", record
        else:
            reasons = [str(row.get("reason") or "") for row in recovered.get("pending_reasons") or []]
            assert reasons, recovered
            assert "pre_admission_deferred" in reasons or any("blocked" in r for r in reasons), recovered


def test_drain_orders_by_priority_then_created_at_fifo() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        launched: list[str] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            paths = [
                _write_queue_entry(
                    queue,
                    "bulk-new",
                    filename="000-bulk-new",
                    priority="bulk",
                    created_at="2026-01-01T00:05:00+00:00",
                ),
                _write_queue_entry(
                    queue,
                    "normal-new",
                    filename="001-normal-new",
                    priority="normal",
                    created_at="2026-01-01T00:04:00+00:00",
                ),
                _write_queue_entry(
                    queue,
                    "critical-new",
                    filename="002-critical-new",
                    priority="critical",
                    created_at="2026-01-01T00:03:00+00:00",
                ),
                _write_queue_entry(
                    queue,
                    "bulk-old",
                    filename="003-bulk-old",
                    priority="bulk",
                    created_at="2026-01-01T00:00:00+00:00",
                ),
                _write_queue_entry(
                    queue,
                    "normal-old",
                    filename="004-normal-old",
                    priority="normal",
                    created_at="2026-01-01T00:01:00+00:00",
                ),
                _write_queue_entry(
                    queue,
                    "critical-old",
                    filename="005-critical-old",
                    priority="critical",
                    created_at="2026-01-01T00:02:00+00:00",
                ),
            ]
            for offset, path in enumerate(paths):
                stamp = time.time() + len(paths) - offset
                os.utime(path, (stamp, stamp))
            with _record_drain_launch_order(launched):
                payload = D._drain_queue_once(_drain_args(queue))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        expected = ["critical-old", "critical-new", "normal-old", "normal-new", "bulk-old", "bulk-new"]
        assert launched == expected
        assert payload["launched"] == len(expected), payload
        assert payload["remaining"] == 0, payload
        assert [row["dispatch_id"] for row in payload["details"]] == expected


def test_drain_degrades_unknown_priority_and_retains_bad_json_prescan() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        launched: list[str] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_queue_entry(
                queue,
                "bulk-oldest",
                filename="000-bulk-oldest",
                priority="bulk",
                created_at="2026-01-01T00:00:00+00:00",
            )
            _write_queue_entry(
                queue,
                "missing-priority",
                filename="010-missing-priority",
                priority=None,
                created_at="2026-01-01T00:01:00+00:00",
            )
            _write_queue_entry(
                queue,
                "garbage-priority",
                filename="011-garbage-priority",
                priority="urgent",
                created_at="2026-01-01T00:02:00+00:00",
            )
            bad_json = queue / "012-bad-json.json"
            bad_json.write_text("{not json", encoding="utf-8")
            _write_queue_entry(
                queue,
                "critical-newer",
                filename="999-critical-newer",
                priority="critical",
                created_at="2026-01-01T00:03:00+00:00",
            )
            with _record_drain_launch_order(launched):
                payload = D._drain_queue_once(_drain_args(queue, limit=4))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert launched == ["critical-newer", "missing-priority", "garbage-priority"], payload
        assert payload["launched"] == 3, payload
        assert payload["failed"] == 0, payload
        assert payload["remaining"] == 2, payload
        assert (tmp / "state" / "dispatch-queue" / "000-bulk-oldest.json").exists()
        assert bad_json.exists(), "canonical drain must retain unreadable backlog entries"
        unreadable = next(
            row for row in payload["details"] if row.get("dispatch_id") == "012-bad-json"
        )
        assert unreadable["reason"] == "unreadable_queue_entry", unreadable


def test_drain_retains_valid_entry_on_stale_prescan_read_error() -> None:
    """A stale pre-scan error must fail closed without tombstoning the entry."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        old_candidate = D._queue_entry_drain_candidate
        launched: list[str] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_queue_entry(
                queue,
                "stale-scan-survivor",
                filename="000-stale-scan-survivor",
                priority="normal",
                created_at="2026-01-01T00:00:00+00:00",
            )

            def stale_candidate(path):
                # Keep the real (valid) sort key but force a stale pre-scan miss.
                sort_key, p, _entry, _err = old_candidate(path)
                return (sort_key, p, None, "StaleSimulated")

            D._queue_entry_drain_candidate = stale_candidate
            with _record_drain_launch_order(launched):
                payload = D._drain_queue_once(_drain_args(queue))
        finally:
            D._queue_entry_drain_candidate = old_candidate
            os.environ.clear()
            os.environ.update(old_env)
        assert launched == [], payload
        assert payload["launched"] == 0, payload
        assert payload["left_queued"] == 1, payload
        assert payload["failed"] == 0, payload
        assert payload["remaining"] == 1, payload
        assert (queue / "000-stale-scan-survivor.json").exists(), payload
        assert not list((tmp / "state" / "dispatch-queue").glob("*.failed")), payload
        assert payload["details"][-1]["reason"] == "unreadable_queue_entry", payload


def test_stale_claim_without_worker_record_is_recovered() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            project = tmp / "project"
            project.mkdir()
            age_s = D.QUEUE_CLAIM_STALE_S + 83.0
            created_at = (
                dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=age_s)
            ).isoformat()
            queued = queue / "recover-me.json"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": "recover-me",
                "shape": "bash",
                "project_root": str(project),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["recover-me-task"],
                "queue_launch_token": "recover-me-token",
                "created_at": created_at,
                "request": {
                    "cwd": str(project),
                    "shape": "bash",
                    "tail": str(tmp / "recover-me.tail"),
                    "task_ids": ["recover-me-task"],
                },
            }
            queued.write_text(json.dumps(entry), encoding="utf-8")
            claimant = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import os,sys,time; from pathlib import Path; "
                        "p=Path(sys.argv[1]); "
                        "q=p.with_name(f'{p.name}.claimed-{os.getpid()}-{int(time.time()*1000)}'); "
                        "p.rename(q); print(os.getpid())"
                    ),
                    str(queued),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            claimant_pid = int(claimant.stdout.strip())
            claim = next(queue.glob("recover-me.json.claimed-*"))
            os.utime(claim, (time.time() - age_s, time.time() - age_s))

            record = D._find_dispatch_record("recover-me")
            tail = D._entry_tail_path(entry, record)
            transport = D._entry_transport(entry, record)
            locality = "remote" if transport == "fleet" or D._entry_node(entry, record) else "local"
            filesystem = D._tail_filesystem_identity(tail, locality=locality)
            capability = D._probe_flock_capability(
                transport=transport,
                node=None,
                tail_path=tail,
                filesystem=filesystem,
            )
            admission = D.classify_reconciliation_admission(
                entry,
                time.time(),
                stale_s=D.QUEUE_CLAIM_STALE_S,
            )
            mode = D.resolve_reconciliation_mode(
                transport=transport,
                node=None,
                locality=locality,
                tail_path=tail,
                tail_filesystem=filesystem,
                flock_probe=capability,
                producer_set_authoritative=D._producer_set_authoritative(entry, admission),
                node_authority_available=False,
                worker_tail_lock_contract=True,
            )
            result = D._recover_claimed_queue_entries(
                queue,
                stale_s=D.QUEUE_CLAIM_STALE_S,
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert D.goalflight_ledger.process_identity(claimant_pid) is None
        assert admission is D.PreAdmitClass.STALE_NO_SPAWN
        assert D.ADMISSION_DECISION[admission] is D.AdmissionAction.ADMIT_TO_GATE
        assert transport == "bash" and locality == "local"
        assert capability is D.FlockCapability.COHERENT_LOCAL
        assert filesystem.locality == "local"
        assert mode is D.ReconciliationMode.LOCAL_FLOCK
        assert result["restored"] == 1, result
        assert (tmp / "state" / "dispatch-queue" / "recover-me.json").exists()
        assert not claim.exists()


def test_reconcile_refusal_paths_surface_distinct_recovery_reasons() -> None:
    original_tail_gate = D._tail_reconciliation_lock
    original_acquire = D.acquire_reconcile_locks

    class BusyGate:
        def __enter__(self):
            raise D._TailLockBusy("injected busy tail")

        def __exit__(self, *_args):
            return None

    cases = {
        "A": D.ReconcileRefusalReason.PRE_ADMISSION_DEFERRED,
        "B": D.ReconcileRefusalReason.RECONCILIATION_MODE_DEFERRED,
        "C": D.ReconcileRefusalReason.TAIL_GATE_DEFERRED,
        "D_queue": D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED,
        "D_task_store": D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED,
        "D_ledger": D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED,
        "D_error": D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED,
    }
    downstream_results = {
        "D_queue": D.AcquireResult.QUEUE_LOCK_DEFERRED,
        "D_task_store": D.AcquireResult.TASK_STORE_LOCK_DEFERRED,
        "D_ledger": D.AcquireResult.LEDGER_LOCK_DEFERRED,
        "D_error": D.AcquireResult.LOCK_ERROR_DEFERRED,
    }
    observed: dict[str, dict] = {}
    try:
        for branch, expected_reason in cases.items():
            with tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                env = _b065_env(tmp)
                old_env = os.environ.copy()
                try:
                    os.environ.clear()
                    os.environ.update(env)
                    queue = tmp / "state" / "dispatch-queue"
                    project = tmp / "project"
                    queue.mkdir(parents=True)
                    project.mkdir()
                    age_s = 0.0 if branch == "A" else D.QUEUE_CLAIM_STALE_S + 83.0
                    created_at = (
                        dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=age_s)
                    ).isoformat()
                    dispatch_id = f"refusal-{branch.lower()}"
                    claim = queue / f"{dispatch_id}.json.claimed-99999991"
                    entry = {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "shape": "bash",
                        "project_root": str(project),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": [f"task-{branch.lower()}"],
                        "queue_launch_token": f"token-{branch.lower()}",
                        "queue_tail_flock_contract": branch != "B",
                        "created_at": created_at,
                        "request": {
                            "cwd": str(project),
                            "shape": "bash",
                            "tail": str(tmp / f"{dispatch_id}.tail"),
                            "task_ids": [f"task-{branch.lower()}"],
                        },
                    }
                    claim.write_text(json.dumps(entry), encoding="utf-8")
                    os.utime(claim, (time.time() - age_s, time.time() - age_s))

                    D._tail_reconciliation_lock = (
                        (lambda _tail: BusyGate())
                        if branch == "C"
                        else original_tail_gate
                    )
                    D.acquire_reconcile_locks = (
                        (lambda *_args, _result=downstream_results[branch], **_kwargs: _result)
                        if branch in downstream_results
                        else original_acquire
                    )
                    if branch == "A":
                        direct = D._begin_reconcile_transaction(
                            entry,
                            queue_dir=queue,
                            stale_s=D.QUEUE_CLAIM_STALE_S,
                            need_queue=True,
                            need_task_store=True,
                            need_ledger=True,
                            admission=D.PreAdmitClass.NOT_STALE,
                        )
                        assert direct.transaction is None, direct
                        assert direct.refusal is not None, direct
                        assert (
                            direct.refusal.reason
                            is D.ReconcileRefusalReason.PRE_ADMISSION_DEFERRED
                        ), direct
                    result = D._recover_claimed_queue_entries(
                        queue,
                        stale_s=D.QUEUE_CLAIM_STALE_S,
                    )
                    assert result["pending_launch"] == 1, (branch, result)
                    assert claim.exists(), (branch, result)
                    assert len(result["pending_reasons"]) == 1, (branch, result)
                    detail = result["pending_reasons"][0]
                    assert detail["reason"] == expected_reason.value, (branch, detail)
                    observed[branch] = detail
                finally:
                    os.environ.clear()
                    os.environ.update(old_env)
    finally:
        D._tail_reconciliation_lock = original_tail_gate
        D.acquire_reconcile_locks = original_acquire

    assert observed["A"]["admission"] == D.PreAdmitClass.NOT_STALE.value
    assert observed["B"]["mode"] == D.ReconciliationMode.FAIL_CLOSED_DEFER.value
    assert observed["B"]["transport"] == "bash"
    assert observed["B"]["locality"] == "local"
    assert observed["B"]["capability"] == D.FlockCapability.COHERENT_LOCAL.value
    assert observed["B"]["filesystem"]["locality"] == "local"
    assert observed["C"]["detail"] == D._TailLockBusy.__name__
    for branch, expected in downstream_results.items():
        assert observed[branch]["detail"] == expected.value, (branch, observed[branch])


def test_failed_claim_tombstone_is_not_recovered() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            failed = queue / "bad.json.claimed-123.failed"
            failed.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "dispatch_id": "bad",
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "state": "failed",
                    }
                ),
                encoding="utf-8",
            )
            os.utime(failed, (time.time() - 60, time.time() - 60))
            result = D._recover_claimed_queue_entries(queue, stale_s=0)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0 and result["cleared"] == 0 and result["pending_launch"] == 0, result
        assert failed.exists()
        assert not (tmp / "state" / "dispatch-queue" / "bad.json").exists()


def test_fresh_token_only_claim_waits_for_stale_window() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            claim = queue / "fresh-token-only.json.claimed-123"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": "fresh-token-only",
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "queue_launch_token": "fresh-token",
                    }
                ),
                encoding="utf-8",
            )
            result = D._recover_claimed_queue_entries(queue, stale_s=3600)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0 and result["cleared"] == 0 and result["pending_launch"] == 1, result
        assert claim.exists()
        assert not (queue / "fresh-token-only.json").exists()


def test_stale_claim_launch_token_requires_matching_worker_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            token_only_claim = queue / "token-only.json.claimed-123"
            token_only_claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": "token-only",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["token-only-task"],
                        "queue_launch_token": "token-only",
                    }
                ),
                encoding="utf-8",
            )
            os.utime(token_only_claim, (time.time() - 60, time.time() - 60))
            restored = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert restored["restored"] == 1 and restored["cleared"] == 0, restored
            restored_path = queue / "token-only.json"
            assert restored_path.exists()
            restored_entry = json.loads(restored_path.read_text(encoding="utf-8"))
            assert restored_entry["state"] == "queued", restored_entry
            assert "queue_launch_token" not in restored_entry, restored_entry
            assert restored_entry.get("claim_recovery_count") == 1, restored_entry
            assert not token_only_claim.exists()
            restored_path.unlink()

            # Spawn intent without a durable PID/producer set is indeterminate;
            # stale time never upgrades it to death (round-5 fail closed).
            crash_claim = queue / "crash-window.json.claimed-123"
            crash_status = tmp / "crash-window.status.json"
            crash_tail = tmp / "crash-window.tail"
            crash_claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": "crash-window",
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["b-065-crash"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(tmp),
                            "tail": str(crash_tail),
                            "status_json": str(crash_status),
                            "task_ids": ["b-065-crash"],
                        },
                        "queue_launch_token": "intent-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                    }
                ),
                encoding="utf-8",
            )
            os.utime(crash_claim, (time.time() - 60, time.time() - 60))
            recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            assert recovered["restored"] == 0 and recovered["cleared"] == 0, recovered
            assert recovered["pending_launch"] >= 1, recovered
            assert crash_claim.exists()
            assert not (queue / "crash-window.json").exists()
            assert not (tmp / "state" / "runs.d" / "crash-window.json").exists()
            assert not crash_status.exists()
            crash_claim.unlink()

            matched_claim = queue / "matched.json.claimed-123"
            matched_claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "dispatch_id": "matched",
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "queue_launch_token": "matched-token",
                        "queue_launch_started": True,
                    }
                ),
                encoding="utf-8",
            )
            os.utime(matched_claim, (time.time() - 60, time.time() - 60))
            with _sleeping_worker() as worker:
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": "matched",
                        "state": "running",
                        "terminal_state": "unknown",
                        "worker_pid": worker.pid,
                        "worker_identity": D.goalflight_ledger.process_identity(worker.pid),
                        "queue_launch_token": "matched-token",
                        "started_at": D.goalflight_ledger.utc_now(),
                    }
                )
                cleared = D._recover_claimed_queue_entries(queue, stale_s=0)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        # The token-matched identity-live ledger row proves launch accounting.
        # Missing task linkage is not orphan evidence, so the redundant carrier
        # is cleared without quarantining or touching the live worker record.
        assert cleared["restored"] == 0, cleared  # never re-launch a live dispatch
        assert cleared["cleared"] == 1, cleared
        assert cleared["quarantined"] == 0, cleared
        # pending_launch == 2: the matched ledger row (LIVE → deferred by the
        # carrier-less ledger scan after its redundant carrier was cleared) plus the
        # carrier-less "queued" token-only row left over from the phase-1 restore.
        assert cleared["pending_launch"] == 2, cleared
        assert cleared["ledger_terminalized"] == 0, cleared
        assert not matched_claim.exists(), "identity-live launch carrier is redundant"
        parked = queue / "quarantine" / "matched.json.claimed-123.quarantined"
        assert not parked.exists(), "live worker must never be labeled an orphan"
        assert not (tmp / "state" / "dispatch-queue" / "matched.json").exists()
        record = json.loads((tmp / "state" / "runs.d" / "matched.json").read_text(encoding="utf-8"))
        assert record["state"] == "running", record  # live worker record untouched


def test_fresh_live_unlinked_claim_is_not_quarantined() -> None:
    """Missing task linkage is ambiguous while the token-matched worker is live."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "fresh-live-unlinked"
            token = "fresh-live-token"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            with _sleeping_worker() as worker:
                identity = D.goalflight_ledger.process_identity(worker.pid)
                claim.write_text(
                    json.dumps(
                        {
                            "schema": D.DISPATCH_QUEUE_SCHEMA,
                            "state": "claimed",
                            "dispatch_id": dispatch_id,
                            "dispatch_argv": ["--agent", "test-dispatch"],
                            "created_at": D.goalflight_ledger.utc_now(),
                            "queue_launch_token": token,
                            "queue_launch_started": True,
                            "queue_worker_pid": worker.pid,
                            "queue_worker_identity": identity,
                        }
                    ),
                    encoding="utf-8",
                )
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "state": "running",
                        "terminal_state": "unknown",
                        "worker_pid": worker.pid,
                        "worker_identity": identity,
                        "queue_launch_token": token,
                        "started_at": D.goalflight_ledger.utc_now(),
                    }
                )

                result = D._recover_claimed_queue_entries(queue, stale_s=300)
                record = D._find_dispatch_record(dispatch_id)

            assert result["quarantined"] == 0, result
            assert result["cleared"] == 1, result
            assert not claim.exists(), "identity-live launch carrier is redundant"
            assert not list((queue / "quarantine").glob("*"))
            assert record is not None and record["state"] == "running", record
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def test_observed_unlinked_terminal_orphan_is_quarantined() -> None:
    """A token-matched terminal orphan remains recoverable after observation."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "observed-terminal-orphan"
            token = "observed-terminal-token"
            tail = tmp / f"{dispatch_id}.tail"
            tail.write_text("worker stopped without task linkage\n", encoding="utf-8")
            claim = queue / f"{dispatch_id}.json.claimed-1"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "project_root": str(tmp),
                        "created_at": "2000-01-01T00:00:00+00:00",
                        "queue_launch_token": token,
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "request": {"cwd": str(tmp), "tail": str(tail)},
                        **_dead_producer_fields(at="2000-01-01T00:00:00+00:00"),
                    }
                ),
                encoding="utf-8",
            )
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "worker_dead",
                    "terminal_state": "failed",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "queue_launch_token": token,
                    "started_at": "2000-01-01T00:00:00+00:00",
                    "ended_at": "2000-01-01T00:01:00+00:00",
                }
            )

            with _process_snapshot([]):
                first = D._recover_claimed_queue_entries(queue, stale_s=0)
            staged = json.loads(claim.read_text(encoding="utf-8"))
            assert first["quarantined"] == 0, first
            assert staged.get("orphan_first_seen_at"), staged

            with _process_snapshot([]):
                second = D._recover_claimed_queue_entries(queue, stale_s=0)
            parked_paths = list((queue / "quarantine").glob("*.quarantined*"))
            assert len(parked_paths) == 1, (second, staged, claim.exists())
            parked = json.loads(parked_paths[0].read_text(encoding="utf-8"))

            assert second["quarantined"] == 1, second
            assert not claim.exists()
            assert len(parked_paths) == 1, parked_paths
            evidence = parked.get("quarantine_evidence") or {}
            assert evidence.get("basis") == "observed_unlinked_terminal_record", evidence
            assert evidence.get("record_token_matches_claim") is True, evidence
            assert evidence.get("worker_identity_status") == "dead", evidence
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def test_terminal_record_with_live_worker_identity_is_preserved() -> None:
    """Terminal metadata cannot outweigh a positively live worker identity."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            claim = queue / "terminal-live-worker.json.claimed-1"
            token = "terminal-live-worker-token"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": "terminal-live-worker",
                "dispatch_argv": ["--agent", "test-dispatch"],
                "created_at": "2000-01-01T00:00:00+00:00",
                "orphan_first_seen_at": "2000-01-01T00:00:00+00:00",
                "queue_launch_token": token,
                "queue_launch_started": True,
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")

            with _sleeping_worker() as worker:
                record = {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "terminal-live-worker",
                    "state": "worker_dead",
                    "terminal_state": "failed",
                    "worker_pid": worker.pid,
                    "worker_identity": D.goalflight_ledger.process_identity(worker.pid),
                    "queue_launch_token": token,
                }
                parked = D._quarantine_unlinked_claim_if_observed_orphan(
                    claim,
                    entry,
                    record,
                    reason="terminal_live_worker_test",
                    stale_s=0,
                )

            assert parked is None
            assert claim.exists()
            assert not list((queue / "quarantine").glob("*"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def test_live_unlinked_cleanup_sites_agree_never_to_quarantine() -> None:
    """Positive cleanup and the lower orphan site reject the same live evidence."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            actions: list[str] = []
            claims: list[Path] = []
            original_classify = D.classify_reconciliation_admission
            with _sleeping_worker() as worker:
                identity = D.goalflight_ledger.process_identity(worker.pid)
                for site in ("positive", "transaction"):
                    dispatch_id = f"shared-live-policy-{site}"
                    token = f"shared-live-policy-{site}-token"
                    claim = queue / f"{dispatch_id}.json.claimed-1"
                    claims.append(claim)
                    entry = {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "created_at": D.goalflight_ledger.utc_now(),
                        "queue_launch_token": token,
                        "queue_launch_started": True,
                        "queue_worker_pid": worker.pid,
                        "queue_worker_identity": identity,
                    }
                    claim.write_text(json.dumps(entry), encoding="utf-8")
                    D.goalflight_ledger.write_record(
                        {
                            "schema": D.goalflight_ledger.SCHEMA,
                            "dispatch_id": dispatch_id,
                            "state": "running",
                            "terminal_state": "unknown",
                            "worker_pid": worker.pid,
                            "worker_identity": identity,
                            "queue_launch_token": token,
                            "started_at": D.goalflight_ledger.utc_now(),
                        }
                    )

                    if site == "positive":
                        action = D._positive_live_carrier_cleanup(claim, entry, queue, stale_s=300)
                    else:
                        # Force this focused policy test past the LIVE fast path
                        # so it reaches the lower unlinked quarantine call site
                        # with otherwise identical token-matched live evidence.
                        D.classify_reconciliation_admission = (
                            lambda *_args, **_kwargs: D.PreAdmitClass.STALE_NO_SPAWN
                        )
                        try:
                            action = D._reconcile_claim_transaction(
                                claim,
                                entry,
                                queue_dir=queue,
                                reason="shared_live_policy_transaction",
                                stale_s=0,
                            ).action
                        finally:
                            D.classify_reconciliation_admission = original_classify
                    actions.append(action)

            assert actions == ["cleared", "pending"], actions
            assert not claims[0].exists(), claims
            assert claims[1].exists(), claims
            assert not list((queue / "quarantine").glob("*"))
        finally:
            D.classify_reconciliation_admission = original_classify
            os.environ.clear()
            os.environ.update(old_env)


def test_positive_live_cleanup_reports_exact_pending_reason() -> None:
    """A live worker stays protected while each cleanup refusal remains diagnosable."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_q_lock = D.try_acquire_queue_lock
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "live-cleanup-reasons"
            token = "live-cleanup-token"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            with _sleeping_worker() as worker:
                identity = D.goalflight_ledger.process_identity(worker.pid)
                entry = {
                    "schema": D.DISPATCH_QUEUE_SCHEMA,
                    "state": "claimed",
                    "dispatch_id": dispatch_id,
                    "dispatch_argv": ["--agent", "test-dispatch"],
                    "created_at": D.goalflight_ledger.utc_now(),
                    "queue_launch_token": token,
                    "queue_launch_started": True,
                    "queue_worker_pid": worker.pid,
                    "queue_worker_identity": identity,
                }
                claim.write_text(json.dumps(entry), encoding="utf-8")
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "state": "running",
                        "terminal_state": "unknown",
                        "worker_pid": worker.pid,
                        "worker_identity": identity,
                        "queue_launch_token": token,
                        "started_at": D.goalflight_ledger.utc_now(),
                    }
                )

                def assert_recovery_reason(expected: str) -> None:
                    result = D._recover_claimed_queue_entries(queue, stale_s=300)
                    assert result["pending_launch"] == 1, result
                    assert [item["reason"] for item in result["pending_reasons"]] == [
                        expected
                    ], result
                    assert claim.exists(), f"{expected} must preserve live carrier"

                D.try_acquire_queue_lock = lambda *_args, **_kwargs: None
                assert_recovery_reason("queue_lock_deferred")

                def raise_lock_error(*_args, **_kwargs):
                    raise OSError("injected queue lock open error")

                D.try_acquire_queue_lock = raise_lock_error
                assert_recovery_reason("queue_lock_error_deferred")

                def corrupt_claim_after_lock(*args, **kwargs):
                    handle = original_q_lock(*args, **kwargs)
                    assert handle is not None
                    claim.write_text("{", encoding="utf-8")
                    return handle

                claim.write_text(json.dumps(entry), encoding="utf-8")
                D.try_acquire_queue_lock = corrupt_claim_after_lock
                assert_recovery_reason("claim_read_deferred")

                def replace_token_after_lock(*args, **kwargs):
                    handle = original_q_lock(*args, **kwargs)
                    assert handle is not None
                    claim.write_text(
                        json.dumps({**entry, "queue_launch_token": "replacement-token"}),
                        encoding="utf-8",
                    )
                    return handle

                claim.write_text(json.dumps(entry), encoding="utf-8")
                D.try_acquire_queue_lock = replace_token_after_lock
                assert_recovery_reason("launch_token_changed")
        finally:
            D.try_acquire_queue_lock = original_q_lock
            os.environ.clear()
            os.environ.update(old_env)


def test_unlinked_no_record_quarantine_freezes_ledger_absence() -> None:
    """A destructive no-row inference acquires L even when the first read is empty."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_begin = D._begin_reconcile_transaction
        observed_need_ledger: list[bool] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            claim = queue / "unlinked-no-record.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": "unlinked-no-record",
                "dispatch_argv": ["--agent", "test-dispatch"],
                "created_at": "2000-01-01T00:00:00+00:00",
                "queue_launch_token": "unlinked-no-record-token",
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")

            def capture_begin(*_args, **kwargs):
                observed_need_ledger.append(bool(kwargs.get("need_ledger")))
                return D._BeginReconcileResult(
                    refusal=D._ReconcileRefusal(
                        D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED,
                        D.PreAdmitClass.STALE_NO_SPAWN,
                        D.AcquireResult.LEDGER_LOCK_DEFERRED.value,
                    )
                )

            D._begin_reconcile_transaction = capture_begin
            action = D._reconcile_claim_transaction(
                claim,
                entry,
                queue_dir=queue,
                reason="unlinked_no_record_lock_test",
                stale_s=0,
            ).action

            assert action == "pending", action
            assert observed_need_ledger == [True], observed_need_ledger
            assert claim.exists()
        finally:
            D._begin_reconcile_transaction = original_begin
            os.environ.clear()
            os.environ.update(old_env)


def test_stale_claim_result_marker_with_rate_limit_text_completes() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "queued-result-rate-mention"
            tail = tmp / f"{dispatch_id}.tail"
            status = tmp / f"{dispatch_id}.status.json"
            tail.write_text(
                "work finished\nRESULT: queued-result-rate-mention — completed; notes mention rate limit handling\n",
                encoding="utf-8",
            )
            claim = queue / f"{dispatch_id}.json.claimed-123"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "agent": "codex",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "codex"],
                        "task_ids": ["queued-result-rate-mention-task"],
                        "request": {
                            "agent": "codex",
                            "cwd": str(tmp),
                            "tail": str(tail),
                            "status_json": str(status),
                            "task_ids": ["queued-result-rate-mention-task"],
                        },
                        "queue_launch_token": "queued-result-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                        **_dead_producer_fields(),
                        "queue_worker_pid": 99_999_991,
                        "queue_worker_identity": {"pid": 99_999_991},
                        "queue_worker_pgid": 99_999_991,
                        "queue_worker_group_leader_identity": {"pid": 99_999_991},
                        "queue_worker_identity_snapshot_at": D.goalflight_ledger.utc_now(),
                        "queue_producer_group_contract": True,
                        "queue_producer_group_contract_enforced": True,
                        "queue_tail_flock_contract": True,
                    }
                ),
                encoding="utf-8",
            )
            os.utime(claim, (time.time() - 60, time.time() - 60))
            original_snapshot = D._process_snapshot
            D._process_snapshot = lambda: []
            try:
                recovered = D._recover_claimed_queue_entries(queue, stale_s=0)
            finally:
                D._process_snapshot = original_snapshot
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert recovered["restored"] == 0 and recovered["cleared"] == 1, recovered
        record = json.loads((tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8"))
        assert record["state"] == "complete", record
        assert record["terminal_state"] == "complete", record
        assert record.get("error", {}).get("message") != "dispatch_worker_rate_limited", record
        status_payload = json.loads(status.read_text(encoding="utf-8"))
        assert status_payload["state"] == "complete", status_payload
        assert status_payload.get("terminal_marker", {}).get("kind") == "RESULT", status_payload


def test_claim_recovery_terminal_marker_normalization_is_moonshot_family() -> None:
    with tempfile.TemporaryDirectory() as td:
        tail = Path(td) / "normalized-marker.tail"
        tail.write_text(
            "  COMPLETE: normalized-terminal-marker — normalized terminal marker\n",
            encoding="utf-8",
        )
        entry = {"dispatch_id": "normalized-terminal-marker"}

        for agent in ("codex", "grok"):
            state, reason, marker = D._resolve_claim_terminal_outcome(
                entry,
                reason="stale_claim_launch_token_lost",
                tail=tail,
                ignore_prefix_lines=[],
                agent=agent,
            )
            assert state == "worker_dead", (agent, state, reason, marker)
            assert marker is None, (agent, marker)

        # The current handle normalizes kimi-dialect continuation markers...
        state, reason, marker = D._resolve_claim_terminal_outcome(
            entry,
            reason="stale_claim_launch_token_lost",
            tail=tail,
            ignore_prefix_lines=[],
            agent="moonshot",
        )
        assert state == "complete", (state, reason, marker)
        assert marker and marker["kind"] == "COMPLETE", marker

        # ...and so does a LEGACY record carrying the retired agent value.
        state, reason, marker = D._resolve_claim_terminal_outcome(
            entry,
            reason="stale_claim_launch_token_lost",
            tail=tail,
            ignore_prefix_lines=[],
            agent="kimi",
        )
        assert state == "complete", (state, reason, marker)
        assert marker and marker["kind"] == "COMPLETE", marker


def test_drain_replay_argv_injects_queue_control_flags() -> None:
    """Poison-pair: drain replay must inject _drain_launch_argv queue-control flags.

    Regression guard (audit-r24-1): existing drain tests only checked dispatch_id
    recording; dropping --from-queue / --queue-launch-token / --queue-claim-path /
    --launch-detached / --capacity-wait-s from replay argv would not fail CI.
    """
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        captured_argv: list[list[str]] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_queue_entry(queue, "argv-guard", filename="000-argv-guard")
            old_run = D.subprocess.run

            def fake_run(argv, **kwargs):
                argv = list(argv)
                if not any("goalflight_dispatch.py" in str(part) for part in argv):
                    return old_run(argv, **kwargs)
                captured_argv.append(argv)
                try:
                    dispatch_id = argv[argv.index("--dispatch-id") + 1]
                    queue_launch_token = argv[argv.index("--queue-launch-token") + 1]
                except (ValueError, IndexError):
                    return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "agent": "test-dispatch",
                        "engine": "test-dispatch",
                        "shape": "bash",
                        "transport": "dispatch",
                        "project_root": str(ROOT),
                        "worker_pid": os.getpid(),
                        "worker_identity": D.goalflight_ledger.process_identity(os.getpid()),
                        "stdout_path": str(ROOT / "test.tail"),
                        "status_path": str(ROOT / "test.status.json"),
                        "state": "running",
                        "terminal_state": "unknown",
                        "queue_launch_token": queue_launch_token,
                        "started_at": D.goalflight_ledger.utc_now(),
                    }
                )
                return subprocess.CompletedProcess(
                    argv,
                    0,
                    stdout=f"DISPATCH-LAUNCHED {dispatch_id}\n",
                    stderr="",
                )

            D.subprocess.run = fake_run
            payload = D._drain_queue_once(_drain_args(queue, limit=1))
        finally:
            D.subprocess.run = old_run
            os.environ.clear()
            os.environ.update(old_env)
        assert payload["launched"] == 1, payload
        assert len(captured_argv) == 1, captured_argv
        argv = captured_argv[0]
        required_flags = (
            "--from-queue",
            "--queue-launch-token",
            "--queue-claim-path",
            "--launch-detached",
            "--capacity-wait-s",
            "--dispatch-id",
        )
        for flag in required_flags:
            assert flag in argv, f"missing queue-control flag {flag!r} in replay argv: {argv}"
        assert argv[argv.index("--dispatch-id") + 1] == "argv-guard"
        assert argv[argv.index("--capacity-wait-s") + 1] == "0.0"
        claim_flag_idx = argv.index("--queue-claim-path")
        claim_path = Path(argv[claim_flag_idx + 1])
        assert claim_path.name.startswith("000-argv-guard.json.claimed-"), claim_path
        token = argv[argv.index("--queue-launch-token") + 1]
        assert token, "drain must inject a non-empty queue launch token"


def test_drain_requires_token_matched_ledger_before_clearing_claim() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        old_run = D.subprocess.run
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            _write_queue_entry(queue, "stdout-only-launch", filename="stdout-only-launch")

            def fake_run(argv, **_kwargs):
                if any(Path(str(arg)).name == "goalflight_dispatch.py" for arg in argv):
                    return subprocess.CompletedProcess(
                        list(argv),
                        0,
                        stdout='DISPATCH-LAUNCHED {"dispatch_id":"stdout-only-launch"}\n',
                        stderr="",
                    )
                return old_run(argv, **_kwargs)

            D.subprocess.run = fake_run
            payload = D._drain_queue_once(_drain_args(queue))
        finally:
            D.subprocess.run = old_run
            os.environ.clear()
            os.environ.update(old_env)
        assert payload["launched"] == 0, payload
        assert payload["pending_claims"] == 1, payload
        assert payload["failed"] == 1, payload
        assert list(queue.glob("stdout-only-launch.json.claimed-*")), "claim cleared without ledger confirm"


def test_legacy_claim_dead_worker_without_token_defers_fail_closed() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            worker = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                cwd=ROOT,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            try:
                assert _wait_for(lambda: D.goalflight_ledger.process_identity(worker.pid) is not None)
                identity = D.goalflight_ledger.process_identity(worker.pid)
                dead_pid = worker.pid
            finally:
                worker.terminate()
                worker.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "legacy-dead-worker",
                    "project_root": str(tmp),
                    "state": "running",
                    "terminal_state": "unknown",
                    "worker_pid": dead_pid,
                    "worker_identity": identity,
                    "task_ids": ["legacy-dead-worker-task"],
                    "started_at": D.goalflight_ledger.utc_now(),
                }
            )
            claim = queue / "legacy-dead-worker.json.claimed-123"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": "legacy-dead-worker",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["legacy-dead-worker-task"],
                    }
                ),
                encoding="utf-8",
            )
            os.utime(claim, (time.time() - 60, time.time() - 60))
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0 and result["cleared"] == 0, result
        assert result["pending_launch"] >= 1, result
        assert not (queue / "legacy-dead-worker.json").exists()
        assert claim.exists()


def test_token_mismatch_recovery_preserves_live_worker_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            with _sleeping_worker() as worker:
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": "token-mismatch-live-worker",
                        "state": "running",
                        "terminal_state": "unknown",
                        "worker_pid": worker.pid,
                        "worker_identity": D.goalflight_ledger.process_identity(worker.pid),
                        "queue_launch_token": "different-token",
                        "started_at": D.goalflight_ledger.utc_now(),
                    }
                )
                claim = queue / "token-mismatch-live-worker.json.claimed-123"
                claim.write_text(
                    json.dumps(
                        {
                            "schema": D.DISPATCH_QUEUE_SCHEMA,
                            "state": "claimed",
                            "dispatch_id": "token-mismatch-live-worker",
                            "agent": "test-dispatch",
                            "shape": "bash",
                            "project_root": str(ROOT),
                            "dispatch_argv": ["--agent", "test-dispatch"],
                            "request": {
                                "agent": "test-dispatch",
                                "cwd": str(ROOT),
                                "tail": str(tmp / "token-mismatch.tail"),
                                "status_json": str(tmp / "token-mismatch.status.json"),
                            },
                            "queue_launch_token": "claim-token",
                            "queue_launch_started": True,
                            "queue_worker_spawn_intent": True,
                            "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                        }
                    ),
                    encoding="utf-8",
                )
                os.utime(claim, (time.time() - 60, time.time() - 60))
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
                record = json.loads(
                    (tmp / "state" / "runs.d" / "token-mismatch-live-worker.json").read_text(encoding="utf-8")
                )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0 and result["cleared"] == 0 and result["pending_launch"] == 1, result
        assert claim.exists()
        assert record["state"] == "running", record
        assert record.get("terminal_state") == "unknown", record


def test_token_mismatch_recovery_preserves_terminal_worker_record() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            status_path = tmp / "token-mismatch-terminal.status.json"
            tail_path = tmp / "token-mismatch-terminal.tail"
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "token-mismatch-terminal-worker",
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_pid": os.getpid(),
                    "worker_identity": D.goalflight_ledger.process_identity(os.getpid()),
                    "queue_launch_token": "different-token",
                    "started_at": D.goalflight_ledger.utc_now(),
                    "ended_at": D.goalflight_ledger.utc_now(),
                }
            )
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": "token-mismatch-terminal-worker",
                    "state": "complete",
                    "terminal_state": "complete",
                    "queue_launch_token": "different-token",
                    "status_path": str(status_path),
                    "tail_path": str(tail_path),
                },
            )
            claim = queue / "token-mismatch-terminal-worker.json.claimed-123"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": "token-mismatch-terminal-worker",
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(ROOT),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(ROOT),
                            "tail": str(tail_path),
                            "status_json": str(status_path),
                        },
                        "queue_launch_token": "claim-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                    }
                ),
                encoding="utf-8",
            )
            os.utime(claim, (time.time() - 60, time.time() - 60))
            result = D._recover_claimed_queue_entries(queue, stale_s=0)
            record = json.loads(
                (tmp / "state" / "runs.d" / "token-mismatch-terminal-worker.json").read_text(encoding="utf-8")
            )
            status = json.loads(status_path.read_text(encoding="utf-8"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0 and result["cleared"] == 0, result
        assert result["quarantined"] == 0, result
        assert result["pending_launch"] >= 1, result
        assert claim.exists()
        assert not (queue / "token-mismatch-terminal-worker.json").exists()
        assert record["state"] == "complete", record
        assert record["terminal_state"] == "complete", record
        assert record["queue_launch_token"] == "different-token", record
        assert status["state"] == "complete", status
        assert status["terminal_state"] == "complete", status
        assert status["queue_launch_token"] == "different-token", status

def test_worker_dead_tail_rate_limit_reaches_pressure_sensor() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        subprocess.run(["git", "init", "--quiet", str(tmp)], check=True)
        env = _env(tmp)
        worker_code = (
            "import sys\n"
            "print(\"ERROR: You've hit your usage limit. Please try again at Jun 21st\", flush=True)\n"
            "raise SystemExit(1)\n"
        )
        proc = _run(
            [
                sys.executable,
                str(DISPATCH),
                "--unregistered-forced",
                "--agent",
                "codex",
                "--dispatch-id",
                "tail-rate-limit",
                "--tail",
                str(tmp / "rate-limit.tail"),
                "--status-json",
                str(tmp / "rate-limit.status.json"),
                "--cwd",
                str(tmp),
                "--in-place",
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
            env,
            timeout=30.0,
        )
        assert proc.returncode == 1, (proc.stdout, proc.stderr)
        record = json.loads((tmp / "state" / "runs.d" / "tail-rate-limit.json").read_text(encoding="utf-8"))
        assert record["state"] == "quota_exhausted", record
        assert record["terminal_state"] == "quota_exhausted", record
        assert record["limit_kind"] == "exhausted", record
        error_text = json.dumps(record.get("error"), sort_keys=True)
        assert "usage limit" in error_text.lower(), record
        # Merged contract: the quota refinement wraps the pre-quota reason —
        # the original classification is preserved as previous_reason.
        error_obj = record.get("error", {})
        assert error_obj.get("message") == "dispatch_worker_limit_reached", record
        # This in-place fixture shares its cwd with project_root, so the watcher
        # has no worker-specific tree to inspect and must not claim no_evidence.
        assert error_obj.get("previous_reason") == (
            "worker_dead_no_terminal_marker:death_cause=dispatch record is missing worker_cwd"
        ), record
        assert error_obj.get("previous_state") == "worker_dead", record
        # Rate-pressure policy is shared-pool scoped and now refuses per-session
        # threshold overrides. Duplicate the same terminal signature enough times
        # to reach the default threshold while keeping this test local.
        for idx in range(2):
            clone = dict(record)
            clone["dispatch_id"] = f"tail-rate-limit-{idx + 2}"
            clone["updated_at"] = record.get("updated_at")
            (tmp / "state" / "runs.d" / f"tail-rate-limit-{idx + 2}.json").write_text(
                json.dumps(clone, sort_keys=True),
                encoding="utf-8",
            )
        pressure = _run(
            [
                sys.executable,
                str(CAPACITY),
                "status",
                "--rate-pressure-threshold",
                "1",
                "--json",
            ],
            env,
        )
        payload = json.loads(pressure.stdout)
        rate_pressure = payload["rate_pressure"]
        assert any(
            "threshold override" in item for item in rate_pressure.get("policy_warnings") or []
        ), rate_pressure
        # Dispatcher writes account=default when no seat was selected. With
        # multi-seat billing (pool_map['codex']=None) that resolves to
        # provider-ambiguous:openai — not the full provider:openai roster key.
        # Without billing facts it would be provider:openai. Either way the
        # entry must be openai-scoped and must not pull in undeclared labels.
        openai_rows = [
            row
            for row in rate_pressure["providers_under_pressure"]
            if row.get("provider") == "openai"
            or str(row.get("budget_key") or "").endswith(":openai")
        ]
        assert openai_rows, rate_pressure
        for row in openai_rows:
            key = str(row.get("budget_key") or "")
            assert key in {
                "provider:openai",
                "provider-ambiguous:openai",
            } or key.startswith("account:openai:"), (key, row)
            if key == "provider-ambiguous:openai":
                labels = set(row.get("labels") or [])
                assert "opencode" not in labels, row
                assert "codex" in labels, row


# ---------------------------------------------------------------------------
# b-065: bounded claim-recovery (must-have hermetic cases)
# ---------------------------------------------------------------------------


def _b065_env(tmp: Path) -> dict[str, str]:
    # Entries must also use tmp as project_root: an empty task store can still
    # read legacy docs-private/tasks.jsonl beneath the declared project root.
    env = _env(tmp)
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_DISABLE_NUDGES"] = "1"
    return env


def test_b065_state_flips_to_terminal_so_wait_resolves() -> None:
    """1. state (not only terminal_state) becomes terminal; done_code resolves."""
    import goalflight_status as status_mod

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_snapshot = D._process_snapshot
        release: Path | None = None
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-wait-resolve"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            tail.write_text("still starting\n", encoding="utf-8")
            claim = queue / f"{dispatch_id}.json.claimed-1"
            started_iso = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["b-065"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(tmp),
                            "tail": str(tail),
                            "status_json": str(status_path),
                            "task_ids": ["b-065"],
                        },
                        "queue_launch_token": "wait-token",
                        "queue_launch_started": True,
                        "queue_launch_started_at": started_iso,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": started_iso,
                        "started_at": started_iso,
                        **_dead_producer_fields(at=started_iso),
                    }
                ),
                encoding="utf-8",
            )
            # Age via started_at, not mtime alone.
            os.utime(claim, (time.time() - 400, time.time() - 400))
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "task_ids": ["b-065"],
                    "queue_launch_token": "wait-token",
                    "started_at": started_iso,
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                }
            )
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=300)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["cleared"] == 1, result
        assert record["state"] == "worker_dead", record
        assert record["terminal_state"] == "worker_dead", record
        # --wait would resolve: done_code 0 for terminal state (not queued+terminal_state only).
        assert status_mod.done_code(record) == 0, record


def test_b065_linked_vs_unlinked_action_matrix() -> None:
    """2. Linked terminalizes; unlinked nonterminal evidence stays pending."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)

            linked_id = "b065-linked"
            linked_status = tmp / f"{linked_id}.status.json"
            linked_tail = tmp / f"{linked_id}.tail"
            linked_claim = queue / f"{linked_id}.json.claimed-1"
            linked_claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": linked_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["b-065-l"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(tmp),
                            "tail": str(linked_tail),
                            "status_json": str(linked_status),
                            "task_ids": ["b-065-l"],
                        },
                        "queue_launch_token": "linked-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                        **_dead_producer_fields(),
                    }
                ),
                encoding="utf-8",
            )
            os.utime(linked_claim, (time.time() - 400, time.time() - 400))

            unlinked_id = "b065-unlinked"
            unlinked_status = tmp / f"{unlinked_id}.status.json"
            unlinked_tail = tmp / f"{unlinked_id}.tail"
            unlinked_claim = queue / f"{unlinked_id}.json.claimed-1"
            unlinked_claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": unlinked_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(tmp),
                            "tail": str(unlinked_tail),
                            "status_json": str(unlinked_status),
                        },
                        "queue_launch_token": "unlinked-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                        **_dead_producer_fields(),
                    }
                ),
                encoding="utf-8",
            )
            os.utime(unlinked_claim, (time.time() - 400, time.time() - 400))
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": unlinked_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "started_at": D.goalflight_ledger.utc_now(),
                    "agent": "test-dispatch",
                }
            )

            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
            linked_record = json.loads(
                (tmp / "state" / "runs.d" / f"{linked_id}.json").read_text(encoding="utf-8")
            )
            unlinked_record = json.loads(
                (tmp / "state" / "runs.d" / f"{unlinked_id}.json").read_text(encoding="utf-8")
            )
            quarantine_files = list((queue / "quarantine").glob("*")) if (queue / "quarantine").exists() else []
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert linked_record["state"] == "worker_dead", linked_record
        assert unlinked_record["state"] == "starting", unlinked_record
        assert unlinked_record.get("terminal_state") in {None, "unknown"}, unlinked_record
        assert unlinked_claim.exists(), "nonterminal linkage gap is not an orphan"
        assert not quarantine_files
        assert result.get("quarantined", 0) == 0, result


def test_b065_superseded_does_not_demote_task_success() -> None:
    """3. Neutral superseded on an old dispatch must not demote real task success."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            # Real successful dispatch for the task.
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": "b065-real-success",
                    "state": "complete",
                    "terminal_state": "complete",
                    "task_ids": ["b-065-task"],
                    "started_at": D.goalflight_ledger.utc_now(),
                    "ended_at": D.goalflight_ledger.utc_now(),
                    "agent": "test-dispatch",
                    "project_root": str(tmp / "proj"),
                }
            )
            # Orphan claim for same task: ladder leg 3 → system-owned superseded
            # (not a forged COMPLETE). Real success must remain complete.
            project = tmp / "proj"
            project.mkdir(parents=True)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            orphan_id = "b065-orphan-same-task"
            tail = tmp / f"{orphan_id}.tail"
            status_path = tmp / f"{orphan_id}.status.json"
            tail.write_text("partial only\n", encoding="utf-8")
            claim = queue / f"{orphan_id}.json.claimed-1"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": orphan_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(project),
                        "created_at": "2000-01-01T00:00:00+00:00",
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["b-065-task"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(project),
                            "tail": str(tail),
                            "status_json": str(status_path),
                            "task_ids": ["b-065-task"],
                        },
                        "queue_launch_token": "orphan-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                        **_dead_producer_fields(),
                    }
                ),
                encoding="utf-8",
            )
            os.utime(claim, (time.time() - 400, time.time() - 400))
            with _process_snapshot([]):
                D._recover_claimed_queue_entries(queue, stale_s=0)
            success = json.loads(
                (tmp / "state" / "runs.d" / "b065-real-success.json").read_text(encoding="utf-8")
            )
            orphan = json.loads(
                (tmp / "state" / "runs.d" / f"{orphan_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert success["state"] == "complete", success
        assert success["terminal_state"] == "complete", success
        assert orphan["state"] == "superseded", orphan
        assert orphan["terminal_state"] == "superseded", orphan
        recon = (orphan.get("outcome") or {}).get("reconciliation") or {}
        assert recon.get("resolution_source") == "task_store", orphan
        # No forged COMPLETE in the orphan tail.
        assert "COMPLETE:" not in tail.read_text(encoding="utf-8")


def test_b065_launch_age_ignores_updated_at_heartbeats() -> None:
    """4. Poison: rewrite updated_at every 60s; still orphans at 300s from started_at."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-heartbeat-poison"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=310)
            ).isoformat()
            # No claim carrier — pure ledger-only zombie with fresh updated_at.
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "task_ids": ["b-065-hb"],
                    "started_at": started,
                    "updated_at": D.goalflight_ledger.utc_now(),  # heartbeat "just now"
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                    "queue_launch_token": "hb-token",
                }
            )
            # Simulate 5 heartbeats rewriting updated_at (would starve a 300s clock).
            for _ in range(5):
                rec = json.loads(
                    (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
                )
                rec["updated_at"] = D.goalflight_ledger.utc_now()
                # Direct write without going through write_record age stamp.
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").write_text(
                    json.dumps(rec, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=300)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            # Age helper must ignore updated_at.
            age = D._launch_age_timestamp_s(record)
            started_ts = D._parse_timestamp_s(started)
            assert age is not None and started_ts is not None
            # Newest launch-progress stamp should be started_at (or orphan_first_seen), not updated_at.
            assert abs(age - started_ts) < 2.0 or age == D._parse_timestamp_s(
                record.get("orphan_first_seen_at")
            ), (age, started_ts, record.get("updated_at"), record.get("started_at"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert record["state"] == "worker_dead", record
        assert result.get("ledger_terminalized", 0) >= 1, result


def test_b065_weak_worker_pid_claim_unlink_then_ledger_terminalizes() -> None:
    """5. Weak worker_pid claim clear → next reconcile terminalizes, no re-enqueue."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-weak-unlink"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            # Dead pid with identity so status is confirmed-dead.
            worker = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                cwd=ROOT,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            try:
                assert _wait_for(lambda: D.goalflight_ledger.process_identity(worker.pid) is not None)
                identity = D.goalflight_ledger.process_identity(worker.pid)
                dead_pid = worker.pid
                dead_pgid = os.getpgid(worker.pid)
            finally:
                worker.terminate()
                worker.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": dead_pid,
                    "worker_identity": identity,
                    "worker_pgid": dead_pgid,
                    "task_ids": ["b-065-wu"],
                    "queue_launch_token": "weak-token",
                    "started_at": started,
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                }
            )
            # Claim already gone (simulating weak drain clear) — ledger only.
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=300)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert record["state"] == "worker_dead", record
        assert result["restored"] == 0, result
        assert not (queue / f"{dispatch_id}.json").exists()


def test_b065_late_complete_wins_over_worker_dead() -> None:
    """6. Late COMPLETE between scan and finish → complete, not worker_dead."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-late-complete"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            # Empty tail initially — will write COMPLETE just before mark via monkeypatch.
            tail.write_text("working...\n", encoding="utf-8")
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["b-065-lc"],
                "request": {
                    "agent": "test-dispatch",
                    "cwd": str(tmp),
                    "tail": str(tail),
                    "status_json": str(status_path),
                    "task_ids": ["b-065-lc"],
                },
                "queue_launch_token": "late-token",
                "queue_launch_started": True,
                "queue_worker_spawn_intent": True,
                "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                **_dead_producer_fields(),
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "task_ids": ["b-065-lc"],
                    "queue_launch_token": "late-token",
                    "started_at": D.goalflight_ledger.utc_now(),
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                }
            )
            # Producer appends only after every outer/final pre-lock scan, at
            # the boundary where finish acquires the shared lifecycle lock.
            original_lock = D._tail_reconciliation_lock
            injected = {"n": 0}

            @contextlib.contextmanager
            def late_complete_before_finish(path):
                if Path(path) == tail and injected["n"] == 0:
                    with D._tail_mutation_lock(Path(path)):
                        with Path(path).open("a", encoding="utf-8") as tail_f:
                            tail_f.write("COMPLETE: b065-late-complete — late finish\n")
                    injected["n"] += 1
                with original_lock(Path(path)):
                    yield

            D._tail_reconciliation_lock = late_complete_before_finish
            try:
                with _process_snapshot([]):
                    D._mark_claim_worker_dead(entry, reason="orphaned_prelaunch")
            finally:
                D._tail_reconciliation_lock = original_lock
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert record["state"] == "complete", record
        assert record["terminal_state"] == "complete", record
        assert injected["n"] == 1, injected


def test_b065_live_stdout_lock_skips_reconciliation_promptly() -> None:
    """A live tail producer skips this drain tick instead of blocking it."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_snapshot = D._process_snapshot
        try:
            os.environ.clear()
            os.environ.update(env)
            dispatch_id = "b065-inherited-tail-lock"
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            tail = tmp / f"{dispatch_id}.tail"
            status_path = tmp / f"{dispatch_id}.status.json"
            ready = tmp / "producer.ready"
            release = tmp / "producer.release"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["b-065-lock"],
                "queue_launch_token": "lock-token",
                "queue_launch_started": True,
                "queue_worker_spawn_intent": True,
                "started_at": started,
                **_dead_producer_fields(at=started),
                "request": {
                    "agent": "test-dispatch",
                    "cwd": str(tmp),
                    "tail": str(tail),
                    "status_json": str(status_path),
                    "task_ids": ["b-065-lock"],
                },
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "task_ids": ["b-065-lock"],
                    "queue_launch_token": "lock-token",
                    "stdout_path": str(tail),
                    "status_path": str(status_path),
                    "project_root": str(tmp),
                    "started_at": started,
                }
            )
            script = (
                "from pathlib import Path; import time; "
                f"ready=Path({str(ready)!r}); release=Path({str(release)!r}); "
                "print('working...', flush=True); ready.write_text('ready'); "
                f"deadline=time.monotonic()+{_ASYNC_WAIT_TIMEOUT_S!r}; "
                "\nwhile not release.exists():\n"
                "    if time.monotonic() >= deadline: raise TimeoutError('tail producer release not received')\n"
                "    time.sleep(0.01)\n"
                "print('COMPLETE: b065-inherited-tail-lock — inherited lock', flush=True)"
            )
            D._spawn_daemonized_process(
                [sys.executable, "-c", script],
                env=os.environ.copy(),
                stdout_path=tail,
                stdout_mode="wb",
                stderr="stdout",
                serialize_stdout=True,
                label="test-worker",
            )
            assert _wait_for(
                lambda: ready.exists() and tail.exists() and "working" in tail.read_text(encoding="utf-8"),
            )
            result: dict[str, object] = {}
            D._process_snapshot = lambda: []

            def recover() -> None:
                result.update(D._recover_claimed_queue_entries(queue, stale_s=300))

            tick = threading.Thread(target=recover, daemon=True)
            tick.start()
            tick.join(timeout=_ASYNC_WAIT_TIMEOUT_S)
            returned_promptly = not tick.is_alive()
            record_while_live = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            claim_while_live = claim.exists()
            release.write_text("release", encoding="utf-8")
            tick.join(timeout=_ASYNC_WAIT_TIMEOUT_S)
            assert not tick.is_alive(), "test cleanup could not release the reconciler"
            if returned_promptly:
                def tail_released() -> bool:
                    try:
                        with D._tail_reconciliation_lock(tail):
                            return True
                    except D._TailLockBusy:
                        return False

                assert _wait_for(tail_released), "producer did not release tail flock"
                second = D._recover_claimed_queue_entries(queue, stale_s=300)
                record_after_eof = json.loads(
                    (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
                )
        finally:
            if release is not None:
                release.write_text("release", encoding="utf-8")
            D._process_snapshot = original_snapshot
            os.environ.clear()
            os.environ.update(old_env)
        assert returned_promptly, "drain tick blocked on a live tail producer"
        assert claim_while_live, "live dispatch carrier must remain intact"
        assert record_while_live["state"] == "starting", record_while_live
        assert result.get("pending_launch") == 1, result
        assert second.get("cleared") == 1, second
        assert record_after_eof["state"] == "complete", record_after_eof
        assert record_after_eof["terminal_state"] == "complete", record_after_eof
        assert "COMPLETE: b065-inherited-tail-lock" in tail.read_text(encoding="utf-8")


def test_b065_unlinked_nonterminal_claim_is_preserved() -> None:
    """7. Dead worker evidence cannot quarantine an unlinked nonterminal record."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-unlinked-q"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            payload = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch", "--prompt", "keep-me"],
                "request": {
                    "agent": "test-dispatch",
                    "cwd": str(tmp),
                    "tail": str(tail),
                    "status_json": str(status_path),
                },
                "queue_launch_token": "uq-token",
                "queue_launch_started": True,
                "queue_worker_spawn_intent": True,
                "queue_worker_spawn_intent_at": D.goalflight_ledger.utc_now(),
                **_dead_producer_fields(),
            }
            claim.write_text(json.dumps(payload), encoding="utf-8")
            os.utime(claim, (time.time() - 400, time.time() - 400))
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "started_at": D.goalflight_ledger.utc_now(),
                    "agent": "test-dispatch",
                    "queue_launch_token": "uq-token",
                }
            )
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            qfiles = list((queue / "quarantine").glob("*.quarantined*"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert record["state"] == "starting", record
        assert claim.exists()
        assert not qfiles
        assert result.get("quarantined", 0) == 0, result
        assert result.get("pending_launch", 0) >= 1, result


def test_b065_concurrent_double_restore_second_exhausts() -> None:
    """Two ticks race one pre-spawn claim → exactly one restore; second exhausts."""
    import threading

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_cleanup = D._release_terminal_canonical_occupancy_registration
        cleanup_calls: list[tuple[str, object]] = []
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-double-restore"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            payload = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["b-065-dr"],
                "request": {
                    "agent": "test-dispatch",
                    "cwd": str(tmp),
                    "tail": str(tmp / f"{dispatch_id}.tail"),
                    "status_json": str(tmp / f"{dispatch_id}.status.json"),
                    "task_ids": ["b-065-dr"],
                },
                "queue_launch_token": "dr-token",
                "claim_recovery_count": 0,
                "started_at": (
                    __import__("datetime")
                    .datetime.now(__import__("datetime").timezone.utc)
                    .replace(microsecond=0)
                    - __import__("datetime").timedelta(seconds=400)
                ).isoformat(),
            }
            claim.write_text(json.dumps(payload), encoding="utf-8")
            os.utime(claim, (time.time() - 400, time.time() - 400))
            results: list[tuple[bool, object]] = []
            barrier = threading.Barrier(2)

            def race() -> None:
                barrier.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
                results.append(D._bounded_restore_claim(claim, dict(payload), queue))

            t1 = threading.Thread(target=race)
            t2 = threading.Thread(target=race)
            t1.start()
            t2.start()
            t1.join(timeout=_ASYNC_WAIT_TIMEOUT_S)
            t2.join(timeout=_ASYNC_WAIT_TIMEOUT_S)
            assert not t1.is_alive() and not t2.is_alive(), "double-restore race threads did not finish"
            restored_path = queue / f"{dispatch_id}.json"
            restored_ok = [r for r in results if r[0] is True]
            restored_fail = [r for r in results if r[0] is False]
            assert len(results) == 2, results
            assert len(restored_ok) == 1, results
            assert len(restored_fail) == 1, results
            assert restored_path.exists(), "exactly one restore must write the carrier"
            entry = json.loads(restored_path.read_text(encoding="utf-8"))
            assert entry.get("claim_recovery_count") == 1, entry
            assert not claim.exists()
            # Second attempt on an already-restored / count=1 claim exhausts.
            # Re-claim the restored envelope and try again → must not restore.
            claim2 = queue / f"{dispatch_id}.json.claimed-2"
            entry["queue_launch_token"] = "dr-token-2"
            claim2.write_text(json.dumps(entry), encoding="utf-8")
            restored_path.unlink()
            ok2, _dec2 = D._bounded_restore_claim(claim2, entry, queue)
            assert ok2 is False, "recovery_count>=1 must refuse second restore"
            assert not (queue / f"{dispatch_id}.json").exists()
            # Exhaustion path for linked pre-spawn with count>=1 → worker_dead.
            D._release_terminal_canonical_occupancy_registration = (
                lambda dispatch_id, **kwargs: cleanup_calls.append(
                    (dispatch_id, kwargs.get("worker_still_alive"))
                )
            )
            action = D._act_on_orphan_claim(
                claim2,
                entry,
                queue_dir=queue,
                reason="stale_claim_pre_spawn",
            )
            assert action == "cleared", action
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            assert record["state"] == "worker_dead", record
            assert record.get("reason") == "claim_recovery_exhausted" or "claim_recovery_exhausted" in str(
                record.get("reason") or ""
            ), record
            assert cleanup_calls == [(dispatch_id, False)], cleanup_calls
        finally:
            D._release_terminal_canonical_occupancy_registration = original_cleanup
            os.environ.clear()
            os.environ.update(old_env)


def test_b065_late_complete_racing_restore_wins() -> None:
    """Completion between outer scan and locked restore write → complete, no relaunch."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-late-restore"
            tail = tmp / f"{dispatch_id}.tail"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail.write_text("working...\n", encoding="utf-8")
            claim = queue / f"{dispatch_id}.json.claimed-1"
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["b-065-lr"],
                "request": {
                    "agent": "test-dispatch",
                    "cwd": str(tmp),
                    "tail": str(tail),
                    "status_json": str(status_path),
                    "task_ids": ["b-065-lr"],
                },
                "queue_launch_token": "lr-token",
                "claim_recovery_count": 0,
                "started_at": started,
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "queued",
                    "terminal_state": "unknown",
                    "task_ids": ["b-065-lr"],
                    "queue_launch_token": "lr-token",
                    "started_at": started,
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                }
            )
            # Append after _act_on_orphan_claim's outer ladder scan, exactly
            # before the locked final ladder + conditional restore write.
            original_lock = D._tail_reconciliation_lock
            injected = {"n": 0}

            @contextlib.contextmanager
            def late_complete_before_restore(path):
                if Path(path) == tail and injected["n"] == 0:
                    with D._tail_mutation_lock(Path(path)):
                        with Path(path).open("a", encoding="utf-8") as tail_f:
                            tail_f.write("COMPLETE: b065-late-restore — raced the restore\n")
                    injected["n"] += 1
                with original_lock(Path(path)):
                    yield

            D._tail_reconciliation_lock = late_complete_before_restore
            try:
                action = D._act_on_orphan_claim(
                    claim,
                    entry,
                    queue_dir=queue,
                    reason="stale_claim_pre_spawn",
                )
            finally:
                D._tail_reconciliation_lock = original_lock
            assert action == "cleared", action
            assert injected["n"] == 1, injected
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            assert record["state"] == "complete", record
            assert record["terminal_state"] == "complete", record
            assert not (queue / f"{dispatch_id}.json").exists(), "must not relaunch"
            assert record["state"] != "worker_dead"
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def test_b065_normal_drain_restore_honors_completed_linked_task() -> None:
    """Remote/capacity restore branches terminalize completed work, never replay it."""
    for branch in ("capacity", "remote"):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            env = _b065_env(tmp)
            old_env = os.environ.copy()
            originals = {
                "run": D.subprocess.run,
                "release": D._release_stale_capacity_for_drain,
                "hook": D._run_drain_prelaunch_hook,
                "remote_node": D._remote_drain_node,
                "validate_remote": D._validate_remote_drain_node,
                "launch_remote": D._drain_launch_remote_claim,
            }
            try:
                os.environ.clear()
                os.environ.update(env)
                queue = tmp / "state" / "dispatch-queue"
                queue.mkdir(parents=True)
                dispatch_id = f"b065-normal-{branch}"
                task_id = "b-065-normal-drain"
                path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
                entry = json.loads(path.read_text(encoding="utf-8"))
                entry["project_root"] = str(tmp)
                entry["task_ids"] = [task_id]
                entry["request"]["cwd"] = str(tmp)
                entry["request"]["task_ids"] = [task_id]
                D._write_json_atomic(path, entry)
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": f"b065-prior-complete-{branch}",
                        "state": "complete",
                        "terminal_state": "complete",
                        "task_ids": [task_id],
                        "project_root": str(tmp),
                        "started_at": D.goalflight_ledger.utc_now(),
                        "ended_at": D.goalflight_ledger.utc_now(),
                    }
                )
                D._release_stale_capacity_for_drain = lambda: None
                D._run_drain_prelaunch_hook = lambda _agents: None
                args = _drain_args(queue)
                if branch == "capacity":
                    def refuse_dispatch(argv, **kwargs):
                        if any(
                            Path(str(arg)).name == "goalflight_dispatch.py"
                            for arg in argv
                        ):
                            return subprocess.CompletedProcess(
                                argv,
                                2,
                                stdout="blocked_capacity\n",
                                stderr="",
                            )
                        return originals["run"](argv, **kwargs)

                    D.subprocess.run = refuse_dispatch
                else:
                    args.remote_node = "test-node"
                    args.remote_runner = object()
                    D._remote_drain_node = lambda _args: "test-node"
                    D._validate_remote_drain_node = lambda _args: None

                    def blocked(*_args, **_kwargs):
                        raise D._RemoteDrainBlocked("test", code="test_block")

                    D._drain_launch_remote_claim = blocked
                payload = D._drain_queue_once(args)
                record = json.loads(
                    (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
                )
            finally:
                D.subprocess.run = originals["run"]
                D._release_stale_capacity_for_drain = originals["release"]
                D._run_drain_prelaunch_hook = originals["hook"]
                D._remote_drain_node = originals["remote_node"]
                D._validate_remote_drain_node = originals["validate_remote"]
                D._drain_launch_remote_claim = originals["launch_remote"]
                os.environ.clear()
                os.environ.update(old_env)
            assert record["state"] == "superseded", (branch, record)
            assert record["terminal_state"] == "superseded", (branch, record)
            assert record["outcome"]["reconciliation"]["resolution_source"] == "task_store", record
            assert payload["remaining"] == 0, (branch, payload)
            assert payload["left_queued"] == 0, (branch, payload)
            assert not path.exists(), (branch, path)
            assert payload["details"][0]["state"] == "superseded", (branch, payload)


@pytest.mark.parametrize("carrier_agent", [None, "codex"])
def test_remote_grok_effort_refuses_before_fleet_preview(
    monkeypatch, tmp_path, carrier_agent
) -> None:
    import goalflight_fleet_dispatch as fleet_dispatch

    entry = {
        "dispatch_argv": [
            "--agent",
            "grok-code",
            "--reasoning-effort",
            "xhigh",
            "--prompt",
            "implement",
        ],
        "request": {
            "prompt": "implement",
            "base_sha": "0000000000000000000000000000000201234567",
        },
    }
    if carrier_agent is not None:
        entry["agent"] = carrier_agent
    args = argparse.Namespace(
        remote_node="test-node",
        fleet_dir=str(tmp_path / "fleet"),
        remote_runner=object(),
        remote_tool_smoke="auto",
    )
    monkeypatch.setattr(D, "_validate_remote_drain_node", lambda _args: tmp_path / "fleet")

    def unexpected_preview(*_args, **_kwargs):
        raise AssertionError("remote fleet preview reached before effort refusal")

    monkeypatch.setattr(fleet_dispatch, "preview_dispatch", unexpected_preview)
    with pytest.raises(D._RemoteDrainBlocked, match="Grok ACP") as refusal:
        D._drain_launch_remote_claim(
            args,
            entry,
            dispatch_id="remote-grok-effort",
            launch_token="launch-token",
            claim=tmp_path / "claim.json",
        )
    assert refusal.value.code == "unsupported_reasoning_effort"


def test_remote_grok_effort_stays_queued_before_claim(monkeypatch, tmp_path) -> None:
    old_env = os.environ.copy()
    try:
        os.environ.clear()
        os.environ.update(_env(tmp_path))
        queue = tmp_path / "state" / "dispatch-queue"
        queue.mkdir(parents=True)
        path = _write_queue_entry(queue, "remote-grok-effort", filename="remote-grok-effort")
        entry = json.loads(path.read_text(encoding="utf-8"))
        entry.update(
            {
                "agent": "grok-code",
                "shape": "bash",
                "dispatch_argv": [
                    "--agent",
                    "grok-code",
                    "--reasoning-effort",
                    "xhigh",
                    "--prompt",
                    "implement",
                ],
            }
        )
        entry["request"].update({"agent": "grok-code", "prompt": "implement"})
        D._write_json_atomic(path, entry)
        args = _drain_args(queue)
        args.remote_node = "test-node"
        args.remote_runner = object()
        monkeypatch.setattr(D, "_validate_remote_drain_node", lambda _args: None)
        monkeypatch.setattr(D, "_release_stale_capacity_for_drain", lambda: None)
        monkeypatch.setattr(D, "_run_drain_prelaunch_hook", lambda _agents: None)

        payload = D._drain_queue_once(args)
        assert path.exists()
        assert list(queue.glob("remote-grok-effort.json.claimed-*")) == []
        assert payload["details"][0]["reason"] == "unsupported_reasoning_effort"
    finally:
        os.environ.clear()
        os.environ.update(old_env)


def test_b065_carrier_mtime_poison_still_orphans() -> None:
    """Claim mtime rewritten to now with started_at=now-400s still orphans at 300s."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-mtime-poison"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            claim = queue / f"{dispatch_id}.json.claimed-1"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "task_ids": ["b-065-mt"],
                        "request": {
                            "agent": "test-dispatch",
                            "cwd": str(tmp),
                            "tail": str(tail),
                            "status_json": str(status_path),
                            "task_ids": ["b-065-mt"],
                        },
                        "queue_launch_token": "mt-token",
                        "queue_launch_started": True,
                        "queue_worker_spawn_intent": True,
                        "queue_worker_spawn_intent_at": started,
                        "started_at": started,
                        **_dead_producer_fields(at=started),
                    }
                ),
                encoding="utf-8",
            )
            # Heartbeat rewrites carrier mtime to "now" — must not starve age.
            now = time.time()
            os.utime(claim, (now, now))
            age = D._claim_launch_age_s(
                json.loads(claim.read_text(encoding="utf-8")),
                claim,
                now=now,
            )
            assert age >= 300, f"mtime poison must not reset age; got {age}"
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "task_ids": ["b-065-mt"],
                    "queue_launch_token": "mt-token",
                    "started_at": started,
                    "status_path": str(status_path),
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "agent": "test-dispatch",
                }
            )
            with _process_snapshot([]):
                result = D._recover_claimed_queue_entries(queue, stale_s=300)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert age >= 300
        assert record["state"] == "worker_dead", record
        assert result.get("cleared", 0) >= 1 or result.get("ledger_terminalized", 0) >= 1, result


def test_b065_unlinked_terminal_waits_while_live_carrier_clears() -> None:
    """A live carrier clears; a terminal carrier needs observed-orphan evidence."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            with _sleeping_worker() as worker:
                worker_identity = D.goalflight_ledger.process_identity(worker.pid)
                cases = (
                    ("terminal", "complete", None, None),
                    ("live", "running", worker.pid, worker_identity),
                )
                claims: dict[str, Path] = {}
                for label, state, worker_pid, identity in cases:
                    dispatch_id = f"b065-unlinked-early-{label}"
                    tail = tmp / f"{dispatch_id}.tail"
                    tail.write_text("working...\n", encoding="utf-8")
                    claim = queue / f"{dispatch_id}.json.claimed-1"
                    claims[label] = claim
                    claim.write_text(
                        json.dumps(
                            {
                                "schema": D.DISPATCH_QUEUE_SCHEMA,
                                "state": "claimed",
                                "dispatch_id": dispatch_id,
                                "agent": "test-dispatch",
                                "shape": "bash",
                                "project_root": str(tmp),
                                "dispatch_argv": ["--agent", "test-dispatch"],
                                "created_at": "2000-01-01T00:00:00+00:00",
                                "queue_launch_token": f"{label}-token",
                                "queue_worker_pid": worker_pid,
                                "queue_worker_identity": identity,
                                "request": {"tail": str(tail), "cwd": str(tmp)},
                            }
                        ),
                        encoding="utf-8",
                    )
                    D.goalflight_ledger.write_record(
                        {
                            "schema": D.goalflight_ledger.SCHEMA,
                            "dispatch_id": dispatch_id,
                            "state": state,
                            "terminal_state": "complete" if state == "complete" else "unknown",
                            "worker_pid": worker_pid,
                            "worker_identity": identity,
                            "queue_launch_token": f"{label}-token",
                            "stdout_path": str(tail),
                            "project_root": str(tmp),
                            "started_at": D.goalflight_ledger.utc_now(),
                        }
                    )
                captured = io.StringIO()
                original_identity_status = D._queue_claim_identity_status

                def identity_status(pid, identity):
                    if pid == worker.pid:
                        return "live", "identity_matches"
                    return original_identity_status(pid, identity)

                D._queue_claim_identity_status = identity_status
                try:
                    with contextlib.redirect_stderr(captured):
                        result = D._recover_claimed_queue_entries(queue, stale_s=300)
                finally:
                    D._queue_claim_identity_status = original_identity_status
                live_record = json.loads(
                    (tmp / "state" / "runs.d" / "b065-unlinked-early-live.json").read_text(
                        encoding="utf-8"
                    )
                )
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        quarantined = list((queue / "quarantine").glob("*.quarantined*"))
        terminal_entry = json.loads(claims["terminal"].read_text(encoding="utf-8"))
        assert result["quarantined"] == 0, result
        assert result["cleared"] == 1, result
        assert not quarantined
        assert terminal_entry.get("orphan_first_seen_at"), terminal_entry
        assert not claims["live"].exists(), "identity-live carrier is redundant"
        assert live_record["state"] == "running", live_record
        assert '"action": "quarantine"' not in captured.getvalue(), captured.getvalue()


def test_b065_unlinked_complete_carrier_quarantines_before_authority() -> None:
    """Valid COMPLETE cannot authorize silent deletion of an unlinked carrier."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-unlinked-complete"
            tail = tmp / f"{dispatch_id}.tail"
            tail.write_text(
                "COMPLETE: b065-unlinked-complete — valid but unlinked\n",
                encoding="utf-8",
            )
            started = (
                __import__("datetime")
                .datetime.now(__import__("datetime").timezone.utc)
                .replace(microsecond=0)
                - __import__("datetime").timedelta(seconds=400)
            ).isoformat()
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "state": "claimed",
                "dispatch_id": dispatch_id,
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "dispatch_argv": ["--agent", "test-dispatch"],
                "queue_launch_token": "unlinked-complete-token",
                "queue_launch_started": True,
                "queue_worker_spawn_intent": True,
                "started_at": started,
                **_dead_producer_fields(at=started),
                "request": {"tail": str(tail), "cwd": str(tmp)},
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "state": "starting",
                    "terminal_state": "unknown",
                    "worker_pid": 99_999_991,
                    "worker_identity": {"pid": 99_999_991},
                    "worker_pgid": 99_999_991,
                    "queue_launch_token": "unlinked-complete-token",
                    "stdout_path": str(tail),
                    "project_root": str(tmp),
                    "started_at": started,
                    "agent": "test-dispatch",
                }
            )
            captured = io.StringIO()
            with contextlib.redirect_stderr(captured), _process_snapshot([]):
                first = D._recover_claimed_queue_entries(queue, stale_s=300)
                assert first["quarantined"] == 0, first
                staged = json.loads(claim.read_text(encoding="utf-8"))
                assert staged.get("orphan_first_seen_at"), staged
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
            record = json.loads(
                (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
            )
            quarantined = list((queue / "quarantine").glob("*.quarantined*"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["quarantined"] == 1, result
        assert not claim.exists(), "active carrier must move to quarantine"
        assert len(quarantined) == 1, quarantined
        assert record["state"] == "complete", record
        assert record["terminal_state"] == "complete", record
        assert "CLAIM-RECOVERY-ALERT" in captured.getvalue(), captured.getvalue()


def test_b065_unlinked_pre_spawn_carrier_quarantines_instead_of_restore() -> None:
    """An unlinked pre-spawn carrier is controller evidence, not replay authority."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-unlinked-pre-spawn"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            claim.write_text(
                json.dumps(
                    {
                        "schema": D.DISPATCH_QUEUE_SCHEMA,
                        "state": "claimed",
                        "dispatch_id": dispatch_id,
                        "agent": "test-dispatch",
                        "shape": "bash",
                        "project_root": str(tmp),
                        "dispatch_argv": ["--agent", "test-dispatch"],
                        "queue_launch_token": "unlinked-pre-spawn-token",
                        "request": {"cwd": str(tmp)},
                    }
                ),
                encoding="utf-8",
            )
            captured = io.StringIO()
            with contextlib.redirect_stderr(captured):
                first = D._recover_claimed_queue_entries(queue, stale_s=0)
                assert first["quarantined"] == 0, first
                staged = json.loads(claim.read_text(encoding="utf-8"))
                assert staged.get("orphan_first_seen_at"), staged
                result = D._recover_claimed_queue_entries(queue, stale_s=0)
            quarantined = list((queue / "quarantine").glob("*.quarantined*"))
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert result["restored"] == 0, result
        assert result["quarantined"] == 1, result
        assert not (queue / f"{dispatch_id}.json").exists()
        assert len(quarantined) == 1, quarantined
        assert "CLAIM-RECOVERY-ALERT" in captured.getvalue(), captured.getvalue()


def test_b065_identity_exception_is_indeterminate() -> None:
    """Identity-provider exceptions preserve+alert end to end; no terminalization."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "b065-identity-indeterminate"
            status_path = tmp / f"{dispatch_id}.status.json"
            tail = tmp / f"{dispatch_id}.tail"
            tail.write_text("working...\n", encoding="utf-8")
            worker = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                cwd=ROOT,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                identity = D.goalflight_ledger.process_identity(worker.pid) or {"pid": worker.pid}
                started = (
                    __import__("datetime")
                    .datetime.now(__import__("datetime").timezone.utc)
                    .replace(microsecond=0)
                    - __import__("datetime").timedelta(seconds=400)
                ).isoformat()
                claim = queue / f"{dispatch_id}.json.claimed-1"
                entry = {
                    "schema": D.DISPATCH_QUEUE_SCHEMA,
                    "state": "claimed",
                    "dispatch_id": dispatch_id,
                    "agent": "test-dispatch",
                    "shape": "bash",
                    "project_root": str(tmp),
                    "dispatch_argv": ["--agent", "test-dispatch"],
                    "task_ids": ["b-065-identity"],
                    "request": {
                        "agent": "test-dispatch",
                        "cwd": str(tmp),
                        "tail": str(tail),
                        "status_json": str(status_path),
                        "task_ids": ["b-065-identity"],
                    },
                    "queue_launch_token": "identity-token",
                    "queue_launch_started": True,
                    "queue_worker_spawn_intent": True,
                    "queue_worker_pid": worker.pid,
                    "queue_worker_identity": identity,
                    "started_at": started,
                }
                claim.write_text(json.dumps(entry), encoding="utf-8")
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "state": "starting",
                        "terminal_state": "unknown",
                        "worker_pid": worker.pid,
                        "worker_identity": identity,
                        "task_ids": ["b-065-identity"],
                        "queue_launch_token": "identity-token",
                        "started_at": started,
                        "status_path": str(status_path),
                        "stdout_path": str(tail),
                        "project_root": str(tmp),
                        "agent": "test-dispatch",
                    }
                )
                original = D.goalflight_ledger.identity_matches

                def boom(_record):
                    raise RuntimeError("provider down")

                D.goalflight_ledger.identity_matches = boom  # type: ignore[assignment]
                try:
                    captured = io.StringIO()
                    with contextlib.redirect_stderr(captured):
                        result = D._recover_claimed_queue_entries(queue, stale_s=300)
                finally:
                    D.goalflight_ledger.identity_matches = original  # type: ignore[assignment]
                record = json.loads(
                    (tmp / "state" / "runs.d" / f"{dispatch_id}.json").read_text(encoding="utf-8")
                )
            finally:
                worker.terminate()
                worker.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
        finally:
            os.environ.clear()
            os.environ.update(old_env)
        assert claim.exists(), "identity-indeterminate carrier must be preserved"
        assert result["pending_launch"] == 1, result
        assert record["state"] == "starting", record
        assert record.get("terminal_state") == "unknown", record
        assert "CLAIM-RECOVERY-ALERT" in captured.getvalue(), captured.getvalue()
        assert "identity_indeterminate" in captured.getvalue(), captured.getvalue()


def test_round5_admission_and_mode_decision_tables() -> None:
    old = "2000-01-01T00:00:00+00:00"
    assert D.classify_reconciliation_admission(
        {"created_at": old}, time.time(), stale_s=300
    ) is D.PreAdmitClass.STALE_NO_SPAWN
    assert D.classify_reconciliation_admission(
        {"created_at": D.goalflight_ledger.utc_now()}, time.time(), stale_s=300
    ) is D.PreAdmitClass.NOT_STALE
    assert D.classify_reconciliation_admission(
        {
            "queue_launch_token": "spawn-no-pid",
            "queue_worker_spawn_intent": True,
            "created_at": old,
        },
        time.time(),
        stale_s=0,
    ) is D.PreAdmitClass.INDETERMINATE
    assert D.classify_reconciliation_admission(
        {
            "queue_launch_token": "spawn-dead-launcher-no-worker",
            "queue_worker_spawn_intent": True,
            "queue_launcher_pid": 99_999_991,
            "queue_launcher_identity": {"pid": 99_999_991},
            "created_at": old,
        },
        time.time(),
        stale_s=0,
    ) is D.PreAdmitClass.INDETERMINATE
    assert D.ADMISSION_DECISION[D.PreAdmitClass.LIVE] is D.AdmissionAction.DEFER_UNCHANGED
    assert D.ADMISSION_DECISION[D.PreAdmitClass.INDETERMINATE] is D.AdmissionAction.DEFER_UNCHANGED
    assert D.ADMISSION_DECISION[D.PreAdmitClass.CONFIRMED_DEAD] is D.AdmissionAction.ADMIT_TO_GATE

    fs = D.FilesystemIdentity(1, "/", "apfs", "local")
    tail = Path("/tmp/round5-mode-tail")
    assert D.resolve_reconciliation_mode(
        transport="bash",
        node=None,
        locality="local",
        tail_path=tail,
        tail_filesystem=fs,
        flock_probe=D.FlockCapability.COHERENT_LOCAL,
        worker_tail_lock_contract=True,
    ) is D.ReconciliationMode.LOCAL_FLOCK
    assert D.resolve_reconciliation_mode(
        transport="bash",
        node=None,
        locality="local",
        tail_path=tail,
        tail_filesystem=fs,
        flock_probe=D.FlockCapability.UNAVAILABLE,
        producer_set_authoritative=True,
    ) is D.ReconciliationMode.FALLBACK_PID_IDENTITY
    assert D.resolve_reconciliation_mode(
        transport="fleet",
        node="n1",
        locality="remote",
        tail_path=tail,
        tail_filesystem=D.FilesystemIdentity(1, "/", "nfs", "shared"),
        flock_probe=D.FlockCapability.UNPROVEN,
        node_authority_available=True,
    ) is D.ReconciliationMode.DEFER_TO_NODE
    assert D.resolve_reconciliation_mode(
        transport="fleet",
        node="n1",
        locality="remote",
        tail_path=tail,
        tail_filesystem=D.FilesystemIdentity(1, "/", "nfs", "shared"),
        flock_probe=D.FlockCapability.UNPROVEN,
    ) is D.ReconciliationMode.FAIL_CLOSED_DEFER
    with tempfile.TemporaryDirectory() as td:
        D._FLOCK_CAPABILITY_CACHE.clear()
        local_only = D._probe_flock_capability(
            transport="fleet",
            node="n1",
            tail_path=Path(td) / "remote.tail",
            filesystem=D.FilesystemIdentity(1, td, "nfs", "shared"),
        )
        assert local_only is not D.FlockCapability.COHERENT_CROSS_NODE


def test_round5_fallback_whole_producer_set_and_no_fcntl_lockfile() -> None:
    entry = {
        "queue_launch_token": "producer-token",
        "queue_worker_pid": 99_999_991,
        "queue_worker_identity": {"pid": 99_999_991},
        "queue_worker_pgid": 42_424,
        "queue_worker_group_leader_identity": {"pid": 42_424},
        "queue_producer_group_contract": True,
        "queue_producer_group_contract_enforced": True,
    }
    original_identity = D.goalflight_ledger.process_identity
    original_status = D._queue_claim_identity_status
    original_fcntl = D.fcntl
    try:
        D._queue_claim_identity_status = lambda pid, identity: ("dead", "dead")
        D.goalflight_ledger.process_identity = lambda pid: {
            "pid": pid,
            "identity_available": True,
            "start": "bound",
        }
        live = D.enumerate_token_producers(
            entry,
            [{"pid": 42_425, "ppid": 99_999_991, "pgid": 42_424, "command": "writer"}],
        )
        assert live.state is D.ProducerSetState.LIVE, live
        dead = D.enumerate_token_producers(entry, [])
        assert dead.state is D.ProducerSetState.DEAD, dead
        unenforced = D.enumerate_token_producers(
            {**entry, "queue_producer_group_contract_enforced": False},
            [],
        )
        assert unenforced.state is D.ProducerSetState.INDETERMINATE, unenforced
        assert D.enumerate_token_producers({**entry, "queue_worker_pgid": None}, []).state is D.ProducerSetState.INDETERMINATE

        D.fcntl = None
        with tempfile.TemporaryDirectory() as td:
            tail = Path(td) / "tail"
            # A free reconciler lockfile is serialization only; it is never EOF/death.
            try:
                with D._tail_reconciliation_lock(tail):
                    raise AssertionError("no-fcntl tail lock must fail closed")
            except D._TailLockBusy:
                pass
            assert not D._tail_lock_path(tail).exists()
    finally:
        D.goalflight_ledger.process_identity = original_identity
        D._queue_claim_identity_status = original_status
        D.fcntl = original_fcntl


def test_zombie_process_group_member_does_not_keep_producer_set_live(monkeypatch) -> None:
    entry = {
        "queue_launch_token": "producer-token",
        "queue_worker_pid": 99_999_991,
        "queue_worker_identity": {"pid": 99_999_991},
        "queue_worker_pgid": 42_424,
        "queue_worker_group_leader_identity": {"pid": 42_424},
        "queue_producer_group_contract": True,
        "queue_producer_group_contract_enforced": True,
    }
    monkeypatch.setattr(
        D, "_queue_claim_worker_status", lambda _entry: ("dead", "worker_dead"),
    )
    monkeypatch.setattr(
        D, "_queue_claim_identity_status", lambda *_args: ("dead", "process_dead"),
    )
    monkeypatch.setattr(
        D.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(
            args=args[0], returncode=0, stdout="42424 1 42424 Z python3 zombie\n", stderr="",
        ),
    )

    result = D.enumerate_token_producers(entry)

    assert result.state is D.ProducerSetState.DEAD, result


def test_round5_deadline_locks_zero_mutation_and_progress() -> None:
    import goalflight_task

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_q_lock = D.try_acquire_queue_lock
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            project = tmp / "project"
            project.mkdir()
            entry = {
                "dispatch_id": "round5-locks",
                "project_root": str(project),
                "queue_launch_token": "locks-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "task_ids": ["round5-task"],
                "request": {"cwd": str(project), "tail": str(tmp / "tail")},
            }
            admission = D.PreAdmitClass.STALE_NO_SPAWN
            store = goalflight_task.TaskStore(project)
            store._ensure_docs_dir_for_write()
            # Warm filesystem/flock capability discovery so the elapsed bound
            # below measures only the bounded downstream lock attempt.
            warmed = D._begin_reconcile_transaction(
                entry,
                queue_dir=queue,
                stale_s=0,
                need_queue=False,
                need_task_store=False,
                need_ledger=False,
                admission=admission,
            ).transaction
            assert warmed is not None
            warmed.release()
            cases = []
            q_hold = D.try_acquire_queue_lock(queue, deadline_s=time.monotonic() + 1)
            assert q_hold is not None
            cases.append((q_hold, True, True, True, D.AcquireResult.QUEUE_LOCK_DEFERRED))
            s_hold = store.try_store_lock(deadline_s=time.monotonic() + 1)
            assert s_hold is not None
            cases.append((s_hold, False, True, True, D.AcquireResult.TASK_STORE_LOCK_DEFERRED))
            l_hold = D.goalflight_ledger.StateLock.try_acquire(time.monotonic() + 1)
            assert l_hold is not None
            cases.append((l_hold, False, False, True, D.AcquireResult.LEDGER_LOCK_DEFERRED))

            def durable_snapshot() -> dict[str, bytes | None]:
                snapshot: dict[str, bytes | None] = {}
                for path in sorted(tmp.rglob("*")):
                    key = str(path.relative_to(tmp))
                    if key == "tail":
                        continue  # flock gate may create the output carrier; it is not reconciler-owned state
                    snapshot[key] = path.read_bytes() if path.is_file() else None
                return snapshot

            # Exercise each independently, releasing unrelated holds first.
            for index, (hold, need_q, need_s, need_l, expected_acquire) in enumerate(cases):
                for other, *_ in cases:
                    if other is not hold:
                        other.release()
                before = durable_snapshot()
                started = time.monotonic()
                refused = D._begin_reconcile_transaction(
                    entry,
                    queue_dir=queue,
                    stale_s=0,
                    need_queue=need_q,
                    need_task_store=need_s,
                    need_ledger=need_l,
                    admission=admission,
                )
                elapsed = time.monotonic() - started
                assert refused.transaction is None, (index, refused)
                assert refused.refusal is not None, (index, refused)
                assert refused.refusal.reason is D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED
                assert refused.refusal.detail == expected_acquire.value, (index, refused)
                assert elapsed < 0.35, (index, elapsed)
                after = durable_snapshot()
                assert after == before, (index, before, after)
                hold.release()
                # Later uncontended dispatch progresses after the timed-out one.
                progressed = D._begin_reconcile_transaction(
                    {**entry, "dispatch_id": f"round5-progress-{index}"},
                    queue_dir=queue,
                    stale_s=0,
                    need_queue=need_q,
                    need_task_store=need_s,
                    need_ledger=need_l,
                    admission=admission,
                ).transaction
                assert progressed is not None, index
                progressed.release()
                if index + 1 < len(cases):
                    # Reacquire the next case after prior handles were released.
                    if index + 1 == 1:
                        cases[index + 1] = (
                            store.try_store_lock(deadline_s=time.monotonic() + 1),
                            False,
                            True,
                            True,
                            D.AcquireResult.TASK_STORE_LOCK_DEFERRED,
                        )
                    elif index + 1 == 2:
                        cases[index + 1] = (
                            D.goalflight_ledger.StateLock.try_acquire(time.monotonic() + 1),
                            False,
                            False,
                            True,
                            D.AcquireResult.LEDGER_LOCK_DEFERRED,
                        )

            def injected_lock_error(*_args, **_kwargs):
                raise OSError("injected lock provider error")

            D.try_acquire_queue_lock = injected_lock_error
            errored = D._begin_reconcile_transaction(
                {**entry, "dispatch_id": "round5-lock-error"},
                queue_dir=queue,
                stale_s=0,
                need_queue=True,
                need_task_store=False,
                need_ledger=False,
                admission=admission,
            )
            assert errored.transaction is None, errored
            assert errored.refusal is not None, errored
            assert errored.refusal.reason is D.ReconcileRefusalReason.DOWNSTREAM_LOCK_DEFERRED
            assert errored.refusal.detail == D.AcquireResult.LOCK_ERROR_DEFERRED.value
        finally:
            D.try_acquire_queue_lock = original_q_lock
            os.environ.clear()
            os.environ.update(old_env)


def test_round5_missing_row_terminal_result_and_deferred_write() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_write = D.goalflight_ledger.write_record
        original_authority = D._entry_completion_authority
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            entry = {
                "dispatch_id": "round5-created-terminal",
                "queue_launch_token": "created-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "request": {"tail": str(tmp / "created.tail"), "cwd": str(tmp)},
            }
            txn = D._begin_reconcile_transaction(
                entry,
                queue_dir=queue,
                stale_s=0,
                need_queue=False,
                need_task_store=False,
                need_ledger=True,
                admission=D.PreAdmitClass.STALE_NO_SPAWN,
            ).transaction
            assert txn is not None
            try:
                result = D.commit_reconciled_terminal(
                    txn, entry, {"state": "worker_dead", "reason": "confirmed_dead"}
                )
            finally:
                txn.release()
            assert result.kind is D.TerminalCommitKind.CREATED_TERMINAL and result.committed
            row = json.loads(D.goalflight_ledger.record_path(entry["dispatch_id"]).read_text())
            assert row["state"] == "worker_dead" and row["terminal_state"] == "worker_dead"

            failed = {**entry, "dispatch_id": "round5-deferred-terminal"}
            txn = D._begin_reconcile_transaction(
                failed,
                queue_dir=queue,
                stale_s=0,
                need_queue=False,
                need_task_store=False,
                need_ledger=True,
                admission=D.PreAdmitClass.STALE_NO_SPAWN,
            ).transaction
            assert txn is not None
            D.goalflight_ledger.write_record = lambda _record: (_ for _ in ()).throw(OSError("injected"))
            try:
                deferred = D.commit_reconciled_terminal(
                    txn, failed, {"state": "worker_dead", "reason": "confirmed_dead"}
                )
            finally:
                txn.release()
            assert deferred.kind is D.TerminalCommitKind.DEFERRED and not deferred.committed
            assert not D.goalflight_ledger.record_path(failed["dispatch_id"], create=False).exists()

            authority_failed = {**entry, "dispatch_id": "round5-authority-deferred-terminal"}
            txn = D._begin_reconcile_transaction(
                authority_failed,
                queue_dir=queue,
                stale_s=0,
                need_queue=False,
                need_task_store=False,
                need_ledger=True,
                admission=D.PreAdmitClass.STALE_NO_SPAWN,
            ).transaction
            assert txn is not None
            D.goalflight_ledger.write_record = original_write
            D._entry_completion_authority = lambda *_args, **_kwargs: {
                "state": "deferred",
                "reason": "injected_authority_error",
            }
            try:
                authority_deferred = D.commit_reconciled_terminal(
                    txn,
                    authority_failed,
                    {"state": "worker_dead", "reason": "confirmed_dead"},
                )
            finally:
                txn.release()
            assert authority_deferred.kind is D.TerminalCommitKind.DEFERRED
            assert not authority_deferred.committed
            assert not D.goalflight_ledger.record_path(
                authority_failed["dispatch_id"], create=False
            ).exists()
        finally:
            D.goalflight_ledger.write_record = original_write
            D._entry_completion_authority = original_authority
            os.environ.clear()
            os.environ.update(old_env)


def test_round5_restore_commit_point_and_crash_retry() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "round5-restore"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "dispatch_id": dispatch_id,
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["round5-restore-task"],
                "queue_launch_token": "restore-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "project_root": str(tmp),
                "request": {"cwd": str(tmp), "tail": str(tmp / "restore.tail")},
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            restored, decision = D._bounded_restore_claim(claim, entry, queue)
            assert restored and decision is None
            target = queue / f"{dispatch_id}.json"
            queued = json.loads(target.read_text())
            row = json.loads(D.goalflight_ledger.record_path(dispatch_id).read_text())
            assert queued["state"] == "queued"
            assert queued["restore_txn_id"] == row["restore_txn_id"]
            assert row["state"] == "queued" and not claim.exists()

            retry_id = "round5-restore-retry"
            retry_claim = queue / f"{retry_id}.json.claimed-1"
            retry_entry = {**entry, "dispatch_id": retry_id, "queue_launch_token": "retry-token"}
            retry_claim.write_text(json.dumps(retry_entry), encoding="utf-8")
            retry_target = queue / f"{retry_id}.json"
            txn_id = "injected-restore-txn"
            prepared = D._sanitize_restore_envelope(retry_entry, increment_recovery_count=True)
            prepared.update({"state": "restore_prepared", "restore_txn_id": txn_id})
            D._write_json_atomic(retry_target, prepared)
            ledger = D._new_reconciliation_record(retry_entry)
            ledger.update({"state": "queued", "terminal_state": "unknown", "restore_txn_id": txn_id, "queue_path": str(retry_target)})
            D.goalflight_ledger.write_record(ledger)
            retried, decision = D._bounded_restore_claim(retry_claim, retry_entry, queue)
            assert retried and decision is None
            assert json.loads(retry_target.read_text())["state"] == "queued"
            assert not retry_claim.exists()

            precommit_id = "round5-restore-precommit-retry"
            precommit_claim = queue / f"{precommit_id}.json.claimed-1"
            precommit_entry = {
                **entry,
                "dispatch_id": precommit_id,
                "queue_launch_token": "precommit-retry-token",
            }
            precommit_claim.write_text(json.dumps(precommit_entry), encoding="utf-8")
            precommit_target = queue / f"{precommit_id}.json"
            precommit_txn_id = "injected-precommit-restore-txn"
            precommit_prepared = D._sanitize_restore_envelope(
                precommit_entry,
                increment_recovery_count=True,
            )
            precommit_prepared.update(
                {"state": "restore_prepared", "restore_txn_id": precommit_txn_id}
            )
            D._write_json_atomic(precommit_target, precommit_prepared)
            assert not D.goalflight_ledger.record_path(precommit_id, create=False).exists()
            resumed, decision = D._bounded_restore_claim(
                precommit_claim,
                precommit_entry,
                queue,
            )
            assert resumed and decision is None
            resumed_queue = json.loads(precommit_target.read_text())
            resumed_ledger = json.loads(D.goalflight_ledger.record_path(precommit_id).read_text())
            assert resumed_queue["state"] == "queued"
            assert resumed_queue["restore_txn_id"] == precommit_txn_id
            assert resumed_ledger["restore_txn_id"] == precommit_txn_id
            assert not precommit_claim.exists()

            terminal_id = "round5-terminal-after-publish"
            terminal_claim = queue / f"{terminal_id}.json.claimed-1"
            terminal_entry = {
                **entry,
                "dispatch_id": terminal_id,
                "queue_launch_token": "terminal-after-publish-token",
            }
            terminal_claim.write_text(json.dumps(terminal_entry), encoding="utf-8")
            terminal_target = queue / f"{terminal_id}.json"
            terminal_txn_id = "terminal-after-publish-txn"
            terminal_queue = D._sanitize_restore_envelope(
                terminal_entry,
                increment_recovery_count=True,
            )
            terminal_queue.update(
                {"state": "queued", "restore_txn_id": terminal_txn_id}
            )
            D._write_json_atomic(terminal_target, terminal_queue)
            terminal_row = D._new_reconciliation_record(terminal_entry)
            terminal_row.update(
                {
                    "state": "complete",
                    "terminal_state": "complete",
                    "restore_txn_id": terminal_txn_id,
                    "queue_path": str(terminal_target),
                }
            )
            D.goalflight_ledger.write_record(terminal_row)
            restored, decision = D._bounded_restore_claim(
                terminal_claim,
                terminal_entry,
                queue,
            )
            assert not restored and decision and decision["state"] == "complete"
            assert not terminal_target.exists(), "terminal ledger must make published restore unlaunchable"
            assert terminal_claim.exists(), "claim cleanup follows durable terminal handling"

            deferred_id = "round5-deferred-after-publish"
            deferred_claim = queue / f"{deferred_id}.json.claimed-1"
            deferred_entry = {
                **entry,
                "dispatch_id": deferred_id,
                "queue_launch_token": "deferred-after-publish-token",
            }
            deferred_claim.write_text(json.dumps(deferred_entry), encoding="utf-8")
            deferred_target = queue / f"{deferred_id}.json"
            deferred_txn_id = "deferred-after-publish-txn"
            deferred_queue = D._sanitize_restore_envelope(
                deferred_entry,
                increment_recovery_count=True,
            )
            deferred_queue.update({"state": "queued", "restore_txn_id": deferred_txn_id})
            D._write_json_atomic(deferred_target, deferred_queue)
            deferred_row = D._new_reconciliation_record(deferred_entry)
            deferred_row.update(
                {
                    "state": "queued",
                    "terminal_state": "unknown",
                    "restore_txn_id": deferred_txn_id,
                    "queue_path": str(deferred_target),
                }
            )
            D.goalflight_ledger.write_record(deferred_row)
            original_authority = D._entry_completion_authority
            D._entry_completion_authority = lambda *_args, **_kwargs: {
                "state": "deferred",
                "reason": "injected_authority_error",
            }
            try:
                restored, decision = D._bounded_restore_claim(
                    deferred_claim,
                    deferred_entry,
                    queue,
                )
            finally:
                D._entry_completion_authority = original_authority
            assert not restored and decision and decision["state"] == "deferred"
            assert deferred_target.exists()
            assert json.loads(deferred_target.read_text())["state"] == "queued"
            assert deferred_claim.exists()
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def test_round5_authority_errors_defer_before_restore() -> None:
    import goalflight_task

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        old_env = os.environ.copy()
        original_load = goalflight_task.TaskStore.load_items
        original_read_records = D.goalflight_ledger.read_records
        original_find_record = D._find_dispatch_record
        try:
            os.environ.clear()
            os.environ.update(_b065_env(tmp))
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            project = tmp / "project"
            project.mkdir()
            dispatch_id = "round5-authority-error"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "dispatch_id": dispatch_id,
                "dispatch_argv": ["--agent", "test-dispatch"],
                "task_ids": ["already-complete-but-unreadable"],
                "queue_launch_token": "authority-error-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "project_root": str(project),
                "request": {"cwd": str(project), "tail": str(tmp / "authority.tail")},
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            goalflight_task.TaskStore.load_items = lambda *_args, **_kwargs: (_ for _ in ()).throw(
                OSError("injected task truth failure")
            )
            restored, decision = D._bounded_restore_claim(claim, entry, queue)
            assert not restored
            assert decision and decision["state"] == "deferred"
            assert claim.exists()
            assert not (queue / f"{dispatch_id}.json").exists()
            assert not D.goalflight_ledger.record_path(dispatch_id, create=False).exists()

            goalflight_task.TaskStore.load_items = original_load
            D.goalflight_ledger.read_records = lambda: (_ for _ in ()).throw(
                OSError("injected ledger truth failure")
            )
            ledger_error = D._entry_completion_authority(entry, record={})
            assert ledger_error and ledger_error["state"] == "deferred", ledger_error
            assert ledger_error["reason"] == "completion_authority_unavailable", ledger_error
            assert ledger_error["bounded_deferral"] is False, ledger_error

            D.goalflight_ledger.read_records = original_read_records
            D._find_dispatch_record = lambda _dispatch_id: (_ for _ in ()).throw(
                OSError("injected ledger row failure")
            )
            row_error = D._entry_completion_authority(entry)
            assert row_error and row_error["state"] == "deferred", row_error
            assert row_error["reason"] == "completion_authority_unavailable", row_error
            assert row_error["bounded_deferral"] is False, row_error
        finally:
            goalflight_task.TaskStore.load_items = original_load
            D.goalflight_ledger.read_records = original_read_records
            D._find_dispatch_record = original_find_record
            os.environ.clear()
            os.environ.update(old_env)


def test_round5_normal_restore_revalidates_fresh_admission() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        old_env = os.environ.copy()
        original_classify = D.classify_reconciliation_admission
        original_probe = D._probe_flock_capability
        try:
            os.environ.clear()
            os.environ.update(_b065_env(tmp))
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "round5-fresh-admission"
            claim = queue / f"{dispatch_id}.json.claimed-1"
            entry = {
                "schema": D.DISPATCH_QUEUE_SCHEMA,
                "dispatch_id": dispatch_id,
                "dispatch_argv": ["--agent", "test-dispatch"],
                "queue_launch_token": "fresh-admission-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "project_root": str(tmp),
                "request": {"cwd": str(tmp), "tail": str(tmp / "fresh.tail")},
            }
            claim.write_text(json.dumps(entry), encoding="utf-8")
            states = iter((D.PreAdmitClass.STALE_NO_SPAWN, D.PreAdmitClass.LIVE))
            D.classify_reconciliation_admission = lambda *_args, **_kwargs: next(states)
            D._probe_flock_capability = lambda **_kwargs: D.FlockCapability.COHERENT_LOCAL
            restored, decision = D._restore_claim_if_incomplete(claim, entry, queue)
            assert restored is None and decision is None
            assert claim.exists()
            assert not (queue / f"{dispatch_id}.json").exists()
            assert not D.goalflight_ledger.record_path(dispatch_id, create=False).exists()
        finally:
            D.classify_reconciliation_admission = original_classify
            D._probe_flock_capability = original_probe
            os.environ.clear()
            os.environ.update(old_env)


def test_round5_launch_owned_claim_writers_hold_queue_lock() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        queue = tmp / "dispatch-queue"
        queue.mkdir()
        claim = queue / "round5-launch-writer.json.claimed-1"
        token = "round5-launch-writer-token"
        claim.write_text(
            json.dumps({"dispatch_id": "round5-launch-writer", "queue_launch_token": token}),
            encoding="utf-8",
        )
        args = argparse.Namespace(
            from_queue=True,
            queue_claim_path=str(claim),
            queue_launch_token=token,
        )
        original_lock = D._queue_mutation_lock
        original_snapshot = D._process_snapshot
        events: list[str] = []

        @contextlib.contextmanager
        def observed_lock(path: Path):
            assert path == queue
            events.append("Q+")
            try:
                yield
            finally:
                events.append("Q-")

        try:
            D._queue_mutation_lock = observed_lock
            D._process_snapshot = lambda: []
            D._mark_queue_claim_launch_started(args)
            D._mark_queue_claim_worker_spawn_intent(args)
            D._mark_queue_claim_worker_spawned(args, os.getpid())
            fresh = json.loads(claim.read_text())
            D._mark_claim_failed(claim, fresh, reason="injected-pre-spawn-failure")
        finally:
            D._queue_mutation_lock = original_lock
            D._process_snapshot = original_snapshot
        assert events == ["Q+", "Q-", "Q+", "Q-", "Q+", "Q-", "Q+", "Q-"]
        assert not claim.exists()
        assert claim.with_name(f"{claim.name}.failed").exists()


def test_mark_claim_failed_reports_whether_it_committed() -> None:
    """The return value is what lets a caller name the DURABLE state.

    `_mark_claim_failed` declines to write on a launch-token race, leaving the
    carrier in its prior state. The drain's `missing_dispatch_argv` path
    reports the entry's state alongside the reason, and announcing "failed"
    after a write that did not happen would describe the pre-mutation state as
    if it were durable.
    """
    with tempfile.TemporaryDirectory() as td:
        queue = Path(td)
        claim = queue / "d-1.json.claimed-1-2"
        entry = {
            "dispatch_id": "d-1",
            "state": "claimed",
            "queue_launch_token": "tok-current",
        }
        claim.write_text(json.dumps(entry), encoding="utf-8")

        # Token race: the carrier on disk belongs to a different attempt, so
        # nothing may be written and the caller must be told so.
        stale = dict(entry, queue_launch_token="tok-other")
        assert D._mark_claim_failed(claim, stale, reason="missing_dispatch_argv") is False
        assert claim.exists(), "a declined mark must leave the carrier intact"
        assert not claim.with_name(f"{claim.name}.failed").exists()

        # Cleanup failure: the `.failed` record is written but the unlink does
        # not succeed, so the claimed carrier survives and recovery keeps
        # scanning it. Reporting "failed" here would describe a state the queue
        # is not in, so the result must distinguish record-written from
        # carrier-cleared.
        original_unlink = Path.unlink

        def refuse_unlink(self, *a, **kw):
            if self == claim:
                raise OSError("simulated unlink failure")
            return original_unlink(self, *a, **kw)

        Path.unlink = refuse_unlink
        try:
            assert D._mark_claim_failed(
                claim, entry, reason="missing_dispatch_argv") is False
        finally:
            Path.unlink = original_unlink
        assert claim.exists(), "carrier survived, so the result must not say failed"
        assert claim.with_name(f"{claim.name}.failed").exists(), "record still written"

        # Matching token and a clean unlink: the failure commits and the
        # carrier moves.
        assert D._mark_claim_failed(claim, entry, reason="missing_dispatch_argv") is True
        assert not claim.exists()
        failed = claim.with_name(f"{claim.name}.failed")
        assert failed.exists()
        assert json.loads(failed.read_text())["state"] == "failed"


def test_round5_tail_substitution_and_frozen_lock_order() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _b065_env(tmp)
        old_env = os.environ.copy()
        original_gate = D._tail_reconciliation_lock
        original_probe = D._probe_flock_capability
        original_q = D.try_acquire_queue_lock
        original_s = D.try_acquire_task_store_lock
        original_l = D.try_acquire_ledger_lock
        events: list[str] = []

        class Handle:
            def __init__(self, name): self.name = name
            def release(self): events.append(f"-{self.name}")

        @contextlib.contextmanager
        def gate(_tail):
            events.append("T")
            try:
                yield
            finally:
                events.append("-T")

        try:
            os.environ.clear()
            os.environ.update(env)
            queue = tmp / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            entry = {
                "dispatch_id": "round5-order",
                "queue_launch_token": "order-token",
                "created_at": "2000-01-01T00:00:00+00:00",
                "task_ids": ["order-task"],
                "project_root": str(tmp),
                "request": {"cwd": str(tmp), "tail": str(tmp / "tail-a")},
            }
            D._tail_reconciliation_lock = gate
            D._probe_flock_capability = lambda **_kwargs: D.FlockCapability.COHERENT_LOCAL
            D.try_acquire_queue_lock = lambda *_args, **_kwargs: (events.append("Q") or Handle("Q"))
            D.try_acquire_task_store_lock = lambda *_args, **_kwargs: (events.append("S") or Handle("S"))
            D.try_acquire_ledger_lock = lambda **_kwargs: (events.append("L") or Handle("L"))
            txn = D._begin_reconcile_transaction(
                entry,
                queue_dir=queue,
                stale_s=0,
                need_queue=True,
                need_task_store=True,
                need_ledger=True,
                admission=D.PreAdmitClass.STALE_NO_SPAWN,
            ).transaction
            assert txn is not None
            substituted = {**entry, "request": {**entry["request"], "tail": str(tmp / "tail-b")}}
            assert not D._reconcile_transaction_still_valid(txn, substituted)
            txn.release()
            assert events == ["T", "Q", "S", "L", "-L", "-S", "-Q", "-T"], events
        finally:
            D._tail_reconciliation_lock = original_gate
            D._probe_flock_capability = original_probe
            D.try_acquire_queue_lock = original_q
            D.try_acquire_task_store_lock = original_s
            D.try_acquire_ledger_lock = original_l
            os.environ.clear()
            os.environ.update(old_env)


def _write_complete_attempt_without_queue_token(
    tmp: Path,
    dispatch_id: str,
    launch_token: str,
    *,
    status_path: Path,
    tail_path: Path,
) -> None:
    authority = journal.Journal.create(tmp)
    prepared = authority.prepare_attempt(dispatch_id, launch_token=launch_token)
    assert prepared.committed and prepared.value is not None, prepared
    committed = authority.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="complete",
        observation={
            "state": "complete",
            "terminal_state": "complete",
            "worker_still_alive": False,
        },
        event_type="result",
    )
    assert committed.committed and committed.value is not None, committed
    D.goalflight_ledger.write_record(
        {
            "schema": D.goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "test-dispatch",
            "state": "complete",
            "terminal_state": "complete",
            "project_root": str(tmp),
            "status_path": str(status_path),
            "stdout_path": str(tail_path),
            "attempt_id": committed.value.attempt_id,
            "launch_token": launch_token,
            "started_at": D.goalflight_ledger.utc_now(),
            "ended_at": D.goalflight_ledger.utc_now(),
            "worker_still_alive": False,
        }
    )


def _write_completed_claim(
    queue: Path,
    dispatch_id: str,
    launch_token: str,
    *,
    status_path: Path,
    tail_path: Path,
) -> Path:
    stamp = "2000-01-01T00:00:00+00:00"
    worker_pid, worker_identity = _dead_process_identity()
    claimer_pid, claimer_identity = _dead_process_identity()
    entry = {
        "schema": D.DISPATCH_QUEUE_SCHEMA,
        "state": "claimed",
        "dispatch_id": dispatch_id,
        "agent": "test-dispatch",
        "shape": "bash",
        "project_root": str(queue.parent.parent),
        "created_at": stamp,
        "queue_launch_token": launch_token,
        "queue_launch_started": True,
        "queue_launch_started_at": stamp,
        "queue_worker_spawn_intent": True,
        "queue_worker_spawn_intent_at": stamp,
        "queue_worker_pid": worker_pid,
        "queue_worker_identity": worker_identity,
        "queue_worker_pgid": worker_pid,
        "queue_worker_group_leader_identity": worker_identity,
        "queue_claimer_pid": claimer_pid,
        "queue_claimer_identity": claimer_identity,
        "task_ids": ["completed-claim-task"],
        "request": {
            "agent": "test-dispatch",
            "cwd": str(queue.parent.parent),
            "tail": str(tail_path),
            "status_json": str(status_path),
        },
    }
    claim = queue / f"{dispatch_id}.json.claimed-123"
    claim.write_text(json.dumps(entry), encoding="utf-8")
    return claim


def _dead_process_identity() -> tuple[int, dict]:
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        identity = D.goalflight_ledger.process_identity(process.pid)
    finally:
        process.terminate()
        process.wait(timeout=_ASYNC_WAIT_TIMEOUT_S)
    assert isinstance(identity, dict) and identity.get("start_token"), identity
    return process.pid, identity


def test_indeterminate_completed_claim_drain_keeps_terminal_status() -> None:
    """An unbound ledger token reports and holds; it cannot downgrade COMPLETE."""
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp_path = Path(td)
        with _isolated_completion_authority(tmp_path):
            queue = tmp_path / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "indeterminate-complete-claim"
            token = "indeterminate-complete-token"
            status_path = tmp_path / f"{dispatch_id}.status.json"
            tail_path = tmp_path / f"{dispatch_id}.tail"
            D.goalflight_ledger.write_record(
                {
                    "schema": D.goalflight_ledger.SCHEMA,
                    "dispatch_id": dispatch_id,
                    "agent": "test-dispatch",
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": str(tmp_path),
                    "status_path": str(status_path),
                    "stdout_path": str(tail_path),
                    "started_at": D.goalflight_ledger.utc_now(),
                    "ended_at": D.goalflight_ledger.utc_now(),
                }
            )
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": dispatch_id,
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_alive": False,
                    "status_path": str(status_path),
                    "tail_path": str(tail_path),
                },
            )
            claim = _write_completed_claim(
                queue,
                dispatch_id,
                token,
                status_path=status_path,
                tail_path=tail_path,
            )
            monkeypatch.setattr(D, "_release_stale_capacity_for_drain", lambda: None)
            monkeypatch.setattr(D, "_run_drain_prelaunch_hook", lambda _agents: None)
            args = _drain_args(queue)
            args.claim_stale_s = 0

            payload = D._drain_queue_once(args)
            status = json.loads(status_path.read_text(encoding="utf-8"))

        assert status["state"] == "complete", status
        assert claim.exists(), "unknown token binding must preserve the carrier"
        assert any(
            row.get("dispatch_id") == dispatch_id
            and row.get("reason") == "completion_authority_token_indeterminate"
            for row in payload.get("details") or []
        ), payload.get("details")
        assert not (queue / f"{dispatch_id}.json").exists()


def test_drain_clears_final_claim_when_ledger_queue_token_is_missing() -> None:
    """The journal launch token binds and clears a completed attempt's stale claim."""
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp_path = Path(td)
        with _isolated_completion_authority(tmp_path):
            queue = tmp_path / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "final-claim-missing-queue-token"
            token = "final-claim-launch-token"
            status_path = tmp_path / f"{dispatch_id}.status.json"
            tail_path = tmp_path / f"{dispatch_id}.tail"
            _write_complete_attempt_without_queue_token(
                tmp_path,
                dispatch_id,
                token,
                status_path=status_path,
                tail_path=tail_path,
            )
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": dispatch_id,
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_alive": False,
                    "status_path": str(status_path),
                    "tail_path": str(tail_path),
                },
            )
            claim = _write_completed_claim(
                queue,
                dispatch_id,
                token,
                status_path=status_path,
                tail_path=tail_path,
            )
            monkeypatch.setattr(D, "_release_stale_capacity_for_drain", lambda: None)
            monkeypatch.setattr(D, "_run_drain_prelaunch_hook", lambda _agents: None)
            args = _drain_args(queue)
            args.claim_stale_s = 0

            drain_result: list[dict] = []
            drain_errors: list[BaseException] = []

            def drain() -> None:
                try:
                    drain_result.append(D._drain_queue_once(args))
                except BaseException as exc:
                    drain_errors.append(exc)

            claim_cleared_while_status_held = False
            ledger_available_while_status_held = False
            with D.status_write_lock(status_path):
                drain_thread = threading.Thread(target=drain, daemon=True)
                drain_thread.start()
                claim_cleared_while_status_held = _wait_for(
                    lambda: not claim.exists(), timeout=2.0
                )
                ledger_lock = D.goalflight_ledger.StateLock.try_acquire(
                    time.monotonic() + 0.1
                )
                if ledger_lock is not None:
                    ledger_available_while_status_held = True
                    ledger_lock.release()
            drain_thread.join(5)
            assert not drain_thread.is_alive(), "terminal mirror stayed blocked"
            assert not drain_errors, drain_errors
            assert claim_cleared_while_status_held, (
                "terminal claim cleanup waited on the held status lock"
            )
            assert ledger_available_while_status_held, (
                "status mirror wait retained ledger lock"
            )
            payload = drain_result[0]

        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"
        assert not claim.exists(), payload.get("details")


def test_drain_never_launches_entry_with_terminal_complete_status() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp_path = Path(td)
        with _isolated_completion_authority(tmp_path):
            queue = tmp_path / "state" / "dispatch-queue"
            queue.mkdir(parents=True)
            dispatch_id = "complete-status-no-relaunch"
            path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
            status_path = tmp_path / f"{dispatch_id}.status.json"
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": dispatch_id,
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_alive": False,
                    "status_path": str(status_path),
                },
            )
            original_run = D.subprocess.run
            launches: list[list[str]] = []

            def record_launch(argv, **kwargs):
                argv = list(argv)
                if any(Path(str(arg)).name == "goalflight_dispatch.py" for arg in argv):
                    launches.append(argv)
                    return subprocess.CompletedProcess(
                        argv,
                        0,
                        stdout=f"DISPATCH-LAUNCHED {dispatch_id}\n",
                        stderr="",
                    )
                return original_run(argv, **kwargs)

            monkeypatch.setattr(D.subprocess, "run", record_launch)
            monkeypatch.setattr(D, "_release_stale_capacity_for_drain", lambda: None)
            monkeypatch.setattr(D, "_run_drain_prelaunch_hook", lambda _agents: None)
            args = _drain_args(queue)
            args.claim_stale_s = 0

            payload = D._drain_queue_once(args)

        assert launches == [], launches
        assert path.exists(), "unresolved completion status must not consume the queued entry"
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"
        assert any(
            row.get("dispatch_id") == dispatch_id and row.get("reason") == "terminal_status_complete"
            for row in payload.get("details") or []
        ), payload.get("details")


def _force_completion_after_status_read(
    monkeypatch: pytest.MonkeyPatch,
    status_path: Path,
) -> tuple[list[threading.Thread], list[BaseException]]:
    original_write = D.write_status
    original_read = D._read_entry_status
    attempted = threading.Event()
    finished = threading.Event()
    failures: list[BaseException] = []
    threads: list[threading.Thread] = []

    def publish_complete() -> None:
        attempted.set()
        try:
            original_write(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": status_path.stem.removesuffix(".status"),
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_alive": False,
                },
            )
        except BaseException as exc:
            failures.append(exc)
        finally:
            finished.set()

    def start_writer() -> None:
        if not threads:
            thread = threading.Thread(target=publish_complete)
            threads.append(thread)
            thread.start()
            assert attempted.wait(2), "completion writer did not start"

    def read_then_complete(entry: dict) -> dict:
        payload = original_read(entry)
        if Path(D._entry_status_json_path(entry)) == status_path and not threads:
            # The caller has observed the non-terminal payload. With the
            # shared lock held, completion blocks here until the queued write
            # is done; without it, completion lands before the caller writes.
            start_writer()
            finished.wait(0.1)
        return payload

    monkeypatch.setattr(D, "_read_entry_status", read_then_complete)
    return threads, failures


def test_parked_status_write_cannot_overwrite_concurrent_completion() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "parked-status-race.status.json"
            D.write_status(status_path, {"state": "running", "worker_alive": True})
            entry = {
                "dispatch_id": "parked-status-race",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                    "tail": str(tmp / "parked-status-race.tail"),
                },
            }
            threads, failures = _force_completion_after_status_read(
                monkeypatch, status_path
            )
            assert D._write_parked_status(
                entry, {"state": "deferred", "reason": "completion_authority_unavailable"}
            )
            assert len(threads) == 1
            threads[0].join(timeout=5)
            assert not threads[0].is_alive(), "completion writer remained blocked"
            assert not failures, failures
            assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_restore_status_write_cannot_overwrite_concurrent_completion() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "restore-status-race.status.json"
            D.write_status(status_path, {"state": "running", "worker_alive": True})
            entry = {
                "dispatch_id": "restore-status-race",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                    "tail": str(tmp / "restore-status-race.tail"),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {"state": "queued", "terminal_state": "unknown"},
            )
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", lambda _root: None)
            monkeypatch.setattr(D, "_start_dashboard_refresh_for_project", lambda _root: None)
            threads, failures = _force_completion_after_status_read(
                monkeypatch, status_path
            )
            D._restore_queued_record_from_entry(entry, tmp / "restore.json")
            assert len(threads) == 1
            threads[0].join(timeout=5)
            assert not threads[0].is_alive(), "completion writer remained blocked"
            assert not failures, failures
            assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_parked_status_preserves_worktree_identity_for_launched_dispatch() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "parked-seat.status.json"
            entry = {
                "dispatch_id": "parked-seat",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {
                    "dispatch_id": "parked-seat",
                    "state": "worker_dead",
                    "worktree_path": str(tmp / "worktrees" / "seat-a"),
                    "worktree_seat": "seat-a",
                },
            )

            assert D._write_parked_status(entry, {"reason": "parked"})

            status = json.loads(status_path.read_text(encoding="utf-8"))
            assert status["worktree_path"] == str(tmp / "worktrees" / "seat-a")
            assert status["worktree_seat"] == "seat-a"


def test_parked_status_keeps_prelaunch_failure_as_a_no_seat_record() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "parked-prelaunch.status.json"
            entry = {
                "dispatch_id": "parked-prelaunch",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {
                    "dispatch_id": "parked-prelaunch",
                    "state": "blocked",
                    "prelaunch_failure": True,
                    "worktree_path": str(tmp / "stale-seat"),
                    "worktree_seat": "stale-seat",
                },
            )

            assert D._write_parked_status(entry, {"reason": "parked"})

            status = json.loads(status_path.read_text(encoding="utf-8"))
            assert status["prelaunch_failure"] is True
            assert "worktree_path" not in status
            assert "worktree_seat" not in status


def test_restore_status_preserves_worktree_identity_for_launched_dispatch() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "restore-seat.status.json"
            entry = {
                "dispatch_id": "restore-seat",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "restore_txn_id": "restore-seat-txn",
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {
                    "dispatch_id": "restore-seat",
                    "state": "queued",
                    "restore_txn_id": "restore-seat-txn",
                    "worktree_path": str(tmp / "worktrees" / "seat-b"),
                    "worktree_seat": "seat-b",
                },
            )
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", lambda _root: None)
            monkeypatch.setattr(D, "_start_dashboard_refresh_for_project", lambda _root: None)

            D._restore_queued_record_from_entry(entry, tmp / "queue.json")

            status = json.loads(status_path.read_text(encoding="utf-8"))
            assert status["worktree_path"] == str(tmp / "worktrees" / "seat-b")
            assert status["worktree_seat"] == "seat-b"


def test_restore_status_keeps_prelaunch_failure_as_a_no_seat_record() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "restore-prelaunch.status.json"
            entry = {
                "dispatch_id": "restore-prelaunch",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "restore_txn_id": "restore-prelaunch-txn",
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {
                    "dispatch_id": "restore-prelaunch",
                    "state": "queued",
                    "restore_txn_id": "restore-prelaunch-txn",
                    "prelaunch_failure": True,
                    "worktree_path": str(tmp / "stale-seat"),
                    "worktree_seat": "stale-seat",
                },
            )
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", lambda _root: None)
            monkeypatch.setattr(D, "_start_dashboard_refresh_for_project", lambda _root: None)

            D._restore_queued_record_from_entry(entry, tmp / "queue.json")

            status = json.loads(status_path.read_text(encoding="utf-8"))
            assert status["prelaunch_failure"] is True
            assert "worktree_path" not in status
            assert "worktree_seat" not in status


def test_restore_defers_status_mirror_when_ledger_is_held_and_status_lock_is_busy() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            status_path = tmp / "restore-status-busy.json"
            D.write_status(status_path, {"state": "running", "worker_alive": True})
            entry = {
                "dispatch_id": "restore-status-busy",
                "agent": "test-dispatch",
                "shape": "bash",
                "project_root": str(tmp),
                "request": {
                    "cwd": str(tmp),
                    "status_json": str(status_path),
                    "tail": str(tmp / "restore-status-busy.tail"),
                },
            }
            monkeypatch.setattr(
                D,
                "_find_dispatch_record",
                lambda _dispatch_id: {"state": "queued", "terminal_state": "unknown"},
            )
            monkeypatch.setattr(D, "_export_dashboard_status_for_project", lambda _root: None)
            monkeypatch.setattr(D, "_start_dashboard_refresh_for_project", lambda _root: None)

            with D.status_write_lock(status_path):
                started = time.monotonic()
                D._restore_queued_record_from_entry(entry, tmp / "restore.json")
                elapsed = time.monotonic() - started
                ledger_lock = D.goalflight_ledger.StateLock.try_acquire(
                    time.monotonic() + 0.1
                )
                assert ledger_lock is not None, "restore retained ledger lock while status was busy"
                ledger_lock.release()

            assert elapsed < 0.5, f"status lock wait held the ledger for {elapsed:.3f}s"
            assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "running"


def _assert_drain_rejects_completion_after_claim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    complete_after_claim: bool,
) -> tuple[dict, list[list[str]], Path, Path]:
    queue = tmp_path / "state" / "dispatch-queue"
    queue.mkdir(parents=True)
    dispatch_id = "complete-after-claim" if complete_after_claim else "complete-before-spawn"
    path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
    status_path = tmp_path / f"{dispatch_id}.status.json"
    D.write_status(status_path, {"state": "running", "worker_alive": True})
    completed = {
        "schema": "goalflight.status.v1",
        "dispatch_id": dispatch_id,
        "state": "complete",
        "terminal_state": "complete",
        "worker_alive": False,
    }
    if complete_after_claim:
        original_claim = D._claim_queue_entry
        injected = False

        def claim_then_complete(queue_path: Path) -> Path | None:
            nonlocal injected
            claim = original_claim(queue_path)
            if claim is not None and not injected:
                injected = True
                D.write_status(status_path, completed)
            return claim

        monkeypatch.setattr(D, "_claim_queue_entry", claim_then_complete)
    else:
        original_argv = D._drain_launch_argv
        injected = False

        def argv_then_complete(*args, **kwargs) -> list[str]:
            nonlocal injected
            argv = original_argv(*args, **kwargs)
            if not injected:
                injected = True
                D.write_status(status_path, completed)
            return argv

        monkeypatch.setattr(D, "_drain_launch_argv", argv_then_complete)

    original_run = D.subprocess.run
    launches: list[list[str]] = []

    def record_launch(argv, **kwargs):
        argv = list(argv)
        if any(Path(str(arg)).name == "goalflight_dispatch.py" for arg in argv):
            launches.append(argv)
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=f"DISPATCH-LAUNCHED {dispatch_id}\n",
                stderr="",
            )
        return original_run(argv, **kwargs)

    monkeypatch.setattr(D.subprocess, "run", record_launch)
    monkeypatch.setattr(D, "_settle_final_for_drain", lambda _entry, _queue: None)
    monkeypatch.setattr(D, "_release_stale_capacity_for_drain", lambda: None)
    monkeypatch.setattr(D, "_run_drain_prelaunch_hook", lambda _agents: None)
    args = _drain_args(queue)
    args.claim_stale_s = 0
    payload = D._drain_queue_once(args)
    return payload, launches, path, status_path


def test_drain_rechecks_terminal_status_after_claim() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            _payload, launches, _path, status_path = _assert_drain_rejects_completion_after_claim(
                tmp, monkeypatch, complete_after_claim=True
            )
        assert launches == [], launches
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_drain_rechecks_terminal_status_immediately_before_spawn() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        with _isolated_completion_authority(tmp):
            _payload, launches, _path, status_path = _assert_drain_rejects_completion_after_claim(
                tmp, monkeypatch, complete_after_claim=False
            )
        assert launches == [], launches
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_launched_child_refuses_completion_published_during_sidecar_env() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        subprocess.run(["git", "init", "--quiet", str(tmp)], check=True)
        dispatch_id = "complete-during-sidecar-env"
        queue = tmp / "state" / "dispatch-queue"
        queue.mkdir(parents=True)
        queue_path = _write_queue_entry(queue, dispatch_id, filename=dispatch_id)
        status_path = tmp / f"{dispatch_id}.status.json"
        marker = tmp / "worker-launched"
        entry = json.loads(queue_path.read_text(encoding="utf-8"))
        entry["dispatch_argv"] = [
            "--agent",
            "test-dispatch",
            "--unregistered-forced",
            "--dispatch-id",
            dispatch_id,
            "--tail",
            str(tmp / f"{dispatch_id}.tail"),
            "--status-json",
            str(status_path),
            "--poll-secs",
            "0.1",
            "--cwd",
            str(tmp),
            "--in-place",
            "--",
            sys.executable,
            "-c",
            (
                "from pathlib import Path; "
                f"Path({str(marker)!r}).write_text('launched')"
            ),
        ]
        D._write_json_atomic(queue_path, entry)
        D.write_status(status_path, {"state": "running", "worker_alive": True})
        completed = {
            "schema": "goalflight.status.v1",
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_alive": False,
        }
        original_sidecar_env = D._sidecar_env

        def complete_during_sidecar_env(env: dict[str, str]) -> dict[str, str]:
            D.write_status(status_path, completed)
            return original_sidecar_env(env)

        monkeypatch.setattr(D, "_sidecar_env", complete_during_sidecar_env)
        with _isolated_completion_authority(tmp):
            D._drain_queue_once(_drain_args(queue))
            authority = journal.open_or_create_journal(tmp)
            attempt = authority.attempt_for_dispatch(dispatch_id)
            assert attempt is not None, "launch refusal removed its journal attempt"
            completion = authority.commit_terminal(
                attempt.attempt_id,
                terminal_state="complete",
                observation={
                    "state": "complete",
                    "terminal_state": "complete",
                    "worker_still_alive": False,
                },
                event_type="result",
            )
            assert completion.committed and completion.value is not None, completion
            assert completion.value.terminal_state == "complete", completion.value

        assert not _wait_for(marker.exists, timeout=3.0), "completed dispatch launched its worker"
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_terminal_complete_blocks_child_waiting_and_starting_status_writes() -> None:
    with tempfile.TemporaryDirectory() as td:
        status_path = Path(td) / "terminal-child-status.json"
        completed = {
            "schema": "goalflight.status.v1",
            "dispatch_id": "terminal-child-status",
            "state": "complete",
            "terminal_state": "complete",
            "worker_alive": False,
        }
        for state in ("waiting_capacity", "starting"):
            D.write_status(status_path, completed.copy())
            D.write_status(
                status_path,
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": "terminal-child-status",
                    "state": state,
                    "worker_alive": False,
                },
            )
            payload = json.loads(status_path.read_text(encoding="utf-8"))
            assert payload["state"] == "complete", (state, payload)
            assert payload["terminal_state"] == "complete", (state, payload)


def test_launch_admission_marker_is_cleared_after_spawn_scope() -> None:
    with tempfile.TemporaryDirectory() as td:
        status_path = Path(td) / "launch-admission-status.json"
        D.write_status(status_path, {"state": "running", "worker_alive": True})
        with D._status_launch_admission(status_path, "launch-admission-token") as lock:
            assert lock is not None
        cleared = json.loads(status_path.read_text(encoding="utf-8"))
        assert cleared["state"] == "running", cleared
        assert "launch_admission_token" not in cleared, cleared


def test_remote_drain_rechecks_terminal_status_after_preview() -> None:
    import goalflight_fleet_dispatch as fleet_dispatch

    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        status_path = tmp / "remote-complete-after-preview.status.json"
        D.write_status(status_path, {"state": "running", "worker_alive": True})
        entry = {
            "dispatch_id": "remote-complete-after-preview",
            "agent": "codex",
            "project_root": str(tmp),
            "request": {
                "cwd": str(tmp),
                "status_json": str(status_path),
                "prompt": "do the work",
                "base_sha": "0000000000000000000000000000000201234567",
            },
        }
        args = argparse.Namespace(
            remote_node="test-node",
            fleet_dir=str(tmp / "fleet"),
            remote_runner=object(),
            remote_tool_smoke="auto",
        )
        completed = {
            "schema": "goalflight.status.v1",
            "dispatch_id": entry["dispatch_id"],
            "state": "complete",
            "terminal_state": "complete",
            "worker_alive": False,
        }
        launch_stamps: list[dict] = []
        executions: list[dict] = []

        def complete_during_preview(*_args, **_kwargs):
            D.write_status(status_path, completed)
            return object()

        def record_execute(*_args, **_kwargs):
            executions.append({})
            return {"launch_unconfirmed": False}

        monkeypatch.setattr(D, "_occupancy_argv_from_record", lambda _entry: [])
        monkeypatch.setattr(D, "agent_model_allowlist", lambda _agent: None)
        monkeypatch.setattr(D, "_validate_remote_drain_node", lambda _args: tmp / "fleet")
        monkeypatch.setattr(D, "_mark_queue_claim_launch_started", lambda args: launch_stamps.append(vars(args)))
        monkeypatch.setattr(fleet_dispatch, "preview_dispatch", complete_during_preview)
        monkeypatch.setattr(fleet_dispatch, "execute_dispatch", record_execute)
        with _isolated_completion_authority(tmp):
            result = D._drain_launch_remote_claim(
                args,
                entry,
                dispatch_id=entry["dispatch_id"],
                launch_token="launch-token",
                claim=tmp / "claim.json",
            )

        assert result is None, result
        assert launch_stamps == [], launch_stamps
        assert executions == [], executions
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_remote_drain_refuses_completion_published_during_claim_stamp() -> None:
    import goalflight_fleet_dispatch as fleet_dispatch

    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        status_path = tmp / "remote-complete-during-claim-stamp.status.json"
        dispatch_id = "remote-complete-during-claim-stamp"
        D.write_status(status_path, {"state": "running", "worker_alive": True})
        entry = {
            "dispatch_id": dispatch_id,
            "agent": "codex",
            "project_root": str(tmp),
            "request": {
                "cwd": str(tmp),
                "status_json": str(status_path),
                "prompt": "do the work",
                "base_sha": "0000000000000000000000000000000201234567",
            },
        }
        args = argparse.Namespace(
            remote_node="test-node",
            fleet_dir=str(tmp / "fleet"),
            remote_runner=object(),
            remote_tool_smoke="auto",
        )
        completed = {
            "schema": "goalflight.status.v1",
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_alive": False,
        }
        launch_stamps: list[dict] = []
        executions: list[dict] = []

        def complete_during_claim_stamp(stamp_args) -> None:
            launch_stamps.append(vars(stamp_args))
            D.write_status(status_path, completed)

        def record_execute(*_args, **_kwargs):
            executions.append({})
            return {"launch_unconfirmed": False}

        monkeypatch.setattr(D, "_occupancy_argv_from_record", lambda _entry: [])
        monkeypatch.setattr(D, "agent_model_allowlist", lambda _agent: None)
        monkeypatch.setattr(D, "_validate_remote_drain_node", lambda _args: tmp / "fleet")
        monkeypatch.setattr(D, "_mark_queue_claim_launch_started", complete_during_claim_stamp)
        monkeypatch.setattr(fleet_dispatch, "preview_dispatch", lambda *_args, **_kwargs: object())
        monkeypatch.setattr(fleet_dispatch, "execute_dispatch", record_execute)
        with _isolated_completion_authority(tmp):
            result = D._drain_launch_remote_claim(
                args,
                entry,
                dispatch_id=dispatch_id,
                launch_token="claim-stamp-token",
                claim=tmp / "claim.json",
            )

        assert result is None, result
        assert len(launch_stamps) == 1, launch_stamps
        assert executions == [], executions
        assert json.loads(status_path.read_text(encoding="utf-8"))["state"] == "complete"


def test_remote_timeout_does_not_hold_status_lock_and_late_harvest_keeps_complete() -> None:
    import goalflight_fleet_dispatch as fleet_dispatch
    import goalflight_fleet_mirror as fleet_mirror
    import goalflight_fleet_watch as fleet_watch

    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        tmp = Path(td)
        status_path = tmp / "remote-spawn-ack.status.json"
        dispatch_id = "remote-spawn-ack"
        D.write_status(status_path, {"state": "running", "worker_alive": True})
        entry = {
            "dispatch_id": dispatch_id,
            "agent": "codex",
            "project_root": str(tmp),
            "request": {
                "cwd": str(tmp),
                "status_json": str(status_path),
                "prompt": "do the work",
                "base_sha": "0000000000000000000000000000000201234567",
            },
        }
        launch_started = threading.Event()
        allow_receipt = threading.Event()
        completion_started = threading.Event()
        completion_done = threading.Event()
        events: list[str] = []
        attempt_ids: list[str | None] = []
        failures: list[BaseException] = []
        fleet_dir = tmp / "fleet"
        completed = {
            "schema": "goalflight.status.v1",
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "result_text": "controller completed output",
            "worker_alive": False,
        }

        def remote_runner(argv: list[str]):
            assert any("goalflight_fleet_launch_detached.py" in part for part in argv), argv
            launch_started.set()
            if not allow_receipt.wait(5):
                raise AssertionError("test did not release remote launch receipt")
            events.append("late_node_spawn")
            return 124, "", "ssh timeout"

        args = argparse.Namespace(
            remote_node="test-node",
            fleet_dir=str(tmp / "fleet"),
            remote_runner=remote_runner,
            remote_tool_smoke="auto",
        )

        def fake_execute(_fleet_dir, _preview, *, runner, **_kwargs):
            runner(["ssh", "node", "goalflight_fleet_launch_detached.py"])
            fleet_dir.mkdir()
            late_status = {
                "schema": fleet_mirror.STATUS_MIRROR_SCHEMA,
                "dispatch_id": dispatch_id,
                "seq": 1,
                "state": "complete",
                "result_text": "late duplicate result",
            }
            meta = {
                "dispatch_id": dispatch_id,
                "node_id": "test-node",
                "queue_launch_token": "remote-spawn-ack-token",
                "remote_status_path": "/home/dev/.goal-flight/attempts/late/status.json",
            }

            class LateAttemptTransport:
                def fetch_remote_status(self, **_kwargs):
                    return fleet_watch.RemoteFetchResult(
                        True, content=json.dumps(late_status)
                    )

            harvested = fleet_watch.ingest_dispatch_mirror(
                fleet_dir, dispatch_id, meta, LateAttemptTransport()
            )
            assert harvested.ok and harvested.action == "ingested", harvested
            events.append("late_harvest")
            return {"launch_unconfirmed": True}

        def publish_completion() -> None:
            completion_started.set()
            D.write_status(status_path, completed)
            with D.goalflight_ledger.StateLock():
                D.goalflight_ledger.write_record(
                    {
                        "schema": D.goalflight_ledger.SCHEMA,
                        "dispatch_id": dispatch_id,
                        "project_root": str(tmp),
                        "transport": "fleet-ssh",
                        "state": "complete",
                        "terminal_state": "complete",
                        "attempt_id": "completed-worker-attempt",
                        "queue_launch_token": "completed-queue-attempt",
                        "status_path": str(status_path),
                        "ended_at": D.goalflight_ledger.utc_now(),
                    }
                )
            events.append("completion")
            completion_done.set()

        def drain() -> None:
            try:
                D._drain_launch_remote_claim(
                    args,
                    entry,
                    dispatch_id=dispatch_id,
                    launch_token="remote-spawn-ack-token",
                    claim=tmp / "claim.json",
                )
            except BaseException as exc:
                failures.append(exc)

        monkeypatch.setattr(D, "_occupancy_argv_from_record", lambda _entry: [])
        monkeypatch.setattr(D, "agent_model_allowlist", lambda _agent: None)
        monkeypatch.setattr(D, "_validate_remote_drain_node", lambda _args: tmp / "fleet")
        monkeypatch.setattr(D, "_mark_queue_claim_launch_started", lambda _args: None)

        def capture_preview(*_args, **kwargs):
            attempt_ids.append(kwargs.get("attempt_id"))
            return object()

        monkeypatch.setattr(fleet_dispatch, "preview_dispatch", capture_preview)
        monkeypatch.setattr(fleet_dispatch, "execute_dispatch", fake_execute)
        drain_thread = threading.Thread(target=drain, daemon=True)
        with _isolated_completion_authority(tmp):
            drain_thread.start()
            assert launch_started.wait(5), "remote launch request did not start"
            completion_thread = threading.Thread(target=publish_completion, daemon=True)
            completion_thread.start()
            assert completion_started.wait(5), "completion publisher did not start"
            completed_before_timeout = completion_done.wait(2.0)
            allow_receipt.set()
            drain_thread.join(5)
            completion_thread.join(5)

        assert not drain_thread.is_alive(), "remote drain did not finish"
        assert not completion_thread.is_alive(), "completion writer did not finish"
        assert not failures, failures
        assert completed_before_timeout, events
        assert attempt_ids == ["remote-spawn-ack-token"], attempt_ids
        assert events == ["completion", "late_node_spawn", "late_harvest"], events
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        assert payload["state"] == "complete", payload
        assert payload["result_text"] == "controller completed output", payload
        assert payload["superseded_duplicate_attempt"][0]["attempt_id"] == (
            "remote-spawn-ack-token"
        ), payload
        assert not fleet_watch.dispatch_status_path(fleet_dir, dispatch_id).exists()
        with _isolated_completion_authority(tmp):
            ledger_record = D.goalflight_ledger.read_record(dispatch_id)
        assert any(
            event.get("type") == "superseded_duplicate_attempt"
            and event.get("attempt_id") == "remote-spawn-ack-token"
            for event in ledger_record.get("events", [])
        ), ledger_record


def main() -> None:
    test_terminal_ended_at_uses_first_journal_commit_and_is_write_once()
    test_prior_ledger_completion_does_not_supersede_deliberate_follow_up()
    test_same_time_ledger_completion_defers_ambiguous_ordering()
    test_same_time_completion_deferral_is_bounded_then_restores_for_launch()
    test_authority_read_failure_never_uses_equality_escape_and_surfaces()
    test_authority_park_visible_on_claim_status_drain_and_unparks()
    test_prior_store_completion_does_not_supersede_deliberate_follow_up()
    test_later_store_completion_still_supersedes_queued_duplicate()
    test_missing_ledger_completion_time_defers_supersession()
    test_missing_entry_creation_time_defers_supersession()
    test_corrupt_self_ledger_json_parks_and_keeps_claim()
    test_corrupt_prior_ledger_json_is_unavailable_not_launchable()
    test_timestamp_unreadable_parks_then_terminalizes()
    test_journal_null_terminal_at_is_not_the_string_none()
    test_poisoned_ended_at_none_string_can_backfill_from_journal()
    test_corrupt_task_store_row_does_not_abort_recover_or_drain()
    test_parked_status_write_failure_is_visible_on_claim()
    test_mark_claim_failed_reports_whether_it_committed()
    test_drain_launches_queued_request_once_and_exits()
    test_deferred_bash_admission_restores_claim_and_retries()
    test_registered_queue_refusal_after_controller_replacement_terminalizes()
    test_controller_refusal_with_unknown_liveness_remains_retryable()
    test_drain_write_error_is_json_error_without_traceback()
    test_acp_drain_replays_preexisting_queue_entry()
    test_deferred_acp_admission_retries_prepared_attempt_with_same_token()
    test_unreadable_adapter_manifest_does_not_terminalize_queued_os_sandbox()
    test_absent_os_sandbox_capability_still_terminalizes_queued_row()
    test_drain_leaves_request_queued_when_capacity_full()
    test_capacity_blocked_drain_claim_is_released_and_entry_stays_queued()
    test_drain_timeout_of_pre_worker_claim_restores_to_queued()
    test_launch_started_capacity_claim_recovers_to_queued()
    test_linked_launch_started_capacity_claim_recovers_to_queued()
    test_unlinked_waiting_capacity_missing_carrier_republishes_queue()
    test_spawn_intent_timeout_does_not_restore_claim()
    test_launch_started_queued_ledger_is_not_restored()
    test_blocked_capacity_missing_carrier_republishes_or_surfaces()
    test_drain_orders_by_priority_then_created_at_fifo()
    test_drain_degrades_unknown_priority_and_retains_bad_json_prescan()
    test_drain_retains_valid_entry_on_stale_prescan_read_error()
    test_stale_claim_without_worker_record_is_recovered()
    test_reconcile_refusal_paths_surface_distinct_recovery_reasons()
    test_failed_claim_tombstone_is_not_recovered()
    test_fresh_token_only_claim_waits_for_stale_window()
    test_stale_claim_launch_token_requires_matching_worker_record()
    test_fresh_live_unlinked_claim_is_not_quarantined()
    test_observed_unlinked_terminal_orphan_is_quarantined()
    test_terminal_record_with_live_worker_identity_is_preserved()
    test_live_unlinked_cleanup_sites_agree_never_to_quarantine()
    test_positive_live_cleanup_reports_exact_pending_reason()
    test_unlinked_no_record_quarantine_freezes_ledger_absence()
    test_stale_claim_result_marker_with_rate_limit_text_completes()
    test_claim_recovery_terminal_marker_normalization_is_moonshot_family()
    test_drain_replay_argv_injects_queue_control_flags()
    test_drain_requires_token_matched_ledger_before_clearing_claim()
    test_legacy_claim_dead_worker_without_token_defers_fail_closed()
    test_token_mismatch_recovery_preserves_live_worker_record()
    test_token_mismatch_recovery_preserves_terminal_worker_record()
    test_worker_dead_tail_rate_limit_reaches_pressure_sensor()
    test_b065_state_flips_to_terminal_so_wait_resolves()
    test_b065_linked_vs_unlinked_action_matrix()
    test_b065_superseded_does_not_demote_task_success()
    test_b065_launch_age_ignores_updated_at_heartbeats()
    test_b065_weak_worker_pid_claim_unlink_then_ledger_terminalizes()
    test_b065_late_complete_wins_over_worker_dead()
    test_b065_live_stdout_lock_skips_reconciliation_promptly()
    test_b065_unlinked_nonterminal_claim_is_preserved()
    test_b065_concurrent_double_restore_second_exhausts()
    test_b065_late_complete_racing_restore_wins()
    test_b065_normal_drain_restore_honors_completed_linked_task()
    test_b065_carrier_mtime_poison_still_orphans()
    test_b065_unlinked_terminal_waits_while_live_carrier_clears()
    test_b065_unlinked_complete_carrier_quarantines_before_authority()
    test_b065_unlinked_pre_spawn_carrier_quarantines_instead_of_restore()
    test_b065_identity_exception_is_indeterminate()
    test_round5_admission_and_mode_decision_tables()
    test_round5_fallback_whole_producer_set_and_no_fcntl_lockfile()
    test_round5_deadline_locks_zero_mutation_and_progress()
    test_round5_missing_row_terminal_result_and_deferred_write()
    test_round5_restore_commit_point_and_crash_retry()
    test_round5_authority_errors_defer_before_restore()
    test_round5_normal_restore_revalidates_fresh_admission()
    test_round5_launch_owned_claim_writers_hold_queue_lock()
    test_round5_tail_substitution_and_frozen_lock_order()
    test_indeterminate_completed_claim_drain_keeps_terminal_status()
    test_drain_clears_final_claim_when_ledger_queue_token_is_missing()
    test_drain_never_launches_entry_with_terminal_complete_status()
    test_parked_status_write_cannot_overwrite_concurrent_completion()
    test_restore_status_write_cannot_overwrite_concurrent_completion()
    test_restore_defers_status_mirror_when_ledger_is_held_and_status_lock_is_busy()
    test_drain_rechecks_terminal_status_after_claim()
    test_drain_rechecks_terminal_status_immediately_before_spawn()
    test_launched_child_refuses_completion_published_during_sidecar_env()
    test_terminal_complete_blocks_child_waiting_and_starting_status_writes()
    test_launch_admission_marker_is_cleared_after_spawn_scope()
    test_remote_drain_rechecks_terminal_status_after_preview()
    test_remote_drain_refuses_completion_published_during_claim_stamp()
    test_remote_timeout_does_not_hold_status_lock_and_late_harvest_keeps_complete()
    print("OK: dispatch queue tests pass")


if __name__ == "__main__":
    main()


def test_acp_reexec_probe_names_an_indeterminate_failure_but_stays_silent_on_absence() -> None:
    """The re-exec probe must distinguish "SDK absent" from "probe broke".

    Both used to be swallowed by a bare `except BaseException: return`, so an
    OSError from a half-broken import rendered as "no re-exec needed" -- the
    error-swallowing-lookup shape, sitting on the launch path every controller
    on this machine dispatches through. Absence is a real answer and stays
    silent by design; anything else means the probe could not find out, and an
    operator must be told rather than left to infer it from behaviour.
    """
    import builtins

    sys.path.insert(0, str(ROOT / "scripts"))
    import goalflight_dispatch as dispatch_mod

    argv = ["goalflight_dispatch.py", "--shape", "acp", "--agent", "claude-acp"]
    real_import = builtins.__import__
    targets = ("goalflight_acp_run", "goalflight_acp_client")

    def _raise(exc: BaseException):
        def _hook(name, *a, **k):
            if name in targets:
                raise exc
            return real_import(name, *a, **k)
        return _hook

    # Indeterminate probe failure -> proceed, but SAY SO.
    err = io.StringIO()
    builtins.__import__ = _raise(OSError("simulated import probe failure"))
    try:
        with contextlib.redirect_stderr(err):
            dispatch_mod._ensure_acp_sdk_interpreter(argv)
    finally:
        builtins.__import__ = real_import
    noisy = err.getvalue()
    assert "could not complete" in noisy, noisy
    assert "OSError" in noisy, noisy

    # Genuine absence -> silent, deliberately.
    err2 = io.StringIO()
    builtins.__import__ = _raise(ImportError("no module named goalflight_acp_run"))
    try:
        with contextlib.redirect_stderr(err2):
            dispatch_mod._ensure_acp_sdk_interpreter(argv)
    finally:
        builtins.__import__ = real_import
    assert err2.getvalue().strip() == "", err2.getvalue()
