#!/usr/bin/env python3
"""Proven-exited watcher_stopped and stale running rows become worker_dead.

A fleet SIGTERM can leave the ledger and the status sidecar on
``watcher_stopped`` after the worker is already gone. Resume and seat
admission both refuse that shape. Finalizing requires the holder identity
probe (pid and start token proven absent or reused), never a missing pid
and never a kill.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(SCRIPTS))

import goalflight_dispatch  # noqa: E402
import goalflight_dispatch_states as states  # noqa: E402
import goalflight_journal as journal  # noqa: E402
import goalflight_ledger as ledger  # noqa: E402
import goalflight_worktree_pool as pool  # noqa: E402


SpawnWorker = Callable[[], "subprocess.Popen[bytes]"]


@pytest.fixture
def spawn_worker() -> Iterator[SpawnWorker]:
    children: list[subprocess.Popen[bytes]] = []

    def _spawn() -> subprocess.Popen[bytes]:
        child = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(600)"],
            start_new_session=True,
        )
        children.append(child)
        return child

    yield _spawn
    for child in children:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=10)


def _project(tmp_path: Path) -> Path:
    project = tmp_path / "project"
    project.mkdir()
    return project


def _identity_of(pid: int) -> dict:
    identity = ledger.process_identity(pid)
    assert identity and identity.get("start_token") and identity.get("pgid"), identity
    return identity


def _wait_group_empty(pgid: int) -> None:
    deadline = time.time() + 5
    while True:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        if time.time() >= deadline:
            raise AssertionError(f"process group {pgid} still has a live member")
        time.sleep(0.02)


def _stop(worker: subprocess.Popen[bytes]) -> None:
    if worker.poll() is None:
        worker.kill()
    worker.wait(timeout=10)
    _wait_group_empty(worker.pid)


def _close(project: Path, **kwargs):
    return ledger.reconcile_terminal_outbox(project, **kwargs)


def _write_case(
    project: Path,
    dispatch_id: str,
    *,
    state: str,
    pid: int | None,
    identity: dict | None,
    hostname: str | None = None,
    transport: str | None = "dispatch",
    started_at: str | None = None,
    updated_at: str | None = None,
    status_state: str | None = None,
    status_updated_at: int | None = None,
    extra_status: dict | None = None,
    lock_holder: str | None = "native",
    bind_engine: bool = True,
) -> tuple[dict, Path]:
    status_path = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"]) / f"{dispatch_id}.status.json"
    status_path.parent.mkdir(parents=True, exist_ok=True)
    status = {
        "schema": "goalflight.status.v1",
        "dispatch_id": dispatch_id,
        "state": status_state or state,
        "worker_alive": True,
        "updated_at": int(time.time()) if status_updated_at is None else status_updated_at,
    }
    if pid is not None:
        status["worker_pid"] = pid
    if identity is not None:
        status["worker_identity"] = identity
        status["expected_worker_identity"] = identity
    if extra_status:
        status.update(extra_status)
    status_path.write_text(json.dumps(status), encoding="utf-8")
    now = ledger.utc_now()
    record = {
        "schema": ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "project_root": str(project),
        "state": state,
        "hostname": socket.gethostname() if hostname is None else hostname,
        "status_path": str(status_path),
        "started_at": started_at or now,
        "updated_at": updated_at or now,
        "controller_label": "owner",
    }
    if lock_holder:
        record["lock_holder"] = lock_holder
    if transport is not None:
        record["transport"] = transport
    if pid is not None:
        record["worker_pid"] = pid
        if bind_engine:
            record["engine_pid"] = pid
    if identity is not None:
        record["worker_identity"] = identity
        pgid = identity.get("pgid")
        if pgid not in (None, ""):
            record["worker_pgid"] = int(pgid)
    ledger.write_record(record)
    return record, status_path


def _row(dispatch_id: str) -> dict:
    return json.loads(ledger.record_path(dispatch_id).read_text(encoding="utf-8"))


def _status(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_watcher_stopped_proven_dead_becomes_resumable(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "watcher-dead"
    _record, status_path = _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        status_updated_at=int(time.time()),
    )
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is False

    result = _close(project)

    assert result["committed"] == 1, result
    row = _row(dispatch_id)
    assert row["state"] == "worker_dead", row
    assert row["terminal_state"] == "worker_dead", row
    assert states.is_terminal_state(row["terminal_state"])
    status = _status(status_path)
    assert status["state"] == "watcher_stopped", status
    assert status.get("terminal_state") != "worker_dead"
    assert status["worker_alive"] is True
    rows = journal.Journal(project).read_all(
        "SELECT lifecycle_state, terminal_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )
    assert len(rows) == 1, rows
    assert rows[0]["lifecycle_state"] in journal.ATTEMPT_FINAL_STATES
    assert states.is_terminal_state(rows[0]["terminal_state"])
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True


def test_reconcile_outbox_finalizes_proven_dead_watcher_stopped(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "reconcile-watcher-dead"
    _record, status_path = _write_case(
        project, dispatch_id, state="watcher_stopped", pid=worker.pid, identity=identity
    )

    reconciled = ledger.reconcile_terminal_outbox(project)

    assert reconciled["committed"] == 1, reconciled
    assert _row(dispatch_id)["state"] == "worker_dead"
    assert _status(status_path)["state"] == "watcher_stopped"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True


def test_live_watcher_stopped_stays_refused(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    dispatch_id = "watcher-live"
    _write_case(
        project, dispatch_id, state="watcher_stopped", pid=worker.pid, identity=identity
    )

    result = _close(project)

    assert result["committed"] == 0, result
    assert worker.poll() is None
    assert _row(dispatch_id)["state"] == "watcher_stopped"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is False


def test_pid_reuse_finalizes_without_killing_the_new_process(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    original = spawn_worker()
    original_identity = _identity_of(original.pid)
    original_pgid = int(original_identity["pgid"])
    _stop(original)
    live = spawn_worker()
    reused = {
        "pid": live.pid,
        "start_token": "not-the-live-generation",
        "pgid": str(original_pgid),
    }
    dispatch_id = "watcher-reused"
    _write_case(
        project, dispatch_id, state="watcher_stopped", pid=live.pid, identity=reused
    )

    result = _close(project)

    assert result["committed"] == 1, result
    assert live.poll() is None
    assert _row(dispatch_id)["state"] == "worker_dead"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True


def test_unknown_liveness_stays_refused(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    no_token = {key: value for key, value in identity.items() if key != "start_token"}
    _write_case(
        project, "no-token", state="watcher_stopped", pid=worker.pid, identity=no_token
    )
    _write_case(
        project, "no-pid", state="watcher_stopped", pid=None, identity=None
    )
    probed = _write_case(
        project, "probe-unknown", state="watcher_stopped", pid=worker.pid, identity=identity
    )[0]
    monkeypatch.setattr(
        ledger.goalflight_compat, "process_identity_matches", lambda _pid, _token: None
    )

    result = _close(project)

    assert result["committed"] == 0, result
    for dispatch_id in ("no-token", "no-pid", "probe-unknown"):
        assert _row(dispatch_id)["state"] == "watcher_stopped", dispatch_id
        assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is False
    assert probed["state"] == "watcher_stopped"


def test_fresh_running_stays_nonterminal_and_stale_running_finalizes(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    fresh = spawn_worker()
    fresh_identity = _identity_of(fresh.pid)
    _stop(fresh)
    stale = spawn_worker()
    stale_identity = _identity_of(stale.pid)
    _stop(stale)
    _write_case(
        project,
        "fresh-running",
        state="running",
        pid=fresh.pid,
        identity=fresh_identity,
        status_updated_at=int(time.time()),
    )
    old = "2020-01-01T00:00:00+00:00"
    _record, stale_status = _write_case(
        project,
        "stale-running",
        state="running",
        pid=stale.pid,
        identity=stale_identity,
        started_at=old,
        updated_at=old,
        status_updated_at=1577836800,
    )
    # write_record stamps updated_at. A row left since the fleet stop keeps
    # the stamp from that write, so put that old stamp back.
    stored = _row("stale-running")
    stored["updated_at"] = old
    stored["started_at"] = old
    ledger.record_path("stale-running").write_text(
        json.dumps(stored, indent=2) + "\n", encoding="utf-8"
    )

    result = _close(project)

    assert result["committed"] == 1, result
    assert _row("fresh-running")["state"] == "running"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited("fresh-running") is False
    assert _row("stale-running")["state"] == "worker_dead"
    assert _status(stale_status)["state"] == "running"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited("stale-running") is True


def test_foreign_or_missing_host_stays_nonterminal(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    _write_case(
        project,
        "other-host",
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        hostname="other-node.example",
    )
    record, _status_path = _write_case(
        project,
        "missing-host",
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
    )
    record.pop("hostname", None)
    ledger.write_record(record)
    _write_case(
        project,
        "fleet-host",
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        transport="fleet-ssh",
    )

    result = _close(project)

    assert result["committed"] == 0, result
    for dispatch_id in ("other-host", "missing-host", "fleet-host"):
        assert _row(dispatch_id)["state"] == "watcher_stopped", dispatch_id
        assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is False


def test_terminal_sidecar_is_not_rewritten_as_worker_dead(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    _record, status_path = _write_case(
        project,
        "sidecar-failed",
        state="running",
        pid=worker.pid,
        identity=identity,
        status_state="failed",
        started_at="2020-01-01T00:00:00+00:00",
        updated_at="2020-01-01T00:00:00+00:00",
        status_updated_at=1577836800,
    )

    result = _close(project)

    row = _row("sidecar-failed")
    status = _status(status_path)
    assert result["committed"] == 1, result
    assert row["state"] == "failed", row
    assert row.get("terminal_state") != "worker_dead"
    assert status["state"] == "failed", status
    assert status.get("terminal_state") != "worker_dead"


def test_exited_ledger_terminal_beats_stale_watcher_stopped_status(tmp_path: Path) -> None:
    project = _project(tmp_path)
    identity = {"pid": 2147483647, "start_token": "exited-test-worker"}
    dispatch_id = "finish-lag"
    _write_case(
        project,
        dispatch_id,
        state="complete",
        pid=identity["pid"],
        identity=identity,
        status_state="watcher_stopped",
        extra_status={"terminal_state": None},
    )
    row = _row(dispatch_id)
    row["terminal_state"] = "worker_dead"
    ledger.write_record(row)

    record, live = pool._holder_record(dispatch_id)

    assert live is False
    assert record["state"] == "complete", record
    assert pool._holder_record_is_terminal(record)
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True


def test_live_or_unknown_status_still_hides_a_terminal_ledger(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    live_id = "ledger-terminal-live"
    _write_case(
        project,
        live_id,
        state="worker_dead",
        pid=worker.pid,
        identity=identity,
        status_state="watcher_stopped",
    )
    row = _row(live_id)
    row["terminal_state"] = "worker_dead"
    ledger.write_record(row)

    record, live = pool._holder_record(live_id)

    assert live is True
    assert record["state"] == "watcher_stopped", record
    assert pool._holder_record_is_terminal(record) is False

    unknown_id = "ledger-terminal-unknown"
    _write_case(
        project,
        unknown_id,
        state="worker_dead",
        pid=worker.pid,
        identity=identity,
        status_state="watcher_stopped",
    )
    unknown_row = _row(unknown_id)
    unknown_row["terminal_state"] = "worker_dead"
    ledger.write_record(unknown_row)
    monkeypatch.setattr(
        pool.goalflight_compat, "process_identity_matches", lambda _pid, _token: None
    )

    unknown_record, unknown_live = pool._holder_record(unknown_id)

    assert unknown_live is None
    assert unknown_record["state"] == "watcher_stopped"
    assert pool._holder_record_is_terminal(unknown_record) is False


def test_local_drain_finalizes_proven_exited_watcher_stopped(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "drain-watcher-dead"
    _write_case(
        project, dispatch_id, state="watcher_stopped", pid=worker.pid, identity=identity
    )
    queue_dir = Path(os.environ["GOALFLIGHT_STATE_DIR"]) / "dispatch-queue"
    queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(goalflight_dispatch, "_release_stale_capacity_for_drain", lambda: None)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_reconcile_abandoned_for_drain",
        lambda _path: {"schema": "abandoned", "mode": "automatic", "closed": 0},
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_recover_claimed_queue_entries",
        lambda *_args, **_kwargs: {"restored": 0, "failed": 0},
    )
    args = type("Args", (), {})()
    args.queue_dir = str(queue_dir)
    args.remote_node = None
    args.claim_stale_s = 300.0
    args.limit = 0

    goalflight_dispatch._reconcile_proven_exited_for_drain(args)

    assert _row(dispatch_id)["state"] == "worker_dead"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _make_repo(root: Path) -> Path:
    repo = root / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "goalflight-test@example.invalid")
    _git(repo, "config", "user.name", "Goal Flight Test")
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "-m", "base")
    return repo


def _rewrite_lock_dead(repo: Path, seat_name: str, dispatch_id: str) -> None:
    lock_path = pool.worktree_seat_lock_path(repo, seat_name)
    payload = json.loads(lock_path.read_text(encoding="utf-8"))
    payload["dispatch_id"] = dispatch_id
    payload["pid"] = 2147483647
    payload["start_token"] = "exited-test-worker"
    lock_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")


def test_finalized_watcher_stopped_releases_seat_and_can_be_reused(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo = _make_repo(tmp_path)
    dispatch_id = "seat-watcher-dead"
    lease = pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    branch = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    head = _git(seat, "rev-parse", "HEAD")
    lease.release()
    _rewrite_lock_dead(repo, seat.name, dispatch_id)

    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    record, status_path = _write_case(
        repo,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
    )
    record.update(
        worker_cwd=str(seat),
        worktree_id=seat.name,
        worktree_path=str(seat),
        worktree_branch=branch,
        worktree_head=head,
    )
    ledger.write_record(record)
    goalflight_dispatch._queue_entry_path(dispatch_id).parent.mkdir(parents=True, exist_ok=True)
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is False

    result = _close(repo)

    assert result["committed"] == 1, result
    assert _status(status_path)["state"] == "watcher_stopped"
    assert goalflight_dispatch._resume_parent_is_terminal_and_exited(dispatch_id) is True
    holder, live = pool._holder_record(dispatch_id)
    assert live is False
    assert pool._holder_record_is_terminal(holder), holder.get("state")

    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = goalflight_dispatch.main(
            ["release-seat", dispatch_id, "--controller-label", "owner", "--json"]
        )
    payload = json.loads(output.getvalue())
    assert code == 0 and payload["status"] == "released", payload

    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    reused = pool.acquire_worktree_seat(repo, "seat-reuse")
    try:
        assert reused.path == seat
    finally:
        reused.release()


def test_dead_wrapper_with_live_group_member_stays_open(tmp_path: Path) -> None:
    project = _project(tmp_path)
    script = (
        "import os, signal, sys, time\n"
        "signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "child = os.fork()\n"
        "if child == 0:\n"
        "    signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "    time.sleep(600)\n"
        "    raise SystemExit(0)\n"
        "sys.stdout.write(f'{child}\\n')\n"
        "sys.stdout.flush()\n"
        "time.sleep(600)\n"
    )
    wrapper = subprocess.Popen(
        [sys.executable, "-c", script],
        start_new_session=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert wrapper.stdout is not None
    child_pid = int(wrapper.stdout.readline())
    try:
        identity = _identity_of(wrapper.pid)
        os.kill(wrapper.pid, signal.SIGTERM)
        wrapper.wait(timeout=10)
        os.kill(child_pid, 0)
        dispatch_id = "wrapper-live-child"
        _write_case(
            project,
            dispatch_id,
            state="watcher_stopped",
            pid=wrapper.pid,
            identity=identity,
            lock_holder="wrapper",
        )

        result = _close(project)

        assert result["committed"] == 0, result
        assert _row(dispatch_id)["state"] == "watcher_stopped"
        os.kill(child_pid, 0)
    finally:
        if wrapper.poll() is None:
            wrapper.kill()
        with contextlib.suppress(ProcessLookupError):
            os.kill(child_pid, signal.SIGKILL)
        with contextlib.suppress(ChildProcessError):
            os.waitpid(child_pid, 0)


def test_relaunch_between_probe_and_write_stays_open(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "relaunch-window"
    _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
    )
    live = spawn_worker()
    live_identity = _identity_of(live.pid)
    real_matches = ledger.goalflight_compat.process_identity_matches
    calls = {"n": 0}

    def first_probe_then_live(pid: int, token: str):
        calls["n"] += 1
        if calls["n"] == 1:
            row = _row(dispatch_id)
            row["worker_pid"] = live.pid
            row["worker_identity"] = live_identity
            row["worker_pgid"] = int(live_identity["pgid"])
            ledger.record_path(dispatch_id).write_text(
                json.dumps(row), encoding="utf-8"
            )
            return False
        return real_matches(pid, token)

    monkeypatch.setattr(
        ledger.goalflight_compat, "process_identity_matches", first_probe_then_live
    )

    result = _close(project)

    assert result["committed"] == 0, result
    assert live.poll() is None
    row = _row(dispatch_id)
    assert row["state"] == "watcher_stopped", row
    assert row["worker_pid"] == live.pid


def test_drifted_hostname_closes_only_with_explicit_alias(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "drifted-host"
    alias = "sample-workstation (2)"
    _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        hostname=alias,
    )

    refused = _close(project)
    assert refused["committed"] == 0, refused
    assert _row(dispatch_id)["state"] == "watcher_stopped"

    closed = _close(project, hostname_aliases=(alias,))
    assert closed["committed"] == 1, closed
    assert _row(dispatch_id)["state"] == "worker_dead"


def test_claim_stale_s_below_floor_keeps_a_young_running_row(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    young = spawn_worker()
    young_identity = _identity_of(young.pid)
    _stop(young)
    old = spawn_worker()
    old_identity = _identity_of(old.pid)
    _stop(old)
    young_at = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=30)).isoformat()
    _record, young_status = _write_case(
        project,
        "young-running",
        state="running",
        pid=young.pid,
        identity=young_identity,
        started_at="2020-01-01T00:00:00+00:00",
        updated_at=young_at,
        status_updated_at=int(time.time()) - 30,
    )
    stored = _row("young-running")
    stored["started_at"] = "2020-01-01T00:00:00+00:00"
    stored["updated_at"] = young_at
    ledger.record_path("young-running").write_text(
        json.dumps(stored), encoding="utf-8"
    )
    _write_case(
        project,
        "old-running",
        state="running",
        pid=old.pid,
        identity=old_identity,
        started_at="2020-01-01T00:00:00+00:00",
        updated_at="2020-01-01T00:00:00+00:00",
        status_updated_at=1577836800,
    )
    stored_old = _row("old-running")
    stored_old["updated_at"] = "2020-01-01T00:00:00+00:00"
    stored_old["started_at"] = "2020-01-01T00:00:00+00:00"
    ledger.record_path("old-running").write_text(
        json.dumps(stored_old), encoding="utf-8"
    )
    queue_dir = Path(os.environ["GOALFLIGHT_STATE_DIR"]) / "dispatch-queue"
    queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(goalflight_dispatch, "_release_stale_capacity_for_drain", lambda: None)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_reconcile_abandoned_for_drain",
        lambda _path: {"schema": "abandoned", "mode": "automatic", "closed": 0},
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_recover_claimed_queue_entries",
        lambda *_args, **_kwargs: {"restored": 0, "failed": 0},
    )
    args = type("Args", (), {})()
    args.queue_dir = str(queue_dir)
    args.remote_node = None
    args.claim_stale_s = 1
    args.limit = 0

    goalflight_dispatch._reconcile_proven_exited_for_drain(args)

    assert _row("young-running")["state"] == "running"
    assert _status(young_status)["state"] == "running"
    assert _row("old-running")["state"] == "worker_dead"


def test_stale_dead_foreign_hostname_is_not_closed(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "foreign-stale-dead"
    _record, status_path = _write_case(
        project,
        dispatch_id,
        state="running",
        pid=worker.pid,
        identity=identity,
        hostname="other-node.example",
        started_at="2020-01-01T00:00:00+00:00",
        updated_at="2020-01-01T00:00:00+00:00",
        status_updated_at=1577836800,
    )
    stored = _row(dispatch_id)
    stored["updated_at"] = "2020-01-01T00:00:00+00:00"
    stored["started_at"] = "2020-01-01T00:00:00+00:00"
    ledger.record_path(dispatch_id).write_text(json.dumps(stored), encoding="utf-8")
    assert ledger.classify(stored) == "stale_dead", ledger.classify(stored)

    result = _close(project)

    assert result["committed"] == 0, result
    assert _row(dispatch_id)["state"] == "running"
    assert _status(status_path)["state"] == "running"


def _watch_capacity(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    import goalflight_capacity

    released: list[str] = []

    def _release(dispatch_id: str, *_args, **_kwargs):
        released.append(str(dispatch_id))

    monkeypatch.setattr(goalflight_capacity, "release_terminal_dispatch", _release)
    return released


def test_relaunch_after_reread_before_projection_stays_open(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "relaunch-after-reread"
    _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
    )
    live = spawn_worker()
    live_identity = _identity_of(live.pid)
    real_reread = ledger._reread_same_worker_instance

    def reread_then_relaunch(record: dict):
        fresh = real_reread(record)
        if isinstance(fresh, dict) and fresh.get("dispatch_id") == dispatch_id:
            row = _row(dispatch_id)
            row["worker_pid"] = live.pid
            row["worker_identity"] = live_identity
            row["worker_pgid"] = int(live_identity["pgid"])
            ledger.record_path(dispatch_id).write_text(
                json.dumps(row), encoding="utf-8"
            )
        return fresh

    monkeypatch.setattr(ledger, "_reread_same_worker_instance", reread_then_relaunch)
    released = _watch_capacity(monkeypatch)

    result = _close(project)

    assert result["committed"] == 0, result
    assert released == []
    assert live.poll() is None
    row = _row(dispatch_id)
    assert row["state"] == "watcher_stopped", row
    assert row["worker_pid"] == live.pid


def _ensure_running(project: Path, dispatch_id: str, pid: int) -> None:
    authority = journal.open_or_create_journal(project)
    prepared = authority.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None, prepared
    ident = prepared.value
    started = authority.start_attempt(
        ident.attempt_id,
        ident.launch_token,
        expected_launch_epoch=ident.launch_epoch,
    )
    assert started.committed and started.value is not None, started
    claimed = ledger.claim_attempt_running(project, dispatch_id, pid)
    assert claimed.lifecycle_state == journal.ATTEMPT_RUNNING


def _running_record_args(
    project: Path,
    dispatch_id: str,
    pid: int,
    *,
    lock_holder: str | None = None,
) -> argparse.Namespace:
    args = argparse.Namespace(
        dispatch_id=dispatch_id,
        prompt_id=None,
        prompt_path=None,
        agent="codex",
        engine="codex",
        shape="bash",
        account="default",
        effective_account=None,
        transport="dispatch",
        project_root=str(project),
        controller_pid=None,
        controller_session_id=None,
        controller_label=None,
        worker_pid=pid,
        acp_session_id=None,
        logical_session_id=dispatch_id,
        lease_id=None,
        stdout_path=None,
        stderr_path=None,
        status_path=None,
        os_sandbox_json=None,
        state="running",
        json=True,
        detached=False,
        queue_launch_token=None,
    )
    if lock_holder:
        args.lock_holder = lock_holder
    return args


def _backdate(dispatch_id: str, status_path: Path) -> None:
    stored = _row(dispatch_id)
    stored["updated_at"] = "2020-01-01T00:00:00+00:00"
    stored["started_at"] = "2020-01-01T00:00:00+00:00"
    ledger.record_path(dispatch_id).write_text(json.dumps(stored), encoding="utf-8")
    status = _status(status_path)
    status["updated_at"] = 1577836800
    status_path.write_text(json.dumps(status), encoding="utf-8")


def test_native_engine_closes_and_labeled_command_stays_open(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    native = spawn_worker()
    native_identity = _identity_of(native.pid)
    _stop(native)
    labeled = spawn_worker()
    labeled_identity = _identity_of(labeled.pid)
    _stop(labeled)
    _write_case(
        project,
        "native-engine",
        state="watcher_stopped",
        pid=native.pid,
        identity=native_identity,
        lock_holder="native",
    )
    _write_case(
        project,
        "labeled-engine",
        state="watcher_stopped",
        pid=labeled.pid,
        identity=labeled_identity,
        lock_holder=None,
        bind_engine=False,
    )
    row = _row("labeled-engine")
    row["agent"] = "moonshot"
    row["engine"] = "moonshot"
    row.pop("lock_holder", None)
    ledger.record_path("labeled-engine").write_text(json.dumps(row), encoding="utf-8")

    result = _close(project)

    assert result["committed"] == 1, result
    assert _row("native-engine")["state"] == "worker_dead"
    assert _row("labeled-engine")["state"] == "watcher_stopped"


def test_local_acp_uses_the_same_exit_proof(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    sandboxed = spawn_worker()
    sandboxed_identity = _identity_of(sandboxed.pid)
    _stop(sandboxed)
    _write_case(
        project,
        "acp-native",
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        transport="acp",
        lock_holder="native",
    )
    _write_case(
        project,
        "acp-sandboxed",
        state="watcher_stopped",
        pid=sandboxed.pid,
        identity=sandboxed_identity,
        transport="acp",
        lock_holder="native",
        bind_engine=False,
    )
    sandboxed_row = _row("acp-sandboxed")
    sandboxed_row["os_sandbox"] = {"enabled": True, "implementation": "sandbox-exec"}
    ledger.record_path("acp-sandboxed").write_text(
        json.dumps(sandboxed_row), encoding="utf-8"
    )

    result = _close(project)

    assert result["committed"] == 1, result
    assert _row("acp-native")["state"] == "worker_dead"
    assert _row("acp-sandboxed")["state"] == "watcher_stopped"


def test_omitted_lock_holder_is_not_inherited(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    dispatch_id = "fresh-marker"
    _record, status_path = _write_case(
        project,
        dispatch_id,
        state="starting",
        pid=worker.pid,
        identity=identity,
        lock_holder="native",
    )
    _ensure_running(project, dispatch_id, worker.pid)
    args = _running_record_args(project, dispatch_id, worker.pid)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = ledger.cmd_record(args)
    assert code == 0, buf.getvalue()
    published = _row(dispatch_id)
    assert published["worker_pid"] == worker.pid
    assert "lock_holder" not in published, published
    assert "engine_pid" not in published, published
    _stop(worker)
    _backdate(dispatch_id, status_path)

    result = _close(project)

    assert result["committed"] == 0, result
    assert _row(dispatch_id)["state"] == "running"


def test_registration_paused_for_close_does_not_publish_running(
    tmp_path: Path, spawn_worker: SpawnWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path)
    dead = spawn_worker()
    identity = _identity_of(dead.pid)
    _stop(dead)
    dispatch_id = "register-over-close"
    _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=dead.pid,
        identity=identity,
        lock_holder="native",
    )
    _ensure_running(project, dispatch_id, dead.pid)
    live = spawn_worker()
    entered = threading.Event()
    release = threading.Event()
    real_canonicalize = ledger.canonicalize_project_root_on_store
    args = _running_record_args(project, dispatch_id, live.pid)
    holder: dict[str, object] = {}

    def _pause_then_canonicalize(root: object) -> str:
        # After the pre-lock RUNNING check and before StateLock. Reconcile
        # during the wait must not block on this thread's call.
        if threading.current_thread() is holder.get("thread"):
            entered.set()
            assert release.wait(timeout=15)
        return real_canonicalize(root)

    monkeypatch.setattr(
        ledger, "canonicalize_project_root_on_store", _pause_then_canonicalize
    )

    def _register() -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            holder["code"] = ledger.cmd_record(args)
        holder["out"] = buf.getvalue()

    thread = threading.Thread(target=_register)
    holder["thread"] = thread
    thread.start()
    try:
        assert entered.wait(timeout=15), holder
        closed = _close(project)
        assert closed["committed"] == 1, closed
        assert _row(dispatch_id)["state"] == "worker_dead"
    finally:
        release.set()
    thread.join(timeout=15)
    assert not thread.is_alive()
    assert holder["code"] == 3, holder
    refusal = json.loads(str(holder["out"]))
    assert refusal["ok"] is False
    assert refusal["disposition"] == "running_registration_refused"
    assert refusal["error"] == "ledger row is terminal"
    assert refusal["retryable"] is False
    row = _row(dispatch_id)
    assert row["state"] == "worker_dead", row
    assert row["worker_pid"] == dead.pid
    assert live.poll() is None


def test_legacy_native_marker_without_engine_pid_stays_open(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "legacy-native"
    _record, status_path = _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
        lock_holder="native",
        bind_engine=False,
    )
    assert "engine_pid" not in _row(dispatch_id)
    assert _row(dispatch_id)["lock_holder"] == "native"

    result = _close(project)

    assert result["committed"] == 0, result
    assert _row(dispatch_id)["state"] == "watcher_stopped"

    _ensure_running(project, dispatch_id, worker.pid)
    args = _running_record_args(project, dispatch_id, worker.pid)
    args.engine_pid = worker.pid
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = ledger.cmd_record(args)
    assert code == 0, buf.getvalue()
    published = _row(dispatch_id)
    assert published["worker_pid"] == worker.pid
    assert "engine_pid" not in published, published
    _backdate(dispatch_id, status_path)

    stamped = _close(project)

    assert stamped["committed"] == 0, stamped
    assert _row(dispatch_id)["state"] == "running"


def test_fresh_engine_pid_closes_exited_group(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    worker = spawn_worker()
    identity = _identity_of(worker.pid)
    _stop(worker)
    dispatch_id = "fresh-engine"
    _write_case(
        project,
        dispatch_id,
        state="watcher_stopped",
        pid=worker.pid,
        identity=identity,
    )
    row = _row(dispatch_id)
    assert row["engine_pid"] == worker.pid == row["worker_pid"]

    result = _close(project)

    assert result["committed"] == 1, result
    closed = _row(dispatch_id)
    assert closed["state"] == "worker_dead", closed
    assert closed["engine_pid"] == worker.pid


def test_later_record_cannot_set_engine_pid_for_a_different_pid(
    tmp_path: Path, spawn_worker: SpawnWorker
) -> None:
    project = _project(tmp_path)
    original = spawn_worker()
    original_identity = _identity_of(original.pid)
    replacement = spawn_worker()
    dispatch_id = "replace-engine"
    _record, status_path = _write_case(
        project,
        dispatch_id,
        state="running",
        pid=original.pid,
        identity=original_identity,
        lock_holder="native",
        bind_engine=False,
    )
    _ensure_running(project, dispatch_id, original.pid)
    args = _running_record_args(project, dispatch_id, replacement.pid)
    args.engine_pid = replacement.pid
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = ledger.cmd_record(args)
    assert code == 0, buf.getvalue()
    published = _row(dispatch_id)
    assert published["worker_pid"] == replacement.pid
    assert "engine_pid" not in published, published
    _stop(original)
    _stop(replacement)
    _backdate(dispatch_id, status_path)

    result = _close(project)

    assert result["committed"] == 0, result
    assert _row(dispatch_id)["state"] == "running"
    assert "engine_pid" not in _row(dispatch_id)


def test_drain_rejects_nonfinite_claim_stale_s() -> None:
    assert goalflight_dispatch._parse_finite_claim_stale("1") == 1.0
    assert goalflight_dispatch._parse_finite_claim_stale("300") == 300.0
    for raw in ("nan", "NaN", "inf", "-inf"):
        with pytest.raises(goalflight_dispatch.argparse.ArgumentTypeError):
            goalflight_dispatch._parse_finite_claim_stale(raw)
        with pytest.raises(SystemExit) as caught:
            goalflight_dispatch._cmd_drain(["--claim-stale-s", raw])
        assert caught.value.code == 2


def test_drain_tick_does_not_run_proven_exited_reconcile(monkeypatch: pytest.MonkeyPatch) -> None:
    """A drain tick must not pay roots x records git calls; reconcile-outbox runs it."""
    calls: list[object] = []
    monkeypatch.setattr(
        goalflight_dispatch, "_reconcile_proven_exited_for_drain", lambda args: calls.append(args)
    )
    queue_dir = Path(os.environ["GOALFLIGHT_STATE_DIR"]) / "dispatch-queue"
    queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(goalflight_dispatch, "_release_stale_capacity_for_drain", lambda: None)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_reconcile_abandoned_for_drain",
        lambda _path: {"schema": "abandoned", "mode": "automatic", "closed": 0},
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_recover_claimed_queue_entries",
        lambda *_args, **_kwargs: {"restored": 0, "failed": 0},
    )
    args = type("Args", (), {})()
    args.queue_dir = str(queue_dir)
    args.remote_node = None
    args.claim_stale_s = 300.0
    args.limit = 0

    goalflight_dispatch._drain_queue_once(args)

    assert calls == []
