"""Drain recovery contracts for terminal and abandoned remote leases."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import time

import goalflight_remote_ci as ci
import goalflight_remote_ci_node as node


def _run(tmp_path: Path, *, result: dict | None = None, draining: bool = False,
         run_id: str = "a" * 32):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / run_id
    admission.mkdir(parents=True, exist_ok=True)
    run.mkdir(parents=True)
    (admission / "queue.lock").touch()
    (run / "command.lock").touch()
    (run / "holder.lock").touch()
    (run / "command-started").touch()
    (run / "command.json").write_text("{}", encoding="utf-8")
    (run / "stdout").touch()
    (run / "stderr").touch()

    now = time.time()
    lease = {
        "lease_id": run.name,
        "lease_token": "test-token",
        "box": "studio-3",
        "repo": "goal-flight",
        "state": "draining" if draining else "running",
        "ticket": 1,
        "token_index": 0,
        "command_started": True,
        "phase": "finalization" if draining else "execution",
        "launch_method": "process-group",
        "workload_pid": "4242",
        "first_workload_pid": "4242",
        "workload_start": [10, 20],
        "process_group_id": 4242,
        "members": [{"pid": 4242, "start": [10, 20]}],
        "heartbeat_at": now - 3600 if not draining else now - 60,
        "deadline_epoch": now - 10,
        "phase_deadline_epoch": now - 10,
    }
    node.write_json(run / "lease.json", lease)
    node.write_json(run / "owner.json", {
        "owner_host": "laptop",
        "owner_pid": 903,
        "owner_identity": "laptop:903",
    })
    node.write_json(run / "wrapper-identity.json", {
        "pid": 4242,
        "start": [10, 20],
        "process_group_id": 4242,
    })
    if result is not None:
        node.write_json(run / "result.json", result)
        node.write_json(run / "exit.json", {"pid": 4242, "returncode": 1})
        lease["pending_result"] = result
        node.write_json(run / "lease.json", lease)
    return managed, run


def _census(monkeypatch, tmp_path: Path, managed: Path, run: Path, *,
            runs: list[Path] | None = None, patch_identity_gone: bool = True):
    runs = runs or [run]

    class RemoteNode:
        box = SimpleNamespace(expected_hostname="studio-3.example")
        calls: list[str] = []

        def with_pinned_host(self, address):
            assert address == "192.0.2.44"
            return self

        def call(self, operation, **kwargs):
            self.calls.append(operation)
            if operation == "health":
                return {
                    "load": {"hostname": "studio-3.example"},
                    "peer_address": "192.0.2.44",
                }
            if operation == "list":
                return [dict(node.record(item), run_directory=str(item)) for item in runs]
            if operation == "status":
                return node.dispatch({
                    "operation": "status",
                    "managed_root": str(managed),
                    "box": "studio-3",
                    "p_cores": 4,
                    "token_pool_size": 1,
                    "run_dir": kwargs["run_dir"],
                    "lease_token": kwargs["lease_token"],
                })
            raise AssertionError(f"unexpected operation: {operation}")

    remote_node = RemoteNode()

    class RemoteRunner:
        nodes = {"studio-3": remote_node}

        def __init__(self, _config):
            pass

        @staticmethod
        def _normalize_hostname(hostname):
            return hostname.removesuffix(".local").casefold()

    monkeypatch.setattr(ci, "RemoteRunner", RemoteRunner)
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci, "_daemon_record", lambda _config: {})
    if patch_identity_gone:
        monkeypatch.setattr(node, "_workload_identity_is_gone", lambda *_a, **_k: True)
    monkeypatch.setattr(node, "cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda _paths, **_kwargs: [])
    monkeypatch.setattr(
        node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    config = SimpleNamespace(
        queue_dir=tmp_path / "queue",
        result_dir=tmp_path / "results",
        state_dir=tmp_path / "state",
        pid_file=None,
        poll_seconds=0.01,
        repo="goal-flight",
    )
    config.queue_dir.mkdir(exist_ok=True)
    report = ci.in_flight_report(config)
    return report, remote_node.calls


def test_stale_dead_workload_without_result_becomes_terminal_and_unblocks_drain(
        tmp_path, monkeypatch):
    managed, run = _run(tmp_path)

    report, calls = _census(monkeypatch, tmp_path, managed, run)

    assert calls == ["health", "list", "status"]
    assert not (run / "result.json").exists()
    lease = node.read_json(run / "lease.json")
    assert lease["state"] == "draining"
    assert abs(lease["workload_lost_since"] - time.time()) < 5
    assert report["count"] == 1

    observed_at = lease["workload_lost_since"]
    assert node.reap_workload_lost(
        managed, now=observed_at + node.WORKLOAD_LOST_RESULT_GRACE_SECONDS,
    ) == [(1, "workload-lost-result")]
    result = node.read_json(run / "result.json")
    assert result["status"] == "workload-lost"
    assert result["error"] == "remote workload exited without publishing a result"

    report, calls = _census(monkeypatch, tmp_path, managed, run)
    assert calls == ["health", "list", "status"]
    assert report["count"] == 0
    lease = node.read_json(run / "lease.json")
    assert lease["state"] == "draining"
    harvested_at = lease["workload_lost_harvested_at"]
    result_at = node.read_json(run / "result.json")["workload_lost_at"]
    assert node.reap_workload_lost(
        managed,
        now=max(harvested_at, result_at) + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
    ) == [(1, "workload-lost-released")]
    assert node.read_json(run / "lease.json")["state"] == "released"


def test_draining_result_and_exit_are_finalized_and_unblock_drain(
        tmp_path, monkeypatch):
    result = {
        "status": "died",
        "returncode": 1,
        "exit_known": True,
        "timed_out": False,
    }
    managed, run = _run(tmp_path, result=result, draining=True)

    report, calls = _census(monkeypatch, tmp_path, managed, run)

    assert calls == ["health", "list", "status"]
    assert node.read_json(run / "lease.json")["state"] == "released"
    saved_result = node.read_json(run / "result.json")
    assert {key: saved_result.get(key) for key in result} == result
    assert node.read_json(run / "exit.json")["returncode"] == 1
    assert report["count"] == 0


def test_status_probe_targets_ghost_after_global_reap_limit(
        tmp_path, monkeypatch):
    managed, target = _run(tmp_path, run_id="f" * 32)
    earlier_runs = []
    holder_locks = []
    for run_id in ("1", "2", "3", "4"):
        _other_managed, run = _run(tmp_path, run_id=run_id * 32)
        lease = node.read_json(run / "lease.json")
        lease["heartbeat_at"] = time.time()
        node.write_json(run / "lease.json", lease)
        holder = node.try_lock(run / "holder.lock")
        assert holder is not None
        holder_locks.append(holder)
        earlier_runs.append(run)

    lease = node.read_json(target / "lease.json")
    lease.update(
        state="draining", phase="execution", ticket=5,
        workload_lost_since=time.time() - node.WORKLOAD_LOST_RESULT_GRACE_SECONDS - 1,
    )
    node.write_json(target / "lease.json", lease)
    try:
        report, calls = _census(
            monkeypatch, tmp_path, managed, target,
            runs=[*earlier_runs, target],
        )
        assert calls == ["health", "list", "status"]
        result = node.read_json(target / "result.json")
        assert result["status"] == "workload-lost"
        assert node.read_json(target / "lease.json")["state"] == "draining"
        assert report["count"] == 4

        harvested_at = node.read_json(target / "lease.json")["workload_lost_harvested_at"]
        assert node.reap_workload_lost(
            managed,
            now=harvested_at + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
        ) == [(5, "workload-lost-released")]
        assert node.read_json(target / "lease.json")["state"] == "released"
    finally:
        for holder in holder_locks:
            holder.close()


def test_live_holder_with_stale_heartbeat_stays_held_during_drain_probe(
        tmp_path, monkeypatch):
    managed, run = _run(tmp_path)
    process = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    holder = node.try_lock(run / "holder.lock")
    assert holder is not None
    try:
        started = node._start_time(process.pid)
        assert started is not None
        lease = node.read_json(run / "lease.json")
        lease.update(
            workload_pid=str(process.pid), first_workload_pid=str(process.pid),
            workload_start=list(started), process_group_id=process.pid,
            members=[{"pid": process.pid, "start": list(started)}],
        )
        node.write_json(run / "lease.json", lease)
        node.write_json(run / "wrapper-identity.json", {
            "pid": process.pid,
            "start": list(started),
            "process_group_id": process.pid,
        })
        assert node._workload_identity_is_gone(run, lease) is False

        report, calls = _census(
            monkeypatch, tmp_path, managed, run, patch_identity_gone=False,
        )

        assert calls == ["health", "list", "status"]
        assert report["count"] == 1
        assert node.read_json(run / "lease.json")["state"] == "running"
        assert not (run / "result.json").exists()
    finally:
        holder.close()
        process.terminate()
        process.wait(timeout=5)


def test_workload_lost_grace_restarts_after_alive_observation(tmp_path, monkeypatch):
    managed, run = _run(tmp_path)
    workload_gone = {"value": True}
    monkeypatch.setattr(
        node, "_workload_identity_is_gone",
        lambda *_args, **_kwargs: workload_gone["value"],
    )
    monkeypatch.setattr(
        node, "_workload_identity_is_alive",
        lambda *_args, **_kwargs: not workload_gone["value"],
    )
    monkeypatch.setattr(node, "cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda _paths, **_kwargs: [])

    assert node.reap_workload_lost(managed, now=1000) == [
        (1, "workload-lost-grace"),
    ]
    assert node.read_json(run / "lease.json")["workload_lost_since"] == 1000

    workload_gone["value"] = False
    assert node.reap_workload_lost(managed, now=1061) == []
    assert "workload_lost_since" not in node.read_json(run / "lease.json")

    workload_gone["value"] = True
    assert node.reap_workload_lost(managed, now=1062) == [
        (1, "workload-lost-grace"),
    ]
    assert node.read_json(run / "lease.json")["workload_lost_since"] == 1062
    assert not (run / "result.json").exists()


def test_finalization_marker_observation_restarts_workload_lost_grace(
        tmp_path, monkeypatch):
    managed, run = _run(tmp_path)
    lease = node.read_json(run / "lease.json")
    lease.update(state="draining", phase="finalization", phase_deadline_epoch=0)
    node.write_json(run / "lease.json", lease)
    marker_censuses = iter([
        [],
        [(4243, (3, 4))],
        [],
    ])
    monkeypatch.setattr(
        node, "_lease_process_members",
        lambda *_args, **_kwargs: next(marker_censuses),
    )
    monkeypatch.setattr(node, "_workload_identity_is_gone", lambda *_a, **_k: True)

    assert node.reap_workload_lost(managed, now=1000) == [
        (1, "workload-lost-grace"),
    ]
    assert node.read_json(run / "lease.json")["workload_lost_since"] == 1000

    assert node.reap_workload_lost(managed, now=1020) == []
    assert "workload_lost_since" not in node.read_json(run / "lease.json")

    assert node.reap_workload_lost(managed, now=1061) == [
        (1, "workload-lost-grace"),
    ]
    assert node.read_json(run / "lease.json")["workload_lost_since"] == 1061
    assert not (run / "result.json").exists()


def test_finalization_marker_observation_clears_lost_timestamp_on_finish(
        tmp_path, monkeypatch):
    managed, run = _run(tmp_path, draining=True)
    lease = node.read_json(run / "lease.json")
    lease["workload_lost_since"] = 1000
    node.write_json(run / "lease.json", lease)
    monkeypatch.setattr(
        node, "_lease_process_members", lambda *_args, **_kwargs: [(4243, (3, 4))],
    )

    outcome = node.finish_dead_workload(
        managed / "admission", run, lease, "reap",
    )

    assert outcome["status"] == "unknown"
    assert "workload_lost_since" not in node.read_json(run / "lease.json")
