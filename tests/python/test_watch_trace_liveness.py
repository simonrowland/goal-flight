#!/usr/bin/env python3
from __future__ import annotations

import contextlib
import gzip
import importlib.util
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import goalflight_journal as journal  # noqa: E402
import goalflight_ledger as ledger  # noqa: E402
import goalflight_dispatch as dispatch  # noqa: E402

SPEC = importlib.util.spec_from_file_location("goalflight_watch", ROOT / "scripts" / "goalflight_watch.py")
assert SPEC and SPEC.loader
watch = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(watch)
STATUS_SPEC = importlib.util.spec_from_file_location(
    "goalflight_status", ROOT / "scripts" / "goalflight_status.py"
)
assert STATUS_SPEC and STATUS_SPEC.loader
status = importlib.util.module_from_spec(STATUS_SPEC)
STATUS_SPEC.loader.exec_module(status)


class Result:
    def __init__(self, stdout: str = ""):
        self.stdout = stdout
        self.returncode = 0


def _runner(stdout: str, calls: list[list[str]]):
    def run(argv, **_kwargs):
        calls.append(argv)
        return Result(stdout)

    return run


def _wait_for(predicate, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


def _dead_pid() -> int:
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait(timeout=2)
    return process.pid


def _isolated_env(root: Path) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "GOALFLIGHT_STATE_DIR": str(root / "state"),
            "GOALFLIGHT_DISPATCH_DIR": str(root / "state" / "dispatch"),
            "GOALFLIGHT_TASK_STORE_DIR": str(root / "task-store"),
            "GOALFLIGHT_JOURNAL_DIR": str(root / "journal"),
            "GOALFLIGHT_MESSAGES_DIR": str(root / "messages"),
            "GOALFLIGHT_WAKE_LEDGER": str(root / "wake-ledger.jsonl"),
            "GOALFLIGHT_WAKE_LEDGER_DIR": str(root / "wake-ledger"),
            "GOAL_FLIGHT_PIDFILE_DIR": str(root / "pids"),
            "GOALFLIGHT_CAPACITY_CONF": "/dev/null",
            # Without this the watcher's shutdown publishes into the INSTALLED
            # shared console history under ~/.goal-flight/ (measured 46,908,698
            # bytes), which it must lock, parse and fully re-serialize. That
            # regularly exceeds the two-second cleanup wait at the end of these
            # tests, and it lets a test mutate deployment state.
            "GOALFLIGHT_FLEET_CONSOLE_OUTPUT_DIR": str(root / "fleet-console"),
            "GOALFLIGHT_TEST_MODE": "1",
        }
    )
    return env


def _record_running_attempt(
    root: Path,
    env: dict[str, str],
    dispatch_id: str,
    worker_pid: int,
) -> None:
    owner_label = "watch-trace-test-controller"
    env["GOALFLIGHT_CONTROLLER_LABEL"] = owner_label
    env["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = ""
    # b-650-ownerless-attempts.md: terminal lifecycle fixtures must retain their dispatch-time owner.
    with _parent_isolation(env):
        authority = journal.Journal.create(root)
        owner = authority.claim_or_renew_lease(
            owner_label, principal={"principal_id": owner_label}
        )
        assert owner.committed and owner.value is not None, owner
        env["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owner.value.nonce
        prepared = authority.prepare_attempt(
            dispatch_id,
            owner_controller_label=owner_label,
            owner_session_nonce=owner.value.nonce,
        )
        assert prepared.committed and prepared.value is not None, prepared
        started = authority.start_attempt(
            prepared.value.attempt_id,
            prepared.value.launch_token,
        )
        assert started.committed, started
        claimed = ledger.claim_attempt_running(root, dispatch_id, worker_pid)
    assert claimed.lifecycle_state == journal.ATTEMPT_RUNNING, claimed


@contextlib.contextmanager
def _parent_isolation(env: dict[str, str]):
    keys = [key for key in env if key.startswith("GOALFLIGHT_") or key == "GOAL_FLIGHT_PIDFILE_DIR"]
    previous = {key: os.environ.get(key) for key in keys}
    os.environ.update({key: env[key] for key in keys})
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _journal_row(root: Path, env: dict[str, str], dispatch_id: str) -> dict:
    with _parent_isolation(env):
        rows = journal.Journal(root).read_all(
            "SELECT lifecycle_state, terminal_state, terminal_outcome_json "
            "FROM dispatch_attempts "
            "WHERE dispatch_id = ?",
            (dispatch_id,),
        )
    assert len(rows) == 1, rows
    return rows[0]


def _assert_committed_muse_failure(
    root: Path, env: dict[str, str], dispatch_id: str, proposed_state: str
) -> dict:
    row = _journal_row(root, env, dispatch_id)
    assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
    assert row["terminal_state"] == "error", row
    observation = json.loads(row["terminal_outcome_json"])
    assert observation["state"] == "failed", observation
    assert observation["outcome"]["reason"].startswith("muse_policy_violation:"), observation
    assert observation["muse_policy_override"]["proposed_outcome"]["state"] == proposed_state
    return observation


def _muse_tail(
    dispatch_id: str,
    model: str,
    *,
    completed: bool = True,
    marker: str = "COMPLETE",
) -> str:
    session_id = "00000000-0000-4000-8000-000000000001"
    events = [
        {
            "schema_version": 1,
            "id": "usage-event",
            "stream": {"kind": "session", "id": session_id},
            "sequence": 1,
            "record_type": "event",
            "payload_type": "run.usage",
            "payload": {"models": [{"model": model}]},
        }
    ]
    if completed:
        events.append(
            {
                "schema_version": 1,
                "id": "terminal-event",
                "stream": {"kind": "session", "id": session_id},
                "sequence": 2,
                "record_type": "event",
                "payload_type": "run.terminal.completed",
                "payload": {
                    "terminal": "completed",
                    "text": f"Done.\n!{marker}: {dispatch_id} — done",
                },
            }
        )
    return "\n".join(json.dumps(event) for event in events) + "\n"


def _watcher(
    root: Path,
    *,
    worker_pid: int,
    trace: Path,
    controller_pid: int | None = None,
    long_running_secs: float = 3600,
    review_secs: float = 7200,
    dispatch_id: str = "trace-watch",
    detached: bool = False,
    env: dict[str, str] | None = None,
    worker_identity: dict | None = None,
    agent: str = "unknown",
    tail_content: str = "",
    task_ids: list[str] | None = None,
    max_idle_secs: float = 0.4,
) -> tuple[subprocess.Popen, Path, Path]:
    tail = root / "worker.tail"
    status_path = root / "status.json"
    tail.write_text(tail_content, encoding="utf-8")
    status_path.write_text(json.dumps({"trace_path": str(trace)}), encoding="utf-8")
    env = env or _isolated_env(root)
    argv = [
        sys.executable,
        str(ROOT / "scripts" / "goalflight_watch.py"),
        "--pid",
        str(worker_pid),
        "--tail",
        str(tail),
        "--status-json",
        str(status_path),
        "--poll-secs",
        "0.05",
        "--max-idle-secs",
        str(max_idle_secs),
        "--trace-long-running-secs",
        str(long_running_secs),
        "--trace-review-secs",
        str(review_secs),
        "--agent",
        agent,
    ]
    argv.extend(["--dispatch-id", dispatch_id])
    if task_ids:
        argv.extend(["--task-ids", ",".join(task_ids)])
    if controller_pid is not None:
        argv.extend(
            [
                "--controller-session-id",
                "dead-controller-session",
                "--controller-pid",
                str(controller_pid),
            ]
        )
    if detached:
        argv.append("--detached")
    if worker_identity is not None:
        argv.extend(["--worker-identity-json", json.dumps(worker_identity)])
    process = subprocess.Popen(
        argv,
        cwd=root,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    return process, status_path, tail


def _payload(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_pinned_dispatch_home_resolves_by_construction() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        trace = root / "state" / "dispatch-homes" / "d-1" / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n")
        calls: list[list[str]] = []
        channel = watch.TraceLiveness(
            dispatch_id="d-1",
            worker_pid=10,
            effective_account="seat-a",
            state_dir=root / "state",
            home=root / "home",
            started_mono=0,
            lsof_runner=_runner("", calls),
        )
        sample = channel.sample(now_epoch=trace.stat().st_mtime, now_mono=1, idle_threshold=30)
        assert sample["trace_path"] == str(trace.resolve())
        assert sample["trace_mtime"] == trace.stat().st_mtime
        assert sample["trace_active"] is True
        assert calls == []


def test_lsof_fallback_searches_process_tree_and_caches() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp) / "home"
        trace = home / ".kimi-code" / "sessions" / "child.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n")
        ps_calls: list[list[str]] = []
        lsof_calls: list[list[str]] = []
        channel = watch.TraceLiveness(
            dispatch_id="d-2",
            worker_pid=10,
            state_dir=Path(tmp) / "state",
            home=home,
            started_mono=0,
            ps_runner=_runner("10 1\n11 10\n12 11\n", ps_calls),
            lsof_runner=_runner(f"p12\nn{trace}\n", lsof_calls),
        )
        assert channel.sample(now_epoch=trace.stat().st_mtime, now_mono=1, idle_threshold=30)["trace_active"]
        assert lsof_calls[0][-1] == "10,11,12"
        channel.sample(now_epoch=trace.stat().st_mtime, now_mono=2, idle_threshold=30)
        assert len(lsof_calls) == 1
        assert len(ps_calls) == 1


def test_resolution_retries_then_gives_up() -> None:
    calls: list[list[str]] = []
    with tempfile.TemporaryDirectory() as tmp:
        channel = watch.TraceLiveness(
            dispatch_id="d-3",
            worker_pid=10,
            state_dir=Path(tmp) / "state",
            home=Path(tmp) / "home",
            started_mono=0,
            retry_secs=5,
            ps_runner=_runner("", []),
            lsof_runner=_runner("", calls),
        )
        assert channel.sample(now_epoch=1, now_mono=1, idle_threshold=30) == {}
        assert channel.sample(now_epoch=2, now_mono=2, idle_threshold=30) == {}
        assert channel.sample(now_epoch=7, now_mono=7, idle_threshold=30) == {}
        # The first attempt is at t=1 and the second at t=7 after the
        # exponential retry schedule. The post-horizon backoff intentionally
        # keeps a late trace discoverable instead of creating a cutoff hole.
        assert len(calls) == 2


def test_resolution_backoff_bounds_quiet_poll_process_spawns() -> None:
    ps_calls: list[list[str]] = []
    lsof_calls: list[list[str]] = []
    with tempfile.TemporaryDirectory() as tmp:
        channel = watch.TraceLiveness(
            dispatch_id="d-backoff",
            worker_pid=10,
            effective_account="seat-a",
            state_dir=Path(tmp) / "state",
            home=Path(tmp) / "home",
            started_mono=0,
            retry_secs=300,
            ps_runner=_runner("10 1\n", ps_calls),
            lsof_runner=_runner("", lsof_calls),
        )
        for tick in range(0, 20, 2):
            assert channel.sample(now_epoch=tick, now_mono=tick, idle_threshold=30) == {}

    # Attempts occur at 0, 2, 6, and 14 seconds (2s, 4s, 8s backoff), not
    # once per 2s poll. Each attempt has one ps and one lsof probe.
    assert len(ps_calls) == 4
    assert len(lsof_calls) == 4


def test_lsof_timeout_degrades_to_absent_channel() -> None:
    def timeout(_argv, **_kwargs):
        raise subprocess.TimeoutExpired("lsof", 1)

    with tempfile.TemporaryDirectory() as tmp:
        channel = watch.TraceLiveness(
            dispatch_id="d-timeout",
            worker_pid=10,
            state_dir=Path(tmp) / "state",
            home=Path(tmp) / "home",
            started_mono=0,
            ps_runner=_runner("", []),
            lsof_runner=timeout,
        )
        assert channel.sample(now_epoch=1, now_mono=1, idle_threshold=30) == {}


def test_unknown_root_is_never_adopted() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        unknown = Path(tmp) / "other-worker.jsonl"
        unknown.write_text("{}\n")
        channel = watch.TraceLiveness(
            dispatch_id="d-4",
            worker_pid=10,
            state_dir=Path(tmp) / "state",
            home=Path(tmp) / "home",
            started_mono=0,
            ps_runner=_runner("", []),
            lsof_runner=_runner(f"p10\nn{unknown}\n", []),
        )
        assert channel.sample(now_epoch=1, now_mono=1, idle_threshold=30) == {}


def test_pinned_dispatch_id_cannot_escape_known_root() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        escaped = root / "state" / "escaped" / "sessions" / "other.jsonl"
        escaped.parent.mkdir(parents=True)
        escaped.write_text("{}\n")
        channel = watch.TraceLiveness(
            dispatch_id="../escaped",
            worker_pid=10,
            effective_account="seat-a",
            state_dir=root / "state",
            home=root / "home",
            started_mono=0,
            ps_runner=_runner("", []),
            lsof_runner=_runner("", []),
        )
        assert channel.sample(now_epoch=1, now_mono=1, idle_threshold=30) == {}


def test_trace_veto_extends_idle_deadline() -> None:
    assert watch._trace_vetoes_idle(trace_active=True)
    assert not watch._trace_vetoes_idle(trace_active=False)


def test_growing_trace_caps_escalate_without_killing_and_notify() -> None:
    assert watch._trace_attention_state(
        trace_active=True,
        runtime_secs=12,
        long_running_secs=10,
        review_secs=20,
    ) == "long_running"
    assert watch._trace_attention_state(
        trace_active=True,
        runtime_secs=21,
        long_running_secs=10,
        review_secs=20,
    ) == "long_running_review"
    posted = []
    seen: set[str] = set()
    watch.post_trace_attention(
        "d-5",
        "long_running",
        seen,
        post_func=lambda **kwargs: posted.append(kwargs),
    )
    watch.post_trace_attention(
        "d-5",
        "long_running",
        seen,
        post_func=lambda **kwargs: posted.append(kwargs),
    )
    assert len(posted) == 1
    assert posted[0]["msg_type"] == "monitor"
    assert "remains live" in posted[0]["payload"]["text"]


def test_trace_stopping_resumes_normal_idle_classification() -> None:
    assert watch._trace_attention_state(
        trace_active=False,
        runtime_secs=100,
        long_running_secs=10,
        review_secs=20,
    ) is None
    verdict = watch.classify_liveness(
        True,
        0.0,
        31.0,
        watch.LivenessThresholds(idle_timeout_s=30.0, cpu_epsilon_pct=0.1),
        live_descendants=0,
        tree_probe=watch.TREE_PROBE_MEASURED,
    )
    assert verdict == "wedged"


def test_status_surfaces_quiet_console_active_trace() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        sidecar = Path(tmp) / "status.json"
        sidecar.write_text(
            '{"trace_path":"/known/session.jsonl","trace_mtime":10.0,'
            '"trace_active":true,"liveness_state":"running_via_trace",'
            '"state":"long_running"}\n'
        )
        row = status._decorate_trace_status({"status_path": str(sidecar)})
        assert row["trace_active"] is True
        assert row["trace_mtime"] == 10.0
        assert row["trace_attention_state"] == "long_running"
        assert status._signal(row) == "quiet console, active trace; long_running"


def test_watcher_status_snapshot_carries_ledger_effective_account() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "seatprobe"
        runs = root / "state" / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "dispatch_id": dispatch_id,
                    "effective_account": "seat-a",
                }
            ),
            encoding="utf-8",
        )
        trace = (
            root
            / "state"
            / "dispatch-homes"
            / dispatch_id
            / "sessions"
            / "turn.jsonl"
        )
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        process, status_path, _tail = _watcher(
            root,
            worker_pid=_dead_pid(),
            trace=trace,
            dispatch_id=dispatch_id,
        )
        try:
            assert _wait_for(
                lambda: status_path.exists()
                and _payload(status_path).get("effective_account") == "seat-a"
            ), _payload(status_path)
            assert (
                watch._status_snapshot(_payload(status_path))["effective_account"]
                == "seat-a"
            )
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=2)


def test_status_snapshot_retains_worker_checkout_and_prelaunch_discriminator() -> None:
    payload = {
        "worker_cwd": "/tmp/worker-tree",
        "worktree_path": "/tmp/worktree-seat",
        "worktree_seat": "seat-a",
        "prelaunch_failure": True,
    }

    snapshot = watch._status_snapshot(payload)

    assert snapshot["worker_cwd"] == payload["worker_cwd"]
    assert snapshot["worktree_path"] == payload["worktree_path"]
    assert snapshot["worktree_seat"] == payload["worktree_seat"]
    assert snapshot["prelaunch_failure"] is True


def test_channel_absent_keeps_verdict_identical() -> None:
    baseline = watch.classify_liveness(
        True,
        0.0,
        31.0,
        watch.LivenessThresholds(idle_timeout_s=30.0, cpu_epsilon_pct=0.1),
        live_descendants=0,
        tree_probe=watch.TREE_PROBE_MEASURED,
    )
    absent = watch.classify_liveness(
        True,
        0.0,
        31.0,
        watch.LivenessThresholds(idle_timeout_s=30.0, cpu_epsilon_pct=0.1),
        live_descendants=0,
        tree_probe=watch.TREE_PROBE_MEASURED,
    )
    assert baseline == absent == "wedged"


def test_status_channel_absent_is_byte_for_byte_equivalent() -> None:
    row = {"dispatch_id": "absent", "status_path": "/definitely/missing/status.json"}
    assert status._decorate_trace_status(row) == row


def test_dead_pid_fresh_trace_reverifies_then_stale_trace_terminalizes() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = _isolated_env(root)
        dispatch_id = "trace-watch"
        worker_pid = _dead_pid()
        _record_running_attempt(root, env, dispatch_id, worker_pid)
        trace = root / "state" / "dispatch-homes" / "dead-worker" / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker_pid,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
        )
        try:
            assert _wait_for(
                lambda: status_path.exists()
                and _payload(status_path).get("reason")
                == "pid_resolved_dead_active_trace_reverify"
            ), _payload(status_path)
            assert process.poll() is None
            assert _payload(status_path)["state"] not in {
                "complete", "failed", "blocked", "worker_dead", "orphaned", "idle_timeout"
            }

            stale = time.time() - 2
            os.utime(trace, (stale, stale))
            assert process.wait(timeout=3) == 1
            assert _payload(status_path)["state"] == "worker_dead"
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=2)


def test_dead_pid_stale_trace_reaches_worker_dead_terminal_branch() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = _isolated_env(root)
        dispatch_id = "trace-watch"
        worker_pid = _dead_pid()
        _record_running_attempt(root, env, dispatch_id, worker_pid)
        trace = root / "state" / "dispatch-homes" / "stale-worker" / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        stale = time.time() - 2
        os.utime(trace, (stale, stale))
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker_pid,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
        )
        assert process.wait(timeout=3) == 1
        assert _payload(status_path)["state"] == "worker_dead"


def test_muse_contributor_usage_publishes_failed_terminal() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "muse-contributor-failure"
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        stale = time.time() - 2
        os.utime(trace, (stale, stale))
        env = _isolated_env(root)
        worker_pid = _dead_pid()
        _record_running_attempt(root, env, dispatch_id, worker_pid)
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker_pid,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
            agent="muse",
            tail_content=_muse_tail(
                dispatch_id, "muse-spark-1.3-contributor"
            ),
        )
        out, err = process.communicate(timeout=5)

        assert process.returncode == 1, (process.returncode, out, err)
        payload = _payload(status_path)
        assert payload["state"] == "failed", payload
        assert payload["reason"].startswith("muse_policy_violation:"), payload
        row = _journal_row(root, env, dispatch_id)
        assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
        assert row["terminal_state"] == "error", row
        assert "muse_policy_violation:" in row["terminal_outcome_json"], row
        observation = _assert_committed_muse_failure(
            root, env, dispatch_id, "complete"
        )
        assert observation["muse_policy_override"]["failure"]["muse_policy_violation"] == {
            "models": ["muse-spark-1.3-contributor"]
        }


def test_muse_ember_watcher_commits_complete_terminal() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "muse-ember-complete"
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        os.utime(trace, (time.time() - 2, time.time() - 2))
        env = _isolated_env(root)
        worker_pid = _dead_pid()
        _record_running_attempt(root, env, dispatch_id, worker_pid)
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker_pid,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
            agent="muse",
            tail_content=_muse_tail(dispatch_id, "muse-ember-1.0"),
        )
        out, err = process.communicate(timeout=5)
        assert process.returncode == 0, (process.returncode, out, err)
        assert _payload(status_path)["state"] == "complete"
        row = _journal_row(root, env, dispatch_id)
        assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
        assert row["terminal_state"] == "complete", row
        observation = json.loads(row["terminal_outcome_json"])
        assert observation["state"] == "complete", observation
        assert "muse_policy_override" not in observation


def test_muse_failed_terminal_cannot_be_committed_complete(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path
    env = _isolated_env(root)
    dispatch_id = "muse-terminal-failed"
    _record_running_attempt(root, env, dispatch_id, _dead_pid())
    tail = root / "muse-terminal-failed.tail"
    failed_event = {
        "schema_version": 1,
        "id": "failed-terminal",
        "stream": {
            "kind": "session",
            "id": "00000000-0000-4000-8000-000000000001",
        },
        "sequence": 1,
        "record_type": "event",
        "payload_type": "run.terminal.failed",
        "payload": {"terminal": "failed", "text": "provider execution failed"},
    }
    tail.write_text(json.dumps(failed_event) + "\n", encoding="utf-8")
    record = {
        "dispatch_id": dispatch_id,
        "agent": "muse",
        "project_root": str(root),
        "stdout_path": str(tail),
    }
    with _parent_isolation(env):
        committed = ledger.commit_terminal_authority(
            record,
            state="complete",
            reason="marker:COMPLETE:unexpected",
            worker_still_alive=False,
        )
    assert committed.committed and committed.value is not None, committed
    row = _journal_row(root, env, dispatch_id)
    assert row["terminal_state"] == "error", row
    observation = json.loads(row["terminal_outcome_json"])
    assert observation["state"] == "failed", observation
    assert observation["outcome"]["reason"] == (
        "muse_terminal_failed: provider execution failed"
    )
    assert observation["muse_policy_override"]["proposed_outcome"]["state"] == "complete"


def test_muse_live_blocked_signal_cleanup_commits_policy_failure() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "muse-blocked-contributor"
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        os.utime(trace, (time.time() - 2, time.time() - 2))
        env = _isolated_env(root)
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            cwd=root,
            env=env,
            start_new_session=True,
        )
        worker_identity = ledger.process_identity(worker.pid)
        assert worker_identity is not None
        _record_running_attempt(root, env, dispatch_id, worker.pid)
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker.pid,
            worker_identity=worker_identity,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
            agent="muse",
            tail_content=_muse_tail(
                dispatch_id,
                "muse-spark-1.3-contributor",
                marker="BLOCKED",
            ),
            max_idle_secs=30,
        )
        try:
            assert _wait_for(
                lambda: isinstance(_payload(status_path).get("attention_marker"), dict)
                and _payload(status_path)["attention_marker"].get("kind") == "BLOCKED"
            ), _payload(status_path)
            process.send_signal(signal.SIGTERM)
            out, err = process.communicate(timeout=5)
            assert process.returncode == 128 + signal.SIGTERM, (process.returncode, out, err)
            assert _payload(status_path)["state"] == "failed"
            _assert_committed_muse_failure(
                root, env, dispatch_id, "watcher_stopped"
            )
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=2)
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=2)

def test_muse_task_breadcrumb_error_cannot_replace_policy_failure() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "muse-breadcrumb-contributor"
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        os.utime(trace, (time.time() - 2, time.time() - 2))
        env = _isolated_env(root)
        broken_store_root = root / "task-store-is-a-file"
        broken_store_root.write_text("not a directory", encoding="utf-8")
        env["GOALFLIGHT_TASK_STORE_DIR"] = str(broken_store_root)
        worker_pid = _dead_pid()
        _record_running_attempt(root, env, dispatch_id, worker_pid)
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker_pid,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
            agent="muse",
            task_ids=["t-482"],
            tail_content=_muse_tail(
                dispatch_id, "muse-spark-1.3-contributor"
            ),
        )
        out, err = process.communicate(timeout=5)
        assert process.returncode == 1, (process.returncode, out, err)
        payload = _payload(status_path)
        assert payload["state"] == "failed", (payload, out, err)
        _assert_committed_muse_failure(
            root, env, dispatch_id, "blocked_task_breadcrumb"
        )


def test_muse_ledger_dead_reconcile_commits_policy_failure(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path
    env = _isolated_env(root)
    dispatch_id = "muse-ledger-dead-reconcile"
    worker_pid = _dead_pid()
    _record_running_attempt(root, env, dispatch_id, worker_pid)
    tail = root / "ledger-dead-reconcile.tail"
    tail.write_text(
        _muse_tail(dispatch_id, "muse-spark-1.3-contributor"), encoding="utf-8"
    )
    record = {
        "dispatch_id": dispatch_id,
        "agent": "muse",
        "state": "running",
        "project_root": str(root),
        "transport": "dispatch",
        "hostname": socket.gethostname(),
        "stdout_path": str(tail),
        "worker_pid": worker_pid,
        "worker_identity": {"pid": worker_pid, "start_token": "test-dead-worker"},
        "updated_at": ledger.utc_now(),
    }
    with _parent_isolation(env):
        ledger.write_record(record)
    monkeypatch.setattr(ledger, "eligible_proven_exited_record", lambda *_a, **_k: True)
    monkeypatch.setattr(ledger, "_reread_same_worker_instance", lambda current: current)

    with _parent_isolation(env):
        result = ledger.reconcile_terminal_outbox(
            root, stale_s=0, messages_dir=root / "messages"
        )

    assert result["committed"] == 1, result
    _assert_committed_muse_failure(root, env, dispatch_id, "worker_dead")


def test_muse_expired_launch_sidecar_commits_policy_failure(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path
    env = _isolated_env(root)
    dispatch_id = "muse-expired-sidecar"
    with _parent_isolation(env):
        authority = journal.Journal.create(root)
        prepared = authority.prepare_attempt(
            dispatch_id,
            start_deadline_at="2000-01-01T00:00:00+00:00",
        )
    assert prepared.committed and prepared.value is not None, prepared
    tail = root / "expired-sidecar.tail"
    tail.write_text(
        _muse_tail(dispatch_id, "muse-spark-1.3-contributor"), encoding="utf-8"
    )
    status_path = root / "expired-sidecar.status.json"
    status_path.write_text(
        json.dumps(
            {
                "dispatch_id": dispatch_id,
                "agent": "muse",
                "state": "complete",
                "terminal_marker": {"kind": "COMPLETE", "dispatch_id": dispatch_id},
                "worker_alive": False,
                "tail_path": str(tail),
            }
        ),
        encoding="utf-8",
    )
    record = {
        "dispatch_id": dispatch_id,
        "agent": "muse",
        "state": "starting",
        "project_root": str(root),
        "transport": "dispatch",
        "hostname": socket.gethostname(),
        "stdout_path": str(tail),
        "status_path": str(status_path),
        "attempt_id": prepared.value.attempt_id,
        "launch_token": prepared.value.launch_token,
        "launch_epoch": prepared.value.launch_epoch,
    }
    with _parent_isolation(env):
        ledger.write_record(record)
    monkeypatch.setattr(
        ledger,
        "worker_identity_liveness",
        lambda _record: ("dead", "expired launch has no worker"),
    )

    with _parent_isolation(env):
        result = ledger.reconcile_terminal_outbox(
            root, stale_s=0, messages_dir=root / "messages"
        )

    assert result["committed"] == 1, result
    _assert_committed_muse_failure(root, env, dispatch_id, "complete")


@pytest.mark.parametrize("broken", ["truncated", "corrupt"])
def test_muse_unreadable_compressed_policy_tail_defers_terminal(
    tmp_path: Path, broken: str
) -> None:
    root = tmp_path
    env = _isolated_env(root)
    dispatch_id = f"muse-{broken}-gzip"
    worker_pid = _dead_pid()
    _record_running_attempt(root, env, dispatch_id, worker_pid)
    compressed = gzip.compress(
        _muse_tail(dispatch_id, "muse-ember-1.0").encode("utf-8")
    )
    if broken == "truncated":
        contents = compressed[:-5]
    else:
        contents = compressed[:10] + b"\xff" * (len(compressed) - 18) + compressed[-8:]
    tail = root / f"{broken}.tail.gz"
    tail.write_bytes(contents)
    with _parent_isolation(env):
        result = ledger.commit_terminal_authority(
            {
                "dispatch_id": dispatch_id,
                "agent": "muse",
                "project_root": str(root),
                "stdout_path": str(tail),
            },
            state="complete",
            reason="marker:COMPLETE:reconciliation",
            worker_still_alive=False,
        )
    assert result.committed is False, result
    assert result.disposition is journal.WriteDisposition.RETRYABLE, result
    assert "muse_policy_evidence_unknown:" in result.reason
    row = _journal_row(root, env, dispatch_id)
    assert row["lifecycle_state"] == journal.ATTEMPT_RUNNING, row
    assert row["terminal_state"] is None, row


def test_muse_dispatcher_recovery_commits_policy_failure(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path
    env = _isolated_env(root)
    dispatch_id = "muse-dispatcher-recovery"
    _record_running_attempt(root, env, dispatch_id, _dead_pid())
    tail = root / "dispatcher-recovery.tail"
    tail.write_text(
        _muse_tail(dispatch_id, "muse-spark-1.3-contributor"), encoding="utf-8"
    )
    entry = {
        "dispatch_id": dispatch_id,
        "agent": "muse",
        "project_root": str(root),
        "queue_launch_token": "launch-token",
        "queue_worker_pid": _dead_pid(),
        "request": {
            "agent": "muse",
            "cwd": str(root),
            "tail": str(tail),
            "status_json": str(root / "status.json"),
        },
    }
    txn = SimpleNamespace(
        ledger_locked=True,
        task_store_locked=False,
        entry=entry,
    )
    monkeypatch.setattr(dispatch, "_is_task_linked", lambda *_a, **_k: False)
    monkeypatch.setattr(
        dispatch, "_reconcile_transaction_still_valid", lambda *_a, **_k: True
    )
    monkeypatch.setattr(
        dispatch, "_entry_completion_authority", lambda *_a, **_k: None
    )

    with _parent_isolation(env):
        result = dispatch.commit_reconciled_terminal(
            txn,
            entry,
            {"state": "complete", "reason": "marker:COMPLETE:final_reconciliation"},
        )

    assert result.committed is True, result
    _assert_committed_muse_failure(root, env, dispatch_id, "complete")


def test_muse_status_recovery_commits_contributor_failure(tmp_path, monkeypatch) -> None:
    root = Path(tmp_path)
    env = _isolated_env(root)
    dispatch_id = "muse-status-recovery"
    _record_running_attempt(root, env, dispatch_id, _dead_pid())
    tail = root / "muse-status.tail"
    tail.write_text(
        _muse_tail(dispatch_id, "muse-spark-1.3-contributor"), encoding="utf-8"
    )
    prompt = root / "prompt.md"
    prompt.write_text("Do the requested work.\n", encoding="utf-8")
    monkeypatch.setattr(status, "_tail_mtime_plausible", lambda _tail, _record: (True, 100.0))
    monkeypatch.setattr(
        status,
        "_output_tail_reconcile_gate",
        lambda _record, *, tail_mtime: (True, "worker_not_live:dead"),
    )
    record = {
        "agent": "muse",
        "dispatch_id": dispatch_id,
        "project_root": str(root),
        "classification": "worker_dead",
        "state": "worker_dead",
        "terminal_state": "worker_dead",
        "reason": "worker_dead_no_terminal_marker",
        "stdout_path": str(tail),
        "prompt_path": str(prompt),
    }

    with _parent_isolation(env):
        recovered = status._reconcile_output_tail_record(record)

    assert recovered["state"] == "failed", recovered
    assert recovered["terminal_state"] == "error", recovered
    assert recovered["reason"].startswith("muse_policy_violation:"), recovered
    row = _journal_row(root, env, dispatch_id)
    assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
    assert row["terminal_state"] == "error", row
    assert "muse_policy_violation:" in row["terminal_outcome_json"], row
    _assert_committed_muse_failure(root, env, dispatch_id, "complete")

    ember_id = "muse-status-ember"
    ember_root = root / "ember-project"
    ember_root.mkdir()
    ember_env = _isolated_env(ember_root)
    _record_running_attempt(ember_root, ember_env, ember_id, _dead_pid())
    ember_tail = ember_root / "muse-ember-status.tail"
    ember_tail.write_text(
        _muse_tail(ember_id, "muse-ember-1.0"), encoding="utf-8"
    )
    ember_record = {
        **record,
        "dispatch_id": ember_id,
        "project_root": str(ember_root),
        "stdout_path": str(ember_tail),
    }
    with _parent_isolation(ember_env):
        completed = status._reconcile_output_tail_record(ember_record)
    assert completed["state"] == completed["terminal_state"] == "complete", completed
    ember_row = _journal_row(ember_root, ember_env, ember_id)
    assert ember_row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, ember_row
    assert ember_row["terminal_state"] == "complete", ember_row


def test_muse_signal_cleanup_commits_contributor_failure() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = _isolated_env(root)
        dispatch_id = "muse-signal-cleanup"
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        stale = time.time() - 2
        os.utime(trace, (stale, stale))
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            cwd=root,
            env=env,
            start_new_session=True,
        )
        worker_identity = ledger.process_identity(worker.pid)
        assert worker_identity is not None
        _record_running_attempt(root, env, dispatch_id, worker.pid)
        process, status_path, _tail = _watcher(
            root,
            worker_pid=worker.pid,
            worker_identity=worker_identity,
            trace=trace,
            dispatch_id=dispatch_id,
            env=env,
            agent="muse",
            tail_content=_muse_tail(
                dispatch_id, "muse-spark-1.3-contributor", completed=False
            ),
            max_idle_secs=30,
        )
        try:
            assert _wait_for(
                lambda: status_path.exists()
                and _payload(status_path).get("state") == "running"
            ), _payload(status_path)
            process.send_signal(signal.SIGTERM)
            out, err = process.communicate(timeout=5)
            payload = _payload(status_path)
            assert payload["state"] == "failed", (payload, out, err)
            assert payload["reason"].startswith("muse_policy_violation:"), payload
            row = _journal_row(root, env, dispatch_id)
            assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
            assert row["terminal_state"] == "error", row
            assert "muse_policy_violation:" in row["terminal_outcome_json"], row
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=2)
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=2)


@contextlib.contextmanager
def _dead_controller_case(
    dispatch_id: str,
    *,
    worker_gone: bool = False,
    worker_sleep_s: int = 30,
):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        stale = time.time() - 2
        os.utime(trace, (stale, stale))
        env = _isolated_env(root)
        worker = subprocess.Popen(
            [sys.executable, "-c", f"import time; time.sleep({worker_sleep_s})"],
            cwd=root,
            env=env,
            start_new_session=True,
        )
        worker_identity = ledger.process_identity(worker.pid)
        assert worker_identity is not None
        _record_running_attempt(root, env, dispatch_id, worker.pid)
        if worker_gone:
            os.killpg(worker.pid, signal.SIGTERM)
            worker.wait(timeout=3)
        process, status_path, tail = _watcher(
            root,
            worker_pid=worker.pid,
            worker_identity=worker_identity,
            trace=trace,
            controller_pid=_dead_pid(),
            dispatch_id=dispatch_id,
            env=env,
        )
        try:
            yield root, env, process, status_path, tail
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=2)
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=2)


def _assert_live_controller_loss_is_nonterminal(
    root: Path,
    env: dict[str, str],
    dispatch_id: str,
    process: subprocess.Popen,
    status_path: Path,
) -> None:
    assert _wait_for(
        lambda: status_path.exists()
        and _payload(status_path).get("reason") == "controller_dead_worker_alive"
    ), _payload(status_path)
    payload = _payload(status_path)
    assert payload.get("trace_active") is False, payload
    assert payload.get("controller_alive") is False, payload
    assert payload.get("worker_alive") is True, payload
    assert payload.get("state") not in {
        "complete", "failed", "blocked", "worker_dead", "orphaned", "idle_timeout"
    }, payload
    assert process.poll() is None, "live worker was terminalized with its controller"
    row = _journal_row(root, env, dispatch_id)
    assert row["lifecycle_state"] == journal.ATTEMPT_RUNNING, row
    assert row["terminal_state"] is None, row


def test_final_response_recovery_waits_for_worker_exit_with_live_trace() -> None:
    dispatch_id = "dead-controller-rendered-attention"
    with _dead_controller_case(dispatch_id) as case:
        root, env, process, status_path, tail = case
        _assert_live_controller_loss_is_nonterminal(
            root, env, dispatch_id, process, status_path
        )
        tail.write_text(
            "tokens used\n500\n"
            f"!BLOCKED: {dispatch_id} — earlier issue resolved\n"
            "Continuing the requested work.\n",
            encoding="utf-8",
        )
        trace = root / "state" / "dispatch-homes" / dispatch_id / "sessions" / "turn.jsonl"
        def refresh_trace() -> bool:
            with trace.open("a", encoding="utf-8") as handle:
                handle.write("{}\n")
            return bool(_payload(status_path).get("trace_active"))

        assert _wait_for(refresh_trace), _payload(status_path)
        payload = _payload(status_path)
        assert payload.get("worker_alive") is True, payload
        assert payload.get("state") != "blocked", payload
        assert process.poll() is None, payload
        assert _journal_row(root, env, dispatch_id)["terminal_state"] is None

        os.killpg(payload["worker_pid"], signal.SIGTERM)
        os.waitpid(payload["worker_pid"], 0)
        assert process.wait(timeout=3) == 4
        assert _payload(status_path)["terminal_marker"]["kind"] == "BLOCKED"


def test_dead_controller_live_final_blocked_stays_provisional_until_worker_exit() -> None:
    dispatch_id = "dead-controller-live-final-blocked"
    with _dead_controller_case(dispatch_id) as case:
        root, env, process, status_path, tail = case
        _assert_live_controller_loss_is_nonterminal(
            root, env, dispatch_id, process, status_path
        )
        trace = (
            root
            / "state"
            / "dispatch-homes"
            / dispatch_id
            / "sessions"
            / "turn.jsonl"
        )
        def refresh_trace() -> bool:
            with trace.open("a", encoding="utf-8") as handle:
                handle.write("{}\n")
            return bool(_payload(status_path).get("trace_active"))

        assert _wait_for(refresh_trace), _payload(status_path)
        tail.write_text(
            f"BLOCKED: {dispatch_id} — needs controller\n",
            encoding="utf-8",
        )
        assert _wait_for(
            lambda: (
                _payload(status_path).get("state") == "watcher_stopped"
                and _payload(status_path).get("terminal_pending_state") == "blocked"
            )
        ), _payload(status_path)
        provisional = _payload(status_path)
        assert provisional.get("controller_alive") is False, provisional
        assert provisional.get("worker_alive") is True, provisional
        assert provisional.get("terminal_marker") is None, provisional
        assert process.poll() is None, provisional
        row = _journal_row(root, env, dispatch_id)
        assert row["lifecycle_state"] == journal.ATTEMPT_RUNNING, row
        assert row["terminal_state"] is None, row

        os.killpg(provisional["worker_pid"], signal.SIGTERM)
        os.waitpid(provisional["worker_pid"], 0)
        assert process.wait(timeout=3) == 4
        terminal = _payload(status_path)
        assert terminal.get("state") == "blocked", terminal
        assert terminal.get("terminal_marker", {}).get("kind") == "BLOCKED", terminal
        row = _journal_row(root, env, dispatch_id)
        assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
        assert row["terminal_state"] == "blocked", row


def test_dead_controller_live_worker_with_stale_trace_stays_nonterminal() -> None:
    dispatch_id = "dead-controller-live-worker-stale-trace"
    with _dead_controller_case(dispatch_id) as case:
        root, env, process, status_path, tail = case
        _assert_live_controller_loss_is_nonterminal(
            root, env, dispatch_id, process, status_path
        )
        tail.write_text(f"COMPLETE: {dispatch_id} — test finished\n", encoding="utf-8")
        assert process.wait(timeout=3) == 0


def test_dead_controller_quiet_live_worker_survives_beyond_incident_gap() -> None:
    dispatch_id = "dead-controller-quiet-live-worker"
    with _dead_controller_case(dispatch_id, worker_sleep_s=40) as case:
        root, env, process, status_path, tail = case
        _assert_live_controller_loss_is_nonterminal(
            root, env, dispatch_id, process, status_path
        )
        # Fourteen seconds exceeds the measured healthy maximum (13s) by 1s.
        # Less would miss the incident; doubling to 28s adds suite latency
        # without testing a different predicate because PID identity has no age limit.
        time.sleep(14)
        _assert_live_controller_loss_is_nonterminal(
            root, env, dispatch_id, process, status_path
        )
        tail.write_text(f"COMPLETE: {dispatch_id} — test finished\n", encoding="utf-8")
        assert process.wait(timeout=3) == 0


def test_dead_controller_and_gone_worker_records_controller_dead() -> None:
    dispatch_id = "dead-controller-gone-worker"
    with _dead_controller_case(dispatch_id, worker_gone=True) as case:
        root, env, process, status_path, _tail = case
        out, err = process.communicate(timeout=5)
        assert process.returncode == 3, (process.returncode, out, err)
        payload = _payload(status_path)
        assert payload.get("state") == "orphaned", payload
        assert payload.get("reason") == "controller_dead", payload
        assert payload.get("controller_alive") is False, payload
        assert payload.get("worker_alive") is False, payload
        row = _journal_row(root, env, dispatch_id)
        assert row["lifecycle_state"] == journal.ATTEMPT_TERMINAL, row
        assert row["terminal_state"] == "controller_dead", row


def test_live_growing_trace_survives_caps_and_dead_controller_branch() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        trace = root / "state" / "dispatch-homes" / "live-worker" / "sessions" / "turn.jsonl"
        trace.parent.mkdir(parents=True)
        trace.write_text("{}\n", encoding="utf-8")
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            start_new_session=True,
        )
        env = _isolated_env(root)
        dispatch_id = "trace-watch"
        _record_running_attempt(root, env, dispatch_id, worker.pid)
        process, status_path, tail = _watcher(
            root,
            worker_pid=worker.pid,
            trace=trace,
            controller_pid=_dead_pid(),
            dispatch_id=dispatch_id,
            env=env,
            long_running_secs=0.01,
            review_secs=0.2,
        )
        try:
            def append_trace() -> str | None:
                with trace.open("a", encoding="utf-8") as handle:
                    handle.write("{}\n")
                return _payload(status_path).get("state") if status_path.exists() else None

            assert _wait_for(
                lambda: append_trace() in {"long_running", "long_running_review"}
            ), _payload(status_path)
            assert process.poll() is None
            for _ in range(6):
                append_trace()
                time.sleep(0.05)
            assert _wait_for(
                lambda: append_trace() == "long_running_review"
            ), _payload(status_path)
            payload = _payload(status_path)
            assert payload["state"] not in {
                "complete", "failed", "blocked", "worker_dead", "orphaned", "idle_timeout"
            }
            assert payload["worker_alive"] is True
            assert process.poll() is None
            tail.write_text("COMPLETE: trace-watch — test finished\n", encoding="utf-8")
            assert process.wait(timeout=3) == 0
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=2)
            if worker.poll() is None:
                os.killpg(worker.pid, signal.SIGTERM)
                worker.wait(timeout=2)


if __name__ == "__main__":
    for name, value in sorted(globals().items()):
        if name.startswith("test_") and callable(value):
            value()
    print("OK: watch trace liveness")
