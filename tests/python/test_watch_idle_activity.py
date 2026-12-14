#!/usr/bin/env python3
"""Idle watchdog must not kill a worker that is quiet but actually working.

Tail-byte silence became a false idle signal once capture started buffering
until a newline. These tests drive the real watcher against a real process
tree: a child that sleeps without printing, and a worker that writes its
own worktree without narrating. They do not inject a CPU/idle verdict.
"""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("idle activity tests use POSIX process trees")

import contextlib
import json
import os
import signal
import shlex
import shutil
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[2]
WATCH = ROOT / "scripts" / "goalflight_watch.py"
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_compat  # noqa: E402
import goalflight_capacity  # noqa: E402
import goalflight_acp_run  # noqa: E402
import goalflight_ledger  # noqa: E402
import goalflight_watch  # noqa: E402
from goalflight_liveness import (  # noqa: E402
    LivenessThresholds,
    TREE_PROBE_SKIPPED,
    classify_liveness,
)


def _watcher_env(tmp: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["GOALFLIGHT_TEST_MODE"] = "1"
    env.pop("GOALFLIGHT_TEST_PGROUP_CPU_PCT", None)
    for key in (
        "GOALFLIGHT_DISPATCH_ID",
        "GOALFLIGHT_STEER_FILE",
        "GOALFLIGHT_DISPATCH_SCRIPT",
        "GOALFLIGHT_PROMPT_FILE",
    ):
        env.pop(key, None)
    env["GOALFLIGHT_STATE_DIR"] = str(tmp / "state")
    env["GOALFLIGHT_DISPATCH_DIR"] = str(tmp / "dispatch")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOALFLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    return env


def _owned_watcher_env(
    tmp: Path, project_root: Path, dispatch_id: str, worker_pid: int
) -> dict[str, str]:
    env = _watcher_env(tmp)
    project_root.mkdir(parents=True, exist_ok=True)
    owner_label = "watch-idle-test-controller"
    # b-650-ownerless-attempts.md: liveness tests must retain their dispatch-time owner at terminalization.
    with patch.dict(os.environ, env, clear=False):
        authority = goalflight_watch.goalflight_journal.open_or_create_journal(
            project_root
        )
        owner = authority.claim_or_renew_lease(
            owner_label, principal={"principal_id": owner_label}
        )
        assert owner.committed and owner.value is not None, owner
        prepared = authority.prepare_attempt(
            dispatch_id,
            owner_controller_label=owner_label,
            owner_session_nonce=owner.value.nonce,
        )
        assert prepared.committed and prepared.value is not None, prepared
        started = authority.start_attempt(
            prepared.value.attempt_id, prepared.value.launch_token
        )
        assert started.committed, started
        claimed = goalflight_ledger.claim_attempt_running(
            project_root, dispatch_id, worker_pid
        )
        assert claimed.lifecycle_state == goalflight_watch.goalflight_journal.ATTEMPT_RUNNING, claimed
    env["GOALFLIGHT_PROJECT_ROOT"] = str(project_root)
    env["GOALFLIGHT_CONTROLLER_LABEL"] = owner_label
    env["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owner.value.nonce
    return env


def _watcher_cmd(
    *,
    tail: Path,
    status: Path,
    worker_pid: int,
    dispatch_id: str,
    project_root: Path | None = None,
    worker_cwd: Path | None = None,
    poll_secs: str = "0.2",
    max_idle_secs: str = "1",
    liveness_indeterminate_secs: str | None = None,
    stay_after_terminal: bool = False,
    detached: bool = False,
    worker_identity: dict | None = None,
) -> list[str]:
    cmd = [
        sys.executable,
        str(WATCH),
        "--pid",
        str(worker_pid),
        "--tail",
        str(tail),
        "--status-json",
        str(status),
        "--dispatch-id",
        dispatch_id,
        "--poll-secs",
        poll_secs,
        "--max-idle-secs",
        max_idle_secs,
    ]
    if project_root is not None:
        cmd += ["--project-root", str(project_root)]
    if worker_cwd is not None:
        cmd += ["--worker-cwd", str(worker_cwd)]
    if liveness_indeterminate_secs is not None:
        cmd += ["--liveness-indeterminate-secs", liveness_indeterminate_secs]
    if stay_after_terminal:
        cmd.append("--stay-after-terminal")
    if detached:
        cmd.append("--detached")
    if worker_identity is not None:
        cmd += ["--worker-identity-json", json.dumps(worker_identity)]
    return cmd


def _descendant_ps_fail_bindir(tmp: Path) -> Path:
    """PATH prefix whose `ps` fails the descendant walk and proxies the rest.

    The walk is `ps -axo pid=,ppid=,state=`. CPU sampling uses a different
    format (`ps -A -o pgid=,pid=,time=`), so this is a real enumeration
    failure, not a double that returns "no children".
    """
    bindir = tmp / "ps-fail-bin"
    bindir.mkdir()
    real_ps = shutil.which("ps") or "/bin/ps"
    stub = bindir / "ps"
    stub.write_text(
        "#!/bin/sh\n"
        "for arg in \"$@\"; do\n"
        "  case \"$arg\" in\n"
        "    pid=,ppid=*)\n"
        "      echo 'ps: enumeration failed' >&2\n"
        "      exit 1\n"
        "      ;;\n"
        "  esac\n"
        "done\n"
        f"exec {real_ps} \"$@\"\n",
        encoding="utf-8",
    )
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bindir


def _descendant_ps_table_bindir(tmp: Path, table: Path) -> Path:
    """PATH prefix exposing an asserted real parent/child pair to the ps parser."""
    bindir = tmp / "ps-table-bin"
    bindir.mkdir()
    real_ps = shutil.which("ps") or "/bin/ps"
    stub = bindir / "ps"
    stub.write_text(
        "#!/bin/sh\n"
        "for arg in \"$@\"; do\n"
        "  case \"$arg\" in\n"
        "    pid=,ppid=*)\n"
        f"      cat {str(table)!r}\n"
        "      exit $?\n"
        "      ;;\n"
        "  esac\n"
        "done\n"
        f"exec {real_ps} \"$@\"\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return bindir


def test_live_descendant_count_none_when_ps_unavailable() -> None:
    def _runner(*_args, **_kwargs):
        raise OSError("ps missing")

    assert goalflight_watch.live_descendant_count(1, ps_runner=_runner) is None


def test_live_descendant_count_none_when_ps_nonzero() -> None:
    """Failed ps stays unknown even when stdout looks like a process table.

    This must fail if a later zombie-filter simplification treats unparsable
    or failed samples as no-children.
    """
    class _Result:
        stdout = "10 1 S\n11 10 Z\n"
        returncode = 1

    def _runner(*_args, **_kwargs):
        return _Result()

    assert goalflight_watch.live_descendant_count(10, ps_runner=_runner) is None


def test_expensive_probe_reruns_only_after_interval_or_force() -> None:
    calls: list[int] = []

    def probe() -> int:
        calls.append(len(calls))
        return len(calls)

    throttle = goalflight_watch._ThrottledProbe(interval_s=120.0)
    assert throttle.get(1000.0, probe) == (1, True)
    # A 2 s poll loop inside the interval reuses the sample.
    for step in range(1, 60):
        assert throttle.get(1000.0 + 2.0 * step, probe) == (1, False)
    assert throttle.get(1120.0, probe) == (2, True)
    assert throttle.get(1121.0, probe, force=True) == (3, True)
    assert throttle.get(1122.0, probe) == (3, False)
    throttle.reset()
    assert throttle.get(1123.0, probe) == (4, True)
    assert len(calls) == 4


def test_expensive_probe_interval_is_a_quarter_of_its_window_at_most() -> None:
    # A cached sample delays noticing new writes by at most one interval;
    # that must stay small against the window it feeds.
    import goalflight_wedge_watch

    interval_for = goalflight_watch._probe_interval_for
    cap = goalflight_watch.EXPENSIVE_PROBE_INTERVAL_S
    assert interval_for(goalflight_wedge_watch.DEFAULT_PROBATION_S) == cap
    assert interval_for(900.0) == cap
    assert interval_for(1.0) == 0.25
    assert interval_for(0.0) == cap
    assert interval_for(None) == cap


def test_mtime_sample_empty_tree_is_available(tmp_path: Path) -> None:
    root = tmp_path / "empty"
    root.mkdir()
    sample = goalflight_watch.sample_newest_mtime_under(root)
    assert sample.available is True
    assert sample.newest is None


def test_mtime_sample_unavailable_when_walk_raises(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path / "cwd"
    root.mkdir()
    (root / "file.txt").write_text("x\n", encoding="utf-8")

    def _boom(*_args, **_kwargs):
        raise OSError("walk failed")

    monkeypatch.setattr(os, "walk", _boom)
    sample = goalflight_watch.sample_newest_mtime_under(root)
    assert sample.available is False
    assert goalflight_watch.newest_mtime_under(root) is None


def test_mtime_sample_unavailable_when_scandir_fails(tmp_path: Path) -> None:
    root = tmp_path / "cwd"
    root.mkdir()
    (root / "file.txt").write_text("x\n", encoding="utf-8")
    nested = root / "nested"
    nested.mkdir()
    (nested / "inner.txt").write_text("y\n", encoding="utf-8")
    nested.chmod(0)
    try:
        sample = goalflight_watch.sample_newest_mtime_under(root)
        # macOS owner-chmod-000 can still list; if the walk actually
        # finished, this is not the failure path we need.
        if sample.available:
            root.chmod(0)
            sample = goalflight_watch.sample_newest_mtime_under(root)
        assert sample.available is False, sample
    finally:
        nested.chmod(0o700)
        root.chmod(0o700)


def _make_newest_unstatable_file(root: Path) -> Path:
    """Create a newest directory entry whose real ``stat()`` follows nowhere."""
    seed = root / "older.txt"
    seed.write_text("old\n", encoding="utf-8")
    now_ns = time.time_ns()
    os.utime(seed, ns=(now_ns - 10_000_000_000, now_ns - 10_000_000_000))
    broken = root / "newest.txt"
    broken.symlink_to(root / "missing-target")
    os.utime(broken, ns=(now_ns, now_ns), follow_symlinks=False)
    try:
        broken.stat()
    except OSError:
        pass
    else:
        raise AssertionError("precondition failed: dangling newest file stat succeeded")
    assert broken.lstat().st_mtime_ns > seed.stat().st_mtime_ns
    return broken


def _ps_count_runner(stdout: str, returncode: int = 0):
    class _Result:
        def __init__(self) -> None:
            self.stdout = stdout
            self.returncode = returncode

    def _runner(*_args, **_kwargs):
        return _Result()

    return _runner


def test_live_descendant_count_walks_grandchildren() -> None:
    stdout = "10 1 S\n11 10 S\n12 11 S\n13 2 R\n"
    assert goalflight_watch.live_descendant_count(
        10, ps_runner=_ps_count_runner(stdout)
    ) == 2


def test_live_descendant_count_requests_state_in_the_same_sample() -> None:
    seen: dict[str, object] = {}

    class _Result:
        stdout = "10 1 S\n11 10 Z\n"
        returncode = 0

    def _runner(argv, **_kwargs):
        seen["argv"] = argv
        return _Result()

    assert goalflight_watch.live_descendant_count(10, ps_runner=_runner) == 0
    argv = seen["argv"]
    assert isinstance(argv, list)
    assert argv[-1] == goalflight_watch.PS_LIVE_DESCENDANT_FORMAT
    assert "state=" in str(argv[-1])


def test_live_descendant_count_none_when_ps_unparsable() -> None:
    """Garbage stdout must stay unknown, not simplify to zero children."""
    assert (
        goalflight_watch.live_descendant_count(
            10, ps_runner=_ps_count_runner("not-a-process-table\n")
        )
        is None
    )


def test_live_descendant_count_missing_state_is_not_a_zombie() -> None:
    # Absent state token is not evidence of death: count the child as live.
    stdout = "10 1\n11 10\n"
    assert goalflight_watch.live_descendant_count(
        10, ps_runner=_ps_count_runner(stdout)
    ) == 1


def test_live_descendant_count_filters_zombie_rows_at_ps_seam() -> None:
    zombie_only = "10 1 S\n11 10 Z\n12 2 R\n"
    assert goalflight_watch.live_descendant_count(
        10, ps_runner=_ps_count_runner(zombie_only)
    ) == 0
    defunct_token = "10 1 S\n11 10 <defunct>\n"
    assert goalflight_watch.live_descendant_count(
        10, ps_runner=_ps_count_runner(defunct_token)
    ) == 0
    mixed = "10 1 S\n11 10 S\n12 11 Z\n"
    assert goalflight_watch.live_descendant_count(
        10, ps_runner=_ps_count_runner(mixed)
    ) == 1


def _spawn_worker_with_zombie_child() -> tuple[subprocess.Popen, int]:
    """Fork a child that exits without being reaped so it is a real Z."""
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, sys, time\n"
            "child = os.fork()\n"
            "if child == 0:\n"
            "    os._exit(0)\n"
            "print(child, flush=True)\n"
            "time.sleep(60)\n",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    assert worker.stdout is not None
    raw = worker.stdout.readline()
    try:
        zombie_pid = int(raw.strip())
    except ValueError as exc:
        worker.kill()
        worker.wait(timeout=5)
        raise AssertionError(f"zombie fixture did not print a pid: {raw!r}") from exc
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if goalflight_compat.pid_is_zombie(zombie_pid) is True:
            return worker, zombie_pid
        time.sleep(0.05)
    worker.kill()
    worker.wait(timeout=5)
    raise AssertionError(
        f"precondition failed: child {zombie_pid} of worker {worker.pid} "
        "never became a zombie"
    )


def test_zombie_descendant_counts_as_zero_live_work() -> None:
    worker = None
    try:
        worker, zombie_pid = _spawn_worker_with_zombie_child()
        assert goalflight_compat.pid_is_zombie(zombie_pid) is True, zombie_pid
        count = goalflight_watch.live_descendant_count(worker.pid)
        assert count == 0, (
            f"zombie-only tree must count as zero live descendants "
            f"(count={count}, worker={worker.pid}, zombie={zombie_pid})"
        )
    finally:
        if worker is not None and worker.poll() is None:
            worker.kill()
            worker.wait(timeout=5)


def _read_status(path: Path) -> dict:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _rss_ps_bindir(tmp_path: Path) -> Path:
    bindir = tmp_path / "rss-ps-bin"
    bindir.mkdir()
    stub = bindir / "ps"
    stub.write_text(
        "#!/bin/sh\n"
        "if [ \"${GOALFLIGHT_TEST_RSS_PS_FAIL:-}\" = 1 ]; then exit 1; fi\n"
        "while IFS='|' read -r pid rss command; do\n"
        "  [ -n \"$pid\" ] || continue\n"
        "  if kill -0 \"$pid\" 2>/dev/null; then\n"
        "    printf '%s %s %s\\n' \"$pid\" \"$rss\" \"$command\"\n"
        "  fi\n"
        "done <<EOF\n"
        "${GOALFLIGHT_TEST_RSS_ROWS:-}\n"
        "EOF\n",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return bindir


def _spawn_memory_worker(
    tmp_path: Path, *, child_command_arg: str | None = None
) -> tuple[subprocess.Popen, int]:
    child_pid_file = tmp_path / "memory-child.pid"
    child_code = (
        "data = bytearray(64 * 1024 * 1024)\n"
        "for i in range(0, len(data), 4096): data[i] = 1\n"
        "import time; time.sleep(30)\n"
    )
    child_args = [child_command_arg] if child_command_arg else []
    worker_code = (
        "import subprocess, sys, time\n"
        "from pathlib import Path\n"
        f"child = subprocess.Popen([sys.executable, '-c', {child_code!r}, *{child_args!r}])\n"
        f"Path({str(child_pid_file)!r}).write_text(str(child.pid))\n"
        "try:\n"
        "    while child.poll() is None: time.sleep(0.05)\n"
        "    child.wait()\n"
        "    time.sleep(30)\n"
        "finally:\n"
        "    if child.poll() is None:\n"
        "        child.kill(); child.wait()\n"
    )
    worker = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and not child_pid_file.exists():
        time.sleep(0.02)
    assert child_pid_file.is_file(), "memory fixture never spawned its child"
    child_pid = int(child_pid_file.read_text(encoding="utf-8"))
    assert goalflight_compat.pid_alive(child_pid), child_pid
    return worker, child_pid


def _memory_watcher_env(
    tmp_path: Path,
    *,
    rows: str,
    ps_fail: bool = False,
    sample_interval_s: str = "0.1",
    ceiling_mb: int = 16,
) -> dict[str, str]:
    env = _watcher_env(tmp_path)
    env["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = str(ceiling_mb)
    env["GOALFLIGHT_TEST_WORKER_RSS_SAMPLE_INTERVAL_S"] = sample_interval_s
    env["GOALFLIGHT_TEST_RSS_ROWS"] = rows
    if ps_fail:
        env["GOALFLIGHT_TEST_RSS_PS_FAIL"] = "1"
    else:
        env.pop("GOALFLIGHT_TEST_RSS_PS_FAIL", None)
    env["PATH"] = str(_rss_ps_bindir(tmp_path)) + os.pathsep + env.get("PATH", "")
    return env


def _wait_for_status(path: Path, predicate, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    payload: dict = {}
    while time.monotonic() < deadline:
        payload = _read_status(path)
        if predicate(payload):
            return payload
        time.sleep(0.05)
    return payload


def test_signal_during_status_write_is_deferred_until_lock_is_released(
    tmp_path: Path,
) -> None:
    tail = tmp_path / "signal-during-write.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "signal-during-write.status.json"
    watcher_args = _watcher_cmd(
        tail=tail,
        status=status,
        worker_pid=2_000_000_000,
        dispatch_id="signal-during-status-write",
        poll_secs="0.05",
        max_idle_secs="30",
    )[2:]
    driver = (
        "import json, os, signal, sys, threading\n"
        f"sys.path.insert(0, {str(WATCH.parent)!r})\n"
        "import goalflight_watch as watch\n"
        f"sys.argv = ['goalflight_watch.py', *json.loads({json.dumps(json.dumps(watcher_args))})]\n"
        "original_write_status = watch.write_status\n"
        "status_lock = threading.Lock()\n"
        "signal_sent = False\n"
        "def write_status(path, payload):\n"
        "    global signal_sent\n"
        "    with status_lock:\n"
        "        handler = signal.getsignal(signal.SIGTERM)\n"
        "        if not signal_sent and getattr(handler, '__name__', '') == 'handle_signal':\n"
        "            signal_sent = True\n"
        "            os.kill(os.getpid(), signal.SIGTERM)\n"
        "        return original_write_status(path, payload)\n"
        "watch.write_status = write_status\n"
        "raise SystemExit(watch.main())\n"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", driver],
        start_new_session=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_watcher_env(tmp_path),
    )
    try:
        stdout, stderr = process.communicate(timeout=3.0)
        assert process.returncode == 128 + signal.SIGTERM, (stdout, stderr)
        assert status.is_file(), (stdout, stderr)
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=2.0)
    with pytest.raises(ProcessLookupError):
        os.killpg(process.pid, 0)


def _stop_memory_worker(worker: subprocess.Popen, child_pid: int) -> None:
    try:
        os.kill(child_pid, signal.SIGKILL)
    except OSError:
        pass
    if worker.poll() is None:
        worker.kill()
    worker.wait(timeout=5)


def _run_in_process_memory_watch(
    tmp_path: Path,
    monkeypatch,
    *,
    rss_rows: list[dict[str, object]],
    rss_sequence: list[list[dict[str, object]]] | None = None,
    rss_error_sequence: list[str | None] | None = None,
    sample_error: str | None = None,
    terminate_result: dict[str, object] | None = None,
    terminate_result_sequence: list[dict[str, object]] | None = None,
    termination_pids: list[int] | None = None,
    interval_s: str = "0.2",
    prior_status: dict[str, object] | None = None,
) -> tuple[int, dict, int]:
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(2.0)"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    identity = goalflight_ledger.process_identity(worker.pid)
    assert identity and identity.get("start_token"), identity
    tail = tmp_path / "in-process-worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "in-process-worker.status.json"
    if prior_status is not None:
        status.write_text(json.dumps(prior_status), encoding="utf-8")
    env = _watcher_env(tmp_path)
    env["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = "16"
    env["GOALFLIGHT_TEST_WORKER_RSS_SAMPLE_INTERVAL_S"] = interval_s
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    calls = 0
    rss_samples = [list(sample) for sample in (rss_sequence or [rss_rows])]
    rss_errors = list(rss_error_sequence or [None])

    def sample(_worker_pid, **_kwargs):
        nonlocal calls
        sample_index = min(calls, len(rss_samples) - 1)
        calls += 1
        if sample_error is not None:
            return None, sample_error
        error_index = min(sample_index, len(rss_errors) - 1)
        return list(rss_samples[sample_index]), rss_errors[error_index]

    monkeypatch.setattr(goalflight_watch, "sample_process_group_rss", sample)
    if terminate_result_sequence is not None:
        termination_calls = 0

        def terminate(pid: int, *_args, **_kwargs) -> dict[str, object]:
            nonlocal termination_calls
            if termination_pids is not None:
                termination_pids.append(pid)
            index = min(termination_calls, len(terminate_result_sequence) - 1)
            termination_calls += 1
            return dict(terminate_result_sequence[index])

        monkeypatch.setattr(goalflight_watch, "terminate_rss_offender", terminate)
    elif terminate_result is not None:
        monkeypatch.setattr(
            goalflight_watch,
            "terminate_rss_offender",
            lambda *_args, **_kwargs: dict(terminate_result),
        )
    watcher_cmd = _watcher_cmd(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id="in-process-rss",
            poll_secs="0.05",
            max_idle_secs="30",
            worker_identity=identity,
        )
    monkeypatch.setattr(sys, "argv", watcher_cmd[1:])
    try:
        rc = goalflight_watch.main()
        payload = _read_status(status)
    finally:
        if worker.poll() is None:
            worker.kill()
        worker.wait(timeout=5)
    return rc, payload, calls


def test_failed_rss_kill_does_not_latch_and_sampling_continues(tmp_path: Path, monkeypatch) -> None:
    offender = {
        "pid": 99991,
        "rss_kb": 65536,
        "command": "runaway-child",
        "identity": {"pid": 99991, "start_token": "child"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[offender],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_termination_failed",
            "signals": ["SIGTERM", "SIGKILL"],
        },
    )

    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert payload["worker_rss_unresolved_event"]["verdict"] == (
        "descendant_termination_failed"
    ), payload


def test_failed_footprint_sample_warns_and_does_not_kill(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[],
        sample_error="pid 99991: OSError: proc_pid_rusage failed",
    )
    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert payload["worker_rss_probe_error"] == (
        "pid 99991: OSError: proc_pid_rusage failed"
    ), payload
    assert "WATCHER-RSS-PROBE" in capsys.readouterr().out


def test_persisted_failed_rss_kill_remains_retryable(tmp_path: Path, monkeypatch) -> None:
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[
            {
                "pid": 99993,
                "rss_kb": 65536,
                "command": "runaway-child",
                "identity": {"pid": 99993, "start_token": "child"},
            }
        ],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_termination_failed",
            "signals": ["SIGTERM", "SIGKILL"],
        },
        prior_status={
            "state": "running",
            "worker_rss_event": {
                "event": "worker_rss_ceiling",
                "verdict": "descendant_termination_failed",
                "pid": 99993,
            },
        },
    )

    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert payload["worker_rss_unresolved_event"]["verdict"] == (
        "descendant_termination_failed"
    ), payload


def test_successful_rss_events_continue_after_restart_and_count_offenders(
    tmp_path: Path, monkeypatch
) -> None:
    first = {
        "pid": 99980,
        "rss_kb": 65536,
        "command": "first-runaway",
        "identity": {"pid": 99980, "start_token": "first"},
    }
    second = {
        "pid": 99981,
        "rss_kb": 65536,
        "command": "second-runaway",
        "identity": {"pid": 99981, "start_token": "second"},
    }
    third = {
        "pid": 99982,
        "rss_kb": 65536,
        "command": "third-runaway",
        "identity": {"pid": 99982, "start_token": "third"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[second],
        rss_sequence=[[second], [second], [third], [third], []],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM"],
        },
        interval_s="0.05",
        prior_status={
            "state": "running",
            "worker_rss_event_count": 1,
            "worker_rss_event": {
                "event": "worker_rss_ceiling",
                "pid": first["pid"],
                "verdict": "descendant_terminated",
            },
            "worker_rss_last_offender": {
                "pid": first["pid"],
                "command": first["command"],
            },
        },
    )

    assert rc != 0
    assert calls >= 5, calls
    assert payload["worker_rss_event_count"] == 3, payload
    assert payload["worker_rss_event"]["pid"] == third["pid"], payload
    assert payload["worker_rss_last_offender"]["pid"] == third["pid"], payload


def test_failed_largest_rss_offender_cools_down_and_next_is_terminated(
    tmp_path: Path, monkeypatch
) -> None:
    largest = {
        "pid": 99983,
        "rss_kb": 98304,
        "command": "stuck-largest-runaway",
        "identity": {"pid": 99983, "start_token": "largest"},
    }
    second = {
        "pid": 99984,
        "rss_kb": 65536,
        "command": "second-runaway",
        "identity": {"pid": 99984, "start_token": "second"},
    }
    failure = {
        "scope": "descendant",
        "verdict": "descendant_termination_failed",
        "signals": ["SIGTERM", "SIGKILL"],
    }
    terminated = {
        "scope": "descendant",
        "verdict": "descendant_terminated",
        "signals": ["SIGTERM"],
    }
    termination_pids: list[int] = []
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[],
        rss_sequence=[
            [largest, second],
            [largest, second],
            [largest, second],
            [largest, second],
            [largest],
            [largest],
            [largest],
            [largest],
            [],
        ],
        terminate_result_sequence=[failure, failure, terminated],
        termination_pids=termination_pids,
        interval_s="0.1",
    )

    assert rc != 0
    assert calls >= 9, calls
    assert termination_pids == [largest["pid"], largest["pid"], second["pid"]]
    assert payload["worker_rss_event_count"] == 3, payload
    assert payload["worker_rss_event"]["pid"] == second["pid"], payload
    assert payload["worker_rss_last_offender"]["pid"] == second["pid"], payload


def test_single_sample_rss_spike_does_not_kill(tmp_path: Path, monkeypatch) -> None:
    offender = {
        "pid": 99994,
        "rss_kb": 65536,
        "command": "transient-child",
        "identity": {"pid": 99994, "start_token": "child"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[offender],
        rss_sequence=[[offender], []],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM", "SIGKILL"],
        },
    )

    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert "worker_rss_unresolved_event" not in payload, payload


def test_sustained_under_cap_descendant_is_untouched(
    tmp_path: Path, monkeypatch
) -> None:
    child = {
        "pid": 99990,
        "rss_kb": 8 * 1024,
        "command": "small-child",
        "identity": {"pid": 99990, "start_token": "small"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[child],
        rss_sequence=[[child], [child], [child]],
    )
    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert "worker_rss_unresolved_event" not in payload, payload


def test_rss_generation_change_does_not_reach_hysteresis(
    tmp_path: Path,
    monkeypatch,
) -> None:
    old_generation = {
        "pid": 99995,
        "rss_kb": 65536,
        "command": "reused-child",
        "identity": {"pid": 99995, "start_token": "old-child"},
    }
    new_generation = {
        **old_generation,
        "identity": {"pid": 99995, "start_token": "new-child"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[new_generation],
        rss_sequence=[[old_generation], [new_generation], []],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM", "SIGKILL"],
        },
    )

    assert rc != 0
    assert calls >= 2, calls
    assert "worker_rss_event" not in payload, payload
    assert "worker_rss_unresolved_event" not in payload, payload


def test_alternating_rss_offenders_each_reach_hysteresis(
    tmp_path: Path,
    monkeypatch,
) -> None:
    first = {
        "pid": 99996,
        "rss_kb": 65536,
        "command": "first-child",
        "identity": {"pid": 99996, "start_token": "first-child"},
    }
    second = {
        "pid": 99997,
        "rss_kb": 60000,
        "command": "second-child",
        "identity": {"pid": 99997, "start_token": "second-child"},
    }
    first_lower = {**first, "rss_kb": 60000}
    second_higher = {**second, "rss_kb": 65536}
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[first, second],
        rss_sequence=[[first, second], [first_lower, second_higher], []],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM", "SIGKILL"],
        },
    )

    assert rc != 0
    assert calls >= 2, calls
    event = payload.get("worker_rss_event")
    assert event and event["pid"] == second["pid"], event


def test_exiting_helper_does_not_reset_another_offender_streak(
    tmp_path: Path, monkeypatch
) -> None:
    helper = {
        "pid": 99997,
        "rss_kb": 64 * 1024,
        "command": "exiting-helper",
        "identity": {"pid": 99997, "start_token": "helper"},
    }
    offender = {
        "pid": 99996,
        "rss_kb": 65 * 1024,
        "command": "sustained-offender",
        "identity": {"pid": 99996, "start_token": "offender"},
    }
    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[helper, offender],
        rss_sequence=[[helper, offender], [offender]],
        rss_error_sequence=[None, "pid 99997: ProcessLookupError: helper exited"],
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM"],
        },
    )
    assert rc != 0
    assert calls >= 2, calls
    event = payload.get("worker_rss_event")
    assert isinstance(event, dict), payload
    assert event["pid"] == offender["pid"], event


def test_rss_sampling_is_interval_bound_not_poll_bound(tmp_path: Path, monkeypatch) -> None:
    rc, _payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=[
            {
                "pid": 99992,
                "rss_kb": 1024,
                "command": "engine-worker",
            }
        ],
        interval_s="0.2",
    )

    assert rc != 0
    assert 2 <= calls <= 12, calls


def _auto_reap_worker(worker: subprocess.Popen) -> None:
    """Match detached production, whose worker is promptly reaped by init."""
    def reap() -> None:
        while worker.poll() is None:
            time.sleep(0.02)

    threading.Thread(target=reap, daemon=True).start()


def test_sample_process_group_rss_uses_one_bounded_worker_tree_ps_call(monkeypatch) -> None:
    calls: list[list[str]] = []

    class Result:
        returncode = 0
        stdout = "101 4096 /usr/bin/worker --task\n102 65536 memory-child --alloc\n"

    def runner(argv, **_kwargs):
        calls.append(argv)
        return Result()

    monkeypatch.setattr(goalflight_watch.sys, "platform", "linux")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 102),
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        102: {"pid": 102, "start_token": "child"},
    }
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=runner
    )
    assert error is None
    assert rows == [
        {
            "pid": 101,
            "rss_kb": 4096,
            "command": "/usr/bin/worker --task",
            "identity": identities[101],
        },
        {
            "pid": 102,
            "rss_kb": 65536,
            "command": "memory-child --alloc",
            "identity": identities[102],
        },
    ]
    assert calls == [["ps", "-o", "pid=,rss=,command=", "-p", "101,102"]]


def test_sample_process_group_rss_timeout_is_probe_failure(monkeypatch) -> None:
    timeouts: list[float | None] = []

    monkeypatch.setattr(goalflight_watch.sys, "platform", "linux")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101,),
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: {"pid": pid, "start_token": "worker"},
    )

    def runner(argv, **_kwargs):
        timeout = _kwargs.get("timeout")
        timeouts.append(timeout)
        assert timeout is not None and 0 < timeout <= 1.0
        assert timeout == goalflight_watch.WORKER_RSS_SAMPLE_TIMEOUT_SECS
        raise subprocess.TimeoutExpired(argv, timeout)

    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=runner
    )

    assert rows is None
    assert error and error.startswith("TimeoutExpired:"), error
    assert timeouts == [goalflight_watch.WORKER_RSS_SAMPLE_TIMEOUT_SECS]


def test_linux_worker_tree_ignores_unreadable_foreign_proc_row(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "linux")

    class Entry:
        def __init__(self, name: str):
            self.name = name
            self.path = f"/proc/{name}"

    class Entries(list):
        def close(self) -> None:
            pass

    monkeypatch.setattr(
        goalflight_watch.os,
        "scandir",
        lambda _path: Entries([Entry("101"), Entry("102"), Entry("903")]),
    )
    original_read_text = Path.read_text

    def read_text(path: Path, *args, **kwargs) -> str:
        if str(path) == "/proc/903/stat":
            raise PermissionError("hidepid")
        if str(path) == "/proc/101/stat":
            return "101 (worker) S 1 0 0"
        if str(path) == "/proc/102/stat":
            return "102 (child) S 101 0 0"
        return original_read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)

    def ps_runner(argv, **_kwargs):
        assert argv == ["ps", "-axo", "pid=,ppid="]
        return SimpleNamespace(
            returncode=0,
            stdout="101 1\n102 101\n903 1\n",
        )

    monkeypatch.setattr(goalflight_watch.subprocess, "run", ps_runner)
    assert goalflight_watch._worker_process_tree(101, require_complete=True) == (
        101,
        102,
    )


def test_linux_worker_tree_includes_reparented_worker_group_member(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "linux")

    class Entry:
        def __init__(self, name: str):
            self.name = name
            self.path = f"/proc/{name}"

    class Entries(list):
        def close(self) -> None:
            pass

    monkeypatch.setattr(
        goalflight_watch.os,
        "scandir",
        lambda _path: Entries([Entry("101"), Entry("102"), Entry("303")]),
    )
    rows = {
        "/proc/101/stat": "101 (worker) S 1 101 101",
        "/proc/102/stat": "102 (child) S 101 101 101",
        "/proc/303/stat": "303 (orphan) S 1 101 101",
    }
    monkeypatch.setattr(
        Path,
        "read_text",
        lambda path, *_args, **_kwargs: rows[str(path)],
    )

    assert goalflight_watch._worker_process_tree(
        101, worker_pgid=101, require_complete=True
    ) == (101, 102, 303)


def test_sample_process_group_rss_uses_darwin_physical_footprint(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 202),
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    monkeypatch.setattr(
        goalflight_watch,
        "process_phys_footprint_bytes",
        lambda pid: 2 * 1024**3 if pid == 101 else 20 * 1024**3,
    )

    class Result:
        returncode = 0
        stdout = "101 512 /usr/bin/worker\n202 1024 python3 -\n"

    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=lambda *_args, **_kwargs: Result()
    )
    assert error is None, error
    assert rows is not None
    child = next(row for row in rows if row["pid"] == 202)
    assert child["rss_kb"] == 20 * 1024**2, child
    assert child["phys_footprint_bytes"] == 20 * 1024**3, child
    assert child["rss_kb"] > 16 * 1024 * 1024, child


def test_darwin_compressed_growth_kills_only_the_descendant(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    with monkeypatch.context() as darwin:
        darwin.setattr(goalflight_watch.sys, "platform", "darwin")
        darwin.setattr(
            goalflight_watch,
            "_worker_process_tree",
            lambda _pid, **_kwargs: (101, 202),
        )
        identities = {
            101: {"pid": 101, "start_token": "worker"},
            202: {"pid": 202, "start_token": "child"},
        }
        darwin.setattr(
            goalflight_watch.goalflight_compat,
            "process_start_identity",
            lambda pid: identities.get(pid),
        )
        darwin.setattr(
            goalflight_watch,
            "process_phys_footprint_bytes",
            lambda pid: 2 * 1024**3 if pid == 101 else 20 * 1024**3,
        )

        class Result:
            returncode = 0
            stdout = "101 512 /usr/bin/worker\n202 1024 python3 -\n"

        sampled, error = goalflight_watch.sample_process_group_rss(
            101, worker_pgid=101, ps_runner=lambda *_args, **_kwargs: Result()
        )
        assert error is None, error
        assert sampled is not None

    rc, payload, calls = _run_in_process_memory_watch(
        tmp_path,
        monkeypatch,
        rss_rows=sampled,
        terminate_result={
            "scope": "descendant",
            "verdict": "descendant_terminated",
            "signals": ["SIGTERM"],
        },
    )
    assert rc != 0
    assert calls >= 2, calls
    event = payload.get("worker_rss_event")
    assert isinstance(event, dict), payload
    assert event["pid"] == 202, event
    assert event["memory_metric"] == "phys_footprint", event
    assert event["phys_footprint_bytes"] == 20 * 1024**3, event
    assert event["scope"] == "descendant", event
    assert "WATCHER-MEMORY-CAP" in capsys.readouterr().out


def test_sample_process_group_rss_fails_open_on_footprint_read_error(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 202),
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_is_zombie",
        lambda _pid: False,
    )

    def fail_footprint(pid: int) -> int:
        if pid == 202:
            raise OSError("probe denied")
        return 2 * 1024**3

    monkeypatch.setattr(goalflight_watch, "process_phys_footprint_bytes", fail_footprint)

    class Result:
        returncode = 0
        stdout = "101 512 worker\n202 1024 child\n"

    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=lambda *_args, **_kwargs: Result()
    )
    assert rows is not None
    assert [row["pid"] for row in rows] == [101], rows
    assert error == "pid 202: OSError: probe denied"


def test_sample_process_group_rss_skips_exited_helper_and_keeps_other_rows(
    monkeypatch,
) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 202, 303),
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "helper"},
        303: {"pid": 303, "start_token": "offender"},
    }
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_liveness",
        lambda _pid: True,
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_is_zombie",
        lambda pid: pid == 202,
    )

    def footprint(pid: int) -> int:
        if pid == 202:
            raise ProcessLookupError("helper exited")
        return 20 * 1024**3 if pid == 303 else 2 * 1024**3

    monkeypatch.setattr(goalflight_watch, "process_phys_footprint_bytes", footprint)

    class Result:
        returncode = 0
        stdout = "101 512 worker\n202 1024 helper\n303 1024 offender\n"

    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=lambda *_args, **_kwargs: Result()
    )
    assert error is None, error
    assert rows is not None
    assert [row["pid"] for row in rows] == [101, 303], rows


def test_sample_process_group_rss_fails_open_on_generation_change(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 202),
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }

    def identity(pid):
        if pid == 202 and getattr(identity, "changed", False):
            return {"pid": 202, "start_token": "replacement"}
        return identities.get(pid)

    def footprint(pid):
        if pid == 202:
            identity.changed = True
        return 20 * 1024**3

    monkeypatch.setattr(goalflight_watch.goalflight_compat, "process_start_identity", identity)
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_is_zombie",
        lambda _pid: False,
    )
    monkeypatch.setattr(goalflight_watch, "process_phys_footprint_bytes", footprint)

    class Result:
        returncode = 0
        stdout = "101 512 worker\n202 1024 child\n"

    rows, error = goalflight_watch.sample_process_group_rss(
        101, worker_pgid=101, ps_runner=lambda *_args, **_kwargs: Result()
    )
    assert rows is not None
    assert [row["pid"] for row in rows] == [101], rows
    assert error == "pid 202: process identity changed during memory sample"


def _patch_rss_identity_probe(
    monkeypatch,
    identities: dict[int, dict],
    tree: tuple[int, ...] | None = None,
):
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_liveness",
        lambda pid: pid in identities,
    )
    current_tree = tree or tuple(identities)
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: current_tree,
    )


def test_rss_signal_rechecks_current_worker_ancestry(monkeypatch) -> None:
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    _patch_rss_identity_probe(monkeypatch, identities, tree=(101,))
    signals: list[tuple[int, int]] = []
    monkeypatch.setattr(goalflight_watch.os, "kill", lambda pid, sig: signals.append((pid, sig)))

    result = goalflight_watch.terminate_rss_offender(
        202,
        worker_pid=101,
        expected_identity=identities[101],
        offender_identity=identities[202],
    )

    assert result["verdict"] == "descendant_termination_failed", result
    assert result["termination_reason"] == "offender_not_current_descendant", result
    assert signals == [], signals


def test_shared_worker_group_peer_is_never_signalled(monkeypatch) -> None:
    monkeypatch.setattr(goalflight_watch.sys, "platform", "linux")
    monkeypatch.setattr(
        goalflight_watch,
        "_native_process_rows",
        lambda **_kwargs: [
            (101, 1, "R", 55),
            (303, 1, "R", 55),
        ],
    )
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        303: {"pid": 303, "start_token": "shared-group-peer"},
    }
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: identities.get(pid),
    )
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "pid_liveness",
        lambda pid: pid in identities,
    )
    signals: list[tuple[int, int]] = []
    monkeypatch.setattr(
        goalflight_watch.os,
        "kill",
        lambda pid, sig: signals.append((pid, sig)),
    )

    assert goalflight_watch._worker_process_tree(
        101, worker_pgid=55, require_complete=True
    ) == (101,)
    result = goalflight_watch.terminate_rss_offender(
        303,
        worker_pid=101,
        worker_pgid=55,
        expected_identity=identities[101],
        offender_identity=identities[303],
    )

    assert result["verdict"] == "descendant_termination_failed", result
    assert result["termination_reason"] == "offender_not_current_descendant_or_group_member", result
    assert signals == [], signals


def test_rss_signal_allows_descendant_in_a_different_process_group(monkeypatch) -> None:
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    _patch_rss_identity_probe(monkeypatch, identities)
    monkeypatch.setattr(goalflight_watch.os, "getpgid", lambda _pid: 999)
    monkeypatch.setattr(goalflight_watch.time, "sleep", lambda _seconds: None)
    signals: list[tuple[int, int]] = []

    def terminate(pid: int, sig: int) -> None:
        signals.append((pid, sig))
        if sig == goalflight_watch.signal.SIGTERM:
            identities.pop(pid, None)

    monkeypatch.setattr(goalflight_watch.os, "kill", terminate)
    result = goalflight_watch.terminate_rss_offender(
        202,
        worker_pid=101,
        expected_identity=identities[101],
        offender_identity={"pid": 202, "start_token": "child"},
    )
    assert result["verdict"] == "descendant_terminated", result
    assert signals == [(202, goalflight_watch.signal.SIGTERM)], signals


def test_rss_signal_rejects_pid_reuse(monkeypatch) -> None:
    worker_identity = {"pid": 101, "start_token": "worker"}
    old_child_identity = {"pid": 202, "start_token": "old-child"}
    reused_child_identity = {"pid": 202, "start_token": "new-child"}
    monkeypatch.setattr(
        goalflight_watch.goalflight_compat,
        "process_start_identity",
        lambda pid: worker_identity if pid == 101 else reused_child_identity,
    )
    monkeypatch.setattr(goalflight_watch.goalflight_compat, "pid_liveness", lambda _pid: True)
    monkeypatch.setattr(
        goalflight_watch,
        "_worker_process_tree",
        lambda _pid, **_kwargs: (101, 202),
    )
    signals: list[tuple[int, int]] = []
    monkeypatch.setattr(goalflight_watch.os, "kill", lambda pid, sig: signals.append((pid, sig)))

    result = goalflight_watch.terminate_rss_offender(
        202,
        worker_pid=101,
        expected_identity=worker_identity,
        offender_identity=old_child_identity,
    )

    assert result["termination_reason"] == "offender_pid_reused_start_token", result
    assert signals == [], signals


def test_failed_rss_termination_escalates_without_latching(monkeypatch) -> None:
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    _patch_rss_identity_probe(monkeypatch, identities)
    delays: list[float] = []
    monkeypatch.setattr(goalflight_watch.time, "sleep", delays.append)
    signals: list[str] = []
    monkeypatch.setattr(
        goalflight_watch.os,
        "kill",
        lambda _pid, sig: signals.append(goalflight_watch.signal.Signals(sig).name),
    )

    result = goalflight_watch.terminate_rss_offender(
        202,
        worker_pid=101,
        expected_identity=identities[101],
        offender_identity=identities[202],
    )

    assert result["verdict"] == "descendant_termination_failed", result
    assert signals == ["SIGTERM", "SIGKILL", "SIGKILL", "SIGKILL"], signals
    assert delays == [5.0, 0.05, 0.1, 0.2], delays


def test_rss_signal_error_retries_with_backoff(monkeypatch) -> None:
    identities = {
        101: {"pid": 101, "start_token": "worker"},
        202: {"pid": 202, "start_token": "child"},
    }
    _patch_rss_identity_probe(monkeypatch, identities)
    delays: list[float] = []
    monkeypatch.setattr(
        goalflight_watch.time,
        "sleep",
        lambda seconds: delays.append(seconds),
    )
    signals: list[int] = []

    def fail_kill(_pid: int, sig: int) -> None:
        signals.append(sig)
        raise PermissionError("denied")

    monkeypatch.setattr(goalflight_watch.os, "kill", fail_kill)

    result = goalflight_watch.terminate_rss_offender(
        202,
        worker_pid=101,
        expected_identity=identities[101],
        offender_identity=identities[202],
    )

    assert result["verdict"] == "descendant_termination_failed", result
    assert signals == [
        goalflight_watch.signal.SIGTERM,
        goalflight_watch.signal.SIGTERM,
        goalflight_watch.signal.SIGTERM,
        goalflight_watch.signal.SIGKILL,
        goalflight_watch.signal.SIGKILL,
        goalflight_watch.signal.SIGKILL,
    ], signals
    assert delays == [0.05, 0.1, 0.2, 0.05, 0.1, 0.2], delays
    assert len(result["errors"]) == 6, result


def test_failed_rss_signal_reaches_unresolved_event_and_sampling_continues(
    tmp_path: Path,
    monkeypatch,
) -> None:
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(2)"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    offender = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    original_kill = goalflight_watch.os.kill
    try:
        worker_identity = goalflight_ledger.process_identity(worker.pid)
        offender_identity = goalflight_ledger.process_identity(offender.pid)
        assert worker_identity and worker_identity.get("start_token"), worker_identity
        assert offender_identity and offender_identity.get("start_token"), offender_identity
        tail = tmp_path / "failed-signal-worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "failed-signal-worker.status.json"
        env = _watcher_env(tmp_path)
        env["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = "16"
        env["GOALFLIGHT_TEST_WORKER_RSS_SAMPLE_INTERVAL_S"] = "0.1"
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        calls = 0
        signals: list[int] = []

        def sample(_pgid, **_kwargs):
            nonlocal calls
            calls += 1
            return [
                {
                    "pid": offender.pid,
                    "rss_kb": 65536,
                    "command": "failed-signal-child",
                    "identity": offender_identity,
                }
            ], None

        def fail_offender_kill(pid: int, sig: int) -> None:
            if pid == offender.pid:
                signals.append(sig)
                raise PermissionError("denied")
            original_kill(pid, sig)

        monkeypatch.setattr(goalflight_watch, "sample_process_group_rss", sample)
        monkeypatch.setattr(
            goalflight_watch,
            "_worker_process_tree",
            lambda _pid, **_kwargs: (worker.pid, offender.pid),
        )
        monkeypatch.setattr(goalflight_watch.os, "kill", fail_offender_kill)
        monkeypatch.setattr(sys, "argv", _watcher_cmd(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id="failed-signal-rss",
            poll_secs="0.05",
            max_idle_secs="30",
            worker_identity=worker_identity,
        )[1:])

        rc = goalflight_watch.main()
        payload = _read_status(status)
        assert rc != 0
        assert calls >= 3, calls
        assert len(signals) >= 6, signals
        assert "worker_rss_event" not in payload, payload
        unresolved = payload.get("worker_rss_unresolved_event")
        assert isinstance(unresolved, dict), payload
        assert unresolved["verdict"] == "descendant_termination_failed", unresolved
        assert unresolved["pid"] == offender.pid, unresolved
    finally:
        monkeypatch.setattr(goalflight_watch.os, "kill", original_kill)
        if offender.poll() is None:
            offender.kill()
        offender.wait(timeout=5)
        if worker.poll() is None:
            worker.kill()
        worker.wait(timeout=5)


def test_rss_ceiling_exempts_engine_offender(monkeypatch) -> None:
    identity = {"pid": 101, "start_token": "worker"}
    monkeypatch.setattr(goalflight_watch, "worker_alive", lambda *_args: (True, "live", identity))
    signals: list[tuple[int, int]] = []
    monkeypatch.setattr(goalflight_watch.os, "kill", lambda pid, sig: signals.append((pid, sig)))

    result = goalflight_watch.terminate_rss_offender(
        101,
        worker_pid=101,
        expected_identity=identity,
    )

    assert result == {"scope": "engine", "verdict": "engine_exempt", "signals": []}
    assert signals == [], signals


def test_worker_rss_event_posts_controller_notice(monkeypatch, tmp_path: Path) -> None:
    posted: list[dict] = []
    fake_messages = SimpleNamespace(
        default_messages_dir=lambda: tmp_path,
        inbox_path=lambda _messages_dir, dispatch_id: tmp_path / f"{dispatch_id}.jsonl",
        read_envelopes_tolerant=lambda *_args, **_kwargs: [],
        controller_addressee=lambda label, project_root: {
            "controller_label": label,
            "project_root": str(project_root),
        },
        post_message=lambda **kwargs: posted.append(kwargs),
    )
    monkeypatch.setitem(sys.modules, "goalflight_messages", fake_messages)
    monkeypatch.setattr(
        goalflight_watch,
        "_load_dispatch_record",
        lambda dispatch_id: {
            "dispatch_id": dispatch_id,
            "controller_label": "test-controller",
            "project_root": str(tmp_path),
        },
    )
    goalflight_watch.post_worker_memory_event(
        "rss-mail",
        {
            "pid": 202,
            "command": "memory-child --alloc",
            "identity": {"pid": 202, "start_token": "child"},
            "rss_mb": 64.0,
            "group_rss_mb": 70.0,
            "ceiling_mb": 16,
            "limit": "per-process",
            "verdict": "descendant_terminated",
        },
    )
    assert len(posted) == 1, posted
    assert posted[0]["msg_type"] == "controller-notice", posted
    assert posted[0]["addressee"]["controller_label"] == "test-controller", posted
    assert "pid=202" in posted[0]["payload"]["text"], posted
    assert "command='memory-child --alloc'" in posted[0]["payload"]["text"], posted
    assert "rss_mb=64.0" in posted[0]["payload"]["text"], posted
    assert posted[0]["event_id"], posted


def test_worker_rss_ceiling_kills_only_runaway_descendant(tmp_path: Path) -> None:
    worker, child_pid = _spawn_memory_worker(tmp_path)
    watcher = None
    try:
        env = _memory_watcher_env(
            tmp_path,
            rows=(
                f"{worker.pid}|4096|engine-worker\n"
                f"{child_pid}|65536|memory-child --alloc"
            ),
        )
        tail = tmp_path / "worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "worker.status.json"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="rss-limit-child",
                max_idle_secs="30",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        payload = _wait_for_status(
            status, lambda row: "worker_rss_event" in row, timeout=15.0
        )
        event = payload.get("worker_rss_event")
        assert isinstance(event, dict), {
            "probe_error": payload.get("worker_rss_probe_error"),
            "unresolved_event": payload.get("worker_rss_unresolved_event"),
            "status": payload,
        }
        assert event["pid"] == child_pid, event
        assert event["scope"] == "descendant", event
        assert event["command"] == "memory-child --alloc", event
        assert event["peak_rss_mb"] >= 64.0, event
        assert "SIGTERM" in event["signals"], event
        assert worker.poll() is None, "worker engine was killed with its child"
        assert not goalflight_compat.pid_alive(child_pid), child_pid
        assert watcher.poll() is None, "watcher exited after child enforcement"
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            watcher.communicate(timeout=10)
        _stop_memory_worker(worker, child_pid)


def test_worker_rss_ceiling_kills_reparented_group_member(tmp_path: Path) -> None:
    helper_pid_file = tmp_path / "reparented-memory-helper.pid"
    helper_code = (
        "import time; memory=bytearray(64*1024*1024); "
        "[memory.__setitem__(i, 1) for i in range(0, len(memory), 4096)]; "
        "time.sleep(30)"
    )
    shell_command = (
        f"{shlex.quote(sys.executable)} -c {shlex.quote(helper_code)} "
        f">/dev/null 2>&1 & echo $! > {shlex.quote(str(helper_pid_file))}"
    )
    worker_code = (
        "import subprocess, time\n"
        f"subprocess.run(['/bin/sh', '-c', {shell_command!r}], check=True, "
        "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        "time.sleep(30)\n"
    )
    worker = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    watcher = None
    helper_pid = 0
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not helper_pid_file.is_file():
            time.sleep(0.02)
        assert helper_pid_file.is_file(), "worker shell did not start its background helper"
        helper_pid = int(helper_pid_file.read_text(encoding="utf-8"))
        ps = shutil.which("ps") or "/bin/ps"
        reparent_deadline = time.monotonic() + 5.0
        helper_ppid = worker.pid
        while time.monotonic() < reparent_deadline and helper_ppid == worker.pid:
            result = subprocess.run(
                [ps, "-o", "ppid=", "-p", str(helper_pid)],
                capture_output=True,
                text=True,
                check=False,
            )
            try:
                helper_ppid = int(result.stdout.strip())
            except ValueError:
                helper_ppid = worker.pid
            if helper_ppid == worker.pid:
                time.sleep(0.02)
        assert helper_ppid != worker.pid, "background helper was not reparented"
        assert goalflight_compat.pid_alive(helper_pid), helper_pid

        env = _memory_watcher_env(
            tmp_path,
            rows=(
                f"{worker.pid}|4096|engine-worker\n"
                f"{helper_pid}|65536|memory-child --orphaned"
            ),
        )
        tail = tmp_path / "reparented-worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "reparented-worker.status.json"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="rss-limit-reparented",
                max_idle_secs="30",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        payload = _wait_for_status(
            status, lambda row: "worker_rss_event" in row, timeout=15.0
        )
        event = payload.get("worker_rss_event")
        assert isinstance(event, dict), {
            "probe_error": payload.get("worker_rss_probe_error"),
            "unresolved_event": payload.get("worker_rss_unresolved_event"),
            "status": payload,
        }
        assert event["pid"] == helper_pid, event
        assert event["command"] == "memory-child --orphaned", event
        assert "SIGTERM" in event["signals"], event
        assert worker.poll() is None, "worker engine was killed with its helper"
        assert (
            not goalflight_compat.pid_alive(helper_pid)
            or goalflight_compat.pid_is_zombie(helper_pid) is True
        ), helper_pid
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            watcher.communicate(timeout=10)
        _stop_memory_worker(worker, helper_pid)


@pytest.mark.parametrize("redaction_enabled", [True, False])
def test_worker_command_in_watcher_log_obeys_redaction_switch(
    tmp_path: Path, redaction_enabled: bool
) -> None:
    secret = "xai-" + "a" * 24
    worker, child_pid = _spawn_memory_worker(tmp_path, child_command_arg=secret)
    watcher = None
    try:
        env = _watcher_env(tmp_path)
        env["GOALFLIGHT_WORKER_RSS_CEILING_MB"] = "16"
        env["GOALFLIGHT_TEST_WORKER_RSS_SAMPLE_INTERVAL_S"] = "0.1"
        capacity_conf = tmp_path / "capacity.local.json"
        capacity_conf.write_text(
            json.dumps({"output_redaction_filter": redaction_enabled}),
            encoding="utf-8",
        )
        env["GOALFLIGHT_CAPACITY_CONF"] = str(capacity_conf)
        tail = tmp_path / "worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "worker.status.json"
        watcher_log = tmp_path / "worker.watcher.log"
        with watcher_log.open("w", encoding="utf-8") as log_stream:
            watcher = subprocess.Popen(
                _watcher_cmd(
                    tail=tail,
                    status=status,
                    worker_pid=worker.pid,
                    dispatch_id="rss-command-redaction",
                    max_idle_secs="30",
                ),
                stdout=log_stream,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
            )
            payload = _wait_for_status(
                status, lambda row: "worker_rss_event" in row, timeout=15.0
            )
            assert "worker_rss_event" in payload, payload
            assert isinstance(payload["worker_rss_event"], dict), payload
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            watcher.wait(timeout=10)
        _stop_memory_worker(worker, child_pid)

    log_text = watcher_log.read_text(encoding="utf-8")
    if redaction_enabled:
        assert secret not in log_text, log_text
        assert "[redacted]" in log_text, log_text
    else:
        assert secret in log_text, log_text


def test_worker_rss_ceiling_does_not_kill_under_limit(tmp_path: Path) -> None:
    worker, child_pid = _spawn_memory_worker(tmp_path)
    watcher = None
    try:
        env = _memory_watcher_env(
            tmp_path,
            rows=f"{worker.pid}|4096|engine-worker\n{child_pid}|8192|memory-child --alloc",
            ceiling_mb=256,
        )
        tail = tmp_path / "worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "worker.status.json"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="rss-limit-safe",
                max_idle_secs="30",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        time.sleep(0.8)
        payload = _read_status(status)
        assert "worker_rss_event" not in payload, payload
        assert worker.poll() is None
        assert goalflight_compat.pid_alive(child_pid), child_pid
        assert watcher.poll() is None
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            watcher.communicate(timeout=5)
        _stop_memory_worker(worker, child_pid)


def test_worker_rss_probe_failure_logs_and_does_not_kill(tmp_path: Path) -> None:
    worker, child_pid = _spawn_memory_worker(tmp_path)
    watcher = None
    try:
        env = _memory_watcher_env(
            tmp_path,
            rows=f"{worker.pid}|4096|engine-worker\n{child_pid}|65536|memory-child --alloc",
            ps_fail=True,
        )
        tail = tmp_path / "worker.tail"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp_path / "worker.status.json"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="rss-limit-ps-failure",
                max_idle_secs="30",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            start_new_session=True,
        )
        payload = _wait_for_status(status, lambda row: "worker_rss_probe_error" in row)
        assert payload.get("worker_rss_probe_error") in {
            "ps exited 1",
            "worker process tree unavailable",
        }, payload
        assert "worker_rss_event" not in payload, payload
        assert worker.poll() is None
        assert goalflight_compat.pid_alive(child_pid), child_pid
        assert watcher.poll() is None
    finally:
        if watcher is not None:
            if watcher.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(watcher.pid, signal.SIGTERM)
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(watcher.pid, signal.SIGKILL)
                watcher.communicate(timeout=5)
        _stop_memory_worker(worker, child_pid)


def _seed_managed_detached_lease(
    *,
    dispatch_id: str,
    lease_id: str,
    worker: subprocess.Popen,
    tail: Path,
    status: Path,
    project_root: Path,
) -> dict:
    identity = goalflight_ledger.process_identity(worker.pid)
    assert identity and identity.get("start_token"), identity
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "codex",
            "transport": "bash",
            "project_root": str(project_root),
            "worker_pid": worker.pid,
            "worker_identity": identity,
            "worker_pgid": identity.get("pgid") or worker.pid,
            "lease_id": lease_id,
            "detached": True,
            "stdout_path": str(tail),
            "status_path": str(status),
            "state": "running",
            "terminal_state": "unknown",
            "started_at": goalflight_ledger.utc_now(),
        }
    )
    capacity = goalflight_capacity.load_state()
    capacity["leases"][lease_id] = {
        "lease_id": lease_id,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "project_root": str(project_root),
        "worker_pid": worker.pid,
        "state": "active",
        "started_at": goalflight_capacity.iso(),
    }
    goalflight_capacity.save_state(capacity)
    return identity


def test_quiet_worker_with_sleeping_child_is_not_idle_killed(tmp_path: Path) -> None:
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    child_pid_file = tmp_path / "child.pid"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, subprocess, time\n"
            "from pathlib import Path\n"
            "child = subprocess.Popen(['sleep', '60'])\n"
            f"Path({str(child_pid_file)!r}).write_text(str(child.pid))\n"
            "try:\n"
            "    time.sleep(60)\n"
            "finally:\n"
            "    child.kill()\n",
        ],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    watcher = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not child_pid_file.exists():
            time.sleep(0.05)
        assert child_pid_file.is_file(), "fixture never spawned the silent child"
        child_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
        assert goalflight_compat.pid_alive(child_pid), child_pid
        count = goalflight_watch.live_descendant_count(worker.pid)
        assert count is not None and count >= 1, (
            f"precondition failed: worker {worker.pid} has no live child "
            f"(count={count}, child={child_pid})"
        )
        time.sleep(0.5)

        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="quiet-child",
                liveness_indeterminate_secs="1.2",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_watcher_env(tmp_path),
        )
        seen_descendants = False
        watch_deadline = time.monotonic() + 4.0
        payload: dict = {}
        while time.monotonic() < watch_deadline:
            if watcher.poll() is not None:
                break
            payload = _read_status(status)
            descendants = payload.get("live_descendants")
            if isinstance(descendants, int) and descendants >= 1:
                seen_descendants = True
                break
            time.sleep(0.1)
        assert watcher.poll() is None, (
            "watcher exited while the silent child was still running: "
            f"rc={watcher.returncode} status={payload} "
            f"stdout={(watcher.stdout.read() if watcher.stdout else '')} "
            f"stderr={(watcher.stderr.read() if watcher.stderr else '')}"
        )
        time.sleep(2.0)
        assert watcher.poll() is None, (
            "watcher idle-killed a quiet-but-working child: "
            f"rc={watcher.returncode} status={_read_status(status)}"
        )
        payload = _read_status(status)
        descendants = payload.get("live_descendants")
        assert isinstance(descendants, int) and descendants >= 1, payload
        assert seen_descendants or descendants >= 1, payload
        assert payload.get("state") not in {
            "idle_timeout",
            "wedged",
            "liveness_indeterminate",
        }, payload
        assert payload.get("liveness_state") == "running_quiet", payload
        assert goalflight_compat.pid_alive(child_pid)
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        worker.kill()
        worker.wait(timeout=5)


def _set_tree_mode(env: dict[str, str], tree_mode: str) -> None:
    """events: the FSEvents tree view. walk: the fallback walk, fresh each poll.
    walk-cached: the fallback walk at the production refresh interval, so an
    idle verdict can only be reached through the fresh re-walk guard."""
    if tree_mode != "events":
        env[goalflight_watch.TREE_EVENTS_ENV] = "0"
    if tree_mode == "walk-cached":
        env["GOALFLIGHT_TEST_EXPENSIVE_PROBE_INTERVAL_S"] = str(
            goalflight_watch.EXPENSIVE_PROBE_INTERVAL_S
        )


TREE_MODES = ("events", "walk", "walk-cached")


@pytest.mark.parametrize("tree_mode", TREE_MODES)
def test_quiet_worker_writing_worktree_is_not_idle_killed(
    tmp_path: Path, tree_mode: str
) -> None:
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    progress = worker_cwd / "progress.bin"
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import time\n"
            "from pathlib import Path\n"
            f"path = Path({str(progress)!r})\n"
            "n = 0\n"
            "while True:\n"
            "    n += 1\n"
            "    path.write_bytes(str(n).encode())\n"
            "    time.sleep(0.2)\n",
        ],
        cwd=str(worker_cwd),
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    watcher = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not progress.exists():
            time.sleep(0.05)
        assert progress.is_file(), "fixture never wrote the worktree"
        env = _watcher_env(tmp_path)
        # CPU is not the subject: pin it idle so the watcher has to consult
        # the real worktree mtime. The file writes themselves are genuine.
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        _set_tree_mode(env, tree_mode)
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="quiet-tree",
                project_root=project_root,
                worker_cwd=worker_cwd,
                liveness_indeterminate_secs="1.2",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        watch_deadline = time.monotonic() + 4.0
        payload: dict = {}
        while time.monotonic() < watch_deadline:
            if watcher.poll() is not None:
                break
            payload = _read_status(status)
            tree_age = payload.get("idle_tree_age_s")
            if isinstance(tree_age, (int, float)) and tree_age < 1.0:
                break
            time.sleep(0.1)
        assert watcher.poll() is None, (
            "watcher exited while the worker was writing its tree: "
            f"rc={watcher.returncode} status={payload}"
        )
        # walk-cached must outlast the low-power-relaxed deadline (3x the 1 s
        # window) plus the two confirming samples, or a missing re-walk guard
        # would not have had time to kill the worker.
        time.sleep(5.0 if tree_mode == "walk-cached" else 2.0)
        assert watcher.poll() is None, (
            "watcher idle-killed a worktree-writing worker: "
            f"rc={watcher.returncode} status={_read_status(status)}"
        )
        payload = _read_status(status)
        assert payload.get("state") not in {
            "idle_timeout",
            "wedged",
            "liveness_indeterminate",
        }, payload
        if tree_mode != "walk-cached":
            # A cached walk may legitimately report an old tree age while the
            # low-power relax keeps the verdict at "running".
            assert payload.get("liveness_state") == "running_quiet", payload
            tree_age = payload.get("idle_tree_age_s")
            assert isinstance(tree_age, (int, float)) and tree_age < 1.0, payload
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        worker.kill()
        worker.wait(timeout=5)


@pytest.mark.parametrize("tree_mode", TREE_MODES)
def test_quiet_worker_without_children_still_idle_times_out(
    tmp_path: Path, tree_mode: str
) -> None:
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=str(worker_cwd),
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        count = goalflight_watch.live_descendant_count(worker.pid)
        assert count == 0, f"precondition failed: idle fixture has children count={count}"
        env = _watcher_env(tmp_path)
        # Known-idle CPU is the precondition: unknown CPU must wait, not
        # idle_timeout. Pin it so this test is "looked and found nothing".
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        _set_tree_mode(env, tree_mode)
        proc = subprocess.run(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="truly-idle",
                project_root=project_root,
                worker_cwd=worker_cwd,
            ),
            capture_output=True,
            text=True,
            timeout=15,
            env=env,
        )
        payload = _read_status(status)
        assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr, payload)
        assert payload.get("state") == "idle_timeout", payload
        assert payload.get("live_descendants") == 0, payload
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_zombie_descendant_reaches_idle_timeout(tmp_path: Path) -> None:
    """A zombie-only tree is not live work: take the ordinary idle path.

    The worktree mtime sample must still run (a positive zombie count used to
    skip it). Empty measured tree + idle CPU + zero live descendants = idle.
    """
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = None
    try:
        worker, zombie_pid = _spawn_worker_with_zombie_child()
        assert goalflight_compat.pid_is_zombie(zombie_pid) is True, zombie_pid
        count = goalflight_watch.live_descendant_count(worker.pid)
        assert count == 0, (
            f"precondition failed: zombie-only tree counted as live "
            f"(count={count}, worker={worker.pid}, zombie={zombie_pid})"
        )
        env = _watcher_env(tmp_path)
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        proc = subprocess.run(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="zombie-descendant",
                project_root=project_root,
                worker_cwd=worker_cwd,
            ),
            capture_output=True,
            text=True,
            timeout=15,
            env=env,
        )
        payload = _read_status(status)
        assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr, payload)
        assert payload.get("state") == "idle_timeout", payload
        assert payload.get("live_descendants") == 0, payload
        assert payload.get("tree_probe") == "measured", payload
        assert payload.get("liveness_state") != "running_quiet", payload
        unknown = payload.get("liveness_unknown_probes") or []
        assert "descendants" not in unknown, payload
        assert "tree_mtime" not in unknown, payload
    finally:
        if worker is not None and worker.poll() is None:
            worker.kill()
            worker.wait(timeout=5)


def _run_quiet_sleeper(tmp_path: Path) -> subprocess.Popen:
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    return worker


def test_indeterminate_cleanup_rejects_wrong_process_group(tmp_path: Path) -> None:
    worker = _run_quiet_sleeper(tmp_path)
    sentinel = _run_quiet_sleeper(tmp_path)
    try:
        identity = goalflight_ledger.process_identity(worker.pid)
        assert identity and identity.get("start_token"), identity
        result = goalflight_watch.terminate_indeterminate_worker(
            worker.pid,
            sentinel.pid,
            identity,
            term_grace_s=0.05,
            kill_grace_s=0.05,
        )
        assert result["worker_disposition"] == "indeterminate_cleanup_failed", result
        assert result["worker_termination_signals"] == [], result
        assert "unverified worker process group" in result["worker_termination_error"], result
        assert worker.poll() is None, "wrong PGID check signaled the worker"
        assert sentinel.poll() is None, "wrong PGID check signaled the sentinel"
    finally:
        worker.kill()
        sentinel.kill()
        worker.wait(timeout=5)
        sentinel.wait(timeout=5)


def test_indeterminate_cleanup_retains_unverified_group_after_leader_exit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    lease_id = "leader-exit-race-lease"
    child_pid_file = tmp_path / "pinned-child.pid"
    ready = tmp_path / "pinned-ready"
    release = tmp_path / "release-leader"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, signal, subprocess, sys, time\n"
            "from pathlib import Path\n"
            "child = subprocess.Popen([\n"
            "    sys.executable, '-c',\n"
            "    'import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)'\n"
            "])\n"
            f"Path({str(child_pid_file)!r}).write_text(str(child.pid))\n"
            f"Path({str(ready)!r}).write_text('ready')\n"
            f"release = Path({str(release)!r})\n"
            "while not release.exists():\n"
            "    time.sleep(0.02)\n"
            "os._exit(0)\n",
        ],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    child_pid = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not ready.exists():
            time.sleep(0.02)
        assert ready.exists(), "leader never established the resistant child"
        child_pid = int(child_pid_file.read_text(encoding="utf-8"))
        identity = goalflight_ledger.process_identity(worker.pid)
        assert identity and identity.get("start_token"), identity
        capacity = goalflight_capacity.load_state()
        capacity["leases"][lease_id] = {
            "lease_id": lease_id,
            "dispatch_id": "leader-exit-race",
            "agent": "codex",
            "state": "active",
        }
        goalflight_capacity.save_state(capacity)
        goalflight_acp_run.attach_worker_to_capacity_lease(
            lease_id,
            worker.pid,
            worker.pid,
        )
        attached = goalflight_capacity.load_state()["leases"][lease_id]
        assert attached["worker_pid"] == worker.pid, attached
        assert attached["worker_pgid"] == worker.pid, attached
        attached_identity = attached.get("worker_identity")
        assert isinstance(attached_identity, dict), attached
        assert attached_identity.get("start_token") == identity.get("start_token"), (
            attached_identity,
            identity,
        )
        assert attached.get("process_identity_schema") == (
            goalflight_capacity.PROCESS_IDENTITY_SCHEMA
        )

        release.write_text("go", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and worker.poll() is None:
            time.sleep(0.02)
        assert worker.poll() is not None, "leader did not exit before cleanup entry"
        assert goalflight_compat.pid_alive(child_pid), child_pid

        # Reconciliation can race cleanup after the leader exits. The PGID
        # recorded at initial attachment must keep the lease visible before the
        # later indeterminate-retention reason has been persisted.
        rc = goalflight_capacity.main(
            ["release-stale", "--keep", "--reason", "test_pre_cleanup_race"]
        )
        assert rc == 0, rc
        pre_cleanup = goalflight_capacity.load_state()["leases"][lease_id]
        assert pre_cleanup["state"] == "active", pre_cleanup
        assert pre_cleanup.get("reason") != goalflight_capacity.INDETERMINATE_LIVE_REASON

        result = goalflight_watch.terminate_indeterminate_worker(
            worker.pid,
            worker.pid,
            identity,
            term_grace_s=0.1,
            kill_grace_s=0.1,
        )
        assert result["worker_disposition"] == "indeterminate_cleanup_failed", result
        assert result["worker_termination_signals"] == [], result
        assert "historical PGID retained but not signaled" in result["worker_termination_error"], result
        assert goalflight_compat.pid_alive(child_pid), child_pid
        capacity_result = goalflight_watch.release_indeterminate_capacity(
            {"lease_id": lease_id, "worker_pgid": worker.pid},
            worker_disposition=result,
            reason="liveness_indeterminate",
        )
        assert capacity_result["capacity_lease_disposition"] == "retained_worker_live", capacity_result
        retained = goalflight_capacity.load_state()["leases"][lease_id]
        assert retained["state"] == "active", retained
        assert retained["reason"] == "liveness_indeterminate_worker_live", retained
        assert retained.get("accounted_live_at"), retained
        assert retained.get("accounted_live_until"), retained
        assert retained.get("accounted_live_pgid") == worker.pid, retained

        # Exercise the same stale-reconciliation entry point used before every
        # local drain. The dead leader cannot free capacity while its resistant
        # child still occupies the unresolved historical group.
        rc = goalflight_capacity.main(
            ["release-stale", "--keep", "--reason", "test_release_stale"]
        )
        assert rc == 0, rc
        reconciled = goalflight_capacity.load_state()["leases"][lease_id]
        assert reconciled["state"] == "active", reconciled
        assert len(goalflight_capacity.active_leases(goalflight_capacity.load_state())) == 1

        # The reap deadline bounds cleanup latency, not accounting. Expire it
        # while the real resistant child still owns the historical group; both
        # the direct predicate and stale reconciliation must retain the lease.
        reconciled["accounted_live_until"] = "1970-01-01T00:00:00Z"
        capacity = goalflight_capacity.load_state()
        capacity["leases"][lease_id] = reconciled
        goalflight_capacity.save_state(capacity)
        assert goalflight_capacity.retained_live_scope_holds_capacity(reconciled)
        rc = goalflight_capacity.main(
            ["release-stale", "--keep", "--reason", "test_past_deadline_live"]
        )
        assert rc == 0, rc
        assert goalflight_capacity.load_state()["leases"][lease_id]["state"] == "active"

        os.kill(child_pid, 9)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and goalflight_watch._pgroup_alive(worker.pid):
            time.sleep(0.02)
        assert not goalflight_watch._pgroup_alive(worker.pid), (
            "historical process group remained live after resistant child exit"
        )
        rc = goalflight_capacity.main(
            ["release-stale", "--keep", "--reason", "test_release_stale"]
        )
        assert rc == 0, rc
        recovered = goalflight_capacity.load_state()["leases"][lease_id]
        assert recovered["state"] == "expired", recovered
        assert not goalflight_capacity.retained_live_scope_holds_capacity(recovered)
    finally:
        if child_pid and goalflight_compat.pid_alive(child_pid):
            try:
                os.kill(child_pid, 9)
            except ProcessLookupError:
                pass
        if worker.poll() is None:
            worker.kill()
        worker.wait(timeout=5)


def test_indeterminate_cleanup_requires_fine_identity(tmp_path: Path) -> None:
    worker = _run_quiet_sleeper(tmp_path)
    try:
        result = goalflight_watch.terminate_indeterminate_worker(
            worker.pid,
            worker.pid,
            {"pid": worker.pid},
            term_grace_s=0.05,
            kill_grace_s=0.05,
        )
        assert result["worker_disposition"] == "indeterminate_cleanup_failed", result
        assert result["worker_termination_signals"] == [], result
        assert result["worker_termination_identity_reason"] == "identity_indeterminate", result
        assert worker.poll() is None, "missing fine identity authorized a destructive signal"
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_indeterminate_cleanup_reverifies_leader_before_sigkill(
    tmp_path: Path,
    monkeypatch,
) -> None:
    worker = _run_quiet_sleeper(tmp_path)
    try:
        identity = {"pid": worker.pid, "start_token": "worker-start-token"}
        changed_identity = {**identity, "start_token": "reused-pid"}
        probes = iter((identity, changed_identity))
        monkeypatch.setattr(
            goalflight_watch.goalflight_compat,
            "process_start_identity",
            lambda _pid: next(probes),
        )
        signals: list[int] = []
        monkeypatch.setattr(
            goalflight_watch.os,
            "killpg",
            lambda _pgid, sig: signals.append(sig),
        )
        monkeypatch.setattr(goalflight_watch, "_pgroup_alive", lambda _pgid: True)

        result = goalflight_watch.terminate_indeterminate_worker(
            worker.pid,
            worker.pid,
            identity,
            term_grace_s=0.0,
            kill_grace_s=0.0,
        )

        assert signals == [signal.SIGTERM], signals
        assert result["worker_disposition"] == "indeterminate_cleanup_failed", result
        assert "not reverified before SIGKILL" in result["worker_termination_error"], result
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_indeterminate_cleanup_signal_error_retains_worker(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    lease_id = "signal-error-lease"
    capacity = goalflight_capacity.load_state()
    capacity["leases"][lease_id] = {
        "lease_id": lease_id,
        "dispatch_id": "signal-error",
        "agent": "codex",
        "worker_pid": None,
        "state": "active",
    }
    goalflight_capacity.save_state(capacity)
    worker = _run_quiet_sleeper(tmp_path)
    try:
        identity = goalflight_ledger.process_identity(worker.pid)
        assert identity and identity.get("start_token"), identity
        with monkeypatch.context() as scoped:
            def deny_signal(*_args) -> None:
                raise PermissionError("denied")

            scoped.setattr(goalflight_watch.os, "killpg", deny_signal)
            result = goalflight_watch.terminate_indeterminate_worker(
                worker.pid,
                worker.pid,
                identity,
                term_grace_s=0.05,
                kill_grace_s=0.05,
            )
        assert result["worker_disposition"] == "indeterminate_cleanup_failed", result
        assert result["worker_alive"] is True, result
        assert result["worker_termination_signals"] == [], result
        assert "PermissionError" in result["worker_termination_error"], result
        assert worker.poll() is None, "failed signal path killed the worker"
        capacity_result = goalflight_watch.release_indeterminate_capacity(
            {"lease_id": lease_id},
            worker_disposition=result,
            reason="liveness_indeterminate",
        )
        assert capacity_result["capacity_lease_disposition"] == "retained_worker_live", capacity_result
        assert goalflight_capacity.load_state()["leases"][lease_id]["state"] == "active"
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_indeterminate_cleanup_sigkill_without_group_death_retains_worker(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    lease_id = "sigkill-unconfirmed-lease"
    capacity = goalflight_capacity.load_state()
    capacity["leases"][lease_id] = {
        "lease_id": lease_id,
        "dispatch_id": "sigkill-unconfirmed",
        "agent": "codex",
        "worker_pid": None,
        "state": "active",
    }
    goalflight_capacity.save_state(capacity)
    worker = _run_quiet_sleeper(tmp_path)
    try:
        identity = goalflight_ledger.process_identity(worker.pid)
        assert identity and identity.get("start_token"), identity
        signals: list[int] = []

        def accepted_but_still_present(_pgid: int, sig: int) -> None:
            if sig != 0:
                signals.append(sig)
            # Signal-zero probes keep reporting the real group as allocated.
            return None

        with monkeypatch.context() as scoped:
            scoped.setattr(
                goalflight_watch.os,
                "killpg",
                accepted_but_still_present,
            )
            result = goalflight_watch.terminate_indeterminate_worker(
                worker.pid,
                worker.pid,
                identity,
                term_grace_s=0.0,
                kill_grace_s=0.0,
            )

        assert signals == [signal.SIGTERM, signal.SIGKILL], signals
        assert result["worker_termination_confirmed"] is False, result
        assert result["worker_alive"] is True, result
        assert result["worker_disposition"] == "indeterminate_cleanup_unconfirmed", result
        capacity_result = goalflight_watch.release_indeterminate_capacity(
            {"lease_id": lease_id, "worker_pgid": worker.pid},
            worker_disposition=result,
            reason="liveness_indeterminate",
        )
        assert capacity_result["capacity_lease_disposition"] == "retained_worker_live"
        retained = goalflight_capacity.load_state()["leases"][lease_id]
        assert retained["state"] == "active", retained
        assert retained["reason"] == goalflight_capacity.INDETERMINATE_LIVE_REASON
    finally:
        worker.kill()
        worker.wait(timeout=5)


def _assert_watcher_survives(
    watcher: subprocess.Popen, status: Path, *, hold_s: float = 2.0
) -> dict:
    watch_deadline = time.monotonic() + 4.0
    payload: dict = {}
    while time.monotonic() < watch_deadline:
        if watcher.poll() is not None:
            break
        payload = _read_status(status)
        if payload.get("liveness_unknown_probes") or payload.get("tree_probe"):
            break
        time.sleep(0.1)
    assert watcher.poll() is None, (
        "watcher exited while probes were unavailable: "
        f"rc={watcher.returncode} status={payload} "
        f"stdout={(watcher.stdout.read() if watcher.stdout else '')} "
        f"stderr={(watcher.stderr.read() if watcher.stderr else '')}"
    )
    time.sleep(hold_s)
    assert watcher.poll() is None, (
        "watcher idle-killed a worker whose probes failed: "
        f"rc={watcher.returncode} status={_read_status(status)}"
    )
    payload = _read_status(status)
    assert payload.get("state") not in {
        "idle_timeout",
        "wedged",
        "liveness_indeterminate",
    }, payload
    return payload


def test_failed_descendant_walk_does_not_idle_kill(tmp_path: Path) -> None:
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = _run_quiet_sleeper(tmp_path)
    watcher = None
    try:
        env = _watcher_env(tmp_path)
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        env["GOALFLIGHT_TEST_DISABLE_NATIVE_PROCESS_PROBES"] = "1"
        env["PATH"] = str(_descendant_ps_fail_bindir(tmp_path)) + os.pathsep + env.get(
            "PATH", ""
        )
        assert (
            goalflight_watch.live_descendant_count(
                worker.pid,
                ps_runner=lambda *a, **k: subprocess.run(*a, **k, env=env),
            )
            is None
        ), "precondition failed: descendant walk did not fail"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="ps-fail",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        payload = _assert_watcher_survives(watcher, status)
        assert payload.get("live_descendants") is None, payload
        assert "descendants" in (payload.get("liveness_unknown_probes") or []), payload
        assert payload.get("liveness_state") != "wedged", payload
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        worker.kill()
        worker.wait(timeout=5)


def test_failed_mtime_probe_does_not_idle_kill(tmp_path: Path) -> None:
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    (worker_cwd / "keep.txt").write_text("x\n", encoding="utf-8")
    worker_cwd.chmod(0)
    # os.walk default swallows scandir errors as an empty listing.
    # With onerror=raise, that is probe failure, not an empty tree.
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = _run_quiet_sleeper(tmp_path)
    watcher = None
    try:
        count = goalflight_watch.live_descendant_count(worker.pid)
        assert count == 0, f"precondition failed: sleeper has children count={count}"
        sample = goalflight_watch.sample_newest_mtime_under(worker_cwd)
        assert sample.available is False, (
            f"precondition failed: mtime probe did not fail on chmod 000 cwd: {sample}"
        )
        env = _watcher_env(tmp_path)
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="mtime-fail",
                project_root=project_root,
                worker_cwd=worker_cwd,
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        payload = _assert_watcher_survives(watcher, status)
        assert payload.get("tree_probe") == "unavailable", payload
        assert "tree_mtime" in (payload.get("liveness_unknown_probes") or []), payload
        assert payload.get("liveness_state") != "wedged", payload
    finally:
        try:
            worker_cwd.chmod(0o700)
        except OSError:
            pass
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        worker.kill()
        worker.wait(timeout=5)


def test_newest_file_stat_failure_reaches_indeterminate(tmp_path: Path) -> None:
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    newest = _make_newest_unstatable_file(worker_cwd)
    sample = goalflight_watch.sample_newest_mtime_under(worker_cwd)
    assert sample.available is False, (
        f"newest real stat failure was collapsed into an available sample: {sample}"
    )
    try:
        newest.stat()
    except OSError:
        pass
    else:
        raise AssertionError("precondition failed: newest file no longer fails stat")

    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = _run_quiet_sleeper(tmp_path)
    try:
        env = _owned_watcher_env(
            tmp_path, project_root, "newest-stat-fail", worker.pid
        )
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        proc = subprocess.run(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="newest-stat-fail",
                project_root=project_root,
                worker_cwd=worker_cwd,
                poll_secs="0.1",
                max_idle_secs="0.4",
                liveness_indeterminate_secs="1.2",
            ),
            capture_output=True,
            text=True,
            timeout=15,
            env=env,
        )
        payload = _read_status(status)
        assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr, payload)
        assert payload.get("state") == "liveness_indeterminate", payload
        assert payload.get("tree_probe") == "unavailable", payload
        assert "tree_mtime" in (payload.get("liveness_unknown_probes") or []), payload
        assert payload.get("worker_disposition") == "terminated_on_liveness_indeterminate", payload
        assert worker.poll() is not None, "outer bound must dispose of the unresolved worker"
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_canonical_root_writer_reaches_indeterminate_not_idle_timeout(
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "repo"
    project_root.mkdir()
    progress = project_root / "progress.txt"
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import time\n"
            "from pathlib import Path\n"
            f"path = Path({str(progress)!r})\n"
            "n = 0\n"
            "while True:\n"
            "    n += 1\n"
            "    pending = path.with_suffix('.tmp')\n"
            "    pending.write_text(str(n))\n"
            "    pending.replace(path)\n"
            "    time.sleep(0.05)\n",
        ],
        cwd=str(project_root),
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not progress.exists():
            time.sleep(0.05)
        assert progress.is_file(), "precondition failed: canonical-root worker wrote nothing"
        before = int(progress.read_text(encoding="utf-8"))
        env = _owned_watcher_env(
            tmp_path, project_root, "canonical-root-writer", worker.pid
        )
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        proc = subprocess.run(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="canonical-root-writer",
                project_root=project_root,
                worker_cwd=project_root,
                poll_secs="0.1",
                max_idle_secs="0.4",
                liveness_indeterminate_secs="1.2",
            ),
            capture_output=True,
            text=True,
            timeout=15,
            env=env,
        )
        payload = _read_status(status)
        after = int(progress.read_text(encoding="utf-8"))
        assert after > before, (before, after)
        assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr, payload)
        assert payload.get("state") == "liveness_indeterminate", payload
        assert payload.get("state") != "idle_timeout", payload
        assert payload.get("tree_probe") == "skipped", payload
        assert "tree_mtime" in (payload.get("liveness_unknown_probes") or []), payload
        assert payload.get("worker_disposition") == "terminated_on_liveness_indeterminate", payload
        assert worker.poll() is not None, "outer bound must dispose of the unresolved writer"
    finally:
        worker.kill()
        worker.wait(timeout=5)


def test_live_descendant_survives_indeterminate_outer_bound(tmp_path: Path) -> None:
    project_root = tmp_path / "repo"
    worker_cwd = tmp_path / "worktree"
    project_root.mkdir()
    worker_cwd.mkdir()
    child_pid_file = tmp_path / "child.pid"
    process_table_file = tmp_path / "process-table.txt"
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, subprocess, time\n"
            "from pathlib import Path\n"
            "child = subprocess.Popen([\n"
            "    __import__('sys').executable, '-c',\n"
            "    'import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)'\n"
            "])\n"
            f"Path({str(child_pid_file)!r}).write_text(str(child.pid))\n"
            f"Path({str(process_table_file)!r}).write_text("
            f"f'{{os.getpid()}} 1 S\\n{{child.pid}} {{os.getpid()}} S\\n')\n"
            "try:\n"
            "    time.sleep(60)\n"
            "finally:\n"
            "    child.kill()\n",
        ],
        cwd=str(worker_cwd),
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _auto_reap_worker(worker)
    watcher = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not child_pid_file.exists():
            time.sleep(0.05)
        assert child_pid_file.is_file(), "precondition failed: child was not spawned"
        child_pid = int(child_pid_file.read_text(encoding="utf-8"))
        assert goalflight_compat.pid_alive(child_pid), child_pid
        process_rows = process_table_file.read_text(encoding="utf-8").splitlines()
        assert f"{child_pid} {worker.pid} S" in process_rows, process_rows
        bindir = _descendant_ps_table_bindir(tmp_path, process_table_file)
        env = _watcher_env(tmp_path)
        env["PATH"] = str(bindir) + os.pathsep + env.get("PATH", "")
        count = goalflight_watch.live_descendant_count(
            worker.pid,
            ps_runner=lambda *a, **k: subprocess.run(*a, **k, env=env),
        )
        assert count is not None and count >= 1, count
        # Unit pin: if classify_liveness again treats positive descendants as
        # an unresolved probe at the outer bound, this assertion goes red
        # without waiting on watcher startup.
        assert (
            classify_liveness(
                True,
                0.0,
                2.0,
                LivenessThresholds(idle_timeout_s=0.4, cpu_epsilon_pct=0.1),
                live_descendants=count,
                tree_probe=TREE_PROBE_SKIPPED,
                indeterminate_timeout_s=1.2,
            )
            == "running_quiet"
        ), count
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        watcher = subprocess.Popen(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="positive-descendant-bound",
                project_root=project_root,
                worker_cwd=worker_cwd,
                poll_secs="0.1",
                max_idle_secs="0.4",
                liveness_indeterminate_secs="1.2",
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        # The compatibility sidecar is change-driven, so its observation
        # timestamp intentionally stops advancing while this state is
        # unchanged. The live descendant count and process identity are the
        # liveness evidence; do not use a heartbeat field as a lease.
        deadline = time.monotonic() + 8.0
        payload = {}
        while time.monotonic() < deadline:
            payload = _read_status(status)
            if watcher.poll() is not None:
                break
            if (
                payload.get("liveness_state") == "running_quiet"
                and int(payload.get("live_descendants") or 0) >= 1
            ):
                break
            time.sleep(0.05)
        assert watcher.poll() is None, (
            watcher.returncode,
            watcher.stdout.read() if watcher.stdout else "",
            watcher.stderr.read() if watcher.stderr else "",
            payload,
        )
        assert payload.get("liveness_state") == "running_quiet", payload
        assert payload.get("state") not in {
            "idle_timeout",
            "wedged",
            "liveness_indeterminate",
        }, payload
        assert int(payload.get("live_descendants") or 0) >= 1, payload
        assert worker.poll() is None, payload
        assert goalflight_compat.pid_alive(child_pid), child_pid
    finally:
        if watcher is not None and watcher.poll() is None:
            watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        try:
            os.killpg(worker.pid, signal.SIGKILL)
        except OSError:
            pass
        worker.wait(timeout=5)


def test_indeterminate_give_up_is_not_idle_timeout(tmp_path: Path) -> None:
    tail = tmp_path / "worker.tail"
    tail.write_text("worker started\n", encoding="utf-8")
    status = tmp_path / "worker.status.json"
    worker = _run_quiet_sleeper(tmp_path)
    try:
        env = _owned_watcher_env(tmp_path, ROOT, "never-knew", worker.pid)
        env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
        env["GOALFLIGHT_TEST_DISABLE_NATIVE_PROCESS_PROBES"] = "1"
        env["PATH"] = str(_descendant_ps_fail_bindir(tmp_path)) + os.pathsep + env.get(
            "PATH", ""
        )
        proc = subprocess.run(
            _watcher_cmd(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id="never-knew",
                max_idle_secs="0.4",
                liveness_indeterminate_secs="1.2",
            ),
            capture_output=True,
            text=True,
            timeout=15,
            env=env,
        )
        payload = _read_status(status)
        assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr, payload)
        assert payload.get("state") == "liveness_indeterminate", payload
        assert payload.get("state") != "idle_timeout", payload
        assert payload.get("live_descendants") is None, payload
        assert "descendants" in (payload.get("liveness_unknown_probes") or []), payload
        reason = str(payload.get("reason") or "")
        assert reason.startswith("liveness_indeterminate"), payload
        assert "idle_timeout" not in reason, payload
    finally:
        worker.kill()
        worker.wait(timeout=5)
