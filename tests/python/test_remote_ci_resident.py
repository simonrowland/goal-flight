"""Hermetic contracts for submitted remote-CI tickets and the resident admitter."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
import errno
from dataclasses import replace
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import threading
import time

import pytest
import support
from support import launchctl_unavailable_reason

import goalflight_ledger
import goalflight_remote_ci as ci
import goalflight_remote_ci_node as ci_node
import goalflight_subprocess
from test_remote_ci import RemoteRunner, _git, _init_repo, _test_source, enqueue, key, start
from test_remote_ci_transport import _independent_deadline, node_env


def test_native_cpu_idle_fraction_uses_tick_deltas_and_units():
    assert ci_node._cpu_idle_fraction((10, 20, 30, 40), (20, 25, 50, 45)) == 0.5
    assert ci_node._cpu_idle_fraction((0, 0, 0xffffffff, 0), (0, 0, 0, 0)) == 1.0
    assert ci_node._cpu_idle_fraction((1, 2, 3, 4), (1, 2, 3, 4)) is None


def test_native_cpu_probe_failure_fails_closed(monkeypatch):
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: None)
    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    with pytest.raises(ValueError, match="unknown node CPU utilization"):
        ci_node._native_cpu_busy_fraction()


def test_native_cpu_probe_recovers_from_missing_initial_tick_sample(monkeypatch):
    samples = iter((None, (10, 20, 30, 40), (20, 25, 50, 45)))
    sleeps = []
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node.time, "sleep", sleeps.append)
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)

    assert ci_node._native_cpu_busy_fraction() == 0.5
    assert sleeps == [0.5, 0.5]


def test_native_cpu_probe_uses_primed_tick_baseline(tmp_path, monkeypatch):
    root = tmp_path / "admission"
    root.mkdir()
    before = (10, 20, 30, 40)
    after = (20, 25, 50, 45)
    ci_node.write_json(tmp_path / ".cpu-load-sample.json", {
        "ticks": list(before), "wall_time": time.time() - 1,
        "boot_session": "test-boot",
    })
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", "test-boot")
    samples = iter((after,))
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    assert ci_node._native_cpu_busy_fraction(root) == 0.5


def test_prime_baseline_uses_pair_when_too_fresh(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    managed.mkdir()
    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
                        str(tmp_path / "authority.json"), raising=False)
    samples = iter(((10, 20, 30, 40), (20, 25, 50, 45),
                    (30, 30, 70, 50)))
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", "test-boot")
    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    ci_node.pin_managed_root(managed)
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    assert ci_node._native_cpu_busy_fraction(managed / "admission") == 0.5


def test_cpu_baseline_rejects_other_boot_and_malformed_ticks(tmp_path, monkeypatch):
    root = tmp_path / "admission"
    root.mkdir()
    cache_path = tmp_path / ".cpu-load-sample.json"
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", "current-boot")
    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    for ticks, boot in (([1, None, 3, 4], "current-boot"),
                        ([1, 2, 3, 4], "previous-boot")):
        ci_node.write_json(cache_path, {
            "ticks": ticks, "wall_time": time.time(), "boot_session": boot,
        })
        samples = iter(((10, 20, 30, 40), (20, 25, 50, 45)))
        monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
        monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
        assert ci_node._native_cpu_busy_fraction(root) == 0.5


def test_zero_tick_delta_uses_pair(tmp_path, monkeypatch):
    root = tmp_path / "admission"
    root.mkdir()
    ci_node.write_json(tmp_path / ".cpu-load-sample.json", {
        "ticks": [10, 20, 30, 40], "wall_time": time.time() - 1,
        "boot_session": "test-boot",
    })
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", "test-boot")
    samples = iter(((10, 20, 30, 40), (20, 25, 50, 45)))
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    assert ci_node._native_cpu_busy_fraction(root) == 0.5


def test_native_cpu_probe_retries_unusable_fresh_interval_once(monkeypatch):
    samples = iter(((10, 20, 30, 40), (10, 20, 30, 40),
                    (20, 25, 50, 45)))
    sleeps = []
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node.time, "sleep", sleeps.append)

    assert ci_node._native_cpu_busy_fraction() == 0.5
    assert sleeps == [0.225, 0.5]


def test_native_cpu_probe_retries_when_post_sample_read_is_missing(monkeypatch):
    samples = iter(((10, 20, 30, 40), None, (20, 25, 50, 45)))
    sleeps = []
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node.time, "sleep", sleeps.append)

    assert ci_node._native_cpu_busy_fraction() == 0.5
    assert sleeps == [0.225, 0.5]


def test_native_cpu_probe_stays_unknown_after_longer_interval(monkeypatch):
    sleeps = []
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: (10, 20, 30, 40))
    monkeypatch.setattr(ci_node.time, "sleep", sleeps.append)

    with pytest.raises(ValueError, match="unknown node CPU utilization"):
        ci_node._native_cpu_busy_fraction()
    assert sleeps == [0.225, 0.5]


def test_cold_native_cpu_probe_samples_twice(tmp_path, monkeypatch):
    root = tmp_path / "admission"
    root.mkdir()
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    samples = iter(((10, 20, 30, 40), (20, 25, 50, 45)))
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))
    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    assert ci_node._native_cpu_busy_fraction(root) == 0.5
    cached = ci_node.read_json(tmp_path / ".cpu-load-sample.json")
    assert cached["ticks"] == [20, 25, 50, 45]
    assert "wall_time" in cached


@pytest.mark.parametrize("cached_offset", [-11.0, 60.0], ids=["stale", "reboot"])
def test_rejected_cpu_baseline_is_replaced_and_recovers(
    tmp_path, monkeypatch, cached_offset,
):
    root = tmp_path / "admission"
    root.mkdir()
    before = (10, 20, 30, 40)
    after = (20, 25, 50, 45)
    ci_node.write_json(tmp_path / ".cpu-load-sample.json", {
        "ticks": [1, 2, 3, 4], "wall_time": time.time() + cached_offset,
    })
    samples = iter((before, after))
    monkeypatch.setattr(ci_node, "_CPU_TICK_SAMPLE", None)
    monkeypatch.setattr(ci_node, "_host_cpu_ticks", lambda: next(samples))

    monkeypatch.setattr(ci_node.time, "sleep", lambda _delay: None)
    assert ci_node._native_cpu_busy_fraction(root) == 0.5


def test_sample_uses_native_cpu_probe_without_cli_subprocess(tmp_path, monkeypatch):
    import ctypes

    root = tmp_path / "admission"
    root.mkdir()
    ci_node.write_json(root / "policy.json", {
        "p_cores": 8, "token_pool_size": 2, "self_cap": 2,
    })
    ci_node.write_json(tmp_path / ".cpu-load-sample.json", {
        "ticks": [100, 200, 300, 400], "wall_time": time.time() - 1,
        "boot_session": "test-boot",
    })
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", "test-boot")
    monkeypatch.setattr(ci_node.shutil, "which", lambda name: "/usr/bin/" + name)
    monkeypatch.setattr(ci_node.os, "getloadavg", lambda: (1.0, 1.0, 1.0))

    class Native:
        @staticmethod
        def mach_host_self():
            return 1

        @staticmethod
        def mach_task_self():
            return 2

        @staticmethod
        def mach_port_deallocate(_task, _host):
            return 0

        @staticmethod
        def host_statistics64(_host, _flavor, info, count):
            row = ctypes.cast(info, ctypes.POINTER(ci_node._HostCpuLoadInfo)).contents
            row.ticks[:] = (110, 210, 330, 410)
            count._obj.value = 4
            return 0

    Native.mach_host_self.restype = None
    Native.host_statistics64.argtypes = None
    Native.host_statistics64.restype = None
    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node.ctypes, "CDLL", lambda *_args, **_kwargs: Native)

    def no_cli(argv, *_args, **_kwargs):
        command = argv[0] if argv else ""
        if command in {"top", "/usr/bin/top", "sysctl", "launchctl", "lsof"}:
            raise AssertionError(f"unexpected CLI subprocess: {command}")
        raise AssertionError(f"unexpected subprocess: {argv}")

    monkeypatch.setattr(ci_node.subprocess, "run", no_cli)
    measured = ci_node.sample(root, sys.executable)
    assert measured["cpu_busy_fraction"] == 0.5


def test_boot_session_uses_cached_native_sysctlbyname(monkeypatch):
    class SysctlByName:
        calls = 0

        def __call__(self, name, output, size_pointer, _new_value, _new_size):
            assert name == b"kern.bootsessionuuid"
            self.calls += 1
            value = b"boot-session\0"
            ci_node.ctypes.memmove(output, value, len(value))
            size_pointer._obj.value = len(value)
            return 0

    sysctl = SysctlByName()
    sysctl.argtypes = None
    sysctl.restype = None

    class LibC:
        sysctlbyname = sysctl

    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node.ctypes, "CDLL", lambda *_args, **_kwargs: LibC())
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("boot session must not spawn sysctl")),
    )
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", ci_node._BOOT_SESSION_UNSET)
    assert ci_node._boot_session_id() == "boot-session"
    assert ci_node._boot_session_id() == "boot-session"
    assert sysctl.calls == 1


def test_boot_session_retries_failed_native_read(monkeypatch):
    class SysctlByName:
        calls = 0

        def __call__(self, name, output, size_pointer, _new_value, _new_size):
            self.calls += 1
            if self.calls == 1:
                return -1
            ci_node.ctypes.memmove(output, b"boot-session\0", 13)
            size_pointer._obj.value = 13
            return 0

    sysctl = SysctlByName()
    sysctl.argtypes = None
    sysctl.restype = None

    class LibC:
        sysctlbyname = sysctl

    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node.ctypes, "CDLL", lambda *_args, **_kwargs: LibC())
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", ci_node._BOOT_SESSION_UNSET)
    assert ci_node._boot_session_id() is None
    assert ci_node._boot_session_id() == "boot-session"
    assert sysctl.calls == 2


def test_admit_tick_spawns_no_hotpath_cli_when_native_helpers_work(
    tmp_path, monkeypatch,
):
    import ctypes

    class SysctlByName:
        def __call__(self, name, output, size_pointer, _new_value, _new_size):
            assert name == b"kern.bootsessionuuid"
            value = b"boot-session\0"
            ctypes.memmove(output, value, len(value))
            size_pointer._obj.value = len(value)
            return 0

    sysctl = SysctlByName()
    sysctl.argtypes = None
    sysctl.restype = None

    class LibC:
        sysctlbyname = sysctl

    monkeypatch.setattr(ci_node.sys, "platform", "darwin")
    monkeypatch.setattr(ci_node.ctypes, "CDLL", lambda *_args, **_kwargs: LibC())
    monkeypatch.setattr(ci_node, "_BOOT_SESSION_CACHE", ci_node._BOOT_SESSION_UNSET)
    monkeypatch.setattr(
        ci_node.subprocess, "run",
        lambda argv, *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError(f"unexpected subprocess: {argv}")),
    )

    assert ci_node.admit_once(tmp_path / "managed") == []


def test_reconcile_pass_reuses_its_launchctl_listing(monkeypatch):
    listings = []
    monkeypatch.setattr(ci_node, "_launchctl_jobs", lambda: listings.append({}) or {})
    cache = {"loaded": False, "jobs": None}
    assert ci_node._job_list_for_pass(cache) == {}
    assert ci_node._job_list_for_pass(cache) == {}
    assert listings == [{}]


@pytest.mark.parametrize(("view", "expected"), [("absent", True), ("unknown", False)])
def test_remove_job_invalidates_pass_listing_on_early_return(
    monkeypatch, view, expected,
):
    cache = {"loaded": True, "jobs": {"label": (123, None)}}
    monkeypatch.setattr(ci_node, "_job_view", lambda _label: view)
    assert ci_node._remove_job("label", jobs_cache=cache) is expected
    assert cache["loaded"] is False


def _waitpid_bounded(pid, *, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            reaped, status = os.waitpid(pid, os.WNOHANG)
        except InterruptedError:
            continue
        if reaped:
            return status
        time.sleep(0.01)
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    reap_deadline = time.monotonic() + 5
    while time.monotonic() < reap_deadline:
        try:
            reaped, _status = os.waitpid(pid, os.WNOHANG)
        except InterruptedError:
            continue
        if reaped:
            break
        time.sleep(0.01)
    raise AssertionError(f"child {pid} did not exit within {timeout}s")


def _run_admit_loop_once(managed, monkeypatch, *, admit_once=None):
    class StopLoop(Exception):
        pass

    with monkeypatch.context() as loop_patch:
        loop_patch.setattr(
            ci_node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
            str(managed.parent / "authority.json"), raising=False,
        )
        loop_patch.setattr(
            ci_node, "_admit_once",
            admit_once if admit_once is not None else lambda *_args, **_kwargs: [],
        )
        loop_patch.setattr(ci_node, "awake_monotonic", lambda: 1.0)

        def stop_sleep(_seconds):
            raise StopLoop

        loop_patch.setattr(ci_node.time, "sleep", stop_sleep)
        with pytest.raises(StopLoop):
            ci_node.admit_loop(managed, interval=1.0)


def _append_pin_release_event(admission, lease_id, *, source="tokenless-holder-release"):
    ci_node.audit(admission, {
        "action": "bundle-basis-pin-release", "result": "unknown",
        "lease_id": lease_id, "source": source, "at": 1.0,
    })


def test_resident_workload_lost_fetch_error_is_terminal():
    class Spec:
        arm = "candidate"

    class Node:
        def call(self, operation, **_kwargs):
            assert operation == "fetch"
            raise ci.RemoteCIError("stream unavailable")

    record = {
        "result": {
            "status": "workload-lost", "command_started": True,
            "exit_known": False, "error": "remote workload exited without a result",
        },
    }
    outcome = ci.RemoteRunner._resident_terminal_outcome(
        object.__new__(ci.RemoteRunner), Spec(), Node(), {}, record,
    )

    assert outcome.status == "setup-failed"
    assert outcome.remote_ticket_accepted is True
    assert "stream fetch failed" in outcome.error


def test_health_is_healthy_without_a_gui_domain(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    monkeypatch.setattr(
        ci_node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )

    def no_launchctl(*_args, **_kwargs):
        raise AssertionError("health must not require launchctl or a GUI domain")

    monkeypatch.setattr(ci_node.subprocess, "run", no_launchctl)
    monkeypatch.setattr(ci_node, "sample", lambda *_args: {
        "hostname": "test-node", "load1": 0.0, "load_average": [0.0, 0.0, 0.0],
        "cpu_busy_fraction": 0.0, "p_cores": 8, "token_pool_size": 1,
        "self_cap": 1, "tools": {"python": True, "node": True, "git": True},
    })
    monkeypatch.setattr(ci_node, "ssh_peer_address", lambda: "192.0.2.1")

    report = ci_node.dispatch({
        "operation": "health", "managed_root": str(managed), "box": "b",
        "p_cores": 8, "token_pool_size": 1, "python_interpreter": sys.executable,
    })

    assert report["status"] == "healthy"
    assert report["gui_session_exists"] is None
    assert "reason" not in report


def _candidate_bundle(*, request_id: str) -> tuple[str, Path]:
    source, sha, temporary = _test_source()
    bundle = temporary / f"{request_id}-{time.time_ns()}.bundle"
    _git(source, "bundle", "create", str(bundle), "HEAD")
    return sha, bundle


def _submission_payload(config, request_id, *, max_seats=1, basis_commit=None, code="pass"):
    sha, bundle = _candidate_bundle(request_id=request_id)
    command = {
        "argv": [sys.executable, "-c", code],
        "env": {
            "GOALFLIGHT_REMOTE_CI_SHA": sha,
            "GOALFLIGHT_REMOTE_CI_SELF_CAP": "2",
        },
        "timeout": 20,
    }
    values = {
        "request_id": request_id,
        "arm": "candidate",
        "owner": RemoteRunner._owner(),
        "repo": config.repo,
        "max_concurrent_seats": max_seats,
        "checkout_basename": config.checkout_basename,
        "command": command,
        "candidate_bundle_path": bundle,
    }
    if basis_commit is not None:
        values["basis_commit"] = basis_commit
    return values, sha


def _submit(node, config, request_id, *, max_seats=1, basis_commit=None, code="pass"):
    values, sha = _submission_payload(
        config, request_id, max_seats=max_seats,
        basis_commit=basis_commit, code=code,
    )
    try:
        return node.with_pinned_host("192.0.2.10").call("submit", **values), sha
    finally:
        values["candidate_bundle_path"].unlink(missing_ok=True)


def _require_launchctl():
    reason = launchctl_unavailable_reason()
    if reason is not None:
        pytest.skip(reason)


def test_launchctl_probe_skips_refusal_but_fails_on_other_errors(
    monkeypatch, request: pytest.FixtureRequest,
):
    probe = support._launchctl_probe_unavailable_reason
    probe.cache_clear()
    request.addfinalizer(probe.cache_clear)
    with monkeypatch.context() as isolated:
        isolated.delenv("GOALFLIGHT_DISPATCH_ID", raising=False)
        isolated.setattr(support, "_RECORDED_DISPATCH_ID", None)
        isolated.setattr(support, "_RECORDED_ENFORCED_PROFILE", None)
        isolated.setattr(support, "_RECORDED_SANDBOX_ERROR", None)
        jobs = set()
        calls = []

        def submitted(argv, **_kwargs):
            calls.append(argv)
            if argv[1] == "submit":
                jobs.add(argv[3])
            elif argv[1] == "remove":
                jobs.discard(argv[2])
            elif argv[1] == "list":
                output = "PID\tStatus\tLabel\n" + "".join(
                    f"123\t0\t{job}\n" for job in sorted(jobs)
                )
                return subprocess.CompletedProcess(argv, 0, output, "")
            return subprocess.CompletedProcess(argv, 0, "", "")

        isolated.setattr(subprocess, "run", submitted)
        assert launchctl_unavailable_reason() is None
        assert jobs == set()
        assert [call[1] for call in calls] == ["submit", "list", "remove", "list"]
        assert launchctl_unavailable_reason() is None
        assert len(calls) == 4

        probe.cache_clear()
        calls.clear()

        def submit_then_fail(argv, **_kwargs):
            calls.append(argv)
            if argv[1] == "submit":
                jobs.add(argv[3])
                return subprocess.CompletedProcess(argv, 1, "", "submit failed")
            if argv[1] == "list":
                output = "PID\tStatus\tLabel\n" + "".join(
                    f"123\t0\t{job}\n" for job in sorted(jobs)
                )
                return subprocess.CompletedProcess(argv, 0, output, "")
            if argv[1] == "remove":
                jobs.discard(argv[2])
                return subprocess.CompletedProcess(argv, 0, "", "")
            raise AssertionError(argv)

        isolated.setattr(subprocess, "run", submit_then_fail)
        with pytest.raises(AssertionError, match="without a sandbox refusal"):
            launchctl_unavailable_reason()
        assert jobs == set()
        assert [call[1] for call in calls] == ["submit", "list", "remove", "list"]

        def denied(*_args, **_kwargs):
            raise PermissionError("denied")

        probe.cache_clear()
        calls.clear()
        isolated.setattr(subprocess, "run", denied)
        assert launchctl_unavailable_reason() == "sandbox denies exec of launchctl"
        assert calls == []

        probe.cache_clear()
        isolated.setattr(
            subprocess,
            "run",
            lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 1, "", ""),
        )
        with pytest.raises(AssertionError, match="without a sandbox refusal"):
            launchctl_unavailable_reason()

        probe.cache_clear()
        isolated.setattr(
            subprocess,
            "run",
            lambda *args, **kwargs: subprocess.CompletedProcess(
                args[0], 1, "", "launchctl: Operation not permitted",
            ),
        )
        assert launchctl_unavailable_reason() == "sandbox denies launchctl submit"

        probe.cache_clear()
        isolated.setattr(
            subprocess,
            "run",
            lambda *args, **kwargs: subprocess.CompletedProcess(
                args[0], 2, "", "unsupported launchctl operation",
            ),
        )
        with pytest.raises(AssertionError, match="without a sandbox refusal"):
            launchctl_unavailable_reason()


@pytest.mark.parametrize(
    ("returncode", "stderr"),
    [
        (134, "launchctl aborted"),
        (1, "Could not find domain for user gui: 501"),
        (1, "not available in this session"),
    ],
)
def test_launchctl_probe_skips_when_gui_domain_is_unavailable(
    monkeypatch, request, returncode, stderr,
):
    probe = support._launchctl_probe_unavailable_reason
    probe.cache_clear()
    request.addfinalizer(probe.cache_clear)
    calls = []

    def unavailable(argv, **_kwargs):
        calls.append(argv)
        if argv[1] == "submit":
            return subprocess.CompletedProcess(argv, returncode, "", stderr)
        return subprocess.CompletedProcess(argv, 0, "PID\tStatus\tLabel\n", "")

    monkeypatch.setattr(subprocess, "run", unavailable)
    assert launchctl_unavailable_reason() == "launchctl is unavailable without a GUI session"
    assert [call[1] for call in calls] == ["submit", "list"]


def test_launchctl_guard_ignores_test_dispatch_id_without_recapturing(monkeypatch):
    recorded = (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    )
    try:
        monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID", "sandboxed-dispatch")
        support._RECORDED_DISPATCH_ID = None
        support._RECORDED_ENFORCED_PROFILE = None
        support._RECORDED_SANDBOX_ERROR = None

        def unexpected_record_read(_dispatch_id):
            raise AssertionError("a test dispatch id must not be recaptured")

        monkeypatch.setattr(goalflight_ledger, "read_record", unexpected_record_read)
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *args, **kwargs: subprocess.CompletedProcess(args[0], 1, "", ""),
        )
        with pytest.raises(AssertionError, match="without a sandbox refusal"):
            launchctl_unavailable_reason()
        assert (
            support._RECORDED_DISPATCH_ID,
            support._RECORDED_ENFORCED_PROFILE,
            support._RECORDED_SANDBOX_ERROR,
        ) == (None, None, None)
    finally:
        (
            support._RECORDED_DISPATCH_ID,
            support._RECORDED_ENFORCED_PROFILE,
            support._RECORDED_SANDBOX_ERROR,
        ) = recorded
    assert (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    ) == recorded


def test_launchctl_guard_normalizes_dispatcher_grok_and_acp_records(monkeypatch):
    records = (
        (
            "dispatcher",
            {
                "agent": "codex",
                "shape": "bash",
                "os_sandbox": {
                    "requested_profile": None,
                    "supported_profile": "workspace-write",
                    "enforced_profile": "workspace-write",
                },
            },
        ),
        (
            "grok",
            {
                "agent": "grok-code",
                "shape": "bash",
                "os_sandbox": {
                    "requested_profile": "read-only",
                    "supported_profile": "read-only",
                    "enforced_profile": None,
                },
            },
        ),
        (
            "grok-enforced",
            {
                "agent": "grok-code",
                "shape": "bash",
                "os_sandbox": {
                    "requested_profile": "read-only",
                    "supported_profile": "read-only",
                    "enforced_profile": "read-only",
                },
            },
        ),
        (
            "acp",
            {
                "agent": "grok-acp",
                "shape": "acp",
                "os_sandbox": {
                    "requested": "read-only",
                    "profile": "read-only",
                    "enabled": True,
                },
            },
        ),
    )
    recorded = (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    )
    for name, record in records:
        try:
            with monkeypatch.context() as isolated:
                isolated.setenv("GOALFLIGHT_DISPATCH_ID", f"recorded-{name}")
                isolated.setattr(
                    goalflight_ledger,
                    "read_record",
                    lambda _dispatch_id, record=record: record,
                )

                def unexpected_probe(*_args, **_kwargs):
                    raise AssertionError(
                        "recorded sandbox should avoid the launchctl probe"
                    )

                isolated.setattr(subprocess, "run", unexpected_probe)
                support.capture_dispatch_sandbox_posture()
                profile = support._RECORDED_ENFORCED_PROFILE
                assert profile is not None, name
                with pytest.raises(
                    pytest.skip.Exception,
                    match=f"enforced {profile} sandbox prevents launchctl submit",
                ):
                    _require_launchctl()
        finally:
            (
                support._RECORDED_DISPATCH_ID,
                support._RECORDED_ENFORCED_PROFILE,
                support._RECORDED_SANDBOX_ERROR,
            ) = recorded
    assert (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    ) == recorded


@pytest.mark.parametrize(
    "record",
    [None, {"state": "unreadable"}],
    ids=["absent", "unreadable"],
)
def test_launchctl_guard_fails_closed_without_a_usable_record(monkeypatch, record):
    recorded = (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    )
    try:
        with monkeypatch.context() as isolated:
            isolated.setenv("GOALFLIGHT_DISPATCH_ID", "posture-record")
            isolated.setattr(
                goalflight_ledger,
                "read_record",
                lambda _dispatch_id: record,
            )

            def unexpected_probe(*_args, **_kwargs):
                raise AssertionError(
                    "unknown posture must fail before probing launchctl"
                )

            isolated.setattr(subprocess, "run", unexpected_probe)
            support.capture_dispatch_sandbox_posture()
            assert support._RECORDED_SANDBOX_ERROR is not None
            with pytest.raises(AssertionError, match="sandbox posture"):
                _require_launchctl()
    finally:
        (
            support._RECORDED_DISPATCH_ID,
            support._RECORDED_ENFORCED_PROFILE,
            support._RECORDED_SANDBOX_ERROR,
        ) = recorded


@pytest.mark.parametrize(
    "record",
    [
        {
            "agent": "grok-acp",
            "shape": "acp",
            "os_sandbox": {
                "requested": "unrecognised-profile",
                "profile": "unrecognised-profile",
                "enabled": True,
            },
        },
        {
            "agent": "codex",
            "shape": "bash",
            "os_sandbox": {
                "requested_profile": "unrecognised-profile",
                "supported_profile": "unrecognised-profile",
                "enforced_profile": "unrecognised-profile",
            },
        },
    ],
    ids=["acp", "dispatcher"],
)
def test_launchctl_guard_rejects_unknown_profile_records(monkeypatch, record):
    recorded = (
        support._RECORDED_DISPATCH_ID,
        support._RECORDED_ENFORCED_PROFILE,
        support._RECORDED_SANDBOX_ERROR,
    )
    probe_calls = []
    try:
        monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID", "unknown-profile-dispatch")
        monkeypatch.setattr(
            goalflight_ledger,
            "read_record",
            lambda _dispatch_id: record,
        )

        def broken_probe(*args, **kwargs):
            probe_calls.append((args, kwargs))
            return subprocess.CompletedProcess(args[0], 1, "", "")

        monkeypatch.setattr(subprocess, "run", broken_probe)
        support.capture_dispatch_sandbox_posture()
        error = support._RECORDED_SANDBOX_ERROR
        try:
            _require_launchctl()
        except pytest.skip.Exception as exc:
            pytest.fail(f"unknown sandbox profile incorrectly skipped: {exc}")
        except AssertionError as exc:
            assert error is not None
            assert str(exc) == error
        else:
            pytest.fail("unknown sandbox profile did not fail closed")
        assert probe_calls == []
    finally:
        (
            support._RECORDED_DISPATCH_ID,
            support._RECORDED_ENFORCED_PROFILE,
            support._RECORDED_SANDBOX_ERROR,
        ) = recorded


def test_submitted_ticket_uses_configured_admission_window(node_env):
    config, _executor, _runner, node = node_env
    node.admission = replace(config.admission, max_wait_seconds=0.2)

    record, _sha = _submit(
        node, config, "configured-admission-window", max_seats=0,
    )
    request = ci_node.read_json(Path(record["run_directory"]) / "request.json")
    assert request["queue_wait_seconds"] == pytest.approx(0.2)
    assert record["queue_wait_seconds"] == pytest.approx(0.2)

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        current = node.call("status", **key(record))
        completed = current.get("result")
        if isinstance(completed, dict) and completed.get("status") == "expired":
            break
        time.sleep(0.05)
    else:
        pytest.fail("resident ticket was not expired at the configured admission deadline")


def _expected_owner(record):
    return {name: record.get(name) for name in
            ("owner_host", "owner_pid", "owner_start_token", "owner_identity")}


def _wait_for_state(node, record, states, *, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        current = node.call("status", **key(record))
        if current["state"] in states:
            return current
        time.sleep(0.05)
    raise AssertionError(f"never reached {states}: {current}")


def _file_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(64 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _ticket_ref_exists(managed, repo, lease_id):
    mirror = managed / "repos" / repo / "mirror.git"
    ref = f"refs/goalflight/remote-ci/resident-bundle-bases/{lease_id}"
    result = subprocess.run(
        ["git", "--git-dir", str(mirror), "show-ref", "--verify", "--quiet", ref],
        check=False, capture_output=True, text=True,
    )
    if result.returncode not in (0, 1):
        raise AssertionError(result.stderr.strip() or "could not read ticket basis ref")
    return result.returncode == 0


def _upload_request(stream):
    return {
        "box": "box-a", "request_id": "interrupted-upload", "arm": "candidate",
        "repo": "test-repo", "owner": {"owner_identity": "upload-test"},
        "command": {"argv": [sys.executable, "-c", "pass"],
                    "env": {"GOALFLIGHT_REMOTE_CI_SHA": "a" * 40}, "timeout": 20},
        "candidate_bundle_stream": True, "candidate_bundle_size": 4,
        "candidate_bundle_sha256": hashlib.sha256(b"test").hexdigest(),
        "_candidate_bundle_stream": stream,
    }


def _deployed_v4_node():
    repo = Path(__file__).resolve().parents[2]
    legacy = {"__name__": "_legacy_remote_ci_node", "__file__": "v4-node.py"}
    exec(compile(_git(repo, "show", "afc14b57:scripts/goalflight_remote_ci_node.py"),
                 "v4-node.py", "exec"), legacy)
    legacy["cwd_intruders"] = lambda _paths: []
    return legacy


def test_cwd_snapshot_requires_complete_lsof_result(monkeypatch):
    rows = "p123\nn/elsewhere\n"
    cases = (
        (1, rows, ""),
        (0, rows, "lsof: no pwd entry for UID 501\n"),
        (0, "", ""),
    )
    for returncode, stdout, stderr in cases:
        monkeypatch.setattr(
            ci_node, "_run_command",
            lambda _argv, rc=returncode, out=stdout, err=stderr:
                subprocess.CompletedProcess([], rc, out, err),
        )
        assert ci_node.cwd_snapshot() is None


def test_cwd_snapshot_accepts_only_mount_stat_warnings(monkeypatch):
    rows = "p123\nn/elsewhere\n"
    warnings = (
        "lsof: WARNING: can't stat() smbfs file system /Volumes/data\n"
        "      Output information may be incomplete.\n"
        '      assuming "dev=36000007" from mount table\n'
    )
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda _argv: subprocess.CompletedProcess([], 0, rows, warnings),
    )
    assert ci_node.cwd_snapshot() == [(123, "/elsewhere")]


def test_cwd_guard_accepts_a_slow_known_clear_census(tmp_path, monkeypatch):
    run = tmp_path / "run"
    run.mkdir()
    clock = [100.0]
    monkeypatch.setattr(ci_node.time, "monotonic", lambda: clock[0])

    def slow_census():
        clock[0] += 10.0
        return []

    monkeypatch.setattr(ci_node, "cwd_snapshot", slow_census)
    assert ci_node._CwdSnapshotGuard().intruders([run]) == []


def test_release_rechecks_after_slow_result_preparation(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-one"
    run.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "draining", "token_index": 0,
    })
    outside = tmp_path / "outside"
    outside.mkdir()
    clock = [100.0]
    monkeypatch.setattr(ci_node.time, "monotonic", lambda: clock[0])
    census_calls = []
    events = []

    def census():
        census_calls.append(None)
        events.append("census")
        cwd = outside if len(census_calls) == 1 else run
        return [(os.getpid(), str(cwd))]

    monkeypatch.setattr(ci_node, "cwd_snapshot", census)
    guard = ci_node._CwdSnapshotGuard()
    assert guard.for_pass()

    append = ci_node.append_result
    finishes = []

    def slow_append(*args, **kwargs):
        events.append("append")
        clock[0] += 10.0
        finish = append(*args, **kwargs)
        finishes.append(finish)
        return finish

    monkeypatch.setattr(ci_node, "append_result", slow_append)
    released = ci_node._mark_released(
        managed, run, ci_node.read_json(run / "lease.json"), "completed",
        cwd_guard=guard,
    )

    assert released is None
    assert events[-2:] == ["append", "census"]
    assert ci_node.read_json(run / "lease.json")["state"] == "draining"
    assert len(census_calls) == 2
    row = ci_node.archived_run(managed, run.name)
    assert row["finish"] == finishes[-1]
    assert "lease" not in row


def test_immediate_scratch_cleanup_refuses_a_live_cwd(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    scratch = managed / "tmp" / "lease-one"
    scratch.mkdir(parents=True)
    run = managed / "runs" / "lease-one"
    run.mkdir(parents=True)
    lease = {"lease_id": run.name, "state": "draining", "token_index": 0}
    ci_node.write_json(run / "lease.json", lease)
    outside = tmp_path / "outside"
    outside.mkdir()
    current = scratch

    monkeypatch.setattr(
        ci_node, "cwd_snapshot",
        lambda: [(os.getpid(), str(current))],
    )
    monkeypatch.setattr(ci_node, "append_result", lambda *_args, **_kwargs: time.time())
    assert ci_node._mark_released(managed, run, lease, "completed") is None
    assert scratch.is_dir()
    assert ci_node.read_json(run / "lease.json")["state"] == "draining"

    current = outside
    assert ci_node._remove_run_scratch(managed, "lease-one")
    assert not scratch.exists()


def test_release_keeps_scratch_when_the_seat_cwd_is_live(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-one"
    slot = managed / "repos" / "test-repo" / "seats" / "s-01"
    scratch = managed / "tmp" / "lease-one"
    run.mkdir(parents=True)
    slot.mkdir(parents=True)
    scratch.mkdir(parents=True)
    lease = {
        "lease_id": run.name, "state": "draining", "slot": str(slot),
    }
    ci_node.write_json(run / "lease.json", lease)
    monkeypatch.setattr(
        ci_node, "cwd_snapshot", lambda: [(os.getpid(), str(slot))],
    )

    assert ci_node._mark_released(managed, run, lease, "completed") is None
    assert scratch.is_dir()
    assert ci_node.read_json(run / "lease.json")["state"] == "draining"


def test_tokenless_release_rechecks_seat_before_post_release_scratch_cleanup(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / "lease-one"
    slot = managed / "repos" / "test-repo" / "seats" / "s-01"
    scratch = managed / "tmp" / "lease-one"
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    slot.mkdir(parents=True)
    scratch.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "released", "slot": str(slot),
    })
    monkeypatch.setattr(
        ci_node, "cwd_snapshot", lambda: [(os.getpid(), str(slot))],
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: True)

    ci_node._release_holder(admission, run, {"lease_id": run.name}, None)

    assert scratch.is_dir()


def test_never_admitted_holder_release_does_not_census(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / "lease-queued"
    scratch = managed / "tmp" / "lease-queued"
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    scratch.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "queued",
    })
    monkeypatch.setattr(ci_node, "append_result", lambda *_args, **_kwargs: time.time())
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: True)
    monkeypatch.setattr(
        ci_node, "cwd_snapshot",
        lambda: pytest.fail("a never-admitted holder must not run a cwd census"),
    )

    ci_node._release_holder(admission, run, {"lease_id": run.name}, None)

    assert ci_node.read_json(run / "lease.json")["state"] == "released"
    assert not scratch.exists()


def test_node_lsof_stderr_allowlist_matches_shared_helper():
    mount_warnings = (
        "lsof: WARNING: can't stat() smbfs file system /Volumes/data\n"
        "      Output information may be incomplete.\n"
        '      assuming "dev=36000007" from mount table\n'
    )
    corpus = (
        "",
        mount_warnings,
        mount_warnings.encode(),
        "lsof: no pwd entry for UID 501\n",
        "lsof: WARNING: can't stat() process 424242: Permission denied\n",
        "      Output information may be incomplete.\n",
        '      assuming "dev=36000007" from mount table\n',
        mount_warnings + "lsof: unexpected diagnostic\n",
    )
    for stderr in corpus:
        assert ci_node._lsof_stderr_is_mount_stat_warnings_only(stderr) == (
            goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(stderr)
        )


def test_gc_never_splits_a_resident_pair_at_the_budget_boundary(
    tmp_path, monkeypatch,
):
    """runs/<id> and resident-results/<id> are one deletion: the per-pass cap
    either removes both or neither, so the retained body is never stranded."""
    managed = tmp_path / "managed"
    runs = managed / "runs"
    retained = managed / "resident-results"
    runs.mkdir(parents=True)
    retained.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    old = time.time() - 30 * 24 * 60 * 60
    indexed = {}
    ordinary = runs / "lease-a"
    ordinary.mkdir()
    (ordinary / "holder.lock").touch()
    ci_node.write_json(ordinary / "lease.json", {
        "lease_id": "lease-a", "state": "released", "run_directory": str(ordinary),
    })
    indexed["lease-a"] = old - 10
    original = runs / "lease-b"
    original.mkdir()
    body = retained / "lease-b"
    body.mkdir()
    for target in (original, body):
        (target / "holder.lock").touch()
        ci_node.write_json(target / "lease.json", {
            "lease_id": "lease-b", "state": "released", "run_directory": str(original),
            "resident_submission": True,
        })
    indexed["lease-b"] = old
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: (set(indexed), dict(indexed)),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda argv: subprocess.CompletedProcess(argv, 0, f"p{os.getpid()}\nn{outside}\n", ""),
    )
    # One ordinary body ahead of the pair, cap 2: the old code spent the
    # second unit on runs/<id> and stopped before resident-results/<id>.
    monkeypatch.setattr(ci_node, "MAX_GC_DELETIONS_PER_PASS", 2)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert not ordinary.exists()
    assert original.exists() == body.exists(), "resident pair split by the cap"


def test_gc_retries_a_resident_pair_when_retained_body_removal_fails(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    original = managed / "runs" / "lease-pair"
    body = managed / "resident-results" / "lease-pair"
    original.mkdir(parents=True)
    body.mkdir(parents=True)
    old = time.time() - 30 * 24 * 60 * 60
    for path in (original, body):
        (path / "holder.lock").touch()
        ci_node.write_json(path / "lease.json", {
            "lease_id": "lease-pair", "state": "released",
            "run_directory": str(original), "resident_submission": True,
        })
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: ({"lease-pair"}, {"lease-pair": old}),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda argv: subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{outside}\n", "",
        ),
    )
    real_rename = ci_node.os.rename
    rename_order = []
    fail_retained_once = [True]

    def fail_first_retained_move(path, target):
        path = Path(path)
        rename_order.append(path)
        if path == body and fail_retained_once[0]:
            fail_retained_once[0] = False
            raise PermissionError("retained body is temporarily busy")
        return real_rename(path, target)

    monkeypatch.setattr(ci_node.os, "rename", fail_first_retained_move)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert original.is_dir() and body.is_dir()
    assert rename_order[:2] == [original, body]
    assert rename_order[2] == (
        managed / ci_node.RESIDENT_PAIR_GC_ROOT / "lease-pair" / "original"
    )

    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert not original.exists() and not body.exists()
    assert rename_order[-2:] == [original, body]


def test_gc_recovers_a_resident_original_when_its_removal_fails_after_the_retained_body(
    tmp_path, monkeypatch,
):
    """A failed first rename leaves both resident body paths available to retry."""
    managed = tmp_path / "managed"
    original = managed / "runs" / "lease-pair"
    body = managed / "resident-results" / "lease-pair"
    original.mkdir(parents=True)
    body.mkdir(parents=True)
    old = time.time() - 30 * 24 * 60 * 60
    for path in (original, body):
        (path / "holder.lock").touch()
        ci_node.write_json(path / "lease.json", {
            "lease_id": "lease-pair", "state": "released",
            "run_directory": str(original), "resident_submission": True,
        })
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: ({"lease-pair"}, {"lease-pair": old}),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda argv: subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{outside}\n", "",
        ),
    )
    real_rename = ci_node.os.rename
    fail_original_once = [True]

    def fail_first_original_move(path, target):
        path = Path(path)
        if path == original and fail_original_once[0]:
            fail_original_once[0] = False
            raise PermissionError("original run directory is temporarily busy")
        return real_rename(path, target)

    monkeypatch.setattr(ci_node.os, "rename", fail_first_original_move)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert body.is_dir() and original.is_dir()

    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert not original.exists()


def test_gc_recovers_a_resident_pair_after_a_kill_between_renames(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    original = managed / "runs" / "lease-pair"
    body = managed / "resident-results" / "lease-pair"
    original.mkdir(parents=True)
    body.mkdir(parents=True)
    old = time.time() - 30 * 24 * 60 * 60
    for path in (original, body):
        (path / "holder.lock").touch()
        ci_node.write_json(path / "lease.json", {
            "lease_id": "lease-pair", "state": "released",
            "run_directory": str(original), "resident_submission": True,
        })
        ci_node.write_json(path / "result.json", {"returncode": 0})
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: ({"lease-pair"}, {"lease-pair": old}),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.setattr(
        ci_node, "_run_command",
        lambda argv: subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{outside}\n", "",
        ),
    )
    gc_lock_path = managed / ".remote-ci-run-gc.lock"

    child_pid = os.fork()
    if child_pid == 0:
        real_rename = ci_node.os.rename

        def kill_after_first_move(path, target):
            result = real_rename(path, target)
            if Path(path) == original:
                os._exit(73)
            return result

        ci_node.os.rename = kill_after_first_move
        gc_lock = ci_node.try_lock(gc_lock_path)
        if gc_lock is None:
            os._exit(74)
        ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
        os._exit(75)
    finished_pid, wait_status = os.waitpid(child_pid, 0)
    assert finished_pid == child_pid
    assert os.waitstatus_to_exitcode(wait_status) == 73

    transaction = managed / ci_node.RESIDENT_PAIR_GC_ROOT / "lease-pair"
    assert (transaction / "intent.json").is_file()
    assert (transaction / "original").is_dir()
    assert body.is_dir() and not original.exists()
    for root in (original.parent, body.parent):
        ci_node._gc_prune_trash(
            ci_node._gc_trash_parent(root), gc_class="run_body", apply=True,
            budget=[1024 * 1024], deadline=time.monotonic() + 5,
        )
    assert (transaction / "original").is_dir() and body.is_dir()

    gc_lock = ci_node.try_lock(gc_lock_path)
    assert gc_lock is not None
    try:
        ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    finally:
        gc_lock.close()
    assert not original.exists() and not body.exists()
    assert not transaction.exists()


def test_gc_refused_fresh_checks_still_spend_the_census_budget(
    tmp_path, monkeypatch,
):
    """Refusals must consume the per-pass budget, or a pass where every fresh
    check finds a live cwd would census once per body under the admission lock
    (the outage shape)."""
    managed = tmp_path / "managed"
    runs = managed / "runs"
    runs.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    indexed = {}
    for index in range(6):
        lease_id = f"lease-{index}"
        run = runs / lease_id
        run.mkdir()
        ci_node.write_json(run / "lease.json", {
            "lease_id": lease_id, "state": "released", "run_directory": str(run),
        })
        indexed[lease_id] = time.time() - 30 * 24 * 60 * 60
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: (set(indexed), dict(indexed)),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        if len(calls) == 1:
            body = f"p{os.getpid()}\nn{outside}\n"
        else:
            body = "".join(f"p{os.getpid()}\nn{run}\n" for run in runs.iterdir())
        return subprocess.CompletedProcess(argv, 0, body, "")

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert len(calls) <= 1 + ci_node.MAX_GC_DELETIONS_PER_PASS
    assert len(list(runs.iterdir())) == 6


def test_gc_uses_one_filter_census_and_caps_total_deletions_at_two(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    runs = managed / "runs"
    runs.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    indexed = {}
    for index in range(5):
        lease_id = f"lease-{index}"
        run = runs / lease_id
        run.mkdir()
        ci_node.write_json(run / "lease.json", {
            "lease_id": lease_id, "state": "released", "run_directory": str(run),
        })
        indexed[lease_id] = time.time() - 30 * 24 * 60 * 60
    scratch_root = managed / "tmp"
    scratch_root.mkdir()
    old = time.time() - ci_node.DEFAULT_REMOTE_RUN_TIMEOUT_SECONDS - 10
    for index in range(3):
        scratch = scratch_root / f"scratch-{index}"
        scratch.mkdir()
        os.utime(scratch, (old, old))
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: (set(indexed), dict(indexed)),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{outside}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)
    assert len(calls) == 1 + ci_node.MAX_GC_DELETIONS_PER_PASS
    assert len(list(runs.iterdir())) == 5 - ci_node.MAX_GC_DELETIONS_PER_PASS
    assert len(list(scratch_root.iterdir())) == 3


def test_gc_many_bodies_reuses_one_census_after_retention_filter(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    runs = managed / "runs"
    runs.mkdir(parents=True)
    old = time.time() - 30 * 24 * 60 * 60
    indexed = {}
    for index in range(40):
        lease_id = f"lease-{index}"
        run = runs / lease_id
        run.mkdir()
        ci_node.write_json(run / "lease.json", {
            "lease_id": lease_id, "state": "released", "run_directory": str(run),
        })
        indexed[lease_id] = old
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: (set(indexed), dict(indexed)),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    census_calls = []
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: (census_calls.append(1) or [(os.getpid(), str(outside))]))

    rows = ci_node.gc_run_bodies(managed, {"retain_max_count": 0}, False)

    assert len(census_calls) == 1
    assert len([row for row in rows if row["class"] == "ELIGIBLE"]) == 40


def test_gc_batch_census_keeps_body_with_live_cwd(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-live-cwd"
    run.mkdir(parents=True)
    old = time.time() - 30 * 24 * 60 * 60
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "released", "run_directory": str(run),
    })
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: ({run.name}, {run.name: old}),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args: True)
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: [(os.getpid(), str(run))])

    rows = ci_node.gc_run_bodies(managed, {"retain_max_count": 0}, False)

    assert any(row["class"] == "LIVE" and row["path"] == str(run) for row in rows)
    assert not any(row["class"] == "ELIGIBLE" for row in rows)


def test_gc_box_report_keeps_other_box_results_when_one_times_out():
    class Node:
        def __init__(self, result=None, error=None):
            self.result, self.error = result, error

        def call(self, operation, **_kwargs):
            assert operation == "gc"
            if self.error:
                raise self.error
            return self.result

    report = ci._gc_box_report({
        "slow": Node(error=ci.RemoteTransportTimeoutError("command timed out after 30s")),
        "healthy": Node(result=[
            {"class": "ELIGIBLE", "gc_class": "source_bundle",
             "bytes": 9, "path": "/runs/old/source.bundle"},
            {"class": "SCRATCH", "gc_class": "scratch",
             "bytes": 3, "path": "/tmp/old"},
        ]),
    }, apply=False)

    assert report == [
        {"box": "slow", "error": "command timed out after 30s"},
        {"box": "healthy", "rows": [
            {"class": "ELIGIBLE", "gc_class": "source_bundle",
             "bytes": 9, "path": "/runs/old/source.bundle"},
            {"class": "SCRATCH", "gc_class": "scratch",
             "bytes": 3, "path": "/tmp/old"},
        ], "would_free_bytes_by_class": {"scratch": 3, "source_bundle": 9}},
    ]


def test_resident_admit_tick_runs_bounded_gc_on_its_cadence(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    calls = []

    def gc_pass(_managed, _request, apply, **_kwargs):
        calls.append(apply)
        return [{"class": "ELIGIBLE", "gc_class": "source_bundle", "bytes": 7}]

    monkeypatch.setattr(ci_node, "gc_managed_runs", gc_pass)

    first = ci_node.admit_once(managed)
    second = ci_node.admit_once(managed)

    assert calls == [True]
    assert any("gc-freed={\"source_bundle\": 7}" in result
               for _ticket, result in first)
    assert not any("gc-freed=" in result for _ticket, result in second)


def test_gc_rechecks_before_deleting_when_a_process_enters_after_the_pass_census(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    runs = managed / "runs"
    runs.mkdir(parents=True)
    first = runs / "lease-a"
    second = runs / "lease-b"
    first.mkdir()
    second.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    indexed = {}
    for run in (first, second):
        ci_node.write_json(run / "lease.json", {
            "lease_id": run.name, "state": "released", "run_directory": str(run),
        })
        indexed[run.name] = time.time() - 30 * 24 * 60 * 60
    monkeypatch.setattr(
        ci_node, "_result_index_summary",
        lambda _managed: (set(indexed), dict(indexed)),
    )
    monkeypatch.setattr(ci_node, "prunable", lambda *_args, **_kwargs: True)
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        # One filtering census, then one fresh proof per candidate deletion.
        cwd = second if len(calls) == 3 else outside
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    ci_node.gc_run_bodies(managed, {}, True, cap_deletions=True)

    assert not first.exists()
    assert second.is_dir()
    assert len(calls) == 3


def test_gc_scratch_rechecks_before_deleting_when_a_process_enters(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    scratch = managed / "tmp" / "orphan"
    scratch.mkdir(parents=True)
    old = time.time() - ci_node.DEFAULT_REMOTE_RUN_TIMEOUT_SECONDS - 10
    os.utime(scratch, (old, old))
    outside = tmp_path / "outside"
    outside.mkdir()
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        cwd = scratch if len(calls) == 2 else outside
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    rows = ci_node.gc_run_bodies(managed, {}, True)

    assert scratch.is_dir()
    assert any(row.get("class") == "LIVE" and row.get("path") == str(scratch)
               for row in rows)
    assert len(calls) == 2


def test_reclaim_dead_prestart_caps_fresh_census_attempts_per_pass(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    runs = managed / "runs"
    runs.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    for index in range(5):
        run = runs / f"lease-{index}"
        slot = managed / "slots" / f"s-{index}"
        run.mkdir()
        slot.mkdir(parents=True)
        ci_node.write_json(run / "lease.json", {
            "lease_id": run.name, "state": "admitted", "slot": str(slot),
        })
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        if len(calls) > 1:
            return subprocess.CompletedProcess(argv, 1, "", "temporary lsof failure")
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{outside}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    released = ci_node.reclaim_dead_prestart(managed)
    assert released == []
    assert len(calls) == 1 + ci_node.MAX_OWNERSHIP_CENSUS_ATTEMPTS_PER_PASS
    assert all(ci_node.read_json(run / "lease.json")["state"] == "admitted"
               for run in runs.iterdir())


def test_refused_admitted_release_is_retried_on_the_next_pass(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    runs = managed / "runs"
    admission.mkdir(parents=True)
    runs.mkdir()
    run = runs / "lease-retry"
    slot = managed / "repos" / "test-repo" / "seats" / "s-01"
    run.mkdir()
    slot.mkdir(parents=True)
    holder_lock = ci_node.try_lock(run / "holder.lock")
    assert holder_lock is not None
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "admitted", "token_index": 0,
        "slot": str(slot),
    })
    outside = tmp_path / "outside"
    outside.mkdir()
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        cwd = run if len(calls) == 1 else outside
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    monkeypatch.setattr(ci_node, "append_result", lambda *_args, **_kwargs: time.time())
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: True)

    class Token:
        def close(self):
            pass

    ci_node._release_holder(admission, run, {"token_index": 0}, Token())
    assert ci_node.read_json(run / "lease.json")["state"] == "admitted"
    holder_lock.close()
    released = ci_node.reclaim_dead_prestart(managed)

    assert len(released) == 1
    assert ci_node.read_json(run / "lease.json")["state"] == "released"
    assert len(calls) == 3


def test_admit_once_releases_many_never_admitted_tickets_without_census(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    tickets = admission / "tickets"
    tickets.mkdir(parents=True)
    runs = managed / "runs"
    runs.mkdir()
    monkeypatch.setattr(
        ci_node, "awake_monotonic",
        lambda: ci_node.SUBMITTED_TICKET_TTL_SECONDS + 10,
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: True)
    census_calls = []
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: census_calls.append(None))

    count = 5
    for number in range(1, count + 1):
        run = runs / f"lease-{number}"
        run.mkdir()
        for name in ("stdout", "stderr"):
            (run / name).touch()
        ci_node.write_json(run / "owner.json", {"owner_identity": f"owner-{number}"})
        ci_node.write_json(run / "lease.json", {
            "lease_id": run.name, "lease_token": f"token-{number}",
            "state": "queued", "resident_submission": True,
            "ticket": number, "ticket_awake_started": 1,
            "ticket_boot_session": "test-boot", "repo": None,
        })
        (tickets / f"{number:020d}").touch()

    events = ci_node._admit_once(managed, boot_session="test-boot")

    assert [event for event in events if event[1] == "expired"] == [
        (number, "expired") for number in range(1, count + 1)
    ]
    assert all(ci_node.read_json(run / "lease.json")["state"] == "released"
               for run in runs.iterdir())
    assert census_calls == []


def test_run_holder_refreshes_production_census_before_reclaiming(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    root = managed / "admission"
    tickets = root / "tickets"
    runs = managed / "runs"
    tickets.mkdir(parents=True)
    runs.mkdir(parents=True)
    current = runs / "current"
    current.mkdir()
    current_state = {
        "lease_id": current.name, "lease_token": "token", "state": "queued",
        "ticket": 1, "destination_address": "127.0.0.1",
    }
    ci_node.write_json(current / "lease.json", current_state)
    ticket = tickets / "0001"
    ticket.touch()
    ticket_lock = ci_node.try_lock(ticket)
    holder_lock = ci_node.try_lock(current / "holder.lock")
    assert ticket_lock is not None and holder_lock is not None
    stale = runs / "stale"
    slot = managed / "slots" / "s-01"
    stale.mkdir()
    slot.mkdir(parents=True)
    ci_node.write_json(stale / "lease.json", {
        "lease_id": stale.name, "state": "admitted", "slot": str(slot),
    })
    outside = tmp_path / "outside"
    outside.mkdir()
    census_calls = []

    def run_lsof(argv):
        census_calls.append(argv)
        cwd = outside if len(census_calls) == 1 else slot
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    monkeypatch.setattr(ci_node.os, "setsid", lambda: None)
    monkeypatch.setattr(ci_node, "_submitted_ticket_runs", lambda _managed: {})
    monkeypatch.setattr(ci_node, "admission_queue_state", lambda _managed: None)
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args, **_kwargs: True)
    try:
        ci_node.run_holder(
            root, current, ticket, ticket_lock, holder_lock,
            {"queue_wait_seconds": 0, "poll_seconds": 0.01},
        )
    finally:
        ticket_lock.close()
        holder_lock.close()

    assert ci_node.read_json(stale / "lease.json")["state"] == "admitted"
    assert len(census_calls) >= 2


def test_holder_release_rechecks_under_lock_before_releasing(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / "lease-one"
    slot = managed / "slots" / "s-01"
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    slot.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "admitted", "token_index": 0,
        "slot": str(slot),
    })
    real_with_queue_lock = ci_node._with_queue_lock
    lock_calls = []

    def delayed_queue_lock(root, **kwargs):
        handle = real_with_queue_lock(root, **kwargs)
        lock_calls.append(root)
        return handle

    monkeypatch.setattr(ci_node, "_with_queue_lock", delayed_queue_lock)
    census_calls = []

    def run_lsof(argv):
        census_calls.append(argv)
        assert len(lock_calls) == 2
        cwd = run
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    class Token:
        def close(self):
            pass

    ci_node._release_holder(admission, run, {"token_index": 0}, Token())

    assert ci_node.read_json(run / "lease.json")["state"] == "admitted"
    assert len(census_calls) == 1


def test_finish_dead_workload_rechecks_prestart_after_lock_wait(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / "lease-one"
    slot = managed / "slots" / "s-01"
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    slot.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "admitted", "slot": str(slot),
    })
    real_with_queue_lock = ci_node._with_queue_lock
    lock_calls = []

    def delayed_queue_lock(root, **kwargs):
        handle = real_with_queue_lock(root, **kwargs)
        lock_calls.append(root)
        return handle

    monkeypatch.setattr(ci_node, "_with_queue_lock", delayed_queue_lock)
    census_calls = []

    def run_lsof(argv):
        census_calls.append(argv)
        assert len(lock_calls) == 2
        cwd = run
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    result = ci_node.finish_dead_workload(admission, run, {}, "operator-clear")

    assert result == {"status": "unknown"}
    assert ci_node.read_json(run / "lease.json")["state"] == "draining"
    assert len(census_calls) == 1


def test_holder_admission_pass_reuses_one_cwd_census_for_many_runs(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    root = managed / "admission"
    tickets = root / "tickets"
    runs = managed / "runs"
    tickets.mkdir(parents=True)
    runs.mkdir(parents=True)
    current = runs / "current"
    current.mkdir()
    ci_node.write_json(current / "lease.json", {
        "lease_id": "current", "lease_token": "token", "state": "queued",
        "ticket": 1, "destination_address": "127.0.0.1",
    })
    ticket = tickets / "0001"
    ticket.touch()
    ticket_lock = ci_node.try_lock(ticket)
    holder_lock = ci_node.try_lock(current / "holder.lock")
    assert ticket_lock is not None and holder_lock is not None
    for index in range(5):
        run = runs / f"stale-{index}"
        slot = managed / "slots" / f"s-{index}"
        run.mkdir()
        slot.mkdir(parents=True)
        ci_node.write_json(run / "lease.json", {
            "lease_id": run.name, "state": "admitted", "slot": str(slot),
        })
    monkeypatch.setattr(ci_node.os, "setsid", lambda: None)
    monkeypatch.setattr(ci_node, "_submitted_ticket_runs", lambda _managed: {})
    monkeypatch.setattr(ci_node, "admission_queue_state", lambda _managed: None)
    monkeypatch.setattr(
        ci_node, "_mark_released",
        lambda _managed, _run, lease, _reason, **_kwargs: lease,
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args, **_kwargs: True)
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, "p123\nn/elsewhere\n", "")

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    try:
        ci_node.run_holder(
            root, current, ticket, ticket_lock, holder_lock,
            {"queue_wait_seconds": 0, "poll_seconds": 0.01},
        )
    finally:
        ticket_lock.close()
        holder_lock.close()
    assert len(calls) == 1


def test_slot_candidates_share_one_cwd_census(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    seats = managed / "repos" / "repo" / "seats"
    candidate_paths = [seats / f"s-{index:02d}" for index in range(1, 6)]
    output = "".join(f"p{os.getpid()}\nn{path}\n" for path in candidate_paths)
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, output, "")

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    slot, lock = ci_node.lease_slot(
        managed, "repo", len(candidate_paths), {}, token_index=0,
    )
    assert slot is None
    assert lock is None
    assert len(calls) == 1


def test_slot_lease_rechecks_when_process_enters_after_candidate_census(
    tmp_path, monkeypatch,
):
    managed = tmp_path / "managed"
    slot = managed / "repos" / "repo" / "seats" / "s-01"
    outside = tmp_path / "outside"
    outside.mkdir()
    calls = []

    def run_lsof(argv):
        calls.append(argv)
        cwd = outside if len(calls) == 1 else slot
        return subprocess.CompletedProcess(
            argv, 0, f"p{os.getpid()}\nn{cwd}\n", "",
        )

    monkeypatch.setattr(ci_node, "_run_command", run_lsof)
    leased, lock = ci_node.lease_slot(
        managed, "repo", 1, {"lease_id": "lease-one"}, token_index=0,
    )
    assert leased is None
    assert lock is None
    assert len(calls) == 2
    marker = managed / "repos" / "repo" / "slot-meta" / "s-01.json"
    assert not marker.exists()


def _released_checkout_gc_case(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-old"
    run.mkdir(parents=True)
    slot = managed / "repos" / "repo" / "seats" / "s-01"
    checkout = slot / "checkout"
    checkout.mkdir(parents=True)
    (checkout / "tracked.txt").write_text("old checkout", encoding="utf-8")
    meta = slot.parent.parent / "slot-meta"
    meta.mkdir(parents=True)
    marker = meta / "s-01.json"
    ci_node.write_json(marker, {
        "state": "free", "lease_id": run.name,
        "checkout_basename": "checkout",
    })
    old = time.time() - ci_node.RELEASED_PAYLOAD_GRACE_SECONDS - 1
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "state": "released", "repo": "repo",
        "slot": str(slot), "checkout_basename": "checkout",
        "command_started": False, "released_at": old,
    })
    ci_node.write_json(run / "result.json", {"returncode": 0})
    (run / "holder.lock").touch()
    monkeypatch.setattr(
        ci_node, "_result_index_summary", lambda _managed, **_kwargs: ({run.name}, {run.name: old}),
    )

    class ClearCwdGuard:
        def intruders(self, *_args, **_kwargs):
            return []

    return managed, slot, checkout, marker, ClearCwdGuard()


def _run_released_checkout_gc(managed, guard):
    return ci_node._gc_released_checkouts(
        managed, "repo", [1024 * 1024], time.monotonic() + 5,
        apply=True, cwd_guard=guard,
    )


def test_released_checkout_gc_skips_a_slot_held_by_admission(tmp_path, monkeypatch):
    managed, slot, checkout, _marker, guard = _released_checkout_gc_case(
        tmp_path, monkeypatch,
    )
    slot_lock = ci_node.try_lock(
        slot.parent.parent / "slot-meta" / "s-01.lock",
    )
    assert slot_lock is not None
    try:
        _run_released_checkout_gc(managed, guard)
    finally:
        slot_lock.close()

    assert (checkout / "tracked.txt").read_text(encoding="utf-8") == "old checkout"


def test_admission_skips_a_slot_while_gc_holds_its_flock(tmp_path, monkeypatch):
    managed, _slot, checkout, _marker, guard = _released_checkout_gc_case(
        tmp_path, monkeypatch,
    )
    gc_inside_prune = threading.Event()
    release_gc = threading.Event()
    prune_target = ci_node._gc_prune_target

    def pause_prune(*args, **kwargs):
        gc_inside_prune.set()
        assert release_gc.wait(5)
        return prune_target(*args, **kwargs)

    monkeypatch.setattr(ci_node, "_gc_prune_target", pause_prune)
    with ThreadPoolExecutor(max_workers=1) as executor:
        gc_future = executor.submit(_run_released_checkout_gc, managed, guard)
        assert gc_inside_prune.wait(2)
        admission_lock = None
        try:
            admitted, admission_lock = ci_node.lease_slot(
                managed, "repo", 2, {"lease_id": "lease-new"},
                token_index=1, cwd_guard=guard,
            )
            assert admitted == checkout.parent.parent / "s-02"
        finally:
            release_gc.set()
            if admission_lock is not None:
                admission_lock.close()
        gc_future.result(timeout=3)

    assert not checkout.exists()


def test_concurrent_admission_and_checkout_gc_do_not_deadlock(tmp_path, monkeypatch):
    managed, slot, checkout, marker, guard = _released_checkout_gc_case(
        tmp_path, monkeypatch,
    )
    publish_entered = threading.Event()
    release_admission = threading.Event()
    publish = ci_node._publish_staged_json

    def pause_publish(temporary, target):
        if Path(target) == marker:
            publish_entered.set()
            assert release_admission.wait(5)
        return publish(temporary, target)

    monkeypatch.setattr(ci_node, "_publish_staged_json", pause_publish)
    with ThreadPoolExecutor(max_workers=2) as executor:
        admission = executor.submit(
            ci_node.lease_slot, managed, "repo", 1,
            {"lease_id": "lease-new", "checkout_basename": "checkout"},
            token_index=1, cwd_guard=guard,
        )
        assert publish_entered.wait(2)
        gc = executor.submit(_run_released_checkout_gc, managed, guard)
        try:
            gc.result(timeout=2)
        finally:
            release_admission.set()
        admitted, admission_lock = admission.result(timeout=3)
        admission_lock.close()

    assert admitted == slot
    assert (checkout / "tracked.txt").read_text(encoding="utf-8") == "old checkout"
    assert ci_node.read_json(marker)["lease_id"] == "lease-new"


@pytest.mark.parametrize("kill_point", ["before-upload", "mid-upload", "before-publish"])
def test_killed_upload_releases_provisional_basis_and_never_reserves_tokens(
    tmp_path, monkeypatch, kill_point,
):
    managed = tmp_path / "managed"
    root = managed / "admission"
    (root / "tickets").mkdir(parents=True)
    source, basis, _temporary = _test_source()
    mirror = managed / "repos" / "test-repo" / "mirror.git"
    mirror.parent.mkdir(parents=True)
    _git(source, "clone", "--mirror", str(source), str(mirror))
    bundle_path = tmp_path / "candidate.bundle"
    _git(source, "bundle", "create", str(bundle_path), "HEAD")
    bundle_bytes = bundle_path.read_bytes()
    checkpoint = tmp_path / "upload-checkpoint"
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(write_fd)

        def pause():
            checkpoint.touch()
            os.read(read_fd, 1)
            raise AssertionError("parent should kill the submitter at its checkpoint")

        class InterruptedStream:
            first = True

            def read(self, _size):
                if kill_point == "before-upload" or not self.first:
                    pause()
                self.first = False
                return b"te"

        stream = (io.BytesIO(bundle_bytes) if kill_point == "before-publish"
                  else InterruptedStream())
        if kill_point == "before-publish":
            rename = ci_node.Path.rename

            def pause_publish(path, target):
                if path.parent == managed / "uploads":
                    pause()
                return rename(path, target)

            ci_node.Path.rename = pause_publish
        request = {**_upload_request(stream), "basis_commit": basis}
        if kill_point == "before-publish":
            request.update(
                candidate_bundle_size=len(bundle_bytes),
                candidate_bundle_sha256=hashlib.sha256(bundle_bytes).hexdigest(),
            )
        ci_node._submit_ticket(managed, root, request, 1, "")
        os._exit(0)
    os.close(read_fd)
    try:
        deadline = time.monotonic() + 30
        while not checkpoint.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert checkpoint.exists(), f"submitter never reached {kill_point}"
        uploads = list(ci_node.iter_upload_dirs(managed))
        assert len(uploads) == 1
        upload = uploads[0]
        lease = ci_node.read_json(upload / "lease.json")
        assert _ticket_ref_exists(managed, "test-repo", upload.name)
        if kill_point == "before-publish":
            assert ci_node.locked(mirror.parent / "pool.lock")
        else:
            with ci_node._repo_pool_lock(managed, "test-repo") as (repo_root, lock_fd):
                result = ci_node._repo_gc_locked(
                    managed, "test-repo", repo_root, mirror, lock_fd,
                )
            assert result["status"] == "complete"
            assert _ticket_ref_exists(managed, "test-repo", upload.name)
        assert list(ci_node.iter_run_dirs(managed)) == []
        assert list((root / "tickets").iterdir()) == []
        assert ci_node.reserved_token_indexes(managed, token_pool_size=1) == (set(), None)
        monkeypatch.setattr(ci_node, "awake_monotonic", lambda:
                            lease["ticket_awake_started"] + ci_node.UPLOAD_TTL_SECONDS + 1)
        assert ci_node._gc_uploads(managed) == []  # A live upload owns its flock.
        assert upload.exists()
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
        pid = None
        assert _ticket_ref_exists(managed, "test-repo", upload.name) and upload.exists()
        with monkeypatch.context() as failure:
            failure.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: False)
            assert ci_node._gc_uploads(managed) == [(None, "upload-cleanup-deferred")]
            assert _ticket_ref_exists(managed, "test-repo", upload.name) and upload.exists()
        assert ci_node._gc_uploads(managed) == [(None, "upload-expired")]
        assert not upload.exists()
        assert not _ticket_ref_exists(managed, "test-repo", upload.name)
        assert ci_node.reserved_token_indexes(managed, token_pool_size=1) == (set(), None)
    finally:
        os.close(write_fd)
        if pid is not None:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)


def test_invalid_upload_digest_never_publishes_a_ticket(tmp_path):
    managed = tmp_path / "managed"
    root = managed / "admission"
    (root / "tickets").mkdir(parents=True)
    with pytest.raises(ValueError, match="digest mismatch"):
        ci_node._submit_ticket(managed, root, _upload_request(io.BytesIO(b"nope")), 1, "")
    assert list(ci_node.iter_run_dirs(managed)) == []
    assert list(ci_node.iter_upload_dirs(managed)) == []
    assert not (root / "sequence.json").exists()


def test_lease_less_private_upload_expires_by_awake_time(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    upload = managed / "uploads" / ("9" * 32)
    upload.mkdir(parents=True)
    clock = {"awake": 100.0}
    monkeypatch.setattr(ci_node, "awake_monotonic", lambda: clock["awake"])
    monkeypatch.setattr(ci_node.time, "time", lambda: 1_000_000.0)

    assert ci_node._gc_uploads(managed, boot_session="boot-one") == []
    marker = ci_node.read_json(upload / "upload-start.json")
    assert marker["ticket_awake_started"] == 100.0
    clock["awake"] = 100.5
    assert ci_node._gc_uploads(managed, boot_session="boot-one") == []
    clock["awake"] = 100.0 + ci_node.UPLOAD_TTL_SECONDS + 1
    assert ci_node._gc_uploads(managed, boot_session="boot-one") == [
        (None, "upload-expired"),
    ]
    assert not upload.exists()


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_submit_returns_before_execution_and_finishes_without_a_followup_node_call(
    node_env, tmp_path,
):
    _require_launchctl()
    config, executor, _runner, node = node_env
    node.call("list")  # Finish the node-helper preflight before measuring submit.
    before = len(executor.calls)
    result_file = tmp_path / "submitted.json"
    pid = os.fork()
    if pid == 0:
        try:
            values, sha = _submission_payload(
                config, "resident-offline",
                code="import time; time.sleep(3); print('2')",
            )
            try:
                started = time.monotonic()
                record = node.with_pinned_host("192.0.2.10").call("submit", **values)
                submit_seconds = time.monotonic() - started
            finally:
                values["candidate_bundle_path"].unlink(missing_ok=True)
            result_file.write_text(json.dumps({
                "record": record,
                "sha": sha,
                "submit_seconds": submit_seconds,
                "calls": executor.calls[before:],
            }), encoding="utf-8")
            os.kill(os.getpid(), signal.SIGKILL)
        except BaseException as exc:
            result_file.write_text(json.dumps({"error": str(exc)}), encoding="utf-8")
            os._exit(1)
    status = _waitpid_bounded(pid)
    assert os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGKILL
    submitted = json.loads(result_file.read_text(encoding="utf-8"))
    assert "error" not in submitted, submitted.get("error")
    record = submitted["record"]

    assert submitted["submit_seconds"] < 2.5
    assert submitted["calls"] == ["submit"]
    assert executor.calls[before:] == []
    stored = json.loads((Path(record["run_directory"]) / "command.json").read_text())
    assert stored["env"]["GOALFLIGHT_REMOTE_CI_SELF_CAP"] == "2"
    assert Path(record["run_directory"], "source.bundle").is_file()

    result_path = Path(record["run_directory"]) / "result.json"
    deadline = time.monotonic() + 30
    while not result_path.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert result_path.is_file(), "ticket did not run after the submit transport ended"
    result = json.loads(result_path.read_text())
    assert result["status"] == "completed"
    assert result["returncode"] == 0
    lease_path = Path(record["run_directory"]) / "lease.json"
    release_deadline = time.monotonic() + 30
    lease = ci_node.read_json(lease_path)
    while lease["state"] != "released" and time.monotonic() < release_deadline:
        time.sleep(0.05)
        lease = ci_node.read_json(lease_path)
    assert lease["state"] == "released"


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_submit_retries_are_idempotent_across_active_and_retained_tickets(node_env):
    _require_launchctl()
    config, executor, _runner, node = node_env
    values, _sha = _submission_payload(
        config, "resident-idempotent", code="import time; time.sleep(0.2)",
    )
    try:
        pinned_node = node.with_pinned_host("192.0.2.10")
        first = pinned_node.call("submit", **values)
        second = pinned_node.call("submit", **values)
        assert second["lease_id"] == first["lease_id"]
        assert second["ticket"] == first["ticket"]
        assert len([path for path in ci_node.iter_run_dirs(executor.root)
                    if ci_node.read_json(path / "lease.json").get("request_id")
                    == "resident-idempotent"]) == 1
        original_command = values["command"]
        values["command"] = {
            **original_command,
            "argv": [sys.executable, "-c", "print('different')"],
        }
        with pytest.raises(ci.RemoteSubmitRejectedError, match="different submitted ticket"):
            pinned_node.call("submit", **values)
        values["command"] = original_command
        _wait_for_state(node, first, {"released"})
        third = pinned_node.call("submit", **values)
        assert third["lease_id"] == first["lease_id"]
        assert third["ticket"] == first["ticket"]
    finally:
        values["candidate_bundle_path"].unlink(missing_ok=True)


@pytest.mark.parametrize("submitted_cap", ["0", "-1", "1.5", "many"])
def test_submit_rejects_invalid_worker_caps(node_env, submitted_cap):
    config, executor, _runner, node = node_env
    values, _sha = _submission_payload(config, f"bad-submit-cap-{submitted_cap}")
    values["command"]["env"]["GOALFLIGHT_REMOTE_CI_SELF_CAP"] = submitted_cap
    try:
        with pytest.raises(ci.RemoteSubmitRejectedError, match="positive integer"):
            node.with_pinned_host("192.0.2.10").call("submit", **values)
        assert not [path for path in ci_node.iter_run_dirs(executor.root)
                    if ci_node.read_json(path / "lease.json").get("request_id")
                    == values["request_id"]]
    finally:
        values["candidate_bundle_path"].unlink(missing_ok=True)


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_missing_sample_self_cap_clamps_resident_workload_to_one(node_env):
    _require_launchctl()
    config, executor, _runner, node = node_env
    values, _sha = _submission_payload(
        config, "resident-missing-sample-cap",
        code=("import os; print('workload-cap=' + "
              "os.environ['GOALFLIGHT_REMOTE_CI_SELF_CAP'])"),
    )
    try:
        record = node.with_pinned_host("192.0.2.10").call("submit", **values)
    finally:
        values["candidate_bundle_path"].unlink(missing_ok=True)
    released = _wait_for_state(node, record, {"released"})
    assert "self_cap" not in released["sample"]
    run = Path(record["run_directory"])
    assert "workload-cap=1\n" in (run / "stdout").read_text()
    assert ci_node.read_json(run / "command.json")["env"][
        "GOALFLIGHT_REMOTE_CI_SELF_CAP"
    ] == "1"


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_submit_streams_multi_megabyte_git_bundle(node_env, tmp_path):
    config, executor, _runner, node = node_env
    source = tmp_path / "multi-meg-source"
    _init_repo(source)
    with (source / "payload.bin").open("wb") as output:
        for _ in range(16):
            output.write(os.urandom(256 * 1024))
    _git(source, "add", "payload.bin")
    _git(source, "commit", "-m", "multi megabyte source")
    sha = _git(source, "rev-parse", "HEAD")
    bundle = tmp_path / "multi-meg.bundle"
    _git(source, "bundle", "create", str(bundle), "HEAD")
    assert bundle.stat().st_size > 2 * 1024 * 1024

    result = node.call(
        "submit",
        request_id="multi-meg-stream",
        arm="candidate",
        owner=RemoteRunner._owner(),
        repo=config.repo,
        max_concurrent_seats=1,
        checkout_basename=config.checkout_basename,
        command={
            "argv": [sys.executable, "-c", "pass"],
            "env": {"GOALFLIGHT_REMOTE_CI_SHA": sha},
            "timeout": 20,
        },
        candidate_bundle_path=bundle,
    )
    stored_bundle = Path(result["run_directory"]) / "source.bundle"
    assert stored_bundle.stat().st_size == bundle.stat().st_size
    assert _file_sha256(stored_bundle) == _file_sha256(bundle)
    assert "--stream-submit" in executor.remote_scripts[-1]
    assert str(bundle) not in executor.remote_scripts[-1]
    label = ci_node._job_label(result["lease_id"])
    node.call(
        "cancel", **key(result), expected_owner=_expected_owner(result),
    )
    assert ci_node._remove_job(label), f"could not remove test launchd job {label}"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        jobs = ci_node._launchctl_jobs()
        assert jobs is not None, "launchctl list became unobservable during cleanup"
        if label not in jobs:
            break
        time.sleep(0.05)
    else:
        raise AssertionError(f"launchd job remained after cancellation: {label}")


@pytest.mark.parametrize(("submitted_cap", "expected_cap"), [(8, 2), (1, 1)])
@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_resident_workload_clamps_self_cap_to_admission_sample(
    node_env, submitted_cap, expected_cap,
):
    _require_launchctl()
    config, executor, _runner, node = node_env
    admission = executor.root / "admission"
    admission.mkdir(parents=True, exist_ok=True)
    ci_node.write_json(admission / "caps.json", {"self_cap": 2})
    values, _sha = _submission_payload(
        config, f"resident-cap-{submitted_cap}",
        code=("import os; print('workload-cap=' + "
              "os.environ['GOALFLIGHT_REMOTE_CI_SELF_CAP'])"),
    )
    values["command"]["env"]["GOALFLIGHT_REMOTE_CI_SELF_CAP"] = str(submitted_cap)
    try:
        record = node.with_pinned_host("192.0.2.10").call("submit", **values)
    finally:
        values["candidate_bundle_path"].unlink(missing_ok=True)
    released = _wait_for_state(node, record, {"released"})
    assert released["sample"]["self_cap"] == 2
    run = Path(record["run_directory"])
    assert ci_node.read_json(run / "result.json")["returncode"] == 0
    assert f"workload-cap={expected_cap}\n" in (run / "stdout").read_text()
    assert ci_node.read_json(run / "command.json")["env"][
        "GOALFLIGHT_REMOTE_CI_SELF_CAP"
    ] == str(expected_cap)


def test_submit_bundle_limit_raises_typed_error_before_transport(
    node_env, tmp_path, monkeypatch,
):
    config, executor, _runner, node = node_env
    values, _sha = _submission_payload(config, "oversized-stream")
    bundle_path = values["candidate_bundle_path"]
    try:
        monkeypatch.setattr(ci, "MAX_SUBMIT_BUNDLE_BYTES", 1)
        before = len(executor.calls)
        with pytest.raises(ci.RemoteCIBundleTooLargeError, match="candidate bundle exceeds"):
            node.with_pinned_host("192.0.2.10").call("submit", **values)
        assert len(executor.calls) == before
    finally:
        bundle_path.unlink(missing_ok=True)


@pytest.mark.parametrize(
    ("load1", "busy", "max_seats", "decision"),
    [
        (0, 0.0, 0, "project-cap"),
        (40, 0.96, 1, "saturated"),
    ],
)
def test_submitted_ticket_waits_for_project_cap_and_saturation_gate(
    node_env, load1, busy, max_seats, decision,
):
    config, executor, _runner, node = node_env
    executor.load1 = load1
    executor.cpu_busy_fraction = busy
    record, _sha = _submit(node, config, f"resident-{decision}", max_seats=max_seats)

    audit = Path(executor.root) / "admission" / "audit.log"
    deadline = time.monotonic() + 5
    while (not audit.exists() or decision not in audit.read_text()) and time.monotonic() < deadline:
        time.sleep(0.05)
    status = node.call("status", **key(record))
    assert status["state"] == "queued"
    assert decision in audit.read_text()
    assert (Path(record["run_directory"]) / "command.json").is_file()

    cancelled = node.call("cancel", **key(record), expected_owner=_expected_owner(record))
    assert cancelled["status"] == "cancelled"


def test_mixed_v4_v5_ticket_queue_stays_numeric_and_admitter_does_not_double_start(
    node_env, tmp_path,
):
    config, _executor, _runner, node = node_env
    managed = node.box.managed_run_directory
    admission = managed / "admission"
    tickets = admission / "tickets"
    tickets.mkdir(parents=True, exist_ok=True)
    ci_node.write_json(admission / "policy.json", {
        "p_cores": node.box.p_cores,
        "token_pool_size": node.box.token_pool_size,
    })
    ci_node.write_json(admission / "sequence.json", 1)

    legacy_id = "1" * 32
    legacy_run = managed / "runs" / legacy_id
    legacy_run.mkdir(parents=True)
    for name in ("stdout", "stderr"):
        (legacy_run / name).touch()
    owner = RemoteRunner._owner()
    ci_node.write_json(legacy_run / "owner.json", owner)
    ci_node.write_json(legacy_run / "lease.json", {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": legacy_id,
        "lease_token": "v4-lease-token",
        "box": node.box.name,
        "managed_run_directory": str(managed),
        "run_directory": str(legacy_run),
        "state": "queued",
        "ticket": 1,
        "request_id": "old-v4-request",
        "arm": "candidate",
        "repo": config.repo,
        "max_concurrent_seats": 1,
    })
    legacy_ticket = tickets / f"{1:020d}"
    legacy_lock = ci_node.try_lock(legacy_ticket)
    assert legacy_lock is not None

    record, _sha = _submit(node, config, "new-v5-request", max_seats=1)
    v5_ticket = tickets / f"{record['ticket']:020d}"
    assert sorted(path.name for path in tickets.iterdir()) == [
        f"{1:020d}", f"{record['ticket']:020d}",
    ]
    assert all(path.name.isdecimal() for path in tickets.iterdir())
    assert ci_node.locked(legacy_ticket)
    assert ci_node.locked(v5_ticket), "v4 queue scanning could mistake the v5 ticket as stale"

    # The deployed v4 scan parses each live queue name as an integer; a locked
    # v5 ticket remains a normal numbered ticket and is left in FIFO order.
    v4_waiting = [path for path in sorted(tickets.iterdir()) if ci_node.locked(path)]
    assert [int(path.name) for path in v4_waiting] == [1, record["ticket"]]

    status = node.call("status", **key(record))
    pid = int(status["remote_run"]["pid"])
    os.kill(pid, signal.SIGKILL)
    holder_lock = Path(record["run_directory"]) / "holder.lock"
    deadline = time.monotonic() + 5
    while ci_node.locked(holder_lock) and time.monotonic() < deadline:
        time.sleep(0.02)
    assert not ci_node.locked(holder_lock)

    outcomes = tmp_path / "admitter-outcomes"
    outcomes.mkdir()
    start_gate = tmp_path / "start-admitter-race"
    pids = []
    start_deadline = time.monotonic() + 5.0
    cancel_attempted = False
    try:
        for attempt in range(2):
            pid = os.fork()
            if pid == 0:
                try:
                    while not start_gate.exists():
                        remaining = start_deadline - time.monotonic()
                        if remaining <= 0:
                            os._exit(2)
                        time.sleep(min(0.005, remaining))
                    result = ci_node.admit_once(managed)
                    (outcomes / str(attempt)).write_text(json.dumps(result), encoding="utf-8")
                    os._exit(0)
                except BaseException:
                    os._exit(1)
            pids.append(pid)
        start_gate.touch()
        for pid in pids:
            status = _waitpid_bounded(pid)
            assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
        passes = [
            json.loads((outcomes / str(attempt)).read_text(encoding="utf-8"))
            for attempt in range(2)
        ]
        started = sum(
            1 for events in passes for ticket, result in events
            if ticket == record["ticket"] and result == "holder-started"
        )
        assert started == 1
        assert ci_node.locked(v5_ticket)

        cancelled = node.call("cancel", **key(record), expected_owner=_expected_owner(record))
        cancel_attempted = True
        assert cancelled["status"] == "cancelled"
        assert legacy_ticket.exists() and ci_node.locked(legacy_ticket)
    finally:
        cleanup_errors = []
        for pid in pids:
            # The test owns each direct fork child. Remove it even when an
            # assertion or the gate wait fails; ticket cancellation above
            # owns any detached run-holder process it may have started.
            while True:
                try:
                    reaped, _status = os.waitpid(pid, os.WNOHANG)
                    break
                except InterruptedError:
                    continue
                except (ProcessLookupError, ChildProcessError):
                    reaped = pid
                    break
                except OSError as exc:
                    cleanup_errors.append(f"child wait probe for {pid}: {exc}")
                    reaped = 0
                    break
            if reaped:
                continue
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError as exc:
                if not isinstance(exc, ProcessLookupError):
                    cleanup_errors.append(f"child termination for {pid}: {exc}")
            try:
                _waitpid_bounded(pid, timeout=5)
            except AssertionError as exc:
                cleanup_errors.append(str(exc))
        if not cancel_attempted:
            try:
                node.call("cancel", **key(record), expected_owner=_expected_owner(record))
            except Exception as exc:
                cleanup_errors.append(f"ticket cancellation: {exc}")
        legacy_lock.close()
        legacy_ticket.unlink(missing_ok=True)
        shutil.rmtree(legacy_run, ignore_errors=True)
        if cleanup_errors:
            raise AssertionError("forked admitter cleanup failed: " + "; ".join(cleanup_errors))


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_ticket_basis_hold_survives_repo_gc_and_releases_on_cancel_and_finish(node_env):
    _require_launchctl()
    config, executor, _runner, node = node_env
    seeded = _wait_for_state(node, enqueue(node, "basis-seed"), {"admitted"})
    start(node, seeded, "pass")
    _wait_for_state(node, seeded, {"released"})
    basis = node.call("bundle-basis", repo=config.repo)["commit"]
    assert basis

    queued, _sha = _submit(
        node, config, "basis-cancel", max_seats=0, basis_commit=basis,
    )
    assert _ticket_ref_exists(executor.root, config.repo, queued["lease_id"])
    repo_root = executor.root / "repos" / config.repo
    mirror = repo_root / "mirror.git"
    with ci_node._repo_pool_lock(executor.root, config.repo) as (_repo_root, lock_fd):
        gc_result = ci_node._repo_gc_locked(
            executor.root, config.repo, repo_root, mirror, lock_fd,
        )
    assert gc_result["status"] == "complete"
    assert _ticket_ref_exists(executor.root, config.repo, queued["lease_id"])
    assert subprocess.run(
        ["git", "--git-dir", str(mirror), "cat-file", "-e", f"{basis}^{{commit}}"],
        check=False,
    ).returncode == 0

    cancelled = node.call("cancel", **key(queued), expected_owner=_expected_owner(queued))
    assert cancelled["status"] == "cancelled"
    assert not _ticket_ref_exists(executor.root, config.repo, queued["lease_id"])

    finished, _sha = _submit(
        node, config, "basis-finish", max_seats=1, basis_commit=basis,
    )
    finished = _wait_for_state(node, finished, {"released"})
    # _mark_released publishes state=released, drops the queue lock, then
    # _release_bundle_basis_pin takes the pool lock and deletes the ref.
    pin_deadline = time.monotonic() + ci_node.POOL_LOCK_OPERATION_TIMEOUT_SECONDS
    while (_ticket_ref_exists(executor.root, config.repo, finished["lease_id"])
           and time.monotonic() < pin_deadline):
        time.sleep(0.02)
    assert not _ticket_ref_exists(executor.root, config.repo, finished["lease_id"]), (
        "resident bundle-basis pin still present "
        f"{ci_node.POOL_LOCK_OPERATION_TIMEOUT_SECONDS:g}s after the ticket reached released"
    )


def test_basis_pin_is_present_at_released_until_pin_release_runs(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    lease_id = "f" * 32
    run = managed / "runs" / lease_id
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    source, basis, _temporary = _test_source()
    repo = "test-repo"
    mirror = managed / "repos" / repo / "mirror.git"
    mirror.parent.mkdir(parents=True)
    _git(source, "clone", "--mirror", str(source), str(mirror))
    ci_node.write_json(run / "lease.json", {
        "lease_id": lease_id, "lease_token": "lease-token",
        "repo": repo, "state": "running", "resident_submission": True,
        "pending_result": {"status": "completed", "returncode": 0},
    })
    ci_node.write_json(run / "owner.json", {"owner_identity": "pin-race"})
    assert ci_node.pin_bundle_basis(
        managed, repo, lease_id, "lease-token", basis_commit=basis,
    ) == basis.lower()
    assert _ticket_ref_exists(managed, repo, lease_id)

    release_entered = threading.Event()
    continue_release = threading.Event()
    real_release = ci_node._release_bundle_basis_pin

    def delayed_pin_release(managed_root, lease):
        release_entered.set()
        assert continue_release.wait(20), (
            "the injection timed out: pin-release hold gave up before the test "
            "signalled continuation"
        )
        return real_release(managed_root, lease)

    monkeypatch.setattr(ci_node, "clear_tree", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(ci_node, "cwd_intruders", lambda _paths, **_kwargs: [])
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", delayed_pin_release)
    with ThreadPoolExecutor(max_workers=1) as pool:
        finishing = pool.submit(
            ci_node.finish_dead_workload, admission, run, {}, "operator-clear",
        )
        try:
            assert release_entered.wait(2), "pin release never started"
            assert ci_node.read_json(run / "lease.json")["state"] == "released"
            assert _ticket_ref_exists(managed, repo, lease_id)
        finally:
            continue_release.set()
        pin_deadline = time.monotonic() + ci_node.POOL_LOCK_OPERATION_TIMEOUT_SECONDS
        while (_ticket_ref_exists(managed, repo, lease_id)
               and time.monotonic() < pin_deadline):
            time.sleep(0.02)
        assert not _ticket_ref_exists(managed, repo, lease_id), (
            "resident bundle-basis pin still present "
            f"{ci_node.POOL_LOCK_OPERATION_TIMEOUT_SECONDS:g}s after the ticket reached released"
        )
        assert finishing.result(timeout=5)["status"] == "cleared"


@pytest.mark.parametrize("pre_admission_state", ["queued", "submitting", "uploading"])
@pytest.mark.parametrize("queue_wait", [None, 0.25, 2 * ci_node.SUBMITTED_TICKET_TTL_SECONDS])
def test_ticket_expiration_and_wall_clock_jump_use_awake_time(tmp_path, monkeypatch, pre_admission_state, queue_wait):
    state = {
        "ticket_awake_started": 100.0,
        "ticket_boot_session": "boot-one",
    }
    monkeypatch.setattr(ci_node.time, "time", lambda: 100.0 + 3600)
    monkeypatch.setattr(ci_node, "awake_monotonic", lambda: 101.0)
    expired, reset = ci_node.submitted_ticket_expired(state, boot_session="boot-one")
    assert not expired and not reset

    managed = tmp_path / "managed"
    admission = managed / "admission"
    tickets = admission / "tickets"
    run = managed / "runs" / ("2" * 32)
    tickets.mkdir(parents=True)
    run.mkdir(parents=True)
    for name in ("stdout", "stderr"):
        (run / name).touch()
    ci_node.write_json(admission / "policy.json", {"p_cores": 4, "token_pool_size": 1})
    ci_node.write_json(run / "owner.json", {"owner_identity": "test-owner"})
    ci_node.write_json(run / "lease.json", {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": run.name,
        "lease_token": "lease-token",
        "box": "box-a",
        "managed_run_directory": str(managed),
        "run_directory": str(run),
        "state": pre_admission_state,
        "ticket": 1,
        "request_id": "abandoned",
        "arm": "candidate",
        "repo": "test-repo",
        "max_concurrent_seats": 1,
        "resident_submission": True,
        "ticket_awake_started": 1.0,
        "queue_wait_seconds": queue_wait,
        "ticket_boot_session": "boot-one",
    })
    ci_node.write_json(run / "request.json", {"resident_submission": True})
    ci_node.write_json(run / "command.json", {})
    (tickets / f"{1:020d}").touch()

    assert ci_node.reserved_token_indexes(managed, token_pool_size=1) == (set(), None)

    budget = queue_wait if queue_wait is not None else ci_node.SUBMITTED_TICKET_TTL_SECONDS
    monkeypatch.setattr(ci_node, "awake_monotonic", lambda: 1.0 + budget)
    events = ci_node._admit_once(managed, boot_session="boot-one")
    assert (1, "expired") in events
    assert ci_node.read_json(run / "lease.json")["state"] == "released"
    assert ci_node.read_json(run / "result.json")["status"] == "expired"
    assert not (tickets / f"{1:020d}").exists()


def test_admitter_single_instance_flock(tmp_path):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    admission.mkdir(parents=True)
    first = ci_node.try_lock(admission / "admit-loop.lock")
    assert first is not None
    assert ci_node.admit_once(managed) == [(None, "already-running")]
    first.close()
    assert ci_node.admit_once(managed) == []


def test_admitter_queue_lock_wait_is_bounded(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    admission.mkdir(parents=True)
    queue_lock = (admission / "queue.lock").open("a+")
    ci_node.fcntl.flock(queue_lock, ci_node.fcntl.LOCK_EX)
    monkeypatch.setattr(ci_node, "POOL_LOCK_OPERATION_TIMEOUT_SECONDS", 0.05)
    started = time.monotonic()
    try:
        with pytest.raises(ci_node.SetupDeadlineExceeded, match="queue lock"):
            ci_node._admit_once(managed)
    finally:
        queue_lock.close()

    assert time.monotonic() - started < 1


@pytest.mark.parametrize("churn_value", ["error", None])
def test_admission_pass_contains_a_lease_read_race_per_ticket(
        tmp_path, monkeypatch, churn_value):
    managed = tmp_path / "managed"
    tickets = managed / "admission" / "tickets"
    tickets.mkdir(parents=True)
    runs = []
    for number in (1, 2):
        run = managed / "runs" / (str(number) * 32)
        run.mkdir(parents=True)
        runs.append(run)
        ci_node.write_json(run / "lease.json", {
            "state": "queued", "resident_submission": True, "ticket": number,
            "ticket_awake_started": ci_node.awake_monotonic(),
            "ticket_boot_session": "test-boot",
        })
        ci_node.write_json(run / "request.json", {"resident_submission": True})
        ci_node.write_json(run / "command.json", {})
        (tickets / f"{number:020d}").touch()

    real_read_json = ci_node.read_json
    reads = {}

    def churn(path):
        path = Path(path)
        if path == runs[0] / "lease.json":
            reads[path] = reads.get(path, 0) + 1
            if reads[path] == 2:
                if churn_value is None:
                    return None
                raise ValueError("lease changed after queue enumeration")
        return real_read_json(path)

    monkeypatch.setattr(ci_node, "read_json", churn)
    monkeypatch.setattr(ci_node, "_fork_run_holder", lambda *_args, **_kwargs: 0)
    events = ci_node._admit_once(managed, boot_session="test-boot")
    assert any(number == 1 and result.startswith("lease-unreadable:")
               for number, result in events)
    assert (2, "holder-start-failed") in events
    assert (tickets / f"{1:020d}").exists()
    ci_node.write_json(runs[0] / "lease.json", {
        "state": "queued", "resident_submission": True, "ticket": 1,
        "ticket_awake_started": ci_node.awake_monotonic(),
        "ticket_boot_session": "test-boot",
    })
    retry_events = ci_node._admit_once(managed, boot_session="test-boot")
    assert (1, "holder-start-failed") in retry_events


def test_token_census_treats_disappeared_and_corrupt_runs_as_item_scoped(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run = managed / "runs" / ("a" * 32)
    run.mkdir(parents=True)
    # Directory enumeration followed by the real read observes the missing file.
    (run / "lease.json").unlink(missing_ok=True)
    assert ci_node.reserved_token_indexes(managed, token_pool_size=3) == (set(), None)
    (run / "lease.json").write_text("null", encoding="utf-8")
    marker = managed / "repos" / "project-a" / "slot-meta" / "s-01.json"
    marker.parent.mkdir(parents=True)
    marker.write_text(json.dumps({"state": "leased", "lease_id": run.name}),
                      encoding="utf-8")
    other = managed / "runs" / ("b" * 32)
    other.mkdir()
    (other / "lease.json").write_text("{", encoding="utf-8")
    reserved, reason = ci_node.reserved_token_indexes(managed, token_pool_size=3)
    assert reserved == {0, 1}
    assert reason == "unknown-token-ownership"


def test_repo_gc_refuses_unattributed_corrupt_lease(tmp_path):
    managed = tmp_path / "managed"
    repo_root = managed / "repos" / "project-a"
    (repo_root / "bases").mkdir(parents=True)
    mirror = repo_root / "mirror.git"
    mirror.mkdir()
    unrelated = managed / "runs" / ("c" * 32)
    unrelated.mkdir(parents=True)
    (unrelated / "lease.json").write_text("{", encoding="utf-8")
    result = ci_node._repo_gc_locked(
        managed, "project-a", repo_root, mirror, None,
    )
    assert result["status"] == "skipped"


def test_legacy_slot_cleanup_refuses_unattributed_corrupt_lease(tmp_path):
    managed = tmp_path / "managed"
    legacy = managed / "repos" / "project-a" / "slots"
    (legacy / "s-01").mkdir(parents=True)
    unrelated = managed / "runs" / ("d" * 32)
    unrelated.mkdir(parents=True)
    (unrelated / "lease.json").write_text("{", encoding="utf-8")

    result = ci_node.cleanup_legacy_slots(managed, "project-a", apply=True)
    assert result["status"] == "unknown"
    assert (legacy / "s-01").is_dir()


def test_repo_gc_keeps_generation_and_pin_for_sidecar_attributed_corrupt_lease(node_env, tmp_path):
    _config, executor, _runner, node = node_env
    source = tmp_path / "pool-source"
    source.mkdir()
    subprocess.run(["git", "-C", str(source), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(source), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(source), "config", "user.email", "test@example.invalid"], check=True)
    (source / "file").write_text("content", encoding="utf-8")
    subprocess.run(["git", "-C", str(source), "add", "file"], check=True)
    subprocess.run(["git", "-C", str(source), "commit", "-qm", "base"], check=True)
    basis = subprocess.run(
        ["git", "-C", str(source), "rev-parse", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    repo_root = executor.root / "repos" / _config.repo
    mirror = repo_root / "mirror.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(mirror)], check=True)
    bases = repo_root / "bases"
    (bases / basis).mkdir(parents=True)
    (bases / "current").write_text(basis + "\n", encoding="ascii")
    subprocess.run([
        "git", "--git-dir", str(mirror), "update-ref",
        "refs/goalflight/remote-ci/basis", basis,
    ], check=True)

    submitted, _sha = _submit(
        node, _config, "corrupt-gc-ticket", max_seats=0, basis_commit=basis,
    )
    run = Path(submitted["run_directory"])
    request_sidecar = ci_node.read_json(run / "request.json")
    upload_sidecar = ci_node.read_json(run / "upload-start.json")
    assert request_sidecar["repo"] == _config.repo
    assert request_sidecar["basis_commit"] == basis
    assert upload_sidecar["repo"] == _config.repo
    assert "base_generation" not in request_sidecar

    original_lease = ci_node.read_json(run / "lease.json")
    (run / "lease.json").write_text("null", encoding="utf-8")
    repo_root = executor.root / "repos" / _config.repo
    mirror = repo_root / "mirror.git"
    generation = repo_root / "bases" / basis
    pin = f"refs/goalflight/remote-ci/resident-bundle-bases/{submitted['lease_id']}"
    try:
        with ci_node._repo_pool_lock(executor.root, _config.repo) as (locked_root, lock_fd):
            result = ci_node._repo_gc_locked(
                executor.root, _config.repo, locked_root, mirror, lock_fd,
            )
        assert result["status"] == "skipped"
        assert (bases / basis).is_dir()
        assert subprocess.run(
            ["git", "--git-dir", str(mirror), "show-ref", "--verify", pin],
            check=False, capture_output=True,
        ).returncode == 0
    finally:
        ci_node.write_json(run / "lease.json", original_lease)


def test_non_object_leases_do_not_interrupt_healthy_queue_readers(node_env, request):
    config, executor, _runner, node = node_env
    healthy, _sha = _submit(
        node, config, "healthy-next-to-corrupt-leases", max_seats=0,
    )
    managed = executor.root
    for lease_id, contents in (("a" * 32, "null"), ("b" * 32, "[]")):
        run = managed / "runs" / lease_id
        run.mkdir(parents=True)
        (run / "lease.json").write_text(contents, encoding="utf-8")
        ci_node.write_json(run / "request.json", {
            "resident_submission": True,
            "request_id": f"unrelated-{lease_id[0]}",
            "arm": "candidate",
        })
    request.addfinalizer(lambda: [
        shutil.rmtree(managed / "runs" / lease_id, ignore_errors=True)
        for lease_id in ("a" * 32, "b" * 32)
    ])

    assert ci_node.reclaim_dead_prestart(managed) == []
    (managed / "results" / "index.jsonl").parent.mkdir(parents=True, exist_ok=True)
    (managed / "results" / "index.jsonl").write_text("", encoding="utf-8")
    gc_rows = ci_node.gc_run_bodies(managed, {}, True)
    assert {row["path"] for row in gc_rows if row["class"] == "UNKNOWN"} >= {
        str(managed / "runs" / ("a" * 32)), str(managed / "runs" / ("b" * 32)),
    }

    enqueued = enqueue(node, "enqueue-after-corrupt-leases")
    rows = node.call("list")
    assert {row["lease_id"] for row in rows if row["state"] == "UNREADABLE"} >= {
        "a" * 32, "b" * 32,
    }
    assert node.call("status", **key(healthy))["state"] == "queued"
    assert enqueued["lease_id"]


def test_find_submission_does_not_ignore_unreadable_matching_run(tmp_path):
    managed = tmp_path / "managed"
    run = managed / "runs" / ("f" * 32)
    run.mkdir(parents=True)
    (run / "lease.json").write_text("null", encoding="utf-8")
    ci_node.write_json(run / "request.json", {
        "resident_submission": True, "request_id": "duplicate", "arm": "candidate",
    })
    with pytest.raises(ValueError, match="may match this request"):
        ci_node._find_submission(managed, "duplicate", "candidate")


def test_recovered_holder_does_not_keep_admitter_singleton_lock(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    (admission / "tickets").mkdir(parents=True)
    run = managed / "runs" / ("4" * 32)
    run.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "state": "queued", "resident_submission": True, "ticket": 1,
        "ticket_awake_started": ci_node.awake_monotonic(),
        "ticket_boot_session": ci_node._boot_session_id(),
    })
    ci_node.write_json(run / "request.json", {"resident_submission": True})
    ci_node.write_json(run / "command.json", {})
    child_file = tmp_path / "holder-pid"

    def holder(*_args):
        ci_node.write_json(child_file, os.getpid())
        while True:
            time.sleep(0.05)

    monkeypatch.setattr(ci_node, "run_holder", holder)
    assert (1, "holder-started") in ci_node.admit_once(managed)
    deadline = time.monotonic() + 10
    while not child_file.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert child_file.exists()
    pid = ci_node.read_json(child_file)
    try:
        assert ci_node.locked(run / "holder.lock")
        replacement = ci_node.try_lock(admission / "admit-loop.lock")
        assert replacement is not None, "surviving holder inherited the singleton flock"
        replacement.close()
        assert ci_node.admit_once(managed) == []
    finally:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)


def test_admit_loop_reaps_finished_recovery_holders(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    (admission / "tickets").mkdir(parents=True)
    run = managed / "runs" / ("5" * 32)
    run.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "state": "queued", "resident_submission": True, "ticket": 1,
        "ticket_awake_started": ci_node.awake_monotonic(),
        "ticket_boot_session": ci_node._boot_session_id(),
    })
    ci_node.write_json(run / "request.json", {"resident_submission": True})
    ci_node.write_json(run / "command.json", {})
    monkeypatch.setattr(ci_node, "pin_managed_root", lambda path: path)
    monkeypatch.setattr(ci_node, "run_holder", lambda *_args: None)
    admit_once = ci_node._admit_once
    pause = time.sleep
    children = []
    remaining = []

    class StopLoop(BaseException):
        pass

    def admission_pass(*args, **kwargs):
        if children:
            remaining.extend(kwargs["holder_pids"])
            raise StopLoop
        events = admit_once(*args, **kwargs)
        assert events == [(1, "holder-started")]
        children.extend(kwargs["holder_pids"])
        assert len(children) == 1
        return events

    def await_child_exit(_seconds):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                result = subprocess.run(
                    ["ps", "-o", "stat=", "-p", str(children[0])],
                    capture_output=True, text=True, check=True,
                )
            except PermissionError:
                pytest.skip("sandbox denies exec of ps")
            except FileNotFoundError:
                pytest.skip("ps is not installed on this host")
            except subprocess.CalledProcessError as exc:
                output = f"{exc.stdout or ''}\n{exc.stderr or ''}".lower()
                if "operation not permitted" in output or "permission denied" in output:
                    pytest.skip("sandbox denies ps process inspection")
                raise
            status = result.stdout.strip()
            if status.startswith("Z"):
                return
            pause(0.01)
        raise AssertionError("recovery holder did not exit")

    monkeypatch.setattr(ci_node, "_admit_once", admission_pass)
    monkeypatch.setattr(ci_node.time, "sleep", await_child_exit)
    try:
        with _independent_deadline(), pytest.raises(StopLoop):
            ci_node.admit_loop(managed, interval=60)
        assert remaining == []
        with pytest.raises(ChildProcessError):
            os.waitpid(children[0], os.WNOHANG)
    finally:
        for pid in children:
            try:
                reaped, _status = os.waitpid(pid, os.WNOHANG)
                if not reaped:
                    os.kill(pid, signal.SIGKILL)
                    os.waitpid(pid, 0)
            except ChildProcessError:
                pass


def test_admit_loop_retries_non_echild_waitpid_errors(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    calls = []

    class StopLoop(BaseException):
        pass

    def interrupted_waitpid(_pid, _options):
        raise OSError(errno.EINTR, "interrupted")

    def admission_pass(_managed, *, holder_pids, **_kwargs):
        calls.append(tuple(holder_pids))
        if len(calls) == 1:
            holder_pids.add(12345)
            return []
        assert holder_pids == {12345}
        raise StopLoop

    # ci_node.os is the shared os module; isolate the boot lookup before
    # replacing waitpid so subprocess internals cannot inherit this stub.
    monkeypatch.setattr(ci_node, "_boot_session_id", lambda: "test-boot-session")
    monkeypatch.setattr(ci_node.os, "waitpid", interrupted_waitpid)
    monkeypatch.setattr(ci_node, "_admit_once", admission_pass)
    monkeypatch.setattr(ci_node, "pin_managed_root", lambda path: Path(path))
    monkeypatch.setattr(ci_node.time, "sleep", lambda _seconds: None)
    with _independent_deadline(), pytest.raises(StopLoop):
        ci_node.admit_loop(managed, interval=0)
    assert calls == [(), (12345,)]


@pytest.mark.usefixtures("launchd_temp_job_guard")
def test_v4_gc_cannot_remove_resident_result_or_streams(node_env):
    _require_launchctl()
    config, executor, _runner, node = node_env
    record, _sha = _submit(node, config, "v4-retention", code="print('resident-retained')")
    _wait_for_state(node, record, {"released"})
    original = Path(record["run_directory"])
    retained = executor.root / "resident-results" / record["lease_id"]
    assert (original / "stdout").samefile(retained / "stdout")
    deadline = time.monotonic() + 10
    while ci_node.locked(original / "holder.lock") and time.monotonic() < deadline:
        time.sleep(0.02)
    original_lease = (original / "lease.json").read_bytes()
    (original / "lease.json").unlink()  # A legacy GC can be interrupted between unlinks.
    try:
        assert not (retained / "holder.lock").exists()
        assert node.call("status", **key(record))["state"] == "released"
        assert not (retained / "holder.lock").exists()
        assert any(row.get("lease_id") == record["lease_id"] for row in node.call("list"))
    finally:
        (original / "lease.json").write_bytes(original_lease)
    _deployed_v4_node()["gc_run_bodies"](
        executor.root,
        {"retain_max_count": 0, "retain_max_age_seconds": 0,
         "retain_failure_count": 0, "retain_failure_age_seconds": 0}, True,
    )
    assert not original.exists()
    capture = (retained / "stdout").read_text()
    assert "resident-retained\n" in capture
    status = node.call("status", **key(record))
    assert status["command_present"] is True
    assert status["result"]["streams"]["stdout"]["tail"]["text"] == capture
    pinned_node = node.with_pinned_host("192.0.2.10")
    fetched = pinned_node.call("fetch", **key(record), stream="stdout", last_kb=1)
    assert fetched["size_bytes"] == min(1024, (retained / "stdout").stat().st_size)
    assert any(row["lease_id"] == record["lease_id"] for row in node.call("list"))


def test_retained_run_uses_resident_copy_when_original_lease_is_missing(tmp_path):
    managed = tmp_path / "managed"
    original = managed / "runs" / "lease-a"
    original.mkdir(parents=True)
    retained = managed / "resident-results" / "lease-a"
    retained.mkdir(parents=True)
    ci_node.write_json(retained / "lease.json", {
        "lease_id": "lease-a",
        "state": "released",
        "resident_submission": True,
        "run_directory": str(original),
    })

    assert ci_node._retained_run(managed, original) == retained


def test_release_retains_full_suite_artifacts_for_resident_fetch(tmp_path):
    managed = tmp_path / "managed"
    lease_id = "2" * 32
    run = managed / "runs" / lease_id
    run.mkdir(parents=True)
    lease = {
        "lease_id": lease_id, "state": "draining",
        "resident_submission": True,
    }
    ci_node.write_json(run / "lease.json", lease)
    ci_node.write_json(run / "owner.json", {"owner_identity": "test"})
    ci_node.write_json(run / "result.json", {"status": "completed", "returncode": 0})
    (run / "stdout").write_bytes(b"out")
    (run / "stderr").write_bytes(b"err")
    (run / "pytest-results.xml").write_bytes(b"<testsuite/>")
    (run / "pytest-report.jsonl").write_bytes(b'{"nodeid":"test_one"}\n')

    released = ci_node._mark_released(managed, run, lease, "completed")

    retained = managed / "resident-results" / lease_id
    assert released["state"] == "released"
    for name in ("pytest-results.xml", "pytest-report.jsonl"):
        assert (retained / name).read_bytes() == (run / name).read_bytes()
        assert (retained / name).samefile(run / name)


def test_gc_keeps_results_and_streams_for_24_hours_after_finish(tmp_path):
    managed = tmp_path / "managed"
    run = managed / "resident-results" / ("3" * 32)
    run.mkdir(parents=True)
    now = time.time()
    state = {
        "lease_id": run.name,
        "state": "released",
        "acquired_at": now - 3600,
        "resident_submission": True,
        "run_directory": str(managed / "runs" / run.name),
    }
    (run / "holder.lock").touch()
    ci_node.write_json(run / "lease.json", state)
    ci_node.write_json(run / "result.json", {"returncode": 0, "status": "completed"})
    (run / "stdout").write_text("retained output", encoding="utf-8")
    (run / "stderr").write_text("", encoding="utf-8")
    index = managed / "results" / "index.jsonl"
    index.parent.mkdir(parents=True)
    index.write_text(json.dumps({
        "run_id": run.name,
        "finish": now - 3600,
    }) + "\n", encoding="utf-8")

    # Execute the actual deployed v4 GC, which has no 24-hour count floor.
    # It must prune legacy bodies while being unable to see resident bodies.
    legacy = _deployed_v4_node()
    with index.open("a") as stream:
        for number in range(21):
            old = managed / "runs" / f"{number:032x}"
            old.mkdir(parents=True)
            ci_node.write_json(old / "lease.json", {
                "lease_id": old.name, "state": "released", "acquired_at": now - 100 + number,
            })
            ci_node.write_json(old / "result.json", {"returncode": 0})
            stream.write(json.dumps({"run_id": old.name, "finish": now - 100 + number}) + "\n")
    legacy_rows = legacy["gc_run_bodies"](managed, {}, True)
    assert any(row["class"] == "ELIGIBLE" for row in legacy_rows)
    assert (run / "stdout").read_text() == "retained output"
    assert (run / "result.json").is_file()

    young = ci_node.gc_run_bodies(
        managed,
        {"retain_max_count": 0, "retain_max_age_seconds": 0,
         "retain_failure_count": 0, "retain_failure_age_seconds": 0},
        True,
    )
    assert not any(row.get("path") == str(run) and row["class"] == "ELIGIBLE" for row in young)
    assert (run / "stdout").read_text(encoding="utf-8") == "retained output"

    index.write_text(json.dumps({
        "run_id": run.name,
        "finish": now - ci_node.MIN_RESULT_RETENTION_SECONDS - 1,
    }) + "\n", encoding="utf-8")
    original = Path(state["run_directory"])
    original.mkdir(parents=True)
    (original / "holder.lock").touch()
    ci_node.write_json(original / "lease.json", {**state, "state": "draining"})
    ci_node.gc_run_bodies(
        managed, {"retain_max_count": 0, "retain_max_age_seconds": 0}, True,
    )
    assert run.exists(), "GC removed the snapshot before release was published"
    ci_node.write_json(original / "lease.json", state)
    old = ci_node.gc_run_bodies(
        managed,
        {"retain_max_count": 0, "retain_max_age_seconds": 0,
         "retain_failure_count": 0, "retain_failure_age_seconds": 0},
        True,
    )
    assert any(row.get("path") == str(run) and row["class"] == "ELIGIBLE" for row in old)
    assert not run.exists()
    assert not original.exists()


def test_node_agent_dry_run_prints_steps_without_touching_files(tmp_path):
    repo = Path(__file__).resolve().parents[2]
    script = repo / "scripts" / "install-remote-ci-node-agent.sh"
    home = tmp_path / "home"
    home.mkdir()
    config = tmp_path / "remote-ci.json"
    config.write_text(json.dumps({
        "boxes": {
            "studio-dry-run": {
                "host": "studio-dry-run",
                "expected_hostname": "studio-dry-run-host",
                "python_interpreter": "/opt/homebrew/bin/python3",
                "managed_run_directory": "/Users/test/.goal-flight/remote-ci-managed",
            },
        },
    }), encoding="utf-8")
    env = os.environ.copy()
    env["HOME"] = str(home)
    env["TMPDIR"] = str(tmp_path)
    env["GOALFLIGHT_REMOTE_CI_CONFIG"] = str(config)

    result = subprocess.run(
        [str(script), "studio-dry-run", "--dry-run"],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "Pinned commit:" in result.stdout
    assert "ssh studio-dry-run hostname" in result.stdout
    assert "git -C " in result.stdout and "archive --format=tar" in result.stdout
    assert "launchctl" in result.stdout
    assert "~/.goal-flight/remote-ci-managed/logs/remote-ci-node.log" in result.stdout
    assert list(home.iterdir()) == []


def test_node_agent_upgrade_replaces_current_symlink_and_verifies_target(tmp_path):
    repo = Path(__file__).resolve().parents[2]
    home = tmp_path / "home"
    node_root = home / ".goal-flight" / "remote-ci-node"
    old = node_root / "old-commit"
    old.mkdir(parents=True)
    current = node_root / "current"
    current.symlink_to(old, target_is_directory=True)
    commands = tmp_path / "bin"
    commands.mkdir()
    # Run the installer end-to-end against a local fake SSH host. Nothing can
    # contact a box or invoke launchctl outside this temporary HOME.
    (commands / "ssh").write_text(
        '#!/bin/sh\nshift\n'
        'if [ "$#" -eq 1 ] && [ "$1" = "hostname" ]; then '
        'printf "fixture-host.local\\n"; exit 0; fi\n'
        'exec /bin/sh -c "$*"\n'
    )
    (commands / "scp").write_text(
        "#!" + sys.executable + "\nimport shutil,sys\n"
        "shutil.copyfile(sys.argv[1],sys.argv[2].split(':',1)[1])\n"
    )
    for name in ("launchctl", "plutil"):
        (commands / name).write_text("#!/bin/sh\nexit 0\n")
    for path in commands.iterdir():
        path.chmod(0o755)
    config = tmp_path / "remote-ci.json"
    config.write_text(json.dumps({"boxes": {"local-fake": {
        "host": "local-fake", "python_interpreter": sys.executable,
        "expected_hostname": "fixture-host",
        "managed_run_directory": "~/.goal-flight/remote-ci-managed",
    }}}))
    env = {**os.environ, "HOME": str(home), "TMPDIR": str(tmp_path),
           "PATH": str(commands) + os.pathsep + os.environ["PATH"],
           "GOALFLIGHT_REMOTE_CI_CONFIG": str(config)}
    commit = _git(repo, "rev-parse", "HEAD")
    for _ in range(2):  # An upgrade, then an idempotent reinstall.
        result = subprocess.run(
            [str(repo / "scripts" / "install-remote-ci-node-agent.sh"), "local-fake"],
            env=env, capture_output=True, text=True, timeout=60,
        )
        assert result.returncode == 0, result.stderr
        assert "Remote hostname: fixture-host.local" in result.stdout
        assert current.is_symlink() and current.resolve() == node_root / commit
        assert f"Current checkout resolves to: {node_root / commit}" in result.stdout
        assert list(old.iterdir()) == [], "temporary link was moved inside the old directory"
        plist = home / "Library" / "LaunchAgents" / "com.goalflight.remote-ci-node.plist"
        plist_text = plist.read_text(encoding="utf-8")
        assert f"<string>{home}/.goal-flight/remote-ci-managed</string>" in plist_text
        assert f"{home}/~/" not in plist_text


@pytest.mark.parametrize("release_ok", [False, True])
def test_finish_dead_workload_reports_unknown_basis_pin_release(
    tmp_path, monkeypatch, capfd, release_ok,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / ("a" * 32)
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    lease = {"lease_id": run.name, "repo": "test-repo", "state": "running"}
    ci_node.write_json(run / "lease.json", lease)
    monkeypatch.setattr(ci_node, "clear_tree", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(ci_node, "cwd_intruders", lambda _paths, **_kwargs: [])
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(
        ci_node, "_mark_released",
        lambda _managed, _run, current, _reason, **_kwargs: current,
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok)

    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    result = ci_node.finish_dead_workload(admission, run, {}, "operator-clear")

    assert result == {"status": "cleared", "killed": True}
    audit_path = admission / "audit.log"
    audit_rows = (
        [json.loads(row) for row in audit_path.read_text().splitlines()]
        if audit_path.exists() else []
    )
    pin_rows = [row for row in audit_rows if row.get("action") == "bundle-basis-pin-release"]
    if release_ok:
        assert pin_rows == []
    else:
        assert len(pin_rows) == 1
        assert pin_rows[0] == {
            "action": "bundle-basis-pin-release", "result": "unknown",
            "lease_id": run.name, "source": "finish-dead-workload",
            "at": pin_rows[0]["at"],
        }
    assert capfd.readouterr() == ("", "")
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    if release_ok:
        assert "bundle-basis-pin-release" not in stdout + stderr
    else:
        message = f"bundle-basis-pin-release=unknown lease_id={run.name}"
        assert f"admit-loop {message} source=finish-dead-workload" in stdout
        assert message not in stderr
        assert (stdout + stderr).count(message) == 1
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


@pytest.mark.parametrize("release_ok", [False, True])
def test_release_holder_reports_unknown_basis_pin_release(
    tmp_path, monkeypatch, capfd, release_ok,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / ("b" * 32)
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    lease = {"lease_id": run.name, "repo": "test-repo", "state": "draining"}
    ci_node.write_json(run / "lease.json", lease)
    monkeypatch.setattr(ci_node, "cwd_intruders", lambda _paths, **_kwargs: [])
    monkeypatch.setattr(ci_node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(ci_node, "_publish_pending", lambda *_args: None)
    monkeypatch.setattr(
        ci_node, "_mark_released",
        lambda _managed, _run, current, _reason, **_kwargs: current,
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok)

    class Token:
        def close(self):
            pass

    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    ci_node._release_holder(admission, run, {}, Token())

    audit_path = admission / "audit.log"
    audit_rows = (
        [json.loads(row) for row in audit_path.read_text().splitlines()]
        if audit_path.exists() else []
    )
    pin_rows = [row for row in audit_rows if row.get("action") == "bundle-basis-pin-release"]
    if release_ok:
        assert pin_rows == []
    else:
        assert len(pin_rows) == 1
        assert pin_rows[0]["result"] == "unknown"
        assert pin_rows[0]["lease_id"] == run.name
        assert pin_rows[0]["source"] == "holder-release"
    assert capfd.readouterr() == ("", "")
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    if release_ok:
        assert "bundle-basis-pin-release" not in stdout + stderr
    else:
        message = f"bundle-basis-pin-release=unknown lease_id={run.name}"
        assert f"admit-loop {message} source=holder-release" in stdout
        assert message not in stderr
        assert (stdout + stderr).count(message) == 1
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


@pytest.mark.parametrize("source", ["finish-dead-workload", "holder-release"])
def test_existing_pin_release_reporter_stderr_is_only_audit_failure_fallback(
    tmp_path, monkeypatch, capfd, source,
):
    lease = {"lease_id": "2" * 32}
    monkeypatch.setattr(ci_node, "audit", lambda *_args: None)
    ci_node._report_bundle_basis_pin_release_unknown(tmp_path, lease, source=source)
    assert capfd.readouterr() == ("", "")

    def fail_audit(*_args):
        raise OSError("audit unavailable")

    monkeypatch.setattr(ci_node, "audit", fail_audit)
    ci_node._report_bundle_basis_pin_release_unknown(tmp_path, lease, source=source)
    stdout, stderr = capfd.readouterr()
    assert stdout == ""
    assert stderr == (
        "remote-ci bundle-basis-pin-release=unknown "
        f"lease_id={lease['lease_id']} source={source}\n"
    )


@pytest.mark.parametrize("release_ok", [False, True])
def test_tokenless_release_holder_reports_unknown_basis_pin_release(
    tmp_path, monkeypatch, capfd, release_ok,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    run = managed / "runs" / ("d" * 32)
    admission.mkdir(parents=True)
    run.mkdir(parents=True)
    lease = {"lease_id": run.name, "repo": "test-repo", "state": "queued"}
    ci_node.write_json(run / "lease.json", lease)
    ci_node.write_json(run / "result.json", {"status": "cancelled"})
    monkeypatch.setattr(
        ci_node, "_mark_released",
        lambda _managed, _run, current, _reason, **_kwargs: current,
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok)

    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")
    ci_node._release_holder(
        admission, run, {"lease_id": run.name, "token_index": None}, None,
    )

    assert ci_node.read_json(run / "result.json") == {
        "status": "cancelled", "peak_footprint_bytes": None,
    }
    audit_path = admission / "audit.log"
    audit_rows = (
        [json.loads(row) for row in audit_path.read_text().splitlines()]
        if audit_path.exists() else []
    )
    pin_rows = [row for row in audit_rows if row.get("action") == "bundle-basis-pin-release"]
    if release_ok:
        assert pin_rows == []
    else:
        assert len(pin_rows) == 1
        assert pin_rows[0]["result"] == "unknown"
        assert pin_rows[0]["lease_id"] == run.name
        assert pin_rows[0]["source"] == "tokenless-holder-release"
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    if release_ok:
        assert "bundle-basis-pin-release" not in stdout + stderr
    else:
        assert f"admit-loop bundle-basis-pin-release=unknown lease_id={run.name}" in stdout
        assert f"remote-ci bundle-basis-pin-release=unknown lease_id={run.name}" not in stderr
        assert (stdout + stderr).count(
            f"bundle-basis-pin-release=unknown lease_id={run.name}"
        ) == 1
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


@pytest.mark.parametrize("release_ok", [False, True])
def test_run_holder_reports_unknown_for_reclaimed_basis_pin_release(
    tmp_path, monkeypatch, capfd, release_ok,
):
    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / ("e" * 32)
    (root / "tickets").mkdir(parents=True)
    run.mkdir(parents=True)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "lease_token": "current-token", "repo": "test-repo",
        "state": "queued", "destination_address": "192.0.2.10",
    })
    reclaimed = {"lease_id": "f" * 32, "repo": "test-repo"}
    monkeypatch.setattr(ci_node.os, "setsid", lambda: None)
    monkeypatch.setattr(ci_node, "reclaim_dead_prestart", lambda *_args: [reclaimed])
    monkeypatch.setattr(ci_node, "_release_holder", lambda *_args: None)
    monkeypatch.setattr(
        ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok,
    )
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    class Handle:
        def close(self):
            pass

    saved_fds = [os.dup(fd) for fd in range(3)]
    try:
        with open(os.devnull, "r+") as null, monkeypatch.context() as hidden_stdio:
            hidden_stdio.setattr(ci_node.sys, "stdin", null)
            hidden_stdio.setattr(ci_node.sys, "stdout", null)
            hidden_stdio.setattr(ci_node.sys, "stderr", null)
            for fd in range(3):
                os.dup2(null.fileno(), fd)
            ci_node.run_holder(
                root, run, root / "tickets" / "00000000000000000001",
                Handle(), Handle(),
                {"queue_wait_seconds": 0, "resident_submission": False},
            )
    finally:
        for fd, saved in enumerate(saved_fds):
            os.dup2(saved, fd)
            os.close(saved)

    assert ci_node.read_json(run / "result.json")["status"] == "capacity-refused"
    audit_path = root / "audit.log"
    audit_rows = (
        [json.loads(row) for row in audit_path.read_text().splitlines()]
        if audit_path.exists() else []
    )
    pin_rows = [row for row in audit_rows if row.get("action") == "bundle-basis-pin-release"]
    if release_ok:
        assert pin_rows == []
    else:
        assert len(pin_rows) == 1
        assert pin_rows[0]["result"] == "unknown"
        assert pin_rows[0]["lease_id"] == reclaimed["lease_id"]
        assert pin_rows[0]["source"] == "run-holder-reclaimed"
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    if release_ok:
        assert "bundle-basis-pin-release" not in stdout + stderr
    else:
        assert (
            f"admit-loop bundle-basis-pin-release=unknown "
            f"lease_id={reclaimed['lease_id']}"
        ) in stdout
        assert "remote-ci bundle-basis-pin-release=unknown" not in stderr
        assert (stdout + stderr).count(
            f"bundle-basis-pin-release=unknown lease_id={reclaimed['lease_id']}"
        ) == 1
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


@pytest.mark.parametrize("release_ok", [False, True])
def test_queued_cancel_reports_unknown_basis_pin_release(
    tmp_path, monkeypatch, capfd, release_ok,
):
    managed = tmp_path / "managed"
    monkeypatch.setattr(
        ci_node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    run = managed / "runs" / ("1" * 32)
    run.mkdir(parents=True)
    owner = {"owner_identity": "test-owner"}
    ci_node.write_json(run / "owner.json", owner)
    ci_node.write_json(run / "lease.json", {
        "lease_id": run.name, "lease_token": "cancel-token", "repo": "test-repo",
        "state": "queued", "resident_submission": True, "ticket": 1,
    })
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok)
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    result = ci_node.dispatch({
        "managed_root": str(managed), "p_cores": 2, "token_pool_size": 1,
        "operation": "cancel", "run_dir": str(run),
        "lease_token": "cancel-token", "expected_owner": owner,
    })

    assert result == {"status": "cancelled"}
    assert ci_node.read_json(run / "result.json")["status"] == "cancelled"
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    if release_ok:
        assert "bundle-basis-pin-release" not in stdout + stderr
    else:
        assert f"admit-loop bundle-basis-pin-release=unknown lease_id={run.name}" in stdout
        assert f"remote-ci bundle-basis-pin-release=unknown lease_id={run.name}" not in stderr
        message = f"bundle-basis-pin-release=unknown lease_id={run.name}"
        assert (stdout + stderr).count(message) == 1
    audit_path = managed / "admission" / "audit.log"
    audit_rows = (
        [json.loads(row) for row in audit_path.read_text().splitlines()]
        if audit_path.exists() else []
    )
    pin_rows = [row for row in audit_rows if row.get("action") == "bundle-basis-pin-release"]
    if release_ok:
        assert pin_rows == []
    else:
        assert len(pin_rows) == 1
        assert pin_rows[0]["result"] == "unknown"
        assert pin_rows[0]["lease_id"] == run.name
        assert pin_rows[0]["source"] == "queued-cancel"
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


def test_admit_loop_cursor_survives_restart_and_forwards_new_rows(
    tmp_path, monkeypatch, capfd,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    _append_pin_release_event(admission, "old-event")
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert stderr == ""
    assert stdout.count("lease_id=old-event") == 1

    # A new admit_loop invocation is a daemon restart: the old row stays consumed.
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    _append_pin_release_event(admission, "new-event")
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert stderr == ""
    assert "lease_id=old-event" not in stdout
    assert stdout.count("lease_id=new-event") == 1


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        pytest.param(
            {
                "action": "admission-decision", "result": "project-cap",
                "lease_id": "admission-refusal",
            },
            "action=admission-decision result=project-cap",
            id="admission-refusal",
        ),
        pytest.param(
            {
                "action": "token-reservation", "result": "capacity-refused",
                "reason": "token-ownership-unknown", "lease_id": "reservation-refusal",
            },
            "action=token-reservation result=capacity-refused",
            id="token-reservation-refusal",
        ),
        pytest.param(
            {"action": "future-audit", "lease_id": "missing-result"},
            "action=future-audit result=unknown",
            id="missing-result-is-unknown",
        ),
    ],
)
def test_admit_loop_forwards_non_success_audit_outcomes_once(
    tmp_path, monkeypatch, capfd, event, expected,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    monkeypatch.setattr(ci_node, "_boot_session_id", lambda: "test-boot")
    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")

    ci_node.audit(admission, event)
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert expected in stdout
    assert stdout.count("admit-loop audit ") == 1
    assert stderr == ""

    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert expected not in stdout
    assert stderr == ""


def test_admit_loop_does_not_forward_admitted_audit_row(tmp_path, monkeypatch, capfd):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    monkeypatch.setattr(ci_node, "_boot_session_id", lambda: "test-boot")
    _run_admit_loop_once(managed, monkeypatch)
    capfd.readouterr()

    ci_node.audit(admission, {
        "action": "admission-decision", "result": "admitted",
        "lease_id": "accepted-admission",
    })
    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert "accepted-admission" not in stdout
    assert "admit-loop audit " not in stdout
    assert stderr == ""


def test_admit_loop_cursor_resets_for_replaced_audit_log(tmp_path, monkeypatch, capfd):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    _run_admit_loop_once(managed, monkeypatch)
    _append_pin_release_event(admission, "old-event")
    _run_admit_loop_once(managed, monkeypatch)
    capfd.readouterr()
    old_cursor = ci_node.read_json(admission / "audit-forward.cursor.json")

    replacement_root = tmp_path / "replacement"
    replacement_root.mkdir()
    _append_pin_release_event(replacement_root, "replacement-event")
    replacement = replacement_root / "audit.log"
    audit_path = admission / "audit.log"
    old_identity = (old_cursor["device"], old_cursor["inode"])
    os.replace(replacement, audit_path)
    new_stat = audit_path.stat()
    assert (new_stat.st_dev, new_stat.st_ino) != old_identity

    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert stderr == ""
    assert "lease_id=old-event" not in stdout
    assert stdout.count("lease_id=replacement-event") == 1
    cursor = ci_node.read_json(admission / "audit-forward.cursor.json")
    assert (cursor["device"], cursor["inode"]) == (new_stat.st_dev, new_stat.st_ino)
    assert cursor["offset"] == audit_path.stat().st_size


def test_admit_loop_cursor_resets_after_truncation(tmp_path, monkeypatch, capfd):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    _run_admit_loop_once(managed, monkeypatch)
    _append_pin_release_event(admission, "old-event-with-a-long-lease-identifier")
    _run_admit_loop_once(managed, monkeypatch)
    capfd.readouterr()
    old_cursor = ci_node.read_json(admission / "audit-forward.cursor.json")

    new_event = {
        "action": "bundle-basis-pin-release", "result": "unknown",
        "lease_id": "new", "source": "tokenless-holder-release", "at": 2.0,
    }
    new_line = (json.dumps(new_event, sort_keys=True) + "\n").encode()
    assert len(new_line) < old_cursor["offset"]
    audit_path = admission / "audit.log"
    with audit_path.open("wb") as handle:
        handle.write(new_line)

    _run_admit_loop_once(managed, monkeypatch)
    stdout, stderr = capfd.readouterr()
    assert stderr == ""
    assert "lease_id=old-event-with-a-long-lease-identifier" not in stdout
    assert stdout.count("lease_id=new") == 1
    cursor = ci_node.read_json(admission / "audit-forward.cursor.json")
    assert cursor["offset"] == len(new_line)


def test_admit_loop_cursor_past_eof_does_not_skip_new_rows(tmp_path, monkeypatch, capfd):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    _run_admit_loop_once(managed, monkeypatch)
    _append_pin_release_event(admission, "before-past-eof")
    _run_admit_loop_once(managed, monkeypatch)
    capfd.readouterr()

    cursor_path = admission / "audit-forward.cursor.json"
    cursor = ci_node.read_json(cursor_path)
    cursor["offset"] = (admission / "audit.log").stat().st_size + 100
    ci_node.write_json(cursor_path, cursor)

    def append_during_pass(*_args, **_kwargs):
        _append_pin_release_event(admission, "after-past-eof")
        return []

    _run_admit_loop_once(managed, monkeypatch, admit_once=append_during_pass)
    stdout, stderr = capfd.readouterr()
    assert stderr == ""
    assert "lease_id=after-past-eof" in stdout
    saved = ci_node.read_json(cursor_path)
    assert saved["offset"] == (admission / "audit.log").stat().st_size


def test_admit_loop_unreadable_cursor_forwards_from_now_and_warns_once(
    tmp_path, monkeypatch, capfd,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    _run_admit_loop_once(managed, monkeypatch)
    _append_pin_release_event(admission, "already-consumed")
    _run_admit_loop_once(managed, monkeypatch)
    capfd.readouterr()

    cursor_path = admission / "audit-forward.cursor.json"
    read_json = ci_node.read_json

    def unreadable_cursor(path):
        if Path(path) == cursor_path:
            raise PermissionError("cursor unreadable")
        return read_json(path)

    monkeypatch.setattr(ci_node, "read_json", unreadable_cursor)

    def append_during_pass(*_args, **_kwargs):
        _append_pin_release_event(admission, "after-unreadable-cursor")
        return []

    _run_admit_loop_once(managed, monkeypatch, admit_once=append_during_pass)
    monkeypatch.setattr(ci_node, "read_json", read_json)
    stdout, stderr = capfd.readouterr()
    assert stdout.count("audit-cursor-unreadable=1") == 1
    assert "forwarding_from=end" in stdout
    assert "lease_id=already-consumed" not in stdout
    assert stdout.count("lease_id=after-unreadable-cursor") == 1
    assert stderr == ""
    repaired = ci_node.read_json(cursor_path)
    assert repaired["offset"] == (admission / "audit.log").stat().st_size

    _run_admit_loop_once(managed, monkeypatch)
    assert capfd.readouterr() == ("", "")


@pytest.mark.parametrize("release_ok", [False, True])
def test_admit_once_surfaces_unknown_basis_pin_release(
    tmp_path, monkeypatch, release_ok,
):
    managed = tmp_path / "managed"
    admission = managed / "admission"
    tickets = admission / "tickets"
    run = managed / "runs" / ("c" * 32)
    tickets.mkdir(parents=True)
    run.mkdir(parents=True)
    lease = {
        "lease_id": run.name, "repo": "test-repo", "state": "queued",
        "resident_submission": True, "ticket": 1, "token_index": None,
    }
    ci_node.write_json(run / "lease.json", lease)
    (run / "release.json").touch()
    (tickets / f"{1:020d}").touch()
    monkeypatch.setattr(
        ci_node, "_finish_queued_submission",
        lambda *_args, **_kwargs: {
            "lease_id": run.name, "repo": "test-repo", "ticket": 1,
        },
    )
    monkeypatch.setattr(ci_node, "_release_bundle_basis_pin", lambda *_args: release_ok)

    events = ci_node._admit_once(managed, boot_session="test-boot")

    assert (1, "cancelled") in events
    pin_events = [event for event in events if "basis-pin-release" in event[1]]
    if release_ok:
        assert pin_events == []
    else:
        assert pin_events == [(
            1, f"bundle-basis-pin-release-unknown lease_id={run.name}",
        )]
