"""Hermetic contracts for the project-neutral remote CI runner."""

from __future__ import annotations

import ast
import base64
import contextlib
from dataclasses import replace
import hashlib
import gzip
import io
import json
import os
from pathlib import Path
import pwd
import re
import select
import shlex
import signal
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import pytest
import conftest as suite_conftest
import goalflight_remote_ci as ci
from goalflight_remote_ci import (
    ArmOutcome, ArmSpec, BoxConfig, CommandResult, DaemonConfig, GateDaemon,
    RemoteRunner, ReceiptError, build_pair_specs, health_census,
    load_config, matched_pair_verdict, parse_receipt, receipt_from_output,
    run_command, list_remote_leases, submit_request, validate_request,
)

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "remote_ci"
_REMOTE_RUN_INVOCATION_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])(?:\$GOALFLIGHT_REMOTE_RUN|(?:[^\s`\"']*/)?"
    r"goalflight-remote-run)(?=[\s`\"'])"
)


def _remote_run_command_after_separator(line: str) -> list[str] | None:
    if not _REMOTE_RUN_INVOCATION_RE.search(line):
        return None
    argv = shlex.split(line)
    if "--" not in argv:
        return None
    return argv[argv.index("--") + 1:]


def _documented_remote_run_commands() -> list[tuple[Path, str, list[str]]]:
    documents = [
        *sorted((ROOT / "protocols").glob("*.md")),
        *sorted((ROOT / "templates").glob("*.md")),
        ROOT / "AGENTS.md",
    ]
    examples: list[tuple[Path, str, list[str]]] = []
    for path in documents:
        lines = path.read_text(encoding="utf-8").splitlines()
        for line in lines:
            command = _remote_run_command_after_separator(line)
            if command is not None:
                examples.append((path, "", command))

        markdown = "\n".join(lines)
        for match in re.finditer(r"```json\s*\n(.*?)\n```", markdown, re.IGNORECASE | re.DOTALL):
            value = json.loads(match.group(1))
            if isinstance(value, dict) and isinstance(value.get("command"), list):
                command = value["command"]
                assert all(isinstance(item, str) for item in command)
                examples.append((path, value.get("cwd_relative", ""), command))

        for index, line in enumerate(lines):
            if line.strip() != "command = [":
                continue
            end = index + 1
            while end < len(lines) and lines[end].strip() != "]":
                end += 1
            block = "\n".join(lines[index:end + 1])
            if end == len(lines) or "GOALFLIGHT_REMOTE_RUN" not in block:
                continue
            assignment = ast.parse(block).body[0]
            assert isinstance(assignment, ast.Assign)
            assert isinstance(assignment.value, ast.List)
            elements = assignment.value.elts
            separator = next(
                item for item, element in enumerate(elements)
                if isinstance(element, ast.Constant) and element.value == "--"
            )
            command: list[str] = []
            for element in elements[separator + 1:]:
                if isinstance(element, ast.Constant) and isinstance(element.value, str):
                    command.append(element.value)
                    continue
                assert isinstance(element, ast.Starred)
                assert isinstance(element.value, ast.Subscript)
                assert isinstance(element.value.value, ast.Name)
                assert element.value.value.id == "selection"
                assert isinstance(element.value.slice, ast.Constant)
                assert element.value.slice.value == "modules"
                command.append("tests/python/test_remote_ci_transport.py")
            examples.append((path, "", command))
    return examples


@pytest.fixture(autouse=True)
def fake_ssh_connection(monkeypatch):
    monkeypatch.setenv("SSH_CONNECTION", "192.0.2.2 51234 192.0.2.10 22")


def _raw_config(tmp_path: Path, *, token_pool_size: int = 2) -> dict:
    return {
        "schema": "goalflight.remote-ci.config.v2",
        "paths": {
            "queue_dir": str(tmp_path / "queue"),
            "state_dir": str(tmp_path / "state"),
            "result_dir": str(tmp_path / "results"),
        },
        "daemon": {
            "lock_file": str(tmp_path / "state" / "daemon.lock"),
            "pid_file": str(tmp_path / "state" / "daemon.pid"),
            "poll_seconds": 0.01,
        },
        "boxes": {
            "box-a": {
                "host": "ci-worker.example.invalid",
                "expected_hostname": "measured-node",
                "python_interpreter": sys.executable,
                "p_cores": 20,
                "token_pool_size": token_pool_size,
                "remote_exec": ["scripted-remote", "{host}", "{script}"],
                "env": {},
                # Config-only tests must remain valid when pytest's temp base
                # is under /tmp, which production correctly rejects.
                "managed_run_directory": str(ROOT / "tests" / "fixtures" / "remote_ci" / "managed"),
            }
        },
        "admission": {
            "queue_wait_seconds": 0.01,
        },
        "runner": {
            "command": ["run", "{arm}", "{sha}", "{selection}"],
            "test_command": ["python3", "-m", "pytest"],
            "env": {},
            "timeout_seconds": 30,
            "self_cap": 4,
            "self_cap_env": "TEST_WORKERS",
            "base_collection_option": "--continue-on-collection-errors",
        },
        "selection": {
            "path_prefixes": ["tests/"],
            "allowed_options": ["-q", "-v", "--continue-on-collection-errors"],
            "value_options": ["-k", "-m"],
            "allowed_option_prefixes": [],
            "require_selector": True,
            "max_targeted_files": 20,
        },
    }


def _config(tmp_path: Path, *, token_pool_size: int = 2) -> DaemonConfig:
    path = tmp_path / "remote-ci.json"
    raw = _raw_config(tmp_path, token_pool_size=token_pool_size)
    raw["boxes"]["box-a"]["managed_run_directory"] = str(tmp_path / "fake-node")
    path.write_text(json.dumps(raw), encoding="utf-8")
    return _load_fake_node_config(path)


def _two_box_disk_config(tmp_path: Path, *, fallback: str) -> DaemonConfig:
    raw = _raw_config(tmp_path)
    raw["fallback"] = fallback
    raw["admission"]["max_wait_seconds"] = 5
    box_a = raw["boxes"]["box-a"]
    box_a["min_free_gib"] = 55
    box_b = dict(box_a)
    box_b.update(
        host="box-b.example.invalid",
        expected_hostname="measured-b",
        managed_run_directory=str(tmp_path / "fake-node-b"),
    )
    raw["boxes"]["box-b"] = box_b
    path = tmp_path / "two-box-disk-config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    return _load_fake_node_config(path)


def _mux_test_node(tmp_path: Path, executor):
    config = _config(tmp_path)
    box = replace(config.boxes["box-a"], remote_exec=("ssh", "{host}", "{script}"))
    return ci.RemoteNode(
        box, config.admission, executor, poll_seconds=config.poll_seconds,
        result_tail_bytes=config.result_tail_kib * 1024,
        control_dir=tmp_path / "ssh-control", helper_source=b"test helper",
    )


def _mux_stderr(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8").rstrip("\n")


def _run_arm_with_start_executor(tmp_path: Path, executor):
    config = replace(_config(tmp_path), admission_mode="blocking")
    transport = _mux_test_node(tmp_path, executor)
    record = {
        "run_directory": "/managed/run", "lease_token": "lease",
        "lease_id": "lease-id", "owner_identity": "owner",
        "token_index": "0", "state": "admitted", "sample": {"self_cap": 2},
    }

    class Node:
        box = transport.box

        def with_pinned_host(self, _host):
            return self

        def call(self, operation, **_kwargs):
            if operation == "enqueue":
                return record
            if operation == "status":
                return record
            if operation == "start":
                return transport.call(
                    "start", run_dir="/managed/run", lease_token="lease",
                )
            if operation in {"release", "cancel"}:
                return {"status": "releasing"}
            raise AssertionError(f"unexpected node operation: {operation}")

    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    runner.nodes = {"box-a": Node()}
    runner.choose_box = lambda requested=None, **_kwargs: ci.BoxPlacement(
        requested or "box-a", "measured-node", "192.0.2.10",
    )
    runner._node_for_lease = lambda *_args, **_kwargs: None
    spec = ArmSpec(
        arm="candidate", sha="a" * 40, tip_sha="a" * 40,
        candidate_sha="a" * 40, test_files=(), selection=(),
        request_id="mux-start", box="box-a", overlay=False, command=("true",),
    )
    return runner.run_arm(spec)


def test_non_idempotent_start_retries_mux_write_failure_and_completes(
        tmp_path, monkeypatch):
    monkeypatch.setattr(ci, "SSH_CONTROL_PATH_LIMIT", 4096)
    calls = []

    def executor(argv, _env, _timeout, **_kwargs):
        calls.append(argv)
        if "-oControlMaster=auto" in argv:
            return CommandResult(255, "", _mux_stderr("mux-write-packet.stderr"))
        return CommandResult(0, json.dumps({
            "protocol_version": ci.NODE_PROTOCOL_VERSION,
            "result": {"status": "started"},
        }), "")

    node = _mux_test_node(tmp_path, executor)
    result = node.call("start", run_dir="/managed/run", lease_token="lease")

    assert result == {"status": "started"}
    assert len(calls) == 2
    assert "-oControlMaster=auto" in calls[0]
    assert "-oControlPath=none" in calls[1]


def test_mux_retry_failure_stays_ambiguous(tmp_path, monkeypatch):
    monkeypatch.setattr(ci, "SSH_CONTROL_PATH_LIMIT", 4096)
    calls = []

    def executor(argv, _env, _timeout, **_kwargs):
        calls.append(argv)
        stderr = (
            _mux_stderr("mux-write-packet.stderr")
            if "-oControlMaster=auto" in argv
            else _mux_stderr("ssh-auth-failed.stderr")
        )
        return CommandResult(255, "", stderr)

    with pytest.raises(ci.AmbiguousRemoteError) as error:
        _run_arm_with_start_executor(tmp_path, executor)
    assert "no clean verified outcome" in str(error.value)
    assert len(calls) == 2


def test_start_post_delivery_mux_failure_stays_ambiguous(tmp_path, monkeypatch):
    monkeypatch.setattr(ci, "SSH_CONTROL_PATH_LIMIT", 4096)
    calls = []

    def executor(argv, _env, _timeout, **_kwargs):
        calls.append(argv)
        return CommandResult(255, "", _mux_stderr("mux-read-from-master.stderr"))

    with pytest.raises(ci.AmbiguousRemoteError):
        _run_arm_with_start_executor(tmp_path, executor)
    assert len(calls) == 1


def _queue_daemon_request(config: DaemonConfig, request_id: str) -> Path:
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.write_text("{}", encoding="utf-8")
    return request_path


def _git(root: Path, *args: str) -> str:
    env = os.environ.copy()
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
                 "GIT_NAMESPACE"):
        env.pop(name, None)
    result = subprocess.run(
        ["git", "-C", str(root), *args], capture_output=True, text=True,
        check=False, env=env,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout.rstrip("\n")


def _init_repo(root: Path) -> None:
    root.mkdir(parents=True)
    _git(root, "init", "-q")
    _git(root, "config", "user.name", "Remote CI test")
    _git(root, "config", "user.email", "remote-ci-test@example.invalid")


_TEST_SOURCE_TEMPORARY = None
_TEST_SOURCE = None


def _test_source():
    """A tiny real Git history for fake-node pool setup."""
    global _TEST_SOURCE_TEMPORARY, _TEST_SOURCE
    if _TEST_SOURCE is None:
        _TEST_SOURCE_TEMPORARY = tempfile.TemporaryDirectory(
            prefix="remote-ci-source-", dir=os.environ.get("TMPDIR"),
        )
        root = Path(_TEST_SOURCE_TEMPORARY.name) / "repo"
        _init_repo(root)
        (root / "README").write_text("source snapshot\n", encoding="utf-8")
        nested = root / "nested"
        nested.mkdir()
        (nested / "included.txt").write_text("bundled nested directory\n", encoding="utf-8")
        _git(root, "add", "README", "nested/included.txt")
        _git(root, "commit", "-m", "source snapshot")
        sha = _git(root, "rev-parse", "HEAD")
        _TEST_SOURCE = (root, sha, Path(_TEST_SOURCE_TEMPORARY.name))
    return _TEST_SOURCE


def _source_bundle_env(record):
    root, sha, _temporary_root = _test_source()
    run_dir = Path(record["run_directory"])
    bundle = run_dir / "source.bundle"
    _git(root, "bundle", "create", str(bundle), "HEAD")
    return {
        "GOALFLIGHT_REMOTE_CI_SHA": sha,
        "GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE": str(bundle),
    }


def _load_fake_node_config(path: Path) -> DaemonConfig:
    """Load an isolated test config whose fake managed root is under tmp_path."""
    managed_path = ci._managed_path
    try:
        ci._managed_path = lambda value, label: (
            Path(value) if label.endswith("managed_run_directory")
            and Path(value).is_absolute() else managed_path(value, label)
        )
        return load_config(path)
    finally:
        ci._managed_path = managed_path


def _real_user_home() -> Path:
    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def _safe_managed_temp_base(path: Path) -> Path:
    """Keep fake managed roots out of /tmp and the real user's Goal Flight state."""
    try:
        base = Path(path).resolve()
        forbidden = (
            Path("/tmp").resolve(),
            (_real_user_home() / ".goal-flight").resolve(),
        )
    except (KeyError, OSError):
        return Path("/var/tmp")
    if any(base.is_relative_to(root) for root in forbidden):
        return Path("/var/tmp")
    return base


@pytest.fixture
def non_tmp_managed_base(tmp_path: Path, request):
    """Give tests managed roots outside /tmp and the real user's Goal Flight state."""
    temp_base = _safe_managed_temp_base(tmp_path)
    with tempfile.TemporaryDirectory(
        prefix=".remote-ci-managed-", dir=temp_base,
    ) as root:
        roots = getattr(request.config, "_remote_ci_managed_roots", set())
        roots.add(Path(root).resolve())
        request.config._remote_ci_managed_roots = roots
        yield Path(root)


def test_managed_base_rejects_tmpdir_inside_real_home_goalflight(tmp_path, monkeypatch):
    isolated_home = tmp_path / "isolated-home"
    fake_real_home = tmp_path / "fake-real-home"
    managed_tmp = fake_real_home / ".goal-flight" / "remote-ci-managed" / "tmp" / "lease"
    managed_tmp.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(isolated_home))
    monkeypatch.setenv("TMPDIR", str(managed_tmp))
    monkeypatch.setattr(sys.modules[__name__], "_real_user_home", lambda: fake_real_home)

    assert Path.home() == isolated_home
    assert (
        _safe_managed_temp_base(Path(os.environ["TMPDIR"]) / "pytest")
        == Path("/var/tmp")
    )


def _box(config: DaemonConfig) -> BoxConfig:
    return config.boxes["box-a"]



_REMOTE_CI_LABEL = "com.goalflight.remote-ci."
# Coalition ids a test's teardown swept. The opt-in fixture checks these after
# launch-capable integration cases finish their normal managed-job cleanup.
_swept_coalitions: list[int] = []
_sweep_unknown: list[int] = []


# Bound before tests replace subprocess.run. Teardown must still see launchctl.
_launchctl_run = subprocess.run


def _sweep_managed_jobs(managed: Path) -> None:
    """Use production cleanup to remove jobs only after their trees are proven empty."""
    import goalflight_remote_ci_node as node

    runs = []
    for root in (managed / "runs", managed / "admission" / "runs"):
        if root.is_dir():
            runs.extend(path for path in root.iterdir() if path.is_dir() and not path.is_symlink())
    for run in runs:
        try:
            lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        cid = lease.get("coalition_id")
        holder = lease.get("holder_coalition_id")
        # The login-session coalition is never a kill target. A lease that
        # failed to record a private id must not take the test process with it.
        if (isinstance(cid, int) and not isinstance(cid, bool) and cid > 0
                and cid != holder):
            _swept_coalitions.append(cid)
        result = node.finish_dead_workload(
            managed / "admission", run, lease, "test-teardown")
        if not isinstance(result, dict) or result.get("status") == "unknown":
            if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                _sweep_unknown.append(cid)
        label = lease.get("launch_label")
        if (lease.get("state") == "released" and isinstance(label, str)
                and label.startswith(_REMOTE_CI_LABEL)):
            if not node._remove_job(label):
                raise AssertionError(f"test teardown could not remove launchd job {label}")


def _live_coalition_members(coalitions: list[int]):
    """(live members, coalition ids that could not be enumerated)."""
    import goalflight_remote_ci_node as node

    found = []
    unknown = []
    for cid in coalitions:
        members = node._coalition_members(cid)
        if members is None:
            unknown.append(cid)
            continue
        for pid, start in members:
            if pid > 1 and pid != os.getpid():
                found.append((pid, start))
    return found, unknown


def _launchd_guard_fixture(nodeid, session_jobs, roots):
    config = SimpleNamespace(
        _tmp_path_factory=SimpleNamespace(getbasetemp=lambda: roots[0]),
        _remote_ci_managed_roots=set(),
    )
    request = SimpleNamespace(
        node=SimpleNamespace(nodeid=nodeid),
        fixturenames=("no_leftover_remote_ci_job",),
        config=config,
    )
    state = {"jobs": session_jobs, "roots": roots}
    return suite_conftest.launchd_temp_job_guard.__wrapped__(request, state), config


def test_launchd_guard_removes_and_fails_for_a_temp_job(monkeypatch, tmp_path):
    _swept_coalitions.clear()
    _sweep_unknown.clear()
    label = "com.goalflight.remote-ci.leaked"
    external_root = tmp_path.parent / f".remote-ci-managed-{tmp_path.name}"
    external_root.mkdir()
    wrapper = external_root / "run" / "workload-launch.py"
    jobs = {}

    def fake_launchctl(argv, **_kwargs):
        if argv[1:2] == ["list"]:
            output = "PID\tStatus\tLabel\n" + "".join(
                f"{pid}\t0\t{name}\n" for name, pid in jobs.items()
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[1:2] == ["print"]:
            output = (
                "program = /usr/bin/python3\n"
                "arguments = {\n"
                f"  /usr/bin/python3\n  {wrapper}\n"
                "}\n"
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        raise AssertionError(f"unexpected launchctl command: {argv}")

    import goalflight_remote_ci_node as node

    monkeypatch.setattr(suite_conftest, "_launchctl_run", fake_launchctl)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", False)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {
        name: (pid, 0) for name, pid in jobs.items()
    })

    def remove_job(argv):
        if argv[:2] == ["launchctl", "remove"]:
            jobs.pop(argv[2], None)
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(f"unexpected node launchctl command: {argv}")

    monkeypatch.setattr(node, "_run_command", remove_job)
    guard, config = _launchd_guard_fixture(
        "tests/python/test_remote_ci.py::test_deliberate_temp_job_leak", {}, (tmp_path,),
    )
    next(guard)
    config._remote_ci_managed_roots.add(external_root.resolve())
    jobs[label] = 4242  # The test deliberately skipped its normal release.
    with pytest.raises(AssertionError, match="test_deliberate_temp_job_leak.*removed=.*leaked"):
        next(guard)
    assert jobs == {}


def test_launchd_guard_keeps_preexisting_and_outside_jobs(monkeypatch, tmp_path):
    _swept_coalitions.clear()
    _sweep_unknown.clear()
    old_label = "com.goalflight.remote-ci.present-at-start"
    outside_label = "com.goalflight.other"
    outside = tmp_path.parent / "outside-launchd-job.py"
    jobs = {old_label: 1234}

    def fake_launchctl(argv, **_kwargs):
        if argv[1:2] == ["list"]:
            output = "PID\tStatus\tLabel\n" + "".join(
                f"{pid}\t0\t{name}\n" for name, pid in jobs.items()
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[1:2] == ["print"]:
            return subprocess.CompletedProcess(
                argv, 0,
                f"program = /usr/bin/python3\narguments = {{\n  /usr/bin/python3\n  {outside}\n}}\n",
                "",
            )
        raise AssertionError(f"unexpected launchctl command: {argv}")

    monkeypatch.setattr(suite_conftest, "_launchctl_run", fake_launchctl)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", False)
    guard, _config = _launchd_guard_fixture(
        "positive-control", {old_label: 1234}, (tmp_path,),
    )
    next(guard)
    jobs[outside_label] = 4567
    with pytest.raises(StopIteration):
        next(guard)
    assert jobs == {old_label: 1234, outside_label: 4567}


def test_launchctl_sandbox_denial_is_cached_for_the_session(monkeypatch):
    calls = []

    def denied(argv, **kwargs):
        del kwargs
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, "", "")

    monkeypatch.setattr(suite_conftest, "_launchctl_run", denied)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", None)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    assert suite_conftest._launchd_jobs() is None
    assert suite_conftest._launchd_jobs() is None
    assert len(calls) == 2


def test_launchctl_transient_failure_keeps_retry_window(monkeypatch):
    calls = []

    def transient_then_success(argv, **kwargs):
        del kwargs
        calls.append(argv)
        if len(calls) == 1:
            return subprocess.CompletedProcess(argv, 1, "", "temporarily unavailable")
        return subprocess.CompletedProcess(argv, 0, "PID\tStatus\tLabel\n", "")

    monkeypatch.setattr(suite_conftest, "_launchctl_run", transient_then_success)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", None)
    monkeypatch.setattr(time, "monotonic", lambda: 0.0)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    assert suite_conftest._launchd_jobs() == {}
    assert len(calls) == 2


def test_observed_launchd_does_not_become_unobservable_after_empty_failure(monkeypatch):
    calls = []

    def success_empty_success(argv, **kwargs):
        del kwargs
        calls.append(argv)
        if len(calls) == 2:
            return subprocess.CompletedProcess(argv, 1, "", "")
        return subprocess.CompletedProcess(argv, 0, "PID\tStatus\tLabel\n", "")

    monkeypatch.setattr(suite_conftest, "_launchctl_run", success_empty_success)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", None)
    monkeypatch.setattr(time, "monotonic", lambda: 0.0)
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    assert suite_conftest._launchd_jobs() == {}
    assert suite_conftest._launchd_jobs() == {}
    assert suite_conftest._launchd_observation_status is False
    assert len(calls) == 3


def test_launchd_unavailable_warning_is_emitted_once(monkeypatch):
    monkeypatch.setattr(
        suite_conftest, "_launchd_unavailable_warning_emitted", False)
    with pytest.warns(pytest.PytestWarning, match="launchd leak assertion skipped") as caught:
        suite_conftest._warn_launchd_guard_unavailable()
        suite_conftest._warn_launchd_guard_unavailable()
    assert len(caught) == 1


def test_gc_removes_only_missing_per_run_wrappers(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    missing_label = _REMOTE_CI_LABEL + "a" * 32
    existing_label = _REMOTE_CI_LABEL + "b" * 32
    inaccessible_label = _REMOTE_CI_LABEL + "c" * 32
    daemon_label = _REMOTE_CI_LABEL + "project-daemon"
    missing_wrapper = tmp_path / "missing" / "workload-launch.py"
    existing_wrapper = tmp_path / "existing" / "workload-launch.py"
    existing_wrapper.parent.mkdir()
    existing_wrapper.write_text("# running workload wrapper\n", encoding="utf-8")
    inaccessible_wrapper = tmp_path / "private" / "workload-launch.py"
    inaccessible_wrapper.parent.mkdir()
    inaccessible_wrapper.write_text("# inaccessible live wrapper\n", encoding="utf-8")
    inaccessible_wrapper.parent.chmod(0)
    wrappers = {
        missing_label: missing_wrapper,
        existing_label: existing_wrapper,
        inaccessible_label: inaccessible_wrapper,
    }
    jobs = {
        missing_label: (101, 0),
        existing_label: (102, 0),
        inaccessible_label: (104, 0),
        daemon_label: (103, 0),
    }
    printed_labels = []
    removed_labels = []

    def fake_launchctl(argv):
        if argv[1:2] == ["list"]:
            output = "PID\tStatus\tLabel\n" + "".join(
                f"{pid}\t{status}\t{label}\n"
                for label, (pid, status) in jobs.items()
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[1:2] == ["print"]:
            label = argv[-1].split("/", 2)[-1]
            printed_labels.append(label)
            wrapper = wrappers[label]
            output = (
                "program = /usr/bin/python3\n"
                "arguments = {\n"
                f"  /usr/bin/python3\n  {wrapper}\n"
                "  /tmp/run-spec.json\n}\n"
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[1:2] == ["remove"]:
            label = argv[2]
            removed_labels.append(label)
            jobs.pop(label, None)
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(f"unexpected launchctl command: {argv}")

    monkeypatch.setattr(node, "_run_command", fake_launchctl)
    managed = tmp_path / "managed"
    managed.mkdir()
    try:
        node._gc_missing_remote_ci_jobs_if_due(managed)
    finally:
        inaccessible_wrapper.parent.chmod(0o700)
    printed_after_first_sweep = tuple(printed_labels)
    node._gc_missing_remote_ci_jobs_if_due(managed)

    assert removed_labels == [missing_label]
    assert set(jobs) == {existing_label, inaccessible_label, daemon_label}
    assert set(printed_labels) == {missing_label, existing_label, inaccessible_label}
    assert tuple(printed_labels) == printed_after_first_sweep
    assert (managed / ".remote-ci-launchd-gc").exists()


def test_legacy_launchd_lease_stays_visible_and_its_orphan_label_is_collected(
        tmp_path, monkeypatch):
    import builtins
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / ("a" * 32)
    run.mkdir(parents=True)
    label = _REMOTE_CI_LABEL + "a" * 32
    lease = {
        "lease_id": run.name, "lease_token": "legacy-token",
        "state": "draining", "launch_label": label,
        "launch_submitted": True,
    }
    (run / "lease.json").write_text(json.dumps(lease), encoding="utf-8")
    (run / "owner.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )

    jobs = {label: (101, 0)}
    printed_domains = []
    removed = []
    missing_wrapper = tmp_path / "old-run" / "workload-launch.py"

    def launchctl(argv):
        if argv[1:2] == ["list"]:
            output = "PID\tStatus\tLabel\n" + "".join(
                f"{pid}\t{status}\t{name}\n"
                for name, (pid, status) in jobs.items()
            )
            return subprocess.CompletedProcess(argv, 0, output, "")
        if argv[1:2] == ["print"]:
            domain = argv[2].split("/", 1)[0]
            printed_domains.append(domain)
            if domain == "gui":
                return subprocess.CompletedProcess(argv, 1, "", "no GUI domain")
            return subprocess.CompletedProcess(
                argv, 0,
                "program = /usr/bin/python3\n"
                "arguments = {\n"
                f"  {missing_wrapper}\n"
                "}\n", "",
            )
        if argv[1:2] == ["remove"]:
            removed.append(argv[2])
            jobs.pop(argv[2], None)
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(argv)

    monkeypatch.setattr(node, "_run_command", launchctl)
    rows = node.dispatch({
        "operation": "list", "managed_root": str(managed),
        "p_cores": 1, "token_pool_size": 1,
    })
    assert len(rows) == 1
    assert rows[0]["launch_label"] == label
    assert rows[0]["state"] == "draining"

    node._gc_missing_remote_ci_jobs_if_due(managed, force=True)
    assert printed_domains == ["gui", "user"]
    assert removed == [label]
    assert jobs == {}


def test_launchd_sweep_failed_listing_does_not_consume_rate_limit(
    tmp_path, monkeypatch,
):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    managed.mkdir()
    calls = []

    def listing():
        calls.append(True)
        return None if len(calls) == 1 else {}

    monkeypatch.setattr(node, "_launchctl_jobs", listing)
    node._gc_missing_remote_ci_jobs_if_due(managed)
    stamp = managed / ".remote-ci-launchd-gc"
    assert not stamp.exists()
    node._gc_missing_remote_ci_jobs_if_due(managed)
    assert len(calls) == 2
    assert stamp.read_text() == "1"
    node._gc_missing_remote_ci_jobs_if_due(managed, force=True)
    assert len(calls) == 3


def test_launchd_guard_roots_are_session_local_and_include_managed_roots(
    monkeypatch, tmp_path,
):
    root_a = tmp_path / "session-a" / ".remote-ci-managed-a"
    root_b = tmp_path / "session-b" / ".remote-ci-managed-b"
    root_a.mkdir(parents=True)
    root_b.mkdir(parents=True)
    path_a = root_a / "runs" / "workload-launch.py"
    path_b = root_b / "runs" / "workload-launch.py"
    label_a = "com.goalflight.remote-ci.session-a"
    label_b = "com.goalflight.remote-ci.session-b"
    jobs = {label_a: 1001, label_b: 1002}
    removed = []

    def fake_launchctl(argv, **_kwargs):
        if argv[1:2] == ["print"]:
            label = argv[-1].split("/", 2)[-1]
            path = path_a if label == label_a else path_b
            return subprocess.CompletedProcess(
                argv, 0,
                f"program = /usr/bin/python3\narguments = {{\n  {path}\n}}\n", "",
            )
        raise AssertionError(argv)

    import goalflight_remote_ci_node as node

    monkeypatch.setattr(suite_conftest, "_launchctl_run", fake_launchctl)
    monkeypatch.setattr(suite_conftest, "_launchd_observation_status", False)
    monkeypatch.setattr(
        node, "_launchctl_jobs", lambda: {label: (pid, 0) for label, pid in jobs.items()},
    )

    def remove(argv):
        removed.append(argv[-1])
        jobs.pop(argv[-1], None)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(node, "_run_command", remove)
    # Root A owns only its own managed root; a concurrent session's root stays protected.
    assert suite_conftest._remove_new_temp_jobs({}, jobs.copy(), (root_a,)) == (
        [label_a], [], [],
    )
    assert removed == [label_a]
    assert jobs == {label_b: 1002}


def test_non_tmp_managed_base_registers_with_own_pytest_session(
    tmp_path, non_tmp_managed_base, request,
):
    assert non_tmp_managed_base.resolve() in suite_conftest._session_temp_roots(
        request.config,
    )
    other_session = SimpleNamespace(
        _tmp_path_factory=SimpleNamespace(getbasetemp=lambda: tmp_path / "other"),
    )
    assert non_tmp_managed_base.resolve() not in suite_conftest._session_temp_roots(
        other_session,
    )


def test_session_probe_cleanup_requires_dead_pid_and_exact_argv(monkeypatch):
    import errno
    import goalflight_remote_ci_node as node

    dead = "com.goalflight.capability-probe.11.aaaa"
    live = "com.goalflight.capability-probe.22.bbbb"
    unknown = "com.goalflight.capability-probe.33.cccc"
    wrong_argv = "com.goalflight.capability-probe.44.dddd"

    def kill(pid, _signal):
        if pid == 11 or pid == 44:
            raise OSError(errno.ESRCH, "dead")
        if pid == 33:
            raise OSError(errno.EPERM, "unknown")

    arguments = {
        dead: ("/usr/bin/true",),
        live: ("/usr/bin/true",),
        unknown: ("/usr/bin/true",),
        wrong_argv: ("/usr/bin/true", "--extra"),
    }
    removed = []
    monkeypatch.setattr(suite_conftest.os, "kill", kill)
    monkeypatch.setattr(
        suite_conftest, "_launchd_job_arguments", lambda label: arguments[label],
    )
    monkeypatch.setattr(node, "_remove_job", removed.append)

    suite_conftest._remove_dead_capability_probes(
        {label: None for label in arguments},
    )
    assert removed == [dead]


def _assert_no_leftover_remote_ci_state(nodeid: str) -> None:
    members, unknown = _live_coalition_members(list(_swept_coalitions))
    unknown = list(dict.fromkeys([*unknown, *_sweep_unknown]))
    if members or unknown:
        raise AssertionError(
            f"{nodeid} left remote CI coalition state behind: "
            f"members={members} unknown={unknown}")


@pytest.fixture
def no_leftover_remote_ci_job(request):
    """Also check live coalition members after a launch-capable integration test."""
    _swept_coalitions.clear()
    _sweep_unknown.clear()
    yield
    _assert_no_leftover_remote_ci_state(request.node.nodeid)


@pytest.fixture
def requires_live_launchd(no_leftover_remote_ci_job):
    if suite_conftest._launchd_observation_status is True:
        pytest.skip("requires live launchd; launchctl list is not observable in this session")


class ScriptedExecutor:
    """Run the shipped node program in an isolated fake box; never SSH or ps."""

    def __init__(self, root):
        self.root = root
        self.cordon_file = Path(root) / "home" / ".goal-flight" / "remote-ci-cordon.json"
        self.calls = []
        self.remote_scripts = []
        self.load1 = 0
        self.cpu_busy_fraction = 0.0
        self.hostname = "measured-node"
        self.before = None
        self.forbid_hotpath_cli = False
        self._native_tick_base = 0
        self._test_helper = None

    def _install_test_helper(self, source):
        # The executor launches another interpreter and forks its holder, so
        # seed a hash-matched test copy before the helper is invoked.
        digest = hashlib.sha256(source).hexdigest()
        helper_dir = self.root / "helpers" / "remote-ci"
        helper_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        helper = helper_dir / f"goalflight_remote_ci_node-{digest}.py"
        helper.write_bytes(source)
        helper.chmod(0o600)
        self._test_helper = (digest, len(source))

    def use_short_command_window(self, seconds=0.3):
        """Install a test copy with a short command window for expiry cases."""
        source = (ROOT / "scripts" / "goalflight_remote_ci_node.py").read_bytes()
        window = (
            b"    return (\n"
            b"        BUNDLE_BASIS_TIMEOUT_SECONDS\n"
            b"        + BUNDLE_PREPARATION_TIMEOUT_SECONDS\n"
            b"        + BUNDLE_TRANSFER_TIMEOUT_SECONDS\n"
            b"        + max(30.0, 2.0 * controller_poll_seconds + 10.0)\n"
            b"    )\n"
        )
        assert source.count(window) == 1
        source = source.replace(window, f"    return {seconds!r}\n".encode())
        self._install_test_helper(source)

    def use_tree_grace(self, seconds):
        """Give a signal-handler test time to create its detached child."""
        source = (ROOT / "scripts" / "goalflight_remote_ci_node.py").read_bytes()
        grace = b"TREE_GRACE_SECONDS = 0.3"
        assert source.count(grace) == 1
        source = source.replace(grace, f"TREE_GRACE_SECONDS = {seconds!r}".encode())
        self._install_test_helper(source)

    def _launcher_source(self, authority, source):
        busy = repr(self.cpu_busy_fraction)
        tick_base = self._native_tick_base
        self._native_tick_base += 100000
        hotpath_cli_guard = ""
        if self.forbid_hotpath_cli:
            hotpath_cli_guard = (
                " if argv and argv[0]=='launchctl' and argv[1:2]==['list']: raise AssertionError('unexpected launchctl list')\n"
                " if argv and argv[0]=='lsof': raise AssertionError('unexpected lsof')\n"
            )
        return (
            "import builtins,ctypes,os,socket,subprocess,shutil,types;"
            "builtins._GOALFLIGHT_REMOTE_CI_AUTHORITY = " + repr(str(authority)) + ";"
            "builtins._GOALFLIGHT_REMOTE_CI_CORDON_FILE = " + repr(str(self.cordon_file)) + ";"
            "builtins._goalflight_test_subprocess_run=subprocess.run;"
            "\n"
            "def _goalflight_test_run(argv,*args,**kwargs):\n"
            " if argv and argv[0] in ('top','/usr/bin/top'): raise AssertionError('unexpected top')\n"
            " if argv and argv[0]=='sysctl': raise AssertionError('unexpected sysctl')\n"
            + hotpath_cli_guard +
            " return builtins._goalflight_test_subprocess_run(argv,*args,**kwargs)\n"
            "subprocess.run=_goalflight_test_run;"
            "shutil.which=lambda name:'/fake/'+name;"
            "os.getloadavg=lambda:(" + repr(self.load1) + ",0,0);"
            "socket.gethostname=lambda:" + repr(self.hostname) + ";"
            "_ticks=[" + repr(tick_base) + "]; _busy=" + busy + ";\n"
            "def _host_self(): return 1\n"
            "def _host_stats(host,flavor,info,count):\n"
            " _ticks[0]+=100000; total=_ticks[0]; user=int(total*_busy)\n"
            " row=ctypes.cast(info,ctypes.POINTER(ctypes.c_uint32*4)).contents\n"
            " row[:]=(user,0,total-user,0); count._obj.value=4; return 0\n"
            "\ndef _sysctl(name,out,size,new_value,new_size):\n"
            " data=b'test-boot-session\\0'; ctypes.memmove(out,data,len(data)); size._obj.value=len(data); return 0\n"
            "_host_self.restype=None; _host_stats.argtypes=None; _host_stats.restype=None;"
            "_sysctl.argtypes=None; _sysctl.restype=None;"
            "_native=types.SimpleNamespace(mach_host_self=_host_self,host_statistics64=_host_stats,sysctlbyname=_sysctl);"
            "_real_cdll=ctypes.CDLL\n"
            "try:\n"
            " _native._libsystem=_real_cdll('/usr/lib/libSystem.B.dylib',use_errno=True)\n"
            " _native.getattrlist=_native._libsystem.getattrlist\n"
            "except (OSError,AttributeError): pass\n"
            "_native.sysctl=_real_cdll(None,use_errno=True).sysctl;"
            "ctypes.CDLL=lambda name,*a,**kw: _native if name in (None,'/usr/lib/libSystem.B.dylib') else _real_cdll(name,*a,**kw);"
            "exec(compile(" + repr(source) + ",' <remote-ci-launcher>','exec'))"
        )

    def __call__(self, argv, env, timeout, input_data=None, input_stream=None):
        assert argv[0] == "scripted-remote"
        assert isinstance(argv[1], str) and argv[1]
        shell = shlex.split(argv[2])
        if shell[:2] == ["cat", ">"] and (
                input_data is not None or input_stream is not None):
            transfer = shlex.split(argv[2])
            assert transfer[:2] == ["cat", ">"]
            sent = 0
            with Path(transfer[2]).open("wb") as output:
                if input_data is not None:
                    output.write(input_data)
                    sent = len(input_data)
                else:
                    while chunk := input_stream.read(64 * 1024):
                        output.write(chunk)
                        sent += len(chunk)
            return CommandResult(0, input_bytes_sent=sent)
        if input_stream is not None:
            assert shell[3] == "--stream-submit"
            self.remote_scripts.append(shlex.join(shell))
            self.calls.append("submit")
            shell[0] = sys.executable
            authority = str(self.root / "authority.json")
            shell[2] = self._launcher_source(authority, shell[2])
            return run_command(shell, timeout=timeout, input_stream=input_stream)
        payload = json.loads(base64.b64decode(shell[3]))
        managed_root = Path(payload["managed_root"])
        if managed_root.is_dir():
            # Each fake remote invocation is a short-lived process on one
            # native host. Keep an existing persisted counter baseline recent.
            (managed_root / ".cpu-load-sample.json").write_text(json.dumps({
                "ticks": [0, 0, 0, 0], "wall_time": time.time(),
                "boot_session": "test-boot-session",
            }))
        if self._test_helper is not None:
            payload["helper_sha256"], payload["helper_size_bytes"] = self._test_helper
            shell[3] = base64.b64encode(json.dumps(
                payload, separators=(",", ":"), sort_keys=True).encode()).decode()
        self.remote_scripts.append(shlex.join(shell))
        expected = payload["helper_sha256"]
        helper = (Path(payload["managed_root"]) / "helpers" / "remote-ci" /
                  f"goalflight_remote_ci_node-{expected}.py")
        try:
            installed = hashlib.sha256(helper.read_bytes()).hexdigest() == expected
        except OSError:
            installed = False
        uploading = input_data is not None or len(shell) > 4
        runs_helper = installed or uploading
        if runs_helper:
            self.calls.append(payload["operation"])
        if self.before and runs_helper:
            self.before(payload)
        shell[3] = base64.b64encode(json.dumps(payload, separators=(",", ":"),
                                               sort_keys=True).encode()).decode()
        shell[0] = sys.executable
        authority = str(self.root / "authority.json")
        shell[2] = self._launcher_source(authority, shell[2])
        return run_command(
            shell, timeout=timeout, input_data=input_data,
            env={**env, "SSH_CONNECTION": "192.0.2.2 51234 192.0.2.10 22"},
        )

    def close(self, config):
        node = RemoteRunner(config, executor=self).nodes["box-a"]
        try:
            records = node.call("list")
        except ci.RemoteCIError:
            records = []
        for record in records:
            if record.get("state") == "UNREADABLE":
                continue
            key = {"run_dir": record["run_directory"], "lease_token": record["lease_token"]}
            owner = {name: record.get(name) for name in
                     ("owner_host", "owner_pid", "owner_start_token", "owner_identity")}
            try:
                if record.get("remote_run"):
                    node.call("cancel", **key, identity=record["remote_run"], expected_owner=owner)
                elif record.get("state") != "released":
                    node.call("release", **key, expected_owner=owner)
            except ci.RemoteCIError:
                pass
        # Cancel removes the job. This sweep is the backstop, and it fails
        # the test if a member cannot be proved dead.
        _sweep_managed_jobs(self.root)


@pytest.fixture
def node_env(tmp_path):
    config = _config(tmp_path, token_pool_size=1)
    executor = ScriptedExecutor(tmp_path / "fake-node")
    runner = RemoteRunner(config, executor=executor)
    yield config, executor, runner, runner.nodes["box-a"]
    executor.close(config)


def spec(request_id="request-1"):
    return ArmSpec("candidate", "b"*40, "a"*40, "b"*40,
                   ("tests/test_one.py",), ("tests/test_one.py", "-v"),
                   request_id, "box-a", False)


def pool_spec(request_id="request-1"):
    root, sha, temporary_root = _test_source()
    bundle_path = temporary_root / f"bundle-{time.time_ns()}.bundle"
    return ArmSpec("candidate", sha, sha, sha,
                   ("tests/test_one.py",), ("tests/test_one.py", "-v"),
                   request_id, "box-a", False, bundle_path=bundle_path,
                   snapshot_root=root, snapshot_ref="HEAD")


def enqueue(node, request_id="request-1", owner=None):
    return node.call("enqueue", request_id=request_id, arm="candidate",
                     owner=owner or RemoteRunner._owner())


def key(record):
    return {"run_dir": record["run_directory"], "lease_token": record["lease_token"]}


def wait_state(node, record, states, *, timeout_seconds=5):
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        current = node.call("status", **key(record))
        if current["state"] in states:
            return current
        time.sleep(0.01)
    raise AssertionError(f"never reached {states}: {current}")


def start(node, record, code="import time; time.sleep(3)"):
    return node.call("start", **key(record),
                     command={"argv": [sys.executable, "-c", code],
                              "env": _source_bundle_env(record), "timeout": 10})


def cancel_admitted(node, record):
    owner = {name: record.get(name) for name in
             ("owner_host", "owner_pid", "owner_start_token", "owner_identity")}
    identity = record.get("remote_run")
    if identity is None:
        return node.call("release", **key(record), expected_owner=owner)
    return node.call("cancel", **key(record), identity=identity, expected_owner=owner)


def test_config_validation_rejects_ad_hoc_managed_run_directory(tmp_path: Path) -> None:
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["managed_run_directory"] = "/tmp/remote-ci-runs"
    path = tmp_path / "bad-managed-root.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(Exception, match="managed_run_directory must not be under /tmp"):
        load_config(path)


def test_git_push_transport_is_opt_in_and_requires_a_boolean(tmp_path: Path) -> None:
    default_root = tmp_path / "default"
    default_root.mkdir()
    config = _config(default_root)
    assert config.git_push_transport is False

    raw = _raw_config(tmp_path / "enabled")
    raw["git_push_transport"] = True
    path = tmp_path / "enabled" / "config.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(raw), encoding="utf-8")
    assert _load_fake_node_config(path).git_push_transport is True

    raw["git_push_transport"] = "true"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ci.ConfigError, match="git_push_transport must be a boolean"):
        _load_fake_node_config(path)


@pytest.mark.parametrize(("length", "valid"), [(64, True), (65, False)])
def test_config_repo_id_fits_node_namespace(tmp_path: Path, length: int, valid: bool) -> None:
    raw = _raw_config(tmp_path)
    raw["repo"] = "p" * length
    raw["boxes"]["box-a"]["managed_run_directory"] = str(
        ROOT / "tests" / "fixtures" / "remote_ci" / "managed"
    )
    path = tmp_path / "repo-id-length.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    if valid:
        assert load_config(path).repo == "p" * length
    else:
        with pytest.raises(ci.ConfigError, match="repo.*64"):
            load_config(path)
        import goalflight_remote_ci_node as node
        with pytest.raises(ValueError, match="repo.*64"):
            node.safe_repo("p" * length)


def test_wrapper_does_not_stamp_skill_project_for_another_git_repo(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    caller = tmp_path / "sample-pm"
    _init_repo(caller)
    (caller / ".goal-flight").mkdir()
    (caller / ".goal-flight" / "remote-ci.json").write_text(
        '{"repo": "sample-pm"}\n', encoding="utf-8",
    )
    (caller / "README").write_text("fixture\n", encoding="utf-8")
    _git(caller, "add", ".goal-flight/remote-ci.json", "README")
    _git(caller, "commit", "-m", "fixture")
    monkeypatch.chdir(caller)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_SPOOL_DIR", raising=False)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CPU_ROUTE", raising=False)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))

    raw = _raw_config(tmp_path / "skill-config")
    raw["repo"] = "goal-flight"
    raw["fallback"] = "fail"
    config_path = tmp_path / "skill-config" / "remote-ci.json"
    config_path.parent.mkdir()
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    loaded_paths = []

    def load_config(path):
        loaded_paths.append(path)
        return config

    monkeypatch.setattr(ci, "_load_local_config", load_config)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: False)

    result = ci.wrapper_main([
        "--cmd-id", "foreign-project-check", "--", sys.executable, "-c", "pass",
    ])

    output = capsys.readouterr()
    assert result == 2
    assert output.out == ""
    assert "--config <path>" in output.err
    assert "GOALFLIGHT_REMOTE_CI_CONFIG" in output.err
    assert not loaded_paths


def test_wrapper_config_defaults_to_skill_repository_only(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    skill_root = tmp_path / "skill-repository"
    _init_repo(skill_root)
    skill_scripts = skill_root / "scripts"
    skill_scripts.mkdir()
    skill_config = skill_root / ".goal-flight" / "remote-ci.json"
    skill_config.parent.mkdir()
    skill_config.write_text('{"repo": "goal-flight"}\n', encoding="utf-8")
    monkeypatch.setattr(ci, "__file__", str(skill_scripts / "goalflight_remote_ci.py"))

    default_path, caller_repo = ci._resolve_wrapper_config(None, skill_root, skill_root)

    assert default_path == skill_config
    assert caller_repo == "goal-flight"
    with pytest.raises(ci.ConfigError, match="--config.*GOALFLIGHT_REMOTE_CI_CONFIG"):
        ci._resolve_wrapper_config(None, tmp_path, None)

    unrelated = tmp_path / "goal-flight"
    _init_repo(unrelated)
    (unrelated / "README").write_text("fixture\n", encoding="utf-8")
    _git(unrelated, "add", "README")
    _git(unrelated, "commit", "-m", "fixture")
    with pytest.raises(ci.ConfigError, match="--config.*GOALFLIGHT_REMOTE_CI_CONFIG"):
        ci._resolve_wrapper_config(None, unrelated, unrelated)


@pytest.mark.parametrize("via_environment", [False, True])
def test_wrapper_explicit_config_sources_are_preserved(
    tmp_path: Path, monkeypatch, via_environment: bool,
) -> None:
    caller = tmp_path / "sample-pm"
    _init_repo(caller)
    (caller / "README").write_text("fixture\n", encoding="utf-8")
    _git(caller, "add", "README")
    _git(caller, "commit", "-m", "fixture")
    monkeypatch.chdir(caller)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_SPOOL_DIR", raising=False)
    monkeypatch.setenv("GOALFLIGHT_REMOTE_CPU_ROUTE", "local")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))

    raw = _raw_config(tmp_path / "explicit-config")
    raw["repo"] = "sample-pm"
    config_path = tmp_path / "explicit-config" / "remote-ci.json"
    config_path.parent.mkdir()
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    loaded_paths = []

    def load_config(path):
        loaded_paths.append(path)
        return config

    monkeypatch.setattr(ci, "_load_local_config", load_config)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: False)
    args = ["--cmd-id", "explicit-config-control", "--", sys.executable, "-c", "pass"]
    if via_environment:
        monkeypatch.setenv("GOALFLIGHT_REMOTE_CI_CONFIG", str(config_path))
    else:
        args = ["--config", str(config_path), *args]

    assert ci.wrapper_main(args) == ci.REMOTE_UNAVAILABLE_EXIT
    assert loaded_paths == [config_path]


def test_wrapper_refuses_config_whose_repo_differs_from_caller(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    caller = tmp_path / "sample-pm"
    _init_repo(caller)
    (caller / ".goal-flight").mkdir()
    (caller / ".goal-flight" / "remote-ci.json").write_text(
        '{"repo": "sample-pm"}\n', encoding="utf-8",
    )
    (caller / "README").write_text("fixture\n", encoding="utf-8")
    _git(caller, "add", ".goal-flight/remote-ci.json", "README")
    _git(caller, "commit", "-m", "fixture")
    monkeypatch.chdir(caller)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_SPOOL_DIR", raising=False)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))

    raw = _raw_config(tmp_path / "mismatched-config")
    raw["repo"] = "goal-flight"
    config_path = tmp_path / "mismatched-config" / "remote-ci.json"
    config_path.parent.mkdir()
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)

    result = ci.wrapper_main([
        "--config", str(config_path), "--cmd-id", "mismatch-check", "--",
        sys.executable, "-c", "pass",
    ])

    output = capsys.readouterr()
    assert result == 2
    assert output.out == ""
    assert "config repo 'goal-flight' does not match caller repository 'sample-pm'" in output.err
    assert "--config <path>" in output.err
    assert "GOALFLIGHT_REMOTE_CI_CONFIG" in output.err


def test_config_validation_rejects_unknown_selection_option(tmp_path: Path) -> None:
    config = _config(tmp_path)
    request = {
        "schema": "goalflight.remote-ci.request.v1",
        "request_id": "request-1",
        "project_id": config.repo,
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "--not-allowed"],
    }
    with pytest.raises(Exception, match="option is not allowed"):
        validate_request(request, config)


def test_command_request_defers_tree_metadata_to_daemon(tmp_path: Path) -> None:
    config = _config(tmp_path)
    request = validate_request({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": "command-1",
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "full-gate",
        "command": ["./tests/run.sh"],
        "repo_root": str(tmp_path / "repo"),
        "cwd_relative": "tests",
        "caller_env": {"CI": "1"},
        "receipt_metadata": {
            "dispatch_id": "dispatch-ci-2", "controller_label": "beta",
        },
    }, config)
    assert request["repo_root"] == str((tmp_path / "repo").resolve())
    assert request["cwd_relative"] == "tests"
    assert request["receipt_metadata"] == {
        "dispatch_id": "dispatch-ci-2", "controller_label": "beta",
    }
    assert not {"head_sha", "snapshot_sha", "candidate_sha", "tip_sha", "bundle_path"} & request.keys()


def test_whole_suite_command_bypasses_selector_while_normal_pytest_requires_one(
    tmp_path: Path,
) -> None:
    raw = _raw_config(tmp_path)
    raw["selection"]["max_targeted_files"] = 1
    raw["runner"]["command_overrides"] = {
        "train-pr": {
            "whole_suite": True,
            "pytest_args": ["-n", "6", "--dist", "loadgroup", "-m", "not nightly"],
            "wall_timeout_seconds": 12600,
            "exclusive_per_box": True,
        },
        "ordinary": {"pytest_args": ["-q"]},
    }
    path = tmp_path / "whole-suite-config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = load_config(path)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    base_request = {
        "schema": ci.REQUEST_SCHEMA,
        "request_id": "whole-suite",
        "project_id": config.repo,
        "kind": "gate",
        "command": [sys.executable, "-m", "pytest"],
        "repo_root": str(tmp_path / "repo"),
        "cwd_relative": "",
        "caller_env": {},
        "receipt_metadata": {},
    }

    accepted = validate_request({
        **base_request, "command_id": "train-pr",
    }, config)
    assert accepted["test_files"] == []
    assert ci._command_with_override(
        base_request["command"], config.runner.command_overrides["train-pr"],
        cwd_relative="", profile_enabled=False, pytest_workers_cap=None,
    ) == (
        sys.executable, "-m", "pytest", "-n", "6", "--dist", "loadgroup",
        "-m", "not nightly", "tests",
    )
    assert config.runner.command_overrides["train-pr"].exclusive_per_box is True
    assert config.runner.command_overrides["train-pr"].wall_timeout_seconds == 12600
    assert ci._remote_phase_budgets(config, "train-pr")["execution"] == 12600
    arm_spec = ArmSpec(
        arm="candidate", sha="a" * 40, tip_sha="a" * 40,
        candidate_sha="a" * 40, test_files=(), selection=(),
        request_id="whole-suite-spec", box="box-a", overlay=False,
        command=tuple(base_request["command"]), command_id="train-pr",
    )
    command_spec = runner._resident_command_spec(arm_spec, runner.nodes["box-a"])
    assert command_spec["argv"][-1] == "tests"
    assert command_spec["wall_timeout"] == 12600
    assert command_spec["env"]["GOALFLIGHT_REMOTE_CI_EMIT_REPORT_LOG"] == "1"

    with pytest.raises(ci.RemoteCIError, match="selection must"):
        validate_request({
            **base_request, "request_id": "ordinary-pytest", "command_id": "ordinary",
        }, config)


def test_configured_command_override_replaces_caller_command_and_exports_revisions(
    tmp_path: Path,
) -> None:
    raw = _raw_config(tmp_path)
    configured_command = ["./scripts/train-project", "--ci", "{sha}"]
    raw["runner"]["command_overrides"] = {
        "train": {
            "command": configured_command,
            "wall_timeout_seconds": 90,
            "exclusive_per_box": True,
        },
    }
    config = DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    override = config.runner.command_overrides["train"]
    assert override.command == tuple(configured_command)

    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    run_sha = "a" * 40
    candidate_sha = "b" * 40
    base_sha = "c" * 40
    default_branch_sha = "d" * 40
    spec = ArmSpec(
        arm="candidate", sha=run_sha, tip_sha=base_sha,
        candidate_sha=candidate_sha, test_files=("tests/caller.py",),
        selection=("tests/from-selection.py",), request_id="configured-command",
        box="box-a", overlay=False,
        command=(sys.executable, "-m", "pytest", "tests/from-command.py"),
        command_id="train", head_sha=candidate_sha, default_branch_sha=default_branch_sha,
        snapshot_sha=run_sha, base_sha=base_sha,
    )
    command_spec = runner._resident_command_spec(spec, runner.nodes["box-a"])
    assert command_spec["argv"] == [*configured_command[:2], run_sha]
    assert command_spec["wall_timeout"] == 90
    assert command_spec["env"]["GOALFLIGHT_RUN_SHA"] == run_sha
    assert command_spec["env"]["GOALFLIGHT_CANDIDATE_SHA"] == candidate_sha
    assert command_spec["env"]["GOALFLIGHT_BASE_SHA"] == base_sha
    assert command_spec["env"]["GOALFLIGHT_DEFAULT_BRANCH_SHA"] == default_branch_sha

    request = {
        "schema": ci.REQUEST_SCHEMA,
        "request_id": "configured-command-request",
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "train",
        "command": configured_command,
        "repo_root": str(tmp_path / "repo"),
        "cwd_relative": "",
        "caller_env": {},
        "receipt_metadata": {},
    }
    accepted = validate_request(request, config)
    assert accepted["command"] == configured_command
    with pytest.raises(ci.ProfileIneligible, match="never_route") as blocked:
        validate_request(request, replace(config, never_route=("tests/private/",)))
    assert blocked.value.fallback_reason == "never-route"
    with pytest.raises(ci.RemoteCIError, match="caller test selection fields"):
        validate_request({**request, "test_files": ["tests/caller.py"]}, config)

    with pytest.raises(ci.RemoteCIError, match="without caller selectors"):
        validate_request({**request, "command": [*configured_command, "tests/a.py"]}, config)
    with pytest.raises(ci.RemoteCIError, match="caller test selection fields"):
        validate_request({
            **request, "command": None, "tip_sha": base_sha, "candidate_sha": candidate_sha,
            "test_files": ["tests/a.py"], "selection": ["tests/a.py"],
        }, config)


@pytest.mark.parametrize("command", [
    ["pytest"], ["py.test"], ["/bin/python3.12", "-m", "pytest", "-q"],
    ["/tools/run-pytest-ci", "tests/a.py"],
])
def test_fixed_command_rejects_pytest_at_config_load(tmp_path, command):
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {"train": {"command": command}}
    with pytest.raises(ci.ConfigError, match="cannot run pytest"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")


def test_fixed_command_pair_checkpoints_submit_revision_and_runs_fresh(tmp_path, monkeypatch):
    config = _config(tmp_path)
    override = ci.CommandOverride({}, (), command=("train",))
    config.runner.command_overrides["train"] = override
    repo = tmp_path / "repo"
    resolved = []

    def resolve(root):
        resolved.append(root)
        return "d" * 40

    monkeypatch.setattr(ci, "_default_branch_sha", resolve)
    source = tmp_path / "pair.json"
    source.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA, "request_id": "fixed-pair", "project_id": config.repo,
        "kind": "gate", "command_id": "train", "command": ["train"],
        "base_sha": "a" * 40, "fresh_base": False, "repo_root": str(repo),
        "head_sha": "b" * 40, "snapshot_sha": "b" * 40, "dirty": False,
    }), encoding="utf-8")
    queued = submit_request(source, config)
    assert resolved == [repo.resolve()]
    submitted = json.loads(queued.read_text())
    assert submitted["fresh_base"] is True
    assert submitted["_default_branch_sha"] == "d" * 40
    ci._save_resident_arm(queued, "base", {"phase": "accepted"})

    def recover(request, runner):
        arms = ci.build_pair_specs({**request, "box": "box-a"}, runner.config)
        for arm in arms:
            revisions = ci._command_revision_environment(arm, override)
            assert revisions["GOALFLIGHT_DEFAULT_BRANCH_SHA"] == "d" * 40
        return {"schema": ci.RESULT_SCHEMA, "status": "GREEN"}

    monkeypatch.setattr(ci, "run_matched_pair", recover)
    result = GateDaemon(config)._process_request(queued)
    assert result["status"] == "GREEN", result
    assert resolved == [repo.resolve()]


def test_fixed_command_rejects_cli_selectors(tmp_path, monkeypatch, capsys):
    repo = tmp_path / "repo"
    _init_repo(repo)
    _git(repo, "commit", "--allow-empty", "-m", "main")
    main = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", "-M", "main")
    _git(repo, "checkout", "-b", "topic")
    _git(repo, "commit", "--allow-empty", "-m", "topic")
    assert ci._default_branch_sha(repo) == main
    config = _config(tmp_path)
    config.runner.command_overrides["train"] = ci.CommandOverride({}, (), command=("train",))
    monkeypatch.chdir(repo)
    monkeypatch.setattr(ci, "_resolve_wrapper_config", lambda *_args: (config.path, None))
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)
    assert ci.wrapper_main(["--cmd-id", "train", "--", "train", "tests/a.py"]) == 2
    assert "without caller selectors" in capsys.readouterr().err


@pytest.mark.parametrize("field, value", [
    ("env_set", {"GOALFLIGHT_REMOTE_CI_EXIT_ONLY": "0"}),
    ("env_unset", ["GOALFLIGHT_REMOTE_CI_EXIT_ONLY"]),
    ("env_set", {"GOALFLIGHT_REMOTE_CI_CUSTOM": "1"}),
    ("env_unset", ["GOALFLIGHT_REMOTE_CI_CWD_RELATIVE"]),
])
def test_fixed_command_reserves_remote_ci_environment(tmp_path, field, value):
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {"train": {"command": ["train"], field: value}}
    with pytest.raises(ci.ConfigError, match="cannot override GOALFLIGHT_REMOTE_CI_"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")


@pytest.mark.parametrize("code", [0, 7])
def test_fixed_command_profile_exit_verdict_from_checkout_root(node_env, tmp_path, code):
    config, executor, _, _ = node_env
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "nested").mkdir()
    (repo / "nested/train.py").write_text("raise SystemExit(42)")
    (repo / "train.py").write_text(
        "import os, sys; assert 'PYTEST_ADDOPTS' not in os.environ; "
        "assert os.environ['GOALFLIGHT_DEFAULT_BRANCH_SHA'] == 'd' * 40; "
        f"sys.exit({code})",
    )
    _git(repo, "add", "train.py", "nested/train.py")
    _git(repo, "commit", "-m", "two train scripts")
    sha = _git(repo, "rev-parse", "HEAD")
    command = (sys.executable, "./train.py")
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {
        "train": {
            "command": list(command),
            "env_set": {"GOALFLIGHT_REMOTE_CI_CWD_RELATIVE": "nested"},
        },
    }
    with pytest.raises(ci.ConfigError, match="cannot override GOALFLIGHT_REMOTE_CI_CWD_RELATIVE"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")

    override = ci.CommandOverride({}, (), command=command)
    # The workload wrapper measures its own hostname outside the scripted node.
    executor.hostname = socket.gethostname()
    config = replace(
        config, profile_enabled=True,
        boxes={"box-a": replace(config.boxes["box-a"], expected_hostname=executor.hostname)},
        environment={"interpreter": sys.executable, "version_probe": [sys.executable, "-V"]},
        runner=replace(config.runner, command_overrides={"train": override}),
    )
    runner = RemoteRunner(config, executor=executor)
    request = validate_request({
        "schema": ci.REQUEST_SCHEMA, "request_id": "fixed-root", "project_id": config.repo,
        "kind": "gate", "command_id": "train", "command": list(command),
        "repo_root": str(repo), "cwd_relative": "nested", "base_sha": sha,
        "head_sha": sha, "snapshot_sha": sha, "dirty": False,
    }, config)
    _, candidate = build_pair_specs({
        **request, "box": "box-a", "_default_branch_sha": "d" * 40,
        "snapshot_root": str(repo), "snapshot_ref": "HEAD",
        "bundle_path": str(tmp_path / "train.bundle"),
    }, config)
    outcome = runner.run_arm(candidate)
    assert outcome.receipt is not None, outcome.error
    assert outcome.returncode == code
    assert not ci._receipt_has_test_nodes(outcome.receipt)
    verdict = ci.matched_pair_verdict(outcome, outcome)
    assert verdict["status"] == ("GREEN" if code == 0 else "RED")
    assert ci._remote_returncode(verdict, exit_only=True) == code
    assert ci._remote_returncode(verdict) != 0


def test_command_override_config_rejects_string_and_unknown_keys(tmp_path: Path) -> None:
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {"train": {"command": "./scripts/train"}}
    with pytest.raises(ci.ConfigError, match="runner.command_overrides.train.command must be a list of strings"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "string-command.json")

    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {
        "train": {"command": ["./scripts/train"], "unknown": True},
    }
    with pytest.raises(ci.ConfigError, match="runner.command_overrides.train has unknown keys"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "unknown-command-key.json")


def test_whole_suite_result_artifacts_are_fetched_and_published_locally(
    tmp_path: Path,
) -> None:
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {
        "train-pr": {"whole_suite": True, "wall_timeout_seconds": 12600},
    }
    path = tmp_path / "artifact-config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = load_config(path)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    bodies = {
        "junitxml": b"<testsuite tests='1'/>",
        "report_log": b'{"nodeid":"test_one"}\n',
    }

    class ArtifactNode:
        def call(self, operation, **kwargs):
            assert operation == "fetch"
            name = kwargs["artifact"]
            body = bodies[name]
            return {
                "status": "ok", "artifact": name, "compression": "gzip",
                "body_gzip_base64": base64.b64encode(gzip.compress(body)).decode(),
                "size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
            }

    spec = ArmSpec(
        arm="candidate", sha="a" * 40, tip_sha="a" * 40,
        candidate_sha="a" * 40, test_files=(), selection=(),
        request_id="artifact-request", box="box-a", overlay=False,
        command=(sys.executable, "-m", "pytest"), command_id="train-pr",
    )
    published = runner._fetch_command_artifacts(
        spec, ArtifactNode(), {"run_dir": "/managed/run", "lease_token": "lease"}, {},
    )

    for name, body in bodies.items():
        artifact = published[name]
        artifact_path = Path(artifact["path"])
        assert artifact_path.read_bytes() == body
        assert artifact["size_bytes"] == len(body)
        assert artifact["sha256"] == hashlib.sha256(body).hexdigest()

    first_run = Path(published["junitxml"]["path"]).parent.parent
    for index in range(6):
        runner._fetch_command_artifacts(
            replace(spec, request_id=f"newer-{index}"), ArtifactNode(),
            {"run_dir": "/managed/run", "lease_token": "lease"}, {},
        )
    assert not first_run.exists()
    assert len(list(first_run.parent.iterdir())) == 5
    assert (first_run.parent / "newer-5" / "candidate" / "pytest-results.xml").read_bytes() == bodies["junitxml"]


    class FailedReportNode(ArtifactNode):
        def call(self, operation, **kwargs):
            if kwargs["artifact"] == "report_log":
                raise ci.RemoteCIError("injected report-log fetch failure")
            return super().call(operation, **kwargs)

    for index in range(7):
        with pytest.raises(ci.RemoteCIError, match="report_log"):
            runner._fetch_command_artifacts(
                replace(spec, request_id=f"partial-{index}"), FailedReportNode(),
                {"run_dir": "/managed/run", "lease_token": "lease"}, {},
            )
        assert len(list(first_run.parent.iterdir())) == 5
    assert not (first_run.parent / "partial-0").exists()
    assert (first_run.parent / "partial-6" / "candidate" / "pytest-results.xml").read_bytes() == bodies["junitxml"]


@pytest.mark.parametrize(("host_env", "host_flags", "expected_boxes", "denied", "scenario"), [
    ({}, [], ["box-a", "box-b"], None, "green"),
    ({"GOALFLIGHT_REMOTE_HOSTS": "box-b"}, [], ["box-b"], None, "green"),
    ({"GOALFLIGHT_REMOTE_HOSTS": "box-b"}, [], ["box-b"], None, "final-capacity"),
    ({"GOALFLIGHT_REMOTE_HOSTS": "box-b"}, [], ["box-b"], None, "placement-deadline"),
    ({"GOALFLIGHT_REMOTE_HOSTS": "box-b"}, [], ["box-b"], None, "drain-deadline"),
    ({"GOALFLIGHT_DENY_HOSTS": "box-a"}, [], ["box-b"], ["box-a"], "green"),
    ({"GOALFLIGHT_REMOTE_HOSTS": "box-a", "GOALFLIGHT_DENY_HOSTS": "box-b"},
     ["--remote-hosts", "box-a, box-b", "--deny-hosts", "box-a"], ["box-b"], ["box-a"], "green"),
])
def test_pair_wrapper_submission_survives_daemon_revalidation(
    tmp_path: Path, monkeypatch, capsys, host_env, host_flags, expected_boxes, denied, scenario,
) -> None:
    repo = tmp_path / "caller"
    _init_repo(repo)
    (repo / "tests").mkdir()
    (repo / "tests/test_one.py").write_text("def test_one(): pass\n", encoding="utf-8")
    _git(repo, "add", "tests/test_one.py")
    _git(repo, "commit", "-m", "fixture")
    base_sha = _git(repo, "rev-parse", "HEAD")

    spool = tmp_path / "spool"
    (spool / "requests").mkdir(parents=True)
    (spool / "results").mkdir()
    config_raw = _raw_config(spool)
    config_raw["paths"]["queue_dir"] = str(spool / "requests")
    config_raw["paths"]["result_dir"] = str(spool / "results")
    config_raw["boxes"]["box-a"]["managed_run_directory"] = str(tmp_path / "fake-node")
    config_raw["boxes"]["box-b"] = {
        **config_raw["boxes"]["box-a"],
        "host": "worker-b.example.invalid",
        "expected_hostname": "measured-b",
        "managed_run_directory": str(tmp_path / "fake-node-b"),
    }
    config_path = tmp_path / "remote-ci.json"
    config_path.write_text(json.dumps(config_raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    monkeypatch.chdir(repo)
    monkeypatch.setenv("GOALFLIGHT_REMOTE_CI_SPOOL_DIR", str(spool))
    for name in ("GOALFLIGHT_REMOTE_HOSTS", "GOALFLIGHT_DENY_HOSTS"):
        monkeypatch.delenv(name, raising=False)
    for name, value in host_env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(ci, "_resolve_wrapper_config", lambda *_args: (config_path, None))
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: True)
    monkeypatch.setattr(ci, "_remote_returncode", lambda _result, **_kwargs: 0)
    drain_flag = ci._drain_flag_path(config)
    drain_flag.write_text(json.dumps({
        "set_by_pid": 1, "start_token": "live", "nonce": "live",
    }), encoding="utf-8")
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)

    def assert_wait_precedes_request_temp(current_config, **_kwargs):
        assert not list(current_config.queue_dir.glob(".request.*.tmp"))
        drain_flag.unlink()

    if scenario != "drain-deadline":
        monkeypatch.setattr(ci, "_wait_for_client_drain", assert_wait_precedes_request_temp)
    if scenario in {"placement-deadline", "drain-deadline"}:
        now = [100.0]
        monkeypatch.setattr(ci, "time", SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
            time=time.time,
        ))
        monkeypatch.setattr(ci, "_command_queue_wait_seconds", lambda *_args: 0.5)

    submit = ci.submit_request

    def submit_and_finish(source, current_config):
        assert source.parent == current_config.queue_dir
        assert source.name.startswith(".request.")
        queued_request = submit(source, current_config)
        request = json.loads(queued_request.read_text(encoding="utf-8"))
        result_path = current_config.result_dir / f"{request['request_id']}.json"
        receipt = json.loads((FIXTURES / "receipt-pass.json").read_text(encoding="utf-8"))
        result = {
            "request_id": request["request_id"], "status": "GREEN",
            "base": {"status": "green", "returncode": 0, "receipt": receipt},
            "candidate": {"status": "green", "returncode": 0, "receipt": receipt},
        }
        if scenario == "final-capacity":
            result = {
                "request_id": request["request_id"], "status": "ERROR",
                "returncode": 75, "fallback_reason": "pair-not-placed",
                "error": "timed out waiting for Studio capacity; box-b: saturated",
            }
        elif scenario == "placement-deadline":
            result = {
                "request_id": request["request_id"], "attempt_id": request["attempt_id"],
                "status": "SUBMITTED", "remote_ticket_accepted": True,
                "base": {"lease": {"state": "running", "box": "box-b"}},
            }

            def publish_candidate_placement(_delay):
                now[0] += 0.5
                result_path.write_text(json.dumps({
                    "request_id": request["request_id"], "attempt_id": request["attempt_id"],
                    "status": "SUBMITTED", "box_id": "box-b",
                    "remote_ticket_accepted": False, "error": "studios saturated",
                }), encoding="utf-8")

            monkeypatch.setattr(ci.time, "sleep", publish_candidate_placement)
        result_path.write_text(json.dumps(result), encoding="utf-8")
        return queued_request

    monkeypatch.setattr(ci, "submit_request", submit_and_finish)

    assert ci.wrapper_main([
        "--pair", "--base", base_sha, "--fresh-base", "--cmd-id", "full-gate", *host_flags, "--",
        sys.executable, "-m", "pytest", "tests/test_one.py", "-q",
    ]) == (0 if scenario == "green" else 75)
    output = capsys.readouterr().err
    if scenario == "placement-deadline":
        assert "remote-admission-deadline: box-b: studios saturated" in output
    if scenario == "drain-deadline":
        assert "box-b: drain wait expired before request publication" in output
        assert not list(config.queue_dir.glob("*.json"))
        return

    queued = next(config.queue_dir.glob("*.json"))
    daemon = GateDaemon(config)
    received = {}

    def run_pair(request, _runner):
        received.update(request)
        return {"schema": ci.RESULT_SCHEMA, "request_id": request["request_id"],
                "status": "GREEN"}

    monkeypatch.setattr(ci, "run_matched_pair", run_pair)
    result = daemon._process_request(queued)

    assert result["status"] == "GREEN"
    assert received["base_sha"] == base_sha
    assert received["fresh_base"] is True
    assert received["test_files"] == ["tests/test_one.py"]
    assert received["box_set"] == expected_boxes
    assert received.get("deny_hosts") == denied


def test_command_request_still_rejects_caller_test_selection(tmp_path: Path) -> None:
    config = _config(tmp_path)
    with pytest.raises(ci.RemoteCIError, match="cannot include test selection fields"):
        validate_request({
            "schema": ci.REQUEST_SCHEMA,
            "request_id": "command-selection-1",
            "project_id": config.repo,
            "kind": "gate",
            "command_id": "full-gate",
            "command": [sys.executable, "-m", "pytest", "tests/test_one.py"],
            "repo_root": str(tmp_path),
            "cwd_relative": "",
            "base_sha": "a" * 40,
            "test_files": ["tests/test_one.py"],
        }, config)


def test_pair_command_restart_preserves_files_and_rechecks(
    tmp_path: Path, monkeypatch,
) -> None:
    repo = tmp_path / "caller"
    _init_repo(repo)
    (repo / "tests").mkdir()
    (repo / "tests/test_one.py").write_text("def test_one(): pass\n", encoding="utf-8")
    _git(repo, "add", "tests/test_one.py")
    _git(repo, "commit", "-m", "fixture")
    base_sha = _git(repo, "rev-parse", "HEAD")
    (repo / "tests/test_one.py").write_text(
        "def test_one(): assert True\n", encoding="utf-8",
    )
    _git(repo, "add", "tests/test_one.py")
    _git(repo, "commit", "-m", "candidate")
    candidate_head = _git(repo, "rev-parse", "HEAD")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    raw_config = _raw_config(daemon_root)
    raw_config["admission"] = "box"
    raw_config["paths"]["queue_dir"] = str(daemon_root / "queue")
    raw_config["paths"]["result_dir"] = str(daemon_root / "results")
    raw_config["boxes"]["box-a"]["managed_run_directory"] = str(daemon_root / "fake-node")
    config_path = daemon_root / "remote-ci.json"
    config_path.write_text(json.dumps(raw_config), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    config.queue_dir.mkdir(parents=True)
    request_source = tmp_path / "pair-request.json"
    request_source.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": "restart-pair",
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "full-gate",
        "command": [sys.executable, "-m", "pytest", "tests/test_one.py", "-q"],
        "base_sha": base_sha,
        "repo_root": str(repo),
        "cwd_relative": "",
        "caller_env": {},
    }), encoding="utf-8")
    queued = submit_request(request_source, config)
    daemon = GateDaemon(config)
    pin_config = replace(config, admission_mode="blocking")
    pin_runner = type(
        "Runner", (), {"config": pin_config, "choose_box": lambda self, **_kwargs: "box-a"},
    )()
    captured = []

    def recover_after_restart(request, _runner):
        if not request.get("box"):
            request = ci._pin_request_box(request, pin_runner)
            pinned = json.loads(queued.read_text(encoding="utf-8"))
            assert pinned["test_files"] == []
            assert pinned["derived_test_files"] == ["tests/test_one.py"]
        specs = build_pair_specs(request, config)
        commands = tuple(
            ci._command_for_node(
                spec, "tests/test_one.py::test_sample", config.selection,
                repo_root=str(repo),
            )
            for spec in specs
        )
        captured.append((
            tuple(spec.sha for spec in specs),
            tuple(spec.test_files for spec in specs),
            commands,
        ))
        phase = "preparing" if len(captured) == 1 else "accepted"
        ci._save_resident_arm(
            Path(request["_spool_path"]), "base", {"phase": phase},
        )
        status = "GREEN" if len(captured) == 3 else "SUBMITTED"
        return {"schema": ci.RESULT_SCHEMA, "request_id": request["request_id"],
                "status": status, "remote_ticket_accepted": True}

    monkeypatch.setattr(ci, "run_matched_pair", recover_after_restart)
    assert daemon._process_request(queued)["status"] == "SUBMITTED"
    assert daemon._process_request(queued)["status"] == "SUBMITTED"
    shutil.rmtree(repo)
    result = daemon._process_request(queued)

    assert result["status"] == "GREEN", (result, captured)
    expected_shas = (base_sha, candidate_head)
    expected_files = (("tests/test_one.py",), ("tests/test_one.py",))
    assert base_sha != candidate_head
    assert len(captured) == 3
    assert captured[0][0] == captured[1][0] == captured[2][0] == expected_shas
    assert captured[0][1] == captured[1][1] == captured[2][1] == expected_files
    assert captured[0][2] == captured[1][2] == captured[2][2]


def test_git_snapshot_timeout_fails_as_a_remote_ci_error(tmp_path: Path, monkeypatch) -> None:
    killed = []

    class TimedOutProcess:
        pid = 987654
        returncode = None

        def communicate(self, timeout=None):
            if timeout is not None:
                raise subprocess.TimeoutExpired(["git", "status"], timeout)
            self.returncode = -signal.SIGKILL
            return "", ""

    def fake_popen(argv, **kwargs):
        assert argv == ["git", "-C", str(tmp_path), "status"]
        assert kwargs["start_new_session"] is True
        return TimedOutProcess()

    monkeypatch.setattr(ci.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(ci.os, "killpg", lambda pgid, sig: killed.append((pgid, sig)))
    with pytest.raises(ci.RemoteCIError, match="git status exceeded 0.01s"):
        ci._git_output(tmp_path, ["status"], timeout=0.01)
    assert killed == [(987654, signal.SIGKILL)]


def _install_fake_git(tmp_path: Path, monkeypatch, source: str) -> None:
    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    fake_git = fake_bin / "git"
    fake_git.write_text(f"#!{sys.executable}\n{source}", encoding="utf-8")
    fake_git.chmod(0o755)
    monkeypatch.setenv(
        "PATH", os.pathsep.join((str(fake_bin), os.environ.get("PATH", ""))),
    )


def _pid_is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_for_pid_exit(pid: int, timeout: float = 1) -> bool:
    deadline = time.monotonic() + timeout
    while _pid_is_alive(pid) and time.monotonic() < deadline:
        time.sleep(0.01)
    return not _pid_is_alive(pid)


def test_snapshot_bundle_timeout_kills_git_descendants_and_removes_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    pid_file = tmp_path / "child.pid"
    monkeypatch.setenv("FAKE_GIT_CHILD_PID", str(pid_file))
    monkeypatch.setattr(ci, "BUNDLE_PREPARATION_TIMEOUT_SECONDS", 2.0)
    _install_fake_git(
        tmp_path, monkeypatch,
        "import os\n"
        "import pathlib\n"
        "import sys\n"
        "import time\n"
        "args = sys.argv[1:]\n"
        "bundle = pathlib.Path(args[4])\n"
        "child = os.fork()\n"
        "if child == 0:\n"
        "    pathlib.Path(os.environ['FAKE_GIT_CHILD_PID']).write_text(str(os.getpid()))\n"
        "    lock_fd = os.open(str(bundle) + '.lock', os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)\n"
        "    os.dup2(lock_fd, 1)\n"
        "    os.close(lock_fd)\n"
        "    os.close(2)\n"
        "    os.write(1, b'partial bundle')\n"
        "    while True:\n"
        "        time.sleep(1)\n"
        "while True:\n"
        "    time.sleep(1)\n",
    )
    bundle_path = tmp_path / "request.bundle"
    temporary_bundle = bundle_path.with_name(f".{bundle_path.name}.tmp")

    with pytest.raises(ci.RemoteCIError, match="git bundle create"):
        ci._create_snapshot_bundle(
            tmp_path, "HEAD", bundle_path, "a" * 40, None,
        )

    child_pid = int(pid_file.read_text(encoding="utf-8"))
    child_dead = _wait_for_pid_exit(child_pid)
    temporary_exists = temporary_bundle.exists()
    lock_exists = Path(f"{temporary_bundle}.lock").exists()
    if not child_dead:
        with contextlib.suppress(ProcessLookupError):
            os.kill(child_pid, signal.SIGKILL)
        _wait_for_pid_exit(child_pid)

    observed = {
        "child_dead": child_dead,
        "temporary_bundle_exists": temporary_exists,
        "temporary_lock_exists": lock_exists,
        "published_bundle_exists": bundle_path.exists(),
    }
    assert observed == {
        "child_dead": True,
        "temporary_bundle_exists": False,
        "temporary_lock_exists": False,
        "published_bundle_exists": False,
    }


def test_snapshot_bundle_success_still_publishes_bundle(tmp_path: Path, monkeypatch) -> None:
    _install_fake_git(
        tmp_path, monkeypatch,
        "import pathlib\n"
        "import sys\n"
        "pathlib.Path(sys.argv[5]).write_bytes(b'bundle fixture')\n",
    )
    bundle_path = tmp_path / "request.bundle"
    temporary_bundle = bundle_path.with_name(f".{bundle_path.name}.tmp")

    result = ci._create_snapshot_bundle(
        tmp_path, "HEAD", bundle_path, "a" * 40, None,
    )

    assert result == bundle_path
    assert bundle_path.read_bytes() == b"bundle fixture"
    assert not temporary_bundle.exists()
    assert not Path(f"{temporary_bundle}.lock").exists()


def test_base_import_error_is_red_even_when_exit_and_summary_are_green(tmp_path: Path) -> None:
    del tmp_path
    base = parse_receipt(FIXTURES / "receipt-base-import-error.json")
    candidate = parse_receipt(FIXTURES / "receipt-pass.json")
    verdict = matched_pair_verdict(
        ArmOutcome("base", "green", 0, base),
        ArmOutcome("candidate", "green", 0, candidate),
    )
    assert verdict["status"] == "RED"
    assert verdict["base_red"] is True
    assert verdict["candidate_red"] is False
    assert verdict["measured_hostnames"]["base"] == "ci-worker.example.invalid"


def test_missing_pair_receipt_does_not_claim_base_failures_were_fixed() -> None:
    base = {
        "status": "red", "returncode": 1,
        "receipt": {
            "schema": ci.RECEIPT_SCHEMA,
            "hostname": "studio.example.invalid",
            "status": "fail", "returncode": 1,
            "passed": 0, "failed": 1, "skipped": 0, "errors": 0,
            "failing_node_ids": ["tests/test.py::test_base_failure"],
            "collection_import_errors": [], "first_error_lines": [],
        },
    }
    candidate = {
        "status": "missing-output", "returncode": 0,
        "error": "missing-output: remote output collection failed: SSH reset",
    }

    verdict = matched_pair_verdict(base, candidate)

    assert verdict["status"] == "RED"
    assert verdict["fixed_failure_node_ids"] == []
    assert verdict["new_failure_node_ids"] == []


def test_informational_failure_fields_do_not_change_gate_verdict() -> None:
    baseline = {
        "schema": ci.RECEIPT_SCHEMA, "hostname": "studio.example.invalid",
        "status": "fail", "returncode": 1, "passed": 2, "failed": 1,
        "errors": 0, "skipped": 0, "failing_node_ids": ["tests/test.py::test_x"],
        "collection_import_errors": [], "first_error_lines": [],
    }
    detailed = {
        **baseline,
        "failure_summary": {
            "failing_node_ids": ["tests/test.py::test_x"],
            "collection_import_errors": [],
        },
        "failure_excerpt": ["E   assertion failed"],
        "failure_summary_complete": True,
        "stdout_path": "/remote/run/stdout",
    }
    base = parse_receipt(FIXTURES / "receipt-pass.json")
    plain_verdict = matched_pair_verdict(
        ArmOutcome("base", "green", 0, base),
        ArmOutcome("candidate", "red", 1, parse_receipt(baseline)),
    )
    detailed_verdict = matched_pair_verdict(
        ArmOutcome("base", "green", 0, base),
        ArmOutcome("candidate", "red", 1, parse_receipt(detailed)),
    )
    assert parse_receipt(detailed).to_dict()["failure_summary"] == detailed["failure_summary"]
    decision_fields = (
        "status", "base_red", "candidate_red",
        "new_failure_node_ids", "fixed_failure_node_ids",
    )
    assert tuple(detailed_verdict[field] for field in decision_fields) == tuple(
        plain_verdict[field] for field in decision_fields
    )
    assert ci._remote_returncode(detailed_verdict) == ci._remote_returncode(plain_verdict)


def test_red_pair_exit_uses_nonzero_base_status_or_one_for_receipt_red() -> None:
    assert ci._remote_returncode({
        "status": "RED", "base": {"returncode": 9},
        "candidate": {"returncode": 0},
    }) == 9
    assert ci._remote_returncode({
        "status": "RED", "base": {"returncode": 0},
        "candidate": {"returncode": 0},
    }) == 1


def test_remote_returncode_reconciles_receipts_with_green_status() -> None:
    receipt = {
        "schema": ci.RECEIPT_SCHEMA,
        "hostname": "studio.example.invalid",
        "status": "pass",
        "returncode": 0,
        "passed": 1,
        "failed": 0,
        "skipped": 0,
        "errors": 0,
        "failing_node_ids": [],
        "collection_import_errors": [],
        "first_error_lines": [],
    }
    green = {
        "status": "GREEN",
        "candidate": {"status": "green", "returncode": 0, "receipt": receipt},
    }
    red_receipt = {
        **receipt,
        "passed": 0,
        "failed": 1,
        "failing_node_ids": ["tests/test_one.py::test_red"],
    }
    false_green = {
        "status": "GREEN",
        "candidate": {"status": "green", "returncode": 0, "receipt": red_receipt},
    }
    no_nodes = {
        "status": "GREEN",
        "candidate": {
            "status": "green", "returncode": 0,
            "receipt": {**receipt, "passed": 0},
        },
    }

    assert ci._remote_returncode(green) == 0
    assert ci._remote_returncode(false_green) == 1
    assert ci._remote_returncode(no_nodes) == 1
    assert ci._zero_test_node_arms(no_nodes) == ["candidate"]


def test_receipt_parser_uses_measured_hostname_and_rejects_alias_only() -> None:
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")
    assert receipt.hostname == "ci-worker.example.invalid"
    assert receipt.duration_seconds == 18.4
    assert "dispatch_id" not in receipt.to_dict()
    with pytest.raises(ReceiptError, match="answering hostname"):
        parse_receipt({"status": "pass", "passed": 1})
    assert receipt_from_output("noise\n" + json.dumps(receipt.to_dict())).hostname == receipt.hostname


def _output_secret_receipt() -> dict[str, object]:
    return {
        "schema": ci.RECEIPT_SCHEMA,
        "hostname": "studio.example.invalid",
        "status": "pass",
        "token": "fixture-token-value",
        "lease_token": "fixture-lease-value",
        "run_token": "fixture-run-value",
        "owner_start_token": "fixture-start-value",
        "secret": "fixture-secret-value",
        "credential": "fixture-credential-value",
        "token_pool_size": 3,
    }


def _assert_output_redacts_fixture_secrets(output: str) -> None:
    for value in (
        "fixture-token-value", "fixture-lease-value", "fixture-run-value",
        "fixture-start-value", "fixture-secret-value", "fixture-credential-value",
    ):
        assert value not in output


def test_remote_result_printing_redacts_receipt_lease_and_stream_records(capsys) -> None:
    receipt = _output_secret_receipt()
    node_id = "tests/test_example.py::test_parse[lease_token=missing]"
    escaped = json.dumps({"record": json.dumps({"lease_token": receipt["lease_token"]})})
    line = f"FAILED {node_id} test_x[lease_token=fixture-lease-value]\nlog: {escaped}"
    encoded = base64.b64encode(line.encode()).decode("ascii")
    tail = {"text": line, "bytes_base64": encoded}
    result = {
        "status": "GREEN",
        "candidate": {
            "status": "green",
            "receipt": receipt,
            "lease": {"lease_token": "fixture-lease-value", "state": "running"},
        },
        "streams": {
            "stdout": {"tail": {"text": '{"run_token": "fixture-run-value"}'}},
            "stderr": {"tail": tail, "sha256": hashlib.sha256(line.encode()).hexdigest()},
        },
    }

    ci._print_remote_result(result)

    captured = capsys.readouterr()
    _assert_output_redacts_fixture_secrets(captured.out + captured.err)
    assert '"token_pool_size": 3' in captured.out
    stream = json.loads(captured.out.splitlines()[-1])["streams"]["stderr"]
    printed = stream["tail"]
    decoded = base64.b64decode(printed["bytes_base64"], validate=True).decode()
    assert decoded == printed["text"] == captured.err.rstrip("\n")
    assert decoded == line.replace("fixture-lease-value", "<redacted>")
    assert stream["sha256"] == hashlib.sha256(decoded.encode()).hexdigest()
    assert tail == {"text": line, "bytes_base64": encoded}
    assert receipt["lease_token"] == "fixture-lease-value"


def test_redacted_output_digest_matches_printed_bytes_for_invalid_utf8(capsys) -> None:
    raw = b"output\xff"
    stream = {
        "sha256": hashlib.sha256(raw).hexdigest(),
        "tail": {"text": raw.decode(errors="replace"), "bytes_base64": base64.b64encode(raw).decode()},
    }
    ci._print_remote_result({"streams": {"stdout": stream}})
    printed = json.loads(capsys.readouterr().out.splitlines()[-1])["streams"]["stdout"]
    data = base64.b64decode(printed["tail"]["bytes_base64"], validate=True)
    assert printed["sha256"] == hashlib.sha256(data).hexdigest()
    assert stream["sha256"] == hashlib.sha256(raw).hexdigest()


@pytest.mark.parametrize("json_output", [False, True])
def test_matched_pair_printing_redacts_receipt_and_diagnostic_secrets(
    tmp_path: Path, capsys, json_output: bool,
) -> None:
    node_id = "tests/test_example.py::test_parse[lease_token=missing]"
    secret_id = "test_x[lease_token=fixture-pair-value]"
    base_receipt = _output_secret_receipt()
    result = {
        "status": "GREEN",
        "base": {"status": "green", "returncode": 0, "receipt": base_receipt},
        "candidate": {
            "status": "green", "returncode": 0,
            "receipt": _output_secret_receipt(),
            "lease": {"lease_token": "fixture-pair-value", "token": "missing"},
        },
        "error": """reason='lease_token=fixture-lease-value' detail={"run_token": "fixture-run-value"}""",
        "new_failure_node_ids": [node_id, secret_id],
        "rechecks": {node_id: {"receipt": _output_secret_receipt()}, secret_id: {}},
    }

    summary = ci._emit_matched_pair_result(
        result, tmp_path / "pair-result.json", json_output=json_output,
    )

    captured = capsys.readouterr()
    _assert_output_redacts_fixture_secrets(captured.out + captured.err)
    assert "fixture-pair-value" not in captured.out
    assert node_id in captured.out
    assert "test_x[lease_token=<redacted>]" in captured.out
    if json_output:
        printed = json.loads(captured.out)
        assert printed["new_failure_node_ids"] == list(printed["rechecks"])
    assert summary["base"]["receipt"]["lease_token"] == "fixture-lease-value"


@pytest.mark.parametrize("command", ["list", "run-once", "cordon-status", "in-flight"])
def test_cli_record_printing_redacts_secret_fields(
    monkeypatch, capsys, command: str,
) -> None:
    record = {"lease": _output_secret_receipt(), "count": 1}
    monkeypatch.setattr(ci, "load_config", lambda _path: object())
    if command == "list":
        monkeypatch.setattr(ci, "list_remote_leases", lambda _config: [record])
        arguments = ["--config", "fixture.json", "list"]
    elif command == "run-once":
        class FakeDaemon:
            def __init__(self, _config):
                pass

            def poll_once(self):
                return record

        monkeypatch.setattr(ci, "GateDaemon", FakeDaemon)
        arguments = ["--config", "fixture.json", "run-once"]
    elif command == "cordon-status":
        monkeypatch.setattr(ci, "cordon_status", lambda _config, _box: [record])
        arguments = ["--config", "fixture.json", "cordon-status"]
    else:
        monkeypatch.setattr(ci, "in_flight_report", lambda _config: record)
        arguments = ["--config", "fixture.json", "in-flight", "--json"]

    assert ci.main(arguments) == 0

    _assert_output_redacts_fixture_secrets(capsys.readouterr().out)


def test_remote_progress_diagnostics_redact_secret_assignments(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    result_path = tmp_path / "request-result.json"
    result_path.write_text(json.dumps({
        "request_id": "request-fixture",
        "candidate": {
            "status": "running",
            "lease": {
                "box": "box-a",
                "lease_token": "fixture-lease-value",
                "state": "running lease_token=fixture-lease-value",
            },
        },
    }), encoding="utf-8")
    queue_dir = tmp_path / "queue"
    queue_dir.mkdir()
    request_path = queue_dir / "request-fixture.json"
    request_path.write_text("{}\n", encoding="utf-8")
    node = SimpleNamespace(call=lambda *args, **kwargs: {
        "status": "unhealthy", "reason": "lease_token=fixture-lease-value",
    })
    runner = SimpleNamespace(nodes={"box-a": node})
    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: runner)
    config = SimpleNamespace(queue_dir=queue_dir, boxes=runner.nodes)

    ci._print_remote_run_progress(result_path, "request-fixture", ("candidate",), 1)
    ci._print_queue_progress(
        config, request_path, "request-fixture", 1, True,
        {"candidate": {"lease": {
            "box": "box-a", "lease_token": "fixture-lease-value",
            "state": "running lease_token=fixture-lease-value",
        }}},
        time.monotonic() + 1,
    )

    stderr = capsys.readouterr().err
    assert 'unhealthy,reason=lease_token=<redacted>' in stderr
    _assert_output_redacts_fixture_secrets(stderr)


def test_submit_request_is_validated_and_queue_file_is_atomic(tmp_path: Path) -> None:
    config = _config(tmp_path)
    source = tmp_path / "request.json"
    source.write_text(
        json.dumps(
            {
                "schema": "goalflight.remote-ci.request.v1",
                "request_id": "request-1",
                "project_id": config.repo,
                "kind": "targeted",
                "tip_sha": "a" * 40,
                "candidate_sha": "b" * 40,
                "test_files": ["tests/test_one.py"],
                "selection": ["tests/test_one.py", "-q"],
            }
        ),
        encoding="utf-8",
    )
    queued = submit_request(source, config)
    assert queued == config.queue_dir / "request-1.json"
    assert json.loads(queued.read_text())["request_id"] == "request-1"


def test_submit_works_with_only_codex_workspace_write_requests_grant(tmp_path: Path) -> None:
    """Model the Codex workspace-write grant for spool/requests only."""
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.result_dir.mkdir(parents=True, exist_ok=True)
    source = _drain_test_request(tmp_path)
    payload = json.loads(source.read_text(encoding="utf-8"))

    config.queue_dir.chmod(0o700)
    config.state_dir.chmod(0o500)
    config.result_dir.chmod(0o500)
    tmp_path.chmod(0o500)
    try:
        staged = ci._create_client_request_source(payload, config)
        queued = submit_request(staged, config)
        assert queued.is_file()
        assert staged.parent == config.queue_dir
        assert (config.queue_dir / ".drain.lock").is_file()
    finally:
        tmp_path.chmod(0o700)
        config.state_dir.chmod(0o700)
        config.result_dir.chmod(0o700)


def _drain_test_request(tmp_path: Path, request_id: str = "drain-request") -> Path:
    source = tmp_path / f"{request_id}-source.json"
    source.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA, "request_id": request_id,
        "project_id": "default", "kind": "targeted", "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40, "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
    }), encoding="utf-8")
    return source


def test_submit_waits_for_client_drain_then_publishes_request(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    waits = []

    def clear_flag(seconds):
        waits.append(seconds)
        flag.unlink()

    queued = ci.submit_request(_drain_test_request(tmp_path), config)
    assert queued.is_file()
    assert json.loads(queued.read_text(encoding="utf-8"))["attempt_id"]
    assert waits == []

    flag.write_text(json.dumps({
        "set_at": ci._utc_now(), "set_by_pid": 1, "start_token": "live",
        "max_age_s": 10800,
    }))
    monkeypatch.setattr(ci.time, "sleep", clear_flag)
    second = ci.submit_request(_drain_test_request(tmp_path, "drain-request-2"), config)
    assert second.is_file() and waits
    output = capsys.readouterr().err
    assert "waiting for project drain" in output
    assert "drain cleared; request drain-request-2 queued" in output


def test_create_request_source_reports_cleared_drain(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({
        "set_by_pid": 1, "start_token": "live", "nonce": "live",
    }))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_wait_for_client_drain", lambda *_args, **_kwargs: flag.unlink())
    source = ci._create_client_request_source({"request_id": "staged-request"}, config)
    assert source.is_file()
    assert "drain cleared; request staged-request queued" in capsys.readouterr().err


def test_dead_setter_drain_flag_does_not_block_submit(tmp_path, monkeypatch):
    config = _config(tmp_path)
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    set_at = ci._utc_now()
    flag.write_text(json.dumps({
        "set_at": set_at, "heartbeat_at": ci._utc_now(),
        "set_by_pid": 1234, "start_token": "dead",
    }))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: False)
    queued = ci.submit_request(_drain_test_request(tmp_path), config)
    assert queued.is_file()


def test_submit_refuses_after_bounded_drain_wait_with_warning(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    config = replace(config, runner=replace(config.runner, timeout_seconds=0.01))
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({"set_at": ci._utc_now(),
                                "heartbeat_at": "2000-01-01T00:00:00+00:00",
                                "set_by_pid": 1, "start_token": "live", "nonce": "live"}))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    with pytest.raises(ci.RemoteCIError, match="drain wait expired"):
        ci.submit_request(_drain_test_request(tmp_path), config)
    assert not (config.queue_dir / "drain-request.json").exists()
    assert "drain wait expired" in capsys.readouterr().err


def test_submit_lock_wait_uses_bounded_client_wait(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config = replace(config, runner=replace(config.runner, timeout_seconds=0.03))
    source = _drain_test_request(tmp_path)
    lock = ci._drain_file_lock(
        config, exclusive=True, deadline=time.monotonic() + 1,
    )
    lock.__enter__()
    try:
        started = time.monotonic()
        with pytest.raises(ci.RemoteCIError, match="drain wait expired"):
            ci.submit_request(source, config)
        assert time.monotonic() - started < 0.5
        assert not (config.queue_dir / "drain-request.json").exists()
    finally:
        lock.__exit__(None, None, None)


def test_in_flight_counts_requests_blocking_and_resident_leases_and_clients(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    queued_path = config.queue_dir / "queued.json"
    queued_path.write_text("{}")
    ci._daemon_future_marker_path(config, queued_path).write_text(json.dumps({
        "pid": os.getpid(), "start_token": "active-daemon",
    }), encoding="utf-8")
    (config.queue_dir / "result.local.json").write_text("{}")
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([
        {"repo": config.repo, "state": "running", "lease_id": "blocking"},
        {"repo": config.repo, "state": "accepted", "resident_submission": True,
         "lease_id": "resident"},
        {"repo": "another-project", "state": "running", "lease_id": "other"},
    ], []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([77], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    report = ci.in_flight_report(config)
    assert report["count"] == 4
    assert report["requests"] == ["queued.json"]
    assert len(report["executing_leases"]) == 2
    assert report["clients"] == [77]


def _write_abandoned_request(
    config, request_id, *, resident=False, box="box-a",
):
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.result_dir.mkdir(parents=True, exist_ok=True)
    request_path = config.queue_dir / f"{request_id}.json"
    request = {
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "attempt_id": "attempt-current",
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
    }
    if box is not None:
        request["box"] = box
    if resident:
        request["_resident"] = {
            "arms": {"candidate": {
                "phase": "accepted",
                "box": box,
                "owner": {"owner_identity": "resident-owner"},
                "ticket": {"run_dir": "/managed/run", "lease_token": "ticket-token"},
            }},
        }
    request_path.write_text(json.dumps(request), encoding="utf-8")
    (config.result_dir / f"{request_id}.json").write_text(json.dumps({
        "schema": ci.RESULT_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "attempt_id": "attempt-current",
        "status": "REMOTE_UNAVAILABLE",
        "fallback_reason": "remote-ownership-unresolved",
        "error": "daemon config changed; local execution refused after submission",
    }), encoding="utf-8")
    ci._mark_request_abandoned(config, request_path, "remote-ownership-unresolved")
    return request_path


def _write_unabandoned_resident_request(config, request_id, *, box="box-a"):
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    path = config.queue_dir / f"{request_id}.json"
    path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "attempt_id": "attempt-current",
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
        "box": box,
        "_resident": {"arms": {"candidate": {
            "phase": "accepted", "box": box,
            "ticket": {"run_dir": "/managed/run", "lease_token": "ticket-token"},
        }}},
    }), encoding="utf-8")
    return path


def test_remote_unavailable_preserves_daemon_terminal_result(
    tmp_path, monkeypatch, capsys,
):
    repo = tmp_path / "caller"
    _init_repo(repo)
    (repo / "README").write_text("fixture\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "fixture")
    monkeypatch.chdir(repo)
    raw = _raw_config(tmp_path / "config")
    raw["fallback"] = "fail"
    config_path = tmp_path / "config" / "remote-ci.json"
    config_path.parent.mkdir()
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    monkeypatch.setattr(ci, "_resolve_wrapper_config", lambda *_args: (config_path, None))
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: True)

    submit = ci.submit_request

    def submit_then_refuse(source, current_config):
        queued = submit(source, current_config)
        request = json.loads(queued.read_text(encoding="utf-8"))
        ci._atomic_write_json(current_config.result_dir / f"{request['request_id']}.json", {
            "schema": ci.RESULT_SCHEMA,
            "request_id": request["request_id"],
            "attempt_id": request["attempt_id"],
            "project_id": current_config.repo,
            "candidate_sha": request["head_sha"],
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": "health-unknown",
            "remote_ticket_accepted": None,
            "candidate": {
                "arm": "candidate", "sha": request["head_sha"],
                "candidate_sha": request["head_sha"], "status": "setup-failed",
            },
        })
        return queued

    monkeypatch.setattr(ci, "submit_request", submit_then_refuse)

    result_code = ci.wrapper_main([
        "--cmd-id", "abandon-test", "--", sys.executable, "-c", "pass",
    ])

    queued = next(config.queue_dir.glob("*.json"))
    request = json.loads(queued.read_text(encoding="utf-8"))
    result = json.loads((config.result_dir / queued.name).read_text(encoding="utf-8"))
    assert request["attempt_id"]
    assert result["status"] == "LOCAL_FALLBACK_REQUIRED"
    assert result["attempt_id"] == request["attempt_id"]
    assert result_code == 69
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["status"] == result["status"]
    assert not ci._request_abandon_path(config, queued.stem).exists()
    assert not ci._request_cancel_path(config, queued.stem).exists()


def test_remote_unavailable_persists_after_request_was_consumed(tmp_path):
    config = _config(tmp_path)
    request_path = config.queue_dir / "consumed-request.json"
    result = {
        "schema": ci.RESULT_SCHEMA,
        "request_id": request_path.stem,
        "attempt_id": "attempt-current",
        "status": "REMOTE_UNAVAILABLE",
        "fallback_reason": "fallback-tree-changed",
    }

    assert ci._publish_request_result(
        config, request_path, result, abandon_reason="fallback-tree-changed",
    )

    persisted = json.loads(
        (config.result_dir / f"{request_path.stem}.json").read_text(encoding="utf-8")
    )
    assert persisted == result
    assert not ci._request_abandon_path(config, request_path.stem).exists()


def test_abandoned_resident_request_stays_in_flight_until_cancel_is_confirmed(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    request_path = _write_abandoned_request(
        config, "abandoned-resident", resident=True,
    )
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))

    report = ci.in_flight_report(config)

    assert report["count"] == 1
    assert report["requests"] == [request_path.name]

    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(
        json.dumps({"pid": 10, "status": "running"}), encoding="utf-8",
    )
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    daemon = ci.GateDaemon(config, runner=SimpleNamespace(reap=lambda: []))
    cancel_attempts = []

    def request_cancel(path):
        cancel_attempts.append(path.stem)
        request = json.loads(path.read_text(encoding="utf-8"))
        if len(cancel_attempts) > 1:
            request["_resident"]["arms"]["candidate"]["cancel_acknowledged"] = True
            path.write_text(json.dumps(request), encoding="utf-8")

    daemon._process_request = request_cancel
    commands = []

    def restart(command, **_kwargs):
        assert len(cancel_attempts) > 1
        assert not request_path.exists()
        commands.append(command)

    def poll_daemon(_seconds):
        daemon.poll_once()

    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=restart, sleeper=poll_daemon,
    )

    assert len(cancel_attempts) > 1
    assert len(commands) == 1
    assert json.loads((config.result_dir / f"{request_path.stem}.json").read_text())[
        "status"
    ] == "REMOTE_UNAVAILABLE"


def test_abandoned_request_is_not_run_after_restart_or_overwritten(tmp_path, monkeypatch):
    config = _config(tmp_path)
    request_path = _write_abandoned_request(config, "abandoned-no-ticket", box=None)
    result_path = config.result_dir / f"{request_path.stem}.json"
    original_result = result_path.read_bytes()
    daemon = ci.GateDaemon(config, runner=SimpleNamespace(
        reap=lambda: [], run_arm=lambda *_args, **_kwargs: pytest.fail("abandoned request ran"),
    ))

    result = daemon.poll_once()

    assert result["_abandoned_request"] is True
    assert not request_path.exists()
    assert not ci._request_abandon_path(config, request_path.stem).exists()
    assert result_path.read_bytes() == original_result


def test_drain_restart_proceeds_for_only_abandoned_requests(tmp_path, monkeypatch):
    config = _config(tmp_path)
    request_path = _write_abandoned_request(config, "abandoned-no-ticket", box=None)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    status_path = config.state_dir / "daemon.status.json"
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    commands = []

    def runner(command, **_kwargs):
        commands.append(command)

    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=runner, sleeper=lambda _seconds: None,
    )

    assert len(commands) == 1
    assert commands[0][:3] == ["launchctl", "kickstart", "-k"]
    assert request_path.is_file()


def test_drain_restart_preserves_unplaced_request_and_does_not_wait_for_its_client(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    request_id = "queued-without-ticket"
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.parent.mkdir(parents=True, exist_ok=True)
    request_path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "caller_identity": {"pid": 77, "start_token": "waiting-client"},
    }), encoding="utf-8")
    config.result_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(json.dumps({
        "pid": 10, "status": "running",
    }))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([77], False))
    monkeypatch.setattr(ci, "_local_box_work", lambda *_args: (False, None))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 0)
    commands = []

    def sleeper(_seconds):
        report = ci.in_flight_report(config)
        assert report["requests"] == []
        assert report["clients"] == []

    ci.drain_remote_ci(
        config, restart=True, timeout=120,
        runner=lambda command, **_kwargs: commands.append(command),
        sleeper=sleeper,
    )

    assert commands and commands[0][:3] == ["launchctl", "kickstart", "-k"]
    assert request_path.is_file()
    assert not (config.result_dir / f"{request_id}.json").exists()


def test_drain_restart_preserves_box_pinned_never_started_request_for_successor(
    tmp_path, monkeypatch,
):
    config = _two_box_disk_config(tmp_path, fallback="local")
    request_id = "queued-with-box-pin"
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.parent.mkdir(parents=True, exist_ok=True)
    request_path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
        "box": "box-a",
        "caller_identity": {"pid": 77, "start_token": "waiting-client"},
    }), encoding="utf-8")
    config.result_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(json.dumps({
        "pid": 10, "status": "running",
    }))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([77], False))
    monkeypatch.setattr(ci, "_local_box_work", lambda *_args: (False, None))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 0)
    report = ci.in_flight_report(config)
    assert report["count"] == 0
    assert report["requests"] == []
    assert report["clients"] == []
    commands = []

    ci.drain_remote_ci(
        config, restart=True, timeout=120,
        runner=lambda command, **_kwargs: commands.append(command),
        sleeper=lambda _seconds: None,
    )

    assert commands and commands[0][:3] == ["launchctl", "kickstart", "-k"]
    assert request_path.is_file()
    assert not (config.result_dir / f"{request_id}.json").exists()
    assert "box" not in json.loads(request_path.read_text(encoding="utf-8"))

    disk = {"box-a": 40.0, "box-b": 70.0}
    executed = []

    def remote_call(node, operation, **_kwargs):
        if operation == "health":
            return {
                "status": "healthy", "free_disk_gib": disk[node.box.name],
                "load": {
                    "hostname": node.box.expected_hostname,
                    "load1": 0.1, "cpu_busy_fraction": 0.1,
                },
                "tokens": {"free": 1},
            }
        if operation == "list":
            return []
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(ci.RemoteNode, "call", remote_call)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    def run_arm(spec, *, admission_deadline=None):
        executed.append(spec.box)
        return ci.ArmOutcome(spec.arm, "green", 0, receipt)

    monkeypatch.setattr(runner, "run_arm", run_arm)
    daemon = ci.GateDaemon(config, runner=runner)
    result = daemon.poll_once()

    assert result is not None and result["status"] == "GREEN"
    assert executed == ["box-b"]
    assert not request_path.exists()
    assert json.loads((config.result_dir / f"{request_id}.json").read_text())["status"] == "GREEN"
    assert daemon.poll_once() is None
    assert executed == ["box-b"]


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_disk_floor_capacity_keeps_request_queued_until_box_recovers(
    tmp_path, monkeypatch, fallback,
):
    config = _two_box_disk_config(tmp_path, fallback=fallback)
    request_id = "wait-for-disk-floor"
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.parent.mkdir(parents=True, exist_ok=True)
    request_path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
    }), encoding="utf-8")
    disk = {"box-a": 40.0, "box-b": 45.0}
    executed = []

    def remote_call(node, operation, **_kwargs):
        if operation == "health":
            return {
                "status": "healthy", "free_disk_gib": disk[node.box.name],
                "load": {
                    "hostname": node.box.expected_hostname,
                    "load1": 0.1, "cpu_busy_fraction": 0.1,
                },
                "tokens": {"free": 1},
            }
        if operation == "list":
            return []
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(ci.RemoteNode, "call", remote_call)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    def run_arm(spec, *, admission_deadline=None):
        executed.append(spec.box)
        return ci.ArmOutcome(spec.arm, "green", 0, receipt)

    waited = []

    def recover_disk(seconds):
        waited.append(seconds)
        assert request_path.is_file()
        assert executed == []
        disk["box-b"] = 70.0

    runner = RemoteRunner(
        config, executor=lambda *_args, **_kwargs: None, sleeper=recover_disk,
    )
    monkeypatch.setattr(runner, "run_arm", run_arm)
    daemon = ci.GateDaemon(config, runner=runner)

    result = daemon.poll_once()

    assert result is not None and result["status"] == "GREEN"
    assert waited
    assert executed == ["box-b"]
    assert not request_path.exists()
    assert json.loads((config.result_dir / f"{request_id}.json").read_text())["status"] == "GREEN"
    assert daemon.poll_once() is None
    assert executed == ["box-b"]


@pytest.mark.parametrize("lease_state", ["running", "admitted"])
def test_executing_lease_still_blocks_drain_with_abandoned_request(
    tmp_path, monkeypatch, lease_state,
):
    config = _config(tmp_path)
    _write_abandoned_request(config, "abandoned-no-ticket", box=None)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    status_path = config.state_dir / "daemon.status.json"
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    leases = [{"repo": config.repo, "state": lease_state, "lease_id": "active"}]
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: (list(leases), []))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    report = ci.in_flight_report(config)
    assert report["count"] == 1
    assert report["requests"] == []
    assert report["executing_leases"][0]["lease_id"] == "active"
    commands = []

    def runner(command, **_kwargs):
        commands.append(command)

    def release_lease(_seconds):
        assert commands == []
        leases.clear()

    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=runner, sleeper=release_lease,
    )

    assert len(commands) == 1


def test_unreachable_abandoned_ticket_refuses_or_records_operator_acceptance(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    request_path = _write_abandoned_request(
        config, "unreachable-abandoned", resident=True,
    )
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(
        json.dumps({"pid": 10, "status": "running"}), encoding="utf-8",
    )
    monkeypatch.setattr(
        ci, "_remote_lease_census",
        lambda _config: ([], [("box-a", "health probe timed out", True)]),
    )
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    commands = []
    runner = lambda command, **_kwargs: commands.append(command)

    with pytest.raises(
        ci.RemoteCIError,
        match=r"box-a.*unreachable-abandoned.*--abandon-unreachable",
    ):
        ci.drain_remote_ci(
            config, restart=True, timeout=120, runner=runner,
            sleeper=lambda _seconds: None,
        )
    assert commands == []
    assert not ci._drain_flag_path(config).exists()

    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=runner,
        sleeper=lambda _seconds: None, abandon_unreachable=True,
    )

    assert len(commands) == 1
    tombstone = json.loads(
        ci._request_abandon_path(config, request_path.stem).read_text(encoding="utf-8")
    )
    acceptance = tombstone["operator_risk_acceptance"]
    assert acceptance["who"]
    assert acceptance["when"]
    assert acceptance["boxes"] == ["box-a"]


def test_unreachable_non_abandoned_request_refuses_promptly_with_request_and_box(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    request_path = _write_unabandoned_resident_request(config, "unreachable-live")
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(
        json.dumps({"pid": 10, "status": "running"}), encoding="utf-8",
    )
    monkeypatch.setattr(
        ci, "_remote_lease_census",
        lambda _config: ([], [("box-a", "health probe timed out", True)]),
    )
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    commands = []

    with pytest.raises(
        ci.RemoteCIError,
        match=rf"box-a.*{request_path.stem}.*--abandon-unreachable",
    ):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=lambda command, **_kwargs: commands.append(command),
            sleeper=lambda _seconds: None,
        )

    assert commands == []
    assert not ci._request_abandon_path(config, request_path.stem).exists()


def test_abandon_unreachable_creates_tombstone_for_live_request(tmp_path, monkeypatch):
    config = _config(tmp_path)
    request_path = _write_unabandoned_resident_request(config, "unreachable-live")
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(
        json.dumps({"pid": 10, "status": "running"}), encoding="utf-8",
    )
    monkeypatch.setattr(
        ci, "_remote_lease_census",
        lambda _config: ([], [("box-a", "health probe timed out", True)]),
    )
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_verify_daemon_successor", lambda *_args, **_kwargs: None)
    commands = []

    ci.drain_remote_ci(
        config, restart=True, timeout=120, abandon_unreachable=True,
        runner=lambda command, **_kwargs: commands.append(command),
        sleeper=lambda _seconds: None,
    )

    assert len(commands) == 1
    tombstone = json.loads(
        ci._request_abandon_path(config, request_path.stem).read_text(encoding="utf-8")
    )
    assert tombstone["status"] == "ABANDONED"
    assert tombstone["operator_risk_acceptance"]["boxes"] == ["box-a"]
    assert ci._request_cancel_path(config, request_path.stem).is_file()


@pytest.mark.parametrize(
    ("request_attempt", "result_attempt", "matches"),
    [
        (None, "legacy-result-attempt", True),
        ("current-attempt", None, True),
        (None, None, True),
        ("current-attempt", "earlier-attempt", False),
    ],
)
def test_final_result_attempt_compatibility(
    tmp_path, request_attempt, result_attempt, matches,
):
    config = _config(tmp_path)
    path = tmp_path / "retry.json"
    request = {"request_id": "retry", "project_id": config.repo}
    result = {"request_id": "retry", "project_id": config.repo}
    if request_attempt is not None:
        request["attempt_id"] = request_attempt
    if result_attempt is not None:
        result["attempt_id"] = result_attempt

    assert ci._request_result_matches(config, path, request, result) is matches


def test_stale_attempt_result_does_not_finish_live_retry(tmp_path):
    config = _config(tmp_path)
    queued = ci.submit_request(_drain_test_request(tmp_path, "retry"), config)
    request = json.loads(queued.read_text(encoding="utf-8"))
    request["attempt_id"] = "current-attempt"
    ci._atomic_write_json(queued, request)
    result_path = config.result_dir / "retry.json"
    ci._atomic_write_json(result_path, {
        "schema": ci.RESULT_SCHEMA,
        "request_id": "retry",
        "project_id": config.repo,
        "attempt_id": "earlier-attempt",
        "status": "GREEN",
    })
    daemon = ci.GateDaemon(config, runner=SimpleNamespace(reap=lambda: []))
    processed = []

    def process(path):
        processed.append(path)
        return {
            "schema": ci.RESULT_SCHEMA,
            "request_id": path.stem,
            "project_id": config.repo,
            "status": "GREEN",
        }

    daemon._process_request_after_drain_check = process

    daemon.poll_once()

    assert processed == [queued]
    current_result = json.loads(result_path.read_text(encoding="utf-8"))
    assert current_result["attempt_id"] == "current-attempt"
    assert current_result["status"] == "GREEN"
    assert not queued.exists()


def test_stale_attempt_result_does_not_resolve_resident_retry(tmp_path):
    config = _config(tmp_path)
    request_path = _write_abandoned_request(
        config, "resident-retry", resident=True,
    )
    ci._atomic_write_json(config.result_dir / f"{request_path.stem}.json", {
        "schema": ci.RESULT_SCHEMA,
        "request_id": request_path.stem,
        "project_id": config.repo,
        "attempt_id": "earlier-attempt",
        "status": "GREEN",
        "candidate": {"lease": {"result": {"status": "completed"}}},
    })

    assert not ci._resident_checkpoint_resolved(config, request_path)


def test_drain_cli_accepts_abandon_unreachable(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    captured = {}

    def drain(_config, **kwargs):
        captured.update(kwargs)

    monkeypatch.setattr(ci, "drain_remote_ci", drain)
    assert ci.main([
        "--config", str(config.path), "drain", "--abandon-unreachable",
    ]) == 0
    assert captured["abandon_unreachable"] is True
    assert "drain complete" in capsys.readouterr().out


def test_drain_command_outputs_loaded_config_identity(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    identity = config.config_identity.__dict__
    (config.state_dir / "daemon.status.json").write_text(json.dumps({
        "status": "running", "config_identity": identity,
    }), encoding="utf-8")
    monkeypatch.setattr(ci, "drain_remote_ci", lambda *_args, **_kwargs: None)

    assert ci.main(["--config", str(config.path), "drain"]) == 0

    output = capsys.readouterr().out
    assert "drain complete" in output
    assert json.dumps(identity, sort_keys=True) in output


def test_in_flight_unknown_evidence_counts_as_busy(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: (_ for _ in ()).throw(OSError()))
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    assert ci.in_flight_report(config)["count"] == 1


def test_drain_in_flight_health_timeout_is_quiet_without_local_work(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type("R", (), {"nodes": {"box-down": Node()}})())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    report = ci.in_flight_report(config)
    assert not report["unknown"] and report["count"] == 0
    assert not report["blocking_boxes"]
    assert report["warnings"][0]["box"] == "box-down"
    assert "offline" in report["warnings"][0]["reason"]


def test_drain_in_flight_list_failure_after_health_blocks(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        box = config.boxes["box-down"]

        def call(self, operation, **_kwargs):
            if operation == "health":
                return {"load": {"hostname": "measured-node"}}
            raise ci.RemoteTransportTimeoutError("list timeout")

        def with_pinned_host(self, _address):
            return self

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type("R", (), {
        "nodes": {"box-down": Node()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    report = ci.in_flight_report(config)
    assert report["unknown"] and report["count"] == 1
    assert "treated as quiet" not in report["blocking_boxes"][0]["reason"]


@pytest.mark.parametrize("local_record, expected_count", [
    (None, 0),
    ({"request_id": "active", "box": "box-down"}, 1),
])
def test_drain_in_flight_failed_box_uses_local_request_records(
        tmp_path, monkeypatch, local_record, expected_count):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    if local_record:
        (config.queue_dir / "active.json").write_text(json.dumps(local_record))

    report = ci.in_flight_report(config)
    assert report["count"] == expected_count
    if expected_count == 0:
        assert not report["blocking_boxes"]
        assert report["warnings"][0]["box"] == "box-down"
        assert "no local lease, ticket, or request" in report["warnings"][0]["reason"]
    else:
        assert "local request record names box" in report["blocking_boxes"][0]["reason"]


def test_drain_in_flight_failed_box_blocks_when_local_records_are_unreadable(
        tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    (config.queue_dir / "broken.json").write_text("{")

    report = ci.in_flight_report(config)
    assert report["count"] == 2
    assert "local request records unreadable" in report["blocking_boxes"][0]["reason"]


def test_drain_in_flight_health_timeout_blocks_for_result_lease(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config.result_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    (config.result_dir / "live.json").write_text(json.dumps({
        "request_id": "lost-spool", "status": "SUBMITTED",
        "candidate": {"lease": {
            "box": "box-down", "state": "running",
        }},
    }))

    report = ci.in_flight_report(config)
    assert report["count"] == 1
    assert "local lease record names box" in report["blocking_boxes"][0]["reason"]


def test_drain_in_flight_health_timeout_ignores_finished_result_lease(
        tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config.result_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    (config.result_dir / "finished.json").write_text(json.dumps({
        "request_id": "finished", "status": "GREEN",
        "candidate": {"status": "green", "lease": {
            "box": "box-down", "state": "released",
        }},
    }))

    report = ci.in_flight_report(config)
    assert report["count"] == 0
    assert not report["blocking_boxes"]
    assert report["warnings"][0]["box"] == "box-down"


def test_drain_in_flight_health_timeout_blocks_on_non_object_result(
        tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config.result_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    (config.result_dir / "unknown.json").write_text("[]")

    report = ci.in_flight_report(config)
    assert report["count"] == 1
    assert "local lease record malformed" in report["blocking_boxes"][0]["reason"]


def test_drain_in_flight_health_timeout_blocks_for_non_utf8_request(
        tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config = replace(config, boxes={"box-down": config.boxes["box-a"]})

    class Node:
        def call(self, _operation):
            raise ci.RemoteTransportTimeoutError("offline")

    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type(
        "R", (), {"nodes": {"box-down": Node()}}
    )())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    (config.queue_dir / "broken.json").write_bytes(b"\xff")

    report = ci.in_flight_report(config)
    assert report["count"] == 2
    assert "local request records unreadable" in report["blocking_boxes"][0]["reason"]


def _prepare_drain_restart(config, monkeypatch):
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.result_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    monkeypatch.setattr(ci, "in_flight_report", lambda _config, **_kwargs: {"count": 0})
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_local_box_work", lambda *_args: (False, None))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    return status_path


def _stageable_config(tmp_path):
    config = _config(tmp_path)
    raw = json.loads(config.path.read_text())
    raw["local_env"] = {"TASK_ROUTE": None}
    raw["boxes"]["box-a"]["managed_run_directory"] = str(
        ROOT / "tests" / "fixtures" / "remote_ci" / "managed"
    )
    config.path.write_text(json.dumps(raw))
    return ci.load_config(config.path)


def _two_box_config(tmp_path):
    config = _config(tmp_path)
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-b"] = dict(raw["boxes"]["box-a"])
    raw["boxes"]["box-b"]["host"] = "other-worker.example.invalid"
    raw["boxes"]["box-b"]["expected_hostname"] = "other-node"
    raw["boxes"]["box-b"]["managed_run_directory"] = str(tmp_path / "fake-node-b")
    config.path.write_text(json.dumps(raw))
    return _load_fake_node_config(config.path)


def test_drain_swap_config_installs_staged_file_and_keeps_backup(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    status_path = _prepare_drain_restart(config, monkeypatch)
    staged = tmp_path / "staged.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    staged_identity = ci.load_config(staged).config_identity

    def run(_argv, **_kwargs):
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "next"}))
        status_path.write_text(json.dumps({
            "pid": 11, "status": "running",
            "config_identity": staged_identity.__dict__,
        }))

    ci.drain_remote_ci(config, restart=True, timeout=120, runner=run,
                       sleeper=lambda _seconds: None, swap_config=staged)
    assert json.loads(config.path.read_text())["boxes"]["box-a"]["host"] == "jump.example.invalid"
    assert list(tmp_path.glob("remote-ci.json.bak-*"))


def test_drain_swap_config_rejects_invalid_before_kickstart(tmp_path, monkeypatch):
    config = _config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    staged = tmp_path / "invalid.json"
    staged.write_text("{}")
    calls = []
    with pytest.raises(ci.ConfigError):
        ci.drain_remote_ci(config, restart=True, timeout=120,
                           runner=lambda *args, **kwargs: calls.append(args),
                           sleeper=lambda _seconds: None, swap_config=staged)
    assert not calls
    assert json.loads(config.path.read_text())["schema"] == ci.CONFIG_SCHEMA


@pytest.mark.parametrize("change", ["repo", "boxes"])
def test_drain_swap_config_rejects_repo_or_box_set_change_before_drain(
    tmp_path, monkeypatch, change,
):
    config = _stageable_config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    raw = json.loads(config.path.read_text())
    if change == "repo":
        raw["repo"] = "some-other-repo"
    else:
        raw["boxes"]["box-b"] = dict(raw["boxes"]["box-a"])
    staged = tmp_path / f"{change}.json"
    staged.write_text(json.dumps(raw))
    calls = []
    with pytest.raises(ci.RemoteCIError):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=lambda *args, **kwargs: calls.append(args),
            sleeper=lambda _seconds: None, swap_config=staged,
        )
    assert not calls
    assert not ci._drain_flag_path(config).exists()


def test_drain_swap_config_uses_staged_transport_for_census(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    staged = tmp_path / "staged-route.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    staged_identity = ci.load_config(staged).config_identity
    listed_hosts = []
    pinned_addresses = []

    class Node:
        def __init__(self, box, pinned_host=None):
            self.box = box
            self.host = box.host
            self.pinned_host = pinned_host

        def with_pinned_host(self, address):
            pinned_addresses.append(address)
            return Node(self.box, address)

        def call(self, operation, **_kwargs):
            if operation == "health":
                return {"status": "healthy", "load": {"hostname": "measured-node"},
                        "peer_address": "192.0.2.44"}
            listed_hosts.append((self.host, self.pinned_host))
            return []

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda selected: type("R", (), {
        "nodes": {name: Node(box) for name, box in selected.boxes.items()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())

    def runner(_argv, **_kwargs):
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "next"}))
        status_path.write_text(json.dumps({
            "pid": 11, "status": "running",
            "config_identity": staged_identity.__dict__,
        }))

    ci.drain_remote_ci(config, restart=True, timeout=120, runner=runner,
                       sleeper=lambda _seconds: None, swap_config=staged)
    assert set(listed_hosts) == {
        ("ci-worker.example.invalid", "192.0.2.44"),
        ("jump.example.invalid", "192.0.2.44"),
    }
    assert len(pinned_addresses) >= 2 and set(pinned_addresses) == {"192.0.2.44"}


def test_transport_swap_ignores_live_lease_on_unchanged_box(tmp_path, monkeypatch):
    config = _two_box_config(tmp_path)
    local_box_work = ci._local_box_work
    status_path = _prepare_drain_restart(config, monkeypatch)
    monkeypatch.setattr(ci, "_local_box_work", local_box_work)
    staged = tmp_path / "staged-route.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "new-worker.example.invalid"
    staged.write_text(json.dumps(raw))
    heartbeat_path = config.result_dir / "submitted-on-unchanged-box.json"
    heartbeat_path.write_text(json.dumps({
        "schema": ci.RESULT_SCHEMA,
        "request_id": "submitted-on-unchanged-box",
        "status": "SUBMITTED",
        "candidate": {
            "status": "submitted",
            "lease": {
                "box": "box-b", "state": "running", "heartbeat_at": time.time(),
            },
        },
        "remote_ticket_accepted": True,
    }), encoding="utf-8")
    assert ci._local_box_work(config, "box-a") == (False, None)
    assert ci._local_box_work(config, "box-b")[0]
    staged_identity = ci.load_config(staged).config_identity
    seen_configs = []

    def census(selected):
        seen_configs.append(set(selected.boxes))
        return ([{
            "box": "box-b", "repo": config.repo, "state": "running",
            "lease_id": "unchanged-box-lease",
        }], [])

    monkeypatch.setattr(ci, "_remote_lease_census", census)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)

    def runner(_argv, **_kwargs):
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "next"}))
        status_path.write_text(json.dumps({
            "pid": 11, "status": "running",
            "config_identity": staged_identity.__dict__,
        }))

    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=runner,
        sleeper=lambda _seconds: None, swap_config=staged,
    )

    assert seen_configs and set().union(*seen_configs) == {"box-a"}
    assert json.loads(config.path.read_text())["boxes"]["box-a"]["host"] == (
        "new-worker.example.invalid"
    )


@pytest.mark.parametrize("blocker", ["changed-box-lease", "unplaced-spool"])
def test_transport_swap_waits_for_changed_box_or_unplaced_work(
    tmp_path, monkeypatch, blocker,
):
    config = _stageable_config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    staged = tmp_path / "staged-route.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["env"] = {"TASK_ROUTE": "changed"}
    staged.write_text(json.dumps(raw))
    clock = [0.0]
    sleeps = []
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 1)

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    def census(selected):
        if blocker == "changed-box-lease":
            name = next(iter(selected.boxes))
            return ([{
                "box": name, "repo": config.repo, "state": "running",
                "lease_id": "changed-box-lease",
            }], [])
        return [], []

    monkeypatch.setattr(ci, "_remote_lease_census", census)
    if blocker == "unplaced-spool":
        (config.queue_dir / "queued.json").write_text(json.dumps({"request_id": "queued"}))
    runner_calls = []
    expected = (
        "changed-box-lease" if blocker == "changed-box-lease"
        else "unplaced spool request queued.json"
    )

    with pytest.raises(ci.RemoteCIError, match=expected):
        ci.drain_remote_ci(
            config, restart=True, timeout=3,
            runner=lambda *args, **kwargs: runner_calls.append(args),
            sleeper=sleep, swap_config=staged,
        )

    assert sleeps and clock[0] >= 3
    assert runner_calls == []
    assert not ci._drain_flag_path(config).exists()


def test_transport_swap_timeout_is_not_capped_at_six_hundred_seconds(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    staged = tmp_path / "staged-route.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["env"] = {"TASK_ROUTE": "changed"}
    staged.write_text(json.dumps(raw))
    clock = [0.0]
    sleeps = []
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 300)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda selected: ([{
        "box": "box-a", "repo": config.repo, "state": "running",
        "lease_id": "still-running",
    }], []))

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    with pytest.raises(ci.RemoteCIError) as raised:
        ci.drain_remote_ci(
            config, restart=True, timeout=601, sleeper=sleep, swap_config=staged,
        )

    assert clock[0] == 601
    assert sleeps == [300, 300, 1]
    assert "after 601s" in str(raised.value)
    assert "still-running" in str(raised.value)
    assert not ci._drain_flag_path(config).exists()


def test_drain_swap_config_still_rejects_non_transport_changes(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    staged = tmp_path / "staged-non-transport.json"
    raw = json.loads(config.path.read_text())
    raw["runner"]["timeout_seconds"] += 1
    staged.write_text(json.dumps(raw))

    with pytest.raises(ci.RemoteCIError, match="non-transport field runner"):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=lambda *_args, **_kwargs: pytest.fail("must reject before restart"),
            sleeper=lambda _seconds: None, swap_config=staged,
        )

    assert not ci._drain_flag_path(config).exists()


@pytest.mark.parametrize("pin_error", [None, ci.RemoteCIError("pin refused")],
                         ids=["missing-peer-address", "refused-pin"])
def test_in_flight_peer_address_pin_failure_keeps_census_unknown(
        tmp_path, monkeypatch, pin_error):
    config = _config(tmp_path)

    class Node:
        box = config.boxes["box-a"]

        def call(self, operation):
            if operation == "health":
                health = {"status": "healthy", "load": {"hostname": "measured-node"}}
                if pin_error is not None:
                    health["peer_address"] = "192.0.2.44"
                return health
            pytest.fail("lease list must not run without a verified pin")

        def with_pinned_host(self, address):
            if pin_error is None:
                raise ci.RemoteCIError("measured peer address is not an IP address")
            raise pin_error

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type("R", (), {
        "nodes": {"box-a": Node()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())
    leases, failed = ci._remote_lease_census(config)
    assert leases == []
    assert failed and failed[0][0] == "box-a"
    if pin_error is None:
        assert "measured peer address" in failed[0][1]
    else:
        assert "pin refused" in failed[0][1]


def test_pinned_census_transport_targets_measured_address_after_route_changes(tmp_path):
    calls = []
    destinations = []

    def executor(argv, _env, _timeout, **_kwargs):
        calls.append(argv)
        pin = next((arg.split("=", 1)[1] for arg in argv
                    if arg.startswith("-oHostName=")), None)
        destinations.append(pin or "203.0.113.99")
        return CommandResult(0, "", "")

    node = _mux_test_node(tmp_path, executor)
    node._ssh_effective_config = lambda pinned_host=None: (
        {"hostname": ("configured-route",), "hostkeyalias": ("configured-route",)}
        if pinned_host is None else
        {"hostname": (pinned_host,), "hostkeyalias": ("configured-route",)}
    )
    measured_address = "192.0.2.44"
    pinned = node.with_pinned_host(measured_address)
    node._run_transport_command("list", timeout=5, idempotent=True)
    pinned._run_transport_command("list", timeout=5, idempotent=True)

    # The unpinned route can now resolve to another host. Pinned SSH forces the
    # connection to the health-measured address while retaining its key alias.
    assert destinations == ["203.0.113.99", measured_address]
    assert f"-oHostName={measured_address}" in calls[1]
    assert "-oHostKeyAlias=configured-route" in calls[1]


def test_scoped_ipv6_pin_escapes_hostname_but_preserves_host_key_alias(tmp_path):
    calls = []

    def executor(argv, _env, _timeout, **_kwargs):
        calls.append(argv)
        return CommandResult(0, "", "")

    config = _config(tmp_path)
    alias = "fe80::1%en0"
    box = replace(config.boxes["box-a"], remote_exec=(
        "ssh", f"-oHostKeyAlias={alias}", "{host}", "{script}",
    ))
    node = ci.RemoteNode(
        box, config.admission, executor, poll_seconds=config.poll_seconds,
        result_tail_bytes=config.result_tail_kib * 1024,
        control_dir=tmp_path / "ssh-control", helper_source=b"test helper",
    )
    measured_address = "fe80::1ca5:9b72:31d:fe13%en0"

    pinned = node.with_pinned_host(measured_address)
    pinned._run_transport_command("health", timeout=5, idempotent=True)

    assert f"-oHostName={measured_address.replace('%', '%%')}" in calls[0]
    assert f"-oHostKeyAlias={alias}" in calls[0]
    assert f"-oHostKeyAlias={alias.replace('%', '%%')}" not in calls[0]
    effective = node._ssh_effective_config(pinned_host=measured_address)
    assert effective["hostname"] == (measured_address,)
    assert effective["hostkeyalias"] == (alias,)


def test_drain_staged_route_hostname_mismatch_with_empty_list_blocks(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    staged = tmp_path / "staged-route.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    operations = []

    class Node:
        box = config.boxes["box-a"]

        def call(self, operation):
            operations.append(operation)
            if operation == "health":
                return {"status": "healthy", "load": {"hostname": "wrong-machine"}}
            return []

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda selected: type("R", (), {
        "nodes": {"box-a": Node()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    with pytest.raises(ci.RemoteCIError, match="box-a.*hostname mismatch"):
        ci.drain_remote_ci(config, timeout=0.5, sleeper=lambda _seconds: None,
                           swap_config=staged)
    assert operations and set(operations) == {"health"}


def test_in_flight_missing_health_hostname_keeps_census_unknown(tmp_path, monkeypatch):
    config = _config(tmp_path)
    calls = []

    class Node:
        box = config.boxes["box-a"]

        def call(self, operation):
            calls.append(operation)
            if operation == "health":
                return {"status": "healthy", "load": {}}
            return []

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type("R", (), {
        "nodes": {"box-a": Node()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    report = ci.in_flight_report(config)
    assert report["unknown"] and report["count"] == 1
    assert report["blocking_boxes"][0]["box"] == "box-a"
    assert "omitted measured hostname" in report["blocking_boxes"][0]["reason"]
    assert calls == ["health"]


@pytest.mark.parametrize("lease_rows", [[], [{
    "repo": "sample-repo", "state": "running", "lease_id": "active",
}]])
def test_drain_census_lists_headless_box_by_verified_identity(
        tmp_path, monkeypatch, lease_rows):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    lease_rows = [dict(row, repo=config.repo) for row in lease_rows]
    calls = []

    class Node:
        box = config.boxes["box-a"]

        def __init__(self, pinned_host=None):
            self.pinned_host = pinned_host

        def call(self, operation, **kwargs):
            calls.append((operation, self.pinned_host, kwargs))
            if operation == "health":
                return {
                    "status": "healthy", "gui_session_exists": None,
                    "load": {"hostname": "measured-node"},
                    "peer_address": "192.0.2.44",
                }
            return lease_rows

        def with_pinned_host(self, address):
            assert address == "192.0.2.44"
            return Node(address)

    normalize_hostname = ci.RemoteRunner._normalize_hostname
    monkeypatch.setattr(ci, "RemoteRunner", lambda _config: type("R", (), {
        "nodes": {"box-a": Node()},
        "_normalize_hostname": staticmethod(normalize_hostname),
    })())
    leases, failed = ci._remote_lease_census(config)
    assert leases == [dict(row, box="box-a") for row in lease_rows]
    assert failed == []
    assert calls == [
        ("health", None, {}),
        ("list", "192.0.2.44", {
            "repo": config.repo, "active_only": True,
        }),
    ]

    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    report = ci.in_flight_report(config)
    assert report["count"] == len(lease_rows)
    assert report["unknown"] is False
    if not lease_rows:
        monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                            lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
        ci.drain_remote_ci(config, timeout=1, sleeper=lambda _seconds: None)


def test_health_without_gui_still_reports_node_identity(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(node.socket, "gethostname", lambda: "measured-node")
    monkeypatch.setattr(node, "ssh_peer_address", lambda: "192.0.2.44")
    monkeypatch.setattr(node.shutil, "disk_usage", lambda _path: SimpleNamespace(
        free=70 * 1024 ** 3,
    ))
    monkeypatch.setattr(node.builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
                        str(tmp_path / "authority.json"), raising=False)
    monkeypatch.setattr(node, "sample", lambda *_args: {
        "hostname": "measured-node", "load1": 0.0, "load_average": [0.0, 0.0, 0.0],
        "cpu_busy_fraction": 0.0, "p_cores": 8, "token_pool_size": 1,
        "self_cap": 1, "tools": {"python": True, "node": True, "git": True},
    })
    response = node._dispatch({
        "operation": "health", "managed_root": str(tmp_path / "managed"),
        "p_cores": 1, "token_pool_size": 1, "python_interpreter": sys.executable,
    })
    assert response == {
        "status": "healthy",
        "gui_session_exists": None,
        "last_gc": None,
        "load": {
            "hostname": "measured-node", "load1": 0.0,
            "load_average": [0.0, 0.0, 0.0], "cpu_busy_fraction": 0.0,
            "p_cores": 8, "token_pool_size": 1, "self_cap": 1,
            "tools": {"python": True, "node": True, "git": True},
            "load_within_p_cores": True,
        },
        "peer_address": "192.0.2.44",
        "free_disk_gib": 70.0,
        "tokens": {"total": 1, "free": 1, "in_use": 0},
        "missing_required_paths": [],
        "admission_busy": False,
    }


def test_drain_swap_config_reconciles_timed_out_kickstart_and_restores_identity(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    status_path = _prepare_drain_restart(config, monkeypatch)
    monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)
    original = config.path.read_bytes()
    original_identity = config.config_identity
    staged = tmp_path / "staged.json"
    raw = json.loads(original)
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    staged_identity = ci.load_config(staged).config_identity
    calls = []

    def runner(*_args, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "possibly-restarted"}))
            status_path.write_text(json.dumps({
                "pid": 11, "status": "running",
                "config_identity": staged_identity.__dict__,
            }))
            raise subprocess.TimeoutExpired("launchctl kickstart", timeout=1)
        config.pid_file.write_text(json.dumps({"pid": 12, "start_token": "restored"}))
        status_path.write_text(json.dumps({
            "pid": 12, "status": "running",
            "config_identity": original_identity.__dict__,
        }))

    with pytest.raises(ci.RemoteCIError, match="latest blocking boxes"):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=runner,
            sleeper=lambda _seconds: None, swap_config=staged,
        )
    assert len(calls) == 2
    assert config.path.read_bytes() == original
    assert ci._read_config_identity(config.path) == original_identity
    queued = ci.submit_request(_drain_test_request(tmp_path), config)
    assert ci.GateDaemon(config)._new_admission_refusal(queued) is None


def test_sigterm_during_swapped_kickstart_restores_config_and_releases_flag(
    tmp_path, monkeypatch,
):
    config = _stageable_config(tmp_path)
    _prepare_drain_restart(config, monkeypatch)
    original = config.path.read_bytes()
    staged = tmp_path / "staged.json"
    raw = json.loads(original)
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    sleeps = []

    def runner(_argv, **_kwargs):
        assert json.loads(config.path.read_text())["boxes"]["box-a"]["host"] == "jump.example.invalid"
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

    with pytest.raises(SystemExit) as raised:
        ci.drain_remote_ci(
            config, restart=True, timeout=120, runner=runner,
            sleeper=sleeps.append, swap_config=staged,
        )
    assert raised.value.code == 128 + signal.SIGTERM
    assert config.path.read_bytes() == original
    assert not list(tmp_path.glob("remote-ci.json.bak-*"))
    assert not ci._drain_flag_path(config).exists()
    assert sleeps == [ci.DRAIN_CHECK_INTERVAL_SECONDS]


def test_drain_swap_config_restarts_restored_config_after_successor_verification_fails(
    tmp_path, monkeypatch,
):
    config = _stageable_config(tmp_path)
    status_path = _prepare_drain_restart(config, monkeypatch)
    monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)
    staged = tmp_path / "staged.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    staged_identity = ci.load_config(staged).config_identity
    calls = []

    def run(argv, **_kwargs):
        calls.append(argv)
        pid = 11 if len(calls) == 1 else 12
        config.pid_file.write_text(json.dumps({"pid": pid, "start_token": f"token-{pid}"}))
        identity = staged_identity if len(calls) == 1 else config.config_identity
        status_path.write_text(json.dumps({
            "pid": pid, "status": "running", "config_identity": identity.__dict__,
        }))

    verify = ci._verify_daemon_successor
    verify_calls = []

    def fail_initial_verification(*args, **kwargs):
        verify_calls.append(1)
        if len(verify_calls) == 1:
            raise ci.RemoteCIError("new daemon did not remain live and running")
        return verify(*args, **kwargs)

    monkeypatch.setattr(ci, "_verify_daemon_successor", fail_initial_verification)
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    with pytest.raises(ci.RemoteCIError, match="did not remain live"):
        ci.drain_remote_ci(config, restart=True, timeout=10, runner=run,
                           sleeper=lambda _seconds: None, swap_config=staged)
    assert len(calls) == 2
    assert len(verify_calls) == 2
    assert json.loads(config.path.read_text())["boxes"]["box-a"]["host"] != "jump.example.invalid"
    assert config.config_identity == ci._read_config_identity(config.path)
    assert json.loads(config.pid_file.read_text())["pid"] == 12


def test_drain_swap_config_restarts_when_restored_status_pid_is_dead(tmp_path, monkeypatch):
    config = _stageable_config(tmp_path)
    status_path = _prepare_drain_restart(config, monkeypatch)
    monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)
    original_identity = config.config_identity.__dict__
    status_path.write_text(json.dumps({
        "pid": 10, "start_token": "dead-old-process", "status": "running",
        "config_identity": original_identity,
    }))
    staged = tmp_path / "staged.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    commands = []

    def runner(argv, **_kwargs):
        commands.append(argv)
        if len(commands) == 2:
            config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "restored-live"}))
            status_path.write_text(json.dumps({
                "pid": 11, "start_token": "restored-live", "status": "running",
                "config_identity": original_identity,
            }))

    def process_matches(pid, token):
        return ((pid, token) == (11, "restored-live")
                or (pid == os.getpid() and token == "drainer"))

    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", process_matches)
    verify = ci._verify_daemon_successor
    verify_calls = []

    def fail_staged_then_verify_restored(*args, **kwargs):
        verify_calls.append(kwargs.get("expected_config_identity"))
        if len(verify_calls) == 1:
            raise ci.RemoteCIError("staged successor verification failed")
        return verify(*args, **kwargs)

    monkeypatch.setattr(ci, "_verify_daemon_successor", fail_staged_then_verify_restored)
    with pytest.raises(ci.RemoteCIError, match="staged successor verification failed"):
        ci.drain_remote_ci(
            config, restart=True, timeout=10, runner=runner,
            sleeper=lambda _seconds: None, swap_config=staged,
        )
    assert len(commands) == 2
    assert verify_calls[0] != config.config_identity
    assert verify_calls[1] == config.config_identity


def test_drain_swap_config_keeps_flag_until_timeout_if_rollback_restart_fails(
    tmp_path, monkeypatch,
):
    config = _stageable_config(tmp_path)
    status_path = _prepare_drain_restart(config, monkeypatch)
    monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS", 1)
    monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 0.25)
    staged = tmp_path / "staged.json"
    raw = json.loads(config.path.read_text())
    raw["boxes"]["box-a"]["host"] = "jump.example.invalid"
    staged.write_text(json.dumps(raw))
    staged_identity = ci.load_config(staged).config_identity
    clock = [0.0]
    flag_path = ci._drain_flag_path(config)
    observed_during_rollback_failure = []

    def sleeper(seconds):
        clock[0] += seconds
        observed_during_rollback_failure.append(flag_path.exists())

    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    calls = []

    def run(_argv, **_kwargs):
        calls.append(1)
        if len(calls) == 1:
            config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "next"}))
            status_path.write_text(json.dumps({
                "pid": 11, "status": "running",
                "config_identity": staged_identity.__dict__,
            }))
        else:
            raise subprocess.CalledProcessError(1, "launchctl")

    verify = ci._verify_daemon_successor
    verify_calls = []

    def fail_initial_verification(*args, **kwargs):
        verify_calls.append(1)
        if len(verify_calls) == 1:
            raise ci.RemoteCIError("new daemon did not remain live and running")
        return verify(*args, **kwargs)

    monkeypatch.setattr(ci, "_verify_daemon_successor", fail_initial_verification)
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    with pytest.raises(ci.RemoteCIError, match="rollback reconciliation failed"):
        ci.drain_remote_ci(config, restart=True, timeout=4, runner=run,
                           sleeper=sleeper, swap_config=staged)
    assert len(calls) == 2
    assert len(verify_calls) == 1
    assert clock[0] >= 4
    assert observed_during_rollback_failure
    assert all(observed_during_rollback_failure)


def test_drain_restarts_only_after_two_zero_checks_and_clears_flag(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    checks = iter([1, 0, 0, 0])
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": next(checks)})
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    commands = []
    sleeps = []

    def fake_runner(command, **kwargs):
        commands.append(command)
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "successor"}))
        status_path.write_text(json.dumps({"pid": 11, "status": "running"}))

    ci.drain_remote_ci(config, restart=True, timeout=120, runner=fake_runner,
                       sleeper=sleeps.append)
    assert len(commands) == 1
    assert commands[0][:3] == ["launchctl", "kickstart", "-k"]
    assert ci.DRAIN_SUCCESSOR_STABILITY_SECONDS in sleeps
    assert not ci._drain_flag_path(config).exists()


def test_drain_timeout_and_restart_exception_clear_flag(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 1})
    with pytest.raises(ci.RemoteCIError, match="timed out"):
        ci.drain_remote_ci(config, timeout=0.001, sleeper=lambda _seconds: None)
    assert not ci._drain_flag_path(config).exists()


def test_drain_timeout_reports_latest_blocking_box(tmp_path, monkeypatch):
    config = _config(tmp_path)
    clock = [0.0]
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)

    def report(_config):
        clock[0] = 2.0
        return {
            "count": 1,
            "blocking_boxes": [{"box": "box-down", "reason": "lease listing timed out"}],
        }

    monkeypatch.setattr(ci, "in_flight_report", report)
    with pytest.raises(ci.RemoteCIError, match="box-down.*lease listing timed out"):
        ci.drain_remote_ci(config, timeout=1, sleeper=lambda _seconds: None)
    assert not ci._drain_flag_path(config).exists()


def test_drain_wait_uses_timeout_and_reports_blockers(tmp_path, monkeypatch):
    config = _config(tmp_path)
    clock = [0.0]
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 1)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {
        "count": 1, "requests": ["busy.json"], "executing_leases": [],
        "clients": [], "unknown": False,
        "blocking_boxes": [{"box": "box-down", "reason": "lease listing failed"}],
    })

    def sleep(seconds):
        clock[0] += seconds

    with pytest.raises(ci.RemoteCIError, match="drain timed out after 3s.*box-down.*lease listing failed"):
        ci.drain_remote_ci(config, timeout=3, sleeper=sleep)
    assert clock[0] == 3
    assert not ci._drain_flag_path(config).exists()


def test_drain_sigterm_releases_flag(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {
        "count": 1, "blocking_boxes": [],
    })
    with pytest.raises(SystemExit) as raised:
        ci.drain_remote_ci(
            config, timeout=20,
            sleeper=lambda _seconds: signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None),
        )
    assert raised.value.code == 128 + signal.SIGTERM
    assert not ci._drain_flag_path(config).exists()


def test_drain_report_exception_releases_flag(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report",
                        lambda _config: (_ for _ in ()).throw(RuntimeError("census exploded")))
    with pytest.raises(RuntimeError, match="census exploded"):
        ci.drain_remote_ci(config, timeout=20, sleeper=lambda _seconds: None)
    assert not ci._drain_flag_path(config).exists()


def test_drain_reports_live_client_holds_and_in_flight_reason(tmp_path, monkeypatch, capsys):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    (config.queue_dir / ".hold-live").write_text(json.dumps({
        "pid": 123, "start_token": "client",
    }))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    reports = iter([
        {"count": 1, "blocking_boxes": [{"box": "box-down", "reason": "offline"}]},
        {"count": 0, "blocking_boxes": []},
        {"count": 0, "blocking_boxes": []},
    ])
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: next(reports))
    ci.drain_remote_ci(config, timeout=20, sleeper=lambda _seconds: None)
    output = capsys.readouterr().err
    assert "holding 1 submitter(s)" in output
    assert "box-down" in output and "offline" in output


def test_drain_reserves_successor_verification_before_kickstart(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 0})
    commands = []
    with pytest.raises(ci.RemoteCIError, match="reserve kickstart and successor verification"):
        ci.drain_remote_ci(
            config, restart=True,
            timeout=ci.DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS / 2,
            runner=lambda command, **_kwargs: commands.append(command),
            sleeper=lambda _seconds: None,
        )
    assert not commands
    assert not ci._drain_flag_path(config).exists()


def test_drain_lock_wait_uses_timeout_and_skips_kickstart(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 0})
    lock = ci._drain_file_lock(config, exclusive=True, deadline=time.monotonic() + 1)
    lock.__enter__()
    commands = []
    try:
        started = time.monotonic()
        with pytest.raises(ci.RemoteCIError, match="timed out waiting for drain lock"):
            ci.drain_remote_ci(
                config, restart=True, timeout=0.03,
                runner=lambda command, **_kwargs: commands.append(command),
                sleeper=lambda _seconds: None,
            )
        assert time.monotonic() - started < 0.5
        assert not commands
    finally:
        lock.__exit__(None, None, None)
    assert not ci._drain_flag_path(config).exists()


def test_timed_out_kickstart_releases_restart_lock(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    (config.state_dir / "daemon.status.json").write_text(
        json.dumps({"pid": 10, "status": "running"}),
    )
    monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 0.02)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 0})

    def hanging_runner(_command, *, timeout, **_kwargs):
        time.sleep(timeout)
        raise subprocess.TimeoutExpired("launchctl kickstart", timeout)

    with pytest.raises(subprocess.TimeoutExpired):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=hanging_runner, sleeper=lambda _seconds: None,
        )
    assert not ci._drain_flag_path(config).exists()
    with ci._drain_file_lock(
        config, exclusive=False, deadline=time.monotonic() + 0.1,
    ):
        pass

    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 0})
    with pytest.raises(RuntimeError, match="launchctl failed"):
        ci.drain_remote_ci(
            config, restart=True, timeout=120,
            runner=lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("launchctl failed")),
            sleeper=lambda _seconds: None,
        )
    assert not ci._drain_flag_path(config).exists()


def test_concurrent_live_drain_is_refused(tmp_path, monkeypatch):
    config = _config(tmp_path)
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({"set_at": ci._utc_now(), "heartbeat_at": ci._utc_now(),
                                "set_by_pid": 42, "start_token": "live", "nonce": "live"}))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    with pytest.raises(ci.RemoteCIError, match="another live drainer"):
        ci.drain_remote_ci(config)


def test_publication_finishes_before_drain_barrier_and_is_counted(tmp_path, monkeypatch):
    config = _config(tmp_path)
    source = _drain_test_request(tmp_path)
    destination = config.queue_dir / "drain-request.json"
    paused = threading.Event()
    resume = threading.Event()
    published = []
    reports = []
    drain_errors = []
    original_replace = ci.os.replace

    def pause_before_publish(source_path, destination_path):
        if Path(destination_path) == destination:
            paused.set()
            assert resume.wait(5)
        return original_replace(source_path, destination_path)

    monkeypatch.setattr(ci.os, "replace", pause_before_publish)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    exclusive_attempted = threading.Event()
    original_flock = ci.fcntl.flock

    def observe_exclusive_lock(descriptor, operation):
        if operation & ci.fcntl.LOCK_EX:
            exclusive_attempted.set()
        return original_flock(descriptor, operation)

    monkeypatch.setattr(ci.fcntl, "flock", observe_exclusive_lock)

    def count_report(_config):
        count = int(destination.exists())
        reports.append(count)
        return {"count": count, "requests": [destination.name] if count else []}

    monkeypatch.setattr(ci, "in_flight_report", count_report)

    def publish():
        try:
            published.append(ci.submit_request(source, config))
        except Exception as exc:  # surfaced in the test thread below
            drain_errors.append(exc)

    def drain():
        try:
            def stop_after_census(_seconds):
                raise ci.RemoteCIError("stop after checking the published request")

            ci.drain_remote_ci(config, timeout=5, sleeper=stop_after_census)
        except ci.RemoteCIError as exc:
            drain_errors.append(exc)

    publisher = threading.Thread(target=publish)
    publisher.start()
    assert paused.wait(5)
    drainer = threading.Thread(target=drain)
    drainer.start()
    assert exclusive_attempted.wait(5)
    resume.set()
    publisher.join(5)
    drainer.join(5)
    assert not publisher.is_alive() and not drainer.is_alive()
    assert published == [destination]
    assert destination.is_file()
    assert reports == [1]
    assert any("stop after checking" in str(error) for error in drain_errors)
    assert not ci._drain_flag_path(config).exists()


def test_held_client_does_not_prevent_zero_in_flight(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    (config.queue_dir / ".drain.lock").write_text("")
    (config.queue_dir / ".request.partial.tmp").write_text("{}")
    (config.queue_dir / "notes.txt").write_text("not a daemon request")
    (config.queue_dir / f".hold-{os.getpid()}-held").write_text(json.dumps({
        "pid": os.getpid(), "start_token": "client",
    }))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: [
        "/usr/bin/python3", "/project/bin/goalflight-remote-run",
    ])
    monkeypatch.setattr(ci, "_process_cwd", lambda _pid: tmp_path)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout=f"{os.getpid()} S python3\n", stderr="",
    ))
    report = ci.in_flight_report(config)
    assert report["count"] == 0
    assert report["clients"] == []


def test_drain_restart_completes_while_real_clients_wait_for_config_reload(
    tmp_path, monkeypatch,
):
    raw = _raw_config(tmp_path)
    raw["repo"] = ci._git_repository_id(ROOT)
    assert raw["repo"]
    raw["admission"]["queue_wait_seconds"] = 30
    raw["boxes"]["box-a"]["managed_run_directory"] = str(
        ROOT / "tests" / "fixtures" / "remote_ci" / "managed"
    )
    config_path = tmp_path / "remote-ci.json"
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(config_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)

    fake_daemons = []
    clients = []

    def start_fake_daemon():
        process = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            cwd=ROOT,
        )
        fake_daemons.append(process)
        return process

    old_daemon = start_fake_daemon()
    old_identity = ci.goalflight_compat.process_start_identity(old_daemon.pid)
    assert old_identity and old_identity.get("start_token")
    ci._atomic_write_json(config.pid_file, {
        "pid": old_daemon.pid, "start_token": old_identity["start_token"],
    })
    status_path = config.state_dir / "daemon.status.json"
    ci._atomic_write_json(status_path, {
        "pid": old_daemon.pid,
        "start_token": old_identity["start_token"],
        "status": "running",
        "config_identity": config.config_identity.__dict__,
    })

    staged = tmp_path / "staged.json"
    changed = json.loads(config.path.read_text(encoding="utf-8"))
    changed["boxes"]["box-a"]["host"] = "new-ci-worker.example.invalid"
    staged.write_text(json.dumps(changed), encoding="utf-8")
    os.replace(staged, config.path)
    new_config = _load_fake_node_config(config.path)

    command = [
        "python3", "-m", "pytest", "-q", "tests/python/test_remote_ci.py",
    ]
    for _ in range(2):
        clients.append(subprocess.Popen(
            [
                str(ROOT / "bin" / "goalflight-remote-run"),
                "--config", str(config.path),
                "--cmd-id", "goalflight-remote-ci",
                "--", *command,
            ],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        ))

    try:
        waiting = set()
        wait_deadline = time.monotonic() + 30
        while len(waiting) < len(clients) and time.monotonic() < wait_deadline:
            for index, client in enumerate(clients):
                if index in waiting:
                    continue
                if client.poll() is not None:
                    pytest.fail(
                        "remote-run client exited before waiting for config reload: "
                        f"pid={client.pid} status={client.returncode}"
                    )
                readable, _, _ = select.select([client.stderr], [], [], 0)
                if readable:
                    line = client.stderr.readline()
                    if "waiting for daemon config reload" in line:
                        waiting.add(index)
            if len(waiting) < len(clients):
                time.sleep(0.01)
        assert waiting == set(range(len(clients)))
        held_before_restart = list(ci._drain_hold_dir(config).glob(".hold-*"))

        monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
        monkeypatch.setattr(ci, "_local_box_work", lambda *_args: (False, None))
        monkeypatch.setattr(ci, "DRAIN_CHECK_INTERVAL_SECONDS", 0.1)
        monkeypatch.setattr(ci, "DRAIN_KICKSTART_TIMEOUT_SECONDS", 0.25)
        monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS", 1)
        monkeypatch.setattr(ci, "DRAIN_SUCCESSOR_STABILITY_SECONDS", 0.001)

        def restart(_command, **_kwargs):
            old_daemon.terminate()
            old_daemon.wait(timeout=5)
            successor = start_fake_daemon()
            successor_identity = ci.goalflight_compat.process_start_identity(successor.pid)
            assert successor_identity and successor_identity.get("start_token")
            ci._atomic_write_json(config.pid_file, {
                "pid": successor.pid,
                "start_token": successor_identity["start_token"],
            })
            ci._atomic_write_json(status_path, {
                "pid": successor.pid,
                "start_token": successor_identity["start_token"],
                "status": "running",
                "config_identity": new_config.config_identity.__dict__,
            })

        ci.drain_remote_ci(config, restart=True, timeout=5, runner=restart)

        status = json.loads(status_path.read_text(encoding="utf-8"))
        assert status["pid"] != old_daemon.pid
        assert status["config_identity"] == new_config.config_identity.__dict__
        assert len(held_before_restart) == len(clients)

        request_paths = []
        request_deadline = time.monotonic() + 10
        while len(request_paths) < len(clients) and time.monotonic() < request_deadline:
            request_paths = sorted(
                path for path in config.queue_dir.glob("*.json")
                if not path.name.startswith(".")
            )
            if len(request_paths) < len(clients):
                time.sleep(0.01)
        assert len(request_paths) == len(clients)
        requests = [json.loads(path.read_text(encoding="utf-8")) for path in request_paths]
        assert all(request["project_id"] == new_config.repo for request in requests)
        assert all(request["box_set"] == sorted(new_config.boxes) for request in requests)
        assert all(request["command"] == command for request in requests)
    finally:
        for client in clients:
            if client.poll() is None:
                client.terminate()
            try:
                client.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                client.kill()
                client.communicate(timeout=5)
        for process in fake_daemons:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def test_dead_waiter_hold_does_not_block_or_confuse_in_flight_census(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    waiter = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=ROOT,
    )
    try:
        identity = ci.goalflight_compat.process_start_identity(waiter.pid)
        assert identity and identity.get("start_token")
        waiter.terminate()
        waiter.wait(timeout=5)
        marker = ci._drain_hold_dir(config) / f".hold-{waiter.pid}-dead-waiter"
        ci._atomic_write_json(marker, {
            "pid": waiter.pid, "start_token": identity["start_token"],
        })

        monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
        monkeypatch.setattr(ci, "_local_box_work", lambda *_args: (False, None))
        held, unknown = ci._held_client_pids(config)
        report = ci.in_flight_report(config)

        assert held == set()
        assert unknown is False
        assert report["count"] == 0
        assert report["clients"] == []
    finally:
        if waiter.poll() is None:
            waiter.kill()
            waiter.wait(timeout=5)
        if "marker" in locals():
            marker.unlink(missing_ok=True)


def test_final_census_after_suspend_blocks_restart_until_idle(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    destination = config.queue_dir / "resumed-submit.json"
    counts = []
    commands = []

    def report(_config):
        if len(counts) == 1:
            # Simulate a submitter waking after the second zero check, as if
            # the laptop resumed before the drainer reached its restart fence.
            destination.write_text("{}", encoding="utf-8")
        count = int(destination.exists()) if len(counts) >= 2 else 0
        counts.append(count)
        return {"count": count}

    def sleeper(_seconds):
        destination.unlink(missing_ok=True)

    def fake_runner(command, **_kwargs):
        commands.append(command)
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "successor"}))
        status_path.write_text(json.dumps({"pid": 11, "status": "running"}))

    monkeypatch.setattr(ci, "in_flight_report", report)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    ci.drain_remote_ci(config, restart=True, timeout=120, runner=fake_runner, sleeper=sleeper)
    assert counts[:3] == [0, 0, 1]
    assert counts[-1] == 0
    assert len(commands) == 1
    assert not ci._drain_flag_path(config).exists()


def test_queued_submitters_are_excluded_during_locked_final_census(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "client"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    report_calls = 0
    clients = []
    staged_sources = []
    commands = []

    def report(_config):
        nonlocal report_calls
        report_calls += 1
        if report_calls == 3:
            for index in range(4):
                payload = {"request_id": f"stream-{index}"}
                thread = threading.Thread(
                    target=lambda value=payload: staged_sources.append(
                        ci._create_client_request_source(value, config)
                    ),
                )
                clients.append(thread)
                thread.start()
            deadline = time.monotonic() + 2
            while len(list(config.queue_dir.glob(".hold-*"))) < len(clients):
                if time.monotonic() >= deadline:
                    raise AssertionError("submitter hold records were not published")
                time.sleep(0.005)
            held, unknown = ci._held_client_pids(config)
            assert not unknown
            return {"count": int(os.getpid() not in held)}
        return {"count": 0}

    def fake_runner(command, **_kwargs):
        commands.append(command)
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "successor"}))
        status_path.write_text(json.dumps({"pid": 11, "status": "running"}))

    monkeypatch.setattr(ci, "in_flight_report", report)
    ci.drain_remote_ci(
        config, restart=True, timeout=120, runner=fake_runner,
        sleeper=lambda _seconds: None,
    )
    for thread in clients:
        thread.join(2)
        assert not thread.is_alive()
    assert len(staged_sources) == 4
    for source in staged_sources:
        source.unlink()
    assert len(commands) == 1
    assert not list(config.queue_dir.glob(".hold-*"))


def test_unreadable_lease_and_unreadable_argv_count_as_busy(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    real_client_census = ci._remote_run_clients
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([
        {"repo": config.repo, "state": "UNREADABLE"},
    ], []))
    assert ci.in_flight_report(config)["count"] == 1
    monkeypatch.setattr(ci, "_remote_run_clients", real_client_census)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout=f"{os.getpid()} S python3\n", stderr="",
    ))
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: None)
    assert ci.in_flight_report(config)["count"] == 1


def test_zombie_python_does_not_hide_live_remote_run_client(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout="456 Z+ (Python)\n789 S python3\n", stderr="",
    ))
    monkeypatch.setattr(
        ci.goalflight_compat, "process_argv",
        lambda pid: ["/usr/bin/python3", "/project/bin/goalflight-remote-run"]
        if pid == 789 else None,
    )
    monkeypatch.setattr(ci, "_process_cwd", lambda _pid: tmp_path)
    monkeypatch.setattr(ci, "_client_config_matches", lambda *_args: True)

    clients, unknown = ci._remote_run_clients(config)

    assert clients == [789]
    assert unknown is False


def test_empty_stat_with_multiword_comm_is_unknown(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout="456  (Python worker)\n", stderr="",
    ))
    monkeypatch.setattr(
        ci.goalflight_compat, "process_argv",
        lambda _pid: pytest.fail("ambiguous process row must fail closed before argv probing"),
    )

    clients, unknown = ci._remote_run_clients(config)

    assert clients == []
    assert unknown is True


def test_unreadable_argv_for_exited_process_is_ignored(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout="456 S (Python)\n", stderr="",
    ))
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: None)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity", lambda _pid: None)
    monkeypatch.setattr(ci.goalflight_compat, "pid_alive", lambda _pid: False)

    report = ci.in_flight_report(config)
    assert report["unknown"] is False
    assert report["clients"] == []
    assert report["count"] == 0


def test_unreadable_argv_for_reused_pid_is_ignored(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout="456 S (Python)\n", stderr="",
    ))
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: None)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity", lambda _pid: {
        "pid": 456, "start_token": "original",
    })
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_args: False)

    report = ci.in_flight_report(config)
    assert report["unknown"] is False
    assert report["clients"] == []
    assert report["count"] == 0


@pytest.mark.parametrize("comm", [
    "(Python)",
    "/opt/homebrew/Cellar/python@3.14/3.14.5/Frameworks/Python.framework/Versions/3.14/Resources/Python.app/Contents/MacOS/Python",
])
def test_unreadable_argv_for_same_python_process_stays_unknown(tmp_path, monkeypatch, comm):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci, "_held_client_pids", lambda _config: (set(), False))
    monkeypatch.setattr(ci.subprocess, "run", lambda *_args, **_kwargs: subprocess.CompletedProcess(
        args="ps", returncode=0, stdout=f"456 S {comm}\n", stderr="",
    ))
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: None)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity", lambda _pid: {
        "pid": 456, "start_token": "same-process",
    })
    matches = []

    def same_process(pid, token):
        matches.append((pid, token))
        return True

    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", same_process)

    report = ci.in_flight_report(config)
    assert report["unknown"] is True
    assert report["clients"] == []
    assert report["count"] == 1
    assert matches == [(456, "same-process")]


@pytest.mark.parametrize("timed_out_command", ["ps", "lsof"])
def test_process_census_timeout_is_bounded_and_busy(tmp_path, monkeypatch, timed_out_command):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([], []))
    monkeypatch.setattr(ci.goalflight_compat, "process_argv", lambda _pid: [
        "/usr/bin/python3", "/project/bin/goalflight-remote-run",
    ])

    def fake_run(command, **kwargs):
        if command[0] == timed_out_command:
            assert kwargs["timeout"] > 0
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        return subprocess.CompletedProcess(command, 0, stdout=f"{os.getpid()} S python3\n", stderr="")

    monkeypatch.setattr(ci.subprocess, "run", fake_run)
    if timed_out_command == "lsof":
        monkeypatch.setattr(ci, "_process_cwd", lambda _pid: subprocess.run(
            ["lsof"], timeout=5,
        ))
    report = ci.in_flight_report(config)
    assert report["count"] == 1
    assert report["unknown"]

def test_in_flight_counts_queued_and_unknown_repo_leases_but_ignores_other_repo(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: ([
        {"repo": config.repo, "state": "queued", "lease_id": "queued"},
        {"repo": "other", "state": "running", "lease_id": "other"},
        {"state": "UNREADABLE", "lease_id": "unknown-repo"},
    ], []))
    report = ci.in_flight_report(config)
    assert report["count"] == 2
    assert [row["lease_id"] for row in report["executing_leases"]] == ["queued"]
    assert report["unknown"]


def test_failed_box_with_local_live_lease_blocks_even_if_other_box_is_empty(
        tmp_path, monkeypatch):
    raw = _raw_config(tmp_path)
    second = dict(raw["boxes"]["box-a"])
    second.update(
        host="box-b.example.invalid",
        expected_hostname="measured-b",
        managed_run_directory=str(tmp_path / "node-b"),
    )
    raw["boxes"]["box-b"] = second
    path = tmp_path / "two-boxes.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    config.queue_dir.mkdir(parents=True)
    (config.result_dir).mkdir(parents=True)
    (config.result_dir / "active.json").write_text(json.dumps({
        "status": "SUBMITTED", "box": "box-b", "repo": config.repo,
    }), encoding="utf-8")
    monkeypatch.setattr(ci, "_remote_run_clients", lambda _config: ([], False))
    monkeypatch.setattr(ci, "_remote_lease_census", lambda _config: (
        [], [("box-b", "lease census failed (offline)", True)],
    ))

    report = ci.in_flight_report(config)

    assert report["count"] == 1
    assert report["unknown"]
    assert report["blocking_boxes"][0]["box"] == "box-b"


def test_drain_rejects_zero_arriving_after_deadline_without_restart(tmp_path, monkeypatch):
    config = _config(tmp_path)
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    reports = 0

    def late_second_zero(_config):
        nonlocal reports
        reports += 1
        if reports == 2:
            time.sleep(0.02)
        return {"count": 0}

    monkeypatch.setattr(ci, "in_flight_report", late_second_zero)
    commands = []
    with pytest.raises(ci.RemoteCIError, match="timed out"):
        ci.drain_remote_ci(config, restart=True, timeout=0.01,
                           runner=lambda command, **_kwargs: commands.append(command),
                           sleeper=lambda _seconds: None)
    assert not commands
    assert not ci._drain_flag_path(config).exists()


def test_stale_flag_reclamation_is_serialized_between_drainers(tmp_path, monkeypatch):
    config = _config(tmp_path)
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({"set_at": ci._utc_now(), "max_age_s": 10800,
                                "set_by_pid": 55, "start_token": "dead",
                                "heartbeat_at": "2000-01-01T00:00:00+00:00"}))
    stale_read_entered = threading.Event()
    release_stale_read = threading.Event()
    second_stale_read = threading.Event()
    report_entered = threading.Event()
    release_reports = threading.Event()
    second_errors = []
    first_errors = []
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches",
                        lambda pid, _token: False if pid == 55 else True)
    original_read = ci._read_fresh_drain_flag
    stale_reads = 0

    def pause_stale_read(path):
        nonlocal stale_reads
        value = original_read(path)
        if path == flag and value is None and path.exists():
            stale_reads += 1
            if stale_reads == 1:
                stale_read_entered.set()
                assert release_stale_read.wait(5)
            else:
                second_stale_read.set()
        return value

    monkeypatch.setattr(ci, "_read_fresh_drain_flag", pause_stale_read)

    def report(_config):
        report_entered.set()
        assert release_reports.wait(5)
        return {"count": 0}

    monkeypatch.setattr(ci, "in_flight_report", report)

    def first_drain():
        try:
            ci.drain_remote_ci(config, timeout=5, sleeper=lambda _seconds: None)
        except Exception as exc:
            first_errors.append(exc)

    first = threading.Thread(target=first_drain)
    first.start()
    assert stale_read_entered.wait(5)

    def second_drain():
        try:
            ci.drain_remote_ci(config, timeout=5, sleeper=lambda _seconds: None)
        except Exception as exc:
            second_errors.append(exc)

    second = threading.Thread(target=second_drain)
    second.start()
    time.sleep(0.02)
    raced_stale_read = second_stale_read.is_set()
    release_stale_read.set()
    assert report_entered.wait(5)
    second.join(5)
    release_reports.set()
    first.join(5)
    assert not second.is_alive()
    assert not first.is_alive()
    assert not raced_stale_read
    assert len(second_errors) == 1
    assert "another live drainer" in str(second_errors[0])
    assert not first_errors
    assert not flag.exists()


def test_old_heartbeat_does_not_stale_live_flag_and_missing_token_refuses(
    tmp_path, monkeypatch,
):
    config = _config(tmp_path)
    flag = ci._drain_flag_path(config)
    flag.parent.mkdir(parents=True, exist_ok=True)
    flag.write_text(json.dumps({"set_at": "2000-01-01T00:00:00+00:00",
                                "heartbeat_at": "2000-01-01T00:00:00+00:00", "set_by_pid": 99,
                                "start_token": "live", "nonce": "old"}))
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    assert ci._read_fresh_drain_flag(flag) is not None
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity", lambda _pid: None)
    with pytest.raises(ci.RemoteCIError, match="start token"):
        ci.drain_remote_ci(config)


def test_drain_refreshes_heartbeat_while_waiting(tmp_path, monkeypatch):
    config = _config(tmp_path)
    timestamps = iter([
        "2026-11-04T10:00:00+00:00", "2026-11-04T10:00:01+00:00",
        "2026-11-04T10:00:02+00:00", "2026-11-04T10:00:03+00:00",
    ])
    monkeypatch.setattr(ci, "_utc_now", lambda: next(timestamps))
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: True)
    heartbeats = []

    def report(_config):
        value = json.loads(ci._drain_flag_path(config).read_text())
        heartbeats.append(value["heartbeat_at"])
        return {"count": 0}

    monkeypatch.setattr(ci, "in_flight_report", report)
    ci.drain_remote_ci(config, timeout=10, sleeper=lambda _seconds: None)
    assert heartbeats == ["2026-11-04T10:00:02+00:00", "2026-11-04T10:00:03+00:00"]


def test_restart_fails_if_successor_dies_during_stability_check(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config.state_dir.mkdir(parents=True, exist_ok=True)
    config.pid_file.write_text(json.dumps({"pid": 10, "start_token": "old"}))
    status_path = config.state_dir / "daemon.status.json"
    status_path.write_text(json.dumps({"pid": 10, "status": "running"}))
    monkeypatch.setattr(ci, "in_flight_report", lambda _config: {"count": 0})
    monkeypatch.setattr(ci.goalflight_compat, "process_start_identity",
                        lambda _pid: {"pid": os.getpid(), "start_token": "drainer"})
    identity_checks = iter([True, True, False])
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches",
                        lambda *_: next(identity_checks))

    def fake_runner(_command, **_kwargs):
        config.pid_file.write_text(json.dumps({"pid": 11, "start_token": "successor"}))
        status_path.write_text(json.dumps({"pid": 11, "status": "running"}))

    with pytest.raises(ci.RemoteCIError, match="remain live"):
        ci.drain_remote_ci(config, restart=True, timeout=120, runner=fake_runner,
                           sleeper=lambda _seconds: None)
    assert not ci._drain_flag_path(config).exists()


def test_daemon_snapshots_complete_worktree_without_touching_worker_index(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / ".gitignore").write_text("tests/ignored.py\n", encoding="utf-8")
    (repo / "tests").mkdir()
    (repo / "tests/test_changed.py").write_text("BASE = 1\n", encoding="utf-8")
    (repo / "tests/test_removed.py").write_text("REMOVE = 1\n", encoding="utf-8")
    (repo / "src").mkdir()
    executable = repo / "src/run.sh"
    executable.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (repo / "src/old.txt").write_text("rename me\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "base")
    base_sha = _git(repo, "rev-parse", "HEAD")
    _git(repo, "config", "core.filemode", "false")
    index_before = (repo / ".git/index").read_bytes()

    (repo / "tests/test_changed.py").write_text("CANDIDATE = 2\n", encoding="utf-8")
    (repo / "tests/test_removed.py").unlink()
    (repo / "tests/test_added.py").write_text("ADDED = 3\n", encoding="utf-8")
    (repo / "tests/ignored.py").write_text("IGNORED = 4\n", encoding="utf-8")
    executable.chmod(0o755)
    (repo / "src/old.txt").rename(repo / "src/new.txt")
    (repo / "src/link").symlink_to("new.txt")
    whitespace_name = repo / "src/trailing "
    whitespace_name.write_text("preserve filename\n", encoding="utf-8")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    request = {
        "request_id": "snapshot-1", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "",
        "caller_env": {"CI": "1"},
    }
    request, snapshot = daemon._snapshot_command_request(request)
    try:
        assert request["head_sha"] == base_sha
        assert request["snapshot_sha"] != base_sha
        assert request["dirty"] is True
        assert (repo / ".git/index").read_bytes() == index_before
        assert _git(repo, "rev-parse", snapshot["ref"]) == snapshot["snapshot_sha"]
        bundle = ci._create_snapshot_bundle(
            snapshot["root"], snapshot["ref"], snapshot["bundle_path"],
            snapshot["snapshot_sha"], None,
        )
        assert subprocess.run(
            ["git", "-C", str(repo), "bundle", "verify", str(bundle)],
            capture_output=True, text=True, check=False,
        ).returncode == 0
        entries = _git(repo, "ls-tree", "-r", "-z", snapshot["snapshot_sha"]).split("\0")
        modes = {entry.partition("\t")[2]: entry.split(" ", 1)[0]
                 for entry in entries if entry}
        assert "tests/ignored.py" not in modes
        assert "src/trailing " in modes
        assert modes["src/run.sh"] == "100755"
        assert modes["src/link"] == "120000"
        assert "src/old.txt" not in modes and "src/new.txt" in modes
        assert "tests/test_removed.py" not in modes
        assert _git(repo, "show", f"{snapshot['snapshot_sha']}:tests/test_changed.py") == "CANDIDATE = 2"
    finally:
        ci._release_snapshot(Path(snapshot["root"]), snapshot["ref"],
                             snapshot["snapshot_sha"], snapshot["bundle_path"])


@pytest.mark.parametrize("dirty", [False, True], ids=["clean", "dirty"])
def test_daemon_reprocesses_request_after_snapshot_ref_was_created(
    tmp_path: Path, dirty: bool, monkeypatch,
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    if dirty:
        (repo / "README").write_text("candidate\n", encoding="utf-8")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    original = {
        "request_id": "restart-snapshot", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
    }
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2001-01-01T00:00:00+00:00")
    _, first_snapshot = daemon._snapshot_command_request(dict(original))
    # A daemon restart loses in-memory request state, so admission starts with
    # the original queued request while the request-owned Git ref remains.
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2002-01-01T00:00:00+00:00")
    reprocessed, second_snapshot = daemon._snapshot_command_request(dict(original))
    try:
        assert reprocessed["snapshot_sha"] == first_snapshot["snapshot_sha"]
        assert second_snapshot["snapshot_sha"] == first_snapshot["snapshot_sha"]
        assert _git(repo, "rev-parse", second_snapshot["ref"]) == first_snapshot["snapshot_sha"]
    finally:
        ci._release_snapshot(
            Path(second_snapshot["root"]), second_snapshot["ref"],
            second_snapshot["snapshot_sha"], second_snapshot["bundle_path"],
        )


def test_daemon_accepts_clean_request_snapshot_commit_identity(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    head = _git(repo, "rev-parse", "HEAD")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)

    request, snapshot = daemon._snapshot_command_request({
        "request_id": "clean-commit-identity", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        "head_sha": head, "snapshot_sha": head, "dirty": False,
    })
    try:
        assert request["head_sha"] == head
        assert request["snapshot_sha"] == head
        assert snapshot["head_sha"] == head
        assert snapshot["dirty"] is False
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], snapshot["bundle_path"],
        )


def test_daemon_uses_submitted_clean_snapshot_after_worktree_changes(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    head = _git(repo, "rev-parse", "HEAD")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    expected_tree = _git(repo, "rev-parse", f"{head}^{{tree}}")
    (repo / "README").write_text("changed\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "changed after submission")

    request, snapshot = daemon._snapshot_command_request({
        "request_id": "changed-clean-commit-identity", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        "head_sha": head, "snapshot_sha": head, "dirty": False,
    })
    try:
        assert request["head_sha"] == head
        assert snapshot["head_sha"] == head
        assert snapshot["tree_sha"] == expected_tree
        assert snapshot["snapshot_sha"] == head
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], Path(snapshot["bundle_path"]),
        )


def test_daemon_revalidates_dirty_request_with_head_identity(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    head = _git(repo, "rev-parse", "HEAD")
    (repo / "README").write_text("dirty candidate\n", encoding="utf-8")
    _, requested_snapshot, dirty = ci._worktree_snapshot_identity(repo)

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    original = {
        "request_id": "dirty-request-identity", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        "head_sha": head, "snapshot_sha": requested_snapshot, "dirty": dirty,
    }

    request, snapshot = daemon._snapshot_command_request(dict(original))
    try:
        assert request["head_sha"] == head
        assert request["snapshot_sha"] == snapshot["snapshot_sha"]
        reprocessed, repeated_snapshot = daemon._snapshot_command_request(dict(request))
        assert reprocessed["snapshot_sha"] == snapshot["snapshot_sha"]
        assert repeated_snapshot["snapshot_sha"] == snapshot["snapshot_sha"]
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], snapshot["bundle_path"],
        )


def test_daemon_uses_submitted_dirty_snapshot_after_worktree_changes(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    head = _git(repo, "rev-parse", "HEAD")
    (repo / "README").write_text("dirty candidate\n", encoding="utf-8")
    _, requested_snapshot, dirty = ci._worktree_snapshot_identity(repo)

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    original = {
        "request_id": "changed-dirty-request-identity", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        "head_sha": head, "snapshot_sha": requested_snapshot, "dirty": dirty,
    }

    requested_tree = requested_snapshot
    (repo / "README").write_text("changed after submission\n", encoding="utf-8")
    (repo / "report.md").write_text("late reviewer report\n", encoding="utf-8")
    request, snapshot = daemon._snapshot_command_request(dict(original))
    try:
        assert request["head_sha"] == head
        assert snapshot["head_sha"] == head
        assert snapshot["tree_sha"] == requested_tree
        assert _git(repo, "show", f"{snapshot['snapshot_sha']}:README") == "dirty candidate"
        report_in_snapshot = subprocess.run(
            ["git", "-C", str(repo), "cat-file", "-e", f"{snapshot['snapshot_sha']}:report.md"],
            capture_output=True, text=True, check=False,
        )
        assert report_in_snapshot.returncode != 0
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], snapshot["bundle_path"],
        )


def test_daemon_uses_submitted_tree_without_reading_live_worktree(
    tmp_path: Path, monkeypatch,
) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    head = _git(repo, "rev-parse", "HEAD")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    monkeypatch.setattr(
        ci, "_snapshot_tree_sha",
        lambda *_args, **_kwargs: pytest.fail("submitted snapshot re-read the live worktree"),
    )
    request, snapshot = daemon._snapshot_command_request({
        "request_id": "clean-status-tree-race", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        "head_sha": head, "snapshot_sha": head, "dirty": False,
    })
    try:
        assert request["head_sha"] == head
        assert snapshot["tree_sha"] == _git(repo, "rev-parse", f"{head}^{{tree}}")
        assert (repo / "README").read_text(encoding="utf-8") == "base\n"
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], Path(snapshot["bundle_path"]),
        )


def test_clean_snapshot_rejects_dirty_snapshot_child_with_head_tree(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    original = {
        "request_id": "clean-after-dirty-snapshot", "command_id": "full-gate",
        "command": ["./tests/run.sh"], "kind": "gate",
        "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
    }

    # The index records a change, but restoring the worktree leaves the
    # snapshot tree equal to HEAD while status still marks the request dirty.
    (repo / "README").write_text("staged content\n", encoding="utf-8")
    _git(repo, "add", "README")
    (repo / "README").write_text("base\n", encoding="utf-8")
    _, dirty_snapshot = daemon._snapshot_command_request(dict(original))
    try:
        assert dirty_snapshot["dirty"] is True
        assert dirty_snapshot["snapshot_sha"] != dirty_snapshot["head_sha"]
        assert (
            _git(repo, "show", "-s", "--format=%T", dirty_snapshot["snapshot_sha"])
            == _git(repo, "show", "-s", "--format=%T", dirty_snapshot["head_sha"])
        )

        _git(repo, "reset", "--mixed", "HEAD")
        with pytest.raises(ci.RemoteCIError, match="snapshot ref already points at a different commit"):
            daemon._snapshot_command_request(dict(original))
    finally:
        ci._release_snapshot(
            Path(dirty_snapshot["root"]), dirty_snapshot["ref"],
            dirty_snapshot["snapshot_sha"], dirty_snapshot["bundle_path"],
        )


def test_daemon_rejects_snapshot_ref_owned_by_different_commit(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    ref = "refs/goalflight/remote-ci/conflicting-snapshot"
    head = _git(repo, "rev-parse", "HEAD")
    (repo / "README").write_text("different\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "different snapshot")
    other = _git(repo, "rev-parse", "HEAD")
    _git(repo, "reset", "--hard", head)
    _git(repo, "update-ref", ref, other)

    with pytest.raises(ci.RemoteCIError, match="snapshot ref.*different|snapshot ref changed"):
        daemon._snapshot_command_request({
            "request_id": "conflicting-snapshot", "command_id": "full-gate",
            "command": ["./tests/run.sh"], "kind": "gate",
            "repo_root": str(repo), "cwd_relative": "", "caller_env": {},
        })


def test_daemon_pair_snapshot_uses_distinct_candidate_and_base_refs(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    base = _git(repo, "rev-parse", "HEAD")
    (repo / "README").write_text("candidate\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "candidate")
    candidate = _git(repo, "rev-parse", "HEAD")

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    daemon = GateDaemon(config)
    request, snapshot = daemon._snapshot_commit_request({
        "request_id": "pair-snapshot", "kind": "gate", "repo_root": str(repo),
        "candidate_sha": candidate, "tip_sha": base,
    })

    assert request["snapshot_ref"] == "refs/goalflight/remote-ci/pair-snapshot/candidate"
    assert request["base_snapshot_ref"] == "refs/goalflight/remote-ci/pair-snapshot/base"
    assert _git(repo, "rev-parse", request["snapshot_ref"]) == candidate
    assert _git(repo, "rev-parse", request["base_snapshot_ref"]) == base
    assert snapshot["snapshot_sha"] == candidate


def test_daemon_snapshot_includes_staged_only_new_file(tmp_path: Path) -> None:
    repo = tmp_path / "staged-only-repo"
    _init_repo(repo)
    (repo / "README").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")
    new_file = repo / "tests" / "test_staged.py"
    new_file.parent.mkdir()
    new_file.write_text("VALUE = 1\n", encoding="utf-8")
    _git(repo, "add", "tests/test_staged.py")
    index_before = (repo / ".git" / "index").read_bytes()

    daemon_root = tmp_path / "daemon"
    daemon_root.mkdir()
    config = _config(daemon_root)
    config.queue_dir.mkdir(parents=True)
    snapshot = ci._snapshot_worktree(
        repo, "staged-only", config.queue_dir, cwd_relative="", caller_env={},
    )
    try:
        paths = _git(
            repo, "ls-tree", "-r", "--name-only", snapshot["snapshot_sha"],
        ).splitlines()
        assert "tests/test_staged.py" in paths
        assert snapshot["dirty"] is True
        assert (repo / ".git" / "index").read_bytes() == index_before
    finally:
        ci._release_snapshot(
            Path(snapshot["root"]), snapshot["ref"],
            snapshot["snapshot_sha"], snapshot["bundle_path"],
        )


def test_daemon_snapshot_excludes_untracked_nested_checkout(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo)
    (repo / "README").write_text("repo\n", encoding="utf-8")
    _git(repo, "add", "README")
    _git(repo, "commit", "-m", "base")

    nested = repo / "deps" / "nested"
    _init_repo(nested)
    (nested / "source.txt").write_text("nested\n", encoding="utf-8")
    _git(nested, "add", "-A")
    _git(nested, "commit", "-m", "nested")
    assert ci._unsupported_snapshot_reason(repo) is None

    config_root = tmp_path / "config"
    config_root.mkdir()
    config = _config(config_root)
    config.queue_dir.mkdir(parents=True)
    snapshot = ci._snapshot_worktree(
        repo, "nested-checkout", config.queue_dir,
        cwd_relative="", caller_env={},
    )
    try:
        entries = _git(repo, "ls-tree", "-r", "-z", snapshot["snapshot_sha"]).split("\0")
        paths = {entry.partition("\t")[2] for entry in entries if entry}
        assert "README" in paths
        assert not any(path == "deps/nested" or path.startswith("deps/nested/")
                       for path in paths)
        assert not any(entry.startswith("160000 ") for entry in entries if entry)
    finally:
        ci._release_snapshot(Path(snapshot["root"]), snapshot["ref"],
                             snapshot["snapshot_sha"], snapshot["bundle_path"])


@pytest.mark.parametrize(("kind", "expected"), [
    ("lfs", "Git LFS"),
    ("submodule", "submodules"),
    ("absolute-symlink", "absolute symlink"),
])
def test_daemon_falls_back_for_unsupported_snapshot_content(tmp_path: Path, kind, expected) -> None:
    repo = tmp_path / kind
    _init_repo(repo)
    (repo / "README").write_text("repo\n", encoding="utf-8")
    if kind == "lfs":
        (repo / ".gitattributes").write_text(
            "*.bin filter=lfs diff=lfs merge=lfs -text\n", encoding="utf-8")
        (repo / "large.bin").write_text(
            "version https://git-lfs.github.com/spec/v1\n"
            "oid sha256:" + "a" * 64 + "\nsize 5\n", encoding="utf-8")
    elif kind == "absolute-symlink":
        (repo / "absolute-link").symlink_to(str(repo / "target"))
        _git(repo, "add", "-A")
    else:
        _git(repo, "add", "README")
        _git(repo, "update-index", "--add", "--cacheinfo",
             "160000," + "a" * 40 + ",deps/submodule")
    if kind == "lfs":
        _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "base")

    config_root = tmp_path / "config"
    config_root.mkdir()
    config = _config(config_root)
    config.queue_dir.mkdir(parents=True)
    request_path = config.queue_dir / f"{kind}.json"
    request_path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": kind,
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "full-gate",
        "command": ["./tests/run.sh"],
        "repo_root": str(repo),
        "cwd_relative": "",
        "caller_env": {},
    }), encoding="utf-8")
    result = GateDaemon(config)._process_request(request_path)
    assert result["status"] == "LOCAL_FALLBACK_REQUIRED"
    assert expected in result["error"]


def test_candidate_test_overlay_applies_to_a_base_checkout(tmp_path: Path) -> None:
    import goalflight_remote_ci_node as node

    source = tmp_path / "source"
    _init_repo(source)
    tests_dir = source / "tests"
    tests_dir.mkdir()
    (tests_dir / "test_changed.py").write_text("VALUE = 'base'\n", encoding="utf-8")
    (tests_dir / "test_removed.py").write_text("OLD = True\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "-m", "base")
    base_sha = _git(source, "rev-parse", "HEAD")

    (tests_dir / "test_changed.py").write_text("VALUE = 'candidate'\n", encoding="utf-8")
    (tests_dir / "test_removed.py").unlink()
    (tests_dir / "test_added.py").write_text("NEW = True\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "-m", "candidate")
    candidate_sha = _git(source, "rev-parse", "HEAD")

    slot = tmp_path / "slot"
    subprocess.run(["git", "clone", "--no-hardlinks", str(source), str(slot)],
                   capture_output=True, text=True, check=True)
    _git(slot, "checkout", "--detach", base_sha)
    assert (slot / "tests/test_changed.py").read_text(encoding="utf-8") == "VALUE = 'base'\n"
    assert (slot / "tests/test_removed.py").is_file()

    assert node.overlay_candidate_tests(
        slot, candidate_sha,
        ["tests/test_added.py", "tests/test_changed.py", "tests/test_removed.py"],
    )
    assert (slot / "tests/test_changed.py").read_text(encoding="utf-8") == "VALUE = 'candidate'\n"
    assert (slot / "tests/test_added.py").read_text(encoding="utf-8") == "NEW = True\n"
    assert not (slot / "tests/test_removed.py").exists()


def test_run_command_starts_driver_in_its_own_session() -> None:
    result = run_command(
        [sys.executable, "-c", "import os; print(os.getsid(0) == os.getpid())"],
        timeout=5,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "True"


@pytest.mark.parametrize(("leader_status", "identity_match"), [(None, False), (0, True)])
def test_run_command_reports_unknown_when_group_leader_is_not_signalable(
    monkeypatch, leader_status, identity_match
):
    class Stream:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    class Process:
        pid = 4242

        def __init__(self):
            self.stdout = Stream()
            self.stderr = Stream()

        def poll(self):
            return leader_status

        def communicate(self, timeout=None):
            raise subprocess.TimeoutExpired(["fake"], timeout)

    process = Process()
    with monkeypatch.context() as patch:
        patch.setattr(ci.subprocess, "Popen", lambda *args, **kwargs: process)
        patch.setattr(ci.goalflight_compat, "process_start_identity",
                      lambda pid: {"pid": pid, "start_token": "old"})
        patch.setattr(ci.goalflight_compat, "process_identity_matches",
                      lambda *_: identity_match)
        patch.setattr(ci.os, "getpgid", lambda pid: 4242)
        patch.setattr(ci.os, "killpg",
                      lambda *args: pytest.fail("reused group was signalled"))
        result = run_command(["fake"], timeout=0.1)
    assert result.unknown is True
    assert result.timed_out is True
    assert process.stdout.closed and process.stderr.closed


def test_controller_owner_requires_its_process_start_token(tmp_path, monkeypatch):
    owner = RemoteRunner._owner()
    assert owner["owner_pid"] == os.getpid()
    assert owner["owner_start_token"]
    runner = RemoteRunner(_config(tmp_path), executor=lambda argv, env, timeout: None)
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: None)
    assert runner._owner_alive(owner) is None
    assert runner._owns(owner) is False
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: False)
    assert runner._owner_alive(owner) is False


def test_resident_lookup_ignores_an_unreadable_unrelated_run(tmp_path):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_args, **_kwargs: None)
    requested = spec("lookup-target")
    target = {
        "state": "released",
        "repo": runner.config.repo,
        "request_id": requested.request_id,
        "arm": requested.arm,
        "resident_submission": True,
        "run_directory": "/managed/runs/target",
        "lease_token": "target-token",
    }

    class ListedNode:
        def call(self, operation, **kwargs):
            assert operation == "list"
            assert kwargs["repo"] == runner.config.repo
            assert kwargs["request_id"] == requested.request_id
            assert kwargs["arm"] == requested.arm
            return [
                {"state": "UNREADABLE", "run_directory": "/managed/runs/other",
                 "request_id": "other-request", "arm": requested.arm,
                 "resident_submission": True},
                target,
            ]

    assert runner._lookup_resident_submission(ListedNode(), requested) == target

    class MatchingUnreadableNode:
        def call(self, operation, **_kwargs):
            assert operation == "list"
            return [{
                "state": "UNREADABLE", "request_id": requested.request_id,
                "arm": requested.arm, "resident_submission": True,
            }]

    with pytest.raises(ci.RemoteCIError, match="unreadable metadata"):
        runner._lookup_resident_submission(MatchingUnreadableNode(), requested)

    class UnidentifiedUnreadableNode:
        def call(self, operation, **_kwargs):
            assert operation == "list"
            return [{"state": "UNREADABLE", "lease_id": "other-run"}]

    with pytest.raises(ci.RemoteCIError, match="unidentified unreadable"):
        runner._lookup_resident_submission(UnidentifiedUnreadableNode(), requested)


def test_request_scoped_lists_keep_recent_release_for_cleanup_and_recovery(tmp_path):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_args, **_kwargs: None)
    node = runner.nodes["box-a"]
    recent = {
        "state": "released", "repo": runner.config.repo,
        "request_id": "cleanup-request", "arm": "candidate",
        "run_directory": "/managed/runs/recent", "lease_token": "recent-token",
    }
    unrelated = {
        **recent, "request_id": "unrelated-request", "run_directory": "/managed/runs/other",
        "lease_token": "other-token",
    }
    calls = []

    def call(operation, **kwargs):
        calls.append((operation, kwargs))
        if operation == "list":
            # An older helper ignores the new query fields and returns its full list.
            return [unrelated, recent]
        return {"status": "finished"}

    node.call = call
    runner._cancel_best_effort(
        node, None, {}, request_id="cleanup-request", arm="candidate",
    )
    assert calls == [
        ("list", {
            "repo": runner.config.repo, "request_id": "cleanup-request",
            "arm": "candidate", "_transport_timeout": 30.0,
        }),
        ("release", {
            "run_dir": "/managed/runs/recent", "lease_token": "recent-token",
            "expected_owner": {}, "_transport_timeout": 30.0,
        }),
    ]

    live = {
        **recent, "state": "running", "request_id": "forgotten-request",
        "run_directory": "/managed/runs/live", "lease_token": "live-token",
    }
    calls.clear()
    node.call = lambda operation, **kwargs: calls.append((operation, kwargs)) or [live, recent]
    released = []
    runner._owns = lambda _record: True
    runner._release_forgotten = lambda _node, record, **_kwargs: released.append(record)
    runner._recover_other_forgotten(node)
    assert calls == [
        ("list", {
            "repo": runner.config.repo, "active_only": True,
            "_transport_timeout": 30.0,
        }),
    ]
    assert [record["lease_token"] for record in released] == ["live-token"]


def test_config_requires_v2_remote_exec_and_preserves_node_paths(tmp_path):
    raw = _raw_config(tmp_path)
    del raw["boxes"]["box-a"]["remote_exec"]
    with pytest.raises(ci.ConfigError, match="remote_exec"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["remote_exec"] = ["executor"]
    with pytest.raises(ci.ConfigError, match="script"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    raw["schema"] = "goalflight.remote-ci.config.v1"
    with pytest.raises(ci.ConfigError, match="schema"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")


def test_layered_project_environment_requires_explicit_interpreter(tmp_path):
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["env"]["PROJECT_VENV"] = "/srv/project/.venv"
    raw["environment"] = {
        "project_file": "pyproject.toml",
        "base_site_packages": "${PROJECT_VENV}/lib/python3.12/site-packages",
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    with pytest.raises(ci.ConfigError, match="environment.interpreter is required") as error:
        load_config(path)
    assert "base environment's Python interpreter" in str(error.value)


@pytest.mark.parametrize(
    "admission",
    [
        pytest.param({"queue_wait_seconds": 0.01}, id="blocking-admission"),
        pytest.param("box", id="box-admission"),
    ],
)
def test_env_check_reports_each_box_through_real_snapshot_and_node_call(
        tmp_path, monkeypatch, capsys, admission):
    root = tmp_path / "candidate-repo"
    _init_repo(root)
    config_dir = root / ".goal-flight"
    config_dir.mkdir()
    (root / "tests").mkdir()
    (root / "tests" / "test_collect.py").write_text(
        "def test_collects(): pass\n", encoding="utf-8",
    )
    (root / "pyproject.toml").write_text(
        "[project]\nname = 'candidate-fixture'\n", encoding="utf-8",
    )

    raw = _raw_config(root)
    raw["admission"] = admission
    raw["runner"]["command"] = ["python3", "-m", "pytest"]
    raw["runner"]["env"] = {
        "PYTHONPATH": "runner-relative" + os.pathsep + "/absolute/runner",
    }
    raw["environment"] = {
        "project_file": "pyproject.toml",
        "interpreter": sys.executable,
    }
    raw["checkout_basename"] = "candidate-checkout"
    raw["boxes"]["box-a"]["env"] = {
        "PYTHONPATH": "box-path-a" + os.pathsep + "box-path-b",
    }
    raw["boxes"]["box-b"] = {
        **raw["boxes"]["box-a"],
        "host": "box-b.example.invalid",
        "expected_hostname": "measured-b",
        "managed_run_directory": str(ROOT / "tests" / "fixtures" / "remote_ci" / "managed-b"),
    }
    path = config_dir / "candidate.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    _git(root, "add", "-A")
    _git(root, "commit", "-m", "candidate env-check config")

    class FakeTransport:
        def __init__(self):
            self.env_check_requests = []

        def __call__(self, argv, _env, _timeout, input_data=None, input_stream=None):
            shell = shlex.split(argv[2])
            assert input_stream is None
            payload = json.loads(base64.b64decode(shell[3]))
            if payload["operation"] == "rsync-discard":
                return ci.CommandResult(0, json.dumps({
                    "protocol_version": ci.NODE_PROTOCOL_VERSION, "result": {},
                }))
            if payload["operation"] == "env-check":
                assert payload["rsync_source_id"] == "a" * 32
                assert "candidate_bundle_stream" not in payload
                self.env_check_requests.append(payload)
                if payload["box"] == "box-b":
                    return ci.CommandResult(
                        1, "", "pytest collection failed: ImportError: broken plugin",
                    )
                return ci.CommandResult(0, json.dumps({
                    "protocol_version": ci.NODE_PROTOCOL_VERSION,
                    "result": {"status": "ok"},
                }))

            assert payload["operation"] == "health"
            expected_hostname = (
                "measured-b" if payload["box"] == "box-b" else "measured-node"
            )
            return ci.CommandResult(
                0,
                json.dumps({
                    "protocol_version": ci.NODE_PROTOCOL_VERSION,
                    "result": {
                        "status": "healthy",
                        "load": {"hostname": expected_hostname},
                    },
                }),
            )

    transport = FakeTransport()
    real_runner = ci.RemoteRunner

    class InjectedTransportRunner(real_runner):
        def __init__(self, config, *, executor=None):
            super().__init__(config, executor=transport)

        def _try_rsync_source(self, node, spec):
            assert spec.arm == "env-check"
            assert spec.snapshot_root == root
            return "a" * 32, {"source_transport": "rsync"}

    monkeypatch.setattr(ci, "RemoteRunner", InjectedTransportRunner)
    result = ci.main([
        "env-check", "--config", str(path), "--collect", "tests/test_collect.py",
    ])

    assert result == 1
    assert capsys.readouterr().out.splitlines() == [
        "OK box-a",
        "FAIL box-b — node env-check failed: pytest collection failed: ImportError: broken plugin",
    ]
    assert len(transport.env_check_requests) == 2
    for request in transport.env_check_requests:
        assert request["environment_recipe"]["interpreter"] == sys.executable
        assert request["test_file"] == "tests/test_collect.py"
        if admission == "box":
            assert request["runner_pythonpath"] == ""
            assert request["box_pythonpath"] == "box-path-a" + os.pathsep + "box-path-b"
        else:
            assert request["runner_pythonpath"] == (
                "runner-relative" + os.pathsep + "/absolute/runner"
            )
            assert request["box_pythonpath"] == "box-path-a" + os.pathsep + "box-path-b"


def test_env_check_requires_candidate_config(monkeypatch):
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    monkeypatch.setattr(
        ci, "load_config", lambda _path: pytest.fail("loaded a fallback live config"),
    )
    with pytest.raises(SystemExit) as error:
        ci.main(["env-check"])
    assert error.value.code == 2


@pytest.mark.parametrize(
    ("runner_pythonpath", "runner_entries"),
    [
        pytest.param("", [], id="box-admission"),
        pytest.param(
            "runner-relative" + os.pathsep + "/absolute/runner",
            [("relative", "runner-relative"), ("absolute", "/absolute/runner")],
            id="blocking-admission",
        ),
    ],
)
def test_env_check_fetches_the_candidate_ref_from_a_production_shaped_bundle(
        tmp_path, monkeypatch, runner_pythonpath, runner_entries):
    import goalflight_remote_ci_node as node

    source = tmp_path / "source"
    _init_repo(source)
    tests = source / "tests"
    tests.mkdir()
    (tests / "test_collect.py").write_text("def test_collected(): pass\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "-m", "candidate")
    candidate_sha = _git(source, "rev-parse", "HEAD")
    candidate_ref = "refs/goalflight/remote-ci/env-check-test"
    _git(source, "update-ref", candidate_ref, candidate_sha)
    bundle = tmp_path / "candidate.bundle"
    _git(source, "bundle", "create", str(bundle), candidate_ref)
    bundle_heads = [
        tuple(line.split())
        for line in _git(source, "bundle", "list-heads", str(bundle)).splitlines()
    ]
    assert bundle_heads == [(candidate_sha, candidate_ref)]

    venv = tmp_path / "venv"
    python = venv / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    python.chmod(0o755)
    prepare_deadlines = []

    def prepare_venv(*_args, **kwargs):
        prepare_deadlines.append(kwargs.get("deadline"))
        return venv, "digest"

    monkeypatch.setattr(node, "prepare_venv", prepare_venv)
    pytest_calls = []
    setup_calls = []
    clone_pairs = []
    prove_clone = node._clone_sharing_proven

    def record_clone_proof(source_path, destination):
        proven = prove_clone(source_path, destination)
        clone_pairs.append((Path(source_path), Path(destination), proven))
        return proven

    monkeypatch.setattr(node, "_clone_sharing_proven", record_clone_proof)

    def setup(argv, **kwargs):
        setup_calls.append([str(value) for value in argv])
        if argv[0] == "git":
            return subprocess.run(
                argv, cwd=kwargs.get("cwd"), env=kwargs.get("env"),
                capture_output=True, text=True, check=False,
            )
        if argv[0] == "/bin/cp":
            return subprocess.run(
                argv, cwd=kwargs.get("cwd"), env=kwargs.get("env"),
                capture_output=True, text=True, check=False,
            )
        if argv[0] == str(python) and argv[1:3] == ["-m", "pytest"]:
            pytest_calls.append((list(argv), kwargs.get("cwd"), kwargs.get("env", {}).copy()))
            if argv[3] == "--version":
                return subprocess.CompletedProcess(argv, 0, "pytest 8.0\n", "")
            assert (Path(kwargs["cwd"]) / argv[-1]).is_file()
            return subprocess.CompletedProcess(argv, 0, "1 test collected\n", "")
        raise AssertionError(argv)

    monkeypatch.setattr(node, "_run_setup", setup)
    bundle_bytes = bundle.read_bytes()
    check_started = time.monotonic()
    response = node._env_check(tmp_path / "managed", {
        "_candidate_bundle_stream": io.BytesIO(bundle_bytes),
        "candidate_bundle_size": len(bundle_bytes),
        "candidate_bundle_sha256": hashlib.sha256(bundle_bytes).hexdigest(),
        "candidate_sha": candidate_sha,
        "repo": "fixture",
        "environment_recipe": {"requirements_file": "requirements-test.txt"},
        "python_interpreter": sys.executable,
        "test_file": "tests/test_collect.py",
        "test_environment": {"PYTHONPATH": "runner-path"},
        "profile_enabled": True,
        "box_pythonpath": "box-path-a" + os.pathsep + "box-path-b",
        "runner_pythonpath": runner_pythonpath,
        "checkout_basename": "candidate-checkout",
        "timeout": 3600,
    })

    assert response["status"] == "ok"
    assert len(clone_pairs) == 1 and clone_pairs[0][2]
    generation, cloned_checkout, _proven = clone_pairs[0]
    assert generation.parent.name == candidate_sha
    assert cloned_checkout.name.startswith(".slot.checkout-clone-")
    assert any(command[:3] == ["/bin/cp", "-c", "-R"] for command in setup_calls)
    assert not any(
        command[0] == "git" and "checkout" in command
        and "--detach" in command
        for command in setup_calls
    )
    assert len(prepare_deadlines) == 1
    assert 0 < prepare_deadlines[0] - check_started <= node.SETUP_TIMEOUT_SECONDS + 1
    assert len(pytest_calls) == 2
    _argv, checkout, test_env = pytest_calls[0]
    expected = [str(Path(checkout).parent)]
    expected.extend(
        str(Path(checkout) / value) if kind == "relative" else value
        for kind, value in runner_entries
    )
    expected.append("box-path-a" + os.pathsep + "box-path-b")
    assert test_env["PYTHONPATH"] == os.pathsep.join(expected)


def test_job_source_clones_a_generation_at_its_sha_without_checkout(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    source = tmp_path / "source"
    _init_repo(source)
    (source / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "base")
    base_sha = _git(source, "rev-parse", "HEAD").strip()
    (source / "candidate.txt").write_text("candidate\n", encoding="utf-8")
    _git(source, "add", "-A")
    _git(source, "commit", "--quiet", "-m", "candidate")
    candidate_sha = _git(source, "rev-parse", "HEAD").strip()

    managed = tmp_path / "managed"
    repo_root = managed / "repos" / "goal-flight"
    mirror = repo_root / "mirror.git"
    mirror.parent.mkdir(parents=True)
    _git(tmp_path, "init", "--quiet", "--bare", str(mirror))
    _git(source, "push", "--quiet", str(mirror),
         f"{base_sha}:refs/heads/base", f"{candidate_sha}:refs/heads/candidate")
    bases = repo_root / "bases"
    bases.mkdir(parents=True)
    node._build_base_generation(mirror, bases, base_sha, "checkout")
    node._write_current_base(bases, base_sha)

    lease_id = "a" * 32
    run = managed / "admission" / "runs" / lease_id
    run.mkdir(parents=True)
    lease = {
        "lease_id": lease_id, "lease_token": "token-job-source",
        "repo": "goal-flight", "request_id": "job-sha-generation",
        "arm": "candidate", "checkout_basename": "checkout",
        "state": "admitted", "base_commit": base_sha,
        "mint_base_commit": base_sha, "base_generation": str(bases / base_sha),
    }
    node.write_json(run / "lease.json", lease)
    ref = f"refs/goalflight/jobs/{lease_id}"
    request = {
        "repo": "goal-flight", "request_id": lease["request_id"],
        "arm": "candidate", "lease_token": lease["lease_token"],
        "sha": candidate_sha, "candidate_sha": candidate_sha,
        "candidate_overlay": False, "job_ref": ref, "reserve": True,
    }
    assert node.job_source_rpc(managed, run, request, "prepare-source") == {
        "status": "reserved",
    }
    _git(source, "push", "--quiet", str(mirror), f"{candidate_sha}:{ref}")

    setup_calls = []
    run_setup = node._run_setup

    def record_setup(argv, **kwargs):
        setup_calls.append([str(value) for value in argv])
        return run_setup(argv, **kwargs)

    monkeypatch.setattr(node, "_run_setup", record_setup)
    request.pop("reserve")
    prepared = node.job_source_rpc(managed, run, request, "prepare-source")
    assert prepared["status"] == "prepared"
    checkout = Path(prepared["checkout_dir"])
    generation = bases / candidate_sha / "checkout"
    assert (bases / "current").read_text(encoding="ascii").strip() == base_sha
    assert (generation / "candidate.txt").read_text(encoding="utf-8") == "candidate\n"
    assert (checkout / "candidate.txt").read_text(encoding="utf-8") == "candidate\n"
    assert node._clone_id(checkout / "candidate.txt") == node._clone_id(
        generation / "candidate.txt",
    )
    assert _git(checkout, "rev-parse", "HEAD").strip() == candidate_sha
    assert not any(
        command[0] == "git" and "checkout" in command and "--detach" in command
        for command in setup_calls
    )


def test_command_override_config_is_validated_without_echoing_values(tmp_path, capsys):
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {
        "example-command-isolated": {
            "env_set": {"PYTHONPATH": "src", "TOKEN": "secret-value"},
            "env_unset": ["EXAMPLE_DEP_ROOT", "EXAMPLE_DEP_EXTRACT_ROOT"],
        }
    }
    config = DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    override = config.runner.command_overrides["example-command-isolated"]
    assert override.env_set == {"PYTHONPATH": "src", "TOKEN": "secret-value"}
    assert override.env_unset == ("EXAMPLE_DEP_ROOT", "EXAMPLE_DEP_EXTRACT_ROOT")
    raw["runner"]["command_overrides"]["example-command-isolated"]["profile"] = False
    with pytest.raises(ci.ConfigError, match="unknown keys") as error:
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    assert "secret-value" not in str(error.value)
    assert capsys.readouterr().out == ""


def test_command_override_rejects_invalid_environment_names(tmp_path):
    raw = _raw_config(tmp_path)
    raw["runner"]["command_overrides"] = {
        "gate": {"env_set": {"BAD-NAME": "do-not-print"}}
    }
    with pytest.raises(ci.ConfigError, match="environment names") as error:
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")
    assert "do-not-print" not in str(error.value)


def test_remote_execution_does_not_require_local_box_environment_equivalents(tmp_path):
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["env"] = {"PATH": "/remote/bin", "PYTHONPATH": "/remote/python"}
    raw["boxes"]["box-b"] = {
        **raw["boxes"]["box-a"],
        "host": "second-ci-worker.example.invalid",
        "expected_hostname": "second-measured-node",
        "env": {"EXAMPLE_DEP_ROOT": "/remote/ex2"},
    }
    raw["local_env"] = {"PATH": None, "PYTHONPATH": "local-python"}
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    assert _load_fake_node_config(path).fallback == "queue"

    raw["local_env"]["EXAMPLE_DEP_ROOT"] = "/local/ex2"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    assert config.local_env["PATH"] is None


@pytest.mark.parametrize("field", ["chunk_size", "verbose_option", "cancel_command",
                                   "watch_command", "collect_command"])
def test_obsolete_runner_settings_are_not_silently_ignored(tmp_path, field):
    raw = _raw_config(tmp_path)
    raw["runner"][field] = 20
    with pytest.raises(ci.ConfigError, match="obsolete"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")


@pytest.mark.parametrize("field,value", [
    ("token_key", "old-token"),
    ("load_command", ["custom-load-probe"]),
])
def test_removed_box_admission_probes_are_not_silently_ignored(tmp_path, field, value):
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"][field] = value
    with pytest.raises(ci.ConfigError, match="obsolete"):
        DaemonConfig.from_mapping(raw, path=tmp_path / "config.json")


def test_node_admission_never_creates_controller_paths(node_env, monkeypatch):
    config, executor, runner, node = node_env
    original = Path.mkdir
    def guarded(path, *args, **kwargs):
        assert "/var/lib/example-ci" not in str(path)
        assert "fake-node" not in str(path)
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, "mkdir", guarded)
    held = wait_state(node, enqueue(node), {"admitted"})
    assert held["sample"]["hostname"] == "measured-node"
    assert Path(held["run_directory"]).parent == executor.root / "runs"
    assert health_census(config, executor=executor)["boxes"][0]["tokens"]["in_use"] == 1
    assert list_remote_leases(config, executor=executor)[0]["lease_id"] == held["lease_id"]


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_node_scrubs_inherited_credentials_from_workload_and_spec(node_env, tmp_path, monkeypatch):
    _, _, _, node = node_env
    setup_failure = wait_state(node, enqueue(node), {"admitted"})
    broken_bundle_env = _source_bundle_env(setup_failure)
    original_path = os.environ.get("PATH", "")
    monkeypatch.setenv("FAKE_SERVICE_TOKEN", "not-a-real-value")
    monkeypatch.setenv("FAKE_APIKEY", "not-a-real-value")
    monkeypatch.setenv("FAKE_TOKENIZER_MODE", "kept")
    monkeypatch.setenv("PATH", original_path)
    monkeypatch.setenv("GIT_AUTHOR_NAME", "remote-ci-test-author")
    monkeypatch.setenv("GOALFLIGHT_REMOTE_CI_TEST_PROTOCOL", "kept")

    Path(broken_bundle_env["GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE"]).write_text(
        "invalid bundle", encoding="utf-8",
    )
    node.call("start", **key(setup_failure), command={
        "argv": [sys.executable, "-c", "pass"],
        "env": broken_bundle_env,
        "timeout": 10,
    })
    failed = wait_state(node, setup_failure, {"released"})
    setup_result = json.dumps(failed["result"], sort_keys=True)
    assert failed["result"]["status"] == "setup-failed"
    assert "not-a-real-value" not in setup_result

    held = wait_state(node, enqueue(node), {"admitted"})
    with monkeypatch.context() as source_environment:
        source_environment.setenv("PATH", original_path)
        workload_bundle_env = _source_bundle_env(held)
    observation = tmp_path / "workload-environment.json"
    code = (
        "import json,os,sys; "
        f"json.dump({{'credential_present':any(name in os.environ for name in "
        f"('FAKE_SERVICE_TOKEN','FAKE_APIKEY')), "
        f"'path_present':bool(os.environ.get('PATH')), "
        f"'explicit_value':os.environ.get('EXPLICIT_CLIENT_TOKEN'), "
        f"'tokenizer_mode':os.environ.get('FAKE_TOKENIZER_MODE'), "
        f"'git_author':os.environ.get('GIT_AUTHOR_NAME'), "
        f"'protocol_value':os.environ.get('GOALFLIGHT_REMOTE_CI_TEST_PROTOCOL')}}, "
        f"open({str(observation)!r},'w'))"
    )
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c", code],
        "env": {**workload_bundle_env, "EXPLICIT_CLIENT_TOKEN": "present"},
        "timeout": 10,
    })
    released = wait_state(node, held, {"released"})
    assert released["result"]["status"] == "completed"
    assert json.loads(observation.read_text(encoding="utf-8")) == {
        "credential_present": False, "path_present": True, "explicit_value": "present",
        "tokenizer_mode": "kept", "git_author": "remote-ci-test-author",
        "protocol_value": "kept",
    }
    run_dir = Path(held["run_directory"])
    spec_path = run_dir / "workload-spec.json"
    spec_text = spec_path.read_text(encoding="utf-8")
    assert "not-a-real-value" not in spec_text
    stored_env = json.loads(spec_text)["env"]
    assert "FAKE_SERVICE_TOKEN" not in stored_env
    assert "FAKE_APIKEY" not in stored_env
    assert stored_env["EXPLICIT_CLIENT_TOKEN"] == "present"
    assert stored_env["GOALFLIGHT_REMOTE_CI_TEST_PROTOCOL"] == "kept"
    assert stat.S_IMODE(spec_path.stat().st_mode) == 0o600

    git_wrapper_dir = tmp_path / "git-wrapper"
    git_wrapper_dir.mkdir()
    git_probe = tmp_path / "git-environment-probe"
    git_wrapper = git_wrapper_dir / "git"
    git_wrapper.write_text(
        "#!/bin/sh\n"
        "credential_present=false\n"
        "[ -n \"${FAKE_SERVICE_TOKEN:-}\" ] && credential_present=true\n"
        "[ -n \"${FAKE_APIKEY:-}\" ] && credential_present=true\n"
        "author_present=false\n"
        "[ \"${GIT_AUTHOR_NAME:-}\" = remote-ci-test-author ] && author_present=true\n"
        f"printf '%s %s\\n' \"$credential_present\" \"$author_present\" >> {str(git_probe)!r}\n"
        "exit 0\n",
        encoding="utf-8",
    )
    git_wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", str(git_wrapper_dir) + os.pathsep + original_path)
    probe_env = os.environ.copy()
    probe_env["PYTHONPATH"] = str(ROOT / "scripts") + os.pathsep + probe_env.get("PYTHONPATH", "")
    probe = subprocess.run(
        [sys.executable, "-c",
         "import os,goalflight_remote_ci_node as n; "
         "n._scrub_process_environment(); "
         "assert 'FAKE_SERVICE_TOKEN' not in os.environ; "
         "assert 'FAKE_APIKEY' not in os.environ; "
         "assert os.environ.get('GIT_AUTHOR_NAME') == 'remote-ci-test-author'; "
         "assert os.environ.get('GOALFLIGHT_REMOTE_CI_TEST_PROTOCOL') == 'kept'; "
         "raise SystemExit(n._run_setup(['git','--version']).returncode)"],
        env=probe_env, capture_output=True, text=True,
    )
    assert probe.returncode == 0, probe.stderr
    assert git_probe.read_text(encoding="utf-8").splitlines() == ["false true"]


def test_flock_token_released_by_sigkill_of_node_holder(node_env):
    config, executor, runner, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    waiting = enqueue(node, "request-2")
    assert node.call("status", **key(waiting))["state"] == "queued"
    os.kill(int(held["remote_run"]["pid"]), signal.SIGKILL)
    admitted = wait_state(node, waiting, {"admitted"})
    assert admitted["token_index"] == held["token_index"]


def test_shared_fifo_between_project_daemons_and_stale_ticket_cleanup(node_env):
    config, executor, runner, node = node_env
    first = wait_state(node, enqueue(node, "holder"), {"admitted"})
    # Distinct controller configs/project queues share the same node authority.
    other = RemoteRunner(replace(config, queue_dir=config.queue_dir / "project-b"), executor=executor).nodes["box-a"]
    stale = enqueue(node, "stale")
    # queued identity is written asynchronously, so wait for its incarnation.
    deadline = time.monotonic() + 5
    while not stale.get("remote_run") and time.monotonic() < deadline:
        stale = node.call("status", **key(stale))
    os.kill(int(stale["remote_run"]["pid"]), signal.SIGKILL)
    older = enqueue(node, "zzz-older")
    younger = enqueue(other, "aaa-younger")
    assert older["ticket"] < younger["ticket"]
    cancel_admitted(node, first)
    wait_state(node, older, {"admitted"})
    assert other.call("status", **key(younger))["state"] == "queued"
    cancel_admitted(node, older)
    younger_admitted = wait_state(other, younger, {"admitted"})
    cancel_admitted(other, younger_admitted)
    wait_state(other, younger_admitted, {"released"})


def test_unsafe_load_and_live_caps_do_not_admit(node_env):
    config, executor, runner, node = node_env
    executor.load1 = 21
    executor.cpu_busy_fraction = 0.0
    load_only = enqueue(node, "load-only-high")
    assert wait_state(node, load_only, {"admitted"})["sample"]["cpu_busy_fraction"] == 0.0
    cancel_admitted(node, load_only)
    wait_state(node, load_only, {"released"})

    executor.cpu_busy_fraction = 0.99
    executor.load1 = 3
    cpu_only = enqueue(node, "cpu-only-high")
    assert wait_state(node, cpu_only, {"admitted"})["sample"]["cpu_busy_fraction"] == 0.99
    cancel_admitted(node, cpu_only)
    wait_state(node, cpu_only, {"released"})

    executor.load1 = 41
    saturated = enqueue(node, "both-signals-high")
    time.sleep(0.05)
    assert node.call("status", **key(saturated))["state"] == "queued"
    node.call("release", **key(saturated))
    wait_state(node, saturated, {"released"})

    (executor.root / "admission" / "caps.json").write_text(json.dumps({"p_cores": 2}))
    limited = enqueue(node, "limited")
    time.sleep(0.05)
    assert node.call("status", **key(limited))["state"] == "queued"
    node.call("release", **key(limited))
    wait_state(node, limited, {"released"})
    (executor.root / "admission" / "caps.json").write_text(json.dumps({"p_cores": 4}))
    executor.load1 = 3
    executor.cpu_busy_fraction = 0.99
    admitted = enqueue(node, "admitted-with-headroom")
    assert wait_state(node, admitted, {"admitted"})["sample"]["load1"] == 3
    cancel_admitted(node, admitted)
    wait_state(node, admitted, {"released"})


@pytest.mark.parametrize(
    ("load1", "busy", "should_admit"),
    [
        (55.999, 0.95, True),  # Just below 2x 28 physical cores.
        (56, 0.949, True),     # Busy just below the 95% threshold.
        (56, 0.95, False),     # Both thresholds are inclusive.
        (40, 0.93, True),      # High load still has CPU headroom.
    ],
)
def test_node_saturation_threshold_boundaries(node_env, load1, busy, should_admit):
    config, executor, _, _ = node_env
    box = replace(config.boxes["box-a"], p_cores=28)
    config = replace(config, boxes={**config.boxes, "box-a": box})
    node = RemoteRunner(config, executor=executor).nodes["box-a"]
    executor.load1 = load1
    executor.cpu_busy_fraction = busy
    queued = enqueue(node, f"saturation-{load1}-{busy}")
    policy = json.loads((executor.root / "admission" / "policy.json").read_text())
    assert set(policy) == {"p_cores", "token_pool_size"}

    if should_admit:
        admitted = wait_state(node, queued, {"admitted"})
        cancel_admitted(node, admitted)
        wait_state(node, admitted, {"released"})
    else:
        time.sleep(0.05)
        assert node.call("status", **key(queued))["state"] == "queued"
        node.call("release", **key(queued))
        wait_state(node, queued, {"released"})


def test_health_enqueue_and_holder_wait_spawn_no_hotpath_cli(node_env):
    _config, executor, _runner, node = node_env
    held = wait_state(node, enqueue(node, "hotpath-holder"), {"admitted"})
    executor.forbid_hotpath_cli = True
    try:
        health = node.call("health")
        assert health["status"] == "healthy"
        waiting = enqueue(node, "hotpath-waiter")
        assert wait_state(node, waiting, {"queued"})["state"] == "queued"
        time.sleep(0.05)
        assert node.call("status", **key(waiting))["state"] == "queued"
    finally:
        executor.forbid_hotpath_cli = False
        cancel_admitted(node, held)
        wait_state(node, held, {"released"})
    node.call("release", **key(waiting))
    wait_state(node, waiting, {"released"})


def test_client_and_node_saturation_constants_match():
    import goalflight_remote_ci_node as node

    assert ci.SATURATION_LOAD_FACTOR == node.SATURATION_LOAD_FACTOR == 2
    assert ci.SATURATION_BUSY_FRACTION == node.SATURATION_BUSY_FRACTION == 0.95


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_run_persists_identity_before_start_and_receipt_is_measured(node_env, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_REMOTE_CI_REMOTE_START_TOKEN", "fixture-start-value")
    config, executor, runner, node = node_env
    caller_env = {"TEST_WORKERS": "4"}
    receipt_metadata = {
        "dispatch_id": "dispatch-ci-1",
        "controller_label": "alpha-main",
    }
    receipt = (FIXTURES / "receipt-pass.json").read_text().replace("ci-worker.example.invalid", "measured-node")
    config = replace(config, runner=replace(config.runner, command=(
        sys.executable, "-c", "import os; assert os.environ['GOALFLIGHT_REMOTE_CI_REMOTE_PID']; "
        "assert 'GOALFLIGHT_REMOTE_CI_LEASE_RECORD_JSON' not in os.environ; "
        "assert 'GOALFLIGHT_REMOTE_CI_LEASE_TOKEN' not in os.environ; "
        "assert 'GOALFLIGHT_REMOTE_CI_REMOTE_START_TOKEN' not in os.environ; "
        "assert os.environ['TEST_WORKERS']=='4'; "
        "assert 'GOALFLIGHT_DISPATCH_ID' not in os.environ; "
        "assert 'GOALFLIGHT_CONTROLLER_LABEL' not in os.environ; "
        "import base64;print(base64.b64decode(" + repr(base64.b64encode(receipt.encode()).decode()) + ").decode())")))
    runner = RemoteRunner(config, executor=executor)
    def before(payload):
        if payload["operation"] == "start":
            mirror = config.state_dir / "runs" / "request-1-candidate.json"
            assert not mirror.exists()
            durable = json.loads((Path(payload["run_dir"]) / "lease.json").read_text())
            assert durable["remote_run"]["pid"]
            assert durable["remote_run"]["start_token"]
            assert durable["remote_run"]["run_dir"] == payload["run_dir"]
    executor.before = before
    outcome = runner.run_arm(replace(
        pool_spec(), caller_env=caller_env, receipt_metadata=receipt_metadata,
    ))
    assert outcome.status == "green"
    assert outcome.receipt.hostname == "measured-node"
    metadata = outcome.receipt.to_dict()
    assert metadata["dispatch_id"] == "dispatch-ci-1"
    assert metadata["controller_label"] == "alpha-main"
    assert len(metadata["command_sha"]) == 64
    parsed_receipt = parse_receipt(metadata)
    assert parsed_receipt.to_dict()["dispatch_id"] == "dispatch-ci-1"
    assert parsed_receipt.metadata["cwd_relative"] == ""
    assert parsed_receipt.metadata["caller_env_sha256"] == ci._environment_sha256(caller_env)
    assert parsed_receipt.metadata["box_env_sha256"] == ci._environment_sha256(config.boxes["box-a"].env)
    assert executor.calls.index("enqueue") < executor.calls.index("start")
    assert outcome.to_dict()["lease"]["lease_token"]


def test_post_enqueue_and_verification_status_use_full_transport_budget(
    tmp_path, monkeypatch,
):
    config = _green_config(_config(tmp_path, token_pool_size=1))
    config = replace(
        config, admission=replace(config.admission, max_wait_seconds=0.1),
    )
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    node = runner.nodes["box-a"]
    clock = [100.0]
    admission_deadline = 100.1
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        runner, "choose_box", lambda requested=None, **_kwargs:
        ci.BoxPlacement(requested or "box-a", "measured-node", "192.0.2.10"),
    )

    receipt = (FIXTURES / "receipt-pass.json").read_text(encoding="utf-8").replace(
        "ci-worker.example.invalid", "measured-node",
    )
    run_dir = str(tmp_path / "remote-run")
    admitted_record = {
        "run_directory": run_dir,
        "lease_token": "lease-token",
        "lease_id": "lease-id",
        "measured_hostname": "measured-node",
        "destination_address": "192.0.2.10",
        "owner_identity": "owner-identity",
        "state": "admitted",
        "sample": {"hostname": "measured-node", "self_cap": 4},
        "slot": str(tmp_path / "slot"),
        "checkout_dir": str(tmp_path / "slot"),
        "token_index": "0",
    }
    queued_record = {
        "run_directory": run_dir,
        "lease_token": "lease-token",
        "lease_id": "lease-id",
        "measured_hostname": "measured-node",
        "destination_address": "192.0.2.10",
        "owner_identity": "owner-identity",
        "state": "queued",
    }
    started = False
    pre_start_statuses = 0
    operations = []
    enqueue_waits = []
    enqueue_transport_timeouts = []
    status_transport_timeouts = []

    def call(operation, **kwargs):
        nonlocal pre_start_statuses, started
        operations.append(operation)
        if operation == "enqueue":
            enqueue_waits.append(kwargs.get("queue_wait_seconds"))
            enqueue_transport_timeouts.append(kwargs.get("_transport_timeout"))
            clock[0] = admission_deadline + 1
            return dict(queued_record)
        if operation == "start":
            started = True
            clock[0] = admission_deadline + 1
            return {"status": "started"}
        if operation == "status":
            status_transport_timeouts.append(kwargs.get("_transport_timeout"))
            if not started:
                pre_start_statuses += 1
                return {**admitted_record, "result": None}
            return {
                "state": "released",
                "holder_alive": True,
                "measured_hostname": "measured-node",
                "destination_address": "192.0.2.10",
                "remote_run": {
                    "host": "measured-node",
                    "address": "192.0.2.10",
                    "pid": "123", "start_token": "token", "run_dir": run_dir,
                    "lease_id": "lease-id", "lease_token": "lease-token",
                },
                "sample": {"hostname": "measured-node"},
                "result": {
                    "status": "completed", "exit_known": True,
                    "command_started": True, "returncode": 0,
                    "streams": {
                        "stdout": {"tail": {"text": receipt, "truncated": False}},
                        "stderr": {"tail": {"text": "", "truncated": False}},
                    },
                },
            }
        if operation == "release":
            return {"status": "releasing"}
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(node, "call", call)

    result = ci.run_remote_command({
        "request_id": "long-status-verification",
        "box": "box-a",
        "candidate_sha": "b" * 40,
        "head_sha": "a" * 40,
        "snapshot_sha": "b" * 40,
        "dirty": False,
        "command_id": "heavy-gate",
        "command": [sys.executable, "-c", "pass"],
        "route_reason": "heavy-command-allowlist",
        "caller_env": {},
        "_admission_deadline": admission_deadline,
    }, runner)

    assert clock[0] > admission_deadline
    assert started
    assert result["status"] == "GREEN"
    assert result["candidate"]["status"] == "green"
    assert enqueue_waits == [pytest.approx(config.admission.max_wait_seconds)]
    assert enqueue_transport_timeouts == [pytest.approx(
        enqueue_waits[0],
    )]
    assert enqueue_transport_timeouts[0] <= admission_deadline - 100.0
    assert status_transport_timeouts == [
        ci.REMOTE_STATUS_TIMEOUT_SECONDS,
        ci.REMOTE_STATUS_TIMEOUT_SECONDS,
    ]
    assert operations[:3] == ["enqueue", "status", "start"]
    assert "release" not in operations


def test_late_enqueue_withdraws_when_deadline_status_is_still_queued(tmp_path, monkeypatch):
    config = _green_config(_config(tmp_path, token_pool_size=1))
    config = replace(
        config, admission=replace(config.admission, max_wait_seconds=0.1),
    )
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    node = runner.nodes["box-a"]
    clock = [100.0]
    admission_deadline = 100.1
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        runner, "choose_box", lambda requested=None, **_kwargs:
        ci.BoxPlacement(requested or "box-a", "measured-node", "192.0.2.10"),
    )
    run_dir = str(tmp_path / "remote-run")
    queued_record = {
        "run_directory": run_dir,
        "lease_token": "lease-token",
        "lease_id": "lease-id",
        "measured_hostname": "measured-node",
        "destination_address": "192.0.2.10",
        "owner_identity": "owner-identity",
        "state": "queued",
    }
    operations = []

    def call(operation, **_kwargs):
        operations.append(operation)
        if operation == "enqueue":
            clock[0] = admission_deadline + 1
            return dict(queued_record)
        if operation == "status":
            return {**queued_record, "result": None}
        if operation == "release":
            return {"status": "releasing"}
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(node, "call", call)
    outcome = runner.run_arm(spec("late-queued"), admission_deadline=admission_deadline)

    assert outcome.status == "capacity"
    assert operations[:3] == ["enqueue", "status", "release"]
    assert "start" not in operations


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_crash_reaper_reads_node_identity_without_local_running_record(node_env, monkeypatch):
    config, executor, runner, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    start(node, held)
    running = wait_state(node, held, {"running"})
    assert not (config.state_dir / "runs").exists()
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: False)
    results = runner.reap()
    assert results[0]["status"] == "cancelled"
    final = node.call("status", **key(held))
    assert not final["holder_alive"]
    assert final["remote_run"] == running["remote_run"]
    assert node.call("health")["tokens"]["in_use"] == 0


@pytest.mark.parametrize("unknown", ["start_token", "pid", "run_dir"])
def test_cancel_refuses_unproven_identity(node_env, unknown):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    identity = dict(held["remote_run"], **{unknown: "wrong"})
    with pytest.raises(ci.RemoteCIError, match="identity"):
        node.call("cancel", **key(held), identity=identity,
                  expected_owner=RemoteRunner._owner())
    assert node.call("health")["tokens"]["in_use"] == 1


# Round 3 removed reattach and request dedupe: an ambiguous outcome is rerun
# locally, so reattach-only ownership-transfer cases no longer apply. Cancel
# still requires the current owner, covered by test_cancel_requires_expected_owner.
def test_reaper_retains_unknown_owner(node_env, monkeypatch):
    _, executor, runner, node = node_env
    wait_state(node, enqueue(node), {"admitted"})
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: None)
    assert runner.reap()[0]["status"] == "unknown"
    assert "cancel" not in executor.calls


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_receipt_with_alias_instead_of_measured_hostname_is_red(node_env, monkeypatch):
    config, executor, _, _ = node_env
    clock = {"now": 0.0}
    monkeypatch.setattr(ci, "time", SimpleNamespace(
        monotonic=lambda: clock["now"],
        time=lambda: 1_000.0 + clock["now"],
        sleep=lambda seconds: clock.__setitem__("now", clock["now"] + seconds),
    ))
    encoded = base64.b64encode((FIXTURES / "receipt-pass.json").read_bytes()).decode()
    config = replace(config, runner=replace(config.runner, command=(
        sys.executable, "-c", "import base64;print(base64.b64decode(" + repr(encoded) + ").decode())")))
    outcome = RemoteRunner(
        config, executor=executor,
        sleeper=lambda seconds: clock.__setitem__("now", clock["now"] + seconds),
    ).run_arm(pool_spec())
    assert outcome.status == "red"
    assert "receipt invalid" in outcome.error
    assert "measured node" in outcome.error


def test_health_counts_distinct_token_locks(node_env):
    config, executor, _, _ = node_env
    other_root = executor.root.parent / "two-token-node"
    other_executor = ScriptedExecutor(other_root)
    box = replace(config.boxes["box-a"], token_pool_size=2, managed_run_directory=other_root)
    config = replace(config, boxes={"box-a": box})
    node = RemoteRunner(config, executor=other_executor).nodes["box-a"]
    try:
        wait_state(node, enqueue(node), {"admitted"})
        assert node.call("health")["tokens"] == {"total": 2, "free": 1, "in_use": 1}
    finally:
        other_executor.close(config)


def test_box_choice_uses_headroom_then_spreads_ties(tmp_path, monkeypatch):
    raw = _raw_config(tmp_path)
    second = dict(raw["boxes"]["box-a"])
    second.update(host="worker-b.example.invalid", expected_hostname="measured-b",
                  managed_run_directory=str(tmp_path / "node-b"))
    raw["boxes"]["box-b"] = second
    path = tmp_path / "two-boxes.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    samples = {
        "box-a": {"hostname": "measured-node", "load1": 15, "cpu_busy_fraction": 0.8},
        "box-b": {"hostname": "measured-b", "load1": 2, "cpu_busy_fraction": 0.2},
    }

    def health(node, operation, **kwargs):
        assert operation == "health"
        return {"load": samples[node.box.name], "tokens": {"free": 28}}

    monkeypatch.setattr(ci.RemoteNode, "call", health)
    runner = RemoteRunner(config, executor=lambda *args, **kwargs: None)
    assert runner.choose_box() == "box-b"
    samples["box-a"].update(load1=2, cpu_busy_fraction=0.2)
    assert runner.choose_box() == "box-a"
    assert runner.choose_box() == "box-b"


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_box_choice_prefers_free_project_seats_over_lower_load(
    tmp_path, monkeypatch, fallback,
):
    raw = _raw_config(tmp_path, token_pool_size=2)
    template = dict(raw["boxes"].pop("box-a"))
    raw["fallback"] = fallback
    box_inputs = (
        ("ci-gate", "ci-measured", 1),
        ("studio-one", "studio-one-measured", 2),
        ("studio-two", "studio-two-measured", 2),
    )
    for name, hostname, max_seats in box_inputs:
        box = dict(template)
        box.update(
            host=f"{name}.example.invalid",
            expected_hostname=hostname,
            managed_run_directory=str(tmp_path / name),
            max_concurrent_seats=max_seats,
        )
        raw["boxes"][name] = box
    path = tmp_path / "project-seat-placement.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    samples = {
        "ci-gate": {"hostname": "ci-measured", "load1": 0.1,
                     "cpu_busy_fraction": 0.1},
        "studio-one": {"hostname": "studio-one-measured", "load1": 2.0,
                       "cpu_busy_fraction": 0.34},
        "studio-two": {"hostname": "studio-two-measured", "load1": 3.0,
                       "cpu_busy_fraction": 0.66},
    }
    leases = {
        "ci-gate": [
            {"repo": config.repo, "state": "running", "token_index": 0},
            *({"repo": config.repo, "state": "queued"} for _ in range(6)),
        ],
        "studio-one": [],
        "studio-two": [],
    }

    def call(node, operation, **kwargs):
        if operation == "health":
            return {
                "status": "healthy",
                "load": samples[node.box.name],
                "tokens": {"free": 27},
            }
        if operation == "list":
            assert kwargs["repo"] == config.repo
            assert kwargs["active_only"] is True
            return leases[node.box.name]
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(ci.RemoteNode, "call", call)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)

    assert runner.choose_box() == "studio-one"


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_box_choice_skips_low_disk_and_rechecks_for_readmission(
    tmp_path, monkeypatch, fallback,
):
    raw = _raw_config(tmp_path, token_pool_size=2)
    template = dict(raw["boxes"].pop("box-a"))
    raw["fallback"] = fallback
    for name, hostname in (("box-a", "measured-a"), ("box-b", "measured-b")):
        box = dict(template)
        box.update(
            host=f"{name}.example.invalid",
            expected_hostname=hostname,
            managed_run_directory=str(tmp_path / name),
        )
        raw["boxes"][name] = box
    raw["boxes"]["box-a"]["min_free_gib"] = 55
    path = tmp_path / "disk-floor-placement.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    disk = {"box-a": 54.9, "box-b": 20.0}
    load = {"box-a": 0.1, "box-b": 2.0}

    def call(node, operation, **_kwargs):
        if operation == "health":
            return {
                "status": "healthy",
                "free_disk_gib": disk[node.box.name],
                "load": {
                    "hostname": node.box.expected_hostname,
                    "load1": load[node.box.name],
                    "cpu_busy_fraction": 0.1,
                },
                "tokens": {"free": 1},
            }
        if operation == "list":
            return []
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(ci.RemoteNode, "call", call)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)

    assert runner.choose_box() == "box-b"
    disk["box-a"] = 55
    assert runner.choose_box() == "box-a"


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_box_choice_without_disk_floor_keeps_low_disk_box_eligible(
    tmp_path, monkeypatch, fallback,
):
    raw = _raw_config(tmp_path)
    raw["fallback"] = fallback
    path = tmp_path / "default-disk-floor.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    assert config.boxes["box-a"].min_free_gib is None

    def call(_node, operation, **_kwargs):
        if operation == "health":
            return {
                "status": "healthy",
                "free_disk_gib": 0.01,
                "load": {
                    "hostname": "measured-node", "load1": 0.1,
                    "cpu_busy_fraction": 0.1,
                },
                "tokens": {"free": 1},
            }
        if operation == "list":
            return []
        raise AssertionError(f"unexpected remote operation: {operation}")

    monkeypatch.setattr(ci.RemoteNode, "call", call)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)

    assert runner.choose_box() == "box-a"


@pytest.mark.parametrize("fallback", ["local", "queue"])
@pytest.mark.parametrize("with_host", [False, True])
def test_box_choice_checks_health_through_the_run_pin(
    tmp_path, monkeypatch, fallback, with_host,
):
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["remote_exec"] = ["ssh", "{host}", "{script}"]
    raw["fallback"] = fallback
    path = tmp_path / "pinned-health.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    calls = []

    def health(node, operation, **_kwargs):
        assert operation == "health"
        calls.append(node.pinned_host)
        return {
            "status": "healthy",
            "peer_address": "192.0.2.44",
            "load": {"hostname": "measured-node", "load1": 0.0,
                     "cpu_busy_fraction": 0.0},
            "tokens": {"free": 1},
        }

    monkeypatch.setattr(ci.RemoteNode, "call", health)

    placement = runner.choose_box(_with_host=with_host)

    if with_host:
        assert placement == ci.BoxPlacement("box-a", "measured-node", "192.0.2.44")
    else:
        assert placement == "box-a"
    assert calls == [None, "192.0.2.44"]


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_box_choice_rejects_unreachable_run_pin_without_host_result(
    tmp_path, monkeypatch, fallback,
):
    raw = _raw_config(tmp_path)
    raw["boxes"]["box-a"]["remote_exec"] = ["ssh", "{host}", "{script}"]
    raw["fallback"] = fallback
    path = tmp_path / "unreachable-pinned-health.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    runner = RemoteRunner(_load_fake_node_config(path), executor=lambda *_args: None)

    def health(node, operation, **_kwargs):
        assert operation == "health"
        if node.pinned_host is not None:
            raise ci.RemoteTransportError("pinned route is unreachable")
        return {
            "status": "healthy",
            "peer_address": "192.0.2.44",
            "load": {"hostname": "measured-node", "load1": 0.0,
                     "cpu_busy_fraction": 0.0},
            "tokens": {"free": 1},
        }

    monkeypatch.setattr(ci.RemoteNode, "call", health)

    with pytest.raises(ci.HealthProbeUnknown, match="pinned route is unreachable"):
        runner.choose_box()


def test_health_census_checks_health_through_the_run_pin(tmp_path, monkeypatch):
    config = _config(tmp_path)
    box = replace(config.boxes["box-a"], remote_exec=("ssh", "{host}", "{script}"))
    node = type("Node", (), {
        "box": box,
        "call": lambda self, operation: {"peer_address": "192.0.2.44"},
        "with_pinned_host": lambda self, address: type("Pinned", (), {
            "call": lambda _self, operation: (_ for _ in ()).throw(
                ci.RemoteTransportError("pinned route failed")
            ),
        })(),
    })()
    monkeypatch.setattr(ci, "RemoteRunner", lambda *_args, **_kwargs: type(
        "Runner", (), {"nodes": {"box-a": node}},
    )())

    report = health_census(config)

    assert report["boxes"][0]["status"] == "unknown"
    assert "pinned route failed" in report["boxes"][0]["error"]


def test_box_choice_accepts_node_without_gui_session(tmp_path, monkeypatch):
    raw = _raw_config(tmp_path)
    path = tmp_path / "headless-box.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    runner = RemoteRunner(config, executor=lambda *args, **kwargs: None)
    calls = []

    def health(node, operation, **_kwargs):
        assert operation == "health"
        calls.append(node.box.name)
        return {
            "status": "healthy", "gui_session_exists": None,
            "load": {"hostname": "measured-node", "load1": 0.0,
                     "cpu_busy_fraction": 0.0},
            "tokens": {"free": 1},
        }

    for node in runner.nodes.values():
        monkeypatch.setattr(node, "call", lambda operation, _node=node, **kwargs:
                            health(_node, operation, **kwargs))

    assert runner.choose_box() == "box-a"
    assert calls == ["box-a"]


def test_box_choice_uses_saturation_when_another_box_health_is_unknown(
    tmp_path, monkeypatch,
):
    raw = _raw_config(tmp_path)
    template = dict(raw["boxes"]["box-a"])
    for name in ("box-b", "box-c"):
        box = dict(template)
        box.update(
            host=f"{name}.example.invalid",
            expected_hostname=f"measured-{name}",
            managed_run_directory=str(tmp_path / name),
        )
        raw["boxes"][name] = box
    path = tmp_path / "mixed-health.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    runner = RemoteRunner(config, executor=lambda *_: None)

    def health(node, _operation, **_kwargs):
        if node.box.name == "box-a":
            return {"status": "unknown", "reason": "probe-unreachable"}
        return {
            "status": "healthy",
            "load": {
                "hostname": node.box.expected_hostname,
                "load1": 100.0,
                "cpu_busy_fraction": 0.99,
            },
            "tokens": {"free": 1},
        }

    for node in runner.nodes.values():
        monkeypatch.setattr(node, "call", lambda operation, _node=node, **kwargs:
                            health(_node, operation, **kwargs))

    with pytest.raises(ci.HealthProbeUnknown, match="box-b: saturated") as raised:
        runner.choose_box()
    assert "box-a: health-unknown (probe-unreachable)" in str(raised.value)


def test_box_choice_treats_reached_unhealthy_box_as_known_with_unknown_sibling(
    tmp_path, monkeypatch,
):
    raw = _raw_config(tmp_path)
    second = dict(raw["boxes"]["box-a"])
    second.update(
        host="box-b.example.invalid",
        expected_hostname="measured-b",
        managed_run_directory=str(tmp_path / "box-b"),
    )
    raw["boxes"]["box-b"] = second
    path = tmp_path / "unknown-and-unhealthy.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    runner = RemoteRunner(config, executor=lambda *_: None)

    def health(node, _operation, **_kwargs):
        if node.box.name == "box-a":
            return {"status": "unknown", "reason": "probe-unreachable"}
        return {"status": "unhealthy", "reason": "missing-node-tools"}

    for node in runner.nodes.values():
        monkeypatch.setattr(node, "call", lambda operation, _node=node, **kwargs:
                            health(_node, operation, **kwargs))

    with pytest.raises(ci.HealthProbeUnknown, match="box-b: unhealthy") as raised:
        runner.choose_box()
    assert "box-a: health-unknown (probe-unreachable)" in str(raised.value)


def test_box_choice_does_not_treat_missing_gui_domain_as_unknown(node_env, monkeypatch):
    _config_value, _executor, runner, node = node_env
    monkeypatch.setattr(node, "call", lambda *_args, **_kwargs: {
        "status": "healthy", "gui_session_exists": None,
        "load": {"hostname": "measured-node", "load1": 0.0,
                 "cpu_busy_fraction": 0.0},
        "tokens": {"free": 1},
    })

    assert runner.choose_box() == "box-a"


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_lost_launch_response_requires_local_fallback_and_cancels_best_effort(node_env):
    """An uncertain start has no remote verdict; do not reattach and reuse it."""
    config, executor, _, node = node_env
    config = replace(config, runner=replace(config.runner,
        command=(sys.executable, "-c", "import time;time.sleep(.3)")))
    def losing_executor(argv, env, timeout, input_data=None, input_stream=None):
        result = executor(
            argv, env, timeout, input_data=input_data, input_stream=input_stream
        )
        if (
            input_data is None
            and input_stream is None
            and executor.calls
            and executor.calls[-1] == "start"
        ):
            return CommandResult(2, stderr="lost response")
        return result
    runner = RemoteRunner(config, executor=losing_executor)
    try:
        outcome = runner.run_arm(pool_spec())
    except ci.AmbiguousRemoteError as exc:
        assert "no clean verified outcome" in str(exc)
    else:
        pytest.fail(
            "expected an ambiguous start; "
            f"got {outcome.status}: {outcome.error}; calls={executor.calls}"
        )
    assert executor.calls.count("start") == 1
    assert "cancel" in executor.calls
    deadline = time.monotonic() + 5
    while node.call("health")["tokens"]["in_use"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert node.call("health")["tokens"]["in_use"] == 0


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_duplicate_start_cannot_execute_twice(node_env):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    start(node, held)
    with pytest.raises(ci.RemoteCIError, match="already started|does not hold admission"):
        start(node, held)


def test_release_on_admitted_lease_withdraws_before_start(node_env):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    released = node.call("release", **key(held))
    assert released == {"status": "releasing"}
    assert (Path(held["run_directory"]) / "release.json").exists()
    assert not (Path(held["run_directory"]) / "command.json").exists()
    assert wait_state(node, held, {"released"})["state"] == "released"


def test_cordon_refuses_new_admission_without_withdrawing_existing_lease(node_env):
    _config_value, _executor, _runner, node = node_env
    admitted = wait_state(node, enqueue(node, "before-cordon"), {"admitted"})

    cordon = node.call(
        "cordon", reason="maintenance", by="test-owner",
        expected_hostname=node.box.expected_hostname,
    )
    assert cordon["status"] == "cordoned"
    refused = enqueue(node, "after-cordon")
    assert refused["result"]["status"] == "capacity-refused"
    assert refused["result"]["reason"] == "cordoned"

    still_admitted = node.call("status", **key(admitted))
    assert still_admitted["state"] == "admitted"
    assert still_admitted.get("result") is None


def test_admitted_work_finishes_with_cordon_marker(tmp_path, monkeypatch):
    """A completed workload can release its seat while the box stays cordoned."""
    import builtins
    import goalflight_remote_ci_node as node

    node, managed, run, _remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    marker_file = tmp_path / "home" / ".goal-flight" / "remote-ci-cordon.json"
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_CORDON_FILE", str(marker_file), raising=False,
    )
    node._write_cordon_marker({
        "schema": "goalflight.remote-ci.cordon.v1",
        "reason": "maintenance", "by": "test-owner", "at": "2026-11-11T00:00:00Z",
    })

    completed = subprocess.run(
        [sys.executable, "-c", "print('finished')"],
        capture_output=True, text=True, check=False, timeout=5,
    )
    assert completed.returncode == 0
    (run / "stdout").write_text(completed.stdout, encoding="utf-8")
    (run / "stderr").write_text(completed.stderr, encoding="utf-8")
    result = {
        "returncode": completed.returncode, "timed_out": False,
        "status": "completed", "command_started": True,
    }
    state = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    state.update(
        state="running", release_reason="completed", pending_result=result,
        command_started=True, launch_submitted=False, launch_label="",
        workload_pid=None, token_index=0,
    )
    state.pop("holder_coalition_id", None)
    state.pop("holder_coalition_boot_session", None)
    state.pop("identity_status", None)
    (run / "command-started").touch()
    (run / "result.json").unlink()
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])

    node._release_holder(managed / "admission", run, state, token=None)

    final_lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    final_result = json.loads((run / "result.json").read_text(encoding="utf-8"))
    assert final_lease["state"] == "released"
    assert final_result["status"] == "completed"
    assert final_result["returncode"] == 0
    assert marker_file.is_file()
    assert json.loads(marker_file.read_text(encoding="utf-8"))["reason"] == "maintenance"


def test_cordon_status_includes_work_from_multiple_projects(node_env):
    config, executor, _runner, node = node_env
    other_project = replace(config, repo="ex2")
    other_node = RemoteRunner(other_project, executor=executor).nodes["box-a"]
    managed = node.box.managed_run_directory
    rows = []
    for lease_id, repo, state in (
        ("goal-flight-run", "goal-flight", "running"),
        ("ex2-run", "ex2", "draining"),
    ):
        run = managed / "runs" / lease_id
        run.mkdir(parents=True)
        row = {
            "lease_id": lease_id, "lease_token": lease_id,
            "box": "box-a", "managed_run_directory": str(managed),
            "run_directory": str(run), "request_id": lease_id,
            "arm": "candidate", "repo": repo, "state": state,
        }
        (run / "lease.json").write_text(json.dumps(row), encoding="utf-8")
        rows.append(row)

    node.call(
        "cordon", reason="maintenance", by="test-owner",
        expected_hostname=node.box.expected_hostname,
    )
    status = other_node.call("cordon-status")

    assert status["status"] == "cordoned"
    assert status["reason"] == "maintenance"
    assert status["empty"] is False
    assert status["in_flight_count"] == 2
    assert {row["repo"] for row in status["in_flight"]} == {"goal-flight", "ex2"}


def test_cordon_marker_survives_restart_and_uncordon_restores_admission(node_env):
    config, executor, _runner, node = node_env
    node.call(
        "cordon", reason="maintenance", by="test-owner",
        expected_hostname=node.box.expected_hostname,
    )
    restarted_node = RemoteRunner(config, executor=executor).nodes["box-a"]

    assert executor.cordon_file.is_file()
    cordoned_health = restarted_node.call("health")
    assert cordoned_health["cordoned"] is True
    assert cordoned_health["status"] == "unknown"
    assert cordoned_health["reason"] == "cordoned"
    assert health_census(config, executor=executor)["boxes"][0]["status"] == "cordoned"
    assert restarted_node.call("cordon-status")["reason"] == "maintenance"

    restored = ci.uncordon_box(config, "box-a", executor=executor)
    assert restored["status"] == "uncordoned"
    assert not executor.cordon_file.exists()
    admitted = wait_state(restarted_node, enqueue(restarted_node, "after-uncordon"),
                          {"admitted"})
    assert admitted["state"] == "admitted"
    restarted_node.call("release", **key(admitted))
    assert wait_state(restarted_node, admitted, {"released"})["state"] == "released"


def test_cordon_cli_refuses_hostname_mismatch(node_env):
    config, executor, _runner, _node = node_env
    executor.hostname = "wrong-studio"

    with pytest.raises(ci.RemoteCIError, match="hostname mismatch"):
        ci.cordon_box(config, "box-a", "maintenance", executor=executor)

    assert not executor.cordon_file.exists()
    assert "cordon" not in executor.calls


def test_cordon_and_uncordon_do_not_wait_for_a_project_drain(node_env, monkeypatch):
    config, executor, _runner, _node = node_env
    other_project = replace(config, repo="ex2")
    monkeypatch.setattr(ci, "DRAIN_CLIENT_WAIT_TIMEOUT_SECONDS", 0.05)

    with ci._drain_file_lock(
        config, exclusive=True, deadline=time.monotonic() + 1,
    ):
        cordoned = ci.cordon_box(
            other_project, "box-a", "maintenance", executor=executor,
        )
        restored = ci.uncordon_box(other_project, "box-a", executor=executor)

    assert cordoned["status"] == "cordoned"
    assert restored["status"] == "uncordoned"


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_node_runs_command_in_forwarded_working_directory(node_env):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    cwd = Path(held["slot"]) / "nested"
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c",
                 "import os;assert os.path.isfile('included.txt');print(os.getcwd())"],
        "env": _source_bundle_env(held), "timeout": 10, "cwd": str(cwd),
    })
    deadline = time.monotonic() + 10
    current = None
    while time.monotonic() < deadline:
        current = node.call("status", **key(held))
        if current.get("result") is not None:
            break
        time.sleep(0.02)
    assert current is not None and current.get("result") is not None
    assert current["result"]["status"] == "completed"
    assert current["result"]["streams"]["stdout"]["tail"]["text"].strip().startswith(str(cwd))


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_command_override_env_is_applied_on_node(node_env):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    command = {
        "argv": [sys.executable, "-c",
                 "import os;print(os.getenv('PYTHONPATH'));"
                 "print(os.getenv('EXAMPLE_DEP_ROOT', 'absent'));"
                 "print(os.getenv('EXAMPLE_DEP_EXTRACT_ROOT', 'absent'))"],
        "env": {
            **_source_bundle_env(held),
            "PYTHONPATH": "box-path",
            "EXAMPLE_DEP_ROOT": "/box/ex2",
            "EXAMPLE_DEP_EXTRACT_ROOT": "/box/extract",
            "GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED": "0",
            "GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID": "example-command-isolated",
        },
        "env_set": {"PYTHONPATH": "src"},
        "env_unset": ["EXAMPLE_DEP_ROOT", "EXAMPLE_DEP_EXTRACT_ROOT"],
        "timeout": 10,
    }
    node.call("start", **key(held), command=command)
    deadline = time.monotonic() + 10
    current = None
    while time.monotonic() < deadline:
        current = node.call("status", **key(held))
        if current.get("result") is not None:
            break
        time.sleep(0.02)
    assert current is not None and current.get("result") is not None
    assert current["result"]["status"] == "completed"
    stdout = current["result"]["streams"]["stdout"]["tail"]["text"]
    assert stdout.splitlines()[:3] == ["src", "absent", "absent"]


def test_runner_routes_command_override_by_id_and_receipt(node_env, monkeypatch):
    config, executor, _, _ = node_env
    override_id = "example-command-isolated"
    command_override = ci.CommandOverride(
        {"PYTHONPATH": "src"},
        ("EXAMPLE_DEP_ROOT", "EXAMPLE_DEP_EXTRACT_ROOT"),
    )
    runner_config = replace(
        config.runner,
        command_overrides={override_id: command_override},
    )
    config = replace(config, runner=runner_config, profile_enabled=True)
    monkeypatch.setattr(ci, "_profile_command_files", lambda *_args, **_kwargs: ())
    seen = {}

    def capture_start(payload):
        if payload["operation"] == "start":
            seen.update(payload["command"])

    executor.before = capture_start
    runner = RemoteRunner(config, executor=executor)
    monkeypatch.setattr(
        runner, "choose_box", lambda requested=None, **_kwargs:
        ci.BoxPlacement(requested or "box-a", "measured-node", "192.0.2.10"),
    )
    node = runner.nodes["box-a"]
    original_call = node.call
    monkeypatch.setattr(
        node, "call",
        lambda operation, *args, **kwargs: (
            seen.update(kwargs["command"]) or {}
            if operation == "start" else original_call(operation, *args, **kwargs)
        ),
    )
    monkeypatch.setattr(
        runner, "_watch",
        lambda spec, *_args: ci.ArmOutcome(
            spec.arm, "completed", 0,
            ci.parse_receipt({
                "hostname": "measured-node", "status": "pass", "returncode": 0,
                "command_override_id": override_id,
            }),
        ),
    )
    run_spec = replace(
        pool_spec("override-run"),
        command=("python3", "-m", "pytest", "tests/test_one.py"),
        command_id=override_id,
    )
    outcome = runner.run_arm(run_spec)
    assert outcome.status == "completed", outcome.error
    assert seen["env"]["GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED"] == "1"
    assert seen["env"]["GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID"] == override_id
    assert seen["env_set"] == {"PYTHONPATH": "src"}
    assert seen["env_unset"] == ["EXAMPLE_DEP_ROOT", "EXAMPLE_DEP_EXTRACT_ROOT"]
    assert "profile_isolated" not in seen
    assert seen["emit_receipt"] is True
    assert outcome.receipt is not None
    assert outcome.receipt.metadata["command_override_id"] == override_id

    ordinary = replace(pool_spec("ordinary-run"), command_id="ordinary-command")
    ordinary_config = replace(config, profile_enabled=False)
    ordinary_seen = {}
    executor.before = lambda payload: ordinary_seen.update(payload["command"]) \
        if payload["operation"] == "start" else None
    ordinary_runner = RemoteRunner(ordinary_config, executor=executor)
    monkeypatch.setattr(
        ordinary_runner, "choose_box",
        lambda requested=None, **_kwargs:
        ci.BoxPlacement(requested or "box-a", "measured-node", "192.0.2.10"),
    )
    ordinary_node = ordinary_runner.nodes["box-a"]
    ordinary_call = ordinary_node.call
    monkeypatch.setattr(
        ordinary_node, "call",
        lambda operation, *args, **kwargs: (
            ordinary_seen.update(kwargs["command"]) or {}
            if operation == "start" else ordinary_call(operation, *args, **kwargs)
        ),
    )
    monkeypatch.setattr(
        ordinary_runner, "_watch",
        lambda spec, *_args: ci.ArmOutcome(spec.arm, "completed", 0, None),
    )
    ordinary_outcome = ordinary_runner.run_arm(ordinary)
    assert ordinary_outcome.status == "completed"
    assert "env_set" not in ordinary_seen
    assert "env_unset" not in ordinary_seen
    assert "GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID" not in ordinary_seen["env"]


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_timeout_cancels_node_group_and_frees_token(node_env, tmp_path, monkeypatch):
    config, executor, runner, node = node_env
    monkeypatch.setattr(ci, "_command_queue_wait_seconds", lambda *_args: 3.0)
    pidfile = tmp_path / "timeout-setsid.pid"
    command = (
        "import subprocess, time\n"
        "child = subprocess.Popen(['/bin/sleep', '20'], start_new_session=True,"
        " cwd='/', close_fds=True)\n"
        f"open({str(pidfile)!r}, 'w').write(str(child.pid))\n"
        "time.sleep(20)\n"
    )
    config = replace(config, runner=replace(config.runner, timeout_seconds=.2,
        command=(sys.executable, "-c", command)))
    result = RemoteRunner(config, executor=executor).run_arm(pool_spec())
    assert result.timed_out and result.cancelled
    child = _child_pid(pidfile)
    _wait_dead(child, node, result.lease)
    deadline = time.monotonic() + 5
    while node.call("health")["tokens"]["in_use"] and time.monotonic() < deadline:
        time.sleep(.01)
    assert node.call("health")["tokens"]["in_use"] == 0


def test_cap_policy_mismatch_fails_closed(node_env):
    config, executor, _, node = node_env
    node.call("health")
    box = replace(config.boxes["box-a"], token_pool_size=2)
    other_runner = RemoteRunner(replace(config, boxes={"box-a": box}), executor=executor)
    other = other_runner.nodes["box-a"]
    with pytest.raises(ci.RemoteCIError, match="policy differs") as raised:
        enqueue(other)
    message = str(raised.value)
    assert "p_cores" in message and "token_pool_size" in message
    assert "box policy={'p_cores': 20, 'token_pool_size': 1}" in message
    assert "request={'p_cores': 20, 'token_pool_size': 2}" in message
    assert str(config.path) in message and "box-a" in message
    assert "max_concurrent_seats is the per-project limit" in message
    assert node.call("health")["tokens"]["in_use"] == 0


def test_corrected_cap_can_list_and_reap(node_env, monkeypatch):
    config, executor, _, node = node_env
    node.call("health")
    held = wait_state(node, enqueue(node), {"admitted"})
    box = replace(config.boxes["box-a"], token_pool_size=2)
    corrected = RemoteRunner(replace(config, boxes={"box-a": box}), executor=executor)
    found = corrected.nodes["box-a"].call("list")
    assert found[0]["lease_id"] == held["lease_id"]
    with pytest.raises(ci.RemoteCIError, match="policy differs"):
        enqueue(corrected.nodes["box-a"])
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_: False)
    assert corrected.reap()[0]["status"] == "cancelled"
    deadline = time.monotonic() + 5
    while node.call("health")["tokens"]["in_use"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert node.call("health")["tokens"]["in_use"] == 0


def test_base_overlay_selection_contract(node_env):
    config, _, _, _ = node_env
    # Pair specs require the daemon's box pin before either arm is constructed.
    request = {"request_id": "r", "box": "box-a",
               "tip_sha": "a"*40, "candidate_sha": "b"*40,
               "test_files": ["tests/test_one.py"], "selection": ["tests/test_one.py", "-q"],
               "receipt_metadata": {
                   "dispatch_id": "dispatch-ci-3", "controller_label": "beta",
               }}
    base, candidate = build_pair_specs(request, config)
    assert base.overlay and not candidate.overlay
    assert base.sha == request["tip_sha"]
    assert base.box == candidate.box == "box-a"
    assert base.test_files == candidate.test_files == ("tests/test_one.py",)
    assert "--continue-on-collection-errors" in base.selection
    assert base.receipt_metadata == candidate.receipt_metadata == request["receipt_metadata"]


def test_matched_pair_pins_both_arms_to_one_box(tmp_path):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    queued = config.queue_dir / "pair-pin.json"
    queued.write_text("{}", encoding="utf-8")
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    class Runner:
        def __init__(self):
            self.config = config
            self.boxes = []

        def choose_box(self, requested=None, *, excluding=(), deadline=None):
            assert not excluding
            assert deadline is not None
            assert "box" not in json.loads(queued.read_text(encoding="utf-8"))
            return "box-a"

        def run_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            self.boxes.append(arm.box)
            return ArmOutcome(arm.arm, "green", 0, receipt)

    runner = Runner()
    result = ci.run_matched_pair({
        "request_id": "pair-pin", "project_id": config.repo, "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40, "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
    }, runner)
    assert result["status"] == "GREEN"
    assert runner.boxes == ["box-a", "box-a"]
    assert "box" not in json.loads(queued.read_text())


def _pair_test_request(request_id):
    return {
        "request_id": request_id, "kind": "gate",
        "tip_sha": "a" * 40, "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"], "selection": ["tests/test_one.py"],
        "_admission_deadline": time.monotonic() + 5,
    }


def _two_box_pair_config(tmp_path):
    raw = _raw_config(tmp_path)
    second = dict(raw["boxes"]["box-a"])
    second.update(
        host="worker-b.example.invalid", expected_hostname="measured-b",
        managed_run_directory=str(tmp_path / "node-b"),
    )
    raw["boxes"]["box-b"] = second
    path = tmp_path / "pair-placement-config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    return replace(_load_fake_node_config(path), admission_mode="blocking")


def test_resident_pair_does_not_split_after_base_placement_fails(tmp_path):
    config = _two_box_pair_config(tmp_path)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    class Runner:
        def __init__(self):
            self.config = config
            self.placements = []

        def _run_resident_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            if arm.arm == "base":
                self.placements.append(("base", arm.box))
                if arm.box_set == ("box-a",):
                    raise ci.NoHealthyBox("box-a placement failed; box-b is available")
                self.placements.append(("base", "box-b"))
                measured = replace(
                    receipt, metadata={**receipt.metadata, "box_id": "box-b"},
                )
                return ArmOutcome("base", "green", 0, measured)
            self.placements.append(("candidate", "box-a"))
            measured = replace(
                receipt, metadata={**receipt.metadata, "box_id": "box-a"},
            )
            return ArmOutcome("candidate", "green", 0, measured)

    runner = Runner()
    request = _pair_test_request("resident-pair-stays-together")
    request["_resident"] = {"arms": {"candidate": {
        "phase": "accepted", "box": "box-a", "remote_ticket_accepted": True,
    }}}

    result = ci.run_matched_pair(request, runner)

    assert result["status"] == "ERROR"
    assert ("base", "box-b") not in runner.placements
    assert ("candidate", "box-a") not in runner.placements
    assert "box-a" in result["error"] and "box-b" in result["error"]


def test_resident_pair_rejects_checkpoint_outside_pair_box_set(tmp_path):
    config = _two_box_pair_config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config.result_dir.mkdir(parents=True)

    class Runner:
        def __init__(self):
            self.config = config
            self.cancelled = []

        def choose_box(self, **_kwargs):
            pytest.fail("a mismatched resident checkpoint must not be re-placed")

        def run_arm(self, *_args, **_kwargs):
            pytest.fail("a mismatched resident checkpoint must not be resumed")

        def _run_resident_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            assert ci._request_cancelled(config, arm.request_id, arm.caller_identity)
            self.cancelled.append(arm.arm)
            return ArmOutcome(
                arm.arm, "cancelled", 130, None,
                lease={"state": "released", "result": {"status": "cancelled"}},
                cancelled=True, remote_ticket_accepted=True,
            )

    request = _pair_test_request("resident-pair-checkpoint-pin")
    request["box_set"] = ["box-b"]
    request.update(
        command=["python3", "-m", "pytest", "tests/test_one.py"],
        command_id="full-gate", repo_root=str(tmp_path),
        _pair_base_record="c" * 32,
    )
    request["_resident"] = {"arms": {"candidate": {
        "phase": "accepted", "box": "box-a", "remote_ticket_accepted": True,
        "ticket": {"run_dir": "/managed/candidate", "lease_token": "token"},
    }}}
    spool_path = config.queue_dir / "resident-pair-checkpoint-pin.json"
    spool_path.write_text(json.dumps(request), encoding="utf-8")
    request["_spool_path"] = spool_path

    runner = Runner()
    result = ci.run_matched_pair(request, runner)

    assert result["status"] == "ERROR"
    assert "box-a" in result["error"] and "box-b" in result["error"]
    assert runner.cancelled == ["candidate"]
    assert result["candidate"]["lease"]["result"]["status"] == "cancelled"
    assert (config.queue_dir / ".resident-pair-checkpoint-pin.cancel").is_file()


def test_resident_pair_cancel_pending_continues_on_next_poll(tmp_path):
    config = _two_box_pair_config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    config.result_dir.mkdir(parents=True)

    class Runner:
        def __init__(self):
            self.config = config
            self.cancel_calls = []

        def reap(self):
            return []

        def _run_resident_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            assert ci._request_cancelled(config, arm.request_id, arm.caller_identity)
            self.cancel_calls.append(arm.arm)
            return ArmOutcome(
                arm.arm, "submitted", 0, None,
                error="cancel is still pending", remote_ticket_accepted=True,
            )

    request = _pair_test_request("resident-pair-cancel-next-poll")
    request.update(project_id=config.repo, box_set=["box-b"])
    request["_resident"] = {"arms": {"candidate": {
        "phase": "accepted", "box": "box-a", "remote_ticket_accepted": True,
        "ticket": {"run_dir": "/managed/candidate", "lease_token": "token"},
    }}}
    request_path = config.queue_dir / f"{request['request_id']}.json"
    request_path.write_text(json.dumps(request), encoding="utf-8")
    runner = Runner()
    daemon = GateDaemon(config, runner=runner)

    def process_request(path):
        current = json.loads(path.read_text(encoding="utf-8"))
        current["_spool_path"] = path
        current["_admission_deadline"] = time.monotonic() + 5
        return ci.run_matched_pair(current, runner)

    daemon._process_request = process_request

    first = daemon.poll_once()
    assert first["status"] == "SUBMITTED"
    assert runner.cancel_calls == ["candidate"]
    assert request_path.is_file()

    second = daemon.poll_once()
    assert second["status"] == "SUBMITTED"
    assert runner.cancel_calls == ["candidate", "candidate"]
    assert request_path.is_file()


def test_recovered_pair_waits_when_selected_box_is_draining(tmp_path, monkeypatch):
    config = _two_box_pair_config(tmp_path)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")
    clock = [0.0]
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    class Runner:
        def __init__(self):
            self.config = config
            self.calls = []
            self.sleeps = []

        def _run_resident_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            self.calls.append((arm.arm, arm.box))
            if arm.arm == "base" and self.calls.count(("base", "box-a")) == 1:
                raise ci.NoCapacityAvailable("box-a unavailable while project drain is held")
            measured = replace(
                receipt, metadata={**receipt.metadata, "box_id": arm.box},
            )
            return ArmOutcome(arm.arm, "green", 0, measured)

        def sleeper(self, delay):
            self.sleeps.append(delay)
            clock[0] += delay

    runner = Runner()
    request = _pair_test_request("resident-pair-drain-wait")
    request["box"] = "box-a"
    request["_admission_deadline"] = 5.0
    request["_resident"] = {"arms": {"candidate": {
        "phase": "accepted", "box": "box-a", "remote_ticket_accepted": True,
    }}}

    result = ci.run_matched_pair(request, runner)

    assert result["status"] == "GREEN"
    assert runner.calls == [
        ("base", "box-a"), ("base", "box-a"), ("candidate", "box-a"),
    ]
    assert runner.sleeps


@pytest.mark.parametrize("box_set", [None, ["box-b"]])
def test_pair_candidate_waits_on_selected_box(tmp_path, box_set):
    config = _two_box_pair_config(tmp_path)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    class Runner:
        def __init__(self):
            self.config = config
            self.choices = []
            self.calls = []
            self.waited_on = None

        def choose_box(self, requested=None, *, excluding=(), deadline=None, **kwargs):
            assert deadline is not None
            self.choices.append(kwargs)
            return next(name for name in kwargs.get("box_set", config.boxes)
                        if name not in excluding)

        def run_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            self.calls.append((arm.arm, arm.box))
            if arm.arm == "candidate":
                assert arm.box_set == (arm.box,)
                self.waited_on = arm.box
                time.sleep(0.005)
            measured = replace(receipt, metadata={**receipt.metadata, "box_id": arm.box})
            return ArmOutcome(arm.arm, "green", 0, measured)

    runner = Runner()
    request = _pair_test_request("pair-waits-on-selected-box")
    if box_set is not None:
        request["box_set"] = box_set
    result = ci.run_matched_pair(request, runner)

    expected_box = box_set[0] if box_set is not None else "box-a"
    assert result["status"] == "GREEN"
    assert result["box_id"] == expected_box
    assert runner.calls == [("base", expected_box), ("candidate", expected_box)]
    assert runner.waited_on == expected_box
    assert runner.choices == ([] if box_set is not None else [{}])


@pytest.mark.parametrize("refusal", [
    ci.NoHealthyBox("box-a is cordoned"),
    ci.HealthProbeUnknown("box-a: connection refused"),
    ArmOutcome("candidate", "capacity", 75, None, error="box-a: connection refused"),
])
def test_pair_box_loss_retries_both_arms_on_replacement(tmp_path, refusal):
    config = _two_box_pair_config(tmp_path)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    class Runner:
        def __init__(self):
            self.config = config
            self.calls = []

        def choose_box(self, requested=None, *, excluding=(), deadline=None):
            del requested, deadline
            return next(name for name in ("box-a", "box-b") if name not in excluding)

        def run_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            self.calls.append((arm.arm, arm.box))
            if arm.arm == "candidate" and arm.box == "box-a":
                if isinstance(refusal, Exception):
                    raise refusal
                return refusal
            measured = replace(receipt, metadata={**receipt.metadata, "box_id": arm.box})
            return ArmOutcome(arm.arm, "green", 0, measured)

    runner = Runner()
    result = ci.run_matched_pair(_pair_test_request("pair-box-loss"), runner)

    assert result["status"] == "GREEN"
    assert result["box_id"] == "box-b"
    assert runner.calls == [
        ("base", "box-a"), ("candidate", "box-a"),
        ("base", "box-b"), ("candidate", "box-b"),
    ]


def test_pair_placement_timeout_returns_one_terminal_reason(tmp_path):
    config = _two_box_pair_config(tmp_path)
    receipt = parse_receipt(FIXTURES / "receipt-pass.json")

    class Runner:
        def __init__(self):
            self.config = config
            self.calls = []

        def choose_box(self, requested=None, *, excluding=(), deadline=None):
            return "box-a"

        def run_arm(self, arm, *, admission_deadline=None):
            assert admission_deadline is not None
            self.calls.append((arm.arm, arm.box))
            if arm.arm == "candidate":
                return ArmOutcome(
                    "candidate", "capacity", 75, None,
                    error="saturated until queue wait expires",
                    lease={"state": "released", "result": {
                        "status": "capacity-refused", "reason": "saturated",
                    }},
                )
            return ArmOutcome(arm.arm, "green", 0, receipt)

    request = _pair_test_request("pair-placement-timeout")
    request["_admission_deadline"] = time.monotonic() + 0.01
    result = ci.run_matched_pair(request, Runner())

    assert result["status"] == "ERROR"
    assert result["fallback_reason"] == "pair-not-placed"
    assert result["error"].startswith("pair not placed: no box could admit both arms within 30 s")
    assert "base" not in result and "candidate" not in result


def test_pair_summary_rejects_different_arm_hostnames(tmp_path):
    base = parse_receipt(FIXTURES / "receipt-pass.json").to_dict()
    candidate = {**base, "hostname": "other-studio", "box_id": "box-b"}
    base.update(hostname="first-studio", box_id="box-a")
    verdict = matched_pair_verdict(
        ArmOutcome("base", "green", 0, parse_receipt(base)),
        ArmOutcome("candidate", "green", 0, parse_receipt(candidate)),
    )
    summary = ci._matched_pair_summary({
        **verdict,
        "base": {"status": "green", "receipt": base},
        "candidate": {"status": "green", "receipt": candidate},
    }, tmp_path / "pair-result.json")

    assert verdict["status"] == "INVALID_EVIDENCE"
    assert summary["status"] == "INVALID_EVIDENCE"
    assert summary["box_id"] is None
    assert "first-studio" in summary["error"]
    assert "other-studio" in summary["error"]
    assert ci._remote_returncode({
        "status": "GREEN",
        "base": {"receipt": base}, "candidate": {"receipt": candidate},
    }) == ci.REMOTE_UNAVAILABLE_EXIT


def test_pair_summary_omits_test_counts_for_nonpytest_receipts(tmp_path, capsys):
    receipt = {
        "schema": ci.RECEIPT_SCHEMA,
        "hostname": "studio-a",
        "status": "pass",
        "returncode": 0,
        "box_id": "box-a",
        "stdout_path": "/runs/stdout",
        "stderr_path": "/runs/stderr",
    }
    summary = ci._matched_pair_summary({
        "status": "GREEN",
        "box_id": "box-a",
        "base": {"status": "green", "returncode": 0, "receipt": receipt},
        "candidate": {"status": "green", "returncode": 0, "receipt": receipt},
    }, tmp_path / "pair-result.json")

    assert "counts" not in summary["base"]
    assert "counts" not in summary["candidate"]

    ci._print_matched_pair_summary(summary)

    output = capsys.readouterr().out
    assert "pass=" not in output
    assert "fail=" not in output
    assert "skipped=" not in output


@pytest.mark.parametrize(("scenario", "expected_arms"), [
    ("reuse", ["candidate"]),
    ("missing", ["base", "candidate"]),
    ("cancelled", ["base", "candidate"]),
    ("incomplete", ["base", "candidate"]),
    ("other-selection", ["base", "candidate"]),
    ("same-cwd", ["candidate"]),
    ("other-cwd", ["base", "candidate"]),
    ("other-caller-env", ["base", "candidate"]),
    ("other-box-env", ["candidate", "base"]),
    ("other-hostname", ["candidate", "base"]),
    ("legacy-shallow-base", ["candidate", "base"]),
    ("legacy-receipt", ["base", "candidate"]),
    ("outside-scan-limit", ["base", "candidate"]),
    ("other-requirements", ["candidate", "base"]),
    ("fresh", ["base", "candidate"]),
    ("candidate-only-failures", ["candidate", "base"]),
])
def test_matched_pair_recorded_base(tmp_path, monkeypatch, scenario, expected_arms):
    config = _config(tmp_path)
    box = config.boxes["box-a"]
    config = replace(
        config, fallback="queue",
        boxes={**config.boxes, "box-b": replace(
            box, name="box-b", expected_hostname="measured-b",
            env={"PATH": "/different/bin"} if scenario == "other-box-env" else box.env,
        )},
    )
    config.result_dir.mkdir(parents=True)
    selection = ["tests/test_one.py", "tests/test_two.py"]
    command = ["python3", "-m", "pytest", "-q", *selection]
    base_sha = "a" * 40
    requirements_sha = "1" * 64
    failures = ["tests/test_one.py::test_regression", "tests/test_two.py::test_box_specific"]
    failures_on_box_b = failures[1:]
    existing_failures = ["tests/test_one.py::test_known"] if scenario == "candidate-only-failures" else []

    def receipt(
        box_id, node_ids, *, requirements=requirements_sha, total=3,
        source_history_shallow=None,
    ):
        raw = {
            "hostname": config.boxes[box_id].expected_hostname,
            "status": "fail" if node_ids else "pass",
            "returncode": int(bool(node_ids)),
            "passed": total - len(node_ids), "failed": len(node_ids), "errors": 0,
            "skipped": 0, "collection_import_errors": [],
            "failing_node_ids": node_ids, "failure_summary_complete": bool(node_ids),
            "box_id": box_id, "tip_sha": base_sha, "snapshot_sha": base_sha,
            "box_env_sha256": ci._environment_sha256(config.boxes[box_id].env),
            "command_id": "full-gate", "requirements_sha256": requirements,
            **ci._execution_receipt_metadata(
                command[:-1] if scenario == "other-selection" else command, (),
                {"EXERCISE_FAIL": "1"} if scenario == "other-caller-env" else {},
                cwd_relative="subdir" if scenario in {"same-cwd", "other-cwd"} else "",
            ),
        }
        if source_history_shallow is not None:
            raw["source_history_shallow"] = source_history_shallow
        return parse_receipt(raw)

    def outcome(arm, recorded_receipt):
        code = recorded_receipt.returncode
        return ArmOutcome(arm, "red" if code else "green", code, recorded_receipt)

    recorded_box = (
        "box-b"
        if scenario in {
            "reuse", "same-cwd", "candidate-only-failures", "legacy-shallow-base",
        }
        else "box-a"
    )
    prior = outcome("base", receipt(recorded_box, existing_failures)).to_dict()
    if scenario == "cancelled":
        prior["cancelled"] = True
    if scenario == "incomplete":
        prior["receipt"].pop("passed")
    if scenario == "legacy-receipt":
        prior["receipt"].pop("cwd_relative")
        prior["receipt"].pop("caller_env_sha256")
    if scenario != "missing":
        (config.result_dir / "prior.json").write_text(json.dumps({
            "schema": ci.RESULT_SCHEMA, "request_id": "prior", "project_id": config.repo,
            "finished_at": "2026-12-09T07:00:00+00:00",
            "status": "RED" if existing_failures else "GREEN", "base": prior,
        }))
    if scenario == "outside-scan-limit":
        monkeypatch.setattr(ci, "PAIR_BASE_RESULT_SCAN_LIMIT", 1)
        old_record = config.result_dir / "prior.json"
        new_record = config.result_dir / "unrelated.json"
        new_record.write_text("{}")
        os.utime(old_record, (1, 1))
        os.utime(new_record, (2, 2))
        read_text = Path.read_text

        def read_recent_only(path, *args, **kwargs):
            assert path != old_record
            return read_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read_recent_only)

    calls = []

    class Runner:
        def choose_box(self, **_kwargs):
            return "box-b"

        def run_arm(self, spec, **_kwargs):
            calls.append(spec)
            node_ids = []
            if scenario == "candidate-only-failures":
                node_ids = (
                    existing_failures + failures if spec.arm == "candidate" else failures_on_box_b
                )
            requirements = "2" * 64 if scenario == "other-requirements" else requirements_sha
            total = len(failures) if spec.generated_node_id is not None else 3
            history_shallow = False if scenario == "legacy-shallow-base" else None
            return outcome(spec.arm, receipt(
                spec.box, node_ids, requirements=requirements, total=total,
                source_history_shallow=history_shallow,
            ))

    runner = Runner()
    runner.config = config
    result = ci.run_matched_pair({
        "request_id": "pair", "project_id": config.repo, "base_sha": base_sha,
        "tip_sha": base_sha, "candidate_sha": "b" * 40,
        "repo_root": str(tmp_path), "command": command, "command_id": "full-gate",
        "cwd_relative": "subdir" if scenario == "same-cwd" else "",
        "selection": [], "test_files": selection, "fresh_base": scenario == "fresh",
    }, runner)
    assert [spec.arm for spec in calls] == expected_arms
    if scenario in {"reuse", "same-cwd", "candidate-only-failures"}:
        assert result["base"]["recorded_request_id"] == "prior"
        assert result["measured_hostnames"] == {"base": "measured-b", "candidate": "measured-b"}
    else:
        assert "recorded_request_id" not in result["base"]
    if scenario == "candidate-only-failures":
        assert result["status"] == "RED"
        assert calls[-1].box == calls[0].box == "box-b"
        assert calls[-1].box_set == ("box-b",)
        assert calls[-1].command == ("python3", "-m", "pytest", "-q", *failures)
        assert result["new_failure_node_ids"] == failures[:1]
        assert result["base_recheck"]["receipt"]["hostname"] == "measured-b"
    elif scenario == "other-hostname":
        assert result["status"] == "GREEN"
        assert result["measured_hostnames"] == {"base": "measured-b", "candidate": "measured-b"}
        assert result["base"]["receipt"]["box_id"] == "box-b"
    elif scenario == "legacy-shallow-base":
        assert result["status"] == "GREEN"
        assert result["base"]["receipt"]["source_history_shallow"] is False
    else:
        assert result["status"] == "GREEN"


def _pair_placement_fixture(tmp_path, monkeypatch, health_for, outcomes=None, on_enqueue=None):
    raw = _raw_config(tmp_path)
    second = dict(raw["boxes"]["box-a"])
    second.update(
        host="worker-b.example.invalid", expected_hostname="measured-b",
        managed_run_directory=str(tmp_path / "node-b"),
    )
    raw["boxes"]["box-b"] = second
    path = tmp_path / "two-boxes.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = replace(_load_fake_node_config(path), admission_mode="blocking")
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    calls = []
    health_counts = {name: 0 for name in runner.nodes}
    enqueue_counts = {name: 0 for name in runner.nodes}

    def make_record(name, arm):
        number = enqueue_counts[name]
        node = runner.nodes[name]
        return {
            "run_directory": str(tmp_path / f"run-{name}-{arm}-{number}"),
            "lease_token": f"token-{name}-{arm}-{number}",
            "lease_id": f"lease-{name}-{arm}-{number}",
            "measured_hostname": node.box.expected_hostname,
            "destination_address": "192.0.2.10" if name == "box-a" else "192.0.2.11",
            "owner_identity": "owner", "state": "admitted",
            "sample": {"hostname": node.box.expected_hostname, "self_cap": 4},
            "slot": str(tmp_path / f"slot-{name}-{arm}-{number}"),
            "checkout_dir": str(tmp_path / f"slot-{name}-{arm}-{number}"),
            "token_index": "0",
        }

    for name, node in runner.nodes.items():
        def call(operation, _name=name, _node=node, **kwargs):
            calls.append((_name, operation, kwargs))
            if operation == "health":
                health_counts[_name] += 1
                return health_for(_name, health_counts[_name], _node)
            if operation == "list":
                assert kwargs["repo"] == config.repo
                assert kwargs["active_only"] is True
                return []
            if operation == "enqueue":
                enqueue_counts[_name] += 1
                if on_enqueue is not None:
                    on_enqueue(_name, kwargs)
                return make_record(_name, kwargs["arm"])
            if operation == "start":
                return {"status": "started"}
            raise AssertionError(f"unexpected node operation: {operation}")
        monkeypatch.setattr(node, "call", call)

    receipt = parse_receipt(FIXTURES / "receipt-pass.json")
    outcome_calls = [0]

    def watch(spec, *_args):
        outcome_calls[0] += 1
        outcome = outcomes(spec, outcome_calls[0]) if outcomes else ("green", receipt)
        status, arm_receipt = outcome
        return ArmOutcome(spec.arm, status, 0 if status == "green" else 1, arm_receipt)

    monkeypatch.setattr(runner, "_watch", watch)
    return config, runner, calls, health_counts, enqueue_counts


def _placement_health(name, _count, node, *, saturated=()):
    if name in saturated:
        load, busy = 100.0, 0.99
    else:
        load, busy = (0.1, 0.1) if name == "box-a" else (10.0, 0.8)
    return {
        "status": "healthy",
        "load": {"hostname": node.box.expected_hostname,
                 "load1": load, "cpu_busy_fraction": busy},
        "tokens": {"free": 1},
        "peer_address": "192.0.2.10" if name == "box-a" else "192.0.2.11",
    }


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_blocking_unhealthy_studio_matches_saturated_wait_timeout(
    tmp_path, monkeypatch, fallback,
):
    outcomes = {}
    messages = {}
    sleep_sequences = {}
    deadline = 2.5
    expected_sleep_sequence = None

    for condition in ("unhealthy", "saturated"):
        case_dir = tmp_path / condition
        case_dir.mkdir()

        def health(name, count, node, *, _condition=condition):
            if name == "box-a" and _condition == "unhealthy":
                return {"status": "unhealthy", "reason": "probe-failed"}
            return _placement_health(
                name, count, node,
                saturated=("box-a",) if _condition == "saturated" else (),
            )

        config, runner, _calls, _counts, _enqueues = _pair_placement_fixture(
            case_dir, monkeypatch, health,
        )
        runner.config = replace(config, fallback=fallback)
        if expected_sleep_sequence is None:
            remaining = deadline
            retry_delay = max(0.005, config.poll_seconds)
            expected = []
            while remaining > 0:
                delay = min(retry_delay, remaining)
                expected.append(delay)
                remaining -= delay
                retry_delay = min(retry_delay * 2, 1.0)
            expected_sleep_sequence = tuple(expected)
            assert 1.0 in expected_sleep_sequence

        now = [0.0]
        sleeps = []

        def sleeper(delay):
            sleeps.append(delay)
            now[0] += delay

        monkeypatch.setattr(ci, "time", SimpleNamespace(
            monotonic=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
            time=time.time,
        ))
        runner.sleeper = sleeper
        request_id = f"{condition}-until-deadline"

        with pytest.raises(
            ci.NoCapacityAvailable, match="timed out waiting for Studio capacity",
        ) as raised:
            ci._run_arm_with_placement_retries(
                {"request_id": request_id, "box_set": ["box-a"]},
                runner, spec(request_id), deadline=deadline,
            )

        message = str(raised.value)
        messages[condition] = message
        sleep_sequences[condition] = tuple(sleeps)
        outcomes[condition] = (
            type(raised.value), now[0], message.split(";", 1)[0],
        )

    assert outcomes["unhealthy"] == outcomes["saturated"]
    assert outcomes["unhealthy"][1] == pytest.approx(deadline)
    assert "box-a: unhealthy (probe-failed)" in messages["unhealthy"]
    assert "box-a: saturated" in messages["saturated"]
    assert sleep_sequences["unhealthy"] == sleep_sequences["saturated"]
    assert sleep_sequences["unhealthy"] == pytest.approx(expected_sleep_sequence)


@pytest.mark.parametrize("fallback", ["local", "queue"])
def test_health_probe_unknown_formats_denied_box_name_exactly(
    tmp_path, monkeypatch, fallback,
):
    names = ("s-1", "node-s-1")
    raw = _raw_config(tmp_path)
    template = raw["boxes"].pop("box-a")
    raw["boxes"] = {}
    for name in names:
        box = dict(template)
        box.update(
            host=f"{name}.example.invalid",
            expected_hostname=f"measured-{name}",
            managed_run_directory=str(tmp_path / f"managed-{name}"),
        )
        raw["boxes"][name] = box
    raw["deny_boxes"] = ["s-1"]
    raw["fallback"] = fallback
    path = tmp_path / "unknown-exact-box-reasons.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = replace(_load_fake_node_config(path), admission_mode="blocking")
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)

    def timeout(operation, **_kwargs):
        assert operation == "health"
        raise ci.RemoteTransportTimeoutError(
            "simulated health timeout; s-1: appears in required-path diagnostic"
        )

    monkeypatch.setattr(runner.nodes["node-s-1"], "call", timeout)

    with pytest.raises(ci.HealthProbeUnknown) as raised:
        runner.choose_box(box_set=names)

    message = str(raised.value)
    assert message.count("s-1: denied") == 1
    assert message.count(
        "node-s-1: timeout (simulated health timeout; "
        "s-1: appears in required-path diagnostic)"
    ) == 1
    assert raised.value.denied_box_names == frozenset({"s-1"})


def _pair_placement_request(config, request_id, path, *, box=None, recheck=0):
    request = {
        "schema": ci.REQUEST_SCHEMA, "request_id": request_id,
        "project_id": config.repo, "kind": "gate",
        "tip_sha": "a" * 40, "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"], "recheck": recheck,
    }
    if box is not None:
        request["box"] = box
    path.write_text(json.dumps(request), encoding="utf-8")
    request["_spool_path"] = path
    return request


def test_pair_replaces_uncommitted_box_refused_at_base_start(tmp_path, monkeypatch):
    def health(name, count, node):
        return _placement_health(name, count, node,
                                 saturated=("box-a",) if name == "box-a" and count == 2 else ())

    config, runner, calls, _counts, _enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch, health,
    )
    path = config.queue_dir / "pair-before-first-enqueue.json"
    request = _pair_placement_request(config, "pair-before-first-enqueue", path)
    result = ci.run_matched_pair(request, runner)
    assert result["status"] == "GREEN"
    assert [(name, kwargs["arm"]) for name, operation, kwargs in calls
            if operation == "enqueue"] == [
                ("box-b", "base"), ("box-b", "candidate"),
            ]


@pytest.mark.parametrize("fallback", ["local", "queue"])
@pytest.mark.parametrize("arm_to_saturate", ["base", "candidate"])
def test_single_box_pair_waits_when_placement_overlaps_exclusions(
    tmp_path, monkeypatch, fallback, arm_to_saturate,
):
    def health(name, count, node):
        saturated = (name,) if saturating else ()
        return _placement_health(name, count, node, saturated=saturated)

    placement_attempts = []
    saturating = False
    config, runner, calls, _counts, _enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch, health,
    )
    runner.config = replace(config, fallback=fallback)
    sleeps = []
    runner.sleeper = sleeps.append
    choose_box = runner.choose_box
    run_arm = runner.run_arm

    def choose(requested=None, *, excluding=(), **kwargs):
        if requested is not None and arm_to_saturate == "candidate" and placement_attempts:
            excluding = (*excluding, requested)
        return choose_box(requested, excluding=excluding, **kwargs)

    def run(arm, **kwargs):
        nonlocal saturating
        if arm.arm == arm_to_saturate:
            placement_attempts.append(arm.box)
            saturating = len(placement_attempts) == 1
        try:
            return run_arm(arm, **kwargs)
        finally:
            saturating = False

    monkeypatch.setattr(runner, "choose_box", choose)
    monkeypatch.setattr(runner, "run_arm", run)
    path = config.queue_dir / "pair-single-box-retry.json"
    request = _pair_placement_request(config, "pair-single-box-retry", path)
    request["box_set"] = ["box-a"]
    result = ci.run_matched_pair(request, runner)

    assert result["status"] == "GREEN", result.get("error")
    assert placement_attempts == ["box-a", "box-a"]
    assert sleeps
    assert [(name, kwargs["arm"]) for name, operation, kwargs in calls
            if operation == "enqueue"] == [
                ("box-a", "base"), ("box-a", "candidate"),
            ]


def test_pair_persists_box_at_first_enqueue(tmp_path, monkeypatch):
    path = tmp_path / "queue" / "pair-commit-point.json"
    first_enqueue = [False]

    def on_enqueue(name, _kwargs):
        assert json.loads(path.read_text(encoding="utf-8"))["box"] == name
        first_enqueue[0] = True

    config, runner, calls, _counts, _enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch,
        lambda name, count, node: _placement_health(name, count, node),
        on_enqueue=on_enqueue,
    )
    original_choose_box = runner.choose_box

    def choose_box(*args, **kwargs):
        if not first_enqueue[0]:
            assert "box" not in json.loads(path.read_text(encoding="utf-8"))
        return original_choose_box(*args, **kwargs)

    monkeypatch.setattr(runner, "choose_box", choose_box)
    request = _pair_placement_request(config, "pair-commit-point", path)
    result = ci.run_matched_pair(request, runner)
    assert result["status"] == "GREEN"
    assert [name for name, operation, _kwargs in calls if operation == "enqueue"] == [
        "box-a", "box-a",
    ]


@pytest.mark.parametrize("reason", ["saturated", "connection refused"])
def test_pair_capacity_timeout_keeps_selected_box_and_returns_one_reason(
    tmp_path, monkeypatch, reason,
):
    def health(name, count, node):
        if reason == "connection refused" and sleeps:
            raise ci.RemoteTransportError(reason)
        return _placement_health(name, count, node, saturated=("box-a",))

    config, runner, calls, _counts, enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch, health,
    )
    now = [0.0]
    sleeps = []

    def sleeper(delay):
        sleeps.append(delay)
        now[0] += delay

    monkeypatch.setattr(ci, "time", SimpleNamespace(
        monotonic=lambda: now[0], sleep=sleeper, time=time.time,
    ))
    runner.sleeper = sleeper
    path = config.queue_dir / "pair-persisted-box.json"
    request = _pair_placement_request(config, "pair-persisted-box", path, box="box-a")
    request["_admission_deadline"] = 0.1
    result = ci.run_matched_pair(request, runner)
    assert result["status"] == "ERROR"
    assert result["returncode"] == 75
    assert result["fallback_reason"] == "pair-not-placed"
    assert result["error"].startswith("pair not placed: no box could admit both arms")
    assert "box-a:" in result["error"] and reason in result["error"]
    progress = json.loads((config.result_dir / f"{request['request_id']}.json").read_text())
    assert progress["status"] == "SUBMITTED"
    assert progress["remote_ticket_accepted"] is False
    assert progress["box_id"] == "box-a" and reason in progress["error"]
    assert "base" not in result and "candidate" not in result
    assert enqueues == {"box-a": 0, "box-b": 0}
    assert not [row for row in calls if row[1] == "enqueue"]
    assert now[0] == pytest.approx(0.1)
    assert sleeps
    assert all(name == "box-a" and operation in {"health", "list"}
               for name, operation, _kwargs in calls)


def test_explicit_client_box_remains_pinned(tmp_path, monkeypatch):
    config, runner, calls, _counts, _enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch,
        lambda name, count, node: _placement_health(name, count, node),
    )
    path = config.queue_dir / "pair-explicit-box.json"
    request = _pair_placement_request(config, "pair-explicit-box", path, box="box-b")
    result = ci.run_matched_pair(request, runner)
    assert result["status"] == "GREEN"
    assert [(name, kwargs["arm"]) for name, operation, kwargs in calls
            if operation == "enqueue"] == [
                ("box-b", "base"), ("box-b", "candidate"),
            ]


def test_pair_rechecks_keep_the_committed_box(tmp_path, monkeypatch):
    red = parse_receipt({
        "hostname": "ci-worker.example.invalid", "status": "fail", "returncode": 1,
        "passed": 0, "failed": 1, "errors": 0,
        "failing_node_ids": ["tests/test_one.py::test_failure"],
        "collection_import_errors": [], "first_error_lines": [],
    })

    def outcomes(spec, number):
        return ("red", red) if number == 2 and spec.arm == "candidate" else (
            "green", parse_receipt(FIXTURES / "receipt-pass.json"),
        )

    config, runner, calls, _counts, _enqueues = _pair_placement_fixture(
        tmp_path, monkeypatch,
        lambda name, count, node: _placement_health(name, count, node), outcomes,
    )
    path = config.queue_dir / "pair-rechecks.json"
    request = _pair_placement_request(config, "pair-rechecks", path, recheck=1)
    ci.run_matched_pair(request, runner)
    enqueued_boxes = [name for name, operation, _kwargs in calls if operation == "enqueue"]
    assert len(enqueued_boxes) == 4
    assert set(enqueued_boxes) == {"box-a"}


def test_queue_order_is_stable(tmp_path):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    for name in ("request-002", "request-001"):
        (config.queue_dir / f"{name}.json").write_text("{}")
    assert [p.stem for p in GateDaemon(config).pending_paths()] == ["request-001", "request-002"]


def test_daemon_never_processes_future_marker_as_a_request(tmp_path):
    config = _config(tmp_path)
    config.queue_dir.mkdir(parents=True)
    request_path = config.queue_dir / "queued.json"
    marker_path = ci._daemon_future_marker_path(config, request_path)
    marker_path.write_text(json.dumps({
        "pid": os.getpid(), "start_token": "live-daemon",
    }), encoding="utf-8")
    daemon = GateDaemon(config)
    processed = []
    daemon._process_request = lambda path: processed.append(path)

    assert daemon.pending_paths() == []
    assert daemon.poll_once() is None
    assert processed == []
    assert marker_path.is_file()


def _green_config(config):
    receipt = (FIXTURES / "receipt-pass.json").read_text().replace(
        "ci-worker.example.invalid", "measured-node")
    command = (
        sys.executable, "-c",
        "import base64;print(base64.b64decode("
        + repr(base64.b64encode(receipt.encode()).decode())
        + ").decode())",
    )
    return replace(config, runner=replace(config.runner, command=command))


def _free_tokens(node):
    deadline = time.monotonic() + 5
    while node.call("health")["tokens"]["in_use"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert node.call("health")["tokens"]["in_use"] == 0


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_dropped_enqueue_response_does_not_stick_the_token(node_env):
    config, executor, _, node = node_env
    config = _green_config(config)

    def transport(argv, env, timeout, input_data=None, input_stream=None):
        result = executor(
            argv, env, timeout, input_data=input_data, input_stream=input_stream
        )
        if (
            input_data is None
            and input_stream is None
            and executor.calls
            and executor.calls[-1] == "enqueue"
        ):
            return CommandResult(255, stdout=result.stdout, stderr="connection reset by peer")
        return result

    outcome = RemoteRunner(config, executor=transport).run_arm(pool_spec())
    assert outcome.status == "green", outcome.error
    _free_tokens(node)


def test_live_owner_reaps_admission_whose_release_never_landed(node_env):
    config, executor, _, node = node_env
    config = _green_config(config)
    node.call("health")  # Exercise lost calls after the first install handshake.
    drop = {"on": True}

    def transport(argv, env, timeout):
        payload = json.loads(base64.b64decode(shlex.split(argv[2])[3]))
        if drop["on"] and payload["operation"] in {"status", "release", "cancel"}:
            return CommandResult(255, stderr="no route to host")
        result = executor(argv, env, timeout)
        if drop["on"] and payload["operation"] == "enqueue":
            wait_state(node, json.loads(result.stdout)["result"], {"admitted"})
        return result

    runner = RemoteRunner(config, executor=transport)
    with pytest.raises(ci.RemoteCIError, match="no route to host"):
        runner.run_arm(pool_spec())
    assert node.call("health")["tokens"]["in_use"] == 1
    drop["on"] = False
    assert runner.reap()[0]["status"] == "releasing"
    _free_tokens(node)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_next_arm_recovers_a_forgotten_token(node_env):
    config, executor, _, node = node_env
    config = _green_config(config)
    node.call("health")  # Exercise lost calls after the first install handshake.
    drop = {"on": True}

    def transport(argv, env, timeout, input_data=None, input_stream=None):
        if input_data is not None or input_stream is not None:
            return executor(
                argv, env, timeout, input_data=input_data, input_stream=input_stream
            )
        payload = json.loads(base64.b64decode(shlex.split(argv[2])[3]))
        if drop["on"] and payload["operation"] in {"status", "release", "cancel"}:
            return CommandResult(255, stderr="no route to host")
        result = executor(
            argv, env, timeout, input_data=input_data, input_stream=input_stream
        )
        if drop["on"] and payload["operation"] == "enqueue":
            wait_state(node, json.loads(result.stdout)["result"], {"admitted"})
        return result

    sleeps = []

    def sleeper(seconds):
        sleeps.append(seconds)
        if seconds > 1:
            raise AssertionError(f"admission slept {seconds}s behind a forgotten token")

    runner = RemoteRunner(config, executor=transport, sleeper=sleeper)
    with pytest.raises(ci.RemoteCIError, match="no route to host"):
        runner.run_arm(pool_spec())
    assert node.call("health")["tokens"]["in_use"] == 1
    drop["on"] = False
    outcome = runner.run_arm(pool_spec("request-2"))
    assert outcome.status == "green", outcome.error
    assert sleeps and max(sleeps) <= 1
    _free_tokens(node)


def test_admitted_holder_releases_when_the_command_never_arrives(node_env):
    _, executor, _, node = node_env
    executor.use_short_command_window()
    forgotten = node.call(
        "enqueue", request_id="forgotten", arm="candidate",
        owner=RemoteRunner._owner(),
    )
    other = enqueue(node, "other")
    admitted = wait_state(node, other, {"admitted"})
    assert admitted["lease_id"] != forgotten["lease_id"]
    released = wait_state(node, forgotten, {"released"})
    assert released.get("release_reason") == "command-wait"
    assert released.get("result", {}).get("status") == "setup-failed"
    assert released["result"].get("command_started") is False


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_real_admitted_holder_survives_bundle_preparation_delay(node_env):
    _, executor, _, node = node_env
    executor.use_short_command_window(1.5)
    held = wait_state(node, enqueue(node, "bundle-delay"), {"admitted"})

    # Model local bundle creation and upload while the real node holder waits.
    time.sleep(1.0)
    start(node, held, "pass")
    released = wait_state(node, held, {"released"})
    assert released["result"]["status"] == "completed"
    assert released["result"]["command_started"] is True


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_sigkill_of_holder_keeps_the_token_while_the_workload_runs(node_env, tmp_path):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "workload.pid"
    start(node, held,
          "import os,time\n"
          f"open({str(pidfile)!r},'w').write(str(os.getpid()))\n"
          "time.sleep(30)\n")
    child = _child_pid(pidfile)
    waiting = None
    try:
        os.kill(int(held["remote_run"]["pid"]), signal.SIGKILL)
        deadline = time.monotonic() + 5
        while node.call("status", **key(held))["holder_alive"] and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not node.call("status", **key(held))["holder_alive"]
        os.kill(child, 0)
        assert node.call("health")["tokens"]["in_use"] == 1
        waiting = enqueue(node, "request-2")
        time.sleep(0.25)
        assert node.call("status", **key(waiting))["state"] == "queued"
        assert node.call("health")["tokens"]["in_use"] == 1
        result = node.call("cancel", **key(held), identity=held["remote_run"],
                           expected_owner={name: held[name] for name in
                                           ("owner_host", "owner_pid", "owner_start_token",
                                            "owner_identity")})
        # The dead holder used to leave the launchd job until the deadline.
        assert result["status"] in {"cleared", "cancelled"}
        _wait_dead(child, node, held)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if waiting is not None:
            try:
                node.call("release", **key(waiting))
            except ci.RemoteCIError:
                pass
        deadline = time.monotonic() + 5
        while node.call("health")["tokens"]["in_use"] and time.monotonic() < deadline:
            time.sleep(0.01)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_admission_poll_does_not_park_for_the_queue_wait(tmp_path, non_tmp_managed_base):
    raw = _raw_config(tmp_path, token_pool_size=1)
    raw["fallback"] = "local"
    raw["boxes"]["box-a"]["managed_run_directory"] = str(non_tmp_managed_base / "fake-node")
    raw["admission"]["queue_wait_seconds"] = 30
    raw["daemon"]["poll_seconds"] = 0.05
    path = tmp_path / "remote-ci.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _green_config(load_config(path))
    executor = ScriptedExecutor(tmp_path / "fake-node")
    sleeps = []
    released = {"ok": False}

    def sleeper(seconds):
        sleeps.append(seconds)
        if seconds > 1:
            raise AssertionError(f"admission slept {seconds}s, parking a free token")
        if not released["ok"]:
            released["ok"] = True
            cancel_admitted(node, blocker)

    runner = RemoteRunner(config, executor=executor, sleeper=sleeper)
    node = runner.nodes["box-a"]
    try:
        blocker = wait_state(
            node,
            enqueue(node, "blocker", owner=dict(RemoteRunner._owner(), owner_pid=os.getpid() + 1)),
            {"admitted"},
        )
        outcome = runner.run_arm(pool_spec())
        assert outcome.status == "green"
        assert sleeps and max(sleeps) <= 1
        assert released["ok"]
    finally:
        executor.close(config)


def _diagnose_launch(node, record):
    """launchctl print, coalition members, and the run directory."""
    chunks = []
    status = {}
    if node is not None and record is not None:
        try:
            status = node.call("status", **key(record))
        except Exception as exc:
            chunks.append(f"status error: {exc}")
        else:
            chunks.append("status=" + json.dumps({
                key_name: status.get(key_name) for key_name in (
                    "state", "launch_label", "coalition_id", "workload_pid",
                    "holder_alive", "run_directory")
            }, default=str))
    label = status.get("launch_label") if isinstance(status, dict) else None
    if label:
        for domain in (f"gui/{os.getuid()}", f"user/{os.getuid()}"):
            printed = _launchctl_run(
                ["launchctl", "print", f"{domain}/{label}"],
                capture_output=True, text=True)
            chunks.append(
                f"launchctl print {domain}/{label} rc={printed.returncode}\n"
                f"{printed.stdout[-1500:]}\n{printed.stderr[-400:]}")
            if printed.returncode == 0:
                break
    run = None
    if isinstance(record, dict):
        run = record.get("run_directory")
    if run is None and isinstance(status, dict):
        run = status.get("run_directory")
    if run and Path(run).is_dir():
        chunks.append("run dir: " + ", ".join(sorted(path.name for path in Path(run).iterdir())))
    cid = status.get("coalition_id") if isinstance(status, dict) else None
    if isinstance(cid, int) and not isinstance(cid, bool):
        import goalflight_remote_ci_node as node_mod
        chunks.append("members=" + repr(node_mod._coalition_members(cid)))
    return "\n".join(chunks) if chunks else "no launch diagnostic context"


def _child_pid(pidfile, node=None, record=None):
    """Wait until the workload writes its pid. Slow launchd is not a 5s failure."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        text = pidfile.read_text() if pidfile.exists() else ""
        if text.strip():
            return int(text.strip())
        time.sleep(0.05)
    raise AssertionError(
        "workload pid was not written\n" + _diagnose_launch(node, record))


def test_two_managed_roots_do_not_create_two_pools(tmp_path):
    root_a = tmp_path / "node-a"
    root_b = tmp_path / "node-b"
    raw = _raw_config(tmp_path, token_pool_size=1)
    raw["boxes"]["box-a"]["managed_run_directory"] = str(root_a)
    path_a = tmp_path / "a.json"
    path_a.write_text(json.dumps(raw), encoding="utf-8")
    config_a = _load_fake_node_config(path_a)
    raw["boxes"]["box-a"]["managed_run_directory"] = str(root_b)
    path_b = tmp_path / "b.json"
    path_b.write_text(json.dumps(raw), encoding="utf-8")
    config_b = _load_fake_node_config(path_b)
    executor = ScriptedExecutor(tmp_path / "box-authority")
    node_a = RemoteRunner(config_a, executor=executor).nodes["box-a"]
    node_b = RemoteRunner(config_b, executor=executor).nodes["box-a"]
    try:
        held = wait_state(node_a, enqueue(node_a), {"admitted"})
        with pytest.raises(ci.RemoteCIError, match="admission authority"):
            enqueue(node_b)
        assert node_a.call("health")["tokens"]["in_use"] == 1
        assert not (root_b / "admission").exists()
        assert not (root_b / "helpers").exists()
        assert str(root_a) in held["run_directory"]
    finally:
        executor.close(config_a)


def test_cancel_requires_expected_owner(node_env):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    with pytest.raises(ci.RemoteCIError, match="expected_owner"):
        node.call("cancel", **key(held), identity=held["remote_run"])
    assert node.call("health")["tokens"]["in_use"] == 1


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_reap_kills_orphaned_workload_after_its_deadline(node_env, tmp_path):
    _, _, runner, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "orphan.pid"
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c",
                 "import os,time\n"
                 f"open({str(pidfile)!r},'w').write(str(os.getpid()))\n"
                 "time.sleep(30)\n"],
        "env": _source_bundle_env(held),
        "timeout": 30,
    })
    child = _child_pid(pidfile, node, held)
    try:
        os.kill(int(held["remote_run"]["pid"]), signal.SIGKILL)
        # The deadline is what reap checks. A 0.4s command timeout is already
        # past by the time a slow launchd writes the pid, so the job is killed
        # before this file exists. Put the deadline in the past after the pid
        # is there.
        lease_path = Path(held["run_directory"]) / "lease.json"
        lease = json.loads(lease_path.read_text(encoding="utf-8"))
        lease["deadline_epoch"] = time.time() - 1
        lease["phase_deadline_epoch"] = time.time() - 1
        lease_path.write_text(json.dumps(lease), encoding="utf-8")
        assert runner.reap()[0]["status"] == "cancelled"
        _wait_dead(child, node, held)
        _free_tokens(node)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_operator_clear_audits_a_dead_holder(node_env, tmp_path):
    _, executor, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    with pytest.raises(ci.RemoteCIError, match="holder is alive"):
        node.call("clear", **key(held), identity=held["remote_run"], operator=RemoteRunner._owner())
    pidfile = tmp_path / "clear.pid"
    start(node, held,
          "import os,time\n"
          f"open({str(pidfile)!r},'w').write(str(os.getpid()))\n"
          "time.sleep(30)\n")
    child = _child_pid(pidfile)
    try:
        os.kill(int(held["remote_run"]["pid"]), signal.SIGKILL)
        deadline = time.monotonic() + 5
        while node.call("status", **key(held))["holder_alive"] and time.monotonic() < deadline:
            time.sleep(0.01)
        result = node.call("clear", **key(held), identity=held["remote_run"],
                           operator=RemoteRunner._owner())
        assert result["status"] == "cleared"
        audit = (executor.root / "admission" / "audit.log").read_text(encoding="utf-8")
        assert held["lease_id"] in audit and "operator-clear" in audit
        _wait_dead(child, node, held)
        _free_tokens(node)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_released_run_bodies_are_pruned(node_env):
    _, executor, _, node = node_env
    finished = wait_state(node, enqueue(node, "done"), {"admitted"})
    start(node, finished, "import sys; sys.exit(0)")
    wait_state(node, finished, {"released"})
    dry = node.call("gc", apply=False, retain_max_count=0, retain_max_age_seconds=0,
                    retain_failure_count=0, retain_failure_age_seconds=0)
    assert not any(row.get("class") == "ELIGIBLE" and row["path"] == finished["run_directory"]
                   for row in dry)
    assert Path(finished["run_directory"]).exists()
    # The per-run lease marker is the durable finish source, so age both it
    # and the bounded index row only after verifying fresh completion is kept.
    lease_path = Path(finished["run_directory"]) / "lease.json"
    lease = json.loads(lease_path.read_text(encoding="utf-8"))
    lease["released_at"] = 0
    lease_path.write_text(json.dumps(lease), encoding="utf-8")
    result_index = executor.root / "results" / "index.jsonl"
    aged_rows = []
    for raw in result_index.read_text(encoding="utf-8").splitlines():
        row = json.loads(raw)
        if row.get("run_id") == finished["lease_id"]:
            row["finish"] = 0
        aged_rows.append(json.dumps(row))
    result_index.write_text("\n".join(aged_rows) + "\n", encoding="utf-8")
    tokens = executor.root / "admission" / "tokens"
    (tokens / "sentinel").write_text("keep", encoding="utf-8")
    unknown = wait_state(node, enqueue(node, "unknown"), {"admitted"})
    pidfile_holder = int(unknown["remote_run"]["pid"])
    start(node, unknown, "import time; time.sleep(30)")
    wait_state(node, unknown, {"running"})
    os.kill(pidfile_holder, signal.SIGKILL)
    try:
        node.call("enqueue", request_id="prune", arm="candidate", owner=RemoteRunner._owner(),
                  retain_max_count=0, retain_max_age_seconds=0)
        assert not Path(finished["run_directory"]).exists()
        assert Path(unknown["run_directory"]).exists()
        assert (tokens / "sentinel").read_text(encoding="utf-8") == "keep"
        assert finished["lease_id"] in (executor.root / "results" / "index.jsonl").read_text(encoding="utf-8")
    finally:
        # The orphan still holds the token; clearing it is the supported path.
        try:
            node.call("clear", **key(unknown), identity=unknown["remote_run"],
                      operator=RemoteRunner._owner())
        except ci.RemoteCIError:
            pass


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_checkout_directory_stays_inside_the_managed_root(node_env):
    config, executor, _, _ = node_env
    seen = {}

    def before(payload):
        if payload["operation"] == "start":
            seen["checkout"] = payload["command"]["env"]["GOALFLIGHT_REMOTE_CI_CHECKOUT_DIR"]
            seen["run_dir"] = payload["run_dir"]

    executor.before = before
    RemoteRunner(_green_config(config), executor=executor).run_arm(pool_spec())
    slot = seen["checkout"]
    assert Path(slot).is_dir()
    assert slot == str(Path(executor.root) / "repos" / "default" / "seats" / "s-01")
    assert str(executor.root) in slot


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_poll_once_does_not_write_a_request_mirror(tmp_path):
    config = _config(tmp_path, token_pool_size=1)
    executor = ScriptedExecutor(tmp_path / "fake-node")
    request = {
        "schema": "goalflight.remote-ci.request.v1",
        "request_id": "request-1",
        "kind": "targeted",
        "tip_sha": "a" * 40,
        "candidate_sha": "b" * 40,
        "test_files": ["tests/test_one.py"],
        "selection": ["tests/test_one.py", "-q"],
    }
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    (config.queue_dir / "request-1.json").write_text(json.dumps(request), encoding="utf-8")
    try:
        result = ci.GateDaemon(config, runner=RemoteRunner(config, executor=executor)).poll_once()
        assert result is not None
        assert (config.result_dir / "request-1.json").exists()
        assert not (config.state_dir / "runs" / "request-1.json").exists()
    finally:
        executor.close(config)


def _cancel(node, record):
    return node.call("cancel", **key(record), identity=record["remote_run"],
                     expected_owner={name: record[name] for name in
                                     ("owner_host", "owner_pid", "owner_start_token",
                                      "owner_identity")})


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_cancel_kills_background_grandchildren_before_releasing_the_token(node_env, tmp_path):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "bg.pids"
    start(node, held,
          "import pathlib, subprocess, time\n"
          f"out = pathlib.Path({str(pidfile)!r})\n"
          "procs = [subprocess.Popen(['sleep', '30']) for _ in range(2)]\n"
          "out.write_text('\\n'.join(str(p.pid) for p in procs))\n"
          "time.sleep(30)\n")
    running = wait_state(node, held, {"running"})
    deadline = time.monotonic() + 60
    while not running.get("process_group_id") and time.monotonic() < deadline:
        time.sleep(0.05)
        running = node.call("status", **key(held))
    if not running.get("process_group_id"):
        raise AssertionError(
            "process group was not recorded\n" + _diagnose_launch(node, held))
    group_id = running["process_group_id"]
    assert group_id == int(running["workload_pid"])
    deadline = time.monotonic() + 60
    pids = []
    while time.monotonic() < deadline:
        text = pidfile.read_text() if pidfile.exists() else ""
        pids = [int(line) for line in text.split() if line.strip()]
        if len(pids) == 2:
            break
        time.sleep(0.05)
    else:
        raise AssertionError(
            "workload pids were not written\n" + _diagnose_launch(node, held))
    for pid in pids:
        os.kill(pid, 0)
        assert os.getpgid(pid) == group_id
    assert _cancel(node, held)["status"] == "cancelled"
    for pid in pids:
        _wait_dead(pid, node, held)
    _free_tokens(node)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_cancel_kills_a_setsid_descendant_before_releasing_the_token(node_env, tmp_path):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "escaped.pid"
    start(node, held,
          "import os, time\n"
          "pid = os.fork()\n"
          "if pid == 0:\n"
          "    os.setsid()\n"
          "    os.chdir('/')\n"
          f"    open({str(pidfile)!r}, 'w').write(str(os.getpid()))\n"
          "    time.sleep(60)\n"
          "    os._exit(0)\n"
          "time.sleep(60)\n")
    child = _child_pid(pidfile)
    os.kill(child, 0)
    assert _cancel(node, held)["status"] == "cancelled"
    _wait_dead(child, node, held)
    _free_tokens(node)


def _two_token(tmp_path, non_tmp_managed_base):
    raw = _raw_config(tmp_path, token_pool_size=2)
    root = non_tmp_managed_base / "two-token-node"
    raw["boxes"]["box-a"]["managed_run_directory"] = str(root)
    path = tmp_path / "two-token.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = load_config(path)
    executor = ScriptedExecutor(root)
    runner = RemoteRunner(config, executor=executor)
    return config, executor, runner, runner.nodes["box-a"]


def _wait_dead(pid, node=None, record=None):
    """Wait until ``pid`` is gone, including a zombie.

    ``kill(pid, 0)`` still succeeds for a zombie. ``getpgid`` does not.
    A slow reap is not a 2s failure. The error includes the launch state.
    """
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            os.getpgid(pid)
        except ProcessLookupError:
            return
        time.sleep(0.05)
    raise AssertionError(
        f"pid {pid} still alive\n" + _diagnose_launch(node, record))


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_cancel_kills_a_child_that_setsid_chdirs_and_closes_fds(node_env, tmp_path):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "detached.pid"
    start(node, held,
          "import subprocess, time\n"
          "child = subprocess.Popen(['/bin/sleep', '60'], start_new_session=True,"
          " cwd='/', close_fds=True)\n"
          f"open({str(pidfile)!r}, 'w').write(str(child.pid))\n"
          "time.sleep(60)\n")
    child = _child_pid(pidfile)
    assert os.getpgid(child) == child
    assert _cancel(node, held)["status"] == "cancelled"
    _wait_dead(child, node, held)
    _free_tokens(node)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_reap_holds_capacity_until_the_escaped_child_is_dead(node_env, tmp_path):
    _, _, runner, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "reap-detached.pid"
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c",
                 "import subprocess, time\n"
                 "child = subprocess.Popen(['/bin/sleep', '60'], start_new_session=True,"
                 " cwd='/', close_fds=True)\n"
                 f"open({str(pidfile)!r}, 'w').write(str(child.pid))\n"
                 "time.sleep(60)\n"],
        "env": _source_bundle_env(held),
        "timeout": 30,
    })
    child = _child_pid(pidfile, node, held)
    try:
        os.kill(int(held["remote_run"]["pid"]), signal.SIGKILL)
        lease_path = Path(held["run_directory"]) / "lease.json"
        lease = json.loads(lease_path.read_text(encoding="utf-8"))
        lease["deadline_epoch"] = time.time() - 1
        lease["phase_deadline_epoch"] = time.time() - 1
        lease_path.write_text(json.dumps(lease), encoding="utf-8")
        assert node.call("health")["tokens"]["in_use"] == 1
        assert runner.reap()[0]["status"] == "cancelled"
        _wait_dead(child, node, held)
        _free_tokens(node)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass


def test_draining_lease_reserves_a_token_with_no_flock(node_env):
    _, executor, _, node = node_env
    managed = executor.root
    run = managed / "runs" / "drainlease"
    run.mkdir(parents=True)
    remote = {
        "host": "measured-node", "pid": "999999", "start_token": "s",
        "run_dir": str(run), "lease_id": "drainlease", "lease_token": "tok",
    }
    (run / "lease.json").write_text(json.dumps({
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": "drainlease", "lease_token": "tok",
        "state": "draining", "token_index": 0,
        "run_directory": str(run), "remote_run": remote,
    }), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(RemoteRunner._owner()), encoding="utf-8")
    admission = managed / "admission"
    admission.mkdir(parents=True, exist_ok=True)
    (admission / "policy.json").write_text(
        json.dumps({"p_cores": 20, "token_pool_size": 1}), encoding="utf-8")
    assert node.call("health")["tokens"]["in_use"] == 1
    waiting = enqueue(node, "blocked-by-drain")
    time.sleep(0.25)
    assert node.call("status", **key(waiting))["state"] == "queued"
    assert node.call("health")["tokens"]["in_use"] == 1


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_unresolved_slot_stays_reserved_for_the_successor(tmp_path):
    raw = _raw_config(tmp_path, token_pool_size=2)
    root = tmp_path / "two-token-node"
    raw["boxes"]["box-a"]["managed_run_directory"] = str(root)
    path = tmp_path / "two-token.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _load_fake_node_config(path)
    executor = ScriptedExecutor(root)
    runner = RemoteRunner(config, executor=executor)
    node = runner.nodes["box-a"]
    child_b = None
    try:
        first = wait_state(node, enqueue(node, "run-a"), {"admitted"})
        pidfile = tmp_path / "a.pid"
        start(node, first,
              "import os, time\n"
              f"open({str(pidfile)!r}, 'w').write(str(os.getpid()))\n"
              "time.sleep(30)\n")
        workload = _child_pid(pidfile)
        running = wait_state(node, first, {"running"})
        os.kill(int(running["remote_run"]["pid"]), signal.SIGKILL)
        os.kill(workload, signal.SIGKILL)
        _wait_dead(workload, node, running)
        lease_path = Path(running["run_directory"]) / "lease.json"
        lease = json.loads(lease_path.read_text(encoding="utf-8"))
        lease["deadline_epoch"] = time.time() - 1
        lease["phase_deadline_epoch"] = time.time() - 1
        lease_path.write_text(json.dumps(lease), encoding="utf-8")
        # A different controller host keeps reap from treating B as forgotten.
        other = dict(RemoteRunner._owner(), owner_host="not-this-host")
        second = wait_state(node, enqueue(node, "run-b", owner=other), {"admitted"})
        assert second["slot"] != running["slot"]
        bpid = tmp_path / "b.pid"
        start(node, second,
              "import os, time\n"
              f"open({str(bpid)!r}, 'w').write(str(os.getpid()))\n"
              "time.sleep(30)\n")
        child_b = _child_pid(bpid)
        results = {row["lease_id"]: row["status"] for row in runner.reap()}
        assert results[running["lease_id"]] == "cancelled"
        os.kill(child_b, 0)
    finally:
        if child_b is not None:
            try:
                os.kill(child_b, signal.SIGKILL)
            except ProcessLookupError:
                pass
        executor.close(config)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_stale_clear_does_not_signal_the_slots_current_occupant(tmp_path, non_tmp_managed_base):
    config, executor, _, node = _two_token(tmp_path, non_tmp_managed_base)
    sleeper = None
    try:
        first = wait_state(node, enqueue(node, "run-a"), {"admitted"})
        pidfile = tmp_path / "fence.pid"
        start(node, first,
              "import os, time\n"
              f"open({str(pidfile)!r}, 'w').write(str(os.getpid()))\n"
              "time.sleep(30)\n")
        workload = _child_pid(pidfile)
        running = wait_state(node, first, {"running"})
        os.kill(int(running["remote_run"]["pid"]), signal.SIGKILL)
        os.kill(workload, signal.SIGKILL)
        _wait_dead(workload, node, running)
        slot = Path(running["slot"])
        marker = slot.parent.parent / "slot-meta" / (slot.name + ".json")
        marker.parent.mkdir(parents=True, exist_ok=True)
        current = json.loads(marker.read_text(encoding="utf-8")) if marker.exists() else {}
        current.update(state="leased", lease_id="successor-not-a")
        marker.write_text(json.dumps(current), encoding="utf-8")
        # Our child, so a killed process stays a zombie until we wait on it.
        # os.kill(pid, 0) still succeeds for that zombie and would hide the kill.
        sleeper = subprocess.Popen(["/bin/sleep", "60"], cwd=slot, start_new_session=True)
        time.sleep(0.2)
        node.call("clear", **key(running), identity=running["remote_run"])
        waited, _status = os.waitpid(sleeper.pid, os.WNOHANG)
        assert waited == 0
        os.kill(sleeper.pid, 0)
    finally:
        if sleeper is not None:
            try:
                os.kill(sleeper.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        executor.close(config)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_seat_persists_and_cleans_outputs_between_runs(node_env):
    _, executor, _, node = node_env
    held = wait_state(node, enqueue(node, "init"), {"admitted"})
    start(node, held,
          "import pathlib\n"
          "pathlib.Path('README').write_text('run one changed it')\n"
          "pathlib.Path('run-residue').write_text('dirty')\n")
    released = wait_state(node, held, {"released"})
    slot = Path(released["slot"])
    assert (slot / ".git").is_dir()
    assert not (slot / "SLOT.json").exists()
    assert not (slot / "slot.lock").exists()
    git_dir_inode = (slot / ".git").stat().st_ino
    again = wait_state(node, enqueue(node, "reuse"), {"admitted"})
    start(node, again,
          "import pathlib, sys\n"
          "sys.exit(0 if (pathlib.Path('.git').is_dir() and "
          "not pathlib.Path('run-residue').exists() and "
          "pathlib.Path('README').read_text() == 'source snapshot\\n') else 3)\n")
    done = wait_state(node, again, {"released"})
    assert done["result"]["returncode"] == 0
    assert Path(again["slot"]) == slot
    assert (slot / ".git").stat().st_ino != git_dir_inode


def test_result_index_is_fsynced_before_a_body_can_be_collected(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    kinds = []

    def spy(fd):
        kinds.append(stat.S_ISDIR(os.fstat(fd).st_mode))

    monkeypatch.setattr(node.os, "fsync", spy)
    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    (run / "result.json").write_text(json.dumps({"returncode": 0}), encoding="utf-8")
    node.append_result(managed, {
        "lease_id": "abc", "repo": "goal-flight", "release_reason": "completed",
    }, run)
    assert False in kinds and True in kinds
    line = json.loads((managed / "results" / "index.jsonl").read_text(encoding="utf-8"))
    assert line["run_id"] == "abc"
    assert line["repo"] == "goal-flight"


def test_legacy_admission_runs_remain_recoverable(node_env):
    _, executor, _, node = node_env
    managed = executor.root
    run = managed / "admission" / "runs" / "legacylease"
    run.mkdir(parents=True)
    remote = {
        "host": "h", "pid": "4242", "start_token": "st", "run_dir": str(run),
        "lease_id": "legacylease", "lease_token": "tok",
    }
    owner = RemoteRunner._owner()
    (run / "lease.json").write_text(json.dumps({
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": "legacylease", "lease_token": "tok",
        "state": "running", "token_index": 0,
        "run_directory": str(run), "remote_run": remote,
        "managed_run_directory": str(managed),
    }), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    admission = managed / "admission"
    admission.mkdir(parents=True, exist_ok=True)
    (admission / "policy.json").write_text(
        json.dumps({"p_cores": 20, "token_pool_size": 1}), encoding="utf-8")
    assert any(row["lease_id"] == "legacylease" for row in node.call("list"))
    assert node.call("status", run_dir=str(run), lease_token="tok")["state"] == "running"
    assert node.call("health")["tokens"]["in_use"] == 1
    waiting = enqueue(node, "needs-a-token")
    time.sleep(0.25)
    assert node.call("status", **key(waiting))["state"] == "queued"
    unknown = node.call("cancel", run_dir=str(run), lease_token="tok", identity=remote,
                        expected_owner=owner)
    assert unknown["status"] == "unknown"
    assert node.call("health")["tokens"]["in_use"] == 1
    cleared = node.call("clear", run_dir=str(run), lease_token="tok", identity=remote)
    assert cleared["status"] == "cleared"
    wait_state(node, waiting, {"admitted"})


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_controller_repo_reaches_the_slot_and_the_result(tmp_path, non_tmp_managed_base):
    raw = _raw_config(tmp_path, token_pool_size=1)
    raw["repo"] = "goal-flight"
    root = non_tmp_managed_base / "repo-node"
    raw["boxes"]["box-a"]["managed_run_directory"] = str(root)
    path = tmp_path / "repo.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    config = _green_config(load_config(path))
    executor = ScriptedExecutor(root)
    seen = {}

    def before(payload):
        if payload["operation"] == "enqueue":
            seen["repo"] = payload.get("repo")

    executor.before = before
    try:
        runner = RemoteRunner(config, executor=executor)
        outcome = runner.run_arm(pool_spec())
        assert seen["repo"] == "goal-flight"
        assert outcome.lease["slot"].endswith("/repos/goal-flight/seats/s-01")
        # The watch returns when result.json appears, before the holder fsyncs
        # the index and marks the lease released.
        wait_state(runner.nodes["box-a"], outcome.lease, {"released"})
        line = json.loads((root / "results" / "index.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        assert line["repo"] == "goal-flight"
        sample_loop_config = replace(config, repo="sample-loop")
        executor.before = None
        sample_loop_runner = RemoteRunner(sample_loop_config, executor=executor)
        second = sample_loop_runner.run_arm(pool_spec("request-2"))
        assert second.lease["slot"].endswith("/repos/sample-loop/seats/s-01")
        wait_state(sample_loop_runner.nodes["box-a"], second.lease, {"released"})
        assert '"repo": "sample-loop"' in (root / "results" / "index.jsonl").read_text(encoding="utf-8")
    finally:
        executor.close(config)


def test_capacity_refusal_is_not_reported_as_death(node_env):
    config, executor, _, _ = node_env
    config = _green_config(config)
    floor = executor.root / "admission" / "resource-floor.json"

    def before(payload):
        if payload["operation"] == "start":
            floor.parent.mkdir(parents=True, exist_ok=True)
            floor.write_text(json.dumps({"refuse": "capacity"}), encoding="utf-8")

    executor.before = before
    outcome = RemoteRunner(config, executor=executor).run_arm(pool_spec())
    assert outcome.status == "capacity"
    assert outcome.returncode == 75
    assert outcome.status != "died"
    assert "REMOTE-DIED" not in (outcome.error or "")
    final = json.loads((Path(outcome.lease["run_directory"]) / "result.json").read_text(encoding="utf-8"))
    assert final["status"] == "capacity-refused"
    assert final["returncode"] != 77
    status = RemoteRunner(config, executor=executor).nodes["box-a"].call(
        "status", **key(outcome.lease)
    )
    for stream in status["result"]["streams"].values():
        assert stream["size_bytes"] == 0
        assert stream["sha256"] == hashlib.sha256(b"").hexdigest()
    _free_tokens(RemoteRunner(config, executor=executor).nodes["box-a"])


def test_unreachable_keep_machinery_is_gone():
    source = (ROOT / "scripts" / "goalflight_remote_ci_node.py").read_text(encoding="utf-8")
    assert "unknown-descendants" not in source
    assert "def token_held" not in source
    assert "RUN_MARKER" not in source
    assert "allowed_pgid" not in source


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_reap_kills_a_setsid_orphan_after_its_parent_exits(node_env, tmp_path):
    """Parent exit reparents the child; the lease marker still names it."""
    _, _, runner, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "orphan-sleep.pid"
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c",
                 "import subprocess, time\n"
                 "child = subprocess.Popen(['/bin/sleep', '60'], start_new_session=True,"
                 " cwd='/', close_fds=True)\n"
                 f"open({str(pidfile)!r}, 'w').write(str(child.pid))\n"
                 "time.sleep(60)\n"],
        "env": _source_bundle_env(held),
        "timeout": 30,
    })
    child = _child_pid(pidfile)
    try:
        running = wait_state(node, held, {"running"})
        deadline = time.monotonic() + 60
        while not running.get("process_group_id") and time.monotonic() < deadline:
            time.sleep(0.05)
            running = node.call("status", **key(held))
        if not running.get("process_group_id"):
            raise AssertionError(
                "process group was not recorded\n" + _diagnose_launch(node, held))
        assert running.get("workload_start")
        os.kill(int(running["remote_run"]["pid"]), signal.SIGKILL)
        os.kill(int(running["workload_pid"]), signal.SIGKILL)
        _wait_dead(int(running["workload_pid"]), node, held)
        os.kill(child, 0)
        lease_path = Path(running["run_directory"]) / "lease.json"
        lease = json.loads(lease_path.read_text(encoding="utf-8"))
        lease["deadline_epoch"] = time.time() - 1
        lease["phase_deadline_epoch"] = time.time() - 1
        lease_path.write_text(json.dumps(lease), encoding="utf-8")
        assert node.call("health")["tokens"]["in_use"] == 1
        assert runner.reap()[0]["status"] == "cancelled"
        _wait_dead(child, node, held)
        _free_tokens(node)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_health_reaps_launch_interrupted_before_parent_identity_without_agent(
        node_env):
    """A headless health call reaps a marked spawn after its holder is gone."""
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    holder_pid = int(held["remote_run"]["pid"])
    os.kill(holder_pid, signal.SIGKILL)
    _wait_dead(holder_pid, node, held)

    run = Path(held["run_directory"])
    lease_path = run / "lease.json"
    lease = json.loads(lease_path.read_text(encoding="utf-8"))
    lease.update(state="running", launch_method="process-group",
                 command_started=False, launch_intent_at=time.time())
    lease_path.write_text(json.dumps(lease), encoding="utf-8")
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        env={"GOALFLIGHT_REMOTE_CI_LEASE": held["lease_id"]},
        cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 20
        status = None
        while time.monotonic() < deadline:
            node.call("health")
            status = node.call("status", **key(held))
            if status["state"] == "released":
                break
            time.sleep(0.1)
        assert status is not None and status["state"] == "released"
        _wait_dead(child.pid, node, held)
        child.wait(timeout=5)
        assert node.call("health")["tokens"]["in_use"] == 0
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)


@pytest.mark.usefixtures("no_leftover_remote_ci_job")
def test_sigterm_grandchild_is_killed_with_the_lease_marker(node_env, tmp_path):
    _, executor, _, node = node_env
    # The handler forks a setsid child; allow it time to do so even when the
    # test worker is under load. Production retains its normal 0.3 s grace.
    executor.use_tree_grace(5.0)
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "grand.pid"
    ready = tmp_path / "handler-ready"
    start(node, held,
          "import os, signal, time\n"
          "def onterm(signum, frame):\n"
          "    signal.signal(signal.SIGTERM, signal.SIG_DFL)\n"
          "    pid = os.fork()\n"
          "    if pid == 0:\n"
          "        signal.signal(signal.SIGTERM, signal.SIG_DFL)\n"
          "        os.setsid()\n"
          "        os.chdir('/')\n"
          "        time.sleep(60)\n"
          "        os._exit(0)\n"
          f"    open({str(pidfile)!r}, 'w').write(str(pid))\n"
          "    time.sleep(30)\n"
          "signal.signal(signal.SIGTERM, onterm)\n"
          f"open({str(ready)!r}, 'w').write('1')\n"
          "time.sleep(60)\n")
    running = wait_state(node, held, {"running"})
    deadline = time.monotonic() + 60
    while not running.get("process_group_id") and time.monotonic() < deadline:
        time.sleep(0.05)
        running = node.call("status", **key(held))
    if not running.get("process_group_id"):
        raise AssertionError("process group was not recorded\n" + _diagnose_launch(node, held))
    # Wait for the handler and pid file before canceling to avoid racing setup.
    ready_deadline = time.monotonic() + 60
    while not ready.is_file() and time.monotonic() < ready_deadline:
        time.sleep(0.05)
    if not ready.is_file():
        raise AssertionError(
            "handler was not installed\n" + _diagnose_launch(node, held))
    cancel_result = _cancel(node, held)
    # Cancellation may need another bounded reap pass when the remote process
    # census is slow; require release of the seat before accepting the outcome.
    release_deadline = time.monotonic() + 120
    status = node.call("status", **key(held))
    while status["state"] != "released" and time.monotonic() < release_deadline:
        node.call("health")
        status = node.call("status", **key(held))
        if status["state"] != "released":
            time.sleep(0.1)
    assert status["state"] == "released", (
        f"cancellation did not release the seat within 120 seconds: {cancel_result!r}"
    )
    child = _child_pid(pidfile, node, held)
    try:
        # getpgid, not kill(pid, 0): a zombie is not a live grandchild, and
        # launchd's reap timing is global state left by earlier jobs.
        _wait_dead(child, node, held)
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass
    _free_tokens(node)


def test_kill_escalation_stops_when_the_pid_is_reused(monkeypatch):
    import goalflight_remote_ci_node as node

    signals = []

    def same(pid, started):
        del pid, started
        return not signals

    def fake_kill(pid, sig):
        del pid
        signals.append(sig)

    monkeypatch.setattr(node, "_same_process", same)
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 100)
    monkeypatch.setattr(node, "_private_tree_proof",
                        lambda state, cid, members=None, run=None: True)
    monkeypatch.setattr(node, "TREE_GRACE_SECONDS", 0)
    monkeypatch.setattr(node.os, "kill", fake_kill)
    assert node._signal_incarnation({}, 4321, (10, 20), 100) is True
    assert signals == [signal.SIGTERM]
    assert signal.SIGKILL not in signals


def test_same_boot_coalition_id_uses_xnu_monotonicity_without_parentage(tmp_path, monkeypatch):
    """XNU's boot-local monotonic ID makes the recorded coalition stable."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4242, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 7)
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    state = {
        "coalition_id": 100, "coalition_boot_session": "boot-a",
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-a",
        "workload_pid": 4242, "workload_start": [1, 2],
    }
    assert node._private_tree_proof(state, 100, [(99991, (1, 2))], run=run) is True


def test_mismatched_recorded_coalition_ids_are_not_private(tmp_path, monkeypatch):
    """Reject a wrapper record whose coalition ID differs from durable state."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4242, "start": [1, 2], "coalition_id": 101,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 7)
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    state = {
        "coalition_id": 100, "coalition_boot_session": "boot-a",
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-a",
        "workload_pid": 4242, "workload_start": [1, 2],
    }
    assert node._private_tree_proof(state, 100, run=run) is False


def test_stale_coalition_boot_session_is_not_proven_private(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4242, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-old",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 7)
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-new")
    state = {
        "coalition_id": 100, "coalition_boot_session": "boot-old",
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-old",
        "workload_pid": 4242, "workload_start": [1, 2],
    }
    assert node._private_tree_proof(state, 100, run=run) is False


def test_previous_boot_absent_job_releases_but_present_job_stays_held(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_boot_session": "boot-old",
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-new")
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    assert node.clear_tree(tmp_path, state, run) is True
    assert state["identity_status"] == "previous-boot"
    assert state["job_remove_pending"] is False

    monkeypatch.setattr(
        node, "_launchctl_jobs",
        lambda: {state["launch_label"]: (4242, None)},
    )
    assert node.clear_tree(tmp_path, state, run) is False


@pytest.mark.parametrize(
    ("recorded_boot", "current_boot"),
    [("boot-new", "boot-new"), (None, "boot-new"), ("boot-old", None)],
)
def test_same_or_missing_boot_does_not_prove_dead_job(
        tmp_path, monkeypatch, recorded_boot, current_boot):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
    }
    if recorded_boot is not None:
        state["coalition_boot_session"] = recorded_boot
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: current_boot)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    assert node.clear_tree(tmp_path, state, run) is False


def test_previous_boot_dead_holder_reaper_requires_absent_job(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 100,
    }
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4242, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-old",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-new")
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    assert node._workload_identity_is_gone(run, state) is True
    assert node._identity_allows_release(run, state) is True
    monkeypatch.setattr(
        node, "_launchctl_jobs",
        lambda: {state["launch_label"]: (4242, None)},
    )
    assert node._workload_identity_is_gone(run, state) is False


def test_operator_clear_releases_previous_boot_lease(tmp_path, monkeypatch):
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    state = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    state.update(
        workload_pid="4242", workload_start=[1, 2],
        coalition_id=100, coalition_boot_session="boot-old",
        holder_coalition_id=5, holder_coalition_boot_session="boot-old",
    )
    state.pop("pending_result", None)
    state.pop("identity_status", None)
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "result.json").unlink()
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4242, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-old",
    }), encoding="utf-8")
    (run / "command-started").touch()
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-new")
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    result = _clear_launch_failed(
        node, managed, run, remote,
        operator={"owner_host": "controller", "owner_pid": 123},
    )
    assert result["status"] == "cleared"
    released = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert released["state"] == "released"
    assert released["release_reason"] == "previous-boot"


def test_kill_escalation_rechecks_coalition_before_sigkill(monkeypatch):
    import goalflight_remote_ci_node as node

    signals = []

    def coalition(pid):
        del pid
        return 100 if not signals else 300

    monkeypatch.setattr(node, "_same_process", lambda pid, started: True)
    monkeypatch.setattr(node, "_coalition_id", coalition)
    monkeypatch.setattr(node, "_private_tree_proof",
                        lambda state, cid, members=None, run=None: True)
    monkeypatch.setattr(node, "TREE_GRACE_SECONDS", 0)
    monkeypatch.setattr(node.os, "kill", lambda pid, sig: signals.append(sig))
    assert node._signal_incarnation({}, 20, (99, 99), 100) is False
    assert signals == [signal.SIGTERM]
    assert signal.SIGKILL not in signals


def test_new_seat_pool_does_not_reuse_legacy_full_copy_slots(tmp_path, non_tmp_managed_base):
    import fcntl

    config, executor, _, node = _two_token(tmp_path, non_tmp_managed_base)
    managed = executor.root
    slot = managed / "repos" / "default" / "slots" / "s-01"
    slot.mkdir(parents=True)
    run = managed / "runs" / "legacyrun"
    run.mkdir(parents=True)
    (slot / "SLOT.json").write_text(json.dumps({
        "state": "leased", "lease_id": "legacyrun", "run_dir": str(run),
    }), encoding="utf-8")
    lock = (slot / "slot.lock").open("a+")
    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    remote = {
        "host": "h", "pid": "9", "start_token": "st", "run_dir": str(run),
        "lease_id": "legacyrun", "lease_token": "tok",
    }
    (run / "lease.json").write_text(json.dumps({
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": "legacyrun", "lease_token": "tok",
        "state": "running", "token_index": 0, "slot": str(slot),
        "run_directory": str(run), "remote_run": remote,
    }), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(RemoteRunner._owner()), encoding="utf-8")
    admission = managed / "admission"
    admission.mkdir(parents=True, exist_ok=True)
    (admission / "policy.json").write_text(
        json.dumps({"p_cores": 20, "token_pool_size": 2}), encoding="utf-8")
    try:
        fresh = wait_state(node, enqueue(node, "after-upgrade"), {"admitted"})
        assert str(fresh["slot"]).endswith("/seats/s-01")
        assert fresh["token_index"] == 1
    finally:
        lock.close()
        executor.close(config)


def test_directory_fsync_is_repeated_after_an_interrupted_append(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    directory_fsyncs = {"n": 0, "fail_once": True}

    def spy(fd):
        if not stat.S_ISDIR(os.fstat(fd).st_mode):
            return
        if directory_fsyncs["fail_once"]:
            directory_fsyncs["fail_once"] = False
            raise OSError("directory fsync interrupted")
        directory_fsyncs["n"] += 1

    monkeypatch.setattr(node.os, "fsync", spy)
    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    state = {"lease_id": "abc", "repo": "goal-flight", "release_reason": "completed"}
    with pytest.raises(OSError, match="directory fsync"):
        node.append_result(managed, state, run)
    node.append_result(managed, state, run)
    assert directory_fsyncs["n"] >= 1
    assert (managed / "results" / "index.jsonl").exists()


def test_result_index_append_is_durable_for_each_release_outcome(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-outcomes"
    run.mkdir(parents=True)
    result_path = run / "result.json"
    result_path.write_text(json.dumps({"returncode": 0, "status": "completed"}))
    state = {"lease_id": run.name, "release_reason": "completed"}
    fsync_kinds = []
    real_fsync = node.os.fsync

    def record_fsync(fd):
        fsync_kinds.append(stat.S_ISDIR(os.fstat(fd).st_mode))
        return real_fsync(fd)

    monkeypatch.setattr(node.os, "fsync", record_fsync)
    node.append_result(managed, state, run)
    state["release_reason"] = "different-reason"
    node.append_result(managed, state, run)
    state["release_reason"] = "completed"
    node.append_result(managed, state, run)
    result_path.write_text(json.dumps({"returncode": 1, "status": "completed"}))
    node.append_result(managed, state, run)

    assert fsync_kinds == [False, True] * 4
    rows = [json.loads(raw) for raw in (
        managed / "results" / "index.jsonl"
    ).read_text().splitlines()]
    assert [row["status"] for row in rows] == [
        "completed", "different-reason", "completed", "completed",
    ]
    assert [row["exit_code"] for row in rows] == [0, 0, 0, 1]
    assert len(rows) == 4
    assert node.archived_run(managed, run.name) == rows[-1]


def test_result_index_append_separates_torn_tail_and_completes_short_writes(
        tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-short-write"
    index = managed / "results" / "index.jsonl"
    run.mkdir(parents=True)
    index.parent.mkdir(parents=True)
    torn = b'{"run_id":"interrupted"'
    index.write_bytes(torn)
    real_write = node.os.write
    written_chunks = []
    offered_chunks = []

    def short_write(fd, data):
        offered = bytes(data)
        offered_chunks.append(offered)
        chunk = offered if offered == b"\n" else offered[:max(1, len(offered) // 2)]
        written_chunks.append(chunk)
        return real_write(fd, chunk)

    monkeypatch.setattr(node.os, "write", short_write)
    node.append_result(managed, {"lease_id": run.name}, run)

    assert offered_chunks[0] == b"\n"
    assert len(offered_chunks) > 2
    assert index.read_bytes().startswith(torn + b"\n")
    row_bytes = b"".join(written_chunks[1:])
    assert row_bytes.endswith(b"\n")
    assert json.loads(row_bytes)["run_id"] == run.name


def test_result_index_timestamps_are_taken_after_lock_acquisition(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / "lease-locked-time"
    run.mkdir(parents=True)
    lock_acquired = []
    real_flock = node.fcntl.flock

    def record_flock(fd, operation):
        result = real_flock(fd, operation)
        if operation == node.fcntl.LOCK_EX:
            lock_acquired.append(True)
        return result

    def locked_time():
        assert lock_acquired
        return 1234.5

    monkeypatch.setattr(node.fcntl, "flock", record_flock)
    monkeypatch.setattr(node.time, "time", locked_time)
    finish = node.append_result(
        managed, {"lease_id": run.name, "release_reason": "completed"}, run,
    )
    row = node.archived_run(managed, run.name)

    assert finish == 1234.5
    assert row["finish"] == finish
    assert "lease" not in row


def test_release_proof_failure_does_not_append_result(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / ("a" * 32)
    slot = managed / "repos" / "test-repo" / "seats" / "s-01"
    scratch = managed / "tmp" / run.name
    run.mkdir(parents=True)
    slot.mkdir(parents=True)
    scratch.mkdir(parents=True)
    lease = {
        "lease_id": run.name, "state": "draining", "token_index": 0,
        "slot": str(slot),
    }
    node.write_json(run / "lease.json", lease)
    snapshots = iter(([(os.getpid(), str(slot))],))
    monkeypatch.setattr(node, "cwd_snapshot", lambda: next(snapshots))
    calls = []
    append = node.append_result

    def record_append(*args, **kwargs):
        calls.append("append")
        return append(*args, **kwargs)

    monkeypatch.setattr(node, "append_result", record_append)
    assert node._mark_released(managed, run, lease, "completed") is None
    assert calls == []
    assert scratch.is_dir()
    assert not (managed / "results" / "index.jsonl").exists()

    events = []

    def ordered_append(*args, **kwargs):
        events.append("append")
        return append(*args, **kwargs)

    publish = node._publish_staged_json

    def ordered_publish(*args, **kwargs):
        events.append("publish")
        return publish(*args, **kwargs)

    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(node, "append_result", ordered_append)
    monkeypatch.setattr(node, "_publish_staged_json", ordered_publish)
    released = node._mark_released(managed, run, lease, "completed")
    assert released["state"] == "released"
    row = node.archived_run(managed, run.name)
    assert row["finish"] == released["released_at"]
    assert "lease" not in row
    assert events[0] == "append" and events[1:] == ["publish"]


def test_result_readers_skip_bad_lines_and_match_valid_row_semantics(tmp_path):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    index = managed / "results" / "index.jsonl"
    index.parent.mkdir(parents=True)
    first = {"run_id": "duplicate", "finish": 1.0, "payload": "x" * 120_000}
    other = {"run_id": "other", "finish": 2.0}
    missing_keys = {"unrelated": True}
    latest = {"run_id": "duplicate", "finish": 3.0, "payload": "y" * 120_000}
    index.write_bytes(
        b"\n".join(json.dumps(row).encode() for row in (
            first, other, missing_keys, [], latest,
        )) + b"\n\n{\"run_id\":\"torn\"\n\xff\n"
    )

    # On valid dict rows these are the original readers' results. The candidate
    # also skips blank, torn, invalid UTF-8, and non-dict rows individually.
    ids, finish_times = node._result_index_summary(managed)
    assert ids == {"duplicate", "other"}
    assert finish_times == {"duplicate": 3.0, "other": 2.0}
    assert node.archived_run(managed, "duplicate") == latest
    print("MIXED-FILE: PASS; valid rows match and malformed lines are skipped")


def test_result_id_and_finish_readers_open_index_once(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    index = managed / "results" / "index.jsonl"
    index.parent.mkdir(parents=True)
    index.write_text('{"run_id":"same","finish":1}\n')
    real_open = Path.open
    opened = []

    def count_index_open(path, *args, **kwargs):
        if path == index:
            opened.append(path)
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", count_index_open)
    assert node._result_index_summary(managed) == ({"same"}, {"same": 1})
    assert len(opened) == 1


def test_result_readers_stream_a_300mb_index_under_64mb(tmp_path):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    index = managed / "results" / "index.jsonl"
    index.parent.mkdir(parents=True)
    row = b'{"run_id":"same","finish":1,"padding":"' + b"x" * 12_000 + b'"}\n'
    target_bytes = 300 * 1024 * 1024
    with index.open("wb") as output:
        for _ in range((target_bytes + len(row) - 1) // len(row)):
            output.write(row)
    assert index.stat().st_size >= target_bytes

    reader = (
        "import pathlib,sys,tracemalloc; "
        "sys.path.insert(0,sys.argv[1]); "
        "import goalflight_remote_ci_node as node; "
        "tracemalloc.start(); "
        "node._result_index_summary(pathlib.Path(sys.argv[2])); "
        "node.archived_run(pathlib.Path(sys.argv[2]),'same'); "
        "print(tracemalloc.get_traced_memory()[1])"
    )
    measured = subprocess.run(
        [sys.executable, "-c", reader, str(Path(node.__file__).parent),
         str(managed)], capture_output=True, text=True, timeout=180, check=True,
    )
    peak = int(measured.stdout.strip())
    assert peak < 64 * 1024 * 1024
    print(f"MEMORY: PASS peak={peak} bytes; limit={64 * 1024 * 1024} bytes")


def _lease_run(tmp_path, **fields):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "abc", "state": "running"}
    state.update(fields)
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    return node, run, state


def test_workload_wrapper_replaces_environment_before_command(tmp_path):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    workload_probe = tmp_path / "workload-credential-presence.json"
    workload_code = (
        "import json,os,sys; "
        f"json.dump({{'credential_present':'FAKE_SERVICE_TOKEN' in os.environ}}, "
        "open(sys.argv[1], 'w'))"
    )
    env = {
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
    }
    spec_path = run / "workload-spec.json"
    spec_path.write_text(json.dumps({
        "argv": [sys.executable, "-c", workload_code, str(workload_probe)],
        "cwd": "",
        "env": env,
        "emit_receipt": False,
    }), encoding="utf-8")
    (run / "lease.json").write_text(json.dumps({
        "deadline_epoch": time.time() + 10,
        "started_at": time.time(),
    }), encoding="utf-8")
    gate = run / "workload-go"
    gate.touch()

    inherited_env = os.environ.copy()
    inherited_env["FAKE_SERVICE_TOKEN"] = "not-a-real-value"
    result = subprocess.run(
        [sys.executable, "-c", node._WORKLOAD_WRAPPER, str(spec_path), str(gate)],
        env=inherited_env, capture_output=True, text=True, timeout=10,
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(workload_probe.read_text(encoding="utf-8")) == {
        "credential_present": False,
    }


def test_spawn_detached_uses_a_new_session_and_redirected_streams(monkeypatch):
    import goalflight_remote_ci_node as node

    seen = {}
    sentinel = object()

    def fake_popen(argv, **kwargs):
        seen["argv"] = argv
        seen.update(kwargs)
        return sentinel

    monkeypatch.setattr(node.subprocess, "Popen", fake_popen)
    assert node._spawn_detached(["/bin/sleep", "1"]) is sentinel
    assert seen["start_new_session"] is True
    assert seen["stdin"] == node.subprocess.DEVNULL
    assert seen["stdout"] == node.subprocess.DEVNULL
    assert seen["stderr"] == node.subprocess.DEVNULL


def test_detached_launch_persists_pid_start_and_group_before_opening_gate(
        tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "a" * 32, "state": "running"}
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    seen = {"spawned": False, "fsyncs": 0}

    class Process:
        pid = 4242

        def poll(self):
            return None

    process = Process()

    def spawn(argv, **kwargs):
        seen["spawned"] = True
        assert kwargs["stdin"] == node.subprocess.DEVNULL
        assert kwargs["env"] == {
            node._LEASE_ENV_MARKER: state["lease_id"],
        }
        assert Path(argv[2]).name == "workload-spec.json"
        return process

    original_fsync = node._fsync_file

    def fsync(path):
        if Path(path).name == "lease.json":
            seen["fsyncs"] += 1
            if seen["fsyncs"] == 2:
                lease = json.loads(Path(path).read_text(encoding="utf-8"))
                assert lease["workload_pid"] == str(process.pid)
                assert lease["workload_start"] == [10, 20]
                assert lease["process_group_id"] == process.pid
        return original_fsync(path)

    monkeypatch.setattr(node, "_spawn_detached", spawn)
    monkeypatch.setattr(
        node, "_process_group_identity", lambda pid: (pid, (10, 20)),
    )
    monkeypatch.setattr(node, "_verify_incarnation", lambda pid, started: True)
    monkeypatch.setattr(node, "_fsync_file", fsync)
    launched = node._submit_workload(
        run, state, [sys.executable, "-c", "pass"], {}, str(tmp_path),
    )

    assert seen["spawned"] is True
    assert launched == (4242, (10, 20), 4242, process)
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["launch_method"] == "process-group"
    assert lease["workload_pid"] == "4242"
    assert lease["workload_start"] == [10, 20]
    assert lease["process_group_id"] == 4242
    assert "launch_label" not in lease
    assert "launch_submitted" not in lease
    assert (run / "workload-go").is_file()


def test_detached_launch_kills_child_when_lease_identity_is_not_durable(
        tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "b" * 32, "state": "running"}
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")

    class Process:
        pid = 4242
        alive = True

        def poll(self):
            return None if self.alive else 0

        def terminate(self):
            self.alive = False

        def kill(self):
            self.alive = False

        def wait(self, timeout=None):
            self.alive = False
            return 0

    process = Process()

    def spawn(argv, **kwargs):
        del argv, kwargs
        return process

    fsyncs = {"lease": 0}

    def fsync(path):
        if Path(path).name == "lease.json":
            fsyncs["lease"] += 1
            return fsyncs["lease"] < 2
        return True

    monkeypatch.setattr(node, "_spawn_detached", spawn)
    monkeypatch.setattr(
        node, "_process_group_identity", lambda pid: (pid, (10, 20)),
    )
    monkeypatch.setattr(
        node, "_verify_incarnation", lambda _pid, _started: process.alive,
    )
    monkeypatch.setattr(node, "_fsync_file", fsync)
    error = node._submit_workload(
        run, state, [sys.executable, "-c", "pass"], {}, str(tmp_path),
    )
    assert error == "lease process identity could not be made durable"
    assert state["launch_failed"] is True
    assert process.alive is False
    assert not (run / "workload-go").exists()


def test_unreadable_unmarked_process_keeps_census_unknown(monkeypatch):
    import goalflight_remote_ci_node as node

    state = {"lease_id": "d" * 32, "acquired_at": 2_000.0}
    monkeypatch.setattr(node, "_all_pids", lambda: [20])
    monkeypatch.setattr(node, "_process_info", lambda _pid: None)
    monkeypatch.setattr(node, "_kinfo_effective_uid", lambda _pid: os.getuid())
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: True)
    monkeypatch.setattr(node.os, "kill", lambda *_args: None)
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: None)
    assert node._lease_process_members("d" * 32, state=state) is None


def test_cancel_kills_the_complete_detached_process_group(tmp_path):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    child_pid_path = tmp_path / "child.pid"
    child_code = "import time; time.sleep(60)"
    launcher_code = (
        "import subprocess,sys,time; "
        f"child=subprocess.Popen([sys.executable,'-c',{child_code!r}]); "
        f"open({str(child_pid_path)!r},'w').write(str(child.pid)); "
        "time.sleep(60)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", launcher_code], start_new_session=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    group_id = process.pid
    try:
        deadline = time.monotonic() + 5
        while not child_pid_path.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert child_pid_path.exists(), "workload child did not start"
        child_pid = int(child_pid_path.read_text(encoding="utf-8"))
        identity = None
        while time.monotonic() < deadline:
            identity = node._process_group_identity(process.pid)
            if identity is not None:
                break
            time.sleep(0.02)
        assert identity is not None
        assert identity[0] == process.pid == os.getpgid(child_pid)

        state = {
            "lease_id": "f" * 32, "state": "draining",
            "launch_method": "process-group",
            "workload_pid": str(process.pid),
            "workload_start": list(identity[1]),
            "process_group_id": identity[0],
        }
        (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
        (run / "wrapper-identity.json").write_text(json.dumps({
            "pid": process.pid, "start": list(identity[1]),
            "process_group_id": identity[0],
        }), encoding="utf-8")

        assert node.clear_tree(tmp_path, state, run) is True
        process.wait(timeout=5)
        deadline = time.monotonic() + 5
        while node._pid_exists(child_pid) is not False and time.monotonic() < deadline:
            time.sleep(0.02)
        assert node._pid_exists(child_pid) is False
    finally:
        if process.poll() is None:
            try:
                os.killpg(group_id, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)


def test_survival_test_confirms_receipt_after_launcher_exits(tmp_path):
    node_script = ROOT / "scripts" / "goalflight_remote_ci_node.py"
    managed = tmp_path / "managed"
    base = [sys.executable, str(node_script), "survival-test",
            "--managed-root", str(managed)]
    launched = subprocess.run(
        [*base, "launch"], capture_output=True, text=True, timeout=10,
    )
    assert launched.returncode == 0, launched.stderr
    test_id = json.loads(launched.stdout)["test_id"]

    verified = subprocess.run(
        [*base, "verify", test_id], capture_output=True, text=True, timeout=25,
    )
    assert verified.returncode == 0, verified.stderr
    assert json.loads(verified.stdout) == {
        "status": "completed", "test_id": test_id,
        "pid": json.loads(launched.stdout)["pid"], "receipt_written": True,
    }


def test_detached_workload_survives_sighup_to_its_old_session(tmp_path):
    import goalflight_remote_ci_node as node

    node_script_dir = ROOT / "scripts"
    managed = tmp_path / "managed"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(node_script_dir) + os.pathsep + env.get("PYTHONPATH", "")
    launcher = (
        "import json,time,goalflight_remote_ci_node as n; "
        f"print(json.dumps(n._survival_test_launch({str(managed)!r})),flush=True); "
        "time.sleep(30)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", launcher], env=env, start_new_session=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    test_id = None
    try:
        ready, _, _ = select.select([process.stdout], [], [], 10)
        assert ready, "detached test launcher did not report its id"
        launched = json.loads(process.stdout.readline())
        test_id = launched["test_id"]
        os.killpg(process.pid, signal.SIGHUP)
        process.wait(timeout=10)
        assert process.returncode == -signal.SIGHUP

        node_script = ROOT / "scripts" / "goalflight_remote_ci_node.py"
        verified = subprocess.run(
            [sys.executable, str(node_script), "survival-test",
             "--managed-root", str(managed), "verify", test_id],
            capture_output=True, text=True, timeout=25,
        )
        assert verified.returncode == 0, verified.stderr
        assert json.loads(verified.stdout)["receipt_written"] is True
    finally:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)
        if test_id:
            record_path = managed / "survival-tests" / test_id / "launch.json"
            if record_path.exists():
                record = json.loads(record_path.read_text(encoding="utf-8"))
                pid = int(record["pid"])
                started = node._as_start(record["start"])
                identity = node._process_group_identity(pid)
                if (identity == (int(record["process_group_id"]), started)
                        and node._verify_incarnation(pid, started) is True):
                    try:
                        os.killpg(identity[0], signal.SIGKILL)
                    except ProcessLookupError:
                        pass


def test_exited_job_without_holder_proof_can_release_an_empty_tree(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 42, "start": [10, 20],
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: ("exited", None, 19))
    removed = []
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: removed.append(label) or True)
    # The launcher exited before command-started, so there is no workload tree.
    assert not node._workload_released(run, state)
    assert node.clear_tree(tmp_path, state, run) is True
    assert state["exit_code"] == 19
    assert state["exit_known"] is True
    assert removed == [state["launch_label"]]

    started = tmp_path / "started"
    started.mkdir()
    started_state = {
        "lease_id": "started", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.started",
    }
    (started / "lease.json").write_text(json.dumps(started_state), encoding="utf-8")
    (started / "wrapper-identity.json").write_text(json.dumps({
        "pid": 42, "start": [10, 20],
    }), encoding="utf-8")
    (started / "workload-go").touch()
    assert node._workload_released(started, started_state)
    assert node.clear_tree(tmp_path, started_state, started) is False
    assert removed == [state["launch_label"]]


def test_detached_launch_rejects_an_unexpected_process_group(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "c" * 32, "state": "running"}
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    class Process:
        pid = 42
        alive = True

        def poll(self):
            return None if self.alive else 0

        def terminate(self):
            self.alive = False

        def wait(self, timeout=None):
            self.alive = False
            return 0

    process = Process()
    monkeypatch.setattr(node, "_spawn_detached", lambda *_args, **_kwargs: process)
    monkeypatch.setattr(node, "_process_group_identity", lambda _pid: (99, (10, 20)))
    monkeypatch.setattr(node, "_verify_incarnation", lambda *_args: process.alive)
    launched = node._submit_workload(run, state, ["/bin/sleep", "1"], {}, "")
    assert launched == "workload process identity could not be recorded"
    assert process.alive is False
    assert not (run / "workload-go").exists()
    assert state["launch_method"] == "process-group"
    assert state["launch_failed"] is True


def test_unrecorded_coalition_does_not_count_as_an_empty_tree(tmp_path, monkeypatch):
    node, run, state = _lease_run(
        tmp_path, launch_label="com.goalflight.remote-ci.abc")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: ("running", 40, None))
    monkeypatch.setattr(node, "_stable_identity", lambda pid: None)
    assert node.clear_tree(tmp_path, state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["launch_label"] == "com.goalflight.remote-ci.abc"
    assert lease["job_remove_pending"] is True


def test_failed_coalition_query_of_a_live_pid_is_unknown(monkeypatch):
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(node, "_all_pids", lambda: [10, 11])
    monkeypatch.setattr(node, "_pid_exists", lambda pid: True)

    def coalition(pid):
        if pid == 10:
            return None
        return 7

    monkeypatch.setattr(node, "_coalition_id", coalition)
    assert node._coalition_members(100) is None


def test_member_dying_during_the_final_check_is_not_an_empty_tree(monkeypatch):
    """A death during the confirming check is not an empty coalition.

    The child born as that member exits is invisible to the raced pass.
    The next complete pass must see it. Returning [] here is the bug.
    """
    import goalflight_remote_ci_node as node

    snapshots = iter([[10], [10], [11], [11]])

    def all_pids():
        return list(next(snapshots))

    monkeypatch.setattr(node, "_all_pids", all_pids)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: True)
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 100)
    monkeypatch.setattr(node, "_start_time", lambda pid: (5, pid))
    monkeypatch.setattr(node, "_same_process", lambda pid, started: pid != 10)
    assert node._coalition_members(100) == [(11, (5, 11))]


def test_complete_rescan_after_a_mid_check_death_proves_empty(monkeypatch):
    import goalflight_remote_ci_node as node

    snapshots = iter([[10], [10], [99], [99]])

    def all_pids():
        return list(next(snapshots))

    def coalition(pid):
        return 100 if pid == 10 else 7

    monkeypatch.setattr(node, "_all_pids", all_pids)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: True)
    monkeypatch.setattr(node, "_coalition_id", coalition)
    monkeypatch.setattr(node, "_start_time", lambda pid: (5, pid))
    monkeypatch.setattr(node, "_same_process", lambda pid, started: False)
    assert node._coalition_members(100) == []


def test_pid_that_vanishes_during_classify_does_not_end_the_pass(monkeypatch):
    """A member that disappears while it is being classified is not an empty tree.

    The pid list can omit a child that already exists. A process that was
    read in this coalition and then vanished must start another full pass.
    A process that was already gone before its coalition was read is not
    that member; otherwise a busy machine could never prove a tree empty.
    """
    import goalflight_remote_ci_node as node

    snapshots = iter([[10], [10], [11], [11]])
    reads = {"n": 0}

    def all_pids():
        return list(next(snapshots))

    def coalition(pid):
        if pid != 10:
            return 100
        reads["n"] += 1
        return 100 if reads["n"] == 1 else None

    monkeypatch.setattr(node, "_all_pids", all_pids)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: pid != 10)
    monkeypatch.setattr(node, "_coalition_id", coalition)
    monkeypatch.setattr(node, "_start_time", lambda pid: None if pid == 10 else (5, pid))
    monkeypatch.setattr(node, "_same_process", lambda pid, started: pid != 10)
    assert node._coalition_members(100) == [(11, (5, 11))]


def test_child_born_during_the_scan_is_not_an_empty_tree(monkeypatch):
    import goalflight_remote_ci_node as node

    calls = {"n": 0}

    def all_pids():
        calls["n"] += 1
        if calls["n"] == 1:
            return [10]
        return [11]

    monkeypatch.setattr(node, "_all_pids", all_pids)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: pid != 10)
    monkeypatch.setattr(node, "_coalition_id", lambda pid: None if pid == 10 else 100)
    monkeypatch.setattr(node, "_start_time", lambda pid: (5, 5))
    assert node._coalition_members(100) == [(11, (5, 5))]


def test_complete_scan_with_no_members_is_empty(monkeypatch):
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(node, "_all_pids", lambda: [10])
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 7)
    assert node._coalition_members(100) == []


def test_membership_and_start_must_name_one_incarnation(monkeypatch):
    import goalflight_remote_ci_node as node

    calls = {"n": 0}

    def coalition(pid):
        del pid
        calls["n"] += 1
        return 100 if calls["n"] % 2 == 1 else 300

    monkeypatch.setattr(node, "_all_pids", lambda: [20])
    monkeypatch.setattr(node, "_pid_exists", lambda pid: True)
    monkeypatch.setattr(node, "_coalition_id", coalition)
    monkeypatch.setattr(node, "_start_time", lambda pid: (99, 99))
    assert node._coalition_members(100) is None


def test_exit_status_is_stored_before_the_job_is_removed(tmp_path, monkeypatch):
    node, run, state = _lease_run(
        tmp_path,
        launch_label="com.goalflight.remote-ci.abc",
        coalition_id=100,
        coalition_boot_session="boot-a",
        holder_coalition_id=5,
        holder_coalition_boot_session="boot-a",
        workload_pid="40",
        workload_start=[1, 2],
    )
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 40, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    (run / "command-started").touch()
    (run / "exit.json").write_text(json.dumps({
        "pid": 40, "returncode": 19, "signal": None,
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_id", lambda _pid: 5)
    monkeypatch.setattr(node, "_verify_incarnation", lambda *_args: False)
    monkeypatch.setattr(node, "_coalition_members", lambda _cid: [])
    removed = []

    def remove(label, **_kwargs):
        lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
        assert (run / "exit.json").is_file()
        assert lease["exit_known"] is True
        assert lease["exit_code"] == 19
        removed.append(label)
        return True

    monkeypatch.setattr(node, "_remove_job", remove)
    assert node.clear_tree(tmp_path, state, run) is True
    assert removed == [state["launch_label"]]
    assert state["exit_known"] is True
    assert state["exit_code"] == 19
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["exit_code"] == 19
    assert node._terminal_result({"exit_known": False})["status"] == "died"
    assert node._terminal_result({"exit_known": False})["returncode"] == 2
    assert node._terminal_result({"exit_known": True, "exit_code": 19})["status"] == "died"


def test_failed_job_removal_stays_tracked_for_reap(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / "abc"
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    (root / "queue.lock").write_text("", encoding="utf-8")
    state = {
        "lease_id": "abc", "lease_token": "tok", "state": "running",
        "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 100, "coalition_boot_session": "boot-a",
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-a",
        "workload_pid": "40", "workload_start": [1, 2],
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 40, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 5)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: ("exited", None, 3))
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: False)
    first = node.finish_dead_workload(root, run, dict(state), "deadline")
    assert first["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["launch_label"] == "com.goalflight.remote-ci.abc"
    assert lease["job_remove_pending"] is True
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: True)
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    second = node.finish_dead_workload(root, run, lease, "deadline")
    assert second["status"] == "cancelled"
    assert json.loads((run / "lease.json").read_text(encoding="utf-8"))["state"] == "released"


def test_capacity_is_not_released_before_the_job_is_gone(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / "abc"
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    (root / "queue.lock").write_text("", encoding="utf-8")
    state = {
        "lease_id": "abc", "lease_token": "tok", "state": "running",
        "token_index": 0, "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 100, "holder_coalition_id": 5,
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "clear_tree", lambda *args, **kwargs: True)
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: False)
    token = (run / "token-standin").open("a+")
    try:
        node._release_holder(root, run, dict(state), token)
    finally:
        token.close()
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["job_remove_pending"] is True
    assert not (managed / "results" / "index.jsonl").exists()
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: True)
    token = (run / "token-standin").open("a+")
    try:
        node._release_holder(root, run, lease, token)
    finally:
        token.close()
    released = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert released["state"] == "released"
    assert released["job_remove_pending"] is False


def _dead_holder_request(tmp_path, monkeypatch, *, state_name, deadline_offset):
    import builtins
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    remote = {
        "host": "h", "pid": "44", "start_token": "st",
        "run_dir": str(run), "lease_id": "abc", "lease_token": "tok",
    }
    owner = {"owner_host": "h", "owner_pid": 1, "owner_start_token": "st",
             "owner_identity": "t"}
    state = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": "abc", "lease_token": "tok", "state": state_name,
        "token_index": 0, "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 100, "coalition_boot_session": "boot-a",
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-a",
        "deadline_epoch": time.time() + deadline_offset,
        "remote_run": remote, "job_remove_pending": True,
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 40, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 5)
    return node, managed, run, remote, owner


def test_draining_lease_retries_removal_before_the_deadline(tmp_path, monkeypatch):
    node, managed, run, remote, owner = _dead_holder_request(
        tmp_path, monkeypatch, state_name="draining", deadline_offset=3600)
    removes = {"n": 0}

    def remove(label, **_kwargs):
        del label
        removes["n"] += 1
        return False

    monkeypatch.setattr(node, "_remove_job", remove)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    result = node.dispatch({
        "operation": "cancel", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok", "identity": remote, "expected_owner": owner,
    })
    assert removes["n"] >= 1
    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"


def test_draining_lease_without_launch_identity_keeps_capacity(tmp_path, monkeypatch):
    """Pre-deadline reap must not treat 'no label' as an empty tree."""
    import builtins
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    slot = tmp_path / "slot"
    slot.mkdir()
    remote = {
        "host": "h", "pid": "44", "start_token": "st",
        "run_dir": str(run), "lease_id": "abc", "lease_token": "tok",
    }
    owner = {"owner_host": "h", "owner_pid": 1, "owner_start_token": "st",
             "owner_identity": "t"}
    state = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": "abc", "lease_token": "tok", "state": "draining",
        "token_index": 0, "slot": str(slot),
        "deadline_epoch": time.time() + 3600,
        "remote_run": remote,
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [os.getpid()])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    result = node.dispatch({
        "operation": "cancel", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok", "identity": remote, "expected_owner": owner,
    })
    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: None)
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    again = node.dispatch({
        "operation": "cancel", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok", "identity": remote, "expected_owner": owner,
    })
    assert again["status"] == "unknown"
    assert json.loads((run / "lease.json").read_text(encoding="utf-8"))["state"] == "draining"


def test_cwd_intruders_sees_through_a_symlink(tmp_path):
    """lsof reports the resolved cwd. The stored slot path may be the link."""
    import goalflight_remote_ci_node as node

    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=real)
    try:
        found = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            found = node.cwd_intruders([link])
            if found and proc.pid in found:
                break
            time.sleep(0.05)
        assert found is not None and proc.pid in found
        state = {"lease_id": "abc", "state": "draining", "slot": str(link)}
        run = tmp_path / "run"
        run.mkdir()
        (run / "lease.json").write_text("{}", encoding="utf-8")
        assert node.clear_tree(tmp_path, state, run) is False
    finally:
        proc.kill()
        proc.wait(timeout=5)


def test_cwd_intruders_matches_a_case_variant(tmp_path):
    """Same directory, different spelling. realpath keeps the caller's case."""
    import goalflight_remote_ci_node as node

    real = tmp_path / "CaseSlot"
    real.mkdir()
    variant = tmp_path / "caseslot"
    assert variant.exists()
    assert os.stat(real).st_ino == os.stat(variant).st_ino
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=real)
    try:
        found = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            found = node.cwd_intruders([variant])
            if found and proc.pid in found:
                break
            time.sleep(0.05)
        assert found is not None and proc.pid in found
    finally:
        proc.kill()
        proc.wait(timeout=5)


def test_unreadable_cwd_liveness_is_not_an_empty_slot(tmp_path, monkeypatch):
    """EPERM is not ESRCH. An unverifiable occupant keeps the slot."""
    import goalflight_remote_ci_node as node

    real = tmp_path / "real"
    real.mkdir()
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=real)
    real_getpgid = os.getpgid
    try:
        seen = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            seen = node.cwd_intruders([real])
            if seen and proc.pid in seen:
                break
            time.sleep(0.05)
        else:
            raise AssertionError("cwd occupant was not visible")

        def getpgid(pid):
            if int(pid) == proc.pid:
                raise PermissionError(1, "Operation not permitted")
            return real_getpgid(pid)

        monkeypatch.setattr(node.os, "getpgid", getpgid)
        assert node.cwd_intruders([real]) is None
    finally:
        proc.kill()
        proc.wait(timeout=5)


def test_absent_launch_with_a_live_cwd_is_not_empty(tmp_path, monkeypatch):
    """Intent without launch_submitted, job absent, someone still in the dir."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "slot": str(run),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=run)
    try:
        seen = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            seen = node.cwd_intruders([run])
            if seen and proc.pid in seen:
                break
            time.sleep(0.05)
        else:
            raise AssertionError("cwd occupant was not visible")
        assert node.clear_tree(tmp_path, state, run) is False
    finally:
        proc.kill()
        proc.wait(timeout=5)


def test_live_wrapper_outside_an_empty_cwd_keeps_the_slot(tmp_path, monkeypatch):
    """launch_submitted, absent listing, empty cwd, wrapper alive elsewhere."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time(),
        "slot": str(run),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps(
        {"pid": 4242, "start": [1, 2], "coalition_id": 100,
         "boot_session": "boot-a"}), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(node, "_same_process", lambda pid, started: True)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: True)
    assert node.clear_tree(tmp_path, state, run) is False


def test_absent_submit_without_a_wrapper_identity_is_not_released(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time() - 120,
        "slot": str(run),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    assert node.clear_tree(tmp_path, state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] != "released"
    assert lease.get("identity_status") == "unproven"


def test_ambiguous_launch_failure_is_not_an_empty_tree(tmp_path, monkeypatch):
    """launch-failed plus an absent listing and no identity is not empty."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time() - 120,
        "release_reason": "launch-failed",
        "slot": str(run),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    assert node.clear_tree(tmp_path, state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease.get("identity_status") == "unproven"
    assert lease.get("state") != "released"


def _launch_failed_empty_run(tmp_path, monkeypatch):
    """The 2026-10-29 draining lease: submit failed before any workload existed.

    ``launch_label`` is the durable job name. The lease has no ``label`` or
    ``job_label`` field. There is no wrapper identity, command-started marker,
    or exit record, and holder.lock is free.
    """
    import builtins
    import goalflight_remote_ci_node as node

    lease_id = "f8b61f189c614d088ee3de966f8dd14f"
    managed = tmp_path / "managed"
    run = managed / "runs" / lease_id
    run.mkdir(parents=True)
    (managed / "admission").mkdir()
    (managed / "admission" / "queue.lock").write_text("", encoding="utf-8")
    pending = {
        "returncode": 2,
        "status": "setup-failed",
        "command_started": False,
        "error": "launchctl submit failed",
    }
    remote = {
        "host": "ci-host",
        "pid": "354",
        "start_token": "start-token",
        "run_dir": str(run),
        "lease_id": lease_id,
        "lease_token": "lease-token",
    }
    owner = {
        "owner_host": "laptop",
        "owner_pid": 3278,
        "owner_start_token": "owner-start",
        "owner_identity": "owner",
    }
    lease = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": lease_id,
        "lease_token": "lease-token",
        "box": "ci-host-3",
        "repo": "sample-sim",
        "state": "draining",
        "release_reason": "launch-failed",
        "job_remove_pending": True,
        "identity_status": "unproven",
        "workload_pid": None,
        "holder_coalition_id": 16077,
        "holder_coalition_boot_session": "boot-a",
        "launch_label": "com.goalflight.remote-ci." + lease_id,
        "launch_submitted": True,
        "launch_intent_at": time.time() - 3600,
        "token_index": 0,
        "pending_result": pending,
        "remote_run": remote,
        "run_directory": str(run),
    }
    assert "label" not in lease and "job_label" not in lease
    (run / "lease.json").write_text(json.dumps(lease), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    (run / "result.json").write_text(json.dumps(pending), encoding="utf-8")
    (run / "command.json").write_text("{}", encoding="utf-8")
    (run / "command.lock").write_text("", encoding="utf-8")
    (run / "holder.lock").write_text("", encoding="utf-8")
    (run / "stderr").write_text("", encoding="utf-8")
    (run / "stdout").write_text("", encoding="utf-8")
    (run / "workload-launch.py").write_text("", encoding="utf-8")
    (run / "workload-spec.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    return node, managed, run, remote


def _clear_launch_failed(
        node, managed, run, remote, *, identity=True, operator=None):
    request = {
        "operation": "clear",
        "managed_root": str(managed),
        "box": "ci-host-3",
        "p_cores": 8,
        "token_pool_size": 8,
        "run_dir": str(run),
        "lease_token": "lease-token",
    }
    if identity:
        request["identity"] = {
            "pid": remote["pid"],
            "start_token": remote["start_token"],
            "run_dir": remote["run_dir"],
        }
    if operator is not None:
        request["operator"] = operator
    return node.dispatch(request)


def test_launch_failed_absent_label_returns_the_token(tmp_path, monkeypatch):
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == {0}
    result = _clear_launch_failed(node, managed, run, remote)
    assert result["status"] == "cleared"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "released"
    assert lease["job_remove_pending"] is False
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == set()
    assert not (run / "wrapper-identity.json").exists()
    assert not (run / "command-started").exists()


def test_clear_without_identity_requires_unlaunched_empty_proof(tmp_path, monkeypatch):
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: {})
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    operator = {
        "owner_host": "controller", "owner_pid": 123,
        "owner_start_token": "controller-start", "owner_identity": "controller:123",
    }
    result = _clear_launch_failed(
        node, managed, run, remote, identity=False, operator=operator,
    )
    assert result["status"] == "cleared"
    event = json.loads((managed / "admission" / "audit.log").read_text().splitlines()[-1])
    assert event["identity_absent"] is True
    assert event["caller"] == operator


def test_clear_without_identity_keeps_lease_when_unlaunched_proof_fails(
        tmp_path, monkeypatch):
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: None)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    with pytest.raises(ValueError, match="unknown identity"):
        _clear_launch_failed(
            node, managed, run, remote, identity=False,
            operator={"owner_host": "controller", "owner_pid": 123},
        )
    assert node.read_json(run / "lease.json")["state"] == "draining"
    event = json.loads((managed / "admission" / "audit.log").read_text().splitlines()[-1])
    assert event["action"] == "operator-clear"
    assert event["result"] == "refused"
    assert event["identity_absent"] is True
    assert event["caller"] == {"owner_host": "controller", "owner_pid": 123}


def test_clear_cli_allows_identity_free_operator_request(monkeypatch, capsys):
    calls = []

    class Node:
        def call(self, operation, **values):
            calls.append((operation, values))
            if operation == "list":
                return [{"run_directory": "/managed/run", "lease_token": "lease"}]
            return {"status": "cleared"}

    node = Node()

    class Runner:
        def __init__(self, _config):
            self.nodes = {"box-a": node}

        def _node_for_lease(self, _configured, _lease):
            return node

        @staticmethod
        def _owner():
            return {"owner_host": "controller", "owner_pid": 123}

    monkeypatch.setattr(ci, "load_config", lambda _path: object())
    monkeypatch.setattr(ci, "RemoteRunner", Runner)

    assert ci.main([
        "--config", "unused.json", "clear", "--box", "box-a",
        "--run-dir", "/managed/run", "--lease-token", "lease",
    ]) == 0
    assert calls[0] == ("list", {"lease_id": "run"})
    assert calls[1][0] == "clear"
    assert calls[1][1]["identity"] is None
    assert calls[1][1]["operator"] == {"owner_host": "controller", "owner_pid": 123}
    assert json.loads(capsys.readouterr().out) == {"status": "cleared"}


def test_gc_cli_reports_all_boxes_and_fails_when_one_box_times_out(
        monkeypatch, capsys):
    class Node:
        def __init__(self, result=None, error=None):
            self.result, self.error = result, error

        def call(self, operation, **_values):
            assert operation == "gc"
            if self.error is not None:
                raise self.error
            return self.result

    class Runner:
        def __init__(self, _config):
            self.nodes = {
                "healthy": Node([{"class": "ELIGIBLE", "path": "/runs/old"}]),
                "slow": Node(error=ci.RemoteTransportTimeoutError(
                    "command timed out after 30s",
                )),
            }

    monkeypatch.setattr(ci, "load_config", lambda _path: object())
    monkeypatch.setattr(ci, "RemoteRunner", Runner)

    exit_code = ci.main(["--config", "unused.json", "gc"])

    output = capsys.readouterr().out
    report = json.loads(output)
    assert exit_code != 0
    assert report == [
        {"box": "healthy", "rows": [{"class": "ELIGIBLE", "path": "/runs/old"}]},
        {"box": "slow", "error": "command timed out after 30s"},
    ]


def test_setup_failed_unstarted_lease_frees_its_seat(tmp_path, monkeypatch):
    """launchctl submit failed and the command never started: nothing to drain.

    An unreadable launchd listing used to leave this lease draining, and the
    seat stayed reserved for as long as the owner daemon lived.
    """
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: None)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == {0}
    result = _clear_launch_failed(node, managed, run, remote)
    assert result["status"] == "cleared"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "released"
    assert lease["job_remove_pending"] is False
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == set()
    body = json.loads((run / "result.json").read_text(encoding="utf-8"))
    assert body["status"] == "setup-failed"
    assert body["command_started"] is False


def test_holder_releases_unstarted_setup_failure_without_draining(
        tmp_path, monkeypatch):
    node, managed, run, _remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: None)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [(os.getpid(), (1, 1))])
    state = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    state["state"] = "running"
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    states = []
    original = node._stage_json

    def spy(path, value):
        if Path(path).name == "lease.json" and isinstance(value, dict):
            states.append(value.get("state"))
        return original(path, value)

    monkeypatch.setattr(node, "_stage_json", spy)
    token = (run / "token-standin").open("a+")
    try:
        node._release_holder(managed / "admission", run, state, token)
    finally:
        if not token.closed:
            token.close()
    assert states == ["released"]
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "released"
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == set()


def test_command_started_marker_keeps_a_setup_failed_seat(tmp_path, monkeypatch):
    node, managed, run, remote = _launch_failed_empty_run(tmp_path, monkeypatch)
    (run / "command-started").write_text("1", encoding="utf-8")
    monkeypatch.setattr(node, "_launchctl_jobs", lambda: None)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    result = _clear_launch_failed(node, managed, run, remote)
    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=8)
    assert reason is None and reserved == {0}


def test_deadline_recheck_of_a_kept_lease_appends_one_line(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / "abc"
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    (root / "queue.lock").write_text("", encoding="utf-8")
    state = {
        "lease_id": "abc", "lease_token": "tok", "state": "running",
        "token_index": 0, "launch_label": "com.goalflight.remote-ci.abc",
        "command_started": True, "workload_pid": "40",
        "deadline_epoch": time.time() - 10,
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "command-started").write_text("1", encoding="utf-8")
    (run / "result.json").write_text(json.dumps({
        "returncode": 2, "timed_out": False, "status": "setup-failed",
        "command_started": True, "error": "workload still live",
    }), encoding="utf-8")
    monkeypatch.setattr(node, "clear_tree", lambda *args, **kwargs: False)

    def kept_lines():
        text = (root / "audit.log").read_text(encoding="utf-8")
        return [json.loads(line) for line in text.splitlines()
                if json.loads(line).get("action") == "deadline"
                and json.loads(line).get("result") == "kept"]

    first = node.finish_dead_workload(root, run, dict(state), "deadline")
    second = node.finish_dead_workload(root, run, dict(state), "deadline")
    assert first["status"] == "unknown"
    assert second["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["command_started"] is True
    lines = kept_lines()
    assert len(lines) == 1
    assert lines[0]["lease_id"] == "abc"
    lease["identity_status"] = "unproven"
    (run / "lease.json").write_text(json.dumps(lease), encoding="utf-8")
    third = node.finish_dead_workload(root, run, dict(state), "deadline")
    assert third["status"] == "unknown"
    assert len(kept_lines()) == 2


@pytest.mark.parametrize(
    ("action", "marker"),
    [("deadline", "deadline_kept"), ("workload-lost", "workload_lost_kept")],
)
def test_duplicate_kept_audit_clears_transient_blocking_pids(
        tmp_path, monkeypatch, action, marker):
    import goalflight_remote_ci_node as node

    current = {
        "lease_id": "abc", "state": "draining",
        "_census_unknown_pids": [9101],
    }
    current[marker] = node._kept_lease_signature(current)
    events = []
    monkeypatch.setattr(node, "audit", lambda _root, event: events.append(dict(event)))

    node._audit_kept_lease(tmp_path, current, action, None)
    node.write_json(tmp_path / "lease.json", current)

    assert events == []
    assert "_census_unknown_pids" not in json.loads(
        (tmp_path / "lease.json").read_text(encoding="utf-8"),
    )


def _workload_lost_run(tmp_path, monkeypatch, *, lost_since=None, run_id="abc"):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / run_id
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    (root / "queue.lock").touch()
    lease = {
        "lease_id": run_id, "lease_token": "tok", "state": "draining",
        "token_index": 0, "command_started": True, "workload_pid": "40",
        "workload_start": [1, 2], "launch_label": f"com.goalflight.remote-ci.{run_id}",
        "coalition_id": 100, "coalition_boot_session": "boot-a",
        "members": [{"pid": 40, "start": [1, 2]}],
        "holder_coalition_id": 5, "holder_coalition_boot_session": "boot-a",
    }
    if lost_since is not None:
        lease["workload_lost_since"] = lost_since
    node.write_json(run / "lease.json", lease)
    node.write_json(run / "owner.json", {})
    node.write_json(run / "wrapper-identity.json", {
        "pid": 40, "start": [1, 2], "coalition_id": 100,
        "boot_session": "boot-a",
    })
    (run / "command-started").touch()
    (run / "command.json").write_text("{}", encoding="utf-8")
    (run / "stdout").touch()
    (run / "stderr").touch()
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    return node, managed, run, lease


def _patch_dead_workload(monkeypatch, node):
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: False)
    monkeypatch.setattr(node, "_verify_incarnation", lambda *_args: False)
    monkeypatch.setattr(node, "_coalition_members", lambda _cid: [])


def _patch_workload_lost_release(monkeypatch, node):
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **kwargs: [])


def test_dead_started_workload_publishes_result_then_releases_after_harvest_grace(
        tmp_path, monkeypatch):
    node, managed, run, _lease = _workload_lost_run(tmp_path, monkeypatch)
    _patch_dead_workload(monkeypatch, node)
    _patch_workload_lost_release(monkeypatch, node)

    assert node.reap_workload_lost(managed, now=1000) == [(None, "workload-lost-grace")]
    assert node.reap_workload_lost(managed, now=1061) == [(None, "workload-lost-result")]
    result = node.read_json(run / "result.json")
    assert result["status"] == "workload-lost"
    assert result["command_started"] is True
    assert result["exit_known"] is False
    assert node.read_json(run / "lease.json")["state"] == "draining"

    before_expiry = 1061 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS - 1
    assert node.reap_workload_lost(managed, now=before_expiry) == []
    assert node.read_json(run / "lease.json")["state"] == "draining"
    assert node.reap_workload_lost(
        managed, now=1061 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
    ) == [(None, "workload-lost-released")]
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert node.read_json(run / "result.json")["status"] == "workload-lost"


def test_finalization_bound_result_reaper_waits_for_empty_process_tree(
        tmp_path, monkeypatch):
    lease_id = "b" * 32
    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, run_id=lease_id,
    )
    lease = node.read_json(run / "lease.json")
    lease.update(
        release_reason="cancelled", finalization_bound_exceeded=True,
        phase="finalization",
        phase_deadline_epoch=1000,
        launch_method="process-group", process_group_id=4242,
        workload_pid="4242", workload_start=[1, 2],
    )
    node.write_json(run / "lease.json", lease)
    node.write_json(run / "wrapper-identity.json", {
        "pid": 4242, "start": [1, 2], "process_group_id": 4242,
    })
    holder = node.try_lock(run / "holder.lock")
    assert holder is not None
    node.write_json(run / "result.json", {
        "returncode": 130, "timed_out": False, "status": "cancelled",
        "reason": "finalization-bound-exceeded",
        "finalization_bound_exceeded": True,
    })
    _patch_workload_lost_release(monkeypatch, node)
    proofs = []
    monkeypatch.setattr(
        node, "_workload_identity_is_gone",
        lambda *_args, **_kwargs: proofs.append(True) or True,
    )

    try:
        assert node.reap_workload_lost(
            managed, now=1000 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
        ) == []
        assert proofs == [], "a live holder must prevent reaping before the tree proof"
    finally:
        holder.close()

    assert node.reap_workload_lost(
        managed, now=1000 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
    ) == [(None, "finalization-bound-exceeded-released")]
    released = node.read_json(run / "lease.json")
    assert released["state"] == "released"
    assert released["release_reason"] == "cancelled"
    assert released["finalization_bound_exceeded"] is True
    assert len(proofs) == 2, "reaper must re-prove the tree under the queue lock"


def test_finalization_bound_reaper_keeps_real_sessioned_grandchild_and_token(
        tmp_path, monkeypatch):
    lease_id = "c" * 32
    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, run_id=lease_id,
    )
    acquired_at = time.time()
    grandchild_pid_path = tmp_path / "grandchild.pid"
    env = dict(os.environ)
    env[node._LEASE_ENV_MARKER] = lease_id
    launch_grandchild = (
        "import subprocess,sys,time; from pathlib import Path; "
        "child=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)',"
        "],start_new_session=True); "
        "Path(sys.argv[1]).write_text(str(child.pid)); time.sleep(0.2)"
    )
    wrapper = subprocess.Popen(
        [sys.executable, "-c", launch_grandchild, str(grandchild_pid_path)],
        env=env, start_new_session=True,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        wrapper_identity = None
        identity_deadline = time.monotonic() + 5
        while time.monotonic() < identity_deadline:
            wrapper_identity = node._process_group_identity(wrapper.pid)
            if wrapper_identity is not None:
                break
            time.sleep(0.01)
        assert wrapper_identity is not None
        wrapper.wait(timeout=5)
        grandchild_pid = int(grandchild_pid_path.read_text(encoding="ascii"))
        start = wrapper_identity[1]

        lease = node.read_json(run / "lease.json")
        lease.update(
            state="draining", release_reason="cancelled",
            finalization_bound_exceeded=True, phase="finalization",
            phase_deadline_epoch=1000, acquired_at=acquired_at,
            launch_method="process-group",
            process_group_id=wrapper.pid, workload_pid=str(wrapper.pid),
            workload_start=[start[0], start[1]], token_index=0,
            members=[{"pid": wrapper.pid, "start": [start[0], start[1]]}],
        )
        node.write_json(run / "lease.json", lease)
        node.write_json(run / "wrapper-identity.json", {
            "pid": wrapper.pid, "start": [start[0], start[1]],
            "process_group_id": wrapper.pid,
        })
        (run / "holder.lock").touch()
        node.write_json(run / "result.json", {
            "returncode": 17, "timed_out": False, "status": "died",
            "reason": "finalization-bound-exceeded",
            "finalization_bound_exceeded": True,
        })

        _patch_workload_lost_release(monkeypatch, node)
        assert node.reap_workload_lost(
            managed, now=1000 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
        ) == []
        assert node.read_json(run / "lease.json")["state"] == "draining"
        assert node.reserved_token_indexes(managed, token_pool_size=1) == ({0}, None)

        os.kill(grandchild_pid, signal.SIGTERM)
        child_deadline = time.monotonic() + 5
        while time.monotonic() < child_deadline:
            if node._pid_exists(grandchild_pid) is False:
                break
            time.sleep(0.02)
        assert node._pid_exists(grandchild_pid) is False
        assert node.reap_workload_lost(
            managed, now=1000 + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
        ) == [(None, "finalization-bound-exceeded-released")]
        assert node.read_json(run / "lease.json")["state"] == "released"
        assert node.reserved_token_indexes(managed, token_pool_size=1) == (set(), None)
    finally:
        if wrapper.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(wrapper.pid, signal.SIGKILL)
            with contextlib.suppress(subprocess.SubprocessError):
                wrapper.wait(timeout=2)
        try:
            pid = int(grandchild_pid_path.read_text(encoding="ascii"))
        except (OSError, ValueError):
            pid = None
        if pid is not None and node._pid_exists(pid) is not False:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)


@pytest.mark.parametrize("captured_from", ["pending-result", "exit-json"])
def test_dead_started_workload_preserves_captured_exit(
        tmp_path, monkeypatch, captured_from):
    import builtins

    node, managed, run, _lease = _workload_lost_run(tmp_path, monkeypatch)
    _patch_dead_workload(monkeypatch, node)
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    lease = node.read_json(run / "lease.json")
    expected = {
        "returncode": 0, "timed_out": False, "status": "completed",
        "command_started": True, "exit_known": True,
        "peak_footprint_bytes": None,
    }
    if captured_from == "pending-result":
        lease["pending_result"] = expected
        node.write_json(run / "lease.json", lease)
    else:
        node.write_json(run / "exit.json", {"pid": 40, "returncode": 0, "signal": None})

    assert node.reap_workload_lost(managed, now=1000) == [
        (None, "workload-lost-grace"),
    ]
    assert node.reap_workload_lost(managed, now=1061) == [
        (None, "workload-result-recovered"),
    ]
    assert node.read_json(run / "result.json") == expected
    recovered = node.read_json(run / "lease.json")
    assert recovered["state"] == "draining"
    assert recovered["release_reason"] == "workload-lost"
    assert recovered["workload_lost_since"] == 1061

    status = node.dispatch({
        "operation": "status", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok",
    })
    assert status["result"]["status"] == "completed"
    assert isinstance(
        node.read_json(run / "lease.json")["workload_lost_harvested_at"],
        (int, float),
    )


@pytest.mark.parametrize("reused", [False, True], ids=["live", "pid-reused"])
def test_live_or_reused_workload_identity_is_untouched(tmp_path, monkeypatch, reused):
    node, managed, run, _lease = _workload_lost_run(tmp_path, monkeypatch, lost_since=0)
    before = node.read_json(run / "lease.json")
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: True)
    monkeypatch.setattr(node, "_start_time", lambda _pid: (9, 9) if reused else (1, 2))

    assert node.reap_workload_lost(managed, now=1000) == []
    assert node.read_json(run / "lease.json") == before
    assert not (run / "result.json").exists()


def test_dead_wrapper_with_live_child_does_not_publish_or_signal(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, lost_since=1000,
    )
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    signals = []
    child_start = [3, 4]
    monkeypatch.setattr(
        node, "_pid_exists", lambda pid: pid == child.pid,
    )
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _start: pid == child.pid,
    )
    monkeypatch.setattr(
        node, "_coalition_members", lambda _cid: [(child.pid, tuple(child_start))],
    )
    monkeypatch.setattr(
        node, "_signal_incarnation", lambda *args, **kwargs: signals.append(args),
    )
    try:
        assert node.reap_workload_lost(managed, now=1061) == []
        lease = node.read_json(run / "lease.json")
        assert lease["members"] == [
            {"pid": child.pid, "start": child_start},
        ]
        assert not (run / "result.json").exists()
        assert signals == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


@pytest.mark.parametrize("identity", ["missing", "unreadable"])
def test_missing_or_unreadable_wrapper_identity_keeps_started_lease(
        tmp_path, monkeypatch, identity):
    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, lost_since=0,
    )
    path = run / "wrapper-identity.json"
    if identity == "missing":
        path.unlink()
    else:
        path.write_text("{", encoding="utf-8")
    before = node.read_json(run / "lease.json")
    _patch_dead_workload(monkeypatch, node)

    assert node.reap_workload_lost(managed, now=1000) == []
    assert node.read_json(run / "lease.json") == before
    assert not (run / "result.json").exists()


def test_unknown_workload_coalition_keeps_started_lease(tmp_path, monkeypatch):
    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, lost_since=0,
    )
    before = node.read_json(run / "lease.json")
    _patch_dead_workload(monkeypatch, node)
    monkeypatch.setattr(node, "_coalition_members", lambda _cid: None)

    assert node.reap_workload_lost(managed, now=1000) == []
    assert node.read_json(run / "lease.json") == before
    assert not (run / "result.json").exists()


def test_existing_result_is_untouched_by_workload_lost_reaper(tmp_path, monkeypatch):
    node, managed, run, _lease = _workload_lost_run(tmp_path, monkeypatch, lost_since=0)
    original = {"status": "completed", "returncode": 0, "exit_known": True}
    node.write_json(run / "result.json", original)
    original["peak_footprint_bytes"] = None
    before = node.read_json(run / "lease.json")
    _patch_dead_workload(monkeypatch, node)

    assert node.reap_workload_lost(managed, now=1000) == []
    assert node.read_json(run / "lease.json") == before
    assert node.read_json(run / "result.json") == original


def test_real_result_arriving_during_workload_lost_grace_is_preserved(
        tmp_path, monkeypatch):
    node, managed, run, _lease = _workload_lost_run(tmp_path, monkeypatch)
    _patch_dead_workload(monkeypatch, node)

    assert node.reap_workload_lost(managed, now=1000) == [
        (None, "workload-lost-grace"),
    ]
    original = {"status": "completed", "returncode": 0, "exit_known": True}
    node.write_json(run / "result.json", original)
    original["peak_footprint_bytes"] = None
    before = node.read_json(run / "lease.json")

    assert node.reap_workload_lost(managed, now=1061) == []
    assert node.read_json(run / "lease.json") == before
    assert node.read_json(run / "result.json") == original


def test_owner_status_harvests_workload_lost_result_before_release(
        tmp_path, monkeypatch):
    import builtins
    import goalflight_remote_ci_node as node

    node, managed, run, _lease = _workload_lost_run(
        tmp_path, monkeypatch, lost_since=1000,
    )
    _patch_dead_workload(monkeypatch, node)
    _patch_workload_lost_release(monkeypatch, node)
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    assert node.reap_workload_lost(managed, now=1061) == [(None, "workload-lost-result")]

    status = node.dispatch({
        "operation": "status", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok",
    })
    assert status["result"]["status"] == "workload-lost"
    harvested_at = node.read_json(run / "lease.json")["workload_lost_harvested_at"]

    assert node.reap_workload_lost(
        managed, now=harvested_at + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS - 1,
    ) == []
    assert node.read_json(run / "lease.json")["state"] == "draining"
    assert node.reap_workload_lost(
        managed, now=harvested_at + node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS,
    ) == [
        (None, "workload-lost-released"),
    ]
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert node.read_json(run / "result.json")["status"] == "workload-lost"


def test_reap_cancels_a_proven_dead_owner_instead_of_reporting_owned(tmp_path, monkeypatch):
    """A gone owner pid, or a mismatched start token, is not still owned.

    Reap cancels through the node. It does not require this process to be the
    original owner. An unknown owner probe still does not cancel.
    """
    runner = RemoteRunner(_config(tmp_path), executor=lambda argv, env, timeout: None)
    record = {
        "state": "draining",
        "lease_id": "f8b61f189c614d088ee3de966f8dd14f",
        "lease_token": "lease-token",
        "run_directory": "/managed/runs/f8b61f189c614d088ee3de966f8dd14f",
        "owner_host": socket.gethostname(),
        "owner_pid": 3278,
        "owner_start_token": "owner-start",
        "owner_identity": "owner",
        "remote_run": {
            "host": "ci-host",
            "pid": "354",
            "start_token": "start-token",
            "run_dir": "/managed/runs/f8b61f189c614d088ee3de966f8dd14f",
        },
    }
    calls = []

    class Node:
        def call(self, operation, **kwargs):
            calls.append(operation)
            if operation == "list":
                return [dict(record)]
            if operation == "cancel":
                return {"status": "cleared"}
            raise AssertionError(operation)

    runner.nodes = {"box-a": Node()}
    monkeypatch.setattr(runner, "_node_for_lease", lambda node, record: node)
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_args: False)
    assert runner.reap() == [{
        "box": "box-a",
        "lease_id": record["lease_id"],
        "status": "cleared",
    }]
    assert calls == ["list", "cancel"]
    calls.clear()
    monkeypatch.setattr(ci.goalflight_compat, "process_identity_matches", lambda *_args: None)
    assert runner.reap() == [{
        "box": "box-a",
        "lease_id": record["lease_id"],
        "status": "unknown",
    }]
    assert calls == ["list"]


def test_failed_detached_spawn_can_release_without_a_workload(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "d" * 32, "state": "running"}
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")

    def fail_spawn(*_args, **_kwargs):
        raise OSError("spawn refused")

    monkeypatch.setattr(node, "_spawn_detached", fail_spawn)
    monkeypatch.setattr(node, "_all_pids", lambda: [])
    assert node._submit_workload(run, state, ["/bin/true"], {}, "") == "spawn refused"
    assert state.get("launch_rejected") is True
    assert node.clear_tree(tmp_path, state, run) is True


def test_missing_holder_coalition_does_not_signal_outside_the_wrapper(tmp_path, monkeypatch):
    """A live wrapper coalition with no holder proof is never signalled."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time(),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps(
        {"pid": 4242, "start": [1, 2], "coalition_id": 100}), encoding="utf-8")
    killed = []
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "_same_process", lambda pid, started: True)
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 100)
    monkeypatch.setattr(node, "_coalition_members",
                        lambda cid: [(4242, (1, 2)), (99991, (3, 4))])
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: True)
    monkeypatch.setattr(node.os, "kill", lambda pid, sig: killed.append(pid))
    assert node.clear_tree(tmp_path, state, run) is False
    assert killed == []
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease.get("identity_status") == "holder-coalition-unknown"


def test_dead_wrapper_with_an_empty_coalition_can_release(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time() - 120,
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps(
        {"pid": 4242, "start": [1, 2], "coalition_id": 100,
         "boot_session": "boot-a"}), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(node, "_same_process", lambda pid, started: False)
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    assert node.clear_tree(tmp_path, state, run) is True


def test_dead_wrapper_with_an_unreadable_coalition_is_not_empty(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time(),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps(
        {"pid": 4242, "start": [1, 2], "coalition_id": 100}), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    monkeypatch.setattr(node, "_same_process", lambda pid, started: False)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: None)
    assert node.clear_tree(tmp_path, state, run) is False


def test_stale_listing_does_not_adopt_a_reused_pid(tmp_path, monkeypatch):
    """Same pid, new start token, launchd still listing the old pid."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "launch_submitted": True,
        "launch_intent_at": time.time(),
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps(
        {"pid": 50, "start": [1, 2], "coalition_id": 100,
         "boot_session": "boot-a"}), encoding="utf-8")
    killed = []
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: ("running", 50, None))
    monkeypatch.setattr(node, "_stable_identity", lambda pid: ((9, 9), 777, "boot-a"))
    monkeypatch.setattr(node, "_same_process", lambda pid, started: tuple(started) == (9, 9))
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 5)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [(50, (9, 9))])
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: False)
    monkeypatch.setattr(node.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    assert node.clear_tree(tmp_path, state, run) is False
    assert state.get("coalition_id") != 777
    assert killed == []


def test_reused_job_pid_is_not_adopted(tmp_path, monkeypatch):
    """A pid that changes between the listing and the identity read is not killed."""
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
    }
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    calls = {"n": 0}

    def job_view(label, **_kwargs):
        del label
        calls["n"] += 1
        if calls["n"] == 1:
            return ("running", 50, None)
        return ("running", 99, None)

    killed = []
    monkeypatch.setattr(node, "_job_view", job_view)
    monkeypatch.setattr(node, "_stable_identity", lambda pid: ((1, 2), 777, "boot-a"))
    monkeypatch.setattr(node, "_coalition_id", lambda pid: 5)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: False)
    monkeypatch.setattr(node.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    assert node.clear_tree(tmp_path, state, run) is False
    assert state.get("coalition_id") != 777
    assert killed == []


def _unmatched_started_process_group(tmp_path, monkeypatch, *, members):
    import builtins
    import goalflight_remote_ci_node as node

    lease_id = "a" * 32
    lease_token = "lease-token"
    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / lease_id
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    remote = {
        "host": "box-a", "pid": "44", "start_token": "holder-start",
        "run_dir": str(run), "lease_id": lease_id,
        "lease_token": lease_token,
    }
    state = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": lease_id, "lease_token": lease_token,
        "state": "draining", "repo": "goal-flight", "token_index": 0,
        "remote_run": remote,
        "launch_method": "process-group", "workload_pid": "4242",
        "workload_start": [1, 2], "process_group_id": 4242,
        "command_started": True, "exit_known": True, "exit_code": 130,
        "job_remove_pending": True,
        "pending_result": {
            "returncode": 130, "timed_out": False,
            "status": "cancelled", "command_started": True,
        },
    }
    owner = {
        "owner_host": "controller", "owner_pid": 123,
        "owner_start_token": "controller-start",
        "owner_identity": "controller:123",
    }
    (root / "queue.lock").touch()
    (run / "command.lock").touch()
    (run / "command-started").touch()
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    (run / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    node._store_members(run, state, members)
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    monkeypatch.setattr(node, "_process_group_matches", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: int(pid) != 4242)
    return node, managed, root, run, state, remote


def _stub_unreadable_lease_processes(
        node, monkeypatch, *, pids, starts, parents=None, readable=(), marked=()):
    monkeypatch.setattr(node, "_all_pids", lambda: list(pids))

    def process_info(pid):
        pid = int(pid)
        if pid not in readable:
            return None
        return node.os.getuid(), pid, starts.get(pid, (1, 0))

    def process_marker(pid, _lease_id, **_kwargs):
        pid = int(pid)
        if pid in marked:
            return True
        return False if pid in readable else None

    monkeypatch.setattr(node, "_process_info", process_info)
    monkeypatch.setattr(node, "_kinfo_effective_uid", lambda _pid: None)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: int(pid) != 4242)
    monkeypatch.setattr(node.os, "kill", lambda *_args: None)
    monkeypatch.setattr(
        node, "_process_has_lease_marker", process_marker,
    )
    snapshots = {
        int(pid): (tuple(starts[pid]), int(parent))
        for pid, parent in (parents or {}).items() if pid in starts
    }
    monkeypatch.setattr(
        node, "_unreadable_process_snapshot", lambda pid, **_kwargs: snapshots.get(int(pid)),
    )


def test_dead_unmatched_process_group_releases_and_operator_clear_finishes(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, managed, _root, run, _state, remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={member[0]: member[1]},
    )
    monkeypatch.setattr(node, "_lease_process_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(node, "_verify_incarnation", lambda *_args: False)
    monkeypatch.setattr(node, "cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda *_args, **_kwargs: [])
    request = {
        "operation": "clear", "managed_root": str(managed),
        "box": "box-a", "p_cores": 8, "token_pool_size": 8,
        "run_dir": str(run), "lease_token": "lease-token",
        "identity": remote,
    }

    assert node.dispatch(request)["status"] == "cleared"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "released"
    assert lease["identity_status"] == "dead"
    assert lease["job_remove_pending"] is False
    assert lease["members"] == []
    assert node.dispatch(request)["status"] == "finished"


def test_prelease_unreadable_process_chain_does_not_block_operator_clear(
        tmp_path, monkeypatch):
    node, managed, _root, run, state, remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state.update(acquired_at=2_000.0, launch_intent_at=2_010.0)
    node.write_json(run / "lease.json", state)
    _stub_unreadable_lease_processes(
        node, monkeypatch, pids=[9001, 9002],
        parents={9001: 9002, 9002: 9003, 9003: 1},
        starts={9001: (1_699, 0), 9002: (1_698, 0)},
        readable=(9003,),
    )
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda *_args, **_kwargs: [])
    request = {
        "operation": "clear", "managed_root": str(managed),
        "box": "box-a", "p_cores": 8, "token_pool_size": 8,
        "run_dir": str(run), "lease_token": "lease-token",
        "identity": remote,
    }

    assert node.dispatch(request)["status"] == "cleared"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "released"
    assert lease["members"] == []
    assert node.dispatch(request)["status"] == "finished"


def test_unreadable_process_299_seconds_before_lease_stays_unknown(
        tmp_path, monkeypatch):
    node, _managed, _root, _run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state.update(acquired_at=2_000.0, launch_intent_at=2_010.0)
    _stub_unreadable_lease_processes(
        node, monkeypatch, pids=[9301, 9302],
        starts={9301: (1_701, 0), 9302: (1_700, 0)},
        readable=(9303,),
    )

    assert node._lease_process_members(state["lease_id"], state=state) is None
    assert state["_census_unknown_pids"] == [9301]


def test_postlease_unreadable_process_keeps_lease_and_names_blocker(
        tmp_path, monkeypatch):
    node, _managed, root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state.update(acquired_at=2_000.0, launch_intent_at=2_010.0)
    node.write_json(run / "lease.json", state)
    _stub_unreadable_lease_processes(
        node, monkeypatch, pids=[9101, 9102],
        starts={9101: (2_005, 0), 9102: (1_900, 0)},
        readable=(9103,),
    )
    events = []
    monkeypatch.setattr(node, "audit", lambda _root, event: events.append(dict(event)))

    result = node.finish_dead_workload(root, run, state, "operator-clear")

    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    kept = next(event for event in events if event.get("result") == "kept")
    assert kept["blocking_pids"] == [9101]


def test_unreadable_process_without_start_time_stays_unknown(
        tmp_path, monkeypatch):
    node, _managed, _root, _run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state.update(acquired_at=2_000.0, launch_intent_at=2_010.0)
    _stub_unreadable_lease_processes(
        node, monkeypatch, pids=[9201, 9202],
        starts={9201: None, 9202: None},
    )

    assert node._lease_process_members(state["lease_id"], state=state) is None
    assert state["_census_unknown_pids"] == [9201]


def _matched_draining_run(tmp_path, monkeypatch, *, leader_pid=73024, **updates):
    import builtins
    import goalflight_remote_ci_node as node

    lease_id = "a" * 32
    managed = tmp_path / "managed"
    root = managed / "admission"
    run = managed / "runs" / lease_id
    root.mkdir(parents=True)
    run.mkdir(parents=True)
    (root / "queue.lock").touch()
    (run / "command.lock").touch()
    (run / "command-started").touch()
    (run / "stdout").touch()
    (run / "stderr").touch()
    state = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": lease_id, "lease_token": "lease-token",
        "state": "draining", "repo": "goal-flight", "token_index": 0,
        "launch_method": "process-group",
        "workload_pid": str(leader_pid), "workload_start": [1, 2],
        "process_group_id": leader_pid, "command_started": True,
        "exit_known": True, "exit_code": -9,
        "members": [{"pid": leader_pid, "start": [1, 2]}],
        "remote_run": {
            "host": "box-a", "pid": "44", "start_token": "holder-start",
            "run_dir": str(run), "lease_id": lease_id,
            "lease_token": "lease-token",
        },
    }
    state.update(updates)
    node.write_json(run / "lease.json", state)
    node.write_json(run / "owner.json", {"owner_host": "controller"})
    node.write_json(run / "wrapper-identity.json", {
        "pid": leader_pid, "start": [1, 2], "process_group_id": leader_pid,
    })
    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "authority.json"), raising=False,
    )
    monkeypatch.setattr(node, "cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda *_args, **_kwargs: [])
    return node, managed, root, run, leader_pid


def _record_kill(node, monkeypatch, *, probe):
    killed = []

    def kill(pid, sig):
        killed.append((int(pid), int(sig)))
        if int(sig):
            raise PermissionError(int(sig))
        return probe(int(pid))

    monkeypatch.setattr(node.os, "kill", kill)
    return killed


def _refuse_recorded_group_census(*_args, **_kwargs):
    raise AssertionError("a reused leader's numeric group must not be censused")


def _install_reused_root(node, monkeypatch, leader):
    """The recorded pid is alive as another uid and leads that same number."""
    root_uid = 0 if os.getuid() != 0 else 1
    reused = (9, 9)

    def process_info(pid):
        if int(pid) == leader:
            return (root_uid, leader, reused)
        return None

    monkeypatch.setattr(node, "_process_info", process_info)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: int(pid) == leader)
    monkeypatch.setattr(node, "_all_pids", lambda: [leader])
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(node, "_process_group_members", _refuse_recorded_group_census)
    return root_uid


def _install_dead_group(node, monkeypatch):
    monkeypatch.setattr(node, "_all_pids", lambda: [])
    monkeypatch.setattr(node, "_process_info", lambda _pid: None)
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: False)
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        node, "_process_has_lease_marker", lambda *_args, **_kwargs: False,
    )


def test_reused_root_pid_releases_without_signalling(tmp_path, monkeypatch):
    node, _managed, root, run, leader = _matched_draining_run(tmp_path, monkeypatch)
    _install_reused_root(node, monkeypatch, leader)
    killed = _record_kill(node, monkeypatch, probe=lambda _pid: None)

    assert node._recorded_leader_disposition(leader, (1, 2)) == "reused"
    assert node._live_process_leads_group(leader, leader) is True
    assert node._process_group_is_gone(run, node.read_json(run / "lease.json")) is True
    result = node.finish_dead_workload(root, run, {}, "reap")

    assert result["status"] == "cleared"
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert killed == []


def test_reused_root_pid_reaper_releases_after_grace(tmp_path, monkeypatch):
    node, managed, _root, run, leader = _matched_draining_run(tmp_path, monkeypatch)
    _install_reused_root(node, monkeypatch, leader)
    killed = _record_kill(node, monkeypatch, probe=lambda _pid: None)
    grace = node.WORKLOAD_LOST_RESULT_GRACE_SECONDS
    harvest = node.WORKLOAD_LOST_HARVEST_GRACE_SECONDS

    assert node.reap_workload_lost(managed, now=1000) == [(None, "workload-lost-grace")]
    assert node.read_json(run / "lease.json")["state"] == "draining"
    assert not (run / "result.json").exists()
    assert node.reap_workload_lost(managed, now=1000 + grace - 1) == []
    assert node.reap_workload_lost(managed, now=1000 + grace) == [
        (None, "workload-result-recovered"),
    ]
    assert node.read_json(run / "lease.json")["state"] == "draining"
    published = 1000 + grace
    assert node.reap_workload_lost(managed, now=published + harvest - 1) == []
    assert node.reap_workload_lost(managed, now=published + harvest) == [
        (None, "workload-lost-released"),
    ]
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert killed == []


def test_unreadable_other_uid_process_does_not_block_release(tmp_path, monkeypatch):
    node, _managed, root, run, leader = _matched_draining_run(tmp_path, monkeypatch)

    def deny(_pid):
        raise PermissionError

    monkeypatch.setattr(node, "_process_info", lambda _pid: None)
    monkeypatch.setattr(node, "_kinfo_effective_uid", lambda _pid: None)
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: None)
    monkeypatch.setattr(node, "_all_pids", lambda: [leader])
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(node, "_process_group_members", _refuse_recorded_group_census)
    killed = _record_kill(node, monkeypatch, probe=deny)
    state = node.read_json(run / "lease.json")

    assert node._process_is_other_uid(leader) is True
    assert node._lease_process_members(state["lease_id"], state=state) == []
    assert node._process_group_is_gone(run, state) is True
    assert node.finish_dead_workload(root, run, state, "reap")["status"] == "cleared"
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert all(sig == 0 for _pid, sig in killed)


def test_unreadable_other_uid_probe_does_not_block_release(tmp_path, monkeypatch):
    node, _managed, root, run, leader = _matched_draining_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_process_info", lambda _pid: None)
    monkeypatch.setattr(node, "_kinfo_effective_uid", lambda _pid: 0 if os.getuid() else 1)
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: True)
    monkeypatch.setattr(node, "_all_pids", lambda: [leader])
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(node, "_process_group_members", _refuse_recorded_group_census)
    killed = _record_kill(node, monkeypatch, probe=lambda _pid: None)
    state = node.read_json(run / "lease.json")

    assert node._process_is_other_uid(leader) is True
    assert node._lease_process_members(state["lease_id"], state=state) == []
    assert node._process_group_is_gone(run, state) is True
    assert node.finish_dead_workload(root, run, state, "reap")["status"] == "cleared"
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert killed
    assert all(sig == 0 for _pid, sig in killed)


def test_unreadable_same_uid_process_keeps_draining_lease(tmp_path, monkeypatch):
    node, _managed, root, run, leader = _matched_draining_run(tmp_path, monkeypatch)
    monkeypatch.setattr(node, "_process_info", lambda _pid: None)
    monkeypatch.setattr(node, "_kinfo_effective_uid", lambda _pid: os.getuid())
    monkeypatch.setattr(node, "_pid_exists", lambda _pid: True)
    monkeypatch.setattr(node, "_all_pids", lambda: [leader])
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: None)
    killed = _record_kill(node, monkeypatch, probe=lambda _pid: None)
    state = node.read_json(run / "lease.json")

    assert node._process_is_other_uid(leader) is False
    assert node._recorded_leader_disposition(leader, (1, 2)) == "unknown"
    assert node._lease_process_members(state["lease_id"], state=state) is None
    assert node._process_group_is_gone(run, state) is False
    assert node.finish_dead_workload(root, run, state, "reap")["status"] == "unknown"
    lease = node.read_json(run / "lease.json")
    assert lease["state"] == "draining"
    assert not (run / "result.json").exists()
    assert all(sig == 0 for _pid, sig in killed)


def test_reused_leader_in_another_group_keeps_recorded_member(tmp_path, monkeypatch):
    node, _managed, _root, run, leader = _matched_draining_run(tmp_path, monkeypatch)
    root_uid = 0 if os.getuid() != 0 else 1
    leftover = (leader + 2, (3, 4))

    def process_info(pid):
        if int(pid) == leader:
            return (root_uid, leader + 1, (9, 9))
        return None

    def group_members(pgid, **_kwargs):
        assert pgid == leader
        return [leftover]

    monkeypatch.setattr(node, "_process_info", process_info)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: int(pid) == leader)
    monkeypatch.setattr(node, "_all_pids", lambda: [leader])
    monkeypatch.setattr(node, "_process_has_lease_marker", lambda *_args, **_kwargs: False)
    monkeypatch.setattr(node, "_process_group_members", group_members)
    state = node.read_json(run / "lease.json")

    assert node._live_process_leads_group(leader, leader) is False
    members = node._workload_process_members(run, state)
    assert leftover in members
    assert node._process_group_is_gone(run, state) is False


def test_finalization_before_deadline_is_not_released(tmp_path, monkeypatch):
    node, _managed, root, run, _leader = _matched_draining_run(
        tmp_path, monkeypatch,
        phase="finalization", phase_deadline_epoch=time.time() + 3600,
    )
    _install_dead_group(node, monkeypatch)
    cleared = []

    def clear_tree(*_args, **_kwargs):
        cleared.append(True)
        return True

    monkeypatch.setattr(node, "clear_tree", clear_tree)
    result = node.finish_dead_workload(root, run, {}, "reap")

    assert result["status"] == "unknown"
    assert cleared == []
    assert not (run / "result.json").exists()
    assert node.read_json(run / "lease.json")["state"] == "draining"


def test_finalization_with_published_result_can_release(tmp_path, monkeypatch):
    node, _managed, root, run, _leader = _matched_draining_run(
        tmp_path, monkeypatch,
        phase="finalization", phase_deadline_epoch=time.time() + 3600,
    )
    node.write_json(run / "result.json", {
        "status": "cancelled", "returncode": 130, "command_started": True,
    })
    _install_dead_group(node, monkeypatch)

    assert node.finish_dead_workload(root, run, {}, "reap")["status"] == "cleared"
    assert node.read_json(run / "lease.json")["state"] == "released"
    assert node.read_json(run / "result.json")["status"] == "cancelled"


def test_finalization_after_deadline_keeps_live_marker(tmp_path, monkeypatch):
    node, _managed, root, run, leader = _matched_draining_run(
        tmp_path, monkeypatch,
        phase="finalization", phase_deadline_epoch=time.time() - 10,
    )
    child = leader + 1
    started = (4, 5)

    def process_info(pid):
        if int(pid) == child:
            return (os.getuid(), child, started)
        return None

    monkeypatch.setattr(node, "_process_info", process_info)
    monkeypatch.setattr(node, "_pid_exists", lambda pid: int(pid) == child)
    monkeypatch.setattr(node, "_all_pids", lambda: [child])
    monkeypatch.setattr(
        node, "_process_has_lease_marker",
        lambda pid, _lease, **_kwargs: int(pid) == child,
    )
    killed = _record_kill(node, monkeypatch, probe=lambda _pid: None)
    state = node.read_json(run / "lease.json")

    assert node._lease_process_members(state["lease_id"], state=state) == [
        (child, started),
    ]
    assert node.finish_dead_workload(root, run, {}, "reap")["status"] == "unknown"
    assert node.read_json(run / "lease.json")["state"] == "draining"
    assert not (run / "result.json").exists()
    assert killed == []


def test_finalization_after_deadline_releases_empty_marker_census(
        tmp_path, monkeypatch):
    node, _managed, root, run, _leader = _matched_draining_run(
        tmp_path, monkeypatch,
        phase="finalization", phase_deadline_epoch=time.time() - 10,
    )
    _install_dead_group(node, monkeypatch)

    assert node.finish_dead_workload(root, run, {}, "reap")["status"] == "cleared"
    released = node.read_json(run / "lease.json")
    result = node.read_json(run / "result.json")
    assert released["state"] == "released"
    assert result["status"] == "died"
    assert result["returncode"] == -9
    assert result["finalization_bound_exceeded"] is True


def test_kinfo_effective_uid_matches_self_and_launchd():
    import goalflight_remote_ci_node as node

    assert node._kinfo_effective_uid(os.getpid()) == os.getuid()
    assert node._kinfo_effective_uid(1) == 0


def test_footprint_census_uses_uid_pgid_start_process_info(monkeypatch):
    import goalflight_remote_ci_node as node

    pid = os.getpid()
    info = node._process_info(pid)
    assert isinstance(info, tuple) and len(info) == 3
    real_pgid = os.getpgid(pid)
    assert info[0] == os.getuid()
    assert info[1] == real_pgid
    assert isinstance(info[2], tuple) and len(info[2]) == 2
    assert info[2] == node._start_time(pid)
    monkeypatch.setattr(node, "_all_pids", lambda: [pid])
    monkeypatch.setattr(
        node, "_process_cpu_usage",
        lambda _pid, _started, *, footprint=False: (1.0, 4096, "self") if footprint else 1.0,
    )
    sample = {}
    state = {"process_group_id": real_pgid, "lease_id": "ab" * 16, "members": []}

    sampled = node._sample_workload_cpu(None, state, {}, footprint_sample=sample)

    assert sample["members"] == {pid: info[2]}
    assert sample["readable"] == 1
    assert sample["footprint_bytes"] == 4096
    assert sampled == 1.0


def test_unmatched_process_group_with_live_recorded_member_stays_draining(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, _managed, root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={member[0]: member[1]},
    )
    monkeypatch.setattr(node, "_lease_process_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])

    result = node.finish_dead_workload(root, run, state, "operator-clear")

    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["job_remove_pending"] is True


def test_unmatched_process_group_with_unprovable_member_stays_draining(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, _managed, root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={member[0]: member[1]},
    )
    monkeypatch.setattr(node, "_lease_process_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(node, "_process_is_other_uid", lambda _pid: None)
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: False if int(pid) == 4242 else None,
    )

    result = node.finish_dead_workload(root, run, state, "operator-clear")

    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["job_remove_pending"] is True


def test_live_group_cleanup_preserves_saved_member_for_dead_unmatched_pass(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    visible = (4244, (5, 6))
    leader = (4242, (1, 2))
    node, managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={member[0]: member[1]},
    )
    matches = [(leader[0], leader[1], 4242), None]

    def process_group_matches(*_args, **_kwargs):
        return matches.pop(0) if matches else None

    phase = {"leader_dead": False}

    def verify_incarnation(pid, _started):
        pid = int(pid)
        if not phase["leader_dead"]:
            return None if pid == visible[0] else True
        return pid == member[0]

    monkeypatch.setattr(node, "_process_group_matches", process_group_matches)
    monkeypatch.setattr(node, "_verify_incarnation", verify_incarnation)
    monkeypatch.setattr(
        node, "_workload_process_members",
        lambda *_args, **_kwargs: [leader, visible],
    )
    monkeypatch.setattr(node.os, "kill", lambda *_args: None)
    monkeypatch.setattr(node, "TREE_GRACE_SECONDS", 0)

    assert node.clear_tree(managed, state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert member[0] in {item["pid"] for item in lease["members"]}

    phase["leader_dead"] = True
    monkeypatch.setattr(
        node, "_workload_process_members", lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])

    assert node.clear_tree(managed, state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["job_remove_pending"] is True


def test_unmatched_cleanup_persists_live_member_across_two_clears(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    censuses = iter([[member], []])
    monkeypatch.setattr(
        node, "_workload_process_members",
        lambda *_args, **_kwargs: next(censuses, []),
    )
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )

    assert node.clear_tree(managed, state, run) is False
    # Re-read the persisted lease for the second clear. The child has escaped
    # the marker census, but its saved incarnation must still prevent release.
    second_state = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert second_state["job_remove_pending"] is True
    assert node.clear_tree(managed, second_state, run) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["job_remove_pending"] is True
    assert lease["members"] == [{"pid": member[0], "start": list(member[1])}]


def test_marker_census_member_persists_when_group_census_is_unknown(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, _managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    monkeypatch.setattr(
        node, "_lease_process_members", lambda *_args, **_kwargs: [member],
    )
    monkeypatch.setattr(
        node, "_process_info",
        lambda _pid: (node.os.getuid(), 4242, member[1]),
    )
    monkeypatch.setattr(
        node, "_process_group_members", lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )

    assert node._clear_process_group(run, state) is False
    assert state["state"] == "draining"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["members"] == [
        {"pid": member[0], "start": list(member[1])},
    ]


def test_workload_lost_reaper_persists_observed_process_group_member(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state["workload_lost_since"] = 0
    node.write_json(run / "lease.json", state)
    node.write_json(run / "result.json", {
        "status": "workload-lost", "workload_lost_at": 0,
    })
    monkeypatch.setattr(
        node, "_workload_process_members", lambda *_args, **_kwargs: [member],
    )
    monkeypatch.setattr(node, "_process_group_members", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )

    assert node.reap_workload_lost(managed, now=1000) == []
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["members"] == [{"pid": member[0], "start": list(member[1])}]


def test_remember_identity_does_not_overwrite_persisted_members_from_stale_state(
        tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    member = (4243, (3, 4))
    node, _managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )
    monkeypatch.setattr(
        node, "_pid_exists", lambda pid: int(pid) == member[0],
    )
    node._store_members(run, state, {member[0]: member[1]})
    stale_state = dict(state, members=[])

    node._remember_identity(run, stale_state)

    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["members"] == [{"pid": member[0], "start": list(member[1])}]


def test_unmatched_group_census_persists_unmarked_member_across_passes(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, _managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    group_censuses = iter([[member], []])
    monkeypatch.setattr(
        node, "_workload_process_members",
        lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(
        node, "_process_group_members",
        lambda *_args, **_kwargs: next(group_censuses, []),
    )
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )

    assert node._clear_process_group(run, state) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["members"] == [
        {"pid": member[0], "start": list(member[1])},
    ]

    # The child left the group and marker census, but the next pass reloads
    # its saved incarnation from disk and cannot release while it is alive.
    second_state = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert node._clear_process_group(run, second_state) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["members"] == [
        {"pid": member[0], "start": list(member[1])},
    ]


def test_clear_grace_census_persists_new_member_before_retry(
        tmp_path, monkeypatch):
    leader = (4242, (1, 2))
    member = (4243, (3, 4))
    node, _managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    censuses = iter([[leader], [member]])
    monkeypatch.setattr(
        node, "_process_group_matches",
        lambda *_args, **_kwargs: (leader[0], leader[1], leader[0]),
    )
    monkeypatch.setattr(
        node, "_workload_process_members",
        lambda *_args, **_kwargs: next(censuses, [member]),
    )
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) in {leader[0], member[0]},
    )
    monkeypatch.setattr(node.os, "kill", lambda *_args: None)
    monkeypatch.setattr(node, "TREE_GRACE_SECONDS", 10)

    assert node._clear_process_group(
        run, state, deadline=time.monotonic() + 3.0,
    ) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert member[0] in {item["pid"] for item in lease["members"]}


def test_identity_release_census_persists_live_coalition_member(
        tmp_path, monkeypatch):
    member = (4243, (3, 4))
    node, _managed, _root, run, state, _remote = _unmatched_started_process_group(
        tmp_path, monkeypatch, members={},
    )
    state.update(
        launch_method="launchd", workload_pid="4242", workload_start=[1, 2],
        coalition_id=55, coalition_boot_session="boot-a",
    )
    node.write_json(run / "lease.json", state)
    monkeypatch.setattr(node, "_read_wrapper_identity", lambda *_args: {
        "pid": 4242, "start": [1, 2], "coalition_id": 55,
        "boot_session": "boot-a",
    })
    monkeypatch.setattr(
        node, "_verify_incarnation",
        lambda pid, _started: int(pid) == member[0],
    )
    monkeypatch.setattr(node, "_previous_boot_job_absent", lambda *_args: False)
    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_members", lambda _cid: [member])
    monkeypatch.setattr(
        node, "_pid_exists", lambda pid: int(pid) == member[0],
    )

    assert node._identity_allows_release(run, state) is False
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["members"] == [
        {"pid": member[0], "start": list(member[1])},
    ]


def test_command_timeout_does_not_prove_an_empty_tree(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    def boom(argv, **kwargs):
        raise subprocess.TimeoutExpired(argv, kwargs.get("timeout") or 10)

    monkeypatch.setattr(node.subprocess, "run", boom)
    assert node._launchctl_jobs() is None
    assert node._job_view("com.goalflight.remote-ci.abc") == "unknown"
    assert node.cwd_snapshot() is None
    run = tmp_path / "run"
    run.mkdir()
    (run / "lease.json").write_text("{}", encoding="utf-8")
    state = {
        "lease_id": "abc", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "slot": str(run),
    }
    assert node.clear_tree(tmp_path, state, run) is False
    assert node._remove_job("com.goalflight.remote-ci.abc") is False


def test_detached_spawn_without_an_identity_is_killed_and_reaped(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    state = {"lease_id": "e" * 32, "state": "running"}
    (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
    class Process:
        pid = 42
        alive = True

        def poll(self):
            return None if self.alive else 0

        def terminate(self):
            self.alive = False

        def wait(self, timeout=None):
            self.alive = False
            return 0

    process = Process()
    monkeypatch.setattr(node, "_spawn_detached", lambda *_args, **_kwargs: process)
    monkeypatch.setattr(node, "_process_group_identity", lambda _pid: None)
    monkeypatch.setattr(node, "_all_pids", lambda: [])
    assert node._submit_workload(
        run, state, ["/bin/sleep", "1"], {}, "",
    ) == "workload process identity could not be recorded"
    assert state["launch_method"] == "process-group"
    assert state["launch_failed"] is True
    assert process.alive is False
    assert not (run / "workload-go").exists()
    assert node.clear_tree(tmp_path, state, run) is True


def test_unreadable_coalition_is_not_an_empty_sweep(tmp_path, monkeypatch):
    """A scan that cannot prove membership neither removes nor counts as empty."""
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    (managed / "admission").mkdir()
    (managed / "admission" / "queue.lock").write_text("", encoding="utf-8")
    (run / "lease.json").write_text(json.dumps({
        "lease_id": "abc", "lease_token": "tok", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 4242,
        "holder_coalition_id": 7,
    }), encoding="utf-8")
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "unknown")
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: (_ for _ in ()).throw(
        AssertionError("unknown tree must not remove the job")))
    _sweep_unknown.clear()
    try:
        _sweep_managed_jobs(managed)
        assert _sweep_unknown == [4242]
    finally:
        _sweep_unknown.clear()
        _swept_coalitions.clear()


def test_sweep_rechecks_incarnation_before_kill(tmp_path, monkeypatch):
    """The teardown path uses production incarnation checks and keeps UNKNOWN held."""
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    run = managed / "runs" / "abc"
    run.mkdir(parents=True)
    (managed / "admission").mkdir()
    (managed / "admission" / "queue.lock").write_text("", encoding="utf-8")
    (run / "lease.json").write_text(json.dumps({
        "lease_id": "abc", "lease_token": "tok", "state": "draining",
        "launch_label": "com.goalflight.remote-ci.abc",
        "coalition_id": 4242,
        "coalition_boot_session": "boot-a",
        "holder_coalition_id": 7,
        "holder_coalition_boot_session": "boot-a",
        "workload_pid": 4321,
        "workload_start": [11, 22],
    }), encoding="utf-8")
    (run / "wrapper-identity.json").write_text(json.dumps({
        "pid": 4321, "start": [11, 22], "coalition_id": 4242,
        "boot_session": "boot-a",
    }), encoding="utf-8")
    started = (11, 22)
    calls = []

    def signal_incarnation(state, pid, started_at, cid, run=None):
        del state
        calls.append((pid, started_at, cid, run))
        return False

    def coalition(pid):
        return 99 if pid == os.getpid() else 4242

    monkeypatch.setattr(node, "_boot_session_id", lambda: "boot-a")
    monkeypatch.setattr(node, "_coalition_id", coalition)
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    monkeypatch.setattr(node, "_verify_incarnation", lambda pid, start: True)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [(4321, started)])
    monkeypatch.setattr(node, "_signal_incarnation", signal_incarnation)
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: (_ for _ in ()).throw(
        AssertionError("live members must prevent job removal")))
    try:
        _sweep_managed_jobs(managed)
        assert calls and all(call[:3] == (4321, started, 4242) for call in calls)
        assert _sweep_unknown == [4242]
    finally:
        _sweep_unknown.clear()
        _swept_coalitions.clear()


def test_dead_running_holder_removes_the_launchd_job(tmp_path, monkeypatch):
    """A dead holder must not leave its launchd job until the deadline."""
    node, managed, run, remote, owner = _dead_holder_request(
        tmp_path, monkeypatch, state_name="running", deadline_offset=3600)
    removes = {"n": 0}
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: removes.__setitem__("n", removes["n"] + 1) or False)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "_job_view", lambda label, **_kwargs: "absent")
    result = node.dispatch({
        "operation": "cancel", "managed_root": str(managed), "box": "b",
        "p_cores": 4, "token_pool_size": 1, "run_dir": str(run),
        "lease_token": "tok", "identity": remote, "expected_owner": owner,
    })
    assert removes["n"] >= 1
    assert result["status"] == "unknown"
    lease = json.loads((run / "lease.json").read_text(encoding="utf-8"))
    assert lease["state"] == "draining"
    assert lease["job_remove_pending"] is True


def test_deadline_kill_of_a_dead_holder_records_deadline(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    managed = tmp_path / "managed"
    root = managed / "admission"
    root.mkdir(parents=True)
    (root / "queue.lock").write_text("", encoding="utf-8")
    monkeypatch.setattr(node, "clear_tree", lambda *args, **kwargs: True)

    def make(name, **extra):
        run = managed / "runs" / name
        run.mkdir(parents=True)
        state = {
            "lease_id": name, "lease_token": "tok", "state": "draining",
            "token_index": 0, "launch_label": "com.goalflight.remote-ci." + name,
        }
        state.update(extra)
        (run / "lease.json").write_text(json.dumps(state), encoding="utf-8")
        return run, state

    run, state = make(
        "noexit", started_at=time.time() - 12, cpu_seconds=4.2,
        cpu_timeout_seconds=100, cpu_accounting_fallback=False, last_progress=4096,
    )
    assert node.finish_dead_workload(root, run, state, "deadline")["status"] == "cancelled"
    body = json.loads((run / "result.json").read_text(encoding="utf-8"))
    assert body["returncode"] == 124
    assert body["timed_out"] is True
    assert body["status"] == "killed-by-deadline"
    assert body["deadline_kind"] == "unknown"
    assert body["wall_seconds"] >= 12
    assert body["cpu_seconds"] == 4.2
    assert body["last_progress"] == 4096

    run, state = make("zero", exit_known=True, exit_code=0)
    node.finish_dead_workload(root, run, state, "deadline")
    body = json.loads((run / "result.json").read_text(encoding="utf-8"))
    assert body["status"] == "killed-by-deadline"
    assert body["returncode"] == 124
    assert body["timed_out"] is True
    assert body["deadline_kind"] == "unknown"
    assert body["cpu_accounting"] == "unknown"

    run, state = make("kept")
    (run / "result.json").write_text(
        json.dumps({"status": "died", "returncode": 9, "timed_out": False}),
        encoding="utf-8")
    node.finish_dead_workload(root, run, state, "deadline")
    body = json.loads((run / "result.json").read_text(encoding="utf-8"))
    assert body["status"] == "died"
    assert body["returncode"] == 9


@pytest.mark.parametrize(
    ("marker_state", "expected_indexes", "expected_reason"),
    [
        ("indexed", {0}, None),
        ("legacy", {0}, "unknown-token-ownership"),
        ("unreadable", {0}, "unknown-token-ownership"),
        ("missing", {0}, "unknown-token-ownership"),
    ],
)
def test_unreadable_admitted_lease_reserves_token_ownership(
        tmp_path, monkeypatch, marker_state, expected_indexes, expected_reason):
    import builtins
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    monkeypatch.setattr(node, "sample", lambda *_args: {
        "hostname": "test-node", "load1": 0.0, "load_average": [0.0, 0.0, 0.0],
        "cpu_busy_fraction": 0.0, "p_cores": 8, "token_pool_size": 2,
        "self_cap": 4, "tools": {"python": True, "node": True, "git": True},
    })
    managed = tmp_path / "managed"
    run = managed / "runs" / "bad"
    run.mkdir(parents=True)
    (run / "lease.json").write_text(json.dumps({
        "lease_id": "bad", "state": "admitted", "token_index": 0,
    }), encoding="utf-8")
    (run / "request.json").write_text(json.dumps({
        "resident_submission": True, "request_id": "bad-request", "arm": "candidate",
    }), encoding="utf-8")
    marker = managed / "repos" / "project-a" / "slot-meta" / "s-01.json"
    marker.parent.mkdir(parents=True)
    if marker_state == "indexed":
        marker.write_text(json.dumps({
            "state": "leased", "lease_id": "bad", "token_index": 0,
            "run_dir": str(run),
        }), encoding="utf-8")
    elif marker_state == "legacy":
        marker.write_text(json.dumps({
            "state": "leased", "lease_id": "bad", "run_dir": str(run),
        }), encoding="utf-8")
    elif marker_state == "unreadable":
        marker.write_text(json.dumps({
            "state": "leased", "lease_id": "bad", "token_index": 0,
            "run_dir": str(run),
        }), encoding="utf-8")
    token_path = managed / "admission" / "tokens" / "0"
    token_path.parent.mkdir(parents=True)
    token = node.try_lock(token_path)
    assert token is not None
    token.close()  # the holder exited while its launchd workload remains
    (run / "lease.json").write_text("{", encoding="utf-8")
    if marker_state == "unreadable":
        read_json = node.read_json

        def unreadable_marker(path):
            if Path(path) == marker:
                raise PermissionError("slot marker is unreadable")
            return read_json(path)

        monkeypatch.setattr(node, "read_json", unreadable_marker)
    reserved, reason = node.reserved_token_indexes(managed, token_pool_size=2)
    assert reserved == expected_indexes
    assert reason == expected_reason
    assert node.admission_queue_state(managed) == ({}, {}, 0)
    report = node.dispatch({
        "operation": "health", "managed_root": str(managed), "box": "b",
        "p_cores": 8, "token_pool_size": 2, "python_interpreter": sys.executable,
    })
    assert report["tokens"].get("reservation_reason") == expected_reason
    assert report["tokens"]["in_use"] == 1
    assert report["tokens"]["free"] == 1
    listed = node.dispatch({
        "operation": "list", "managed_root": str(managed), "box": "b",
        "p_cores": 8, "token_pool_size": 2, "python_interpreter": sys.executable,
    })
    unread = [row for row in listed if row.get("state") == "UNREADABLE"]
    assert len(unread) == 1
    assert unread[0]["path"] == str(run / "lease.json")
    assert unread[0]["run_directory"] == str(run)
    assert unread[0]["lease_id"] == run.name
    assert unread[0]["request_id"] == "bad-request"


def test_wait_dead_treats_a_zombie_as_gone(monkeypatch):
    clock = {"n": 0}

    def monotonic():
        clock["n"] += 1
        return 0.0 if clock["n"] < 6 else 10.0

    monkeypatch.setattr(time, "monotonic", monotonic)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    monkeypatch.setattr(os, "kill", lambda pid, sig: None)
    monkeypatch.setattr(os, "getpgid", lambda pid: (_ for _ in ()).throw(ProcessLookupError(pid)))
    _wait_dead(123)


def test_wait_dead_dumps_state_when_the_pid_survives(monkeypatch):
    clock = {"n": 0}

    def monotonic():
        clock["n"] += 1
        return 0.0 if clock["n"] < 3 else 100.0

    monkeypatch.setattr(time, "monotonic", monotonic)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    monkeypatch.setattr(os, "getpgid", lambda pid: 0)
    with pytest.raises(AssertionError, match="no launch diagnostic context"):
        _wait_dead(123)


@pytest.mark.parametrize("kind,status,code,extra", [
    ("capacity-refused", "capacity", 75, {}),
    ("cancelled", "cancelled", 130, {}),
    ("deadline", "timeout", 124, {"timed_out": True}),
    ("died", "setup-failed", 2, {"returncode": 9}),
])
def test_structured_outcome_ignores_stdout(tmp_path, kind, status, code, extra):
    config = _config(tmp_path)
    runner = RemoteRunner(config, executor=lambda argv, env, timeout: None)
    identity = {
        "host": "measured-node", "pid": "4", "start_token": "tok",
        "run_dir": "/runs/abc", "lease_id": "abc", "lease_token": "lease",
    }
    record = {
        "remote_run": identity,
        "holder_alive": True,
        "sample": {"hostname": "measured-node"},
        "result": {
            "status": kind,
            "returncode": code,
            "stdout": "initializing tests\n",
            "stderr": "",
            **extra,
        },
    }

    class Node:
        box = config.boxes["box-a"]

        def call(self, operation, **kwargs):
            assert operation == "status"
            return record

    outcome = runner._watch(
        spec(), Node(), {"run_dir": "/runs/abc", "lease_token": "lease"}, {})
    # A `died` status without exit_known is not a command verdict, so it falls back.
    assert outcome.status == status
    assert outcome.returncode == code


def test_requirement_hash_inputs_follow_attached_and_spaced_includes(tmp_path):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    (slot / "requirements-test.txt").write_text(
        "-rshared.txt\n-c constraints.txt\n-r=attached.txt\n-cconstraints-extra.txt\n",
        encoding="utf-8")
    for name in ("shared.txt", "constraints.txt", "attached.txt", "constraints-extra.txt"):
        (slot / name).write_text(name + "==1\n", encoding="utf-8")
    inputs = node._requirement_inputs(slot.resolve(), Path("requirements-test.txt"))
    assert {path.name for path, _ in inputs} == {
        "requirements-test.txt", "shared.txt", "constraints.txt",
        "attached.txt", "constraints-extra.txt",
    }

    (slot / "shared.txt").write_text("-r requirements-test.txt\n", encoding="utf-8")
    cyclic_inputs = node._requirement_inputs(slot.resolve(), Path("requirements-test.txt"))
    assert len(cyclic_inputs) == 5


def test_venv_setup_ignores_project_pythonpath_but_test_command_keeps_it(
    tmp_path, monkeypatch,
):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "queue-project"
    slot.mkdir()
    (slot / "queue.py").write_text("REPO_QUEUE = 'from-project'\n", encoding="utf-8")
    (slot / "requirements-test.txt").write_text("", encoding="utf-8")
    setup_env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(tmp_path),
        "PYTHONPATH": str(slot),
    }
    setup_environments = []
    run_setup = node._run_setup

    def capture_setup_environment(*args, **kwargs):
        setup_environments.append(dict(kwargs["env"]))
        return run_setup(*args, **kwargs)

    monkeypatch.setattr(node, "_run_setup", capture_setup_environment)

    venv, _digest = node.prepare_venv(
        tmp_path / "managed", "queue-project", slot,
        "requirements-test.txt", sys.executable, env=setup_env,
    )
    assert setup_environments
    assert all("PYTHONPATH" not in environment for environment in setup_environments)

    test_env = {**setup_env}
    result = subprocess.run(
        [str(venv / "bin" / "python"), "-c",
         "import queue; print(queue.REPO_QUEUE)"],
        cwd=slot, env=test_env, capture_output=True, text=True, check=True,
    )
    assert result.stdout.strip() == "from-project"


def test_incomplete_cached_venv_is_rebuilt_without_completion_marker(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    (slot / "requirements-test.txt").write_text("pytest==9.0.3\n", encoding="utf-8")
    calls = []

    def setup(argv, **kwargs):
        calls.append(list(argv))
        if argv[1:3] == ["-m", "venv"]:
            target = Path(argv[3])
            (target / "bin").mkdir(parents=True)
            python = target / "bin/python"
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
        stdout = "Python 3.14.5\n" if argv[-1] == "--version" else ""
        return subprocess.CompletedProcess(argv, 0, stdout, "")

    monkeypatch.setattr(node, "_run_setup", setup)
    managed = tmp_path / "managed"
    venv, digest = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable)
    marker = venv / ".goalflight-complete"
    assert marker.read_text().strip() == digest
    marker.unlink()
    calls.clear()
    rebuilt, rebuilt_digest = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable)
    assert rebuilt == venv and rebuilt_digest == digest
    assert sum(call[1:3] == ["-m", "venv"] for call in calls) == 1
    assert marker.read_text().strip() == digest


def test_interrupted_venv_install_is_not_marked_ready(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    (slot / "requirements-test.txt").write_text("PyYAML==6.0.2\n", encoding="utf-8")

    def setup(argv, **kwargs):
        if argv[-1] == "--version":
            return subprocess.CompletedProcess(argv, 0, "Python fake 3.14\n", "")
        if argv[1:3] == ["-m", "venv"]:
            python = Path(argv[3]) / "bin/python"
            python.parent.mkdir(parents=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[1:4] == ["-m", "pip", "install"]:
            return subprocess.CompletedProcess(argv, 1, "", "interrupted")
        raise AssertionError(argv)

    monkeypatch.setattr(node, "_run_setup", setup)
    managed = tmp_path / "managed"
    with pytest.raises(ValueError, match="could not install project test requirements"):
        node.prepare_venv(managed, "repo", slot, "requirements-test.txt", sys.executable)
    venv_root = managed / "venvs" / "repo"
    assert not [path for path in venv_root.iterdir() if path.is_dir()]


def test_cached_venv_missing_pinned_package_is_rebuilt(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    (slot / "requirements-test.txt").write_text("PyYAML==6.0.2\n", encoding="utf-8")
    installed = False
    calls = []

    def setup(argv, **kwargs):
        nonlocal installed
        calls.append(list(argv))
        if argv[-1] == "--version":
            return subprocess.CompletedProcess(argv, 0, "Python fake 3.14\n", "")
        if argv[1:3] == ["-m", "venv"]:
            python = Path(argv[3]) / "bin/python"
            python.parent.mkdir(parents=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
        elif argv[1:4] == ["-m", "pip", "install"]:
            installed = True
        elif argv[1] == "-c":
            return subprocess.CompletedProcess(argv, 0 if installed else 1, "", "")
        else:
            raise AssertionError(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(node, "_run_setup", setup)
    managed = tmp_path / "managed"
    first, first_hash = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable)
    installed = False
    rebuilt, rebuilt_hash = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable)

    assert rebuilt == first
    assert rebuilt_hash == first_hash
    assert sum(call[1:3] == ["-m", "venv"] for call in calls) == 2
    assert installed


def test_requirements_venv_key_preserves_deployed_digest(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    requirements = slot / "requirements-test.txt"
    content = b"PyYAML==6.0.2\n"
    requirements.write_bytes(content)
    version = "Python fake 3.14\n"
    calls = []

    def setup(argv, **_kwargs):
        calls.append(list(argv))
        if argv[-1] == "--version":
            return subprocess.CompletedProcess(argv, 0, version, "")
        if argv[1:3] == ["-m", "venv"]:
            python = Path(argv[3]) / "bin" / "python"
            python.parent.mkdir(parents=True, exist_ok=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[1:4] == ["-m", "pip", "install"]:
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(argv)

    monkeypatch.setattr(node, "_run_setup", setup)
    monkeypatch.setattr(node, "_venv_has_pinned_requirements", lambda *_args, **_kwargs: True)

    _venv, digest = node.prepare_venv(
        tmp_path / "managed", "repo", slot, "requirements-test.txt", sys.executable,
    )

    expected = hashlib.sha256()
    expected.update(str(Path(sys.executable).resolve()).encode())
    expected.update(version.encode())
    expected.update(b"requirements-test.txt")
    expected.update(content)
    assert digest == expected.hexdigest()
    assert sum(argv[1:3] == ["-m", "venv"] for argv in calls) == 1


@pytest.mark.xfail(
    reason="Setup PYTHONPATH isolation lands in b-1226.", strict=False,
)
def test_cached_pinned_requirement_ignores_runner_pythonpath_base(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "slot"
    slot.mkdir()
    (slot / "requirements-test.txt").write_text(
        "PyYAML==6.0.2\n", encoding="utf-8",
    )
    base = tmp_path / "base-site-packages"
    dist_info = base / "PyYAML-6.0.2.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: PyYAML\nVersion: 6.0.2\n\n",
        encoding="utf-8",
    )
    private_package_installed = False
    calls = []

    def setup(argv, **kwargs):
        nonlocal private_package_installed
        calls.append((list(argv), kwargs.get("env")))
        if argv[-1] == "--version":
            return subprocess.CompletedProcess(argv, 0, "Python fake 3.14\n", "")
        if argv[1:3] == ["-m", "venv"]:
            python = Path(argv[3]) / "bin/python"
            python.parent.mkdir(parents=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
        elif argv[1:4] == ["-m", "pip", "install"]:
            private_package_installed = True
        elif argv[1] == "-c":
            setup_env = kwargs.get("env") or {}
            base_visible = (
                setup_env.get("PYTHONPATH") == str(base)
                and (dist_info / "METADATA").is_file()
            )
            return subprocess.CompletedProcess(
                argv, 0 if base_visible or private_package_installed else 1, "", "",
            )
        else:
            raise AssertionError(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(node, "_run_setup", setup)
    managed = tmp_path / "managed"
    first, digest = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable,
    )
    assert (first / ".goalflight-complete").read_text().strip() == digest

    # Model a cached venv whose pinned package is absent while the runner's
    # PYTHONPATH still exposes an exact matching copy from the shared base.
    private_package_installed = False
    rebuilt, rebuilt_digest = node.prepare_venv(
        managed, "repo", slot, "requirements-test.txt", sys.executable,
        env={
            "GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED": "1",
            "PYTHONPATH": str(base),
        },
    )

    installs = [argv for argv, _env in calls if argv[1:4] == ["-m", "pip", "install"]]
    assert rebuilt == first
    assert rebuilt_digest == digest
    assert len(installs) == 2


def test_project_file_venv_key_tracks_tree_pin_and_reuses_identical_pin(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    calls = []
    real_setup = node._run_setup

    def setup(argv, **kwargs):
        calls.append(list(argv))
        if argv[-1] == "--version":
            return subprocess.CompletedProcess(argv, 0, "Python fake 3.14\n", "")
        if argv[1:3] == ["-m", "venv"]:
            python = Path(argv[3]) / "bin/python"
            python.parent.mkdir(parents=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
        elif argv[1] == "-c":
            if "tomllib" in argv[2]:
                return real_setup(argv, **kwargs)
            if "pip._vendor.packaging.markers" in argv[2]:
                return real_setup(argv, **kwargs)
            expected = json.loads(argv[-1])
            installed = {
                name: {
                    "version": pin.get("version"),
                    "git_commit": (
                        pin["git_commit"] + "0" * (40 - len(pin["git_commit"]))
                        if "git_commit" in pin else None
                    ),
                }
                for name, pin in expected.items()
            }
            return subprocess.CompletedProcess(argv, 0, json.dumps(installed), "")
        elif argv[1:4] != ["-m", "pip", "install"]:
            raise AssertionError(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(node, "_run_setup", setup)
    managed = tmp_path / "managed"
    trees = [tmp_path / name for name in ("tree-a", "tree-b", "tree-c")]
    pins = ("9c327c2", "66ec4a3", "9c327c2")
    venvs = []
    old_scheme_venv = None
    for tree, pin in zip(trees, pins):
        tree.mkdir()
        project_file = tree / "pyproject.toml"
        project_file.write_text(
            "[project]\n"
            "name = 'pin-key-fixture'\n"
            "version = '0.1.0'\n"
            "dependencies = ['samplelib']\n"
            "[tool.uv.sources]\n"
            f"samplelib = {{ git = 'https://example.invalid/samplelib.git', rev = '{pin}' }}\n",
            encoding="utf-8",
        )
        if tree.name == "tree-a":
            old_digest = hashlib.sha256()
            old_digest.update(str(Path(sys.executable).resolve()).encode())
            old_digest.update(b"Python fake 3.14\n")
            old_digest.update(b"pyproject.toml")
            old_digest.update(project_file.read_bytes())
            old_digest.update(b"project-extras")
            old_digest.update(b"[]")
            old_scheme_venv = managed / "venvs" / "repo" / old_digest.hexdigest()
            old_scheme_venv.mkdir(parents=True)
            old_python = old_scheme_venv / "bin/python"
            old_python.parent.mkdir()
            old_python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            old_python.chmod(0o755)
            (old_scheme_venv / ".goalflight-complete").write_text(
                old_digest.hexdigest(), encoding="ascii",
            )
        expected = node._project_pinned_packages(tree / "pyproject.toml", [])
        assert expected == {"samplelib": {"git_commit": pin}}
        venv, _digest = node.prepare_venv(
            managed, "repo", tree, {"project_file": "pyproject.toml", "extras": []},
            sys.executable,
        )
        if tree.name == "tree-a":
            assert venv != old_scheme_venv
        records = node._pinned_package_records(
            venv / "bin" / "python", expected, setup_kwargs={},
        )
        assert records["samplelib"]["installed"]["git_commit"] == pin + "0" * (40 - len(pin))
        assert records["samplelib"]["matches"] is True
        venvs.append(venv)

    assert venvs[0] != venvs[1]
    assert venvs[0] == venvs[2]
    assert sum(call[1:3] == ["-m", "venv"] for call in calls) == 2
    installs = [call for call in calls if call[1:4] == ["-m", "pip", "install"]]
    assert len(installs) == 2
    for install, pin in zip(installs, pins[:2]):
        assert f"samplelib @ git+https://example.invalid/samplelib.git@{pin}" in install
        assert "--editable" not in install


def test_layered_environment_rejects_interpreter_version_mismatch(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    interpreter = tmp_path / "python-3.14"
    interpreter.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    interpreter.chmod(0o755)
    base_environment = tmp_path / "base-venv"
    base_python = base_environment / "bin" / "python"
    base_python.parent.mkdir(parents=True)
    base_python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    base_python.chmod(0o755)
    site_packages = base_environment / "lib" / "python3.99" / "site-packages"
    site_packages.mkdir(parents=True)
    (base_environment / "pyvenv.cfg").write_text(
        "home = /usr/bin\nversion = 3.14.0\n", encoding="utf-8",
    )
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text("[project]\nname='fixture'\n", encoding="utf-8")

    def fake_setup(argv, **_kwargs):
        version = "3.12\n" if argv[0] == str(base_python) else "3.14\n"
        return subprocess.CompletedProcess(argv, 0, version, "")

    monkeypatch.setattr(node, "_run_setup", fake_setup)
    with pytest.raises(ValueError, match="Python 3.14 does not match base_site_packages Python 3.12"):
        node.prepare_venv(
            tmp_path / "managed", "fixture", project,
            {
                "project_file": "pyproject.toml", "extras": [],
                "interpreter": str(interpreter),
                "base_site_packages": str(site_packages),
            },
            str(interpreter),
        )
    assert not (tmp_path / "managed" / "venvs").exists()


def test_project_environment_file_is_parsed_by_configured_interpreter(
        tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    project_file = tmp_path / "pyproject.toml"
    project_file.write_text("[project]\nname = 'fixture'\n", encoding="utf-8")
    interpreter = tmp_path / "configured-python"
    calls = []

    def fake_setup(argv, **_kwargs):
        calls.append(list(argv))
        return subprocess.CompletedProcess(
            argv, 0, json.dumps({"project": {"name": "fixture", "dependencies": []}}), "",
        )

    monkeypatch.setattr(node, "_run_setup", fake_setup)
    assert node._project_environment_details(project_file, [], str(interpreter)) == ({}, [])
    assert calls[0][0] == str(interpreter)
    assert "tomllib" in calls[0][2]


def test_project_environment_ignores_unrelated_toml_datetime(tmp_path):
    import goalflight_remote_ci_node as node

    project_file = tmp_path / "pyproject.toml"
    project_file.write_text(
        "[project]\nname = 'fixture'\n"
        "[tool.x]\ncreated = 2026-11-18T12:34:56Z\n",
        encoding="utf-8",
    )

    assert node._project_environment_details(project_file, []) == ({}, [])


def test_project_environment_cache_key_includes_interpreter_identity(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text("[project]\nname='fixture'\n", encoding="utf-8")
    interpreter = tmp_path / "configured-python"
    interpreter.write_text("#!/bin/sh\n# interpreter one\nexit 0\n", encoding="utf-8")
    interpreter.chmod(0o755)
    base_environment = tmp_path / "base-environment"
    base_python = base_environment / "bin" / "python"
    base_python.parent.mkdir(parents=True)
    base_python.write_text("#!/bin/sh\n# base interpreter\nexit 0\n", encoding="utf-8")
    base_python.chmod(0o755)
    (base_environment / "pyvenv.cfg").write_text(
        "version = 3.12.13\n", encoding="utf-8",
    )
    base_site_packages = base_environment / "lib" / "python3.99" / "site-packages"
    base_site_packages.mkdir(parents=True)

    monkeypatch.setattr(node, "_project_environment_details", lambda *_args, **_kwargs: ({}, []))
    monkeypatch.setattr(node, "_pinned_package_records", lambda *_args, **_kwargs: {})

    def fake_setup(argv, **_kwargs):
        if argv[1:3] == ["-c", 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")']:
            return subprocess.CompletedProcess(argv, 0, "3.12\n", "")
        if argv[1:3] == ["-m", "venv"]:
            target = Path(argv[3])
            python = target / "bin" / "python"
            python.parent.mkdir(parents=True, exist_ok=True)
            python.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            python.chmod(0o755)
            return subprocess.CompletedProcess(argv, 0, "", "")
        assert argv[1] == "--version"
        return subprocess.CompletedProcess(argv, 0, "Python 3.12.13\n", "")

    monkeypatch.setattr(node, "_run_setup", fake_setup)
    recipe = {
        "project_file": "pyproject.toml", "extras": [],
        "interpreter": str(interpreter),
        "base_site_packages": str(base_site_packages),
    }
    first = node.prepare_venv(
        tmp_path / "managed", "fixture", project, recipe, str(interpreter),
    )
    replacement = tmp_path / "replacement-python"
    replacement.write_text(
        "#!/bin/sh\n# interpreter two, same version\nexit 0\n", encoding="utf-8",
    )
    replacement.chmod(0o755)
    replacement.replace(interpreter)
    os.utime(
        interpreter,
        ns=(interpreter.stat().st_atime_ns, interpreter.stat().st_mtime_ns + 2_000_000_000),
    )
    second = node.prepare_venv(
        tmp_path / "managed", "fixture", project, recipe, str(interpreter),
    )

    assert first[0] != second[0]
    assert first[1] != second[1]


def test_layered_project_environment_keeps_tree_pins_and_base_editables(tmp_path):
    import goalflight_remote_ci_node as node

    private = tmp_path / "private-venv"
    subprocess.run([sys.executable, "-m", "venv", str(private)], check=True)
    python = private / "bin" / "python"
    purelib = Path(subprocess.check_output(
        [str(python), "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        text=True,
    ).strip())
    base = tmp_path / "base-site-packages"
    base.mkdir()
    tree_commit = "a" * 40
    base_commit = "b" * 40

    def add_package(site_packages, name, version, *, commit=None):
        package = site_packages / name
        package.mkdir()
        (package / "__init__.py").write_text(
            f"VERSION = {version!r}\n", encoding="utf-8",
        )
        dist_info = site_packages / f"{name}-{version}.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n\n",
            encoding="utf-8",
        )
        if commit is not None:
            (dist_info / "direct_url.json").write_text(json.dumps({
                "url": f"file:///checkouts/{name}",
                "vcs_info": {"vcs": "git", "commit_id": commit},
            }), encoding="utf-8")

    purelib.mkdir(parents=True, exist_ok=True)
    add_package(purelib, "samplelib", "2.0.0", commit=tree_commit)
    add_package(purelib, "numpy", "1.0.0")
    add_package(base, "samplelib", "1.0.0", commit=base_commit)
    add_package(base, "numpy", "2.0.0")

    editable_checkout = tmp_path / "base-editable-checkout"
    (editable_checkout / "editable_only").mkdir(parents=True)
    (editable_checkout / "editable_only" / "__init__.py").write_text(
        "VALUE = 'from-base'\n", encoding="utf-8",
    )
    (base / "00-base-hook.pth").write_text(
        "import builtins; builtins.GOALFLIGHT_BASE_PTH_RAN = True\n",
        encoding="utf-8",
    )
    (base / "editable-checkout.pth").write_text(
        str(editable_checkout) + "\n", encoding="utf-8",
    )
    editable_info = base / "editable-only-0.1.0.dist-info"
    editable_info.mkdir()
    (editable_info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: editable-only\nVersion: 0.1.0\n\n",
        encoding="utf-8",
    )

    base_receipt = node._layer_base_site_packages(
        python, str(base), setup_kwargs={},
    )
    runtime_probe = subprocess.run(
        [str(python), "-c", (
            "import builtins, importlib.metadata as metadata, json, samplelib, numpy, editable_only\n"
            "distribution = metadata.distribution('samplelib')\n"
            "direct_url = json.loads(distribution.read_text('direct_url.json'))\n"
            "print(json.dumps({"
            "'module': samplelib.__file__, 'module_version': samplelib.VERSION, "
            "'version': metadata.version('samplelib'), "
            "'distribution_version': distribution.version, "
            "'git_commit': direct_url['vcs_info']['commit_id'], "
            "'numpy_version': metadata.version('numpy'), "
            "'numpy_distribution_version': metadata.distribution('numpy').version, "
            "'editable_value': editable_only.VALUE, "
            "'base_pth_ran': getattr(builtins, 'GOALFLIGHT_BASE_PTH_RAN', False)}))"
        )], capture_output=True, text=True, check=True,
    )
    runtime = json.loads(runtime_probe.stdout)
    assert Path(runtime["module"]).is_relative_to(purelib)
    assert runtime["module_version"] == "2.0.0"
    assert runtime["version"] == runtime["distribution_version"] == "2.0.0"
    assert runtime["git_commit"] == tree_commit
    assert runtime["git_commit"] != base_commit
    assert runtime["numpy_version"] == runtime["numpy_distribution_version"] == "1.0.0"
    assert runtime["editable_value"] == "from-base"
    assert runtime["base_pth_ran"] is True

    pinned_packages = node._pinned_package_records(
        python,
        {"samplelib": {"git_commit": tree_commit}, "numpy": {"version": "1.0.0"}},
        setup_kwargs={},
    )
    assert pinned_packages["samplelib"]["installed"]["git_commit"] == tree_commit
    assert pinned_packages["samplelib"]["matches"] is True
    assert pinned_packages["numpy"]["installed"]["version"] == "1.0.0"
    assert pinned_packages["numpy"]["matches"] is True
    assert base_receipt["path"] == str(base.resolve())
    assert len(base_receipt["identity_sha256"]) == 64

    run = tmp_path / "run"
    run.mkdir()
    spec_path = run / "workload-spec.json"
    spec_path.write_text(json.dumps({
        "argv": [sys.executable, "-c", "pass"],
        "cwd": "",
        "env": {
            "HOME": str(tmp_path),
            "TMPDIR": str(tmp_path),
            "GOALFLIGHT_REMOTE_CI_PINNED_PACKAGES_JSON": json.dumps(pinned_packages),
            "GOALFLIGHT_REMOTE_CI_PROFILE_RECEIPT_JSON": json.dumps({
                "base_site_packages": base_receipt,
            }),
        },
        "emit_receipt": True,
    }), encoding="utf-8")
    (run / "lease.json").write_text(
        json.dumps({"deadline_epoch": time.time() + 10}), encoding="utf-8",
    )
    gate = run / "workload-go"
    gate.touch()
    result = subprocess.run(
        [sys.executable, "-c", node._WORKLOAD_WRAPPER, str(spec_path), str(gate)],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr
    receipt = next(
        json.loads(line) for line in result.stdout.splitlines()
        if "goalflight.remote-ci.receipt.v1" in line
    )
    assert receipt["pinned_packages"] == pinned_packages
    assert receipt["profile"]["base_site_packages"] == base_receipt


def test_project_venv_rejects_missing_base_site_packages(tmp_path):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "tree"
    slot.mkdir()
    (slot / "pyproject.toml").write_text(
        "[project]\nname = 'base-layer-validation'\nversion = '0.1.0'\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="base_site_packages is unavailable"):
        node.prepare_venv(
            tmp_path / "managed", "repo", slot,
            {
                "project_file": "pyproject.toml", "extras": [],
                "interpreter": sys.executable,
                "base_site_packages": str(tmp_path / "missing-site-packages"),
            },
            sys.executable,
        )


@pytest.mark.parametrize("symlink_alias", [False, True])
def test_project_venv_rejects_base_site_packages_inside_cached_venv(
    tmp_path, symlink_alias,
):
    import goalflight_remote_ci_node as node

    slot = tmp_path / "tree"
    slot.mkdir()
    (slot / "pyproject.toml").write_text(
        "[project]\nname = 'base-layer-self-reference'\nversion = '0.1.0'\n",
        encoding="utf-8",
    )
    managed = tmp_path / "managed"
    recipe = {
        "project_file": "pyproject.toml", "extras": [],
        "interpreter": sys.executable,
    }
    cached, _digest = node.prepare_venv(
        managed, "repo", slot, recipe, sys.executable,
    )
    site_packages = Path(subprocess.check_output(
        [str(cached / "bin" / "python"), "-c",
         "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        text=True,
    ).strip()).resolve()
    base_site_packages = site_packages
    if symlink_alias:
        base_site_packages = tmp_path / "base-site-packages-alias"
        base_site_packages.symlink_to(site_packages, target_is_directory=True)

    with pytest.raises(ValueError, match="inside the cached project venv"):
        node.prepare_venv(
            managed, "repo", slot,
            {**recipe, "base_site_packages": str(base_site_packages)},
            sys.executable,
        )


def test_concurrent_project_runs_use_private_editables_and_console_scripts(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    import goalflight_remote_ci_node as node

    managed = tmp_path / "cache with space" / "managed"
    trees = [tmp_path / name for name in ("tree-a", "tree-b")]
    metadata = (
        "[build-system]\n"
        "requires = []\n"
        "build-backend = 'fixture_backend'\n"
        "backend-path = ['.']\n"
        "\n"
        "[project]\n"
        "name = 'same-pin-fixture'\n"
        "version = '0.1.0'\n"
        "dependencies = []\n"
        "\n"
        "[project.scripts]\n"
        "fixture-tool = 'same_pin_fixture.cli:main'\n"
    )
    backend = '''\
import base64
import csv
import hashlib
import io
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

def get_requires_for_build_editable(config_settings=None):
    return []

def build_editable(wheel_directory, config_settings=None, metadata_directory=None):
    wheel_name = "same_pin_fixture-0.1.0-0.editable-py3-none-any.whl"
    dist_info = "same_pin_fixture-0.1.0.dist-info"
    source = str(Path(__file__).parent / "src") + "\\n"
    members = {
        "same_pin_fixture.pth": source.encode(),
        dist_info + "/METADATA": (
            "Metadata-Version: 2.1\\nName: same-pin-fixture\\nVersion: 0.1.0\\n\\n"
        ).encode(),
        dist_info + "/WHEEL": (
            "Wheel-Version: 1.0\\nGenerator: fixture\\n"
            "Root-Is-Purelib: true\\nTag: py3-none-any\\n"
        ).encode(),
        dist_info + "/entry_points.txt": (
            "[console_scripts]\\nfixture-tool = same_pin_fixture.cli:main\\n"
        ).encode(),
    }
    record_path = dist_info + "/RECORD"
    record = io.StringIO(newline="")
    writer = csv.writer(record, lineterminator="\\n")
    for path, content in members.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(content).digest())
        writer.writerow([path, "sha256=" + digest.decode().rstrip("="), len(content)])
    writer.writerow([record_path, "", ""])
    members[record_path] = record.getvalue().encode()
    wheel_path = Path(wheel_directory) / wheel_name
    with ZipFile(wheel_path, "w", ZIP_DEFLATED) as wheel:
        for path, content in members.items():
            wheel.writestr(path, content)
    return wheel_name
'''
    for tree, value in zip(trees, ("tree-a", "tree-b")):
        (tree / "src" / "same_pin_fixture").mkdir(parents=True)
        (tree / "pyproject.toml").write_text(metadata, encoding="utf-8")
        (tree / "fixture_backend.py").write_text(backend, encoding="utf-8")
        (tree / "src" / "same_pin_fixture" / "__init__.py").write_text(
            f"VALUE = {value!r}\n", encoding="utf-8",
        )
        (tree / "src" / "same_pin_fixture" / "cli.py").write_text(
            "import same_pin_fixture\n"
            "def main():\n"
            "    print(same_pin_fixture.VALUE)\n",
            encoding="utf-8",
        )

    cached, _digest = node.prepare_venv(
        managed, "repo", trees[0],
        {"project_file": "pyproject.toml", "extras": []}, sys.executable,
    )
    pip_entry = cached / "bin" / "pip"
    pip_wrapper = pip_entry.read_bytes().splitlines()
    assert " " in str(cached)
    assert pip_wrapper[0] == b"#!/bin/sh"
    assert pip_wrapper[1].startswith(b"'''exec' ")
    assert os.fsencode(cached / "bin") in pip_wrapper[1]
    assert pip_wrapper[1].endswith(b' "$0" "$@"')
    pytest_entry = cached / "bin" / "pytest"
    pytest_entry.write_text(
        f"#!{cached / 'bin' / 'python'}\n"
        "import sys\n"
        "print(sys.prefix)\n",
        encoding="utf-8",
    )
    pytest_entry.chmod(0o755)

    def venv_snapshot(root):
        digest = hashlib.sha256()
        for path in sorted(root.rglob("*")):
            digest.update(path.relative_to(root).as_posix().encode())
            if path.is_symlink():
                digest.update(b"link:" + os.readlink(path).encode())
            elif path.is_file():
                digest.update(b"file:" + path.read_bytes())
            else:
                digest.update(b"directory")
        return digest.digest()

    cached_snapshot = venv_snapshot(cached)
    assert trees[0].joinpath("pyproject.toml").read_bytes() == trees[1].joinpath(
        "pyproject.toml").read_bytes()
    barrier = threading.Barrier(2)

    def run_tree(tree):
        barrier.wait(timeout=30)
        private, copy_method = node._clone_private_project_venv(
            cached, tmp_path / (tree.name + "-scratch"), tree,
            deadline=time.monotonic() + 120,
        )
        pytest_result = subprocess.run(
            [str(private / "bin" / "pytest")],
            cwd=tree, capture_output=True, text=True, check=True,
        )
        pip_version = subprocess.run(
            [str(private / "bin" / "pip"), "--version"],
            cwd=tree, capture_output=True, text=True, check=True,
        )
        assert str(private) in pip_version.stdout
        install = subprocess.run(
            [str(private / "bin" / "pip"), "install", "--no-deps",
             "--force-reinstall", "--editable", str(tree)],
            cwd=tree, capture_output=True, text=True,
        )
        assert install.returncode == 0, install.stderr
        result = subprocess.run(
            [str(private / "bin" / "fixture-tool")],
            cwd=tree, capture_output=True, text=True, check=True,
        )
        return private, copy_method, result.stdout.strip(), pytest_result.stdout.strip()

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(run_tree, trees))

    assert results[0][0] != results[1][0]
    assert all(mode in {"apfs-clone", "full-copy-fallback"} for _, mode, *_ in results)
    assert [output for _, _, output, _ in results] == ["tree-a", "tree-b"]
    assert [prefix for _, _, _, prefix in results] == [str(path) for path, *_ in results]
    assert venv_snapshot(cached) == cached_snapshot
    for private, *_ in results:
        text_paths = [private / "pyvenv.cfg"]
        text_paths.extend(
            path for path in (private / "bin").iterdir()
            if path.name.lower().startswith("activate")
        )
        for path in text_paths:
            if path.is_file():
                assert str(cached) not in path.read_text(encoding="utf-8")


def test_private_project_venv_clone_falls_back_to_full_copy(tmp_path, monkeypatch):
    import goalflight_remote_ci_node as node

    cached = tmp_path / "cached"
    interpreter = cached / "bin" / "python"
    interpreter.parent.mkdir(parents=True)
    interpreter.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    interpreter.chmod(0o755)
    project = tmp_path / "project"
    project.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    calls = []

    def setup(argv, **kwargs):
        calls.append(list(argv))
        if argv[:3] == ["/bin/cp", "-c", "-R"]:
            Path(argv[-1]).mkdir()
            return subprocess.CompletedProcess(argv, 1, "", "clone unsupported")
        if argv[:2] == ["/bin/cp", "-R"]:
            shutil.copytree(argv[-2], argv[-1], dirs_exist_ok=True)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[1:5] == ["-m", "pip", "install", "--no-deps"]:
            return subprocess.CompletedProcess(argv, 0, "", "")
        raise AssertionError(argv)

    monkeypatch.setattr(node, "_run_setup", setup)
    private, copy_method = node._clone_private_project_venv(
        cached, scratch, project,
    )

    assert copy_method == "full-copy-fallback"
    assert (private / "bin" / "python").is_file()
    assert calls[0][1:3] == ["-c", "-R"]
    assert calls[1][1:3] == ["-R", str(cached)]
    assert calls[2][2:5] == ["pip", "install", "--no-deps"]


def test_project_environment_skips_inactive_marked_pins_and_overrides(tmp_path):
    import goalflight_remote_ci_node as node

    project_file = tmp_path / "pyproject.toml"
    project_file.write_text(
        "[project]\n"
        "name = 'marker-fixture'\n"
        "version = '0.1.0'\n"
        "dependencies = [\n"
        "  \"marked==2.0; sys_platform == 'win32'\",\n"
        "  \"marked==1.0; sys_platform == 'darwin'\",\n"
        "  \"win-only; sys_platform == 'win32'\",\n"
        "  \"helper==1; extra == 'test'\",\n"
        "]\n"
        "[project.optional-dependencies]\n"
        "test = [\"helper==1; extra == 'test'\"]\n"
        "[tool.uv.sources]\n"
        "win-only = { git = 'https://example.invalid/win-only.git', rev = '9c327c2' }\n",
        encoding="utf-8",
    )

    pins, install_requirements = node._project_environment_details(
        project_file, ["test"], sys.executable,
        marker_environment={"sys_platform": "darwin"},
    )

    assert pins == {
        "marked": {"version": "1.0"},
        "helper": {"version": "1"},
    }
    assert install_requirements == ["marked==1.0", "helper==1"]


def test_workload_receipt_records_installed_pinned_packages(tmp_path):
    import goalflight_remote_ci_node as node

    run = tmp_path / "run"
    run.mkdir()
    pinned_packages = {
        "samplelib": {
            "expected": {"git_commit": "9c327c2"},
            "installed": {
                "version": "0.3.1",
                "git_commit": "9c327c2" + "0" * 33,
            },
            "matches": True,
        },
    }
    profile = {"private_venv_copy": "full-copy-fallback"}
    spec_path = run / "workload-spec.json"
    spec_path.write_text(json.dumps({
        "argv": [sys.executable, "-c", "pass"],
        "cwd": "",
        "env": {
            "HOME": str(tmp_path),
            "TMPDIR": str(tmp_path),
            "GOALFLIGHT_REMOTE_CI_PINNED_PACKAGES_JSON": json.dumps(pinned_packages),
            "GOALFLIGHT_REMOTE_CI_PROFILE_RECEIPT_JSON": json.dumps(profile),
        },
        "emit_receipt": True,
    }), encoding="utf-8")
    (run / "lease.json").write_text(json.dumps({"deadline_epoch": time.time() + 10}), encoding="utf-8")
    gate = run / "workload-go"
    gate.touch()

    result = subprocess.run(
        [sys.executable, "-c", node._WORKLOAD_WRAPPER, str(spec_path), str(gate)],
        capture_output=True, text=True, timeout=10,
    )

    assert result.returncode == 0, result.stderr
    receipt = next(
        json.loads(line) for line in result.stdout.splitlines()
        if 'goalflight.remote-ci.receipt.v1' in line
    )
    assert receipt["pinned_packages"] == pinned_packages
    assert receipt["profile"] == profile
    assert ci.parse_receipt(receipt).metadata["pinned_packages"] == pinned_packages
    assert ci.parse_receipt(receipt).metadata["profile"] == profile


# This detached-fork case exercises the host's real launchd behavior; earlier
# unmocked start-path regressions opt into the same leak guard individually.
@pytest.mark.usefixtures("no_leftover_remote_ci_job")
@pytest.mark.usefixtures("requires_live_launchd")
def test_fast_exit_keeps_its_status_and_kills_the_detached_child(node_env, tmp_path):
    _, _, _, node = node_env
    held = wait_state(node, enqueue(node), {"admitted"})
    pidfile = tmp_path / "fast-child.pid"
    node.call("start", **key(held), command={
        "argv": [sys.executable, "-c",
                 "import os, time\n"
                 f"path = {str(pidfile)!r}\n"
                 "pid = os.fork()\n"
                 "if pid == 0:\n"
                 "    os.setsid()\n"
                 "    os.chdir('/')\n"
                 "    fd = os.open(path, os.O_CREAT | os.O_WRONLY, 0o644)\n"
                 "    os.write(fd, str(os.getpid()).encode())\n"
                 "    os.close(fd)\n"
                 "    time.sleep(60)\n"
                 "    os._exit(0)\n"
                 "while True:\n"
                 "    try:\n"
                 "        if os.path.getsize(path) > 0:\n"
                 "            break\n"
                 "    except OSError:\n"
                 "        pass\n"
                 "    time.sleep(0.01)\n"
                 "os._exit(19)\n"],
        "env": _source_bundle_env(held),
        "timeout": 30,
    })
    child = _child_pid(pidfile)
    try:
        deadline = time.monotonic() + 8
        result = None
        while time.monotonic() < deadline:
            current = node.call("status", **key(held))
            result = current.get("result")
            if result:
                break
            time.sleep(0.05)
        assert result is not None
        assert result["status"] == "died"
        assert result["returncode"] == 19
        # A just-killed pid can still be a zombie. kill(pid, 0) succeeds
        # until it is reaped, so a single check flakes. Wait until it is gone.
        _wait_dead(child, node, held)
        _free_tokens(node)
        listed = subprocess.run(["launchctl", "list"], capture_output=True, text=True)
        assert held["lease_id"] not in listed.stdout
    finally:
        try:
            os.kill(child, signal.SIGKILL)
        except ProcessLookupError:
            pass


def test_unreadable_leader_liveness_does_not_start_cleanup(tmp_path, monkeypatch):
    """None from the leader check is not an exit. Cleanup must wait."""
    import builtins
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    monkeypatch.setattr(node, "sample", lambda *_args: {
        "hostname": "test-node", "load1": 0.0, "load_average": [0.0, 0.0, 0.0],
        "cpu_busy_fraction": 0.0, "p_cores": 100000, "token_pool_size": 1,
        "self_cap": 4, "tools": {"python": True, "node": True, "git": True},
    })
    phase = {"n": 0}

    def same(pid, started):
        del pid, started
        phase["n"] += 1
        if phase["n"] < 5:
            return None
        return False

    def clear(*args, **kwargs):
        del args, kwargs
        if phase["n"] < 5:
            raise AssertionError("cleanup started while leader liveness was unknown")
        return True

    monkeypatch.setattr(node, "_same_process", same)
    monkeypatch.setattr(node, "clear_tree", clear)
    def submit(run, *args, **kwargs):
        del args, kwargs
        (run / "command-started").touch()
        return 42, (1, 2), 100

    monkeypatch.setattr(node, "_submit_workload", submit)
    monkeypatch.setattr(node, "_remove_job", lambda label, **_kwargs: True)
    monkeypatch.setattr(node, "_coalition_members", lambda cid: [])
    monkeypatch.setattr(node, "cwd_intruders", lambda paths, **_kwargs: [])
    monkeypatch.setattr(node, "cwd_snapshot", lambda: [])
    # dispatch() forks this holder from pytest, so it inherits this test seam.
    monkeypatch.setattr(node, "admission_command_window_seconds", lambda _: 0.3)
    managed = tmp_path / "managed"
    owner = {"owner_host": "h", "owner_pid": 1, "owner_start_token": "st",
             "owner_identity": "t"}
    record = node.dispatch({
        "operation": "enqueue", "managed_root": str(managed), "box": "b",
        "p_cores": 100000, "token_pool_size": 1, "poll_seconds": 0.01,
        "controller_poll_seconds": 0.01,
        "python_interpreter": sys.executable,
        "request_id": "leader-unknown", "arm": "candidate", "owner": owner,
    })
    holder = None
    key = {
        "operation": "status", "managed_root": str(managed), "box": "b",
        "p_cores": 100000, "token_pool_size": 1,
        "controller_poll_seconds": 0.01,
        "run_dir": record["run_directory"], "lease_token": record["lease_token"],
    }
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            current = node.dispatch(key)
            if current.get("state") == "admitted":
                break
            time.sleep(0.02)
        else:
            raise AssertionError("holder was not admitted")
        node.dispatch({
            **key,
            "operation": "start",
            "command": {"argv": ["/bin/sleep", "30"], "env": {}, "timeout": 30},
        })
        deadline = time.monotonic() + 5
        body = None
        while time.monotonic() < deadline:
            lease_path = Path(record["run_directory"]) / "lease.json"
            try:
                lease = json.loads(lease_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                lease = {}
            remote = lease.get("remote_run") or {}
            if remote.get("pid"):
                holder = int(remote["pid"])
            result_path = Path(record["run_directory"]) / "result.json"
            if result_path.exists():
                body = json.loads(result_path.read_text(encoding="utf-8"))
                break
            time.sleep(0.02)
        assert body is not None
        assert "leader liveness was unknown" not in str(body.get("error"))
    finally:
        if holder:
            try:
                os.kill(holder, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                os.waitpid(holder, 0)
            except ChildProcessError:
                pass


def test_enqueue_without_controller_poll_seconds_is_rejected(tmp_path, monkeypatch):
    import builtins
    import goalflight_remote_ci_node as node

    monkeypatch.setattr(
        builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY",
        str(tmp_path / "auth.json"), raising=False)
    with pytest.raises(ValueError, match="controller_poll_seconds must be a positive finite number"):
        node.dispatch({
            "operation": "enqueue", "managed_root": str(tmp_path / "managed"), "box": "b",
            "p_cores": 1, "token_pool_size": 1, "poll_seconds": 0.01,
            "request_id": "missing-poll", "arm": "candidate",
            "owner": {"owner_host": "h", "owner_pid": 1,
                      "owner_start_token": "st", "owner_identity": "t"},
        })


def test_whole_suite_rejects_shell_wrappers(tmp_path):
    raw = _raw_config(tmp_path)
    raw['runner']['command_overrides'] = {
        'suite': {'whole_suite': True, 'wall_timeout_seconds': 60},
    }
    config = DaemonConfig.from_mapping(raw, path=tmp_path / 'config.json')
    override = config.runner.command_overrides['suite']
    for command in (('sh', '-c', 'pytest'), ('env', 'pytest')):
        with pytest.raises(ci.RemoteCIError, match='direct pytest invocation'):
            ci._command_with_override(
                command, override, cwd_relative='', profile_enabled=False,
                pytest_workers_cap=None,
            )
        with pytest.raises(ci.RemoteCIError, match='direct pytest invocation'):
            validate_request({
                'schema': ci.REQUEST_SCHEMA, 'request_id': 'wrapped-suite',
                'project_id': config.repo, 'kind': 'gate', 'command': list(command),
                'command_id': 'suite', 'repo_root': str(tmp_path),
                'cwd_relative': '', 'caller_env': {}, 'receipt_metadata': {},
            }, config)


def test_sibling_link_typo_fails_loudly(tmp_path):
    raw = _raw_config(tmp_path)
    raw['boxes']['box-a']['seat_sibling_link'] = {'Sample-App': '/opt/Sample-App'}
    with pytest.raises(ci.ConfigError, match='use seat_sibling_links'):
        DaemonConfig.from_mapping(raw, path=tmp_path / 'config.json')


def test_resident_whole_suite_uses_configured_artifact_cap(tmp_path):
    config = _config(tmp_path)
    config = replace(config, runner=replace(
        config.runner, env={ci.RESULT_ARTIFACT_LIMIT_ENV: '1024'},
        command_overrides={'suite': ci.CommandOverride({}, (), True, (), 60, True)},
    ))
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    command = runner._resident_command_spec(replace(
        spec(), command=(sys.executable, '-m', 'pytest'), command_id='suite',
    ), runner.nodes['box-a'])
    assert command['env'][ci.RESULT_ARTIFACT_LIMIT_ENV] == '1024'


def test_exclusive_whole_suite_queue_budget_exceeds_short_admission(tmp_path):
    config = _config(tmp_path)
    config = replace(
        config, admission=replace(config.admission, max_wait_seconds=0.01),
        runner=replace(config.runner, command_overrides={
            'suite': ci.CommandOverride({}, (), True, (), 12600, True),
        }),
    )
    wait = ci._command_queue_wait_seconds(config, 'suite')
    assert wait >= 12600
    assert wait >= ci._remote_result_budget_base_seconds(config, 'suite')
    assert ci._command_queue_wait_seconds(config, 'ordinary') == config.runner.timeout_seconds


def test_resident_whole_suite_propagates_queue_bound_through_placement_and_submit(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config = replace(
        config, admission_mode='box',
        admission=replace(config.admission, max_wait_seconds=0.01),
        runner=replace(config.runner, command_overrides={
            'suite': ci.CommandOverride({}, (), True, (), 12600, True),
        }),
    )
    runner = RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    deadlines = []
    submitted = []
    before = time.monotonic()

    def choose_box(**kwargs):
        deadlines.append(kwargs['deadline'])
        return 'box-a'

    class Node:
        box = config.boxes['box-a']

        def call(self, operation, **kwargs):
            if operation == 'bundle-basis':
                return {}
            if operation == 'list':
                return []
            assert operation == 'submit'
            submitted.append(kwargs)
            raise ci.RemoteSubmitRejectedError('fixture refused submission')

    runner.nodes['box-a'] = Node()
    monkeypatch.setattr(runner, 'choose_box', choose_box)
    original_admit = runner._admit_new_work

    def admit(*args, **kwargs):
        deadlines.append(kwargs['deadline'])
        return original_admit(*args, **kwargs)

    monkeypatch.setattr(runner, '_admit_new_work', admit)
    outcome = runner.run_arm(replace(
        pool_spec('resident-suite-queue'), command_id='suite',
        command=(sys.executable, '-m', 'pytest'),
    ))
    assert outcome.status == 'setup-failed'
    assert len(deadlines) >= 2
    assert all(deadline - before >= 12600 for deadline in deadlines)
    assert submitted[0]['queue_wait_seconds'] >= 12600
    assert submitted[0]['exclusive_per_box'] is True


@pytest.mark.parametrize('command_id', [None, [], {}])
def test_unvalidated_queue_wait_leaves_malformed_command_ids_for_validation(tmp_path, command_id):
    config = _config(tmp_path)
    assert ci._request_admission_wait_seconds({
        'command': ['python3', '-m', 'pytest'], 'command_id': command_id,
    }, config) == config.runner.timeout_seconds


@pytest.mark.parametrize("failure", [ci.HealthProbeUnknown, ci.NoCapacityAvailable])
def test_pinned_box_waits_for_placement_to_recover(tmp_path, monkeypatch, failure):
    config = _config(tmp_path)
    now = [0.0]
    attempts = []
    sleeps = []

    def sleeper(delay):
        sleeps.append(delay)
        now[0] += delay

    runner = RemoteRunner(config, executor=lambda *_a, **_k: None, sleeper=sleeper)
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: now[0]))

    def run_arm(arm_spec, *, admission_deadline):
        attempts.append((arm_spec.box, admission_deadline))
        if len(attempts) == 1:
            raise failure("admission lock is busy")
        return ci.ArmOutcome(arm_spec.arm, "green", 0, None)

    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "pinned-placement", "box": "box-a"},
        runner, spec("pinned-placement"), deadline=1.0, pinned_at_entry=True,
    )

    assert outcome.status == "green"
    assert attempts == [("box-a", 1.0), ("box-a", 1.0)]
    assert sleeps and 0 < now[0] < 1.0


def test_single_remote_host_retries_after_busy_box(tmp_path, monkeypatch):
    config = _config(tmp_path)
    now = [0.0]
    attempts = []
    sleeps = []

    def sleeper(delay):
        sleeps.append(delay)
        now[0] += delay

    runner = RemoteRunner(config, executor=lambda *_a, **_k: None, sleeper=sleeper)
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: now[0]))

    def choose_box(*, excluding, deadline, box_set):
        assert tuple(excluding) == ()
        assert tuple(box_set) == ("box-a",)
        return "box-a"

    def run_arm(arm_spec, *, admission_deadline):
        attempts.append((arm_spec.box, admission_deadline))
        if len(attempts) == 1:
            raise ci.NoCapacityAvailable("box busy")
        return ci.ArmOutcome(arm_spec.arm, "green", 0, None)

    monkeypatch.setattr(runner, "choose_box", choose_box)
    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "single-remote-host", "box_set": ["box-a"]},
        runner, spec("single-remote-host"), deadline=1.0,
    )

    assert outcome.status == "green"
    assert attempts == [("box-a", 1.0), ("box-a", 1.0)]
    assert sleeps and 0 < now[0] < 1.0


def test_single_remote_host_retries_after_probe_failure(tmp_path, monkeypatch):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_a, **_k: None)
    now = [0.0]
    probes = []
    executions = []

    def sleeper(delay):
        now[0] += delay

    def choose_box(*, excluding, deadline, box_set):
        assert tuple(excluding) == ()
        assert tuple(box_set) == ("box-a",)
        assert deadline == 1.0
        probes.append("box-a")
        if len(probes) == 1:
            raise ci.NoHealthyBox(
                "no healthy Studio; box-a: probe-error (connection refused)"
            )
        return "box-a"

    runner.sleeper = sleeper
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(runner, "choose_box", choose_box)

    def run_arm(arm_spec, *, admission_deadline):
        executions.append(arm_spec.box)
        assert admission_deadline == 1.0
        return ArmOutcome(arm_spec.arm, "green", 0, None)

    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "single-remote-host-probe-retry", "box_set": ["box-a"]},
        runner, spec("single-remote-host-probe-retry"), deadline=1.0,
    )

    assert outcome.status == "green"
    assert probes == ["box-a", "box-a"]
    assert executions == ["box-a"]
    assert 0 < now[0] < 1.0


def test_single_remote_host_probe_failure_times_out_with_box_and_error(
    tmp_path, monkeypatch,
):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_a, **_k: None)
    now = [0.0]
    probes = []

    def sleeper(delay):
        now[0] += delay

    def choose_box(*, excluding, deadline, box_set):
        assert tuple(excluding) == ()
        assert tuple(box_set) == ("box-a",)
        assert deadline == 0.05
        probes.append("box-a")
        raise ci.NoHealthyBox(
            "no healthy Studio; box-a: probe-error (connection refused)"
        )

    runner.sleeper = sleeper
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(runner, "choose_box", choose_box)

    with pytest.raises(ci.NoCapacityAvailable) as raised:
        ci._run_arm_with_placement_retries(
            {"request_id": "single-remote-host-probe-timeout", "box_set": ["box-a"]},
            runner, spec("single-remote-host-probe-timeout"), deadline=0.05,
        )

    assert len(probes) > 1
    assert now[0] == 0.05
    assert "box-a" in str(raised.value)
    assert "probe-error (connection refused)" in str(raised.value)


def test_single_remote_host_retries_setup_failed_outcome(tmp_path, monkeypatch):
    config = _config(tmp_path)
    now = [0.0]
    attempts = []
    runner = RemoteRunner(
        config, executor=lambda *_a, **_k: None,
        sleeper=lambda delay: now.__setitem__(0, now[0] + delay),
    )
    monkeypatch.setattr(ci, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(runner, "choose_box", lambda **_kwargs: "box-a")

    def run_arm(arm_spec, *, admission_deadline):
        attempts.append(arm_spec.box)
        if len(attempts) == 1:
            return ci.ArmOutcome(
                arm_spec.arm, "setup-failed", 2, None,
                error="remote setup deadline expired",
            )
        return ci.ArmOutcome(arm_spec.arm, "green", 0, None)

    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "single-remote-host-outcome", "box_set": ["box-a"]},
        runner, spec("single-remote-host-outcome"), deadline=1.0,
    )

    assert outcome.status == "green"
    assert attempts == ["box-a", "box-a"]
    assert 0 < now[0] < 1.0


def test_recorded_base_recheck_does_not_retry_setup_failure(tmp_path, monkeypatch):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_a, **_k: None)
    attempts = []

    def run_arm(arm_spec, *, admission_deadline):
        attempts.append(arm_spec.box)
        return ci.ArmOutcome(
            arm_spec.arm, "setup-failed", 2, None,
            error="remote setup deadline expired",
        )

    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "recorded-base-recheck", "box": "box-a"},
        runner, spec("recorded-base-recheck"), deadline=time.monotonic() + 1,
        pinned_at_entry=True, fixed_pair_box=True,
    )

    assert outcome.status == "setup-failed"
    assert attempts == ["box-a"]


def test_pinned_at_entry_without_single_box_set_does_not_retry_setup_failure(
    tmp_path, monkeypatch,
):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_a, **_k: None)
    attempts = []

    def run_arm(arm_spec, *, admission_deadline):
        attempts.append(arm_spec.box)
        return ci.ArmOutcome(
            arm_spec.arm, "setup-failed", 2, None,
            error="remote setup deadline expired",
        )

    monkeypatch.setattr(runner, "run_arm", run_arm)
    outcome = ci._run_arm_with_placement_retries(
        {"request_id": "pinned-at-entry", "box": "box-a"},
        runner, spec("pinned-at-entry"), deadline=time.monotonic() + 1,
        pinned_at_entry=True,
    )

    assert outcome.status == "setup-failed"
    assert attempts == ["box-a"]


def test_exhausted_single_box_pin_names_the_excluded_box(tmp_path):
    runner = RemoteRunner(_config(tmp_path), executor=lambda *_a, **_k: None)

    with pytest.raises(
        ci.NoCapacityAvailable,
        match=r"box-a: excluded after a previous placement attempt",
    ) as raised:
        runner.choose_box(
            box_set=("box-a",), excluding=("box-a",),
            deadline=time.monotonic() + 1,
        )

    assert "no boxes to probe" not in str(raised.value)
