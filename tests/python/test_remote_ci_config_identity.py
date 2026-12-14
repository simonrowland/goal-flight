"""Regression tests for remote-CI daemon config identity and admission."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import hashlib
import json
import os
import signal
import sys
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

import goalflight_remote_ci as ci
import goalflight_remote_ci_node as ci_node
from goalflight_remote_ci import GateDaemon, load_config, parse_receipt


def _raw_config(tmp_path: Path) -> dict:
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
                "token_pool_size": 2,
                "remote_exec": ["scripted-remote", "{host}", "{script}"],
                "env": {},
                "managed_run_directory": str(tmp_path / "fake-node"),
            }
        },
        "admission": {"queue_wait_seconds": 0.01},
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


def _config(tmp_path: Path) -> ci.DaemonConfig:
    path = tmp_path / "remote-ci.json"
    path.write_text(json.dumps(_raw_config(tmp_path)), encoding="utf-8")
    managed_path = ci._managed_path
    try:
        ci._managed_path = lambda value, label: (
            Path(value) if label.endswith("managed_run_directory")
            and Path(value).is_absolute() else managed_path(value, label)
        )
        return load_config(path)
    finally:
        ci._managed_path = managed_path


def _queue_request(config: ci.DaemonConfig, request_id: str) -> Path:
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.write_text("{}", encoding="utf-8")
    return request_path


def _assert_identity_was_loaded(config: ci.DaemonConfig) -> ci.ConfigIdentity:
    identity = getattr(config, "config_identity", None)
    assert identity is not None
    return identity


def test_receipt_carries_loaded_config_identity_and_exposes_divergence(tmp_path: Path):
    config = _config(tmp_path)
    identity = _assert_identity_was_loaded(config)
    loaded_bytes = config.path.read_bytes()

    assert identity.sha256 == hashlib.sha256(loaded_bytes).hexdigest()
    assert identity.mtime_ns == config.path.stat().st_mtime_ns
    assert identity.size_bytes == len(loaded_bytes)
    receipt = parse_receipt({
        "hostname": "measured-node",
        **ci._daemon_config_receipt_metadata(config),
    })
    assert receipt.metadata["daemon_config_sha256"] == identity.sha256
    assert receipt.metadata["daemon_config_mtime_ns"] == identity.mtime_ns
    assert receipt.metadata["daemon_config_size_bytes"] == identity.size_bytes

    changed_config = _raw_config(tmp_path)
    changed_config["daemon"]["poll_seconds"] = 0.02
    changed_bytes = json.dumps(changed_config).encode("utf-8")
    original_stat = config.path.stat()
    assert len(changed_bytes) == identity.size_bytes
    config.path.write_bytes(changed_bytes)
    os.utime(config.path, ns=(original_stat.st_atime_ns, identity.mtime_ns))
    current_identity = ci._read_config_identity(config.path)
    assert receipt.metadata["daemon_config_sha256"] != current_identity.sha256
    assert receipt.metadata["daemon_config_mtime_ns"] == current_identity.mtime_ns
    assert receipt.metadata["daemon_config_size_bytes"] == current_identity.size_bytes


def test_environment_can_select_a_project_file_from_the_checkout(tmp_path: Path):
    raw = _raw_config(tmp_path)
    raw["environment"] = {
        "project_file": "pyproject.toml",
        "extras": ["dev"],
    }
    raw["runner"]["command"] = ["python3", "-m", "pytest"]
    raw["runner"]["test_command"] = ["python3", "-m", "pytest"]
    path = tmp_path / "remote-ci.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    managed_path = ci._managed_path
    try:
        ci._managed_path = lambda value, label: (
            Path(value) if label.endswith("managed_run_directory")
            and Path(value).is_absolute() else managed_path(value, label)
        )
        config = load_config(path)
    finally:
        ci._managed_path = managed_path

    assert config.environment == {
        "project_file": "pyproject.toml",
        "extras": ["dev"],
    }
    assert config.profile_enabled is True


def _assert_receipt_identity(receipt: ci.RemoteReceipt, identity: ci.ConfigIdentity) -> None:
    assert receipt.metadata["daemon_config_sha256"] == identity.sha256
    assert receipt.metadata["daemon_config_mtime_ns"] == identity.mtime_ns
    assert receipt.metadata["daemon_config_size_bytes"] == identity.size_bytes


def _runner_spec(request_id: str) -> ci.ArmSpec:
    return ci.ArmSpec(
        arm="candidate",
        sha="b" * 40,
        tip_sha="a" * 40,
        candidate_sha="b" * 40,
        test_files=("tests/test_one.py",),
        selection=("tests/test_one.py", "-q"),
        request_id=request_id,
        box="box-a",
        overlay=False,
    )


def test_runner_watch_result_carries_config_identity(tmp_path: Path):
    config = _config(tmp_path)
    identity = _assert_identity_was_loaded(config)
    runner = ci.RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    receipt_text = json.dumps({
        "hostname": "measured-node",
        "status": "pass",
        "returncode": 0,
        "passed": 1,
    })
    stream = {"tail": {"text": receipt_text, "truncated": False, "omitted_bytes": 0}}
    empty_stream = {"tail": {"text": "", "truncated": False, "omitted_bytes": 0}}
    record = {
        "sample": {"hostname": "measured-node"},
        "result": {
            "status": "finished",
            "returncode": 0,
            "exit_known": True,
            "command_started": True,
            "streams": {"stdout": stream, "stderr": empty_stream},
        },
    }

    class Node:
        box = config.boxes["box-a"]
        pinned_host = None

        def with_pinned_host(self, host):
            assert host == "192.0.2.10"
            self.pinned_host = host
            return self
        pinned_host = None

        def call(self, operation, **_kwargs):
            assert operation == "status"
            return record

    outcome = runner._watch(
        _runner_spec("runner-watch-receipt"),
        Node(),
        {"run_dir": "/runs/watch", "lease_token": "watch-token"},
        {},
    )

    assert outcome.receipt is not None
    assert outcome.status == "green"
    _assert_receipt_identity(outcome.receipt, identity)


def test_resident_runner_result_carries_config_identity(tmp_path: Path):
    config = _config(tmp_path)
    identity = _assert_identity_was_loaded(config)
    runner = ci.RemoteRunner(config, executor=lambda *_args, **_kwargs: None)
    receipt_body = json.dumps({
        "hostname": "measured-node",
        "status": "pass",
        "returncode": 0,
        "passed": 1,
    }).encode("utf-8")
    run = tmp_path / "resident-run"
    run.mkdir()
    (run / "stdout").write_bytes(receipt_body)
    (run / "stderr").write_bytes(b"")
    streams = {
        name: ci_node.stream_receipt(run / name, ci_node.DEFAULT_RESULT_TAIL_BYTES)
        for name in ("stdout", "stderr")
    }

    class Node:
        box = config.boxes["box-a"]

        def call(self, operation, **kwargs):
            assert operation == "fetch"
            return ci_node.fetch_stream(run, kwargs)

    outcome = runner._resident_terminal_outcome(
        _runner_spec("resident-runner-receipt"),
        Node(),
        {"run_dir": "/runs/resident", "lease_token": "resident-token"},
        {
            "sample": {"hostname": "measured-node"},
            "result": {
                "status": "finished",
                "returncode": 0,
                "exit_known": True,
                "command_started": True,
                "streams": streams,
            },
        },
    )

    assert outcome is not None
    assert outcome.receipt is not None
    assert outcome.status == "green"
    _assert_receipt_identity(outcome.receipt, identity)


def test_config_snapshot_rejects_path_replaced_during_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config_path = tmp_path / "remote-ci.json"
    replacement_path = tmp_path / "replacement.json"
    config_path.write_bytes(b"original config")
    replacement_path.write_bytes(b"replacement config")
    real_fstat = os.fstat
    calls = 0

    def replace_path_after_read(file_descriptor: int):
        nonlocal calls
        result = real_fstat(file_descriptor)
        calls += 1
        if calls == 2:
            os.replace(replacement_path, config_path)
        return result

    monkeypatch.setattr(ci.os, "fstat", replace_path_after_read)

    with pytest.raises(ci.ConfigError, match="changed while it was being read"):
        ci._read_config_snapshot(config_path)


def test_changed_config_waits_for_daemon_restart_before_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config = _config(tmp_path)
    _assert_identity_was_loaded(config)
    request_path = _queue_request(config, "changed-config")
    daemon = GateDaemon(config, runner=SimpleNamespace(reap=lambda: None))
    monkeypatch.setattr(
        daemon, "_process_request",
        lambda _path: pytest.fail("stale configuration admitted new work"),
    )
    changed_config = _raw_config(tmp_path)
    changed_config["rsync_source"] = True
    changed_config["daemon"]["poll_seconds"] = 0.02
    config.path.write_text(json.dumps(changed_config), encoding="utf-8")

    result = daemon.poll_once()

    assert result is None
    assert request_path.exists()
    assert not (config.result_dir / "changed-config.json").exists()

    processed = {
        "schema": ci.RESULT_SCHEMA,
        "request_id": "changed-config",
        "status": "GREEN",
    }
    monkeypatch.setattr(daemon, "_process_request", lambda _path: processed)
    daemon.config = replace(config, config_identity=ci._read_config_identity(config.path))

    assert daemon.poll_once() is processed
    assert not request_path.exists()


def test_rsync_toggle_is_acknowledged_while_an_old_request_is_running(tmp_path, monkeypatch):
    config = _config(tmp_path)
    old_started = Event()
    finish_old = Event()
    new_started = Event()
    modes = {}
    receipt = parse_receipt({"hostname": "measured-node", "status": "pass", "passed": 1})

    def run_arm(_request, runner, spec, **_kwargs):
        modes[spec.request_id] = runner._rsync_enabled(spec)
        if spec.request_id == "old":
            old_started.set()
            assert finish_old.wait(10)
            assert runner._rsync_enabled(spec) is False
        else:
            new_started.set()
        return ci.ArmOutcome(spec.arm, "green", 0, receipt)

    monkeypatch.setattr(ci, "_run_arm_with_placement_retries", run_arm)
    daemon = GateDaemon(config)
    monkeypatch.setattr(
        daemon, "_snapshot_command_request",
        lambda request: ({**request, "tip_sha": "a" * 40, "candidate_sha": "a" * 40}, {}),
    )

    def submit(request_id):
        source = tmp_path / f"{request_id}.json"
        source.write_text(json.dumps({
            "schema": ci.REQUEST_SCHEMA,
            "request_id": request_id,
            "project_id": config.repo,
            "kind": "gate",
            "command_id": "full-gate",
            "command": ["./tests/run.sh"],
            "repo_root": str(tmp_path),
            "caller_env": {},
        }), encoding="utf-8")
        return ci.submit_request(source, config)

    old_path = submit("old")
    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(daemon.run)
        try:
            assert old_started.wait(5)
            ci._atomic_write_json(config.path, {**_raw_config(tmp_path), "rsync_source": True})
            assert ci._wait_for_daemon_config_identity(
                config, timeout_seconds=5, on_mismatch=lambda *_args: None,
            )
            assert old_path.exists()
            assert not ci._drain_flag_path(config).exists()
            submit("new")
            assert new_started.wait(5)
            assert old_path.exists()
        finally:
            finish_old.set()
            config.state_dir.mkdir(parents=True, exist_ok=True)
            (config.state_dir / "drain.request").write_text(str(os.getpid()), encoding="utf-8")
            worker.result(timeout=10)

    assert modes == {"old": False, "new": True}
    assert json.loads((config.result_dir / "old.json").read_text())["status"] == "GREEN"


@pytest.mark.parametrize("restart_during_wait", [True, False])
def test_client_config_identity_wait_is_bounded_and_reports_diff_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restart_during_wait: bool,
):
    config = _config(tmp_path)
    original_identity = _assert_identity_was_loaded(config)
    changed = _raw_config(tmp_path)
    changed["daemon"]["poll_seconds"] = 0.02
    config.path.write_text(json.dumps(changed), encoding="utf-8")
    file_identity = ci._read_config_identity(config.path)
    daemon_state = {"identity": original_identity.__dict__}
    monkeypatch.setattr(
        ci, "_daemon_record",
        lambda _config: {"config_identity": daemon_state["identity"]},
    )
    now = [0.0]
    monkeypatch.setattr(ci.time, "monotonic", lambda: now[0])
    delays = []
    hold_dir = ci._drain_hold_dir(config)
    held_during_wait = []

    def sleep(delay: float) -> None:
        markers = list(hold_dir.glob(".hold-*"))
        assert len(markers) == 1
        marker = json.loads(markers[0].read_text(encoding="utf-8"))
        assert marker["pid"] == os.getpid()
        assert marker["start_token"]
        held_during_wait.append(marker)
        delays.append(delay)
        now[0] += delay
        if restart_during_wait:
            daemon_state["identity"] = file_identity.__dict__

    reported = []
    aligned = ci._wait_for_daemon_config_identity(
        config, timeout_seconds=0.15, sleeper=sleep,
        on_mismatch=lambda file_value, daemon_value:
            reported.append((file_value.__dict__, daemon_value)),
    )

    assert aligned is restart_during_wait
    assert reported == [(file_identity.__dict__, original_identity.__dict__)]
    assert held_during_wait
    assert not list(hold_dir.glob(".hold-*"))
    if restart_during_wait:
        assert len(delays) == 1
    else:
        assert now[0] >= 0.15
        assert len(delays) > 1


def test_client_config_identity_wait_removes_hold_when_interrupted_by_signal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config = _config(tmp_path)
    original_identity = _assert_identity_was_loaded(config)
    changed = _raw_config(tmp_path)
    changed["daemon"]["poll_seconds"] = 0.02
    config.path.write_text(json.dumps(changed), encoding="utf-8")
    monkeypatch.setattr(
        ci, "_daemon_record",
        lambda _config: {"config_identity": original_identity.__dict__},
    )
    hold_dir = ci._drain_hold_dir(config)
    previous = signal.getsignal(signal.SIGTERM)

    def interrupt(_delay: float) -> None:
        assert len(list(hold_dir.glob(".hold-*"))) == 1
        signal.raise_signal(signal.SIGTERM)

    with pytest.raises(SystemExit) as raised:
        ci._wait_for_daemon_config_identity(
            config, timeout_seconds=5, sleeper=interrupt,
            on_mismatch=lambda *_args: None,
        )

    assert raised.value.code == 128 + signal.SIGTERM
    assert signal.getsignal(signal.SIGTERM) is previous
    assert not list(hold_dir.glob(".hold-*"))


def test_client_config_identity_wait_removes_hold_when_check_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config = _config(tmp_path)
    hold_dir = ci._drain_hold_dir(config)

    def fail(_config):
        assert len(list(hold_dir.glob(".hold-*"))) == 1
        raise ci.ConfigError("config identity unavailable")

    monkeypatch.setattr(ci, "_daemon_config_identity_mismatch", fail)
    with pytest.raises(ci.ConfigError, match="config identity unavailable"):
        ci._wait_for_daemon_config_identity(
            config, timeout_seconds=5, sleeper=lambda _delay: None,
            on_mismatch=lambda *_args: None,
        )

    assert not list(hold_dir.glob(".hold-*"))


def test_unchanged_config_does_not_refuse_new_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config = _config(tmp_path)
    _assert_identity_was_loaded(config)
    _queue_request(config, "unchanged-config")
    daemon = GateDaemon(config, runner=SimpleNamespace(reap=lambda: None))
    processed = {
        "schema": ci.RESULT_SCHEMA,
        "request_id": "unchanged-config",
        "status": "GREEN",
    }
    monkeypatch.setattr(daemon, "_process_request", lambda _path: processed)

    assert daemon.poll_once() is processed


def test_already_admitted_request_finishes_under_its_loaded_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    config = _config(tmp_path)
    original_identity = _assert_identity_was_loaded(config)
    config.queue_dir.mkdir(parents=True, exist_ok=True)
    request_id = "already-admitted"
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.write_text(json.dumps({
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "full-gate",
        "command": ["./tests/run.sh"],
        "repo_root": str(tmp_path),
        "caller_env": {},
        "_resident": {"arms": {"candidate": {"phase": "accepted"}}},
    }), encoding="utf-8")
    runner = SimpleNamespace(config=config, reap=lambda: None)
    daemon = GateDaemon(config, runner=runner)

    def complete_under_loaded_config(_request, active_runner):
        assert active_runner.config.config_identity == original_identity
        return {"schema": ci.RESULT_SCHEMA, "request_id": request_id, "status": "GREEN"}

    monkeypatch.setattr(ci, "run_remote_command", complete_under_loaded_config)
    changed_config = _raw_config(tmp_path)
    changed_config["daemon"]["poll_seconds"] = 0.02
    config.path.write_text(json.dumps(changed_config), encoding="utf-8")

    result = daemon.poll_once()

    assert result["status"] == "GREEN"
    assert request_path.exists()


@pytest.mark.parametrize("failure", ["partial", "invalid-root", "unreadable", "atomic-replace"])
def test_invalid_config_read_keeps_last_good_source_for_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
):
    config = _config(tmp_path)
    good_config = {**_raw_config(tmp_path), "rsync_source": True}
    ci._atomic_write_json(config.path, good_config)
    identity = ci._read_config_identity(config.path)
    config = replace(config, rsync_source=True, config_identity=identity)
    request_path = _queue_request(config, f"invalid-config-{failure}")
    daemon = GateDaemon(config, runner=SimpleNamespace(reap=lambda: None))
    processed_sources = []
    processed = {
        "schema": ci.RESULT_SCHEMA,
        "request_id": request_path.stem,
        "status": "GREEN",
    }

    def process(_path):
        processed_sources.append(daemon._source_config[1])
        return processed

    monkeypatch.setattr(daemon, "_process_request", process)
    if failure == "partial":
        config.path.write_text("{", encoding="utf-8")
    elif failure == "invalid-root":
        config.path.write_text("[]", encoding="utf-8")
    elif failure == "unreadable":
        config.path.unlink()
        config.path.mkdir()
    else:
        replacement_path = tmp_path / "partial-replacement.json"
        replacement_path.write_text("{", encoding="utf-8")
        real_fstat = os.fstat
        calls = 0

        def replace_after_read(file_descriptor: int):
            nonlocal calls
            result = real_fstat(file_descriptor)
            calls += 1
            if calls == 2:
                os.replace(replacement_path, config.path)
            return result

        monkeypatch.setattr(ci.os, "fstat", replace_after_read)

    result = daemon.poll_once()

    assert result is processed
    assert processed_sources == [True]
    assert daemon._source_config == (identity, True)


def test_non_boolean_rsync_source_warns_until_a_valid_boolean_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
):
    config = _config(tmp_path)
    good_config = {**_raw_config(tmp_path), "rsync_source": True}
    ci._atomic_write_json(config.path, good_config)
    config = replace(
        config, rsync_source=True,
        config_identity=ci._read_config_identity(config.path),
    )
    daemon = GateDaemon(config, runner=SimpleNamespace(reap=lambda: None))
    processed_sources = []

    def process(request_path: Path):
        processed_sources.append(daemon._source_config[1])
        return {
            "schema": ci.RESULT_SCHEMA,
            "request_id": request_path.stem,
            "status": "GREEN",
        }

    monkeypatch.setattr(daemon, "_process_request", process)
    ci._atomic_write_json(
        config.path, {**_raw_config(tmp_path), "rsync_source": "enabled"},
    )
    _queue_request(config, "non-boolean-source-one")
    _queue_request(config, "non-boolean-source-two")
    caplog.set_level("WARNING", logger=ci.__name__)

    assert daemon.poll_once()["status"] == "GREEN"
    assert daemon.poll_once()["status"] == "GREEN"

    assert processed_sources == [True, True]
    assert daemon._source_config[1] is True
    assert caplog.text.count("ignoring non-boolean rsync_source") == 1

    ci._atomic_write_json(
        config.path, {**_raw_config(tmp_path), "rsync_source": True},
    )
    _queue_request(config, "restored-boolean-source")

    assert daemon.poll_once()["status"] == "GREEN"
    assert processed_sources[-1] is True
    assert daemon._warned_invalid_rsync_source is False

    ci._atomic_write_json(
        config.path, {**_raw_config(tmp_path), "rsync_source": "enabled"},
    )
    _queue_request(config, "non-boolean-source-after-correction")

    assert daemon.poll_once()["status"] == "GREEN"
    assert processed_sources == [True, True, True, True]
    assert caplog.text.count("ignoring non-boolean rsync_source") == 2


@pytest.mark.parametrize("phase", ["preparing", "accepted"])
def test_rsync_transport_survives_daemon_restart_for_persisted_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str,
):
    config = _config(tmp_path)
    request_id = f"restart-source-{phase}"
    request_path = config.queue_dir / f"{request_id}.json"
    request_path.parent.mkdir(parents=True, exist_ok=True)
    request = {
        "schema": ci.REQUEST_SCHEMA,
        "request_id": request_id,
        "project_id": config.repo,
        "kind": "gate",
        "command_id": "full-gate",
        "command": ["./tests/run.sh"],
        "repo_root": str(tmp_path),
        "caller_env": {},
        "box": "box-a",
        "_rsync_source": False,
        "_resident": {"arms": {"candidate": {"phase": phase, "box": "box-a"}}},
    }
    persisted = ci._daemon_request_for_disk(request)
    assert persisted["_rsync_source"] is False
    request_path.write_text(json.dumps(persisted), encoding="utf-8")

    changed_config = {**_raw_config(tmp_path), "rsync_source": True}
    ci._atomic_write_json(config.path, changed_config)
    restarted_config = replace(
        config, rsync_source=True,
        config_identity=ci._read_config_identity(config.path),
    )
    daemon = GateDaemon(
        restarted_config, runner=SimpleNamespace(config=restarted_config),
    )
    monkeypatch.setattr(ci, "validate_request", lambda payload, _config: dict(payload))
    observed_sources = []

    def run_remote_command(queued, _runner):
        observed_sources.append(queued["_rsync_source"])
        return {"schema": ci.RESULT_SCHEMA, "status": "GREEN"}

    monkeypatch.setattr(ci, "run_remote_command", run_remote_command)

    result = daemon._process_request(request_path)

    assert result["status"] == "GREEN"
    assert observed_sources == [False]
    assert daemon._queued_requests[request_id].rsync_source is False


def test_daemon_config_drift_expires_with_request_budget(tmp_path, monkeypatch):
    config = _config(tmp_path)
    config = replace(config, runner=replace(config.runner, timeout_seconds=0.25))
    request_path = _queue_request(config, "config-budget")
    daemon = GateDaemon(config, runner=SimpleNamespace(reap=lambda: None))
    changed = _raw_config(tmp_path)
    changed["daemon"]["poll_seconds"] = 0.02
    config.path.write_text(json.dumps(changed), encoding="utf-8")
    clock = [0.0]
    monkeypatch.setattr(ci.time, "monotonic", lambda: clock[0])
    assert daemon.poll_once() is None
    clock[0] = 0.25
    result = daemon.poll_once()
    assert result["status"] == "ERROR"
    assert "timed out waiting for daemon config reload" in result["error"]
    assert not request_path.exists()
