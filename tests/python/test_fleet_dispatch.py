#!/usr/bin/env python3
"""Tests for fleet dispatch MVP (Track A goals 11a–11f)."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("fleet dispatch fixtures use POSIX /tmp paths")

import io
import base64
import datetime as dt
import json
import os
import re
import sys
import tempfile
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_fleet as fleet
import goalflight_fleet_billing as billing
import goalflight_fleet_dispatch as fleet_dispatch
import goalflight_fleet_launch_detached as fleet_launch
import goalflight_fleet_preflight as fleet_preflight
import goalflight_fleet_status as status
import goalflight_ledger as ledger
import goalflight_agent_limits as agent_limits
import goalflight_journal as journal

FIXTURES = ROOT / "tests" / "fixtures" / "fleet_mirrors"
BASE_SHA = "0000000000000000000000000000000201234567"


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def green_runner(_argv: list[str]) -> tuple[int, str, str]:
    return 0, '{"models":[{"id":"gpt-5"}]}\n', ""


def _extract_wrapped_flag(argv: list[str], flag: str, default: str) -> str:
    joined = " ".join(argv)
    match = re.search(rf"{re.escape(flag)}\s+'?([^'\s]+)'?", joined)
    if match:
        return match.group(1)
    for idx, part in enumerate(argv):
        if part == flag and idx + 1 < len(argv):
            return argv[idx + 1]
    return default


def launch_receipt_for_argv(argv: list[str]) -> str:
    dispatch_id = _extract_wrapped_flag(argv, "--dispatch-id", "acp-test")
    node_id = _extract_wrapped_flag(argv, "--node-id", "localhost")
    status_json = _extract_wrapped_flag(
        argv,
        "--status-json",
        f"/tmp/goal-flight-dispatch-test/dispatches/{dispatch_id}/status.json",
    )
    base_sha = _extract_wrapped_flag(argv, "--base-sha", BASE_SHA)
    return json.dumps(
        {
            "schema": "goalflight.fleet.launch_receipt.v1",
            "dispatch_id": dispatch_id,
            "node_id": node_id,
            "remote_pid": 4242,
            "remote_lstart": "Thu Jun 11 12:00:00 2026",
            "remote_identity": {
                "pid": 4242,
                "lstart": "Thu Jun 11 12:00:00 2026",
                "comm": "python3",
            },
            "remote_status_path": status_json,
            "remote_state_dir": "/tmp/goal-flight-dispatch-test",
            "launcher_log_path": f"/tmp/goal-flight-dispatch-test/dispatches/{dispatch_id}/dispatcher.log",
            "started_at": "2026-06-11T12:00:00+00:00",
            "worktree_base_sha": base_sha,
            "worktree_path": "/tmp/goal-flight-dispatch-test/worktrees/wt-1",
        },
        sort_keys=True,
    )


def preflight_payload_for_argv(argv: list[str], **overrides: object) -> str:
    expected_hostname = _extract_wrapped_flag(argv, "--expected-hostname", "fixture-host")
    agent = _extract_wrapped_flag(argv, "--agent", "codex-acp")
    measurements = {
        "hostname": expected_hostname,
        "measured_at": "2026-08-22T12:00:00+00:00",
        "cores": 24,
        "load_1m": 2.0,
        "load_per_core": 2.0 / 24.0,
        "total_ram_mb": 131072.0,
        "memory_pressure_available_percent": 75.0,
        "pressure_available_mb": 98304.0,
        "swap_used_mb": 0.0,
        "gpu_lock_path": fleet_preflight.DEFAULT_GPU_LOCK_PATH,
        "gpu_lock_state": "available",
    }
    measurements.update(overrides)
    return json.dumps(
        fleet_preflight.evaluate_measurements(
            measurements,
            agent=agent,
            expected_hostname=expected_hostname,
        ),
        sort_keys=True,
    )


def receipt_runner(argv: list[str]) -> tuple[int, str, str]:
    if "goalflight_fleet_preflight.py" in " ".join(argv):
        return 0, preflight_payload_for_argv(argv), ""
    if "goalflight_fleet_launch_detached.py" in " ".join(argv):
        return 0, launch_receipt_for_argv(argv), ""
    return 0, "{}", ""


def _fixture_fleet(fleet_dir: Path) -> None:
    fleet.bootstrap(fleet_dir)
    fleet_doc = fleet.read_json(fleet_dir / "fleet.json")
    fleet_doc["nodes"] = {
        "localhost": {
            "node_id": "localhost",
            "status": "active",
            "ssh": {"alias": "localhost", "hostname": "localhost"},
            "repo_root": str(ROOT),
            "state_dir": "/tmp/goal-flight-dispatch-test",
            "expected_hostname": "fixture-host",
            "answering_hostname": "fixture-host",
            "gpu_lock_path": fleet_preflight.DEFAULT_GPU_LOCK_PATH,
            "billing_accounts": [],
            "added_at": "2026-05-24T12:00:00+00:00",
        }
    }
    fleet._atomic_write_json(fleet_dir / "fleet.json", fleet_doc)
    billing.link_account_to_node(
        fleet_dir,
        "openai/default",
        "localhost",
        runner=green_runner,
    )


class Args:
    def __init__(self, **kwargs) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)


@contextmanager
def live_ssh_env(value: str | None):
    old_live_ssh = os.environ.get("GOALFLIGHT_LIVE_SSH")
    if value is None:
        os.environ.pop("GOALFLIGHT_LIVE_SSH", None)
    else:
        os.environ["GOALFLIGHT_LIVE_SSH"] = value
    try:
        yield
    finally:
        if old_live_ssh is None:
            os.environ.pop("GOALFLIGHT_LIVE_SSH", None)
        else:
            os.environ["GOALFLIGHT_LIVE_SSH"] = old_live_ssh


def test_explicit_dry_run_preview() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-dispatch-explicit",
            base_sha=BASE_SHA,
            attempt_id="queued-attempt-token",
        )
        payload = preview.to_dict()
        assert_true("node", payload["node"] == "localhost")
        assert_true("agent", payload["agent"] == "codex-acp")
        assert_true("billing", payload["billing_account"] == "openai/default")
        assert_true("seat selected remotely", payload["worktree_path"] is None)
        assert_true("remote cmds", len(payload["remote_commands"]) >= 2)
        classes = [c["command_class"] for c in payload["remote_commands"]]
        assert_true("cleanup refs", "git_prune_claude_refs" in classes)
        assert_true("git fetch", "git_fetch" in classes)
        assert_true("verify commit", "git_verify_commit" in classes)
        assert_true("no task-named worktree add", "git_worktree_add" not in classes)
        assert_true(
            "cleanup before fetch",
            classes.index("git_prune_claude_refs") < classes.index("git_fetch"),
        )
        assert_true("fetch before verify", classes.index("git_fetch") < classes.index("git_verify_commit"))
        verify = next(c for c in payload["remote_commands"] if c["command_class"] == "git_verify_commit")
        assert_true("verify exact base", f"{BASE_SHA}^{{commit}}" in verify["argv"])
        launch = next(c for c in payload["remote_commands"] if c["command_class"] == "launch_detached")
        assert_true("launch has no preselected cwd", "--cwd" not in launch["argv"])
        assert_true("launch base sha", launch["argv"][launch["argv"].index("--base-sha") + 1] == BASE_SHA)
        attempt_status_path = fleet_dispatch.remote_status_path_for_dispatch(
            "/tmp/goal-flight-dispatch-test",
            "acp-dispatch-explicit",
            attempt_id="queued-attempt-token",
        )
        assert_true(
            "launch status json is attempt scoped",
            attempt_status_path in launch["argv"],
        )
        assert_true(
            "launch billing account",
            launch["argv"][launch["argv"].index("--account") + 1]
            == "openai/default",
        )


def test_fleet_cursor_without_model_refuses_before_fleet_bootstrap() -> None:
    old_overrides = agent_limits.LOCAL_OVERRIDES
    old_load_error = agent_limits.LOCAL_OVERRIDES_LOAD_ERROR
    agent_limits.LOCAL_OVERRIDES = {
        "agent_model_allow": {
            "cursor": ["grok-*", "cursor-grok-*", "kimi-k3-*"],
        }
    }
    agent_limits.LOCAL_OVERRIDES_LOAD_ERROR = None
    try:
        with tempfile.TemporaryDirectory(prefix="fleet-cursor-policy-") as raw:
            fleet_dir = Path(raw) / "fleet"
            try:
                fleet_dispatch.preview_dispatch(
                    fleet_dir,
                    node_id="localhost",
                    agent="cursor",
                    billing_account="cursor/default",
                    prompt="cursor prompt",
                    base_sha=BASE_SHA,
                    thin_mode=True,
                )
            except fleet_dispatch.DispatchError as exc:
                assert_true("missing cursor model refused", "model <missing>" in str(exc))
            else:
                raise AssertionError("cursor fleet launch accepted no model")
            assert_true("policy runs before fleet bootstrap", not fleet_dir.exists())
    finally:
        agent_limits.LOCAL_OVERRIDES = old_overrides
        agent_limits.LOCAL_OVERRIDES_LOAD_ERROR = old_load_error


def test_red_auth_blocks_exec() -> None:
    with live_ssh_env("1"):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            billing.write_probe_artifact(
                fleet_dir,
                "localhost",
                {
                    "account_key": "openai/default",
                    "status": "red",
                    "provider": "openai",
                    # Fresh: the gate trusts a recent RED and blocks. A STALE red instead
                    # triggers a live re-probe (covered by test_fleet_billing_auth's
                    # stale-red/stale-green poison-pairs), which is non-deterministic here.
                    "probed_at": fleet.iso(),
                },
            )
            args = Args(
                fleet_dir=fleet_dir,
                node="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                base_sha=BASE_SHA,
                exec=True,
                thin_defaults=False,
                stub_remote=True,
                stub_terminal=False,
            )
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                code = fleet_dispatch.cmd_dispatch(args)
            assert_true("blocked", code == 1)


def test_exec_without_live_ssh_env_refuses_before_runner() -> None:
    captured: list[list[str]] = []

    def capture_runner(argv: list[str]) -> tuple[int, str, str]:
        captured.append(list(argv))
        return 0, "{}", ""

    with live_ssh_env(None):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            args = Args(
                fleet_dir=fleet_dir,
                node="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                base_sha=BASE_SHA,
                exec=True,
                thin_defaults=False,
                stub_remote=False,
                stub_runner=capture_runner,
                stub_terminal=True,
            )
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                code = fleet_dispatch.cmd_dispatch(args)
            message = stderr.getvalue()
            assert_true("usage refusal", code == 2)
            assert_true("runner not called", captured == [])
            assert_true("env named", "GOALFLIGHT_LIVE_SSH=1" in message)
            assert_true("hermetic safety", "hermetic suites must never live-SSH" in message)


def test_goal_exec_reports_tool_smoke_before_live_ssh_refusal() -> None:
    captured: list[list[str]] = []

    def capture_runner(argv: list[str]) -> tuple[int, str, str]:
        captured.append(list(argv))
        return 0, "{}", ""

    with live_ssh_env(None):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            args = Args(
                fleet_dir=fleet_dir,
                node="localhost",
                agent="grok-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                base_sha=BASE_SHA,
                exec=True,
                thin_defaults=False,
                stub_remote=False,
                stub_runner=capture_runner,
                stub_terminal=True,
                dispatch_mode="goal",
                tool_smoke="auto",
                tool_smoke_sandbox="read-only",
            )
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                code = fleet_dispatch.cmd_dispatch(args)
            payload = json.loads(stderr.getvalue())
            assert_true("tool smoke gate", code == 1)
            assert_true("tool smoke code", payload.get("code") == "tool_smoke")
            assert_true("diagnosis surfaced", "missing/stale tool-smoke canary" in payload.get("error", ""))
            assert_true("runner not called", captured == [])


def test_exec_with_live_ssh_env_uses_runner() -> None:
    captured: list[list[str]] = []

    def capture_runner(argv: list[str]) -> tuple[int, str, str]:
        captured.append(list(argv))
        return receipt_runner(argv)

    with live_ssh_env("1"):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            args = Args(
                fleet_dir=fleet_dir,
                node="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                dispatch_id="acp-live-opt-in",
                base_sha=BASE_SHA,
                exec=True,
                thin_defaults=False,
                stub_remote=False,
                stub_runner=capture_runner,
                stub_terminal=True,
            )
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                code = fleet_dispatch.cmd_dispatch(args)
            assert_true("exec ok", code == 0)
            assert_true("runner called", len(captured) >= 1)


def test_preview_ignores_live_ssh_env() -> None:
    with live_ssh_env(None):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            args = Args(
                fleet_dir=fleet_dir,
                node="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                base_sha=BASE_SHA,
                exec=False,
                thin_defaults=False,
                stub_remote=False,
            )
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                code = fleet_dispatch.cmd_dispatch(args)
            payload = json.loads(stdout.getvalue())
            assert_true("preview ok", code == 0)
            assert_true("dry run", payload["dry_run"] is True)


def test_remote_status_path_is_scoped_to_queue_attempt() -> None:
    dispatch_id = "queued-remote-attempt"
    ordinary = fleet_dispatch.remote_status_path_for_dispatch(
        "/home/dev/.goal-flight", dispatch_id
    )
    attempt = fleet_dispatch.remote_status_path_for_dispatch(
        "/home/dev/.goal-flight", dispatch_id, attempt_id="queue-token-late"
    )
    assert_true("ordinary path preserved", ordinary.endswith(f"/{dispatch_id}/status.json"))
    assert_true("attempt path differs", attempt != ordinary)
    assert_true("attempt path is under dispatch", f"/{dispatch_id}/attempts/" in attempt)
    assert_true("attempt path ends at status", attempt.endswith("/status.json"))


def test_attempt_scoped_launch_uses_attempt_scoped_tail() -> None:
    dispatch_id = "queued-remote-tail"
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td) / "state"
        status_json = Path(
            fleet_dispatch.remote_status_path_for_dispatch(
                str(state_dir), dispatch_id, attempt_id="queue-token-late"
            )
        )
        args = Args(
            repo_root=str(ROOT),
            state_dir=str(state_dir),
            dispatch_id=dispatch_id,
            node_id="localhost",
            agent="codex-acp",
            prompt_b64=base64.b64encode(b"attempt scoped launch").decode("ascii"),
            cwd=str(ROOT),
            status_json=str(status_json),
            read_only=False,
            recover_unconfirmed=False,
            base_sha=BASE_SHA,
        )
        captured: list[list[str]] = []

        class FakeProcess:
            pid = 4242
            returncode = None

            def poll(self):
                return None

        old_popen = fleet_launch.subprocess.Popen
        old_identity = fleet_launch._process_identity
        fleet_launch.subprocess.Popen = lambda argv, **_kwargs: (
            captured.append(list(argv)) or FakeProcess()
        )
        fleet_launch._process_identity = lambda pid: {
            "pid": pid,
            "lstart": "Thu Jun 11 12:00:00 2026",
            "comm": "python3",
        }
        try:
            with redirect_stdout(io.StringIO()):
                code = fleet_launch._launch(args)
        finally:
            fleet_launch.subprocess.Popen = old_popen
            fleet_launch._process_identity = old_identity

        assert_true("launch succeeds", code == 0)
        child_argv = captured[0]
        tail_index = child_argv.index("--tail")
        assert_true(
            "tail follows attempt status directory",
            child_argv[tail_index + 1] == str(status_json.with_name("worker.tail")),
        )


def test_preflight_passthrough_refuse_and_override_cli_flow() -> None:
    def run_case(*, dispatch_id: str, available_mb: float, override: bool) -> tuple[int, str, dict, list[str]]:
        launched: list[str] = []

        def runner(argv: list[str]) -> tuple[int, str, str]:
            joined = " ".join(argv)
            if "goalflight_fleet_preflight.py" in joined:
                return 0, preflight_payload_for_argv(
                    argv,
                    pressure_available_mb=available_mb,
                    memory_pressure_available_percent=available_mb / 131072.0 * 100.0,
                ), ""
            if "goalflight_fleet_launch_detached.py" in joined:
                launched.append("launch")
            return receipt_runner(argv)

        args = Args(
            fleet_dir=fleet_dir,
            node="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
            exec=True,
            thin_defaults=False,
            stub_remote=False,
            stub_runner=runner,
            stub_terminal=True,
            dispatch_mode="one-shot",
            tool_smoke="auto",
            tool_smoke_sandbox="read-only",
            preflight_timeout_s=2.0,
            override_preflight=override,
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = fleet_dispatch.cmd_dispatch(args)
        payload = json.loads(stdout.getvalue()) if stdout.getvalue().strip() else {}
        return code, stderr.getvalue(), payload, launched

    with live_ssh_env("1"):
        with tempfile.TemporaryDirectory() as td:
            fleet_dir = Path(td) / "fleet"
            _fixture_fleet(fleet_dir)
            baseline = fleet_preflight.evaluate_measurements(
                {
                    "hostname": "fixture-host",
                    "load_per_core": 0.1,
                    "pressure_available_mb": 99999.0,
                    "swap_used_mb": 0.0,
                    "gpu_lock_state": "available",
                },
                agent="codex-acp",
                expected_hostname="fixture-host",
            )
            thresholds = baseline["thresholds"]
            hard_required = float(thresholds["hard_required_available_mb"])

            allow_code, allow_err, allow_payload, allow_launch = run_case(
                dispatch_id="preflight-passthrough-cli",
                available_mb=hard_required + 0.01,
                override=False,
            )
            assert_true("structured middle proceeds", allow_code == 0 and allow_launch == ["launch"])
            assert_true("no prose warning", allow_err == "")
            allow_preflight = allow_payload.get("preflight", {})
            assert_true("allow recorded", allow_preflight.get("decision") == "allow")
            assert_true("core denominator visible", allow_preflight["measurements"]["load"]["cores"] == 24)
            assert_true("load per core visible", "per_core" in allow_preflight["measurements"]["load"])
            assert_true("measurement age visible", allow_preflight["measurements"]["age_s"] >= 0.0)

            refuse_code, refuse_err, _refuse_payload, refuse_launch = run_case(
                dispatch_id="preflight-refuse-cli",
                available_mb=hard_required,
                override=False,
            )
            assert_true("hard refuses", refuse_code == 1 and refuse_launch == [])
            assert_true("refuse visible", "remote preflight REFUSE" in refuse_err)
            refuse_payload = json.loads(refuse_err)
            assert_true("refuse structured", refuse_payload["preflight"]["measurements"]["load"]["cores"] == 24)

            override_code, override_err, override_payload, override_launch = run_case(
                dispatch_id="preflight-override-cli",
                available_mb=hard_required,
                override=True,
            )
            assert_true("override proceeds", override_code == 0 and override_launch == ["launch"])
            assert_true("override visible", "remote preflight OVERRIDE" in override_err)
            assert_true("override measurement", f"pressure_available={hard_required:.2f}MB" in override_err)
            assert_true("override recorded", override_payload.get("preflight", {}).get("decision") == "override")
            override_meta = json.loads(
                (fleet_dir / "register" / "dispatches" / "preflight-override-cli" / "meta.json").read_text()
            )
            assert_true("override meta", override_meta.get("preflight", {}).get("decision") == "override")
            override_ledger = json.loads(Path(override_payload["ledger"]["path"]).read_text())
            assert_true(
                "override ledger",
                override_ledger.get("remote_preflight", {}).get("hostname") == "fixture-host",
            )


def test_thin_defaults_shows_billing_banner() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent=None,
            billing_account=None,
            prompt="chunk.md",
            thin_mode=True,
            base_sha=BASE_SHA,
        )
        assert_true("banner", preview.billing_banner is not None)
        assert_true("billing visible", preview.billing_account)


def test_lock_chain_rollback_before_remote_capacity() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-lock-rollback",
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.acquire_lock_chain(
                fleet_dir,
                preview,
                runner=lambda _a: (1, "", "fail"),
                stop_after="remote_capacity",
            )
            assert_true("should raise", False)
        except fleet_dispatch.DispatchError:
            pass
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("account lock released", lock is None or lock.get("state") == "released")


def test_remote_failure_surfaces_ssh_details() -> None:
    def fail_fetch(argv: list[str]) -> tuple[int, str, str]:
        joined = " ".join(argv)
        if "goalflight_cleanup_dispatch_refs.py" in joined:
            return 0, '{"deleted":[]}', ""
        return 255, "", "real stderr"

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-remote-failure",
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.acquire_lock_chain(
                fleet_dir,
                preview,
                runner=fail_fetch,
            )
            assert_true("should raise", False)
        except fleet_dispatch.DispatchError as exc:
            message = str(exc)
            assert_true("command class", "remote git_fetch failed" in message)
            assert_true("exit code", "exit 255" in message)
            assert_true("stderr", "real stderr" in message)
            assert_true("ssh argv", "ssh argv:" in message)
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("pre-launch account lock released", lock is None or lock.get("state") == "released")


def test_cleanup_refs_failure_stops_before_fetch() -> None:
    secret = "cleanup failure prompt secret"
    prompt_b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
    invoked: list[str] = []

    def fail_cleanup(argv: list[str]) -> tuple[int, str, str]:
        joined = " ".join(argv)
        if "goalflight_fleet_preflight.py" in joined:
            return 0, preflight_payload_for_argv(argv), ""
        if "goalflight_cleanup_dispatch_refs.py" in joined:
            invoked.append("git_prune_claude_refs")
            return 17, f"stdout leaked {secret}", f"stderr leaked {prompt_b64}"
        if " fetch " in f" {joined} ":
            invoked.append("git_fetch")
        return 0, "{}", ""

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt=secret,
            dispatch_id="acp-cleanup-failure",
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=fail_cleanup)
            assert_true("should raise", False)
        except fleet_dispatch.DispatchError as exc:
            message = str(exc)
            assert_true("failure class", "remote git_prune_claude_refs failed" in message)
            assert_true("exit code", "exit 17" in message)
            assert_true("cleanup ran", invoked == ["git_prune_claude_refs"])
            assert_true("fetch not invoked", "git_fetch" not in invoked)
            assert_true("stdout secret redacted", secret not in message)
            assert_true("stderr prompt b64 redacted", prompt_b64 not in message)
            assert_true("failure marker", "<redacted>" in message)


def test_pending_row_written_before_remote_mutation() -> None:
    dispatch_id = "acp-pending-before-ssh"

    def crash_before_remote(argv: list[str]) -> tuple[int, str, str]:
        if "goalflight_fleet_preflight.py" in " ".join(argv):
            return 0, preflight_payload_for_argv(argv), ""
        meta = json.loads((fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json").read_text())
        assert_true("pending row visible", meta.get("row_state") == "launch_pending")
        raise SystemExit(99)

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=crash_before_remote)
            assert_true("should exit", False)
        except SystemExit:
            pass
        meta = json.loads((fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json").read_text())
        assert_true("pending row remains", meta.get("row_state") == "launch_pending")
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("lock active", lock is not None and lock.get("state") == "active")
        assert_true("meta account key", meta.get("account_key") == "openai/default")
        assert_true("meta fencing token", meta.get("account_lock_fencing_token") == lock.get("fencing_token"))
        aggregate = fleet.read_json(fleet_dir / "register" / "aggregate.json")
        assert_true("aggregate intent visible", dispatch_id in aggregate.get("active_dispatches", []))


def test_base_sha_absent_fails_pre_launch_and_rolls_back() -> None:
    invoked: list[str] = []

    def missing_base(argv: list[str]) -> tuple[int, str, str]:
        joined = " ".join(argv)
        if "goalflight_fleet_preflight.py" in joined:
            return 0, preflight_payload_for_argv(argv), ""
        if "goalflight_cleanup_dispatch_refs.py" in joined:
            invoked.append("git_prune_claude_refs")
            return 0, '{"deleted":[]}', ""
        if " fetch " in f" {joined} ":
            invoked.append("git_fetch")
            return 0, "", ""
        if " rev-parse " in f" {joined} ":
            invoked.append("git_verify_commit")
            return 128, "", "base commit absent"
        if "goalflight_fleet_launch_detached.py" in joined:
            invoked.append("launch_detached")
        return 0, "{}", ""

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-missing-base",
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=missing_base)
            assert_true("should raise", False)
        except fleet_dispatch.DispatchError as exc:
            assert_true("verify failure surfaced", "remote git_verify_commit failed" in str(exc))
        assert_true("launch not issued", invoked == ["git_prune_claude_refs", "git_fetch", "git_verify_commit"])
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("account lock released", lock is None or lock.get("state") == "released")


def test_dispatch_omitted_base_sha_teaches() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        args = Args(
            fleet_dir=fleet_dir,
            node="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            exec=False,
            thin_defaults=False,
            stub_remote=False,
        )
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            code = fleet_dispatch.cmd_dispatch(args)
        message = stderr.getvalue()
        assert_true("usage refusal", code == 2)
        assert_true("base sha named", "--base-sha <40-hex commit>" in message)


def test_redact_argv_masks_prompt_values_everywhere() -> None:
    secret = "sensitive prompt with spaces"
    prompt_b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
    cases = [
        ["cmd", "--prompt", secret],
        ["cmd", f"--prompt={secret}"],
        ["cmd", "--prompt-b64", prompt_b64],
        ["cmd", f"--prompt-b64={prompt_b64}"],
        ["ssh", "host", "--", "/bin/zsh", "-c", f"exec runner --prompt '{secret}' --json"],
        ["ssh", "host", "--", "/bin/zsh", "-c", f"exec runner --prompt-b64 {prompt_b64} --json"],
        ["ssh", "host", "--", "/bin/zsh", "-c", f"exec runner --prompt-b64={prompt_b64} --json"],
    ]
    for argv in cases:
        redacted = " ".join(fleet_dispatch._redact_argv(argv))
        assert_true("secret redacted", secret not in redacted)
        assert_true("prompt b64 redacted", prompt_b64 not in redacted)
        assert_true("redaction marker", "<redacted>" in redacted)

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt=secret,
            dispatch_id="acp-redact-preview",
            base_sha=BASE_SHA,
        )
        preview_payload = preview.to_dict()
        assert_true("preview prompt marker", preview_payload["prompt"] == "<redacted>")
        serialized = json.dumps(preview_payload)
        assert_true("preview prompt redacted", secret not in serialized)
        assert_true("preview prompt b64 redacted", prompt_b64 not in serialized)
        assert_true("preview marker", "<redacted>" in serialized)

        def fail_launch(argv: list[str]) -> tuple[int, str, str]:
            joined = " ".join(argv)
            if "goalflight_fleet_launch_detached.py" in joined:
                return 9, f"stdout echoed {secret}", f"stderr echoed --prompt-b64 {prompt_b64}"
            return 0, "{}", ""

        chain = fleet_dispatch.acquire_lock_chain(fleet_dir, preview, runner=fail_launch)
        message = chain.launch_unconfirmed_error or ""
        assert_true("unconfirmed", chain.launch_unconfirmed is True)
        assert_true("failure class", "remote launch_detached failed" in message)
        assert_true("failure prompt redacted", secret not in message)
        assert_true("failure prompt b64 redacted", prompt_b64 not in message)
        assert_true("failure marker", "<redacted>" in message)
        fleet_dispatch.release_lock_chain(
            fleet_dir,
            preview,
            acquired=chain.acquired,
            fencing_token=chain.fencing_token,
        )

        live_preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt=secret,
            dispatch_id="acp-redact-live",
            base_sha=BASE_SHA,
        )

        def echo_launch(argv: list[str]) -> tuple[int, str, str]:
            joined = " ".join(argv)
            if "goalflight_fleet_launch_detached.py" in joined:
                return 0, launch_receipt_for_argv(argv), f"stderr echoed --prompt-b64 {prompt_b64}"
            return 0, "{}", ""

        chain = fleet_dispatch.acquire_lock_chain(fleet_dir, live_preview, runner=echo_launch)
        try:
            live_result = json.dumps({"remote_log": chain.remote_log})
            assert_true("live stdout/stderr prompt redacted", secret not in live_result)
            assert_true("live stdout/stderr prompt b64 redacted", prompt_b64 not in live_result)
            assert_true("live stdout/stderr marker", "<redacted>" in live_result)
        finally:
            fleet_dispatch.release_lock_chain(
                fleet_dir,
                live_preview,
                acquired=chain.acquired,
                fencing_token=chain.fencing_token,
            )


def test_launch_receipt_allows_async_worktree_path() -> None:
    payload = {
        "dispatch_id": "fleet-async-worktree",
        "node_id": "localhost",
        "remote_pid": 12345,
        "remote_status_path": "/Users/dev/.goal-flight/dispatches/fleet-async-worktree/status.json",
        "worktree_base_sha": BASE_SHA,
        "worktree_path": None,
    }
    receipt = fleet_dispatch._parse_launch_receipt(
        json.dumps(payload),
        dispatch_id="fleet-async-worktree",
        node_id="localhost",
        base_sha=BASE_SHA,
    )
    assert_true("async worktree not known at spawn", receipt["worktree_path"] is None)


def test_quarantine_blocks_dispatch() -> None:
    dispatch_id = "acp-quarantine-block"
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_dir = fleet_dir / "register" / "dispatches" / dispatch_id
        dispatch_dir.mkdir(parents=True, exist_ok=True)
        (dispatch_dir / "status.json").write_text((FIXTURES / "valid_ok.json").read_text())
        fleet._atomic_write_json(
            dispatch_dir / "meta.json",
            {
                "dispatch_id": dispatch_id,
                "node_id": "localhost",
                "lease_active": True,
                "pid_hint": "alive",
                "ssh_reachable": True,
                "last_mirror_seq": 99,
            },
        )
        try:
            fleet_dispatch.assert_dispatch_gates(
                fleet_dir,
                node_id="localhost",
                billing_account="openai/default",
            )
        except fleet_dispatch.DispatchGateError as exc:
            assert_true("quarantine code", exc.code == "quarantine")
            return
        assert_true("expected gate error", False)


def test_stub_e2e_terminal_clears_locks() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-e2e-stub",
            base_sha=BASE_SHA,
        )
        result = fleet_dispatch.execute_dispatch(
            fleet_dir,
            preview,
            runner=receipt_runner,
            stub_terminal=True,
        )
        assert_true("ok", result["ok"] is True)
        assert_true("launch receipt", result.get("launch_receipt", {}).get("remote_pid") == 4242)
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("lock cleared", lock is None or lock.get("state") == "released")


def test_stub_terminal_projects_journal_time() -> None:
    keys = (
        "GOALFLIGHT_STATE_DIR",
        "GOALFLIGHT_JOURNAL_DIR",
        "GOALFLIGHT_MESSAGES_DIR",
        "GOALFLIGHT_TASK_STORE",
        "GOALFLIGHT_WAKE_LEDGER",
        "GOALFLIGHT_PIDFILE_DIR",
    )
    old_env = {key: os.environ.get(key) for key in keys}
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        try:
            for key in keys:
                os.environ[key] = str(tmp / key.lower())
            fleet_dir = tmp / "fleet"
            _fixture_fleet(fleet_dir)
            dispatch_id = "acp-stub-journal-time"
            preview = fleet_dispatch.preview_dispatch(
                fleet_dir,
                node_id="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                dispatch_id=dispatch_id,
                base_sha=BASE_SHA,
            )
            first = ledger.commit_terminal_authority(
                {"dispatch_id": dispatch_id, "project_root": str(Path.cwd())},
                state="complete",
                reason=None,
                terminal_state="complete",
                worker_still_alive=False,
            )
            assert_true("journal terminal committed", first.committed and first.value is not None)
            terminal_at = first.value.terminal_at
            original_utc_now = ledger.utc_now
            ledger.utc_now = lambda: "2099-01-01T00:00:00+00:00"
            try:
                result = fleet_dispatch.execute_dispatch(
                    fleet_dir,
                    preview,
                    runner=receipt_runner,
                    stub_terminal=True,
                )
            finally:
                ledger.utc_now = original_utc_now
            record = json.loads(Path(result["ledger"]["path"]).read_text())
            assert_true("journal time projected", record.get("ended_at") == terminal_at)
            assert_true("wall clock not invented", record.get("ended_at") != "2099-01-01T00:00:00+00:00")
            assert_true("terminal event projected", record.get("terminal_event_uuid") == first.value.event_uuid)
        finally:
            for key, value in old_env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def test_stub_terminal_routes_to_active_controller_owner() -> None:
    keys = (
        "GOALFLIGHT_STATE_DIR",
        "GOALFLIGHT_JOURNAL_DIR",
        "GOALFLIGHT_MESSAGES_DIR",
        "GOALFLIGHT_TASK_STORE",
        "GOALFLIGHT_WAKE_LEDGER",
        "GOALFLIGHT_PIDFILE_DIR",
        "GOALFLIGHT_CAPACITY_CONF",
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
    )
    old_env = {key: os.environ.get(key) for key in keys}
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        try:
            for key in keys[:6]:
                os.environ[key] = str(tmp / key.lower())
            os.environ["GOALFLIGHT_CAPACITY_CONF"] = "/dev/null"
            authority = journal.open_or_create_journal(ROOT)
            owners = {}
            for label in ("controller-a", "controller-b"):
                claim = authority.claim_or_renew_lease(
                    label, principal={"principal_id": label}
                )
                assert_true(f"{label} lease", claim.committed and claim.value is not None)
                owners[label] = claim.value
            owner = owners["controller-a"]
            assert owner is not None
            os.environ["GOALFLIGHT_CONTROLLER_LABEL"] = "controller-a"
            os.environ["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owner.nonce

            fleet_dir = tmp / "fleet"
            _fixture_fleet(fleet_dir)
            preview = fleet_dispatch.preview_dispatch(
                fleet_dir,
                node_id="localhost",
                agent="codex-acp",
                billing_account="openai/default",
                prompt="chunk.md",
                dispatch_id="fleet-terminal-owner-route",
                base_sha=BASE_SHA,
            )
            result = fleet_dispatch.execute_dispatch(
                fleet_dir, preview, runner=receipt_runner, stub_terminal=True
            )
            assert_true("fleet terminal committed", result["ok"] is True)
            authority.project_terminal_outbox(
                messages_dir=Path(os.environ["GOALFLIGHT_MESSAGES_DIR"])
            )
            recipients = authority.read_all(
                """SELECT recipient_label FROM delivery_events
                   WHERE stream_id = ? AND withdrawn_at IS NULL""",
                (preview.dispatch_id,),
            )
            assert_true(
                "fleet terminal reaches only its owner",
                [str(row["recipient_label"]) for row in recipients] == ["controller-a"],
            )
        finally:
            for key, value in old_env.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def test_launch_unconfirmed_keeps_account_lock() -> None:
    def fail_launch(argv: list[str]) -> tuple[int, str, str]:
        joined = " ".join(argv)
        if "goalflight_fleet_preflight.py" in joined:
            return 0, preflight_payload_for_argv(argv), ""
        if "goalflight_fleet_launch_detached.py" in joined:
            return 1, "", "ssh connection reset after launch command was issued"
        return 0, "{}", ""

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-launch-unconfirmed",
            base_sha=BASE_SHA,
        )
        result = fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=fail_launch)
        assert_true("result ok", result["ok"] is True)
        assert_true("unconfirmed", result.get("launch_unconfirmed") is True)
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("lock remains active", lock is not None and lock.get("state") == "active")
        meta = json.loads(
            (fleet_dir / "register" / "dispatches" / "acp-launch-unconfirmed" / "meta.json").read_text()
        )
        assert_true("meta unconfirmed", meta.get("launch_unconfirmed") is True)
        record = json.loads(Path(result["ledger"]["path"]).read_text())
        assert_true("ledger state", record.get("state") == "launch_unconfirmed")


def test_preview_passes_recovery_flag_only_with_unconfirmed_meta() -> None:
    dispatch_id = "acp-recovery-flag"
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        plain = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
        )
        plain_launch = next(c for c in plain.remote_commands if c["command_class"] == "launch_detached")
        assert_true("plain no recover", "--recover-unconfirmed" not in plain_launch["argv"])

        dispatch_dir = fleet_dir / "register" / "dispatches" / dispatch_id
        dispatch_dir.mkdir(parents=True, exist_ok=True)
        fleet._atomic_write_json(
            dispatch_dir / "meta.json",
            {
                "dispatch_id": dispatch_id,
                "node_id": "localhost",
                "launch_unconfirmed": True,
            },
        )
        recovery = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
        )
        recovery_launch = next(c for c in recovery.remote_commands if c["command_class"] == "launch_detached")
        assert_true("recover flag", "--recover-unconfirmed" in recovery_launch["argv"])


def test_launch_unconfirmed_retry_reuses_same_account_lock() -> None:
    dispatch_id = "acp-launch-retry"

    def fail_first(argv: list[str]) -> tuple[int, str, str]:
        joined = " ".join(argv)
        if "goalflight_fleet_preflight.py" in joined:
            return 0, preflight_payload_for_argv(argv), ""
        if "goalflight_fleet_launch_detached.py" in joined:
            return 255, "", "ssh connection lost after remote launch may have started"
        return 0, "{}", ""

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        first = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
        )
        first_result = fleet_dispatch.execute_dispatch(fleet_dir, first, runner=fail_first)
        assert_true("first unconfirmed", first_result.get("launch_unconfirmed") is True)
        first_lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("first lock active", first_lock is not None and first_lock.get("state") == "active")

        second = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id=dispatch_id,
            base_sha=BASE_SHA,
        )
        launch = next(c for c in second.remote_commands if c["command_class"] == "launch_detached")
        assert_true("recovery flag", "--recover-unconfirmed" in launch["argv"])
        second_result = fleet_dispatch.execute_dispatch(fleet_dir, second, runner=receipt_runner)
        assert_true("second ok", second_result["ok"] is True)
        assert_true("receipt", second_result.get("launch_receipt", {}).get("remote_pid") == 4242)
        second_lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true(
            "same lock token",
            second_lock is not None and second_lock.get("fencing_token") == first_lock.get("fencing_token"),
        )


def test_launch_helper_sanitizes_worker_env() -> None:
    env = fleet_launch._sanitized_env(
        {
            "PATH": "/bin",
            "GOALFLIGHT_STATE_DIR": "/tmp/state",
            "SSH_AUTH_SOCK": "/tmp/ssh.sock",
            "CUSTOM_AGENT_SOCK": "/tmp/agent.sock",
            "UNRELATED_SECRET": "drop",
        }
    )
    assert_true("path kept", env.get("PATH") == "/bin")
    assert_true("goalflight kept", env.get("GOALFLIGHT_STATE_DIR") == "/tmp/state")
    assert_true("ssh sock stripped", "SSH_AUTH_SOCK" not in env)
    assert_true("agent sock stripped", "CUSTOM_AGENT_SOCK" not in env)
    assert_true("unrelated dropped", "UNRELATED_SECRET" not in env)


def test_launch_helper_warn_refuses_duplicate_without_recovery_evidence() -> None:
    dispatch_id = "acp-refuse-existing"
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td) / "state"
        status_json = state_dir / "dispatches" / dispatch_id / "status.json"
        status_json.parent.mkdir(parents=True, exist_ok=True)
        status_json.write_text(
            json.dumps(
                {
                    "schema": "goalflight.acp-run.v1",
                    "seq": 3,
                    "dispatch_id": dispatch_id,
                    "state": "running",
                    "worker_pid": 12345,
                    "worker_identity": {
                        "pid": 12345,
                        "lstart": "Thu Jun 11 12:00:00 2026",
                        "comm": "python3",
                    },
                }
            )
        )
        args = Args(
            repo_root=str(ROOT),
            state_dir=str(state_dir),
            dispatch_id=dispatch_id,
            node_id="localhost",
            agent="codex-acp",
            prompt_b64=base64.b64encode(b"colliding prompt").decode("ascii"),
            cwd=str(ROOT),
            status_json=str(status_json),
            read_only=False,
            recover_unconfirmed=False,
            base_sha=BASE_SHA,
        )
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            code = fleet_launch._launch(args)
        assert_true("warn refuse", code == 17)
        assert_true("teaching message", "WARN-REFUSE duplicate dispatch-id" in stderr.getvalue())
        assert_true("prompt not written", not (status_json.parent / "prompt.md").exists())


def test_launch_helper_recovers_existing_status_with_unconfirmed_evidence() -> None:
    dispatch_id = "acp-reuse-existing"
    with tempfile.TemporaryDirectory() as td:
        state_dir = Path(td) / "state"
        status_json = state_dir / "dispatches" / dispatch_id / "status.json"
        status_json.parent.mkdir(parents=True, exist_ok=True)
        status_json.write_text(
            json.dumps(
                {
                    "schema": "goalflight.acp-run.v1",
                    "seq": 3,
                    "dispatch_id": dispatch_id,
                    "state": "running",
                    "worker_pid": 12345,
                    "worker_identity": {
                        "pid": 12345,
                        "start_token": "linux:boot:12345",
                        "lstart": "Thu Jun 11 12:00:00 2026",
                        "comm": "python3",
                    },
                    "updated_at": "2026-06-11T12:00:00+00:00",
                }
            )
        )
        args = Args(
            repo_root=str(ROOT),
            state_dir=str(state_dir),
            dispatch_id=dispatch_id,
            node_id="localhost",
            agent="codex-acp",
            prompt_b64=base64.b64encode(b"do not write this prompt").decode("ascii"),
            cwd=str(ROOT),
            status_json=str(status_json),
            read_only=False,
            recover_unconfirmed=True,
            base_sha=BASE_SHA,
        )
        stdout = io.StringIO()
        old_identity = fleet_launch._process_identity

        def fake_identity(pid: int) -> dict | None:
            if pid == 12345:
                return {
                    "pid": 12345,
                    "start_token": "linux:boot:12345",
                    "lstart": "Thu Jun 11 12:00:00 2026",
                    "comm": "python3",
                }
            return old_identity(pid)

        fleet_launch._process_identity = fake_identity
        try:
            with redirect_stdout(stdout):
                code = fleet_launch._launch(args)
        finally:
            fleet_launch._process_identity = old_identity
        receipt = json.loads(stdout.getvalue())
        assert_true("launch helper ok", code == 0)
        assert_true("reused", receipt.get("reused") is True)
        assert_true("recovered", receipt.get("recovered") is True)
        assert_true("reuse source", receipt.get("reuse_source") == "status_json")
        assert_true("existing pid", receipt.get("remote_pid") == 12345)
        assert_true("base sha echoed", receipt.get("worktree_base_sha") == BASE_SHA)
        assert_true("prompt not written", not (status_json.parent / "prompt.md").exists())


def test_resolve_dispatch_runner_stub_and_live() -> None:
    stub_args = Args(stub_remote=True)
    stub_runner = fleet_dispatch.resolve_dispatch_runner(stub_args)
    assert stub_runner is not None
    code, _stdout, _stderr = stub_runner(["ssh", "ignored"])
    assert_true("stub ok", code == 0)

    live_args = Args(stub_remote=False)
    live_runner = fleet_dispatch.resolve_dispatch_runner(live_args)
    assert_true("live default", live_runner is fleet_dispatch.default_ssh_runner)


def test_exec_without_stub_uses_runner() -> None:
    captured: list[list[str]] = []

    def capture_runner(argv: list[str]) -> tuple[int, str, str]:
        captured.append(list(argv))
        return receipt_runner(argv)

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-live-runner",
            base_sha=BASE_SHA,
        )
        args = Args(
            fleet_dir=fleet_dir,
            node="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            exec=True,
            thin_defaults=False,
            stub_remote=False,
            stub_runner=capture_runner,
        )
        args.stub_runner = capture_runner
        fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=fleet_dispatch.resolve_dispatch_runner(args))
        assert_true("remote commands", len(captured) >= 1)


def test_exec_runner_uses_node_ssh_identity() -> None:
    captured: list[list[str]] = []

    def capture_runner(argv: list[str]) -> tuple[int, str, str]:
        captured.append(list(argv))
        return receipt_runner(argv)

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        fleet_doc = fleet.read_json(fleet_dir / "fleet.json")
        fleet_doc["nodes"]["localhost"]["ssh"] = {
            "alias": "localhost",
            "hostname": "remote.example",
            "user": "runner",
            "identity_file": "~/.ssh/fleet_key",
        }
        fleet._atomic_write_json(fleet_dir / "fleet.json", fleet_doc)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-node-ssh",
            base_sha=BASE_SHA,
        )
        fleet_dispatch.execute_dispatch(fleet_dir, preview, runner=capture_runner)
        assert_true("remote commands", len(captured) >= 1)
        first = captured[0]
        assert_true("identity flag", "-i" in first)
        identity_idx = first.index("-i")
        assert_true("identity path", first[identity_idx + 1].endswith("/.ssh/fleet_key"))
        assert_true("user host target", "runner@remote.example" in first)


def test_async_launch_receipt_persisted_and_locks_remain() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-async-launch",
            base_sha=BASE_SHA,
        )
        result = fleet_dispatch.execute_dispatch(
            fleet_dir,
            preview,
            runner=receipt_runner,
            stub_terminal=False,
        )
        assert_true("ok", result["ok"] is True)
        assert_true("finalize skipped", result.get("finalize") is None)
        assert_true("receipt pid", result.get("launch_receipt", {}).get("remote_pid") == 4242)
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("lock remains active", lock is not None and lock.get("state") == "active")
        meta = json.loads(
            (fleet_dir / "register" / "dispatches" / "acp-async-launch" / "meta.json").read_text()
        )
        assert_true("remote status path", meta.get("remote_status_path"))
        assert_true("receipt persisted", meta.get("launch_receipt", {}).get("remote_pid") == 4242)
        assert_true("lease superseded", meta.get("remote_lease_id_superseded_by") == "launch_receipt")
        assert_true("lease active", meta.get("lease_active") is True)


def test_ledger_launch_receipt_roundtrip() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-ledger-lease",
            base_sha=BASE_SHA,
        )
        chain = fleet_dispatch.LockChainResult(
            launch_receipt={"dispatch_id": "acp-ledger-lease", "remote_pid": 4242},
            acquired=["account"],
        )
        info = fleet_dispatch.record_dispatch_ledger(preview, chain)
        record = json.loads(Path(info["path"]).read_text())
        assert_true("remote_lease_id retired", record.get("remote_lease_id") is None)
        assert_true("receipt", record.get("remote_launch_receipt", {}).get("remote_pid") == 4242)


def test_tool_smoke_skip_is_authoritative_even_in_goal_mode() -> None:
    # --tool-smoke skip is an explicit opt-out and must win even in goal mode
    # (previously it was a silent no-op there, making the documented escape a lie).
    assert_true("skip opts out in goal mode", fleet_dispatch._tool_smoke_required("goal", "skip") is False)
    assert_true("auto still gates goal mode", fleet_dispatch._tool_smoke_required("goal", "auto") is True)
    assert_true("require gates one-shot", fleet_dispatch._tool_smoke_required("one-shot", "require") is True)
    assert_true("auto skips one-shot", fleet_dispatch._tool_smoke_required("one-shot", "auto") is False)


def test_git_verify_commit_failure_hints_unpushed_base() -> None:
    message = fleet_dispatch._format_remote_failure(
        "git_verify_commit",
        exit_code=1,
        stdout="",
        stderr="",
        ssh_argv=["ssh", "node", "git rev-parse"],
    )
    assert_true("verify failure names the unpushed-base cause", "not found on the node's origin" in message)
    assert_true("verify failure tells the operator to push", "push the controller commit" in message)
    # A different command class must NOT get the base-sha hint.
    other = fleet_dispatch._format_remote_failure(
        "git_fetch", exit_code=1, stdout="", stderr="boom", ssh_argv=["ssh", "node"]
    )
    assert_true("hint scoped to git_verify_commit only", "push the controller commit" not in other)


def test_lock_chain_never_removes_pooled_seat_on_midchain_failure() -> None:
    # Seat acquire/reset and ownership live inside the remote launch process.
    # Controller rollback releases its account lock but never removes a pool seat.
    calls: list[list[str]] = []

    def runner(argv: list[str]) -> tuple[int, str, str]:
        calls.append(list(argv))
        if "goalflight_fleet_launch_detached.py" in " ".join(argv):
            return 17, "WARN-REFUSE duplicate dispatch-id exists", ""
        return 0, "", ""

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="chunk.md",
            dispatch_id="acp-worktree-cleanup",
            base_sha=BASE_SHA,
        )
        try:
            fleet_dispatch.acquire_lock_chain(fleet_dir, preview, runner=runner)
            assert_true("should raise", False)
        except fleet_dispatch.DispatchError:
            pass
        removed = any("worktree" in " ".join(call) and "remove" in " ".join(call) for call in calls)
        assert_true("rollback does not remove pooled seat", not removed)
        lock = fleet.load_account_lock(fleet.account_lock_path(fleet_dir, "openai/default"))
        assert_true("account lock released too", lock is None or lock.get("state") == "released")


def test_wake_expired_account_lock_reprobes_live_holder() -> None:
    import goalflight_fleet_store as fleet_store
    import goalflight_fleet_watch as fleet_watch

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        preview = fleet_dispatch.preview_dispatch(
            fleet_dir,
            node_id="localhost",
            agent="codex-acp",
            billing_account="openai/default",
            prompt="new dispatch",
            dispatch_id="acp-after-wake",
            base_sha=BASE_SHA,
        )
        owner_id = "acp-sleeping-holder"
        lock = fleet.acquire_account_lock(
            fleet_dir,
            account_key="openai/default",
            owner_dispatch_id=owner_id,
            ttl_s=30,
        )
        meta_path = fleet_watch.dispatch_meta_path(fleet_dir, owner_id)
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        meta_path.write_text(json.dumps({
            "dispatch_id": owner_id,
            "node_id": "localhost",
            "remote_status_path": fleet_dispatch.remote_status_path_for_dispatch(
                "/tmp/goal-flight-dispatch-test", owner_id,
            ),
        }), encoding="utf-8")

        issued_at = fleet_store.utc_now()
        monotonic_at_issue = fleet_store.time.monotonic()

        class FrozenMonotonic:
            @staticmethod
            def monotonic():
                return monotonic_at_issue

        original_utc_now, original_time = fleet_store.utc_now, fleet_store.time
        fleet_store.utc_now = lambda: issued_at + dt.timedelta(hours=2)
        fleet_store.time = FrozenMonotonic
        status_reads: list[list[str]] = []

        def probe_runner(argv: list[str]) -> tuple[int, str, str]:
            status_reads.append(list(argv))
            return 0, '{"state":"running"}\n', ""

        try:
            try:
                fleet_dispatch.acquire_lock_chain(
                    fleet_dir, preview, runner=probe_runner,
                )
                assert_true("live sleeping holder must retain its account lock", False)
            except fleet_dispatch.DispatchError as exc:
                assert_true("holder status is explained", "remains held" in str(exc))
            assert_true("remote holder was checked", len(status_reads) == 1)
            lock_after = fleet.load_account_lock(
                fleet.account_lock_path(fleet_dir, "openai/default"),
            )
            assert_true(
                "lock remains with the live holder",
                lock_after["state"] == "active"
                and lock_after["owner_dispatch_id"] == owner_id
                and lock_after["fencing_token"] == lock["fencing_token"],
            )

            def changed_holder_runner(argv: list[str]) -> tuple[int, str, str]:
                fresh_lock = dict(lock_after, fencing_token="replacement-holder")
                fleet_store._atomic_write_json(
                    fleet.account_lock_path(fleet_dir, "openai/default"), fresh_lock,
                )
                return 0, '{"state":"complete"}\n', ""

            try:
                fleet_dispatch.acquire_lock_chain(
                    fleet_dir, preview, runner=changed_holder_runner,
                )
                assert_true("changed fencing token must refuse acquisition", False)
            except fleet_dispatch.DispatchError as exc:
                assert_true("fencing change is explained", "changed during" in str(exc))
            assert_true(
                "replacement holder remains fenced",
                fleet.load_account_lock(fleet.account_lock_path(
                    fleet_dir, "openai/default",
                ))["fencing_token"] == "replacement-holder",
            )
        finally:
            fleet_store.utc_now, fleet_store.time = original_utc_now, original_time


def main() -> None:
    test_explicit_dry_run_preview()
    test_fleet_cursor_without_model_refuses_before_fleet_bootstrap()
    test_red_auth_blocks_exec()
    test_exec_without_live_ssh_env_refuses_before_runner()
    test_goal_exec_reports_tool_smoke_before_live_ssh_refusal()
    test_exec_with_live_ssh_env_uses_runner()
    test_preview_ignores_live_ssh_env()
    test_remote_status_path_is_scoped_to_queue_attempt()
    test_attempt_scoped_launch_uses_attempt_scoped_tail()
    test_preflight_passthrough_refuse_and_override_cli_flow()
    test_thin_defaults_shows_billing_banner()
    test_lock_chain_rollback_before_remote_capacity()
    test_remote_failure_surfaces_ssh_details()
    test_redact_argv_masks_prompt_values_everywhere()
    test_launch_receipt_allows_async_worktree_path()
    test_pending_row_written_before_remote_mutation()
    test_base_sha_absent_fails_pre_launch_and_rolls_back()
    test_dispatch_omitted_base_sha_teaches()
    test_quarantine_blocks_dispatch()
    test_launch_unconfirmed_keeps_account_lock()
    test_preview_passes_recovery_flag_only_with_unconfirmed_meta()
    test_launch_unconfirmed_retry_reuses_same_account_lock()
    test_launch_helper_sanitizes_worker_env()
    test_launch_helper_warn_refuses_duplicate_without_recovery_evidence()
    test_launch_helper_recovers_existing_status_with_unconfirmed_evidence()
    test_resolve_dispatch_runner_stub_and_live()
    test_exec_without_stub_uses_runner()
    test_exec_runner_uses_node_ssh_identity()
    test_stub_e2e_terminal_clears_locks()
    test_stub_terminal_projects_journal_time()
    test_stub_terminal_routes_to_active_controller_owner()
    test_async_launch_receipt_persisted_and_locks_remain()
    test_ledger_launch_receipt_roundtrip()
    test_tool_smoke_skip_is_authoritative_even_in_goal_mode()
    test_git_verify_commit_failure_hints_unpushed_base()
    test_lock_chain_never_removes_pooled_seat_on_midchain_failure()
    test_wake_expired_account_lock_reprobes_live_holder()
    print("OK: fleet dispatch tests pass")


if __name__ == "__main__":
    main()
