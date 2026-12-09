#!/usr/bin/env python3
"""Tests for fleet SSH allowlist."""

from __future__ import annotations

import base64
import json
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_fleet_ssh as ssh

BASE_SHA = "0000000000000000000000000000000201234567"


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def remote_command_argv(ssh_command: list[str]) -> list[str]:
    return shlex.split(ssh_command[-1])


def test_allowed_command_classes_build() -> None:
    remote = ssh.build_remote_command("doctor", repo_root="/srv/goal-flight")
    assert_true("doctor argv", remote[1].endswith("goalflight_doctor.py"))
    git = ssh.build_remote_command("git_fetch", repo_root="/srv/goal-flight")
    assert_true("git fetch", git[:3] == ["git", "-C", "/srv/goal-flight"])
    porcelain = ssh.build_remote_command(
        "git_status_porcelain",
        repo_root="/srv/goal-flight",
        state_dir="/Users/dev/.goal-flight",
        worktree_path="/Users/dev/.goal-flight/worktrees/acp-test",
    )
    assert_true(
        "git status porcelain",
        porcelain[:5] == ["git", "-C", "/Users/dev/.goal-flight/worktrees/acp-test", "status", "--porcelain"],
    )
    cleanup = ssh.build_remote_command("git_prune_claude_refs", repo_root="/srv/goal-flight")
    assert_true("cleanup python3", cleanup[0] == "python3")
    assert_true("cleanup helper", cleanup[1].endswith("goalflight_cleanup_dispatch_refs.py"))
    assert_true("cleanup repo root", cleanup[-3:] == ["--repo-root", "/srv/goal-flight", "--json"])


def test_shell_metachar_rejected() -> None:
    try:
        ssh.validate_remote_argv(["echo", "hello; rm -rf /"])
        assert_true("should reject", False)
    except ssh.SshAllowlistError:
        pass


def test_unsafe_remote_gate() -> None:
    try:
        ssh.assert_allowed("shell", unsafe_remote=False)
        assert_true("shell blocked", False)
    except ssh.SshAllowlistError as exc:
        assert_true("unsafe code", exc.code == "unsafe_remote_blocked")
    ssh.assert_allowed("shell", unsafe_remote=True)


def test_unknown_class_blocked() -> None:
    try:
        ssh.assert_allowed("rm_rf")
        assert_true("unknown blocked", False)
    except ssh.SshAllowlistError:
        pass


def test_non_allowlisted_launch_shape_blocked() -> None:
    try:
        ssh.build_remote_command("launch_detached_shell", repo_root="/srv/goal-flight")
        assert_true("launch shell blocked", False)
    except ssh.SshAllowlistError as exc:
        assert_true("allowlist code", exc.code == "allowlist_blocked")


def test_build_ssh_uses_separator() -> None:
    host = ssh.SshHostSpec(alias="build-1", hostname="build-1.local", user="dev", port=2222)
    remote = ssh.build_remote_command("probe_echo")
    cmd = ssh.build_ssh_command(host, remote, command_class="probe_echo")
    assert_true("ssh prefix", cmd[0] == "ssh")
    assert_true("double dash", "--" in cmd)
    remote_argv = remote_command_argv(cmd)
    assert_true(
        "remote argv boundaries survive SSH",
        remote_argv == ssh.wrap_remote_argv(remote),
    )
    assert_true("zsh wrapper", remote_argv[:2] == ["/bin/zsh", "-c"])
    assert_true("remote echo in script", "goal-flight-probe-ok" in remote_argv[2])
    assert_true("homebrew path in script", "/opt/homebrew/bin" in remote_argv[2])
    assert_true("local bin path in script", "$HOME/.local/bin" in remote_argv[2])
    assert_true("home bootstrap", "HOME=${HOME:-" in remote_argv[2])


def test_fleet_commands_preflight_node_version() -> None:
    host = ssh.SshHostSpec(alias="studio", hostname="studio.local")
    remote = ssh.build_remote_command("doctor", repo_root="/srv/goal-flight")
    cmd = ssh.build_ssh_command(
        host, remote, command_class="doctor", repo_root="/srv/goal-flight"
    )
    script = remote_command_argv(cmd)[2]
    assert_true("reads node VERSION with stage timeout", "read -r -t 8 node_version" in script)
    assert_true("preflight timeout is clear", "node unreachable: VERSION preflight timed out after 8s" in script)
    assert_true("compares controller VERSION", ssh.LOCAL_GOALFLIGHT_VERSION in script)
    assert_true("refuses old or mismatched node", "node code too old or wire-incompatible" in script)
    assert_true(
        "prints update command",
        "git -C /srv/goal-flight pull --ff-only" in script,
    )
    assert_true("checks before command", script.index("node_version=") < script.index("exec "))
    assert_true("finite connect timeout", "ConnectTimeout=8" in cmd)


def test_long_command_after_preflight_has_no_eight_second_session_timeout() -> None:
    host = ssh.SshHostSpec(alias="studio", hostname="studio.local")
    remote = ssh.build_remote_command("git_fetch", repo_root="/srv/goal-flight")
    cmd = ssh.build_ssh_command(
        host, remote, command_class="git_fetch", repo_root="/srv/goal-flight"
    )
    original_run = ssh.subprocess.run
    captured: dict[str, object] = {}

    def complete_long_command(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.update(kwargs)
        if kwargs.get("timeout") is not None:
            raise subprocess.TimeoutExpired(argv, kwargs.get("timeout"))
        return subprocess.CompletedProcess(argv, 0, "fetch completed", "")

    ssh.subprocess.run = complete_long_command  # type: ignore[assignment]
    try:
        result = ssh.run_ssh(cmd)
    finally:
        ssh.subprocess.run = original_run

    assert_true("command completes beyond preflight stage", result.get("ok") is True)
    assert_true("no overall 8-second timeout", captured.get("timeout") is None)
    assert_true("long session has no eight-second keepalive cutoff", "ServerAliveInterval=8" not in cmd)
    script = remote_command_argv(cmd)[2]
    assert_true("preflight stage remains independently bounded", "read -r -t 8 node_version" in script)


def test_hung_version_preflight_refuses_as_node_unreachable() -> None:
    host = ssh.SshHostSpec(alias="studio", hostname="studio.local")
    remote = ssh.build_remote_command("doctor", repo_root="/srv/goal-flight")
    cmd = ssh.build_ssh_command(
        host, remote, command_class="doctor", repo_root="/srv/goal-flight"
    )

    def hung_preflight(_argv: list[str]) -> tuple[int, str, str]:
        return 124, "", "node unreachable: VERSION preflight timed out after 8s"

    result = ssh.run_ssh(cmd, runner=hung_preflight)
    script = remote_command_argv(cmd)[2]
    assert_true("preflight has eight-second timeout", "read -r -t 8 node_version" in script)
    assert_true("preflight refuses", result.get("ok") is False)
    assert_true("timeout names unreachable node", "node unreachable" in str(result.get("stderr")))
    assert_true("timeout is classified", result.get("timed_out") is True)


def test_fleet_command_requires_version_preflight_root() -> None:
    host = ssh.SshHostSpec(alias="studio", hostname="studio.local")
    remote = ssh.build_remote_command("doctor", repo_root="/srv/goal-flight")
    try:
        ssh.build_ssh_command(host, remote, command_class="doctor")
        assert_true("missing repo root rejected", False)
    except ssh.SshAllowlistError as exc:
        assert_true("preflight root error", "repo_root is required" in str(exc))


def test_node_ssh_lock_path_and_context() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        path = ssh.node_lock_path("build/one", fleet_dir=fleet_dir)
        assert_true("sanitized lock name", path.name == "build_one.lock")
        with ssh.node_ssh_lock("build/one", fleet_dir=fleet_dir) as held:
            assert_true("same path", held == path)
            assert_true("lock exists", path.exists())


def test_parse_ssh_config() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as td:
        cfg = Path(td) / "config"
        cfg.write_text(
            "Host build-1\n  HostName 10.0.0.5\n  User simon\n  Port 2222\n  IdentityFile ~/.ssh/id_ed25519\n"
        )
        host = ssh.parse_ssh_config("build-1", cfg)
        assert_true("hostname", host.hostname == "10.0.0.5")
        assert_true("user", host.user == "simon")
        assert_true("port", host.port == 2222)


def test_parse_ssh_config_loopback_without_stanza() -> None:
    import getpass
    import tempfile

    with tempfile.TemporaryDirectory() as td:
        cfg = Path(td) / "config"
        cfg.write_text("Host build-1\n  HostName 10.0.0.5\n  User simon\n")
        host = ssh.parse_ssh_config("localhost", cfg)
        assert_true("loopback hostname", host.hostname == "127.0.0.1")
        assert_true("loopback user", host.user == getpass.getuser())


def test_auth_probe_remote_argv_order() -> None:
    argv = ssh.build_remote_command(
        "auth_probe",
        repo_root="/srv/goal-flight",
        state_dir="/Users/dev/.goal-flight",
        account_key="openai/default",
    )
    assert_true("auth probe venv python", argv[0] == "/Users/dev/.goal-flight/venvs/acp-0.10/bin/python")
    assert_true("fleet-dir before subcommand", argv.index("--fleet-dir") < argv.index("probe"))
    assert_true("probe subcommand", "probe" in argv)


def test_wrap_remote_argv_expands_tilde_paths() -> None:
    wrapped = ssh.wrap_remote_argv(["~/.goal-flight/venvs/acp-0.10/bin/python", "ok"])
    script = wrapped[-1]
    assert_true("home bootstrap before exec", script.index("HOME=${HOME:-") < script.index("exec"))
    assert_true("tilde python via home", '"${HOME}/.goal-flight/venvs/acp-0.10/bin/python"' in script)
    assert_true("no quoted tilde literal", "'~/.goal-flight" not in script)


def test_acp_run_uses_prompt_b64_and_acp_python() -> None:
    import base64

    prompt = "Reply with exactly: fleet-smoke-ok"
    argv = ssh.build_remote_command(
        "acp_run",
        repo_root="/srv/goal-flight",
        state_dir="/Users/dev/.goal-flight",
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt=prompt,
        cwd="/srv/goal-flight",
        status_json="/Users/dev/.goal-flight/dispatches/acp-test/status.json",
        worktree=True,
        worktree_root="/Users/dev/.goal-flight/worktrees",
        worktree_base=BASE_SHA,
        model="grok-composer-2.5-fast",
        mode="one-shot",
        os_sandbox="read-only",
        idle_timeout=180,
        max_consecutive_tool_errors=1,
        max_acp_events=120,
    )
    assert_true("acp venv python", argv[0].endswith("/venvs/acp-0.10/bin/python"))
    b64_idx = argv.index("--prompt-b64")
    decoded = base64.b64decode(argv[b64_idx + 1].encode("ascii")).decode("utf-8")
    assert_true("prompt roundtrip", decoded == prompt)
    assert_true("no prompt-text", "--prompt-text" not in argv)
    status_idx = argv.index("--status-json")
    assert_true(
        "status json path",
        argv[status_idx + 1] == "/Users/dev/.goal-flight/dispatches/acp-test/status.json",
    )
    assert_true("model passed", argv[argv.index("--model") + 1] == "grok-composer-2.5-fast")
    assert_true("mode passed", argv[argv.index("--mode") + 1] == "one-shot")
    assert_true("sandbox passed", argv[argv.index("--os-sandbox") + 1] == "read-only")
    assert_true("tool cap passed", argv[argv.index("--max-consecutive-tool-errors") + 1] == "1")
    assert_true("event cap passed", argv[argv.index("--max-acp-events") + 1] == "120")
    assert_true("pooled worktree enabled", argv[argv.index("--worktree") + 1] == "create")
    assert_true(
        "pool root passed",
        argv[argv.index("--worktree-root") + 1] == "/Users/dev/.goal-flight/worktrees",
    )
    assert_true("pool base passed", argv[argv.index("--worktree-base") + 1] == BASE_SHA)
    assert_true("live matrix opt-in only", "GOALFLIGHT_ACP_LIVE_MATRIX=1" not in argv)


def test_acp_run_live_matrix_env_is_opt_in() -> None:
    argv = ssh.build_remote_command(
        "acp_run",
        repo_root="/srv/goal-flight",
        state_dir="/Users/dev/.goal-flight",
        dispatch_id="acp-test",
        agent="grok-acp",
        prompt="brief",
        cwd="/Users/dev/.goal-flight/worktrees/acp-test",
        status_json="/Users/dev/.goal-flight/dispatches/acp-test/status.json",
        live_matrix=True,
    )
    assert_true("env prefix", argv[:2] == ["env", "GOALFLIGHT_ACP_LIVE_MATRIX=1"])
    assert_true("acp venv after env", argv[2].endswith("/venvs/acp-0.10/bin/python"))


def test_read_status_file_must_stay_under_state_dispatches() -> None:
    argv = ssh.build_remote_command(
        "read_status_file",
        repo_root="/srv/goal-flight",
        state_dir="/Users/dev/.goal-flight",
        status_path="/Users/dev/.goal-flight/dispatches/acp-test/status.json",
    )
    assert_true("cat status", argv == ["cat", "/Users/dev/.goal-flight/dispatches/acp-test/status.json"])
    try:
        ssh.build_remote_command(
            "read_status_file",
            repo_root="/srv/goal-flight",
            state_dir="/Users/dev/.goal-flight",
            status_path="/Users/dev/.ssh/config",
        )
    except ssh.SshAllowlistError as exc:
        assert_true("path rejected", "status_path must be under" in str(exc))
    else:
        assert_true("expected status path rejection", False)


def test_launch_detached_uses_helper_and_prompt_b64() -> None:
    import base64

    prompt = "Async launch brief"
    argv = ssh.build_remote_command(
        "launch_detached",
        repo_root="/srv/goal-flight",
        node_id="build-1",
        state_dir="/Users/dev/.goal-flight",
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt=prompt,
        cwd="/Users/dev/.goal-flight/worktrees/acp-test",
        status_json="/Users/dev/.goal-flight/dispatches/acp-test/status.json",
        python="python3",
        base_sha=BASE_SHA,
        account="openai/default",
    )
    assert_true("helper", argv[1].endswith("goalflight_fleet_launch_detached.py"))
    assert_true("subcommand", "launch" in argv)
    b64_idx = argv.index("--prompt-b64")
    decoded = base64.b64decode(argv[b64_idx + 1].encode("ascii")).decode("utf-8")
    assert_true("prompt roundtrip", decoded == prompt)
    assert_true("node id", argv[argv.index("--node-id") + 1] == "build-1")
    assert_true("status json", argv[argv.index("--status-json") + 1].endswith("status.json"))
    assert_true("base sha", argv[argv.index("--base-sha") + 1] == BASE_SHA)
    assert_true("billing account", argv[argv.index("--account") + 1] == "openai/default")


def test_launch_detached_recovery_flag_is_allowlisted() -> None:
    argv = ssh.build_remote_command(
        "launch_detached",
        repo_root="/srv/goal-flight",
        node_id="build-1",
        state_dir="/Users/dev/.goal-flight",
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd="/Users/dev/.goal-flight/worktrees/acp-test",
        status_json="/Users/dev/.goal-flight/dispatches/acp-test/status.json",
        recover_unconfirmed=True,
        base_sha=BASE_SHA,
    )
    assert_true("recover flag", "--recover-unconfirmed" in argv)
    assert_true("base sha", argv[argv.index("--base-sha") + 1] == BASE_SHA)


def test_path_args_are_root_scoped_and_dispatch_id_sanitized() -> None:
    def expect_reject(name: str, command_class: str, **params) -> None:
        try:
            ssh.build_remote_command(command_class, repo_root="/srv/goal-flight", **params)
        except ssh.SshAllowlistError:
            return
        raise AssertionError(f"{name} accepted unsafe remote path")

    state_dir = "/Users/dev/.goal-flight"
    expect_reject(
        "git worktree add outside roots",
        "git_worktree_add",
        state_dir=state_dir,
        worktree_path="/tmp/escape",
        ref=BASE_SHA,
    )
    expect_reject(
        "git worktree remove outside roots",
        "git_worktree_remove",
        state_dir=state_dir,
        worktree_path="/tmp/escape",
    )
    expect_reject(
        "acp cwd outside roots",
        "acp_run",
        state_dir=state_dir,
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd="/tmp/escape",
        status_json=f"{state_dir}/dispatches/acp-test/status.json",
    )
    expect_reject(
        "launch status outside dispatch root",
        "launch_detached",
        node_id="build-1",
        state_dir=state_dir,
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd=f"{state_dir}/worktrees/acp-test",
        status_json="/tmp/escape/status.json",
        base_sha=BASE_SHA,
    )
    expect_reject(
        "dispatch id traversal",
        "launch_detached",
        node_id="build-1",
        state_dir=state_dir,
        dispatch_id="../escape",
        agent="codex-acp",
        prompt="brief",
        cwd=f"{state_dir}/worktrees/acp-test",
        status_json=f"{state_dir}/dispatches/acp-test/status.json",
        base_sha=BASE_SHA,
    )
    expect_reject(
        "lease file outside state",
        "read_lease_file",
        state_dir=state_dir,
        lease_path="/etc/passwd",
    )

    lease = ssh.build_remote_command(
        "read_lease_file",
        repo_root="/srv/goal-flight",
        state_dir=state_dir,
        lease_path=f"{state_dir}/fleet/locks/accounts/openai-default.json",
    )
    assert_true("lease under state allowed", lease == ["cat", f"{state_dir}/fleet/locks/accounts/openai-default.json"])


def test_probe_ferry_and_interpreter_paths_fail_closed() -> None:
    state_dir = "/Users/dev/.goal-flight"

    def expect_reject(name: str, command_class: str, **params) -> None:
        try:
            ssh.build_remote_command(command_class, repo_root="/srv/goal-flight", **params)
        except ssh.SshAllowlistError:
            return
        raise AssertionError(f"{name} accepted unsafe remote path")

    expect_reject(
        "probe script traversal",
        "probe_script_exists",
        script="../.ssh/config",
    )
    expect_reject(
        "ferry preflight root outside repo",
        "ferry_preflight",
        root="/etc",
        files=["passwd"],
        allowed_roots=["/srv/goal-flight"],
    )
    expect_reject(
        "launch interpreter outside trusted roots",
        "launch_detached",
        node_id="build-1",
        state_dir=state_dir,
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd=f"{state_dir}/worktrees/acp-test",
        status_json=f"{state_dir}/dispatches/acp-test/status.json",
        python="/tmp/evil-python",
        base_sha=BASE_SHA,
    )

    probe = ssh.build_remote_command(
        "probe_script_exists",
        repo_root="/srv/goal-flight",
        script="scripts/goalflight_doctor.py",
    )
    assert_true("in-scope probe path", probe == ["test", "-x", "/srv/goal-flight/scripts/goalflight_doctor.py"])
    ferry = ssh.build_remote_command(
        "ferry_preflight",
        repo_root="/srv/goal-flight",
        root="/srv/goal-flight",
        files=["scripts/goalflight_doctor.py"],
        allowed_roots=["/srv/goal-flight"],
        python="/usr/bin/python3",
    )
    assert_true("trusted interpreter accepted", ferry[0] == "/usr/bin/python3")


def test_ferry_remote_argv_never_uses_repo_checkout_script() -> None:
    repo_root = "/srv/goal-flight"
    argv = ssh.build_remote_command(
        "ferry_preflight",
        repo_root=repo_root,
        root="/remote/worktree",
        files=["safe.txt"],
        allowed_roots=["/remote"],
    )
    checkout_script = f"{repo_root}/scripts/goalflight_fleet_ferry.py"
    assert_true("ferry code is read from stdin", len(argv) > 1 and argv[1] == "-")
    assert_true("ferry argv excludes checkout script", all(checkout_script not in part for part in argv))


def test_interpreter_allowlist_rejects_shells_and_accepts_python() -> None:
    state_dir = "/Users/dev/.goal-flight"

    def expect_reject(name: str, python: str) -> None:
        try:
            ssh.build_remote_command(
                "launch_detached",
                repo_root="/srv/goal-flight",
                node_id="build-1",
                state_dir=state_dir,
                dispatch_id="acp-test",
                agent="codex-acp",
                prompt="brief",
                cwd=f"{state_dir}/worktrees/acp-test",
                status_json=f"{state_dir}/dispatches/acp-test/status.json",
                python=python,
                base_sha=BASE_SHA,
            )
        except ssh.SshAllowlistError:
            return
        raise AssertionError(f"{name} accepted shell interpreter")

    expect_reject("absolute shell", "/bin/sh")
    expect_reject("bare shell", "sh")

    argv = ssh.build_remote_command(
        "launch_detached",
        repo_root="/srv/goal-flight",
        node_id="build-1",
        state_dir=state_dir,
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd=f"{state_dir}/worktrees/acp-test",
        status_json=f"{state_dir}/dispatches/acp-test/status.json",
        python="/usr/bin/python3",
        base_sha=BASE_SHA,
    )
    assert_true("real python accepted", argv[0] == "/usr/bin/python3")


def test_state_dir_rejects_parent_traversal_and_accepts_in_scope() -> None:
    bad_state_dir = "/Users/dev/.goal-flight/../escape"

    try:
        ssh.build_remote_command(
            "launch_detached",
            repo_root="/srv/goal-flight",
            node_id="build-1",
            state_dir=bad_state_dir,
            dispatch_id="acp-test",
            agent="codex-acp",
            prompt="brief",
            cwd=f"{bad_state_dir}/worktrees/acp-test",
            status_json=f"{bad_state_dir}/dispatches/acp-test/status.json",
            base_sha=BASE_SHA,
        )
    except ssh.SshAllowlistError:
        pass
    else:
        raise AssertionError("state_dir with traversal accepted")

    state_dir = "/Users/dev/.goal-flight"
    argv = ssh.build_remote_command(
        "launch_detached",
        repo_root="/srv/goal-flight",
        node_id="build-1",
        state_dir=state_dir,
        dispatch_id="acp-test",
        agent="codex-acp",
        prompt="brief",
        cwd=f"{state_dir}/worktrees/acp-test",
        status_json=f"{state_dir}/dispatches/acp-test/status.json",
        base_sha=BASE_SHA,
    )
    assert_true("in-scope state accepted", argv[argv.index("--state-dir") + 1] == state_dir)


def test_git_verify_commit_is_allowlisted() -> None:
    argv = ssh.build_remote_command(
        "git_verify_commit",
        repo_root="/srv/goal-flight",
        sha=BASE_SHA,
    )
    assert_true("rev parse", argv[:5] == ["git", "-C", "/srv/goal-flight", "rev-parse", "--verify"])
    assert_true("commit sha", argv[-1] == f"{BASE_SHA}^{{commit}}")


def test_pid_identity_uses_helper() -> None:
    argv = ssh.build_remote_command(
        "pid_identity",
        repo_root="/srv/goal-flight",
        pid="4242",
        expected_lstart="Thu Jun 11 12:00:00 2026",
        expected_identity={
            "pid": 4242,
            "start_token": "linux:boot-id:12345",
            "lstart": "Thu Jun 11 12:00:00 2026",
            "comm": "python",
            "args": "worker --token secret-value",
        },
    )
    assert_true("helper", argv[1].endswith("goalflight_fleet_launch_detached.py"))
    assert_true("pid subcommand", "pid-identity" in argv)
    assert_true("pid", argv[argv.index("--pid") + 1] == "4242")
    encoded = argv[argv.index("--expected-identity-b64") + 1]
    identity = json.loads(base64.b64decode(encoded).decode("utf-8"))
    assert_true("fine identity", identity["start_token"] == "linux:boot-id:12345")
    assert_true("process args omitted", "args" not in identity)


def main() -> None:
    for test in (
        test_allowed_command_classes_build,
        test_shell_metachar_rejected,
        test_unsafe_remote_gate,
        test_unknown_class_blocked,
        test_non_allowlisted_launch_shape_blocked,
        test_build_ssh_uses_separator,
        test_fleet_commands_preflight_node_version,
        test_long_command_after_preflight_has_no_eight_second_session_timeout,
        test_hung_version_preflight_refuses_as_node_unreachable,
        test_fleet_command_requires_version_preflight_root,
        test_node_ssh_lock_path_and_context,
        test_parse_ssh_config,
        test_parse_ssh_config_loopback_without_stanza,
        test_auth_probe_remote_argv_order,
        test_wrap_remote_argv_expands_tilde_paths,
        test_acp_run_uses_prompt_b64_and_acp_python,
        test_acp_run_live_matrix_env_is_opt_in,
        test_read_status_file_must_stay_under_state_dispatches,
        test_launch_detached_uses_helper_and_prompt_b64,
        test_launch_detached_recovery_flag_is_allowlisted,
        test_path_args_are_root_scoped_and_dispatch_id_sanitized,
        test_probe_ferry_and_interpreter_paths_fail_closed,
        test_interpreter_allowlist_rejects_shells_and_accepts_python,
        test_state_dir_rejects_parent_traversal_and_accepts_in_scope,
        test_git_verify_commit_is_allowlisted,
        test_pid_identity_uses_helper,
        test_ferry_remote_argv_never_uses_repo_checkout_script,
    ):
        test()
        print(f"PASS {test.__name__}")


if __name__ == "__main__":
    main()
