"""Focused wrapper validation regressions for profiled remote CI commands."""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import sys

import pytest

import goalflight_remote_ci as ci
import test_remote_ci as remote_ci_tests
from test_remote_ci_transport import (
    _profile_raw_config, _run_wrapper, _wrapper_config,
)

ROOT = Path(__file__).resolve().parents[2]


def test_documented_remote_run_commands_fit_profile_grammar(tmp_path: Path) -> None:
    config_path, _spool = _wrapper_config(tmp_path)
    config = replace(ci._load_local_config(config_path), profile_enabled=True)
    examples = remote_ci_tests._documented_remote_run_commands()
    assert {path.name for path, _cwd_relative, _command in examples} >= {
        "worker-contract.md", "remote-ci.md", "AGENTS.md",
    }
    for index, (path, cwd_relative, command) in enumerate(examples):
        try:
            remote_ci_tests.validate_request({
                "schema": ci.REQUEST_SCHEMA,
                "request_id": f"documented-command-{index}",
                "project_id": config.repo,
                "kind": "gate",
                "command_id": "goalflight-full-gate",
                "command": command,
                "repo_root": str(ROOT),
                "cwd_relative": cwd_relative,
            }, config)
        except ci.RemoteCIError as exc:
            pytest.fail(f"{path.relative_to(ROOT)} command {command!r}: {exc}")


@pytest.mark.parametrize("runner", [
    "goalflight-remote-run",
    "$GOALFLIGHT_REMOTE_RUN",
    "/usr/local/bin/goalflight-remote-run",
])
def test_remote_run_command_extractor_accepts_runner_invocation_forms(runner: str) -> None:
    command = remote_ci_tests._remote_run_command_after_separator(
        f'"{runner}" --kind gate --cmd-id full-gate -- python3 -m pytest -q tests/test_one.py'
    )
    assert command == ["python3", "-m", "pytest", "-q", "tests/test_one.py"]


@pytest.mark.parametrize(("command", "rejected_token"), [
    ([sys.executable, "-m", "pytest", "-vv", "tests/python/test_remote_ci_transport.py"], "-vv"),
    ([sys.executable, "-m", "pytest",
      "tests/python/test_remote_ci_command_validation.py::test_profile_grammar_refusal_exits_usage_error_without_spool"],
     "tests/python/test_remote_ci_command_validation.py::test_profile_grammar_refusal_exits_usage_error_without_spool"),
    ([sys.executable, "-c", "pass"], "-c"),
])
@pytest.mark.parametrize("daemon_running", [True, False])
def test_profile_grammar_refusal_exits_usage_error_without_spool(
    tmp_path, monkeypatch, capsys, command, rejected_token, daemon_running,
):
    config_path, spool = _wrapper_config(tmp_path)
    config = replace(
        ci._load_local_config(config_path),
        profile_enabled=True, fallback="queue",
    )
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: daemon_running)
    monkeypatch.setattr(
        ci, "_worktree_snapshot_identity",
        lambda _root, **_kwargs: ("a" * 40, "b" * 40, False),
    )
    monkeypatch.setattr(ci, "_create_client_request_source",
                        lambda *_args, **_kwargs: pytest.fail("refused command wrote spool"))
    monkeypatch.setattr(ci, "submit_request",
                        lambda *_args, **_kwargs: pytest.fail("refused command submitted spool"))

    result = _run_wrapper(monkeypatch, config_path, spool, local_command=command)

    output = capsys.readouterr()
    assert result == 2
    assert rejected_token in output.err
    assert "Accepted profiled command grammar:" in output.err
    assert list((spool / "requests").iterdir()) == []
    assert list((spool / "results").iterdir()) == []


def test_spool_permission_error_keeps_unavailable_exit(tmp_path, monkeypatch, capsys):
    config_path, spool = _wrapper_config(tmp_path)
    config = replace(
        ci._load_local_config(config_path),
        profile_enabled=True, fallback="queue",
    )
    monkeypatch.setattr(ci, "_load_local_config", lambda _path: config)
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    monkeypatch.setattr(ci, "daemon_is_running", lambda _config: True)
    monkeypatch.setattr(
        ci, "_worktree_snapshot_identity",
        lambda _root, **_kwargs: ("a" * 40, "b" * 40, False),
    )

    def deny_spool_write(*_args, **_kwargs):
        raise PermissionError("spool permission denied")

    monkeypatch.setattr(ci, "_create_client_request_source", deny_spool_write)

    result = _run_wrapper(
        monkeypatch, config_path, spool,
        local_command=[sys.executable, "-m", "pytest", "-q",
                       "tests/python/test_remote_ci_transport.py"],
    )

    output = capsys.readouterr()
    assert result == ci.REMOTE_UNAVAILABLE_EXIT == 69
    receipt = json.loads(output.out.splitlines()[-1])
    assert receipt["fallback_reason"].startswith("spool-unavailable:")
    assert "spool permission denied" in receipt["fallback_reason"]


def _nonpytest_profile_request(tmp_path: Path, command: list[str]):
    root = tmp_path / "repo"
    script = root / "source-ops" / "tools" / "validate_sources.py"
    script.parent.mkdir(parents=True)
    script.write_text("raise SystemExit(0)\n", encoding="utf-8")
    raw = _profile_raw_config(tmp_path)
    raw["environment"] = {"requirements": ["pytest==9.1.1"]}
    raw["runner"]["command_profiles"] = {
        "validate_sources": ["python3", "source-ops/tools/validate_sources.py"],
    }
    config_path = root / ".goal-flight" / "remote-ci.json"
    config_path.parent.mkdir(parents=True)
    config_path.write_text(json.dumps(raw), encoding="utf-8")
    config = remote_ci_tests._load_fake_node_config(config_path)
    return config, {
        "schema": ci.REQUEST_SCHEMA,
        "request_id": "validate-sources-request",
        "project_id": config.repo,
        "kind": "gate",
        "repo_root": str(root),
        "command_id": "validate_sources",
        "command": command,
    }


def test_named_nonpytest_profile_accepts_appended_arguments(tmp_path):
    prefix = ["python3", "source-ops/tools/validate_sources.py"]
    config, request = _nonpytest_profile_request(
        tmp_path, [*prefix, "--json", "--verify-content"],
    )

    validated = ci.validate_request(request, config)

    assert validated["command"] == [*prefix, "--json", "--verify-content"]


def test_named_nonpytest_profile_rejects_a_mismatched_prefix(tmp_path):
    config, request = _nonpytest_profile_request(
        tmp_path, ["python3", "source-ops/tools/other.py", "--json"],
    )

    with pytest.raises(ci.RemoteCIError, match="configured argv prefix"):
        ci.validate_request(request, config)
