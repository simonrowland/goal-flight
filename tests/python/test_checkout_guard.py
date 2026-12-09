from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

import goalflight_checkout_guard as guard


CHECKOUT_SHA = "a" * 40
DEPLOYED_SHA = "b" * 40


@pytest.fixture
def checkout_state(monkeypatch, tmp_path):
    checkout = tmp_path / "dev"
    deployed = tmp_path / "installed"
    checkout.mkdir()
    deployed.mkdir()
    for root, sha in ((checkout, CHECKOUT_SHA), (deployed, DEPLOYED_SHA)):
        (root / ".git").mkdir()
        (root / ".git" / "HEAD").write_text(f"ref: refs/heads/main\n")
        ref = root / ".git" / "refs" / "heads" / "main"
        ref.parent.mkdir(parents=True)
        ref.write_text(sha + "\n")
    monkeypatch.setattr(guard, "DEPLOYED_ROOT", deployed)
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.delenv("GOALFLIGHT_DISPATCH_ID", raising=False)
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_RESIDENT_CWD", raising=False)
    return checkout, deployed


def test_dev_checkout_behind_emits_one_warning(checkout_state, monkeypatch, capsys):
    checkout, deployed = checkout_state
    _clear_quiet_context(monkeypatch)
    calls = []

    def run_git(root: Path, args: list[str]):
        calls.append((root, args))
        if args == ["merge-base", CHECKOUT_SHA, DEPLOYED_SHA]:
            assert root == deployed
            return subprocess.CompletedProcess([], 0, CHECKOUT_SHA + "\n", "")
        raise AssertionError((root, args))

    monkeypatch.setattr(guard, "_git", run_git)
    guard.warn_if_dev_checkout(checkout_root=checkout)

    err = capsys.readouterr().err
    assert err.count("goal-flight:") == 1
    assert f"{checkout}@{CHECKOUT_SHA}" in err
    assert f"~/.goal-flight/skill@{DEPLOYED_SHA} (behind)" in err
    assert calls == [(deployed, ["merge-base", CHECKOUT_SHA, DEPLOYED_SHA])]


def test_deployed_path_emits_no_warning(checkout_state, monkeypatch, capsys):
    _checkout, deployed = checkout_state
    monkeypatch.setattr(
        guard,
        "_git",
        lambda *_args: (_ for _ in ()).throw(AssertionError("git should not run")),
    )

    guard.warn_if_dev_checkout(checkout_root=deployed)

    assert capsys.readouterr().err == ""


def test_pytest_context_emits_no_warning(checkout_state, monkeypatch, capsys):
    checkout, _deployed = checkout_state
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "test_checkout_guard")
    monkeypatch.setattr(
        guard,
        "_git",
        lambda *_args: (_ for _ in ()).throw(AssertionError("git should not run")),
    )

    guard.warn_if_dev_checkout(checkout_root=checkout)

    assert capsys.readouterr().err == ""


def test_worker_and_remote_ci_contexts_emit_no_warning(
    checkout_state, monkeypatch, capsys
):
    checkout, _deployed = checkout_state
    for name, value in (
        ("GOALFLIGHT_DISPATCH_ID", "worker-1"),
        ("GOALFLIGHT_REMOTE_CI_RESIDENT_CWD", "1"),
    ):
        monkeypatch.setenv(name, value)
        guard.warn_if_dev_checkout(checkout_root=checkout)
        monkeypatch.delenv(name)

    assert capsys.readouterr().err == ""


def test_missing_git_emits_unknown_without_crashing(
    checkout_state, monkeypatch, capsys
):
    checkout, _deployed = checkout_state
    _clear_quiet_context(monkeypatch)
    monkeypatch.setattr(guard, "_git", lambda *_args: None)

    guard.warn_if_dev_checkout(checkout_root=checkout)

    err = capsys.readouterr().err
    assert "(unknown)" in err


def test_git_probe_is_bounded_to_one_second(checkout_state, monkeypatch):
    checkout, _deployed = checkout_state
    observed = {}

    def run(*args, **kwargs):
        observed.update(kwargs)
        return subprocess.CompletedProcess(args, 1, "", "")

    monkeypatch.setattr(subprocess, "run", run)

    guard._git(checkout, ["rev-parse", "HEAD"])

    assert observed["timeout"] == 1


def _clear_quiet_context(monkeypatch):
    for name in (
        "PYTEST_CURRENT_TEST",
        "GOALFLIGHT_DISPATCH_ID",
        "GOALFLIGHT_REMOTE_CI_RESIDENT_CWD",
    ):
        monkeypatch.delenv(name, raising=False)
