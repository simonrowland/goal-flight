"""Filesystem-identity admission at Grok credential binding boundaries."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_acp_client as acp_client  # noqa: E402
import goalflight_agent_limits as limits  # noqa: E402
import goalflight_dispatch as dispatch  # noqa: E402


class SpawnReached(RuntimeError):
    pass


@pytest.fixture
def isolated_grok(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES", {})
    return home


def _account_home(home: Path, name: str) -> Path:
    return home / ".goal-flight" / "accounts" / name / "grok"


def _make_grok_account(home: Path, name: str) -> Path:
    account_home = _account_home(home, name)
    credential_dir = account_home / ".grok"
    credential_dir.mkdir(parents=True, exist_ok=True)
    (credential_dir / "auth.json").write_text("{}\n", encoding="utf-8")
    return account_home


def _repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", str(path)], check=True)
    return path


def _set_restrictions(monkeypatch: pytest.MonkeyPatch, entries: dict) -> None:
    monkeypatch.setattr(
        limits,
        "LOCAL_OVERRIDES",
        {"account_project_allowlist": {"grok": entries}},
    )
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)


def _intercept_spawn(monkeypatch: pytest.MonkeyPatch) -> list[tuple]:
    calls: list[tuple] = []

    async def reached(*args, **kwargs):
        calls.append((args, kwargs))
        raise SpawnReached("ACP subprocess spawn was reached")

    monkeypatch.setattr(acp_client, "require_acp_sdk", lambda: None)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", reached)
    return calls


def _assert_acp_refused_before_spawn(
    cwd: Path,
    env: dict[str, str],
    *,
    agent: str,
) -> None:
    async def launch() -> None:
        await acp_client.spawn_acp_connection(
            sys.executable,
            [],
            agent=agent,
            session_id="credential-binding-test",
            cwd=str(cwd),
            env=env,
            context_mode=False,
        )

    try:
        asyncio.run(launch())
    except acp_client.AcpError as exc:
        assert "allowlist" in str(exc).lower() or "credential" in str(exc).lower()
    except SpawnReached:
        pytest.fail("restricted Grok credentials reached ACP subprocess spawn")
    else:
        pytest.fail("restricted Grok credentials were admitted")


def test_acp_uses_credential_identity_instead_of_ledger_name(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    restricted_home = _make_grok_account(isolated_grok, "restricted")
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    monkeypatch.setattr(
        dispatch,
        "_find_dispatch_record",
        lambda _dispatch_id: {"effective_account": "public"},
    )
    calls = _intercept_spawn(monkeypatch)

    _assert_acp_refused_before_spawn(
        private,
        {
            "HOME": str(restricted_home),
            "GOALFLIGHT_DISPATCH_ID": "ledger-says-public",
        },
        agent="grok-code",
    )

    assert calls == []


def test_acp_refuses_unrecognised_copied_grok_home_when_restrictions_exist(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    restricted_home = _make_grok_account(isolated_grok, "restricted")
    copied_home = tmp_path / "copied-home"
    shutil.copytree(restricted_home, copied_home)
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    calls = _intercept_spawn(monkeypatch)

    _assert_acp_refused_before_spawn(
        private,
        {"HOME": str(copied_home)},
        agent="grok-code",
    )

    assert calls == []


def test_acp_unknown_agent_label_refuses_grok_credentials_with_restrictions(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    restricted_home = _make_grok_account(isolated_grok, "restricted")
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    calls = _intercept_spawn(monkeypatch)

    _assert_acp_refused_before_spawn(
        private,
        {"HOME": str(restricted_home)},
        agent="unknown-agent",
    )

    assert calls == []


def test_acp_raw_command_uses_grok_credential_env_over_codex_label(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    restricted_home = _make_grok_account(isolated_grok, "restricted")
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    calls = _intercept_spawn(monkeypatch)

    _assert_acp_refused_before_spawn(
        private,
        {"HOME": str(restricted_home)},
        agent="codex-acp",
    )

    assert calls == []


@pytest.mark.parametrize("credential_key", ["GROK_API_KEY", "XAI_API_KEY"])
def test_acp_raw_grok_api_key_is_not_ignored_under_codex_label(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    credential_key: str,
) -> None:
    monkeypatch.delenv("GROK_API_KEY", raising=False)
    monkeypatch.delenv("XAI_API_KEY", raising=False)
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    calls = _intercept_spawn(monkeypatch)

    _assert_acp_refused_before_spawn(
        private,
        {"HOME": str(isolated_grok), credential_key: "raw-grok-credential"},
        agent="codex-acp",
    )

    assert calls == []


@pytest.mark.parametrize("operation", ["new_session", "load_session"])
def test_acp_session_cwd_change_rechecks_bound_grok_account(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    operation: str,
) -> None:
    restricted_home = _make_grok_account(isolated_grok, "restricted")
    approved = _repo(tmp_path / "approved")
    private = _repo(tmp_path / "private")
    _set_restrictions(monkeypatch, {"restricted": [str(approved)]})
    monkeypatch.setattr(acp_client, "require_acp_sdk", lambda: None)
    provider_calls: list[tuple] = []

    class Provider:
        async def new_session(self, **kwargs):
            provider_calls.append(("new_session", kwargs))
            return SimpleNamespace(session_id="provider-session")

        async def load_session(self, **kwargs):
            provider_calls.append(("load_session", kwargs))
            return SimpleNamespace(session_id=kwargs["session_id"])

    connection = SimpleNamespace(
        conn=Provider(),
        cwd=str(approved),
        agent="grok-code",
        _credential_env={"HOME": str(restricted_home)},
    )
    connection._recheck_grok_binding = lambda cwd: acp_client.GoalflightAcpConnection._recheck_grok_binding(
        connection, cwd
    )
    method = (
        acp_client.GoalflightAcpConnection.new_session
        if operation == "new_session"
        else acp_client.GoalflightAcpConnection.load_session
    )

    with pytest.raises(acp_client.AcpError, match="allowlist"):
        if operation == "new_session":
            asyncio.run(method(connection, str(private)))
        else:
            asyncio.run(method(connection, "prior-session", str(private)))

    assert provider_calls == []
    assert connection.cwd == str(approved)


def test_config_load_rejects_codex_project_restrictions(
    isolated_grok: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    path = tmp_path / "capacity.local.json"
    path.write_text(
        json.dumps({"account_project_allowlist": {"codex": {"restricted": []}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)

    refused = False
    try:
        limits.load_local_overrides(path)
    except ValueError:
        refused = True
    else:
        refused = limits.local_overrides_load_error() is not None

    assert refused, "Codex restrictions must fail at config load"
