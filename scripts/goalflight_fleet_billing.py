#!/usr/bin/env python3
"""Billing account link/unlink and auth probes for fleet dispatch (Track A goal 8)."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any, Callable

import goalflight_fleet_ssh as fleet_ssh

AUTH_PROBE_SCHEMA = "goalflight.fleet.auth-probe.v1"
ProbeRunner = Callable[[list[str]], tuple[int, str, str]]
INCONCLUSIVE_STATUS = "inconclusive"
# Max age of a cached auth probe the dispatch gate will trust before re-probing live.
# Kept short: a stale GREEN would pass a since-revoked token, and a stale RED would block a
# now-valid one (observed: a 6h-old pre-token RED blocked a valid claude-acp dispatch).
AUTH_PROBE_TTL_S = 900

PROVIDER_BY_ACCOUNT: dict[str, str] = {
    "openai": "openai",
    "anthropic": "anthropic-session",
    "anthropic-session": "anthropic-session",
    "grok": "grok",
    "cursor": "cursor",
}

LOCAL_PROBE_ARGV: dict[str, list[str]] = {
    # Do not use `codex login status`: it can be satisfied by cached identity.
    "openai": ["codex", "debug", "models"],
    "anthropic-session": ["claude", "auth", "status", "--json"],
    "grok": [
        "sh",
        "-lc",
        'test -s "${HOME}/.grok/auth.json" && echo logged_in',
    ],
    "cursor": ["cursor-agent", "status"],
}

TOOLING_FAILURE_EXIT_CODES = {126, 127}
TOOLING_FAILURE_RE = re.compile(
    r"(command not found|not found:|no such file or directory|can't open file|"
    r"bare-python-not-found|probe_failed|transient|temporar|timeout|connection refused|"
    r"permission denied \(publickey\)|ssh:)",
    re.I,
)
AUTH_DENIED_RE = re.compile(
    r"(not logged[_ -]?in|not authenticated|unauthenticated|authentication required|"
    r"login required|please log (?:out and )?sign in again|please log in again|"
    r"no api key|invalid api key|expired credential|expired token|token expired|"
    r"refresh_token_invalidated|token_invalidated|revoked|\b401\b|not authorized|unauthorized)",
    re.I,
)

KEYCHAIN_LOCKED_RE = re.compile(r"keychain.*locked", re.I)
CURSOR_AUTH_NEGATIVE_RE = re.compile(
    r"not logged in|not authenticated|login required|please log in",
    re.I,
)
CURSOR_AUTH_POSITIVE_RE = re.compile(
    r"logged in as|login successful|✓ logged in",
    re.I,
)
OPENAI_AUTH_POSITIVE_RE = re.compile(
    r'("models"\s*:\s*\[\s*(?:\{|")|\bavailable models\b|^\s*[-*]?\s*(?:(?:gpt|o[0-9])[\w.-]*|codex-[\w.-]*)\b)',
    re.I | re.M,
)


class DispatchAuthError(Exception):
    def __init__(self, message: str, *, auth_probe: str = "red") -> None:
        self.auth_probe = auth_probe
        super().__init__(message)


def invalid_token_message(account_key: str, node_id: str) -> str:
    return f"account {account_key} on node {node_id} has an invalid/revoked token; re-login required"


def stale_probe_membership_message(account_key: str, node_id: str) -> str:
    return (
        f"account {account_key} is not a current linked member of node {node_id}; "
        "run `account link`; stale green probe does not authorize dispatch"
    )


def _recorded_owner_controller_id(node: dict[str, Any], account_key: str) -> str | None:
    owners = node.get("billing_account_owners")
    if not isinstance(owners, dict):
        return None
    raw = owners.get(account_key)
    if isinstance(raw, dict):
        raw = raw.get("controller_id") or raw.get("owner_controller_id")
    if raw:
        return str(raw)
    return None


def default_runner(argv: list[str]) -> tuple[int, str, str]:
    import os

    try:
        env = os.environ.copy()
        home = Path.home()
        extra = os.pathsep.join(
            [
                str(home / ".local/bin"),
                str(home / ".grok/bin"),
                "/opt/homebrew/bin",
                "/usr/local/bin",
            ]
        )
        if extra not in env.get("PATH", ""):
            env["PATH"] = f"{extra}:{env.get('PATH', '')}"
        proc = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
            check=False,
            env=env,
        )
        return proc.returncode, proc.stdout or "", proc.stderr or ""
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 127, "", str(exc)


def provider_for_account(account_key: str, billing_doc: dict | None) -> str:
    if billing_doc:
        for account in billing_doc.get("accounts") or []:
            if isinstance(account, dict) and account.get("account_key") == account_key:
                provider = account.get("provider")
                if isinstance(provider, str) and provider:
                    return provider
    prefix = account_key.split("/", 1)[0]
    return PROVIDER_BY_ACCOUNT.get(prefix, prefix)


def probe_argv(provider: str) -> list[str]:
    if provider not in LOCAL_PROBE_ARGV:
        raise ValueError(f"no auth probe configured for provider: {provider}")
    return list(LOCAL_PROBE_ARGV[provider])


def is_inconclusive_probe(payload: dict[str, Any] | None) -> bool:
    return str((payload or {}).get("status") or "") == INCONCLUSIVE_STATUS


def _non_auth_probe_failure(exit_code: int, stdout: str, stderr: str) -> bool:
    combined = f"{stdout}\n{stderr}"
    return exit_code in TOOLING_FAILURE_EXIT_CODES or bool(TOOLING_FAILURE_RE.search(combined))


def _failed_probe_status(exit_code: int, stdout: str, stderr: str) -> str:
    combined = f"{stdout}\n{stderr}"
    if AUTH_DENIED_RE.search(combined):
        return "red"
    if _non_auth_probe_failure(exit_code, stdout, stderr):
        return INCONCLUSIVE_STATUS
    return INCONCLUSIVE_STATUS


def _openai_auth_positive(stdout: str, stderr: str) -> bool:
    combined = f"{stdout}\n{stderr}"
    try:
        payload = json.loads(stdout or "{}")
    except json.JSONDecodeError:
        payload = None
    if isinstance(payload, dict):
        models = payload.get("models")
        if isinstance(models, list) and models:
            return True
    return bool(OPENAI_AUTH_POSITIVE_RE.search(combined))


def _anthropic_auth_status(stdout: str) -> str | None:
    try:
        payload = json.loads(stdout or "{}")
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    logged_in = payload.get("loggedIn")
    if logged_in is True:
        return "green"
    if logged_in is False:
        return "red"
    return None


def interpret_auth_probe(provider: str, exit_code: int, stdout: str, stderr: str) -> str:
    combined = f"{stdout}\n{stderr}"
    if provider == "openai":
        if AUTH_DENIED_RE.search(combined):
            return "red"
        if exit_code == 0 and _openai_auth_positive(stdout, stderr):
            return "green"
        if exit_code == 0:
            return INCONCLUSIVE_STATUS
        return _failed_probe_status(exit_code, stdout, stderr)
    if provider == "anthropic-session":
        auth_status = _anthropic_auth_status(stdout)
        if auth_status is not None:
            if auth_status == "green" and AUTH_DENIED_RE.search(stderr):
                return "red"
            return auth_status
        if AUTH_DENIED_RE.search(combined):
            return "red"
        if exit_code == 0:
            return INCONCLUSIVE_STATUS
        return _failed_probe_status(exit_code, stdout, stderr)
    if provider == "grok":
        if exit_code == 0 and re.search(r"logged_in", combined, re.I):
            return "green"
        if exit_code == 1:
            return "red"
        if _non_auth_probe_failure(exit_code, stdout, stderr):
            return INCONCLUSIVE_STATUS
        return "red"
    if provider == "cursor":
        if KEYCHAIN_LOCKED_RE.search(combined):
            return "yellow"
        if CURSOR_AUTH_NEGATIVE_RE.search(combined):
            return "red"
        if exit_code == 0 and CURSOR_AUTH_POSITIVE_RE.search(combined):
            return "green"
        return _failed_probe_status(exit_code, stdout, stderr)
    return "green" if exit_code == 0 else _failed_probe_status(exit_code, stdout, stderr)


def run_local_auth_probe(
    account_key: str,
    billing_doc: dict | None,
    *,
    runner: ProbeRunner | None = None,
    iso_now: str | None = None,
) -> dict[str, Any]:
    import goalflight_fleet_store as fleet

    runner = runner or default_runner
    iso_now = iso_now or fleet.iso()
    provider = provider_for_account(account_key, billing_doc)
    argv = probe_argv(provider)
    exit_code, stdout, stderr = runner(argv)
    status = interpret_auth_probe(provider, exit_code, stdout, stderr)
    return {
        "schema": AUTH_PROBE_SCHEMA,
        "account_key": account_key,
        "provider": provider,
        "status": status,
        "exit_code": exit_code,
        "stdout_tail": stdout.strip()[-400:],
        "stderr_tail": stderr.strip()[-400:],
        "probed_at": iso_now,
        "mode": "local",
    }


def probe_artifact_path(fleet_dir: Path, node_id: str, account_key: str) -> Path:
    safe_node = node_id.replace("/", "__")
    safe_account = account_key.replace("/", "__")
    return fleet_dir / "probes" / f"{safe_node}__{safe_account}.json"


def write_probe_artifact(fleet_dir: Path, node_id: str, payload: dict[str, Any]) -> Path:
    fleet_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = probe_artifact_path(fleet_dir, node_id, str(payload["account_key"]))
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    enriched = dict(payload)
    enriched["node_id"] = node_id
    path.write_text(json.dumps(enriched, indent=2) + "\n")
    return path


def read_probe_artifact(fleet_dir: Path, node_id: str, account_key: str) -> dict[str, Any] | None:
    path = probe_artifact_path(fleet_dir, node_id, account_key)
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return None


def probe_is_fresh(payload: dict[str, Any] | None, ttl_s: int) -> bool:
    """True iff the probe artifact's ``probed_at`` is within ``ttl_s`` of now.

    A cached auth verdict can silently invert with age (token granted/revoked), so the
    dispatch gate must treat a stale artifact as "must re-probe" rather than trust it.
    Missing/unparseable ``probed_at`` is treated as stale (fail-closed -> re-probe).
    """
    import goalflight_fleet_store as fleet

    if not isinstance(payload, dict):
        return False
    probed = fleet.parse_iso(payload.get("probed_at"))
    if probed is None:
        return False
    try:
        return (fleet.utc_now() - probed).total_seconds() <= ttl_s
    except (TypeError, ValueError):
        return False  # tz-naive / uncomparable timestamp -> treat as stale (re-probe)


def _dispatch_node_entry(fleet_doc: Any, node_id: str, account_key: str) -> dict[str, Any]:
    if not isinstance(fleet_doc, dict):
        raise DispatchAuthError(
            f"fleet registry for node={node_id} account={account_key} is not a JSON object",
            auth_probe="red",
        )
    nodes = fleet_doc.get("nodes")
    if not isinstance(nodes, dict):
        raise DispatchAuthError(
            (
                f"fleet registry missing usable nodes object for node={node_id} account={account_key}; "
                "run fleet bootstrap/import or migrate the legacy fleet.json"
            ),
            auth_probe="red",
        )
    node = nodes.get(node_id)
    if not isinstance(node, dict):
        raise DispatchAuthError(
            f"unknown node {node_id}; account {account_key} is not dispatch-authorized",
            auth_probe="red",
        )
    billing_accounts = node.get("billing_accounts")
    if not isinstance(billing_accounts, list):
        raise DispatchAuthError(
            (
                f"fleet node {node_id} missing billing_accounts list for account {account_key}; "
                "run `account link` to refresh dispatch membership"
            ),
            auth_probe="red",
        )
    return node


def _remote_probe_payload_from_stdout(stdout: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(stdout or "{}")
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict) or payload.get("schema") != AUTH_PROBE_SCHEMA:
        return None
    return payload


def run_node_auth_probe(
    fleet_dir: Path,
    node_id: str,
    account_key: str,
    *,
    billing_doc: dict | None = None,
    runner: ProbeRunner | None = None,
    ssh_runner: ProbeRunner | None = None,
    iso_now: str | None = None,
    write_artifact: bool = True,
) -> dict[str, Any]:
    import goalflight_fleet_store as fleet

    iso_now = iso_now or fleet.iso()
    fleet_path = fleet_dir / "fleet.json"
    fleet_doc = fleet.read_json(fleet_path)
    node = (fleet_doc.get("nodes") or {}).get(node_id)
    if not isinstance(node, dict):
        raise ValueError(f"unknown node: {node_id}")
    if billing_doc is None:
        billing_path = fleet_dir / "billing-accounts.json"
        billing_doc = fleet.read_json(billing_path) if billing_path.exists() else None

    ssh_info = node.get("ssh") or {}
    alias = str(ssh_info.get("alias") or node_id)
    host = fleet_ssh.SshHostSpec(
        alias=alias,
        hostname=str(ssh_info.get("hostname") or alias),
        user=ssh_info.get("user"),
        port=ssh_info.get("port"),
        identity_file=ssh_info.get("identity_file"),
    )
    repo_root = str(node.get("repo_root") or "")
    if alias in {"localhost", "local"} or ssh_info.get("hostname") in {"localhost", "127.0.0.1"}:
        payload = run_local_auth_probe(account_key, billing_doc, runner=runner, iso_now=iso_now)
        payload["node_id"] = node_id
    else:
        provider = provider_for_account(account_key, billing_doc)
        remote = fleet_ssh.build_remote_command(
            "auth_probe",
            repo_root=repo_root,
            state_dir=str(node.get("state_dir") or "~/.goal-flight"),
            account_key=f"{provider}/{account_key}",
        )
        ssh_argv = fleet_ssh.build_ssh_command(
            host, remote, command_class="auth_probe", repo_root=repo_root
        )
        result = fleet_ssh.run_ssh(ssh_argv, runner=ssh_runner, dry_run=False)
        remote_payload = _remote_probe_payload_from_stdout(str(result.get("stdout") or ""))
        if remote_payload is not None:
            payload = remote_payload
        elif not result["ok"]:
            stderr = str(result.get("stderr") or "")
            if (
                fleet_ssh.VERSION_PREFLIGHT_ERROR in stderr
                or fleet_ssh.VERSION_PREFLIGHT_TIMEOUT_MARKER in stderr
            ):
                raise ValueError(stderr.strip())
            payload = {
                "schema": AUTH_PROBE_SCHEMA,
                "node_id": node_id,
                "account_key": account_key,
                "provider": provider,
                "status": INCONCLUSIVE_STATUS,
                "exit_code": result.get("exit_code", 1),
                "stderr_tail": str(result.get("stderr", ""))[-400:],
                "probed_at": iso_now,
                "mode": "remote",
                "failure_code": result.get("failure_code", "probe_failed"),
                "detail": "remote auth probe failed before returning an auth verdict",
            }
        else:
            payload = {
                "schema": AUTH_PROBE_SCHEMA,
                "node_id": node_id,
                "account_key": account_key,
                "provider": provider,
                "status": INCONCLUSIVE_STATUS,
                "probed_at": iso_now,
                "mode": "remote",
                "detail": "invalid probe JSON",
            }
        if remote_payload is not None:
            payload["account_key"] = account_key
            payload["provider"] = provider
        payload.setdefault("node_id", node_id)
        payload.setdefault("account_key", account_key)
        payload.setdefault("mode", "remote")
        payload.setdefault("probed_at", iso_now)

    if write_artifact:
        write_probe_artifact(fleet_dir, node_id, payload)
    return payload


def link_account_to_node(
    fleet_dir: Path,
    account_key: str,
    node_id: str,
    *,
    run_probe: bool = True,
    runner: ProbeRunner | None = None,
    ssh_runner: ProbeRunner | None = None,
    iso_now: str | None = None,
) -> dict[str, Any]:
    import goalflight_fleet_store as fleet
    import goalflight_fleet_schemas as schemas

    iso_now = iso_now or fleet.iso()
    fleet_path = fleet_dir / "fleet.json"
    billing_path = fleet_dir / "billing-accounts.json"
    with fleet.RegistryLock(fleet_dir):
        fleet_doc = fleet.read_json(fleet_path)
        billing_doc = fleet.read_json(billing_path)
        schemas.validate_fleet(fleet_doc)
        schemas.validate_billing_accounts(billing_doc)
        known = {
            str(item.get("account_key"))
            for item in (billing_doc.get("accounts") or [])
            if isinstance(item, dict) and item.get("account_key")
        }
        if account_key not in known:
            raise ValueError(f"unknown billing account_key: {account_key}")
        nodes = dict(fleet_doc.get("nodes") or {})
        node = nodes.get(node_id)
        if not isinstance(node, dict):
            raise ValueError(f"unknown node: {node_id}")
        linked = list(node.get("billing_accounts") or [])
        if account_key not in linked:
            linked.append(account_key)
        node["billing_accounts"] = linked
        existing_owners = node.get("billing_account_owners")
        owners = dict(existing_owners) if isinstance(existing_owners, dict) else {}
        owners[account_key] = str(fleet_doc.get("controller_id") or fleet.controller_id())
        node["billing_account_owners"] = owners
        nodes[node_id] = node
        fleet_doc["nodes"] = nodes
        schemas.validate_fleet(fleet_doc)
        fleet._atomic_write_json(fleet_path, fleet_doc)

    probe_payload = None
    if run_probe:
        probe_payload = run_node_auth_probe(
            fleet_dir,
            node_id,
            account_key,
            billing_doc=billing_doc,
            runner=runner,
            ssh_runner=ssh_runner,
            iso_now=iso_now,
        )
    return {"ok": True, "account_key": account_key, "node_id": node_id, "auth_probe": probe_payload}


def unlink_account_from_node(fleet_dir: Path, account_key: str, node_id: str) -> dict[str, Any]:
    import goalflight_fleet_store as fleet
    import goalflight_fleet_schemas as schemas

    fleet_path = fleet_dir / "fleet.json"
    with fleet.RegistryLock(fleet_dir):
        fleet_doc = fleet.read_json(fleet_path)
        schemas.validate_fleet(fleet_doc)
        nodes = dict(fleet_doc.get("nodes") or {})
        node = nodes.get(node_id)
        if not isinstance(node, dict):
            raise ValueError(f"unknown node: {node_id}")
        linked = [key for key in (node.get("billing_accounts") or []) if key != account_key]
        node["billing_accounts"] = linked
        existing_owners = node.get("billing_account_owners")
        owners = dict(existing_owners) if isinstance(existing_owners, dict) else {}
        owners.pop(account_key, None)
        if owners:
            node["billing_account_owners"] = owners
        else:
            node.pop("billing_account_owners", None)
        nodes[node_id] = node
        fleet_doc["nodes"] = nodes
        schemas.validate_fleet(fleet_doc)
        fleet._atomic_write_json(fleet_path, fleet_doc)
    artifact = probe_artifact_path(fleet_dir, node_id, account_key)
    if artifact.exists():
        artifact.unlink()
    return {"ok": True, "account_key": account_key, "node_id": node_id}


def fleet_auth_doctor(
    fleet_dir: Path,
    *,
    refresh: bool = False,
    runner: ProbeRunner | None = None,
    ssh_runner: ProbeRunner | None = None,
) -> dict[str, Any]:
    import goalflight_fleet_store as fleet

    fleet_path = fleet_dir / "fleet.json"
    if not fleet_path.exists():
        return {"available": False, "reason": "fleet store missing", "nodes": []}
    fleet_doc = fleet.read_json(fleet_path)
    nodes_out: list[dict[str, Any]] = []
    for node_id, node in sorted((fleet_doc.get("nodes") or {}).items()):
        if not isinstance(node, dict):
            continue
        accounts_out: list[dict[str, Any]] = []
        for account_key in node.get("billing_accounts") or []:
            payload = read_probe_artifact(fleet_dir, node_id, str(account_key))
            if refresh or payload is None or is_inconclusive_probe(payload):
                payload = run_node_auth_probe(
                    fleet_dir,
                    node_id,
                    str(account_key),
                    runner=runner,
                    ssh_runner=ssh_runner,
                    write_artifact=True,
                )
            accounts_out.append(
                {
                    "account_key": account_key,
                    "auth_probe": payload.get("status", "red"),
                    "provider": payload.get("provider"),
                    "probed_at": payload.get("probed_at"),
                    "probe_path": str(probe_artifact_path(fleet_dir, node_id, str(account_key))),
                }
            )
        nodes_out.append({"node_id": node_id, "accounts": accounts_out})
    return {
        "available": True,
        "fleet_dir": str(fleet_dir),
        "nodes": nodes_out,
    }


def _run_reprobe(
    reprobe_fn: Callable[..., dict[str, Any]],
    fleet_dir: Path,
    node_id: str,
    account_key: str,
) -> dict[str, Any]:
    """Run a live auth re-probe, normalizing any failure to a red DispatchAuthError.

    A re-probe that raises (unknown node, SSH error, ...) must surface as a clean auth
    block, not an uncaught traceback through the dispatch gate.
    """
    try:
        return reprobe_fn(fleet_dir, node_id, account_key, write_artifact=True)
    except DispatchAuthError:
        raise
    except Exception as exc:  # normalize ANY probe failure to a red gate
        raise DispatchAuthError(
            f"auth re-probe failed for node={node_id} account={account_key}: {exc}",
            auth_probe="red",
        ) from exc


def assert_dispatch_auth(
    fleet_dir: Path,
    node_id: str,
    account_key: str,
    *,
    ttl_s: int = AUTH_PROBE_TTL_S,
    reprobe: Callable[..., dict[str, Any]] | None = None,
) -> None:
    import goalflight_fleet_store as fleet
    import goalflight_fleet_schemas as schemas

    fleet_path = fleet_dir / "fleet.json"
    with fleet.RegistryLock(fleet_dir):
        if not fleet_path.exists():
            raise DispatchAuthError(
                f"missing fleet registry for node={node_id} account={account_key}",
                auth_probe="red",
            )
        fleet_doc = fleet.read_json(fleet_path)
        try:
            schemas.validate_fleet(fleet_doc)
        except schemas.SchemaError:
            pass
        node = _dispatch_node_entry(fleet_doc, node_id, account_key)
        linked = {str(item) for item in (node.get("billing_accounts") or [])}
        if account_key not in linked:
            raise DispatchAuthError(
                stale_probe_membership_message(account_key, node_id),
                auth_probe="red",
            )

        owner_controller_id = _recorded_owner_controller_id(node, account_key)
        fleet_controller_id = fleet_doc.get("controller_id")
        if owner_controller_id and not fleet_controller_id:
            raise DispatchAuthError(
                (
                    f"account {account_key} on node {node_id} has recorded owner "
                    f"{owner_controller_id}, but fleet controller_id is missing; run `account link`"
                ),
                auth_probe="red",
            )
        if owner_controller_id and str(fleet_controller_id) != owner_controller_id:
            raise DispatchAuthError(
                (
                    f"account {account_key} on node {node_id} is linked to controller "
                    f"{owner_controller_id}, not fleet controller {fleet_controller_id}; "
                    "run `account link` to refresh membership"
                ),
                auth_probe="red",
            )

        payload = read_probe_artifact(fleet_dir, node_id, account_key)
        if payload is None or not probe_is_fresh(payload, ttl_s):
            # Stale/missing cached probe must not decide auth: a stale RED would block a
            # now-valid token, a stale GREEN would pass a since-revoked one. Re-probe live and
            # decide on the fresh result. The default (real-SSH) re-probe runs ONLY when
            # GOALFLIGHT_LIVE_SSH=1, so a non-live --exec never SSHes before
            # assert_live_ssh_opt_in refuses it (an injected reprobe -- tests -- always runs;
            # a non-live --exec is refused downstream regardless, so the cached verdict is moot).
            reprobe_fn = reprobe
            if reprobe_fn is None and os.environ.get("GOALFLIGHT_LIVE_SSH") == "1":
                reprobe_fn = run_node_auth_probe
            if reprobe_fn is not None:
                payload = _run_reprobe(reprobe_fn, fleet_dir, node_id, account_key)
        status = str((payload or {}).get("status") or "red")
        if status != "green":
            if status == "red":
                raise DispatchAuthError(
                    invalid_token_message(account_key, node_id),
                    auth_probe=status,
                )
            raise DispatchAuthError(
                f"auth probe {status} for node={node_id} account={account_key}",
                auth_probe=status,
            )


def cmd_account_link(args) -> int:
    import goalflight_fleet_store as fleet

    try:
        result = link_account_to_node(
            args.fleet_dir,
            args.account_key,
            args.node,
            run_probe=not args.skip_probe,
        )
    except ValueError as exc:
        print(str(exc), file=__import__("sys").stderr)
        return 1
    probe = result.get("auth_probe") or {}
    if probe.get("status") == "red":
        message = invalid_token_message(args.account_key, args.node)
        if args.json:
            failed = dict(result)
            failed["ok"] = False
            failed["error"] = message
            print(json.dumps(failed, indent=2))
        else:
            print(message, file=__import__("sys").stderr)
        return 1
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"linked {args.account_key} -> {args.node} auth_probe={probe.get('status', 'skipped')}")
    return 0


def cmd_account_unlink(args) -> int:
    try:
        result = unlink_account_from_node(args.fleet_dir, args.account_key, args.node)
    except ValueError as exc:
        print(str(exc), file=__import__("sys").stderr)
        return 1
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"unlinked {args.account_key} from {args.node}")
    return 0


def cmd_probe(args) -> int:
    import goalflight_fleet_store as fleet

    billing_path = args.fleet_dir / "billing-accounts.json"
    billing_doc = fleet.read_json(billing_path) if billing_path.exists() else None
    if args.node:
        payload = run_node_auth_probe(
            args.fleet_dir,
            args.node,
            args.account_key,
            billing_doc=billing_doc,
        )
    else:
        payload = run_local_auth_probe(args.account_key, billing_doc)
    print(json.dumps(payload, indent=2))
    return 0 if payload.get("status") == "green" else 1


def main(argv: list[str] | None = None) -> int:
    import argparse
    import goalflight_fleet_store as fleet

    parser = argparse.ArgumentParser(description="Fleet billing auth probes")
    parser.add_argument("--fleet-dir", type=Path, default=fleet.default_fleet_dir())
    sub = parser.add_subparsers(dest="cmd", required=True)

    probe = sub.add_parser("probe")
    probe.add_argument("--account-key", required=True)
    probe.add_argument("--node")
    probe.set_defaults(func=cmd_probe)

    link = sub.add_parser("link")
    link.add_argument("--account-key", required=True)
    link.add_argument("--node", required=True)
    link.add_argument("--skip-probe", action="store_true")
    link.add_argument("--json", action="store_true")
    link.set_defaults(func=cmd_account_link)

    unlink = sub.add_parser("unlink")
    unlink.add_argument("--account-key", required=True)
    unlink.add_argument("--node", required=True)
    unlink.add_argument("--json", action="store_true")
    unlink.set_defaults(func=cmd_account_unlink)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
