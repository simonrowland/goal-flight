#!/usr/bin/env python3
"""Remote fleet helper: detach the node-local Goal Flight dispatcher.

This script is intentionally small and argv-shaped so fleet SSH can allowlist it
without allowing arbitrary shell fragments. The remote node runs this helper; it
starts that node's own ``goalflight_dispatch.py`` in a new session with stdout
and stderr redirected to files, then returns a launch receipt immediately.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import goalflight_dispatch_states as dispatch_states
import goalflight_dispatch_paths
import goalflight_ledger
import goalflight_worktree_pool
from goalflight_liveness import reset_status_lineage

ENV_ALLOW_EXACT = frozenset(
    {
        # Remote Claude workers are disabled by owner policy. An export in a shell
        # startup file reaches every non-interactive SSH shell, so any `set` or `env`
        # there prints the credential. Re-enabling needs a launcher that reads the
        # secret from a mode-0600 file at spawn time and applies it only to the
        # `claude` exec's environment, never exporting it into the worker shell. That
        # launcher is not built here.
        # Keep this exact-key allow-list entry; never ferry other CLAUDE_CODE_* config
        # that could alter worker behavior. Never serialized to a marker/receipt/log.
        "CLAUDE_CODE_OAUTH_TOKEN",
        "CODEX_HOME",
        "HOME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "LOGNAME",
        "PATH",
        "SHELL",
        "TEMP",
        "TERM",
        "TMP",
        "TMPDIR",
        "USER",
        "XDG_CACHE_HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
    }
)
ENV_ALLOW_PREFIXES = (
    "ANTHROPIC_",
    "CODEX_",
    "CURSOR_",
    "GOALFLIGHT_",
    "GROK_",
    "LC_",
    "OPENAI_",
    "XDG_",
)
ENV_DENY_EXACT = frozenset({"SSH_AUTH_SOCK", "GPG_AGENT_INFO"})
ENV_DENY_SUBSTRINGS = ("AUTH_SOCK", "AGENT_SOCK", "SSH_AGENT")
MARKER_SCHEMA = "goalflight.fleet.launch_marker.v1"
RECOVERY_LOCK_SCHEMA = "goalflight.fleet.launch_recovery_lock.v1"
RECOVERY_LOCK_TTL_SECONDS = 60 * 60
LAUNCHING_NO_PID_RECOVERY_SECONDS = 10 * 60
NO_WORKER_PROOF_STATES = frozenset(
    {
        "prompt_write_failed",
        "spawn_failed",
        "exited_before_receipt",
    }
)
TERMINAL_NO_WORKER_STATES = dispatch_states.TERMINAL_STATES | {"watcher_stopped"}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _decode_b64(value: str) -> str:
    return base64.b64decode(value.encode("ascii")).decode("utf-8")


def _process_identity(pid: int) -> dict[str, Any] | None:
    try:
        import goalflight_ledger

        return goalflight_ledger.process_identity(pid)
    except Exception:
        return None


def _process_identity_after_spawn(pid: int) -> dict[str, Any] | None:
    for attempt in range(2):
        identity = _process_identity(pid)
        if identity is not None or attempt == 1:
            return identity
    return None


def _sanitized_env(source: dict[str, str]) -> dict[str, str]:
    env: dict[str, str] = {}
    for key, value in source.items():
        if key in ENV_DENY_EXACT or any(part in key for part in ENV_DENY_SUBSTRINGS):
            continue
        if key in ENV_ALLOW_EXACT or any(key.startswith(prefix) for prefix in ENV_ALLOW_PREFIXES):
            env[key] = value
    return env


def _ensure_local_bin_on_path(env: dict[str, str]) -> None:
    """Prepend ~/.local/bin to PATH in-place so a detached worker can find its shims.

    A non-login ``ssh host cmd`` invocation does not source ``~/.zprofile``, so the
    node-side PATH can omit ``~/.local/bin`` where ``setup_worker_path`` installs the
    agent shims -- notably ``claude``, which the claude-code-cli-acp ACP shim must
    exec. Without this, claude-acp on a non-sandboxed node clears pty allocation and
    then fails with ``-32603 "spawn claude pty"``. HOME is allow-listed by
    ``_sanitized_env``, so it reflects the node's home.
    """
    home = env.get("HOME")
    if not home:
        return
    local_bin = f"{home}/.local/bin"
    path = env.get("PATH", "")
    if local_bin in path.split(os.pathsep):
        return
    env["PATH"] = f"{local_bin}{os.pathsep}{path}" if path else local_bin


def _local_account_name(account: object) -> str | None:
    """Translate a fleet billing key into the node-local account name."""
    value = str(account or "").strip()
    if not value:
        return None
    if "/" not in value:
        return value
    provider, separator, local_name = value.partition("/")
    if provider == "openai" and separator and local_name and "/" not in local_name:
        return local_name
    raise ValueError(
        f"fleet account {value!r} cannot be forwarded as a local account; "
        "expected a bare account name or openai/<name>"
    )


def _dispatch_dir(state_dir: Path, dispatch_id: str) -> Path:
    return state_dir / "dispatches" / dispatch_id


def _receipt_path(state_dir: Path, dispatch_id: str) -> Path:
    return _dispatch_dir(state_dir, dispatch_id) / "launch_receipt.json"


def _launch_marker_path(state_dir: Path, dispatch_id: str) -> Path:
    return _dispatch_dir(state_dir, dispatch_id) / "launch_marker.json"


def _recovery_lock_path(state_dir: Path, dispatch_id: str) -> Path:
    return _dispatch_dir(state_dir, dispatch_id) / "launch_recovery.lock"


def _load_json(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _create_json_exclusive(path: Path, payload: dict[str, Any]) -> bool:
    try:
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(payload, sort_keys=True) + "\n")
    return True


def _current_launcher_identity() -> dict[str, Any]:
    pid = os.getpid()
    identity = _process_identity(pid)
    if isinstance(identity, dict):
        return {**identity, "pid": pid}
    return {"pid": pid}


def _recovery_lock_payload(args: argparse.Namespace, proof_reason: str) -> dict[str, Any]:
    return {
        "schema": RECOVERY_LOCK_SCHEMA,
        "dispatch_id": args.dispatch_id,
        "node_id": args.node_id,
        "no_worker_proof": proof_reason,
        "launcher_pid": os.getpid(),
        "launcher_identity": _current_launcher_identity(),
        "created_at": _utc_now(),
    }


def _remove_file(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def _prompt_sha256(prompt_text: str) -> str:
    return hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()


def _marker_base(
    args: argparse.Namespace,
    state_dir: Path,
    status_json: Path,
    prompt_path: Path,
    log_path: Path,
    *,
    prompt_sha256: str,
    state: str,
) -> dict[str, Any]:
    return {
        "schema": MARKER_SCHEMA,
        "dispatch_id": args.dispatch_id,
        "node_id": args.node_id,
        "state": state,
        "remote_state_dir": str(state_dir),
        "remote_status_path": str(status_json),
        "prompt_path": str(prompt_path),
        "prompt_sha256": prompt_sha256,
        "launcher_log_path": str(log_path),
        "worktree_base_sha": getattr(args, "base_sha", ""),
        "updated_at": _utc_now(),
    }


def _update_launch_marker(marker_path: Path, updates: dict[str, Any]) -> None:
    payload = _load_json(marker_path) or {}
    payload.update(updates)
    payload.setdefault("schema", MARKER_SCHEMA)
    payload["updated_at"] = _utc_now()
    _atomic_write_json(marker_path, payload)


def _recorded_worker_live(pid_raw: Any, identity: Any) -> tuple[bool | None, str]:
    try:
        pid = int(pid_raw)
    except (TypeError, ValueError):
        return None, "no_pid"
    current = _process_identity(pid)
    if current is None:
        return False, "dead"
    if not isinstance(identity, dict) or not identity.get("start_token"):
        return None, "identity_missing"
    matched, reason = goalflight_ledger.compare_process_identities(pid, identity, current)
    if reason == "identity_indeterminate":
        return None, reason
    return matched, reason


def _receipt_live_identity(receipt: dict[str, Any]) -> dict[str, Any] | None:
    pid_raw = receipt.get("remote_pid") or receipt.get("worker_pid") or receipt.get("pid")
    try:
        pid = int(pid_raw)
    except (TypeError, ValueError):
        return None
    current = _process_identity(pid)
    if current is None:
        return None
    recorded = receipt.get("remote_identity") or receipt.get("worker_identity") or receipt.get("expected_worker_identity")
    remote_lstart = receipt.get("remote_lstart")
    if not isinstance(recorded, dict) or not recorded.get("start_token"):
        return None
    if remote_lstart and not recorded.get("lstart"):
        recorded = {**recorded, "lstart": remote_lstart}
    if isinstance(recorded, dict):
        matched, reason = goalflight_ledger.compare_process_identities(
            pid, recorded, current
        )
        if not matched or reason == "identity_indeterminate":
            return None
    return current


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _payload_timestamp(payload: dict[str, Any] | None) -> datetime | None:
    if not payload:
        return None
    return _parse_utc_timestamp(payload.get("updated_at") or payload.get("created_at"))


def _marker_timestamp(marker: dict[str, Any] | None, marker_path: Path | None = None) -> datetime | None:
    timestamp = _payload_timestamp(marker)
    if timestamp is not None:
        return timestamp
    if marker_path is None:
        return None
    try:
        return datetime.fromtimestamp(marker_path.stat().st_mtime, timezone.utc)
    except OSError:
        return None


def _recovery_lock_stale(path: Path, payload: dict[str, Any]) -> tuple[bool, str]:
    now = datetime.now(timezone.utc)
    created = _parse_utc_timestamp(payload.get("created_at"))
    source = "created_at"
    if created is None:
        source = "mtime"
        try:
            created = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        except OSError:
            return False, "timestamp_unavailable"
    age_s = max(0.0, (now - created).total_seconds())
    if age_s >= RECOVERY_LOCK_TTL_SECONDS:
        return True, f"stale_{source}"
    return False, f"fresh_{source}"


def _recovery_lock_owner_live(payload: dict[str, Any]) -> tuple[bool | None, str]:
    pid_raw = payload.get("launcher_pid") or payload.get("owner_pid") or payload.get("pid")
    identity = (
        payload.get("launcher_identity")
        or payload.get("owner_identity")
        or payload.get("identity")
    )
    try:
        int(pid_raw)
    except (TypeError, ValueError):
        return None, "no_pid"
    if not isinstance(identity, dict) or not identity.get("start_token"):
        return None, "identity_missing"
    return _recorded_worker_live(pid_raw, identity)


def _reclaim_recovery_lock_if_allowed(path: Path) -> tuple[bool, str]:
    try:
        observed = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return True, "lock_missing"
    except OSError as exc:
        return False, f"lock_unreadable:{exc.__class__.__name__}"

    try:
        parsed = json.loads(observed)
    except json.JSONDecodeError:
        parsed = {}
    payload = parsed if isinstance(parsed, dict) else {}

    live, live_reason = _recovery_lock_owner_live(payload)
    _, stale_reason = _recovery_lock_stale(path, payload)
    if live is True:
        return False, "owner_live"
    if live is False:
        reclaim_reason = f"owner_{live_reason}"
    else:
        return False, f"owner_{live_reason}_{stale_reason}"

    try:
        current = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return True, "lock_missing_after_check"
    except OSError as exc:
        return False, f"lock_recheck_failed:{exc.__class__.__name__}"
    if current != observed:
        return False, "lock_changed_during_reclaim"
    try:
        path.unlink()
    except FileNotFoundError:
        return True, "lock_missing_after_check"
    except OSError as exc:
        return False, f"lock_unlink_failed:{exc.__class__.__name__}"
    return True, reclaim_reason


def _acquire_recovery_lock(
    path: Path,
    args: argparse.Namespace,
    proof_reason: str,
) -> tuple[bool, str]:
    payload = _recovery_lock_payload(args, proof_reason)
    acquired = _create_json_exclusive(path, payload)
    if acquired:
        return True, ""
    reclaimed, reclaim_reason = _reclaim_recovery_lock_if_allowed(path)
    if not reclaimed:
        return False, ""
    payload["reclaimed_lock_reason"] = reclaim_reason
    payload["reclaimed_at"] = _utc_now()
    return _create_json_exclusive(path, payload), reclaim_reason


def _status_no_worker_proof(status_json: Path) -> tuple[bool, str]:
    payload = _load_json(status_json)
    if not payload:
        return False, "status_missing"
    pid_raw = payload.get("worker_pid") or payload.get("pid")
    identity = payload.get("worker_identity") or payload.get("expected_worker_identity")
    live, reason = _recorded_worker_live(pid_raw, identity)
    if live is False:
        return True, f"status_worker_{reason}"
    if live is True:
        return False, "status_worker_live"
    state = str(payload.get("state") or "")
    if payload.get("worker_alive") is False and state in TERMINAL_NO_WORKER_STATES:
        return True, f"status_terminal_{state}"
    return False, reason


def _marker_no_worker_proof(marker: dict[str, Any] | None, marker_path: Path | None = None) -> tuple[bool, str]:
    if not marker:
        return False, "marker_missing"
    pid_raw = marker.get("remote_pid") or marker.get("worker_pid")
    identity = marker.get("remote_identity") or marker.get("worker_identity")
    live, reason = _recorded_worker_live(pid_raw, identity)
    if live is False:
        return True, f"marker_worker_{reason}"
    if live is True:
        return False, "marker_worker_live"
    state = str(marker.get("state") or "")
    if state in NO_WORKER_PROOF_STATES:
        return True, f"marker_state_{state}"
    if state in {"launching", "recovery_launching"}:
        updated = _marker_timestamp(marker, marker_path)
        if updated is not None:
            age_s = max(0.0, (datetime.now(timezone.utc) - updated).total_seconds())
            if age_s >= LAUNCHING_NO_PID_RECOVERY_SECONDS:
                return True, f"marker_state_{state}_no_pid_stale"
    return False, f"marker_{reason}"


def _fresh_launching_marker_refusal(
    status_json: Path,
    marker: dict[str, Any] | None,
    marker_path: Path | None = None,
) -> str | None:
    if not marker:
        return None
    state = str(marker.get("state") or "")
    if state not in {"launching", "recovery_launching"}:
        return None
    marker_ts = _marker_timestamp(marker, marker_path)
    if marker_ts is not None:
        status_ts = _payload_timestamp(_load_json(status_json))
        if status_ts is not None and status_ts > marker_ts:
            return None
        age_s = max(0.0, (datetime.now(timezone.utc) - marker_ts).total_seconds())
        if age_s >= LAUNCHING_NO_PID_RECOVERY_SECONDS:
            return None
    return f"marker_state_{state}_in_progress"


def _no_worker_proof(
    status_json: Path,
    marker: dict[str, Any] | None,
    marker_path: Path | None = None,
) -> tuple[bool, str]:
    marker_refusal = _fresh_launching_marker_refusal(status_json, marker, marker_path)
    if marker_refusal:
        return False, marker_refusal
    status_ok, status_reason = _status_no_worker_proof(status_json)
    if status_ok:
        return True, status_reason
    marker_ok, marker_reason = _marker_no_worker_proof(marker, marker_path)
    if marker_ok:
        return True, marker_reason
    return False, f"{status_reason};{marker_reason}"


def _warn_refuse_duplicate(reason: str) -> int:
    print(
        "WARN-REFUSE duplicate dispatch-id exists on node; "
        "receipt recovery requires controller launch_unconfirmed evidence "
        f"and no-worker proof ({reason})",
        file=sys.stderr,
    )
    return 17


def _receipt_from_status(args: argparse.Namespace, status_json: Path, state_dir: Path) -> dict[str, Any] | None:
    payload = _load_json(status_json)
    if not payload:
        return None
    pid_raw = payload.get("worker_pid") or payload.get("pid")
    try:
        pid = int(pid_raw)
    except (TypeError, ValueError):
        return None
    identity = payload.get("worker_identity") or payload.get("expected_worker_identity")
    receipt_probe = {"remote_pid": pid}
    if isinstance(identity, dict):
        receipt_probe["remote_identity"] = identity
    live_identity = _receipt_live_identity(receipt_probe)
    if live_identity is None:
        return None
    if not isinstance(identity, dict):
        identity = live_identity
    return {
        "schema": "goalflight.fleet.launch_receipt.v1",
        "dispatch_id": args.dispatch_id,
        "node_id": args.node_id,
        "remote_pid": pid,
        "remote_lstart": (identity or {}).get("lstart"),
        "remote_identity": identity,
        "remote_status_path": str(status_json),
        "remote_state_dir": str(state_dir),
        "prompt_path": str(_dispatch_dir(state_dir, args.dispatch_id) / "prompt.md"),
        "launcher_log_path": str(_dispatch_dir(state_dir, args.dispatch_id) / "dispatcher.log"),
        "started_at": str(payload.get("updated_at") or _utc_now()),
        "worktree_base_sha": getattr(args, "base_sha", ""),
        "worktree_path": payload.get("worktree_path") or payload.get("worker_cwd"),
        "reused": True,
        "reuse_source": "status_json",
    }


def _existing_receipt(args: argparse.Namespace, status_json: Path, state_dir: Path) -> dict[str, Any] | None:
    receipt_file = _receipt_path(state_dir, args.dispatch_id)
    receipt = _load_json(receipt_file)
    if receipt and receipt.get("dispatch_id") == args.dispatch_id:
        live_identity = _receipt_live_identity(receipt)
        if live_identity is None:
            return _receipt_from_status(args, status_json, state_dir)
        reused = dict(receipt)
        reused["remote_identity"] = live_identity
        reused["remote_lstart"] = live_identity.get("lstart")
        reused.setdefault("worktree_base_sha", getattr(args, "base_sha", ""))
        reused["reused"] = True
        reused["reuse_source"] = "launch_receipt"
        return reused
    return _receipt_from_status(args, status_json, state_dir)


def _launch(args: argparse.Namespace) -> int:
    try:
        local_account = _local_account_name(getattr(args, "account", None))
    except ValueError as exc:
        print(f"goalflight_fleet_launch_detached: {exc}", file=sys.stderr)
        return 64
    repo_root = Path(args.repo_root).expanduser()
    state_dir = Path(args.state_dir).expanduser()
    dispatch_dir = _dispatch_dir(state_dir, args.dispatch_id)
    dispatch_dir.mkdir(parents=True, exist_ok=True)
    prompt_path = dispatch_dir / "prompt.md"
    marker_path = _launch_marker_path(state_dir, args.dispatch_id)
    recovery_lock_path = _recovery_lock_path(state_dir, args.dispatch_id)

    status_json = Path(args.status_json).expanduser()
    status_json.parent.mkdir(parents=True, exist_ok=True)
    log_path = dispatch_dir / "dispatcher.log"
    prompt_text = _decode_b64(args.prompt_b64)
    prompt_digest = _prompt_sha256(prompt_text)

    existing_artifact = _receipt_path(state_dir, args.dispatch_id).exists() or status_json.exists()
    existing = _existing_receipt(args, status_json, state_dir)
    if existing:
        if not args.recover_unconfirmed:
            return _warn_refuse_duplicate("receipt_or_status_exists")
        existing["recovered"] = True
        print(json.dumps(existing, sort_keys=True))
        return 0
    if existing_artifact and not args.recover_unconfirmed:
        return _warn_refuse_duplicate("receipt_or_status_exists")

    marker_payload = _marker_base(
        args,
        state_dir,
        status_json,
        prompt_path,
        log_path,
        prompt_sha256=prompt_digest,
        state="launching",
    )
    marker_created = _create_json_exclusive(marker_path, marker_payload)
    recovery_lock_acquired = False
    recovery_lock_reclaim_reason = ""
    if marker_created and args.recover_unconfirmed and existing_artifact:
        proof_reason = "preexisting_artifact_no_live_receipt"
        recovery_lock_acquired, recovery_lock_reclaim_reason = _acquire_recovery_lock(
            recovery_lock_path,
            args,
            proof_reason,
        )
        if not recovery_lock_acquired:
            _remove_file(marker_path)
            return _warn_refuse_duplicate("recovery_already_in_progress")
        marker_payload["state"] = "recovery_launching"
        marker_payload["recovered_from_existing_artifact"] = True
        marker_payload["no_worker_proof"] = proof_reason
        if recovery_lock_reclaim_reason:
            marker_payload["reclaimed_recovery_lock"] = recovery_lock_reclaim_reason
        _atomic_write_json(marker_path, marker_payload)
    elif not marker_created:
        marker = _load_json(marker_path)
        if not args.recover_unconfirmed:
            return _warn_refuse_duplicate("launch_marker_exists")
        if marker and marker.get("prompt_sha256") and marker.get("prompt_sha256") != prompt_digest:
            return _warn_refuse_duplicate("prompt_hash_mismatch")
        proof_ok, proof_reason = _no_worker_proof(status_json, marker, marker_path)
        if not proof_ok:
            return _warn_refuse_duplicate(proof_reason)
        recovery_lock_acquired, recovery_lock_reclaim_reason = _acquire_recovery_lock(
            recovery_lock_path,
            args,
            proof_reason,
        )
        if not recovery_lock_acquired:
            return _warn_refuse_duplicate("recovery_already_in_progress")
        previous_state = marker.get("state") if marker else None
        marker_payload["state"] = "recovery_launching"
        marker_payload["recovered_from_marker_state"] = previous_state
        marker_payload["no_worker_proof"] = proof_reason
        if recovery_lock_reclaim_reason:
            marker_payload["reclaimed_recovery_lock"] = recovery_lock_reclaim_reason
        _atomic_write_json(marker_path, marker_payload)

    if recovery_lock_acquired:
        reset_status_lineage(status_json)

    try:
        prompt_path.write_text(prompt_text, encoding="utf-8")
    except OSError as exc:
        _update_launch_marker(
            marker_path,
            {
                "state": "prompt_write_failed",
                "error": str(exc),
            },
        )
        if recovery_lock_acquired:
            _remove_file(recovery_lock_path)
        print(
            json.dumps(
                {
                    "ok": False,
                    "dispatch_id": args.dispatch_id,
                    "node_id": args.node_id,
                    "error": f"prompt write failed: {exc}",
                    "prompt_path": str(prompt_path),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1

    dispatch_py = repo_root / "scripts" / "goalflight_dispatch.py"
    cmd = [
        sys.executable,
        str(dispatch_py),
        "--agent",
        args.agent,
        "--shape",
        "acp",
        "--prompt-file",
        str(prompt_path),
        "--worktree",
        args.base_sha,
        "--worktree-root",
        str(state_dir / "worktrees"),
        "--dispatch-id",
        args.dispatch_id,
        "--status-json",
        str(status_json),
    ]
    if status_json.parent.parent.name == "attempts":
        cmd.extend(["--tail", str(status_json.with_name("worker.tail"))])
    if local_account:
        cmd.extend(["--account", local_account])
    if args.read_only:
        cmd.append("--read-only")

    env = _sanitized_env(os.environ)
    env["GOALFLIGHT_STATE_DIR"] = str(state_dir)
    dispatch_dir = state_dir / "dispatch"
    outbox_dir = goalflight_dispatch_paths.worker_question_outbox_dir(
        args.dispatch_id,
        dispatch_dir=dispatch_dir,
    )
    outbox_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    env["GOALFLIGHT_DISPATCH_DIR"] = str(dispatch_dir)
    env["GOALFLIGHT_DISPATCH_ID"] = args.dispatch_id
    env["GOALFLIGHT_QUESTION_OUTBOX_DIR"] = str(outbox_dir)
    env["GOALFLIGHT_FLEET_NODE_ID"] = args.node_id
    _ensure_local_bin_on_path(env)

    popen_cmd = cmd
    if os.name != "nt":
        nohup = shutil.which("nohup")
        if nohup:
            popen_cmd = [nohup, *cmd]

    try:
        with open(os.devnull, "rb") as stdin_f, open(log_path, "ab") as log_f:
            proc = subprocess.Popen(
                popen_cmd,
                stdin=stdin_f,
                stdout=log_f,
                stderr=subprocess.STDOUT,
                env=env,
                cwd=str(repo_root),
                start_new_session=(os.name != "nt"),
                close_fds=True,
            )
    except OSError as exc:
        _update_launch_marker(
            marker_path,
            {
                "state": "spawn_failed",
                "error": str(exc),
            },
        )
        if recovery_lock_acquired:
            _remove_file(recovery_lock_path)
        print(
            json.dumps(
                {
                    "ok": False,
                    "dispatch_id": args.dispatch_id,
                    "node_id": args.node_id,
                    "error": f"detached dispatcher spawn failed: {exc}",
                    "launcher_log_path": str(log_path),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1

    identity = _process_identity_after_spawn(proc.pid)
    _update_launch_marker(
        marker_path,
        {
            "state": "spawned",
            "remote_pid": proc.pid,
            "remote_lstart": (identity or {}).get("lstart"),
            "remote_identity": identity,
            "spawned_at": _utc_now(),
        },
    )
    if proc.poll() is not None:
        _update_launch_marker(
            marker_path,
            {
                "state": "exited_before_receipt",
                "exit_code": proc.returncode,
            },
        )
        if recovery_lock_acquired:
            _remove_file(recovery_lock_path)
        print(
            json.dumps(
                {
                    "ok": False,
                    "dispatch_id": args.dispatch_id,
                    "node_id": args.node_id,
                    "error": "detached dispatcher exited before receipt",
                    "exit_code": proc.returncode,
                    "launcher_log_path": str(log_path),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1

    receipt = {
        "schema": "goalflight.fleet.launch_receipt.v1",
        "dispatch_id": args.dispatch_id,
        "node_id": args.node_id,
        "remote_pid": proc.pid,
        "remote_lstart": (identity or {}).get("lstart"),
        "remote_identity": identity,
        "remote_status_path": str(status_json),
        "remote_state_dir": str(state_dir),
        "prompt_path": str(prompt_path),
        "launcher_log_path": str(log_path),
        "started_at": _utc_now(),
        "worktree_base_sha": getattr(args, "base_sha", ""),
        "worktree_path": None,
        "worktree_id": None,
        "worktree_seat": None,
        "worktree_branch": None,
        "quarantine_branch": None,
        "worktree_admission": "child_dispatch",
    }
    receipt_file = _receipt_path(state_dir, args.dispatch_id)
    receipt_file.write_text(json.dumps(receipt, sort_keys=True) + "\n")
    _update_launch_marker(
        marker_path,
        {
            "state": "receipted",
            "receipt_path": str(receipt_file),
            "remote_pid": proc.pid,
            "remote_lstart": (identity or {}).get("lstart"),
            "remote_identity": identity,
            "receipted_at": receipt["started_at"],
        },
    )
    if recovery_lock_acquired:
        _remove_file(recovery_lock_path)
    print(json.dumps(receipt, sort_keys=True))
    return 0


def _pid_identity(args: argparse.Namespace) -> int:
    expected_lstart = _decode_b64(args.expected_lstart_b64) if args.expected_lstart_b64 else ""
    expected_identity = None
    if args.expected_identity_b64:
        try:
            decoded = json.loads(_decode_b64(args.expected_identity_b64))
        except (UnicodeDecodeError, json.JSONDecodeError):
            decoded = None
        if isinstance(decoded, dict):
            expected_identity = decoded
    if expected_identity is not None and expected_lstart and not expected_identity.get(
        "lstart"
    ):
        expected_identity = {**expected_identity, "lstart": expected_lstart}
    identity = _process_identity(args.pid)
    alive = identity is not None
    reason = "live" if alive else "dead"
    if expected_identity is not None:
        alive, reason = goalflight_ledger.compare_process_identities(
            args.pid, expected_identity, identity
        )
        if reason == "identity_indeterminate":
            alive = None
    elif expected_lstart:
        # Old callers may still provide lstart, but it is not a
        # PID-generation identity and must never confirm a reused PID.
        alive = None
        reason = "identity_indeterminate"
    payload = {
        "schema": "goalflight.fleet.pid_identity.v1",
        "pid": args.pid,
        "alive": alive,
        "identity": identity,
        "identity_reason": reason,
        "expected_identity": expected_identity,
        "expected_lstart": expected_lstart or None,
        "checked_at": _utc_now(),
    }
    print(json.dumps(payload, sort_keys=True))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Goal Flight fleet detached launch helper")
    sub = parser.add_subparsers(dest="cmd", required=True)

    launch = sub.add_parser("launch")
    launch.add_argument("--repo-root", required=True)
    launch.add_argument("--node-id", required=True)
    launch.add_argument("--dispatch-id", required=True)
    launch.add_argument("--agent", required=True)
    launch.add_argument("--prompt-b64", required=True)
    launch.add_argument("--state-dir", required=True)
    launch.add_argument("--status-json", required=True)
    launch.add_argument("--account")
    launch.add_argument("--read-only", action="store_true")
    launch.add_argument("--recover-unconfirmed", action="store_true")
    launch.add_argument("--base-sha", required=True)
    launch.add_argument("--json", action="store_true")
    launch.set_defaults(func=_launch)

    ident = sub.add_parser("pid-identity")
    ident.add_argument("--pid", type=int, required=True)
    ident.add_argument("--expected-identity-b64")
    ident.add_argument("--expected-lstart-b64")
    ident.add_argument("--json", action="store_true")
    ident.set_defaults(func=_pid_identity)

    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
