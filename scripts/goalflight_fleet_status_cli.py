#!/usr/bin/env python3
"""Fleet status aggregation for `goalflight_fleet.py status --fleet` (Track A goal 9c)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import goalflight_fleet_billing as billing
import goalflight_fleet_mirror as mirror
import goalflight_fleet_status as status


def _read_json_object(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _dispatch_register_dir(fleet_dir: Path) -> Path:
    return fleet_dir / "register" / "dispatches"


def _collect_dispatch_meta(
    fleet_dir: Path,
    *,
    include_history: bool = True,
) -> dict[str, dict[str, Any]]:
    """Map dispatch_id -> meta dict from aggregate.json and register/dispatches/*."""
    entries: dict[str, dict[str, Any]] = {}

    if include_history:
        aggregate_path = fleet_dir / "register" / "aggregate.json"
        aggregate = _read_json_object(aggregate_path) or {}
        for dispatch_id in aggregate.get("active_dispatches") or []:
            if isinstance(dispatch_id, str) and dispatch_id:
                entries.setdefault(dispatch_id, {"dispatch_id": dispatch_id})

    register_dir = _dispatch_register_dir(fleet_dir)
    if register_dir.is_dir():
        for path in sorted(register_dir.iterdir()):
            if path.is_dir():
                dispatch_id = path.name
                meta = _read_json_object(path / "meta.json") or {}
                meta.setdefault("dispatch_id", dispatch_id)
                entries[dispatch_id] = {**entries.get(dispatch_id, {}), **meta}
            elif include_history and path.suffix == ".jsonl":
                dispatch_id = path.stem
                entries.setdefault(dispatch_id, {"dispatch_id": dispatch_id})

    return entries


def _pid_hint(meta: dict[str, Any], mirror_payload: dict[str, Any] | None) -> status.PidHint:
    hint = meta.get("pid_hint")
    if hint in ("alive", "dead", "unknown"):
        return hint  # type: ignore[return-value]
    if mirror_payload and mirror_payload.get("worker_pid"):
        return "alive"
    return "unknown"


def _mirror_stale(meta: dict[str, Any], mirror_result: mirror.MirrorReadResult | None) -> bool:
    if meta.get("mirror_stale") is True:
        return True
    last_observed = meta.get("last_mirror_seq")
    if last_observed is None or mirror_result is None or not mirror_result.ok:
        return False
    try:
        observed = int(last_observed)
    except (TypeError, ValueError):
        return False
    if mirror_result.last_seq is None:
        return False
    return mirror_result.last_seq < observed


def _classify_dispatch_row(
    meta: dict[str, Any],
    mirror_result: mirror.MirrorReadResult | None,
    *,
    pid_hint: status.PidHint | None = None,
) -> status.DispatchClassification:
    mirror_payload = mirror_result.payload if mirror_result and mirror_result.ok else None
    ssh_value = meta.get("ssh_reachable")
    return status.classify_dispatch_row(
        ssh_reachable=ssh_value is True,
        mirror=mirror_result,
        mirror_stale=_mirror_stale(meta, mirror_result),
        lease_active=bool(meta.get("lease_active", False)),
        pid_hint=pid_hint if pid_hint is not None else _pid_hint(meta, mirror_payload),
    )


def _registered_dispatch_count(fleet_dir: Path) -> int:
    """Count durable remote registrations without opening every history row."""
    dispatch_ids: set[str] = set()
    aggregate = _read_json_object(fleet_dir / "register" / "aggregate.json") or {}
    dispatch_ids.update(
        dispatch_id
        for dispatch_id in aggregate.get("active_dispatches") or []
        if isinstance(dispatch_id, str) and dispatch_id
    )
    register_dir = _dispatch_register_dir(fleet_dir)
    if register_dir.is_dir():
        for path in register_dir.iterdir():
            if path.is_dir() or path.suffix == ".jsonl":
                dispatch_ids.add(path.stem if path.suffix == ".jsonl" else path.name)
    return len(dispatch_ids)


def _live_fast_row(meta: dict[str, Any], row: dict[str, Any]) -> bool:
    return bool(
        meta.get("lease_active") is True
        or row.get("pid_hint") == "alive"
        or row.get("state") in {"running", "reconciling", "salvage"}
    )


def build_fleet_status(
    fleet_dir: Path,
    *,
    live_only: bool = False,
) -> dict[str, Any]:
    """Aggregate per-node auth probes and dispatch rows for fleet status."""
    import goalflight_fleet_store as fleet

    fleet_path = fleet_dir / "fleet.json"
    result: dict[str, Any] = {
        "fleet_dir": str(fleet_dir),
        "exists": fleet_dir.is_dir(),
        "nodes": [],
        "dispatches": [],
    }
    if not fleet_path.exists():
        result["available"] = False
        result["reason"] = "fleet store missing"
        return result

    auth_summary = billing.fleet_auth_doctor(fleet_dir, refresh=False)
    result["auth"] = auth_summary

    fleet_doc = fleet.read_json(fleet_path)
    node_ids = sorted((fleet_doc.get("nodes") or {}).keys())
    auth_by_node = {
        str(entry.get("node_id")): entry for entry in auth_summary.get("nodes") or [] if isinstance(entry, dict)
    }

    registered_total = _registered_dispatch_count(fleet_dir) if live_only else None
    dispatch_meta = _collect_dispatch_meta(
        fleet_dir,
        include_history=not live_only,
    )
    rows_by_node: dict[str, list[dict[str, Any]]] = {node_id: [] for node_id in node_ids}
    failed_pid_probe_nodes: set[str] = set()

    for dispatch_id, meta in sorted(dispatch_meta.items()):
        meta = dict(meta)
        meta.setdefault("dispatch_id", dispatch_id)
        node_id = str(meta.get("node_id") or (node_ids[0] if len(node_ids) == 1 else "unknown"))

        status_path = _dispatch_register_dir(fleet_dir) / dispatch_id / "status.json"
        meta_path = _dispatch_register_dir(fleet_dir) / dispatch_id / "meta.json"
        mirror_result = mirror.read_status_mirror(status_path)
        mirror_payload = mirror_result.payload if mirror_result and mirror_result.ok else None
        pid_hint = _pid_hint(meta, mirror_payload)
        remote_state = status.remote_state_from_mirror(mirror_result)
        if status.is_terminal_state(remote_state):
            # A launch-time hint (or worker_pid in the terminal mirror) is not
            # evidence that the process still exists. Only this fresh probe
            # can preserve the terminal-pid quarantine.
            pid_hint = "unknown"
            identity = meta.get("remote_pid_identity")
            if (
                node_id not in failed_pid_probe_nodes
                and meta.get("ssh_reachable") is True
                and isinstance(identity, dict)
                and isinstance(identity.get("pid"), (int, str))
                and str(identity.get("pid")).isdigit()
                and isinstance(identity.get("lstart"), str)
                and identity.get("lstart")
            ):
                import goalflight_fleet_watch as fleet_watch

                node_entry = (fleet_doc.get("nodes") or {}).get(node_id)
                if not isinstance(node_entry, dict):
                    node_entry = None
                transport = fleet_watch.SshFleetWatchTransport(fleet_dir=fleet_dir)
                probe = transport.check_remote_identity(
                    node_id=node_id,
                    node_entry=node_entry,
                    receipt={
                        "remote_pid": int(identity["pid"]),
                        "remote_lstart": identity["lstart"],
                        "remote_identity": identity,
                    },
                    timeout_s=8.0,
                )
                if not probe.ok:
                    failed_pid_probe_nodes.add(node_id)
                if probe.ok:
                    if probe.alive:
                        pid_hint = "alive"
                    elif (
                        isinstance(probe.identity, dict)
                        and not probe.identity.get("identity_probe_error")
                        and str(probe.identity.get("pid")) == str(identity["pid"])
                        and probe.identity.get("lstart") == identity.get("lstart")
                        and not identity.get("start_token")
                    ):
                        # The remote helper reports a matching legacy PID+lstart
                        # as indeterminate because lstart has second precision.
                        # It is still the identity evidence available in older
                        # fleet registrations and is sufficient for status.
                        pid_hint = "alive"
                    elif (
                        isinstance(probe.identity, dict)
                        and probe.identity.get("identity_probe_error")
                    ):
                        pid_hint = "unknown"
                    elif (
                        probe.identity is not None
                        and identity.get("start_token")
                        and not probe.identity.get("start_token")
                    ):
                        pid_hint = "unknown"
                    else:
                        pid_hint = "dead"
                fleet_watch._mark_meta_identity(
                    meta_path,
                    pid_hint=pid_hint,
                    identity_result=probe,
                    meta=meta,
                )
                pid_hint = _pid_hint(meta, mirror_payload)

        classification = _classify_dispatch_row(meta, mirror_result, pid_hint=pid_hint)

        row = {
            "node": node_id,
            "dispatch_id": dispatch_id,
            "state": classification.state,
            "quarantine_reason": classification.quarantine_reason,
            "ssh_reachable": meta.get("ssh_reachable") if isinstance(meta.get("ssh_reachable"), bool) else "unknown",
            "may_release": status.may_release_locks(classification),
            # Internal fast-plane selectors; the shareable console projection
            # consumes but never publishes these raw authority fields.
            "lease_active": meta.get("lease_active") is True,
            "pid_hint": pid_hint,
        }
        if live_only and not _live_fast_row(meta, row):
            continue
        result["dispatches"].append(row)
        rows_by_node.setdefault(node_id, []).append(row)

    for node_id in node_ids:
        node_entry = dict(auth_by_node.get(node_id) or {"node_id": node_id, "accounts": []})
        node_entry["dispatches"] = rows_by_node.get(node_id, [])
        result["nodes"].append(node_entry)

    unknown_rows = rows_by_node.get("unknown") or []
    if unknown_rows and not any(node.get("node_id") == "unknown" for node in result["nodes"]):
        result["nodes"].append({"node_id": "unknown", "accounts": [], "dispatches": unknown_rows})

    result["available"] = True
    if live_only:
        result["history_excluded"] = max(
            0,
            int(registered_total or 0) - len(result["dispatches"]),
        )
    return result


def format_fleet_status_table(payload: dict[str, Any]) -> str:
    headers = ("node", "dispatch", "state", "quarantine_reason")
    rows = [
        (
            str(row.get("node") or ""),
            str(row.get("dispatch_id") or ""),
            str(row.get("state") or ""),
            str(row.get("quarantine_reason") or ""),
        )
        for row in payload.get("dispatches") or []
    ]
    widths = [len(header) for header in headers]
    for row in rows:
        widths = [max(width, len(cell)) for width, cell in zip(widths, row)]

    def _fmt(cells: tuple[str, ...]) -> str:
        return "  ".join(cell.ljust(width) for cell, width in zip(cells, widths))

    lines = [_fmt(headers)]
    if rows:
        lines.extend(_fmt(row) for row in rows)
    else:
        lines.append("(no active dispatches)")
    return "\n".join(lines)
