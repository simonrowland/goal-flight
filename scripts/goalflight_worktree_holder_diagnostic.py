#!/usr/bin/env python3
"""Print the allocator's prior-holder gate evidence for every pooled seat.

This is a read-only diagnostic. It uses the same holder lookup and liveness
helpers as ``acquire_worktree_seat`` and leaves all state paths at their
ambient defaults, so its output reflects the dispatcher running on this host.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys

import goalflight_dispatch_paths
import goalflight_ledger
import goalflight_worktree_pool


_SEAT_LOCK_NAME = re.compile(r"^(s-[1-9][0-9]*)\.lock$")


def _seat_lock_paths(root: Path) -> list[tuple[str, Path]]:
    lock_root = goalflight_worktree_pool._seat_lock_root(root)
    paths: list[tuple[str, Path]] = []
    try:
        entries = list(lock_root.iterdir())
    except OSError:
        return paths
    for entry in entries:
        candidates = [entry] if entry.is_file() else []
        if entry.is_dir() and not entry.is_symlink():
            try:
                candidates.extend(child for child in entry.iterdir() if child.is_file())
            except OSError:
                continue
        for candidate in candidates:
            match = _SEAT_LOCK_NAME.fullmatch(candidate.name)
            if match:
                paths.append((match.group(1), candidate))
    return sorted(paths, key=lambda item: (int(item[0][2:]), str(item[1])))


def _read_lock(path: Path) -> dict:
    try:
        with path.open("r", encoding="utf-8") as lock_file:
            return goalflight_worktree_pool._lock_metadata(lock_file)
    except OSError:
        return {}


def _record_sources(dispatch_id: str, ledger_record: dict | None) -> dict:
    status_path = None
    if isinstance(ledger_record, dict) and ledger_record.get("status_path"):
        status_path = Path(str(ledger_record["status_path"])).expanduser()
    else:
        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(dispatch_id)}.status.json"
        )

    status_record = None
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        pass
    except (OSError, ValueError):
        status_record = {"state": "unreadable"}
    else:
        if isinstance(payload, dict) and payload.get("dispatch_id") == dispatch_id:
            status_record = payload
        else:
            status_record = {"state": "mismatched_dispatch_id"}

    return {
        "ledger_found": ledger_record is not None,
        "ledger_state": (
            ledger_record.get("state") if isinstance(ledger_record, dict) else None
        ),
        "status_found": status_record is not None,
        "status_state": (
            status_record.get("state") if isinstance(status_record, dict) else None
        ),
        "record_found": ledger_record is not None or status_record is not None,
    }


def diagnose(root: Path) -> int:
    root = root.expanduser().resolve()
    seats = _seat_lock_paths(root)
    if not seats:
        print(json.dumps({"repo": str(root), "error": "no pooled seat lock files found"}))
        return 1

    cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
        timeout_s=goalflight_worktree_pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S
    )

    for seat_name, lock_path in seats:
        lock_metadata = _read_lock(lock_path)
        dispatch_id = str(lock_metadata.get("dispatch_id") or "").strip() or None
        checkout_path = goalflight_worktree_pool.repository_worktree_root(root) / seat_name
        checkout_presence = goalflight_worktree_pool._path_presence(checkout_path)
        checkout_exists = checkout_presence == "present"
        allow_missing_worker_identity = checkout_presence == "absent"
        ledger_record = (
            goalflight_ledger.read_record(dispatch_id) if dispatch_id else None
        )
        sources = _record_sources(dispatch_id, ledger_record) if dispatch_id else {
            "ledger_found": False,
            "ledger_state": None,
            "status_found": False,
            "status_state": None,
            "record_found": False,
        }

        if dispatch_id:
            record, live = goalflight_worktree_pool._holder_record(
                dispatch_id,
                project_root=root,
                lock_metadata=lock_metadata,
                journal_state_cache={},
                allow_missing_worker_identity=allow_missing_worker_identity,
            )
            terminal = goalflight_worktree_pool._holder_record_is_terminal(record)
            proven_dead_inputs = {
                "dispatch_id": str(record.get("dispatch_id") or ""),
                "lock_dispatch_id": record.get("_lock_dispatch_id"),
                "journal_dispatch_id": record.get("_journal_dispatch_id"),
                "lock_identity_live": record.get("_lock_identity_live"),
                "journal_state": str(
                    record.get("_journal_state") or record.get("journal_state") or ""
                ),
                "worker_identity_live": record.get("_journal_worker_identity_live"),
                "lock_label": record.get("_lock_owner_label"),
                "journal_label": record.get("_journal_owner_label"),
                "allow_missing_worker_identity": allow_missing_worker_identity,
            }
            proven_dead = goalflight_worktree_pool.proven_dead_owner(
                **proven_dead_inputs
            )
            reason = goalflight_worktree_pool._holder_validation_reason(
                checkout_path,
                record,
                live,
                process_cwd_census=lambda: cwd_snapshot,
                allow_missing_worker_identity=allow_missing_worker_identity,
            )
            cwd_under_seat = goalflight_worktree_pool._process_cwd_under_seat(
                cwd_snapshot, checkout_path
            )
            cwd_census = (
                "unknown" if cwd_snapshot is None
                else "worker_cwd_live" if cwd_under_seat is True
                else "clear" if cwd_under_seat is False
                else "unknown"
            )
            journal_state = record.get("journal_state")
            worker_evidence = {
                "identity": record.get("worker_identity"),
                "pid": record.get("worker_pid"),
                "journal_probe": record.get("_journal_worker_identity_live"),
                "attribution": (
                    "missing"
                    if record.get("_journal_worker_identity_live") is None
                    else "probe_failed"
                    if record.get("_journal_worker_identity_live") == "probe_unknown"
                    else "live"
                    if record.get("_journal_worker_identity_live") is True
                    else "dead"
                    if record.get("_journal_worker_identity_live") is False
                    else "unavailable"
                ),
            }
            worker_evidence["recorded_identity"] = (
                worker_evidence["identity"] is not None
                or worker_evidence["pid"] is not None
                or worker_evidence["journal_probe"] is not None
            )
            lock_identity_live = record.get("_lock_identity_live")
            resolved_record_state = record.get("state")
        else:
            record = {}
            live = None
            terminal = False
            reason = "no_prior_holder"
            proven_dead = False
            proven_dead_inputs = None
            cwd_under_seat = goalflight_worktree_pool._process_cwd_under_seat(
                cwd_snapshot, checkout_path
            )
            cwd_census = (
                "unknown" if cwd_snapshot is None
                else "worker_cwd_live" if cwd_under_seat is True
                else "clear" if cwd_under_seat is False
                else "unknown"
            )
            journal_state = None
            worker_evidence = None
            lock_identity_live = None
            resolved_record_state = None

        print(json.dumps({
            "repo": str(root),
            "seat": seat_name,
            "checkout_exists": checkout_exists,
            "checkout_presence": checkout_presence,
            "lock_path": str(lock_path),
            "lock_dispatch_id": dispatch_id,
            "journal_state": journal_state,
            "worker_identity_evidence": worker_evidence,
            "lock_identity_live": lock_identity_live,
            **sources,
            "resolved_record_state": resolved_record_state,
            "holder_terminal": terminal,
            "live": live,
            "proven_dead_owner_inputs": proven_dead_inputs,
            "proven_dead": proven_dead,
            "cwd_census": cwd_census,
            "cwd_under_seat": cwd_under_seat,
            "reason": reason,
            "full_rule_accepted": reason is None,
        }, sort_keys=True))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path, help="repository root to inspect")
    args = parser.parse_args(argv)
    return diagnose(args.repo)


if __name__ == "__main__":
    raise SystemExit(main())
