#!/usr/bin/env python3
"""Compact status aggregator for goal-flight runtime state.

Terse and scoped to the current repo BY DEFAULT: the agent-facing front door is
one-line text plus an exit-code predicate (``--done``); ``--json`` is the machine
basement. Sibling projects that share the ``/tmp`` dispatch ledger are screened
out unless ``--all-projects`` is given.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import os
import re
import shlex
import sqlite3
import subprocess
import time
import tempfile
from pathlib import Path
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import goalflight_capacity
import goalflight_compat
import goalflight_dispatch_states as dispatch_states
import goalflight_ledger
import goalflight_journal
import goalflight_quota_stuck
import goalflight_session_status
import goalflight_task
import goalflight_terminal
import goalflight_wake
from goalflight_agent_limits import moonshot_family
from goalflight_liveness import cpu_confirmed_idle
import goalflight_milestone
from goalflight_watch import (
    BLOCKING_TERMINAL_MARKERS,
    SUCCESS_TERMINAL_MARKERS,
    _final_terminal_marker,
    _finish_existing_ledger,
    _terminal_marker_matches_dispatch,
)

_EXPECTED_OPTIONAL_ERRORS = (
    ImportError,
    OSError,
    RuntimeError,
    TypeError,
    ValueError,
    sqlite3.DatabaseError,
    subprocess.SubprocessError,
)

# Each aggregated record carries a precomputed ``classification`` from
# goalflight_ledger.classify(): the terminal STATE string when terminal, else one
# of these live/ambiguous labels. Do NOT re-run classify() here for normal
# records -- the aggregated record may have had identity fields stripped, so
# re-classifying would misread a live worker as unknown.
_LIVE_CLASS = "expected_live"
_AMBIGUOUS_CLASS = dispatch_states.AMBIGUOUS_LIVE_CLASSES
_LIVENESS_RECHECK_CLASSES = dispatch_states.LIVENESS_RECHECK_STATES
_OUTPUT_TAIL_SUCCESS_MARKERS = SUCCESS_TERMINAL_MARKERS
_OUTPUT_TAIL_BLOCKING_MARKERS = BLOCKING_TERMINAL_MARKERS
_OUTPUT_TAIL_TERMINAL_MARKERS = _OUTPUT_TAIL_SUCCESS_MARKERS | _OUTPUT_TAIL_BLOCKING_MARKERS
_OUTPUT_TAIL_IDLE_RECONCILE_S = 30.0
_OUTPUT_TAIL_RECONCILE_CLASSES = dispatch_states.OUTPUT_TAIL_RECONCILE_STATES
_WORKER_JOURNAL_OUTBOX_STATUS_GRACE_S = 30.0
_WAIT_LIVENESS_CONFIRMED_ALIVE = "confirmed_alive"
_WAIT_LIVENESS_ALIVE_PROBABLE = "alive_probable"
_WAIT_LIVENESS_CONFIRMED_DEAD = "confirmed_dead"
_WAIT_LIVENESS_INDETERMINATE = "indeterminate"
# A live watcher normally publishes the worker's terminal marker within the
# next poll or two. Give that authoritative write a small chance to land, but
# never let a wedged watcher undo stale_dead's bounded anti-hang behavior.
_WAIT_WATCHER_SETTLE_S = 5.0
_DRAIN_LAUNCHD_LABEL = "com.goalflight.drain"
_QUEUE_PENDING_NO_DRAINER = "queue_pending_no_drainer"
# --wait anti-hang grace: how long a dispatch may stay ambiguous/stale WITH a
# confirmed-dead worker before --wait resolves it to a terminal worker_dead
# verdict (instead of polling to the wait-timeout). >= 2 default poll intervals.
_WAIT_HEARTBEAT_S = 1200.0
# A fixed-set join cannot safely remain asleep when both mail authorities stay
# unreadable: blocking mail may already exist.  Allow brief recovery, then
# return a distinct infrastructure wake instead of silently waiting forever.
_WAIT_MAIL_UNREADABLE_GRACE_S = 10.0
# --wait missing-id grace: a wait may be armed in the same breath as the
# dispatch, so an unknown id is not refused. After this many seconds with
# still no ledger/journal record, name it once (typo signal) and keep waiting.
_WAIT_MISSING_RECORD_GRACE_S = 30.0
_WAIT_CPU_EPSILON = 0.1
_WAIT_TAIL_COUNT_BYTES = 128 * 1024
_DASHBOARD_COUNT_KEYS = ("running", "worker_finished", "worker_failed", "worker_dead", "stalled")
_DRAFT_ARTIFACT_FINALITY_FIELDS = frozenset(
    {
        "draft_complete",
        "draft_artifact_complete",
        "artifact_complete",
        "output_complete",
        "final_output",
    }
)


def _has_recorded_worker_identity(record: dict) -> bool:
    ident = record.get("worker_identity")
    if not isinstance(ident, dict):
        ident = record.get("expected_worker_identity")
    if not isinstance(ident, dict):
        return False
    # Old watchers recorded lstart without start_token. Keep those records in
    # the reconciliation path: a changed lstart proves PID reuse, while a
    # matching lstart remains only alive-probable.
    return bool(ident.get("start_token") or ident.get("lstart"))


def worker_process_identity_liveness(record: dict | None) -> bool | None:
    """Read worker liveness from a status identity, or return UNKNOWN.

    Live-observation consumers must not infer liveness from watcher freshness.
    A pid without its exact start token is not ownership evidence, so it is
    deliberately distinct from a confirmed dead identity mismatch.
    """
    if not isinstance(record, dict):
        return None
    identity = record.get("expected_worker_identity")
    if not isinstance(identity, dict) or not identity.get("start_token"):
        identity = record.get("worker_identity")
    if not isinstance(identity, dict):
        return None
    pid = record.get("worker_pid") or identity.get("pid")
    if not pid or not (identity.get("start_token") or identity.get("lstart")):
        return None
    if identity.get("identity_probe_error"):
        return None
    candidate = dict(record)
    candidate["worker_pid"] = pid
    candidate["worker_identity"] = identity
    liveness, reason = goalflight_ledger.worker_identity_liveness(candidate)
    if reason == "identity_indeterminate" and _is_legacy_lstart_identity(candidate):
        _, legacy_reason = _legacy_lstart_liveness(candidate)
        if legacy_reason == "pid_reused_lstart":
            return False
        # lstart equality is alive-probable, not a confirmed ownership signal.
        return None
    if reason == "identity_indeterminate":
        return None
    return liveness == "live"


def _status_json_worker_record(record: dict) -> dict | None:
    status = _status_json_payload(record)
    if not status:
        return None
    dispatch_id = record.get("dispatch_id")
    if dispatch_id and status.get("dispatch_id") not in (None, dispatch_id):
        return None
    identity = status.get("expected_worker_identity")
    if not isinstance(identity, dict):
        identity = status.get("worker_identity")
    if not isinstance(identity, dict):
        identity = None
    pid = status.get("worker_pid") or (identity or {}).get("pid")
    if not pid:
        return None
    out = dict(record)
    out["worker_pid"] = pid
    if identity is not None:
        out["worker_identity"] = identity
    if status.get("tail_path") and not out.get("stdout_path"):
        out["stdout_path"] = status.get("tail_path")
    if status.get("state") and not out.get("state"):
        out["state"] = status.get("state")
    if status.get("status_path") and not out.get("status_path"):
        out["status_path"] = status.get("status_path")
    return out


def _raw_ledger_record_for_dispatch(dispatch_id: object) -> dict | None:
    if not dispatch_id:
        return None
    raw = goalflight_ledger.read_record(str(dispatch_id))
    return raw if isinstance(raw, dict) else None


def _wait_liveness_record(record: dict | None) -> dict | None:
    """Return the richest worker-identity row for wait/dead decisions.

    Aggregate status rows can be scoped, stale, or stripped. The drainer/watcher
    source of truth is the raw run ledger plus status.json expected worker
    identity, so death checks must resolve back to those records before falling
    back to a pid-only probe.
    """
    if record is None:
        return None
    # The narrow --wait poll has already read and bound the raw ledger row and
    # status sidecar into one cycle snapshot. Reopening either source here
    # would tear a verdict across publication generations (and, for a missing
    # row, could fall back to a machine-wide runs.d scan).
    if record.get("_wait_snapshot_complete"):
        return record
    dispatch_id = record.get("dispatch_id")
    if dispatch_id:
        raw = _raw_ledger_record_for_dispatch(dispatch_id)
        if raw is not None and raw.get("worker_pid"):
            if _has_recorded_worker_identity(raw):
                return raw
            raw_with_pid = raw
        else:
            raw_with_pid = None
    else:
        raw_with_pid = None
    status_record = _status_json_worker_record(record)
    if status_record is not None and _has_recorded_worker_identity(status_record):
        return status_record
    if raw_with_pid is not None:
        return raw_with_pid
    if status_record is not None:
        return status_record
    return record


def _needs_liveness_recheck(record: dict) -> bool:
    cls = record.get("classification")
    state = record.get("state")
    return cls in _LIVENESS_RECHECK_CLASSES or state in _LIVENESS_RECHECK_CLASSES


def _identity_record_for_liveness_recheck(record: dict) -> dict | None:
    source = _wait_liveness_record(record)
    if source is not None and source.get("worker_pid") and _has_recorded_worker_identity(source):
        return source
    return None


def _identity_record_for_output_tail_reconcile(record: dict) -> dict | None:
    source = _wait_liveness_record(record)
    if source is not None and source.get("worker_pid") and _has_recorded_worker_identity(source):
        return source
    return None


def _is_legacy_lstart_identity(record: dict | None) -> bool:
    if not isinstance(record, dict):
        return False
    identity = record.get("worker_identity")
    if not isinstance(identity, dict):
        identity = record.get("expected_worker_identity")
    return isinstance(identity, dict) and bool(identity.get("lstart")) and not bool(
        identity.get("start_token")
    )


def _legacy_lstart_liveness(record: dict) -> tuple[bool | None, str]:
    identity = record.get("worker_identity")
    if not isinstance(identity, dict):
        identity = record.get("expected_worker_identity")
    pid = record.get("worker_pid") or (identity or {}).get("pid")
    if not isinstance(identity, dict) or not pid:
        return None, "identity_indeterminate"
    try:
        current = goalflight_ledger.process_identity(int(pid))
    except (OSError, TypeError, ValueError):
        return None, "identity_indeterminate"
    if current is None:
        return False, "dead"
    if current.get("identity_probe_error"):
        return None, "identity_indeterminate"
    expected_lstart = identity.get("lstart")
    actual_lstart = current.get("lstart")
    if expected_lstart and actual_lstart and actual_lstart != expected_lstart:
        return False, "pid_reused_lstart"
    if expected_lstart and actual_lstart:
        return True, "lstart_match"
    return None, "identity_indeterminate"


def _record_pid_alive(record: dict) -> bool:
    source = _wait_liveness_record(record) or record
    pid = source.get("worker_pid")
    if not pid:
        return False
    try:
        return goalflight_compat.pid_alive(int(pid))
    except (TypeError, ValueError):
        return False


def _rechecked_worker_alive(record: dict) -> bool | None:
    if not _needs_liveness_recheck(record):
        return False
    source = _wait_liveness_record(record)
    if source is not None and source.get("worker_pid") and not _has_recorded_worker_identity(source):
        # A legacy or incomplete record cannot establish the PID generation.
        # Raw PID presence is not a confirmed ownership signal.
        try:
            return False if goalflight_compat.pid_liveness(int(source["worker_pid"])) is False else None
        except (TypeError, ValueError):
            return False
    identity_record = _identity_record_for_liveness_recheck(record)
    if identity_record is not None:
        liveness, reason = goalflight_ledger.worker_identity_liveness(
            identity_record
        )
        if reason == "identity_indeterminate" and _is_legacy_lstart_identity(identity_record):
            legacy_match, legacy_reason = _legacy_lstart_liveness(identity_record)
            if legacy_reason == "pid_reused_lstart":
                return False
            # Matching lstart keeps a legacy dispatch on the running path, but
            # this is not ownership evidence for destructive consumers.
            return True if legacy_match is True else None
        if liveness == "live":
            return True
        if liveness == "dead":
            return False
        return None
    return _record_pid_alive(record)


def _record_terminal_marker_kind(record: dict | None) -> str | None:
    marker = _record_marker_info(record)
    return str(marker["kind"]) if marker is not None else None


def _record_has_terminal_marker(record: dict | None) -> bool:
    return _record_terminal_marker_kind(record) in _OUTPUT_TAIL_TERMINAL_MARKERS


def _record_has_committed_blocked_state(record: dict | None) -> bool:
    return isinstance(record, dict) and record.get("state") == "blocked"


def _position_validated_marker(payload: dict | None) -> dict | None:
    """Only the marker the watcher promoted after its final-line check.

    ``last_marker`` and the ``markers`` list hold EVERY marker-looking line
    scraped from output, including ones followed by more prose.
    ``terminal_marker`` is set only once the line is the final non-empty line
    and has stayed that way -- the watcher is explicit that this is the only
    trustworthy position.
    """
    if not isinstance(payload, dict):
        return None
    candidate = payload.get("terminal_marker")
    if isinstance(candidate, dict) and candidate.get("kind") in _OUTPUT_TAIL_TERMINAL_MARKERS:
        return candidate
    if isinstance(candidate, str) and candidate in _OUTPUT_TAIL_TERMINAL_MARKERS:
        return {"kind": candidate}
    return None


def _record_has_attention_marker(record: dict | None) -> bool:
    """True when the worker's FINAL marker is a call for the controller.

    Deliberately stricter than _record_has_terminal_marker. An attention marker
    bypasses the liveness check, so accepting any scraped line would let a
    worker that merely PRINTS ``BLOCKED: example diagnostic`` mid-explanation
    end its controller's wait and tear down the monitor while it keeps working.
    Position is the evidence that the worker actually stopped.

    ACP workers do not rely on this path at all: they park in an attention
    STATE, which is written from a protocol event and checked first in
    done_code(). This covers bash-tail, where a marker is all there is.
    """
    marker = _position_validated_marker(record)
    if marker is None and isinstance(record, dict):
        candidate = record.get("attention_marker")
        if isinstance(candidate, dict):
            marker = candidate
    dispatch_id = str((record or {}).get("dispatch_id") or "").strip()
    if not dispatch_id:
        return False
    if not _terminal_marker_matches_dispatch(marker, dispatch_id):
        return False
    return goalflight_terminal.attention_marker_present(marker)


def _output_tail_reconcile_gate(record: dict, *, tail_mtime: float | None) -> tuple[bool, str]:
    identity_record = _identity_record_for_output_tail_reconcile(record)
    if identity_record is None:
        return False, "liveness_indeterminate"
    liveness, reason = goalflight_ledger.worker_identity_liveness(identity_record)
    ok = liveness == "live"
    if reason == "identity_indeterminate" and _is_legacy_lstart_identity(identity_record):
        legacy_match, legacy_reason = _legacy_lstart_liveness(identity_record)
        if legacy_reason == "pid_reused_lstart":
            ok, reason = False, legacy_reason
        elif legacy_match is True:
            # A terminal tail marker is the completion evidence for an old
            # watcher record. Matching lstart is only alive-probable, not a veto.
            return True, "worker_liveness_unconfirmed_legacy_lstart"
        else:
            return False, "liveness_indeterminate"
    if not ok:
        idle_s = time.time() - float(tail_mtime or 0)
        if str(reason).startswith("pid_reused_") and idle_s <= _OUTPUT_TAIL_IDLE_RECONCILE_S:
            return (
                False,
                f"worker_identity_mismatch_tail_recent:{reason}:{int(max(0.0, idle_s))}s",
            )
        return True, f"worker_not_live:{reason}"
    idle_s = time.time() - float(tail_mtime or 0)
    if idle_s > _OUTPUT_TAIL_IDLE_RECONCILE_S:
        return False, f"worker_alive_tail_idle:{int(idle_s)}s"
    return False, f"worker_alive_tail_recent:{int(max(0.0, idle_s))}s"


def _ignore_prefix_lines(prompt_path: object) -> list[str] | None:
    """Prompt lines to suppress, or ``None`` when the prompt is unreadable.

    An absent prompt path genuinely means there is no prompt echo to suppress.
    A configured path that cannot be read is different: tail markers cannot be
    authenticated against prompt echoes until that read succeeds.
    """
    if not prompt_path:
        return []
    try:
        return [
            ln.strip()
            for ln in Path(str(prompt_path)).expanduser().read_text(
                encoding="utf-8",
                errors="replace",
            ).splitlines()
        ]
    except OSError:
        return None


def _tail_path_from_record(record: dict) -> Path | None:
    for key in ("stdout_path", "tail_path"):
        value = record.get(key)
        if value:
            path = Path(str(value)).expanduser()
            return goalflight_terminal.resolve_tail_path(path)
    status_path = record.get("status_path")
    if not status_path:
        return None
    try:
        payload = json.loads(Path(str(status_path)).expanduser().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    tail_path = payload.get("tail_path") if isinstance(payload, dict) else None
    if not tail_path:
        return None
    return goalflight_terminal.resolve_tail_path(Path(str(tail_path)).expanduser())


def _tail_mtime_plausible(tail: Path, record: dict) -> tuple[bool, float | None]:
    try:
        stat = tail.stat()
    except OSError:
        return False, None
    mtime = float(stat.st_mtime)
    started = goalflight_ledger.parse_utc(record.get("started_at"))
    if started and mtime + 2.0 < started.timestamp():
        return False, mtime
    if mtime > time.time() + 300.0:
        return False, mtime
    return True, mtime


def _output_tail_reconcile_candidate(record: dict) -> bool:
    attention_marker = record.get("attention_marker")
    if isinstance(attention_marker, dict) and attention_marker.get("kind") == "BLOCKED":
        return True
    cls = record.get("classification") or record.get("state") or "unknown"
    if cls == _LIVE_CLASS:
        return False
    if cls in {"queued_capacity", "waiting_capacity", "queued"}:
        return False
    reason = str(record.get("reason") or record.get("error") or "")
    terminal_state = record.get("terminal_state")
    return bool(
        cls in _OUTPUT_TAIL_RECONCILE_CLASSES
        or str(cls).startswith("stale_")
        or terminal_state in _OUTPUT_TAIL_RECONCILE_CLASSES
        or "worker_dead_no_terminal_marker" in reason
    )


def _persist_draft_artifact_reconciliation(record: dict, reconciled: dict) -> bool:
    """Write the promoted draft-artifact terminal, or report that it did not stick.

    Returns True only when the durable row is already complete or this pass
    wrote it. OSError and JournalBusy (contention) defer to a later
    observational sweep. JournalDisappeared and JournalIOError are fatal:
    another status pass cannot recreate vanished or unreadable authority, so
    they escape instead of being treated as a retryable miss.
    """
    reconciliation = reconciled.get("draft_artifact_reconciliation") or {}
    if not reconciliation.get("promoted"):
        return True
    dispatch_id = record.get("dispatch_id")
    if not dispatch_id:
        return True
    path = goalflight_ledger.record_path(str(dispatch_id))
    if not path.exists():
        return True
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if raw.get("terminal_state") == "complete" or raw.get("state") == "complete":
            return True
        reason = {
            "draft_artifact_reconciliation": reconciliation,
            "terminal_marker": reconciled.get("terminal_marker"),
        }
        with contextlib.redirect_stdout(io.StringIO()):
            if goalflight_ledger.cmd_finish(
                argparse.Namespace(
                    dispatch_id=str(dispatch_id),
                    state="complete",
                    reason=reason,
                    terminal_state="complete",
                    worker_still_alive=False,
                )
            ) != 0:
                return False
        with goalflight_ledger.StateLock():
            raw = json.loads(path.read_text(encoding="utf-8"))
            raw.setdefault("raw_state", raw.get("state"))
            raw.setdefault("raw_terminal_state", raw.get("terminal_state"))
            raw["reason"] = reconciled.get("reason")
            raw["terminal_marker"] = reconciled.get("terminal_marker")
            raw["terminal_marker_source"] = "draft_artifact"
            raw["draft_artifact_reconciliation"] = reconciliation
            raw["outcome"] = {
                "terminal_state": "complete",
                "draft_artifact_reconciliation": reconciliation,
            }
            goalflight_ledger.write_record(raw)
    except OSError:
        # Transient filesystem: the next status sweep can retry.
        return False
    except (goalflight_journal.JournalDisappeared, goalflight_journal.JournalIOError):
        raise
    except goalflight_journal.JournalBusy:
        # Busy/contention. A later sweep remains eligible; claiming complete
        # here would split display from the ledger.
        return False
    return True


def _status_json_payload(record: dict) -> dict:
    if "_wait_status_snapshot" in record:
        cached = record.get("_wait_status_snapshot")
        return cached if isinstance(cached, dict) else {}
    status_path = record.get("status_path")
    if not status_path:
        return {}
    try:
        payload = json.loads(Path(str(status_path)).expanduser().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _ledger_record_payload(record: dict) -> dict:
    if "_wait_ledger_snapshot" in record:
        cached = record.get("_wait_ledger_snapshot")
        return cached if isinstance(cached, dict) else {}
    dispatch_id = record.get("dispatch_id")
    if not dispatch_id:
        return {}
    raw = goalflight_ledger.read_record(str(dispatch_id))
    return raw if isinstance(raw, dict) else {}


def _artifact_provenance_final(payload: dict, artifact: Path) -> tuple[bool, str | None]:
    for key in _DRAFT_ARTIFACT_FINALITY_FIELDS:
        if payload.get(key) is True:
            return True, key
    for key in ("draft_artifact_provenance", "artifact_provenance", "output_artifact_provenance"):
        provenance = payload.get(key)
        if isinstance(provenance, dict) and provenance.get("final") is True:
            return True, key
    for key in ("final_output_path", "final_artifact_path"):
        value = payload.get(key)
        if value and Path(str(value)).expanduser() == artifact:
            return True, key
    return False, None


def _draft_artifact_finality(record: dict, artifact: Path) -> tuple[bool, str]:
    marker_kind = _record_terminal_marker_kind(record)
    if marker_kind in _OUTPUT_TAIL_SUCCESS_MARKERS:
        return True, f"marker:{marker_kind}"
    for source, payload in (
        ("record", record),
        ("ledger", _ledger_record_payload(record)),
        ("status", _status_json_payload(record)),
    ):
        ok, reason = _artifact_provenance_final(payload, artifact)
        if ok:
            return True, f"{source}:{reason}"
    return False, "missing_finality"


def _reconcile_draft_artifact_record(record: dict, *, tail: Path | None, tail_mtime: float | None) -> dict:
    artifact = goalflight_quota_stuck.draft_artifact_for_record(record)
    if artifact is None:
        return record
    final, finality_reason = _draft_artifact_finality(record, artifact)
    if not final:
        out = dict(record)
        out["draft_artifact_reconciliation"] = {
            "candidate": True,
            "promoted": False,
            "artifact_path": str(artifact),
            "reason": finality_reason,
        }
        if tail is not None:
            out["tail_path"] = str(tail)
        out["tail_mtime"] = tail_mtime
        return out
    out = dict(record)
    marker = {
        "kind": "READY",
        "payload": str(artifact),
        "source": "draft_artifact",
    }
    out.setdefault("raw_classification", record.get("classification"))
    out.setdefault("raw_state", record.get("state"))
    out.setdefault("raw_terminal_state", record.get("terminal_state"))
    out["classification"] = "complete"
    out["state"] = "complete"
    out["terminal_state"] = "complete"
    out["reason"] = "draft_artifact:output_truth_reconciliation"
    out["terminal_marker"] = marker
    out["terminal_marker_source"] = "draft_artifact"
    if tail is not None:
        out["tail_path"] = str(tail)
    out["tail_mtime"] = tail_mtime
    out["draft_artifact_reconciliation"] = {
        "candidate": True,
        "promoted": True,
        "artifact_path": str(artifact),
        "reason": finality_reason,
    }
    try:
        persisted = _persist_draft_artifact_reconciliation(record, out)
    except (
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ):
        # Persist still raised. Degrade this row so status_payload continues.
        persisted = False
    if not persisted:
        deferred = dict(record)
        if tail is not None:
            deferred["tail_path"] = str(tail)
        deferred["tail_mtime"] = tail_mtime
        deferred["draft_artifact_reconciliation"] = {
            "candidate": True,
            "promoted": False,
            "artifact_path": str(artifact),
            "reason": "terminal_persistence_unverified",
            "finality_reason": finality_reason,
        }
        return deferred
    return out


def _reconcile_output_tail_record(record: dict) -> dict:
    """Read-only repair for launcher/watcher death after worker success.

    The ledger/status liveness signals remain authoritative for live workers. This
    only upgrades dead/stale rows when the worker output tail itself ends in a
    success terminal marker with an mtime compatible with the ledger record.
    """
    if not _output_tail_reconcile_candidate(record):
        return record
    tail = _tail_path_from_record(record)
    if tail is None:
        return _reconcile_draft_artifact_record(record, tail=None, tail_mtime=None)
    if tail.suffix == ".gz" and record.get("agent") != "muse":
        out = dict(record)
        out["tail_path"] = str(tail)
        out["tail_compressed"] = True
        out["output_tail_reconciliation"] = {
            "candidate": True,
            "promoted": False,
            "reason": "tail_compressed",
            "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
        }
        return out
    plausible, mtime = _tail_mtime_plausible(tail, record)
    if record.get("agent") == "muse":
        should_promote, gate_reason = _output_tail_reconcile_gate(
            record, tail_mtime=mtime
        )
        out = dict(record)
        if not should_promote:
            out.update(
                tail_path=str(tail),
                tail_mtime=mtime,
                output_tail_reconciliation={
                    "candidate": True,
                    "promoted": False,
                    "reason": gate_reason,
                    "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
                },
            )
            return out
        marker = None
        if tail.suffix != ".gz" and plausible:
            expected_dispatch_id = str(record.get("dispatch_id") or "").strip()
            ignore_prefix_lines = _ignore_prefix_lines(record.get("prompt_path"))
            if expected_dispatch_id and ignore_prefix_lines is not None:
                marker = _final_terminal_marker(
                    tail,
                    ignore_prefix_lines=ignore_prefix_lines,
                    kimi_output=False,
                    expected_dispatch_id=expected_dispatch_id,
                    muse_output=True,
                )
        marker_kind = marker.get("kind") if isinstance(marker, dict) else None
        proposed_state = (
            "complete"
            if marker_kind in _OUTPUT_TAIL_SUCCESS_MARKERS
            else "blocked"
            if marker_kind in _OUTPUT_TAIL_BLOCKING_MARKERS
            else str(record.get("state") or "worker_dead")
        )
        proposed_reason = (
            f"marker:{marker_kind}:output_tail_reconciliation"
            if marker_kind
            else record.get("reason") or "muse_output_tail_reconciliation"
        )
        commit_error = _finish_existing_ledger(
            str(record.get("dispatch_id") or ""),
            proposed_state,
            proposed_reason,
            worker_still_alive=False,
            agent="muse",
            dispatch_record={**record, "stdout_path": str(tail)},
        )
        if commit_error:
            out.pop("terminal_marker", None)
            out.pop("last_marker", None)
            out.pop("attention_marker", None)
            out.update(
                tail_path=str(tail),
                tail_mtime=mtime,
                output_tail_reconciliation={
                    "candidate": True,
                    "promoted": False,
                    "reason": "terminal_persistence_unverified",
                    "commit_error": commit_error,
                    "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
                },
            )
            return out
        rows = goalflight_journal.Journal.open_reader(
            record.get("project_root") or Path.cwd()
        ).read_all(
            "SELECT terminal_state, terminal_outcome_json FROM dispatch_attempts "
            "WHERE dispatch_id = ?",
            (str(record.get("dispatch_id") or ""),),
        )
        if rows:
            observation = json.loads(str(rows[0]["terminal_outcome_json"]))
            outcome = observation.get("outcome") if isinstance(observation, dict) else {}
            committed_state = str(
                observation.get("state") or rows[0]["terminal_state"]
            )
            committed_reason = (
                outcome.get("reason") or outcome.get("error")
                if isinstance(outcome, dict)
                else None
            )
            out.update(
                classification=committed_state,
                state=committed_state,
                terminal_state=str(rows[0]["terminal_state"]),
                reason=committed_reason or proposed_reason,
            )
            policy_override = observation.get("muse_policy_override")
            failure = (
                policy_override.get("failure")
                if isinstance(policy_override, dict)
                else None
            )
            if isinstance(failure, dict):
                for key in ("muse_policy_violation", "muse_terminal"):
                    if key in failure:
                        out[key] = failure[key]
            if committed_state != "complete":
                for key in ("terminal_marker", "last_marker", "attention_marker"):
                    out.pop(key, None)
        out["tail_path"] = str(tail)
        out["tail_mtime"] = mtime
        out["output_tail_reconciliation"] = {
            "candidate": True,
            "promoted": True,
            "reason": gate_reason,
            "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
        }
        return out
    if not plausible:
        return _reconcile_draft_artifact_record(record, tail=tail, tail_mtime=mtime)
    # Reconciliation runs on the worker-dead path, after no more output can
    # arrive, so it must scan the WHOLE tail for a terminal marker -- not just the
    # last line. Workers legitimately emit `READY:` then a trailing TL;DR/summary,
    # which left the marker off the last line and produced a false worker_dead
    # (D022). _final_terminal_marker is the watcher's own reconciliation-grade scan
    # (skips fences/diff-hunks/prompt-echoes, takes the last valid marker).
    expected_dispatch_id = str(record.get("dispatch_id") or "").strip()
    ignore_prefix_lines = _ignore_prefix_lines(record.get("prompt_path"))
    if ignore_prefix_lines is None:
        out = dict(record)
        out["tail_path"] = str(tail)
        out["tail_mtime"] = mtime
        out["output_tail_reconciliation"] = {
            "candidate": True,
            "promoted": False,
            "reason": "prompt_unreadable",
            "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
        }
        return out
    marker = (
        _final_terminal_marker(
            tail,
            ignore_prefix_lines=ignore_prefix_lines,
            kimi_output=moonshot_family(record.get("agent")),
            expected_dispatch_id=expected_dispatch_id,
            muse_output=record.get("agent") == "muse",
        )
        if expected_dispatch_id
        else None
    )
    marker_kind = marker.get("kind") if isinstance(marker, dict) else None
    if marker_kind not in _OUTPUT_TAIL_TERMINAL_MARKERS:
        return _reconcile_draft_artifact_record(record, tail=tail, tail_mtime=mtime)
    should_promote, gate_reason = _output_tail_reconcile_gate(record, tail_mtime=mtime)
    if not should_promote:
        # The tail HAS a terminal marker but the gate refused promotion — typically
        # because the worker is still alive (or the tail is too fresh to trust). We must
        # NOT surface that marker as `terminal_marker`/`last_marker`: those are terminal
        # SIGNALS, and a live worker carrying one re-creates the false-done this whole
        # change set fixes (done_code -> 0, normalize_state -> terminal, for a LIVE
        # worker). Keep it as a diagnostic-only observation under the reconciliation key.
        out = dict(record)
        if marker_kind in _OUTPUT_TAIL_SUCCESS_MARKERS:
            out.pop("attention_marker", None)
        out["tail_path"] = str(tail)
        out["tail_mtime"] = mtime
        out["output_tail_reconciliation"] = {
            "candidate": True,
            "promoted": False,
            "reason": gate_reason,
            "observed_marker": marker,  # diagnostic only — NOT a terminal signal
            "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
        }
        return out
    terminal_state = "complete" if marker_kind in _OUTPUT_TAIL_SUCCESS_MARKERS else "blocked"
    out = dict(record)
    out.setdefault("raw_classification", record.get("classification"))
    out.setdefault("raw_state", record.get("state"))
    out.setdefault("raw_terminal_state", record.get("terminal_state"))
    out["classification"] = terminal_state
    out["state"] = terminal_state
    out["terminal_state"] = terminal_state
    out["reason"] = f"marker:{marker.get('kind')}:output_tail_reconciliation"
    out["terminal_marker"] = marker
    out["terminal_marker_source"] = "output_tail"
    out.pop("attention_marker", None)
    out["tail_path"] = str(tail)
    out["tail_mtime"] = mtime
    out["output_tail_reconciliation"] = {
        "candidate": True,
        "promoted": True,
        "reason": gate_reason,
        "idle_threshold_s": _OUTPUT_TAIL_IDLE_RECONCILE_S,
    }
    return out


def _reattach_hint(record: dict) -> str:
    dispatch_id = record.get("dispatch_id") or "<id>"
    return f"worker still alive - re-attach via goalflight_status.py --wait {dispatch_id}"


def _harvest_hint(record: dict) -> str:
    """Name the worktree when a dead dispatch left work behind.

    A worker whose terminal marker was rejected still scores worker_dead, and
    the operator's only recourse was to inspect every worktree by hand. The
    watcher now distinguishes "no marker" from "no work", so the row can say
    WHICH worktree is worth opening and with what command -- the capability
    belongs at the moment of the decision, not in a document.
    """
    reason = str(record.get("reason") or "")
    if "unharvested_work" not in reason:
        return ""
    kind = "a commit" if reason.endswith("committed") else "uncommitted changes"
    leg = record.get("wedge_tree_leg")
    worktree = record.get("worktree_path")
    if isinstance(worktree, str):
        worktree = worktree.strip()
        if not worktree or not Path(worktree).is_absolute():
            worktree = None
    else:
        worktree = None
    if isinstance(leg, dict):
        if worktree is None:
            worktree = leg.get("scan_root") or leg.get("worker_cwd")
            if isinstance(worktree, str):
                worktree = worktree.strip()
                if not worktree or not Path(worktree).is_absolute():
                    worktree = None
            else:
                worktree = None
    if not worktree:
        return (
            f"UNHARVESTED WORK ({kind}) — worktree path not recorded; "
            "find it via the dispatch's worktree before it is reused"
        )
    return (
        f"UNHARVESTED WORK ({kind}) in {worktree}: "
        f"git -C {shlex.quote(worktree)} status --short && "
        f"git -C {shlex.quote(worktree)} log --oneline -3"
    )


def _resume_hint(record: dict) -> str:
    """Name the resume command on a dead dispatch that still has its session.

    Resume exists and works, but it is a SUBCOMMAND matched before argparse is
    built, so the word does not appear in `--help` at all. A controller looking
    for a resume capability the usual way finds nothing and redispatches,
    discarding whatever context the dead worker had accumulated.

    That is not a hypothetical: on 2026-08-24 several independent controllers
    were told "probably need to resume" and none of them used the command; one
    threw away 46k tokens of investigation that had died to a network blip.
    Documentation cannot reach a failure this silent, so the hint is emitted at
    the one moment it is actionable -- next to the dead row itself.

    Returns "" when there is nothing to resume, so a healthy or
    successfully-finished dispatch gains no noise.
    """
    session = record.get("engine_session_id") or record.get("codex_session_id")
    if not session:
        return ""
    state = str(
        record.get("classification") or record.get("terminal_state")
        or record.get("state") or ""
    )
    # Only offer it where resuming is meaningful: a death or an inconclusive
    # stop. A completed dispatch has nothing to continue, and offering resume
    # there would train controllers to ignore the hint.
    resumable = state.startswith(("worker_dead", "idle_timeout", "inconclusive",
                                  "liveness_indeterminate", "stalled", "wedged",
                                  "orphaned", "controller_dead"))
    if not resumable:
        return ""
    dispatch_id = record.get("dispatch_id") or "<id>"
    return (
        f"resumable (session {session}): "
        f"goalflight_dispatch.py resume {dispatch_id} --prompt-file <brief>"
    )


def _dispatch_queue_dir() -> Path:
    return goalflight_ledger.state_dir() / "dispatch-queue"


def _dispatch_queue_depth() -> int | None:
    """Queued ``*.json`` count. None is UNKNOWN, not a measured zero."""
    try:
        return sum(
            1
            for path in _dispatch_queue_dir().iterdir()
            if path.name.endswith(".json")
        )
    except FileNotFoundError:
        return 0
    except OSError:
        return None


def _launchd_drainer_loaded() -> bool | None:
    try:
        proc = subprocess.run(
            ["launchctl", "list", _DRAIN_LAUNCHD_LABEL],
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
        return None
    return proc.returncode == 0


def _drain_process_running() -> bool | None:
    try:
        proc = subprocess.run(
            ["ps", "-axo", "command="],
            capture_output=True,
            text=True,
            timeout=2,
        )
    except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    for command in proc.stdout.splitlines():
        try:
            tokens = shlex.split(command)
        except ValueError:
            continue
        # Match a real drain invocation only: an argv whose program token's
        # basename is goalflight_dispatch.py immediately followed by the exact
        # `drain` subcommand. Substring matching false-positives on lookalike
        # paths or a prompt arg containing the word, which would wrongly
        # suppress the no-drainer WARN.
        for idx, token in enumerate(tokens[:-1]):
            if Path(token).name == "goalflight_dispatch.py" and tokens[idx + 1] == "drain":
                return True
    return False


def _drainer_state() -> bool | None:
    launchd = _launchd_drainer_loaded()
    process = _drain_process_running()
    if launchd is True or process is True:
        return True
    if launchd is False and process is False:
        return False
    return None


def _drainer_live() -> bool:
    """Compatibility predicate: UNKNOWN fails safe as potentially live.

    Dispatch callers use this boolean to decide whether starting or prescribing
    another drainer is safe. Only a definite double-negative permits that.
    Status uses ``_drainer_state`` directly so it can report UNKNOWN.
    """
    return _drainer_state() is not False


def _queue_drainer_warnings() -> list[dict]:
    queue_depth = _dispatch_queue_depth()
    if queue_depth is None:
        return [
            {
                "code": "queue_unreadable",
                "severity": "WARN",
                "queue_depth": None,
                "message": "dispatch queue listing failed; depth unknown (not empty)",
                "remedy": "check permissions on the dispatch-queue directory",
            }
        ]
    if queue_depth <= 0:
        return []
    drainer_live = _drainer_state()
    if drainer_live is True:
        return []
    if drainer_live is None:
        # Starting another drain pass is unsafe while both process probes are
        # unavailable; report UNKNOWN without prescribing duplicate launch.
        return [
            {
                "code": "queue_drainer_unknown",
                "severity": "WARN",
                "queue_depth": queue_depth,
                "message": (
                    f"{queue_depth} queued dispatch request(s); "
                    "drain worker liveness could not be measured"
                ),
                "remedy": "restore launchctl/ps visibility, then recheck drainer liveness",
            }
        ]
    return [
        {
            "code": _QUEUE_PENDING_NO_DRAINER,
            "severity": "WARN",
            "queue_depth": queue_depth,
            "message": f"{queue_depth} queued dispatch request(s) with no live drain worker detected",
            "remedy": (
                "confirm with `launchctl list com.goalflight.drain`; "
                "restore the scheduled drainer or run one manual drain pass"
            ),
        }
    ]


def this_project_root() -> str | None:
    """Worktree-collapsed canonical project root, or None outside a project."""
    try:
        cwd = str(Path.cwd())
    except _EXPECTED_OPTIONAL_ERRORS:
        return None
    # None: not a project. Do not pretend we are in some other store.
    root = goalflight_task.resolve_project_root_for_read(cwd)
    return str(root) if root is not None else None


def _record_is_structurally_terminal(record: object) -> bool:
    """Recognize immutable rows without opening tails or status sidecars."""
    if not isinstance(record, dict):
        return True
    return any(
        dispatch_states.is_terminal_state(record.get(key))
        for key in ("state", "terminal_state", "classification")
    )


def _reconcile_worker_journal_outbox(record: dict) -> None:
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    if not dispatch_id or os.environ.get("GOALFLIGHT_DISPATCH_ID"):
        return
    try:
        import goalflight_messages
        import goalflight_dispatch_paths

        outbox_dir = goalflight_dispatch_paths.worker_question_outbox_dir(dispatch_id)
        goalflight_messages.project_worker_journal_outbox(
            dispatch_id,
            outbox_dir=outbox_dir,
            messages_dir=goalflight_messages.default_messages_dir(),
            min_first_record_age_s=_WORKER_JOURNAL_OUTBOX_STATUS_GRACE_S,
        )
    except Exception:
        # This bounded status poll is a fallback for outboxes the watcher did
        # not drain; a later watcher or status pass can retry journal writes.
        return


def reconcile_fast_plane_record(
    record: dict,
    *,
    retain_status_snapshot: bool = False,
    tail_hint_required: bool = False,
) -> dict:
    """Apply presentation recovery to one already-retained fast-plane row.

    The caller owns the bound.  Fleet retention invokes this only for its small
    live-plus-warm union, so READY recovery and newer sidecars remain truthful
    without reopening every permanent terminal record in runs.d.
    """
    staged = dict(record)
    if "_wait_status_snapshot" not in staged:
        staged["_wait_status_snapshot"] = _status_json_payload(record)
    status_snapshot = staged.get("_wait_status_snapshot")
    expected_dispatch_id = str(staged.get("dispatch_id") or "").strip()
    if (
        expected_dispatch_id
        and isinstance(status_snapshot, dict)
        and _record_has_attention_marker(
            {
                "dispatch_id": expected_dispatch_id,
                "attention_marker": status_snapshot.get("attention_marker"),
            }
        )
    ):
        staged["attention_marker"] = status_snapshot["attention_marker"]
    hinted_terminal = bool(
        expected_dispatch_id
        and isinstance(status_snapshot, dict)
        and (
            _validated_terminal_marker(
                status_snapshot,
                expected_dispatch_id=expected_dispatch_id,
            )
            or _record_has_attention_marker(
                {
                    "dispatch_id": expected_dispatch_id,
                    "attention_marker": status_snapshot.get("attention_marker"),
                }
            )
        )
    )
    # Machine-wide status keeps the exhaustive recovery path. The fleet caller
    # has already bounded rows, then requires the sidecar's scraped marker hint
    # before paying for a whole-tail scan; READY plus trailing prose carries
    # exactly that hint even though it was not position-promoted by the watcher.
    candidate = (
        _reconcile_output_tail_record(staged)
        if not tail_hint_required or hinted_terminal
        else staged
    )
    reconciled = _decorate_trace_status(candidate)
    sidecar_for_hold = (
        reconciled.get("_wait_status_snapshot")
        if isinstance(reconciled.get("_wait_status_snapshot"), dict)
        else None
    )
    hold = goalflight_ledger.sidecar_terminal_hold(
        reconciled,
        sidecar=sidecar_for_hold,
    )
    if hold is not None:
        reconciled["sidecar_hold"] = hold["liveness"]
        reconciled["sidecar_hold_reason"] = hold["reason"]
    else:
        reconciled.pop("sidecar_hold", None)
        reconciled.pop("sidecar_hold_reason", None)
    _reconcile_worker_journal_outbox(reconciled)
    if not retain_status_snapshot:
        reconciled.pop("_wait_status_snapshot", None)
    return reconciled


def status_payload(*, reconcile_terminal_history: bool = True) -> dict:
    """Build aggregate status, optionally omitting immutable-history probes.

    The normal controller status surface keeps terminal tail reconciliation for
    recovery. Short-poll projections already have an event-driven slow-history
    repair path, so repeating that recovery scan for every permanent runs.d row
    is both redundant and catastrophically expensive on a mature machine.
    """
    with goalflight_capacity.StateLock():
        capacity_state = goalflight_capacity.load_state()
    goalflight_capacity.prune_state(capacity_state)
    rate_pressure = goalflight_capacity.current_rate_pressure(argparse.Namespace())
    dispatch = goalflight_ledger.status_payload()
    projected_records = []
    for record in dispatch.get("records", []):
        if not reconcile_terminal_history and _record_is_structurally_terminal(record):
            _reconcile_worker_journal_outbox(record)
            projected_records.append(record)
            continue
        projected_records.append(reconcile_fast_plane_record(record))
    dispatch = dict(dispatch, records=projected_records)
    return {
        "schema": "goalflight.status.aggregate.v1",
        "capacity": goalflight_capacity.profile(argparse.Namespace()),
        "capacity_state": capacity_state,
        "rate_pressure": rate_pressure,
        "dispatch": dispatch,
        "warnings": _queue_drainer_warnings(),
    }


def _decorate_trace_status(record: dict) -> dict:
    """Surface the watcher's cached second liveness channel without classifying."""
    sidecar = _status_json_payload(record)
    if not sidecar:
        return record
    out = dict(record)
    for key in ("trace_path", "trace_mtime", "trace_active"):
        if key in sidecar:
            out[key] = sidecar[key]
    # status.json.state is a heartbeat copy, not a second lifecycle
    # authority. A finished ledger/journal row must not be resurrected as
    # live salvage or trace-running by a sidecar frozen at running/stalled.
    if _record_is_structurally_terminal(record):
        return out
    if sidecar.get("liveness_state") == "running_via_trace":
        out["liveness_state"] = "running_via_trace"
    if sidecar.get("state") in {"long_running", "long_running_review"}:
        out["trace_attention_state"] = sidecar["state"]
    for key in ("wedge_verdict", "wedge_status_line", "wedge_unknown_reason", "wedge_socket_state"):
        if key in sidecar:
            out[key] = sidecar[key]
    if sidecar.get("state") in {"worker_stalled_candidate", "worker_wedged"}:
        # Live salvage CANDIDATE: process still exists. Overlay so a
        # controller can distinguish "maybe stuck, tree may hold finished
        # work" from worker_dead without terminalizing the ledger row.
        # wedge_verdict is the three-state word; this state stays non-terminal.
        out["state"] = "worker_stalled_candidate"
        out["liveness_state"] = "worker_stalled_candidate"
        evidence = sidecar.get("wedge_evidence")
        if isinstance(evidence, dict):
            out["wedge_evidence"] = evidence
        if sidecar.get("reason"):
            out.setdefault("reason", sidecar["reason"])
    return out


def scope_payload(payload: dict, project_root: str | None) -> dict:
    """Filter dispatch records + lease details to ``project_root``. Always records
    a machine-wide active-lease count so capacity gating still sees true load."""
    leases = payload["capacity_state"].get("leases", {})
    machine_active = sum(1 for l in leases.values() if l.get("state") == "active")
    out = dict(payload)
    out["scope"] = {"project_root": project_root, "machine_active_leases": machine_active}
    if project_root is None:
        return out
    out["capacity_state"] = dict(
        payload["capacity_state"],
        leases={k: v for k, v in leases.items() if v.get("project_root") == project_root},
    )
    out["dispatch"] = dict(
        payload["dispatch"],
        records=[
            r
            for r in payload["dispatch"].get("records", [])
            if r.get("project_root") == project_root
        ],
    )
    out["rate_pressure"] = goalflight_quota_stuck.decorate_pressure_payload(
        payload.get("rate_pressure") or {},
        out["dispatch"].get("records", []),
        window_seconds=int((payload.get("rate_pressure") or {}).get("window_seconds") or 600),
    )
    return out


def _dashboard_status_row(record: dict) -> dict:
    classification = goalflight_ledger.classify(record)
    terminal_state = record.get("terminal_state") or goalflight_ledger.terminal_state_for(
        record.get("state"),
        record.get("reason") or record.get("error"),
    )
    if goalflight_ledger.live_timeout_outcome(
        record,
        state=record.get("terminal_state") or record.get("state"),
        identity_record=record,
    ):
        terminal_state = "unknown"
    elif classification in {"unknown_no_pid", "identity_indeterminate"}:
        terminal_state = "unknown"
    if goalflight_ledger._is_detached_controller_dead_record(record):  # noqa: SLF001
        if classification == "expected_live" or classification in {
            "unknown_no_pid",
            "identity_indeterminate",
        } or str(classification).startswith("stale_"):
            terminal_state = "unknown"
        elif classification == "worker_dead":
            terminal_state = "worker_dead"
    return {
        "dispatch_id": record.get("dispatch_id"),
        "agent": record.get("agent"),
        "engine": str(record.get("engine") or goalflight_ledger.infer_engine(record.get("agent"))),
        "shape": goalflight_ledger.infer_shape(record),
        "transport": record.get("transport"),
        "state": record.get("state"),
        "classification": classification,
        "terminal_state": terminal_state,
        "liveness_state": record.get("liveness_state"),
        "worker_pid": record.get("worker_pid"),
        "worker_identity": record.get("worker_identity"),
        "worker_still_alive": record.get("worker_still_alive"),
        "project_root": record.get("project_root"),
        "prompt_path": record.get("prompt_path"),
        "engine_session_id": record.get("engine_session_id"),
        "codex_session_id": record.get("codex_session_id"),
        "worktree_path": record.get("worktree_path"),
        "stdout_path": record.get("stdout_path"),
        "stderr_path": record.get("stderr_path"),
        "status_path": record.get("status_path"),
        "os_sandbox": record.get("os_sandbox"),
        "started_at": record.get("started_at"),
        "ended_at": record.get("ended_at"),
        "updated_at": record.get("updated_at"),
        "reason": record.get("reason"),
        "error": record.get("error"),
        "attention_marker": _status_json_payload(record).get("attention_marker"),
        "task_id": record.get("task_id"),
        "task_ids": record.get("task_ids"),
    }


def _dashboard_status_records(project_root: str | None) -> list[dict]:
    records = goalflight_ledger.read_records(
        recent_window_days=goalflight_ledger.STATUS_RECENT_WINDOW_DAYS,
        vanished="absent",
    )
    if project_root is not None:
        records = [record for record in records if record.get("project_root") == project_root]
    return [
        _reconcile_output_tail_record(_dashboard_status_row(record))
        for record in records
    ]


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _parse_utc(value: object) -> dt.datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def _elapsed_s(started_at: object, *, now: dt.datetime) -> float | None:
    started = _parse_utc(started_at)
    if started is None:
        return None
    elapsed = (now - started).total_seconds()
    if elapsed < 0:
        return None
    return round(elapsed, 1)


def _tail_idle_s(path: object, *, now_epoch: float) -> float | None:
    if not path:
        return None
    try:
        return max(0.0, now_epoch - Path(str(path)).expanduser().stat().st_mtime)
    except (OSError, ValueError):
        return None


def _split_task_ids(value: object) -> list[str]:
    values = value if isinstance(value, list) else [value]
    out: list[str] = []
    for raw in values:
        if not isinstance(raw, str):
            continue
        for part in raw.split(","):
            item = part.strip()
            if item and item not in out:
                out.append(item)
    return out


def _task_ids_by_dispatch(records: list[dict]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for record in records:
        dispatch_id = record.get("dispatch_id")
        if not isinstance(dispatch_id, str) or not dispatch_id:
            continue
        task_ids = []
        task_ids.extend(_split_task_ids(record.get("task_id")))
        task_ids.extend(_split_task_ids(record.get("task_ids")))
        for task_id in task_ids:
            out.setdefault(dispatch_id, [])
            if task_id not in out[dispatch_id]:
                out[dispatch_id].append(task_id)
    return out


def _read_json_object(path_value: object) -> dict:
    if not isinstance(path_value, str) or not path_value:
        return {}
    try:
        payload = json.loads(Path(path_value).read_text(encoding="utf-8", errors="replace"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _last_nonempty_tail_line(path_value: object) -> str | None:
    if not isinstance(path_value, str) or not path_value:
        return None
    path = Path(path_value)
    try:
        with goalflight_terminal.open_tail_reader(path) as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            start = max(0, size - 64 * 1024)
            fh.seek(start)
            text = fh.read().decode("utf-8", errors="replace")
            if start > 0:
                text = text.lstrip("\ufffd")
    except OSError:
        return None
    for line in reversed(text.splitlines()):
        stripped = line.strip()
        if stripped:
            return stripped[:200]
    return None


def _dashboard_marker(value: object) -> dict[str, str] | None:
    if not isinstance(value, dict):
        return None
    kind = value.get("kind")
    text = value.get("text")
    if not isinstance(kind, str) or not kind:
        return None
    return {"kind": kind, "text": text if isinstance(text, str) else ""}


def _dashboard_count_bucket(record: dict) -> str:
    cls = str(record.get("classification") or record.get("state") or "")
    state = str(record.get("state") or "")
    terminal = str(record.get("terminal_state") or "")
    if cls in {"worker_stalled_candidate", "worker_wedged"} or state in {
        "worker_stalled_candidate",
        "worker_wedged",
    }:
        return "stalled"
    if done_code(record) == 1:
        return "running"
    if cls in {"worker_dead", "stale_dead"} or state == "worker_dead" or terminal == "worker_dead":
        return "worker_dead"
    if cls in {"idle_timeout", "wedged", "stalled", "liveness_indeterminate"} or state in {
        "idle_timeout",
        "wedged",
        "stalled",
        "liveness_indeterminate",
    }:
        return "stalled"
    if cls in dispatch_states.SUCCESS_TERMINAL_RECORD_STATES or terminal == "complete":
        return "worker_finished"
    return "worker_failed"


def dashboard_status_payload(project_root: str | Path | None) -> dict:
    if project_root is None:
        root = None
    else:
        resolved = goalflight_task.resolve_project_root_for_read(str(project_root))
        # Unresolved: keep the given string as a filter key. Passing None
        # would mean all-projects and invent a machine-wide count.
        root = str(resolved) if resolved is not None else str(project_root)
    generated_at = _utc_now()
    now = dt.datetime.now(dt.timezone.utc)
    records = _dashboard_status_records(root)
    task_ids_by_dispatch = _task_ids_by_dispatch(records)
    counts = {key: 0 for key in _DASHBOARD_COUNT_KEYS}
    dispatches: list[dict] = []
    for record in records:
        bucket = _dashboard_count_bucket(record)
        if bucket in counts:
            counts[bucket] += 1
        status_sidecar = _read_json_object(record.get("status_path"))
        marker = _dashboard_marker(
            status_sidecar.get("terminal_marker")
            or status_sidecar.get("last_marker")
        )
        tail_path = status_sidecar.get("tail_path") or record.get("stdout_path")
        activity_path = (
            tail_path
            or status_sidecar.get("trace_path")
            or record.get("trace_path")
        )
        idle_s = _tail_idle_s(activity_path, now_epoch=time.time())
        dispatches.append(
            {
                "dispatch_id": record.get("dispatch_id"),
                "agent": record.get("agent"),
                "shape": record.get("shape"),
                "state": record.get("state"),
                "classification": record.get("classification"),
                # Reconciled liveness verdict for the lane consumer: stale
                # ledger rows can claim state=running forever, so raw state
                # must not decide what counts as "in flight".
                "live": bucket in ("running", "stalled"),
                "task_ids": task_ids_by_dispatch.get(str(record.get("dispatch_id")), []),
                "started_at": record.get("started_at"),
                "ended_at": record.get("ended_at"),
                "age_s": _elapsed_s(record.get("started_at"), now=now),
                # Watcher status is intentionally quiet between state changes;
                # derive activity age from worker output, not a watcher
                # heartbeat or its frozen seconds_since_event observation.
                "idle_s": round(idle_s, 1) if idle_s is not None else None,
                "tail_last_line": _last_nonempty_tail_line(tail_path),
                "marker": marker,
                "status_path": record.get("status_path"),
                "os_sandbox": record.get("os_sandbox"),
            }
        )
    return {
        "schema": 1,
        "generated_at": generated_at,
        "project_root": root,
        "dispatches": dispatches,
        "counts": counts,
    }


def _json_for_script(value: object) -> str:
    return (
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True)
        .replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def write_script_data_js(
    path: Path,
    payload: dict,
    *,
    global_name: str,
) -> None:
    """Atomically publish a JSON payload for a ``file://`` script include.

    ``global_name`` is deliberately restricted to one JavaScript identifier;
    callers supply data, never executable source.  Keeping this publisher here
    makes the existing script-safe JSON primitive a public shared boundary for
    projections without making the local status authority import them.
    """
    if re.fullmatch(r"[A-Za-z_$][A-Za-z0-9_$]*", global_name) is None:
        raise ValueError(f"invalid JavaScript global name: {global_name!r}")
    text = (
        "// generated by goalflight_status.py; do not edit by hand.\n"
        f"window.{global_name} = "
        + _json_for_script(payload)
        + ";\n"
    )
    tmp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            delete=False,
        ) as fh:
            tmp_name = fh.name
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except _EXPECTED_OPTIONAL_ERRORS:
        if tmp_name:
            with contextlib.suppress(OSError):
                Path(tmp_name).unlink()
        raise


def _write_status_data_js(path: Path, payload: dict) -> None:
    """Backward-compatible status-dashboard publisher."""
    write_script_data_js(path, payload, global_name="GF_STATUS")


def export_dashboard_status(project_root: str | Path | None, path: str | Path | None = None) -> Path | None:
    if project_root is None:
        return None
    root = goalflight_task.resolve_project_root(str(project_root))
    target = Path(path).expanduser().resolve() if path is not None else root / "dashboard" / "status-data.js"
    if not target.parent.is_dir():
        return None
    try:
        _write_status_data_js(target, dashboard_status_payload(root))
    except OSError:
        if not target.parent.is_dir():
            return None
        raise
    return target


def terminal_marker_done_code(
    record: dict,
    *,
    worker_alive: bool | None = None,
) -> int | None:
    """Return the marker verdict, or None without a validated terminal marker."""
    marker = _record_marker_info(record)
    if marker is None:
        candidate = record.get("attention_marker")
        dispatch_id = str(record.get("dispatch_id") or "").strip()
        if (
            isinstance(candidate, dict)
            and candidate.get("kind") in _OUTPUT_TAIL_TERMINAL_MARKERS
            and _terminal_marker_matches_dispatch(candidate, dispatch_id)
        ):
            marker = candidate
    if marker is None:
        return None
    # A validated success marker is the worker's completion evidence. Current
    # process liveness still gates destructive actions, but cannot keep --wait
    # open after the worker has signed off.
    if marker.get("kind") in _OUTPUT_TAIL_SUCCESS_MARKERS:
        return 0
    if marker.get("kind") == "BLOCKED":
        if _record_has_committed_blocked_state(record):
            return 0
        if worker_alive is None:
            liveness = _wait_worker_liveness(record)
            if liveness == _WAIT_LIVENESS_CONFIRMED_DEAD:
                return 0
            if liveness in {
                _WAIT_LIVENESS_CONFIRMED_ALIVE,
                _WAIT_LIVENESS_ALIVE_PROBABLE,
            }:
                return 1
            return 2
        return 1 if worker_alive else 0
    # A worker parked on USER-CONFIRM:/USER-NEED: is alive because it is
    # waiting for the controller, so these protocol-backed attention markers
    # still resolve the wait while the worker is running.
    if _record_has_attention_marker(record):
        return 0
    if worker_alive is None:
        liveness = _wait_worker_liveness(record)
        worker_alive = liveness in {
            _WAIT_LIVENESS_CONFIRMED_ALIVE,
            _WAIT_LIVENESS_ALIVE_PROBABLE,
        }
    return 1 if worker_alive else 0


def done_code(record: dict, *, worker_alive: bool | None = None) -> int:
    """0 = wait satisfied or attention needed, 1 = live, 2 = ambiguous."""
    cls = record.get("classification") or record.get("state") or "unknown"
    # A parked-for-a-human STATE outranks everything below, and is checked
    # first because it is the only wake signal that is MEASURED rather than
    # scraped: the ACP runner writes it from a protocol event, so no amount of
    # worker prose can forge it and no liveness check can contradict it (the
    # worker is alive precisely because it stopped to ask).
    if dispatch_states.is_attention_state(record.get("state")) or dispatch_states.is_attention_state(
        record.get("classification")
    ):
        return 0
    # Durable terminal authority cannot be contradicted by a still-live
    # process. This includes a P2 journal transition/outbox pair and two
    # independently published file snapshots that corroborate each other.
    if record.get("_wait_journal_terminal") or record.get(
        "_wait_file_snapshots_corroborated"
    ):
        liveness_record = _wait_liveness_record(record)
        if (
            liveness_record is not None
            and goalflight_ledger.live_timeout_outcome(
                record,
                state=record.get("terminal_state") or record.get("state"),
                identity_record=liveness_record,
            )
        ):
            return 1
        return 0
    # A final attention marker is a reason for --wait to wake even though
    # BLOCKED remains nonterminal until the worker is proven dead or committed.
    if (
        isinstance(record.get("attention_marker"), dict)
        and _record_has_attention_marker(record)
    ) or (worker_alive is True and _record_has_attention_marker(record)):
        return 0
    marker_code = terminal_marker_done_code(record, worker_alive=worker_alive)
    if marker_code is not None:
        # Marker-specific liveness policy is applied above: success and
        # protocol-backed question markers resolve on their marker, while
        # BLOCKED waits for confirmed death or committed terminal state.
        return marker_code
    if _needs_liveness_recheck(record):
        if worker_alive is None:
            worker_alive = _rechecked_worker_alive(record)
        return 1 if worker_alive is True else 2 if worker_alive is None else 0
    if cls == _LIVE_CLASS:
        return 1
    if cls in {"queued_capacity", "waiting_capacity", "queued"}:
        # Queued for a capacity slot: live by definition (the launcher is
        # polling acquire; the wait deadline bounds it). Without this branch
        # the raw-state fallback would misreport a queued dispatch as DONE.
        return 1
    # stale_dead is a measured negative identity probe, not unknown liveness.
    # --wait must resolve it; treating it like identity_indeterminate hangs
    # the controller forever. Other stale_* reasons stay ambiguous.
    if cls == "stale_dead":
        return 0
    if cls in _AMBIGUOUS_CLASS or cls.startswith("stale_"):
        return 2
    if (
        dispatch_states.is_terminal_state(cls)
        or dispatch_states.is_terminal_state(record.get("state"))
        or dispatch_states.is_terminal_state(record.get("terminal_state"))
    ):
        return 0
    return 2


def _terminal_done_code(record: dict, *, worker_alive: bool | None = None) -> int:
    """Classify dispatch terminality, excluding a live BLOCKED attention wake."""
    if record.get("_wait_journal_terminal") or record.get(
        "_wait_file_snapshots_corroborated"
    ):
        liveness_record = _wait_liveness_record(record)
        if (
            liveness_record is not None
            and goalflight_ledger.live_timeout_outcome(
                record,
                state=record.get("terminal_state") or record.get("state"),
                identity_record=liveness_record,
            )
        ):
            return 1
        return 0
    marker_code = terminal_marker_done_code(record, worker_alive=worker_alive)
    if marker_code is not None:
        return marker_code
    return done_code(record, worker_alive=worker_alive)


def find_record(payload: dict, dispatch_id: str) -> dict | None:
    for r in payload["dispatch"].get("records", []):
        if r.get("dispatch_id") == dispatch_id:
            return r
    return None


def find_record_or_read(
    payload: dict, dispatch_id: str, project_root: str | None
) -> dict | None:
    """Find a retained row, then fall back to one id-bound ledger read."""
    record = find_record(payload, dispatch_id)
    if record is not None:
        return record
    raw = goalflight_ledger.read_record(dispatch_id)
    if not isinstance(raw, dict):
        return None
    if project_root is not None and raw.get("project_root") != project_root:
        return None
    return _dashboard_status_row(raw)


def _payload_with_explicit_wait_records(scoped_payload: dict, machine_payload: dict, wait_ids: list[str]) -> dict:
    scoped_records = list(scoped_payload["dispatch"].get("records", []))
    present = {r.get("dispatch_id") for r in scoped_records}
    missing = [dispatch_id for dispatch_id in wait_ids if dispatch_id not in present]
    if not missing:
        return scoped_payload
    machine_records = machine_payload.get("dispatch", {}).get("records", [])
    additions = [
        r
        for r in machine_records
        if r.get("dispatch_id") in missing and r.get("dispatch_id") not in present
    ]
    if not additions:
        return scoped_payload
    out = dict(scoped_payload)
    out["dispatch"] = dict(scoped_payload["dispatch"], records=scoped_records + additions)
    return out


def _wait_raw_record(dispatch_id: str) -> dict | None:
    """Read exactly one id-bound runs.d row; never enumerate dispatch history."""
    raw = goalflight_ledger.read_record(dispatch_id)
    if not isinstance(raw, dict) or raw.get("dispatch_id") != dispatch_id:
        return None
    return raw


def _wait_status_sidecar(raw: dict | None, dispatch_id: str) -> dict:
    """Read one status publication and enforce its dispatch binding."""
    if not isinstance(raw, dict):
        return {}
    sidecar = _status_json_payload(raw)
    if not sidecar or sidecar.get("dispatch_id") not in (None, dispatch_id):
        return {}
    return sidecar


def _wait_json_object(value: object) -> dict:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value:
        return {}
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _wait_journal_presence(project_root: str) -> bool | None:
    """Return present, absent, or unobservable without collapsing ``EACCES``."""
    try:
        path = goalflight_journal.resolve_journal_path(project_root)
    except (OSError, RuntimeError, ValueError):
        return False
    try:
        os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError:
        return False
    return True


def _open_wait_journal_reader(project_root: str):
    opener = goalflight_journal.Journal.open_reader
    if not callable(opener):
        raise AttributeError("Journal.open_reader is missing or not callable")
    return opener(project_root)


def _wait_authority_rows(
    wait_ids: list[str],
    raw_records: dict[str, dict | None],
    *,
    project_root: str | None,
    journal_cache: dict[str, object | None],
) -> dict[str, dict]:
    """Read journal attempt+outbox authority for only the requested ids."""
    grouped: dict[str, list[str]] = {}
    for dispatch_id in wait_ids:
        raw = raw_records.get(dispatch_id) or {}
        root_value = raw.get("project_root") or project_root or str(Path.cwd())
        resolved = goalflight_task.resolve_project_root_for_read(str(root_value))
        # Unresolved: group by the stored string. That is a dict key, not a
        # store write, and not a claim that we canonicalized the checkout.
        root_key = (
            str(resolved)
            if resolved is not None
            else str(Path(str(root_value)).resolve(strict=False))
        )
        grouped.setdefault(root_key, []).append(dispatch_id)

    authority: dict[str, dict] = {}
    for root_key, dispatch_ids in grouped.items():
        if root_key not in journal_cache:
            try:
                journal_cache[root_key] = _open_wait_journal_reader(root_key)
            except _EXPECTED_OPTIONAL_ERRORS:
                journal_exists = _wait_journal_presence(root_key)
                # None means a legacy/tmp project with no journal. False means
                # authority exists but cannot be read, which must fail closed.
                journal_cache[root_key] = None if journal_exists is None else False
        journal = journal_cache[root_key]
        if journal is None:
            continue
        if journal is False:
            for dispatch_id in dispatch_ids:
                authority[dispatch_id] = {"_wait_journal_error": True}
            continue
        placeholders = ",".join("?" for _ in dispatch_ids)
        try:
            rows = journal.read_all(
                """
                SELECT a.dispatch_id, a.lifecycle_state, a.terminal_state,
                       a.terminal_outcome_json, a.terminal_at,
                       o.event_type, o.payload_json, o.projected_at
                FROM dispatch_attempts AS a
                LEFT JOIN terminal_outbox AS o
                  ON o.attempt_id = a.attempt_id
                 AND o.transition_id = a.terminal_transition_id
                WHERE a.project_root = ?
                  AND a.dispatch_id IN ("""
                + placeholders
                + ")",
                (root_key, *dispatch_ids),
            )
        except _EXPECTED_OPTIONAL_ERRORS:
            journal_cache[root_key] = False
            for dispatch_id in dispatch_ids:
                authority[dispatch_id] = {"_wait_journal_error": True}
            continue
        for row in rows:
            item = dict(row)
            dispatch_id = str(item.get("dispatch_id") or "")
            if dispatch_id in dispatch_ids:
                authority[dispatch_id] = item
    return authority


def _wait_authority_marker(
    dispatch_id: str,
    authority: dict,
) -> dict | None:
    observation = _wait_json_object(authority.get("terminal_outcome_json"))
    outcome = observation.get("outcome")
    error = outcome.get("error") if isinstance(outcome, dict) else None
    event_type = str(authority.get("event_type") or "")
    terminal_state = str(authority.get("terminal_state") or "")
    kind = (
        "USER-NEED"
        if event_type == "user_need"
        else "USER-CONFIRM"
        if event_type == "user_confirm"
        else "COMPLETE"
        if event_type == "result" or terminal_state == "complete"
        else "BLOCKED"
        if event_type == "blocked"
        else str(error.get("marker_kind"))
        if isinstance(error, dict) and error.get("marker_kind")
        else ""
    )
    if kind not in _OUTPUT_TAIL_TERMINAL_MARKERS:
        return None
    outbox = _wait_json_object(authority.get("payload_json"))
    text = str(
        (error.get("text") if isinstance(error, dict) else None)
        or outbox.get("text")
        or f"dispatch terminal: {terminal_state or kind.lower()}"
    )
    if text != dispatch_id and not text.startswith(f"{dispatch_id} "):
        text = f"{dispatch_id} — {text}"
    return {"kind": kind, "text": text}


def _wait_record_from_snapshots(
    dispatch_id: str,
    raw: dict | None,
    sidecar: dict,
    authority: dict | None,
) -> dict | None:
    """Build one immutable-enough per-cycle verdict source for one dispatch."""
    if raw is None and authority is None:
        return None
    record = dict(raw or {"dispatch_id": dispatch_id})
    record["dispatch_id"] = dispatch_id
    record["_wait_snapshot_complete"] = True
    record["_wait_ledger_snapshot"] = dict(raw or {})
    record["_wait_status_snapshot"] = dict(sidecar)
    provisional_blocked_marker = _validated_terminal_marker(
        {
            "terminal_marker": goalflight_terminal.normalize_attention_marker(
                sidecar.get("attention_marker")
            )
        },
        expected_dispatch_id=dispatch_id,
    )
    if (
        provisional_blocked_marker is not None
        and provisional_blocked_marker.get("kind") != "BLOCKED"
    ):
        provisional_blocked_marker = None
    if provisional_blocked_marker is not None:
        record["attention_marker"] = provisional_blocked_marker
        if _record_is_structurally_terminal(record):
            record.pop("attention_marker", None)
            provisional_blocked_marker = None

    # These are liveness/progress observations, not terminal authority. Copy
    # them from the same sidecar generation used by the rest of this record.
    for key in (
        "trace_path",
        "trace_mtime",
        "trace_active",
        "liveness_state",
        "pgroup_cpu_pct",
        "watcher_pid",
    ):
        if key in sidecar:
            record[key] = sidecar[key]
    identity = sidecar.get("expected_worker_identity")
    if not isinstance(identity, dict):
        identity = sidecar.get("worker_identity")
    if not isinstance(identity, dict):
        identity = None
    if isinstance(identity, dict):
        record["worker_identity"] = identity
    pid = sidecar.get("worker_pid") or (identity or {}).get("pid")
    if pid:
        record["worker_pid"] = pid
    tail_path = sidecar.get("tail_path")
    if tail_path:
        record["tail_path"] = tail_path
        record.setdefault("stdout_path", tail_path)
    provisional_blocked_liveness = (
        _wait_worker_liveness(record)
        if provisional_blocked_marker is not None
        else None
    )

    if (authority or {}).get("_wait_journal_error"):
        ledger_state = str((raw or {}).get("state") or "")
        sidecar_state = str(sidecar.get("state") or "")
        ledger_marker = _position_validated_marker(raw)
        sidecar_marker = _position_validated_marker(sidecar)
        marker_kind = (ledger_marker or {}).get("kind")
        marker_matches_state = (
            marker_kind in _OUTPUT_TAIL_SUCCESS_MARKERS
            if ledger_state in dispatch_states.SUCCESS_TERMINAL_RECORD_STATES
            else marker_kind in _OUTPUT_TAIL_BLOCKING_MARKERS
        )
        if (
            raw is not None
            and ledger_state == sidecar_state
            and dispatch_states.is_terminal_state(ledger_state)
            and ledger_marker is not None
            and ledger_marker == sidecar_marker
            and _terminal_marker_matches_dispatch(ledger_marker, dispatch_id)
            and marker_matches_state
        ):
            record.update(
                state=ledger_state,
                classification=ledger_state,
                terminal_state=ledger_state,
                terminal_marker=ledger_marker,
                _wait_journal_error=True,
                _wait_file_snapshots_corroborated=True,
            )
            return _decorate_trace_status(record)

        # A missing or contradictory file snapshot cannot replace the journal.
        for key in ("terminal_state", "terminal_marker", "last_marker", "markers"):
            record.pop(key, None)
        record["state"] = "journal_unavailable"
        record["classification"] = "journal_unavailable"
        record["_wait_journal_error"] = True
        return _decorate_trace_status(record)

    lifecycle = str((authority or {}).get("lifecycle_state") or "")
    if lifecycle in goalflight_journal.ATTEMPT_FINAL_STATES:
        observation = _wait_json_object(authority.get("terminal_outcome_json"))
        terminal_state = str(authority.get("terminal_state") or "unknown")
        record.update(
            state=terminal_state,
            classification=terminal_state,
            terminal_state=terminal_state,
            ended_at=authority.get("terminal_at") or record.get("ended_at"),
            _wait_journal_terminal=True,
        )
        observed_state = str(observation.get("state") or "")
        if observed_state and observed_state != terminal_state:
            record["terminal_observation_state"] = observed_state
        if "worker_still_alive" in observation:
            record["worker_still_alive"] = observation["worker_still_alive"]
        outcome = observation.get("outcome")
        if isinstance(outcome, dict):
            error = outcome.get("error")
            if error not in (None, ""):
                record["error"] = error
                record["reason"] = error
            elif outcome.get("reason") not in (None, ""):
                record["reason"] = outcome["reason"]
        marker = _wait_authority_marker(dispatch_id, authority)
        if marker is not None:
            record["terminal_marker"] = marker
        record.pop("attention_marker", None)
        sidecar_marker = _validated_terminal_marker(
            sidecar,
            expected_dispatch_id=dispatch_id,
        )
        if sidecar_marker is not None and sidecar_marker != marker:
            record["superseded_terminal_marker"] = {
                **sidecar_marker,
                "superseded": True,
                "superseded_by": marker,
            }
        return record

    if lifecycle in goalflight_journal.ATTEMPT_LIVE_STATES:
        # Journal state wins a torn terminal sidecar/ledger publication. Do not
        # let scraped marker text manufacture a terminal transition.
        record["state"] = {
            goalflight_journal.ATTEMPT_PREPARED: "queued",
            goalflight_journal.ATTEMPT_STARTING: "starting",
            goalflight_journal.ATTEMPT_RUNNING: "running",
        }[lifecycle]
        for key in ("terminal_state", "terminal_marker", "last_marker", "markers"):
            record.pop(key, None)
    else:
        # Pre-journal/tmp seams. Sidecar state is a heartbeat copy of
        # lifecycle, not a second authority. A finished ledger must not be
        # resurrected by a sidecar frozen at running (the ledger-finish
        # path does not, and must not, rewrite status.json).
        ledger_terminal = _record_is_structurally_terminal(record)
        if sidecar.get("state") and not ledger_terminal:
            record["state"] = sidecar["state"]
        if sidecar.get("terminal_state") and not ledger_terminal:
            record["terminal_state"] = sidecar["terminal_state"]
        marker = _validated_terminal_marker(sidecar, expected_dispatch_id=dispatch_id)
        if marker is not None:
            blocked_marker_is_terminal = (
                marker.get("kind") != "BLOCKED"
                or _record_has_committed_blocked_state(record)
                or _wait_worker_liveness(record) == _WAIT_LIVENESS_CONFIRMED_DEAD
            )
            if blocked_marker_is_terminal:
                record["terminal_marker"] = marker

    record["classification"] = goalflight_ledger.classify(record)
    if _record_is_structurally_terminal(record) and provisional_blocked_marker is None:
        record.pop("attention_marker", None)
    if (
        provisional_blocked_marker is not None
        and not _record_is_structurally_terminal(record)
    ):
        if provisional_blocked_liveness == _WAIT_LIVENESS_CONFIRMED_DEAD:
            record["state"] = "blocked"
            record["terminal_state"] = "blocked"
            record["terminal_marker"] = provisional_blocked_marker
            record.pop("terminal_pending_state", None)
        else:
            if sidecar.get("state") == "watcher_stopped":
                record["state"] = "watcher_stopped"
                record["terminal_pending_state"] = "blocked"
            record.pop("terminal_marker", None)
    if lifecycle in goalflight_journal.ATTEMPT_LIVE_STATES:
        return _decorate_trace_status(_reconcile_output_tail_record(record))
    return _decorate_trace_status(_reconcile_output_tail_record(record))


def _wait_cycle_payload(
    wait_ids: list[str],
    *,
    project_root: str | None,
    journal_cache: dict[str, object | None],
) -> dict:
    """Narrow, one-generation status payload for the ids in one wait poll."""
    raw_records = {
        dispatch_id: _wait_raw_record(dispatch_id) for dispatch_id in wait_ids
    }
    authority = _wait_authority_rows(
        wait_ids,
        raw_records,
        project_root=project_root,
        journal_cache=journal_cache,
    )
    records = []
    for dispatch_id in wait_ids:
        raw = raw_records.get(dispatch_id)
        sidecar = _wait_status_sidecar(raw, dispatch_id)
        record = _wait_record_from_snapshots(
            dispatch_id,
            raw,
            sidecar,
            authority.get(dispatch_id),
        )
        if record is not None:
            records.append(record)
    return {
        "schema": "goalflight.status.wait.v1",
        "dispatch": {"records": records},
    }


def _signal(record: dict) -> str:
    if record.get("trace_active"):
        attention = record.get("trace_attention_state")
        suffix = f"; {attention}" if attention else ""
        return f"quiet console, active trace{suffix}"
    pid = record.get("worker_pid")
    if _rechecked_worker_alive(record):
        return f"pid{pid}; {_reattach_hint(record)}"
    if record.get("worker_still_alive") and pid:
        return f"pid{pid}"
    return record.get("reason") or record.get("terminal_state") or ""


def _dispatch_cells(record: dict) -> str:
    cls = record.get("classification") or record.get("state") or "?"
    agent = record.get("agent") or "?"
    sig = _signal(record)
    cells = f"{cls} {agent} {sig}" if sig and sig != cls else f"{cls} {agent}"
    posture = record.get("os_sandbox")
    if isinstance(posture, dict) and any(
        key in posture
        for key in ("requested_profile", "supported_profile", "enforced_profile")
    ):
        requested = posture.get("requested_profile") or "none"
        supported = posture.get("supported_profile") or "none"
        enforced = posture.get("enforced_profile") or "none"
        cells += (
            f" sandbox requested={requested} supported={supported} "
            f"enforced={enforced}"
        )
        implementation = posture.get("implementation")
        if implementation:
            cells += f" implementation={implementation}"
    hold = record.get("sidecar_hold")
    if hold in {"live", "unknown"}:
        hold_reason = record.get("sidecar_hold_reason")
        hold_text = f"held: {hold}"
        if hold_reason:
            hold_text += f" ({hold_reason})"
        cells += f" {hold_text}"
    harvest = _harvest_hint(record)
    if harvest:
        cells += f" | {harvest}"
    resume = _resume_hint(record)
    if resume:
        cells += f" | {resume}"
    verdict = record.get("wedge_verdict")
    if verdict in {"wedged", "UNKNOWN"}:
        cells += f" | {verdict}"
        reason = record.get("wedge_unknown_reason")
        if isinstance(reason, str) and reason:
            cells += f" ({reason})"
    return cells


def _milestone_payload(project_root: str | None) -> dict:
    if not project_root:
        return {
            "schema": goalflight_milestone.SCHEMA,
            "active_cadence": False,
            "commits_since": None,
            "K": None,
            "last_marker": None,
            "due": False,
            "reason": "no active cadence",
            "warnings": [],
            "error": None,
        }
    try:
        return goalflight_milestone.check_status(
            project_root=Path(project_root),
            require_active_queue=True,
        )
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        detail = " ".join(f"{exc.__class__.__name__}: {exc}".split())
        return {
            "schema": goalflight_milestone.SCHEMA,
            "active_cadence": None,
            "commits_since": None,
            "K": None,
            "last_marker": None,
            "due": None,
            "reason": "milestone unavailable",
            "warnings": [],
            "error": detail,
        }


def milestone_status_payload(project_root: str | Path | None) -> dict:
    """Public, fail-closed milestone projection for peer status consumers."""
    if project_root is None:
        return _milestone_payload(None)
    resolved = goalflight_task.resolve_project_root_for_read(str(project_root))
    if resolved is None:
        # Do not reuse the "no active cadence" payload: that is a measured
        # negative, not "could not resolve".
        return {
            "schema": goalflight_milestone.SCHEMA,
            "active_cadence": None,
            "commits_since": None,
            "K": None,
            "last_marker": None,
            "due": None,
            "reason": "project root unresolvable",
            "warnings": [],
            "error": "unresolvable-project-root",
        }
    return _milestone_payload(str(resolved))


def _milestone_nudge_line(status: dict) -> str | None:
    if not status.get("active_cadence"):
        return None
    if status.get("error"):
        return None
    count = status.get("commits_since")
    count_s = "?" if count is None else str(count)
    cadence = status.get("K") or "?"
    verdict = "DUE" if status.get("due") else "ok"
    return (
        "milestone nudge: "
        f"chunks since last milestone sweep = {count_s} (sweep due at {cadence}) -> {verdict}"
    )


def _parse_wait_ids(values: object) -> list[str]:
    # --wait is nargs='+' + append, so values is list[list[str]] from the
    # parser. Tests and helpers may still pass a flat list[str]. Dispatch ids
    # cannot contain spaces or commas, so flattening then comma-splitting is
    # unambiguous: `--wait a b`, `--wait a,b`, and `--wait a --wait b` agree.
    tokens: list[str] = []
    if values is None:
        raw_values: list[object] = []
    elif isinstance(values, (str, bytes)):
        raw_values = [values]
    else:
        raw_values = list(values)
    for raw in raw_values:
        if isinstance(raw, (list, tuple)):
            tokens.extend(str(part) for part in raw)
        elif raw is not None:
            tokens.append(str(raw))
    ids: list[str] = []
    seen: set[str] = set()
    for raw in tokens:
        for part in raw.split(","):
            dispatch_id = part.strip()
            if dispatch_id and dispatch_id not in seen:
                ids.append(dispatch_id)
                seen.add(dispatch_id)
    return ids


def _terminal_state(record: dict | None, *, code: int, timed_out: bool = False) -> str:
    if record is None:
        return "timeout" if timed_out else "unknown"
    if code != 0:
        return "timeout" if timed_out else (record.get("classification") or "live")
    cls = record.get("classification") or record.get("state") or "unknown"
    if cls == "idle_timeout":
        return "idle_timeout"
    if cls == "stale_dead":
        return "worker_dead"
    return str(record.get("terminal_state") or cls)


def _wait_worker_liveness_detail(record: dict | None) -> tuple[str, str]:
    """Classify marker liveness without treating a bare live PID as ownership."""
    if record is None:
        return _WAIT_LIVENESS_INDETERMINATE, "missing_record"
    source = _wait_liveness_record(record)
    if source is not None:
        record = source
    if _has_recorded_worker_identity(record):
        liveness, reason = goalflight_ledger.worker_identity_liveness(record)
        ok = liveness == "live"
        if liveness == "unknown" and _is_legacy_lstart_identity(record):
            legacy_match, legacy_reason = _legacy_lstart_liveness(record)
            if legacy_reason == "pid_reused_lstart":
                return _WAIT_LIVENESS_CONFIRMED_DEAD, legacy_reason
            if legacy_match is True:
                # Matching legacy lstart is enough to keep a terminal marker
                # from declaring a worker done, but never enough for
                # destructive callers to treat the process as owned.
                return _WAIT_LIVENESS_ALIVE_PROBABLE, "lstart_match"
        if liveness == "unknown":
            return _WAIT_LIVENESS_INDETERMINATE, str(reason)
        return (
            (_WAIT_LIVENESS_CONFIRMED_ALIVE if ok else _WAIT_LIVENESS_CONFIRMED_DEAD),
            str(reason),
        )
    pid = record.get("worker_pid")
    if pid:
        try:
            pid_live = goalflight_compat.pid_alive(int(pid))
        except (TypeError, ValueError):
            return _WAIT_LIVENESS_CONFIRMED_DEAD, "invalid_pid"
        if pid_live:
            return _WAIT_LIVENESS_INDETERMINATE, "pid_alive_without_identity"
        return _WAIT_LIVENESS_CONFIRMED_DEAD, "pid_dead"
    return _WAIT_LIVENESS_INDETERMINATE, "no_pid"


def _wait_worker_liveness(record: dict | None) -> str:
    return _wait_worker_liveness_detail(record)[0]


def _wait_worker_confirmed_dead(record: dict | None) -> bool:
    """True when an ambiguous/stale (done_code==2) row's worker is provably gone.

    The --wait anti-hang clause. status_payload() has already run
    reconcile-from-output, so any row that ends in a success terminal marker was
    already promoted to ``complete`` (done_code 0). A row that is STILL ambiguous
    here therefore has no success marker; if its worker is also dead the dispatch
    can never reach a clean terminal on its own, so --wait must resolve it as
    ``worker_dead`` rather than poll to the timeout.

    Liveness is checked the trustworthy way: identity match from the raw run
    ledger or status.json expected worker identity (survives PID reuse).
    A live PID without identity and a row with no recorded PID are
    indeterminate; only a confirmed dead worker follows the crash-grace path.
    """
    return _wait_worker_liveness(record) == _WAIT_LIVENESS_CONFIRMED_DEAD


def _wait_worker_confirmed_alive(record: dict | None) -> bool:
    return _wait_worker_liveness(record) == _WAIT_LIVENESS_CONFIRMED_ALIVE


def _wait_watcher_alive(record: dict | None) -> bool:
    if record is None:
        return False
    watcher_pid = record.get("watcher_pid")
    if not watcher_pid:
        return False
    try:
        return goalflight_compat.pid_alive(int(watcher_pid))
    except (TypeError, ValueError):
        return False


def _wait_record_pid(record: dict | None) -> int | None:
    if record is None:
        return None
    source = _wait_liveness_record(record) or record
    pid = source.get("worker_pid")
    if not pid:
        return None
    try:
        return int(pid)
    except (TypeError, ValueError):
        return None


def _wait_process_cpu_pct(record: dict | None) -> float | None:
    """CPU for the waited-on worker, READ from the watcher's own sample.

    This deliberately does not sample. The watcher already measures the
    worker's process group every tick via
    ``goalflight_liveness.pgroup_cpu_pct`` and writes the result to the status
    file, so consuming that value keeps one measurement with one owner.

    It previously ran ``ps -o %cpu= -p <pid>``, which was wrong twice over.
    ``%cpu`` is a decaying average on Darwin -- measured up to ~4x off in both
    directions at exactly the transitions this path cares about, reading a
    just-stopped worker as ~95% busy and a bursty one as idle. And a single pid
    cannot see the children a worker spawned, so a worker blocked on its own
    test run read as doing nothing.

    Sampling here instead would mean a second ps sweep per dispatch per poll, a
    second implementation of a measurement the watcher owns, and -- because a
    rate needs two observations -- a blocking pause on the first poll of every
    dispatch, on the wait's own hot path.
    """
    if not isinstance(record, dict):
        return None
    if "_wait_status_snapshot" in record:
        data = record.get("_wait_status_snapshot")
        if not isinstance(data, dict) or data.get("dispatch_id") not in (
            None,
            record.get("dispatch_id"),
        ):
            return None
        value = data.get("pgroup_cpu_pct")
        return (
            float(value)
            if isinstance(value, (int, float)) and not isinstance(value, bool)
            else None
        )
    status_path = record.get("status_path")
    if not isinstance(status_path, str) or not status_path:
        return None
    try:
        with open(status_path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("dispatch_id") != record.get("dispatch_id"):
        return None
    value = data.get("pgroup_cpu_pct")
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _wait_tail_stat(record: dict | None) -> dict:
    path = _tail_path_from_record(record or {})
    detail = {"path": None, "size": None, "mtime": None}
    if path is None:
        return detail
    detail["path"] = str(path)
    try:
        st = path.stat()
    except OSError:
        return detail
    detail["size"] = int(st.st_size)
    detail["mtime"] = float(st.st_mtime)
    return detail


def _wait_tail_activity_counts(tail_path: str | None) -> dict:
    counts = {"json_append_count": None, "tool_use_count": None}
    if not tail_path:
        return counts
    path = Path(tail_path)
    if path.suffix == ".gz":
        counts["compressed"] = True
        return counts
    try:
        size = path.stat().st_size
        with path.open("rb") as fh:
            if size > _WAIT_TAIL_COUNT_BYTES:
                fh.seek(-_WAIT_TAIL_COUNT_BYTES, 2)
            data = fh.read().decode("utf-8", errors="replace")
    except OSError:
        return counts
    json_count = 0
    tool_count = 0
    for line in data.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parsed = None
        if stripped.startswith("{") and stripped.endswith("}"):
            try:
                parsed = json.loads(stripped)
                json_count += 1
            except json.JSONDecodeError:
                parsed = None
        haystack = stripped
        if isinstance(parsed, dict):
            haystack = json.dumps(parsed, sort_keys=True)
        if "tool_use" in haystack or "tool_call" in haystack or "toolCallId" in haystack:
            tool_count += 1
    counts["json_append_count"] = json_count
    counts["tool_use_count"] = tool_count
    return counts


def _wait_progress_detail(
    dispatch_id: str,
    record: dict | None,
    *,
    now: float,
    progress_state: dict[str, dict],
    cpu_epsilon: float = _WAIT_CPU_EPSILON,
    worker_alive: bool | None = None,
) -> dict:
    state = progress_state.setdefault(dispatch_id, {})
    tail = _wait_tail_stat(record)
    size = tail.get("size")
    previous_size = state.get("tail_size")
    tail_growth_bytes: int | None = None
    tail_changed = False
    if isinstance(size, int):
        if isinstance(previous_size, int):
            tail_growth_bytes = max(0, size - previous_size)
            tail_changed = size != previous_size
        else:
            tail_growth_bytes = 0
            tail_changed = True
        state["tail_size"] = size
        if tail_changed or "last_growth_mono" not in state:
            state["last_growth_mono"] = now
    else:
        state.pop("tail_size", None)
        state["last_growth_mono"] = now

    cpu_pct = _wait_process_cpu_pct(record)
    cpu_busy = bool(cpu_pct is not None and cpu_pct > cpu_epsilon)
    cpu_idle = cpu_confirmed_idle(cpu_pct, cpu_epsilon)
    if worker_alive is None:
        worker_alive = _wait_worker_confirmed_alive(record)
    pid = _wait_record_pid(record)
    counts = _wait_tail_activity_counts(tail.get("path"))
    last_growth = float(state.get("last_growth_mono", now))
    mtime = tail.get("mtime")
    tail_append_age_s = None
    if isinstance(mtime, float):
        tail_append_age_s = max(0.0, time.time() - mtime)
    return {
        "tail_path": tail.get("path"),
        "tail_size": size,
        "tail_growth_bytes": tail_growth_bytes,
        "tail_changed": tail_changed,
        "last_growth_age_s": max(0.0, now - last_growth),
        "tail_append_age_s": tail_append_age_s,
        "worker_pid": pid,
        "worker_alive": worker_alive,
        "cpu_pct": cpu_pct,
        "cpu_busy": cpu_busy,
        "cpu_idle": cpu_idle,
        **counts,
    }


def _wait_output_is_active(progress: dict, *, poll_s: float) -> bool:
    """Mirror the watcher's output-is-truth veto for identity-based death."""
    tail_grew = bool(
        isinstance(progress.get("tail_growth_bytes"), int)
        and progress.get("tail_growth_bytes") > 0
    )
    tail_changed = bool(progress.get("tail_changed"))
    append_age = progress.get("tail_append_age_s")
    active_growth_window = max(poll_s * 2.0, 0.2)
    tail_fresh = bool(
        isinstance(append_age, (int, float))
        and append_age < active_growth_window
    )
    return tail_grew or tail_changed or tail_fresh


def _validated_terminal_marker(
    payload: dict,
    *,
    expected_dispatch_id: str | None = None,
) -> dict | None:
    for key in ("terminal_marker", "last_marker"):
        candidate = payload.get(key)
        if isinstance(candidate, dict):
            kind = candidate.get("kind")
            if (
                kind in _OUTPUT_TAIL_TERMINAL_MARKERS
                and _terminal_marker_matches_dispatch(
                    candidate, expected_dispatch_id
                )
            ):
                return candidate
        elif (
            isinstance(candidate, str)
            and candidate in _OUTPUT_TAIL_TERMINAL_MARKERS
            and not expected_dispatch_id
        ):
            return {"kind": str(candidate)}
    markers = payload.get("markers")
    if isinstance(markers, list):
        for candidate in reversed(markers):
            if (
                isinstance(candidate, dict)
                and candidate.get("kind") in _OUTPUT_TAIL_TERMINAL_MARKERS
                and _terminal_marker_matches_dispatch(
                    candidate, expected_dispatch_id
                )
            ):
                return candidate
    return None


def _record_marker_info(record: dict | None) -> dict | None:
    """Return terminal evidence from this aggregate snapshot only.

    Reopening the sidecar here tears the wait verdict across two publication
    generations (for example stale ``unknown`` plus fresh ``COMPLETE``).
    Status aggregation must carry any terminal marker it wants this snapshot to
    use; a later poll will observe a fully newer snapshot.
    """
    if record is None:
        return None
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    if not dispatch_id:
        return None
    return _validated_terminal_marker(
        record,
        expected_dispatch_id=dispatch_id,
    )


def _fmt_wait_bytes(value: int | None) -> str:
    if value is None:
        return "+?B"
    if value < 1024:
        return f"+{value}B"
    return f"+{value / 1024.0:.1f}KB"


def _fmt_wait_age(value: float | None) -> str:
    if value is None:
        return "unknown"
    if value < 60:
        return f"{value:.0f}s"
    if value < 3600:
        return f"{value / 60.0:.1f}m"
    return f"{value / 3600.0:.1f}h"


def _format_wait_heartbeat(row: dict) -> str:
    progress = row.get("progress") if isinstance(row.get("progress"), dict) else {}
    cpu = progress.get("cpu_pct")
    cpu_text = "cpu ?%" if cpu is None else f"cpu {float(cpu):.1f}%"
    pid = progress.get("worker_pid")
    pid_text = "pid ?" if pid is None else f"pid {pid}"
    tool_count = progress.get("tool_use_count")
    json_count = progress.get("json_append_count")
    activity = []
    if tool_count is not None:
        activity.append(f"tool-use {tool_count}")
    if json_count is not None:
        activity.append(f"json {json_count}")
    activity_text = "" if not activity else ", " + "/".join(activity)
    suffix = ""
    if row.get("state") == "worker_stalled":
        suffix = " -> STALE (resolving)"
    return (
        f"{row['dispatch_id']}: running, "
        f"{_fmt_wait_bytes(progress.get('tail_growth_bytes'))} tail since last poll, "
        f"last append {_fmt_wait_age(progress.get('tail_append_age_s'))} ago, "
        f"{pid_text}, {cpu_text}{activity_text}{suffix}"
    )


def _wait_snapshot(
    payload: dict,
    wait_ids: list[str],
    *,
    progress_state: dict[str, dict] | None = None,
    now: float | None = None,
    cpu_epsilon: float = _WAIT_CPU_EPSILON,
    poll_s: float = 2.0,
) -> list[dict]:
    if progress_state is None:
        progress_state = {}
    if now is None:
        now = time.monotonic()
    rows: list[dict] = []
    for dispatch_id in wait_ids:
        record = find_record(payload, dispatch_id)
        worker_alive: bool | None = None
        progress: dict = {}
        if record is None:
            code = 2
        elif _record_has_terminal_marker(record):
            liveness, liveness_reason = _wait_worker_liveness_detail(record)
            worker_alive = (
                True
                if liveness in {
                    _WAIT_LIVENESS_CONFIRMED_ALIVE,
                    _WAIT_LIVENESS_ALIVE_PROBABLE,
                }
                else False
                if liveness == _WAIT_LIVENESS_CONFIRMED_DEAD
                else None
            )
            if (
                liveness == _WAIT_LIVENESS_CONFIRMED_DEAD
                and liveness_reason.startswith("pid_reused_")
            ):
                progress = _wait_progress_detail(
                    dispatch_id,
                    record,
                    now=now,
                    progress_state=progress_state,
                    cpu_epsilon=cpu_epsilon,
                    worker_alive=False,
                )
                if _wait_output_is_active(progress, poll_s=poll_s):
                    worker_alive = True
                    progress["worker_alive"] = True
                    progress["worker_alive_via_output"] = True
            code = done_code(record, worker_alive=worker_alive)
        elif _needs_liveness_recheck(record):
            worker_alive = _rechecked_worker_alive(record)
            code = done_code(record, worker_alive=worker_alive)
        else:
            code = done_code(record)
        terminal = (
            record is not None
            and _terminal_done_code(record, worker_alive=worker_alive) == 0
        )
        state = (
            str(record.get("state") or record.get("classification") or "live")
            if code == 0 and not terminal and record is not None
            else _terminal_state(record, code=code)
        )
        if progress.get("worker_alive_via_output") and not terminal:
            state = "running"
        if terminal and state == "worker_dead" and record is not None:
            # stale_dead can become terminal in done_code before the ordinary
            # output reconciler's idle gate runs (or while the watcher is still
            # publishing its final record). Re-run that existing reconciliation
            # here so the wait consults the watcher's exact identity-bound tail
            # predicate before it reports lost work.
            reconciled = _reconcile_output_tail_record(record)
            if reconciled is not record:
                record = reconciled
                code = done_code(record)
                terminal = code == 0
                state = _terminal_state(record, code=code)
        settle_state = progress_state.setdefault(dispatch_id, {})
        if terminal and state == "worker_dead" and _wait_watcher_alive(record):
            settle_since = settle_state.setdefault("watcher_settle_since", now)
            if now - float(settle_since) < _WAIT_WATCHER_SETTLE_S:
                code = 1
                terminal = False
                state = _terminal_state(record, code=code)
                worker_alive = False
        else:
            settle_state.pop("watcher_settle_since", None)
        confirmed_dead = False
        if code == 2:
            confirmed_dead = _wait_worker_confirmed_dead(record)
            if confirmed_dead:
                worker_alive = False
            else:
                liveness = _wait_worker_liveness(record)
                worker_alive = (
                    True
                    if liveness
                    in {
                        _WAIT_LIVENESS_CONFIRMED_ALIVE,
                        _WAIT_LIVENESS_ALIVE_PROBABLE,
                    }
                    else None
                )
        if not progress:
            progress = (
                {}
                if terminal
                else _wait_progress_detail(
                    dispatch_id,
                    record,
                    now=now,
                    progress_state=progress_state,
                    cpu_epsilon=cpu_epsilon,
                    worker_alive=worker_alive,
                )
            )
        if worker_alive is None and not terminal:
            progress["worker_alive"] = None
        row = {
            "dispatch_id": dispatch_id,
            "done_code": code,
            "terminal": terminal,
            "state": state,
            "status_path": None if record is None else record.get("status_path"),
            "progress": progress,
            "missing_record": record is None,
        }
        # Carry the marker kind on every terminal row. The state taxonomy
        # collapses all non-success terminals to "blocked", which makes an
        # expected checkpoint (USER-NEED) print identically to a wedged worker
        # (BLOCKED) - the reader learns which only by opening the tail.
        marker_info = _record_marker_info(record)
        if marker_info:
            row["marker_kind"] = marker_info.get("kind")
            row["marker_headline"] = str(marker_info.get("text") or "")[:120]
        if record is not None:
            reason = record.get("reason") or record.get("blocked_reason")
            if isinstance(reason, str) and reason:
                row["block_reason"] = reason[:400]
        rows.append(row)
    return rows


# Known dispatch-configuration failures and the invocation that actually works.
# These are misconfigurations, not worker faults: the worker never ran, so the
# only useful output is the corrected command. Each signature below cost real
# dispatches before it was written down.
SANDBOX_REMEDIATIONS: tuple[tuple[str, str], ...] = (
    (
        "cannot enforce workspace boundaries when cwd is inside allowed temp root",
        "cwd is inside the temp root the sandbox already allows, so it cannot "
        "fence the workspace: dispatch with --cwd pointing at a real project or "
        "scratch repo outside /tmp (or --os-sandbox off if the work genuinely "
        "needs no fence).",
    ),
    (
        "no writable temporary directory",
        "a worker that RUNS TESTS cannot be dispatched read-only at all: both "
        "--read-only and --os-sandbox read-only resolve to `codex --sandbox "
        "read-only`, which blocks the temp writes pytest needs. Re-dispatch "
        "with neither flag (workspace-write) and constrain scope in the brief "
        "plus the verify-diff, or accept an analysis-only review that runs "
        "nothing. Verified 2026-07-28 after --os-sandbox read-only failed "
        "identically to --read-only.",
    ),
    (
        "not inside a trusted directory",
        "the agent refuses an untrusted cwd: add --skip-git-repo-check for a "
        "non-git workspace, or dispatch from inside the project.",
    ),
    (
        "writing is blocked by read-only sandbox",
        "the chunk edits files but was dispatched read-only: for the same "
        "session, resume --os-sandbox workspace-write after authorizing writes. "
        "For a new Grok bash dispatch, drop --read-only (Grok has no "
        "--os-sandbox flag); other supported workers can use "
        "--os-sandbox workspace-write.",
    ),
)


def sandbox_remediation(text: str | None) -> str | None:
    """Return the corrective invocation for a known sandbox misconfiguration."""
    if not isinstance(text, str) or not text:
        return None
    lowered = text.lower()
    for signature, remedy in SANDBOX_REMEDIATIONS:
        if signature in lowered:
            return remedy
    return None


def _wait_verdict_line(row: dict) -> str:
    """One verdict line per dispatch, with the marker kind where it adds truth.

    "blocked" is a collapsed state; when the underlying marker distinguishes an
    expected checkpoint from a genuine block, print the distinction.
    """
    base = f"{row['dispatch_id']} -> {row['state']}"
    kind = row.get("marker_kind")
    headline = str(row.get("marker_headline") or "").strip()

    # A misconfigured dispatch never ran the work; say how to re-run it rather
    # than leaving the controller to rediscover the flag by trial.
    remedy = sandbox_remediation(row.get("block_reason") or headline)
    if remedy is None and str(row.get("state", "")).startswith("blocked_os_sandbox"):
        remedy = "dispatch was refused by the OS sandbox before launch; re-dispatch with a corrected --cwd/--os-sandbox."
    if remedy:
        return f"{base} — DISPATCH MISCONFIGURED, kill and retry: {remedy}"

    if not kind or row.get("state") in ("complete", "timeout"):
        return base
    return f"{base} [{kind}] {headline}".rstrip()


def _wait_interrupt_hint(wait_ids: list[str]) -> str:
    return (
        "interrupted — worker(s) still running (detached); re-attach: "
        f"goalflight_status.py --wait {','.join(wait_ids)}"
    )


def wait_for_dispatches(
    wait_ids: list[str],
    *,
    project_root: str | None,
    timeout_s: float | None,
    poll_s: float,
    heartbeat_s: float | None = None,
    json_output: bool = False,
) -> int:
    requested = project_root or str(Path.cwd())
    root = goalflight_task.resolve_project_root_for_read(requested)
    if root is None:
        # Skip waiter registration (a write) and mail counts. Still wait
        # against the requested string so data-sourced roots join ledger
        # rows. Do not return 0 as if every id were terminal.
        return _wait_for_dispatches_registered(
            wait_ids,
            project_root=requested,
            timeout_s=timeout_s,
            poll_s=poll_s,
            heartbeat_s=heartbeat_s,
            json_output=json_output,
        )
    label = goalflight_session_status.resolve_controller_label(project_root=root)
    if not label:
        label = root.name
    try:
        waiter = goalflight_wake.register_waiter(
            root,
            controller_label=label,
            kind="wait",
        )
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"goalflight_status: wake ledger registration failed: {exc}", file=sys.stderr)
        waiter_context = contextlib.nullcontext()
    else:
        waiter_context = waiter
    with waiter_context:
        try:
            import goalflight_messages as _gm

            _gm.emit_wake_entry_notice(
                project_root=root,
                controller_label=label,
                owned_dispatch_ids=set(wait_ids),
                stream=sys.stderr,
            )
        except _EXPECTED_OPTIONAL_ERRORS:
            pass
        return _wait_for_dispatches_registered(
            wait_ids,
            project_root=str(root),
            timeout_s=timeout_s,
            poll_s=poll_s,
            heartbeat_s=heartbeat_s,
            json_output=json_output,
        )


def _wait_for_dispatches_registered(
    wait_ids: list[str],
    *,
    project_root: str | None,
    timeout_s: float | None,
    poll_s: float,
    heartbeat_s: float | None = None,
    json_output: bool = False,
) -> int:
    if not wait_ids:
        print("wait requires at least one dispatch id", file=sys.stderr)
        return 2

    # Announce mail HERE, at the moment the wait is armed. The controller is
    # awake right now -- it has just dispatched -- and is about to go quiet for
    # as long as its slowest worker takes. This is the one point where the
    # notice costs nothing: no wake mechanism, no waiter teardown, no re-arm of
    # the other N-1 ids. Without it the controller commonly discovers mail only
    # after a scheduled wake-up several tool calls later.
    #
    # stderr, because stdout is the --json data contract. Fail-open, because a
    # messaging glitch must never delay or break a wait. Scoping is delegated:
    # passing project_root lets emit_controller_mail_notice derive this
    # controller's own inboxes exactly as the aggregate status path does, so
    # the two cannot drift.
    try:
        import goalflight_messages as _gm
    except _EXPECTED_OPTIONAL_ERRORS:
        pass
    else:
        try:
            # owned_dispatch_ids is passed explicitly, NOT left to be derived:
            # the derivation runs `git rev-parse --git-common-dir` to resolve
            # linked worktrees, and the wait path must not shell out (a
            # regression test pins that, and it is right to -- Ctrl-C during a
            # wait must never reach a worker). The ids being waited on are the
            # correct scope here anyway.
            _gm.emit_controller_mail_notice(
                owned_dispatch_ids=set(wait_ids),
                project_root=Path(project_root) if project_root else None,
                stream=sys.stderr,
            )
        except _EXPECTED_OPTIONAL_ERRORS:
            pass

    # Baseline AFTER the arming notice: only mail that arrives while the
    # controller is asleep should wake it. Waking on mail that was already
    # open would return instantly on every wait for a controller with a
    # non-empty inbox, which trains people to ignore the signal -- the same
    # way an always-red gate stops meaning anything.
    mail_baseline = _mail_watermark(project_root, wait_ids)

    start = time.monotonic()
    mail_unreadable_since = start if mail_baseline is None else None
    poll_s = max(0.05, poll_s)
    if timeout_s in (None, 0, 0.0):
        timeout_s = None
    heartbeat = _WAIT_HEARTBEAT_S if heartbeat_s is None else max(0.0, heartbeat_s)
    progress_state: dict[str, dict] = {}
    heartbeat_since: dict[str, float] = {dispatch_id: start for dispatch_id in wait_ids}
    journal_cache: dict[str, object | None] = {}
    warned_missing: set[str] = set()
    try:
        while True:
            now = time.monotonic()
            payload = _wait_cycle_payload(
                wait_ids,
                project_root=project_root,
                journal_cache=journal_cache,
            )
            rows = _wait_snapshot(
                payload,
                wait_ids,
                progress_state=progress_state,
                now=now,
                poll_s=poll_s,
            )
            if (
                not json_output
                and now - start >= _WAIT_MISSING_RECORD_GRACE_S
            ):
                for row in rows:
                    dispatch_id = str(row["dispatch_id"])
                    if (
                        row.get("missing_record")
                        and not row["terminal"]
                        and dispatch_id not in warned_missing
                    ):
                        print(
                            f"wait: {dispatch_id} has no dispatch record yet "
                            "(continuing to wait)",
                            flush=True,
                        )
                        warned_missing.add(dispatch_id)
            if not json_output:
                for row in rows:
                    if row["terminal"] or (
                        row.get("done_code") == 0 and not row["terminal"]
                    ):
                        heartbeat_since.pop(row["dispatch_id"], None)
                        continue
                    last = heartbeat_since.setdefault(row["dispatch_id"], start)
                    if now - last >= heartbeat:
                        print(_format_wait_heartbeat(row), flush=True)
                        heartbeat_since[row["dispatch_id"]] = now
            attention_wakes = [
                row
                for row in rows
                if row.get("done_code") == 0 and not row["terminal"]
            ]
            if attention_wakes:
                if json_output:
                    print(json.dumps({"ok": True, "dispatches": rows}, sort_keys=True))
                else:
                    print(f"wait woken for attention: {len(attention_wakes)} dispatch(es)")
                    for row in attention_wakes:
                        print(_wait_verdict_line(row))
                return 0

            if all(row["terminal"] for row in rows):
                if json_output:
                    print(json.dumps({"ok": True, "dispatches": rows}, sort_keys=True))
                else:
                    print(f"wait complete: {len(rows)}/{len(rows)} terminal")
                    for row in rows:
                        print(_wait_verdict_line(row))
                return 0

            if timeout_s is not None and now - start >= timeout_s:
                for row in rows:
                    if not row["terminal"]:
                        row["state"] = "timeout"
                terminal = sum(1 for row in rows if row["terminal"])
                pending = [row["dispatch_id"] for row in rows if not row["terminal"]]
                if json_output:
                    print(
                        json.dumps(
                            {"ok": False, "timeout": True, "pending": pending, "dispatches": rows},
                            sort_keys=True,
                        )
                    )
                else:
                    print(f"wait timeout: {terminal}/{len(rows)} terminal; pending {','.join(pending)}")
                    for row in rows:
                        print(_wait_verdict_line(row))
                return 1

            # New mail is a reason to wake. It is by definition something a
            # human or a peer controller decided this controller needed, which
            # outranks saving one re-arm -- and the re-arm is printed below,
            # pre-filled, so it costs a single call.
            current = _mail_watermark(project_root, wait_ids)
            if current is not None:
                mail_unreadable_since = None
                # If the baseline probe failed, every visible waking identity
                # may have arrived during the observation gap. Wake safely
                # instead of re-baselining over a worker's blocking question.
                fresh = current if mail_baseline is None else current - mail_baseline
                mail_baseline = current
                if fresh:
                    pending = [r["dispatch_id"] for r in rows if not r["terminal"]]
                    if json_output:
                        print(json.dumps(
                            {"ok": False, "woken_by": "mail", "new_mail": len(fresh),
                             "pending": pending, "dispatches": rows},
                            sort_keys=True,
                        ))
                    else:
                        print(f"wait woken by mail: {len(fresh)} new; "
                              f"{sum(1 for r in rows if r['terminal'])}/{len(rows)} terminal")
                    status_py = goalflight_compat.advertised_script(
                        "goalflight_status.py",
                        running_file=__file__,
                    )
                    print(
                        f"new mail: python3 {shlex.quote(str(status_py))} --wait "
                        f"{','.join(pending)}  # re-arm after reading",
                        file=sys.stderr,
                    )
                    return _WAIT_EXIT_MAIL
            else:
                if mail_unreadable_since is None:
                    mail_unreadable_since = now
                if now - mail_unreadable_since >= _WAIT_MAIL_UNREADABLE_GRACE_S:
                    pending = [r["dispatch_id"] for r in rows if not r["terminal"]]
                    if json_output:
                        print(json.dumps(
                            {
                                "ok": False,
                                "woken_by": "mail_unavailable",
                                "mail_watermark_available": False,
                                "pending": pending,
                                "dispatches": rows,
                            },
                            sort_keys=True,
                        ))
                    else:
                        print(
                            "wait stopped: mail watermark unavailable; "
                            f"{sum(1 for r in rows if r['terminal'])}/{len(rows)} terminal"
                        )
                    print(
                        "wait mail health: journal and dispatch-mail watermark "
                        "remain unreadable; blocking mail may be pending",
                        file=sys.stderr,
                    )
                    return _WAIT_EXIT_MAIL_UNAVAILABLE

            time.sleep(poll_s)
    except KeyboardInterrupt:
        print(_wait_interrupt_hint(wait_ids), file=sys.stderr)
        return 130


# --wait exit codes: 0 all terminal, 1 timeout, 2 usage, 3 woken by new mail,
# 4 mail authority unavailable, 130 interrupt. A wake MUST NOT reuse 0 -- callers key off the code, and
# reporting "all terminal" for a wait that ended with workers still running is
# the same false-verdict class this module keeps having to fix.
_WAIT_EXIT_MAIL = 3
_WAIT_EXIT_MAIL_UNAVAILABLE = 4


def _mail_watermark(project_root: str | None, wait_ids: list[str]) -> set[tuple[str, object]] | None:
    """Monotonic waking identities for exact-id waits, or ``None`` if unreadable.

    Claimed mail is journal-assigned.  Unclaimed dispatch mail has no recipient
    label to project into that journal, so merge the exact waited carriers as a
    read-only fallback.  Both sources use origin+UUID identity, which dedupes one
    envelope visible through both paths and survives controller cursor advances.
    """
    identities: set[tuple[str, object]] = set()
    observed = False
    root = goalflight_task.resolve_project_root_for_read(
        project_root or str(Path.cwd())
    )
    # None: journal was not read. Leave observed False so the watermark
    # is None (unreadable), not an empty set (no mail).
    if root is not None:
        try:
            events = _open_wait_journal_reader(str(root)).delivery_event_watermark(
                stream_ids=wait_ids,
                waking_only=True,
            )
        except _EXPECTED_OPTIONAL_ERRORS:
            pass
        else:
            observed = True
            identities.update(
                ("event", f"{origin}:{event_uuid}")
                for _, origin, event_uuid in events
            )

    try:
        import goalflight_messages as _gm
    except _EXPECTED_OPTIONAL_ERRORS:
        pass
    else:
        try:
            carrier_events = _gm.dispatch_mail_watermark(wait_ids)
        except _gm.MessageError:
            pass
        except _EXPECTED_OPTIONAL_ERRORS:
            pass
        else:
            observed = True
            identities.update(("event", f"{origin}:{event_uuid}") for origin, event_uuid in carrier_events)
    return identities if observed else None


def _mail_summary(owned_dispatch_ids: set[str] | None = None, *, project_root: Path | None = None) -> dict:
    """Read-side "you have mail" check, computed FRESH on every status call and
    never stored in any status JSON (the controller-mail signal is read-side only,
    never stamped into worker-liveness state). Delegates the mail-domain work to
    goalflight_messages.controller_mail_summary; this wrapper only scopes it to the
    controller's own dispatches and guarantees fail-open.

    ``owned_dispatch_ids`` limits the surfaced needs to this controller's workers
    plus this project's task-store pseudo-inbox when ``project_root`` is provided
    (the mailbox is machine-global). Fail-open: ANY error (mail module absent,
    unreadable inbox, malformed JSONL) returns ``{}`` so a messaging glitch can
    never break or slow a status call.
    """
    try:
        import goalflight_messages as _gm  # lazy: status must not hard-depend on mail

        return _gm.controller_mail_summary(
            owned_dispatch_ids=owned_dispatch_ids,
            task_store_project_root=project_root,
        )
    except _EXPECTED_OPTIONAL_ERRORS:
        return {}


def _posted_advisory_keys(messages_dir: Path) -> set[str]:
    try:
        import goalflight_messages as _gm

        envelopes = _gm.read_envelopes_tolerant(
            _gm.inbox_path(messages_dir, goalflight_quota_stuck.QUOTA_STUCK_CONTROLLER_DISPATCH_ID)
        )
    except _EXPECTED_OPTIONAL_ERRORS:
        return set()
    keys: set[str] = set()
    for env in envelopes:
        payload = env.get("payload") if isinstance(env, dict) else None
        if isinstance(payload, dict) and payload.get("advisory_key"):
            keys.add(str(payload["advisory_key"]))
    return keys


def _post_quota_advisories(payload: dict) -> None:
    pressure = payload.get("rate_pressure") or {}
    entries = pressure.get("providers_under_pressure") or []
    if not entries:
        return
    try:
        import goalflight_messages as _gm

        messages_dir = _gm.default_messages_dir()
        posted = _posted_advisory_keys(messages_dir)
        for entry in entries:
            if not entry.get("quota_hard_stop"):
                continue
            advisory = goalflight_quota_stuck.advisory_payload(entry)
            key = str(advisory.get("advisory_key") or "")
            if not key or key in posted:
                continue
            try:
                _gm.post_message(
                    dispatch_id=goalflight_quota_stuck.QUOTA_STUCK_CONTROLLER_DISPATCH_ID,
                    msg_type=goalflight_quota_stuck.QUOTA_STUCK_ADVISORY_TYPE,
                    payload=advisory,
                    messages_dir=messages_dir,
                    source={"adapter": "goalflight_status", "transport": "controller"},
                )
            except _gm.MessageError as exc:
                print(f"goalflight_status: quota advisory post failed: {exc}", file=sys.stderr)
                continue
            posted.add(key)
    except _EXPECTED_OPTIONAL_ERRORS:
        return


def render_text(payload: dict, limit: int) -> list[str]:
    scope = payload.get("scope", {})
    root = scope.get("project_root")
    label = Path(root).name if root else "all-projects"
    cap = payload.get("capacity", {})
    records = payload["dispatch"].get("records", [])
    leases = payload["capacity_state"].get("leases", {})
    cooldowns = payload["capacity_state"].get("cooldowns", {})
    running = sum(1 for r in records if done_code(r) == 1)
    done = sum(1 for r in records if done_code(r) == 0)
    ambig = sum(1 for r in records if done_code(r) == 2)
    machine = scope.get("machine_active_leases", len(leases))
    lines = [
        f"{label}: running{running} done{done} ambig{ambig} "
        f"cooldowns{len(cooldowns)}  machine:{machine}/{cap.get('operating_cap')}"
    ]
    mail = payload.get("mail") or {}
    if mail.get("hint"):
        lines.extend(mail["hint"].splitlines())  # compatibility for caller-supplied payloads
    lines.extend(goalflight_quota_stuck.advisory_lines(payload.get("rate_pressure"), limit=limit))
    if payload.get("milestone"):
        lines.append(goalflight_milestone.format_line(payload["milestone"]))
        nudge = _milestone_nudge_line(payload["milestone"])
        if nudge:
            lines.append(nudge)
    # Live/ambiguous first (what the controller is waiting on), then most-recent
    # terminal; cap at --limit.
    live = [r for r in records if done_code(r) != 0]
    terminal = sorted(
        (r for r in records if done_code(r) == 0),
        key=lambda r: r.get("updated_at") or r.get("ended_at") or "",
        reverse=True,
    )
    for r in (live + terminal)[:limit]:
        did = (r.get("dispatch_id") or "?")[:30]
        account = r.get("effective_account")
        account_label = f" [account {account}]" if isinstance(account, str) and account else ""
        lines.append(f"  {did:<30} {_dispatch_cells(r)}{account_label}  {r.get('status_path') or '-'}")
    for item in list(cooldowns.values())[:limit]:
        lines.append(
            f"  cooldown {item.get('agent')}: {item.get('reason')} until {item.get('until')}"
        )
    for warning in goalflight_capacity.rate_pressure_warnings(payload.get("rate_pressure"), limit=limit):
        lines.append(f"  warning: {warning}")
    for warning in payload.get("warnings", [])[:limit]:
        lines.append(
            f"  WARN {warning.get('code')}: {warning.get('message')}; "
            f"{warning.get('remedy')}"
        )
    return lines


_MARKER_LINK_RE = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")  # whole markdown link [text](target)
_URL_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.\-]*://", re.I)  # http(s)/ftp/... — not a local path
_PATH_EXT_RE = re.compile(r"[^/\\]\.[A-Za-z0-9]{1,8}$")       # ends in a file extension


def _extract_marker_paths(marker_text: str) -> list[str]:
    """Pull artifact path(s) out of a SUCCESS terminal marker's text, e.g.
    ``READY: docs-private/.../findings.md``, ``[findings.md](/abs/findings.md:1)``, or a
    bare ``findings.md``. Each token is normalized FIRST (strip ``file://`` / ``#anchor``
    / ``:line``) and then kept iff it ends in a file extension and is not a URL scheme.
    Over-extraction is harmless (a bogus path just reports MISSING); under-extraction
    (dropping a real declared artifact) is the dangerous failure, so the filter is lenient."""
    if not marker_text:
        return []
    tokens = [m.group(1) for m in _MARKER_LINK_RE.finditer(marker_text)]
    tokens += re.split(r"[\s,;`\"'<>()\[\]]+", _MARKER_LINK_RE.sub(" ", marker_text))
    out: list[str] = []
    for tok in tokens:
        tok = tok.strip().strip("`\"'<>.,;")
        if not tok:
            continue
        if tok.startswith("file://"):
            tok = tok[len("file://"):]
        elif _URL_SCHEME_RE.match(tok):
            continue  # http(s)/ftp/etc. are not local artifacts
        tok = tok.split("#", 1)[0]                      # drop #anchor BEFORE the ext test
        tok = re.sub(r":\d+(?:-\d+)?$", "", tok)        # drop :line / :line-range
        if tok and _PATH_EXT_RE.search(tok) and tok not in out:
            out.append(tok)
    return out


def _verify_record(dispatch_id: str, project_root: str | None) -> dict | None:
    """Look up a dispatch's ledger record DIRECTLY by id (no aggregate status_payload /
    no reconcile pass) — the run-ledger lookup is by id, and artifact verification then
    opens declared paths directly, so nothing here enumerates the worker's output dir."""
    record = goalflight_ledger.read_record(dispatch_id)
    if not isinstance(record, dict):
        return None
    if project_root and record.get("project_root") not in (None, project_root):
        return None
    return record


def _direct_open_exists(path: Path) -> tuple[bool | None, int]:
    """Confirm a path by DIRECT OPEN (a fresh FS fetch), NEVER directory enumeration.
    On local APFS a separate process's listdir/glob/find view of a just-created file can
    be stale for MINUTES, while opening a known path by name is fresh (2026-06-23 APFS
    stale-enumeration near-miss: find+git status+grep all read complete artifacts as absent). Opening +
    reading a byte forces a real content fetch, not just a possibly-cached stat."""
    try:
        with open(path, "rb") as fh:
            fh.read(1)
        return True, path.stat().st_size
    except FileNotFoundError:
        return False, 0
    except OSError:
        return None, 0


def verify_artifacts(dispatch_id: str, *, project_root: str | None) -> dict:
    """Report whether a dispatch's DECLARED artifacts (the path(s) named in its terminal
    READY/COMPLETE/RESULT marker) exist, verified by direct open of each exact path — not
    by enumerating a directory. This is the trustworthy "did the worker actually write
    its outputs?" check: a controller must never conclude an artifact is missing (and
    re-author it) from ls/find/git-status/grep, which share a stale enumeration view."""
    try:
        record = _verify_record(dispatch_id, project_root)
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        detail = " ".join(f"{type(exc).__name__}: {exc}".split())
        return {
            "dispatch_id": dispatch_id,
            "found": None,
            "reason": f"ledger unreadable; record presence unknown ({detail})",
        }
    if record is None:
        return {"dispatch_id": dispatch_id, "found": False,
                "reason": "no ledger record for this id/scope (try --all-projects)"}
    if record.get("state") == "unreadable":
        return {
            "dispatch_id": dispatch_id,
            "found": None,
            "reason": "ledger record exists but is unreadable",
        }
    base = Path(record.get("project_root") or record.get("process_cwd") or Path.cwd()).expanduser()
    tail = _tail_path_from_record(record)
    marker = None
    verification_error = None
    if tail is not None:
        if tail.suffix == ".gz":
            verification_error = f"tail is gzip-compressed at {tail}"
        else:
            ignore_prefix_lines = _ignore_prefix_lines(record.get("prompt_path"))
            if ignore_prefix_lines is None:
                verification_error = "prompt unreadable; terminal marker unknown"
            else:
                marker = _final_terminal_marker(
                    tail,
                    ignore_prefix_lines=ignore_prefix_lines,
                    kimi_output=moonshot_family(record.get("agent")),
                    expected_dispatch_id=dispatch_id,
                    muse_output=record.get("agent") == "muse",
                )
    # Only a SUCCESS marker (READY/COMPLETE/RESULT) declares deliverables — a FAILED:/
    # BLOCKED: marker that happens to name a path must NOT report it as a present artifact.
    declared: list[str] = []
    if marker and marker.get("kind") in SUCCESS_TERMINAL_MARKERS:
        declared = _extract_marker_paths(marker.get("text", ""))
    results = []
    for rel in declared:
        p = Path(rel).expanduser()
        if not p.is_absolute():
            p = base / rel
        present, nbytes = _direct_open_exists(p)
        results.append({"path": str(p), "present": present, "bytes": nbytes})
    if verification_error is not None:
        all_present = None
    elif not results:
        all_present = False
    elif any(
        r["present"] is False
        or (r["present"] is True and r["bytes"] <= 0)
        for r in results
    ):
        all_present = False
    elif any(r["present"] is None for r in results):
        all_present = None
    else:
        all_present = True
    return {
        "dispatch_id": dispatch_id,
        "found": True,
        "classification": record.get("terminal_state") or record.get("state"),
        "terminal_marker": None if marker is None else marker.get("kind"),
        "declared_artifacts": declared,
        "results": results,
        "all_present": all_present,
        "verification_error": verification_error,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="goal-flight compact status (terse + this-repo by default)"
    )
    parser.add_argument(
        "--json", action="store_true", help="machine payload (scoped unless --all-projects)"
    )
    parser.add_argument(
        "--all-projects", action="store_true", help="do not scope to this repo"
    )
    parser.add_argument(
        "--project", metavar="PATH", help="scope to PATH instead of the detected git root"
    )
    parser.add_argument(
        "--dispatch", metavar="ID", help="one-line status for a single dispatch"
    )
    parser.add_argument(
        "--done",
        metavar="ID",
        help="exit 0 terminal / 1 live / 2 ambiguous|unknown; no stdout",
    )
    parser.add_argument(
        "--wait",
        metavar="ID",
        nargs="+",
        action="append",
        help=(
            "unclaimed fixed-set join (does not claim/renew): block until all "
            "ids are terminal. Accepts space-separated (`--wait a b`), "
            "comma-separated (`--wait a,b`), or repeated (`--wait a --wait b`); "
            "new waking mail on any waited ID exits 3; a persistent unreadable "
            "mail watermark exits 4. After 30s, ids with no "
            "dispatch record at all are named once; the wait continues. For "
            "claimed controllers use the messages listen -> relay -> advance "
            "doorbell loop"
        ),
    )
    parser.add_argument(
        "--wait-timeout",
        "--timeout-s",
        dest="wait_timeout",
        type=float,
        default=1800.0,
        help=(
            "max seconds to wait before reporting still-pending ids "
            "(default 1800 = 30m; 0 = wait unbounded)"
        ),
    )
    parser.add_argument(
        "--poll-s",
        type=float,
        default=2.0,
        help="seconds between --wait polls",
    )
    parser.add_argument(
        "--heartbeat-s",
        dest="heartbeat_s",
        type=float,
        default=None,
        help=(
            "seconds between --wait progress heartbeats for non-terminal dispatches "
            f"(default {int(_WAIT_HEARTBEAT_S)})"
        ),
    )
    parser.add_argument(
        "--verify-artifacts",
        metavar="ID",
        dest="verify_artifacts",
        help=(
            "verify a dispatch's DECLARED artifacts (named in its terminal marker) exist "
            "by DIRECT OPEN of each path — never directory enumeration, which can read "
            "stale for minutes on local APFS. exit 0 = all present+nonempty, "
            "1 = definitely not all present, 2 = unknown"
        ),
    )
    parser.add_argument(
        "--export-dashboard",
        nargs="?",
        const="",
        metavar="PATH",
        help="write dashboard/status-data.js for the scoped project (no-op when dashboard dir is absent)",
    )
    parser.add_argument(
        "--record-milestone-sweep",
        action="store_true",
        help="record HEAD as the last clean milestone sweep in the Goal Flight state dir",
    )
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args(argv)

    if args.all_projects:
        project_root = None
    elif args.project:
        resolved = goalflight_task.resolve_project_root_for_read(args.project)
        # Unresolved --project is a scope key, not a store write, and not
        # all-projects (None).
        project_root = str(resolved) if resolved is not None else args.project
    else:
        project_root = this_project_root()

    if not args.wait:
        try:
            import goalflight_messages as _gm

            _gm.emit_wake_entry_notice(
                project_root=Path(project_root) if project_root else Path.cwd(),
                stream=sys.stderr,
            )
        except _EXPECTED_OPTIONAL_ERRORS:
            pass

    if args.record_milestone_sweep:
        repo = Path(project_root).resolve() if project_root else (
            goalflight_milestone.git_root(Path.cwd()) or Path.cwd()
        )
        try:
            commit = goalflight_milestone.current_head(repo)
            path = goalflight_milestone.write_marker(commit=commit, verdict="clean", project_root=repo)
        except (OSError, RuntimeError) as exc:
            print(f"goalflight_status: milestone mark failed: {exc}", file=sys.stderr)
            return 2
        marker = goalflight_milestone.read_marker(project_root=repo) or {"commit": commit, "verdict": "clean"}
        if args.json:
            print(json.dumps({"marker_path": str(path), "marker": marker}, sort_keys=True))
        else:
            print(f"marked milestone sweep @ {goalflight_milestone.short_commit(commit)} -> {path}")
        return 0

    if args.export_dashboard is not None:
        export_dashboard_status(project_root, args.export_dashboard or None)
        if not goalflight_task._dashboard_export_enabled():
            print(goalflight_task.DASHBOARD_EXPORT_DISABLED)
        return 0

    if args.wait:
        # --wait announces mail at arming and WAKES on mail that arrives after.
        #
        # This note previously said the wait was "deliberately mail-FREE",
        # reasoning that coupling mail to it meant either collapsing the
        # multi-worker wait or withholding mail until every worker finished.
        # That was a false dichotomy: the wait can return early with its OWN
        # exit code (3) and print the re-arm command pre-filled, which costs one
        # tool call. The cost of the alternative was measured in practice --
        # worker escalations sat unread for hours while a human relayed messages
        # between controller sessions by hand.
        #
        # Exit 3 is a BEHAVIOUR CHANGE for existing callers. It is deliberately
        # not 0: a wait that returned with workers still running has not
        # finished, and saying otherwise is the false-terminal class this module
        # keeps having to fix. Callers testing `-eq 0` stay correct; callers
        # treating any non-zero as failure will see an early wake as one.
        return wait_for_dispatches(
            _parse_wait_ids(args.wait),
            project_root=project_root,
            timeout_s=args.wait_timeout,
            poll_s=args.poll_s,
            heartbeat_s=args.heartbeat_s,
            json_output=args.json,
        )

    if args.verify_artifacts is not None:
        result = verify_artifacts(args.verify_artifacts, project_root=project_root)
        if args.json:
            print(json.dumps(result, sort_keys=True))
        elif result.get("found") is None:
            print(f"{args.verify_artifacts}  UNKNOWN: {result.get('reason')}")
        elif result.get("found") is False:
            print(f"{args.verify_artifacts}  NOT FOUND: {result.get('reason')}")
        else:
            for r in result["results"]:
                if r["present"] is None:
                    mark = "UNKNOWN"
                else:
                    mark = "OK" if (r["present"] and r["bytes"] > 0) else "MISSING"
                print(f"  [{mark}] {r['path']} ({r['bytes']}B)")
            if result.get("verification_error"):
                print(f"  [UNKNOWN] {result['verification_error']}")
            elif not result["declared_artifacts"]:
                print("  (no artifact path declared in the terminal marker)")
            aggregate = (
                "unknown" if result["all_present"] is None
                else str(result["all_present"]).lower()
            )
            print(
                f"{args.verify_artifacts}  all_present={aggregate} "
                f"marker={result.get('terminal_marker')} classif={result.get('classification')}"
            )
        if result.get("found") is not True:
            return 2
        if result.get("all_present") is None:
            return 2
        return 0 if result.get("all_present") is True else 1

    if args.done is None and args.dispatch is not None:
        # --dispatch is an id-bound lookup. The aggregate payload scans the
        # complete ledger, so use the canonical row path (with read_record's
        # archive fallback) and reconcile just this row.
        record = find_record_or_read(
            {"dispatch": {"records": []}}, args.dispatch, project_root
        )
        if record is None:
            print(f"{args.dispatch}  unknown (no record for this scope; try --all-projects)")
            return 2
        record = reconcile_fast_plane_record(record)
        wedge_line = record.get("wedge_status_line")
        if isinstance(wedge_line, str) and wedge_line.strip():
            print(wedge_line)
        else:
            print(f"{args.dispatch}  {_dispatch_cells(record)}  {record.get('status_path') or '-'}")
        return 0

    payload = scope_payload(status_payload(), project_root)

    if args.done is not None:
        record = find_record_or_read(payload, args.done, project_root)
        return 2 if record is None else _terminal_done_code(record)

    payload["milestone"] = _milestone_payload(project_root)
    _owned = {
        str(r.get("dispatch_id"))
        for r in payload["dispatch"].get("records", [])
        if r.get("dispatch_id")
    }
    _post_quota_advisories(payload)

    if args.json:
        print(json.dumps(payload, sort_keys=True))
    else:
        for line in render_text(payload, args.limit):
            print(line)
    # Read-side only: compute fresh after rendering, never add mail to the
    # status JSON or worker-liveness payload.
    try:
        import goalflight_messages as _gm
    except _EXPECTED_OPTIONAL_ERRORS:
        pass
    else:
        if not args.json:
            _gm.emit_controller_mail_notice(
                owned_dispatch_ids=_owned,
                project_root=Path(project_root) if project_root else None,
            )
        _gm.emit_listener_activity_signal(
            project_root=Path(project_root) if project_root else None,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
