#!/usr/bin/env python3
"""Watch a worker log and emit compact goal-flight status JSON."""

from __future__ import annotations

import argparse
import atexit
from collections import deque
import contextlib
import ctypes
from datetime import datetime, timezone
import io
import itertools
import json
import logging
import math
import os
from pathlib import Path
import re
import select
import signal
import sqlite3
import stat as stat_module
import subprocess
import sys
import threading
import time
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import goalflight_compat
import goalflight_cursor
import goalflight_codex_sessions
import goalflight_capacity
import goalflight_dispatch_states
import goalflight_dispatch_paths
import goalflight_engine_sessions
import goalflight_fs
import goalflight_journal
import goalflight_ledger
import goalflight_output_redact
import goalflight_quota_stuck
import goalflight_response_boundary
import goalflight_steer_mailbox
import goalflight_task
import goalflight_terminal
from goalflight_agent_limits import LOCAL_OVERRIDES, moonshot_family
from goalflight_liveness import (
    LIVENESS_INDETERMINATE_STATE,
    LivenessThresholds,
    TREE_PROBE_MEASURED,
    TREE_PROBE_SKIPPED,
    TREE_PROBE_UNAVAILABLE,
    active_monotonic,
    classify_liveness,
    cpu_confirmed_idle,
    cputime_delta_seconds,
    pgroup_cpu_pct,
    pgroup_cputime_snapshot,
    process_group_id,
    resolve_indeterminate_timeout_s,
    system_starved,
    write_status,
)
import goalflight_tree_events as tree_events
import goalflight_wedge_watch as wedge_watch

_LOGGER = logging.getLogger(__name__)
_WORKER_QUESTION_OUTBOX_MAX_SCAN_ENTRIES = 128
_TERMINAL_SEAT_SWEEP_TIMEOUT_S = 2.0
_TERMINAL_SEAT_SWEEP_GRACE_S = 0.5
# Scan once per 5 minutes, with 1 second and 20,000 entries limiting watcher I/O.
SCRATCH_SAMPLE_INTERVAL_S = 5 * 60.0
SCRATCH_SAMPLE_COST_CAP_S = 1.0
SCRATCH_SAMPLE_ENTRY_CAP = 20_000
# Budget conversions use binary units: 1 GiB = 1,073,741,824 bytes, so the
# defaults are 3 GiB soft and 10 GiB hard.
SCRATCH_GIB_BYTES = 1024**3
DEFAULT_SCRATCH_SOFT_BUDGET_BYTES = 3 * SCRATCH_GIB_BYTES
DEFAULT_SCRATCH_HARD_BUDGET_BYTES = 10 * SCRATCH_GIB_BYTES


class _RedactingLogStream:
    """Redact complete watcher log lines while proxying text stream attributes."""

    def __init__(self, stream) -> None:
        self._stream = stream
        self._pending = ""

    def write(self, text: str) -> int:
        self._pending += text
        while "\n" in self._pending:
            line, self._pending = self._pending.split("\n", 1)
            self._stream.write(goalflight_output_redact.redact_text(line + "\n"))
        return len(text)

    def writelines(self, lines) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        if self._pending:
            self._stream.write(goalflight_output_redact.redact_text(self._pending))
            self._pending = ""
        self._stream.flush()

    def __getattr__(self, name: str):
        if name == "buffer":
            raise AttributeError(name)
        return getattr(self._stream, name)


def _redact_log_streams() -> None:
    if LOCAL_OVERRIDES.get("output_redaction_filter", True) is False:
        return
    if not isinstance(sys.stdout, _RedactingLogStream):
        sys.stdout = _RedactingLogStream(sys.stdout)
    if not isinstance(sys.stderr, _RedactingLogStream):
        sys.stderr = _RedactingLogStream(sys.stderr)

# `\**` tolerance: grok (and other markdown-emitting workers) write **COMPLETE:**
# etc.; without it the bold marker is never matched and the worker idle-times-out
# instead of waking the orchestrator (grok review, 2026-05-30). Mirrors watch-dispatch-tail.sh.
#
# Hardening (C-P1/D-P1 marker injection): only lines outside ```/~~~ fences are considered
# for markers. Terminal markers (RESULT/COMPLETE/etc) only trigger completion when they are
# the last non-empty line (post prefix-ignore, outside fence). READY/COMPLETE/RESULT/etc.
# Prevents cat/echo/print of marker tokens mid-output or inside fenced examples from
# false-completing the watcher.
_MARKER_KIND_ORDER = (
    "STATUS",
    "STEER-ACK",
    "STEER-REPLY",
    "RESULT",
    "USER-NEED",
    "USER-CONFIRM",
    "BLOCKED",
    "FAILED",
    "COMPLETE",
    "READY",
)
TERMINAL_MARKERS = frozenset(goalflight_terminal.TERMINAL_MARKERS)
TERMINAL_MARKER_KINDS = TERMINAL_MARKERS
SUCCESS_TERMINAL_MARKERS = frozenset(goalflight_terminal.SUCCESS_TERMINAL_MARKERS)
BLOCKING_TERMINAL_MARKERS = TERMINAL_MARKERS - SUCCESS_TERMINAL_MARKERS
MARKER_KINDS = frozenset(
    kind
    for kind in _MARKER_KIND_ORDER
    if kind in TERMINAL_MARKERS or kind in {"STATUS", "STEER-ACK", "STEER-REPLY"}
)
_MARKER_KIND_ALTERNATION = "|".join(re.escape(kind) for kind in _MARKER_KIND_ORDER if kind in MARKER_KINDS)
_TERMINAL_MARKER_KIND_ALTERNATION = "|".join(re.escape(kind) for kind in _MARKER_KIND_ORDER if kind in TERMINAL_MARKERS)
# Optional `!` comes from the shared grammar used by ACP extraction, permission
# guarding, ACK parsing, and this watcher. Consumer-specific fence, prompt-echo,
# markdown, and terminal-position rules remain local.
_SIGIL_OPT = goalflight_terminal.MARKER_SIGIL_OPT_RE
SHELL_TERMINAL_MARKER_RE = rf"^{_SIGIL_OPT}\**({_TERMINAL_MARKER_KIND_ALTERNATION}):\**"
MARKER_RE = re.compile(rf"^\**{_SIGIL_OPT}\**({_MARKER_KIND_ALTERNATION}):\**\s*(.*)$")
FINAL_TERMINAL_MARKER_RE = re.compile(
    rf"^(?:-\s+)?`?\**{_SIGIL_OPT}\**(?:STATUS:\s*)?"
    rf"({_TERMINAL_MARKER_KIND_ALTERNATION}):(.*)$"
)
MARKER_VOCAB_BULLET_RE = re.compile(
    rf"^-\s+`{_SIGIL_OPT}(?:{_MARKER_KIND_ALTERNATION}):`\s*$"
)
COMPLETION_SIGNOFF_RE = re.compile(
    r"^(?:STATUS:\s*)?(DONE|COMPLETE|FINISHED)\s*:?\s*[.!?]?$",
    re.IGNORECASE,
)
BARE_TERMINAL_MARKER_RE = re.compile(
    rf"^(?:{_SIGIL_OPT}(?:{_TERMINAL_MARKER_KIND_ALTERNATION}):\s*.*|"
    r"(?:DONE|COMPLETE|FINISHED)\s*:?\s*[.!?]?)$",
    re.IGNORECASE,
)
HARNESS_HOOK_TRAILER_LINES = frozenset({"hook: Stop", "hook: Stop Completed"})
HARNESS_TOKEN_COUNT_RE = re.compile(r"^\d{1,3}(?:,\d{3})*$|^\d+$")
# Session-resume footer some agent CLIs print AFTER the worker's own final line,
# e.g. "To resume this session: kimi -r session_<id>". The worker emitted its
# terminal marker correctly; the CLI then appended a line of its own, so the
# marker was no longer last and the live watcher scored a finished worker as
# dead. Observed repeatedly on kimi/cursor dispatches, each needing manual
# salvage of work that was already complete and staged.
HARNESS_RESUME_FOOTER_RE = re.compile(
    r"^(?:to\s+)?(?:resume|continue)\s+(?:this\s+)?session\s*:",
    re.IGNORECASE,
)


def _task_breadcrumb_error_is_missing_item(error: object) -> bool:
    """True when the breadcrumb failed only because the task id is not in the store.

    Distinguishes a bad dispatch input (a task id this repo does not have) from a
    broken store (corrupt or unwritable). Only the former leaves the worker's
    verdict intact; anything unrecognised is treated as the latter, so an
    unfamiliar error still blocks.
    """
    if not isinstance(error, dict):
        return False
    message = str(error.get("message") or "").lower()
    return "item not found" in message


def _is_harness_trailer_line(stripped: str) -> bool:
    """A line the AGENT CLI appended, not worker output."""
    return (
        stripped in HARNESS_HOOK_TRAILER_LINES
        or bool(HARNESS_RESUME_FOOTER_RE.match(stripped))
    )
HUNK_HEADER_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@")
PROMPT_ECHO_ANCHOR_SEARCH_LINES = 200
PROMPT_ECHO_MAX_ANCHORS = 10
TAIL_SCAN_CHUNK_BYTES = 64 * 1024
TAIL_SCAN_BOUNDARY_BYTES = 64
# Completed-tail reconciliation may scan beyond the bounded live window, but a
# single physical line must never defeat that memory bound. Every text read is
# capped; overlong physical lines keep only this prefix and skip the remainder.
STREAM_READ_CHUNK_CHARS = 64 * 1024
# Cannot-tell grace: idle_timeout exits only when every applicable probe
# looked and found nothing. CPU / descendants / tree mtime that return None
# (ps failed, walk failed) keep waiting; unknown is not death. A later
# give-up is liveness_indeterminate, not idle_timeout. The streak still
# protects against one-off noisy idle samples.
WEDGE_CONFIRM_SAMPLES = 2
# The worktree walks stat every file in the checkout and the socket check forks
# lsof. Run on every 2 s poll by every quiet watcher, they were the watcher
# fleet's filesystem load (2026-09-22). The tree answer now comes from FSEvents
# (``_LazyTreeMonitor``), fresh on every poll; the walk remains only where
# events are unavailable. That fallback walk, and the socket check, re-run at
# most this often and at least every quarter of the window they feed
# (``_probe_interval_for``).
#
# Staleness of a cached walk is one-sided: it can miss writes made after it
# ran, and the idle walk's early stop reports the first newer file rather
# than the newest, so a cached sample can only make a worker look MORE idle.
# Callers re-walk before acting on a "wedged" or indeterminate verdict; a
# cached "live" only delays recovery. FSEvents answers get the same
# confirmation. The socket is checked only when it decides the verdict, and
# only an open provider socket is cached: it can yield "waiting on provider"
# but never "wedged".
EXPENSIVE_PROBE_INTERVAL_S = 120.0


class _ThrottledProbe:
    """Cache one probe's result for ``interval_s`` of monotonic time."""

    def __init__(self, interval_s: float = EXPENSIVE_PROBE_INTERVAL_S) -> None:
        self.interval_s = interval_s
        self._at: float | None = None
        self._value = None

    def get(self, now_mono: float, probe, *, force: bool = False):
        """Return ``(value, fresh)``; ``fresh`` is True when ``probe`` ran now."""
        if force or self._at is None or now_mono - self._at >= self.interval_s:
            self._value = probe()
            self._at = now_mono
            return self._value, True
        return self._value, False

    def reset(self) -> None:
        self._at = None
        self._value = None


def _probe_interval_for(window_s: float | None) -> float:
    """Refresh interval for a probe feeding a ``window_s`` idle window.

    A cached sample can hide writes for one interval, so the interval must
    stay small against the window: at most a quarter of it. The production
    windows (900 s idle, 1080 s wedge probation) get the full cap.
    """
    override = goalflight_compat.allowed_env_override(
        "GOALFLIGHT_TEST_EXPENSIVE_PROBE_INTERVAL_S", "", test_mode=True
    )
    if override is not None:
        return float(override)
    if window_s is None or window_s <= 0:
        return EXPENSIVE_PROBE_INTERVAL_S
    return min(EXPENSIVE_PROBE_INTERVAL_S, window_s / 4.0)


# Operator kill switch for the FSEvents tree view; "0" falls back to walking.
TREE_EVENTS_ENV = "GOALFLIGHT_WATCH_TREE_EVENTS"


class _LazyTreeMonitor:
    """FSEvents view of a worker's tree, started on first use.

    ``snapshot()`` returns None whenever events cannot vouch for the tree
    (off macOS, a failed start or seed, or ``GOALFLIGHT_WATCH_TREE_EVENTS=0``)
    and callers walk instead. A failed start is not retried; the throttled walk
    is then the steady state for this watcher.
    """

    def __init__(self, root: Path | None) -> None:
        self.root = root
        self._monitor: tree_events.TreeEventMonitor | None = None
        self._disabled = root is None or os.environ.get(TREE_EVENTS_ENV, "1") == "0"

    def snapshot(self) -> tree_events.TreeSnapshot | None:
        if self._disabled:
            return None
        if self._monitor is None:
            self._monitor = tree_events.TreeEventMonitor.start(
                self.root, skip_names=_TREE_SKIP_DIR_NAMES
            )
            if self._monitor is None:
                self._disabled = True
                return None
        return self._monitor.snapshot()


def _newest_from_snapshot(
    snapshot: tree_events.TreeSnapshot, *, stop_if_newer_than: float | None
) -> TreeMtimeSample:
    """``sample_newest_mtime_under`` semantics over an event-kept map."""
    newest = snapshot.newest()
    if not snapshot.stat_failed:
        return TreeMtimeSample(newest=newest, available=True)
    found_newer = (
        stop_if_newer_than is not None
        and newest is not None
        and newest > stop_if_newer_than
    )
    return TreeMtimeSample(newest=newest, available=found_newer)


def _count_from_snapshot(
    snapshot: tree_events.TreeSnapshot, *, since_mtime: float
) -> wedge_watch.TreeWriteSample:
    """``count_tree_writes_since`` semantics over an event-kept map."""
    count = snapshot.count_newer_than(since_mtime)
    if snapshot.stat_failed and count == 0:
        return wedge_watch.TreeWriteSample(count=None, available=False)
    return wedge_watch.TreeWriteSample(count=count, available=True)


REPLY_WAIT_MARKER_KINDS = goalflight_terminal.WORKER_WAIT_QUESTION_KINDS
WORKER_WAIT_ARM_GRACE_SECS = 1.0
# Live salvage CANDIDATE: tail stale + tree quiet + cumulative CPU flat.
# Detection only; the watcher never kills. Probation is
# goalflight_wedge_watch.DEFAULT_PROBATION_S (1080s), derived from 719
# successful grok dispatches (p99 max-idle 965.7s). 5 minutes sat inside
# grok burst-gap range; the previous 900s default was itself below that
# p99 (19 complete grok workers recovered after 900–2398s of tail idle).
# Three-state verdicts live/wedged/UNKNOWN live in wedge_watch; this
# overlay stays non-terminal so a wedged flag cannot kill.
WORKER_STALLED_CANDIDATE_STATE = "worker_stalled_candidate"
WORKER_WEDGED_STATE = WORKER_STALLED_CANDIDATE_STATE  # alias; not an authoritative verdict
DEFAULT_WEDGE_IDLE_SECS = wedge_watch.DEFAULT_PROBATION_S
WEDGE_CPU_DELTA_EPSILON_S = wedge_watch.CPU_EPSILON_S
WEDGE_CAVEAT = (
    "remote-wait and burst-gap workers match this signature while healthy; "
    "controller judgment required"
)
WEDGE_EVIDENCE_KEYS = (
    "tail_age_s",
    "tree_age_s",
    "cpu_delta_s",
    "sample_interval_s",
    "threshold_s",
    "tail_bytes_grown",
    "tree_scan_kind",
    "tree_scan_root",
    "authoritative",
    "caveat",
)
WEDGE_TREE_LEG_WORKER_CWD = "worker_cwd"
WEDGE_TREE_LEG_INDETERMINATE = "indeterminate"
INDETERMINATE_TERM_GRACE_S = 1.0
INDETERMINATE_KILL_GRACE_S = 1.0
_TREE_SKIP_DIR_NAMES = frozenset(
    {
        ".git",
        "node_modules",
        "__pycache__",
        ".venv",
        "venv",
        ".mypy_cache",
        ".pytest_cache",
        ".tox",
        ".ruff_cache",
        "dist",
        "build",
        ".eggs",
        ".goal-flight",
    }
)
# A terminal marker is the worker's final act. Three default two-second poll
# intervals give wrappers time to flush and exit before the watcher decides
# whether later output disproved the candidate. This is a minimum decision
# grace, not a hard timeout for a live worker.
POST_TERMINAL_EXIT_GRACE_SECS = 6.0
BLOCKED_TASK_BREADCRUMB_STATE = "blocked_task_breadcrumb"
TRACE_RESOLUTION_RETRY_SECS = 300.0
TRACE_RESOLUTION_INITIAL_BACKOFF_S = 2.0
TRACE_RESOLUTION_MAX_BACKOFF_S = 60.0
TRACE_LSOF_TIMEOUT_SECS = 1.0
TRACE_LONG_RUNNING_SECS = 12 * 60 * 60.0
TRACE_REVIEW_SECS = 48 * 60 * 60.0
WORKER_RSS_SAMPLE_TIMEOUT_SECS = 1.0
WORKER_RSS_KILL_GRACE_SECS = 5.0
WORKER_RSS_SAMPLE_INTERVAL_S = 20.0
WORKER_RSS_RETRY_ATTEMPTS = 3
WORKER_RSS_RETRY_BACKOFF_S = 0.05
WORKER_RSS_COMMAND_MAX_CHARS = 512
RUSAGE_INFO_V4 = 4
RUSAGE_INFO_V4_PHYS_FOOTPRINT_OFFSET = 72
RUSAGE_INFO_V4_SIZE = 512
_LIBPROC = None


def classify_worker_wedge(
    *,
    worker_alive: bool,
    tail_age_s: float | None,
    tree_age_s: float | None,
    cpu_delta_s: float | None,
    sample_interval_s: float | None,
    threshold_s: float = DEFAULT_WEDGE_IDLE_SECS,
    cpu_epsilon_s: float = WEDGE_CPU_DELTA_EPSILON_S,
    tail_bytes_grown: int | None = None,
) -> dict | None:
    """Return a stall CANDIDATE when all three legs are sustained, else None.

    Legs, all required: tail mtime stale, worker-tree quiet, cumulative CPU
    time flat across two spaced samples. A single ``%cpu`` snapshot is not
    evidence — between operations it reads 0.0 and lies.

    This is not a verdict. A worker waiting on a remote/studio job is CPU-0,
    tail-quiet, and tree-quiet indefinitely while healthy; burst-gap grok
    workers look the same for many minutes between writes. ``tail_bytes_grown``
    is recorded for the controller, not used as a discriminator.
    """
    if not worker_alive:
        return None
    if threshold_s is None or threshold_s <= 0:
        return None
    if tail_age_s is None or tree_age_s is None:
        return None
    if cpu_delta_s is None or sample_interval_s is None:
        return None
    if sample_interval_s <= 0:
        return None
    if tail_age_s < threshold_s:
        return None
    if tree_age_s < threshold_s:
        return None
    if cpu_delta_s > cpu_epsilon_s:
        return None
    grown = 0 if tail_bytes_grown is None else max(0, int(tail_bytes_grown))
    return {
        "state": WORKER_STALLED_CANDIDATE_STATE,
        "tail_age_s": float(tail_age_s),
        "tree_age_s": float(tree_age_s),
        "cpu_delta_s": float(cpu_delta_s),
        "sample_interval_s": float(sample_interval_s),
        "threshold_s": float(threshold_s),
        "tail_bytes_grown": grown,
        "authoritative": False,
        "caveat": WEDGE_CAVEAT,
    }


def wedge_transition(*, was_wedged: bool, is_wedged: bool) -> str | None:
    if is_wedged and not was_wedged:
        return "enter"
    if was_wedged and not is_wedged:
        return "recover"
    return None


def emit_wedge_event(kind: str, dispatch_id: str, evidence: dict | None) -> None:
    tag = "WATCHER-STALL-CANDIDATE" if kind == "enter" else "WATCHER-STALL-CLEAR"
    body: dict[str, object] = {
        "dispatch_id": dispatch_id,
        "state": WORKER_STALLED_CANDIDATE_STATE if kind == "enter" else "running",
        "authoritative": False,
    }
    if isinstance(evidence, dict):
        for key in WEDGE_EVIDENCE_KEYS:
            if key in evidence:
                body[key] = evidence[key]
    print(tag + " " + json.dumps(body, sort_keys=True), flush=True)


def apply_worker_wedge(
    payload: dict,
    *,
    evidence: dict | None,
    previously_wedged: bool,
    dispatch_id: str,
) -> dict:
    """Flag a live payload as a stall candidate. Never kills, never terminalizes."""
    is_wedged = evidence is not None
    event = wedge_transition(was_wedged=previously_wedged, is_wedged=is_wedged)
    if is_wedged:
        payload["state"] = WORKER_STALLED_CANDIDATE_STATE
        payload["liveness_state"] = WORKER_STALLED_CANDIDATE_STATE
        payload["reason"] = "worker_stalled_candidate"
        payload["wedge_evidence"] = {
            key: evidence[key] for key in WEDGE_EVIDENCE_KEYS if key in evidence
        }
    if event is not None:
        emit_wedge_event(
            event,
            dispatch_id,
            evidence if evidence is not None else payload.get("wedge_evidence"),
        )
    return {"event": event, "wedged": is_wedged}


def apply_wedge_watch_observation(
    payload: dict,
    *,
    observation: wedge_watch.WedgeObservation,
    previously_wedged: bool,
    previous_verdict: str | None,
    dispatch_id: str,
) -> dict:
    """Surface a three-state watchlist verdict. Never kills, never terminalizes."""
    payload["wedge_verdict"] = observation.verdict
    payload["wedge_status_line"] = wedge_watch.format_status_line(observation)
    if observation.reason:
        payload["wedge_unknown_reason"] = observation.reason
    if observation.socket_state:
        payload["wedge_socket_state"] = observation.socket_state
    is_wedged = observation.verdict == wedge_watch.VERDICT_WEDGED
    event = wedge_transition(was_wedged=previously_wedged, is_wedged=is_wedged)
    if is_wedged:
        payload["state"] = WORKER_STALLED_CANDIDATE_STATE
        payload["liveness_state"] = WORKER_STALLED_CANDIDATE_STATE
        payload["reason"] = "worker_stalled_candidate"
        payload["wedge_evidence"] = {
            "verdict": observation.verdict,
            "tail_age_s": observation.quiet_s,
            "cpu_delta_s": observation.cpu_s,
            "tree_writes": observation.tree_writes,
            "tail_bytes_grown": observation.tail_delta_bytes,
            "watchlisted_s": observation.watchlisted_s,
            "socket_state": observation.socket_state,
            "authoritative": False,
            "caveat": WEDGE_CAVEAT,
        }
    if event is not None:
        emit_wedge_event(
            event,
            dispatch_id,
            payload.get("wedge_evidence") if is_wedged else None,
        )
    if (
        observation.verdict != wedge_watch.VERDICT_LIVE
        and previous_verdict != observation.verdict
    ):
        print(payload["wedge_status_line"], flush=True)
    return {"event": event, "wedged": is_wedged, "verdict": observation.verdict}


class TreeMtimeSample:
    """Result of one worktree mtime walk.

    ``available`` is True only when the walk finished. ``newest`` is None
    for an empty tree (looked, found no files) and a float when at least
    one file was stat'd. Callers must not treat ``available is False`` as
    an empty tree: that is "could not look".
    """

    __slots__ = ("newest", "available")

    def __init__(self, newest: float | None, available: bool) -> None:
        self.newest = newest
        self.available = available

    def __repr__(self) -> str:
        return f"TreeMtimeSample(newest={self.newest!r}, available={self.available!r})"


def sample_newest_mtime_under(
    root: Path | None,
    *,
    skip_names: frozenset[str] = _TREE_SKIP_DIR_NAMES,
    stop_if_newer_than: float | None = None,
) -> TreeMtimeSample:
    """Walk ``root`` for the newest file mtime, skipping cache/VCS noise dirs.

    When ``stop_if_newer_than`` is set, return as soon as any file is newer
    than that cutoff (the tree is not quiet). Does not follow symlinks.
    A walk or individual file ``stat()`` that raises is unavailable, unless a
    file newer than the cutoff was already found — that positive observation
    is enough to prove the tree is alive.
    """
    if root is None:
        return TreeMtimeSample(newest=None, available=False)
    try:
        if not root.is_dir():
            return TreeMtimeSample(newest=None, available=False)
    except OSError:
        return TreeMtimeSample(newest=None, available=False)
    newest: float | None = None
    stat_failed = False

    def _raise_walk_error(err: OSError) -> None:
        # Default os.walk swallows scandir errors, so a permission failure
        # looks like an empty tree. That is the same cannot-tell class as a
        # failed ps walk: "could not look" must not become "looked, nothing".
        raise err

    try:
        for dirpath, dirnames, filenames in os.walk(
            root, followlinks=False, onerror=_raise_walk_error
        ):
            dirnames[:] = [name for name in dirnames if name not in skip_names]
            for name in filenames:
                path = Path(dirpath) / name
                try:
                    mtime = path.stat().st_mtime
                except OSError:
                    stat_failed = True
                    continue
                if newest is None or mtime > newest:
                    newest = mtime
                if stop_if_newer_than is not None and mtime > stop_if_newer_than:
                    return TreeMtimeSample(newest=mtime, available=True)
    except OSError:
        if (
            stop_if_newer_than is not None
            and newest is not None
            and newest > stop_if_newer_than
        ):
            return TreeMtimeSample(newest=newest, available=True)
        return TreeMtimeSample(newest=newest, available=False)
    return TreeMtimeSample(newest=newest, available=not stat_failed)


def newest_mtime_under(
    root: Path | None,
    *,
    skip_names: frozenset[str] = _TREE_SKIP_DIR_NAMES,
    stop_if_newer_than: float | None = None,
) -> float | None:
    """Newest file mtime under ``root``, or None if empty/unreadable.

    Prefer ``sample_newest_mtime_under`` when the caller must distinguish
    "looked and found nothing" from "could not look".
    """
    return sample_newest_mtime_under(
        root, skip_names=skip_names, stop_if_newer_than=stop_if_newer_than
    ).newest


def _expand_path(raw: object) -> Path | None:
    if raw in (None, ""):
        return None
    try:
        return Path(str(raw)).expanduser()
    except (TypeError, ValueError):
        return None


def _resolved_path(path: Path) -> Path:
    try:
        return path.resolve(strict=False)
    except OSError:
        return path


def _argv_option_value(argv: object, flag: str) -> str | None:
    if not isinstance(argv, list):
        return None
    prefix = flag + "="
    for index, item in enumerate(argv):
        if not isinstance(item, str):
            continue
        if item == flag and index + 1 < len(argv):
            nxt = argv[index + 1]
            if isinstance(nxt, str) and not nxt.startswith("-"):
                return nxt
        if item.startswith(prefix) and len(item) > len(prefix):
            return item[len(prefix) :]
    return None


def _first_path(*raws: object) -> Path | None:
    for raw in raws:
        path = _expand_path(raw)
        if path is not None:
            return path
    return None


def resolve_wedge_tree_leg(
    record: dict | None = None,
    *,
    project_root: Path | str | None = None,
    worker_cwd: Path | str | None = None,
    status: dict | None = None,
) -> dict:
    """Choose the tree the stall detector may scan.

    A distinct per-dispatch cwd (b-217 ``worker_cwd`` / ``-C``) is the only
    shape this leg can measure: sibling worktrees under the canonical root
    are other workers' writes. When cwd is missing or *is* the canonical
    root, the leg is indeterminate — do not pretend the shared tree is this
    worker's life.
    """
    rec = record if isinstance(record, dict) else {}
    sidecar = status if isinstance(status, dict) else {}
    envelope = rec.get("request_envelope") if isinstance(rec.get("request_envelope"), dict) else {}
    env_request = envelope.get("request") if isinstance(envelope.get("request"), dict) else {}
    request = rec.get("request") if isinstance(rec.get("request"), dict) else {}
    cwd = _first_path(
        worker_cwd,
        rec.get("worker_cwd"),
        _argv_option_value(rec.get("dispatch_argv"), "--cwd"),
        env_request.get("cwd"),
        request.get("cwd"),
        sidecar.get("worker_cwd"),
        sidecar.get("worktree_path"),
    )
    canonical = _first_path(
        rec.get("project_root"),
        project_root,
        sidecar.get("project_root"),
    )
    if cwd is not None and not cwd.is_absolute():
        return {
            "kind": WEDGE_TREE_LEG_INDETERMINATE,
            "reason": "worker_cwd_not_absolute",
            "scan_root": None,
            "worker_cwd": str(cwd),
            "canonical_root": str(_resolved_path(canonical)) if canonical else None,
        }
    if canonical is not None and not canonical.is_absolute():
        return {
            "kind": WEDGE_TREE_LEG_INDETERMINATE,
            "reason": "canonical_root_not_absolute",
            "scan_root": None,
            "worker_cwd": str(cwd) if cwd is not None else None,
            "canonical_root": str(canonical),
        }
    cwd_s = str(_resolved_path(cwd)) if cwd is not None else None
    canonical_s = str(_resolved_path(canonical)) if canonical is not None else None
    if cwd is None:
        return {
            "kind": WEDGE_TREE_LEG_INDETERMINATE,
            "reason": "missing_worker_cwd",
            "scan_root": None,
            "worker_cwd": None,
            "canonical_root": canonical_s,
        }
    if canonical is None:
        return {
            "kind": WEDGE_TREE_LEG_INDETERMINATE,
            "reason": "missing_canonical_root",
            "scan_root": None,
            "worker_cwd": cwd_s,
            "canonical_root": None,
        }
    cwd_cmp = _resolved_path(cwd)
    canonical_cmp = _resolved_path(canonical)
    if cwd_cmp == canonical_cmp:
        return {
            "kind": WEDGE_TREE_LEG_INDETERMINATE,
            "reason": "cwd_is_canonical_root",
            "scan_root": None,
            "worker_cwd": str(cwd_cmp),
            "canonical_root": str(canonical_cmp),
        }
    return {
        "kind": WEDGE_TREE_LEG_WORKER_CWD,
        "reason": "distinct_worker_cwd",
        "scan_root": cwd_cmp,
        "worker_cwd": str(cwd_cmp),
        "canonical_root": str(canonical_cmp),
    }


def serialize_cputime_sample(sample: dict[int, float] | None) -> dict[str, float] | None:
    if not sample:
        return None
    out: dict[str, float] = {}
    for pid, seconds in sample.items():
        try:
            out[str(int(pid))] = float(seconds)
        except (TypeError, ValueError):
            continue
    return out or None


def deserialize_cputime_sample(raw: object) -> dict[int, float] | None:
    if not isinstance(raw, dict) or not raw:
        return None
    out: dict[int, float] = {}
    for key, value in raw.items():
        try:
            out[int(key)] = float(value)
        except (TypeError, ValueError):
            continue
    return out or None


def load_wedge_watch_state(payload: dict | None) -> dict:
    """Restore last CPU sample + announcement from the status sidecar.

    Chosen persistence: the watcher's own status.json, written every poll.
    CPU samples cannot be derived from other durable inputs; announcement
    can also be inferred from ``state == worker_stalled_candidate``.
    """
    empty = {
        "cputime_sample": None,
        "cputime_sampled_at": None,
        "candidate_announced_at": None,
        "watchlisted_at": None,
        "last_observe_epoch": None,
        "last_verdict": None,
    }
    if not isinstance(payload, dict):
        return dict(empty)
    blob = payload.get("wedge_watch")
    if not isinstance(blob, dict):
        blob = {}
    sampled_at = blob.get("cputime_sampled_at")
    announced = blob.get("candidate_announced_at")
    try:
        sampled_at_f = float(sampled_at) if sampled_at is not None else None
    except (TypeError, ValueError):
        sampled_at_f = None
    try:
        announced_f = float(announced) if announced is not None else None
    except (TypeError, ValueError):
        announced_f = None
    if announced_f is None and payload.get("state") in {
        WORKER_STALLED_CANDIDATE_STATE,
        "worker_wedged",
    }:
        updated = payload.get("updated_at")
        try:
            announced_f = float(updated) if updated is not None else 0.0
        except (TypeError, ValueError):
            announced_f = 0.0
    def _opt_float(value: object) -> float | None:
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    last_verdict = blob.get("last_verdict")
    if last_verdict not in {
        wedge_watch.VERDICT_LIVE,
        wedge_watch.VERDICT_WEDGED,
        wedge_watch.VERDICT_UNKNOWN,
    }:
        last_verdict = None
    return {
        "cputime_sample": deserialize_cputime_sample(blob.get("cputime_sample")),
        "cputime_sampled_at": sampled_at_f,
        "candidate_announced_at": announced_f,
        "watchlisted_at": _opt_float(blob.get("watchlisted_at")),
        "last_observe_epoch": _opt_float(blob.get("last_observe_epoch")),
        "last_verdict": last_verdict,
    }


def dump_wedge_watch_state(
    *,
    cputime_sample: dict[int, float] | None,
    cputime_sampled_at: float | None,
    candidate_announced_at: float | None,
    watchlisted_at: float | None = None,
    last_observe_epoch: float | None = None,
    last_verdict: str | None = None,
) -> dict:
    return {
        "cputime_sample": serialize_cputime_sample(cputime_sample),
        "cputime_sampled_at": cputime_sampled_at,
        "candidate_announced_at": candidate_announced_at,
        "watchlisted_at": watchlisted_at,
        "last_observe_epoch": last_observe_epoch,
        "last_verdict": last_verdict,
    }


def _read_json_object(path: Path) -> dict | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _load_dispatch_record(dispatch_id: str) -> dict | None:
    if not dispatch_id:
        return None
    try:
        path = goalflight_ledger.record_path(dispatch_id, create=False)
        return _read_json_object(path)
    except OSError:
        return None


def _terminal_deadline_open(deadline: float) -> bool:
    return time.monotonic() < deadline


def _terminal_process_census(
    *, deadline: float,
) -> list[dict[str, int | str]] | None:
    """Take one complete native process snapshot for terminal seat cleanup."""
    if not _terminal_deadline_open(deadline):
        return None
    if sys.platform == "darwin":
        return goalflight_compat._darwin_process_cleanup_snapshot(deadline=deadline)
    if not sys.platform.startswith("linux"):
        return None
    try:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(
            encoding="ascii"
        ).strip()
        if not boot_id or not _terminal_deadline_open(deadline):
            return None
        entries = os.scandir("/proc")
        if not _terminal_deadline_open(deadline):
            entries.close()
            return None
    except OSError:
        return None

    rows: list[dict[str, int | str]] = []
    try:
        for entry in entries:
            if not _terminal_deadline_open(deadline):
                return None
            if not entry.name.isdigit():
                continue
            pid = int(entry.name)
            try:
                stat_text = Path(entry.path, "stat").read_text(encoding="ascii")
                if not _terminal_deadline_open(deadline):
                    return None
                fields = stat_text[stat_text.rfind(")") + 2 :].split()
                state = fields[0]
                ppid = int(fields[1])
                start_ticks = int(fields[19])
                status = Path(entry.path, "status").read_text(encoding="ascii")
                if not _terminal_deadline_open(deadline):
                    return None
            except FileNotFoundError:
                continue
            except (IndexError, OSError, UnicodeError, ValueError):
                return None
            uid_line = next(
                (line for line in status.splitlines() if line.startswith("Uid:")),
                None,
            )
            if uid_line is None:
                return None
            try:
                uids = uid_line.split()[1:]
                effective_uid = int(uids[1])
            except (IndexError, ValueError):
                return None
            if pid <= 0 or ppid < 0 or start_ticks <= 0:
                return None
            if not _terminal_deadline_open(deadline):
                return None
            rows.append(
                {
                    "pid": pid,
                    "ppid": ppid,
                    "uid": effective_uid,
                    "status": state,
                    "start_token": f"linux:{boot_id}:{start_ticks}",
                }
            )
    finally:
        entries.close()
    return rows if _terminal_deadline_open(deadline) else None


def _dispatch_attempt_ancestry(
    dispatch_id: str,
    *,
    deadline: float,
) -> set[str] | None:
    """Read one dispatch's parent chain; None means an ambiguous ledger."""
    ancestry: set[str] = set()
    current = dispatch_id
    while current:
        if not _terminal_deadline_open(deadline):
            return None
        if current in ancestry:
            return None
        ancestry.add(current)
        record = _load_dispatch_record(current)
        if not _terminal_deadline_open(deadline):
            return None
        if not isinstance(record, dict) or record.get("dispatch_id") != current:
            return None
        parent = record.get("parent_dispatch_id")
        if parent in (None, ""):
            break
        if not isinstance(parent, str):
            return None
        current = parent.strip()
        if not current:
            return None
    return ancestry


def _terminal_seat_has_live_resume_attempt(
    dispatch_id: str,
    dispatch_record: dict | None,
    *,
    deadline: float,
) -> bool:
    """Fail closed if any STARTING/RUNNING attempt shares this resume lineage."""
    if not dispatch_id or not isinstance(dispatch_record, dict):
        return True
    project_root = str(dispatch_record.get("project_root") or "").strip()
    if not project_root:
        return True
    if not _terminal_deadline_open(deadline):
        return True
    lineage = _dispatch_attempt_ancestry(dispatch_id, deadline=deadline)
    if lineage is None:
        return True
    if not _terminal_deadline_open(deadline):
        return True
    try:
        import goalflight_journal

        journal = goalflight_journal.Journal.open_reader(project_root)
        rows = journal.read_all(
            """SELECT dispatch_id FROM dispatch_attempts
                 WHERE project_root = ?
                   AND lifecycle_state IN ('STARTING', 'RUNNING')""",
            (str(journal.project_root),),
        )
        if not _terminal_deadline_open(deadline):
            return True
    except Exception:
        return True
    for row in rows:
        if not _terminal_deadline_open(deadline):
            return True
        active_id = str(row["dispatch_id"] or "").strip()
        if not active_id:
            return True
        active_lineage = _dispatch_attempt_ancestry(active_id, deadline=deadline)
        if active_lineage is None:
            return True
        if lineage & active_lineage:
            return True
    return not _terminal_deadline_open(deadline)


def _terminal_seat_registered_controller_pids(
    dispatch_record: dict | None,
    *,
    deadline: float,
) -> dict[int, str] | None:
    """Read active lease owners; unknown identity retains the whole seat."""
    if not isinstance(dispatch_record, dict):
        return None
    project_root = str(dispatch_record.get("project_root") or "").strip()
    if not project_root or not _terminal_deadline_open(deadline):
        return None
    try:
        import goalflight_journal

        journal = goalflight_journal.Journal.open_reader(project_root)
        rows = journal.read_all(
            """SELECT pid, start_token FROM controller_leases
                 WHERE project_root = ? AND state = 'ACTIVE'""",
            (str(journal.project_root),),
        )
    except Exception:
        return None
    if not _terminal_deadline_open(deadline):
        return None
    owners: dict[int, str] = {}
    for row in rows:
        if not _terminal_deadline_open(deadline):
            return None
        pid = row["pid"]
        token = row["start_token"]
        if pid is None and token is None:
            return None
        if (
            isinstance(pid, bool)
            or not isinstance(pid, int)
            or pid <= 0
            or not isinstance(token, str)
            or not token
        ):
            return None
        identity = goalflight_compat.process_identity_matches(pid, token)
        if not _terminal_deadline_open(deadline):
            return None
        if identity is None:
            return None
        if identity:
            previous = owners.get(pid)
            if previous is not None and previous != token:
                return None
            owners[pid] = token
    return owners if _terminal_deadline_open(deadline) else None


def _parse_process_start_token(token: object) -> tuple[str, tuple[int, ...]] | None:
    if not isinstance(token, str):
        return None
    darwin = re.fullmatch(r"darwin:([1-9][0-9]*):([0-9]+)", token)
    if darwin:
        microseconds = int(darwin.group(2))
        if microseconds >= 1_000_000:
            return None
        return "darwin", (int(darwin.group(1)), microseconds)
    linux = re.fullmatch(r"linux:([0-9a-fA-F-]{36}):([1-9][0-9]*)", token)
    if linux:
        return "linux:" + linux.group(1).lower(), (int(linux.group(2)),)
    return None


def _process_started_after(start_token: object, baseline_token: object) -> bool | None:
    process_start = _parse_process_start_token(start_token)
    baseline_start = _parse_process_start_token(baseline_token)
    if process_start is None or baseline_start is None:
        return None
    if process_start[0] != baseline_start[0]:
        return None
    return process_start[1] > baseline_start[1]


def _process_is_under_seat(cwd: object, seat: Path) -> bool | None:
    if not isinstance(cwd, str) or not cwd:
        return None
    try:
        path = Path(cwd).resolve(strict=False)
        root = seat.resolve(strict=False)
    except (OSError, RuntimeError):
        return None
    return path == root or root in path.parents


def _terminal_cleanup_pool_seat(
    worker_cwd: object,
    dispatch_record: dict | None,
    *,
    deadline: float,
) -> Path | None:
    """Accept a managed pool seat or direct read-only pool member."""
    if not isinstance(worker_cwd, str) or not Path(worker_cwd).is_absolute():
        return None
    project_root_text = (
        dispatch_record.get("project_root")
        if isinstance(dispatch_record, dict)
        else None
    )
    if not isinstance(project_root_text, str) or not project_root_text.strip():
        return None
    try:
        project_root = Path(project_root_text).resolve(strict=False)
        seat = Path(worker_cwd).resolve(strict=False)
        relative = seat.relative_to(project_root)
    except (OSError, RuntimeError, ValueError):
        return None
    if not _terminal_deadline_open(deadline):
        return None
    try:
        import goalflight_worktree_pool

        managed_verdict, _reason = goalflight_worktree_pool.managed_worktree_path_verdict(
            seat,
            project_root=project_root,
        )
        managed_seat_name = None
        if len(relative.parts) == 2 and relative.parts[0] == "worktrees":
            managed_seat_name = relative.parts[1]
        elif len(relative.parts) == 3 and relative.parts[0] == "worktrees":
            managed_seat_name = relative.parts[2]
        if (
            managed_seat_name is not None
            and goalflight_worktree_pool.is_captive_seat_name(managed_seat_name)
            and managed_verdict == goalflight_worktree_pool.YES
        ):
            return seat if _terminal_deadline_open(deadline) else None
        verdict, _reason = goalflight_worktree_pool.read_only_worktree_path_verdict(
            seat,
            project_root=project_root,
        )
    except Exception:
        return None
    if not _terminal_deadline_open(deadline):
        return None
    return seat if verdict == goalflight_worktree_pool.YES else None


def _terminal_seat_process_matches(
    row: dict[str, int | str],
    *,
    dispatch_id: str,
    seat: Path,
    worker_start_token: str,
    uid: int,
    deadline: float,
) -> bool | None:
    if not _terminal_deadline_open(deadline):
        return None
    pid = row.get("pid")
    token = row.get("start_token")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if pid == os.getpid():
        return False
    if row.get("uid") != uid:
        return False
    if row.get("status") in {"Z", "z", 5}:
        return False
    started_after = _process_started_after(token, worker_start_token)
    if started_after is None:
        return None
    if not started_after:
        return False
    if not _terminal_deadline_open(deadline):
        return None
    cwd = goalflight_compat._process_cwd(pid, deadline=deadline)
    if not _terminal_deadline_open(deadline):
        return None
    if cwd is None:
        identity = goalflight_compat.process_identity_matches(pid, str(token))
        if not _terminal_deadline_open(deadline):
            return None
        return False if identity is False else None
    under_seat = _process_is_under_seat(cwd, seat)
    if under_seat is None or not under_seat:
        return under_seat
    if not _terminal_deadline_open(deadline):
        return None
    environment = goalflight_compat._process_environment(pid, deadline=deadline)
    if not _terminal_deadline_open(deadline):
        return None
    if environment is None:
        identity = goalflight_compat.process_identity_matches(pid, str(token))
        if not _terminal_deadline_open(deadline):
            return None
        return False if identity is False else None
    values = [
        entry.split("=", 1)[1]
        for entry in environment
        if entry.startswith("GOALFLIGHT_DISPATCH_ID=")
    ]
    if len(values) > 1:
        return None
    return values == [dispatch_id]


def _terminal_process_descendants(
    roots: set[int],
    census_by_pid: dict[int, dict[str, int | str]],
    *,
    deadline: float,
) -> set[int] | None:
    children: dict[int, list[int]] = {}
    for pid, row in census_by_pid.items():
        if not _terminal_deadline_open(deadline):
            return None
        ppid = row.get("ppid")
        if isinstance(ppid, bool) or not isinstance(ppid, int) or ppid < 0:
            return None
        children.setdefault(ppid, []).append(pid)

    found = set(roots)
    frontier = list(roots)
    while frontier:
        if not _terminal_deadline_open(deadline):
            return None
        parent = frontier.pop()
        for child in children.get(parent, ()):
            if child not in found:
                found.add(child)
                frontier.append(child)
    return found if _terminal_deadline_open(deadline) else None


def _dispatch_seat_cleanup_candidates(
    dispatch_id: str,
    worker_identity: dict | None,
    worker_cwd: object,
    *,
    dispatch_record: dict | None,
    deadline: float | None = None,
    census_out: dict[int, dict[str, int | str]] | None = None,
) -> list[tuple[int, str]] | None:
    """Return owned orphan generations; None means retain the whole seat."""
    if deadline is None:
        deadline = time.monotonic() + _TERMINAL_SEAT_SWEEP_TIMEOUT_S
    seat = _terminal_cleanup_pool_seat(
        worker_cwd,
        dispatch_record,
        deadline=deadline,
    )
    if seat is None or not _terminal_deadline_open(deadline):
        return None
    if _terminal_seat_has_live_resume_attempt(
        dispatch_id,
        dispatch_record,
        deadline=deadline,
    ):
        return None
    worker_token = (
        worker_identity.get("start_token")
        if isinstance(worker_identity, dict)
        else None
    )
    if not dispatch_id or _parse_process_start_token(worker_token) is None:
        return None
    if not _terminal_deadline_open(deadline):
        return None
    lease_owners = _terminal_seat_registered_controller_pids(
        dispatch_record,
        deadline=deadline,
    )
    if lease_owners is None or not _terminal_deadline_open(deadline):
        return None
    census = _terminal_process_census(deadline=deadline)
    if census is None:
        return None
    for row in census:
        if not _terminal_deadline_open(deadline):
            return None
        pid = row.get("pid")
        ppid = row.get("ppid")
        uid_value = row.get("uid")
        if (
            isinstance(pid, bool)
            or not isinstance(pid, int)
            or pid <= 0
            or isinstance(ppid, bool)
            or not isinstance(ppid, int)
            or ppid < 0
            or isinstance(uid_value, bool)
            or not isinstance(uid_value, int)
            or _parse_process_start_token(row.get("start_token")) is None
            or not isinstance(row.get("status"), (int, str))
        ):
            return None
    by_pid = {
        row.get("pid"): row
        for row in census
        if isinstance(row.get("pid"), int)
        and not isinstance(row.get("pid"), bool)
    }
    if len(by_pid) != len(census):
        return None
    if census_out is not None:
        census_out.clear()
        census_out.update(by_pid)
    uid = os.geteuid()
    if any(
        pid not in by_pid or by_pid[pid].get("start_token") != token
        for pid, token in lease_owners.items()
    ):
        return None
    protected_pids = _terminal_process_descendants(
        set(lease_owners), by_pid, deadline=deadline
    )
    if protected_pids is None:
        return None
    orphan_roots: set[int] = set()
    for row in census:
        if not _terminal_deadline_open(deadline):
            return None
        if row.get("ppid") != 1:
            continue
        if row["pid"] in protected_pids:
            continue
        matches = _terminal_seat_process_matches(
            row,
            dispatch_id=dispatch_id,
            seat=seat,
            worker_start_token=str(worker_token),
            uid=uid,
            deadline=deadline,
        )
        if matches is None:
            return None
        if matches:
            orphan_roots.add(int(row["pid"]))

    descendant_pids = _terminal_process_descendants(
        orphan_roots, by_pid, deadline=deadline
    )
    if descendant_pids is None:
        return None

    candidates: dict[int, str] = {}
    for pid in descendant_pids - orphan_roots - protected_pids:
        if not _terminal_deadline_open(deadline):
            return None
        row = by_pid.get(pid)
        if row is None:
            return None
        matches = _terminal_seat_process_matches(
            row,
            dispatch_id=dispatch_id,
            seat=seat,
            worker_start_token=str(worker_token),
            uid=uid,
            deadline=deadline,
        )
        if matches is None:
            return None
        if matches:
            candidates[pid] = str(row["start_token"])
    for pid in orphan_roots:
        row = by_pid[pid]
        candidates[pid] = str(row["start_token"])

    for pid, token in list(candidates.items()):
        if not _terminal_deadline_open(deadline):
            return None
        identity = goalflight_compat.process_identity_matches(pid, token)
        if not _terminal_deadline_open(deadline):
            return None
        if identity is None:
            return None
        if identity is False:
            del candidates[pid]
    if not _terminal_deadline_open(deadline):
        return None
    return sorted(candidates.items())


def _terminal_process_is_zombie(pid: int, *, deadline: float) -> bool | None:
    """Use only native state; unknown process state is not permission to kill."""
    if not _terminal_deadline_open(deadline):
        return None
    if sys.platform == "darwin":
        info = goalflight_compat._darwin_process_bsd_info(pid)
        if not _terminal_deadline_open(deadline) or info is None:
            return None
        return info["status"] == 5
    if sys.platform.startswith("linux"):
        state = goalflight_compat.pid_is_zombie(pid)
        return state if _terminal_deadline_open(deadline) else None
    return None


def _signal_terminal_seat_process(
    pid: int,
    start_token: str,
    signum: int,
    *,
    dispatch_id: str,
    dispatch_record: dict | None,
    deadline: float,
    census_by_pid: dict[int, dict[str, int | str]],
) -> bool:
    if not _terminal_deadline_open(deadline):
        return False
    if _terminal_seat_has_live_resume_attempt(
        dispatch_id,
        dispatch_record,
        deadline=deadline,
    ):
        return False
    if not _terminal_deadline_open(deadline):
        return False
    lease_owners = _terminal_seat_registered_controller_pids(
        dispatch_record,
        deadline=deadline,
    )
    if lease_owners is None or not _terminal_deadline_open(deadline):
        return False
    if any(
        owner_pid not in census_by_pid
        or census_by_pid[owner_pid].get("start_token") != owner_token
        for owner_pid, owner_token in lease_owners.items()
    ):
        return False
    protected_pids = _terminal_process_descendants(
        set(lease_owners), census_by_pid, deadline=deadline
    )
    if protected_pids is None or pid in protected_pids:
        return False
    if not _terminal_deadline_open(deadline):
        return False
    if goalflight_compat.process_identity_matches(pid, start_token) is not True:
        return False
    if not _terminal_deadline_open(deadline):
        return False
    # macOS has no generation-bound signal, so a PID reuse between this check
    # and os.kill remains the accepted residual race.
    try:
        os.kill(pid, signum)
        return True
    except OSError:
        return False


def _sweep_terminal_dispatch_seat(
    dispatch_id: str,
    worker_identity: dict | None,
    worker_cwd: object,
    *,
    dispatch_record: dict | None,
    deadline: float | None = None,
) -> None:
    if deadline is None:
        deadline = time.monotonic() + _TERMINAL_SEAT_SWEEP_TIMEOUT_S
    census_by_pid: dict[int, dict[str, int | str]] = {}
    candidates = _dispatch_seat_cleanup_candidates(
        dispatch_id,
        worker_identity,
        worker_cwd,
        dispatch_record=dispatch_record,
        deadline=deadline,
        census_out=census_by_pid,
    )
    if candidates is None or not _terminal_deadline_open(deadline):
        return
    terminated: dict[int, str] = {}
    for pid, token in candidates:
        if not _terminal_deadline_open(deadline):
            return
        if _signal_terminal_seat_process(
            pid,
            token,
            signal.SIGTERM,
            dispatch_id=dispatch_id,
            dispatch_record=dispatch_record,
            deadline=deadline,
            census_by_pid=census_by_pid,
        ):
            terminated[pid] = token
    if not terminated or not _terminal_deadline_open(deadline):
        return

    grace_deadline = min(
        deadline,
        time.monotonic() + _TERMINAL_SEAT_SWEEP_GRACE_S,
    )
    survivors: dict[int, str] = {}
    while _terminal_deadline_open(deadline) and time.monotonic() < grace_deadline:
        survivors = {}
        for pid, token in terminated.items():
            if not _terminal_deadline_open(deadline):
                return
            identity = goalflight_compat.process_identity_matches(pid, token)
            if not _terminal_deadline_open(deadline):
                return
            if identity is not True:
                continue
            zombie = _terminal_process_is_zombie(pid, deadline=deadline)
            if zombie is False:
                survivors[pid] = token
        if not survivors or time.monotonic() >= grace_deadline:
            break
        time.sleep(min(0.05, grace_deadline - time.monotonic()))

    if not _terminal_deadline_open(deadline):
        return
    for pid, token in survivors.items():
        if not _terminal_deadline_open(deadline):
            return
        _signal_terminal_seat_process(
            pid,
            token,
            signal.SIGKILL,
            dispatch_id=dispatch_id,
            dispatch_record=dispatch_record,
            deadline=deadline,
            census_by_pid=census_by_pid,
        )


def _sweep_terminal_dispatch_seat_bounded(
    dispatch_id: str,
    worker_identity: dict | None,
    worker_cwd: object,
    *,
    dispatch_record: dict | None,
) -> None:
    """Keep watcher finalization within the one discovery and signal deadline."""
    deadline = time.monotonic() + _TERMINAL_SEAT_SWEEP_TIMEOUT_S
    errors: list[Exception] = []

    def run() -> None:
        try:
            _sweep_terminal_dispatch_seat(
                dispatch_id,
                worker_identity,
                worker_cwd,
                dispatch_record=dispatch_record,
                deadline=deadline,
            )
        except Exception as exc:
            errors.append(exc)

    worker = threading.Thread(
        target=run,
        name="goalflight-terminal-seat-sweep",
        daemon=True,
    )
    worker.start()
    worker.join(max(0.0, deadline - time.monotonic()))
    if not worker.is_alive() and errors:
        raise errors[0]


def _dispatch_is_superseded(dispatch_id: str) -> bool:
    """Whether this dispatch has lost task ownership to a replacement."""
    record = _load_dispatch_record(dispatch_id)
    return isinstance(record, dict) and bool(record.get("superseded_by"))


def _tail_mtime_age_s(path: Path, *, now: float) -> float | None:
    try:
        return max(0.0, now - path.stat().st_mtime)
    except OSError:
        return None


def _post_terminal_candidate_action(
    *,
    worker_alive: bool,
    tail_grew: bool,
    grace_expired: bool,
    idle_confirmed: bool,
) -> str:
    """Choose the pure state transition for a pending success marker.

    Continued output from the same live worker disproves a terminal candidate
    once the short exit grace has elapsed. Without growth, the watcher keeps
    the candidate pending until either process identity says the worker died or
    post-terminal idle is confirmed (measured CPU idle plus tail silence for
    ``max_idle_secs``, after the exit grace). That idle signal must not wait
    on tree/descendant probes: skipped probes stay unknown, unknown is not a
    wedge, and waiting for process death then trusts COMPLETE as success.
    """
    if not worker_alive:
        return "terminalize"
    if not grace_expired:
        return "pending"
    if tail_grew:
        return "discard"
    if idle_confirmed:
        return "terminalize"
    return "pending"


def _known_trace_roots(*, state_dir: Path | None = None, home: Path | None = None) -> tuple[Path, ...]:
    user_home = (home or Path.home()).expanduser().resolve(strict=False)
    machine_state = (state_dir or goalflight_ledger.state_dir()).expanduser().resolve(strict=False)
    roots = [
        user_home / ".codex" / "sessions",
        user_home / ".kimi-code" / "sessions",
        # grok and cursor journal every turn too, and had no root here at all,
        # so their workers could never earn a trace veto no matter how busy
        # they were -- the tail was the only signal they had (t-186).
        user_home / ".grok" / "sessions",
        user_home / ".cursor" / "projects",
    ]
    dispatch_homes = (machine_state / "dispatch-homes").resolve(strict=False)
    try:
        roots.extend(
            path / "sessions"
            for path in dispatch_homes.iterdir()
            if path.is_dir()
            and not path.is_symlink()
            and path.resolve(strict=False).parent == dispatch_homes
        )
    except OSError:
        pass
    return tuple(path.resolve(strict=False) for path in roots)


def _path_under_known_trace_root(path: Path, roots: tuple[Path, ...]) -> bool:
    try:
        resolved = path.expanduser().resolve(strict=False)
        return any(resolved != root and resolved.is_relative_to(root) for root in roots)
    except (OSError, RuntimeError, ValueError):
        return False


def _newest_trace_file(root: Path, roots: tuple[Path, ...]) -> Path | None:
    try:
        candidates = [
            path.resolve(strict=False)
            for path in root.rglob("*")
            if path.is_file() and _path_under_known_trace_root(path, roots)
        ]
        return max(candidates, key=lambda path: (path.stat().st_mtime, str(path))) if candidates else None
    except (OSError, RuntimeError, ValueError):
        return None


# One sample for the descendant walk: pid, parent, and run-state together.
# ``state=`` is the BSD/procps first-character run-state field (Z = zombie).
# A failed sample must stay unknown; a missing state token is not a zombie.
PS_LIVE_DESCENDANT_FORMAT = "pid=,ppid=,state="


def _parse_ppid_children(ps_output: str) -> dict[int, list[int]]:
    children: dict[int, list[int]] = {}
    for line in ps_output.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            children.setdefault(int(parts[1]), []).append(int(parts[0]))
        except ValueError:
            continue
    return children


def _is_zombie_or_defunct_state(state: str | None) -> bool:
    """True only when the sampled state token is Z/defunct.

    A missing or empty token is not evidence of death. Callers must not treat
    an absent field as "no live child".
    """
    if not state:
        return False
    token = state.strip()
    if not token:
        return False
    if token[0] in {"Z", "z"}:
        return True
    return "defunct" in token.lower()


def _parse_descendant_ps_rows(ps_output: str) -> list[tuple[int, int, str | None]]:
    rows: list[tuple[int, int, str | None]] = []
    for line in ps_output.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            child_pid = int(parts[0])
            ppid = int(parts[1])
        except ValueError:
            continue
        state = parts[2] if len(parts) >= 3 else None
        rows.append((child_pid, ppid, state))
    return rows


def _native_process_rows(
    *, require_complete: bool = False,
) -> list[tuple[int, int, str | None, int]] | None:
    """Read PID/PPID/state/process-group rows on supported POSIX hosts."""
    if (
        goalflight_compat.allowed_env_override(
            "GOALFLIGHT_TEST_DISABLE_NATIVE_PROCESS_PROBES", "", test_mode=True
        )
        == "1"
    ):
        return None
    if sys.platform.startswith("linux"):
        try:
            entries = os.scandir("/proc")
        except OSError:
            return None
        rows: list[tuple[int, int, str | None, int]] = []
        try:
            for entry in entries:
                if not entry.name.isdigit():
                    continue
                try:
                    stat = Path(entry.path, "stat").read_text(encoding="utf-8")
                    fields = stat[stat.rfind(")") + 2 :].split()
                    pgrp = int(fields[2]) if len(fields) > 2 else -1
                    rows.append((int(entry.name), int(fields[1]), fields[0], pgrp))
                except FileNotFoundError:
                    continue
                except (IndexError, OSError, ValueError):
                    if require_complete:
                        # Keep enough identity to ask ps whether this failed
                        # row belongs to the worker tree. An unrelated hidden
                        # pid must not invalidate the worker's memory sample.
                        rows.append((int(entry.name), -1, "unreadable", -1))
                    continue
        finally:
            entries.close()
        return rows
    if sys.platform == "darwin":
        snapshot = goalflight_compat.darwin_process_snapshot(
            require_complete=require_complete
        )
        if snapshot is None:
            return None
        return [
            (
                row["pid"],
                row["ppid"],
                "Z" if row["status"] == 5 else "R",
                row["pgid"],
            )
            for row in snapshot
        ]
    return None


def process_phys_footprint_bytes(pid: int) -> int:
    """Read Darwin ``ri_phys_footprint`` using ``proc_pid_rusage``."""
    global _LIBPROC
    if sys.platform != "darwin":
        raise OSError("proc_pid_rusage is available only on macOS")
    if _LIBPROC is None:
        _LIBPROC = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    proc_pid_rusage = _LIBPROC.proc_pid_rusage
    proc_pid_rusage.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
    proc_pid_rusage.restype = ctypes.c_int
    buffer = ctypes.create_string_buffer(RUSAGE_INFO_V4_SIZE)
    ctypes.set_errno(0)
    result = proc_pid_rusage(pid, RUSAGE_INFO_V4, ctypes.byref(buffer))
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error) if error else "proc_pid_rusage failed")
    return int(
        ctypes.c_uint64.from_buffer(
            buffer, RUSAGE_INFO_V4_PHYS_FOOTPRINT_OFFSET
        ).value
    )


def sample_process_group_rss(
    worker_pid: int | None,
    *,
    worker_pgid: int | None = None,
    ps_runner=None,
) -> tuple[list[dict[str, object]] | None, str | None]:
    """Sample tree descendants and worker-group members with bound identities."""
    try:
        parsed_worker_pid = int(worker_pid) if worker_pid is not None else 0
    except (TypeError, ValueError):
        parsed_worker_pid = 0
    if parsed_worker_pid <= 0:
        return None, "invalid worker pid"
    try:
        parsed_worker_pgid = (
            int(worker_pgid)
            if worker_pgid is not None
            else process_group_id(parsed_worker_pid) or 0
        )
    except (TypeError, ValueError):
        parsed_worker_pgid = 0
    if parsed_worker_pgid <= 0:
        return None, "invalid worker process group"
    pids = _worker_process_tree(
        parsed_worker_pid,
        worker_pgid=parsed_worker_pgid,
        require_complete=True,
    )
    if pids is None or parsed_worker_pid not in pids:
        return None, "worker process tree unavailable"
    identities: dict[int, dict] = {}
    sample_errors: list[str] = []
    for pid in pids:
        try:
            identity = goalflight_compat.process_start_identity(pid)
        except Exception as exc:
            if pid != parsed_worker_pid and _rss_target_dead(pid):
                continue
            message = f"pid {pid}: {type(exc).__name__}: {exc}"
            if pid == parsed_worker_pid:
                return None, message
            sample_errors.append(message)
            continue
        if not isinstance(identity, dict) or not identity.get("start_token"):
            if pid != parsed_worker_pid and _rss_target_dead(pid):
                continue
            message = f"pid {pid}: process identity unavailable"
            if pid == parsed_worker_pid:
                return None, message
            sample_errors.append(message)
            continue
        identities[pid] = dict(identity)
    if parsed_worker_pid not in identities:
        return None, "worker process identity unavailable"
    if not identities:
        return None, "worker process tree is empty"
    runner = ps_runner or subprocess.run
    try:
        result = runner(
            [
                "ps", "-o", "pid=,rss=,command=", "-p",
                ",".join(str(pid) for pid in identities),
            ],
            stdout=subprocess.PIPE,
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=WORKER_RSS_SAMPLE_TIMEOUT_SECS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError, TypeError, ValueError) as exc:
        return None, f"{type(exc).__name__}: {exc}"
    if getattr(result, "returncode", 1) != 0:
        return None, f"ps exited {getattr(result, 'returncode', 'unknown')}"
    ps_rows: dict[int, tuple[int, str]] = {}
    for raw_line in str(getattr(result, "stdout", "") or "").splitlines():
        fields = raw_line.strip().split(maxsplit=2)
        if len(fields) < 2:
            continue
        try:
            pid = int(fields[0])
            rss_kb = int(fields[1])
        except (TypeError, ValueError):
            continue
        if pid <= 0 or rss_kb < 0 or pid not in identities:
            continue
        command = (fields[2] if len(fields) >= 3 else f"pid {pid}").strip()
        ps_rows[pid] = (rss_kb, command[:WORKER_RSS_COMMAND_MAX_CHARS])
    rows: list[dict[str, object]] = []
    for pid, identity in identities.items():
        sampled = ps_rows.get(pid)
        if sampled is None:
            if pid != parsed_worker_pid and _rss_target_dead(pid):
                continue
            message = f"pid {pid}: ps omitted a live worker-tree process"
            if pid == parsed_worker_pid:
                return None, message
            sample_errors.append(message)
            continue
        ps_rss_kb, command = sampled
        try:
            if sys.platform == "darwin":
                footprint_bytes = process_phys_footprint_bytes(pid)
                rss_kb = (footprint_bytes + 1023) // 1024
            else:
                footprint_bytes = None
                rss_kb = ps_rss_kb
            current_identity = goalflight_compat.process_start_identity(pid)
        except Exception as exc:
            if pid != parsed_worker_pid and _rss_target_dead(pid):
                continue
            message = f"pid {pid}: {type(exc).__name__}: {exc}"
            if pid == parsed_worker_pid:
                return None, message
            sample_errors.append(message)
            continue
        if (
            not isinstance(current_identity, dict)
            or current_identity.get("start_token") != identity.get("start_token")
        ):
            if pid != parsed_worker_pid and _rss_target_dead(pid):
                continue
            message = f"pid {pid}: process identity changed during memory sample"
            if pid == parsed_worker_pid:
                return None, message
            sample_errors.append(message)
            continue
        row: dict[str, object] = {
            "pid": pid,
            "rss_kb": int(rss_kb),
            "command": command,
            "identity": identity,
        }
        if footprint_bytes is not None:
            row["phys_footprint_bytes"] = int(footprint_bytes)
        rows.append(row)
    return rows, "; ".join(sample_errors) or None


def _fine_process_identity(
    pid: int,
    expected_identity: dict | None,
) -> tuple[bool, str, dict | None]:
    """Require the fine start token before authorizing an RSS signal."""
    if not isinstance(expected_identity, dict):
        return False, "identity_indeterminate", None
    expected_pid = expected_identity.get("pid")
    expected_start_token = expected_identity.get("start_token")
    if not expected_start_token:
        return False, "identity_indeterminate", None
    if expected_pid not in (None, pid):
        return False, "pid_mismatch", None
    try:
        current = goalflight_compat.process_start_identity(pid)
    except Exception:
        current = None
    if not isinstance(current, dict) or not current.get("start_token"):
        return False, "identity_indeterminate", current
    if current.get("pid") not in (None, pid):
        return False, "pid_mismatch", current
    if current.get("start_token") != expected_start_token:
        return False, "pid_reused_start_token", current
    return True, "matched", current


def _verify_rss_signal_scope(
    offender_pid: int,
    *,
    worker_pid: int,
    worker_pgid: int | None,
    expected_worker_identity: dict | None,
    expected_offender_identity: dict | None,
) -> tuple[bool, str, dict | None, dict | None, int | None]:
    """Revalidate identities and current worker-tree or process-group scope."""
    worker_ok, worker_reason, worker_identity = _fine_process_identity(
        worker_pid, expected_worker_identity
    )
    if not worker_ok:
        return False, f"worker_{worker_reason}", worker_identity, None, None
    offender_ok, offender_reason, offender_identity = _fine_process_identity(
        offender_pid, expected_offender_identity
    )
    if not offender_ok:
        return False, f"offender_{offender_reason}", worker_identity, offender_identity, None
    current_tree = _worker_process_tree(
        worker_pid,
        worker_pgid=worker_pgid,
        require_complete=True,
    )
    if current_tree is None:
        return False, "worker_tree_probe_failed", worker_identity, offender_identity, None
    if offender_pid not in current_tree:
        reason = (
            "offender_not_current_descendant"
            if worker_pgid is None
            else "offender_not_current_descendant_or_group_member"
        )
        return False, reason, worker_identity, offender_identity, None
    # Bind the ancestry snapshot to the same worker and offender generations.
    worker_ok, worker_reason, worker_identity = _fine_process_identity(
        worker_pid, expected_worker_identity
    )
    if not worker_ok:
        return False, f"worker_{worker_reason}", worker_identity, None, None
    offender_ok, offender_reason, offender_identity = _fine_process_identity(
        offender_pid, expected_offender_identity
    )
    if not offender_ok:
        return False, f"offender_{offender_reason}", worker_identity, offender_identity, None
    return True, "verified", worker_identity, offender_identity, None


def _rss_target_dead(pid: int) -> bool:
    """Confirm that the exact target generation has exited."""
    try:
        if goalflight_compat.pid_is_zombie(pid) is True:
            return True
    except Exception:
        pass
    try:
        current = goalflight_compat.process_start_identity(pid)
    except Exception:
        current = None
    if isinstance(current, dict) and current.get("start_token"):
        return False
    try:
        return goalflight_compat.pid_liveness(pid) is False
    except Exception:
        return False


def terminate_rss_offender(
    offender_pid: int,
    *,
    worker_pid: int,
    worker_pgid: int | None = None,
    expected_identity: dict | None,
    offender_identity: dict | None = None,
) -> dict[str, object]:
    """Terminate one verified worker process, never a reused PID or the engine."""
    scope = "engine" if offender_pid == worker_pid else "descendant"
    if scope == "engine":
        return {
            "scope": scope,
            "verdict": "engine_exempt",
            "signals": [],
        }
    if offender_identity is None:
        return {
            "scope": scope,
            "verdict": "offender_identity_missing",
            "signals": [],
        }
    signals_sent: list[str] = []
    errors: list[str] = []
    last_reason = "termination_not_confirmed"
    terminated = False
    for sig, sig_name, wait_s in (
        (signal.SIGTERM, "SIGTERM", WORKER_RSS_KILL_GRACE_SECS),
        (signal.SIGKILL, "SIGKILL", WORKER_RSS_RETRY_BACKOFF_S),
    ):
        for attempt in range(WORKER_RSS_RETRY_ATTEMPTS):
            verified, reason, _worker_current, _offender_current, _ = (
                _verify_rss_signal_scope(
                    offender_pid,
                    worker_pid=worker_pid,
                    worker_pgid=worker_pgid,
                    expected_worker_identity=expected_identity,
                    expected_offender_identity=offender_identity,
                )
            )
            if not verified:
                last_reason = reason
                if reason == "offender_identity_indeterminate" and _rss_target_dead(
                    offender_pid
                ):
                    terminated = True
                break
            signal_failed = False
            try:
                # The identity/ancestry recheck and os.kill cannot be atomic. The
                # remaining TOCTOU window is microseconds; PID reuse inside
                # it is not a practical risk on macOS, but the recheck still
                # keeps this path fail-closed before every signal.
                os.kill(offender_pid, sig)
                signals_sent.append(sig_name)
            except OSError as exc:
                signal_failed = True
                errors.append(f"{sig_name}:{type(exc).__name__}: {exc}")
            time.sleep(
                WORKER_RSS_RETRY_BACKOFF_S * (2**attempt)
                if signal_failed
                else wait_s
                if sig == signal.SIGTERM
                else WORKER_RSS_RETRY_BACKOFF_S * (2**attempt)
            )
            if _rss_target_dead(offender_pid):
                terminated = True
                last_reason = "target_exited"
                break
            verified_after, reason_after, *_ = _verify_rss_signal_scope(
                offender_pid,
                worker_pid=worker_pid,
                worker_pgid=worker_pgid,
                expected_worker_identity=expected_identity,
                expected_offender_identity=offender_identity,
            )
            if not verified_after:
                last_reason = reason_after
                break
            last_reason = reason_after
            if sig == signal.SIGTERM and not signal_failed:
                break
        if terminated or last_reason != "verified":
            break
    verdict = (
        f"{scope}_terminated"
        if terminated
        else f"{scope}_termination_failed"
    )
    result: dict[str, object] = {
        "scope": scope,
        "verdict": verdict,
        "signals": signals_sent,
        "termination_reason": last_reason,
    }
    if errors:
        result["errors"] = errors
    return result


def _memory_sample_delay_s() -> float:
    interval = WORKER_RSS_SAMPLE_INTERVAL_S
    raw_interval = goalflight_compat.allowed_env_override(
        "GOALFLIGHT_TEST_WORKER_RSS_SAMPLE_INTERVAL_S",
        "",
        test_mode=True,
    )
    try:
        if raw_interval is not None:
            interval = float(raw_interval)
    except (TypeError, ValueError):
        interval = WORKER_RSS_SAMPLE_INTERVAL_S
    if interval <= 0 or not math.isfinite(interval):
        interval = WORKER_RSS_SAMPLE_INTERVAL_S
    return max(0.05, interval)


def post_worker_memory_event(
    dispatch_id: str,
    event: dict[str, object],
) -> None:
    """Send one idempotent memory-cap notice to the dispatch controller."""
    try:
        import goalflight_messages as gm

        record = _load_dispatch_record(dispatch_id)
        if not isinstance(record, dict) or record.get("dispatch_id") != dispatch_id:
            return
        controller_label = str(record.get("controller_label") or "").strip()
        project_root = record.get("project_root")
        if not controller_label or not project_root:
            return
        pid = int(event.get("pid", 0))
        identity = event.get("identity")
        start_token = (
            str(identity.get("start_token"))
            if isinstance(identity, dict) and identity.get("start_token")
            else "unknown"
        )
        verdict = str(event.get("verdict") or "unknown")
        event_id = str(uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"goalflight:worker-rss-ceiling:{dispatch_id}:{pid}:{start_token}:{verdict}",
        ))
        messages_dir = gm.default_messages_dir()
        if any(
            envelope.get("id") == event_id
            for envelope in gm.read_envelopes_tolerant(
                gm.inbox_path(messages_dir, dispatch_id), carrier_errors=[],
            )
        ):
            return
        if event.get("phys_footprint_bytes") is not None:
            metric = (
                f"phys_footprint_bytes={event['phys_footprint_bytes']} "
                f"group_phys_footprint_bytes={event.get('group_phys_footprint_bytes')}"
            )
            group_metric = ""
        else:
            metric = f"rss_mb={event.get('rss_mb')}"
            group_metric = f"group_rss_mb={event.get('group_rss_mb')} "
        detail = (
            f"pid={pid} command={event.get('command')!r} {metric} "
            f"{group_metric}"
            f"ceiling_mb={event.get('ceiling_mb')} "
            f"limit={event.get('limit')} verdict={event.get('verdict')}"
        )
        gm.post_message(
            dispatch_id=dispatch_id,
            msg_type="controller-notice",
            payload={"text": f"worker memory ceiling exceeded: {detail}"},
            messages_dir=messages_dir,
            source={"node": "local", "adapter": "watcher", "transport": "worker-memory"},
            addressee=gm.controller_addressee(
                controller_label, project_root=project_root,
            ),
            priority="urgent",
            event_id=event_id,
        )
    except Exception:
        # Status and watcher output remain authoritative if controller mail is
        # unavailable; a notice failure must not kill the watcher.
        return


def _scratch_budget_limits(env: dict[str, str] | None = None) -> tuple[int, int]:
    """Resolve configurable binary-GiB scratch thresholds."""
    values = os.environ if env is None else env

    def configured_bytes(name: str, local_name: str, default: int) -> int:
        raw = values.get(name)
        if raw in (None, ""):
            raw = LOCAL_OVERRIDES.get(local_name)
        if raw in (None, ""):
            return default
        try:
            gib = float(raw)
        except (TypeError, ValueError, OverflowError):
            return default
        if not math.isfinite(gib) or gib <= 0:
            return default
        # GiB multiplied by bytes/GiB gives the configured byte threshold.
        return int(gib * SCRATCH_GIB_BYTES)

    soft = configured_bytes(
        "GOALFLIGHT_SCRATCH_SOFT_BUDGET_GIB",
        "scratch_soft_budget_gib",
        DEFAULT_SCRATCH_SOFT_BUDGET_BYTES,
    )
    hard = configured_bytes(
        "GOALFLIGHT_SCRATCH_HARD_BUDGET_GIB",
        "scratch_hard_budget_gib",
        DEFAULT_SCRATCH_HARD_BUDGET_BYTES,
    )
    return soft, max(soft, hard)


def _sample_scratch_tree(
    path: Path, *, time_budget_s: float = SCRATCH_SAMPLE_COST_CAP_S,
    max_entries: int = SCRATCH_SAMPLE_ENTRY_CAP, monotonic=None,
) -> dict | None:
    """Measure allocated file bytes with a one-second / 20,000-entry cap."""
    clock = monotonic or time.monotonic
    try:
        root = Path(path)
        root_info = root.lstat()
    except OSError:
        return None
    if stat_module.S_ISLNK(root_info.st_mode) or not stat_module.S_ISDIR(root_info.st_mode):
        return None
    try:
        max_entries = max(1, int(max_entries))
        time_budget_s = max(0.0, float(time_budget_s))
    except (TypeError, ValueError, OverflowError):
        max_entries = SCRATCH_SAMPLE_ENTRY_CAP
        time_budget_s = SCRATCH_SAMPLE_COST_CAP_S
    started = clock()
    deadline = started + time_budget_s
    pending: list[tuple[Path, str | None]] = [(root, None)]
    total_bytes = 0
    subdirectory_bytes: dict[str, int] = {}
    entries = 0
    complete = True
    while pending:
        if entries >= max_entries or clock() >= deadline:
            complete = False
            break
        directory, owner = pending.pop()
        try:
            with os.scandir(directory) as children:
                for child in children:
                    if entries >= max_entries or clock() >= deadline:
                        complete = False
                        break
                    entries += 1
                    try:
                        info = child.stat(follow_symlinks=False)
                    except OSError:
                        complete = False
                        continue
                    if stat_module.S_ISDIR(info.st_mode):
                        pending.append((Path(child.path), owner or child.name))
                        continue
                    if not stat_module.S_ISREG(info.st_mode):
                        continue
                    # POSIX st_blocks counts 512-byte units; fall back to st_size bytes.
                    allocated_bytes = (
                        max(0, int(info.st_blocks)) * 512
                        if hasattr(info, "st_blocks")
                        else max(0, int(info.st_size))
                    )
                    total_bytes += allocated_bytes
                    if owner is not None:
                        # Both totals are allocated bytes assigned to this top-level directory.
                        subdirectory_bytes[owner] = (
                            subdirectory_bytes.get(owner, 0) + allocated_bytes
                        )
        except OSError:
            complete = False
    return {
        "bytes": total_bytes,
        "complete": complete and not pending,
        "entries": entries,
        "largest_subdirs": sorted(
            subdirectory_bytes.items(), key=lambda item: (-item[1], item[0])
        )[:3],
        "elapsed_s": max(0.0, clock() - started),
    }


def _format_scratch_budget_size(byte_count: int) -> str:
    # Dividing allocated bytes by bytes/GiB gives a human-readable GiB value.
    return f"{byte_count / SCRATCH_GIB_BYTES:.2f} GiB"


def _scratch_budget_steer_text(sample: dict, soft_budget_bytes: int) -> str:
    approximate = "" if sample.get("complete") else "at least "
    largest = sample.get("largest_subdirs")
    names = [
        f"{json.dumps(str(name), ensure_ascii=True)} ({_format_scratch_budget_size(size)})"
        for name, size in largest[:3]
    ] if isinstance(largest, list) else []
    largest_text = ", ".join(names) if names else "none found in the bounded scan"
    return (
        f"worker scratch is {approximate}{_format_scratch_budget_size(sample['bytes'])} "
        f"(soft budget {_format_scratch_budget_size(soft_budget_bytes)}); "
        f"three largest scanned subdirectories: {largest_text}. Delete artifacts "
        "you no longer need, or move heavy output to remote CI/studios; keep only summaries."
    )


def _append_scratch_budget_steer(
    dispatch_id: str, sample: dict, *, soft_budget_bytes: int,
    trigger_bytes: int,
) -> tuple[bool, int]:
    sample_bytes = int(sample.get("bytes", 0))
    # The next steer waits for a further doubling of the sampled byte count.
    next_threshold_bytes = max(sample_bytes, trigger_bytes) * 2
    path = goalflight_steer_mailbox.steer_file(dispatch_id)
    event_context = {
        "event": "scratch-budget-soft",
        "trigger_bytes": trigger_bytes,
        "next_threshold_bytes": next_threshold_bytes,
        "sampled_bytes": sample_bytes,
    }
    existing_entry: dict | None = None

    def validate_existing(entries: list[dict]) -> dict | None:
        nonlocal existing_entry
        existing_entry = next(
            (
                entry for entry in entries
                if isinstance(entry.get("context"), dict)
                and entry["context"].get("event") == "scratch-budget-soft"
                and entry["context"].get("trigger_bytes") == trigger_bytes
            ),
            None,
        )
        return existing_entry

    try:
        entry = goalflight_steer_mailbox.append_steer_entry(
            path,
            _scratch_budget_steer_text(sample, soft_budget_bytes),
            dispatch_id=dispatch_id,
            sender={"node": "local", "adapter": "watcher", "transport": "scratch-budget"},
            context=event_context,
            validate_existing=validate_existing,
        )
    except Exception:
        return False, trigger_bytes
    if existing_entry is not None:
        recorded_next = existing_entry.get("context", {}).get("next_threshold_bytes")
        if isinstance(recorded_next, int) and not isinstance(recorded_next, bool):
            return False, max(trigger_bytes, recorded_next)
        return False, trigger_bytes
    return True, next_threshold_bytes


def _post_scratch_budget_hard_notice(
    dispatch_id: str, hard_budget_bytes: int, dispatch_record: dict | None,
) -> bool:
    """Publish one idempotent controller notice for a dispatch's hard breach."""
    try:
        import goalflight_messages as gm

        record = dispatch_record if isinstance(dispatch_record, dict) else None
        if record is None or record.get("dispatch_id") != dispatch_id:
            record = _load_dispatch_record(dispatch_id)
        if not isinstance(record, dict):
            return False
        controller_label = str(record.get("controller_label") or "").strip()
        project_root = record.get("project_root")
        if not controller_label or not project_root:
            latest = _load_dispatch_record(dispatch_id)
            if isinstance(latest, dict) and latest.get("dispatch_id") == dispatch_id:
                record = latest
            controller_label = str(record.get("controller_label") or "").strip()
            project_root = record.get("project_root")
        if not controller_label or not project_root:
            return False
        messages_dir = gm.default_messages_dir()
        event_id = str(uuid.uuid5(
            uuid.NAMESPACE_URL, f"goalflight:scratch-budget-hard:{dispatch_id}",
        ))
        existing = next(
            (
                envelope
                for envelope in gm.read_envelopes_tolerant(
                    gm.inbox_path(messages_dir, dispatch_id), carrier_errors=[],
                )
                if envelope.get("id") == event_id
            ),
            None,
        )
        if existing is not None:
            return True
        gm.post_message(
            dispatch_id=dispatch_id,
            msg_type="controller-notice",
            payload={
                "text": (
                    "worker scratch exceeded the hard budget "
                    f"({_format_scratch_budget_size(hard_budget_bytes)}); "
                    "please have the worker remove unneeded artifacts or move "
                    "heavy output to remote CI/studios"
                ),
            },
            messages_dir=messages_dir,
            source={"node": "local", "adapter": "watcher", "transport": "scratch-budget"},
            addressee=gm.controller_addressee(
                controller_label, project_root=project_root,
            ),
            priority="urgent",
            event_id=event_id,
        )
        return True
    except Exception:
        return False


def _enforce_scratch_budget_sample(
    dispatch_id: str, sample: dict, *, soft_budget_bytes: int,
    hard_budget_bytes: int, next_steer_bytes: int,
    dispatch_record: dict | None,
) -> int:
    sample_bytes = int(sample.get("bytes", 0))
    while sample_bytes > next_steer_bytes:
        appended, advanced_threshold = _append_scratch_budget_steer(
            dispatch_id,
            sample,
            soft_budget_bytes=soft_budget_bytes,
            trigger_bytes=next_steer_bytes,
        )
        if advanced_threshold <= next_steer_bytes:
            break
        next_steer_bytes = advanced_threshold
        if appended:
            break
    if sample_bytes > hard_budget_bytes:
        _post_scratch_budget_hard_notice(
            dispatch_id, hard_budget_bytes, dispatch_record,
        )
    return next_steer_bytes


def _walk_process_tree(pid: int, children: dict[int, list[int]]) -> tuple[int, ...]:
    found: list[int] = []
    pending = [pid]
    while pending:
        current = pending.pop()
        if current in found:
            continue
        found.append(current)
        pending.extend(children.get(current, ()))
    return tuple(found)


def _worker_process_tree(
    pid: int,
    *,
    worker_pgid: int | None = None,
    ps_runner=None,
    require_complete: bool = False,
) -> tuple[int, ...] | None:
    def include_worker_group(
        tree: tuple[int, ...], process_groups: list[tuple[int, int]],
    ) -> tuple[int, ...]:
        # Only managed workers launched in a new session own their process
        # group. A shared group may contain unrelated peer processes, so it
        # contributes no members beyond the verified PPID walk.
        if worker_pgid != pid or not any(
            row_pid == pid and row_pgid == worker_pgid
            for row_pid, row_pgid in process_groups
        ):
            return tree
        return tuple(dict.fromkeys((
            *tree,
            *(row_pid for row_pid, row_pgid in process_groups if row_pgid == worker_pgid),
        )))

    if ps_runner is None:
        rows = _native_process_rows(require_complete=require_complete)
        if rows is not None:
            if require_complete and any(state == "unreadable" for _, _, state, _ in rows):
                # A broad /proc census may hit hidepid on unrelated users. Use
                # the existing ps tree walker to retain only verified worker
                # ancestry, including any unreadable descendants.
                return _worker_process_tree(
                    pid,
                    worker_pgid=worker_pgid,
                    ps_runner=subprocess.run,
                    require_complete=True,
                )
            tree = _walk_process_tree(
                pid,
                _parse_ppid_children("\n".join(
                    f"{child_pid} {ppid}" for child_pid, ppid, _state, _pgid in rows
                )),
            )
            if require_complete and pid not in tree:
                return None
            return include_worker_group(
                tree, [(row_pid, row_pgid) for row_pid, _ppid, _state, row_pgid in rows]
            )
        if require_complete:
            return None
        return (pid,)
    runner = ps_runner or subprocess.run
    try:
        process_format = "pid=,ppid=,pgid=" if worker_pgid is not None else "pid=,ppid="
        proc = runner(
            ["ps", "-axo", process_format],
            capture_output=True,
            text=True,
            timeout=TRACE_LSOF_TIMEOUT_SECS,
            check=False,
        )
        if require_complete and getattr(proc, "returncode", 1) != 0:
            return None
        children = _parse_ppid_children(proc.stdout or "")
        tree = _walk_process_tree(pid, children)
        if require_complete and pid not in tree:
            return None
        if worker_pgid is None:
            return tree
        process_groups: list[tuple[int, int]] = []
        for line in (proc.stdout or "").splitlines():
            fields = line.split()
            if len(fields) < 3:
                continue
            try:
                process_groups.append((int(fields[0]), int(fields[2])))
            except ValueError:
                continue
        return include_worker_group(tree, process_groups)
    except (OSError, subprocess.TimeoutExpired, TypeError, ValueError):
        if require_complete:
            return None
        return (pid,)


def _native_open_file_paths(pid: int) -> list[Path] | None:
    """Return files held by ``pid`` without forking ``lsof``."""
    if sys.platform.startswith("linux"):
        paths: list[Path] = []
        try:
            descriptors = Path(f"/proc/{pid}/fd").iterdir()
        except OSError:
            return paths
        for descriptor in descriptors:
            try:
                target = os.readlink(descriptor)
            except OSError:
                continue
            if target.endswith(" (deleted)"):
                target = target[:-10]
            if target.startswith("/"):
                paths.append(Path(target))
        return paths
    if sys.platform != "darwin":
        return None
    try:
        class ProcFileInfo(ctypes.Structure):
            _fields_ = [
                ("openflags", ctypes.c_uint32),
                ("status", ctypes.c_uint32),
                ("offset", ctypes.c_int64),
                ("file_type", ctypes.c_int32),
                ("guardflags", ctypes.c_uint32),
            ]

        class VinfoStat(ctypes.Structure):
            _fields_ = [
                ("dev", ctypes.c_uint32),
                ("mode", ctypes.c_uint16),
                ("nlink", ctypes.c_uint16),
                ("ino", ctypes.c_uint64),
                ("uid", ctypes.c_uint32),
                ("gid", ctypes.c_uint32),
                ("atime", ctypes.c_int64),
                ("atimensec", ctypes.c_int64),
                ("mtime", ctypes.c_int64),
                ("mtimensec", ctypes.c_int64),
                ("ctime", ctypes.c_int64),
                ("ctimensec", ctypes.c_int64),
                ("birthtime", ctypes.c_int64),
                ("birthtimensec", ctypes.c_int64),
                ("size", ctypes.c_int64),
                ("blocks", ctypes.c_int64),
                ("blksize", ctypes.c_int32),
                ("flags", ctypes.c_uint32),
                ("generation", ctypes.c_uint32),
                ("rdev", ctypes.c_uint32),
                ("qspare1", ctypes.c_int64),
                ("qspare2", ctypes.c_int64),
            ]

        class VnodeInfo(ctypes.Structure):
            _fields_ = [
                ("stat", VinfoStat),
                ("vnode_type", ctypes.c_int),
                ("padding", ctypes.c_int),
                ("fsid", ctypes.c_int32 * 2),
            ]

        class ProcFdInfo(ctypes.Structure):
            _fields_ = [("fd", ctypes.c_int32), ("fd_type", ctypes.c_uint32)]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        libproc.proc_pidinfo.argtypes = (
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_uint64,
            ctypes.c_void_p,
            ctypes.c_int,
        )
        libproc.proc_pidinfo.restype = ctypes.c_int
        libproc.proc_pidfdinfo.argtypes = (
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_int,
        )
        libproc.proc_pidfdinfo.restype = ctypes.c_int
        fd_size = ctypes.sizeof(ProcFdInfo)
        capacity = 4096
        while True:
            fd_buffer = (ctypes.c_ubyte * capacity)()
            byte_count = libproc.proc_pidinfo(
                pid, 1, 0, ctypes.byref(fd_buffer), capacity
            )
            if byte_count < 0:
                return None
            if byte_count == 0:
                return None
            if byte_count < capacity:
                break
            capacity *= 2
            if capacity > 131072:
                return None
        path_offset = ctypes.sizeof(ProcFileInfo) + ctypes.sizeof(VnodeInfo)
        result: list[Path] = []
        for offset in range(0, max(0, byte_count - fd_size + 1), fd_size):
            fd_info = ProcFdInfo.from_buffer_copy(fd_buffer, offset)
            if fd_info.fd_type != 1:
                continue
            path_buffer = (ctypes.c_ubyte * (path_offset + 1024))()
            if libproc.proc_pidfdinfo(
                pid, fd_info.fd, 2, ctypes.byref(path_buffer), len(path_buffer)
            ) <= path_offset:
                return None
            raw_path = bytes(path_buffer)[path_offset : path_offset + 1024]
            value = raw_path.split(b"\0", 1)[0]
            if value:
                result.append(Path(value.decode("utf-8", errors="replace")))
        return result
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def live_descendant_count(pid: int, *, ps_runner=None) -> int | None:
    """Live descendants of ``pid``, excluding itself.

    None means the sample was unavailable. 0 means the walk ran and found
    no *live* children. Zombie/defunct rows are not live work. Callers must
    not treat None as idle: a failed ``ps`` must stay unknown, never zero.
    """
    if ps_runner is None:
        rows = _native_process_rows()
        if rows is not None:
            if pid not in {child_pid for child_pid, _ppid, _state, _pgid in rows}:
                return None
            children: dict[int, list[int]] = {}
            for child_pid, ppid, state, _pgid in rows:
                if _is_zombie_or_defunct_state(state):
                    continue
                children.setdefault(ppid, []).append(child_pid)
            tree = _walk_process_tree(pid, children)
            return max(0, len(tree) - 1)
        runner = subprocess.run
    else:
        runner = ps_runner
    try:
        proc = runner(
            ["ps", "-axo", PS_LIVE_DESCENDANT_FORMAT],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if getattr(proc, "returncode", 0) not in (0, None):
            return None
        stdout = proc.stdout or ""
        if not stdout.strip():
            return None
        rows = _parse_descendant_ps_rows(stdout)
        if not rows:
            # Non-empty stdout that parsed to nothing is a failed sample, not
            # "no children". Filtering zombies must not turn garbage into 0.
            return None
        children: dict[int, list[int]] = {}
        for child_pid, ppid, state in rows:
            if _is_zombie_or_defunct_state(state):
                continue
            children.setdefault(ppid, []).append(child_pid)
        tree = _walk_process_tree(pid, children)
        return max(0, len(tree) - 1)
    except (OSError, subprocess.TimeoutExpired, TypeError, ValueError):
        return None


def _trace_from_lsof(
    pid: int,
    roots: tuple[Path, ...],
    *,
    lsof_runner=None,
    ps_runner=None,
) -> Path | None:
    pids = _worker_process_tree(pid, ps_runner=ps_runner)
    if lsof_runner is None and ps_runner is None:
        candidates = []
        for process_pid in pids:
            paths = _native_open_file_paths(process_pid)
            if paths is None:
                try:
                    proc = wedge_watch.run_lsof(
                        ["lsof", "-n", "-P", "-Fn", "-p", str(process_pid)],
                        capture_output=True, text=True,
                        timeout=TRACE_LSOF_TIMEOUT_SECS, check=False,
                    )
                    if proc.returncode not in (0, 1):
                        continue
                    paths = [Path(line[1:]) for line in (proc.stdout or "").splitlines()
                             if line.startswith("n")]
                except (OSError, subprocess.SubprocessError):
                    continue
            candidates.extend(path for path in paths
                              if _path_under_known_trace_root(path, roots) and path.is_file())
        return max(candidates, key=lambda path: (path.stat().st_mtime, str(path))) if candidates else None
    runner = lsof_runner or wedge_watch.run_lsof
    try:
        proc = runner(
            ["lsof", "-Fn", "-p", ",".join(str(value) for value in pids)],
            capture_output=True,
            text=True,
            timeout=TRACE_LSOF_TIMEOUT_SECS,
            check=False,
        )
        candidates = []
        for line in (proc.stdout or "").splitlines():
            if not line.startswith("n"):
                continue
            path = Path(line[1:])
            if _path_under_known_trace_root(path, roots) and path.is_file():
                candidates.append(path.resolve(strict=False))
        return max(candidates, key=lambda path: (path.stat().st_mtime, str(path))) if candidates else None
    except (OSError, subprocess.SubprocessError, RuntimeError, ValueError):
        return None


class TraceLiveness:
    """Resolve a deterministic worker trace once, then use stat-only polling."""

    def __init__(
        self,
        *,
        dispatch_id: str | None,
        worker_pid: int,
        effective_account: str | None = None,
        cached_path: str | None = None,
        engine: str | None = None,
        engine_session_id: str | None = None,
        worker_cwd: object = None,
        started_epoch: float | None = None,
        state_dir: Path | None = None,
        home: Path | None = None,
        started_mono: float | None = None,
        retry_secs: float = TRACE_RESOLUTION_RETRY_SECS,
        lsof_runner=None,
        ps_runner=None,
    ):
        self.dispatch_id = dispatch_id
        self.worker_pid = worker_pid
        self.effective_account = effective_account
        self.engine = engine
        self.worker_cwd = worker_cwd
        self.started_epoch = started_epoch
        self.home = (home or Path.home()).expanduser()
        self.state_dir = (state_dir or goalflight_ledger.state_dir()).resolve(strict=False)
        self.roots = _known_trace_roots(state_dir=self.state_dir, home=home)
        self.started_mono = active_monotonic() if started_mono is None else started_mono
        self.retry_secs = retry_secs
        self.lsof_runner = lsof_runner
        self.ps_runner = ps_runner
        self.path = None
        self._trace_mtime: float | None = None
        self._last_trace_change_mono: float | None = None
        self.engine_session_id = None
        self.session_roots = ()
        self._next_resolve_mono: float | None = None
        self._resolve_backoff_s = TRACE_RESOLUTION_INITIAL_BACKOFF_S
        self.set_engine_session_id(engine_session_id)
        if cached_path:
            candidate = Path(cached_path)
            if _path_under_known_trace_root(candidate, self.session_roots or self.roots) and (
                not self.engine_session_id or self.session_roots
            ):
                self.path = candidate.resolve(strict=False)

    def set_engine_session_id(self, session_id: str | None) -> None:
        # These engines have session-keyed layouts; other trace channels retain
        # their existing dispatch-home / process-descriptor resolution.
        if self.engine not in {"grok", "cursor", "moonshot", "muse"}:
            return
        if session_id == self.engine_session_id:
            return
        self.engine_session_id = session_id
        self.path = None
        self._trace_mtime = None
        self._last_trace_change_mono = None
        self.started_mono = active_monotonic()
        self.session_roots = ()
        self._next_resolve_mono = None
        self._resolve_backoff_s = TRACE_RESOLUTION_INITIAL_BACKOFF_S

    def _resolve(self, now_mono: float) -> None:
        if self.path is not None:
            return
        if self._next_resolve_mono is not None and now_mono < self._next_resolve_mono:
            return
        # Keep looking after the normal retry horizon. Once the exponential
        # schedule reaches its horizon, every attempt is already capped at the
        # bounded low-frequency interval; stopping here creates a hole when a
        # trace appears just before the next scheduled retry.
        if self.retry_secs > 0 and now_mono - self.started_mono >= self.retry_secs:
            self._resolve_backoff_s = TRACE_RESOLUTION_MAX_BACKOFF_S
        self._next_resolve_mono = now_mono + self._resolve_backoff_s
        self._resolve_backoff_s = min(
            TRACE_RESOLUTION_MAX_BACKOFF_S,
            self._resolve_backoff_s * 2.0,
        )
        if self.engine_session_id:
            self.session_roots = tuple(goalflight_engine_sessions.session_trace_dirs(
                self.engine, home=self.home, worker_cwd=self.worker_cwd,
                engine_session_id=self.engine_session_id,
            ))
            for root in self.session_roots:
                resolved_root = root.resolve(strict=False)
                self.path = _newest_trace_file(resolved_root, (resolved_root,))
                if self.path is not None:
                    return
            # A known session with no trace is unknown. Neither another session
            # in this seat nor an open foreign descriptor can supply evidence.
            return
        if self.dispatch_id and self.effective_account:
            dispatch_homes = (self.state_dir / "dispatch-homes").resolve(strict=False)
            dispatch_home = (dispatch_homes / self.dispatch_id).resolve(strict=False)
            if dispatch_home.parent == dispatch_homes:
                pinned_root = (dispatch_home / "sessions").resolve(strict=False)
                if pinned_root.parent == dispatch_home:
                    pinned_roots = self.roots + (pinned_root,)
                    self.path = _newest_trace_file(pinned_root, pinned_roots)
                    if self.path is not None:
                        self.roots = pinned_roots
                        return
        # Deterministic layout, same idea as the codex pin above. lsof can only
        # see a trace the TRACKED pid holds open, which fails for an engine that
        # appends-and-closes per turn, or whose real work runs in a process the
        # watcher is not tracking. The path is derivable from engine + cwd, so
        # derive it rather than hoping a file descriptor is visible.
        for layout_root in goalflight_engine_sessions.session_trace_dirs(
            self.engine, home=self.home, worker_cwd=self.worker_cwd
        ):
            resolved_root = layout_root.resolve(strict=False)
            candidate = _newest_trace_file(resolved_root, self.roots + (resolved_root,))
            if candidate is not None:
                self.roots = self.roots + (resolved_root,)
                self.path = candidate
                return
        self.path = _trace_from_lsof(
            self.worker_pid,
            self.roots,
            lsof_runner=self.lsof_runner,
            ps_runner=self.ps_runner,
        )

    def sample(self, *, now_epoch: float, now_mono: float, idle_threshold: float) -> dict:
        keying = {"trace_root_keyed_by": "session" if self.engine_session_id else "cwd"} if (
            self.engine in {"grok", "cursor", "moonshot", "muse"}
        ) else {}
        try:
            self._resolve(now_mono)
            if self.path is None:
                return keying
            mtime = self.path.stat().st_mtime
            if mtime != self._trace_mtime:
                if self._trace_mtime is None:
                    # Seed the sleep-excluding clock from the first observed
                    # trace age; later changes are measured in awake time.
                    initial_age = max(0.0, now_epoch - mtime)
                    if initial_age <= max(1.0, idle_threshold):
                        self._last_trace_change_mono = now_mono
                    else:
                        self._last_trace_change_mono = now_mono - initial_age
                elif mtime > self._trace_mtime:
                    self._last_trace_change_mono = now_mono
                else:
                    # A backwards timestamp is a stale/reset trace, not new
                    # activity. Preserve the ordinary stale-file verdict.
                    stale_age = max(0.0, now_epoch - mtime)
                    self._last_trace_change_mono = now_mono - stale_age
                self._trace_mtime = mtime
            trace_age_mono = (
                now_mono - self._last_trace_change_mono
                if self._last_trace_change_mono is not None
                else float("inf")
            )
            return {
                **keying,
                "trace_path": str(self.path),
                "trace_mtime": mtime,
                # Written during THIS dispatch, not merely recent. Worktree
                # seats are POOLED: a previous dispatch's trace sits in the same
                # directory, and while it is younger than the idle window it
                # would vouch for a worker that has done nothing -- a false
                # ALIVE, the exact inverse of the false death this channel
                # exists to prevent, and worse, because it never resolves.
                # Found by review of 0043a20; same bound the cursor session
                # harvester already applies.
                "trace_active": bool(
                    idle_threshold > 0
                    and (self.started_epoch is None or mtime >= self.started_epoch)
                    and 0 <= trace_age_mono < idle_threshold
                ),
            }
        except (OSError, RuntimeError, ValueError):
            return {**keying, "trace_path": str(self.path)} if self.path is not None else keying


def _trace_vetoes_idle(*, trace_active: bool) -> bool:
    # reports of my death are greatly exaggerated.
    return bool(trace_active)


def _trace_attention_state(
    *,
    trace_active: bool,
    runtime_secs: float,
    long_running_secs: float,
    review_secs: float,
) -> str | None:
    if not trace_active:
        return None
    if review_secs > 0 and runtime_secs >= review_secs:
        return "long_running_review"
    if long_running_secs > 0 and runtime_secs >= long_running_secs:
        return "long_running"
    return None


def post_trace_attention(
    dispatch_id: str | None,
    state: str | None,
    posted_states: set[str],
    *,
    post_func=None,
) -> None:
    if not dispatch_id or state not in {"long_running", "long_running_review"} or state in posted_states:
        return
    try:
        if post_func is None:
            import goalflight_messages as gm

            def post_func(**kwargs):
                return gm.post_message(messages_dir=gm.default_messages_dir(), **kwargs)

        post_func(
            dispatch_id=dispatch_id,
            msg_type="monitor",
            payload={
                "text": (
                    f"{state}: quiet console with an actively growing session trace; "
                    "worker remains live and requires controller attention."
                )
            },
            source={"node": "local", "adapter": "watcher", "transport": "trace-liveness"},
        )
        posted_states.add(state)
    except Exception:
        return


def _read_active_worker_wait(
    path: Path,
    dispatch_id: str,
    *,
    now_mono: float,
    worker_pid: int | None = None,
    worker_pgid: int | None = None,
) -> tuple[dict | None, dict | None, bool]:
    try:
        entries = goalflight_steer_mailbox.read_steer_entries(
            path,
            lock_timeout_secs=0.05,
            quarantine_errors=False,
        )
        tracked = goalflight_steer_mailbox.active_worker_wait(
            entries,
            dispatch_id=dispatch_id,
            now_mono=now_mono,
            worker_pid=worker_pid,
            worker_pgid=worker_pgid,
        )
        if tracked is not None or (worker_pid is None and worker_pgid is None):
            live_any = tracked
        else:
            live_any = goalflight_steer_mailbox.active_worker_wait(
                entries,
                dispatch_id=dispatch_id,
                now_mono=now_mono,
            )
        return tracked, live_any, True
    except (OSError, RuntimeError, ValueError):
        return None, None, False
    except Exception as exc:
        if goalflight_steer_mailbox.is_carrier_error(exc):
            return None, None, False
        raise


def _active_worker_wait(
    path: Path,
    dispatch_id: str,
    *,
    now_mono: float,
    worker_pid: int | None = None,
    worker_pgid: int | None = None,
) -> dict | None:
    wait_state, _live_any, _read_succeeded = _read_active_worker_wait(
        path,
        dispatch_id,
        now_mono=now_mono,
        worker_pid=worker_pid,
        worker_pgid=worker_pgid,
    )
    return wait_state


def _foreign_wait_owns_question_marker(
    marker: dict | None,
    live_any_wait: dict | None,
    tracked_wait: dict | None,
    dispatch_id: str,
) -> bool:
    """True when this USER-NEED/USER-CONFIRM belongs to a live waiter we do not track.

    Dispatch-id binding on the tail line is not process identity. A helper can
    write the tracked id into the mailbox and the tail; only the waiter's pid
    / process group bind that question to this worker. A ceremony-free
    attention line with no live wait arm is not foreign: it still blocks.
    """
    if tracked_wait is not None or live_any_wait is None:
        return False
    return _worker_wait_marker_matches(marker, live_any_wait, dispatch_id)


def _worker_wait_deadline_is_live(wait_state: dict | None, *, now_mono: float) -> bool:
    deadline_ns = wait_state.get("deadline_awake_mono_ns") if wait_state else None
    return (
        isinstance(deadline_ns, int)
        and not isinstance(deadline_ns, bool)
        and deadline_ns > 0
        and int(now_mono * 1_000_000_000) < deadline_ns
    )


def _cached_worker_wait_is_valid(
    wait_state: dict | None,
    *,
    now_mono: float,
    worker_pid: int,
    worker_pgid: int | None,
) -> bool:
    """Revalidate a cached arm while the mailbox is temporarily unreadable."""
    if not wait_state:
        return False
    if not _worker_wait_deadline_is_live(wait_state, now_mono=now_mono):
        return False
    waiter_pid = wait_state.get("waiter_pid")
    waiter_token = wait_state.get("waiter_start_token")
    waiter_pgid = wait_state.get("waiter_pgid")
    if (
        isinstance(waiter_pid, bool)
        or not isinstance(waiter_pid, int)
        or waiter_pid <= 0
        or not isinstance(waiter_token, str)
        or not waiter_token
        or goalflight_compat.process_identity_matches(waiter_pid, waiter_token) is not True
    ):
        return False
    if worker_pgid is not None:
        return bool(
            isinstance(waiter_pgid, int)
            and not isinstance(waiter_pgid, bool)
            and waiter_pgid == worker_pgid
            and process_group_id(waiter_pid) == worker_pgid
        )
    return waiter_pid == worker_pid


def _worker_wait_marker_matches(
    marker: dict | None,
    wait_state: dict,
    dispatch_id: str,
) -> bool:
    return bool(
        marker
        and marker.get("kind") == wait_state.get("question_kind")
        and marker.get("text") == wait_state.get("question_marker_text")
        and _terminal_marker_matches_dispatch(marker, dispatch_id)
    )


def _worker_wait_reply_output_matches(
    marker: dict | None,
    wait_state: dict,
) -> bool:
    if not marker or marker.get("kind") != "STEER-REPLY":
        return False
    try:
        payload = json.loads(str(marker.get("text") or ""))
    except (json.JSONDecodeError, TypeError, ValueError):
        return False
    expected_reply_seq = wait_state.get("reply_seq")
    reply_seq = payload.get("seq") if isinstance(payload, dict) else None
    return bool(
        isinstance(payload, dict)
        and wait_state.get("phase") == "reply_pending"
        and payload.get("kind") == goalflight_steer_mailbox.WORKER_WAIT_REPLY_KIND
        and payload.get("reply_to") == wait_state.get("wait_id")
        and isinstance(expected_reply_seq, int)
        and not isinstance(expected_reply_seq, bool)
        and expected_reply_seq > 0
        and isinstance(reply_seq, int)
        and not isinstance(reply_seq, bool)
        and reply_seq > 0
        and reply_seq == expected_reply_seq
    )


def post_worker_wait_attention(
    dispatch_id: str,
    wait_state: dict,
    marker: dict | None,
    posted: set[tuple[str, int, str]],
    *,
    post_func=None,
    published_marker: Path | None = None,
) -> None:
    """Bridge a non-terminal waiting question without claiming a listener lease."""
    if (
        not _worker_wait_marker_matches(marker, wait_state, dispatch_id)
    ):
        return
    wait_id = str(wait_state.get("wait_id") or "")
    try:
        line = int(marker.get("line") or 0)
    except (TypeError, ValueError, OverflowError):
        return
    key = (wait_id, line, str(marker["kind"]))
    if not wait_id or line <= 0 or key in posted:
        return
    if published_marker is not None and published_marker.exists():
        posted.add(key)
        return
    try:
        if post_func is None:
            import goalflight_messages as gm
            gm.post_worker_wait_question(
                dispatch_id=dispatch_id,
                wait_id=wait_id,
                question_kind=str(wait_state.get("question_kind") or marker["kind"]),
                question_text=str(wait_state.get("question_text") or ""),
                reply_command=goalflight_steer_mailbox.worker_wait_reply_command(
                    dispatch_id,
                    wait_id,
                    str(wait_state.get("question_kind") or marker["kind"]),
                ),
                event_id=goalflight_steer_mailbox.worker_wait_question_event_id(
                    dispatch_id,
                    wait_id,
                ),
            )
        else:
            marker_type = (
                "user_need" if marker["kind"] == "USER-NEED" else "user_confirm"
            )
            payload = {"text": str(marker.get("text") or "")}
            payload.update({"awaiting_reply": True, "wait_id": wait_id})
            post_func(
                dispatch_id=dispatch_id,
                msg_type=marker_type,
                payload=payload,
                source={
                    "node": "local",
                    "adapter": "watcher",
                    "transport": "steer-wait",
                },
                event_id=str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"goalflight:steer-wait:{dispatch_id}:{wait_id}:{line}:{marker['kind']}",
                    )
                ),
            )
        if published_marker is not None:
            goalflight_steer_mailbox.write_worker_question_published_marker(
                published_marker
            )
        posted.add(key)
    except Exception:
        # A stable event id makes the next poll an idempotent retry if the
        # carrier write succeeded before a later delivery step failed.
        return


def _promote_resumed_worker_reply_settlements(
    outbox_dir: Path,
    dispatch_id: str,
) -> None:
    """Make a resumed child's reply receipt visible to sibling resumes."""
    try:
        record = goalflight_ledger.read_record(dispatch_id)
    except (OSError, ValueError):
        return
    if (
        not isinstance(record, dict)
        or goalflight_ledger.record_is_unreadable(record)
        or record.get("dispatch_id") != dispatch_id
    ):
        return
    project_root_value = str(record.get("project_root") or "").strip()
    if not project_root_value:
        return
    project_root = str(Path(project_root_value).resolve(strict=False))
    ancestors: dict[str, dict] = {}
    visited = {dispatch_id}
    current = record
    while True:
        parent_id = str(current.get("parent_dispatch_id") or "").strip()
        if not parent_id or parent_id in visited:
            break
        visited.add(parent_id)
        parent = goalflight_ledger.read_record(parent_id)
        parent_project_root = (
            str(parent.get("project_root") or "").strip()
            if isinstance(parent, dict)
            else ""
        )
        if (
            not isinstance(parent, dict)
            or goalflight_ledger.record_is_unreadable(parent)
            or parent.get("dispatch_id") != parent_id
            or not parent_project_root
            or str(Path(parent_project_root).resolve(strict=False)) != project_root
        ):
            break
        ancestors[parent_id] = parent
        current = parent

    for settlement_path in _worker_question_outbox_paths(
        outbox_dir,
        suffix=".settled.json",
    ):
        wait_id = settlement_path.name[: -len(".settled.json")]
        try:
            raw = json.loads(settlement_path.read_text(encoding="utf-8"))
        except UnicodeDecodeError as exc:
            _LOGGER.warning(
                "ignoring unreadable resumed worker question settlement %s: %s",
                settlement_path,
                exc,
            )
            continue
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(raw, dict):
            continue
        parent_id = raw.get("dispatch_id")
        parent = ancestors.get(parent_id) if isinstance(parent_id, str) else None
        if (
            parent is None
            or raw.get("state") != "reply"
            or raw.get("wait_id") != wait_id
        ):
            continue
        parent_outbox = goalflight_dispatch_paths.worker_question_outbox_dir(
            parent_id,
            dispatch_dir=outbox_dir.parent,
        )
        try:
            request_value = json.loads(
                (parent_outbox / f"{wait_id}.json").read_text(encoding="utf-8")
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        request = goalflight_steer_mailbox.validate_worker_question_request(
            request_value,
            dispatch_id=parent_id,
        )
        if (
            request is None
            or request["wait_id"] != wait_id
            or request["attempt_id"] != raw.get("attempt_id")
        ):
            continue
        settlement = goalflight_steer_mailbox.read_worker_question_settlement(
            outbox_dir,
            request,
        )
        if settlement is None or settlement.get("state") != "reply":
            continue
        reply_seq = settlement.get("reply_seq")
        if (
            isinstance(reply_seq, bool)
            or not isinstance(reply_seq, int)
            or reply_seq <= 0
            or (wait_id, reply_seq)
            in goalflight_steer_mailbox.worker_question_reply_receipts(parent_outbox)
        ):
            continue
        parent_mailbox = goalflight_dispatch_paths.steer_file(parent_id)
        entries = goalflight_steer_mailbox.read_steer_entries(
            parent_mailbox,
            lock_timeout_secs=0.05,
            quarantine_errors=False,
        )
        recoverable = goalflight_steer_mailbox._recoverable_worker_wait_reply(
            entries,
            dispatch_id=parent_id,
            attempt_id=request["attempt_id"],
            consumed_reply_receipts=set(),
            resume_wait_id=wait_id,
            expected_question_kind=request["question_kind"] or None,
            question_text=request["question"],
        )
        if recoverable is None or recoverable[1].get("seq") != reply_seq:
            continue
        goalflight_steer_mailbox.write_worker_question_settlement(
            parent_outbox,
            dispatch_id=parent_id,
            attempt_id=request["attempt_id"],
            wait_id=wait_id,
            state="reply",
            deadline_at=request["deadline_at"],
            reply_seq=reply_seq,
        )


def consume_worker_question_outbox(
    outbox_dir: Path,
    mailbox: Path,
    dispatch_id: str,
    *,
    worker_pid: int,
    worker_start_token: str | None,
    worker_pgid: int | None,
    worker_tail_path: Path | None = None,
    active_attempt_id: str | None = None,
    markers: list[dict] | None = None,
    consumed_reply_receipts: set[tuple[str, int]] | None = None,
    last_mtime_ns: int | None = None,
    scan_state: dict[str, object] | None = None,
    publish_func=None,
) -> int | None:
    """Admit current-attempt requests and consume their durable settlements."""
    try:
        current_mtime_ns = outbox_dir.stat().st_mtime_ns
    except OSError:
        return last_mtime_ns
    wait_ids = tuple(
        wait_id
        for marker in markers or []
        if (wait_id := _worker_question_wait_id_from_marker(marker)) is not None
    )
    if (
        last_mtime_ns == current_mtime_ns
        and not wait_ids
        and not (scan_state or {}).get("more")
    ):
        return current_mtime_ns
    consumed_reply_receipts = consumed_reply_receipts or set()
    retry_pending = False
    try:
        _promote_resumed_worker_reply_settlements(outbox_dir, dispatch_id)
    except (OSError, RuntimeError, TimeoutError, ValueError):
        retry_pending = True
    mailbox_entries: list[dict] | None = None
    for request_path in _worker_question_outbox_paths(
        outbox_dir,
        suffix=".json",
        exclude_settled=True,
        wait_ids=wait_ids,
        scan_state=scan_state,
    ):
        marker_path = request_path.with_suffix(".published")
        rejected_marker_path = request_path.with_suffix(".rejected")
        if rejected_marker_path.exists():
            continue
        try:
            raw = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        request = goalflight_steer_mailbox.validate_worker_question_request(
            raw,
            dispatch_id=dispatch_id,
        )
        if request is None or request_path.name != f"{request['wait_id']}.json":
            continue
        if active_attempt_id is not None and request["attempt_id"] != active_attempt_id:
            continue
        question_kind = request.get("question_kind") or ""
        if not question_kind:
            wait_suffix = f"[wait-id:{request['wait_id']}]"
            matched_marker = next(
                (
                    marker
                    for marker in reversed(markers or [])
                    if marker.get("kind") in goalflight_terminal.WORKER_WAIT_QUESTION_KINDS
                    and wait_suffix in str(marker.get("text") or "")
                ),
                None,
            )
            question_kind = str((matched_marker or {}).get("kind") or "")
        if question_kind not in goalflight_terminal.WORKER_WAIT_QUESTION_KINDS:
            retry_pending = not marker_path.exists()
            continue
        settlement = goalflight_steer_mailbox.read_worker_question_settlement(
            outbox_dir,
            request,
        )
        absolute_deadline = datetime.fromisoformat(
            request["deadline_at"].replace("Z", "+00:00")
        )
        deadline_mono = active_monotonic() + (
            absolute_deadline - datetime.now(timezone.utc)
        ).total_seconds()
        try:
            with goalflight_steer_mailbox._worker_question_settlement_lock(
                outbox_dir,
                request["wait_id"],
            ):
                if rejected_marker_path.exists():
                    continue
                mailbox_entries = goalflight_steer_mailbox.read_steer_entries(
                    mailbox,
                    lock_timeout_secs=0.05,
                    quarantine_errors=False,
                )
                arm = next(
                    (
                        entry
                        for entry in reversed(mailbox_entries)
                        if entry.get("direction") == goalflight_steer_mailbox.TO_CONTROLLER
                        and entry.get("kind") == goalflight_steer_mailbox.WORKER_WAIT_STARTED_KIND
                        and entry.get("dispatch_id") == dispatch_id
                        and entry.get("question_id") == request["wait_id"]
                        and isinstance(entry.get("context"), dict)
                        and entry["context"].get("attempt_id") == request["attempt_id"]
                    ),
                    None,
                )
                if arm is None:
                    try:
                        arm = goalflight_steer_mailbox.append_worker_wait_started(
                            mailbox,
                            dispatch_id=dispatch_id,
                            timeout_secs=request["timeout_s"],
                            question_kind=question_kind,
                            question_text=request["question"],
                            wait_id=request["wait_id"],
                            attempt_id=request["attempt_id"],
                            # Keep publication and controller replies available for
                            # a request with a bad deadline, but do not bind its arm
                            # to this worker or grant it an idle exemption.
                            waiter_pid=(
                                worker_pid if request.get("_deadline_at_valid") else 0
                            ),
                            waiter_start_token=(
                                worker_start_token
                                if request.get("_deadline_at_valid")
                                else None
                            ),
                            waiter_pgid=(
                                worker_pgid if request.get("_deadline_at_valid") else None
                            ),
                            deadline_mono=deadline_mono,
                            deadline_at=request["deadline_at"],
                            lock_timeout_secs=0.05,
                            consumed_reply_receipts=consumed_reply_receipts,
                        )
                    except ValueError as exc:
                        # A live earlier arm is a permanent refusal for this wait
                        # id. Persist it so worker exit cannot pin the watcher in
                        # an endless publication retry.
                        reason = str(exc)
                        if reason.startswith("worker wait renewal refused:"):
                            prior = goalflight_steer_mailbox._latest_worker_wait_arm(
                                mailbox_entries,
                                dispatch_id,
                            )
                            prior_wait_id = str((prior or {}).get("question_id") or "")
                            prior_context = (prior or {}).get("context")
                            if (
                                prior_wait_id
                                and isinstance(prior_context, dict)
                                and goalflight_steer_mailbox._worker_wait_settlement(
                                    mailbox_entries,
                                    wait_id=prior_wait_id,
                                    after_seq=int((prior or {}).get("seq") or 0),
                                )
                                is None
                                and not goalflight_steer_mailbox._worker_wait_superseded(
                                    mailbox,
                                    dispatch_id=dispatch_id,
                                    wait_id=prior_wait_id,
                                    after_seq=int((prior or {}).get("seq") or 0),
                                    acked_seqs=set(),
                                    worker_tail_path=worker_tail_path,
                                )
                            ):
                                import goalflight_messages

                                goalflight_messages.post_worker_wait_blocked(
                                    dispatch_id=dispatch_id,
                                    wait_id=prior_wait_id,
                                    rejected_wait_id=request["wait_id"],
                                    reason=reason,
                                    reply_command=goalflight_steer_mailbox.worker_wait_reply_command(
                                        dispatch_id,
                                        prior_wait_id,
                                        str(prior_context.get("question_kind") or ""),
                                    ),
                                )
                        goalflight_steer_mailbox.write_worker_question_rejected_marker(
                            rejected_marker_path,
                            reason,
                        )
                        mailbox_entries = None
                        continue
                    mailbox_entries.append(arm)
            if not marker_path.exists():
                publish = publish_func or goalflight_steer_mailbox.publish_worker_wait_question
                publish(
                    {
                        "dispatch_id": dispatch_id,
                        "wait_id": request["wait_id"],
                        "question_kind": question_kind,
                        "question_text": request["question"],
                        "reply_command": goalflight_steer_mailbox.worker_wait_reply_command(
                            dispatch_id,
                            request["wait_id"],
                            question_kind,
                        ),
                        "question_marker_text": goalflight_steer_mailbox.worker_wait_question_marker_text(
                            dispatch_id,
                            request["question"],
                            request["wait_id"],
                            question_kind=question_kind,
                        ),
                        "arm": arm,
                    }
                )
                goalflight_steer_mailbox.write_worker_question_published_marker(marker_path)
            if settlement is not None:
                arm_seq = int(arm["seq"])
                if goalflight_steer_mailbox._worker_wait_settlement(
                    mailbox_entries,
                    wait_id=request["wait_id"],
                    after_seq=arm_seq,
                ) is None:
                    try:
                        goalflight_steer_mailbox.append_worker_wait_ended(
                            mailbox,
                            arm,
                            decision=settlement["state"],
                            reply_seq=(
                                settlement.get("reply_seq")
                                if settlement["state"] == "reply"
                                else None
                            ),
                            context={
                                "reason": "worker_outbox_settlement",
                                "worker_settled": settlement["state"] == "timeout",
                            },
                            lock_timeout_secs=0.05,
                        )
                    except goalflight_steer_mailbox.WorkerWaitReplyPending:
                        pass
                    except ValueError as exc:
                        if "already settled" not in str(exc):
                            raise
            mailbox_entries = None
        except (OSError, RuntimeError, TimeoutError, ValueError):
            retry_pending = True
            continue
        except Exception as exc:
            if not goalflight_steer_mailbox.is_carrier_error(exc):
                raise
            retry_pending = True
    # Keep the pre-scan stamp: a request or published marker created during
    # this pass must be visible to the next poll. Unpublished valid requests
    # also force a retry after transient lock/carrier failures.
    return None if retry_pending or (scan_state or {}).get("more") else current_mtime_ns


def _worker_question_outbox_paths(
    outbox_dir: Path,
    *,
    suffix: str,
    exclude_settled: bool = False,
    wait_ids: tuple[str, ...] = (),
    scan_state: dict[str, object] | None = None,
) -> tuple[Path, ...]:
    """Return direct request paths and one resumable directory slice."""
    paths = {
        Path(outbox_dir) / f"{wait_id}{suffix}"
        for wait_id in wait_ids
        if wait_id and not any(char in wait_id for char in "\r\n/\\")
    }
    if scan_state is None:
        try:
            with os.scandir(outbox_dir) as entries:
                for entry in itertools.islice(
                    entries,
                    _WORKER_QUESTION_OUTBOX_MAX_SCAN_ENTRIES,
                ):
                    if entry.name.endswith(suffix) and not (
                        exclude_settled and entry.name.endswith(".settled.json")
                    ):
                        paths.add(Path(entry.path))
        except OSError:
            pass
        return tuple(sorted(paths))

    directory_key = str(Path(outbox_dir))
    if scan_state.get("outbox_dir") != directory_key:
        prior = scan_state.get("iterator")
        if prior is not None:
            with contextlib.suppress(Exception):
                prior.close()
        scan_state.clear()
        scan_state["outbox_dir"] = directory_key
    try:
        current_mtime_ns = Path(outbox_dir).stat().st_mtime_ns
    except OSError:
        scan_state["more"] = False
        return tuple(sorted(paths))
    entries = scan_state.get("iterator")
    if entries is None:
        try:
            entries = os.scandir(outbox_dir)
        except OSError:
            scan_state["more"] = False
            return tuple(sorted(paths))
        scan_state["iterator"] = entries
        scan_state["scan_mtime_ns"] = current_mtime_ns
    scanned = 0
    exhausted = False
    while scanned < _WORKER_QUESTION_OUTBOX_MAX_SCAN_ENTRIES:
        try:
            entry = next(entries)
        except StopIteration:
            exhausted = True
            break
        except OSError:
            exhausted = True
            break
        scanned += 1
        if entry.name.endswith(suffix) and not (
            exclude_settled and entry.name.endswith(".settled.json")
        ):
            paths.add(Path(entry.path))
    if exhausted:
        with contextlib.suppress(Exception):
            entries.close()
        scan_state.pop("iterator", None)
        try:
            current_mtime_ns = Path(outbox_dir).stat().st_mtime_ns
        except OSError:
            pass
        scan_state["more"] = current_mtime_ns != scan_state.pop(
            "scan_mtime_ns", current_mtime_ns
        )
    else:
        scan_state["more"] = True
    return tuple(sorted(paths))


def _worker_question_wait_id_from_marker(marker: dict | None) -> str | None:
    if not marker or marker.get("kind") not in goalflight_terminal.WORKER_WAIT_QUESTION_KINDS:
        return None
    marker_text = str(marker.get("text") or "")
    _prefix, separator, suffix = marker_text.rpartition(" [wait-id:")
    if not separator or not suffix.endswith("]"):
        return None
    wait_id = suffix[:-1]
    if not wait_id or any(char in wait_id for char in "\r\n/\\"):
        return None
    return wait_id


def consume_worker_journal_outbox(
    outbox_dir: Path,
    dispatch_id: str,
    *,
    max_records: int = 16,
    budget_s: float = 0.2,
) -> int:
    """Project one bounded slice from this worker's journal delivery outbox."""
    import goalflight_messages

    return goalflight_messages.project_worker_journal_outbox(
        dispatch_id,
        outbox_dir=outbox_dir,
        messages_dir=goalflight_messages.default_messages_dir(),
        max_records=max_records,
        budget_s=budget_s,
    )


def _outbox_question_for_marker(
    outbox_dir: Path,
    dispatch_id: str,
    marker: dict | None,
    *,
    active_attempt_id: str | None = None,
) -> str | None:
    if not marker or marker.get("kind") not in goalflight_terminal.WORKER_WAIT_QUESTION_KINDS:
        return None
    wait_id = _worker_question_wait_id_from_marker(marker)
    request_paths = (
        (Path(outbox_dir) / f"{wait_id}.json",)
        if wait_id is not None
        else _worker_question_outbox_paths(
            outbox_dir,
            suffix=".json",
            exclude_settled=True,
        )
    )
    for request_path in request_paths:
        try:
            raw = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        request = goalflight_steer_mailbox.validate_worker_question_request(
            raw,
            dispatch_id=dispatch_id,
        )
        if request is None or request_path.name != f"{request['wait_id']}.json":
            continue
        if goalflight_steer_mailbox.worker_question_rejection_path(
            outbox_dir, request["wait_id"]
        ).exists():
            continue
        if active_attempt_id is not None and request["attempt_id"] != active_attempt_id:
            continue
        if request.get("question_kind") and request["question_kind"] != marker.get("kind"):
            continue
        expected_text = goalflight_steer_mailbox.worker_wait_question_marker_text(
            dispatch_id,
            request["question"],
            request["wait_id"],
            question_kind=str(request.get("question_kind") or marker.get("kind") or ""),
        )
        if marker.get("text") != expected_text:
            continue
        if goalflight_steer_mailbox.read_worker_question_settlement(
            outbox_dir,
            request,
        ) is None:
            return request["wait_id"]
    return None


def _trace_ledger_account(dispatch_id: str | None) -> str | None:
    if not dispatch_id:
        return None
    try:
        payload = json.loads(
            goalflight_ledger.record_path(dispatch_id, create=False).read_text(
                encoding="utf-8"
            )
        )
        account = payload.get("effective_account")
        return account if isinstance(account, str) and account else None
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None


def _trace_ledger_started_epoch(dispatch_id: str | None) -> float | None:
    if not dispatch_id:
        return None
    try:
        payload = json.loads(
            goalflight_ledger.record_path(dispatch_id, create=False).read_text(
                encoding="utf-8"
            )
        )
        started = goalflight_ledger.parse_utc(payload.get("started_at"))
        return started.timestamp() if started is not None else None
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None


def _cached_trace_path(status_path: Path) -> str | None:
    try:
        payload = json.loads(status_path.read_text(encoding="utf-8"))
        value = payload.get("trace_path")
        return value if isinstance(value, str) and value else None
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None


def _marker_state(marker: dict | None) -> str:
    if marker and marker.get("kind") in SUCCESS_TERMINAL_MARKERS:
        return "complete"
    return "blocked"


def _exit_code_for_state(state: str) -> int:
    if state == "complete":
        return 0
    if state == "worker_dead":
        return 1
    if goalflight_dispatch_states.is_limit_state(state):
        return 1
    if (
        goalflight_ledger.terminal_state_for(state) == "idle_timeout"
        or state == LIVENESS_INDETERMINATE_STATE
    ):
        return 2
    if state in {"orphaned", "controller_dead"}:
        return 3
    if state == "blocked" or state.startswith("blocked"):
        return 4
    return 1


def _split_task_ids(value: str | None) -> list[str]:
    out: list[str] = []
    for part in (value or "").split(","):
        task_id = part.strip()
        if task_id and task_id not in out:
            out.append(task_id)
    return out


# Dispatch terminals that mean "look again", not success and not failure.
# Mapped into the task-store breadcrumb so a controller does not re-dispatch
# completed work from a flattened worker-failed status.
_INCONCLUSIVE_TASK_TERMINALS = frozenset(
    {
        "inconclusive_timeout",
        "inconclusive_no_final",
        "liveness_indeterminate",
        "idle_timeout",
    }
)


def _task_state_for_terminal(dispatch_state: object) -> str:
    if dispatch_state == "complete":
        return "worker-finished"
    if dispatch_state in _INCONCLUSIVE_TASK_TERMINALS:
        return "worker-inconclusive"
    return "worker-failed"


def _cleanup_codex_dispatch_home(
    dispatch_id: str,
    agent: object,
    *,
    detached: bool,
    home_resolved: bool,
    codex_session_id: str | None = None,
) -> None:
    """Best-effort watcher ownership for terminal detached-bash cleanup."""
    if (
        not detached
        or not home_resolved
        or codex_session_id is not None
        or goalflight_ledger.infer_engine(agent) != "codex"
    ):
        return
    try:
        import goalflight_dispatch

        goalflight_dispatch.cleanup_codex_dispatch_home(dispatch_id)
    except BaseException as exc:
        print(
            "goalflight_watch: per-dispatch home cleanup warning: "
            f"{type(exc).__name__}",
            file=sys.stderr,
        )


CHECKPOINT_WALL_TIMEOUT_S = 30.0


def _checkpoint_native_process_rows() -> list[tuple[int, int, str | None]] | None:
    """Read a complete process census before checking for database holders."""
    if sys.platform == "darwin":
        snapshot = goalflight_compat.darwin_process_snapshot(require_complete=True)
        if snapshot is None:
            return None
        return [
            (row["pid"], row["ppid"], "Z" if row["status"] == 5 else "R")
            for row in snapshot
        ]
    # Only Darwin has a strict census here; skip checkpoints on other platforms.
    return None


def _checkpoint_codex_dispatch_home_wals(
    home_value: object,
    *,
    dispatch_home_resolved: bool,
    agent: object,
    dispatch_state: object,
    worker_still_alive: object,
) -> None:
    """Best-effort truncate WALs for a finalized, unoccupied Codex home."""
    if (
        not dispatch_home_resolved
        or goalflight_ledger.infer_engine(agent) != "codex"
        or not goalflight_dispatch_states.is_terminal_state(str(dispatch_state))
        or worker_still_alive is not False
    ):
        return
    try:
        home = Path(str(home_value)).expanduser().resolve(strict=False)
        homes_root = (
            Path(os.environ.get("GOALFLIGHT_CODEX_STATE_DIR", "~/.goal-flight"))
            .expanduser()
            .resolve(strict=False)
            / "dispatch-homes"
        ).resolve(strict=False)
        if home.parent != homes_root or not home.is_dir():
            return
        databases = [
            database
            for database in home.glob("*.sqlite")
            if Path(f"{database}-wal").is_file()
        ]
        if not databases:
            return

        process_rows = _checkpoint_native_process_rows()
        if process_rows is None:
            return
        database_paths = {
            candidate.resolve(strict=False)
            for database in databases
            for candidate in (database, Path(f"{database}-wal"))
        }
        for pid, _ppid, _state in process_rows:
            argv = goalflight_compat.process_argv(pid)
            if argv == []:
                continue
            invokes_codex = argv is None
            if argv:
                executable = Path(argv[0]).name.lower()
                invokes_codex = executable.startswith("codex")
                if (
                    executable in {"node", "nodejs", "bun", "deno"}
                    and len(argv) > 1
                ):
                    target = argv[1].lower()
                    invokes_codex = (
                        "codex" in Path(target).name.lower()
                        or "@openai/codex" in target
                    )
            if not invokes_codex:
                continue
            open_paths = _native_open_file_paths(pid)
            if open_paths is None:
                return
            if any(path.resolve(strict=False) in database_paths for path in open_paths):
                return

        for database in databases:
            try:
                connection = sqlite3.connect(
                    f"{database.as_uri()}?mode=rw", uri=True, timeout=0.1
                )
                try:
                    connection.execute("PRAGMA busy_timeout = 100")
                    result = connection.execute(
                        "PRAGMA wal_checkpoint(TRUNCATE)"
                    ).fetchone()
                    if result is not None and result[0]:
                        continue
                finally:
                    connection.close()
            except Exception:
                continue
    except Exception:
        return


def _schedule_codex_dispatch_home_wal_checkpoint(
    home_value: object,
    *,
    dispatch_home_resolved: bool,
    agent: object,
    dispatch_state: object,
    worker_still_alive: object,
) -> None:
    """Start a detached checkpoint worker; the watcher never waits for it."""
    if (
        not dispatch_home_resolved
        or goalflight_ledger.infer_engine(agent) != "codex"
        or not goalflight_dispatch_states.is_terminal_state(str(dispatch_state))
        or worker_still_alive is not False
    ):
        return
    try:
        worker_code = "\n".join(
            (
                "import os, signal, sys, threading",
                f"timer = threading.Timer({CHECKPOINT_WALL_TIMEOUT_S!r}, lambda: os.kill(os.getpid(), getattr(signal, 'SIGKILL', signal.SIGTERM)))",
                "timer.daemon = True",
                "timer.start()",
                "try:",
                "    import goalflight_watch",
                "    goalflight_watch._checkpoint_codex_dispatch_home_wals(",
                "        sys.argv[1], dispatch_home_resolved=True, agent='codex',",
                "        dispatch_state='complete', worker_still_alive=False",
                "    )",
                "finally:",
                "    timer.cancel()",
            )
        )
        environment = os.environ.copy()
        environment["PYTHONPATH"] = os.pathsep.join(
            item
            for item in (str(SCRIPT_DIR), environment.get("PYTHONPATH", ""))
            if item
        )
        subprocess.Popen(
            [sys.executable, "-c", worker_code, str(home_value)],
            cwd=str(SCRIPT_DIR),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            start_new_session=True,
        )
    except Exception:
        return


def _maybe_note_grok_quota(dispatch_id: object, state: object) -> None:
    """Best-effort: a grok 402 should flip the seat cache now, not after the TTL."""
    if state != "quota_exhausted":
        return
    try:
        import grok_seats

        path = goalflight_ledger.record_path(str(dispatch_id), create=False)
        record = json.loads(path.read_text(encoding="utf-8"))
        grok_seats.note_exhausted_if_proven(
            record, state=str(state) if state is not None else None
        )
    except Exception as exc:
        print(
            "goalflight_watch: Grok quota note failed for "
            f"{dispatch_id}: {type(exc).__name__}",
            file=sys.stderr,
        )
        return


def _release_terminal_canonical_occupancy_registration(
    dispatch_id: str,
    *,
    worker_still_alive: object,
    dispatch_record: dict | None,
) -> None:
    """Drop a dead in-place dispatch's canonical lock through pool proofs."""
    def note(action: str, reason: str) -> None:
        print(
            f"goalflight_watch: canonical occupancy release {action} "
            f"for {dispatch_id}: {reason}",
            file=sys.stderr,
            flush=True,
        )

    if worker_still_alive is not False:
        note("skipped", "worker stop is not proven")
        return
    try:
        record = goalflight_ledger.read_record(dispatch_id)
    except Exception as exc:
        note("failed", f"ledger read {type(exc).__name__}: {exc}")
        return
    if isinstance(record, dict) and not goalflight_ledger.record_is_unreadable(record):
        import goalflight_worktree_pool

        if not goalflight_worktree_pool._canonical_lock_dispatch_is_terminal(record):
            note(
                "skipped",
                f"ledger state {record.get('state')!r} does not prove terminal worker exit",
            )
            return
    else:
        import goalflight_worktree_pool

    evidence = record if isinstance(record, dict) else dispatch_record
    if not isinstance(evidence, dict):
        note("skipped", "no readable ledger or dispatch record")
        return
    root_raw = str(evidence.get("project_root") or "").strip()
    cwd_raw = str(evidence.get("worker_cwd") or evidence.get("worktree_path") or "").strip()
    if not root_raw or not cwd_raw:
        # Refused prelaunch records can lack checkout identity. There is no
        # canonical registration to release, and logging the dispatch id here
        # leaks the refused command's nonce into otherwise exact CLI output.
        return
    try:
        root = Path(root_raw).expanduser().resolve(strict=False)
        worker_cwd = Path(cwd_raw).expanduser().resolve(strict=False)
        common = goalflight_worktree_pool._git_common_dir(root)
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(root)
    except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
        note("failed", f"canonical path resolution {type(exc).__name__}: {exc}")
        return
    if worker_cwd != root or lock_path.parent != common:
        note("skipped", "dispatch did not occupy its canonical project checkout")
        return
    # This path proves the recorded holder is gone, the record is final (or
    # the missing-record exception is proven), and the flock is free.
    try:
        goalflight_worktree_pool.drop_one_stale_worktree_item(root, str(lock_path))
    except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
        note("failed", f"stale lock drop {type(exc).__name__}: {exc}")
    except Exception as exc:
        note("failed", f"stale lock drop {type(exc).__name__}: {exc}")
        raise
    else:
        note("released", str(lock_path))


def _finish_existing_ledger(
    dispatch_id: str,
    state: object,
    reason: object,
    *,
    worker_still_alive: object = None,
    agent: object = "unknown",
    detached: bool = False,
    codex_dispatch_home_resolved: bool = False,
    codex_dispatch_home: str | None = None,
    codex_session_id: str | None = None,
    terminal_marker: dict | None = None,
    attention_marker: dict | None = None,
    worker_identity_reason: object = None,
    headline: str | None = None,
    unharvested_work: bool = False,
    dispatch_record: dict | None = None,
) -> dict | None:
    if not dispatch_id or not state:
        return None
    if state in {WORKER_STALLED_CANDIDATE_STATE, "worker_wedged"}:
        # Live salvage candidate: the process is still here. Committing
        # terminal authority would trip worker_dead-shaped cleanup.
        return None
    timeout_record = dispatch_record
    if not isinstance(timeout_record, dict) or not timeout_record.get("worker_pid"):
        timeout_record = goalflight_ledger.read_record(dispatch_id) or {}
    if goalflight_ledger.live_timeout_outcome(
        timeout_record,
        state=state,
        reason=reason,
        worker_still_alive=(
            worker_still_alive if isinstance(worker_still_alive, bool) else None
        ),
    ):
        # Preserve every live timeout variant as nonterminal so the caller can
        # retry after the exact worker exits.
        return None
    if (
        state == "watcher_stopped"
        and worker_still_alive is True
        and str(agent or "").strip().casefold() != "muse"
    ):
        return None
    emitter_reason: object = reason
    headline_text = headline.strip() if isinstance(headline, str) else ""
    if (
        isinstance(terminal_marker, dict)
        and terminal_marker.get("kind") in WORKER_MAIL_MARKER_KINDS
    ):
        marker_text = _strip_marker_decoration(
            str(terminal_marker.get("text") or "")
        ).strip()
        emitter_reason = {
            "reason": reason,
            "marker_kind": terminal_marker.get("kind"),
            "text": marker_text,
        }
        if not headline_text:
            headline_text = marker_text
    elif (
        not headline_text
        and isinstance(terminal_marker, dict)
        and terminal_marker.get("kind") in HEADLINE_MAIL_MARKER_KINDS
    ):
        headline_text = _strip_marker_decoration(
            str(terminal_marker.get("text") or "")
        ).strip()
    headline_text = headline_text or None
    terminal_committed = False
    try:
        path = goalflight_ledger.record_path(dispatch_id, create=False)
        if not path.exists():
            dispatch_project_root = (
                str(dispatch_record.get("project_root") or "").strip()
                if isinstance(dispatch_record, dict)
                and dispatch_record.get("dispatch_id") == dispatch_id
                else ""
            )
            project_root = dispatch_project_root or str(Path.cwd())
            controller_attribution: dict[str, str] = {}
            dispatch_owner_label: str | None = None
            if (
                isinstance(dispatch_record, dict)
                and dispatch_record.get("dispatch_id") == dispatch_id
            ):
                try:
                    owner_label = goalflight_journal.validate_controller_label(
                        dispatch_record.get("controller_label"),
                        field="controller_label",
                    )
                    dispatch_owner_label = owner_label or None
                    owner_session = dispatch_record.get("controller_session_id")
                    if owner_session is not None:
                        if not isinstance(owner_session, str):
                            raise ValueError("controller_session_id must be a string")
                        owner_session = owner_session.strip()
                        if owner_session:
                            owner_session = goalflight_journal.Journal._identity_token(
                                owner_session, label="controller_session_id"
                            )
                    if owner_label:
                        controller_attribution["controller_label"] = owner_label
                        if owner_session:
                            controller_attribution["controller_session_id"] = owner_session
                except ValueError:
                    controller_attribution = {}
            try:
                attempt_rows = goalflight_journal.Journal.open_reader(
                    project_root
                ).read_all(
                    "SELECT dispatch_id FROM dispatch_attempts "
                    "WHERE dispatch_id = ?",
                    (dispatch_id,),
                )
            except goalflight_journal.JournalDisappeared:
                attempt_rows = []
            except (
                OSError,
                ValueError,
                goalflight_journal.JournalBusy,
                goalflight_journal.JournalIOError,
            ) as exc:
                return {
                    "type": "TerminalCommitRefused",
                    "message": (
                        "cannot verify terminal attempt ownership: "
                        f"{type(exc).__name__}: {exc}"
                    ),
                }
            if not attempt_rows and not controller_attribution:
                attention = goalflight_ledger._record_terminal_owner_gap(
                    project_root,
                    dispatch_id=dispatch_id,
                    state=state,
                    reason=emitter_reason,
                    source="watcher",
                    owner_controller_label=dispatch_owner_label,
                )
                attention_id = (
                    str(attention.value["item_id"])
                    if attention.committed and attention.value
                    else None
                )
                return {
                    "type": "TerminalCommitRefused",
                    "message": (
                        "refusing to mint a terminal attempt without a controller owner"
                        + (f"; attention item {attention_id}" if attention_id else "")
                    ),
                }
            committed = goalflight_ledger.commit_terminal_authority(
                {
                    "dispatch_id": dispatch_id,
                    "project_root": project_root,
                    "agent": str(agent or "unknown"),
                    "stdout_path": (
                        dispatch_record.get("stdout_path")
                        or dispatch_record.get("tail_path")
                        if isinstance(dispatch_record, dict)
                        and dispatch_record.get("dispatch_id") == dispatch_id
                        else None
                    ),
                    **({"unharvested_work": True} if unharvested_work else {}),
                    **controller_attribution,
                },
                state=str(state),
                reason=emitter_reason,
                worker_still_alive=(
                    worker_still_alive if isinstance(worker_still_alive, bool) else None
                ),
                headline=headline_text,
            )
            if committed.committed:
                terminal_committed = True
                _release_terminal_canonical_occupancy_registration(
                    dispatch_id,
                    worker_still_alive=worker_still_alive,
                    dispatch_record=dispatch_record,
                )
                return None
            return {
                "type": "TerminalCommitRefused",
                "message": (
                    f"journal terminal emitter returned {committed.disposition.value}: "
                    f"{committed.reason}"
                ),
            }
        max_attempts = 3
        backoff_s = 0.05
        last_error: dict | None = None
        for attempt in range(max_attempts):
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    code = goalflight_ledger.cmd_finish(
                        argparse.Namespace(
                            dispatch_id=dispatch_id,
                            state=str(state),
                            reason=emitter_reason,
                            terminal_state=None,
                            elapsed_s=None,
                            worker_still_alive=worker_still_alive,
                            headline=headline_text,
                            unharvested_work=unharvested_work,
                        )
                    )
                if code == 0:
                    terminal_committed = True
                    _maybe_note_grok_quota(dispatch_id, state)
                    _release_terminal_canonical_occupancy_registration(
                        dispatch_id,
                        worker_still_alive=worker_still_alive,
                        dispatch_record=dispatch_record,
                    )
                    return None
                last_error = {
                    "type": "TerminalCommitRefused",
                    "message": f"journal terminal emitter exited {code}",
                }
                if attempt + 1 < max_attempts:
                    time.sleep(backoff_s * (attempt + 1))
            except Exception as exc:
                # Exit publication remains nonfatal here: losing this attempt
                # gives up only immediate journal completion. The returned
                # error is embedded in final watcher status for reconciliation.
                last_error = {"type": type(exc).__name__, "message": str(exc)}
                if attempt + 1 < max_attempts:
                    time.sleep(backoff_s * (attempt + 1))
        return last_error
    finally:
        if terminal_committed:
            _schedule_codex_dispatch_home_wal_checkpoint(
                codex_dispatch_home,
                dispatch_home_resolved=codex_dispatch_home_resolved,
                agent=agent,
                dispatch_state=state,
                worker_still_alive=worker_still_alive,
            )
        _cleanup_codex_dispatch_home(
            dispatch_id,
            agent,
            detached=detached,
            home_resolved=(
                codex_dispatch_home_resolved
                and worker_still_alive is not True
            ),
            codex_session_id=codex_session_id,
        )
        goalflight_cursor.cleanup_dispatch_data(dispatch_id)


_STATUS_POLL_OBSERVATION_FIELDS = frozenset(
    {
        # These fields describe the last observation, not a liveness lease.
        # The watcher PID/process identity is the liveness authority.
        "updated_at",
        "seconds_since_event",
        "pgroup_cpu_pct",
        "idle_tree_age_s",
        # Wedge sampling carries rolling counters and formatted ages. Its
        # verdict/evidence is published separately when the candidate state
        # changes; persisting the rolling sample would recreate per-poll churn.
        "wedge_watch",
        "wedge_status_line",
        "wedge_evidence",
    }
)


def _status_payload_changed(previous: dict | None, payload: dict) -> bool:
    """Whether a status write changes consumer-visible dispatch state."""
    if previous is None:
        return True
    before = {
        key: value
        for key, value in previous.items()
        if key not in _STATUS_POLL_OBSERVATION_FIELDS
    }
    after = {
        key: value
        for key, value in payload.items()
        if key not in _STATUS_POLL_OBSERVATION_FIELDS
    }
    return before != after


def _status_snapshot(payload: dict) -> dict:
    """The fields persisted to a dispatch's status record.

    READ THIS BEFORE DRAWING A CONCLUSION FROM A STORED LIVENESS FIELD.
    ``worker_alive``, ``controller_alive`` and ``liveness_state`` are
    OBSERVATIONS AT LAST WRITE, not present-tense claims. A record whose
    worker exited without a final write keeps whatever the last write said,
    so a stale ``worker_alive: true`` is expected and is not a defect in the
    record.

    None of them is authority on the launch path:

    * ``_abandoned_process_evidence`` (goalflight_dispatch.py) re-probes the
      recorded pid against its recorded identity and, in its own words,
      "Confirmed-dead overrides that stale flag". The stored flag is consulted
      only when no pid could be measured at all.
    * ``partial_task_supersession`` -- the refusal most often seen when a
      re-dispatch is declined -- comes from ``_linked_task_truth_detail``
      returning ``some_advanced``. That is a TASK-STORE condition and reads no
      liveness field whatsoever.

    So clearing stale flags unblocks nothing, and a reaper built to unblock
    re-dispatch would be repairing a mechanism that does not exist. Measured
    2026-09-08 by the sample-tool-v2 fleet: 84 of 2237 live records asserted
    a dead worker alive, naming 54 rows, and none of them blocked anything.

    Liveness must be MEASURED, never read from here. When measuring, compare
    process identity on ``lstart`` and ``start_token`` as well as ``comm`` --
    ``compare_process_identities`` (goalflight_ledger.py) does, and returns
    ``pid_reused_lstart`` / ``pid_reused_start_token`` by name. In that same
    census, all twelve records whose pid still answered ``ps`` were pid-REUSED,
    and a comm-only check still passed one of them.
    """
    keys = (
        "schema",
        "dispatch_id",
        "agent",
        "shape",
        "model",
        "reasoning_effort",
        "effective_account",
        "codex_session_id",
        "engine_session_id",
        "codex_home",
        "codex_home_owner_dispatch_id",
        "lock_holder",
        "parent_dispatch_id",
        "prelaunch_failure",
        "worker_cwd",
        "worktree_path",
        "worktree_seat",
        "worktree_branch",
        "worktree_head",
        "worktree_keep_ref",
        "worktree_quarantine_ref",
        "state",
        "reason",
        "worker_pid",
        "controller_alive",
        "pgid",
        "worker_alive",
        "worker_identity_reason",
        "pgroup_cpu_pct",
        "seconds_since_event",
        "liveness_state",
        "tail_path",
        "status_path",
        "trace_path",
        "trace_root_keyed_by",
        "trace_mtime",
        "trace_active",
        "terminal_marker",
        "last_marker",
        "updated_at",
    )
    return {key: payload.get(key) for key in keys if payload.get(key) not in (None, "", [], {})}


def _controller_dead_is_terminal(*, detached: bool) -> bool:
    if detached:
        return False
    return True


def _strip_marker_decoration(text: str) -> str:
    value = text.strip()
    while value.startswith("*") or value.startswith("`"):
        value = value[1:].lstrip()
    while value.endswith("*") or value.endswith("`"):
        value = value[:-1].rstrip()
    return value


def _completion_signoff_marker(stripped: str, line_no: int) -> dict | None:
    match = COMPLETION_SIGNOFF_RE.match(_strip_marker_decoration(stripped))
    if not match:
        return None
    return {"line": line_no, "kind": "COMPLETE", "text": ""}


def _is_diff_context_line(raw_line: str) -> bool:
    if raw_line.startswith((" ", "\t", "+")):
        return True
    return raw_line.startswith("-") and not raw_line.startswith("- ")


def _strip_terminal_marker_prefix(stripped: str) -> str:
    if stripped.startswith(("+", "-")):
        # Strip exactly one diff marker and at most its one separator space.
        # Keeping any further indentation makes the anchored marker regex fail.
        remainder = stripped[1:]
        return remainder[1:] if remainder.startswith(" ") else remainder
    return stripped


def _strip_kimi_terminal_marker_prefix(stripped: str) -> str:
    """Strip Kimi text renderer's first-line bullet; whitespace is stripped by callers."""
    if stripped.startswith("• "):
        return stripped[2:].lstrip()
    return stripped


def _fence_state_unbalanced(lines: list[str], ignored_lines: set[int]) -> bool:
    fence = goalflight_terminal.MarkdownFenceTracker()
    for idx, line in enumerate(lines):
        if idx in ignored_lines:
            continue
        fence.consume_boundary(line)
    return fence.in_fence


def _marker_survives_unbalanced_fence(marker: dict | None) -> bool:
    """Recover genuine success sign-offs without promoting fenced escalations."""
    return bool(marker and marker.get("kind") in SUCCESS_TERMINAL_MARKERS)


# Identity-payload terminator set shared by own-id binding and foreign-id
# detection. Must stay in lockstep with the suffix check in
# ``_payload_binds_to_dispatch``.
_IDENTITY_PAYLOAD_SEPARATORS = ":;|\N{EM DASH}\N{EN DASH}"
# Journal identity tokens are ``[A-Za-z0-9][A-Za-z0-9._:@+-]{0,254}``. Auto
# dispatch ids are ``{agent}-{pid}-{timestamp}``; instructed ids are kebab-case.
# Hyphen is the extra constraint that keeps ordinary English out.
_DISPATCH_ID_SHAPE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:@+-]{0,254}\Z")


def _payload_binds_to_dispatch(
    marker: dict,
    expected: str,
    *,
    require_terminated: bool = False,
) -> bool:
    """True when the payload is this dispatch's id, optionally plus a summary."""
    embedded = str(marker.get("dispatch_id") or "").strip()
    if embedded:
        return embedded == expected
    text = _strip_marker_decoration(str(marker.get("text") or "")).strip()
    if text == expected:
        # A bounded oversized-line prefix that ends exactly at the expected id
        # has not proved the binding: the discarded byte may continue the id.
        return not require_terminated
    if not text.startswith(expected):
        return False
    suffix = text[len(expected) :]
    return bool(suffix and (suffix[0].isspace() or suffix[0] in _IDENTITY_PAYLOAD_SEPARATORS))


def _payload_leading_token(text: str) -> tuple[str, str]:
    """Split an identity-style payload into ``(leading_token, remainder)``.

    Remainder includes the terminator. Same terminator set as
    ``_payload_binds_to_dispatch`` so own-signal and foreign-signal agree
    on where the id ends.
    """
    for index, char in enumerate(text):
        if char.isspace() or char in _IDENTITY_PAYLOAD_SEPARATORS:
            return text[:index], text[index:]
    return text, ""


def _token_looks_like_dispatch_id(token: str) -> bool:
    return "-" in token and bool(_DISPATCH_ID_SHAPE_RE.fullmatch(token))


def _token_is_known_dispatch_id(token: str) -> bool:
    """True when *token* names a dispatch id with a run-ledger record.

    This turns "names a foreign dispatch" into a lookup, not a guess: a
    token with no ledger record (``read-only``, ``utf-8``,
    ``t999-never-ran``) is prose and the marker BINDS. The asymmetry is
    deliberate — the rule fails toward binding. A lost escalation parks a
    worker until timeout; an extra wake costs one status read. Any ledger
    failure (state dir unresolvable, record raced away mid-stat) therefore
    returns False; an unreadable ledger must never classify every
    hyphenated token as foreign. Do not "balance" this into a symmetric
    check: the expensive direction is the dropped escalation.
    """
    try:
        return goalflight_ledger.record_path(token, create=False).is_file()
    except (OSError, RuntimeError):
        return False


def _attention_payload_names_foreign_dispatch(text: str, expected: str) -> bool:
    """True when an attention payload names a different KNOWN dispatch.

    Production workers are instructed to emit
    ``<KIND>: <dispatch-id> — <summary>`` (the identity contract injected by
    ``_materialize_steer_prompt`` and documented in
    ``protocols/worker-markers.md``). After parse, that is the marker
    ``text``: a leading token, optionally followed by an em/en dash summary.

    Distinguishing "names a different dispatch" from "prose that starts with
    a word" cannot be a charset check alone. ``BLOCKED: foreign package
    unavailable`` and ``BLOCKED: cannot write sandbox path`` start with
    tokens that match the journal identity charset. This helper therefore
    fails toward binding (returns False, meaning "not foreign") unless ALL
    of:

    1. The leading token looks like a dispatch id — journal identity charset
       AND at least one hyphen. Unhyphenated tokens are treated as prose even
       though an operator could pass ``--dispatch-id stuck``.
    2. The remainder, after optional horizontal whitespace, begins with an
       em or en dash — the identity-contract summary separator. Space-then-
       prose is not enough: ``BLOCKED: pre-commit hook failed`` must still
       bind. Id-only payloads (``BLOCKED: file-not-found`` vs
       ``BLOCKED: other-live-id``) are syntactically identical, so they also
       fail toward binding rather than drop a hyphenated one-word escalation.
    3. The token names a KNOWN dispatch id — ``_token_is_known_dispatch_id``
       finds its ledger record. A hyphenated technical term abutting the
       dash (``BLOCKED: read-only — cannot write``) has no record, is
       prose, and BINDS. Stopping at (2) dropped exactly those escalations.

    A lost escalation parks a worker until timeout; an extra wake costs one
    status read. Prefer the extra wake.
    """
    token, remainder = _payload_leading_token(text)
    if not token or token == expected or not _token_looks_like_dispatch_id(token):
        return False
    stripped = remainder.lstrip(" \t")
    if stripped[:1] not in {"\N{EM DASH}", "\N{EN DASH}"}:
        return False
    return _token_is_known_dispatch_id(token)


def _terminal_marker_matches_dispatch(
    marker: dict | None,
    expected_dispatch_id: str | None,
    *,
    require_terminated: bool = False,
) -> bool:
    """Bind scraped terminal evidence to the dispatch that owns the tail.

    Success markers (COMPLETE/READY/RESULT) must carry this dispatch's id.
    Attention markers (BLOCKED, USER-NEED, USER-CONFIRM, FAILED) bind when
    they carry no dispatch id (ceremony-free escalation) or this dispatch's
    id. They do not bind when they name a different dispatch. See
    ``_attention_payload_names_foreign_dispatch`` for how "names a different
    dispatch" is distinguished from prose. Empty sign-offs remain usable
    only when the caller has no expected id.
    """
    expected = str(expected_dispatch_id or "").strip()
    if not expected:
        return marker is not None
    if not isinstance(marker, dict):
        return False
    if _payload_binds_to_dispatch(
        marker, expected, require_terminated=require_terminated
    ):
        return True
    embedded_dispatch_id = str(marker.get("dispatch_id") or "").strip()
    marker_dispatch_id = embedded_dispatch_id
    marker_suffix = ""
    if not marker_dispatch_id:
        marker_dispatch_id, marker_suffix = _payload_leading_token(
            _strip_marker_decoration(str(marker.get("text") or "")).strip()
        )
    lineage_id_terminated = bool(
        marker_suffix
        and (
            marker_suffix[0].isspace()
            or marker_suffix[0] in _IDENTITY_PAYLOAD_SEPARATORS
        )
    )
    lineage_termination_ok = (
        not require_terminated or bool(embedded_dispatch_id) or lineage_id_terminated
    )
    if (
        marker_dispatch_id
        and lineage_termination_ok
        and _dispatches_share_resume_lineage(marker_dispatch_id, expected)
    ):
        return True
    if marker.get("kind") not in goalflight_terminal.ATTENTION_MARKERS:
        return False
    embedded = str(marker.get("dispatch_id") or "").strip()
    if embedded:
        # Own embedded id already returned True above. A populated foreign
        # field is an explicit other-dispatch name, not missing ceremony.
        return False
    text = _strip_marker_decoration(str(marker.get("text") or "")).strip()
    return not _attention_payload_names_foreign_dispatch(text, expected)


def _dispatches_share_resume_lineage(left_id: str, right_id: str) -> bool:
    """Accept terminal ids linked by resume ancestry or a shared engine session."""
    if not left_id or not right_id or left_id == right_id:
        return left_id == right_id
    records = {
        dispatch_id: _load_dispatch_record(dispatch_id)
        for dispatch_id in (left_id, right_id)
    }
    if any(not isinstance(record, dict) for record in records.values()):
        return False

    def ancestry(dispatch_id: str) -> set[str]:
        seen: set[str] = set()
        current = dispatch_id
        while current and current not in seen:
            seen.add(current)
            record = records.get(current) or _load_dispatch_record(current)
            current = str(record.get("parent_dispatch_id") or "").strip() if record else ""
        return seen

    if ancestry(left_id) & ancestry(right_id):
        return True
    left, right = records[left_id], records[right_id]
    left_session = str(left.get("codex_session_id") or "").strip()
    right_session = str(right.get("codex_session_id") or "").strip()
    return bool(left_session and left_session == right_session)


def _final_terminal_marker_from_line(
    raw_line: str,
    line_no: int,
    *,
    allow_prefixed_marker: bool = False,
    allow_quote_prefix: bool = False,
    allow_status_prefix: bool = False,
    kimi_output: bool = False,
    expected_dispatch_id: str | None = None,
) -> dict | None:
    kimi_continuation = raw_line.startswith("  ") and not raw_line.startswith("   ")
    if raw_line.startswith("\t") or (
        raw_line.startswith(" ")
        and not (allow_prefixed_marker and kimi_output and kimi_continuation)
    ):
        return None
    if _is_diff_context_line(raw_line) and not allow_prefixed_marker:
        return None
    stripped = raw_line.strip()
    if not stripped:
        return None
    if len(stripped) > 1000:
        # Long summaries can follow a real sign-off. Keep parsing bounded while
        # allowing a dispatch-bound READY/COMPLETE header to survive the tail
        # window scan; stored marker text is capped below as well.
        if not expected_dispatch_id or not stripped.startswith(("!READY:", "!COMPLETE:")):
            return None
        stripped = stripped[:1000]
    if allow_prefixed_marker and MARKER_VOCAB_BULLET_RE.match(stripped):
        return None
    if allow_prefixed_marker:
        if allow_quote_prefix and stripped.startswith("> "):
            stripped = stripped[2:].lstrip()
        else:
            stripped = _strip_terminal_marker_prefix(stripped)
        if kimi_output:
            stripped = _strip_kimi_terminal_marker_prefix(stripped)
        if not stripped:
            return None
    direct_match = MARKER_RE.match(stripped)
    if not allow_status_prefix and direct_match and direct_match.group(1) == "STATUS":
        # Progress ``STATUS:`` is not terminal. ``STATUS: BLOCKED:`` is the
        # allowlisted own-signal form; live last-line used to return here
        # before the shared predicate ran, so harvest/dead accepted a line
        # live ignored. Consult the allowlist instead of a second STATUS
        # rejector. ``STATUS: COMPLETE:`` stays live-rejected (SUCCESS still
        # needs allow_status_prefix, as before).
        own = goalflight_terminal.parse_own_signal_attention_line(
            raw_line, line_no, kimi_output=kimi_output
        )
        if own is None:
            return None
        return (
            own
            if _terminal_marker_matches_dispatch(own, expected_dispatch_id)
            else None
        )
    signoff = _completion_signoff_marker(stripped, line_no)
    if signoff:
        return (
            signoff
            if _terminal_marker_matches_dispatch(signoff, expected_dispatch_id)
            else None
        )
    match = FINAL_TERMINAL_MARKER_RE.match(stripped)
    if not match:
        return None
    if goalflight_terminal.marker_is_template_example(match.group(1), match.group(2)):
        return None
    marker = {
        "line": line_no,
        "kind": match.group(1),
        "text": _strip_marker_decoration(match.group(2))[:1000],
    }
    if marker["kind"] in goalflight_terminal.ATTENTION_MARKERS:
        # Prefix stripping above is for SUCCESS renderer forms (``+READY:``,
        # ``- COMPLETE:``, ``> COMPLETE:``). Attention uses the shared
        # allowlist on the *raw* line so a list-item or quote cannot become
        # an escalation by surviving one of those strippers.
        own = goalflight_terminal.parse_own_signal_attention_line(
            raw_line, line_no, kimi_output=kimi_output
        )
        if own is None:
            return None
        marker = own
    return marker if _terminal_marker_matches_dispatch(marker, expected_dispatch_id) else None


def _prompt_echo_anchor_indices(prompt_prefix: list[str]) -> list[int]:
    anchors: list[int] = []
    seen: set[str] = set()
    at_segment_start = True
    for idx, line in enumerate(prompt_prefix):
        if not line:
            at_segment_start = True
            continue
        if (
            at_segment_start
            and line not in seen
            and not BARE_TERMINAL_MARKER_RE.match(line)
        ):
            anchors.append(idx)
            seen.add(line)
            if len(anchors) >= PROMPT_ECHO_MAX_ANCHORS:
                break
        at_segment_start = False
    return anchors


def _prompt_echo_scan(lines: list[str], prompt_prefix: list[str]) -> tuple[set[int], bool, set[str]]:
    prompt_line_set = {line for line in prompt_prefix if line}
    anchor_indices = _prompt_echo_anchor_indices(prompt_prefix)
    if not anchor_indices:
        return set(), False, prompt_line_set

    anchor_limit = min(len(lines), PROMPT_ECHO_ANCHOR_SEARCH_LINES)
    matched_single_lines: list[int] = []
    matched_multi_lines: list[int] = []
    for idx in range(anchor_limit):
        tail_line = lines[idx].strip()
        for anchor_idx in anchor_indices:
            if tail_line != prompt_prefix[anchor_idx]:
                continue
            prompt_idx = anchor_idx
            line_idx = idx
            span: list[int] = []
            while line_idx < len(lines) and prompt_idx < len(prompt_prefix):
                if lines[line_idx].strip() != prompt_prefix[prompt_idx]:
                    break
                span.append(line_idx)
                line_idx += 1
                prompt_idx += 1
            if len(span) > 1:
                matched_multi_lines.extend(span)
            elif span:
                matched_single_lines.extend(span)
    if matched_multi_lines:
        # Multi-line sequential match = a real echo block; single-line
        # lookalikes are fenced but do NOT count as a located anchor, so the
        # fence-less verbatim-quote suppression stays armed (a one-line
        # coincidence must not unlock reconciliation trust elsewhere).
        return set(matched_multi_lines) | set(matched_single_lines), True, prompt_line_set
    if matched_single_lines:
        return set(matched_single_lines), False, prompt_line_set
    return set(), False, prompt_line_set


def _attention_marker_kind_in_text(text: str) -> str | None:
    """Return the last unfenced, unquoted attention-marker kind in *text*, if any.

    death_cause=no_evidence is invalid while one of these lines is in view.
    Leading whitespace is stripped, matching ``extract_markers``, so an
    indented attention line cannot leave ``last_marker.kind`` determinate
    while this helper claims the tail contains no evidence. Markdown quotes
    (``> ``) and fences still do not count: those are relayed content, not
    the worker's own signal. Indentation is evidence for death-cause only;
    the dead-path scan still refuses to terminalize an indented line.
    """
    kind = None
    fence = goalflight_terminal.MarkdownFenceTracker()
    for idx, raw in enumerate(text.splitlines(), start=1):
        if fence.consume_boundary(raw):
            continue
        if fence.in_fence:
            continue
        marker = _final_terminal_marker_from_line(raw.lstrip(" \t"), idx)
        if marker and marker.get("kind") in goalflight_terminal.ATTENTION_MARKERS:
            kind = str(marker["kind"])
    return kind


def _attention_kind_from_last_marker(last_marker: object) -> str | None:
    """Return an attention kind already recorded on *last_marker*, if any."""

    if not isinstance(last_marker, dict):
        return None
    kind = last_marker.get("kind")
    if kind in goalflight_terminal.ATTENTION_MARKERS:
        return str(kind)
    return None


def worktree_work_evidence(worker_cwd: object, *, since_epoch: float | None = None) -> str | None:
    """Did this dispatch leave work in its seat?

    ``dirty`` / ``committed`` are positive evidence, and ``None`` means a
    successful probe found no work. ``worker_cwd_unavailable`` and
    ``worktree_probe_failed`` keep measurement failures distinct from absence.

    Why this exists: a terminal marker is only accepted when it carries the
    dispatch id, which is deliberate (a generic marker from any process could
    otherwise terminalize someone else's dispatch). But a worker that does real
    work and then emits an UNPREFIXED marker is scored `no_evidence`, identical
    to one that did nothing -- and the seat is recycled, taking the work with
    it. Measured 2026-09-06: cursor workers emit `!COMPLETE: <summary>` with no
    id while moonshot emits the prefixed form from the same prompt, so every
    cursor dispatch lands in that bucket. One operator lost a finished commit
    of 11 files that way.

    The marker rule is NOT relaxed here -- doing so would reopen the poisoning
    it prevents. This only stops "no marker" being reported as "no work", so
    the seat's contents can be harvested instead of discarded.
    """
    if not worker_cwd:
        raise ValueError("dispatch record is missing worker_cwd")
    root = Path(worker_cwd).expanduser()
    if not root.is_absolute():
        raise ValueError("recorded worker_cwd is not absolute")
    try:
        if not root.is_dir():
            return "worker_cwd_unavailable"
    except OSError:
        return "worker_cwd_unavailable"
    try:
        dirty = subprocess.run(
            ["git", "-C", str(root), "status", "--porcelain"],
            capture_output=True, text=True, timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return "worktree_probe_failed"
    if dirty.returncode != 0:
        return "worktree_probe_failed"
    if dirty.stdout.strip():
        return "dirty"
    if since_epoch is None:
        return "worktree_probe_failed"
    try:
        head = subprocess.run(
            ["git", "-C", str(root), "log", "-1", "--format=%ct"],
            capture_output=True, text=True, timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return "worktree_probe_failed"
    if head.returncode != 0:
        return "worktree_probe_failed"
    stamp = head.stdout.strip()
    if not stamp.isdigit():
        return "worktree_probe_failed"
    # A commit made after this dispatch started is this dispatch's work.
    return "committed" if int(stamp) >= int(since_epoch) else None


def _worker_dead_no_marker_reason(
    path: Path,
    prompt_prefix: list[str] | None = None,
    *,
    prompt_provenance_available: bool = True,
    prompt_path: Path | None = None,
    prompt_signature: tuple[int, int, int] | None = None,
    last_marker: dict | None = None,
    worker_cwd: object = None,
    started_epoch: float | None = None,
    muse_output: bool = False,
) -> str:
    """Add postmortem evidence without changing the worker-dead verdict."""

    def _no_evidence() -> str:
        """`no_evidence` means we looked in the SEAT too, and found none."""
        try:
            found = worktree_work_evidence(worker_cwd, since_epoch=started_epoch)
        except ValueError as exc:
            return f"worker_dead_no_terminal_marker:death_cause={exc}"
        if found == "worker_cwd_unavailable":
            return "worker_dead_no_terminal_marker:death_cause=worker_cwd_unavailable"
        if found == "worktree_probe_failed":
            return "worker_dead_no_terminal_marker:death_cause=worktree_probe_failed"
        if found:
            return f"worker_dead_no_terminal_marker:death_cause=unharvested_work_{found}"
        return "worker_dead_no_terminal_marker:death_cause=no_evidence"

    if not prompt_provenance_available:
        return _no_evidence()
    effective_prompt_prefix = prompt_prefix or []
    if prompt_path is not None:
        prompt_snapshot = _read_prompt_exclusion_snapshot(prompt_path)
        if (
            prompt_snapshot is None
            or prompt_signature is None
            or prompt_snapshot[1] != prompt_signature
            or not any(line.strip() for line in prompt_snapshot[0])
        ):
            return _no_evidence()
        effective_prompt_prefix = prompt_snapshot[0]
    if muse_output:
        muse_terminal = goalflight_terminal.muse_terminal_from_tail(path)
        if muse_terminal and muse_terminal[0] in {"failed", "cancelled"}:
            return (
                "worker_dead_no_terminal_marker:death_cause="
                f"muse_terminal_{muse_terminal[0]}"
            )
        text = muse_terminal[1] if muse_terminal and muse_terminal[1] else ""
    else:
        text = goalflight_terminal.read_tail_excerpt(
            path,
            goalflight_terminal.FINAL_RECONCILIATION_TAIL_BYTES,
        )
    lines = text.splitlines()
    prompt_echo_lines, _echo_anchor_found, _prompt_line_set = _prompt_echo_scan(
        lines,
        effective_prompt_prefix,
    )
    normalized_lines = [_normalize_death_cause_prompt_line(line) for line in lines]
    normalized_echo_lines, _normalized_anchor_found, _normalized_prompt_lines = (
        _prompt_echo_scan(normalized_lines, effective_prompt_prefix)
    )
    prompt_echo_lines |= normalized_echo_lines
    visible_text = "\n".join(
        line for index, line in enumerate(lines) if index not in prompt_echo_lines
    )[-goalflight_terminal.WORKER_DEATH_CAUSE_TAIL_BYTES :]
    cause = goalflight_terminal.classify_worker_death_text(visible_text)
    prompt_causes = goalflight_terminal.worker_death_causes_mentioned_in_text(
        "\n".join(effective_prompt_prefix)
    )
    if prompt_path is not None:
        final_prompt_snapshot = _read_prompt_exclusion_snapshot(prompt_path)
        if (
            final_prompt_snapshot is None
            or final_prompt_snapshot[1] != prompt_signature
            or not any(line.strip() for line in final_prompt_snapshot[0])
        ):
            cause = goalflight_terminal.WORKER_DEATH_CAUSE_NO_EVIDENCE
    if cause in prompt_causes:
        cause = goalflight_terminal.WORKER_DEATH_CAUSE_NO_EVIDENCE
    if cause == goalflight_terminal.WORKER_DEATH_CAUSE_NO_EVIDENCE:
        attention_kind = _attention_marker_kind_in_text(visible_text)
        if not attention_kind:
            attention_kind = _attention_kind_from_last_marker(last_marker)
        if attention_kind:
            cause = f"attention_marker:{attention_kind}"
        else:
            # A concrete tail cause stands on its own. Only the no-evidence
            # fallback must inspect the seat before it can claim absence.
            return _no_evidence()
    return f"worker_dead_no_terminal_marker:death_cause={cause}"


def _normalize_death_cause_prompt_line(line: str) -> str:
    """Remove one observed renderer prefix for prompt-echo comparison only."""

    stripped = line.strip()
    for prefix in ("> ", "+ ", "- ", "• "):
        if stripped.startswith(prefix):
            return stripped[len(prefix) :].lstrip()
    return stripped


def _is_unfenced_prompt_quoted_bare_marker(
    stripped: str,
    *,
    prompt_line_set: set[str],
    echo_anchor_found: bool,
    suppress_unfenced_prompt_markers: bool,
) -> bool:
    return bool(
        suppress_unfenced_prompt_markers
        and not echo_anchor_found
        and stripped in prompt_line_set
        and BARE_TERMINAL_MARKER_RE.match(stripped)
    )


def alive(pid: int | None) -> bool:
    if not pid:
        return False
    return goalflight_compat.pid_alive(pid)


def _identity_token(identity: dict | None) -> dict | None:
    if not identity:
        return None
    return {
        key: identity.get(key)
        for key in ("pid", "start_token", "lstart", "comm")
        if identity.get(key)
    }


def _load_identity(raw: str | None) -> dict | None:
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _lightweight_process_identity(pid: int | None) -> dict | None:
    """Read process liveness and generation without forking a process probe.

    The watcher already has the launcher's PID/start token. ``kill(pid, 0)``
    plus the platform-native start-token probe preserves that identity check
    while avoiding the ledger helper's five-field ``ps`` sweep on every poll.
    """
    if not pid:
        return None
    liveness = goalflight_compat.pid_liveness(pid)
    if liveness is False:
        return None
    if liveness is None:
        return {
            "pid": pid,
            "identity_available": False,
            "identity_probe_error": True,
            "identity_source": "pid_probe_error",
        }
    try:
        start_identity = goalflight_compat.process_start_identity(pid)
    except Exception:
        start_identity = None
    if isinstance(start_identity, dict):
        return {"pid": pid, **start_identity}
    return {
        "pid": pid,
        "identity_available": False,
        "identity_source": "pid_probe_only",
    }


class _WorkerProcessProbe:
    """Observe one worker without forking a process-table command per poll."""

    def __init__(self, pid: int, expected_identity: dict | None):
        self.pid = int(pid)
        self.expected_identity = expected_identity
        self._pidfd: int | None = None
        self._kqueue = None
        self._exited = False
        self._identity_checked = False
        self._identity_result: tuple[bool, str, dict | None] | None = None
        if sys.platform.startswith("linux"):
            pidfd_open = getattr(os, "pidfd_open", None)
            if pidfd_open is not None:
                try:
                    self._pidfd = int(pidfd_open(self.pid, 0))
                except OSError:
                    self._pidfd = None
        elif sys.platform == "darwin":
            kqueue = None
            try:
                kqueue = select.kqueue()
                event = select.kevent(
                    self.pid,
                    filter=select.KQ_FILTER_PROC,
                    flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                    fflags=select.KQ_NOTE_EXIT,
                )
                kqueue.control([event], 0, 0)
                self._kqueue = kqueue
            except (AttributeError, OSError, TypeError, ValueError):
                if kqueue is not None:
                    with contextlib.suppress(Exception):
                        kqueue.close()

    def _exit_event_seen(self) -> bool:
        if self._exited:
            return True
        if self._pidfd is not None:
            try:
                ready, _writeable, _errors = select.select([self._pidfd], [], [], 0)
            except (OSError, ValueError):
                ready = []
            if ready:
                self._exited = True
        elif self._kqueue is not None:
            try:
                if self._kqueue.control(None, 1, 0):
                    self._exited = True
            except (OSError, ValueError):
                pass
        return self._exited

    def sample(self) -> tuple[bool, str, dict | None]:
        indeterminate: tuple[bool, str, dict | None] | None = None
        if self._pidfd is not None or self._kqueue is not None:
            # The native exit observer is generation-safe only after the PID
            # opened at watcher startup matches the launcher's identity token.
            # Perform that comparison once; the descriptor/event handles later
            # liveness without another process-table or identity probe.
            if not self._identity_checked:
                current = _lightweight_process_identity(self.pid)
                alive, reason = goalflight_ledger.compare_process_identities(
                    self.pid, self.expected_identity, current
                )
                self._identity_result = (alive, reason, current)
                self._identity_checked = True
            if self._identity_result is not None:
                if not self._identity_result[0]:
                    return self._identity_result
                if self._identity_result[1] == "identity_indeterminate":
                    # An unproven generation never reports "live", but it must
                    # not mask the exit either: keep observing the descriptor.
                    indeterminate = self._identity_result
        if self._exit_event_seen():
            return False, "dead", None
        liveness = goalflight_compat.pid_liveness(self.pid)
        if liveness is False:
            self._exited = True
            return False, "dead", None
        if liveness is None:
            return True, "identity_indeterminate", {
                "pid": self.pid,
                "identity_available": False,
                "identity_probe_error": True,
                "identity_source": "pid_probe_error",
            }
        if self._pidfd is not None or self._kqueue is not None:
            # The descriptor/event is tied to this process generation. The
            # startup token remains available in status without re-reading it.
            if indeterminate is not None:
                return indeterminate
            return True, "live", dict(self.expected_identity or {"pid": self.pid})
        current = _lightweight_process_identity(self.pid)
        is_alive, reason = goalflight_ledger.compare_process_identities(
            self.pid, self.expected_identity, current
        )
        return is_alive, reason, current

    def close(self) -> None:
        if self._pidfd is not None:
            with contextlib.suppress(OSError):
                os.close(self._pidfd)
            self._pidfd = None
        if self._kqueue is not None:
            with contextlib.suppress(OSError):
                self._kqueue.close()
            self._kqueue = None


_ACTIVE_WORKER_PROCESS_PROBE: _WorkerProcessProbe | None = None


def worker_alive(
    pid: int | None,
    expected_identity: dict | None,
) -> tuple[bool, str, dict | None]:
    if not pid:
        return False, "no_pid", None
    process_probe = _ACTIVE_WORKER_PROCESS_PROBE
    if process_probe is not None:
        return process_probe.sample()
    current = _lightweight_process_identity(pid)
    is_alive, reason = goalflight_ledger.compare_process_identities(
        int(pid), expected_identity, current
    )
    return is_alive, reason, current


def _pgroup_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def verify_indeterminate_worker_scope(
    pid: int,
    pgid: int | None,
    expected_identity: dict | None,
) -> tuple[int | None, str]:
    """Verify a destructive cleanup scope while its fine-identity leader lives."""
    current_identity = goalflight_compat.process_start_identity(pid)
    identity_ok, identity_reason = goalflight_ledger.compare_fine_process_identities(
        pid, expected_identity, current_identity
    )
    if not identity_ok:
        return None, identity_reason
    try:
        current_pgid = os.getpgid(pid)
    except OSError as exc:
        return None, f"{type(exc).__name__}: {exc}"
    supplied_pgid = int(pgid or current_pgid)
    if (
        current_pgid <= 1
        or current_pgid == os.getpgrp()
        or current_pgid != pid
        or supplied_pgid != current_pgid
    ):
        return None, (
            f"unverified worker process group supplied={supplied_pgid} "
            f"current={current_pgid} pid={pid}"
        )
    return current_pgid, "verified"


def terminate_indeterminate_worker(
    pid: int,
    pgid: int | None,
    expected_identity: dict | None,
    *,
    term_grace_s: float = INDETERMINATE_TERM_GRACE_S,
    kill_grace_s: float = INDETERMINATE_KILL_GRACE_S,
) -> dict:
    """Bound an unresolved worker before its managed capacity is released."""
    supplied_pgid = int(pgid or 0)
    current_pgid, identity_reason = verify_indeterminate_worker_scope(
        pid,
        pgid,
        expected_identity,
    )
    if current_pgid is None and identity_reason == "dead":
        if supplied_pgid > 1 and _pgroup_alive(supplied_pgid):
            return {
                "worker_alive": True,
                "worker_disposition": "indeterminate_cleanup_failed",
                "worker_termination_identity_reason": "dead",
                "worker_termination_error": (
                    "leader gone before current process group verification; "
                    "historical PGID retained but not signaled"
                ),
                "worker_termination_signals": [],
            }
        else:
            return {
                "worker_alive": False,
                "worker_disposition": "already_gone_before_indeterminate_cleanup",
                "worker_termination_identity_reason": "dead",
                "worker_termination_confirmed": True,
            }
    if current_pgid is None:
        return {
            "worker_alive": True,
            "worker_disposition": "indeterminate_cleanup_failed",
            "worker_termination_identity_reason": identity_reason,
            "worker_termination_error": (
                "fine worker identity unavailable"
                if identity_reason == "identity_indeterminate"
                else identity_reason
            ),
            "worker_termination_signals": [],
        }

    signals_sent: list[str] = []
    try:
        os.killpg(current_pgid, signal.SIGTERM)
        signals_sent.append("SIGTERM")
    except ProcessLookupError:
        return {
            "worker_alive": False,
            "worker_disposition": "already_gone_before_indeterminate_cleanup",
            "worker_termination_identity_reason": "group_gone",
            "worker_termination_signal_scope": "verified_process_group",
            "worker_termination_signals": signals_sent,
            "worker_termination_confirmed": True,
        }
    except OSError as exc:
        return {
            "worker_alive": True,
            "worker_disposition": "indeterminate_cleanup_failed",
            "worker_termination_identity_reason": identity_reason,
            "worker_termination_signal_scope": "verified_process_group",
            "worker_termination_signals": signals_sent,
            "worker_termination_error": f"{type(exc).__name__}: {exc}",
        }

    deadline = active_monotonic() + max(0.0, term_grace_s)
    while active_monotonic() < deadline and _pgroup_alive(current_pgid):
        time.sleep(0.05)
    if not _pgroup_alive(current_pgid):
        return {
            "worker_alive": False,
            "worker_disposition": "terminated_on_liveness_indeterminate",
            "worker_termination_identity_reason": "group_gone_after_sigterm",
            "worker_termination_signal_scope": "verified_process_group",
            "worker_termination_signals": signals_sent,
            "worker_termination_confirmed": True,
        }

    # A remembered PGID is never sufficient authority for a second signal.
    # Recheck both the exact leader incarnation and its current group directly
    # before SIGKILL; if the leader exited, stop and retain indeterminate state.
    verified_pgid, leader_reason = verify_indeterminate_worker_scope(
        pid,
        current_pgid,
        expected_identity,
    )
    if verified_pgid is None or verified_pgid != current_pgid:
        return {
            "worker_alive": True,
            "worker_disposition": "indeterminate_cleanup_failed",
            "worker_termination_identity_reason": leader_reason,
            "worker_termination_signal_scope": "verified_process_group",
            "worker_termination_signals": signals_sent,
            "worker_termination_error": "worker leader identity or process group not reverified before SIGKILL",
        }
    try:
        os.killpg(verified_pgid, signal.SIGKILL)
        signals_sent.append("SIGKILL")
    except OSError as exc:
        return {
            "worker_alive": True,
            "worker_disposition": "indeterminate_cleanup_failed",
            "worker_termination_identity_reason": leader_reason,
            "worker_termination_signal_scope": "verified_process_group",
            "worker_termination_signals": signals_sent,
            "worker_termination_error": f"{type(exc).__name__}: {exc}",
        }

    deadline = active_monotonic() + max(0.0, kill_grace_s)
    while active_monotonic() < deadline and _pgroup_alive(current_pgid):
        time.sleep(0.05)
    group_gone = not _pgroup_alive(current_pgid)
    return {
        # Signal delivery is not death confirmation: an uninterruptible member
        # can keep the group allocated past the reap deadline. Preserve that
        # third state so capacity cannot be released on signal history alone.
        "worker_alive": not group_gone,
        "worker_disposition": (
            "terminated_on_liveness_indeterminate"
            if group_gone
            else "indeterminate_cleanup_unconfirmed"
        ),
        "worker_termination_identity_reason": leader_reason,
        "worker_termination_signal_scope": "verified_process_group",
        "worker_termination_signals": signals_sent,
        "worker_termination_confirmed": group_gone,
    }


def release_indeterminate_capacity(
    dispatch_record: dict | None,
    *,
    worker_disposition: dict,
    reason: str,
    state: str = LIVENESS_INDETERMINATE_STATE,
) -> dict:
    """Release a managed lease after an identity-verified worker is gone."""
    lease_id = dispatch_record.get("lease_id") if isinstance(dispatch_record, dict) else None
    if not lease_id:
        return {"capacity_lease_disposition": "no_managed_lease"}
    result = {
        "capacity_lease_id": str(lease_id),
        "capacity_lease_disposition": "retained_worker_live",
    }
    if (
        worker_disposition.get("worker_termination_confirmed") is not True
        or worker_disposition.get("worker_alive") is not False
    ):
        try:
            retained = goalflight_capacity.retain_indeterminate_live_lease(
                str(lease_id),
                pgid=(dispatch_record or {}).get("worker_pgid")
                or (dispatch_record or {}).get("pgid")
                or (dispatch_record or {}).get("worker_pid"),
            )
            result["capacity_lease_state"] = "active"
            result["capacity_lease_reason"] = goalflight_capacity.INDETERMINATE_LIVE_REASON
            result["capacity_lease_accounted_until"] = retained.get(
                "accounted_live_until"
            )
        except Exception as exc:
            result["capacity_lease_disposition"] = "retained_worker_live_note_failed"
            result["capacity_lease_release_error"] = f"{type(exc).__name__}: {exc}"
        return result
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            code = goalflight_capacity.cmd_release(
                argparse.Namespace(
                    lease_id=str(lease_id),
                    state=state,
                    reason=reason,
                    keep=True,
                )
            )
        if code == 0:
            result["capacity_lease_disposition"] = "released"
            result["capacity_lease_state"] = state
        else:
            result["capacity_lease_disposition"] = "release_failed"
            result["capacity_lease_release_error"] = f"capacity release exited {code}"
    except Exception as exc:
        result["capacity_lease_disposition"] = "release_failed"
        result["capacity_lease_release_error"] = f"{type(exc).__name__}: {exc}"
    return result


class TailScanResult:
    __slots__ = (
        "markers",
        "mail_markers",
        "terminal",
        "size",
        "content_bytes",
        "validation_bytes",
        "lines_materialized",
        "resynced",
        "resync_reason",
        "fence_unbalanced",
        "terminal_observed_size",
    )

    def __init__(
        self,
        *,
        markers: list[dict],
        mail_markers: list[dict],
        terminal: dict | None,
        size: int,
        content_bytes: int,
        validation_bytes: int,
        lines_materialized: int,
        resynced: bool,
        resync_reason: str | None,
        fence_unbalanced: bool,
        terminal_observed_size: int | None = None,
    ) -> None:
        self.markers = markers
        self.mail_markers = mail_markers
        self.terminal = terminal
        self.size = size
        self.content_bytes = content_bytes
        self.validation_bytes = validation_bytes
        self.lines_materialized = lines_materialized
        self.resynced = resynced
        self.resync_reason = resync_reason
        self.fence_unbalanced = fence_unbalanced
        self.terminal_observed_size = (
            terminal_observed_size
            if terminal_observed_size is not None
            else (size if terminal is not None else None)
        )

    def metrics(self) -> dict:
        result = {
            "bytes_read": self.content_bytes + self.validation_bytes,
            "content_bytes": self.content_bytes,
            "validation_bytes": self.validation_bytes,
            "lines_materialized": self.lines_materialized,
            "offset": self.size,
            "resynced": self.resynced,
            "fence_unbalanced": self.fence_unbalanced,
        }
        if self.resync_reason:
            result["resync_reason"] = self.resync_reason
        return result


def _combine_tail_scan_results(first: TailScanResult, second: TailScanResult) -> TailScanResult:
    """Combine a normal poll scan with its terminal-stability recheck."""

    mail_markers: list[dict] = []
    seen: set[tuple[object, object, object]] = set()
    for marker in [*first.mail_markers, *second.mail_markers]:
        key = (marker.get("line"), marker.get("kind"), marker.get("text"))
        if key in seen:
            continue
        seen.add(key)
        mail_markers.append(marker)
    terminal_observed_size: int | None = None
    if second.terminal is not None:
        if first.terminal == second.terminal:
            # The winning candidate survived from scan one. Bytes that arrived
            # during the recheck are growth after that first observation.
            terminal_observed_size = first.terminal_observed_size
        else:
            # The recheck found a new winner, so its own offset is the baseline.
            terminal_observed_size = second.terminal_observed_size
    return TailScanResult(
        markers=second.markers,
        mail_markers=mail_markers,
        terminal=second.terminal,
        size=second.size,
        content_bytes=first.content_bytes + second.content_bytes,
        validation_bytes=first.validation_bytes + second.validation_bytes,
        lines_materialized=first.lines_materialized + second.lines_materialized,
        resynced=first.resynced or second.resynced,
        resync_reason=second.resync_reason or first.resync_reason,
        fence_unbalanced=second.fence_unbalanced,
        terminal_observed_size=terminal_observed_size,
    )


class _IncrementalMarkerState:
    """Marker/fence/last-line state derived from completed tail lines."""

    def __init__(self) -> None:
        self.fence = goalflight_terminal.MarkdownFenceTracker()
        self.all_markers: deque[dict] = deque(maxlen=20)
        self.outside_markers: deque[dict] = deque(maxlen=20)
        self.last_candidate: tuple[int, str, bool, int | None] | None = None
        self.previous_candidate = ""

    def clone(self) -> _IncrementalMarkerState:
        clone = _IncrementalMarkerState()
        clone.fence._delimiter = self.fence._delimiter
        clone.fence._minimum_length = self.fence._minimum_length
        clone.all_markers = deque((dict(marker) for marker in self.all_markers), maxlen=20)
        clone.outside_markers = deque(
            (dict(marker) for marker in self.outside_markers), maxlen=20
        )
        clone.last_candidate = self.last_candidate
        clone.previous_candidate = self.previous_candidate
        return clone

    def _consume_candidate(
        self,
        line_no: int,
        line: str,
        in_fence: bool,
        observed_offset: int | None,
    ) -> None:
        stripped = line.strip()
        if not stripped:
            return
        if HARNESS_TOKEN_COUNT_RE.fullmatch(stripped):
            if self.previous_candidate != "tokens used":
                self.last_candidate = (line_no, line, in_fence, observed_offset)
        elif stripped != "tokens used" and not _is_harness_trailer_line(stripped):
            self.last_candidate = (line_no, line, in_fence, observed_offset)
        self.previous_candidate = stripped

    def consume(
        self,
        line_no: int,
        line: str,
        *,
        ignored: bool = False,
        observed_offset: int | None = None,
    ) -> tuple[dict, bool] | None:
        if ignored:
            return None

        stripped = line.strip()
        fence_was_open = self.fence.in_fence
        fence_line = self.fence.consume_boundary(line)
        line_in_fence = fence_was_open or self.fence.in_fence
        self._consume_candidate(line_no, line, line_in_fence, observed_offset)
        if fence_line:
            return None

        marker: dict | None = None
        match = MARKER_RE.match(stripped)
        if match and not goalflight_terminal.marker_is_template_example(
            match.group(1), match.group(2)
        ):
            marker = {
                "line": line_no,
                "kind": match.group(1),
                "text": match.group(2)[:1000],
            }
        if marker is None:
            marker = _completion_signoff_marker(stripped, line_no)
        if marker is None:
            return None

        self.all_markers.append(marker)
        if not line_in_fence:
            self.outside_markers.append(marker)
        return marker, line_in_fence

    def visible_markers(self) -> list[dict]:
        if not self.fence.in_fence:
            return [dict(marker) for marker in self.outside_markers]
        outside = {
            (marker.get("line"), marker.get("kind"), marker.get("text"))
            for marker in self.outside_markers
        }
        return [
            dict(marker)
            for marker in self.all_markers
            if (
                (marker.get("line"), marker.get("kind"), marker.get("text"))
                in outside
                or _marker_survives_unbalanced_fence(marker)
            )
        ]

    def terminal(
        self,
        *,
        kimi_output: bool,
        expected_dispatch_id: str | None = None,
    ) -> dict | None:
        if self.last_candidate is None:
            return None
        line_no, line, candidate_in_fence, _observed_offset = self.last_candidate
        if candidate_in_fence and not self.fence.in_fence:
            return None
        marker = _final_terminal_marker_from_line(
            line,
            line_no,
            allow_prefixed_marker=True,
            kimi_output=kimi_output,
            expected_dispatch_id=expected_dispatch_id,
        )
        if candidate_in_fence and not _marker_survives_unbalanced_fence(marker):
            return None
        return marker

    def terminal_observed_offset(self) -> int | None:
        return self.last_candidate[3] if self.last_candidate is not None else None


class IncrementalTailScanner:
    """Scan only appended tail bytes while retaining marker context.

    The bounded prompt prefix is retained until echo classification can no
    longer change. Fence and last-nonempty-line state then advance one complete
    line at a time. An unfinished physical line stays as bytes and is previewed
    without committing it, so a marker split across polls is neither lost nor
    duplicated when its newline eventually arrives.
    """

    def __init__(
        self,
        path: Path,
        ignore_prefix_lines: list[str] | None = None,
        *,
        expected_dispatch_id: str | None = None,
        muse_output: bool = False,
    ) -> None:
        self.path = path
        self.prompt_prefix = ignore_prefix_lines or []
        self.expected_dispatch_id = expected_dispatch_id
        self.muse_output = muse_output
        self._prompt_has_anchors = bool(_prompt_echo_anchor_indices(self.prompt_prefix))
        self._prompt_record_limit = PROMPT_ECHO_ANCHOR_SEARCH_LINES + len(self.prompt_prefix)
        self._identity: tuple[int, int] | None = None
        self._mtime_ns: int | None = None
        self._offset = 0
        self._boundary = b""
        self._partial = bytearray()
        self._accepted_bytes = 0
        self._next_line_no = 1
        self._muse_next_line_no = 1
        self._prompt_stable = not self._prompt_has_anchors
        self._prompt_records: list[tuple[int, str, int]] = []
        self._state = _IncrementalMarkerState()

    def _reset_content_state(self) -> None:
        self._offset = 0
        self._boundary = b""
        self._partial = bytearray()
        self._accepted_bytes = 0
        self._next_line_no = 1
        self._muse_next_line_no = 1
        self._prompt_stable = not self._prompt_has_anchors
        self._prompt_records = []
        self._state = _IncrementalMarkerState()

    def update_prompt_prefix(self, prompt_prefix: list[str]) -> None:
        """Replace prompt exclusions and replay the tail under the new window."""

        self.prompt_prefix = list(prompt_prefix)
        self._prompt_has_anchors = bool(
            _prompt_echo_anchor_indices(self.prompt_prefix)
        )
        self._prompt_record_limit = (
            PROMPT_ECHO_ANCHOR_SEARCH_LINES + len(self.prompt_prefix)
        )
        self._identity = None
        self._mtime_ns = None
        self._reset_content_state()

    def _parse_prompt_records(
        self, records: list[tuple[int, str, int]]
    ) -> tuple[_IncrementalMarkerState, list[tuple[dict, bool]]]:
        expanded = []
        logical_line_no = 1
        for line_no, line, offset in records:
            output_lines = (
                goalflight_terminal.muse_terminal_text_lines(line)
                if self.muse_output else [line]
            )
            for index, output_line in enumerate(output_lines):
                expanded.append(
                    (logical_line_no if self.muse_output else line_no + index,
                     output_line, offset)
                )
                logical_line_no += 1
        lines = [line for _line_no, line, _offset in expanded]
        prompt_echo_lines, _anchor_found, _prompt_line_set = _prompt_echo_scan(
            lines, self.prompt_prefix
        )
        state = _IncrementalMarkerState()
        found: list[tuple[dict, bool]] = []
        for index, (line_no, line, observed_offset) in enumerate(expanded):
            marker = state.consume(
                line_no,
                line,
                ignored=index in prompt_echo_lines,
                observed_offset=observed_offset,
            )
            if marker:
                found.append(marker)
        return state, found

    def _accept_completed_line(
        self,
        line: str,
        observed_offset: int,
        scan_markers: list[tuple[dict, bool]],
    ) -> None:
        output_lines = (
            goalflight_terminal.muse_terminal_text_lines(line)
            if self.muse_output else [line]
        )
        line_no = self._next_line_no
        self._next_line_no += 1
        logical_line_no = self._muse_next_line_no
        if self.muse_output:
            self._muse_next_line_no += len(output_lines)
        if not self._prompt_stable:
            self._prompt_records.append((line_no, line, observed_offset))
            if len(self._prompt_records) >= self._prompt_record_limit:
                self._state, rebuilt = self._parse_prompt_records(self._prompt_records)
                scan_markers[:] = rebuilt
                self._prompt_records = []
                self._prompt_stable = True
            return
        for index, output_line in enumerate(output_lines):
            record = (
                logical_line_no + index if self.muse_output else line_no + index,
                output_line,
                observed_offset,
            )
            marker = self._state.consume(
                record[0], record[1], observed_offset=record[2]
            )
            if marker:
                scan_markers.append(marker)

    def _feed_bytes(
        self, chunk: bytes, scan_markers: list[tuple[dict, bool]]
    ) -> int:
        self._partial.extend(chunk)
        line_start = 0
        line_count = 0
        while True:
            newline = self._partial.find(b"\n", line_start)
            if newline < 0:
                break
            raw_line = bytes(self._partial[line_start:newline])
            if raw_line.endswith(b"\r"):
                raw_line = raw_line[:-1]
            self._accept_completed_line(
                raw_line.decode("utf-8", errors="replace"),
                self._accepted_bytes + newline + 1,
                scan_markers,
            )
            line_start = newline + 1
            line_count += 1
        if line_start:
            del self._partial[:line_start]
            self._accepted_bytes += line_start
        return line_count

    def _preview(
        self, scan_markers: list[tuple[dict, bool]]
    ) -> tuple[_IncrementalMarkerState, list[tuple[dict, bool]], int]:
        if not self._prompt_stable:
            records = list(self._prompt_records)
            materialized = 0
            if self._partial:
                records.append(
                    (
                        self._next_line_no,
                        self._partial.decode("utf-8", errors="replace"),
                        self._accepted_bytes + len(self._partial),
                    )
                )
                materialized = 1
            state, found = self._parse_prompt_records(records)
            return state, found, materialized

        state = self._state.clone()
        found = list(scan_markers)
        materialized = 0
        if self._partial:
            partial = self._partial.decode("utf-8", errors="replace")
            output_lines = (
                goalflight_terminal.muse_terminal_text_lines(partial)
                if self.muse_output else [partial]
            )
            for index, output_line in enumerate(output_lines):
                marker = state.consume(
                    self._muse_next_line_no + index if self.muse_output else self._next_line_no,
                    output_line,
                    observed_offset=self._accepted_bytes + len(self._partial),
                )
                if marker:
                    found.append(marker)
            materialized = len(output_lines)
        return state, found, materialized

    def scan(self, *, kimi_output: bool = False) -> TailScanResult:
        content_bytes = 0
        validation_bytes = 0
        lines_materialized = 0
        resync_reason: str | None = None
        scan_markers: list[tuple[dict, bool]] = []

        try:
            handle = self.path.open("rb")
        except OSError:
            if self._identity is not None:
                self._identity = None
                self._mtime_ns = None
                self._reset_content_state()
                resync_reason = "missing"
            state, found, preview_lines = self._preview(scan_markers)
            lines_materialized += preview_lines
            return self._result(
                state,
                found,
                size=0,
                content_bytes=content_bytes,
                validation_bytes=validation_bytes,
                lines_materialized=lines_materialized,
                resync_reason=resync_reason,
                kimi_output=kimi_output,
            )

        with handle:
            opened = os.fstat(handle.fileno())
            identity = (opened.st_dev, opened.st_ino)
            if self._identity is None:
                resync_reason = "initial"
            elif identity != self._identity:
                resync_reason = "replacement"
            elif opened.st_size < self._offset:
                resync_reason = "truncated"
            elif (
                self._offset
                and self._boundary
                and opened.st_mtime_ns != self._mtime_ns
            ):
                handle.seek(self._offset - len(self._boundary))
                observed = handle.read(len(self._boundary))
                validation_bytes += len(observed)
                if observed != self._boundary:
                    resync_reason = "boundary_rewritten"

            if resync_reason is not None:
                self._reset_content_state()
            self._identity = identity
            handle.seek(self._offset)
            while True:
                chunk = handle.read(TAIL_SCAN_CHUNK_BYTES)
                if not chunk:
                    break
                content_bytes += len(chunk)
                lines_materialized += self._feed_bytes(chunk, scan_markers)
                self._boundary = (self._boundary + chunk)[-TAIL_SCAN_BOUNDARY_BYTES:]
            self._offset = handle.tell()
            final_stat = os.fstat(handle.fileno())
            self._mtime_ns = final_stat.st_mtime_ns

        if not self._prompt_stable:
            self._state, rebuilt = self._parse_prompt_records(self._prompt_records)
            scan_markers = rebuilt
        state, found, preview_lines = self._preview(scan_markers)
        lines_materialized += preview_lines
        return self._result(
            state,
            found,
            size=self._offset,
            content_bytes=content_bytes,
            validation_bytes=validation_bytes,
            lines_materialized=lines_materialized,
            resync_reason=resync_reason,
            kimi_output=kimi_output,
        )

    def _result(
        self,
        state: _IncrementalMarkerState,
        found: list[tuple[dict, bool]],
        *,
        size: int,
        content_bytes: int,
        validation_bytes: int,
        lines_materialized: int,
        resync_reason: str | None,
        kimi_output: bool,
    ) -> TailScanResult:
        visible = state.visible_markers()
        mail_candidates = [
            marker
            for marker, marker_in_fence in found
            if (
                not marker_in_fence
                or (
                    state.fence.in_fence
                    and _marker_survives_unbalanced_fence(marker)
                )
            )
        ]
        mail_markers: list[dict] = []
        seen: set[tuple[object, object, object]] = set()
        for marker in [*visible, *mail_candidates]:
            key = (marker.get("line"), marker.get("kind"), marker.get("text"))
            if key in seen:
                continue
            seen.add(key)
            mail_markers.append(dict(marker))
        terminal = state.terminal(
            kimi_output=kimi_output,
            expected_dispatch_id=self.expected_dispatch_id,
        )
        return TailScanResult(
            markers=visible,
            mail_markers=mail_markers,
            terminal=terminal,
            size=size,
            content_bytes=content_bytes,
            validation_bytes=validation_bytes,
            lines_materialized=lines_materialized,
            resynced=resync_reason is not None,
            resync_reason=resync_reason,
            fence_unbalanced=state.fence.in_fence,
            terminal_observed_size=(
                state.terminal_observed_offset() if terminal is not None else None
            ),
        )


def extract_markers(path: Path, max_bytes: int = 10 * 1024 * 1024,
                    ignore_prefix_lines: list[str] | None = None,
                    *, muse_output: bool = False) -> tuple[list[dict], int]:
    if not path.exists():
        return [], 0
    size = path.stat().st_size
    start = max(0, size - max_bytes)
    prompt_prefix = ignore_prefix_lines or []
    markers: list[dict] = []
    fence = goalflight_terminal.MarkdownFenceTracker()
    with path.open("rb") as f:
        f.seek(start)
        text = f.read().decode(errors="replace")
    if muse_output:
        text = goalflight_terminal.muse_completed_text_from_tail(path) or ""
    lines = text.splitlines()
    prompt_echo_lines, _echo_anchor_found, _prompt_line_set = _prompt_echo_scan(lines, prompt_prefix)
    ignore_fences = _fence_state_unbalanced(lines, prompt_echo_lines)
    for idx, line in enumerate(lines, start=1):
        stripped = line.strip()
        # Skip only the initial echoed-prompt span. If the worker later emits a
        # byte-identical real terminal marker, it must still wake the orchestrator.
        if idx - 1 in prompt_echo_lines:
            continue
        # Fence skip (hardening): do not match markers inside ``` or ~~~ blocks.
        # Worker output containing example marker vocab in code fences must not inject terminals.
        if fence.consume_boundary(line):
            continue
        marker_in_fence = fence.in_fence
        if marker_in_fence and not ignore_fences:
            continue
        match = MARKER_RE.match(stripped)
        if match:
            if goalflight_terminal.marker_is_template_example(match.group(1), match.group(2)):
                continue
            marker = {"line": idx, "kind": match.group(1), "text": match.group(2)[:1000]}
            if marker_in_fence and not _marker_survives_unbalanced_fence(marker):
                continue
            markers.append(marker)
            continue
        # Bare sign-off ("Done.", "complete", "FINISHED!") carries no payload and
        # is indistinguishable from ordinary output -- notably the `done`
        # terminator of a shell loop a worker echoes into its tail.
        #
        # It is deliberately NOT filtered here. This list feeds the mail bridge
        # and status; the terminal DECISION for a live worker goes through
        # _last_line_is_terminal_marker (position-disciplined), and for a dead
        # worker through final reconciliation, which must still honour a sign-off
        # followed by a trailing summary (D022). Filtering by position here would
        # break that case. Consumers that turn markers into a terminal verdict
        # must cross-check liveness -- see goalflight_status wait verdicts.
        signoff = _completion_signoff_marker(stripped, idx)
        if signoff and (
            not marker_in_fence or _marker_survives_unbalanced_fence(signoff)
        ):
            markers.append(signoff)
    return markers, size


# Worker markers the watcher bridges into the controller's mail inbox: a worker
# blocking on one of these is "you have mail" the controller should see on its next
# status check. (They are also terminal markers — the worker stops and waits — so
# each is normally emitted once.)
WORKER_MAIL_MARKER_KINDS = frozenset({"USER-NEED", "USER-CONFIRM", "BLOCKED"})
# Headline kinds whose text becomes the terminal outbox line even when the
# live verdict was idle_timeout (or another liveness miss). COMPLETE belongs
# here: a finished worker whose watcher called idle first still delivered work.
HEADLINE_MAIL_MARKER_KINDS = (
    SUCCESS_TERMINAL_MARKERS | BLOCKING_TERMINAL_MARKERS | WORKER_MAIL_MARKER_KINDS
)

# Sentinel parked in the dedup set after any mail-layer failure: the bridge then
# no-ops for the rest of the watcher run. A real (type, text) key can never equal
# it (no message type is the empty marker below), so it cannot collide.


def _last_line_is_terminal_marker(
    path: Path,
    ignore_prefix_lines: list[str] | None = None,
    *,
    kimi_output: bool = False,
    expected_dispatch_id: str | None = None,
    muse_output: bool = False,
) -> dict | None:
    """Return a terminal marker dict iff the *last non-empty line* of the tail
    (after prefix-echo ignore and skipping inside code fences) matches a
    terminal marker kind. This is the only trustworthy position; mid-output
    marker lines (from prints, cats, logs, or fenced examples) are ignored.
    """
    if not path.exists():
        return None
    size = path.stat().st_size
    start = max(0, size - 10 * 1024 * 1024)
    prompt_prefix = ignore_prefix_lines or []
    fence = goalflight_terminal.MarkdownFenceTracker()
    candidates: list[tuple[int, str, bool]] = []
    with path.open("rb") as f:
        f.seek(start)
        text = f.read().decode(errors="replace")
    if muse_output:
        text = goalflight_terminal.muse_completed_text_from_tail(path)
        if text is None:
            return None
    lines = text.splitlines()
    prompt_echo_lines, _echo_anchor_found, _prompt_line_set = _prompt_echo_scan(lines, prompt_prefix)
    ignore_fences = _fence_state_unbalanced(lines, prompt_echo_lines)
    for idx, line in enumerate(lines, start=1):
        stripped = line.strip()
        if idx - 1 in prompt_echo_lines:
            # prompt echo line (even if looks like marker): do not use for last_nonempty terminal decision
            continue
        fence_was_open = fence.in_fence
        fence_line = fence.consume_boundary(line)
        if fence_line:
            if stripped:
                candidates.append((idx, line, (fence_was_open or fence.in_fence) and not ignore_fences))
            continue
        if fence.in_fence and not ignore_fences:
            if stripped:
                candidates.append((idx, line, True))
            continue
        if stripped:
            # Preserve leading whitespace until the agent-specific check below.
            # Stripping here lets indented examples false-complete live workers.
            candidates.append((idx, line, fence.in_fence))
    if not candidates:
        return None

    # Strip trailers the AGENT CLI appends after the worker's own final line.
    # A loop rather than a fixed order: a run can end with a usage footer, hook
    # lines, a resume hint, or several of them, and the previous ordered chain
    # only tolerated the combinations it happened to list. Anything it does not
    # recognise stops the loop, so unknown output still blocks the marker --
    # failing closed, as before.
    candidate_idx = len(candidates) - 1
    while candidate_idx >= 0:
        trailing = candidates[candidate_idx][1].strip()
        if HARNESS_TOKEN_COUNT_RE.fullmatch(trailing):
            # A bare number counts as a trailer only directly under "tokens
            # used"; otherwise it is worker output and must not be skipped.
            if candidate_idx == 0 or candidates[candidate_idx - 1][1].strip() != "tokens used":
                return None
            candidate_idx -= 2
            continue
        if trailing == "tokens used" or _is_harness_trailer_line(trailing):
            candidate_idx -= 1
            continue
        break
    if candidate_idx < 0:
        return None

    line_no, candidate_line, candidate_in_fence = candidates[candidate_idx]
    marker = _final_terminal_marker_from_line(
        candidate_line,
        line_no,
        allow_prefixed_marker=True,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
    )
    if candidate_in_fence and not (
        ignore_fences and _marker_survives_unbalanced_fence(marker)
    ):
        return None
    return marker


def _is_headline_kind(marker: object) -> bool:
    return isinstance(marker, dict) and marker.get("kind") in HEADLINE_MAIL_MARKER_KINDS


def _is_success_headline_kind(marker: object) -> bool:
    return isinstance(marker, dict) and marker.get("kind") in SUCCESS_TERMINAL_MARKERS


def harvest_headline_marker(
    payload: dict,
    tail: Path,
    *,
    ignore_prefix_lines: list[str] | None = None,
    kimi_output: bool = False,
    expected_dispatch_id: str | None = None,
    muse_output: bool = False,
) -> dict | None:
    """Return COMPLETE/BLOCKED/… even when the live verdict skipped harvesting.

    Live detection is last-line-only and idle_timeout used to stop without a
    final scan, so a worker that signed off and then went quiet arrived with
    ``last_marker is None``. Terminal writes rescan the tail; the verdict is
    not rewritten.

    Attention headlines use the same own-signal predicate as the dead-path
    verdict (``parse_own_signal_attention_line`` inside ``_final_terminal_marker``).
    ``extract_markers`` / payload ``markers`` still list mid-tail BLOCKED as
    diagnostic vocabulary; they must not become the harvest/outbox headline.

    Remaining extract_markers consumers that still answer "was attention
    vocabulary seen?" rather than "did this worker escalate?": ACP
    early-cancel and IncrementalTailScanner diagnostic ``markers``.
    Death-cause (``_attention_marker_kind_in_text``) now goes through
    ``_final_terminal_marker_from_line`` and therefore the allowlist; it
    is evidence, not a harvest headline. Those leftover scrapes are not
    harvest/outbox.
    """
    harvested = _final_terminal_marker(
        tail,
        ignore_prefix_lines=ignore_prefix_lines,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
        full_file_fallback=True,
        recover_final_response=payload.get("worker_alive") is False,
        muse_output=muse_output,
    )
    if _is_headline_kind(harvested):
        return harvested
    if payload.get("worker_alive") is False:
        try:
            tail.stat()
        except FileNotFoundError:
            pass  # Recorded success can survive removal of its output file.
        else:
            # The completed-tail selector rejected the available evidence.
            # Diagnostic scrapes must not resurrect a quoted marker as mail.
            return None
    # Success-only fallbacks: a completed worker's COMPLETE/READY/RESULT may
    # sit behind extra summary. Attention is never taken from extract_markers.
    #
    # Every fallback carries the SAME identity check as the primary path above.
    # Without it these three scrapes accepted any success-kind marker in the
    # tail, so a COMPLETE naming a different dispatch became this worker's
    # headline and terminal mail delivered another worker's result. A reviewer
    # confirmed a marker the identity predicate had already REJECTED was
    # nevertheless harvested here (t-289). The rule is the one
    # _terminal_marker_matches_dispatch documents and the sibling
    # _recorded_terminal_success_marker already applies: a success marker must
    # carry this dispatch's id. When the caller has no expected id the
    # predicate stays permissive, so this narrows nothing that was legitimate.
    def _owned(candidate: object) -> bool:
        return _is_success_headline_kind(candidate) and _terminal_marker_matches_dispatch(
            candidate if isinstance(candidate, dict) else None,
            expected_dispatch_id,
        )

    for candidate in (payload.get("terminal_marker"), payload.get("last_marker")):
        if _owned(candidate):
            return candidate  # type: ignore[return-value]
    for marker in reversed(list(payload.get("markers") or [])):
        if _owned(marker):
            return marker
    markers, _size = extract_markers(
        tail, ignore_prefix_lines=ignore_prefix_lines, muse_output=muse_output
    )
    for marker in reversed(markers):
        if _owned(marker):
            return marker
    return None


def _recorded_terminal_success_marker(
    payload: dict,
    *,
    expected_dispatch_id: str | None = None,
) -> dict | None:
    """Return a schema-valid success marker already recorded by the watcher."""
    terminal_marker = payload.get("terminal_marker")
    if isinstance(terminal_marker, dict):
        candidates = (terminal_marker,)
    else:
        candidates = (payload.get("last_marker"),)
    for marker in candidates:
        if not isinstance(marker, dict) or marker.get("kind") not in SUCCESS_TERMINAL_MARKERS:
            continue
        try:
            line_no = int(marker.get("line") or 0)
        except (TypeError, ValueError):
            continue
        if line_no > 0 and _terminal_marker_matches_dispatch(
            marker, expected_dispatch_id
        ):
            return marker
    return None


def _advance_last_own_output_line(
    stripped: str,
    line_no: int,
    *,
    previous_stripped: str,
    last_output_line_no: int | None,
) -> tuple[int | None, str]:
    """Track the last non-empty worker line, skipping known harness trailers.

    Empty lines, ``hook: Stop`` / resume footers, and a ``tokens used`` count
    pair are not the worker keeping going. Any other non-empty line is.
    """
    if not stripped:
        return last_output_line_no, previous_stripped
    if HARNESS_TOKEN_COUNT_RE.fullmatch(stripped):
        if previous_stripped != "tokens used":
            last_output_line_no = line_no
    elif stripped != "tokens used" and not _is_harness_trailer_line(stripped):
        last_output_line_no = line_no
    return last_output_line_no, stripped


def _dead_path_terminal_from_line(
    line: str,
    line_no: int,
    *,
    kimi_output: bool,
    expected_dispatch_id: str | None,
) -> tuple[dict | None, bool]:
    """Parse one dead-path candidate.

    Success markers (COMPLETE/READY/RESULT) may use quote-prefixed renderer
    forms when dispatch identity is unavailable. A quote-prefixed,
    dispatch-bound success is treated as copied text. Attention uses the
    shared own-signal allowlist
    (``parse_own_signal_attention_line``) so ``> BLOCKED:``, ``- BLOCKED:``,
    and other relay forms cannot count as this worker's own escalation.

    Position (last own line, unfenced, not in a hunk) is the caller's job.
    """
    candidate = _final_terminal_marker_from_line(
        line,
        line_no,
        allow_prefixed_marker=True,
        allow_quote_prefix=True,
        allow_status_prefix=True,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
    )
    if not candidate:
        return None, False
    if (
        expected_dispatch_id
        and candidate.get("kind") not in goalflight_terminal.ATTENTION_MARKERS
        and line.strip().startswith("> ")
    ):
        # A quoted copy of a dispatch-bound sign-off is not this worker's
        # completion signal. Keep accepting generic quoted renderer forms
        # when no dispatch identity is available.
        return None, False
    return candidate, candidate.get("kind") in goalflight_terminal.ATTENTION_MARKERS


def _select_dead_path_terminal(
    last_success: dict | None,
    last_attention: dict | None,
    last_output_line_no: int | None,
    last_blocked: dict | None,
    last_completed: dict | None,
) -> dict | None:
    """Dead-path terminal: success may be anywhere; attention only as last own line.

    An attention marker normally terminalizes only as the worker's own terminal
    signal: the last non-empty non-trailer line, already parsed by the
    shared own-signal allowlist, and not fenced (the caller skipped fences
    for the candidate). Quoted / list-item / fenced / indented / mid-tail
    attention does not terminalize, except that BLOCKED outranks a later READY.

    Success markers still win from anywhere in the completed tail, including
    quote-prefixed forms, because a dead worker that signed off and then had
    a summary has finished. A later own-signal attention line outranks an
    earlier success (the worker stopped to escalate after previously signing
    off). READY may point to a blocker report; only a COMPLETE/RESULT after
    the latest BLOCKED resolves that stop, even with a later READY pointer.
    """
    if (
        last_attention
        and last_output_line_no is not None
        and last_attention.get("line") == last_output_line_no
    ):
        return last_attention
    if last_blocked and last_success and last_success.get("kind") == "READY":
        if last_completed and last_completed["line"] > last_blocked["line"]:
            return last_completed
        return last_blocked
    return last_success


def _scan_final_terminal_marker(
    lines: list[str],
    *,
    prompt_echo_lines: set[int],
    echo_anchor_found: bool,
    prompt_line_set: set[str],
    suppress_unfenced_prompt_markers: bool,
    ignore_fences: bool,
    kimi_output: bool = False,
    expected_dispatch_id: str | None = None,
    rendered_response: bool = False,
    rendered_response_start: int | set[int] | None = None,
) -> dict | None:
    rendered_response_starts = (
        rendered_response_start
        if isinstance(rendered_response_start, set)
        else ({rendered_response_start} if rendered_response_start is not None else set())
    )
    fence = goalflight_terminal.MarkdownFenceTracker()
    in_hunk = False
    last_success: dict | None = None
    last_attention: dict | None = None
    last_blocked: dict | None = None
    last_completed: dict | None = None
    last_output_line_no: int | None = None
    previous_stripped = ""
    before_fence = (None, None, None, None, False)
    for idx, line in enumerate(lines, start=1):
        if idx in rendered_response_starts:
            if fence.in_fence:
                last_success, last_attention, last_blocked, last_completed, in_hunk = before_fence
            fence = goalflight_terminal.MarkdownFenceTracker()
            in_hunk = False
            before_fence = (last_success, last_attention, last_blocked, last_completed, False)
            rendered_response = True
            echo_anchor_found = False
        stripped = line.strip()
        if idx - 1 in prompt_echo_lines:
            continue
        last_output_line_no, previous_stripped = _advance_last_own_output_line(
            stripped,
            idx,
            previous_stripped=previous_stripped,
            last_output_line_no=last_output_line_no,
        )
        fence_was_open = fence.in_fence
        if fence.consume_boundary(line):
            if fence.in_fence:
                before_fence = (last_success, last_attention, last_blocked, last_completed, in_hunk)
            else:
                # Even on the unmatched-fence retry, a CLOSED example remains
                # quoted. Only evidence in the final open fence may survive.
                last_success, last_attention, last_blocked, last_completed, in_hunk = before_fence
            continue
        marker_in_fence = fence_was_open or fence.in_fence
        if marker_in_fence and (not ignore_fences or rendered_response):
            continue
        if in_hunk:
            if line.startswith((" ", "+", "-", "\\")):
                continue
            in_hunk = False
        if HUNK_HEADER_RE.match(line):
            in_hunk = True
            continue
        candidate, is_attention = _dead_path_terminal_from_line(
            line,
            idx,
            kimi_output=kimi_output,
            expected_dispatch_id=expected_dispatch_id,
        )
        if candidate:
            if marker_in_fence and not _marker_survives_unbalanced_fence(candidate):
                continue
            prompt_candidate = stripped
            if kimi_output:
                # Compare Kimi's renderer-normalized marker to normalized prompt
                # lines; otherwise a bullet-prefixed prompt echo evades poison
                # suppression during worker-dead reconciliation.
                prompt_candidate = _strip_kimi_terminal_marker_prefix(prompt_candidate)
            if _is_unfenced_prompt_quoted_bare_marker(
                prompt_candidate,
                prompt_line_set=prompt_line_set,
                echo_anchor_found=echo_anchor_found,
                suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
            ):
                continue
            if is_attention:
                if candidate.get("kind") == "BLOCKED":
                    last_blocked = candidate
                if (
                    rendered_response
                    and line.startswith("!")
                    and expected_dispatch_id
                    and _payload_binds_to_dispatch(
                        candidate, expected_dispatch_id, require_terminated=True
                    )
                ):
                    # A dispatch-bound sign-off in the final rendered response
                    # survives its trailing summary, like a success sign-off.
                    last_success = candidate
                else:
                    last_attention = candidate
            else:
                last_success = candidate
                if candidate.get("kind") in {"COMPLETE", "RESULT"}:
                    last_completed = candidate
    return _select_dead_path_terminal(
        last_success, last_attention, last_output_line_no, last_blocked, last_completed
    )


def _iter_bounded_text_lines(handle, max_chars: int = STREAM_READ_CHUNK_CHARS):
    """Yield one capped prefix per physical line without unbounded readline.

    The boolean result marks a physical line whose remainder was discarded.
    Such a line can still update fence/diff state from its bounded prefix. A
    dispatch-bound marker is also decided from that prefix because marker kind
    and dispatch id are prefix-positioned; other oversized lines are rejected.
    """

    line_no = 0
    while True:
        prefix = handle.readline(max_chars)
        if not prefix:
            return
        line_no += 1
        oversized = False
        chunk = prefix
        while not chunk.endswith("\n"):
            chunk = handle.readline(max_chars)
            if not chunk:
                break
            oversized = True
        yield line_no, prefix.rstrip("\r\n"), oversized


def _stream_final_terminal_marker(
    path: Path,
    *,
    prompt_prefix: list[str],
    suppress_unfenced_prompt_markers: bool,
    ignore_fences: bool,
    kimi_output: bool,
    expected_dispatch_id: str,
    rendered_response_start: int | set[int] | None = None,
) -> tuple[dict | None, bool]:
    """Scan a completed tail from disk without materializing the whole file."""

    prompt_buffer_lines = PROMPT_ECHO_ANCHOR_SEARCH_LINES + len(prompt_prefix)
    rendered_response_starts = (
        rendered_response_start
        if isinstance(rendered_response_start, set)
        else ({rendered_response_start} if rendered_response_start is not None else set())
    )
    with path.open("r", encoding="utf-8", errors="replace") as handle:
        line_iter = iter(_iter_bounded_text_lines(handle))
        leading_records: list[tuple[int, str, bool]] = []
        for _ in range(prompt_buffer_lines):
            try:
                record = next(line_iter)
            except StopIteration:
                break
            leading_records.append(record)
        leading = [line for _line_no, line, _oversized in leading_records]
        prompt_echo_lines, echo_anchor_found, prompt_line_set = _prompt_echo_scan(
            leading,
            prompt_prefix,
        )

        fence = goalflight_terminal.MarkdownFenceTracker()
        in_hunk = False
        last_success: dict | None = None
        last_attention: dict | None = None
        last_blocked: dict | None = None
        last_completed: dict | None = None
        last_output_line_no: int | None = None
        previous_stripped = ""
        before_fence = (None, None, None, None, False)
        rendered_response = False
        prefix_unbalanced = False

        def consume(line: str, line_no: int, *, oversized: bool) -> None:
            nonlocal in_hunk, last_success, last_attention
            nonlocal last_blocked, last_completed
            nonlocal last_output_line_no, previous_stripped
            nonlocal before_fence
            nonlocal fence, rendered_response, echo_anchor_found, prefix_unbalanced
            if line_no in rendered_response_starts:
                prefix_unbalanced = fence.in_fence
                if fence.in_fence:
                    last_success, last_attention, last_blocked, last_completed, in_hunk = before_fence
                fence = goalflight_terminal.MarkdownFenceTracker()
                in_hunk = False
                before_fence = (last_success, last_attention, last_blocked, last_completed, False)
                rendered_response = True
                echo_anchor_found = False
            stripped = line.strip()
            if line_no - 1 in prompt_echo_lines:
                return
            last_output_line_no, previous_stripped = _advance_last_own_output_line(
                stripped,
                line_no,
                previous_stripped=previous_stripped,
                last_output_line_no=last_output_line_no,
            )
            fence_was_open = fence.in_fence
            if fence.consume_boundary(line):
                if fence.in_fence:
                    before_fence = (last_success, last_attention, last_blocked, last_completed, in_hunk)
                else:
                    last_success, last_attention, last_blocked, last_completed, in_hunk = before_fence
                return
            marker_in_fence = fence_was_open or fence.in_fence
            if marker_in_fence and (not ignore_fences or rendered_response):
                return
            if in_hunk:
                if line.startswith((" ", "+", "-", "\\")):
                    return
                in_hunk = False
            if HUNK_HEADER_RE.match(line):
                in_hunk = True
                return
            candidate, is_attention = _dead_path_terminal_from_line(
                line,
                line_no,
                kimi_output=kimi_output,
                expected_dispatch_id=expected_dispatch_id,
            )
            # An oversized prefix is trustworthy only when the dispatch-id
            # match is terminated by the normal separator grammar before the
            # cut. A prefix ending exactly at the id could continue with a
            # foreign suffix in discarded bytes and therefore never binds.
            if oversized and not _terminal_marker_matches_dispatch(
                candidate,
                expected_dispatch_id,
                require_terminated=True,
            ):
                return
            if not candidate:
                return
            if marker_in_fence and not _marker_survives_unbalanced_fence(candidate):
                return
            prompt_candidate = stripped
            if kimi_output:
                prompt_candidate = _strip_kimi_terminal_marker_prefix(prompt_candidate)
            if _is_unfenced_prompt_quoted_bare_marker(
                prompt_candidate,
                prompt_line_set=prompt_line_set,
                echo_anchor_found=echo_anchor_found,
                suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
            ):
                return
            if is_attention:
                if candidate.get("kind") == "BLOCKED":
                    last_blocked = candidate
                if (
                    rendered_response
                    and not oversized
                    and line.startswith("!")
                    and _payload_binds_to_dispatch(
                        candidate, expected_dispatch_id, require_terminated=True
                    )
                ):
                    last_success = candidate
                else:
                    last_attention = candidate
            else:
                last_success = candidate
                if candidate.get("kind") in {"COMPLETE", "RESULT"}:
                    last_completed = candidate

        records = itertools.chain(leading_records, line_iter)
        for line_no, line, oversized in records:
            if line_no not in rendered_response_starts:
                consume(line, line_no, oversized=oversized)
                continue
            # Each unverified candidate starts a possible response context.
            # Keep the usual bounded prompt-echo scan for each reset point.
            response_records = [(line_no, line, oversized)]
            response_records.extend(itertools.islice(records, max(0, prompt_buffer_lines - 1)))
            for offset, (
                response_line_no, _response_line, _response_oversized
            ) in enumerate(response_records):
                if response_line_no in rendered_response_starts:
                    echo_records = response_records[offset:offset + prompt_buffer_lines]
                    response_echoes, _anchor, _prompt_lines = _prompt_echo_scan(
                        [item[1] for item in echo_records], prompt_prefix
                    )
                    prompt_echo_lines.update(
                        response_line_no - 1 + idx for idx in response_echoes
                    )
            for response_line_no, response_line, response_oversized in response_records:
                consume(response_line, response_line_no, oversized=response_oversized)
    return (
        _select_dead_path_terminal(
            last_success, last_attention, last_output_line_no, last_blocked, last_completed
        ),
        prefix_unbalanced or fence.in_fence,
    )


def _full_file_terminal_marker(
    path: Path,
    *,
    prompt_prefix: list[str],
    suppress_unfenced_prompt_markers: bool,
    kimi_output: bool,
    expected_dispatch_id: str,
    rendered_response_start: int | set[int] | None = None,
) -> dict | None:
    terminal, fence_unbalanced = _stream_final_terminal_marker(
        path,
        prompt_prefix=prompt_prefix,
        suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
        ignore_fences=False,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
        rendered_response_start=rendered_response_start,
    )
    if not fence_unbalanced:
        return terminal
    fence_agnostic, _still_unbalanced = _stream_final_terminal_marker(
        path,
        prompt_prefix=prompt_prefix,
        suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
        ignore_fences=True,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
        rendered_response_start=rendered_response_start,
    )
    if fence_agnostic and (
        not terminal or fence_agnostic.get("line", -1) >= terminal.get("line", -1)
    ):
        return fence_agnostic
    return terminal


def _rendered_response_boundary(
    records,
    prompt_prefix: list[str],
    *,
    candidate_starts: list[int] | None = None,
    total_lines: list[int] | None = None,
) -> tuple[int, int] | None:
    """Locate an unquoted final renderer footer without losing large-tail context."""
    records = iter(records)
    leading = list(itertools.islice(
        records, PROMPT_ECHO_ANCHOR_SEARCH_LINES + len(prompt_prefix)
    ))
    echo_lines, _anchor, _prompt_lines = _prompt_echo_scan(
        [line for _number, line, _oversized in leading], prompt_prefix
    )
    footer_candidates: list[int] = []
    fenced_footer = None
    fenced_footer_eligible = False
    tool_fence = False
    fence = goalflight_terminal.MarkdownFenceTracker()
    response_fence = goalflight_terminal.MarkdownFenceTracker()
    previous = ""
    line_no = 0
    retained: deque[tuple[int, str, bool]] = deque()
    retained_bytes = 0
    for record in itertools.chain(leading, records):
        record_line_no, record_line, _record_oversized = record
        retained.append(record)
        retained_bytes += len(record_line.encode("utf-8")) + 1
        while retained and retained_bytes > 16 * 1024 * 1024:
            removed = retained.popleft()
            retained_bytes -= len(removed[1].encode("utf-8")) + 1
        line_no, line, oversized = record
        if line_no - 1 in echo_lines:
            previous = ""
            continue
        stripped = line.strip()
        response_quoted = fenced_footer is not None and (
            response_fence.consume_boundary(line) or response_fence.in_fence
        )
        if fence.consume_boundary(line):
            tool_fence = fence.in_fence and previous == "tool"
        elif (
            not oversized and previous == "tokens used"
            and HARNESS_TOKEN_COUNT_RE.fullmatch(stripped)
        ):
            if fence.in_fence:
                if not response_quoted:
                    fenced_footer = line_no
                    fenced_footer_eligible = not footer_candidates or tool_fence
                    response_fence = goalflight_terminal.MarkdownFenceTracker()
            elif not response_quoted:
                footer_candidates.append(line_no)
        previous = line.rstrip("\r\n") if not oversized else ""
    if fenced_footer is not None and fenced_footer_eligible and not response_fence.in_fence:
        # Interpret the suffix independently: a balanced response snippet may
        # use bare fences too. A lone closing delimiter from a quoted example
        # instead leaves this suffix unbalanced, so retain the global footer.
        footer_candidates.append(fenced_footer)
    if not footer_candidates:
        if total_lines is not None:
            total_lines.append(line_no)
        return None

    retained_lines = list(retained)
    first_retained_line = retained_lines[0][0]
    footer_candidates = [
        candidate for candidate in footer_candidates if candidate >= first_retained_line
    ]
    if candidate_starts is not None:
        candidate_starts.extend(sorted({candidate + 1 for candidate in footer_candidates}))
    if not footer_candidates:
        if total_lines is not None:
            total_lines.append(line_no)
        return None
    if total_lines is not None:
        total_lines.append(line_no)
    rendered_lines = [line for _number, line, _oversized in retained_lines]
    rendered_bytes = "\n".join(rendered_lines).encode("utf-8")
    offsets: dict[int, int] = {}
    rendered_offset = 0
    for record_line_no, rendered_line in zip(
        (number for number, _line, _oversized in retained_lines), rendered_lines
    ):
        rendered_offset += len(rendered_line.encode("utf-8")) + 1
        offsets[record_line_no] = rendered_offset

    def verified(candidate_line: int) -> bool:
        start = offsets[candidate_line]
        message = rendered_bytes[start:start + 64 * 1024]
        return bool(message and rendered_bytes.find(message, 0, start) >= 0)

    selected = goalflight_response_boundary.select_response_footer_candidate(
        sorted(set(footer_candidates)), verified
    )
    return (selected, line_no) if selected is not None else None


def _final_terminal_marker(
    path: Path,
    ignore_prefix_lines: list[str] | None = None,
    *,
    suppress_unfenced_prompt_markers: bool = True,
    kimi_output: bool = False,
    expected_dispatch_id: str | None = None,
    full_file_fallback: bool = False,
    recover_final_response: bool = False,
    muse_output: bool = False,
) -> dict | None:
    """Return the terminal marker from a completed post-prompt tail.

    Live detection remains last-line-only. This reconciliation scan is for the
    worker-dead path, after no more output can arrive.

    Success markers (COMPLETE/READY/RESULT) may appear anywhere in the
    completed tail, including quote-prefixed renderer forms. Attention
    markers (BLOCKED/USER-NEED/USER-CONFIRM/FAILED) normally terminalize only as the
    worker's own final signal: last non-empty non-trailer line matching
    ``parse_own_signal_attention_line``, unfenced. A same-worker BLOCKED also
    outranks a later READY unless a COMPLETE/RESULT after that BLOCKED resolves
    it. Quoted, list-item, fenced, indented, or other mid-tail attention does
    not stop the dispatch.

    Confirmed-dead callers may recover the final rendered response after a
    Codex ``tokens used`` / count footer. That response has its own Markdown
    context: an unmatched fence in earlier tool output cannot quote it. Only
    own sigiled, dispatch-bound attention gains trailing-summary tolerance;
    prompt, quote and response-local fence exclusions still apply.
    """
    if not path.exists():
        return None
    if muse_output:
        text = goalflight_terminal.muse_completed_text_from_tail(path)
        if text is None:
            return None
        lines = text.splitlines()
        prompt_prefix = ignore_prefix_lines or []
        prompt_echo_lines, echo_anchor_found, prompt_line_set = _prompt_echo_scan(
            lines, prompt_prefix
        )
        terminal = _scan_final_terminal_marker(
            lines,
            prompt_echo_lines=prompt_echo_lines,
            echo_anchor_found=echo_anchor_found,
            prompt_line_set=prompt_line_set,
            suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
            ignore_fences=False,
            kimi_output=kimi_output,
            expected_dispatch_id=expected_dispatch_id,
        )
        return terminal
    size = path.stat().st_size
    start = max(0, size - 10 * 1024 * 1024)
    prompt_prefix = ignore_prefix_lines or []
    with path.open("rb") as f:
        f.seek(start)
        text = f.read().decode(errors="replace")
    lines = text.splitlines()
    response_start: int | set[int] | None = None
    unverified_response_starts: set[int] = set()
    boundary_verified = False
    if recover_final_response and expected_dispatch_id:
        candidate_starts: list[int] = []
        total_lines: list[int] = []
        if start > 0:
            with path.open("r", encoding="utf-8", errors="replace") as handle:
                boundary = _rendered_response_boundary(
                    _iter_bounded_text_lines(handle), prompt_prefix,
                    candidate_starts=candidate_starts,
                    total_lines=total_lines,
                )
        else:
            boundary = _rendered_response_boundary(
                ((idx, line, False) for idx, line in enumerate(lines, 1)),
                prompt_prefix,
                candidate_starts=candidate_starts,
                total_lines=total_lines,
            )
        if boundary:
            response_start = boundary[0] + 1
            boundary_verified = True
        elif len(candidate_starts) > 1:
            line_offset = (total_lines[0] if total_lines else len(lines)) - len(lines)
            unverified_response_starts = {
                line_no for line_no in candidate_starts if line_no > line_offset
            }
            if len(unverified_response_starts) > 1:
                response_start = {
                    line_no - line_offset for line_no in unverified_response_starts
                }
    if full_file_fallback and start > 0 and expected_dispatch_id:
        # Every bounded candidate can have lost fence or physical-line context,
        # including COMPLETE/RESULT. Select once with full context restored.
        return _full_file_terminal_marker(
            path,
            prompt_prefix=prompt_prefix,
            suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
            kimi_output=kimi_output,
            expected_dispatch_id=expected_dispatch_id,
            rendered_response_start=(
                boundary[0] + 1 if boundary_verified
                else unverified_response_starts or None
            ),
        )
    if response_start is not None and boundary_verified and start > 0:
        response_start = max(1, response_start - (boundary[1] - len(lines)))
    prompt_echo_lines, echo_anchor_found, prompt_line_set = _prompt_echo_scan(lines, prompt_prefix)
    if response_start is not None:
        response_starts = response_start if isinstance(response_start, set) else {response_start}
        for response_line in response_starts:
            response_echoes, _anchor, _prompt_lines = _prompt_echo_scan(
                lines[response_line - 1:], prompt_prefix
            )
            prompt_echo_lines.update(response_line - 1 + idx for idx in response_echoes)
    terminal = _scan_final_terminal_marker(
        lines,
        prompt_echo_lines=prompt_echo_lines,
        echo_anchor_found=echo_anchor_found,
        prompt_line_set=prompt_line_set,
        suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
        ignore_fences=False,
        kimi_output=kimi_output,
        expected_dispatch_id=expected_dispatch_id,
        rendered_response_start=response_start,
    )
    if (boundary_verified and response_start is not None) or (
        not recover_final_response and _fence_state_unbalanced(lines, prompt_echo_lines)
    ):
        fence_agnostic_terminal = _scan_final_terminal_marker(
            lines,
            prompt_echo_lines=prompt_echo_lines,
            echo_anchor_found=echo_anchor_found,
            prompt_line_set=prompt_line_set,
            suppress_unfenced_prompt_markers=suppress_unfenced_prompt_markers,
            ignore_fences=True,
            kimi_output=kimi_output,
            expected_dispatch_id=expected_dispatch_id,
            rendered_response_start=response_start,
        )
        if fence_agnostic_terminal and (
            not terminal
            or fence_agnostic_terminal.get("line", -1) >= terminal.get("line", -1)
        ):
            terminal = fence_agnostic_terminal
    return terminal


def _terminal_marker_from_ignored_prompt(
    path: Path,
    marker: object,
    ignore_prefix_lines: list[str] | None,
) -> bool:
    if not isinstance(marker, dict) or not ignore_prefix_lines:
        return False
    try:
        line_no = int(marker.get("line") or 0)
    except (TypeError, ValueError):
        return False
    if line_no <= 0 or not path.exists():
        return False
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return False
    prompt_echo_lines, _echo_anchor_found, prompt_line_set = _prompt_echo_scan(lines, ignore_prefix_lines)
    line_idx = line_no - 1
    if line_idx in prompt_echo_lines:
        return True
    if 0 <= line_idx < len(lines) and lines[line_idx].strip() in prompt_line_set:
        return True
    return False


def _prompt_file_signature(stat_result: os.stat_result) -> tuple[int, int, int]:
    return (stat_result.st_mtime_ns, stat_result.st_size, stat_result.st_ino)


def _read_prompt_exclusion_snapshot(
    path: Path,
) -> tuple[list[str], tuple[int, int, int]] | None:
    """Read exclusions and replacement signature from one opened sidecar."""

    try:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            lines = [line.strip() for line in handle.read().splitlines()]
            opened = os.fstat(handle.fileno())
    except OSError:
        return None
    return lines, _prompt_file_signature(opened)


def _prompt_reload_due(
    current_signature: tuple[int, int, int] | None,
    loaded_signature: tuple[int, int, int] | None,
    *,
    last_reload_at: float | None,
    now: float,
    poll_secs: float,
) -> bool:
    if current_signature is None or current_signature == loaded_signature:
        return False
    interval = max(0.0, poll_secs)
    return last_reload_at is None or now - last_reload_at >= interval - 1e-9


def _prompt_provenance_matches_loaded_snapshot(
    current_signature: tuple[int, int, int] | None,
    loaded_signature: tuple[int, int, int] | None,
    snapshot_available: bool,
) -> bool:
    """Trust prompt exclusions only while they describe the current sidecar."""

    return bool(
        snapshot_available
        and current_signature is not None
        and current_signature == loaded_signature
    )


def _discarded_terminal_candidate_matches(
    evidence: dict | None,
    marker: dict | None,
    observed_offset: int | None,
) -> bool:
    if not evidence or not marker or observed_offset is None:
        return False
    try:
        vetoed_offset = int(evidence.get("offset"))
    except (TypeError, ValueError):
        return False
    return evidence.get("marker") == marker and vetoed_offset == observed_offset


def _dispatch_record_is_nonterminal(dispatch_id: str) -> bool | None:
    """True = live nonterminal, False = terminal or absent, None = could not tell.

    Unreadable ledger is not "retired". ``except OSError: return False`` licensed
    the watcher to exit while a running row sat behind a chmod-000 parent.
    """
    try:
        path = goalflight_ledger.record_path(dispatch_id, create=False)
    except OSError:
        return None
    presence = goalflight_fs.path_presence(path)
    if presence == "absent":
        return False
    if presence == "unknown":
        return None
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None
    if not isinstance(record, dict):
        return None
    state = record.get("state")
    terminal = record.get("terminal_state") or goalflight_ledger.terminal_state_for(
        state,
        record.get("reason") or record.get("error"),
    )
    return terminal == "unknown" and not goalflight_dispatch_states.is_terminal_state(
        state
    )


def _main_impl() -> int:
    global _ACTIVE_WORKER_PROCESS_PROBE
    _redact_log_streams()
    parser = argparse.ArgumentParser(description="goal-flight compact log watcher")
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--tail", required=True)
    parser.add_argument("--status-json", required=True)
    parser.add_argument(
        "--dispatch-id",
        required=True,
        help="Expected dispatch identity; terminal evidence for any other id is ignored.",
    )
    parser.add_argument("--project-root")
    parser.add_argument(
        "--worker-cwd",
        help=(
            "Dispatch working directory (effective -C). The stall tree-leg "
            "scans this when it is distinct from --project-root; a root-rooted "
            "cwd is indeterminate."
        ),
    )
    parser.add_argument("--task-ids")
    parser.add_argument("--agent", default="unknown")
    parser.add_argument("--poll-secs", type=float, default=2.0)
    parser.add_argument(
        "--max-idle-secs",
        type=float,
        default=900.0,
        help=(
            "Backstop for a wedged worker, NOT a liveness test. Reaching it does "
            "not kill the worker: this records the verdict and exits while the "
            "process keeps running, so a short value abandons live workers rather "
            "than ending them. Controllers wake on delivered events, so a generous "
            "value costs no latency."
        ),
    )
    parser.add_argument(
        "--wedge-idle-secs",
        type=float,
        default=DEFAULT_WEDGE_IDLE_SECS,
        help=(
            "Tail-idle probation before a worker joins the expensive watchlist "
            "(tree-write count, CPU-seconds delta, provider socket). Default "
            f"is {int(DEFAULT_WEDGE_IDLE_SECS)}s, above p99 of successful grok "
            "max-idle. Detection only: never kills. 0 disables."
        ),
    )
    parser.add_argument(
        "--liveness-indeterminate-secs",
        type=float,
        default=None,
        help=(
            "Give-up bound for an event-silent worker whose activity probes "
            "remain unavailable. Unknown never counts as idle, but is bounded; "
            "positive CPU, descendants, or worktree writes remain live. Default "
            "is max(--max-idle-secs, 7200). Reaching the bound terminates the "
            "unresolved worker scope, releases its managed capacity lease, and "
            "records liveness_indeterminate, not idle_timeout."
        ),
    )
    parser.add_argument("--cpu-epsilon", type=float, default=0.1)
    parser.add_argument(
        "--trace-long-running-secs",
        type=float,
        default=TRACE_LONG_RUNNING_SECS,
        help="Active-trace runtime before a non-terminal long_running notice.",
    )
    parser.add_argument(
        "--trace-review-secs",
        type=float,
        default=TRACE_REVIEW_SECS,
        help="Active-trace absolute runtime before long_running_review (never auto-kills).",
    )
    parser.add_argument("--pgid", type=int)
    parser.add_argument("--controller-pid", type=int)
    parser.add_argument("--controller-session-id")
    parser.add_argument("--controller-label")
    parser.add_argument("--detached", action="store_true",
                        help="Ignore controller-beacon liveness; worker pid identity is authoritative.")
    parser.add_argument(
        "--codex-dispatch-home-resolved",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument("--codex-dispatch-home", help=argparse.SUPPRESS)
    parser.add_argument("--codex-session-id", help=argparse.SUPPRESS)
    parser.add_argument("--engine-session-id", help=argparse.SUPPRESS)
    parser.add_argument("--resume-mode", help=argparse.SUPPRESS)
    parser.add_argument("--codex-home-owner-dispatch-id", help=argparse.SUPPRESS)
    parser.add_argument("--lock-holder", choices=("native", "wrapper"), help=argparse.SUPPRESS)
    parser.add_argument("--parent-dispatch-id", help=argparse.SUPPRESS)
    parser.add_argument("--worker-identity-json",
                        help="Process identity token captured at spawn; prevents PID-reuse false liveness.")
    parser.add_argument("--ignore-prompt-file",
                        help="Ignore marker lines appearing verbatim in this prompt file, so a worker's "
                             "echoed prompt can't trip the watcher on its own 'end with COMPLETE:' instruction.")
    parser.add_argument("--stay-after-terminal", action="store_true",
                        help="After a terminal marker, keep watching until the worker exits or this watcher is stopped.")
    args = parser.parse_args()

    tail = Path(args.tail)
    status_path = Path(args.status_json)
    status_presence = goalflight_fs.path_presence(status_path)
    status_existed_at_startup = status_presence == "present"

    controller_session_id = args.controller_session_id
    controller_pid = args.controller_pid
    controller_label = args.controller_label
    if not controller_session_id or controller_pid is None:
        controller_session_id = None
        controller_pid = None
        controller_label = None

    ignore_prefix_lines: list[str] = []
    ignore_prompt_path: Path | None = None
    ignore_prompt_signature: tuple[int, int, int] | None = None
    prompt_snapshot_available = False
    prompt_provenance_available = False
    prompt_snapshot_needs_retry = False
    dispatch_record_nonterminal_at_startup = False
    if args.ignore_prompt_file:
        ignore_prompt_path = Path(args.ignore_prompt_file)
        prompt_snapshot = _read_prompt_exclusion_snapshot(ignore_prompt_path)
        if prompt_snapshot is not None:
            ignore_prefix_lines, ignore_prompt_signature = prompt_snapshot
            prompt_snapshot_available = any(
                line.strip() for line in ignore_prefix_lines
            )
            prompt_provenance_available = prompt_snapshot_available
        else:
            prompt_snapshot_needs_retry = True
        dispatch_record_nonterminal_at_startup = _dispatch_record_is_nonterminal(
            args.dispatch_id
        )
        prompt_presence = goalflight_fs.path_presence(ignore_prompt_path)
        sidecar_indeterminate = (
            prompt_presence == "unknown"
            or status_presence == "unknown"
            or dispatch_record_nonterminal_at_startup is None
        )
        if sidecar_indeterminate or dispatch_record_nonterminal_at_startup is True:
            # Live or unreadable ledger: absent-looking sidecars are not
            # permission to retire. exists() is False for a child of an
            # unsearchable parent; consult presence + ledger first.
            pass
        elif prompt_presence == "absent" and not status_existed_at_startup:
            print(
                "goalflight_watch: dispatch retired; prompt sidecar and status "
                f"are absent for {args.dispatch_id}",
                flush=True,
            )
            return 0
        elif not status_existed_at_startup:
            print(
                "goalflight_watch: dispatch retired; status is absent without "
                f"a non-terminal record for {args.dispatch_id}",
                flush=True,
            )
            return 0
    expected_identity = _load_identity(args.worker_identity_json)
    if expected_identity is None:
        # Direct legacy callers may omit the launcher's identity token. Pin the
        # identity observed at watcher startup so the later outer-wall cleanup
        # cannot signal a PID that was reused during the watch.
        expected_identity = _lightweight_process_identity(args.pid)
    worker_process_probe = _WorkerProcessProbe(args.pid, expected_identity)
    _ACTIVE_WORKER_PROCESS_PROBE = worker_process_probe

    def release_worker_probe() -> None:
        global _ACTIVE_WORKER_PROCESS_PROBE
        worker_process_probe.close()
        if _ACTIVE_WORKER_PROCESS_PROBE is worker_process_probe:
            _ACTIVE_WORKER_PROCESS_PROBE = None

    atexit.register(release_worker_probe)
    task_ids = _split_task_ids(args.task_ids)
    task_project_root = goalflight_task.resolve_project_root(args.project_root)
    if args.project_root:
        # A detached watcher may outlive the dispatcher's cwd. Mail validation
        # must use this dispatch target, not an unrelated launcher directory.
        os.environ["GOALFLIGHT_PROJECT_ROOT"] = str(task_project_root)

    effective_account = _trace_ledger_account(args.dispatch_id)
    codex_home = (
        Path(args.codex_dispatch_home).expanduser()
        if args.codex_dispatch_home
        else None
    )
    resume_engine = goalflight_engine_sessions.resume_engine(args.agent)
    engine_session_id = goalflight_engine_sessions.valid_session_id(
        resume_engine, getattr(args, "engine_session_id", None)
    )
    codex_session_id = goalflight_codex_sessions.valid_session_id(
        args.codex_session_id
    )
    if resume_engine == "codex" and engine_session_id and not codex_session_id:
        codex_session_id = engine_session_id
    if engine_session_id is None and codex_session_id is not None:
        engine_session_id = codex_session_id
    engine_session_recorded = engine_session_id is not None
    codex_session_recorded = False
    if goalflight_compat.is_windows():
        payload = {
            "schema": "goalflight.status.v1",
            "dispatch_id": args.dispatch_id,
            "agent": args.agent,
            "worker_pid": args.pid,
            "detached": bool(args.detached),
            "controller_session_id": controller_session_id,
            "controller_pid": controller_pid,
            "controller_label": controller_label,
            "lock_holder": args.lock_holder,
            "state": "blocked_windows_dispatch",
            "reason": goalflight_compat.windows_watcher_skip(),
            "tail_path": str(tail),
            "updated_at": int(time.time()),
        }
        if effective_account:
            payload["effective_account"] = effective_account
        if args.codex_home_owner_dispatch_id:
            payload["codex_home_owner_dispatch_id"] = (
                args.codex_home_owner_dispatch_id
            )
        for key in (
            "attempt_id",
            "model",
            "reasoning_effort",
            "prelaunch_failure",
            "worker_cwd",
            "worktree_path",
            "worktree_seat",
            "worktree_branch",
            "worktree_head",
            "worktree_keep_ref",
            "worktree_quarantine_ref",
        ):
            if isinstance(dispatch_record, dict) and dispatch_record.get(key):
                payload[key] = dispatch_record[key]
        if args.parent_dispatch_id:
            payload["parent_dispatch_id"] = args.parent_dispatch_id
        if args.resume_mode:
            payload["resume_mode"] = args.resume_mode
        if engine_session_id is not None:
            payload["engine_session_id"] = engine_session_id
        if codex_session_id is not None:
            payload["codex_session_id"] = codex_session_id
        if codex_home is not None:
            payload["codex_home"] = str(codex_home)
        write_status(status_path, payload)
        print(json.dumps({"state": payload["state"], "reason": payload["reason"], "status_path": str(status_path)}, sort_keys=True))
        release_worker_probe()
        return 4
    tail_scanner = IncrementalTailScanner(
        tail,
        ignore_prefix_lines,
        expected_dispatch_id=args.dispatch_id,
        muse_output=args.agent == "muse",
    )
    steer_mailbox = goalflight_steer_mailbox.steer_file(args.dispatch_id)
    question_outbox_dir = goalflight_dispatch_paths.worker_question_outbox_dir(
        args.dispatch_id,
        dispatch_dir=steer_mailbox.parent,
    )
    last_size = -1
    watcher_started_epoch = _trace_ledger_started_epoch(args.dispatch_id) or time.time()
    trace_liveness = TraceLiveness(
        dispatch_id=args.dispatch_id,
        worker_pid=args.pid,
        effective_account=effective_account,
        cached_path=_cached_trace_path(status_path),
        engine=resume_engine,
        engine_session_id=engine_session_id,
        # The LEDGER's dispatch start, deliberately not watcher_started_epoch's
        # `or time.time()` fallback. The bound may only be applied when we
        # actually know when this dispatch began; substituting "now" would
        # reject a trace the worker wrote moments before the watcher attached,
        # which is a false DEATH -- the failure this channel exists to prevent.
        # Unknown start => no bound, and the weaker recency test still applies.
        started_epoch=_trace_ledger_started_epoch(args.dispatch_id),
        # args.worker_cwd, not tree_leg: the tree leg is resolved further down
        # this function, and reaching forward for it raised UnboundLocalError
        # on every watcher start. Both derive from the same input anyway.
        worker_cwd=getattr(args, "worker_cwd", None),
    )
    # Idle accounting uses the sleep-excluding clock (active_monotonic):
    # macOS CLOCK_UPTIME_RAW / Linux CLOCK_MONOTONIC freeze across system
    # sleep, so a lid-close suspend does NOT count as worker idle time —
    # wall-clock deltas here produced phantom idle_timeout kills on wake
    # (same class as watch-dispatch-tail.sh's suspend-gap fix, 2026-06-09).
    # time.time() remains for epoch display fields and the deliberate wall-clock
    # controller-attention thresholds; it never drives idle termination.
    last_change = active_monotonic()
    terminal = None
    markers: list[dict] = []
    exit_reason = "unknown"
    exit_code = 1
    wedge_streak = 0
    indeterminate_streak = 0
    post_terminal_quiet_streak = 0
    idle_tree_probe = _ThrottledProbe(_probe_interval_for(args.max_idle_secs))
    wedge_window_s = float(
        getattr(args, "wedge_idle_secs", DEFAULT_WEDGE_IDLE_SECS) or 0.0
    )
    wedge_tree_probe = _ThrottledProbe(_probe_interval_for(wedge_window_s))
    wedge_socket_probe = _ThrottledProbe(_probe_interval_for(wedge_window_s))
    tracked_worker_pgid = args.pgid or process_group_id(args.pid)
    pgid = tracked_worker_pgid or args.pid
    prior_status = _read_json_object(status_path) if status_existed_at_startup else None
    # Treat an existing sidecar as the last published snapshot. The first
    # loop still publishes a real state transition (for example, starting ->
    # running), but an attached quiet watcher does not rewrite an unchanged
    # sidecar merely to refresh a heartbeat timestamp.
    last_payload = dict(prior_status) if isinstance(prior_status, dict) else None
    try:
        worker_rss_ceiling_mb = goalflight_capacity.worker_rss_ceiling_mb()
        worker_rss_config_error = None
    except Exception as exc:
        worker_rss_ceiling_mb = None
        worker_rss_config_error = f"{type(exc).__name__}: {exc}"
    prior_memory_event = (
        prior_status.get("worker_rss_event")
        if isinstance(prior_status, dict)
        else None
    )
    prior_memory_unresolved_event = (
        prior_status.get("worker_rss_unresolved_event")
        if isinstance(prior_status, dict)
        else None
    )
    has_prior_memory_event = isinstance(prior_memory_event, dict) or isinstance(
        prior_memory_unresolved_event, dict
    )
    try:
        prior_memory_event_count = (
            prior_status.get("worker_rss_event_count")
            if isinstance(prior_status, dict)
            else None
        )
        if isinstance(prior_memory_event_count, bool):
            raise ValueError("boolean event count")
        worker_rss_event_count = (
            max(0, int(prior_memory_event_count))
            if prior_memory_event_count is not None
            else int(has_prior_memory_event)
        )
    except (TypeError, ValueError, OverflowError):
        worker_rss_event_count = int(has_prior_memory_event)
    worker_rss_event = None
    worker_rss_unresolved_event = None
    if isinstance(prior_memory_event, dict):
        if str(prior_memory_event.get("verdict", "")).endswith("_terminated"):
            worker_rss_event = dict(prior_memory_event)
        else:
            worker_rss_unresolved_event = dict(prior_memory_event)
    if isinstance(prior_memory_unresolved_event, dict):
        worker_rss_unresolved_event = dict(prior_memory_unresolved_event)
    prior_last_offender = (
        prior_status.get("worker_rss_last_offender")
        if isinstance(prior_status, dict)
        else None
    )
    worker_rss_last_offender = None
    for prior_event in (
        prior_last_offender,
        prior_memory_unresolved_event,
        prior_memory_event,
    ):
        if isinstance(prior_event, dict):
            worker_rss_last_offender = dict(prior_event)
            break
    try:
        worker_rss_peak_kb = max(
            0,
            int(float(prior_status.get("worker_rss_peak_mb", 0.0)) * 1024)
            if isinstance(prior_status, dict)
            else 0,
        )
    except (TypeError, ValueError, OverflowError):
        worker_rss_peak_kb = 0
    worker_rss_probe_error = worker_rss_config_error
    last_worker_rss_probe_error = worker_rss_probe_error
    # Count consecutive breaches per process generation. A single counter for
    # the largest row lets two alternating offenders reset each other forever.
    rss_offender_samples: dict[tuple[int, str], int] = {}
    rss_termination_failures: dict[tuple[int, str], int] = {}
    rss_offender_cooldowns: dict[tuple[int, str], int] = {}
    next_memory_sample_at = active_monotonic()
    scratch_soft_budget_bytes, scratch_hard_budget_bytes = _scratch_budget_limits()
    scratch_next_steer_bytes = scratch_soft_budget_bytes
    next_scratch_sample_at = active_monotonic()
    dispatch_record = _load_dispatch_record(args.dispatch_id)
    tree_leg = resolve_wedge_tree_leg(
        dispatch_record,
        project_root=getattr(args, "project_root", None),
        worker_cwd=getattr(args, "worker_cwd", None),
        status=prior_status,
    )
    tree_root = tree_leg.get("scan_root")
    tree_monitor = _LazyTreeMonitor(
        tree_root
        if tree_leg.get("kind") == WEDGE_TREE_LEG_WORKER_CWD and isinstance(tree_root, Path)
        else None
    )
    restored_watch = load_wedge_watch_state(prior_status)
    prev_cputime_sample: dict[int, float] | None = restored_watch["cputime_sample"]
    prev_cputime_at_epoch: float | None = restored_watch["cputime_sampled_at"]
    prev_cputime_at_mono: float | None = None
    candidate_announced_at: float | None = restored_watch["candidate_announced_at"]
    watchlisted_at_epoch: float | None = restored_watch.get("watchlisted_at")
    last_observe_epoch: float | None = restored_watch.get("last_observe_epoch")
    last_wedge_verdict: str | None = restored_watch.get("last_verdict")
    previously_wedged = candidate_announced_at is not None or (
        isinstance(prior_status, dict)
        and prior_status.get("state") in {WORKER_STALLED_CANDIDATE_STATE, "worker_wedged"}
    )
    tail_size_samples: deque[tuple[float, int]] = deque()
    pgid = args.pgid or process_group_id(args.pid) or args.pid
    thresholds = LivenessThresholds(idle_timeout_s=args.max_idle_secs, cpu_epsilon_pct=args.cpu_epsilon)
    terminal_seen: dict | None = None
    terminal_seen_at: float | None = None
    terminal_seen_size: int | None = None
    last_discarded_terminal_evidence: dict | None = None
    cached_worker_wait: dict | None = None
    disproved_worker_wait_ids: set[str] = set()
    final_status_written = False
    terminal_seat_sweep_attempted = False
    working_breadcrumb_written = False
    dispatch_retired = False
    pending_signal: int | None = None
    last_prompt_reload_at: float | None = None
    status_recreation_authorized_at_startup = (
        not status_existed_at_startup
        and dispatch_record_nonterminal_at_startup
    )

    def status_write_allowed() -> bool | None:
        """False refuses recreation; None preserves an unreadable-ledger unknown."""

        if status_path.exists() or ignore_prompt_path is None:
            return True
        if not status_existed_at_startup:
            return status_recreation_authorized_at_startup
        if ignore_prompt_path.exists():
            return True
        return _dispatch_record_is_nonterminal(args.dispatch_id)

    def append_task_breadcrumb(state: str, payload: dict) -> dict | None:
        if not task_ids:
            return None
        if _dispatch_is_superseded(args.dispatch_id):
            # A late terminal marker from an abandoned worker is historical
            # evidence only; do not project it into worker-finished status.
            return None
        try:
            store = goalflight_task.TaskStore(task_project_root)
            marker = payload.get("terminal_marker") or payload.get("last_marker")
            breadcrumb = {
                "dispatch_id": args.dispatch_id,
                "state": state,
                "ts": goalflight_task.utc_now(),
                "marker": marker,
                "agent": args.agent,
                "worker_pid": payload.get("worker_pid"),
                "status_path": str(status_path),
                "last_worker_state": _status_snapshot(payload),
            }
            store.append_dispatch_breadcrumbs(task_ids, breadcrumb, actor="watcher")
            return None
        except Exception as exc:  # task store errors must be durable in status.
            return {"type": type(exc).__name__, "message": str(exc)}

    def write_payload(payload: dict, *, reason: str | None = None, terminal_write: bool = False) -> dict | None:
        nonlocal codex_session_id, codex_session_recorded
        nonlocal engine_session_id, engine_session_recorded
        nonlocal last_payload, final_status_written, working_breadcrumb_written
        nonlocal terminal_seat_sweep_attempted
        nonlocal dispatch_retired
        if status_write_allowed() is False:
            # Unknown is safe-to-keep: retiring requires affirmative evidence
            # that the dispatch record is absent or terminal.
            dispatch_retired = True
            final_status_written = True
            return {"type": "DispatchRetired", "message": "status recreation refused"}
        if effective_account:
            payload["effective_account"] = effective_account
        payload["controller_session_id"] = controller_session_id
        payload["controller_pid"] = controller_pid
        payload["controller_label"] = controller_label
        if args.lock_holder:
            payload["lock_holder"] = args.lock_holder
        if codex_home is not None:
            payload["codex_home"] = str(codex_home)
            if codex_session_id is None:
                canonical_home = goalflight_codex_sessions.canonical_account_home(
                    effective_account
                )
                if canonical_home is not None and codex_home == canonical_home:
                    codex_session_id = goalflight_codex_sessions.session_id_from_tail(
                        codex_home, tail
                    )
                else:
                    codex_session_id = goalflight_codex_sessions.discover_session_id(
                        codex_home
                    )
        if codex_session_id is not None:
            payload["codex_session_id"] = codex_session_id
            if engine_session_id is None:
                engine_session_id = codex_session_id
            if not codex_session_recorded and args.dispatch_id:
                try:
                    goalflight_ledger.record_codex_session_id(
                        args.dispatch_id, codex_session_id
                    )
                    codex_session_recorded = True
                    engine_session_recorded = True
                except Exception as exc:
                    payload["codex_session_record_error"] = {
                        "type": type(exc).__name__,
                        "message": str(exc),
                    }
        if engine_session_id is None and resume_engine in {"moonshot", "grok", "cursor"}:
            # The WORKER's own cwd, not the project root. Every engine here
            # keys its session store by the directory the worker ran in, and
            # for a seat dispatch that is the worktree. Passing the project
            # root makes the harvester look somewhere the session never was,
            # so a pooled-worktree worker loses its resumable handle after a
            # mid-task death. Fixed for cursor first and left unfixed for the
            # others; a reviewer caught the half that was missed (t-288).
            worker_cwd = getattr(args, "worker_cwd", None)
            work_dir = (
                Path(worker_cwd)
                if worker_cwd
                else (
                    Path(args.project_root)
                    if getattr(args, "project_root", None)
                    else Path.cwd()
                )
            )
            if resume_engine == "moonshot":
                # A pooled seat indexes every past session for this cwd, so an
                # unbounded harvest sees several and refuses to guess. Bound it
                # to this dispatch's start, minus a couple of seconds of clock
                # skew so a session stamped just before the record still counts.
                # Tail birth is the same fallback cursor uses when the ledger
                # has no start.
                started_at = _trace_ledger_started_epoch(args.dispatch_id)
                if started_at is None:
                    try:
                        tail_stat = Path(tail).stat()
                        started_at = getattr(
                            tail_stat, "st_birthtime", tail_stat.st_ctime
                        )
                    except OSError:
                        started_at = None
                if started_at is not None:
                    started_at -= 2.0
                engine_session_id = (
                    goalflight_engine_sessions.harvest_kimi_session_id(
                        Path.home(), work_dir, after_mtime=started_at
                    )
                )
                if engine_session_id is None:
                    try:
                        for line in Path(tail).read_text(
                            encoding="utf-8", errors="replace"
                        ).splitlines()[-80:]:
                            raw = goalflight_engine_sessions.parse_resume_footer_handle(
                                line
                            )
                            engine_session_id = (
                                goalflight_engine_sessions.valid_session_id(
                                    "moonshot", raw
                                )
                            )
                            if engine_session_id is not None:
                                break
                    except OSError:
                        pass
            elif resume_engine == "grok":
                engine_session_id = (
                    goalflight_engine_sessions.harvest_grok_session_id(
                        Path.home(), work_dir
                    )
                )
            elif resume_engine == "cursor":
                # Cursor keys its transcript tree by the worker's OWN cwd, which
                # for a seat dispatch is the worktree, not the project root.
                # Measured 2026-09-06: the dispatch wrote under
                # ...-worktrees-goal-flight-s-1 while a project-root-keyed
                # lookup found an unrelated directory of older sessions -- so
                # this harvested nothing, and a project root that happened to
                # hold one stale session would have been WORSE than nothing.
                # Bound the search to this dispatch's own run. Worktree seats
                # are pooled, so the seat's transcript directory accumulates one
                # entry per dispatch that ever used it; unbounded, the harvest
                # would see several and correctly refuse to guess.
                #
                # The tail is created at launch, so its BIRTH is this run's
                # start -- and st_ctime is not that. ctime is the last inode
                # change, and the tail is appended to for the whole run, so it
                # tracks the END of the run instead. Measured 2026-09-06 on a
                # live dispatch: st_ctime 11:20:01 against a transcript written
                # at 11:20:00, so the window opened one second after the thing
                # it was meant to admit and harvested nothing. st_birthtime is
                # the real creation time (11:19:24 for that same run); it is
                # absent on Linux, where ctime is the closest available stand-in
                # and is only ever too late by the length of the run.
                try:
                    tail_stat = Path(tail).stat()
                    started_at = getattr(
                        tail_stat, "st_birthtime", tail_stat.st_ctime
                    )
                except OSError:
                    started_at = None
                engine_session_id = (
                    goalflight_engine_sessions.harvest_cursor_session_id(
                        Path.home(), work_dir, after_mtime=started_at
                    )
                )
        if engine_session_id is not None:
            payload["engine_session_id"] = engine_session_id
            if resume_engine in {"grok", "cursor", "moonshot", "muse"} and (
                engine_session_id != trace_liveness.engine_session_id
            ):
                trace_liveness.set_engine_session_id(engine_session_id)
                for key in ("trace_path", "trace_mtime", "trace_active", "trace_root_keyed_by"):
                    payload.pop(key, None)
                payload.update(trace_liveness.sample(
                    now_epoch=time.time(), now_mono=active_monotonic(),
                    idle_threshold=args.max_idle_secs,
                ))
            if not engine_session_recorded and args.dispatch_id:
                try:
                    goalflight_ledger.record_engine_session_id(
                        args.dispatch_id, engine_session_id
                    )
                    engine_session_recorded = True
                except Exception as exc:
                    payload["engine_session_record_error"] = {
                        "type": type(exc).__name__,
                        "message": str(exc),
                    }
        if args.parent_dispatch_id:
            payload["parent_dispatch_id"] = args.parent_dispatch_id
        if args.resume_mode:
            payload["resume_mode"] = args.resume_mode
        if args.codex_home_owner_dispatch_id:
            payload["codex_home_owner_dispatch_id"] = (
                args.codex_home_owner_dispatch_id
            )
        if reason:
            payload["reason"] = reason
        mail_marker: dict | None = None
        terminal_marker: dict | object | None = None
        if terminal_write:
            harvested_headline = harvest_headline_marker(
                payload,
                tail,
                ignore_prefix_lines=ignore_prefix_lines,
                kimi_output=moonshot_family(args.agent),
                expected_dispatch_id=args.dispatch_id,
                muse_output=args.agent == "muse",
            )
            if harvested_headline is not None and not _is_headline_kind(
                payload.get("last_marker")
            ):
                payload["last_marker"] = harvested_headline
            mail_marker = harvested_headline
            terminal_marker = payload.get("terminal_marker") or terminal_seen
            if (
                isinstance(harvested_headline, dict)
                and harvested_headline.get("kind") in {"BLOCKED", "COMPLETE", "RESULT"}
                and isinstance(terminal_marker, dict)
                and terminal_marker.get("kind") == "READY"
                and payload.get("state") == "complete"
            ):
                # Carry the completed-tail ordering verdict through publication:
                # READY cannot resolve BLOCKED or hide the completion that did.
                # Preserve a prior non-success verdict, such as a live timeout.
                terminal_marker = harvested_headline
                payload["terminal_marker"] = harvested_headline
                payload["state"] = _marker_state(harvested_headline)
                payload["reason"] = f"marker:{harvested_headline['kind']}"
            final_state, final_reason, _limit_reached = goalflight_terminal.terminal_rate_limit_outcome(
                payload.get("state"),
                payload.get("reason"),
                tail,
                terminal_marker_present=goalflight_terminal.terminal_marker_present(
                    terminal_marker
                ),
            )
            final_state, final_reason, _vetoed = goalflight_terminal.final_reconciliation_error_veto_outcome(
                final_state,
                final_reason,
                tail,
                terminal_marker,
            )
            payload["state"] = final_state
            if final_reason not in (None, ""):
                payload["reason"] = final_reason
            payload["liveness_state"] = goalflight_terminal.terminal_liveness_state(payload.get("state"))
            if isinstance(terminal_marker, dict) and terminal_marker.get("kind") == "COMPLETE":
                payload.pop("attention_marker", None)
        current_attention = payload.get("attention_marker")
        if terminal_write and not (
            isinstance(current_attention, dict)
            and current_attention.get("kind") == "BLOCKED"
        ):
            blocked_marker = next(
                (
                    candidate
                    for candidate in (
                        terminal_marker,
                        payload.get("last_marker"),
                        terminal_seen,
                    )
                    if isinstance(candidate, dict)
                    and candidate.get("kind") == "BLOCKED"
                ),
                None,
            )
            if blocked_marker is not None:
                payload["attention_marker"] = {
                    **blocked_marker,
                    "sequence": blocked_marker.get("sequence", blocked_marker.get("line")),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
        worker_liveness = goalflight_terminal.worker_liveness_from_probe(
            payload.get("worker_alive"), payload.get("worker_identity_reason")
        )
        if (
            terminal_write
            and args.agent != "muse"
            and goalflight_terminal.blocked_outcome_is_provisional(
                payload, worker_liveness
            )
        ):
            payload.pop("terminal_marker", None)
            payload["state"] = "watcher_stopped"
            payload["terminal_pending_state"] = "blocked"
            payload["liveness_state"] = goalflight_terminal.terminal_liveness_state(
                payload["state"]
            )
            payload["reason"] = reason or "blocked_outcome_provisional"
            terminal_write = False
        elif terminal_write and goalflight_dispatch_states.is_terminal_state(
            payload.get("state")
        ):
            payload.pop("attention_marker", None)
        if terminal_write and goalflight_dispatch_states.is_terminal_state(
            payload.get("state")
        ):
            posture = (
                dispatch_record.get("os_sandbox")
                if isinstance(dispatch_record, dict)
                else None
            )
            read_only = (
                posture.get("enforced_profile") == "read-only"
                if isinstance(posture, dict)
                else bool(
                    isinstance(dispatch_record, dict)
                    and dispatch_record.get("read_only") is True
                )
            )
            if not read_only:
                seat = _terminal_cleanup_pool_seat(
                    getattr(args, "worker_cwd", None),
                    dispatch_record,
                    deadline=time.monotonic() + _TERMINAL_SEAT_SWEEP_TIMEOUT_S,
                )
                if seat is not None and worktree_work_evidence(seat) == "dirty":
                    payload["unharvested_work"] = True
        terminal_error = None
        if task_ids:
            payload["task_ids"] = list(task_ids)
        if isinstance(last_payload, dict) and last_payload.get("epoch") is not None:
            # write_status adds the stable lineage token in-place. Carry it
            # into the next candidate so that token presence is not mistaken
            # for a real state change on every poll.
            payload.setdefault("epoch", last_payload["epoch"])
        status_changed = (
            not status_path.exists()
            or _status_payload_changed(last_payload, payload)
        )
        if task_ids:
            if not working_breadcrumb_written and status_changed:
                # Working breadcrumbs are advisory. Terminal breadcrumbs are
                # load-bearing for status after volatile dispatch state is reaped.
                working_payload = {**payload, "state": "working"}
                working_payload.pop("terminal_marker", None)
                working_payload.pop("last_marker", None)
                working_breadcrumb_written = True
                working_error = append_task_breadcrumb("working", working_payload)
                if working_error:
                    payload["task_breadcrumb_error"] = working_error
            if terminal_write and status_changed:
                terminal_error = append_task_breadcrumb(_task_state_for_terminal(payload.get("state")), payload)
                if terminal_error:
                    payload["task_breadcrumb_error"] = terminal_error
                    payload["task_breadcrumb_failed"] = True
                    payload["task_breadcrumb_failed_state"] = payload.get("state")
                    if payload.get("reason"):
                        payload["task_breadcrumb_failed_reason"] = payload.get("reason")
                    # A store that cannot be trusted still blocks: if the file is
                    # corrupt or unwritable, the task system is broken and the
                    # run should stop for a human.
                    #
                    # A MISSING TASK ID is a different thing and must not. The
                    # dispatch referenced an item this repo's store does not have
                    # -- a bad input, not a broken store -- and the worker's own
                    # result is unaffected. Blocking on it rewrote a finished run
                    # as blocked: a worker emitted its terminal marker, staged its
                    # work, and the state flipped from `complete` to
                    # `blocked_task_breadcrumb` because a note about it could not
                    # be filed against t-482. The run was then hand-salvaged for
                    # work that was already done and already detected.
                    #
                    # If the message shape ever changes this falls back to
                    # blocking, which is the safe direction.
                    if not _task_breadcrumb_error_is_missing_item(terminal_error):
                        payload["state"] = BLOCKED_TASK_BREADCRUMB_STATE
                        payload["reason"] = "task_breadcrumb_error"
                        payload["liveness_state"] = goalflight_terminal.terminal_liveness_state(
                            payload.get("state")
                        )
                elif (
                    _task_state_for_terminal(payload.get("state")) == "worker-finished"
                    and not _terminal_marker_from_ignored_prompt(
                        tail,
                        payload.get("terminal_marker") or terminal_seen,
                        ignore_prefix_lines,
                    )
                ):
                    # Optional post-done suggestion only. Losing it gives up a
                    # convenience nudge, never task completion or terminal mail.
                    with contextlib.suppress(Exception):
                        goalflight_task.post_done_suggest_nudge(task_ids, task_project_root, args.dispatch_id)
        if terminal_write:
            payload["liveness_state"] = goalflight_terminal.terminal_liveness_state(payload.get("state"))
        ledger_error = None
        if terminal_write:
            blocking_marker = (
                terminal_marker
                if isinstance(terminal_marker, dict)
                and terminal_marker.get("kind") in WORKER_MAIL_MARKER_KINDS
                else None
            )
            headline_marker = (
                terminal_marker
                if isinstance(terminal_marker, dict)
                and terminal_marker.get("kind") in goalflight_terminal.ATTENTION_MARKERS
                else mail_marker
            )
            headline_text = None
            if isinstance(headline_marker, dict):
                headline_text = _strip_marker_decoration(
                    str(headline_marker.get("text") or "")
                ).strip() or None
            ledger_error = _finish_existing_ledger(
                args.dispatch_id,
                payload.get("state"),
                payload.get("reason"),
                worker_still_alive=payload.get("worker_alive"),
                agent=args.agent,
                detached=bool(args.detached),
                codex_dispatch_home_resolved=bool(
                    args.codex_dispatch_home_resolved
                ),
                codex_dispatch_home=(
                    str(codex_home) if codex_home is not None else None
                ),
                codex_session_id=codex_session_id,
                terminal_marker=blocking_marker,
                attention_marker=(
                    payload.get("attention_marker")
                    if isinstance(payload.get("attention_marker"), dict)
                    else None
                ),
                worker_identity_reason=payload.get("worker_identity_reason"),
                headline=headline_text,
                unharvested_work=payload.get("unharvested_work") is True,
                dispatch_record={
                    **(
                        prior_status
                        if isinstance(prior_status, dict)
                        and prior_status.get("dispatch_id") == args.dispatch_id
                        else {}
                    ),
                    "dispatch_id": args.dispatch_id,
                    "project_root": str(
                        getattr(args, "project_root", None) or Path.cwd()
                    ),
                    "agent": args.agent,
                    "stdout_path": str(tail),
                },
            )
            if ledger_error:
                if goalflight_ledger.live_timeout_outcome(
                    payload,
                    state=payload.get("state"),
                    reason=payload.get("reason"),
                    worker_still_alive=(
                        payload.get("worker_alive")
                        if isinstance(payload.get("worker_alive"), bool)
                        else None
                    ),
                ):
                    payload["ledger_finalize_error"] = ledger_error
                else:
                    payload["terminal_pending_state"] = payload.get("state")
                    payload["state"] = "terminal_pending"
                    payload["liveness_state"] = "terminal_pending"
                    payload["ledger_finalize_error"] = ledger_error
            elif args.agent == "muse":
                import goalflight_journal

                authority = goalflight_journal.Journal.open_reader(
                    getattr(args, "project_root", None) or Path.cwd()
                )
                rows = authority.read_all(
                    "SELECT terminal_state, terminal_outcome_json FROM dispatch_attempts "
                    "WHERE dispatch_id = ?",
                    (args.dispatch_id,),
                )
                if rows:
                    observation = json.loads(str(rows[0]["terminal_outcome_json"]))
                    authoritative_state = str(
                        observation.get("state") or rows[0]["terminal_state"]
                    )
                    outcome = observation.get("outcome")
                    authoritative_reason = (
                        outcome.get("reason") or outcome.get("error")
                        if isinstance(outcome, dict)
                        else None
                    )
                    payload.update(
                        state=authoritative_state,
                        terminal_state=str(rows[0]["terminal_state"]),
                        liveness_state=goalflight_terminal.terminal_liveness_state(
                            authoritative_state
                        ),
                    )
                    if authoritative_reason is not None:
                        payload["reason"] = authoritative_reason
                    policy_override = observation.get("muse_policy_override")
                    failure = (
                        policy_override.get("failure")
                        if isinstance(policy_override, dict)
                        else None
                    )
                    if isinstance(failure, dict):
                        for key in ("muse_policy_violation", "muse_terminal"):
                            if key in failure:
                                payload[key] = failure[key]
                    if authoritative_state != "complete":
                        for key in (
                            "terminal_marker",
                            "last_marker",
                            "attention_marker",
                        ):
                            payload.pop(key, None)
                        terminal_marker = None
        # Recheck immediately before the atomic status write: cleanup retires
        # prompt first and status second, so a watcher started in that gap must
        # observe the paired absence instead of recreating the cleaned status.
        if status_write_allowed() is False:
            # Recheck keeps the same tri-state rule as the first write. A
            # transiently unreadable ledger is not proof cleanup retired it.
            dispatch_retired = True
            final_status_written = True
            return {"type": "DispatchRetired", "message": "status recreation refused"}
        if status_changed:
            write_status(status_path, payload)
            last_payload = dict(payload)
        if terminal_write and not ledger_error:
            final_status_written = True
        if (
            terminal_write
            and not ledger_error
            and payload.get("worker_alive") is False
            and goalflight_dispatch_states.is_terminal_state(payload.get("state"))
            and not terminal_seat_sweep_attempted
        ):
            terminal_seat_sweep_attempted = True
            try:
                _sweep_terminal_dispatch_seat_bounded(
                    args.dispatch_id,
                    expected_identity,
                    getattr(args, "worker_cwd", None),
                    dispatch_record=dispatch_record,
                )
            except Exception as exc:
                with contextlib.suppress(OSError, ValueError):
                    print(
                        "goalflight_watch: terminal seat sweep skipped: "
                        f"{type(exc).__name__}",
                        file=sys.stderr,
                        flush=True,
                    )
        return terminal_error or ledger_error

    def apply_tail_quota_status(
        payload: dict,
        *,
        previous_state: str,
        previous_reason: object,
    ) -> bool:
        if not goalflight_quota_stuck.record_quota_signature({"tail_path": str(tail)}, require_tail=True):
            return False
        return goalflight_quota_stuck.apply_rate_limited_status(
            payload,
            agent=args.agent,
            tail=tail,
            previous_state=previous_state,
            previous_reason=previous_reason,
            effective_account=effective_account,
        )

    def flush_terminal_status(reason: str) -> None:
        nonlocal final_status_written
        with contextlib.suppress(Exception):
            consume_worker_journal_outbox(
                question_outbox_dir,
                args.dispatch_id,
                max_records=64,
            )
        if final_status_written:
            return
        now = time.time()
        worker_is_alive, identity_reason, current_identity = worker_alive(
            args.pid, expected_identity
        )
        if worker_is_alive:
            current_pgid = args.pgid or process_group_id(args.pid) or pgid
            cpu_pct = pgroup_cpu_pct(current_pgid)
        else:
            current_pgid = pgid
            cpu_pct = 0.0
        worker_liveness = goalflight_terminal.worker_liveness_from_probe(
            worker_is_alive, identity_reason
        )
        live_blocked_pending = bool(
            terminal_seen
            and terminal_seen.get("kind") == "BLOCKED"
            and goalflight_terminal.blocked_outcome_is_provisional(
                {
                    "terminal_marker": terminal_seen,
                    "attention_marker": terminal_seen,
                    "worker_identity_reason": identity_reason,
                },
                worker_liveness,
            )
        )
        if terminal_seen and not (
            live_blocked_pending
            or (
                args.stay_after_terminal
                and worker_is_alive
                and _marker_state(terminal_seen) == "complete"
            )
        ):
            state = _marker_state(terminal_seen)
        elif worker_is_alive:
            state = "watcher_stopped"
        else:
            state = "worker_dead"
        payload = dict(last_payload or {})
        payload.update({
            "schema": "goalflight.status.v1",
            "dispatch_id": args.dispatch_id,
            "agent": args.agent,
            "lock_holder": args.lock_holder,
            "worker_pid": args.pid,
            "watcher_pid": os.getpid(),
            "detached": bool(args.detached),
            "pgid": current_pgid,
            "worker_alive": worker_is_alive,
            "worker_identity_reason": identity_reason,
            "worker_identity": _identity_token(current_identity),
            "expected_worker_identity": _identity_token(expected_identity),
            "pgroup_cpu_pct": cpu_pct,
            "tail_path": str(tail),
            "terminal_marker": (
                None
                if live_blocked_pending
                else terminal_seen
                or (payload.get("terminal_marker") if isinstance(payload, dict) else None)
            ),
            "state": state,
            "updated_at": int(now),
        })
        if live_blocked_pending and terminal_seen is not None:
            payload["terminal_pending_state"] = _marker_state(terminal_seen)
            previous = payload.get("attention_marker")
            if not (
                isinstance(previous, dict)
                and previous.get("kind") == "BLOCKED"
                and previous.get("sequence", previous.get("line"))
                == terminal_seen.get("line")
            ):
                payload["attention_marker"] = {
                    **terminal_seen,
                    "dispatch_id": args.dispatch_id,
                    "sequence": terminal_seen.get("line"),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
        if state in {"worker_dead", "watcher_stopped"} and not terminal_seen:
            apply_tail_quota_status(payload, previous_state=state, previous_reason=reason)
        write_reason = (
            payload.get("reason")
            if goalflight_dispatch_states.is_limit_state(payload.get("state"))
            else reason
        )
        try:
            write_payload(payload, reason=write_reason, terminal_write=True)
        except Exception as exc:
            # Signal/atexit cleanup must preserve the primary exit and any
            # terminal event already published by write_payload, but a failed
            # final status/state publication must remain operator-visible.
            with contextlib.suppress(OSError, ValueError):
                print(
                    "goalflight_watch: final state write failed: "
                    f"{type(exc).__name__}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )

    def handle_signal(signum: int, _frame) -> None:
        nonlocal pending_signal
        if pending_signal is None:
            pending_signal = signum

    for signame in ("SIGTERM", "SIGHUP", "SIGINT"):
        sig = getattr(signal, signame, None)
        if sig is not None:
            signal.signal(sig, handle_signal)
    atexit.register(lambda: flush_terminal_status("watcher_exit"))

    posted_trace_attention: set[str] = set()
    posted_worker_wait_attention: set[tuple[str, int, str]] = set()
    posted_live_blocked_attention: set[tuple[str, int]] = set()
    live_blocked_attention_event_ts: dict[tuple[str, int], str] = {}
    question_outbox_mtime_ns: int | None = None
    question_outbox_scan_state: dict[str, object] = {}
    while True:
        if pending_signal is not None:
            signame = getattr(
                signal.Signals(pending_signal), "name", str(pending_signal)
            )
            exit_reason = f"signal:{signame}"
            flush_terminal_status(exit_reason)
            exit_code = 128 + pending_signal
            break
        if dispatch_retired:
            break
        if ignore_prompt_path is not None:
            try:
                current_prompt_stat = ignore_prompt_path.stat()
                current_prompt_signature = _prompt_file_signature(
                    current_prompt_stat
                )
            except OSError:
                current_prompt_signature = None
                prompt_provenance_available = False
                prompt_snapshot_needs_retry = True
            prompt_provenance_available = (
                _prompt_provenance_matches_loaded_snapshot(
                    current_prompt_signature,
                    ignore_prompt_signature,
                    prompt_snapshot_available,
                )
            )
            reload_now = active_monotonic()
            reload_prompt = (
                current_prompt_signature is not None
                and prompt_snapshot_needs_retry
            ) or _prompt_reload_due(
                current_prompt_signature,
                ignore_prompt_signature,
                last_reload_at=last_prompt_reload_at,
                now=reload_now,
                poll_secs=args.poll_secs,
            )
            if reload_prompt:
                prompt_snapshot = _read_prompt_exclusion_snapshot(
                    ignore_prompt_path
                )
                if prompt_snapshot is not None:
                    ignore_prefix_lines, ignore_prompt_signature = prompt_snapshot
                    prompt_snapshot_available = any(
                        line.strip() for line in ignore_prefix_lines
                    )
                    prompt_provenance_available = prompt_snapshot_available
                    prompt_snapshot_needs_retry = False
                    last_prompt_reload_at = reload_now
                    # ACP steers regenerate the delivered prompt between turns.
                    # A startup-only snapshot lets a later echoed steer marker
                    # escape exclusions during recovery, so replay the tail
                    # after this cheap per-poll signature check observes a change.
                    # Coalescing permits at most one zero-offset replay per poll
                    # interval, bounding replay work to O(changes x tail size)
                    # for the coalesced sidecar changes a watcher observes.
                    # Clear any candidate parsed in the narrow stat/replace
                    # race under the prior exclusions before trusting replay.
                    tail_scanner.update_prompt_prefix(ignore_prefix_lines)
                    terminal_seen = None
                    terminal_seen_at = None
                else:
                    prompt_provenance_available = False
                    prompt_snapshot_needs_retry = True
                    terminal_seen_size = None
        scan = tail_scanner.scan(kimi_output=moonshot_family(args.agent))
        markers = scan.markers
        size = scan.size
        question_outbox_mtime_ns = consume_worker_question_outbox(
            question_outbox_dir,
            steer_mailbox,
            args.dispatch_id,
            worker_pid=args.pid,
            worker_start_token=(expected_identity or {}).get("start_token"),
            worker_pgid=tracked_worker_pgid,
            worker_tail_path=tail,
            active_attempt_id=(
                str(dispatch_record["attempt_id"])
                if dispatch_record and dispatch_record.get("attempt_id")
                else None
            ),
            markers=markers,
            consumed_reply_receipts=goalflight_steer_mailbox.consumed_worker_wait_receipts(
                {},
                marker_entries=markers,
            )
            | goalflight_steer_mailbox.worker_question_reply_receipts(
                question_outbox_dir
            ),
            last_mtime_ns=question_outbox_mtime_ns,
            scan_state=question_outbox_scan_state,
        )
        if size != last_size:
            last_size = size
            last_change = active_monotonic()
        now = time.time()
        loop_mono = active_monotonic()
        fresh_worker_wait, live_any_wait, wait_read_succeeded = _read_active_worker_wait(
            steer_mailbox,
            args.dispatch_id,
            now_mono=loop_mono,
            worker_pid=args.pid,
            worker_pgid=tracked_worker_pgid,
        )
        if wait_read_succeeded:
            if fresh_worker_wait is None:
                prior_wait = cached_worker_wait
                observed_reply = None
                if prior_wait:
                    for marker in markers:
                        if marker.get("kind") != "STEER-REPLY":
                            continue
                        try:
                            payload = json.loads(str(marker.get("text") or ""))
                        except (json.JSONDecodeError, TypeError, ValueError):
                            continue
                        if (
                            isinstance(payload, dict)
                            and payload.get("kind")
                            == goalflight_steer_mailbox.WORKER_WAIT_REPLY_KIND
                            and payload.get("reply_to") == prior_wait.get("wait_id")
                            and isinstance(payload.get("seq"), int)
                            and not isinstance(payload.get("seq"), bool)
                            and payload["seq"] > 0
                        ):
                            observed_reply = {
                                **prior_wait,
                                "phase": "reply_pending",
                                "reply_seq": payload["seq"],
                            }
                            break
                cached_worker_wait = observed_reply
            else:
                fresh_wait_id = str(fresh_worker_wait.get("wait_id") or "")
                same_cached_wait = bool(
                    cached_worker_wait
                    and cached_worker_wait.get("wait_id")
                    == fresh_wait_id
                )
                observed_marker = next(
                    (
                        marker
                        for marker in reversed(markers)
                        if _worker_wait_marker_matches(
                            marker,
                            fresh_worker_wait,
                            args.dispatch_id,
                        )
                    ),
                    None,
                )
                if fresh_wait_id in disproved_worker_wait_ids:
                    cached_worker_wait = None
                elif same_cached_wait or observed_marker is not None:
                    cached_worker_wait = fresh_worker_wait
                else:
                    # An arm is only an intent record. It cannot suspend the
                    # tracked worker until this watcher observes its exact
                    # wait-id-bound question marker in the tracked tail.
                    cached_worker_wait = None
        elif (cached_worker_wait or {}).get("phase") != "reply_pending" and not _cached_worker_wait_is_valid(
            cached_worker_wait,
            now_mono=loop_mono,
            worker_pid=args.pid,
            worker_pgid=tracked_worker_pgid,
        ):
            cached_worker_wait = None
        reply_output = next(
            (
                marker
                for marker in markers
                if cached_worker_wait
                and _worker_wait_reply_output_matches(marker, cached_worker_wait)
            ),
            None,
        )
        if cached_worker_wait and reply_output:
            try:
                wait_arm = {
                    **cached_worker_wait,
                    "dispatch_id": args.dispatch_id,
                    "question_id": cached_worker_wait.get("wait_id"),
                }
                goalflight_steer_mailbox.append_worker_wait_ended(
                    steer_mailbox,
                    wait_arm,
                    decision="reply",
                    reply_seq=int(cached_worker_wait["reply_seq"]),
                    context={"reason": "watcher_observed_worker_reply"},
                    lock_timeout_secs=0.05,
                )
                reply_settled = True
            except ValueError as exc:
                reply_settled = "already settled" in str(exc)
            except (OSError, RuntimeError, TimeoutError):
                reply_settled = False
            except Exception as exc:
                if not goalflight_steer_mailbox.is_carrier_error(exc):
                    raise
                reply_settled = False
            if reply_settled:
                disproved_worker_wait_ids.add(
                    str(cached_worker_wait.get("wait_id") or "")
                )
                cached_worker_wait = None
        worker_wait = cached_worker_wait
        if worker_wait and not _worker_wait_deadline_is_live(
            worker_wait,
            now_mono=loop_mono,
        ):
            cached_worker_wait = None
            worker_wait = None
        if worker_wait:
            # Option (a): suspend the idle clock for an explicit, independently
            # bounded reply wait. This represents controller-blocked work without
            # coupling the reply deadline to max_idle_secs; the mailbox arm owns
            # its capped deadline, and ordinary idle accounting resumes afterward.
            last_change = loop_mono
        seconds_since_event = loop_mono - last_change
        now_mono = active_monotonic()
        seconds_since_event = now_mono - last_change
        wedge_idle_s = float(getattr(args, "wedge_idle_secs", DEFAULT_WEDGE_IDLE_SECS) or 0.0)
        tail_size_samples.append((now_mono, int(size)))
        if wedge_idle_s > 0:
            cutoff = now_mono - wedge_idle_s
            while tail_size_samples and tail_size_samples[0][0] < cutoff:
                tail_size_samples.popleft()
        tail_bytes_grown = (
            max(0, int(size) - tail_size_samples[0][1]) if tail_size_samples else 0
        )
        trace_sample = trace_liveness.sample(
            now_epoch=now,
            now_mono=active_monotonic(),
            idle_threshold=args.max_idle_secs,
        )
        terminal = scan.terminal
        if terminal:
            # Stability recheck (minimal gap protection): if bytes arrive within a short
            # window after a terminal marker became the last line, it was a mid-output
            # emission; discard and keep watching. Genuine sign-off is worker's final act.
            time.sleep(0.05)
            recheck = tail_scanner.scan(
                kimi_output=moonshot_family(args.agent),
            )
            scan = _combine_tail_scan_results(scan, recheck)
            markers = scan.markers
            terminal = scan.terminal
            # A terminal found by the stability recheck belongs to the recheck's
            # offset. Using the first scan's size makes those marker bytes look
            # like later growth and falsely vetoes the new candidate.
            size = scan.size
            if scan.size != last_size:
                last_size = scan.size
                last_change = active_monotonic()
        retained_discarded_candidate = _discarded_terminal_candidate_matches(
            last_discarded_terminal_evidence,
            terminal,
            scan.terminal_observed_size,
        )
        if retained_discarded_candidate:
            # Prompt replay (or any same-offset reparse) must not resurrect a
            # candidate already vetoed by later live-worker growth. Keep the
            # durable evidence, but leave the candidate unarmed until a marker
            # is genuinely re-emitted at a new byte offset.
            terminal = None
            scan.terminal = None
        worker_is_alive, identity_reason, current_identity = worker_alive(
            args.pid, expected_identity
        )
        cpu_delta_s: float | None = None
        sample_interval_s: float | None = None
        idle_window_expired = (
            worker_is_alive
            and args.max_idle_secs > 0
            and seconds_since_event >= args.max_idle_secs
        )
        if worker_is_alive:
            tracked_worker_pgid = args.pgid or process_group_id(args.pid)
            pgid = tracked_worker_pgid or pgid
            # A fresh tail/event keeps the worker live without a process-table
            # sweep. Sample CPU only when the idle classifier can use it.
            cpu_pct = pgroup_cpu_pct(pgid) if idle_window_expired else None
        else:
            cpu_pct = 0.0
            prev_cputime_sample = None
            prev_cputime_at_mono = None
            prev_cputime_at_epoch = None
        if worker_is_alive and worker_rss_ceiling_mb and now_mono >= next_memory_sample_at:
            # One process-table sample per memory interval; the sampler
            # unions worker descendants and process-group members, then binds
            # each reading to its start identity before signalling.
            next_memory_sample_at = now_mono + _memory_sample_delay_s()
            try:
                rss_rows, rss_error = sample_process_group_rss(
                    args.pid,
                    worker_pgid=pgid,
                )
                worker_rss_probe_error = rss_error
                if rss_error != last_worker_rss_probe_error:
                    if rss_error:
                        print(
                            "WATCHER-RSS-PROBE "
                            + json.dumps(
                                {
                                    "dispatch_id": args.dispatch_id,
                                    "error": rss_error,
                                },
                                sort_keys=True,
                            ),
                            flush=True,
                        )
                    last_worker_rss_probe_error = rss_error
                if rss_rows is not None:
                    for rss_row in rss_rows:
                        try:
                            row_rss_kb = int(rss_row["rss_kb"])
                        except (KeyError, TypeError, ValueError):
                            continue
                        worker_rss_peak_kb = max(worker_rss_peak_kb, row_rss_kb)
                    descendants = [
                        row
                        for row in rss_rows
                        if int(row.get("pid", 0)) != args.pid
                    ]
                    ceiling_kb = worker_rss_ceiling_mb * 1024
                    group_rss_kb = sum(
                        max(0, int(row.get("rss_kb", 0))) for row in rss_rows
                    )
                    process_offenders = [
                        row for row in descendants
                        if int(row.get("rss_kb", 0)) > ceiling_kb
                    ]
                    over_limit_rows: dict[tuple[int, str], dict[str, object]] = {}
                    for row in process_offenders:
                        offender_pid = int(row["pid"])
                        offender_identity = row.get("identity")
                        start_token = (
                            offender_identity.get("start_token")
                            if isinstance(offender_identity, dict)
                            else None
                        )
                        if not start_token:
                            continue
                        current_key = (offender_pid, str(start_token))
                        previous = over_limit_rows.get(current_key)
                        if (
                            previous is None
                            or int(row["rss_kb"]) > int(previous["rss_kb"])
                        ):
                            over_limit_rows[current_key] = row
                    for current_key in list(rss_offender_samples):
                        if current_key not in over_limit_rows:
                            del rss_offender_samples[current_key]
                    for current_key in list(rss_termination_failures):
                        if current_key not in over_limit_rows:
                            del rss_termination_failures[current_key]
                    for current_key in list(rss_offender_cooldowns):
                        if current_key not in over_limit_rows:
                            del rss_offender_cooldowns[current_key]
                    for current_key in over_limit_rows:
                        rss_offender_samples[current_key] = (
                            rss_offender_samples.get(current_key, 0) + 1
                        )
                    cooling_down = set(rss_offender_cooldowns)
                    for current_key, remaining in list(rss_offender_cooldowns.items()):
                        if remaining <= 1:
                            del rss_offender_cooldowns[current_key]
                        else:
                            rss_offender_cooldowns[current_key] = remaining - 1
                    eligible_offenders = [
                        row
                        for current_key, row in over_limit_rows.items()
                        if rss_offender_samples[current_key] >= 2
                        and current_key not in cooling_down
                    ]
                    # Require each process generation to breach on two
                    # consecutive fixed-interval samples before a signal
                    # is authorized. A one-sample spike resets when that
                    # generation is absent or below the ceiling.
                    if eligible_offenders:
                        offender = max(
                            eligible_offenders,
                            key=lambda row: int(row.get("rss_kb", 0)),
                        )
                        offender_pid = int(offender["pid"])
                        offender_identity = offender.get("identity")
                        if (
                            isinstance(offender_identity, dict)
                            and offender_identity.get("start_token")
                        ):
                            offender_key = (
                                offender_pid,
                                str(offender_identity["start_token"]),
                            )
                            termination = terminate_rss_offender(
                                offender_pid,
                                worker_pid=args.pid,
                                worker_pgid=pgid,
                                expected_identity=expected_identity,
                                offender_identity=offender_identity,
                            )
                            peak_rss_mb = round(worker_rss_peak_kb / 1024.0, 1)
                            offender_rss_kb = int(offender["rss_kb"])
                            memory_event = {
                                "event": "worker_rss_ceiling",
                                "dispatch_id": args.dispatch_id,
                                "pid": offender_pid,
                                "command": str(offender.get("command") or f"pid {offender_pid}"),
                                "identity": dict(offender_identity),
                                "rss_mb": round(offender_rss_kb / 1024.0, 1),
                                "peak_rss_mb": peak_rss_mb,
                                "group_rss_mb": round(group_rss_kb / 1024.0, 1),
                                "ceiling_mb": worker_rss_ceiling_mb,
                                "limit": "per-process",
                                "memory_metric": (
                                    "phys_footprint"
                                    if offender.get("phys_footprint_bytes") is not None
                                    else "rss"
                                ),
                                **termination,
                            }
                            if offender.get("phys_footprint_bytes") is not None:
                                memory_event["phys_footprint_bytes"] = int(
                                    offender["phys_footprint_bytes"]
                                )
                                memory_event["group_phys_footprint_bytes"] = sum(
                                    int(row.get("phys_footprint_bytes", 0))
                                    for row in rss_rows
                                )
                            worker_rss_event_count += 1
                            memory_event["event_count"] = worker_rss_event_count
                            worker_rss_last_offender = dict(memory_event)
                            print(
                                "WATCHER-MEMORY-CAP "
                                + json.dumps(memory_event, sort_keys=True),
                                flush=True,
                            )
                            if str(termination.get("verdict", "")).endswith("_terminated"):
                                rss_termination_failures.pop(offender_key, None)
                                worker_rss_event = memory_event
                                worker_rss_unresolved_event = None
                            else:
                                # A failed or identity-vetoed attempt remains
                                # visible and can be retried. After two failures,
                                # skip it for the next five samples so another
                                # offender gets a chance.
                                failures = rss_termination_failures.get(offender_key, 0) + 1
                                if failures >= 2:
                                    rss_termination_failures.pop(offender_key, None)
                                    rss_offender_cooldowns[offender_key] = 5
                                else:
                                    rss_termination_failures[offender_key] = failures
                                worker_rss_unresolved_event = memory_event
                            post_worker_memory_event(args.dispatch_id, memory_event)
                    elif not over_limit_rows:
                        rss_offender_samples.clear()
                else:
                    rss_offender_samples.clear()
            except Exception as exc:
                worker_rss_probe_error = f"{type(exc).__name__}: {exc}"
                if worker_rss_probe_error != last_worker_rss_probe_error:
                    print(
                        "WATCHER-RSS-PROBE "
                        + json.dumps(
                            {
                                "dispatch_id": args.dispatch_id,
                                "error": worker_rss_probe_error,
                            },
                            sort_keys=True,
                        ),
                        flush=True,
                    )
                    last_worker_rss_probe_error = worker_rss_probe_error
        if (
            args.dispatch_id
            and worker_is_alive
            and now_mono >= next_scratch_sample_at
        ):
            next_scratch_sample_at = now_mono + SCRATCH_SAMPLE_INTERVAL_S
            try:
                scratch_sample = _sample_scratch_tree(
                    goalflight_dispatch_paths.worker_scratch_dir(args.dispatch_id),
                )
                if scratch_sample is not None:
                    scratch_next_steer_bytes = _enforce_scratch_budget_sample(
                        args.dispatch_id,
                        scratch_sample,
                        soft_budget_bytes=scratch_soft_budget_bytes,
                        hard_budget_bytes=scratch_hard_budget_bytes,
                        next_steer_bytes=scratch_next_steer_bytes,
                        dispatch_record=dispatch_record,
                    )
            except Exception:
                # Scratch monitoring is advisory and cannot change worker state.
                pass
        live_descendants: int | None = None
        idle_tree_age_s: float | None = None
        tree_probe = TREE_PROBE_SKIPPED
        # Extra activity is consulted when the idle window has expired and
        # CPU is idle *or unknown*. A busy group already vetoes. Failed
        # descendant/mtime samples stay None/unavailable so classify_liveness
        # can wait; live children still veto even when CPU could not be read.
        idle_tree_sample_cached = False

        def _walk_idle_tree() -> TreeMtimeSample:
            return sample_newest_mtime_under(
                tree_root,
                stop_if_newer_than=now - args.max_idle_secs,
            )

        def _idle_tree_leg(tree_sample: TreeMtimeSample) -> tuple[str, float | None]:
            if not tree_sample.available:
                return TREE_PROBE_UNAVAILABLE, None
            if tree_sample.newest is None:
                # Walk finished; empty tree is stale, not unknown.
                return TREE_PROBE_MEASURED, args.max_idle_secs
            return TREE_PROBE_MEASURED, max(0.0, now - tree_sample.newest)

        if idle_window_expired and (
            cpu_confirmed_idle(cpu_pct, args.cpu_epsilon) or cpu_pct is None
        ):
            live_descendants = live_descendant_count(args.pid)
            # Zombie-only trees return 0, so mtime still runs. Skip only when
            # a live (non-Z) child already vetoes idle.
            if not (isinstance(live_descendants, int) and live_descendants > 0):
                if (
                    tree_leg.get("kind") == WEDGE_TREE_LEG_WORKER_CWD
                    and isinstance(tree_root, Path)
                ):
                    event_snapshot = tree_monitor.snapshot()
                    if event_snapshot is not None:
                        tree_sample = _newest_from_snapshot(
                            event_snapshot,
                            stop_if_newer_than=now - args.max_idle_secs,
                        )
                        # FSEvents has unsignalled gaps (see goalflight_tree_events),
                        # so its answer gets the same fresh-walk confirmation as a
                        # cached walk before it can stop a worker.
                        idle_tree_sample_cached = True
                    else:
                        tree_sample, fresh = idle_tree_probe.get(now_mono, _walk_idle_tree)
                        idle_tree_sample_cached = not fresh
                    tree_probe, idle_tree_age_s = _idle_tree_leg(tree_sample)
        else:
            idle_tree_probe.reset()
        starvation_verdict = (
            system_starved()
            if idle_window_expired
            and cpu_confirmed_idle(cpu_pct, args.cpu_epsilon)
            else False
        )
        low_power_relax = starvation_verdict is not False
        indeterminate_timeout_s = resolve_indeterminate_timeout_s(
            args.max_idle_secs,
            getattr(args, "liveness_indeterminate_secs", None),
        )
        liveness_state = classify_liveness(
            worker_is_alive,
            cpu_pct,
            seconds_since_event,
            thresholds,
            low_power_relax=low_power_relax,
            live_descendants=live_descendants,
            tree_age_s=idle_tree_age_s,
            tree_probe=tree_probe,
            indeterminate_timeout_s=indeterminate_timeout_s,
        )
        intentionally_waiting = bool(worker_wait and worker_is_alive)
        if intentionally_waiting:
            liveness_state = "intentionally_blocked"
        trace_idle_veto = (
            liveness_state == "wedged"
            and _trace_vetoes_idle(
                trace_active=bool(trace_sample.get("trace_active")),
            )
        )
        if trace_idle_veto:
            liveness_state = "running_via_trace"
        if idle_tree_sample_cached and liveness_state in (
            "wedged",
            LIVENESS_INDETERMINATE_STATE,
        ):
            # Both states count toward terminating the worker, and a cached
            # walk can miss recent writes; confirm with a fresh one first.
            # Waiting and trace-vetoed workers never reach here.
            tree_sample, _fresh = idle_tree_probe.get(
                now_mono, _walk_idle_tree, force=True
            )
            tree_probe, idle_tree_age_s = _idle_tree_leg(tree_sample)
            liveness_state = classify_liveness(
                worker_is_alive,
                cpu_pct,
                seconds_since_event,
                thresholds,
                low_power_relax=low_power_relax,
                live_descendants=live_descendants,
                tree_age_s=idle_tree_age_s,
                tree_probe=tree_probe,
                indeterminate_timeout_s=indeterminate_timeout_s,
            )
            # indeterminate -> wedged skipped the trace veto above.
            if liveness_state == "wedged" and _trace_vetoes_idle(
                trace_active=bool(trace_sample.get("trace_active")),
            ):
                liveness_state = "running_via_trace"
        payload = {
            "schema": "goalflight.status.v1",
            "dispatch_id": args.dispatch_id,
            "agent": args.agent,
            "worker_pid": args.pid,
            "watcher_pid": os.getpid(),
            "detached": bool(args.detached),
            "pgid": pgid,
            "worker_alive": worker_is_alive,
            "worker_identity_reason": identity_reason,
            "worker_identity": _identity_token(current_identity),
            "expected_worker_identity": _identity_token(expected_identity),
            "pgroup_cpu_pct": cpu_pct,
            "worker_rss_ceiling_mb": worker_rss_ceiling_mb,
            "worker_rss_peak_mb": round(worker_rss_peak_kb / 1024.0, 1),
            "worker_rss_event_count": worker_rss_event_count,
            "worker_rss_sample_interval_s": WORKER_RSS_SAMPLE_INTERVAL_S,
            "seconds_since_event": seconds_since_event,
            "liveness_state": liveness_state,
            "live_descendants": live_descendants,
            "idle_tree_age_s": idle_tree_age_s,
            "tree_probe": tree_probe,
            "tail_path": str(tail),
            "tail_scan": scan.metrics(),
            "markers": markers[-20:],
            "last_marker": markers[-1] if markers else None,
            "terminal_marker": terminal,
            "state": (
                "awaiting_steer_reply"
                if intentionally_waiting
                else "running_quiet"
                if liveness_state == "running_quiet"
                else "running"
            ),
            # b-054: record the EFFECTIVE idle budget.  The launcher's initial
            # status may say None (its record predates default resolution), and
            # a budget that cannot be audited from status.json reads as
            # unhonored -- the flag was honored all along, but the record lied.
            "max_idle_secs": args.max_idle_secs,
            "liveness_indeterminate_secs": indeterminate_timeout_s,
            "wedge_idle_secs": float(
                getattr(args, "wedge_idle_secs", DEFAULT_WEDGE_IDLE_SECS) or 0.0
            ),
            "updated_at": int(now),
        }
        if worker_rss_probe_error:
            payload["worker_rss_probe_error"] = worker_rss_probe_error
        if worker_rss_event:
            payload["worker_rss_event"] = dict(worker_rss_event)
        if worker_rss_last_offender:
            payload["worker_rss_last_offender"] = dict(worker_rss_last_offender)
        if worker_rss_unresolved_event:
            payload["worker_rss_unresolved_event"] = dict(worker_rss_unresolved_event)
        if isinstance(dispatch_record, dict):
            for key in (
                "attempt_id",
                "model",
                "reasoning_effort",
                "prelaunch_failure",
                "worker_cwd",
                "worktree_path",
                "worktree_seat",
                "worktree_branch",
                "worktree_head",
                "worktree_keep_ref",
                "worktree_quarantine_ref",
            ):
                if dispatch_record.get(key):
                    payload[key] = dispatch_record[key]
        if starvation_verdict is None:
            # A failed host-health probe cannot safely disable the only bounded
            # starvation grace. Unknown is retried because it is not cached.
            payload["system_starved"] = None
        if idle_window_expired:
            unknown_probes = []
            if live_descendants is None:
                unknown_probes.append("descendants")
            if tree_probe in {TREE_PROBE_SKIPPED, TREE_PROBE_UNAVAILABLE}:
                unknown_probes.append("tree_mtime")
            if cpu_pct is None:
                unknown_probes.append("cpu")
            payload["liveness_unknown_probes"] = unknown_probes
        if ignore_prompt_signature is not None:
            payload["ignore_prompt_mtime_ns"] = ignore_prompt_signature[0]
            payload["ignore_prompt_signature"] = {
                "mtime_ns": ignore_prompt_signature[0],
                "size": ignore_prompt_signature[1],
                "ino": ignore_prompt_signature[2],
            }
        payload.update(trace_sample)
        if intentionally_waiting and worker_wait is not None:
            payload["worker_wait"] = dict(worker_wait)
        if last_discarded_terminal_evidence:
            payload["last_discarded_terminal_evidence"] = dict(
                last_discarded_terminal_evidence
            )
        if retained_discarded_candidate:
            payload["replayed_discarded_terminal_evidence"] = True
        if trace_idle_veto:
            payload["reason"] = "quiet_console_active_trace"
        trace_attention = _trace_attention_state(
            trace_active=bool(trace_sample.get("trace_active")),
            runtime_secs=max(0.0, now - watcher_started_epoch),
            long_running_secs=args.trace_long_running_secs,
            review_secs=args.trace_review_secs,
        )
        if trace_attention and not intentionally_waiting:
            payload["state"] = trace_attention
            payload["reason"] = "quiet_console_active_trace"
            post_trace_attention(
                args.dispatch_id,
                trace_attention,
                posted_trace_attention,
            )
        trace_active = bool(trace_sample.get("trace_active"))
        tail_age_s = _tail_mtime_age_s(tail, now=now)
        tree_writes: int | None = None
        tree_available = False
        socket_state = wedge_watch.SOCKET_UNKNOWN
        wedge_tree_cached = False
        wedge_tree_since: float | None = None

        def _probe_wedge_tree():
            return wedge_watch.count_tree_writes_since(
                tree_root,
                since_mtime=wedge_tree_since,
            )

        def _probe_wedge_socket() -> str:
            return wedge_watch.provider_socket_state(_worker_process_tree(args.pid))

        watchlisted = (
            wedge_idle_s > 0
            and worker_is_alive
            and not trace_active
            and not trace_attention
            and not terminal
            and wedge_watch.cheap_watchlist_join(tail_age_s, probation_s=wedge_idle_s)
        )
        if wedge_idle_s > 0:
            payload["wedge_tree_leg"] = {
                "kind": tree_leg.get("kind"),
                "reason": tree_leg.get("reason"),
                "scan_root": (
                    str(tree_leg["scan_root"]) if tree_leg.get("scan_root") else None
                ),
                "worker_cwd": tree_leg.get("worker_cwd"),
                "canonical_root": tree_leg.get("canonical_root"),
            }
        if watchlisted:
            if watchlisted_at_epoch is None:
                watchlisted_at_epoch = now
            tracked_worker_pgid = args.pgid or process_group_id(args.pid)
            pgid = tracked_worker_pgid or pgid
            cpu_sample = pgroup_cputime_snapshot(pgid)
            if cpu_sample is not None and prev_cputime_sample is not None:
                if prev_cputime_at_mono is not None:
                    sample_interval_s = now_mono - prev_cputime_at_mono
                elif prev_cputime_at_epoch is not None:
                    sample_interval_s = max(0.0, now - prev_cputime_at_epoch)
                if sample_interval_s is not None and sample_interval_s > 0:
                    cpu_delta_s = cputime_delta_seconds(prev_cputime_sample, cpu_sample)
                else:
                    sample_interval_s = None
            if cpu_sample is not None:
                prev_cputime_sample = cpu_sample
                prev_cputime_at_mono = now_mono
                prev_cputime_at_epoch = now
            cpu_busy = (
                cpu_delta_s is not None
                and sample_interval_s is not None
                and sample_interval_s > 0
                and cpu_delta_s > wedge_watch.CPU_EPSILON_S
            )
            # Moving CPU already makes the verdict live: classify_wedge_watch
            # checks it before the socket and before any missing probe, so the
            # tree and socket answers could not change it. Skip them.
            if not cpu_busy and (
                tree_leg.get("kind") == WEDGE_TREE_LEG_WORKER_CWD
                and isinstance(tree_root, Path)
                and tail_age_s is not None
            ):
                # Count writes since the tail went idle, not only since the
                # last 2s poll: a tree write 90s ago must still veto (the
                # tail lags while a worker edits).
                wedge_tree_since = now - tail_age_s
                event_snapshot = tree_monitor.snapshot()
                if event_snapshot is not None:
                    tree_sample = _count_from_snapshot(
                        event_snapshot, since_mtime=wedge_tree_since
                    )
                    # Confirmed by a fresh walk before entering wedged.
                    wedge_tree_cached = True
                else:
                    tree_sample, fresh = wedge_tree_probe.get(now_mono, _probe_wedge_tree)
                    wedge_tree_cached = not fresh
                tree_available = tree_sample.available
                tree_writes = tree_sample.count
            # The socket only decides the verdict once the tail, tree and CPU
            # all came back idle (classify_wedge_watch returns earlier
            # otherwise), so only then fork lsof.
            socket_decides = (
                not cpu_busy
                and tail_bytes_grown <= 0
                and tree_available
                and tree_writes == 0
                and cpu_delta_s is not None
                and sample_interval_s is not None
                and sample_interval_s > 0
            )
            if socket_decides:
                socket_state, fresh = wedge_socket_probe.get(now_mono, _probe_wedge_socket)
                if fresh and socket_state != wedge_watch.SOCKET_PROVIDER:
                    wedge_socket_probe.reset()
        else:
            watchlisted_at_epoch = None
            wedge_tree_probe.reset()
            wedge_socket_probe.reset()
            prev_cputime_sample = None
            prev_cputime_at_mono = None
            prev_cputime_at_epoch = None
        watchlisted_s = (
            max(0.0, now - watchlisted_at_epoch)
            if watchlisted and watchlisted_at_epoch is not None
            else None
        )
        if terminal and not (
            terminal.get("kind") == "BLOCKED" and worker_is_alive
        ):
            # A sign-off is not a recover event. Leave wedge classification
            # off this payload so the marker path can terminalize cleanly.
            previously_wedged = False
            last_wedge_verdict = None
        else:
            def _observe():
                return wedge_watch.observe_wedge(
                    dispatch_id=args.dispatch_id,
                    worker_alive=worker_is_alive and not trace_active and not trace_attention,
                    quiet_s=tail_age_s,
                    tail_delta_bytes=tail_bytes_grown,
                    probation_s=wedge_idle_s,
                    tree_writes=tree_writes,
                    tree_available=tree_available,
                    cpu_s=cpu_delta_s,
                    sample_interval_s=sample_interval_s,
                    socket_state=socket_state,
                    watchlisted_s=watchlisted_s,
                )

            observation = _observe()
            if (
                observation.verdict == wedge_watch.VERDICT_WEDGED
                and not previously_wedged
                and wedge_tree_cached
            ):
                # Entering wedged on a cached walk: confirm with a fresh one.
                # Once wedged, a cached walk only delays the recover event.
                tree_sample, _fresh = wedge_tree_probe.get(
                    now_mono, _probe_wedge_tree, force=True
                )
                tree_available = tree_sample.available
                tree_writes = tree_sample.count
                observation = _observe()
            wedge_applied = apply_wedge_watch_observation(
                payload,
                observation=observation,
                previously_wedged=previously_wedged,
                previous_verdict=last_wedge_verdict,
                dispatch_id=args.dispatch_id,
            )
            previously_wedged = bool(wedge_applied["wedged"])
            last_wedge_verdict = observation.verdict
            if wedge_applied["event"] == "enter":
                candidate_announced_at = now
            elif wedge_applied["event"] == "recover":
                candidate_announced_at = None
        last_observe_epoch = now
        payload["wedge_watch"] = dump_wedge_watch_state(
            cputime_sample=prev_cputime_sample,
            cputime_sampled_at=prev_cputime_at_epoch,
            candidate_announced_at=candidate_announced_at,
            watchlisted_at=watchlisted_at_epoch,
            last_observe_epoch=last_observe_epoch,
            last_verdict=last_wedge_verdict,
        )
        if low_power_relax:
            payload["low_power_relax"] = True
        if liveness_state == "wedged":
            wedge_streak += 1
            indeterminate_streak = 0
        elif liveness_state == LIVENESS_INDETERMINATE_STATE:
            indeterminate_streak += 1
            wedge_streak = 0
        else:
            wedge_streak = 0
            indeterminate_streak = 0
        idle_confirmed = (
            liveness_state == "wedged" and wedge_streak >= WEDGE_CONFIRM_SAMPLES
        )
        indeterminate_confirmed = (
            liveness_state == LIVENESS_INDETERMINATE_STATE
            and indeterminate_streak >= WEDGE_CONFIRM_SAMPLES
        )
        if terminal and terminal != terminal_seen:
            terminal_seen = terminal
            terminal_seen_at = active_monotonic()
            terminal_seen_size = (
                scan.terminal_observed_size
                if scan.terminal_observed_size is not None
                else size
            )
        if intentionally_waiting and worker_wait is not None:
            waiting_marker = next(
                (
                    marker
                    for marker in reversed(markers)
                    if _worker_wait_marker_matches(
                        marker,
                        worker_wait,
                        args.dispatch_id,
                    )
                ),
                None,
            )
            post_worker_wait_attention(
                args.dispatch_id,
                worker_wait,
                waiting_marker,
                posted_worker_wait_attention,
                published_marker=question_outbox_dir
                / f"{worker_wait.get('wait_id')}.published",
            )
            if (
                terminal_seen
                and _worker_wait_marker_matches(
                    terminal_seen,
                    worker_wait,
                    args.dispatch_id,
                )
            ):
                # The durable wait arm makes this an attention event, not a
                # dispatch terminal. The later reply/timeout output disproves
                # final-line status and receives a fresh idle budget.
                terminal_seen = None
                terminal_seen_at = None
                terminal_seen_size = None
                payload.pop("terminal_marker", None)
        elif (
            terminal_seen
            and wait_read_succeeded
            and _foreign_wait_owns_question_marker(
                terminal_seen,
                live_any_wait,
                worker_wait,
                args.dispatch_id,
            )
        ):
            # Exact question marker in this tail, but the live waiter is not
            # the tracked worker. Do not gate this dispatch on a question it
            # did not ask.
            terminal_seen = None
            terminal_seen_at = None
            terminal_seen_size = None
            payload.pop("terminal_marker", None)
        outbox_wait_id = None
        if terminal_seen and worker_is_alive and not intentionally_waiting:
            outbox_wait_id = _outbox_question_for_marker(
                question_outbox_dir,
                args.dispatch_id,
                terminal_seen,
                active_attempt_id=(
                    str(dispatch_record["attempt_id"])
                    if dispatch_record and dispatch_record.get("attempt_id")
                    else None
                ),
            )
        with contextlib.suppress(Exception):
            consume_worker_journal_outbox(
                question_outbox_dir,
                args.dispatch_id,
            )
        if outbox_wait_id:
            # The marker is the worker's live ask. Keep the process and
            # dispatch open while the watcher admits the outbox request, even
            # when journal projection is temporarily unavailable.
            terminal_seen = None
            terminal_seen_at = None
            terminal_seen_size = None
            payload.pop("terminal_marker", None)
            payload["worker_question_wait_id"] = outbox_wait_id
        if not outbox_wait_id:
            payload.pop("worker_question_wait_id", None)
        terminal_state = _marker_state(terminal_seen) if terminal_seen else None
        terminal_reason = f"marker:{terminal_seen['kind']}" if terminal_seen else None
        post_terminal_wait = (
            bool(terminal_seen)
            and args.stay_after_terminal
            and worker_is_alive
            and terminal_state == "complete"
        )
        if (
            post_terminal_wait
            and cpu_confirmed_idle(cpu_pct, args.cpu_epsilon)
            and args.max_idle_secs > 0
            and seconds_since_event >= args.max_idle_secs
        ):
            post_terminal_quiet_streak += 1
        else:
            post_terminal_quiet_streak = 0
        post_terminal_idle_confirmed = (
            post_terminal_quiet_streak >= WEDGE_CONFIRM_SAMPLES
        )
        previous_attention = (
            last_payload.get("attention_marker")
            if isinstance(last_payload, dict)
            else None
        )
        if isinstance(previous_attention, dict) and previous_attention.get("kind") == "BLOCKED":
            payload["attention_marker"] = dict(previous_attention)
        live_blocked_pending = bool(
            terminal_seen
            and terminal_seen.get("kind") == "BLOCKED"
            and goalflight_terminal.blocked_outcome_is_provisional(
                {
                    "terminal_marker": terminal_seen,
                    "attention_marker": terminal_seen,
                    "worker_identity_reason": identity_reason,
                },
                goalflight_terminal.worker_liveness_from_probe(
                    worker_is_alive, identity_reason
                ),
            )
        )
        if terminal_seen and terminal_seen.get("kind") == "COMPLETE":
            payload.pop("attention_marker", None)
        if live_blocked_pending and terminal_seen is not None:
            previous = payload.get("attention_marker")
            if not (
                isinstance(previous, dict)
                and previous.get("kind") == "BLOCKED"
                and previous.get("sequence", previous.get("line"))
                == terminal_seen.get("line")
                and previous.get("dispatch_id", args.dispatch_id)
                == args.dispatch_id
            ):
                payload["attention_marker"] = {
                    **terminal_seen,
                    "dispatch_id": args.dispatch_id,
                    "sequence": terminal_seen.get("line"),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            marker_sequence = terminal_seen.get("line")
            if (
                isinstance(marker_sequence, int)
                and not isinstance(marker_sequence, bool)
                and marker_sequence > 0
            ):
                attention_key = (args.dispatch_id, marker_sequence)
                if attention_key not in posted_live_blocked_attention:
                    try:
                        import goalflight_messages as gm

                        event_id = str(
                            uuid.uuid5(
                                uuid.NAMESPACE_URL,
                                "goalflight:live-blocked:"
                                f"{args.dispatch_id}:{marker_sequence}",
                            )
                        )
                        messages_dir = gm.default_messages_dir()
                        event_ts = live_blocked_attention_event_ts.get(attention_key)
                        if event_ts is None:
                            existing_event = next(
                                (
                                    envelope
                                    for envelope in gm.read_envelopes_tolerant(
                                        gm.inbox_path(messages_dir, args.dispatch_id),
                                        carrier_errors=[],
                                    )
                                    if envelope.get("id") == event_id
                                ),
                                None,
                            )
                            if (
                                isinstance(existing_event, dict)
                                and isinstance(existing_event.get("ts"), str)
                            ):
                                event_ts = str(existing_event["ts"])
                        if event_ts is None:
                            event_ts = datetime.now(timezone.utc).isoformat()
                        live_blocked_attention_event_ts[attention_key] = event_ts
                        attention_label = str(
                            (dispatch_record or {}).get("controller_label")
                            or controller_label
                            or ""
                        ).strip()
                        attention_root = (
                            (dispatch_record or {}).get("project_root")
                            or getattr(args, "project_root", None)
                        )
                        if not attention_label or not attention_root:
                            raise ValueError(
                                "live BLOCKED attention needs its dispatch controller"
                            )
                        gm.post_message(
                            dispatch_id=args.dispatch_id,
                            msg_type="controller-notice",
                            payload={
                                "text": "worker reported BLOCKED and is still running",
                                "marker_seq": marker_sequence,
                                "provisional": True,
                            },
                            messages_dir=messages_dir,
                            source={
                                "node": "local",
                                "adapter": "watcher",
                                "transport": "live-blocked-marker",
                            },
                            addressee=gm.controller_addressee(
                                attention_label,
                                project_root=attention_root,
                            ),
                            priority="urgent",
                            event_id=event_id,
                            event_ts=event_ts,
                        )
                        posted_live_blocked_attention.add(attention_key)
                    except Exception:
                        # Keep BLOCKED provisional and retry this stable event
                        # on the next poll if publication was unavailable.
                        pass
        if terminal_seen and not live_blocked_pending:
            payload["terminal_marker"] = terminal_seen
        elif live_blocked_pending:
            payload.pop("terminal_marker", None)
        post_terminal_wait_elapsed = (
            max(0.0, active_monotonic() - terminal_seen_at)
            if post_terminal_wait and terminal_seen_at is not None
            else None
        )
        post_terminal_action = "pending"
        if post_terminal_wait:
            post_terminal_action = _post_terminal_candidate_action(
                worker_alive=worker_is_alive,
                tail_grew=(
                    terminal_seen_size is not None and size > terminal_seen_size
                ),
                grace_expired=(
                    post_terminal_wait_elapsed is not None
                    and post_terminal_wait_elapsed >= POST_TERMINAL_EXIT_GRACE_SECS
                ),
                idle_confirmed=post_terminal_idle_confirmed,
            )
        if post_terminal_action == "discard":
            discarded_marker = terminal_seen
            log_marker = dict(discarded_marker or {})
            last_discarded_terminal_evidence = {
                "kind": str((discarded_marker or {}).get("kind") or ""),
                "dispatch_id_binding": args.dispatch_id,
                "offset": int(terminal_seen_size if terminal_seen_size is not None else size),
                "marker": dict(discarded_marker or {}),
            }
            print(
                "WATCHER-DISCARD "
                + json.dumps(
                    {
                        "marker": log_marker,
                        "reason": "worker_alive_tail_grew_since_marker",
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
            payload["discarded_terminal_marker"] = discarded_marker
            payload["last_discarded_terminal_evidence"] = dict(
                last_discarded_terminal_evidence
            )
            payload.pop("terminal_marker", None)
            terminal_seen = None
            terminal_seen_at = None
            terminal_seen_size = None
            wedge_streak = 0
            indeterminate_streak = 0
            post_terminal_quiet_streak = 0
            write_payload(
                payload,
                reason="discarded_terminal_marker:worker_alive_tail_grew_since_marker",
                terminal_write=False,
            )
            time.sleep(args.poll_secs)
            continue
        if post_terminal_wait and post_terminal_action == "terminalize":
            # Preserve the legacy backstop: report an inconclusive result and
            # leave a live worker running when it does not exit after RESULT.
            payload["state"] = "inconclusive_timeout"
            payload["terminal_pending_state"] = terminal_state
            if post_terminal_wait_elapsed is not None:
                payload["post_terminal_wait_elapsed_secs"] = round(
                    post_terminal_wait_elapsed, 3
                )
            payload["post_terminal_wait_limit_secs"] = POST_TERMINAL_EXIT_GRACE_SECS
            exit_reason = f"{terminal_reason}:post_terminal_idle_timeout"
            write_payload(payload, reason=exit_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = payload.get("reason", exit_reason)
            break
        reply_wait_arm_grace = bool(
            terminal_seen
            and terminal_seen.get("kind") in REPLY_WAIT_MARKER_KINDS
            and worker_is_alive
            and terminal_seen_at is not None
            and active_monotonic() - terminal_seen_at
            < max(WORKER_WAIT_ARM_GRACE_SECS, args.poll_secs * 2.0)
        )
        if question_outbox_mtime_ns is None and question_outbox_dir.is_dir():
            # A durable question remains watcher-owned until its controller
            # event and published marker both complete, even if the worker has
            # already exited in this poll.
            payload["state"] = "running_after_terminal" if terminal_seen else (
                "running" if worker_is_alive else "worker_dead"
            )
            payload["worker_question_publication_pending"] = True
            if terminal_seen:
                payload.pop("terminal_marker", None)
                payload["attention_marker"] = terminal_seen
                payload["terminal_pending_state"] = _marker_state(terminal_seen)
            write_payload(
                payload,
                reason="worker_question_publication_pending",
                terminal_write=False,
            )
            time.sleep(args.poll_secs)
            continue
        if (
            terminal_seen
            and terminal_seen.get("kind") == "USER-NEED"
            and isinstance(dispatch_record, dict)
            and dispatch_record.get("shape") == "acp"
        ):
            # ACP v1 asks end the provider turn. Publish the terminal request
            # and let the controller resume it as a child dispatch; the
            # bash-tail quiet-worker cleanup must never signal this process.
            payload["state"] = _marker_state(terminal_seen)
            payload["terminal_marker"] = terminal_seen
            exit_reason = "marker:USER-NEED:acp_turn_ended"
            write_payload(payload, reason=exit_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            break
        if (
            terminal_seen
            and not post_terminal_wait
            and not reply_wait_arm_grace
            and not live_blocked_pending
        ):
            payload["state"] = terminal_state
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = terminal_reason
            write_payload(payload, reason=terminal_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = payload.get("reason", exit_reason)
            break
        if (
            controller_pid
            and not alive(controller_pid)
            and _controller_dead_is_terminal(detached=bool(args.detached))
        ):
            # Controller disappearance is an observation, not worker evidence.
            # Recheck the identity-qualified worker after the controller probe so
            # every path to controller_dead is gated by current worker reality.
            payload["controller_alive"] = False
            worker_is_alive, identity_reason, current_identity = worker_alive(
                args.pid, expected_identity
            )
            payload["worker_alive"] = worker_is_alive
            payload["worker_identity_reason"] = identity_reason
            payload["worker_identity"] = _identity_token(current_identity)
            if not worker_is_alive or bool(trace_sample.get("trace_active")):
                reconciled = _final_terminal_marker(
                    tail,
                    ignore_prefix_lines=ignore_prefix_lines,
                    kimi_output=moonshot_family(args.agent),
                    expected_dispatch_id=args.dispatch_id,
                    muse_output=args.agent == "muse",
                    full_file_fallback=not worker_is_alive,
                    recover_final_response=not worker_is_alive,
                )
                if reconciled:
                    terminal_seen = reconciled
                    if worker_is_alive and terminal_seen.get("kind") == "BLOCKED":
                        payload.pop("terminal_marker", None)
                        payload["state"] = "watcher_stopped"
                        payload["terminal_pending_state"] = "blocked"
                    else:
                        payload["terminal_marker"] = terminal_seen
                        payload["state"] = _marker_state(terminal_seen)
                        exit_reason = f"marker:{terminal_seen['kind']}:final_reconciliation"
                        exit_code = _exit_code_for_state(payload["state"])
                        write_payload(payload, reason=exit_reason, terminal_write=True)
                        break
            if worker_is_alive:
                write_payload(payload, reason="controller_dead_worker_alive")
                time.sleep(args.poll_secs)
                continue
            payload["state"] = "orphaned"
            exit_reason = "controller_dead"
            exit_code = 3
            write_payload(payload, reason=exit_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = payload.get("reason", exit_reason)
            break
        if not worker_is_alive:
            reconciled = _final_terminal_marker(
                tail,
                ignore_prefix_lines=ignore_prefix_lines,
                kimi_output=moonshot_family(args.agent),
                expected_dispatch_id=args.dispatch_id,
                muse_output=args.agent == "muse",
                full_file_fallback=True,
                recover_final_response=True,
            )
            if not reconciled:
                recorded = _recorded_terminal_success_marker(
                    payload,
                    expected_dispatch_id=args.dispatch_id,
                )
                if (
                    recorded
                    and terminal
                    and recorded.get("line") == terminal.get("line")
                ):
                    # A generic last_marker can be a mid-tail prompt quote. It
                    # only wins after the same final-line scan validates it.
                    reconciled = recorded
            if reconciled:
                terminal_seen = reconciled
                payload["terminal_marker"] = terminal_seen
                payload["state"] = _marker_state(terminal_seen)
                exit_reason = f"marker:{terminal_seen['kind']}:final_reconciliation"
                exit_code = _exit_code_for_state(payload["state"])
            else:
                if bool(trace_sample.get("trace_active")):
                    # Re-check identity and output at the terminal boundary.
                    # A genuinely dead pid cannot keep its validated trace
                    # fresh, so this veto is bounded by the trace activity
                    # window without adding a separate confirmation counter.
                    worker_is_alive, identity_reason, current_identity = worker_alive(
                        args.pid, expected_identity
                    )
                    reconciled = _final_terminal_marker(
                        tail,
                        ignore_prefix_lines=ignore_prefix_lines,
                        kimi_output=moonshot_family(args.agent),
                        expected_dispatch_id=args.dispatch_id,
                        muse_output=args.agent == "muse",
                        full_file_fallback=True,
                        recover_final_response=not worker_is_alive,
                    )
                    if reconciled:
                        terminal_seen = reconciled
                        if worker_is_alive and terminal_seen.get("kind") == "BLOCKED":
                            payload["worker_alive"] = True
                            payload["worker_identity_reason"] = identity_reason
                            payload["worker_identity"] = _identity_token(current_identity)
                            payload.pop("terminal_marker", None)
                            payload["state"] = "watcher_stopped"
                            payload["terminal_pending_state"] = "blocked"
                            write_payload(
                                payload,
                                reason="pid_resolved_dead_active_trace_reverify",
                            )
                            time.sleep(args.poll_secs)
                            continue
                        payload["terminal_marker"] = terminal_seen
                        payload["state"] = _marker_state(terminal_seen)
                        exit_reason = f"marker:{terminal_seen['kind']}:trace_reconciliation"
                        exit_code = _exit_code_for_state(payload["state"])
                        write_payload(payload, reason=exit_reason, terminal_write=True)
                        break
                    payload["worker_alive"] = worker_is_alive
                    payload["worker_identity_reason"] = identity_reason
                    payload["worker_identity"] = _identity_token(current_identity)
                    payload["liveness_state"] = "running_via_trace"
                    write_payload(payload, reason="pid_resolved_dead_active_trace_reverify")
                    time.sleep(args.poll_secs)
                    continue
                # Output-is-truth veto, gated on ACTIVE growth (not the whole idle
                # window): the tracked pid is often a launcher/wrapper that exits while
                # a detached worker child keeps streaming. Veto worker_dead only while
                # the tail grew within the last couple of poll cycles. A worker that
                # emits a final line then crashes goes stale within ~2 polls -> caught
                # fast (crash-safe); a worker still streaming stays alive. Death stays
                # bounded by this small window, independent of --max-idle-secs.
                active_growth_window = max(args.poll_secs * 2.0, 0.2)
                if seconds_since_event < active_growth_window:
                    payload["state"] = "running"
                    payload["liveness_state"] = "running_via_output"
                    payload["worker_alive"] = True
                    write_payload(payload, reason="pid_resolved_dead_output_fresh")
                    time.sleep(args.poll_secs)
                    continue
                payload["state"] = "worker_dead"
                exit_reason = (
                    _worker_dead_no_marker_reason(
                        tail,
                        ignore_prefix_lines,
                        prompt_provenance_available=prompt_provenance_available,
                        prompt_path=ignore_prompt_path,
                        prompt_signature=ignore_prompt_signature,
                        last_marker=(
                            payload.get("last_marker")
                            if isinstance(payload.get("last_marker"), dict)
                            else None
                        ),
                        worker_cwd=tree_root,
                        started_epoch=watcher_started_epoch,
                        muse_output=args.agent == "muse",
                    )
                    if identity_reason == "dead"
                    else f"worker_identity_mismatch:{identity_reason}"
                )
                exit_code = 1
                if apply_tail_quota_status(payload, previous_state="worker_dead", previous_reason=exit_reason):
                    exit_reason = payload["reason"]
            write_payload(payload, reason=exit_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = payload.get("reason", exit_reason)
            break
        if liveness_state == "wedged":
            if idle_confirmed:
                terminal_liveness_exit = False
                if not post_terminal_wait:
                    if last_discarded_terminal_evidence:
                        evidence_kind = str(
                            last_discarded_terminal_evidence.get("kind") or "COMPLETE"
                        )
                        payload["state"] = "inconclusive_timeout"
                        payload["terminal_pending_state"] = _marker_state(
                            last_discarded_terminal_evidence
                        )
                        payload["last_discarded_terminal_evidence"] = dict(
                            last_discarded_terminal_evidence
                        )
                        exit_reason = (
                            f"marker:{evidence_kind}:post_terminal_idle_timeout"
                        )
                        exit_code = _exit_code_for_state(payload["state"])
                    else:
                        payload["state"] = "idle_timeout"
                        exit_reason = "idle_timeout"
                        exit_code = 2
                        if apply_tail_quota_status(
                            payload,
                            previous_state="idle_timeout",
                            previous_reason=exit_reason,
                        ):
                            exit_reason = payload["reason"]
                            exit_code = 1
                    terminal_liveness_exit = True
                if terminal_liveness_exit:
                    write_payload(payload, reason=exit_reason, terminal_write=True)
                    exit_code = _exit_code_for_state(payload["state"])
                    exit_reason = payload.get("reason", exit_reason)
                    break
        if (
            liveness_state == LIVENESS_INDETERMINATE_STATE
            and indeterminate_confirmed
        ):
            unknown_probes = []
            if live_descendants is None:
                unknown_probes.append("descendants")
            if tree_probe in {TREE_PROBE_SKIPPED, TREE_PROBE_UNAVAILABLE}:
                unknown_probes.append("tree_mtime")
            if cpu_pct is None:
                unknown_probes.append("cpu")
            payload["state"] = LIVENESS_INDETERMINATE_STATE
            payload["liveness_unknown_probes"] = unknown_probes
            exit_reason = (
                LIVENESS_INDETERMINATE_STATE + ":" + ",".join(unknown_probes)
                if unknown_probes
                else LIVENESS_INDETERMINATE_STATE
            )
            payload["reason"] = exit_reason
            if post_terminal_wait:
                payload["terminal_pending_state"] = terminal_state
                if post_terminal_wait_elapsed is not None:
                    payload["post_terminal_wait_elapsed_secs"] = round(
                        post_terminal_wait_elapsed, 3
                    )
            worker_disposition = terminate_indeterminate_worker(
                args.pid,
                pgid,
                expected_identity,
            )
            payload.update(worker_disposition)
            if worker_disposition.get("worker_alive") is False:
                payload["pgroup_cpu_pct"] = 0.0
            refreshed_dispatch_record = (
                _load_dispatch_record(args.dispatch_id) or dispatch_record
            )
            payload.update(
                release_indeterminate_capacity(
                    refreshed_dispatch_record,
                    worker_disposition=worker_disposition,
                    reason=exit_reason,
                )
            )
            exit_code = 2
            if apply_tail_quota_status(
                payload,
                previous_state=LIVENESS_INDETERMINATE_STATE,
                previous_reason=exit_reason,
            ):
                exit_reason = payload["reason"]
                exit_code = 1
            write_payload(payload, reason=exit_reason, terminal_write=True)
            exit_code = _exit_code_for_state(payload["state"])
            exit_reason = payload.get("reason", exit_reason)
            break
        if post_terminal_wait:
            payload["state"] = "running_after_terminal"
            payload["terminal_pending_state"] = terminal_state
            write_payload(payload, reason=f"{terminal_reason}:worker_alive", terminal_write=False)
        else:
            write_payload(payload)
        time.sleep(args.poll_secs)

    if pending_signal is not None:
        signame = getattr(signal.Signals(pending_signal), "name", str(pending_signal))
        exit_reason = f"signal:{signame}"
        flush_terminal_status(exit_reason)
        exit_code = 128 + pending_signal
    if dispatch_retired:
        print(
            "goalflight_watch: dispatch retired; prompt sidecar and status "
            f"are absent for {args.dispatch_id}",
            flush=True,
        )
        release_worker_probe()
        return 0 if pending_signal is None else 128 + pending_signal
    print(json.dumps({"state": payload["state"], "reason": exit_reason, "status_path": str(status_path)}, sort_keys=True))
    release_worker_probe()
    return exit_code


def main() -> int:
    previous_handlers = {}
    for signame in ("SIGTERM", "SIGHUP", "SIGINT"):
        signum = getattr(signal, signame, None)
        if signum is not None:
            previous_handlers[signum] = signal.getsignal(signum)
    try:
        return _main_impl()
    finally:
        for signum, handler in previous_handlers.items():
            with contextlib.suppress(OSError, ValueError):
                signal.signal(signum, handler)


if __name__ == "__main__":
    raise SystemExit(main())
