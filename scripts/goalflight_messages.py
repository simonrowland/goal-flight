#!/usr/bin/env python3
"""Marker → message envelope conversion and dispatch inbox (Track C Phase 0)."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping
import contextlib
from dataclasses import dataclass, field
import datetime as dt
import errno
from enum import Enum
import functools
import hashlib
import json
import math
import os
import re
import select
import shlex
import signal
import sqlite3
import socket
import stat
import subprocess
import tempfile
import threading
import uuid
from pathlib import Path
import sys
import time
from typing import Iterator, TextIO, TypeVar

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
# Removed DEFAULT_CONTRACT: its private generating-copy JSON path was superseded by EVENT_TYPE_REGISTRY.
AGGREGATE_SCHEMA = "goalflight.fleet.register.aggregate.v1"
INGESTION_ORDER_FILE = ".ingestion-order"
INGESTION_IDENTITY_FILE = ".ingestion-identities.json"
INGESTION_IDENTITY_SCHEMA = "goalflight.ingestion-identities.v1"
INGESTION_IDENTITY_DB = "ingestion-identities.sqlite3"
_HELD_MAIL_LOCKS: dict[tuple[int, int, Path], TextIO] = {}
_INBOX_CURSOR_KEY_FIELD = "_goalflight_inbox_cursor_key"
_INBOX_CURSOR_KEYS_FIELD = "_goalflight_inbox_cursor_keys"
_INBOX_SOURCE_PATHS_FIELD = "_goalflight_inbox_source_paths"
_INGESTION_ORDER_FIELD = "_goalflight_ingestion_order"
DEFAULT_RELAY_ITEM_LIMIT = 20
DEFAULT_RELAY_BYTE_LIMIT = 4096
TASKLESS_TERMINAL_STALE_AFTER = dt.timedelta(hours=24)
PROJECT_MAIL_ALIASES_ENV = "GOALFLIGHT_PROJECT_MAIL_ALIASES"
MIN_DERIVED_PROJECT_ALIAS_LEN = 4
_MONITOR_JOURNAL_PROBE_BUDGET_S = 0.05
_WORKER_JOURNAL_OUTBOX_SCHEMA = "goalflight.worker-journal-delivery.v1"
_WORKER_JOURNAL_OUTBOX_MAX_RECORDS_PER_PASS = 16
_WORKER_JOURNAL_OUTBOX_PASS_BUDGET_S = 0.2
_WORKER_JOURNAL_OUTBOX_QUARANTINE_SCAN_BYTES = 64 * 1024
_WORKER_JOURNAL_OUTBOX_MAX_PROJECTION_FAILURES = 3
_WORKER_JOURNAL_OUTBOX_RETRY_BASE_S = 0.25

sys.path.insert(0, str(SCRIPT_DIR))

import goalflight_compat  # noqa: E402
import goalflight_steer_mailbox  # noqa: E402
import goalflight_wake  # noqa: E402
from goalflight_liveness import host_slept_recently  # noqa: E402
from goalflight_watch import BLOCKING_TERMINAL_MARKERS, SUCCESS_TERMINAL_MARKERS  # noqa: E402

_EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS = (
    ImportError,
    OSError,
    TypeError,
    ValueError,
    sqlite3.DatabaseError,
    subprocess.SubprocessError,
)
_EXPECTED_OPTIONAL_ERRORS = _EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS + (RuntimeError,)


@dataclass(frozen=True)
class EventTypeRegistration:
    schema: str
    wake_class: str
    authoritative_state_source: str
    dedupe_semantics: str
    claim_required: bool
    orphan_disposition: str
    retention_class: str


# D13 is deliberately data, not scattered conditionals. Canonical types and the
# finite measured compatibility vocabulary are registered before ingress
# validation, while every unmeasured type remains a hard error.
EVENT_TYPE_REGISTRY: dict[str, EventTypeRegistration] = {
    "status": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "quiet", "worker-status",
        "origin_node+event_uuid", False, "quiet-expire", "quiet-7d",
    ),
    "monitor": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "quiet", "worker-status",
        "origin_node+event_uuid", False, "quiet-expire", "quiet-7d",
    ),
    "user_need": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.terminal-outbox+task-store",
        "attempt_id+transition_id|origin_node+event_uuid", True, "attention-item", "critical",
    ),
    "user_confirm": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.terminal-outbox",
        "attempt_id+transition_id", True, "attention-item", "critical",
    ),
    "result": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.terminal-outbox",
        "attempt_id+transition_id", True, "attention-item", "critical",
    ),
    "blocked": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.terminal-outbox",
        "attempt_id+transition_id", True, "attention-item", "critical",
    ),
    "advisory": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "service-observation",
        "origin_node+event_uuid", False, "held-for-recipient", "controller-mail",
    ),
    "steering": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "fleet-steering-register",
        "origin_node+event_uuid", True, "attention-item", "critical",
    ),
    "controller-question": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.attention-items",
        "origin_node+event_uuid", True, "attention-item", "critical",
    ),
    "controller-answer": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "controller-channel",
        "origin_node+event_uuid", False, "held-for-recipient", "controller-mail",
    ),
    "controller-notice": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "controller-channel",
        "origin_node+event_uuid", False, "held-for-recipient", "controller-mail",
    ),
    "controller-coordination": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.attention-items",
        "origin_node+event_uuid", True, "attention-item", "critical",
    ),
    "coordination": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "journal.attention-items",
        "origin_node+event_uuid", True, "attention-item", "critical",
    ),
    "notice": EventTypeRegistration(
        "goalflight.message.v1/payload.object", "waking", "controller-channel",
        "origin_node+event_uuid", False, "held-for-recipient", "controller-mail",
    ),
}

CANONICAL_EVENT_TYPES = frozenset(EVENT_TYPE_REGISTRY)

# Finite compatibility vocabulary measured from the cross-repository carrier
# fleet at the D13 cutover.  Each legacy spelling inherits one canonical
# lifecycle contract; anything outside this map still fails closed at ingress.
EVENT_TYPE_COMPATIBILITY_ALIASES: dict[str, str] = {
    "ack": "advisory",
    "bug-fix-handoff": "advisory",
    "bug-haul": "advisory",
    "canonization-update": "advisory",
    "catalog-asks-response": "advisory",
    "catalog-handoff": "advisory",
    "catalog-handoff-ack": "advisory",
    "catalog-integration-ack": "advisory",
    "catalog-state-consolidation": "advisory",
    "catalog-update": "advisory",
    "consolidation-request": "advisory",
    "controller-handoff": "advisory",
    "controller-note": "advisory",
    "controller_coordination": "advisory",
    "controller_report": "advisory",
    "controller_request": "advisory",
    "coord": "advisory",
    "coordination-answer": "advisory",
    "coordination-update": "advisory",
    "corpus-merge-notice": "advisory",
    "defect-notice": "advisory",
    "fea-contract-ready": "advisory",
    "finding": "advisory",
    "fki-ref-fixed": "advisory",
    "forensics": "advisory",
    "idea-relay": "advisory",
    "merge-ack": "advisory",
    "merge-package-handoff": "advisory",
    "merge-request": "advisory",
    "note": "advisory",
    "patch": "advisory",
    "qa-bug": "advisory",
    "qa-complete": "advisory",
    "qa-round": "advisory",
    "question": "advisory",
    "raise-coordination": "advisory",
    "reply": "advisory",
    "request": "advisory",
    "ruling": "advisory",
    "sequencing-decision": "advisory",
    "sequencing-reconcile": "advisory",
    "steer": "steering",
    "user_confirm_reply": "user_confirm",
    "web-fix-block-handoff": "advisory",
}
EVENT_TYPE_REGISTRY.update(
    {
        alias: EVENT_TYPE_REGISTRY[canonical]
        for alias, canonical in EVENT_TYPE_COMPATIBILITY_ALIASES.items()
    }
)


def canonical_event_type(msg_type: str) -> str:
    return EVENT_TYPE_COMPATIBILITY_ALIASES.get(msg_type, msg_type)


def event_type_registration(msg_type: object) -> EventTypeRegistration:
    if not isinstance(msg_type, str) or msg_type not in EVENT_TYPE_REGISTRY:
        raise MessageError(
            "unregistered message type; expected one of "
            + ", ".join(sorted(EVENT_TYPE_REGISTRY))
        )
    return EVENT_TYPE_REGISTRY[msg_type]


def event_wake_class(msg_type: str, payload: object = None) -> str:
    registration = event_type_registration(msg_type)
    if (
        msg_type == "user_need"
        and isinstance(payload, dict)
        and payload.get("nudge_kind") in TASK_STORE_STATUS_NUDGE_KINDS
    ):
        return "quiet"
    return registration.wake_class

MARKER_TO_TYPE: dict[str, str] = {
    "STATUS": "status",
    "STEER-ACK": "monitor",
    "USER-NEED": "user_need",
    "USER-CONFIRM": "user_confirm",
    **{kind: "result" for kind in SUCCESS_TERMINAL_MARKERS},
    **{kind: "blocked" for kind in BLOCKING_TERMINAL_MARKERS - {"USER-NEED", "USER-CONFIRM"}},
}

PRIORITY_BY_TYPE: dict[str, str] = {
    "user_need": "urgent",
    "user_confirm": "urgent",
    "blocked": "urgent",
}
# Typed controller channel. The unprefixed values are legacy envelopes that the
# aggregate already accepts; keeping one set prevents delivery and relay drift.
CONTROLLER_CHANNEL_TYPES = frozenset(
    {
        "controller-question",
        "controller-answer",
        "controller-notice",
        "controller-coordination",
        "coordination",
        "notice",
    }
)
# Typed aliases that may carry a controller addressee without joining the
# controller-channel aggregate. This is how a side controller lands a patch on
# main without pushing to the remote.
CONTROLLER_ADDRESSEE_TYPES = CONTROLLER_CHANNEL_TYPES | frozenset(
    {
        "merge-request",
        "patch",
        "finding",
    }
)
# advisory's lifecycle aliases that are dispatch-scoped worker mail, not
# controller correspondence. Everything else that canonicalizes to advisory
# is the junk drawer (note, defect-notice, qa-bug, controller-note, …).
WORKER_SAFE_ADVISORY_ALIASES = frozenset({"ack"})
# CLI ``post --type`` working set shown in --help. EVENT_TYPE_REGISTRY and the
# alias map stay intact for library, MCP, and ingress. Hidden aliases still
# parse (``steer`` is a first-class fleet-register type) but are not advertised.
# ``advisory`` and the rest of its junk-drawer aliases bounce at the CLI.
POST_CLI_TYPES = frozenset(
    {
        "ack",
        "blocked",
        "controller-answer",
        "controller-coordination",
        "controller-notice",
        "controller-question",
        "coordination",
        "finding",
        "merge-request",
        "notice",
        "patch",
        "result",
        "status",
        "steering",
        "user_need",
    }
)
POST_CLI_HIDDEN_TYPES = frozenset({"steer"})
_STDIN_TEXT_FILE_NAMES = frozenset({"-", "/dev/stdin"})
# Removed CONTROLLER_LISTENER_ESCALATION_TYPES: its partial set was superseded by registry wake classes.
TASK_STORE_STATUS_NUDGE_KINDS = frozenset({"parallel-ready", "resume-ready", "done-suggest"})
NON_ERROR_UNDELIVERED_STATUSES = frozenset({"terminal_recorded_only", "worker_view_queued"})
CONTROLLER_ADDRESSEE_KIND = "controller"


def _is_task_store_nudge_replacement(previous: object, replacement: object) -> bool:
    """Whether two task-store nudges share an explicit replacement identity."""
    def identity(envelope: object) -> tuple[str, str, str, str] | None:
        if not isinstance(envelope, dict) or envelope.get("type") != "user_need":
            return None
        payload = envelope.get("payload")
        source = envelope.get("source")
        if not isinstance(payload, dict) or not isinstance(source, dict):
            return None
        nudge_kind = str(payload.get("nudge_kind") or "")
        project_root = str(payload.get("project_root") or "")
        dispatch_id = str(envelope.get("dispatch_id") or "")
        origin_node = str(source.get("node") or "")
        if (
            nudge_kind not in TASK_STORE_STATUS_NUDGE_KINDS
            or not project_root
            or not dispatch_id
            or not origin_node
            or source.get("adapter") != "task-store"
        ):
            return None
        return dispatch_id, origin_node, nudge_kind, project_root

    previous_identity = identity(previous)
    return previous_identity is not None and previous_identity == identity(replacement)


STREAM_TOKEN_MAX = 255
# One 255-byte dispatch id, eight 20-digit counters, and 512 bytes of JSON keys,
# punctuation, booleans, and schema text is larger than any valid cursor.
_WORKER_JOURNAL_OUTBOX_CURSOR_MAX_BYTES = STREAM_TOKEN_MAX + 8 * 20 + 512
STREAM_TOKEN_RE = re.compile(
    rf"[A-Za-z0-9](?:[A-Za-z0-9._:@+\-]{{0,{STREAM_TOKEN_MAX - 2}}}[A-Za-z0-9])?\Z"
)
MESSAGE_TYPE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z")
AUTHOR_DIGEST_RE = re.compile(r"[0-9a-f]{16}\Z")
RFC3339_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})\Z"
)
MESSAGE_PRIORITIES = frozenset({"normal", "urgent"})
MAX_SOURCE_VALUE_LENGTH = 128
# Stamped as source.controller_label when controller-transport mail is posted
# by a process whose controller identity genuinely cannot be established. An
# absent field invites the reader to guess a sender; the explicit sentinel
# states that attribution is unknown. Never a fallback label.
UNKNOWN_CONTROLLER_LABEL = "UNKNOWN"
MAX_PROJECT_ROOT_LENGTH = 4096
QUARANTINE_BYTES_LIMIT = 256
MAX_JSON_DEPTH = 32
MAX_ENVELOPE_JSON_BYTES = 1_048_576
MAX_PAYLOAD_JSON_BYTES = 786_432
_WORKER_JOURNAL_OUTBOX_MAX_RECORD_BYTES = 2 * MAX_ENVELOPE_JSON_BYTES + 8192
_WORKER_JOURNAL_OUTBOX_MAX_BYTES_PER_PASS = 4 * MAX_ENVELOPE_JSON_BYTES
_CARRIER_RECOVERY_QUARANTINE_REASON_BYTES = 4_096

REQUIRED_ENVELOPE_FIELDS = (
    "schema",
    "schema_version",
    "id",
    "dispatch_id",
    "seq",
    "ts",
    "source",
    "type",
    "payload",
)


class MessageError(Exception):
    pass


class JournalRetryableError(MessageError):
    """A journal projection write was deferred and should be retried."""


class CarrierReadStatus(str, Enum):
    OK = "ok"
    CORRUPT_RECORDS_QUARANTINED = "corrupt-records-quarantined"
    CARRIER_UNREADABLE = "CARRIER-UNREADABLE"
    CARRIER_MISSING = "CARRIER-MISSING"


@dataclass(frozen=True)
class CarrierReadRecord:
    line_no: int
    offset: int
    next_offset: int
    envelope: dict | None
    error: dict[str, object] | None


@dataclass(frozen=True)
class CarrierRecoverySlice:
    data: bytes
    bytes_read: int
    next_offset: int
    device: int
    inode: int
    file_size: int
    data_offset: int
    skipped_line: CarrierReadRecord | None
    skipping_line: bool
    skipped_line_offset: int | None


@dataclass(frozen=True)
class CarrierReadResult:
    status: CarrierReadStatus
    envelopes: tuple[dict, ...]
    errors: tuple[dict[str, object], ...]
    records: tuple[CarrierReadRecord, ...] = ()


def require_positive_int_seq(value: object, *, path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise MessageError(f"{path}: seq must be an integer >= 1")
    if value < 1:
        raise MessageError(f"{path}: seq must be an integer >= 1")
    return value


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def emit_not_recorded(reason: object, next_command: str) -> None:
    """Report one refused or failed write with a concrete recovery command."""
    detail = str(reason).replace("\r", " ").replace("\n", " ").strip()
    command = " ".join(str(next_command).split())
    print(f"NOT RECORDED: {detail or 'write failed'}; next: {command}", file=sys.stderr)


def emit_recorded_not_delivered(reason: object, next_command: str) -> None:
    """Report a durable write whose delivery needs recovery."""
    detail = str(reason).replace("\r", " ").replace("\n", " ").strip()
    command = " ".join(str(next_command).split())
    print(
        f"RECORDED, NOT DELIVERED: {detail or 'worker delivery failed'}; next: {command}",
        file=sys.stderr,
    )


def default_messages_dir() -> Path:
    return goalflight_compat.resolve_env_path(
        "GOALFLIGHT_MESSAGES_DIR", Path.home() / ".goal-flight" / "messages"
    )


def default_fleet_dir() -> Path:
    return goalflight_compat.resolve_env_path(
        "GOALFLIGHT_FLEET_DIR", Path.home() / ".goal-flight" / "fleet"
    )


def validate_stream_id(dispatch_id: object, *, path: str = "dispatch_id") -> str:
    if not isinstance(dispatch_id, str) or not STREAM_TOKEN_RE.fullmatch(dispatch_id):
        raise MessageError(
            f"{path}: expected a 1..{STREAM_TOKEN_MAX} character stream token "
            "using letters, digits, '.', '_', ':', '@', '+', or '-'"
        )
    return dispatch_id


def _validate_post_stream_id(dispatch_id: object, *, path: str = "dispatch_id") -> str:
    if isinstance(dispatch_id, str) and (
        not dispatch_id.strip()
        or dispatch_id in {"None", "none", "null", "NULL", "undefined"}
    ):
        raise MessageError(f"{path}: dispatch id is unset; pass a real stream id")
    return validate_stream_id(dispatch_id, path=path)


def _lexical_absolute(path: Path) -> Path:
    return Path(os.path.abspath(os.fspath(path)))


def _canonical_jsonl_path(
    path: Path,
    *,
    allow_quarantine: bool = False,
    verify_identity: bool = False,
) -> Path:
    lexical = _lexical_absolute(Path(path))
    if lexical.suffix != ".jsonl":
        raise MessageError(f"{path}: carrier must be a .jsonl file")
    if lexical.name.endswith(".quarantine.jsonl") and not allow_quarantine:
        raise MessageError(f"{path}: quarantine sidecar is not an event carrier")
    if lexical.is_symlink():
        raise MessageError(f"{path}: symlinked inbox refused")
    resolved_parent = lexical.parent.resolve(strict=False)
    if lexical.exists():
        try:
            mode = os.lstat(lexical).st_mode
        except OSError as exc:
            raise MessageError(f"{path}: cannot stat carrier: {exc}") from exc
        if not stat.S_ISREG(mode):
            raise MessageError(f"{path}: inbox is not a regular file; refusing access")
    # Resolve the parent but retain the lexical final component. Final-component
    # symlink authority belongs to O_NOFOLLOW + fstat at the actual open.
    resolved = resolved_parent / lexical.name
    if resolved.parent != resolved_parent:
        raise MessageError(f"{path}: resolved carrier escapes its stream directory")
    if verify_identity and lexical.exists() and resolved.exists():
        try:
            if os.lstat(lexical).st_ino != os.stat(resolved).st_ino:
                # The name changed identity between the regular-file check and
                # resolution (review round 3 finding 5's swap window). Refuse
                # rather than operate on whichever file won the race; the
                # O_NOFOLLOW + fstat checks at every open remain the final
                # authority on what actually gets read or written.
                raise MessageError(
                    f"{path}: carrier identity changed during resolution; refusing"
                )
        except OSError as exc:
            raise MessageError(f"{path}: cannot verify carrier identity: {exc}") from exc
    return resolved


def inbox_path(messages_dir: Path, dispatch_id: str) -> Path:
    token = validate_stream_id(dispatch_id)
    lexical_base = _lexical_absolute(Path(messages_dir))
    resolved_base = lexical_base.resolve(strict=False)
    candidate = _canonical_jsonl_path(lexical_base / f"{token}.jsonl")
    if candidate.parent != resolved_base:
        raise MessageError(f"dispatch_id: resolved inbox escapes messages directory: {dispatch_id!r}")
    return candidate


def _reject_casefold_stream_collision(messages_dir: Path, dispatch_id: str) -> None:
    """Reject a case-only carrier name collision before any post write."""
    token = validate_stream_id(dispatch_id)
    directory = _lexical_absolute(Path(messages_dir))
    try:
        entries = list(directory.iterdir())
    except FileNotFoundError:
        return
    except OSError as exc:
        raise MessageError(f"cannot inspect message directory {directory}: {exc}") from exc
    requested = token.casefold()
    for entry in sorted(entries, key=lambda candidate: candidate.name):
        name = entry.name
        if not name.endswith(".jsonl") or name.endswith(".quarantine.jsonl"):
            continue
        existing = name[: -len(".jsonl")]
        if (
            existing != token
            and existing.casefold() == requested
            and STREAM_TOKEN_RE.fullmatch(existing)
        ):
            raise MessageError(
                "dispatch_id case collision: requested "
                f"{token!r} conflicts with existing carrier id {existing!r} "
                f"at {entry}; dispatch ids are case-sensitive"
            )


def mail_lock_path(path: Path) -> Path:
    lexical = _lexical_absolute(Path(path))
    resolved = lexical.parent.resolve(strict=False) / lexical.name
    return resolved.with_name(f".{resolved.name}.lock")


@contextlib.contextmanager
def mail_lock(path: Path, *, timeout_secs: float | None = None):
    lock = mail_lock_path(path)
    # Re-entry (including a Python signal handler) must use the same open-file
    # description, but the registry is NOT proof of ownership: always flock it.
    # Threads and fresh calls in forked children still contend normally.
    owner = (os.getpid(), threading.get_ident(), lock)
    held = _HELD_MAIL_LOCKS.get(owner)
    # A terminating handler can interrupt registry deletion during cleanup.
    # The owning context still closes its handle; never reuse that stale entry.
    if held is not None and held.closed:
        held = None
    lock.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if lock.is_symlink():
        raise MessageError(f"{lock}: symlinked lock refused")
    flags = os.O_RDWR | os.O_CREAT
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if held is None:
        try:
            fd = os.open(lock, flags, 0o600)
        except OSError as exc:
            raise MessageError(f"{lock}: cannot open carrier lock: {exc}") from exc
        handle = os.fdopen(fd, "r+", encoding="utf-8")
    else:
        handle = contextlib.nullcontext(held)
    with handle as fh:
        acquired = False
        try:
            # Publish the descriptor before flock: a signal may interrupt the
            # syscall after acquisition but before Python regains control.
            _HELD_MAIL_LOCKS[owner] = fh
            if timeout_secs is None:
                goalflight_compat.flock(fh, goalflight_compat.LOCK_EX)
            else:
                try:
                    timeout = float(timeout_secs)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError("carrier lock timeout must be a number") from exc
                if not math.isfinite(timeout) or timeout < 0:
                    raise ValueError("carrier lock timeout must be finite and >= 0")
                deadline = time.monotonic() + timeout
                while True:
                    try:
                        goalflight_compat.flock(
                            fh,
                            goalflight_compat.LOCK_EX | goalflight_compat.LOCK_NB,
                        )
                        break
                    except OSError as exc:
                        if (
                            not isinstance(exc, BlockingIOError)
                            and exc.errno
                            not in {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK}
                        ):
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError(
                                f"{lock}: mailbox lock busy for {timeout:g}s"
                            ) from exc
                        time.sleep(min(0.01, remaining))
            acquired = True
            yield
        finally:
            if held is None:
                try:
                    # A fork inherits this context and open-file description.
                    # Child cleanup closes its copy without unlocking the parent.
                    if acquired and os.getpid() == owner[0]:
                        goalflight_compat.flock(fh, goalflight_compat.LOCK_UN)
                finally:
                    del _HELD_MAIL_LOCKS[owner]


def _next_ingestion_order(messages_dir: Path) -> int:
    """Allocate a controller-local causal order that survives restarts and clock rollback."""
    path = messages_dir / INGESTION_ORDER_FILE
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with mail_lock(path, timeout_secs=5.0):
        try:
            previous = max(0, int(path.read_text(encoding="utf-8").strip()))
        except (OSError, TypeError, ValueError, UnicodeDecodeError):
            previous = 0
        order = max(previous + 1, time.time_ns())
        tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(f"{order}\n", encoding="utf-8")
            os.replace(tmp, path)
        finally:
            with contextlib.suppress(OSError):
                tmp.unlink()
    return order


def _load_ingestion_identity_orders(path: Path) -> dict[str, int]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise MessageError(f"{path}: invalid ingestion identity store: {exc}") from exc
    if (
        not isinstance(raw, dict)
        or raw.get("schema") != INGESTION_IDENTITY_SCHEMA
        or raw.get("schema_version") != 1
        or not isinstance(raw.get("orders"), dict)
    ):
        raise MessageError(f"{path}: unsupported ingestion identity store")
    orders: dict[str, int] = {}
    for identity, value in raw["orders"].items():
        if not isinstance(identity, str) or isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise MessageError(f"{path}: invalid ingestion identity entry")
        orders[identity] = value
    return orders


def _ingestion_identity_hash(envelope: dict) -> str:
    return hashlib.sha256(_canonical_envelope_identity(envelope).encode("utf-8")).hexdigest()


_INGESTION_IDENTITY_TABLE = (
    "CREATE TABLE identities("
    "identity_hash TEXT PRIMARY KEY, "
    "ingestion_order INTEGER NOT NULL CHECK (ingestion_order >= 1)"
    ") WITHOUT ROWID"
)


def _create_ingestion_identity_db(db_path: Path) -> None:
    """Build the store in a temp file and link it into place, so any file at
    ``db_path`` already has its table and WAL mode. Caller holds the lock."""
    tmp = db_path.with_name(f".{db_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with contextlib.closing(sqlite3.connect(tmp, isolation_level=None)) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(_INGESTION_IDENTITY_TABLE)
        with contextlib.suppress(FileExistsError):
            os.link(tmp, db_path)
    except (OSError, sqlite3.Error) as exc:
        raise MessageError(f"{db_path}: cannot create ingestion identity store: {exc}") from exc
    finally:
        for leftover in (tmp, tmp.with_name(tmp.name + "-wal"), tmp.with_name(tmp.name + "-shm")):
            with contextlib.suppress(OSError):
                leftover.unlink()


def _open_ingestion_identity_db(db_path: Path) -> sqlite3.Connection:
    """Open an existing store read-write without ever creating one.

    A file without the ``identities`` table is corrupt (the store is only
    ever linked into place complete), so it fails closed rather than reading
    as an empty map.
    """
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=rw", uri=True, timeout=5.0, isolation_level=None)
    except sqlite3.Error as exc:
        raise MessageError(f"{db_path}: cannot open ingestion identity store: {exc}") from exc
    try:
        found = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'identities'"
        ).fetchone()
    except sqlite3.Error as exc:
        conn.close()
        raise MessageError(f"{db_path}: invalid ingestion identity store: {exc}") from exc
    if found is None:
        conn.close()
        raise MessageError(f"{db_path}: invalid ingestion identity store: no identities table")
    return conn


def _select_ingestion_order(conn: sqlite3.Connection, db_path: Path, identity_hash: str) -> int | None:
    try:
        row = conn.execute(
            "SELECT ingestion_order FROM identities WHERE identity_hash = ?", (identity_hash,)
        ).fetchone()
    except sqlite3.Error as exc:
        raise MessageError(f"{db_path}: unreadable ingestion identity store: {exc}") from exc
    if row is None:
        return None
    value = row[0]
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise MessageError(f"{db_path}: invalid ingestion identity entry")
    return value


def _read_shard_ingestion_identities(shard_dir: Path) -> list[tuple[str, int]]:
    """Entries of the short-lived per-identity shard layout, keyed by the same sha256."""
    rows = []
    for entry in sorted(shard_dir.glob("[0-9a-f][0-9a-f]/*")):
        if entry.name.startswith(".") or not entry.is_file():
            continue
        try:
            value = int(entry.read_text(encoding="utf-8").strip())
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise MessageError(f"{entry}: invalid ingestion identity shard entry: {exc}") from exc
        if len(entry.name) != 64 or value < 1:
            raise MessageError(f"{entry}: invalid ingestion identity shard entry")
        rows.append((entry.name, value))
    return rows


def _interim_ingestion_sources(messages_dir: Path) -> tuple[Path, Path]:
    return (
        messages_dir / f"{INGESTION_IDENTITY_FILE}.migrated",
        messages_dir / ".ingestion-identities.d",
    )


def _read_ingestion_source(map_path: Path) -> list[tuple[str, int]]:
    if map_path.is_dir():
        return _read_shard_ingestion_identities(map_path)
    return [
        (hashlib.sha256(identity.encode("utf-8")).hexdigest(), order)
        for identity, order in _load_ingestion_identity_orders(map_path).items()
    ]


def _ingestion_source_signature(path: Path) -> tuple[int, int, int] | None:
    try:
        st = path.stat()
    except FileNotFoundError:
        return None
    return (st.st_ino, st.st_mtime_ns, st.st_size)


def _prepare_interim_ingestion_imports(
    messages_dir: Path,
) -> list[tuple[Path, tuple[int, int, int] | None, list[tuple[str, int]]]]:
    """Read the interim stores before taking the lock.

    Nothing writes them any more, and reading ~50k shard files takes ~10 s,
    far past the 5 s other callers wait on the ingestion lock.
    """
    prepared = []
    for path in _interim_ingestion_sources(messages_dir):
        signature = _ingestion_source_signature(path)
        if signature is not None:
            prepared.append((path, signature, _read_ingestion_source(path)))
    return prepared


def _import_legacy_ingestion_identities(
    conn: sqlite3.Connection,
    db_path: Path,
    messages_dir: Path,
    prepared: list[tuple[Path, tuple[int, int, int] | None, list[tuple[str, int]]]] = (),
) -> None:
    """Fold the legacy stores into SQLite without changing any stored order.

    The legacy map keyed full canonical envelopes (~3.6 KB each) and was read
    in full on every ingestion and rewritten in full on every new identity:
    179 MB per call at 49,675 identities. Caller holds the ingestion mail lock.

    Sources, oldest assignment first, so INSERT OR IGNORE keeps the earliest
    order any store gave an identity:
      1. ``.ingestion-identities.json.migrated`` - the full map an interim
         shard build renamed aside on 2026-09-23;
      2. ``.ingestion-identities.d/`` - that shard build's per-identity entries;
      3. ``.ingestion-identities.json`` - the live map. Processes still on the
         old code recreate it, so this also runs whenever it reappears.
    Sources 1-2 arrive pre-read (``prepared``) and are skipped if another
    process already imported them, or re-read under the lock if they changed
    since. All sources import in one transaction and
    are renamed aside only after it commits, so a failure leaves every source
    in place for the next attempt.
    """
    sources = []
    for path, signature, rows in prepared:
        current = _ingestion_source_signature(path)
        if current is None:
            continue
        sources.append((path, rows if current == signature else _read_ingestion_source(path)))
    legacy = messages_dir / INGESTION_IDENTITY_FILE
    if legacy.exists():
        sources.append((legacy, _read_ingestion_source(legacy)))
    if not sources:
        return
    conflicts = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "CREATE TEMP TABLE IF NOT EXISTS legacy_import("
                "identity_hash TEXT PRIMARY KEY, ingestion_order INTEGER NOT NULL)"
            )
            for _, rows in sources:
                conn.execute("DELETE FROM legacy_import")
                conn.executemany("INSERT OR REPLACE INTO legacy_import VALUES (?, ?)", rows)
                conn.execute(
                    "INSERT OR IGNORE INTO identities SELECT identity_hash, ingestion_order FROM legacy_import"
                )
                conflicts += conn.execute(
                    "SELECT count(*) FROM legacy_import JOIN identities USING (identity_hash) "
                    "WHERE legacy_import.ingestion_order != identities.ingestion_order"
                ).fetchone()[0]
            conn.execute("DELETE FROM legacy_import")
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
            raise
    except sqlite3.Error as exc:
        raise MessageError(f"{db_path}: legacy ingestion identity import failed: {exc}") from exc
    if conflicts:
        print(
            f"goalflight_messages: {messages_dir}: kept {conflicts} stored ingestion order(s) "
            "that a legacy store disagreed with",
            file=sys.stderr,
        )
    for map_path, _ in sources:
        try:
            os.replace(map_path, map_path.with_name(f"{map_path.name}.imported-{uuid.uuid4().hex}"))
        except OSError as exc:
            raise MessageError(f"{map_path}: imported but could not be renamed aside: {exc}") from exc


def _ingestion_order_for_envelope(messages_dir: Path, envelope: dict) -> int:
    """Assign one durable controller-local order per canonical event identity.

    Rows are only ever added (INSERT OR IGNORE), so a lock-free SELECT that
    finds one is final. A miss takes the legacy map's mail lock, which also
    excludes writers still running the old code, then imports any legacy map,
    rechecks, and allocates from the shared ``.ingestion-order`` counter.
    """
    identity_hash = _ingestion_identity_hash(envelope)
    db_path = messages_dir / INGESTION_IDENTITY_DB
    if db_path.exists():
        with contextlib.closing(_open_ingestion_identity_db(db_path)) as conn:
            existing = _select_ingestion_order(conn, db_path, identity_hash)
        if existing is not None:
            return existing
    prepared = _prepare_interim_ingestion_imports(messages_dir)
    path = messages_dir / INGESTION_IDENTITY_FILE
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with mail_lock(path, timeout_secs=5.0):
        if not db_path.exists():
            _create_ingestion_identity_db(db_path)
        with contextlib.closing(_open_ingestion_identity_db(db_path)) as conn:
            _import_legacy_ingestion_identities(conn, db_path, messages_dir, prepared)
            existing = _select_ingestion_order(conn, db_path, identity_hash)
            if existing is not None:
                return existing
            order = _next_ingestion_order(messages_dir)
            try:
                conn.execute(
                    "INSERT OR IGNORE INTO identities(identity_hash, ingestion_order) VALUES (?, ?)",
                    (identity_hash, order),
                )
            except sqlite3.Error as exc:
                raise MessageError(f"{db_path}: ingestion identity insert failed: {exc}") from exc
            stored = _select_ingestion_order(conn, db_path, identity_hash)
            if stored is None:
                raise MessageError(f"{db_path}: ingestion identity insert did not persist")
            return stored


def _bounded_nonblank_string(value: object, *, path: str, limit: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise MessageError(f"{path}: expected 1..{limit} non-blank characters")
    return value


def _validate_rfc3339(value: object, *, path: str) -> str:
    if not isinstance(value, str) or len(value) > 64 or not RFC3339_RE.fullmatch(value):
        raise MessageError(f"{path}: expected an RFC3339 timestamp with timezone")
    try:
        parsed = dt.datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise MessageError(f"{path}: invalid RFC3339 timestamp: {exc}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MessageError(f"{path}: RFC3339 timestamp must include a timezone")
    return value


def _validate_json_tree(
    value: object,
    *,
    path: str,
    depth: int = 0,
    ancestors: frozenset[int] = frozenset(),
) -> None:
    if depth > MAX_JSON_DEPTH:
        raise MessageError(f"{path}: JSON nesting exceeds maximum depth {MAX_JSON_DEPTH}")
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise MessageError(f"{path}: non-finite JSON number refused")
        return
    if isinstance(value, (dict, list)):
        identity = id(value)
        if identity in ancestors:
            raise MessageError(f"{path}: cyclic JSON value refused")
        nested_ancestors = ancestors | {identity}
        if isinstance(value, dict):
            for key, nested in value.items():
                if not isinstance(key, str):
                    raise MessageError(f"{path}: JSON object keys must be strings")
                _validate_json_tree(
                    nested,
                    path=f"{path}.{key}",
                    depth=depth + 1,
                    ancestors=nested_ancestors,
                )
        else:
            for index, nested in enumerate(value):
                _validate_json_tree(
                    nested,
                    path=f"{path}[{index}]",
                    depth=depth + 1,
                    ancestors=nested_ancestors,
                )
        return
    raise MessageError(f"{path}: value of type {type(value).__name__} is not JSON-serializable")


def _canonical_json_text(value: object, *, path: str, byte_limit: int) -> str:
    _validate_json_tree(value, path=path)
    try:
        serialized = json.dumps(
            value,
            allow_nan=False,
            ensure_ascii=False,
            sort_keys=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise MessageError(f"{path}: JSON serialization refused: {type(exc).__name__}: {exc}") from exc
    size = len(serialized.encode("utf-8"))
    if size > byte_limit:
        raise MessageError(f"{path}: canonical JSON is {size} bytes; limit is {byte_limit}")
    return serialized


def validate_payload(payload: object, *, path: str = "payload") -> dict:
    if not isinstance(payload, dict):
        raise MessageError("payload must be an object")
    _canonical_json_text(payload, path=path, byte_limit=MAX_PAYLOAD_JSON_BYTES)
    return payload


@functools.lru_cache(maxsize=512)
def _canonical_project_root_text(project_root: str) -> str:
    return str(_canonical_project_root(Path(project_root)))


def validate_envelope(
    envelope: dict,
    *,
    path: str = "envelope",
    expected_dispatch_id: str | None = None,
) -> str:
    if not isinstance(envelope, dict):
        raise MessageError(f"{path}: expected object")
    for field in REQUIRED_ENVELOPE_FIELDS:
        if field not in envelope:
            raise MessageError(f"{path}: missing field: {field}")
    if envelope.get("schema") != "goalflight.message.v1":
        raise MessageError(f"{path}: schema must be goalflight.message.v1")
    if isinstance(envelope.get("schema_version"), bool) or not isinstance(
        envelope.get("schema_version"), int
    ) or envelope.get("schema_version") != 1:
        raise MessageError(f"{path}: unsupported schema_version")
    event_id = _bounded_nonblank_string(envelope.get("id"), path=f"{path}.id", limit=36)
    try:
        parsed_event_id = uuid.UUID(event_id)
    except ValueError as exc:
        raise MessageError(f"{path}.id: expected a UUID") from exc
    if str(parsed_event_id) != event_id:
        raise MessageError(f"{path}.id: expected a canonical lowercase UUID")
    dispatch_id = validate_stream_id(envelope.get("dispatch_id"), path=f"{path}.dispatch_id")
    if expected_dispatch_id is not None and dispatch_id != expected_dispatch_id:
        raise MessageError(
            f"{path}.dispatch_id: {dispatch_id!r} does not match stream {expected_dispatch_id!r}"
        )
    require_positive_int_seq(envelope.get("seq"), path=f"{path}.seq")
    _validate_rfc3339(envelope.get("ts"), path=f"{path}.ts")
    source = envelope.get("source")
    if not isinstance(source, dict):
        raise MessageError(f"{path}.source: expected object")
    for key in ("node", "adapter", "transport"):
        if key not in source:
            raise MessageError(f"{path}.source: missing {key}")
        _bounded_nonblank_string(
            source.get(key), path=f"{path}.source.{key}", limit=MAX_SOURCE_VALUE_LENGTH
        )
    # Optional attribution. Additive: records predating the field simply omit
    # it; when present it must be a real bounded value (or the explicit
    # UNKNOWN sentinel), never a blank placeholder.
    if "controller_label" in source:
        _bounded_nonblank_string(
            source.get("controller_label"),
            path=f"{path}.source.controller_label",
            limit=MAX_SOURCE_VALUE_LENGTH,
        )
    author_digest = envelope.get("author_digest")
    if author_digest is not None and (
        not isinstance(author_digest, str)
        or AUTHOR_DIGEST_RE.fullmatch(author_digest) is None
    ):
        raise MessageError(f"{path}.author_digest: expected a 16-character hex digest")
    msg_type = envelope.get("type")
    if not isinstance(msg_type, str) or not MESSAGE_TYPE_RE.fullmatch(msg_type):
        raise MessageError(f"{path}.type: expected a bounded message-type token")
    event_type_registration(msg_type)
    if "priority" in envelope and envelope.get("priority") not in MESSAGE_PRIORITIES:
        raise MessageError(
            f"{path}.priority: expected one of {', '.join(sorted(MESSAGE_PRIORITIES))}"
        )
    if not isinstance(envelope.get("payload"), dict):
        raise MessageError(f"{path}.payload: expected object")
    addressee = envelope.get("addressee")
    if addressee is not None:
        if not isinstance(addressee, dict):
            raise MessageError(f"{path}.addressee: expected object")
        if addressee.get("kind") != CONTROLLER_ADDRESSEE_KIND:
            raise MessageError(f"{path}.addressee.kind: unsupported addressee kind")
        _bounded_nonblank_string(
            addressee.get("label"), path=f"{path}.addressee.label", limit=64
        )
        project_root = _bounded_nonblank_string(
            addressee.get("project_root"),
            path=f"{path}.addressee.project_root",
            limit=MAX_PROJECT_ROOT_LENGTH,
        )
        if not Path(project_root).is_absolute():
            raise MessageError(f"{path}.addressee.project_root: expected an absolute path")
        # Stored-envelope well-formedness is a read. An addressee root that
        # no longer resolves cannot be canonicalized; report that as
        # MessageError so callers stay on the documented path. A resolvable
        # non-canonical spelling still refuses: that check exists so mail is
        # not routed to a slug no reader hashes.
        import goalflight_task  # type: ignore

        try:
            canonical_root = _canonical_project_root_text(project_root)
        except goalflight_task.TaskError as exc:
            raise MessageError(
                f"{path}.addressee.project_root: unresolvable project root {project_root!r}"
            ) from exc
        if project_root != canonical_root:
            raise MessageError(
                f"{path}.addressee.project_root: expected canonical root {canonical_root!r}"
            )
        raw_type = str(envelope.get("type") or "")
        if (
            raw_type not in {"blocked", "result", "user_need", "user_confirm"}
            and canonical_event_type(raw_type) not in CONTROLLER_CHANNEL_TYPES
            and raw_type not in CONTROLLER_ADDRESSEE_TYPES
        ):
            raise MessageError(
                f"{path}.addressee: controller addressing is only valid for "
                "controller-channel, patch/finding, or terminal event types; "
                "use --type controller-notice with --to-controller LABEL"
            )
    return _canonical_json_text(envelope, path=path, byte_limit=MAX_ENVELOPE_JSON_BYTES)


def controller_addressee(label: str, *, project_root: Path | str) -> dict[str, str]:
    """Build the project-root + stable-name controller address."""
    resolved = str(label or "").strip()
    if not resolved or len(resolved) > 64:
        raise MessageError("controller addressee label must contain 1..64 non-blank characters")
    root = controller_address_project_root(project_root)
    return {
        "kind": CONTROLLER_ADDRESSEE_KIND,
        "label": resolved,
        "project_root": root,
    }


def controller_address_project_root(project_root: Path | str) -> str:
    return _canonical_project_root_text(str(project_root))


def _normalize_controller_addressee(addressee: object) -> object:
    """Store controller roots in their canonical spelling at post time."""
    if not isinstance(addressee, dict):
        return addressee
    root = addressee.get("project_root")
    if not isinstance(root, str) or not root.strip():
        return addressee
    normalized = dict(addressee)
    try:
        normalized["project_root"] = controller_address_project_root(root)
    except Exception as exc:
        raise MessageError(f"addressee.project_root: {exc}") from exc
    return normalized


def controller_addressee_label(envelope: dict) -> str | None:
    addressee = envelope.get("addressee") if isinstance(envelope, dict) else None
    if not isinstance(addressee, dict) or addressee.get("kind") != CONTROLLER_ADDRESSEE_KIND:
        return None
    label = addressee.get("label")
    return label.strip() if isinstance(label, str) and label.strip() else None


def _same_addressed_payload(existing: dict, incoming: dict) -> bool:
    """True when a carrier already holds this addressee+type+payload.

    Fan-out that posts one envelope per controller can retry 18s later and
    write a second seq to the same addressee. The consumer still has to drain
    those rows; skipping the identical retry keeps new streams from wedging.
    """
    incoming_label = controller_addressee_label(incoming)
    if incoming_label is None:
        return False
    return (
        controller_addressee_label(existing) == incoming_label
        and existing.get("type") == incoming.get("type")
        and existing.get("payload") == incoming.get("payload")
    )


def controller_addressee_project_root(envelope: dict) -> str | None:
    addressee = envelope.get("addressee") if isinstance(envelope, dict) else None
    if not isinstance(addressee, dict) or addressee.get("kind") != CONTROLLER_ADDRESSEE_KIND:
        return None
    root = addressee.get("project_root")
    return str(root).strip() if isinstance(root, str) and str(root).strip() else None


def lookup_to_controller_label(
    label: str,
    *,
    project_root: Path | str,
    search_other_projects: bool = True,
) -> dict[str, object]:
    """Registry lookup for ``post --to-controller``.

    ``found``, ``missing``, ``elsewhere``, or ``unknown``. Unknown means the
    addressed project's registry could not be read, or the root could not be
    resolved — never "label not found".
    """
    resolved = str(label or "").strip()
    try:
        import goalflight_task  # type: ignore
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        return {
            "state": "unknown",
            "error": type(exc).__name__,
            "project_root": str(project_root),
            "label": resolved,
        }
    # Lookup is a question about a registry, not a store destination.
    # Unresolvable is UNKNOWN, never a write-path TaskError and never "missing".
    root = goalflight_task.resolve_project_root_for_read(str(project_root))
    if root is None:
        return {
            "state": "unknown",
            "error": "project_root_unresolvable",
            "project_root": str(project_root),
            "label": resolved,
        }
    root_text = str(root)
    if not Path(root_text).is_dir():
        # Not a checkout we can interrogate: UNKNOWN, never "no such label".
        return {
            "state": "unknown",
            "error": "project_root_unresolvable",
            "project_root": root_text,
            "label": resolved,
        }
    try:
        import goalflight_journal  # type: ignore
        import goalflight_session_status as sessions  # type: ignore
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        return {
            "state": "unknown",
            "error": type(exc).__name__,
            "project_root": root_text,
            "label": resolved,
        }
    try:
        records, error = sessions._probe_registered_controller_records(Path(root_text))
    except goalflight_journal.JournalDisappeared:
        # Verified absence is an empty roster, not an unreadable one.
        records, error = [], None
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalIOError,
        OSError,
    ) as exc:
        records, error = None, type(exc).__name__
    except goalflight_journal.JournalError as exc:
        # Fail closed: do not invent "no such label" from a corrupt or
        # upgrade-blocked journal. Name Busy/Disappeared/IOError above so
        # this parent catch cannot flatten those three availability outcomes.
        records, error = None, type(exc).__name__
    if records is None:
        return {
            "state": "unknown",
            "error": str(error or "unreadable"),
            "project_root": root_text,
            "label": resolved,
        }
    registered = {
        str(record["label"])
        for record in records
        if record.get("label") and not record.get("retired_at")
    }
    if resolved in registered:
        return {"state": "found", "project_root": root_text, "label": resolved}
    if not search_other_projects:
        return {"state": "missing", "project_root": root_text, "label": resolved}
    others = _other_project_roots_for_controller_label(
        resolved, current_root=root_text
    )
    if others:
        return {
            "state": "elsewhere",
            "project_root": root_text,
            "label": resolved,
            "project_roots": others,
        }
    return {"state": "missing", "project_root": root_text, "label": resolved}


def _other_project_roots_for_controller_label(
    label: str, *, current_root: str
) -> list[str]:
    """Return other project roots that currently register ``label``.

    Unreadable extra journals are skipped: a miss in the current project is
    already known, and a readable hit is enough to name the flag. An
    unreadable *current* registry is handled by ``lookup_to_controller_label``.
    """
    try:
        import goalflight_controllers  # type: ignore
        import goalflight_journal  # type: ignore
    except _EXPECTED_OPTIONAL_ERRORS:
        return []
    try:
        files = goalflight_journal.iter_journal_files()
    except goalflight_journal.JournalIOError:
        return []
    found: list[str] = []
    seen: set[str] = set()
    for path in files:
        pairs, _peek_error = goalflight_controllers.peek_active_lease_identities(path)
        if not pairs:
            continue
        for root, lease_label in pairs:
            if lease_label != label or root == current_root or root in seen:
                continue
            seen.add(root)
            found.append(root)
    return found


def _controller_registry_unknown_detail(addressing: Mapping[str, object]) -> str:
    error = str(addressing.get("error") or "unreadable").strip() or "unreadable"
    root = addressing.get("project_root")
    return (
        f"controller registry for {root} is unreadable ({error}); "
        "addressing is UNKNOWN"
    )


def _post_result_ok(result: Mapping[str, object]) -> bool:
    """Did this post actually reach its destination?

    A caller reading only stdout previously could not tell. A refusal printed
    a result-SHAPED object ({"recorded": false, "controller_delivery": {...}}),
    and an argparse rejection printed nothing at all to stdout, so both a
    refused send and a send that reached nobody looked like output rather than
    failure. The verdict lived only in the exit code and stderr, which pipelines
    routinely drop. Observed 2026-09-01: an operator read a refused
    controller-handoff send as delivered.

    ok is therefore the conjunction the caller actually cares about:
      recorded AND (controller delivery was not requested OR it was delivered)
    A message recorded but addressed to a controller nobody resolved is NOT ok
    -- that is the reached-nobody case, and it is the one most worth catching.
    """
    if not result.get("recorded"):
        return False
    delivery = result.get("controller_delivery")
    if isinstance(delivery, Mapping) and delivery.get("requested"):
        return bool(delivery.get("delivered"))
    return True


def _print_post_result(result: Mapping[str, object], args: argparse.Namespace) -> None:
    # Stamp only on CONTROLLER-ADDRESSED sends. The worker-delivery record-only
    # report has a pinned top-level key set that a consumer depends on
    # (test_worker_delivery_post_report_shape_is_unchanged asserts exact set
    # equality), and that path never had the ambiguity this solves: it does not
    # request controller delivery, so there is no reached-nobody case to miss.
    payload: Mapping[str, object] = result
    if "controller_delivery" in result:
        stamped: dict[str, object] = {"ok": _post_result_ok(result)}
        stamped.update(result)
        payload = stamped
    print(json.dumps(payload, indent=2 if getattr(args, "json", False) else None))


def _to_controller_refusal_result(
    *,
    label: str,
    status: str,
    detail: str,
    project_root: object | None = None,
) -> dict[str, object]:
    delivery: dict[str, object] = {
        "requested": True,
        "delivered": False,
        "status": status,
        "recipient_label": label,
        "detail": detail,
    }
    if project_root is not None:
        delivery["project_root"] = str(project_root)
    return {"recorded": False, "controller_delivery": delivery}


def _apply_other_project_controller_delivery(
    report: dict[str, object], addressing: Mapping[str, object]
) -> None:
    roots = [str(root) for root in (addressing.get("project_roots") or ()) if str(root)]
    if not roots:
        return
    suggested = roots[0]
    label = str(addressing.get("label") or "")
    current = str(addressing.get("project_root") or "")
    named = suggested if len(roots) == 1 else ", ".join(roots)
    report["requested"] = True
    report["delivered"] = False
    report["status"] = "controller_addressee_other_project"
    report["suggested_controller_project_root"] = suggested
    if len(roots) > 1:
        report["suggested_controller_project_roots"] = roots
    report["detail"] = (
        f"label '{label}' is not registered in {current}; it is registered in "
        f"{named} — pass --controller-project-root {suggested}"
    )


def controller_cursor_key(
    label: str,
    dispatch_id: str,
    project_root: str | Path | None = None,
    *,
    inbox_key: str | None = None,
) -> str:
    """Recipient-private cursor key; one controller cannot mark another's mail read."""
    cursor_dispatch_id = inbox_key or str(dispatch_id)
    identity = (
        [str(project_root), str(label), cursor_dispatch_id]
        if project_root is not None
        else [str(label), cursor_dispatch_id]
    )
    return "controller:" + json.dumps(
        identity,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def envelope_cursor_key(envelope: dict, *, inbox_key: str | None = None) -> str:
    dispatch_id = str(envelope.get("dispatch_id") or "")
    resolved_inbox_key = inbox_key or str(
        envelope.get(_INBOX_CURSOR_KEY_FIELD) or dispatch_id
    )
    label = controller_addressee_label(envelope)
    project_root = controller_addressee_project_root(envelope)
    return (
        controller_cursor_key(
            label,
            dispatch_id,
            project_root,
            inbox_key=resolved_inbox_key,
        )
        if label and project_root
        else resolved_inbox_key
    )


def inbox_cursor_keys(envelope: dict) -> list[str]:
    """Cursor domains attached to one logical envelope or projected item."""
    values = envelope.get(_INBOX_CURSOR_KEYS_FIELD)
    if isinstance(values, list):
        keys = [str(value) for value in values if str(value)]
        if keys:
            return list(dict.fromkeys(keys))
    key = str(
        envelope.get(_INBOX_CURSOR_KEY_FIELD)
        or envelope.get("dispatch_id")
        or ""
    )
    return [key] if key else []


def resolved_envelope_cursor_keys(envelope: dict) -> list[str]:
    """Recipient-aware cursor keys for every stream carrying an envelope."""
    return [
        envelope_cursor_key(envelope, inbox_key=inbox_key)
        for inbox_key in inbox_cursor_keys(envelope)
    ]


def _cursor_metadata(keys: list[str]) -> dict[str, object]:
    unique = list(dict.fromkeys(str(key) for key in keys if str(key)))
    return {
        _INBOX_CURSOR_KEY_FIELD: unique[0] if unique else None,
        _INBOX_CURSOR_KEYS_FIELD: unique,
    }


def _without_inbox_metadata(envelope: dict) -> dict:
    clean = dict(envelope)
    clean.pop(_INBOX_CURSOR_KEY_FIELD, None)
    clean.pop(_INBOX_CURSOR_KEYS_FIELD, None)
    clean.pop(_INBOX_SOURCE_PATHS_FIELD, None)
    return clean


def _canonical_envelope_identity(envelope: dict) -> str:
    """Full source content identity; controller ingestion metadata is transport-local."""
    clean = _without_inbox_metadata(envelope)
    clean.pop(_INGESTION_ORDER_FIELD, None)
    return _canonical_json_text(
        clean,
        path="envelope identity",
        byte_limit=MAX_ENVELOPE_JSON_BYTES,
    )


def _event_causal_sort_key(envelope: dict) -> tuple[object, ...]:
    """Order cross-carrier events only by controller order; legacy falls back deterministically."""
    ingestion_order = envelope.get(_INGESTION_ORDER_FIELD)
    identity = _canonical_envelope_identity(envelope)
    if isinstance(ingestion_order, int):
        return (1, ingestion_order, identity)
    stream_keys = tuple(sorted(inbox_cursor_keys(envelope)))
    return (0, stream_keys, int(envelope.get("seq", 0)), identity)


def quarantine_path(path: Path) -> Path:
    canonical = _canonical_jsonl_path(Path(path))
    return canonical.with_name(f"{canonical.name}.quarantine.jsonl")


def _require_carrier_path(path: Path) -> str:
    canonical = _canonical_jsonl_path(Path(path))
    return validate_stream_id(canonical.stem, path=f"{canonical}.stream")


def _read_nofollow_bytes(path: Path, *, missing_ok: bool = True) -> bytes:
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        if not missing_ok:
            raise
        return b""
    except OSError as exc:
        raise MessageError(f"{path}: unreadable carrier: {type(exc).__name__}: {exc}") from exc
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise MessageError(f"{path}: inbox is not a regular file; refusing access")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            return handle.read()
    finally:
        if fd >= 0:
            os.close(fd)


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise MessageError(f"cannot fsync carrier directory {path}: {exc}") from exc
    try:
        try:
            os.fsync(fd)
        except OSError as exc:
            raise MessageError(f"cannot fsync carrier directory {path}: {exc}") from exc
    finally:
        os.close(fd)


def _append_fsync(
    path: Path,
    data: bytes,
    *,
    newline_if_unterminated: bool = False,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise MessageError(f"{path}: symlinked file refused")
    flags = (os.O_RDWR if newline_if_unterminated else os.O_WRONLY) | os.O_APPEND
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    created = False
    try:
        fd = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
        created = True
    except FileExistsError:
        try:
            fd = os.open(path, flags, 0o600)
        except OSError as exc:
            raise MessageError(f"{path}: cannot append carrier: {exc}") from exc
    except OSError as exc:
        raise MessageError(f"{path}: cannot append carrier: {exc}") from exc
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise MessageError(f"{path}: append target is not a regular file")
        if newline_if_unterminated:
            end = os.lseek(fd, 0, os.SEEK_END)
            if end:
                os.lseek(fd, -1, os.SEEK_END)
                if os.read(fd, 1) != b"\n":
                    data = b"\n" + data
        with os.fdopen(fd, "ab", buffering=0) as handle:
            fd = -1
            handle.write(data)
            os.fsync(handle.fileno())
    finally:
        if fd >= 0:
            os.close(fd)
    if created:
        _fsync_directory(path.parent)


def _replace_fsync(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise MessageError(f"{path}: symlinked inbox refused")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.tmp-", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_directory(path.parent)
    finally:
        if fd >= 0:
            os.close(fd)
        tmp.unlink(missing_ok=True)


@dataclass
class CarrierTransaction:
    """The only raw JSONL write surface; callers already hold its canonical lock."""

    path: Path
    _read_succeeded: bool = False

    def read_bytes(self) -> bytes:
        self._read_succeeded = False
        data = _read_nofollow_bytes(self.path)
        self._read_succeeded = True
        return data

    def read_tail_bytes(self, max_bytes: int) -> tuple[bytes, bool]:
        """Read a bounded tail window from this locked regular carrier."""
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes <= 0:
            raise ValueError("tail read limit must be a positive integer")
        self._read_succeeded = False
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self.path, flags)
        except OSError as exc:
            raise MessageError(f"{self.path}: unreadable carrier: {type(exc).__name__}: {exc}") from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise MessageError(f"{self.path}: carrier is not a regular file; refusing access")
            size = info.st_size
            start = max(0, size - max_bytes)
            with os.fdopen(fd, "rb") as handle:
                fd = -1
                if start:
                    handle.seek(start - 1)
                    previous = handle.read(1)
                    handle.seek(start)
                handle.seek(start)
                data = handle.read(size - start)
            if start and previous != b"\n":
                first_newline = data.find(b"\n")
                if first_newline >= 0:
                    start += first_newline + 1
                    data = data[first_newline + 1 :]
                else:
                    start = size
                    data = b""
            if len(data) != size - start:
                raise MessageError(f"{self.path}: carrier changed during tail read")
            self._read_succeeded = True
            return data, start > 0
        finally:
            if fd >= 0:
                os.close(fd)

    def read_recovery_slice(
        self,
        offset: int,
        *,
        max_bytes: int,
        max_records: int,
        line_no: int,
        deadline: float | None = None,
        skipping_line: bool = False,
        skipped_line_offset: int | None = None,
    ) -> CarrierRecoverySlice:
        """Read bounded JSONL records, resuming oversized-line skips if needed."""
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("recovery offset must be a non-negative integer")
        if not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes <= 0:
            raise ValueError("recovery byte limit must be a positive integer")
        if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records <= 0:
            raise ValueError("recovery record limit must be a positive integer")
        self._read_succeeded = False
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self.path, flags)
        except OSError as exc:
            raise MessageError(
                f"{self.path}: unreadable carrier: {type(exc).__name__}: {exc}"
            ) from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise MessageError(f"{self.path}: carrier is not a regular file; refusing access")
            if offset > info.st_size:
                raise MessageError(f"{self.path}: recovery offset exceeds carrier size")
            data = bytearray()
            bytes_read = 0
            complete_lines = 0
            skipped_record: CarrierReadRecord | None = None
            next_offset = offset
            data_offset = offset
            if skipping_line and skipped_line_offset is None:
                raise ValueError("a skipped carrier line requires its original offset")
            with os.fdopen(fd, "rb") as handle:
                fd = -1
                handle.seek(offset)
                if skipping_line:
                    if deadline is not None and time.monotonic() >= deadline:
                        self._read_succeeded = True
                        return CarrierRecoverySlice(
                            b"",
                            0,
                            offset,
                            int(info.st_dev),
                            int(info.st_ino),
                            int(info.st_size),
                            offset,
                            None,
                            True,
                            skipped_line_offset,
                        )
                    chunk = handle.readline(max_bytes)
                    bytes_read += len(chunk)
                    next_offset += len(chunk)
                    if chunk.endswith(b"\n") or handle.tell() >= info.st_size:
                        reason = f"carrier line exceeds {MAX_ENVELOPE_JSON_BYTES} bytes"
                        error = {
                            "path": str(self.path),
                            "line": line_no,
                            "offset": skipped_line_offset,
                            "error": f"{self.path}:{line_no}: {reason}",
                            "reason": reason,
                            "validated_envelopes": 0,
                            "validated_through_seq": 0,
                        }
                        skipped_record = CarrierReadRecord(
                            line_no,
                            skipped_line_offset,
                            next_offset,
                            None,
                            error,
                        )
                        complete_lines += 1
                        line_no += 1
                        skipping_line = False
                    else:
                        self._read_succeeded = True
                        return CarrierRecoverySlice(
                            b"",
                            bytes_read,
                            next_offset,
                            int(info.st_dev),
                            int(info.st_ino),
                            int(info.st_size),
                            next_offset,
                            None,
                            True,
                            skipped_line_offset,
                        )
                data_offset = next_offset
                while (
                    bytes_read < max_bytes
                    and complete_lines < max_records
                    and (deadline is None or time.monotonic() < deadline)
                ):
                    remaining = max_bytes - bytes_read
                    line_offset = next_offset
                    chunk = handle.readline(remaining)
                    if not chunk:
                        break
                    bytes_read += len(chunk)
                    next_offset += len(chunk)
                    if chunk.endswith(b"\n"):
                        data.extend(chunk)
                        complete_lines += 1
                    elif handle.tell() >= info.st_size:
                        data.extend(chunk)
                        complete_lines += 1
                    elif len(chunk) > MAX_ENVELOPE_JSON_BYTES:
                        skipped_line_offset = line_offset
                        if bytes_read >= max_bytes:
                            skipping_line = True
                            break
                        chunk = handle.readline(max_bytes - bytes_read)
                        bytes_read += len(chunk)
                        next_offset += len(chunk)
                        if chunk.endswith(b"\n") or handle.tell() >= info.st_size:
                            reason = f"carrier line exceeds {MAX_ENVELOPE_JSON_BYTES} bytes"
                            error = {
                                "path": str(self.path),
                                "line": line_no,
                                "offset": skipped_line_offset,
                                "error": f"{self.path}:{line_no}: {reason}",
                                "reason": reason,
                                "validated_envelopes": 0,
                                "validated_through_seq": 0,
                            }
                            skipped_record = CarrierReadRecord(
                                line_no,
                                skipped_line_offset,
                                next_offset,
                                None,
                                error,
                            )
                            complete_lines += 1
                            line_no += 1
                            data_offset = next_offset
                        else:
                            skipping_line = True
                            break
                    else:
                        # The remaining byte allowance was too small to finish a
                        # valid envelope. Leave its cursor at the line boundary.
                        next_offset = line_offset
                        break
            self._read_succeeded = True
            value = bytes(data)
            return CarrierRecoverySlice(
                value,
                bytes_read,
                next_offset,
                int(info.st_dev),
                int(info.st_ino),
                int(info.st_size),
                data_offset,
                skipped_record,
                skipping_line,
                skipped_line_offset if skipping_line else None,
            )
        finally:
            if fd >= 0:
                os.close(fd)

    def _require_read_before_write(self) -> None:
        if not self._read_succeeded:
            raise MessageError(
                f"CARRIER-UNREADABLE: retryable write refused until {self.path} "
                "has been read successfully under this transaction lock"
            )

    def append_bytes(
        self,
        data: bytes,
        *,
        newline_if_unterminated: bool = False,
    ) -> None:
        if not isinstance(data, bytes):
            raise TypeError("carrier append requires bytes")
        self._require_read_before_write()
        if newline_if_unterminated:
            _append_fsync(
                self.path,
                data,
                newline_if_unterminated=True,
            )
        else:
            _append_fsync(self.path, data)

    def replace_bytes(self, data: bytes) -> None:
        if not isinstance(data, bytes):
            raise TypeError("carrier replacement requires bytes")
        self._require_read_before_write()
        _replace_fsync(self.path, data)

@contextlib.contextmanager
def carrier_transaction(
    path: Path,
    *,
    quarantine_sidecar: bool = False,
    lock_timeout_secs: float | None = None,
):
    """Lock one canonical carrier, then re-resolve and validate its identity."""
    canonical = _canonical_jsonl_path(Path(path), allow_quarantine=quarantine_sidecar)
    canonical.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Case variants are distinct names on case-sensitive filesystems but one
    # carrier on case-insensitive filesystems. Serialize both through one
    # folded lock so the under-lock collision check is authoritative.
    lock_path = canonical.with_name(canonical.name.casefold())
    lock_context = (
        mail_lock(lock_path)
        if lock_timeout_secs is None
        else mail_lock(lock_path, timeout_secs=lock_timeout_secs)
    )
    with lock_context:
        locked_canonical = _canonical_jsonl_path(
            canonical,
            allow_quarantine=quarantine_sidecar,
            verify_identity=True,
        )
        yield CarrierTransaction(locked_canonical)


def _quarantine_row(path: Path, offset: int, reason: str, raw_line: bytes) -> dict:
    canonical = _canonical_jsonl_path(Path(path))
    return {
        "path": str(canonical),
        "offset": offset,
        "reason": reason,
        "hash": hashlib.sha256(raw_line).hexdigest(),
        "bytes": list(raw_line[:QUARANTINE_BYTES_LIMIT]),
    }


def _record_quarantine(
    row: dict,
    *,
    lock_timeout_secs: float = 5.0,
    max_recovery_bytes: int | None = None,
) -> bool:
    carrier = _canonical_jsonl_path(Path(str(row["path"])))
    canonical_row = {**row, "path": str(carrier)}
    if max_recovery_bytes is not None:
        reason = canonical_row.get("reason")
        if isinstance(reason, str):
            reason_bytes = reason.encode("utf-8", "replace")
            if len(reason_bytes) > _CARRIER_RECOVERY_QUARANTINE_REASON_BYTES:
                reason_bytes = (
                    reason_bytes[:_CARRIER_RECOVERY_QUARANTINE_REASON_BYTES - 3]
                    + b"..."
                )
            canonical_row["reason"] = reason_bytes.decode("utf-8", "ignore")
    sidecar = quarantine_path(carrier)
    identity = (canonical_row["path"], canonical_row["offset"], canonical_row["hash"])
    encoded = (
        json.dumps(canonical_row, ensure_ascii=False, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    max_existing_bytes = max_recovery_bytes
    if max_recovery_bytes is not None:
        if max_recovery_bytes <= len(encoded) + 1:
            raise MessageError("quarantine row exceeds carrier recovery byte budget")
        max_existing_bytes -= len(encoded) + 1
    with carrier_transaction(
        sidecar,
        quarantine_sidecar=True,
        lock_timeout_secs=lock_timeout_secs,
    ) as transaction:
        if max_existing_bytes is None or not transaction.path.exists():
            existing = transaction.read_bytes()
            bytes_read = len(existing)
        else:
            existing, truncated = transaction.read_tail_bytes(max_existing_bytes)
            bytes_read = len(existing) if not truncated else max_existing_bytes + 1
        for raw in existing.splitlines():
            try:
                item = json.loads(raw)
            except (UnicodeDecodeError, ValueError, RecursionError):
                continue
            if not isinstance(item, dict):
                continue
            if (item.get("path"), item.get("offset"), item.get("hash")) == identity:
                return False
        transaction.append_bytes(encoded)
        return True


def record_carrier_quarantine(
    path: Path,
    offset: int,
    reason: str,
    raw_line: bytes,
) -> tuple[dict, bool]:
    """Record one malformed JSONL row using canonical path identity."""
    row = _quarantine_row(path, offset, reason, raw_line)
    return row, _record_quarantine(row)


def _carrier_error(
    path: Path,
    *,
    line_no: int | None,
    offset: int | None,
    reason: str,
    raw_line: bytes | None,
    envelopes: list[dict],
) -> dict[str, object]:
    error: dict[str, object] = {
        "path": str(path),
        "line": line_no,
        "offset": offset,
        "error": f"{path}{f':{line_no}' if line_no is not None else ''}: {reason}",
        "reason": reason,
        "validated_envelopes": len(envelopes),
        "validated_through_seq": max(
            (int(env.get("seq", 0)) for env in envelopes), default=0
        ),
    }
    if raw_line is not None and offset is not None:
        row = _quarantine_row(path, offset, reason, raw_line)
        error.update({"hash": row["hash"], "bytes": row["bytes"]})
    return error


def _read_envelope_records(
    path: Path,
    *,
    tolerate_errors: bool,
    locked_data: bytes | None = None,
    offset_base: int = 0,
    first_line_no: int = 1,
    include_records: bool = False,
    seen_sequences: set[int] | None = None,
    record_quarantine: bool = True,
) -> CarrierReadResult:
    path = _canonical_jsonl_path(Path(path))
    expected_dispatch_id = _require_carrier_path(path)
    try:
        data = (
            _read_nofollow_bytes(path, missing_ok=False)
            if locked_data is None
            else locked_data
        )
    except FileNotFoundError:
        error = _carrier_error(
            path,
            line_no=None,
            offset=None,
            reason="carrier is missing",
            raw_line=None,
            envelopes=[],
        )
        error["carrier_status"] = CarrierReadStatus.CARRIER_MISSING.value
        return CarrierReadResult(
            CarrierReadStatus.CARRIER_MISSING,
            (),
            (error,),
        )
    except MessageError as exc:
        error = _carrier_error(
            path,
            line_no=None,
            offset=None,
            reason=str(exc),
            raw_line=None,
            envelopes=[],
        )
        error["carrier_status"] = CarrierReadStatus.CARRIER_UNREADABLE.value
        return CarrierReadResult(
            CarrierReadStatus.CARRIER_UNREADABLE,
            (),
            (error,),
        )
    envelopes: list[dict] = []
    seen_sequences = seen_sequences if seen_sequences is not None else set()
    errors: list[dict[str, object]] = []
    records: list[CarrierReadRecord] | None = [] if include_records else None
    offset = 0
    for line_no, chunk in enumerate(
        data.splitlines(keepends=True), start=first_line_no
    ):
        raw_line = chunk.rstrip(b"\r\n")
        line_offset = offset_base + offset
        offset += len(chunk)
        next_offset = offset_base + offset
        if not raw_line.strip():
            if records is not None:
                records.append(CarrierReadRecord(line_no, line_offset, next_offset, None, None))
            continue
        reason: str | None = None
        envelope: object = None
        try:
            decoded = raw_line.decode("utf-8")
        except UnicodeDecodeError as exc:
            reason = f"invalid UTF-8: {exc}"
        if reason is None:
            try:
                envelope = json.loads(decoded)
            except (ValueError, RecursionError) as exc:
                reason = f"invalid JSON: {exc}"
        if reason is None:
            try:
                validate_envelope(
                    envelope,
                    path=f"{path}:{line_no}",
                    expected_dispatch_id=expected_dispatch_id,
                )
            except (MessageError, ValueError, RecursionError) as exc:
                reason = str(exc)
        if reason is None:
            sequence = int(envelope["seq"])  # validate_envelope checked the shape
            if sequence in seen_sequences:
                reason = f"duplicate sequence number: {sequence}"
        if reason is not None:
            error = _carrier_error(
                path,
                line_no=line_no,
                offset=line_offset,
                reason=reason,
                raw_line=raw_line,
                envelopes=envelopes,
            )
            errors.append(error)
            if record_quarantine:
                _record_quarantine(
                    _quarantine_row(path, line_offset, reason, raw_line)
                )
            if records is not None:
                records.append(
                    CarrierReadRecord(line_no, line_offset, next_offset, None, error)
                )
            if not tolerate_errors:
                break
            continue
        seen_sequences.add(int(envelope["seq"]))
        envelopes.append(envelope)  # type: ignore[arg-type]
        if records is not None:
            records.append(
                CarrierReadRecord(line_no, line_offset, next_offset, envelope, None)
            )
    status = (
        CarrierReadStatus.CORRUPT_RECORDS_QUARANTINED
        if errors
        else CarrierReadStatus.OK
    )
    return CarrierReadResult(status, tuple(envelopes), tuple(errors), tuple(records or ()))


def read_envelopes_result(
    path: Path, *, tolerate_errors: bool = True
) -> CarrierReadResult:
    """Return the explicit ok/quarantined/missing/unreadable carrier state."""
    try:
        return _read_envelope_records(path, tolerate_errors=tolerate_errors)
    except (MessageError, OSError, RuntimeError, TypeError, ValueError) as exc:
        display_path = str(path)
        try:
            display_path = str(_lexical_absolute(Path(path)))
        except (OSError, RuntimeError, TypeError, ValueError):
            pass
        reason = str(exc) or f"{type(exc).__name__}: carrier read failed"
        return CarrierReadResult(
            CarrierReadStatus.CARRIER_UNREADABLE,
            (),
            (
                {
                    "path": display_path,
                    "line": None,
                    "offset": None,
                    "error": f"{display_path}: {reason}",
                    "reason": reason,
                    "validated_envelopes": 0,
                    "validated_through_seq": 0,
                },
            ),
        )


def _read_envelope_prefix(path: Path) -> tuple[list[dict], dict[str, object] | None]:
    """Return the validated prefix and first error for strict audit callers."""
    result = read_envelopes_result(path, tolerate_errors=False)
    return list(result.envelopes), result.errors[0] if result.errors else None


def _emit_carrier_error(error: dict[str, object], *, stream=None) -> None:
    # Controller watermarks materialize the same error as a stable waking event.
    print(
        f"WARNING: carrier corruption: {error.get('error')}",
        file=sys.stderr if stream is None else stream,
    )


def read_envelopes(path: Path, *, last_n: int | None = None) -> list[dict]:
    envelopes, error = _read_envelope_prefix(path)
    if error is not None:
        raise MessageError(str(error["error"]))
    if last_n is not None and last_n >= 0:
        return envelopes[-last_n:] if last_n else []
    return envelopes


def read_envelopes_tolerant(
    path: Path,
    *,
    last_n: int | None = None,
    carrier_errors: list[dict[str, object]] | None = None,
) -> list[dict]:
    result = read_envelopes_result(path, tolerate_errors=True)
    envelopes = list(result.envelopes)
    errors = list(result.errors)
    if result.status is CarrierReadStatus.CARRIER_UNREADABLE:
        detail = str(errors[0]["error"]) if errors else str(path)
        raise MessageError(f"CARRIER-UNREADABLE: retryable carrier read: {detail}")
    if carrier_errors is not None:
        carrier_errors.extend(errors)
    elif errors:
        for error in errors:
            _emit_carrier_error(error)
    if last_n is not None and last_n >= 0:
        return envelopes[-last_n:] if last_n else []
    return envelopes


def _read_envelopes_for_write(transaction: CarrierTransaction) -> list[dict]:
    try:
        locked_data = transaction.read_bytes()
    except MessageError as exc:
        raise MessageError(
            f"CARRIER-UNREADABLE: retryable carrier read refused write: {exc}"
        ) from exc
    result = _read_envelope_records(
        transaction.path,
        tolerate_errors=True,
        locked_data=locked_data,
    )
    for error in result.errors:
        _emit_carrier_error(error)
    return list(result.envelopes)


def serialize_envelope_line(envelope: dict) -> str:
    """Canonical single-line JSON bytes for register append (file or MCP)."""
    return validate_envelope(envelope) + "\n"


def _serialize_envelope_for_stream(path: Path, envelope: dict) -> bytes:
    dispatch_id = _require_carrier_path(path)
    serialized = validate_envelope(envelope, expected_dispatch_id=dispatch_id)
    return (serialized + "\n").encode("utf-8")


def _carrier_append_locked(transaction: CarrierTransaction, envelope: dict) -> None:
    transaction.append_bytes(_serialize_envelope_for_stream(transaction.path, envelope))


def _carrier_rewrite_locked(transaction: CarrierTransaction, envelopes: list[dict]) -> None:
    _require_carrier_path(transaction.path)
    data = b"".join(
        _serialize_envelope_for_stream(transaction.path, envelope) for envelope in envelopes
    )
    transaction.replace_bytes(data)


def scan_wedged_carriers() -> dict[str, object]:
    """Read-only inventory of projected journal deliveries missing carrier rows."""
    import goalflight_journal  # type: ignore

    findings: list[dict[str, object]] = []
    unreadable: list[dict[str, str]] = []
    malformed: list[dict[str, object]] = []
    try:
        journal_paths = goalflight_journal.iter_journal_files()
    except Exception as exc:
        return {
            "findings": findings,
            "malformed": malformed,
            "unreadable": [{"path": "journals", "error": str(exc)}],
        }
    for journal_path in journal_paths:
        try:
            with contextlib.closing(
                sqlite3.connect(journal_path.as_uri() + "?mode=ro", uri=True)
            ) as connection:
                connection.row_factory = sqlite3.Row
                events = connection.execute(
                    """SELECT e.project_root, e.event_uuid, e.recipient_label,
                              e.origin_node, e.stream_id,
                              e.stream_seq, e.carrier_path, e.event_type
                       FROM delivery_events AS e
                       LEFT JOIN controller_stream_cursors AS c
                         ON c.project_root = e.project_root
                        AND c.label = e.recipient_label
                        AND c.stream_id = e.stream_id
                       WHERE e.projected_at IS NOT NULL AND e.withdrawn_at IS NULL
                         AND e.stream_seq > COALESCE(c.position, 0)"""
                ).fetchall()
        except (OSError, sqlite3.Error) as exc:
            unreadable.append({"path": str(journal_path), "error": str(exc)})
            continue
        for event in events:
            carrier_path = Path(str(event["carrier_path"]))
            if str(event["carrier_path"]).startswith("journal:"):
                # Journal attention carriers are materialized from their own
                # attention item rows and intentionally have no JSONL file.
                continue
            result = _read_envelope_records(
                carrier_path,
                tolerate_errors=True,
                record_quarantine=False,
            )
            malformed.extend(
                {
                    **error,
                    "stream_id": str(event["stream_id"]),
                    "carrier_path": str(carrier_path),
                }
                for error in result.errors
            )
            matched = any(
                item.get("id") == event["event_uuid"]
                and isinstance(item.get("source"), dict)
                and item["source"].get("node") == event["origin_node"]
                and item.get("dispatch_id") == event["stream_id"]
                and item.get("type") == event["event_type"]
                and int(item.get("seq") or 0) == int(event["stream_seq"])
                for item in result.envelopes
            )
            if not matched:
                findings.append(
                    {
                        "project_root": str(event["project_root"]),
                        "journal": str(journal_path),
                        "stream_id": str(event["stream_id"]),
                        "stream_seq": int(event["stream_seq"]),
                        "event_uuid": str(event["event_uuid"]),
                        "recipient_label": str(event["recipient_label"]),
                        "origin_node": str(event["origin_node"]),
                        "carrier_path": str(carrier_path),
                        "reason": "journal delivery assignment has no projected carrier row",
                    }
                )
    return {"findings": findings, "malformed": malformed, "unreadable": unreadable}


CarrierResult = TypeVar("CarrierResult")


def update_envelopes(
    path: Path,
    update: Callable[[list[dict]], tuple[list[dict] | None, CarrierResult]],
) -> CarrierResult:
    """Own one locked read-modify-write carrier transaction.

    Returning ``None`` as the replacement performs no write.  Replacements use
    a unique fsync'd temporary file and an fsync'd directory replace.
    """
    path = _canonical_jsonl_path(Path(path))
    _require_carrier_path(path)
    with carrier_transaction(path) as transaction:
        existing = _read_envelopes_for_write(transaction)
        replacement, result = update(list(existing))
        if replacement is not None:
            _carrier_rewrite_locked(transaction, replacement)
        return result


# Fleet-steering register stream. `steer` is an alias of `steering`; workers
# poll the dispatch mailbox from `goalflight_dispatch.py steer`, not this type.
STEERING_DISPATCH_ID = "fleet-steering"

# These streams intentionally combine posts from multiple project roots.
FLEET_WIDE_STREAM_IDS = frozenset({"controller-quota-advisory"})


def _reject_steer_type_off_worker_mailbox(dispatch_id: str, msg_type: str) -> None:
    """Refuse `steer`/`steering` except on the fleet-steering register."""
    if canonical_event_type(msg_type) != "steering":
        return
    if dispatch_id == STEERING_DISPATCH_ID:
        return
    raise MessageError(
        f"type {msg_type!r} files fleet-steering journal mail; no worker will "
        f"read it. Use goalflight_dispatch.py steer {dispatch_id} '<message>' "
        "to append the worker-visible steer mailbox"
    )


def _worker_own_inbox_post(dispatch_id: str) -> bool:
    """True when this process is the worker posting to its own dispatch stream."""
    return os.environ.get("GOALFLIGHT_DISPATCH_ID") == dispatch_id


def _stream_owner_path(path: Path) -> Path:
    return path.with_name(f"{path.name[:-len('.jsonl')]}.owner.json")


def _stream_posting_project(
    dispatch_id: str,
    *,
    addressee: dict | None,
    source: dict,
) -> tuple[str | None, str | None]:
    """Return the stream's canonical project and known controller label."""
    if dispatch_id in FLEET_WIDE_STREAM_IDS:
        return None, None
    record, _lookup_error = _dispatch_record(dispatch_id)
    root = addressee.get("project_root") if isinstance(addressee, dict) else None
    if not root and isinstance(record, dict):
        root = record.get("project_root")
    if not root:
        root = _current_project_root()
    project_root = str(root or "").strip()
    if not project_root or not Path(project_root).is_absolute():
        raise MessageError(
            f"cannot determine the posting project for stream {dispatch_id!r}; "
            "run the post from its project checkout"
        )

    controller_label = str(source.get("controller_label") or "").strip()
    if controller_label == UNKNOWN_CONTROLLER_LABEL:
        controller_label = ""
    if not controller_label and isinstance(record, dict):
        controller_label = str(record.get("controller_label") or "").strip()
    return project_root, controller_label or None


def _read_stream_owner(path: Path) -> str:
    try:
        owner = json.loads(_read_nofollow_bytes(path, missing_ok=False))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MessageError(f"{path}: invalid stream owner sidecar; refusing post") from exc
    except MessageError as exc:
        raise MessageError(f"{path}: cannot read stream owner sidecar: {exc}") from exc
    project_root = owner.get("project_root") if isinstance(owner, dict) else None
    if (
        not isinstance(project_root, str)
        or not project_root.strip()
        or not Path(project_root).is_absolute()
    ):
        raise MessageError(f"{path}: invalid stream owner project; refusing post")
    return project_root


def _ensure_stream_owner(
    path: Path,
    *,
    dispatch_id: str,
    project_root: str | None,
    controller_label: str | None,
) -> None:
    # Fleet-wide streams intentionally have no per-project owner sidecar.
    if dispatch_id in FLEET_WIDE_STREAM_IDS:
        return
    if project_root is None:
        raise MessageError(f"cannot determine the posting project for stream {dispatch_id!r}")
    owner_path = _stream_owner_path(path)
    owner: dict[str, str] = {"project_root": project_root}
    if controller_label:
        owner["controller_label"] = controller_label
    content = (json.dumps(owner, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(owner_path, flags, 0o600)
    except FileExistsError:
        existing_project = _read_stream_owner(owner_path)
        if existing_project != project_root:
            raise MessageError(
                f"stream {dispatch_id!r} belongs to project "
                f"{existing_project!r}, but this post is from project "
                f"{project_root!r}; choose a project-distinct stream id"
            )
        return
    except OSError as exc:
        raise MessageError(f"cannot create stream owner sidecar {owner_path}: {exc}") from exc
    try:
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise MessageError(f"cannot write stream owner sidecar {owner_path}: {exc}") from exc
    finally:
        if fd >= 0:
            os.close(fd)
    _fsync_directory(owner_path.parent)


def _is_advisory_junk_drawer_type(msg_type: str) -> bool:
    """advisory and its controller-mail aliases; not ack or addressee types."""
    raw = str(msg_type or "")
    if raw in CONTROLLER_ADDRESSEE_TYPES or raw in WORKER_SAFE_ADVISORY_ALIASES:
        return False
    return raw == "advisory" or canonical_event_type(raw) == "advisory"


def _is_controller_directed_post_type(msg_type: str) -> bool:
    raw = str(msg_type or "")
    return raw in CONTROLLER_ADDRESSEE_TYPES or canonical_event_type(raw) in CONTROLLER_CHANNEL_TYPES


def _complete_controller_addressee(addressee: object) -> bool:
    if not isinstance(addressee, dict) or not addressee:
        return False
    label = addressee.get("label")
    root = addressee.get("project_root")
    return (
        addressee.get("kind") == CONTROLLER_ADDRESSEE_KIND
        and isinstance(label, str)
        and bool(label.strip())
        and isinstance(root, str)
        and bool(root.strip())
    )


def _addressee_is_missing(addressee: object) -> bool:
    """Omitted, null, and empty/incomplete ``{}`` are the same missing address."""
    return not _complete_controller_addressee(addressee)


def _controller_mail_post_syntax(*, dispatch_id: str = "<id>") -> str:
    stream = str(dispatch_id or "").strip() or "<id>"
    return (
        "python3 scripts/goalflight_messages.py post "
        f"--dispatch-id {stream} --type controller-notice "
        "--to-controller LABEL [--controller-project-root ROOT] "
        "--subject '...' --text '...'"
    )


def _unaddressed_controller_mail_error(msg_type: str, *, dispatch_id: str = "") -> MessageError:
    """Refuse unaddressed / wrong-type controller mail with copy-pasteable syntax."""
    syntax = _controller_mail_post_syntax(dispatch_id=dispatch_id)
    raw = str(msg_type or "")
    if _is_advisory_junk_drawer_type(raw):
        return MessageError(
            f"type {raw!r} is not delivered as controller mail; "
            "mail with no addressee is not delivered. "
            "Use --type controller-notice and pass --to-controller LABEL. "
            f"Correct syntax: {syntax}"
        )
    return MessageError(
        "mail with no addressee is not delivered; pass --to-controller LABEL "
        "(and --controller-project-root when the label lives on another project). "
        f"Correct syntax: {syntax}"
    )


def _reject_unaddressed_controller_mail(
    *,
    msg_type: str,
    dispatch_id: str,
    addressee: object,
    payload: object,
    deliver_to_worker: bool,
    project_journal_delivery: bool,
) -> None:
    """One pre-write gate: missing addressee is omitted, null, or ``{}``.

    Worker ``result``/``blocked``/``ack`` never enter this path.
    ``deliver_to_worker`` and a worker posting to its own inbox stay open.
    Success means a journal recipient already exists (explicit addressee or
    an implicit dispatch-owner / payload-root target). Otherwise refuse.
    ``advisory`` and junk-drawer aliases cannot be addressed; an omitted
    library advisory (quota / MCP) is not controller mail.
    """
    missing = _addressee_is_missing(addressee)
    if _is_advisory_junk_drawer_type(msg_type):
        if missing and addressee is None:
            return
        raise _unaddressed_controller_mail_error(msg_type, dispatch_id=dispatch_id)
    if not _is_controller_directed_post_type(msg_type) or not missing:
        return
    if deliver_to_worker or _worker_own_inbox_post(dispatch_id):
        return
    if project_journal_delivery:
        probe = {
            "dispatch_id": dispatch_id,
            "type": msg_type,
            "payload": payload if isinstance(payload, dict) else {},
        }
        try:
            if _journal_delivery_targets(probe):
                return
        except MessageError:
            pass
    raise _unaddressed_controller_mail_error(msg_type, dispatch_id=dispatch_id)


def post_message(
    *,
    dispatch_id: str,
    msg_type: str,
    payload: dict,
    messages_dir: Path,
    source: dict | None = None,
    seq: int | None = None,
    priority: str | None = None,
    fleet_dir: Path | None = None,
    update_aggregate: bool = False,
    deliver_to_worker: bool = False,
    retain_terminal_worker_view: bool = False,
    addressee: dict | None = None,
    skip_if: Callable[[dict], bool] | None = None,
    event_id: str | None = None,
    event_ts: str | None = None,
    author_capability: str | None = None,
    project_journal_delivery: bool = True,
) -> dict:
    """Admit one monotonic stream envelope; shared by CLI, MCP, and tests."""
    dispatch_id = _validate_post_stream_id(dispatch_id)
    addressee = _normalize_controller_addressee(addressee)
    _reject_steer_type_off_worker_mailbox(dispatch_id, msg_type)
    _reject_unaddressed_controller_mail(
        msg_type=msg_type,
        dispatch_id=dispatch_id,
        addressee=addressee,
        payload=payload,
        deliver_to_worker=deliver_to_worker,
        project_journal_delivery=project_journal_delivery,
    )
    if addressee is not None and _addressee_is_missing(addressee):
        addressee = None
    validate_payload(payload)
    try:
        import goalflight_output_redact

        payload = goalflight_output_redact.redact_data(payload)
    except Exception:
        payload = {"text": "[redacted]"}
    path = inbox_path(messages_dir, dispatch_id)
    worker_context = bool(str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip())
    _reject_casefold_stream_collision(messages_dir, dispatch_id)
    _require_carrier_path(path)
    provided_seq = require_positive_int_seq(seq, path="seq") if seq is not None else None
    base_source = {
        "node": "local",
        "adapter": "unknown",
        "transport": "controller",
    }
    if source is not None and not isinstance(source, dict):
        raise MessageError("source must be an object")
    if source:
        base_source.update(source)
    # Controller-transport mail is attributed here, at the shared admit path,
    # so CLI leftover-dispatch-id, library callers, and quota advisories cannot
    # omit the field. Producers that bypass post_message (write_steering_envelope)
    # stamp the same way. Non-controller transports are unchanged.
    _stamp_controller_source_label(base_source)
    posting_project_root, posting_controller_label = _stream_posting_project(
        dispatch_id,
        addressee=addressee,
        source=base_source,
    )
    envelope = {
        "schema": "goalflight.message.v1",
        "schema_version": 1,
        "id": event_id or str(uuid.uuid4()),
        "dispatch_id": dispatch_id,
        "seq": provided_seq or 1,
        "ts": event_ts or utc_now(),
        "source": base_source,
        "type": msg_type,
        "priority": priority or PRIORITY_BY_TYPE.get(canonical_event_type(msg_type), "normal"),
        "payload": payload,
    }
    author_digest = goalflight_wake.controller_session_digest(author_capability)
    if author_digest is not None:
        # The digest is derived here from a capability the caller actually
        # presented. Source fields remain descriptive, caller-controlled
        # metadata and can never mint self-authorship by claiming a label.
        envelope["author_digest"] = author_digest
    if addressee is not None:
        if not isinstance(addressee, dict):
            raise MessageError("addressee must be an object")
        envelope["addressee"] = dict(addressee)
        # Producer-side dedupe is DISABLED. It was added to stop an 18s retry
        # double-writing one envelope, but the predicate compared only label,
        # type and payload across the carrier's whole lifetime -- no window and
        # no project_root. That silently dropped a legitimate repeat (the same
        # advisory an hour later) and the same notice sent to one label in two
        # different projects. Suppressing real mail is worse than the duplicate
        # it prevented, and the consumer-side fix below already drains
        # duplicates. Re-enable only with a bounded window and a complete
        # addressee identity; callers may still pass an explicit skip_if.
    # Boundary validation, including canonical serialization, happens before any
    # carrier/ingestion state is touched. The final seq-bearing form is validated
    # and serialized again under the transaction lock.
    validate_envelope(envelope, expected_dispatch_id=dispatch_id)
    steer_retry = deliver_to_worker or base_source.get("transport") in {"steer", "steer-wait"}
    steer_lock_timeout = (
        goalflight_steer_mailbox.CONTROLLER_STEER_LOCK_TIMEOUT_SECS
        if steer_retry
        else None
    )
    with carrier_transaction(path, lock_timeout_secs=steer_lock_timeout) as transaction:
        # Recheck while holding the carrier lock so a concurrent creator cannot
        # win the case-insensitive name race between the preflight scan and
        # this append.
        _reject_casefold_stream_collision(messages_dir, dispatch_id)
        _ensure_stream_owner(
            transaction.path,
            dispatch_id=dispatch_id,
            project_root=posting_project_root,
            controller_label=posting_controller_label,
        )
        existing = _read_envelopes_for_write(transaction)
        same_identity = next(
            (
                item
                for item in existing
                if item.get("id") == envelope["id"]
                and isinstance(item.get("source"), dict)
                and item["source"].get("node") == envelope["source"].get("node")
            ),
            None,
        )
        if same_identity is not None:
            comparable_fields = (
                "schema",
                "schema_version",
                "id",
                "dispatch_id",
                "ts",
                "source",
                "type",
                "priority",
                "payload",
                "addressee",
                "author_digest",
            )

            def retry_fields(item: dict) -> dict:
                fields = {key: item.get(key) for key in comparable_fields}
                if steer_retry:
                    fields.pop("ts", None)
                    source = fields.get("source")
                    has_project_identity = (
                        isinstance(source, dict) and "project_identity" in source
                    )
                    for key in ("source", "payload"):
                        value = fields.get(key)
                        if not isinstance(value, dict):
                            continue
                        value = dict(value)
                        value.pop("controller_pid", None)
                        value.pop("controller_session_id", None)
                        if has_project_identity:
                            value.pop("project_root", None)
                            sender = value.get("sender")
                            if isinstance(sender, dict):
                                sender = dict(sender)
                                sender.pop("controller_pid", None)
                                sender.pop("project_root", None)
                                value["sender"] = sender
                        fields[key] = value
                return fields

            same_content = retry_fields(same_identity) == retry_fields(envelope)
            if not same_content:
                raise MessageError(
                    "event identity integrity conflict: same origin_node + event_uuid has different content"
                )
            projection_error = None
            if project_journal_delivery and worker_context:
                controller_deliveries, projection_error = (
                    _worker_journal_projection_with_outbox(
                        same_identity,
                        path,
                        worker_dispatch_id=str(
                            os.environ.get("GOALFLIGHT_DISPATCH_ID") or ""
                        ),
                    )
                )
            else:
                assignment = (
                    _prepare_journal_delivery(same_identity, path)
                    if project_journal_delivery
                    else ()
                )
                controller_deliveries = _mark_journal_delivery(assignment)
            delivery = (_deliver_message_to_worker(dispatch_id, same_identity,
                retain_terminal_worker_view=retain_terminal_worker_view) if deliver_to_worker else {
                    "requested": False, "delivered": False, "worker_view_written": False,
                    "status": "duplicate", "detail": "matching event identity already exists"})
            result = {
                "envelope": same_identity,
                "line": serialize_envelope_line(same_identity),
                "path": str(path),
                "recorded": False,
                "delivery": delivery,
            }
            if not deliver_to_worker:
                result["controller_delivery"] = _controller_delivery_report_after_projection(
                    controller_deliveries,
                    envelope=same_identity,
                    projection_error=projection_error,
                )
            return result
        if skip_if is not None:
            duplicate = next((item for item in existing if skip_if(item)), None)
            if duplicate is not None:
                projection_error = None
                if project_journal_delivery and worker_context:
                    controller_deliveries, projection_error = (
                        _worker_journal_projection_with_outbox(
                            duplicate,
                            path,
                            worker_dispatch_id=str(
                                os.environ.get("GOALFLIGHT_DISPATCH_ID") or ""
                            ),
                        )
                    )
                else:
                    assignment = (
                        _prepare_journal_delivery(duplicate, path)
                        if project_journal_delivery
                        else ()
                    )
                    controller_deliveries = _mark_journal_delivery(assignment)
                result = {
                    "envelope": duplicate,
                    "line": serialize_envelope_line(duplicate),
                    "path": str(path),
                    "recorded": False,
                    "delivery": {
                        "requested": False,
                        "delivered": False,
                        "worker_view_written": False,
                        "status": "duplicate",
                        "detail": "matching carrier record already exists",
                    },
                }
                if not deliver_to_worker:
                    result["controller_delivery"] = _controller_delivery_report_after_projection(
                        controller_deliveries,
                        envelope=duplicate,
                        projection_error=projection_error,
                    )
                return result
        resolved_seq = require_positive_int_seq(
            _admit_stream_seq(provided_seq=provided_seq, envelopes=existing),
            path="seq",
        )
        envelope["seq"] = resolved_seq
        validate_envelope(envelope, expected_dispatch_id=dispatch_id)
        envelope[_INGESTION_ORDER_FIELD] = _ingestion_order_for_envelope(
            messages_dir,
            envelope,
        )
        line = serialize_envelope_line(envelope)
        assignment = (
            _prepare_journal_delivery(envelope, path)
            if project_journal_delivery and not worker_context
            else ()
        )
        _carrier_append_locked(transaction, envelope)
        if project_journal_delivery and worker_context:
            # Commit the carrier before the worker's best-effort journal write.
            # A denied journal projection is staged in this dispatch's outbox
            # for its unsandboxed watcher to publish.
            controller_deliveries, projection_error = (
                _worker_journal_projection_with_outbox(
                envelope,
                path,
                worker_dispatch_id=str(
                    os.environ.get("GOALFLIGHT_DISPATCH_ID") or ""
                ),
                )
            )
        else:
            projection_error = None
            try:
                controller_deliveries = _mark_journal_delivery(assignment)
            except Exception as exc:
                # The carrier is already durable. Preserve that fact in the CLI
                # result instead of letting cmd_post report the write as refused.
                controller_deliveries = ()
                projection_error = exc
        # The messages lock orders both the canonical record and its materialized
        # worker view. Releasing it between the two writes lets concurrent posts
        # assign message seq 1/2 but append steer entries in the order 2/1.
        delivery = (
            _deliver_message_to_worker(
                dispatch_id,
                envelope,
                retain_terminal_worker_view=retain_terminal_worker_view,
            )
            if deliver_to_worker
            else {
                "requested": False,
                "delivered": False,
                "worker_view_written": False,
                "status": "record_only",
                "detail": "message recorded; worker delivery was not requested",
            }
        )
    if update_aggregate and fleet_dir is not None:
        refresh_aggregate(fleet_dir, messages_dir=messages_dir)
    result = {
        "envelope": envelope,
        "line": line,
        "path": str(path),
        "recorded": True,
        "delivery": delivery,
    }
    if not deliver_to_worker or projection_error is not None:
        result["controller_delivery"] = _controller_delivery_report_after_projection(
            controller_deliveries,
            envelope=envelope,
            projection_error=projection_error,
        )
    return result


def _dispatch_record(dispatch_id: str) -> tuple[dict | None, str | None]:
    try:
        import goalflight_ledger  # type: ignore
        path = goalflight_ledger.record_path(dispatch_id, create=False)
        record = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None, None
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        return None, f"{type(exc).__name__}: {exc}"
    if not isinstance(record, dict) or record.get("dispatch_id") != dispatch_id:
        return None, "dispatch record is malformed or bound to a different dispatch id"
    return record, None


def _journal_delivery_targets(
    envelope: dict,
    *,
    reader_authority=None,
    deadline: float | None = None,
) -> tuple[tuple[Path, str, bool], ...]:
    """Return root, recipient, and whether an exact roster choice must stay active."""
    addressee_label = controller_addressee_label(envelope)
    addressee_root = controller_addressee_project_root(envelope)
    if addressee_label and addressee_root:
        try:
            import goalflight_task  # type: ignore

            return (
                (
                    goalflight_task.resolve_project_root(addressee_root),
                    addressee_label,
                    False,
                ),
            )
        except _EXPECTED_OPTIONAL_ERRORS as exc:
            raise MessageError(f"cannot resolve controller delivery project: {exc}") from exc
    record, lookup_error = _dispatch_record(str(envelope.get("dispatch_id") or ""))
    if lookup_error is not None:
        raise MessageError(f"cannot resolve dispatch delivery assignment: {lookup_error}")
    if isinstance(record, dict) and record.get("project_root"):
        label = str(record.get("controller_label") or "").strip()
        # The ledger stores CANONICAL project roots at write time (the single-
        # canonicalizer invariant from the worktree-collapse fix), so the stored
        # value is trusted as-is here. Re-deriving it would spawn git on every
        # delivery-targeting call -- including the steer path, which must never
        # spawn anything (test_dispatch_steer enforces that contract).
        root = Path(str(record["project_root"]))
        if label:
            return ((root, label, False),)
        if canonical_event_type(str(envelope.get("type") or "")) in {
            "result",
            "blocked",
            "user_need",
            "user_confirm",
        }:
            try:
                import goalflight_journal  # type: ignore

                if reader_authority is not None:
                    reader = reader_authority
                elif deadline is None:
                    reader = goalflight_journal.Journal.open_reader(root)
                else:
                    remaining_s = deadline - time.monotonic()
                    if remaining_s <= 0:
                        raise TimeoutError("carrier recovery pass budget expired")
                    reader = goalflight_journal.Journal.open_reader(
                        root,
                        retry_budget_s=remaining_s,
                        open_retry_budget_s=remaining_s,
                        transaction_budget_s=remaining_s,
                    )
                recipients = tuple(
                    str(row["label"])
                    for row in reader.lease_records()
                    if str(row.get("label") or "").strip()
                )
            except TimeoutError:
                raise
            except _EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS as exc:
                raise MessageError(
                    f"cannot resolve unowned terminal recipients: {exc}"
                ) from exc
            # A terminal transition must remain deliverable even when the
            # controller roster is momentarily empty. The wildcard is the
            # durable orphan recipient observed by a later registration.
            # Exact labels came from a non-transactional roster snapshot.  The
            # assignment write revalidates each one under BEGIN IMMEDIATE and
            # degrades a retired choice to the durable wildcard.
            return tuple((root, recipient, True) for recipient in recipients) or (
                (root, "*", False),
            )
        return ()
    payload = envelope.get("payload")
    if isinstance(payload, dict) and payload.get("project_root"):
        try:
            import goalflight_task  # type: ignore

            return (
                (
                    goalflight_task.resolve_project_root(str(payload["project_root"])),
                    "*",
                    False,
                ),
            )
        except _EXPECTED_OPTIONAL_ERRORS as exc:
            raise MessageError(f"cannot resolve project-scoped delivery: {exc}") from exc
    return ()


def _journal_call_with_deadline(client, deadline: float | None, action):
    if deadline is None:
        return action()
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("carrier recovery pass budget expired")
    previous = {
        name: getattr(client, name)
        for name in ("retry_budget_s", "open_retry_budget_s", "transaction_budget_s")
        if client is not None and hasattr(client, name)
    }
    try:
        for name, value in previous.items():
            setattr(client, name, min(float(value), remaining))
        return action()
    finally:
        for name, value in previous.items():
            setattr(client, name, value)


def _prepare_journal_delivery(
    envelope: dict,
    path: Path,
    *,
    replaced_envelopes: Iterable[dict] = (),
    deadline: float | None = None,
    reader_authority=None,
) -> tuple[dict[str, object], ...]:
    targets = _journal_call_with_deadline(
        reader_authority,
        deadline,
        lambda: _journal_delivery_targets(
            envelope,
            reader_authority=reader_authority,
            deadline=deadline,
        ),
    )
    if not targets:
        for replaced in replaced_envelopes:
            _withdraw_journal_delivery(replaced, path)
        return ()
    try:
        import goalflight_journal  # type: ignore

        source = envelope.get("source")
        origin_node = str(source.get("node") if isinstance(source, dict) else "local")
        replacement_keys_by_root: dict[Path, list[tuple[str, str, str]]] = {}
        for replaced in replaced_envelopes:
            replaced_source = replaced.get("source")
            replaced_origin = str(
                replaced_source.get("node")
                if isinstance(replaced_source, dict)
                else "local"
            )
            for (
                old_root,
                old_recipient,
                _require_active,
            ) in _journal_call_with_deadline(
                reader_authority,
                deadline,
                lambda: _journal_delivery_targets(
                    replaced,
                    reader_authority=reader_authority,
                    deadline=deadline,
                ),
            ):
                replacement_keys_by_root.setdefault(old_root, []).append(
                    (
                        old_recipient,
                        replaced_origin,
                        str(replaced.get("id") or ""),
                    )
                )
        target_roots = {
            project_root for project_root, _recipient, _require_active in targets
        }
        if any(old_root not in target_roots for old_root in replacement_keys_by_root):
            raise MessageError(
                "journal replacement cannot move an assigned event between projects"
            )
        assignments: list[dict[str, object]] = []
        authorities: dict[Path, object] = {}
        for project_root, recipient_label, require_active_recipient in targets:
            authority = authorities.get(project_root)
            if authority is None:
                remaining_s = (
                    None if deadline is None else deadline - time.monotonic()
                )
                if remaining_s is not None and remaining_s <= 0:
                    raise TimeoutError("carrier recovery pass budget expired")
                authority = (
                    goalflight_journal.open_or_create_journal(project_root)
                    if remaining_s is None
                    else goalflight_journal.Journal(
                        project_root,
                        retry_budget_s=remaining_s,
                        open_retry_budget_s=remaining_s,
                        transaction_budget_s=remaining_s,
                    )
                )
                authorities[project_root] = authority
            event_id = str(envelope.get("id") or "")
            stream_id = str(envelope.get("dispatch_id") or "")
            stream_seq = int(envelope.get("seq") or 0)
            event_type = str(envelope.get("type") or "")
            wake_class = event_wake_class(event_type, envelope.get("payload"))
            created_at = str(envelope.get("ts") or "")
            try:
                recorded = _journal_call_with_deadline(
                    authority,
                    deadline,
                    lambda: authority.record_delivery_event(
                        recipient_label=recipient_label,
                        origin_node=origin_node,
                        event_uuid=event_id,
                        stream_id=stream_id,
                        stream_seq=stream_seq,
                        carrier_path=path,
                        event_type=event_type,
                        wake_class=wake_class,
                        created_at=created_at,
                        replaces=replacement_keys_by_root.get(project_root, ()),
                        fallback_to_wildcard_if_inactive=require_active_recipient,
                    ),
                )
            except goalflight_journal.JournalIntegrityError:
                existing = authority.read_all(
                    """SELECT * FROM delivery_events
                       WHERE project_root = ? AND recipient_label IN (?, '*')
                         AND origin_node = ? AND event_uuid = ?
                         AND withdrawn_at IS NULL""",
                    (str(project_root), recipient_label, origin_node, event_id),
                )
                repairable = [
                    row
                    for row in existing
                    if row["stream_id"] == stream_id
                    and row["carrier_path"] == str(path.resolve(strict=False))
                    and row["event_type"] == event_type
                    and row["wake_class"] == wake_class
                    and row["created_at"] == created_at
                    and int(row["stream_seq"]) != stream_seq
                ]
                if len(repairable) != 1:
                    raise
                old = repairable[0]
                recorded = _journal_call_with_deadline(
                    authority,
                    deadline,
                    lambda: authority._repair_delivery_event_sequence_through_safe_prefix(
                        recipient_label=str(old["recipient_label"]),
                        origin_node=origin_node,
                        event_uuid=event_id,
                        stream_id=stream_id,
                        old_stream_seq=int(old["stream_seq"]),
                        stream_seq=stream_seq,
                        carrier_path=path,
                        event_type=event_type,
                        wake_class=wake_class,
                        created_at=created_at,
                    ),
                )
            if not recorded.committed:
                if recorded.retryable:
                    raise JournalRetryableError(
                        "journal delivery assignment exceeded its write budget"
                    )
                raise MessageError(
                    "journal delivery assignment was not committed: "
                    + str(recorded.reason or recorded.disposition.value)
                )
            actual_recipient = str(
                (recorded.value or {}).get("recipient_label") or recipient_label
            )
            assignments.append(
                {
                    "authority": authority,
                    "recipient_label": actual_recipient,
                    "origin_node": origin_node,
                    "event_uuid": str(envelope["id"]),
                }
            )
        return tuple(assignments)
    except MessageError:
        raise
    except TimeoutError:
        raise
    except _EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS as exc:
        raise MessageError(f"journal delivery assignment failed: {type(exc).__name__}: {exc}") from exc


def _mark_journal_delivery(
    assignments: Iterable[dict[str, object]],
) -> tuple[dict[str, object], ...]:
    deliveries: list[dict[str, object]] = []
    for assignment in assignments:
        authority = assignment["authority"]
        result = authority.mark_delivery_projected(
            recipient_label=str(assignment["recipient_label"]),
            origin_node=str(assignment["origin_node"]),
            event_uuid=str(assignment["event_uuid"]),
        )
        if not result.committed:
            if result.retryable:
                raise JournalRetryableError(
                    "journal delivery projection exceeded its write budget"
                )
            raise MessageError(
                "journal delivery projection was not committed: "
                + str(result.reason or result.disposition.value)
            )
        value = result.value or {}
        deliveries.append(
            {
                "project_root": str(value.get("project_root") or authority.project_root),
                "recipient_label": str(
                    value.get("recipient_label") or assignment["recipient_label"]
                ),
                "event_uuid": str(value.get("event_uuid") or assignment["event_uuid"]),
                "cursors": list(value.get("recipient_cursors") or ()),
            }
        )
    return tuple(deliveries)


def _controller_delivery_report(
    deliveries: Iterable[dict[str, object]],
    *,
    envelope: dict,
) -> dict[str, object]:
    delivery_items: list[dict[str, object]] = []
    for delivery in deliveries:
        cursors = [
            dict(cursor)
            for cursor in delivery.get("cursors", ())
            if isinstance(cursor, dict)
        ]
        item: dict[str, object] = {
            "delivered": bool(cursors),
            "project_root": str(delivery["project_root"]),
            "recipient_label": str(delivery["recipient_label"]),
            "event_uuid": str(delivery["event_uuid"]),
        }
        if len(cursors) == 1:
            item["cursor"] = cursors[0]
        elif cursors:
            item["cursors"] = cursors
        delivery_items.append(item)

    addressee_label = controller_addressee_label(envelope)
    delivered_count = sum(bool(item["delivered"]) for item in delivery_items)
    requested = bool(delivery_items) or addressee_label is not None
    if delivery_items and delivered_count == len(delivery_items):
        labels = ", ".join(str(item["recipient_label"]) for item in delivery_items)
        status = (
            "delivered_to_controller"
            if len(delivery_items) == 1
            else "delivered_to_controllers"
        )
        detail = f"message delivered to controller {labels}"
    elif delivered_count:
        status = "partially_delivered_to_controllers"
        detail = (
            f"message delivered to {delivered_count} of {len(delivery_items)} "
            "controller recipients"
        )
    elif addressee_label is not None:
        status = "controller_addressee_unresolved"
        detail = (
            f"message recorded for controller {addressee_label}, but no active "
            "controller cursor resolved; reached nobody"
        )
    else:
        status = "recorded_reached_nobody"
        detail = "message recorded with no controller recipient or worker delivery; reached nobody"

    report: dict[str, object] = {
        "requested": requested,
        "delivered": bool(delivered_count),
        "status": status,
        "detail": detail,
    }
    if len(delivery_items) == 1:
        report.update(delivery_items[0])
    elif delivery_items:
        report["deliveries"] = delivery_items
    return report


def _controller_delivery_report_after_projection(
    deliveries: Iterable[dict[str, object]],
    *,
    envelope: dict,
    projection_error: Exception | None,
) -> dict[str, object]:
    report = _controller_delivery_report(deliveries, envelope=envelope)
    if projection_error is not None:
        report.update(
            {
                "requested": True,
                "delivered": False,
                "status": "controller_projection_failed",
                "detail": (
                    "message recorded but controller delivery projection failed: "
                    f"{type(projection_error).__name__}: {projection_error}"
                ),
            }
        )
    return report


def _worker_journal_projection(
    envelope: dict,
    path: Path,
    *,
    replaced_envelopes: Iterable[dict] = (),
) -> tuple[tuple[dict[str, object], ...], Exception | None]:
    """Best-effort journal projection from the worker process."""
    try:
        return _mark_journal_delivery(
            _prepare_journal_delivery(
                envelope,
                path,
                replaced_envelopes=replaced_envelopes,
            )
        ), None
    except Exception as exc:
        return (), exc


def _worker_journal_outbox_dir(
    dispatch_id: str,
    *,
    outbox_dir: Path | None = None,
) -> Path:
    import goalflight_dispatch_paths

    dispatch_id = validate_stream_id(dispatch_id, path="dispatch_id")
    if outbox_dir is None:
        resolved = goalflight_dispatch_paths.worker_question_outbox_dir(dispatch_id)
    else:
        supplied = Path(outbox_dir).expanduser()
        resolved = goalflight_dispatch_paths.worker_question_outbox_dir(
            dispatch_id,
            dispatch_dir=supplied.parent,
        )
        if supplied.resolve(strict=False) != resolved.resolve(strict=False):
            raise MessageError(
                f"worker journal outbox does not match dispatch {dispatch_id!r}"
            )
    return resolved


def _configured_worker_journal_outbox_dir(dispatch_id: str) -> Path | None:
    configured = str(os.environ.get("GOALFLIGHT_QUESTION_OUTBOX_DIR") or "").strip()
    if not configured:
        return None
    return _worker_journal_outbox_dir(dispatch_id, outbox_dir=Path(configured))


def _worker_journal_outbox_storage_dir(
    outbox_dir: Path,
    *,
    deadline: float | None = None,
) -> Path:
    outbox_dir = Path(outbox_dir)
    storage_dir = outbox_dir / "journal"
    layout_marker = storage_dir / ".layout-v1"
    storage_dir.mkdir(mode=0o700, exist_ok=True)
    if layout_marker.is_file():
        return storage_dir
    timeout_secs = (
        2.0 if deadline is None else deadline - time.monotonic()
    )
    if timeout_secs <= 0:
        return storage_dir
    with mail_lock(outbox_dir / ".journal-layout.lock", timeout_secs=timeout_secs):
        if not layout_marker.is_file():
            with os.scandir(outbox_dir) as entries:
                for entry in entries:
                    if deadline is not None and time.monotonic() >= deadline:
                        return storage_dir
                    name = entry.name
                    is_legacy_record = name.startswith("journal-") and (
                        name.endswith((".delivery", ".published", ".retry", ".jsonl"))
                    )
                    is_legacy_queue_marker = name.startswith(".journal-") and name.endswith(
                        ".queued"
                    )
                    if not (
                        name in {".journal-sequence", ".journal-cursor"}
                        or is_legacy_queue_marker
                        or is_legacy_record
                    ):
                        continue
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    os.replace(entry.path, storage_dir / name)
            if deadline is None or time.monotonic() < deadline:
                _replace_fsync(layout_marker, b"v1\n")
    return storage_dir


def _worker_journal_outbox_record_path(outbox_dir: Path, sequence: int) -> Path:
    return _worker_journal_outbox_storage_dir(Path(outbox_dir)) / f"journal-{sequence:020d}.delivery"


def _worker_journal_outbox_queued_marker(outbox_dir: Path, event_id: str) -> Path:
    digest = hashlib.sha256(str(event_id).encode("utf-8")).hexdigest()
    return _worker_journal_outbox_storage_dir(Path(outbox_dir)) / f".journal-{digest}.queued"


def _read_bounded_regular_file(path: Path, limit: int) -> bytes:
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise MessageError(f"{path}: expected a regular file")
        with os.fdopen(fd, "rb") as handle:
            fd = -1
            return handle.read(limit + 1)
    finally:
        if fd >= 0:
            os.close(fd)


def _append_worker_journal_outbox(
    worker_dispatch_id: str,
    envelope: dict,
    *,
    replaced_envelopes: Iterable[dict] = (),
) -> int:
    outbox_dir = _configured_worker_journal_outbox_dir(worker_dispatch_id)
    if outbox_dir is None or not outbox_dir.is_dir():
        raise MessageError("worker question outbox is unavailable for journal delivery")
    event_id = str(envelope.get("id") or "")
    if not event_id:
        raise MessageError("worker journal outbox event is missing its id")
    storage_dir = _worker_journal_outbox_storage_dir(outbox_dir)
    queued_marker = _worker_journal_outbox_queued_marker(outbox_dir, event_id)
    if queued_marker.is_file():
        try:
            return int(queued_marker.read_text(encoding="ascii").strip())
        except (OSError, ValueError, UnicodeDecodeError):
            pass

    sequence_path = storage_dir / ".journal-sequence"
    with mail_lock(sequence_path, timeout_secs=2.0):
        if queued_marker.is_file():
            try:
                return int(queued_marker.read_text(encoding="ascii").strip())
            except (OSError, ValueError, UnicodeDecodeError):
                pass
        try:
            previous = int(sequence_path.read_text(encoding="ascii").strip())
        except FileNotFoundError:
            previous = 0
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            raise MessageError(f"worker journal outbox sequence is unreadable: {exc}") from exc
        if previous < 0:
            raise MessageError("worker journal outbox sequence is invalid")
        sequence = previous + 1
        while _worker_journal_outbox_record_path(outbox_dir, sequence).exists():
            sequence += 1
        record = {
            "schema": _WORKER_JOURNAL_OUTBOX_SCHEMA,
            "dispatch_id": worker_dispatch_id,
            "sequence": sequence,
            "project_journal_delivery": True,
            "envelope": envelope,
            "replaced_envelopes": [dict(item) for item in replaced_envelopes],
        }
        encoded = (json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n").encode(
            "utf-8"
        )
        if len(encoded) > _WORKER_JOURNAL_OUTBOX_MAX_RECORD_BYTES:
            raise MessageError("worker journal outbox record exceeds its byte limit")
        _replace_fsync(_worker_journal_outbox_record_path(outbox_dir, sequence), encoded)
        _replace_fsync(sequence_path, f"{sequence}\n".encode("ascii"))
        _replace_fsync(queued_marker, f"{sequence}\n".encode("ascii"))
    return sequence


def _worker_journal_projection_with_outbox(
    envelope: dict,
    path: Path,
    *,
    worker_dispatch_id: str,
    replaced_envelopes: Iterable[dict] = (),
) -> tuple[tuple[dict[str, object], ...], Exception | None]:
    deliveries, projection_error = _worker_journal_projection(
        envelope,
        path,
        replaced_envelopes=replaced_envelopes,
    )
    if projection_error is None:
        return deliveries, None
    try:
        _append_worker_journal_outbox(
            worker_dispatch_id,
            envelope,
            replaced_envelopes=replaced_envelopes,
        )
    except Exception as outbox_error:
        return (), MessageError(
            f"{projection_error}; worker journal outbox append failed: {outbox_error}"
        )
    return deliveries, projection_error


def worker_journal_outbox_has_event(event_id: str) -> bool:
    worker_dispatch_id = str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip()
    if not worker_dispatch_id:
        return False
    outbox_dir = _configured_worker_journal_outbox_dir(worker_dispatch_id)
    if outbox_dir is None:
        return False
    return _worker_journal_outbox_queued_marker(outbox_dir, event_id).is_file()


def _worker_journal_outbox_quarantine(
    outbox_dir: Path,
    sequence: int,
    raw: bytes,
    reason: str,
    *,
    deadline: float,
) -> None:
    quarantine_carrier = _worker_journal_outbox_storage_dir(outbox_dir) / f"journal-{sequence:020d}.jsonl"
    row = _quarantine_row(quarantine_carrier, 0, reason, raw)
    remaining = max(0.001, deadline - time.monotonic())
    _record_quarantine(
        row,
        lock_timeout_secs=remaining,
        max_recovery_bytes=_WORKER_JOURNAL_OUTBOX_QUARANTINE_SCAN_BYTES,
    )


def _read_worker_journal_outbox_cursor(
    path: Path,
    dispatch_id: str,
) -> tuple[int, dict[str, object] | None]:
    try:
        raw = _read_bounded_regular_file(
            path, _WORKER_JOURNAL_OUTBOX_CURSOR_MAX_BYTES
        )
    except FileNotFoundError:
        return 0, None
    except OSError as exc:
        raise MessageError("worker journal outbox cursor is unreadable") from exc
    if len(raw) > _WORKER_JOURNAL_OUTBOX_CURSOR_MAX_BYTES:
        raise MessageError("worker journal outbox cursor exceeds its byte limit")
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise MessageError("worker journal outbox cursor is invalid JSON") from None
    if (
        not isinstance(value, dict)
        or value.get("schema") != "goalflight.worker-journal-cursor.v1"
        or value.get("dispatch_id") != dispatch_id
        or isinstance(value.get("last_sequence"), bool)
        or not isinstance(value.get("last_sequence"), int)
        or value["last_sequence"] < 0
    ):
        raise MessageError("worker journal outbox cursor has an invalid shape")
    carrier_scan = value.get("carrier_scan")
    if carrier_scan is not None and (
        not isinstance(carrier_scan, dict)
        or any(
            isinstance(carrier_scan.get(name), bool)
            or not isinstance(carrier_scan.get(name), int)
            or carrier_scan[name] < 0
            for name in (
                "sequence",
                "device",
                "inode",
                "file_size",
                "offset",
                "line_no",
            )
        )
        or not isinstance(carrier_scan.get("skipping_line", False), bool)
        or not isinstance(carrier_scan.get("target_sequence_seen", False), bool)
        or not isinstance(carrier_scan.get("task_nudge_replaced", False), bool)
        or (
            carrier_scan.get("skipped_line_offset") is not None
            and (
                isinstance(carrier_scan.get("skipped_line_offset"), bool)
                or not isinstance(carrier_scan.get("skipped_line_offset"), int)
                or carrier_scan["skipped_line_offset"] < 0
            )
        )
        or (
            "carrier_high_water" in carrier_scan
            and (
                isinstance(carrier_scan.get("carrier_high_water"), bool)
                or not isinstance(carrier_scan.get("carrier_high_water"), int)
                or carrier_scan["carrier_high_water"] < 0
            )
        )
    ):
        raise MessageError("worker journal outbox cursor has an invalid carrier scan")
    return int(value["last_sequence"]), carrier_scan


def _write_worker_journal_outbox_cursor(
    path: Path,
    dispatch_id: str,
    sequence: int,
    *,
    carrier_scan: dict[str, object] | None = None,
) -> None:
    payload = {
        "schema": "goalflight.worker-journal-cursor.v1",
        "dispatch_id": dispatch_id,
        "last_sequence": sequence,
    }
    if carrier_scan is not None:
        payload["carrier_scan"] = carrier_scan
    _replace_fsync(
        path,
        (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode(
            "utf-8"
        ),
    )


def _worker_journal_outbox_retry_path(record_path: Path) -> Path:
    return record_path.with_suffix(".retry")


def _read_worker_journal_outbox_retry(path: Path) -> tuple[int, float]:
    try:
        raw = _read_bounded_regular_file(path, 4096)
        if len(raw) > 4096:
            return 0, 0.0
        value = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, ValueError, RecursionError):
        return 0, 0.0
    failures = value.get("failures") if isinstance(value, dict) else None
    retry_at = value.get("retry_at") if isinstance(value, dict) else None
    if (
        isinstance(failures, bool)
        or not isinstance(failures, int)
        or failures < 0
        or isinstance(retry_at, bool)
        or not isinstance(retry_at, (int, float))
        or not math.isfinite(float(retry_at))
    ):
        return 0, 0.0
    return failures, float(retry_at)


def _write_worker_journal_outbox_retry(
    path: Path,
    *,
    failures: int,
    retry_at: float,
    reason: str,
) -> None:
    payload = {
        "schema": "goalflight.worker-journal-retry.v1",
        "failures": failures,
        "retry_at": retry_at,
        "reason": reason[:2048],
    }
    _replace_fsync(
        path,
        (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode(
            "utf-8", "replace"
        ),
    )


def project_worker_journal_outbox(
    dispatch_id: str,
    *,
    outbox_dir: Path | None = None,
    messages_dir: Path | None = None,
    max_records: int = _WORKER_JOURNAL_OUTBOX_MAX_RECORDS_PER_PASS,
    max_bytes: int = _WORKER_JOURNAL_OUTBOX_MAX_BYTES_PER_PASS,
    budget_s: float = _WORKER_JOURNAL_OUTBOX_PASS_BUDGET_S,
    min_first_record_age_s: float = 0.0,
) -> int:
    """Project one dispatch's bounded journal outbox slice, in its own sequence."""
    import goalflight_journal  # type: ignore

    dispatch_id = _validate_post_stream_id(dispatch_id, path="dispatch_id")
    if isinstance(max_records, bool) or max_records < 1:
        raise ValueError("worker journal outbox max_records must be positive")
    if isinstance(max_bytes, bool) or max_bytes < 1:
        raise ValueError("worker journal outbox max_bytes must be positive")
    if not math.isfinite(float(budget_s)) or budget_s <= 0:
        raise ValueError("worker journal outbox budget_s must be positive")
    if isinstance(min_first_record_age_s, bool):
        raise ValueError("worker journal outbox minimum record age must be nonnegative")
    try:
        min_first_record_age_s = float(min_first_record_age_s)
    except (TypeError, ValueError) as exc:
        raise ValueError("worker journal outbox minimum record age must be nonnegative") from exc
    if (
        not math.isfinite(min_first_record_age_s)
        or min_first_record_age_s < 0
    ):
        raise ValueError("worker journal outbox minimum record age must be nonnegative")
    deadline = time.monotonic() + float(budget_s)
    outbox_dir = _worker_journal_outbox_dir(dispatch_id, outbox_dir=outbox_dir)
    if not outbox_dir.is_dir():
        return 0
    if messages_dir is None:
        messages_dir = default_messages_dir()
    try:
        storage_dir = _worker_journal_outbox_storage_dir(
            outbox_dir,
            deadline=deadline,
        )
    except TimeoutError:
        return 0
    if time.monotonic() >= deadline:
        return 0
    sequence_path = storage_dir / ".journal-sequence"
    cursor_path = storage_dir / ".journal-cursor"
    if not sequence_path.is_file():
        return 0
    projected = 0
    bytes_read = 0
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return 0
    with contextlib.ExitStack() as locks:
        try:
            locks.enter_context(mail_lock(cursor_path, timeout_secs=remaining))
        except TimeoutError:
            return 0
        last_sequence, carrier_scan = _read_worker_journal_outbox_cursor(
            cursor_path,
            dispatch_id,
        )
        try:
            sequence_raw = _read_bounded_regular_file(sequence_path, 128)
            if len(sequence_raw) > 128:
                raise MessageError("worker journal outbox sequence exceeds its byte limit")
            max_sequence = int(sequence_raw.decode("ascii").strip())
        except FileNotFoundError:
            max_sequence = 0
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise MessageError(f"worker journal outbox sequence is unreadable: {exc}") from exc
        if max_sequence < 0:
            raise MessageError("worker journal outbox sequence is invalid")
        if min_first_record_age_s and last_sequence < max_sequence:
            first_record = storage_dir / f"journal-{last_sequence + 1:020d}.delivery"
            try:
                first_record_age_s = time.time() - first_record.stat().st_mtime
            except FileNotFoundError:
                first_record_age_s = min_first_record_age_s
            if first_record_age_s < min_first_record_age_s:
                return 0

        processed = 0
        while processed < max_records and time.monotonic() < deadline:
            sequence = last_sequence + 1
            record_path = storage_dir / f"journal-{sequence:020d}.delivery"
            if not record_path.exists():
                if sequence > max_sequence:
                    break
                marker_path = record_path.with_suffix(".published")
                _replace_fsync(marker_path, b"missing outbox record\n")
                last_sequence = sequence
                _write_worker_journal_outbox_cursor(cursor_path, dispatch_id, sequence)
                processed += 1
                continue
            raw = b""
            try:
                raw = _read_bounded_regular_file(
                    record_path,
                    _WORKER_JOURNAL_OUTBOX_MAX_RECORD_BYTES,
                )
                bytes_read += len(raw)
                if len(raw) > _WORKER_JOURNAL_OUTBOX_MAX_RECORD_BYTES:
                    raise ValueError("outbox record exceeds its byte limit")
                if bytes_read > max_bytes and processed:
                    break
                value = json.loads(raw.decode("utf-8"))
                if (
                    not isinstance(value, dict)
                    or value.get("schema") != _WORKER_JOURNAL_OUTBOX_SCHEMA
                    or value.get("dispatch_id") != dispatch_id
                    or isinstance(value.get("sequence"), bool)
                    or value.get("sequence") != sequence
                    or value.get("project_journal_delivery") is not True
                    or not isinstance(value.get("envelope"), dict)
                    or not isinstance(value.get("replaced_envelopes", []), list)
                    or any(
                        not isinstance(item, dict)
                        for item in value.get("replaced_envelopes", [])
                    )
                ):
                    raise ValueError("outbox record has an invalid shape")
                envelope = value["envelope"]
                validate_envelope(
                    envelope,
                    expected_dispatch_id=str(envelope.get("dispatch_id") or ""),
                )
            except (OSError, UnicodeDecodeError, ValueError, RecursionError, MessageError) as exc:
                try:
                    _worker_journal_outbox_quarantine(
                        outbox_dir,
                        sequence,
                        raw,
                        f"invalid worker journal outbox record: {exc}",
                        deadline=deadline,
                    )
                except Exception:
                    pass
                _replace_fsync(record_path.with_suffix(".published"), b"quarantined\n")
                last_sequence = sequence
                _write_worker_journal_outbox_cursor(cursor_path, dispatch_id, sequence)
                processed += 1
                continue

            source = envelope.get("source")
            is_steer = isinstance(source, dict) and (
                (
                    source.get("adapter") == "goalflight-dispatch"
                    and source.get("transport") == "steer"
                )
                or (
                    source.get("adapter") == "journal-outbox"
                    and source.get("transport") == "journal"
                )
            )
            record_projected = False
            if not is_steer:
                outbox_dispatch_id = _validate_post_stream_id(
                    envelope["dispatch_id"], path="envelope.dispatch_id"
                )
                carrier_path = inbox_path(messages_dir, outbox_dispatch_id)
                envelope_source = envelope.get("source")
                posting_project_root, posting_controller_label = _stream_posting_project(
                    str(envelope["dispatch_id"]),
                    addressee=(
                        envelope.get("addressee")
                        if isinstance(envelope.get("addressee"), dict)
                        else None
                    ),
                    source=envelope_source if isinstance(envelope_source, dict) else {},
                )
                retry_path = _worker_journal_outbox_retry_path(record_path)
                failures, retry_at = _read_worker_journal_outbox_retry(retry_path)
                if retry_at > time.time():
                    break
                carrier_byte_budget = max_bytes - bytes_read
                if carrier_byte_budget <= 0:
                    break
                carrier_scan_pending = False
                retired_event = False
                try:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    with carrier_transaction(
                        carrier_path,
                        lock_timeout_secs=remaining,
                    ) as transaction:
                        _ensure_stream_owner(
                            transaction.path,
                            dispatch_id=str(envelope["dispatch_id"]),
                            project_root=posting_project_root,
                            controller_label=posting_controller_label,
                        )
                        current = False
                        if transaction.path.exists():
                            info = transaction.path.stat()
                            scan = carrier_scan
                            if not (
                                isinstance(scan, dict)
                                and scan.get("sequence") == sequence
                                and scan.get("device") == int(info.st_dev)
                                and scan.get("inode") == int(info.st_ino)
                                and scan.get("offset", 0) <= int(info.st_size)
                            ):
                                scan = None
                            offset = int(scan.get("offset", 0)) if scan else 0
                            line_no = int(scan.get("line_no", 1)) if scan else 1
                            skipping_line = bool(scan.get("skipping_line", False)) if scan else False
                            target_sequence_seen = (
                                bool(scan.get("target_sequence_seen", False)) if scan else False
                            )
                            task_nudge_replaced = (
                                bool(scan.get("task_nudge_replaced", False)) if scan else False
                            )
                            carrier_high_water = (
                                int(scan.get("carrier_high_water", 0)) if scan else 0
                            )
                            skipped_line_offset = (
                                scan.get("skipped_line_offset") if scan else None
                            )
                            carrier_max_bytes = min(
                                carrier_byte_budget,
                                _WORKER_JOURNAL_OUTBOX_MAX_BYTES_PER_PASS,
                            )
                            scan_slice = transaction.read_recovery_slice(
                                offset,
                                max_bytes=carrier_max_bytes,
                                max_records=16,
                                line_no=line_no,
                                deadline=deadline,
                                skipping_line=skipping_line,
                                skipped_line_offset=skipped_line_offset,
                            )
                            bytes_read += scan_slice.bytes_read
                            carrier_result = _read_envelope_records(
                                transaction.path,
                                tolerate_errors=True,
                                locked_data=scan_slice.data,
                                offset_base=scan_slice.data_offset,
                                first_line_no=line_no,
                                include_records=True,
                                seen_sequences={int(envelope["seq"])}
                                if target_sequence_seen
                                else set(),
                                record_quarantine=False,
                            )
                            carrier_high_water = max(
                                carrier_high_water,
                                max(
                                    (int(item.get("seq") or 0) for item in carrier_result.envelopes),
                                    default=0,
                                ),
                            )
                            for carrier_record in carrier_result.records:
                                if carrier_record.error is None:
                                    continue
                                _emit_carrier_error(carrier_record.error)
                                error = carrier_record.error
                                remaining = deadline - time.monotonic()
                                if (
                                    error.get("hash")
                                    and isinstance(error.get("bytes"), list)
                                    and remaining > 0
                                ):
                                    quarantine_row = {
                                        "path": str(transaction.path),
                                        "offset": carrier_record.offset,
                                        "reason": str(error.get("reason") or "invalid carrier record"),
                                        "hash": error["hash"],
                                        "bytes": error["bytes"],
                                    }
                                    _record_quarantine(
                                        quarantine_row,
                                        lock_timeout_secs=remaining,
                                        max_recovery_bytes=_WORKER_JOURNAL_OUTBOX_QUARANTINE_SCAN_BYTES,
                                    )
                            current_envelope = next(
                                (
                                    item
                                    for item in carrier_result.envelopes
                                    if item.get("id") == envelope.get("id")
                                    and isinstance(item.get("source"), dict)
                                    and isinstance(envelope.get("source"), dict)
                                    and item["source"].get("node")
                                    == envelope["source"].get("node")
                                ),
                                None,
                            )
                            current = current_envelope is not None
                            same_event_present = any(
                                item.get("id") == envelope.get("id")
                                for item in carrier_result.envelopes
                            )
                            task_nudge_replaced = task_nudge_replaced or any(
                                int(item.get("seq") or 0)
                                > int(envelope.get("seq") or 0)
                                and _is_task_store_nudge_replacement(envelope, item)
                                and not same_event_present
                                for item in carrier_result.envelopes
                            )
                            if current_envelope is not None:
                                immutable_fields = (
                                    "schema", "schema_version", "id", "dispatch_id",
                                    "ts", "source", "type", "priority", "payload",
                                    "addressee", "author_digest",
                                )
                                if any(
                                    current_envelope.get(key) != envelope.get(key)
                                    for key in immutable_fields
                                ):
                                    raise MessageError(
                                        "worker journal outbox event conflicts with its carrier row"
                                    )
                                envelope = current_envelope
                            target_sequence_seen = target_sequence_seen or any(
                                int(item["seq"]) == int(envelope["seq"])
                                for item in carrier_result.envelopes
                            )
                            scan_complete = (
                                scan_slice.next_offset >= scan_slice.file_size
                                and not scan_slice.skipping_line
                            )
                            if current:
                                carrier_scan = None
                            elif not scan_complete:
                                next_line_no = line_no + len(carrier_result.records)
                                if scan_slice.skipped_line is not None:
                                    next_line_no += 1
                                carrier_scan = {
                                    "sequence": sequence,
                                    "device": scan_slice.device,
                                    "inode": scan_slice.inode,
                                    "file_size": scan_slice.file_size,
                                    "offset": scan_slice.next_offset,
                                    "line_no": next_line_no,
                                    "skipping_line": scan_slice.skipping_line,
                                    "skipped_line_offset": scan_slice.skipped_line_offset,
                                    "target_sequence_seen": target_sequence_seen,
                                    "carrier_high_water": carrier_high_water,
                                    "task_nudge_replaced": task_nudge_replaced,
                                }
                                _write_worker_journal_outbox_cursor(
                                    cursor_path,
                                    dispatch_id,
                                    last_sequence,
                                    carrier_scan=carrier_scan,
                                )
                                carrier_scan_pending = True
                            else:
                                carrier_scan = None
                                if not current:
                                    targets = _journal_delivery_targets(
                                        envelope,
                                        deadline=deadline,
                                    )
                                    assignments = []
                                    source = envelope.get("source")
                                    origin_node = str(
                                        source.get("node")
                                        if isinstance(source, dict)
                                        else "local"
                                    )
                                    for project_root, _recipient, _require_active in targets:
                                        remaining = deadline - time.monotonic()
                                        if remaining <= 0:
                                            raise TimeoutError(
                                                "carrier recovery pass budget expired"
                                            )
                                        reader = goalflight_journal.Journal.open_reader(
                                            project_root,
                                            retry_budget_s=remaining,
                                            open_retry_budget_s=remaining,
                                            transaction_budget_s=remaining,
                                        )
                                        assignments.extend(
                                            reader.read_all(
                                                """SELECT withdrawn_at FROM delivery_events
                                                   WHERE project_root = ? AND origin_node = ?
                                                     AND event_uuid = ? AND stream_id = ?
                                                     AND stream_seq = ? AND carrier_path = ?""",
                                                (
                                                    str(project_root),
                                                    origin_node,
                                                    str(envelope.get("id") or ""),
                                                    str(envelope.get("dispatch_id") or ""),
                                                    int(envelope.get("seq") or 0),
                                                    str(carrier_path.resolve(strict=False)),
                                                ),
                                            )
                                        )
                                    retired_event = bool(assignments) and all(
                                        row["withdrawn_at"] is not None
                                        for row in assignments
                                    )
                                    payload = envelope.get("payload")
                                    retired_event = retired_event or (
                                        not assignments
                                        and isinstance(payload, dict)
                                        and payload.get("replaceable") is True
                                        and any(
                                            item.get("dispatch_id")
                                            == envelope.get("dispatch_id")
                                            and int(item.get("seq") or 0)
                                            > int(envelope.get("seq") or 0)
                                            and isinstance(item.get("source"), dict)
                                            and isinstance(source, dict)
                                            and item["source"].get("node")
                                            == source.get("node")
                                            for item in carrier_result.envelopes
                                        )
                                    )
                                    retired_event = retired_event or task_nudge_replaced
                                    if not retired_event:
                                        envelope = dict(envelope)
                                        envelope["seq"] = carrier_high_water + 1
                                        _carrier_append_locked(transaction, envelope)
                                        current = True
                        else:
                            carrier_scan = None
                            transaction.read_bytes()
                            envelope = dict(envelope)
                            envelope["seq"] = 1
                            _carrier_append_locked(transaction, envelope)
                            current = True
                        if current:
                            _write_worker_journal_outbox_cursor(
                                cursor_path,
                                dispatch_id,
                                last_sequence,
                            )
                            assignments = _prepare_journal_delivery(
                                envelope,
                                carrier_path,
                                replaced_envelopes=value.get("replaced_envelopes", []),
                                deadline=deadline,
                            )
                            for assignment in assignments:
                                authority = assignment["authority"]
                                _journal_call_with_deadline(
                                    authority,
                                    deadline,
                                    lambda assignment=assignment: _mark_journal_delivery(
                                        (assignment,)
                                    ),
                                )
                            record_projected = True
                    if carrier_scan_pending:
                        break
                    with contextlib.suppress(OSError):
                        retry_path.unlink()
                except (TimeoutError, JournalRetryableError):
                    break
                except Exception as exc:
                    failures += 1
                    if failures >= _WORKER_JOURNAL_OUTBOX_MAX_PROJECTION_FAILURES:
                        try:
                            _worker_journal_outbox_quarantine(
                                outbox_dir,
                                sequence,
                                raw,
                                "journal projection failed after "
                                f"{failures} attempts: {type(exc).__name__}: {exc}",
                                deadline=deadline,
                            )
                        except Exception:
                            break
                        _replace_fsync(
                            record_path.with_suffix(".published"),
                            b"quarantined after repeated journal projection failures\n",
                        )
                        last_sequence = sequence
                        _write_worker_journal_outbox_cursor(
                            cursor_path,
                            dispatch_id,
                            sequence,
                        )
                        processed += 1
                        continue
                    retry_delay = min(
                        _WORKER_JOURNAL_OUTBOX_RETRY_BASE_S * (2 ** (failures - 1)),
                        2.0,
                    )
                    _write_worker_journal_outbox_retry(
                        retry_path,
                        failures=failures,
                        retry_at=time.time() + retry_delay,
                        reason=f"{type(exc).__name__}: {exc}",
                    )
                    break
            if not record_path.with_suffix(".published").exists():
                goalflight_steer_mailbox.write_worker_question_published_marker(
                    record_path.with_suffix(".published")
                )
            last_sequence = sequence
            _write_worker_journal_outbox_cursor(cursor_path, dispatch_id, sequence)
            if record_projected:
                projected += 1
            processed += 1
            if bytes_read >= max_bytes:
                break
    return projected


def _withdraw_journal_delivery(envelope: dict, path: Path) -> None:
    for assignment in _prepare_journal_delivery(envelope, path):
        authority = assignment["authority"]
        result = authority.withdraw_delivery_event(
            recipient_label=str(assignment["recipient_label"]),
            origin_node=str(assignment["origin_node"]),
            event_uuid=str(assignment["event_uuid"]),
        )
        if not result.committed:
            raise MessageError(
                "journal delivery withdrawal was not committed: "
                + str(result.reason or result.disposition.value)
            )


def _steer_worker_classification(record: dict) -> str:
    import goalflight_ledger  # type: ignore

    return goalflight_ledger.classify(record)


def _deliver_message_to_worker(
    dispatch_id: str,
    envelope: dict,
    *,
    retain_terminal_worker_view: bool = False,
) -> dict:
    record, lookup_error = _dispatch_record(dispatch_id)
    if lookup_error is not None:
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": False,
            "status": "worker_delivery_failed",
            "detail": f"message recorded but dispatch lookup failed: {lookup_error}",
        }
    if record is None:
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": False,
            "status": "recorded_only_no_dispatch",
            "detail": "message recorded; no matching dispatch record, so no worker delivery was attempted",
        }
    try:
        if envelope.get("source", {}).get("transport") == "steer":
            classification = _steer_worker_classification(record)
        else:
            import goalflight_ledger  # type: ignore

            classification = goalflight_ledger.classify(record)
    except _EXPECTED_OPTIONAL_ERRORS as exc:
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": False,
            "status": "worker_delivery_failed",
            "detail": f"message recorded but worker liveness classification failed: {type(exc).__name__}: {exc}",
        }
    # A detached worker intentionally survives controller death. Ledger
    # classification verifies its PID+identity and is authoritative over that
    # otherwise-terminal state label; all other terminal records remain record-only.
    detached_live = classification == "expected_live" and bool(record.get("detached")) and (
        record.get("state") == "controller_dead"
        or (
            record.get("state") == "orphaned"
            and (record.get("reason") or record.get("error")) == "controller_dead"
        )
    )
    if (
        _record_is_terminal(record)
        and classification not in {
            "expected_live",
            "identity_indeterminate",
            "unknown_no_pid",
        }
        and not detached_live
    ):
        state = record.get("terminal_state") or record.get("state") or "terminal"
        if not retain_terminal_worker_view:
            return {
                "requested": True,
                "delivered": False,
                "worker_view_written": False,
                "status": "terminal_recorded_only",
                "dispatch_state": str(state),
                "detail": "message recorded for terminal dispatch; no worker will read it",
            }
        # Legacy `dispatch steer` keeps terminal rows in the view because a
        # restarted ACP session can reuse the dispatch id and must reject stale
        # confirmation replies by sequence/generation rather than lose them.
        try:
            steer_path, steer_entry = goalflight_steer_mailbox.append_message_view(dispatch_id, envelope)
        except (OSError, ValueError, MessageError) as exc:
            return {
                "requested": True,
                "delivered": False,
                "worker_view_written": False,
                "status": "terminal_recorded_only",
                "dispatch_state": str(state),
                "detail": (
                    "message recorded for terminal dispatch; no worker will read it, and its retained "
                    f"worker view could not be written: {type(exc).__name__}: {exc}"
                ),
            }
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": True,
            "status": "terminal_recorded_only",
            "dispatch_state": str(state),
            "steer_path": str(steer_path),
            "steer_seq": steer_entry["seq"],
            "steer_entry": steer_entry,
            "detail": "message recorded for terminal dispatch and retained in its worker view; no current worker will read it",
        }
    if classification not in {"expected_live", "queued_capacity"}:
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": False,
            "status": "worker_unavailable",
            "dispatch_classification": classification,
            "detail": f"message recorded; dispatch is {classification}, so no worker delivery was attempted",
        }
    try:
        steer_path, steer_entry = goalflight_steer_mailbox.append_message_view(dispatch_id, envelope)
    except (OSError, ValueError, MessageError) as exc:
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": False,
            "status": "worker_delivery_failed",
            "detail": f"message recorded but worker delivery failed: {type(exc).__name__}: {exc}",
        }
    if classification == "queued_capacity":
        return {
            "requested": True,
            "delivered": False,
            "worker_view_written": True,
            "status": "worker_view_queued",
            "dispatch_classification": classification,
            "steer_path": str(steer_path),
            "steer_seq": steer_entry["seq"],
            "steer_entry": steer_entry,
            "detail": "message recorded and queued in the worker-visible steer mailbox; no worker is running yet",
        }
    return {
        "requested": True,
        "delivered": True,
        "worker_view_written": True,
        "status": "worker_view_written",
        "dispatch_classification": classification,
        "steer_path": str(steer_path),
        "steer_seq": steer_entry["seq"],
        "steer_entry": steer_entry,
        "detail": "message recorded and written to the worker-visible steer mailbox",
    }


def _controller_delivery_requested(dispatch_id: str, msg_type: str) -> bool:
    """A worker posting to its own inbox is worker→controller sideband."""
    return (
        os.environ.get("GOALFLIGHT_DISPATCH_ID") != dispatch_id
        and canonical_event_type(msg_type) in CONTROLLER_CHANNEL_TYPES
    )


def _presented_ambient_controller_capability() -> str | None:
    """Return one unambiguous controller capability carried by this poster."""
    if str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip():
        return None
    capabilities = {
        value
        for value in (
            str(os.environ.get("GOALFLIGHT_CONTROLLER_LEASE_NONCE") or "").strip(),
            str(os.environ.get("GOALFLIGHT_CONTROLLER_SESSION_ID") or "").strip(),
        )
        if value
    }
    return next(iter(capabilities)) if len(capabilities) == 1 else None


def _controller_post_source_label() -> str | None:
    """Return the declared outbound controller label, or None.

    Worker shells (``GOALFLIGHT_DISPATCH_ID``) never inherit a controller
    name. The only real source is the operator-declared
    ``GOALFLIGHT_CONTROLLER_LABEL``. ``resolve_controller_label``'s PID /
    repo-name fallback is a worktree-invariant *session* identity — not a
    sender. Using it here would stamp a from-line the poster did not declare
    (a pid or a directory name), which is the original incident with the
    tool's authority behind the guess. Unestablishable stays ``None``; the
    caller stamps the explicit ``UNKNOWN`` sentinel.
    """
    if str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip():
        return None
    raw = str(os.environ.get("GOALFLIGHT_CONTROLLER_LABEL") or "").strip()
    return raw[:64] or None


def _stamp_controller_source_label(source: dict) -> None:
    """Attribute controller-transport mail in place: label, else UNKNOWN.

    Trusted, not lease-validated. Labels are addressing metadata. A poster
    already had to hold a lease to admit controller mail, but several
    controllers can hold leases on one journal at once, and MCP / status /
    fleet posters may not carry a unique lease nonce in-process. Checking the
    declared name against "the" held lease is therefore ambiguous, and
    treating an unvalidatable name as UNKNOWN would blank those producers
    while still not proving authorship. Proof remains ``author_digest`` from
    a presented capability (see ``envelope_authored_by_controller``).

    Consequence: ``from`` on relay is a self-asserted name. A process that
    sets ``GOALFLIGHT_CONTROLLER_LABEL`` or passes ``source.controller_label``
    is believed. Readers must not treat the field as authenticated identity.
    An unestablishable name is the explicit sentinel UNKNOWN — never omitted,
    never a pid, never a repo or directory name.
    """
    if str(source.get("transport") or "") != "controller":
        return
    if str(source.get("controller_label") or "").strip():
        return
    label = _controller_post_source_label()
    source["controller_label"] = label if label else UNKNOWN_CONTROLLER_LABEL


def _controller_sender_session_id(dispatch_id: str) -> str | None:
    """Return an explicitly carried controller session, without acquiring.

    Steer is a short-lived sideband command. Re-probing the controller lease
    here used the project-root write/read canonicalizer, which shells out to
    git before the message carrier was written. A missing or ambiguous session
    stays ``None``; source metadata is descriptive and wake filtering must not
    guess an author.
    """
    for key in ("GOALFLIGHT_CONTROLLER_SESSION_ID", "GOALFLIGHT_CONTROLLER_LEASE_NONCE"):
        value = str(os.environ.get(key) or "").strip()
        if value:
            return value
    record, _classification = _dispatch_record(dispatch_id)
    session_id = (record or {}).get("controller_session_id")
    if isinstance(session_id, str) and session_id.strip():
        return session_id.strip()
    return None


def _steer_sender_project_root() -> Path:
    """Resolve the controller command's project identity without acquiring."""
    requested = os.environ.get("GOALFLIGHT_PROJECT_ROOT")
    try:
        requested = requested or str(Path.cwd())
        return Path(requested).expanduser().resolve(strict=False)
    except (OSError, RuntimeError) as exc:
        raise MessageError(
            f"cannot resolve steer sender project_root {requested!r}: {exc}"
        ) from exc


def _steer_sender_identity() -> dict[str, object]:
    """Return the sender fields stamped on every controller steer."""
    label = _controller_post_source_label() or UNKNOWN_CONTROLLER_LABEL
    raw_pid = str(os.environ.get("GOALFLIGHT_CONTROLLER_PID") or "").strip()
    try:
        pid = int(raw_pid) if raw_pid else os.getpid()
    except (TypeError, ValueError):
        pid = os.getpid()
    if pid <= 0:
        pid = os.getpid()
    return {
        "controller_label": str(label),
        "controller_pid": pid,
        "project_root": str(_steer_sender_project_root()),
    }


def _canonical_steer_project_root(value: object) -> Path | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        root = Path(value).expanduser().resolve(strict=False)
        return root if root.is_dir() else None
    except (OSError, RuntimeError):
        return None


def _steer_project_identity(root: Path) -> tuple[object, ...] | None:
    """Return a worktree-invariant identity using only local metadata.

    Ledger roots are collapsed through git when they are written. A steer must
    not run git again, but a controller may invoke it from a linked worktree.
    The linked worktree's ``.git`` file points at a gitdir whose ``commondir``
    names the same repository metadata directory as the main checkout.
    """
    current = root
    while True:
        marker = current / ".git"
        try:
            marker_stat = marker.stat()
        except FileNotFoundError:
            parent = current.parent
            if parent == current:
                break
            current = parent
            continue
        except OSError:
            return None

        if stat.S_ISDIR(marker_stat.st_mode):
            try:
                common_stat = marker.stat()
            except OSError:
                return None
            return ("git", common_stat.st_dev, common_stat.st_ino)
        if not stat.S_ISREG(marker_stat.st_mode):
            return None
        try:
            line = marker.read_text(encoding="utf-8").splitlines()[0]
        except (OSError, IndexError, UnicodeError):
            return None
        prefix = "gitdir:"
        if not line.lower().startswith(prefix):
            return None
        gitdir = Path(line[len(prefix) :].strip())
        if not gitdir.is_absolute():
            gitdir = marker.parent / gitdir
        try:
            gitdir = gitdir.resolve(strict=False)
            common_file = gitdir / "commondir"
            common = common_file.read_text(encoding="utf-8").strip()
            common_path = Path(common)
            if not common_path.is_absolute():
                common_path = gitdir / common_path
            common_stat = common_path.resolve(strict=False).stat()
        except (OSError, UnicodeError, ValueError):
            return None
        return ("git", common_stat.st_dev, common_stat.st_ino)

    try:
        path_stat = root.stat()
    except OSError:
        return None
    return ("path", path_stat.st_dev, path_stat.st_ino)


def _validate_steer_sender_project(
    dispatch_id: str,
    sender: dict[str, object],
    *,
    cross_project: bool,
) -> tuple[object, ...]:
    """Refuse a foreign-project steer before writing carrier or worker bytes."""
    record, lookup_error = _dispatch_record(dispatch_id)
    if lookup_error is not None:
        raise MessageError(
            f"cannot validate steer sender for dispatch {dispatch_id}: {lookup_error}"
        )
    target_root = _canonical_steer_project_root(
        record.get("project_root") if isinstance(record, dict) else None
    )
    sender_root = _canonical_steer_project_root(sender.get("project_root"))
    target_identity = (
        _steer_project_identity(target_root) if target_root is not None else None
    )
    sender_identity = (
        _steer_project_identity(sender_root) if sender_root is not None else None
    )
    if target_identity is None or sender_identity is None:
        if cross_project:
            return sender_identity or ("unknown",)
        raise MessageError(
            "steer refused: project_root identity is unknown for the sender or "
            f"target dispatch {dispatch_id}; pass --cross-project to override"
        )
    if target_identity == sender_identity:
        return sender_identity
    if cross_project:
        return sender_identity
    raise MessageError(
        "steer refused: sender project_root "
        f"{sender_root} differs from target dispatch {dispatch_id} project_root "
        f"{target_root}; pass --cross-project to override"
    )


def _steer_sender_payload(sender: dict[str, object], cross_project: bool) -> dict[str, object]:
    payload = dict(sender)
    payload["cross_project"] = bool(cross_project)
    return payload


def post_result_is_error(result: dict) -> bool:
    delivery = result["delivery"]
    worker_error = bool(
        delivery["requested"]
        and not delivery["delivered"]
        and delivery["status"] not in NON_ERROR_UNDELIVERED_STATUSES
    )
    controller_delivery = result.get("controller_delivery")
    controller_error = bool(
        isinstance(controller_delivery, dict)
        and controller_delivery.get("requested")
        and not controller_delivery.get("delivered")
    )
    return worker_error or controller_error


def _active_worker_waits_for_dispatch(
    dispatch_id: str,
    entries: list[dict],
) -> list[dict]:
    import goalflight_steer_mailbox

    record, _record_error = _dispatch_record(dispatch_id)
    current_attempt_id = str((record or {}).get("attempt_id") or "")
    if not current_attempt_id:
        return []
    worker_pid = (record or {}).get("worker_pid")
    worker_pgid = (record or {}).get("worker_pgid")
    if isinstance(worker_pid, bool) or not isinstance(worker_pid, int) or worker_pid <= 0:
        worker_pid = None
    if isinstance(worker_pgid, bool) or not isinstance(worker_pgid, int) or worker_pgid <= 0:
        worker_pgid = None
    return [
        wait
        for wait in goalflight_steer_mailbox.active_worker_waits(
            entries,
            dispatch_id=dispatch_id,
            worker_pid=worker_pid,
            worker_pgid=worker_pgid,
        )
        if wait.get("attempt_id") == current_attempt_id
    ]


def _multiple_worker_wait_refusal(
    dispatch_id: str,
    waits: list[dict],
) -> str:
    import goalflight_steer_mailbox

    commands = [
        goalflight_steer_mailbox.worker_wait_reply_command(
            dispatch_id,
            str(wait.get("wait_id") or ""),
            str(wait.get("question_kind") or ""),
        )
        for wait in waits
    ]
    return (
        "plain steer refused: several worker waits are open; answer one with:\n"
        + "\n".join(f"use: {command}" for command in commands)
    )


def _plain_steer_wait_refusal(
    dispatch_id: str,
    text: str,
    *,
    entries: list[dict] | None = None,
) -> str | None:
    """Refuse uncorrelated plain steers while a worker wait needs an answer."""
    if re.search(
        r"\b(?:HALT|STOP|WITHDRAW|CANCEL|ABORT|TERMINATE|QUIT)\b",
        str(text or ""),
        flags=re.IGNORECASE,
    ):
        return None
    if str(os.environ.get("GOALFLIGHT_PROCESS_ROLE") or "").strip().lower() in {
        "system",
        "watcher",
    }:
        return None

    import goalflight_steer_mailbox

    if entries is None:
        entries = goalflight_steer_mailbox.read_steer_entries(
            goalflight_steer_mailbox.steer_file(dispatch_id)
        )
    active_waits = [
        wait
        for wait in _active_worker_waits_for_dispatch(dispatch_id, entries)
        if wait.get("phase") == "awaiting_reply"
    ]
    if len(active_waits) > 1:
        return _multiple_worker_wait_refusal(dispatch_id, active_waits)
    if not active_waits:
        return None
    active_wait = active_waits[0]
    wait_id = str(active_wait.get("wait_id") or "")
    if not wait_id:
        return None
    question_kind = str(active_wait.get("question_kind") or "")
    reply_command = goalflight_steer_mailbox.worker_wait_reply_command(
        dispatch_id,
        wait_id,
        question_kind,
    )
    return (
        f"active {question_kind} wait {wait_id!r} requires a correlated answer; "
        f"use: {reply_command}"
    )


def post_controller_steer(
    dispatch_id: str,
    text: str,
    *,
    reply_to: str | None = None,
    decision: str | None = None,
    cross_project: bool = False,
) -> dict:
    """Record a legacy steer command, then materialize its worker-visible view."""
    if reply_to is not None:
        import goalflight_steer_mailbox

        reply_to = goalflight_steer_mailbox.normalize_worker_wait_id(reply_to)
        if decision is None:
            try:
                entries = goalflight_steer_mailbox.read_steer_entries_read_only(
                    goalflight_steer_mailbox.steer_file(dispatch_id)
                )
            except OSError:
                # An unreadable kind is not evidence that this is a confirmation.
                # Let the existing delivery path decide whether it can accept the
                # reply, rather than refusing a USER-NEED answer by guessing.
                entries = None
            if entries is not None and (
                goalflight_steer_mailbox._worker_wait_question_kind(
                    entries,
                    dispatch_id=dispatch_id,
                    wait_id=reply_to,
                )
                == "USER-CONFIRM"
            ):
                raise MessageError(
                    "USER-CONFIRM reply requires --decision yes or --decision no"
                )

    sender = _steer_sender_identity()
    project_identity = _validate_steer_sender_project(
        dispatch_id,
        sender,
        cross_project=cross_project,
    )
    plain_steer_entries = None
    if reply_to is None and str(
        os.environ.get("GOALFLIGHT_PROCESS_ROLE") or ""
    ).strip().lower() not in {"system", "watcher"}:
        import goalflight_steer_mailbox

        plain_steer_entries = goalflight_steer_mailbox.read_steer_entries(
            goalflight_steer_mailbox.steer_file(dispatch_id)
        )
    if reply_to is None:
        refusal = _plain_steer_wait_refusal(
            dispatch_id,
            text,
            entries=plain_steer_entries,
        )
        if refusal is not None:
            raise MessageError(refusal)
    source = {
        "node": "local",
        "adapter": "goalflight-dispatch",
        "transport": "steer",
        **sender,
        "cross_project": bool(cross_project),
        "project_identity": list(project_identity),
    }
    sender_session_id = _controller_sender_session_id(dispatch_id)
    if sender_session_id is not None:
        source["controller_session_id"] = sender_session_id
    payload = {
        "text": text,
        "sender": _steer_sender_payload(sender, cross_project),
    }
    if reply_to is not None:
        payload["reply_to"] = reply_to
    if decision is not None:
        payload["decision"] = decision
    return post_message(
        dispatch_id=dispatch_id,
        msg_type="controller-notice",
        payload=payload,
        messages_dir=default_messages_dir(),
        source=source,
        author_capability=_presented_ambient_controller_capability(),
        deliver_to_worker=True,
        retain_terminal_worker_view=True,
        # A steer is controller-to-worker mail. Its carrier record and worker
        # view are authoritative; journal target resolution would only add a
        # git-dependent side path before the record is durable.
        project_journal_delivery=False,
    )


def post_worker_wait_question(
    *,
    dispatch_id: str,
    wait_id: str,
    question_kind: str,
    question_text: str,
    reply_command: str,
    event_id: str | None = None,
) -> dict:
    """Publish a worker wait question on the dispatch's controller stream."""
    msg_type = {
        "USER-NEED": "user_need",
        "USER-CONFIRM": "user_confirm",
    }.get(question_kind, "controller-question")
    payload = {
        "text": question_text,
        "question": question_text,
        "question_kind": question_kind,
        "question_id": wait_id,
        "wait_id": wait_id,
        "reply_command": reply_command,
        "awaiting_reply": True,
    }
    return post_message(
        dispatch_id=dispatch_id,
        msg_type=msg_type,
        payload=payload,
        messages_dir=default_messages_dir(),
        source={
            "node": "local",
            "adapter": "goalflight-dispatch",
            "transport": "steer-wait",
        },
        event_id=event_id,
        deliver_to_worker=False,
    )


def post_worker_wait_blocked(
    *,
    dispatch_id: str,
    wait_id: str,
    rejected_wait_id: str,
    reason: str,
    reply_command: str,
) -> dict:
    """Notify the controller when a new wait cannot replace an open wait."""
    text = (
        f"Worker wait renewal refused for wait-id={rejected_wait_id}: "
        f"prior wait-id={wait_id} is unsettled. Settle it with: {reply_command}. "
        f"Reason: {reason}"
    )
    return post_message(
        dispatch_id=dispatch_id,
        msg_type="blocked",
        payload={
            "text": text,
            "wait_id": wait_id,
            "prior_wait_id": wait_id,
            "rejected_wait_id": rejected_wait_id,
            "reason": reason,
            "reply_command": reply_command,
        },
        messages_dir=default_messages_dir(),
        source={
            "node": "local",
            "adapter": "goalflight-dispatch",
            "transport": "steer-wait",
        },
        event_id=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"goalflight:steer-wait-blocked:{dispatch_id}:{wait_id}:{rejected_wait_id}",
            )
        ),
        deliver_to_worker=False,
    )


MCP_TOOL_POST_MESSAGE = "goalflight_post_message"


def goalflight_post_message_tool(
    arguments: dict,
    *,
    messages_dir: Path,
    fleet_dir: Path | None = None,
    refresh_aggregate: bool = False,
) -> dict:
    """MCP tool handler — must write identical bytes as file append."""
    if not isinstance(arguments, dict):
        raise MessageError("arguments must be an object")
    dispatch_id = arguments.get("dispatch_id")
    msg_type = arguments.get("type")
    payload = arguments.get("payload")
    if not dispatch_id or not msg_type:
        raise MessageError("dispatch_id and type are required")
    if payload is None:
        payload = {}
    source = arguments.get("source")
    if source is not None and not isinstance(source, dict):
        raise MessageError("source must be an object when provided")
    # The MCP server posts on the controller's behalf; attribute controller-
    # transport mail the same way the CLI does, so the bytes match a file
    # append from an identically-identified shell. post_message's base source
    # defaults the transport to "controller", so an unspecified transport is
    # controller mail too.
    stamped_source = dict(source) if source else {}
    if "transport" not in stamped_source:
        stamped_source["transport"] = "controller"
    _stamp_controller_source_label(stamped_source)
    return post_message(
        dispatch_id=str(dispatch_id),
        msg_type=str(msg_type),
        payload=payload,
        messages_dir=messages_dir,
        source=stamped_source,
        seq=arguments.get("seq"),
        priority=arguments.get("priority"),
        addressee=arguments.get("addressee"),
        fleet_dir=fleet_dir,
        update_aggregate=refresh_aggregate,
        deliver_to_worker=(
            arguments.get("addressee") is None
            and _controller_delivery_requested(str(dispatch_id), str(msg_type))
        ),
    )


def marker_type(marker_kind: str) -> str:
    return MARKER_TO_TYPE.get(marker_kind, "monitor")


def marker_payload(marker_kind: str, text: str) -> dict:
    if marker_kind == "COMPLETE":
        return {"complete": True, "text": text}
    if marker_kind in MARKER_TO_TYPE:
        return {"text": text}
    return {"unknown_marker": marker_kind, "text": text}


def markers_to_envelopes(
    markers: dict[str, list[str]],
    *,
    dispatch_id: str,
    seq_start: int = 1,
    source: dict | None = None,
    ts: str | None = None,
) -> list[dict]:
    """Convert extract_markers() output into goalflight.message.v1 envelopes."""
    base_source = {
        "node": "local",
        "adapter": "unknown",
        "transport": "tail_file",
    }
    if source:
        base_source.update(source)
    envelopes: list[dict] = []
    seq = seq_start
    stamp = ts or utc_now()
    for kind, values in markers.items():
        msg_type = marker_type(kind)
        for value in values:
            envelopes.append(
                {
                    "schema": "goalflight.message.v1",
                    "schema_version": 1,
                    "id": str(uuid.uuid4()),
                    "dispatch_id": dispatch_id,
                    "seq": seq,
                    "ts": stamp,
                    "source": dict(base_source),
                    "type": msg_type,
                    "priority": PRIORITY_BY_TYPE.get(msg_type, "normal"),
                    "payload": marker_payload(kind, value),
                }
            )
            seq += 1
    return envelopes


def markers_text_to_envelopes(text: str, *, dispatch_id: str, **kwargs) -> list[dict]:
    from acp_runner import extract_markers

    return markers_to_envelopes(extract_markers(text), dispatch_id=dispatch_id, **kwargs)


def _dispatch_complete(envelopes: list[dict]) -> bool:
    for env in envelopes:
        if env.get("type") == "result" and env.get("payload", {}).get("complete"):
            return True
    return False


def _event_causally_at_or_after(candidate: dict, event: dict) -> bool:
    """Compare only same-stream sequence or controller-stamped ingestion order."""
    shared_streams = set(inbox_cursor_keys(candidate)) & set(inbox_cursor_keys(event))
    if shared_streams:
        return int(candidate.get("seq", 0)) >= int(event.get("seq", 0))
    candidate_order = candidate.get(_INGESTION_ORDER_FIELD)
    event_order = event.get(_INGESTION_ORDER_FIELD)
    if isinstance(candidate_order, int) and isinstance(event_order, int):
        return candidate_order >= event_order
    return False


def _closed_by_completion(envelope: dict, envelopes: list[dict]) -> bool:
    return any(
        candidate.get("type") == "result"
        and candidate.get("payload", {}).get("complete")
        and _event_causally_at_or_after(candidate, envelope)
        for candidate in envelopes
    )


def _open_user_needs(
    envelopes: list[dict],
) -> list[dict]:
    open_items: list[dict] = []
    for env in envelopes:
        cursor_keys = resolved_envelope_cursor_keys(env)
        if (
            env.get("type") in {"user_need", "user_confirm", "blocked"}
            and not _closed_by_completion(env, envelopes)
        ):
            payload = env.get("payload", {}) or {}
            open_items.append(
                {
                    "dispatch_id": env["dispatch_id"],
                    "seq": env["seq"],
                    "type": env["type"],
                    "nudge_kind": payload.get("nudge_kind"),
                    "ts": env["ts"],
                    "text": payload.get("text", ""),
                    "payload": payload,
                    _INGESTION_ORDER_FIELD: env.get(_INGESTION_ORDER_FIELD),
                    **_cursor_metadata(cursor_keys),
                }
            )
    return open_items


def _open_controller_channel(
    envelopes: list[dict],
    *,
    controller_label: str | None = None,
) -> list[dict]:
    """Controller-addressed messages present in the carrier projection.

    Deliberately NOT gated on _dispatch_complete the way _open_user_needs is: a
    worker's need dies with its dispatch, but a message a peer controller wrote
    is still worth reading after the dispatch that carried it has finished.
    """
    open_items: list[dict] = []
    for env in envelopes:
        cursor_keys = inbox_cursor_keys(env)
        addressee_label = controller_addressee_label(env)
        if addressee_label and controller_label == addressee_label:
            cursor_keys = resolved_envelope_cursor_keys(env)
        if canonical_event_type(str(env.get("type") or "")) in CONTROLLER_CHANNEL_TYPES:
            payload = env.get("payload", {}) or {}
            open_items.append(
                {
                    "dispatch_id": env["dispatch_id"],
                    "seq": env["seq"],
                    "type": env["type"],
                    "nudge_kind": payload.get("nudge_kind"),
                    "ts": env["ts"],
                    "text": payload.get("text", ""),
                    "payload": payload,
                    "addressee": env.get("addressee"),
                    _INGESTION_ORDER_FIELD: env.get(_INGESTION_ORDER_FIELD),
                    **_cursor_metadata(cursor_keys),
                }
            )
    return open_items


def _open_controller_advisories(
    envelopes: list[dict],
) -> list[dict]:
    open_items: list[dict] = []
    for env in envelopes:
        cursor_keys = resolved_envelope_cursor_keys(env)
        if (
            env.get("dispatch_id") == "controller-quota-advisory"
            and env.get("type") == "advisory"
            and not _closed_by_completion(env, envelopes)
        ):
            open_items.append(
                {
                    "dispatch_id": env["dispatch_id"],
                    "seq": env["seq"],
                    "type": env["type"],
                    "ts": env["ts"],
                    "text": env.get("payload", {}).get("text", ""),
                    _INGESTION_ORDER_FIELD: env.get(_INGESTION_ORDER_FIELD),
                    **_cursor_metadata(cursor_keys),
                }
            )
    return open_items


def _last_steering(envelopes_by_dispatch: dict[str, list[dict]]) -> dict | None:
    steering = [
        env
        for envelopes in envelopes_by_dispatch.values()
        for env in envelopes
        if canonical_event_type(str(env.get("type") or "")) == "steering"
    ]
    if not steering:
        return None

    latest = max(steering, key=_event_causal_sort_key)
    return {
        "dispatch_id": latest["dispatch_id"],
        "seq": latest["seq"],
        "ts": latest["ts"],
        "payload": latest.get("payload", {}),
    }


def _inbox_path_for_entry(entry, dispatch_ids: set[str] | None) -> Path | None:
    name = entry.name
    if (
        not name.endswith(".jsonl")
        or name.endswith(".quarantine.jsonl")
        or not STREAM_TOKEN_RE.fullmatch(name[:-6])
        or (dispatch_ids is not None and name[:-6] not in dispatch_ids)
    ):
        return None
    try:
        if not entry.is_file(follow_symlinks=False):
            return None
    except OSError:
        return None
    return Path(entry.path).resolve(strict=False)


def _iter_inbox_path_entries(
    messages_dir: Path,
    fleet_dir: Path | None = None,
    *,
    dispatch_ids: set[str] | None = None,
) -> Iterator[Path | None]:
    directories = [messages_dir]
    if fleet_dir is not None:
        directories.append(fleet_dir / "register" / "dispatches")
    for directory in directories:
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    yield _inbox_path_for_entry(entry, dispatch_ids)
        except OSError:
            continue



def collect_inbox_paths(
    messages_dir: Path,
    fleet_dir: Path | None = None,
    *,
    dispatch_ids: set[str] | None = None,
) -> list[Path]:
    paths: dict[str, list[Path]] = {}
    for path in _iter_inbox_path_entries(
        messages_dir,
        fleet_dir,
        dispatch_ids=dispatch_ids,
    ):
        if path is not None:
            paths.setdefault(path.stem, []).append(path)
    return [path for dispatch_id in sorted(paths) for path in paths[dispatch_id]]


def inbox_stream_key(path: Path, *, messages_dir: Path) -> str:
    """Stable cursor identity for one independently sequenced inbox stream."""
    canonical = Path(path).resolve(strict=False)
    source = "local" if canonical.parent == Path(messages_dir).resolve(strict=False) else "fleet"
    return json.dumps([source, canonical.stem], ensure_ascii=False, separators=(",", ":"))


def logical_envelopes_for_paths(
    paths: list[Path],
    *,
    messages_dir: Path | None = None,
    tolerate_errors: bool = True,
    envelope_filter: Callable[[dict], bool] | None = None,
    carrier_errors: list[dict[str, object]] | None = None,
) -> list[dict]:
    """Read logical events once while retaining every physical cursor domain."""
    logical: list[dict] = []
    by_identity: dict[str, dict] = {}
    for path in paths:
        inbox_key = (
            inbox_stream_key(path, messages_dir=messages_dir)
            if messages_dir is not None
            else path.stem
        )
        if tolerate_errors:
            try:
                envelopes = read_envelopes_tolerant(
                    path,
                    carrier_errors=carrier_errors,
                )
            except (MessageError, OSError, RuntimeError, TypeError, ValueError) as exc:
                error = {
                    "path": str(path),
                    "carrier_path": str(path),
                    "error": str(exc),
                    "reason": str(exc),
                }
                if carrier_errors is not None:
                    if not any(
                        item.get("carrier_path") == error["carrier_path"]
                        and item.get("error") == error["error"]
                        for item in carrier_errors
                    ):
                        carrier_errors.append(error)
                else:
                    _emit_carrier_error(error)
                continue
        else:
            envelopes = read_envelopes(path)
        for envelope in envelopes:
            if envelope_filter is not None and not envelope_filter(envelope):
                continue
            identity = _canonical_envelope_identity(envelope)
            existing = by_identity.get(identity)
            if existing is not None:
                keys = inbox_cursor_keys(existing)
                if inbox_key not in keys:
                    keys.append(inbox_key)
                    existing.update(_cursor_metadata(keys))
                source_paths = existing.setdefault(_INBOX_SOURCE_PATHS_FIELD, [])
                if str(path) not in source_paths:
                    source_paths.append(str(path))
                continue
            annotated = {
                **envelope,
                **_cursor_metadata([inbox_key]),
                _INBOX_SOURCE_PATHS_FIELD: [str(path)],
            }
            by_identity[identity] = annotated
            logical.append(annotated)
    logical.sort(key=_event_causal_sort_key)
    return logical


def format_pending_counts(counts: dict[str, int]) -> str:
    if not counts:
        return "pending counts: none"
    return "pending counts: " + " ".join(
        f"{sanitize_display(key)}={value}" for key, value in sorted(counts.items())
    )


def _parse_since_timestamp(value: str) -> dt.datetime:
    """RFC3339 / ISO-8601 lower bound for relay --since."""
    try:
        parsed = dt.datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(
            f"invalid --since timestamp {value!r}; use RFC3339"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def _envelope_at_or_after(envelope: dict, since: dt.datetime) -> bool:
    """Keep unparseable timestamps: withholding them would hide mail."""
    ts = envelope.get("ts") if isinstance(envelope, dict) else None
    if not isinstance(ts, str) or not ts:
        return True
    try:
        posted = dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return True
    if posted.tzinfo is None:
        posted = posted.replace(tzinfo=dt.timezone.utc)
    return posted.astimezone(dt.timezone.utc) >= since


def format_stream_summaries(items: list[tuple[dict, dict]]) -> str:
    """One headline and count per stream; no bodies."""
    streams: dict[str, dict[str, object]] = {}
    order: list[str] = []
    for row, envelope in items:
        stream_id = str(
            (envelope.get("dispatch_id") if isinstance(envelope, dict) else None)
            or row.get("stream_id")
            or "unknown"
        )
        bucket = streams.get(stream_id)
        if bucket is None:
            bucket = {"count": 0, "headline": envelope_headline(envelope)}
            streams[stream_id] = bucket
            order.append(stream_id)
        bucket["count"] = int(bucket["count"]) + 1
    if not order:
        return "summary: none"
    lines = [
        f"{sanitize_display(stream_id)} {streams[stream_id]['count']} "
        f"{streams[stream_id]['headline']}"
        for stream_id in order
    ]
    return "\n".join(lines)


def build_aggregate(
    *,
    messages_dir: Path,
    fleet_dir: Path | None = None,
    dispatch_ids: set[str] | None = None,
    envelope_filter: Callable[[dict], bool] | None = None,
    controller_label: str | None = None,
    include_cursor_keys: bool = False,
) -> dict:
    envelopes_by_dispatch: dict[str, list[dict]] = {}
    paths = collect_inbox_paths(messages_dir, fleet_dir, dispatch_ids=dispatch_ids)
    carrier_errors: list[dict[str, object]] = []
    for envelope in logical_envelopes_for_paths(
        paths,
        messages_dir=messages_dir,
        tolerate_errors=True,
        envelope_filter=envelope_filter,
        carrier_errors=carrier_errors,
    ):
        dispatch_id = str(envelope.get("dispatch_id") or "")
        envelopes_by_dispatch.setdefault(dispatch_id, []).append(envelope)

    open_user_needs: list[dict] = []
    open_advisories: list[dict] = []
    open_controller_channel: list[dict] = []
    active_dispatches: list[str] = []
    for dispatch_id, envelopes in sorted(envelopes_by_dispatch.items()):
        if not envelopes:
            continue
        if not _dispatch_complete(envelopes):
            active_dispatches.append(dispatch_id)
        open_user_needs.extend(_open_user_needs(envelopes))
        open_advisories.extend(_open_controller_advisories(envelopes))
        open_controller_channel.extend(
            _open_controller_channel(
                envelopes,
                controller_label=controller_label,
            )
        )

    if not include_cursor_keys:
        for items in (open_user_needs, open_advisories, open_controller_channel):
            for item in items:
                item.pop(_INBOX_CURSOR_KEY_FIELD, None)
                item.pop(_INBOX_CURSOR_KEYS_FIELD, None)
                item.pop(_INGESTION_ORDER_FIELD, None)

    aggregate = {
        "schema": AGGREGATE_SCHEMA,
        "schema_version": 1,
        "min_reader_version": 1,
        "updated_at": utc_now(),
        "open_user_needs": open_user_needs,
        "open_advisories": open_advisories,
        "open_controller_channel": open_controller_channel,
        "active_dispatches": active_dispatches,
        "last_steering": _last_steering(envelopes_by_dispatch),
    }
    if carrier_errors:
        aggregate["carrier_errors"] = carrier_errors
    return aggregate


def refresh_aggregate(
    fleet_dir: Path,
    *,
    messages_dir: Path | None = None,
) -> dict:
    messages_dir = messages_dir or default_messages_dir()
    aggregate = build_aggregate(messages_dir=messages_dir, fleet_dir=fleet_dir)
    out_path = fleet_dir / "register" / "aggregate.json"
    out_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = out_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(aggregate, indent=2) + "\n")
    tmp.replace(out_path)
    return aggregate


def read_text_file_argument(path: Path | str | None) -> str:
    """Read a ``--text-file`` body. ``-`` and ``/dev/stdin`` are stdin.

    Shared by ``from-text`` and ``post``. Mail bodies with quotes, backticks,
    or ``$()`` belong here, not in argv, so the shell cannot substitute them.
    """
    if path is None:
        return sys.stdin.read()
    raw = os.fspath(path)
    if raw in _STDIN_TEXT_FILE_NAMES:
        return sys.stdin.read()
    try:
        return Path(raw).read_text()
    except OSError as exc:
        raise MessageError(f"--text-file {raw!r} is unreadable: {exc}") from exc


def _post_text_file_syntax(*, dispatch_id: str = "") -> str:
    stream = str(dispatch_id or "").strip() or "ID"
    return (
        "python3 scripts/goalflight_messages.py post "
        f"--dispatch-id {stream} --type controller-notice "
        "--to-controller LABEL --subject '...' "
        "--text-file /dev/stdin <<'EOF'\n"
        "body with `backticks` and apostrophes\n"
        "EOF"
    )


def _reject_unsendable_post_type(msg_type: str, *, dispatch_id: str = "") -> None:
    """Refuse junk-drawer / unknown CLI types with the sendable syntax."""
    raw = str(msg_type or "")
    if raw in POST_CLI_TYPES or raw in POST_CLI_HIDDEN_TYPES:
        return
    raise MessageError(
        f"type {raw!r} is not a sendable post type; "
        "use --type controller-notice and pass --to-controller LABEL. "
        f"Correct syntax: {_post_text_file_syntax(dispatch_id=dispatch_id)}"
    )


def _post_payload_from_args(args: argparse.Namespace) -> dict:
    """Build the post payload from ``--payload``, ``--text``, or ``--text-file``."""
    text_file = getattr(args, "text_file", None)
    payload_arg = getattr(args, "payload", None)
    text_arg = getattr(args, "text", None)
    if text_file is not None and payload_arg:
        raise MessageError(
            "--payload and --text-file are mutually exclusive; "
            "bodies with quotes, backticks, or $() go in --text-file, not argv. "
            f"Correct syntax: {_post_text_file_syntax(dispatch_id=getattr(args, 'dispatch_id', ''))}"
        )
    if text_file is not None and text_arg is not None:
        raise MessageError(
            "--text and --text-file are mutually exclusive; "
            "bodies with quotes, backticks, or $() go in --text-file, not argv. "
            f"Correct syntax: {_post_text_file_syntax(dispatch_id=getattr(args, 'dispatch_id', ''))}"
        )
    if text_file is not None:
        return {"text": read_text_file_argument(text_file)}
    if payload_arg:
        return json.loads(payload_arg)
    return {"text": text_arg or ""}


def cmd_from_text(args: argparse.Namespace) -> int:
    text = read_text_file_argument(args.text_file)
    envelopes = markers_text_to_envelopes(
        text,
        dispatch_id=args.dispatch_id,
        source={
            "node": args.node,
            "adapter": args.adapter,
            "transport": args.transport,
        },
    )
    if args.json:
        print(json.dumps(envelopes, indent=2))
    else:
        for env in envelopes:
            print(json.dumps(env))
    return 0


def cmd_post(args: argparse.Namespace) -> int:
    to_controller = getattr(args, "to_controller", None)
    if _is_advisory_junk_drawer_type(args.type) or (
        not to_controller
        and _is_controller_directed_post_type(args.type)
        and not _worker_own_inbox_post(args.dispatch_id)
    ):
        raise _unaddressed_controller_mail_error(args.type, dispatch_id=args.dispatch_id)
    try:
        _reject_unsendable_post_type(args.type, dispatch_id=args.dispatch_id)
        payload = _post_payload_from_args(args)
    except (ValueError, RecursionError) as exc:
        detail = f"payload is invalid JSON: {exc}"
        if not to_controller:
            raise MessageError(detail) from exc
        # Usage error, not an addressing outcome. Exit 2 is the CLI refusal
        # code used for MessageError elsewhere. Still emit controller_delivery
        # so a --json consumer is not left with an empty stdout. Distinct from
        # controller_addressee_unresolved (exit 1, a real miss) and
        # controller_registry_unknown (exit 2, could not determine).
        result = _to_controller_refusal_result(
            label=str(to_controller),
            status="controller_post_usage",
            detail=detail,
        )
        _print_post_result(result, args)
        emit_not_recorded(detail, f"python3 scripts/goalflight_messages.py read --dispatch-id {args.dispatch_id} --json")
        return 2
    if getattr(args, "subject", None) and isinstance(payload, dict):
        payload.setdefault("subject", args.subject)
    source = {
        "node": args.node,
        "adapter": args.adapter,
        "transport": args.transport,
    }
    # A controller posting into its own journal still gets a read receipt, but
    # must not pay for a doorbell wake. The descriptive label remains source
    # metadata; proof is stamped separately from the capability this process
    # actually carried. Workers cannot inherit authorship from a leftover label.
    # Stamp even when GOALFLIGHT_DISPATCH_ID is set: that leftover is the
    # incident shape, and skipping the stamp omitted the field. A worker id
    # cannot establish a controller name, so the stamp writes UNKNOWN.
    # post_message stamps again (idempotent) for library callers.
    addressing: dict[str, object] | None = None
    addressed_root: Path | str | None = None
    try:
        _stamp_controller_source_label(source)
        author_capability = None
        if not os.environ.get("GOALFLIGHT_DISPATCH_ID"):
            author_capability = _presented_ambient_controller_capability()
        addressee = None
        if to_controller:
            explicit_root = getattr(args, "controller_project_root", None)
            addressed_root = explicit_root or _current_project_root()
            if addressed_root is None:
                # Unresolvable root: UNKNOWN (exit 2), not a miss. Argument-
                # shaped, but the outcome is "could not determine".
                detail = (
                    "post: --to-controller requires --controller-project-root "
                    "outside a git project; addressing is UNKNOWN"
                )
                result = _to_controller_refusal_result(
                    label=str(to_controller),
                    status="controller_registry_unknown",
                    detail=detail,
                )
                _print_post_result(result, args)
                emit_not_recorded(detail, f"python3 scripts/goalflight_messages.py read --dispatch-id {args.dispatch_id} --json")
                return 2
            # Exit 1 (plus controller_delivery.status) is the scripted signal
            # that a --to-controller send reached nobody. A JSON note on exit 0
            # is what failed: callers treated the record as a successful
            # delivery. Keep the carrier record; do not take the reached-nobody
            # path when the registry itself cannot be read (UNKNOWN, exit 2).
            addressing = lookup_to_controller_label(
                args.to_controller,
                project_root=Path(addressed_root),
                search_other_projects=explicit_root is None,
            )
            if addressing["state"] == "unknown":
                detail = _controller_registry_unknown_detail(addressing)
                result = _to_controller_refusal_result(
                    label=str(to_controller),
                    status="controller_registry_unknown",
                    detail=detail,
                    project_root=addressing.get("project_root"),
                )
                _print_post_result(result, args)
                emit_not_recorded(detail, f"python3 scripts/goalflight_messages.py read --dispatch-id {args.dispatch_id} --json")
                return 2
            addressee = controller_addressee(
                args.to_controller,
                project_root=Path(addressed_root),
            )
        result = post_message(
            dispatch_id=args.dispatch_id,
            msg_type=args.type,
            payload=payload,
            messages_dir=args.messages_dir,
            source=source,
            author_capability=author_capability,
            addressee=addressee,
            fleet_dir=args.fleet_dir,
            update_aggregate=args.refresh_aggregate,
            # CLI controller mail is journal-addressed. Worker views are the
            # library / MCP deliver_to_worker path, not an unaddressed post.
            deliver_to_worker=False,
        )
    except MessageError as exc:
        if not to_controller:
            raise
        # A determinate lookup (found/missing/elsewhere) already answered the
        # addressing question; a later refusal is usage, not a miss. Exit 2 is
        # still the CLI refusal code. If lookup never completed, this is
        # UNKNOWN — do not collapse it into controller_addressee_unresolved.
        determinate = addressing is not None and addressing.get("state") in {
            "found",
            "missing",
            "elsewhere",
        }
        if determinate:
            detail = f"post refused: {exc}"
            status = "controller_post_usage"
        else:
            detail = (
                f"controller addressing failed ({type(exc).__name__}: {exc}); "
                "addressing is UNKNOWN"
            )
            status = "controller_registry_unknown"
        project_root = None
        if addressing and addressing.get("project_root"):
            project_root = addressing.get("project_root")
        elif addressed_root is not None:
            project_root = addressed_root
        result = _to_controller_refusal_result(
            label=str(to_controller),
            status=status,
            detail=detail,
            project_root=project_root,
        )
        _print_post_result(result, args)
        emit_not_recorded(detail, f"python3 scripts/goalflight_messages.py read --dispatch-id {args.dispatch_id} --json")
        return 2
    if (
        addressing is not None
        and addressing.get("state") == "elsewhere"
        and isinstance(result.get("controller_delivery"), dict)
    ):
        _apply_other_project_controller_delivery(result["controller_delivery"], addressing)
    _print_post_result(result, args)
    delivery = result["delivery"]
    controller_delivery = result.get("controller_delivery")
    envelope = result.get("envelope")
    worker_projection_pending = (
        bool(str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip())
        and isinstance(controller_delivery, dict)
        and controller_delivery.get("status") == "controller_projection_failed"
        and isinstance(envelope, dict)
        and worker_journal_outbox_has_event(str(envelope.get("id") or ""))
    )
    # A worker post is pending only after its dispatch-scoped outbox accepted it.
    if post_result_is_error(result) and not worker_projection_pending:
        failed_delivery = (
            controller_delivery
            if isinstance(controller_delivery, dict)
            and controller_delivery.get("requested")
            and not controller_delivery.get("delivered")
            else delivery
        )
        emit_recorded_not_delivered(
            failed_delivery["detail"],
            f"python3 scripts/goalflight_messages.py read --dispatch-id {args.dispatch_id} --json",
        )
        return 1
    return 0


def _replay_controller_steer_views(dispatch_id: str, envelopes: list[dict]) -> None:
    for envelope in envelopes:
        if (
            envelope.get("type") != "controller-notice"
            or envelope.get("source", {}).get("transport") != "steer"
        ):
            continue
        _deliver_message_to_worker(
            dispatch_id,
            envelope,
            retain_terminal_worker_view=True,
        )


def cmd_read(args: argparse.Namespace) -> int:
    """Read a carrier for diagnostics and replay committed steer projections."""
    project_root_value = getattr(args, "project_root", None)
    project_root = (
        project_root_value
        if isinstance(project_root_value, (str, os.PathLike))
        else None
    )
    controller_label_value = getattr(args, "controller_label", None)
    controller_label = (
        controller_label_value if isinstance(controller_label_value, str) else None
    )
    if project_root or controller_label or _explicit_controller_label():
        selected_project_root = project_root or _current_project_root()
        if selected_project_root is None:
            print(
                "read: project root is unavailable; pass --project-root or run "
                "from the project checkout",
                file=sys.stderr,
            )
            return 2
        try:
            import goalflight_journal  # type: ignore
            import goalflight_task  # type: ignore

            root = goalflight_task.resolve_project_root(str(selected_project_root))
            authority = goalflight_journal.Journal.open_reader(root)
            try:
                label = _require_relay_controller_label(
                    authority, controller_label
                )
                if authority.active_lease(label) is None:
                    raise MessageError(_no_active_lease_reconnect(label, root))
            except MessageError as exc:
                declared_label = (
                    str(controller_label or "").strip()
                    or _explicit_controller_label()
                )
                if declared_label:
                    raise MessageError(_no_active_lease_reconnect(declared_label, root)) from exc
                raise
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
            MessageError,
            ValueError,
        ) as exc:
            print(f"read: {exc}", file=sys.stderr)
            return 2
    paths = collect_inbox_paths(
        args.messages_dir,
        args.fleet_dir,
        dispatch_ids={str(args.dispatch_id)},
    )
    carrier_errors: list[dict[str, object]] = []
    envelopes = logical_envelopes_for_paths(
        paths,
        messages_dir=args.messages_dir,
        tolerate_errors=True,
        carrier_errors=carrier_errors,
    )
    _replay_controller_steer_views(str(args.dispatch_id), envelopes)
    if args.last is not None and args.last >= 0:
        envelopes = envelopes[-args.last:] if args.last else []
    envelopes = [_without_inbox_metadata(envelope) for envelope in envelopes]
    print(json.dumps(envelopes, indent=2 if args.json else None))
    for error in carrier_errors:
        _emit_carrier_error(error)
    return 1 if carrier_errors else 0


def format_controller_relay(aggregate: dict) -> str | None:
    """One-line summary for orchestrator host when open user_needs exist."""
    needs = aggregate.get("open_user_needs") or []
    if not needs:
        return None
    parts: list[str] = []
    for item in needs:
        dispatch_id = sanitize_display(item.get("dispatch_id") or "?")
        kind = sanitize_display(item.get("type") or "user_need")
        text = sanitize_display(item.get("text") or "", limit=120)
        parts.append(f"[{dispatch_id}] {kind}: {text}")
    return "USER-NEED relay: " + " | ".join(parts)


def format_bounded_relay(
    items: list[dict],
    *,
    item_limit: int = DEFAULT_RELAY_ITEM_LIMIT,
    byte_limit: int = DEFAULT_RELAY_BYTE_LIMIT,
) -> str | None:
    """Newest-first causal relay with a hard UTF-8 output budget."""
    if not items:
        return None
    ordered = list(reversed(items))
    selected: list[str] = []
    total = len(ordered)
    for item in ordered:
        if len(selected) >= item_limit:
            break
        line = (
            f"[{sanitize_display(item.get('dispatch_id') or '', limit=64)}] "
            f"{sanitize_display(item.get('type') or 'user_need', limit=32)}: "
            f"{sanitize_display(item.get('text') or '', limit=200)}"
        )
        candidate = [*selected, line]
        omitted = total - len(candidate)
        if omitted:
            candidate.append(f"(+{omitted} more open item(s) elided)")
        rendered = "\n".join(candidate) + "\n"
        if len(rendered.encode("utf-8")) > byte_limit:
            break
        selected.append(line)
    omitted = total - len(selected)
    if omitted:
        selected.append(f"(+{omitted} more open item(s) elided)")
    return "\n".join(selected)


def _task_store_dispatch_id(
    project_root: Path,
    *,
    canonical_project_root: Path | None = None,
) -> str | None:
    try:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        import goalflight_task  # type: ignore

        # Resolve the CANONICAL project root (git common-dir parent) exactly
        # like the nudge WRITER does — a raw worktree path hashes to a
        # different slug and the reader would silently watch the wrong inbox
        # (live consumption-gap regression caught 2026-07-02). Anchored git
        # discovery covers ANY linked worktree, not just managed ones.
        root = (
            Path(canonical_project_root)
            if canonical_project_root is not None
            else _canonical_project_root(project_root)
        )
        return goalflight_task._next_nudge_dispatch_id(root)
    except _EXPECTED_OPTIONAL_ERRORS:
        return None


def _canonical_project_root(project_root: Path) -> Path:
    """Use the one worktree-collapsing project canonicalizer."""
    import goalflight_task  # type: ignore

    return goalflight_task.resolve_project_root(str(project_root))


def _normalize_project_mail_alias(value: object) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "-", str(value or "")).strip("-")


def _project_mailbox_aliases(
    project_root: Path,
    *,
    canonical_project_root: Path | None = None,
) -> set[str]:
    """Address aliases: basename, safe leading segment, and explicit overrides."""
    root = canonical_project_root or _canonical_project_root(project_root)
    basename = _normalize_project_mail_alias(root.name) or "project"
    aliases = {basename}
    leading = basename.split("-", 1)[0]
    if leading != basename and len(leading) >= MIN_DERIVED_PROJECT_ALIAS_LEN:
        aliases.add(leading)
    for raw in os.environ.get(PROJECT_MAIL_ALIASES_ENV, "").split(","):
        alias = _normalize_project_mail_alias(raw)
        if alias:
            aliases.add(alias)
    return aliases


def _dispatch_id_addresses_project(dispatch_id: str, project_aliases: set[str]) -> bool:
    """Whether an inbox id carries one of this project's address aliases.

    Addressing rule: an alias must be the whole inbox id, its leading
    ``<alias>-`` token, or its trailing ``-<alias>`` token. Aliases comprise the
    canonical repository basename, a derived leading hyphen segment only when
    it is at least four characters, and optional comma-separated
    ``GOALFLIGHT_PROJECT_MAIL_ALIASES`` overrides. Edge matching supports both
    ``ex2-controller-note`` and ``controller-note-ex2`` without treating an
    arbitrary substring as an address. We use inbox ids rather than envelope
    bodies so scoped readers select paths before opening them; this preserves
    the no-cross-project-flood and corrupt-unrelated-inbox guarantees.
    """
    candidate = dispatch_id.casefold()
    aliases = {alias.casefold() for alias in project_aliases if alias}
    return any(
        candidate == alias
        or candidate.startswith(f"{alias}-")
        or candidate.endswith(f"-{alias}")
        for alias in aliases
    )


def _project_addressed_dispatch_ids(
    project_root: Path,
    *,
    messages_dir: Path,
    fleet_dir: Path | None,
    canonical_project_root: Path | None = None,
) -> set[str]:
    aliases = _project_mailbox_aliases(
        project_root,
        canonical_project_root=canonical_project_root,
    )
    return {
        path.stem
        for path in collect_inbox_paths(messages_dir, fleet_dir)
        if _dispatch_id_addresses_project(path.stem, aliases)
    }


def _owned_with_project_mail(
    owned_dispatch_ids: set[str] | None,
    task_store_project_root: Path | None,
    *,
    messages_dir: Path,
    fleet_dir: Path | None,
    canonical_project_root: Path | None = None,
) -> set[str] | None:
    if owned_dispatch_ids is None:
        return owned_dispatch_ids
    scoped = set(owned_dispatch_ids)
    if task_store_project_root is not None:
        dispatch_id = _task_store_dispatch_id(
            task_store_project_root,
            canonical_project_root=canonical_project_root,
        )
        if dispatch_id:
            scoped.add(dispatch_id)
        scoped.update(
            _project_addressed_dispatch_ids(
                task_store_project_root,
                messages_dir=messages_dir,
                fleet_dir=fleet_dir,
                canonical_project_root=canonical_project_root,
            )
        )
    return scoped


def _current_project_root() -> Path | None:
    """Resolve the current project through the shared canonicalizer."""
    try:
        import goalflight_task  # type: ignore

        cwd = str(Path.cwd())
    except _EXPECTED_OPTIONAL_ERRORS:
        return None
    # None: cwd is not a project. Do not substitute another store.
    return goalflight_task.resolve_project_root_for_read(cwd)


def _project_ledger_records(project_root: Path) -> list[dict]:
    try:
        import goalflight_ledger  # type: ignore

        root = str(project_root.resolve())
        return [
            record
            for record in goalflight_ledger.read_records()
            if record.get("project_root") == root
        ]
    except _EXPECTED_OPTIONAL_ERRORS:
        return []


def _verified_controller_identity(
    project_root: Path,
    records: list[dict],
    *,
    owned_dispatch_ids: set[str],
    controller_session_id: str | None = None,
) -> dict[str, object] | None:
    """Resolve the current incarnation, with the durable name as ownership."""
    try:
        import goalflight_session_status as sessions  # type: ignore

        declared_label = sessions.resolve_controller_label()
        declared_pid = sessions.resolve_controller_pid()
        if declared_label is not None or declared_pid is not None:
            if declared_label is None:
                return None
            live = sessions.live_session(
                project_root,
                label=declared_label,
                pid=declared_pid,
            )
            if (
                not isinstance(live, dict)
                or live.get("conflicting_beacons")
                or not live.get("id")
                or (controller_session_id and str(live.get("id")) != controller_session_id)
            ):
                return None
            return {
                "label": declared_label,
                "session_id": str(live["id"]),
                "pid": live.get("pid"),
            }
        label: str | None = None
        if controller_session_id:
            registry = next(
                (
                    record
                    for record in sessions._registered_controller_records(project_root)
                    if str(record.get("id") or "") == str(controller_session_id)
                ),
                None,
            )
            if registry is not None:
                label = str(registry.get("label") or "") or None
        if label is None:
            label = _controller_label_for_owned_dispatches(records, owned_dispatch_ids)
        if label is None:
            return None
        live = sessions.live_session(project_root, label=label)
        if (
            not isinstance(live, dict)
            or live.get("conflicting_beacons")
            or not live.get("id")
            or (
                controller_session_id
                and str(live.get("id") or "") != str(controller_session_id)
            )
        ):
            return None
        return {
            "label": label,
            "session_id": str(live["id"]),
            "pid": live.get("pid"),
        }
    except _EXPECTED_OPTIONAL_ERRORS:
        return None


def _controller_label_for_owned_dispatches(
    records: list[dict],
    owned_dispatch_ids: set[str],
) -> str | None:
    """Resolve one durable owner name even across incarnation succession."""
    if not owned_dispatch_ids:
        return None
    recorded_ids: set[str] = set()
    labels: set[str] = set()
    for record in records:
        dispatch_id = str(record.get("dispatch_id") or "")
        if dispatch_id not in owned_dispatch_ids:
            continue
        recorded_ids.add(dispatch_id)
        label = str(record.get("controller_label") or "").strip()
        if not label:
            return None
        labels.add(label)
    if recorded_ids != owned_dispatch_ids or len(labels) != 1:
        return None
    return next(iter(labels))


def _controller_scope_inputs(
    project_root: Path,
    *,
    records: list[dict],
    owned_dispatch_ids: set[str],
    controller_session_id: str | None,
    messages_dir: Path,
    fleet_dir: Path | None,
    canonical_project_root: Path | None = None,
) -> dict[str, object]:
    canonical_project_root = canonical_project_root or _canonical_project_root(project_root)
    known_dispatch_ids = {
        str(record["dispatch_id"])
        for record in records
        if record.get("dispatch_id")
    }
    legacy_addressed_dispatch_ids = _project_addressed_dispatch_ids(
        project_root,
        messages_dir=messages_dir,
        fleet_dir=fleet_dir,
        canonical_project_root=canonical_project_root,
    ) - known_dispatch_ids
    identity = _verified_controller_identity(
        project_root,
        records,
        owned_dispatch_ids=owned_dispatch_ids,
        controller_session_id=controller_session_id,
    )
    owned_label = _controller_label_for_owned_dispatches(records, owned_dispatch_ids)
    if identity is not None and owned_label is not None and identity.get("label") != owned_label:
        identity = None
    return {
        "legacy_addressed_dispatch_ids": legacy_addressed_dispatch_ids,
        "task_store_dispatch_id": _task_store_dispatch_id(
            project_root,
            canonical_project_root=canonical_project_root,
        ),
        "controller_label": str(identity.get("label")) if identity else None,
        "controller_session_id": str(identity.get("session_id")) if identity else controller_session_id,
        "controller_project_root": str(canonical_project_root),
    }


def controller_pending_events(
    *,
    project_root: Path | str,
    controller_label: str,
    dispatch_ids: set[str] | None = None,
    waking_only: bool = True,
    limit: int = 1000,
) -> list[dict[str, object]]:
    """Read journal-authoritative pending assignments without advancing a cursor."""
    try:
        import goalflight_journal  # type: ignore
        import goalflight_task  # type: ignore

        root = goalflight_task.resolve_project_root(str(project_root))
        authority = goalflight_journal.Journal.open_reader(root)
        return authority.pending_delivery_events(
            controller_label,
            waking_only=waking_only,
            stream_ids=dispatch_ids,
            limit=limit,
        )
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ):
        return []


def controller_cursor_peek(
    *,
    project_root: Path | str,
    controller_label: str,
    lease_nonce: str | None = None,
    limit: int,
    complete_addressed_streams: bool = False,
):
    import goalflight_journal  # type: ignore
    import goalflight_task  # type: ignore

    root = goalflight_task.resolve_project_root(str(project_root))
    return goalflight_journal.Journal.open_reader(root).cursor_peek(
        controller_label,
        nonce=lease_nonce,
        limit=limit,
        complete_addressed_streams=complete_addressed_streams,
    )


def _listener_envelope(
    authority,
    row: dict[str, object],
    *,
    repair_authority=None,
    controller_label: str | None = None,
    attention_by_id: dict[str, dict[str, object]] | None = None,
    carrier_errors: list[dict[str, object]] | None = None,
) -> dict | None:
    carrier_path = str(row.get("carrier_path") or "")
    # Synthetic journal carriers ("journal:goal-flight-resume:",
    # "journal:outbox-quarantine:", …) have no .jsonl file; their payload lives
    # in system_attention_items keyed by
    # event_uuid, inserted in the same transaction as the delivery event. Match on
    # the "journal:" prefix so a new synthetic stream cannot wedge the whole relay.
    if carrier_path.startswith("journal:"):
        item_id = str(row.get("event_uuid") or "")
        if attention_by_id is None:
            attention_by_id = {
                str(value.get("item_id") or ""): value
                for value in authority.attention_items()
            }
        item = attention_by_id.get(item_id)
        if item is None:
            raise MessageError("journal attention delivery points to a missing item")
        payload = json.loads(str(item["payload_json"]))
        return {
            "schema": "goalflight.message.v1",
            "schema_version": 1,
            "id": item_id,
            "dispatch_id": "attention",
            "seq": int(row["stream_seq"]),
            "ts": str(item["created_at"]),
            "source": {"node": "journal", "adapter": "lease-attention", "transport": "journal"},
            "type": "controller_attention",
            "priority": "critical",
            "payload": payload,
        }
    path = Path(carrier_path)
    result = read_envelopes_result(path)
    for raw_error in result.errors:
        error = dict(raw_error)
        error.setdefault("carrier_path", str(path))
        if carrier_errors is None:
            _emit_carrier_error(error)
        elif not any(
            item.get("carrier_path") == error["carrier_path"]
            and item.get("error") == error.get("error")
            for item in carrier_errors
        ):
            carrier_errors.append(error)
    origin_node = str(row.get("origin_node") or "")
    event_uuid = str(row.get("event_uuid") or "")
    stream_seq = int(row.get("stream_seq") or 0)
    identity_matches = [
        item
        for item in result.envelopes
        if item.get("id") == event_uuid
        and isinstance(item.get("source"), dict)
        and str(item["source"].get("node") or "") == origin_node
    ]
    envelope = None
    repair_error = None
    if len(identity_matches) == 1:
        candidate = identity_matches[0]
        candidate_matches_stream = (
            candidate.get("dispatch_id") == row.get("stream_id")
            and candidate.get("type") == row.get("event_type")
        )
        if candidate_matches_stream and int(candidate.get("seq") or 0) == stream_seq:
            envelope = candidate
        elif candidate_matches_stream:
            import goalflight_journal  # type: ignore

            repair = getattr(
                repair_authority or authority,
                "_repair_delivery_event_sequence_through_safe_prefix",
                None,
            )
            if callable(repair):
                try:
                    repaired = repair(
                        recipient_label=str(row.get("recipient_label") or ""),
                        origin_node=origin_node,
                        event_uuid=event_uuid,
                        stream_id=str(row.get("stream_id") or ""),
                        old_stream_seq=stream_seq,
                        stream_seq=int(candidate["seq"]),
                        carrier_path=path,
                        event_type=str(candidate.get("type") or ""),
                        wake_class=event_wake_class(
                            str(candidate.get("type") or ""), candidate.get("payload")
                        ),
                        created_at=str(candidate.get("ts") or ""),
                    )
                except (
                    goalflight_journal.JournalBusy,
                    goalflight_journal.JournalDisappeared,
                    goalflight_journal.JournalIOError,
                ) as exc:
                    repair_error = str(exc)
                else:
                    if repaired.committed and repaired.value is not None:
                        row["stream_seq"] = int(candidate["seq"])
                        row["_journal_sequence_repaired"] = True
                        envelope = candidate
    if envelope is not None:
        return envelope
    if envelope is None:
        details = "; ".join(
            str(error.get("error") or error.get("reason") or result.status.value)
            for error in result.errors
        )
        assignments = authority.read_all(
            """SELECT recipient_label, projected_at, withdrawn_at FROM delivery_events
               WHERE project_root = ? AND origin_node = ? AND event_uuid = ?
                 AND stream_id = ? AND stream_seq = ? AND carrier_path = ?""",
            (str(authority.project_root), origin_node, event_uuid,
             str(row.get("stream_id") or ""), stream_seq, carrier_path),
        )
        # A withdrawn projection was explicitly removed from this recipient's
        # pending delivery. Unwithdrawn missing assignments remain fail-closed.
        if assignments and all(
            item["projected_at"] is not None and item["withdrawn_at"] is not None
            for item in assignments
        ):
            return None
        if controller_label is not None:
            # A peer can adopt a wildcard after our cursor snapshot, then a
            # task-store replacement removes its old carrier. A still-live
            # foreign assignment is outside this listener's delivery scope.
            live_assignments = [item for item in assignments if item["withdrawn_at"] is None]
            if live_assignments and all(
                item["recipient_label"]
                and item["recipient_label"] not in {controller_label, "*"}
                for item in live_assignments
            ):
                return None
        # Carrier state is never a settlement decision. Only returning the
        # matching envelope lets the caller show and advance this delivery.
        diagnostic = "journal delivery assignment has no projected carrier row"
        if result.status is CarrierReadStatus.CARRIER_MISSING:
            details = (
                f"{diagnostic}; {details or 'carrier is missing'}; carrier row absent; "
                "delivery remains pending; projection/withdrawal evidence "
                f"incomplete; inspect delivery_events in {authority.path}"
            )
        elif result.status is CarrierReadStatus.OK:
            details = (
                f"{diagnostic}; valid carrier row does not match the journal delivery identity "
                f"(event/source/sequence); {details or 'no matching envelope'}"
            )
        else:
            details = f"{diagnostic}; {details or result.status.value}"
            if result.envelopes:
                details += (
                    "; valid carrier row does not match the journal delivery identity "
                    "(event/source/sequence)"
                )
        if repair_error:
            details += f"; sequence repair refused: {repair_error}"
        raise MessageError(
            "STUCK: carrier delivery is not reportable; "
            f"path={path}; reason={details}; delivery_id={event_uuid}; "
            f"event_uuid={event_uuid}"
        )
    return envelope


def _project_dispatch_ids(project_root: Path) -> set[str]:
    return {
        str(record["dispatch_id"])
        for record in _project_ledger_records(project_root)
        if record.get("dispatch_id")
    }


def _current_frontier_ids(project_root: Path) -> list[str] | None:
    try:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        import goalflight_task  # type: ignore

        return [str(row["id"]) for row in goalflight_task.TaskStore(Path(project_root)).next_frontier()]
    except _EXPECTED_OPTIONAL_ERRORS:
        return None


def _task_items_by_id(project_root: Path) -> dict[str, dict] | None:
    try:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        import goalflight_task  # type: ignore

        return {str(row.get("id") or ""): row for row in goalflight_task.list(project_root=Path(project_root))}
    except _EXPECTED_OPTIONAL_ERRORS:
        return None


def _done_reviewed(row: dict | None) -> bool:
    if not row:
        return True
    return row.get("done_reviewed") is True or (row.get("kind") == "decision" and row.get("done") is True)


def _record_task_ids(record: dict) -> list[str]:
    values = record.get("task_ids")
    raw = values if isinstance(values, list) else [values]
    task_ids: list[str] = []
    for value in raw:
        if not isinstance(value, str):
            continue
        for part in value.split(","):
            task_id = part.strip()
            if task_id and task_id not in task_ids:
                task_ids.append(task_id)
    return task_ids


def _record_time(record: dict) -> dt.datetime:
    for key in ("started_at", "updated_at", "ended_at"):
        value = record.get(key)
        if not isinstance(value, str) or not value:
            continue
        try:
            parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return parsed.astimezone(dt.timezone.utc)
    return dt.datetime.min.replace(tzinfo=dt.timezone.utc)


def _record_is_terminal(record: dict) -> bool:
    try:
        import goalflight_dispatch_states as dispatch_states  # type: ignore

        return any(
            dispatch_states.is_terminal_state(record.get(key))
            for key in ("state", "terminal_state")
        )
    except _EXPECTED_OPTIONAL_ERRORS:
        return False


def _stale_dispatch_ids(project_root: Path, open_dispatch_ids: set[str]) -> set[str]:
    """Terminal escalations stale by task lifecycle or task-less expiry."""
    records = _project_ledger_records(project_root)
    rows_by_id = _task_items_by_id(project_root) or {}
    now = dt.datetime.now(dt.timezone.utc)
    unknown_time = dt.datetime.min.replace(tzinfo=dt.timezone.utc)
    stale: set[str] = set()
    for record in records:
        dispatch_id = str(record.get("dispatch_id") or "")
        task_ids = _record_task_ids(record)
        if (
            not dispatch_id
            or dispatch_id not in open_dispatch_ids
            or not _record_is_terminal(record)
        ):
            continue
        record_time = _record_time(record)
        if not task_ids:
            if (
                record_time != unknown_time
                and record_time < now - TASKLESS_TERMINAL_STALE_AFTER
            ):
                stale.add(dispatch_id)
            continue
        superseded = {
            task_id
            for other in records
            if str(other.get("dispatch_id") or "") != dispatch_id
            and _record_time(other) > record_time
            for task_id in _record_task_ids(other)
        }
        if all(
            bool((rows_by_id.get(task_id) or {}).get("done")) or task_id in superseded
            for task_id in task_ids
        ):
            stale.add(dispatch_id)
    return stale


def _task_store_nudge_is_current(item: dict, project_root: Path) -> bool:
    payload = item.get("payload") or {}
    nudge_kind = str(payload.get("nudge_kind") or "")
    if nudge_kind == "done-suggest":
        task_ids = [str(value) for value in (payload.get("task_ids") or [])]
        if not task_ids:
            return True
        rows_by_id = _task_items_by_id(project_root)
        if rows_by_id is None:
            return True
        return any(not _done_reviewed(rows_by_id.get(task_id)) for task_id in task_ids)
    if nudge_kind not in {"parallel-ready", "resume-ready"}:
        return True
    frontier_ids = _current_frontier_ids(project_root)
    if frontier_ids is None:
        return True
    payload_ids = [str(value) for value in (payload.get("frontier_ids") or [])]
    if not payload_ids:
        return True
    if nudge_kind == "parallel-ready":
        return len(frontier_ids) >= 2 and frontier_ids == payload_ids
    return bool(frontier_ids) and frontier_ids == payload_ids


def _filter_task_store_nudges(
    items: list[dict],
    task_store_project_root: Path | None,
    *,
    canonical_project_root: Path | None = None,
) -> list[dict]:
    if task_store_project_root is None:
        return items
    dispatch_id = _task_store_dispatch_id(
        task_store_project_root,
        canonical_project_root=canonical_project_root,
    )
    if not dispatch_id:
        return items
    return [
        item
        for item in items
        if str(item.get("dispatch_id") or "") != dispatch_id
        or _task_store_nudge_is_current(
            item,
            canonical_project_root or task_store_project_root,
        )
    ]


def format_mail_notice(count: int) -> str:
    """One body-free notice shared by every controller entry point."""
    return f"{count} new mail; peek: goalflight_messages.py relay --new"


def _monitor_lease_status(
    argv_probe: dict[str, object] | None,
    *,
    active_lease: object | None = None,
    journal_error: str | None = None,
) -> dict[str, object]:
    if argv_probe is None:
        return {"state": "unknown", "reason": "controller-label-unavailable"}
    classification = argv_probe.get("classification")
    live_monitors = argv_probe.get("live_monitors")
    details = (
        {"live_monitors": live_monitors}
        if isinstance(live_monitors, int)
        else {}
    )
    if classification == goalflight_wake._SUPERVISE_ARGV_SKIP:
        return {"state": "absent", "reason": "no-live-monitor", **details}
    if classification not in {
        goalflight_wake._SUPERVISE_ARGV_MATCH,
        goalflight_wake._SUPERVISE_ARGV_UNKNOWN,
    }:
        return {
            "state": "unknown",
            "reason": str(argv_probe.get("reason") or "monitor-argv-unreadable"),
            **details,
        }
    if journal_error is not None:
        return {"state": "unknown", "reason": journal_error, **details}
    observed_nonces = argv_probe.get("lease_nonces")
    if not isinstance(observed_nonces, list):
        return {
            "state": "unknown",
            "reason": str(
                (argv_probe.get("reason") or "monitor-argv-unreadable")
                if classification == goalflight_wake._SUPERVISE_ARGV_UNKNOWN
                else "lease-nonce-unreadable"
            ),
            **details,
        }
    if any(not isinstance(value, str) or not value for value in observed_nonces):
        return {"state": "unknown", "reason": "lease-nonce-unreadable", **details}
    if active_lease is None:
        if observed_nonces:
            return {"state": "orphaned", "reason": "no-active-lease", **details}
        return {
            "state": "unknown",
            "reason": str(argv_probe.get("reason") or "monitor-argv-unreadable"),
            **details,
        }
    active_nonce = str(getattr(active_lease, "nonce", "") or "").strip()
    if not active_nonce:
        return {"state": "unknown", "reason": "lease-nonce-unreadable", **details}
    uncorroborated = argv_probe.get("uncorroborated_lease_nonces")
    if not isinstance(uncorroborated, list):
        uncorroborated = []
    prefix_ambiguous = False
    for observed_nonce in observed_nonces:
        if observed_nonce == active_nonce:
            continue
        if observed_nonce in uncorroborated:
            if active_nonce.startswith(observed_nonce):
                prefix_ambiguous = True
                continue
        return {"state": "orphaned", "reason": "lease-nonce-mismatch", **details}
    raw_deadline = str(
        getattr(active_lease, "renew_deadline_at", "") or ""
    ).strip()
    try:
        deadline = dt.datetime.fromisoformat(raw_deadline.replace("Z", "+00:00"))
    except ValueError:
        return {
            "state": "unknown",
            "reason": "renew-deadline-unreadable",
            **details,
        }
    if deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=dt.timezone.utc)
    if deadline.astimezone(dt.timezone.utc) <= dt.datetime.now(dt.timezone.utc):
        if host_slept_recently():
            try:
                alive = goalflight_wake.lease_holder_alive(
                    getattr(active_lease, "project_root", ""),
                    controller_label=str(getattr(active_lease, "label", "") or ""),
                    lease_nonce=active_nonce,
                )
            except (OSError, RuntimeError, ValueError):
                alive = None
            if alive is True:
                return {
                    "state": "current",
                    "reason": "live-holder-after-host-sleep",
                    **details,
                }
            if alive is None:
                return {
                    "state": "unknown",
                    "reason": "lease-holder-reprobe-unknown-after-host-sleep",
                    **details,
                }
        return {"state": "orphaned", "reason": "renew-deadline-past", **details}
    if prefix_ambiguous:
        return {
            "state": "unknown",
            "reason": "lease-nonce-prefix-ambiguous",
            **details,
        }
    if classification == goalflight_wake._SUPERVISE_ARGV_UNKNOWN:
        return {
            "state": "unknown",
            "reason": str(argv_probe.get("reason") or "monitor-argv-unreadable"),
            **details,
        }
    if not observed_nonces:
        return {"state": "unknown", "reason": "lease-nonce-unreadable", **details}
    return {"state": "current", "reason": "active-lease-current", **details}


def format_monitor_lease_notice(status: dict[str, object]) -> str | None:
    state = status.get("state")
    if state == "orphaned":
        if status.get("reason") == "lease-nonce-mismatch":
            remedy = (
                "restart goalflight_messages.py supervise for this label "
                "with the active lease nonce."
            )
        else:
            remedy = (
                "renew the controller lease (--join), then restart "
                "goalflight_messages.py supervise for this label."
            )
        return (
            "WARNING: live wake monitor is ORPHANED from the controller lease; "
            f"{remedy}"
        )
    if state == "unknown":
        reason = sanitize_display(status.get("reason") or "probe unavailable", limit=80)
        if not isinstance(status.get("live_monitors"), int) or int(
            status["live_monitors"]
        ) < 1:
            return (
                f"wake monitor status UNKNOWN ({reason}); run "
                "goalflight_session_status.py --text before trusting monitor coverage."
            )
        return (
            f"wake monitor lease UNKNOWN ({reason}); run "
            "goalflight_session_status.py --text before trusting the live monitor."
        )
    return None


def _monitor_lease_fields(status: dict[str, object]) -> dict[str, object]:
    fields: dict[str, object] = {"monitor_lease": status}
    notice = format_monitor_lease_notice(status)
    if notice:
        fields["monitor_lease_notice"] = notice
    return fields


def dispatch_mail_watermark(
    dispatch_ids: set[str] | list[str] | tuple[str, ...],
    *,
    messages_dir: Path | None = None,
) -> set[tuple[str, str]]:
    """Read waking event identities from only the requested dispatch carriers.

    Unclaimed fixed-set waits have no controller label, so their mail cannot be
    assigned to a controller journal cursor.  Their exact dispatch carriers are
    nevertheless authoritative for mail addressed to those waited ids.  This
    fallback deliberately performs no directory enumeration, cursor mutation,
    lock creation, or corruption-quarantine write.
    """
    root = messages_dir or default_messages_dir()
    identities: set[tuple[str, str]] = set()
    for dispatch_id in dict.fromkeys(str(value) for value in dispatch_ids):
        path = inbox_path(root, dispatch_id)
        data = _read_nofollow_bytes(path)
        for line_no, raw_line in enumerate(data.splitlines(), start=1):
            if not raw_line.strip():
                continue
            try:
                envelope = json.loads(raw_line.decode("utf-8"))
                validate_envelope(
                    envelope,
                    path=f"{path}:{line_no}",
                    expected_dispatch_id=dispatch_id,
                )
            except (UnicodeDecodeError, ValueError, RecursionError, MessageError) as exc:
                raise MessageError(f"{path}:{line_no}: invalid waited mail carrier: {exc}") from exc
            if event_wake_class(
                str(envelope.get("type") or ""),
                envelope.get("payload"),
            ) != "waking":
                continue
            source = envelope.get("source")
            origin = str(source.get("node") if isinstance(source, dict) else "local")
            identities.add((origin, str(envelope.get("id") or "")))
    return identities


def controller_mail_summary(
    *,
    owned_dispatch_ids: set[str] | None = None,
    task_store_project_root: Path | None = None,
    messages_dir: Path | None = None,
    fleet_dir: Path | None = None,
    controller_label: str | None = None,
) -> dict:
    """Summarize journal-pending assignments without advancing the cursor."""
    del owned_dispatch_ids, messages_dir, fleet_dir
    if task_store_project_root is None:
        return {}
    monitor_argv: dict[str, object] | None = None
    try:
        import goalflight_journal  # type: ignore
        import goalflight_session_status as sessions  # type: ignore
        import goalflight_task  # type: ignore

        # None: did not open a journal. Return without a count so this is
        # not reported as 0 mail.
        root = goalflight_task.resolve_project_root_for_read(str(task_store_project_root))
        if root is None:
            return {"reason": "unresolvable-project-root"}
        label = sessions.resolve_controller_label(
            controller_label,
            project_root=root,
        )
        if label is not None:
            monitor_argv = goalflight_wake.live_monitor_lease_nonces(
                root,
                controller_label=label,
            )
        # This is an every-command advisory, so journal contention degrades to
        # UNKNOWN within a tight bound instead of delaying the command.
        authority = goalflight_journal.Journal.open_reader(
            root,
            retry_budget_s=_MONITOR_JOURNAL_PROBE_BUDGET_S,
            open_retry_budget_s=_MONITOR_JOURNAL_PROBE_BUDGET_S,
            transaction_budget_s=_MONITOR_JOURNAL_PROBE_BUDGET_S,
        )
        if label is None:
            active = authority.lease_records()
            label = str(active[0]["label"]) if len(active) == 1 else None
        if label is None:
            return {}
        if monitor_argv is None:
            monitor_argv = goalflight_wake.live_monitor_lease_nonces(
                root,
                controller_label=label,
            )
        monitor_lease = _monitor_lease_status(
            monitor_argv,
            active_lease=authority.active_lease(label),
        )
        # COUNT everything pending; WAKE on only the waking subset. b-108's
        # acceptance is explicit -- "periodic status stays quiet and remains in
        # the unread count" -- and waking_only=True here delivered only the
        # first half: a quiet periodic nudge left the summary reporting 0, so
        # an operator reading status saw no mail while mail was waiting.
        #
        # This is the SUMMARY, not a wake. The two wake surfaces keep their own
        # waking_only=True and are untouched: the mid-wait watermark in
        # goalflight_status and the controller_pending_events default. Widening
        # here restores the count without re-arming the wake this item silenced.
        rows = authority.cursor_peek(
            label,
            waking_only=False,
            limit=1000,
            complete_addressed_streams=True,
        ).items
        carrier_errors: list[dict[str, object]] = []
        shown = _deliverable_rows(
            authority,
            rows,
            controller_label=label,
            carrier_errors=carrier_errors,
        )
    except goalflight_journal.JournalUpgradeRequired:
        # Must propagate: converting this into UNKNOWN hides a pending migration.
        raise
    except goalflight_journal.JournalIntegrityError:
        # Integrity faults are not availability failures; keep mail fail-closed.
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
        goalflight_journal.JournalError,
        goalflight_journal.CASMismatch,
        ValueError,
    ) as exc:
        if monitor_argv is None:
            return {}
        monitor_lease = _monitor_lease_status(
            monitor_argv,
            journal_error=type(exc).__name__,
        )
        return _monitor_lease_fields(monitor_lease)

    items: list[dict[str, object]] = []
    for row, envelope in shown:
        payload = envelope.get("payload")
        payload = payload if isinstance(payload, dict) else {}
        items.append(
            {
                "dispatch_id": str(envelope.get("dispatch_id") or row.get("stream_id") or "?"),
                "type": str(payload.get("nudge_kind") or envelope.get("type") or "event"),
                "seq": envelope.get("seq"),
                "ts": envelope.get("ts"),
                "text": sanitize_display(payload.get("text") or payload.get("reason") or "", limit=120),
                "addressee": envelope.get("addressee"),
            }
        )
    if not items and not carrier_errors:
        return {
            "count": 0,
            "needs": [],
            "controller_label": label,
            **_monitor_lease_fields(monitor_lease),
        }
    result: dict[str, object] = {
        "count": len(items),
        "needs": items,
        "hint": (
            format_mail_notice(len(items))
            if items
            else f"WARNING: {len(carrier_errors)} corrupt mail carrier(s)"
        ),
        "controller_label": label,
        **_monitor_lease_fields(monitor_lease),
    }
    if carrier_errors:
        result["carrier_errors"] = carrier_errors
    return result


def listener_coverage_status(
    project_root: Path | str,
    controller_label: str,
    *,
    lease_nonce: str | None = None,
    identity_probe: Callable[[int], dict | None] | None = None,
) -> dict[str, object]:
    """Return live wake coverage from the kernel-held waiter ledger."""
    import goalflight_task  # type: ignore

    # None: coverage was not measured. Omit live_waiters so 0 is not a count.
    root = goalflight_task.resolve_project_root_for_read(str(project_root))
    if root is None:
        return {"reason": "unresolvable-project-root"}
    label = str(controller_label or "").strip()
    del identity_probe  # compatibility-only; lock state replaces process probing.
    nonce = str(lease_nonce or "").strip() or None
    if label and nonce is None:
        try:
            import goalflight_journal  # type: ignore

            lease = goalflight_journal.Journal.open_reader(root).active_lease(label)
            nonce = lease.nonce if lease is not None else None
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ):
            nonce = None
    status = goalflight_wake.coverage_status(
        root,
        controller_label=label or None,
        lease_nonce=nonce,
    )
    if nonce:
        status["lease_nonce"] = nonce
    return status


def _ambient_claimed_controller(
    project_root: Path,
    *,
    controller_label: str | None,
    mail_bearing: bool,
    require_live_holder: bool = True,
) -> dict[str, object]:
    """Resolve a capability-matched ambient controller without mutating state."""
    if not mail_bearing:
        return {"claimed": False, "reason": "not-mail-bearing"}
    role = str(os.environ.get("GOALFLIGHT_PROCESS_ROLE") or "controller").strip()
    if role != "controller":
        return {"claimed": False, "reason": "non-controller-role", "role": role}
    if str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip():
        return {"claimed": False, "reason": "worker-dispatch"}

    carried_capabilities = {
        value
        for value in (
            str(os.environ.get("GOALFLIGHT_CONTROLLER_LEASE_NONCE") or "").strip(),
            str(os.environ.get("GOALFLIGHT_CONTROLLER_SESSION_ID") or "").strip(),
        )
        if value
    }
    if len(carried_capabilities) != 1:
        reason = (
            "missing-controller-capability"
            if not carried_capabilities
            else "conflicting-controller-capabilities"
        )
        return {"claimed": False, "reason": reason}
    capability = next(iter(carried_capabilities))

    # Keep the overwhelmingly common one-shot CLI path import-free.  A process
    # without a carried capability cannot be an ambient claimed controller and
    # must not pay journal/session startup cost merely to reach that conclusion.
    import goalflight_journal  # type: ignore
    import goalflight_session_status as sessions  # type: ignore

    label = sessions.resolve_controller_label(
        controller_label,
        project_root=project_root,
    )
    if not label:
        return {"claimed": False, "reason": "missing-controller-label"}
    try:
        authority = goalflight_journal.Journal.open_reader(project_root)
        lease = authority.active_lease(label)
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        return {"claimed": False, "reason": _journal_failure_reason(exc), "label": label}
    if lease is None:
        return {"claimed": False, "reason": "no-active-controller-lease", "label": label}
    if lease.nonce != capability:
        return {"claimed": False, "reason": "controller-capability-mismatch", "label": label}
    holder_alive = goalflight_wake.lease_holder_alive(
        project_root,
        controller_label=label,
        lease_nonce=lease.nonce,
    )
    if require_live_holder and holder_alive is not True:
        reason = (
            "controller-lease-holder-dead"
            if holder_alive is False
            else "controller-lease-holder-unknown"
        )
        return {"claimed": False, "reason": reason, "label": label}
    return {
        "claimed": True,
        "reason": "ambient-controller-lease",
        "label": label,
        "lease_generation": lease.generation,
        "lease_nonce": lease.nonce,
        "holder_alive": holder_alive,
    }


def _listen_auto_live_generations(
    authority,
    project_root: Path,
    label: str,
) -> list[dict[str, object]]:
    """ACTIVE lease plus same-label generations whose holder lock is still live."""
    found: list[dict[str, object]] = []
    seen: set[str] = set()
    records = authority.lease_records(include_ended=True)
    for rec in records:
        if str(rec.get("label") or "") != label:
            continue
        nonce = str(rec.get("nonce") or "").strip()
        if not nonce or nonce in seen:
            continue
        state = str(rec.get("state") or "")
        holder_alive = goalflight_wake.lease_holder_alive(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
        )
        if state != "ACTIVE" and holder_alive is not True:
            continue
        seen.add(nonce)
        found.append(
            {
                "nonce": nonce,
                "generation": rec.get("generation"),
                "state": state,
                "holder_alive": holder_alive,
            }
        )
    return found


def _probe_listen_lease_session(
    project_root: Path, *, controller_label: str
) -> tuple[str, dict | None]:
    """Return ``(live|dead|unreadable, session-or-None)`` for listen arming.

    Delegates to ``probe_live_session`` (non-locking reader). Unreadable is
    "could not tell" and must not be collapsed into a dead nonce.
    """
    import goalflight_session_status as sessions  # type: ignore

    return sessions.probe_live_session(project_root, label=controller_label)


def _claimed_listen_lease_or_liveness(
    project_root: Path,
    *,
    controller_label: str,
    nonce: str,
    reason: str,
    generation: object = None,
) -> dict[str, object]:
    """Keep a claimed listen nonce only when the session probe says live.

    An ACTIVE journal row with a dead or missing holder lock is not
    coverage. Unreadable (busy journal, vanished witness path) stays
    retryable via ``journal-unavailable``; only a readable dead or
    mismatched session is ``lease-nonce-not-live`` / no-active-lease.
    """
    state, session = _probe_listen_lease_session(
        project_root, controller_label=controller_label
    )
    if state == "unreadable":
        import goalflight_journal  # type: ignore

        # Separate "journal is contended" from "holder witness unknown".
        # Probe collapses both to unreadable. SQLite busy must raise so
        # the listen retry wrapper can outlast load; a vanished lock path
        # is not busy and must not sit in the 300s degraded loop.
        try:
            goalflight_journal.Journal.open_reader(
                project_root, retry_budget_s=0.05
            )
        except goalflight_journal.JournalBusy:
            raise
        except goalflight_journal.JournalUpgradeRequired as exc:
            if getattr(exc, "pending_migration", False):
                return {
                    "claimed": False,
                    "reason": "pending-migration",
                    "label": controller_label,
                    "detail": str(exc),
                }
            raise
        except (
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ) as exc:
            return {
                "claimed": False,
                "reason": _journal_failure_reason(exc),
                "label": controller_label,
            }
        try:
            goalflight_journal.Journal(
                project_root,
                allow_migration=False,
                retry_budget_s=0.05,
                open_retry_budget_s=0.05,
            )
        except goalflight_journal.JournalUpgradeRequired as exc:
            if getattr(exc, "pending_migration", False):
                return {
                    "claimed": False,
                    "reason": "pending-migration",
                    "label": controller_label,
                    "detail": str(exc),
                }
            raise
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
            goalflight_journal.JournalError,
        ):
            pass
        return {
            "claimed": False,
            "reason": "journal-unavailable",
            "label": controller_label,
        }
    live_nonce = ""
    if state == "live" and isinstance(session, dict):
        live_nonce = str(session.get("lease_nonce") or "").strip()
    if state != "live" or live_nonce != nonce:
        dead_reason = (
            "lease-nonce-not-live"
            if reason == "explicit-lease-nonce"
            or (live_nonce and live_nonce != nonce)
            else "no-active-controller-lease"
        )
        return {
            "claimed": False,
            "reason": dead_reason,
            "label": controller_label,
        }
    return {
        "claimed": True,
        "reason": reason,
        "label": controller_label,
        "nonce": nonce,
        "lease_generation": (
            session.get("generation") if isinstance(session, dict) else generation
        ),
        "holder_alive": True,
    }


def _listen_pending_migration_exit(prefix: str, detail: object) -> int:
    """Name a pending migration instead of calling the unreadability retryable."""
    text = str(detail or "").strip() or "run goalflight_journal.py migrate"
    print(
        f"{prefix}: journal-unavailable: pending migration; {text}",
        file=sys.stderr,
    )
    return 2


def _listen_unclaimed_exit(
    prefix: str,
    resolved: dict[str, object],
    *,
    explicit_nonce: str | None = None,
) -> int:
    """Map a failed listen/follow arm to a caller-visible exit.

    Settled dead-nonce reasons get ``LISTENER_DID_NOT_ARM_EXIT`` so a
    re-arm loop cannot treat them as a ring (0) or a retryable fault (2).
    Journal unreadability stays 2 with the existing unreadable markers.
    """
    reason = str(resolved.get("reason") or "ambient lease unavailable")
    if reason in _SETTLED_DID_NOT_ARM_REASONS:
        if reason == "lease-nonce-not-live":
            why = (
                "--lease-nonce is not a live controller lease"
                if str(explicit_nonce or "").strip()
                else "resolved nonce is not a live controller lease"
            )
        elif reason == "controller-capability-mismatch":
            why = "ambient controller capability does not match the live lease"
        else:
            why = "no live controller lease is present"
        print(
            f"{prefix}: did-not-arm: {reason}: {why}; "
            "this process is not waiting and will not cover the pool",
            file=sys.stderr,
        )
        return LISTENER_DID_NOT_ARM_EXIT
    if reason == "pending-migration":
        return _listen_pending_migration_exit(prefix, resolved.get("detail"))
    if reason in {"journal-unavailable", "journal-io-failure"}:
        print(
            f"{prefix}: {reason}: could not confirm a live controller lease; "
            "this is retryable, not a dead nonce",
            file=sys.stderr,
        )
        return 2
    print(f"{prefix}: {reason}", file=sys.stderr)
    return 2


def _resolve_listen_auto_lease(
    project_root: Path,
    *,
    controller_label: str,
    explicit_nonce: str | None,
    retry_budget_s: float = 1.0,
) -> dict[str, object]:
    """Resolve which lease generation listen should arm.

    Ambient env is one input, not the only one. The journal ACTIVE lease
    for ``(project, label)`` is the default. ``--lease-nonce`` pins a
    generation; a supervised child may pin under its own ``listener`` role.
    Auto-resolution of the ACTIVE lease still requires the controller role.
    Two live generations plus a disagreeing env capability refuse rather
    than silently picking.

    A pinned nonce is confirmed through ``probe_live_session`` so a dead
    holder is not treated as an armable generation, and a busy journal is
    not treated as a dead lease.
    """
    if str(os.environ.get("GOALFLIGHT_DISPATCH_ID") or "").strip():
        return {"claimed": False, "reason": "worker-dispatch", "label": controller_label}
    role = str(os.environ.get("GOALFLIGHT_PROCESS_ROLE") or "controller").strip()
    pinned = str(explicit_nonce or "").strip()
    if role != "controller" and not pinned:
        return {
            "claimed": False,
            "reason": "non-controller-role",
            "role": role,
            "label": controller_label,
        }
    if pinned:
        return _claimed_listen_lease_or_liveness(
            project_root,
            controller_label=controller_label,
            nonce=pinned,
            reason="explicit-lease-nonce",
        )
    import goalflight_journal  # type: ignore

    try:
        authority = goalflight_journal.Journal.open_reader(
            project_root,
            retry_budget_s=retry_budget_s,
        )
    except goalflight_journal.JournalBusy:
        raise
    except (
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        return {
            "claimed": False,
            "reason": _journal_failure_reason(exc),
            "label": controller_label,
        }
    live = _listen_auto_live_generations(authority, project_root, controller_label)
    active = [row for row in live if row.get("state") == "ACTIVE"]

    env_cap = _presented_ambient_controller_capability()
    if env_cap and len(live) > 1:
        match = next((row for row in live if row.get("nonce") == env_cap), None)
        active_nonce = str(active[0]["nonce"]) if len(active) == 1 else None
        if match is None or env_cap != active_nonce:
            return {
                "claimed": False,
                "reason": "ambiguous-controller-generation",
                "label": controller_label,
            }
        return _claimed_listen_lease_or_liveness(
            project_root,
            controller_label=controller_label,
            nonce=env_cap,
            reason="ambient-controller-lease",
            generation=match.get("generation"),
        )
    if env_cap:
        match = next((row for row in live if row.get("nonce") == env_cap), None)
        if match is None:
            return {
                "claimed": False,
                "reason": "controller-capability-mismatch",
                "label": controller_label,
            }
        return _claimed_listen_lease_or_liveness(
            project_root,
            controller_label=controller_label,
            nonce=env_cap,
            reason="ambient-controller-lease",
            generation=match.get("generation"),
        )
    if len(active) == 1:
        match = active[0]
        return _claimed_listen_lease_or_liveness(
            project_root,
            controller_label=controller_label,
            nonce=str(match["nonce"]),
            reason="journal-active-lease",
            generation=match.get("generation"),
        )
    if not live:
        return {
            "claimed": False,
            "reason": "no-active-controller-lease",
            "label": controller_label,
        }
    return {
        "claimed": False,
        "reason": "ambiguous-controller-generation",
        "label": controller_label,
    }


def emit_wake_entry_notice(
    *,
    project_root: Path | str,
    controller_label: str | None = None,
    owned_dispatch_ids: set[str] | None = None,
    messages_dir: Path | None = None,
    fleet_dir: Path | None = None,
    mail_bearing: bool = True,
    stream=None,
) -> dict[str, object]:
    """Bounded no-listener mail poll for one ambient claimed controller."""
    import goalflight_task  # type: ignore

    # None: skip the poll. Do not report covered/uncovered or 0 mail.
    root = goalflight_task.resolve_project_root_for_read(str(project_root))
    if root is None:
        return {"reason": "unresolvable-project-root"}
    ambient = _ambient_claimed_controller(
        root,
        controller_label=controller_label,
        mail_bearing=mail_bearing,
        require_live_holder=False,
    )
    label = str(ambient.get("label") or "").strip() or None

    def pending_probe() -> str | None:
        summary = controller_mail_summary(
            owned_dispatch_ids=owned_dispatch_ids,
            task_store_project_root=root,
            messages_dir=messages_dir,
            fleet_dir=fleet_dir,
            controller_label=label,
        )
        count = int(summary.get("count") or 0)
        return format_mail_notice(count) if count else None

    return goalflight_wake.check_tool_entry(
        root,
        controller_label=label,
        controller_lease_nonce=(
            str(ambient.get("lease_nonce") or "").strip() or None
        ),
        controller_claimed=ambient.get("claimed") is True,
        mail_bearing=mail_bearing,
        pending_probe=pending_probe,
        stream=stream,
    )


def emit_listener_reminder(
    *,
    project_root: Path | str | None,
    controller_label: str | None,
    exposure: int,
    stream=None,
    identity_probe: Callable[[int], dict | None] | None = None,
) -> str | None:
    """Warn a controller that nothing will wake it, when that actually costs it.

    ``exposure`` is what it stands to miss -- open dispatches plus pending mail.
    Gating on it is what keeps this from becoming a nag: a controller with
    nothing in flight loses nothing by having no listener, so it is not told to
    start one. That also removes any need for a throttle timestamp, which would
    be state to keep and to get wrong.

    TWO faults are reported, not one, because an unresolvable identity is itself
    the more serious state and is common in practice. Measured on this project
    while building this: all 26 owned dispatches carried no controller label and
    neither registered label had a live session, so the caller could not be named
    at all. Reporting only "you have no listener" would have stayed silent for
    precisely the controller that had none -- an unregistered controller is also
    the one nothing can be attributed to, it is invisible to peer discovery, and
    no listener can be matched to it. So:

      * identity known, no live listener -> start a listener
      * identity unknown                 -> register first; the listener cannot
                                            be attributed until you have a name
    """
    try:
        if project_root is None or exposure < 1:
            return None
        import goalflight_task  # type: ignore

        # None: render nothing. An unresolvable root is not "no listener".
        root = goalflight_task.resolve_project_root_for_read(str(project_root))
        if root is None:
            return None
        label = str(controller_label or "").strip()
        if not label:
            register_cmd = shlex.join(
                [
                    "python3",
                    str(
                        goalflight_compat.advertised_script(
                            "goalflight_session_status.py",
                            running_file=__file__,
                        )
                    ),
                    "--controller-startup",
                    "--controller-pid-from-ancestry",
                ]
            )
            line = (
                "this controller is not registered for "
                f"{root}: peers cannot discover it, its dispatches are recorded "
                "with no owner, and no mail listener can be attributed to it. "
                f"register with: {register_cmd}"
            )
        else:
            coverage = listener_coverage_status(
                root,
                label,
                identity_probe=identity_probe,
            )
            live_waiters = coverage.get("live_waiters")
            target_waiters = int(
                coverage.get("target_waiters")
                or goalflight_wake.listener_slot_count()
            )
            if isinstance(live_waiters, int) and live_waiters >= target_waiters:
                return None
            nonce = str(coverage.get("lease_nonce") or "").strip() or None
            plan = goalflight_wake.coverage_rearm_plan(
                coverage,
                root,
                controller_label=label,
                lease_nonce=nonce,
                work_in_flight=True,
            )
            line = goalflight_wake.coverage_rearm_hint(plan)
            if not line:
                return None
        print(line, file=sys.stderr if stream is None else stream)
        return line
    except _EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS:
        return None


def emit_controller_mail_notice(
    *,
    owned_dispatch_ids: set[str] | None = None,
    project_root: Path | None = None,
    messages_dir: Path | None = None,
    fleet_dir: Path | None = None,
    stream=None,
) -> str | None:
    """Print post-command monitor/mail advisories, always fail-open.

    The return value remains the unread-mail notice, when one was printed.
    """
    try:
        resolved_owned_dispatch_ids = owned_dispatch_ids
        if resolved_owned_dispatch_ids is None:
            if project_root is None:
                resolved_owned_dispatch_ids = set()
            else:
                import goalflight_task  # type: ignore

                # None: did not enumerate this project's dispatches.
                root = goalflight_task.resolve_project_root_for_read(str(project_root))
                if root is None:
                    return None
                resolved_owned_dispatch_ids = _project_dispatch_ids(root)
        summary = controller_mail_summary(
            owned_dispatch_ids=resolved_owned_dispatch_ids,
            task_store_project_root=project_root,
            messages_dir=messages_dir,
            fleet_dir=fleet_dir,
        )
        monitor_notice = str(summary.get("monitor_lease_notice") or "").strip()
        if monitor_notice:
            print(monitor_notice, file=sys.stderr if stream is None else stream)
        if "count" not in summary:
            # Unresolved or unread journal: not a measured 0.
            return None
        for error in summary.get("carrier_errors") or []:
            _emit_carrier_error(error, stream=stream)
        count = int(summary.get("count") or 0)
        if count < 1:
            return None
        notice = format_mail_notice(count)
        # STDERR by default: several callers' stdout is a DATA CONTRACT that
        # other tooling parses (goalflight_task.py `next` yields the task list;
        # `--json` modes emit documents). An advisory line on stdout corrupts
        # those consumers - test_next_frontier caught exactly that. Notices are
        # advice; stdout is data.
        print(notice, file=sys.stderr if stream is None else stream)
        return notice
    except _EXPECTED_OPTIONAL_NON_RUNTIME_ERRORS:
        return None


def emit_listener_activity_signal(
    *,
    project_root: Path | str | None,
    controller_label: str | None = None,
    stream=None,
) -> str:
    """One-line remaining-depth cue for relay/status/next. Fail-open.

    Stderr by default: those surfaces' stdout is a data contract. The
    numbered listen-exit list is not emitted here.
    """
    if project_root is None:
        return ""
    try:
        import goalflight_journal  # type: ignore
    except ImportError:
        return ""
    try:
        import goalflight_session_status as sessions  # type: ignore
        import goalflight_task  # type: ignore

        # None: render nothing. Coverage was not measured.
        root = goalflight_task.resolve_project_root_for_read(str(project_root))
        if root is None:
            return ""
        label = str(controller_label or "").strip()
        if not label:
            label = str(sessions.resolve_controller_label(project_root=root) or "").strip()
        authority = goalflight_journal.Journal.open_reader(root)
        active = authority.lease_records()
        matching = [
            row
            for row in active
            if label and str(row.get("label") or "") == label
        ]
        if matching:
            label = str(matching[0]["label"])
        elif len(active) == 1:
            # Bash tool calls do not inherit the session label. A unique
            # ACTIVE lease is the same journal fact listen now uses.
            label = str(active[0]["label"])
        else:
            return ""
        active_nonce = (
            str(matching[0].get("nonce") or "").strip()
            if matching
            else str(active[0].get("nonce") or "").strip()
        )
        coverage = goalflight_wake.coverage_status(
            root,
            controller_label=label,
            lease_nonce=active_nonce or None,
        )
        plan = goalflight_wake.coverage_rearm_plan(
            coverage,
            root,
            controller_label=label,
            lease_nonce=active_nonce or None,
            work_in_flight=authority.care_work_exists(label),
        )
        hint = goalflight_wake.consume_listener_activity_signal(root, label, plan)
        if hint:
            print(hint, file=sys.stderr if stream is None else stream)
        return hint
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ):
        return ""
    except (ImportError, OSError, TypeError, ValueError, sqlite3.DatabaseError):
        return ""


def emit_controller_milestone_notice(
    *,
    project_root: Path | None = None,
    stream=None,
) -> str | None:
    """Print a one-line milestone-sweep notice, but ONLY when a sweep is due.

    Mail gets acted on and milestone sweeps do not, and the reason is reach, not
    discipline: the mail notice is emitted from doctor/gate/messages/status/usage,
    while the milestone signal appeared in `status` alone. A controller running a
    gate or a usage check -- most of a run -- was never told a sweep had come due.

    So it rides the same carriers as mail. It stays silent unless `due`, because a
    line printed every time is a line nobody reads, and it goes to stderr for the
    same reason the mail notice does: several callers' stdout is a data contract.
    Fail-open throughout -- a monitoring nicety must never break a dispatch.
    """
    try:
        import goalflight_milestone

        status = goalflight_milestone.check_status(
            project_root=project_root or _current_project_root() or Path.cwd()
        )
        if not status.get("due"):
            return None
        line = goalflight_milestone.format_line(status)
        notice = f"{line}  # milestone sweep due: see protocols/milestone-review.md"
        print(notice, file=sys.stderr if stream is None else stream)
        return notice
    except _EXPECTED_OPTIONAL_ERRORS:
        return None


# Old pending bodies can dominate a repeated diagnostic peek. Anything older
# than this degrades to a headline even under --bodies.
STALE_BODY_AGE_S = 2 * 24 * 3600


def _envelope_age_s(envelope: dict, *, now: float | None = None) -> float | None:
    """Seconds since the envelope was posted, or None when unparseable."""
    ts = envelope.get("ts") if isinstance(envelope, dict) else None
    if not isinstance(ts, str) or not ts:
        return None
    try:
        posted = dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if posted.tzinfo is None:
        posted = posted.replace(tzinfo=dt.timezone.utc)
    current = (
        dt.datetime.now(dt.timezone.utc)
        if now is None
        else dt.datetime.fromtimestamp(now, dt.timezone.utc)
    )
    return (current - posted).total_seconds()


def split_fresh_and_stale(
    envelopes: list, *, max_age_s: float = STALE_BODY_AGE_S, now: float | None = None
) -> tuple[list, list]:
    """Partition envelopes into (fresh enough for bodies, headline-only).

    An envelope with an unreadable timestamp is treated as FRESH: withholding a
    body we cannot date would silently hide new mail, which is the worse error.
    """
    fresh, stale = [], []
    for env in envelopes:
        if not isinstance(env, dict):
            continue
        age = _envelope_age_s(env, now=now)
        (stale if age is not None and age > max_age_s else fresh).append(env)
    return fresh, stale


HEADLINE_MAX = 96
DRAIN_HEADLINE_MAX = 100
# Drain leads with mail a controller must act on. Aliases are matched on the
# stored type (merge-request stays merge-request, not advisory).
DRAIN_SIGNAL_TYPES = frozenset(
    {
        "merge-request",
        "patch",
        "finding",
        "controller-question",
        "user_need",
        "user_confirm",
        "blocked",
    }
)
DRAIN_PATCH_TYPES = frozenset({"merge-request", "patch"})


def sanitize_display(value: object, *, limit: int | None = None) -> str:
    """Render and optionally truncate untrusted mail text for human display."""
    text = value if isinstance(value, str) else str(value)
    try:
        import goalflight_output_redact

        text = goalflight_output_redact.redact_text(text)
    except Exception:
        text = "[redacted]"
    safe: list[str] = []
    for char in text:
        codepoint = ord(char)
        if char in {"\r", "\n"} or codepoint in {0x85, 0x2028, 0x2029}:
            safe.append(" ")
        elif codepoint < 0x20 or 0x7F <= codepoint <= 0x9F:
            safe.append(f"\\x{codepoint:02x}")
        else:
            safe.append(char)
    rendered = " ".join("".join(safe).split())
    if limit is None or len(rendered) <= limit:
        return rendered
    if limit <= 0:
        return ""
    if limit <= 3:
        return "." * limit
    return rendered[: limit - 3] + "..."


def envelope_headline(envelope: dict) -> str:
    """One scannable line for an envelope.

    Mail is read by agents whose context is the scarce resource, so the default
    listing must be scannable rather than complete: an explicit subject when the
    sender set one, otherwise the first meaningful line of the body. Bodies are
    fetched deliberately, never dumped by default.
    """
    payload = envelope.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    subject = payload.get("subject")
    if isinstance(subject, str) and subject.strip():
        text = subject
    else:
        body = payload.get("text")
        body = body if isinstance(body, str) else ""
        # No subject: the first two meaningful lines usually carry the sender's
        # own headline, which beats one truncated line of a long opener.
        meaningful = []
        for line in body.splitlines():
            cleaned = sanitize_display(line)
            if cleaned:
                meaningful.append(cleaned)
        text = " / ".join(meaningful[:2])
    return sanitize_display(text, limit=HEADLINE_MAX) or "(no text)"


def envelope_from(envelope: dict) -> str:
    """Who sent it, rendered so an unknown sender reads as unknown.

    For controller-transport mail a real (non-UNKNOWN) ``controller_label``
    outranks adapter: adapter is a host/tool name (``codex``, ``fleet``,
    ``goalflight_status``) shared by many controllers, not which controller
    posted. UNKNOWN is not a real identity, so an informative adapter still
    wins over the sentinel — quota/fleet posts that could not establish a
    controller keep naming their producer. Adapter ``unknown`` is
    uninformative and never wins. Non-controller mail keeps the historical
    adapter/node/inbox fallback. Falling through to the node ("local") on
    controller mail reads as a determination and has already invited one
    wrong guess in production.
    """
    source = envelope.get("source")
    source = source if isinstance(source, dict) else {}
    label = source.get("controller_label")
    real_label = (
        isinstance(label, str)
        and label.strip()
        and label.strip() != UNKNOWN_CONTROLLER_LABEL
    )
    if real_label:
        return sanitize_display(label)
    adapter = source.get("adapter")
    if isinstance(adapter, str) and adapter.strip() and adapter.strip() != "unknown":
        return sanitize_display(adapter)
    if str(source.get("transport") or "") == "controller":
        return UNKNOWN_CONTROLLER_LABEL
    node = source.get("node")
    if isinstance(node, str) and node.strip() and node.strip() != "unknown":
        return sanitize_display(node)
    return sanitize_display(envelope.get("dispatch_id") or "?")


def envelope_authored_by_controller(
    envelope: dict,
    *,
    controller_label: str,
    lease_nonce: str,
) -> bool:
    """Match capability-derived authorship; unproved claims remain visible."""
    if not isinstance(envelope, dict):
        return False
    del controller_label  # labels address mail; they never prove who posted it.
    expected_digest = goalflight_wake.controller_session_digest(lease_nonce)
    author_digest = envelope.get("author_digest")
    return bool(
        expected_digest
        and isinstance(author_digest, str)
        and author_digest == expected_digest
    )


def is_drain_chatter(envelope: dict) -> bool:
    """True for a worker-terminal notice whose only content is a state change."""
    if not isinstance(envelope, dict):
        return False
    payload = envelope.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    text = payload.get("text") if isinstance(payload.get("text"), str) else ""
    text = text.strip()
    terminal_state = payload.get("terminal_state")
    source = envelope.get("source")
    source = source if isinstance(source, dict) else {}
    from_worker_terminal = (
        source.get("adapter") == "journal-outbox"
        or source.get("transport") == "journal"
        or "terminal_state" in payload
    )
    if not from_worker_terminal:
        return False
    if not text:
        return True
    if text.startswith("dispatch terminal:"):
        return True
    if terminal_state not in (None, "") and text == str(terminal_state):
        return True
    return False


def drain_rank(envelope: dict) -> int:
    """0 = signal, 1 = other, 2 = worker-terminal state-change chatter."""
    if is_drain_chatter(envelope):
        return 2
    raw_type = str(envelope.get("type") or "")
    if raw_type in DRAIN_SIGNAL_TYPES:
        return 0
    return 1


def order_drain_items(
    items: list[tuple[dict, dict]],
) -> list[tuple[dict, dict]]:
    """Stable sort: signal, then other, then chatter. Nothing is dropped."""
    return sorted(
        items,
        key=lambda pair: drain_rank(pair[1] if isinstance(pair[1], dict) else {}),
    )


def _patch_next_action(payload: dict) -> str:
    if payload.get("patch") or payload.get("diff"):
        return "git apply"
    text = payload.get("text") if isinstance(payload.get("text"), str) else ""
    stripped = text.lstrip()
    if stripped.startswith("From ") or stripped.startswith("From:"):
        return "git am"
    return "git apply"


def format_patch_drain_head(envelope: dict) -> str:
    """One line: what it carries, from whom, what to run next."""
    payload = envelope.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    who = envelope_from(envelope)
    action = _patch_next_action(payload)
    suffix = f" from {who} · next: {action}"
    carries = envelope_headline(envelope)
    room = DRAIN_HEADLINE_MAX - len(suffix)
    if room > 8:
        return sanitize_display(carries, limit=room) + suffix
    return sanitize_display(f"{carries}{suffix}", limit=DRAIN_HEADLINE_MAX)


def format_receipt_headline(row: dict, envelope: dict) -> str:
    """The terse item line shared by arm reports and drain receipts."""
    kind = sanitize_display(
        envelope.get("type") or row.get("event_type") or "event",
        limit=32,
    )
    stream = sanitize_display(row.get("stream_id") or envelope.get("dispatch_id") or "?")
    seq = sanitize_display(row.get("stream_seq") or envelope.get("seq") or "?", limit=20)
    raw_type = str(envelope.get("type") or row.get("event_type") or "")
    if raw_type in DRAIN_PATCH_TYPES:
        payload_head = format_patch_drain_head(envelope)
    else:
        payload_head = sanitize_display(envelope_headline(envelope), limit=DRAIN_HEADLINE_MAX)
    return f"[{kind}] {stream} seq={seq} — {payload_head}"


def _attention_items_for_rows(
    authority,
    rows: list[dict] | tuple[dict, ...],
) -> dict[str, dict[str, object]] | None:
    if not any(
        str(row.get("carrier_path") or "").startswith("journal:") for row in rows
    ):
        return None
    # One bounded journal read covers every synthetic carrier in the batch.
    # Besides removing the N+1 query pattern, this keeps listener busy
    # tolerance's documented per-operation timing bound honest.
    return {
        str(value.get("item_id") or ""): value
        for value in authority.attention_items()
    }


def _envelopes_with_rows(
    authority,
    rows: list[dict] | tuple[dict, ...],
    *,
    repair_authority=None,
    controller_label: str | None = None,
    attention_by_id: dict[str, dict[str, object]] | None = None,
    carrier_errors: list[dict[str, object]] | None = None,
) -> list[tuple[dict, dict]]:
    import goalflight_journal  # type: ignore

    if attention_by_id is None:
        attention_by_id = _attention_items_for_rows(authority, rows)
    items = []
    observed_errors: list[dict[str, object]] = []
    for row in rows:
        row.pop("listener_status", None)
        row.pop("_listener_reason", None)
        row.pop("_journal_sequence_repaired", None)
        try:
            envelope = _listener_envelope(
                authority,
                row,
                repair_authority=repair_authority,
                controller_label=controller_label,
                attention_by_id=attention_by_id,
                carrier_errors=observed_errors,
            )
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
            goalflight_journal.JournalUpgradeRequired,
            goalflight_journal.JournalIntegrityError,
            goalflight_journal.JournalError,
        ):
            raise
        except Exception as exc:
            carrier_path = str(row.get("carrier_path") or "")
            detail = str(exc)
            existing_error = next(
                (
                    item
                    for item in observed_errors
                    if item.get("carrier_path") == carrier_path
                    and (
                        item.get("status") != "STUCK"
                        or item.get("delivery_id") == str(row.get("event_uuid") or "")
                    )
                ),
                None,
            )
            error = {
                "carrier_path": carrier_path,
                "error": detail,
                "reason": detail,
                "status": "STUCK",
                "delivery_id": str(row.get("event_uuid") or ""),
                "dispatch_id": str(row.get("stream_id") or ""),
                "stream_id": str(row.get("stream_id") or ""),
                "stream_seq": int(row.get("stream_seq") or 0),
                "type": str(row.get("event_type") or ""),
            }
            row["listener_status"] = "STUCK"
            row["_listener_reason"] = detail
            if existing_error is None:
                observed_errors.append(error)
            else:
                existing_error.update(error)
            continue
        if row.get("_journal_sequence_repaired"):
            row["listener_status"] = "STUCK"
            reason = "STUCK: delivery sequence was repaired; retry from a fresh snapshot"
            row["_listener_reason"] = reason
            observed_errors.append(
                {
                    "carrier_path": str(row.get("carrier_path") or ""),
                    "error": reason,
                    "reason": reason,
                    "status": "STUCK",
                    "delivery_id": str(row.get("event_uuid") or ""),
                    "dispatch_id": str(row.get("stream_id") or ""),
                    "stream_id": str(row.get("stream_id") or ""),
                    "stream_seq": int(row.get("stream_seq") or 0),
                    "type": str(row.get("event_type") or ""),
                }
            )
            continue
        if envelope is not None:
            items.append((row, envelope))
        else:
            reason = "STUCK: delivery row could not be materialized"
            row["listener_status"] = "STUCK"
            row["_listener_reason"] = reason
            observed_errors.append(
                {
                    "carrier_path": str(row.get("carrier_path") or ""),
                    "error": reason,
                    "reason": reason,
                    "status": "STUCK",
                    "delivery_id": str(row.get("event_uuid") or ""),
                    "dispatch_id": str(row.get("stream_id") or ""),
                    "stream_id": str(row.get("stream_id") or ""),
                    "stream_seq": int(row.get("stream_seq") or 0),
                    "type": str(row.get("event_type") or ""),
                }
            )
    if carrier_errors is not None:
        for error in observed_errors:
            if error.get("status") == "STUCK":
                existing_error = next(
                    (
                        item
                        for item in carrier_errors
                        if item.get("carrier_path") == error.get("carrier_path")
                        and item.get("status") == "STUCK"
                        and item.get("delivery_id") == error.get("delivery_id")
                    ),
                    None,
                )
                if existing_error is None:
                    existing_error = next(
                        (
                            item
                            for item in carrier_errors
                            if item.get("carrier_path") == error.get("carrier_path")
                            and item.get("status") != "STUCK"
                        ),
                        None,
                    )
            else:
                if any(
                    item.get("carrier_path") == error.get("carrier_path")
                    and item.get("status") == "STUCK"
                    for item in carrier_errors
                ):
                    continue
                existing_error = next(
                    (
                        item
                        for item in carrier_errors
                        if item.get("carrier_path") == error.get("carrier_path")
                        and item.get("error") == error.get("error")
                    ),
                    None,
                )
            if existing_error is None:
                carrier_errors.append(error)
            elif error.get("status") == "STUCK":
                existing_error.update(error)
    else:
        for error in observed_errors:
            _emit_carrier_error(error)
    return items


def _deliverable_rows(
    authority,
    rows: list[dict] | tuple[dict, ...],
    *,
    repair_authority=None,
    controller_label: str | None = None,
    attention_by_id: dict[str, dict[str, object]] | None = None,
    carrier_errors: list[dict[str, object]] | None = None,
) -> list[tuple[dict, dict]]:
    """Materialize a complete snapshot and return only each stream's safe prefix."""
    observed_errors: list[dict[str, object]] = []
    materializable = []
    for row in rows:
        row.pop("listener_status", None)
        row.pop("_listener_reason", None)
        row.pop("_journal_sequence_repaired", None)
        if "projected_at" in row and row.get("projected_at") is None:
            reason = "STUCK: delivery row is not projected"
            row["listener_status"] = "STUCK"
            row["_listener_reason"] = reason
            observed_errors.append(
                {
                    "code": "projection_pending",
                    "carrier_path": str(row.get("carrier_path") or ""),
                    "error": reason,
                    "reason": reason,
                    "status": "STUCK",
                    "delivery_id": str(row.get("event_uuid") or ""),
                    "dispatch_id": str(row.get("stream_id") or ""),
                    "stream_id": str(row.get("stream_id") or ""),
                    "stream_seq": int(row.get("stream_seq") or 0),
                    "type": str(row.get("event_type") or ""),
                }
            )
        else:
            materializable.append(row)
    materialized = _envelopes_with_rows(
        authority,
        materializable,
        repair_authority=repair_authority,
        controller_label=controller_label,
        attention_by_id=attention_by_id,
        carrier_errors=observed_errors,
    )
    if carrier_errors is not None:
        carrier_errors.extend(observed_errors)
    else:
        for error in observed_errors:
            _emit_carrier_error(error)
    positions = _cursor_positions_for_shown_rows(rows, materialized)
    return [
        (row, envelope)
        for row, envelope in materialized
        if int(row.get("stream_seq") or 0)
        <= positions.get(str(row.get("stream_id") or ""), 0)
    ]


def _foreign_controller_items(
    items: list[tuple[dict, dict]],
    *,
    controller_label: str,
    lease_nonce: str,
) -> list[tuple[dict, dict]]:
    return [
        (row, envelope)
        for row, envelope in items
        if not envelope_authored_by_controller(
            envelope,
            controller_label=controller_label,
            lease_nonce=lease_nonce,
        )
    ]


def format_envelope_headlines(envelopes: list) -> str:
    """Render unseen envelopes as one line each: FROM, subject, and body size."""
    lines = []
    for env in envelopes:
        if not isinstance(env, dict):
            continue
        payload = env.get("payload")
        payload = payload if isinstance(payload, dict) else {}
        body = payload.get("text")
        size = len(body) if isinstance(body, str) else 0
        lines.append(
            f"{sanitize_display(env.get('dispatch_id', '?'))} "
            f"#{sanitize_display(env.get('seq', '?'))} "
            f"[{sanitize_display(env.get('type', '?'))}] from {envelope_from(env)}: "
            f"{envelope_headline(env)}  ({size}c)"
        )
    return "\n".join(lines)


def _cursor_positions(rows: list[dict] | tuple[dict, ...]) -> dict[str, int]:
    positions: dict[str, int] = {}
    for row in rows:
        stream_id = str(row.get("stream_id") or "")
        if stream_id:
            positions[stream_id] = max(
                positions.get(stream_id, 0), int(row.get("stream_seq") or 0)
            )
    return positions


def _cursor_positions_for_shown_rows(
    rows: list[dict] | tuple[dict, ...],
    shown_items: list[tuple[dict, dict]],
) -> dict[str, int]:
    """Return the shown prefix of each stream, stopping before unsafe rows."""
    shown_rows = {id(row) for row, _envelope in shown_items}
    positions: dict[str, int] = {}
    blocked: set[str] = set()
    for row in sorted(
        rows,
        key=lambda item: (
            str(item.get("stream_id") or ""),
            int(item.get("stream_seq") or 0),
        ),
    ):
        stream_id = str(row.get("stream_id") or "")
        if not stream_id or stream_id in blocked:
            continue
        if (
            id(row) not in shown_rows
            or row.get("listener_status") == "STUCK"
            or row.get("_journal_sequence_repaired")
        ):
            blocked.add(stream_id)
            continue
        positions[stream_id] = max(
            positions.get(stream_id, 0), int(row.get("stream_seq") or 0)
        )
    return positions


def _stuck_carrier_records(
    carrier_errors: list[dict[str, object]],
) -> list[dict[str, object]]:
    return [
        {
            "delivery_id": str(error.get("delivery_id") or ""),
            "dispatch_id": str(error.get("dispatch_id") or ""),
            "stream_id": str(error.get("stream_id") or ""),
            "stream_seq": int(error.get("stream_seq") or 0),
            "type": str(error.get("type") or ""),
            "reason": str(error.get("reason") or error.get("error") or "STUCK"),
        }
        for error in carrier_errors
        if error.get("status") == "STUCK"
    ]


def _pending_behind_stuck_rows(
    rows: list[dict] | tuple[dict, ...],
) -> list[dict[str, object]]:
    stuck_at: dict[str, int] = {}
    for row in rows:
        if row.get("listener_status") != "STUCK":
            continue
        stream_id = str(row.get("stream_id") or "")
        if not stream_id:
            continue
        sequence = int(row.get("stream_seq") or 0)
        stuck_at[stream_id] = min(stuck_at.get(stream_id, sequence), sequence)
    return [
        {
            "id": str(row.get("event_uuid") or ""),
            "stream_id": str(row.get("stream_id") or ""),
            "stream_seq": int(row.get("stream_seq") or 0),
            "type": str(row.get("event_type") or ""),
        }
        for row in sorted(rows, key=lambda item: (str(item.get("stream_id") or ""), int(item.get("stream_seq") or 0)))
        if str(row.get("stream_id") or "") in stuck_at
        and int(row.get("stream_seq") or 0) > stuck_at[str(row.get("stream_id") or "")]
    ]


@dataclass(frozen=True)
class _JournalCursorRead:
    """Covering vs short vs unreadable stay distinct; empty is a real short cursor."""

    readable: bool
    positions: dict[str, int]


def _read_journal_cursor_positions(authority, controller_label: str) -> _JournalCursorRead:
    try:
        status = authority.cursor_status(controller_label)
    except (OSError, TypeError, ValueError):
        return _JournalCursorRead(False, {})
    except RuntimeError as exc:
        import goalflight_journal  # type: ignore

        if isinstance(exc, goalflight_journal.JournalError):
            raise
        return _JournalCursorRead(False, {})
    if status is None or not isinstance(status, dict):
        return _JournalCursorRead(False, {})
    raw = status.get("positions")
    if not isinstance(raw, dict):
        return _JournalCursorRead(False, {})
    try:
        positions = {
            str(stream_id): int(position) for stream_id, position in raw.items()
        }
    except (TypeError, ValueError):
        return _JournalCursorRead(False, {})
    return _JournalCursorRead(True, positions)


def _journal_cursor_positions(authority, controller_label: str) -> dict[str, int]:
    read = _read_journal_cursor_positions(authority, controller_label)
    if not read.readable:
        raise RuntimeError("journal cursor is unreadable")
    return read.positions


def _cursor_covers_claim(
    cursor_positions: Mapping[str, int],
    claim_positions: Mapping[str, int],
) -> bool:
    if not claim_positions:
        return False
    return not any(
        int(cursor_positions.get(stream_id, 0)) < int(high_water)
        for stream_id, high_water in claim_positions.items()
    )


def _acknowledge_pending_report_from_cursor(
    project_root: Path | str,
    *,
    controller_label: str,
    lease_nonce: str,
    cursor_positions: Mapping[str, int],
) -> None:
    try:
        goalflight_wake.acknowledge_pending_report(
            project_root,
            controller_label=controller_label,
            lease_nonce=lease_nonce,
            positions=cursor_positions,
        )
    except (OSError, RuntimeError, ValueError):
        # The journal cursor is authoritative. Sidecar settlement must not
        # turn a committed advance into a lost delivery.
        pass


def _settle_pending_report_if_consumed(
    authority,
    project_root: Path | str,
    *,
    controller_label: str,
    lease_nonce: str,
    claim_positions: Mapping[str, int],
) -> bool | None:
    """Reconcile a claim with the journal cursor.

    True: the cursor covers every claimed stream (sidecar acknowledged).
    False: a remainder is still pending (covered streams are dropped).
    None: the cursor could not be read; retry without failing the waiter.
    """
    read = _read_journal_cursor_positions(authority, controller_label)
    if not read.readable:
        return None
    _acknowledge_pending_report_from_cursor(
        project_root,
        controller_label=controller_label,
        lease_nonce=lease_nonce,
        cursor_positions=read.positions,
    )
    return _cursor_covers_claim(read.positions, claim_positions)


def _cursor_advance_command(
    *,
    project_root: Path | str,
    controller_label: str,
    lease_nonce: str,
    cursor_version: int,
    positions: dict[str, int],
    stream_snapshots: dict[str, str],
) -> str | None:
    """Return the exact per-stream snapshot-bound command, safely shell quoted."""
    if not positions:
        return None
    if stream_snapshots.keys() != positions.keys():
        raise ValueError("cursor positions and stream snapshots must name the same streams")
    argv = [
        sys.executable,
        str(
            goalflight_compat.advertised_script(
                "goalflight_messages.py",
                running_file=__file__,
            )
        ),
        "advance",
        "--project-root",
        str(project_root),
        "--controller-label",
        str(controller_label),
        "--lease-nonce",
        str(lease_nonce),
        "--cursor-version",
        str(cursor_version),
        "--json",
        "--stream-snapshot",
        *(f"{stream}={stream_snapshots[stream]}" for stream in sorted(stream_snapshots)),
        "--position",
        *(f"{stream}={positions[stream]}" for stream in sorted(positions)),
    ]
    return shlex.join(argv)


def _relay_shown_record_path(
    *, project_root: Path | str, controller_label: str, session_id: str | None,
) -> Path:
    """Path for this controller session's most recently displayed relay."""
    identity = json.dumps(
        [str(Path(project_root).resolve()), controller_label, session_id or ""],
        separators=(",", ":"),
    )
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    return goalflight_compat.resolve_state_dir() / "relay-shown" / f"{digest}.json"


def _write_relay_shown_record(path: Path, record: dict[str, object]) -> None:
    _replace_fsync(path, (json.dumps(record, sort_keys=True) + "\n").encode("utf-8"))


def _read_relay_shown_record(path: Path) -> dict[str, object] | None:
    try:
        raw = _read_nofollow_bytes(path)
    except (OSError, MessageError) as exc:
        raise ValueError(f"cannot read last relay display: {exc}") from exc
    if not raw:
        return None
    try:
        record = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("last relay display record is invalid; run relay --new") from exc
    if not isinstance(record, dict):
        raise ValueError("last relay display record is invalid; run relay --new")
    return record


def _prepare_relay_shown_snapshot(
    *,
    project_root: Path,
    controller_label: str,
    lease_nonce: str,
    session_id: str | None,
    cursor_version: int,
    positions: dict[str, int],
    stream_snapshots: dict[str, str],
    visible_items: list[tuple[dict, dict]],
) -> tuple[Path, Path]:
    shown_count = sum(
        1
        for row, _envelope in visible_items
        if str(row.get("stream_id") or "") in positions
        and int(row.get("stream_seq") or 0)
        <= positions[str(row.get("stream_id") or "")]
    )
    path = _relay_shown_record_path(
        project_root=project_root,
        controller_label=controller_label,
        session_id=session_id,
    )
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise MessageError(f"{path}: relay snapshot target is not a regular file")
    temporary_path = path.with_name(
        f".{path.name}.pending-{uuid.uuid4().hex}"
    )
    try:
        _write_relay_shown_record(
            temporary_path,
            {
                "project_root": str(project_root.resolve()),
                "controller_label": controller_label,
                "lease_nonce": lease_nonce,
                "session_id": session_id,
                "cursor_version": cursor_version,
                "positions": positions,
                "stream_snapshots": stream_snapshots,
                "acknowledged_events": shown_count,
            },
        )
    except Exception:
        try:
            temporary_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path, temporary_path


def _discard_relay_shown_snapshot(prepared: tuple[Path, Path] | None) -> None:
    if prepared is None:
        return
    try:
        prepared[1].unlink(missing_ok=True)
    except OSError:
        pass


def _commit_relay_shown_snapshot(
    prepared: tuple[Path, Path],
    *,
    project_root: Path,
    controller_label: str,
    lease_nonce: str,
) -> None:
    path, temporary_path = prepared
    os.replace(temporary_path, path)
    _fsync_directory(path.parent)

    # A relay is made under the current ACTIVE lease. Discard older generations
    # for this project and label so a session cannot leave stale snapshots behind.
    try:
        candidates = list(path.parent.iterdir())
    except OSError:
        return
    for candidate in candidates:
        if candidate.suffix != ".json" or candidate == path:
            continue
        try:
            record = json.loads(_read_nofollow_bytes(candidate))
        except (OSError, MessageError, json.JSONDecodeError, UnicodeDecodeError):
            continue
        if (
            isinstance(record, dict)
            and record.get("project_root") == str(project_root.resolve())
            and record.get("controller_label") == controller_label
            and record.get("lease_nonce") != lease_nonce
        ):
            try:
                candidate.unlink(missing_ok=True)
            except OSError:
                pass
            continue
        if (
            isinstance(record, dict)
            and record.get("controller_label") == controller_label
            and isinstance(record.get("session_id"), (str, type(None)))
            and record.get("lease_nonce")
        ):
            legacy_identity = json.dumps(
                [
                    str(project_root.resolve()),
                    controller_label,
                    record["lease_nonce"],
                    record.get("session_id") or "",
                ],
                separators=(",", ":"),
            )
            legacy_digest = hashlib.sha256(
                legacy_identity.encode("utf-8")
            ).hexdigest()
            if candidate.name == f"{legacy_digest}.json":
                try:
                    candidate.unlink(missing_ok=True)
                except OSError:
                    pass


def _active_controller_labels(authority) -> list[str]:
    """ACTIVE lease labels for this project, in journal roster order."""
    labels: list[str] = []
    seen: set[str] = set()
    for row in authority.lease_records():
        label = str(row.get("label") or "").strip()
        if not label or label in seen:
            continue
        seen.add(label)
        labels.append(label)
    return labels


def _explicit_controller_label() -> str | None:
    """Return only an operator-declared label, never a repo-name guess."""
    label = str(os.environ.get("GOALFLIGHT_CONTROLLER_LABEL") or "").strip()
    return label[:64] or None


def _require_relay_controller_label(
    authority,
    explicit_label: str | None = None,
) -> str:
    """Return the unique mailbox relay may inspect.

    ``--controller-label`` wins, then ``GOALFLIGHT_CONTROLLER_LABEL``. A
    unique ACTIVE lease is the bash-tool fallback (those calls drop the
    session label). Zero or several ACTIVE leases without an explicit match
    are a refusal: drain must never report empty without looking.
    """
    explicit = (
        str(explicit_label or "").strip()[:64]
        or _explicit_controller_label()
    )
    labels = _active_controller_labels(authority)
    roster = ", ".join(labels) if labels else "(none)"
    if explicit:
        if explicit in labels:
            return explicit
        raise MessageError(
            f"controller label {explicit!r} is not among ACTIVE leases: {roster}"
        )
    if len(labels) == 1:
        return labels[0]
    if not labels:
        raise MessageError(
            "no ACTIVE controller lease; pass --controller-label or set "
            "GOALFLIGHT_CONTROLLER_LABEL"
        )
    raise MessageError(
        f"ambiguous ACTIVE controller leases: {roster}; "
        "pass --controller-label or set GOALFLIGHT_CONTROLLER_LABEL"
    )


def cmd_relay(args: argparse.Namespace) -> int:
    """Peek at journal-pending assignments, optionally draining that snapshot."""
    drain = bool(getattr(args, "drain", False))
    summary_only = bool(getattr(args, "summary_only", False))
    since_text = str(getattr(args, "since", None) or "").strip()
    project_root = getattr(args, "project_root", None) or _current_project_root()
    if project_root is None:
        detail = "project root is unavailable; pass --project-root or run from the project checkout"
        if drain:
            emit_not_recorded(
                detail,
                "python3 scripts/goalflight_messages.py relay --project-root PROJECT --new --json",
            )
        else:
            print(f"relay: {detail}", file=sys.stderr)
        return 2
    try:
        import goalflight_journal  # type: ignore
        import goalflight_session_status as sessions  # type: ignore
        import goalflight_task  # type: ignore

        if drain and (summary_only or since_text):
            raise MessageError("--drain cannot be combined with --summary-only or --since")
        since = _parse_since_timestamp(since_text) if since_text else None
        root = goalflight_task.resolve_project_root(str(project_root))
        if drain:
            authority = goalflight_journal.Journal(root)
        else:
            authority = goalflight_journal.Journal.open_reader(root)
        try:
            controller_label = _require_relay_controller_label(
                authority,
                getattr(args, "controller_label", None),
            )
        except MessageError:
            declared_label = (
                str(getattr(args, "controller_label", None) or "").strip()
                or _explicit_controller_label()
            )
            if declared_label:
                raise MessageError(_no_active_lease_reconnect(declared_label, root))
            raise
        lease = authority.active_lease(controller_label)
        if lease is None:
            raise MessageError(_no_active_lease_reconnect(controller_label, root))
        try:
            renew_deadline = dt.datetime.fromisoformat(
                str(lease.renew_deadline_at).replace("Z", "+00:00")
            )
            if renew_deadline.tzinfo is None:
                renew_deadline = renew_deadline.replace(tzinfo=dt.timezone.utc)
            stale = renew_deadline <= dt.datetime.now(dt.timezone.utc)
        except (AttributeError, TypeError, ValueError):
            stale = False
        principal = lease.principal if isinstance(lease.principal, dict) else {}
        has_local_identity = (
            isinstance(principal.get("pid"), int)
            and isinstance(principal.get("start_token"), str)
            and principal.get("hostname") == socket.gethostname()
        )
        holder_alive = None
        if has_local_identity:
            try:
                holder_alive = goalflight_wake.lease_holder_alive(
                    root,
                    controller_label=controller_label,
                    lease_nonce=lease.nonce,
                )
            except (OSError, RuntimeError, ValueError):
                pass
        if stale or holder_alive is False:
            raise MessageError(
                _no_active_lease_reconnect(controller_label, root, takeover=True)
            )
        if drain:
            renewed = authority.renew_active_lease(
                controller_label,
                nonce=lease.nonce,
                generation=lease.generation,
            )
            if not renewed.committed or renewed.value is None:
                raise MessageError(
                    "controller lease heartbeat could not be renewed before drain: "
                    f"{renewed.reason or renewed.disposition.value}"
                )
            lease = renewed.value
        peek = authority.cursor_peek(controller_label, nonce=lease.nonce, limit=1000)
        rows = list(peek.items)
        carrier_errors: list[dict[str, object]] = []
        items_with_rows = _deliverable_rows(
            authority,
            rows,
            controller_label=controller_label,
            carrier_errors=carrier_errors,
        )
        if since is not None:
            items_with_rows = [
                (row, envelope)
                for row, envelope in items_with_rows
                if _envelope_at_or_after(envelope, since)
            ]
        if drain:
            items_with_rows = order_drain_items(items_with_rows)
        envelopes = [envelope for _row, envelope in items_with_rows]
        visible_items = _foreign_controller_items(
            items_with_rows,
            controller_label=controller_label,
            lease_nonce=lease.nonce,
        )
        visible_envelopes = [envelope for _row, envelope in visible_items]
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
        MessageError,
        ValueError,
    ) as exc:
        if drain:
            emit_not_recorded(exc, f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json")
        else:
            print(f"relay: {exc}", file=sys.stderr)
        return 2
    if not drain:
        for error in carrier_errors:
            _emit_carrier_error(error)
    shown_items = items_with_rows if drain else visible_items
    positions = _cursor_positions_for_shown_rows(
        rows,
        shown_items,
    )
    if not drain:
        visible_items = [
            (row, envelope)
            for row, envelope in visible_items
            if int(row.get("stream_seq") or 0)
            <= positions.get(str(row.get("stream_id") or ""), 0)
        ]
        visible_envelopes = [envelope for _row, envelope in visible_items]
        shown_items = visible_items
    stuck_records = _stuck_carrier_records(carrier_errors)
    pending_behind_stuck = _pending_behind_stuck_rows(rows)
    if drain:
        items_with_rows = [
            (row, envelope)
            for row, envelope in items_with_rows
            if int(row.get("stream_seq") or 0)
            <= positions.get(str(row.get("stream_id") or ""), 0)
        ]
        envelopes = [envelope for _row, envelope in items_with_rows]
    position_snapshots = _cursor_snapshots_for_rows(rows, positions)
    # --summary-only/--since are diagnostic: they must not look like a drain
    # recipe for a filtered subset, which would skip unshown mail.
    if summary_only or since_text:
        advance_command = None
    else:
        advance_command = _cursor_advance_command(
            project_root=root,
            controller_label=controller_label,
            lease_nonce=lease.nonce,
            cursor_version=peek.cursor_version,
            positions=positions,
            stream_snapshots=position_snapshots,
        )
    if drain:
        if not positions:
            if items_with_rows or carrier_errors:
                if getattr(args, "json", False):
                    payload = {
                        "controller_label": controller_label,
                        "cursor_version": peek.cursor_version,
                        "drained": 0,
                        "items": [],
                        "status": "blocked",
                        "stuck": stuck_records,
                        "pending_behind_stuck": pending_behind_stuck,
                    }
                    if carrier_errors:
                        payload["carrier_errors"] = carrier_errors
                    print(json.dumps(payload, sort_keys=True))
                else:
                    for row, envelope in items_with_rows:
                        print(format_receipt_headline(row, envelope), flush=True)
                        if getattr(args, "bodies", False):
                            payload = envelope.get("payload")
                            payload = payload if isinstance(payload, dict) else {}
                            body = payload.get("text")
                            if isinstance(body, str) and body:
                                print(body, flush=True)
                emit_not_recorded(
                    "unresolved mail remains; no safe cursor advance was possible"
                    + (
                        "; " + "; ".join(str(error.get("reason") or "carrier error") for error in carrier_errors)
                        if carrier_errors else ""
                    ),
                    f"python3 scripts/goalflight_messages.py relay --project-root {root} --new --json",
                )
                emit_listener_activity_signal(
                    project_root=root, controller_label=controller_label
                )
                return 3
            if getattr(args, "json", False):
                print(
                    json.dumps(
                        {
                            "controller_label": controller_label,
                            "cursor_version": peek.cursor_version,
                            "drained": 0,
                            "items": [],
                            "status": "no_mail",
                            "stuck": stuck_records,
                            "pending_behind_stuck": pending_behind_stuck,
                            **({"carrier_errors": carrier_errors} if carrier_errors else {}),
                        },
                        sort_keys=True,
                    )
                )
            else:
                print("no mail")
            emit_listener_activity_signal(
                project_root=root, controller_label=controller_label
            )
            return 0
        if not getattr(args, "json", False):
            # Visibility precedes receipt: if this process dies during the CAS,
            # the controller has still seen every item it attempted to settle.
            # `--bodies` is printed here, not after the advance, so a lost CAS
            # does not hide the text the cursor is about to skip.
            for row, envelope in items_with_rows:
                print(format_receipt_headline(row, envelope), flush=True)
                if getattr(args, "bodies", False):
                    payload = envelope.get("payload")
                    payload = payload if isinstance(payload, dict) else {}
                    body = payload.get("text")
                    if isinstance(body, str) and body:
                        print(body, flush=True)
        try:
            advanced = authority.advance_cursor(
                controller_label,
                nonce=lease.nonce,
                expected_cursor_version=peek.cursor_version,
                expected_stream_snapshots=position_snapshots,
                advances=positions,
                actor=f"controller:{os.getpid()}:relay-drain",
            )
        except goalflight_journal.CASMismatch as exc:
            advanced = None
            conflict_reason = str(exc)
        except goalflight_journal.JournalUpgradeRequired:
            raise
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ) as exc:
            if drain:
                emit_not_recorded(exc, f"python3 scripts/goalflight_messages.py relay --project-root {root} --new --json")
            else:
                print(f"relay: {exc}", file=sys.stderr)
            return 2
        except goalflight_journal.JournalError:
            raise
        else:
            conflict_reason = advanced.reason if not advanced.committed else None
        if advanced is None or not advanced.committed or advanced.value is None:
            if getattr(args, "json", False):
                print(
                    json.dumps(
                        {
                            "drained": 0,
                            "error": sanitize_display(
                                conflict_reason or "cursor CAS lost",
                                limit=240,
                            ),
                            "next": "retry relay --drain",
                            "status": "conflict",
                            "carrier_errors": carrier_errors,
                            "stuck": stuck_records,
                            "pending_behind_stuck": pending_behind_stuck,
                        },
                        sort_keys=True,
                    )
                )
            else:
                print("drain conflict · retry relay --drain", file=sys.stderr)
            emit_listener_activity_signal(
                project_root=root, controller_label=controller_label
            )
            return 3
        committed_positions = advanced.value.get("advances", positions)
        committed_positions = (
            committed_positions if isinstance(committed_positions, dict) else positions
        )
        items_with_rows = [
            (row, envelope)
            for row, envelope in items_with_rows
            if int(row.get("stream_seq") or 0)
            <= committed_positions.get(str(row.get("stream_id") or ""), 0)
        ]
        envelopes = [envelope for _row, envelope in items_with_rows]
        stuck_records = list(advanced.value.get("stuck") or stuck_records)
        pending_behind_stuck = list(
            advanced.value.get("pending_behind_stuck") or pending_behind_stuck
        )
        try:
            _acknowledge_pending_report_from_cursor(
                root,
                controller_label=controller_label,
                lease_nonce=lease.nonce,
                cursor_positions=_journal_cursor_positions(
                    authority, controller_label
                ),
            )
        except (OSError, RuntimeError, ValueError):
            # The cursor commit is authoritative. A stale claim may duplicate a
            # report, but acknowledgement cleanup must not turn success into loss.
            pass
        for error in carrier_errors:
            _emit_carrier_error(error)
        previous_version = int(advanced.value["previous_cursor_version"])
        cursor_version = int(advanced.value["cursor_version"])
        if getattr(args, "json", False):
            payload = {
                "controller_label": controller_label,
                "cursor_version": cursor_version,
                "drained": len(envelopes),
                "items": envelopes,
                "previous_cursor_version": previous_version,
                "status": "drained",
                "stuck": stuck_records,
                "pending_behind_stuck": pending_behind_stuck,
            }
            if carrier_errors:
                payload["carrier_errors"] = carrier_errors
            print(json.dumps(payload, sort_keys=True))
        else:
            print(
                f"drained {len(envelopes)} · cursor "
                f"{previous_version}->{cursor_version}"
            )
        emit_listener_activity_signal(
            project_root=root, controller_label=controller_label
        )
        return 0
    counts: dict[str, int] = {}
    for envelope in visible_envelopes:
        dispatch_id = str(envelope.get("dispatch_id") or "unknown")
        counts[dispatch_id] = counts.get(dispatch_id, 0) + 1
    if getattr(args, "json", False):
        payload = {
            "controller_label": controller_label,
            "registry_generation": peek.registry_generation,
            "cursor_version": peek.cursor_version,
            "positions": positions,
            "stream_snapshots": position_snapshots,
            "advance_command": advance_command,
            "stuck": stuck_records,
            "pending_behind_stuck": pending_behind_stuck,
        }
        if carrier_errors:
            payload["carrier_errors"] = carrier_errors
        if summary_only:
            payload["counts"] = counts
            seen: dict[str, dict[str, object]] = {}
            summary_rows: list[dict[str, object]] = []
            for row, envelope in visible_items:
                stream_id = str(
                    envelope.get("dispatch_id") or row.get("stream_id") or "unknown"
                )
                bucket = seen.get(stream_id)
                if bucket is None:
                    bucket = {
                        "dispatch_id": stream_id,
                        "count": 0,
                        "headline": envelope_headline(envelope),
                    }
                    seen[stream_id] = bucket
                    summary_rows.append(bucket)
                bucket["count"] = int(bucket["count"]) + 1
            payload["summary"] = summary_rows
        else:
            payload["items"] = visible_envelopes
        output = json.dumps(payload, sort_keys=True) + "\n"
    else:
        output_parts: list[str] = []
        if summary_only:
            summary = format_stream_summaries(visible_items)
            if summary:
                output_parts.append(summary + "\n")
        elif getattr(args, "bodies", False):
            output_parts.append(json.dumps(visible_envelopes) + "\n")
        else:
            headlines = format_envelope_headlines(visible_envelopes)
            if headlines:
                output_parts.append(headlines + "\n")
                output_parts.append("bodies: re-run with --bodies\n")
        output_parts.append(format_pending_counts(counts) + "\n")
        output = "".join(output_parts)

    prepared_snapshot = None
    if not summary_only and not since_text:
        try:
            prepared_snapshot = _prepare_relay_shown_snapshot(
                project_root=root,
                controller_label=controller_label,
                lease_nonce=lease.nonce,
                session_id=sessions.resolve_controller_session_id(),
                cursor_version=peek.cursor_version,
                positions=positions,
                stream_snapshots=position_snapshots,
                visible_items=visible_items,
            )
        except (OSError, MessageError, ValueError) as exc:
            print(f"relay: could not save displayed snapshot: {exc}", file=sys.stderr)
            return 2

    try:
        sys.stdout.write(output)
        sys.stdout.flush()
    except OSError:
        _discard_relay_shown_snapshot(prepared_snapshot)
        return 2
    if prepared_snapshot is not None:
        try:
            _commit_relay_shown_snapshot(
                prepared_snapshot,
                controller_label=controller_label,
                lease_nonce=lease.nonce,
                project_root=root,
            )
        except (OSError, MessageError, ValueError) as exc:
            print(f"relay: could not save displayed snapshot: {exc}", file=sys.stderr)
            return 2
        finally:
            _discard_relay_shown_snapshot(prepared_snapshot)
    emit_listener_activity_signal(
        project_root=root, controller_label=controller_label
    )
    return 0


def _parse_cursor_positions(
    values: list[str] | list[list[str]] | None,
    *,
    allow_zero: bool = False,
) -> dict[str, int]:
    advances: dict[str, int] = {}
    for group in values or []:
        members = [group] if isinstance(group, str) else group
        if not isinstance(members, (list, tuple)):
            raise ValueError("cursor positions must be STREAM=SEQ values")
        for raw in members:
            stream, separator, position_text = str(raw).rpartition("=")
            stream = stream.strip()
            if not separator or not stream:
                raise ValueError("cursor position must use STREAM=SEQ")
            try:
                position = int(position_text)
            except ValueError as exc:
                raise ValueError("cursor position sequence must be an integer") from exc
            if position < 0 or (position == 0 and not allow_zero):
                if allow_zero:
                    raise ValueError("cursor position sequence must be non-negative")
                raise ValueError("cursor position sequence must be positive")
            advances[stream] = max(advances.get(stream, 0), position)
    if not advances:
        raise ValueError("at least one --position STREAM=SEQ is required")
    return advances


_ACKED_PEEK_LIMIT = 500


def _acked_positions(rows, shown_items) -> dict[str, int]:
    """Highest contiguous sequence actually materialized for each stream."""
    valid_rows = []
    for row in rows:
        value = row.get("stream_seq") if isinstance(row, dict) else None
        if (
            isinstance(value, bool)
            or value is None
            or not isinstance(value, (int, str))
            or (isinstance(value, str) and not value.isdecimal())
        ):
            continue
        try:
            sequence = int(value)
        except (TypeError, ValueError):
            continue
        if sequence < 1:
            continue
        valid_rows.append(row)
    valid_ids = {id(row) for row in valid_rows}
    valid_shown = [
        (row, envelope)
        for row, envelope in shown_items
        if id(row) in valid_ids
    ]
    return _cursor_positions_for_shown_rows(valid_rows, valid_shown)


def _cursor_snapshots_for_rows(rows, positions) -> dict[str, str]:
    """Hash each stream only through its selected, materialized prefix."""
    import goalflight_journal  # type: ignore

    snapshots: dict[str, str] = {}
    for stream_id, position in positions.items():
        selected = [
            row
            for row in rows
            if str(row.get("stream_id") or "") == str(stream_id)
            and int(row.get("stream_seq") or 0) <= int(position)
        ]
        snapshots[str(stream_id)] = goalflight_journal.Journal._cursor_snapshot_token(
            selected
        )
    return snapshots


def _advance_cursor_through_safe_prefix(
    authority,
    label: str,
    *,
    mode: str,
    actor: str,
    nonce: str | None = None,
    expected_cursor_version: int | None = None,
    expected_stream_snapshots: Mapping[str, str] | None = None,
    advances: Mapping[str, int] | None = None,
    allow_no_lease: bool = False,
    positions: Mapping[str, int] | None = None,
    repair: Mapping[str, object] | None = None,
) -> object:
    """Clamp every cursor write to the readable, shown prefix per stream."""
    import goalflight_journal  # type: ignore

    def cas_lost(reason: str):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.CAS_LOST,
            attempts=0,
            reason=reason,
        )

    if mode not in {"advance", "set", "repair"}:
        raise ValueError("cursor update mode is invalid")
    if mode == "repair":
        if not isinstance(repair, Mapping):
            raise ValueError("delivery sequence repair is invalid")
        with authority._cursor_write_scope():
            return authority._repair_delivery_event_sequence(**dict(repair))
    if mode == "advance":
        if nonce is None and not allow_no_lease:
            raise ValueError("cursor lease nonce must be a bounded identity token")
        live_lease = authority.active_lease(label)
        if allow_no_lease:
            if live_lease is not None:
                return cas_lost(
                    "cursor CAS lost: an active lease exists for this label"
                )
        elif live_lease is None:
            return cas_lost(
                "cursor CAS lost: no active lease exists"
            )
        elif nonce is None or live_lease.nonce != nonce:
            return cas_lost(
                "cursor CAS lost: lease generation changed"
            )
        if not isinstance(advances, Mapping) or not advances:
            raise ValueError("cursor advances are empty or invalid")
        requested: dict[str, int] | None = {}
        for stream, position in advances.items():
            resolved = authority._identity_token(stream, label="cursor stream")
            if not isinstance(position, int) or isinstance(position, bool) or position < 1:
                raise ValueError("cursor position is invalid")
            requested[resolved] = position
        supplied_snapshots = expected_stream_snapshots or {}
        if not isinstance(supplied_snapshots, Mapping) or supplied_snapshots.keys() != requested.keys():
            raise ValueError("cursor advances and stream snapshots must name the same streams")
    else:
        if positions is None:
            requested = None
        else:
            if not isinstance(positions, Mapping) or not positions:
                raise ValueError("cursor positions are empty or invalid")
            requested = {}
            for stream, position in positions.items():
                resolved = authority._identity_token(stream, label="cursor stream")
                if not isinstance(position, int) or isinstance(position, bool) or position < 0:
                    raise ValueError("cursor position must be a non-negative integer")
                requested[resolved] = position
        supplied_snapshots = {}

    current_positions, rows = authority._cursor_rows_for_safe_advance(
        label,
        positions=requested,
    )
    carrier_errors: list[dict[str, object]] = []
    shown_items = _deliverable_rows(
        authority,
        rows,
        repair_authority=authority,
        controller_label=label,
        carrier_errors=carrier_errors,
    )
    safe_positions = _cursor_positions_for_shown_rows(rows, shown_items)
    stuck_records = _stuck_carrier_records(carrier_errors)
    pending_behind_stuck = _pending_behind_stuck_rows(rows)
    stuck_streams = {str(item.get("stream_id") or "") for item in stuck_records}

    if mode == "set" and requested is None:
        requested = _cursor_positions(rows)

    assert requested is not None
    selected: dict[str, int] = {}
    selected_snapshots: dict[str, str] = {}
    clamped: dict[str, int] = {}
    if mode == "advance":
        if (
            not isinstance(expected_cursor_version, int)
            or isinstance(expected_cursor_version, bool)
            or expected_cursor_version < 0
        ):
            raise ValueError("expected cursor version must be a non-negative integer")
        for stream_id, target in requested.items():
            expected = supplied_snapshots[stream_id]
            request_snapshot = _cursor_snapshots_for_rows(
                rows, {stream_id: target}
            )[stream_id]
            if expected != request_snapshot:
                return cas_lost(
                    f"cursor CAS lost: unseen position changed the selected prefix at "
                    f"{stream_id}={target}"
                )
            safe = safe_positions.get(stream_id, 0)
            current = current_positions.get(stream_id, 0)
            position = min(target, safe)
            if position <= current:
                clamped[stream_id] = current
                continue
            if position < target and stream_id not in stuck_streams:
                clamped[stream_id] = position
                continue
            selected[stream_id] = position
            if position < target:
                clamped[stream_id] = position
            selected_snapshots[stream_id] = _cursor_snapshots_for_rows(
                rows, {stream_id: position}
            )[stream_id]
        if not selected:
            detail = _stuck_ack_detail(carrier_errors)
            reason = "cursor advance refused: no safe materialized prefix"
            if not detail:
                detail = "requested rows were missing or outside the materialized prefix"
            if detail:
                reason += f"; {detail}"
            value = {
                "advances": {},
                "stuck": stuck_records,
                "pending_behind_stuck": pending_behind_stuck,
                "clamped": clamped,
            }
            return goalflight_journal.WriteResult(
                goalflight_journal.WriteDisposition.CAS_LOST,
                value=value,
                attempts=0,
                reason=reason,
            )
        with authority._cursor_write_scope():
            result = authority._advance_cursor_raw(
                label,
                nonce=nonce,
                expected_cursor_version=expected_cursor_version,
                expected_stream_snapshots=selected_snapshots,
                advances=selected,
                actor=actor,
                allow_no_lease=allow_no_lease,
            )
    else:
        for stream_id, target in requested.items():
            current = current_positions.get(stream_id, 0)
            if target <= current:
                selected[stream_id] = target
                continue
            position = min(target, safe_positions.get(stream_id, 0))
            if position <= current:
                clamped[stream_id] = current
                continue
            if position < target and stream_id not in stuck_streams:
                clamped[stream_id] = position
                continue
            selected[stream_id] = position
            if position < target:
                clamped[stream_id] = position
            selected_snapshots[stream_id] = _cursor_snapshots_for_rows(
                rows, {stream_id: position}
            )[stream_id]
        if requested and not selected:
            detail = _stuck_ack_detail(carrier_errors)
            reason = "cursor set refused: no safe materialized prefix"
            if detail:
                reason += f"; {detail}"
            return goalflight_journal.WriteResult(
                goalflight_journal.WriteDisposition.CAS_LOST,
                value={
                    "advances": {},
                    "stuck": stuck_records,
                    "pending_behind_stuck": pending_behind_stuck,
                    "clamped": clamped,
                },
                attempts=0,
                reason=reason,
            )
        with authority._cursor_write_scope():
            result = authority._set_cursor_raw(
                label,
                positions=selected,
                expected_stream_snapshots=selected_snapshots,
                actor=actor,
            )

    value = dict(result.value) if isinstance(result.value, dict) else {}
    value.update(
        {
            "advances": selected,
            "stuck": stuck_records,
            "pending_behind_stuck": pending_behind_stuck,
            "acknowledged_events": sum(
                1
                for row in rows
                if str(row.get("stream_id") or "") in selected
                and int(row.get("stream_seq") or 0)
                <= selected[str(row.get("stream_id") or "")]
            ),
        }
    )
    if clamped:
        value["clamped"] = clamped
    return goalflight_journal.WriteResult(
        result.disposition,
        value=value,
        attempts=result.attempts,
        reason=result.reason,
    )


def _materialized_ack_positions(project_root, peek):
    import goalflight_journal  # type: ignore

    errors: list[dict[str, object]] = []
    authority = goalflight_journal.Journal.open_reader(project_root)
    rows = list(peek.items or [])
    shown_items = _deliverable_rows(
        authority,
        rows,
        controller_label=peek.controller_label if hasattr(peek, "controller_label") else None,
        carrier_errors=errors,
    )
    return _acked_positions(rows, shown_items), errors


def _stuck_ack_detail(errors: list[dict[str, object]]) -> str:
    return "; ".join(
        f"STUCK: {error.get('reason') or error.get('error') or 'carrier row unreadable'}"
        for error in errors
        if error.get("status") == "STUCK"
    )


def _parse_cursor_stream_snapshots(
    values: list[str] | list[list[str]] | None,
) -> dict[str, str]:
    snapshots: dict[str, str] = {}
    for group in values or []:
        members = [group] if isinstance(group, str) else group
        if not isinstance(members, (list, tuple)):
            raise ValueError("cursor stream snapshots must be STREAM=TOKEN values")
        for raw in members:
            stream, separator, snapshot = str(raw).rpartition("=")
            stream = stream.strip()
            snapshot = snapshot.strip()
            if not separator or not stream or re.fullmatch(r"[0-9a-f]{64}", snapshot) is None:
                raise ValueError("cursor stream snapshot must use STREAM=64_HEX_TOKEN")
            snapshots[stream] = snapshot
    if not snapshots:
        raise ValueError("at least one --stream-snapshot STREAM=TOKEN is required")
    return snapshots


def _no_active_lease_reconnect(
    label: str, project_root: Path | str, *, takeover: bool = False
) -> str:
    """Give startup guidance for an absent lease or reclaim for a dead one."""
    argv = [
        "python3",
        str(goalflight_compat.advertised_script("goalflight_session_status.py")),
        "--controller-startup",
    ]
    if takeover:
        argv.append("--takeover")
    argv.extend(
        [
            "--controller-pid-from-ancestry",
            "--session-label",
            label,
            "--project-root",
            str(project_root),
        ]
    )
    command = shlex.join(argv)
    if takeover:
        return f"controller lease for {label} is dead or stale; reclaim with: {command}"
    return f"no active lease for {label}; reconnect as: {command}"


def cmd_advance_cursor(args: argparse.Namespace) -> int:
    """Advance the server cursor by CAS to validated journal positions."""
    import goalflight_journal  # type: ignore
    import goalflight_session_status as sessions  # type: ignore
    import goalflight_task  # type: ignore

    project_root = goalflight_task.resolve_project_root(
        args.project_root or str(Path.cwd())
    )
    label = str(
        args.controller_label
        or sessions.resolve_controller_label(project_root=project_root)
        or ""
    ).strip()
    nonce = str(
        args.lease_nonce
        or os.environ.get("GOALFLIGHT_CONTROLLER_LEASE_NONCE")
        or ""
    ).strip() or None
    session_id = sessions.resolve_controller_session_id()
    orphaned = bool(getattr(args, "orphaned_label", False))
    acked = bool(getattr(args, "acked", False))
    to_latest = str(getattr(args, "to_latest", None) or "").strip() or None
    acknowledged_events = 0
    pending_events = 0
    relay_command = shlex.join(
        [
            "python3",
            str(goalflight_compat.advertised_script("goalflight_messages.py", running_file=__file__)),
            "relay",
            "--project-root",
            str(project_root),
            "--controller-label",
            label,
            "--new",
            "--json",
        ]
    )
    try:
        if not label:
            raise ValueError("active controller label is required")
        if to_latest and (acked or orphaned):
            raise ValueError("--to-latest cannot be combined with --acked or --orphaned-label")
        if orphaned and acked:
            raise ValueError(
                "--acked is refused with --orphaned-label; name every stream "
                "explicitly via --position STREAM=SEQ so nothing is skipped implicitly"
            )
        if orphaned and args.lease_nonce:
            raise ValueError("--orphaned-label cannot be combined with --lease-nonce")
        if orphaned:
            # A session holds one lease. Env nonce from another label must not
            # bind this write; the opt-in is the authority, not a nonce.
            nonce = None
            live = goalflight_journal.Journal.open_reader(project_root).active_lease(
                label
            )
            if live is not None:
                raise ValueError(
                    f"--orphaned-label is refused because {label} has an active lease"
                )
        elif nonce is None:
            lease = goalflight_journal.Journal.open_reader(project_root).active_lease(
                label
            )
            if lease is None:
                prior_leases = goalflight_journal.Journal.open_reader(
                    project_root
                ).lease_records(include_ended=True)
                had_prior_lease = any(
                    str(record.get("label") or "") == label for record in prior_leases
                )
                raise ValueError(
                    _no_active_lease_reconnect(
                        label, project_root, takeover=had_prior_lease
                    )
                )
            nonce = lease.nonce
        if to_latest:
            if args.position or args.stream_snapshot or args.cursor_version is not None:
                raise ValueError(
                    "--to-latest derives cursor-version, stream-snapshot and position; "
                    "pass it without those options"
                )
            peek = controller_cursor_peek(
                project_root=project_root,
                controller_label=label,
                lease_nonce=nonce,
                limit=_ACKED_PEEK_LIMIT,
                complete_addressed_streams=True,
            )
            safe_positions, carrier_errors = _materialized_ack_positions(
                project_root,
                peek,
            )
            position = safe_positions.get(to_latest)
            snapshot = _cursor_snapshots_for_rows(
                peek.items,
                {to_latest: position} if position is not None else {},
            ).get(to_latest)
            if position is None or snapshot is None:
                stuck_detail = _stuck_ack_detail(carrier_errors)
                raise ValueError(
                    f"stream {to_latest!r} has no latest deliverable snapshot"
                    + (f"; {stuck_detail}" if stuck_detail else "")
                )
            advances = {to_latest: position}
            stream_snapshots = {to_latest: snapshot}
            args.cursor_version = peek.cursor_version
            acknowledged_events = sum(
                1
                for item in peek.items
                if str(item.get("stream_id") or "") == to_latest
                and int(item.get("stream_seq") or 0) <= position
            )
        elif acked:
            if args.position or args.stream_snapshot or args.cursor_version is not None:
                raise ValueError(
                    "--acked derives cursor-version, stream-snapshot and position "
                    "itself; pass it alone"
                )
            if nonce is not None:
                active = goalflight_journal.Journal.open_reader(
                    project_root
                ).active_lease(label)
                if active is None or active.nonce != nonce:
                    raise ValueError("lease generation changed or is no longer active")
            if not session_id:
                raise ValueError(
                    "--acked requires GOALFLIGHT_CONTROLLER_SESSION_ID; "
                    f"run {relay_command} and use its advance_command"
                )
            shown_path = _relay_shown_record_path(
                project_root=project_root,
                controller_label=label,
                session_id=session_id,
            )
            shown = _read_relay_shown_record(shown_path)
            if shown is None:
                raise ValueError(
                    "no relay display recorded; "
                    f"run {relay_command} and use its advance_command"
                )
            if (
                shown.get("controller_label") != label
                or shown.get("lease_nonce") != nonce
                or shown.get("session_id") != session_id
            ):
                raise ValueError(
                    f"no relay display recorded for this controller session; run {relay_command}"
                )
            raw_positions = shown.get("positions")
            raw_snapshots = shown.get("stream_snapshots")
            if not isinstance(raw_positions, dict) or not isinstance(raw_snapshots, dict):
                raise ValueError("last relay display record is invalid; run relay --new")
            advances = {str(stream): int(position) for stream, position in raw_positions.items()}
            stream_snapshots = {str(stream): str(token) for stream, token in raw_snapshots.items()}
            if advances.keys() != stream_snapshots.keys():
                raise ValueError("last relay display record is invalid; run relay --new")
            args.cursor_version = int(shown["cursor_version"])
            acknowledged_events = int(shown.get("acknowledged_events", 0))
            if not advances:
                pending = controller_cursor_peek(
                    project_root=project_root,
                    controller_label=label,
                    lease_nonce=nonce,
                    limit=10_000,
                )
                pending_events = len(pending.items)
                summary = {
                    "advanced": {},
                    "acknowledged_events": 0,
                    "pending_events": pending_events,
                    "relay_command": relay_command,
                    "reason": "nothing shown to acknowledge",
                }
                print(json.dumps(summary, sort_keys=True) if args.json else (
                    f"acknowledged 0 events; {pending_events} remain pending · see: {relay_command}"
                ))
                return 0
        else:
            if args.cursor_version is None:
                raise ValueError(
                    "--cursor-version is required (or pass --acked to derive it)"
                )
            advances = _parse_cursor_positions(args.position)
            stream_snapshots = _parse_cursor_stream_snapshots(args.stream_snapshot)
            if not orphaned:
                try:
                    before = controller_cursor_peek(
                        project_root=project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                        limit=10_000,
                    )
                except (
                    goalflight_journal.JournalBusy,
                    goalflight_journal.JournalDisappeared,
                    goalflight_journal.JournalIOError,
                    goalflight_journal.CASMismatch,
                ):
                    # Explicit CAS validation below remains authoritative.
                    before = None
                if before is not None:
                    acknowledged_events = sum(
                        1
                        for item in before.items
                        if int(item.get("stream_seq") or 0)
                        <= advances.get(str(item.get("stream_id") or ""), 0)
                    )
        result = goalflight_journal.Journal(project_root).advance_cursor(
            label,
            nonce=nonce,
            expected_cursor_version=args.cursor_version,
            expected_stream_snapshots=stream_snapshots,
            advances=advances,
            actor=(
                f"operator:{os.getpid()}:orphaned-label"
                if orphaned
                else f"controller:{os.getpid()}"
            ),
            allow_no_lease=orphaned,
        )
    except goalflight_journal.JournalUpgradeRequired:
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        emit_not_recorded(exc, f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json")
        return 2
    except goalflight_journal.JournalError:
        raise
    except ValueError as exc:
        emit_not_recorded(exc, f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json")
        return 2
    if not result.committed or result.value is None:
        emit_not_recorded(
            result.reason or "cursor CAS lost",
            f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json",
        )
        return 3
    acknowledged_events = int(
        result.value.get("acknowledged_events", acknowledged_events)
    )
    if result.value.get("clamped") and not args.json:
        detail = "; ".join(
            f"STUCK {item.get('stream_id')}={item.get('stream_seq')}: "
            f"{item.get('reason') or 'carrier unreadable'}"
            for item in result.value.get("stuck", [])
        )
        print(
            "cursor clamped to the safe prefix"
            + (f"; {detail}" if detail else ""),
            file=sys.stderr,
        )
    try:
        if nonce is not None:
            _acknowledge_pending_report_from_cursor(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
                cursor_positions=_journal_cursor_positions(
                    goalflight_journal.Journal.open_reader(project_root),
                    label,
                ),
            )
    except (OSError, RuntimeError, ValueError):
        # The cursor already committed; preserving a provisional claim can
        # duplicate a report but cannot revoke the acknowledged delivery.
        pass
    if not orphaned:
        try:
            pending = controller_cursor_peek(
                project_root=project_root,
                controller_label=label,
                lease_nonce=nonce,
                limit=10_000,
            )
            pending_events = len(pending.items)
        except (OSError, RuntimeError, ValueError, goalflight_journal.CASMismatch):
            pending_events = 0
    if orphaned:
        if args.json:
            print(json.dumps(result.value, sort_keys=True))
        else:
            print(
                f"cursor advanced {result.value['previous_cursor_version']}"
                f"->{result.value['cursor_version']}"
            )
    elif args.json:
        result_value = dict(result.value)
        result_value.update(
            {
                "acknowledged_events": acknowledged_events,
                "pending_events": pending_events,
                "relay_command": relay_command,
            }
        )
        print(json.dumps(result_value, sort_keys=True))
    else:
        print(
            f"cursor advanced {result.value['previous_cursor_version']}"
            f"->{result.value['cursor_version']}; acknowledged {acknowledged_events} events; "
            f"{pending_events} remain pending · see: {relay_command}"
        )
    return 0


def cmd_set_cursor(args: argparse.Namespace) -> int:
    """Write an owner's bookmark without a lease, version, or range token."""
    import goalflight_journal  # type: ignore
    import goalflight_session_status as sessions  # type: ignore
    import goalflight_task  # type: ignore

    project_root = goalflight_task.resolve_project_root(
        args.project_root or str(Path.cwd())
    )
    label = str(
        args.controller_label
        or sessions.resolve_controller_label(project_root=project_root)
        or ""
    ).strip()
    try:
        if not label:
            raise ValueError("controller label is required")
        positions = None if args.drain else _parse_cursor_positions(args.position, allow_zero=True)
        result = goalflight_journal.Journal(project_root).set_cursor(
            label, positions=positions, actor=f"controller:{os.getpid()}:set",
        )
    except goalflight_journal.JournalUpgradeRequired:
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
        ValueError,
    ) as exc:
        emit_not_recorded(exc, f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json")
        return 2
    if not result.committed or result.value is None:
        emit_not_recorded(
            result.reason or "cursor write failed",
            f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json",
        )
        return 3
    if args.json:
        print(json.dumps(result.value, sort_keys=True))
    else:
        print("cursor set " + " ".join(
            f"{stream}={position}" for stream, position in result.value["advances"].items()
        ))
    return 0


def steering_register_path(fleet_dir: Path) -> Path:
    return _canonical_jsonl_path(
        fleet_dir / "register" / "dispatches" / f"{STEERING_DISPATCH_ID}.jsonl"
    )


def _admit_stream_seq(*, provided_seq: int | None, envelopes: list[dict]) -> int:
    """Return a new position strictly above this carrier stream's high-water."""
    high_water = max((int(envelope.get("seq", 0)) for envelope in envelopes), default=0)
    if provided_seq is None or provided_seq <= high_water:
        return high_water + 1
    return provided_seq


def next_seq(path: Path, *, envelopes: list[dict] | None = None) -> int:
    if envelopes is None:
        envelopes = read_envelopes_tolerant(path)
    return _admit_stream_seq(provided_seq=None, envelopes=envelopes)


def write_steering_envelope(
    fleet_dir: Path,
    *,
    audit_id: str,
    proposal_id: str,
    patch: list[dict],
    after_hash: str,
    messages_dir: Path | None = None,
) -> dict:
    path = steering_register_path(fleet_dir)
    resolved_messages_dir = messages_dir or default_messages_dir()

    def update(existing: list[dict]) -> tuple[list[dict], dict]:
        source = {"node": "local", "adapter": "fleet", "transport": "controller"}
        _stamp_controller_source_label(source)
        envelope = {
            "schema": "goalflight.message.v1",
            "schema_version": 1,
            "id": str(uuid.uuid4()),
            "dispatch_id": STEERING_DISPATCH_ID,
            "seq": max((int(item.get("seq", 0)) for item in existing), default=0) + 1,
            "ts": utc_now(),
            "source": source,
            "type": "steering",
            "priority": "normal",
            "payload": {
                "audit_id": audit_id,
                "proposal_id": proposal_id,
                "patch": patch,
                "after_hash": after_hash,
            },
        }
        envelope[_INGESTION_ORDER_FIELD] = _ingestion_order_for_envelope(
            resolved_messages_dir,
            envelope,
        )
        return existing + [envelope], envelope

    envelope = update_envelopes(path, update)
    refresh_aggregate(fleet_dir, messages_dir=resolved_messages_dir)
    return envelope


def merge_remote_register(
    fleet_dir: Path,
    remote_jsonl: Path,
    *,
    messages_dir: Path | None = None,
) -> dict:
    """Merge remote dispatch jsonl into fleet register using monotonic seq rules."""
    if not remote_jsonl.exists():
        raise MessageError(f"remote file missing: {remote_jsonl}")
    remote_errors: list[dict[str, object]] = []
    remote = read_envelopes_tolerant(remote_jsonl, carrier_errors=remote_errors)
    dest = _canonical_jsonl_path(
        fleet_dir / "register" / "dispatches" / remote_jsonl.name
    )
    resolved_messages_dir = messages_dir or default_messages_dir()

    def update(existing: list[dict]) -> tuple[list[dict] | None, int]:
        appended_envelopes: list[dict] = []
        seen_seq = {int(env.get("seq", 0)) for env in existing}
        for env in remote:
            seq = int(env.get("seq", 0))
            if seq in seen_seq:
                continue
            ingested = dict(env)
            ingested[_INGESTION_ORDER_FIELD] = _ingestion_order_for_envelope(
                resolved_messages_dir,
                ingested,
            )
            appended_envelopes.append(ingested)
            seen_seq.add(seq)
        return (
            existing + appended_envelopes if appended_envelopes else None,
            len(appended_envelopes),
        )

    appended = update_envelopes(dest, update)
    aggregate = refresh_aggregate(fleet_dir, messages_dir=resolved_messages_dir)
    return {
        "merged_into": str(dest),
        "appended": appended,
        "quarantined": len(remote_errors),
        "open_user_needs": len(aggregate.get("open_user_needs") or []),
    }


# Tracked-task refusal. Distinct from POSIX 128+signal: 144 is SIGURG on
# macOS, not this code. Historical bulk-144 reports were not detached exits.
DETACHED_LISTENER_EXIT_CODE = 4
# Settled "never armed" for the bare listen/follow path. Distinct from
# 0 (rang), 2 (fault / unreadable-retryable), and 3 (contention / stale
# after an arm). Reusing those would keep a re-arm loop spinning.
LISTENER_DID_NOT_ARM_EXIT = 5
LISTENER_POSIX_SIGNAL_EXIT_BASE = 128
LISTENER_SHUTDOWN_BOUND_S = 2.0
_SETTLED_DID_NOT_ARM_REASONS = frozenset(
    {
        "lease-nonce-not-live",
        "controller-capability-mismatch",
        "no-active-controller-lease",
    }
)
_LISTENER_FATAL_SIGNAL_NAMES = ("SIGTERM", "SIGHUP", "SIGINT", "SIGQUIT")
_LISTENER_NOISY_IGNORED_SIGNAL_NAMES = ("SIGURG", "SIGIO")


def listener_posix_signal_exit_code(signum: int) -> int:
    """Shell-visible status for a caught terminating signal: 128 + signo."""
    return LISTENER_POSIX_SIGNAL_EXIT_BASE + int(signum)


def _listener_signal_name(signum: int) -> str:
    try:
        return signal.Signals(signum).name
    except (ValueError, SystemError):
        return f"signal-{signum}"


def _pid_command_line(pid: int) -> str:
    try:
        out = subprocess.check_output(
            ["ps", "-o", "command=", "-p", str(pid)],
            text=True,
            timeout=1,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return ""
    return " ".join(out.split())[:200]


def _listener_signal_context() -> str:
    pid = os.getpid()
    parent = os.getppid()
    parent_cmd = _pid_command_line(parent)
    extra = f" parent={parent_cmd!r}" if parent_cmd else ""
    return f"pid={pid} ppid={parent}{extra}"


def _stdio_peer_gone(stream: object) -> bool:
    """True when the harness has closed the tracked-task output pipe."""
    try:
        fileno = getattr(stream, "fileno", None)
        if fileno is None:
            return False
        fd = fileno()
        mode = os.fstat(fd).st_mode
    except (AttributeError, OSError, ValueError):
        return False
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        return False
    try:
        poller = select.poll()
        poller.register(fd, select.POLLERR | select.POLLHUP | select.POLLNVAL)
        return bool(poller.poll(0))
    except (AttributeError, OSError, ValueError):
        return False


@dataclass
class _ListenerDeathWatch:
    """Catch silent harness/OS kills so a doorbell can die loudly or stay alive.

    SIGURG's kernel default on macOS/BSD is discard. A wrapper that reports
    exit 144 (128+16) after sending SIGURG is not this process dying unless a
    handler made SIGURG fatal. We log SIGURG and keep waiting. Terminating
    signals print who/why, release the slot, and exit 128+signo.
    """

    fatal_signum: int | None = None
    notices: list[int] = field(default_factory=list)
    _prior: list[tuple[int, object]] = field(default_factory=list)
    _force_exit_timer: threading.Timer | None = field(default=None, init=False)

    def install(self) -> None:
        def _fatal(signum: int, _frame: object) -> None:
            self.fatal_signum = signum
            if self._force_exit_timer is None:
                timer = threading.Timer(
                    LISTENER_SHUTDOWN_BOUND_S,
                    os._exit,
                    args=(listener_posix_signal_exit_code(signum),),
                )
                timer.daemon = True
                self._force_exit_timer = timer
                timer.start()
            name = _listener_signal_name(signum)
            line = (
                f"listen: killed by {name} ({signum}); releasing slot "
                f"pid={os.getpid()} ppid={os.getppid()}\n"
            )
            with contextlib.suppress(OSError):
                os.write(2, line.encode("utf-8", "replace"))

        def _notice(signum: int, _frame: object) -> None:
            if signum in self.notices:
                return
            self.notices.append(signum)
            name = _listener_signal_name(signum)
            line = (
                f"listen: received {name} ({signum}); kernel default is "
                f"discard so staying alive pid={os.getpid()} ppid={os.getppid()}\n"
            )
            with contextlib.suppress(OSError):
                os.write(2, line.encode("utf-8", "replace"))

        for names, handler in (
            (_LISTENER_FATAL_SIGNAL_NAMES, _fatal),
            (_LISTENER_NOISY_IGNORED_SIGNAL_NAMES, _notice),
        ):
            for name in names:
                sig = getattr(signal, name, None)
                if sig is None:
                    continue
                try:
                    old = signal.signal(sig, handler)
                except (OSError, ValueError):
                    continue
                self._prior.append((sig, old))

    def restore(self) -> None:
        if self._force_exit_timer is not None:
            self._force_exit_timer.cancel()
            self._force_exit_timer = None
        while self._prior:
            sig, old = self._prior.pop()
            with contextlib.suppress(OSError, ValueError):
                signal.signal(sig, old)


def _listener_startup_grace_s() -> float:
    raw = os.environ.get("GOALFLIGHT_LISTENER_STARTUP_GRACE_S", "").strip()
    default = 0.2 if os.environ.get("GOALFLIGHT_TEST_MODE") == "1" else 2.5
    try:
        return min(5.0, max(0.05, float(raw))) if raw else default
    except ValueError:
        return default


def _exact_listener_command() -> str:
    # The re-arm hint is the most-copied string this tool emits: every doorbell
    # prints one as it exits, and controllers paste it verbatim to restore
    # depth. Deriving it from __file__ therefore propagates whichever copy is
    # running -- which is how the fleet ended up split across four installs,
    # with a development checkout re-seeding itself on every wake. Name the
    # advertised install instead; the running copy stays the honest fallback.
    script = goalflight_compat.advertised_script(
        "goalflight_messages.py", running_file=__file__
    )
    argv = [sys.executable, str(script), *sys.argv[1:]]
    if "--report-pending" not in argv:
        argv.append("--report-pending")
    return shlex.join(argv)


def _listen_cli_name() -> str:
    return "listen-auto" if sys.argv[1:2] == ["listen-auto"] else "listen"


# The persistent-monitor host auto-stops noisy streams, while a slow beat delays
# detection of a reaped listener. Controllers already work on minute-scale
# turns, so a two-minute beat avoids seconds-scale volume. The former 30-second
# death grace sat inside ordinary scheduling jitter on a box carrying six-plus
# concurrent workers. Require three whole missed beats instead: one delayed
# turn cannot false-kill the primary channel, while death is still loud within
# six minutes. Production configuration stays between one and five minutes:
# below that risks host volume limiting, above that permits fifteen minutes of
# unannounced deafness. The 15-minute unchanged-frontier floor adds at most four
# informational lines per hour.
FOLLOW_HEARTBEAT_SECS = 120.0
FOLLOW_HEARTBEAT_MIN_SECS = 60.0
FOLLOW_HEARTBEAT_MAX_SECS = 300.0
FOLLOW_DEAD_AFTER_INTERVALS = 3
FOLLOW_DEAD_AFTER_SECS = FOLLOW_HEARTBEAT_SECS * FOLLOW_DEAD_AFTER_INTERVALS
FOLLOW_FRONTIER_FLOOR_SECS = 15.0 * 60.0
FOLLOW_FRONTIER_STALE_SECS = 60.0 * 60.0
FOLLOW_WRITE_RETRY_SECS = 1.0
FOLLOW_WRITE_STALL_SECS = 60.0
FOLLOW_STATE_START_GRACE_SECS = 15.0
SUPERVISE_MIGRATION_RELEASE_TIMEOUT_S = 3.0
# Persistent listeners live for hours, so a busy journal is a load symptom to
# outlast, not a fault to die on. 2026-08-25, loadavg ~94: the follower burned
# the default 1.0s flat-jitter busy budget in 34 connect attempts and exited 2
# while the journal stayed healthy — coverage silently read 0/3. Listener-owned
# Journal clients get a wider per-operation busy budget so ordinary multi-writer
# contention never reaches the poll loops. One-shot CLI readers use
# Journal.open_reader (1.0s): they want to fail fast. The writer-capable
# Journal() default is a separate 5.0s contract and must not be the peek path.
LISTENER_JOURNAL_BUSY_BUDGET_S = 10.0
WAKE_MODE_ENV = "GOALFLIGHT_WAKE_MODE"
WAKE_NOTIFY_SAFETY_POLL_S = 30.0
# Continuous journal-busy failure past this window is no longer transient.
# The journal's own open budget (goalflight_journal.JOURNAL_OPEN_RETRY_BUDGET_S,
# 75s) was sized from a measured one-minute live incident; four of those spans
# without one successful read means a human should hear about it.
LISTENER_JOURNAL_TOLERANCE_S = 300.0
LISTENER_JOURNAL_BACKOFF_CAP_S = 30.0
# Every bounded read/write used by these listener paths carries one absolute
# busy deadline through its lock, connect, query, and transaction stages. Those
# stages cannot each restart the 10-second budget. The tolerance clock starts
# when the first bounded operation reports busy, so continuous busy is bounded
# by: first 10s operation + 300s failure window + one 30s backoff + one final
# 10s operation. The arithmetic is elapsed-time based, not attempt-count based:
# an upstream stage or the first timeout=0 connect may spend the whole absolute
# deadline and correctly report one attempt. Scheduler delay is outside this
# operational bound.
LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S = (
    LISTENER_JOURNAL_TOLERANCE_S
    + (2 * LISTENER_JOURNAL_BUSY_BUDGET_S)
    + LISTENER_JOURNAL_BACKOFF_CAP_S
)
STREAM_PIPE_BUF_BYTES = 512
# Include the newline and stay strictly below the measured 512-byte PIPE_BUF.
STREAM_LINE_MAX_BYTES = STREAM_PIPE_BUF_BYTES - 1


class FollowWriteStalled(MessageError):
    """Persistent stdout stayed backpressured beyond its swapping grace."""


class FollowStateError(MessageError):
    """Durable liveness state could not follow a successful stdout record."""


def _truncate_utf8(value: object, max_bytes: int) -> str:
    text = sanitize_display(value)
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    if max_bytes <= 0:
        return ""
    suffix = "…"
    suffix_bytes = suffix.encode("utf-8")
    if max_bytes < len(suffix_bytes):
        return encoded[:max_bytes].decode("utf-8", "ignore")
    return (
        encoded[: max_bytes - len(suffix_bytes)].decode("utf-8", "ignore")
        + suffix
    )


def _follow_line_bytes(record: dict[str, object]) -> bytes:
    if record.get("kind") not in {"event", "heartbeat", "frontier"}:
        raise MessageError("follow record kind must be event, heartbeat, or frontier")
    line = json.dumps(
        record,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        default=str,
    ).encode("utf-8") + b"\n"
    if len(line) > STREAM_LINE_MAX_BYTES:
        raise MessageError(
            f"follow line is {len(line)} bytes; maximum is {STREAM_LINE_MAX_BYTES}"
        )
    return line


def _fit_follow_record(
    record: dict[str, object],
    *,
    shrink_fields: tuple[str, ...],
) -> dict[str, object]:
    """Shrink selected payload strings until one atomic JSON line fits."""
    payload = record.get("payload")
    if not isinstance(payload, dict):
        raise MessageError("follow record payload must be an object")
    try:
        _follow_line_bytes(record)
        return record
    except MessageError:
        payload["truncated"] = True
    for field in shrink_fields:
        value = payload.get(field)
        if not isinstance(value, str) or not value:
            continue
        while value:
            try:
                _follow_line_bytes(record)
                return record
            except MessageError:
                current_bytes = len(value.encode("utf-8"))
                serialized_bytes = len(
                    json.dumps(
                        record,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        sort_keys=True,
                        default=str,
                    ).encode("utf-8")
                ) + 1
                overshoot = max(0, serialized_bytes - STREAM_LINE_MAX_BYTES)
                value = _truncate_utf8(
                    value,
                    max(0, current_bytes - max(32, overshoot + 4)),
                )
                payload[field] = value
    _follow_line_bytes(record)
    return record


def _follow_heartbeat_record(seq: int, interval_s: float) -> dict[str, object]:
    return {
        "kind": "heartbeat",
        "payload": {
            "seq": seq,
            "at": utc_now(),
            "interval_s": interval_s,
        },
    }


def _follow_wait_timeout(
    interval_s: float,
    *,
    now: float,
    next_heartbeat: float,
) -> float:
    return min(
        interval_s,
        max(0.0, next_heartbeat - now),
    )


def _follow_event_record(
    row: dict[str, object],
    envelope: dict,
    *,
    cursor_version: int | None = None,
) -> dict[str, object]:
    raw_payload = envelope.get("payload")
    payload_data = raw_payload if isinstance(raw_payload, dict) else {}
    record: dict[str, object] = {
        "kind": "event",
        "payload": {
            "stream_id": sanitize_display(row.get("stream_id")),
            "stream_seq": int(row.get("stream_seq") or 0),
            "dispatch_id": _truncate_utf8(envelope.get("dispatch_id"), 72),
            "type": _truncate_utf8(envelope.get("type"), 40),
            "data": payload_data,
        },
    }
    if (
        isinstance(cursor_version, int)
        and not isinstance(cursor_version, bool)
        and cursor_version >= 0
    ):
        record["cursor_version"] = cursor_version
    try:
        _follow_line_bytes(record)
        return record
    except MessageError:
        summary = json.dumps(
            payload_data,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            default=str,
        )
        event_payload = record["payload"]
        assert isinstance(event_payload, dict)
        event_payload["data"] = None
        event_payload["summary"] = summary
        return _fit_follow_record(
            record,
            shrink_fields=("summary", "dispatch_id", "type"),
        )


def _follow_frontier_record(row: dict[str, object] | None) -> dict[str, object]:
    if row is None:
        return {
            "kind": "frontier",
            "payload": {
                "state": "empty",
                "advisory": "information-only",
            },
        }
    derived = str(row.get("derived_status") or "pending")
    state = derived if derived in {"blocked", "stale"} else "ready"
    record: dict[str, object] = {
        "kind": "frontier",
        "payload": {
            "state": state,
            "id": _truncate_utf8(row.get("id"), 72),
            "title": sanitize_display(row.get("title") or ""),
            "advisory": "information-only",
        },
    }
    return _fit_follow_record(record, shrink_fields=("title", "id"))


def _follow_projection_rows(task_store) -> tuple[list[dict[str, object]], os.stat_result]:
    """Read the generated task projection without entering the store API.

    ``TaskStore.next_frontier()`` derives against the global dispatch ledger and
    can repair interrupted publishes. A heartbeat must not take that lock or
    mutate the store, so the stream consumes the already-materialized JS view.
    """
    import goalflight_task

    if not goalflight_task._dashboard_export_enabled():
        raise ValueError("next-task hint unavailable; run goalflight_task.py next")
    projection_candidates = (
        task_store.data_js_path,
        task_store.export_dashboard_dir / "tasks-data.js",
    )
    projection_path = next(path for path in projection_candidates if path.is_file())
    projection_stat = projection_path.stat()
    text = projection_path.read_text(encoding="utf-8")
    marker = "window.GF_ITEMS = "
    offset = text.index(marker) + len(marker)
    rows, _end = json.JSONDecoder().raw_decode(text[offset:])
    if not isinstance(rows, list):
        raise ValueError("materialized task projection is not an array")
    return [row for row in rows if isinstance(row, dict)], projection_stat


def _unavailable_follow_frontier(exc: BaseException) -> dict[str, object]:
    record: dict[str, object] = {
        "kind": "frontier",
        "payload": {
            "state": "unavailable",
            "detail": sanitize_display(str(exc), limit=180),
            "advisory": "information-only",
        },
    }
    return _fit_follow_record(record, shrink_fields=("detail",))


def _decorate_follow_frontier(
    record: dict[str, object],
    *,
    task_store,
    projection_stat: os.stat_result,
) -> dict[str, object]:
    payload = record.get("payload")
    assert isinstance(payload, dict)
    payload["source"] = "materialized-projection"
    if payload.get("state") == "ready":
        # Dispatch-ledger changes can outpace this generated view without
        # touching tasks.jsonl. Never present a projection as authoritative.
        payload["state"] = "projected"
    projection_age_s = max(0.0, time.time() - projection_stat.st_mtime)
    payload["age_s"] = round(projection_age_s, 1)
    canonical_path = task_store.tasks_path
    try:
        canonical_newer = (
            canonical_path.is_file()
            and canonical_path.stat().st_mtime_ns > projection_stat.st_mtime_ns
        )
    except OSError:
        canonical_newer = True
    if canonical_newer:
        payload["state"] = "stale"
        payload["stale_reason"] = "canonical-newer"
    elif projection_age_s >= FOLLOW_FRONTIER_STALE_SECS:
        payload["state"] = "stale"
        payload["stale_reason"] = "projection-age"
    return _fit_follow_record(record, shrink_fields=("title", "id"))


def _follow_frontier_snapshot(task_store) -> dict[str, object]:
    """Return the legacy child frontier emitted by ``follow`` itself."""
    import goalflight_task  # type: ignore

    try:
        rows, projection_stat = _follow_projection_rows(task_store)
        frontier = [
            row
            for row in rows
            if row.get("kind", "task") in {"task", "bug"}
            and row.get("derived_status") == "pending"
            and row.get("lane") not in goalflight_task.RESERVED_LANES
            and goalflight_task._latest_dispatch_breadcrumb(row) is None
        ]
    except Exception as exc:
        return _unavailable_follow_frontier(exc)
    return _decorate_follow_frontier(
        _follow_frontier_record(frontier[0] if frontier else None),
        task_store=task_store,
        projection_stat=projection_stat,
    )


def _supervisor_frontier_snapshot(task_store) -> dict[str, object]:
    """Select action-bearing rows for the supervisor's forwarded wake only."""
    import goalflight_task  # type: ignore

    try:
        rows, projection_stat = _follow_projection_rows(task_store)
        rows = [
            row
            for row in rows
            if row.get("kind", "task") in {"task", "bug", "decision"}
            and row.get("lane") not in goalflight_task.RESERVED_LANES
        ]
        frontier = [
            row
            for row in rows
            if row.get("derived_status") == "pending"
            and goalflight_task._latest_dispatch_breadcrumb(row) is None
        ]
        active = [
            row
            for row in rows
            if row.get("derived_status")
            in {
                "awaiting-review",
                "blocked",
                "decision",
                "waiting",
                "worker-failed",
                "worker-inconclusive",
                "working",
            }
        ]
    except Exception as exc:
        return _unavailable_follow_frontier(exc)
    selected_rows = frontier or active
    selected = selected_rows[0] if selected_rows else None
    record = _follow_frontier_record(selected)
    payload = record.get("payload")
    assert isinstance(payload, dict)
    derived = str(selected.get("derived_status") or "") if selected else ""
    if derived in {
        "awaiting-review",
        "decision",
        "waiting",
        "worker-failed",
        "worker-inconclusive",
        "working",
    }:
        payload["state"] = derived
    decorated = _decorate_follow_frontier(
        record,
        task_store=task_store,
        projection_stat=projection_stat,
    )
    decorated_payload = decorated.get("payload")
    assert isinstance(decorated_payload, dict)
    items: list[dict[str, object]] = []
    for row in selected_rows[:4]:
        item: dict[str, object] = {}
        if row.get("id") not in (None, ""):
            item["id"] = str(row["id"])
        title = row.get("title")
        if title not in (None, ""):
            item["title"] = sanitize_display(str(title), limit=72)
        if item:
            items.append(item)
    if items:
        decorated_payload["items"] = items
    return decorated


def _follow_frontier_signature(record: dict[str, object]) -> str:
    payload = record.get("payload")
    stable_payload = dict(payload) if isinstance(payload, dict) else payload
    if isinstance(stable_payload, dict):
        stable_payload.pop("age_s", None)
    return json.dumps(
        {"kind": record.get("kind"), "payload": stable_payload},
        sort_keys=True,
        default=str,
    )


def _wait_follow_stdout_writable(stream: object, wait_s: float) -> None:
    try:
        fd = stream.fileno()  # type: ignore[attr-defined]
        select.select([], [fd], [], wait_s)
    except (AttributeError, OSError, TypeError, ValueError):
        time.sleep(wait_s)


def _write_follow_record(
    record: dict[str, object],
    *,
    stream=None,
    retry_s: float = FOLLOW_WRITE_RETRY_SECS,
    stall_s: float = FOLLOW_WRITE_STALL_SECS,
    wait_writable: Callable[[object, float], None] = _wait_follow_stdout_writable,
    clock: Callable[[], float] = time.monotonic,
) -> bool:
    """Write and flush one atomic line; False means the stdout reader is gone."""
    target = stream if stream is not None else sys.stdout
    text = _follow_line_bytes(record).decode("utf-8")
    wrote = False
    stall_deadline = clock() + max(0.01, float(stall_s))
    while True:
        try:
            if not wrote:
                target.write(text)
                wrote = True
            # Host monitors consume live stdout, not process-exit buffers.  This
            # flush is the wake boundary and is intentionally test-locked.
            target.flush()
            return True
        except OSError as exc:
            if exc.errno == errno.EPIPE:
                return False
            if exc.errno == errno.EINTR:
                continue
            if exc.errno in {errno.EAGAIN, errno.EWOULDBLOCK}:
                remaining = stall_deadline - clock()
                if remaining <= 0:
                    raise FollowWriteStalled(
                        f"stdout stayed backpressured for {stall_s:g}s"
                    ) from exc
                wait_writable(target, min(max(0.01, retry_s), remaining))
                continue
            raise


def _is_supervised_child() -> bool:
    return os.environ.get("GOALFLIGHT_SUPERVISED") == "1"


_UNREADABLE_FOLLOW_REASONS = frozenset(
    {
        "journal-unavailable",
        "journal-io-failure",
        "journal-unreadable",
        "monitor-state-io",
        "vanished-witness",
        "busy",
    }
)


def _follow_reason_is_unreadable(reason: object) -> bool:
    token = str(reason or "").strip().lower()
    return token in _UNREADABLE_FOLLOW_REASONS


def _follow_status_reason(status: dict[str, object]) -> str:
    fault = status.get("fault")
    if isinstance(fault, dict):
        return str(fault.get("reason") or "fault")
    return str(status.get("reason") or status.get("state") or "stale")


def _follow_status_is_readable_dead(status: dict[str, object]) -> bool:
    """True only when a readable follow/lease state says the listener is gone.

    Unreadable, busy, or vanished-witness observations are contention, not
    death. A genuine death needs a readable stale/fault state whose age has
    reached ``dead_after_s``.
    """
    if status.get("state") == "unreadable":
        return False
    reason = _follow_status_reason(status)
    if _follow_reason_is_unreadable(reason):
        return False
    state = status.get("state")
    if state == "fault":
        # Follow itself recorded a readable death; age is not required.
        return True
    if state != "stale":
        return False
    try:
        age = float(status.get("age_s") or 0.0)
        dead_after = float(status.get("dead_after_s") or 0.0)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(age) or not math.isfinite(dead_after) or dead_after <= 0:
        return False
    return age >= dead_after


def _wake_recovery_action(
    project_root: Path,
    *,
    controller_label: str,
    lease_nonce: str,
    component_command: str,
    parent_gone: bool = False,
    reason: str | None = None,
) -> dict[str, str | None]:
    """Apply the shared supervisor detector before exposing recovery action.

    Retryable journal unreadability must never become ``arm-component``.
    """
    if _follow_reason_is_unreadable(reason):
        return {
            "kind": "hold",
            "state": None,
            "command": None,
            "instruction": (
                "journal unreadability is retryable, not a dead listener; "
                "confirm inbound coverage with relay --new before arming "
                "another doorbell"
            ),
        }
    supervisor = goalflight_wake.supervisor_generation_state(
        project_root,
        controller_label=controller_label,
        lease_nonce=lease_nonce,
        supervised_child=_is_supervised_child() and not parent_gone,
    )
    return goalflight_wake.supervisor_operator_action(
        supervisor,
        component_command=component_command,
        supervise_command=goalflight_wake.coverage_supervise_command(
            project_root,
            controller_label=controller_label,
            lease_nonce=lease_nonce,
        ),
        supervised_child_orphaned=_is_supervised_child() and parent_gone,
    )


def _emit_supervised_armed() -> None:
    """Durable arming witness on stdout for the supervisor, not a controller wake.

    Only supervised children emit this. The supervisor records it, then drops
    the line so it does not flush a host wake on every re-arm.
    """
    if not _is_supervised_child():
        return
    print('{"kind":"armed"}', flush=True)


def _follow_stdout_refusal(stream: object) -> str | None:
    try:
        mode = os.fstat(stream.fileno()).st_mode  # type: ignore[attr-defined]
    except (AttributeError, OSError, TypeError, ValueError):
        return "stdout has no inspectable file descriptor"
    if stat.S_ISREG(mode):
        return (
            "stdout is a regular file; only a host-monitored pipe/socket can "
            "turn live records into controller wakes"
        )
    return None


def _journal_failure_reason(exc: BaseException) -> str:
    """Name verified absence separately from exhausted present-path IO."""
    reason = str(getattr(exc, "reason", "journal-unavailable"))
    if reason in {"journal-unavailable", "journal-io-failure"}:
        return reason
    return "journal-unavailable"


def _follow_fault_record(reason: str, detail: object = "") -> dict[str, object]:
    record: dict[str, object] = {
        "kind": "event",
        "payload": {
            "type": "listener-fault",
            "reason": _truncate_utf8(reason, 72),
            "detail": sanitize_display(detail, limit=180),
        },
    }
    return _fit_follow_record(record, shrink_fields=("detail", "reason"))


def _follow_degraded_record(
    reason: str,
    detail: object,
    tolerance_s: float,
) -> dict[str, object]:
    record: dict[str, object] = {
        "kind": "event",
        "payload": {
            "type": "listener-degraded",
            "reason": _truncate_utf8(reason, 72),
            "detail": sanitize_display(detail, limit=180),
            "tolerance_s": tolerance_s,
            "outage_to_exit_bound_s": LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S,
        },
    }
    return _fit_follow_record(record, shrink_fields=("detail", "reason"))


def _follow_recovered_record(reason: str, degraded_s: float) -> dict[str, object]:
    record: dict[str, object] = {
        "kind": "event",
        "payload": {
            "type": "listener-recovered",
            "reason": _truncate_utf8(reason, 72),
            "degraded_s": round(degraded_s, 3),
        },
    }
    return _fit_follow_record(record, shrink_fields=("reason",))


def _wake_mode() -> str:
    requested = os.environ.get(WAKE_MODE_ENV, "poll").strip().lower()
    if requested in {"poll", "gated", "notify"}:
        return requested
    print(
        f"wake: unsupported {WAKE_MODE_ENV}={requested!r}; using poll mode",
        file=sys.stderr,
    )
    return "poll"


class _JournalChangeGate:
    """Detect journal changes cheaply before running a listener's full pass."""

    def __init__(self, journal_path: Path | str) -> None:
        # SQLite updates -shm lock metadata during reads; those changes do not
        # indicate new journal data and would defeat the idle-pass gate.
        self._paths = tuple(
            Path(path)
            for path in (
                journal_path,
                f"{journal_path}-wal",
            )
        )
        self._data_version: int | None = None
        self._file_signature: tuple[tuple[int, int, int] | None, ...] | None = None
        self._reader_connection: object | None = None
        self.wal_replaced = False

    def changed(
        self,
        data_version: int,
        *,
        reader_connection: object | None = None,
    ) -> bool:
        self.wal_replaced = False
        if reader_connection is not self._reader_connection:
            # SQLite data_version is local to one connection. A replacement
            # reader needs a fresh baseline, even when its value matches.
            self._reader_connection = reader_connection
            self._data_version = None
            self._file_signature = None
        try:
            file_signature: list[tuple[int, int, int] | None] = []
            for path in self._paths:
                try:
                    info = path.stat()
                except FileNotFoundError:
                    # A disappearing sidecar is itself a journal change; record
                    # its absence and verify durable state on the full pass.
                    file_signature.append(None)
                else:
                    file_signature.append(
                        (int(info.st_size), int(info.st_mtime_ns), int(info.st_ino))
                    )
            signature = tuple(file_signature)
        except OSError:
            # If the filesystem cannot be sampled, fail open to the full pass.
            signature = None

        previous_signature = self._file_signature
        self.wal_replaced = bool(
            previous_signature is not None
            and signature is not None
            and previous_signature[1] is not None
            and (
                signature[1] is None
                or previous_signature[1][2] != signature[1][2]
            )
        )
        changed = (
            self._data_version is None
            or data_version != self._data_version
            or signature is None
            or signature != self._file_signature
        )
        self._data_version = data_version
        if signature is not None:
            self._file_signature = signature
        return changed


def _reset_persistent_journal_reader(authority) -> None:
    """Drop a listener's SQLite handle after its WAL inode was replaced."""
    connection = getattr(authority, "_reader_connection", None)
    if connection is not None:
        authority._reader_connection = None
        authority._reader_pid = None
        connection.close()


class _JournalChangeNotifier:
    """Wake a listener when its journal WAL changes; never carry delivery state."""

    def __init__(self, journal_path: Path | str) -> None:
        self._journal_path = Path(journal_path)
        self._wal_path = Path(f"{self._journal_path}-wal")
        self._queue = None
        self._directory_fd: int | None = None
        self._wal_fd: int | None = None
        self._wal_identity: tuple[int, int] | None = None
        self._wal_replaced = False
        self.active = False
        self._fallback_logged = False

        queue_factory = getattr(select, "kqueue", None)
        if queue_factory is None:
            raise OSError(errno.ENOTSUP, "kqueue is unavailable")
        self._filter = getattr(select, "KQ_FILTER_VNODE", None)
        self._event_flags = getattr(select, "KQ_EV_ADD", 0) | getattr(
            select, "KQ_EV_CLEAR", 0
        )
        self._signal_filter = getattr(select, "KQ_FILTER_SIGNAL", None)
        if self._signal_filter is None:
            raise OSError(
                errno.ENOTSUP,
                "kqueue signal notifications are unavailable",
            )
        self._note_flags = 0
        for name in (
            "KQ_NOTE_WRITE",
            "KQ_NOTE_EXTEND",
            "KQ_NOTE_DELETE",
            "KQ_NOTE_RENAME",
            "KQ_NOTE_ATTRIB",
        ):
            self._note_flags |= int(getattr(select, name, 0))
        if self._filter is None or not self._event_flags or not self._note_flags:
            raise OSError(errno.ENOTSUP, "kqueue vnode notifications are unavailable")

        self._queue = queue_factory()
        try:
            self._directory_fd = os.open(
                self._journal_path.parent,
                self._node_open_flags(directory=True),
            )
            self._register(self._directory_fd)
            self._register_signals()
            self._rearm_wal()
            self.active = True
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _node_open_flags(*, directory: bool) -> int:
        flags = getattr(os, "O_EVTONLY", os.O_RDONLY)
        flags |= getattr(os, "O_CLOEXEC", 0)
        if directory:
            flags |= getattr(os, "O_DIRECTORY", 0)
        return flags

    def _register(self, fd: int) -> None:
        event = select.kevent(
            fd,
            filter=self._filter,
            flags=self._event_flags,
            fflags=self._note_flags,
        )
        self._queue.control([event], 0, 0)

    def _register_signals(self) -> None:
        events = [
            select.kevent(
                int(getattr(signal, name)),
                filter=self._signal_filter,
                flags=self._event_flags,
            )
            for name in _LISTENER_FATAL_SIGNAL_NAMES
            if getattr(signal, name, None) is not None
        ]
        if events:
            self._queue.control(events, 0, 0)

    def _rearm_wal(self) -> bool:
        old_identity = self._wal_identity
        try:
            info = self._wal_path.stat()
        except FileNotFoundError:
            identity = None
        else:
            identity = (int(info.st_dev), int(info.st_ino))
            if identity == old_identity:
                return False

        fd = None
        if identity is not None:
            try:
                fd = os.open(self._wal_path, self._node_open_flags(directory=False))
            except FileNotFoundError:
                identity = None
            else:
                try:
                    info = os.fstat(fd)
                    identity = (int(info.st_dev), int(info.st_ino))
                    self._register(fd)
                except BaseException:
                    os.close(fd)
                    raise

        old_fd = self._wal_fd
        self._wal_fd = fd
        self._wal_identity = identity
        if old_fd is not None:
            os.close(old_fd)
        return identity != old_identity

    def _disable(self, exc: BaseException) -> None:
        if not self._fallback_logged:
            print(
                "wake: notify failed; falling back to poll mode for this process: "
                f"{exc}",
                file=sys.stderr,
            )
            self._fallback_logged = True
        self.close()

    def wait(self, timeout_s: float) -> bool:
        """Return true for a WAL change or WAL path replacement."""
        if not self.active or self._queue is None:
            return False
        deadline = time.monotonic() + max(0.0, timeout_s)
        try:
            while self.active:
                remaining = max(0.0, deadline - time.monotonic())
                events = self._queue.control([], 8, remaining)
                if not events:
                    return False
                signal_changed = any(
                    event.filter == self._signal_filter for event in events
                )
                wal_fd = self._wal_fd
                wal_changed = any(event.ident == wal_fd for event in events)
                directory_changed = any(
                    event.ident == self._directory_fd for event in events
                )
                rearmed = (
                    signal_changed or directory_changed or wal_changed
                ) and self._rearm_wal()
                if rearmed:
                    self._wal_replaced = True
                if signal_changed or wal_changed or rearmed:
                    return True
                if time.monotonic() >= deadline:
                    return False
            return False
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            self._disable(exc)
            return False

    def take_wal_replacement(self) -> bool:
        replaced = self._wal_replaced
        self._wal_replaced = False
        return replaced

    def close(self) -> None:
        self.active = False
        for attribute in ("_wal_fd", "_directory_fd"):
            fd = getattr(self, attribute)
            setattr(self, attribute, None)
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
        queue = self._queue
        self._queue = None
        if queue is not None:
            with contextlib.suppress(OSError):
                queue.close()


def _new_journal_notifier(mode: str, journal_path: Path | str):
    if mode != "notify":
        return None
    try:
        return _JournalChangeNotifier(journal_path)
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        print(
            "wake: notify unavailable; falling back to poll mode for this process: "
            f"{exc}",
            file=sys.stderr,
        )
        return None


class _JournalBusyTolerance:
    """One persistent listener loop's continuous journal-busy failure window.

    The first failure opens the window; any successful poll closes and resets
    it. ``note_failure`` returns False once continuous failure outlasts the
    window — the caller then fails with exactly the behavior it had before
    this tolerance existed. Because the clock begins after the first bounded
    operation fails, the production outage-to-exit bound is 350 seconds plus
    scheduler delay, not five minutes. Degradation is reported on the
    state transition only: one notice when the window opens and one when it
    closes. A notice per retry would be a wall of repeated alerts, which is
    what makes such output easy to ignore.
    """

    def __init__(self, tolerance_s: float, backoff_cap_s: float) -> None:
        self.tolerance_s = tolerance_s
        self._backoff_cap_s = backoff_cap_s
        self.degraded = False
        self.reason = "journal-unavailable"
        self._first_failure_at = 0.0
        self._failures = 0

    def note_failure(self, exc: BaseException) -> bool:
        """Record one failed poll; False once the window is exceeded."""
        now = time.monotonic()
        if not self.degraded:
            self.degraded = True
            self._first_failure_at = now
            self._failures = 0
            self.reason = _journal_failure_reason(exc)
        self._failures += 1
        return now - self._first_failure_at < self.tolerance_s

    def note_success(self) -> float | None:
        """Reset after a healthy poll; returns degraded seconds when recovering."""
        if not self.degraded:
            return None
        elapsed = time.monotonic() - self._first_failure_at
        self.degraded = False
        self._failures = 0
        return elapsed

    def backoff_s(self, poll_s: float) -> float:
        """Capped exponential spacing between degraded retries."""
        exponent = min(max(self._failures - 1, 0), 10)
        return min(poll_s * (2**exponent), self._backoff_cap_s)


_ListenerJournalResult = TypeVar("_ListenerJournalResult")


def _retry_listener_journal_busy(
    operation: Callable[[], _ListenerJournalResult],
    *,
    busy_error: type[BaseException],
    tolerance: _JournalBusyTolerance,
    poll_s: float,
    on_degraded: Callable[[BaseException], None],
    on_recovered: Callable[[float], None],
) -> _ListenerJournalResult:
    """Apply one listener's busy episode across startup and re-arm operations."""
    while True:
        try:
            result = operation()
        except busy_error as exc:
            first = not tolerance.degraded
            if not tolerance.note_failure(exc):
                raise
            if first:
                on_degraded(exc)
            time.sleep(tolerance.backoff_s(poll_s))
            continue
        recovered_s = tolerance.note_success()
        if recovered_s is not None:
            on_recovered(recovered_s)
        return result


def _exit_listener_before_final_event(
    authority: goalflight_journal.Journal,
    coverage_id: str,
    *,
    reason: str,
) -> None:
    """Attempt shutdown coverage without hiding failure or losing the event."""
    try:
        authority.exit_listener(coverage_id, reason=reason)
    except Exception as exc:
        # A death/ring announcement is the last recovery handle. Keep it
        # publishable, but surface both transient I/O and permanent contract
        # faults in the secondary coverage write.
        with contextlib.suppress(OSError, ValueError):
            print(
                "listen: coverage exit write failed "
                f"({reason}): {type(exc).__name__}: {exc}",
                file=sys.stderr,
            )


def _record_monitor_fault_before_final_event(
    project_root: Path,
    *,
    controller_label: str,
    lease_nonce: str,
    reason: str,
    detail: object,
) -> None:
    """Publish secondary monitor fault state without masking the final record."""
    try:
        goalflight_wake.record_monitor_fault(
            project_root,
            controller_label=controller_label,
            lease_nonce=lease_nonce,
            reason=reason,
            detail=str(detail),
        )
    except Exception as exc:
        # This is an exit-path secondary write. Report every failure class so
        # no schema/serialization bug can suppress the final fault record.
        with contextlib.suppress(OSError, ValueError):
            print(
                f"follow: monitor fault state write failed: {type(exc).__name__}: {exc}",
                file=sys.stderr,
            )


def _follow_dead_record(
    status: dict[str, object],
    *,
    project_root: Path,
    controller_label: str,
    lease_nonce: str,
    rearm_command: str,
) -> dict[str, object]:
    reason = _follow_status_reason(status)
    readable_dead = _follow_status_is_readable_dead(status)
    try:
        age_s = round(float(status.get("age_s") or 0.0), 1)
    except (TypeError, ValueError):
        age_s = 0.0
    try:
        dead_after_s = float(status.get("dead_after_s") or 0.0)
    except (TypeError, ValueError):
        dead_after_s = 0.0
    payload: dict[str, object] = {
        "type": "listener-dead",
        "reason": _truncate_utf8(reason, 72),
        "age_s": age_s,
        "dead_after_s": dead_after_s,
    }
    if readable_dead:
        payload["backup_required"] = True
    action = _wake_recovery_action(
        project_root,
        controller_label=controller_label,
        lease_nonce=lease_nonce,
        component_command=rearm_command,
        reason=reason,
    )
    if readable_dead and action["kind"] == "arm-component":
        payload["rearm_command"] = rearm_command
    elif action["kind"] == "verify-supervisor":
        payload["wake_recovery_hint"] = str(action["instruction"])
    record: dict[str, object] = {
        "kind": "event",
        "payload": payload,
    }
    return _fit_follow_record(
        record,
        shrink_fields=("wake_recovery_hint", "reason", "rearm_command"),
    )


def _watchdog_dead_record(
    status: dict[str, object],
    *,
    project_root: Path,
    controller_label: str,
    lease_nonce: str,
    rearm_command: str,
    claim_state: str = "claimed",
) -> dict[str, object]:
    """Describe coverage after the dead watchdog's witness releases its lock."""
    payload: dict[str, object] = {
        "type": "watchdog-dead",
        "reason": "missing-lock",
    }
    if claim_state != "claimed":
        payload["claim_state"] = claim_state
    action = _wake_recovery_action(
        project_root,
        controller_label=controller_label,
        lease_nonce=lease_nonce,
        component_command=rearm_command,
    )
    if action["kind"] == "arm-component":
        payload["missing_components"] = list(
            status.get("missing_components") or []
        )
        payload["live"] = status.get("live_waiters")
        payload["target"] = status.get("target_waiters")
        payload["rearm_command"] = rearm_command
    elif action["kind"] == "verify-supervisor":
        payload["wake_recovery_hint"] = str(action["instruction"])
    record: dict[str, object] = {
        "kind": "event",
        "payload": payload,
    }
    return _fit_follow_record(
        record,
        shrink_fields=("wake_recovery_hint", "rearm_command"),
    )


def _watchdog_death_claim_state(
    project_root: Path,
    *,
    controller_label: str,
    lease_nonce: str,
) -> str:
    claimed = goalflight_wake.claim_watchdog_death_report(
        project_root,
        controller_label=controller_label,
        lease_nonce=lease_nonce,
    )
    if claimed is True:
        return "claimed"
    if claimed is False:
        return "already-claimed"
    return "unknown"


def _silence_broken_stdout(stream: object) -> None:
    """Prevent Python's shutdown flush from turning handled EPIPE into exit 120."""
    try:
        fd = stream.fileno()  # type: ignore[attr-defined]
        replacement = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(replacement, fd)
        finally:
            os.close(replacement)
        with contextlib.suppress(OSError):
            stream.flush()  # type: ignore[attr-defined]
    except (AttributeError, OSError, ValueError):
        pass


def _follow_inert_knob_warnings() -> list[str]:
    warnings = []
    for name in ("GOALFLIGHT_LISTENER_SLOTS", "GOALFLIGHT_LISTENER_LOW_WATER"):
        if name in os.environ:
            warnings.append(
                f"follow: {name} affects only portable one-shot listen; "
                "it has no effect on the persistent stream"
            )
    return warnings


def _emit_claimed_follow_events(
    project_root: Path,
    *,
    authority,
    controller_label: str,
    cursor_version: int,
    visible: list[tuple[dict, dict]],
    emit: Callable[[dict[str, object]], bool],
    delivered: set[tuple[str, int, str]] | None = None,
) -> tuple[bool, bool, bool]:
    """Emit unread rows once per stdout owner; replacement owners may replay."""
    if not visible:
        return True, False, False
    identities = []
    for row, envelope in visible:
        event_type = str(envelope.get("type") or "")
        identities.append(
            (
                str(row["stream_id"]),
                int(row["stream_seq"]),
                event_type if event_type in PRIORITY_BY_TYPE else "",
            )
        )
    ring_claimed = goalflight_wake.claim_ring(
        project_root,
        controller_label=controller_label,
        cursor_version=cursor_version,
    )
    if not ring_claimed:
        # A previous successful emit by this owner already holds the ring for
        # this cursor version. Do not keep a retry deadline alive until ack.
        already_delivered = delivered is not None and all(
            identity in delivered for identity in identities
        )
        return True, False, already_delivered
    emitted_event = False
    batch_delivered: set[tuple[str, int, str]] = set()
    try:
        for (row, envelope), identity in zip(visible, identities):
            # Carrier reads and earlier writes can outlive a controller drain.
            # The batch is only a candidate list; the journal owns consumption.
            positions = _journal_cursor_positions(authority, controller_label)
            if int(row["stream_seq"]) <= positions.get(str(row["stream_id"]), 0):
                continue
            if identity in batch_delivered or (delivered is not None and identity in delivered):
                continue
            if not emit(
                _follow_event_record(
                    row, envelope, cursor_version=cursor_version
                )
            ):
                released = goalflight_wake.release_ring_claim(
                    project_root,
                    controller_label=controller_label,
                    cursor_version=cursor_version,
                )
                if not released:
                    raise FollowStateError(
                        "failed delivery could not release its cursor ring"
                    )
                return False, False, True
            emitted_event = True
            batch_delivered.add(identity)
            if delivered is not None:
                # Keep successful stdout writes in this owner's recovery memory
                # if a later row fails and the persistent reader must reopen.
                delivered.add(identity)
    except BaseException:
        goalflight_wake.release_ring_claim(
            project_root,
            controller_label=controller_label,
            cursor_version=cursor_version,
        )
        raise
    return True, emitted_event, True


def cmd_follow(args) -> int:
    """Persistent newline-delimited wake stream for a host monitor.

    Exit 5 is settled did-not-arm (dead or mismatched lease nonce), the
    same contract as ``listen``. Exit 2 is retryable journal unreadability.
    """
    import goalflight_journal  # type: ignore
    import goalflight_session_status as sessions  # type: ignore
    import goalflight_task  # type: ignore

    project_root = goalflight_task.resolve_project_root(
        args.project_root or str(Path.cwd())
    )
    label = sessions.resolve_controller_label(
        args.controller_label,
        project_root=project_root,
    )
    if not label:
        print("follow: controller label is unavailable", file=sys.stderr)
        return 2
    test_mode = os.environ.get("GOALFLIGHT_TEST_MODE") == "1"
    minimum = 0.01 if test_mode else 1.0
    configured = {
        "poll-secs": float(args.poll_secs),
        "heartbeat-secs": float(args.heartbeat_secs),
        "frontier-floor-secs": float(args.frontier_floor_secs),
    }
    invalid = [
        name
        for name, value in configured.items()
        if not math.isfinite(value) or value <= 0
    ]
    if invalid:
        print(
            "follow: positive finite timing required for " + ", ".join(invalid),
            file=sys.stderr,
        )
        return 2
    if not test_mode and not (
        FOLLOW_HEARTBEAT_MIN_SECS
        <= configured["heartbeat-secs"]
        <= FOLLOW_HEARTBEAT_MAX_SECS
    ):
        print(
            "follow: heartbeat-secs must stay between "
            f"{FOLLOW_HEARTBEAT_MIN_SECS:g} and "
            f"{FOLLOW_HEARTBEAT_MAX_SECS:g} seconds; faster risks host "
            "volume limiting and slower hides deafness too long",
            file=sys.stderr,
        )
        return 2
    poll_s = max(minimum, configured["poll-secs"])
    heartbeat_s = max(minimum, configured["heartbeat-secs"])
    dead_after_s = heartbeat_s * FOLLOW_DEAD_AFTER_INTERVALS
    frontier_floor_s = max(heartbeat_s, configured["frontier-floor-secs"])
    stdout_refusal = _follow_stdout_refusal(sys.stdout)
    if stdout_refusal:
        print(f"follow: refused: {stdout_refusal}", file=sys.stderr)
        print(
            "follow: stdout must be owned by the host persistent monitor; "
            "ordinary shell backgrounding produces no controller wakes",
            file=sys.stderr,
        )
        return 2
    for warning in _follow_inert_knob_warnings():
        print(warning, file=sys.stderr)

    def startup_fail(reason: str, detail: object) -> int:
        stdout_alive = True
        try:
            stdout_alive = _write_follow_record(
                _follow_fault_record(reason, detail),
                stream=sys.stdout,
            )
            if not stdout_alive:
                _silence_broken_stdout(sys.stdout)
        except (FollowWriteStalled, OSError):
            pass
        print(f"follow: {reason}: {detail}", file=sys.stderr)
        return 2 if stdout_alive else 0

    journal_tolerance = _JournalBusyTolerance(
        LISTENER_JOURNAL_TOLERANCE_S,
        LISTENER_JOURNAL_BACKOFF_CAP_S,
    )

    def startup_degraded(exc: BaseException) -> None:
        alive = _write_follow_record(
            _follow_degraded_record(
                journal_tolerance.reason,
                exc,
                journal_tolerance.tolerance_s,
            ),
            stream=sys.stdout,
        )
        if not alive:
            _silence_broken_stdout(sys.stdout)
            raise FollowWriteStalled("stdout closed during journal startup degradation")

    def startup_recovered(degraded_s: float) -> None:
        alive = _write_follow_record(
            _follow_recovered_record(journal_tolerance.reason, degraded_s),
            stream=sys.stdout,
        )
        if not alive:
            _silence_broken_stdout(sys.stdout)
            raise FollowWriteStalled("stdout closed during journal startup recovery")

    try:
        resolved = _retry_listener_journal_busy(
            lambda: _resolve_listen_auto_lease(
                project_root,
                controller_label=label,
                explicit_nonce=str(args.lease_nonce or "").strip() or None,
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll_s,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
    except (FollowWriteStalled, OSError):
        return 0
    except goalflight_journal.JournalUpgradeRequired as exc:
        return startup_fail("journal-upgrade-required", exc)
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        return startup_fail(_journal_failure_reason(exc), exc)
    if not resolved.get("claimed"):
        return _listen_unclaimed_exit(
            "follow",
            resolved,
            explicit_nonce=str(args.lease_nonce or "").strip() or None,
        )
    nonce = str(resolved.get("nonce") or "").strip()
    if not nonce:
        print("follow: active controller lease is unavailable", file=sys.stderr)
        return 2

    wake_mode = _wake_mode()
    try:
        authority = _retry_listener_journal_busy(
            lambda: goalflight_journal.Journal.open_reader(
                project_root,
                persistent=wake_mode != "poll",
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll_s,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
        waiter = goalflight_wake.register_waiter(
            project_root,
            controller_label=label,
            kind=goalflight_wake.MONITOR_KIND,
            generation_key=nonce,
        )
        task_store = goalflight_task.TaskStore(project_root)
    except BlockingIOError:
        print(
            "follow: this controller lease already has a persistent stream",
            file=sys.stderr,
        )
        return 3
    except goalflight_journal.JournalUpgradeRequired as exc:
        return startup_fail("journal-upgrade-required", exc)
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        return startup_fail(_journal_failure_reason(exc), exc)
    except goalflight_journal.JournalError:
        raise
    except (OSError, RuntimeError, ValueError) as exc:
        return startup_fail("startup-failed", exc)
    try:
        goalflight_wake.activate_monitor_state(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            heartbeat_s=heartbeat_s,
            dead_after_s=dead_after_s,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        waiter.close()
        stdout_alive = True
        try:
            stdout_alive = _write_follow_record(
                _follow_fault_record("state-unavailable", exc),
                stream=sys.stdout,
            )
            if not stdout_alive:
                _silence_broken_stdout(sys.stdout)
        except (FollowWriteStalled, OSError):
            pass
        print(f"follow: durable monitor state unavailable: {exc}", file=sys.stderr)
        return 2 if stdout_alive else 0
    death_watch = _ListenerDeathWatch()
    death_watch.install()
    _emit_supervised_armed()
    notifier = _new_journal_notifier(wake_mode, authority.path)
    journal_gate = _JournalChangeGate(authority.path)
    def current_reader_wal_identity() -> tuple[int, int] | None:
        try:
            info = Path(f"{authority.path}-wal").stat()
        except FileNotFoundError:
            return None
        except OSError:
            return None
        return int(info.st_dev), int(info.st_ino)

    reader_wal_identity = (
        current_reader_wal_identity() if wake_mode != "poll" else None
    )
    reader_recovery_pending = False

    def retry_reader_after_wal_replacement(
        previous_identity: tuple[int, int] | None,
    ) -> bool:
        nonlocal reader_wal_identity, reader_recovery_pending
        if wake_mode == "poll" or reader_recovery_pending:
            return False
        try:
            authority.path.stat()
        except OSError:
            return False
        current_identity = current_reader_wal_identity()
        if current_identity == previous_identity:
            return False
        _reset_persistent_journal_reader(authority)
        reader_wal_identity = current_identity
        reader_recovery_pending = True
        return True

    heartbeat_seq = 0
    next_heartbeat = time.monotonic()
    last_frontier_signature: str | None = None
    last_frontier_at = float("-inf")
    journal_tolerance = _JournalBusyTolerance(
        LISTENER_JOURNAL_TOLERANCE_S,
        LISTENER_JOURNAL_BACKOFF_CAP_S,
    )
    pending_report = goalflight_wake.recover_pending_report_state(
        project_root,
        controller_label=label,
        lease_nonce=nonce,
    )
    # Follow never takes over and never emits pending-at-arm, so only an
    # acknowledged boundary is a delivery watermark it can honour. claimed
    # and reported prove a local flush, not that this monitor saw the mail.
    arm_high = (
        dict(pending_report.positions)
        if pending_report is not None and pending_report.phase == "acknowledged"
        else {}
    )
    # This stdout owner alone knows these deliveries. Never persist them or
    # advance the journal: a replacement must replay unacknowledged mail.
    delivered: set[tuple[str, int, str]] = set()
    seen_rewinds: dict[str, int] = {}
    active_carrier_errors: dict[tuple[str, str], dict[str, object]] = {}
    active_pending_projections: set[tuple[str, str]] = set()
    ring_retry_pending = False
    ring_retry_candidate = None
    reset_owner_ring = True

    def emit(record: dict[str, object]) -> bool:
        alive = _write_follow_record(record, stream=sys.stdout)
        if not alive:
            _silence_broken_stdout(sys.stdout)
            return False
        try:
            goalflight_wake.record_monitor_emit(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
                record_kind=str(record.get("kind") or "unknown"),
            )
        except (OSError, RuntimeError, ValueError) as exc:
            raise FollowStateError(str(exc)) from exc
        return alive

    def fail(
        reason: str,
        detail: object,
        *,
        code: int,
        write_stdout: bool = True,
    ) -> int:
        # Release the generation lock before publishing fault state. A watcher
        # may wake and run the supplied re-arm command immediately; observing
        # the fault must never race a holder that has already decided to exit.
        waiter.close()
        # Fault publication is secondary to the stdout death/fault record.
        # Keep that record publishable, but never make lost monitor state
        # invisible: permanent payload bugs and transient I/O both surface.
        _record_monitor_fault_before_final_event(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            reason=reason,
            detail=detail,
        )
        stdout_alive = True
        if write_stdout:
            try:
                stdout_alive = _write_follow_record(
                    _follow_fault_record(reason, detail),
                    stream=sys.stdout,
                )
                if not stdout_alive:
                    _silence_broken_stdout(sys.stdout)
            except (FollowWriteStalled, OSError):
                pass
        print(f"follow: {reason}: {detail}", file=sys.stderr)
        return code if stdout_alive else 0

    try:
        while True:
            fatal = death_watch.fatal_signum
            if fatal is not None:
                waiter.close()
                emit(
                    {
                        "kind": "event",
                        "payload": {
                            "type": "listener-exit",
                            "reason": "signal",
                            "signal": _listener_signal_name(fatal),
                        },
                    }
                )
                return listener_posix_signal_exit_code(fatal)
            holder_alive = goalflight_wake.lease_holder_alive(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
                prune_dead=False,
            )
            if holder_alive is False:
                emit(
                    {
                        "kind": "event",
                        "payload": {
                            "type": "listener-exit",
                            "reason": "stale-lease",
                        },
                    }
                )
                return 3
            wal_identity_before_pass = reader_wal_identity
            delivered_before_pass = len(delivered)
            try:
                journal_changed = journal_gate.changed(
                    authority._data_version(),
                    reader_connection=authority._reader_connection,
                )
                if journal_gate.wal_replaced:
                    if not reader_recovery_pending:
                        _reset_persistent_journal_reader(authority)
                        reader_wal_identity = current_reader_wal_identity()
                        wal_identity_before_pass = reader_wal_identity
                    journal_changed = True
                scan_due = (
                    journal_changed
                    or bool(active_carrier_errors)
                    or bool(active_pending_projections)
                    or journal_tolerance.degraded
                )
                lease = authority.active_lease(label)
                if lease is None or lease.nonce != nonce:
                    emit(
                        {
                            "kind": "event",
                            "payload": {
                                "type": "listener-exit",
                                "reason": "stale-lease",
                            },
                        }
                    )
                    return 3
                if scan_due:
                    rewinds = authority._cursor_rewinds(label)
                    changed_streams = {
                        stream for stream, version in rewinds.items()
                        if version != seen_rewinds.get(stream, 0)
                    }
                    if changed_streams:
                        # A rewind can commit between the previous evidence read
                        # and peek, leaving its new-version ring claimed before
                        # delivery memory was invalidated. Reclaim that reservation.
                        reset_owner_ring = True
                        delivered.difference_update(
                            identity for identity in tuple(delivered)
                            if identity[0] in changed_streams
                        )
                        for stream in changed_streams:
                            arm_high.pop(stream, None)
                    seen_rewinds = rewinds
                    # A fresh peek selects candidates; delivery rechecks positions
                    # because carrier reads and stdout writes can span advances.
                    snapshot = authority.cursor_peek(label, nonce=nonce, limit=1000)
                    candidate_rows = [
                        item
                        for item in snapshot.items
                        if str(item.get("wake_class") or "") == "waking"
                        and int(item.get("stream_seq") or 0)
                        > arm_high.get(str(item.get("stream_id") or ""), 0)
                    ]
                    carrier_errors: list[dict[str, object]] = []
                    attention_by_id = _attention_items_for_rows(
                        authority,
                        snapshot.items,
                    )
                    deliverable = _deliverable_rows(
                        authority,
                        list(snapshot.items),
                        controller_label=label,
                        attention_by_id=attention_by_id,
                        carrier_errors=carrier_errors,
                    )
                    candidate_ids = {id(row) for row in candidate_rows}
                    visible: list[tuple[dict, dict]] | None = _foreign_controller_items(
                        [pair for pair in deliverable if id(pair[0]) in candidate_ids],
                        controller_label=label,
                        lease_nonce=nonce,
                    )
                    new_carrier_error = False
                    pending_behind_stuck = _pending_behind_stuck_rows(
                        list(snapshot.items)
                    )
                    pending_projections: set[tuple[str, str]] = set()
                    pending_reported_streams: set[str] = set()
                    for error in carrier_errors:
                        identity = (
                            str(error.get("carrier_path") or ""),
                            str(error.get("error") or error.get("reason") or ""),
                        )
                        if (
                            error.get("status") == "STUCK"
                            and error.get("code") == "projection_pending"
                        ):
                            pending_projections.add(identity)
                            if identity not in active_pending_projections:
                                pending_record = {
                                    "kind": "event",
                                    "payload": {
                                        "type": "pending-projection",
                                        "reason": "pending-projection",
                                        "pending_projection": {
                                            "stream_id": error.get("stream_id"),
                                            "stream_seq": error.get("stream_seq"),
                                        },
                                    },
                                }
                                if not emit(pending_record):
                                    return 0
                                stream_id = str(error.get("stream_id") or "")
                                if stream_id:
                                    for pending in pending_behind_stuck:
                                        if pending["stream_id"] != stream_id:
                                            continue
                                        pending_record = _fit_follow_record(
                                            {
                                                "kind": "event",
                                                "payload": {
                                                    "type": "pending-projection",
                                                    "reason": "pending_behind_stuck",
                                                    "pending_behind_stuck": {
                                                        "id": _truncate_utf8(pending["id"], 72),
                                                        "stream_id": _truncate_utf8(pending["stream_id"], 72),
                                                        "stream_seq": pending["stream_seq"],
                                                        "type": _truncate_utf8(pending["type"], 40),
                                                    },
                                                },
                                            },
                                            shrink_fields=("reason",),
                                        )
                                        if not emit(pending_record):
                                            return 0
                            continue
                        if identity not in active_carrier_errors:
                            fault_record = _follow_fault_record(
                                "carrier-corrupt",
                                f"{identity[0]}: {identity[1]}",
                            )
                            fault_payload = fault_record["payload"]
                            assert isinstance(fault_payload, dict)
                            for key in (
                                "dispatch_id",
                                "stream_id",
                                "stream_seq",
                            ):
                                if error.get(key) is not None:
                                    fault_payload[key] = (
                                        int(error[key])
                                        if key == "stream_seq"
                                        else _truncate_utf8(error[key], 72)
                                    )
                            fault_payload["stuck_reason"] = _truncate_utf8(
                                error.get("reason") or error.get("error") or "STUCK",
                                180,
                            )
                            fault_record = _fit_follow_record(
                                fault_record,
                                shrink_fields=(
                                    "detail",
                                    "stuck_reason",
                                    "stream_id",
                                    "dispatch_id",
                                    "reason",
                                ),
                            )
                            if not emit(fault_record):
                                return 0
                            stream_id = str(error.get("stream_id") or "")
                            if (
                                error.get("status") == "STUCK"
                                and stream_id
                                and stream_id not in pending_reported_streams
                            ):
                                pending_reported_streams.add(stream_id)
                                for pending in pending_behind_stuck:
                                    if pending["stream_id"] != stream_id:
                                        continue
                                    pending_record = _fit_follow_record(
                                        {
                                            "kind": "event",
                                            "payload": {
                                                "type": "listener-fault",
                                                "reason": "pending_behind_stuck",
                                                "pending_behind_stuck": {
                                                    "id": _truncate_utf8(pending["id"], 72),
                                                    "stream_id": _truncate_utf8(pending["stream_id"], 72),
                                                    "stream_seq": pending["stream_seq"],
                                                    "type": _truncate_utf8(pending["type"], 40),
                                                },
                                            },
                                        },
                                        shrink_fields=("reason",),
                                    )
                                    if not emit(pending_record):
                                        return 0
                            new_carrier_error = True
                        active_carrier_errors[identity] = error
                    active_pending_projections = pending_projections
                    active_carrier_errors = {
                        (
                            str(error.get("carrier_path") or ""),
                            str(error.get("error") or error.get("reason") or ""),
                        ): error
                        for error in carrier_errors
                        if error.get("code") != "projection_pending"
                    }
                    if new_carrier_error:
                        next_heartbeat = time.monotonic() + heartbeat_s
                elif ring_retry_pending and ring_retry_candidate is not None:
                    # A sibling already owns this cursor version's ring. Retry
                    # only the cheap reservation against the snapshot we saw;
                    # the journal gate remains responsible for refreshing it.
                    snapshot, visible = ring_retry_candidate
                else:
                    visible = []
                try:
                    if scan_due or ring_retry_pending:
                        if reset_owner_ring:
                            # The exclusive monitor slot proves the prior follow
                            # owner is gone. Its pipe flush cannot prove delivery
                            # through the supervisor to this host. Release only the
                            # matching unread reservation, never journal consumption.
                            if snapshot.items:
                                goalflight_wake.release_ring_claim(
                                    project_root,
                                    controller_label=label,
                                    cursor_version=snapshot.cursor_version,
                                )
                            reset_owner_ring = False
                        alive, emitted_event, candidate_settled = _emit_claimed_follow_events(
                            project_root,
                            authority=authority,
                            controller_label=label,
                            cursor_version=snapshot.cursor_version,
                            visible=visible,
                            emit=emit,
                            delivered=delivered,
                        )
                        ring_retry_pending = bool(visible) and not candidate_settled
                        ring_retry_candidate = (
                            (snapshot, visible) if ring_retry_pending else None
                        )
                    else:
                        alive, emitted_event = True, False
                except (
                    goalflight_journal.JournalBusy,
                    goalflight_journal.JournalDisappeared,
                    goalflight_journal.JournalIOError,
                    goalflight_journal.JournalIntegrityError,
                    goalflight_journal.JournalUpgradeRequired,
                ):
                    # Delivery's position reads share peek's busy tolerance.
                    raise
                except (OSError, RuntimeError, ValueError) as exc:
                    return fail("ring-stamp-unavailable", exc, code=2)
            except goalflight_journal.CASMismatch as exc:
                current_lease = authority.active_lease(label)
                if current_lease is None or current_lease.nonce != nonce:
                    emit(
                        {
                            "kind": "event",
                            "payload": {
                                "type": "listener-exit",
                                "reason": "stale-lease",
                            },
                        }
                    )
                    return 3
                return fail("lease-cursor-mismatch", exc, code=3)
            except goalflight_journal.JournalUpgradeRequired as exc:
                return fail("journal-upgrade-required", exc, code=2)
            except goalflight_journal.JournalDisappeared as exc:
                # Verified absence never recovers in place; a blanket retry
                # would spin forever against a deleted journal.
                return fail(_journal_failure_reason(exc), exc, code=2)
            except goalflight_journal.JournalIOError as exc:
                if retry_reader_after_wal_replacement(wal_identity_before_pass):
                    visible = []
                    alive = True
                    emitted_event = len(delivered) > delivered_before_pass
                    if emitted_event:
                        next_heartbeat = time.monotonic() + heartbeat_s
                else:
                    # A reader that failed again after its single replacement
                    # recovery is a persistent failure and follows the normal
                    # fatal exit below.
                    return fail(_journal_failure_reason(exc), exc, code=2)
            except sqlite3.OperationalError as exc:
                if retry_reader_after_wal_replacement(wal_identity_before_pass):
                    visible = []
                    alive = True
                    emitted_event = len(delivered) > delivered_before_pass
                    if emitted_event:
                        next_heartbeat = time.monotonic() + heartbeat_s
                else:
                    return fail("journal-unavailable", exc, code=2)
            except goalflight_journal.JournalBusy as exc:
                first = not journal_tolerance.degraded
                if not journal_tolerance.note_failure(exc):
                    return fail(_journal_failure_reason(exc), exc, code=2)
                if first and not emit(
                    _follow_degraded_record(
                        journal_tolerance.reason,
                        exc,
                        journal_tolerance.tolerance_s,
                    )
                ):
                    return 0
                visible = None
            except goalflight_journal.JournalError:
                raise
            except ValueError as exc:
                return fail("journal-unavailable", exc, code=2)
            else:
                reader_recovery_pending = False
                recovered_s = journal_tolerance.note_success()
                if recovered_s is not None:
                    if not emit(
                        _follow_recovered_record(
                            journal_tolerance.reason, recovered_s
                        )
                    ):
                        return 0
                    # The recovery record just spoke for this interval.
                    next_heartbeat = time.monotonic() + heartbeat_s
            if visible is None:
                # Degraded iteration: the heartbeat must keep beating. It is
                # the watchdog's only liveness witness while the journal is
                # contended; dropping it would turn journal load into a false
                # follow-death and a pointless re-arm.
                now = time.monotonic()
                if now >= next_heartbeat:
                    heartbeat_seq += 1
                    if not emit(_follow_heartbeat_record(heartbeat_seq, heartbeat_s)):
                        return 0
                    next_heartbeat = time.monotonic() + heartbeat_s
                delay = journal_tolerance.backoff_s(poll_s)
                time.sleep(
                    _follow_wait_timeout(
                        delay,
                        now=time.monotonic(),
                        next_heartbeat=next_heartbeat,
                    )
                )
                continue

            if not alive:
                return 0
            now = time.monotonic()
            if emitted_event:
                # A heartbeat means the interval was idle.  Deferring it also
                # keeps an event from batching with a contradictory idle beat.
                next_heartbeat = now + heartbeat_s
            elif now >= next_heartbeat:
                for identity in active_carrier_errors:
                    if not emit(
                        _follow_fault_record(
                            "carrier-corrupt",
                            f"{identity[0]}: {identity[1]}",
                        )
                    ):
                        return 0
                heartbeat_seq += 1
                if not emit(_follow_heartbeat_record(heartbeat_seq, heartbeat_s)):
                    return 0
                frontier = _follow_frontier_snapshot(task_store)
                signature = _follow_frontier_signature(frontier)
                if (
                    signature != last_frontier_signature
                    or now - last_frontier_at >= frontier_floor_s
                ):
                    if not emit(frontier):
                        return 0
                    last_frontier_signature = signature
                    last_frontier_at = now
                next_heartbeat = time.monotonic() + heartbeat_s
            delay = _follow_wait_timeout(
                poll_s,
                now=time.monotonic(),
                next_heartbeat=next_heartbeat,
            )
            if notifier is not None and notifier.active:
                delay = _follow_wait_timeout(
                    WAKE_NOTIFY_SAFETY_POLL_S,
                    now=time.monotonic(),
                    next_heartbeat=next_heartbeat,
                )
                if ring_retry_pending:
                    delay = min(delay, poll_s)
                notifier.wait(delay)
                if notifier.take_wal_replacement() and not reader_recovery_pending:
                    _reset_persistent_journal_reader(authority)
                    reader_wal_identity = current_reader_wal_identity()
            else:
                time.sleep(delay)
    except FollowWriteStalled as exc:
        return fail("stdout-backpressure", exc, code=2, write_stdout=False)
    except FollowStateError as exc:
        return fail("state-unavailable", exc, code=2)
    except goalflight_journal.JournalUpgradeRequired as exc:
        return fail("journal-upgrade-required", exc, code=2)
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        return fail(_journal_failure_reason(exc), exc, code=2)
    except goalflight_journal.JournalError:
        raise
    except (OSError, RuntimeError, ValueError) as exc:
        return fail("stream-runtime", exc, code=2)
    finally:
        try:
            waiter.close()
        finally:
            try:
                if notifier is not None:
                    notifier.close()
            finally:
                try:
                    reader_connection = getattr(authority, "_reader_connection", None)
                    if reader_connection is not None:
                        authority._reader_connection = None
                        authority._reader_pid = None
                        reader_connection.close()
                finally:
                    death_watch.restore()


def _cmd_watch_follow(
    args,
    *,
    project_root: Path,
    label: str,
    nonce: str,
    poll: float,
    journal_tolerance: _JournalBusyTolerance,
) -> int:
    """Observe durable follow age without joining the doorbell delivery pool."""
    import goalflight_journal  # type: ignore

    stdout_refusal = _follow_stdout_refusal(sys.stdout)
    if stdout_refusal:
        print(f"listen: refused: {stdout_refusal}", file=sys.stderr)
        return 2
    ignored = []
    if getattr(args, "listener_slots", None) is not None:
        ignored.append("--listener-slots")
    # Only complain about a flag the caller actually TYPED. --report-pending
    # defaults on now, so testing its value here would print "ignoring
    # --report-pending" on every watchdog arm — a warning about a choice nobody
    # made, on the one mode where the option is meaningless.
    if any(a in ("--report-pending", "--no-report-pending") for a in sys.argv[1:]):
        ignored.append("--report-pending")
    if ignored:
        backup_command = goalflight_wake.persistent_backup_start_command(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
        )
        action = _wake_recovery_action(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            component_command=backup_command,
        )
        if action["kind"] == "restart-supervisor":
            print(
                "listen: --watch-follow is watchdog-only and does not deliver "
                f"mail; ignoring {', '.join(ignored)}; the supervisor owns "
                "backup replacement",
                file=sys.stderr,
            )
        elif action["kind"] == "arm-component":
            print(
                "listen: --watch-follow is watchdog-only and does not deliver mail; "
                f"ignoring {', '.join(ignored)}; arm the backup separately: "
                f"{backup_command}",
                file=sys.stderr,
            )
        else:
            print(
                "listen: --watch-follow is watchdog-only and does not deliver "
                f"mail; ignoring {', '.join(ignored)}; {action['instruction']}",
                file=sys.stderr,
            )

    def startup_degraded(exc: BaseException) -> None:
        print(
            f"listen: {journal_tolerance.reason}: watchdog degraded; "
            f"journal busy within {journal_tolerance.tolerance_s:g}s continuous-"
            f"failure window (outage-to-exit bound "
            f"{LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S:g}s plus scheduler delay): {exc}",
            file=sys.stderr,
        )

    def startup_recovered(degraded_s: float) -> None:
        print(
            f"listen: watchdog recovered after {degraded_s:.1f}s of journal busy",
            file=sys.stderr,
        )

    try:
        authority = _retry_listener_journal_busy(
            lambda: goalflight_journal.Journal(
                project_root,
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
        waiter = goalflight_wake.register_watchdog_waiter(
            project_root,
            controller_label=label,
            generation_key=nonce,
        )
    except BlockingIOError:
        print(
            "listen: this controller generation already has a live follow watchdog",
            file=sys.stderr,
        )
        return 3
    except goalflight_journal.JournalUpgradeRequired:
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        print(
            f"listen: {_journal_failure_reason(exc)}: watchdog registration failed: {exc}",
            file=sys.stderr,
        )
        return 2
    except goalflight_journal.JournalError:
        raise
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"listen: watchdog registration failed: {exc}", file=sys.stderr)
        return 2
    death_watch = _ListenerDeathWatch()
    death_watch.install()
    _emit_supervised_armed()

    started = time.monotonic()
    startup_state_stamp = goalflight_wake.monitor_state_stamp(
        project_root,
        controller_label=label,
    )
    monitor_unreadable = False
    monitor_unreadable_since = 0.0
    state_grace = (
        0.1
        if os.environ.get("GOALFLIGHT_TEST_MODE") == "1"
        else FOLLOW_STATE_START_GRACE_SECS
    )
    detached_grace = _listener_startup_grace_s()
    parent_pid = os.getppid()
    deadline = (
        started + float(args.timeout_s)
        if args.timeout_s and float(args.timeout_s) > 0
        else None
    )

    def finish_orphaned_watchdog(code: int) -> int:
        # Recovery guidance becomes actionable as soon as stderr is visible.
        # Release the generation lock first so a replacement cannot observe
        # this orphan, did-not-arm, and permanently stop the slot.
        waiter.close()
        command = goalflight_wake.follow_watchdog_start_command(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
        )
        action = _wake_recovery_action(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            component_command=command,
            parent_gone=True,
        )
        if action["kind"] == "restart-supervisor":
            if action["state"] == goalflight_wake.SUPERVISOR_ABSENT:
                print(
                    "DETACHED WATCHDOG: supervisor parent is gone; "
                    f"{action['instruction']}",
                    file=sys.stderr,
                )
            else:
                print(
                    "DETACHED WATCHDOG: supervisor owns replacement; exiting",
                    file=sys.stderr,
                )
        elif action["kind"] == "arm-component":
            print(
                "DETACHED WATCHDOG: my exit wakes nobody; re-arm as a "
                f"tracked background task: {command}",
                file=sys.stderr,
            )
        else:
            print(
                "DETACHED WATCHDOG: my exit wakes nobody; "
                f"{action['instruction']}",
                file=sys.stderr,
            )
        return code

    try:
        while True:
            fatal = death_watch.fatal_signum
            if fatal is not None:
                waiter.close()
                payload = {
                    "kind": "event",
                    "payload": {
                        "type": "listener-exit",
                        "reason": "signal",
                        "signal": _listener_signal_name(fatal),
                    },
                }
                _write_follow_record(payload, stream=sys.stdout)
                return listener_posix_signal_exit_code(fatal)
            current_parent = os.getppid()
            if current_parent == 1:
                if time.monotonic() - started >= detached_grace:
                    return finish_orphaned_watchdog(DETACHED_LISTENER_EXIT_CODE)
            elif current_parent != parent_pid:
                return finish_orphaned_watchdog(3)
            if _stdio_peer_gone(sys.stdout):
                if current_parent == 1 or current_parent != parent_pid:
                    return finish_orphaned_watchdog(3)
                print(
                    "listen: orphaned: controlling stdout closed; tracked task is gone",
                    file=sys.stderr,
                )
                # Supervised: stdout is the supervisor pipe we still hold.
                # A hit is a shutdown race; classified orphaned-stdout.
                return 3
            if deadline is not None and time.monotonic() >= deadline:
                return 1

            try:
                lease = authority.active_lease(label)
            except (
                goalflight_journal.JournalDisappeared,
                goalflight_journal.JournalIOError,
            ):
                # Fatal via the outer handler: verified absence never recovers
                # in place. JournalIOError is either an immediate identity/stat
                # I/O failure, an immediate verified permission denial during
                # journal open, or exhausted present-path open retries; neither
                # is SQLite contention.
                raise
            except goalflight_journal.JournalBusy as exc:
                first = not journal_tolerance.degraded
                if not journal_tolerance.note_failure(exc):
                    # Past the tolerance window: the outer handler exits 2 with
                    # the same record this failure produced before tolerance.
                    raise
                if first:
                    print(
                        f"listen: {journal_tolerance.reason}: watchdog degraded; "
                        "journal busy within "
                        f"{journal_tolerance.tolerance_s:g}s continuous-failure "
                        "window (outage-to-exit bound "
                        f"{LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S:g}s plus "
                        f"scheduler delay): {exc}",
                        file=sys.stderr,
                    )
                time.sleep(journal_tolerance.backoff_s(poll))
                continue
            except (
                goalflight_journal.JournalDisappeared,
                goalflight_journal.JournalIOError,
            ):
                raise
            recovered_s = journal_tolerance.note_success()
            if recovered_s is not None:
                print(
                    f"listen: watchdog recovered after {recovered_s:.1f}s "
                    "of journal busy",
                    file=sys.stderr,
                )
            if lease is None or lease.nonce != nonce:
                print(
                    "listen: stale-lease: watchdog generation is no longer active",
                    file=sys.stderr,
                )
                return 3
            if goalflight_wake.lease_holder_alive(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
                prune_dead=False,
            ) is False:
                print(
                    "listen: stale-lease: controller lease holder is gone",
                    file=sys.stderr,
                )
                return 3
            follow_status = goalflight_wake.monitor_status(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            elapsed = time.monotonic() - started
            current_state_stamp = goalflight_wake.monitor_state_stamp(
                project_root,
                controller_label=label,
            )
            if follow_status and follow_status.get("state") == "unreadable":
                if not monitor_unreadable:
                    monitor_unreadable = True
                    monitor_unreadable_since = time.monotonic()
                    reason = _follow_status_reason(follow_status)
                    detail = ""
                    fault = follow_status.get("fault")
                    if isinstance(fault, dict):
                        detail = str(fault.get("detail") or "")
                    alive = _write_follow_record(
                        _follow_degraded_record(
                            reason,
                            detail or "durable follow state could not be read",
                            journal_tolerance.tolerance_s,
                        ),
                        stream=sys.stdout,
                    )
                    if not alive:
                        _silence_broken_stdout(sys.stdout)
                        return 2
                time.sleep(poll)
                continue
            if monitor_unreadable:
                degraded_s = time.monotonic() - monitor_unreadable_since
                monitor_unreadable = False
                alive = _write_follow_record(
                    _follow_recovered_record("monitor-state-io", degraded_s),
                    stream=sys.stdout,
                )
                if not alive:
                    _silence_broken_stdout(sys.stdout)
                    return 2
            preexisting_dead_state = (
                elapsed < state_grace
                and current_state_stamp == startup_state_stamp
                and (
                    follow_status is None
                    or follow_status.get("state") in {"fault", "stale"}
                )
            )
            if follow_status is None and not preexisting_dead_state:
                follow_status = {
                    "state": "fault",
                    "age_s": elapsed,
                    "dead_after_s": state_grace,
                    "fault": {
                        "reason": "state-unavailable",
                        "detail": "durable follow state is missing or invalid",
                    },
                }
            if (
                not preexisting_dead_state
                and follow_status is not None
                and _follow_status_is_readable_dead(follow_status)
            ):
                payload = _follow_dead_record(
                    follow_status,
                    project_root=project_root,
                    controller_label=label,
                    lease_nonce=nonce,
                    rearm_command=goalflight_wake.follow_start_command(
                        project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                    ),
                )
                # This flushed line wakes the controller immediately. Stop
                # counting this exiting watchdog before that coverage read.
                waiter.close()
                alive = _write_follow_record(payload, stream=sys.stdout)
                if not alive:
                    _silence_broken_stdout(sys.stdout)
                return 0
            time.sleep(poll)
    except goalflight_journal.JournalUpgradeRequired:
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        print(
            f"listen: {_journal_failure_reason(exc)}: watchdog runtime failed: {exc}",
            file=sys.stderr,
        )
        return 2
    except goalflight_journal.JournalError:
        raise
    except (
        FollowWriteStalled,
        OSError,
        RuntimeError,
        ValueError,
    ) as exc:
        print(f"listen: watchdog runtime failed: {exc}", file=sys.stderr)
        return 2
    finally:
        waiter.close()
        death_watch.restore()


def cmd_listen(args) -> int:
    """One-shot journal cursor listener; its exit is the wake.

    Self-resolves the journal ACTIVE lease when ``--lease-nonce`` is omitted.

    ``--listener-slots`` / ``$GOALFLIGHT_LISTENER_SLOTS`` is a live-depth
    ceiling. A new waiter must not raise concurrent listeners above that
    target. Replacing a released (dead) slot is fine. An extra arm that
    would exceed the cap fails closed with exit 3; the stderr names the
    cap and says this is contention protection, not a ring.

    Exit 3 is also returned when the watchdog slot is already held, when
    the child is orphaned (parent changed, or controlling stdout closed),
    and when the lease generation has gone stale. A caller that branches
    on 3 must read the accompanying stderr reason rather than assuming
    mail; re-arming blindly on 3 will loop on the orphaned and stale-lease
    cases.

    Exit 5 is settled did-not-arm: a dead or mismatched lease nonce, or no
    live controller lease. It is not a ring (0), not a retryable journal
    fault (2), and not contention (3). Unreadable journal/holder state stays
    2 with ``journal-unavailable`` / ``journal-io-failure`` so a caller can
    retry; collapsing that into 5 would tear the pool down on a busy read.
    """
    import goalflight_journal  # type: ignore
    import goalflight_session_status as sessions  # type: ignore
    import goalflight_task  # type: ignore

    prefix = _listen_cli_name()
    project_root = goalflight_task.resolve_project_root(args.project_root or str(Path.cwd()))
    label = sessions.resolve_controller_label(
        args.controller_label,
        project_root=project_root,
    )
    if not label:
        print(f"{prefix}: controller label is unavailable", file=sys.stderr)
        return 2
    explicit_nonce = str(getattr(args, "lease_nonce", None) or "").strip() or None
    test_mode = os.environ.get("GOALFLIGHT_TEST_MODE") == "1"
    poll = max(0.01 if test_mode else 0.5, float(args.poll_secs or 5.0))
    watch_follow = bool(getattr(args, "watch_follow", False))
    listener_role = "watchdog" if watch_follow else "listener"
    journal_tolerance = _JournalBusyTolerance(
        LISTENER_JOURNAL_TOLERANCE_S,
        LISTENER_JOURNAL_BACKOFF_CAP_S,
    )

    def startup_degraded(exc: BaseException) -> None:
        print(
            f"listen: {journal_tolerance.reason}: {listener_role} degraded; "
            f"journal busy within {journal_tolerance.tolerance_s:g}s continuous-"
            f"failure window (outage-to-exit bound "
            f"{LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S:g}s plus scheduler delay): {exc}",
            file=sys.stderr,
        )

    def startup_recovered(degraded_s: float) -> None:
        print(
            f"listen: {listener_role} recovered after {degraded_s:.1f}s "
            "of journal busy",
            file=sys.stderr,
        )

    try:
        resolved = _retry_listener_journal_busy(
            lambda: _resolve_listen_auto_lease(
                project_root,
                controller_label=label,
                explicit_nonce=explicit_nonce,
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
    except goalflight_journal.JournalUpgradeRequired as exc:
        if getattr(exc, "pending_migration", False):
            return _listen_pending_migration_exit(prefix, exc)
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        reason = _journal_failure_reason(exc)
        if reason in {"journal-unavailable", "journal-io-failure"}:
            print(
                f"{prefix}: {reason}: could not confirm a live controller lease; "
                "this is retryable, not a dead nonce",
                file=sys.stderr,
            )
        else:
            print(f"{prefix}: {reason}: {exc}", file=sys.stderr)
        return 2
    if not resolved.get("claimed"):
        return _listen_unclaimed_exit(
            prefix, resolved, explicit_nonce=explicit_nonce
        )
    nonce = str(resolved.get("nonce") or "").strip()
    if not nonce:
        print(f"{prefix}: active controller lease is unavailable", file=sys.stderr)
        return 2
    args.project_root = str(project_root)
    args.controller_label = label
    args.lease_nonce = nonce
    if watch_follow:
        return _cmd_watch_follow(
            args,
            project_root=project_root,
            label=label,
            nonce=nonce,
            poll=poll,
            journal_tolerance=journal_tolerance,
        )
    try:
        listener_slots = goalflight_wake.listener_slot_count(
            getattr(args, "listener_slots", None)
        )
    except ValueError as exc:
        print(f"listen: {exc}", file=sys.stderr)
        return 2
    deadline = (
        time.monotonic() + float(args.timeout_s)
        if args.timeout_s and float(args.timeout_s) > 0
        else None
    )
    try:
        authority = _retry_listener_journal_busy(
            lambda: goalflight_journal.Journal(
                project_root,
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
        test_start_token = (
            os.environ.get("GOALFLIGHT_TEST_LISTENER_START_TOKEN")
            if test_mode
            else None
        )
        identity = (
            {"pid": os.getpid(), "start_token": test_start_token}
            if test_start_token
            else goalflight_compat.process_start_identity(os.getpid())
        )
        if not isinstance(identity, dict) or not identity.get("start_token"):
            raise MessageError("listener process identity is unavailable")
        parent_pid = os.getppid()
    except goalflight_journal.JournalUpgradeRequired as exc:
        if getattr(exc, "pending_migration", False):
            return _listen_pending_migration_exit(prefix, exc)
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        print(f"listen: {_journal_failure_reason(exc)}: {exc}", file=sys.stderr)
        return 2
    except goalflight_journal.JournalError:
        raise
    except (MessageError, ValueError) as exc:
        print(f"listen: {exc}", file=sys.stderr)
        return 2

    # Polling must not reopen a SQLite connection each cycle: the read helpers
    # otherwise open and close one for every lease and cursor probe, and that
    # close path can flush journal pages even when this listener changed
    # nothing. Keep the writer for arm/exit lifecycle mutations and use one
    # persistent read-only client for steady-state probes.
    try:
        read_authority = _retry_listener_journal_busy(
            lambda: goalflight_journal.Journal.open_reader(
                project_root,
                persistent=True,
                retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
            ),
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
    except goalflight_journal.JournalUpgradeRequired as exc:
        if getattr(exc, "pending_migration", False):
            return _listen_pending_migration_exit(prefix, exc)
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        print(f"listen: {_journal_failure_reason(exc)}: {exc}", file=sys.stderr)
        return 2

    def close_read_authority() -> None:
        if notifier is not None:
            notifier.close()
        connection = getattr(read_authority, "_reader_connection", None)
        if connection is not None:
            read_authority._reader_connection = None
            read_authority._reader_pid = None
            connection.close()

    notifier = None

    # Acquire the kernel witness before superseding journal coverage.  If the
    # ledger is unavailable, the incumbent listener remains both ARMED and
    # locked instead of being displaced by a replacement that cannot stay live.
    try:
        waiter = goalflight_wake.register_listener_waiter(
            project_root,
            controller_label=label,
            generation_key=nonce,
            slots=listener_slots,
        )
    except BlockingIOError as exc:
        holders = goalflight_wake.listener_slot_holder_pids(
            project_root,
            controller_label=label,
        )
        detail = exc.strerror or str(exc)
        # The grokbot wrapper deliberately has one slot, so a second arm
        # while that slot is held is a duplicate. For a multi-slot pool,
        # exhausting every slot is a ceiling refusal, not a duplicate claim.
        if holders and listener_slots == 1 and "listener-slots cap is" in detail:
            print(
                "listen: refused: live listener already holds this controller "
                f"slot pid(s)={','.join(map(str, holders))}; duplicate arm not started",
                file=sys.stderr,
            )
        else:
            print(f"listen: refused: {detail}", file=sys.stderr)
        return 3
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"listen: wake ledger registration failed: {exc}", file=sys.stderr)
        return 2

    # Fix the report-pending snapshot before publishing journal coverage.
    # Producers and controllers treat an ARMED coverage row as the listener's
    # readiness boundary; taking this snapshot afterwards lets an event posted
    # beyond that boundary leak into the pending report.
    arm_snapshot = None
    report_claim = None
    pending_report_settled = True
    prearmed_visible_items: list[tuple[dict, dict]] | None = None
    prearmed_materialized_items: list[tuple[dict, dict]] | None = None
    reported_carrier_errors: set[tuple[str, str]] = set()
    stuck_carrier_seen = False

    def listener_envelopes(
        source,
        rows: list[dict] | tuple[dict, ...],
        *,
        attention_by_id: dict[str, dict[str, object]] | None = None,
    ) -> list[tuple[dict, dict]]:
        nonlocal stuck_carrier_seen
        errors: list[dict[str, object]] = []
        items = _deliverable_rows(
            source,
            rows,
            repair_authority=authority,
            controller_label=label,
            attention_by_id=attention_by_id,
            carrier_errors=errors,
        )
        stuck_carrier_seen = stuck_carrier_seen or any(
            error.get("status") == "STUCK"
            for error in errors
        )
        pending_behind_stuck = _pending_behind_stuck_rows(list(rows))
        pending_reported_streams: set[str] = set()
        for error in errors:
            identity = (
                str(error.get("carrier_path") or ""),
                str(error.get("error") or error.get("reason") or ""),
            )
            if identity in reported_carrier_errors:
                continue
            reported_carrier_errors.add(identity)
            if (
                error.get("status") == "STUCK"
                and error.get("code") == "projection_pending"
            ):
                print(
                    json.dumps(
                        {
                            "kind": "event",
                            "payload": {
                                "type": "pending-projection",
                                "reason": "pending-projection",
                                "pending_projection": {
                                    "stream_id": error.get("stream_id"),
                                    "stream_seq": error.get("stream_seq"),
                                },
                            },
                        },
                        sort_keys=True,
                    ),
                    flush=True,
                )
                stream_id = str(error.get("stream_id") or "")
                if stream_id and stream_id not in pending_reported_streams:
                    pending_reported_streams.add(stream_id)
                    for pending in pending_behind_stuck:
                        if pending["stream_id"] != stream_id:
                            continue
                        print(
                            json.dumps(
                                {
                                    "kind": "event",
                                    "payload": {
                                        "type": "pending-projection",
                                        "reason": "pending_behind_stuck",
                                        "pending_behind_stuck": pending,
                                    },
                                },
                                sort_keys=True,
                            ),
                            flush=True,
                        )
            else:
                if error.get("status") == "STUCK":
                    print(
                        json.dumps(
                            {
                                "kind": "event",
                                "payload": {
                                    "type": "listener-fault",
                                    "dispatch_id": error.get("dispatch_id"),
                                    "stream_id": error.get("stream_id"),
                                    "stream_seq": error.get("stream_seq"),
                                    "reason": "carrier-corrupt",
                                    "stuck_reason": error.get("reason") or error.get("error"),
                                },
                            },
                            sort_keys=True,
                        ),
                        flush=True,
                    )
                    stream_id = str(error.get("stream_id") or "")
                    if stream_id and stream_id not in pending_reported_streams:
                        pending_reported_streams.add(stream_id)
                        for pending in pending_behind_stuck:
                            if pending["stream_id"] != stream_id:
                                continue
                            print(
                                json.dumps(
                                    {
                                        "kind": "event",
                                        "payload": {
                                            "type": "listener-fault",
                                            "reason": "pending_behind_stuck",
                                            "pending_behind_stuck": pending,
                                        },
                                    },
                                    sort_keys=True,
                                ),
                                flush=True,
                            )
                _emit_carrier_error(error)
        return items

    def arm_once():
        result = authority.arm_listener(
            label,
            nonce=nonce,
            pid=os.getpid(),
            start_token=str(identity["start_token"]),
            parent_pid=parent_pid,
        )
        if result.retryable:
            raise goalflight_journal.JournalBusy(
                result.reason or "listener coverage arm remained busy"
            )
        return result

    def pending_report_suppression() -> dict[str, int]:
        try:
            state = goalflight_wake.recover_pending_report_state(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            # A claim becomes a suppression boundary only after its report is
            # emitted to the controller; a merely claimed boundary is unseen.
            if state is None or state.phase != "reported":
                return {}
            # Unknown zombie state fails open here: a duplicate report is
            # recoverable by the controller, while hiding mail is not.
            if (
                goalflight_wake._pending_report_owner_liveness(state) is not True
                or goalflight_compat.pid_is_zombie(state.owner_pid) is not False
            ):
                return {}
            return dict(state.positions)
        except (
            OSError,
            RuntimeError,
            ValueError,
            goalflight_wake.PendingReportStateError,
        ):
            return {}

    try:
        if getattr(args, "report_pending", False):
            arm_snapshot = _retry_listener_journal_busy(
                lambda: authority.cursor_peek(label, nonce=nonce, limit=1000),
                busy_error=goalflight_journal.JournalBusy,
                tolerance=journal_tolerance,
                poll_s=poll,
                on_degraded=startup_degraded,
                on_recovered=startup_recovered,
            )
            persisted_state = goalflight_wake.recover_pending_report_state(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            if persisted_state is not None:
                # The claim never raises its water. Covered streams may drop
                # off so a replacement re-reports only the unconsumed remainder.
                pending_report_settled = persisted_state.phase == "acknowledged"
                if not pending_report_settled:
                    settled = _settle_pending_report_if_consumed(
                        authority,
                        project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                        claim_positions=persisted_state.positions,
                    )
                    if settled is True:
                        pending_report_settled = True
                    elif settled is False:
                        report_claim = goalflight_wake.acquire_pending_report(
                            project_root,
                            controller_label=label,
                            lease_nonce=nonce,
                        )
            elif arm_snapshot is not None and arm_snapshot.items:
                # Materialize before the durable claim: a query-stage busy or
                # carrier fault must not stamp a high-water no arm actually
                # reported. JSON still validates carriers; it only omits bodies
                # from the wake record.
                prearmed_items = _retry_listener_journal_busy(
                    lambda: listener_envelopes(
                        authority,
                        list(arm_snapshot.items),
                    ),
                    busy_error=goalflight_journal.JournalBusy,
                    tolerance=journal_tolerance,
                    poll_s=poll,
                    on_degraded=startup_degraded,
                    on_recovered=startup_recovered,
                )
                prearmed_materialized_items = prearmed_items
                reported_items = (
                    prearmed_items
                    if args.json
                    else _foreign_controller_items(
                        prearmed_items,
                        controller_label=label,
                        lease_nonce=nonce,
                    )
                )
                local_high = _cursor_positions_for_shown_rows(
                    list(arm_snapshot.items),
                    prearmed_items,
                )
                prearmed_visible_items = reported_items
                # The first arm publishes a complete claim atomically. A loser
                # reloads that claim's water and discards its later local water,
                # so mail arriving behind the winner remains ringable.
                if local_high:
                    report_claim = goalflight_wake.acquire_pending_report(
                        project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                        positions=local_high,
                        cursor_version=arm_snapshot.cursor_version,
                        stream_snapshots={
                            stream_id: snapshot
                            for stream_id, snapshot in arm_snapshot.stream_snapshots.items()
                            if stream_id in local_high
                        },
                    )
                    winner_state = goalflight_wake.recover_pending_report_state(
                        project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                    )
                    if winner_state is None:
                        raise MessageError("pending-report claim was not published")
                    pending_report_settled = winner_state.phase == "acknowledged"

        armed = _retry_listener_journal_busy(
            arm_once,
            busy_error=goalflight_journal.JournalBusy,
            tolerance=journal_tolerance,
            poll_s=poll,
            on_degraded=startup_degraded,
            on_recovered=startup_recovered,
        )
        if not armed.committed or not armed.value:
            raise MessageError(armed.reason or "listener coverage arm lost")
        coverage = dict(armed.value)
    except goalflight_journal.JournalUpgradeRequired:
        waiter.close()
        raise
    except (
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ) as exc:
        waiter.close()
        print(f"listen: {_journal_failure_reason(exc)}: {exc}", file=sys.stderr)
        return 2
    except goalflight_journal.JournalError:
        waiter.close()
        raise
    except (MessageError, OSError, RuntimeError, ValueError) as exc:
        waiter.close()
        print(f"listen: {exc}", file=sys.stderr)
        return 2

    coverage_id = str(coverage["coverage_id"])
    _emit_supervised_armed()
    listener_started = time.monotonic()
    detached_grace = _listener_startup_grace_s()
    watchdog_start_grace = (
        0.1
        if test_mode
        else FOLLOW_STATE_START_GRACE_SECS
    )
    watchdog_observed_live = False
    parent_gone_observed = False
    rearm_command = _exact_listener_command()
    death_watch = _ListenerDeathWatch()
    death_watch.install()
    wake_mode = _wake_mode()
    notifier = _new_journal_notifier(wake_mode, read_authority.path)
    journal_gate = (
        _JournalChangeGate(read_authority.path) if wake_mode == "gated" else None
    )

    def rearm_plan_after_release() -> dict[str, object] | None:
        try:
            status = goalflight_wake.coverage_status(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            live = status.get("portable_live_waiters", status.get("live_waiters"))
            target = int(
                status.get("portable_target_waiters")
                or status.get("target_waiters")
                or goalflight_wake.listener_slot_count()
            )
            plan = goalflight_wake.listener_depth_plan(
                live if isinstance(live, int) else None,
                target,
                rearm_command,
                work_in_flight=authority.care_work_exists(label),
            )
            plan["supervisor"] = goalflight_wake.supervisor_generation_state(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
                supervised_child=(
                    _is_supervised_child() and not parent_gone_observed
                ),
            )
            plan["supervised_child_orphaned"] = (
                _is_supervised_child() and parent_gone_observed
            )
            plan["supervise_command"] = goalflight_wake.coverage_supervise_command(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            return plan
        except goalflight_journal.JournalUpgradeRequired:
            raise
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ):
            raise
        except goalflight_journal.JournalError:
            raise
        except Exception:
            return None

    def emit_payload(payload: dict[str, object], *, detail: str | None = None) -> None:
        plan = None
        try:
            plan = rearm_plan_after_release()
        except (
            goalflight_journal.JournalBusy,
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ) as exc:
            payload["rearm_error"] = sanitize_display(exc, limit=180)
        except goalflight_journal.JournalError as exc:
            # Rearm enrichment is secondary. The exit payload is the evidence
            # operators need when the journal itself is unavailable.
            payload["rearm_error"] = sanitize_display(exc, limit=180)
        hint = ""
        if (
            plan
            and plan.get("work_in_flight")
            and (
                plan.get("missing") is None
                or int(plan.get("missing") or 0) > 0
            )
        ):
            action = goalflight_wake.supervisor_operator_action(
                str(plan["supervisor"]),
                component_command=str(plan["command"]),
                supervise_command=str(plan["supervise_command"]),
                supervised_child_orphaned=bool(
                    plan.get("supervised_child_orphaned")
                ),
            )
            if (
                plan.get("supervised_child_orphaned")
                and action["kind"] == "restart-supervisor"
                and action["state"] == goalflight_wake.SUPERVISOR_ABSENT
            ):
                hint = str(action["instruction"])
            else:
                hint = goalflight_wake.listener_floor_hint(
                    plan["live"] if isinstance(plan.get("live"), int) else None,
                    int(plan["target"]),
                    str(plan["command"]),
                    work_in_flight=True,
                    supervisor=str(plan["supervisor"]),
                    supervise_command=str(plan["supervise_command"]),
                )
            if action["kind"] == "arm-component":
                payload["rearm"] = {
                    "live": plan["live"],
                    "target": plan["target"],
                    "missing": plan["missing"],
                    "work_in_flight": plan["work_in_flight"],
                    "command": plan["command"],
                    "separate_tracked_tasks": plan["separate_tracked_tasks"],
                    "hint": hint,
                }
            elif hint:
                payload["wake_recovery_hint"] = hint
        if args.json:
            print(json.dumps(payload, sort_keys=True), flush=True)
        else:
            if detail or _is_supervised_child():
                suffix = f": {detail}" if detail else ""
                print(f"listen: {payload.get('reason')}{suffix}", file=sys.stderr)
            if hint:
                print(hint, file=sys.stderr)

    def finish(
        reason: str,
        *,
        code: int,
        detail: str | None = None,
        reopen_for_exit: bool = False,
    ) -> int:
        payload = {
            "kind": "exit",
            "reason": reason,
            "coverage_id": coverage_id,
            "detail": detail,
        }
        try:
            if waiter is not None:
                waiter.close()
            try:
                exit_authority = authority
                if reopen_for_exit:
                    # The old writer is fenced to the inode that was replaced. A
                    # validated fresh writer can close the copied coverage row when
                    # the replacement is a usable restore; otherwise finish still
                    # emits its exit record with the write failure attached.
                    exit_authority = goalflight_journal.Journal(
                        project_root,
                        retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
                        open_retry_budget_s=LISTENER_JOURNAL_BUSY_BUDGET_S,
                    )
                exited = exit_authority.exit_listener(coverage_id, reason=reason)
                if not exited.committed:
                    payload["coverage_exit_error"] = (
                        exited.reason or "coverage exit CAS lost"
                    )
            except (
                goalflight_journal.JournalBusy,
                goalflight_journal.JournalDisappeared,
                goalflight_journal.JournalIOError,
            ) as exc:
                payload["coverage_exit_error"] = sanitize_display(exc, limit=180)
            except goalflight_journal.JournalError as exc:
                payload["coverage_exit_error"] = sanitize_display(exc, limit=180)
            close_read_authority()
            emit_payload(payload, detail=None if args.json else payload.get("detail"))
            return code
        finally:
            death_watch.restore()

    def finish_detached() -> int:
        # Best-effort journal audit must never turn the refusal into multiple
        # lines; the one diagnostic is deliberately copy/paste actionable.
        waiter.close()
        _exit_listener_before_final_event(
            authority,
            coverage_id,
            reason="orphaned",
        )
        close_read_authority()
        action = _wake_recovery_action(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            component_command=rearm_command,
            parent_gone=True,
        )
        if action["kind"] == "restart-supervisor":
            if action["state"] == goalflight_wake.SUPERVISOR_ABSENT:
                print(
                    "DETACHED LISTENER: supervisor parent is gone; "
                    f"listener pid {os.getpid()} is exiting; "
                    f"{action['instruction']}",
                    file=sys.stderr,
                )
            else:
                print(
                    "DETACHED LISTENER: supervisor owns replacement; "
                    f"listener pid {os.getpid()} is exiting",
                    file=sys.stderr,
                )
        elif action["kind"] == "arm-component":
            print(
                "DETACHED LISTENER: my exit wakes nobody; kill me "
                f"(pid {os.getpid()}) and re-arm as a tracked background task: "
                f"{rearm_command}",
                file=sys.stderr,
            )
        else:
            print(
                "DETACHED LISTENER: my exit wakes nobody; kill me "
                f"(pid {os.getpid()}); {action['instruction']}",
                file=sys.stderr,
            )
        death_watch.restore()
        return DETACHED_LISTENER_EXIT_CODE

    def finish_watchdog_dead(*, claim_state: str = "claimed") -> int:
        # Witness design: the existing backup doorbell checks the watchdog's
        # generation lock during its normal bounded mail wait. This makes a
        # lone watchdog death loud without a new task, daemon, or delivery
        # slot. It cannot witness its own death, and no controller-scoped task
        # survives the correlated case where the host reaps every tracked task.
        waiter.close()
        _exit_listener_before_final_event(
            authority,
            coverage_id,
            reason="watchdog-dead",
        )
        close_read_authority()
        status = goalflight_wake.coverage_status(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
        )
        payload = _watchdog_dead_record(
            status,
            project_root=project_root,
            controller_label=label,
            lease_nonce=nonce,
            rearm_command=goalflight_wake.follow_watchdog_start_command(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            ),
            claim_state=claim_state,
        )
        try:
            alive = _write_follow_record(payload, stream=sys.stdout)
            if not alive:
                _silence_broken_stdout(sys.stdout)
        except (FollowWriteStalled, OSError):
            pass
        death_watch.restore()
        return 0

    def parent_exit() -> int | None:
        nonlocal parent_gone_observed
        current_parent = os.getppid()
        if current_parent == 1:
            parent_gone_observed = True
            if time.monotonic() - listener_started >= detached_grace:
                return finish_detached()
            return None
        if current_parent != parent_pid:
            parent_gone_observed = True
            # Supervised: parent is the supervisor. Same orphaned-parent
            # classification as the watchdog path; not the exit-3 catch-all.
            return finish("orphaned", code=3, detail="listener parent changed")
        return None

    def signal_or_stdio_exit() -> int | None:
        fatal = death_watch.fatal_signum
        if fatal is not None:
            name = _listener_signal_name(fatal)
            return finish(
                "signal",
                code=listener_posix_signal_exit_code(fatal),
                detail=(
                    f"killed by {name} ({fatal}); "
                    f"{_listener_signal_context()}"
                ),
            )
        if _stdio_peer_gone(sys.stdout):
            noticed = death_watch.notices[-1] if death_watch.notices else None
            extra = (
                f"; last received {_listener_signal_name(noticed)} ({noticed})"
                if noticed is not None
                else ""
            )
            # Supervised: stdout is the supervisor pipe. Shutdown race;
            # classified orphaned-stdout, not the exit-3 catch-all.
            return finish(
                "orphaned",
                code=3,
                detail=(
                    "controlling stdout closed; tracked task is gone"
                    + extra
                    + f"; {_listener_signal_context()}"
                ),
            )
        return None

    def wait_for_next_poll() -> int | None:
        notify_active = notifier is not None and notifier.active
        delay = (
            journal_tolerance.backoff_s(poll)
            if journal_tolerance.degraded
            else WAKE_NOTIFY_SAFETY_POLL_S if notify_active else poll
        )
        sleep_until = time.monotonic() + delay
        while time.monotonic() < sleep_until:
            parent_result = parent_exit()
            if parent_result is not None:
                return parent_result
            signal_result = signal_or_stdio_exit()
            if signal_result is not None:
                return signal_result
            if deadline is not None and time.monotonic() >= deadline:
                return finish("timeout", code=1, detail="no waking event before timeout")
            wait_s = min(0.25, max(0.0, sleep_until - time.monotonic()))
            if notifier is not None and notifier.active:
                notified = notifier.wait(wait_s)
                if notifier.take_wal_replacement():
                    _reset_persistent_journal_reader(read_authority)
                if notified:
                    return None
                if not notifier.active:
                    fallback_delay = (
                        journal_tolerance.backoff_s(poll)
                        if journal_tolerance.degraded
                        else poll
                    )
                    sleep_until = min(
                        sleep_until,
                        time.monotonic() + fallback_delay,
                    )
            else:
                time.sleep(wait_s)
        return None

    emit_wake_entry_notice(
        project_root=project_root,
        controller_label=label,
        stream=sys.stderr,
    )

    def quarantine_claim_unit() -> bool:
        try:
            return goalflight_wake.quarantine_pending_report(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
        except (OSError, RuntimeError, ValueError):
            return False

    def emit_pending_report(
        claim: goalflight_wake.PendingReportState,
        snapshot,
        visible_items: list[tuple[dict, dict]] | None = None,
    ) -> bool:
        """Flush one claimed boundary. True when handled; False means retry."""
        settled = _settle_pending_report_if_consumed(
            authority,
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            claim_positions=claim.positions,
        )
        if settled is None:
            return False
        if settled is True:
            return True
        live = goalflight_wake.recover_pending_report_state(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
        )
        if live is None or live.phase == "acknowledged":
            return True
        claim = live
        cursor = _read_journal_cursor_positions(authority, label)
        if not cursor.readable:
            return False
        if snapshot is None:
            snapshot = authority.cursor_peek(label, nonce=nonce, limit=1000)
        report_items = tuple(
            item
            for item in snapshot.items
            if int(item.get("stream_seq") or 0)
            <= claim.positions.get(str(item.get("stream_id") or ""), 0)
        )
        if not args.json:
            oldest_age = "unknown"
            timestamps: list[dt.datetime] = []
            for item in report_items:
                raw_created = item.get("created_at")
                if not isinstance(raw_created, str):
                    continue
                try:
                    created = dt.datetime.fromisoformat(
                        raw_created.replace("Z", "+00:00")
                    )
                except ValueError:
                    continue
                if created.tzinfo is None:
                    created = created.replace(tzinfo=dt.timezone.utc)
                timestamps.append(created.astimezone(dt.timezone.utc))
            if timestamps:
                age_s = max(
                    0.0,
                    (dt.datetime.now(dt.timezone.utc) - min(timestamps)).total_seconds(),
                )
                oldest_age = f"{age_s:.0f}"
            print(
                f"pending backlog: count={len(report_items)} oldest_age_s={oldest_age}",
                flush=True,
            )
        if _cursor_positions(report_items) != claim.positions:
            # New traffic in an earlier-sorting stream can push an old claimed
            # row beyond cursor_peek's global limit. A takeover is rare, so
            # recover each claimed stream independently; rows beyond its fixed
            # water sort later and cannot crowd the claim out.
            recovered: list[dict[str, object]] = []
            for stream_id, high_water in claim.positions.items():
                recovered.extend(
                    item
                    for item in authority.pending_delivery_events(
                        label,
                        stream_ids=[stream_id],
                        limit=10_000,
                    )
                    if int(item.get("stream_seq") or 0) <= high_water
                )
            report_items = tuple(
                sorted(
                    recovered,
                    key=lambda item: (
                        str(item.get("stream_id") or ""),
                        int(item.get("stream_seq") or 0),
                        int(item.get("rowid") or 0),
                    ),
                )
            )
        reconstructed = _cursor_positions(report_items)
        remainder = {
            stream_id: high_water
            for stream_id, high_water in claim.positions.items()
            if int(cursor.positions.get(stream_id, 0)) < int(high_water)
        }
        report_positions = dict(claim.positions)
        report_snapshots = dict(claim.stream_snapshots)
        if reconstructed != claim.positions:
            if remainder and reconstructed == remainder:
                report_positions = dict(remainder)
                report_snapshots = {
                    stream_id: stream_snapshot
                    for stream_id, stream_snapshot in claim.stream_snapshots.items()
                    if stream_id in remainder
                }
                report_items = tuple(
                    item
                    for item in report_items
                    if str(item.get("stream_id") or "") in remainder
                )
            else:
                return quarantine_claim_unit()
        if (
            claim.cursor_version is None
            or report_snapshots.keys() != report_positions.keys()
        ):
            return quarantine_claim_unit()
        claimed_positions = dict(report_positions)
        if visible_items is None:
            materialization_rows = list(snapshot.items)
            materialized_row_ids = {id(item) for item in materialization_rows}
            materialization_rows.extend(
                item for item in report_items if id(item) not in materialized_row_ids
            )
            materialized_items = _retry_listener_journal_busy(
                lambda: listener_envelopes(
                    authority,
                    materialization_rows,
                ),
                busy_error=goalflight_journal.JournalBusy,
                tolerance=journal_tolerance,
                poll_s=poll,
                on_degraded=startup_degraded,
                on_recovered=startup_recovered,
            )
            visible_arm_items = _foreign_controller_items(
                materialized_items,
                controller_label=label,
                lease_nonce=nonce,
            )
            shown_items = materialized_items if args.json else visible_arm_items
        else:
            visible_arm_items = visible_items
            shown_items = prearmed_materialized_items or visible_arm_items
        report_positions = _cursor_positions_for_shown_rows(
            list(report_items),
            shown_items,
        )
        # Never retain a durable claim's water for a row that this attempt did
        # not show or successfully quarantine. A partial report remains
        # pending, while safe siblings can still be delivered below.
        report_complete = report_positions == claimed_positions
        report_snapshots = _cursor_snapshots_for_rows(
            report_items,
            report_positions,
        )
        if report_snapshots.keys() != report_positions.keys():
            return quarantine_claim_unit()
        safe_report_items = tuple(
            item
            for item in report_items
            if int(item.get("stream_seq") or 0)
            <= report_positions.get(str(item.get("stream_id") or ""), 0)
        )
        safe_materialized_items = [
            (row, envelope)
            for row, envelope in shown_items
            if int(row.get("stream_seq") or 0)
            <= report_positions.get(str(row.get("stream_id") or ""), 0)
        ]
        pending_behind_stuck = _pending_behind_stuck_rows(list(snapshot.items))
        stuck_records = [
            {
                "delivery_id": str(item.get("event_uuid") or ""),
                "dispatch_id": str(item.get("stream_id") or ""),
                "stream_id": str(item.get("stream_id") or ""),
                "stream_seq": int(item.get("stream_seq") or 0),
                "type": str(item.get("event_type") or ""),
                "reason": str(item.get("_listener_reason") or "STUCK"),
            }
            for item in snapshot.items
            if item.get("listener_status") == "STUCK"
        ]
        arm_advance = _cursor_advance_command(
            project_root=project_root,
            controller_label=label,
            lease_nonce=nonce,
            cursor_version=claim.cursor_version,
            positions=report_positions,
            stream_snapshots=report_snapshots,
        )
        arm_payload = {
            "kind": "pending-at-arm",
            "items": (
                [
                    {
                        key: value
                        for key, value in row.items()
                        if key != "_cursor_rowid"
                    }
                    for row, _envelope in (
                        safe_materialized_items
                        if visible_items is None
                        else safe_materialized_items
                    )
                ]
                if args.json
                else safe_report_items
            ),
            "cursor_version": claim.cursor_version,
            "advance_command": arm_advance,
            "stuck": stuck_records,
            "pending_behind_stuck": pending_behind_stuck,
        }
        # Takeover delivery is at-least-once: racing or crashed claimants may
        # flush this report more than once; controllers ack by position, so
        # duplicate rings are harmless.
        if args.json:
            print(
                json.dumps(arm_payload, sort_keys=True, default=str),
                flush=True,
            )
        else:
            for row, envelope in safe_materialized_items:
                print(format_receipt_headline(row, envelope), flush=True)
            for item in stuck_records:
                print(
                    "stuck: "
                    f"{item['stream_id']} seq={item['stream_seq']} "
                    f"{item['reason']}",
                    flush=True,
                )
            for item in pending_behind_stuck:
                print(
                    "pending behind stuck: "
                    f"{item['stream_id']} seq={item['stream_seq']} "
                    f"{item['type']} id={item['id']}",
                    flush=True,
                )
            if arm_advance is not None:
                print(f"advance: {arm_advance}", flush=True)
        if not report_complete:
            return False
        if claim.claim_token is None or not goalflight_wake.mark_pending_report_reported(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            claim_token=claim.claim_token,
        ):
            return False
        return True

    # Report the snapshot selected before coverage became externally visible.
    # The reported phase proves only that this complete local write returned.
    # It remains takeover-eligible after owner death until cursor acknowledgement.
    if report_claim is not None:
        try:
            pending_report_settled = emit_pending_report(
                report_claim,
                arm_snapshot,
                visible_items=prearmed_visible_items,
            )
        except goalflight_journal.CASMismatch as exc:
            return finish("stale-lease", code=3, detail=str(exc))
        except goalflight_journal.JournalUpgradeRequired as exc:
            return finish("upgrade-required", code=2, detail=str(exc))
        except goalflight_journal.JournalBusy as exc:
            return finish(_journal_failure_reason(exc), code=2, detail=str(exc))
        except (
            goalflight_journal.JournalDisappeared,
            goalflight_journal.JournalIOError,
        ) as exc:
            return finish(_journal_failure_reason(exc), code=2, detail=str(exc))
        except goalflight_journal.JournalError:
            raise
        except MessageError as exc:
            if "superseded" not in str(exc):
                pending_report_settled = quarantine_claim_unit()
            else:
                pending_report_settled = False
        except goalflight_wake.PendingReportStateError as exc:
            if "lock remained busy" in str(exc):
                pending_report_settled = False
            else:
                pending_report_settled = quarantine_claim_unit()
        except (OSError, RuntimeError, ValueError):
            pending_report_settled = False

    observed_data_version: int | None = None
    observed_lease = None
    peek_needed = True
    pending_ring_candidate = None
    stuck_carrier_retry = False
    stuck_retry_due = False
    while True:
        stuck_carrier_seen = False
        parent_result = parent_exit()
        if parent_result is not None:
            return parent_result
        signal_result = signal_or_stdio_exit()
        if signal_result is not None:
            return signal_result
        if goalflight_wake.lease_holder_alive(
            project_root,
            controller_label=label,
            lease_nonce=nonce,
            prune_dead=False,
        ) is False:
            return finish(
                "stale-lease",
                code=3,
                detail="controller lease holder is gone",
            )
        if getattr(args, "report_pending", False) and not pending_report_settled:
            try:
                observed_report = goalflight_wake.recover_pending_report_state(
                    project_root,
                    controller_label=label,
                    lease_nonce=nonce,
                )
                if observed_report is None or observed_report.phase == "acknowledged":
                    pending_report_settled = True
                else:
                    settled = _settle_pending_report_if_consumed(
                        authority,
                        project_root,
                        controller_label=label,
                        lease_nonce=nonce,
                        claim_positions=observed_report.positions,
                    )
                    if settled is None:
                        poll_result = wait_for_next_poll()
                        if poll_result is not None:
                            return poll_result
                        continue
                    if settled is True:
                        pending_report_settled = True
                    elif settled is False:
                        takeover = goalflight_wake.acquire_pending_report(
                            project_root,
                            controller_label=label,
                            lease_nonce=nonce,
                        )
                        if takeover is not None:
                            takeover_snapshot = authority.cursor_peek(
                                label,
                                nonce=nonce,
                                limit=1000,
                            )
                            if emit_pending_report(takeover, takeover_snapshot):
                                pending_report_settled = True
            except goalflight_journal.CASMismatch as exc:
                return finish("stale-lease", code=3, detail=str(exc))
            except goalflight_journal.JournalUpgradeRequired as exc:
                return finish("upgrade-required", code=2, detail=str(exc))
            except goalflight_journal.JournalBusy as exc:
                return finish(_journal_failure_reason(exc), code=2, detail=str(exc))
            except (
                goalflight_journal.JournalDisappeared,
                goalflight_journal.JournalIOError,
            ) as exc:
                return finish(_journal_failure_reason(exc), code=2, detail=str(exc))
            except goalflight_journal.JournalError:
                raise
            except MessageError as exc:
                if "superseded" not in str(exc):
                    pending_report_settled = quarantine_claim_unit()
                else:
                    pending_report_settled = False
            except goalflight_wake.PendingReportStateError as exc:
                if "lock remained busy" in str(exc):
                    pending_report_settled = False
                else:
                    pending_report_settled = quarantine_claim_unit()
            except (OSError, RuntimeError, ValueError):
                pending_report_settled = False
        if stuck_carrier_seen:
            pending_ring_candidate = None
            peek_needed = True
        # A shell-detached listener can already have PPID 1 at process start.
        # Give launch/track plumbing a bounded grace, but never let that
        # untracked process consume the ring during the grace window.
        if os.getppid() == 1:
            time.sleep(min(0.05, max(0.0, detached_grace)))
            continue
        if deadline is not None and time.monotonic() >= deadline:
            return finish("timeout", code=1, detail="no waking event before timeout")
        visible_ring_items: list[tuple[dict, dict]] | None = None
        try:
            current_data_version = read_authority._data_version()
            journal_changed = (
                journal_gate.changed(
                    current_data_version,
                    reader_connection=read_authority._reader_connection,
                )
                if journal_gate is not None
                else (
                    observed_data_version is None
                    or current_data_version != observed_data_version
                )
            )
            if journal_gate is not None and journal_gate.wal_replaced:
                _reset_persistent_journal_reader(read_authority)
                journal_changed = True
            retry_due = wake_mode == "gated" and journal_tolerance.degraded
            lease = (
                read_authority.active_lease(label)
                if journal_changed or retry_due
                else observed_lease
            )
            measured = (
                {"pid": os.getpid(), "start_token": test_start_token}
                if test_start_token
                else goalflight_compat.process_start_identity(os.getpid())
            )
            # Journal coverage remains the single-row audit surface. Pool peers
            # supersede that row as they arm, while their kernel slot locks stay
            # authoritative for actual liveness; evaluate this process's
            # immutable arm record against the lease rather than treating a
            # sibling's audit supersession as process death.
            reason = goalflight_journal.listener_exit_reason(
                coverage,
                lease.__dict__ if lease is not None else None,
                current_parent_pid=os.getppid(),
                identity_matches=bool(
                    isinstance(measured, dict)
                    and measured.get("start_token") == coverage.get("start_token")
                ),
            )
            if reason:
                return finish(reason, code=3, detail="listener self-check failed")
            witness_status = goalflight_wake.coverage_status(
                project_root,
                controller_label=label,
                lease_nonce=nonce,
            )
            suppression = pending_report_suppression()
            wakeable_items = False
            cached_candidate = pending_ring_candidate
            if (
                cached_candidate is not None
                and not journal_changed
                and not retry_due
                and cached_candidate[4] == suppression
            ):
                peek, visible_rows, ring_materialized_items, visible_ring_items = (
                    cached_candidate[:4]
                )
                wakeable_items = True
                peek_needed = False
            else:
                if cached_candidate is not None:
                    pending_ring_candidate = None
                    if not journal_changed and not retry_due:
                        peek_needed = True
            watchdog_status = witness_status.get("watchdog")
            watchdog_state = (
                str(watchdog_status.get("state") or "")
                if isinstance(watchdog_status, dict)
                else ""
            )
            if (
                witness_status.get("wake_mode") == "persistent"
                and watchdog_state not in {"live", "missing", "unknown"}
            ):
                # Absent or unrecognised key is UNKNOWN, not "not missing".
                # coverage_status publishes missing when the watchdog lock
                # itself is absent even if sibling waiters are indeterminate.
                watchdog_state = "unknown"
            if watchdog_state == "live":
                watchdog_observed_live = True
            elif (
                witness_status.get("wake_mode") == "persistent"
                and watchdog_state == "missing"
                and (
                    watchdog_observed_live
                    or time.monotonic() - listener_started >= watchdog_start_grace
                )
            ):
                # A missing watchdog lock is a STANDING condition, not an event.
                # Announcing it costs this doorbell its life, so only the first
                # arm in the generation does: otherwise every replacement fires
                # on arrival and the pool churns without ever carrying mail.
                # A failed claim is UNKNOWN, though, not proof that another arm
                # already announced it. Surface that state on this doorbell.
                # UNKNOWN announcements are intentionally bounded by the 15s
                # startup grace and pool depth, not by a terminal retry count:
                # suppressing them after N failures would turn claim-storage
                # loss into a permanently silent watchdog death. Claim-storage
                # recovery or a supervisor restart restores definite state.
                claim_state = _watchdog_death_claim_state(
                    project_root,
                    controller_label=label,
                    lease_nonce=nonce,
                )
                if claim_state != "already-claimed":
                    return finish_watchdog_dead(claim_state=claim_state)
            if not wakeable_items and (journal_changed or peek_needed or retry_due):
                # With a reported pending report, the cheap limit-1 peek would
                # forever see
                # the oldest already-reported item; peek wide and ring only for
                # events beyond the live claim's durable high-water.
                # Self-authored rows can sort before foreign mail indefinitely, so
                # a limit-1 peek cannot implement skip-without-wedging semantics.
                # A stuck carrier can be restored without a journal write. Keep
                # polling its durable row, but avoid a SQLite peek storm until the
                # data version changes or the carrier becomes readable.
                if not (
                    stuck_carrier_retry
                    and not journal_changed
                    and not retry_due
                    and not stuck_retry_due
                ):
                    peek = read_authority.cursor_peek(
                        label,
                        nonce=nonce,
                        limit=1000,
                        after_positions=suppression,
                    )
                # Apply the live reporter's boundary in the journal query so
                # those already-reported rows do not consume the peek limit.
                stuck_retry_due = False
                visible_rows = list(peek.items)
                candidate_rows = [
                    item
                    for item in visible_rows
                    if str(item.get("wake_class") or "") == "waking"
                ]
                candidate_attention = _attention_items_for_rows(
                    read_authority,
                    visible_rows,
                )
                candidate_deliverable = listener_envelopes(
                    read_authority,
                    visible_rows,
                    attention_by_id=candidate_attention,
                )
                candidate_ids = {id(row) for row in candidate_rows}
                candidate_items = [
                    pair
                    for pair in candidate_deliverable
                    if id(pair[0]) in candidate_ids
                ]
                wakeable_items = bool(
                    _foreign_controller_items(
                        candidate_items,
                        controller_label=label,
                        lease_nonce=nonce,
                    )
                )
                # A carrier can be restored without changing SQLite data_version.
                stuck_carrier_retry = stuck_carrier_seen
                peek_needed = wakeable_items or stuck_carrier_seen
                if wakeable_items:
                    # The non-JSON listener is the controller: it prints every
                    # buffered item before exiting. Materialize the complete
                    # snapshot while coverage and the kernel waiter are still
                    # live and before claiming the one ring for this cursor
                    # version. JSON emits only the wake, but still needs the
                    # same carrier boundary for its advance command.
                    # Reuse a waking synthetic candidate's attention read when the
                    # complete snapshot is rendered. When the candidate is a normal
                    # carrier, a quiet synthetic backlog is loaded once here.
                    visible_attention = candidate_attention
                    if visible_attention is None and suppression:
                        # Suppressed report rows can still back buffered
                        # attention that must be materialized before this
                        # later ring is claimed.
                        visible_attention = {
                            str(value.get("item_id") or ""): value
                            for value in read_authority.attention_items()
                        }
                    ring_materialized_items = listener_envelopes(
                        read_authority,
                        visible_rows,
                        attention_by_id=visible_attention,
                    )
                    visible_ring_items = _foreign_controller_items(
                        ring_materialized_items,
                        controller_label=label,
                        lease_nonce=nonce,
                    )
        except goalflight_journal.CASMismatch as exc:
            lease = read_authority.active_lease(label)
            reason = "stale-lease" if lease is not None else "superseded"
            return finish(reason, code=3, detail=str(exc))
        except goalflight_journal.JournalUpgradeRequired as exc:
            return finish("upgrade-required", code=2, detail=str(exc))
        except goalflight_journal.JournalDisappeared as exc:
            # Verified absence never recovers in place; a blanket retry would
            # spin forever against a deleted journal.
            return finish(
                _journal_failure_reason(exc),
                code=2,
                detail=str(exc),
            )
        except goalflight_journal.JournalIOError as exc:
            # Fatal on purpose. This is either immediate path identity/stat I/O
            # failure, an immediate verified permission denial during journal
            # open, or exhausted present-path open retries; neither is busy.
            return finish(
                _journal_failure_reason(exc),
                code=2,
                detail=str(exc),
            )
        except goalflight_journal.JournalBusy as exc:
            first = not journal_tolerance.degraded
            if not journal_tolerance.note_failure(exc):
                return finish(
                    _journal_failure_reason(exc),
                    code=2,
                    detail=str(exc),
                )
            if first:
                print(
                    f"listen: {journal_tolerance.reason}: listener degraded; "
                    "journal busy within "
                    f"{journal_tolerance.tolerance_s:g}s continuous-failure "
                    "window (outage-to-exit bound "
                    f"{LISTENER_JOURNAL_MAX_OUTAGE_BOUND_S:g}s plus "
                    f"scheduler delay): {exc}",
                    file=sys.stderr,
                )
            wakeable_items = False
        except goalflight_journal.JournalIntegrityError as exc:
            if "journal database was replaced at " not in str(exc):
                raise
            return finish(
                "journal-unavailable",
                code=2,
                detail=str(exc),
                reopen_for_exit=True,
            )
        except goalflight_journal.JournalError:
            raise
        except ValueError as exc:
            return finish("corrupt", code=2, detail=str(exc))
        else:
            observed_data_version = current_data_version
            observed_lease = lease
            recovered_s = journal_tolerance.note_success()
            if recovered_s is not None:
                print(
                    f"listen: listener recovered after {recovered_s:.1f}s "
                    "of journal busy",
                    file=sys.stderr,
                )
        if wakeable_items:
            snapshot = peek
            try:
                ring_claimed = goalflight_wake.claim_ring(
                    project_root,
                    controller_label=label,
                    cursor_version=snapshot.cursor_version,
                )
            except (OSError, RuntimeError, ValueError) as exc:
                return finish(
                    "journal-unavailable",
                    code=2,
                    detail=f"listener ring stamp unavailable: {exc}",
                )
            if not ring_claimed:
                # A sibling releasing the stamp cannot change data_version.
                # Keep this exact candidate and retry only the reservation so
                # an unchanged journal never rematerializes the backlog.
                pending_ring_candidate = (
                    peek,
                    visible_rows,
                    ring_materialized_items,
                    visible_ring_items,
                    dict(suppression) if suppression is not None else None,
                )
                peek_needed = False
                retry_result = wait_for_next_poll()
                if retry_result is not None:
                    return retry_result
                continue
            positions = _cursor_positions_for_shown_rows(
                visible_rows,
                ring_materialized_items,
            )
            position_snapshots = _cursor_snapshots_for_rows(
                visible_rows,
                positions,
            )
            visible_ring_items = [
                (row, envelope)
                for row, envelope in visible_ring_items
                if int(row.get("stream_seq") or 0)
                <= positions.get(str(row.get("stream_id") or ""), 0)
            ]
            advance_command = _cursor_advance_command(
                project_root=project_root,
                controller_label=label,
                lease_nonce=nonce,
                cursor_version=snapshot.cursor_version,
                positions=positions,
                stream_snapshots=position_snapshots,
            )
            if advance_command is None:
                with contextlib.suppress(OSError, RuntimeError, ValueError):
                    goalflight_wake.release_ring_claim(
                        project_root,
                        controller_label=label,
                        cursor_version=snapshot.cursor_version,
                    )
                if not args.json:
                    assert visible_ring_items is not None
                    for row, envelope in visible_ring_items:
                        print(format_receipt_headline(row, envelope), flush=True)
                if stuck_carrier_seen:
                    pending_ring_candidate = None
                    stuck_carrier_retry = True
                    peek_needed = False
                    poll_result = wait_for_next_poll()
                    if poll_result is not None:
                        return poll_result
                    stuck_retry_due = True
                    peek_needed = True
                    continue
                return finish(
                    "corrupt",
                    code=2,
                    detail="waking cursor snapshot has no advance positions",
                )
            # The JSON ring stays body-free ON PURPOSE: it is a wake signal plus
            # the instructions to drain, never the mail itself. A --json consumer
            # advances with advance_command and reads bodies from the drain. The
            # human-readable path below does print every buffered item, because
            # there the reader IS the controller and a second round-trip costs it
            # another doorbell from the pool.
            payload = {
                "kind": "ring",
                "reason": "event",
                "coverage_id": coverage_id,
                "registry_generation": snapshot.registry_generation,
                "cursor_version": snapshot.cursor_version,
                "advance_command": advance_command,
                "pending_behind_stuck": _pending_behind_stuck_rows(
                    visible_rows
                ),
            }
            try:
                # The cursor-version stamp, not the single audit row, arbitrates
                # a pool ring. A sibling may already have superseded this row.
                _exit_listener_before_final_event(
                    authority,
                    coverage_id,
                    reason="event",
                )
                waiter.close()
                if not args.json:
                    assert visible_ring_items is not None
                    for row, envelope in visible_ring_items:
                        print(format_receipt_headline(row, envelope), flush=True)
                    for item in payload["pending_behind_stuck"]:
                        print(
                            "pending behind stuck: "
                            f"{item['stream_id']} seq={item['stream_seq']} "
                            f"{item['type']} id={item['id']}",
                            flush=True,
                        )
                    print(f"advance: {advance_command}", flush=True)
                emit_payload(payload)
            except BaseException:
                # Delivery did not complete. Make the unread cursor immediately
                # claimable by a replacement listener instead of stranding a
                # consumed ring behind a dying reporter.
                goalflight_wake.release_ring_claim(
                    project_root,
                    controller_label=label,
                    cursor_version=snapshot.cursor_version,
                )
                raise
            finally:
                try:
                    close_read_authority()
                finally:
                    death_watch.restore()
            return 0
        poll_result = wait_for_next_poll()
        if poll_result is not None:
            return poll_result


def cmd_listen_auto(args) -> int:
    """Alias for listen. Kept so live fleet and SessionStart invocations stay valid."""
    return cmd_listen(args)


def _pid_in_caller_process_group(pid: int) -> bool | None:
    """Return whether *pid* belongs to this supervisor's caller group."""
    try:
        caller_pid = os.getppid()
        if caller_pid <= 1:
            return None
        caller_pgid = os.getpgid(caller_pid)
    except (AttributeError, OSError, TypeError, ValueError):
        return None
    try:
        target_pgid = os.getpgid(pid)
    except ProcessLookupError:
        return False
    except (AttributeError, OSError, TypeError, ValueError):
        return None
    return target_pgid == caller_pgid


def _pid_in_caller_ancestry(pid: int) -> bool | None:
    """Return whether *pid* is this supervisor or one of its ancestors.

    The PPID chain is read from the same native process identity probe used for
    start-token validation.  Missing ancestry evidence is UNKNOWN, never proof
    that a candidate is safe to signal.
    """
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    current_pid = os.getpid()
    seen: set[int] = set()
    while True:
        if current_pid == pid:
            return True
        if current_pid == 1:
            return False
        if current_pid in seen:
            return None
        seen.add(current_pid)
        identity = goalflight_compat.process_start_identity(
            current_pid,
            include_ancestry=True,
        )
        if not isinstance(identity, dict) or not identity.get("start_token"):
            return None
        parent_pid = identity.get("ppid")
        if (
            isinstance(parent_pid, bool)
            or not isinstance(parent_pid, int)
            or parent_pid <= 0
            or parent_pid == current_pid
        ):
            return None
        current_pid = parent_pid


def cmd_supervise(args) -> int:
    """One tracked task that owns the persistent wake pool."""
    import goalflight_wake_supervise as supervise
    import goalflight_task  # type: ignore

    probe_seen = False
    incumbents_released = False
    verified_records: dict[int, object] = {}

    def check_incumbents_before_renewal(
        project_root: Path,
        label: str,
        lease_nonce: str,
    ) -> str | None:
        """Resolve migration eligibility without changing lease or coverage."""
        try:
            observed = goalflight_wake.live_waiters(
                project_root,
                controller_label=label,
                generation_key=lease_nonce,
                prune_dead=False,
                kinds={
                    "listener",
                    goalflight_wake.MONITOR_KIND,
                    goalflight_wake.WATCHDOG_KIND,
                },
            )
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            return (
                "existing wake coverage could not be measured before release; "
                "wake coverage was not verified; run --list-controllers: "
                f"{type(exc).__name__}: {exc}"
            )
        if observed is None:
            return (
                "existing wake coverage is indeterminate before release; "
                "wake coverage was not verified; run --list-controllers"
            )
        targets = frozenset(observed)
        if not targets:
            return None
        try:
            refreshed = goalflight_wake.live_waiters(
                project_root,
                controller_label=label,
                generation_key=lease_nonce,
                prune_dead=False,
                kinds={
                    "listener",
                    goalflight_wake.MONITOR_KIND,
                    goalflight_wake.WATCHDOG_KIND,
                },
            )
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            return (
                "existing wake coverage could not be revalidated before release; "
                "wake coverage was not verified; run --list-controllers: "
                f"{type(exc).__name__}: {exc}"
            )
        if refreshed is None:
            return (
                "existing wake coverage identity is indeterminate before release; "
                "wake coverage was not verified; run --list-controllers"
            )
        target_records = {
            record.pid: record for record in targets.intersection(refreshed)
        }
        identity_unknown: list[str] = []
        for pid, record in sorted(target_records.items()):
            try:
                identity = goalflight_compat.process_start_identity(pid)
                start_token = (
                    identity.get("start_token")
                    if isinstance(identity, dict)
                    else None
                )
                if start_token is None:
                    liveness = goalflight_compat.pid_liveness(pid)
                    zombie = goalflight_compat.pid_is_zombie(pid)
                    if liveness is False or zombie is True:
                        # The incumbent exited after the ledger snapshot. Its
                        # lock is released, so continue arming the replacement.
                        continue
                    identity_unknown.append(f"pid {pid} owner is unavailable")
                    continue
                if goalflight_wake._start_hash(start_token) == record.start_hash:
                    if pid == os.getpid():
                        return (
                            f"refused to signal current process {pid}; wake "
                            "coverage was not verified; run --list-controllers"
                        )
                    caller_ancestry = _pid_in_caller_ancestry(pid)
                    if caller_ancestry is None:
                        identity_unknown.append(
                            f"pid {pid} caller ancestry is unavailable"
                        )
                        continue
                    if caller_ancestry:
                        identity_unknown.append(
                            f"pid {pid} is the caller or a caller ancestor"
                        )
                        continue
                    caller_group = _pid_in_caller_process_group(pid)
                    if caller_group is None:
                        identity_unknown.append(
                            f"pid {pid} caller process group is unavailable"
                        )
                        continue
                    if caller_group:
                        continue
                    verified_records[pid] = record
                # A different start token proves the incumbent exited and its
                # PID was reused. It is already released; never signal the new
                # owner and never abort the proven replacement.
            except (OSError, RuntimeError, TypeError, ValueError):
                identity_unknown.append(f"pid {pid} owner is unavailable")
        if identity_unknown:
            return (
                "existing wake coverage identity is indeterminate before release; "
                "wake coverage was not verified; run --list-controllers: "
                + "; ".join(identity_unknown)
            )
        return None

    def release_incumbents_after_probe(
        project_root: Path,
        label: str,
        lease_nonce: str,
    ) -> str | None:
        """Release checked incumbents only after stdout proof, before spawn."""
        nonlocal probe_seen, incumbents_released
        probe_seen = True
        if incumbents_released:
            return None

        failures: list[str] = []
        signal_sent = False
        for pid, record in sorted(verified_records.items()):
            try:
                # Renewal and stdout proof intervened since preflight: never
                # signal a reused PID, or one whose identity is now unknown.
                identity = goalflight_compat.process_start_identity(pid)
                start_token = (
                    identity.get("start_token")
                    if isinstance(identity, dict)
                    else None
                )
                if start_token is None:
                    if (
                        goalflight_compat.pid_liveness(pid) is False
                        or goalflight_compat.pid_is_zombie(pid) is True
                    ):
                        continue
                    failures.append(f"pid {pid} owner is unavailable")
                    continue
                if goalflight_wake._start_hash(start_token) != record.start_hash:
                    continue
                caller_ancestry = _pid_in_caller_ancestry(pid)
                if caller_ancestry is None:
                    failures.append(f"pid {pid} caller ancestry is unavailable")
                    continue
                if caller_ancestry:
                    failures.append(f"pid {pid} is the caller or a caller ancestor")
                    continue
                caller_group = _pid_in_caller_process_group(pid)
                if caller_group is None:
                    failures.append(f"pid {pid} caller process group is unavailable")
                    continue
                if caller_group:
                    continue
                os.kill(pid, signal.SIGTERM)
                signal_sent = True
            except ProcessLookupError:
                continue
            except (OSError, RuntimeError, TypeError, ValueError) as exc:
                failures.append(f"pid {pid}: {type(exc).__name__}: {exc}")
        if failures and not signal_sent:
            return "existing wake coverage release failed: " + "; ".join(failures)
        if failures:
            print(
                "supervise: some existing wake coverage could not be released; "
                "arming replacement to avoid zero coverage: " + "; ".join(failures),
                file=sys.stderr,
            )

        targets = frozenset(verified_records.values())
        remaining = targets
        try:
            deadline = time.monotonic() + SUPERVISE_MIGRATION_RELEASE_TIMEOUT_S
            while remaining and time.monotonic() < deadline:
                time.sleep(0.05)
                try:
                    current = goalflight_wake.live_waiters(
                        project_root,
                        controller_label=label,
                        generation_key=lease_nonce,
                        kinds={
                            "listener",
                            goalflight_wake.MONITOR_KIND,
                            goalflight_wake.WATCHDOG_KIND,
                        },
                    )
                except (OSError, RuntimeError, TypeError, ValueError):
                    continue
                if current is not None:
                    remaining = targets.intersection(current)
        except Exception as exc:
            print(
                "supervise: existing wake coverage release check failed; "
                "arming replacement to avoid zero coverage: "
                f"{type(exc).__name__}: {exc}",
                file=sys.stderr,
            )
        if remaining:
            print(
                f"supervise: release of {len(remaining)} existing wake waiter(s) "
                f"could not be confirmed after "
                f"{SUPERVISE_MIGRATION_RELEASE_TIMEOUT_S:g}s; arming replacement "
                "to avoid zero coverage",
                file=sys.stderr,
            )
        incumbents_released = True
        return None

    def forwarding_frontier(project_root: Path) -> dict[str, object]:
        return _supervisor_frontier_snapshot(goalflight_task.TaskStore(project_root))

    def startup_pulse(project_root: Path, label: str, deadline: float) -> dict[str, object]:
        import goalflight_cadence

        return goalflight_cadence.build_pulse_record(
            project_root, label, deadline=deadline
        )

    result = supervise.cmd_supervise(
        args,
        forwarding_frontier=forwarding_frontier,
        startup_pulse=startup_pulse,
        before_renewal=check_incumbents_before_renewal,
        on_startup_probe=release_incumbents_after_probe,
    )
    if not probe_seen and result == 0:
        # supervise returned early because this generation already owns the
        # slot; the repeated command is an idempotent no-op.
        return result
    if not probe_seen:
        print(
            "supervise: replacement did not emit the stdout-peer-liveness probe; "
            "wake coverage was not verified; run --list-controllers",
            file=sys.stderr,
        )
        return result if result != 0 else supervise.SUPERVISE_START_EXIT
    return result


def cmd_mirror(args: argparse.Namespace) -> int:
    result = merge_remote_register(args.fleet_dir, args.remote, messages_dir=args.messages_dir)
    print(json.dumps(result, indent=2))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    aggregate = build_aggregate(messages_dir=args.messages_dir, fleet_dir=args.fleet_dir)
    if args.write_aggregate:
        refresh_aggregate(args.fleet_dir, messages_dir=args.messages_dir)
    print(json.dumps(aggregate, indent=2))
    return 0


def cmd_scan_wedged(args: argparse.Namespace) -> int:
    del args
    print(json.dumps(scan_wedged_carriers(), indent=2, sort_keys=True))
    return 0


def _run_cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Goal Flight message envelopes")
    parser.add_argument("--messages-dir", type=Path, default=default_messages_dir())
    parser.add_argument("--fleet-dir", type=Path, default=default_fleet_dir())
    sub = parser.add_subparsers(dest="cmd", required=True)

    from_text = sub.add_parser("from-text")
    from_text.add_argument("--dispatch-id", required=True)
    from_text.add_argument("--text-file", type=Path)
    from_text.add_argument("--node", default="local")
    from_text.add_argument("--adapter", default="unknown")
    from_text.add_argument(
        "--transport",
        default="tail_file",
        choices=["acp", "tail_file", "mcp", "controller", "bash-tail"],
    )
    from_text.add_argument("--json", action="store_true")
    from_text.set_defaults(func=cmd_from_text)

    post = sub.add_parser("post", help="Append one envelope (canonical file path)")
    post.add_argument("--dispatch-id", required=True)
    post.add_argument(
        "--type",
        required=True,
        metavar="{" + ",".join(sorted(POST_CLI_TYPES)) + "}",
        help=(
            "working-set envelope type. advisory and aliases such as note, "
            "defect-notice, or qa-bug are not sendable; use controller-notice "
            "with --to-controller LABEL. Bodies with quotes, backticks, or $() "
            "go in --text-file, not argv"
        ),
    )
    post.add_argument("--payload", help="JSON object payload")
    post.add_argument(
        "--text",
        help="Shorthand payload.text when --payload omitted; short strings only",
    )
    post.add_argument(
        "--text-file",
        type=Path,
        metavar="PATH",
        help=(
            "read payload.text from PATH. Use - or /dev/stdin for a heredoc. "
            "Bodies with quotes, backticks, or $() go in --text-file, not argv"
        ),
    )
    post.add_argument(
        "--subject",
        help="Short scannable subject; shown in relay listings instead of the first body line",
    )
    post.add_argument(
        "--to-controller",
        metavar="LABEL",
        help=(
            "required addressee for controller-channel mail and "
            "merge-request/patch/finding. Unaddressed controller mail is "
            "refused and not recorded. advisory and aliases such as note, "
            "defect-notice, qa-bug, or controller-note cannot be addressed; "
            "use --type controller-notice"
        ),
    )
    post.add_argument(
        "--controller-project-root",
        type=Path,
        help=(
            "project root that scopes --to-controller; defaults to the current git "
            "project. Omit for same-project mail; pass it when the label is "
            "registered in another project's registry"
        ),
    )
    post.add_argument("--node", default="local")
    post.add_argument("--adapter", default="unknown")
    post.add_argument(
        "--transport",
        default="controller",
        choices=["acp", "tail_file", "mcp", "controller", "bash-tail"],
    )
    post.add_argument("--refresh-aggregate", action="store_true")
    post.add_argument("--json", action="store_true")
    post.set_defaults(func=cmd_post)

    read = sub.add_parser("read")
    read.add_argument("--dispatch-id", required=True)
    read.add_argument(
        "--project-root",
        default=None,
        help="project root used to resolve this command's controller context",
    )
    read.add_argument(
        "--controller-label",
        default=None,
        help=(
            "controller mailbox label; defaults to GOALFLIGHT_CONTROLLER_LABEL, "
            "then the unique ACTIVE lease"
        ),
    )
    read.add_argument("--last", type=int, default=None)
    read.add_argument("--json", action="store_true")
    read.set_defaults(func=cmd_read)

    status = sub.add_parser("status")
    status.add_argument("--write-aggregate", action="store_true")
    status.set_defaults(func=cmd_status)

    scan_wedged = sub.add_parser(
        "scan-wedged",
        help="read-only scan for projected journal deliveries missing carrier rows",
    )
    scan_wedged.set_defaults(func=cmd_scan_wedged)

    relay = sub.add_parser("relay")
    relay.add_argument("--project-root", default=None)
    relay.add_argument(
        "--controller-label",
        default=None,
        help=(
            "controller mailbox label; defaults to GOALFLIGHT_CONTROLLER_LABEL, "
            "then the unique ACTIVE lease"
        ),
    )
    relay.add_argument("--new", action="store_true", help="Peek at events pending after the journal cursor")
    relay.add_argument(
        "--drain",
        action="store_true",
        help="peek and CAS-advance that exact snapshot in one process",
    )
    relay.add_argument(
        "--bodies",
        action="store_true",
        help="With --new, print full envelope JSON instead of one headline per message",
    )
    relay.add_argument(
        "--json",
        action="store_true",
        help="Emit one cursor snapshot with items and server-known positions",
    )
    relay.add_argument(
        "--summary-only",
        action="store_true",
        help="Headline and count per stream; no bodies",
    )
    relay.add_argument(
        "--since",
        default=None,
        metavar="TIMESTAMP",
        help="Only envelopes with ts at or after this RFC3339 timestamp",
    )
    relay.set_defaults(func=cmd_relay)

    advance = sub.add_parser(
        "advance",
        help="CAS-advance the controller cursor to processed server-known positions",
    )
    advance.add_argument("--project-root", default=None)
    advance.add_argument("--controller-label", default=None)
    advance.add_argument(
        "--lease-nonce",
        default=None,
        help=(
            "pin a specific lease generation; without this, advance "
            "resolves the journal ACTIVE lease for (project, label)"
        ),
    )
    advance.add_argument("--cursor-version", type=int, default=None)
    advance.add_argument(
        "--to-latest",
        metavar="STREAM",
        help="derive one stream's latest position and snapshot from a single peek",
    )
    advance.add_argument(
        "--acked",
        action="store_true",
        help="advance only this identified session's most recent relay display",
    )
    advance.add_argument(
        "--orphaned-label",
        action="store_true",
        help=(
            "acknowledge a label that has no ACTIVE lease. Refused if a lease "
            "is active, so this is never a silent fallback. Requires explicit "
            "--position and --stream-snapshot; --acked is refused so nothing "
            "can be skipped by derivation."
        ),
    )
    advance.add_argument(
        "--stream-snapshot",
        action="append",
        nargs="+",
        default=[],
        metavar="STREAM=TOKEN",
        help="per-stream safety tokens emitted by relay --new --json",
    )
    advance.add_argument(
        "--position",
        action="append",
        nargs="+",
        default=[],
        metavar="STREAM=SEQ",
        help="one or more positions; repeat the flag or group values after one flag",
    )
    advance.add_argument("--json", action="store_true")
    advance.set_defaults(func=cmd_advance_cursor)

    cursor_set = sub.add_parser(
        "set",
        help="Set the owner's cursor unconditionally; no lease or tokens required",
    )
    cursor_set.add_argument("--project-root", default=None)
    cursor_set.add_argument("--controller-label", default=None)
    target = cursor_set.add_mutually_exclusive_group(required=True)
    target.add_argument(
        "--position", action="append", nargs="+", metavar="STREAM=SEQ",
        help="exact per-stream positions processed by the owner; zero rewinds to the start",
    )
    target.add_argument(
        "--drain", action="store_true",
        help="set through every currently deliverable stream in one journal transaction",
    )
    cursor_set.add_argument("--json", action="store_true")
    cursor_set.set_defaults(func=cmd_set_cursor)

    def add_listen_arguments(command_parser: argparse.ArgumentParser) -> None:
        command_parser.add_argument("--project-root", default=None)
        command_parser.add_argument(
            "--controller-label",
            default=None,
            help="durable controller lease label",
        )
        command_parser.add_argument(
            "--lease-nonce",
            default=None,
            help=(
                "pin a specific lease generation; without this, listen "
                "resolves the journal ACTIVE lease for (project, label)"
            ),
        )
        command_parser.add_argument("--poll-secs", type=float, default=5.0)
        command_parser.add_argument(
            "--listener-slots",
            type=int,
            default=None,
            help=(
                "live-depth ceiling: a new waiter must not raise concurrent "
                "doorbells above this target; replacing a dead slot is fine; "
                "extras that would exceed the cap fail closed as contention "
                "protection, not a ring; defaults to GOALFLIGHT_LISTENER_SLOTS "
                f"or {goalflight_wake.DEFAULT_LISTENER_SLOTS}"
            ),
        )
        command_parser.add_argument(
            "--timeout-s", type=float, default=0.0, help="0 = wait indefinitely"
        )
        command_parser.add_argument("--json", action="store_true")
        # DEFAULT ON. Arming against a backlog used to ring once PER ITEM through
        # the ordinary one-line path, so four doorbells armed against a backlog of
        # four fired instantly on old mail and left ZERO coverage. That is a bug,
        # not a mode: observed repeatedly across projects, including a 13-message
        # backlog firing all four of a controller's tracked doorbells at once, and
        # it drove controllers to invent a "drain first, confirm none pending, THEN
        # arm" ceremony purely to avoid it.
        #
        # Reporting instead converts the backlog into ONE report and raises the
        # ring threshold to the arm-time high-water, so the slots stay armed for
        # NEW events. Its failure mode is strictly smaller: a report-then-die
        # within one generation loses a WAKE but never the mail, because the
        # cursor is not advanced and `pending_report_high_water` is keyed by
        # lease nonce, so a new generation reports the backlog again.
        command_parser.add_argument(
            "--report-pending",
            action=argparse.BooleanOptionalAction,
            default=True,
            help=(
                "report an arm-time backlog once and stay armed for only newer "
                "events (default: on). --no-report-pending restores the legacy "
                "path where a backlog rings once per item and can consume every "
                "listener slot"
            ),
        )
        command_parser.add_argument(
            "--watch-follow",
            action="store_true",
            help=(
                "watchdog-only mode: wake with listener-dead when durable "
                "follow records stop; unreadable records are retryable "
                "degradation, not a stopped listener; does not deliver mail "
                "or consume a listener slot"
            ),
        )

    listen = sub.add_parser(
        "listen",
        help=(
            "one-shot journal cursor listener; self-resolves the ACTIVE lease "
            "unless --lease-nonce pins one"
        ),
        description=(
            "one-shot journal cursor listener; self-resolves the ACTIVE lease "
            "unless --lease-nonce pins one. Exit 0 is a ring, 2 is a retryable "
            "fault, 3 is contention/stale after arming or a listener-slots cap "
            "refusal, 5 is settled did-not-arm (dead or mismatched lease nonce). "
            "--listener-slots is a live-depth ceiling: extras that would exceed "
            "the cap fail closed as contention protection, not a ring."
        ),
    )
    add_listen_arguments(listen)
    listen_auto = sub.add_parser(
        "listen-auto",
        help="alias for listen (kept for live fleet and SessionStart invocations)",
        description=(
            "alias for listen. Exit 0 is a ring, 2 is a retryable "
            "fault, 3 is contention/stale after arming or a listener-slots cap "
            "refusal, 5 is settled did-not-arm (dead or mismatched lease nonce)."
        ),
    )
    add_listen_arguments(listen_auto)

    follow = sub.add_parser(
        "follow",
        help="persistent JSON-line wake stream for a host stdout monitor",
        description=(
            "persistent JSON-line wake stream for a host stdout monitor. "
            "Exit 0 is a clean stream stop, 2 is a retryable fault, 3 is "
            "contention/stale after arming, 5 is settled did-not-arm "
            "(dead or mismatched lease nonce)."
        ),
    )
    follow.add_argument("--project-root", default=None)
    follow.add_argument("--controller-label", default=None)
    follow.add_argument("--lease-nonce", default=None)
    follow.add_argument("--poll-secs", type=float, default=1.0)
    follow.add_argument(
        "--heartbeat-secs", type=float, default=FOLLOW_HEARTBEAT_SECS
    )
    follow.add_argument(
        "--frontier-floor-secs", type=float, default=FOLLOW_FRONTIER_FLOOR_SECS
    )
    follow.set_defaults(func=cmd_follow)

    import goalflight_wake_supervise as wake_supervisor

    supervise = sub.add_parser(
        "supervise",
        help=(
            "one tracked task that owns the persistent wake pool; default stdout "
            "is terse — do not grep"
        ),
        description=(
            "Own the persistent wake pool as one tracked stdout feed: spawn the "
            "stream, backup doorbells, and watchdog, multiplex their lines, and "
            "restart them. Each start also emits one compact kind=pulse line. "
            "Do not grep this feed: default is terse and "
            "Monitor-safe. It emits one owned stream/backup/watchdog arm line, "
            "then only actionable wakes plus a first-or-changed next reminder "
            "(ids and short titles), not a keepalive ping. --chatty restores "
            "raw keepalives and frontiers; --debug restores per-tick heartbeat "
            "and coverage."
        ),
    )
    supervise.add_argument("--project-root", default=None)
    supervise.add_argument("--controller-label", default=None)
    supervise.add_argument("--lease-nonce", default=None)
    supervise.add_argument(
        "--heartbeat-secs",
        type=float,
        default=wake_supervisor.DEFAULT_SUPERVISOR_HEARTBEAT_S,
        help=(
            "supervisor heartbeat interval "
            f"(default {wake_supervisor.DEFAULT_SUPERVISOR_HEARTBEAT_S:g}; "
            f"production {wake_supervisor.MIN_SUPERVISOR_HEARTBEAT_S:g}-"
            f"{wake_supervisor.MAX_SUPERVISOR_HEARTBEAT_S:g})"
        ),
    )
    supervise.add_argument(
        "--coverage-secs",
        type=float,
        default=0.0,
        help="coverage live/target interval; 0 means the heartbeat interval",
    )
    supervise.add_argument(
        "--debug",
        action="store_true",
        help="emit per-tick heartbeat and coverage records (default is silent)",
    )
    supervise.add_argument(
        "--chatty",
        action="store_true",
        help=(
            "restore raw stream keepalives and advisory frontier lines; default "
            "is terse — do not grep"
        ),
    )
    supervise.add_argument(
        "--takeover",
        action="store_true",
        help=(
            "reclaim a recorded supervisor slot only after its PID and "
            "start token prove the owner is dead; normal supervise starts "
            "already self-heal proven-dead slots"
        ),
    )
    supervise.set_defaults(func=cmd_supervise)

    mirror = sub.add_parser("mirror")
    mirror.add_argument("--remote", type=Path, required=True, help="Remote *.jsonl inbox to merge")
    listen.set_defaults(func=cmd_listen)
    listen_auto.set_defaults(func=cmd_listen_auto)
    mirror.set_defaults(func=cmd_mirror)

    args = parser.parse_args(argv)
    role_by_command = {
        "listen": "listener",
        "listen-auto": "listener",
        "follow": "listener",
        "supervise": "listener",
        "mirror": "mirror",
        "status": "dashboard",
        "relay": "dashboard",
        "from-text": "producer",
        "post": "producer",
    }
    role = role_by_command.get(args.cmd, "controller")
    if args.cmd not in {"listen", "listen-auto", "follow", "supervise"} and not (
        args.cmd == "relay" and args.drain
    ):
        entry_root = (
            getattr(args, "controller_project_root", None)
            or getattr(args, "project_root", None)
            or Path.cwd()
        )
        emit_wake_entry_notice(
            project_root=entry_root,
            controller_label=getattr(args, "controller_label", None),
            messages_dir=args.messages_dir,
            fleet_dir=args.fleet_dir,
            mail_bearing=role == "controller",
            stream=sys.stderr,
        )
    try:
        return args.func(args)
    except MessageError as exc:
        is_write = args.cmd in {"post", "advance", "set"} or (
            args.cmd == "relay" and bool(getattr(args, "drain", False))
        )
        if is_write:
            dispatch_id = getattr(args, "dispatch_id", None)
            project_root = getattr(args, "project_root", None) or Path.cwd()
            check = (
                f"python3 scripts/goalflight_messages.py read --dispatch-id {dispatch_id} --json"
                if dispatch_id
                else f"python3 scripts/goalflight_messages.py relay --project-root {project_root} --new --json"
            )
            emit_not_recorded(exc, check)
        else:
            print(f"{args.cmd}: refused: {exc}", file=sys.stderr)
        return 2


def main(argv: list[str] | None = None) -> int:
    """Run the messages CLI without leaking unhandled tracebacks to operators."""
    try:
        return _run_cli(argv)
    except Exception as exc:
        try:
            detail = sanitize_display(str(exc), limit=240) or "internal failure"
        except Exception:
            detail = "internal failure"
        supplied = list(argv if argv is not None else sys.argv[1:])
        write_command = next(
            (
                token for token in supplied
                if token in {"post", "advance", "set"}
                or (token == "relay" and "--drain" in supplied)
            ),
            None,
        )
        if write_command:
            dispatch_id = None
            if write_command == "post" and "--dispatch-id" in supplied:
                index = supplied.index("--dispatch-id")
                if index + 1 < len(supplied):
                    dispatch_id = supplied[index + 1]
            check = (
                f"python3 scripts/goalflight_messages.py read --dispatch-id {dispatch_id} --json"
                if dispatch_id
                else f"python3 scripts/goalflight_messages.py relay --new --json"
            )
            emit_not_recorded(f"{type(exc).__name__}: {detail}", check)
        else:
            print(
                f"goalflight_messages: {type(exc).__name__}: {detail} · "
                "next: run goalflight_messages.py --help",
                file=sys.stderr,
            )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
