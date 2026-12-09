"""Codex rollout/session helpers shared by dispatch and watcher paths."""

from __future__ import annotations

import re
import os
import time
from pathlib import Path

import goalflight_terminal


_SESSION_ID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_ROLLOUT_NAME_RE = re.compile(
    r"^rollout-.*-"
    r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\.jsonl$"
)
_BANNER_SESSION_RE = re.compile(
    r"^session id:\s*"
    r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\s*$",
    re.IGNORECASE,
)
_BANNER_READ_LIMIT = 64 * 1024


def valid_session_id(value: object) -> str | None:
    if not isinstance(value, str) or not _SESSION_ID_RE.fullmatch(value):
        return None
    return value.lower()


def canonical_account_home(account: object) -> Path | None:
    """Return the one canonical Codex home for a safe account directory name."""
    if not isinstance(account, str) or not account:
        return None
    account_path = Path(account)
    if account in {".", ".."} or account_path.parts != (account,):
        return None
    return Path.home() / ".goal-flight" / "accounts" / account / "codex"


def rollout_path(home: Path, session_id: str) -> Path | None:
    expected = valid_session_id(session_id)
    sessions = home / "sessions"
    if expected is None or not sessions.is_dir():
        return None
    for path in sessions.rglob("rollout-*.jsonl"):
        match = _ROLLOUT_NAME_RE.fullmatch(path.name)
        if match and match.group(1).lower() == expected and path.is_file():
            return path
    return None


def rollout_index(home: Path, *, deadline: float | None = None) -> dict[str, Path]:
    sessions = home / "sessions"
    if not sessions.is_dir():
        return {}
    found: dict[str, Path] = {}
    pending = [sessions]
    while pending:
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("rollout index deadline reached")
        directory = pending.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError("rollout index deadline reached")
                    is_directory = entry.is_dir(follow_symlinks=False)
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError("rollout index deadline reached")
                    if is_directory:
                        pending.append(Path(entry.path))
                        continue
                    match = _ROLLOUT_NAME_RE.fullmatch(entry.name)
                    if match:
                        path = Path(entry.path)
                        is_file = path.is_file()
                        if deadline is not None and time.monotonic() >= deadline:
                            raise TimeoutError("rollout index deadline reached")
                        if is_file:
                            found.setdefault(match.group(1).lower(), path)
        except TimeoutError:
            raise
        except OSError:
            # os.walk, used previously, skipped directories it could not read.
            continue
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError("rollout index deadline reached")
    return found


def discover_session_id(home: Path) -> str | None:
    """Return the sole recorded rollout UUID; never guess among multiple sessions."""
    sessions = home / "sessions"
    if not sessions.is_dir():
        return None
    found: set[str] = set()
    for path in sessions.rglob("rollout-*.jsonl"):
        match = _ROLLOUT_NAME_RE.fullmatch(path.name)
        if match and path.is_file():
            found.add(match.group(1).lower())
            if len(found) > 1:
                return None
    return next(iter(found), None)


def session_id_from_tail(
    home: Path, tail: Path, *, rollout_index: dict[str, Path] | None = None
) -> str | None:
    """Return this dispatch's banner UUID after its rollout exists in ``home``.

    Canonical account homes are shared by concurrent dispatches, so their
    rollout directory cannot identify which session belongs to this worker.
    Codex prints the authoritative session id in the dispatch's own banner.
    Only the first banner field is considered, and it is accepted only after a
    matching rollout file exists.
    """
    try:
        with goalflight_terminal.open_tail_reader(tail) as stream:
            prefix = stream.read(_BANNER_READ_LIMIT).decode(
                "utf-8", errors="replace"
            )
    except OSError:
        return None
    for line in prefix.splitlines():
        if line.strip() == "user":
            return None
        match = _BANNER_SESSION_RE.fullmatch(line.strip())
        if match is None:
            continue
        session_id = valid_session_id(match.group(1))
        if session_id is None:
            return None
        if rollout_index is None:
            return session_id if rollout_path(Path(home), session_id) else None
        rollout = rollout_index.get(session_id)
        return session_id if rollout is not None and rollout.is_file() else None
    return None
