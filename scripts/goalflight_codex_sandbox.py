#!/usr/bin/env python3
"""Narrow Codex workspace-write grants for linked Git worktrees."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys


WORKSPACE_WRITE = "workspace-write"


def codex_plugins_off_args() -> list[str]:
    """Disable per-invocation plugin downloads for Codex subprocesses."""
    return ["-c", "features.plugins=false"]


def _resolve_real_user_home() -> Path:
    """Resolve the user home, preferring the passwd database.

    The shared uv cache is the controller's cache (see
    ``shared_worker_uv_cache_dir``), so the passwd home wins when
    ``getpwuid`` succeeds even if ``HOME`` points at a seat override.
    Fall back to an absolute ``HOME`` (then ``USERPROFILE`` on Windows)
    only when the passwd lookup fails, as in Seatbelt seats where
    ``getpwuid`` raises ``KeyError`` for uid 501.
    """
    try:
        import pwd
    except ImportError:
        pass
    else:
        try:
            return Path(pwd.getpwuid(os.getuid()).pw_dir).resolve(strict=False)
        except (KeyError, OSError, OverflowError):
            pass
    for raw in (os.environ.get("HOME", ""), os.environ.get("USERPROFILE", "")):
        candidate = raw.strip()
        if candidate and Path(candidate).is_absolute():
            return Path(candidate).resolve(strict=False)
    raise RuntimeError(
        "goalflight_codex_sandbox: cannot resolve user home; "
        "set HOME (or USERPROFILE on Windows) to the user home directory"
    )


try:
    _REAL_USER_HOME: Path | None = _resolve_real_user_home()
except RuntimeError:
    # Defer the clear error until a home-dependent helper is actually
    # needed so ``codex_plugins_off_args`` (the review-job bootstrap path)
    # stays importable in seats where neither HOME nor pwd resolves.
    _REAL_USER_HOME = None
if _REAL_USER_HOME is not None:
    _SHARED_WORKER_UV_CACHE_DIR: Path | None = (
        _REAL_USER_HOME / ".cache" / "uv"
    ).resolve(strict=False)
else:
    _SHARED_WORKER_UV_CACHE_DIR = None


def _real_user_home() -> Path:
    global _REAL_USER_HOME, _SHARED_WORKER_UV_CACHE_DIR
    if _REAL_USER_HOME is not None:
        return _REAL_USER_HOME
    resolved = _resolve_real_user_home()
    _REAL_USER_HOME = resolved
    _SHARED_WORKER_UV_CACHE_DIR = (resolved / ".cache" / "uv").resolve(
        strict=False
    )
    return resolved


def shared_worker_uv_cache_dir() -> Path:
    """Return uv's controller cache, captured before any worker HOME override."""
    global _SHARED_WORKER_UV_CACHE_DIR
    if _SHARED_WORKER_UV_CACHE_DIR is not None:
        return _SHARED_WORKER_UV_CACHE_DIR
    resolved = (_real_user_home() / ".cache" / "uv").resolve(strict=False)
    _SHARED_WORKER_UV_CACHE_DIR = resolved
    return resolved


def shared_worker_uv_cache_symlink() -> Path | None:
    """Return a cache component that is a symlink under the real user home."""
    path = _real_user_home()
    for component in (".cache", "uv"):
        path /= component
        if path.is_symlink():
            return path
    return None


def shared_worker_uv_cache_write_root() -> Path | None:
    """Refuse shared-cache sandbox grants when its home-relative path is linked."""
    symlink = shared_worker_uv_cache_symlink()
    if symlink is not None:
        print(
            "goalflight: refusing shared uv cache write grant; "
            f"{symlink} is a symlink",
            file=sys.stderr,
            flush=True,
        )
        return None
    return shared_worker_uv_cache_dir()


def _git_path(cwd: Path, flag: str) -> Path | None:
    try:
        proc = subprocess.run(
            ["git", "-C", str(cwd), "rev-parse", flag],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    if not raw:
        return None
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = cwd / path
    return path.resolve()


def linked_worktree_git_dirs(cwd: str | Path) -> tuple[Path, Path] | None:
    """Return absolute (private git-dir, common-dir) for a linked worktree."""
    root = Path(cwd).expanduser().resolve()
    git_dir = _git_path(root, "--git-dir")
    common_dir = _git_path(root, "--git-common-dir")
    if git_dir is None or common_dir is None or git_dir == common_dir:
        return None
    return git_dir, common_dir


def linked_worktree_writable_roots(cwd: str | Path) -> list[str]:
    """Return only Git paths written by a normal linked-worktree commit.

    The private git-dir owns the worktree index, HEAD, and HEAD reflog. A
    branch commit additionally writes new objects, a loose local-branch ref,
    and its shared reflog in the common dir. ``packed-refs`` is read-only in
    this operation: updating a packed branch creates/updates its loose ref.
    """
    dirs = linked_worktree_git_dirs(cwd)
    if dirs is None:
        return []
    git_dir, common_dir = dirs
    common_roots = [
        (common_dir / "objects").resolve(),
        (common_dir / "refs" / "heads").resolve(),
        (common_dir / "logs" / "refs" / "heads").resolve(),
    ]
    if any(path != common_dir and common_dir not in path.parents for path in common_roots):
        return []
    return [str(git_dir), *(str(path) for path in common_roots)]


def worker_task_store_root() -> Path:
    """The ONLY task-store path a worker is granted: the per-repo store parent.

    Resolved through the same override the writers use. ``goalflight_task``
    reads ``$GOALFLIGHT_TASK_STORE_DIR`` first and falls back to
    ``$XDG_STATE_HOME`` (else ``~/.local/state``) + ``goal-flight``; a grant that
    mirrored only the fallback would point somewhere nobody writes whenever the
    override is set -- which is this repo's standing defect class, a value
    asserted to match something it never measured.

    Duplicated here rather than imported because this module is on the sandbox
    path and must stay importable from a bare interpreter with no package on
    sys.path. The XDG-redirect test exists to catch the two drifting apart.

    Scope is ``task-stores/`` and NOT the state base above it: that base also
    holds ``projects.json`` (the cross-project index) and ``setup-backups/``
    (setup-owned), neither of which a worker has any business writing. Narrowing
    further, to this project's own store, needs the directory to exist before
    the worker starts -- otherwise it cannot create it -- so it is a launch-time
    change rather than a grant-time one.
    """
    override = os.environ.get("GOALFLIGHT_TASK_STORE_DIR", "").strip()
    if override:
        base = Path(override).expanduser()
    else:
        xdg = os.environ.get("XDG_STATE_HOME", "").strip()
        state = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "state"
        base = state / "goal-flight"
    return base / "task-stores"


def worker_channel_roots(environment: Mapping[str, str] | None = None) -> list[str]:
    """Paths a sandboxed worker needs beyond its workspace.

    Three things the worker contract REQUIRES were impossible without these,
    and every one surfaced as a bare "Operation not permitted":

    - Posting mail. The worker's only channel was a marker scraped from its
      console log; writing an envelope failed on the messages lock file. That
      is why controllers invented side-channel files.
    - Running its own MANDATORY independent review. Nested codex could not
      initialize its app-server, so three workers correctly refused to commit
      and escalated BLOCKED, and their work sat staged for hours.
    - Capturing a task. Workers are instructed to send out-of-scope findings to
      the store's deferred lane, and the store moved out of the repo to
      XDG_STATE_HOME. The grant did not follow it, so a documented capability
      became another promise the sandbox made impossible.

    The trap this closes: for a codex worker, --os-sandbox maps to CODEX'S OWN
    --sandbox, not to goal-flight's seatbelt profile, so grants added to
    goalflight_os_sandbox never applied here at all. The dispatch record shows
    os_sandbox={profile: None}, which reads as "no sandbox" when in fact codex
    is enforcing its own.

    Scope stays narrow: the messages tree, the codex dispatch homes and the
    task-store parent. The fleet directory holds the registry and derived
    aggregate -- state a worker consumes but must never author -- and is
    deliberately absent, as are the cross-project index and setup backups
    that sit beside the task stores.
    """
    env = os.environ if environment is None else environment
    home = Path(env.get("HOME") or Path.home())
    roots = [
        home / ".goal-flight" / "messages",
        home / ".goal-flight" / "dispatch-homes",
        worker_task_store_root(),
    ]
    configured_home = env.get("CODEX_HOME")
    if configured_home:
        roots.append(Path(configured_home))
    spool = str(env.get("GOALFLIGHT_REMOTE_CI_SPOOL_DIR") or "").strip()
    if spool:
        roots.append(Path(spool).expanduser() / "requests")
    question_outbox = str(env.get("GOALFLIGHT_QUESTION_OUTBOX_DIR") or "").strip()
    if question_outbox:
        roots.append(Path(question_outbox).expanduser())
    # Emit the expanded AND the resolved form of each root. On macOS the temp
    # and state paths are symlinked -- $TMPDIR reports /var/folders/... while
    # the real inode is /private/var/folders/... -- so a grant written one way
    # does not necessarily authorize a write performed the other way. Granting
    # both costs nothing (they name the same directory) and removes a class of
    # "Operation not permitted" that looks like a missing grant when the grant
    # is there under its other name. Mirrors _unique_real_paths in the seatbelt
    # module, which has always done this.
    seen: set[str] = set()
    out: list[str] = []
    for root in roots:
        expanded = root.expanduser()
        candidates = [expanded]
        try:
            candidates.append(expanded.resolve())
        except OSError:
            pass
        for candidate in candidates:
            text = str(candidate)
            if text not in seen:
                seen.add(text)
                out.append(text)
    return out


def codex_workspace_write_args(
    cwd: str | Path | None,
    profile: str | None,
    *,
    environment: Mapping[str, str] | None = None,
) -> list[str]:
    """Build Codex config argv for a linked-worktree workspace-write sandbox."""
    env = os.environ if environment is None else environment
    spool = str(env.get("GOALFLIGHT_REMOTE_CI_SPOOL_DIR") or "").strip()
    question_outbox = str(env.get("GOALFLIGHT_QUESTION_OUTBOX_DIR") or "").strip()
    if profile == "read-only" and (spool or question_outbox):
        # Codex --add-dir is an explicit extra writable workspace root and
        # composes with its read-only primary workspace.
        roots = []
        if spool:
            roots.append(Path(spool).expanduser() / "requests")
        if question_outbox:
            roots.append(Path(question_outbox).expanduser())
        expanded_roots = list(roots)
        for root in roots:
            try:
                expanded_roots.append(root.resolve())
            except OSError:
                pass
        roots = list(dict.fromkeys(expanded_roots))
        return [arg for root in dict.fromkeys(roots) for arg in ("--add-dir", str(root))]
    if profile != WORKSPACE_WRITE:
        return []
    # The cwd guard governs WORKTREE roots only. Channel roots do not depend on
    # cwd at all, and gating them behind it silently granted nothing whenever
    # --cwd was omitted -- which is the default. A worker then failed to post
    # mail AND to start its own review, both reported as bare "Operation not
    # permitted", with no hint that the cause was an argument nobody passed.
    roots = list(linked_worktree_writable_roots(cwd)) if cwd else []
    roots += worker_channel_roots(env)
    cache_root = shared_worker_uv_cache_write_root()
    if cache_root is not None:
        roots.append(str(cache_root))
    value = json.dumps(roots, separators=(",", ":"))
    return ["-c", f"sandbox_workspace_write.writable_roots={value}"]
