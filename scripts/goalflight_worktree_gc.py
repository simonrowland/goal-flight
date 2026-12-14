#!/usr/bin/env python3
"""Report (or remove) git worktrees whose removal is provably safe.

Report-only by default. ``--apply`` is required to remove anything, and every
survivor is printed with the reason it was retained — the reason is how an
operator confirms the tool understood the tree rather than guessed.

Routine merge-down command (run from the repo after integrating a worker branch)::

    python3 scripts/goalflight_worktree_gc.py --into main
    python3 scripts/goalflight_worktree_gc.py --into main --apply

Managed pool worktrees (new ``<repo>/worktrees/s-N`` and migrated legacy
``<repo>/worktrees/<label>/s-N`` / ``wt-N`` paths) are reclaimed only when
their dispatch is provably inactive, the checkout is clean, it is not current,
and its HEAD is already kept or can be pinned before removal. A directory
merely *named* ``s-N`` or ``wt-N`` is ordinary litter: registration is
evidence, not a deletion exemption. If registration cannot be determined, the
verdict is UNKNOWN and the tree is retained.

Shared read-only worktrees under ``<repo>/worktrees/.goalflight-readonly`` are
also listed. They are detached by design, so merge state is not a condition;
cleanliness, dispatch ownership, and current-checkout protection still apply.

Ordinary worktree removal requires the CONJUNCTION of all four conditions:

  1. the worktree's branch is merged into the integration branch; AND
  2. the worktree is clean under an explicit porcelain view, and flagged
     index entries are verified against the on-disk file type, mode, and data; AND
  3. no non-terminal dispatch records that path as its ``worker_cwd``, and no
     identity-live worker whose ledger row carries a liveness verdict; AND
  4. it is not the currently-checked-out path (nor the main worktree).

Why the conjunction, and why "merged" alone is not a predicate
--------------------------------------------------------------

Audit 2026-08-27: 37 worktrees had accumulated under ``worktrees/`` from prior
sessions. The obvious sweep — "branch is an ancestor of main, therefore safe to
delete" — returns TRUE for a worktree whose branch simply EQUALS main because
its worker has not committed yet. A merged-only sweep would have deleted four
ACTIVE workers' in-progress trees; all four were live at audit time. The
predicate answered a different question than the one being asked, and it looked
authoritative. Condition (3) is the one that saves live work.

Condition (3) reads the dispatch ledger — never ``ps``/``pgrep``. ``pgrep``
matches the searcher itself, and a process probe cannot see a worker that has
been dispatched but has not spawned yet; the ledger records the claim at
dispatch time, before any process exists. A future maintainer will be tempted
to drop this check as slow: the four live trees above are what it costs.

Three-state discipline (load-bearing)
-------------------------------------

Every condition distinguishes "I know this is false" from "I could not find
out". UNKNOWN always retains, with a reason naming the check that could not be
performed. If the ledger is unreadable, condition (3) is UNKNOWN for every
worktree — an unreadable record may be exactly the live dispatch that owns the
path. A tool that treats "could not read the ledger" as "no dispatch owns it"
deletes live workers' trees, which is precisely the failure this predicate
exists to prevent. Absence of proof is never proof of absence.

Removal quarantines each live checkout before its final census and payload
verification. A worktree whose directory is already gone has the admin directory
whose readable gitdir names that path removed, and is reported as ``pruned``.
Other admin directories are left in place. There is no repository-wide
``git worktree prune``. Registered Git worktrees come from the repo's own
``git worktree list --porcelain`` output. The sole filesystem exception is a
direct directory under ``worktrees/.goalflight-readonly`` that Git does not
list; it is reported and removed only when clean, unowned, and not current.

``--drop-stale ITEM`` is the explicit operator action for one proven-stale
registration the sweep will not clear. ITEM is one occupancy-lock path whose
lock file is missing, the canonical root occupancy lock with a free flock, a
readable final ledger record proving the worker stopped, and a clear cwd census,
or one real admin directory under ``.git/worktrees``
whose readable gitdir names a checkout path that is absent. A missing, empty,
unreadable, or unparsable gitdir does not prove the checkout is absent, and
a symlinked admin entry is never removed. The edit runs under the allocation
lock, the mutation lock shared with seat creation, and the registry mutex.
The command refuses when the item is no longer
stale, or when the checkout cannot be proven missing. The operator verifies
that no process from that seat is running (for example after a reboot)
before using it.
The occupancy-lock registration is dropped under the registry mutex before
the checkout or its admin directory is removed. A failed drop leaves the
checkout listed, so a later pass can retry. An occupancy path that cannot be
inspected fails the removal and leaves the registration in place. A drop
that succeeds and a removal that then fails, including a deadline, leaves
no stale key; the allocator adopts the lock that is still there, and the
pass exits non-zero.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import errno
import base64
import ctypes
from enum import Enum
import fnmatch
import json
import os
from pathlib import Path
import random
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import uuid
import hashlib
import tarfile
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import goalflight_compat  # noqa: E402
import goalflight_dispatch  # noqa: E402
import goalflight_dispatch_states  # noqa: E402
import goalflight_fs  # noqa: E402
import goalflight_ledger  # noqa: E402
import goalflight_worktree_pool  # noqa: E402
import goalflight_subprocess  # noqa: E402
import goalflight_journal  # noqa: E402
import goalflight_seat_dedupe  # noqa: E402
import goalflight_task  # noqa: E402
import goalflight_wake  # noqa: E402

SCHEMA = "goalflight.worktree-gc.v1"

YES = "yes"
NO = "no"
UNKNOWN = "unknown"

_GIT_TIMEOUT = 30
# Keep-ref reachability and per-seat probes share the command deadline.

_REGENERABLE_IGNORED_PATTERNS = {
    "directories": frozenset(
        {
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            ".ruff_cache",
            ".tox",
            ".venv",
            "node_modules",
            "*.egg-info",
        }
    ),
    "files": frozenset({"*.pyc", ".DS_Store"}),
}
_MAX_IGNORED_ARCHIVE_BYTES = 256 * 1024 * 1024
_UNFINISHED_GIT_OPERATION_PATHS = (
    "rebase-merge",
    "rebase-apply",
    "MERGE_HEAD",
    "CHERRY_PICK_HEAD",
    "REVERT_HEAD",
    "BISECT_LOG",
    "sequencer",
)

# Keep terminal seats for one day: enough time to resume the same session while
# matching the separately retained dispatch scratch window. Branch and keep
# refs preserve committed work after the checkout is reclaimed.
RESUMABLE_TERMINAL_HORIZON_S = 24.0 * 60.0 * 60.0
_MAX_RESUME_LINEAGE_DEPTH = 64

# Ledger rows whose ``state`` / ``terminal_state`` looks settled but may still
# name a live process. ``idle_timeout`` in particular has been observed on a
# worker that stayed identity-live and mid-gate for tens of minutes.
LIVENESS_VERDICTS = frozenset(
    {
        "idle_timeout",
        "worker_dead",
        "blocked",
        "wedged",
        "liveness_indeterminate",
        "inconclusive_timeout",
        "watcher_stopped",
    }
)


def _remaining_timeout(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    return max(0.0, deadline - time.monotonic())


def _deadline_expired(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline


def _git(
    repo: Path,
    *args: str,
    input_bytes: bytes | None = None,
    env: dict[str, str] | None = None,
    timeout: float | None = None,
    deadline: float | None = None,
) -> subprocess.CompletedProcess[Any]:
    effective_timeout = _GIT_TIMEOUT if timeout is None else min(_GIT_TIMEOUT, max(0.0, timeout))
    guard_kwargs = {"timeout": effective_timeout}
    if deadline is not None:
        guard_kwargs["deadline"] = deadline
    guard_error = goalflight_worktree_pool.guard_worktree_mutation(
        repo, *args, **guard_kwargs
    )
    if guard_error is not None:
        detail: Any = guard_error if input_bytes is None else guard_error.encode()
        empty: Any = "" if input_bytes is None else b""
        return subprocess.CompletedProcess(
            ["git", "-C", str(repo), *args], 128, empty, detail
        )
    try:
        run_kwargs: dict[str, Any] = {
            "capture_output": True,
            "timeout": effective_timeout,
            "deadline": deadline,
            "check": False,
        }
        if env is not None:
            run_kwargs["env"] = env
        if input_bytes is None:
            run_kwargs.update(text=True, encoding="utf-8", errors="replace")
        else:
            run_kwargs["input"] = input_bytes
        return goalflight_subprocess.run_with_deadline(
            ["git", "-C", str(repo), *args], **run_kwargs
        )
    except subprocess.TimeoutExpired:
        empty: Any = "" if input_bytes is None else b""
        detail: Any = "git command timed out"
        if input_bytes is not None:
            detail = detail.encode()
        return subprocess.CompletedProcess(
            ["git", "-C", str(repo), *args],
            124,
            empty,
            detail,
        )


def _presence(path: Path) -> str:
    """Return present / absent / unknown. Never use Path.exists() here.

    ``exists()`` answers False for both "not there" and "I could not look".
    Only FileNotFoundError is evidence of absence.
    """
    return goalflight_fs.path_presence(path)


def _resolve(path: str) -> str:
    return os.path.realpath(path)


def _same_path(left: str, right: str) -> bool:
    """Compare paths without aliasing distinct case-sensitive paths."""
    left_real = _resolve(left)
    right_real = _resolve(right)
    if left_real == right_real:
        return True
    try:
        return os.path.samefile(left_real, right_real)
    except (FileNotFoundError, OSError):
        return False


def _condition(verdict: str, reason: str) -> dict[str, str]:
    return {"verdict": verdict, "reason": reason}


# --------------------------------------------------------------------------
# Worktree listing


def list_worktrees(
    repo: Path, *, deadline: float | None = None
) -> tuple[list[dict[str, Any]], str | None]:
    """Parse ``git worktree list --porcelain``. (entries, error)."""
    try:
        proc = _git(
            repo,
            "worktree",
            "list",
            "--porcelain",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return [], f"git worktree list failed ({exc.__class__.__name__})"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or "not a git repository"
        return [], detail
    entries: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for line in proc.stdout.splitlines():
        if line.startswith("worktree "):
            current = {"path": line[len("worktree "):].strip(), "branch": None,
                       "detached": False, "prunable": False, "bare": False}
            entries.append(current)
        elif current is None:
            continue
        elif line.startswith("branch "):
            ref = line.split(" ", 1)[1].strip()
            current["branch"] = ref.removeprefix("refs/heads/")
        elif line.startswith("HEAD "):
            current["head"] = line.split(" ", 1)[1].strip()
        elif line == "detached":
            current["detached"] = True
        elif line.startswith("prunable"):
            current["prunable"] = True
        elif line == "bare":
            current["bare"] = True
    return entries, None


def main_worktree_path(repo: Path, *, deadline: float | None = None) -> str | None:
    """Absolute path of the main worktree, via the common git dir's parent."""
    try:
        proc = _git(
            repo,
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    common = proc.stdout.strip()
    if not common:
        return None
    return _resolve(str(Path(common).parent))


def current_checkout_path(
    repo: Path, *, deadline: float | None = None
) -> tuple[str | None, str | None]:
    """The checked-out path for the repo argument. (path, error)."""
    try:
        proc = _git(
            repo,
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return None, f"git rev-parse --show-toplevel failed ({exc.__class__.__name__})"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or "cannot resolve checkout"
        return None, detail
    return _resolve(proc.stdout.strip()), None


# --------------------------------------------------------------------------
# The four conditions. Each returns _condition(YES|NO|UNKNOWN, reason).


def check_merged(
    repo: Path,
    branch: str | None,
    detached: bool,
    into: str,
    *,
    deadline: float | None = None,
) -> dict[str, str]:
    """Condition 1: the branch is merged into the integration branch."""
    if detached or not branch:
        return _condition(
            UNKNOWN,
            "detached HEAD: no branch to test for merge state",
        )
    if _deadline_expired(deadline):
        return _condition(UNKNOWN, "merge check deadline expired; retaining checkout")
    try:
        base = _git(
            repo,
            "rev-parse",
            "--verify",
            "--quiet",
            f"{into}^{{commit}}",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"cannot resolve integration branch {into!r} ({exc.__class__.__name__})",
        )
    if base.returncode != 0:
        return _condition(
            UNKNOWN,
            f"integration branch {into!r} does not exist, so merge state "
            "cannot be evaluated",
        )
    try:
        branch_commit = _git(
            repo,
            "rev-parse",
            "--verify",
            "--quiet",
            f"{branch}^{{commit}}",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"branch {branch!r} commit could not be resolved ({exc.__class__.__name__})",
        )
    if branch_commit.returncode != 0:
        return _condition(UNKNOWN, f"branch {branch!r} commit could not be resolved")
    kept = goalflight_worktree_pool.keep_ref_containing_commit(
        repo,
        branch_commit.stdout.strip(),
        timeout=_remaining_timeout(deadline),
        deadline=deadline,
    )
    if kept["verdict"] == YES:
        return _condition(YES, str(kept["reason"]))
    if kept["verdict"] == UNKNOWN:
        return _condition(UNKNOWN, str(kept["reason"]))
    if _deadline_expired(deadline):
        return _condition(UNKNOWN, "merge check deadline expired; retaining checkout")
    try:
        proc = _git(
            repo,
            "merge-base",
            "--is-ancestor",
            branch,
            into,
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"ancestry of branch {branch!r} could not be evaluated "
            f"({exc.__class__.__name__})",
        )
    if proc.returncode == 0:
        return _condition(YES, f"branch {branch!r} is merged into {into!r}")
    if proc.returncode == 1:
        # Ancestry answers "is this branch an ancestor of main?", but the
        # question is "is this branch's work in main?". Every branch whose
        # commits landed by rebase, squash, or cherry-pick fails the ancestry
        # test forever, so its worktree can never be reclaimed -- which is how
        # a checkout accumulates dozens of immortal trees holding work that is
        # already shipped.
        #
        # git cherry compares by patch-id: "+ <sha>" is a commit with no
        # equivalent upstream, "- <sha>" is one already applied. No "+" lines
        # means nothing unique is left to protect.
        if _deadline_expired(deadline):
            return _condition(UNKNOWN, "merge check deadline expired; retaining checkout")
        try:
            cherry = _git(
                repo,
                "cherry",
                into,
                branch,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"branch {branch!r} is not an ancestor of {into!r} and patch "
                f"equivalence could not be evaluated ({exc.__class__.__name__})",
            )
        if cherry.returncode != 0:
            detail = (cherry.stderr or cherry.stdout).strip() or f"exit {cherry.returncode}"
            return _condition(
                UNKNOWN,
                f"branch {branch!r} is not an ancestor of {into!r} and patch "
                f"equivalence could not be evaluated ({detail})",
            )
        unique = [
            line for line in cherry.stdout.splitlines() if line.startswith("+")
        ]
        if not unique:
            return _condition(
                YES,
                f"every commit on branch {branch!r} is already applied in "
                f"{into!r} (patch-id equivalent, not an ancestor)",
            )
        return _condition(
            NO,
            f"branch {branch!r} has {len(unique)} commit(s) not in {into!r}",
        )
    detail = (proc.stderr or proc.stdout).strip() or f"exit {proc.returncode}"
    return _condition(
        UNKNOWN,
        f"ancestry of branch {branch!r} could not be evaluated ({detail})",
    )


def check_clean(
    path: str,
    *,
    directory_state: str,
    read_only: bool = False,
    deadline: float | None = None,
) -> dict[str, str]:
    """Condition 2: the worktree and index expose no hidden changes.

    A missing directory is vacuously clean: there is no on-disk work left to
    protect, and reclamation of the administrative entry is the prune path.
    An unverifiable directory is never assumed clean.
    """
    if directory_state == "absent":
        return _condition(
            YES,
            "worktree directory absent; no on-disk work to protect",
        )
    if directory_state == "unknown":
        return _condition(
            UNKNOWN,
            "worktree directory presence unverifiable, so cleanliness is unknown",
        )
    if _deadline_expired(deadline):
        return _condition(UNKNOWN, "cleanliness check deadline expired; retaining checkout")
    worktree = Path(path)
    try:
        git_dir_proc = _git(
            worktree,
            "rev-parse",
            "--git-dir",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"worktree git directory could not be resolved ({exc.__class__.__name__})",
        )
    if git_dir_proc.returncode != 0:
        detail = (git_dir_proc.stderr or git_dir_proc.stdout).strip() or f"exit {git_dir_proc.returncode}"
        return _condition(UNKNOWN, f"worktree git directory could not be resolved ({detail})")
    git_dir = Path(git_dir_proc.stdout.strip())
    if not git_dir.is_absolute():
        git_dir = worktree / git_dir
    active_operations = [
        name
        for name in _UNFINISHED_GIT_OPERATION_PATHS
        if (git_dir / name).exists() or (git_dir / name).is_symlink()
    ]
    if active_operations:
        return _condition(
            NO,
            "worktree has an unfinished Git operation "
            f"({', '.join(active_operations)})",
        )
    try:
        index = _git(
            worktree,
            "ls-files",
            "--stage",
            "-z",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"git ls-files --stage could not run ({exc.__class__.__name__}), "
            "so submodule entries are unknown",
        )
    if index.returncode != 0:
        detail = (index.stderr or index.stdout).strip() or f"exit {index.returncode}"
        return _condition(
            UNKNOWN,
            f"git ls-files --stage failed ({detail}), so submodule entries are unknown",
        )
    gitlinks: list[str] = []
    stage_zero_entries: dict[str, tuple[str, str]] = {}
    for record in index.stdout.split("\0"):
        if not record:
            continue
        header, separator, item_path = record.partition("\t")
        fields = header.split()
        if not separator or len(fields) != 3:
            return _condition(
                UNKNOWN,
                "git ls-files --stage returned an unparseable entry, "
                "so cleanliness is unknown",
            )
        mode, oid, stage = fields
        if mode == "160000":
            gitlinks.append(record)
        if stage == "0":
            stage_zero_entries[item_path] = (mode, oid)
    if gitlinks:
        return _condition(
            NO,
            f"worktree index contains submodule gitlink entries ({len(gitlinks)})",
        )
    try:
        proc = _git(
            worktree,
            "--no-optional-locks",
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--ignore-submodules=none",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"git status could not run ({exc.__class__.__name__}), "
            "so cleanliness is unknown",
        )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or f"exit {proc.returncode}"
        return _condition(
            UNKNOWN,
            f"git status failed ({detail}), so cleanliness is unknown",
        )
    dirty = [line for line in proc.stdout.splitlines() if line.strip()]
    partially_populated = 0
    if dirty:
        if read_only and all(line.startswith(" D ") for line in dirty):
            partially_populated = len(dirty)
        else:
            return _condition(
                NO,
                f"worktree has uncommitted or untracked files ({len(dirty)} entries)",
            )
    try:
        index = _git(
            worktree,
            "ls-files",
            "-v",
            "-z",
            input_bytes=b"",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return _condition(
            UNKNOWN,
            f"git ls-files could not run ({exc.__class__.__name__}), "
            "so index flags are unknown",
        )
    if index.returncode != 0:
        detail = (index.stderr or index.stdout).strip() or f"exit {index.returncode}"
        return _condition(
            UNKNOWN,
            f"git ls-files failed ({detail}), so index flags are unknown",
        )
    flagged: list[tuple[str, str]] = []
    for record in index.stdout.split(b"\0"):
        if not record:
            continue
        tag = record[:1]
        if not (tag.islower() or tag == b"S"):
            continue
        if len(record) < 3 or record[1:2] != b" ":
            return _condition(
                UNKNOWN,
                "git ls-files -v returned an unparseable index flag, "
                "so cleanliness is unknown",
            )
        flag_kind = "skip" if tag == b"S" else "assume"
        if flag_kind == "skip":
            try:
                item_path = record[2:].decode("utf-8")
            except UnicodeDecodeError:
                return _condition(
                    UNKNOWN,
                    "skip-worktree path is not valid UTF-8, so cleanliness is unknown",
                )
        else:
            item_path = record[2:].decode("utf-8", errors="replace")
        flagged.append((item_path, flag_kind))

    missing_skip_paths: list[str] = []
    present_paths: list[str] = []
    symlink_paths: list[tuple[str, bytes]] = []
    for item_path, flag_kind in flagged:
        if _deadline_expired(deadline):
            return _condition(
                UNKNOWN, "cleanliness check deadline expired; retaining checkout"
            )
        expected = stage_zero_entries.get(item_path)
        if expected is None:
            return _condition(
                UNKNOWN,
                f"index-flagged path has no stage-0 entry ({item_path}), "
                "so cleanliness is unknown",
            )
        expected_mode, _expected_oid = expected
        try:
            path_stat = os.lstat(worktree / item_path)
        except FileNotFoundError:
            if flag_kind == "skip":
                missing_skip_paths.append(item_path)
                continue
            return _condition(
                NO,
                f"hidden local modification: assume-unchanged path is missing ({item_path})",
            )
        except OSError as exc:
            return _condition(
                UNKNOWN,
                f"index-flagged path could not be checked ({exc.__class__.__name__}), "
                "so cleanliness is unknown",
            )
        if expected_mode == "120000":
            if not stat.S_ISLNK(path_stat.st_mode):
                return _condition(
                    NO,
                    f"hidden local modification in index-flagged path ({item_path})",
                )
            try:
                symlink_target = os.fsencode(os.readlink(worktree / item_path))
            except OSError as exc:
                return _condition(
                    UNKNOWN,
                    f"index-flagged symlink could not be read "
                    f"({exc.__class__.__name__}), so cleanliness is unknown",
                )
            symlink_paths.append((item_path, symlink_target))
        elif expected_mode in {"100644", "100755"}:
            if not stat.S_ISREG(path_stat.st_mode):
                return _condition(
                    NO,
                    f"hidden local modification in index-flagged path ({item_path})",
                )
            executable = bool(path_stat.st_mode & 0o111)
            if executable != (expected_mode == "100755"):
                return _condition(
                    NO,
                    f"hidden local modification in index-flagged path ({item_path})",
                )
            present_paths.append(item_path)
        else:
            return _condition(
                UNKNOWN,
                f"index-flagged path has unsupported stage-0 mode "
                f"{expected_mode} ({item_path}), so cleanliness is unknown",
            )

    if missing_skip_paths:
        if _deadline_expired(deadline):
            return _condition(
                UNKNOWN, "cleanliness check deadline expired; retaining checkout"
            )
        try:
            sparse_config = _git(
                worktree,
                "config",
                "--bool",
                "--get",
                "core.sparseCheckout",
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"sparse-checkout setting could not be read ({exc.__class__.__name__})",
            )
        if sparse_config.returncode == 1:
            sparse_checkout = False
        elif sparse_config.returncode == 0 and sparse_config.stdout.strip() in {
            "true",
            "false",
        }:
            sparse_checkout = sparse_config.stdout.strip() == "true"
        else:
            detail = (sparse_config.stderr or sparse_config.stdout).strip() or (
                f"exit {sparse_config.returncode}"
            )
            return _condition(
                UNKNOWN,
                f"sparse-checkout setting could not be read ({detail})",
            )
        if not sparse_checkout:
            return _condition(
                NO,
                "skip-worktree paths are absent outside sparse checkout "
                f"({len(missing_skip_paths)} entries)",
            )
        if _deadline_expired(deadline):
            return _condition(
                UNKNOWN, "cleanliness check deadline expired; retaining checkout"
            )
        try:
            cone_config = _git(
                worktree,
                "config",
                "--bool",
                "--get",
                "core.sparseCheckoutCone",
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"sparse-checkout mode could not be read ({exc.__class__.__name__})",
            )
        if cone_config.returncode == 1:
            cone_mode = False
        elif cone_config.returncode == 0 and cone_config.stdout.strip() in {
            "true",
            "false",
        }:
            cone_mode = cone_config.stdout.strip() == "true"
        else:
            detail = (cone_config.stderr or cone_config.stdout).strip() or (
                f"exit {cone_config.returncode}"
            )
            return _condition(
                UNKNOWN,
                f"sparse-checkout mode could not be read ({detail})",
            )
        try:
            sparse_rules = _git(
                worktree,
                "sparse-checkout",
                "check-rules",
                "-z",
                "--cone" if cone_mode else "--no-cone",
                input_bytes=b"\0".join(
                    os.fsencode(item_path) for item_path in missing_skip_paths
                ) + b"\0",
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"sparse-checkout rules could not be checked "
                f"({exc.__class__.__name__})",
            )
        if sparse_rules.returncode != 0:
            detail = sparse_rules.stderr.strip() or f"exit {sparse_rules.returncode}"
            if isinstance(detail, bytes):
                detail = detail.decode(errors="replace")
            return _condition(
                UNKNOWN,
                f"sparse-checkout rules could not be checked ({detail})",
            )
        matched_paths = sparse_rules.stdout.split(b"\0")
        if matched_paths and matched_paths[-1] == b"":
            matched_paths.pop()
        requested_paths = {os.fsencode(path) for path in missing_skip_paths}
        if not set(matched_paths).issubset(requested_paths):
            return _condition(
                UNKNOWN,
                "sparse-checkout rules returned an unexpected path, "
                "so cleanliness is unknown",
            )
        if matched_paths:
            included = {path.decode(errors="replace") for path in matched_paths}
            return _condition(
                NO,
                "hidden local modification: sparse-included skip-worktree path "
                f"is missing ({', '.join(sorted(included)[:3])})",
            )

    if present_paths:
        if _deadline_expired(deadline):
            return _condition(
                UNKNOWN, "cleanliness check deadline expired; retaining checkout"
            )
        try:
            hashes = _git(
                worktree,
                "hash-object",
                "--",
                *present_paths,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"index-flagged file content could not be read ({exc.__class__.__name__})",
            )
        if hashes.returncode != 0:
            detail = (hashes.stderr or hashes.stdout).strip() or f"exit {hashes.returncode}"
            return _condition(
                UNKNOWN,
                f"index-flagged file content could not be read ({detail})",
            )
        actual_oids = hashes.stdout.splitlines()
        if len(actual_oids) != len(present_paths):
            return _condition(
                UNKNOWN,
                "git hash-object returned an unexpected number of results, "
                "so cleanliness is unknown",
            )
        for item_path, actual_oid in zip(present_paths, actual_oids):
            if actual_oid != stage_zero_entries[item_path][1]:
                return _condition(
                    NO,
                    f"hidden local modification in index-flagged path ({item_path})",
                )

    for item_path, symlink_target in symlink_paths:
        if _deadline_expired(deadline):
            return _condition(
                UNKNOWN, "cleanliness check deadline expired; retaining checkout"
            )
        try:
            target_hash = _git(
                worktree,
                "hash-object",
                "--stdin",
                input_bytes=symlink_target,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"index-flagged symlink content could not be hashed "
                f"({exc.__class__.__name__})",
            )
        if target_hash.returncode != 0:
            detail = target_hash.stderr.strip() or f"exit {target_hash.returncode}"
            if isinstance(detail, bytes):
                detail = detail.decode(errors="replace")
            return _condition(
                UNKNOWN,
                f"index-flagged symlink content could not be hashed ({detail})",
            )
        actual_oid = target_hash.stdout.decode().strip()
        if actual_oid != stage_zero_entries[item_path][1]:
            return _condition(
                NO,
                f"hidden local modification in index-flagged path ({item_path})",
            )

    if partially_populated:
        return _condition(
            YES,
            "partially populated read-only checkout "
            f"({partially_populated} tracked files missing)",
        )
    return _condition(YES, "worktree is clean")


def _ignored_path_has_protected_ancestor(item: str, protected: set[str]) -> bool:
    """Return whether item is itself or is nested below a protected path."""
    if item in protected:
        return True
    separator = item.find("/")
    while separator != -1:
        if item[:separator] in protected:
            return True
        separator = item.find("/", separator + 1)
    return False


def _ignored_payload_roots(
    worktree: Path, *, deadline: float | None
) -> tuple[list[str] | None, str | None]:
    """List ignored payloads, omitting only the fixed regenerable-cache set."""
    if _deadline_expired(deadline):
        return None, "ignored-file listing deadline expired"
    try:
        proc = _git(
            worktree,
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return None, f"ignored-file listing could not run ({exc.__class__.__name__})"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or f"exit {proc.returncode}"
        return None, f"ignored-file listing failed ({detail})"

    ignored = [item for item in proc.stdout.split("\0") if item]
    protected: list[str] = []
    protected_paths: set[str] = set()
    for raw_item in sorted(ignored, key=lambda value: (value.count("/"), value)):
        item = raw_item.rstrip("/")
        parts = item.split("/")
        if item.startswith("/") or any(part == ".." for part in parts):
            return None, f"ignored-file listing contained an unsafe path ({item!r})"
        try:
            item_is_directory = False
            under_regenerable_directory = False
            for index, part in enumerate(parts):
                candidate = worktree.joinpath(*parts[: index + 1])
                mode = candidate.lstat().st_mode
                is_directory = stat.S_ISDIR(mode)
                if is_directory and any(
                    fnmatch.fnmatchcase(part, pattern)
                    for pattern in _REGENERABLE_IGNORED_PATTERNS["directories"]
                ):
                    under_regenerable_directory = True
                    break
                if index == len(parts) - 1:
                    item_is_directory = is_directory
        except OSError as exc:
            return None, f"ignored path could not be inspected ({item}: {exc})"
        if under_regenerable_directory:
            continue
        if not item_is_directory and any(
            fnmatch.fnmatchcase(parts[-1], pattern)
            for pattern in _REGENERABLE_IGNORED_PATTERNS["files"]
        ):
            continue
        if not _ignored_path_has_protected_ancestor(item, protected_paths):
            protected.append(item)
            protected_paths.add(item)
    return protected, None


def _ignored_payload_size(path: Path, *, limit: int) -> int:
    """Count logical bytes without following symlinks or allocating file data."""
    total = 0
    pending = [path]
    while pending:
        current = pending.pop()
        info = current.lstat()
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(current) as children:
                pending.extend(Path(child.path) for child in children)
        elif stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            total += info.st_size
            if total > limit:
                return total
    return total


def _ignored_archive_directory(worktree: Path) -> tuple[Path | None, str | None]:
    """Resolve the archive destination and reject overlap with a seat."""
    configured_archive_dir = os.environ.get("GOALFLIGHT_SEAT_ARCHIVE_DIR", "").strip()
    archive_dir = (
        Path(configured_archive_dir).expanduser()
        if configured_archive_dir
        else Path.home() / ".goal-flight" / "seat-archive"
    )
    try:
        archive_lstat = archive_dir.lstat()
    except FileNotFoundError:
        archive_lstat = None
    except OSError as exc:
        return None, f"archive path could not be inspected ({exc})"
    if archive_lstat is not None:
        if stat.S_ISLNK(archive_lstat.st_mode):
            return None, "archive path is a symlink; retaining checkout"
        if not stat.S_ISDIR(archive_lstat.st_mode):
            return None, "archive path is not a directory; retaining checkout"
    try:
        resolved_worktree = worktree.resolve(strict=True)
        resolved_archive_dir = archive_dir.resolve(strict=False)
        worktree_stat = resolved_worktree.stat()
        worktree_identity = (worktree_stat.st_dev, worktree_stat.st_ino)
        for ancestor in (resolved_archive_dir, *resolved_archive_dir.parents):
            try:
                ancestor_stat = ancestor.stat()
            except FileNotFoundError:
                continue
            if (ancestor_stat.st_dev, ancestor_stat.st_ino) == worktree_identity:
                return None, "archive path overlaps worktree; retaining checkout"
    except (OSError, ValueError) as exc:
        return None, f"archive path could not be resolved ({exc})"
    try:
        archive_stat = resolved_archive_dir.stat()
    except FileNotFoundError:
        archive_stat = None
    except OSError as exc:
        return None, f"archive path could not be resolved ({exc})"
    if archive_stat is not None:
        archive_identity = (archive_stat.st_dev, archive_stat.st_ino)
        try:
            for ancestor in (resolved_worktree, *resolved_worktree.parents):
                ancestor_stat = ancestor.stat()
                if (ancestor_stat.st_dev, ancestor_stat.st_ino) == archive_identity:
                    return None, "archive path overlaps worktree; retaining checkout"
        except OSError as exc:
            return None, f"archive path could not be resolved ({exc})"
    return resolved_archive_dir, None


def _archive_ignored_payload(
    worktree: Path, *, deadline: float | None,
    captured_roots: list[str] | None = None,
) -> tuple[str | None, str | None]:
    """Archive non-cache ignored content atomically before a checkout is removed."""
    archive_dir, error = _ignored_archive_directory(worktree)
    if error is not None or archive_dir is None:
        return None, error or "archive path could not be resolved"

    roots, error = _ignored_payload_roots(worktree, deadline=deadline)
    if error is not None:
        return None, error
    if captured_roots is not None:
        captured_roots.extend(roots or [])
    if not roots:
        return None, None

    payload_bytes = 0
    try:
        for relative in roots:
            payload_bytes += _ignored_payload_size(
                worktree / relative, limit=_MAX_IGNORED_ARCHIVE_BYTES - payload_bytes
            )
            if payload_bytes > _MAX_IGNORED_ARCHIVE_BYTES:
                return None, "ignored payload exceeds 256 MiB"
    except OSError as exc:
        return None, f"ignored payload size could not be measured ({exc})"

    temporary: str | None = None
    try:
        if _deadline_expired(deadline):
            return None, "ignored payload archive deadline expired"
        head = _git(
            worktree,
            "rev-parse",
            "--short=12",
            "HEAD",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
        if head.returncode != 0:
            detail = (head.stderr or head.stdout).strip() or f"exit {head.returncode}"
            return None, f"worktree HEAD could not be resolved for archive ({detail})"
        missing_archive_dirs: list[Path] = []
        directory = archive_dir
        while True:
            try:
                directory.lstat()
                break
            except FileNotFoundError:
                missing_archive_dirs.append(directory)
                if directory.parent == directory:
                    return None, "archive path could not be resolved"
                directory = directory.parent
        for directory in reversed(missing_archive_dirs):
            try:
                directory.mkdir()
            except FileExistsError:
                info = directory.lstat()
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                    return None, "archive path changed during creation; retaining checkout"
            else:
                parent_fd = os.open(
                    directory.parent,
                    os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
                )
                try:
                    # Persist the new directory entry before any seat removal.
                    os.fsync(parent_fd)
                finally:
                    os.close(parent_fd)
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        archive = archive_dir / f"{worktree.name}-{stamp}-{head.stdout.strip()}.tar.gz"
        if archive.exists():
            return None, "ignored payload archive name already exists; retaining checkout"
        fd, temporary = tempfile.mkstemp(
            prefix=f".{archive.name}.", suffix=".tmp", dir=archive_dir
        )
        os.close(fd)
        command = ["tar", "-czf", temporary, "-C", str(worktree), "--", *roots]
        try:
            written = goalflight_subprocess.run_with_deadline(
                command,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                env={**os.environ, "COPYFILE_DISABLE": "1"},
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return None, f"ignored payload archive failed ({exc})"
        if written.returncode != 0:
            detail = (written.stderr or "").strip() or f"exit {written.returncode}"
            return None, f"ignored payload archive failed ({detail})"
        try:
            verified = goalflight_subprocess.run_with_deadline(
                ["tar", "-tzf", temporary],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return None, f"ignored payload archive could not be verified ({exc})"
        if verified.returncode != 0:
            detail = (verified.stderr or "").strip() or f"exit {verified.returncode}"
            return None, f"ignored payload archive verification failed ({detail})"
        # The archive must be durable before any caller can remove the only
        # source copy. The temporary file is created in archive_dir, so syncing
        # its contents and then the published directory covers the same FS.
        archive_fd = os.open(temporary, os.O_RDONLY)
        try:
            os.fsync(archive_fd)
        finally:
            os.close(archive_fd)
        try:
            os.link(temporary, archive)
        except FileExistsError:
            return None, "ignored payload archive name already exists; retaining checkout"
        directory_fd = os.open(archive_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        os.unlink(temporary)
        temporary = None
        try:
            listed = goalflight_subprocess.run_with_deadline(
                ["tar", "-tzf", str(archive)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return None, f"written ignored payload archive could not be listed ({exc})"
        if listed.returncode != 0:
            detail = (listed.stderr or "").strip() or f"exit {listed.returncode}"
            return None, f"written ignored payload archive is unreadable ({detail})"
        return str(archive), None
    except OSError as exc:
        return None, f"ignored payload archive failed ({exc})"
    finally:
        if temporary is not None:
            with contextlib.suppress(OSError):
                os.unlink(temporary)


def check_keep_ref(
    repo: Path,
    path: str,
    *,
    branch: str | None,
    directory_state: str,
    allow_pin: bool,
    deadline: float | None = None,
    keep_ref_batch: dict[str, Any] | None = None,
    head_from_registration: bool = False,
) -> dict[str, str]:
    """Check whether HEAD is kept, or can be pinned before a pool seat is removed."""
    if _deadline_expired(deadline):
        return _condition(UNKNOWN, "keep-ref check deadline expired; retaining checkout")
    marked_unusable, marker_error = _unusable_seat_marker_state(Path(path))
    if marker_error is not None:
        return _condition(UNKNOWN, marker_error)
    if marked_unusable or head_from_registration:
        try:
            commit = goalflight_worktree_pool._registered_worktree_head(
                repo,
                Path(path),
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (
            OSError,
            subprocess.SubprocessError,
            goalflight_worktree_pool.WorktreeSeatError,
        ) as exc:
            return _condition(
                UNKNOWN,
                f"registered worktree HEAD could not be resolved ({exc.__class__.__name__})",
            )
    else:
        head_ref = (
            f"{branch}^{{commit}}"
            if directory_state == "absent" and branch
            else "HEAD^{commit}"
            if directory_state == "present"
            else None
        )
        head_cwd = repo if directory_state == "absent" else Path(path)
        if head_ref is None:
            return _condition(UNKNOWN, "cannot resolve missing worktree HEAD")
        try:
            head = _git(
                head_cwd,
                "rev-parse",
                "--verify",
                "--quiet",
                head_ref,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return _condition(
                UNKNOWN,
                f"worktree HEAD could not be resolved ({exc.__class__.__name__})",
            )
        if head.returncode != 0:
            return _condition(UNKNOWN, "worktree HEAD could not be resolved")
        commit = head.stdout.strip()
    if keep_ref_batch is None:
        kept = goalflight_worktree_pool.keep_ref_containing_commit(
            repo,
            commit,
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
    elif keep_ref_batch.get("error"):
        return _condition(UNKNOWN, str(keep_ref_batch["error"]))
    elif not isinstance(keep_ref_batch.get("unreachable"), set):
        return _condition(UNKNOWN, "keep-ref reachability snapshot is unavailable")
    elif commit not in keep_ref_batch.get("candidates", set()):
        return _condition(
            UNKNOWN,
            "worktree HEAD was not included in the repo keep-ref snapshot",
        )
    elif commit not in keep_ref_batch["unreachable"]:
        kept = {
            "verdict": YES,
            "reason": "commit is preserved by a goal-flight keep ref",
            "keep_ref": keep_ref_batch.get("only_ref"),
        }
    else:
        kept = {
            "verdict": NO,
            "reason": "commit is not reachable from a goal-flight keep ref",
            "keep_ref": None,
        }
    if kept["verdict"] == YES:
        result = {
            "verdict": YES,
            "reason": str(kept["reason"]),
        }
        if kept.get("keep_ref"):
            result["keep_ref"] = str(kept["keep_ref"])
        return result
    if kept["verdict"] == UNKNOWN:
        return _condition(UNKNOWN, str(kept["reason"]))
    if allow_pin and directory_state == "present":
        return {
            "verdict": YES,
            "reason": "tip will be pinned to a dispatch keep ref before removal",
            "pin_required": "yes",
        }
    return _condition(NO, "worktree HEAD is not reachable from a goal-flight keep ref")


def _keep_ref_reachability_batch(
    repo: Path,
    commits: set[str],
    *,
    deadline: float | None,
) -> dict[str, Any]:
    """Classify candidate commits with one bounded reachability walk per repo."""
    if not commits:
        return {"candidates": set(), "unreachable": set(), "only_ref": None, "error": None}
    if _deadline_expired(deadline):
        return {
            "candidates": set(commits), "unreachable": set(), "only_ref": None,
            "error": "keep-ref check deadline expired; retaining checkout",
        }

    def run_git(*args: str, input_text: str | None = None) -> subprocess.CompletedProcess[str] | None:
        timeout = _remaining_timeout(deadline)
        if timeout is not None and timeout <= 0:
            return None
        guard_error = goalflight_worktree_pool.guard_worktree_mutation(
            repo, *args, timeout=timeout, deadline=deadline
        )
        if guard_error is not None:
            return subprocess.CompletedProcess(["git", *args], 128, "", guard_error)
        try:
            return goalflight_subprocess.run_with_deadline(
                ["git", "-C", str(repo), *args],
                input=input_text,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                deadline=deadline,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None

    refs = run_git(
        "for-each-ref", "--format=%(refname)",
        "refs/goalflight/keep/", "refs/keep/", "refs/heads/keep/",
    )
    if refs is None or refs.returncode != 0:
        detail = "deadline expired" if refs is None else (refs.stderr or refs.stdout).strip()
        return {"candidates": set(commits), "unreachable": set(), "only_ref": None, "error": f"keep-ref reachability could not be checked ({detail or 'git failed'})"}
    keep_refs = refs.stdout.splitlines()
    if not keep_refs:
        return {"candidates": set(commits), "unreachable": set(commits), "only_ref": None, "error": None}

    # Positive candidates followed by one negative ref set lets rev-list walk
    # the candidate graph once and omit every commit protected by any keep ref.
    revisions = "\n".join((*sorted(commits), "--not", *keep_refs)) + "\n"
    walked = run_git("rev-list", "--stdin", input_text=revisions)
    if walked is None or walked.returncode != 0:
        detail = "deadline expired" if walked is None else (walked.stderr or walked.stdout).strip()
        return {"candidates": set(commits), "unreachable": set(), "only_ref": None, "error": f"keep-ref reachability could not be checked ({detail or 'git failed'})"}
    return {
        "candidates": set(commits),
        "unreachable": set(walked.stdout.splitlines()),
        "only_ref": keep_refs[0] if len(keep_refs) == 1 else None,
        "error": None,
    }


def check_read_only_grace(path: str, *, directory_state: str) -> dict[str, str]:
    """Keep detached checkouts inside the allocator's grace window."""
    if directory_state == "absent":
        return _condition(YES, "checkout directory absent; no grace window applies")
    if directory_state == "unknown":
        return _condition(UNKNOWN, "checkout age could not be evaluated")
    try:
        age_s = max(0.0, time.time() - Path(path).stat().st_mtime)
    except OSError as exc:
        return _condition(UNKNOWN, f"checkout age could not be evaluated ({exc})")
    grace_s = float(goalflight_worktree_pool.READ_ONLY_WORKTREE_GRACE_S)
    if age_s < grace_s:
        return _condition(
            NO,
            f"checkout is inside the {grace_s:g}s read-only grace window",
        )
    return _condition(YES, "read-only grace window elapsed")


def _unregistered_read_only_size(path: Path) -> int | None:
    """Return the directory's logical size, or None when it cannot be read."""
    try:
        return _ignored_payload_size(path, limit=2**63 - 1)
    except OSError:
        return None


def _unregistered_read_only_entries(
    repo: Path,
    listed: list[dict[str, Any]],
    *,
    project_root: Path,
    ledger_dir: Path,
    ledger_index: LedgerIndex,
    current_checkout: str | None,
    current_error: str | None,
    deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    only_paths: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Report direct read-only pool directories absent from Git's worktree list."""
    root = goalflight_worktree_pool.read_only_worktree_root(project_root)
    if _presence(root) != "present" or root.is_symlink():
        return []
    registered = {_resolve(item["path"]) for item in listed}
    try:
        with os.scandir(root) as children:
            paths = [Path(child.path) for child in children]
    except OSError:
        return []
    entries: list[dict[str, Any]] = []
    for path in sorted(paths):
        if deadline is not None and _deadline_expired(deadline):
            break
        resolved = _resolve(str(path))
        if resolved in registered or (only_paths is not None and resolved not in only_paths):
            continue
        try:
            mode = path.lstat().st_mode
        except OSError:
            continue
        if not stat.S_ISDIR(mode):
            continue
        size_bytes = _unregistered_read_only_size(path)
        unowned = check_unowned(
            str(path),
            ledger_dir,
            project_root=project_root,
            ledger_index=ledger_index,
            identity_deadline=deadline,
            gc_worktree_branch="",
            **(
                {"process_cwd_census": process_cwd_census}
                if process_cwd_census is not None else {}
            ),
            **(
                {"open_file_census": open_file_census}
                if open_file_census is not None else {}
            ),
            check_open_files=check_open_files,
        )
        not_current = check_not_current(
            str(path),
            current_checkout=current_checkout,
            current_error=current_error,
        )
        conditions = {"unowned": unowned, "not_current": not_current}
        entries.append({
            "path": str(path),
            "branch": None,
            "detached": True,
            "read_only": True,
            "kind": "unregistered-read-only",
            "size_bytes": size_bytes,
            "decision": "retain",
            "reason": (
                "directory is absent from git worktree list; report only and "
                "remove manually after review"
            ),
            "conditions": conditions,
        })
    return entries


def read_ledger_records(
    ledger_dir: Path, *, deadline: float | None = None
) -> tuple[list[dict[str, Any]], list[str]]:
    """Return (records, unreadable_files) from the dispatch runs directory.

    ``goalflight_ledger.read_records`` collapses a corrupt file into an
    ``unreadable`` placeholder so production never raises; this sweep needs the
    distinction preserved, because an unreadable record may be exactly the live
    dispatch that owns the path under evaluation.
    """
    state = _presence(ledger_dir)
    if state == "absent":
        # No runs directory is not proof that no dispatch owns the path: a
        # live row may be temporarily hidden while the ledger is replaced.
        return [], [f"{ledger_dir} (absent)"]
    if state == "unknown":
        return [], [str(ledger_dir)]
    listing, children = goalflight_fs.list_dir_suffix(ledger_dir, ".json")
    if listing == "unreadable":
        # glob swallows PermissionError and yields []; iterdir raises.
        # An unlistable runs dir is not "no owner".
        return [], [str(ledger_dir)]
    if listing == "absent" or not children:
        # A readable-but-empty ledger is the same fail-closed condition as a
        # missing ledger. It does not positively prove that this path is free.
        return [], [f"{ledger_dir} (empty)"]
    records: list[dict[str, Any]] = []
    unreadable: list[str] = []
    for child in sorted(children):
        if deadline is not None and time.monotonic() >= deadline:
            unreadable.append(f"{ledger_dir} (snapshot deadline expired)")
            break
        try:
            payload = json.loads(child.read_text(encoding="utf-8"))
        except FileNotFoundError:
            # Terminal archival also removes the live filename. Resolve that
            # id through the archive before treating it as a deleted owner.
            archived = goalflight_ledger.read_record(child.stem)
            if archived is not None:
                records.append(archived)
            else:
                records.append({
                    "dispatch_id": child.stem,
                    "state": "unreadable",
                    "path": str(child),
                    "vanished_unarchived": True,
                })
            continue
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            records.append({
                "dispatch_id": child.stem,
                "state": "unreadable",
                "path": str(child),
            })
            continue
        if deadline is not None and time.monotonic() >= deadline:
            unreadable.append(f"{ledger_dir} (snapshot deadline expired)")
            break
        if not isinstance(payload, dict):
            records.append({
                "dispatch_id": child.stem,
                "state": "unreadable",
                "path": str(child),
            })
            continue
        records.append(payload)
    return records, unreadable


def _argv_lists_from_record(record: dict[str, Any]) -> list[list[str]]:
    """Return every recorded dispatch argv in every ledger envelope shape."""
    envelope = (
        record.get("request_envelope")
        if isinstance(record.get("request_envelope"), dict)
        else {}
    )
    request = record.get("request") if isinstance(record.get("request"), dict) else {}
    env_request = (
        envelope.get("request") if isinstance(envelope.get("request"), dict) else {}
    )
    argv_lists: list[list[str]] = []
    for blob in (
        record.get("dispatch_argv"),
        envelope.get("dispatch_argv"),
        request.get("dispatch_argv"),
        env_request.get("dispatch_argv"),
    ):
        if isinstance(blob, list) and blob:
            argv_lists.append([str(part) for part in blob])
        elif isinstance(blob, str) and blob.strip():
            try:
                argv_lists.append(shlex.split(blob))
            except ValueError:
                argv_lists.append(blob.split())
    return argv_lists


def _argv_option_values(argv: list[str], flag: str) -> list[str]:
    """Read every ``--flag value`` and ``--flag=value`` from recorded argv."""
    prefix = flag + "="
    values: list[str] = []
    index = 0
    while index < len(argv):
        token = argv[index]
        if token == flag:
            if index + 1 < len(argv):
                value = argv[index + 1]
                if value and not value.startswith("-"):
                    values.append(value)
                    index += 2
                    continue
            index += 1
            continue
        if token.startswith(prefix):
            values.append(token[len(prefix) :])
        index += 1
    return values


def _looks_like_path(value: str) -> bool:
    """Recognize path-shaped --worktree/--at values without treating refs as paths."""
    return value.startswith((os.sep, ".", "~")) or Path(value).is_absolute()


def _record_cwd_raw_values(record: dict[str, Any]) -> list[str]:
    """Return every recorded source that can identify a worker checkout."""
    values: list[str] = []
    seen: set[str] = set()

    def add(raw: object) -> None:
        if raw is None:
            return
        text = str(raw).strip()
        if not text or text in seen:
            return
        seen.add(text)
        values.append(text)

    add(record.get("worker_cwd"))
    add(record.get("worktree_path"))
    for argv in _argv_lists_from_record(record):
        for value in _argv_option_values(argv, "--cwd"):
            add(value)
        for flag in ("--worktree", "--at"):
            for value in _argv_option_values(argv, flag):
                if _looks_like_path(value):
                    # These options are normally Git refs. A path-shaped value
                    # is still ownership evidence when a caller recorded a
                    # derived checkout path instead of the post-admission fields.
                    add(value)
    envelope = (
        record.get("request_envelope")
        if isinstance(record.get("request_envelope"), dict)
        else {}
    )
    env_request = (
        envelope.get("request") if isinstance(envelope.get("request"), dict) else {}
    )
    request = record.get("request") if isinstance(record.get("request"), dict) else {}
    for blob in (envelope, request, env_request):
        add(blob.get("worker_cwd"))
        add(blob.get("worktree_path"))
        add(blob.get("cwd"))
    return values


def _record_checkout_raw_values(record: dict[str, Any]) -> list[str]:
    """Return sources that admission records as the worker's checkout cwd."""
    values: list[str] = []
    seen: set[str] = set()

    def add(raw: object) -> None:
        if raw is None:
            return
        text = str(raw).strip()
        if not text or text in seen:
            return
        seen.add(text)
        values.append(text)

    add(record.get("worker_cwd"))
    add(record.get("worktree_path"))
    for argv in _argv_lists_from_record(record):
        for value in _argv_option_values(argv, "--cwd"):
            add(value)
    envelope = (
        record.get("request_envelope")
        if isinstance(record.get("request_envelope"), dict)
        else {}
    )
    env_request = (
        envelope.get("request") if isinstance(envelope.get("request"), dict) else {}
    )
    request = record.get("request") if isinstance(record.get("request"), dict) else {}
    for blob in (envelope, request, env_request):
        add(blob.get("worker_cwd"))
        add(blob.get("worktree_path"))
    return values


def _record_cwd_paths(
    record: dict[str, Any], *, resolver: Callable[[str], str] | None = None,
) -> tuple[str, ...]:
    """Resolve usable recorded cwd sources using the row's project root."""
    raw_root = record.get("project_root")
    root: Path | None = None
    if isinstance(raw_root, str) and raw_root.strip():
        try:
            root = Path(raw_root.strip()).expanduser()
        except (OSError, RuntimeError, TypeError, ValueError):
            root = None
    paths: list[str] = []
    resolve = resolver or _resolve
    for raw in _record_cwd_raw_values(record):
        try:
            candidate = Path(raw).expanduser()
            if not candidate.is_absolute():
                if root is None or not root.is_absolute():
                    continue
                candidate = root / candidate
            paths.append(resolve(str(candidate)))
        except (OSError, RuntimeError, ValueError):
            continue
    return tuple(dict.fromkeys(paths))


class LedgerIndex:
    """One sweep's ledger snapshot plus reusable path and identity indexes."""

    def __init__(
        self,
        records: list[dict[str, Any]],
        unreadable: list[str],
        *,
        deadline: float | None = None,
    ) -> None:
        self.records = tuple(records)
        indexed_unreadable = list(unreadable)
        self._cwd_paths: dict[int, tuple[str, ...]] = {}
        self._resolved_paths: dict[str, str] = {}
        self._cwd_path_records: dict[str, set[int]] = {}
        self._cwd_descendant_records: dict[str, set[int]] = {}
        self._cwd_identity_records: dict[tuple[int, int], set[int]] = {}
        self._path_identities: dict[str, tuple[int, int] | None] = {}
        self._cwd_match_cache: dict[str, frozenset[int]] = {}
        for record in self.records:
            if deadline is not None and time.monotonic() >= deadline:
                indexed_unreadable.append("ledger path index deadline expired")
                break
            record_id = id(record)
            paths = _record_cwd_paths(record, resolver=self.resolve_path)
            self._cwd_paths[record_id] = paths
            for path in paths:
                self._cwd_path_records.setdefault(path, set()).add(record_id)
                identity = self.path_identity(path)
                if identity is not None:
                    self._cwd_identity_records.setdefault(identity, set()).add(record_id)
                parent = os.path.dirname(path)
                while parent and parent != path:
                    if path.startswith(parent + os.sep):
                        self._cwd_descendant_records.setdefault(parent, set()).add(record_id)
                    next_parent = os.path.dirname(parent)
                    if next_parent == parent:
                        break
                    parent = next_parent
        self.unreadable = tuple(indexed_unreadable)
        self.repository_identities: dict[str, tuple[str, int, int] | None] = {}
        self.pathless_orphans: dict[int, bool] = {}

    def resolve_path(self, path: str) -> str:
        if path not in self._resolved_paths:
            self._resolved_paths[path] = _resolve(path)
        return self._resolved_paths[path]

    def path_identity(self, path: str) -> tuple[int, int] | None:
        if path not in self._path_identities:
            try:
                stat_result = os.stat(path)
            except OSError:
                identity = None
            else:
                identity = (int(stat_result.st_dev), int(stat_result.st_ino))
            self._path_identities[path] = identity
        return self._path_identities[path]

    def cwd_paths(self, record: dict[str, Any]) -> tuple[str, ...]:
        return self._cwd_paths.get(id(record), ())

    def cwd_matching_records(self, path: str) -> frozenset[int]:
        if path not in self._cwd_match_cache:
            resolved = self.resolve_path(path)
            matching = set(self._cwd_path_records.get(resolved, ()))
            matching.update(self._cwd_descendant_records.get(resolved, ()))
            identity = self.path_identity(resolved)
            if identity is not None:
                matching.update(self._cwd_identity_records.get(identity, ()))
            self._cwd_match_cache[path] = frozenset(matching)
        return self._cwd_match_cache[path]


def ledger_index_for_dir(
    ledger_dir: Path, *, deadline: float | None = None
) -> LedgerIndex:
    """Read active and archived dispatch rows for one reclamation sweep."""
    if deadline is not None and time.monotonic() >= deadline:
        return LedgerIndex([], [f"{ledger_dir} (snapshot deadline expired)"])
    records, unreadable = read_ledger_records(ledger_dir, deadline=deadline)
    try:
        archived = goalflight_ledger._read_archived_records()
    except (OSError, UnicodeError) as exc:
        archived = []
        unreadable.append(f"dispatch ledger archive unreadable ({exc})")
    for record in archived:
        if goalflight_ledger.record_is_unreadable(record):
            unreadable.append(str(record.get("path") or "unreadable archived dispatch"))
        else:
            records.append(record)
    if deadline is not None and time.monotonic() >= deadline:
        unreadable.append(f"{ledger_dir} (snapshot deadline expired)")
    return LedgerIndex(records, unreadable, deadline=deadline)


def _record_cwd_matches(
    record: dict[str, Any], path: str, *, ledger_index: LedgerIndex | None = None
) -> bool:
    if ledger_index is not None:
        return id(record) in ledger_index.cwd_matching_records(path)
    target = _resolve(path)
    candidates = _record_cwd_paths(record)
    return any(
        _same_path(candidate, target)
        or candidate == target
        or candidate.startswith(target + os.sep)
        for candidate in candidates
    )


def _record_has_usable_path(
    record: dict[str, Any], *, ledger_index: LedgerIndex | None = None,
) -> bool:
    """True when every recorded checkout path resolves to an existing directory."""
    saw_path = False
    raw_root = record.get("project_root")
    root: Path | None = None
    if isinstance(raw_root, str) and raw_root.strip():
        try:
            root = Path(raw_root.strip()).expanduser()
        except (OSError, RuntimeError, ValueError):
            root = None
    for raw_path in _record_checkout_raw_values(record):
        saw_path = True
        candidate = raw_path.strip()
        try:
            candidate_path = Path(candidate).expanduser()
            if not candidate_path.is_absolute():
                if root is None or not root.is_absolute():
                    return False
                candidate_path = root / candidate_path
            resolve = ledger_index.resolve_path if ledger_index is not None else _resolve
            resolve(str(candidate_path))
            if not candidate_path.is_dir():
                return False
        except (OSError, RuntimeError, ValueError):
            return False
    return saw_path


def _record_project_root_matches(
    record: dict[str, Any],
    project_root: Path | None,
    *,
    identity_cache: dict[str, tuple[str, int, int] | None] | None = None,
    ledger_index: LedgerIndex | None = None,
    deadline: float | None = None,
) -> bool | None:
    """Return whether a pathless row can concern ``project_root``.

    ``False`` is reserved for a proven different Git repository.  A missing,
    relative, or otherwise unresolvable root stays ``None`` so ownership
    remains fail-closed.  Comparing Git common directories also treats two
    worktree spellings of one repository as the same project after the
    realpath comparison has ruled out a literal spelling match.
    """
    if project_root is None:
        return None
    raw = record.get("project_root")
    if not isinstance(raw, str) or not raw.strip():
        return None
    resolve = ledger_index.resolve_path if ledger_index is not None else _resolve
    try:
        recorded_path = Path(raw.strip()).expanduser()
        target_path = Path(project_root).expanduser()
        if not recorded_path.is_absolute() or not target_path.is_absolute():
            return None
        recorded_real = Path(resolve(str(recorded_path)))
        target_real = Path(resolve(str(target_path)))
    except (OSError, RuntimeError, ValueError):
        return None
    if recorded_real == target_real:
        return True

    if identity_cache is None:
        identity_cache = {}

    def cached_common_identity(path: Path) -> tuple[str, int, int] | None:
        # ``path`` is already resolved above. Case-folding is unsafe on
        # case-sensitive filesystems: two repositories can share a folded path.
        key = str(path)
        if key in identity_cache:
            return identity_cache[key]
        timeout = goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S
        if deadline is not None:
            timeout = min(timeout, max(0.0, deadline - time.monotonic()))
            if timeout <= 0:
                identity_cache[key] = None
                return None
        try:
            common = goalflight_worktree_pool._git_common_dir(
                path, timeout=timeout, deadline=deadline
            )
            common_real = os.path.realpath(str(common))
            common_stat = os.stat(common_real)
            identity = (
                common_real,
                int(common_stat.st_dev),
                int(common_stat.st_ino),
            )
        except (
            OSError,
            RuntimeError,
            TypeError,
            ValueError,
            subprocess.SubprocessError,
            goalflight_worktree_pool.WorktreeSeatError,
        ):
            identity = None
        identity_cache[key] = identity
        return identity

    recorded_common = cached_common_identity(recorded_real)
    target_common = cached_common_identity(target_real)
    if recorded_common is None or target_common is None:
        return None
    return recorded_common == target_common


def _pathless_record_names_worktree(
    record: dict[str, Any], path: str, branch: str, *, lock_dispatch_id: str = "",
) -> bool:
    """Match checkout-specific metadata before treating a pathless row as an owner."""
    recorded_branch = str(record.get("worktree_branch") or "").removeprefix("refs/heads/")
    checkout_name = Path(path).name
    dispatch_ids = (
        str(record.get(key) or "")
        for key in ("dispatch_id", "parent_dispatch_id", "codex_home_owner_dispatch_id")
    )
    return (
        bool(branch and branch == recorded_branch)
        or checkout_name in (record.get("worktree_seat"), record.get("worktree_id"))
        or any(
            dispatch_id
            and (
                branch in {dispatch_id, f"worktree/{dispatch_id}", f"seat/{dispatch_id}"}
                or dispatch_id in (checkout_name, lock_dispatch_id)
            )
            for dispatch_id in dispatch_ids
        )
    )


def _dispatch_id_summary(dispatch_ids: list[str]) -> str:
    """Compactly name the first few blocking rows and their total count."""
    ordered = sorted(dispatch_ids)
    preview = ", ".join(ordered[:3])
    remainder = len(ordered) - len(ordered[:3])
    suffix = f" (+{remainder} more)" if remainder else ""
    return f"blocking dispatch rows (count={len(ordered)}): {preview}{suffix}"


def _record_states(record: dict[str, Any]) -> list[str]:
    states: list[str] = []
    for key in ("state", "terminal_state"):
        value = record.get(key)
        if isinstance(value, str) and value:
            states.append(value)
    return states


def _record_is_nonterminal(record: dict[str, Any]) -> bool:
    states = _record_states(record)
    return not states or any(
        not goalflight_dispatch_states.is_terminal_state(state) for state in states
    )


def _resumable_terminal_hold_reason(
    record: dict[str, Any],
    path: str | None = None,
    *,
    project_root: Path | None = None,
) -> str | None:
    """Return a retention reason while a terminal row remains resumeable.

    Resume accepts every structurally terminal dispatch state after proving the
    source worker is no longer live. Only rows carrying the resume metadata the
    resume path needs (or an explicit limit-terminal state such as
    ``quota_exhausted``) claim the checkout; synthetic legacy terminal rows
    without a resumable source remain ordinary cleanup candidates. Keep an
    eligible checkout for one day, matching the dispatch scratch retention.
    """
    if (
        goalflight_ledger.prelaunch_without_worker_evidence(record)
        and not _record_is_nonterminal(record)
    ):
        return None
    seat_release = record.get("seat_release")
    if isinstance(seat_release, dict) and seat_release.get("status") == "released":
        return None
    states = _record_states(record)
    if not states or not any(
        goalflight_dispatch_states.is_terminal_state(state) for state in states
    ):
        return None
    resumable_marker = any(
        state in goalflight_dispatch_states.LIMIT_TERMINAL_STATES for state in states
    ) or any(
        record.get(key)
        for key in (
            "parent_dispatch_id",
            "resume_mode",
            "engine_session_id",
            "codex_session_id",
            "acp_session_id",
            "worktree_base",
            "worktree_head",
        )
    )
    if not resumable_marker:
        return None
    terminal_at = goalflight_ledger.parse_utc(
        record.get("ended_at") or record.get("updated_at")
    )
    if terminal_at is None:
        return "terminal time unknown"
    # Shared read-only cache paths are disposable after terminal identity
    # validation. A read-only sandbox may still use a resumable writer-pool
    # checkout, which keeps its existing matching-report release rule below.
    if path is not None and project_root is not None:
        read_only_verdict, _reason = (
            goalflight_worktree_pool.read_only_worktree_path_verdict(
                path, project_root=project_root
            )
        )
        if read_only_verdict == YES:
            return None
    if _record_ran_read_only(record) and _record_has_terminal_report(record):
        return None
    age_s = time.time() - terminal_at.timestamp()
    if age_s <= RESUMABLE_TERMINAL_HORIZON_S:
        return (
            "resumable terminal dispatch retains checkout for "
            f"{RESUMABLE_TERMINAL_HORIZON_S / 86400.0:g} days"
        )
    return None


def _record_ran_read_only(record: dict[str, Any]) -> bool:
    return goalflight_dispatch._record_declared_read_only(record)


def _record_is_claimless_waiting_capacity(record: dict[str, Any]) -> bool:
    """A live read-only waiter without any recorded checkout claim."""
    # cmd_record also stores terminal_state="unknown" for this lifecycle state.
    if record.get("state") != "waiting_capacity" or not _record_ran_read_only(record):
        return False
    if _record_checkout_raw_values(record):
        return False
    return not any(
        record.get(key) not in (None, "", {}, [])
        for key in (
            "worker_pid",
            "worker_identity",
            "expected_worker_identity",
            "worker_pgid",
            "worker_instance",
            "worker_process_identity",
            "worktree_id",
            "worktree_seat",
            "worktree_branch",
            "worktree_base",
            "worktree_head",
            "worktree_keep_ref",
            "worktree_quarantine_ref",
            "worktree_reclaimed_dispatch_id",
            "worktree_ignored_archive",
            "lock_holder",
            "parent_dispatch_id",
            "resume_mode",
        )
    )


def _record_has_terminal_report(record: dict[str, Any]) -> bool:
    """Whether the current terminal row carries its own final success marker."""
    states = _record_states(record)
    if not states or any(
        not goalflight_dispatch_states.is_terminal_state(state)
        for state in states
    ):
        return False
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    if not dispatch_id:
        return False
    marker = record.get("terminal_marker")
    if not isinstance(marker, dict):
        return False
    kind = str(marker.get("kind") or "").upper()
    marker_text = str(marker.get("text") or "").strip()
    marker_dispatch_id = str(marker.get("dispatch_id") or "").strip()
    if not marker_dispatch_id and marker_text:
        marker_dispatch_id = marker_text.split(maxsplit=1)[0]
    marker_attempt = str(marker.get("attempt_id") or "").strip()
    record_attempt = str(record.get("attempt_id") or "").strip()
    return bool(
        kind in {"RESULT", "COMPLETE"}
        and marker_dispatch_id == dispatch_id
        and record_attempt
        and marker_attempt == record_attempt
    )


def _is_liveness_verdict(record: dict[str, Any]) -> bool:
    for state in _record_states(record):
        if state in LIVENESS_VERDICTS or state.startswith("blocked"):
            return True
    return False


def _identity_live(record: dict[str, Any]) -> bool | None:
    """pid + start_token liveness. Never pgrep, never pid alone.

    True: the recorded generation is still that process.
    False: the generation is proven gone/replaced.
    None: identity is missing or the check could not complete — fail closed.
    """
    identity = record.get("worker_identity")
    pid = None
    start_token = ""
    if isinstance(identity, dict):
        raw_pid = identity.get("pid")
        if isinstance(raw_pid, int) and not isinstance(raw_pid, bool) and raw_pid > 0:
            pid = raw_pid
        token = identity.get("start_token")
        if isinstance(token, str) and token:
            start_token = token
    if pid is None:
        raw_pid = record.get("worker_pid")
        if isinstance(raw_pid, int) and not isinstance(raw_pid, bool) and raw_pid > 0:
            pid = raw_pid
        else:
            return goalflight_worktree_pool._holder_effective_liveness(record, None)
    if not start_token:
        return goalflight_worktree_pool._holder_effective_liveness(record, None)
    live = goalflight_compat.process_identity_matches(pid, start_token)
    return goalflight_worktree_pool._holder_effective_liveness(record, live)


def _pathless_orphan_safe(record: dict[str, Any], ledger_index: LedgerIndex) -> bool:
    """An unmatched row can be ignored only with dead or stale identity evidence."""
    record_id = id(record)
    if record_id not in ledger_index.pathless_orphans:
        has_worker_identity = any(record.get(key) not in (None, "", {}, []) for key in (
            "worker_pid", "worker_identity", "expected_worker_identity",
            "worker_pgid", "worker_instance", "worker_process_identity",
        ))
        if has_worker_identity:
            # A process probe cannot prove a remote generation dead.
            local = not record.get("hostname") or goalflight_ledger._record_hostname_is_local(record)
            safe = local and _identity_live(record) is False
        else:
            timestamps = [
                goalflight_ledger.parse_utc(record[key])
                for key in ("started_at", "updated_at")
                if record.get(key) not in (None, "")
            ]
            cutoff = time.time() - RESUMABLE_TERMINAL_HORIZON_S
            safe = bool(timestamps) and all(
                stamp is not None and stamp.timestamp() < cutoff for stamp in timestamps
            )
        ledger_index.pathless_orphans[record_id] = safe
    return ledger_index.pathless_orphans[record_id]


def _record_path_retention_reason(
    record: dict[str, Any],
    path: str,
    *,
    ledger_index: LedgerIndex | None = None,
    project_root: Path | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
) -> str | None:
    if not _record_cwd_matches(record, path, ledger_index=ledger_index):
        return None
    live = _identity_live(record)
    shared_read_only = (
        goalflight_worktree_pool.read_only_worktree_path_verdict(
            path, project_root=project_root
        )[0]
        == YES
        if project_root is not None
        else False
    )
    if (
        (_record_ran_read_only(record) or shared_read_only)
        and live is None
        and not _record_has_terminal_report(record)
    ):
        return "identity_unknown"
    reason = goalflight_worktree_pool._holder_validation_reason(
        Path(path),
        record,
        live,
        process_cwd_census=process_cwd_census,
        allow_proven_dead_nonterminal=True,
    )
    if reason is not None:
        return reason
    return _resumable_terminal_hold_reason(
        record, path, project_root=project_root
    )


def _record_owns_path(
    record: dict[str, Any],
    path: str,
    *,
    ledger_index: LedgerIndex | None = None,
    project_root: Path | None = None,
) -> bool:
    """True when the shared seat rule says a dispatch retains this path."""
    return (
        _record_path_retention_reason(
            record, path, ledger_index=ledger_index, project_root=project_root
        )
        is not None
    )


def _seat_named_dispatch_ids(path: str, project_root: Path | None) -> set[str] | None:
    """Return branch and registered-lock dispatch names, or unknown on failed probes."""
    named: set[str] = set()
    branch = _git(Path(path), "symbolic-ref", "--short", "HEAD")
    if branch.returncode:
        return None
    branch_name = branch.stdout.strip()
    for prefix in ("worktree/", "seat/"):
        if branch_name.startswith(prefix) and branch_name[len(prefix):]:
            named.add(branch_name[len(prefix):])
            break
    if project_root is not None:
        verdict, _reason, lock_path, _lock_stat = (
            goalflight_worktree_pool._registered_pool_seat_lock_info(
                path, project_root=project_root
            )
        )
        if verdict == YES and lock_path is not None:
            try:
                metadata = json.loads(lock_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                return None
            dispatch_id = metadata.get("dispatch_id") if isinstance(metadata, dict) else None
            if not isinstance(dispatch_id, str) or not dispatch_id:
                return None
            named.add(dispatch_id)
    return named


def _seat_named_owners_proven_dead(
    repo: Path | None, named_ids: set[str], path: str, *, process_cwd_census=None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    deadline: float | None = None,
) -> bool:
    """Require every branch/lock owner to have terminal, dead worker evidence."""
    if repo is None or not named_ids:
        return False
    for dispatch_id in named_ids:
        record = goalflight_ledger.read_record(dispatch_id)
        if record is not None and goalflight_ledger.record_is_unreadable(record):
            return False
        try:
            journal_state, journal_label, worker_live = (
                goalflight_worktree_pool._bounded_journal_attempt_evidence(
                    repo, dispatch_id, deadline=deadline
                )
            )
        except Exception:
            return False
        if journal_state == "unreadable":
            return False
        has_ledger_identity = record is not None and (
            record.get("worker_identity") is not None or record.get("worker_pid") is not None
        )
        ledger_live = _identity_live(record) if has_ledger_identity else None
        if has_ledger_identity and ledger_live is not False:
            return False
        census_clear = False
        if journal_state == "missing":
            # A vanished, unarchived ledger row is only skippable when another
            # durable source still identifies a worker generation. The seat
            # census alone cannot turn a disappeared owner record into proof.
            if not has_ledger_identity:
                return False
            census_clear, _reason = _adoption_seat_census_clear(
                path, process_cwd_census=process_cwd_census,
                open_file_census=open_file_census,
                check_open_files=check_open_files, deadline=deadline
            )
            if not census_clear:
                return False
            owner_live = ledger_live if has_ledger_identity else False
        else:
            if journal_state not in {
                goalflight_journal.ATTEMPT_TERMINAL,
                goalflight_journal.ATTEMPT_ABANDONED,
            } or worker_live is not False:
                return False
            owner_live = worker_live
        lock_label = (record or {}).get("controller_label")
        if journal_state != "missing" and lock_label not in (None, journal_label):
            return False
        if not goalflight_worktree_pool.proven_dead_owner(
            dispatch_id=dispatch_id,
            lock_dispatch_id=dispatch_id,
            journal_dispatch_id=dispatch_id,
            lock_identity_live=owner_live,
            journal_state=journal_state,
            worker_identity_live=owner_live,
            lock_label=lock_label,
            journal_label=journal_label if journal_state != "missing" else (lock_label or ""),
            journal_absent_with_clear_census=census_clear,
        ):
            return False
    return True


def check_unowned(
    path: str,
    ledger_dir: Path,
    *,
    project_root: Path | None = None,
    ledger_index: LedgerIndex | None = None,
    identity_deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    registered_seat_lock_held: bool = False,
    read_only_allocation_lock_held: bool = False,
    exclude_dispatch_id: str | None = None,
    gc_worktree_branch: str | None = None,
    resume_conflicts_only: bool = False,
) -> dict[str, str]:
    """Condition 3: no non-terminal dispatch has this path as its cwd.

    This is the condition that saves live work — see the module docstring. On
    2026-08-27 a merged-only sweep scored four ACTIVE workers' trees as
    deletable because each uncommitted branch still EQUALED main; only the
    ledger claim distinguished "merged" from "not started". The ledger is
    consulted rather than ps/pgrep because a process probe cannot see a worker
    that has been dispatched but has not spawned yet (and pgrep matches the
    searcher itself). Do not drop this check as slow, and do not let an
    unreadable ledger collapse into a green light: an unreadable record may be
    exactly the live dispatch that owns this path, so UNKNOWN retains.

    Resume revalidation can set ``resume_conflicts_only`` to require a matching
    seat, branch, lineage, or owner identity before a pathless row blocks it.
    """
    if ledger_index is None:
        ledger_index = ledger_index_for_dir(ledger_dir)
    if _deadline_expired(identity_deadline):
        return _condition(
            UNKNOWN,
            "dispatch ownership identity deadline expired; retaining checkout",
        )
    records = ledger_index.records
    unreadable = ledger_index.unreadable
    if unreadable:
        return _condition(
            UNKNOWN,
            "dispatch ledger unreadable or empty ("
            + ", ".join(unreadable)
            + "); cannot prove no live dispatch owns this path",
        )
    has_unreadable_rows = any(
        not _record_states(record) or "unreadable" in _record_states(record)
        for record in records
    )
    if resume_conflicts_only and has_unreadable_rows:
        return _condition(
            UNKNOWN,
            "dispatch ledger contains an unreadable row; cannot scope resume ownership",
        )
    resume_target_branch = gc_worktree_branch
    resume_target_ids: set[str] = set()
    records_by_dispatch_id: dict[str, dict[str, Any]] = {}
    if resume_conflicts_only:
        for record in records:
            record_dispatch_id = record.get("dispatch_id")
            if isinstance(record_dispatch_id, str) and record_dispatch_id:
                records_by_dispatch_id.setdefault(record_dispatch_id, record)
        if resume_target_branch is None:
            try:
                branch = _git(
                    Path(path), "symbolic-ref", "--short", "HEAD",
                    timeout=_remaining_timeout(identity_deadline),
                    deadline=identity_deadline,
                )
            except (OSError, RuntimeError, subprocess.SubprocessError):
                branch = None
            if branch is not None and branch.returncode == 0:
                resume_target_branch = branch.stdout.strip()
        try:
            seat_named_ids = _seat_named_dispatch_ids(path, project_root)
        except (OSError, RuntimeError, subprocess.SubprocessError):
            seat_named_ids = None
        if seat_named_ids is None:
            return _condition(
                UNKNOWN,
                "resume seat branch or lock owner could not be inspected; "
                "cannot scope dispatch ownership",
            )
        if seat_named_ids:
            resume_target_ids = seat_named_ids
        if exclude_dispatch_id:
            resume_target_ids.add(exclude_dispatch_id)
            resume_record = records_by_dispatch_id.get(exclude_dispatch_id)
            lineage_ids = (
                resume_record.get("resume_lineage_exempt_ids")
                if isinstance(resume_record, dict)
                else None
            )
            parent_id = (
                resume_record.get("parent_dispatch_id")
                if isinstance(resume_record, dict)
                else None
            )
            visited_lineage_ids: set[str] = set()
            while isinstance(parent_id, str) and parent_id.strip():
                parent_id = parent_id.strip()
                if parent_id in visited_lineage_ids:
                    break
                if len(visited_lineage_ids) >= _MAX_RESUME_LINEAGE_DEPTH:
                    return _condition(
                        UNKNOWN,
                        "resume dispatch lineage exceeds the maximum depth; "
                        "cannot prove no live dispatch owns this path",
                    )
                visited_lineage_ids.add(parent_id)
                resume_target_ids.add(parent_id)
                parent_record = records_by_dispatch_id.get(parent_id)
                parent_id = (
                    parent_record.get("parent_dispatch_id")
                    if isinstance(parent_record, dict)
                    else None
                )
            if isinstance(lineage_ids, list):
                resume_target_ids.update(
                    item.strip()
                    for item in lineage_ids
                    if isinstance(item, str) and item.strip()
                )
            home_owner = (
                resume_record.get("codex_home_owner_dispatch_id")
                if isinstance(resume_record, dict)
                else None
            )
            if isinstance(home_owner, str) and home_owner.strip():
                resume_target_ids.add(home_owner.strip())

    def row_names_resume_target(record: dict[str, Any]) -> bool:
        return (
            _record_cwd_matches(record, path, ledger_index=ledger_index)
            or _pathless_record_names_worktree(
                record, path, resume_target_branch or ""
            )
            or any(
                _pathless_record_names_worktree(
                    record,
                    path,
                    resume_target_branch or "",
                    lock_dispatch_id=target_id,
                )
                for target_id in resume_target_ids
            )
        )

    named_ids = _seat_named_dispatch_ids(path, project_root) if has_unreadable_rows else set()
    if named_ids is None:
        return _condition(
            UNKNOWN,
            "seat branch or lock owner could not be inspected while checking unreadable ledger rows",
        )
    named_ids = named_ids or set()
    vanished_unarchived = [
        record for record in records
        if record.get("vanished_unarchived") is True
        and (
            row_names_resume_target(record)
            if resume_conflicts_only
            else str(record.get("dispatch_id") or "") in named_ids
        )
    ]
    vanished_owners_proven_dead = bool(vanished_unarchived) and _seat_named_owners_proven_dead(
        project_root, {str(record.get("dispatch_id")) for record in vanished_unarchived},
        path, process_cwd_census=process_cwd_census,
        open_file_census=open_file_census,
        check_open_files=check_open_files, deadline=identity_deadline,
    )
    if vanished_unarchived and not vanished_owners_proven_dead:
        return _condition(
            UNKNOWN,
            "ledger row vanished without an archived copy; retaining because seat owners are not proven dead",
        )
    state_unknown: list[str] = []
    for record in records:
        if exclude_dispatch_id and record.get("dispatch_id") == exclude_dispatch_id:
            continue
        if _deadline_expired(identity_deadline):
            return _condition(
                UNKNOWN,
                "dispatch ownership identity deadline expired; retaining checkout",
            )
        states = _record_states(record)
        if record in vanished_unarchived and vanished_owners_proven_dead:
            continue
        if states and not any(state == "unreadable" for state in states):
            continue
        if resume_conflicts_only:
            if not row_names_resume_target(record):
                continue
        elif str(record.get("dispatch_id") or "") not in named_ids:
            continue
        project_match = _record_project_root_matches(
            record,
            project_root,
            identity_cache=ledger_index.repository_identities,
            ledger_index=ledger_index,
            deadline=identity_deadline,
        )
        if project_match is False and not _record_cwd_matches(
            record, path, ledger_index=ledger_index
        ):
            continue
        state_unknown.append(str(record.get("dispatch_id") or "<unknown>"))
    if state_unknown:
        return _condition(
            UNKNOWN,
            "dispatch ledger state unreadable or unknown; "
            + _dispatch_id_summary(state_unknown)
            + "; cannot prove no live dispatch owns this path",
        )
    incomplete: list[str] = []
    released_prelaunch_claimants: list[str] = []
    for record in records:
        if exclude_dispatch_id and record.get("dispatch_id") == exclude_dispatch_id:
            continue
        if _deadline_expired(identity_deadline):
            return _condition(
                UNKNOWN,
                "dispatch ownership identity deadline expired; retaining checkout",
            )
        if (
            (not _record_states(record) or "unreadable" in _record_states(record))
            and str(record.get("dispatch_id") or "") not in named_ids
        ):
            if record in vanished_unarchived and vanished_owners_proven_dead:
                continue
            continue
        if (
            not _record_is_nonterminal(record)
            or _record_has_usable_path(record, ledger_index=ledger_index)
            or _record_cwd_matches(record, path, ledger_index=ledger_index)
        ):
            continue
        if gc_worktree_branch is None and registered_seat_lock_held:
            # A pathless dispatch can only claim a registered seat through
            # the allocator, which must hold this seat's lock. If GC holds it,
            # that dispatch cannot own this seat; unregistered paths and
            # registered paths whose lock GC cannot take still fail closed.
            continue
        if resume_conflicts_only and not row_names_resume_target(record):
            continue
        project_match = _record_project_root_matches(
            record,
            project_root,
            identity_cache=ledger_index.repository_identities,
            ledger_index=ledger_index,
            deadline=identity_deadline,
        )
        if project_match is False and not _record_cwd_matches(
            record, path, ledger_index=ledger_index
        ):
            continue
        if (
            gc_worktree_branch is None
            and read_only_allocation_lock_held
            and project_match is True
            and _record_is_claimless_waiting_capacity(record)
        ):
            # A read-only allocation records its checkout before releasing
            # this lock, so a matching claimless waiter cannot own this path.
            continue
        if (
            gc_worktree_branch is not None
            and not _pathless_record_names_worktree(record, path, gc_worktree_branch)
            and _pathless_orphan_safe(record, ledger_index)
        ):
            continue
        dispatch_id = str(record.get("dispatch_id") or "<unknown>")
        claimant_liveness = None
        prelaunch_candidate = record.get("state") in {
            "waiting_capacity",
            "starting",
        }
        if prelaunch_candidate:
            claimant_liveness = (
                goalflight_dispatch.goalflight_capacity._prelaunch_claimant_liveness(
                    record, record
                )
            )
            if (
                claimant_liveness == "dead"
                and not _record_checkout_raw_values(record)
                and goalflight_dispatch._record_proves_never_launched(
                    record, [], allow_prepared_attempt=True
                )
            ):
                released_prelaunch_claimants.append(dispatch_id)
                continue
        if claimant_liveness == "live":
            detail = "claimant identity is live"
        elif claimant_liveness == "dead":
            detail = "claimant is dead but no-worker proof is incomplete"
        elif prelaunch_candidate:
            detail = "claimant identity is unverifiable"
        else:
            detail = "non-terminal dispatch ownership is unresolved"
        incomplete.append(f"{dispatch_id} ({detail})")
    if incomplete:
        return _condition(
            UNKNOWN,
            "non-terminal dispatch ledger row has no usable worker_cwd or "
            "worktree_path; "
            + _dispatch_id_summary(incomplete)
            + "; cannot prove no live dispatch owns this path",
        )
    if process_cwd_census is None:
        census_read = False
        cwd_snapshot: list[tuple[int, str]] | None = None

        def process_cwd_census() -> list[tuple[int, str]] | None:
            nonlocal census_read, cwd_snapshot
            if not census_read:
                census_read = True
                timeout_s = _remaining_timeout(identity_deadline)
                if timeout_s is None:
                    timeout_s = 30.0
                census_kwargs = (
                    {"deadline": identity_deadline}
                    if identity_deadline is not None else {}
                )
                cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
                    timeout_s=timeout_s, **census_kwargs,
                )
            return cwd_snapshot

    owned: list[tuple[dict[str, Any], str]] = []
    for record in records:
        if exclude_dispatch_id and record.get("dispatch_id") == exclude_dispatch_id:
            continue
        reason = _record_path_retention_reason(
            record,
            path,
            ledger_index=ledger_index,
            project_root=project_root,
            process_cwd_census=process_cwd_census,
        )
        if reason is not None:
            owned.append((record, reason))
    if owned:
        running: list[str] = []
        identity_live: list[str] = []
        identity_unknown: list[str] = []
        cwd_unproven: list[str] = []
        resumable: list[str] = []
        for record, retain_reason in owned:
            dispatch_id = str(record.get("dispatch_id") or "<unknown>")
            state = str(record.get("state") or "<none>")
            terminal = not _record_is_nonterminal(record)
            label = f"{dispatch_id} (state={state})"
            if retain_reason == "state_not_terminal" or not terminal:
                running.append(label)
            elif retain_reason == "identity_live":
                identity_live.append(label)
            elif retain_reason == "identity_unknown":
                identity_unknown.append(f"{label}: identity_unknown")
            elif retain_reason in {"worker_cwd_live", "worker_cwd_unknown"}:
                cwd_unproven.append(f"{label}: {retain_reason}")
            else:
                resumable.append(f"{label}: {retain_reason}")
        parts: list[str] = []
        if running:
            parts.append(
                "non-terminal dispatch "
                + ", ".join(sorted(running))
                + " records this path as worker_cwd"
            )
        if identity_live:
            parts.append(
                "identity-live dispatch "
                + ", ".join(sorted(identity_live))
                + " still owns this path"
            )
        if identity_unknown:
            parts.append(
                "identity-unknown dispatch "
                + ", ".join(sorted(identity_unknown))
                + " retains this path"
            )
        if cwd_unproven:
            parts.append(
                "cwd census does not prove this path clear: "
                + ", ".join(sorted(cwd_unproven))
            )
        if resumable:
            parts.append("; ".join(sorted(resumable)))
        return _condition(NO, "; ".join(parts))
    reason = "no non-terminal dispatch records this path"
    if released_prelaunch_claimants:
        ordered = sorted(released_prelaunch_claimants)
        preview = ", ".join(ordered[:3])
        remainder = len(ordered) - len(ordered[:3])
        suffix = f" (+{remainder} more)" if remainder else ""
        reason += "; skipped proven-dead prelaunch rows: " + preview + suffix
    return _condition(YES, reason)


def check_pool_unlocked(
    repo: Path,
    path: str,
    *,
    registered_branch: str | None = None,
    ledger_dir: Path | None = None,
    ledger_index: LedgerIndex | None = None,
    held_lock=None,
    deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
) -> dict[str, str]:
    """Include the kernel worktree lease in the ownership conjunction."""
    verdict, reason, lock_path, lock_stat = (
        goalflight_worktree_pool._registered_pool_seat_lock_info(
            path, project_root=repo, deadline=deadline
        )
    )
    if verdict == NO:
        if held_lock is not None:
            return _condition(
                UNKNOWN,
                "registered pool worktree lock disappeared while action lock was held",
            )
        return _condition(YES, "path is not a registered pool worktree")
    if verdict == UNKNOWN:
        return _condition(UNKNOWN, reason)
    if held_lock is not None:
        try:
            held_matches = goalflight_worktree_pool._lock_fd_matches_identity(
                held_lock.fileno(), lock_stat
            )
        except (OSError, ValueError):
            held_matches = False
        if not held_matches:
            return _condition(
                UNKNOWN,
                "registered pool worktree lock changed while action lock was held",
            )
        handle = held_lock
        close_handle = False
    else:
        handle, error = _open_validated_pool_lock(
            lock_path, lock_stat, shared=True
        )
        if error is not None:
            if error is _PoolActionLockReason.LIVE_LEASE:
                return _condition(NO, error)
            return _condition(UNKNOWN, error)
        assert handle is not None
        close_handle = True
    try:
        lock_metadata = goalflight_worktree_pool._lock_metadata(handle)
        lock_stat_now = os.fstat(handle.fileno())
        if close_handle:
            handle.close()
            close_handle = False
        dispatch_id = lock_metadata.get("dispatch_id")
        lock_live = goalflight_worktree_pool._lock_identity_liveness(lock_metadata)
        lock_empty = lock_stat_now.st_size == 0
        # A present token is evaluated only by the direct pid/token probe;
        # boot time must never overrule a matching live process identity.
        has_process_token = bool(lock_metadata.get("start_token"))
        lock_predates_boot = (
            lock_empty
            and not has_process_token
            and goalflight_compat.timestamp_predates_current_boot(lock_stat_now.st_mtime)
            is True
        )
        acquired_raw = lock_metadata.get("acquired_at")
        acquired_at = goalflight_ledger.parse_utc(acquired_raw)
        acquired_predates_boot = (
            acquired_raw in (None, "")
            or (
                lock_empty
                and not has_process_token
                and acquired_at is not None
                and goalflight_compat.timestamp_predates_current_boot(
                    acquired_at.timestamp()
                ) is True
            )
        )
        attempt_preboot_proof = not has_process_token and lock_empty
        if attempt_preboot_proof:
            if (
                not lock_predates_boot
                or not acquired_predates_boot
                or ledger_dir is None
                or ledger_index is None
                or ledger_index.unreadable
            ):
                return _condition(
                    UNKNOWN,
                    "registered pool lock has no provable pre-boot owner",
                )
            # Every reservation holds this flock, so a free flock excludes a
            # current allocator. After git creates a checkout
            # but before _write_occupant commits its metadata, a killed
            # allocator can leave the old empty file mtime behind; its live
            # ledger row is therefore required to reject that post-boot claim.
            # Once occupancy is written, _write_occupant fsyncs fresh bytes.
            # This fresh ledger read also catches rows published after the
            # sweep snapshot; unreadable ledger or timestamp evidence stays
            # UNKNOWN. The targeted census rules out cwd and open-file users.
            # A wall clock step backward by more than 60 seconds could make a
            # post-boot write look old; the free flock, fresh ledger check,
            # and clear cwd/open-file census jointly block a live reservation.
            active_records, unreadable = read_ledger_records(ledger_dir, deadline=deadline)
            if unreadable or any(goalflight_ledger.record_is_unreadable(row) for row in active_records):
                return _condition(UNKNOWN, "live dispatch ledger is unreadable")
            for row in active_records:
                if not _record_cwd_matches(row, path):
                    continue
                stamps = [
                    goalflight_ledger.parse_utc(row.get(field))
                    for field in ("started_at", "updated_at", "ended_at")
                ]
                raw_stamps = [
                    row.get(field) for field in ("started_at", "updated_at", "ended_at")
                ]
                if any(raw not in (None, "") and stamp is None for raw, stamp in zip(raw_stamps, stamps)):
                    return _condition(UNKNOWN, "matching live ledger row has an unparseable timestamp")
                present_stamps = [stamp for stamp in stamps if stamp is not None]
                if not present_stamps:
                    return _condition(UNKNOWN, "matching live ledger row has no usable timestamp")
                verdicts = [
                    goalflight_compat.timestamp_predates_current_boot(stamp.timestamp())
                    for stamp in present_stamps
                ]
                if any(verdict is None for verdict in verdicts):
                    return _condition(UNKNOWN, "matching live ledger timestamp cannot be compared with boot")
                if any(verdict is False for verdict in verdicts):
                    return _condition(NO, "post-boot live ledger row names this worktree")
            clear, census_reason = _adoption_seat_census_clear(
                path,
                process_cwd_census=process_cwd_census,
                open_file_census=open_file_census,
                check_open_files=check_open_files,
                deadline=deadline,
            )
            if not clear:
                verdict = UNKNOWN if "unknown" in census_reason else NO
                return _condition(verdict, census_reason)
            census_detail = (
                "live ledger and cwd/open-file censuses are clear"
                if check_open_files
                else "live ledger and cwd census are clear; open-file census deferred to quarantine"
            )
            return _condition(
                YES,
                "pool lock and ownership metadata predate boot; " + census_detail,
            )
        # A terminal ledger/journal record or a proven-dead pid generation can
        # establish that a free lock's owner no longer needs this checkout.
        # The holder validator still performs the cwd census and fails closed
        # when neither evidence source is available.
        lock_live = goalflight_worktree_pool._lock_identity_liveness(lock_metadata)
        if lock_live is True:
            return _condition(
                NO,
                "registered pool worktree lock owner retained (identity_live)",
            )
        holder_record = None
        if has_process_token and isinstance(dispatch_id, str) and dispatch_id.strip():
            holder_record = goalflight_ledger.read_record(dispatch_id)
            if goalflight_ledger.record_is_unreadable(holder_record):
                return _condition(
                    UNKNOWN,
                    "registered pool worktree dispatch record is unreadable",
                )
        if has_process_token and lock_live is None and holder_record is None:
            return _condition(
                UNKNOWN,
                "registered pool worktree lock identity could not be verified",
            )
        if (
            has_process_token
            and lock_live is False
            and isinstance(dispatch_id, str)
            and dispatch_id.strip()
            and ledger_dir is not None
            and ledger_index is not None
            and not ledger_index.unreadable
            and holder_record is None
        ):
            # A dead pid/token generation proves this lock's holder is gone
            # without relying on wall-clock time. The free flock excludes a
            # current allocator; a fresh readable ledger scan must find no
            # nonterminal row naming this seat, its path, or dispatch id; and
            # the cwd/open-file census rules out an unrecorded occupant.
            active_records, unreadable = read_ledger_records(ledger_dir, deadline=deadline)
            if unreadable or any(
                goalflight_ledger.record_is_unreadable(row)
                for row in active_records
            ):
                return _condition(UNKNOWN, "live dispatch ledger is unreadable")
            for row in active_records:
                if (
                    row.get("dispatch_id") == dispatch_id
                    or _record_cwd_matches(row, path)
                ) and _record_is_nonterminal(row):
                    return _condition(
                        NO,
                        "non-terminal live ledger row names this pool seat",
                    )
            clear, census_reason = _adoption_seat_census_clear(
                path,
                process_cwd_census=process_cwd_census,
                open_file_census=open_file_census,
                check_open_files=check_open_files,
                deadline=deadline,
            )
            if not clear:
                verdict = UNKNOWN if "unknown" in census_reason else NO
                return _condition(verdict, census_reason)
            census_detail = (
                "no non-terminal ledger row or cwd/open-file occupant remains"
                if check_open_files
                else "no non-terminal ledger row; cwd census is clear and open-file census is deferred to quarantine"
            )
            return _condition(
                YES,
                "pool lock identity is proven dead; " + census_detail,
            )
        if has_process_token and lock_live is False and holder_record is None:
            return _condition(
                UNKNOWN,
                "registered pool worktree missing-record proof is incomplete",
            )
        if process_cwd_census is None:
            def process_cwd_census() -> list[tuple[int, str]] | None:
                timeout_s = _remaining_timeout(deadline)
                if timeout_s is not None and timeout_s <= 0:
                    return None
                census_kwargs = {"deadline": deadline} if deadline is not None else {}
                return goalflight_worktree_pool._process_cwd_snapshot(
                    timeout_s=timeout_s if timeout_s is not None else 30.0,
                    **census_kwargs,
                )

        try:
            goalflight_worktree_pool._validate_holder(
                Path(path),
                (
                    dispatch_id.strip()
                    if isinstance(dispatch_id, str) and dispatch_id.strip()
                    else "unknown-dispatch"
                ),
                registered_branch=registered_branch,
                project_root=repo,
                lock_metadata=lock_metadata,
                process_cwd_census=process_cwd_census,
                allow_proven_dead_nonterminal=True,
                deadline=deadline,
            )
        except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
            return _condition(
                NO,
                "registered pool worktree lock owner retained "
                f"({exc.reason or exc})",
            )
        except goalflight_worktree_pool.WorktreeSeatError as exc:
            return _condition(
                UNKNOWN,
                f"registered pool worktree lock owner could not be validated ({exc})",
            )
        return _condition(YES, "registered pool worktree lock owner is reclaimable")
    finally:
        if close_handle:
            handle.close()


def _retirement_unknown_owners(
    repo: Path, path: str, label: str, ledger_index: LedgerIndex, *, held_lock=None,
    ledger_path: str | None = None, seat_identity_path: str | None = None,
    deadline: float | None = None,
) -> str | None:
    """Return the sole dispatch id only when every owner is unknown and from label."""
    if ledger_index.unreadable:
        return None
    unreadable_rows = [
        record for record in ledger_index.records
        if not _record_states(record) or "unreadable" in _record_states(record)
    ]
    named_ids = _seat_named_dispatch_ids(path, repo) if unreadable_rows else set()
    if named_ids is None:
        return None
    owners = [
        record for record in ledger_index.records
        if _record_cwd_matches(record, ledger_path or path, ledger_index=ledger_index)
    ]
    for record in ledger_index.records:
        states = _record_states(record)
        if not states or any(state == "unreadable" for state in states):
            if str(record.get("dispatch_id") or "") in named_ids:
                return None
            continue
    if owners and any(
        str(record.get("controller_label") or "") != label
        or _record_is_nonterminal(record)
        or _identity_live(record) is not None
        or _record_path_retention_reason(
            record, ledger_path or path, ledger_index=ledger_index, project_root=repo
        ) not in {None, "identity_unknown"}
        for record in owners
    ):
        return None
    verdict, _reason, lock_path, lock_stat = (
        goalflight_worktree_pool._registered_pool_seat_lock_info(
            seat_identity_path or path, project_root=repo
        )
    )
    if verdict != YES or lock_path is None or lock_stat is None:
        return None
    if held_lock is None:
        handle, error = _open_validated_pool_lock(
            lock_path, lock_stat, shared=True
        )
        if error or handle is None:
            return None
    else:
        handle = held_lock
    owns_handle = held_lock is None
    try:
        metadata = goalflight_worktree_pool._lock_metadata(handle)
        if owns_handle:
            handle.close()
            owns_handle = False
        dispatch_id = str(metadata.get("dispatch_id") or "")
        matches = [str(row.get("dispatch_id") or "") for row in owners]
        lock_live = goalflight_worktree_pool._lock_identity_liveness(metadata)
        if (
            (metadata.get("controller_label") not in (None, label))
            or (owners and metadata.get("controller_label") != label)
            or not dispatch_id
            or (matches and not all(owner == dispatch_id for owner in matches))
        ):
            return None
        branch = _adoption_idle_git(
            path, "rev-parse", "--abbrev-ref", "HEAD", deadline=deadline
        )
        if branch.returncode:
            return None
        branch_name = branch.stdout.strip()
        branch_owner = next(
            (
                branch_name[len(prefix) + 1 :]
                for prefix in ("worktree", "seat")
                if branch_name.startswith(prefix + "/")
            ),
            None,
        )
        if branch_owner is not None and branch_owner != dispatch_id:
            return None
        for record in ledger_index.records:
            if (
                _record_is_nonterminal(record)
                and not _record_has_usable_path(record, ledger_index=ledger_index)
                and _record_project_root_matches(
                    record, repo, identity_cache=ledger_index.repository_identities,
                    ledger_index=ledger_index, deadline=deadline,
                ) is not False
                and (
                    _pathless_record_names_worktree(
                        record, seat_identity_path or path, branch_name,
                        lock_dispatch_id=dispatch_id,
                    )
                    or not _pathless_orphan_safe(record, ledger_index)
                )
            ):
                return None
        # Ledger rows expire. Every retirement path uses the same complete
        # lock, project journal, worker identity, terminal state, and label proof.
        journal_state, journal_owner, worker_live = (
            goalflight_worktree_pool._bounded_journal_attempt_evidence(
                repo, dispatch_id, deadline=deadline
            )
        )
        proven_dead = goalflight_worktree_pool.proven_dead_owner(
            dispatch_id=dispatch_id,
            lock_dispatch_id=metadata.get("dispatch_id"),
            journal_dispatch_id=(
                dispatch_id
                if journal_state not in {"unreadable", "missing"}
                else None
            ),
            lock_identity_live=lock_live,
            journal_state=journal_state,
            worker_identity_live=worker_live,
            lock_label=metadata.get("controller_label"),
            journal_label=journal_owner,
        )
        if not proven_dead:
            return None
        if owners:
            return dispatch_id
        if journal_owner != label:
            return None
        return dispatch_id
    finally:
        if owns_handle:
            handle.close()


@contextlib.contextmanager
def _journal_read_snapshot(
    root: Path, *, deadline: float | None = None
):
    """Yield one epoch-checked read transaction without journal side effects."""
    journal_path = goalflight_journal.resolve_journal_path(root)
    wal_path = Path(f"{journal_path}-wal")
    shm_path = Path(f"{journal_path}-shm")
    rollback_path = Path(f"{journal_path}-journal")

    def fingerprint(path: Path) -> tuple[int, int, int, int] | None:
        try:
            value = path.stat()
        except FileNotFoundError:
            return None
        return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns)

    before = fingerprint(journal_path)
    if before is None:
        raise OSError("project journal is absent")
    wal_before, shm_before = fingerprint(wal_path), fingerprint(shm_path)
    rollback_exists = rollback_path.exists()
    with journal_path.open("rb") as stream:
        header = stream.read(20)
    wal_mode = len(header) >= 20 and header[18:20] == b"\x02\x02"
    if not wal_mode or rollback_exists:
        raise OSError("project journal is not in a stable WAL state")
    if wal_mode and (wal_before is None) != (shm_before is None):
        raise OSError("project journal WAL state is incomplete")
    immutable = wal_before is None and shm_before is None
    uri = journal_path.resolve().as_uri() + (
        "?mode=ro&immutable=1" if immutable else "?mode=ro"
    )
    query_deadline = deadline if deadline is not None else time.monotonic() + 1.0
    reader = goalflight_journal.Journal._open_reader_for_resolved_root(root)
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        connection.execute("PRAGMA busy_timeout = 0")
        connection.set_progress_handler(
            lambda: int(time.monotonic() >= query_deadline), 100
        )
        connection.execute("BEGIN")
        reader._assert_epoch_fence(connection, for_write=False)
        yield connection
        connection.execute("COMMIT")
    except (sqlite3.Error, goalflight_journal.JournalIntegrityError) as exc:
        if connection is not None and connection.in_transaction:
            connection.execute("ROLLBACK")
        raise OSError(f"project journal read is unavailable ({exc})") from exc
    finally:
        if connection is not None:
            connection.close()

    if time.monotonic() >= query_deadline:
        raise OSError("project journal read deadline expired")
    after = fingerprint(journal_path)
    if immutable:
        if (
            after != before
            or fingerprint(wal_path) is not None
            or fingerprint(shm_path) is not None
        ):
            raise OSError("project journal changed during read-only snapshot")
    elif after is None or after[:2] != before[:2]:
        raise OSError("project journal changed during read-only snapshot")


def _read_journal_rows_readonly(
    root: Path,
    sql: str,
    parameters: tuple[object, ...],
    *,
    deadline: float | None = None,
    snapshot: sqlite3.Connection | None = None,
) -> list[sqlite3.Row]:
    """Read journal rows in a supplied snapshot or a new read transaction."""
    if snapshot is not None:
        return list(snapshot.execute(sql, parameters).fetchall())
    with _journal_read_snapshot(root, deadline=deadline) as connection:
        rows = list(connection.execute(sql, parameters).fetchall())
    return rows


def _active_controller_authorization(
    repo: Path, label: str, *, deadline: float | None = None,
) -> dict[str, Any] | None:
    """Return the sole live controller lease identity for an adoption."""
    root = goalflight_task.resolve_project_root_for_read(str(repo))
    if root is None:
        return None
    active = [
        dict(row) for row in _read_journal_rows_readonly(
            root,
            "SELECT label, generation, nonce, pid, start_token FROM controller_leases "
            "WHERE project_root = ? AND state = ?",
            (str(root), goalflight_journal.LEASE_ACTIVE),
            deadline=deadline,
        )
    ]
    return _active_controller_authorization_from_rows(active, label)


def _active_controller_authorization_from_rows(
    active: list[dict[str, Any]], label: str
) -> dict[str, Any] | None:
    if len(active) != 1 or active[0]["label"] != label:
        return None
    row = active[0]
    pid, token = row["pid"], row["start_token"]
    generation, nonce = row["generation"], row["nonce"]
    if (
        not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
        or not isinstance(token, str)
        or not token
        or not isinstance(generation, int)
        or isinstance(generation, bool)
        or generation <= 0
        or not isinstance(nonce, str)
        or not nonce
        or goalflight_compat.process_identity_matches(pid, token) is not True
    ):
        return None
    return {
        "label": label,
        "generation": generation,
        "nonce": nonce,
        "pid": pid,
        "start_token": token,
    }


def _adoption_worker_identity(
    repo: Path, dispatch_id: str, *, deadline: float | None = None,
) -> dict[str, Any] | None:
    """Read the worker identity recorded on the attempt for the adoption snapshot."""
    root = goalflight_task.resolve_project_root_for_read(str(repo))
    if root is None:
        raise OSError("project journal root is unavailable")
    rows = _read_journal_rows_readonly(
        root,
        "SELECT worker_instance_json FROM dispatch_attempts "
        "WHERE project_root = ? AND dispatch_id = ?",
        (str(root), dispatch_id),
        deadline=deadline,
    )
    if not rows:
        return None
    if len(rows) != 1:
        raise OSError("project journal has ambiguous worker identity")
    raw = rows[0]["worker_instance_json"]
    if raw is None:
        return None
    value = json.loads(str(raw))
    if not isinstance(value, dict):
        raise OSError("project journal worker identity is malformed")
    return value


def _adoption_journal_attempt_evidence(
    root: Path, dispatch_id: str, *, snapshot: sqlite3.Connection,
    deadline: float | None = None,
) -> tuple[str, str | None, dict[str, Any] | None]:
    """Read attempt lifecycle, owner, and identity values from one snapshot."""
    try:
        rows = snapshot.execute(
            "SELECT lifecycle_state, owner_controller_label, worker_instance_json "
            "FROM dispatch_attempts WHERE dispatch_id = ? AND project_root = ? LIMIT 2",
            (dispatch_id, str(root)),
        ).fetchall()
        if deadline is not None and time.monotonic() >= deadline:
            return "unreadable", None, None
        if not rows:
            return "missing", None, None
        if len(rows) != 1:
            return "unreadable", None, None
        state, owner, raw_worker = rows[0]
        if state not in {
            goalflight_journal.ATTEMPT_PREPARED,
            goalflight_journal.ATTEMPT_STARTING,
            goalflight_journal.ATTEMPT_RUNNING,
            goalflight_journal.ATTEMPT_TERMINAL,
            goalflight_journal.ATTEMPT_ABANDONED,
        } or (owner is not None and (not isinstance(owner, str) or not owner.strip())):
            return "unreadable", None, None
        worker_identity = None
        if isinstance(raw_worker, str):
            worker = json.loads(raw_worker)
            if not isinstance(worker, dict):
                return "unreadable", None, None
            worker_identity = worker
        return str(state), owner, worker_identity
    except (sqlite3.Error, TypeError, ValueError):
        return "unreadable", None, None


def _capture_adoption_journal_rows(
    root: Path, named_ids: set[str], *, deadline: float | None
) -> tuple[list[dict[str, Any]], dict[str, tuple[str, str | None, dict[str, Any] | None]]]:
    with _journal_read_snapshot(root, deadline=deadline) as snapshot:
        active_controllers = [
            dict(row) for row in _read_journal_rows_readonly(
                root,
                "SELECT label, generation, nonce, pid, start_token FROM controller_leases "
                "WHERE project_root = ? AND state = ?",
                (str(root), goalflight_journal.LEASE_ACTIVE),
                deadline=deadline,
                snapshot=snapshot,
            )
        ]
        attempts = {
            dispatch_id: _adoption_journal_attempt_evidence(
                root, dispatch_id, deadline=deadline, snapshot=snapshot
            )
            for dispatch_id in sorted(named_ids)
        }
    return active_controllers, attempts


def _adoption_seat_census_clear(
    path: str,
    *,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    deadline: float | None = None,
) -> tuple[bool, str]:
    """Prove no process is using a seat whose journal attempt is absent."""
    try:
        if process_cwd_census is None:
            remaining = _remaining_timeout(deadline)
            snapshot = goalflight_worktree_pool._process_cwd_snapshot(
                timeout_s=min(30.0, remaining or 30.0), deadline=deadline
            )
        else:
            snapshot = process_cwd_census()
        if goalflight_worktree_pool._process_cwd_under_seat(snapshot, Path(path)) is not False:
            return False, "process cwd census is occupied or unknown"
        if not check_open_files:
            return True, "process cwd census is clear; open-file census deferred to quarantine"
        remaining = _remaining_timeout(deadline)
        # A global cwd census cannot see an fd under this seat when its
        # process cwd is elsewhere, so retain the separate open-handle check.
        has_open_files = (
            open_file_census(Path(path))
            if open_file_census is not None
            else goalflight_seat_dedupe._seat_has_open_handles(
                Path(path), remaining or 30.0, deadline=deadline, all_users=True
            )
        )
        if has_open_files is True:
            return False, "open-file census is occupied"
        if has_open_files is not False:
            return False, "open-file census is unknown"
        return True, "process cwd and open-file censuses are clear"
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        return False, f"process-use census is unknown ({exc})"


def _adoption_unknown_owner(
    repo: Path, path: str, label: str, ledger_index: LedgerIndex, *, held_lock=None,
    ledger_path: str | None = None,
    seat_identity_path: str | None = None,
    seat_branch: str | None = None,
    final_census_clear: bool | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    deadline: float | None = None,
) -> tuple[tuple[str, int, str, dict[str, Any]] | None, str | None]:
    """Validate an adopted seat's unknown owner and proven-dead lock identity."""
    root = goalflight_task.resolve_project_root_for_read(str(repo))
    if root is None:
        return None, "project journal root is unavailable"
    if final_census_clear is not None:
        # This is the last-gate snapshot, taken after idle, identity guard, and
        # process census. It deliberately refreshes the directory listing too.
        ledger_index = ledger_index_for_dir(
            goalflight_ledger.runs_dir(create=False), deadline=deadline
        )
    if ledger_index.unreadable:
        return None, "dispatch ledger directory or snapshot is unreadable"
    owners = [record for record in ledger_index.records
              if _record_cwd_matches(record, ledger_path or path, ledger_index=ledger_index)]
    for record in owners:
        states = _record_states(record)
        if not states or any(state == "unreadable" for state in states):
            return None, "a candidate-seat ledger owner is unreadable"
        worker_identity = record.get("worker_identity")
        worker_pid = (
            worker_identity.get("pid")
            if isinstance(worker_identity, dict)
            else record.get("worker_pid")
        )
        has_worker_identity = worker_identity is not None or worker_pid is not None
        if has_worker_identity and _identity_live(record) is not False:
            return None, "a candidate-seat ledger worker identity is live or unknown"
    if any(
        _record_path_retention_reason(
            record, path, ledger_index=ledger_index, project_root=repo
        ) not in {None, "identity_unknown", "owner_unknown", "owner is unknown"}
        for record in owners
    ):
        return None, "a candidate-seat owner is verified or still retained"
    verdict, lock_reason, lock_path, lock_stat = (
        goalflight_worktree_pool._registered_pool_seat_lock_info(
            seat_identity_path or path, project_root=repo
        )
    )
    if verdict != YES or lock_path is None or lock_stat is None:
        return None, str(lock_reason or "pool lock identity is unavailable")
    handle = held_lock
    if handle is None:
        handle, error = _open_validated_pool_lock(
            lock_path, lock_stat, shared=True
        )
        if error or handle is None:
            return None, str(error or "pool lock could not be opened")
    else:
        try:
            if not goalflight_worktree_pool._lock_fd_matches_identity(
                handle.fileno(), lock_stat
            ):
                return None, "pool lock changed while the action lock was held"
        except (OSError, ValueError):
            return None, "pool lock identity could not be verified while held"
    owns_handle = held_lock is None
    try:
        metadata = goalflight_worktree_pool._lock_metadata(handle)
        if owns_handle:
            handle.close()
            owns_handle = False
        dispatch_id = str(metadata.get("dispatch_id") or "")
        pid, token = metadata.get("pid"), metadata.get("start_token")
        if (metadata.get("controller_label") not in (None, label) or not dispatch_id
                or not isinstance(pid, int) or not isinstance(token, str) or not token
                or goalflight_compat.process_identity_matches(pid, token) is not False):
            return None, "lock owner PID identity is live, unknown, or inconsistent"
        if seat_branch is None:
            branch = _adoption_idle_git(
                path, "rev-parse", "--abbrev-ref", "HEAD", deadline=deadline
            )
            if branch.returncode:
                return None, "seat branch could not be inspected"
            branch_name = branch.stdout.strip()
        else:
            branch_name = seat_branch
        if not branch_name:
            return None, "seat branch could not be inspected"
        branch_owner = next(
            (
                branch_name[len(prefix) + 1 :]
                for prefix in ("worktree", "seat")
                if branch_name.startswith(prefix + "/")
            ),
            None,
        )
        named_ids = {dispatch_id}
        if branch_owner:
            named_ids.add(branch_owner)
        named_ids.update(str(row.get("dispatch_id") or "") for row in owners)
        named_ids.discard("")
        # Capture every journal value needed for this decision in a short
        # transaction. Git, process identity checks, and censuses run after it
        # closes so the SQL deadline never includes those operations.
        try:
            active_controllers, journal_attempts = _capture_adoption_journal_rows(
                root, named_ids, deadline=deadline
            )
        except OSError as exc:
            return None, f"project journal snapshot is unavailable ({exc})"
        controller = _active_controller_authorization_from_rows(
            active_controllers, label
        )
        if controller is None:
            return None, f"{label!r} is no longer the sole live ACTIVE controller"

        def worker_liveness(identity: dict[str, Any] | None) -> bool | None:
            if identity is None:
                return None
            pid, token = identity.get("pid"), identity.get("start_token")
            if (
                isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
                and isinstance(token, str) and token
            ):
                return goalflight_compat.process_identity_matches(pid, token)
            return None

        journal_state, journal_label, worker_identity = journal_attempts[dispatch_id]
        worker_live = worker_liveness(worker_identity)
        # The lock PID is always recorded and must be proven dead. For a
        # recorded journal attempt, every worker PID must also be proven dead;
        # missing owner attribution can be attested, unknown liveness cannot.
        lock_identity_live = goalflight_worktree_pool._lock_identity_liveness(metadata)
        if lock_identity_live is not False:
            return None, "lock owner PID identity is live or unknown"
        if journal_state == "unreadable":
            return None, "project journal seat owner is unreadable or has unknown worker identity"
        missing_journal_census_clear = False
        if journal_state == "missing":
            if final_census_clear is None:
                missing_journal_census_clear, census_reason = _adoption_seat_census_clear(
                    path, process_cwd_census=process_cwd_census,
                    open_file_census=open_file_census,
                    check_open_files=check_open_files, deadline=deadline,
                )
            else:
                missing_journal_census_clear = final_census_clear
                census_reason = "final process-use census is occupied or unknown"
            if not missing_journal_census_clear:
                return None, f"missing journal attempt with {census_reason}"
        if journal_state != "missing":
            if journal_state not in {
                goalflight_journal.ATTEMPT_TERMINAL,
                goalflight_journal.ATTEMPT_ABANDONED,
            } or worker_live is not False:
                return None, "project journal has a live or unknown worker identity"
        proven = goalflight_worktree_pool.proven_dead_owner(
            dispatch_id=dispatch_id,
            lock_dispatch_id=metadata.get("dispatch_id"),
            journal_dispatch_id=dispatch_id,
            lock_identity_live=lock_identity_live,
            journal_state=journal_state,
            worker_identity_live=(False if journal_state == "missing" else worker_live),
            lock_label=metadata.get("controller_label"),
            journal_label=(label if journal_state == "missing" else journal_label),
            journal_absent_with_clear_census=missing_journal_census_clear,
        )
        if not proven:
            return None, "shared dead-owner predicate did not prove every liveness check"
        named_evidence = []
        for named_id in sorted(named_ids - {dispatch_id}):
            record = goalflight_ledger.read_record(named_id)
            if record is not None and goalflight_ledger.record_is_unreadable(record):
                return None, f"named owner {named_id!r} ledger record is unreadable"
            owner_rows = [row for row in owners if str(row.get("dispatch_id") or "") == named_id]
            if record is not None:
                owner_rows = [record]
            if len(owner_rows) > 1:
                return None, f"named owner {named_id!r} has ambiguous ledger rows"
            owner_record = owner_rows[0] if owner_rows else None
            if owner_record is not None:
                states = _record_states(owner_record)
                if not states or "unreadable" in states:
                    return None, f"named owner {named_id!r} ledger record is unreadable"
                ledger_live = _identity_live(owner_record)
                if (owner_record.get("worker_identity") is not None or owner_record.get("worker_pid") is not None) and ledger_live is not False:
                    return None, f"named owner {named_id!r} ledger identity is live or unknown"
            else:
                ledger_live = None
            extra_state, extra_label, extra_worker_identity = journal_attempts[named_id]
            extra_worker_live = worker_liveness(extra_worker_identity)
            if extra_state == "unreadable":
                return None, f"named owner {named_id!r} journal is unreadable"
            extra_census_clear = False
            if extra_state == "missing":
                extra_census_clear = missing_journal_census_clear
                if not extra_census_clear:
                    extra_census_clear, _census_reason = _adoption_seat_census_clear(
                        path, process_cwd_census=process_cwd_census,
                        open_file_census=open_file_census,
                        check_open_files=check_open_files, deadline=deadline,
                    )
                if not extra_census_clear:
                    return None, f"named owner {named_id!r} has no journal attempt and census is not clear"
                owner_live = ledger_live if owner_record is not None and (
                    owner_record.get("worker_identity") is not None or owner_record.get("worker_pid") is not None
                ) else False
            else:
                if extra_state not in {
                    goalflight_journal.ATTEMPT_TERMINAL,
                    goalflight_journal.ATTEMPT_ABANDONED,
                } or extra_worker_live is not False:
                    return None, f"named owner {named_id!r} has a live or unknown journal worker"
                owner_live = extra_worker_live
            record_label = (owner_record or {}).get("controller_label")
            if owner_live is not False or record_label not in (None, label) or extra_label not in (None, label):
                return None, f"named owner {named_id!r} is live, unknown, or inconsistently attributed"
            if not goalflight_worktree_pool.proven_dead_owner(
                dispatch_id=named_id,
                lock_dispatch_id=named_id,
                journal_dispatch_id=named_id,
                lock_identity_live=owner_live,
                journal_state=extra_state,
                worker_identity_live=owner_live,
                lock_label=record_label,
                journal_label=extra_label if extra_state != "missing" else (record_label or label),
                journal_absent_with_clear_census=(extra_state == "missing" and extra_census_clear),
            ):
                return None, f"shared dead-owner predicate did not prove named owner {named_id!r}"
            named_evidence.append({
                "dispatch_id": named_id,
                "ledger": owner_record,
                "journal_state": extra_state,
                "journal_label": extra_label,
                "worker_identity_live": extra_worker_live,
                "worker_identity": extra_worker_identity,
                "missing_journal_census_clear": extra_state == "missing" and extra_census_clear,
            })
        evidence = {
            "dispatch_id": dispatch_id,
            "lock_pid": pid,
            "lock_start_token": token,
            "lock_label": metadata.get("controller_label"),
            "journal_state": journal_state,
            "journal_label": journal_label,
            "worker_identity_live": worker_live,
            "worker_identity": worker_identity,
            "ledger_owners": sorted([
                {
                    "dispatch_id": str(row.get("dispatch_id") or ""),
                    "states": sorted(_record_states(row)),
                    "worker_identity": row.get("worker_identity"),
                    "worker_pid": row.get("worker_pid"),
                    "controller_label": row.get("controller_label"),
                }
                for row in owners
            ], key=lambda item: (item["dispatch_id"], json.dumps(item, sort_keys=True))),
            "named_owners": named_evidence,
            "missing_journal_census_clear": missing_journal_census_clear,
            "controller": controller,
        }
        return (dispatch_id, pid, token, evidence), None
    finally:
        if owns_handle:
            handle.close()


def _adoption_idle_git(
    path: str, *args: str, deadline: float | None = None
) -> subprocess.CompletedProcess[Any]:
    """Retry timed-out, read-only Git metadata probes within the action deadline."""
    result: subprocess.CompletedProcess[Any] | None = None
    for attempt in range(3):
        remaining = _remaining_timeout(deadline)
        timeout = _GIT_TIMEOUT if remaining is None else min(_GIT_TIMEOUT, remaining)
        if timeout <= 0:
            return subprocess.CompletedProcess(["git", *args], 124, "", "deadline expired")
        try:
            result = goalflight_subprocess.run_with_deadline(
                ["git", "-C", path, *args],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                deadline=deadline,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            result = subprocess.CompletedProcess(["git", *args], 124, "", str(exc))
        except OSError as exc:
            result = subprocess.CompletedProcess(["git", *args], 1, "", str(exc))
        if result.returncode != 124 or attempt == 2 or _deadline_expired(deadline):
            return result
        time.sleep(min(0.1, _remaining_timeout(deadline) or 0.1))
    assert result is not None
    return result


def _adoption_idle(
    path: str, *, deadline: float | None = None,
    activity_snapshot: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """Require HEAD, index, and checkout root to be unchanged for one day."""
    cutoff = time.time() - RESUMABLE_TERMINAL_HORIZON_S
    try:
        snapshot = activity_snapshot or _worktree_activity_snapshot(path, deadline=deadline)
    except (OSError, ValueError):
        return False, "seat HEAD, index, or checkout age could not be inspected"
    root = snapshot.get("root")
    index = snapshot.get("index")
    head = snapshot.get("head")
    loose_ref = snapshot.get("loose_ref")
    packed_refs = snapshot.get("packed_refs")
    if not all(isinstance(item, dict) and item.get("present") for item in (root, index, head)):
        return False, "seat HEAD, index, or checkout age could not be inspected"
    activity_times = [
        ("checkout root", int(root["mtime_ns"]) / 1_000_000_000),
        ("index", int(index["mtime_ns"]) / 1_000_000_000),
        ("HEAD", int(head["mtime_ns"]) / 1_000_000_000),
    ]
    if snapshot.get("head_ref") is not None:
        if isinstance(loose_ref, dict) and loose_ref.get("present"):
            activity_times.append(
                ("HEAD target ref", int(loose_ref["mtime_ns"]) / 1_000_000_000)
            )
        elif (
            isinstance(packed_refs, dict)
            and packed_refs.get("present")
            and packed_refs.get("contains_head_ref")
        ):
            activity_times.append(
                ("HEAD target ref", int(packed_refs["mtime_ns"]) / 1_000_000_000)
            )
        else:
            return False, "seat HEAD target ref age could not be inspected"
    recent = [name for name, modified in activity_times if modified > cutoff]
    if recent:
        return False, f"seat {'/'.join(recent)} changed within the 1-day hold"
    return True, "seat has been idle for the 1-day hold"


def _audit_path_token(value: str) -> str:
    return "b64:" + base64.urlsafe_b64encode(value.encode("utf-8")).decode("ascii")


def _decode_audit_path_token(value: str) -> str:
    if not value.startswith("b64:"):
        return value
    return base64.urlsafe_b64decode(value[4:].encode("ascii")).decode("utf-8")


def _append_adoption_audit(log_path: Path, *, record_type: str, fields: dict[str, Any]) -> None:
    """Append and fsync one adoption audit record before or after removal."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    line_fields = dict(fields)
    for key in ("repo", "seat", "retirement_path"):
        if isinstance(line_fields.get(key), str):
            line_fields[key] = _audit_path_token(line_fields[key])
    if isinstance(line_fields.get("ownership"), (dict, list)):
        ownership_json = json.dumps(
            line_fields["ownership"], sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        line_fields["ownership"] = base64.urlsafe_b64encode(ownership_json).decode("ascii")
    if isinstance(line_fields.get("recovery"), (dict, list)):
        recovery_json = json.dumps(
            line_fields["recovery"], sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        line_fields["recovery"] = base64.urlsafe_b64encode(recovery_json).decode("ascii")
    line = " ".join(
        f"{key}={json.dumps(value, sort_keys=True, separators=(',', ':')) if isinstance(value, (dict, list)) else value}"
        for key, value in line_fields.items()
    )
    family = "retirement" if record_type.startswith("retirement_") else "adoption"
    suffix = record_type.removeprefix(family + "_")
    with log_path.open("a", encoding="utf-8") as log:
        log.write(f"{family}_{suffix} {line}\n")
        log.flush()
        os.fsync(log.fileno())
    directory_fd = os.open(log_path.parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)


def _attested_owner_valid(
    repo: Path, path: str, attestation: dict[str, Any], ledger_index: LedgerIndex, *, held_lock=None,
    ledger_path: str | None = None,
    seat_identity_path: str | None = None,
    final_census_clear: bool | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    deadline: float | None = None,
) -> bool:
    if attestation.get("kind") == "adopted":
        current, _failure = _adoption_unknown_owner(
            repo, path, str(attestation["label"]), ledger_index, held_lock=held_lock,
            ledger_path=ledger_path,
            seat_identity_path=seat_identity_path,
            seat_branch=(
                str(attestation.get("branch") or "")
                if attestation.get("hollow_seat") is True else None
            ),
            final_census_clear=final_census_clear,
            process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files, deadline=deadline,
        )
        return bool(
            current
            and current[3] == attestation.get("ownership")
        )
    if attestation.get("kind") == "retired":
        current = _retirement_owner_snapshot(
            repo, ledger_path or path, str(attestation["dispatch_id"]), ledger_index
        )
        return current == attestation.get("ownership")
    return False


def _final_journal_owner_snapshot(repo: Path, dispatch_id: str) -> dict[str, Any]:
    """Read one named owner's durable attempt and worker identity."""
    return _final_journal_owner_snapshots(repo, {dispatch_id})[dispatch_id]


def _final_journal_owner_snapshots(
    repo: Path, dispatch_ids: set[str]
) -> dict[str, dict[str, Any]]:
    """Read every named owner attempt and worker identity in one journal pass."""
    root = goalflight_task.resolve_project_root_for_read(str(repo))
    if root is None:
        raise OSError("project journal root is unavailable")
    ids = sorted(dispatch_ids)
    if not ids:
        return {}
    placeholders = ",".join("?" for _ in ids)
    rows = _read_journal_rows_readonly(
        root,
        "SELECT dispatch_id, lifecycle_state, owner_controller_label, worker_instance_json "
        f"FROM dispatch_attempts WHERE project_root = ? AND dispatch_id IN ({placeholders})",
        (str(root), *ids),
    )
    by_id = {str(row["dispatch_id"]): row for row in rows}
    result: dict[str, dict[str, Any]] = {}
    for dispatch_id in ids:
        row = by_id.get(dispatch_id)
        if row is None:
            result[dispatch_id] = {
                "dispatch_id": dispatch_id,
                "journal_state": "missing",
                "journal_label": None,
                "worker_identity_live": None,
                "worker_identity": None,
            }
            continue
        label = row["owner_controller_label"]
        if label is not None and (not isinstance(label, str) or not label.strip()):
            raise OSError(f"journal owner label for {dispatch_id} is malformed")
        raw_worker = row["worker_instance_json"]
        try:
            worker = json.loads(str(raw_worker)) if raw_worker is not None else None
        except (TypeError, ValueError) as exc:
            raise OSError(f"journal worker identity for {dispatch_id} is malformed") from exc
        if worker is not None and not isinstance(worker, dict):
            raise OSError(f"journal worker identity for {dispatch_id} is malformed")
        worker_live = None
        if isinstance(worker, dict):
            pid, token = worker.get("pid"), worker.get("start_token")
            if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 and isinstance(token, str) and token:
                worker_live = goalflight_compat.process_identity_matches(pid, token)
        result[dispatch_id] = {
            "dispatch_id": dispatch_id,
            "journal_state": str(row["lifecycle_state"]),
            "journal_label": label,
            "worker_identity_live": worker_live,
            "worker_identity": worker,
        }
    return result


def _final_owner_snapshot(
    project_root: Path,
    path: str,
    attestation: dict[str, Any],
    *,
    held_lock=None,
    journal_connection: sqlite3.Connection,
    ledger_paths: dict[str, tuple[Path, ...]],
) -> dict[str, Any]:
    """Take the final, non-census owner snapshot after all preparation work."""
    expected = attestation.get("ownership")
    if not isinstance(expected, dict):
        raise OSError("owner snapshot is unavailable")
    if held_lock is None:
        raise OSError("seat lock is not held for final owner snapshot")
    metadata = goalflight_worktree_pool._lock_metadata(held_lock)
    dispatch_id = str(metadata.get("dispatch_id") or "")
    if not dispatch_id:
        raise OSError("seat lock owner is missing")

    owner_ids = {dispatch_id}
    owner_ids.update(
        str(item.get("dispatch_id") or "")
        for item in expected.get("named_owners", [])
        if isinstance(item, dict)
    )
    owner_ids.update(
        str(item.get("dispatch_id") or "")
        for item in expected.get("ledger_owners", [])
        if isinstance(item, dict)
    )
    owner_ids.discard("")
    placeholders = ",".join("?" for _ in sorted(owner_ids))
    journal_rows = journal_connection.execute(
        "SELECT dispatch_id, lifecycle_state, owner_controller_label, worker_instance_json "
        f"FROM dispatch_attempts WHERE project_root = ? AND dispatch_id IN ({placeholders})",
        (str(project_root), *sorted(owner_ids)),
    ).fetchall()
    journal_by_id = {str(row["dispatch_id"]): row for row in journal_rows}
    journals: dict[str, dict[str, Any]] = {}
    for owner_id in owner_ids:
        row = journal_by_id.get(owner_id)
        if row is None:
            journals[owner_id] = {
                "dispatch_id": owner_id, "journal_state": "missing",
                "journal_label": None, "worker_identity_live": None,
                "worker_identity": None,
            }
            continue
        worker = json.loads(str(row["worker_instance_json"])) if row["worker_instance_json"] is not None else None
        if worker is not None and not isinstance(worker, dict):
            raise OSError(f"journal worker identity for {owner_id} is malformed")
        worker_live = None
        if isinstance(worker, dict):
            pid, token = worker.get("pid"), worker.get("start_token")
            if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 and isinstance(token, str) and token:
                worker_live = goalflight_compat.process_identity_matches(pid, token)
        journals[owner_id] = {
            "dispatch_id": owner_id,
            "journal_state": str(row["lifecycle_state"]),
            "journal_label": row["owner_controller_label"],
            "worker_identity_live": worker_live,
            "worker_identity": worker,
        }
    # Re-read every owner row by its durable id after Phase A. A stale listing
    # can miss an owner created after classification or keep a row that was
    # just archived; unrelated ledger churn is irrelevant to this seat.
    expected_ledger_ids = {
        str(item.get("dispatch_id") or "")
        for item in expected.get("ledger_owners", [])
        if isinstance(item, dict)
    }
    expected_ledger_ids.update(owner_ids)
    ledger_by_id: dict[str, dict[str, Any] | None] = {}
    for owner_id in expected_ledger_ids - {""}:
        # Phase A resolved the live and archived filenames. Phase B only opens
        # those known files; it never discovers archive months here.
        record = None
        for known_path in ledger_paths.get(owner_id, ()):
            presence = goalflight_fs.path_presence(known_path)
            if presence == "unknown":
                raise OSError(f"ledger owner {owner_id} is unreadable")
            if presence == "absent":
                continue
            try:
                record = json.loads(known_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise OSError(f"ledger owner {owner_id} is unreadable ({exc})") from exc
            if not isinstance(record, dict) or goalflight_ledger.record_is_unreadable(record):
                raise OSError(f"ledger owner {owner_id} is unreadable")
            break
        ledger_by_id[owner_id] = record
    ledger_rows = [
        record for record in ledger_by_id.values()
        if record is not None and _record_cwd_matches(record, path)
    ]
    ledger_owners = sorted([
        {
            "dispatch_id": str(record.get("dispatch_id") or ""),
            "states": sorted(_record_states(record)),
            "worker_identity": record.get("worker_identity"),
            "worker_pid": record.get("worker_pid"),
            "controller_label": record.get("controller_label"),
        }
        for record in ledger_rows
    ], key=lambda item: (item["dispatch_id"], json.dumps(item, sort_keys=True)))
    named_owners = []
    for owner_id in sorted(owner_ids - {dispatch_id}):
        record = ledger_by_id.get(owner_id)
        journal = journals[owner_id]
        named_owners.append({
            "dispatch_id": owner_id,
            "ledger": record,
            **{key: value for key, value in journal.items() if key != "dispatch_id"},
            "missing_journal_census_clear": journal["journal_state"] == "missing",
        })
    primary_journal = journals[dispatch_id]
    controller = None
    if attestation.get("kind") == "adopted":
        active = journal_connection.execute(
            "SELECT label, generation, nonce, pid, start_token FROM controller_leases "
            "WHERE project_root = ? AND state = ?",
            (str(project_root), goalflight_journal.LEASE_ACTIVE),
        ).fetchall()
        if len(active) == 1 and active[0]["label"] == str(attestation["label"]):
            row = active[0]
            pid, token, generation, nonce = row["pid"], row["start_token"], row["generation"], row["nonce"]
            if (
                isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
                and isinstance(token, str) and token
                and isinstance(generation, int) and not isinstance(generation, bool) and generation > 0
                and isinstance(nonce, str) and nonce
                and goalflight_compat.process_identity_matches(pid, token) is True
            ):
                controller = {
                    "label": str(attestation["label"]), "generation": generation,
                    "nonce": nonce, "pid": pid, "start_token": token,
                }
    return {
        "dispatch_id": dispatch_id,
        "lock_pid": metadata.get("pid"),
        "lock_start_token": metadata.get("start_token"),
        "lock_label": metadata.get("controller_label"),
        "journal_state": primary_journal["journal_state"],
        "journal_label": primary_journal["journal_label"],
        "worker_identity_live": primary_journal["worker_identity_live"],
        "worker_identity": primary_journal["worker_identity"],
        "ledger_owners": ledger_owners,
        "named_owners": named_owners,
        "missing_journal_census_clear": expected.get("missing_journal_census_clear"),
        "controller": controller,
    }


def _retirement_owner_snapshot(
    repo: Path, path: str, dispatch_id: str, ledger_index: LedgerIndex
) -> dict[str, Any]:
    """Capture the full lock, journal and candidate-ledger identity for retirement."""
    verdict, reason, lock_path, _lock_stat = (
        goalflight_worktree_pool._registered_pool_seat_lock_info(path, project_root=repo)
    )
    if verdict != YES or lock_path is None:
        raise OSError(reason or "registered seat lock is unavailable")
    with lock_path.open("r", encoding="utf-8") as stream:
        metadata = goalflight_worktree_pool._lock_metadata(stream)
    journal = _final_journal_owner_snapshot(repo, dispatch_id)
    if journal["journal_state"] not in {
        goalflight_journal.ATTEMPT_TERMINAL,
        goalflight_journal.ATTEMPT_ABANDONED,
    } or journal["worker_identity_live"] is not False:
        raise OSError("retirement journal owner is not proven dead")
    rows = [
        record for record in ledger_index.records
        if _record_cwd_matches(record, path, ledger_index=ledger_index)
    ]
    ledger_owners = sorted([
        {
            "dispatch_id": str(record.get("dispatch_id") or ""),
            "states": sorted(_record_states(record)),
            "worker_identity": record.get("worker_identity"),
            "worker_pid": record.get("worker_pid"),
            "controller_label": record.get("controller_label"),
        }
        for record in rows
    ], key=lambda item: (item["dispatch_id"], json.dumps(item, sort_keys=True)))
    return {
        "dispatch_id": dispatch_id,
        "lock_pid": metadata.get("pid"),
        "lock_start_token": metadata.get("start_token"),
        "lock_label": metadata.get("controller_label"),
        "journal_state": journal["journal_state"],
        "journal_label": journal["journal_label"],
        "worker_identity_live": journal["worker_identity_live"],
        "worker_identity": journal["worker_identity"],
        "ledger_owners": ledger_owners,
        "named_owners": [],
        "missing_journal_census_clear": False,
        "controller": None,
    }


def _final_removal_gate(
    repo: Path,
    path: str,
    removal_args: list[str],
    attestation: dict[str, Any],
    *,
    held_lock=None,
    deadline: float | None = None,
    idle_path: str | None = None,
    owner_path: str | None = None,
    process_cwd_census=None,
    open_file_census=None,
    check_open_files: bool = True,
    remove_callback: Callable[[], tuple[bool, str]],
    phase_boundary: Callable[[str], None] | None = None,
) -> tuple[bool, str, bool, str]:
    """Final destructive gate with a fixed A (blocking), B (final read), C order."""
    kind = attestation.get("kind")

    # PHASE A: complete blocking discovery and acquire the bounded journal
    # reservation before the final idle evidence and ownership read.
    census_clear, reason = _adoption_seat_census_clear(
        path, process_cwd_census=process_cwd_census,
        open_file_census=open_file_census,
        check_open_files=check_open_files, deadline=deadline,
    )
    if not census_clear:
        return False, reason, False, ""
    if phase_boundary:
        phase_boundary("after_census")

    guard_error = goalflight_worktree_pool.guard_worktree_mutation(
        repo, *removal_args, timeout=_remaining_timeout(deadline), deadline=deadline
    )
    if guard_error is not None:
        return False, guard_error, False, ""
    if phase_boundary:
        phase_boundary("after_repo_guard")

    root = goalflight_task.resolve_project_root_for_read(str(repo))
    if root is None:
        return False, "project journal root is unavailable", False, ""
    if phase_boundary:
        phase_boundary("after_project_root")
    owner_ids = {str(attestation.get("dispatch_id") or "")}
    ownership = attestation.get("ownership")
    if isinstance(ownership, dict):
        owner_ids.update(
            str(item.get("dispatch_id") or "")
            for key in ("named_owners", "ledger_owners")
            for item in ownership.get(key, [])
            if isinstance(item, dict)
        )
    owner_ids.discard("")

    # Resolve archive filenames while Phase A may still do directory discovery.
    # The live filename is always included so a row created after this point is
    # still visible to the Phase B read.
    ledger_paths: dict[str, tuple[Path, ...]] = {}
    archive_root = goalflight_ledger.runs_archive_dir(create=False)
    archive_presence = goalflight_fs.path_presence(archive_root)
    if archive_presence == "unknown":
        return False, "ledger archive directory is unreadable", False, ""
    archive_months: list[str] = []
    if archive_presence == "present":
        try:
            archive_months = sorted(os.listdir(archive_root), reverse=True)
        except OSError as exc:
            return False, f"ledger archive directory is unreadable ({exc})", False, ""
    for owner_id in owner_ids:
        paths = [goalflight_ledger.record_path(owner_id, create=False)]
        filename = f"{goalflight_compat.safe_dispatch_filename(owner_id)}.json"
        for month in archive_months:
            candidate = archive_root / month / filename
            candidate_presence = goalflight_fs.path_presence(candidate)
            if candidate_presence == "unknown":
                return False, f"ledger owner {owner_id} archive is unreadable", False, ""
            if candidate_presence == "present":
                paths.append(candidate)
                break
        ledger_paths[owner_id] = tuple(paths)

    # The reservation has a bounded wait. Git idle probes remain in Phase A;
    # quarantine payload verification happens only after the Phase B read.
    try:
        journal_path = goalflight_journal._resolve_journal_path_for_resolved_root(root)
        remaining = _remaining_timeout(deadline)
        journal_connection = sqlite3.connect(
            journal_path, timeout=remaining if remaining is not None else 0.2
        )
        journal_connection.row_factory = sqlite3.Row
        journal_connection.execute(
            f"PRAGMA busy_timeout = {max(1, int((remaining or 0.2) * 1000))}"
        )
        journal_connection.execute("BEGIN IMMEDIATE")
    except (OSError, sqlite3.Error) as exc:
        try:
            journal_connection.close()
        except (UnboundLocalError, sqlite3.Error):
            pass
        return False, f"journal authorization lock is unavailable ({exc})", False, ""

    if phase_boundary:
        phase_boundary("after_journal_reservation")

    # Ownership is the final Phase B read. The callback then quarantines the
    # checkout before taking its final census and verifying any payload.
    try:
        activity_snapshot = _worktree_activity_snapshot(path, deadline=deadline)
    except (OSError, subprocess.SubprocessError) as exc:
        journal_connection.rollback()
        journal_connection.close()
        return False, f"seat activity evidence is unknown ({exc})", False, ""
    if kind == "adopted":
        idle, reason = _adoption_idle(
            idle_path or path, deadline=deadline, activity_snapshot=activity_snapshot
        )
        if not idle:
            journal_connection.rollback()
            journal_connection.close()
            return False, reason, False, ""
    attestation["activity_snapshot"] = activity_snapshot

    # PHASE B: one named-owner journal/ledger read. Phase C starts by moving
    # the checkout out of reach, then censes and verifies that quarantined tree.
    try:
        current = _final_owner_snapshot(
            root, owner_path or path, attestation,
            held_lock=held_lock, journal_connection=journal_connection,
            ledger_paths=ledger_paths,
        )
        if phase_boundary:
            phase_boundary("between_phase_b_and_c")
    except Exception as exc:
        journal_connection.rollback()
        journal_connection.close()
        return False, f"final ownership is unknown ({exc})", False, ""
    if current != attestation.get("ownership"):
        journal_connection.rollback()
        journal_connection.close()
        return False, "owner identity or authorization changed", False, ""
    # PHASE C: callback atomically quarantines first, then performs the fresh
    # process census, payload verification and removal in that order.
    try:
        removed, detail = remove_callback()
    except Exception as exc:
        journal_connection.rollback()
        journal_connection.close()
        return False, f"quarantine verification failed ({exc})", False, ""
    journal_connection.rollback()
    journal_connection.close()
    if not removed:
        return False, detail, False, ""
    return True, "", removed, detail


def _owner_unknown_verdict(condition: dict[str, str]) -> bool:
    reason = str(condition.get("reason", "")).lower()
    return condition.get("verdict") == NO and any(
        marker in reason
        for marker in ("identity_unknown", "identity-unknown", "owner is unknown", "owner unknown")
    )


def _adoption_owner_unknown_verdict(
    condition: dict[str, str], *, journal_state: str | None = None,
    missing_journal_census_clear: bool = False,
) -> bool:
    reason = str(condition.get("reason", "")).lower()
    return _owner_unknown_verdict(condition) or (
        condition.get("verdict") == NO
        and "state_not_terminal" in reason
        and (
            journal_state in {
                goalflight_journal.ATTEMPT_TERMINAL,
                goalflight_journal.ATTEMPT_ABANDONED,
            }
            or (journal_state == "missing" and missing_journal_census_clear)
        )
    )


def _retirement_worktree_tree(path: Path, *, sparse_checkout_enabled: bool) -> str:
    """Build an exact dirty snapshot through a private index, preserving the real index."""
    with tempfile.TemporaryDirectory(prefix="goalflight-retirement-") as temporary:
        index = Path(temporary) / "index"
        real_index_proc = _git(path, "rev-parse", "--git-path", "index")
        if real_index_proc.returncode:
            raise OSError("worktree index path could not be resolved")
        real_index = Path(real_index_proc.stdout.strip())
        if not real_index.is_absolute():
            real_index = (path / real_index).resolve()
        shutil.copyfile(real_index, index)
        env = {**os.environ, "GIT_INDEX_FILE": str(index)}
        return goalflight_worktree_pool._stage_worktree_snapshot(
            path, index_env=env, sparse_checkout_enabled=sparse_checkout_enabled
        )


def _ignored_manifest_from_archive(archive: str) -> tuple[tuple[object, ...], ...]:
    manifest = []
    with tarfile.open(archive, "r:gz") as packed:
        for member in packed.getmembers():
            relative = member.name.removeprefix("./").rstrip("/")
            if not relative:
                continue
            if member.isdir():
                manifest.append((relative, "directory", 0, ""))
            elif member.issym():
                manifest.append((relative, "symlink", 0, member.linkname))
            elif member.isfile():
                stream = packed.extractfile(member)
                if stream is None:
                    raise OSError(f"ignored archive member is unreadable: {relative}")
                digest = hashlib.sha256()
                size = 0
                with stream:
                    while chunk := stream.read(1024 * 1024):
                        size += len(chunk)
                        digest.update(chunk)
                manifest.append((relative, "file", size, digest.hexdigest()))
            else:
                manifest.append((relative, "other", 0, ""))
    return tuple(sorted(manifest))


def _ignored_manifest_from_worktree(path: Path, roots: list[str]) -> tuple[tuple[object, ...], ...]:
    manifest = []
    pending = [(relative, path / relative) for relative in roots]
    while pending:
        relative, item = pending.pop()
        info = item.lstat()
        if stat.S_ISLNK(info.st_mode):
            manifest.append((relative, "symlink", 0, os.readlink(item)))
        elif stat.S_ISDIR(info.st_mode):
            manifest.append((relative, "directory", 0, ""))
            with os.scandir(item) as children:
                pending.extend((f"{relative}/{child.name}", Path(child.path)) for child in children)
        elif stat.S_ISREG(info.st_mode):
            digest = hashlib.sha256()
            size = 0
            with item.open("rb") as stream:
                while chunk := stream.read(1024 * 1024):
                    size += len(chunk)
                    digest.update(chunk)
            manifest.append((relative, "file", size, digest.hexdigest()))
        else:
            manifest.append((relative, "other", 0, ""))
    return tuple(sorted(manifest))


def _retirement_head_keep_ref(repo: Path, path: str | Path) -> str:
    relative = Path(path).resolve().relative_to(repo.resolve())
    safe_relative = "/".join(quote(part, safe="").replace("~", "%7E") for part in relative.parts)
    return f"refs/keep/{repo.name}-retire/{safe_relative}"


def _unusable_seat_marker_state(path: Path) -> tuple[bool, str | None]:
    marker = goalflight_worktree_pool._worktree_seat_unusable_path(path)
    try:
        info = marker.lstat()
    except FileNotFoundError:
        return False, None
    except OSError as exc:
        return False, f"unusable-seat marker could not be inspected ({exc})"
    if not stat.S_ISREG(info.st_mode):
        return False, "unusable-seat marker is not a regular file"
    return True, None


class _PoolActionLockReason(str, Enum):
    LIVE_LEASE = "registered pool worktree is held by a live lease"
    BECAME_HELD_BEFORE_ACTION = "registered pool worktree became held before action"

    def __str__(self) -> str:
        return self.value


def _open_validated_pool_lock(
    lock_path: Path | None,
    expected_stat: os.stat_result | None,
    *,
    shared: bool = False,
) -> tuple[object | None, str | None]:
    """Open and hold the exact lock file used by the registration verdict."""
    if lock_path is None or expected_stat is None:
        return None, "pool worktree lock identity is unavailable"
    flags = os.O_RDONLY if shared else os.O_RDWR
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd: int | None = None
    try:
        fd = goalflight_worktree_pool._open_lock_path_safely(
            lock_path,
            flags,
            expected_stat=expected_stat,
        )
    except OSError as exc:
        if fd is not None:
            os.close(fd)
        return None, f"pool worktree lock could not be opened ({exc})"
    try:
        handle = os.fdopen(fd, "r" if shared else "r+", encoding="utf-8")
    except OSError as exc:
        os.close(fd)
        return None, f"pool worktree lock could not be opened ({exc})"
    try:
        import fcntl

        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(handle.fileno(), mode | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return None, _PoolActionLockReason.LIVE_LEASE
    except OSError as exc:
        handle.close()
        return None, f"pool worktree lease could not be evaluated ({exc})"
    return handle, None


def _acquire_pool_action_lock(
    repo: Path, path: str, *, deadline: float | None = None,
    registry_root: Path | None = None,
    allow_registry_migration: bool = True,
) -> tuple[object | None, str | None]:
    """Hold a registered pool lock across recheck, pin, and removal."""
    verdict, reason, lock_path, lock_stat = (
        goalflight_worktree_pool._registered_pool_seat_lock_info(
            path, project_root=repo, deadline=deadline,
            registry_root=registry_root,
            allow_registry_migration=allow_registry_migration,
        )
    )
    if verdict == NO:
        return None, None
    if verdict != YES:
        return None, f"pool worktree action lock unavailable: {reason}"
    handle, error = _open_validated_pool_lock(lock_path, lock_stat)
    if error is _PoolActionLockReason.LIVE_LEASE:
        return None, _PoolActionLockReason.BECAME_HELD_BEFORE_ACTION
    return handle, error


def _acquire_read_only_action_lock(
    repo: Path,
    *,
    deadline: float | None = None,
) -> tuple[object | None, str | None]:
    """Hold the allocator's detached-checkout lock across GC recheck/removal."""
    if deadline is None:
        deadline = time.monotonic() + goalflight_worktree_pool.READ_ONLY_REAP_TIMEOUT_S
    timeout = _remaining_timeout(deadline)
    if timeout is not None and timeout <= 0:
        return None, "read-only allocation lock deadline expired; retaining checkout"
    try:
        registry_root = goalflight_worktree_pool._git_common_dir(
            repo, timeout=timeout, deadline=deadline
        )
        lock_path = registry_root / "goalflight-worktree-seat-locks" / "readonly-allocation.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        fd = goalflight_worktree_pool._open_registered_lock(
            lock_path,
            flags,
            registry_root=registry_root,
            allow_create=True,
            allow_unregistered=True,
            registration_deadline=deadline,
        )
    except goalflight_worktree_pool.WorktreeReadOnlyLockTimeout as exc:
        return None, f"read-only allocation lock deadline expired; retaining checkout ({exc})"
    except goalflight_worktree_pool.WorktreeSeatError as exc:
        if "timed out" in str(exc).lower() or _deadline_expired(deadline):
            return None, (
                "read-only allocation lock deadline expired; retaining checkout "
                f"({exc})"
            )
        return None, f"read-only allocation lock could not be evaluated ({exc})"
    except OSError as exc:
        return None, f"read-only allocation lock could not be opened ({exc})"
    handle = os.fdopen(fd, "r+", encoding="utf-8")
    try:
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        goalflight_worktree_pool._adopt_exclusive_lock(
            lock_path,
            handle.fileno(),
            registry_root=registry_root,
            deadline=deadline,
        )
    except BlockingIOError:
        handle.close()
        return None, "read-only allocation is active; retry after it completes"
    except OSError as exc:
        handle.close()
        return None, f"read-only allocation lock could not be evaluated ({exc})"
    return handle, None


def check_not_current(
    path: str,
    *,
    current_checkout: str | None,
    current_error: str | None,
) -> dict[str, str]:
    """Condition 4: this is not the currently-checked-out path."""
    if current_error is not None:
        return _condition(
            UNKNOWN,
            f"current checkout could not be determined ({current_error})",
        )
    if current_checkout is not None and _same_path(path, current_checkout):
        return _condition(NO, "this path is the currently-checked-out worktree")
    return _condition(YES, "not the currently-checked-out worktree")


# --------------------------------------------------------------------------
# Classification


def classify(
    repo: Path,
    entry: dict[str, Any],
    *,
    into: str,
    ledger_dir: Path,
    main_path: str | None,
    current_checkout: str | None,
    current_error: str | None,
    pool_lock=None,
    goalflight_managed_only: bool = False,
    ledger_index: LedgerIndex | None = None,
    identity_deadline: float | None = None,
    allow_pin: bool = True,
    deadline: float | None = None,
    keep_ref_batch: dict[str, Any] | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    ownership_override: dict[str, dict[str, Any]] | None = None,
    filesystem_hollow_first: bool = False,
) -> dict[str, Any]:
    """Evaluate one listed worktree against the full conjunction."""
    path = entry["path"]
    branch = entry.get("branch") or ""
    if identity_deadline is None:
        identity_deadline = deadline
    if deadline is not None and _deadline_expired(deadline):
        return {
            "path": path,
            "branch": entry.get("branch"),
            "detached": bool(entry.get("detached")),
            "missing_on_disk": False,
            "decision": "retain",
            "reason": "classification deadline expired; retaining checkout",
            "conditions": {},
        }
    directory_state = _presence(Path(path))
    result: dict[str, Any] = {
        "path": path,
        "branch": entry.get("branch"),
        "detached": bool(entry.get("detached")),
        "missing_on_disk": directory_state == "absent",
    }

    if main_path is not None and _same_path(path, main_path):
        result["decision"] = "retain"
        result["reason"] = "main worktree is never a removal candidate"
        result["conditions"] = {}
        return result

    project_root = Path(main_path) if main_path is not None else repo
    integration_ref = into.removeprefix("refs/heads/")
    read_only_verdict, read_only_reason = (
        goalflight_worktree_pool.read_only_worktree_path_verdict(
            path, project_root=project_root
        )
    )
    if read_only_verdict == UNKNOWN:
        result["decision"] = "retain"
        result["reason"] = (
            "not goal-flight-managed"
            if goalflight_managed_only
            else (
                "read-only path classification unknown ("
                f"{read_only_reason}); refusing removal"
            )
        )
        result["conditions"] = {}
        return result
    seat_verdict, seat_reason = goalflight_worktree_pool.registered_pool_seat_verdict(
        path,
        project_root=project_root if read_only_verdict == YES else repo,
        deadline=deadline,
    )
    if read_only_verdict == YES and seat_verdict != NO:
        result["decision"] = "retain"
        result["reason"] = (
            "read-only checkout path is also a registered pool worktree "
            f"({seat_reason})"
        )
        result["conditions"] = {}
        return result
    if read_only_verdict != YES and seat_verdict == UNKNOWN:
        result["decision"] = "retain"
        result["reason"] = (
            "not goal-flight-managed"
            if goalflight_managed_only
            else (
                "pool-worktree registration unknown ("
                f"{seat_reason}); cannot prove this path is not a maintained worktree"
            )
        )
        result["conditions"] = {}
        pool = {"verdict": seat_verdict, "reason": seat_reason}
        result["pool_worktree"] = pool
        result["pool_seat"] = pool
        return result

    marked_unusable, marker_error = _unusable_seat_marker_state(Path(path))
    if marker_error is not None:
        result.update(
            decision="retain",
            reason=f"unusable-seat marker is unknown ({marker_error})",
            conditions={},
        )
        return result
    if marked_unusable and seat_verdict != YES:
        result.update(
            decision="retain",
            reason="marked unusable path is not a registered pool seat",
            conditions={},
        )
        return result

    hollow_seat = False
    if seat_verdict == YES and directory_state == "present":
        if Path(path).is_symlink():
            result.update(
                decision="retain",
                reason="registered pool seat path is a symlink",
                conditions={},
            )
            return result
        if filesystem_hollow_first:
            metadata_path = Path(path) / ".git"
            metadata_path_state = _presence(metadata_path)
            if metadata_path_state == "absent":
                hollow_seat = True
            else:
                metadata_reason = None
                if metadata_path_state == "unknown":
                    metadata_reason = "could not inspect .git"
                else:
                    try:
                        metadata_stat = metadata_path.lstat()
                    except OSError as exc:
                        metadata_reason = f"could not inspect .git ({exc})"
                    else:
                        if stat.S_ISLNK(metadata_stat.st_mode):
                            metadata_reason = ".git is a symlink"
                        elif not stat.S_ISREG(metadata_stat.st_mode):
                            metadata_reason = ".git entry is not a worktree gitdir pointer file"
                        else:
                            if not metadata_stat.st_mode & 0o444:
                                metadata_reason = ".git file is unreadable"
                            else:
                                try:
                                    _admin_id, git_dir = _worktree_admin_entry(
                                        repo, Path(path)
                                    )
                                except (
                                    OSError,
                                    UnicodeError,
                                    goalflight_worktree_pool.WorktreeSeatError,
                                ) as exc:
                                    metadata_reason = f".git worktree admin is unavailable ({exc})"
                                else:
                                    metadata_cwd = (
                                        Path(main_path) if main_path is not None else repo
                                    )
                                    if _same_path(str(metadata_cwd), path):
                                        metadata_reason = (
                                            "cannot inspect .git without using the seat as cwd"
                                        )
                                    else:
                                        try:
                                            metadata_result = goalflight_worktree_pool._git_proc(
                                                metadata_cwd,
                                                "--git-dir",
                                                str(git_dir),
                                                "--work-tree",
                                                path,
                                                "rev-parse",
                                                "--show-toplevel",
                                                timeout=_remaining_timeout(deadline),
                                                deadline=deadline,
                                            )
                                        except (
                                            OSError,
                                            subprocess.SubprocessError,
                                            goalflight_worktree_pool.WorktreeSeatError,
                                        ) as exc:
                                            metadata_reason = (
                                                f".git metadata check is unknown ({exc})"
                                            )
                                        else:
                                            if metadata_result is None or metadata_result.returncode == 124:
                                                metadata_reason = "Git metadata check is unknown"
                                            elif metadata_result.returncode != 0:
                                                metadata_reason = "Git rejects the .git metadata"
                                            else:
                                                try:
                                                    git_top = Path(
                                                        metadata_result.stdout.strip()
                                                    ).resolve()
                                                    expected_top = Path(path).resolve()
                                                except OSError as exc:
                                                    metadata_reason = (
                                                        f"Git worktree root is unknown ({exc})"
                                                    )
                                                else:
                                                    if git_top != expected_top:
                                                        metadata_reason = (
                                                            "Git resolves .git metadata to a "
                                                            "different worktree root"
                                                        )

                if metadata_reason is not None:
                    result["hollow_seat"] = False
                    result.update(
                        decision="retain",
                        reason=f"registered pool seat Git metadata is unusable ({metadata_reason})",
                        conditions={},
                    )
                    return result
                hollow_seat = False
        else:
            git_state, git_reason = goalflight_worktree_pool._worktree_git_metadata_state(
                Path(path),
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
            if git_state == "unknown":
                result.update(
                    decision="retain",
                    reason=(
                        "registered pool seat Git metadata is unknown "
                        f"({git_reason or 'probe failed'})"
                    ),
                    conditions={},
                )
                return result
            hollow_seat = git_state == "unusable"
    result["hollow_seat"] = hollow_seat

    if entry.get("branch") == integration_ref:
        integration_tip_condition = _condition(
            NO, "integration-tip checkout is never a removal candidate"
        )
    elif seat_verdict == YES and entry.get("branch"):
        integration_tip_condition = _condition(
            YES, "registered pool branch pins its checkout"
        )
    else:
        integration_tip = _git(
            repo,
            "rev-parse",
            "--verify",
            "--quiet",
            f"{into}^{{commit}}",
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
        entry_head = str(entry.get("head") or "")
        if not entry_head and directory_state == "present":
            head_result = _git(
                Path(path),
                "rev-parse",
                "--verify",
                "--quiet",
                "HEAD^{commit}",
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
            if head_result.returncode == 0:
                entry_head = head_result.stdout.strip()
        if entry.get("branch") == integration_ref or (
            integration_tip.returncode == 0
            and entry_head
            and entry_head == integration_tip.stdout.strip()
        ):
            integration_tip_condition = _condition(
                NO, "integration-tip checkout is never a removal candidate"
            )
        elif integration_tip.returncode != 0 or not entry_head:
            integration_tip_condition = _condition(
                UNKNOWN, "could not verify checkout against the integration tip"
            )
        else:
            integration_tip_condition = _condition(
                YES, "checkout is not the integration tip"
            )
    if read_only_verdict == YES:
        census_kwargs = {}
        if process_cwd_census is not None:
            census_kwargs["process_cwd_census"] = process_cwd_census
        census_kwargs["check_open_files"] = check_open_files
        usage = check_unowned(
            path,
            ledger_dir,
            project_root=project_root,
            ledger_index=ledger_index,
            identity_deadline=identity_deadline,
            gc_worktree_branch=branch,
            **census_kwargs,
        )
        grace = check_read_only_grace(path, directory_state=directory_state)
        not_current = check_not_current(
            path, current_checkout=current_checkout, current_error=current_error
        )
        clean = (
            check_clean(
                path,
                directory_state=directory_state,
                read_only=True,
                deadline=deadline,
            )
            if directory_state != "present"
            or all(
                cond["verdict"] == YES
                for cond in (grace, usage, not_current, integration_tip_condition)
            )
            else _condition(
                UNKNOWN,
                "cleanliness not checked because another removal condition failed",
            )
        )
        conditions = {
            "clean": clean,
            "grace": grace,
            "unowned": usage,
            "not_current": not_current,
            "integration_tip": integration_tip_condition,
        }
        result["read_only"] = True
        result["conditions"] = conditions
        blockers = [
            f"{name}: {cond['reason']}"
            for name, cond in conditions.items()
            if cond["verdict"] != YES
        ]
        if blockers:
            result["decision"] = "retain"
            result["reason"] = "; ".join(blockers)
            return result
        result["decision"] = "prune" if directory_state == "absent" else "remove"
        result["reason"] = (
            clean["reason"]
            if clean["reason"].startswith("partially populated read-only checkout")
            else (
                "read-only checkout is clean, has no live dispatch owner, and is "
                "not the current checkout"
            )
        )
        return result

    if goalflight_managed_only and seat_verdict != YES:
        result["decision"] = "retain"
        result["reason"] = "not goal-flight-managed"
        result["conditions"] = {}
        pool = {"verdict": seat_verdict, "reason": seat_reason}
        result["pool_worktree"] = pool
        result["pool_seat"] = pool
        return result

    if seat_verdict == YES:
        # Keep-ref reachability and all per-seat probes share the command's
        # deadline. A smaller per-seat cap made the batch result unusable on
        # apply even when the caller explicitly granted a longer budget.
        seat_deadline = deadline
        census_kwargs = {}
        if process_cwd_census is not None:
            census_kwargs["process_cwd_census"] = process_cwd_census
        if open_file_census is not None:
            census_kwargs["open_file_census"] = open_file_census
        census_kwargs["check_open_files"] = check_open_files
        if filesystem_hollow_first and hollow_seat:
            if ledger_index is None:
                ledger_index = ledger_index_for_dir(
                    ledger_dir, deadline=identity_deadline
                )
            has_unreadable_rows = any(
                not _record_states(record)
                or "unreadable" in _record_states(record)
                for record in ledger_index.records
            )
        else:
            has_unreadable_rows = False
        if filesystem_hollow_first and hollow_seat and has_unreadable_rows:
            unowned = _condition(
                UNKNOWN,
                "dispatch ledger state unreadable; cannot prove no live dispatch owns this path",
            )
        else:
            unowned = check_unowned(
                path,
                ledger_dir,
                project_root=project_root,
                ledger_index=ledger_index,
                identity_deadline=identity_deadline,
                gc_worktree_branch=branch,
                **census_kwargs,
            )
        not_current = check_not_current(
            path, current_checkout=current_checkout, current_error=current_error
        )
        lease = check_pool_unlocked(
            repo, path, ledger_dir=ledger_dir, ledger_index=ledger_index,
            held_lock=pool_lock, deadline=seat_deadline,
            registered_branch=(
                str(entry.get("branch") or "") if hollow_seat else None
            ),
            **census_kwargs,
        )
        ledger_unowned = unowned
        override_owner = next(
            (value for item, value in (ownership_override or {}).items() if _same_path(path, item)),
            None,
        )
        if override_owner is not None:
            try:
                valid_override = _attested_owner_valid(
                    repo, path, override_owner, ledger_index, held_lock=pool_lock,
                    process_cwd_census=process_cwd_census,
                    open_file_census=open_file_census,
                    check_open_files=check_open_files, deadline=deadline,
                )
            except Exception as exc:
                valid_override = False
                override_error = str(exc)
            else:
                override_error = (
                    "owner records include another, live, unexpired, or unreadable owner"
                    if override_owner.get("kind") == "retired"
                    else "owner records or dead lock identity failed attestation recheck"
                )
            lock_refusal_is_owner_unknown = (
                lease["verdict"] == YES
                or (
                    _adoption_owner_unknown_verdict(
                        lease,
                        journal_state=override_owner.get("ownership", {}).get("journal_state"),
                        missing_journal_census_clear=bool(override_owner.get("ownership", {}).get("missing_journal_census_clear")),
                    )
                    if override_owner.get("kind") == "adopted"
                    else _owner_unknown_verdict(lease)
                )
            )
            ledger_refusal_is_owner_unknown = (
                ledger_unowned["verdict"] == YES
                or (
                    _adoption_owner_unknown_verdict(
                        ledger_unowned,
                        journal_state=override_owner.get("ownership", {}).get("journal_state"),
                        missing_journal_census_clear=bool(override_owner.get("ownership", {}).get("missing_journal_census_clear")),
                    )
                    if override_owner.get("kind") == "adopted"
                    else _owner_unknown_verdict(ledger_unowned)
                )
            )
            unowned = (
                _condition(YES, f"{override_owner['kind']} owner attestation revalidated")
                if valid_override and lock_refusal_is_owner_unknown and ledger_refusal_is_owner_unknown
                else _condition(NO, override_error)
            )
            if valid_override and override_owner.get("head") != str(entry.get("head") or ""):
                unowned = _condition(NO, "seat HEAD changed since owner attestation")
            if (
                valid_override
                and override_owner.get("hollow_seat") is True
                and override_owner.get("branch") != str(entry.get("branch") or "")
            ):
                unowned = _condition(NO, "seat branch changed since owner attestation")
        else:
            unowned = lease if lease["verdict"] != YES else ledger_unowned
        attested_idle = None
        if override_owner is not None and override_owner.get("kind") == "adopted":
            head_unchanged = override_owner.get("head") == str(entry.get("head") or "")
            attested_idle = _condition(
                YES if head_unchanged else NO,
                "seat remained idle since classification"
                if head_unchanged
                else "seat HEAD changed since classification",
            )
        prerequisites = (unowned, not_current, integration_tip_condition)
        preserved = (
            check_keep_ref(
                repo,
                path,
                branch=entry.get("branch"),
                directory_state=directory_state,
                allow_pin=allow_pin,
                deadline=seat_deadline,
                keep_ref_batch=keep_ref_batch,
                head_from_registration=hollow_seat,
            )
            if all(cond["verdict"] == YES for cond in prerequisites)
            else _condition(
                UNKNOWN,
                "keep-ref check skipped because " + "; ".join(
                    f"{name}: {condition['reason']}"
                    for name, condition in (
                        ("unowned", unowned),
                        ("not_current", not_current),
                        ("integration_tip", integration_tip_condition),
                    )
                    if condition["verdict"] != YES
                ),
            )
        )
        if hollow_seat:
            clean = _condition(
                YES,
                "hollow seat will be discarded after ownership checks",
            )
        elif all(
            cond["verdict"] == YES for cond in (*prerequisites, preserved)
        ):
            clean = check_clean(
                path, directory_state=directory_state, deadline=seat_deadline
            )
        else:
            clean = _condition(
                UNKNOWN,
                "cleanliness not checked because another removal condition failed",
            )
        conditions = {
            "preserved": preserved,
            "clean": clean,
            "unowned": unowned,
            "not_current": not_current,
            "integration_tip": integration_tip_condition,
        }
        if attested_idle is not None:
            conditions["idle"] = attested_idle
        result["conditions"] = conditions
        pool = {"verdict": seat_verdict, "reason": seat_reason}
        result["pool_worktree"] = pool
        result["pool_seat"] = pool
        blockers = [
            f"{name}: {cond['reason']}"
            for name, cond in conditions.items()
            if cond["verdict"] != YES
        ]
        if blockers:
            result["decision"] = "retain"
            result["reason"] = "; ".join(blockers)
            return result
        result["decision"] = "prune" if directory_state == "absent" else "remove"
        result["reason"] = (
            "pool seat is clean, provably inactive, not current, and its tip is "
            "kept or will be pinned before removal"
        )
        return result

    merged = check_merged(
        repo,
        entry.get("branch"),
        bool(entry.get("detached")),
        into,
        deadline=deadline,
    )
    unowned = check_unowned(
        path,
        ledger_dir,
        project_root=project_root,
        ledger_index=ledger_index,
        identity_deadline=identity_deadline,
        gc_worktree_branch=branch,
        **(
            {"process_cwd_census": process_cwd_census}
            if process_cwd_census is not None else {}
        ),
        **(
            {"open_file_census": open_file_census}
            if open_file_census is not None else {}
        ),
    )
    not_current = check_not_current(
        path, current_checkout=current_checkout, current_error=current_error
    )
    clean = (
        check_clean(path, directory_state=directory_state, deadline=deadline)
        if directory_state != "present"
        or all(
            cond["verdict"] == YES
            for cond in (merged, unowned, not_current, integration_tip_condition)
        )
        else _condition(
            UNKNOWN,
            "cleanliness not checked because another removal condition failed",
        )
    )
    conditions = {
        "merged": merged,
        "clean": clean,
        "unowned": unowned,
        "not_current": not_current,
        "integration_tip": integration_tip_condition,
    }
    result["conditions"] = conditions

    blockers = [
        f"{name}: {cond['reason']}"
        for name, cond in conditions.items()
        if cond["verdict"] != YES
    ]
    if blockers:
        result["decision"] = "retain"
        result["reason"] = "; ".join(blockers)
        return result

    result["decision"] = "prune" if directory_state == "absent" else "remove"
    result["reason"] = (
        "all four conditions hold: branch merged into "
        f"{into!r}, worktree clean, no non-terminal dispatch owns the path, "
        "not the current checkout"
    )
    return result


def _hollow_seat_payload_verdict(
    path: Path, *, deadline: float | None
) -> tuple[bool, str]:
    """Check a hollow seat's root entries without asking Git to resolve its parent."""
    # A hollow managed seat may retain only its stale linked-worktree pointer,
    # injected agent notes, and the fallback occupancy lock kept inside the seat.
    expected_files = {
        ".git",
        "CLAUDE.md",
        "QUICK_START.md",
        f".{goalflight_worktree_pool.OCCUPANCY_LOCK_NAME}",
    }
    if _deadline_expired(deadline):
        return False, "hollow seat payload check deadline expired"
    try:
        if not stat.S_ISDIR(path.lstat().st_mode):
            return False, "hollow seat path is not a real directory"
        with os.scandir(path) as children:
            for child in children:
                if _deadline_expired(deadline):
                    return False, "hollow seat payload check deadline expired"
                if child.name not in expected_files or not child.is_file(follow_symlinks=False):
                    return False, f"hollow seat contains payload at {child.path}"
    except OSError as exc:
        return False, f"hollow seat contents could not be inspected ({exc})"
    return True, "hollow seat contains only expected metadata files"


def _read_only_payload_verdict(
    entry: dict[str, Any], *, ledger_dir: Path, deadline: float | None
) -> tuple[bool, str]:
    """Prove payload is archivable without staging files or writing Git state."""
    path = str(entry["path"])
    marked_unusable, marker_error = _unusable_seat_marker_state(Path(path))
    if marker_error is not None:
        return False, marker_error
    if marked_unusable:
        git_state, git_reason = goalflight_worktree_pool._worktree_git_metadata_state(
            Path(path),
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
        if git_state == "unknown":
            return False, git_reason or "marked-seat Git state is unknown"
        if git_state == "unusable":
            return True, "hollow marked seat payload is discarded after failed retirement"
    if not marked_unusable and entry.get("hollow_seat") is True:
        return _hollow_seat_payload_verdict(Path(path), deadline=deadline)
    if _presence(Path(path)) != "present":
        return True, "checkout has no live payload"
    _archive_dir, archive_error = _ignored_archive_directory(Path(path))
    if archive_error is not None:
        return False, archive_error
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0"}
    clean = entry.get("conditions", {}).get("clean", {})
    partial_read_only = bool(
        entry.get("read_only")
        and clean.get("reason", "").startswith("partially populated read-only checkout")
    )
    try:
        # check_clean already checks all untracked files and tracked changes.
        # Adoption can also ask for a payload reason when that check was skipped.
        if clean.get("verdict") != YES:
            changed = _git(
                Path(path), "status", "--porcelain=v2", "--untracked-files=all",
                "--ignore-submodules=none", env=env,
                timeout=_remaining_timeout(deadline), deadline=deadline,
            )
            if changed.returncode != 0:
                return False, "read-only Git status could not verify checkout payload"
            changes = changed.stdout.splitlines()
            if changes and not (
                partial_read_only
                and all(line.startswith("1 .D ") for line in changes)
            ):
                return False, "dirty payload cannot be proven preserved by read-only Git checks"
        difference = _git(
            Path(path), "diff-index", "--quiet", "HEAD", "--",
            env=env, timeout=_remaining_timeout(deadline), deadline=deadline,
        )
        if difference.returncode != 0 and not (
            partial_read_only and difference.returncode == 1
        ):
            return False, "read-only diff-index could not verify checkout payload"
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"read-only Git payload check failed ({exc.__class__.__name__})"

    roots, roots_error = _ignored_payload_roots(Path(path), deadline=deadline)
    if roots_error is not None or roots is None:
        return False, roots_error or "ignored payload listing is unavailable"
    if not roots:
        return True, "checkout payload is clean and has no ignored files"
    total = 0
    try:
        for relative in roots:
            total += _ignored_payload_size(
                Path(path) / relative, limit=_MAX_IGNORED_ARCHIVE_BYTES - total
            )
            if total > _MAX_IGNORED_ARCHIVE_BYTES:
                return False, "ignored payload exceeds 256 MiB"
    except OSError as exc:
        return False, f"ignored payload could not be read ({exc})"
    branch = str(entry.get("branch") or "")
    dispatch_id = next(
        (branch[len(prefix):] for prefix in ("worktree/", "seat/")
         if branch.startswith(prefix)),
        None,
    )
    _record_path, record, record_error = _ignored_archive_record(
        dispatch_id, ledger_dir=ledger_dir
    )
    if record_error is not None or record is None:
        return False, record_error or "ignored payload archive record is unavailable"
    if record.get("worktree_ignored_archive") not in (None, ""):
        return False, "dispatch already references another ignored archive"
    return True, "ignored payload will be archived and verified before removal"


def _head_keep_ref_target_verdict(
    repo: Path, path: str, head: str, *, deadline: float | None
) -> tuple[bool, str, str | None]:
    """Check the deterministic attested-seat ref before apply can create it."""
    try:
        ref = _retirement_head_keep_ref(repo, path)
    except ValueError as exc:
        return False, f"seat is outside the project root ({exc})", None
    existing = _git(
        repo, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}",
        timeout=_remaining_timeout(deadline), deadline=deadline,
    )
    if existing.returncode == 1:
        return True, "head keep-ref target is available", ref
    if existing.returncode != 0:
        return False, "head keep-ref target could not be inspected", ref
    if existing.stdout.strip() != head:
        return False, "head keep ref already pins a different commit", ref
    return True, "head keep ref already pins this commit", ref


def evaluate_seat(
    repo: Path,
    entry: dict[str, Any],
    *,
    into: str,
    ledger_dir: Path,
    main_path: str | None,
    current_checkout: str | None,
    current_error: str | None,
    ledger_index: LedgerIndex,
    keep_ref_batch: dict[str, Any] | None,
    deadline: float | None,
    goalflight_managed_only: bool = False,
    adoption_label: str | None = None,
    retirement_label: str | None = None,
    held_lock=None,
    expected_ownership: dict[str, Any] | None = None,
    expected_activity: dict[str, Any] | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    pending_intent_paths: set[str] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return the single read-only removal decision and private evidence."""
    result = classify(
        repo, entry, into=into, ledger_dir=ledger_dir, main_path=main_path,
        current_checkout=current_checkout, current_error=current_error,
        pool_lock=held_lock, goalflight_managed_only=goalflight_managed_only,
        ledger_index=ledger_index, identity_deadline=deadline,
        allow_pin=True, deadline=deadline, keep_ref_batch=keep_ref_batch,
        process_cwd_census=process_cwd_census,
        open_file_census=open_file_census,
        check_open_files=check_open_files,
        filesystem_hollow_first=adoption_label is not None,
    )
    evidence: dict[str, Any] = {}
    path = str(entry["path"])
    recovery_pending = (
        path in pending_intent_paths if pending_intent_paths is not None
        else _unresolved_adoption_intent(repo.resolve(), Path(path)) is not None
    )
    if recovery_pending:
        result.update(
            decision="recovery_pending",
            outcome="recovery_pending",
            reason=(
                "pending recovery intent: apply will attempt recovery first; "
                "the post-recovery decision is evaluated then"
            ),
        )
        return result, evidence
    pool_seat = result.get("pool_seat", {}).get("verdict") == YES

    if adoption_label and pool_seat:
        condition = result.get("conditions", {}).get("unowned", {})
        owner, owner_failure = _adoption_unknown_owner(
            repo, path, adoption_label, ledger_index, held_lock=held_lock,
            seat_branch=(
                str(entry.get("branch") or "")
                if result.get("hollow_seat") is True else None
            ),
            process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files, deadline=deadline,
        )
        if owner is None:
            result.update(
                decision="retain",
                reason=f"adoption retained: {owner_failure or 'owner evidence is unknown'}",
            )
            return result, evidence
        if condition.get("verdict") != YES and not _adoption_owner_unknown_verdict(
            condition,
            journal_state=owner[3].get("journal_state"),
            missing_journal_census_clear=bool(
                owner[3].get("missing_journal_census_clear")
            ),
        ):
            result.update(
                decision="retain",
                reason="adoption retained: current owner is not unknown "
                f"({condition.get('reason', 'owner condition is not conclusive')})",
            )
            return result, evidence

        head = str(entry.get("head") or "")
        attestation = {
            "kind": "adopted", "label": adoption_label,
            "dispatch_id": owner[0], "pid": owner[1],
            "ownership": owner[3], "head": head,
            "hollow_seat": result.get("hollow_seat") is True,
            "branch": str(entry.get("branch") or ""),
        }
        result = classify(
            repo, entry, into=into, ledger_dir=ledger_dir, main_path=main_path,
            current_checkout=current_checkout, current_error=current_error,
            pool_lock=held_lock, goalflight_managed_only=goalflight_managed_only,
            ledger_index=ledger_index, identity_deadline=deadline,
            allow_pin=True, deadline=deadline, keep_ref_batch=keep_ref_batch,
            process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files,
            ownership_override={path: attestation},
            filesystem_hollow_first=adoption_label is not None,
        )
        if result.get("decision") not in {"remove", "prune"}:
            if result.get("hollow_seat") is True:
                payload_ok, payload_reason = _hollow_seat_payload_verdict(
                    Path(path), deadline=deadline
                )
            else:
                payload_ok, payload_reason = _read_only_payload_verdict(
                    result, ledger_dir=ledger_dir, deadline=deadline
                )
            if not payload_ok:
                result["reason"] = f"adoption retained: {payload_reason}"
                return result, evidence
            result["reason"] = f"adoption retained: {result.get('reason') or 'safety check failed'}"
            return result, evidence

        hollow_seat = result.get("hollow_seat") is True
        activity: dict[str, Any] | None = None
        hollow_payload: tuple[bool, str] | None = None
        if hollow_seat:
            hollow_payload = _hollow_seat_payload_verdict(
                Path(path), deadline=deadline
            )
            if not hollow_payload[0]:
                result.update(
                    decision="retain",
                    reason=f"adoption retained: {hollow_payload[1]}",
                )
                return result, evidence
        else:
            try:
                activity = _worktree_activity_snapshot(path, deadline=deadline)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                result.update(decision="retain", reason=f"adoption retained: seat activity is unknown ({exc})")
                return result, evidence
            if expected_activity is not None and not _same_activity_snapshot(
                expected_activity, activity
            ):
                result.update(decision="retain", reason="adoption retained: seat activity changed since selection")
                return result, evidence
            idle, idle_reason = _adoption_idle(
                path, deadline=deadline, activity_snapshot=activity
            )
            if not idle:
                result.update(decision="retain", reason=f"adoption retained: {idle_reason}")
                return result, evidence
        clear, census_reason = _adoption_seat_census_clear(
            path, process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files, deadline=deadline,
        )
        if not clear:
            result.update(decision="retain", reason=f"adoption retained: {census_reason}")
            return result, evidence
        if hollow_payload is None:
            payload_ok, payload_reason = _read_only_payload_verdict(
                result, ledger_dir=ledger_dir, deadline=deadline
            )
            if not payload_ok:
                result.update(decision="retain", reason=f"adoption retained: {payload_reason}")
                return result, evidence
            if payload_reason == "ignored payload will be archived and verified before removal":
                result.setdefault("conditions", {})["preserved"] = _condition(
                    YES, payload_reason
                )
        head_ok, head_reason, head_ref = _head_keep_ref_target_verdict(
            repo, path, head, deadline=deadline
        )
        if not head_ok:
            result.update(decision="retain", reason=f"adoption retained: {head_reason}")
            return result, evidence
        if expected_ownership is not None and expected_ownership != owner[3]:
            result.update(decision="retain", reason="adoption retained: owner identity changed since selection")
            return result, evidence
        sparse_checkout_enabled = False
        if not hollow_seat:
            try:
                precheck = goalflight_worktree_pool._precheck_quarantine_worktree(
                    Path(path), seat_name=Path(path).name,
                    timeout=_remaining_timeout(deadline),
                )
            except (OSError, ValueError, subprocess.SubprocessError,
                    goalflight_worktree_pool.WorktreeSeatError) as exc:
                result.update(decision="retain", reason=f"adoption retained: read-only payload precheck failed ({exc})")
                return result, evidence
            partial_read_only = bool(
                result.get("read_only")
                and result.get("conditions", {}).get("clean", {}).get("reason", "")
                .startswith("partially populated read-only checkout")
            )
            if precheck[1] and not partial_read_only:
                result.update(
                    decision="retain",
                    reason="adoption retained: dirty payload cannot be proven preserved by read-only Git checks",
                )
                return result, evidence
            sparse_checkout_enabled = bool(precheck[3])
        evidence.update(
            kind="adopted", owner=owner, ownership=owner[3],
            attestation=attestation, activity_snapshot=activity,
            head=head, head_ref=head_ref,
            sparse_checkout_enabled=sparse_checkout_enabled,
        )
        result.update(
            decision="remove",
            reason="adopted owner-unknown seat after read-only owner, idle, payload, and census checks",
            would_adopt=True,
        )
    elif retirement_label and pool_seat:
        condition = result.get("conditions", {}).get("unowned", {})
        if condition.get("verdict") == UNKNOWN:
            result.update(
                decision="retain",
                reason=f"retirement retained: ownership verdict unknown ({condition.get('reason', 'no reason')})",
            )
            return result, evidence
        dispatch_id = _retirement_unknown_owners(
            repo, path, retirement_label, ledger_index, held_lock=held_lock,
            deadline=deadline,
        )
        if dispatch_id is None:
            result.update(
                decision="retain",
                reason="retirement retained: owner records include another, live, unexpired, or unreadable owner",
            )
            return result, evidence
        try:
            ownership = _retirement_owner_snapshot(repo, path, dispatch_id, ledger_index)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            result.update(decision="retain", reason=f"retirement retained: owner snapshot is unknown ({exc})")
            return result, evidence
        attestation = {
            "kind": "retired", "label": retirement_label,
            "dispatch_id": dispatch_id, "pid": ownership.get("lock_pid"),
            "ownership": ownership, "head": str(entry.get("head") or ""),
        }
        result = classify(
            repo, entry, into=into, ledger_dir=ledger_dir, main_path=main_path,
            current_checkout=current_checkout, current_error=current_error,
            pool_lock=held_lock, goalflight_managed_only=goalflight_managed_only,
            ledger_index=ledger_index, identity_deadline=deadline,
            allow_pin=True, deadline=deadline, keep_ref_batch=keep_ref_batch,
            process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files,
            ownership_override={path: attestation},
        )
        if result.get("decision") not in {"remove", "prune"}:
            result["reason"] = f"retirement retained: {result.get('reason') or 'safety check failed'}"
            return result, evidence
        clear, census_reason = _adoption_seat_census_clear(
            path, process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
            check_open_files=check_open_files, deadline=deadline,
        )
        if not clear:
            result.update(decision="retain", reason=f"retirement retained: {census_reason}")
            return result, evidence
        payload_ok, payload_reason = _read_only_payload_verdict(
            result, ledger_dir=ledger_dir, deadline=deadline
        )
        if not payload_ok:
            result.update(decision="retain", reason=f"retirement retained: {payload_reason}")
            return result, evidence
        if payload_reason == "ignored payload will be archived and verified before removal":
            result.setdefault("conditions", {})["preserved"] = _condition(
                YES, payload_reason
            )
        head_ok, head_reason, head_ref = _head_keep_ref_target_verdict(
            repo, path, str(entry.get("head") or ""), deadline=deadline
        )
        if not head_ok:
            result.update(decision="retain", reason=f"retirement retained: {head_reason}")
            return result, evidence
        if expected_ownership is not None and expected_ownership != ownership:
            result.update(decision="retain", reason="retirement retained: owner identity changed since selection")
            return result, evidence
        try:
            precheck = goalflight_worktree_pool._precheck_quarantine_worktree(
                Path(path), seat_name=Path(path).name,
                timeout=_remaining_timeout(deadline),
            )
        except (OSError, ValueError, subprocess.SubprocessError,
                goalflight_worktree_pool.WorktreeSeatError) as exc:
            result.update(decision="retain", reason=f"retirement retained: read-only payload precheck failed ({exc})")
            return result, evidence
        partial_read_only = bool(
            result.get("read_only")
            and result.get("conditions", {}).get("clean", {}).get("reason", "")
            .startswith("partially populated read-only checkout")
        )
        if precheck[1] and not partial_read_only:
            result.update(
                decision="retain",
                reason="retirement retained: dirty payload cannot be proven preserved by read-only Git checks",
            )
            return result, evidence
        evidence.update(
            kind="retired", dispatch_id=dispatch_id,
            ownership=ownership, attestation=attestation,
            head=str(entry.get("head") or ""), head_ref=head_ref,
            sparse_checkout_enabled=bool(precheck[3]),
        )
        result.update(
            decision="remove",
            reason="retired unknown owner after read-only owner, payload, and census checks",
        )
    elif result.get("decision") in {"remove", "prune"}:
        payload_ok, payload_reason = _read_only_payload_verdict(
            result, ledger_dir=ledger_dir, deadline=deadline
        )
        if not payload_ok:
            result.update(decision="retain", reason=payload_reason)
        elif payload_reason == "ignored payload will be archived and verified before removal":
            result.setdefault("conditions", {})["preserved"] = _condition(
                YES, payload_reason
            )
    if result.get("decision") in {"remove", "prune"} and _deadline_expired(deadline):
        result.update(
            decision="retain", reason="classification deadline expired; retaining checkout"
        )
    return result, evidence


# --------------------------------------------------------------------------
# Removal


def _occupancy_lock_path(
    repo: Path, path: str, *, deadline: float | None = None,
    hollow_seat: bool = False,
) -> Path | None:
    """Occupancy lock for a listed worktree, even after its directory is gone.

    None means the checkout was inspected and has no occupancy lock. An
    inspection error is raised so removal cannot leave the registration behind.
    """
    checkout = Path(path)
    state = _presence(checkout)
    if state == "unknown":
        raise OSError(
            errno.EIO,
            f"occupancy lock path could not be inspected: {checkout}",
        )
    if state == "present":
        marked_unusable, marker_error = _unusable_seat_marker_state(checkout)
        if marker_error is not None:
            raise OSError(errno.EIO, marker_error)
        if hollow_seat:
            git_state, git_reason = "unusable", None
        else:
            git_state, git_reason = goalflight_worktree_pool._worktree_git_metadata_state(
                checkout,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
        if git_state == "unknown" and not marked_unusable:
            raise OSError(errno.EIO, git_reason or "worktree Git state is unknown")
        if git_state == "usable":
            try:
                return goalflight_worktree_pool.worktree_path_lock_path(checkout)
            except goalflight_worktree_pool.WorktreeSeatError as exc:
                raise OSError(
                    errno.EIO,
                    f"occupancy lock path could not be inspected: {exc}",
                ) from exc
    if _deadline_expired(deadline):
        raise OSError(
            errno.ETIMEDOUT,
            "occupancy lock path could not be inspected: deadline expired",
        )
    try:
        common = goalflight_worktree_pool._git_common_dir(
            repo, timeout=_remaining_timeout(deadline), deadline=deadline
        )
    except goalflight_worktree_pool.WorktreeSeatError as exc:
        raise OSError(
            errno.EIO,
            f"occupancy lock path could not be inspected: {exc}",
        ) from exc
    admin_root = common / "worktrees"
    try:
        children = list(admin_root.iterdir())
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise OSError(
            errno.EIO,
            f"occupancy lock path could not be inspected: {admin_root}: {exc}",
        ) from exc
    git_file = str(checkout / ".git")
    for child in children:
        gitdir = child / "gitdir"
        try:
            recorded = gitdir.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            continue
        except (OSError, UnicodeError) as exc:
            raise OSError(
                errno.EIO,
                f"occupancy lock path could not be inspected: {gitdir}: {exc}",
            ) from exc
        if _same_path(recorded, git_file):
            return child / goalflight_worktree_pool.OCCUPANCY_LOCK_NAME
    return None


def _drop_occupancy_registration_before_removal(
    repo: Path,
    lock_path: Path | None,
    *,
    deadline: float | None,
) -> int | None:
    """Drop the occupancy registration before git deletes the checkout.

    Returns a fd to hold across the git command when the lock file is still
    present. The caller closes it after removal. Raises when the registration
    cannot be dropped safely; the checkout must stay listed.
    """
    if lock_path is None:
        return None
    if _deadline_expired(deadline):
        raise OSError(
            errno.ETIMEDOUT,
            "occupancy lock registration was not removed: deadline expired",
        )
    registry_root = goalflight_worktree_pool._git_common_dir(
        repo, timeout=_remaining_timeout(deadline), deadline=deadline
    )
    return goalflight_worktree_pool._release_registered_occupancy_for_removal(
        lock_path,
        registry_root=registry_root,
        deadline=deadline,
    )


def _worktree_admin_entry(repo: Path, checkout: Path) -> tuple[str, Path]:
    """Return the validated Git admin id and path referenced by a linked checkout."""
    marker = checkout / ".git"
    text = marker.read_text(encoding="utf-8")
    pointer = next(
        (line.split(":", 1)[1].strip() for line in text.splitlines()
         if line.lower().startswith("gitdir:")),
        None,
    )
    if not pointer:
        raise OSError(f"worktree gitdir pointer is unavailable: {marker}")
    admin = Path(pointer)
    if not admin.is_absolute():
        admin = checkout / admin
    common = goalflight_worktree_pool._git_common_dir(repo)
    admin_root = common / "worktrees"
    if admin.is_symlink():
        raise OSError(f"worktree admin entry is a symlink: {admin}")
    resolved_admin = admin.resolve(strict=True)
    if resolved_admin.parent != admin_root.resolve(strict=True):
        raise OSError(f"worktree admin entry is outside {admin_root}")
    return admin.name, resolved_admin


def _rename_exclusive(source: Path, destination: Path) -> None:
    """Atomically rename without replacing or nesting an existing destination."""
    if source.parent != destination.parent:
        raise OSError(errno.EXDEV, "quarantine rename must stay in one directory")
    try:
        renameatx_np = ctypes.CDLL(
            "/usr/lib/libSystem.B.dylib", use_errno=True
        ).renameatx_np
    except (AttributeError, OSError) as exc:
        raise OSError(errno.ENOTSUP, "exclusive rename is unavailable") from exc
    renameatx_np.argtypes = (
        ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
    )
    renameatx_np.restype = ctypes.c_int
    # Darwin's AT_FDCWD and RENAME_EXCL values.
    if renameatx_np(-2, os.fsencode(source), -2, os.fsencode(destination), 0x00000004) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(destination))


def _unlock_retirement_admin(admin: Path) -> None:
    """Remove only this retirement lock marker after the checkout is restored."""
    locked = admin / "locked"
    try:
        reason = locked.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return
    if reason != "goalflight-retiring":
        raise OSError(f"worktree lock reason changed: {admin}")
    locked.unlink()


def _remove_worktree_admin_entry_by_id(
    repo: Path, admin_id: str, checkout: Path
) -> None:
    """Unlock and remove exactly one admin entry after its checkout is deleted."""
    common = goalflight_worktree_pool._git_common_dir(repo)
    admin_root = common / "worktrees"
    admin = admin_root / admin_id
    if admin.is_symlink() or admin.resolve(strict=True).parent != admin_root.resolve(strict=True):
        raise OSError(f"worktree admin entry changed: {admin}")
    backlink = (admin / "gitdir").read_text(encoding="utf-8").strip()
    if not _same_path(backlink, str(checkout / ".git")):
        raise OSError(f"worktree admin backlink changed: {admin}")
    _unlock_retirement_admin(admin)
    shutil.rmtree(admin)


def _activity_file_snapshot(
    path: Path, *, content: bool, head_ref: str | None = None
) -> dict[str, Any]:
    try:
        digest = hashlib.sha256()
        contains_head_ref = False
        if content:
            with path.open("rb") as handle:
                before = os.fstat(handle.fileno())
                pending = b""
                while chunk := handle.read(1024 * 1024):
                    digest.update(chunk)
                    if head_ref is not None:
                        lines = (pending + chunk).split(b"\n")
                        pending = lines.pop()
                        target = head_ref.encode("utf-8")
                        contains_head_ref = contains_head_ref or any(
                            line.split()[-1:] == [target]
                            for line in lines
                            if line and not line.startswith((b"#", b"^"))
                        )
                after = os.fstat(handle.fileno())
                if head_ref is not None and pending:
                    contains_head_ref = contains_head_ref or (
                        pending.split()[-1:] == [head_ref.encode("utf-8")]
                        and not pending.startswith((b"#", b"^"))
                    )
        else:
            after = path.stat()
        if content:
            signature_before = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
            signature_after = (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
        else:
            signature_before = signature_after = (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
            )
        if signature_before != signature_after:
            raise OSError(f"activity file changed while reading: {path}")
        result = {
            "path": str(path), "present": True,
            "dev": int(after.st_dev), "ino": int(after.st_ino),
            "size": int(after.st_size), "mtime_ns": int(after.st_mtime_ns),
            "sha256": digest.hexdigest() if content else None,
        }
        if head_ref is not None:
            result["contains_head_ref"] = contains_head_ref
        return result
    except FileNotFoundError:
        return {"path": str(path), "present": False}


def _same_activity_snapshot(expected: dict[str, Any], current: dict[str, Any]) -> bool:
    """Compare activity evidence while allowing the root's quarantine rename."""
    if expected.get("head_ref") != current.get("head_ref"):
        return False
    for key in ("root", "index", "head", "loose_ref", "packed_refs"):
        left, right = expected.get(key), current.get(key)
        if not isinstance(left, dict) or not isinstance(right, dict):
            return False
        if left.get("present") != right.get("present"):
            return False
        if left.get("present"):
            if any(left.get(field) != right.get(field) for field in ("dev", "ino", "size", "mtime_ns", "sha256")):
                return False
    return True


def _worktree_activity_snapshot(
    path: str, *, deadline: float | None = None
) -> dict[str, Any]:
    """Capture exact HEAD/index/ref activity evidence, including loose-ref absence."""
    def git_path(*args: str) -> Path:
        proc = _adoption_idle_git(path, *args, deadline=deadline)
        if proc.returncode:
            raise OSError(f"could not resolve activity path: {' '.join(args)}")
        value = Path(proc.stdout.strip())
        return value if value.is_absolute() else Path(path) / value

    index = git_path("rev-parse", "--git-path", "index")
    head = git_path("rev-parse", "--git-path", "HEAD")
    packed = git_path("rev-parse", "--git-path", "packed-refs")
    symbolic = _adoption_idle_git(path, "symbolic-ref", "-q", "HEAD", deadline=deadline)
    if symbolic.returncode not in (0, 1):
        raise OSError("symbolic HEAD could not be inspected")
    head_ref = symbolic.stdout.strip() if symbolic.returncode == 0 else None
    loose_ref = (
        git_path("rev-parse", "--git-path", head_ref)
        if head_ref
        else None
    )
    return {
        "root": _activity_file_snapshot(Path(path), content=False),
        "index": _activity_file_snapshot(index, content=True),
        "head": _activity_file_snapshot(head, content=True),
        "loose_ref": (
            _activity_file_snapshot(loose_ref, content=True)
            if loose_ref is not None
            else {"path": None, "present": False}
        ),
        "packed_refs": _activity_file_snapshot(
            packed, content=True, head_ref=head_ref
        ),
        "head_ref": head_ref,
    }


def _verify_quarantine_payload(
    path: Path,
    *,
    expected_commit: str,
    ignored_roots: list[str],
    ignored_manifest: tuple[tuple[object, ...], ...],
    sparse_checkout_enabled: bool,
    partial_read_only: bool = False,
    deadline: float | None = None,
) -> tuple[bool, str]:
    try:
        if partial_read_only:
            clean = check_clean(
                str(path), directory_state="present", read_only=True, deadline=deadline
            )
            if clean["verdict"] != YES or not clean["reason"].startswith(
                "partially populated read-only checkout"
            ):
                return False, f"partial read-only payload changed ({clean['reason']})"
        else:
            current_tree = _retirement_worktree_tree(
                path, sparse_checkout_enabled=sparse_checkout_enabled
            )
            pinned_tree = _git(
                path, "rev-parse", f"{expected_commit}^{{tree}}", deadline=deadline
            )
            if pinned_tree.returncode or current_tree != pinned_tree.stdout.strip():
                return False, "worktree differs from exact quarantine snapshot"
        fresh_roots, roots_error = _ignored_payload_roots(path, deadline=deadline)
        if roots_error is not None or fresh_roots is None:
            return False, roots_error or "ignored payload listing is unavailable"
        if sorted(fresh_roots) != sorted(ignored_roots):
            return False, "ignored payload paths differ from archived snapshot"
        if _ignored_manifest_from_worktree(path, fresh_roots) != ignored_manifest:
            return False, "ignored payload content differs from archived snapshot"
        return True, ""
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return False, f"quarantined payload is unreadable ({exc})"


def _quarantine_remove(
    repo: Path,
    source: Path,
    quarantine: Path,
    *,
    admin_id: str | None,
    admin_dir: Path | None,
    expected_commit: str,
    ignored_roots: list[str],
    ignored_manifest: tuple[tuple[object, ...], ...],
    sparse_checkout_enabled: bool,
    partial_read_only: bool = False,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    open_file_census: Callable[[Path], bool | None] | None,
    deadline: float | None,
) -> tuple[bool, str, bool]:
    """Quarantine, census, verify the complete payload, then remove it."""
    marker_preexisting = False
    if admin_dir is not None:
        marker = admin_dir / "locked"
        marker_presence = _presence(marker)
        if marker_presence == "unknown":
            return False, "could not inspect existing Git worktree lock marker", False
        marker_preexisting = marker_presence == "present"
        locked = _git(
            repo, "worktree", "lock", "--reason", "goalflight-retiring", str(source),
            timeout=_remaining_timeout(deadline), deadline=deadline,
        )
        if locked.returncode != 0:
            return False, f"could not lock checkout for quarantine ({locked.stderr.strip()})", False

    error: str | None = None
    moved = False
    removal_started = False
    try:
        _rename_exclusive(source, quarantine)
        moved = True
        clear, census_reason = _adoption_seat_census_clear(
            str(quarantine), process_cwd_census=process_cwd_census,
            open_file_census=open_file_census, deadline=deadline,
        )
        if not clear:
            error = f"quarantined checkout is in use ({census_reason})"
        else:
            payload_ok, payload_reason = _verify_quarantine_payload(
                quarantine, expected_commit=expected_commit,
                ignored_roots=ignored_roots, ignored_manifest=ignored_manifest,
                sparse_checkout_enabled=sparse_checkout_enabled,
                partial_read_only=partial_read_only, deadline=deadline,
            )
            if not payload_ok:
                error = payload_reason
            else:
                removal_started = True
                shutil.rmtree(quarantine)
                moved = False
                if admin_id is not None:
                    _remove_worktree_admin_entry_by_id(repo, admin_id, source)
                return True, "", False
    except (OSError, subprocess.SubprocessError) as exc:
        if moved and removal_started:
            return False, f"quarantine removal failed after rmtree began ({exc})", True
        error = f"quarantined checkout could not be removed ({exc})"

    if moved and _presence(quarantine) == "present" and _presence(source) == "absent":
        try:
            _rename_exclusive(quarantine, source)
        except OSError as exc:
            return False, f"{error}; restore_blocked at {quarantine} ({exc})", not marker_preexisting
        if admin_dir is not None and not marker_preexisting:
            with contextlib.suppress(OSError):
                _unlock_retirement_admin(admin_dir)
    return False, error or "quarantined checkout could not be verified", False


def _restore_retirement_registration(
    repo: Path,
    occupancy_lock: Path | None,
    keepalive: int,
    entry: dict[str, Any],
    deadline: float | None,
) -> bool:
    try:
        registry_root = goalflight_worktree_pool._git_common_dir(
            repo, timeout=_remaining_timeout(deadline), deadline=deadline
        )
        goalflight_worktree_pool._adopt_exclusive_lock(
            occupancy_lock, keepalive, registry_root=registry_root, deadline=deadline
        )
        return True
    except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
        entry["outcome"] = "failed"
        detail = f"occupancy registration dropped; checkout retained and must be re-registered: {exc}"
        entry["error"] = f"{entry['error']}; {detail}" if entry.get("error") else detail
        return False


def _remove_named_checkout_admin(
    repo: Path, path: str, *, deadline: float | None = None
) -> tuple[bool, str]:
    """Remove the admin directory that names ``path``, and nothing else."""
    if _deadline_expired(deadline):
        return False, "admin dir removal deadline expired; retaining checkout"
    try:
        removed = goalflight_worktree_pool._remove_admin_dirs_naming_checkout(
            repo,
            Path(path),
            timeout=_remaining_timeout(deadline),
        )
    except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
        return False, str(exc)
    if not removed:
        return False, (
            f"no admin dir with a readable gitdir names missing checkout {path}"
        )
    return True, ""


def _remove_unusable_seat(
    repo: Path, path: str, *, deadline: float, hollow_seat: bool = False
) -> tuple[bool, str]:
    """Remove a marked or hollow seat, clearing its marker only after pruning."""
    checkout = Path(path)
    marker = goalflight_worktree_pool._worktree_seat_unusable_path(checkout)
    marked, marker_error = _unusable_seat_marker_state(checkout)
    if marker_error is not None:
        return False, marker_error
    state = _presence(checkout)
    if state == "unknown":
        return False, "unusable seat directory could not be inspected"
    if state == "present":
        if checkout.is_symlink() or not checkout.is_dir():
            return False, "unusable seat path is not a real directory"
        if hollow_seat and not marked:
            payload_ok, payload_reason = _hollow_seat_payload_verdict(
                checkout, deadline=deadline
            )
            if not payload_ok:
                return False, payload_reason
        elif not hollow_seat:
            git_state, git_reason = goalflight_worktree_pool._worktree_git_metadata_state(
                checkout,
                timeout=_remaining_timeout(deadline),
                deadline=deadline,
            )
            if git_state == "unknown":
                return False, git_reason or "unusable seat Git state is unknown"
            if not marked and git_state != "unusable":
                return False, "seat became usable before hollow-seat repair"
        try:
            result = goalflight_subprocess.run_with_deadline(
                [
                    sys.executable,
                    "-c",
                    "import shutil, sys; shutil.rmtree(sys.argv[1])",
                    str(checkout),
                ],
                deadline=deadline,
                timeout=_remaining_timeout(deadline),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
                kill_process_group_on_failure=True,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return False, f"unusable seat directory removal failed ({exc})"
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()
            return False, detail or "unusable seat directory removal failed"
    if _presence(checkout) != "absent":
        return False, "unusable seat directory remains after removal"

    removed, detail = _remove_named_checkout_admin(repo, path, deadline=deadline)
    listed, list_error = list_worktrees(repo, deadline=deadline)
    if list_error is not None:
        return False, f"worktree registration could not be verified ({list_error})"
    if any(_same_path(item["path"], path) for item in listed):
        return False, detail or "worktree registration remains after removal"
    if not removed and detail and "no admin dir" not in detail:
        return False, detail

    if marked:
        try:
            marker.unlink()
            goalflight_worktree_pool._fsync_directory(marker.parent)
        except FileNotFoundError:
            pass
        except OSError as exc:
            return False, f"could not clear unusable-seat marker ({exc})"
    return True, ""


def _pending_adoption_intents(repo: Path) -> list[dict[str, Any]]:
    """Read all durable adoption/retirement intents that lack an outcome."""
    log_path = Path.home() / ".goal-flight" / "dispatch-retention.log"
    try:
        lines = log_path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    except (OSError, UnicodeError):
        return []
    pending: dict[str, dict[str, Any]] = {}
    for line in lines:
        words = line.split()
        if not words:
            continue
        record_type = words[0]
        if record_type.startswith("repo="):
            fields = dict(word.split("=", 1) for word in words if "=" in word)
            try:
                fields["repo"] = _decode_audit_path_token(fields.get("repo", ""))
                fields["seat"] = _decode_audit_path_token(fields.get("seat", ""))
                fields["retirement_path"] = _decode_audit_path_token(
                    fields.get("retirement_path", "")
                )
            except (ValueError, UnicodeError):
                continue
            if (
                fields.get("repo") == str(repo)
                and fields.get("result") in {"removed", "pruned", "restored"}
            ):
                pending.pop(str(fields.get("seat") or ""), None)
            continue
        if record_type not in {
            "adoption_intent", "adoption_outcome", "retirement_intent",
            "retirement_outcome", "adoption_restore_blocked",
            "retirement_restore_blocked",
        }:
            continue
        fields = dict(
            word.split("=", 1) for word in words[1:] if "=" in word
        )
        for key in ("repo", "seat", "retirement_path"):
            value = fields.get(key)
            if isinstance(value, str) and value.startswith("b64:"):
                try:
                    fields[key] = _decode_audit_path_token(value)
                except (ValueError, UnicodeError):
                    fields[key] = ""
        if fields.get("repo") != str(repo) or not fields.get("seat"):
            continue
        seat_key = str(fields["seat"])
        if record_type.endswith("intent"):
            ownership: Any = None
            if fields.get("ownership") not in (None, "-"):
                try:
                    encoded = fields["ownership"]
                    try:
                        ownership = json.loads(
                            base64.urlsafe_b64decode(encoded.encode("ascii"))
                        )
                    except (ValueError, UnicodeError):
                        # Read intents written before ownership was encoded.
                        ownership = json.loads(encoded)
                except (ValueError, UnicodeError, json.JSONDecodeError):
                    continue
            recovery: Any = None
            if fields.get("recovery") not in (None, "-"):
                try:
                    recovery = json.loads(
                        base64.urlsafe_b64decode(fields["recovery"].encode("ascii"))
                    )
                except (ValueError, UnicodeError, json.JSONDecodeError):
                    continue
            dispatch_id = fields.get("dispatch_id") or fields.get("owner_dispatch_id")
            if fields.get("label") and dispatch_id:
                pending[seat_key] = {
                    "repo": fields["repo"], "seat": seat_key,
                    "label": fields["label"],
                    "dispatch_id": dispatch_id,
                    "pid": fields.get("pid") or fields.get("owner_pid"),
                    "start_token": fields.get("start_token") or fields.get("owner_start_token"),
                    "ownership": ownership,
                    "retirement_path": fields.get("retirement_path"),
                    "recovery": recovery,
                    "record_type": record_type,
                }
        elif record_type.endswith("restore_blocked"):
            if seat_key in pending and pending[seat_key].get("dispatch_id") == fields.get("dispatch_id"):
                pending[seat_key]["restore_blocked"] = fields.get("reason", "true")
        else:
            current = pending.get(seat_key)
            matching_outcome = (
                current is not None
                and current.get("dispatch_id") == fields.get("dispatch_id")
            )
            if matching_outcome and fields.get("result") in {"removed", "pruned", "restored"}:
                pending.pop(seat_key, None)
            elif matching_outcome and fields.get("result") == "retained":
                seat_path = Path(seat_key)
                quarantine_path = current.get("retirement_path")
                try:
                    quarantine = Path(str(quarantine_path))
                    managed_root = (repo.resolve() / "worktrees").resolve()
                    seat_parent = seat_path.parent.resolve(strict=True)
                    quarantine_parent = quarantine.parent.resolve(strict=True)
                    valid_quarantine = (
                        bool(quarantine_path)
                        and quarantine_path != "-"
                        and seat_path.is_absolute()
                        and quarantine.is_absolute()
                        and seat_parent == quarantine_parent
                        and (seat_parent == managed_root or managed_root in seat_parent.parents)
                        and goalflight_worktree_pool.pool_seat_name(seat_path.name) is not None
                        and quarantine.name.startswith(f".retiring-{seat_path.name}-")
                    )
                except (OSError, RuntimeError, ValueError):
                    valid_quarantine = False
                if valid_quarantine and (
                    _presence(seat_path) == "present"
                    and _presence(quarantine) == "absent"
                ):
                    # A retained outcome is terminal only after the checkout is back at its seat.
                    pending.pop(seat_key, None)
    return list(pending.values())


def _unresolved_adoption_intent(repo: Path, seat: Path) -> dict[str, Any] | None:
    """Find one adoption or retirement intent not followed by an outcome."""
    wanted = str(seat)
    return next(
        (intent for intent in reversed(_pending_adoption_intents(repo))
         if intent.get("seat") == wanted or intent.get("retirement_path") == wanted),
        None,
    )


def _pending_intent_seats(repo: Path) -> set[str]:
    return {
        str(intent.get("seat"))
        for intent in _pending_adoption_intents(repo.resolve())
        if intent.get("seat")
    }


def _pending_intent_paths(repo: Path) -> set[str]:
    return {
        path
        for intent in _pending_adoption_intents(repo)
        for path in (intent.get("seat"), intent.get("retirement_path"))
        if isinstance(path, str) and path
    }


def _recovery_ownership_matches(
    repo: Path,
    seat: Path,
    intent: dict[str, Any],
    held_lock,
    *,
    ledger_path: Path | None = None,
    journal_connection: sqlite3.Connection,
) -> bool:
    """Compare an interrupted action with its durable full owner snapshot."""
    expected = intent.get("ownership")
    dispatch_id = str(intent.get("dispatch_id") or "")
    if not dispatch_id or not isinstance(expected, dict):
        return False
    project_root = goalflight_task.resolve_project_root_for_read(str(repo))
    if project_root is None:
        return False
    owner_ids = {dispatch_id}
    owner_ids.update(
        str(item.get("dispatch_id") or "")
        for key in ("named_owners", "ledger_owners")
        for item in expected.get(key, [])
        if isinstance(item, dict)
    )
    owner_ids.discard("")
    ledger_index = ledger_index_for_dir(goalflight_ledger.runs_dir(create=False))
    owner_path = str(ledger_path or seat)
    current_rows = [
        record for record in ledger_index.records
        if _record_cwd_matches(record, owner_path, ledger_index=ledger_index)
    ]
    expected_rows = expected.get("ledger_owners", [])
    current_owners = [
        {
            "dispatch_id": str(record.get("dispatch_id") or ""),
            "states": sorted(_record_states(record)),
            "worker_identity": record.get("worker_identity"),
            "worker_pid": record.get("worker_pid"),
            "controller_label": record.get("controller_label"),
        }
        for record in current_rows
    ]
    if sorted(current_owners, key=lambda value: value["dispatch_id"]) != sorted(
        expected_rows, key=lambda value: value.get("dispatch_id", "")
    ):
        return False
    archive_root = goalflight_ledger.runs_archive_dir(create=False)
    archive_months = []
    if goalflight_fs.path_presence(archive_root) == "present":
        archive_months = sorted(os.listdir(archive_root), reverse=True)
    ledger_paths: dict[str, tuple[Path, ...]] = {}
    for owner_id in owner_ids:
        paths = [goalflight_ledger.record_path(owner_id, create=False)]
        filename = f"{goalflight_compat.safe_dispatch_filename(owner_id)}.json"
        for month in archive_months:
            candidate = archive_root / month / filename
            if goalflight_fs.path_presence(candidate) == "present":
                paths.append(candidate)
                break
        ledger_paths[owner_id] = tuple(paths)
    journal_connection.row_factory = sqlite3.Row
    current = _final_owner_snapshot(
        project_root,
        owner_path,
        {
            "kind": "adopted" if intent.get("record_type") == "adoption_intent" else "retired",
            "label": intent.get("label"),
            "ownership": expected,
        },
        held_lock=held_lock,
        journal_connection=journal_connection,
        ledger_paths=ledger_paths,
    )
    return current == expected


def _recovery_journal_reservation(repo: Path, deadline: float) -> sqlite3.Connection:
    """Reserve the journal while recovery compares ownership and registers."""
    project_root = goalflight_task.resolve_project_root_for_read(str(repo))
    if project_root is None:
        raise OSError("project journal root is unavailable")
    journal_path = goalflight_journal._resolve_journal_path_for_resolved_root(project_root)
    remaining = _remaining_timeout(deadline)
    if remaining is None or remaining <= 0:
        raise TimeoutError("journal reservation deadline expired")
    connection = sqlite3.connect(journal_path, timeout=remaining)
    try:
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {max(1, int(remaining * 1000))}")
        connection.execute("BEGIN IMMEDIATE")
        return connection
    except Exception:
        connection.close()
        raise


def _record_restore_blocked(
    repo: Path, original: Path, retired: Path, intent: dict[str, Any], reason: str
) -> None:
    family = "adoption" if str(intent.get("record_type", "")).startswith("adoption_") else "retirement"
    _append_adoption_audit(
        Path.home() / ".goal-flight" / "dispatch-retention.log",
        record_type=f"{family}_restore_blocked",
        fields={
            "repo": str(repo.resolve()), "label": intent.get("label") or "-",
            "seat": str(original), "dispatch_id": intent.get("dispatch_id") or "-",
            "retirement_path": str(retired), "reason": reason,
        },
    )


def _record_recovery_restored(repo: Path, intent: dict[str, Any]) -> None:
    """Close a recovered intent only after the seat is registered and unlocked."""
    family = (
        "adoption"
        if str(intent.get("record_type", "")).startswith("adoption_")
        else "retirement"
    )
    _append_adoption_audit(
        Path.home() / ".goal-flight" / "dispatch-retention.log",
        record_type=f"{family}_outcome",
        fields={
            "repo": str(repo.resolve()),
            "seat": str(intent.get("seat") or ""),
            "dispatch_id": str(intent.get("dispatch_id") or "-"),
            "result": "restored",
        },
    )


def _restore_interrupted_retirements(
    repo: Path, *, deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    only_paths: set[str] | None = None,
) -> list[str]:
    """Move interrupted quarantine checkouts back to their original seat paths."""
    if deadline is None:
        deadline = time.monotonic() + goalflight_worktree_pool.READ_ONLY_REAP_TIMEOUT_S
    listed, error = list_worktrees(repo, deadline=deadline)
    if error is not None:
        listed = []
    if only_paths is not None:
        listed = [item for item in listed if _resolve(item["path"]) in only_paths]
        only_paths = {_resolve(item["path"]) for item in listed}
    managed_root = (repo / "worktrees").resolve()
    results: list[str] = (
        [f"could not inspect unregistered adoption seats ({error})"]
        if error is not None else []
    )
    # Recovery is driven by durable intent paths. A locked checkout may be
    # absent from `git worktree list`, so do not discover quarantine paths only
    # through Git's registry.
    for intent in _pending_adoption_intents(repo.resolve()):
        recovery = intent.get("recovery")
        retired_text = intent.get("retirement_path")
        if not isinstance(recovery, dict) or not isinstance(retired_text, str):
            continue
        original = Path(str(intent.get("seat") or ""))
        if only_paths is not None and _resolve(str(original)) not in only_paths:
            continue
        retired = Path(retired_text)
        try:
            parent = original.parent.resolve(strict=True)
            if parent != managed_root and managed_root not in parent.parents:
                continue
            if retired.parent.resolve(strict=True) != parent:
                continue
            original_name = original.name
            if goalflight_worktree_pool.pool_seat_name(original_name) is None:
                continue
        except (OSError, ValueError):
            continue
        original_present = _presence(original) == "present"
        retired_present = _presence(retired) == "present"
        if not original_present and not retired_present:
            continue
        if original_present and retired_present:
            try:
                _record_restore_blocked(
                    repo, original, retired, intent, "original seat path is occupied"
                )
            except OSError:
                pass
            results.append(f"interrupted retirement {retired} retained; original path is occupied")
            continue
        target = retired if retired_present else original
        admin_id = str(recovery.get("admin_id") or "")
        expected_commit = str(recovery.get("expected_commit") or "")
        ignored_roots = recovery.get("ignored_roots")
        ignored_manifest = recovery.get("ignored_manifest")
        if (
            not admin_id or not expected_commit
            or not isinstance(ignored_roots, list)
            or not isinstance(ignored_manifest, list)
            or not isinstance(intent.get("ownership"), dict)
        ):
            results.append(f"interrupted retirement {retired} retained; durable payload snapshot is unavailable")
            continue
        state_lock = goalflight_ledger.StateLock.try_acquire(deadline)
        if state_lock is None:
            results.append(f"interrupted retirement {retired} retained; ledger lock deadline expired")
            continue
        journal_connection = None
        try:
            with goalflight_worktree_pool._hold_worktree_mutation_lock(repo, deadline=deadline):
                action_lock, action_error = _acquire_pool_action_lock(
                    repo, str(original), deadline=deadline
                )
                if action_lock is None:
                    results.append(f"interrupted retirement {retired} retained; {action_error}")
                    continue
                try:
                    lock_path = goalflight_worktree_pool.worktree_path_lock_path(target)
                    common_dir = goalflight_worktree_pool._git_common_dir(
                        repo, timeout=_remaining_timeout(deadline), deadline=deadline
                    )
                    fd = goalflight_worktree_pool._open_registered_lock(
                        lock_path, goalflight_worktree_pool._lock_open_flags(),
                        registry_root=common_dir, allow_unregistered=True,
                        registration_deadline=deadline,
                    )
                    import fcntl
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        seat_lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
                            repo, original_name
                        )
                        with seat_lock_path.open("r+", encoding="utf-8") as seat_lock:
                            metadata = goalflight_worktree_pool._lock_metadata(seat_lock)
                            if (
                                metadata.get("dispatch_id") != intent.get("dispatch_id")
                                or str(metadata.get("pid")) != str(intent.get("pid"))
                                or str(metadata.get("start_token")) != str(intent.get("start_token"))
                                or metadata.get("controller_label") not in (None, intent.get("label"))
                                or goalflight_worktree_pool._lock_identity_liveness(metadata) is not False
                            ):
                                results.append(f"interrupted retirement {retired} retained; lock identity differs from intent")
                                continue

                            # Census and verify before changing the name. The
                            # worktree lock protects the admin entry from Git prune.
                            clear, reason = _adoption_seat_census_clear(
                                str(target), process_cwd_census=process_cwd_census,
                                open_file_census=open_file_census, deadline=deadline
                            )
                            if not clear:
                                results.append(f"interrupted retirement {retired} retained; {reason}")
                                continue
                            payload_ok, payload_reason = _verify_quarantine_payload(
                                target,
                                expected_commit=expected_commit,
                                ignored_roots=[str(item) for item in ignored_roots],
                                ignored_manifest=tuple(tuple(row) for row in ignored_manifest),
                                sparse_checkout_enabled=bool(recovery.get("sparse_checkout_enabled")),
                                deadline=deadline,
                            )
                            if not payload_ok:
                                results.append(f"interrupted retirement {retired} retained; {payload_reason}")
                                continue
                            expected_activity = recovery.get("activity_snapshot")
                            if isinstance(expected_activity, dict):
                                current_activity = _worktree_activity_snapshot(
                                    str(target), deadline=deadline
                                )
                                if not _same_activity_snapshot(expected_activity, current_activity):
                                    results.append(f"interrupted retirement {retired} retained; seat activity changed")
                                    continue

                            with state_lock:
                                def restore_after_recovery_rejection(reason: str) -> None:
                                    if not retired_present:
                                        results.append(
                                            f"interrupted retirement {retired} retained; {reason}"
                                        )
                                        return
                                    try:
                                        _rename_exclusive(original, retired)
                                    except OSError as exc:
                                        detail = f"{reason}; rollback failed ({exc})"
                                        try:
                                            _record_restore_blocked(
                                                repo, original, retired, intent, detail
                                            )
                                        except OSError:
                                            pass
                                        try:
                                            goalflight_worktree_pool._adopt_exclusive_lock(
                                                lock_path, fd, registry_root=common_dir,
                                                deadline=deadline,
                                            )
                                        except (OSError, goalflight_worktree_pool.WorktreeSeatError) as register_exc:
                                            detail += f"; occupancy registration failed ({register_exc})"
                                        results.append(
                                            f"interrupted retirement {retired} retained; restore_blocked ({detail})"
                                        )
                                        return
                                    results.append(
                                        f"interrupted retirement {retired} retained; {reason}"
                                    )

                                journal_connection = _recovery_journal_reservation(repo, deadline)
                                if retired_present:
                                    if _presence(original) != "absent":
                                        reason = "original seat path is occupied"
                                        _record_restore_blocked(repo, original, retired, intent, reason)
                                        results.append(f"interrupted retirement {retired} retained; restore_blocked ({reason})")
                                        continue
                                    try:
                                        _rename_exclusive(retired, original)
                                    except OSError as exc:
                                        _record_restore_blocked(repo, original, retired, intent, str(exc))
                                        results.append(f"interrupted retirement {retired} retained; restore_blocked ({exc})")
                                        continue

                                # Any evidence failure after the rename must
                                # take the same rollback path as a mismatch.
                                try:
                                    clear, reason = _adoption_seat_census_clear(
                                        str(original), process_cwd_census=process_cwd_census,
                                        open_file_census=open_file_census,
                                        deadline=deadline
                                    )
                                    if not clear:
                                        restore_after_recovery_rejection(reason)
                                        continue
                                    ownership_matches = _recovery_ownership_matches(
                                        repo, original, intent, seat_lock,
                                        ledger_path=original,
                                        journal_connection=journal_connection,
                                    )
                                except Exception as exc:
                                    restore_after_recovery_rejection(
                                        f"post-rename evidence is unknown ({exc})"
                                    )
                                    continue
                                if not ownership_matches:
                                    restore_after_recovery_rejection(
                                        "owner identity changed or is unknown"
                                    )
                                    continue
                                admin = common_dir / "worktrees" / admin_id
                                try:
                                    goalflight_worktree_pool._adopt_exclusive_lock(
                                        lock_path, fd, registry_root=common_dir,
                                        deadline=deadline,
                                    )
                                except Exception as exc:
                                    restore_after_recovery_rejection(
                                        f"occupancy registration failed ({exc})"
                                    )
                                    continue
                                _unlock_retirement_admin(admin)
                                _record_recovery_restored(repo, intent)
                                result = "restored interrupted retirement" if retired_present else "restored interrupted retirement registration"
                                results.append(f"{result} {original}")
                    finally:
                        os.close(fd)
                finally:
                    action_lock.close()
        except (OSError, sqlite3.Error, goalflight_worktree_pool.WorktreeSeatError) as exc:
            results.append(f"interrupted retirement {retired} retained ({exc})")
        finally:
            if journal_connection is not None:
                journal_connection.rollback()
                journal_connection.close()
            state_lock.release()

    # A crash after the durable adoption intent and registry drop, but before
    # quarantine rename, leaves the original checkout name unregistered.
    for item in listed:
        seat = Path(str(item["path"]))
        try:
            relative = seat.resolve().relative_to(managed_root)
        except (OSError, ValueError):
            continue
        if (
            len(relative.parts) not in {1, 2}
            or goalflight_worktree_pool.pool_seat_name(relative.name) is None
        ):
            continue
        intent = _unresolved_adoption_intent(repo.resolve(), seat)
        if intent is None:
            continue
        if intent.get("recovery") is not None:
            # Retirement recovery already owns this intent, including the
            # quarantine path that Git may still list under its old name.
            continue
        if not isinstance(intent.get("ownership"), dict):
            results.append(f"interrupted adoption {seat} retained; durable owner snapshot is unavailable")
            continue
        state_lock = goalflight_ledger.StateLock.try_acquire(deadline)
        if state_lock is None:
            results.append(f"interrupted adoption {seat} retained; ledger lock deadline expired")
            continue
        journal_connection = None
        try:
            with goalflight_worktree_pool._hold_worktree_mutation_lock(
                repo, deadline=deadline
            ):
                lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
                common_dir = goalflight_worktree_pool._git_common_dir(
                    repo, timeout=_remaining_timeout(deadline), deadline=deadline
                )
                registry = goalflight_worktree_pool._read_lock_registry(common_dir)
                if goalflight_worktree_pool._occupancy_registry_keys(registry, lock_path):
                    continue
                fd = goalflight_worktree_pool._open_registered_lock(
                    lock_path,
                    goalflight_worktree_pool._lock_open_flags(),
                    registry_root=common_dir,
                    allow_unregistered=True,
                    registration_deadline=deadline,
                )
                try:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    seat_lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
                        repo, seat.name
                    )
                    with seat_lock_path.open("r", encoding="utf-8") as lock_reader:
                        metadata = goalflight_worktree_pool._lock_metadata(lock_reader)
                    if (
                        metadata.get("dispatch_id") != intent.get("dispatch_id")
                        or str(metadata.get("pid")) != str(intent.get("pid"))
                        or str(metadata.get("start_token")) != str(intent.get("start_token"))
                        or metadata.get("controller_label") not in (None, intent.get("label"))
                    ):
                        results.append(f"interrupted adoption {seat} retained; lock identity differs from intent")
                        continue
                    if goalflight_worktree_pool._lock_identity_liveness(metadata) is not False:
                        results.append(f"interrupted adoption {seat} retained; lock identity is live or unknown")
                        continue
                    dispatch_id = str(intent["dispatch_id"])
                    ownership = intent["ownership"]
                    census_clear = ownership.get("missing_journal_census_clear") is True
                    journal_connection = _recovery_journal_reservation(repo, deadline)
                    journal_state, journal_label, worker_live = (
                        goalflight_worktree_pool._bounded_journal_attempt_evidence(
                            repo, dispatch_id, deadline=deadline
                        )
                    )
                    ledger_record = goalflight_ledger.read_record(dispatch_id)
                    if (
                        journal_state == "unreadable"
                        or (
                            journal_state == "missing"
                            and not census_clear
                        )
                        or (
                            journal_state != "missing"
                            and (
                                journal_state not in {
                                    goalflight_journal.ATTEMPT_TERMINAL,
                                    goalflight_journal.ATTEMPT_ABANDONED,
                                }
                                or worker_live is not False
                            )
                        )
                        or (
                            ledger_record is not None
                            and (
                                goalflight_ledger.record_is_unreadable(ledger_record)
                                or (
                                    ledger_record.get("worker_identity") is not None
                                    and _identity_live(ledger_record) is not False
                                )
                            )
                        )
                    ):
                        results.append(f"interrupted adoption {seat} retained; journal or ledger owner changed")
                        continue
                    owner_ids = {str(intent["dispatch_id"])}
                    owner_ids.update(
                        str(value.get("dispatch_id"))
                        for value in ownership.get("named_owners", [])
                        if isinstance(value, dict) and value.get("dispatch_id")
                    )
                    owner_ids.update(
                        str(value.get("dispatch_id"))
                        for value in ownership.get("ledger_owners", [])
                        if isinstance(value, dict) and value.get("dispatch_id")
                    )
                    owner_evidence = []
                    for owner_id in sorted(owner_ids - {str(intent["dispatch_id"])}):
                        try:
                            journal = _final_journal_owner_snapshot(repo, owner_id)
                            record = goalflight_ledger.read_record(owner_id)
                            if record is not None and goalflight_ledger.record_is_unreadable(record):
                                raise OSError("ledger owner is unreadable")
                            if journal["journal_state"] == "missing":
                                if not census_clear:
                                    raise OSError("missing owner attempt has no clear census")
                            elif (
                                journal["journal_state"] not in {
                                    goalflight_journal.ATTEMPT_TERMINAL,
                                    goalflight_journal.ATTEMPT_ABANDONED,
                                }
                                or journal["worker_identity_live"] is not False
                            ):
                                raise OSError("journal owner is live or unknown")
                            if record is not None and (
                                (record.get("worker_identity") is not None or record.get("worker_pid") is not None)
                                and _identity_live(record) is not False
                            ):
                                raise OSError("ledger owner is live or unknown")
                            owner_evidence.append({
                                "dispatch_id": owner_id,
                                "ledger": record,
                                "journal_state": journal["journal_state"],
                                "journal_label": journal["journal_label"],
                                "worker_identity_live": journal["worker_identity_live"],
                                "worker_identity": journal["worker_identity"],
                                "missing_journal_census_clear": journal["journal_state"] == "missing",
                            })
                        except (OSError, ValueError, json.JSONDecodeError):
                            owner_evidence = []
                            break
                    if len(owner_evidence) != len(owner_ids - {str(intent["dispatch_id"])}):
                        results.append(f"interrupted adoption {seat} retained; a named owner changed or is unknown")
                        continue
                    if isinstance(ownership, dict):
                        current_named = _seat_named_dispatch_ids(str(seat), repo)
                        current_ledger = ledger_index_for_dir(
                            goalflight_ledger.runs_dir(create=False), deadline=deadline
                        )
                        if current_named is None or current_ledger.unreadable:
                            results.append(f"interrupted adoption {seat} retained; current owner snapshot is unreadable")
                            continue
                        current_named.update(
                            str(record.get("dispatch_id") or "")
                            for record in current_ledger.records
                            if _record_cwd_matches(record, str(seat), ledger_index=current_ledger)
                            and record.get("dispatch_id")
                        )
                        if current_named != owner_ids:
                            results.append(f"interrupted adoption {seat} retained; named owners changed")
                            continue
                        recorded_named = ownership.get("named_owners", [])
                        if sorted(recorded_named, key=lambda value: value.get("dispatch_id", "")) != sorted(
                            owner_evidence, key=lambda value: value.get("dispatch_id", "")
                        ):
                            results.append(f"interrupted adoption {seat} retained; named owner evidence changed")
                            continue
                        if (
                            ownership.get("journal_state") != journal_state
                            or ownership.get("journal_label") != journal_label
                            or ownership.get("lock_label") != metadata.get("controller_label")
                            or ownership.get("worker_identity_live") != worker_live
                            or ownership.get("worker_identity") != (
                                _adoption_worker_identity(repo, dispatch_id)
                                if journal_state != "missing" else None
                            )
                        ):
                            results.append(f"interrupted adoption {seat} retained; lock owner journal identity changed")
                            continue
                        current_ledger_owners = [
                            {
                                "dispatch_id": str(record.get("dispatch_id") or ""),
                                "states": sorted(_record_states(record)),
                                "worker_identity": record.get("worker_identity"),
                                "worker_pid": record.get("worker_pid"),
                                "controller_label": record.get("controller_label"),
                            }
                            for record in current_ledger.records
                            if _record_cwd_matches(record, str(seat), ledger_index=current_ledger)
                        ]
                        if sorted(current_ledger_owners, key=lambda value: value["dispatch_id"]) != sorted(
                            ownership.get("ledger_owners", []), key=lambda value: value["dispatch_id"]
                        ):
                            results.append(f"interrupted adoption {seat} retained; candidate-seat ledger owners changed")
                            continue
                    census_clear, census_reason = _adoption_seat_census_clear(
                        str(seat), process_cwd_census=process_cwd_census,
                        open_file_census=open_file_census, deadline=deadline
                    )
                    if not census_clear:
                        results.append(f"interrupted adoption {seat} retained; {census_reason}")
                        continue
                    # This is recovery of a dropped registration, not a new
                    # destructive adoption. The census plus both held locks
                    # proves the seat can safely rejoin the allocator.
                    goalflight_worktree_pool._adopt_exclusive_lock(
                        lock_path, fd, registry_root=common_dir, deadline=deadline
                    )
                    _record_recovery_restored(repo, intent)
                    results.append(f"restored interrupted adoption registration {seat}")
                finally:
                    os.close(fd)
        except (OSError, sqlite3.Error, goalflight_worktree_pool.WorktreeSeatError) as exc:
            results.append(f"interrupted adoption {seat} retained ({exc})")
        finally:
            if journal_connection is not None:
                journal_connection.rollback()
                journal_connection.close()
            state_lock.release()
    return results


def _pin_before_remove(
    repo: Path,
    path: str,
    *,
    dispatch_id: str | None = None,
    deadline: float | None = None,
    hollow_seat: bool = False,
) -> tuple[str | None, str | None]:
    """Keep the candidate's current commit durable before destructive removal."""
    return goalflight_worktree_pool.pin_worktree_head_before_remove(
        repo, path, dispatch_id=dispatch_id, deadline=deadline,
        hollow_seat=hollow_seat,
    )


def _ignored_archive_record(
    dispatch_id: str | None, *, ledger_dir: Path
) -> tuple[Path | None, dict[str, Any] | None, str | None]:
    """Resolve and validate the dispatch record an ignored archive would update."""
    if not dispatch_id:
        return None, None, "ignored payload archive has no dispatch record to link"
    filename = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
    active_path = ledger_dir / filename
    active_presence = goalflight_fs.path_presence(active_path)
    record_path: Path | None = active_path if active_presence == "present" else None
    if active_presence == "unknown":
        return None, None, f"dispatch record unreadable: {active_path}"
    if record_path is None:
        archive_root = goalflight_ledger.runs_archive_dir(create=False)
        archive_presence = goalflight_fs.path_presence(archive_root)
        if archive_presence == "unknown":
            return None, None, f"dispatch archive unreadable: {archive_root}"
        if archive_presence == "present":
            try:
                months = sorted(os.listdir(archive_root), reverse=True)
            except OSError as exc:
                return None, None, f"dispatch archive unreadable: {exc}"
            for month in months:
                candidate = archive_root / month / filename
                candidate_presence = goalflight_fs.path_presence(candidate)
                if candidate_presence == "unknown":
                    return None, None, f"dispatch record unreadable: {candidate}"
                if candidate_presence == "present":
                    record_path = candidate
                    break
    if record_path is None:
        return None, None, "ignored payload archive has no dispatch record to link"
    try:
        record = json.loads(record_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, None, f"dispatch record unreadable: {exc}"
    if (
        not isinstance(record, dict)
        or goalflight_ledger.record_is_unreadable(record)
        or record.get("dispatch_id") != dispatch_id
    ):
        return None, None, f"dispatch record is not safely writable: {record_path}"
    return record_path, record, None


def _persist_ignored_archive(
    dispatch_id: str | None,
    archive_path: str,
    *,
    ledger_dir: Path,
) -> tuple[bool, str | None]:
    """Keep a reclaimed dispatch's ignored-payload archive reachable to resume."""
    record_path, record, error = _ignored_archive_record(
        dispatch_id, ledger_dir=ledger_dir
    )
    if error is not None or record_path is None or record is None:
        return False, error or "dispatch record is unavailable"
    previous_archive = record.get("worktree_ignored_archive")
    if previous_archive not in (None, "", archive_path):
        return False, (
            "dispatch already references another ignored archive "
            f"({previous_archive})"
        )
    if previous_archive == archive_path:
        return True, None
    record["worktree_ignored_archive"] = archive_path
    record["updated_at"] = goalflight_ledger.utc_now()
    temp_path = record_path.with_suffix(".json.tmp")
    try:
        with temp_path.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        temp_path.replace(record_path)
        directory_fd = os.open(record_path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError as exc:
        return False, f"could not persist ignored archive path: {exc}"
    return True, None


def apply_removals(
    repo: Path,
    entries: list[dict[str, Any]],
    *,
    into: str,
    ledger_dir: Path,
    main_path: str | None,
    current_checkout: str | None,
    current_error: str | None,
    goalflight_managed_only: bool = False,
    deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    check_open_files: bool = True,
    ownership_override: dict[str, dict[str, Any]] | None = None,
    quarantine_trees: dict[str, str] | None = None,
    ignored_payloads: dict[str, list[str]] | None = None,
    ignored_manifests: dict[str, tuple[tuple[object, ...], ...]] | None = None,
    quarantine_sparse: dict[str, bool] | None = None,
    quarantine_paths: dict[str, str] | None = None,
    pending_intent_seats: set[str] | None = None,
    evaluate_callback: Callable[[dict[str, Any], Any, float], dict[str, Any]] | None = None,
    keep_ref_batch: dict[str, Any] | None = None,
) -> None:
    """Act on decided entries, re-verifying each immediately beforehand.

    The scan is a snapshot; a branch can acquire commits, a tree can acquire
    files, and a dispatch can claim a path between listing and acting. A stale
    decision is never executed: anything no longer removable is reported as
    ``changed_before_remove`` instead.
    """
    pending_seats = (
        set(pending_intent_seats)
        if pending_intent_seats is not None else _pending_intent_seats(repo)
    )
    ignored_payloads = ignored_payloads if ignored_payloads is not None else {}
    ignored_manifests = ignored_manifests if ignored_manifests is not None else {}
    targets = []
    for entry in entries:
        if entry["decision"] not in {"remove", "prune"}:
            continue
        if any(_same_path(entry["path"], seat) for seat in pending_seats):
            entry["decision"] = "retain"
            entry["outcome"] = "retained"
            entry["reason"] = "pending recovery intent; retaining checkout for recovery"
            continue
        targets.append(entry)
    for entry in targets:
        path = entry["path"]
        hollow_seat = entry.get("hollow_seat") is True
        marked_unusable, marker_error = _unusable_seat_marker_state(Path(path))
        if marker_error is not None:
            entry["outcome"] = "retained"
            entry["reason"] = f"changed_before_remove: {marker_error}"
            continue
        action_deadline = (
            deadline
            if deadline is not None
            else time.monotonic() + goalflight_worktree_pool.READ_ONLY_REAP_TIMEOUT_S
        )
        if _deadline_expired(action_deadline):
            entry["outcome"] = "retained"
            entry["reason"] = (
                "changed_before_remove: removal deadline expired; retaining checkout"
            )
            continue

        # Re-list: the fresh listing is the only authority on what exists NOW.
        listed, list_error = list_worktrees(repo, deadline=action_deadline)
        fresh = next(
            (item for item in listed if _same_path(item["path"], path)),
            None,
        )
        if list_error is not None or fresh is None:
            entry["outcome"] = "retained"
            entry["reason"] = (
                "changed_before_remove: worktree listing changed "
                f"({list_error or 'path no longer listed'})"
            )
            continue

        read_only_project_root = Path(main_path) if main_path is not None else repo
        read_only_verdict, _read_only_reason = (
            goalflight_worktree_pool.read_only_worktree_path_verdict(
                path, project_root=read_only_project_root
            )
            )
        if _deadline_expired(action_deadline):
            entry["outcome"] = "retained"
            entry["reason"] = (
                "changed_before_remove: removal deadline expired; retaining checkout"
            )
            continue
        if read_only_verdict in {YES, UNKNOWN}:
            pool_lock, lock_error = _acquire_read_only_action_lock(
                repo, deadline=action_deadline
            )
        else:
            pool_lock, lock_error = _acquire_pool_action_lock(
                repo, path, deadline=action_deadline
            )
        if lock_error is not None:
            entry["outcome"] = "retained"
            entry["reason"] = f"changed_before_remove: {lock_error}"
            continue
        try:
            if evaluate_callback is not None:
                ledger_lock = goalflight_ledger.StateLock.try_acquire(action_deadline)
                if ledger_lock is None:
                    entry["outcome"] = "retained"
                    entry["reason"] = (
                        "changed_before_remove: ledger lock deadline expired before "
                        "read-only decision; retaining checkout"
                    )
                    continue
                with ledger_lock:
                    checked = evaluate_callback(fresh, pool_lock, action_deadline)
                entry["conditions"] = checked.get("conditions", {})
                if checked.get("decision") not in {"remove", "prune"}:
                    entry["decision"] = "retain"
                    entry["outcome"] = "retained"
                    entry["reason"] = (
                        "changed_before_remove: "
                        f"{checked.get('reason') or 'read-only safety decision changed'}"
                    )
                    continue
                entry["reason"] = str(checked.get("reason") or entry.get("reason") or "safe to remove")
                entry["decision"] = checked["decision"]
                entry.update(
                    {key: value for key, value in checked.items()
                     if key not in {"path", "decision", "reason", "conditions"}}
                )
            final_attestation = next(
                (
                    value
                    for item, value in (ownership_override or {}).items()
                    if _same_path(path, item)
                ),
                None,
            )
            adopted_hollow_seat = (
                hollow_seat
                and final_attestation is not None
                and final_attestation.get("kind") == "adopted"
            )
            # Pinning is idempotent and must happen before StateLock. A stalled
            # Git process therefore cannot block unrelated ledger writers.
            if fresh.get("path") and not _deadline_expired(action_deadline):
                if entry["decision"] == "remove":
                    branch = str(fresh.get("branch") or "")
                    dispatch_id = next(
                        (
                            branch[len(prefix) :]
                            for prefix in ("worktree/", "seat/")
                            if branch.startswith(prefix)
                        ),
                        None,
                    )
                    keep_ref, pin_error = _pin_before_remove(
                        repo,
                        path,
                        dispatch_id=dispatch_id,
                        deadline=action_deadline,
                        hollow_seat=adopted_hollow_seat,
                    )
                    if pin_error is not None:
                        entry["decision"] = "retain"
                        entry["outcome"] = "retained"
                        entry["reason"] = (
                            f"changed_before_remove: keep pin retained checkout: {pin_error}"
                        )
                        continue
                    entry["keep_ref"] = keep_ref
                    if keep_ref_batch is not None and isinstance(
                        keep_ref_batch.get("unreachable"), set
                    ):
                        keep_ref_batch["unreachable"].discard(str(fresh.get("head") or ""))

            if entry["decision"] == "remove" and not hollow_seat:
                archived_ignored: list[str] = []
                archive_path, archive_error = _archive_ignored_payload(
                    Path(path), deadline=action_deadline,
                    captured_roots=archived_ignored,
                )
                if archive_error is not None:
                    entry["decision"] = "retain"
                    entry["outcome"] = "retained"
                    entry["reason"] = (
                        "changed_before_remove: ignored content could not be "
                        f"preserved ({archive_error}); retaining checkout"
                    )
                    continue
                if ignored_payloads is not None:
                    ignored_payloads[path] = archived_ignored
                if ignored_manifests is not None:
                    try:
                        ignored_manifests[path] = _ignored_manifest_from_archive(archive_path) if archive_path else ()
                    except (OSError, tarfile.TarError) as exc:
                        entry["decision"] = "retain"
                        entry["outcome"] = "retained"
                        entry["reason"] = f"changed_before_remove: ignored archive manifest failed ({exc})"
                        continue
                if archive_path is not None:
                    entry["ignored_archive"] = archive_path
                    entry["reason"] = (
                        f"{entry.get('reason', 'worktree removed')}; ignored content "
                        f"archived at {archive_path}"
                    )

            if _deadline_expired(action_deadline):
                entry["outcome"] = "retained"
                entry["reason"] = (
                    "changed_before_remove: removal deadline expired after pinning; "
                    "retaining checkout"
                )
                continue

            # The ledger lock is deliberately taken only after pinning and is
            # held for the final re-check plus the destructive Git operation.
            ledger_lock = goalflight_ledger.StateLock.try_acquire(action_deadline)
            if ledger_lock is None:
                entry["outcome"] = "retained"
                entry["reason"] = (
                    "changed_before_remove: ledger lock deadline expired; retaining checkout"
                )
                continue
            with ledger_lock:
                if _deadline_expired(action_deadline):
                    entry["outcome"] = "retained"
                    entry["reason"] = (
                        "changed_before_remove: removal deadline expired before final re-check; "
                        "retaining checkout"
                    )
                    continue
                final_ledger_index = ledger_index_for_dir(
                    ledger_dir, deadline=action_deadline
                )
                final_current_checkout, final_current_error = current_checkout_path(
                    repo, deadline=action_deadline
                )
                if evaluate_callback is not None:
                    current = evaluate_callback(fresh, pool_lock, action_deadline)
                else:
                    attestation = next(
                        (
                            value for item, value in (ownership_override or {}).items()
                            if _same_path(path, item)
                        ),
                        None,
                    )
                    current, _current_evidence = evaluate_seat(
                        repo, fresh, into=into, ledger_dir=ledger_dir,
                        main_path=main_path,
                        current_checkout=final_current_checkout,
                        current_error=final_current_error,
                        ledger_index=final_ledger_index,
                        keep_ref_batch=keep_ref_batch,
                        deadline=action_deadline,
                        goalflight_managed_only=goalflight_managed_only,
                        adoption_label=(
                            str(attestation.get("label"))
                            if attestation and attestation.get("kind") == "adopted"
                            else None
                        ),
                        retirement_label=(
                            str(attestation.get("label"))
                            if attestation and attestation.get("kind") == "retired"
                            else None
                        ),
                        held_lock=pool_lock,
                        expected_ownership=(attestation or {}).get("ownership"),
                        expected_activity=(attestation or {}).get("activity_snapshot"),
                        process_cwd_census=process_cwd_census,
                        open_file_census=open_file_census,
                    )
                if current["decision"] not in {"remove", "prune"}:
                    entry["decision"] = "retain"
                    entry["outcome"] = "retained"
                    entry["reason"] = f"changed_before_remove: {current['reason']}"
                    continue
                current_marked, marker_error = _unusable_seat_marker_state(
                    Path(path)
                )
                current_hollow = current.get("hollow_seat") is True
                if (
                    marker_error is not None
                    or current_marked != marked_unusable
                    or current_hollow != hollow_seat
                ):
                    entry["decision"] = "retain"
                    entry["outcome"] = "retained"
                    entry["reason"] = (
                        "changed_before_remove: seat Git state or unusable-seat "
                        "marker changed during the removal check"
                        if marker_error is None
                        else f"changed_before_remove: {marker_error}"
                    )
                    continue
                if current["decision"] == "remove" and not current_hollow:
                    try:
                        untracked = _git(
                            Path(path), "ls-files", "--others", "--exclude-standard", "-z",
                            timeout=_remaining_timeout(action_deadline),
                            deadline=action_deadline,
                        )
                    except (OSError, subprocess.SubprocessError):
                        untracked = None
                    if untracked is None or untracked.returncode != 0 or untracked.stdout:
                        entry.update(
                            decision="retain", outcome="retained",
                            reason="changed_before_remove: could not prove checkout has no untracked files",
                        )
                        continue
                partial_read_only = bool(
                    current.get("read_only")
                    and current["decision"] == "remove"
                    and current.get("conditions", {})
                    .get("clean", {})
                    .get("reason", "")
                    .startswith("partially populated read-only checkout")
                )

                archive_path = entry.get("ignored_archive")
                if archive_path:
                    branch = str(fresh.get("branch") or "")
                    dispatch_id = next(
                        (
                            branch[len(prefix) :]
                            for prefix in ("worktree/", "seat/")
                            if branch.startswith(prefix)
                        ),
                        None,
                    )
                    archived, archive_reason = _persist_ignored_archive(
                        dispatch_id,
                        str(archive_path),
                        ledger_dir=ledger_dir,
                    )
                    if not archived:
                        entry["decision"] = "retain"
                        entry["outcome"] = "retained"
                        if archive_reason == (
                            "ignored payload archive has no dispatch record to link"
                        ):
                            entry["reason"] = archive_reason
                        else:
                            entry["reason"] = (
                                "changed_before_remove: ignored content archive could "
                                f"not be linked to its dispatch ({archive_reason}); "
                                "retaining checkout"
                            )
                        continue

                # The per-seat lock already excludes admission of this tree.
                # Hold only the mutation lock during the bounded admin-dir or
                # worktree removal so other seats can still be selected.
                try:
                    with goalflight_worktree_pool._hold_worktree_mutation_lock(
                        repo, deadline=action_deadline
                    ):
                        quarantine_commit = next(
                            (commit for item, commit in (quarantine_trees or {}).items() if _same_path(path, item)),
                            None,
                        )
                        if not entry.get("missing_on_disk"):
                            if fresh_process_cwd_census is not None:
                                cwd_snapshot = fresh_process_cwd_census()
                            else:
                                remaining = _remaining_timeout(action_deadline)
                                cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
                                    timeout_s=min(30.0, remaining or 30.0),
                                    deadline=action_deadline,
                                )
                            cwd_use = goalflight_worktree_pool._process_cwd_under_seat(
                                cwd_snapshot, Path(path)
                            )
                            if cwd_use is not False:
                                entry["outcome"] = "retained"
                                entry["reason"] = (
                                    "changed_before_remove: fresh process cwd census is "
                                    + ("occupied" if cwd_use else "unknown")
                                    + "; retaining checkout"
                                )
                                continue
                        try:
                            occupancy_lock = _occupancy_lock_path(
                                repo, path, deadline=action_deadline,
                                hollow_seat=(
                                    current_hollow
                                    and final_attestation is not None
                                    and final_attestation.get("kind") == "adopted"
                                ),
                            )
                        except (
                            OSError,
                            goalflight_worktree_pool.WorktreeSeatError,
                        ) as exc:
                            entry["outcome"] = "failed"
                            entry["error"] = str(exc)
                            continue
                        if partial_read_only:
                            fresh_clean = check_clean(
                                path,
                                directory_state="present",
                                read_only=True,
                                deadline=action_deadline,
                            )
                            if (
                                fresh_clean["verdict"] != YES
                                or not fresh_clean["reason"].startswith(
                                    "partially populated read-only checkout"
                                )
                            ):
                                entry["outcome"] = "retained"
                                entry["reason"] = (
                                    "changed_before_remove: partial read-only checkout "
                                    f"re-check failed ({fresh_clean['reason']})"
                                )
                                continue
                            fresh_grace = check_read_only_grace(
                                path, directory_state="present"
                            )
                            if fresh_grace["verdict"] != YES:
                                entry["outcome"] = "retained"
                                entry["reason"] = (
                                    "changed_before_remove: partial read-only checkout "
                                    f"grace re-check failed ({fresh_grace['reason']})"
                                )
                                continue
                        keepalive: int | None = None
                        moved_path: Path | None = None
                        admin_id: str | None = None
                        admin_dir: Path | None = None
                        quarantine_removal_started = False
                        retirement_lock_created = False
                        try:
                            # Every path drops its occupancy registration while
                            # holding the kernel lock through its removal.
                            keepalive = _drop_occupancy_registration_before_removal(
                                repo, occupancy_lock, deadline=action_deadline
                            )
                        except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
                            entry["decision"] = "retain"
                            entry["outcome"] = "retained"
                            entry["reason"] = f"occupancy lock is held: {exc}"
                            continue
                        except OSError as exc:
                            if exc.errno in {errno.EAGAIN, errno.EBUSY} and "occupancy lock is held" in str(exc):
                                entry["decision"] = "retain"
                                entry["outcome"] = "retained"
                                entry["reason"] = f"occupancy lock is held: {exc}"
                                continue
                            entry["outcome"] = "failed"
                            entry["error"] = (
                                "changed_before_remove: occupancy lock registration could not "
                                f"be dropped safely ({exc})"
                            )
                            continue
                        except goalflight_worktree_pool.WorktreeSeatError as exc:
                            entry["outcome"] = "failed"
                            entry["error"] = (
                                "changed_before_remove: occupancy lock registration could not "
                                f"be dropped safely ({exc})"
                            )
                            continue

                        if marked_unusable or current_hollow:
                            try:
                                ok, detail = _remove_unusable_seat(
                                    repo,
                                    path,
                                    deadline=action_deadline,
                                    hollow_seat=current_hollow,
                                )
                                entry["outcome"] = (
                                    "removed"
                                    if ok and current["decision"] == "remove"
                                    else "pruned"
                                    if ok
                                    else "failed"
                                )
                                if not ok:
                                    entry["error"] = detail
                            finally:
                                if keepalive is not None:
                                    os.close(keepalive)
                            continue

                        if current["decision"] == "prune":
                            try:
                                ok, detail = _remove_named_checkout_admin(
                                    repo, path, deadline=action_deadline
                                )
                                entry["outcome"] = "pruned" if ok else "failed"
                                if not ok:
                                    entry["error"] = detail
                            finally:
                                if keepalive is not None:
                                    os.close(keepalive)
                            continue

                        removal_force = bool(
                            partial_read_only
                        )
                        removal_args = ["worktree", "remove"]
                        if removal_force:
                            removal_args.append("--force")
                        removal_args.append(path)

                        if final_attestation is not None:
                            quarantine_value = next(
                                (
                                    value for item, value in (quarantine_paths or {}).items()
                                    if _same_path(path, item)
                                ),
                                None,
                            )
                            if not quarantine_value:
                                entry["outcome"] = "retained"
                                entry["reason"] = "durable quarantine path is unavailable"
                                if keepalive is not None:
                                    _restore_retirement_registration(
                                        repo, occupancy_lock, keepalive, entry, action_deadline
                                    )
                                    os.close(keepalive)
                                    keepalive = None
                                continue
                            moved_path = Path(quarantine_value)
                            try:
                                admin_id, admin_dir = _worktree_admin_entry(repo, Path(path))
                            except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
                                entry["outcome"] = "retained"
                                entry["reason"] = f"worktree admin identity is unknown ({exc})"
                                if keepalive is not None:
                                    _restore_retirement_registration(
                                        repo, occupancy_lock, keepalive, entry, action_deadline
                                    )
                                    os.close(keepalive)
                                    keepalive = None
                                continue

                            def quarantine_verify_remove() -> tuple[bool, str]:
                                nonlocal quarantine_removal_started, retirement_lock_created
                                if quarantine_commit is None or admin_id is None or admin_dir is None:
                                    return False, "retirement quarantine snapshot is unavailable"
                                roots = (ignored_payloads or {}).get(path)
                                manifest = (ignored_manifests or {}).get(path)
                                if roots is None or manifest is None:
                                    return False, "ignored payload archive snapshot is unavailable"
                                recovery = {
                                    "admin_id": admin_id,
                                    "expected_commit": quarantine_commit,
                                    "ignored_roots": list(roots),
                                    "ignored_manifest": [list(row) for row in manifest],
                                    "sparse_checkout_enabled": bool((quarantine_sparse or {}).get(path, False)),
                                    "activity_snapshot": final_attestation.get("activity_snapshot"),
                                }
                                owner = final_attestation.get("ownership")
                                intent_fields = {
                                    "repo": str(repo.resolve()),
                                    "label": final_attestation.get("label") or "-",
                                    "seat": path,
                                    "dispatch_id": final_attestation.get("dispatch_id") or "-",
                                    "pid": (owner or {}).get("lock_pid", "-"),
                                    "start_token": (owner or {}).get("lock_start_token", "-"),
                                    "ownership": owner,
                                    "head": final_attestation.get("head") or "-",
                                    "retirement_path": str(moved_path),
                                    "recovery": recovery,
                                }
                                record_type = "intent" if final_attestation.get("kind") == "adopted" else "retirement_intent"
                                _append_adoption_audit(
                                    Path.home() / ".goal-flight" / "dispatch-retention.log",
                                    record_type=record_type,
                                    fields=intent_fields,
                                )
                                entry["retirement_path"] = str(moved_path)
                                ok, reason, lock_retained = _quarantine_remove(
                                    repo, Path(path), moved_path,
                                    admin_id=admin_id, admin_dir=admin_dir,
                                    expected_commit=quarantine_commit,
                                    ignored_roots=roots,
                                    ignored_manifest=manifest,
                                    sparse_checkout_enabled=bool((quarantine_sparse or {}).get(path, False)),
                                    process_cwd_census=fresh_process_cwd_census,
                                    open_file_census=open_file_census,
                                    deadline=action_deadline,
                                )
                                retirement_lock_created = lock_retained
                                if not ok and lock_retained and "rmtree began" in reason:
                                    quarantine_removal_started = True
                                return ok, reason

                            gate_ok, gate_reason, _removed, _detail = _final_removal_gate(
                                repo, path, removal_args,
                                final_attestation,
                                held_lock=pool_lock, deadline=action_deadline,
                                idle_path=path,
                                owner_path=path,
                                process_cwd_census=fresh_process_cwd_census,
                                open_file_census=open_file_census,
                                check_open_files=check_open_files,
                                remove_callback=quarantine_verify_remove,
                            )
                            if not gate_ok:
                                entry["outcome"] = "retained"
                                entry["reason"] = f"changed_before_remove: {gate_reason}; retaining checkout"
                                if quarantine_removal_started:
                                    entry["outcome"] = "failed"
                                    entry["error"] = f"quarantine removal failed after rmtree began ({gate_reason})"
                                elif moved_path is not None and _presence(moved_path) == "present":
                                    try:
                                        if (
                                            "restore_blocked" in gate_reason
                                            and _presence(Path(path)) == "absent"
                                        ):
                                            raise OSError("restore_blocked by quarantine helper")
                                        if _presence(Path(path)) != "absent":
                                            raise FileExistsError(errno.EEXIST, "original seat path is occupied", path)
                                        _rename_exclusive(moved_path, Path(path))
                                        if retirement_lock_created:
                                            _unlock_retirement_admin(admin_dir)
                                            retirement_lock_created = False
                                    except OSError as exc:
                                        entry["error"] = (
                                            f"{gate_reason}; restore_blocked; checkout remains at "
                                            f"quarantine path {moved_path} ({exc})"
                                        )
                                        try:
                                            blocked_type = (
                                                "adoption_restore_blocked"
                                                if final_attestation.get("kind") == "adopted"
                                                else "retirement_restore_blocked"
                                            )
                                            _append_adoption_audit(
                                                Path.home() / ".goal-flight" / "dispatch-retention.log",
                                                record_type=blocked_type,
                                                fields={
                                                    "repo": str(repo.resolve()), "label": final_attestation.get("label") or "-",
                                                    "seat": path, "dispatch_id": final_attestation.get("dispatch_id") or "-",
                                                    "retirement_path": str(moved_path), "reason": str(exc),
                                                },
                                            )
                                        except OSError as audit_error:
                                            entry["error"] += f"; restore_blocked audit failed ({audit_error})"
                                        entry["outcome"] = "failed"
                                    else:
                                        if keepalive is not None:
                                            registered = _restore_retirement_registration(
                                                repo, occupancy_lock, keepalive, entry, action_deadline
                                            )
                                            if not registered:
                                                entry["outcome"] = "failed"
                                        if keepalive is not None:
                                            os.close(keepalive)
                                            keepalive = None
                                elif admin_dir is not None and _presence(Path(path)) == "present":
                                    if retirement_lock_created:
                                        with contextlib.suppress(OSError):
                                            _unlock_retirement_admin(admin_dir)
                                        retirement_lock_created = False
                                    if keepalive is not None:
                                        _restore_retirement_registration(
                                            repo, occupancy_lock, keepalive, entry, action_deadline
                                        )
                                        os.close(keepalive)
                                        keepalive = None
                                if keepalive is not None:
                                    os.close(keepalive)
                                    keepalive = None
                                continue
                            entry["outcome"] = "removed"
                            if keepalive is not None:
                                os.close(keepalive)
                                keepalive = None
                        else:
                            guard_error = goalflight_worktree_pool.guard_worktree_mutation(
                                repo, *removal_args,
                                timeout=_remaining_timeout(action_deadline),
                                deadline=action_deadline,
                            )
                            if guard_error is not None:
                                entry["outcome"] = "retained"
                                entry["reason"] = f"changed_before_remove: {guard_error}"
                                if keepalive is not None:
                                    _restore_retirement_registration(
                                        repo, occupancy_lock, keepalive, entry, action_deadline
                                    )
                                    os.close(keepalive)
                                    keepalive = None
                                continue
                            try:
                                ordinary_admin_id, ordinary_admin_dir = (
                                    _worktree_admin_entry(repo, Path(path))
                                    if (Path(path) / ".git").is_file()
                                    else (None, None)
                                )
                            except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
                                ok, detail, lock_retained = False, f"worktree admin identity is unknown ({exc})", False
                            else:
                                quarantine = Path(path).with_name(
                                    f".retiring-{Path(path).name}-{uuid.uuid4().hex}"
                                )
                                roots = (ignored_payloads or {}).get(path)
                                manifest = (ignored_manifests or {}).get(path)
                                if roots is None or manifest is None:
                                    ok, detail, lock_retained = False, "payload archive snapshot is unavailable", False
                                else:
                                    entry["retirement_path"] = str(quarantine)
                                    ok, detail, lock_retained = _quarantine_remove(
                                        repo, Path(path), quarantine,
                                        admin_id=ordinary_admin_id,
                                        admin_dir=ordinary_admin_dir,
                                        expected_commit=str(fresh.get("head") or ""),
                                        ignored_roots=roots,
                                        ignored_manifest=manifest,
                                        sparse_checkout_enabled=False,
                                        partial_read_only=partial_read_only,
                                        process_cwd_census=fresh_process_cwd_census,
                                        open_file_census=open_file_census,
                                        deadline=action_deadline,
                                    )
                            if ok:
                                entry["outcome"] = "removed"
                            else:
                                entry["decision"] = "retain"
                                entry["outcome"] = "retained"
                                entry["reason"] = detail
                                if lock_retained:
                                    entry["error"] = f"restore_blocked; checkout remains quarantined ({detail})"
                                if keepalive is not None and not (
                                    lock_retained and _presence(quarantine) == "present"
                                    and _presence(Path(path)) == "absent"
                                ):
                                    _restore_retirement_registration(
                                        repo, occupancy_lock, keepalive, entry, action_deadline
                                    )
                            if keepalive is not None:
                                os.close(keepalive)
                                keepalive = None
                except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
                    entry["outcome"] = "retained"
                    entry["reason"] = f"changed_before_remove: {exc}"
                except goalflight_worktree_pool.WorktreeSeatError as exc:
                    if not entry.get("outcome"):
                        entry["outcome"] = "failed"
                        entry["error"] = str(exc)
        finally:
            if pool_lock is not None:
                pool_lock.close()

    # Early exits before the per-entry try/finally need the same accounting as
    # exits from inside it. Otherwise retained worktrees still count as
    # removable and disappear from the human retained-reason list.
    for entry in targets:
        # Keep decision as the initial classification; outcome records what
        # the locked final re-check/removal actually did.
        if entry.get("outcome") == "retained" and (
            not goalflight_managed_only
            or entry.get("decision") not in {"remove", "prune"}
        ):
            entry["decision"] = "retain"
        elif not entry.get("outcome"):
            entry["outcome"] = "failed"
            entry["error"] = "apply ended without a removal outcome"


# --------------------------------------------------------------------------
# Reporting


def _counts(entries: list[dict[str, Any]]) -> dict[str, int]:
    counts = {
        "worktrees": len(entries),
        "removable": 0,
        "retained": 0,
        "recovery_pending": 0,
        "removed": 0,
        "pruned": 0,
        "failed": 0,
    }
    for entry in entries:
        if entry["decision"] == "recovery_pending":
            counts["recovery_pending"] += 1
        elif entry["decision"] == "retain":
            counts["retained"] += 1
        elif entry["decision"] in {"remove", "prune"}:
            counts["removable"] += 1
        outcome = entry.get("outcome")
        if outcome == "removed":
            counts["removed"] += 1
        elif outcome == "pruned":
            counts["pruned"] += 1
        elif outcome == "failed":
            counts["failed"] += 1
    return counts


def format_human(repo: Path, into: str, entries: list[dict[str, Any]], *, applied: bool) -> str:
    counts = _counts(entries)
    mode = "apply" if applied else "report"
    lines = [
        f"worktree gc ({mode}): {repo}  into={into}",
        f"  worktrees : {counts['worktrees']}",
        f"  removable : {counts['removable']}",
        f"  retained  : {counts['retained']}",
        f"  recovery pending : {counts['recovery_pending']}",
    ]
    if applied:
        lines.append(
            f"  removed {counts['removed']}, pruned {counts['pruned']}, "
            f"failed {counts['failed']}"
        )
    removable = [e for e in entries if e["decision"] in {"remove", "prune"}]
    retained = [e for e in entries if e["decision"] == "retain"]
    recovery_pending = [e for e in entries if e["decision"] == "recovery_pending"]
    if removable:
        lines.append("\n  removable worktrees:")
        for entry in removable:
            verb = entry.get("outcome") or f"would_{entry['decision']}"
            branch = entry["branch"] or "(detached)"
            kind = f" kind={entry['kind']}" if entry.get("kind") else ""
            size = f" size_bytes={entry['size_bytes']}" if entry.get("size_bytes") is not None else ""
            lines.append(f"    {verb:<14} {entry['path']}  branch={branch}{kind}{size}")
            if entry.get("error"):
                lines.append(f"                   error={entry['error']}")
    if retained:
        lines.append("\n  retained:")
        for entry in retained:
            branch = entry["branch"] or "(detached)"
            kind = f" kind={entry['kind']}" if entry.get("kind") else ""
            size = f" size_bytes={entry['size_bytes']}" if entry.get("size_bytes") is not None else ""
            lines.append(f"    {entry['path']}  branch={branch}{kind}{size}")
            lines.append(f"        why={entry['reason']}")
    if recovery_pending:
        lines.append("\n  recovery pending:")
        for entry in recovery_pending:
            lines.append(f"    {entry['path']}")
            lines.append(f"        why={entry['reason']}")
    if not applied and counts["removable"]:
        lines.append("\n  report only - nothing removed. Re-run with --apply to remove.")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Report (or with --apply, remove) git worktrees that are merged, "
            "clean, unowned by a live dispatch, and not checked out. "
            "Registered pool worktrees are evaluated by the full predicate; a directory "
            "merely named wt-N is ordinary litter. Read-only pool checkouts, including "
            "unregistered on-disk directories, are evaluated without a merge condition. "
            "Run after merging a worker branch "
            "into the integration branch. Owner-attested adoption is available "
            "with --adopt-for LABEL and requires --apply to remove seats."
        )
    )
    parser.add_argument(
        "repo",
        nargs="?",
        type=Path,
        default=Path.cwd(),
        help="Repository (or any of its worktrees) to sweep. Default: cwd.",
    )
    parser.add_argument(
        "--into",
        default="main",
        help="Integration branch for the merged check (default: main).",
    )
    parser.add_argument(
        "--ledger-dir",
        type=Path,
        default=None,
        help="Dispatch ledger runs directory "
        "(default: Goal Flight machine-state runs directory).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actually remove reclaimable worktrees. Default is report-only.",
    )
    parser.add_argument(
        "--only", metavar="PATH", action="append",
        help="Evaluate only this worktree path. Repeat to select multiple paths.",
    )
    parser.add_argument(
        "--only-file", metavar="FILE", type=Path, action="append",
        help=(
            "Select paths from a file of paths or disk steward TSV rows. "
            "Blank lines and # comments are ignored."
        ),
    )
    parser.add_argument("--retire-project", action="store_true", help="Retire seats held only by an unknown owner after controller liveness checks.")
    parser.add_argument("--dead-controller", help="Controller label required by --retire-project.")
    parser.add_argument("--adopt-for", metavar="LABEL", help="Adopt owner-unknown seats for the project's sole active controller.")
    parser.add_argument(
        "--deadline-s",
        type=float,
        default=None,
        help="Bound the scan and any removals to this many seconds.",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON.")
    parser.add_argument(
        "--drop-stale",
        metavar="ITEM",
        help=(
            "Drop one named stale item and exit. ITEM is either a registry "
            "occupancy-lock path whose lock file is missing, the canonical "
            "root occupancy lock with a proven stale holder, or one real "
            "admin directory under .git/worktrees whose readable gitdir names "
            "a checkout path that is absent. A missing, empty, unreadable, or "
            "unparsable gitdir is not proven absent, and a symlinked admin "
            "entry is never removed. The edit runs under the allocation lock, "
            "the mutation lock, and the registry mutex. Other admin directories "
            "are left in "
            "place. The command refuses if the item is no longer stale or "
            "the checkout cannot be proven missing. The operator is "
            "responsible for verifying no process from that seat is running "
            "(for example after a reboot) before using this action. Run this "
            "from a process whose ancestors are outside the canonical checkout "
            "(for example, cd /tmp before invoking it)."
        ),
    )
    return parser


def terminal_dry_run(
    repo: Path,
    *,
    into: str = "main",
    ledger_dir: Path | None = None,
    deadline: float | None = None,
) -> dict[str, Any]:
    """Return the same report used by the CLI, without mutating the repository."""
    repo = Path(repo).resolve()
    ledger_dir = ledger_dir or goalflight_ledger.runs_dir(create=False)
    listed, list_error = list_worktrees(repo, deadline=deadline)
    if list_error is not None:
        return {"schema": SCHEMA, "repo": str(repo), "mode": "report", "error": list_error}
    main_path = main_worktree_path(repo, deadline=deadline)
    current_checkout, current_error = current_checkout_path(repo, deadline=deadline)
    ledger_index = ledger_index_for_dir(ledger_dir, deadline=deadline)
    commits = {str(entry.get("head")) for entry in listed if entry.get("head")}
    keep_ref_batch = _keep_ref_reachability_batch(
        repo, commits, deadline=deadline
    )
    pending_intent_paths = _pending_intent_paths(repo)
    entries = [
        evaluate_seat(
            repo, entry, into=into, ledger_dir=ledger_dir,
            main_path=main_path, current_checkout=current_checkout,
            current_error=current_error, ledger_index=ledger_index,
            keep_ref_batch=keep_ref_batch, deadline=deadline,
            pending_intent_paths=pending_intent_paths,
        )[0]
        for entry in listed
    ]
    entries.extend(
        _unregistered_read_only_entries(
            repo,
            listed,
            project_root=Path(main_path) if main_path is not None else repo,
            ledger_dir=ledger_dir,
            ledger_index=ledger_index,
            current_checkout=current_checkout,
            current_error=current_error,
            deadline=deadline,
        )
    )
    return {
        "schema": SCHEMA,
        "repo": str(repo),
        "into": into,
        "ledger_dir": str(ledger_dir),
        "mode": "report",
        **_counts(entries),
        "entries": entries,
    }


def main(
    argv: list[str] | None = None,
    *,
    goalflight_managed_only: bool = False,
    _exclude_pool_seats: bool = False,
    _initial_ledger_index: LedgerIndex | None = None,
    deadline: float | None = None,
    _process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    _fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    _open_file_census: Callable[[Path], bool | None] | None = None,
    _snapshot_retry_attempt: int = 0,
) -> int:
    args = build_parser().parse_args(argv)
    if args.retire_project and (not args.apply or not args.dead_controller):
        print("--retire-project requires --apply and --dead-controller LABEL", file=sys.stderr)
        return 2
    if args.dead_controller and not args.retire_project:
        print("--dead-controller is valid only with --retire-project", file=sys.stderr)
        return 2
    if args.adopt_for and args.retire_project:
        print("--adopt-for cannot be combined with --retire-project", file=sys.stderr)
        return 2
    only_paths = None
    if args.only is not None or args.only_file is not None:
        if args.drop_stale:
            print("--only and --only-file cannot be combined with --drop-stale", file=sys.stderr)
            return 2
        only_paths = {_resolve(path) for path in (args.only or [])}
        for path_file in args.only_file or []:
            try:
                lines = path_file.read_text(encoding="utf-8").splitlines()
            except (OSError, UnicodeError) as exc:
                print(f"cannot read --only-file {path_file}: {exc}", file=sys.stderr)
                return 2
            for line in lines:
                line = line.strip()
                if line and not line.startswith("#"):
                    # Disk steward rows are size, category, and the full path.
                    fields = line.split("\t", 2)
                    if (
                        len(fields) == 3
                        and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", fields[0])
                        and os.path.isabs(fields[2])
                    ):
                        line = fields[2]
                    only_paths.add(_resolve(line))
    repo = args.repo.resolve()
    if args.drop_stale:
        try:
            detail = goalflight_worktree_pool.drop_one_stale_worktree_item(
                repo, args.drop_stale
            )
        except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
            blockers = getattr(exc, "blockers", None)
            if args.json and blockers is not None:
                print(json.dumps({
                    "schema": SCHEMA,
                    "repo": str(repo),
                    "ok": False,
                    "error": str(exc),
                    "blocker_count": len(blockers),
                    "blockers": blockers,
                }, indent=2, sort_keys=True))
                return 1
            print(str(exc), file=sys.stderr)
            return 1
        print(detail)
        return 0
    ledger_dir = args.ledger_dir or goalflight_ledger.runs_dir(create=False)
    deadline = deadline if deadline is not None else (
        time.monotonic() + max(0.0, args.deadline_s)
        if args.deadline_s is not None
        else None
    )

    # Keep the full recursive open-file check, but defer it until a candidate
    # passes the cheaper gates and is quarantined for removal. On this laptop,
    # `lsof -a +D` took 18.48 s for the large s-2 seat; 40 such scans would
    # take about 739.2 s serially. A repeat host-wide all-files listing exceeded
    # 45 s, so the targeted check runs only for removal candidates. It still
    # checks all open descriptors, including ones whose process cwd is elsewhere.
    source_cwd_census = _fresh_process_cwd_census or _process_cwd_census
    cwd_snapshot_read = False
    cwd_snapshot: list[tuple[int, str]] | None = None

    def shared_cwd_census() -> list[tuple[int, str]] | None:
        nonlocal cwd_snapshot_read, cwd_snapshot
        if not cwd_snapshot_read:
            cwd_snapshot_read = True
            if source_cwd_census is not None:
                cwd_snapshot = source_cwd_census()
            else:
                remaining = _remaining_timeout(deadline)
                if remaining is not None and remaining <= 0:
                    cwd_snapshot = None
                else:
                    timeout_s = min(30.0, remaining if remaining is not None else 30.0)
                    cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
                        timeout_s=timeout_s, deadline=deadline,
                    )
        return cwd_snapshot

    _process_cwd_census = shared_cwd_census
    _fresh_process_cwd_census = shared_cwd_census
    defer_open_file_census = args.apply and _open_file_census is None

    pending_recovery_seats: set[str] = set()
    if args.apply and (args.adopt_for or args.retire_project):
        for recovery in _restore_interrupted_retirements(
            repo, deadline=deadline, process_cwd_census=_process_cwd_census,
            open_file_census=_open_file_census,
            only_paths=only_paths,
        ):
            print(recovery, file=sys.stderr)
        pending_recovery_seats = _pending_intent_seats(repo)

    upstream = _git(
        repo,
        "rev-parse",
        "--abbrev-ref",
        "--symbolic-full-name",
        "--verify",
        f"{args.into}@{{upstream}}",
        timeout=_remaining_timeout(deadline),
        deadline=deadline,
    )
    if upstream.returncode == 0:
        upstream_ref = upstream.stdout.strip()
        local_ancestor = _git(
            repo,
            "merge-base",
            "--is-ancestor",
            args.into,
            upstream_ref,
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
        upstream_ancestor = _git(
            repo,
            "merge-base",
            "--is-ancestor",
            upstream_ref,
            args.into,
            timeout=_remaining_timeout(deadline),
            deadline=deadline,
        )
        if local_ancestor.returncode == upstream_ancestor.returncode == 1:
            print(
                f"warning: integration ref {args.into!r} has diverged from "
                f"upstream {upstream_ref!r}",
                file=sys.stderr,
            )

    listed, list_error = list_worktrees(repo, deadline=deadline)
    if list_error is not None:
        print(f"cannot list worktrees for {repo}: {list_error}", file=sys.stderr)
        return 1
    candidates = (
        listed if only_paths is None
        else [item for item in listed if _resolve(item["path"]) in only_paths]
    )
    if _exclude_pool_seats:
        managed_root = goalflight_worktree_pool.repository_worktree_root(repo).resolve()
        candidates = [
            item for item in candidates
            if not (
                Path(item["path"]).resolve().parent == managed_root
                and goalflight_worktree_pool.is_captive_seat_name(
                    Path(item["path"]).name
                )
            )
        ]
    listed_heads = {
        str(item.get("head"))
        for item in candidates
        if isinstance(item.get("head"), str)
        and re.fullmatch(r"[0-9a-fA-F]{40,64}", str(item["head"]))
    }
    keep_ref_batch = _keep_ref_reachability_batch(
        repo, listed_heads, deadline=deadline
    )
    main_path = main_worktree_path(repo, deadline=deadline)
    current_checkout, current_error = current_checkout_path(repo, deadline=deadline)
    ledger_index = (
        _initial_ledger_index
        if _initial_ledger_index is not None
        else ledger_index_for_dir(ledger_dir, deadline=deadline)
    )
    pending_intent_paths = _pending_intent_paths(repo) if candidates else set()

    if args.retire_project:
        try:
            canonical_root = goalflight_task.resolve_project_root_for_read(str(repo))
            if canonical_root is None:
                print("retirement refused: project journal root could not be resolved", file=sys.stderr)
                return 1
            lease_records = [
                dict(row) for row in _read_journal_rows_readonly(
                    canonical_root,
                    "SELECT * FROM controller_leases WHERE project_root = ? AND label = ? "
                    "ORDER BY label, generation",
                    (str(canonical_root), args.dead_controller),
                    deadline=deadline,
                )
            ]
            if not lease_records:
                print(f"retirement refused: controller {args.dead_controller!r} has no lease history in this project", file=sys.stderr)
                return 1
            if any(row.get("state") == goalflight_journal.LEASE_ACTIVE for row in lease_records):
                print(f"retirement refused: controller {args.dead_controller!r} has an ACTIVE lease", file=sys.stderr)
                return 1
            generations = {int(row["generation"]) for row in lease_records}
            for row in lease_records:
                pid = row.get("pid")
                token = row.get("start_token")
                if not isinstance(pid, int) or isinstance(pid, bool) or not isinstance(token, str) or not token:
                    print("retirement refused: controller supervisor is live or its identity is unknown", file=sys.stderr)
                    return 1
                identity_live = goalflight_compat.process_identity_matches(pid, token)
                if identity_live is not False:
                    supervisor_state, had_slot = goalflight_wake.supervisor_slot_probe(
                        canonical_root,
                        controller_label=args.dead_controller,
                        generation_key=str(row.get("nonce") or ""),
                        prune_dead=False,
                    )
                    if not had_slot:
                        supervisor_state = goalflight_wake.supervisor_generation_state(
                            canonical_root,
                            controller_label=args.dead_controller,
                            lease_nonce=str(row.get("nonce") or ""),
                        )
                    if supervisor_state != goalflight_wake.SUPERVISOR_ABSENT:
                        print("retirement refused: supervisor slot is live or its identity is unknown", file=sys.stderr)
                        return 1
                    coverage = _read_journal_rows_readonly(
                        canonical_root,
                        "SELECT pid, start_token FROM listener_coverage "
                        "WHERE project_root = ? AND label = ? AND lease_generation = ?",
                        (str(canonical_root), args.dead_controller, int(row["generation"])),
                        deadline=deadline,
                    )
                    if any(
                        not isinstance(item["pid"], int)
                        or not isinstance(item["start_token"], str)
                        or goalflight_compat.process_identity_matches(
                            item["pid"], item["start_token"]
                        ) is not False
                        for item in coverage
                    ):
                        print("retirement refused: listener or supervisor coverage is live or its identity is unknown", file=sys.stderr)
                        return 1
                    print("retirement refused: controller supervisor is live or its identity is unknown", file=sys.stderr)
                    return 1
                supervisor_state, _had_slot = goalflight_wake.supervisor_slot_probe(
                    canonical_root,
                    controller_label=args.dead_controller,
                    generation_key=str(row.get("nonce") or ""),
                    prune_dead=False,
                )
                if not _had_slot:
                    supervisor_state = goalflight_wake.supervisor_generation_state(
                        canonical_root,
                        controller_label=args.dead_controller,
                        lease_nonce=str(row.get("nonce") or ""),
                    )
                if supervisor_state != goalflight_wake.SUPERVISOR_ABSENT:
                    print("retirement refused: supervisor slot is live or its identity is unknown", file=sys.stderr)
                    return 1
            placeholders = ",".join("?" for _ in generations)
            coverage_rows = _read_journal_rows_readonly(
                canonical_root,
                f"SELECT pid, start_token FROM listener_coverage WHERE project_root = ? AND label = ? AND lease_generation IN ({placeholders})",
                (str(canonical_root), args.dead_controller, *sorted(generations)),
                deadline=deadline,
            )
            for coverage in coverage_rows:
                pid, token = coverage["pid"], coverage["start_token"]
                if not isinstance(pid, int) or not isinstance(token, str) or goalflight_compat.process_identity_matches(pid, token) is not False:
                    print("retirement refused: listener or supervisor coverage is live or its identity is unknown", file=sys.stderr)
                    return 1
            for row in lease_records:
                pid = row.get("pid")
                token = row.get("start_token")
                if (
                    not isinstance(pid, int)
                    or not isinstance(token, str)
                    or not token
                    or goalflight_compat.process_identity_matches(pid, token) is not False
                ):
                    print("retirement refused: controller supervisor is live or its identity is unknown", file=sys.stderr)
                    return 1
        except Exception as exc:
            print(f"retirement refused: project journal could not be verified ({exc})", file=sys.stderr)
            return 1

    ownership_override: dict[str, dict[str, Any]] = {}
    quarantine_trees: dict[str, str] = {}
    ignored_payloads: dict[str, list[str]] = {}
    ignored_manifests: dict[str, tuple[tuple[object, ...], ...]] = {}
    quarantine_sparse: dict[str, bool] = {}
    quarantine_paths: dict[str, str] = {}
    retirement_records: dict[str, dict[str, Any]] = {}
    selected_evidence: dict[str, dict[str, Any]] = {}

    if args.adopt_for:
        try:
            if _active_controller_authorization(repo, args.adopt_for, deadline=deadline) is None:
                print(f"adoption refused: {args.adopt_for!r} is not the project's sole live ACTIVE controller", file=sys.stderr)
                return 1
        except Exception as exc:
            if (
                not args.apply
                and "project journal changed during read-only snapshot" in str(exc)
                and _snapshot_retry_attempt < 2
                and (deadline is None or _remaining_timeout(deadline) > 0)
            ):
                delay = random.uniform(0.01, 0.05)
                if deadline is not None:
                    delay = min(delay, _remaining_timeout(deadline) or 0.0)
                if delay:
                    time.sleep(delay)
                return main(
                    argv,
                    goalflight_managed_only=goalflight_managed_only,
                    deadline=deadline,
                    _process_cwd_census=_process_cwd_census,
                    _fresh_process_cwd_census=_fresh_process_cwd_census,
                    _open_file_census=_open_file_census,
                    _snapshot_retry_attempt=_snapshot_retry_attempt + 1,
                )
            print(f"adoption refused: project journal could not be verified ({exc})", file=sys.stderr)
            return 1

    def evaluate_for_command(
        candidate: dict[str, Any], *, held_lock=None,
        action_deadline: float | None = deadline,
        selected: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        path = str(candidate["path"])
        snapshot = (
            ledger_index_for_dir(ledger_dir, deadline=action_deadline)
            if selected is not None else ledger_index
        )
        fresh_checkout, fresh_error = (
            current_checkout_path(repo, deadline=action_deadline)
            if selected is not None else (current_checkout, current_error)
        )
        return evaluate_seat(
            repo, candidate, into=args.into, ledger_dir=ledger_dir,
            main_path=main_path, current_checkout=fresh_checkout,
            current_error=fresh_error, ledger_index=snapshot,
            keep_ref_batch=keep_ref_batch, deadline=action_deadline,
            goalflight_managed_only=goalflight_managed_only,
            adoption_label=args.adopt_for,
            retirement_label=(args.dead_controller if args.retire_project else None),
            held_lock=held_lock,
            expected_ownership=(selected or {}).get("ownership"),
            expected_activity=(selected or {}).get("activity_snapshot"),
            process_cwd_census=_fresh_process_cwd_census or _process_cwd_census,
            open_file_census=_open_file_census,
            check_open_files=not defer_open_file_census,
            pending_intent_paths=pending_intent_paths if selected is None else None,
        )

    def prepare_attested_apply(
        candidate: dict[str, Any], decision: dict[str, Any], evidence: dict[str, Any],
        action_deadline: float,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Start apply-only mutations after its locked read-only decision."""
        if decision.get("decision") not in {"remove", "prune"} or not evidence.get("attestation"):
            return decision, evidence
        path = str(candidate["path"])
        head = str(evidence.get("head") or "")
        head_ref = str(evidence.get("head_ref") or "")
        if not head or not head_ref:
            decision.update(decision="retain", reason="attested head keep-ref evidence is unavailable")
            return decision, evidence
        existing = _git(
            repo, "rev-parse", "--verify", "--quiet", f"{head_ref}^{{commit}}",
            timeout=_remaining_timeout(action_deadline), deadline=action_deadline,
        )
        if existing.returncode == 0:
            if existing.stdout.strip() != head:
                decision.update(decision="retain", reason="head keep ref already pins a different commit")
                return decision, evidence
        elif existing.returncode == 1:
            pinned = _git(repo, "update-ref", head_ref, head, "", deadline=action_deadline)
            if pinned.returncode != 0:
                decision.update(decision="retain", reason="head keep ref could not be pinned")
                return decision, evidence
        else:
            decision.update(decision="retain", reason="head keep ref could not be inspected")
            return decision, evidence

        attestation = dict(evidence["attestation"])
        attestation["activity_snapshot"] = evidence.get("activity_snapshot")
        ownership_override[path] = attestation
        quarantine_trees[path] = head
        quarantine_paths[path] = str(
            Path(path).with_name(f".retiring-{Path(path).name}-{uuid.uuid4().hex}")
        )
        quarantine_sparse[path] = bool(evidence.get("sparse_checkout_enabled"))
        owner = evidence.get("owner")
        ownership = evidence.get("ownership")
        dispatch_id = str(evidence.get("dispatch_id") or (owner[0] if owner else "-"))
        pid = owner[1] if owner else (ownership or {}).get("lock_pid", "-")
        token = owner[2] if owner else (ownership or {}).get("lock_start_token", "-")
        retirement_records[path] = {
            "head": head, "head_ref": head_ref, "quarantine_ref": "-",
            "dispatch_id": dispatch_id, "pid": pid, "pid_token": token,
            "ownership": ownership, "label": args.adopt_for or args.dead_controller,
            "retirement_path": quarantine_paths[path],
            "reason": str(decision.get("reason") or "selected after owner checks"),
            "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        return decision, evidence

    def evaluate_for_apply(candidate: dict[str, Any], held_lock, action_deadline: float):
        path = str(candidate["path"])
        result, evidence = evaluate_for_command(
            candidate, held_lock=held_lock, action_deadline=action_deadline,
            selected=selected_evidence.get(path, {}),
        )
        if result.get("decision") in {"remove", "prune"}:
            result, evidence = prepare_attested_apply(
                candidate, result, evidence, action_deadline
            )
        if result.get("decision") in {"remove", "prune"}:
            selected_evidence[path] = evidence
        else:
            ownership_override.pop(path, None)
        return result

    entries = []
    for entry in candidates:
        path = str(entry["path"])
        if any(_same_path(path, seat) for seat in pending_recovery_seats):
            entries.append({
                **entry, "decision": "retain", "outcome": "retained",
                "reason": "pending recovery intent; retaining checkout for recovery",
            })
            continue
        decision, evidence = evaluate_for_command(entry)
        entries.append(decision)
        selected_evidence[path] = evidence

    entries.extend(
        _unregistered_read_only_entries(
            repo, listed,
            project_root=Path(main_path) if main_path is not None else repo,
            ledger_dir=ledger_dir, ledger_index=ledger_index,
            current_checkout=current_checkout, current_error=current_error,
            deadline=deadline,
            **(
                {"process_cwd_census": _process_cwd_census}
                if _process_cwd_census is not None else {}
            ),
            **(
                {"open_file_census": _open_file_census}
                if _open_file_census is not None else {}
            ),
            check_open_files=not defer_open_file_census,
            only_paths=only_paths,
        )
    )
    if only_paths is not None:
        matched_paths = {_resolve(entry["path"]) for entry in entries}
        for path in sorted(only_paths - matched_paths):
            print(f"skipping {path}: not a worktree of {repo}", file=sys.stderr)

    if not ledger_index.unreadable:
        project_root = Path(main_path) if main_path is not None else repo
        worktrees = [item for item in listed if item["path"] != main_path]
        worktrees.extend(item for item in entries if item.get("kind") == "unregistered-read-only")
        for record in ledger_index.records:
            if _deadline_expired(deadline):
                break
            states = _record_states(record)
            if (
                not states or "unreadable" in states
                or not _record_is_nonterminal(record)
                or _record_has_usable_path(record, ledger_index=ledger_index)
                or _record_project_root_matches(
                    record, project_root, identity_cache=ledger_index.repository_identities,
                    ledger_index=ledger_index, deadline=deadline,
                ) is False
                or any(
                    _pathless_record_names_worktree(
                        record, entry["path"], entry.get("branch") or ""
                    )
                    or _record_cwd_matches(record, entry["path"], ledger_index=ledger_index)
                    for entry in worktrees
                )
                or not _pathless_orphan_safe(record, ledger_index)
            ):
                continue
            dispatch_id = record.get("dispatch_id") or "<unknown>"
            print(
                f"orphan non-terminal dispatch row {dispatch_id}: no worktree match in {repo}",
                file=sys.stderr,
            )

    if args.apply:
        apply_removals(
            repo,
            entries,
            into=args.into,
            ledger_dir=ledger_dir,
            main_path=main_path,
            current_checkout=current_checkout,
            current_error=current_error,
            ownership_override=ownership_override,
            quarantine_trees=quarantine_trees,
            ignored_payloads=ignored_payloads,
            ignored_manifests=ignored_manifests,
            quarantine_sparse=quarantine_sparse,
            quarantine_paths=quarantine_paths,
            pending_intent_seats=pending_recovery_seats,
            evaluate_callback=evaluate_for_apply,
            keep_ref_batch=keep_ref_batch,
            goalflight_managed_only=goalflight_managed_only,
            deadline=deadline,
            **(
                {"process_cwd_census": _process_cwd_census}
                if _process_cwd_census is not None else {}
            ),
            **(
                {"fresh_process_cwd_census": _fresh_process_cwd_census}
                if _fresh_process_cwd_census is not None else {}
            ),
            **({"open_file_census": _open_file_census} if _open_file_census is not None else {}),
            check_open_files=not defer_open_file_census,
        )
        for entry in entries:
            if entry["decision"] == "retain" and "outcome" not in entry:
                entry["outcome"] = "retained"
        for entry in entries:
            if entry["decision"] not in {"remove", "prune"}:
                continue
            if entry.get("outcome") in {"removed", "pruned"}:
                continue
            if entry.get("error"):
                entry["reason"] = str(entry["error"])
            elif not entry.get("reason"):
                entry["reason"] = "apply pass did not remove this seat"

    for entry in entries:
        if entry.get("decision") != "retain" or str(entry.get("reason") or "").strip():
            continue
        conditions = entry.get("conditions", {})
        blockers = [
            f"{name}: {condition.get('reason') or 'not proven safe'}"
            for name, condition in conditions.items()
            if isinstance(condition, dict) and condition.get("verdict") != YES
        ]
        entry["reason"] = (
            "; ".join(blockers)
            if blockers
            else "retained because no removal safety decision was recorded"
        )

    report = {
        "schema": SCHEMA,
        "repo": str(repo),
        "into": args.into,
        "ledger_dir": str(ledger_dir),
        "mode": "apply" if args.apply else "report",
        **_counts(entries),
        "entries": entries,
    }
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(format_human(repo, args.into, entries, applied=bool(args.apply)))
    if args.retire_project or (args.adopt_for and args.apply):
        log_path = Path.home() / ".goal-flight" / "dispatch-retention.log"
        lines = []
        for path, pins in retirement_records.items():
            entry = next((e for e in entries if _same_path(str(e["path"]), path)), {})
            reason = str(entry.get("error") or entry.get("reason") or pins.get("reason") or "not selected")
            result = str(entry.get("outcome") or entry.get("decision") or "retained")
            if args.adopt_for:
                fields = {
                    "repo": str(repo), "label": pins["label"], "seat": path,
                    "dispatch_id": pins["dispatch_id"], "pid": pins["pid"],
                    "start_token": pins["pid_token"],
                    "pid_dead": "true" if pins["pid"] != "-" and pins["pid_token"] != "-" else "-",
                    "ownership": pins.get("ownership"),
                    "HEAD": pins["head"], "head_keep_ref": pins["head_ref"],
                    "quarantine_keep_ref": pins["quarantine_ref"] or "-",
                    "result": result, "reason": reason,
                }
                try:
                    _append_adoption_audit(log_path, record_type="outcome", fields=fields)
                except OSError as exc:
                    print(f"adoption outcome audit write failed: {exc}", file=sys.stderr)
                    return 1
                print(" ".join(f"{key}={value}" for key, value in fields.items()), file=sys.stderr)
                continue
            if args.retire_project:
                line = (
                    f"repo={_audit_path_token(str(repo))} seat={_audit_path_token(path)} HEAD={pins['head']} "
                    f"head_keep_ref={pins['head_ref']} "
                    f"quarantine_keep_ref={pins['quarantine_ref'] or '-'} "
                    f"result={result} reason={reason}"
                )
            print(line, file=sys.stderr)
            lines.append(line)
        if lines:
            try:
                log_path.parent.mkdir(parents=True, exist_ok=True)
                with log_path.open("a", encoding="utf-8") as log:
                    log.write("\n".join(lines) + "\n")
                    log.flush()
                    os.fsync(log.fileno())
            except OSError as exc:
                print(f"retirement log write failed: {exc}", file=sys.stderr)
                return 1
    if args.apply and report["failed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
