#!/usr/bin/env python3
"""Find git checkouts (and folders) that hold their own disk, and say whether each is safe to delete.

Why: `du` counts a cloned block once per clone, so it cannot tell a cheap `cp -c` seat from a
full `git worktree add` checkout, and it overstates what deleting a cloned tree frees.  APFS can
answer directly: getattrlist(ATTR_CMNEXT_PRIVATESIZE) returns the bytes of a file that are not
trapped inside a clone or a snapshot.  Summed over a checkout, that is what deleting it frees NOW.

  private ~= allocated  -> NON-COW: the checkout owns its blocks; deleting it frees them
  private ~= 0          -> shared: its blocks are also held by a clone, a clone source, or a
                           local APFS snapshot, so deleting it frees little today

"shared" is not proof of "made with cp -c": the source of a clone and anything older than the
newest local snapshot also read ~0.  The figure answers "what would deleting this free", which is
the question for cleanup.

Hard links: a file with st_nlink > 1 (e.g. objects of a local `git clone`) is counted once per
inode and contributes 0 private bytes, because deleting one link frees nothing while another
exists.  Its bytes are reported separately as `hardlinked_gb`.

Safety verdict (checkout rows).  Every git call is read-only and runs no repo code: an explicit
--git-dir, --no-optional-locks, --no-replace-objects, no fsmonitor, no hooks, no signature
checks, filter drivers replaced by `cat`, status never enters submodules, and inherited GIT_*
variables stripped (except config-scope ones).  `link` is
repo, linked (a `git worktree add` checkout), separate (submodule, --separate-git-dir or a
symlinked .git: checked like a repo) or orphan.
  SAFE   = nothing in this checkout exists only here, by these checks: no dirty or untracked
           files, no live open files, old enough, and its commits are safe elsewhere.
  REVIEW = one or more `reasons`:
    dirty               uncommitted or untracked files (`git status`, counted, never printed)
    ignored-data        gitignored entries other than rebuildable caches/environments
                        (an ignored docs-private/ or build/ may be the only copy of results)
    ignored-data-large  that ignored data is above --salvage-max-gb (too big to tar on the way out)
    untracked-large     untracked files above --salvage-max-gb: tarring them would move, not free,
                        the bytes, and big run results are data (column untracked_gb; a lower
                        bound once past the cap)
    salvage-large       untracked + ignored data + changed tracked files (working-tree size plus
                        index blob size, which the --binary patches carry) above --salvage-max-gb
    unsafe-path         an ignored entry name holds a newline, so it can't go on a plan line
    hidden-index-flags  assume-unchanged entries, or skip-worktree entries whose file is on disk,
                        which hide changes from status (a sparse seat's absent files don't count)
    unpushed, no-remote repo/separate: commits on ANY ref (`--all`: branches, tags, notes, stash,
                        pins like refs/goalflight/keep/*, worktree HEADs) not on the DEFAULT-BRANCH
                        tracking ref (HEAD, else main, else master) of a NETWORK remote; other
                        tracking refs can vanish upstream, so they don't count.  A remote counts only if all its fetch and push URLs
                        (after insteadOf) are http(s)/ssh/git:// or scp-style host:path and hold
                        local paths and file:// never count.  LIMITS:
                        tracking refs are trusted as they are (no network call), and an ssh URL
                        that points at another machine's seat still counts as network.
                        (a ref pinned inside a disposable clone is not safekeeping, so it blocks)
    stash               repo/separate: a stash entry exists
    stash-reflog        more than one stash entry: older ones live only in the reflog
    detached-commits    linked worktree: commits reachable only from its detached HEAD
                        (its branch commits and stash live in the main repo, so they don't block)
    worktree-refs       linked worktree: per-worktree refs (refs/worktree/*, refs/bisect/*)
    locked              linked worktree that is locked
    open, open-unknown  some process has a file open under it (libproc on macOS, lsof fallback),
                        or neither API is available; only this user's processes are scanned
    orphan              worktree whose gitdir (or its main repo) is gone: commits may be gone too
    primary             a repo directly under a --primary-root (default ~/Repos): a source checkout
    hosts-worktrees     repo whose .git administers a linked worktree that is locked or whose
                        .git file still points back at it (copied admin entries don't count)
    orphan-module       a submodule repo in .git/modules/** that has no checkout row this run
    submodule           a submodule checkout: never planned (the minter doesn't re-mint them);
                        on its own it does not block the parent
    filter-driver       a filter driver is configured (e.g. git-lfs: unpushed LFS objects can't
                        be checked cheaply)
    alternates-source   another audited checkout borrows objects from this one (alternates,
                        followed transitively; borrowers outside the scanned roots are not seen)
    borrow-edges-unknown the plan-time borrower census found an unreadable alternates
                        file; all rows are held because any one of them could borrow from any other
    remote-ci-seat      under a `remote-ci-managed` dir: goal-flight's lease logic owns removal
    protected           at, under or containing a --protect path (always installed tooling and
                        package-manager paths such as ~/.goal-flight/skill, ~/.claude, ~/.codex,
                        ~/.gstack, /opt/homebrew and /usr/local/Homebrew)
    recent              newest write is younger than --stale-days
    nested-review       a checkout nested inside it is REVIEW (deleting this deletes that)
    git-error           a git call failed or timed out

`--dirs ROOT` sizes plain folders: every directory --dirs-depth below ROOT is a `dir` row that
excludes nested checkouts, which have their own rows; no verdict.

Efficient trawl:
  * discovery walks each root to --max-depth with os.scandir, prunes heavy or excluded names,
    and stops at a checkout (measuring it finds the checkouts nested inside, at any depth);
  * inside a checkout every byte is counted;
  * every file of >= --big-mib is measured exactly (big files dominate the bytes);
  * small files are sampled 1 in --sample-every (the first one always), and their private fraction
    is scaled to the small-file total; --exact measures every file;
  * nested checkouts are their own rows and never counted in their parent;
  * rows are measured on --jobs threads (the ctypes and git calls release the GIL).

macOS/APFS only for the private size; elsewhere (or if the call fails) the allocated size is used
and the row is marked `api=fallback`.

On macOS the default libproc scan checks vnode descriptors, the process cwd, and the executable.
`--open-scan thorough` also walks mapped file regions. The default misses a process that mmaps a
checkout file, closes the fd, has its cwd elsewhere, and whose executable is elsewhere. That is
acceptable because SAFE also requires no writes for 7 days; cautious scans can opt into
`--open-scan thorough`. Neither mode covers thread-specific cwds or fileports.

The tool never deletes anything.  --delete-plan prints a shell script to review and run by hand.
The table view also prints a CLEANUP TARGETS section on stderr (stdout stays a clean TSV): the
full-bytes (NON-COW) checkouts that are SAFE or SALVAGE, biggest first, then what is on HOLD.

Tiers (column `tier`; `reasons` still lists every blocker):
  SAFE     nothing here exists only in this folder: delete it.
  SALVAGE  every blocker can be saved cheaply first: dirty -> patch + untracked tar; unpushed,
           no-remote, stash, worktree-refs, detached-commits -> git bundle; ignored-data below
           --salvage-max-gb -> tar.  --delete-plan writes the save commands, chained with `&&`
           before the delete, into --salvage-dir.
  HOLD     anything else (open, recent, protected, remote-ci-seat, locked, hosts-worktrees,
           alternates-source, borrow-edges-unknown, submodule, filter-driver,
           git-error, orphan,
           nested-review, ignored-data-large, hidden-index-flags, orphan-module, stash-reflog,
           unsafe-path): never planned.

Recipes:
  # old checkouts under a repo's docs-private that are safe to delete, one path per line
  goalflight_cow_audit.py --root ~/Repos/<repo>/docs-private --older-than-days 7 --verdict SAFE --paths-only
  # reviewable salvage-then-delete script for SAFE and SALVAGE full-bytes seats (executes nothing)
  goalflight_cow_audit.py --root <seat-parent> --older-than-days 7 --delete-plan > plan.sh
  # which folders under ~ hold at least 1 GB of their own
  goalflight_cow_audit.py --dirs ~ --dirs-depth 2 --min-gb 1
  # checkouts outside the expected places (docs-private, /tmp, stray clones): see the MISPLACED block
  goalflight_cow_audit.py --wide --min-gb 0.05

Usage:
  goalflight_cow_audit.py [--root DIR ...] [--dirs DIR ...] [--min-gb 0.5]
                          [--verdict SAFE|REVIEW] [--older-than-days N] [--json|--paths-only|--delete-plan]
Default roots (only when neither --root nor --dirs is given): ~/Repos and ~/.goal-flight.
"""

from __future__ import annotations

import argparse
import ctypes
import ctypes.util
import errno
import fnmatch
import glob
import json
import os
import re
import shlex
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from functools import lru_cache, wraps

ATTR_BIT_MAP_COUNT = 5
ATTR_CMNEXT_PRIVATESIZE = 0x00000008
FSOPT_NOFOLLOW = 0x00000001
FSOPT_ATTR_CMN_EXTENDED = 0x00000020
# Pruned during DISCOVERY only (never searched for checkouts); bytes inside a checkout always count.
# docs-private is deliberately NOT here: old seats under a repo's docs-private are a main target.
CACHE_PRUNE = (".uv-cache", ".cache", "node_modules", ".npm", ".cargo", "site-packages", ".venv",
               "venv", "__pycache__", ".tox", ".mypy_cache", ".pytest_cache")
DISCOVERY_PRUNE = {"node_modules", ".venv", "venv", "__pycache__", "Library", ".Trash", ".cache", *CACHE_PRUNE}
QUICK_FILE_LIMIT = 2
GIT_TIMEOUT = 30
LSOF_TIMEOUT = 120
PROC_PIDLISTFDS = 1
PROC_PIDTBSDINFO = 3
PROC_UID_ONLY = 4
PROC_PIDREGIONPATHINFO = 8
PROC_PIDREGIONPATHINFO2 = 22
PROC_PIDVNODEPATHINFO = 9
PROC_PIDFDVNODEPATHINFO = 2
PROX_FDTYPE_VNODE = 1
PBI_UID_OFFSET, PBI_COMM_OFFSET, PBI_NFILES_OFFSET = 20, 48, 96
PBI_START_OFFSET = 120
VNODE_PATH_OFFSET, FD_VNODE_PATH_OFFSET = 152, 176
REGION_INFO_SIZE = 96
REGION_PATH_OFFSET = REGION_INFO_SIZE + VNODE_PATH_OFFSET
REGION_WITH_PATH_SIZE = REGION_PATH_OFFSET + 1024  # MAXPATHLEN
LIBPROC_BUFFER_RETRIES = 4
DEFAULT_SEAT_PARENTS = ("~/repos/ci-jobs/*", "~/Repos/ci-jobs/*", "~/scratch/*",
                        "~/ci-scratch/*", "~/*-runs/*")
# Inherited GIT_* variables (GIT_DIR, GIT_INDEX_FILE, GIT_OBJECT_DIRECTORY, ...) would redirect the
# audit's git calls; only these config-scope ones are kept.
_GIT_ENV_KEEP = {"GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM", "GIT_CONFIG_NOSYSTEM"}
REASON_ORDER = ("dirty", "ignored-data", "ignored-data-large", "untracked-large", "salvage-large", "unsafe-path", "hidden-index-flags", "unpushed", "no-remote", "stash", "stash-reflog",
                "detached-commits", "worktree-refs", "locked", "open", "open-unknown", "orphan",
                "hosts-worktrees", "primary", "orphan-module", "submodule", "filter-driver", "alternates-source", "borrow-edges-unknown", "remote-ci-seat", "protected", "recent", "git-error",
                "nested-review")
EXTRA_COLS = ("verdict", "reasons", "dirty", "unpushed", "remotes", "stash", "open", "link", "branch",
              "last_commit_utc", "detached", "ignored", "tier", "placement", "untracked_gb", "born_utc",
              "owner", "class")
# Where checkouts are supposed to live.  Anything else (docs-private, /tmp, research dirs, copies
# inside another checkout, stray clones in ~) is `misplaced`; placement never changes the tier.
DEFAULT_EXPECTED = (
    "~/Repos/*",  # primaries: immediate children only
    "~/Repos/*/worktrees/*", "~/Repos/*/.worktrees/*", "~/Repos/*/.claude/worktrees/*",
    "~/Repos/ci-jobs/*", "~/Repos/ci-jobs/*/tree",
    "~/Repos/ci-fixtures/*/*/*",  # shared CI fixture store
    "~/.goal-flight/worktrees/*",
    "~/.goal-flight/remote-ci-managed/*/seats/*/checkout",
    "~/.goal-flight/remote-ci-managed/repos/*/seats/*/checkout",
    "~/.goal-flight/remote-ci-managed/*/mirror*",
    "~/.goal-flight/skill",
)


def wide_roots() -> list[str]:
    """--wide adds these: home, /private/tmp and this user's TMPDIR (under /private/var/folders)."""
    return ["~", *(p for p in (_safe_realpath("/private/tmp"),
                               _safe_realpath(tempfile.gettempdir())) if p is not None)]


def tmp_roots() -> list[str]:
    return [p for p in (_safe_realpath("/private/tmp"),
                        _safe_realpath(tempfile.gettempdir())) if p is not None]


def _glob_match(path: str, pattern: str) -> bool:
    """fnmatch per path component, so `*` never crosses a `/` (`~/Repos/*` is children only)."""
    pp, gp = path.split(os.sep), pattern.split(os.sep)
    return len(pp) == len(gp) and all(fnmatch.fnmatchcase(a, b) for a, b in zip(pp, gp))
# Tiers.  SAFE: nothing to keep.  SALVAGE: every blocker is something the delete plan can save
# cheaply first (a patch + untracked tar for dirty files, a git bundle for local-only commits, a
# tar for small ignored data).  HOLD: everything else (live, owned by someone else, or not
# capturable by those three), so it is never planned.
#   Not salvageable although they sound like it: hidden-index-flags (git diff skips
#   assume-unchanged/skip-worktree files, so a patch would silently miss them), orphan-module
#   (a bundle of this repo does not contain the submodule repos), stash-reflog (stash entries
#   older than the newest live only in the reflog, which a bundle cannot carry).
SALVAGEABLE = {"dirty", "unpushed", "no-remote", "stash", "worktree-refs", "detached-commits", "ignored-data"}
BUNDLE_REASONS = {"unpushed", "no-remote", "stash", "worktree-refs", "detached-commits"}


# For GB-per-reason summaries a HOLD row counts once, under its most important HOLD reason (a
# salvageable reason such as no-remote never explains why a row is on HOLD).
HOLD_ORDER = ("open", "recent", "protected", "primary", "remote-ci-seat", "locked",
              "hosts-worktrees", "open-unknown", "orphan", "alternates-source", "borrow-edges-unknown", "submodule", "filter-driver",
              "orphan-module", "hidden-index-flags", "stash-reflog", "ignored-data-large", "untracked-large",
              "salvage-large", "unsafe-path",
              "nested-review", "git-error")


def tier_of(reasons: set[str]) -> str:
    if not reasons:
        return "SAFE"
    return "SALVAGE" if reasons <= SALVAGEABLE else "HOLD"
# Installed agent tooling and package-manager paths are protected, never seats.
DEFAULT_PROTECT = ("~/.goal-flight/skill", "~/.claude", "~/.codex", "~/.gstack",
                   "/opt/homebrew", "/usr/local/Homebrew")
# Ignored entries that can be rebuilt.  Only DIRECTORY components are matched (an ignored entry
# ending in "/" or a component before the last); a final file component is allowed only by the
# explicit file names/globs below.  `env`, `build`, `dist` and `target` are deliberately absent:
# simulation output lives in such directories.  Anything else ignored raises `ignored-data`.
REGENERABLE_DIRS = {".venv", "venv", "node_modules", "__pycache__", ".pytest_cache", ".mypy_cache",
                    ".ruff_cache", ".tox", ".nox", ".cache", ".eggs", "htmlcov", ".ipynb_checkpoints"}
REGENERABLE_DIR_GLOBS = ("*.egg-info",)
REGENERABLE_FILES = {".DS_Store", ".coverage"}
REGENERABLE_FILE_GLOBS = ("*.pyc", "*.pyo")


def _regenerable(entry: str, extra: frozenset = frozenset()) -> bool:
    """entry: one `!! ` path from git status porcelain v1 (a directory ends in '/'); extra: more
    directory names the owner opted in with --regenerable."""
    if entry.startswith('"') and entry.endswith('"'):
        entry = entry[1:-1]  # C-quoted name; the components we match contain no escapes
    parts = [c for c in entry.split("/") if c]
    if not parts:
        return False
    dirs, last = (parts, None) if entry.endswith("/") else (parts[:-1], parts[-1])
    if any(c in REGENERABLE_DIRS or c in extra or any(fnmatch.fnmatchcase(c, g) for g in REGENERABLE_DIR_GLOBS)
           for c in dirs):
        return True
    return last is not None and (last in REGENERABLE_FILES
                                 or any(fnmatch.fnmatchcase(last, g) for g in REGENERABLE_FILE_GLOBS))


class _AttrList(ctypes.Structure):
    _fields_ = [("bitmapcount", ctypes.c_ushort), ("reserved", ctypes.c_uint16),
                ("commonattr", ctypes.c_uint32), ("volattr", ctypes.c_uint32),
                ("dirattr", ctypes.c_uint32), ("fileattr", ctypes.c_uint32),
                ("forkattr", ctypes.c_uint32)]


class PrivateSize:
    """getattrlist(ATTR_CMNEXT_PRIVATESIZE); returns None when unavailable or not returned.

    Not thread-safe (one result buffer per instance): use one instance per thread (_thread_priv)."""

    def __init__(self) -> None:
        self._fn = None
        if sys.platform == "darwin":
            try:
                libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
                fn = libc.getattrlist
                fn.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_uint]
                fn.restype = ctypes.c_int
                self._fn = fn
            except (OSError, AttributeError):
                self._fn = None
        self._buf = ctypes.create_string_buffer(64)
        self._al = _AttrList(ATTR_BIT_MAP_COUNT, 0, 0, 0, 0, 0, ATTR_CMNEXT_PRIVATESIZE)

    def __call__(self, path: str) -> int | None:
        if self._fn is None:
            return None
        ctypes.memset(self._buf, 0, 64)
        rc = self._fn(os.fsencode(path), ctypes.byref(self._al), self._buf, 64,
                      FSOPT_NOFOLLOW | FSOPT_ATTR_CMN_EXTENDED)
        if rc != 0:
            return None
        length, priv = struct.unpack_from("<Iq", self._buf.raw, 0)
        # Each attribute is 4-byte aligned, off_t included: 4-byte length + 8-byte value = 12.
        return priv if length >= 12 else None


_tls = threading.local()
_REALPATH_CACHE = None
_REALPATH_CACHE_LOCK = threading.Lock()
_CACHE_UNSET = object()
_CACHE_MISSING = object()


class _ReadlinkError(Exception):
    """A symlink could not be read; unlike a missing lstat target, resolution must stop."""


def _cache_realpaths(fn):
    """Cache component lookups for one audit; the filesystem is only observed, never mutated."""
    @wraps(fn)
    def wrapped(*args, **kwargs):
        global _REALPATH_CACHE
        previous = _REALPATH_CACHE
        _REALPATH_CACHE = {}
        try:
            return fn(*args, **kwargs)
        finally:
            _REALPATH_CACHE = previous
    return wrapped


def _realpath_component(path: str):
    """One lstat/readlink result, shared by paths that pass through the same component."""
    def target_for(st):
        if not stat.S_ISLNK(st.st_mode):
            return None
        try:
            return os.readlink(path)
        except OSError as exc:
            raise _ReadlinkError from exc

    cache = _REALPATH_CACHE
    key = path
    if cache is None:
        st = os.lstat(path)
        return st, target_for(st)
    with _REALPATH_CACHE_LOCK:
        found = cache.get(key, _CACHE_UNSET)
        if found is _CACHE_MISSING:
            raise FileNotFoundError(path)
        if found is not _CACHE_UNSET:
            return found
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            cache[key] = _CACHE_MISSING
            raise
        target = target_for(st)
        result = st, target
        cache[key] = result
        return result


def _thread_priv() -> PrivateSize:
    p = getattr(_tls, "priv", None)
    if p is None:
        p = _tls.priv = PrivateSize()
    return p


def _is_checkout(path: str, *, path_is_resolved: bool = False) -> str | None:
    """'worktree' if path/.git is a file (linked worktree or submodule), 'repo' if a directory or a
    symlink (a gitdir kept elsewhere; git follows it, so it is a checkout marker too)."""
    dotgit = os.path.join(path, ".git")
    if path_is_resolved:
        try:
            st = os.lstat(dotgit)
        except OSError:
            return None
        if stat.S_ISREG(st.st_mode):
            return "worktree"
        if stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
            return "repo"
        return None
    safe_dotgit = _safe_realpath(dotgit)
    if safe_dotgit is None:
        # A final .git symlink is still a checkout marker.  Resolve its parent first so lstat
        # cannot follow a symlink in an earlier component, then inspect only the final link.
        safe_parent = _safe_realpath(path)
        if safe_parent is None:
            return None
        try:
            st = os.lstat(os.path.join(safe_parent, ".git"))
        except OSError:
            return None
        return "repo" if stat.S_ISLNK(st.st_mode) else None
    try:
        st = os.lstat(dotgit)
    except OSError:
        return None
    if stat.S_ISREG(st.st_mode):
        return "worktree"
    if stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
        return "repo"
    return None


# macOS firmlinks: /Users/x and /System/Volumes/Data/Users/x are the same directory, but realpath
# keeps both spellings.  Rows and roots are therefore deduped by (st_dev, st_ino), and a leading
# FIRMLINK_DATA is stripped from shown paths when the stripped path is the same directory.
FIRMLINK_DATA = "/System/Volumes/Data"


def _ino(p: str) -> tuple[int, int] | None:
    try:
        st = os.stat(p)
    except (OSError, ValueError):
        return None
    return st.st_dev, st.st_ino


def _display(p: str) -> str:
    """p without a leading FIRMLINK_DATA when that names the same directory, else p."""
    pre = FIRMLINK_DATA.rstrip(os.sep)
    if pre and p.startswith(pre + os.sep):
        q = p[len(pre):]
        i = _ino(p)
        if i is not None and _ino(q) == i:
            return q
    return p


def _keep_shortest(best: dict, key, path: str) -> None:
    """One path per directory identity: the shortest spelling (then the first alphabetically)."""
    if key not in best or (len(path), path) < (len(best[key]), best[key]):
        best[key] = path


def _norm_roots(roots: list[str]) -> list[str]:
    """Real paths of the roots (no planned path runs through a symlink), one per directory
    identity."""
    best: dict = {}
    for r in roots:
        a = os.path.abspath(os.path.expanduser(r))
        p = _safe_realpath(a)
        if p is None:
            print("# omitted one search root because it could not be safely resolved", file=sys.stderr)
            continue
        p = _display(p)
        _keep_shortest(best, _ino(p) or p, p)
    return sorted(best.values())


def _entry_dev(e: os.DirEntry) -> int:
    return e.stat(follow_symlinks=False).st_dev


def find_checkouts(roots: list[str], max_depth: int, prune: frozenset = frozenset()) -> list[tuple[str, str]]:
    """Checkouts under the roots.  Discovery never leaves a root's filesystem (st_dev), so
    /Volumes and network mounts are walked only when given as a root themselves."""
    found: dict = {}  # (st_dev, st_ino) -> (display path, kind)
    stack = []
    pruned = set(DISCOVERY_PRUNE) | set(prune)
    roots_pruned = set(CACHE_PRUNE) | set(prune)
    for r in _norm_roots(roots):
        if any(part in roots_pruned for part in r.split(os.sep)):
            continue
        try:
            stack.append((r, 0, os.stat(r).st_dev))
        except OSError:
            continue
    while stack:
        path, depth, rdev = stack.pop()
        kind = _is_checkout(path, path_is_resolved=True)
        if kind:
            shown = _display(path)
            key = _ino(shown) or shown
            if key not in found or (len(shown), shown) < (len(found[key][0]), found[key][0]):
                found[key] = (shown, kind)  # two roots reaching one directory give one row
            continue  # measure() walks the checkout and reports the checkouts nested inside it
        if depth >= max_depth:
            continue
        try:
            with os.scandir(path) as it:
                for e in it:
                    if e.name == ".git" or e.name in pruned:
                        continue
                    # Per-entry guard: an entry that vanishes between listing and stat (routine in
                    # /tmp and TMPDIR) must not abort the scan of its remaining siblings.
                    try:
                        same_fs = e.is_dir(follow_symlinks=False) and _entry_dev(e) == rdev
                    except OSError:
                        continue
                    if same_fs:
                        stack.append((e.path, depth + 1, rdev))
        except OSError:
            continue
    return sorted(found.values())


def find_dirs(roots: list[str], depth: int) -> list[str]:
    """Every directory exactly `depth` levels below each root (no symlinks)."""
    out: set[str] = set()
    for r in _norm_roots(roots):
        level = [r]
        for _ in range(depth):
            nxt = []
            for d in level:
                try:
                    with os.scandir(d) as it:
                        for e in it:
                            if e.is_dir(follow_symlinks=False):
                                nxt.append(e.path)
                except OSError:
                    continue
            level = nxt
        out.update(level)
    best: dict = {}
    for d in out:
        d = _display(d)
        _keep_shortest(best, _ino(d) or d, d)
    return sorted(best.values())


def measure(root: str, priv: PrivateSize, big: int, every: int,
            split_nested: bool = True, *, prune: frozenset[str] = frozenset(),
            include_directory_mtimes: bool = False) -> dict:
    """Bytes under root.  With split_nested, nested checkouts are excluded and returned in `nested`
    for their own rows; without it, all nested bytes are included. Opt-in pruning
    excludes named directories from both the byte count and the mtime scan."""
    return _measure(root, priv, big, every, split_nested, prune=prune,
                    include_directory_mtimes=include_directory_mtimes)


def _measure_entries(directory, entry_visited, raise_errors):
    try:
        with os.scandir(directory) as entries:
            if entry_visited is None:
                yield from list(entries)
            else:
                for entry in entries:
                    entry_visited()
                    yield entry
    except OSError:
        if raise_errors:
            raise


def _measure(root: str, priv: PrivateSize, big: int, every: int,
             split_nested: bool = True, *, prune: frozenset[str] = frozenset(),
             include_directory_mtimes: bool = False, entry_visited=None,
             raise_errors: bool = False) -> dict:
    logical = allocated = files = 0
    big_priv = 0
    small_alloc = small_samp_alloc = small_samp_priv = 0
    hard_alloc = 0
    newest = 0.0
    fallback = False
    n_small = n_sampled = 0
    seen_inodes: set[tuple[int, int]] = set()
    nested: list[str] = []
    stack = [root]
    while stack:
        d = stack.pop()
        if include_directory_mtimes:
            try:
                newest = max(newest, os.lstat(d).st_mtime)
            except OSError:
                if raise_errors:
                    raise
                continue
        for e in _measure_entries(d, entry_visited, raise_errors):
            try:
                if e.is_symlink():
                    if include_directory_mtimes:
                        newest = max(newest, e.stat(follow_symlinks=False).st_mtime)
                    continue
                if e.is_dir(follow_symlinks=False):
                    if e.name in prune:
                        continue
                    hidden_checkout_area = (e.name in CACHE_PRUNE or
                                            (d != root and any(part in CACHE_PRUNE
                                                               for part in os.path.relpath(d, root).split(os.sep))))
                    if (split_nested and not hidden_checkout_area and not (d == root and e.name == ".git")
                            and _is_checkout(e.path)):
                        nested.append(e.path)
                        continue
                    stack.append(e.path)
                    continue
                if not e.is_file(follow_symlinks=False):
                    continue
                st = e.stat(follow_symlinks=False)
            except OSError:
                if raise_errors:
                    raise
                continue
            key = (st.st_dev, st.st_ino)
            if key in seen_inodes:
                continue
            seen_inodes.add(key)
            files += 1
            alloc = st.st_blocks * 512
            logical += st.st_size
            allocated += alloc
            newest = max(newest, st.st_mtime)
            if st.st_nlink > 1:  # another link keeps these blocks alive: deleting this one frees nothing
                hard_alloc += alloc
                continue
            if alloc <= 0:
                continue
            if alloc >= big:
                p = priv(e.path)
                if p is None:
                    fallback, p = True, alloc
                big_priv += p
            else:
                small_alloc += alloc
                n_small += 1
                if every <= 1 or (n_small - 1) % every == 0:  # always sample the first small file
                    p = priv(e.path)
                    if p is None:
                        fallback, p = True, alloc
                    n_sampled += 1
                    small_samp_alloc += alloc
                    small_samp_priv += p
    small_priv = (small_samp_priv / small_samp_alloc * small_alloc) if small_samp_alloc else float(small_alloc)
    return {"logical": logical, "allocated": allocated, "private": int(big_priv + small_priv),
            "hardlinked": hard_alloc, "files": files, "newest": newest,
            "estimated": n_sampled < n_small, "fallback": fallback, "nested": nested}


def measure_quick(root: str, stale_before: float,
                  split_nested: bool = True) -> dict:
    """Sample modification dates and allocated blocks without measuring private size."""
    allocated = files = entries_seen = 0
    newest = 0.0
    estimated = incomplete = recent = False
    seen_inodes: set[tuple[int, int]] = set()
    nested: list[str] = []
    stack = [root]
    while stack:
        d = stack.pop()
        in_git_metadata = ".git" in os.path.relpath(d, root).split(os.sep)
        try:
            with os.scandir(d) as it:
                for e in it:
                    entries_seen += 1
                    if entries_seen > QUICK_FILE_LIMIT * 64:
                        estimated = incomplete = True
                        stack.clear()
                        break
                    if e.name == ".git":
                        # Git metadata dates are sampled separately; .git contents are not walked
                        # as part of the worktree's bounded modification-date sample.
                        estimated = True
                        continue
                    try:
                        if in_git_metadata:
                            if e.is_dir(follow_symlinks=False):
                                hidden_checkout_area = (e.name in CACHE_PRUNE or
                                                        any(part in CACHE_PRUNE for part in os.path.relpath(e.path, root).split(os.sep)))
                                if (split_nested and not hidden_checkout_area
                                        and _is_checkout(e.path, path_is_resolved=True)):
                                    nested.append(e.path)
                                else:
                                    stack.append(e.path)
                            continue
                        if e.is_symlink():
                            continue
                        if e.is_dir(follow_symlinks=False):
                            hidden_checkout_area = (e.name in CACHE_PRUNE or
                                                    (d != root and any(part in CACHE_PRUNE
                                                                       for part in os.path.relpath(d, root).split(os.sep))))
                            if (split_nested and not hidden_checkout_area and not (d == root and e.name == ".git")
                                    and _is_checkout(e.path, path_is_resolved=True)):
                                nested.append(e.path)
                            else:
                                stack.append(e.path)
                            continue
                        if recent or files >= QUICK_FILE_LIMIT:
                            estimated = True
                            continue
                        if not e.is_file(follow_symlinks=False):
                            continue
                        st = e.stat(follow_symlinks=False)
                    except OSError:
                        estimated = incomplete = True
                        continue
                    key = (st.st_dev, st.st_ino)
                    if key in seen_inodes:
                        continue
                    seen_inodes.add(key)
                    files += 1
                    allocated += st.st_blocks * 512
                    newest = max(newest, st.st_mtime)
                    if newest >= stale_before:
                        estimated = recent = True
        except OSError:
            estimated = incomplete = True
            continue
    return {"allocated": allocated, "files": files, "newest": newest,
            "estimated": estimated, "incomplete": incomplete, "nested": nested}


@lru_cache(maxsize=4096)
def _utc_minute(minute: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(minute * 60))


def _utc(ts: float) -> str:
    return _utc_minute(int(ts // 60)) if ts else "-"


def _born(path: str) -> tuple[float | None, str]:
    """Birth time of a row root, when the platform exposes it."""
    if sys.platform != "darwin":
        return None, "-"
    try:
        ts = os.stat(path).st_birthtime
    except (AttributeError, OSError, ValueError):
        return None, "-"
    return ts, _utc(ts)


def _safe_glob(pattern: str) -> list[str]:
    """Expand a path glob one component at a time without following directory symlinks."""
    expanded = os.path.expanduser(pattern)
    expanded = os.path.abspath(expanded)
    parts = expanded.split(os.sep)
    current = [os.sep] if expanded.startswith(os.sep) else [os.curdir]
    for index, part in enumerate(parts):
        if not part:
            continue
        last = index == len(parts) - 1
        next_paths = []
        for base in current:
            if glob.has_magic(part):
                try:
                    with os.scandir(base) as entries:
                        for entry in entries:
                            if entry.name.startswith(".") and not part.startswith("."):
                                continue
                            if not fnmatch.fnmatchcase(entry.name, part):
                                continue
                            candidate = entry.path
                            if last:
                                next_paths.append(candidate)
                            else:
                                try:
                                    if entry.is_dir(follow_symlinks=False):
                                        next_paths.append(candidate)
                                except OSError:
                                    continue
                except OSError:
                    continue
            else:
                candidate = os.path.join(base, part)
                if last:
                    next_paths.append(candidate)
                else:
                    try:
                        if stat.S_ISDIR(os.lstat(candidate).st_mode):
                            next_paths.append(candidate)
                    except OSError:
                        continue
        current = next_paths
    return current


def _seat_candidates(patterns: list[str]) -> list[str]:
    """Return unique immediate seat children, before separating checkouts from folder rows."""
    best: dict[tuple[int, int] | str, str] = {}
    for pattern in patterns:
        for path in _safe_glob(pattern):
            resolved = _safe_realpath(path)
            if resolved is None:
                continue
            try:
                if not stat.S_ISDIR(os.stat(resolved).st_mode):
                    continue
            except OSError:
                continue
            shown = _display(resolved)
            _keep_shortest(best, _ino(shown) or shown, shown)
    return sorted(best.values())


def _owner_rules(path: str | None) -> list[tuple[str, str]]:
    if path is None:
        candidate = os.path.expanduser("~/Repos/.agent-context/checkout-owners.tsv")
        candidate = _safe_realpath(candidate)
        if candidate is None:
            return []
        try:
            if not stat.S_ISREG(os.stat(candidate).st_mode):
                return []
        except OSError:
            return []
        path = candidate
    path = os.path.abspath(os.path.expanduser(path))
    path = _safe_realpath(path)
    if path is None:
        return []
    rules = []
    try:
        if not stat.S_ISREG(os.stat(path).st_mode):
            return []
        with open(path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                fields = line.rstrip("\r\n").split("\t", 1)
                if len(fields) == 2 and fields[0] and fields[1]:
                    rules.append((os.path.expanduser(fields[0]), fields[1]))
    except OSError:
        return []
    return rules


def _mapped_owner(path: str, rules: list[tuple[str, str]]) -> str | None:
    displayed = os.path.normpath(path)
    for pattern, owner in rules:
        lexical = os.path.abspath(os.path.expanduser(pattern))
        if _glob_match(displayed, lexical):
            return owner
    return None


def _process_owners(rows: list[dict], opens) -> dict[str, str]:
    commands = getattr(opens, "commands", {})
    by_path = {resolved: r["path"] for r in rows
               if (resolved := _safe_realpath(r["path"])) is not None}
    owners: dict[str, str] = {}
    for path, command in commands.items():
        q = _safe_realpath(path)
        if q is None:
            continue
        while True:
            row_path = by_path.get(q)
            if row_path and row_path not in owners and command:
                owners[row_path] = command
            parent = os.path.dirname(q)
            if parent == q:
                break
            q = parent
    return owners


def _repo_name(url: str) -> str | None:
    tail = url.rstrip("/").rsplit("/", 1)[-1].rsplit(":", 1)[-1]
    name = tail[:-4] if tail.endswith(".git") else tail
    return name or None


def _classify(path: str, primary_roots: list[str], seats: list[str], tools: list[str],
              kind: str, *, resolved_paths: bool = False,
              resolved_pool: str | None = None) -> str:
    p = os.path.abspath(path) if resolved_paths else (_safe_realpath(path) or os.path.abspath(path))
    for root in primary_roots:
        resolved_root = os.path.abspath(os.path.expanduser(root)) if resolved_paths else \
            _safe_realpath(os.path.expanduser(root))
        if resolved_root is not None and os.path.dirname(p) == resolved_root:
            return "primary"
    parts = p.split(os.sep)
    pool = os.path.expanduser("~/.goal-flight/worktrees")
    resolved_pool = resolved_pool if resolved_paths else _safe_realpath(pool)
    if resolved_pool is not None and os.path.dirname(p) == resolved_pool:
        return "pool"
    if any(parts[i] in ("worktrees", ".worktrees") and i == len(parts) - 2
           for i in range(len(parts))):
        return "repo-worktree"
    if "remote-ci-managed" in parts and "seats" in parts:
        return "remote-ci-seat"
    if kind != "dir" and any(fnmatch.fnmatchcase(part, "*-runs") for part in parts[:-1]):
        return "run-source"
    if any((resolved := (seat if resolved_paths else _safe_realpath(seat))) is not None
           and _under(p, resolved) for seat in seats):
        return "job-tree"
    if any((resolved := (item if resolved_paths else _safe_realpath(os.path.expanduser(item)))) is not None
           and _under(p, resolved) for item in tools):
        return "tool-install"
    if any(part in ("scratch", "tmp") for part in parts):
        return "scratch"
    return "other"


class _OpenPaths(set):
    def __init__(self, *, complete: bool = True, scanned_processes: int = 0,
                 not_visible_processes: int = 0, incomplete_processes: int = 0):
        super().__init__()
        self.commands: dict[str, str] = {}
        self.complete = complete
        self.scanned_processes = scanned_processes
        self.not_visible_processes = not_visible_processes
        self.incomplete_processes = incomplete_processes


def _normalize_open_path(path: str) -> str:
    """Collapse macOS Data-volume and /tmp aliases to one spelling."""
    path = os.fspath(path).removeprefix("/System/Volumes/Data")
    if path == "/tmp" or path.startswith("/tmp/"):
        path = "/private" + path
    return path.rstrip("/") or "/"


def _lsof_open_paths() -> _OpenPaths | None:
    """Linux-only fallback snapshot for platforms without a working libproc API."""
    if not sys.platform.startswith("linux"):
        raise RuntimeError("lsof open scan is supported only on Linux")
    try:
        r = subprocess.run(["lsof", "-n", "-P", "-u", str(os.getuid()), "-F", "pcn"], capture_output=True, text=True,
                           errors="replace", timeout=LSOF_TIMEOUT)
    except (OSError, subprocess.SubprocessError):
        return None
    opens = _OpenPaths(complete=r.returncode == 0 and not r.stderr.strip(),
                       incomplete_processes=0 if r.returncode == 0 else 1)
    command = ""
    for line in r.stdout.splitlines():
        if line.startswith("p"):
            opens.scanned_processes += 1
        elif line.startswith("c"):
            command = line[1:]
        elif line.startswith("n/"):
            path = line[1:]
            opens.add(path)
            if command:
                opens.commands[path] = command
    return opens


def _mapped_region_paths(pid_info, pid, flavor, *, check_end=False):
    # XNU bsd/sys/proc_info.h: proc_regionwithpathinfo starts with a 96-byte proc_regioninfo. Its last two uint64_t
    # fields, at offsets 80 and 88, are pri_address and pri_size; their sum is where the next query starts. The
    # vnode_info_path that follows puts vip_path at offset 96 + 152 = 248 (REGION_PATH_OFFSET).
    # Flavor 8 (PROC_PIDREGIONPATHINFO) returns every region, and anonymous ones have an empty vip_path. Flavor 22
    # (PROC_PIDREGIONPATHINFO2) skips anonymous regions in the kernel and returns the next vnode-backed one.
    # EINVAL after at least one region means there are no more regions, so the walk ends. Owner 2026-12-09: fast
    # beats perfect for home cleanup, so flavor 22 does not fall back to flavor 8 on EINVAL. XNU can also return
    # EINVAL when it cannot take a region's vnode; that rare case may end the walk early, and modification dates
    # remain the primary test. Measured on the laptop: flavor 22 took 0.9 s wall / 0.5 s CPU where flavor 8 took
    # 11.3 s / 6.1 s. Sanity check: the flavor 8 and 22 path sets matched on a live Studio pair (b34262825).
    region = ctypes.create_string_buffer(REGION_WITH_PATH_SIZE)
    paths = []
    address = 0
    while True:
        ctypes.set_errno(0)
        size = pid_info(pid, flavor, address, region, ctypes.sizeof(region))
        if size <= 0:
            error = ctypes.get_errno()
            if error == errno.EINVAL and address:
                return paths, 0
            return paths, error or errno.EIO
        minimum = REGION_WITH_PATH_SIZE if flavor == PROC_PIDREGIONPATHINFO2 else REGION_PATH_OFFSET + 1
        if size < minimum or size > ctypes.sizeof(region):
            return paths, errno.EIO
        region_address, region_size = struct.unpack_from("=QQ", region, REGION_INFO_SIZE - 16)
        next_address = region_address + region_size
        if not region_size or not address < next_address < 2**64:
            return paths, errno.EIO
        path = os.fsdecode(region[REGION_PATH_OFFSET:size].split(b"\0", 1)[0])
        if path.startswith("/"):
            paths.append(path)
        address = next_address


def _libproc_open_paths(thorough: bool = False, *, vnode_regions: bool = False) -> _OpenPaths | None:
    """Snapshot same-user descriptors, cwds, and executables; thorough also checks mapped files."""
    if sys.platform != "darwin":
        return None
    opens = None
    try:
        lib = ctypes.CDLL(ctypes.util.find_library("proc") or "/usr/lib/libproc.dylib", use_errno=True)
        list_pids = lib.proc_listpids
        pid_info = lib.proc_pidinfo
        fd_info = lib.proc_pidfdinfo
        list_pids.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
        list_pids.restype = ctypes.c_int
        pid_info.argtypes = [ctypes.c_int, ctypes.c_uint32, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        pid_info.restype = ctypes.c_int
        fd_info.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int]
        fd_info.restype = ctypes.c_int
        pid_path = lib.proc_pidpath
        pid_path.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        pid_path.restype = ctypes.c_int

        my_uid = os.getuid()
        opens = _OpenPaths()
        n = list_pids(PROC_UID_ONLY, my_uid, None, 0)
        if n <= 0 or n % ctypes.sizeof(ctypes.c_int):
            return _OpenPaths(complete=False, incomplete_processes=1)
        capacity = max(n // ctypes.sizeof(ctypes.c_int) + 16, 16)
        pids = None
        for _ in range(LIBPROC_BUFFER_RETRIES):
            pid_buf = (ctypes.c_int * capacity)()
            ctypes.set_errno(0)
            buffer_size = ctypes.sizeof(pid_buf)
            got = list_pids(PROC_UID_ONLY, my_uid, pid_buf, buffer_size)
            if got <= 0 or got % ctypes.sizeof(ctypes.c_int):
                return _OpenPaths(complete=False, incomplete_processes=1)
            if got < buffer_size:
                pids = list(pid_buf[:got // ctypes.sizeof(ctypes.c_int)])
                break
            capacity = max(capacity * 2, got // ctypes.sizeof(ctypes.c_int) + 1)
        if pids is None:
            return _OpenPaths(complete=False, incomplete_processes=1)

        def bsd_info(pid: int):
            bsd = ctypes.create_string_buffer(512)
            ctypes.set_errno(0)
            size = pid_info(pid, PROC_PIDTBSDINFO, 0, bsd, ctypes.sizeof(bsd))
            err = ctypes.get_errno()
            if size <= 0 or size < PBI_START_OFFSET + 16:
                return None, err
            uid = struct.unpack_from("=I", bsd.raw, PBI_UID_OFFSET)[0]
            nfiles = struct.unpack_from("=I", bsd.raw, PBI_NFILES_OFFSET)[0]
            start = struct.unpack_from("=QQ", bsd.raw, PBI_START_OFFSET)
            name = os.fsdecode(bsd.raw[PBI_COMM_OFFSET:PBI_COMM_OFFSET + 16]).split("\0", 1)[0]
            return (uid, nfiles, start, name), 0

        def failed(err: int) -> str:
            if err == errno.EPERM:
                return "not-visible-eperm"
            if err == errno.ESRCH:
                return "not-visible"
            return "incomplete"

        def collect_paths(pid: int, nfiles: int) -> tuple[list[str], str]:
            paths: list[str] = []
            cwd = ctypes.create_string_buffer(4096)
            ctypes.set_errno(0)
            size = pid_info(pid, PROC_PIDVNODEPATHINFO, 0, cwd, ctypes.sizeof(cwd))
            err = ctypes.get_errno()
            if size <= 0:
                return paths, failed(err)
            if size < VNODE_PATH_OFFSET + 1:
                return paths, "incomplete"
            path = os.fsdecode(cwd.raw[VNODE_PATH_OFFSET:]).split("\0", 1)[0]
            if not path.startswith("/"):
                return paths, "incomplete"
            paths.append(path)

            fd_capacity = max(8, nfiles * 8)
            fd_entries = None
            for _ in range(LIBPROC_BUFFER_RETRIES):
                fds = ctypes.create_string_buffer(fd_capacity)
                ctypes.set_errno(0)
                size = pid_info(pid, PROC_PIDLISTFDS, 0, fds, ctypes.sizeof(fds))
                err = ctypes.get_errno()
                if size <= 0:
                    return paths, failed(err)
                if size == 0:
                    fd_entries = b""
                    break
                if size % 8 or size > fd_capacity:
                    return paths, "incomplete"
                if size < fd_capacity:
                    fd_entries = fds.raw[:size]
                    break
                fd_capacity = max(fd_capacity * 2, size + 8)
            if fd_entries is None:
                return paths, "incomplete"

            for offset in range(0, len(fd_entries), 8):
                fd, fdtype = struct.unpack_from("=iI", fd_entries, offset)
                if fdtype != PROX_FDTYPE_VNODE:
                    continue
                vnode = ctypes.create_string_buffer(4096)
                ctypes.set_errno(0)
                size = fd_info(pid, fd, PROC_PIDFDVNODEPATHINFO, vnode, ctypes.sizeof(vnode))
                err = ctypes.get_errno()
                if size <= 0:
                    return paths, failed(err)
                if size < FD_VNODE_PATH_OFFSET + 1:
                    return paths, "incomplete"
                path = os.fsdecode(vnode.raw[FD_VNODE_PATH_OFFSET:]).split("\0", 1)[0]
                if not path.startswith("/"):
                    return paths, "incomplete"
                paths.append(path)

            executable = ctypes.create_string_buffer(4096)
            ctypes.set_errno(0)
            size = pid_path(pid, executable, ctypes.sizeof(executable))
            err = ctypes.get_errno()
            if size <= 0:
                return paths, failed(err)
            path = os.fsdecode(executable.raw).split("\0", 1)[0]
            if not path.startswith("/"):
                return paths, "incomplete"
            paths.append(path)

            app_parts = path[len("/Applications/"):].split(os.sep) if path.startswith("/Applications/") else []
            system_executable = any(path == root or path.startswith(root + "/")
                                    for root in ("/System", "/usr", "/Library/Apple"))
            app_executable = (len(app_parts) > 1 and app_parts[0].endswith(".app")
                              and app_parts[1] == "Contents")
            if thorough and not (system_executable or app_executable):
                flavor = PROC_PIDREGIONPATHINFO2 if vnode_regions else PROC_PIDREGIONPATHINFO
                mapped, err = _mapped_region_paths(pid_info, pid, flavor, check_end=vnode_regions)
                paths.extend(mapped)
                if err:
                    return paths, failed(err)
            return paths, "ok"

        for pid in pids:
            if pid <= 0:
                continue
            record_paths = False
            process_paths: list[str] = []
            name = ""
            for attempt in range(2):
                process_paths = []
                name = ""
                try:
                    before, err = bsd_info(pid)
                    if before is None:
                        result = failed(err)
                        if result == "incomplete":
                            if attempt == 0:
                                continue
                            opens.incomplete_processes += 1
                        elif result == "not-visible-eperm":
                            opens.not_visible_processes += 1
                        break
                    uid, nfiles, start, name = before
                    if uid != my_uid:
                        break
                    process_paths, result = collect_paths(pid, nfiles)
                    after, err = bsd_info(pid)
                    if after is None:
                        status = failed(err)
                        if status == "incomplete":
                            if attempt == 0:
                                continue
                            opens.incomplete_processes += 1
                            record_paths = True
                        elif status == "not-visible-eperm":
                            opens.not_visible_processes += 1
                        break
                    if after[0] != uid or after[2] != start:
                        if attempt == 0:
                            continue
                        opens.incomplete_processes += 1
                        break
                    if result != "ok":
                        if result == "incomplete":
                            if attempt == 0:
                                continue
                            opens.incomplete_processes += 1
                            record_paths = True
                        elif result == "not-visible-eperm":
                            opens.not_visible_processes += 1
                        break
                    opens.scanned_processes += 1
                    record_paths = True
                    break
                except (OSError, AttributeError, ctypes.ArgumentError, ValueError):
                    if attempt == 0:
                        continue
                    opens.incomplete_processes += 1
                    record_paths = True
                    break
            if record_paths:
                for path in process_paths:
                    opens.add(path)
                    if name:
                        opens.commands[path] = name
        visible_processes = opens.scanned_processes + opens.incomplete_processes
        opens.complete = opens.complete and opens.incomplete_processes * 20 <= visible_processes
        return opens
    except (OSError, AttributeError, ctypes.ArgumentError, ValueError):
        if opens is not None:
            opens.complete = False
            opens.incomplete_processes += 1
            return opens
        return None


def _open_paths(scan: str | None = None) -> _OpenPaths | None:
    """Use libproc on macOS; the lsof fallback is available only on Linux."""
    if scan == "lsof":
        if not sys.platform.startswith("linux"):
            raise ValueError("--open-scan lsof is supported only on Linux")
        return _lsof_open_paths()
    thorough = scan == "thorough"
    if scan in {"libproc", "thorough"} or (scan is None and sys.platform == "darwin"):
        paths = _libproc_open_paths(thorough=thorough)
        if paths is not None or sys.platform == "darwin":
            return paths
    if sys.platform.startswith("linux"):
        return _lsof_open_paths()
    return None


def _git(path: str, gitdir: str, *args: str, pre: tuple[str, ...] = (), ok: tuple[int, ...] = (0,),
         inp: str | None = None, z: bool = False) -> list[str] | None:
    """Output lines of a read-only git call on one checkout, or None on any failure.

    --git-dir is the gitdir resolved by _layout, so git never re-discovers one.
    --no-optional-locks: status must not refresh (rewrite) the index.  --no-replace-objects,
    core.hooksPath, core.fsmonitor and log.showSignature (which would run gpg.program) stop repo
    config from changing answers or running code."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_") or k in _GIT_ENV_KEEP}
    env["LC_ALL"] = "C"
    cmd = ["git", "--no-optional-locks", "--no-replace-objects", "-c", "core.fsmonitor=false",
           "-c", "core.hooksPath=/dev/null", "-c", "log.showSignature=false",
           "-C", path, "--git-dir", gitdir, *pre, *args]
    try:
        r = subprocess.run(cmd, env=env, capture_output=True, text=True, errors="replace", timeout=GIT_TIMEOUT,
                           input=inp if inp is not None else "")
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    if r.returncode not in ok:
        return None
    return [t for t in r.stdout.split("\0") if t] if z else r.stdout.splitlines()


def _read_text(path: str) -> str | None:
    """Read metadata only after resolving its symlink hops."""
    path = _safe_realpath(path)
    if path is None:
        raise _Broken
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        raise _Broken from None


class _Broken(Exception):
    """Unreadable or malformed git metadata."""


def _join(base: str, rel: str) -> str:
    """base joined with a path read from git metadata; rejects NULs."""
    if "\0" in rel:
        raise _Broken
    p = os.path.normpath(os.path.join(base, rel))
    return p


def _layout(path: str) -> dict:
    """Where a checkout's git data lives, resolved without following unsafe symlink paths.

    link: repo (.git is a directory), linked (gitdir has a `commondir`: a `git worktree add`
    checkout whose refs and objects live in the main repo), separate (gitdir elsewhere with its own
    refs: a submodule, --separate-git-dir or a symlinked .git; checked like a repo), orphan (the
    gitdir or its commondir is gone).  Raises _Broken."""
    dotgit = os.path.join(path, ".git")
    try:
        safe_dotgit = _safe_realpath(dotgit)
        if safe_dotgit is None:
            raise _Broken
        st = os.lstat(dotgit)
        if stat.S_ISDIR(st.st_mode):
            gitdir, link = safe_dotgit, "repo"
        elif stat.S_ISLNK(st.st_mode):
            gitdir, link = safe_dotgit, "separate"
        else:
            gitdir = _gitfile_target(dotgit)
            if gitdir is None:
                raise _Broken
            link = "separate"
    except OSError:
        raise _Broken from None
    lay = {"gitdir": gitdir, "common": gitdir, "link": link, "main_repo": None}
    try:
        gitdir_stat = os.stat(gitdir)
    except FileNotFoundError:
        lay["link"] = "orphan"
        return lay
    except OSError:
        raise _Broken from None
    if not stat.S_ISDIR(gitdir_stat.st_mode):
        lay["link"] = "orphan"
        return lay
    cfile = os.path.join(gitdir, "commondir")
    safe_cfile = _safe_realpath(cfile)
    if safe_cfile is None:
        raise _Broken
    try:
        os.lstat(safe_cfile)
    except FileNotFoundError:
        pass
    except OSError:
        raise _Broken from None
    else:
        rel = (_read_text(safe_cfile) or "").strip()
        if not rel:
            raise _Broken
        common = _safe_realpath(_join(gitdir, rel))
        if common is None:
            raise _Broken
        try:
            common_stat = os.stat(common)
        except FileNotFoundError:
            lay["link"] = "orphan"
            return lay
        except OSError:
            raise _Broken from None
        if not stat.S_ISDIR(common_stat.st_mode):
            lay["link"] = "orphan"
            return lay
        main = os.path.dirname(common) if os.path.basename(common) == ".git" else common
        lay.update(common=common, link="linked", main_repo=main)
    return lay


def _gitfile_target(dotgit: str) -> str | None:
    """Target of a `gitdir: X` file (X relative to the file's directory), or None."""
    dotgit = _safe_realpath(dotgit)
    if dotgit is None:
        raise _Broken
    first = (_read_text(dotgit) or "").split("\n", 1)[0].strip()
    if not first.startswith("gitdir:") or not first[7:].strip():
        return None
    target = _safe_realpath(_join(os.path.dirname(dotgit), first[7:].strip()))
    if target is None:
        raise _Broken
    return target


def _hosted_worktrees(common: str) -> int:
    """Linked worktrees this repo's gitdir administers that are live: the entry is locked (a lock
    means "keep it even if its path is missing"), or the worktree's .git file still points back at
    this admin dir.  The back-pointer test matters for a `cp -c` clone: it copies the admin
    entries, but the worktrees they name belong to the original repo."""
    n = 0
    worktrees = _safe_realpath(os.path.join(common, "worktrees"))
    if worktrees is None:
        raise _Broken
    try:
        with os.scandir(worktrees) as it:
            admins = [e for e in it]
    except FileNotFoundError:
        return 0
    except OSError:
        raise _Broken from None
    for e in admins:
        admin = _safe_realpath(e.path)
        if admin is None:
            raise _Broken
        try:
            admin_stat = os.stat(admin)
        except FileNotFoundError:
            continue
        except OSError:
            raise _Broken from None
        if not stat.S_ISDIR(admin_stat.st_mode):
            continue
        locked = _safe_realpath(os.path.join(admin, "locked"))
        if locked is None:
            raise _Broken
        try:
            os.lstat(locked)
        except FileNotFoundError:
            pass
        except OSError:
            raise _Broken from None
        else:
            n += 1
            continue
        target = (_read_text(os.path.join(admin, "gitdir")) or "").strip()
        if not target:
            continue
        back = _gitfile_target(_join(admin, target))
        if back and back == admin:
            n += 1
    return n


def _alternates(objects_dirs: set[str]) -> tuple[set[str], bool, bool]:
    """Real paths of every object dir these object dirs borrow from, followed transitively through
    each `objects/info/alternates` (A -> B.git -> C makes C a source even if B is not a row).
    Keep parsed edges when a later path is unreadable; separately flag paths that cannot resolve."""
    out: set[str] = set()
    todo = list(objects_dirs)
    seen: set[str] = set()
    unknown = unresolved = False
    while todo:
        od = _safe_realpath(todo.pop())
        if od is None:
            unknown = unresolved = True
            continue
        if od in seen:
            continue
        seen.add(od)
        alternates_file = _safe_realpath(os.path.join(od, "info", "alternates"))
        if alternates_file is None:
            unknown = unresolved = True
            continue
        try:
            contents = _read_text(alternates_file)
        except _Broken:
            unknown = True
            continue
        if contents is None:
            continue
        for ln in (contents or "").splitlines():
            ln = ln.strip()
            if ln and not ln.startswith("#"):
                try:
                    src = _safe_realpath(_join(od, ln))
                except _Broken:
                    unknown = True
                    continue
                if src is None:
                    unknown = unresolved = True
                    continue
                out.add(src)
                try:
                    source_stat = os.stat(src)
                except OSError:
                    unknown = True
                    continue
                if not stat.S_ISDIR(source_stat.st_mode):
                    unknown = True
                    continue
                if src not in seen:
                    todo.append(src)
    return out, unknown, unresolved


def _borrower_census(roots: list[str], seat_paths: list[str]) -> tuple[set[str], list[dict]]:
    """Walk every search root for alternates files, including Git metadata and linked-worktree dirs."""
    borrowed: set[str] = set()
    issues: list[dict] = []
    issue_keys: set[tuple[str, str]] = set()
    todo: list[tuple[str, int]] = []
    queued: set[tuple[int, int]] = set()
    seen: set[tuple[int, int]] = set()
    cache_names = set(CACHE_PRUNE)

    def issue(path: str, reason: str = "") -> None:
        key = (path, reason)
        if key in issue_keys:
            return
        issue_keys.add(key)
        issues.append({"path": path, "kind": "repo", "_borrow_unknown": True,
                       "_reasons": [reason] if reason else []})

    def inside_git(path: str) -> bool:
        return ".git" in os.path.normpath(path).split(os.sep)

    def pruned(path: str) -> bool:
        parts = os.path.normpath(path).split(os.sep)
        git_index = parts.index(".git") if ".git" in parts else len(parts)
        return any(part in cache_names for part in parts[:git_index])

    def enqueue(path: str) -> None:
        resolved = _safe_realpath(path)
        if resolved is None or pruned(resolved):
            return
        try:
            st = os.stat(resolved)
        except FileNotFoundError:
            return
        except OSError:
            if os.path.basename(resolved) == "objects" or (
                    os.path.basename(resolved) == "info"
                    and os.path.basename(os.path.dirname(resolved)) == "objects"):
                issue(resolved, "git-error")
            return
        if not stat.S_ISDIR(st.st_mode):
            return
        key = (st.st_dev, st.st_ino)
        if key not in queued:
            queued.add(key)
            todo.append((resolved, st.st_dev))

    for root in _norm_roots([*roots, *seat_paths]):
        enqueue(root)

    while todo:
        directory, root_dev = todo.pop()
        try:
            dstat = os.stat(directory)
        except OSError:
            if os.path.basename(directory) == "objects" or (
                    os.path.basename(directory) == "info"
                    and os.path.basename(os.path.dirname(directory)) == "objects"):
                issue(directory, "git-error")
            continue
        key = (dstat.st_dev, dstat.st_ino)
        if key in seen:
            continue
        seen.add(key)

        if os.path.basename(directory) == "objects":
            edges, unknown, _ = _alternates({directory})
            borrowed.update(edges)
            if unknown:
                issue(directory)

        kind = _is_checkout(directory, path_is_resolved=True)
        if kind:
            gitdir = None
            try:
                layout = _layout(directory)
                gitdir = layout["gitdir"]
                enqueue(layout["gitdir"])
                enqueue(layout["common"])
            except (_Broken, OSError, ValueError):
                try:
                    gitdir = _gitfile_target(os.path.join(directory, ".git"))
                except (_Broken, OSError, ValueError):
                    gitdir = None
            if gitdir:
                admin_parent = os.path.dirname(gitdir)
                if os.path.basename(admin_parent) == "worktrees":
                    common = os.path.dirname(admin_parent)
                    enqueue(common)

        try:
            with os.scandir(directory) as entries:
                children = list(entries)
        except OSError:
            if os.path.basename(directory) == "objects" or (
                    os.path.basename(directory) == "info"
                    and os.path.basename(os.path.dirname(directory)) == "objects"):
                issue(directory, "git-error")
            continue
        for entry in children:
            child = entry.path
            if not inside_git(directory) and entry.name in cache_names:
                continue
            try:
                if entry.name == "objects" and entry.is_symlink():
                    edges, unknown, _ = _alternates({child})
                    borrowed.update(edges)
                    if unknown:
                        issue(directory)
                if not entry.is_dir(follow_symlinks=False):
                    continue
                child_stat = entry.stat(follow_symlinks=False)
            except OSError:
                if (entry.name == "objects" or
                        (entry.name == "info" and os.path.basename(directory) == "objects")):
                    issue(directory, "git-error")
                continue
            if child_stat.st_dev != root_dev:
                continue
            child_key = (child_stat.st_dev, child_stat.st_ino)
            if child_key not in queued:
                queued.add(child_key)
                todo.append((child, root_dev))
    return borrowed, issues


def _module_gitdirs(common: str) -> set[str]:
    """Real paths of submodule gitdirs under <common>/modules/** (a dir holding HEAD)."""
    out: set[str] = set()
    modules = _safe_realpath(os.path.join(common, "modules"))
    if modules is None:
        raise _Broken
    todo = [modules]
    seen_dirs: set[tuple[int, int]] = set()
    while todo:
        d = _safe_realpath(todo.pop())
        if d is None:
            raise _Broken
        try:
            d_stat = os.stat(d)
        except FileNotFoundError:
            continue
        except OSError:
            raise _Broken from None
        if not stat.S_ISDIR(d_stat.st_mode):
            raise _Broken
        key = (d_stat.st_dev, d_stat.st_ino)
        if key in seen_dirs:
            continue
        seen_dirs.add(key)
        try:
            with os.scandir(d) as it:
                subs = []
                for e in it:
                    subs.append(e)
        except FileNotFoundError:
            continue
        except OSError:
            raise _Broken from None
        for e in subs:
            subs_path = _safe_realpath(e.path)
            if subs_path is None:
                raise _Broken
            try:
                subs_stat = os.stat(subs_path)
            except FileNotFoundError:
                continue
            except OSError:
                raise _Broken from None
            if not stat.S_ISDIR(subs_stat.st_mode):
                continue
            head = _safe_realpath(os.path.join(subs_path, "HEAD"))
            if head is None:
                raise _Broken
            try:
                head_stat = os.stat(head)
            except FileNotFoundError:
                head_stat = None
            except OSError:
                raise _Broken from None
            if head_stat is not None and stat.S_ISREG(head_stat.st_mode):
                gitdir = subs_path
                out.add(gitdir)
                todo.append(os.path.join(gitdir, "modules"))
            else:
                todo.append(subs_path)
    return out


_NETWORK_SCHEMES = {"http", "https", "ssh", "git"}


def _is_network_url(url: str) -> bool:
    """True for scheme://host URLs with a network scheme and for scp-style [user@]host:path.
    Local paths, file:// and `.` are not network: a copy on this machine is not safekeeping."""
    m = re.match(r"^([A-Za-z][A-Za-z0-9+.-]*)://", url)
    if m:
        return m.group(1).lower() in _NETWORK_SCHEMES
    # git's scp form: a colon before the first slash, and not a path that starts locally.
    return bool(re.match(r"^(?:[^@/:\s]+@)?[^@/:\s]+:", url)) and not url.startswith(("/", ".", "~"))


def _tree_bytes(root: str, cap: int) -> int:
    """Allocated bytes (st_blocks*512) under root without following symlinks.

    Stops once past cap, so the result is a lower bound when it exceeds cap."""
    total, stack = 0, [root]
    while stack and total <= cap:
        p = stack.pop()
        p = _safe_worktree_path(p)
        if p is None:
            raise _Broken
        try:
            st = os.lstat(p)
        except OSError:
            continue
        if stat.S_ISDIR(st.st_mode):
            try:
                with os.scandir(p) as it:
                    stack.extend(e.path for e in it)
            except OSError:
                pass
        else:
            total += st.st_blocks * 512
    return total


def _sum_bytes(path: str, names: list[str], cap: int) -> int:
    """Bytes of the status entries `names` under path, counted until past cap."""
    total = 0
    for n in names:
        total += _tree_bytes(os.path.join(path, n.rstrip("/")), cap - total)
        if total > cap:
            break
    return total


DEFAULT_OPTS = {"salvage_max": 10 ** 9, "regenerable": frozenset()}


def git_facts(path: str, kind: str, opts: dict | None = None) -> tuple[dict, list[str]]:
    """Read-only git facts for one checkout and the reasons they raise (open/recent come later)."""
    opts = opts or DEFAULT_OPTS
    f, reasons, lay, metadata_ok = _git_metadata(path)
    if not metadata_ok:
        return f, reasons
    gitdir = lay["gitdir"]
    linked = lay["link"] == "linked"
    err = False

    def run(*args: str, **kw) -> list[str] | None:
        nonlocal err
        out = _git(path, gitdir, *args, **kw)
        if out is None:
            err = True
        return out

    def revcount(*args: str) -> int | None:
        nonlocal err
        out = run("rev-list", "--count", *args)
        if out is not None and out and out[0].strip().isdigit():
            return int(out[0])
        err = True
        return None

    # Remotes: only a NETWORK remote is safekeeping, and only if every fetch and push URL (after
    # insteadOf rewrites, which `remote get-url` applies) is a network URL.  A local path or file://
    # remote may be the next folder to be deleted, so it never counts and is never stat'ed.  The
    # tracking refs of counted remotes are trusted as they are: no network call checks that they exist.
    counted: list[str] = []
    for name in run("remote") or []:
        urls = (run("remote", "get-url", "--all", name) or []) + (run("remote", "get-url", "--push", "--all", name) or [])
        if f["remote_name"] is None:
            f["remote_name"] = next((_repo_name(url) for url in urls if _repo_name(url)), None)
        if urls and all(_is_network_url(u) for u in urls):
            counted.append(name)
    f["remotes"] = len(counted)
    tracking: list[str] = []
    for name in counted:
        tracking += run("for-each-ref", "--format=%(refname)", f"refs/remotes/{name}/") or []
    # --all: every ref (branches, tags, notes, refs/stash, pins such as refs/goalflight/keep/*) and
    # every worktree's HEAD, minus exactly the base refs below (fed as ^ref on stdin, so no glob
    # can widen the set).
    f["tracking"] = tracking
    # A salvage bundle leaves out only each counted remote's default-branch tracking ref: other
    # tracking refs (e.g. a feature branch squash-merged and deleted upstream) can vanish on the
    # server, and a bundle whose prerequisites are gone cannot be restored.
    # refs/remotes/<name>/HEAD counts only through what it points at, and only if that is an
    # existing tracking ref of the same remote: a hand-set symref to refs/heads/main would
    # otherwise make local-only commits look pushed.
    for name in counted:
        pre = f"refs/remotes/{name}/"
        target = ""
        if pre + "HEAD" in tracking:
            target = ((run("symbolic-ref", "-q", pre + "HEAD", ok=(0, 1)) or [""])[0]).strip()
        cands = ([target] if target.startswith(pre) and target != pre + "HEAD" else []) + [pre + "main", pre + "master"]
        base = next((c for c in cands if c in tracking), None)
        if base:
            f["bundle_base"].append(base)
    # Unpushed uses the same base: a commit held only by another tracking ref (e.g. a feature
    # branch the server deleted after a squash-merge) is not safe, so it makes the row SALVAGE and
    # goes into the bundle.  With no default-branch ref every commit counts.
    out = run("rev-list", "--count", "--all", "--stdin", inp="".join(f"^{t}\n" for t in f["bundle_base"]))
    if out and out[0].strip().isdigit():
        f["unpushed"] = int(out[0])
    else:
        err = True
    f["detached"] = revcount("HEAD", "--not", "--branches", "--tags", "--remotes")
    st = run("stash", "list")  # older stash entries live only in the reflog, which --all misses
    f["stash"] = None if st is None else len(st)
    # assume-unchanged (lowercase tag) hides changes from status and diff.  skip-worktree (`S`) is
    # what a sparse seat uses for files it never checked out; it hides something only when the
    # file is actually on disk.  All indexed paths are checked.
    lsv = run("ls-files", "-v", "-z", z=True)
    hidden_flags = False
    for entry in lsv or []:
        if entry[:1].islower():
            hidden_flags = True
            break
        if entry[:1] == "S":
            indexed_path = os.path.join(path, entry[2:])
            safe_indexed = _safe_worktree_path(indexed_path)
            if safe_indexed is None:
                reasons.append("git-error")
                return f, reasons
            if os.path.lexists(safe_indexed):
                hidden_flags = True
                break
    if hidden_flags:
        reasons.append("hidden-index-flags")
    wrefs: list[str] = []
    if linked:
        wrefs = run("for-each-ref", "--format=%(refname)", "refs/worktree", "refs/bisect") or []
        if wrefs:
            reasons.append("worktree-refs")  # per-worktree refs die with the worktree
    # What a salvage bundle would carry: a linked worktree's own HEAD and per-worktree refs (its
    # branches live in the main repo); a repo's every ref.  Empty -> the plan writes refs.txt.
    f["bundle_revs"] = ["HEAD", *wrefs] if linked else ["--all"]
    cnt = run("rev-list", "--count", *f["bundle_revs"], "--stdin", inp="".join(f"^{t}\n" for t in f["bundle_base"]))
    f["bundle_empty"] = bool(cnt) and cnt[0].strip() == "0"
    b = run("rev-parse", "--abbrev-ref", "HEAD")
    ct = run("log", "-1", "--format=%ct")
    if b and ct and ct[0].strip().isdigit():
        f["branch"] = b[0]
        f["last_commit_utc"] = _utc(float(ct[0]))
    else:
        err = True
    # A filter driver (git-lfs above all) can keep content outside git objects (e.g. LFS objects
    # not yet uploaded), which none of the checks here can see cheaply: REVIEW.  The same list is
    # neutralised for the status call below so that config cannot run code.
    names = {ln[len("filter."):ln.rindex(".")] for ln in
             run("config", "--name-only", "--get-regexp", r"^filter\..*\.(clean|process|smudge)$", ok=(0, 1)) or []}
    if names:
        reasons.append("filter-driver")
    # --work-tree pins the tree to this folder even if a stray core.worktree points elsewhere.
    # --ignore-submodules=dirty: still reports a changed or staged submodule pointer, but never
    # runs a status inside the submodule with its own config; submodules have their own rows.
    if any("=" in n or not n for n in names):
        err = True
    else:
        pre: list[str] = []
        for n in sorted(names):
            pre += ["-c", f"filter.{n}.process=", "-c", f"filter.{n}.clean=cat",
                    "-c", f"filter.{n}.smudge=cat", "-c", f"filter.{n}.required=false"]
        # One status call (-z: raw names, no quoting): `!!` entries are ignored (--ignored=matching
        # lists an ignored directory once, without descending); every other entry is dirty or
        # untracked.  A rename/copy entry is followed by its original path, which is skipped.
        toks = run("status", "--porcelain=v1", "-z", "--untracked-files=normal", "--ignored=matching",
                   "--ignore-submodules=dirty", pre=(*pre, "--work-tree", path), z=True)
        if toks is not None:
            entries, i = [], 0
            while i < len(toks):
                t, i = toks[i], i + 1
                if len(t) > 3:
                    entries.append((t[:2], t[3:]))
                    if t[0] in "RC":
                        i += 1
            # A nested checkout shows up as `?? dir/` or `!! dir/`; it is judged by its own row
            # (and reaches this one through nested-review), so it is not counted here.
            entries = [(c, n) for c, n in entries if not (c in ("??", "!!") and n.endswith("/")
                                                         and _is_checkout(os.path.join(path, n[:-1])))]
            ign = [n for c, n in entries if c == "!!" and not _regenerable(n, opts["regenerable"])]
            f["dirty"] = sum(1 for c, _ in entries if c != "!!")
            f["ignored"] = len(ign)
            f["ignored_entries"] = ign
            # Salvaging copies untracked and ignored data into the salvage dir: past the cap that
            # moves the bytes (often on the same disk) instead of freeing them, and big run
            # results are data, so such rows are HOLD.  Sized only up to the cap (lower bound).
            cap = opts["salvage_max"]
            unt = [n for c, n in entries if c == "??"]
            try:
                u_bytes = _sum_bytes(path, unt, cap)
                i_bytes = _sum_bytes(path, ign, cap)
            except _Broken:
                reasons.append("git-error")
                return f, reasons
            f["untracked_gb"] = round(u_bytes / 1e9, 6)
            if u_bytes > cap:
                reasons.append("untracked-large")
            if i_bytes > cap:
                reasons.append("ignored-data-large")
            # Changed tracked files land in index.patch and worktree.patch (--binary): count each
            # one's working-tree size plus its index blob size into the same total.
            tracked = {n for c, n in entries if c not in ("??", "!!")}
            t_bytes = 0
            if tracked and u_bytes <= cap and i_bytes <= cap:
                oids = {}
                for t in run("ls-files", "-s", "-z", z=True) or []:
                    meta, _, name = t.partition("\t")
                    if name in tracked and len(meta.split()) == 3:
                        oids[name] = meta.split()[1]  # "<mode> <oid> <stage>"
                if oids:
                    for ln in run("cat-file", "--batch-check=%(objecttype) %(objectsize)",
                                  inp="".join(o + "\n" for o in oids.values())) or []:
                        parts = ln.split()
                        if len(parts) == 2 and parts[0] == "blob" and parts[1].isdigit():
                            t_bytes += int(parts[1])
                for n in tracked:
                    indexed_path = os.path.join(path, n)
                    safe_indexed = _safe_worktree_path(indexed_path)
                    if safe_indexed is None:
                        reasons.append("git-error")
                        return f, reasons
                    try:
                        st = os.lstat(safe_indexed)
                    except OSError:
                        continue  # deleted in the working tree
                    if stat.S_ISREG(st.st_mode):
                        t_bytes += st.st_size
            if u_bytes <= cap and i_bytes <= cap and u_bytes + i_bytes + t_bytes > cap:
                reasons.append("salvage-large")  # what the salvage would copy exceeds the cap
            if ign:
                if any("\n" in n or "\r" in n for n in ign):
                    reasons.append("unsafe-path")  # cannot be written as a literal plan line
    if f["dirty"]:
        reasons.append("dirty")
    if f["ignored"]:
        reasons.append("ignored-data")
    if linked:
        # Branch commits and the stash live in the main repo's refs and objects: removing this
        # folder loses neither.  Only commits reachable from a detached HEAD alone would go.
        if f["detached"]:
            reasons.append("detached-commits")
    else:
        if f["remotes"] == 0:
            reasons.append("no-remote")  # with no network remote every commit is "unpushed"
        elif f["unpushed"]:
            reasons.append("unpushed")
        if f["stash"]:
            reasons.append("stash")
        if f["stash"] and f["stash"] > 1:
            reasons.append("stash-reflog")  # only the newest stash is a ref a bundle can carry
    if err:
        reasons.append("git-error")
    return f, reasons


def _empty_git_facts(path: str) -> dict:
    return {"dirty": None, "ignored": None, "unpushed": None, "remotes": None, "stash": None,
            "detached": None, "link": "-", "branch": "-", "last_commit_utc": "-",
            "main_repo": None, "objects": None, "borrows": set(), "gitdir": None, "modules": set(),
            "borrow_unknown": False,
            "tracking": [], "ignored_entries": [], "untracked_gb": None, "bundle_base": [],
            "bundle_revs": [], "bundle_empty": False, "remote_name": None, "remove_path": path}


def _git_metadata(path: str) -> tuple[dict, list[str], dict | None, bool]:
    """Read the Git metadata edges shared by full and quick scans."""
    facts = _empty_git_facts(path)
    reasons: list[str] = []
    try:
        layout = _layout(path)
        facts["link"], facts["main_repo"] = layout["link"], layout["main_repo"]
        if layout["link"] == "orphan":
            return facts, ["orphan"], layout, False
        gitdir, common = layout["gitdir"], layout["common"]
        linked = layout["link"] == "linked"
        facts["gitdir"] = gitdir
        if linked:
            recorded = (_read_text(os.path.join(gitdir, "gitdir")) or "").strip()
            safe_recorded = _safe_realpath(recorded) if recorded else None
            if recorded and safe_recorded is None:
                raise _Broken
            remove_path = os.path.dirname(safe_recorded) if safe_recorded else ""
            if remove_path and _ino(remove_path) == _ino(path):
                facts["remove_path"] = remove_path
        facts["borrows"], facts["borrow_unknown"], alternates_unresolved = _alternates(
            {os.path.join(gitdir, "objects"), os.path.join(common, "objects")})
        if alternates_unresolved:
            reasons.append("git-error")
            return facts, reasons, layout, False
        if linked:
            locked = _safe_realpath(os.path.join(gitdir, "locked"))
            if locked is None:
                raise _Broken
            try:
                os.lstat(locked)
            except FileNotFoundError:
                pass
            else:
                reasons.append("locked")
        else:
            facts["objects"] = _safe_realpath(os.path.join(common, "objects"))
            if facts["objects"] is None:
                raise _Broken
            if _hosted_worktrees(common):
                reasons.append("hosts-worktrees")
            facts["modules"] = _module_gitdirs(common)
            if layout["link"] == "separate" and f"{os.sep}.git{os.sep}modules{os.sep}" in gitdir:
                reasons.append("submodule")
    except (_Broken, OSError, ValueError):
        return facts, reasons + ["git-error"], None, False
    return facts, reasons, layout, True


def _quick_git_metadata_dates(gitdir: str) -> tuple[float, list[str]]:
    """Cheaply sample Git files that can be newer than the worktree contents."""
    newest = 0.0
    reasons = []
    for rel in ("HEAD", "index", os.path.join("logs", "HEAD"), "FETCH_HEAD"):
        metadata = _safe_realpath(os.path.join(gitdir, rel))
        if metadata is None:
            reasons.append("git-error")
            continue
        try:
            newest = max(newest, os.stat(metadata).st_mtime)
        except FileNotFoundError:
            pass
        except (OSError, ValueError):
            reasons.append("git-error")
    return newest, reasons


def _quick_git_facts(path: str) -> tuple[dict, list[str]]:
    """Locate checkout object paths and sample Git mtimes without reading alternates."""
    facts = _empty_git_facts(path)
    reasons: list[str] = []
    try:
        dotgit = os.path.join(path, ".git")
        try:
            dotgit_stat = os.lstat(dotgit)
        except OSError:
            dotgit_stat = None
        if dotgit_stat is not None and stat.S_ISDIR(dotgit_stat.st_mode):
            gitdir = _safe_realpath(dotgit)
            if gitdir is None:
                raise _Broken
            objects = os.path.join(gitdir, "objects")
            try:
                objects_stat = os.lstat(objects)
            except OSError:
                raise _Broken from None
            if not (stat.S_ISDIR(objects_stat.st_mode) or stat.S_ISLNK(objects_stat.st_mode)):
                raise _Broken
            facts.update(link="repo", gitdir=gitdir, objects=_safe_realpath(objects))
            if facts["objects"] is None:
                raise _Broken
            newest, date_reasons = _quick_git_metadata_dates(gitdir)
            facts["_git_newest"] = newest
            reasons.extend(date_reasons)
            return facts, reasons
        layout = _layout(path)
        facts["link"], facts["main_repo"] = layout["link"], layout["main_repo"]
        if layout["link"] == "orphan":
            return facts, ["orphan"]
        gitdir, common = layout["gitdir"], layout["common"]
        facts["gitdir"] = gitdir
        if layout["link"] != "linked":
            facts["objects"] = _safe_realpath(os.path.join(common, "objects"))
            if facts["objects"] is None:
                raise _Broken
        newest, date_reasons = _quick_git_metadata_dates(gitdir)
        facts["_git_newest"] = newest
        reasons.extend(date_reasons)
    except (_Broken, OSError, ValueError):
        reasons.append("git-error")
    return facts, reasons


def _borrowed_object_dirs(rows: list[dict]) -> set[str]:
    return set().union(*(r.get("_borrows", set()) for r in rows if r["kind"] != "dir")) if rows else set()


def _borrow_edges_unknown(rows: list[dict]) -> bool:
    return any(r.get("_borrow_unknown", False) and not _scratch_tmp_checkout(r)
               for r in rows if r["kind"] != "dir")


def _scratch_tmp_checkout(row: dict) -> bool:
    """Use the existing placement result to identify disposable checkout rows."""
    return row["kind"] != "dir" and row.get("_location") == "tmp"


def _borrow_unknown_summary(rows: list[dict], limit: int = 10) -> str:
    causes = []
    for row in rows:
        if row["kind"] == "dir" or not row.get("_borrow_unknown") or _scratch_tmp_checkout(row):
            continue
        path = row["path"]
        reasons = set(row.get("_reasons", ()))
        reason = ("git-error" if "git-error" in reasons else
                  "alternates metadata unreadable or invalid")
        shown = path.replace("\n", "?").replace("\r", "?")
        causes.append((shown, reason))
    if not causes:
        return ""
    lines = [f"# borrow-edges-unknown causes: {len(causes)} cause(s); showing up to {limit}"]
    lines.extend(f"#   {path}: {reason}" for path, reason in causes[:limit])
    if len(causes) > limit:
        lines.append(f"#   ... and {len(causes) - limit} more")
    return "\n".join(lines) + "\n"


def _measure_row(path: str, kind: str, big: int, every: int,
                 opts: dict | None = None, quick: bool = False,
                 split_nested: bool = True, quick_cutoff: float | None = None,
                 include_born: bool = True) -> tuple[dict, list[str]]:
    quick_facts = quick_reasons = None
    if quick:
        m = measure_quick(path, quick_cutoff if quick_cutoff is not None else time.time(),
                          split_nested=split_nested)
        if kind != "dir":
            quick_facts, quick_reasons = _quick_git_facts(path)
            m["newest"] = max(m["newest"], quick_facts.pop("_git_newest", 0.0))
    else:
        m = measure(path, _thread_priv(), big, every, split_nested=split_nested)
    private = 0 if quick else m["private"]
    frac = private / m["allocated"] if m["allocated"] else 0.0
    born_ts, born_utc = _born(path) if not quick or include_born else (None, "-")
    row = {"path": path, "kind": kind, "logical_gb": 0.0 if quick else m["logical"] / 1e9,
           "allocated_gb": m["allocated"] / 1e9, "private_gb": private / 1e9,
           "hardlinked_gb": 0.0 if quick else m["hardlinked"] / 1e9, "private_frac": frac,
           "cow": "unknown" if quick else ("NON-COW" if frac >= 0.5 else "shared"), "files": m["files"],
           "estimated": m["estimated"], "api": "unmeasured" if quick else ("fallback" if m["fallback"] else "apfs"),
           "newest_utc": _utc(m["newest"]), "_newest": m["newest"], "born_utc": born_utc,
           "_born": born_ts, "owner": "-", "class": "other", "_reasons": []}
    if kind == "dir":
        row.update(dirty=None, ignored=None, unpushed=None, remotes=None, stash=None, detached=None, link="-",
                   branch="-", last_commit_utc="-", _main_repo=None, _objects=None, _borrows=set(),
                   _borrow_unknown=False,
                   _gitdir=None, _modules=set(), _tracking=[], _ignored_entries=[], _bundle_base=[],
                   _bundle_revs=[], _bundle_empty=False, _remote_name=None, _remove_path=path, untracked_gb=None)
    else:
        facts, row["_reasons"] = (quick_facts, quick_reasons) if quick else git_facts(path, kind, opts)
        for k in ("main_repo", "objects", "borrows", "borrow_unknown", "gitdir", "modules", "tracking", "ignored_entries",
                  "bundle_base", "bundle_revs", "bundle_empty", "remote_name", "remove_path"):
            row["_" + k] = facts.pop(k)
        row.update(facts)
    return row, m["nested"]


def _under(p: str, top: str) -> bool:
    return p == top or p.startswith(top.rstrip(os.sep) + os.sep)


def _count_open(rows: list[dict], opens: set[str]) -> dict[str, int]:
    """Open paths per checkout, matched by realpath prefix (lsof reports /private/tmp etc.).
    Walking each open path's ancestors costs O(depth) dict lookups instead of O(rows) prefix tests;
    a file in a nested checkout counts for its parents too, since deleting them removes it."""
    idx = {resolved: 0 for r in rows if (resolved := _safe_realpath(r["path"])) is not None}
    for p in opens:
        q = _safe_realpath(p)
        if q is None:
            continue
        while True:
            if q in idx:
                idx[q] += 1
            parent = os.path.dirname(q)
            if parent == q:
                break
            q = parent
    return idx


def _is_primary_row(row: dict, primary: set[str]) -> bool:
    names = {row["path"]}
    resolved = _safe_realpath(row["path"])
    if resolved is not None:
        names.add(resolved)
    return (row["kind"] == "repo" and
            row["link"] in ("repo", "separate")
            and any(name in primary for name in names))


def _set_class_placement(rows: list[dict], primary_roots: list[str], seat_paths: list[str],
                         expected: list[str] | None) -> None:
    pats = [p for g in (expected if expected is not None else DEFAULT_EXPECTED)
            if (p := _safe_realpath(os.path.expanduser(g))) is not None]
    safe_primary_roots = [p for root in primary_roots
                          if (p := _safe_realpath(os.path.expanduser(root))) is not None]
    safe_tools = [p for item in DEFAULT_PROTECT
                  if (p := _safe_realpath(os.path.expanduser(item))) is not None]
    safe_seats = [p for seat in seat_paths if (p := _safe_realpath(seat)) is not None]
    safe_pool = _safe_realpath(os.path.expanduser("~/.goal-flight/worktrees"))
    tmps = tmp_roots()
    checkout_paths = [r["path"] for r in rows if r["kind"] != "dir"]
    for row in rows:
        path = row["path"]
        real = _safe_realpath(path) or path
        row["class"] = _classify(real, safe_primary_roots, safe_seats, safe_tools, row["kind"],
                                 resolved_paths=True, resolved_pool=safe_pool)
        if row["kind"] == "dir":
            row["placement"], row["_location"] = "-", "-"
        elif any(_glob_match(real, pattern) for pattern in pats):
            row["placement"], row["_location"] = "expected", "-"
        else:
            row["placement"] = "misplaced"
            if "docs-private" in real.split(os.sep):
                row["_location"] = "docs-private"
            elif any(_under(real, root) for root in tmps):
                row["_location"] = "tmp"
            elif any(other != path and _under(path, other) for other in checkout_paths):
                row["_location"] = "nested-in-checkout"
            else:
                row["_location"] = "home-other"


_OPEN_UNSET = object()


@_cache_realpaths
def audit(roots: list[str], max_depth: int, big: int, every: int,
          dirs: list[str] | None = None, dirs_depth: int = 1, jobs: int = 1,
          stale_days: float = 7.0, now: float | None = None, protect: list[str] | None = None,
          opts: dict | None = None, primary_roots: list[str] | None = None,
          prune: frozenset = frozenset(), expected: list[str] | None = None,
          seat_paths: list[str] | None = None, owner_rules: list[tuple[str, str]] | None = None,
          open_scan: str | None = None, quick: bool = False, paths: list[str] | None = None,
          open_snapshot=_OPEN_UNSET, borrowed_objects: set[str] | None = None,
          borrow_edges_unknown: bool = False, include_born: bool = True) -> list[dict]:
    now = time.time() if now is None else now
    # Real path of every entry directly under a primary root, so a repo symlinked in counts too.
    primary: set[str] = set()
    for p in primary_roots or []:
        p = os.path.abspath(os.path.expanduser(p))
        p = _safe_realpath(p)
        if p is None:
            continue
        try:
            with os.scandir(p) as it:
                for e in it:
                    resolved = _safe_realpath(e.path)
                    if resolved is not None:
                        primary.add(resolved)
        except OSError:
            continue
    protect = [resolved for p in (protect or [])
               if (resolved := _safe_realpath(os.path.abspath(os.path.expanduser(p)))) is not None]
    search_roots = [*(roots or []), *(seat_paths or [])]
    checkouts = ([(os.path.abspath(os.path.expanduser(p)), _is_checkout(os.path.expanduser(p)) or "repo")
                  for p in paths] if paths is not None else
                 find_checkouts(search_roots, max_depth, prune) if search_roots else [])
    folders = [] if paths is not None else find_dirs(dirs or [], dirs_depth)
    quick_cutoff = now - stale_days * 86400

    folder_best: dict = {}
    for p in [*folders, *(p for p in (seat_paths or []) if paths is None and not _is_checkout(p))]:
        p = _display(p)
        _keep_shortest(folder_best, _ino(p) or p, p)
    folders = sorted(folder_best.values())
    seen = {p for p, _ in checkouts}
    seen_ino = {_ino(p) for p, _ in checkouts} - {None}
    rows: list[dict] = []
    with ThreadPoolExecutor(max_workers=max(1, jobs)) as ex:
        lsof_f = ((ex.submit(_open_paths) if open_scan is None else ex.submit(_open_paths, open_scan))
                  if open_snapshot is _OPEN_UNSET else None) if not quick and (checkouts or folders) else None
        if quick:
            def measure_batch(batch):
                return [_measure_row(p, k, big, every, opts, True, True, quick_cutoff,
                                     include_born) for p, k in batch]

            todo = [*checkouts, *((p, "dir") for p in folders)]
            next_index = 0
            pending = set()
            while next_index < len(todo) or pending:
                while next_index < len(todo) and len(pending) < max(1, jobs) * 2:
                    batch = todo[next_index:next_index + 16]
                    next_index += len(batch)
                    pending.add(ex.submit(measure_batch, batch))
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    for row, nested in future.result():
                        rows.append(row)
                        for n in nested:  # nested checkouts at any depth get their own row
                            k = _is_checkout(n, path_is_resolved=True)
                            n = _display(n)
                            i = _ino(n)
                            if k and n not in seen and (i is None or i not in seen_ino):
                                seen.add(n)
                                if i is not None:
                                    seen_ino.add(i)
                                todo.append((n, k))
        else:
            pending = {ex.submit(_measure_row, p, k, big, every, opts) for p, k in checkouts}
            pending |= {ex.submit(_measure_row, p, "dir", big, every, opts) for p in folders}
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for fut in done:
                    row, nested = fut.result()
                    rows.append(row)
                    for n in nested:  # nested checkouts at any depth get their own row
                        k = _is_checkout(n, path_is_resolved=True)
                        n = _display(n)
                        i = _ino(n)
                        if k and n not in seen and (i is None or i not in seen_ino):
                            seen.add(n)
                            if i is not None:
                                seen_ino.add(i)
                            pending.add(ex.submit(_measure_row, n, k, big, every, opts))
        opens = lsof_f.result() if lsof_f else (None if open_snapshot is _OPEN_UNSET else open_snapshot)
    rows = [r for r in rows if r["kind"] != "dir" or _ino(r["path"]) not in seen_ino]
    _set_class_placement(rows, primary_roots or [], seat_paths or [], expected)
    co_rows = [r for r in rows if r["kind"] != "dir"]
    borrow_unknown = borrow_edges_unknown or _borrow_edges_unknown(co_rows)
    if quick:
        borrowed = set(borrowed_objects or ())
        for row in co_rows:
            if row["_objects"] and row["_objects"] in borrowed:
                row["_reasons"].append("alternates-source")
        for row in rows:
            mapped = _mapped_owner(row["path"], owner_rules or [])
            row["owner"] = mapped or "-"
            if row["kind"] == "dir":
                row.update(verdict="-", reasons="", open="-", tier="-")
                continue
            path = row["path"]
            real = _safe_realpath(path) or path
            names = {path, real}
            is_primary = _is_primary_row(row, primary)
            is_protected = any(_under(n, p) or _under(p, n) for n in names for p in protect)
            old = row["_newest"] < now - stale_days * 86400
            candidate = (not is_protected and not is_primary and old
                         and not row["_reasons"] and not borrow_unknown)
            if borrow_unknown:
                rs = set(row["_reasons"]) | {"borrow-edges-unknown"}
                ordered = sorted(rs, key=REASON_ORDER.index)
                row.update(verdict="HOLD", reasons=",".join(ordered), open="-", tier="HOLD")
            elif "alternates-source" in row["_reasons"]:
                row.update(verdict="HOLD", reasons="alternates-source", open="-", tier="HOLD")
            elif row["_reasons"]:
                ordered = sorted(set(row["_reasons"]), key=REASON_ORDER.index)
                row.update(verdict="HOLD", reasons=",".join(ordered), open="-", tier="HOLD")
            else:
                row.update(verdict="CANDIDATE" if candidate else "-", reasons="",
                           open="-", tier="CANDIDATE" if candidate else "-")
        rows.sort(key=lambda r: (-r["allocated_gb"], r["path"], r["kind"]))
        return rows
    borrowed = _borrowed_object_dirs(co_rows) | set(borrowed_objects or ())
    row_gitdirs = {r["_gitdir"] for r in co_rows if r["_gitdir"]}
    for r in co_rows:
        if r["_modules"] - row_gitdirs:
            # A submodule repo kept in .git/modules with no checkout row (e.g. after deinit) can
            # hold commits nothing else has, and no row of its own checks them.
            r["_reasons"].append("orphan-module")
        names = {r["path"]}
        resolved = _safe_realpath(r["path"])
        if resolved is not None:
            names.add(resolved)
        if r["_objects"] and r["_objects"] in borrowed:
            r["_reasons"].append("alternates-source")  # another checkout reads objects from this one
        if borrow_unknown:
            r["_reasons"].append("borrow-edges-unknown")
        if any("remote-ci-managed" in n.split(os.sep) for n in names):
            r["_reasons"].append("remote-ci-seat")  # goal-flight's lease logic owns these seats
        # Protected: the row is at/under a protected path, or contains one (deleting it deletes that).
        if any(_under(n, p) or _under(p, n) for n in names for p in protect):
            r["_reasons"].append("protected")
        # A source checkout directly under a primary root (default ~/Repos) is what other work
        # depends on and no minter re-creates; its linked worktrees and nested seats are not primary.
        if _is_primary_row(r, primary):
            r["_reasons"].append("primary")
    open_complete = opens is not None and getattr(opens, "complete", True)
    scanned_processes = getattr(opens, "scanned_processes", 0) if opens is not None else 0
    not_visible_processes = getattr(opens, "not_visible_processes", 0) if opens is not None else 0
    incomplete_processes = getattr(opens, "incomplete_processes", 0) if opens is not None else 0
    open_by = _count_open(co_rows, opens) if open_complete else {}
    process_owner = _process_owners(rows, opens) if open_complete else {}
    for row in rows:
        row["_scanned_processes"] = scanned_processes
        row["_not_visible_processes"] = not_visible_processes
        row["_incomplete_processes"] = incomplete_processes
    rules = owner_rules or []
    for r in rows:
        mapped = _mapped_owner(r["path"], rules)
        proc = process_owner.get(r["path"])
        remote = r.get("_remote_name")
        if mapped is not None:
            r["owner"] = mapped
        elif proc is not None:
            r["owner"] = proc
        else:
            r["owner"] = remote or "-"
    for r in co_rows:
        if not open_complete:
            r["open"] = "-"
            r["_reasons"].append("open-unknown")
        else:
            resolved = _safe_realpath(r["path"]) or r["path"]
            r["open"] = open_by.get(resolved, 0)
            if r["open"]:
                r["_reasons"].append("open")
        if r["_newest"] > now - stale_days * 86400:
            r["_reasons"].append("recent")
    # `submodule` alone only keeps that row out of the plan; deleting its parent is still fine.
    own_review = {r["path"] for r in co_rows if set(r["_reasons"]) - {"submodule"}}
    for r in co_rows:
        # Deleting a checkout deletes every checkout nested in it, so their REVIEW is its REVIEW.
        pre = r["path"] + os.sep
        if any(p.startswith(pre) for p in own_review):
            r["_reasons"].append("nested-review")
    for r in rows:
        if r["kind"] == "dir":
            r.update(verdict="-", reasons="", open="-" if not open_complete else None,
                     tier="-", placement="-", _location="-")
        else:
            rs = sorted(set(r["_reasons"]), key=REASON_ORDER.index)
            r.update(verdict="REVIEW" if rs else "SAFE", reasons=",".join(rs), tier=tier_of(set(rs)))
    rows.sort(key=lambda r: (-r["private_gb"], r["path"], r["kind"]))
    return rows


def _plannable_path(p: str) -> bool:
    """Paths printed for a cleanup step must be one line and must not be symlinks."""
    return "\n" not in p and "\r" not in p


def _plan_rows(rows: list[dict]) -> list[dict]:
    """The rows a delete plan covers: SAFE or SALVAGE, full-bytes (NON-COW), one-line paths, not
    symlinks, and not inside another planned row (removing that one removes them)."""
    pick = [r for r in rows if r["tier"] in ("SAFE", "SALVAGE") and r["cow"] == "NON-COW"
            and _plannable_path(r["path"]) and not os.path.islink(r["path"])]
    tops = [r["path"] for r in pick]
    return [r for r in pick if not any(t != r["path"] and _under(r["path"], t) for t in tops)]


def _plain_branch(r: dict) -> str:
    return re.sub(r"[^A-Za-z0-9._/+-]", "?", r["branch"])


def _saves(r: dict) -> str:
    """What the salvage block keeps for a row, e.g. `patch+untracked-tar+bundle`."""
    rs = set(r["reasons"].split(",")) if r["reasons"] else set()
    parts = (["patch", "untracked-tar"] if "dirty" in rs else []) + (["bundle"] if rs & BUNDLE_REASONS else []) \
        + (["ignored-tar"] if "ignored-data" in rs else [])
    return "+".join(parts) or "-"


_HEREDOC = "GF_COW_AUDIT_LIST_EOF"
_PATCH_FLAGS = ("--binary --no-color --no-relative --no-ext-diff --no-textconv --src-prefix=a/ --dst-prefix=b/")


def _salvage_cmds(r: dict, dest: str) -> list[str]:
    """Literal commands that save what only this checkout holds, into dest, which must not exist
    yet: `mkdir` of the leaf (not -p) fails on an earlier salvage, so nothing is overwritten.
    Restore: clone the remote, fetch refs.bundle, check out HEAD, `git apply --cached index.patch`,
    `git apply worktree.patch` (skip an empty patch), unpack the tars."""
    rs = set(r["reasons"].split(","))
    q, d = shlex.quote(r["path"]), shlex.quote(dest)
    g = (f"git --no-optional-locks -c core.fsmonitor=false -c core.hooksPath=/dev/null -c log.showSignature=false"
         f" -C {q} --git-dir {shlex.quote(r['_gitdir'])} --work-tree {q}")
    cmds = [f"mkdir -p {shlex.quote(os.path.dirname(dest))}", f"mkdir {d}",
            f"{g} rev-parse HEAD > {d}/HEAD", f"{g} remote -v > {d}/remotes"]
    if rs & BUNDLE_REASONS:
        if r["_bundle_empty"]:
            # Nothing a bundle would add over the remote's default branch: record the commit ids.
            pats = " ".join(shlex.quote(x) for x in r["_bundle_revs"] if x.startswith("refs/"))
            cmds.append(f"{g} for-each-ref {shlex.quote('--format=%(objectname) %(refname)')} {pats}".rstrip()
                        + f" > {d}/refs.txt")
        else:
            revs = " ".join(shlex.quote(x) for x in r["_bundle_revs"])
            nots = " ".join(shlex.quote(t) for t in r["_bundle_base"])
            cmds.append(f"{g} bundle create {d}/refs.bundle {revs}" + (f" --not {nots}" if nots else ""))
            cmds.append(f"{g} bundle verify {d}/refs.bundle")
    if "dirty" in rs:
        cmds.append(f"{g} diff --cached {_PATCH_FLAGS} HEAD > {d}/index.patch")
        cmds.append(f"{g} diff {_PATCH_FLAGS} HEAD > {d}/worktree.patch")
        # List file first, so a failing ls-files stops the chain (a pipe would hide its status).
        cmds.append(f"{g} ls-files -z --others --exclude-standard > {d}/untracked.list")
        cmds.append(f"tar -czf {d}/untracked.tgz -C {q} --null -T {d}/untracked.list")
        cmds.append(f"find {q} -name .git -prune -o -type d -empty -print > {d}/empty-dirs.txt")
    if "ignored-data" in rs:
        # The entry list goes through a quoted here-document (no expansion; every line starts
        # with ./, so none equals the delimiter): no argument-length limit for many entries.
        listing = "\n".join("./" + n.rstrip("/") for n in r["_ignored_entries"])
        cmds.append(f"cat > {d}/ignored.list <<'{_HEREDOC}' &&\n{listing}\n{_HEREDOC}\n"
                    f"tar -czf {d}/ignored.tgz -C {q} -T {d}/ignored.list")
    return cmds


def _delete_cmd(r: dict) -> str:
    q = shlex.quote(r.get("_remove_path", r["path"]))
    if r["link"] == "linked" and r["_main_repo"]:
        # No --force for a clean worktree: git's own refusal is a last check at run time.  A
        # SALVAGE row with dirty files needs one --force (never the double form, which would also
        # remove a locked worktree); its changes were saved by the preceding commands.
        force = "--force " if "dirty" in r["reasons"].split(",") else ""
        return f"git -C {shlex.quote(r['_main_repo'])} worktree remove {force}-- {q}"
    return f"rm -rf -- {q}"


def _plan_row_block(r: dict, salvage_dir: str, used: set[str]) -> list[str]:
    out = [f"# {r['tier']} {r['private_gb']:.2f} GB private, newest write {r['newest_utc']}, "
           f"branch {_plain_branch(r)}" + (f", saves {_saves(r)}" if r["tier"] == "SALVAGE" else "")]
    cmds = [_delete_cmd(r)]
    if r["tier"] == "SALVAGE":
        name = re.sub(r"[^A-Za-z0-9._-]+", "_", r["path"].strip(os.sep))[-120:] or "checkout"
        base, n = name, 2
        while name in used:
            name, n = f"{base}-{n}", n + 1
        used.add(name)
        cmds = _salvage_cmds(r, os.path.join(salvage_dir, name)) + cmds
    return out + [c + " &&" for c in cmds[:-1]] + [cmds[-1]]


def delete_plan(rows: list[dict], salvage_dir: str, verify_candidate=None,
                verdict: str | None = None, borrow_edges_unknown: bool = False) -> str:
    """A reviewable shell script: SAFE rows are deleted; SALVAGE rows are first saved into
    salvage_dir, with every step chained by `&&` so a failed save stops that row's delete."""
    if borrow_edges_unknown:
        pick, blocks = [], []
    elif verify_candidate is None:
        pick = _plan_rows(rows)
        blocks = None
    else:
        checked: list[dict] = []
        blocks_by_path: dict[str, list[str]] = {}
        used: set[str] = set()
        for candidate in sorted((r for r in rows if r["tier"] == "CANDIDATE"),
                                key=lambda r: (-r["private_gb"], r["path"])):
            if not _plannable_path(candidate["path"]) or os.path.islink(candidate["path"]):
                continue
            r = verify_candidate(candidate)
            if verdict and (r["tier"] != verdict and
                            not (verdict == "REVIEW" and r["tier"] in ("SALVAGE", "HOLD"))):
                continue
            if r["tier"] in ("SAFE", "SALVAGE"):
                checked.append(r)
                blocks_by_path[r["path"]] = _plan_row_block(r, salvage_dir, used)
        pick = _plan_rows(checked)
        blocks = [blocks_by_path[r["path"]] for r in pick]
    salvage = [r for r in pick if r["tier"] == "SALVAGE"]
    out = ["#!/bin/sh",
           "unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_OBJECT_DIRECTORY "
           "GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_NAMESPACE GIT_CEILING_DIRECTORIES",
           f"# goalflight_cow_audit delete plan, {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}"
           f" on {re.sub(r'[^A-Za-z0-9._-]', '?', socket.gethostname())}",
           f"# {len(pick)} rows, {sum(r['private_gb'] for r in pick):.2f} private GB "
           f"({len(pick) - len(salvage)} SAFE, {len(salvage)} SALVAGE; NON-COW only)",
           f"# SALVAGE rows save a patch/bundle/tar first, under {shlex.quote(salvage_dir)}",
           "# Review it, drop any row you do not want, then run it.  Nothing has been deleted.",
           "# Clones borrowing objects from outside the scanned roots were not checked."]
    if borrow_edges_unknown:
        out.append("# no rows planned: borrow-edges-unknown")
    if blocks is None:
        used: set[str] = set()
        blocks = [_plan_row_block(r, salvage_dir, used) for r in pick]
    for block in blocks:
        out.extend(block)
    out.append("# Afterwards re-run the audit and compare `df -h` from before and after.")
    return "\n".join(out) + "\n"


def _cell(v) -> str:
    return "-" if v is None or v == "" else str(v)


TSV_HEADER = ("private_gb\tallocated_gb\tprivate_frac\tcow\tkind\tfiles\tnewest_utc\tapi\thardlinked_gb\tpath\t"
              + "\t".join(EXTRA_COLS))


def _tsv_line(r: dict) -> str:
    return ("%.2f\t%.2f\t%.2f\t%s\t%s\t%d\t%s\t%s%s\t%.2f\t%s\t" % (
        r["private_gb"], r["allocated_gb"], r["private_frac"], r["cow"], r["kind"], r["files"],
        r["newest_utc"], r["api"], "~" if r["estimated"] else "", r["hardlinked_gb"], r["path"])
        + "\t".join(_cell(r[c]) for c in EXTRA_COLS))


def _lead_reason(r: dict) -> str:
    """The reason a row is attributed to: for HOLD its most important HOLD-class reason, else its first."""
    rs = r["reasons"].split(",") if r["reasons"] else []
    if r["tier"] == "HOLD":
        return next((x for x in HOLD_ORDER if x in rs), rs[0] if rs else "-")
    return rs[0] if rs else "-"


def _by_primary_reason(rows: list[dict]) -> str:
    """GB per reason, each row counted once under its lead reason, so the parts add up."""
    acc: Counter = Counter()
    for r in rows:
        acc[_lead_reason(r)] += r["private_gb"]
    return ", ".join(f"{k} {v:.2f}" for k, v in sorted(acc.items(), key=lambda kv: (-kv[1], kv[0])))


def cleanup_block(shown: list[dict]) -> str:
    """The stderr section a human reads first: the full-bytes checkouts that are cleanup targets."""
    targets = sorted(_plan_rows(shown), key=lambda r: (-r["private_gb"], r["path"]))
    safe = sum(r["private_gb"] for r in targets if r["tier"] == "SAFE")
    salv = sum(r["private_gb"] for r in targets if r["tier"] == "SALVAGE")
    lines = [f"# CLEANUP TARGETS: {len(targets)} non-COW checkouts, {safe + salv:.2f} GB freeable "
             f"(SAFE {safe:.2f} GB, SALVAGE {salv:.2f} GB)"]
    for r in targets:
        what = f"  saves {_saves(r)}" if r["tier"] == "SALVAGE" else ""
        lines.append(f"#   {r['tier']:<7} {r['private_gb']:8.2f} GB  newest {r['newest_utc']}{what}  "
                     + r["path"].replace("\n", "?").replace("\r", "?"))
    hold = [r for r in shown if r["cow"] == "NON-COW" and r["tier"] == "HOLD"]
    lines.append(f"# NOT TARGETS (HOLD): {len(hold)} checkouts, {sum(r['private_gb'] for r in hold):.2f} GB"
                 + (f" ({_by_primary_reason(hold)})" if hold else ""))
    hints = {"ignored-data-large": "big ignored data; opt in with --regenerable NAME (e.g. build) or a larger --salvage-max-gb",
             "untracked-large": "big untracked files (run results are data); commit or move them, or a larger --salvage-max-gb",
             "salvage-large": "untracked + ignored data together exceed --salvage-max-gb; opt in with a larger cap"}
    for reason, hint in hints.items():
        big = [r for r in hold if reason in r["reasons"].split(",")]
        if big:
            lines.append(f"#   {reason}: {len(big)} checkouts, {sum(r['private_gb'] for r in big):.2f} GB hold {hint}")
    if targets:
        lines.append("# next: rerun with --delete-plan > plan.sh (SALVAGE rows are saved to --salvage-dir "
                     "first), review it, run it, then re-check `df -h`")
    return "\n".join(lines) + "\n"


def misplaced_block(shown: list[dict], limit: int = 15) -> str:
    """stderr summary of checkouts outside the expected places, by location class."""
    mis = sorted((r for r in shown if r.get("placement") == "misplaced"), key=lambda r: (-r["private_gb"], r["path"]))
    if not mis:
        return ""
    lines = [f"# MISPLACED: {len(mis)} checkouts, {sum(r['private_gb'] for r in mis):.2f} GB private "
             f"({sum(r['private_gb'] for r in mis if r['cow'] == 'NON-COW'):.2f} GB in NON-COW)"]
    by: dict[str, list[dict]] = {}
    for r in mis:
        by.setdefault(r["_location"], []).append(r)
    lines.append("#   by location: " + ", ".join(
        f"{k} {len(v)} ({sum(r['private_gb'] for r in v):.2f} GB)"
        for k, v in sorted(by.items(), key=lambda kv: -sum(r["private_gb"] for r in kv[1]))))
    for r in mis[:limit]:
        lines.append(f"#   {r['private_gb']:8.2f} GB  {r['tier']:<7} newest {r['newest_utc']}  {r['_location']:<18} "
                     + r["path"].replace("\n", "?").replace("\r", "?"))
    if len(mis) > limit:
        lines.append(f"#   ... and {len(mis) - limit} more")
    return "\n".join(lines) + "\n"


def _tier_summary(co: list[dict]) -> str:
    nc = [r for r in co if r["cow"] == "NON-COW"]
    parts = []
    for t in ("SAFE", "SALVAGE", "HOLD"):
        rs = [r for r in nc if r["tier"] == t]
        gb = sum(r["private_gb"] for r in rs)
        parts.append(f"{t} {gb:.2f}" + (f" ({_by_primary_reason(rs)})" if rs and t != "SAFE" else ""))
    return f"# NON-COW {sum(r['private_gb'] for r in nc):.2f} GB: " + " / ".join(parts)


def _noncow_groups(rows: list[dict], key: str, label: str) -> str:
    totals: Counter = Counter()
    for row in rows:
        if row["cow"] == "NON-COW":
            totals[row.get(key, "-")] += row["private_gb"]
    detail = ", ".join(f"{name} {gb:.2f} GB" for name, gb in
                        sorted(totals.items(), key=lambda item: (-item[1], str(item[0]))))
    return f"# NON-COW by {label}: {detail or '0.00 GB'}"


def _date_cutoff(date: str) -> float:
    return datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()


LOCAL_CONFIG_PATH = "~/.config/goalflight/cow-audit.json"
LOCAL_CONFIG_KEYS = {"protect", "seat_parents", "expected"}


def _local_config() -> dict[str, list[str]]:
    """Read optional local path lists without adding machine-specific values to the repo."""
    path = os.path.expanduser(LOCAL_CONFIG_PATH)
    path = _safe_realpath(path)
    if path is None:
        return {}
    try:
        with open(path, encoding="utf-8") as fh:
            config = json.load(fh)
    except FileNotFoundError:
        return {}
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    if not isinstance(config, dict):
        raise ValueError(f"{path} must contain a JSON object")
    unknown = set(config) - LOCAL_CONFIG_KEYS
    if unknown:
        raise ValueError(f"{path} has unsupported keys: {', '.join(sorted(unknown))}")
    for key, values in config.items():
        if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
            raise ValueError(f"{path} field {key!r} must be a list of strings")
        if any(not value or "\0" in value for value in values):
            raise ValueError(f"{path} field {key!r} cannot contain empty strings or NULs")
    return config


def _remote_argv(original: list[str], plan: bool = False) -> list[str]:
    valued = ("--hosts", "--host-jobs", "--host-timeout", "--plan-prefix")
    out, i = [], 0
    while i < len(original):
        token = original[i]
        if token in valued:
            i += 2
            continue
        if any(token.startswith(option + "=") for option in valued):
            i += 1
            continue
        if token in ("--json", "--paths-only", "--delete-plan"):
            i += 1
            continue
        out.append(token)
        i += 1
    out.append("--delete-plan" if plan else "--json")
    return out


def _safe_realpath(path: str) -> str | None:
    """Resolve a path component by component, refusing unreadable or looping symlinks."""
    path = os.path.abspath(path)
    current, pending, links = os.sep, path.split(os.sep)[1:], 0
    while pending:
        part = pending.pop(0)
        if not part:
            continue
        if part == ".":
            continue
        if part == "..":
            current = os.path.dirname(current)
            continue
        candidate = os.path.join(current, part)
        try:
            st, target = _realpath_component(candidate)
        except FileNotFoundError:
            # Keep processing components: a later ".." can expose an existing symlink to resolve.
            current = candidate
            continue
        except _ReadlinkError:
            return None
        except OSError:
            return None
        if stat.S_ISLNK(st.st_mode):
            links += 1
            if links > 40:
                return None
            if os.path.isabs(target):
                current = os.sep
                pending = target.split(os.sep)[1:] + pending
            else:
                pending = target.split(os.sep) + pending
        else:
            current = candidate
    resolved = os.path.normpath(current)
    return resolved


resolve = _safe_realpath


def _safe_worktree_path(path: str) -> str | None:
    """Resolve worktree ancestors before a no-follow check on the final entry."""
    name = os.path.basename(path)
    parent = _safe_realpath(os.path.dirname(path))
    return os.path.join(parent, name) if parent is not None else None


def _write_plan_exclusive(target: str, plan: str) -> bool:
    """Create a private, new plan file without following a target or parent symlink blindly."""
    target = os.path.abspath(target)
    parent = _safe_realpath(os.path.dirname(target))
    basename = os.path.basename(target)
    if parent is None:
        return False
    safe_target = os.path.join(parent, basename)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    fd = os.open(safe_target, flags, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fd = -1
            fh.write(plan)
    finally:
        if fd >= 0:
            os.close(fd)
    return True


def _fleet(args, original: list[str]) -> int:
    """Run independent read-only audits on hosts and merge identity-checked JSON rows."""
    hosts = [h.strip() for h in args.hosts.split(",") if h.strip()]
    if not hosts:
        print("--hosts requires at least one host", file=sys.stderr)
        return 2
    script = os.path.abspath(__file__)
    json_args = _remote_argv(original)
    plan_args = _remote_argv(original, plan=True)

    def run_host(index_host):
        index, host = index_host
        deadline = (time.monotonic() + args.host_timeout
                    if args.host_timeout is not None else None)
        remote_script = f"/tmp/cow-audit-{os.getpid()}-{index}.py"

        def remaining():
            if deadline is None:
                return None
            timeout = deadline - time.monotonic()
            if timeout <= 0:
                raise subprocess.TimeoutExpired(["ssh", host], args.host_timeout)
            return timeout

        try:
            copied = subprocess.run(["scp", script, f"{host}:{remote_script}"], capture_output=True,
                                    text=True, timeout=remaining())
            if copied.returncode:
                return host, None, "ERROR", "", None, 0
            ident = subprocess.run(["ssh", host, "hostname", "-s"], capture_output=True, text=True,
                                   timeout=remaining())
            hostname = ident.stdout.strip().splitlines()[0] if ident.returncode == 0 and ident.stdout.strip() else ""
            if not hostname or hostname != host:
                return host, None, "IDENTITY-FAIL", hostname, None, 0

            command = shlex.join(["python3", remote_script, *json_args])
            result = subprocess.run(["ssh", host, command], capture_output=True, text=True,
                                    timeout=remaining())
            if result.returncode:
                return host, None, "ERROR", hostname, None, (0, 0, 0)
            rows = []
            for line in result.stdout.splitlines():
                if line:
                    row = json.loads(line)
                    row["host"] = hostname
                    rows.append(row)
            match = re.search(
                r"^# open-scan: (\d+) processes scanned, (\d+) not visible \(EPERM\), (\d+) incomplete$",
                result.stderr, re.MULTILINE)
            open_scan = tuple(map(int, match.groups())) if match else (0, 0, 0)
            plan = None
            if args.delete_plan:
                command = shlex.join(["python3", remote_script, *plan_args])
                result = subprocess.run(["ssh", host, command], capture_output=True, text=True,
                                        timeout=remaining())
                if result.returncode:
                    return host, None, "ERROR", hostname, None, open_scan
                plan = result.stdout
            return host, rows, "OK", hostname, plan, open_scan
        except subprocess.TimeoutExpired:
            return host, None, "TIMEOUT", "", None, (0, 0, 0)
        except (OSError, subprocess.SubprocessError, ValueError, json.JSONDecodeError):
            return host, None, "ERROR", "", None, (0, 0, 0)

    with ThreadPoolExecutor(max_workers=max(1, args.host_jobs)) as pool:
        results = list(pool.map(run_host, enumerate(hosts)))
    merged, failed, successful_hosts = [], 0, 0
    for host, rows, status, identity, plan, open_scan in results:
        if rows is None:
            failed += 1
            label = status
            print(f"# {label} {host}", file=sys.stderr)
            continue
        successful_hosts += 1
        merged.extend(rows)
        gb = sum(r["private_gb"] for r in rows if r["cow"] == "NON-COW")
        if args.delete_plan:
            safe_host = re.sub(r"[^A-Za-z0-9._-]", "_", identity)
            target = os.path.abspath(f"{args.plan_prefix}-{safe_host}.sh")
            try:
                written = _write_plan_exclusive(target, plan)
            except OSError:
                written = False
            if not written:
                failed += 1
                print(f"# ERROR {identity}: plan file not created", file=sys.stderr)
        print(f"# HOST {identity}: {len(rows)} rows, {gb:.2f} GB NON-COW, "
              f"open-scan: {open_scan[0]} processes scanned, {open_scan[1]} not visible (EPERM), "
              f"{open_scan[2]} incomplete", file=sys.stderr)
    for row in merged:
        print(json.dumps(row))
    total = sum(r["private_gb"] for r in merged)
    noncow = sum(r["private_gb"] for r in merged if r["cow"] == "NON-COW")
    print(f"# FLEET: {successful_hosts} hosts, {len(merged)} rows, "
          f"{total:.2f} GB private total, {noncow:.2f} GB NON-COW", file=sys.stderr)
    _summary_groups(merged, None)
    return 2 if failed else 0


def _summary_groups(rows: list[dict], created: tuple[str, float] | None) -> None:
    print(_noncow_groups(rows, "owner", "owner"), file=sys.stderr)
    print(_noncow_groups(rows, "class", "class"), file=sys.stderr)
    if created:
        date, cutoff = created
        subset = [r for r in rows if r["_born"] is not None and r["_born"] >= cutoff]
        print(_noncow_groups(subset, "class", f"class created since {date}"), file=sys.stderr)


def _candidate_summary(rows: list[dict]) -> str:
    candidates = [r for r in rows if r["tier"] == "CANDIDATE"]
    allocated = sum(r["allocated_gb"] for r in candidates)
    lines = [f"# CANDIDATE: {len(candidates)} rows, private size unmeasured "
             f"({allocated:.2f} GB allocated observed)"]
    for key in ("class", "placement"):
        groups: dict[str, list[dict]] = {}
        for row in candidates:
            groups.setdefault(row.get(key, "-"), []).append(row)
        detail = ", ".join(f"{name} {len(group)} rows {sum(r['allocated_gb'] for r in group):.2f} GB allocated observed"
                            for name, group in sorted(groups.items(),
                                                      key=lambda item: (-sum(r["allocated_gb"] for r in item[1]),
                                                                        str(item[0]))))
        lines.append(f"# CANDIDATE by {key}: {detail or '0 rows 0.00 GB'}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    original = list(sys.argv[1:] if argv is None else argv)
    ap = argparse.ArgumentParser(description="Find git checkouts and folders that own their disk blocks "
                                             "(APFS private size), with a safe-to-delete verdict.",
                                 epilog=f"Optional local lists are read from {LOCAL_CONFIG_PATH}.")
    ap.add_argument("--root", action="append", help="root to trawl for checkouts (repeatable); "
                    "default ~/Repos and ~/.goal-flight when neither --root nor --dirs is given")
    ap.add_argument("--dirs", action="append", default=[],
                    help="size every folder --dirs-depth below this root as a `dir` row (repeatable)")
    ap.add_argument("--dirs-depth", type=int, default=1, help="depth of --dirs rows below the root (default 1)")
    ap.add_argument("--seat-parent", action="append",
                    help="glob for immediate job-tree children (repeatable; adds to defaults and local config)")
    ap.add_argument("--owners", help="tab-separated checkout glob and owner map")
    ap.add_argument("--created-since", help="only show rows born on or after this UTC date (YYYY-MM-DD)")
    ap.add_argument("--hosts", help="comma-separated SSH hosts to audit")
    ap.add_argument("--host-jobs", type=int, default=4, help="parallel fleet hosts (default 4)")
    ap.add_argument("--host-timeout", type=float, help="optional per-host timeout in seconds")
    ap.add_argument("--open-scan", choices=("libproc", "lsof", "thorough"),
                    help="open-path scan (default: libproc on macOS, lsof on Linux; lsof is Linux-only; "
                         "thorough also checks mapped files)")
    ap.add_argument("--plan-prefix", default="cow-plan", help="local fleet plan filename prefix")
    ap.add_argument("--max-depth", type=int, default=100,
                    help="discovery depth below each root outside checkouts (default %(default)s)")
    ap.add_argument("--big-mib", type=float, default=1.0, help="files at least this size are measured exactly")
    ap.add_argument("--sample-every", type=int, default=16, help="measure 1 in N small files (default 16)")
    ap.add_argument("--exact", action="store_true", help="measure every file (no sampling)")
    ap.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1), help="rows measured in parallel")
    ap.add_argument("--stale-days", type=float, default=7.0,
                    help="a write newer than this many days makes a checkout REVIEW (recent); default 7")
    ap.add_argument("--quick", action="store_true",
                    help="sample modification dates for preliminary candidates; delete plans recheck them thoroughly")
    ap.add_argument("--min-gb", type=float, default=0.0, help="only print rows with at least this many private GB")
    ap.add_argument("--verdict", choices=("SAFE", "SALVAGE", "HOLD", "REVIEW", "CANDIDATE"),
                    help="only print rows of this tier (REVIEW = SALVAGE or HOLD)")
    ap.add_argument("--salvage-max-gb", type=float, default=1.0,
                    help="ignored data above this size makes a checkout HOLD (ignored-data-large); default 1")
    ap.add_argument("--salvage-dir", help="where --delete-plan saves SALVAGE rows "
                    "(default ~/checkout-salvage/<UTC YYYYMMDDTHHMMSSZ>); must not be inside any audited row")
    ap.add_argument("--regenerable", action="append", default=[],
                    help="also treat ignored directories with this name as rebuildable (repeatable; e.g. build)")
    ap.add_argument("--primary-root", action="append",
                    help="a repo directly under this dir is a primary source checkout: HOLD `primary` "
                         "(repeatable; default ~/Repos)")
    ap.add_argument("--older-than-days", type=float, help="only print rows whose newest write is older than this")
    ap.add_argument("--protect", action="append", default=[],
                    help=f"a checkout at, under or containing this path is REVIEW `protected` (repeatable); "
                         f"{', '.join(DEFAULT_PROTECT)} are always protected")
    ap.add_argument("--wide", action="store_true",
                    help="also search ~, /private/tmp and $TMPDIR for misplaced checkouts (same filesystem only; "
                         "Library, .Trash, caches and --prune names are skipped)")
    ap.add_argument("--prune", action="append", default=[],
                    help="also skip directories with this name during discovery (repeatable)")
    ap.add_argument("--expected", action="append",
                    help="glob (per path component, ~ expanded) for where checkouts belong; repeatable, adds to "
                         "defaults and local config")
    out = ap.add_mutually_exclusive_group()
    out.add_argument("--json", action="store_true", help="emit JSON lines instead of TSV")
    out.add_argument("--paths-only", action="store_true", help="print only the selected paths, one per line")
    out.add_argument("--delete-plan", action="store_true",
                     help="print a reviewable shell script removing selected SAFE NON-COW checkouts; runs nothing")
    out.add_argument("--verify", nargs="+", metavar="PATH",
                     help="thoroughly re-check only these checkout paths and print their tier and reasons")
    args = ap.parse_args(argv)
    if args.open_scan == "lsof" and not sys.platform.startswith("linux"):
        ap.error("--open-scan lsof is supported only on Linux")
    try:
        config = _local_config()
    except ValueError as exc:
        ap.error(str(exc))
    if args.dirs_depth < 0:
        ap.error("--dirs-depth must be >= 0")
    if args.host_jobs < 1 or (args.host_timeout is not None and args.host_timeout <= 0):
        ap.error("--host-jobs and --host-timeout must be positive")
    if args.quick and args.verify:
        ap.error("--quick cannot be combined with --verify")
    if args.hosts and args.verify:
        ap.error("--verify cannot be combined with --hosts")
    try:
        created = (args.created_since, _date_cutoff(args.created_since)) if args.created_since else None
    except ValueError:
        ap.error("--created-since must be YYYY-MM-DD")

    verify_paths = None
    if args.verify:
        verify_paths = []
        for path in args.verify:
            expanded = os.path.expanduser(path)
            resolved = _safe_realpath(expanded)
            if resolved is None:
                ap.error("--verify PATH cannot be safely resolved")
            verify_paths.append(_display(resolved))
    if args.hosts:
        remote_original = list(original)
        for key, option in (("protect", "--protect"), ("seat_parents", "--seat-parent"),
                            ("expected", "--expected")):
            for value in config.get(key, []):
                remote_original.extend((option, value))
        return _fleet(args, remote_original)

    roots = args.root or ([] if args.dirs else ["~/Repos", "~/.goal-flight"])
    if args.wide:
        roots = [*roots, *wide_roots()]
    seat_patterns = [*DEFAULT_SEAT_PARENTS, *config.get("seat_parents", []), *(args.seat_parent or [])]
    seat_candidates = _seat_candidates(seat_patterns)
    every = 1 if args.exact else max(1, args.sample_every)
    now = time.time()
    audit_options = {
        "dirs": args.dirs, "dirs_depth": args.dirs_depth, "jobs": args.jobs,
        "stale_days": args.stale_days, "now": now,
        "protect": [*DEFAULT_PROTECT, *config.get("protect", []), *args.protect],
        "primary_roots": args.primary_root or ["~/Repos"],
        "opts": {"salvage_max": int(args.salvage_max_gb * 1e9), "regenerable": frozenset(args.regenerable)},
        "prune": frozenset(args.prune),
        "expected": [*DEFAULT_EXPECTED, *config.get("expected", []), *(args.expected or [])],
        "seat_paths": seat_candidates, "owner_rules": _owner_rules(args.owners),
        "open_scan": args.open_scan,
        "include_born": created is not None,
    }
    census_borrowed: set[str] = set()
    census_issues: list[dict] = []
    census_unknown = False
    census_needed = args.delete_plan or verify_paths is not None
    if census_needed:
        census_roots = [*roots, *(verify_paths or [])]
        census_borrowed, census_issues = _borrower_census(census_roots, seat_candidates)
        census_unknown = bool(census_issues)
    quick_scan = args.quick or args.delete_plan
    rows = audit(roots, args.max_depth, int(args.big_mib * 1024 * 1024), every,
                 quick=quick_scan, paths=verify_paths, borrowed_objects=census_borrowed,
                 borrow_edges_unknown=census_unknown, **audit_options)
    shown = [r for r in rows if ((args.delete_plan and r["tier"] == "CANDIDATE")
                                 or (r["allocated_gb"] if quick_scan else r["private_gb"]) >= args.min_gb)
             and (args.verdict is None or (args.delete_plan and r["tier"] == "CANDIDATE")
                  or r["tier"] == args.verdict
                  or (args.verdict == "REVIEW" and r["tier"] in ("SALVAGE", "HOLD")))
             and (args.older_than_days is None or r["_newest"] < now - args.older_than_days * 86400)
             and (created is None or (r["_born"] is not None and r["_born"] >= created[1]))]
    # A newline or carriage return in a path would split it into two lines (two commands) downstream.
    unsafe = [r for r in shown if not _plannable_path(r["path"])]
    borrow_cause_rows = census_issues if census_needed else rows
    if args.delete_plan:
        sdir = os.path.abspath(os.path.expanduser(
            args.salvage_dir or f"~/checkout-salvage/{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))}"))
        real = _safe_realpath(sdir)
        if real is None:
            print("--salvage-dir cannot be safely resolved", file=sys.stderr)
            return 2
        inside = [r["path"] for r in rows if _under(sdir, r["path"])
                  or _under(real, _safe_realpath(r["path"]) or r["path"])]
        if inside or not _plannable_path(sdir):
            print("--salvage-dir must not be inside an audited row (deleting it would delete the salvage)",
                  file=sys.stderr)
            return 2
        candidates = [r for r in shown if r["tier"] == "CANDIDATE"
                      and _plannable_path(r["path"]) and not os.path.islink(r["path"])]
        open_snapshot = (_open_paths() if args.open_scan is None else _open_paths(args.open_scan)) \
            if candidates else None
        verified_by_path = {}
        borrow_unknown = census_unknown or _borrow_edges_unknown(rows)
        if candidates:
            checked_rows = audit(roots, args.max_depth, int(args.big_mib * 1024 * 1024), every,
                                 quick=False, paths=[r["path"] for r in candidates],
                                 open_snapshot=open_snapshot, borrowed_objects=census_borrowed,
                                 borrow_edges_unknown=borrow_unknown,
                                 **audit_options)
            verified_by_path = {r["path"]: ({**r, "tier": "HOLD"}
                                             if r["private_gb"] < args.min_gb else r)
                                for r in checked_rows}
        verified = [verified_by_path.get(r["path"], {**r, "tier": "HOLD"}) for r in candidates]

        def verify_candidate(row: dict) -> dict:
            return verified_by_path.get(row["path"], {**row, "tier": "HOLD"})

        sys.stdout.write(delete_plan(shown, sdir, verify_candidate if candidates else None, args.verdict,
                                     borrow_edges_unknown=borrow_unknown))
    elif args.paths_only:
        for r in shown:
            if _plannable_path(r["path"]):
                print(r["path"])
    elif args.verify:
        print("path\ttier\treasons")
        requested = set(verify_paths or ())
        for r in shown:
            if r["path"] in requested:
                print(f"{r['path']}\t{r['tier']}\t{r['reasons'] or '-'}")
    elif args.json:
        for r in shown:
            print(json.dumps({k: v for k, v in r.items() if not k.startswith("_")}))
    else:
        print(TSV_HEADER)
        for r in shown:
            print(_tsv_line(r))
    if quick_scan:
        print(_candidate_summary(rows), file=sys.stderr)
        sys.stderr.write(_borrow_unknown_summary(borrow_cause_rows))
        if args.delete_plan:
            print(f"# plan checks: {len(verified)} candidates checked, "
                  f"{sum(r['tier'] == 'HOLD' for r in verified)} HOLD", file=sys.stderr)
            scanned = getattr(open_snapshot, "scanned_processes", 0) if open_snapshot is not None else 0
            not_visible = getattr(open_snapshot, "not_visible_processes", 0) if open_snapshot is not None else 0
            incomplete = getattr(open_snapshot, "incomplete_processes", 0) if open_snapshot is not None else 0
            print(f"# open-scan: {scanned} processes scanned, {not_visible} not visible (EPERM), {incomplete} incomplete",
                  file=sys.stderr)
        if unsafe and (args.delete_plan or args.paths_only):
            print(f"# unsafe-path: {len(unsafe)} rows left out (newline or carriage return in the path)",
                  file=sys.stderr)
        return 0
    co = [r for r in rows if r["kind"] != "dir"]
    safe = [r for r in co if r["verdict"] == "SAFE"]
    tot_p = sum(r["private_gb"] for r in co)
    tot_nc = sum(r["private_gb"] for r in co if r["cow"] == "NON-COW")
    n_t = Counter(r["tier"] for r in co)
    print(f"# {len(co)} checkouts (SAFE {n_t['SAFE']}, SALVAGE {n_t['SALVAGE']}, HOLD {n_t['HOLD']}); freeable (private) total "
          f"{tot_p:.1f} GB; in NON-COW checkouts {tot_nc:.1f} GB; in SAFE checkouts "
          f"{sum(r['private_gb'] for r in safe):.1f} GB", file=sys.stderr)
    scanned = max((r.get("_scanned_processes", 0) for r in rows), default=0)
    not_visible = max((r.get("_not_visible_processes", 0) for r in rows), default=0)
    incomplete = max((r.get("_incomplete_processes", 0) for r in rows), default=0)
    print(f"# open-scan: {scanned} processes scanned, {not_visible} not visible (EPERM), {incomplete} incomplete",
          file=sys.stderr)
    if unsafe and (args.delete_plan or args.paths_only):
        print(f"# unsafe-path: {len(unsafe)} rows left out (newline or carriage return in the path)", file=sys.stderr)
    dr = [r for r in rows if r["kind"] == "dir"]
    if dr:
        print(f"# {len(dr)} dirs; private total {sum(r['private_gb'] for r in dr):.1f} GB "
              "(nested checkouts are counted in their own rows)", file=sys.stderr)
    print(_tier_summary(co), file=sys.stderr)
    sys.stderr.write(_borrow_unknown_summary(borrow_cause_rows))
    _summary_groups(rows, created)
    if created:
        born_rows = [r for r in rows if r["_born"] is not None and r["_born"] >= created[1]
                     and r["cow"] == "NON-COW"]
        print(f"# NON-COW created since {created[0]}: {len(born_rows)}, "
              f"{sum(r['private_gb'] for r in born_rows):.2f} GB", file=sys.stderr)
    sys.stderr.write(misplaced_block([r for r in shown if r["kind"] != "dir"]))
    if not (args.json or args.paths_only or args.delete_plan):
        sys.stderr.write(cleanup_block(shown))
    return 0


if __name__ == "__main__":
    sys.exit(main())
