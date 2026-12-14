#!/usr/bin/env python3
"""Disk-burn forensics: where did the free space go, and who is writing it?

Read-only (never removes, moves, or modifies anything). Standard library only.

    # clone-aware growth between two passes over explicit roots
    python3 scripts/goalflight_disk_forensics.py growth --root /data/work --interval 120 --depth 2

    # top writing processes over a window, credited to the nearest non-shell ancestor
    python3 scripts/goalflight_disk_forensics.py writers --duration 30

    # watch free space; on a fast drop (or a low floor) snapshot the evidence
    python3 scripts/goalflight_disk_forensics.py trap --out-dir ./trap-out --root /data/work \\
        --drop-gib 1.5 --window 60 --floor-gib 5

growth
    Two passes ``--interval`` seconds apart. Reports, per path group (the first
    ``--depth`` components below each root), the change in APFS *private* bytes
    and in ``st_blocks`` (what du counts). Rank by private: a copy-on-write
    clone shares its blocks and costs no free space, so a re-cloned checkout
    reads near 0 private but large allocated. Caveat: deleting one of two
    clones shows as private growth on the survivor (it now owns the blocks)
    although free space did not change. Pass 2 re-stats every file but asks
    the OS for private bytes only for files that are new or whose
    mtime/ctime/size/blocks changed. Memory grows with file count: growth keeps
    one entry per file path (both passes) for the whole walk, so scan explicit,
    bounded roots.

writers
    Samples per-process disk bytes written (libproc rusage) every
    ``--sample-every`` seconds for ``--duration`` seconds. Each process's
    delta is credited to its nearest ancestor-or-self whose command is not a
    shell or launcher wrapper (``--shell-names``), so a script's writes land on
    the program that ran it, not on the shell. Processes that start and exit
    between samples are missed (trap lists recently started processes for
    that reason).

trap
    Samples free space of ``--path`` every ``--interval`` seconds. Fires when
    free space fell by at least ``--drop-gib`` within the last ``--window``
    seconds, or is below ``--floor-gib``. On fire it writes one snapshot file
    to ``--out-dir``: free-space change, top writers, processes started in the
    last 2 minutes, and large recently written files under the explicit
    ``--root`` directories only. Runs until interrupted or ``--max-events``.
    Snapshot files are created with mode 0600 (new ``--out-dir`` 0700) and
    captured command lines are redacted: values after ``--token``,
    ``--password``, ``--key``, ``--secret`` style flags, ``NAME=value`` pairs
    whose name contains key/token/secret/password/credential, and bearer tokens
    become ``<redacted>``.

    Scan roots are never implicit. A shared parent (``/``, a mount point, the
    home directory or any ancestor of it, ``/tmp``, ``/private/var/folders``,
    the user temp dir) is refused unless ``--allow-broad-root``.

macOS-only facilities (getattrlist private bytes, libproc rusage) report
"unsupported on this platform" elsewhere and the command exits 0.
"""

from __future__ import annotations

import argparse
import collections
import ctypes
import ctypes.util
import json
import os
import re
import struct
import subprocess
import sys
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import goalflight_disk_manifest as dm

UNSUPPORTED = dm.UNSUPPORTED
IS_DARWIN = dm.IS_DARWIN
GIB = 2 ** 30
DEFAULT_SHELLS = ("sh,bash,zsh,dash,fish,ksh,tcsh,csh,env,sudo,nice,time,timeout,xargs,caffeinate,login,script")
STALE_LABEL = "recently modified (mtime) — may include refreshed, not new, data"


# --------------------------------------------------------------------------
# scan-root safety
# --------------------------------------------------------------------------

def check_scan_root(path: str, allow_broad: bool = False) -> str:
    """Return the RESOLVED (realpath) path, or raise ValueError for a root too broad to scan.

    Refused unless allow_broad: any "shared parent" (see
    ``goalflight_disk_manifest.check_shared_parent``: ``/``, a mount point, the
    home directory and its ancestors, the shared temp roots, the user temp dir).
    Also refused when it is not a directory.
    """
    ap = os.path.abspath(os.path.expanduser(path))
    if not os.path.isdir(ap):
        raise ValueError(f"scan root is not a directory: {path}")
    return dm.check_shared_parent(path, allow_broad)  # one shared guard; acts on the realpath


# --------------------------------------------------------------------------
# growth
# --------------------------------------------------------------------------

Snapshot = Dict[str, Tuple[int, int, Tuple[float, float, int]]]  # path -> (alloc, priv, stat signature)


def snapshot(roots: List[str], prev: Optional[Snapshot] = None) -> Snapshot:
    """Stat every regular file under roots (no symlinks, one filesystem per root).

    With ``prev``, private bytes are re-read only for new or changed files.
    """
    out: Snapshot = {}
    for root in roots:
        try:
            dev = os.lstat(root).st_dev
        except OSError:
            continue
        for w, ds, fs in os.walk(root, followlinks=False):
            keep = []
            for d in ds:
                q = os.path.join(w, d)
                try:
                    st = os.lstat(q)
                except OSError:
                    continue
                if not os.path.islink(q) and st.st_dev == dev:
                    keep.append(d)
            ds[:] = keep
            for f in fs:
                q = os.path.join(w, f)
                try:
                    st = os.lstat(q)
                except OSError:
                    continue
                if os.path.islink(q):
                    continue
                al = st.st_blocks * 512
                sig = (st.st_mtime, st.st_ctime, st.st_size)
                old = prev.get(q) if prev else None
                if old is not None and old[2] == sig and old[0] == al:
                    out[q] = old
                    continue
                a = dm.attrs(q) if al else None
                out[q] = (al, min(max(a[0], 0), al) if a else al, sig)
    return out


def group_key(path: str, roots: List[str], depth: int) -> str:
    """The root plus the first ``depth`` components below it."""
    for root in sorted(roots, key=len, reverse=True):
        if path == root or path.startswith(root.rstrip(os.sep) + os.sep):
            rel = os.path.relpath(path, root)
            parts = [] if rel == "." else rel.split(os.sep)
            # the last component is the file itself: it never names a group
            parts = parts[:-1][:depth] if len(parts) > 0 else []
            return os.path.join(root, *parts) if parts else root
    return path


def growth_delta(before: Dict[str, Tuple[int, int]], after: Dict[str, Tuple[int, int]],
                 roots: List[str], depth: int) -> Dict[str, Dict[str, int]]:
    """Per group: change in private bytes and in allocated bytes.

    before/after map path -> (alloc, priv). A file only in ``after`` adds its
    full size; only in ``before`` subtracts it (deleted); in both adds the
    difference, so a file that existed at pass 1 contributes only its growth.
    """
    out: Dict[str, Dict[str, int]] = collections.defaultdict(lambda: {"private": 0, "alloc": 0})
    for q, (al, pr) in after.items():
        o = before.get(q, (0, 0))
        g = out[group_key(q, roots, depth)]
        g["alloc"] += al - o[0]
        g["private"] += pr - o[1]
    for q, (al, pr) in before.items():
        if q not in after:
            g = out[group_key(q, roots, depth)]
            g["alloc"] -= al
            g["private"] -= pr
    return dict(out)


def cmd_growth(args) -> int:
    if not IS_DARWIN:
        print(f"growth: private-bytes accounting {UNSUPPORTED}; reporting allocated bytes only", file=sys.stderr)
    roots = [check_scan_root(r, args.allow_broad_root) for r in args.root]
    t0 = time.time()
    a = snapshot(roots)
    el = time.time() - t0
    time.sleep(max(0.0, args.interval - el))
    b = snapshot(roots, prev=a)
    delta = growth_delta({k: v[:2] for k, v in a.items()}, {k: v[:2] for k, v in b.items()}, roots, args.depth)
    rows = sorted(delta.items(), key=lambda kv: -kv[1]["private"])[: args.top]
    if args.json:
        print(json.dumps({"interval_s": args.interval, "pass1_s": round(el, 1),
                          "private_accounting": "apfs" if IS_DARWIN else UNSUPPORTED,
                          "groups": [{"path": k, **v} for k, v in rows]}))
        return 0
    print(f"interval~{args.interval:.0f}s pass1={el:.0f}s   private_MiB  alloc_MiB  (rank by private; alloc overstates CoW clones)")
    for k, v in rows:
        print(f"{v['private'] / 2**20:12.1f} {v['alloc'] / 2**20:10.1f}  {k}")
    return 0


# --------------------------------------------------------------------------
# writers
# --------------------------------------------------------------------------

_lib = None


def _proc_lib():
    global _lib
    if _lib is None:
        lib = ctypes.CDLL(ctypes.util.find_library("proc") or "/usr/lib/libproc.dylib", use_errno=True)
        lib.proc_listpids.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        _lib = lib
    return _lib


def read_disk_writes() -> Dict[int, int]:
    """pid -> cumulative bytes written (rusage_info_v2.ri_diskio_byteswritten, offset 152)."""
    lib = _proc_lib()
    buf = (ctypes.c_int * 40000)()
    n = lib.proc_listpids(1, 0, buf, ctypes.sizeof(buf)) // 4
    out: Dict[int, int] = {}
    for pid in buf[:n]:
        if pid <= 0:
            continue
        ri = ctypes.create_string_buffer(256)
        if lib.proc_pid_rusage(pid, 2, ri) != 0:
            continue
        out[pid] = struct.unpack_from("<Q", ri.raw, 152)[0]
    return out


_SECRET_NAME = r"(?:key|token|secret|passw(?:or)?d|credential)"
_VALUE = r"""("[^"]*"|'[^']*'|\S+)"""
_REDACTIONS = (
    (re.compile(r"(?i)(--[\w-]*" + _SECRET_NAME + r"[\w-]*)(=|\s+)" + _VALUE), r"\1\2<redacted>"),
    (re.compile(r"(?i)(?<![\w.-])([\w.-]*" + _SECRET_NAME + r"[\w.-]*)=" + _VALUE), r"\1=<redacted>"),
    (re.compile(r"(?i)(bearer\s+)\S+"), r"\1<redacted>"),
)


def redact_command(cmd: str) -> str:
    """Hide obvious secrets in a captured command line (flag values, NAME=value pairs, bearer tokens)."""
    for rx, repl in _REDACTIONS:
        cmd = rx.sub(repl, cmd)
    return cmd


def read_process_table() -> Dict[int, Tuple[int, str]]:
    """pid -> (ppid, command line) from ps."""
    out: Dict[int, Tuple[int, str]] = {}
    r = subprocess.run(["ps", "-Axo", "pid=,ppid=,command="], capture_output=True, text=True)
    for line in r.stdout.splitlines():
        p = line.split(None, 2)
        if len(p) >= 2 and p[0].isdigit() and p[1].isdigit():
            out[int(p[0])] = (int(p[1]), redact_command(p[2]) if len(p) > 2 else "")
    return out


def is_shell(command: str, shells: Iterable[str]) -> bool:
    first = command.split(None, 1)[0] if command.strip() else ""
    return os.path.basename(first).lstrip("-") in set(shells)


def attribute_writes(deltas: Dict[int, int], table: Dict[int, Tuple[int, str]],
                     shells: Iterable[str]) -> Dict[int, Dict[str, Any]]:
    """Credit each process's written bytes to its nearest non-shell ancestor-or-self.

    Returns {credited_pid: {"bytes": total, "members": Counter(command -> bytes)}}.
    If every ancestor is a shell the topmost one is credited.
    """
    shells = tuple(shells)
    out: Dict[int, Dict[str, Any]] = {}
    for pid, d in deltas.items():
        if d <= 0:
            continue
        cur, seen, top = pid, set(), pid
        while cur in table and cur not in seen and cur > 1:
            seen.add(cur)
            top = cur
            if not is_shell(table[cur][1], shells):
                break
            cur = table[cur][0]
        credited = top
        e = out.setdefault(credited, {"bytes": 0, "members": collections.Counter()})
        e["bytes"] += d
        e["members"][table.get(pid, (0, "?"))[1][:110]] += d
    return out


def sample_writers(duration: float, every: float,
                   read_writes: Callable[[], Dict[int, int]] = None,
                   read_table: Callable[[], Dict[int, Tuple[int, str]]] = None,
                   sleep: Callable[[float], None] = time.sleep,
                   clock: Callable[[], float] = time.time) -> Tuple[Dict[int, int], Dict[int, Tuple[int, str]]]:
    """Per-pid bytes written during the window. Processes first seen after the
    window opens started inside it, so their baseline is 0 (counters start at 0)."""
    read_writes = read_writes or read_disk_writes
    read_table = read_table or read_process_table
    first: Dict[int, int] = {}
    last: Dict[int, int] = {}
    info: Dict[int, Tuple[int, str]] = {}
    t0 = clock()
    opening = True
    while True:
        info.update(read_table())
        for pid, v in read_writes().items():
            first.setdefault(pid, v if opening else 0)
            last[pid] = v
        opening = False
        if clock() - t0 >= duration:
            break
        sleep(every)
    return {p: last[p] - first.get(p, 0) for p in last}, info


def writers_report(duration: float, every: float, shells: Iterable[str], top: int) -> Dict[str, Any]:
    deltas, table = sample_writers(duration, every)
    attributed = attribute_writes(deltas, table, shells)
    rows = []
    for pid, e in sorted(attributed.items(), key=lambda kv: -kv[1]["bytes"])[:top]:
        rows.append({"pid": pid, "bytes": e["bytes"], "command": table.get(pid, (0, "?"))[1][:120],
                     "top_members": [{"command": c, "bytes": v} for c, v in e["members"].most_common(3)]})
    return {"duration_s": duration, "total_bytes": sum(max(0, d) for d in deltas.values()), "writers": rows}


def format_writers(rep: Dict[str, Any]) -> str:
    L = [f"{rep['duration_s']:.0f}s window: {rep['total_bytes'] / GIB:.2f} GiB written by processes seen in it"]
    for w in rep["writers"]:
        L.append(f"{w['bytes'] / 2**20:9.1f} MiB  pid {w['pid']}  {w['command']}")
        for m in w["top_members"]:
            L.append(f"             {m['bytes'] / 2**20:8.1f} MiB  {m['command']}")
    return "\n".join(L)


def cmd_writers(args) -> int:
    if not IS_DARWIN:
        print(f"writers: per-process disk writes {UNSUPPORTED}")
        return 0
    rep = writers_report(args.duration, args.sample_every, args.shell_names.split(","), args.top)
    print(json.dumps(rep) if args.json else format_writers(rep))
    return 0


# --------------------------------------------------------------------------
# trap
# --------------------------------------------------------------------------

class TrapState:
    """Fires on a fast drop within a window, or on free space below a floor.

    feed(t, free_bytes) returns a reason string or None. After a firing the
    window is cleared so one drop is reported once, and a floor breach is
    re-reported at most every ``cooldown`` seconds.
    """

    def __init__(self, drop_bytes: int, window: float, floor_bytes: int, cooldown: float = 60.0):
        self.drop_bytes = drop_bytes
        self.window = window
        self.floor_bytes = floor_bytes
        self.cooldown = cooldown
        self.samples: collections.deque = collections.deque()
        self.last_floor_fire = float("-inf")

    def feed(self, t: float, free: int) -> Optional[str]:
        self.samples.append((t, free))
        while self.samples and t - self.samples[0][0] > self.window:
            self.samples.popleft()
        peak = max(f for _, f in self.samples)
        dropped = peak - free
        if self.drop_bytes > 0 and dropped >= self.drop_bytes:
            self.samples.clear()
            self.samples.append((t, free))
            return f"drop {dropped / GIB:.2f} GiB within {self.window:.0f}s (free {free / GIB:.2f} GiB)"
        if self.floor_bytes > 0 and free < self.floor_bytes and t - self.last_floor_fire >= self.cooldown:
            self.last_floor_fire = t
            return f"free {free / GIB:.2f} GiB below floor {self.floor_bytes / GIB:.2f} GiB"
        return None


def free_bytes(path: str) -> int:
    vs = os.statvfs(path)
    return vs.f_bavail * vs.f_frsize


def parse_etime(s: str) -> Optional[int]:
    """ps etime ([[dd-]hh:]mm:ss) -> seconds."""
    try:
        days = 0
        if "-" in s:
            d, s = s.split("-", 1)
            days = int(d)
        parts = [int(x) for x in s.split(":")]
        while len(parts) < 3:
            parts.insert(0, 0)
        return days * 86400 + parts[0] * 3600 + parts[1] * 60 + parts[2]
    except ValueError:
        return None


def recent_processes(max_age: int = 120, ps_output: Optional[str] = None) -> List[str]:
    if ps_output is None:
        ps_output = subprocess.run(["ps", "-axo", "pid,ppid,etime,command"], capture_output=True, text=True).stdout
    me = str(os.getpid())
    out = []
    for line in ps_output.splitlines()[1:]:
        p = line.split(None, 3)
        if len(p) < 4 or p[0] == me:
            continue
        age = parse_etime(p[2])
        cmd = redact_command(p[3])
        if age is None or age > max_age or cmd.startswith("sleep ") or "goalflight_disk_forensics" in cmd:
            continue
        out.append(f"{p[0]:>7} {p[1]:>7} {p[2]:>9} {cmd[:200]}")
    return out


def find_recent_large(roots: List[str], recent_min: float, min_bytes: int, limit: int = 20,
                      now: Optional[float] = None) -> List[Tuple[int, str]]:
    """Regular files >= min_bytes with mtime in the last recent_min minutes, under explicit roots only."""
    now = time.time() if now is None else now
    cut = now - recent_min * 60
    hits: List[Tuple[int, str]] = []
    for root in roots:
        try:
            dev = os.lstat(root).st_dev
        except OSError:
            continue
        for w, ds, fs in os.walk(root, followlinks=False):
            ds[:] = [d for d in ds if not os.path.islink(os.path.join(w, d))
                     and _same_dev(os.path.join(w, d), dev)]
            for f in fs:
                q = os.path.join(w, f)
                try:
                    st = os.lstat(q)
                except OSError:
                    continue
                if os.path.islink(q) or st.st_size < min_bytes or st.st_mtime < cut:
                    continue
                hits.append((st.st_size, q))
    hits.sort(reverse=True)
    return hits[:limit]


def _same_dev(path: str, dev: int) -> bool:
    try:
        return os.lstat(path).st_dev == dev
    except OSError:
        return False


def build_snapshot_text(reason: str, prev_free: int, cur_free: int, args, roots: List[str]) -> str:
    L = [f"reason: {reason}",
         f"free {prev_free / 2**20:.0f} MiB -> {cur_free / 2**20:.0f} MiB",
         "", "-- processes started in the last 2 min:"]
    L += recent_processes(120)[:30] or ["(none)"]
    L += ["", f"-- top writers ({args.writer_window:.0f} s):"]
    if IS_DARWIN:
        L.append(format_writers(writers_report(args.writer_window, 1.0, DEFAULT_SHELLS.split(","), 10)))
    else:
        L.append(f"per-process disk writes {UNSUPPORTED}")
    L += ["", f"-- files >= {args.min_size_mb} MB, {STALE_LABEL} (last {args.recent_min:g} min):"]
    if roots:
        hits = find_recent_large(roots, args.recent_min, args.min_size_mb * 2 ** 20)
        L += [f"{sz} {p}" for sz, p in hits] or ["(none)"]
    else:
        L.append("(no --root given; skipped)")
    return "\n".join(L) + "\n"


def run_trap(args, roots: List[str],
             free_fn: Callable[[], int] = None,
             clock: Callable[[], float] = time.time,
             sleep: Callable[[float], None] = time.sleep,
             snapshot_fn: Callable[..., str] = None) -> List[str]:
    """Loop until interrupted or --max-events. Returns the snapshot files written."""
    free_fn = free_fn or (lambda: free_bytes(args.path))
    snapshot_fn = snapshot_fn or build_snapshot_text
    os.makedirs(args.out_dir, mode=0o700, exist_ok=True)
    state = TrapState(int(args.drop_gib * GIB), args.window, int(args.floor_gib * GIB))
    written: List[str] = []
    prev = free_fn()
    state.feed(clock(), prev)
    try:
        while args.max_events <= 0 or len(written) < args.max_events:
            sleep(args.interval)
            cur = free_fn()
            reason = state.feed(clock(), cur)
            if reason:
                stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime(clock()))
                fn = os.path.join(args.out_dir, f"trap-{stamp}-{len(written)}.txt")
                text = snapshot_fn(reason, prev, cur, args, roots)
                with os.fdopen(os.open(fn, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
                    f.write(text)
                written.append(fn)
                line = {"event": reason, "snapshot": fn}
                print(json.dumps(line) if args.json else f"TRAP {reason} [{fn}]", flush=True)
            prev = cur
    except KeyboardInterrupt:
        pass
    return written


def cmd_trap(args) -> int:
    roots = [check_scan_root(r, args.allow_broad_root) for r in args.root]
    run_trap(args, roots)
    return 0


# --------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Read-only disk-burn forensics: growth, writers, trap.")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("growth", help="clone-aware growth between two passes",
                       description="Two passes over explicit roots. Memory grows with file count: one entry per "
                                   "file path is kept for the whole walk, so scan bounded roots.")
    g.add_argument("--root", action="append", required=True, help="directory to scan (repeatable)")
    g.add_argument("--interval", type=float, default=60.0, help="seconds between pass starts (default 60)")
    g.add_argument("--depth", type=int, default=2, help="path components below the root that name a group (default 2)")
    g.add_argument("--top", type=int, default=12)
    g.add_argument("--allow-broad-root", action="store_true", help="allow a shared parent as --root")
    g.add_argument("--json", action="store_true")
    g.set_defaults(fn=cmd_growth)

    w = sub.add_parser("writers", help="top writing processes over a window")
    w.add_argument("--duration", type=float, default=30.0, help="window seconds (default 30)")
    w.add_argument("--sample-every", type=float, default=2.0)
    w.add_argument("--top", type=int, default=8)
    w.add_argument("--shell-names", default=DEFAULT_SHELLS, help="comma list of commands treated as shells/wrappers")
    w.add_argument("--json", action="store_true")
    w.set_defaults(fn=cmd_writers)

    t = sub.add_parser("trap", help="snapshot evidence when free space drops fast or runs low")
    t.add_argument("--out-dir", required=True, help="directory for snapshot files (created)")
    t.add_argument("--path", default="/", help="filesystem whose free space is watched (statvfs only; default /)")
    t.add_argument("--root", action="append", default=[], help="explicit directory to search for large recent files (repeatable; none = skip)")
    t.add_argument("--drop-gib", type=float, default=1.5, help="fire when free fell this much within --window (default 1.5)")
    t.add_argument("--window", type=float, default=60.0, help="seconds for the drop window (default 60)")
    t.add_argument("--floor-gib", type=float, default=5.0, help="fire when free is below this (default 5; 0 disables)")
    t.add_argument("--interval", type=float, default=15.0, help="sample period seconds (default 15)")
    t.add_argument("--max-events", type=int, default=0, help="stop after N snapshots (default: run until interrupted)")
    t.add_argument("--writer-window", type=float, default=5.0)
    t.add_argument("--min-size-mb", type=int, default=200)
    t.add_argument("--recent-min", type=float, default=3.0, help="minutes back for the large-file search (default 3)")
    t.add_argument("--allow-broad-root", action="store_true")
    t.add_argument("--json", action="store_true")
    t.set_defaults(fn=cmd_trap)
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.fn(args)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
