#!/usr/bin/env python3
"""Whole-volume disk manifest: every allocated APFS block counted exactly once.

Read-only with respect to the scanned roots: nothing is written under them. The
one write is a single temporary probe file (deleted at once) in ``--tmp-dir``
(default: the system temp dir), used to test clone accounting. Standard library
only.

    # walk the roots -> JSON, then render the JSON -> Markdown
    python3 scripts/goalflight_disk_manifest.py measure --root /data --root /home/me --out manifest.json
    python3 scripts/goalflight_disk_manifest.py render manifest.json --out MANIFEST.md
    # or both in one go (JSON is kept next to the Markdown unless --json-out is given)
    python3 scripts/goalflight_disk_manifest.py run --root /data --out MANIFEST.md --jobs 4

Why ``du`` never adds up on APFS
--------------------------------

``du`` and Finder sum ``st_blocks`` per file. Copy-on-write clones (``cp -c``,
CoW checkouts) share physical blocks, so ``du`` counts a shared block once per
clone: the sum is far MORE than the disk holds. APFS "private size"
(``ATTR_CMNEXT_PRIVATESIZE``) counts only blocks no other file shares, so the
sum of private sizes is far LESS than the disk holds: a block shared by five
clones is in nobody's private size. This tool attributes every block to
exactly one place by splitting each clone group's shared blocks fairly.

Clone-share derivation
----------------------

Premise. For a file f let ``alloc(f)`` be st_blocks*512 and ``priv(f)`` its
private bytes, so ``shared(f) = alloc(f) - priv(f)`` are the bytes f shares
with at least one other file. Files with clone refcount >= 2 that carry the
same clone id are clones of one data stream, so their shared parts are ONE
physical set of blocks, size ``S_g`` (the same for every member; ``max`` is
used so a rounding difference cannot undercount). A group has ``n`` members
found by this walk.

Algebra. Unique bytes on disk attributable to the walk::

    unique = sum_f priv(f) + sum_g S_g

and to attribute per path, give each member an equal share of the group::

    share(f in g) = S_g / n_g          sum_{f in g} share(f) = n_g * S_g/n_g = S_g

so ``unique(path) = sum_{f in path} priv(f) + sum_g S_g * m_g(path) / n_g``,
where ``m_g(path)`` is how many members of g live under that path. Summed over
all paths the shares add back to ``sum_g S_g``, so per-path figures add up to
the whole.

Dimensions. priv, S_g, alloc are bytes; ``m_g/n_g`` is a pure ratio, so every
term is bytes.

Sanity. Two clones a, b of one S-byte file sharing every block: priv = 0,
shared = S, n = 2, so each gets S/2 and the pair totals S (du says 2S, private
sum says 0; S is the truth). Limits: priv = alloc (nothing shared, e.g. a plain
file) means S_g = 0 and the file contributes exactly its alloc; priv = 0 for a
single-member group would mean the file shares with a clone outside the walk:
the share is then attributed wholly to the found member (an upper bound for
this walk; the other party's walk gets the same S_g, so a wider walk fixes it).
A file cloned and then partly rewritten has refcnt 1 and priv < alloc: its
still-shared part is counted through the origin's group when the origin exists;
otherwise it is reported as ``partial_shared`` (an upper bound on the error).
Hard links are counted once per inode within one walker.

Safety. Never follows symlinks, never crosses a filesystem boundary unless
``--cross-volumes``, never reads file data, and asks the OS not to materialise
cloud placeholder files. On non-macOS platforms the clone-aware fields are
reported as "unsupported on this platform" and unique falls back to st_blocks.

Categories. ``--categories rules.json`` holds first-match-wins rules::

    {"default": "other",
     "categories": [
       {"name": "Repos",  "prefix": "~/Repos"},
       {"name": "Caches", "regex": "/(\\\\.cache|node_modules)(/|$)"}
     ]}

``prefix`` matches the path or anything under it (``~`` is expanded); ``regex``
is searched in the absolute path. Without a file, each path is categorised by
the ``--root`` it was found under.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import pickle
import re
import stat as _stat
import struct
import subprocess
import sys
import tempfile
import time
from multiprocessing import Pool
from typing import Any, Dict, List, Optional, Tuple

UNSUPPORTED = "unsupported on this platform"
UNKNOWN = "unknown (probe directory is on a different filesystem than a measured root)"
IS_DARWIN = sys.platform == "darwin"
MASK = (1 << 24) - 1  # clone groups pack (shared_bytes << 24) | member_count

_libc = None


def _libc_handle():
    global _libc
    if _libc is None:
        _libc = ctypes.CDLL(None, use_errno=True)
    return _libc


class _AttrList(ctypes.Structure):
    _fields_ = [("n", ctypes.c_ushort), ("r", ctypes.c_ushort)] + [
        (x, ctypes.c_uint32) for x in ("com", "vol", "dir", "fil", "fork")
    ]


def attrs(path: str) -> Optional[Tuple[int, int, int]]:
    """(private_bytes, clone_id, clone_refcount) via getattrlist, or None.

    forkattr = ATTR_CMNEXT_PRIVATESIZE | CLONEID | CLONE_REFCNT, options =
    FSOPT_NOFOLLOW | FSOPT_ATTR_CMN_EXTENDED. None on non-macOS, on a
    filesystem that does not answer, or on any error.
    """
    if not IS_DARWIN:
        return None
    a = _AttrList(5, 0, 0, 0, 0, 0, 0x8 | 0x100 | 0x1000)
    b = ctypes.create_string_buffer(64)
    if _libc_handle().getattrlist(os.fsencode(path), ctypes.byref(a), b, 64, 0x21) != 0:
        return None
    priv, cid = struct.unpack_from("<qQ", b.raw, 4)
    ref = struct.unpack_from("<I", b.raw, 20)[0]
    return priv, cid, ref


def clone_accounting_available(probe_dir: str) -> bool:
    """True when getattrlist answers for a file in probe_dir (APFS on macOS)."""
    if not IS_DARWIN:
        return False
    fd, p = tempfile.mkstemp(dir=probe_dir, prefix=".gf-probe-")
    try:
        os.write(fd, b"x")
        os.close(fd)
        return attrs(p) is not None
    except OSError:
        return False
    finally:
        try:
            os.unlink(p)
        except OSError:
            pass


def _dev(path: str) -> int:
    return os.stat(path).st_dev


def clone_accounting_state(probe_dir: str, roots: List[str]) -> str:
    """"apfs", UNSUPPORTED, or UNKNOWN. The probe file lives in probe_dir, never in a root; when probe_dir is
    on another filesystem than some root, the probe says nothing about that root, so the answer is UNKNOWN."""
    ok = clone_accounting_available(probe_dir)
    try:
        pd = _dev(probe_dir)
        if any(_dev(r) != pd for r in roots):
            return UNKNOWN if IS_DARWIN else UNSUPPORTED
    except OSError:
        return UNKNOWN if IS_DARWIN else UNSUPPORTED
    return "apfs" if ok else UNSUPPORTED


# --------------------------------------------------------------------------
# shared-parent guard (used by the manifest and by disk_forensics)
# --------------------------------------------------------------------------

_SHARED_TEMP = ("/tmp", "/private/tmp", "/private/var/folders", "/var/folders")


def _user_temp_dirs() -> List[str]:
    """Resolved per-user temp dirs: the platform temp dir and, on macOS, DARWIN_USER_TEMP_DIR."""
    out = [os.path.realpath(tempfile.gettempdir())]
    try:
        r = subprocess.run(["getconf", "DARWIN_USER_TEMP_DIR"], capture_output=True, text=True, timeout=5)
        if r.returncode == 0 and r.stdout.strip():
            out.append(os.path.realpath(r.stdout.strip()))
    except (OSError, subprocess.SubprocessError):
        pass
    return out


def _id(path: str) -> Tuple[int, int]:
    st = os.stat(path)
    return (st.st_dev, st.st_ino)


def _chain(path: str) -> List[Tuple[int, int]]:
    """File identities (st_dev, st_ino) of the nearest existing path at-or-above path and of every ancestor to /.

    Identity, not text: APFS is case-insensitive and realpath does not fold case, so two spellings of one
    directory only compare equal by inode. Symlinks are resolved first so dirname() is the physical parent.
    """
    cur = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
    while not os.path.lexists(cur):
        cur = os.path.dirname(cur)
    out = [_id(cur)]
    while cur != os.path.sep:
        cur = os.path.dirname(cur)
        out.append(_id(cur))
    return out


def _inside(child: str, parent: str) -> bool:
    """True when parent exists and is child itself or one of its ancestors (by identity)."""
    return os.path.exists(parent) and _id(parent) in _chain(child)


def _is_mount(path: str) -> bool:
    return os.path.ismount(path) or (path != os.path.sep and _dev(path) != _dev(os.path.dirname(path)))


def check_shared_parent(path: str, allow_broad: bool = False) -> str:
    """Return realpath(path), or raise ValueError when it is a "shared parent" that a walk must not start at.

    Shared parents, matched by file identity so a case-variant spelling cannot slip past on APFS: ``/``,
    the home directory and every ancestor of it, ``/tmp``, ``/private/tmp``, ``/private/var/folders``,
    ``/var/folders``, the user's temp dir and every ancestor of it, ``/private``, ``/private/var``,
    ``/Volumes``, ``/System/Volumes/Data``, and any mount point (own device differs from the parent's, or
    ``ismount``). Children of these (``~/Repos``, ``/private/tmp/somejob``) are allowed.
    ``allow_broad`` skips the check.
    """
    ap = os.path.abspath(os.path.expanduser(path))
    real = os.path.realpath(ap)
    if allow_broad:
        return real
    home = os.path.realpath(os.path.expanduser("~"))
    named: List[Tuple[str, str]] = [(os.path.sep, "filesystem root"), (home, "the home directory itself")]
    named += [(a, "an ancestor of the home directory") for a in _ancestors(home)]
    named += [(t, "a shared temp directory") for t in _SHARED_TEMP]
    for t in _user_temp_dirs():
        named += [(t, "a shared temp directory")] + [(a, "an ancestor of the user temp directory") for a in _ancestors(t)]
    named += [(t, "a shared system directory") for t in ("/private", "/private/var", "/Volumes", "/System/Volumes/Data")]
    why = None
    if os.path.exists(real):
        me = _id(real)
        for cand, reason in named:
            if os.path.exists(cand) and _id(cand) == me:
                why = reason
                break
        if why is None and _is_mount(real):
            why = "a mount point"
    if why:
        raise ValueError(f"refusing root {path!r}: {why} (use --allow-broad-root)")
    return real


def _ancestors(p: str) -> List[str]:
    out = []
    while p != os.path.sep:
        p = os.path.dirname(p)
        out.append(p)
    return out


# --------------------------------------------------------------------------
# measure
# --------------------------------------------------------------------------

def _lower_priority() -> None:
    """Yield CPU and disk to real work. Best effort, macOS/Unix only."""
    try:
        os.setpriority(os.PRIO_PROCESS, 0, 10)
    except (AttributeError, OSError):
        pass
    if IS_DARWIN:
        try:
            c = _libc_handle()
            c.setiopolicy_np(0, 0, 4)  # IOPOL_TYPE_DISK, process scope, UTILITY
            c.setiopolicy_np(3, 0, 1)  # do not materialise dataless (cloud) files
        except (AttributeError, OSError):
            pass


def measure_task(task: Tuple[str, bool, bool]):
    """Walk one root. Returns (record, groups) where groups maps clone id -> [shared, members]."""
    path, top_only, cross_volumes = task
    _lower_priority()
    t0 = time.time()
    r: Dict[str, Any] = {
        "path": path, "top_only": top_only, "alloc": 0, "priv": 0, "files": 0,
        "errors": 0, "partial_shared": 0, "dev": None,
    }
    groups: Dict[int, List[int]] = {}
    seen = set()
    try:
        dev = os.lstat(path).st_dev
    except OSError as e:
        r["errors"] += 1
        r["error"] = str(e)
        return r, groups
    r["dev"] = dev

    def one(q: str) -> None:
        try:
            st = os.lstat(q)
        except OSError:
            r["errors"] += 1
            return
        if st.st_dev != dev and not cross_volumes:
            return
        is_dir = _stat.S_ISDIR(st.st_mode)
        if st.st_nlink > 1 and not is_dir:
            k = (st.st_dev, st.st_ino)
            if k in seen:
                return
            seen.add(k)
        al = st.st_blocks * 512
        r["alloc"] += al
        r["files"] += 1
        if _stat.S_ISLNK(st.st_mode):
            r["priv"] += al
            return
        a = attrs(q)
        if a is None:
            r["priv"] += al
            return
        priv, cid, ref = a
        priv = max(0, min(priv, al))
        r["priv"] += priv
        sh = al - priv
        if sh <= 0:
            return
        if ref >= 2:
            g = groups.get(cid)
            groups[cid] = [max(g[0], sh), g[1] + 1] if g else [sh, 1]
        else:
            r["partial_shared"] += sh

    def on_err(_e: OSError) -> None:
        r["errors"] += 1

    if top_only:
        try:
            for n in os.listdir(path):
                q = os.path.join(path, n)
                if os.path.islink(q) or not os.path.isdir(q):
                    one(q)
        except OSError:
            r["errors"] += 1
    else:
        for w, ds, fs in os.walk(path, onerror=on_err, followlinks=False):
            keep = []
            for d in ds:
                q = os.path.join(w, d)
                if os.path.islink(q):
                    one(q)  # the link itself is a file; never descend
                    continue
                try:
                    dst = os.lstat(q)
                except OSError:
                    r["errors"] += 1
                    continue
                if dst.st_dev != dev and not cross_volumes:
                    continue  # another filesystem: do not enter
                r["alloc"] += dst.st_blocks * 512  # directory entries take blocks too
                keep.append(d)
            ds[:] = keep
            for f in fs:
                one(os.path.join(w, f))
    r["secs"] = round(time.time() - t0, 1)
    r["at"] = int(time.time())
    return r, groups


def build_tasks(roots: List[str], split: bool, cross_volumes: bool) -> Tuple[List[Tuple[str, bool, bool]], List[str]]:
    """One task per root, or (with split) one per child directory plus the root's loose files."""
    tasks: List[Tuple[str, bool, bool]] = []
    bad: List[str] = []
    for root in roots:
        if os.path.islink(root) or not os.path.isdir(root):
            bad.append(root)  # never follow a symlinked root; nothing to walk if not a dir
            continue
        if not split:
            tasks.append((root, False, cross_volumes))
            continue
        try:
            names = sorted(os.listdir(root))
        except OSError:
            bad.append(root)
            continue
        tasks.append((root, True, cross_volumes))
        for n in names:
            q = os.path.join(root, n)
            if os.path.isdir(q) and not os.path.islink(q):
                tasks.append((q, False, cross_volumes))
    return tasks, bad


def merge_results(results: List[Tuple[Dict[str, Any], Dict[int, List[int]]]], spill_dir: str) -> Tuple[List[Dict[str, Any]], int, int]:
    """Fold per-task clone groups into fair shares. Returns (records, groups, clone_shared_unique).

    Per-task member maps are spilled to ``spill_dir`` so memory holds one int
    per clone group (shared << 24 | members) rather than every member list.
    """
    allg: Dict[int, int] = {}
    files = []
    for i, (r, groups) in enumerate(results):
        r["shared_fair"] = 0.0
        for cid, (sh, n) in groups.items():
            g = allg.get(cid)
            allg[cid] = (sh << 24) | n if g is None else (max(g >> 24, sh) << 24) | ((g & MASK) + n)
        if groups:
            fn = os.path.join(spill_dir, f"{i}.pkl")
            with open(fn, "wb") as f:
                pickle.dump((i, {k: v[1] for k, v in groups.items()}), f)
            files.append(fn)
    recs = [r for r, _ in results]
    for fn in files:
        with open(fn, "rb") as f:
            i, mem = pickle.load(f)
        s = 0.0
        for cid, m in mem.items():
            g = allg[cid]
            s += (g >> 24) * m / (g & MASK)  # S_g * m_g(path) / n_g
        recs[i]["shared_fair"] = s
        os.unlink(fn)
    for r in recs:
        r["unique"] = r["priv"] + r["shared_fair"]
    return recs, len(allg), sum(g >> 24 for g in allg.values())


def filesystem_summary(recs: List[Dict[str, Any]], roots: List[str]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for root in roots:
        try:
            st = os.lstat(root)
            vs = os.statvfs(root)
        except OSError:
            continue
        key = str(st.st_dev)
        total = vs.f_blocks * vs.f_frsize
        free = vs.f_bavail * vs.f_frsize
        e = out.setdefault(key, {"roots": [], "total": total, "free": free,
                                 "used": (vs.f_blocks - vs.f_bfree) * vs.f_frsize})
        e["roots"].append(root)
    for r in recs:
        if r.get("dev") is None:
            continue
        e = out.get(str(r["dev"]))
        if e is not None:
            e["measured"] = e.get("measured", 0) + r["unique"]
    return out


def cmd_measure(args) -> int:
    for p in args.root:  # before any walk or probe: a shared parent would take hours and hammer the disk
        check_shared_parent(p, args.allow_broad_root)
    roots = [os.path.abspath(os.path.expanduser(p)) for p in args.root]
    tmp_eff = args.tmp_dir or tempfile.gettempdir()  # the EFFECTIVE temp dir, whatever its source (TMPDIR too)
    for p in args.root:  # spill files and the probe must never be written into the tree being measured
        if _inside(tmp_eff, p):
            raise ValueError(f"temp dir {tmp_eff!r} (--tmp-dir or TMPDIR) is inside scanned root {p!r}")
    tasks, bad = build_tasks(roots, args.split, args.cross_volumes)
    clone = clone_accounting_state(tmp_eff, roots)
    t0 = time.time()
    results = []
    order = sorted(tasks, key=lambda t: (t[0], not t[1]))
    if args.jobs > 1 and len(order) > 1:
        with Pool(args.jobs) as pool:
            for r, g in pool.imap_unordered(measure_task, order):
                results.append((r, g))
                _progress(r)
    else:
        for t in order:
            r, g = measure_task(t)
            results.append((r, g))
            _progress(r)
    results.sort(key=lambda x: (x[0]["path"], not x[0]["top_only"]))
    spill = tempfile.mkdtemp(prefix="gf-manifest-", dir=args.tmp_dir or None)
    try:
        recs, ngroups, shared_unique = merge_results(results, spill)
    finally:
        try:
            os.rmdir(spill)
        except OSError:
            pass
    doc = {
        "version": 1, "started": int(t0), "finished": int(time.time()), "roots": roots,
        "unreadable_roots": bad, "cross_volumes": bool(args.cross_volumes),
        "clone_accounting": clone,
        "clone_groups": ngroups, "clone_shared_unique": shared_unique,
        "filesystems": filesystem_summary(recs, roots), "paths": recs,
    }
    text = json.dumps(doc)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text)
    else:
        print(text)
    if clone != "apfs":
        print(f"clone-aware accounting: {clone}; unique falls back to allocated bytes where unsupported", file=sys.stderr)
    return 0


def _progress(r: Dict[str, Any]) -> None:
    print(f'{time.strftime("%H:%M:%S")} {r.get("secs", 0):8.1f}s {r["files"]:9d} {r["path"]}', file=sys.stderr, flush=True)


# --------------------------------------------------------------------------
# render
# --------------------------------------------------------------------------

def load_rules(path: Optional[str]) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    if not path:
        return [], None
    with open(path) as f:
        data = json.load(f)
    default = None
    if isinstance(data, dict):
        default = data.get("default")
        data = data.get("categories", [])
    rules = []
    for i, item in enumerate(data):
        if not isinstance(item, dict) or "name" not in item or not (("prefix" in item) ^ ("regex" in item)):
            raise ValueError(f"category rule {i}: need a name and exactly one of prefix/regex")
        rule = {"name": str(item["name"])}
        if "prefix" in item:
            rule["prefix"] = os.path.abspath(os.path.expanduser(str(item["prefix"])))
        else:
            try:
                rule["regex"] = re.compile(str(item["regex"]))
            except re.error as e:
                raise ValueError(f"category rule {i} ({rule['name']!r}): invalid regex {item['regex']!r}: {e}")
        rules.append(rule)
    return rules, default


def categorize(rec: Dict[str, Any], roots: List[str], rules: List[Dict[str, Any]], default: Optional[str]) -> str:
    p = rec["path"]
    for rule in rules:
        if "prefix" in rule:
            pre = rule["prefix"]
            if p == pre or p.startswith(pre.rstrip("/") + "/"):
                return rule["name"]
        elif rule["regex"].search(p):
            return rule["name"]
    if rules or default:
        return default or "other"
    for root in sorted(roots, key=len, reverse=True):
        if p == root:
            return f"files directly in {root}" if rec.get("top_only") else f"under {root}"
        if p.startswith(root.rstrip("/") + "/"):
            return f"under {root}"
    return "other"


def gib(b: float) -> float:
    return b / 2 ** 30


def render_markdown(doc: Dict[str, Any], rules, default, top: int) -> str:
    recs = [r for r in doc["paths"] if "unique" in r]
    cats: Dict[str, Dict[str, float]] = {}
    for r in recs:
        c = categorize(r, doc["roots"], rules, default)
        k = cats.setdefault(c, {"u": 0, "a": 0, "p": 0, "n": 0, "e": 0})
        k["u"] += r["unique"]; k["a"] += r["alloc"]; k["p"] += r["priv"]; k["n"] += r["files"]; k["e"] += r["errors"]
    tu = sum(k["u"] for k in cats.values())
    ta = sum(k["a"] for k in cats.values())
    tp = sum(k["p"] for k in cats.values())
    partial = sum(r.get("partial_shared", 0) for r in recs)
    when = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(doc["finished"]))
    mins = (doc["finished"] - doc["started"]) / 60
    clone = doc.get("clone_accounting", UNSUPPORTED)
    L = ["# Disk manifest: where the space went", "",
         f"Measured {when} (walk took {mins:.1f} min). Roots: " + ", ".join(f"`{r}`" for r in doc["roots"]) + ".", ""]
    if clone != "apfs":
        L += [f"Clone-aware accounting: {clone}. Where it is not supported, figures below fall back to allocated "
              "bytes (st_blocks), so copy-on-write sharing is not deduplicated.", ""]
    L += ["## 1. Filesystems", "", "| roots | used GiB | measured (counted once) GiB | not attributed GiB | free GiB |", "|---|---:|---:|---:|---:|"]
    for fs in doc.get("filesystems", {}).values():
        used = fs.get("used", 0)
        meas = fs.get("measured", 0)
        L.append(f"| {', '.join(fs['roots'])} | {gib(used):,.1f} | {gib(meas):,.1f} | {gib(max(0, used - meas)):,.1f} | {gib(fs['free']):,.1f} |")
    L += ["", "Not attributed = used minus measured: unreadable folders, filesystem metadata, "
          "other volumes sharing the same container, and anything outside the roots.", "",
          "## 2. By category", "",
          "\"Counted once\" is the real space a category takes: blocks shared between copy-on-write clones are "
          "split evenly between the clones sharing them, so the column adds up. \"du says\" counts a shared block "
          "once per clone and overstates clone-heavy trees.", "",
          "| category | counted once, GiB | du says, GiB | files |", "|---|---:|---:|---:|"]
    for c, k in sorted(cats.items(), key=lambda x: -x[1]["u"]):
        L.append(f"| {c} | {gib(k['u']):,.1f} | {gib(k['a']):,.1f} | {int(k['n']):,} |")
    L += [f"| **measured total** | **{gib(tu):,.1f}** | **{gib(ta):,.1f}** | |", "",
          "## 3. Why du, private size and reality disagree", "",
          f"- du-style sum: {gib(ta):,.1f} GiB, which is {gib(ta - tu):,.1f} GiB more than is stored (clones counted per copy).",
          f"- Private-size sum: {gib(tp):,.1f} GiB; the {gib(tu - tp):,.1f} GiB gap is blocks shared between clones, counted once in section 2.",
          f"- Accuracy bound: up to {gib(partial):,.1f} GiB belongs to files cloned then partly rewritten whose origin "
          "is outside the walk; it cannot be attributed here.", ""]
    bad = [r for r in recs if r["errors"]]
    if bad or doc.get("unreadable_roots"):
        L += ["- Paths with read errors (permission or races): " + ", ".join(f"`{r['path']}` ({r['errors']})" for r in bad[:20])
              + ("; unreadable roots: " + ", ".join(f"`{p}`" for p in doc["unreadable_roots"]) if doc.get("unreadable_roots") else ""), ""]
    L += [f"## 4. Largest paths (top {top})", "", "| counted once, GiB | du says, GiB | path |", "|---:|---:|---|"]
    for r in sorted(recs, key=lambda r: -r["unique"])[:top]:
        label = r["path"] + (" (files directly in it)" if r.get("top_only") else "")
        L.append(f"| {gib(r['unique']):,.1f} | {gib(r['alloc']):,.1f} | `{label}` |")
    return "\n".join(L) + "\n"


def cmd_render(args) -> int:
    with open(args.manifest) as f:
        doc = json.load(f)
    rules, default = load_rules(args.categories)
    text = render_markdown(doc, rules, default, args.top)
    with open(args.out, "w") as f:
        f.write(text)
    return 0


def cmd_run(args) -> int:
    json_out = args.json_out or (os.path.splitext(args.out)[0] + ".json")
    load_rules(args.categories)  # fail on a bad rules file before the long walk
    m = argparse.Namespace(root=args.root, split=args.split, cross_volumes=args.cross_volumes,
                           jobs=args.jobs, tmp_dir=args.tmp_dir, out=json_out,
                           allow_broad_root=args.allow_broad_root)
    rc = cmd_measure(m)
    if rc:
        return rc
    return cmd_render(argparse.Namespace(manifest=json_out, out=args.out, categories=args.categories, top=args.top))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Whole-volume disk manifest counting every APFS block once (read-only).")
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(s):
        s.add_argument("--root", action="append", required=True, help="directory to walk (repeatable)")
        s.add_argument("--split", action="store_true", help="walk each child of every root as a separate task (parallelism, per-child rows)")
        s.add_argument("--cross-volumes", action="store_true", help="descend into other filesystems (default: stay on each root's)")
        s.add_argument("--allow-broad-root", action="store_true",
                       help="allow a shared parent as --root: /, a mount point, $HOME or an ancestor, /tmp, the user temp dir")
        s.add_argument("--jobs", type=int, default=4, help="worker processes (default 4)")
        s.add_argument("--tmp-dir", help="where clone-group spill files and the one temporary clone-accounting probe file go; never under a scanned root (default: system temp)")

    m = sub.add_parser("measure", help="walk roots and emit JSON")
    common(m)
    m.add_argument("--out", help="write JSON here (default: stdout)")
    m.set_defaults(fn=cmd_measure)
    r = sub.add_parser("render", help="render measure JSON as Markdown")
    r.add_argument("manifest", help="JSON from `measure`")
    r.add_argument("--out", required=True, help="Markdown output path")
    r.add_argument("--categories", help="JSON category rules file")
    r.add_argument("--top", type=int, default=40, help="rows in the largest-paths table")
    r.set_defaults(fn=cmd_render)
    b = sub.add_parser("run", help="measure then render")
    common(b)
    b.add_argument("--out", required=True, help="Markdown output path")
    b.add_argument("--json-out", help="where to keep the measurement JSON (default: next to --out)")
    b.add_argument("--categories", help="JSON category rules file")
    b.add_argument("--top", type=int, default=40)
    b.set_defaults(fn=cmd_run)
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.fn(args)
    except (OSError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
