#!/usr/bin/env python3
"""Move stale entries to an archive destination, verified by sha256 on both sides.

Dry-run by default: nothing is copied and nothing is removed. ``--apply`` is
required to copy and remove. Single job from flags, several jobs from a JSON
config::

    goalflight_archive_move.py --src-root /data/runs --glob '/data/runs/*' \\
        --min-age-hours 24 --dest archive-host:/archive/runs
    goalflight_archive_move.py --src-root /data/runs --list stale.txt \\
        --dest /mnt/archive/runs --apply

Entries come from ``--glob`` (repeatable) or ``--list`` (a file of absolute
paths, files or directories). An entry is stale when its NEWEST file or
directory is older than ``--min-age-hours`` (``--files-age`` ignores directory
mtimes: a directory's mtime moves when something is removed from it, which is
not a change to the work). Each stale entry is copied with rsync to
``<dest>/<path relative to --src-root>``, then every regular file is sha256
hashed on BOTH sides (symlinks compare by link text, directories by presence).
The source entry is removed only when every item matches AND a fresh snapshot
(hash, size, mtime) taken right before removal equals the first listing.

Destination: a local path, or ``host:path`` reached over ssh (``--ssh``,
default ``ssh -o BatchMode=yes``). A destination is read as ``host:path`` only
when the text before the first ``:`` has no ``/`` and the value does not start
with ``.``, ``/`` or ``~``; a local directory whose name contains a colon is
therefore ambiguous, and ``--dest-local`` forces the local reading. If the
destination entry already exists, the copy goes to a fresh ``<name>.1``,
``.2`` ... sibling instead of merging, unless ``--superset-ok``: then the copy
merges into the existing entry and a match requires every SOURCE item to be
present and identical there (the archive may hold extra files, e.g. ones an
earlier job moved into the same directory). Under ``--superset-ok`` an existing
destination file that DIFFERS from its source twin is never overwritten: it is
hashed before the copy, any difference is MISMATCH (source kept, nothing
copied), and rsync runs with ``--ignore-existing``.

What is preserved: file content (sha256) and symlink targets are verified.
Extended attributes, ACLs, hardlinks and modes are NOT verified, and the default
rsync does not carry xattrs/ACLs/hardlinks. An entry containing any file with
extended attributes is therefore skipped (SKIP_XATTRS) unless
``--allow-xattr-loss`` accepts losing them. System-added provenance,
quarantine and last-used-date attributes (``HARMLESS_XATTRS``) are ignored.

Safety: a host:path destination must be an absolute path (exit 2). A destination equal to, inside, or containing the source root is refused (exit 2 for a local
destination; for host:path on this same machine, judged by comparing ``hostname``, each entry is ERROR_DEST),
as is any entry whose target resolves into the entry itself. An entry containing a socket, fifo or device
node is SKIP_SPECIAL (nothing copied). An age check that hits any stat or listing error counts the entry as
too new (SKIP_FRESH). The source root must be strictly above its entries and is refused when
any "shared parent" (``/``, the home directory or an ANCESTOR such as ``/Users``,
the shared temp roots, a mount point, ...; see ``goalflight_disk_manifest.check_shared_parent``), matched
by file identity so case-variant spellings are caught. Symlinks are never followed
(an entry that is itself a symlink is skipped; links inside an entry are copied
and compared as links). Removal is by literal path, after the list is resolved.

One TSV line per entry in ``<log-dir>/<UTC stamp>-<job>.tsv``: verdict, item
count, bytes, source path, destination path. Verdicts: MOVED, WOULD_MOVE,
MISMATCH, CHANGED, GONE, SKIP_FRESH, SKIP_SYMLINK, SKIP_OUTSIDE, SKIP_EXCLUDED,
SKIP_MISSING, SKIP_XATTRS, SKIP_SPECIAL, ERROR_RSYNC, ERROR_DEST.

Exit codes: 0 all good, 1 any MISMATCH/ERROR_* , 2 usage error or refused root.
"""
from __future__ import annotations

import argparse
import base64
import errno
import glob as globmod
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from typing import Any

import goalflight_disk_manifest as dm

# Shared by the local and the remote (python3 over ssh) side so both hash identically.
TREE_DIGEST_SRC = '''
import hashlib, os
def _hash(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()
def _one(p):
    if os.path.islink(p):
        return ["L", os.readlink(p)]
    return ["F", _hash(p), os.path.getsize(p)]
def tree_digest(p):
    """rel path -> ["F", sha256, size] | ["L", target] | ["D"] | ["S" special]; None if absent. Never follows links."""
    if not os.path.lexists(p):
        return None
    if os.path.islink(p) or os.path.isfile(p):
        return {".": _one(p)}
    if not os.path.isdir(p):
        return {".": ["S"]}  # socket, fifo or device node: never opened, never copied
    out = {}
    for w, ds, fs in os.walk(p):
        for n in ds + fs:
            q = os.path.join(w, n)
            r = os.path.relpath(q, p)
            if os.path.islink(q) or os.path.isfile(q):
                out[r] = _one(q)
            elif os.path.isdir(q):
                out[r] = ["D"]
            else:
                out[r] = ["S"]  # socket, fifo or device node
    return out
'''
_REMOTE_MAIN = '''
import json, sys
req = json.load(sys.stdin)
if req["op"] == "exists":
    print(json.dumps({p: os.path.lexists(p) for p in req["paths"]}))
else:
    print(json.dumps({p: tree_digest(p) for p in req["paths"]}))
'''
_NS: dict[str, Any] = {}
exec(TREE_DIGEST_SRC, _NS)
tree_digest = _NS["tree_digest"]


def snapshot(p: str) -> dict[str, tuple] | None:
    """Source-side snapshot: digest plus mtime_ns for every item (the pre-removal change check)."""
    d = tree_digest(p)
    if d is None:
        return None
    out = {}
    for rel, e in d.items():
        q = p if rel == "." else os.path.join(p, rel)
        out[rel] = tuple(e) + (os.lstat(q).st_mtime_ns,)
    return out


def _raise(e: OSError) -> None:
    raise e


def newest(p: str, files_age: bool) -> float:
    """Newest mtime under p. Fails closed: any stat or listing error returns +inf (too new, keep the source)."""
    try:
        t = -1.0 if files_age else os.lstat(p).st_mtime
        if os.path.isdir(p) and not os.path.islink(p):
            for w, ds, fs in os.walk(p, onerror=_raise):
                for n in (fs if files_age else ds + fs):
                    t = max(t, os.lstat(os.path.join(w, n)).st_mtime)
        return t if t >= 0 else os.lstat(p).st_mtime
    except OSError:
        return float("inf")


def _id(path: str) -> tuple:
    st = os.stat(path)
    return (st.st_dev, st.st_ino)


def _chain(path: str) -> list:
    """Identities (st_dev, st_ino) of the nearest existing path at-or-above path and of every ancestor to /.

    Identity, not text: APFS is case-insensitive and realpath does not fold case, so two spellings of one
    directory compare equal only by inode. Symlinks are resolved first so dirname() is the physical parent.
    Raises OSError when it cannot be evaluated (callers fail closed).
    """
    cur = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
    while not os.path.lexists(cur):
        cur = os.path.dirname(cur)
    out = [_id(cur)]
    while cur != os.path.sep:
        cur = os.path.dirname(cur)
        out.append(_id(cur))
    return out


def _inside(x: str, y: str) -> bool:
    """y exists and is x itself or one of x's ancestors. A not-yet-existing x is judged by its nearest
    existing ancestor, so a new sibling of y is NOT inside y."""
    return os.path.exists(y) and _id(y) in _chain(x)


def overlaps(a: str, b: str) -> bool:
    """True when a and b are the same directory or one is nested in the other, by file identity."""
    return _inside(a, b) or _inside(b, a)


class LocalDest:
    def __init__(self, root: str):
        self.root = root

    def spec(self, path: str) -> str:
        return path

    def exists(self, path: str) -> bool:
        return os.path.lexists(path)

    def mkdir(self, path: str) -> None:
        os.makedirs(path, exist_ok=True)

    def digest(self, path: str):
        return tree_digest(path)

    def rsync_args(self) -> list[str]:
        return []


class SshDest:
    def __init__(self, host: str, root: str, ssh: list[str]):
        self.host, self.root, self.ssh = host, root, ssh
        self.same_host = False  # set by dest_overlap_problem

    def spec(self, path: str) -> str:
        return f"{self.host}:{path}"

    def _run(self, cmd: str, stdin: str | None = None) -> str:
        r = subprocess.run(self.ssh + [self.host, cmd], input=stdin, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"ssh rc={r.returncode}: {r.stderr[-300:]}")
        return r.stdout

    def _py(self, op: str, paths: list[str]):
        enc = base64.b64encode((TREE_DIGEST_SRC + _REMOTE_MAIN).encode()).decode()
        out = self._run(f"python3 -I -c 'import base64;exec(base64.b64decode(\"{enc}\"))'",
                        json.dumps({"op": op, "paths": paths}))
        return json.loads(out)

    def exists(self, path: str) -> bool:
        return bool(self._py("exists", [path])[path])

    def mkdir(self, path: str) -> None:
        self._run(f"mkdir -p {shlex.quote(path)}")

    def digest(self, path: str):
        return self._py("digest", [path])[path]

    def rsync_args(self) -> list[str]:
        return ["-e", shlex.join(self.ssh)]


def parse_dest(dest: str, ssh_cmd: str, force_local: bool = False):
    head = dest.split(":", 1)[0]
    if not force_local and ":" in dest and "/" not in head and not dest.startswith((".", "/", "~")):
        host, path = dest.split(":", 1)
        return SshDest(host, path.rstrip("/") or "/", shlex.split(ssh_cmd))
    return LocalDest(os.path.abspath(os.path.expanduser(dest)))


def dest_overlap_problem(dest, root_real: str) -> str | None:
    """Why the destination may be the source tree (same directory or nested, by file identity), else None.

    A local destination is checked directly. A host:path destination whose remote ``hostname`` equals this
    machine's names a path on this machine, so the same identity check runs locally on the path text.
    Anything that cannot be evaluated fails closed (a reason is returned).
    """
    try:
        if isinstance(dest, SshDest):
            if not dest.root.startswith("/"):  # ssh/rsync resolve it against the REMOTE home, not our cwd
                return f"host:path destination {dest.root!r} must be an absolute path"
            local = subprocess.run(["hostname"], capture_output=True, text=True, check=True).stdout.strip()
            remote = dest._run("hostname").strip()
            dest.same_host = bool(local) and local == remote
            if not dest.same_host:
                return None
        if overlaps(dest.root, root_real):
            return f"destination {dest.root} overlaps source root {root_real}"
    except Exception as e:  # noqa: BLE001
        return f"cannot rule out that the destination is this machine's source tree ({e})"
    return None


def check_root(root: str) -> str:
    """Return the resolved root or raise ValueError when it is too broad to archive from.

    Uses the one shared guard (``goalflight_disk_manifest.check_shared_parent``): matched by file identity, so
    a case-variant spelling cannot slip past on APFS. Also refused when it is not a directory.
    """
    real = dm.check_shared_parent(root)
    if not os.path.isdir(real):
        raise ValueError("source root is not a directory")
    return real


def collect(job: dict, root_real: str) -> list[tuple[str, str]]:
    """Resolve candidates to (verdict-or-'', path). Literal paths only after this point."""
    cands: list[str] = []
    if job.get("list"):
        with open(os.path.expanduser(job["list"])) as f:
            cands += [x.strip() for x in f if x.strip()]
    g = job.get("glob") or []
    for pat in [g] if isinstance(g, str) else g:
        cands += sorted(globmod.glob(os.path.expanduser(pat)))
    skip = set()
    if job.get("skip_file"):
        with open(os.path.expanduser(job["skip_file"])) as f:
            skip = set(f.read().split())
    out, seen = [], set()
    for p in cands:
        p = os.path.abspath(os.path.expanduser(p))
        if p in seen:
            continue
        seen.add(p)
        parent = os.path.realpath(os.path.dirname(p))
        p = os.path.join(parent, os.path.basename(p))  # resolve parents only; the entry itself is never resolved
        inside = parent == root_real or parent.startswith(root_real + os.sep)
        if not inside or p == root_real:
            out.append(("SKIP_OUTSIDE", p))
        elif p in skip or os.path.basename(p) in skip:
            out.append(("SKIP_EXCLUDED", p))
        elif os.path.islink(p):
            out.append(("SKIP_SYMLINK", p))
        elif not os.path.lexists(p):
            out.append(("SKIP_MISSING", p))
        else:
            out.append(("", p))
    return sorted(out, key=lambda t: t[1])


def fresh_target(dest, root: str, rel: str, superset_ok: bool) -> str:
    base = root.rstrip("/") + "/" + rel
    if superset_ok or not dest.exists(base):
        return base
    for i in range(1, 10000):
        if not dest.exists(f"{base}.{i}"):
            return f"{base}.{i}"
    raise RuntimeError("no free suffixed destination name")


# System-added attributes whose loss is harmless; any other xattr still means SKIP_XATTRS.
HARMLESS_XATTRS = frozenset({"com.apple.provenance", "com.apple.quarantine", "com.apple.lastuseddate#PS"})


def _item_xattr_names(q: str) -> list:
    """Extended attribute names on q itself (never following a link). Raises OSError on failure."""
    if hasattr(os, "listxattr"):
        return list(os.listxattr(q, follow_symlinks=False))
    if sys.platform == "darwin":  # Python's os module has no xattr calls on macOS; use libc directly
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        libc.listxattr.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int]
        libc.listxattr.restype = ctypes.c_ssize_t
        pb = os.fsencode(q)
        for _ in range(3):  # size, then read; retry if the list grew in between
            n = libc.listxattr(pb, None, 0, 0x0001)  # XATTR_NOFOLLOW
            if n < 0:
                e = ctypes.get_errno()
                raise OSError(e, os.strerror(e), q)
            if n == 0:
                return []
            buf = ctypes.create_string_buffer(n)
            m = libc.listxattr(pb, buf, n, 0x0001)
            if m >= 0:
                return [x.decode("utf-8", "surrogateescape") for x in buf.raw[:m].split(b"\0") if x]
        raise OSError(errno.ERANGE, "xattr list kept changing", q)
    return []  # no xattr API on this platform


def has_xattrs(p: str) -> bool:
    """True when any item under p carries extended attributes (fail closed on unreadable ones)."""
    items = [p]
    if os.path.isdir(p) and not os.path.islink(p):
        for w, ds, fs in os.walk(p):
            items += [os.path.join(w, n) for n in ds + fs]
    for q in items:
        try:
            if any(n not in HARMLESS_XATTRS for n in _item_xattr_names(q)):
                return True
        except OSError as e:
            if e.errno not in (errno.ENOTSUP, errno.EINVAL):
                return True
    return False


def differing_items(A: dict, B: dict | None) -> list[str]:
    """Source items that exist at the destination with different content/kind."""
    ident = lambda e: tuple(e[:1] if e[0] == "D" else e[:2])  # noqa: E731
    return [k for k in A if B and k in B and ident(A[k]) != ident(B[k])]


def copy_entry(dest, src: str, target: str, ignore_existing: bool = False) -> int:
    extra = ["--ignore-existing"] if ignore_existing else []
    if os.path.isdir(src):
        dest.mkdir(target)
        cmd = ["rsync", "-a"] + extra + dest.rsync_args() + ["--", src.rstrip("/") + "/", dest.spec(target) + "/"]
    else:
        dest.mkdir(os.path.dirname(target))
        cmd = ["rsync", "-a"] + extra + dest.rsync_args() + ["--", src, dest.spec(target)]
    return subprocess.run(cmd).returncode


def same_items(A: dict, B: dict | None, superset_ok: bool) -> bool:
    if B is None:
        return False
    if not (set(A) <= set(B) if superset_ok else set(A) == set(B)):
        return False
    ident = lambda e: tuple(e[:1] if e[0] == "D" else e[:2])  # noqa: E731  (kind, sha256|link text)
    return all(ident(A[k]) == ident(B[k]) for k in A)


def run_job(job: dict, apply: bool, stamp: str, log_dir: str) -> dict:
    root_real = check_root(job["src_root"])
    dest = parse_dest(job["dest"], job.get("ssh") or "ssh -o BatchMode=yes", bool(job.get("dest_local")))
    droot = dest.root
    cut = time.time() - 3600 * float(job.get("min_age_hours", 24))
    files_age, superset_ok = bool(job.get("files_age")), bool(job.get("superset_ok"))
    rows: list[tuple] = []  # verdict, items, bytes, src, dst
    todo = []
    for verdict, p in collect(job, root_real):
        if verdict:
            rows.append((verdict, 0, 0, p, ""))
        elif newest(p, files_age) >= cut:
            rows.append(("SKIP_FRESH", 0, 0, p, ""))
        else:
            todo.append(p)
    overlap = dest_overlap_problem(dest, root_real) if todo else None
    for p in todo:
        if overlap:
            rows.append(("ERROR_DEST", 0, 0, p, overlap))
            continue
        try:
            pre = snapshot(p)
        except OSError:
            pre = None
        if pre is None:
            rows.append(("SKIP_MISSING", 0, 0, p, ""))
            continue
        if any(e[0] == "S" for e in pre.values()):
            rows.append(("SKIP_SPECIAL", len(pre), 0, p, ""))
            continue
        if not job.get("allow_xattr_loss") and has_xattrs(p):
            rows.append(("SKIP_XATTRS", len(pre), 0, p, ""))
            continue
        rel = os.path.relpath(p, root_real)
        size = sum(e[2] for e in pre.values() if e[0] == "F")
        try:
            target = fresh_target(dest, droot, rel, superset_ok)
        except Exception as e:  # noqa: BLE001
            rows.append(("ERROR_DEST", len(pre), size, p, f"{droot}/{rel} ({e})"))
            continue
        try:  # the target must not be (or sit inside, or contain) the entry itself, e.g. via a symlinked dest
            if (isinstance(dest, LocalDest) or getattr(dest, "same_host", False)) \
                    and overlaps(target, p):
                rows.append(("ERROR_DEST", len(pre), size, p, f"{target} (overlaps the source entry)"))
                continue
        except Exception as e:  # noqa: BLE001
            rows.append(("ERROR_DEST", len(pre), size, p, f"{target} ({e})"))
            continue
        if not apply:
            rows.append(("WOULD_MOVE", len(pre), size, p, target))
            continue
        if superset_ok:
            try:  # never overwrite an archive-only version of a file the source also holds
                clash = differing_items(pre, dest.digest(target))
            except Exception as e:  # noqa: BLE001
                rows.append(("ERROR_DEST", len(pre), size, p, f"{target} ({e})"))
                continue
            if clash:
                rows.append(("MISMATCH", len(pre), size, p, f"{target} (differs at {clash[0]!r})"))
                continue
        try:
            rc = copy_entry(dest, p, target, ignore_existing=superset_ok)
        except Exception as e:  # noqa: BLE001
            rows.append(("ERROR_RSYNC", len(pre), size, p, f"{target} ({e})"))
            continue
        if rc:
            rows.append(("ERROR_RSYNC", len(pre), size, p, f"{target} (rc={rc})"))
            continue
        try:
            B = dest.digest(target)
        except Exception as e:  # noqa: BLE001
            rows.append(("ERROR_DEST", len(pre), size, p, f"{target} ({e})"))
            continue
        same = same_items(pre, B, superset_ok)
        try:
            now = snapshot(p)
        except OSError:
            now = None
        if now is None:
            v = "GONE"
        elif same and now == pre:
            v = "MOVED"
        else:
            v = "CHANGED" if same else "MISMATCH"
        if v == "MOVED":
            try:  # literal path, never a glob; links inside are unlinked, not followed
                if os.path.isdir(p) and not os.path.islink(p):
                    shutil.rmtree(p)
                else:
                    os.remove(p)
            except FileNotFoundError:
                v = "GONE"
        rows.append((v, len(pre), size, p, target))
    os.makedirs(log_dir, exist_ok=True)
    name = job.get("name") or "job"
    n = 0
    while True:  # exclusive create: two runs in the same second never overwrite each other's log
        log_path = os.path.join(log_dir, f"{stamp}-{name}" + (f".{n}" if n else "") + ".tsv")
        try:
            f = open(log_path, "x")
            break
        except FileExistsError:
            n += 1
    with f:
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")
    counts: dict[str, int] = {}
    for r in rows:
        counts[r[0]] = counts.get(r[0], 0) + 1
    moved = sum(r[2] for r in rows if r[0] in ("MOVED", "WOULD_MOVE"))
    return {"job": name, "counts": counts, "bytes": moved, "log": log_path, "apply": apply,
            "entries": [dict(zip(("verdict", "items", "bytes", "src", "dest"), r)) for r in rows]}


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="Copy, verify and REMOVE (default: dry-run, touches nothing).")
    ap.add_argument("--config", help="JSON: top-level job defaults plus a 'jobs' list.")
    ap.add_argument("--job", help="Run only the named config job.")
    ap.add_argument("--name", default="job", help="Job name for flag-only runs (log file name).")
    ap.add_argument("--src-root", help="Directory the entries live under; destination paths are relative to it.")
    ap.add_argument("--glob", action="append", help="Entry glob (repeatable).")
    ap.add_argument("--list", help="File of absolute entry paths, one per line.")
    ap.add_argument("--dest", help="Local path or host:path. 'a:b' is read as host a unless the text before the "
                    "first ':' contains '/' or the value starts with '.', '/' or '~'.")
    ap.add_argument("--dest-local", action="store_true", default=None,
                    help="Read --dest as a local path even if it contains a colon.")
    ap.add_argument("--allow-xattr-loss", action="store_true", default=None,
                    help="Also move entries whose files carry extended attributes (default: SKIP_XATTRS). "
                         "Verification covers content and symlink targets only; xattrs, ACLs, hardlinks "
                         "and modes are not verified or preserved by the default rsync.")
    ap.add_argument("--ssh", help="ssh command for host:path (default: ssh -o BatchMode=yes).")
    ap.add_argument("--min-age-hours", type=float, help="Entry's newest file must be older than this (default 24).")
    ap.add_argument("--files-age", action="store_true", default=None, help="Age by file/link mtimes only.")
    ap.add_argument("--superset-ok", action="store_true", default=None,
                    help="Merge into an existing destination entry; it may hold extra files.")
    ap.add_argument("--skip-file", help="File of basenames or absolute paths never to touch.")
    ap.add_argument("--log-dir", help="TSV log directory (default: <state dir>/archive-move-logs).")
    ap.add_argument("--json", action="store_true", help="Emit JSON.")
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    a = ap.parse_args(argv)
    cfg: dict = {}
    try:
        if a.config:
            with open(a.config) as f:
                cfg = json.load(f)
    except (OSError, ValueError) as e:
        print(f"error: cannot read config: {e}", file=sys.stderr)
        return 2
    cli = {k: v for k, v in {
        "src_root": a.src_root, "glob": a.glob, "list": a.list, "dest": a.dest, "ssh": a.ssh,
        "min_age_hours": a.min_age_hours, "files_age": a.files_age, "superset_ok": a.superset_ok,
        "skip_file": a.skip_file, "dest_local": a.dest_local, "allow_xattr_loss": a.allow_xattr_loss}.items() if v is not None}
    base = {k: v for k, v in cfg.items() if k != "jobs"}
    jobs = cfg.get("jobs") or [{"name": a.name}]
    # precedence: explicit CLI flags > the job's own keys > top-level config keys
    jobs = [{**base, **j, **cli} for j in jobs if not a.job or j.get("name") == a.job]
    if not jobs:
        print("error: no matching job", file=sys.stderr)
        return 2
    for j in jobs:
        j.setdefault("name", a.name)
        if not j.get("dest") or not j.get("src_root") or not (j.get("glob") or j.get("list")):
            print(f"error: job {j['name']!r} needs src_root, dest and glob or list", file=sys.stderr)
            return 2
        for key in ("list", "skip_file"):
            if j.get(key):
                try:
                    with open(os.path.expanduser(j[key])) as f:
                        f.read(1)
                except OSError as e:
                    print(f"error: job {j['name']!r}: cannot read {key} file: {e}", file=sys.stderr)
                    return 2
        try:
            root_real = check_root(j["src_root"])
        except ValueError as e:
            print(f"refused: {e}", file=sys.stderr)
            return 2
        d = parse_dest(j["dest"], j.get("ssh") or "ssh -o BatchMode=yes", bool(j.get("dest_local")))
        if isinstance(d, SshDest) and not d.root.startswith("/"):
            print(f"refused: job {j['name']!r}: host:path destination {d.root!r} must be an absolute path "
                  "(a relative remote path cannot be compared with the source tree)", file=sys.stderr)
            return 2
        try:
            clash = isinstance(d, LocalDest) and overlaps(d.root, root_real)
        except OSError as e:  # cannot evaluate: fail closed
            print(f"refused: job {j['name']!r}: cannot rule out that the destination is the source ({e})", file=sys.stderr)
            return 2
        if clash:
            print(f"refused: job {j['name']!r}: destination {d.root} overlaps source root {root_real}", file=sys.stderr)
            return 2
    state = os.environ.get("GOALFLIGHT_STATE_DIR") or os.path.join(os.path.expanduser("~"), ".goal-flight")
    log_dir = a.log_dir or cfg.get("log_dir") or os.path.join(state, "archive-move-logs")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    results = [run_job(j, a.apply, stamp, log_dir) for j in jobs]
    bad = any(k == "MISMATCH" or k.startswith("ERROR_") for r in results for k in r["counts"])
    if a.json:
        print(json.dumps({"apply": a.apply, "ok": not bad, "jobs": results}, indent=2))
    else:
        for r in results:
            verb = "freed" if a.apply else "dry-run, would free"
            print(f"{r['job']}: {r['counts'] or 'nothing to do'} {verb} {r['bytes'] / 2**30:.2f} GiB log={r['log']}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
