"""Archive-move: copy, verify on both sides, remove only on a perfect, unchanged match.

Hermetic: a local destination directory in tmp, no ssh. Each test builds real
files and runs the real rsync; only the destination-hash step is wrapped where a
test needs to corrupt a copy or change the source mid-run.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import goalflight_archive_move as am  # noqa: E402

HOUR = 3600
_REAL_ITEM_XATTR_NAMES = am._item_xattr_names


@pytest.fixture(autouse=True)
def _no_ambient_xattrs(monkeypatch):
    """Sandboxed runners stamp provenance xattrs on every file; tests opt back in explicitly."""
    monkeypatch.setattr(am, "_item_xattr_names", lambda q: [])


def _age(path: Path, hours: float) -> None:
    t = path.lstat().st_mtime - hours * HOUR
    for p in [path, *path.rglob("*")]:
        os.utime(p, (t, t), follow_symlinks=False)


@pytest.fixture
def env(tmp_path):
    src = tmp_path / "src"
    dest = tmp_path / "dest"
    logs = tmp_path / "logs"
    src.mkdir()
    dest.mkdir()
    return src, dest, logs


def _entry(src: Path, name: str, hours: float = 48) -> Path:
    d = src / name
    (d / "sub").mkdir(parents=True)
    (d / "a.txt").write_text("alpha")
    (d / "sub" / "b.txt").write_text("beta")
    _age(d, hours)
    return d


def _run(env, *extra, apply=False, capsys=None):
    src, dest, logs = env
    argv = ["--src-root", str(src), "--glob", str(src / "*"), "--dest", str(dest),
            "--min-age-hours", "24", "--log-dir", str(logs), "--json", *extra]
    if apply:
        argv.append("--apply")
    rc = am.main(argv)
    out = json.loads(capsys.readouterr().out) if capsys else None
    return rc, out


def _verdicts(out):
    return {Path(e["src"]).name: e["verdict"] for e in out["jobs"][0]["entries"]}


def test_dry_run_touches_nothing(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    rc, out = _run(env, capsys=capsys)
    assert rc == 0
    assert _verdicts(out) == {"old": "WOULD_MOVE"}
    assert e.exists() and list(dest.iterdir()) == []


def test_apply_moves_stale_entry_and_logs_moved(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    rc, out = _run(env, apply=True, capsys=capsys)
    assert rc == 0
    assert _verdicts(out) == {"old": "MOVED"}
    assert not e.exists()
    assert (dest / "old" / "sub" / "b.txt").read_text() == "beta"
    line = Path(out["jobs"][0]["log"]).read_text().splitlines()[0].split("\t")
    assert line[0] == "MOVED" and line[3] == str(e) and line[4] == str(dest / "old")


def test_fresh_entry_is_skipped(env, capsys):
    src, dest, logs = env
    fresh = _entry(src, "new", hours=1)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert rc == 0
    assert _verdicts(out) == {"new": "SKIP_FRESH"}
    assert fresh.exists() and list(dest.iterdir()) == []


def test_change_between_listing_and_removal_keeps_entry(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    real = am.LocalDest.digest

    def digest_then_mutate(self, path):
        d = real(self, path)
        (e / "a.txt").write_text("alpha-edited")  # source changes after the copy was verified
        return d

    monkeypatch.setattr(am.LocalDest, "digest", digest_then_mutate)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "CHANGED"}
    assert e.exists() and (e / "a.txt").read_text() == "alpha-edited"
    assert rc == 0  # CHANGED is a safe keep, not an error


def test_corrupt_copy_is_mismatch_and_kept(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    real = am.LocalDest.digest

    def corrupt(self, path):
        d = real(self, path)
        d["a.txt"][1] = "0" * 64  # the archive side hashes differently for one file
        return d

    monkeypatch.setattr(am.LocalDest, "digest", corrupt)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "MISMATCH"}
    assert rc == 1
    assert (e / "a.txt").exists()


@pytest.mark.parametrize("which", ["slash", "home", "mount"])
def test_broad_root_refused(tmp_path, monkeypatch, capsys, which):
    if which == "home":
        monkeypatch.setenv("HOME", str(tmp_path))
        root = str(tmp_path)
    elif which == "mount":
        root = str(tmp_path)
        monkeypatch.setattr(am.os.path, "ismount", lambda p: p == os.path.realpath(root))
    else:
        root = "/"
    rc = am.main(["--src-root", root, "--glob", root + "/*", "--dest", str(tmp_path / "d"),
                  "--log-dir", str(tmp_path / "l"), "--apply"])
    assert rc == 2
    assert "refused" in capsys.readouterr().err


def test_existing_destination_gets_suffixed_name(env, capsys):
    src, dest, logs = env
    _entry(src, "old")
    (dest / "old").mkdir()
    (dest / "old" / "keep.txt").write_text("pre-existing")
    rc, out = _run(env, apply=True, capsys=capsys)
    assert rc == 0 and _verdicts(out) == {"old": "MOVED"}
    assert (dest / "old" / "keep.txt").read_text() == "pre-existing"
    assert not (dest / "old" / "a.txt").exists()  # no merge
    assert (dest / "old.1" / "a.txt").read_text() == "alpha"


def test_existing_destination_superset_ok_merges(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (dest / "old").mkdir()
    (dest / "old" / "extra.txt").write_text("archive-only")
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert rc == 0 and _verdicts(out) == {"old": "MOVED"}
    assert not e.exists()
    assert (dest / "old" / "extra.txt").read_text() == "archive-only"
    assert (dest / "old" / "a.txt").read_text() == "alpha"
    assert not (dest / "old.1").exists()


def test_superset_ok_still_requires_source_items_identical(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (dest / "old").mkdir()
    # rsync cannot replace a non-empty directory with the source's file, so the copy
    # is wrong in a way the hash comparison must catch.
    (dest / "old" / "a.txt").mkdir()
    (dest / "old" / "a.txt" / "blocker").write_text("x")
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert e.exists()
    assert _verdicts(out)["old"] in ("ERROR_RSYNC", "MISMATCH")
    assert rc == 1


def test_symlink_out_of_entry_not_followed(env, capsys, tmp_path):
    src, dest, logs = env
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("do not archive")
    e = _entry(src, "old")
    (e / "link").symlink_to(outside)
    _age(e, 48)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert rc == 0 and _verdicts(out) == {"old": "MOVED"}
    assert (outside / "secret.txt").read_text() == "do not archive"  # target untouched
    moved_link = dest / "old" / "link"
    assert moved_link.is_symlink() and os.readlink(moved_link) == str(outside)
    assert not (dest / "old" / "link" / "secret.txt").is_symlink()
    assert not e.exists()


def test_symlink_entry_itself_is_skipped(env, capsys, tmp_path):
    src, dest, logs = env
    target = tmp_path / "elsewhere"
    target.mkdir()
    (src / "lnk").symlink_to(target)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"lnk": "SKIP_SYMLINK"}
    assert target.exists() and (src / "lnk").is_symlink()


def test_config_multi_job_and_list_file(env, capsys, tmp_path):
    src, dest, logs = env
    a, b = _entry(src, "a"), _entry(src, "b")
    lst = tmp_path / "list.txt"
    lst.write_text(f"{b}\n")
    cfg = tmp_path / "cfg.json"
    cfg.write_text(json.dumps({"src_root": str(src), "dest": str(dest), "min_age_hours": 24, "jobs": [
        {"name": "byglob", "glob": str(src / "a")}, {"name": "bylist", "list": str(lst)}]}))
    rc = am.main(["--config", str(cfg), "--log-dir", str(logs), "--json", "--apply"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0 and [j["job"] for j in out["jobs"]] == ["byglob", "bylist"]
    assert not a.exists() and not b.exists()


def test_superset_ok_never_overwrites_differing_archive_file(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (dest / "old").mkdir()
    (dest / "old" / "a.txt").write_text("archive-only-version")  # same name, different content
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "MISMATCH"} and rc == 1
    assert e.exists() and (e / "a.txt").read_text() == "alpha"
    assert (dest / "old" / "a.txt").read_text() == "archive-only-version"
    assert not (dest / "old" / "sub").exists()  # nothing was copied at all


def test_superset_ok_rsync_command_has_ignore_existing(env, capsys, monkeypatch):
    src, dest, logs = env
    _entry(src, "old")
    (dest / "old").mkdir()
    cmds = []
    real = am.subprocess.run
    monkeypatch.setattr(am.subprocess, "run", lambda cmd, *a, **k: (cmds.append(cmd), real(cmd, *a, **k))[1])
    _run(env, "--superset-ok", apply=True, capsys=capsys)
    rs = [c for c in cmds if c[0] == "rsync"]
    assert len(rs) == 1 and "--ignore-existing" in rs[0]
    cmds.clear()
    _entry(src, "two")
    _run(env, apply=True, capsys=capsys)
    rs = [c for c in cmds if c[0] == "rsync"]
    assert len(rs) == 1 and "--ignore-existing" not in rs[0]


def test_entry_with_xattrs_is_skipped_unless_allowed(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    monkeypatch.setattr(am, "has_xattrs", lambda p: True)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "SKIP_XATTRS"} and e.exists() and list(dest.iterdir()) == []
    rc, out = _run(env, "--allow-xattr-loss", apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "MOVED"} and not e.exists()


def test_has_xattrs_detects_real_attribute(tmp_path, monkeypatch):
    import subprocess
    monkeypatch.setattr(am, "_item_xattr_names", _REAL_ITEM_XATTR_NAMES)
    d = tmp_path / "d"
    d.mkdir()
    f = d / "f"
    f.write_text("x")
    try:
        if hasattr(os, "setxattr"):
            os.setxattr(f, "user.t", b"1")
        else:  # macOS exposes listxattr but not setxattr
            subprocess.run(["xattr", "-w", "com.example.t", "1", str(f)], check=True, capture_output=True)
    except (OSError, subprocess.CalledProcessError, FileNotFoundError):
        pytest.skip("cannot set xattrs here")
    assert am.has_xattrs(str(d)) is True


def test_has_xattrs_listxattr_error_fails_closed(tmp_path, monkeypatch):
    f = tmp_path / "f"
    f.write_text("x")

    def boom(*a, **k):
        raise PermissionError(13, "denied")
    monkeypatch.setattr(am, "_item_xattr_names", boom)
    assert am.has_xattrs(str(f)) is True


def test_ancestor_of_home_refused(tmp_path, monkeypatch, capsys):
    home = tmp_path / "users" / "me"
    home.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    root = str(tmp_path / "users")
    rc = am.main(["--src-root", root, "--glob", root + "/*", "--dest", str(tmp_path / "d"),
                  "--log-dir", str(tmp_path / "l"), "--apply"])
    assert rc == 2 and "ancestor" in capsys.readouterr().err


def test_dest_with_colon_is_ssh_unless_dest_local(env, capsys, tmp_path, monkeypatch):
    assert isinstance(am.parse_dest("ver:1", "ssh"), am.SshDest)
    assert isinstance(am.parse_dest("ver:1", "ssh", force_local=True), am.LocalDest)
    src, dest, logs = env
    e = _entry(src, "old")
    colon = tmp_path / "wd"
    colon.mkdir()
    monkeypatch.chdir(colon)
    argv = ["--src-root", str(src), "--glob", str(src / "*"), "--dest", "ver:1", "--min-age-hours", "24",
            "--log-dir", str(logs), "--json", "--apply", "--ssh", "false"]
    rc = am.main(argv)  # read as host "ver", relative remote path: refused before anything runs
    assert rc == 2 and "absolute" in capsys.readouterr().err
    assert e.exists()
    rc = am.main(argv + ["--dest-local"])
    assert rc == 0 and (colon / "ver:1" / "old" / "a.txt").read_text() == "alpha" and not e.exists()


def test_only_harmless_system_xattrs_do_not_block_move(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    monkeypatch.setattr(am, "_item_xattr_names",
                        lambda q: ["com.apple.provenance", "com.apple.quarantine", "com.apple.lastuseddate#PS"])
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "MOVED"} and not e.exists()


def test_other_xattr_alongside_harmless_ones_still_skips(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    monkeypatch.setattr(am, "_item_xattr_names", lambda q: ["com.apple.provenance", "com.example.keepme"])
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "SKIP_XATTRS"} and e.exists()


@pytest.mark.parametrize("key", ["list", "skip_file"])
def test_unreadable_list_or_skip_file_is_clean_exit_2(env, capsys, tmp_path, key):
    src, dest, logs = env
    _entry(src, "old")
    cfg = {"src_root": str(src), "dest": str(dest), "glob": str(src / "*"), key: str(tmp_path / "nope.txt")}
    rc = am.main(["--config", _cfg(tmp_path, cfg), "--log-dir", str(logs), "--apply"])
    assert rc == 2 and "cannot read" in capsys.readouterr().err
    assert (src / "old").exists()


def _cfg(tmp_path, d):
    p = tmp_path / "c.json"
    p.write_text(json.dumps(d))
    return str(p)


def test_explicit_cli_flags_beat_job_keys(env, capsys, tmp_path):
    src, dest, logs = env
    e = _entry(src, "old", hours=48)
    other = tmp_path / "other-dest"
    other.mkdir()
    cfg = {"src_root": str(src), "glob": str(src / "*"),
           "jobs": [{"name": "j", "dest": str(dest), "min_age_hours": 1000}]}
    rc = am.main(["--config", _cfg(tmp_path, cfg), "--dest", str(other), "--min-age-hours", "24",
                  "--log-dir", str(logs), "--json", "--apply"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0 and _verdicts(out) == {"old": "MOVED"}  # CLI age 24 beat the job's 1000
    assert (other / "old" / "a.txt").exists() and not (dest / "old").exists()


def test_two_runs_in_the_same_second_keep_both_logs(env, capsys, monkeypatch):
    src, dest, logs = env
    _entry(src, "one")
    monkeypatch.setattr(am.time, "strftime", lambda *a, **k: "20260101T000000Z")
    rc1, out1 = _run(env, capsys=capsys)
    rc2, out2 = _run(env, capsys=capsys)
    l1, l2 = out1["jobs"][0]["log"], out2["jobs"][0]["log"]
    assert l1 != l2 and os.path.exists(l1) and os.path.exists(l2)


# ---- destination must not be the source ------------------------------------

@pytest.mark.parametrize("layout", ["equal", "dest_inside_src", "src_inside_dest"])
def test_local_dest_overlapping_src_root_refused_exit_2(tmp_path, capsys, layout):
    base = tmp_path / "base"
    src = base / "src"
    src.mkdir(parents=True)
    e = _entry(src, "old")
    dest = {"equal": src, "dest_inside_src": src / "arch", "src_inside_dest": base}[layout]
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", str(dest), "--superset-ok",
                  "--min-age-hours", "24", "--log-dir", str(tmp_path / "l"), "--apply"])
    assert rc == 2 and "overlaps" in capsys.readouterr().err
    assert (e / "a.txt").read_text() == "alpha" and (e / "sub" / "b.txt").exists()


def test_dest_via_symlink_into_source_refused_exit_2(tmp_path, capsys):
    src = tmp_path / "src"
    src.mkdir()
    e = _entry(src, "old")
    link = tmp_path / "dlink"
    link.symlink_to(src)
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", str(link), "--superset-ok",
                  "--min-age-hours", "24", "--log-dir", str(tmp_path / "l"), "--apply"])
    assert rc == 2 and e.exists()


def test_entry_target_resolving_into_source_is_error_and_kept(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (dest / "old").symlink_to(e)  # archive path for the entry is a symlink back to the entry itself
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "ERROR_DEST"} and rc == 1
    assert (e / "a.txt").read_text() == "alpha" and (e / "sub" / "b.txt").exists()


def _fake_ssh(monkeypatch, remote_host, fail_hostname=False):
    import subprocess
    local = subprocess.run(["hostname"], capture_output=True, text=True).stdout.strip()

    def run(self, cmd, stdin=None):
        if cmd == "hostname" and not fail_hostname:
            return (local if remote_host == "same" else remote_host) + "\n"
        raise RuntimeError("ssh unavailable")

    monkeypatch.setattr(am.SshDest, "_run", run)


def test_ssh_dest_on_this_machine_overlapping_source_is_error_and_kept(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    _fake_ssh(monkeypatch, "same")
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", f"somehost:{src}", "--superset-ok",
                  "--min-age-hours", "24", "--log-dir", str(logs), "--json", "--apply"])
    ent = json.loads(capsys.readouterr().out)["jobs"][0]["entries"][0]
    assert rc == 1 and ent["verdict"] == "ERROR_DEST" and "source root" in ent["dest"]
    assert (e / "a.txt").exists()


def test_ssh_dest_unreadable_remote_hostname_fails_closed(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    _fake_ssh(monkeypatch, "same", fail_hostname=True)
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", f"somehost:{dest}",
                  "--min-age-hours", "24", "--log-dir", str(logs), "--json", "--apply"])
    ent = json.loads(capsys.readouterr().out)["jobs"][0]["entries"][0]
    assert rc == 1 and ent["verdict"] == "ERROR_DEST" and "cannot" in ent["dest"]
    assert e.exists()


def test_ssh_dest_on_another_machine_is_not_refused(tmp_path, monkeypatch):
    _fake_ssh(monkeypatch, "some-other-host")
    d = am.SshDest("h", str(tmp_path), ["ssh"])
    assert am.dest_overlap_problem(d, str(tmp_path)) is None and d.same_host is False


# ---- age walk fails closed ---------------------------------------------------

def test_age_stat_error_keeps_entry_as_too_new(env, capsys, monkeypatch):
    src, dest, logs = env
    e = _entry(src, "old")
    real = os.lstat

    def lstat(p, *a, **k):
        if str(p).endswith("b.txt"):
            raise PermissionError(13, "denied", str(p))
        return real(p, *a, **k)

    monkeypatch.setattr(am.os, "lstat", lstat)
    rc, out = _run(env, apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "SKIP_FRESH"}
    assert (e / "sub" / "b.txt").exists() and list(dest.iterdir()) == []


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root ignores directory modes")
def test_age_unlistable_directory_keeps_entry_as_too_new(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (e / "sub").chmod(0)
    try:
        rc, out = _run(env, apply=True, capsys=capsys)
        assert _verdicts(out) == {"old": "SKIP_FRESH"}
        assert list(dest.iterdir()) == []
    finally:
        (e / "sub").chmod(0o755)
    assert (e / "a.txt").exists()


# ---- special files -----------------------------------------------------------

def test_entry_with_fifo_is_skip_special_nothing_copied(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    os.mkfifo(e / "pipe")
    top = src / "toppipe"
    os.mkfifo(top)
    _age(e, 48)
    os.utime(top, (0, 0), follow_symlinks=False)
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "SKIP_SPECIAL", "toppipe": "SKIP_SPECIAL"} and rc == 0
    assert (e / "a.txt").exists() and top.exists() and list(dest.iterdir()) == []


# ---- identity, not spelling (case-insensitive APFS) ---------------------------

def _case_variant(path: Path) -> str:
    """Same directory spelled with one component's case changed; skip when the filesystem is case-sensitive."""
    v = str(path.parent / path.name.upper())
    if not os.path.exists(v) or not os.path.samefile(v, path):
        pytest.skip("case-sensitive filesystem")
    assert v != str(path)
    return v


def test_case_variant_dest_is_refused_exit_2(tmp_path, capsys):
    src = tmp_path / "src"
    src.mkdir()
    e = _entry(src, "old")
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", _case_variant(src), "--superset-ok",
                  "--min-age-hours", "0", "--log-dir", str(tmp_path / "l"), "--apply"])
    assert rc == 2 and "overlaps" in capsys.readouterr().err
    assert (e / "a.txt").read_text() == "alpha"


def test_case_variant_dest_via_same_host_ssh_is_error_and_kept(tmp_path, capsys, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    e = _entry(src, "old")
    _fake_ssh(monkeypatch, "same")
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", f"somehost:{_case_variant(src)}",
                  "--superset-ok", "--min-age-hours", "0", "--log-dir", str(tmp_path / "l"), "--json", "--apply"])
    ent = json.loads(capsys.readouterr().out)["jobs"][0]["entries"][0]
    assert rc == 1 and ent["verdict"] == "ERROR_DEST" and "source root" in ent["dest"]
    assert (e / "a.txt").read_text() == "alpha"


def test_entry_target_via_case_variant_symlink_is_error_and_kept(env, capsys):
    src, dest, logs = env
    e = _entry(src, "old")
    (dest / "old").symlink_to(_case_variant(e))  # same entry, other spelling
    rc, out = _run(env, "--superset-ok", apply=True, capsys=capsys)
    assert _verdicts(out) == {"old": "ERROR_DEST"} and (e / "a.txt").exists()


def test_new_sibling_dir_is_not_an_overlap(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    assert not am.overlaps(str(tmp_path / "new"), str(src))          # does not exist yet, sibling
    assert not am.overlaps(str(tmp_path / "new" / "deeper"), str(src))
    assert am.overlaps(str(src / "new"), str(src))                    # new child of src: inside
    assert am.overlaps(str(tmp_path), str(src))                       # parent of src
    assert am.overlaps(str(src), str(src))


def test_new_sibling_dest_still_moves(env, capsys, tmp_path):
    src, dest, logs = env
    e = _entry(src, "old")
    rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", str(tmp_path / "not-yet"),
                  "--min-age-hours", "24", "--log-dir", str(logs), "--json", "--apply"])
    assert rc == 0 and not e.exists() and (tmp_path / "not-yet" / "old" / "a.txt").read_text() == "alpha"


def test_case_variant_users_src_root_refused(monkeypatch):
    # calls check_root directly: with the guard missing, a full main() run would walk /Users
    if not os.path.isdir("/users"):
        pytest.skip("no case-insensitive /Users")
    monkeypatch.setenv("HOME", "/Users/nobody-gf")
    with pytest.raises(ValueError, match="ancestor"):
        am.check_root("/users")


# ---- host:relative destinations ------------------------------------------------

def test_same_host_relative_dest_is_refused_exit_2_and_source_survives(tmp_path, capsys, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    e = _entry(src, "old")
    _fake_ssh(monkeypatch, "same")
    monkeypatch.chdir(tmp_path)  # "src" would alias the source if resolved against the local cwd
    for rel in ("src", "./src", "~/x"):
        rc = am.main(["--src-root", str(src), "--glob", str(src / "*"), "--dest", f"somehost:{rel}",
                      "--superset-ok", "--min-age-hours", "0", "--log-dir", str(tmp_path / "l"), "--apply"])
        assert rc == 2 and "absolute" in capsys.readouterr().err
        assert (e / "a.txt").read_text() == "alpha"


def test_relative_ssh_dest_also_refused_by_overlap_check_directly():
    d = am.SshDest("h", "rel/path", ["ssh"])
    assert "absolute" in am.dest_overlap_problem(d, "/x")


def test_same_host_absolute_dest_elsewhere_is_not_refused(tmp_path, monkeypatch):
    _fake_ssh(monkeypatch, "same")
    src = tmp_path / "src"
    src.mkdir()
    d = am.SshDest("h", str(tmp_path / "elsewhere"), ["ssh"])
    assert am.dest_overlap_problem(d, str(src)) is None and d.same_host is True
