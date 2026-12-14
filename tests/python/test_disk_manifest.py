"""Disk manifest: clone-aware accounting, category rules, rendering.

Clone tests make real APFS clones with ``cp -c`` in a temp dir and skip when
the platform or filesystem cannot report private bytes.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import goalflight_disk_manifest as dm  # noqa: E402

MIB = 2 ** 20


@pytest.fixture(autouse=True)
def _state_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))


def _apfs(tmp: Path) -> bool:
    return dm.clone_accounting_available(str(tmp))


def _measure(tmp: Path, *roots: Path, split=False):
    out = tmp / "m.json"
    rc = dm.main(["measure", *sum((["--root", str(r)] for r in roots), []), "--jobs", "1",
                  *(["--split"] if split else []), "--out", str(out), "--tmp-dir", str(tmp)])
    assert rc == 0
    return json.loads(out.read_text())


def _total(doc, key="unique"):
    return sum(r[key] for r in doc["paths"])


def test_plain_files_unique_equals_allocated(tmp_path):
    d = tmp_path / "w"
    d.mkdir()
    (d / "a").write_bytes(os.urandom(2 * MIB))
    (d / "b").write_bytes(os.urandom(1 * MIB))
    doc = _measure(tmp_path, d)
    assert doc["version"] == 1
    assert abs(_total(doc) - 3 * MIB) < 64 * 1024
    assert _total(doc, "alloc") >= 3 * MIB


def test_clone_share_counts_shared_blocks_once(tmp_path):
    if not _apfs(tmp_path):
        pytest.skip("needs APFS private-size attributes")
    d = tmp_path / "w"
    d.mkdir()
    (d / "a").write_bytes(os.urandom(4 * MIB))
    for n in "bc":
        if subprocess.run(["cp", "-c", str(d / "a"), str(d / n)]).returncode != 0:
            pytest.skip("cp -c unsupported here")
    doc = _measure(tmp_path, d)
    # three clones of one 4 MiB stream: du-style 12 MiB, truth 4 MiB, private 0
    assert abs(_total(doc, "alloc") - 12 * MIB) < 64 * 1024
    assert _total(doc, "priv") < 64 * 1024
    assert abs(_total(doc) - 4 * MIB) < 64 * 1024
    assert doc["clone_accounting"] == "apfs" and doc["clone_groups"] == 1


def test_partial_rewrite_matches_known_truth(tmp_path):
    if not _apfs(tmp_path):
        pytest.skip("needs APFS private-size attributes")
    d = tmp_path / "w"
    d.mkdir()
    (d / "a").write_bytes(os.urandom(10 * MIB))
    for n in "bc":
        if subprocess.run(["cp", "-c", str(d / "a"), str(d / n)]).returncode != 0:
            pytest.skip("cp -c unsupported here")
    with open(d / "b", "r+b") as f:  # rewrite 2 MiB of b: those blocks become b's own
        f.write(os.urandom(2 * MIB))
        f.flush()
        os.fsync(f.fileno())
    doc = _measure(tmp_path, d)
    # a and c still share 10 MiB; b owns 2 MiB and shares 8 MiB with them
    assert abs(_total(doc) - 12 * MIB) < 128 * 1024


def test_clone_share_split_across_roots_adds_up(tmp_path):
    if not _apfs(tmp_path):
        pytest.skip("needs APFS private-size attributes")
    x, y = tmp_path / "x", tmp_path / "y"
    x.mkdir(); y.mkdir()
    (x / "a").write_bytes(os.urandom(4 * MIB))
    if subprocess.run(["cp", "-c", str(x / "a"), str(y / "a")]).returncode != 0:
        pytest.skip("cp -c unsupported here")
    doc = _measure(tmp_path, x, y)
    per = {r["path"]: r["unique"] for r in doc["paths"]}
    assert abs(per[str(x)] - 2 * MIB) < 64 * 1024  # S/2 each
    assert abs(per[str(y)] - 2 * MIB) < 64 * 1024
    assert abs(sum(per.values()) - 4 * MIB) < 64 * 1024


def test_symlinks_not_followed_and_symlink_root_rejected(tmp_path):
    big = tmp_path / "big"
    big.mkdir()
    (big / "f").write_bytes(os.urandom(4 * MIB))
    w = tmp_path / "w"
    w.mkdir()
    (w / "link").symlink_to(big)
    (w / "small").write_bytes(b"x")
    doc = _measure(tmp_path, w)
    assert _total(doc, "alloc") < MIB  # nothing under big/ was counted
    (tmp_path / "rootlink").symlink_to(big)
    doc = _measure(tmp_path, tmp_path / "rootlink")
    assert doc["paths"] == [] and doc["unreadable_roots"]


def test_split_walks_children_and_loose_files(tmp_path):
    d = tmp_path / "w"
    (d / "c1").mkdir(parents=True)
    (d / "c1" / "f").write_bytes(os.urandom(MIB))
    (d / "loose").write_bytes(os.urandom(MIB))
    doc = _measure(tmp_path, d, split=True)
    by = {(r["path"], r["top_only"]): r for r in doc["paths"]}
    assert (str(d / "c1"), False) in by and (str(d), True) in by
    assert by[(str(d), True)]["files"] == 1


def test_default_category_is_by_root_and_rules_file(tmp_path):
    d = tmp_path / "w"
    (d / "repos").mkdir(parents=True)
    (d / "cache" / "node_modules").mkdir(parents=True)
    (d / "repos" / "f").write_bytes(b"x" * 10)
    doc = {"roots": [str(d)], "paths": []}
    rec = {"path": str(d / "repos"), "top_only": False}
    assert dm.categorize(rec, doc["roots"], [], None) == f"under {d}"
    assert dm.categorize({"path": str(d), "top_only": True}, doc["roots"], [], None) == f"files directly in {d}"
    rules_file = tmp_path / "rules.json"
    rules_file.write_text(json.dumps({"default": "misc", "categories": [
        {"name": "Repos", "prefix": str(d / "repos")},
        {"name": "Caches", "regex": r"/node_modules(/|$)"}]}))
    rules, default = dm.load_rules(str(rules_file))
    assert dm.categorize(rec, doc["roots"], rules, default) == "Repos"
    assert dm.categorize({"path": str(d / "cache" / "node_modules")}, doc["roots"], rules, default) == "Caches"
    assert dm.categorize({"path": str(d / "reposx")}, doc["roots"], rules, default) == "misc"  # prefix is path-aware


def test_bad_rules_rejected(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps([{"name": "x"}]))
    with pytest.raises(ValueError):
        dm.load_rules(str(p))
    p.write_text(json.dumps([{"name": "x", "prefix": "/a", "regex": "b"}]))
    with pytest.raises(ValueError):
        dm.load_rules(str(p))


def test_render_markdown_from_synthetic_json(tmp_path):
    gib = 2 ** 30
    doc = {"version": 1, "started": 0, "finished": 600, "roots": ["/r"], "unreadable_roots": [],
           "clone_accounting": "apfs", "clone_groups": 1, "clone_shared_unique": gib,
           "filesystems": {"1": {"roots": ["/r"], "total": 100 * gib, "free": 40 * gib, "used": 60 * gib, "measured": 30 * gib}},
           "paths": [
               {"path": "/r/repos", "top_only": False, "alloc": 30 * gib, "priv": 5 * gib, "files": 10, "errors": 0,
                "partial_shared": 0, "unique": 20 * gib, "shared_fair": 15 * gib},
               {"path": "/r/cache", "top_only": False, "alloc": 10 * gib, "priv": 10 * gib, "files": 5, "errors": 2,
                "partial_shared": 0, "unique": 10 * gib, "shared_fair": 0}]}
    src = tmp_path / "m.json"
    src.write_text(json.dumps(doc))
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps([{"name": "Repos", "prefix": "/r/repos"}, {"name": "Caches", "prefix": "/r/cache"}]))
    out = tmp_path / "out.md"
    assert dm.main(["render", str(src), "--out", str(out), "--categories", str(rules)]) == 0
    md = out.read_text()
    assert "| Repos | 20.0 | 30.0 | 10 |" in md
    assert "| Caches | 10.0 | 10.0 | 5 |" in md
    assert "**measured total** | **30.0** | **40.0**" in md
    assert "| /r | 60.0 | 30.0 | 30.0 | 40.0 |" in md
    assert md.index("Repos") < md.index("Caches")  # sorted by counted-once
    assert "`/r/cache` (2)" in md  # read errors surfaced


def test_render_notes_unsupported_clone_accounting(tmp_path):
    doc = {"version": 1, "started": 0, "finished": 1, "roots": ["/r"], "unreadable_roots": [],
           "clone_accounting": dm.UNSUPPORTED, "filesystems": {}, "paths": []}
    src = tmp_path / "m.json"
    src.write_text(json.dumps(doc))
    out = tmp_path / "o.md"
    assert dm.main(["render", str(src), "--out", str(out)]) == 0
    assert "unsupported on this platform" in out.read_text()


def test_run_subcommand_end_to_end(tmp_path):
    d = tmp_path / "w"
    d.mkdir()
    (d / "f").write_bytes(os.urandom(MIB))
    out = tmp_path / "report.md"
    r = subprocess.run([sys.executable, str(SCRIPTS / "goalflight_disk_manifest.py"), "run", "--root", str(d),
                        "--jobs", "1", "--out", str(out), "--tmp-dir", str(tmp_path)],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert "# Disk manifest" in out.read_text() and (tmp_path / "report.json").exists()


def test_probe_file_never_written_into_scanned_root(tmp_path, monkeypatch):
    root = tmp_path / "ro"
    root.mkdir()
    (root / "f").write_bytes(b"x" * 4096)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    probed = []
    real = dm.clone_accounting_available
    monkeypatch.setattr(dm, "clone_accounting_available", lambda d: (probed.append(d), real(d))[1])
    root.chmod(0o555)  # a read-only root must still be measurable
    try:
        out = tmp_path / "m.json"
        assert dm.main(["measure", "--root", str(root), "--jobs", "1", "--out", str(out),
                        "--tmp-dir", str(scratch)]) == 0
        assert sorted(os.listdir(root)) == ["f"]
    finally:
        root.chmod(0o755)
    assert probed == [str(scratch)]


def test_probe_defaults_to_system_temp_not_root(tmp_path, monkeypatch):
    root = tmp_path / "w"
    root.mkdir()
    (root / "f").write_bytes(b"x")
    probed = []
    monkeypatch.setattr(dm, "clone_accounting_available", lambda d: (probed.append(d), False)[1])
    assert dm.main(["measure", "--root", str(root), "--jobs", "1", "--out", str(tmp_path / "m.json")]) == 0
    assert probed == [tempfile.gettempdir()]


def test_probe_on_other_filesystem_is_unknown_not_unsupported(tmp_path, monkeypatch):
    root = tmp_path / "w"
    root.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    monkeypatch.setattr(dm, "IS_DARWIN", True)
    monkeypatch.setattr(dm, "clone_accounting_available", lambda d: True)
    monkeypatch.setattr(dm, "_dev", lambda p: 1 if p == str(scratch) else 2)
    assert dm.clone_accounting_state(str(scratch), [str(root)]) == dm.UNKNOWN
    monkeypatch.setattr(dm, "_dev", lambda p: 1)
    assert dm.clone_accounting_state(str(scratch), [str(root)]) == "apfs"
    monkeypatch.setattr(dm, "clone_accounting_available", lambda d: False)
    assert dm.clone_accounting_state(str(scratch), [str(root)]) == dm.UNSUPPORTED


def test_bad_category_regex_is_clean_error_naming_rule(tmp_path, capsys):
    rules = tmp_path / "r.json"
    rules.write_text(json.dumps([{"name": "fine", "prefix": "/x"}, {"name": "broken", "regex": "(unclosed"}]))
    m = tmp_path / "m.json"
    m.write_text(json.dumps({"roots": [], "paths": [], "started": 0, "finished": 0}))
    rc = dm.main(["render", str(m), "--out", str(tmp_path / "o.md"), "--categories", str(rules)])
    err = capsys.readouterr().err
    assert rc == 2 and "category rule 1" in err and "broken" in err


def test_run_validates_rules_before_walking(tmp_path, capsys):
    rules = tmp_path / "r.json"
    rules.write_text(json.dumps([{"name": "broken", "regex": "["}]))
    root = tmp_path / "w"
    root.mkdir()
    rc = dm.main(["run", "--root", str(root), "--out", str(tmp_path / "o.md"), "--categories", str(rules)])
    assert rc == 2 and not (tmp_path / "o.json").exists()


# ---- shared-parent guard -----------------------------------------------------

def _no_ambient_shared(monkeypatch, tmp_path):
    """Isolate each guard branch: HOME elsewhere, temp dirs elsewhere."""
    monkeypatch.setenv("HOME", "/nonexistent-gf-home")
    monkeypatch.setattr(dm, "_user_temp_dirs", lambda: [])


@pytest.mark.parametrize("path", ["/", "/tmp", "/private/tmp", "/var/folders", "/private/var/folders", "/private",
                                  "/private/var", "/Volumes", "/System/Volumes/Data",
                                  "/TMP", "/Private/Tmp", "/PRIVATE/VAR/FOLDERS", "/system/volumes/DATA"])
def test_shared_parent_fixed_paths_refused(path, tmp_path, monkeypatch):
    if not os.path.isdir(path):
        pytest.skip(f"{path} absent")
    _no_ambient_shared(monkeypatch, tmp_path)
    with pytest.raises(ValueError, match="--allow-broad-root"):
        dm.check_shared_parent(path)
    assert dm.check_shared_parent(path, allow_broad=True) == os.path.realpath(path)


def test_case_variant_of_users_refused(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    if not os.path.isdir("/users"):
        pytest.skip("no case-insensitive /Users")
    monkeypatch.setenv("HOME", "/Users/nobody-gf")
    with pytest.raises(ValueError, match="ancestor"):
        dm.check_shared_parent("/users")


def test_case_variant_of_home_and_its_ancestor_refused(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    home = tmp_path / "users" / "me"
    home.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    up = tmp_path / "USERS"
    if not up.exists():
        pytest.skip("case-sensitive filesystem")
    with pytest.raises(ValueError, match="home directory itself"):
        dm.check_shared_parent(str(up / "ME"))
    with pytest.raises(ValueError, match="ancestor"):
        dm.check_shared_parent(str(up))


def test_ancestor_of_user_temp_dir_refused(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    ut = tmp_path / "a" / "b" / "T"
    (ut / "job").mkdir(parents=True)
    monkeypatch.setattr(dm, "_user_temp_dirs", lambda: [str(ut)])
    with pytest.raises(ValueError, match="user temp"):
        dm.check_shared_parent(str(tmp_path / "a"))
    with pytest.raises(ValueError, match="user temp"):
        dm.check_shared_parent(str(tmp_path / "a" / "b"))
    assert dm.check_shared_parent(str(ut / "job")) == str(ut / "job")


def test_device_boundary_is_a_mount_point_even_if_ismount_says_no(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    d = tmp_path / "vol"
    d.mkdir()
    monkeypatch.setattr(dm.os.path, "ismount", lambda p: False)
    monkeypatch.setattr(dm, "_dev", lambda p: 99 if p == str(d) else 1)
    with pytest.raises(ValueError, match="mount point"):
        dm.check_shared_parent(str(d))


def test_tmp_dir_case_variant_of_scanned_root_refused(tmp_path, capsys):
    root = tmp_path / "w"
    (root / "scratch").mkdir(parents=True)
    variant = tmp_path / "W" / "scratch"
    if not variant.exists():
        pytest.skip("case-sensitive filesystem")
    rc = dm.main(["measure", "--root", str(root), "--jobs", "1", "--out", str(tmp_path / "m.json"),
                  "--tmp-dir", str(variant)])
    assert rc == 2 and "inside scanned root" in capsys.readouterr().err


def test_shared_parent_home_and_ancestors_refused_children_allowed(tmp_path, monkeypatch):
    monkeypatch.setattr(dm, "_user_temp_dirs", lambda: [])
    home = tmp_path / "users" / "me"
    (home / "Repos").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    with pytest.raises(ValueError, match="home directory"):
        dm.check_shared_parent(str(home))
    with pytest.raises(ValueError, match="ancestor"):
        dm.check_shared_parent(str(tmp_path / "users"))
    assert dm.check_shared_parent(str(home / "Repos")) == str(home / "Repos")


def test_shared_parent_user_temp_dir_refused_children_allowed(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "somebody"))
    ut = tmp_path / "usertmp"
    (ut / "job").mkdir(parents=True)
    monkeypatch.setattr(dm, "_user_temp_dirs", lambda: [str(ut)])
    with pytest.raises(ValueError, match="temp"):
        dm.check_shared_parent(str(ut))
    assert dm.check_shared_parent(str(ut / "job")) == str(ut / "job")


def test_shared_parent_symlink_to_shared_parent_refused(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    link = tmp_path / "lnk"
    link.symlink_to("/")
    with pytest.raises(ValueError, match="filesystem root"):
        dm.check_shared_parent(str(link))


def test_shared_parent_mount_point_refused(tmp_path, monkeypatch):
    _no_ambient_shared(monkeypatch, tmp_path)
    d = tmp_path / "vol"
    d.mkdir()
    monkeypatch.setattr(dm.os.path, "ismount", lambda p: p == str(d))
    with pytest.raises(ValueError, match="mount point"):
        dm.check_shared_parent(str(d))


def test_measure_refuses_shared_parent_root_before_walking(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("HOME", str(tmp_path))  # the root IS home
    walked = []
    monkeypatch.setattr(dm, "measure_task", lambda t: walked.append(t))
    out = tmp_path / "m.json"
    rc = dm.main(["measure", "--root", str(tmp_path), "--jobs", "1", "--out", str(out)])
    assert rc == 2 and not walked and not out.exists()
    assert "--allow-broad-root" in capsys.readouterr().err


def test_measure_allow_broad_root_lets_it_through(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / "f").write_bytes(b"x")
    scratch = tmp_path.parent / (tmp_path.name + "-scratch")
    scratch.mkdir()
    assert dm.main(["measure", "--root", str(tmp_path), "--allow-broad-root", "--jobs", "1",
                    "--out", str(tmp_path.parent / "o.json"), "--tmp-dir", str(scratch)]) == 0


def test_tmp_dir_inside_scanned_root_refused(tmp_path, capsys):
    root = tmp_path / "w"
    scratch = root / "scratch"
    scratch.mkdir(parents=True)
    out = tmp_path / "m.json"
    rc = dm.main(["measure", "--root", str(root), "--jobs", "1", "--out", str(out), "--tmp-dir", str(scratch)])
    assert rc == 2 and "inside scanned root" in capsys.readouterr().err
    assert os.listdir(scratch) == [] and not out.exists()


def test_tmpdir_env_inside_scanned_root_refused(tmp_path, monkeypatch, capsys):
    root = tmp_path / "w"
    scratch = root / "scratch"
    scratch.mkdir(parents=True)
    monkeypatch.setenv("TMPDIR", str(scratch))
    monkeypatch.setattr(tempfile, "tempdir", None)  # gettempdir() caches; force a re-read of TMPDIR
    monkeypatch.setattr(dm, "_user_temp_dirs", lambda: [])  # isolate: reach the containment check, not the shared-parent one
    out = tmp_path / "m.json"
    rc = dm.main(["measure", "--root", str(root), "--jobs", "1", "--out", str(out)])
    assert rc == 2 and "inside scanned root" in capsys.readouterr().err
    assert os.listdir(scratch) == [] and not out.exists()
