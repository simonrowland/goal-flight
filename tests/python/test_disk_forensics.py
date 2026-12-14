"""Disk forensics: growth delta math, writer attribution, trap thresholds, root safety."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import goalflight_disk_forensics as df  # noqa: E402

GIB = 2 ** 30
MIB = 2 ** 20


@pytest.fixture(autouse=True)
def _state_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))


# ---- growth ---------------------------------------------------------------

def test_growth_delta_math_with_fake_measurements():
    roots = ["/r"]
    before = {"/r/a/x/f1": (100, 100), "/r/a/x/f2": (50, 50), "/r/b/f3": (40, 0), "/r/gone/f": (30, 30)}
    after = {"/r/a/x/f1": (160, 160),            # grew 60/60
             "/r/a/x/f2": (50, 50),               # unchanged
             "/r/a/y/new": (10, 10),              # new file, full size
             "/r/b/f3": (400, 0)}                 # re-cloned: alloc up, private flat
    d = df.growth_delta(before, after, roots, depth=2)
    assert d["/r/a/x"] == {"private": 60, "alloc": 60}
    assert d["/r/a/y"] == {"private": 10, "alloc": 10}
    assert d["/r/b"] == {"private": 0, "alloc": 360}
    assert d["/r/gone"] == {"private": -30, "alloc": -30}  # deleted file subtracts


def test_group_key_depth_and_files_in_root():
    assert df.group_key("/r/a/b/c/f", ["/r"], 2) == "/r/a/b"
    assert df.group_key("/r/a/b/c/f", ["/r"], 1) == "/r/a"
    assert df.group_key("/r/f", ["/r"], 3) == "/r"
    assert df.group_key("/r/a/f", ["/r", "/r/a"], 2) == "/r/a"  # longest root wins


def test_snapshot_reuses_unchanged_and_sees_growth(tmp_path):
    d = tmp_path / "w"
    d.mkdir()
    f = d / "f"
    f.write_bytes(os.urandom(MIB))
    a = df.snapshot([str(d)])
    b0 = df.snapshot([str(d)], prev=a)
    assert b0[str(f)] == a[str(f)]
    with open(f, "ab") as fh:
        fh.write(os.urandom(2 * MIB))
    (d / "g").write_bytes(os.urandom(MIB))
    b = df.snapshot([str(d)], prev=a)
    delta = df.growth_delta({k: v[:2] for k, v in a.items()}, {k: v[:2] for k, v in b.items()}, [str(d)], 2)
    assert abs(delta[str(d)]["alloc"] - 3 * MIB) < 64 * 1024


def test_growth_cli_json(tmp_path):
    d = tmp_path / "w"
    d.mkdir()
    (d / "f").write_bytes(b"x")
    r = subprocess.run([sys.executable, str(SCRIPTS / "goalflight_disk_forensics.py"), "growth", "--root", str(d),
                        "--interval", "0", "--json"], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert "groups" in json.loads(r.stdout)


# ---- root safety ----------------------------------------------------------

def test_broad_roots_refused(tmp_path):
    with pytest.raises(ValueError, match="filesystem root"):
        df.check_scan_root("/")
    with pytest.raises(ValueError, match="home directory"):
        df.check_scan_root("~")
    with pytest.raises(ValueError, match="mount point"):
        df.check_scan_root("/dev")  # a mount point on macOS and Linux
    with pytest.raises(ValueError, match="not a directory"):
        df.check_scan_root(str(tmp_path / "missing"))
    assert df.check_scan_root("/", allow_broad=True) == "/"
    assert df.check_scan_root(str(tmp_path)) == str(tmp_path)


def test_home_subdirectory_is_allowed(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    sub = tmp_path / "work"
    sub.mkdir()
    assert df.check_scan_root(str(sub)) == str(sub)
    with pytest.raises(ValueError):
        df.check_scan_root(str(tmp_path))


def test_trap_cli_refuses_broad_root(tmp_path):
    r = subprocess.run([sys.executable, str(SCRIPTS / "goalflight_disk_forensics.py"), "trap",
                        "--out-dir", str(tmp_path / "o"), "--root", "/", "--max-events", "1"],
                       capture_output=True, text=True, timeout=30)
    assert r.returncode == 2 and "refusing" in r.stderr
    assert not (tmp_path / "o").exists()


# ---- writers --------------------------------------------------------------

def test_attribution_credits_nearest_non_shell_ancestor():
    table = {10: (1, "/Applications/App"), 11: (10, "/bin/zsh -c run"), 12: (11, "bash build.sh"),
             13: (12, "/usr/bin/cp big big2"), 14: (11, "-zsh"), 20: (1, "/bin/bash")}
    shells = df.DEFAULT_SHELLS.split(",")
    out = df.attribute_writes({13: 500, 12: 30, 14: 5, 20: 7, 99: 0}, table, shells)
    assert out[13]["bytes"] == 500                 # non-shell process credits itself
    assert out[10]["bytes"] == 35                  # shells 12 and 14 climb to 10
    assert 20 in out and out[20]["bytes"] == 7     # all-shell chain credits the topmost
    assert 99 not in out                           # zero delta dropped
    assert out[10]["members"]["bash build.sh"] == 30


def test_sample_writers_baselines_new_processes_at_zero():
    seq = iter([{1: 100, 2: 1000}, {1: 160, 2: 1000, 3: 50}])
    clock_t = iter([0, 0, 10, 10, 20])
    deltas, _ = df.sample_writers(10, 1, read_writes=lambda: next(seq), read_table=lambda: {1: (0, "a")},
                                  sleep=lambda s: None, clock=lambda: next(clock_t))
    assert deltas == {1: 60, 2: 0, 3: 50}


def test_writers_unsupported_off_macos(monkeypatch, capsys):
    monkeypatch.setattr(df, "IS_DARWIN", False)
    rc = df.main(["writers", "--duration", "0"])
    assert rc == 0 and "unsupported on this platform" in capsys.readouterr().out


@pytest.mark.skipif(sys.platform != "darwin", reason="libproc is macOS-only")
def test_read_disk_writes_sees_self():
    w = df.read_disk_writes()
    assert os.getpid() in w


# ---- trap -----------------------------------------------------------------

def test_trap_state_drop_within_window_and_floor():
    s = df.TrapState(drop_bytes=2 * GIB, window=60, floor_bytes=5 * GIB, cooldown=100)
    assert s.feed(0, 100 * GIB) is None
    assert s.feed(15, 99 * GIB) is None                 # only 1 GiB
    assert "drop 3.00 GiB" in s.feed(30, 97 * GIB)       # 100 -> 97 inside window
    assert s.feed(45, 97 * GIB) is None                  # window reset: reported once
    # slow decline never trips: each step is old before the next
    s2 = df.TrapState(2 * GIB, 30, 0)
    for i, t in enumerate(range(0, 300, 20)):
        assert s2.feed(t, 100 * GIB - i * GIB) is None   # 1 GiB per 20 s, window 30 s
    # floor
    s3 = df.TrapState(0, 60, 5 * GIB, cooldown=100)
    assert s3.feed(0, 6 * GIB) is None
    assert "below floor" in s3.feed(15, 4 * GIB)
    assert s3.feed(30, 3 * GIB) is None                  # cooldown
    assert "below floor" in s3.feed(130, 3 * GIB)


def test_run_trap_with_injected_samples(tmp_path):
    samples = iter([50 * GIB, 50 * GIB, 47 * GIB, 47 * GIB, 40 * GIB])
    now = [0.0]

    def clock():
        return now[0]

    def sleep(s):
        now[0] += s

    calls = []

    def snap(reason, prev, cur, args, roots):
        calls.append((reason, prev, cur))
        return f"{reason}\n"

    args = SimpleNamespace(out_dir=str(tmp_path / "out"), path="/", drop_gib=2.0, window=60.0, floor_gib=0.0,
                           interval=15.0, max_events=2, json=False)
    files = df.run_trap(args, [], free_fn=lambda: next(samples), clock=clock, sleep=sleep, snapshot_fn=snap)
    assert len(files) == 2 and all(os.path.exists(f) for f in files)
    assert calls[0][1:] == (50 * GIB, 47 * GIB) and calls[1][1:] == (47 * GIB, 40 * GIB)


def test_snapshot_text_labels_mtime_section_and_scans_only_given_roots(tmp_path):
    root = tmp_path / "scan"
    root.mkdir()
    (root / "big").write_bytes(b"\0" * (2 * MIB))
    (root / "small").write_bytes(b"x")
    other = tmp_path / "other"
    other.mkdir()
    (other / "big").write_bytes(b"\0" * (2 * MIB))
    args = SimpleNamespace(writer_window=0.0, min_size_mb=1, recent_min=3.0)
    text = df.build_snapshot_text("test", 10 * GIB, 8 * GIB, args, [str(root)])
    assert "recently modified (mtime) — may include refreshed, not new, data" in text
    assert str(root / "big") in text and str(other / "big") not in text and str(root / "small") not in text
    none = df.build_snapshot_text("test", 1, 1, args, [])
    assert "no --root given; skipped" in none


def test_find_recent_large_respects_age_and_symlinks(tmp_path):
    (tmp_path / "old").write_bytes(b"\0" * (2 * MIB))
    os.utime(tmp_path / "old", (1, 1))
    (tmp_path / "new").write_bytes(b"\0" * (2 * MIB))
    (tmp_path / "ln").symlink_to(tmp_path / "new")
    hits = df.find_recent_large([str(tmp_path)], 3, MIB)
    assert [p for _, p in hits] == [str(tmp_path / "new")]


def test_parse_etime_and_recent_processes():
    assert df.parse_etime("00:05") == 5 and df.parse_etime("01:30") == 90
    assert df.parse_etime("1-02:00:00") == 93600 and df.parse_etime("zz") is None
    ps = "  PID  PPID ELAPSED COMMAND\n  5 1 00:10 worker --go\n  6 1 05:00 old\n  7 1 00:01 sleep 15\n"
    out = df.recent_processes(120, ps_output=ps)
    assert len(out) == 1 and "worker --go" in out[0]


# ---- hardening ------------------------------------------------------------

def test_snapshot_files_are_private_and_dir_is_0700(tmp_path):
    old = os.umask(0)  # prove the mode comes from the code, not from a restrictive umask
    try:
        samples = iter([50 * GIB, 40 * GIB])
        now = [0.0]
        args = SimpleNamespace(out_dir=str(tmp_path / "out"), path="/", drop_gib=2.0, window=60.0, floor_gib=0.0,
                               interval=15.0, max_events=1, json=False)
        files = df.run_trap(args, [], free_fn=lambda: next(samples), clock=lambda: now[0],
                            sleep=lambda s: now.__setitem__(0, now[0] + s), snapshot_fn=lambda *a: "x\n")
    finally:
        os.umask(old)
    assert len(files) == 1
    assert os.stat(files[0]).st_mode & 0o777 == 0o600
    assert os.stat(tmp_path / "out").st_mode & 0o777 == 0o700


@pytest.mark.parametrize("raw,secret", [
    ("deploy --token abc123 --verbose", "abc123"),
    ("deploy --token=abc123", "abc123"),
    ("tool --password 'hunter two' --x", "hunter"),
    ("tool --api-key=zzz999", "zzz999"),
    ("env API_KEY=sk-live-1 AWS_SECRET_ACCESS_KEY=s3cr3t run", "sk-live-1"),
    ("env MY_PASSWORD=pw1 run", "pw1"),
    ("curl -H Authorization: Bearer tok_abc https://x.invalid", "tok_abc"),
])
def test_redact_command_hides_secrets(raw, secret):
    out = df.redact_command(raw)
    assert secret not in out and "<redacted>" in out


def test_redact_command_keeps_innocent_text():
    cmd = "python3 build.py --verbose --out /tmp/x KEEP=1"
    assert df.redact_command(cmd) == cmd


def test_recent_processes_and_table_redact_secrets(monkeypatch):
    ps = "  PID  PPID ELAPSED COMMAND\n  5 1 00:10 worker --token abc123 --go\n"
    out = df.recent_processes(120, ps_output=ps)
    assert "abc123" not in out[0] and "<redacted>" in out[0] and "--go" in out[0]
    fake = SimpleNamespace(stdout="  5 1 worker --password hunter2\n")
    monkeypatch.setattr(df.subprocess, "run", lambda *a, **k: fake)
    table = df.read_process_table()
    assert "hunter2" not in table[5][1] and "<redacted>" in table[5][1]


def test_check_scan_root_returns_resolved_target(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    assert df.check_scan_root(str(link)) == str(real.resolve())
    assert df.check_scan_root(str(link), allow_broad=True) == str(real.resolve())


# ---- shared-parent guard applies to every root ------------------------------

@pytest.mark.parametrize("path", ["/tmp", "/private/tmp", "/private/var/folders"])
def test_shared_temp_roots_refused(path):
    if not os.path.isdir(path):
        pytest.skip(f"{path} absent")
    with pytest.raises(ValueError, match="--allow-broad-root"):
        df.check_scan_root(path)


def test_ancestor_of_home_refused(tmp_path, monkeypatch):
    home = tmp_path / "users" / "me"
    home.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    with pytest.raises(ValueError, match="ancestor"):
        df.check_scan_root(str(tmp_path / "users"))


def test_growth_and_trap_refuse_any_shared_root_in_the_list(tmp_path, monkeypatch, capsys):
    ok = tmp_path / "ok"
    ok.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(df, "snapshot", lambda *a, **k: pytest.fail("walked a shared parent"))
    monkeypatch.setattr(df, "run_trap", lambda *a, **k: pytest.fail("trapped on a shared parent"))
    assert df.main(["growth", "--root", str(ok), "--root", str(home), "--interval", "0"]) == 2
    assert df.main(["trap", "--out-dir", str(tmp_path / "o"), "--root", str(ok), "--root", str(home)]) == 2
    assert "--allow-broad-root" in capsys.readouterr().err


def test_growth_help_states_memory_grows_with_file_count(capsys):
    with pytest.raises(SystemExit):
        df.main(["growth", "--help"])
    assert "Memory grows with file count" in " ".join(capsys.readouterr().out.split())
