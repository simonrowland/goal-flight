"""Sandboxed seats must resolve home from HOME, not pwd."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"


def _run_probe(code: str, *, home: str | None, state_dir: Path) -> subprocess.CompletedProcess[str]:
    import os

    env = os.environ.copy()
    if home is None:
        env.pop("HOME", None)
    else:
        env["HOME"] = home
    env.pop("USERPROFILE", None)
    env["GOALFLIGHT_STATE_DIR"] = str(state_dir)
    return subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
        check=False,
    )


def test_codex_sandbox_import_uses_home_when_pwd_fails(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    code = textwrap.dedent(
        f"""
        import os
        import sys
        from pathlib import Path
        sys.path.insert(0, {str(SCRIPTS)!r})
        import pwd
        def _fail(uid):
            raise KeyError(f"getpwuid(): uid not found: {{uid}}")
        pwd.getpwuid = _fail
        import goalflight_codex_sandbox as mod
        assert mod.codex_plugins_off_args() == ["-c", "features.plugins=false"]
        cache = mod.shared_worker_uv_cache_dir()
        expected = (Path(os.environ["HOME"]) / ".cache" / "uv").resolve()
        assert cache.resolve() == expected, (cache, expected)
        assert mod._real_user_home().resolve() == Path(os.environ["HOME"]).resolve()
        print("OK")
        """
    )
    result = _run_probe(code, home=str(home), state_dir=tmp_path / "state")
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "OK" in result.stdout
    assert "getpwuid" not in result.stderr


def test_review_job_bootstrap_uses_home_when_pwd_fails(
    tmp_path: Path,
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    code = textwrap.dedent(
        f"""
        import sys
        sys.path.insert(0, {str(SCRIPTS)!r})
        import pwd
        def _fail(uid):
            raise KeyError(f"getpwuid(): uid not found: {{uid}}")
        pwd.getpwuid = _fail
        import goalflight_review_job
        import goalflight_codex_sandbox as mod
        assert mod.codex_plugins_off_args() == ["-c", "features.plugins=false"]
        print("OK")
        """
    )
    result = _run_probe(code, home=str(home), state_dir=tmp_path / "state")
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "OK" in result.stdout


def test_home_resolution_gives_clear_error_when_no_source(
    tmp_path: Path,
) -> None:
    code = textwrap.dedent(
        f"""
        import sys
        sys.path.insert(0, {str(SCRIPTS)!r})
        import pwd
        def _fail(uid):
            raise KeyError(f"getpwuid(): uid not found: {{uid}}")
        pwd.getpwuid = _fail
        import goalflight_codex_sandbox as mod
        # Import and the non-home helper must still succeed.
        assert mod.codex_plugins_off_args() == ["-c", "features.plugins=false"]
        try:
            mod.shared_worker_uv_cache_dir()
        except RuntimeError as exc:
            assert "set HOME" in str(exc), str(exc)
            print("CLEAR_OK")
        except KeyError as exc:
            print(f"RAW_KEYERROR: {{exc}}")
            sys.exit(5)
        else:
            print("UNEXPECTED_SUCCESS")
            sys.exit(6)
        """
    )
    result = _run_probe(code, home=None, state_dir=tmp_path / "state")
    # On the base commit this probe fails at import with an uncaught KeyError
    # (exit 1) before shared_worker_uv_cache_dir is reached.
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "CLEAR_OK" in result.stdout


def test_passwd_home_wins_over_different_home(
    tmp_path: Path,
) -> None:
    seat_home = tmp_path / "seat-home"
    seat_home.mkdir()
    passwd_home = tmp_path / "passwd-home"
    passwd_home.mkdir()
    code = textwrap.dedent(
        f"""
        import os
        import sys
        from pathlib import Path
        from types import SimpleNamespace
        sys.path.insert(0, {str(SCRIPTS)!r})
        import pwd
        pwd.getpwuid = lambda uid: SimpleNamespace(pw_dir={str(passwd_home)!r})
        import goalflight_codex_sandbox as mod
        assert mod._real_user_home().resolve() == Path({str(passwd_home)!r}).resolve()
        expected = (Path({str(passwd_home)!r}) / ".cache" / "uv").resolve()
        assert mod.shared_worker_uv_cache_dir().resolve() == expected
        print("OK")
        """
    )
    result = _run_probe(code, home=str(seat_home), state_dir=tmp_path / "state")
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "OK" in result.stdout
