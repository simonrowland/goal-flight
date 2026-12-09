"""Measure awake time between retention sweeps."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from collections.abc import Iterable, Mapping

import goalflight_compat


_LEGACY_STATE_FILENAME = "awake-home-retention.json"
_NAMESPACE_RE = re.compile(r"[a-z0-9][a-z0-9-]*\Z")
_WALL_DELTA_TOLERANCE_SECONDS = 60.0
# The boot-session UUID is stable for this process; per-home samples only need fresh uptime.
_BOOT_SESSION_UUID_CACHE: str | None = None
_LEGACY_STATE_CACHE: dict[Path, tuple[tuple[int, int, int, int], dict | None]] = {}


def _namespace_paths(state_dir: Path, namespace: str) -> tuple[Path, Path]:
    if not isinstance(namespace, str) or not _NAMESPACE_RE.fullmatch(namespace):
        raise ValueError("awake-age namespace must contain lowercase letters, digits, or hyphens")
    stem = f"awake-home-retention.{namespace}"
    return state_dir / f"{stem}.json", state_dir / f"{stem}.lock"


def _namespace_state_dir(namespace: str) -> Path:
    configured = os.environ.get("GOALFLIGHT_STATE_DIR", "").strip()
    if namespace == "dispatch-homes" and not configured:
        return Path.home() / ".goal-flight"
    return goalflight_compat.resolve_state_dir()


def _read_namespace_state(state_dir: Path, namespace: str, state_path: Path) -> dict | None:
    state = _read_state(state_path)
    if state is not None or namespace != "dispatch-homes" or state_path.exists():
        return state
    legacy_state_dir = goalflight_compat.resolve_state_dir()
    if legacy_state_dir != state_dir:
        previous_path, _lock_path = _namespace_paths(legacy_state_dir, namespace)
        if previous_path.exists():
            return _read_state(previous_path)
    legacy_path = state_dir / _LEGACY_STATE_FILENAME
    if legacy_path.exists():
        return _read_state(legacy_path)
    if legacy_state_dir != state_dir:
        return _read_state(legacy_state_dir / _LEGACY_STATE_FILENAME)
    return None


def _legacy_namespace_state_paths(
    state_dir: Path, namespace: str, state_path: Path,
) -> list[Path]:
    if namespace != "dispatch-homes":
        return []
    legacy_state_dir = goalflight_compat.resolve_state_dir()
    candidates = []
    if legacy_state_dir != state_dir:
        previous_path, _lock_path = _namespace_paths(legacy_state_dir, namespace)
        candidates.append(previous_path)
    candidates.append(state_dir / _LEGACY_STATE_FILENAME)
    if legacy_state_dir != state_dir:
        candidates.append(legacy_state_dir / _LEGACY_STATE_FILENAME)
    existing = []
    for candidate in dict.fromkeys(candidates):
        if candidate == state_path:
            continue
        try:
            candidate.lstat()
            existing.append(candidate)
        except FileNotFoundError:
            continue
        except OSError:
            existing.append(candidate)
    return existing


def _dispatch_home_records_dir(state_dir: Path) -> Path:
    state_path, _lock_path = _namespace_paths(state_dir, "dispatch-homes")
    return state_path.with_name(f"{state_path.stem}.records")


def _dispatch_home_record_path(state_dir: Path, home_id: str) -> Path:
    if not isinstance(home_id, str) or not home_id:
        raise ValueError("dispatch-home id must be a non-empty string")
    # Hex encoding keeps dots and every other id character inside one filename.
    encoded_id = home_id.encode("utf-8", "surrogatepass").hex()
    return _dispatch_home_records_dir(state_dir) / f"{encoded_id}.json"


def _dispatch_home_initialized_path(state_dir: Path) -> Path:
    return _dispatch_home_records_dir(state_dir) / ".initialized"


def _archive_path(path: Path, suffix: str) -> Path:
    base = path.with_name(path.name + suffix)
    archive = base
    index = 1
    while archive.exists() or archive.is_symlink():
        archive = path.with_name(f"{base.name}.{index}")
        index += 1
    os.rename(path, archive)
    return archive


def _write_dispatch_home_records(records_dir: Path, state: dict) -> None:
    for home_id, old_entry in state["homes"].items():
        entry = dict(old_entry)
        entry.setdefault("sample_boot_uuid", state["boot_uuid"])
        entry.setdefault("sample_uptime_raw", state["uptime_raw"])
        entry.setdefault("sample_wall_time", state["wall_time"])
        record = {
            "boot_uuid": state["boot_uuid"],
            "uptime_raw": state["uptime_raw"],
            "wall_time": state["wall_time"],
            "hostname": state["hostname"],
            "uid": state["uid"],
            "homes": {home_id: entry},
        }
        _write_state(_dispatch_home_record_path(records_dir.parent, home_id), record)


def _mark_dispatch_home_store_initialized(records_dir: Path) -> None:
    records_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    # An empty primary store must suppress stale legacy entries after a forget.
    _dispatch_home_initialized_path(records_dir.parent).touch(mode=0o600, exist_ok=True)


def _migrate_dispatch_home_state(state_dir: Path, state_path: Path) -> bool | None:
    """Move a legacy namespace snapshot into per-home records under its lock.

    Return False when migration failed, None when the source was corrupt, and
    True after a valid snapshot was copied and archived.
    """
    state = _read_state(state_path)
    records_dir = _dispatch_home_records_dir(state_dir)
    try:
        if state is None:
            if records_dir.exists():
                _archive_path(records_dir, ".corrupt")
            records_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            _mark_dispatch_home_store_initialized(records_dir)
            _archive_path(state_path, ".migrated")
            return None
        _write_dispatch_home_records(records_dir, state)
        _mark_dispatch_home_store_initialized(records_dir)
        _archive_path(state_path, ".migrated")
        return True
    except (OSError, UnicodeError, ValueError):
        return False


def _read_legacy_state(path: Path) -> dict | None:
    try:
        info = path.stat()
        signature = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
    except OSError:
        return _read_state(path)
    cached = _LEGACY_STATE_CACHE.get(path)
    if cached is not None and cached[0] == signature:
        return cached[1]
    state = _read_state(path)
    _LEGACY_STATE_CACHE[path] = (signature, state)
    return state


def _bootstrap_dispatch_home_records(
    state_dir: Path, state: dict,
) -> bool:
    records_dir = _dispatch_home_records_dir(state_dir)
    try:
        _write_dispatch_home_records(records_dir, state)
        _mark_dispatch_home_store_initialized(records_dir)
        return True
    except (OSError, UnicodeError, ValueError):
        return False


def _sweep_dispatch_home_awake_ages(
    state_dir: Path,
    state_path: Path,
    home_keys: Mapping[str, str],
    existing_ids: list[str],
    home_identities: Mapping[str, Mapping[str, int]] | None,
    *,
    boot_uuid: str,
    uptime_raw: float,
    wall_time: float,
    hostname: str,
    uid: int,
    persist: bool,
    preserve_unlisted: bool,
    unknown: dict[str, float | None],
) -> dict[str, float | None]:
    records_dir = _dispatch_home_records_dir(state_dir)
    primary_present = state_path.exists()
    primary_state = None
    state_corrupt = False
    if persist and primary_present:
        migrated = _migrate_dispatch_home_state(state_dir, state_path)
        if migrated is False:
            return unknown
        state_corrupt = migrated is None
        primary_present = False
    elif primary_present:
        primary_state = _read_state(state_path)
        state_corrupt = primary_state is None

    legacy_paths = _legacy_namespace_state_paths(
        state_dir, "dispatch-homes", state_path,
    )
    legacy_states = [_read_legacy_state(path) for path in legacy_paths]
    legacy_present = bool(legacy_paths)
    legacy_corrupt = any(state is None for state in legacy_states)
    legacies = [state for state in legacy_states if state is not None]
    if persist and legacy_corrupt:
        # A corrupt legacy file invalidates the whole namespace, not just this home.
        try:
            if records_dir.exists() or records_dir.is_symlink():
                _archive_path(records_dir, ".corrupt")
            _mark_dispatch_home_store_initialized(records_dir)
            for legacy_path, legacy_state in zip(legacy_paths, legacy_states):
                if legacy_state is None:
                    _archive_path(legacy_path, ".corrupt")
        except OSError:
            return unknown
    initialized_path = _dispatch_home_initialized_path(state_dir)
    initialized = initialized_path.exists()

    if persist and not primary_present and not initialized:
        if legacy_present and not legacy_corrupt and legacies:
            if not _bootstrap_dispatch_home_records(state_dir, legacies[0]):
                return unknown
        else:
            try:
                _mark_dispatch_home_store_initialized(records_dir)
            except OSError:
                return unknown
        initialized = True

    clamp_legacies = [
        state for state in legacies
        if state["boot_uuid"] == boot_uuid
        and state["hostname"] == hostname
        and state["uid"] == uid
    ]
    ages: dict[str, float | None] = {}
    expected_records = {
        home_id.encode("utf-8", "surrogatepass").hex() + ".json"
        for home_id in existing_ids
    }

    for home_id in existing_ids:
        try:
            record_path = _dispatch_home_record_path(state_dir, home_id)
        except (UnicodeError, ValueError):
            ages[home_id] = None
            continue

        if primary_present:
            previous = primary_state
            entry_state_corrupt = state_corrupt
        elif record_path.exists():
            previous = _read_state(record_path)
            entry_state_corrupt = previous is None
        elif not initialized and not legacy_corrupt and legacies:
            previous = legacies[0]
            entry_state_corrupt = state_corrupt
        else:
            previous = None
            entry_state_corrupt = state_corrupt or (legacy_present and legacy_corrupt)

        if previous is not None and (
            previous["hostname"] != hostname or previous["uid"] != uid
        ):
            previous = None
        previous_homes = (
            previous["homes"]
            if previous is not None and not entry_state_corrupt and not legacy_corrupt
            else {}
        )
        identity = (home_identities or {}).get(home_id)
        if not isinstance(identity, Mapping) or not _valid_home_identity(identity):
            ages[home_id] = None
            if persist and not preserve_unlisted:
                try:
                    record_path.unlink(missing_ok=True)
                except OSError:
                    ages[home_id] = None
            continue

        identity_fields = ("st_dev", "st_ino", "newest_mtime_ns")
        if "target_st_dev" in identity:
            identity_fields += ("target_st_dev", "target_st_ino")
        finished_key = home_keys.get(home_id)
        has_finished_key = home_id in home_keys
        old_entry = previous_homes.get(home_id)
        identity_matches = (
            old_entry is not None
            and all(old_entry.get(field) == identity[field] for field in identity_fields)
        )
        key_matches = (
            old_entry is not None
            and "finished_key" in old_entry
            and old_entry.get("finished_key") == finished_key
        ) if has_finished_key else (
            old_entry is not None
            and "finished_key" in old_entry
            and old_entry.get("finished_key") is None
        )
        if (
            old_entry is not None and identity_matches and key_matches
            and not entry_state_corrupt and not legacy_corrupt
        ):
            age = _entry_age_at_sample(
                old_entry, previous, boot_uuid=boot_uuid,
                uptime_raw=uptime_raw, wall_time=wall_time,
            )
        else:
            age = 0.0

        for legacy in clamp_legacies:
            legacy_entry = legacy["homes"].get(home_id)
            legacy_matches = (
                legacy_entry is not None
                and all(legacy_entry.get(field) == identity[field]
                        for field in identity_fields)
                and "finished_key" in legacy_entry
                and legacy_entry.get("finished_key") == finished_key
            ) if has_finished_key else (
                legacy_entry is not None
                and all(legacy_entry.get(field) == identity[field]
                        for field in identity_fields)
                and "finished_key" in legacy_entry
                and legacy_entry.get("finished_key") is None
            )
            legacy_age = (
                _entry_age_at_sample(
                    legacy_entry, legacy, boot_uuid=boot_uuid,
                    uptime_raw=uptime_raw, wall_time=wall_time,
                ) if legacy_matches else 0.0
            )
            age = min(age, legacy_age)

        ages[home_id] = age
        if persist:
            entry = {
                "finished_key": finished_key,
                "awake_seconds": age,
                **{field: identity[field] for field in identity_fields},
                "sample_boot_uuid": boot_uuid,
                "sample_uptime_raw": uptime_raw,
                "sample_wall_time": wall_time,
            }
            try:
                _write_state(record_path, {
                    "boot_uuid": boot_uuid,
                    "uptime_raw": uptime_raw,
                    "wall_time": wall_time,
                    "hostname": hostname,
                    "uid": uid,
                    "homes": {home_id: entry},
                })
            except OSError:
                ages[home_id] = None

    if persist and not preserve_unlisted:
        try:
            for path in records_dir.glob("*.json"):
                if path.name not in expected_records:
                    path.unlink()
        except OSError:
            return {home_id: None for home_id in existing_ids}
    return ages


def _valid_home_identity(entry: Mapping[str, object]) -> bool:
    valid_base = (
        isinstance(entry.get("st_dev"), int)
        and not isinstance(entry.get("st_dev"), bool)
        and entry["st_dev"] >= 0
        and isinstance(entry.get("st_ino"), int)
        and not isinstance(entry.get("st_ino"), bool)
        and entry["st_ino"] >= 0
        and isinstance(entry.get("newest_mtime_ns"), int)
        and not isinstance(entry.get("newest_mtime_ns"), bool)
    )
    has_target_identity = (
        "target_st_dev" in entry or "target_st_ino" in entry
    )
    return valid_base and (
        not has_target_identity
        or (
            isinstance(entry.get("target_st_dev"), int)
            and not isinstance(entry.get("target_st_dev"), bool)
            and entry["target_st_dev"] >= 0
            and isinstance(entry.get("target_st_ino"), int)
            and not isinstance(entry.get("target_st_ino"), bool)
            and entry["target_st_ino"] >= 0
        )
    )


def _entry_age_at_sample(
    entry: dict, state: dict, *, boot_uuid: str, uptime_raw: float,
    wall_time: float,
) -> float:
    sample_boot = entry.get("sample_boot_uuid", state["boot_uuid"])
    sample_uptime = entry.get("sample_uptime_raw", state["uptime_raw"])
    sample_wall = entry.get("sample_wall_time", state["wall_time"])
    raw_delta = (
        uptime_raw - sample_uptime
        if boot_uuid == sample_boot and uptime_raw >= sample_uptime
        else uptime_raw
    )
    wall_delta = max(0.0, wall_time - sample_wall)
    return float(entry["awake_seconds"]) + min(
        raw_delta, wall_delta + _WALL_DELTA_TOLERANCE_SECONDS,
    )


def _clock_sample() -> tuple[str, float] | None:
    """Return the current boot identity and awake uptime, when supported."""
    global _BOOT_SESSION_UUID_CACHE
    try:
        if sys.platform == "darwin":
            clock_id = getattr(time, "CLOCK_UPTIME_RAW", None)
            if clock_id is None:
                return None
            if _BOOT_SESSION_UUID_CACHE is None:
                boot_uuid = subprocess.run(
                    ["sysctl", "-n", "kern.bootsessionuuid"],
                    check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    text=True, encoding="utf-8", timeout=5,
                ).stdout.strip()
                if boot_uuid:
                    _BOOT_SESSION_UUID_CACHE = boot_uuid
            else:
                boot_uuid = _BOOT_SESSION_UUID_CACHE
        elif sys.platform.startswith("linux"):
            clock_id = time.CLOCK_MONOTONIC
            boot_uuid = Path("/proc/sys/kernel/random/boot_id").read_text(
                encoding="ascii",
            ).strip()
        else:
            return None
        uptime_raw = time.clock_gettime(clock_id)
    except (AttributeError, OSError, subprocess.SubprocessError, TypeError, ValueError):
        return None
    if (
        not boot_uuid
        or isinstance(uptime_raw, bool)
        or not isinstance(uptime_raw, (int, float))
        or not math.isfinite(uptime_raw)
        or uptime_raw < 0
    ):
        return None
    return boot_uuid, float(uptime_raw)


def _read_state(path: Path) -> dict | None:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(state, dict) or not isinstance(state.get("boot_uuid"), str):
        return None
    uptime_raw = state.get("uptime_raw")
    wall_time = state.get("wall_time")
    hostname = state.get("hostname")
    uid = state.get("uid")
    homes = state.get("homes")
    try:
        valid_uptime = (
            not isinstance(uptime_raw, bool)
            and isinstance(uptime_raw, (int, float))
            and math.isfinite(uptime_raw)
            and uptime_raw >= 0
        )
        valid_wall_time = (
            not isinstance(wall_time, bool)
            and isinstance(wall_time, (int, float))
            and math.isfinite(wall_time)
        )
    except OverflowError:
        return None
    if (
        not state["boot_uuid"] or not valid_uptime or not valid_wall_time
        or not isinstance(hostname, str) or not hostname
        or isinstance(uid, bool) or not isinstance(uid, int) or uid < 0
        or not isinstance(homes, dict)
    ):
        return None
    normalized_homes = {}
    for home_id, entry in homes.items():
        if not isinstance(entry, dict):
            return None
        finished_key = entry.get("finished_key")
        if finished_key is not None and (
            not isinstance(finished_key, str) or not finished_key
        ):
            return None
        seconds = entry.get("awake_seconds")
        try:
            valid_age = (
                not isinstance(seconds, bool)
                and isinstance(seconds, (int, float))
                and math.isfinite(seconds)
                and seconds >= 0
            )
        except OverflowError:
            return None
        if not isinstance(home_id, str) or not home_id or not valid_age:
            return None
        normalized = dict(entry)
        normalized["awake_seconds"] = float(seconds)
        if "finished_key" in entry:
            normalized["finished_key"] = finished_key
        identity_fields = ("st_dev", "st_ino", "newest_mtime_ns")
        if not all(field in entry for field in identity_fields) or not _valid_home_identity(entry):
            for field in identity_fields:
                normalized.pop(field, None)
        sample_fields = ("sample_boot_uuid", "sample_uptime_raw", "sample_wall_time")
        if not all(field in entry for field in sample_fields):
            for field in sample_fields:
                normalized.pop(field, None)
        else:
            try:
                valid_sample = (
                    isinstance(entry["sample_boot_uuid"], str)
                    and bool(entry["sample_boot_uuid"])
                    and isinstance(entry["sample_uptime_raw"], (int, float))
                    and not isinstance(entry["sample_uptime_raw"], bool)
                    and math.isfinite(entry["sample_uptime_raw"])
                    and entry["sample_uptime_raw"] >= 0
                    and isinstance(entry["sample_wall_time"], (int, float))
                    and not isinstance(entry["sample_wall_time"], bool)
                    and math.isfinite(entry["sample_wall_time"])
                )
            except OverflowError:
                valid_sample = False
            if not valid_sample:
                for field in sample_fields:
                    normalized.pop(field, None)
        normalized_homes[home_id] = normalized
    return {
        "boot_uuid": state["boot_uuid"],
        "uptime_raw": float(uptime_raw),
        "wall_time": float(wall_time),
        "hostname": hostname,
        "uid": uid,
        "homes": normalized_homes,
    }


def _write_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=path.parent,
            prefix=".awake-home-retention-", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            json.dump(state, stream, separators=(",", ":"), sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except OSError:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def sweep_home_awake_ages(
    finished_home_keys: Mapping[str, str],
    existing_home_ids: Iterable[str],
    *,
    namespace: str,
    persist: bool = True,
    home_identities: Mapping[str, Mapping[str, int]] | None = None,
    preserve_unlisted: bool = False,
) -> dict[str, float | None]:
    """Advance and return awake ages for finished homes still present on disk.

    The boot UUID makes raw uptime differences comparable only within one boot.
    CLOCK_UPTIME_RAW on macOS and CLOCK_MONOTONIC on Linux do not follow wall
    clock corrections, and both exclude suspended time. Each counter belongs
    to a home and the terminal attempt key, so a resumed attempt starts at zero.
    A valid sweep adds at most wall-clock elapsed time plus a small tolerance;
    a reboot uses current uptime as its candidate delta, subject to that cap.
    Powered-off time adds zero. Homes absent from disk are dropped, while an
    on-disk home without a finished row keeps its prior counter without aging.
    New or reset counters start at zero. Missing, unreadable, or foreign state
    restarts the current finished homes at zero. For example, a home first seen
    at raw uptime 100 starts at zero; at 160 it can gain 60 seconds, while a
    reboot at uptime 5 can add no more than elapsed wall time plus tolerance.
    Set persist=False to preview the same calculation without creating lock or
    state files; state writes use atomic replacement, so the preview can read
    the last complete snapshot without taking a write lock.
    """
    home_keys = {
        home_id: finished_key
        for home_id, finished_key in finished_home_keys.items()
        if isinstance(home_id, str) and home_id
        and isinstance(finished_key, str) and finished_key
    }
    existing_ids = sorted({
        home_id for home_id in existing_home_ids
        if isinstance(home_id, str) and home_id
    })
    home_ids = sorted(home_keys)
    state_dir = _namespace_state_dir(namespace)
    state_path, lock_path = _namespace_paths(state_dir, namespace)
    unknown = {
        home_id: None
        for home_id in (existing_ids if namespace == "dispatch-homes" else home_ids)
    }
    try:
        if persist:
            state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            lock_context = lock_path.open("a+")
        else:
            lock_context = nullcontext()
        with lock_context as lock:
            locked = lock is not None
            if locked:
                goalflight_compat.flock(lock, goalflight_compat.LOCK_EX)
            try:
                sample = _clock_sample()
                if sample is None:
                    return unknown
                boot_uuid, uptime_raw = sample
                try:
                    wall_time = float(time.time())
                except (OSError, OverflowError, TypeError, ValueError):
                    return unknown
                if not math.isfinite(wall_time):
                    return unknown
                hostname = socket.gethostname()
                uid = os.getuid()
                if not hostname or isinstance(uid, bool) or not isinstance(uid, int) or uid < 0:
                    return unknown
                if namespace == "dispatch-homes":
                    return _sweep_dispatch_home_awake_ages(
                        state_dir,
                        state_path,
                        home_keys,
                        existing_ids,
                        home_identities,
                        boot_uuid=boot_uuid,
                        uptime_raw=uptime_raw,
                        wall_time=wall_time,
                        hostname=hostname,
                        uid=uid,
                        persist=persist,
                        preserve_unlisted=preserve_unlisted,
                        unknown=unknown,
                    )
                primary_present = state_path.exists()
                previous = _read_state(state_path) if primary_present else None
                legacy_paths = _legacy_namespace_state_paths(
                    state_dir, namespace, state_path,
                )
                legacy_states = [
                    _read_state(path) for path in legacy_paths
                ]
                legacy_present = bool(legacy_paths)
                legacy_corrupt = any(state is None for state in legacy_states)
                legacies = [state for state in legacy_states if state is not None]
                if (
                    not primary_present and legacy_present
                    and not legacy_corrupt and legacies
                ):
                    previous = legacies[0]
                if previous is not None and (
                    previous["hostname"] != hostname or previous["uid"] != uid
                ):
                    previous = None
                fresh_state = previous is None
                if fresh_state:
                    delta = 0.0
                    previous_homes = {}
                else:
                    previous_uptime = previous["uptime_raw"]
                    raw_delta = (
                        uptime_raw - previous_uptime
                        if boot_uuid == previous["boot_uuid"]
                        and uptime_raw >= previous_uptime
                        else uptime_raw
                    )
                    wall_delta = max(0.0, wall_time - previous["wall_time"])
                    delta = min(
                        raw_delta,
                        wall_delta + _WALL_DELTA_TOLERANCE_SECONDS,
                    )
                    previous_homes = previous["homes"]
                ages: dict[str, float | None] = {}
                homes = {}
                for home_id in existing_ids:
                    finished_key = home_keys.get(home_id)
                    old_entry = previous_homes.get(home_id)
                    if finished_key is None:
                        if old_entry is not None:
                            homes[home_id] = old_entry
                        continue
                    if (
                        old_entry is not None
                        and old_entry.get("finished_key") == finished_key
                    ):
                        age = old_entry["awake_seconds"] + delta
                    else:
                        age = 0.0
                    ages[home_id] = age
                    homes[home_id] = {
                        "finished_key": finished_key,
                        "awake_seconds": age,
                    }
                if persist:
                    try:
                        _write_state(state_path, {
                            "boot_uuid": boot_uuid,
                            "uptime_raw": uptime_raw,
                            "wall_time": wall_time,
                            "hostname": hostname,
                            "uid": uid,
                            "homes": homes,
                        })
                    except OSError:
                        return ages if fresh_state else unknown
                return ages
            finally:
                if locked:
                    goalflight_compat.flock(lock, goalflight_compat.LOCK_UN)
    except OSError:
        return unknown


def forget_home_awake_age(home_id: str, *, namespace: str) -> bool:
    """Forget one home's age after fresh terminal activity is observed."""
    state_dir = _namespace_state_dir(namespace)
    state_path, lock_path = _namespace_paths(state_dir, namespace)
    try:
        state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        with lock_path.open("a+") as lock:
            goalflight_compat.flock(lock, goalflight_compat.LOCK_EX)
            try:
                if namespace == "dispatch-homes":
                    if state_path.exists():
                        migrated = _migrate_dispatch_home_state(state_dir, state_path)
                        if migrated is False:
                            return False
                    initialized = _dispatch_home_initialized_path(state_dir).exists()
                    if not initialized:
                        state = _read_namespace_state(
                            state_dir, namespace, state_path,
                        )
                        if (
                            state is None
                            or state["hostname"] != socket.gethostname()
                            or state["uid"] != os.getuid()
                            or home_id not in state["homes"]
                        ):
                            return True
                        if not _bootstrap_dispatch_home_records(state_dir, state):
                            return False
                    record_path = _dispatch_home_record_path(state_dir, home_id)
                    record_path.unlink(missing_ok=True)
                    return True
                state = _read_namespace_state(state_dir, namespace, state_path)
                if (
                    state is None
                    or state["hostname"] != socket.gethostname()
                    or state["uid"] != os.getuid()
                    or home_id not in state["homes"]
                ):
                    return True
                state["homes"].pop(home_id, None)
                _write_state(state_path, state)
                return True
            except OSError:
                return False
            finally:
                goalflight_compat.flock(lock, goalflight_compat.LOCK_UN)
    except OSError:
        return False
