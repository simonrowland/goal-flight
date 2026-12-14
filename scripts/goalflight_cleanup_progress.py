"""Report completed maintenance work without changing a command's stdout."""
from __future__ import annotations

import contextlib
import shutil
import sys
import threading
import time
from typing import Callable

_active = threading.local()
_removing = threading.local()
_hook_installed = False


@contextlib.contextmanager
def reporting(on_progress: Callable[[], None] | None = None):
    previous = getattr(_active, "counter", None)
    _active.counter = [0, time.monotonic(), sys.stderr, on_progress]
    try:
        yield
    finally:
        _active.counter = previous


def advance():
    counter = getattr(_active, "counter", None)
    if counter is not None:
        counter[0] += 1
        if counter[3] is not None:
            counter[3]()
        now = time.monotonic()
        if now - counter[1] >= 60:
            counter[1] = now
            with contextlib.suppress(OSError):
                print(f"PROGRESS: work_done={counter[0]}", file=counter[2], flush=True)


def _removal_event(event, _args):
    if event in {"os.remove", "os.rmdir"} and getattr(_removing, "active", False):
        # The event precedes the syscall. Count the preceding operation only
        # after rmtree reaches the next one.
        if _removing.pending:
            advance()
        _removing.pending = True


def rmtree(path):
    """Count removal operations while keeping shutil's symlink protections."""
    global _hook_installed
    if getattr(_active, "counter", None) is None:
        return shutil.rmtree(path)
    if not _hook_installed:
        sys.addaudithook(_removal_event)
        _hook_installed = True
    _removing.active = True
    _removing.pending = False
    try:
        shutil.rmtree(path)
        if _removing.pending:
            advance()
    finally:
        _removing.active = False
