#!/usr/bin/env python3
"""Read Muse subscription usage without exposing metered API credentials."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys


def main() -> int:
    binary = shutil.which("muse")
    if not binary:
        print(json.dumps({"ok": False, "error": "muse binary not found"}))
        return 0
    env = dict(os.environ)
    env["MUSE_NO_AUTO_UPDATE"] = "1"
    env.pop("META_API_KEY", None)
    try:
        result = subprocess.run(
            [binary, "usage", "--json"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
            env=env,
        )
    except subprocess.TimeoutExpired:
        print(json.dumps({"ok": False, "error": "muse usage timed out"}))
        return 0
    output = (result.stdout or "").strip()
    if result.returncode == 0:
        try:
            payload = json.loads(output)
        except (TypeError, ValueError):
            payload = None
        if isinstance(payload, (dict, list)):
            print(json.dumps(payload, separators=(",", ":")))
            return 0
    error = (result.stderr or output or f"muse usage exited {result.returncode}").strip()
    print(json.dumps({"ok": False, "error": error}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
