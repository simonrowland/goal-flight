#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
SCRIPT="$REPO_ROOT/scripts/hosts/fleet/setup_opencode_worker.sh"

if output="$(env -u OPENCODE_MODEL_PROXY_URL bash "$SCRIPT" 2>&1)"; then
  echo "FAIL: setup_opencode_worker accepted a missing proxy URL" >&2
  exit 1
fi
printf '%s\n' "$output" | grep -Fq 'ERROR: set OPENCODE_MODEL_PROXY_URL' \
  || { echo "FAIL: missing proxy URL error is unclear" >&2; exit 1; }
grep -Fq 'os.environ["OPENCODE_MODEL_PROXY_URL"]' "$SCRIPT" \
  || { echo "FAIL: worker config does not use the supplied proxy URL" >&2; exit 1; }
python3 - "$REPO_ROOT/configs/opencode/litellm-example-studio.json" <<'PY'
import json
import sys
from pathlib import Path

data = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
url = data["provider"]["litellm"]["options"]["baseURL"]
if url != "http://model-proxy.example:4000/v1":
    raise SystemExit("example proxy URL must match the setup error example")
PY
echo "PASS  tests/bash/test-setup-opencode-worker.sh"
