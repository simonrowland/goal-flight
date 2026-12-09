#!/usr/bin/env bash
# Discover and run test suites:
#   - tests/bash/test-*.sh — bash tests (installers, codex overrides, fork-detect)
#   - tests/python/**/test_*.py — isolated Python modules routed by run_python.py
#   - tests/js/test_*.js — Node-only hermetic browserless checks
# One pass/fail per bash/JS file plus one pass/fail for the isolated Python suite.
# Exit code = number of failed gate entries.
#
# Skips tests/python/dispatch_acp_chunk.py (live e2e against real codex-acp, non-hermetic).

set -u
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Isolate every machine-global writable default. A test that omits an explicit
# messages_dir/journal_dir/fleet_dir/pidfile_dir must never migrate or append to
# the operator's live ~/.goal-flight, ~/.local/state/goal-flight, or
# /tmp/goal-flight-acp-pids.d merely because the production helper supplies
# defaults. Journal isolation is its own knob (GOALFLIGHT_JOURNAL_DIR);
# TASK_STORE_DIR only isolates journals incidentally and a test that pops the
# store override would otherwise write the live XDG journals index. Pidfile
# isolation is GOAL_FLIGHT_PIDFILE_DIR (production name) with the
# GOALFLIGHT_PIDFILE_DIR alias kept in lockstep.
_GF_TEST_ENV_BASE="$(mktemp -d "${TMPDIR:-/tmp}/gf-test-env-XXXXXX")"
_GF_TEST_ENV_BASE="$(cd "$_GF_TEST_ENV_BASE" && pwd -P)"
trap 'rm -rf "$_GF_TEST_ENV_BASE" 2>/dev/null || true' EXIT
_GF_TASK_STORE_BASE="${GOALFLIGHT_TASK_STORE_DIR:-$_GF_TEST_ENV_BASE/task-store}"
_GF_MESSAGES_BASE="${GOALFLIGHT_MESSAGES_DIR:-$_GF_TEST_ENV_BASE/messages}"
_GF_JOURNAL_BASE="${GOALFLIGHT_JOURNAL_DIR:-$_GF_TEST_ENV_BASE/journal}"
_GF_STATE_BASE="${GOALFLIGHT_STATE_DIR:-$_GF_TEST_ENV_BASE/state}"
_GF_CODEX_STATE_BASE="${GOALFLIGHT_CODEX_STATE_DIR:-$_GF_TEST_ENV_BASE/codex-state}"
_GF_WAKE_LEDGER_BASE="${GOALFLIGHT_WAKE_LEDGER_DIR:-$_GF_TEST_ENV_BASE/wake-ledger}"
_GF_FLEET_BASE="${GOALFLIGHT_FLEET_DIR:-$_GF_TEST_ENV_BASE/fleet}"
_GF_PIDFILE_BASE="${GOAL_FLIGHT_PIDFILE_DIR:-${GOALFLIGHT_PIDFILE_DIR:-$_GF_TEST_ENV_BASE/pids}}"
# Do not pass the operator's XDG_STATE_HOME through: that is the journals-index
# fallback when JOURNAL_DIR / TASK_STORE_DIR are unset. Preserve it only so the
# live-index snapshot still watches the operator's directory, not the isolate.
_GF_OPERATOR_XDG_STATE_HOME="${XDG_STATE_HOME-}"
_GF_XDG_BASE="$_GF_TEST_ENV_BASE/xdg"

pass=0
fail=0
skip=0
failed_tests=()
skill_structure_collected=0
meta_driver_collection_collected=0
list_only=0
if [ "${1:-}" = "--list" ]; then
  list_only=1
fi

run_isolated_test_env() {
  # GOALFLIGHT_CAPACITY_CONF -> /dev/null forces the committed baseline caps:
  # /dev/null reads empty, the loader falls back, so a machine with a live
  # per-operator capacity.local.json can't skew suite assertions (same reason
  # the suite isolates GOALFLIGHT_STATE_DIR). An explicit outer value passes
  # through for tests that deliberately exercise a real conf.
  env -u GOALFLIGHT_DISPATCH_ID \
    -u GOALFLIGHT_DISPATCH_SCRIPT \
    -u GOALFLIGHT_ISOLATED_TEST_FILE \
    -u GOALFLIGHT_PROJECT_ROOT \
    -u GOALFLIGHT_PROMPT_FILE \
    -u GOALFLIGHT_STEER_FILE \
    -u GOALFLIGHT_ALLOW_EXTERNAL_STEER_FILE \
    -u GOALFLIGHT_CONTROLLER_SESSION_ID \
    -u GOALFLIGHT_CONTROLLER_LEASE_NONCE \
    -u GOALFLIGHT_CONTROLLER_PID \
    -u GOALFLIGHT_CONTROLLER_LABEL \
    -u GOALFLIGHT_PROCESS_ROLE \
    -u GOALFLIGHT_LISTENER_SLOTS \
    -u GOALFLIGHT_LISTENER_LOW_WATER \
    -u GOALFLIGHT_PERSISTENT_BACKUP_SLOTS \
    -u GOALFLIGHT_WORKTREE_LOCK_FD \
    -u GOALFLIGHT_OCCUPANCY_LOCK_FD \
    -u GOALFLIGHT_DISPATCH_DIR \
    -u GOALFLIGHT_WAKE_LEDGER \
    -u GOALFLIGHT_WAKE_WEBHOOK_URL \
    -u GOALFLIGHT_WAKE_WEBHOOK_SECRET \
    -u GOALFLIGHT_WAKE_WEBHOOK_AUTH \
    -u GOALFLIGHT_WAKE_WEBHOOK_TIMEOUT_S \
    GOALFLIGHT_CAPACITY_CONF="${GOALFLIGHT_CAPACITY_CONF:-/dev/null}" \
    GOALFLIGHT_ALLOW_VOLATILE_PROJECT_ROOT="$_GF_TEST_ENV_BASE" \
    TMPDIR="$_GF_TEST_ENV_BASE" \
    GOALFLIGHT_WAKE_WEBHOOK_CONFIG="${GOALFLIGHT_WAKE_WEBHOOK_CONFIG:-/dev/null}" \
    GOALFLIGHT_MESSAGES_DIR="$_GF_MESSAGES_BASE" \
    GOALFLIGHT_JOURNAL_DIR="$_GF_JOURNAL_BASE" \
    GOALFLIGHT_TASK_STORE_DIR="${GOALFLIGHT_TASK_STORE_DIR:-$_GF_TASK_STORE_BASE}" \
    GOALFLIGHT_STATE_DIR="$_GF_STATE_BASE" \
    GOALFLIGHT_CODEX_STATE_DIR="$_GF_CODEX_STATE_BASE" \
    GOALFLIGHT_WAKE_LEDGER_DIR="$_GF_WAKE_LEDGER_BASE" \
    GOALFLIGHT_FLEET_DIR="$_GF_FLEET_BASE" \
    GOAL_FLIGHT_PIDFILE_DIR="$_GF_PIDFILE_BASE" \
    GOALFLIGHT_PIDFILE_DIR="$_GF_PIDFILE_BASE" \
    XDG_STATE_HOME="$_GF_XDG_BASE" "$@"
}

print_captured_test_output() {
  local output_file="$1"
  local printed_skips
  printed_skips="$(grep -Ec '^[[:space:]]*SKIP  ' "$output_file" || true)"
  skip=$((skip + printed_skips))
  sed 's/^/      /' "$output_file"
}

# Bash tests (tests/bash/test-*.sh)
cd "$SCRIPT_DIR/bash"
for test in test-*.sh; do
  [ -f "$test" ] || continue
  if [ "$list_only" -eq 1 ]; then
    echo "tests/bash/$test"
    continue
  fi
  # Live external-agent probes are slow and environment-flaky; they can wedge the
  # whole suite on a stalled child or an LLM that exits "success" without doing
  # the asked work. Skip EXECUTION by default; opt in explicitly. Listing above
  # is intentionally unaffected so --list collection stays stable regardless of
  # GOALFLIGHT_LIVE_OPENCODE / GOALFLIGHT_LIVE_GROK.
  case "$test" in
    test-opencode-*.sh)
      if [ "${GOALFLIGHT_LIVE_OPENCODE:-0}" != "1" ]; then
        echo "SKIP  tests/bash/$test (live opencode ACP probe; set GOALFLIGHT_LIVE_OPENCODE=1 to run)"
        skip=$((skip + 1))
        continue
      fi
      ;;
    test-grok-*.sh)
      if [ "${GOALFLIGHT_LIVE_GROK:-0}" != "1" ]; then
        echo "SKIP  tests/bash/$test (live grok probe; set GOALFLIGHT_LIVE_GROK=1 to run)"
        skip=$((skip + 1))
        continue
      fi
      ;;
  esac
  if run_isolated_test_env bash "$test" > "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" 2>&1; then
    echo "PASS  tests/bash/$test"
    pass=$((pass + 1))
  else
    echo "FAIL  tests/bash/$test"
    print_captured_test_output "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
    fail=$((fail + 1))
    failed_tests+=("tests/bash/$test")
  fi
  rm -f "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
done

# Python tests. The isolated runner gives every module a fresh process. The
# script-style meta-driver's targeted self-checks run in their own pytest lane
# below so its recursive module fixture never reruns the suite.
if command -v python3 >/dev/null 2>&1 && [ -d "$REPO_ROOT/tests/python" ]; then
  cd "$REPO_ROOT"
  if [ "$list_only" -eq 1 ]; then
    find tests/python -type f -name 'test_*.py' -print | LC_ALL=C sort
  else
    # Measure collection through the same pytest/conftest contract that owns
    # execution. Require both the Golden Master guard and the meta-driver's
    # directory-collection regression check to remain visible.
    if run_isolated_test_env python3 -m pytest tests/python --collect-only -q \
        > "$_GF_TEST_ENV_BASE/goal-flight-collect-$$.out" 2>&1; then
      skill_structure_collected="$(
        grep -Ec '::test_isolated_test_module\[test_skill_structure\.py\]$' \
          "$_GF_TEST_ENV_BASE/goal-flight-collect-$$.out" || true
      )"
      meta_driver_collection_collected="$(
        grep -Ec '::test_directory_collection_is_visible_and_clean$' \
          "$_GF_TEST_ENV_BASE/goal-flight-collect-$$.out" || true
      )"
    fi
    rm -f "$_GF_TEST_ENV_BASE/goal-flight-collect-$$.out"

    # Snapshot live XDG project-<10-hex> journal slugs so a suite leak cannot
    # hide behind incidental TASK_STORE_DIR isolation of the test's own slug.
    _GF_LIVE_SLUG_SNAP="$(mktemp "${TMPDIR:-/tmp}/gf-live-journal-slugs-XXXXXX")"
    env -u GOALFLIGHT_JOURNAL_DIR -u GOALFLIGHT_TASK_STORE_DIR -u XDG_STATE_HOME \
      python3 - "$_GF_LIVE_SLUG_SNAP" "$_GF_OPERATOR_XDG_STATE_HOME" <<'PY'
import os, re, sys
from pathlib import Path
op = sys.argv[2].strip()
base = Path(op).expanduser() if op else Path.home() / ".local" / "state"
index = base / "goal-flight" / "journals"
pat = re.compile(r"^project-[0-9a-f]{10}$")
names = []
if index.is_dir():
    for child in index.iterdir():
        try:
            if child.is_dir() and pat.match(child.name):
                names.append(child.name)
        except OSError:
            continue
Path(sys.argv[1]).write_text("\n".join(sorted(names)), encoding="utf-8")
PY
    if run_isolated_test_env python3 tests/run_python.py > "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" 2>&1; then
      grep '^FLAKE  ' "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" | sed 's/^/      /' || true
      echo "PASS  tests/python (isolated Python module runner)"
      skip=$((skip + $(grep -Ec '^[[:space:]]*SKIP  ' "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" || true)))
      grep -E '^===== .* failed =====$|^LOCAL EXTENSION (TESTS|ZONE):|^      [0-9]+ passed files had case-level skips$' \
        "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" | sed 's/^ */      /'
      pass=$((pass + 1))
    else
      echo "FAIL  tests/python (isolated Python module runner)"
      print_captured_test_output "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
      fail=$((fail + 1))
      failed_tests+=("tests/python")
    fi
    rm -f "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
    if run_isolated_test_env python3 -m pytest \
        tests/python/test_script_style_modules.py -q -rfE \
        -k 'test_directory_collection_is_visible_and_clean or test_direct_script_skip_marker_distinguishes_case_skip or test_python_runner_executes_nested_local_extension_tests or test_mixed_case_and_file_skip_evidence_is_a_failure' \
        > "$_GF_TEST_ENV_BASE/goal-flight-meta-driver-$$.out" 2>&1; then
      echo "PASS  tests/python/test_script_style_modules.py (targeted meta-driver checks)"
      sed -n '$p' "$_GF_TEST_ENV_BASE/goal-flight-meta-driver-$$.out" | sed 's/^/      /'
      pass=$((pass + 1))
    else
      echo "FAIL  tests/python/test_script_style_modules.py (targeted meta-driver checks)"
      print_captured_test_output "$_GF_TEST_ENV_BASE/goal-flight-meta-driver-$$.out"
      fail=$((fail + 1))
      failed_tests+=("tests/python/test_script_style_modules.py")
    fi
    rm -f "$_GF_TEST_ENV_BASE/goal-flight-meta-driver-$$.out"
    # python exits 1 when the operator index gained project-<10-hex> children.
    # `if !` puts that leak on this then-branch; do not move FAIL to else.
    if ! env -u GOALFLIGHT_JOURNAL_DIR -u GOALFLIGHT_TASK_STORE_DIR -u XDG_STATE_HOME \
      python3 - "$_GF_LIVE_SLUG_SNAP" "$_GF_OPERATOR_XDG_STATE_HOME" <<'PY'
import os, re, sys
from pathlib import Path
before = {
    line.strip()
    for line in Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
    if line.strip()
}
op = sys.argv[2].strip()
base = Path(op).expanduser() if op else Path.home() / ".local" / "state"
index = base / "goal-flight" / "journals"
pat = re.compile(r"^project-[0-9a-f]{10}$")
after = set()
if index.is_dir():
    for child in index.iterdir():
        try:
            if child.is_dir() and pat.match(child.name):
                after.add(child.name)
        except OSError:
            continue
leaked = sorted(after - before)
if leaked:
    print("live journals index gained project-<10-hex> children:", ", ".join(leaked))
    raise SystemExit(1)
PY
    then
      echo "FAIL  live journals index gained project-<10-hex> children during python suite"
      fail=$((fail + 1))
      failed_tests+=("live-journal-isolation")
    fi
    rm -f "$_GF_LIVE_SLUG_SNAP"
  fi
fi

# JS tests (tests/js/test_*.js; skipped when node is unavailable)
if [ -d "$REPO_ROOT/tests/js" ]; then
  cd "$REPO_ROOT"
  for test in tests/js/test_*.js; do
    [ -f "$test" ] || continue
    if [ "$list_only" -eq 1 ]; then
      echo "$test"
      continue
    fi
    if ! command -v node >/dev/null 2>&1; then
      echo "SKIP  $test (node not found on PATH)"
      skip=$((skip + 1))
      continue
    fi
    if run_isolated_test_env node "$test" > "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out" 2>&1; then
      echo "PASS  $test"
      pass=$((pass + 1))
    else
      echo "FAIL  $test"
      print_captured_test_output "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
      fail=$((fail + 1))
      failed_tests+=("$test")
    fi
    rm -f "$_GF_TEST_ENV_BASE/goal-flight-test-$$.out"
  done
fi

if [ "$list_only" -ne 1 ] && [ "$skill_structure_collected" -ne 1 ]; then
  echo "FAIL  tests/python/test_skill_structure.py"
  echo "      required Golden Master guard was not collected by the pytest driver"
  fail=$((fail + 1))
  failed_tests+=("tests/python/test_skill_structure.py")
fi

if [ "$list_only" -ne 1 ] && [ "$meta_driver_collection_collected" -ne 1 ]; then
  echo "FAIL  tests/python/test_script_style_modules.py"
  echo "      required meta-driver directory collection check was not collected"
  fail=$((fail + 1))
  failed_tests+=("tests/python/test_script_style_modules.py")
fi

if [ "$list_only" -eq 1 ]; then
  exit 0
fi

echo
echo "===== $pass passed, $skip skipped, $fail failed ====="
if [ "$fail" -gt 0 ]; then
  printf 'failed:\n'
  printf '  %s\n' "${failed_tests[@]}"
fi
exit $fail
