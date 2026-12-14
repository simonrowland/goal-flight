# Remote CI controller protocol

Goal Flight has one project-neutral remote-CI runner and gate daemon:
`scripts/goalflight_remote_ci.py`. A project supplies a JSON configuration; the
tool owns admission, queue order, arm lifecycle, receipts, and result files.
The configuration is the only place for host names, remote paths, test
commands, selection rules, and environment.

### Pre-roll environment check

Before changing the environment recipe in a live project config, run the
candidate config through `env-check`:

```shell
python3 scripts/goalflight_remote_ci.py env-check \
  --config <candidate-config.json> --collect <repository-relative-test-file>
```

If the candidate gate profile's `runner.test_command` or `runner.command`
names exactly one test file, `--collect` can be omitted. Repeat `--box B` to
limit the check to selected enabled boxes; by default every enabled box is
checked. The command streams a snapshot of the candidate checkout through the
configured node transport, prepares or reuses the managed environment cache,
then runs `python -m pytest --version` with plugin autoload and
`python -m pytest --collect-only -q <file>`. It prints one `OK` or `FAIL` line
per box and exits nonzero if any box fails. It does not swap the live config or
submit work through the daemon. A successful result is the required gate
before rolling an environment change out to a live config. The shared venv
cache lock is held only while `prepare_venv` verifies or builds the cache entry;
it is released before pytest plugin loading and collection.

## Responsibility boundary

Sandboxed workers submit through the state-dir spool; only the laptop daemon
uses `remote_exec` to contact the Studios. Requests and results are atomically
published under `remote-ci/spool/{requests,results}`. Workers submit requests;
the laptop daemon normally writes results. Peer-worker tampering with result
files is outside the routing threat model. Unique request IDs prevent accidental
cross-talk, and local fallback receipts use `*.local.json`, which the daemon
skips when scanning requests.
The worker-facing command is:

```shell
"$GOALFLIGHT_REMOTE_RUN" --kind gate --cmd-id goalflight-full-gate -- python3 -m pytest -q tests/python/test_remote_ci_transport.py
```

Invoke the runner directly. Do not wrap the command in `bash -lc` or another
login shell: it can replace the configured interpreter path with a Python
environment that lacks pytest, leaving the run without verifiable test nodes.

If `GOALFLIGHT_REMOTE_RUN` is unset, run the command locally.

The wrapper atomically submits the repository root, cwd relative to that root,
argv, and allowlisted environment. Matched-pair gates use the existing
`goalflight_remote_ci` gate CLI. The laptop daemon snapshots the current
worktree into a commit before it contacts a Studio. Once a box is selected and
the run has a lease, it asks that box for a lease-pinned confirmed bundle basis
and creates an incremental bundle if that basis is an ancestor of the
snapshot. First contact, unknown bases, and divergent histories use a
self-contained bundle. The node verifies and fetches the bundle before
confirming the new basis. The
private Git index includes modified files, non-ignored untracked files,
deletions, renames, executable-bit changes, and symlinks without changing the
worker's index, branch, or refs except for one temporary create-only keep ref.
Ignored build output is not shipped and suites that need it must build it. The
receipt records `HEAD`, snapshot SHA, and whether the worktree was dirty. The
arm result includes `bundle_bytes`, counting the transferred bundle (zero
when the mirror already has the requested commit). Its receipt reports parsed
`passed`, `failed`, and `skipped` test counts. The Studio receives the bundle
through the laptop daemon's SSH transport and does not need remote-repository
access. The wrapper forwards only these caller
environment variables: `CI`, `EXERCISE_FAIL`, `LANG`, `LC_ALL`, `NODE_OPTIONS`,
`PYTHONHASHSEED`, `PYTHONPATH`, and `TZ`. The node sets `TMPDIR` inside the
leased slot. Repositories containing submodules, Git LFS pointers, or symlinks
that target outside the snapshot (absolute or relative) are not shipped by v1;
their handling follows the configured `fallback` policy. The ordinary
`goalflight-remote-run` form accepts one command. Matched pairs use:

New clients send their configured box names in the optional request `box_set`.
The daemon intersects that set with its loaded project pool and excludes the
project config's optional `deny_boxes`. An empty eligible set, or a set with no
usable box such as a cordoned box, is refused before remote start; capacity
pressure on an eligible box continues to wait under the admission policy.
Requests without `box_set` use the daemon's full non-denied pool. During rollout,
an old daemon ignores the additive `box_set` field, so the restriction applies
after the daemon restart wave; deploy clients and daemons together.

```shell
"$GOALFLIGHT_REMOTE_RUN" --pair --base <base-sha> --cmd-id goalflight-full-gate -- python3 -m pytest -q tests/python/test_remote_ci_transport.py
```

Use the same direct invocation for matched pairs; do not wrap it in a login
shell, which can replace the configured interpreter path.

The pair snapshots the caller's current `HEAD` and worktree as candidate,
submits both arms through the queue, and pins both arms to one selected Studio.
It prints per-arm box and pass/fail counts, sorted candidate-only and fixed
node IDs, and the result path. `--json` emits the same summary as JSON. The
command exits nonzero when either arm is RED, including a RED receipt with no
candidate-only failures; it exits zero only when both arms are GREEN.
`--recheck N` reruns every
candidate-only failing node `N` times per arm in base/candidate order on that
same box; results classify each node as `regression`, `flake`, or
`base-failing`. If either arm cannot complete remotely, a matched pair refuses
with the reason and never runs either arm locally.

Before publication, ordinary-command fallback follows the configured `fallback`
policy. With `fallback: local`, an unavailable daemon can run the command locally;
the receipt records `route=local-fallback` and the reason. `fallback: queue` and
`fallback: fail` never start a local command. `GOALFLIGHT_REMOTE_CPU_ROUTE=local`
forces `route=local` only when the configured policy allows local execution.

After publication, every request stays remote. Capacity, unknown health,
admission-lock contention, and project drains wait within the request's configured
budget. They never trigger local execution. The same absolute placement deadline
applies to both matched-pair arms and all placement retries; snapshot preparation
does not restart it. A deadline returns a remote-unavailable result for caller or
controller handling. A fresh heartbeat or drain does not extend that deadline.

If the config file identity differs from the running daemon's loaded identity,
the daemon leaves new requests queued and the client waits for the daemon to
reload within the request's result budget. It prints the file and daemon
identities once. Invalid config and permanently unusable destinations fail
without waiting for capacity.

The object form of `admission` retains the default blocking behavior. With
`"admission": "box"`, the daemon streams the snapshot to node `submit`, then
returns to the laptop request queue and collects status and output on later passes.
An ambiguous submit is reconciled using the same request and arm identity;
accepted tickets remain on their owning box until collection or withdrawal.
A ticket that expires before execution may be retried on another box within the
same request budget. Published requests never fall back locally, including after
a definitive submit rejection.

Workers run targeted tests only. A targeted request contains the worker's new
or changed test files and any explicitly named RED nodes, and is limited by
`selection.max_targeted_files` (20 by default). A worker does not pass a test
directory or duplicate the consumer-wide gate.

Whole-tree runs are configured by command ID under
`runner.command_overrides`. Set `whole_suite: true` to make that ID run the
repository's `tests/` directory without applying `selection.require_selector`
or `selection.max_targeted_files`. The caller supplies only the pytest command;
the configured `pytest_args` are added before `tests/`. Every other command ID
keeps the normal selector and file-count checks. `pytest_args` is an argv array,
so marker expressions with spaces are one item, for example `"not nightly"`.
Use `wall_timeout_seconds` to set a separate wall-clock limit for that command;
`runner.timeout_seconds` remains its process-tree CPU budget.

Whole-suite commands also fetch complete JUnit XML and pytest report-log files
into `paths.result_dir/artifacts/<command-id>/<request-id>/<arm>/`. The client
result receipt contains their paths, byte sizes, and SHA-256 digests under
`result_artifacts`. The client keeps the newest five runs per command ID. Each
artifact defaults to a 128 MiB cap, so a run can transfer at most 256 MiB of
artifact data. The node checks both files while the workload runs; crossing the
cap stops and clears the workload with an `artifact-limit` result naming the
file and size. Set
`runner.env.GOALFLIGHT_REMOTE_CI_MAX_RESULT_ARTIFACT_BYTES` to a positive byte
count to change the cap. The pytest environment must support `--report-log`.
Whole-suite commands must invoke `pytest` or `python -m pytest` directly; shell wrappers are rejected.

Set `exclusive_per_box: true` on a command override to allow at most one such
run per physical box at a time, across all projects using that box. Other
exclusive runs remain in the existing admission queue until the active one
releases its seat. For an exclusive whole-suite command, the queue bound is the
larger of its wall timeout and the client result budget; the global
`admission.max_wait_seconds` does not withdraw it early.

For checkouts that need sibling repositories, configure
`boxes.<box>.seat_sibling_links` with one-component names and absolute paths on
the box. For example, `Sample-App` creates `seats/s-NN/Sample-App` as a symlink
beside the checkout. Seat preparation reapplies each link after sweeping
slot siblings on every lease, including in-place updates and re-mints. Names
cannot be
`.`, `..`, `retained`, or the configured `checkout_basename`.

Sample-sim can use command-specific PR and nightly suites with an excerpt like
this (merge the keys into its existing config; this is documentation only).
Keep its existing checkout name and replace the sibling target with the actual
absolute path on each eligible box:

```json
{
  "checkout_basename": "checkout",
  "boxes": {
    "ci-gate": {
      "min_free_gib": 55,
      "seat_sibling_links": {
        "Sample-App": "/Users/ci/Repos/Sample-App"
      }
    }
  },
  "runner": {
    "pytest_workers_cap": 6,
    "self_cap": 6,
    "command_overrides": {
      "sample-sim-pr": {
        "whole_suite": true,
        "pytest_args": ["-n", "6", "--dist", "loadgroup", "-m", "not nightly"],
        "wall_timeout_seconds": 12600,
        "exclusive_per_box": true
      },
      "sample-sim-nightly": {
        "whole_suite": true,
        "pytest_args": ["-n", "6", "--dist", "loadgroup", "-m", "nightly"],
        "wall_timeout_seconds": 21600,
        "exclusive_per_box": true
      }
    }
  }
}
```

Invoke one tier with a bare pytest command, for example:

```shell
"$GOALFLIGHT_REMOTE_RUN" --kind gate --cmd-id sample-sim-pr -- python3 -m pytest
```

The train or controller runs the consumer-wide matched pair once, after the
review verdict exists:

1. `BASE` is the current tip's code with the candidate's test files overlaid.
2. `CANDIDATE` is the candidate commit with the same selection.
3. BASE adds `base_collection_option`, normally
   `--continue-on-collection-errors`, so a collection `ImportError` is retained
   as a RED result instead of being hidden by an early collection stop.
4. Both arms use the same verified box. If either remote arm cannot produce a
   clean verdict, the matched-pair command refuses; it never runs either arm
   locally.
5. The verdict is GREEN only when both arms are green. A BASE collection
   ImportError is RED even when the process exit code and ordinary test summary
   are zero. A RED matched-pair gate exits with the first nonzero candidate/base
   command status, or `1` when receipt validation makes the verdict RED while
   both command statuses are zero. A BASE-arm failure exits nonzero. GREEN
   exits with the candidate command status.

The worker-facing `--pair` command runs the exact base commit, including its own test files, and reports candidate-only node IDs missing at base as `absent-at-base`. The configured train pair keeps the consumer-wide behavior above: it runs the tip code with candidate test files overlaid.

The configured remote command performs checkout, overlay construction, test
execution, and receipt creation on the node. The single configured
`remote_exec` primitive supplies transport. It receives the arm, `HEAD` and
snapshot SHA values, dirty flag, relative cwd, allowlisted environment, test
files, selection, and configured test command through argv placeholders and
`GOALFLIGHT_REMOTE_CI_*` environment variables.

### Controller-to-node protocol

The controller uses node protocol version 5. When the daemon constructs its
`RemoteRunner`, it reads `goalflight_remote_ci_node.py` once and keeps those
bytes for the daemon's lifetime. Each operation hashes those cached bytes; if
the node needs an install, the controller ships that cached source. The node
launcher hashes the content-addressed copy under
`<managed-root>/helpers/remote-ci/` and executes only the bytes that match the
expected hash. A missing, mismatched, unreadable, or unverifiable copy is
unknown and triggers an atomic reinstall through a same-directory temporary
file, file `fsync`, and `os.replace`. Concurrent installers write the same
digest-specific target; only a complete, re-verified file is executed. This
prevents derived helper state from outliving a changed source file and
silently running stale code.

Roll out protocol v5 in this order:

1. Check the controller skill out at the release commit while the current
   daemon remains running. Updating files does not change the code already
   loaded by that process.
2. Restart the controller daemon through the client-side drain command. The
   hold is written by the freshly deployed client, so it also works while the
   current daemon is running older code. New submissions wait before creating
   spool requests; already queued work continues on the old daemon. Do not use
   a bare `launchctl kickstart -k` while the daemon may be busy:

   ```sh
   python3 scripts/goalflight_remote_ci.py --config <project-config> \
     drain --restart --timeout 1800
   ```

   The drain waits for two zero in-flight checks, then restarts the daemon. It
   verifies a changed PID and start token against the live process, and verifies
   that the same daemon remains `running` a few seconds later. While a fresh
   `drain.json` hold is present, the daemon starts no new spool work; requests
   it already admitted finish normally. The daemon checks the hold under the
   shared drain lock immediately before admission. If the daemon admits a
   request first, its spool record remains visible to the drain census until
   processing finishes; the hold publisher does not wait for the full request.
   A timeout before kickstart clears only its own hold and leaves the daemon
   alone; a successor-verification timeout happens after the restart. Verify
   `daemon.status.json` reports `running` with a PID different from the saved old PID, and verify
   `git -C <deployed-checkout> rev-parse HEAD` is the intended release commit.
   The in-flight census counts every published request that is not durably
   abandoned, plus abandoned requests whose box-pinned blocking or resident work has not been
   confirmed cancelled, and every non-released lease for this project. A
   terminal result alone does not prove that remote work stopped. When a client
   reaches `REMOTE_UNAVAILABLE`, it writes no result or abandonment tombstone;
   the daemon is the only result writer, and the request and result remain
   untouched at the client deadline. The daemon checks `caller_identity` while
   polling, refuses resident submission after the caller dies, and cancels an
   admitted blocking command. The request stays in the census until the node
   confirms cancellation and releases its lease, after which the daemon
   publishes the terminal result. An explicit cancellation marker still stops
   a blocking command. A submitting ticket remains in flight while its
   publication is ambiguous. An unreadable lease row or unknown evidence is
   busy. The census counts only non-dot `*.json` request files; the permanent lock,
   held-client records and temporary request source stay as dot-files inside
   `requests`, where the sandbox already grants client writes. A submitting
   client that has recorded its hold is excluded while it waits. Health and
   drain output report the daemon's loaded `config_identity` (`sha256`,
   `mtime_ns`, and `size_bytes`). The final
   census, kickstart and successor verification share the exclusive lock. For
   a `--swap-config` that changes only `host`, `remote_exec`, `env`, or
   `expected_hostname` on some boxes, with the box set unchanged, the wait is
   scoped to those changed boxes: each must have no non-released lease, spool
   request, or resident ticket, and no spool request may be unplaced. Leases on
   unchanged boxes do not block that swap. The changed-box census reads both
   the live and staged routes and is repeated under the exclusive lock before
   the config replacement and kickstart; if work appears, the drain keeps
   waiting. Other config changes are rejected by the existing validator. The
   wait is bounded only by `--timeout`, and a give-up clears its hold and names
   the blocking leases or boxes. SSH control paths include a digest of each
   box's transport fields, including `env`, so an env-only edit gets a fresh
   ControlMaster without exposing environment values.

   If a request with possible work belongs to an unreachable box, drain
   immediately refuses and names the box and request IDs. This includes a
   blocking request pinned to a box before its upload or node ticket is
   published. The default refusal is safe: the operator can restore connectivity
   and retry so the daemon can confirm cancellation. `drain --abandon-unreachable` is an explicit opt-in that
   records the accepting operator, UTC time, and affected boxes in each request
   tombstone, then permits the restart. The remote task may continue running
   and consume resources or cause side effects until the box is reachable and
   the daemon can cancel it. The tombstone remains authoritative, so later
   reconciliation will not run the request again or replace its client result.

   New requests and results carry an `attempt_id`. A result matches a request
   by request ID and project; when both records have an `attempt_id`, the values
   must also match. If either record lacks the field, the daemon uses the
   request-ID-and-project match for compatibility with older clients and
   daemons. Readers ignore unknown fields, so older code can read records that
   include `attempt_id`.
3. On later deployments, request a graceful daemon drain by writing the
   current daemon PID to `<paths.state_dir>/drain.request`.
   The daemon stops claiming spool requests, finishes requests it already owns,
   publishes their result files, and exits with status 0. Requests still in the
   spool are left for the replacement daemon. Before requesting drain, record
   the PID from the current `running` status, then write that PID into the flag:

   ```sh
   STATE_DIR=<project-state-dir>
   STATUS="$STATE_DIR/daemon.status.json"
   OLD_PID=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["pid"])' "$STATUS")
   printf '%s\n' "$OLD_PID" > "$STATE_DIR/drain.request"
   ```

   A flag naming this daemon makes it drain. After acquiring the project lock,
   startup removes an existing flag unless it names this daemon's PID, then
   updates the configured PID file and publishes `running`. Cleanup precedes
   both writes, so an operator cannot target the successor before cleanup.
   Empty or unparsable content written after `running` targets the current
   daemon. Both claim checks use the same rule: drain only when the flag names
   this PID or its content is malformed. A flag naming another PID never drains
   this daemon. It finishes requests it already owns, publishes their result
   files, and exits with status 0.
   Requests still in the spool are left for the replacement daemon. The
   `health` command also reports `daemon.status` and
   `daemon.drain_timeout_reported`. Wait for the
   old process to exit. The LaunchAgent
   `com.goalflight.remote-ci.<project>` then restarts the daemon on the deployed
   code. Verify `<state-dir>/daemon.status.json` reports `status: "running"`
   with a PID different from the recorded old PID, and verify
   `git -C <deployed-checkout> rev-parse HEAD` is the intended release commit.
   Per-lease node jobs share the label prefix; they are not the controller
   daemon and must not be restarted for this rollout.
4. The next SSH operation installs the v5 node helper by content hash.
5. Verify v5 health and the pinned-address host-key check on each Studio before
   resuming dispatch. No Studio-side service restart is needed because the node
   helper is shipped by content hash on the next SSH operation. At deploy time,
   check whether the deployed train line has a resident node service; if it does,
   identify and update or restart that service as part of the rollout.

If a queued request's 8,820-second client result budget expires during a long
drain, the client cancels it as `remote-unavailable`; it is not run locally.

If a drain is still active after 30 minutes, `daemon.status.json` and `health`
report `drain_timeout_reported: true`, and the daemon writes a timeout to
stderr. The LaunchAgent's `StandardErrorPath` is
`~/Library/Logs/goal-flight/remote-ci-<project>.log`. Leave the process alone
and continue waiting: it keeps its owned requests and their publication, then
exits 0 when they finish so the LaunchAgent can restart it.
A clean replacement startup removes a stale `drain.request` after taking the
project lock and before publishing `running`; a drain request created for that
replacement after `running` remains in place and drains that daemon.

Restarting a controller agent constructs a new runner and loads the updated
helper bytes; updating files under a running agent does not change the code it
ships.

Every operation response emitted by the installed node helper carries
`protocol_version: 5`. Version 5 retains the `bundle-basis`
operation from v4, adds the SSH peer address to health responses, and persists
the measured hostname and peer address on each lease. Admission pins subsequent
SSH operations to that address and checks the returned lease identity before
starting work. The controller rejects a version mismatch or an unversioned
legacy response with a protocol error. It never falls back to shipping the
helper inline or accepting full stdout/stderr bodies. The node rejects requests
that do not name version 5. Enqueue requests
carry the controller's configured `daemon.poll_seconds`. After admission, the
holder waits for `command.json` for the basis lookup (30 seconds), bundle
preparation (300 seconds), bundle upload (300 seconds), and a polling margin of
`max(30, 2 × poll_seconds + 10)` seconds. These bounds match the controller's
local bundle operations without extending the admission budget. Direct SSH
transports use `ControlMaster=auto` and
`ControlPersist=5m`. Each configured box
gets a socket key derived from its name and exact `remote_exec` argv template;
the box configuration defines connection identity. SSH setup edits during a
session may reuse the existing master until it expires after five idle minutes.
Socket files live in the current user's mode-0700 `/tmp/gf-ssh-<uid>` directory
and use a 16-hex digest name. If the directory is unsafe or the path reaches the
104-byte macOS socket limit, the controller logs the reason and runs SSH without
multiplexing. Bulk transfers never use the shared master: source bundle uploads
(`transfer_bundle` and streamed `submit`) and explicit stdout/stderr `fetch`
downloads set `ControlMaster=no`, `ControlPersist=no`, and `ControlPath=none`
while retaining the pinned destination and host-key identity. Large bodies on a
shared master can be throttled by other sessions and consume the server's
per-connection session limit; a fresh connection keeps bulk bytes separate from
small control RPCs. Inline status tails remain bounded by the configured cap
(64 KiB per stream), and the protocol has no separate artifact download path.

Controller status checks for queued runs and active workloads honor
`daemon.poll_seconds`. The node's local token-file retry remains capped at one
second because it does not cross SSH and keeps a freed token responsive.

The controller reads lease status before deciding whether to start or withdraw
at the request's configured timeout: admitted or later leases continue through
the normal start/watch path, and only queued leases are withdrawn after that
timeout. Release and command start serialize on `command.lock`. If a holder
admits between the status read and release, release wins before command start;
the request then ends at its configured timeout without starting a local run.
Each daemon's cached helper source matches the controller code loaded by that
daemon; use the stop-update-start deploy order above so the controller and
helper are upgraded together.

### Bounded result streams

For every terminal state, including `died`, `status` returns the normal
exit/result fields plus
`streams.stdout` and `streams.stderr`. Each stream receipt contains
`available`, `size_bytes`, `sha256`, and
`tail: {text, bytes_base64, truncated, omitted_bytes}`. The text view is
UTF-8-decoded with replacement; `bytes_base64` preserves the exact tail bytes.
Legacy retained runs without a capture report `available: false` and the
SHA-256 receipt for an empty stream.
The configurable `daemon.result_tail_kib` defaults to 16 KiB and is capped at 64
KiB. The node hashes each file in bounded memory and retains only the requested
tail in the status reply.

The explicit node operation `fetch` accepts `stream: "stdout" | "stderr"`
and `last_kb`. Successful replies contain a gzip-compressed, base64-encoded
tail plus `truncated` and `omitted_bytes`. Requests above 256 KiB return
`status: "refused"` with the stream size, requested byte count, and cap; the
node does not silently clamp the request.
Fetch reads the existing retained body. It does not change the success/failure
count or age retention.

## Request and result flow

The worker writes a request JSON file atomically, validates and submits it,
then waits for the result file. The controller daemon processes independent
requests concurrently up to the sum of configured per-box token caps; node
admission applies the shared load and token limits. With `admission: "box"`,
the daemon checkpoints each submitted arm in its request file, keeps the
request queued while the node ticket waits or runs, and publishes the result
only after collection succeeds.

```text
worker -> requests/<request_id>.json -> laptop daemon
                                      |
                                      v
                         concurrent daemon workers
                                      |
                         shared token + load admission
                                      |
                         BASE then CANDIDATE (gate)
                                      |
                         results/<request_id>.json
                                      |
                         controller/worker reads verdict
```

Minimal request shape:

```json
{
  "schema": "goalflight.remote-ci.request.v1",
  "request_id": "request-<unique-id>",
  "kind": "gate",
  "command_id": "goalflight-full-gate",
  "command": ["python3", "-m", "pytest", "-q", "python/test_remote_ci_transport.py"],
  "base_sha": "<optional-base-commit-sha>",
  "repo_root": "<absolute-worker-worktree>",
  "cwd_relative": "tests",
  "caller_env": {"CI": "1", "TZ": "UTC"}
}
```

The laptop daemon adds `HEAD`, snapshot SHA, dirty state, selected candidate test
files for a base overlay, and the bundle path after it snapshots the tree.

`kind: targeted` runs only the candidate arm. A `kind: gate` request without a
command runs the configured matched pair; a command request normally runs one
candidate arm, while `--pair` sends the command together with `base_sha` and
routes it through `run_matched_pair`. The result is a JSON file with schema
`goalflight.remote-ci.result.v1`, `status` (`GREEN`, `RED`, `ERROR`, or
`LOCAL_FALLBACK_REQUIRED`), both arm records, sorted new/fixed node ids, and
measured hostnames. Each completed arm includes its `bundle_bytes` and receipt
with parsed pass/fail/skip counts. The wrapper returns the command's exit
status for a verified remote verdict. It returns the local command's exit
status only when `fallback: local` runs that command locally. With
`fallback: queue`, `LOCAL_FALLBACK_REQUIRED` exits 69 and does not run the
command locally.

The wrapper and remote command run in bounded sessions. In blocking mode, an
ambiguous remote outcome resolves locally only with `fallback: local`; with
`fallback: queue`, it exits 69 without starting a local process. In box mode,
the wrapper waits across host sleep using awake monotonic deadlines. If the
wrapper is withdrawn or gives up, it marks the spool request cancelled and the
daemon calls node `cancel`, releasing the ticket's basis hold. A daemon restart
re-adopts queued, running, or finished-uncollected tickets from durable request
state. Resident tickets are not reaped as orphaned runs.

### Resident box admission

The literal config value `"admission": "box"` enables resident admission; the
existing object value keeps blocking admission. The laptop selects a healthy
box, reads its confirmed bundle basis, builds an incremental candidate bundle,
and streams it through the existing node `submit` operation. The node verifies
and stores the bundle before publishing its numbered ticket and basis hold.
The daemon records the selected box, owner, basis, bundle path, and ticket key
in the request spool. After a restart, it retries an ambiguous submit
idempotently or polls the stored ticket key. Transport errors are non-terminal.
Laptop and node ticket deadlines use awake monotonic time, so sleep does not
consume the wait budget.

For ordinary targeted and matched-pair requests, the daemon pins the requested
commit SHAs from the project checkout and builds the same resident bundles;
matched arms keep separate bundles for their base and candidate commits.

After each submit or non-terminal status poll, the daemon returns an internal
`SUBMITTED` state to its scheduler without publishing a result file. It polls
again after `daemon.poll_seconds`, allowing other queued requests to be
submitted. A terminal receipt and bounded stdout/stderr tails are fetched from
the node's retained result body before the final result is written once.

If collection fails after a resident lease is released, the daemon keeps the
request `SUBMITTED` and retries collection with 1, 2, 4, and 8 second backoff.
It allows at most five collection attempts or ten minutes from the first
failure, whichever comes first. The retry count, deadline, workload return
code, and last collection error are stored with the resident arm, so a daemon
restart continues the same bounded retry. After the bound, the daemon publishes
`LOCAL_FALLBACK_REQUIRED` with `fallback_reason: "missing-output"` and an arm
status of `missing-output`. A known workload exit code remains on that arm. If
the node reports `died` without a known exit code, the arm keeps return code 2
and the error begins `exit-unknown, output missing`; other collection failures
begin `missing-output:`. Receipt hostname or digest validation errors remain
setup failures and are not retried as missing output.

The remote wrapper returns 69 for `missing-output` and asks the caller to retry
remotely; it does not run the command locally. Single-arm output retains the
daemon result and its workload exit code. Matched-pair `--json` output includes
each arm's status and return code, plus its receipt or missing-output reason,
and preserves the daemon's terminal result file. Pair failure differences are
not reported when either arm has no receipt.

## Node admission and recovery

Every project sharing a physical box uses the same node managed root and
P-core/token defaults. Under `<managed-root>/admission/`, one numbered ticket
queue orders all projects. One node flock token is held for each active run.
Admission is allowed while either measured CPU use is below 95% or load1 is
below twice the physical core count, provided a token is free and the host
memory/CPU floor does not refuse capacity. A box is full only when CPU use is
at least 95% and load1 is at least twice the physical core count. This is the
owner rule (2026-10-19). The checked-in 28-core Studio config sets each token
cap to 28; project configs may set a different cap. Box choice ranks
eligible measured headroom and rotates ties across boxes. The configured
expected hostname is required and checked during placement probes. The health
response also reports the server-side address from that SSH connection's
`SSH_CONNECTION`; the controller pins enqueue, status, start, watch,
cancellation, cleanup, re-attach, and reap operations to that address. The
SSH transport compares `ssh -G` output for the configured alias and pinned
address using the `remote_exec` options on both sides of `{host}`. A difference
in any effective option other than `hostname`, `hostkeyalias`, `controlpath`,
`controlmaster`, or `controlpersist` refuses the pin; the pinned command sets
the latter four options itself. Pinned connections preserve verification of the
configured server; verification failures refuse the run. The enqueue lease must
report the same measured hostname and peer address before the controller starts
work. On completion,
the daemon verifies that the status sample and receipt agree on the measured
hostname, then retains the receipt if that host differs from the expected one.
The receipt records `box_id` and `expected_hostname` for the admitted placement
and `measured_hostname` for the host that ran it. Python, Node, and Git
are checked before admission; a missing tool makes the box ineligible.
Command requests bootstrap a cached venv from `test_requirements`, hashing
recursively included `-r`/`--requirement` and `-c`/`--constraint` files plus
interpreter identity. A project profile can instead select
`environment.project_file` from the checked out tree; the file content,
selected extras, and interpreter identity key that venv, and the node installs
only the selected dependencies inside it. Each project run clones that cache
into its lease scratch directory, installs the checkout editable with
`--no-deps`, and removes the private venv when the lease ends. The profile
receipt records whether the private environment used an APFS clone or a full
copy fallback. Receipts expose each active exact version or Git commit under
`pinned_packages`, with the installed version or commit and a match flag.

Projects can define named non-pytest command profiles in
`runner.command_profiles`. Each command ID maps to exactly two argv items: a
Python interpreter and a script path relative to the checkout. A caller must
provide that prefix exactly and may append arguments. The script is resolved
inside the prepared checkout and runs through the same seat and lease path as a
pytest command. Its receipt reports the exit code and captured stdout and
stderr paths; it omits JUnit counts. The exit code determines pass or fail.

```json
{
  "runner": {
    "command_profiles": {
      "validate_sources": [
        "python3",
        "source-ops/tools/validate_sources.py"
      ]
    }
  }
}
```

Each box and repo has one bare mirror under
`<managed-root>/repos/<repo>/mirror.git`, immutable base trees under
`bases/<commit>`, and an atomic `bases/current` commit pointer. Seats persist
between leases. Each lease checks out the requested commit, cleans ignored and
untracked outputs, and reapplies overlays and sibling links. Sparse checkout,
initialized submodules, an unusable checkout, or a failed update forces a
re-mint from a clean base. Legacy unstamped generations are rebuilt before use.
New bases carry a format stamp beside the generation, outside the checkout.

Minting uses a same-volume APFS clone, with a deadline-bounded plain-copy
fallback. Each seat has its own Git metadata and index, with object alternates
to the mirror. The lease records `in-place`, `apfs-clone`, or `plain-copy`.
Active leases pin the workload commit and mint-base commit separately, as well
as bundle prerequisites. Seats age from their recorded mint time and re-mint
from the newest base after seven days. An unchanged current base is refreshed
with the same clone/copy path; the seat's new mint time prevents repeated
age-out on the next lease. Healthy idle seats retain their checkouts and pin
their mint bases, subject to the bounded base-generation retention policy.

The remote watcher uses three bounded phases. Setup has a 300-second budget,
execution allows `runner.timeout_seconds` of process-tree CPU time, and
finalization has a separate 300-second budget to collect the node's result
after execution or cancellation. The node's default wall backstop is
`max(3 × runner.timeout_seconds, runner.timeout_seconds + 6 hours)`; a command
override's `wall_timeout_seconds` replaces that backstop for its runs. CPU time
tracks workload independent of Studio co-tenancy; wall time is the escape hatch
for a wedged workload that consumes no CPU. The node reports whether the CPU or
wall limit fired, elapsed wall and CPU seconds, and the last stdout byte count.
Its lease heartbeat lets the client wait through the configured wall cap while
the node continues to report admitted execution; a stale heartbeat restores the
bounded result deadline. The client never treats an accepted node run as safe
for local fallback.
The node starts its 300-second setup budget after receiving the command. This is
separate from the workload timeout, so a short workload timeout cannot cut off
provisioning and a long workload does not extend provisioning indefinitely. The
controller gives local snapshot creation a separate 120-second budget, then
starts the remote admission wait after the snapshot is ready. A request already
stale in the local daemon queue is still refused before snapshotting; snapshot
time does not consume the Studio admission budget. Basis lookup, bundle creation,
and bundle transfer each use their own bounded operation budget. The
shared setup budget covers pool-lock wait, mirror fetch, base materialization,
seat clone and replacement cleanup, and lease-safe GC. Setup subprocesses stop
at the same deadline; recursive removal and GC check it while processing
entries. Expiry returns `status: setup-failed` with
`setup_failure_type: setup-timeout` and `command_started: false`, including
when the pool lock remains held.

The node writes durable PID + incarnation token + run directory before it
accepts the command. The workload runs as a detached child with its own
session and process group; stdin is detached and stdout/stderr go to the run
files. The parent records the child's PID, start token, and process group in
the lease and fsyncs both identity records before opening the command gate.
The command and its descendants inherit a unique
`GOALFLIGHT_REMOTE_CI_LEASE=<lease-id>` marker. Cleanup scans same-uid process
arguments with macOS `KERN_PROCARGS2`, checks each match against its PID and
kernel start token, and also scans the recorded process group for ordinary
children. It signals each verified PID, then repeats the census and holds
capacity until both proofs are empty. An incomplete or unreadable census
stays `draining`.

`admitted`, `running`, and `draining` reserve the token index and slot whether
or not the flock is still held. Closing a file descriptor does not release
capacity. One host-level authority file pins the managed root; a second root
on that box is rejected. Reaping and lease listing read node state through the
same `remote_exec` primitive, including leases still stored under
`<managed-root>/admission/runs/` from the layout before runs moved to
`<managed-root>/runs/`. There is no controller-side copy of the lease and no
request-state mirror. A live owner that has dropped the lease releases it on
its next reap or admission wait. Another host still treats that live owner as
busy. An admitted holder that never receives a command or release drops the
token after 30 seconds. A holder killed before the workload starts is released
on the next admission once the slot is proved empty. A dead holder is reaped
immediately when its group can be verified and killed. `clear` does the same
before the deadline and appends an audit line.

Cancellation checks all identity fields, requires `expected_owner`, and asks
the proven holder to terminate verified process incarnations for that lease.
It never signals a guessed PID. A stale owner cannot cancel a lease owned by a different
controller. Reaping also requires proof that the owning controller is dead
before it cancels a live holder; liveness from another controller host or an
unavailable probe is unknown and cannot authorize that cancellation. Cleanup
is scoped to the lease marker and its recorded process group, so a stale reap
cannot kill the next occupant. A descendant that clears its marker, starts a
separate session, and leaves the managed seat can escape both process censuses;
a process still using the seat as its current directory continues to block
release through the existing cwd check.

Older leases with `launch_label` continue through the launchd listing,
coalition, cancellation, and GC compatibility path until those leases drain.
New runs do not call `launchctl submit`. Health, enqueue, and status each run a
bounded reap pass for process-group leases, so their recovery does not depend
on the resident GUI admit-loop agent. The launchd compatibility path remains
available through explicit clear and GC operations. Node health depends on the
configured Python, Node, Git, and load checks, not a GUI login.

Rollback caveat: an older node helper cannot reap a
`launch_method: process-group` lease and fails closed, leaving its token and
seat reserved. Before rolling back the helper, clear every such lease with the
current helper using its run directory and lease token, then confirm status is
`released`. If rollback has already happened, reinstall the current
content-addressed helper and run the same clear/status sequence. Do not delete
the lease or free its token by hand.

To check detached survival on a node, use the currently installed
content-addressed helper from `<managed-root>/helpers/remote-ci/` and run both
phases through SSH. The first SSH call exits after launching the workload; the
second waits for its receipt and confirms the process exited:

```sh
NODE_HELPER='<managed-root>/helpers/remote-ci/goalflight_remote_ci_node-<sha>.py'
MANAGED_ROOT='<managed-root>'
TEST_ID=$(ssh ci-host "python3 '$NODE_HELPER' survival-test --managed-root '$MANAGED_ROOT' launch" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["test_id"])')
ssh ci-host "python3 '$NODE_HELPER' survival-test --managed-root '$MANAGED_ROOT' verify '$TEST_ID'"
```

Finding: remote worker dispatch started on a Studio may still need a GUI login
and an unlocked login keychain for its credentials. This node workload change
does not alter that dispatch path.

Each repo's seats are `repos/<repo>/seats/s-01`…`s-N`, not a checkout per SHA
and not under `$HOME`. The controller passes `repo` from its config (omitted
means `default`). Slot bookkeeping remains in `repos/<repo>/slot-meta/`, outside
the checkout. A seat is re-created from the current immutable base before each
run. The result index and its directory are fsync'd on every append, before a
body can be deleted. Released run bodies are capped by age and count;
`results/index.jsonl` keeps one line each. Token sentinel files are not deleted.
A conflicting cap still refuses enqueue; list and reap do not, so a corrected
config can recover.

The node's `gc` operation and resident admission loop also run a bounded
payload pass. It keeps admitted, queued, running, cancelling, unreadable, and
unreconciled leases untouched. A released lease is eligible only after its
result is durably indexed and six hours have passed since release. That grace
exceeds the 8,820-second maximum client result deadline, while the indexed
result receipt and capped stdout/stderr tails remain available for late status
and fetch requests. The pass removes the source bundle, leftover workload
scratch, and an obsolete seat checkout only when the free slot marker still
names that lease. A healthy persistent checkout with a valid recorded mint
base survives this six-hour cleanup. It caps stored stream files to the configured result tail and keeps
lease/result/exit metadata. Whole run bodies retain the existing success/failure
ages and count caps (seven days for success, fourteen for failure).

Each pass stops at eight seconds or 2 GiB of logical file bytes. Dry runs report
the same candidate byte totals by class. Repository GC keeps the current base,
the two newest generations, and every lease-pinned generation; it removes older
unpinned generations under the repo pool lock. The resident admission loop
repeats GC every ten minutes.

A finished run names one of four outcomes in `result.json` `status`. They are not interchangeable, and a capacity refusal is never a dead workload:

| Outcome | `status` | exit | Meaning |
| --- | --- | --- | --- |
| Refused to start | `capacity-refused` | 75 | Retryable. Memory or CPU floor, or the pool cannot start the job. Not death. Exit 77 is not used. |
| Workload died | `died` | the process exit, or 2 when the process never produced one | A verified command exit is a RED verdict. If the exit is unknown or the box is unverified, the wrapper falls back locally. |
| Cancelled | `cancelled` | 130 | An owner cancelled the run. |
| Deadline | `killed-by-deadline` | 124 | The CPU or wall limit passed; `deadline_kind` is `cpu` or `wall`, with elapsed wall/CPU seconds and the last progress byte count. |

The host guard refuses a start by writing `<managed-root>/admission/resource-floor.json` as `{"refuse": "capacity"}`. The node does not exec, frees the token, and records `capacity-refused`. A normal completion is `status: completed` with the workload's exit code.

Receipts must contain the answering node's measured hostname. Health returns
node-measured load, hostname, and actual token locks. Shared live caps reside
at `<managed-root>/admission/caps.json`.

Config v2 replaces local token/lease registries and operation-specific
watch/collect/cancel commands with one transport primitive and node supervision.
The disconnected automatic chunking helper and its unused settings were
removed. Bounded selections and explicit `-v` remain project policy.
See [the runbook](../docs/remote-ci-runbook.md) for the complete schema,
migration, identity fencing, and recovery commands.

## Patch a Studio

A cordon marker belongs to the Studio user's `~/.goal-flight/remote-ci-cordon.json`,
so it is shared by every project using that box and survives reboot. It remains
in place until `uncordon` is run. Cordon and uncordon use the configured SSH
route, pin it to the responding peer address, and check the measured hostname
against the box's `expected_hostname` before changing the marker. They do not
wait for a project drain or a configuration swap.

Use the installed skill's wrapper and point it at a project config containing
the target box. This works from any current directory:

```sh
REMOTE_CI="$HOME/.goal-flight/skill/bin/goalflight-remote-ci"
CONFIG="/path/to/project/.goal-flight/remote-ci.json"
BOX=example-box-3
"$REMOTE_CI" --config "$CONFIG" cordon "$BOX" --reason "macOS security update"
"$REMOTE_CI" --config "$CONFIG" cordon-status "$BOX"
```

Upgrade the remote-CI client daemons for all projects before cordoning. Older
clients do not recognize the additive cordoned health flag; with only a
cordoned box available, they report an unknown health probe and cannot queue
through that box.

Repeat `cordon-status` until it reports `"empty": true` and
`"in_flight_count": 0`. The node reads its own lease state, including work
from every project; queued, admitted, running, draining, and active uploads
remain visible. Cordon rejects new admissions with reason `cordoned`, while
work admitted earlier finishes normally.

Install the update through the Studio's normal authenticated maintenance
route:

```sh
ssh <studio-ssh-alias> 'sudo softwareupdate --install --all --restart'
```

After it reboots, verify that `cordon-status` still reports the marker. The
command checks the measured hostname against `expected_hostname` before it
returns. Then return the Studio to the pool explicitly:

```sh
"$REMOTE_CI" --config "$CONFIG" uncordon "$BOX"
"$REMOTE_CI" --config "$CONFIG" health
```

Health reports a cordoned box with status `cordoned`, which is an unavailable
placement rather than a health failure. The additive v5 node response also
uses `status: unknown` and `reason: cordoned` for older clients, so they skip
the box without treating the normal response as a transport failure. When the
project has a remote-CI config, `goalflight doctor` also lists cordoned Studios
as informational status lines.
