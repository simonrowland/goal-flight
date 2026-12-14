# Changelog

Notable changes to the goal-flight Claude Code skill. Format loosely follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions are
incremented when meaningful skill behaviour changes.

## [Unreleased]

## [1.7.8] - 2026-12-13

### Fixed

- Retire eligible worker seats after six hours. Reclaim idle worker homes and
  dispatch scratch sooner while respecting active sessions, occupancy locks,
  and cleanup holds.
- Keep the published default copy-on-write template available and reuse exact
  templates without rebuilding. Replace divergent seats when assigning them
  to new dispatches and preserve recoverable checkout payloads.
- Verify copy-on-write payloads when publishing templates, then seed new seats
  from the verified Git index. Disable checkout hooks and filesystem monitors
  during seat population and make clone refusals retryable. Publish templates
  only during explicit refresh and apply checkout-attribute changes on clones.
- Bound seat preparation and cleanup by launch deadlines. Retry timed-out
  preparation and preserve the checkout when a replacement cannot be made.
- Exclude disposable ignored files from remint archives, reclaim eligible
  snapshots under slot locks, and retry interrupted recovery manifest writes.
  The host-wide retention budget protects recent snapshots.
- Redact known credential values from Remote CI output. Apply rsync deltas
  to a shared base and reap unused transfer templates.
- Fix stale dispatch resume and withdrawal checks. Account for worker
  descendants when enforcing memory limits.

### Added

- Remote CI can run a configured command from the checkout root and verify its
  exit status. Configured commands pin the default-branch revision at submission.
  General matched runs use the supplied base SHA.

## [1.7.7] - 2026-12-08

### Added

- Muse is available as a worker adapter, with version and update checks.

### Changed

- **Remote CI.** Project runs now use isolated, tree-pinned environments. Snapshot
  transfers reuse bounded bundles and versioned policy caches; terminal receipts
  survive retries and worker loss, and cleanup releases old run payloads safely.
  Placement waits for capacity and drains, honors configured box restrictions,
  and reports progress and command refusals clearly.
- **Worktree seats and reaping.** Copy-on-write seats can be refreshed and
  re-minted while preserving shared data. Recovery checks checkout identity,
  quarantines incomplete seats, and retains work when ownership or occupancy is
  uncertain. Home and seat reapers advance incrementally and expose sweep
  progress.
- **Dispatch.** Dispatch records preserve writable custody and dirty-seat state.
  Late holds and interrupted workers recover without treating a live process as
  failed, and long output tails can provide dispatch-bound completion evidence.
  Admission and cleanup use bounded waits and stronger process identity checks.
- **Upgrade notes for 1.7.6 users.** Dispatch admission now uses a 10 GB free
  space floor and waits up to 1800 seconds
  (`GOALFLIGHT_DISPATCH_DISK_FLOOR_WAIT_SECONDS`) before refusing. Codex worker
  homes are retained for 24 hours of awake time and then deleted; resuming an
  older session after deletion fails with `rollout missing`. Copy-on-write seats
  are enabled by default when `seat_cow_templates` is absent. When CoW is
  optional, a slow or failed population can fall back to a plain checkout;
  operations requiring CoW return a retryable failure. Scratch retention is
  one day, the low-space threshold is 50 GB, and the removed
  `--scratch-expire-resumable-days` flag is no longer accepted.
- **Controller tools.** Status reports expose worker liveness, session and
  worktree details, and reconcile eligible terminal output. Fleet status handles
  queue entries removed during a read, while controller commands warn about
  stale development checkouts and bound remote probes.

### Known issues

- Seat population can be slow on large repositories. A fix is planned for 1.7.8.

## [1.7.6] - 2026-10-27

### Added

- Copy-on-write worktree seats. With `seat_cow_templates` enabled for a
  repository in the machine-local capacity profile, new seats and clean
  same-base reuses are cloned from a per-repository template with APFS
  `clonefile` instead of a full checkout, so a warm seat costs little more
  disk than its own changes. Each seat records how it was populated; a reuse
  that changes the base commit or has tracked changes skips cloning and says
  so, and any filesystem problem falls back to an ordinary checkout. Removing
  the setting reverts new seats immediately. A separate idle-seat pass shares
  identical clean files between existing seats.
- Workers route test and CI commands to the remote boxes through
  `goalflight-remote-run` (exported to workers as `GOALFLIGHT_REMOTE_RUN`).
  The laptop daemon snapshots the worktree, including modified and untracked
  non-ignored files, without touching the worker's index or branch, ships an
  incremental bundle against the box's confirmed basis, and returns a receipt
  with pass, fail and skip counts and failure details. Sandboxed workers submit
  through a spool and never contact the boxes directly. Any failure before a
  verified remote result runs the command locally and records why. When
  `GOALFLIGHT_REMOTE_RUN` is unset, commands run locally.
- Matched-pair remote runs: `goalflight-remote-run --pair --base <sha>` runs
  base and candidate on one box and reports candidate-only failures.
  `--recheck N` reruns each candidate-only failure and classifies it as a
  regression, a flake, or failing at base. A pair that cannot finish remotely
  is refused rather than mixing a remote arm with a local one.
- Resident remote admission. With `"admission": "box"`, the laptop daemon
  streams the snapshot to a box and returns to its queue while the box admits
  and runs the ticket; results are collected on later passes, survive daemon
  restarts, and an accepted ticket is never re-run locally.
- Per-project remote CI. Each project gets its own daemon and spool, an
  optional host allowlist, and opt-in profiles that pin a virtual environment
  with exact requirements and install base overlays before tests start. A
  worker can no longer pick up another repository's remote CI configuration.
- Graceful remote CI daemon drain: writing the daemon's PID to its
  `drain.request` file makes it stop claiming new requests and finish the ones
  it owns, so a replacement can be started without dropping work.
- Workers can ask the controller a question mid-run with
  `steer --wait --question-kind USER-NEED` from inside their sandbox. The
  question and its reply are durable: a timed-out wait ends with a `!BLOCKED`
  marker naming the wait id, and a later reply can be delivered on resume.
  Codex workers also receive steer messages between turns through a delivery
  hook.
- `goalflight_dispatch.py final <id>` prints a dispatch's final assistant
  message and terminal marker, and reports when the message boundary is
  uncertain. `release-seat` releases a terminal dispatch's seat once its work
  has been integrated.
- Controller cadence. `supervise` prints a short, read-only pulse on startup
  (lane, ready tasks, capacity, due duties and an idle reminder), and
  `goalflight_cadence.py due` lists recurring duties such as a remote CI audit
  and periodic review sweeps. A duty left at twice its period prints a wake
  line for its owning controller. New templates cover a refactor and duplicate
  scan, a task-store audit and a tooling friction survey.
- Opt-in listener wake modes. `GOALFLIGHT_WAKE_MODE=gated` skips full journal
  passes when the journal has not changed; `notify` (experimental) also wakes
  on filesystem events. The default `poll` is unchanged.
- A process census and a conservative orphan reaper for stray listener
  processes, and `goalflight_reconcile_prelaunch.py` for dispatches that
  failed before their worker started.

### Changed

- Bounded disk retention. The drainer starts one retention sweep per hour in
  the background. It removes idle dispatch scratch after six hours (one hour
  when free space is low), expires inactive resumable scratch after three days,
  trims caches from worker homes idle for two hours, archives orphaned worker
  sessions after seven days, and keeps only recent task and dashboard
  snapshots. Every removal is rechecked against a fresh view of running
  processes immediately before it happens, and anything whose owner or age
  cannot be proven is kept.
- Dispatches refuse to launch when free space is below 20 GB, checked once as
  each launch path starts.
- Worker temporary files, clones, logs and browser profiles go into the
  dispatch's own retention-managed scratch directory (`$TMPDIR`) instead of
  `/tmp`.
- The controller message streams are owned per project, so two projects can no
  longer collide on a stream name. Fleet-wide streams such as the capacity
  advisory are explicit, and posting to a placeholder stream id is refused.
- Controller labels are validated when a controller registers and on every
  write, and the controller roster heartbeat is refreshed whenever the lease is
  renewed.
- Reviews of dispatch or watcher changes must name the test modules they
  affect, and the deploy gate runs exactly that set. The read-only review guard
  is more precise about what counts as a write.
- Dispatch prompts state the worker's sandbox limits and whether it is expected
  to commit, derived from the launch profile actually used.
- Remote CI runs are pinned to the verified host that accepted them, transient
  SSH and connection-sharing failures are retried with a bound, and a box whose
  health cannot be determined is marked unknown and skipped for placement
  rather than treated as healthy or dead. The remote protocol is now version 5.

### Fixed

- State files survive the macOS temporary-file cleaner. macOS deletes files
  under `/tmp` that have not been read for about three days, which could remove
  ledger records and daemon locks during a quiet spell. The drainer now
  refreshes access times under the state directory once a day without changing
  modification times, so retention ages are unaffected.
- Remote CI status and enqueue calls no longer time out behind cleanup. Each
  node pass reuses one process census, census work and deletions per pass are
  capped, and a census that returns partial output with harmless warnings is
  accepted instead of reported as unknown.
- Resume returns to the dispatch's own seat. A resume is no longer refused as
  its own holder, the occupancy lock taken before admission is handed through
  the pool, captive and ACP paths, and a recycled seat can be resumed again.
- A Codex resume stays on its source session. An unrelated broken session
  lineage no longer refuses every resume, a mismatched session handle is
  refused, and parent-linked launches keep their parent session. Session
  history is cloned rather than copied where the filesystem supports it.
- Seat reclamation and admission. Stale and legacy seats are reclaimed when
  their holder is proven gone, seats whose holder cannot be identified are kept,
  stale worktree registrations are left for cleanup instead of being repaired
  in place, and seat capacity is enforced the same way on every launch path.
- Capacity handling. Expired capacity leases are reclaimed only when their
  worker is proven dead, a capacity refusal is attributed only to the attempt
  that wrote it, and usage headroom is rechecked after capacity admission, so a
  launch whose headroom ran out while it waited is refused before it starts.
- Dispatches that never launched are closed or withdrawn cleanly, terminal
  outcomes recorded in the journal are reflected in status, and a worker's
  messages are kept and delivered later when the journal is temporarily
  unavailable.
- Dispatch state and liveness checks survive host sleep: deadlines use awake
  time, and a controller waking from sleep re-verifies holders before sweeping
  them.

## [1.7.5] - 2026-10-01

### Changed

- Codex workers and reviewers launch with the plugins feature off
  (`-c features.plugins=false`). A fresh worker home no longer downloads the
  plugin catalog on every dispatch: measured about 3 MB per home instead of
  about 28 MB, with no fallback checkout. One shared helper supplies the
  argument to the dispatcher, the ACP launcher, review jobs and the test
  spawner, and the documented hand-run review recipes match what the
  dispatcher runs.

## [1.7.4] - 2026-09-30

### Added

- Operator model policy in the machine-local capacity profile.
  `refused_models` maps a model id to a suggested replacement (or `null`), and
  `agent_model_allow` maps an agent family to allowed model glob patterns; a
  model outside the patterns, or no explicit model, is refused. Matching ignores
  case, and an absent key adds no restriction. The check uses the model the
  launch will actually run (a model named in raw `--` argv wins over `--model`)
  and covers dispatch, resume, ACP, review-job and fleet launches, before any
  dispatch record is written. A malformed profile now refuses these launches
  instead of being ignored. Fleet launches of an agent with an allow list are
  refused; use a local launch.
- Pooled worktrees can be sparse checkouts. `seat_sparse_pattern_files` in the
  machine-local capacity profile maps a project root to an absolute non-cone
  sparse-checkout pattern file, which must include `/*`; the repository must
  enable `extensions.worktreeConfig`. Only newly created worktrees become
  sparse, and any setup problem falls back to a full worktree with a warning.
  Reclamation does not count skipped paths as dirty, and quarantine saves
  changes under skipped paths before a reset.

### Changed

- Writer dispatches no longer run in the project root unless `--in-place` is
  given. `--cwd <project root>` previously implied in-place; for writers it is
  now refused, as is any directory in the main checkout that is not a pooled
  worktree. The refusal is permanent and happens before a worker or worktree is
  created. Resume replays the recorded arguments and follows the same rule.
- Cursor read-only dispatches use the CLI's native read-only mode: `--mode ask`
  (or `plan`) with `--sandbox enabled`. `--force` is now passed only to writers.
  The dispatcher checks that the installed `cursor-agent` offers those options
  and refuses the launch if it cannot confirm them. Raw `cursor`/`cursor-agent`
  argv and Cursor over ACP are refused for read-only dispatches.
- Workers share one uv package cache (the user's `~/.cache/uv`) instead of
  filling one per worktree; the dispatcher sets `UV_CACHE_DIR` on every launch
  path. Only writable worker profiles can write to it. Read-only workers keep
  their read-only sandbox, and no write access is granted when the cache path
  is a symlink.
- Remote CI installs its node helper once, under a name derived from its
  SHA-256, and reuses it instead of sending it with every call; a missing or
  changed copy is reinstalled atomically. SSH connections to a node are reused
  for up to five idle minutes. The controller-to-node protocol is now version 3.
- Remote CI polls queued and running jobs every `daemon.poll_seconds` (default
  5) instead of once a second. A completed status returns the size, SHA-256 and
  a bounded tail of stdout and stderr rather than the full output; the tail is
  16 KiB by default (`daemon.result_tail_kib`, at most 64). After admission the
  node waits `max(30, 2 × poll_seconds + 10)` seconds for the controller's
  command instead of a fixed 30, so the admission outlasts the controller's next
  poll.
- Fleet ferry and salvage transfers are bounded. Files over a per-file cap
  (default 100 MiB, `--max-file-bytes`) are refused whole and reported, never
  truncated. Salvage skips untracked pytest temp trees, `.pytest_cache` and
  `.pyc` files under `__pycache__`, but always transfers tracked files,
  including dirty ones; `--include` forces a path through. Direct ferry sends
  exactly the requested paths, subject only to the cap. rsync compresses on the
  wire. Receipts and manifests are now v2 with an `incomplete` flag, incomplete
  transfers exit with status 3, and `salvage-complete` does not release its
  lock from an incomplete manifest.
- The ferry sends its node-side preflight code over SSH with each call instead
  of running the copy checked out on the node, so the local machine and remote
  nodes can no longer disagree about the preflight contract.

### Fixed

- Admission to a pinned pool worktree is bounded. A writer whose `--cwd` names
  a held worktree waits up to `--capacity-wait-s` (at most 120 seconds; no wait
  by default), then is refused with the holder and its liveness and leaves no
  ledger entry. Queue and fleet retries treat that refusal as temporary. A
  resume whose pinned worktree is held no longer switches to a different one.
- An inherited worktree lock is verified before it is trusted, read-only runs on
  a pooled worktree take their own shared lock at the review base, and ACP runs
  pinned to a worktree now run inside it. ACP admission refusals are reported as
  permanent and keep the status file.
- The usage check for a pinned or re-checked Codex account probes only that
  account and uses the full 20-second probe timeout instead of 8 seconds. A
  refusal names the condition it hit and the time spent.

## [1.7.3] - 2026-09-26

### Added

- Fast search across all refs: file contents are searched once per distinct
  blob rather than once per ref, history search is bounded, and a search that
  hits its time limit returns the matches found so far marked as truncated.
- A per-process memory backstop for worker process groups. The default ceiling
  is 6 GB on large hosts (min(6 GB, max(4 GB, 5% of RAM))), derived from host
  measurements that separate legitimate worker processes from runaway history
  searches; only the dispatch's own descendants are ever signalled.
- A tracked `pre-push` hook that refuses pushes whose commits add or change
  files under `docs-private/`. It also runs the machine-local
  `.git/hooks/pre-push`, which `core.hooksPath` previously bypassed.

### Changed

- `docs-private/` is no longer tracked. The files stay on disk; the directory
  was already listed in `.gitignore`.
- Re-dispatching the same task after a failed or withdrawn attempt reuses the
  existing task item. A task with a live attempt needs `--force`, a completed
  task can be reopened with `--force`, and work from an attempt that advanced
  is pinned before the attempt is released.
- The worker account is re-checked after a capacity wait, so an account that
  reached its limit, went stale, or reported a future-dated probe during the
  wait is not used. Resumes validate their account before any ledger or
  capacity side effect.
- The end-of-dispatch worktree report is off by default
  (`GOALFLIGHT_WORKTREE_GC_ON_TERMINAL=off`). When enabled it runs detached with
  a deadline, after the dispatch has printed its final outcome.

### Fixed

- The capacity lock stays held by the native worker process, so capacity is
  released when the worker exits rather than when an intermediate launcher does.
- Worktree reclamation fails closed: a dispatch's recorded working directory
  counts as ownership, the final ownership check and removal happen under the
  ledger lock, and repository probes are bounded by the reaper's deadline.
- A pinned account that is not configured is refused before anything is
  written: no dispatch id, status file, or ledger record is created. Account
  health probes still run after the worktree-occupancy check, so an occupied
  writer is still recorded as such.
- Worktree seat resets no longer fail with "argument list too long" in
  repositories with tens of thousands of refs. The check that a reset keeps
  every unique commit now reads the ref list from standard input.
- Read-only dispatches queue for the read-only allocation lock instead of
  failing after 30 seconds. The wait defaults to 540 seconds
  (`GOALFLIGHT_READONLY_ALLOCATION_WAIT_S`), and the work done while holding
  the lock gets its own deadline once the lock is acquired.

## [1.7.2] - 2026-09-25

### Added

- Added `/goal-flight traffic` for live workers grouped by model and
  controller, with warnings for sol/astra overuse and a separate unverified
  identity count; `/goal-flight usage` points to it.
- The installer ensures a usable `rg` is available; doctor reports its path
  and warns when it is only available inside another tool's private directory.
- Grok workers now receive `--reasoning-effort`, validated against the models
  available in the account catalog.

### Changed

- Read-only reviews reuse worktrees instead of duplicating them. A review first looks for a registered pooled worktree already at the review base with a clean tree and takes a shared hold on it; only when none matches does it fall back to a detached checkout, and that fallback is shared by every read-only dispatch at the same commit. A writer cannot be admitted to a tree a reviewer is holding, and reviewers still share a tree with each other.
- Worktree locks are identified by a durable registration record (device and inode) rather than by pathname, so a lock file replaced underneath an allocator is no longer mistaken for the original. Locks created before the registry existed are adopted into it on the first exclusive open, which is the only moment at which no other holder can be present; until a lock is adopted it is treated as busy rather than reclaimable. Existing installations need no migration and no operator action.
- Capacity is enforced per provider account as well as per engine pool (codex 30 and grok 50 sessions per account by default; configurable in the machine-local capacity profile). Existing engine-wide reservations migrate to their accounts.
- Dispatch-ledger status reads recent records and archives old ones instead of rereading full history; liveness probing is combined and retries back off.
- Worktree pool: writable dispatches share one repository-wide pool (default 15 worktrees) across controller labels, with safe reclaim, dirty-tree quarantine before reset, and read-only ACP dispatches never taking an exclusive worktree. Agent-facing text says worktree/account/session instead of seat; old flags remain as deprecated aliases. Downgrading to an earlier release returns to per-label worktree limits.
- `resume` reattaches to the live controller for the dispatch's recorded label after a controller restart or reboot, instead of refusing on the original launch's controller process; a different label's controller is refused.
- Grok resume prefers the recorded account and falls back to another healthy account by carrying the local session over, instead of refusing.

- `resume` accepts `--model` and `--reasoning-effort` overrides. The selected values replace the recorded launch values and are retained in the child ledger and status projections.
- Doctor warns when a readable Codex seat-state snapshot has seats but its newest per-seat probe is more than 30 minutes old, including the daemon log path.

### Fixed

- Worktree safety checks no longer risk an indefinite Git pipe deadlock:
  dispatcher checks use file-backed stdin and bounded timeouts, fail closed,
  and report a named reason.
- `supervise` no longer treats a failed or timed-out process listing as proof that no supervisor is running. The listing budget is raised and bounded with retries, an indeterminate result stays indeterminate, and callers neither arm a second wake pool nor release a live generation's listeners on it. Previously a listing that timed out under load was read as absence, which left controllers running with no wake coverage while reporting healthy.
- A worktree is reclaimed only when its previous holder is in a terminal ledger state and its worker process is proven gone by process identity (pid plus start token, because pids are reused). Every indeterminate answer retains the worktree instead of reclaiming it: unreadable metadata, an unreadable or empty ledger, an unregistered lock, or a checkout whose presence cannot be confirmed. A checkout that cannot be confirmed present is no longer treated as absent.
- Account validation runs before any dispatch side effect on every launch path.
- Unknown liveness evidence from a failed process probe is reported as unknown (never live or dead), so pending sidecars are not settled on it.
- Controller registration refuses volatile temporary project roots and doctor warns about existing registrations that point to them or missing roots.
- Read-only Grok reviews on macOS now keep a shell for repository inspection
  while Seatbelt denies project writes; non-macOS retains the `--deny Bash`
  fallback. Read-only review dispatches now prefer an existing pooled worktree
  that already matches the review base and is clean, holding it shared rather
  than exclusively, so a reviewer no longer cuts a second copy of a tree a
  writer has just built.
- Resume account selection uses the normal Codex resolver before creating the child ledger, so an explicit host login follows the same resolver path as a fresh dispatch and an unresolved account leaves no child claim. Explicit-account resumes build a child-owned Codex home and copy the parent's rollout while the source-home lock is held; capacity is charged to the resolver's effective account and the resolved preflight is reused by the launch handoff.
- A resumed dispatch whose recorded pool seat was recycled now validates its resume-lineage `worktree/<dispatch-id>` (or legacy `seat/<dispatch-id>`) branch and reacquires a free seat at the recorded head or a descendant committed on that branch. Missing checkouts, foreign or divergent branches, and recovery refs recorded for that dispatch at reclaim time are refused without touching another dispatch's seat; hot and archived reclaimer rows are inspected, and the recovery ref plus one restore command are named so the operator can recover it. Deleted checkout registrations are pruned only after the path is proven absent.

## [1.7.1] - 2026-09-23

### Added

- Journal-host mail RPC (`scripts/goalflight_mail_rpc.py`) so a Grok Bot
  controller can peek, drain, and post through `goalflight_messages.py`
  over VPN or loopback. Bearer auth, default bind `127.0.0.1:8787`,
  public `0.0.0.0` / `::` refused without an explicit opt-in. Wake webhooks
  stay nudge-only. See `docs/hosts/mail-rpc.md`.

### Changed

- After `goalflight update`, re-arm `supervise` and let old watchers finish (or
  restart them). Opted-in old processes may log refused task-store mutations
  after the dashboard mirror is disabled; canonical task data remains intact. Old watchers that permit mirror repair can regenerate the full mirror
  until they finish or restart.

- Listener polling no longer busy-loops or writes to the journal on every poll.
- Each listener keeps one long-lived journal connection and uses cached integrity validation during polling.
- Task-store saves clone snapshots and skips unchanged rewrites; dashboard mirror export is disabled by default.
- Capacity reservations release at terminal transitions; owners can release their own reservations, and local reservations tolerate host-name changes.
- Server logs rotate with bounded per-port files.
- Admission checks capacity before worktree ownership; queued rows never own worktrees.
- Watcher polling uses read-only checks and native liveness; it no longer rewrites state or spawns processes per poll.

### Fixed

- Wake-pool contention loop: unreadable follow/journal state is no longer
  treated as `listener-dead` with `backup_required` / `rearm_command`.
  `--listener-slots` is a live-depth ceiling again; extras that would
  exceed the cap fail closed as contention protection, not a ring.
  `supervise` still only respawns its configured slots (it does not
  mint extra backups from a `listener-dead` passthrough). Before acting
  on `listener-dead`, positive control is `relay --new`.

- Occupancy refusals exit with status 64.
- The capacity lock is re-entrant per thread, preventing self-deadlock in nested lock use.
- `goalflight_doctor.py --json` no longer fails when the dashboard mirror is disabled (the default).
- Read-only capacity status no longer rewrites the capacity lock file.
- Supervisor migration never signals its caller, the caller's ancestors, or the caller's process group.
- Reap grace loops are bounded independently of the clock; unknown process liveness is never treated as dead or as reclaimable.
- Test-suite reliability: a hanging reap test, stale fixtures, test isolation, and environment-dependent tests were fixed across six batches.

### Deferred

- Dispatch-artifact retention is deferred until the worktree GC design covers
  dry-run, re-verification, and resume-aware cleanup together.

## [1.7.0] - 2026-09-13

### Changed

- Default `goalflight_messages.py supervise` stdout is terse and Monitor-safe.
  Do not grep the feed. Quiet generations emit one owned
  stream/backup/watchdog arm line, then only actionable wakes (new
  controller-addressed mail, real faults, did-not-arm, child death that
  needs re-arm, coverage loss such as 4/4 → 0/4, a changed frontier).
  Periodic heartbeat, unchanged coverage, empty/unknown `kind=next`,
  healthy `rang` restarts, and poll ticks stay off stdout. The long
  cadence is one first-or-changed `kind=next` reminder (ids and short
  titles), not a ping; unchanged frontiers are never reprinted (b-271).
  The 3600s supervisor interval is a silent peer probe only. Heartbeat
  prints only with `--debug`. `--chatty` restores raw keepalives and
  frontiers. Exit is never mute: reader-gone / EPIPE / monitor-drop
  prints a reason on stderr (b-248, b-249, b-202).
- **Captive per-controller worktree ring.** The natural dispatch command
  (`goalflight_dispatch.py --agent <preset> --prompt-file p.md`, no `--cwd`)
  acquires `worktrees/<controller-label>/s-N`. Isolation is not a mode:
  sequential and parallel execute share this acquire path. `--at <ref>`
  (alias `--worktree <ref>`) prepares the seat at a git ref; it is not an
  opt-in. `--cwd` is a lock: this controller's existing seat, the project
  root (`--in-place`), or resume's recorded `worker_cwd`. Any other path is
  refused and never created. The ring grows to that controller's live
  high-water mark and never shrinks. `GOALFLIGHT_WORKTREE_SEATS` remains a
  fuse (default 24), not a fan-out knob. Acquire preserves
  `.goal-flight/seat/` notes, quarantines leftover product files, and never
  `git clean -fdx`. Resume injects `--skip-seat-reset` so partial work is
  not wiped. codedb doctrine is inverted: index the captive ring (stable
  path → same project key); do not exclude `worktrees/s-*`. Doctor now
  reports nested `worktrees/<label>/s-N`. Legacy `worktrees/wt-N` stays
  registered for GC during overlap. Historical `.cache/worktrees/*` trees
  are not converted and cannot be minted by new dispatches.
- Skill and command YAML is when-to-use, not a product blurb. Dropped
  unhonored gstack keys (`tags`, `triggers`, and directory-map `paths`
  that collide with host file-glob `paths`). Omitted full-kit
  `allowed-tools` — that field is a Claude pre-grant, not a sandbox.
  Claude/Cursor dispatch surfaces set `disable-model-invocation: true`.
  Version declarations agree with `VERSION` 1.6.0 (`SKILL.md` frontmatter
  and the Codex `plugin.json` pin).

### Fixed

- `goalflight_dispatch.py resume` reattaches to the existing worktree instead
  of acquiring a sibling pooled seat, so quota-exhausted / dead / plan-approval
  pauses continue in place. `--account` is honored; default seat order skips
  recently quota-exhausted accounts until their reset. It now re-acquires that
  exact seat's lock with no reset, and refuses when another live dispatch holds
  it or the seat was reclaimed, instead of running in `s-N` holding no lock.
- Bash-shape `--agent cursor` (any model, including `--model kimi-k3-high`)
  honours `--os-sandbox read-only` / `workspace-write` on macOS by wrapping
  the worker in `sandbox-exec`. cursor-cli has no read-only primitive; the
  runner does not pass a refused cursor sandbox flag. Moonshot (`--agent
  moonshot`) is unchanged. Linux/other hosts still refuse the flag.

### Added

- Durable at-least-once wake webhook on listen-visible harvest
  (`Journal.mark_delivery_projected`, the same projection `listen` waits
  on). A configured URL enqueues a journal `wake_webhook_outbox` row in
  the same transaction as projection; after commit a sender POSTs until
  HTTP 2xx or the controller has advanced past / withdrawn the event.
  Bounded backoff. Later harvests on that same projection path retry
  due rows (no parallel daemon; listen is not blocked on HTTP). POST
  failure never rolls back the journal. Unset URL means zero HTTP and
  no enqueue; doctor warns when a Grok Bot host is in use without a
  URL, or when a configured URL has undelivered outbox rows. Payload
  stays the tiny nudge (`kind`, `controller_label`, `project_root`,
  `dispatch_id`, `event_type`). Complements exit-as-wake `listen`; see
  `docs/hosts/grok-bot.md`.
- **Grok Bot host port.** Controller-only wrapper at
  `configs/grok-bot/skills/goal-flight/SKILL.md`, adapter
  `adapters/grok-bot.json` (distinct from Grok CLI `adapters/grok.json`),
  and `./install.sh grok-bot` copying the wrapper into the Grok Bot
  workflows library. That wrapper is the `/goal-flight` install pin:
  verbs `usage`, `connected`, `status`, `doctor`, and controller
  `resume` (not `goalflight_dispatch.py resume`). Bare `/goal-flight`
  lists them, then runs `status`. CLIs run local-exec on the user's
  registered computer. Grok Bot Executors are a first-class host delegate
  lane on this port (not Claude's last-resort Host Agent rule); kimi3
  reviews go through `--agent moonshot`. Wake is exit-as-wake: a tracked
  `goalflight_grok_bot_listen.py --report-pending --timeout-s 900` on the
  user's Mac (label `goalflight-grokbot`; MVP depth 1; portable pool is
  4). The 900s quiet timeout is this host's frontier ping, not Claude's
  120s follow-stream heartbeat. Do not arm unbounded `supervise`
  expecting per-line wakes. Success terminal is `!COMPLETE`. Judgment-bearing
  Grok Bot Task / executor prompts reuse the Claude host-subagent pin
  (`protocols/subagent-preamble.md` + triggered
  `protocols/worker-context-package.md`); executors start blank on the
  box and must name `machineId` plus Mac absolute paths. Compaction is
  write-early file state (`state-handoff.md` Before compact or sleep on
  the 900s frontier ping and before long waves); there is no `/compact`
  UI and no keep-vs-toss prompt. Do not port the Claude context-meter or
  SessionStart hooks; every listen ring/timeout is a mini-resume plus a
  Hard Invariants quote-check (`goalflight_grok_bot_listen.py` banner).
  The operator is not the compaction mailman; the one wake-hygiene job
  is re-arming listen doorbells after a host update or token-pause,
  surfaced as roster `wake unarmed`. Inter-controller traffic is only
  `post --to-controller`; do not ask the user to paste or to tell
  another session to check mail. No native
  mail transport in this port. Unsupported the same way Cursor /
  OpenCode / Codex orchestrator ports are. See `docs/hosts/grok-bot.md`.
- `goalflight_messages.py post` accepts `--text-file PATH` (`-` / `/dev/stdin`
  for a heredoc) so mail bodies with quotes, backticks, or `$()` never pass
  through argv. `--text` remains for short strings. `--type` help lists the
  working set only; `advisory` and junk-drawer aliases bounce with
  `controller-notice --to-controller LABEL`.

## [1.6.0] - 2026-08-31

### Changed

- Worker dispatch now launches immediately and reports capacity refusal as
  `blocked_capacity` / `DISPATCH-BLOCKED` with a nonzero exit. New durable-queue
  producers and the bulk frontier dispatcher were removed; the drain consumer
  remains available to finish the pre-existing backlog.

### Fixed

- `supervise` backlog cap keys on envelope identity, not raw line count.
  Duplicate copies of one cursor snapshot still collapse as `cursor-lag` /
  `child-backlog`. Distinct envelopes (new cursor versions, unique headlines,
  a later `kind=ring`) still forward past eight copies. Distinct volume itself
  is bounded as `distinct-withheld`, which names how many new envelopes were
  held and that `relay --drain` retrieves them.

### Added

- **Watchlist two-tier wedge detector (`goalflight_wedge_watch.py`).** Cheap
  path is one `stat` of the tail (mtime + size). After the tail has been
  idle longer than a data-derived probation (1080s, above p99=965.7s of
  max tail-idle on 719 successful grok dispatches; Codex n=770 never
  reached 900s; moonshot/cursor too thin for a split) the worker joins a
  watchlist and only then pays for worktree-write counts, CPU-seconds
  delta (not `%cpu`), and an ESTABLISHED-socket look. Verdicts are
  `live` / `wedged` / `UNKNOWN`. The canonical UNKNOWN is idle tail + 0
  CPU-seconds + 0 tree writes + a provider socket (waiting); a failed
  socket look is also UNKNOWN, never a silent default to wedged.
  `wedged` is an attention flag — it does not kill or terminalize.
  Status line names the numbers and, for UNKNOWN, the reason.
- `goalflight_dispatch.py --worktree <base>` acquires a pooled `wt-N` seat
  prepared at git ref `<base>` and runs the worker there. The seat lock fd is
  inherited by the worker (same contract as `acp_run`). Exhaustion refuses
  with every held seat named and never falls back to `git worktree add`.
  Existing `--cwd` is unchanged when the flag is omitted.
- `goalflight_worktree_gc.py` now exempts maintained `wt-N` pool seats from
  reclamation and treats an identity-live worker (pid + start_token) as still
  owning its tree even when the ledger row carries a liveness verdict such as
  `idle_timeout`. After merging a worker branch, run
  `python3 scripts/goalflight_worktree_gc.py --into main` (report) or
  `--apply`. Exemption is by seat registration (managed path + lock file),
  not basename: an ad-hoc tree named `wt-N` is litter. Unknown registration
  retains. A retain reason for an identity-live terminal row says
  identity-live, not "non-terminal".
- `goalflight_trace_archive.py` copies selected finished-dispatch tails from
  volatile `/tmp` dispatch state into gitignored
  `docs-private/traces/<YYYY-MM-DD>/<dispatch-id>/`. Policy keeps runs that
  emitted a worker marker or named a findings path, caps oversized tails
  (head+tail, dropped middle recorded), and drops steer mailboxes, watcher
  logs, empty/capacity-blocked noise, and the unattended 7.1 GB `/tmp`
  backlog. Tails are untrusted; this tool never `git add`s. Going-forward
  hook is `goalflight_ledger.cmd_finish`. Sweep a backlog with
  `--source-dir --apply`. Archived tails are unreviewed worker output.
  Credential-shaped material is redacted at copy time with a named marker
  and a per-tail count; this tool refuses to `git add`. The drop list
  (unmarked/capacity, steer, watcher, caffeinate, pidfile, prompt,
  tail-middle, historical `/tmp` backlog) is in the module docstring and
  CLI help.
- `goalflight_dispatch.py drain --dispatch-id <id>` (repeatable) launches only
  the named queued envelope(s). A controller can drain its own work without
  walking the shared cross-project queue.

### Changed

- Pooled worktree seats check out `seat/<dispatch-id>` rather than a detached
  HEAD, so worker commits stay reachable when the seat is reused.
  `DISPATCH-START` / `DISPATCH-LAUNCHED` report `worktree_branch`. Acquire
  refuses to reset a seat whose detached HEAD (or a branch it would
  force-move) uniquely holds commits, or whose cleanliness cannot be
  determined, and names what would be lost. UNKNOWN retains. Dirty
  uncommitted files are still quarantined onto `goalflight/quarantine/...`.
  The named seat branch is the save at terminal completion; no extra ref is
  minted.
- `drain --queue-dir` is a **scope**, not a restore destination. Pointed at a
  foreign or empty directory it drains envelopes already there and does **not**
  run ledger-wide orphan republish into that directory (b-276). Cross-project
  claim/launch of a known-foreign `controller_label` / `project_root` in a
  scoped directory is retained unless `--cross-project`. An unlabelled
  invoker, a nameless or unreadable envelope, or a matching label with no
  `project_root` is also retained: missing evidence is not permission to
  launch. Scoped claim-reconcile and requeue writes use the same owner
  proof; `--cross-project` is the override. UNKNOWN owners are not
  materialized from the ledger into a scoped dir. The compact DRAIN line and JSON payload report `created` /
  `relocated` / `retained` with `retained_by_controller` counts so a stable
  file total cannot hide a composition change.
- Requeue intent lifecycle: a retry now carries a terminal disposition
  (`satisfied` / `abandoned` / `expired`). Regeneration stops when a later
  dispatch for the same task_ids **in the same project** is complete, when
  the intent is older than 24h, or after 3 lodges. The queue entry keeps
  the original `created_at` and surfaces `requeue_attempt`. UNKNOWN
  timestamps, unlistable ledgers, unlinked work, and a missing or
  foreign `project_root` retain the intent (task ids collide across
  repos; they are not a host-wide successor).
  `ledger cancel-requeue` is the sanctioned abandon path.

### Changed

- The CI honesty script always runs from `tests/run.sh`. Absence of the
  gitignored `tests/python/ext` zone is N/A inside that script (tracked
  `--list` paths and runner fragments still asserted). The outer skip that
  swallowed the whole honesty check on worktrees and clean clones is gone.

- `goalflight_ledger.py finish --terminal-state` on an already-terminal row
  refuses with a non-zero exit and names the current state when the
  requested state differs. Same-state retries stay quiet (`idempotent:
  true`). A retry id with no ledger row now names the base dispatch to
  act on instead of a bare `missing_dispatch`. `cancel-requeue` of a
  retry id refuses when the ledger listing is UNKNOWN and the only base
  is the id-shape hint, and when the parent's `child_id` is not the
  requested id. Guessing a parent from `-retry-<hex>` is not permission
  to abandon a live retry.

- Drain `not_before` hold details now name the winning headroom source
  (probe vs recorded exhaustion) and its age, matching the usage EVIDENCE
  column (`winner: probe → exhausted (as of …, age …)`). The queue file is
  not rewritten.

- Occupancy skip of a readable non-terminal ledger row with no worker cwd
  now warns on stderr naming the dispatch id and state (the launch
  operator and drain already read that stream). Drain JSON `attention`
  lists `cwdless_nonterminal` and the compact DRAIN line carries the
  count, so a launched:0 pass still surfaces the ghost. The skip still
  does not gate any worktree.

- Worktree occupancy no longer treats a readable non-terminal ledger row
  with no `worker_cwd` (and no `--cwd` in `dispatch_argv`) as occupancy
  UNKNOWN of every path. That row names no tree, so it cannot gate an
  unrelated worktree. Unreadable or unlistable records still refuse.
  A matching `worker_cwd` still occupies even when `project_root` differs.

- Watch-layer stall probation default is 1080s (was 900s), above p99 of
  successful grok max tail-idle. The cheap path no longer CPU-samples for
  wedge detection until a worker is watchlisted.

- Drain no longer mints unadoptable `restore_prepared` queue envelopes when
  releasing a pre-worker claim whose ledger is already `queued`. The second
  DrainClaimGuard restore used to write a new `restore_prepared` txn, abort
  because the ledger still named the previous txn, and leave a file drain
  will never launch (`awaiting_owner_reconcile` + `unlinked_quarantine_deferred`).
  A queued ledger row now republishes as `queued`; an existing `restore_prepared`
  envelope is finished by the same restore transaction (or dropped if the
  ledger is already terminal); new ledger rows copy `controller_label` /
  `controller_pid` from the envelope so the entry is attributable.

- `goalflight_messages.py post --to-controller` no longer reports success when
  the send reached nobody. The CLI exits non-zero and
  `controller_delivery.status` names the miss. When the label is missing from
  the current project's registry but registered in another, the error names
  `--controller-project-root` with that path. An unreadable or unresolvable
  registry is UNKNOWN (exit 2, `controller_registry_unknown`) and does not
  record a reached-nobody delivery. Every non-zero `--to-controller` exit
  emits that `controller_delivery` object on stdout; a usage refusal is
  `controller_post_usage` (exit 2) and is not collapsed into a miss. Same-project
  posts are unchanged.

- `goalflight_ledger.cmd_finish` archives going-forward dispatch tails
  (pinned: deleting the hook turns `test_cmd_finish_archives_going_forward_tails`
  red).
- `--worktree` no longer passes a closed seat-lock fd into the post-spawn
  caffeinate helper. Sidecars get an env without `GOALFLIGHT_WORKTREE_LOCK_FD`
  so Darwin `caffeinate -w` starts after the launcher releases its copy.
- The worker daemon helper now starts the child with Popen cwd set to the
  leased seat (or `--cwd`). Claude `-p` has no `--cwd` flag and raw `--`
  has none either; both inherit the seat as process cwd.
- Default worktree seat count is 24 (was 4). This is a per-repository
  checkout ceiling, not a per-controller worker cap; there is none.
- `goalflight_ledger.py reconcile-outbox` no longer promotes a sidecar's
  terminal verdict (`failed` / `idle_timeout` / `complete`) into journal and
  ledger terminal authority while the recorded worker identity (pid + start
  token, never pid alone) still matches a live process. A terminal sidecar is
  a statement about the dispatch channel, not the worker; terminalizing a live
  worker frees its capacity lease and makes its worktree look unowned to GC.
  When liveness cannot be determined (no recorded identity fields, unreadable
  process table) the verdict is UNKNOWN and also holds — terminalizing is the
  destructive direction, so doubt resolves against the write (deliberately the
  opposite default from admission control). Unknown is not a permanent leak:
  each reconcile re-probes identity (a RUNNING journal instance is copied onto
  the record so it gains a pid, or the process table becomes readable) and
  then live keeps holding while dead terminalizes. Age is never the resolver.
  Still-unknown stays held until that re-probe succeeds or a human /
  higher-authority pass acts, stamped on the ledger and named `held: unknown`
  (vs `held: live`) on status and fleet output with the reason. A held verdict
  is never silent: reconcile records a durable `sidecar_terminal_overruled`
  journal attention item (reason `worker_identity_live` /
  `worker_identity_unknown`) and lists it in the result JSON's `overruled`
  field; once the hold converges the OPEN item is resolved. A genuinely dead
  worker — identity gone, or the pid now belongs to a different process —
  terminalizes exactly as before, and records or journal attempts that are
  already terminal still re-commit idempotently so the repair path is not
  stranded.
- Default worktree seat count is 24 (was 4). This is a per-repository
  checkout ceiling, not a per-controller worker cap; there is none.

- `goalflight_journal_gc.py` no longer retains a proven-root-gone journal
  forever just because it holds non-terminal dispatch records that can never
  reconcile (reconciliation runs from the project root). Such journals are now
  classified `orphaned` and reported in their own "stuck" section — distinct
  from both reclaimable and live-reference-retained, and never deleted. Roots
  that cannot be stat'd remain `unknown`, never folded into gone. The JSON
  report schema is now `goalflight.journal-gc.v2` (new `orphaned` count;
  `retained` no longer includes orphaned journals).
- Supervisor arming now explicitly requires no timeout and session-lifetime
  monitoring. On Claude Code this means `persistent: true`; `timeout_ms` is
  inert in that mode and any host-required value is a placeholder, not a knob.
  On 2026-08-26 every controller on one machine used a bounded monitor and lost
  its whole pool at the same one-hour wall (`listener depth 0/8 - 8 missing`).
- The supervisor's own heartbeat now defaults to 3600 seconds and accepts
  60–14400 seconds. It remains the authoritative real-write peer check, while
  the distinct `follow` stream heartbeat remains 120 seconds and the watchdog
  still declares death after three missed stream beats. Coverage emits on
  startup and immediately for live/target or slot-state changes; unchanged
  periodic coverage is quiet unless `--debug` restores per-tick heartbeat
  records. Default terse mode emits no coverage record; startup writes a
  named `{"type":"probe","reason":"stdout-peer-liveness"}` peer-liveness probe.

- Persistent wake coverage defaults to four slots: one `follow` stream, two
  `listen --listener-slots 2 --report-pending` backup doorbells, and one
  `listen --watch-follow` watchdog (`live/4`). The backup pool is
  `GOALFLIGHT_PERSISTENT_BACKUP_SLOTS` (default 2, target depth not a
  ceiling); portable `DEFAULT_LISTENER_SLOTS = 4` is a different knob. A
  decayed backup pool reports `degraded` with observed-vs-target and
  re-arms the missing count rather than reading "live" at any depth ≥ 1.
- Default terse `kind=next` wakes suppress a verbatim-identical payload
  until the 15-minute frontier floor. A content change still wakes
  immediately. `--chatty` restores the raw keepalive and frontier feed.
  Supervisor `type=restart` records reuse that same floor: consecutive
  fast failures escalate 1s → 2 → 4 … to a 120s cap (reset after a
  successful or long-lived run; exit 0 stays at zero delay). The first
  copy of a restart key emits immediately; later identical copies
  collapse until the floor, a key change, or supervisor exit. Each
  record's `count` is the number of restarts that record represents
  (the immediate first has `count=1`; a collapse record counts only the
  held copies). Summing `count` across `type=restart` records recovers
  the true restart total. `window_s` is the span of the copies in that
  record. Restart collapse is keyed per slot identity (`backup-1` /
  `backup-2` when the doorbell pool repeats the `backup` kind) so one
  child's failures cannot suppress another's record. Generic failures
  keep restarting — a silent give-up would deafen the wake channel.
- Listener and persistent-backup slot counts have no upper bound.
  `MAX_LISTENER_SLOTS` and `ListenerSlotsFull` are gone. Arming past the
  configured target takes the next free slot; `--listener-slots` /
  `GOALFLIGHT_LISTENER_SLOTS` / `GOALFLIGHT_PERSISTENT_BACKUP_SLOTS` remain
  how many doorbells to run (`live/target`), not a cap. `listen` exit 3
  is no longer a full-pool refusal; callers must read the stderr reason.
- Persistent wake has a preferred one-command front door:
  `goalflight_messages.py supervise`. Arm it once through the host stdout
  monitor; it owns the stream, the configured backup doorbell pool, and the
  watchdog, multiplexes their stdout, restarts deaths with bounded backoff,
  and re-arms a doorbell after a ring. Individual `follow` / `listen` /
  `--watch-follow` commands stay valid for hosts that arm them separately.
  Supervised children pin `--lease-nonce` under the listener role; journal
  unreadability stays retryable and is not a dead nonce; `live` counts armed
  flocks or a durable child armed/ring line; a unit did-not-arm (explicit
  leftover-lock / regular-file markers) or permanent unarmed exit-2 stops
  that slot without killing siblings. A missed lock sample on a successful
  ring re-arms. The nonce probe reads through the non-locking journal
  reader, so a busy write constructor cannot be mistaken for a dead lease.

### Fixed

- Controller mail is now attributed end to end. `post_message` (the shared
  admit path), CLI `post`, the MCP `goalflight_post_message` tool, fleet
  steering, and quota advisories stamp `source.controller_label` for
  controller-transport mail. The declared source is
  `GOALFLIGHT_CONTROLLER_LABEL` or a caller-supplied field — never a pid
  and never the git directory name. A leftover `GOALFLIGHT_DISPATCH_ID`
  stamps `UNKNOWN` rather than omitting the field. When no label can be
  established the record carries the explicit `UNKNOWN` sentinel, and
  relay renders a real label as `from` ahead of a shared adapter name
  (`codex`, `fleet`, `goalflight_status`). Unattributed controller mail
  says `from UNKNOWN` rather than guessing from the node (`from local`)
  or inbox id. Pre-existing journal records without the field still read
  and render `UNKNOWN`. The field is additive, trusted addressing
  metadata, and never proves authorship — the capability-derived author
  digest remains the only self-authorship proof.
- Persistent shortfall hints no longer tell operators to arm `follow` /
  `listen` / `--watch-follow` beside a live `supervise`. Status, next,
  relay, reminder, tool-entry, and doctor reuse one three-state detector
  (`running` / `absent` / `unknown` from `ps` argv bound to this lease
  nonce). A live supervisor prints restart-only advice (a stopped slot is
  not recovered without that). No supervisor keeps the existing
  three-command form. If the process table cannot tell, the hint is true
  either way.
- Supervisor stop records now carry a faithful re-arm command, including a
  configured `GOALFLIGHT_PERSISTENT_BACKUP_SLOTS` depth. `SIGTERM`, `SIGINT`,
  and `SIGHUP` emit a final `type=exit` recovery record before child teardown;
  SIGKILL remains an explicit uncatchable gap.
- Idle watchers no longer treat a silent tail as a dead worker. Capture
  buffers until a newline (and, without a bound, without a size/time
  flush), so a worker grinding tests or writing its tree produced no tail
  bytes while it was busiest. After the idle window the watcher now checks
  live descendants and the worker's own worktree mtime before terminating;
  process-group CPU remains a veto. A child that sleeps without printing
  keeps the worker alive. The three probes are symmetric: a descendant
  walk or mtime walk that *fails* (busy-box `ps`, unreadable tree) is
  unknown, and unknown never counts as death — the same cannot-tell rule
  CPU `None` already had. A later give-up is `liveness_indeterminate`,
  not `idle_timeout`, so an operator can tell "it was idle" from "we
  never found out". The bound is `max(idle_timeout, 7200s)` so a
  55-minute working worker survives probe failure with margin; known-idle
  still dies at `idle_timeout`. The redaction filter now also flushes a
  partial line on a size or time bound, holding back a possible secret
  prefix so a credential split across the flush stays redacted. That
  restores tail observability and caps newline-free buffering.
- Bare `listen` / `follow` no longer treat a dead lease nonce as a
  successful arm. An ACTIVE journal row whose holder lock is unheld, or
  a `--lease-nonce` that is not the live session, exits 5 (`did-not-arm`)
  with a stderr reason that names the settled cause. Exit 0 remains a
  genuine ring. An unreadable journal or vanished holder witness stays
  exit 2 with `journal-unavailable` / `journal-io-failure` so a caller
  can retry; that state is not collapsed into a dead nonce. Supervised
  children still classify from the child's diagnostic channel; exit 5
  is supervisor-wide never-armed even with empty stderr (leftover-lock
  did-not-arm remains a slot stop via its explicit markers).
- Supervised wake classifies a child exit from the child's diagnostic
  channel (stderr plus structured child-exit JSON reasons), never from
  relayed mail headlines. A doorbell that reports a subject containing
  `stale-lease` / `journal-unavailable` / `already has a live follow
  watchdog` and then rings still re-arms; those tokens in mail no longer
  stop the supervisor or a slot. Residual listen exit 3 is
  `exit-3-unclassified` rather than implied contention; parent-changed
  and controlling-stdout-closed are named `orphaned-parent` /
  `orphaned-stdout`. The nonce hook can express `unreadable` so a busy
  journal cannot collapse into `dead-lease-nonce`.
- Drain no longer restores a queued dispatch whose launch argv is now a
  permanently inert `--os-sandbox` combination. Transient refusals
  (capacity, a missing controller) still restore-and-retry; a permanent
  inert combo is terminalized with the child's own refusal text so an
  operator can read why rather than re-deriving it.
- An unreadable or unparseable adapter manifest is not a permanent
  `--os-sandbox` refusal. Drain restores the queued row and retries;
  a readable manifest that genuinely lacks the profile still
  terminalizes with `os_sandbox_unsupported` / `os_sandbox_undeclared`
  in the recorded reason.
- `--os-sandbox` on a raw `-- <cmd>` argv is refused when the launch path
  cannot honour it. Preset-only guards still skip for raw workers; the
  safety flag does not.
- `--os-sandbox` help names ACP honouring as a refusal axis, not
  bash-codex-only.

### Added

- **Watch-layer `worker_stalled_candidate` detector for an alive-but-stuck
  worker.** Grok workers have wedged mid-sentence with `state=running` and
  `worker_alive=True` indefinitely: the process stays resident at 0 CPU,
  the tail stops, and the idle backstop never fires because liveness is
  judged by process existence plus the status heartbeat. The watcher now
  flags `worker_stalled_candidate` when three legs are sustained (default
  15 minutes, `--wedge-idle-secs`): tail mtime stale, worker-tree quiet,
  and cumulative CPU time flat across two spaced samples (not a single
  `%cpu` snapshot). A 5-minute default was rejected: healthy grok tails
  grow in bursts with multi-minute silences, and a same-source band that
  looked clean failed on sixteen live workers in another fleet. This is a
  candidate, not a verdict — a worker waiting on a remote/studio job
  matches all three legs while healthy. Evidence includes `tail_age_s`,
  `tree_age_s`, `cpu_delta_s`, `sample_interval_s`, and `tail_bytes_grown`
  (burst history for the controller, not a discriminator). Detection does
  not kill. A recent tree write vetoes the naive tail+CPU rule. Emits
  `WATCHER-STALL-CANDIDATE` once on enter and `WATCHER-STALL-CLEAR` once
  on recover. The state is not terminal and does not trip `worker_dead`
  cleanup. Round 2: the tree-quiet leg scans the dispatch's own
  `worker_cwd` (b-217's recorded `-C`) and skips `.git/`; when cwd is the
  canonical root or missing, the leg is indeterminate rather than reading
  sibling worktree writes as this worker's life. Last CPU sample and
  candidate announcement persist in the status sidecar so a watcher
  restart does not reset the window or re-announce.


## [1.5.1] - 2026-08-23

### Changed

- **Controller-facing contract change: persistent wake coverage is now three
  components, not two.** A monitor-backed controller arms the `follow` stream,
  one `listen --listener-slots 1 --report-pending` backup doorbell, and one
  separately tracked `listen --watch-follow` watchdog, and reads `live/3`.
  The watchdog previously required the single delivery slot the backup already
  held, so a controller could have a safety net or death detection but never
  both — and the property the design exists for could not even be tested. The
  watchdog now takes its own generation lock and consumes no delivery slot.
  Verified live: a killed stream is announced at 362.7s against a 360s
  threshold, and a killed watchdog is announced by the backup within seconds.
  The witness chain is bounded on purpose and the docs say so: a lone watchdog
  death is loud, correlated stream-plus-watchdog death stays loud while the
  doorbell survives, but the doorbell cannot witness its own hard death and no
  controller-scoped task survives the host reaping every tracked task.
- **After upgrading, existing listeners read as uncounted until re-armed.**
  Waiter records now carry a generation identity, so a record written by
  pre-upgrade code cannot be attributed and is not counted. Re-arming alongside
  those still-running processes works and does not contend for slots.

### Fixed

- Wake coverage could report more armed than actually was. It counted waiters
  across lease generations, so a fresh generation read full coverage off the
  previous generation's locks and emitted no re-arm commands; the watchdog
  published its death notice while still holding its own lock, so the coverage
  a controller read on waking was already stale; and an unreadable durable
  record silently downgraded a persistent controller to an apparently-covered
  portable one, sending it to arm the wrong thing.
- A schema fence — the client being older than the journal — was caught by a
  handler meant for transient unavailability and reported as a stale lease
  nonce, so a controller would re-arm forever against a condition only a
  deployment could clear. Twenty-four journal-facing broad handlers were
  audited alongside it.
- Writes that could never succeed were being swallowed. A death-announcement
  wrote its own coverage row using a reason the journal did not recognise; the
  write was rejected on every run and the rejection suppressed, so the visible
  half worked while coverage rows stayed armed for listeners that had gone.
  Fifty-four write sites were audited: twenty-eight now let contract faults
  propagate while still tolerating a busy database, and twenty-six intentional
  best-effort writes must now name what they give up. Shutdown paths stay
  non-fatal so a fix can never cost a final death or result event.
- A lease whose holder had died stayed active indefinitely, so mail kept being
  addressed to controllers that no longer existed. Claim and renew now expire
  such leases using kernel-lock liveness, treating an indeterminate answer as
  alive.
- Remote dispatch asks a box whether it can take the work first, using
  per-core load and swap pressure rather than raw numbers, and reports which
  host actually answered.
- The test gate can now distinguish a flake from a failure. It previously
  treated one failed sample as a verdict and leaked ambient identity into the
  subprocesses it spawned, so its red carried no information.


### Changed

- Hosts with a persistent stdout monitor can arm one `goalflight_messages.py
  follow` JSON-line stream. Flushed event, heartbeat, and informational-frontier
  records stay below macOS `PIPE_BUF`; old projections carry age and become
  structurally stale. `EPIPE` rolls back an undelivered cursor-ring reservation
  and releases the monitor lock, while `EAGAIN` is bounded and becomes durable
  fault state. A separately tracked `listen --watch-follow` watchdog reads durable
  record age and emits `listener-dead` on stdout after three missed beats. Monitor-
  backed controllers share one stream-plus-backup-plus-watchdog `live/3`
  coverage predicate; portable hosts retain the four-slot `listen` pool. Regular-file stdout and
  stream-only pool knobs are rejected instead of silently accepted.
- Terminal mail carries the worker's own COMPLETE/BLOCKED headline instead of
  `dispatch terminal: <state>`. The headline travels on a dedicated observation
  field, not the error channel, so a clean completion still has top-level
  `reason` and no `error`. The watcher still harvests that marker when it
  rules `idle_timeout` first. `relay --drain` leads with actionable types
  (`merge-request`, `patch`, `finding`, `controller-question`, `user_need`,
  `blocked`) and demotes worker-terminal state-change chatter without hiding
  it; merge-request/patch lines name the patch, the sender, and `git am` /
  `git apply`.

### Fixed

- A grok dispatch into a seat home whose `config.toml` has no
  `permission_mode` is refused before launch. Fresh homes omit the key, and
  the worker then died after one turn with no terminal marker. The refusal
  names the file and the verified fix; a present value is left alone and the
  grok CLI flag is still omitted.
- `goalflight_task.py new --kind decision` mints `d-NNN` instead of `q-NNN`,
  so pending store decisions cannot collide with a project's ratified
  decision-lock q-series. Existing `q-*` rows keep working.

## [1.5.0] - 2026-08-18

### Added

- Dispatch rotates to a worker pool that can actually serve. A pool whose
  health check fails recoverably now gets a retry before any verdict is
  recorded, and a pool that a finished dispatch proves unavailable is skipped
  on the next selection instead of after the cache interval. Previously a
  transient check failure benched a healthy pool for the whole interval, and
  with the alternative already spent every dispatch failed outright.
- A three-type review taxonomy: patch multi-review with a find/fix split and
  pinned findings, milestone review, and dictionary deep-sweep over class
  predicates, above the executor self-review floor. Ships the protocols, a
  report template, and deterministic protocol checks.
- Harvesting a file as a task understands a frontmatter header, with a
  selectable status key and configurable open/closed vocabulary that counts
  unknown statuses rather than discarding them.

### Changed

- The capacity table reports the tightest limit rather than the roomiest. A
  pool with budget left for the period but a spent short-interval allowance
  was rendered with the period number, so a pool that could not serve a single
  request read as having room — and the reset shown was hours away when the
  real block cleared in minutes. The column is also labelled, because it counts
  what is LEFT and was being read as what had been used.
- Generated hints name the plain wake command. The longer alias they printed
  no longer does anything extra, but it was what operators saw and pasted. The
  alias stays accepted and is locked by test, so installs elsewhere on a
  machine keep working until they update.

### Fixed

- Pool listeners no longer die during a test's own waits: the arbitration
  fixture's deadline equalled the sum of the windows it waited through, so
  expiring listeners were counted as extra exits under load.
- The task audit records the previous lane when an item is re-laned.


### Added

- A repo is one repo however it reaches the disk. Project records now carry a
  normalized repo identity derived from the origin remote — resolved once when
  the record is written, never per query — so separate clones of one GitHub
  repo are recognized as the same repo, which the git common directory alone
  cannot do. Worktrees inherit their parent's identity, and a checkout with no
  origin says so rather than being merged with a stranger.
- Guidance for resuming a dead worker instead of redispatching it, reachable
  from the places a controller actually looks: the navigation map, the
  dispatch model itself, the protocol index, and the recovery protocol.

### Changed

- Controllers arm four doorbells by default instead of two, so three missed
  re-arms in a row still leave someone listening; the depth is genuinely
  tunable, proven by running the pool suites at three different depths.
- Pool hints stay quiet until the pool is actually thin: silence at full and
  near-full depth, a graded hint at or below half, and the loud offline line
  only when nothing is listening.
- The fleet console gains a controllers panel, banners that reconcile instead
  of blinking, and ticket chips that filter.


### Fixed

- Worker terminals wake controllers on their own. Delivery rows are written
  by the terminal projection itself instead of riding the fleet console's
  producer tick, so a finished worker wakes its controller even on a machine
  with no console installed — and a crash midway through a multi-recipient
  fanout now heals on retry instead of leaving one recipient permanently
  undelivered.
- Journal migrations require explicit authorization. An ordinary open of an
  older-epoch journal refuses with the upgrade command instead of silently
  migrating it and fencing every other controller; aggregate readers open
  read-only, so walking projects can never mutate them.
- Each console plane judges staleness against its own producer cadence, and
  the producers recover rather than wedge: a corrupt prior payload no longer
  blocks the next sample, and a failed sampler can no longer leave stale data
  wearing a fresh timestamp.


### Added

- Listener pools. A controller arms two doorbells instead of one, and a
  single event wakes exactly one of them: the winner claims a ring stamped
  with the cursor version it saw, the others stay armed, and the stamp goes
  stale only when the controller advances — so a reserve is always listening
  while its sibling is being processed. Entry hints grade the pool (n=1/2
  reserve down, n=0 offline) and a listener that was launched detached says
  so and exits instead of pretending to be a wake path.
- Self-authored events no longer wake their author: authorship is proven by
  the capability the sender actually held, not a label it claims, so a
  forged label cannot silence a controller.

### Changed

- The fleet console's live planes stay live on real fleets: a machine that
  took 31 seconds and 3.5 MB per fleet sample now publishes in 2 seconds at
  76 KB, with history reachable behind disclosure rather than dropped —
  live work is never traded away for speed, and skipped generations are
  counted, not hidden.
- `relay --drain` shows each item's headline before it receipts it, and
  producer budgets are derived from measured production runs.


### Added

- Fleet console v2. Live state and history are separate planes: the
  short-poll files carry only what changes (non-terminal work, controller
  liveness, counters — built in milliseconds at kilobytes, from megabytes at
  double-digit seconds), while terminal history and prompts are written once,
  event-driven at finish time, and fetched lazily behind "show more" and
  per-dispatch disclosure triangles. Controllers collapse their finished
  work to a summary line; rows keep their open state across refreshes; task
  chips filter by ticket; staleness is judged against the producer's own
  stamped cadence; and every degraded banner names the operator's next
  command. Conflicting-authority rows now say which authorities disagree.
- `relay --drain`: peek and the snapshot-bound cursor advance composed into
  one command with one line of output — the hand-rolled snapshot/eval
  ceremony (and its traceback noise) is retired. Message CLI errors are now
  one actionable line, never a stack trace.

### Fixed

- Arming a listener over pending mail exits promptly again by default,
  restoring the deployed wait-for-exit contract; the arm-as-peek behavior is
  opt-in via --report-pending, and JSON output is clean per-line JSONL with
  kind discriminators on every record, exits included.
- Persisted prompt sidecars are private (0600, 0700 directory) with a
  one-time repair of existing world-readable files, run lazily so a refused
  dispatch leaves no side effects. Wake projection always precedes the
  best-effort history write, interrupts included.


### Added

- The arm is the peek. Arming a listener over pending mail no longer pops it
  back instantly: the backlog's headlines and its ready-to-run advance
  command are printed into the arm's own output, the listener stays armed,
  and only events beyond the arm-time high-water ring — one command, no
  arm/pop/arm cycle, nothing lost (the eventual ring still covers the
  backlog).
- An ordered events smoke suite (scripts/goalflight_events_smoke.py) that
  walks the wake chain in session-lifecycle order — claim, coverage,
  self-mail ring, peek/advance, worker-terminal ring, entry hints, and the
  five-state classifier — hermetically, against real locks and journals.


### Fixed

- Watchers tell the truth about live workers. A terminal-vocabulary marker
  echoed mid-run no longer kills the watch: with the worker alive and output
  growing, the candidate is discarded and watching resumes — in both the
  python watcher and the bash tail watcher — while legitimate terminals keep
  their evidence through discards, reloads, and death reconciliation (which
  now scans the whole tail, chunk-capped, beyond the old 10 MiB window).
  Dispatchers hand every watcher the worker's own prompt file (persisted for
  ACP, steer-refreshed, cleanup-paired) so brief echoes can never look
  terminal. Marker docs now agree everywhere: READY and COMPLETE are
  terminal-only, RESULT is a pre-terminal summary, STATUS is progress.


### Added

- Fleet console controller liveness: every controller row classifies as
  ALIVE, HUNG, WAITING-ON-USER, DEAD, or UNKNOWN from recorded facts only —
  the holder's kernel lease lock, the live waiter pool, and in-flight journal
  attempts. Attempt ownership is recorded in the journal at dispatch (epoch
  5), so work is attributed to its owning controller and an idle
  co-controller no longer pages as hung; only HUNG reaches the attention
  plane, and probe failures classify UNKNOWN instead of guessing.

### Fixed

- The journal's failure messages tell the truth: the epoch fence is checked
  before schema validation (older clients meeting a newer journal get
  UPGRADE_REQUIRED, never a false corruption verdict), and a fully-quiesced
  WAL journal that cannot be opened read-only is reopened through a
  query-only fallback instead of being reported structurally invalid.
  Corruption verdicts now require corruption evidence.
- Wake-ledger scans hold the directory descriptor with a symmetric
  reader/writer symlink policy; published planes carry stable digests, never
  raw lease nonces; the bounded generation lock walk reports what it
  skipped, and the renderer shows it.


## [1.4.1] — 2026-08-15

### Added

- The wake layer. Backgrounded waiters — the mail listener and dispatch waits —
  hold a kernel lock for their lifetime, and every tool entry can read the live
  waiter pool from lock state alone: a dead waiter's lock is released by the
  kernel, so the ledger structurally cannot claim a dead waiter is alive. When a
  claimed controller has no live wake coverage, every mail-bearing tool entry
  prints one line naming the exact command that starts a listener, and a bounded
  poll floor keeps mail surfacing in the meantime, so a missing listener
  degrades to slower wakes instead of silence. Batch delivery returns the exact
  re-arm command with its cursor, so staying subscribed is mechanical rather
  than remembered.
- An explicit lease takeover: a dead holder is replaced automatically the moment
  a claimant asks, and a live holder can be superseded only with a deliberate
  flag. The refusal message names the exact command that works.

### Changed

- Lease liveness is a held kernel lock, not a clock. The claiming session holds
  its lock through a detached beacon helper bound to the controller's host
  process; if the helper dies, the claim is honestly dead and immediately
  takeable. Renewal deadlines and heartbeat staleness are no longer liveness
  oracles, which removes the class of incidents where a restarted controller was
  locked out of its own label, a dead holder blocked claimants until a future
  deadline, and stale generations accumulated attention noise.
- One-shot CLI invocations never auto-claim a controller label. Claiming is for
  sessions; a status query that exits in milliseconds cannot leave a phantom
  holder behind.
- The offline-listener notice and the poll floor run only where they can help:
  a claimed controller on a mail-bearing call with no live coverage. Bare tool
  use, workers, and unclaimed sandboxes stay silent, and CLI latency returned to
  ~0.1s/call after the notice briefly taxed every invocation.
- Superseding a lease resolves the previous generations' attention items and
  withdraws their deliveries, so historical generations stop accumulating as
  noise.

### Fixed

- Controller leases. A controller claims a label for a project and holds one
  active generation of that claim, with a renewal horizon and an explicit
  takeover path. A listener can no longer renew the lease it is covered by —
  previously a dead controller looked alive for as long as its listener
  survived, which is the opposite of what a liveness signal is for.
- A one-shot cursor doorbell: its body-free exit reports only that authoritative
  mail exists after the cursor. Controllers peek, process, and CAS-advance exact
  server-known positions; batch tokens, HMAC signing, counts, and backlog flags
  are deleted.
- Held-lock listener coverage. Controller mail is covered only by a live
  listener lock; scoped waits cover only their ids. Coverage rows retain audit
  and supersession history but are not liveness authority.
- Auto-claim at natural entry points, aware of what the caller is: a listener,
  drainer, mirror or dashboard child never claims a controller label.

### Changed

- Lease expiry raises an attention item from both detection sides, so expired
  work is surfaced rather than silently orphaned.
- Project roots resolve through one canonicalizer, so a worktree and its parent
  share a lease instead of forking two.
- `relay` is peek-only; reading mail no longer has the side effect of
  acknowledging it. Everything that depended on the old acknowledgement
  inventory now reads the journal instead.
- A dispatch that finds its label already claimed says so and exits, instead of
  quietly proceeding with no owner.

### Fixed

- A worker that replaces itself with `exec` is no longer mistaken for a recycled
  PID and declared dead. The launcher execs into the agent process, which keeps
  the PID and the start second but changes the process name; the anti-reuse check
  read that as a different process occupying a reused PID. Measured before the
  fix on one machine: 7 of 7 completed dispatches were recorded `worker_dead`,
  and since terminal events are now committed and mailed, that false verdict was
  being written into the record other tooling trusts.
  Identity now carries a fine-grained start token — microseconds on macOS, the
  start tick and boot id on Linux, the creation time on Windows — so start time
  alone distinguishes a genuine reuse, including one that happens inside the same
  clock second. Where no token is available, matching PID plus `lstart` remains
  live because `exec` may legitimately replace the process name. Destructive
  reapers require the fine token and fail closed when it is unavailable.
- The process-identity probe degrades instead of raising when a platform-specific
  call is unavailable. An identity probe that throws reaches a dispatch as a
  crash rather than as "identity unknown", which is the failure class this change
  set out to remove.

### Added

- The terminal outbox: a dispatch's terminal state, its state transition and the
  outbox row that announces it are now written in one transaction, so a terminal
  state can no longer exist without the event that tells anyone about it. Launches
  carry an attempt identity through `PREPARED -> STARTING -> RUNNING` with a
  compare-and-swap, and attempt rows are inserted before launch, so a crash
  between insert and exec is recoverable instead of invisible.
- The journal's terminal-commit API is now the single emitter. All five places
  that used to classify a worker as finished — the watcher, the ACP runner, the
  ACP client's stuck-worker reaper, review jobs, and the quota/drain/status
  reconcilers — call it instead of writing terminal state themselves. Two
  components classifying the same worker is how a false death got a second vote.
- An exhaustive message-type table: every type carries its wake class, whether it
  requires a claim, its orphan disposition and its retention.

### Changed

- Escalation now applies the terminal path's quote, fence and position guards, so
  a marker quoted inside a worker's own output is no longer ingested as a real
  escalation.
- Waiters no longer classify dead or stalled workers; the watcher is the sole
  classifier.
- Message types outside the registry are refused at every ingress, with explicit
  compatibility for the vocabulary already in use so existing senders keep
  working. A new, unregistered type fails visibly and requires a registry entry —
  the intended failure mode.

### Fixed

- Restoring a journal snapshot fences against the live journal's epoch, so an
  older build can no longer destructively downgrade a newer database.
- Carrier corruption is now itself a waking event rather than only a warning on
  stderr, so a controller blocked on a listener is no longer left asleep by it.
- Value validation rejects a boolean or float where an integer schema version is
  required (in Python `True == 1` and `1.0 == 1`, so all three previously passed)
  and bounds an addressee label by its raw length rather than its stripped one.
- A stream's first append fsyncs its parent directory, so an acknowledged record
  cannot vanish with the directory entry after power loss; a directory fsync that
  fails is now visible instead of silently reporting success.
- Dispatch launch reads its attempt identity from the journal rather than the
  derived `runs.d` projection, so a launch no longer dies with a missing-file
  error when the projection has not been written yet.
- Queue tests synchronise on real conditions — worker exit, published status,
  the watcher's final record — instead of fixed sleeps. They were passing on an
  idle machine and failing under load at a measured 43.75%.
- Every path that ends a dispatch now emits its terminal event, including the
  ones that fail before a worker ever starts: a missing prompt file, an adapter
  or sandbox refusal, a capacity refusal, an invalid custom review command.
  Previously these wrote a terminal status and returned without an outbox row,
  so the dispatch was over and nobody was told — the same silence the outbox
  exists to remove, surviving in the failure paths.
- A resolved user-confirm no longer posts its result alongside the journal
  commit; the mail is the projection of the commit, so a crash between the two
  can no longer leave terminal mail beside a still-running attempt, and no
  second result is emitted under a different event id.
- A worker whose launch wrapper died before its process existed is now
  recoverable: reconciliation reads the recorded process identity and
  terminalizes a proven-dead worker, instead of leaving the attempt RUNNING
  forever behind a record with no pid.
- An unclosed code fence no longer disables the quoted-marker guard. Recovery
  from an unbalanced fence accepts success markers only; a quoted `BLOCKED`,
  `USER-NEED` or `USER-CONFIRM` inside an open fence stays suppressed, so a
  worker quoting an example cannot manufacture an escalation.
- A test-only delay seam is gated behind the test-mode flag it belongs to.
  Unset, it could previously make production sleep while holding the queue
  mutation lock.

## [1.4.0] — 2026-08-13

### Added

- `scripts/goalflight_journal.py`: a per-project transactional state journal
  (SQLite/WAL) that becomes the single substrate for coordination state, with
  the message streams demoted to an idempotent projection of it. Carries a
  schema/protocol epoch table enforced on every read, so a stale copy deployed
  elsewhere is refused rather than silently misreading; a startup integrity
  check that fails closed with an operator-readable message; and bounded
  immediate-mode write transactions with jittered, budgeted retries. A timeout
  reports `retryable` and never `lost` — a busy substrate and a lost compare-
  and-swap are different facts, and collapsing them invents a conflict that did
  not happen.
- One carrier transaction API owning every message-stream append and rewrite:
  a single lock convention, unique temporary files, and an fsync'd replace.
  Every writer moved onto it and no public unlocked writer remains, which
  removes the second-lock window where a nudge rewrite could drop a concurrent
  append.

### Changed

- Stream names are validated at the API instead of in callers: a strict token
  grammar, containment verified after resolution, symlinked inboxes refused,
  and an envelope's dispatch id required to match the file it lives in. Values
  are validated too — payloads must be objects, addressee roots canonical,
  strings bounded, timestamps RFC3339. Forged stream names and message types
  are now refused at ingress rather than sanitized after acceptance; message
  subjects and bodies remain free text and are still sanitized on render.
- A malformed line in a stream no longer truncates the read at it. The tolerant
  read path records the offset, reason, hash and leading bytes to a quarantine
  sidecar and continues to the end, so mail written after a corrupt line is
  delivered instead of being silently invisible; the strict read path keeps its
  fail-closed semantics for audit callers.
- Restoring a journal snapshot installs it with a single atomic replace, so no
  crash instant can leave the canonical path absent — previously two renames
  left a window where the journal existed under neither name.

### Fixed

- Dispatch tests no longer depend on whether a controller happens to be
  registered for the repo they run in. The controller registry is a per-project
  file, so cases asserting the unowned shape were measuring the host rather
  than the dispatch: they passed on an unregistered machine and failed on a
  registered one. Registration is the recommended default, so this was a latent
  red for every operator who followed the advice.
- Two test functions had been removed while their names were left in the
  module's runner list, which aborted the whole module before any case ran. One
  is restored against the current contract; the other covered behaviour that
  quarantine-and-continue deliberately replaced and its coverage now lives with
  the quarantine tests.

- `scripts/goalflight_gate.py`: quiet gate wrapper — full test output to a log
  file, summary/failures/log-path to the caller, exit code passed through. The
  expensive part of a gate run is the output stream read back into an agent's
  context; this spends it on disk instead.
- Gate discipline in the worker brief template and `protocols/chunk-review.md`:
  workers run focused suites only and report `RESULT: gate=deferred-to-controller`
  before their marker-vocabulary terminal; the authoritative full gate is
  controller-side at landing (worker sandbox runs skip tests silently, so a
  worker-claimed green was never a landing). Independent review is now
  explicitly controller-side only — the old worker-enclosed review phase is
  retired, worker self-review stays uncapped but counts toward no review leg,
  and the pre-commit minimum now names the controller full gate alongside the
  two-leg review floor. Also: prefer codedb over grep sweeps for navigation.
- `protocols/dispatch-routing.md`: tier routing (scout-carried CP/H vs stitch
  class; stitch-class routes to grok) and checkpointed dispatches — design
  checkpoint before build, landing checkpoint instead of exit, revisions
  delivered by session resume (`codex exec resume <id> "<revisions>"`) so a
  fix lands in a context that already holds the surface instead of re-paying
  orientation; session-as-lane-cache bounds for large domain codebases.
- `protocols/scout.md`: design-first promotion — a scout whose decision
  extraction surfaces open shape choices promotes the chunk to a checkpointed
  dispatch rather than folding answers and firing.

- `protocols/scout.md`: store-write doctrine. A scout never mutates the task store; any row
  its findings would close, re-scope, re-point, or annotate is listed as a proposal carrying
  the evidence for each record, and the controller reviews, marks accept/reject per record,
  and applies only accepted ones. Wired into the deliverable menu (item 9, never optional for
  backlog AUTHOR scouts), the fold-in gate, the AUTHOR backlog form, and durable reports.
  Rationale: a scout verdict is an inference, and the store is where a wrong one is silent —
  a wrongly closed row leaves no diff and no failing test.

### Fixed

- The Python suite could not be run by directory. `scripts/goalflight_acp_run.py` invoked
  `_ensure_acp_sdk_python()` at import, replacing the running interpreter; pytest importing
  any module on that path lost its own process to an interpreter without pytest, and pytest's
  output capture swallowed the failure — so `pytest tests/python` exited non-zero with zero
  bytes on both streams. The re-exec now happens only under `__main__`.
- Test modules are executed one per subprocess by a collection driver, preserving the
  per-file isolation the shell runner relied on, so guarded script-style modules cannot
  become zero-test greens.
- Isolated test children inherited ambient runtime state (pidfile directory, live capacity
  config, task store, steer variables); each module now gets its own temporary state.
- `goalflight_usage.py`: a reader that exhausts its budget reports `timed out` instead of
  rendering as an unavailable account, and the deep-capture budget is sized well above the
  observed worst case.

## [1.3.0] — 2026-07-25

### Added

- `protocols/scout.md`: the scout doctrine — pre-dispatch verification that a worker brief is
  TRUE against the current tree, distinct from prompt review (well-formedness). Two modes
  (VERIFY an existing prompt; AUTHOR a blind-fire brief from a stub), a measured four-line
  staleness menu (package+pins, work-state+premise, anchors+ownership, can-it-run-and-land),
  six deliverables including implicit-decision extraction and a blocker forecast, binary
  verdicts with a fold-in gate that blocks unamended prompts, truth-before-well-formed
  ordering, scout-ahead pipelining during worker waits, and read-only defaults with a gated
  patching exception.
- `protocols/subagent-preamble.md`: a canned orientation block (project context, standing
  rules, claims-are-hypotheses) mandatory for judgment-bearing host-subagent dispatches.
- Worker-routing guidance: a modest stronger-tier subagent slice for scouts/prompt reviews/
  small fixes; tier-calibrated brief density with safety invariants never tier-gated.

### Changed

- `protocols/dispatch-routing.md` and the executor self-review row: write-worker self-review
  reworded as functional, defensive verification (evidence burden preserved); explicit
  refutation stances stay in read-only scout/review dispatches.

## [1.2.4] — 2026-07-23

### Fixed

- False worker-death: bounded output-is-truth veto on `--wait`, broader terminal-marker
  recall (diff-prefixed and harness-echoed markers), and dead-pid markers honored.
- Quiet workers are not dead workers: a second liveness channel reads the worker's own
  session journal; recent journal growth extends idle deadlines and forces re-verification
  before any terminal dead verdict, and long-running workers escalate to non-terminal
  attention states instead of being terminated.
- ACP sessions that close cleanly with no output and no terminal marker now classify
  `failed` (`empty_session`) instead of `complete` — no more silent no-op false greens.
- A read-only dispatch to an agent without OS-sandbox support now proceeds with
  equivalent permission-layer enforcement and a visible fallback notice instead of
  dying `blocked_os_sandbox`; agents without an enforcing layer still refuse.
- Web-QA screenshot suffix and page-signal counting fixes; stale-claim test alignment.
- `/goal-flight usage` claude row: fast reader pass and degraded-but-reported rows kept.

### Added

- `/goal-flight usage`: one table of provider headroom with local reset times, humanized
  deltas, health flags, `--json`, and a soonest-reset summary line. Optional local readers
  degrade to unavailable rows.
- Late-bound per-dispatch worker homes at launch on both transports, with
  `effective_account` recorded by both ledger writers, a durable request envelope on the
  ledger row, bounded at-most-once auto-requeue for requeueable terminal classes, and
  per-path home cleanup ownership.
- The `kimi` bash-tail coding-worker preset with off-PATH binary resolution, cwd-safe print-mode execution, Moonshot provider/capacity wiring, adapter validation, Kimi-rendered marker tolerance, and live-smoke coverage. Bare `-p` auto-runs tools; incompatible `--auto` and `-y`/`--yolo` flags are forbidden.

## [1.2.3] — 2026-07-08

- grok-code, grok-research, AND grok-acp workers no longer pin a grok model — the harness injects no `--model`, so grok's own CLI default (grok-4.5 as of this release) applies and auto-tracks forward instead of pinning a version that goes stale. Retires the old `grok-composer-2.5-fast` (coding + the ACP-write pin) and `grok-build` (research, now unlisted by `grok models`) pins; either remains reachable via an explicit `--model`. grok-4.5 was validated to write reliably through ACP (live grok-acp file-write smoke); grok-research keeps web tools enabled.
- Review cadence made concrete + enforced: milestone review now has a defined `K=5` committed-chunk cadence (plus `[milestone]` tags and before-push), surfaced by a status nudge; worker self-review is tiered; and a null-hypothesis floor is universal for every patch — carried in the actual worker-prompt surfaces and the controller per-chunk gate. A contract test (`test_review_cadence_contract.py`) guards the demand against future terseness passes.
- Added `set-prompt-path` and `set` (lane / blocked_by) subcommands so an existing task item can be edited after creation (e.g. wiring a post-creation rendered prompt into dispatch-frontier).
- Added a persistent mail read cursor plus `mark-read`, `read --unseen --ack`, and `relay --new` surfaces for compact mailbox catch-up.
- Restored `TodoWrite` to the controller `allowed-tools` as the optional
  ephemeral in-session tactical checklist layer (controller-direct only, no
  task-store conflict); documented its boundary in the State layers section.
- Added first-class per-project worker orientation: a canonical
  `templates/worker-orientation.md`, `docs-private/rag/ORIENTATION.md` upkeep
  guidance, and dispatch prompt auto-pointers with `--no-orientation` opt-out.

## [1.2.2] — 2026-07-07

### Added

- Ticket pages render a collapsible per-item Timeline: audit rows, dispatch
  breadcrumbs, and lifecycle stamps merged into one day-grouped ledger with
  stage-duration chips; dispatch history is a collapsed disclosure section
  rendered per breadcrumb shape (review vs executor fields).
- Live worker visibility for the file:// dashboard: dispatches maintain an
  atomically written `status-data.js` (refreshed at most every 15s by a
  single identity-verified per-project refresher with bounded lifetime);
  current-activity shows workers in flight — filtered by a reconciled
  per-row liveness verdict, never raw recorded state — with stalled/failed
  flagging and a visible-tab auto-refresh; task exports carry a `GF_META`
  freshness stamp surfaced on every view.
- Managed dashboard views record install-hash provenance at scaffold time;
  projects self-register in a global index; `goalflight_setup.py
  --refresh-views [--all-projects] [--dry-run]` refreshes unmodified
  installs of older releases across registered projects while leaving
  operator-customized views untouched, and the doctor prints that exact
  remedy when it detects view skew.
- ACP workers now receive `GOALFLIGHT_PROMPT_FILE` plus the prompt re-read preamble.

### Fixed

- Ticket-view link sinks: repo-relative links from dashboard pages now
  resolve correctly (`../` prefix), `:line` suffixes are dropped from hrefs
  only, and everything outside a strict path-token grammar (dot segments,
  control characters, overlong tokens, absolute paths) renders as inert
  code text instead of a dead or wrong link.
- Behavior-harness phrase checks scan model output only, not echoed prompts.
- Read-only dispatch guard: prompts declaring an inline-return contract are
  no longer misblocked by write-pattern collocation.

## [1.2.1] — 2026-07-07

### Changed

- Split controller guidance into a terse canonical `SKILL.md` core plus
  on-demand `protocols/guidance-extended.md` elaboration, with tiered
  controller guidance for when to load the extended file.
- Corrected the worker marker grammar and capacity-default documentation to
  match the script authority: `goalflight_watch.py` marker kinds and
  `goalflight_agent_limits.py` capacity defaults.
- Added compact rules for explicit-mission precedence over the store frontier,
  scoped `goalflight_messages.py relay` usage, deferred tool-schema discovery,
  and `<skill-root>` resolution.
- Corrected `--submit` semantics in dispatch prose: drain-on-submit is the
  default (bare `--submit` queues and immediately drains once); only
  `--no-drain-on-submit` is queue-only.
- Prompted bash-tail workers launched by `goalflight_dispatch.py` now receive
  their resolved prompt path (`GOALFLIGHT_PROMPT_FILE`) plus a standing re-read
  instruction, so pinned briefs survive worker-side compaction (ACP wiring is a
  tracked follow-up).

### Migration (1.2.0 → 1.2.1)

- Claude Code (native): the skill loads from the installed skill checkout;
  update that checkout to this version. No wrapper regeneration needed.
- Codex Desktop plugin: re-run `./install.sh codex` — the plugin cache path is
  version-pinned, so the 1.2.1 cache registers only on re-install.
- grok / cursor / opencode copied wrappers: re-run `./install.sh <host>`;
  symlink/link-mode installs track the checkout automatically.
- Compatible: no command-interface changes; all `SKILL.md` section anchors
  preserved; new protocol files ship with the repo; `allowed-tools` narrowed
  only by removing unused `TodoWrite`.

## [1.2.0] — 2026-07-02

### Added

- Task-store migration flow for importing existing markdown lists as draft items,
  including guarded `harvest --source` scanning, `migrate --source` previews,
  source caps, managed-state skip summaries, `append` notes, and `pipe`
  handoff output for queued work.
- Work-package file adapter: `harvest --source <glob> --file-as-task` imports
  one draft item per matched file — title from the first H1 (work-package
  label prefixes stripped precisely; prose headings preserved), `**Status:**`
  header token mapped (READY/TODO/IN_PROGRESS import, DONE/SUPERSEDED skip
  with counts), `**Priority:**` as a tag, capped body as the draft prompt,
  edit-stable file-path-scoped dedup, and whole-file consumption (no bullet
  or table leakage). Field-proven on a 55-file work-package corpus:
  1,867 bullet fragments → 48 clean file items.
- Migration parser depth: markdown table rows with explicit open-work states
  import as candidates (closed/neutral rows skip); `--headings-as-tasks`
  promotes work-item headings and captures each promoted section's body as the
  draft's prompt (context-rich, zero phantom bullet candidates); row-scoped
  dedup keeps repeated row-local titles while staying idempotent across runs
  (position-stable semantics documented). Field-proven by migrating this
  repository's own historical backlog and goal queues into the store.
- Loop-control verbs and readiness surfaces for continuing queued work from the
  task store, including autonomous resume guidance when ready frontier items
  exist.
- Dashboard layout under `dashboard/`, backed by `docs-private/tasks.jsonl` and
  a generated `dashboard/tasks-data.js` mirror.

### Changed

- **Dispatch is detached/background by default.** Direct `goalflight_dispatch.py`
  launches now return immediately after `DISPATCH-LAUNCHED` instead of blocking
  until the worker reaches a terminal state; pass the new `--foreground` flag for
  the previous synchronous blocking behavior. This is an operator-visible timing
  change: script callers that need to block until terminal status must pass
  `--foreground`. A one-line stderr notice fires on the default path so
  un-migrated callers notice the new timing. `--foreground` is mutually exclusive
  with `--submit` (already async).
- Project scaffolding now ships an empty task store by default and generates the
  dashboard mirror from an existing `docs-private/tasks.jsonl` when one is
  present.
- Installed project instructions pin the runtime root to `~/.goal-flight/skill`;
  init rewrites older generated pins and doctor verifies the resolved root
  contains `scripts/goalflight_session_status.py`.
- Quota and dispatch lifecycle reporting keeps ephemeral status derived from
  runtime state rather than durable task fields.

### Fixed

- Fresh scaffolds no longer seed example task ids that can contaminate `next` or
  resume output.
- `session_status --text` prints the resume directive whenever the ready frontier
  is non-empty, even if no queue file is active.
- `append` rejects duplicate ids in a batch before mutating items, and `list
  --lane` now reports reserved-lane near misses instead of silently returning an
  empty result.

## [1.0.11] — 2026-06-24

The controller-mail system: a worker can reach its controller, and the controller
learns it has mail from the `status` call it already runs — no separate poll, no
long-poll teardown. Folds two independent review rounds (read-side hang +
cross-controller suppression; write-side liveness + retry storm).

### Added
- `goalflight_status.py` now surfaces a read-side **"you have mail"** hint on the
  aggregate status output (text + the `--json` payload): a fresh, fail-open inbox
  check so a controller learns it has open user-needs without remembering to poll
  `goalflight_messages relay`. The hint lists each open need with its dispatch id,
  kind, and text — enough detail to follow up straight from a status check — and is
  **scoped to the controller's own workers** (the mailbox is machine-global, so it
  never shows another controller's workers' needs). Computed fresh on every call,
  never stored in any status JSON. It rides the single aggregate poll that already
  covers every worker — `--wait` stays deliberately mail-free so a message never
  collapses a multi-worker long-poll. The presentation lives in
  `goalflight_messages.controller_mail_summary()` (beside the rest of the mail
  domain); status only delegates.

- Worker→controller mail bridge: the watcher posts a worker's `USER-NEED` /
  `USER-CONFIRM` / `BLOCKED` markers as envelopes into that dispatch's inbox, so the
  controller's status mail hint surfaces the question/blocker text. Reuses markers
  workers already emit (no new worker capability), urgent-trio only, deduped
  (in-memory + restart-safe), and strictly best-effort so it can never stall or storm
  the watcher's liveness loop.

### Fixed
- `goalflight_messages.collect_inbox_paths` skips non-regular files: a FIFO/device
  named `*.jsonl` in an inbox dir would block `read_text()`'s `open()` and hang a
  status call before the read-side fail-open guard could fire. Protects the new
  status mail check, `relay`, and every other inbox consumer.
- A scoped status mail check now reads only the controller's own inboxes and is
  per-inbox tolerant, so an unrelated controller's corrupt or large inbox can
  neither suppress the controller's own need nor slow the scoped call.
- The shared mail writer fails closed on a non-regular inbox: `read_envelopes`
  treats a FIFO/device as empty (non-blocking stat) and `post_message` raises
  before any `open()`, so CLI/MCP/direct callers — not just the watcher bridge —
  can never hang on a FIFO inbox.

## [1.0.10] — 2026-06-24

Dispatch ergonomics + remote-drain + status-trust + codex-worker-search
follow-ups to 1.0.9.

### Added
- `drain --remote-node <name>`: opt-in dual-drain that launches each claimed queue
  entry on a fleet node over SSH instead of locally, reusing the queue claim/token
  single-launch machinery and gating real SSH behind the live opt-in. Local drain is
  unchanged when the flag is absent. (#10)
- `scripts/install-drainer.sh`: idempotent installer (install/status/uninstall/
  `--dry-run`) that renders a portable launchd plist template into the user's
  LaunchAgents, plus `protocols/drainer.md` documenting the reaper-proof
  out-of-session drainer model (and a systemd-timer note for Linux controllers). (#14)
- `goalflight_status.py --verify-artifacts <id>`: confirm a worker's declared output
  paths by direct `open()` of the exact paths named in its terminal marker, never by
  directory enumeration (`ls`/`find`/`git status`/`grep`) — which can read stale for
  minutes on local APFS and nearly drove a destructive re-author. Exit 0 = all declared
  artifacts present + non-empty.
- Optional per-pass pre-launch hook for local drains (`GOALFLIGHT_DRAIN_PRELAUNCH_HOOK`
  or `scripts/ext/drain-prelaunch-hook`): a neutral, best-effort extension point run once
  per local drain pass with the about-to-launch agent labels. Absent hook = no-op; zero
  account/billing semantics in tracked code.
- codedb registration for codex workers (`scripts/register-codedb-codex.py`, wired into
  setup, ON by default; opt out with `GOALFLIGHT_CODEX_CODEDB=0`). codedb is read-only
  indexed code-intelligence and the safe search swap-in for the disabled context-mode.
  The registrar writes a per-tool `approval_mode = "approve"` entry for every read-only codedb
  tool (the server's live advertised surface minus the write tool `codedb_edit`) — load-bearing,
  because in `codex exec` an MCP call with no approval config is cancelled and for `codedb_context`
  that cancellation reproduces the exec-mode elicitation wedge (verified 2026-06-24). It repairs an
  existing codedb server block that lacks those approvals (not just absent configs) and no-ops when
  the codedb binary is absent (won't register an unspawnnable server).

### Changed
- context-mode is now OFF by default for dispatched codex workers (`codex exec` gets
  `-c mcp_servers.context-mode.enabled=false`; codex-acp posture defaults off too).
  This removes the exec-mode elicitation wedge at the source instead of relying on
  per-prompt "no ctx_*" instructions. Opt back in with
  `GOALFLIGHT_CODEX_CONTEXT_MODE=enabled`; grok-acp/cursor and the user's interactive
  `~/.codex` config are unaffected. (#18)
- The installer's codex context-mode registration is now opt-in, aligned with the
  runtime default-off above: default codex setup no longer writes a context-mode MCP
  block the worker boundary always disables. Opt in with `GOALFLIGHT_CODEX_CONTEXT_MODE=1`.

### Fixed
- A detached (drain/launchd-launched) worker is no longer falsely classified
  `orphaned`/`controller_dead` when its ephemeral launcher exits: controller-pid
  liveness is non-terminal for detached records and the state is re-derived from the
  authoritative worker pid+identity (live → live, success-marker tail → complete,
  genuinely gone → worker_dead). (#28)
- Worker-liveness false-death cluster (`goalflight_chunk_summary.py` + `goalflight_status.py`):
  a watcher-detached-but-alive worker is no longer reported `wedged`/`takeover` (it now
  reads `running` when identity-matched live); `chunk_summary` rechecks liveness at read
  time (pid + start-time identity, never the watcher's frozen `worker_alive`) and shares
  the aggregate's output-tail reconciliation so the two agree; `--done` reports terminal
  only on real terminal-marker evidence or an unambiguous terminal state (a between-turn
  lull or a liveness-recheck state no longer falls through to a false `done`); and an
  output-tail marker observed while the worker is still alive is kept as a diagnostic
  only, never surfaced as a terminal signal that would false-`done` a live worker.
- Remote drain now pins each launch to the commit resolved at SUBMIT time (persisted
  40-hex `base_sha` on entry + request) instead of re-resolving HEAD at drain time, so a
  checkout that advances between submit and drain can't build the remote worktree at the
  wrong tree; an entry without a persisted base fails closed. Remote drain also fails
  closed when a queued account name doesn't map to a fleet billing account instead of
  silently defaulting. Local drain is unchanged.
- codedb-for-codex registration fails closed: it auto-approves only an explicit read-only
  allowlist of codedb tools (never "everything advertised minus a denylist", which would
  silently approve a future mutating tool), and refuses to modify a config that is invalid
  TOML instead of replacing it with still-invalid appended content.

### Docs
- Controller-side advisory for a transiently-unavailable auto-mode safety classifier:
  retrying usually works (the classifier recovers in seconds); if it persists, route
  read-only tools (which bypass it) and send writes to a sandboxed worker. Never globally
  disable the safety classifier. (`protocols/dispatch-routing.md`)

## [1.0.9] — 2026-06-20

Wait-reliability + correctness + architecture release. Makes `--wait` trustworthy
and bounded so a controller (or an overnight loop) never hangs on a dead or wedged
worker; fixes a completed-worker false-death class; closes the verified
dispatch/fleet spine blockers from the bug-sweep dogfood; and consolidates
duplicated vocabulary / path / env logic with no behaviour change.

### Added

- **`--wait` bounded-on-crash + staleness + heartbeat.** `goalflight_status.py
  --wait` now resolves a crashed/exited worker to a terminal `worker_dead` after
  `--crash-grace-s` (default 90s), and an alive-but-wedged worker (frozen tail +
  confirmed-idle CPU) to `worker_stalled` after `--stale-grace-s`, instead of
  polling to the wait-timeout — so the call always exits and the caller is
  re-invoked rather than hanging. Adds a progress heartbeat (`--heartbeat-s`:
  last-append age, tail growth, CPU%) for long waits. A live / identity-matching
  worker whose tail is still growing or whose CPU is non-trivial is never resolved
  (the genuinely-working guard). (#22, #24)

### Fixed

- **Reconcile false-death when the terminal marker is not the last line (D022).**
  A worker that emits `READY:`/`COMPLETE:` followed by a trailing TL;DR or summary
  was reported `worker_dead`. Status reconcile now uses the watcher's whole-tail
  reconciliation scan (skips code fences, diff hunks, and prompt echoes, takes the
  last valid marker) instead of a last-line-only check.
- **Blank path env vars no longer resolve to the working directory (D019).** A
  set-but-blank `GOALFLIGHT_STATE_DIR` / `GOALFLIGHT_FLEET_DIR` /
  `GOALFLIGHT_MESSAGES_DIR` returned `""`, and `Path("")` is the cwd, so state
  scattered across modules. Shared `goalflight_compat.resolve_state_dir()` /
  `resolve_env_path()` (strip-blank, resolved at call time) is now used everywhere.
- **Only CONFIRMED-idle CPU kills or stalls a worker (#27).** An unmeasurable CPU
  sample (`None`, e.g. a transient `ps` failure) no longer counts as idle in the
  watcher, the ACP quiet-kill, or the `--wait` stall path — one shared
  `goalflight_liveness.cpu_confirmed_idle()` predicate; the time / tail-growth gate
  stays primary, so a transient probe failure can't terminate a healthy worker.
- **Dispatch claim/recovery, rate-pressure, and remote-fleet spine.** Hardened the
  durable queue claim/recovery lifecycle (D001–D006); anchored rate-limit pattern
  matching and ordered account-rate before model-capacity (D012); hardened the
  remote-dispatch fleet path including a python-only interpreter allowlist
  (D013–D018).

### Changed

- **Single source of truth for terminal states + markers (DRY).** The terminal-state
  and terminal-marker vocabularies were duplicated across modules and had diverged
  into two latent bugs (states not counted terminal in one consumer; `FAILED`/`READY`
  missing from a marker set). Consolidated into `goalflight_dispatch_states` and
  `goalflight_watch`, with every consumer routed through them.
- **Architecture: shared leaf helpers + broken import cycles.** Extracted the
  duplicated filename-sanitizer / tokenizer / nearest-path / rate-signature helpers;
  split the fleet store/locks out of the fleet CLI; broke the
  `capacity ↔ rate_pressure` and `dispatch ↔ acp_run` import cycles via leaf modules.
  Behaviour-preserving structural change.

### Tests

- Poison-pair coverage for the wait primitive (crash → `worker_dead`, wedge →
  `worker_stalled`, growing-tail never-stall, heartbeat), the reconcile false-death,
  env-path resolution, the terminal vocabulary, and the drain-replay argv +
  release-stale liveness gates (D020).

## [1.0.8] — 2026-06-19

Dispatch-reliability + bug-sweep release. Fixes the worker-death root cause
(detached bash-tail workers killed/reclaimed by cleanup_ghosts/release-stale) and
the completed-but-reported-failed false-fail (prefixed terminal markers); adds
drain liveness (no-drainer warning + opportunistic drain-on-submit) and
priority-ordered draining; ships the lane-fill bug-sweep workflow as a
discoverable `/goal-flight bug-sweep` command + protocol.

### Documentation

- **Operator recipe for `cooldown` — pause a vendor until its limit resets.**
  `protocols/dispatch-routing.md` (`## Capacity gate`) now documents
  `goalflight_capacity.py cooldown set/clear` as the manual lever to hold a
  provider's new launches until its 5h / credit window resets: a `drain`'s
  capacity acquire blocks on the cooldown so the entry is restored (not launched,
  not lost), in-flight workers finish, and held `--submit` entries auto-relaunch
  (idempotent) on clear/expiry. Cooldown is machine-local file-backed runtime
  state (the state dir's `capacity.json`), not repo state. The manual precursor to
  the planned proactive usage gate. (Command already shipped in the capacity CLI;
  this makes it discoverable.)
- **Lane-fill bug-sweep protocol (`protocols/lane-fill-bug-sweep.md`).** Light
  guidance for a multi-worker bug sweep that harvests bugs without saturating
  controller context: shared frame + domain×lens matrix → lane-fill READ-ONLY
  one-shot audit → harvest → consolidate (BLOCKING-vs-backlog + speculative class
  mint) → adversarial verify → surface only verified blockers → routing-tiered,
  worktree-free grouped fixes via a serial integrator. Records the dispatch
  reliability rules a self-dogfood proved (out-of-session/launchd launch; codex
  workers instructed off context-mode). Complements `protocols/review-mining.md`.

### Added

- **Drain-liveness: no-drainer warning.** `goalflight_status.py` now emits a
  `queue_pending_no_drainer` WARN (in both the JSON payload and text output) when
  the dispatch queue has pending requests but no live drainer is detected — a
  scheduled drain agent or a running `drain` process. Surfaces the otherwise
  silent stall where queued requests never advance. Drainer detection matches a
  real `drain` invocation by argv (program basename + exact subcommand), not a
  substring, so lookalike commands cannot mask the warning.
- **Drain-liveness: opportunistic drain on submit.** `--submit` runs one
  non-blocking drain pass after writing the durable queue entry, so a lone
  request self-launches immediately when capacity allows instead of waiting for
  the next scheduled drain. Default on; `--no-drain-on-submit` opts out. The pass
  is claim-token safe (never double-launches) and any failure never fails the
  submit — the durable entry remains.
- **Priority-ordered drain.** `drain` now launches queued requests in priority-lane
  order (critical → normal → bulk), then FIFO by submit time within a lane, instead
  of alphabetical filename order — so a high-priority request no longer waits behind
  an alphabetically-earlier backlog. Priority is read per entry and degrades safely to
  `normal` when missing/unrecognized; an unreadable entry is decided authoritatively
  at claim time (the ordering pre-scan never tombstones a valid entry).
- **`/goal-flight bug-sweep` command.** Discoverable skill-surface entry for the
  lane-fill bug-sweep campaign (`commands/bug-sweep.md` → `protocols/lane-fill-bug-sweep.md`),
  with `--mode <milestone|qa|bug-hunt|predicate>` and the `--anchor` re-review knob.
  Surfaced via the agent command list and the protocol index (kept out of the
  SKILL.md router table to stay under the lean-router size budget).

### Fixed

- **Detached bash-tail workers no longer killed mid-run (worker-death root cause).**
  A bash-tail worker launched from the queue (drain/submit) is detached from its
  short-lived launching controller. Previously its pidfile lacked a `detached`
  flag, so `cleanup_ghosts` would `kill` the live worker once the launcher pid
  went dead; and its capacity lease, keyed to the dead launcher pid, was freed by
  release-stale. Now the detached launch stamps `detached: true` (cleanup_ghosts
  preserves the live worker, with a process-identity guard against pid reuse, and
  still unlinks genuinely dead detached pidfiles) and re-parents the lease to the
  worker pid; release-stale treats a live `worker_pid` as authoritative, so a
  live detached worker is never reclaimed even if the reparent handoff fails.
  This was the cause of intermittent `worker_dead_no_terminal_marker` deaths.
- **Terminal-marker scan tolerates diff/markdown-prefixed markers.** A completed
  worker whose terminal marker is rendered diff-style (e.g. `+READY:`) followed by
  trailing transcript lines was reported as a false failure: the worker-dead
  reconcile scan treated the `+`-prefixed marker as diff content, found no marker,
  and exited nonzero. The scan now strips a single leading `+ `/`- `/`> `/`+`/`-`/`**`
  prefix and matches the terminal marker **only outside a real `@@` diff hunk** (a
  `+READY:` genuinely quoted inside a code diff stays non-terminal); live last-line
  detection and the marker regex are unchanged.

## [1.0.7] — 2026-06-17

Dispatch-reliability release. Closes the launcher-death failure mode (a
harness-reaped launcher could strand a dispatch with no ledger trace), makes
worker liveness robust under CPU-sample denial, wires provider rate-limit
signatures into capacity handling, and adds a milestone-DUE detector.

### Added

- **Durable dispatch queue (`--submit` / `drain`).** `goalflight_dispatch.py
  --submit` writes a durable, idempotent-by-dispatch-id queue entry and exits
  without blocking on capacity; `goalflight_dispatch.py drain` is a short-lived,
  cron-safe pass that launches whatever fits the live capacity caps and exits in
  ~1s. A reaped launcher can no longer strand a request — state is reconciled
  from the worker output tail plus terminal marker, and stale-claim recovery is
  launch-token safe (no double-launch across the spawn/ledger window).
- **Milestone-DUE detector (`goalflight_milestone.py`).** Commit-cadence
  milestone detector surfaced in the status payload and text output.

### Changed

- **Remote claude-acp worker path with a built-by-default launcher fix.** The
  supported Claude worker surface is remote claude-acp on a non-sandboxed node
  (local/sandboxed is intentionally unsupported — no pty under the host sandbox,
  host keychain unreachable over non-interactive ssh); the node is authed by a
  headless token passed through the launch env allow-list. `install.sh
  claude-acp` now builds the pinned upstream TUI-submit fix from source by
  default (Rust/cargo) and auto-retires once it publishes to npm. End-to-end
  recipe: `docs/fleet.md`.
- **Dispatch state-machine asymmetry.** `watcher_stopped` stays non-terminal (a
  live-but-quiet worker may still need salvage, so capacity and ledger stay
  open) while `controller_dead` is terminal and its leases are pruned.
- **Review-job no-progress timeout is CPU-sample-aware (grace-then-reap).** An
  unavailable CPU sample earns an extended grace instead of an instant kill;
  past the grace a still-quiet worker is reaped — required under sandboxes where
  CPU sampling is permanently unavailable, so a genuinely wedged worker cannot
  run unbounded.
- **Rate-limit signature detection.** Adds retry-wrapper exhaustion and hard
  credit-depletion signatures (beyond the existing 429 / "rate limit" prose) and
  scans the worker-dead tail for them; matching stays failure-state-gated.

### Fixed

- **Status tail-reconcile no longer false-promotes a live worker.** Idle output
  alone is insufficient; promotion to complete requires pid-dead or
  identity-unavailable.

### Tests

- The slow, environment-flaky live opencode ACP probes are skipped at execution
  by default (`GOALFLIGHT_LIVE_OPENCODE=1` to run); `--list` collection stays
  complete.

## [1.0.6] — 2026-06-13

Remote-worker (fleet) hardening: the SSH/ACP fleet path is now live-proven
end-to-end and hardened against the reliability gaps a live-smoke run plus a
multi-engine audit surfaced. Also folds in worker-engine and review-discipline
fixes accumulated since 1.0.5.

### Added

- **Start-of-pipe tool-smoke canary.** Before committing a goal-loop to a
  `(node, agent)`, a cheap one-turn canary exercises a real tool round-trip in
  the target worktree; a red canary refuses the dispatch with a teaching
  diagnosis. Catches a worker whose tools are broken in that environment (e.g. a
  repeated `tool_output_error`) before it burns a goal-loop. Paired with
  worker-side runaway caps (tool-error-loop + event ceiling) so the failure mode
  is guarded at both ends of the pipe.
- **Dirty-worktree salvage.** A worker that dies (pid gone) with uncommitted
  changes now becomes `salvage_needed` and holds its account lock, instead of a
  silent terminal that strands the work and frees the lock. `salvage
  --dispatch-id` records the lock identity in the manifest and `salvage-complete`
  releases exactly that fenced lock; salvage-held locks are exempt from the TTL
  reaper.
- **Worker agent stderr capture.** ACP worker stderr (including the agent
  server's own errors, e.g. a `-32603` from a revoked upstream token) is captured
  to the dispatch dir for file-only diagnosis, no live SSH dig required.
- **Epoch-aware status mirror.** Status records carry a per-lineage epoch, so
  mirror ingest survives a node reboot / status-file recreation (remote `seq`
  resets) instead of wedging permanently; a recovery relaunch mints a fresh
  epoch.

### Fixed

- **Fleet account-lock lifecycle.** A terminal dispatch now releases its account
  lock (it could previously be stranded with `account_key=null`, stalling the
  account); the worker-final states `tool_timeout`, `stalled`,
  `remote_turn_silence`, and `failed_worktree` are recognized terminal so they
  release too (centralized in a shared state vocabulary). A dirty-dead worker's
  lock is held until an explicit post-salvage release.
- **Auth probe validation.** The dispatch auth probe performs an authenticated
  check for codex, openai, and anthropic accounts (codex/openai fail closed on a
  revoked token instead of greening on logged-in *presence*; anthropic uses
  `claude auth status --json`'s `loggedIn`) and requires current account↔node
  link membership before dispatch. A transient or empty probe is *inconclusive*
  (and re-probes) rather than a false red, a logged-in account whose org/email
  contains a denial keyword is not false-redded, and a legacy `fleet.json` no
  longer hard-blocks dispatch after upgrade. grok and cursor remain presence checks.
- **Mirror ingest survives legacy workers and reboots.** Beyond the epoch path
  above, a legacy (pre-epoch) worker that recreates its status file after a reboot
  no longer wedges ingest permanently — the consumer resets its baseline on a
  `worker_pid` birth-signal change (persisted durably so a watcher restart still
  recovers), and a `starting`→`running` transition is no longer dropped by the
  seq gate.
- **Per-node `state_dir` ingest.** A node configured with a non-default
  `state_dir` no longer has its own status path rejected by the read confinement
  (which had silently failed ingest for that node). Mirror ingest also rejects a
  payload whose `dispatch_id` does not match the expected dispatch.
- **Dirty self-reported-terminal salvage.** A worker that self-reports a failure
  terminal with a dirty worktree now goes through the same `salvage_needed`
  lock-hold gate as a pid-dead worker, instead of releasing the lock and stranding
  the work.
- **Recovery-lock reclaim.** A launcher killed mid-recovery no longer strands
  `launch_recovery.lock` and permanently blocks recovery of that dispatch id; the
  lock records owner pid + start-time and is reclaimed when the owner is dead,
  pid-reused, or TTL-expired (a live owner still blocks).
- **Duplicate-launch race.** An atomic node-local launch marker
  (`O_CREAT|O_EXCL`, written before the prompt and `Popen`) prevents an SSH-drop
  recovery retry from double-spawning a worker for the same dispatch id.
- **ACP venv re-exec.** The venv re-exec guard no longer resolves symlinks (the
  managed-venv python symlinks to the system interpreter); resolving them had
  collapsed the comparison and broken *all* remote ACP dispatch (`SDK missing`).
- **Mirror schema + idle-safe updates.** The fleet mirror accepts the real remote
  status schema written by ACP workers; the worker-CLI update gate skips busy
  workers so updating codex/grok/claude never crashes an in-flight dispatch.
- **SC-13 sweep follow-up.** Gated a missed ACP pid-ledger delay test hook
  through the shared test-mode helper so a stray env var cannot inject a sleep
  into a production launch.
- **Chip suppression during runs.** The context-discipline PreToolUse hook now
  blocks `spawn_task` chips while a goal-flight run is active — reaching even
  Agent/Workflow subagents that never load the skill — and routes the finding to
  the goal-queue Backlog instead (chips strand git worktrees). It gates on the
  authoritative session-status verdict (stale/no-queue/terminal states allow, so
  it can't over-block), fails open on any error, and honors a
  `GOALFLIGHT_CHIP_OK=1` override.
- **grok worker dispatch no longer passes `--permission-mode`.** grok CLI 0.2.39
  regressed so that in single-turn `--prompt-file` mode, **every** `--permission-mode`
  value stops the file-write tool from writing — none produce the file; only
  omitting the flag does. Probe (`grok-composer-2.5-fast`, write-a-file prompt):
  omit-flag writes the file + emits the terminal marker (rc=0); `default`/`acceptEdits`
  are 1-byte no-ops with no file; `auto` is a 0-byte no-op; `dontAsk` prints a normal
  completion marker but still skips the write. The empty no-ops make the watcher
  record `worker_dead_no_terminal_marker` — how the shipped `acceptEdits` killed four
  grok-research dispatches on 2026-06-10 (~18-25s, empty tails); `dontAsk` is worse,
  faking a clean finish with no artifact. The values all remain valid in `grok --help`,
  so this is a CLI regression, not a parse error. `build_worker` now emits the grok
  preset with **no** `--permission-mode` flag (the only invocation that permits
  non-interactive in-cwd edits); `bypassPermissions` was rejected as too broad and a
  per-dispatch healthcheck as needless critical-path latency. Locked by a regression
  test and a `build_worker` comment; legacy `protocols/legacy/bash-tail.md` updated.

## [1.0.5] — 2026-06-09

Post-1.0.4 polish from a package audit + a cross-slice consolidation review.

### Fixed

- **Worker-liveness consolidation.** `done_code()` and the dispatch ledger no longer classify
  `watcher_stopped` (a terminal-marker worker whose watcher exited) as terminal before a liveness check —
  they reconcile pid+start-time identity, so `--wait`/`--done` report a still-alive worker as live (needs
  reattach) rather than done; a marker + dead worker stays terminal. `--wait` evaluates each row's liveness
  once per poll.
- **Status reads are pure.** `goalflight_status.py` no longer persists capacity pruning on a status read or
  `--wait` poll (`capacity.json` is shared across sibling projects).
- **claude-acp stopgap patch hardened.** Named the Claude Code 2.1.169 TUI timing constants, restricted the
  assistant-line screen extraction, and added Rust unit tests (upstream PR `moabualruz/claude-code-cli-acp#1`;
  vendored patch re-generated).
- **Fleet cleanup-before-fetch coverage.** Direct regression test that a nonzero `git_prune_claude_refs`
  aborts the dispatch before fetch with redacted output.

### Docs

- Narrowed the OpenCode dispatch-routing claim (OpenCode is not a `goalflight_dispatch.py` preset — it routes
  via host helpers / raw `-- <cmd>` passthrough). Added SKILL navigation + command-doc entries for `--wait`,
  the doctor write-probe + claude-acp stopgap probe + installer, capacity adaptive walk-back, and
  `goalflight_cleanup_dispatch_refs`.

## [1.0.4] — 2026-06-09

Dispatch-reliability + worker-engine release on top of the 1.0.3 dispatch-death fix.

### Added

- **Multi-dispatch `--wait`.** `goalflight_status.py --wait <id1,id2,...>` (comma or
  repeated) blocks until every named dispatch reaches a terminal state via the
  authoritative `done_code()` liveness, with `--wait-timeout`/`--poll-s`; the
  dispatcher prints the canonical wait hint after launch.
- **Doctor worker write-probe.** `goalflight_doctor.py --worker-write-probe` verifies an
  engine can write a file end-to-end (catches engines that "finish" without persisting).
- **Adaptive capacity walk-back.** Repeated provider "model at capacity" signals now feed
  a transient, **label-scoped** effective-cap reduction (`min(static, recommend())`) so
  new dispatches queue instead of failing and killing in-flight workers; surfaced in
  status and aged out by the rolling ledger window (no permanent cap mutation).
- **Dispatch-ref cleanup.** `goalflight_cleanup_dispatch_refs.py` (+ allowlisted
  `git_prune_claude_refs`, run before fetch) prunes corrupt/stale `refs/heads/claude/*`
  that break fleet fetch; preserves checked-out worktree + remote-backed refs and fails
  closed if the protected set can't be determined.
- **cursor + claude-acp** wired into the unified dispatcher happy path.
- **Opt-in claude-acp patch-compile installer (stopgap).** `scripts/install_claude_acp_patch.sh` applies the
  vendored `patches/claude-code-cli-acp-2.1.169-tui-submit.patch` (the upstream TUI-submit fix — PR
  `moabualruz/claude-code-cli-acp#1`) to an installed `claude-code-cli-acp@0.1.1`: clones the pinned upstream
  base, builds with cargo, and swaps + ad-hoc-codesigns the platform binary (run-scoped backup + atomic
  restore on any failure; idempotent; skips once upstream ships a fixed release). A `goalflight_doctor.py`
  probe flags an unpatched adapter and points to the script. Not auto-run by `install.sh`; cargo required.

### Fixed

- **grok workers execute tools + emit terminal markers.** A grok-only prompt preamble
  forces tool execution and a final `COMPLETE:` marker, ending the
  `worker_dead_no_terminal_marker` failures; a conservative routing guard gates grok
  file-writing on a passing write-probe. grok-research default model corrected to
  `grok-composer-2.5-fast`.
- **claude-acp handshake.** `claude-code-cli-acp` only enters ACP stdio mode with no argv;
  the default `--model` injection is removed and an explicit model is applied via the ACP
  session.
- **Dispatch ergonomics.** Code-writer default idle window raised to 600s (read-only /
  research keep 180s); `--done` treats `idle_timeout` as live only after an identity-aware
  pid+start-time check, with a reattach hint; read-only review dispatches that expect a
  file write are refused (inline-return is allowed); reused non-terminal dispatch ids are
  refused (dup-id collision).
- **Terminal marker precedence.** A dead worker that emitted a recognized terminal marker
  is classified terminal regardless of pid liveness (the idle real-pid check applies only
  when no marker is present).
- **Fleet.** Hermetic fleet dispatch contracts cover planning, auth gating, redaction,
  and failure handling; live remote dispatch remains pending its first recorded smoke.
  An auth-probe tooling failure (exit 127 / no-JSON) is treated as inconclusive and
  re-probed instead of cached as an authoritative auth-red; `--prompt`/`--prompt-b64`
  are redacted across every serialized ssh argv, preview, and failure-output path.
- **opencode smoke tests** skip (rather than fail) when the OpenCode/LiteLLM backend is
  unhealthy.

### Docs

- cursor orchestrator wake-on-worker-completion (background shell + marker contract);
  fleet remote git lifecycle; gotchas index. SKILL kept within its byte/line budgets.

## [1.0.3] — 2026-06-04

### Fixed

- **Dispatch-death: crash-safe worker detachment + watcher terminal-state on
  death.** Bash-tail workers could die mid-verify and the decoupled watcher die
  with them, freezing `status.json` at `running`/`worker_alive: true`
  (false-alive). Workers now launch through a detached daemon helper reparented
  into their own session so launcher/harness teardown can't reap them; the
  watcher runs detached with signal/`atexit` handlers that flush a terminal
  status on teardown, and the dispatcher repairs terminal state from the tail
  marker if the watcher dies first. The poller never finalizes while the worker
  is still alive, idle-times-out a quiet post-`COMPLETE` worker to terminal
  (while letting CPU-active verifies keep waiting), and validates status
  identity (`dispatch_id` + `worker_pid`) so a reused dispatch id can't inherit a
  prior run's terminal result. macOS `caffeinate -dimsu -w <pid>` (Darwin-only)
  holds a power assertion scoped to the worker lifetime. `goalflight_status.py`
  is authoritative for liveness; raw `status.json` is a heartbeat/terminal
  surface.

## [1.0.2] — 2026-06-04

### Added

- **Vendored autoreview** — the structured code-review closeout skill (Codex default; a
  second-model complement to gstack `/review`) is now bundled in-repo at `autoreview/`
  rather than requiring an external helper checkout. `scripts/autoreview.sh`, the doctor
  probe, and the init / chunk-review docs default to the in-repo
  `autoreview/scripts/autoreview`; MIT-licensed, with attribution preserved in
  `autoreview/NOTICE`.

## [1.0.1] — 2026-06-03

**Hardening + reliability release on the 1.0.0 fleet foundation: crash-safe unified
dispatch, Windows/WSL Phase-1, the controller-behaviour Golden Master, a context-discipline
layer, and an intent-based multi-engine worker mix.**

### Added

- **Crash-safe unified dispatch** — detached worker + decoupled watcher, pid-identity
  verification, capacity + ledger registration, `--stats` accounting, shape-aware steer
  (message an in-flight worker), and an ACP library entrypoint with a SIGTERM bridge.
- **Windows / WSL Phase-1** — read-layer foundation, WSL=Linux dispatch baseline,
  refuse-gated native-Windows control plane, python launcher, encoding + autoupdate.
- **Golden Master of controller behaviours** — schema + codified entries (R1–R26 +
  high-recurrence regressions), a Codex-first behaviour harness, the compaction-resume
  drill, and a multi-host runner.
- **Context-discipline layer** — file-backed Agent returns, Read>5KB / foreground-duration
  / engagement-lint protocols, hooks + wrappers, and a `goalflight_push_audit` guard.
- **grok-code / grok-research split** — intent-based worker labels (Composer 2.5 for code,
  grok-build for research); bare `grok` retired.
- **Install + ops** — opt-in agent-traits installer, fleet worker install scripts,
  `~/.goal-flight` canonical install path, terse status surface, controller→orchestrator rebrand.

### Changed

- READY registered as a last-line terminal marker; omitted `--model` defaults to the
  strongest model; per-worker `--model` passthrough on both transports.
- context-mode posture: the controller may use it for its own context discipline; the
  worker-churn guards are preserved.

### Fixed

- Hardening-sweep P0s: worktree ACP dispatches scoped into status; capacity TTL-prune
  liveness-gated (no live-lease eviction); live bash-tail workers protected from cleanup
  SIGKILL; terminal-marker injection guard; empty `GOALFLIGHT_STATE_DIR` → default, not cwd.
- Resume forces an end-to-end `SKILL.md` reload as unconditional STEP 0 (compaction-survival).

### Security

- Denied permissions downgrade to blocked (not silent success); title-allow regex layered
  after hard safety gates; sandbox base + executable-surface guard.

## [1.0.0] — 2026-05-26

**Major release: multi-node fleet dispatch, four orchestrator hosts, action router,
and canonical docs layout.**

### Added

- **Fleet layer** — `goalflight_fleet.py` bootstrap/validate/dispatch/watch/reconcile
  contracts for SSH-backed remote workers, billing account locks, and status mirror sync.
  Hermetic tests cover the contracts; live remote dispatch is pending its first recorded smoke.
- **Action router** — `bin/goalflight` unified entrypoint over `config/actions/`
  and `goalflight_actions.py`.
- **OpenCode orchestrator port** — full ACP + bash-tail + prompt + self-dispatch
  support; promoted to `supported` worker (not survey stub).
- **Public docs tree** — `docs/architecture.md`, `docs/hosts/cursor.md`,
  `docs/hosts/opencode.md`, `docs/fleet.md`, root `CONTRIBUTING.md`.
- **Canonical host scripts** — OpenCode helpers under `scripts/hosts/opencode/`
  with flat `scripts/opencode_*.py` compatibility shims.
- **Manual prompt matrix** — `test/manual/test_acp_prompt_matrix.py` for hermetic
  checks and opt-in live worker/fleet smoke scaffolding.

### Fixed

- **ACP sentinel hygiene** — `BLOCKED: none` / `USER-NEED: none` no longer wedge
  dispatch when the model emits placeholder marker lines.
- **OpenCode register_context_mode REPO_ROOT** — fragment merge now resolves the
  skill repository correctly from `scripts/hosts/opencode/`.

### Changed

- **Orchestrator hosts** — Claude Code (reference), Codex, Cursor, and OpenCode
  ship as sibling controller/worker adapters with shared `SKILL.md` core.
- **Installed skill resync** — copied host installs must be refreshed with
  `./install.sh <host>` after source skill/support-file changes; doctor surfaces
  `installed_skill_drift` JSON and `installed_skill_md_hash` text WARNs.
- Root `ARCHITECTURE.md` is a pointer to `docs/architecture.md`.

### Known limitations (1.0.0)

- Remote fleet **bash-tail marker tail** is beta (probe-only); prefer ACP for
  production remote dispatch.
- Live prompt-matrix `claude-code-cli-acp` may fail with upstream `-32603` errors;
  not a release gate.

## [0.4.7] — 2026-05-21

**ACP reliability for remote-API workers: context-mode MCP elicitation no longer
wedges codex-acp; turn-in-flight liveness ends reasoning-pause false-kills; plus
permission hardening and a deflaked watcher test.**

- **context-mode-via-ACP wedge fixed.** A codex-acp worker calling an MCP tool that
  uses elicitation (`request_user_input`) — e.g. context-mode's `ctx_index` — hung
  until the per-tool wall (the elicitation was neither forwarded over ACP nor
  rejected the way `codex exec` does). codex-acp is now launched with
  `-c features.tool_call_mcp_elicitation=true` (injected at the single spawn
  boundary, codex-acp-only, idempotent), routing the elicitation through
  `session/request_permission` where auto-allow answers it — context-mode stays
  available. Validated end-to-end (codex-acp `ctx_index` completes in ~6s, no wedge).
- **Permission handling hardened.** `request_permission` prefers allow_always >
  allow_once, fails closed (only `allow_*` kinds auto-grant; reject-only sets and
  malformed `allow…` kinds cancel cleanly), and returns `DeniedOutcome(cancelled)`
  when auto-allow is off instead of raising `method_not_found` (which hung older
  adapters).
- **Turn-in-flight liveness for remote-API workers.** A per-adapter
  `liveness_profile` (`remote_api` | `local_compute` | `hybrid`): for `remote_api`,
  while an ACP prompt-turn is in flight the local-CPU progress-stall / max-quiet /
  wedge walls are suppressed and a bounded `remote_turn_silence_s` (default 1200s)
  backstop applies — remote-API workers (codex-acp / grok / cursor / claude) sit at
  ~0% local CPU during remote model reasoning and were being false-killed.
  `--max-tool-s` stays absolute; `local_compute` is unchanged. Closes the goal-mode
  reasoning-pause false-kill without reintroducing the long idle hang.
- **Test reliability.** `tests/test-watch-dispatch-tail.sh` is now hermetic — it
  registers fake workers in a per-run `mktemp -d` (via `$GOAL_FLIGHT_PIDFILE_DIR`,
  honored by `scripts/watch-dispatch-tail.sh`; production default unchanged) instead
  of the shared `/tmp/goal-flight-acp-pids.d`, eliminating a ~1-in-3 flake where a
  concurrent `cleanup_ghosts()` reaped case 4's deliberate orphan.

Reviewed: codex + grok (ship; codex P2 — fail-closed `allow_` prefix — folded).

## [0.4.6] — 2026-05-21

**Runner liveness + portability: terminal-state precedence, sleep-resilient timeout
clocks, and a Linux-portable fork monitor — plus hermetic regression coverage.**
Closes the runner-level test-coverage debt acknowledged in the 0.4.5 SDK-migration
review, fixes a terminal-classification edge case found while writing it, makes ACP
liveness budgets immune to laptop sleep, and ports the `/fork` self-monitor to Linux.

### Fixed

- A genuine `end_turn` now beats a SILENCE-class heartbeat terminal (dead-sample
  wedge / `progress_stall` / `max_quiet_s` — all reported as `wedged`, all gated on
  `outstanding_count == 0`) that trips in the brief alive-and-silent tail after a
  turn completes. Previously the heartbeat verdict was checked unconditionally, so
  on an aggressive heartbeat cadence a completed turn could be mislabeled `wedged`.
  `tool_timeout` (a tool left outstanding past `--max-tool-s`) is exempt and still
  wins — `end_turn` does not refute a dangling-tool anomaly. Classification is now a
  pure, unit-tested helper (`decide_terminal_state`), and the success-path status
  record reconciles `killed_by_heartbeat` / `wedged_by_heartbeat` with the final
  state so a tail-race `complete` is never self-contradictory.
- Sleep no longer counts against ACP liveness budgets. Runner idle timeout,
  per-tool `--max-tool-s`, progress-stall, heartbeat wedge, and running-quiet
  hard-wall clocks now use an active monotonic clock that excludes macOS system
  sleep/suspend where the platform exposes it.
- The heartbeat loop now detects large wall-clock gaps that are absent from the
  active clock, writes a `paused ... (system sleep/suspend)` status note, and
  skips all silence-class terminal checks for that thaw tick.
- The `/fork` self-monitor (`scripts/self-fork-detect.sh`) is portable to Linux.
  It read the JSONL growth signal with macOS-only `stat -f`; on Linux `stat -f`
  silently means `--file-system` (wrong numbers), so the monitor never saw the file
  grow. It now validates that the `stat` output is an integer and falls back across
  BSD `stat -f` / GNU `stat -c` / POSIX `wc -c`, exercised by the test.

### Added

- Hermetic fake-agent regression tests for the runner paths that lost deterministic
  coverage in the SDK migration: idle-timeout / `IdleLivenessGate` firing,
  `spawn_and_handshake_with_retry` kill-before-respawn on a handshake wedge,
  `AcpProcessPool` exhaustion + drain, oversized-frame drop-and-continue, the
  goal-mode (`idle-timeout=0`) progress-stall and heartbeat backstops, per-tool
  `tool_timeout` reaping, and the `decide_terminal_state` precedence lattice.
- Fake-agent scenarios: `idle_silent`, `handshake_wedge`, `tool_stuck`.
- Simulated-sleep regression tests cover sleep-excluding budget math and the
  freeze guard's paused-note / skip-then-resume behavior.

## [0.4.5] — 2026-05-20

**ACP SDK migration.** Replaced the bespoke stdio JSON-RPC transport with the
official `agent-client-protocol==0.10.*` Python SDK while keeping goal-flight's
process-group isolation, pidfile ghost cleanup, StartupGate, heartbeat wedge
detector, one-shot mode, and goal mode.

### Added

- SDK wrapper with hand-spawned `start_new_session=True` workers, verified pgid
  kill/reap, guarded over-limit frame dropping, raw stream observer liveness
  counters, and typed permission auto-allow.
- Hermetic fake-ACP tests for vendor-flood wedge behavior, CPU-busy flood
  survival, over-limit drop-and-continue, permission auto-allow, tool tracking,
  and real-time marker cancellation.
- Live smoke script for maintainers:
  `~/.goal-flight/venvs/acp-0.10/bin/python test/smoke_acp_sdk_live.py`.

### Changed

- Runner now drives SDK `initialize -> new_session(cwd, mcp_servers=[]) ->
  prompt` with streamed marker detection before prompt resolution.
- Heartbeat wedge samples now key off `wedge_progress_seen`, while
  `raw_events_seen` remains the idle keepalive counter.
- Oversized ACP frames are drop-and-continue, not terminal kills: the guarded
  reader logs and counts dropped frames, oversized notifications are skipped, and
  oversized responses degrade through the existing idle/timeout failure path.
- `/goal-flight init`, doctor, `requirements.txt`, and `tests/run.sh` know about
  the isolated ACP SDK venv.

### Fixed

Found and fixed via a live mass-spawn stress harness (all four workers validated,
zero orphan leaks):

- **SDK venv re-exec** now execs the *unresolved* venv `python` symlink. Resolving
  it first collapsed the symlink to the bare interpreter outside the venv, so the
  re-exec landed somewhere without `acp` ("SDK missing"); the loop-guard still uses
  the resolved path.
- **Worker kill no longer leaks wrapper-script adapters.** The PID-reuse identity
  guard compared process start-time *and* `comm`; a launcher that `exec`s its real
  binary (`cursor-agent`, `claude-code-cli-acp`) changes `comm` at the same PID, so
  the guard skipped `SIGKILL` and the worker leaked as an orphan (pidfile
  unregistered, invisible to the audit). The guard now compares start-time only.
- **Slow-first-token workers are no longer false-wedged.** The heartbeat wedge
  requires at least one progress event before it can fire, so a worker sitting at
  ~0% CPU waiting on a slow backend for its first token is not killed mid-wait.
- **A no-progress event flood can no longer hang forever.** A progress-silence wall
  (`--progress-stall-s`, default 300s) bounds time-since-last-progress independently
  of raw-event recency and CPU, so a worker emitting only vendor/noise notifications
  with zero real progress is still terminated.
- **`cursor`/`cursor-agent` cap lowered 5 → 3.** Cursor's cloud backend is slow and
  degrades under concurrency; it completes reliably up to ~3 concurrent.

## [0.4.3] — 2026-05-20

**ACP dispatch reliability.** 0.4.2 taught the runner to *observe* worker
liveness and recover a stalled handshake; 0.4.3 closes the field failure modes
its passive heartbeat could not. An orchestrator running 0.4.2 reported `ACP = 0%`
with both adapters hung — a worker's long-running tool call (web search) wedging
the event stream, and mass-spawned Claude-TUI adapters starving each other at
startup. Now the heartbeat *acts* on a confirmed wedge (even when the idle gate
is off), an outstanding tool call gets a grace window plus an absolute wall, an
oversized ACP frame is bounded instead of hung, and fragile-adapter startup is
serialized.

### The problem

- **The 0.4.2 heartbeat observed but never acted.** It wrote progressive
  CPU/event status, but only `session_prompt`'s idle-timeout could actually
  cancel a worker — so `--idle-timeout 0` (a supported goal-mode path) had no
  wedge backstop at all, and a wedge inside a long legitimate-silence window went
  uncaught.
- **A long-running tool call wedged the stream.** A worker that emits a
  `tool_call` (web search, a big test) then goes silent looks identical to a
  wedge under the CPU rule — I/O-wait sits at ≈0% CPU. The CPU grace alone could
  not tell a healthy in-progress tool from a genuinely stuck one.
- **An oversized result frame hung the reader.** An ACP frame larger than
  asyncio's stream limit raised `LimitOverrunError` deep in the read loop;
  pending requests never resolved and the runner hung indefinitely.
- **Mass-spawned Claude-TUI adapters starved at startup.** Four simultaneous
  `claude-code-cli-acp` dispatches each blew the adapter's hardcoded 120s
  per-turn timeout on an otherwise trivial turn (3/4 failed); the same four with
  serialized startups ran 4/4. The contention is the TUI's *startup*
  (hooks/LSP/keychain/auto-memory/MCP), not steady-state.

### Added

- **Heartbeat-driven wedge detector that acts (`goalflight_acp_run.py` +
  `goalflight_liveness.heartbeat_wedge_decision`).** The concurrent heartbeat
  now kills and finalizes a worker on a *confirmed* wedge, independent of the
  idle-timeout — so `--idle-timeout 0` is still protected. A dead sample requires
  ALL of: PID alive, pgroup-CPU ≤ epsilon, event count unchanged since the last
  beat, and zero outstanding tool calls; `--wedge-samples` consecutive dead
  samples (default 4; env `GOALFLIGHT_WEDGE_SAMPLES`) are required before the
  kill, so a single transient `ps` failure or a momentary lull cannot
  false-positive. Terminal state `wedged`.
- **Tool-call grace + an absolute per-tool wall (`ToolActivity`).** The runner
  tracks outstanding ACP tool calls. While a tool is in flight the dead-sample
  wedge rule is suppressed — a silent web search is NOT a wedge (the field case).
  But an individual tool outstanding past `--max-tool-s` (default 1800s; env
  `GOALFLIGHT_MAX_TOOL_S`) is killed *regardless of CPU* — the wall is ABSOLUTE,
  so a tool that is CPU-busy or whose CPU is unsamplable still trips it. Terminal
  state `tool_timeout`. A separate `--max-quiet-s` (default 3600s; env
  `GOALFLIGHT_MAX_QUIET_S`) bounds total event-silence for a CPU-busy quiet
  worker → `wedged`.
- **Oversized-frame guard (`acp_client.py`).** The read loop catches
  `LimitOverrunError` on an oversized newline frame, drops that frame, increments
  the dropped-frame counters, logs it, and continues. Oversized notifications are
  skipped; if an oversized response is dropped, the pending request reaches the
  existing idle/timeout failure path. No new run emits terminal state
  `result_too_large`.
- **StartupGate (`scripts/goalflight_startup_gate.py`, new).** An async context
  manager that serializes the spawn→handshake window of fragile adapters via a
  per-agent `flock` (`/tmp/goal-flight-startup-locks/<agent>.lock`). It is
  *handshake-gated, not a hardcoded stagger* — the lock is held only across
  spawn + handshake, so the next worker starts the instant the previous one is
  ready, on any machine (no interval baselined to one laptop's speed). Default
  serializes the Claude TUI adapter only (override via env
  `GOALFLIGHT_SERIALIZE_STARTUP`); fail-open after `max_wait` (600s) so a stuck
  holder cannot deadlock the fleet. Concurrent *turns* stay parallel; only
  startup is throttled.
- **New typed terminal states wired through capacity.** `wedged` and
  `tool_timeout` join `TERMINAL_LEASE_STATES`, so a leased slot is freed and
  pruned on its terminal-at the same as `complete`/`failed`. The legacy
  `result_too_large` state is retained only for pruning old 0.4.3 lease records.
  The per-agent caps are now backed by stress-test evidence plus StartupGate:
  codex-acp / grok = 10 (verified 49/49 + 13/13
  true-simultaneous, zero wedges), claude / claude-code-cli-acp = 5 (startup
  serialized), cursor = 5.
- **Tests.** `test/test_acp_failure_modes.py`: case_n (a live tool survives a
  silent gap — the field-case grace guard), case_o (a silent tool past the wall
  → `tool_timeout`), case_p (oversized frame → drop-and-continue counted; an
  oversized response reaches the idle/timeout failure path), case_q (a CPU-*busy*
  tool past `--max-tool-s` still hits
  `tool_timeout` with `elapsed < 2.0` — the discriminator vs the old CPU-gated
  wall). `test/test_goalflight_liveness.py`: the heartbeat dead-sample decision
  table. `test/test_startup_gate.py` (new): serialization, no-op, fail-open,
  exception-release, env-override. `test/test_wedge_detector.py` (new): the
  corpus-verified tool-grace rule across codex/grok/claude event shapes.
  `test/test_goalflight_procedural.py`: terminal-prune coverage for the new
  states.

### Notes

The wedge detector and the idle-timeout are deliberately separate: the
idle-timeout bounds the gap between events (and rides the CPU grace), while the
heartbeat wedge detector is the absolute backstop that fires even when the idle
gate is disabled. The root causes — the intermittent codex-acp handshake stall
and the Claude-TUI startup contention — live in those adapters; goal-flight's job
is to detect, bound, and recover, which it now does for the handshake (0.4.2) and
for the wedge / stuck-tool / oversized-frame / startup-storm failures (0.4.3).
The broader typed timeout-state taxonomy and the detached supervisor remain
deferred to a later phase.

## [0.4.2] — 2026-05-20

**ACP dispatch liveness & reliability.** A coherent pass at the failure mode
behind the codex-acp "wedge" reports and the idle-timeout retry storm: the
runner now *observes* worker liveness (process-group CPU + a progressive
heartbeat status file) instead of trusting event/tail silence, fails fast on a
stalled handshake and retries it once, and never false-positive-cancels a
healthy-but-quiet worker. Lands Phase 1 of the converged liveness design.

### The problem

- **A stalled handshake hung the runner forever.** `initialize()` /
  `session_new()` blocked on an unbounded `await fut` when a worker spawned but
  the handshake stalled — the codex-acp wedge: adapter idle at 0% CPU, empty
  acp-run.log, no status JSON. The stall is *intermittent* — the same handshake
  answers in isolation — so it is not a client bug to patch but a condition to
  detect and recover from. Because the handshake precedes `session_prompt`, the
  execution idle-timeout never applied; the runner hung until something external
  killed it. **0.4.1 made this strictly worse** — raising the goal-mode
  execution idle-timeout to 36000s meant a wedged goal-mode handshake could hang
  ~10h before any bound fired.
- **Event-silence was the only liveness signal.** A healthy worker grinding a
  long test/compile emits no ACP events for minutes; the idle-timeout killed it
  → the retry storm. Status JSON was written final-only, so a watcher couldn't
  see progress.

### Added

- **CPU-aware liveness (`scripts/goalflight_liveness.py`, new).** Process-group
  CPU is the false-positive killer: a silent worker with CPU > epsilon is
  `running_quiet` (left alone); a silent worker with CPU ≈ 0 is `wedged`
  (cancelled fast). `classify_liveness()` maps (pid-alive, pgroup-CPU,
  seconds-since-event) → `running` / `running_quiet` / `wedged` / `worker_dead`.
  CPU is summed across the process GROUP — the codex-acp `node` wrapper can idle
  at 0% while the child binary grinds.
- **Progressive heartbeat status (`scripts/goalflight_acp_run.py`).** Status
  JSON now advances `starting → handshaking → running`, and a concurrent task
  samples pgroup-CPU every `--heartbeat-interval` seconds (default 15s; env
  `GOALFLIGHT_HEARTBEAT_INTERVAL`), recording `worker_pid`, `pgid`,
  `worker_alive`, `pgroup_cpu_pct`, `events_seen`, `last_event_at`,
  `heartbeat_at`. Heartbeats are **files, never task-notifications** — the
  orchestrator is woken only on an actionable transition, never per beat (a
  per-beat wake would re-process its whole cached session — ruinous).
- **CPU liveness wired into the runner's own idle path.** `session_prompt()`
  (`scripts/acp_client.py`) gained a generic `on_idle` hook: on idle expiry it
  asks "keep waiting?" before cancelling. The runner supplies a pgroup-CPU
  probe, so a healthy-but-quiet ACP worker is `running_quiet`, not
  `agent_timeout (idle)`. The CPU policy lives in the runner, not the vendored
  client (the hook stays generic). Re-sampling rides out a transient `ps`
  failure instead of reading it as 0-CPU.
- **Handshake retry-once.** On a stalled handshake the runner kills + respawns
  the worker and retries the handshake once before falling back (the stall is
  intermittent, so one respawn usually clears it). The wedged worker is always
  reaped first — never retry while an identity-matched PID is still alive.
- **CPU-aware watchers.** `scripts/goalflight_watch.py` and
  `scripts/watch-dispatch-tail.sh` add `running_quiet` (PID alive + pgroup-CPU >
  epsilon ⇒ keep watching, no idle-timeout exit), with a consecutive-sample
  confirm so a transient `ps` failure can't false-positive a wedge. The bash
  watcher stays bash-3.2 portable.
- **60s handshake timeout** on `initialize()` / `session_new()` via an optional
  `timeout` on `_send_request`. A healthy adapter answers in well under a
  second; 60s tolerates a slow cold-start while catching the stall two orders of
  magnitude faster than the execution idle-timeout. On timeout it raises a clean
  `AcpError` the runner converts to `state=failed` — so the orchestrator observes
  the failure (and now retries once) instead of hanging.
- Tests: `test/test_goalflight_liveness.py` (classify boundaries incl.
  None+idle, the CPU-sample grace, the parser, live `running_quiet`);
  `test/test_acp_failure_modes.py` case_g (handshake-timeout), case_h (on_idle
  keeps a busy worker alive — the P1 regression guard), case_i (on_idle False
  still cancels), case_j (handshake retry kills + respawns); plus
  `tests/test-watch-dispatch-tail.sh` running_quiet.

### Notes

The handshake timeout is deliberately separate from the execution idle-timeout:
handshake = short (catch the stall), execution = long (tolerate legitimate
goal-mode silence). This is Phase 1 of the liveness design; the typed
timeout-state taxonomy, semantic dispatch `--kind`, and the detached supervisor
are deferred to later phases. The root cause inside codex-acp (an intermittent
adapter handshake stall) is worth a separate upstream look; goal-flight's job is
to detect and recover, which it now does.

## [0.4.1] — 2026-05-20

Patch: goal-mode ACP dispatches no longer die at a 5-minute idle ceiling.

### Fixed

- **`scripts/goalflight_acp_run.py` idle-timeout was 300s (5min) for all
  dispatches** — fine for one-shot, fatal for goal-mode-over-ACP. A
  goal-mode worker churning through a long test/compile can emit zero
  agent events for tens of minutes; the 5-minute ceiling would kill a
  healthy multi-hour run mid-loop. (Idle-timeout is the gap between
  events, not total runtime — it resets on every event — but long silent
  stretches in goal-mode are legitimate.)

### Added

- **`--mode {one-shot,goal}` flag** on `goalflight_acp_run.py`. Derives
  the idle-timeout default: `one-shot`=300s (tight; a short dispatch
  silent that long is wedged), `goal`=36000s (10h; a safe wedge-detector
  ceiling — 10h of *total* silence means genuinely stuck). Explicit
  `--idle-timeout <secs>` still overrides; `--idle-timeout 0` disables the
  idle gate entirely (rely on PID liveness + the worker's terminal
  marker).
- Lease-TTL derivation is now mode-aware so a no-timeout (`--idle-timeout 0`)
  goal run holds a 40h lease instead of collapsing to the 1h floor and
  freeing its capacity slot mid-run.
- `protocols/dispatch-routing.md` documents the `--mode` flag in the ACP
  dispatch recipe with the idle-vs-total-runtime distinction.

Note: the codex `/goal` bash-tail path (per `templates/codex-goal-prompt.md.tpl`)
was already safe — it uses manual tail monitoring with no fixed timeout.
This fix is specifically for goal-mode dispatched over ACP, a supported
path per the dispatch-routing composition table.

## [0.4.0] — 2026-05-19

Dispatch-routing rewrite + adaptive rate-pressure walkback + worker
currency probes. Substantial shift in how goal-flight thinks about
worker routing and the orchestrator's own rate-limit budget.

Note: the original 0.4.0 plan was a permission-gate. The 0.4.0-prep
refactor (commit `d372f47`, included here) cleaned up enough of the
substrate that the permission-gate is now smaller scope; this release
ships the routing/walkback/currency layer it sits on top of. The
permission-gate becomes a 0.5.0 candidate.

### Added — dispatch routing + legacy/

- **Two-axis dispatch routing taxonomy** in `protocols/dispatch-routing.md`.
  Iteration pattern (one-shot vs goal-mode) × comms shape
  (controller-direct / acp / bash-tail). Composition rules table
  documents `goal-mode + bash-tail` as **codex-`/goal`-only** — codex
  self-terminates with a "Final response" block giving the watcher a
  turn-boundary signal; grok / claude headless lack the equivalent.
- **`protocols/legacy/`** subdirectory — cold-storage recipes for
  bash-tail and `tail -f` paths that pre-date ACP. Loaded only when
  the primary ACP path is unavailable. Includes accurate CLI
  invocations (codex stdin redirect, grok `--permission-mode
  acceptEdits`, claude subshell pattern with no `--cwd` flag),
  watcher exit-code table, bypass-flag safety story.
- **`/goal-flight update`** — single command refreshes goal-flight
  itself (git pull on the source repo, with dirty-tree refusal +
  post-pull test gate) AND worker CLIs (each runs its own self-update).
- **Per-task routing table** in SKILL.md with explicit defaults +
  fallbacks per task category. Worker-bias note: prefer non-Claude
  CLI workers for code-writing dispatches when the orchestrator is a
  Claude session (Claude Agent subagents share the orchestrator's
  rate-limit budget; codex / grok / cursor do not).

### Added — rate-pressure walkback

- **`scripts/goalflight_rate_pressure.py`** (~225 LoC + 23 test
  assertions) — read-only probe that scans the dispatch ledger,
  classifies failures by **provider** (anthropic-session,
  anthropic-api, anthropic-cli-acp, openai, xai, cursor), and emits
  a JSON recommendation when 3+ rate-limit signatures hit the same
  provider in 10 minutes. Resolves the cursor/codex-acp aliasing wart
  at the provider level (per-label caps stay as process-count caps;
  rate-limit accounting collapses to one entry per vendor budget).
- **Walkback wired into pre-flight** — `commands/execute.md` step 1
  consults the probe before every dispatch (silent on clean, single
  STATUS line + fallback-provider hint on pressure).
  `commands/decompose-plan.md` step 0.4 consults anticipatorily
  before generating a multi-chunk plan.
- **Detection signatures**: case-insensitive substring match on
  "rate_limit", "429", "you've hit your limit", "usage limit",
  `anthropic.RateLimitError`, `openai.RateLimitError`, goal-flight's
  own `blocked_session_limit` state. `blocked_auth` explicitly
  carved out (auth needs credential repair, not cap-halving).

### Added — model + CLI currency

- **Cursor model discovery** — `cursor_models_probe()` in
  `goalflight_doctor.py` runs `cursor-agent --list-models`, picks
  highest-versioned `composer-X.Y` (non-`-fast`) as the leading
  internal model, reads `~/.cursor/cli-config.json` for the user's
  current model, flags `user_behind` when on an older internal or a
  paid-passthrough model. Avoids hardcoding model names that age.
- **Worker CLI currency probe** — `worker_currency_probe()` in
  `goalflight_doctor.py`. Grok via native `grok update --check
  --json`; codex / claude / claude-code-cli-acp via
  `npm view <pkg> version` registry compare against local
  `<cli> --version`. CLI-version-currency is the closest universal
  proxy for "model is current" since new models ship with new CLI
  releases.
- **Doctor integration** — payload now includes `rate_pressure` and
  `worker_currency`; human-readable output shows currency + pressure
  prominently when actionable, silent on clean.

### Changed

- **Generous static caps** in `goalflight_capacity.DEFAULT_AGENT_CAPS`:
  claude / claude-code-cli-acp / cursor / cursor-agent = 5; codex /
  codex-acp / grok = 10. Operating-cap tier 8 (>64GB RAM) bumped
  8 → 16 to give multi-session parallel work headroom.
- **Caps are placeholders, not laws.** Static numbers are best-guesses
  calibrated against the maintainer's vendor plans + 2026-05-19
  service health. Learned per-provider thresholds are future work.
- **Orchestrator's own provider is asymmetric.** When goal-flight is
  hosted by a Claude Code session, `anthropic-session` is the
  orchestrator's life-support. Bias conservative; don't probe upward
  on the orchestrator's provider. The cost asymmetry (workday-ending
  vs re-routable) justifies the caution asymmetry.
- **--parallel monitoring threshold** is provider-specific, not flat
  N. Only re-probe between dispatches when 3+ workers map to the
  same anthropic-* provider. Empirical observation: codex / grok /
  cursor scale cleanly through N=10.
- **Queue-tag validation** in `commands/validate-queue.md` —
  `[goal-mode] + [bash-tail]` co-occurrence with non-codex worker
  promoted to P0 conflict (was previously undetected).
- **Cursor co-default for code-writing** alongside codex (cursor's
  2026-05-19 model update brought coding benchmarks on par with
  Opus). Prefer cursor's leading internal model (`composer-2.5` as
  of release) over its paid-passthrough variants which burn the
  Cursor subscription's paid budget.
- **gstack `/review`** named as the primary reviewer in
  `protocols/milestone-review.md`, with grok / cursor as
  concern-diverse sweep partners. Claude Agent reviewer is the third
  option, used only when codex AND the sweep tool are unreachable.

### Folded from `d372f47` (0.4.0-prep refactor; was already on main)

- **SKILL.md decomposition** — large prose split into
  `protocols/*.md` files (load-on-demand). Skill body shrunk from
  430+ lines to ~200 with the routing table.
- **Procedural runtime helpers** — 7 new `scripts/goalflight_*.py`
  emit compact JSON for the orchestrator to read summaries
  (doctor / capacity / ledger / status / watcher / acp-runner /
  review-job).
- **ARCHITECTURE.md** — top-level orientation document.

### Deferred (separate future commits)

- Permission gate (originally scoped for 0.4.0; restructured around
  the refactor + routing work landing first — see
  `docs-private/plans/0.4.0-permission-gate-2026-05-18.md`).
- Learned per-provider rate-pressure thresholds with asymmetric
  controller-provider treatment (see `docs-private/BACKLOG.md`).
- Per-worker model-level currency for codex / grok / claude (CLI
  currency is the current proxy).
- Timezone-aware ledger windowing.
- `runs.d/` retention policy.
- Doctor exit-code escalation on severe rate-pressure.

### Tests

- 9 test suites pass (8 pre-existing + new
  `test_goalflight_rate_pressure.py` with 23 assertions).
- 4 adversarial review rounds (codex-acp + grok in parallel) folded
  before tagging — all blocking + recommended findings addressed;
  forward-looking items captured.

## [0.3.4] — 2026-05-18

Combined patch — folds two parallel-session work streams:

### Added — plugin manifest + `doctor` sub-command (commit 850b907 from sibling session)

- **`.claude-plugin/plugin.json`** — declarative plugin manifest making the
  skill discoverable through Claude Code's plugin form (alongside the
  existing clone-form install at `~/.claude/skills/goal-flight/`).
- **`commands/doctor.md`** — new read-only health-check sub-command
  (`/goal-flight doctor`): validates plugin package, companion tools, codex
  trust, context-mode, gstack, ACP availability. First-time-user diagnostic
  + ongoing skill-update sanity check. Surfaced in `README.md` Quickstart
  and the sub-commands table.
- **`tests/test-plugin-manifest.sh`** — validates the plugin manifest's
  schema + structural invariants. Hooked into `tests/run.sh`.
- **`scripts/acp_client.py` ACP dispatch hardening**:
  - `_discard_pending(req_id)` helper centralizes future-cancellation;
    used by both successful resolve and exception paths so pending
    request futures never leak.
  - `session_prompt` idle-timeout handling: emits `session/cancel` before
    yielding the timeout error so codex-acp / cursor-agent doesn't continue
    a dispatch the orchestrator has abandoned. `idle_timeout=None` or `<=0`
    disables the gate (for long-running goal-mode loops where multi-minute
    gaps between agent_message_chunks are normal).
  - `CancelledError` propagation cleaned up — caller-cancelled requests
    discard the pending future and re-raise (no leak).
- **`scripts/acp_runner.py`**: minor doc / signature touches consistent
  with the dispatch hardening.
- **`test/test_acp_failure_modes.py`**: expanded with cancel-during-prompt
  scenarios that exercise the new `_discard_pending` + `session_cancel`
  paths.

### Fixed — `_save_pids` dedupe (this commit)

Per the latent issue flagged in the 0.3.3 CHANGELOG: `AcpProcessPool._save_pids()`
and Design 2's `_write_through_pidfile_locked()` previously both wrote to
`<controller-pid>.jsonl`. In a mixed-mode scenario (bare `AcpConnection` +
pool-managed connections in the same process), the pool's narrower view
would clobber the registry's superset — bare-conn orphan-defense entries
would silently disappear from the pidfile.

The dedupe:
- **Removed**: `AcpProcessPool._pidfile_dir` class attribute,
  `_own_pidfile()` method, `_save_pids()` method, and the two
  `self._save_pids()` call sites in `get_or_create()` + `close()`.
- **Single writer**: Design 2's module-level `_write_through_pidfile_locked()`
  is now the sole writer to the per-controller pidfile.
  `AcpConnection.__post_init__` calls `_register_connection` (on spawn)
  and `AcpConnection.kill()` calls `_unregister_connection` (on teardown)
  — automatic for both bare and pool-managed connections.
- **`cleanup_ghosts()` redirect**: reads from the module-level `_PIDFILE_DIR`
  instead of `self._pidfile_dir`. All the 0.3.2 hardening (bashtail-stem
  recognition, killpg safety, identity-verified TOCTOU defense) preserved.
- **Test override**: `pool._pidfile_dir = ...` → `acp_client._PIDFILE_DIR = ...`
  (module-level monkey-patch with restore in finally).

Documented as local change #13 in the vendored-credit header.

### Tests

- 7 passed / 0 failed (4 bash legacy + 1 plugin-manifest + 1 watcher + 2 Python).
- Test suite count expanded from 6 → 7 with the new plugin-manifest test.

## [0.3.3] — 2026-05-18

Folds two in-flight designs from the parallel ACP session into the hardening
surface so they're tested as part of the same release rather than landing as
a follow-up with unverified behavior:

### Added — Design 1: scope-leak audit (`scripts/acp_runner.py`)

- **`PromptResult.out_of_scope_writes: list[str]`** — new field on the result
  dataclass returned by `run_prompt()`. Populated post-hoc by scanning the
  ACP `tool_call` / `tool_call_update` events' `locations: [{path, line?}]`
  arrays against the connection's recorded `cwd`. Paths that resolve outside
  cwd land here as an audit signal for the orchestrator's per-chunk diff-verify.
- **`_scan_out_of_scope_paths(tool_calls, cwd)`** — helper that does the
  resolution + classification. Key correctness properties: relative paths
  resolve against the CONNECTION's cwd (set by `session_new()`), NOT the
  caller process's cwd — avoids false positives when the orchestrator runs
  from a different directory than the worker; dedupes; preserves source order;
  handles malformed locations (None / empty / missing path) defensively;
  empty/None cwd disables the check entirely (Path("").resolve() would
  spuriously match cwd).
- **`AcpConnection.cwd: str | None`** field added — set by `session_new(cwd)`
  so `run_prompt` can access it for the scope check.
- Also: **`extract_markers()` skips empty captures** (a bare `**STATUS:**` line
  with no content no longer creates a spurious empty-string entry).

### Added — Design 2: module-level connection registry (`scripts/acp_client.py`)

- **`_live_connections: dict[int, AcpConnection]`** + `threading.Lock` —
  registry that both bare `AcpConnection` and pool-managed connections enter
  via `AcpConnection.__post_init__` on construction. Removed via
  `AcpConnection.kill()` (also called by `close_gracefully()` and the async
  context manager exit).
- **`_write_through_pidfile_locked()`** — persists the live-connection snapshot
  to `/tmp/goal-flight-acp-pids.d/<controller-pid>.jsonl` on every register
  and unregister. Even a SIGKILL of the orchestrator leaves the latest snapshot
  on disk for `cleanup_ghosts()` on the next orchestrator startup to reap.
- **Closes the bare-`AcpConnection` orphan-defense gap** the prior code had:
  `AcpProcessPool._save_pids()` only registered pool-managed connections;
  scripts that used `AcpConnection` directly (small test fixtures, simple
  helpers) left no orphan record at all.

### Tests

- **`smoke_scope_leak_audit`** in `test/test_acp_pipe.py` — 5 sub-cases:
  in-scope-only returns empty; out-of-scope paths flagged + deduped +
  source-order; relative paths resolved against connection cwd; empty/None
  cwd disables checking; malformed locations don't crash.
- **`smoke_bare_connection_registry`** in `test/test_acp_pipe.py` — bare
  `AcpConnection` registers on spawn (verifies `_live_connections` entry
  + pidfile written with correct identity); kill removes from registry +
  pidfile entry gone after async-with exit. Also verifies
  `out_of_scope_writes` is empty when echo agent emits no tool_calls
  (sanity check on the Design 1 wiring through `run_prompt`).
- 6 passed / 0 failed across both suites.

### Known latent (not blocking — flagged for 0.3.4)

- `AcpProcessPool._save_pids()` and Design 2's `_write_through_pidfile_locked()`
  both write to `<controller-pid>.jsonl`. In a single-controller mixed-mode
  scenario (some bare `AcpConnection` + some pool-managed simultaneously),
  `_save_pids()`'s narrower view overwrites the registry's superset, dropping
  bare-conn entries from the pidfile. In practice goal-flight code uses
  either the pool OR bare connections, not both — so the race is theoretical.
  Slated for 0.3.4: deprecate `_save_pids()` in favor of the registry's
  `_write_through` as the single writer.

## [0.3.2] — 2026-05-18

Hardening release — pre-push audit of the 0.3.0 + 0.3.1 stack. Folds three
P0s and several P1s surfaced by a third reviewer pass (Claude + codex
hardening reviewers) before pushing to a public repo. The `review-before-commit`
rule extended to `review-before-push` because both 0.3.0 and 0.3.1 had
remaining defects that prior passes missed.

### Fixed (P0)

- **`scripts/watch-dispatch-tail.sh:79` bash 4+ `${var,,}` defect**:
  macOS default bash is 3.2 (Apple stopped updating because GPLv3). The
  watcher's missing-required-arg error path used `${required,,}` (lowercase
  substitution, bash 4+) which produced a "bad substitution" runtime error
  on bash 3.2 and fell through to exit 1 instead of EX_USAGE (64). Replaced
  with an explicit per-var `case` mapping (the var→flag table is small
  enough that this is cleaner than calling out to `tr`). Also added
  integer-validation for `--pid` and `--controller-pid` (non-integer values
  previously produced invalid JSON in the pidfile body) and an explicit
  `command -v python3` preflight (silent missing-python3 previously
  produced empty JSON-escape output and a malformed pidfile body).
- **Watcher EXIT trap unconditionally removed pidfile, orphaning live
  workers**. When the watcher exited on **idle-timeout** (code 2) or
  **controller-dead** (code 3), the worker was still alive but the EXIT
  trap removed the pidfile — leaving no record for `cleanup_ghosts()` to
  reap on the next orchestrator startup. Refactored to
  `cleanup_pidfile_on_exit()` which preserves the pidfile when the worker
  PID is still alive at exit (any of: marker-then-wind-down, idle-wedge,
  controller-died-worker-survived, SIGTERM-of-watcher-while-worker-runs).
  cleanup_ghosts then reaps the orphan correctly on next orchestrator start.
  Surfaced by codex hardening reviewer; missed by both prior reviewer
  passes and by my own test coverage.
- **`cleanup_ghosts()` `killpg` hazard for bash-tail entries**. Bash-tail
  workers spawned via `cmd &` in non-interactive bash INHERIT the parent
  shell's pgroup (the orchestrator's). The prior `cleanup_ghosts()` called
  `os.killpg(pgid, SIGKILL)` unconditionally — which on a shared-pgroup
  bash-tail entry would kill the orchestrator and every sibling worker.
  Defense added: for `agent.endswith("-bash-tail")` entries, only `killpg`
  when `pgid == pid` (worker IS its own session leader); otherwise fall
  back to single-pid kill. macOS lacks `/usr/bin/setsid` so the bash-tail
  recipe in commands/execute.md doesn't enforce isolation by default; the
  `cleanup_ghosts` defense is the safety net. Surfaced by codex hardening
  reviewer.

### Fixed (P1)

- **`SKILL.md` documentation drift**: three sites (lines 143, 348, 371-380)
  still described the old inline `while kill -0 $PID` polling pattern that
  0.3.1's `scripts/watch-dispatch-tail.sh` replaced. Refreshed to point at
  the canonical watcher recipe with all four exit-code semantics.
- **`commands/execute.md:27` `[goal-mode]` codex shape missing
  `--dangerously-bypass-approvals-and-sandbox` flag**: contradicted the
  template at `templates/codex-goal-prompt.md.tpl:6-8` (which has the flag
  and is empirically documented as required). A reader following the inline
  shape literally would dispatch without the flag and see codex emit
  `BLOCKED:` on first edit. Fixed the inline shape to mirror the template.

### Tests

- **`tests/test-watch-dispatch-tail.sh`** expanded from 10 to 19 assertions.
  New coverage:
  - Case 1b: marker received + worker also dead → pidfile REMOVED
    (verifies the trap correctly removes when worker is gone, not just
    preserves when alive).
  - Case 3 pidfile assertion: idle-timeout exit → pidfile PRESERVED
    (worker still alive, wedged; cleanup_ghosts must be able to reap it).
  - Case 4 pidfile assertion: controller-dead exit → pidfile PRESERVED
    (load-bearing path codex hardening reviewer specifically called out).
  - Case 5a/5b/5c: argument validation under explicit `/bin/bash` (macOS
    bash 3.2). Verifies exit 64 on missing args, exit 64 on non-integer
    `--pid` / `--controller-pid`, and confirms no "bad substitution"
    leak from bash-4-only parameter expansion patterns.

### Tests run

- 6 passed / 0 failed (3 bash legacy + 1 bash hardening + 2 Python).
- Watcher suite now 19 assertions, up from 10.

## [0.3.1] — 2026-05-18

Patch release adding **content-aware completion watcher** for the `[bash-tail]`
dispatch path, with unified orphan-defense across both ACP and Bash-tail
paths. Folds four coordination asks from the parallel ACP session.

### Added

- **`scripts/watch-dispatch-tail.sh`** — parameterized watcher backgrounded
  alongside each `[bash-tail]` dispatch. Replaces the inline `while kill -0
  $PID; do sleep 15; done` pattern that `commands/execute.md` step 2.b used
  to recommend. Key wins:
  - **Content-aware completion**: greps the worker's tail for any terminal
    marker (`^\**(COMPLETE|BLOCKED|USER-NEED|USER-CONFIRM):\**` — emphasis-tolerant
    for grok's `**MARKER:**` form). Exits when the marker appears, BEFORE
    the worker process exits. Codex `/goal` runs can sit alive for minutes
    after meaningful work lands while wind-down completes; the PID-only
    watcher delayed the orchestrator by that window. Content-aware exit
    surfaces completion to the orchestrator as soon as the worker emits the
    terminal line.
  - **Idle-timeout wedge detection**: exits 2 if the tail file size doesn't
    change for `--max-idle-secs` (default 180s, matching `SKILL.md`
    §Codex reliability no-progress threshold). Used to require a manual
    SIGTERM on the watcher when codex hung; now self-terminates.
  - **Controller-PID self-monitoring**: exits 3 if the orchestrator PID dies
    (orphan watcher self-detection). No more zombie watchers polling tail
    files no one cares about after an orchestrator crash.
  - **Pidfile registration in the shared ACP dir**: writes a per-watcher entry
    at `/tmp/goal-flight-acp-pids.d/<controller-pid>.bashtail.<worker-pid>.jsonl`
    on startup, removes via EXIT trap. Schema matches what `scripts/acp_client.py`
    `_save_pids()` writes (pid / pgid / started_at / cmd / agent / session_id) so
    `cleanup_ghosts()` reaps orphaned bash-tail workers using the same
    identity-verified PID-reuse-safe path the ACP workers use. Closes the
    pre-0.3.1 gap where `[bash-tail]` workers had no orphan-defense
    registration at all.
  - **Exit-code semantics surfaced via WATCHER-EXIT summary line**: every
    exit path prints `WATCHER-EXIT: <kind> exit_code=<N>` plus the last 30
    tail lines, so the orchestrator's task-notification handler can branch
    on `marker` / `pid-dead` / `idle-timeout` / `controller-dead` without
    re-reading the full tail.
- **`tests/test-watch-dispatch-tail.sh`** — 10 assertions covering all four
  exit conditions plus pidfile lifecycle (created on startup, removed on
  every clean exit path).

### Changed

- **`scripts/acp_client.py` `cleanup_ghosts()`**: extracts controller-pid
  from the LEADING int prefix of the pidfile stem (`int(pf.stem.split(".", 1)[0])`)
  rather than requiring the full stem to parse as int. Supports the new
  `<controller-pid>.bashtail.<worker-pid>.jsonl` naming pattern alongside
  the existing `<controller-pid>.jsonl` ACP pattern. One ACP-side
  `cleanup_ghosts()` call now reaps orphans across both dispatch paths.
  Documented as local change #12 in the vendored-credit header.
- **`commands/execute.md` step 2.b `[bash-tail]` branch**: replaces the
  inline `while kill -0` watcher recipe with the parameterized
  `scripts/watch-dispatch-tail.sh` invocation. Documents WATCHER-EXIT
  semantics so the orchestrator can branch on graceful-complete vs
  worker-crashed vs wedge-detected.

### Tests

- **4 bash suites** (`tests/run.sh`): unchanged 3 + `test-watch-dispatch-tail.sh`
  with 10 assertions across the 4 exit conditions + pidfile lifecycle.
  All green.
- **2 Python suites** (`test/test_acp_pipe.py` + `test/test_acp_failure_modes.py`):
  unchanged from 0.3.0. All green.

## [0.3.0] — 2026-05-18

Minor-bump release; folds two parallel adversarial reviews (Claude challenger
via Agent + codex challenger via `codex exec --dangerously-bypass-approvals-and-sandbox`;
both verdicts `block` pre-fold) PLUS the ACP transport implementation from a
sibling worktree (`scripts/acp_client.py` vendored from
aws-samples/sample-acp-bridge with goal-flight-specific corrections; pool +
runner + tests). Findings folded inline before commit, per the
review-before-commit workflow rule (we do convergence reviews on staged
changes BEFORE the public-repo commit, so history doesn't read as "ship X,
oops, X+1").

### Added — ACP transport (Agent Client Protocol)

- **`scripts/acp_client.py`** — vendored from
  [aws-samples/sample-acp-bridge](https://github.com/aws-samples/sample-acp-bridge)
  @ `2cd3c86`, MIT-0, with corrections needed for goal-flight's orchestrator
  use-case: (1) `auto_allow_tools: bool = False` default — upstream
  auto-allowed every tool call unconditionally (fine for chat-bridge, bad for
  an orchestrator that wants user-confirmation surface); (2) **Permission
  response schema corrected** to the ACP spec — upstream sent
  `{"optionId": "allow_always"}` which codex-acp rejects with -32700
  `missing field 'outcome'`; correct shape is
  `{"outcome": {"outcome": "selected", "optionId": "<id-from-request.options>"}}`
  with options introspection (prefer `kind="allow_always"`, fall back to
  `allow_once`, then to `options[0]`); (3) **asyncio reader limit bumped to
  8 MB** — default 65 KB chokes on goal-mode workers that stream long
  reasoning traces as single lines; (4) **`close_gracefully()`** — capability-gated
  `session/close`, then stdin close, soft-timeout wait, kill escalation;
  AcpConnection is async context manager; (5) **Ghost-cleanup pidfile
  upgraded to JSON-Lines with identity disambiguation** — upstream killed by
  PID alone, which on Mac (fast PID reuse) would SIGKILL unrelated processes
  after an orchestrator restart; new cleanup verifies live `ps lstart+comm` against
  recorded values before killing.
- **`scripts/acp_pool.py`** — production-shaped wrapper around `AcpProcessPool`:
  `managed_pool()` async context manager wires SIGINT/SIGTERM/atexit handlers
  so orchestrator crashes drain the pool. `compute_pool_ceiling()` reads
  `docs-private/env-caveats.md` for box RAM and computes `max_processes`
  using `(RAM_MB - 2048) // 1200` (worst-case worker RSS = cursor-agent peak,
  orchestrator reserve 2 GB), capped at the AcpProcessPool default 20.
- **`scripts/acp_runner.py`** — ergonomic wrapper: `PromptResult` dataclass
  accumulating `agent_message_chunk` text / thoughts / tool_calls / plan /
  stop_reason / error from `session_prompt` notifications. `run_prompt()`
  with `idle_timeout` (default 300 s; raise for goal-mode dispatches that
  run multi-minute between events). `extract_markers()` pulls
  `STATUS:` / `RESULT:` / `USER-NEED:` / `USER-CONFIRM:` / `BLOCKED:` /
  `COMPLETE:` lines from accumulated text, tolerating optional markdown
  emphasis around marker tags (`**STATUS:** ...` style as emitted by grok;
  unwrapped `STATUS: ...` as emitted by codex) — matches the
  `^\**(MARKER):\**` regex from SKILL.md §Worker message passing.
- **`scripts/probe-box-capacity.sh`** — captures Mac/Linux box RAM + CPU +
  presence of `codex-acp`, `grok agent stdio`, `cursor-agent`,
  `claude-code-cli-acp`. Writes `docs-private/env-caveats.md` for the
  dispatch wrapper's Layer 4 to reference. Idempotent.
- **`test/test_acp_pipe.py`** — smoke test: vendored ACP client + ergonomic
  runner against an in-process `test/fixtures/acp_echo_agent.py`. Proves
  end-to-end JSON-RPC over stdio works without external worker CLIs / auth /
  network. Covers: ACP pipe roundtrip, runner accumulator, marker extractor
  (both codex-style unwrapped `STATUS:` and grok-style `**STATUS:**` markdown
  emphasis), pidfile identity safety against PID reuse, `compute_pool_ceiling`
  formula + fallback cases, `managed_pool()` async context manager teardown.
- **`test/test_acp_failure_modes.py`** — failure-mode tests: (a) worker
  process killed mid-prompt → connection-closed sentinel; (b) orchestrator
  crash / cleanup-under-load via `pool.shutdown()`; (c) broken stdio pipe
  (worker writes garbage between valid frames).
- **`test/dispatch_acp_chunk.py`** — live end-to-end test against real
  `codex-acp` (requires the adapter on PATH + auth). Not in `tests/run.sh`
  because it's not hermetic; documents the chunk-dispatch loop via
  `managed_pool` → `get_or_create` → `run_prompt` → `extract_markers`.
- **`test/probe_real_worker.py`** + **`test/probe_worker_memory.py`** —
  resource probes for re-measuring worker RSS / ACP capabilities against a
  different box class. Output feeds the worst-case RSS budget used by
  `compute_pool_ceiling()`.

### Added — dispatch model integration

- **`SKILL.md` §Transport choice — ACP-first when available**: ACP composes
  with the single-shot and goal-mode workflow shapes as a structured transport.
  Untagged-ACP-capable chunks default to ACP; force with `[acp]` or back-off
  to `[bash-tail]`. Pool capacity auto-derived from `env-caveats.md`.
  Workers that don't speak ACP (or where the adapter is missing) fall through
  to Bash-`&`-tail-file automatically.
- **`commands/execute.md` step 2.b**: new `[acp]` dispatch branch driving
  `AcpProcessPool` + `acp_runner.run_prompt()`; new `[bash-tail]` branch
  holding the legacy Bash-`&`-tail-file shape; Untagged now picks
  transport-by-availability rather than hard-coding shell-out.
- **`commands/init.md` step 1.5**: new step running
  `scripts/probe-box-capacity.sh` to capture box RAM + ACP-worker availability
  to `docs-private/env-caveats.md`. Idempotent re-run on box change.

### Added — orchestrator stewardship surface

- **§Inline office-hours — premise re-validation against drift** (`SKILL.md`).
  Largest conceptual addition. Backlog of premise-checks ride alongside
  dispatch turns: inferred premises (orchestrator filling absences), gap-fills
  (the absence itself signals a missing-spec), and forward considerations
  (thinking-partner observations). Cherry-pick logic; non-blocking by default;
  validated answers land in `docs-private/premises-<topic>-<date>.md` so they
  survive compaction and feed executor dispatches via Layer 4. The mechanism
  is opportunistic — frontier-model judgment over when/what/how, not
  rigid automation.
- **Worker message-passing marker vocabulary** (`SKILL.md` §Worker message
  passing). Six worker→orchestrator markers: `STATUS:`, `RESULT:`, `USER-NEED:`,
  `USER-CONFIRM:`, `BLOCKED:`, `COMPLETE:`. One orchestrator→worker marker:
  `USER-CLARIFICATION:` (prepended on re-dispatch after a `USER-NEED:` is
  answered). Polling shapes for Bash `&` / Agent / ACP transports; pattern
  is markdown-emphasis-tolerant (`^\**(STATUS|...|COMPLETE):\**`) so codex
  and grok formatting both parse. Added as Layer 6 of `prompts/dispatch-wrapper.md`;
  validate-dispatch warns when missing.
- **Polish-skill class** (`commands/init.md` step 2.5, `commands/decompose-plan.md`
  step 0.5). Two sub-classes: interrogative skills (`/office-hours`, `/grill-me`)
  that return validated user answers, and reviewer skills (`/plan-eng-review`,
  `/eng-design-review`) that return findings. Interrogative skills run on the
  orchestrator (Claude-side `Skill(...)` or orchestrator-embodied gist) because
  workers have no user-facing channel; reviewer skills can dispatch as workers.
- **Memory companions** (`SKILL.md` §Memory companions). CASS + Hindsight as
  opt-in markdown-augmenters. Plain dated markdown remains the default.
- **Skill-loaded fingerprint header** for cross-session drift detection. Init
  step 1 / dispatch-wrapper / RESUME-NOTES carry `Skill-loaded: <version>@<sha> fprint:<8hex>`;
  pre-flight probe 4 catches version drift between session start and dispatch.

### Changed — naming convention

- **Goal-statement, goal-queue, and premises files use clustered prefix**:
  `goal-<topic>-<date>.md` (was `<topic>-goal-statement-<date>.md`),
  `goal-queue-<topic>-<date>.md` (was `<topic>-goal-queue-<date>.md`),
  `premises-<topic>-<date>.md` (new). The new prefix lets the three peer
  artifacts cluster when scrolling `docs-private/`. Legacy file naming is
  still accepted on read — `init` writes new naming, downstream commands
  prefer new and fall back to legacy. No migration required for existing
  projects.

### Verified empirically (2026-05-17)

- **Codex `/goal` non-interactive dispatch** accepts prompts up to 4407 chars
  cleanly on codex 0.130.0 + gpt-5.5 (probe: `/tmp/codex-goal-size-probe.md` →
  `/tmp/codex-goal-probe.out`). The 4 KB limit prior versions cited applies
  only to the interactive `/goal` slash command, not the `codex exec - <
  prompt.md` path goal-flight uses. SKILL.md / prompts/dispatch-wrapper.md /
  commands/execute.md prose updated to distinguish the two entry paths.
- **Codex autonomous edit requires `--dangerously-bypass-approvals-and-sandbox`**.
  Without the flag, codex correctly emits `BLOCKED: filesystem is read-only and
  approvals are disabled` after attempting the first edit. With the flag, the
  full edit → pytest → green loop completes in ~92 s. Safety story is
  load-bearing: the bypass flag trades sandboxing for autonomy; the worktree
  boundary only provides external sandboxing when `<workdir>` is a sibling
  worktree (parallel mode), not when `<workdir>` is the orchestrator cwd
  (sequential mode). Always pass `-C <workdir>` explicitly so the safety
  story has a defined surface; in sequential mode the per-chunk diff-verify
  is the only fence. Verified at `templates/codex-goal-prompt.md.tpl:19` and
  `SKILL.md` §Codex reliability.
- **Grok `/implement` is an interactive slash command** (activates the
  `implementer` role bundled in `~/.grok/agents`), NOT a headless CLI flag.
  Headless equivalent goal-flight uses: `grok --prompt-file <f> --cwd <path>
  --permission-mode acceptEdits --output-format plain > <tail> 2>&1 &`.
  `--permission-mode acceptEdits` is required for autonomous file edits.

### Changed — orchestrator framing

- **README opening + SKILL opening** reframe the orchestrator as **high-level
  management, not execution**. The orchestrator holds enough context about goal,
  scenery, and intent to exercise discretion and recommend next moves; actual
  work dispatches to workers (Claude subagents, codex, grok) that don't need
  that context. This is the frontier of lightly-supervised development:
  user ratifies suggested moves, redirects when needed, trusts the orchestrator
  to keep the project anchored across compactions and unattended hours.
- **Dispatch-mode-by-duration rule**: any tool call expected to take more than
  ~10 s runs in background, so the user's terminal doesn't hang. Rule applies
  to the tool call's duration, not the subagent type. Replaces the prior
  "subagent foreground / codex-grok background" type-based prescription.
- **Goal-statement as working signal, not rigid gate**: `decompose-plan` proceeds
  on whatever signal exists (goal-statement when present, plus plan source,
  architecture doc, in-session conversation), surfacing inferred assumptions as
  backlog items. DRAFT state no longer blocks downstream commands.
- **Codex bypass-flag safety story is honest about sequential vs parallel mode**.
  Prior prose implied "worktree boundary provides external sandboxing" universally;
  in sequential mode the bypass dispatches against the orchestrator cwd with no
  sandbox. Diff-verify is the only fence in that mode. Sites: SKILL.md §Codex
  reliability, commands/execute.md step 2.b, templates/codex-goal-prompt.md.tpl.

### Fixed — pre-commit reviewer sweep (this release's findings)

- **Naming-rename completed across all sites** that had stale legacy paths
  inside the same release: `commands/init.md` step 3 + RESUME-NOTES template,
  `commands/execute.md` step 1 queue lookup, `commands/validate-dispatch.md`
  step 1, `commands/validate-queue.md` no-args lookup, three prompt files
  (`ask-anticipatory.md`, `gstack-claude-review.md`, `gstack-codex-challenge.md`).
- **Layer 5 → Layer 6 cross-references** in SKILL.md and dispatch-wrapper.md
  (the new marker-vocabulary layer is Layer 6, not 5).
- **`validate-dispatch.md` heuristic for Layer 6**: warns when the
  marker-vocabulary line is missing — without it, workers can't signal back
  through the marker channel.
- **Private-domain leak in worked examples**: the inline-office-hours section's
  example was specific to domain-specific research; replaced with a
  domain-agnostic `status='cancelled'` rows / aggregate example readable by
  any project. The codex-goal-prompt template's pre-paste-anti-example
  similarly genericized.

### Fixed — second-pass reviewer findings (post-ACP-absorb)

- **`AcpProcessPool` now plumbs `auto_allow_tools` through `_spawn()` to every
  spawned `AcpConnection`**. Pre-fix, `managed_pool()` was advertised as
  enabling controller-side auto-allow but the pool's spawn path constructed
  connections with the default `auto_allow_tools=False`, so every dispatched
  worker would hang on the first `session/request_permission` request. Empirically
  confirmed by the second-pass codex reviewer via live `test/dispatch_acp_chunk.py`
  failure (no deliverable, no markers). `managed_pool()` defaults
  `auto_allow_tools=True` because the goal-flight orchestrator decides chunk
  acceptability before dispatching, not per-tool-call.
- **`compute_pool_ceiling()` fallback no longer fail-opens to 20**. Missing
  `env-caveats.md` (likely a fresh install where `init.md` step 1.5 hasn't run)
  → returns `CONSERVATIVE_FALLBACK_CEILING = 4` instead of `hard_cap = 20`. The
  hard-cap fallback would have happily spawned 20 cursor workers (~24 GB RSS) on
  an unknown box — unsafe default for laptops including small Macs.
- **`probe-box-capacity.sh` actually verifies `grok agent stdio` is supported**
  rather than declaring success on `command -v grok`. Older grok versions don't
  ship the `agent` subcommand; previously the probe would falsely advertise
  ACP-mode availability.
- **`probe-box-capacity.sh` capacity guidance table corrected** — the 8 GB row
  said "4 concurrent" while the formula `(8192-2048)/1200 = 5.12 → 5` yields 5.
- **`commands/decompose-plan.md` tag dictionary now includes `[acp]` and
  `[bash-tail]`**; `commands/validate-queue.md` schema validates them
  (mutually exclusive; `[acp]` warns when env-caveats shows adapter
  unavailable). Without these, the new dispatch tags were undocumented for
  the decomposer pass.
- **`commands/execute.md` parallel mode (§3.b)**: ACP-parallel called out as
  forward work — current `--parallel` dispatches Claude subagents only;
  pool-aware parallel coordinator is a future-release feature.
- **`README.md`**: "Three dispatch paths" now notes the ACP transport overlay;
  Quickstart mentions the new env-caveats artifact written by `init` step 1.5.
- **CHANGELOG accuracy**: failure-mode test scenarios corrected from the
  earlier "oversized response, permission denial" claim to the actual three
  scenarios in the file. Test coverage for the chunk-dispatch loop and resource
  probes now properly enumerated.
- **Missing `docs-private/notes/acp-pipe-validation-2026-05-17.md` citations
  softened** to point at the in-tree `test/` smoke + failure-mode tests as the
  real evidence base; the original citation was to a docs-private note that
  doesn't ship with the public repo.
- **`scripts/acp_runner.py` marker regex tested against grok-emphasis form**
  (`**STATUS:** ...`) — the regex was designed to tolerate it but the test
  fixture only exercised codex-style unwrapped markers. Tests now cover both
  branches plus single-asterisk emphasis variants.

### Tests

- **3 bash suites** (`tests/run.sh`): `test-install-codex-overrides.sh`,
  `test-register-context-mode-codex.sh`, `test-self-fork-detect.sh`. All
  green.
- **2 Python suites** (`python3 test/test_acp_pipe.py && python3 test/test_acp_failure_modes.py`):
  ACP smoke + runner + markers + pidfile safety + pool ceiling + managed pool;
  failure modes (worker-killed-mid-prompt, broken stdio pipe, cleanup under
  load). All green.
- **`test/dispatch_acp_chunk.py`** — live end-to-end against real `codex-acp`;
  not hermetic, runs manually only.

## [0.2.8] — 2026-05-16

Convergence-fix sweep against parallel adversarial reviews (codex challenge +
grok adversarial; both HOLD with high confidence). The reviews caught a real
P0 in the 0.2.5–0.2.7 dispatch-rule prose: the claim that "background dispatch
ends the turn at dispatch; the harness re-surfaces completion as a new turn via
task-notification" is true for Agent-tool `run_in_background: true` but FALSE
for Bash `&` dispatches (`codex exec ... &`, `grok -p ... &`). Bash `&`
launches the child and immediately exits the launcher Bash call — the harness
sends a task-notification for the LAUNCHER's exit, not for the child's
eventual completion. Without an explicit watcher, a codex/grok dispatch
silently runs to ground with no callback to the orchestrator.

Outputs from the two reviews persisted at
`docs-private/codex-challenge-2026-05-16.txt` and
`docs-private/grok-adversarial-2026-05-16.txt`.

### Fixed (P0)
- **SKILL.md §Per-chunk loop dispatch rule** now splits Agent vs Bash
  background mechanics explicitly. Agent: `run_in_background: true` and the
  harness handles the completion-notification. Bash `&`: launcher exits
  immediately; the orchestrator must wire a watcher (`while kill -0 $PID
  2>/dev/null; do sleep 15; done`) via `run_in_background: true` Bash so the
  harness fires a notification when the watcher (and therefore the child)
  exits. Documented as the canonical shape with a worked example.
- **commands/execute.md** step 2 (b/c) updated to match: untagged-default
  dispatch now explicitly says `run_in_background: true` for Agent OR `codex
  exec ... &` + PID-capture + watcher for codex. Step c renamed from "Wait
  for task-notification" to "End the dispatch turn" — the wait is structural
  (the next turn fires on notification), not a polling loop.

### Fixed (P1)
- **SKILL.md §Session pre-flight probe 1 (fingerprint compute)**: now
  surfaces multi-install ambiguity (clone-form AND plugin-form both present)
  instead of silently picking clone-form. The fprint recipe also checks each
  of the three behavior-bearing files exists before hashing; missing files
  produce `fprint:incomplete(<paths>)` instead of a plausible-but-wrong
  8-hex hash from partial content.
- **SKILL.md §Session pre-flight probe 4 (drift detection)** now distinguishes
  four outcomes: match (silent), no-header legacy (silent), malformed-header
  (surface "cannot compare" with the raw line), differs (surface compact
  forensics: source file, stored vs live, changed fields, and explicit
  guidance for the backward-fprint / rollback case so "Skill drift" reads
  correctly as "changed" not just "updated").
- **SKILL.md §Don't** "Poll a background subagent" rule renamed and
  clarified: "Poll an Agent-tool subagent's transcript or its `<output>`
  JSONL." Explicitly carves out `kill -0 $PID` watching Bash-spawned codex /
  grok children as the correct pattern (not banned by this rule).

### Deferred (P2 — queued for 0.2.9 or later)
- Conservative fallback for unknown-duration tool calls (current 10s rule
  doesn't specify how to estimate before launch).
- Soften the "cost ~50 ms" claim in §Session pre-flight intro (plugin-find
  + multi-file hash can exceed that on slow trees).
- Output-format robustness for `claude --version` and `npx context-mode
  --version` probes (init.md captures whatever string the CLI prints).

### Tests
3 suites / 46 assertions remain green throughout.

## [0.2.7] — 2026-05-16

Dispatch rule prose tightened — drop "foreground" mentions (it's the
harness default; no need to spell it out) and lead with the reason:
"so the user's terminal doesn't hang, allowing them to steer."

### Changed
- **SKILL.md §Per-chunk loop dispatch rule** — replaced "background if
  >10s; foreground for shorter calls is fine. Reason: foreground locks
  the user's terminal..." with "background if >10s — so the user's
  terminal doesn't hang, allowing them to steer." Same rule, fewer
  words, reason up front.
- **SKILL.md §Asking discipline** background-dispatch bullet — same
  prose simplification.
- **SKILL.md §Three subagent types** dispatch-mode note — dropped
  "foreground otherwise" tail.
- Feedback memory updated to match.

### Tests
3 suites / 46 assertions remain green.

## [0.2.6] — 2026-05-16

Dispatch-mode rule simplified to a duration threshold. 0.2.5 introduced a
type-based prescription (executor = background, reviewer / planner =
foreground) that was both wrong (most goal-flight reviewers / planners
take 30s–3min, well past any "inline" budget) and complicated. User
trimmed it to:

> Background if the tool call is going to be over ~10 seconds, so the
> user's terminal doesn't hang for steering.

That's the whole rule. Foreground / background isn't about agent type
or purpose — it's about whether the user can tolerate a locked terminal
for the call's duration.

### Changed
- **SKILL.md §Per-chunk loop** tightened: opens with the dispatch rule
  ("any tool call expected to take more than ~10 seconds runs in
  background"), then the steps. Dropped the two-turn-cycle exposition
  in favor of stating the rule once and letting the step list embody
  it.
- **SKILL.md §Three subagent types table** — Dispatch-mode column
  (added in 0.2.5) removed; replaced with a one-line note pointing at
  §Per-chunk loop for the duration rule. Type and mode are orthogonal;
  the table is about type only.
- **SKILL.md §Asking discipline** "dispatch executors in background —
  foreground = failure mode" bullet (0.2.5) replaced with
  "Background-dispatch anything expected to take more than ~10 seconds"
  — same rule, simpler framing.

### Why simpler
The 0.2.5 framing dragged in "Executor = background, Reviewer = fore-
ground" prescriptions that don't survive contact with how long goal-
flight's actual reviewers run. The duration threshold is the actual
predictor of whether the user's lockout cost wins. Strip the rest.

### Tests
3 suites / 46 assertions remain green.

## [0.2.5] — 2026-05-16

Executor dispatch defaults to background; foreground Agent for executors
is named explicitly as a failure mode. 0.2.4 added a "yield the turn
between chunks" rule, but treated the symptom — the root cause is that
foreground Agent dispatch keeps the orchestrator's turn OPEN for the
entire executor run (often minutes), so queued user messages never
drain. Background dispatch (`run_in_background: true` for Agent;
`&` + tail-polling for codex / grok Bash) yields the turn at dispatch
time; the harness re-surfaces completion as a new turn via task-
notification. This makes the chunk loop a two-turn cycle instead of a
one-turn block.

### Changed
- **SKILL.md §Per-chunk loop rewritten** as a two-turn cycle: dispatch
  turn (step 1 background-dispatch + step 2 emit one-line status and
  end the turn) and completion turn (steps 3-7: verify diff, commit,
  update Progress, look-ahead, dispatch chunk N+1). The two-turn split
  is load-bearing — it's the structural mechanism that drains queued
  user input every chunk.
- **SKILL.md §Three subagent types table** gains a Dispatch-mode
  column: Executor = background (long-running, orchestrator doesn't need
  result inline), Reviewer + Planner = foreground (short, result feeds
  the immediate next decision). Mismatching the mode is named as the
  most common pacing antipattern.
- **SKILL.md §Asking discipline** "yield the turn between chunks"
  bullet (added in 0.2.4) replaced with a more accurate "dispatch
  executors in background — foreground Agent is a failure mode"
  bullet that explains the root cause and points at the two-turn
  cycle.

### Why this matters
The 0.2.4 step 7 ("yield the turn before chunk N+1") was a workaround
that asked the orchestrator to remember to emit one-line + STOP between
chunks. Easy to forget mid-execute. Background dispatch makes the yield
*structural* — the turn ends at dispatch time, not as a separate manual
step. Less prone to chain-the-chunks drift.

Foreground Agent stays correct for short inline reviewers (anticipatory
subagents, look-ahead Explore, decomposition reviewers) where the
orchestrator genuinely needs the result inline. The pacing antipattern
is foreground Agent for *executors*, where the result isn't needed
inline anyway (the next decision is just "verify diff + commit", which
happens fine on the next turn).

### Tests
3 suites / 46 assertions remain green (prose-only changes; testable
scripts unchanged).

## [0.2.4] — 2026-05-16

Per-chunk turn-yielding rule made explicit. Field motivation: a user
running goal-flight against an academic-paper drafting flow watched
the orchestrator dispatch chunks #9, #10, #11 back-to-back, each as a
proper subagent — but typed status requests and steering piled up
unprocessed at the bottom of the chat. The chunks WERE going to
subagents (correct path); the bug was that the orchestrator was
chaining N chunks inside one assistant turn, so user-typed messages
queued at the harness level and never surfaced until the chain
broke.

0.2.3 fixed the controller-direct interactivity tradeoff but missed
this larger pattern: even when dispatching correctly, chaining inside
one turn defeats interjection. 0.2.4 closes that gap.

### Changed
- **SKILL.md §Per-chunk loop step 7 added (new step):** yield the
  turn before dispatching chunk N+1. Emit a one-line status (`Chunk
  #N landed at <sha>. Dispatching chunk #N+1.`) and STOP the current
  assistant turn. The next chunk dispatch fires on the next turn,
  triggered by user input (their queued message processes first) or
  by silent continuation (no input → next chunk proceeds). Exception
  carved for `[goal-mode]` loops where the loop primitive owns
  turn-boundaries.
- **SKILL.md §Asking discipline** gains a companion bullet:
  "Yield the turn between chunks" — clarifies this is NOT a Netflix
  check-in (no `Continue?` prompt) but a clean turn boundary the
  Claude Code harness needs to drain queued input.

### Why this matters
Without per-chunk yielding, a 14-chunk unattended run looks correct
from the orchestrator's perspective (each chunk dispatched, verified,
committed) and broken from the user's perspective (no way to steer
mid-run despite multiple typed attempts). The skill's whole premise
is "12-hour unattended runs where you check in periodically rather
than babysit" — but "check in periodically" requires the check-ins
to actually work.

### Tests
3 suites / 46 assertions remain green (prose-only changes).

## [0.2.3] — 2026-05-16

Interactivity tradeoff for `[controller-direct]` dispatch path made
explicit. Field motivation: a user observed that a running orchestrator
session was inlining work via `[controller-direct]`, blocking their
ability to comment / question / redirect mid-flight — the session
appeared "hung between agents" but was actually busy executing tool
calls. SKILL.md didn't call this tradeoff out, so the orchestrator
defaulted to inline when subagent dispatch would have served the user
better.

### Changed
- **SKILL.md §Dispatch model `[controller-direct]` bullet** — added
  the interactivity tradeoff: while the orchestrator inlines, the parent
  session is unresponsive to user input. Subagent dispatch (path 2)
  frees the parent so the user can interject. Heuristic added: prefer
  subagent dispatch when the user is at the keyboard, when the work
  will take more than ~1 minute even if the LoC delta is small, or
  when the chunk is parallel-safe so look-ahead can run alongside.
  Inline only when session-loaded state is genuinely load-bearing AND
  the work is short. ESC interrupts the current tool call (including
  a subagent dispatch) but doesn't roll back disk changes.
- **SKILL.md §Asking discipline** — companion rule added between the
  "no Netflix check-ins" and "prepare the question with subagents"
  bullets: don't monopolize the parent thread with long inline work.
  Same heuristic as the dispatch-model bullet, framed from the asking-
  discipline north star (user retains ability to interject = real value
  the orchestrator protects).

### Tests
3 suites / 46 assertions remain green (prose-only changes; testable
scripts unchanged).

## [0.2.2] — 2026-05-16

Skill-update drift detection. Long-running orchestrator sessions could load
SKILL.md, run for hours, and never notice when `git pull` refreshed the
skill on disk — they kept using the stale content. Failure surface for
this in 0.2.1: a session that loaded before the MCP-wrap rule shipped
would keep wrapping `codex exec` in `ctx_execute` and burning time on
mysterious hangs.

Grok design exploration (`/tmp/grok-autoupdate-out.txt`) proposed four
options ranked across lightness × unobtrusiveness × coverage; Option 2
shipped here. (Option 1, a dedicated `scripts/check-skill-update.sh`,
queued for 0.2.3 once this pattern proves out.)

### Added
- **`Skill-loaded:` header line** with `version@git-sha fprint:<8 hex>`
  in three places: emitted in session pre-flight's opening parenthetical
  (`SKILL.md` §Session pre-flight probe 1); written into new goal-queue
  files (`commands/decompose-plan.md` step 3); written into new
  RESUME-NOTES files (`commands/init.md` step 3). The fprint is
  `sha256(SKILL.md + commands/execute.md + prompts/dispatch-wrapper.md)`
  truncated to 8 hex chars — catches behaviour-affecting edits while
  ignoring isolated prompt-tweaks elsewhere.
- **Probe 4 in §Session pre-flight: skill-update drift.** When an
  in-flight goal-queue or RESUME-NOTES carries a `Skill-loaded:` header
  that differs from the live LOADED_LINE, surface one line:
  `"Skill updated since this session loaded: <old> -> <new>. Re-invoke
  /goal-flight to refresh SKILL.md, or read the section you need."`
  Silent when lines match exactly or when the file carries no header
  (legacy file from < 0.2.2 — treat as no-data, not as drift).
- **Read-and-compare sites** added in `SKILL.md` §resume steps 1-2 and
  `commands/execute.md` §Pre-flight — every orchestrator entrypoint that
  reads a state file now does the comparison so the drift catches
  early, before the dispatched executors operate on stale conventions.

### Sources
- `/tmp/grok-autoupdate-out.txt` — grok-build design exploration that
  proposed Options 1-4 and recommended 2.
- Field motivation: see 0.2.1 §"Never wrap headless dispatches in an
  MCP tool call" — the rule users would miss until the next session
  restart absent this detection mechanism.

### Tests
3 suites / 46 assertions remain green (no test changes — convention
addition for the orchestrator to follow; testable scripts unchanged).

## [0.2.1] — 2026-05-16

Post-convergence UX-friction batch + lessons from parallel sessions using
the skill. Three substantive commits on top of the 0.2.0 convergence stack
at `1ade7fd`, plus a grok-sweep fix-up that dropped an ungrounded review-
channel claim and tightened prose, plus a follow-on lesson capture for the
codex/context-mode timeout pattern surfaced in the field. Three parallel
grok-build review sweeps (broad correctness / adversarial / prose) drove
the fix-up.

### Added
- **Init env summary surfaces Claude Code + context-mode versions** plus
  the primary self-delegation slash form (`/fork` vs `/branch`, derived
  from `claude --version` against the 2.1.77 rename pin). Helps first-time
  users see which CLI version + slash form their session runs against, and
  lets RESUME-NOTES forensics pin behaviour to a CLI version (Claude Code
  does not version-stamp session JSONLs). `commands/init.md` step 1
  (probes) + step 6 (summary bullets). Source: round-4 grok forward-
  looking items A + E. Commit `f54772f`.
- **Layer 0 capture-timing rule** in `prompts/dispatch-wrapper.md`:
  capture expected base SHA AFTER any pre-dispatch admin commits (goal-
  queue Progress-table updates, RESUME-NOTES rev bumps, .gitignore
  additions) and BEFORE composing the dispatch prompt. Pre-admin-commit
  capture lets Layer 0 correctly reject; the fix is capture order, not
  Layer 0 lenience. Codex correctly refused such drift in the field — the
  gate worked as designed. Commit `f6bd2c5`, prose-tightened in `0e94432`.
- **Codex `/goal` mode pre-install dependencies** bullet in SKILL.md
  §Codex reliability. Multi-hour `/goal` loops + mid-iteration
  `pip install` / `npm install` / `uv sync` is a real friction class:
  surface-installs wedge on network or leave half-installed venvs the
  next iteration trips over. Resolve the dependency surface up-front.
  Commit `f6bd2c5`.
- **"Never wrap headless dispatches in an MCP tool call"** bullet in
  SKILL.md §Codex reliability. Wrapping `codex exec`, `grok -p`, or
  `claude -p` inside `ctx_execute` (or any MCP tool call) hits the
  MCP/context timeout — the orchestrator sees a hang even though the
  underlying process ran fine and exited; the output is stuck in the
  OS-captured stdout the MCP wrapper never returned. Pattern: Bash +
  `>` redirect to a file, poll via `while kill -0 $PID 2>/dev/null;
  do sleep 15; done`, then `ctx_search` the captured output AFTER
  exit. Reminder: for Claude code-writing chunks, prefer the Agent
  tool with `model: "opus"` over `claude -p` — Agent subagents are
  session-billed; `claude -p` is API-billed.

### Changed
- **README Quickstart now flags the DRAFT-goal gate** so first-time users
  aren't blindsided when `decompose-plan` refuses on a fuzzy goal. The
  refusal in `commands/decompose-plan.md` step 0 cites the resolved
  absolute path of the goal-statement file and the exact `Status:` line
  to flip. Source: UX-review Friction #2. Commit `7c03d35`.
- **SKILL.md Dispatch model section** restructured: the prior single
  "Token bias is a dial" bullet (which had become a multi-paragraph
  decay of stale future-work claims) is now two focused bullets — token
  bias (defaults UP, override per-chunk) and channel routing (user
  override on top of the orchestrator's per-chunk three-paths default,
  reserving Claude for orchestration and milestone reviews via gstack
  `/review`, codex for coding when Claude session-limits bite, grok as
  an executor). Drops the dead `docs-private/<topic>-tuning.md` reader
  claim that no code path consumed, AND drops a transient claim about
  `grok -p` as a parallel-review channel — grok stays as an executor;
  wiring grok-p as a review-channel target is forward work. Commits
  `f6bd2c5` (initial collapse) and `0e94432` (split + grok-channel
  correction).

### Internal
- **Grok sweep validates the pattern.** Three parallel `grok-build`
  reviews against a small post-convergence diff converged on
  CONVERGED / HOLD-one-issue / PROSE-DRIFT respectively; the adversarial
  lens caught the grok-p review-channel claim that the broad and
  consolidated reviews missed. Working invocation pattern documented in
  `docs-private/grok-shell-pattern.md` (skill-private — not on origin):
  `grok --prompt-file <path> --output-format plain` with the diff
  embedded in the prompt; drop `--max-turns` (per-message cap surfaces
  faster than reasoning) and `--effort` (grok-build rejects the
  `reasoningEffort` parameter).

### Sources
- `docs-private/review-r4-grok-thorough-2026-05-15.txt` (round-4
  forward-looking items A + E)
- `docs-private/ux-review-grok-build-2026-05-15.txt` (Friction #2 + part
  of Friction #4)
- Lessons captured from a parallel session using the skill (Layer 0
  timing, /goal pre-install, token-bias gist)
- Three parallel grok-build review sweeps (broad / adversarial / prose) —
  outputs at `/tmp/sweep-out-{A,B,C}.txt` at tag time

### Tests
3 suites / 46 assertions remain green throughout.

## [0.2.x era, never promoted — strip refactor]

### **STRIP REFACTOR — skill collapsed from ~230 KB to ~30 KB**

Three-commit aggressive cull (`d67c80c` + `afcff37` + this one) following parallel claude + codex reviews of the prior state. Reviewers surfaced cross-file drift (P0), validate-dispatch shallow heuristics + verification-first conflict (P1/P2), and an install-script path-trust vulnerability (P0). Plus a user-level realization that frontier models don't need per-slice templates or pre-pasted wrapper examples to do good work; the templates were calcifying around one project's idioms and over-prescribing for others.

**Deleted (~2000 lines stripped across the strip):**
- 6 rag-slice templates (`templates/rag-slice-*.md.tpl`).
- 4 init-time templates (`AGENTS.md.tpl`, `RESUME-NOTES.tpl`, `goal-statement.md.tpl`, `worker-context.md.tpl`) — inlined as 5–15 line shapes in `commands/init.md`.
- `templates/goal-queue.tpl` — inlined as compact shape in `commands/decompose-plan.md` step 3.
- 4 RAG-pipeline prompt files (`rag-slice-builder.md`, `rag-slice-review.md`, `rag-cross-slice-consolidation.md`, `rag-final-assessment.md`) — collapsed into 4 short pass briefs in `commands/build-corpus.md`.
- `reference/pattern.md` — folded into `SKILL.md` (now the canonical gist; `/goal-flight` no-args prints it).
- `prompts/dispatch-wrapper.md` — stripped from 15 KB of per-layer worked examples to ~5 KB of verification-first principle + Layer 0 spec + principle table for layers 1–5. Examples calcified; the principle generalizes.

**Rewrites:**
- `SKILL.md` — now beefier (folded in `pattern.md`'s Codex reliability, /goal mode, Handoff before compact, state-three-layers, three-dispatch-paths, three-subagent-types, Don'ts).
- `commands/validate-dispatch.md` — aligned with verification-first wrapper (was telling orchestrators to "paste these slices" while wrapper said "point at them"). Heuristics tightened: catches `:line` anchors without verification framing in same paragraph, catches stale-`git fetch` as P0 blocker, catches Layer 5 specialization in prompt (was inverted before).
- `commands/build-corpus.md` and `commands/init.md` step 3.5 — RAG pipeline expressed as 4 short pass briefs instead of per-pass prompt-file references.
- `README.md` — stripped from 16 KB to ~6 KB. Cut the 12-knob parameter-space table and 5 example tunings; both were one-project-specific calcification. Kept the Quickstart, sub-command table, Why-the-pattern-works gist, Adapting-via-agent-edit paragraph, When-NOT-to-use list.

**Codex reviewer P0 fix (`scripts/install-codex-overrides.sh`):**
- Added path-guard rejecting `/`, `$HOME` exactly, and single-segment paths under root (`/usr`, `/tmp`, `/etc`, etc.). Prior version accepted `/` and wrote `[projects."/"] trust_level = "trusted"` — effectively trusting every cwd via prefix-match. Verified guards reject all four cases and pass a legitimate deep path through.
- Bonus: warns (but doesn't block) if the target isn't a git repo. Most legitimate codex-trusted projects are git repos; a missing `.git/` is usually a sign of a mistake but legitimate cases exist (research dirs).

**Codex reviewer P1/P2 fixes:**
- `prompts/dispatch-wrapper.md`: controller-side worktree-base verify now documented as a belt-and-braces alongside prompt-side Layer 0 (`git -C <worktree> rev-parse HEAD == expected` before dispatch). Honor-system Layer 0 alone is too weak.
- `commands/validate-dispatch.md` + `prompts/dispatch-wrapper.md` Layer 0: expected SHA captured via `git fetch origin && git rev-parse origin/main` from the MAIN worktree, not local `main` alone. Local can be stale.

**Remaining files** (load-bearing, kept):
- `templates/codex-goal-prompt.md.tpl` — /goal mode prompt skeleton (Objective / Workspace / Rules / Acceptance / Test gates / Blocker protocol / Edit policy / Final response schema). Non-prescriptive shape that activates codex /goal mode non-interactively + serves as the goal-prompt for Opus/Grok iteration loops.
- `templates/rag-corpus-schema.md.tpl` — corpus directory shape + per-slice word budgets + verified-at frontmatter convention.
- 8 prompts (`ask-anticipatory.md`, `decomposition-review.md`, `dispatch-wrapper.md`, `dual-plan-adversarial.md`, `executor-self-review.md`, `gstack-claude-review.md`, `gstack-codex-challenge.md`, `repo-audit.md`).
- 8 commands.
- `scripts/install-codex-overrides.sh` (hardened).
- `tests/` (1 test file, 8 assertions, still green).

Frontier-model composition guarantee: the skill no longer carries worked examples of dispatch prompts, per-slice content shapes, or template scaffolding the agent could compose itself from a brief description. What remains is principle + load-bearing shapes + executable scripts.

### Added
- **`scripts/self-fork-detect.sh` + self-delegation-via-fork pattern.**
  `/fork` (Claude Code slash command, also `--fork-session` CLI flag)
  creates a new session with a fresh `CLAUDE_CODE_SESSION_ID`. The
  helper script lets the orchestrator write a contract (orchestrator's
  session ID + task description + completion/abort signals) before
  forking; the new session's `detect` mode prints `ORIGINAL | FORK |
  SUBAGENT | NO_CONTRACT` by comparing env var to contract. On FORK,
  the task + signals are printed for the fork to act on.

  Empirically verified (May 2026):
  - `claude --resume <sid> --fork-session` creates a new top-level
    JSONL with a new session ID (`4be591f6-…` from parent `05752a67-…`
    in the verification probe).
  - Agent-tool subagents INHERIT the parent's
    `CLAUDE_CODE_SESSION_ID` (their JSONL lives at `<proj>/<sid>/
    subagents/agent-<hash>.jsonl`, nested under the parent). The
    `detect` script's heuristic (recent activity under any `subagents/`
    subdir + env-matches-marker) reports SUBAGENT, not ORIGINAL,
    so a subagent that incidentally reads the contract doesn't
    misfire as the orchestrator.

  `SKILL.md` gains a §"Self-delegation via /fork" subsection with
  the identity-surface table + decision guide (controller-direct vs
  Agent-tool subagent vs /fork — different trade-offs).
  `tests/test-self-fork-detect.sh` covers the marker roundtrip and
  the synthetic-mismatch FORK case (the actual /fork path requires
  user interaction; the test exercises everything that can be
  exercised non-interactively).
- **Codex `/goal` mode integrated as a peer dispatch shape.** Codex CLI's
  experimental `/goal` slash command (gated behind `features.goals = true`
  in `~/.codex/config.toml`, requires codex ≥ 0.128.0) runs a non-
  interactive plan/act/test/iterate loop when fed a goal-shaped prompt via
  stdin. Activation: `codex exec -C <workdir> - < prompt.md`. New
  `templates/codex-goal-prompt.md.tpl` ships the canonical prompt
  skeleton (Objective / Workspace / Rules / Acceptance criteria / Test
  gates / Blocker protocol / Edit policy / Final response schema).
  `reference/pattern.md` §Codex `/goal` mode dispatch shape documents
  the full pattern including: why no `timeout 300` wrapper (`/goal` is
  multi-hour by design), monitoring via tail-polling for the Final
  response schema rather than activity-based stall watchdog, and a
  decision table for when to use `/goal` mode (chunk execution with
  loop primitive) vs the short-prompt codex shape (bounded review
  tasks).
- **Opus iteration loop as a no-codex fallback for `/goal`-mode chunks.**
  Same goal-prompt template; the orchestrator becomes the loop primitive
  externally. Each Agent dispatch is one iteration; the orchestrator
  parses the Final response block, captures git-diff state +
  Agent-reported blockers + tests pass/fail, and either commits
  (Goal complete: true) or re-dispatches with the unchanged goal-
  prompt + an updated "Iteration N of MAX, Prior progress: ..."
  preamble. Iteration cap defaults to 5–8 (configurable via
  `[max-iterations:<N>]` chunk tag). Documented as a §subsection
  inside Codex `/goal` mode dispatch shape; reuses the same
  `templates/codex-goal-prompt.md.tpl`. Strictly slower than codex
  `/goal` per-iteration but zero-setup; useful when codex isn't
  installed or `features.goals` isn't enabled, AND when the chunk
  typically completes in 1–2 iterations (overhead difference is
  negligible at that scale). Each iteration's transcript is
  readable via the task-notification's JSONL path; orchestrator
  parses the last assistant message before the `done` event for the
  Final response block.
- **Grok iteration loop as a peer fallback to Opus iteration.** Same
  controller-as-loop pattern but dispatch surface is `grok -p
  --output-format json --model grok-build --disable-slash-commands
  < prompt.md > response.json 2> stderr.log &` — shell tool,
  file-backed, structured JSON output, tail-friendly. Pre-requirement
  detected in `commands/init.md` step 1 (`command -v grok`). Reuses
  the same `templates/codex-goal-prompt.md.tpl`. Useful when you
  want model diversity in iteration (Grok's blind spots differ from
  Opus's), when Grok-account billing is cheaper than Claude session
  billing for the workload, or when codex isn't set up but Grok is.
  `reference/pattern.md` adds a decision matrix for Opus vs Grok
  iteration covering dispatch surface, observability, model
  blind-spots, setup cost, and compaction risk. Mixed-executor
  iterations across a single chunk (e.g. iter 1 Opus, iter 2 Grok)
  are valid for stuck-loop recovery; tag the chunk
  `[mixed-executor]` in the goal-queue for RESUME-NOTES
  forensics.
- **Init step 1 now gates codex on `/goal` mode minimum (0.128.0) and
  `features.goals` enable-state.** Recommends `codex update` if older;
  recommends `codex features enable goals` if disabled. Both are
  opt-in prompts — user's environment, user's call.
- `[controller-direct]` chunk tag — `commands/decompose-plan.md` step 2 now
  tags trivial single-file chunks (< ~30 LoC, no cross-module coupling) so
  the orchestrator can handle them inline with Read + Edit + commit instead
  of dispatching a subagent. `commands/execute.md` step 2b branches on the
  tag. Closes the dispatch-overpresribe gap for tiny chunks where subagent
  dispatch costs more than the work itself.
- **`[controller-direct]` criterion expanded with "too much context to
  explain" trigger.** Two distinct cases now justify inline execution:
  (A) trivially small work — the original criterion (single-file,
  <30 LoC, no cross-module coupling); (B) the orchestrator has
  session-loaded state (mid-debug, just-consumed milestone-review
  P0 cluster, rolling decisions not yet in `docs-private/rag/
  decisions.md`) that re-explaining to a fresh subagent would cost
  more than doing the work. Heuristic for (B): a clean dispatch
  wrapper would exceed ~5 KB primarily because of session-loaded
  context. Conservative bias on both — when unsure, don't tag,
  let the default subagent path handle it. `commands/execute.md`
  step 2b also notes the codex-side analog: `codex fork --last
  <continuation>` or `codex exec resume --last '<followup>'` for
  inheriting codex's prior session state, same overhead-arbitrage
  logic on a different dispatch surface.
- `reference/pattern.md` §Handoff before compact gains a "Three layers of
  state" subsection making the RESUME-NOTES / goal-queue Progress table /
  TodoWrite split explicit. RESUME-NOTES = cross-session prose, goal-queue
  Progress = cross-session chunk state, TodoWrite = in-session tactical
  sub-steps.

### Changed
- `SKILL.md` controller-delegates-reads bullet softened: bulk reads
  (>200 lines, full READMEs, full architecture docs) still go to Explore
  subagents; short verification reads inline are fine. The ban is on bulk
  consumption, not on the orchestrator using its eyes.
- **Handoff threshold raised 70% → 80% with explicit calibration.**
  `reference/pattern.md` §Handoff before compact now treats the percentage
  as a default rather than a hard rule. The right handoff time is a
  function of (remaining work in the queue) × (cost of waking afresh
  with summaries). Conserve harder mid-complex-chunk-debug or with
  multiple in-flight subagents whose notifications carry state; run
  hotter (90%+) when the queue is 1-3 trivial chunks from done and
  the most recent RESUME-NOTES rev already captures in-flight state.
  Explicit note that subagents + `\goal` mode are the primary leverage
  for extending session life — the orchestrator's own context mostly
  holds metadata, not the bottleneck.
- `templates/goal-queue.tpl` independence-tags section now lists
  `[controller-direct]` alongside `[parallel-safe:<group>]` and `[milestone]`.
- **Agent roles framing made explicit in init step 1.** Codex is a
  dispatch target (executor / reviewer) — never expected to invoke
  `/goal-flight <sub>` itself. Orchestrator is Claude Code today; other
  orchestrator wrappers can be added later. The clarification removes a footgun around
  `\goal` (in-prompt text marker, backslash) vs `/goal-flight goal
  <SLUG>` (slash command, controller-side queue helper) — there is no
  `/goal` codex command in v0.130.0 or any current marketplace.
- **`commands/init.md` step 1 now captures `codex --version` in the
  summary** and surfaces a `codex update` recommendation when an older
  version is installed than the latest published `@openai/codex`. Does
  not auto-update — user's call. Notes the minimum-tested version
  (`codex-cli 0.130.0` as of v0.2.x). RESUME-NOTES forensics benefit
  from having the version recorded since codex CLI behaviour shifts
  between versions.
- **Codex dispatch shape: pointers, not pre-pasted content.** `reference/
  pattern.md` §Codex reliability and three dispatch sites in
  `commands/{execute,decompose-plan,init}.md` rewritten to hand codex
  short prompts that point at files on disk (e.g. `Read prompts/
  gstack-codex-challenge.md in full and execute it`) rather than pasting
  the prompt file's contents into the codex exec arg. Solves three
  coupled problems at once: (1) orchestrator burns its own tokens
  composing 6–11 KB of context per dispatch when the agent could just
  Read; (2) controller-pasted "facts" go stale on the timescale of
  minutes between composition and execution; (3) codex session
  compaction clobbers the unparaphrased original — pointer-based
  dispatch lets codex re-Read on compaction. Aligns the codex side
  with `prompts/dispatch-wrapper.md`'s verification-first principle
  for Claude Agent dispatches.

## [0.2.0] — 2026-05-15

### Added
- `scripts/install-codex-overrides.sh` — idempotent installer that registers
  a project as codex-trusted in `~/.codex/config.toml`. Bypasses the MCP
  approval-gate stall that broke ~2/5 non-interactive `codex exec` dispatches
  in the original release.
- `/goal-flight register-codex [<path>]` sub-command — thin wrapper around
  the install script for repeat invocations after the initial init.
- `/goal-flight validate-dispatch [<goal-slug>]` sub-command — renders the
  5-layer dispatch wrapper for a goal without dispatching it. Catches
  malformed layers before burning an Opus subagent dispatch.
- `/goal-flight validate-queue [<queue-file>]` sub-command — schema-checks
  a goal-queue: every chunk has SCOPE / CHECKLIST / ACCEPTANCE / FORBIDDEN;
  numbering is sequential; `[parallel-safe:<group>]` tags reference defined
  groups; no duplicate slugs.
- `commands/execute.md` parallel-mode now includes a cherry-pick conflict
  handling recipe at step 3c — re-dispatch with current main HEAD as Layer 0
  base SHA, or mark `[REBASE-NEEDED:<reason>]` and continue the batch.
- `tests/` directory with a bash test harness for `install-codex-overrides.sh`
  (sandbox-`HOME` based — never touches the real `~/.codex/config.toml`).
- `README.md` Quickstart section.
- `CHANGELOG.md` and `VERSION` files.

### Changed
- `reference/pattern.md` §Codex reliability rewritten. Primary fix is now the
  project-trust sidecar (`install-codex-overrides.sh`); `--ignore-user-config`
  demoted to documented fallback. Detection thresholds (zero-output ≥ 90 s,
  no-progress ≥ 180 s, hard-timeout 300 s) are numeric and data-derived; the
  earlier "> 2× expected window" prescription is gone.
- Every codex dispatch site in `commands/{execute,decompose-plan,init}.md`
  and `SKILL.md` now uses `timeout --kill-after=10 300 codex exec '...'`
  (no `--ignore-user-config`). Codex dispatches retain MCP tool access.
- `commands/execute.md` step 3a — explicit note that worktrees inherit codex
  trust by path prefix; no per-worktree registration needed.

### Fixed
- Codex `exec` silent-stall failure mode (zero-byte tail file, PID alive,
  ~0% CPU). Root cause: `~/.codex/config.toml` `[mcp_servers.X.tools.Y]
  approval_mode = "approve"` blocking non-interactive dispatches with no
  TTY surface for the approval prompt. Resolved by project-trust
  registration; documented in `docs-private/codex-stall-investigation-
  2026-05-15.md` (gitignored).

## [0.1.0] — 2026-05-14

Initial release. Orchestrator pattern, dispatch wrapper layers, milestone
gstack reviews, RAG corpus pipeline, RESUME-NOTES handoff. See
`docs-private/lessons-learned-2026-05-15.md` (gitignored) for the harden
session that motivated 0.2.
