# Cleanup and reclaim tools

This is a reference for the scripts in this repository that reclaim disk, refs
or processes, plus the read-only tools that measure disk. Each section covers:

- what the script reclaims or reports;
- the rule it uses to decide something is safe, taken from the code;
- how to report versus apply;
- what it never touches;
- its exit codes.

For the operating practice around these tools (cadence, approvals, measuring
on APFS) see [disk-stewardship.md](disk-stewardship.md).

Run the scripts from the repository root, or from the installed skill copy.
State paths follow the usual goal-flight defaults:

- `$GOALFLIGHT_STATE_DIR` defaults to `/tmp/goal-flight-<uid>`;
- the dispatch ledger is `$GOALFLIGHT_STATE_DIR/runs.d`;
- per-user goal-flight state lives in `~/.goal-flight`.

The long-running cleanup passes (the retention sweep, seat refresh and
remote-CI `gc`) print `PROGRESS:` heartbeat lines on stderr about once a
minute, so a slow pass can be told apart from a stuck one.

## Summary

| Script | Reclaims | Default | Destructive with | Runs on its own? |
| --- | --- | --- | --- | --- |
| `goalflight_reap_dispatch_homes.py` | Dispatch logs, prompts, transcripts and grok sessions over a 40 GB budget; finished codex homes; dispatch scratch and tails; old trace buckets; also runs worktree GC and seat dedupe | report | `--delete`, `--apply` | yes, started every 60 s by the drainer, behind an hourly gate |
| `goalflight_worktree_gc.py` | Git worktrees, pool seats, shared read-only checkouts | report | `--apply`; **`--drop-stale` acts without `--apply`** | yes, inside the retention sweep (managed checkouts only) |
| `goalflight_seat_refresh.py` | Clean, idle pool seats above a warm floor | report | `--apply` | no |
| `goalflight_seat_dedupe.py` | APFS private bytes in idle pool seats | library | n/a | yes, inside the retention sweep |
| `goalflight_seat_cow.py` | Old seat template generations | library | n/a | yes, when seats are minted (on by default) |
| `goalflight_journal_gc.py` | Per-project journal directories whose project is gone | report | `--apply` | no |
| `goalflight_reap_codedb_orphans.py` | Code-indexer stores whose source tree is gone | report | `--apply` | no |
| `goalflight_cleanup_dispatch_refs.py` | Stale or corrupt local dispatch branches | **delete** | (default); `--dry-run` to report | yes, before fleet fetches |
| `goalflight_remote_ci.py gc` | Remote-CI run bodies, run scratch, released checkouts and payloads | report | `--apply` | yes: capped passes on enqueue and on the node |
| `goalflight_remote_ci.py reap` | Leases of dead controllers (no files) | **acts** | (always) | yes, in the gate daemon |
| `goalflight_remote_ci.py cleanup-legacy-slots` | Old full-copy CI slot directories | report | `--apply` | no |
| `goalflight_reap_shims.py` / `bin/gf-reap-shims` | Orphaned ACP shim processes | report | `--exec` | yes: doctor and ACP launches reap owned orphans |
| `goalflight_listener_reap.py` | Listener processes of dead controller generations | library | n/a | report only, via doctor |
| `goalflight_process_census.py` | Orphaned MCP server processes | report | `--reap` | no |
| `goalflight_archive_move.py` | Stale entries, moved to an archive destination and verified | report | `--apply` | no |

Two read-only tools measure disk and change nothing:
`goalflight_disk_manifest.py` (whole-volume accounting) and
`goalflight_disk_forensics.py` (growth, writers, sharp-drop trap). Two more
reclaim nothing: `goalflight_trace_archive.py` copies finished traces, and
`scripts/templates/daemon-logs.newsyslog.conf` caps daemon log size. All four
are covered near the end of this page.

## goalflight_reap_dispatch_homes.py: the retention sweep

This is goal-flight's single bounded retention sweep. Despite its name, it
covers much more than worker homes.

**What it reclaims**

- **Budget pass.** Runs only while the per-dispatch artifacts total more than
  40 GB (decimal, `DISPATCH_ARTIFACT_BUDGET_BYTES`). It deletes the largest
  artifact first (scratch before other kinds on a tie, then the oldest
  `ended_at`) and stops once the total is back under budget. The artifact
  kinds:
  - `<id>.log`, `.watcher.log`, `.caffeinate.log`, `.prompt` and `.prompt.md`
    files in the dispatch directory, plus the log, tail and prompt paths a
    ledger record names;
  - per-account codex rollout transcripts and grok session directories;
  - bash-tail pidfiles.

  Per-dispatch homes `<homes>/<id>/` (`<homes>` defaults to
  `~/.goal-flight/dispatch-homes`, or `$GOALFLIGHT_CODEX_STATE_DIR/dispatch-homes`)
  count toward the total in a report, but this pass never deletes them.
- **Dispatch GC.** Removes `<dispatch>/<id>.scratch/` and gzips `<id>.tail`
  in place to `<id>.tail.gz`.
- **Codex home retention.** Deletes whole finished codex homes. Each home is
  renamed to a quarantine name, its tree is compared with the earlier
  snapshot, and only then is it removed. A mismatch renames it back.
- **Report-only stages.** Two stages only count in this release, even under
  `--delete` or `--apply`:
  - entries under `/private/tmp/claude-<uid>/` that map to exactly one
    dispatch (`legacy_would_delete`);
  - orphan grok sessions (`grok_would_archive`). No archive is written.
- **Other stages, sweep modes only:**
  - abandoned non-terminal ledger records are closed, using the
    dispatcher's own abandonment check (a report only counts them);
  - terminal ledger records older than 7 days move to `runs.d.archive`;
  - trace day buckets older than 30 days (`TRACE_RETENTION_DAYS`) are
    deleted;
  - read-only seat cleanup, then seat dedupe, then
    `goalflight_worktree_gc.py --apply` limited to managed checkouts;
  - task-store snapshots beyond the newest 2 are pruned;
  - old re-mint archives under `~/.goal-flight/remint-archive` are pruned.

**Safety rules**

- **Liveness.** Uses the worker's recorded PID plus its start token, never
  the PID alone. An artifact is inactive only when the probe says `dead` or
  `pid_reused`. `no_pid`, an indeterminate result or a probe error all keep
  it.
- **Per record.** The ledger state must be terminal, with no live resume
  child, and a valid `ended_at` at least 24 h old. The whole lineage (parents
  and children) must qualify, and a missing record disqualifies the lineage.
  Records written on another host are kept.
- **Holds.** `~/.goal-flight/cleanup-holds.txt` (one dispatch id or absolute
  path per line, `#` comments) keeps any matching artifact.
- **Before each budget delete:**
  - take a non-blocking `flock` on the dispatch's resume lock (busy → keep);
  - re-read the ledger and re-evaluate;
  - re-read pins and holds, and keep anything they name.

  Symlinked artifacts are skipped, never followed.
- **Codex home retention** requires all of:
  - a fully readable ledger and a known terminal state (`stale_*` states
    count as finished);
  - an inactive worker, and no non-terminal record using the home;
  - an age of at least 24 h of awake time (sleep does not count;
    `CODEX_HOME_RETENTION_WINDOW`), or 7 days for a home with no ledger
    record;
  - a recorded harvest decision when the dispatch chain holds unharvested
    work;
  - an owner-only (mode 0700) homes directory;
  - the resume lock held;
  - no open file and no process cwd under the home: a native libproc census,
    falling back to a user-wide `lsof`.
- **Dispatch GC, tails.** A tail is kept while it is live, of unknown state,
  resumable (judged by the resume command's own validator), pinned, or
  younger than `--tail-days` (7).
  - Pins come from `<dispatch>/.dispatch-gc-pins` (one dispatch id per line,
    `#` comments) and from commits named under `refs/keep/*` or
    `refs/goalflight/keep/*`.
  - Tails are compressed through an exclusive temp file. The source's
    identity is checked again before it is unlinked.
- **Dispatch GC, scratch.** Scratch goes once the dispatch ended at least
  `--scratch-days` (1) ago and the scratch tree has been idle for 6 h (1 h
  when free space is under 50 GB). Unharvested work keeps it. Pins and
  resumability are not consulted for scratch.
- **Orphan grok sessions** are counted only if the ledger is complete, the
  session is absent from it, idle for 7 days or more, and not open.

**Modes**

| Invocation | Effect |
| --- | --- |
| `python3 scripts/goalflight_reap_dispatch_homes.py` | Report (same as `--dry-run`) |
| `... --dry-run --json` | Report as JSON |
| `... --dry-run --final-checks` | Report, also running the process census and per-home freshness checks |
| `... --delete` | The scheduled sweep. Skipped if the last sweep was less than 1 h ago (`retention-sweep.lock` in the state dir). Dispatch GC applies only when `"dispatch_gc_enabled": true` is set in `~/.goal-flight/capacity.local.json` |
| `... --apply` | Forces the sweep now, and always applies dispatch GC |
| `... --homes-only [--delete]` | Codex home retention only. Shares the sweep's lock but skips the hourly gate; with `--delete` it keeps a resume cursor in `homes-retention-cursor.json` |

Other flags: `--homes-dir`, `--ledger-dir`, `--scratch-days N`,
`--tail-days N`, `--json`.

The main sweep has a soft 15-minute deadline. The codex home pass,
`--homes-only` and `--final-checks` run without one. When the deadline is
hit, the gate is reset so the next tick runs the sweep again.

On every drainer tick (launchd, every 60 s), `goalflight_daemon_logs.py`
starts `--delete` detached, so the hourly gate decides when the sweep actually
runs. Output goes to `dispatch-retention.log` beside the drain log.

**Exit codes**
- `0`: normal, including skipped runs, cleanup errors and deadline hits.
- `1`: the sweep could not start, or an `OSError` escaped mid-sweep (both
  print "could not start"). Also, in any mode, when codex home retention is
  incomplete, for example because one home's walk timed out.
- `2`: a negative day value, `--final-checks` with `--delete` or `--apply`,
  or an argument error.

Every sweep line reports `reclaimed=` and the per-stage counts. Watch those
numbers rather than the exit code.

**Caveats from the code**

- **Some counters never become deletions.** Legacy scratch, orphan grok
  sessions and homes in the budget pass are report-only. Their `would_*`
  figures stay non-zero run after run.
- **Pins protect tails, not scratch.** Under `--apply` or with
  `dispatch_gc_enabled`, a pinned dispatch's scratch is still removed a day
  after it ends.
- **The budget pass ignores resumability.** Over budget, it can delete the
  transcripts of terminal dispatches 24 h after they end. It does honour pins
  and holds.
- **Dry-run is not strictly read-only.** It creates and locks resume-lock
  files. It never previews worktree GC, dedupe, trace expiry or snapshot
  pruning.
- **The budget is measured in allocated bytes** (`st_blocks`), not APFS
  private bytes.

## goalflight_worktree_gc.py

Reports, and with `--apply` removes, git worktrees whose removal it can
prove safe. Every kept worktree is printed with its reason. It handles:

- ordinary worktrees from `git worktree list`;
- registered pool seats under `<repo>/worktrees/` (a seat lock file exists);
- shared read-only checkouts under `<repo>/worktrees/.goalflight-readonly/`.

**Safety rules.** Each condition returns yes, no or unknown, and anything
other than yes keeps the worktree.

- **Ordinary worktree:**
  - **merged into `--into`:** an ancestor, `git cherry` shows no `+` lines,
    or the commit is reachable from a keep ref. A detached HEAD is unknown,
    so detached worktrees are never removed.
  - **clean:**
    - no unfinished rebase, merge, cherry-pick, revert or bisect;
    - no submodule gitlinks;
    - empty `git status --porcelain --untracked-files=all`;
    - assume-unchanged and skip-worktree entries are allowed only when the
      file on disk matches the index entry (type, mode and hash). A missing
      skip-worktree path passes when sparse-checkout rules exclude it.
  - **unowned:** no ledger row ties a live or unknown worker to the path.
    - Rows are matched by realpath, descendant path or inode.
    - Liveness uses the recorded PID plus its start token. A cwd census
      covers rows whose worker is dead or terminal; apply always takes a
      fresh one.
    - An unreadable or empty ledger is unknown, so with no ledger nothing is
      removed.
    - A terminal dispatch that could still be resumed keeps its checkout for
      1 day.
  - **not current:** the path is not the toplevel of the `repo` argument.
  - **not the integration tip:** a checkout on `--into`, or at its tip, is
    never removed.
  - **archivable:** any ignored, non-cache file needs a dispatch record (a
    `worktree/<id>` or `seat/<id>` branch) to attach the archive to.
    Otherwise the worktree is kept.
- **Pool seat:** unowned; the seat lease is free (a non-blocking `flock`
  succeeds and the lock owner is dead); not current; HEAD preserved or
  pinnable; clean.
- **Read-only checkout:** clean (a checkout whose only status lines are
  deletions counts as partially populated, and clean); the checkout
  directory's own mtime is at least 1 h old; unused; not current.
- **Never removed:**
  - the main worktree;
  - unregistered directories in the read-only area (reported with their
    size, for manual review).

**Apply sequence.** Each target is re-checked just before removal:

1. List the worktrees again and take the seat lock.
2. Pin HEAD. An existing keep ref is reused. Otherwise it writes
   `refs/goalflight/keep/<dispatch-id>/head-...` or
   `refs/goalflight/keep/gc-...`, and verifies the ref.
3. Archive ignored, non-cache files into a verified `.tar.gz` under
   `$GOALFLIGHT_SEAT_ARCHIVE_DIR` (default `~/.goal-flight/seat-archive`). A
   payload over 256 MiB keeps the worktree.
4. Re-read the ledger under its lock and classify again.
5. Take a fresh cwd census.
6. Retire by quarantine:
   1. `git worktree lock --reason goalflight-retiring`;
   2. an exclusive rename to `.retiring-<name>-<uuid>` beside it (macOS
      `renameatx_np`);
   3. a cwd and open-file census on the renamed path;
   4. a check that its tree matches the pinned commit and its ignored files
      match the archive;
   5. removal of the directory and of the admin directory that names it.

   If any check fails, the checkout is renamed back and unlocked. There is no
   `git worktree remove` and no repo-wide `git worktree prune`. Seats that
   are hollow or marked unusable are removed with a plain recursive delete.

```sh
python3 scripts/goalflight_worktree_gc.py --into main             # report
python3 scripts/goalflight_worktree_gc.py --into main --apply     # remove what is proven safe
python3 scripts/goalflight_worktree_gc.py <repo> --json --deadline-s 120
python3 scripts/goalflight_worktree_gc.py <repo> --only <worktree-path> --apply
python3 scripts/goalflight_worktree_gc.py <repo> --drop-stale .git/worktrees/<name>
```

**Flags**
- `repo`: positional, default the current directory.
- `--into`: default `main`.
- `--ledger-dir`: default `$GOALFLIGHT_STATE_DIR/runs.d`.
- `--apply`.
- `--only PATH` (repeatable) and `--only-file FILE` (paths, or disk-steward
  TSV rows; blank lines and `#` comments ignored) narrow the run.
- `--deadline-s`: one deadline for the scan and all removals. Without it,
  each removal gets 30 s.
- `--json`: schema `goalflight.worktree-gc.v1`.
- `--drop-stale ITEM`: removes one stale occupancy lock, the canonical root
  occupancy lock with a proven-stale holder, or one admin directory whose
  checkout is absent. **It acts immediately and does not need `--apply`.**
- `--retire-project --dead-controller LABEL`: needs `--apply`. It refuses
  (exit 1) unless LABEL has lease history, no ACTIVE lease, every lease's PID
  and start token proven dead, no supervisor slot, and dead listener
  coverage. Seats whose every owner is terminal, belongs to LABEL and is
  proven dead are then removed. The pin is `refs/keep/<repo>-retire/<seat>`.
- `--adopt-for LABEL`: LABEL must be the project's only ACTIVE controller,
  with a live PID and start token, or the run exits 1. Without `--apply` it
  only reports `would_adopt`. With `--apply` it **removes** owner-unknown
  seats whose lock PID is dead, that have been idle for 1 day, and whose
  census is clear. Nothing is handed to the controller. It cannot be combined
  with `--retire-project`.

**Exit codes:** `0` success; `1` when worktrees cannot be listed, when any
`--apply` removal fails, on a `--drop-stale` error, or when a
`--retire-project` or `--adopt-for` precondition fails; `2` usage error,
including `--retire-project` without `--apply` or `--dead-controller`.

**Caveats**
- **A report can be wrong about removal.** Locks, the fresh census, an
  archive write failure or the untracked-file recheck can still keep a
  worktree the report called `would_remove`.
- **Merged worktrees still get pinned.** Every removal writes a keep ref,
  even for a worktree already merged into `main`. The script never deletes
  keep refs, so they pile up.
- **Locked worktrees are kept quietly.** `git worktree lock` fails on an
  already-locked worktree, so it is retained with exit 0, after the report
  said `would_remove`.
- **Unregistered read-only directories are never removed.** The module
  docstring says they are removed when clean, but the code always keeps
  them.
- **The censuses shell out to `lsof`**, and the quarantine rename needs
  macOS.

## goalflight_seat_refresh.py

Retires clean, idle writer seats in each project's pool after pinning HEAD,
while keeping a floor of free seats. Nothing runs it automatically.

**What it reclaims.** Free pool seats that have been idle for `--idle-hours`
(default 24) of awake time; sleep does not count. The longest-idle seats go
first, and at least `--warm` (default 4) free writer seats per project stay.
Loose worktrees (registered, but not pool seats) are never removed: under
`--apply` a clean one is pinned and a dirty one is written to a ledger.

**Safety rules**, in order:
- a registered worktree, not the main checkout and not an agent scratchpad
  under `/private/tmp`;
- not a read-only checkout, and the pool's seat-lock check says it is a
  seat;
- the pool action lock and the seat's registered occupancy lock, taken
  non-blocking (acting passes also take the transition fence);
- every check below:
  - a real directory, not a symlink;
  - no holder PID or holder dispatch is provably live;
  - no process cwd is under the seat, and no ledger record naming it has a
    live identity;
  - no pending codex-home resume for its dispatch chain (an unreadable queue
    blocks);
  - no cleanup hold;
  - clean: `git status --untracked-files=all` with `core.fileMode=true` is
    empty, there is no nested `.git` (walk limit 50,000 directories), no
    skip-worktree or assume-unchanged entry, and no symlink or non-regular
    file in `docs-private`.

  Unknown liveness does not block; only provably live does.
- idle: the seat has an awake-age record of at least `--idle-hours`. Ages
  accrue only while the seat stays free, persist only under `--apply`, and a
  seat with no record never retires.

**Apply sequence**, per seat:
1. Re-lock and verify again.
2. Pin HEAD to `refs/keep/seat-refresh/<seat>-<UTC stamp>` (create-only, then
   verified). If ignored `docs-private` files exist, the pin is a snapshot
   commit on top of HEAD that carries those of 50 MiB or less; larger ones
   are listed by sha256 in its message.
3. Check that HEAD did not move, then verify again.
4. Create an unusable marker `.<seat>.goalflight-unusable` beside the seat,
   and record unmerged commits in `~/.goal-flight/harvest-ledger/pins.tsv`.
5. Retire the seat with `git worktree remove --force`, then delete the
   marker. If retirement fails, the marker stays and so does the seat,
   unusable.

```sh
python3 scripts/goalflight_seat_refresh.py --project-root <repo>             # report
python3 scripts/goalflight_seat_refresh.py --project-root <repo> --apply
```

**Flags:** `--project-root` (repeatable; default the current directory),
`--idle-hours`, `--warm`, `--resumable-ok`, `--apply`.

A report prints JSON events (`survey`, `skip`, `loose-worktree`,
`would-remint`, `would-retire`) and writes nothing, though it takes the
non-blocking locks. `--apply` also:
- holds `seat-refresh-activity.lock`, keeps a scan cursor and appends to
  `seat-census.jsonl`, all under `~/.goal-flight` (or
  `$GOALFLIGHT_CODEX_STATE_DIR`);
- saves the seats' awake ages in `$GOALFLIGHT_STATE_DIR`;
- prepares the copy-on-write seat template.

There is no time budget. SIGTERM stops it cleanly, and a partly finished
survey retires nothing.

**Never touched:** the main checkout, scratchpads, read-only checkouts,
loose worktrees (only pinned or reported), dirty or held seats, branch refs,
and unregistered directories.

**Exit codes:** `0` normal, whatever was skipped; `1` when a project's
processing reports an error, a scan or state save fails, or a stop is
requested (the INCOMPLETE line goes to stdout); `2` usage error, including a
negative `--idle-hours` or `--warm`.

**Caveats from the code**
- **The re-mint path never fires.** It is meant to re-mint a seat as an APFS
  clone when the seat holds private bytes. But it reads the private size of
  the seat directory itself, not the sum over its files, so the figure is 0.
  `would-remint` never appears, and the census `private_bytes` reads 0.
- **`--resumable-ok` has no effect.** It is accepted and passed down, but
  nothing reads it.
- **`--force` discards ignored files.** Retirement saves only ignored
  `docs-private` files. Every other ignored file (caches, virtualenvs, any
  ignored data) is deleted with the seat.
- **Refs and ledger rows pile up.** Each `--apply` run mints a new keep ref
  for every clean loose worktree and appends a row for every dirty seat.
- **The first run retires nothing.** Idle ages are saved only by `--apply`,
  so with the defaults a seat retires on an `--apply` run at least 24 awake
  hours after an earlier one. The ages live in the state directory (by
  default under `/tmp`), so clearing it starts the clock again.

## goalflight_seat_dedupe.py (library)

Recovers APFS private bytes across idle pool seats. A tracked file in a seat
that owns its blocks is replaced, in place and atomically, with a clone of a
byte-identical file from the main checkout or an earlier seat. It deletes no
user files. There is no CLI and no dry run. It runs only inside the
retention sweep, under `--delete` or `--apply`, and only on macOS.

**Safety rules**
- **The seat is idle.** Both the seat allocation lock and the worktree path
  lock can be taken non-blocking.
- **No live worker.** No ledger record whose working directory is in the
  seat belongs to a worker that is not proven dead.
- **No open files.** `lsof -a -u <uid> +D <seat>` shows nothing open. Other
  users' processes are not seen.
- **The file qualifies.** It must:
  - come from the git index, at stage 0, with mode `100644` or `100755`;
  - be a regular file on the same volume, with exactly one link and no
    flags or ACLs;
  - be unmodified for 10 minutes;
  - still own private bytes.
- **The clone is checked before it replaces the file.** The staged clone
  must have 0 private bytes and matching xattrs. The destination must
  compare byte for byte and keep the same fingerprint (device, inode, size,
  mtime, ctime) through the compare, and only then is it replaced with
  `os.replace`.
- **Never touched:** untracked, ignored or symlinked files, submodules, and
  the main checkout as a destination. If any seat is on another volume, the
  whole pool is skipped.

Clones are staged in its own scratch directory,
`<pool-root>/.goalflight-dedupe-tmp`, which it clears. The result's
`bytes_shared` sums the files' logical sizes, so it overstates the bytes
actually freed. Check `df`.

## goalflight_seat_cow.py (library)

Mints new or reused pool seats by APFS-cloning a per-repo template
generation. This avoids writing a full checkout. It is on by default; turn it
off for a repo with `"seat_cow_templates": {"<repo-path>": false}` in
`~/.goal-flight/capacity.local.json`. A malformed or conflicting value also
leaves it off. See
[worktree-seat-cow-rollout.md](worktree-seat-cow-rollout.md).

It deletes only its own template cache, under
`<git-common-dir>/goalflight-seat-templates/`:
- generations other than the current one, unless their reader lock is held;
- other profiles, unless their build lock or any of their generations'
  reader locks is held;
- stale `building/` directories.

It never removes worktrees or refs. Template cleanup runs while seats are
prepared and from `goalflight_worktree_pool.py refresh-seat-cow-templates`.
After turning the feature off, the template directory stays on disk until
you remove it by hand.

## goalflight_journal_gc.py

Reports, and with `--apply` deletes, per-project journal directories whose
recorded project root no longer exists. It deletes the whole directory,
including the SQLite journal, its WAL/SHM files and its lock files. It does
not delete rows, and it does not VACUUM.

The store is `$GOALFLIGHT_JOURNAL_DIR/journals`, else
`$GOALFLIGHT_TASK_STORE_DIR/journals`, else
`${XDG_STATE_HOME:-~/.local/state}/goal-flight/journals`.

**Safety rule.** A journal is reclaimable in exactly two cases:

- **`empty`:** none of the SQLite file, WAL, SHM or write lock exists.
- **`root_gone`:** all of these hold:
  - the journal opens read-only;
  - it records exactly one absolute project root, and that root returns
    `FileNotFoundError`;
  - no ACTIVE lease has a live or undeterminable holder;
  - no dispatch attempt is `PREPARED`, `STARTING` or `RUNNING`.

Everything else is kept:
- a root under `/Volumes/`, `/net/`, `/mnt/` or `/media/`, since an unmounted
  volume is not a deleted one;
- a busy or unreadable database;
- an ambiguous root;
- a `.dev-casualty-` sidecar;
- an `orphaned` journal, whose root is gone but whose dispatches are not
  finished.

Each candidate is re-classified just before its `rmtree`.

```sh
python3 scripts/goalflight_journal_gc.py              # report
python3 scripts/goalflight_journal_gc.py --json
python3 scripts/goalflight_journal_gc.py --apply --limit 5
```

**Exit codes:** `0` normal, **including when some deletions failed** (check
`failed[]`); `1` when the store is unreadable or not a directory, or for
`--apply` with a negative `--limit`; `2` usage error. Byte counts sum
apparent sizes (`st_size`), and human-readable output shows no bytes.

The code does not check undelivered outbox or delivery rows before deleting
a `root_gone` journal.

## goalflight_reap_codedb_orphans.py

Reports, and with `--apply` deletes, code-indexer project stores under
`$CODEDB_HOME/projects` (default `~/.codedb/projects`) whose `project.txt`
names a root that no longer exists.

**Safety rule.** It deletes only when `os.stat(root)` raises
`FileNotFoundError`. It keeps a store when:
- `project.txt` is missing, unreadable or empty;
- the root is on a mount prefix (`/Volumes/`, `/net/`, `/mnt/`, `/media/`);
- the root cannot be checked for any other reason.

Each orphan is re-classified immediately before its `rmtree`.

```sh
python3 scripts/goalflight_reap_codedb_orphans.py
python3 scripts/goalflight_reap_codedb_orphans.py --apply --limit 20
```

**Flags:** `--apply`, `--json`, `--limit N` (`0` means no limit).

**Exit codes:** `0` normal, including failed deletions and a missing store;
`1` for `--apply` with a negative limit; `2` usage error. "Reclaimable"
sums apparent sizes and prints GiB labelled "GB".

**Caveat:** the root is not required to be absolute. A relative root is
checked against the current directory, so it can look missing.

## goalflight_cleanup_dispatch_refs.py

Prunes local branches under `refs/heads/claude/` that are corrupt, or that
have no remote-tracking counterpart. The fleet runs it on the remote node
before fetching. **It deletes by default.** Pass `--dry-run` to report.

**Safety rule**
- **Checked-out branches are kept.** A branch checked out in any worktree is
  never pruned. If `git worktree list` fails, the run aborts before deleting
  anything.
- **A remote counterpart keeps a valid branch.** A valid branch is kept if
  any ref under `refs/remotes/` ends in `/claude/<name>`. Only the name is
  compared, not the commit.
- **Everything else is deleted** with `git update-ref -d`, falling back to
  unlinking the loose ref file. That includes valid branches whose commits
  exist nowhere else; those commits then survive only in reflogs until git
  GC runs.

```sh
python3 scripts/goalflight_cleanup_dispatch_refs.py --repo-root <repo> --dry-run --json
python3 scripts/goalflight_cleanup_dispatch_refs.py --repo-root <repo>
```

**Exit codes:** `0`; `1` if any ref could not be deleted, or if the
protected-branch list was unavailable.

**Caveats from the code**
- If listing `refs/remotes` fails, no branch has a counterpart, so every
  valid branch that is not checked out is deleted.
- Any `rev-parse` failure is treated as "corrupt", and the branch is deleted.
- When the loose-file fallback runs while a packed copy of the ref also
  exists, the ref comes back at its packed value but is reported as deleted.

## goalflight_remote_ci.py: gc, reap, cleanup-legacy-slots

`gc` and `reap` run on every configured box, and `cleanup-legacy-slots` on
the single `--box` you name, through the node helper,
`goalflight_remote_ci_node.py`. Pass the config before the subcommand:
`--config .goal-flight/remote-ci.json`.

**`gc`** reclaims released run bodies under `<managed-root>/runs/` and
`resident-results/`, run scratch under `<managed-root>/tmp/`, released
checkouts, released run payloads and source bundles, and mirror, base and
seat-staging data (followed by `git gc`). With `--apply` it also removes
stale per-run launchd jobs. A run body is a candidate only if all of these
hold:

- its lease is `released` and the holder lock is not held;
- the result index records a finish time for it;
- no process has its cwd inside it, judged by a cwd census taken once
  before the pass and again right before each delete.

Retention for run bodies:
- Bodies younger than 24 h are never deleted.
- Past that floor, a success body goes once it is outside the newest 20
  **or** older than 7 days.
- A failure body goes once it is outside the newest 50 **or** older than
  14 days.

Run scratch goes once its directory's top-level mtime is 2 h old. Scratch of
a released lease also needs a valid result, a finish at least 6 h ago and a
free holder lock. The cwd census still applies.

Every pass is capped, including an operator's `gc --apply`:
- at most 2 deletion attempts, run bodies and run scratch together, per box
  per run (a refusal uses up an attempt);
- at most 2 GiB per class per pass;
- 120 s for the whole pass, and 45 s per step.

Besides the operator command, a capped pass runs on every enqueue, and the
node runs a bounded pass at most every 60 s, after a holder exits and on
admission passes.

```sh
python3 scripts/goalflight_remote_ci.py --config .goal-flight/remote-ci.json gc           # show
python3 scripts/goalflight_remote_ci.py --config .goal-flight/remote-ci.json gc --apply
```

**`reap`** deletes no files and has no dry run. For each lease whose
owning controller is provably dead and that has a recorded remote run, it
sends the node a cancel. That releases the lease, and the body is left for
`gc`. An owner on another host, or an owner whose identity cannot be read,
is left alone. The gate daemon runs the same reap on every poll, and each
poll also deletes stale controller queue bundles. Use `list` for a
read-only view of the same leases.

**`cleanup-legacy-slots --box <id> [--apply]`** removes a repo's old
full-copy `slots/` directory, but only when no unreleased lease points into
it.

**Never touched:** `keep/`, `quarantine/`, `results/`, admission tokens,
the result index and the audit log. The controller's receipts are never
touched either.

**Exit codes:** `0`; `2` for a config or transport error, or a usage error.
- `gc` reports each box's error separately, prints the full report, and
  exits 2.
- For `reap` and `cleanup-legacy-slots`, one box failing fails the whole
  command and nothing is printed to stdout. With `reap`, the boxes after the
  failing one are not reaped.

**Caveat:** a directory you park by hand under `<managed-root>/tmp/` is
deleted 2 h after its top-level mtime, unless some process has its cwd
inside it.

## Process reapers

These free processes and terminals, not bytes.

**`goalflight_reap_shims.py`** (wrapper: `bin/gf-reap-shims`) targets
orphaned ACP shim processes. Without flags it reports every orphan, and
labels which ones goal-flight owns. With `--exec`, it signals the process
group of each shim that meets all of these:

- its parent is PID 1;
- the ledger does not track it;
- it is older than 600 s;
- its environment carries goal-flight's shim-owner marker (shims an editor
  launched never do);
- its start identity is unchanged since listing.

The same owned-orphan reap also runs on its own: from doctor, on every ACP
launch, and at ACP pool startup. Set `GOALFLIGHT_NO_SHIM_REAP=1` to disable
it. Flags: `--exec`, `--json`. Exit code: `0`.

```sh
bin/gf-reap-shims --json
bin/gf-reap-shims --exec
```

**`goalflight_listener_reap.py`** is a library with no CLI. It targets
listener processes for this project whose lease nonce belongs to a
controller generation that no longer exists.

- Doctor calls `orphaned_listeners()` to report them.
- The kill function, `reap_orphaned_listeners()`, has no production caller
  in this tree, although the module docstring says controller startup calls
  it.
- It refuses entirely when the process table, a nonce or the lease records
  cannot be read.
- It never signals the caller's own generation.
- Before each SIGTERM it re-checks the process's start token.

**`goalflight_process_census.py`** classifies local worker and MCP server
processes. Without flags it prints counts per class and the orphan PIDs.
With `--reap`, it sends SIGTERM to each MCP server orphan, after checking
that its recorded start token still matches. An orphan must have all of
these:

- an executable matching a registered interpreter;
- an exact registered entrypoint as `argv[1]`;
- a verified ancestry chain to PID 1, with only the registered launcher for
  that server among its ancestors.

The registrations are read from the standard Codex, Claude, Cursor and
OpenCode MCP config files, in the home directory and the current directory.
Dispatch workers and their descendants are never orphans. When the worker
census is incomplete, or ancestry cannot be verified, the process is
classed unknown and left alone. Exit codes: `0`, with any census
uncertainty listed on stderr; `1` when the process table cannot be read.
Nothing runs it automatically.

## goalflight_archive_move.py: copy, verify, remove

Moves stale entries (files or directories) to an archive destination, and
removes each source only after both sides verify. It is a dry run unless you
pass `--apply`.

**What it moves.** Entries come from `--glob` (repeatable) or `--list` (a
file of absolute paths), under `--src-root`. An entry is stale when its
newest file or directory is older than `--min-age-hours` (default 24).
`--files-age` ignores directory mtimes, which move when something inside is
removed. If the age check hits any stat or listing error, the entry counts
as too new (SKIP_FRESH) and its source stays. Each stale entry is copied
with `rsync -a` to `<dest>/<path relative to --src-root>`.

**Safety rule.** The source is removed only when all of these hold:
- every regular file hashes to the same sha256 on both sides; symlinks
  compare by link text, and directories by presence;
- the destination holds exactly the source's items, or, with
  `--superset-ok`, at least all of them;
- a fresh snapshot of the source (hash, size and mtime of every item), taken
  right before removal, equals the first one.

Other guards:
- **The source root** must be strictly above its entries. It is refused (exit
  2) when it is not a directory or is a shared parent (the same list and
  identity check as `goalflight_disk_manifest.py`, below).
- **The destination must not overlap the source.** Paths are compared by file
  identity (device and inode), not by name, so neither a symlink nor a
  difference in letter case (APFS is case-insensitive) can hide an overlap.
  A destination that does not exist yet is judged by its nearest existing
  parent, so a new sibling folder is not an overlap.
  - A local destination root that equals, contains or sits inside the source
    root is refused (exit 2) before any job runs.
  - A `host:path` destination is checked the same way when it turns out to be
    this machine (the remote `hostname` output equals the local one): the
    same identity check runs locally on the path, and an overlapping entry is
    ERROR_DEST. If either hostname cannot be read, every entry is
    ERROR_DEST.
  - Per entry, a target that equals, contains or sits inside the entry itself
    (for example through a symlinked destination) is ERROR_DEST.
- **Symlinks are never followed.** An entry that is itself a symlink is
  skipped; links inside an entry are copied and compared as links.
- **Special files.** An entry that is, or contains, a socket, FIFO or device
  node is skipped (SKIP_SPECIAL). Nothing is copied, and no flag overrides
  this.
- **Extended attributes.** Verification covers file content and symlink
  targets only. Modes are copied by `rsync -a` but not verified; xattrs,
  ACLs and hardlinks are neither verified nor carried. So an entry holding
  any file with an extended attribute is skipped (SKIP_XATTRS) unless
  `--allow-xattr-loss` accepts losing them. The system-added
  `com.apple.provenance`, `com.apple.quarantine` and
  `com.apple.lastuseddate#PS` attributes are exempt (`HARMLESS_XATTRS`).
- **No merging by default.** If the destination entry exists, the copy goes
  to a fresh `<name>.1`, `<name>.2` sibling. With `--superset-ok` it merges
  instead. It first hashes the existing destination entry: if any file
  differs from its source twin, the entry is MISMATCH and nothing is copied.
  The copy then runs with `--ignore-existing`, so no destination file is
  overwritten.
- **Removal is by literal path**, after the list is resolved. Entries
  outside the root, named in `--skip-file`, or missing are skipped.

The destination is a local path, or `host:path` over ssh (`--ssh`, default
`ssh -o BatchMode=yes`; the far side needs `python3` to hash). A value is
read as `host:path` only when the text before the first `:` has no `/` and
the value does not start with `.`, `/` or `~`. `--dest-local` forces the
local reading. The path after `host:` must be absolute; a relative one
(`host:rel`, `host:./rel`, `host:~/x`) is refused (exit 2), because ssh
resolves it against the remote home and the overlap check could not see
it.

```sh
python3 scripts/goalflight_archive_move.py --src-root <dir> --glob '<dir>/*' --dest <archive-volume>/<dir-name>              # report
python3 scripts/goalflight_archive_move.py --src-root <dir> --list <paths.txt> --dest host:/abs/archive/path --apply
python3 scripts/goalflight_archive_move.py --config <jobs.json> --job <name> --apply
```

A `--config` file holds top-level job defaults plus a `jobs` list, using the
flag names with underscores (`src_root`, `dest`, `glob`, `list`,
`min_age_hours` and so on). Precedence is: an explicit command-line flag,
then a key set inside the `jobs` entry, then the top-level default. An
unreadable `list` or `skip_file` is a clean error (exit 2), checked for every
job before any job runs.
Each job writes one TSV line per entry (verdict, item count, bytes, source,
destination) to `<log-dir>/<UTC stamp>-<job>.tsv` (`<UTC stamp>-<job>.N.tsv`
when a run in the same second already wrote that name). The log directory
defaults to `$GOALFLIGHT_STATE_DIR/archive-move-logs`, or
`~/.goal-flight/archive-move-logs` when that variable is unset. The verdicts
are `MOVED`, `WOULD_MOVE`, `MISMATCH`, `CHANGED` (copy verified but the
source changed, so it is kept), `GONE`, `SKIP_FRESH`, `SKIP_SYMLINK`,
`SKIP_OUTSIDE`, `SKIP_EXCLUDED`, `SKIP_MISSING`, `SKIP_XATTRS`,
`SKIP_SPECIAL`, `ERROR_RSYNC` and `ERROR_DEST`.

**Never touched:** fresh entries, entries whose age cannot be read,
symlinked entries, entries holding special files, anything outside
`--src-root`, and a destination file that differs from its source. A failed
or partial verification leaves the source in place, and the copy stays at
the destination for you to inspect.

**Exit codes:** `0` all good; `1` any MISMATCH or ERROR (including
ERROR_DEST from an overlapping same-machine destination); `2` usage error,
unreadable config, no matching `--job`, a job missing `src_root`, `dest` or
a `glob`/`list`, a refused source root, a local destination that overlaps
the source root, or an unreadable `--list` or `--skip-file`. All of the
exit-2 checks run for every job before any job runs.

**Caveats**
- A dry run copies and removes nothing, but it still writes its TSV log.
  The overlap, special-file and extended-attribute checks run in a dry run
  too.
- **ACLs and hard links are lost.** Hard links are not detected, and on
  macOS neither are ACLs (they are not listed as extended attributes). Such
  an entry is moved anyway: its ACLs are dropped and each hard link arrives
  as a separate file.
- The only test is age. It does not check worker liveness, dispatch state,
  open files or holds, so exclude live work from the `--list` (or with
  `--skip-file`) yourself.
- The "freed" figure sums file sizes (`st_size`), not blocks freed. Clones
  and hardlinks free less. Check `df`.

## Read-only disk measurement

These two tools never remove, move or modify anything they scan. Both are
standard library only, and both report clone-aware figures only on
macOS/APFS.

### goalflight_disk_manifest.py

A whole-volume manifest that counts every allocated APFS block exactly once,
so its per-path figures add up to the space actually used.

**How it counts.** `du` sums allocated size per file, so a block shared by
clones is counted once per clone. A sum of private sizes counts shared
blocks nowhere. The manifest reads each file's private size, clone id and
clone reference count, groups clones by id, and splits each group's shared
bytes evenly between the members it found. A path's figure is its private
bytes plus its share of each clone group. The script's docstring carries the
derivation, the unit check and the limiting cases.

- Hardlinks are counted once per inode within one walker.
- Bytes still shared by a file that was cloned and then partly rewritten,
  whose origin is outside the walk, are reported as `partial_shared`, an
  upper bound on the error.
- It never follows symlinks, never crosses into another filesystem unless
  `--cross-volumes`, never reads file data, and asks the OS not to download
  cloud placeholder files. It runs at low CPU and disk priority.
- Off macOS, the clone fields say "unsupported on this platform" and figures
  fall back to allocated size.
- Apart from the output files you name (`--out`, `--json-out`), it writes
  only to `--tmp-dir` (default: the system temp dir):
  - one temporary probe file, deleted at once, which tests whether clone
    accounting works;
  - per-task spill files of clone-group members, in a fresh `gf-manifest-*`
    directory, deleted after the merge.

  The temp dir in use (`--tmp-dir`, or the system temp dir, which honors
  `TMPDIR`) must be outside every scanned root; one inside a root is
  refused (exit 2) before the walk. If the directory is on a different filesystem from any root,
  `clone_accounting` reads `unknown` and the report says so.
- **Shared parents are refused.** Each `--root` is refused (exit 2) before
  any walk when it is `/`, a mount point, `/Volumes`, `/System/Volumes/Data`, `/private`,
  `/private/var`, the home directory or any ancestor of it (such as
  `/Users`), `/tmp`, `/private/tmp`, `/var/folders`, `/private/var/folders`,
  or the user temp dir or any ancestor of it, unless `--allow-broad-root`.
  Roots are matched by file identity, so a symlink to one of these or a
  different letter case (`/users`) is refused too. A mount point is any root
  whose device differs from its parent's. Children such as `~/Repos` are
  allowed. A whole-volume run needs `--allow-broad-root`.

**Subcommands**
- `measure --root DIR [--root DIR ...]`: walks the roots and writes JSON to
  `--out` (default stdout). `--split` walks each child of every root as a
  separate task, giving per-child rows and more parallelism. Each row
  carries `alloc` (allocated bytes), `priv` (private bytes) and `unique`
  (private bytes plus the row's share of clone groups). `--jobs N`
  (default 4) sets the worker processes, and `--tmp-dir` sets where the
  probe file and the clone-group spill files go. Put it on the same
  filesystem as the roots, but outside them. `--cross-volumes` and
  `--allow-broad-root` are described above.
- `render <manifest.json> --out <file.md>`: renders Markdown with
  filesystem totals (used, measured, not attributed, free), a by-category
  table, the du-vs-private-vs-real reconciliation, and the largest paths
  (`--top`, default 40). `--categories rules.json` holds first-match-wins
  rules with a `name` and either a `prefix` or a `regex`; without it, paths
  are grouped by the root they were found under.
- `run`: `measure` then `render`. The JSON is kept beside the Markdown unless
  `--json-out` is given.

```sh
python3 scripts/goalflight_disk_manifest.py run --root <root> --root <root> --split --out <manifest.md>
python3 scripts/goalflight_disk_manifest.py render <manifest.json> --categories <rules.json> --out <manifest.md>
```

"Not attributed" is used space minus measured space: unreadable folders,
filesystem metadata, other volumes in the same APFS container, and anything
outside the roots. Watch it over time.

**Exit codes:** `0`; `2` for an argument error, a refused root or
`--tmp-dir`, an unreadable or unwritable file, a category rule without a
name or without exactly one of `prefix` and `regex`, or a `regex` that does
not compile (the error names the rule; `run` checks the rules before it
starts walking). A root that is missing, not a directory, a symlink or
unreadable is listed in the output (`unreadable_roots`), not fatal.

### goalflight_disk_forensics.py

Finds where free space is going, and which process is writing it.

- **`growth --root DIR [--root DIR ...]`** takes two passes `--interval`
  seconds apart (default 60) and reports, per path group (the root plus
  `--depth` components, default 2), the change in APFS private bytes and in
  allocated bytes. Rank by private: a re-cloned checkout reads near 0 private
  but large allocated. Removing one of two clones shows as private growth on
  the survivor although free space did not change. The second pass re-reads
  private bytes only for new or changed files. `--top` (default 12) limits
  the rows. Memory grows with the number of files under the roots: both
  passes keep one entry per file path for the whole run, so name bounded
  roots.
- **`writers`** samples each process's cumulative disk bytes written
  (libproc rusage) every `--sample-every` seconds (default 2) for
  `--duration` seconds (default 30). Each process's writes are credited to
  its nearest ancestor that is not a shell or launcher wrapper
  (`--shell-names`), so a script's writes land on the program that ran it.
  `--top` (default 8) limits the rows. Processes that start and exit between
  samples are missed. Processes whose usage the OS will not report to you
  (usually other users') are left out.
- **`trap --out-dir DIR`** samples free space of `--path` (default `/`)
  every `--interval` seconds (default 15). It fires when free space fell by
  `--drop-gib` (default 1.5) within `--window` seconds (default 60), or is
  below `--floor-gib` (default 5; 0 disables). On each firing it writes one
  file to `--out-dir`:
  - the free-space change;
  - processes started in the last 2 minutes, with PID, parent and command
    line (cut at 200 characters);
  - the top writers over `--writer-window` seconds (default 5);
  - files of at least `--min-size-mb` (default 200) modified in the last
    `--recent-min` minutes (default 3), under the explicit `--root`
    directories only.

  It runs until interrupted or `--max-events`. Snapshot files are created
  with mode 0600, and a new `--out-dir` with mode 0700 (an existing one keeps
  its mode). Captured command lines, here and in `writers`, are redacted:
  values after flags such as `--token`, `--password`, `--key` or
  `--secret`, `NAME=value` pairs whose name contains key, token, secret,
  password or credential, and bearer tokens become `<redacted>`.

Scan roots (`growth --root` and `trap --root`) are never implicit. A root
that is not a directory is refused, and so is a shared parent, matched by
file identity (the full list is under `goalflight_disk_manifest.py`
above). `--allow-broad-root` lifts this. Children such as `~/Repos` are
allowed. This is the same guard the manifest uses. `trap --path` is not a
scan root: it is only read with `statvfs`, so the default `/` is fine.
Every subcommand takes `--json`.

```sh
python3 scripts/goalflight_disk_forensics.py growth --root <scratch-parent> --interval 120 --depth 2
python3 scripts/goalflight_disk_forensics.py writers --duration 30
python3 scripts/goalflight_disk_forensics.py trap --out-dir <trap-dir> --root <scratch-parent> --drop-gib 1.5 --floor-gib <floor>
```

**Exit codes:** `0`, including when a macOS-only facility is unsupported
(the output says so); `2` for a refused or missing root, or an argument
error; `1` with a Python traceback for any other error, such as an
`--out-dir` that cannot be created.

**Caveat:** redaction matches common patterns only. A secret passed as a
bare positional argument, or under an unusual flag name, still lands in the
snapshot, so keep the output directory private.

## Related tools that reclaim nothing

**`goalflight_trace_archive.py`** copies a capped, credential-redacted
sample of each finished dispatch's tail into
`<project>/docs-private/traces/<date>/<id>/`. It keeps only runs that have a
worker marker or a findings path. It copies `status.json` as is, without
redaction, and only when it is 256 KiB or smaller. The script deletes
nothing: the retention sweep expires those buckets after 30 days and expires
source tails through dispatch GC. The ledger's finish command runs it on
best effort, ignoring its errors.
- Flags: `--project-root`, `--source-dir` (required), `--dispatch-id`
  (repeatable), `--apply`, `--json`.
- Exit codes: `64` without `--source-dir`, `0` otherwise.

**Daemon log rotation.** On every drainer tick (macOS),
`goalflight_daemon_logs.py` runs `newsyslog` with
`scripts/templates/daemon-logs.newsyslog.conf`. Each log rotates at 16 MiB
and keeps two archives. The logs rotated are the drain log,
`dispatch-retention.log` and a fixed list of daemon logs under
`~/.goal-flight`. The config is used in place. It is not installed into
`/etc`. The same tick starts the retention sweep (`--delete`) in the
background and refreshes the access times of state files.

## Where the tools overlap

- **One sweep runs three of these tools.** The retention sweep cleans
  up read-only seats, runs seat dedupe, and then runs
  `goalflight_worktree_gc.py --apply` on managed seats and read-only
  checkouts. You rarely need to run worktree GC by hand, except for ordinary
  worktrees, which the sweep skips.
- **Two worktree-removal paths, with different predicates:**
  - worktree GC knows leases and the ledger, but not private bytes;
  - seat refresh retires idle pool seats above a warm floor.

  For goal-flight-managed seats, trust worktree GC. Run by hand, it also
  removes ordinary worktrees that are merged, clean and unowned. For other
  hand-made worktrees, follow the manual steps in
  [disk-stewardship.md](disk-stewardship.md#the-hourly-check).
- **Different ways of saving work before removal.**
  - Worktree GC pins `refs/goalflight/keep/...` and tars ignored files.
  - `--retire-project` and `--adopt-for` pin `refs/keep/<repo>-retire/...`.
  - Seat refresh pins `refs/keep/seat-refresh/...`.
  - Dispatch GC treats keep refs and a pin file as holds for tails. The
    budget pass honours the same pins.
- **Byte figures are not comparable across tools:**
  - private bytes: forensics `growth`, and the manifest's per-path `priv`;
  - private bytes plus a fair share of clone groups: the manifest's
    `unique` and its rendered figures;
  - allocated bytes: the retention sweep;
  - apparent bytes: journal GC, the indexer reaper, the archive mover;
  - logical file sizes: seat dedupe.

  Reconcile them all against `df`.
- **Similar code in several places.** `getattrlist` private-size code
  appears in seat dedupe and the manifest; forensics reuses the manifest's.
  The open-file scanners differ: a libproc census with an `lsof` fallback in
  the retention sweep, `lsof` in worktree GC, and `lsof +D` in seat dedupe.
  A fix to one scanner does not reach the others.
