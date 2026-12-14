# Disk stewardship for a coding-agent fleet

A fleet that runs dozens of coding-agent workers writes a lot of disk. Every
worker gets a checkout, a scratch directory, a session log and a transcript,
and CI runs and simulations add their own output. Cleanup only on request
cannot keep up with that. This guide describes a **disk steward**: one agent
session (or one person) whose job is to keep every machine's disk from
filling, without touching anyone's live work.

The shipped reclaim scripts are documented in
[cleanup-tools.md](cleanup-tools.md). This page covers how to run them, and
what to do when they are not enough.

## North star

1. **Protect running work first.** Running out of disk is bad. Killing a live
   worker, CI run or simulation to free space is worse. Every rule below
   gives way to this one.
2. **Keep headroom without attention.** Give each machine a free-space target,
   for example enough for a day of peak growth plus a margin. Free space below
   the target means something is growing or a reaper is broken, so find out
   which. Alert bands are tripwires to investigate when crossed. Don't let
   free space slide down from one band to the next.
3. **Measure real bytes, not `du`.** On APFS, `du` over-counts clones and
   hardlinks. Size every request and every result by the change in `df`, and
   size checkouts by their private bytes (next section).
4. **Every reaper provably reclaims.** Judge a reaper by the bytes it frees,
   not by its exit code. A reaper that reports 0 bytes reclaimed run after run
   is broken until proven otherwise. Investigate a non-zero exit or an
   incomplete scan the first time you see it.
5. **Nothing accumulates forever.** Every kind of artifact has an end state:
   deleted, or moved to an archive volume and verified there. Loose work goes
   back to its owner to integrate, finish or delete.
6. **Compute machines are not storage.** Choose one archive volume as the only
   offload destination.
7. **Fix the source.** When the same kind of clutter keeps coming back, fix
   it where it is created. Typical fixes: a per-run test temp directory, CI
   staged from tracked files only, seats made as clones rather than full
   copies.

## Measuring correctly on APFS

`df` and `diskutil apfs list` are the truth. Every other number is an
estimate that has to be reconciled against them.

**One container, one free pool.** The volumes in an APFS container (Data,
Preboot, VM, Update, local snapshots) all draw on the same free space. Moving
data from one volume to another in the same container frees nothing. Staged
OS updates and local snapshots (`tmutil listlocalsnapshots /`) hold blocks
that appear in no user folder.

**Clones: private bytes vs allocated bytes.** `cp -c` and `clonefile(2)` make
a copy that shares its data blocks with the source until one side is
rewritten. Suppose A is a file of size S, B is a clone of it, and k bytes of B
have since been rewritten:

- Allocated size (`st_blocks × 512`, which is what `du` sums) is S for each
  file, so `du` reports 2S.
- Physically the pair uses S + k: S − k bytes still shared, plus the k
  original bytes only A still references, plus B's k rewritten bytes. So A's
  private size is k and B's private size is k.
- Removing B frees only B's private bytes, k. The shared blocks stay, because
  A still references them.
- After that A owns all S bytes, so its private size jumps from k to S
  while free space grew by only k. Expect this when you watch private-byte
  growth over time: a big private-byte jump on an old file is often the
  survivor of a removed clone.
- Sanity check: with k = 0, each file has private size 0, removing either
  file frees nothing, and removing both frees S. With k = S, the files share
  nothing, each is fully private (S), and removing B frees S.

The per-file private size comes from `getattrlist(2)` with
`ATTR_CMNEXT_PRIVATESIZE`. Summed over a checkout, it is what removing that
checkout frees today. `goalflight_disk_manifest.py measure` records that sum
as the `priv` field of each row in its JSON. With `--split`, every child of
the root gets its own row:

```sh
python3 scripts/goalflight_disk_manifest.py measure --root <checkout-parent> --split --out <checkouts.json>
```

A checkout whose `priv` is close to its `alloc` is a full copy. One whose
`priv` is near 0 is a clone. A checkout nested inside another is counted in
the outer row as well.

**Hardlinks.** A file with several links frees nothing when one link is
removed. `du` counts a hardlinked inode once within one walk, but separate
walks count it once each. The manifest also counts a hardlinked inode once
per walk, in full, so its `priv` overstates what removing one of the links
frees. When you sum private bytes yourself, count a file with
`st_nlink > 1` as freeing nothing unless every link is inside what you
remove.

**Online-only cloud placeholders.** A sync client's online-only file has a
logical size (`st_size`) but no local blocks. A tool that sums `st_size`
over-counts these files. Removing a downloaded copy can also delete the file
upstream. Local copies of cloud-synced folders belong to the owner, not the
steward.

**Purgeable space.** Finder and some system dialogs count purgeable space
(caches and snapshots the OS may drop) as available. `df` reports blocks
that are actually free. Make decisions from `df`, and say which number you
quote.

**Folders an agent cannot see.** macOS privacy protection (TCC) hides Mail,
Messages, browser data, the Photos library, other apps' containers and,
depending on grants, Desktop, Documents, Downloads and cloud-storage folders.
A process without Full Disk Access gets permission errors or silently skips
these, so its walk under-counts. Keep an "unattributed" figure (space in use
minus space measured) and watch it. Growth there means shared blocks or an
area you cannot see. Do not grant extra access just to make the numbers add
up. That is the owner's decision.

**Whole-disk accounting.** `goalflight_disk_manifest.py` walks named roots
and attributes every allocated block to exactly one path: private bytes plus
an even share of each clone group's shared blocks. Its figures add up, and
its "not attributed" column is the unattributed figure above:

```sh
python3 scripts/goalflight_disk_manifest.py run --root <root> --root <root> --split --out <manifest.md>
```

**Habits.**
- Record the far end's `hostname` next to every remote number.
- Run heavy walks under `nice -n 19`, in the background.
- Read your own command's output carefully. Columns from a trailing command
  can be misread as results.
- Reconcile now and then. Compare the change in free space with the bytes the
  reapers report freeing. A large mismatch means something unmeasured is
  growing. Each tool sums a different kind of byte (see
  [Where the tools overlap](cleanup-tools.md#where-the-tools-overlap)), so
  reconcile against `df`.

## Operating cadence

| Cadence | Check |
| --- | --- |
| Every 5–30 min | Free-space watch on every machine. Sharp-drop trap (see [Finding a fast writer](#finding-a-fast-writer)). CI trash passes where CI runs. |
| Hourly | The hourly check below (steps A, C and D). |
| Every 6 hours | Copy-on-write and loose-checkout audit (step B). Not hourly, which is too heavy, and not daily, which is too slow. |
| Daily | A full disk manifest that counts every block once (`goalflight_disk_manifest.py run`). Moving finished worker homes and sessions to the archive volume. Archive volume capacity. |
| Weekly | Transcripts untouched for 30 days moved to the archive volume. Keep-list review: ask each owner whether its KEEPs are still live. |

### The hourly check

**A. Reaper health (log parsing only).** Read the cleanup routine's logs. Do
not run the reapers from this step. For each flag:

- **Stalled reaper** (zero bytes reclaimed for many runs, or no progress):
  - Find the cause in the routine's per-step logs and tell the reaper's owner
    once.
  - Don't re-send a report that was already acknowledged.
  - Later, check that the promised fix was deployed and that the next run
    actually reclaimed bytes.
- **Routine overlong or overdue:** read the tail of the routine's log.
- **Audit stale** (last finished more than 12 h ago) **or overrunning**
  (running for 6 h or more): investigate.

**B. Copy-on-write and loose-checkout audit (every 6 hours).**

Start an audit only if the newest one is at least 6 h old and none is
running. Measure the private bytes of every checkout under the worktree and
scratch parents (see [Measuring correctly on APFS](#measuring-correctly-on-apfs)).
Then act on checkouts with at least 1 GiB of private bytes:

- **goal-flight pool seats and read-only checkouts:** the retention sweep
  already runs `goalflight_worktree_gc.py` on them. For idle seats above the
  warm floor, run `goalflight_seat_refresh.py`.
- **Hand-made worktrees that are merged and clean:** the sweep skips
  ordinary worktrees, so run `goalflight_worktree_gc.py` on the repo by hand.
  It removes only worktrees it can prove merged, clean and unowned, and pins
  HEAD first. It keeps detached and unmerged worktrees, and with no readable
  dispatch ledger it removes nothing. It reports unless given `--apply`:

  ```sh
  python3 scripts/goalflight_worktree_gc.py ~/Repos/<project> --into main
  python3 scripts/goalflight_worktree_gc.py ~/Repos/<project> --only <worktree-path> --apply
  ```
- **Other clean, idle worktrees,** by hand, one at a time:
  1. Pin HEAD under a keep ref. A create-only update fails if the ref already
     exists: `git -C <worktree> update-ref refs/goalflight/keep/<name> HEAD ""`.
  2. Check that it is clean, ignored files included:
     `git -C <worktree> status --porcelain --ignored --untracked-files=all`
     shows nothing, or only regenerable caches.
  3. Check that it is unlocked: its entry in `git worktree list --porcelain`
     has no `locked` line.
  4. Check that nothing has it open: no live worker or dispatch uses it, and
     no process has its working directory or an open file under it.
  5. Run `git worktree remove <worktree>` without `--force`.

  Without `--force`, `git worktree remove` refuses tracked changes and
  untracked files, but it still deletes gitignored files. That is why step 2
  includes `--ignored`. Copy any ignored data that is not a cache to the
  archive volume and verify it before you remove the worktree.
- **A directory that is not a git checkout:** copy it to the archive volume,
  verify the copy, then remove the original (see
  [Copy, verify, remove](#approval-rules)).

Remove checkouts yourself only when the owner has given a standing approval
for that class (for example, unused clean worktrees). Without one, and for
any checkout with uncommitted work, send one terse line to the owning
controller, with the path and size.

**C. Below the free-space target:**

1. Rank growth by private bytes over explicit roots (see
   [Finding a fast writer](#finding-a-fast-writer)).
2. Run the steward's own reapers:
   - dead worker scratch idle for 4 h or more (a steward policy, stricter than
     the built-in sweep, which removes scratch only once the dispatch ended a
     day ago and the scratch has been idle 6 h, or 1 h when free space is
     under 50 GB): copy, verify, remove;
   - finished workers' session logs moved to the archive volume, skipping any
     dispatch that is not terminal;
   - transcripts older than 30 days moved to the archive volume.

**D. Confirm and record.**
- Confirm that the steward reapers ran: their logs show a completed run and a
  byte count.
- Append a one-line result to the steward's handoff notes.
- Report to the owner only if something changed or is newly broken.

Keep the steward's live state in a single handoff file: holds, in-flight
moves and the hourly result lines. The file survives a session restart. A
conversation does not.

## Finding a fast writer

When a machine loses more than about 1 GiB a minute, find the writer before
you clean anything. Three techniques find it, and none of them deletes
anything. `goalflight_disk_forensics.py` ships all three as subcommands; see
[cleanup-tools.md](cleanup-tools.md#goalflight_disk_forensicspy).

**Per-process write ranking.** On macOS, `proc_pid_rusage(2)` reports each
process's cumulative bytes written (`ri_diskio_byteswritten`). It works for
your own processes without root. Take two snapshots a few seconds apart,
subtract, and rank. Flag processes that appear only in the second snapshot:
they are new. The `writers` subcommand samples over a window and credits
each process's writes to its nearest ancestor that is not a shell:

```sh
python3 scripts/goalflight_disk_forensics.py writers --duration 30
```

**Sharp-drop trap.** Run a watcher that samples free space every 15 s or so.
When a sample drops more than a threshold (for example 1.5 GiB), or free space
falls under a hard floor, it records these to a file:

- every process started in the last couple of minutes, with its parent and
  command line;
- the top writers over a short window;
- large files written in the last few minutes under the scratch roots you
  name.

Short-lived writers exit before a person looks, and this record is how you
still identify them. The shipped trap writes each record with mode 0600 and
redacts common secret patterns in command lines, but a secret passed as a
plain argument still gets through, so keep the records private.

```sh
python3 scripts/goalflight_disk_forensics.py trap --out-dir <trap-dir> --root <scratch-parent> --drop-gib 1.5 --floor-gib <floor>
```

**Growth ranking by private bytes.** Name your roots explicitly: scratch
parents, CI job dirs, worktree parents, and named children of the temp
dirs. The temp dirs themselves are shared parents, and the tool refuses
them (see [Safe commands on shared parent directories](#safe-commands-on-shared-parent-directories)).
Measure private bytes per child, compare with the previous sample, and rank
by the change.
Allocated-size deltas overstate growth in clone-based checkouts. Re-cloning
thousands of files shows as hundreds of MB "allocated" but close to 0 private
bytes.

```sh
python3 scripts/goalflight_disk_forensics.py growth --root <scratch-parent> --root <worktree-parent> --interval 120 --depth 2
```

**Map the writer to its owner.** Trace each process through its working
directory to the repository and from there to the controller:

- the repository's remote: `git -C <dir> config --get remote.origin.url`;
- a linked worktree's parent: the `gitdir:` line in `<dir>/.git`;
- the process's temp dir: its environment, read with `ps eww -o command= -p <pid>`
  (your own processes only). That prints the whole environment, which can
  hold credentials: extract only the temp-dir variable and never log the rest.

Then ask the owning controller to stop the run and release the folder, and
tell the owner at the same time. Do not kill it yourself.

**Usual suspects:**
- test runners with no per-run temp directory, filling the shared user temp
  dir (pytest's `garbage-*` rotation trash can grow by gigabytes in minutes);
- CI jobs that copy a gitignored private workspace in full;
- workers that make full repo clones in scratch to compare a baseline;
- seats made as full copies instead of clones;
- build bundles and simulation output;
- OS update staging;
- memory pressure spilling into swap files: indexers and file-event daemons
  can do this.

## Levers, from routine to last resort

| # | Lever | Authority |
| --- | --- | --- |
| 1 | CI trash and released run scratch more than a few minutes old | standing |
| 2 | Dead worker scratch idle 4 h or more: copy to the archive volume, verify, remove | standing |
| 3 | Finished workers' homes and session logs to the archive volume (skip non-terminal dispatches) | standing |
| 4 | Transcripts older than 30 days to the archive volume | standing |
| 5 | Unused clean worktrees: pin HEAD, then remove | standing |
| 6 | Loose uncommitted work, after the notice period (below) | standing, per your written plan |
| 7 | Re-mint full-copy or drifted seats as clones | owner of the seat confirms it is free |
| 8 | Simulation and run output to the archive volume | owner's retention rule; binaries, builds and source are copy-only |
| 9 | Files an owning controller lists for removal | per list |
| 10 | Regenerable caches (package managers, model weights, test caches) | only below the machine's floor, once the levers above are spent; check open files first and report afterwards |
| 11 | Runaway test temp | the owning controller stops the run and releases the folder |
| 12 | Memory bloat spilling to swap | diagnose; restarting processes needs the owner |
| 13 | Trash, Downloads, Documents, cloud-storage local copies, Applications, OS update staging, other teams' data | owner only |

Shipped tools for these levers (each reports unless given `--apply`):

- levers 2, 3, 4 and 8, the archive moves:
  `python3 scripts/goalflight_archive_move.py --src-root <dir> --list <paths.txt> --dest <archive-volume>/<dir-name>`;
- lever 5, unused clean worktrees: `goalflight_worktree_gc.py` for
  goal-flight seats and merged hand-made worktrees, and the manual steps in
  [step B](#the-hourly-check) for the rest.

The archive mover judges entries by age only. It does not know which worker
is dead, which dispatch is terminal, or what is open, so build its `--list`
from those checks first. With `--apply` it always removes a verified source,
so leave copy-only items (binaries, builds, source trees) out of the list.

A drifted clone is a clone whose private bytes have grown past a threshold.
A typical threshold is more than 2 GiB, or more than 25% of the clone's size.
Re-mint a drifted clone fresh when it is idle.

### Loose work: the owner decides

The steward never decides whether a controller's work matters. The
controller does.

1. **Notice.** Each controller gets one list of its idle worktrees that hold
   uncommitted work: path, files, size and idle time. It can integrate,
   finish or delete each one, or reply KEEP if it is live tooling that only
   looks idle.
2. **Reminder** after 24 hours.
3. **Save and remove** after 48 hours with no action:
   1. Pin the whole working tree, untracked files included, under a keep ref.
      A bare `git stash create` leaves untracked files out.
   2. Send the controller a patch.
   3. Copy ignored files that are not caches to the archive volume and verify
      the copy.
   4. Remove the worktree.
4. **Hold for the owner instead** when the patch is mostly deletions, which
   suggests a hollow checkout, or when the tree holds ignored binaries,
   builds or libraries.

Checkouts that look idle are often live tooling, such as gate pools or
measurement clones. Removing one by mistake costs far more than keeping it.
Owners rarely ask to recover the contents of a stale worktree, and KEEP
lists exist for live tooling, not for old work.

## Approval rules

- **Who can approve a removal.** Removal needs one of three things:
  - the owner's yes;
  - the owning lane's own list of its files;
  - a standing approval for that class, written in your plan.

  A message from a peer agent is not approval. Peer agents cannot grant it,
  and they cannot relay it. A tool's "safe" verdict is evidence for a
  decision, not the decision itself.
- **Copy, verify, remove.** Copy to the archive volume, then verify the copy
  with per-file checksums on both sides, or with `rsync -anci src/ dst/`
  (trailing slashes on both) and require empty output. Without `-i` (or
  `-v`), `rsync -anc` prints nothing and exits 0 even when files differ, so it
  proves nothing. Remove only what verified.
  `goalflight_archive_move.py` does the whole sequence: it hashes every file
  on both sides with sha256, and removes a source only if the hashes match
  and the source did not change during the copy. Run it without `--apply`
  first to see what it would move:

  ```sh
  python3 scripts/goalflight_archive_move.py --src-root <dir> --glob '<dir>/*' --min-age-hours 24 --dest host:path
  ```
- **Pin git HEAD before removing a checkout.** Write a ref under a keep
  namespace, for example `refs/goalflight/keep/...`, so the commit stays
  reachable after the checkout is gone. Worktree GC and seat refresh both
  pin before they remove.
- **Remove by literal path.** Use no globs, and no variables that might
  expand to nothing. An empty pathspec can mean "everything". Before acting
  on a list, check its prefix, its count, and that every entry exists.
- **Never pair a read with a destructive action.** Inspect, read the output,
  then act in a separate step. Never pipe a listing straight into `rm`.
- **Never kill by pattern.** `pkill -f` and `killall` can match the searcher
  or a live worker. Kill only by exact PID, after checking the process's
  start time.
- **Binaries, build trees and source trees are copy-only.** Before listing a
  folder for removal, look inside it for nested executables, builds and
  libraries.
- **Respect holds:** owner holds, sealed evidence, live runs, other teams'
  data and controller KEEPs. Keep all holds in one file that every reaper
  reads.

## Lines never crossed

- **Running work.** Never stop a worker, CI run or simulation, and never
  throttle dispatch to make space.
- **Credentials.** Never read, copy, archive, move or delete credential
  stores, keychains, token files or account login state.
- **System files.** `/System`, `/Library`, applications, OS update staging
  and local snapshots belong to the owner.
- **Other people's machines and accounts,** including other users' home
  directories on a shared machine.
- **Live configuration.** Don't edit LaunchAgents, service configs or SSH
  config without the owner's yes.
- **The wrong machine.** Check which machine answered (`hostname`) on every
  remote command. An alias is not proof of identity.

## Safe commands on shared parent directories

A shared parent is a volume root or other mount point, a home directory or
any of its ancestors (such as `/Users`), `/tmp` and `/private/tmp`,
`/var/folders` and `/private/var/folders`, the user temp dir, or a CI root.
Never run a recursive `du`, `find`, `rsync` or shell glob over one. These
take minutes, thrash caches and wander into protected folders. A glob over a
shared parent is also one typo away from being a destructive command.

The shipped scanners enforce most of this list. `goalflight_disk_manifest.py`
`--root`, every `goalflight_disk_forensics.py` root and the
`goalflight_archive_move.py` source root refuse `/`, any mount point,
`/Volumes`, `/System/Volumes/Data`, `/private`, `/private/var`, the home
directory and its ancestors, `/tmp`, `/private/tmp`, `/var/folders`,
`/private/var/folders`, and the user temp dir and its ancestors. The two
scanners accept `--allow-broad-root` to lift this; the archive mover has no
override. All three match by file identity, so symlinks and letter-case
variants are caught. Children such as `~/Repos` are allowed. A
CI root is not on the tools' list, so name its children yourself.

Work one level at a time instead:

```sh
ls -1A <parent>                                         # names only, no recursion
du -sk <parent>/<child>                                 # size one named child
find <parent> -xdev -maxdepth 1 -mmin -120              # children changed in the last 2 h
```

- Stay on one filesystem (`-xdev`), and don't follow symlinks.
- Descend only into the child that grew.
- Size checkouts by private bytes (see
  [Measuring correctly on APFS](#measuring-correctly-on-apfs)), not `du`.

## How to talk

- **To controllers:** one line, only when they must act or need to know.
  Give the path, the size and the single action you need, for example
  `<path>: 4.2 GiB private, idle 3 d, no live dispatch. Integrate, finish,
  delete, or reply KEEP.`
- Don't re-send an acknowledged report. Acknowledge their moves in one line,
  or not at all.
- **After moving or removing someone's files,** tell them where the files
  went and give the exact command to restore them.
- **To the owner:** report changes and breakage, not routine. A quiet check
  needs no message.
- **Don't ask about the obvious next step.** Do it, and save questions for
  real decisions.
