# CoW worktree seats

Copy-on-write seat population is enabled by default. The optional
`seat_cow_templates` setting disables it for an individual repository:

```json
{"seat_cow_templates": {"/absolute/path/to/repo": false}}
```

Templates refresh when changed blobs exceed 1% of the requested sparse tree
by default. Set `seat_cow_template_refresh_fraction` per repository to tune the
fraction from `0` to `1`:

```json
{"seat_cow_template_refresh_fraction": {"/absolute/path/to/repo": 0.1}}
```

To explicitly refresh a repository's template to its current `origin/HEAD`,
run:

```sh
python3 scripts/goalflight_worktree_pool.py refresh-seat-cow-templates \
  --project-root /absolute/path/to/repo
```

When `origin/HEAD` is unavailable, the command uses `origin/main` when present,
then the current `HEAD`. Superseded generations remain while a reader holds
their generation lock; a later refresh or seat preparation can remove them after release.

When the filesystem or template cannot support cloning, seat creation catches
`CowFallback`, completes a plain Git checkout, and records the fallback reason.
Leaving CoW enabled is safe on non-APFS hosts.

## Verification

On an APFS repository, create a new seat, then release it cleanly and reuse it at
the **same base commit**. Inspect the seat's
`.git/worktrees/<seat>/goalflight-cow.json` report, or read it with
`goalflight_seat_cow.read_seat_cow_report(Path(seat_path))`. Confirm
`population: cow`, `clone: clonefile`, `filesystem: apfs`, and `operation: new`
for creation, then the same values with `operation: reuse`.

A CoW seat reused at a different base is retired and recreated from the target
generation, preserving recovery refs and ignored payloads. Its report records
`operation: remint-on-reuse`. Same-base reuse leaves the checkout in place.
Repositories without a usable CoW template retain the ordinary in-place reset
path.

Each report confirms only the observed repository, filesystem, Git conversion
settings, sparse profile, and template generation. It does not validate other
repositories or configurations.

## Hard expiry

The scheduled `goalflight_seat_refresh.py` command also runs the pool hard-expiry
pass. By default, a seat whose newest checkout or Git admin activity is older
than six hours is pinned and force-removed. The pin keeps the staged index as a
parent commit and snapshots tracked edits plus untracked, non-ignored files.
The retirement record reports the bytes of ignored content removed. The pool
and occupancy registrations are cleared so allocation can reuse the slot.

`--idle-hours` can lower the six-hour ceiling. The hourly job's
`--idle-hours 24` still expires seats after six hours. `--warm` has no effect
on expiry. A live cwd, unavailable cwd scan, or failed pin retains that seat.
An occupancy flock alone does not prevent retirement.

The write comparison can be checked in a temporary repo with:

```sh
python3 -m pytest -q -s tests/python/test_worktree_seat_cow.py::test_measured_write_bytes_for_three_thousand_file_seat
```

It prints APFS private payload bytes for a full seat, the template before its
first clone, the first seat after cloning, and a warm seat. The first value is
the one-time cost per template generation; the warm value is per seat. It also
prints the cumulative payload allocation for the cold and warm preparations.
The report excludes Git administrative files and filesystem metadata. The
existing idle-seat dedupe should report little or no sharing work for these
seats.

## Disable

Set the repository's value to `false` to keep new and reused seats on the plain
checkout path. Removing the entry restores the default. In-flight seats remain
valid, and `goalflight_seat_dedupe.py` remains available for idle seats.
