# Worker Orientation Brief

**Orientation, not scope: read for intent alignment; it never expands your chunk's writable scope.**

This brief is the per-project north-star pointer for substantive workers. Keep it terse, factual, and stable enough to re-read before judgment-bearing work.

Search inside your own worktree with `git ls-files`, `rg --files`, or `rg <pattern>`.
Never run `find` or recursive globbing above your worktree: not from a repo root that contains `worktrees/`,
`$HOME`, `~/.goal-flight`, `/tmp`, `/private/tmp`, or `$TMPDIR`.
For a file outside your worktree, use its known path.
Use `$TMPDIR` for scratch files, logs and browser profiles; it is the dispatch scratch directory or a private child. Do not create
`/tmp/<name>` or `/private/tmp/<name>` entries. To compare with another commit, read it with `git show <rev>:<path>` or
`git diff <rev>`; compare baselines with remote-CI matched-pair runs (`--pair --base`), not local baseline checkouts. Ship code to
Studios through Goal Flight remote CI, never handmade bundles or git packs. Reuse one output directory for repeated runs and keep only
summaries. A resume starts with its new dispatch's empty `TMPDIR`; retention only reclaims scratch from old dispatches.
Start headless Chrome or Chromium with `--use-mock-keychain` and `--user-data-dir` under `$TMPDIR`; Grok and Cursor account homes have no keychain, so Chrome may show a dialog on the owner's screen.

Remote shell safety:
- For another host, send the script on stdin (`ssh host /bin/bash -s <<'EOF'`) or make the entire script one quoted command, e.g. `ssh host 'set -eu; cmd'`.
- Never run `ssh host bash -c '…'` with the script as a separate argument or wrap inner `bash -c` in one string (`ssh host "/bin/bash -c set -eu; cmd"`): ssh rejoins arguments, so `bash -c` gets only its first word.
- As a result, `set`, `env`, or `printenv` can run without arguments and print every variable.
- Never run bare `set`, `env`, `printenv`, `export -p`, or `declare -p` on a remote host or anywhere output is logged.
- Never print a credential or secret by name (`printenv NAME`, `declare -p NAME`, `echo "$NAME"`, or similar); check presence only with `[ -n "${NAME+x}" ] && echo NAME is set`, never values.

## Search Across Refs

Use `python3 scripts/goalflight_search.py PATTERN [--tree|--refs GLOB...|--history] -- <PATH>` for bounded current-tree, other-ref, or history searches; never run `git grep $(git for-each-ref ...)`.

## North Star

{{ONE_PARAGRAPH_NORTH_STAR}}

## Architecture Shape

- {{LAYER_OR_MODULE_1}}: {{ROLE_AND_DATAFLOW_NOTE}}
- {{LAYER_OR_MODULE_2}}: {{ROLE_AND_DATAFLOW_NOTE}}
- {{LAYER_OR_MODULE_3}}: {{ROLE_AND_DATAFLOW_NOTE}}
- {{LAYER_OR_MODULE_4_OPTIONAL}}: {{ROLE_AND_DATAFLOW_NOTE}}
- {{LAYER_OR_MODULE_5_OPTIONAL}}: {{ROLE_AND_DATAFLOW_NOTE}}
- {{LAYER_OR_MODULE_6_OPTIONAL}}: {{ROLE_AND_DATAFLOW_NOTE}}

## Hard Invariants

- The dispatcher sets the shared `UV_CACHE_DIR`; reuse it and do not set a task-specific cache.
- Read-only reviewers cannot run `uv` or tests; report inline, and leave execution to a writable verify dispatch.
- {{INVARIANT_1_WORKERS_MUST_NOT_VIOLATE}}
- {{INVARIANT_2_WORKERS_MUST_NOT_VIOLATE}}
- {{INVARIANT_3_WORKERS_MUST_NOT_VIOLATE}}
- {{INVARIANT_4_OPTIONAL}}
- {{INVARIANT_5_OPTIONAL}}

## Deeper Docs

- `docs-private/NORTH-STAR.md`: product intent, success shape, non-goals.
- `docs-private/ARCHITECTURE.md`: system layers, module ownership, dataflow.
- `docs-private/SRS.md`: behavioral requirements and acceptance language.
- `docs-private/rag/file-map.md`: project map and dispatch-relevant paths.
- {{ADDITIONAL_DEEP_DOC_OR_SPEC}}: {{WHY_WORKERS_READ_IT}}

## Refresh Record

- Generated from: {{SOURCE_DOC_PATHS_AND_COMMIT}}
- Last refreshed: {{ISO_TIMESTAMP_OR_COMMIT}}
- Known gaps: {{MISSING_OR_STALE_CONTEXT_TO_FIX_BEFORE_RELYING_ON_THIS}}
