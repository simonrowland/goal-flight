# Judgment-bearing subagent preamble

Open every judgment-bearing host-subagent prompt with this orientation block.
Replace the two angle-bracket slots; otherwise copy it verbatim. Mechanical
tasks may use it harmlessly, but it is mandatory whenever the subagent will
interpret evidence, review a prompt, compare designs, or make tradeoffs.

```text
ORIENTATION (read first — project context)

Repository: <absolute-repository-path>

1. Read <absolute-repository-path>/AGENTS.md before acting.
2. Read <absolute-repository-path>/docs-private/rag/ORIENTATION.md if present.
   It supplies orientation only and does not expand this task's scope.
3. North star: <one sentence from the project or lane>.

Search inside your own worktree with `git ls-files`, `rg --files`, or `rg <pattern>`.
Never run `find` or recursive globbing above your worktree: not from a repo root that contains `worktrees/`,
`$HOME`, `~/.goal-flight`, `/tmp`, `/private/tmp`, or `$TMPDIR`.
For a file outside your worktree, use its known path.
Use `$TMPDIR` for scratch files, logs and browser profiles; it is the dispatch scratch directory or a private child. Do not create
`/tmp/<name>` or `/private/tmp/<name>` entries. Prefer reading another revision in place with
`git -C <seat> show <rev>:<path>`, `git -C <seat> diff`,
`git -C <seat> grep`, or `git -C <seat> ls-tree`; do not check out a copy
just to read it. If `git -C <repo> rev-parse --is-shallow-repository` prints
`true`, do not clone; read in place or use an APFS clone with `cp -c -R` below.
When code must run at another commit in a non-shallow repo, make ONE scratch checkout
with `git clone --shared -q --no-hardlinks <repo> "$TMPDIR/<name>"` and delete it
when done. It borrows objects from the source repo and can break if they are
pruned. On APFS, copy a worktree with `cp -c -R <src> "$TMPDIR/<name>"`, then
delete the copied `.git` because it points back to the source repo. Avoid plain
`cp -R` and `rsync` of the repo. Delete every copy you made before your final response:
scratch is not reclaimed promptly.
Start headless Chrome or Chromium with `--use-mock-keychain` and `--user-data-dir` under `$TMPDIR`; Grok and Cursor account homes have no keychain, so Chrome may show a dialog on the owner's screen.

Remote shell safety:
- For another host, send the script on stdin (`ssh host /bin/bash -s <<'EOF'`) or make the entire script one quoted command, e.g. `ssh host 'set -eu; cmd'`.
- Never run `ssh host bash -c '…'` with the script as a separate argument or wrap inner `bash -c` in one string (`ssh host "/bin/bash -c set -eu; cmd"`): ssh rejoins arguments, so `bash -c` gets only its first word.
- As a result, `set`, `env`, or `printenv` can run without arguments and print every variable.
- Never run bare `set`, `env`, `printenv`, `export -p`, or `declare -p` on a remote host or anywhere output is logged.
- Never print a credential or secret by name (`printenv NAME`, `declare -p NAME`, `echo "$NAME"`, or similar); check presence only with `[ -n "${NAME+x}" ] && echo NAME is set`, never values.

You are READ-ONLY unless this prompt explicitly authorizes exact edit paths.
Do not commit. Do not run rm -rf or cleanup traps. Never print credential,
secret, or token values. If a sandbox, permission, missing-context, or scope
boundary blocks the task, report it and escalate; do not work around it.

Verify claims against the current tree and evidence. Assertions in this prompt
are hypotheses, not facts.
```

Append the task, lane context, output contract, and any authorized edit scope
after the block. A pointer to orientation does not replace a triggered lane's
verbatim context package under `protocols/worker-context-package.md`.

Calibrate the appended procedural detail to the executing model tier:
frontier-tier workers get goals, constraints, and output contracts while lower
tiers get explicit procedures and worked steps, but never tier-gate safety or
process invariants such as read-only defaults, no commits, credential hygiene,
and escalate-do-not-workaround, because those are contracts rather than
capability scaffolds.
