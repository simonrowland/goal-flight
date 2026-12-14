# goal-flight documentation

Public documentation for the goal-flight skill repository. Host install
artifacts live under `configs/<host>/` and are written to user or project paths
by `./install.sh` / `./setup.sh` — they are not checked in at the repository
root.

| Document | Purpose |
| --- | --- |
| [architecture.md](architecture.md) | Portable core, runtime scripts, capacity, and validation boundaries |
| [cleanup-tools.md](cleanup-tools.md) | Reclaim and disk-measurement scripts: what each removes, its safety rule, dry run vs apply, exit codes |
| [disk-stewardship.md](disk-stewardship.md) | Operating practice for keeping fleet disks from filling: APFS measurement, cadence, finding fast writers, approvals |
| [fleet.md](fleet.md) | Multi-node SSH fleet: bootstrap, dispatch, watch, reconcile |
| [hosts/cursor.md](hosts/cursor.md) | Cursor install, MCP, and project-local setup |
| [hosts/grok-bot.md](hosts/grok-bot.md) | Grok Bot controller wrapper, workflows-library install, dual doorbell, and journal-host mail RPC |
| [hosts/mail-rpc.md](hosts/mail-rpc.md) | Authenticated peek/post/relay against the journal host (no second store) |
| [hosts/linux.md](hosts/linux.md) | Linux/WSL dispatch baseline, OS sandbox scope, and filesystem caveats |
| [hosts/opencode.md](hosts/opencode.md) | OpenCode install, skills, MCP, and bash-tail workers |

Entry surfaces outside this folder: `README.md`, `SKILL.md`, `CHANGELOG.md`, and
`CONTRIBUTING.md`.
