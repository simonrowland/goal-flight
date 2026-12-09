#!/usr/bin/env bash
# Install the Claude Code ACP npm shim (claude-code-cli-acp) and wire ~/.local/bin.
# Claude has no native `claude acp` subcommand; goal-flight maps agent=claude to this binary.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

if ! command -v npm >/dev/null 2>&1; then
  for prefix in /opt/homebrew/bin /usr/local/bin; do
    if [[ -x "${prefix}/npm" ]]; then
      export PATH="${prefix}:${PATH}"
      break
    fi
  done
fi

if ! command -v npm >/dev/null 2>&1; then
  echo "ERROR: npm required (install Node.js / Homebrew node)" >&2
  exit 1
fi

npm install -g claude-code-cli-acp
bash "${SCRIPT_DIR}/setup_worker_path.sh"
bash "${REPO_ROOT}/scripts/install_claude_acp_patch.sh"

if command -v claude-code-cli-acp >/dev/null 2>&1; then
  echo "claude-code-cli-acp installed: $(command -v claude-code-cli-acp)"
  claude-code-cli-acp --version 2>/dev/null || npm list -g claude-code-cli-acp --depth=0 2>/dev/null || true
else
  echo "WARN: claude-code-cli-acp not on PATH after install; open a new shell or re-run setup_worker_path.sh" >&2
fi

echo ""
echo "Remote Claude workers are disabled by owner policy."
echo "An export in a shell startup file reaches every non-interactive SSH shell, so any 'set' or 'env' there prints the credential."
echo "If a node's ~/.zshenv has the export line from the old recipe, delete it and revoke that token because it may already be in logs."
echo "~/.zprofile and ~/.zshrc are not sourced for 'ssh host cmd', so moving the line there is not a fix for workers; delete it."
echo "Re-enabling needs a launcher that reads the secret from a mode 0600 file at spawn time and applies it only to the claude exec's environment, never exporting it into the worker shell; that launcher is not built in this change."
echo "On an interactive GUI machine, plain 'claude' / Claude.app first-run also works."
