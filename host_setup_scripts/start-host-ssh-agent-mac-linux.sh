# shellcheck shell=bash
# Source this: . start-host-ssh-agent-mac-linux.sh
# Do NOT run as ./start-host-ssh-agent-mac-linux.sh — env vars won't propagate.

setup_ssh_agent() {
  local agent_env="$HOME/.ssh/agent-env"
  local key="${1:-}"
  local lifetime="${SSH_AGENT_LIFETIME:-3600}"

  echo "[setup-ssh-agent] Checking for existing agent..."

  # Clean up stale socket references
  if [[ -n "${SSH_AUTH_SOCK:-}" && ! -S "$SSH_AUTH_SOCK" ]]; then
    echo "[setup-ssh-agent] Stale SSH_AUTH_SOCK detected, unsetting..."
    unset SSH_AUTH_SOCK SSH_AGENT_PID
  fi

  # Try reattaching to a persisted agent
  if [[ -z "${SSH_AUTH_SOCK:-}" && -f "$agent_env" ]]; then
    echo "[setup-ssh-agent] Found persisted agent env, reattaching..."
    # Written below at run time, so ShellCheck has no file to follow.
    # shellcheck source=/dev/null
    . "$agent_env" >/dev/null
    # Validate the reattached socket is still alive
    if [[ -n "${SSH_AUTH_SOCK:-}" && ! -S "$SSH_AUTH_SOCK" ]]; then
      echo "[setup-ssh-agent] Persisted agent is dead, cleaning up..."
      unset SSH_AUTH_SOCK SSH_AGENT_PID
      rm -f "$agent_env"
    fi
  fi

  # Check agent status (avoid $status, which is read-only in zsh)
  local agent_status=0
  ssh-add -l >/dev/null 2>&1 || agent_status=$?

  # 0 = agent running with keys
  if [[ "$agent_status" -eq 0 ]]; then
    echo "[setup-ssh-agent] Agent already running with keys."
    return 0
  fi

  # 2 = no agent contactable — start one
  if [[ "$agent_status" -eq 2 ]]; then
    echo "[setup-ssh-agent] No agent found, starting one..."
    local agent_out
    agent_out=$(ssh-agent -s) || {
      echo "[setup-ssh-agent] Failed to start ssh-agent."; return 1
    }
    # Safe to eval: ssh-agent -s prints shell assignments made for exactly this.
    eval "$agent_out" >/dev/null

    # Persist for other terminals (0700 dir, 0600 file, single-quoted values).
    # shellcheck disable=SC2174  # $HOME exists, so -m lands on .ssh
    mkdir -p -m 700 "$HOME/.ssh"
    (
      umask 077
      printf "export SSH_AUTH_SOCK='%s'\nexport SSH_AGENT_PID='%s'\n" \
        "$SSH_AUTH_SOCK" "$SSH_AGENT_PID" >"$agent_env"
    )
    chmod 600 "$agent_env"
  fi

  # 1 = agent running, no keys loaded (or we just started a fresh agent)
  echo "[setup-ssh-agent] Adding key(s) (lifetime=${lifetime}s)..."
  if [[ -n "$key" ]]; then
    ssh-add -t "$lifetime" "$key" || {
      echo "[setup-ssh-agent] Failed to add key: $key"; return 1
    }
  else
    ssh-add -t "$lifetime" || {
      echo "[setup-ssh-agent] Failed to add key(s)."; return 1
    }
  fi

  echo "[setup-ssh-agent] Done. SSH_AUTH_SOCK=${SSH_AUTH_SOCK}"
}

setup_ssh_agent "$@" || {
  unset -f setup_ssh_agent; return 1
}
unset -f setup_ssh_agent
