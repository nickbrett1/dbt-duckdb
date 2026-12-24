#!/bin/bash
set -e

# Determine the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The project root directory is one level up from the scripts directory
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Change to the project root directory so that relative paths work correctly
cd "$PROJECT_ROOT"

# Doppler login. This is the critical path: the container's own agent reads its
# bearer/registry tokens from Doppler at start time (see scripts/agent-dev.sh),
# and without a login it comes up with no card.
if command -v doppler &> /dev/null; then
  if doppler whoami &> /dev/null 2>&1; then
    echo "OK: Already logged in to Doppler."
  else
    echo "INFO: Logging into Doppler (browser flow)..."
    echo "      If a browser does not open, copy the URL and auth code printed above"
    echo "      into your browser to complete the login, then return here."
    if doppler login --no-check-version --yes; then
      echo "OK: Doppler login successful."
    else
      echo "WARN: doppler login failed. The container agent fetches its secrets"
      echo "      from Doppler, so it will not register until you are logged in."
    fi
  fi
else
  echo "WARN: doppler is not installed - build the container first, then re-run."
fi

# Tailscale login. Joining the tailnet is what gives the agent a non-loopback
# card URL and what makes the container reachable by the LiteLLM proxy, which
# dials the card. --hostname sets the name it joins under, and that name is what
# the agent advertises, so it is the repo name.
if command -v tailscale &> /dev/null; then
  if ! pgrep -x tailscaled > /dev/null; then
    echo "INFO: Starting Tailscale daemon..."
    sudo start-stop-daemon --start --background --oknodo --pidfile /var/run/tailscaled.pid --make-pidfile --exec /usr/sbin/tailscaled -- --state=/var/lib/tailscale/tailscaled.state
    sleep 2
  fi
  if ! sudo tailscale status &> /dev/null; then
    echo "INFO: Logging into Tailscale..."
    # Mint a short-lived tagged+ephemeral key with the tailnet OAuth client
    # (TS_OAUTH_CLIENT_ID / TS_OAUTH_CLIENT_SECRET live in Doppler common/dev),
    # so devcontainers join as tag:dev with key expiry already off.
    TS_OAUTH_CLIENT_ID="${TS_OAUTH_CLIENT_ID:-$(doppler secrets get TS_OAUTH_CLIENT_ID --plain -p common -c dev 2>/dev/null || true)}"
    TS_OAUTH_CLIENT_SECRET="${TS_OAUTH_CLIENT_SECRET:-$(doppler secrets get TS_OAUTH_CLIENT_SECRET --plain -p common -c dev 2>/dev/null || true)}"
    TS_AUTHKEY=""
    if [ -n "$TS_OAUTH_CLIENT_ID" ] && [ -n "$TS_OAUTH_CLIENT_SECRET" ]; then
      # OAuth clients cannot use basic auth on the REST API (404); exchange the
      # id/secret for a short-lived bearer token first (form-encoded).
      TS_TOKEN=$(curl -sS -m 20 -X POST https://api.tailscale.com/api/v2/oauth/token \
        -d "client_id=$TS_OAUTH_CLIENT_ID" \
        -d "client_secret=$TS_OAUTH_CLIENT_SECRET" \
        -d "grant_type=client_credentials" \
        | python3 -c 'import sys,json;print(json.load(sys.stdin).get("access_token",""))' 2>/dev/null || true)
      if [ -n "$TS_TOKEN" ]; then
        TS_AUTHKEY=$(curl -sS -m 20 -X POST https://api.tailscale.com/api/v2/tailnet/-/keys \
          -H "Authorization: Bearer $TS_TOKEN" -H 'Content-Type: application/json' \
          -d '{"capabilities":{"devices":{"create":{"reusable":false,"ephemeral":true,"preauthorized":true,"tags":["tag:dev"]}}}}' \
          | python3 -c 'import sys,json;print(json.load(sys.stdin).get("key",""))' 2>/dev/null || true)
      fi
    fi
    if [ -n "$TS_AUTHKEY" ]; then
      echo "INFO: tailscale login with OAuth-minted key (tag:dev, ephemeral)"
      sudo tailscale up --hostname=dbt-duckdb --auth-key="$TS_AUTHKEY"
    else
      echo "WARN: no OAuth key (TS_OAUTH_CLIENT_* in Doppler common/dev) - interactive login"
      sudo tailscale up --hostname=dbt-duckdb
    fi
  else
    echo "OK: Already logged in to Tailscale."
  fi
else
  echo "WARN: tailscale is not installed. Build the container first - post-create"
  echo "      installs it - then re-run this script."
fi

echo "Cloud login script finished."
