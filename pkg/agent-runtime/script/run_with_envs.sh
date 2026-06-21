#!/bin/bash
# Copyright 2026.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# run_with_envs.sh - Sync specified environment variables to /etc/profile.d/acs_env.sh
#
# This script reads a pipe-separated list of environment variable names from
# a designated source env var (ACS_SYNC_ENVS), resolves each variable's value
# in the current container, and persists them to /etc/profile.d/acs_env.sh so
# that all login shells inherit these variables.
#
# When used as an entrypoint wrapper, any arguments after "--" are treated as
# the user's original command and are exec'd after environment synchronization:
#
#   /mnt/envd/run_with_envs.sh -- python app.py
#
# If the "--" separator is omitted, the script performs env synchronization
# and exits, preserving the original standalone behavior.
#
# Privilege requirement:
#   Writing to /etc/profile.d/ requires root permission. When the script is
#   invoked by a non-root user, it will automatically re-exec itself via
#   "sudo -E" (preserving the current environment so the variables remain
#   visible). If neither root nor sudo is available, the script exits with
#   a clear error.
#
# Note on environment lookup:
#   When the script is invoked manually with "sudo ./run_with_envs.sh" (without
#   "-E"), sudo strips the caller environment, so ACS_SYNC_ENVS and the
#   variables it references will not be visible. To stay robust, every
#   variable lookup falls back to PID 1's environment via /proc/1/environ,
#   which always reflects the original Pod env defined by Kubernetes.
#
# Usage:
#   ACS_SYNC_ENVS="VAR_A|VAR_B|VAR_C" bash run_with_envs.sh [-- user-cmd args...]
#
# The source environment variable name can be overridden:
#   SYNC_ENVS_SOURCE="MY_CUSTOM_LIST" bash run_with_envs.sh [-- user-cmd args...]

set -e

# The environment variable that holds the pipe-separated list of env var names.
SYNC_ENVS_SOURCE="${SYNC_ENVS_SOURCE:-ACS_SYNC_ENVS}"

# Target file for persisting environment variables on Linux.
TARGET_FILE="/etc/profile.d/acs_env.sh"

# Source of truth for Pod environment when current shell env is missing.
PID1_ENVIRON="/proc/1/environ"

# ---------------------------------------------------------------------------
# lookup_env <NAME>
#
# Resolve an environment variable's value with two-tier lookup:
#   1) current shell environment (preferred when sudo -E or no sudo is used)
#   2) PID 1's environ file (fallback when sudo strips the env)
# Echoes the resolved value, or empty string if not found in either source.
# ---------------------------------------------------------------------------
lookup_env() {
    local name="$1"
    local value="${!name}"
    if [ -n "$value" ]; then
        echo "$value"
        return 0
    fi
    if [ -r "$PID1_ENVIRON" ]; then
        # /proc/1/environ is NUL-separated; convert to newline and grep the key.
        # Use cut -d= -f2- so values containing "=" are preserved.
        value="$(tr '\0' '\n' < "$PID1_ENVIRON" | grep -E "^${name}=" | head -n1 | cut -d= -f2-)"
        echo "$value"
        return 0
    fi
    echo ""
}

# ---------------------------------------------------------------------------
# Step 1: Check if current environment is Linux
# ---------------------------------------------------------------------------
if [ "$(uname -s)" != "Linux" ]; then
    echo "[sync_envs] Not a Linux environment (detected: $(uname -s)), skipping write to $TARGET_FILE." >&2
    exit 0
fi

# ---------------------------------------------------------------------------
# Step 2: Ensure root privilege (required for writing to /etc/profile.d)
#
# Strategy:
#   1) id -u detects current UID. If 0 (root), proceed directly.
#   2) If non-root but sudo is available, re-exec via "exec sudo -E -- bash
#      $0 $@". The "-E" flag preserves the current environment so that
#      ACS_SYNC_ENVS and its referenced variables remain visible.
#   3) If neither root nor sudo, exit with a clear error and remediation hint.
#   4) After writing the target file, chmod 0644 ensures all users' login
#      shells can source it.
#
# Typical container scenarios:
#   - Pod runs as root (default)        -> writes directly, no sudo needed.
#   - Pod sets runAsUser: 1000 with
#     passwordless sudo configured       -> auto-elevates, then writes.
#   - Neither root nor sudo available    -> exits with actionable error.
# ---------------------------------------------------------------------------
CURRENT_UID="$(id -u)"
if [ "$CURRENT_UID" != "0" ]; then
    if command -v sudo >/dev/null 2>&1; then
        echo "[sync_envs] Not running as root (uid=$CURRENT_UID), re-executing via sudo -E..."
        exec sudo -E -- bash "$0" "$@"
    fi
    echo "[sync_envs] Error: writing to $TARGET_FILE requires root privilege, but current uid is $CURRENT_UID and sudo is not available." >&2
    echo "[sync_envs] Hint: run the container as root, or grant the user passwordless sudo for this script." >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# Step 3: Resolve the source environment variable (with /proc/1/environ fallback)
# ---------------------------------------------------------------------------
SOURCE_VALUE="$(lookup_env "$SYNC_ENVS_SOURCE")"
if [ -z "$SOURCE_VALUE" ]; then
    echo "[sync_envs] Environment variable '$SYNC_ENVS_SOURCE' is not set or empty (checked current env and $PID1_ENVIRON), skipping." >&2
    exit 0
fi

echo "[sync_envs] Source variable '$SYNC_ENVS_SOURCE' = '$SOURCE_VALUE'"

# ---------------------------------------------------------------------------
# Step 4: Parse pipe-separated env var names and resolve their values
# ---------------------------------------------------------------------------
IFS='|' read -ra ENV_NAMES <<< "$SOURCE_VALUE"

# Ensure target directory exists
mkdir -p "$(dirname "$TARGET_FILE")"

# Write header (truncate any previous content so reruns stay idempotent)
cat > "$TARGET_FILE" <<'EOF'
# Auto-generated by sync_envs.sh - DO NOT EDIT MANUALLY
# This file is sourced by login shells to inject sandbox environment variables.
EOF

SYNCED_COUNT=0
for ENV_NAME in "${ENV_NAMES[@]}"; do
    # Trim whitespace
    ENV_NAME="$(echo "$ENV_NAME" | tr -d '[:space:]')"

    # Skip empty entries (e.g., trailing pipe)
    if [ -z "$ENV_NAME" ]; then
        continue
    fi

    # Resolve the value (current env first, /proc/1/environ as fallback)
    ENV_VALUE="$(lookup_env "$ENV_NAME")"
    if [ -z "$ENV_VALUE" ]; then
        echo "[sync_envs] Warning: '$ENV_NAME' is not set or empty, skipping." >&2
        continue
    fi

    # Append export statement to the target file
    # Use printf %q to safely quote the value against shell interpretation
    printf 'export %s=%q\n' "$ENV_NAME" "$ENV_VALUE" >> "$TARGET_FILE"
    SYNCED_COUNT=$((SYNCED_COUNT + 1))
    echo "[sync_envs] Synced: $ENV_NAME"
done

# Make the file world-readable so login shells of any user can source it.
chmod 0644 "$TARGET_FILE" || true

# ---------------------------------------------------------------------------
# Step 5: Execute the user's original command after the "--" separator.
#
# When invoked as a wrapper, arguments following "--" are the original
# entrypoint. After env synchronization is complete, exec into that command
# so it replaces this script as PID 1.
# ---------------------------------------------------------------------------
USER_CMD=()
SEPARATOR_FOUND=false
for arg in "$@"; do
    if [ "$SEPARATOR_FOUND" = true ]; then
        USER_CMD+=("$arg")
    elif [ "$arg" = "--" ]; then
        SEPARATOR_FOUND=true
    fi
done

if [ "$SEPARATOR_FOUND" = true ]; then
    if [ ${#USER_CMD[@]} -eq 0 ]; then
        echo "[sync_envs] Error: '--' separator found but no command follows." >&2
        exit 1
    fi
    exec "${USER_CMD[@]}"
fi

echo "[sync_envs] Done. $SYNCED_COUNT variable(s) written to $TARGET_FILE."
