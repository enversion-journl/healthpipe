#!/usr/bin/env bash

# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

# Seed /root/.ssh from the bind-mounted host keys (~/.ssh → /home/vscode/.ssh).
# Cursor/VS Code "Attach to Running Container" often runs as root, which does
# not see the vscode mount, so git over SSH fails with Permission denied
# (publickey) until these files exist in /root/.ssh.
set -euo pipefail

# shellcheck source=ssh-keys.sh
source "$(dirname "$0")/ssh-keys.sh"

SRC="${SSH_SOURCE_DIR}"
DEST=/root/.ssh

KEYS=()
add_key() {
  local name existing
  [ -n "$1" ] || return 0
  name="$(key_name "$1")"
  [ -r "${SRC}/${name}" ] || return 0
  for existing in "${KEYS[@]}"; do
    [ "${existing}" = "${name}" ] && return 0
  done
  KEYS+=("${name}")
}

for candidate in $(gitlab_identity_names) "${GIT_SIGNING_KEY:-}" id_ed25519 id_rsa id_ecdsa; do
  add_key "${candidate}"
done

if [ "${#KEYS[@]}" -eq 0 ]; then
  echo "setup-ssh: no readable private key in ${SRC}; skip"
  exit 0
fi

sudo mkdir -p "${DEST}"
sudo chmod 700 "${DEST}"
for KEY in "${KEYS[@]}"; do
  sudo cp -f "${SRC}/${KEY}" "${DEST}/${KEY}"
  sudo chmod 600 "${DEST}/${KEY}"
  if [ -f "${SRC}/${KEY}.pub" ]; then
    sudo cp -f "${SRC}/${KEY}.pub" "${DEST}/${KEY}.pub"
    sudo chmod 644 "${DEST}/${KEY}.pub"
  fi
done
if [ -f "${SRC}/known_hosts" ]; then
  sudo cp -f "${SRC}/known_hosts" "${DEST}/known_hosts"
  sudo chmod 644 "${DEST}/known_hosts"
fi

# Do not copy the host ssh config: it Includes macOS-only paths (Colima).
{
  echo "Host gitlab.com"
  echo "  HostName gitlab.com"
  echo "  User git"
  for KEY in "${KEYS[@]}"; do
    echo "  IdentityFile ~/.ssh/${KEY}"
  done
  echo "  IdentitiesOnly yes"
  echo "  StrictHostKeyChecking accept-new"
} | sudo tee "${DEST}/config" >/dev/null
sudo chmod 600 "${DEST}/config"

echo "setup-ssh: installed ${KEYS[*]} into ${DEST}"
