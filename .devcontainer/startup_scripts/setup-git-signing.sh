#!/usr/bin/env bash

# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

# Sign commits and tags in this repository with the developer's SSH key from the mounted
# host ~/.ssh, when GIT_COMMIT_SIGNING is true. Never fails container start: without a
# key, signing stays required and git refuses the commit, so nothing lands unsigned.
set -uo pipefail

# shellcheck source=ssh-keys.sh
source "$(dirname "$0")/ssh-keys.sh"

WORKSPACE="$(cd "$(dirname "$0")/../.." && pwd)"
INCLUDE_FILE=/home/vscode/.config/git/devcontainer-signing.inc
INCLUDE_KEY="includeIf.gitdir:${WORKSPACE}/.path"
HINT="set GIT_SIGNING_KEY=<key file name in ~/.ssh>, or GIT_COMMIT_SIGNING=false, in .devcontainer/.env and rebuild the container (see .devcontainer/README.md)"

# Sets SIGNING_KEY and SIGNING_SOURCE; returns 1 when no usable key is found.
resolve_signing_key() {
  local name host_key
  if [ -n "${GIT_SIGNING_KEY:-}" ]; then
    SIGNING_SOURCE="GIT_SIGNING_KEY"
    name="$(key_name "${GIT_SIGNING_KEY}")"
  else
    host_key="$(git config --global --get user.signingkey 2>/dev/null || true)"
    if [[ "${host_key}" == key::* ]]; then
      SIGNING_SOURCE="user.signingkey from the host ~/.gitconfig"
      SIGNING_KEY="${host_key}"
      return 0
    elif [ -n "${host_key}" ]; then
      SIGNING_SOURCE="user.signingkey from the host ~/.gitconfig"
      name="$(key_name "${host_key}")"
    else
      SIGNING_SOURCE="IdentityFile for gitlab.com in ~/.ssh/config"
      name="$(gitlab_identity_names | head -n 1)"
    fi
  fi
  if [ -n "${name}" ] && [ -r "${SSH_SOURCE_DIR}/${name}.pub" ]; then
    SIGNING_KEY="${SSH_SOURCE_DIR}/${name}.pub"
  elif [ -n "${name}" ] && [ -r "${SSH_SOURCE_DIR}/${name}" ]; then
    SIGNING_KEY="${SSH_SOURCE_DIR}/${name}"
  else
    [ -n "${name}" ] && echo "setup-git-signing: ${SIGNING_SOURCE} names '${name}', which is not in ${SSH_SOURCE_DIR}" >&2
    return 1
  fi
}

# register_include <config file> [command prefix...]
register_include() {
  local config_file="$1"
  shift
  "$@" mkdir -p "$(dirname "${config_file}")" || return 1
  if ! "$@" git config --file "${config_file}" --get-all "${INCLUDE_KEY}" 2>/dev/null \
    | grep -qxF "${INCLUDE_FILE}"; then
    "$@" git config --file "${config_file}" --add "${INCLUDE_KEY}" "${INCLUDE_FILE}" || return 1
  fi
}

SIGNING_SETTING="${GIT_COMMIT_SIGNING:-false}"
case "$(printf '%s' "${SIGNING_SETTING}" | tr '[:upper:]' '[:lower:]')" in
  false | 0 | no) SIGNING_ENABLED=false ;;
  true | 1 | yes) SIGNING_ENABLED=true ;;
  *)
    echo "setup-git-signing: WARNING GIT_COMMIT_SIGNING='${SIGNING_SETTING}' is not one of true/false/1/0/yes/no; signing stays off" >&2
    SIGNING_ENABLED=false
    ;;
esac

mkdir -p "$(dirname "${INCLUDE_FILE}")"
rm -f "${INCLUDE_FILE}"
if [ "${SIGNING_ENABLED}" = false ]; then
  git config --file "${INCLUDE_FILE}" commit.gpgsign false
  git config --file "${INCLUDE_FILE}" tag.gpgsign false
  echo "setup-git-signing: signing is off in ${WORKSPACE} (GIT_COMMIT_SIGNING=${SIGNING_SETTING})"
else
  git config --file "${INCLUDE_FILE}" gpg.format ssh
  git config --file "${INCLUDE_FILE}" commit.gpgsign true
  git config --file "${INCLUDE_FILE}" tag.gpgsign true
  if [ -r "${SSH_SOURCE_DIR}/allowed_signers" ]; then
    git config --file "${INCLUDE_FILE}" gpg.ssh.allowedSignersFile "${SSH_SOURCE_DIR}/allowed_signers"
  fi

  SIGNING_KEY=""
  SIGNING_SOURCE=""
  if resolve_signing_key; then
    git config --file "${INCLUDE_FILE}" user.signingkey "${SIGNING_KEY}"
    if [[ "${SIGNING_KEY}" == key::* ]]; then
      PUBLIC_KEY="${SIGNING_KEY#key::}"
    else
      PUBLIC_KEY="$(cat "${SSH_SOURCE_DIR}/$(key_name "${SIGNING_KEY}").pub" 2>/dev/null || true)"
    fi
    PUBLIC_KEY_BLOB="$(printf '%s\n' "${PUBLIC_KEY}" | awk '{print $2}')"
    if [ -n "${PUBLIC_KEY_BLOB}" ] && ssh-add -L 2>/dev/null | grep -qF "${PUBLIC_KEY_BLOB}"; then
      MODE="ssh-agent"
    else
      MODE="key file; a passphrase-protected key prompts on every commit"
    fi
    echo "setup-git-signing: signing in ${WORKSPACE} with ${SIGNING_KEY} (${SIGNING_SOURCE}, ${MODE})"
  else
    echo "setup-git-signing: WARNING no signing key found; commits in ${WORKSPACE} fail until you ${HINT}" >&2
  fi
fi

register_include "${HOME}/.config/git/config" \
  || echo "setup-git-signing: WARNING could not update ${HOME}/.config/git/config" >&2
if [ -f "${HOME}/.gitconfig" ]; then
  register_include "${HOME}/.gitconfig" \
    || echo "setup-git-signing: WARNING could not update ${HOME}/.gitconfig" >&2
fi

if [ "$(id -u)" -ne 0 ] && sudo -n true 2>/dev/null; then
  register_include /root/.config/git/config sudo -n \
    || echo "setup-git-signing: WARNING could not update /root/.config/git/config" >&2
  if sudo -n test -f /root/.gitconfig; then
    register_include /root/.gitconfig sudo -n \
      || echo "setup-git-signing: WARNING could not update /root/.gitconfig" >&2
  fi
fi

exit 0
