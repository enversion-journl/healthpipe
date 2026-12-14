# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

# Sourced by setup-ssh.sh and setup-git-signing.sh: key names in the mounted host ~/.ssh.

SSH_SOURCE_DIR=/home/vscode/.ssh

# Key file name of a key path or name, without directory and without .pub.
key_name() {
  local name="${1##*/}"
  printf '%s\n' "${name%.pub}"
}

# Key names the host ssh config uses for gitlab.com, one per line.
gitlab_identity_names() {
  [ -r "${SSH_SOURCE_DIR}/config" ] || return 0
  awk '
    tolower($1) == "host" {
      in_block = 0
      for (i = 2; i <= NF; i++) if ($i == "gitlab.com") in_block = 1
      next
    }
    tolower($1) == "match" { in_block = 0; next }
    in_block && tolower($1) == "identityfile" { print $2 }
  ' "${SSH_SOURCE_DIR}/config" | while read -r path; do key_name "${path}"; done
}
