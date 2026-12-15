#!/usr/bin/env bash
# Stores the Docker Hub username and access token in ansible/secrets/vault.yml (ansible-vault
# encrypted). The token is read without echo and never written to disk in plain text: the file is
# decrypted to memory, updated, and re-encrypted from stdin.
#
#   scripts/set_dockerhub_creds.sh
#
# Then apply it: cd ansible && ansible-playbook site.yml --tags vault,policy
set -euo pipefail
cd "$(dirname "$0")/.."
file=ansible/secrets/vault.yml
pass=${VAULT_PASSWORD_FILE:-$HOME/.tally/vault_pass}

read -r -p "Docker Hub username: " user
read -r -s -p "Docker Hub access token (hidden): " token; echo
[[ -n $user && -n $token ]] || { echo "both values are required" >&2; exit 1; }

plain=$(ansible-vault view --vault-password-file "$pass" "$file")
updated=$(DH_USER="$user" DH_TOKEN="$token" python3 -c '
import os, re, sys
text = sys.stdin.read()
for key, env in (("dockerhub_username", "DH_USER"), ("dockerhub_token", "DH_TOKEN")):
    value = os.environ[env].replace("\\", "\\\\").replace("\"", "\\\"")
    line = f"{key}: \"{value}\""
    if re.search(rf"^{key}:", text, flags=re.M):
        text = re.sub(rf"^{key}:.*$", lambda _: line, text, flags=re.M)
    else:
        text = text.rstrip("\n") + "\n" + line + "\n"
print(text, end="")' <<<"$plain")
unset token plain

printf '%s\n' "$updated" | ansible-vault encrypt --vault-password-file "$pass" --output "$file" - >/dev/null
unset updated
ansible-vault view --vault-password-file "$pass" "$file" \
  | awk '/^dockerhub_(username|token): "..*"/ { sub(":.*", ""); print $0 " is set" }'
