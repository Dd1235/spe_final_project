#!/usr/bin/env bash
# Creates the Ansible Vault password (~/.tally/vault_pass, outside the repo) and an encrypted
# ansible/secrets/vault.yml with random Postgres and Vault-root credentials.
#   DOCKERHUB_USERNAME=me DOCKERHUB_TOKEN=dckr_pat_... scripts/bootstrap_secrets.sh
set -euo pipefail
cd "$(dirname "$0")/.."
pass_file="$HOME/.tally/vault_pass"
secrets="ansible/secrets/vault.yml"

mkdir -p "$HOME/.tally" && chmod 700 "$HOME/.tally"
if [[ ! -s "$pass_file" ]]; then
  openssl rand -base64 32 > "$pass_file"
  chmod 600 "$pass_file"
  echo "created $pass_file"
fi
if [[ -f "$secrets" && "${FORCE:-0}" != 1 ]]; then
  echo "$secrets exists (FORCE=1 to regenerate)"; exit 0
fi
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
cat > "$tmp" <<YAML
vault_root_token: "$(openssl rand -hex 16)"
postgres_admin_password: "$(openssl rand -hex 16)"
dockerhub_username: "${DOCKERHUB_USERNAME:-}"
dockerhub_token: "${DOCKERHUB_TOKEN:-}"
YAML
ansible-vault encrypt --vault-password-file "$pass_file" --output "$secrets" "$tmp" >/dev/null
echo "wrote encrypted $secrets (view: ansible-vault view $secrets)"
