#!/usr/bin/env bash
# Prints the AppRole role_id and a fresh secret_id for Jenkins. Store them in Jenkins as
# "Secret text" credentials with IDs vault-role-id and vault-secret-id.
set -euo pipefail
cd "$(dirname "$0")/.."
token=$(ansible-vault view --vault-password-file ~/.tally/vault_pass ansible/secrets/vault.yml \
  | awk -F'"' '/^vault_root_token/ {print $2}')
run() { kubectl --context "${KUBE_CONTEXT:-tally}" -n vault exec -i vault-0 -- \
  env VAULT_ADDR=http://127.0.0.1:8200 VAULT_TOKEN="$token" "$@"; }
echo "vault-role-id:   $(run vault read -field=role_id auth/approle/role/jenkins/role-id)"
echo "vault-secret-id: $(run vault write -f -field=secret_id auth/approle/role/jenkins/secret-id)"
