#!/usr/bin/env bash
# Logs Docker in to Docker Hub with credentials read from Vault (KV secret/tally/dockerhub),
# authenticating as Jenkins via AppRole. Needs VAULT_ROLE_ID and VAULT_SECRET_ID in the env.
# Vault runs inside the cluster, so it is reached through a short-lived port-forward.
set -euo pipefail
: "${VAULT_ROLE_ID:?}" "${VAULT_SECRET_ID:?}"
ctx=${KUBE_CONTEXT:-tally}
port=${VAULT_LOCAL_PORT:-18200}

kubectl --context "$ctx" -n vault port-forward svc/vault "$port:8200" >/dev/null 2>&1 &
pf=$!
trap 'kill $pf 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do curl -fs -m 1 "http://127.0.0.1:$port/v1/sys/health" >/dev/null && break; sleep 0.5; done

token=$(curl -fsS -m 5 -XPOST "http://127.0.0.1:$port/v1/auth/approle/login" \
  -d "{\"role_id\":\"$VAULT_ROLE_ID\",\"secret_id\":\"$VAULT_SECRET_ID\"}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["auth"]["client_token"])')
creds=$(curl -fsS -m 5 -H "X-Vault-Token: $token" "http://127.0.0.1:$port/v1/secret/data/tally/dockerhub")
user=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["data"]["username"])' <<<"$creds")
python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["data"]["token"], end="")' <<<"$creds" \
  | docker login -u "$user" --password-stdin >/dev/null
curl -fsS -m 5 -XPOST -H "X-Vault-Token: $token" "http://127.0.0.1:$port/v1/auth/token/revoke-self" >/dev/null || true
echo "docker login as $user with credentials from Vault (secret/tally/dockerhub)"
