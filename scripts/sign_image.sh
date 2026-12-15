#!/usr/bin/env bash
# Signs a pushed image by digest and attaches an SPDX SBOM attestation, with a key that lives in
# Vault's Transit engine (hashivault://tally-cosign). Jenkins authenticates with its AppRole, so it
# can ask Vault to sign but can never read the private key.
#
#   scripts/sign_image.sh deepya123/tally@sha256:...   [sbom output path, default sbom.spdx.json]
#
# Needs VAULT_ROLE_ID and VAULT_SECRET_ID in the environment, cosign and syft on PATH, and push
# access to the registry (the signature and attestation are stored next to the image).
#
# Nothing is uploaded to the public Rekor transparency log: the key is private to this deployment
# and the cluster verifies against its public key (Kyverno, insecureIgnoreTlog). The signature uses
# cosign's classic .sig tag; the SBOM attestation is a Sigstore bundle attached through the OCI
# referrers API (cosign/signing-config.json lists no transparency log or timestamp services).
# Kyverno looks attestations up through referrers on registries that support them, as Docker Hub
# does, so a classic .att tag is not found there.
set -euo pipefail
: "${VAULT_ROLE_ID:?}" "${VAULT_SECRET_ID:?}"
ref=${1:?usage: sign_image.sh <repo@sha256:digest> [sbom.json]}
sbom=${2:-sbom.spdx.json}
[[ $ref == *@sha256:* ]] || { echo "sign by digest, not tag: $ref" >&2; exit 2; }
ctx=${KUBE_CONTEXT:-tally}
port=${VAULT_LOCAL_PORT:-18201}

kubectl --context "$ctx" -n vault port-forward svc/vault "$port:8200" >/dev/null 2>&1 &
pf=$!
trap 'kill $pf 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do curl -fs -m 1 "http://127.0.0.1:$port/v1/sys/health" >/dev/null && break; sleep 0.5; done

export VAULT_ADDR="http://127.0.0.1:$port"
VAULT_TOKEN=$(curl -fsS -m 5 -XPOST "$VAULT_ADDR/v1/auth/approle/login" \
  -d "{\"role_id\":\"$VAULT_ROLE_ID\",\"secret_id\":\"$VAULT_SECRET_ID\"}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["auth"]["client_token"])')
export VAULT_TOKEN
trap 'curl -fsS -m 5 -XPOST -H "X-Vault-Token: $VAULT_TOKEN" "$VAULT_ADDR/v1/auth/token/revoke-self" >/dev/null 2>&1 || true; kill $pf 2>/dev/null || true' EXIT

key=hashivault://tally-cosign
legacy=(--new-bundle-format=false --use-signing-config=false --tlog-upload=false)
bundle=(--signing-config "$(dirname "$0")/../cosign/signing-config.json")
extra=()
[[ ${COSIGN_INSECURE_REGISTRY:-} == 1 ]] && extra+=(--allow-insecure-registry)

cosign sign --key "$key" "${legacy[@]}" ${extra[@]+"${extra[@]}"} -y "$ref" 2>&1 | grep -v 'has been deprecated'
syft scan "registry:$ref" -q -o "spdx-json=$sbom" 2>/dev/null || syft scan "$ref" -q -o "spdx-json=$sbom"
cosign attest --key "$key" "${bundle[@]}" ${extra[@]+"${extra[@]}"} --type spdxjson --predicate "$sbom" -y "$ref" 2>&1 \
  | grep -v 'has been deprecated'
packages=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1])).get("packages", [])))' "$sbom")
echo "signed $ref with $key and attested an SPDX SBOM ($packages packages)"
