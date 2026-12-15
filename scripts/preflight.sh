#!/usr/bin/env bash
# Preflight before a canary: the gate needs the stable environment to be producing evidence.
# Fails with the reason when the reconciler has not reported in the last minute or when services
# are being refused by PostgreSQL (expired Vault database leases, for example after the host slept
# and froze Vault Agent's renewal timers). Recovery: docs/DEMO.md, "Expired database credentials".
set -euo pipefail
ES_URL=${ES_URL:-http://localhost:9200}
CTX=${KUBE_CONTEXT:-tally}
fail=0

recent=$(curl -sf "$ES_URL/tally-logs-*/_count" -H 'content-type: application/json' -d '{
  "query": {"bool": {"filter": [
    {"term": {"msg": "invariant_check"}},
    {"range": {"@timestamp": {"gte": "now-60s"}}}]}}}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
if [[ $recent -eq 0 ]]; then
  echo "preflight: no reconciler results in Elasticsearch for the last 60 s; the canary gate would have no evidence"
  fail=1
fi

for d in payments-api outbox-relay balance-projector reconciler; do
  n=$(kubectl --context "$CTX" -n tally logs "deploy/$d" -c "$d" --since=60s 2>/dev/null | grep -c 'password authentication failed' || true)
  if [[ $n -gt 0 ]]; then
    echo "preflight: $d had $n database logins refused in the last 60 s (expired Vault database lease?)"
    fail=1
  fi
done

if [[ $fail -ne 0 ]]; then
  echo "preflight: stable environment unhealthy; not deploying a canary. See docs/DEMO.md, 'Expired database credentials'."
  exit 1
fi
echo "preflight: reconciler reporting ($recent results in 60 s), no refused database logins"
