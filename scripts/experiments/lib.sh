# Shared helpers for the experiments in scripts/experiments/. Source, don't run.
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
CTX=${KUBE_CONTEXT:-tally}
NS=tally
IMAGE_REPO=${IMAGE_REPO:-tally}
IMAGE_TAG=${IMAGE_TAG:-$(git -C "$ROOT" rev-parse --short HEAD)}
RESULTS="$ROOT/results"
mkdir -p "$RESULTS"
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

# deploy_stable [extra ansible -e args...]
deploy_stable() {
  (cd "$ROOT/ansible" && ansible-playbook deploy.yml -e image_repo="$IMAGE_REPO" -e image_tag="$IMAGE_TAG" \
     -e track=stable "$@" >/dev/null)
  k rollout status deploy/payments-api --timeout=180s >/dev/null
}

# start_loadgen <name> <rate> <duration> <label> [extra -e args...]
start_loadgen() {
  local name=$1 rate=$2 dur=$3 label=$4; shift 4
  # Only one load generator at a time, or runs contaminate each other.
  k delete job -l app=loadgen --wait=true >/dev/null 2>&1 || true
  (cd "$ROOT/ansible" && ansible-playbook loadgen.yml -e image_repo="$IMAGE_REPO" -e image_tag="$IMAGE_TAG" \
     -e loadgen_name="$name" -e loadgen_rate="$rate" -e loadgen_duration="$dur" -e loadgen_label="$label" "$@" >/dev/null)
  k wait --for=jsonpath='{.status.active}'=1 "job/$name" --timeout=120s >/dev/null
}

# wait_loadgen <name> -> prints the loadgen summary JSON
wait_loadgen() {
  local st
  for _ in $(seq 1 1440); do
    st=$(k get job "$1" -o jsonpath='{.status.succeeded}{.status.failed}' 2>/dev/null)
    [[ -n $st ]] && break
    sleep 5
  done
  k logs "job/$1" | python3 -c '
import json, sys
for line in sys.stdin:
    if "loadgen_summary" in line:
        print(json.dumps(json.loads(line)["summary"]))'
}

# csv_row <file> <header> <values> (writes the header once)
csv_row() {
  [[ -s "$1" ]] || echo "$2" > "$1"
  echo "$3" >> "$1"
}

# summary_fields <json> -> "keys,accepted,failed,lost,duplicated,http_5xx,net_errors,p50,p99,max"
summary_fields() {
  python3 -c '
import json, sys
s = json.loads(sys.argv[1])
print(",".join(str(x) for x in [s["keys"], s["accepted"], s["failed"], s["lost"], s["duplicated"],
      s["http_5xx"], s["net_errors"], round(s["p50_ms"], 2), round(s["p99_ms"], 2), round(s["max_ms"], 2)]))' "$1"
}
SUMMARY_HEADER="keys,accepted,failed,lost,duplicated,http_5xx,net_errors,p50_ms,p99_ms,max_ms"

psql_q() { k exec postgres-0 -c postgres -- psql -U postgres -d tally -Atc "$1"; }
