#!/usr/bin/env bash
# E6, part 2: deploy each fault that got past every pre-deploy layer as a canary, plus clean
# releases, and record what the gate decides.
#   IMAGE_TAG=<good> scripts/experiments/e6_fault_matrix_canary.sh [RUNS=3] [CLEAN_RUNS=10] [RATE=60]
# Faults are taken from results/e6_fault_matrix_tests.csv (caught_by = none). A clean run deploys
# the good build under a fresh tag: any rollback there is a false positive.
source "$(dirname "$0")/lib.sh"
RUNS=${1:-3}; CLEAN=${2:-10}; RATE=${3:-60}
OUT=$RESULTS/e6_fault_matrix_canary.csv
HDR="date,base_tag,fault,run,verdict,detect_s,rollback_s,canary_requests,canary_payments,violations,reasons"
# FAULTS="a b" overrides the list (e.g. to rerun one fault). AUTH_SHARE (default 0.3) is the share
# of traffic sent as two-step payments, which the hold faults need.
FAULTS=(${FAULTS:-$(awk -F, 'NR > 1 && $4 == "none" { print $3 }' "$RESULTS/e6_fault_matrix_tests.csv" | sort -u)})
log "faults that reach the canary: ${FAULTS[*]}"

for f in "${FAULTS[@]}"; do
  if ! minikube -p "$CTX" image ls | grep -q "$IMAGE_REPO:$IMAGE_TAG-$f\$"; then
    docker build -q -t "$IMAGE_REPO:$IMAGE_TAG-$f" --build-arg VERSION="$IMAGE_TAG-$f" --build-arg TAGS="fault_$f" "$ROOT" >/dev/null
    minikube -p "$CTX" image load "$IMAGE_REPO:$IMAGE_TAG-$f"
  fi
done

deploy_stable
total=$(( (${#FAULTS[@]} * RUNS + CLEAN) * 260 + 300 ))
start_loadgen e6 "$RATE" "${total}s" "e6-fault-matrix" -e loadgen_auth_share="${AUTH_SHARE:-0.3}"
sleep 30
run() {  # run <base-tag> <fault> <i>
  local tag="$1-r$3-$(date +%H%M%S)" row
  node_tag "$1" "$tag"
  row=$(canary_run "$tag")
  csv_row "$OUT" "$HDR" "$(date -u +%FT%TZ),$1,$2,$3,$row"
  log "E6 $2 run $3: $row"
  sleep 30
}
for ((i = 1; i <= CLEAN; i++)); do run "$IMAGE_TAG" clean "$i"; done
for f in "${FAULTS[@]}"; do for ((i = 1; i <= RUNS; i++)); do run "$IMAGE_TAG-$f" "$f" "$i"; done; done
k delete job e6 --wait=false >/dev/null 2>&1 || true
