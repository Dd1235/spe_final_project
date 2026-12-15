#!/usr/bin/env bash
# E4: ramp load and watch the HPA scale payments-api.
#   scripts/experiments/e4_hpa_ramp.sh [FROM=50] [TO=400] [RAMP=4m] [HOLD_S=120] [condition=hpa|fixed] [API_CPU_LIMIT=500m]
# "fixed" is the ablation: HPA removed, 2 replicas. API_CPU_LIMIT lowers the API container's CPU limit for the
# run, so that on one laptop the API pods, not PostgreSQL (limit 1.5 CPU), are what saturates first.
source "$(dirname "$0")/lib.sh"
FROM=${1:-50}; TO=${2:-400}; RAMP=${3:-4m}; HOLD=${4:-120}; COND=${5:-hpa}; LIMIT=${6:-500m}
deploy_stable -e api_cpu_limit="$LIMIT"
if [[ $COND == fixed ]]; then
  k delete hpa payments-api >/dev/null
  k scale deploy/payments-api --replicas=2 >/dev/null
fi
k rollout status deploy/payments-api --timeout=120s >/dev/null
ramp_s=$(python3 -c "import re,sys; m=re.fullmatch(r'(\d+)([sm])', sys.argv[1]); print(int(m[1])*(60 if m[2]=='m' else 1))" "$RAMP")
start_loadgen e4 "$FROM" "$(( ramp_s + HOLD ))s" "e4-$COND" -e loadgen_ramp_to="$TO" -e loadgen_ramp_for="$RAMP"
trace="$RESULTS/e4_replicas_${COND}_$(date +%Y%m%d%H%M%S).csv"
echo "elapsed_s,replicas,ready" > "$trace"
t0=$(date +%s); first_scale=""
while [[ "$(k get job e4 -o jsonpath='{.status.active}')" == 1 ]]; do
  # jsonpath prints no trailing newline, and read returns 1 without one; set -e would end the run.
  read -r want ready < <(k get deploy payments-api -o jsonpath='{.spec.replicas} {.status.readyReplicas}'; echo)
  el=$(( $(date +%s) - t0 ))
  echo "$el,$want,${ready:-0}" >> "$trace"
  # Count scale-out only after the deployment has settled at 2: a rollout's start-up CPU can scale it briefly.
  if [[ $want -le 2 ]]; then settled=1; fi
  if [[ -z $first_scale && -n ${settled:-} && $want -gt 2 ]]; then first_scale=$el; fi
  sleep 5
done
s=$(wait_loadgen e4)
maxr=$(awk -F, 'NR>1 && $2>m {m=$2} END {print m+0}' "$trace")
csv_row "$RESULTS/e4_hpa_ramp.csv" "date,git_sha,condition,from_rate,to_rate,ramp,first_scale_out_s,max_replicas,$SUMMARY_HEADER,api_cpu_limit" \
  "$(date -u +%FT%TZ),$IMAGE_TAG,$COND,$FROM,$TO,$RAMP,${first_scale:-none},$maxr,$(summary_fields "$s"),$LIMIT"
log "E4 $COND: first scale-out ${first_scale:-none}s, max replicas $maxr, $(summary_fields "$s")"
deploy_stable   # puts the HPA and the normal CPU limit back
