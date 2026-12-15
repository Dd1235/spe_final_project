#!/usr/bin/env bash
# E1: N rolling deploys of payments-api under constant load.
#   scripts/experiments/e1_rolling_deploys.sh [N=20] [RATE=100] [condition=graceful|abrupt]
# "abrupt" is the ablation: no preStop sleep and no graceful drain on SIGTERM.
source "$(dirname "$0")/lib.sh"
N=${1:-20}; RATE=${2:-100}; COND=${3:-graceful}; PERIOD=${PERIOD:-40}
abl=false; [[ $COND == abrupt ]] && abl=true

log "E1 $COND: deploying $IMAGE_TAG (ablate_graceful_shutdown=$abl)"
deploy_stable -e ablate_graceful_shutdown=$abl
dur=$(( 30 + N * PERIOD + 20 ))s
start_loadgen e1 "$RATE" "$dur" "e1-$COND"
sleep 30
rollouts=()
for i in $(seq 1 "$N"); do
  t0=$(date +%s)
  k rollout restart deploy/payments-api >/dev/null
  k rollout status deploy/payments-api --timeout=180s >/dev/null
  took=$(( $(date +%s) - t0 )); rollouts+=("$took")
  log "rollout $i/$N done in ${took}s"
  sleep $(( PERIOD > took ? PERIOD - took : 1 ))
done
s=$(wait_loadgen e1)
avg=$(python3 -c "import sys; v=[int(x) for x in sys.argv[1:]]; print(round(sum(v)/len(v),1))" "${rollouts[@]}")
csv_row "$RESULTS/e1_rolling_deploys.csv" "date,git_sha,condition,deploys,rate,avg_rollout_s,$SUMMARY_HEADER" \
  "$(date -u +%FT%TZ),$IMAGE_TAG,$COND,$N,$RATE,$avg,$(summary_fields "$s")"
log "E1 $COND: $(summary_fields "$s")"
if [[ $abl == true ]]; then deploy_stable; fi   # restore the normal configuration
